package memcached

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (s *sharedStream) loop() {
	defer s.wg.Done()
	for {
		job, ok := s.waitJob()
		if !ok {
			return
		}
		if err := job.ctx.Err(); err != nil {
			job.done <- err
			continue
		}
		if job.run == nil && job.isMetaMux() {
			s.writeMetaWindow(job)
			continue
		}
		if err := s.waitMetaIdle(job.ctx); err != nil {
			job.done <- err
			continue
		}
		if err := s.scrubIdleConn(); err != nil {
			job.done <- err
			continue
		}
		if job.run != nil || job.ctx.Done() != nil {
			s.runBatch([]*streamJob{job})
			continue
		}
		limit := min(s.maxCredit(), 32)
		batch := make([]*streamJob, 1, limit)
		batch[0] = job
		for len(batch) < limit {
			j, ok := s.popJob()
			if !ok {
				break
			}
			// Independently cancelable jobs must not inherit another job's I/O context.
			if j.run != nil || j.ctx.Done() != nil || j.isMetaMux() {
				s.pushFront(j)
				break
			}
			batch = append(batch, j)
		}
		s.runBatch(batch)
	}
}

func (s *sharedStream) discardConn() {
	s.mu.Lock()
	cn := s.cn
	s.cn = nil
	s.mu.Unlock()
	if cn != nil {
		_ = cn.closeSilent()
	}
}

func (s *sharedStream) failRest(batch []*streamJob, from int, err error) {
	for i := from; i < len(batch); i++ {
		select {
		case batch[i].done <- err:
		default:
		}
	}
}

func (s *sharedStream) runBatch(batch []*streamJob) {
	if len(batch) == 0 {
		return
	}
	ctx := batch[0].ctx
	if err := ctx.Err(); err != nil {
		s.failRest(batch, 0, err)
		return
	}
	cn, err := s.ensureConn(ctx)
	if err != nil {
		s.failRest(batch, 0, classifyDispatchAcquire(ctx, err))
		return
	}
	if err := ctx.Err(); err != nil {
		s.failRest(batch, 0, err)
		return
	}
	if len(batch) == 1 && batch[0].run != nil {
		j := batch[0]
		err := j.run(j.ctx, cn)
		if err != nil && (s.closed.Load() || s.c.closed.Load()) {
			err = ErrClosed
		}
		if shouldDiscardPipelineConn(err) {
			s.discardConn()
		}
		j.done <- err
		return
	}

	stop, err := prepareOpIO(ctx, cn, s.c.rt.readTimeout, s.c.rt.writeTimeout)
	if err != nil {
		s.discardConn()
		if s.closed.Load() || s.c.closed.Load() {
			err = ErrClosed
		}
		s.failRest(batch, 0, wrapTransport(err))
		return
	}
	var resultStack [32]error
	var results []error
	if len(batch) <= len(resultStack) {
		results = resultStack[:len(batch)]
	} else {
		results = make([]error, len(batch))
	}
	written, completed, phase, err := s.runTextFrames(batch, cn, results)
	finishWaveIO(cn, stop)
	if err != nil {
		s.discardConn()
		if s.closed.Load() || s.c.closed.Load() {
			err = ErrClosed
		}
	}
	for i, j := range batch {
		if i < completed {
			j.done <- streamAttemptResult(_sendComplete, results[i])
		} else if i < written {
			j.done <- streamAttemptResult(phase, err)
		} else {
			j.done <- err
		}
	}
}

func (s *sharedStream) runTextFrames(batch []*streamJob, cn wireConn, results []error) (written, completed int, phase sendPhase, fatal error) {
	// Write-coalesce, then consume replies in order. A Write can reach the
	// socket before Flush, so every attempted frame has an uncertain send
	// until Flush succeeds. A later reply failure doesn't undo prior replies.
	for i, j := range batch {
		if j.run != nil {
			return i, 0, _sendUncertain, fmt.Errorf("shared stream mixed wave job: %w", ErrInvalidArgument)
		}
		if j.node != nil && isUDPNetwork(j.node.Network) {
			return i, 0, _sendUncertain, fmt.Errorf("shared stream udp: %w", ErrNotSupported)
		}
		if j.resp != nil {
			j.resp.maxValueBytes = s.c.valueLimit()
			j.resp.readTimeout = s.c.rt.readTimeout
			j.resp.readCtx = j.ctx
			j.resp.readConn = cn
		}
		if err := j.req.writePipeline(cn); err != nil {
			return i + 1, 0, _sendUncertain, wrapTransport(fmt.Errorf("send: %w", err))
		}
	}
	if err := cn.Flush(); err != nil {
		return len(batch), 0, _sendUncertain, wrapTransport(fmt.Errorf("send: %w", err))
	}
	for i, j := range batch {
		err := j.resp.recvReady(j.ctx, cn)
		if i == len(batch)-1 {
			err = checkResponseBoundary(cn, err)
		}
		if err != nil {
			err = wrapRecvError(fmt.Errorf("recv: %w", err))
		} else if j.resp.afterRecv != nil {
			err = wrapRecvError(j.resp.afterRecv(j.resp))
		}
		if err != nil && !isKeepaliveProtocolError(err) {
			return len(batch), i, _sendComplete, err
		}
		results[i] = err
	}
	return len(batch), len(batch), _sendComplete, nil
}

// enqueueStreamJob publishes job onto a shared stream and waits for completion.
func (c *Client) enqueueStreamJob(ctx context.Context, node *addr, job *streamJob) error {
	s := c.pickStream(node)
	if s == nil {
		return errNoStream
	}
	job.ctx = ctx
	job.node = node
	if job.done == nil {
		job.done = make(chan error, 1)
	}
	if err := s.pushJob(ctx, job); err != nil {
		return err
	}
	var err error
	select {
	case <-ctx.Done():
		if s.tryRemoveJob(job) {
			return ctx.Err()
		}
		// The worker still owns the request/result until it completes.
		err = <-job.done
	case err = <-job.done:
	}
	if cause := ctx.Err(); cause != nil {
		if attempt, ok := err.(*streamAttemptError); ok {
			return streamAttemptResult(attempt.phase, errors.Join(cause, attempt.err))
		}
		if err == nil {
			return streamAttemptResult(_sendComplete, cause)
		}
		return errors.Join(cause, err)
	}
	return err
}

// scrubIdleConn rejects trailing bytes before text/run reuse of the hot socket.
func (s *sharedStream) scrubIdleConn() error {
	s.mu.Lock()
	cn := s.cn
	s.mu.Unlock()
	if cn == nil || cn.isClosed() {
		return nil
	}
	if err := checkResponseBoundary(cn, nil); err != nil {
		s.discardConn()
		return wrapRecvError(err)
	}
	return nil
}

func prepareMuxWrite(ctx context.Context, rr wireConn, writeTimeout time.Duration) (func(), error) {
	if err := rr.setWriteDeadline(operationDeadline(ctx, writeTimeout)); err != nil {
		return nil, err
	}
	stop := nopStop
	if ctx.Done() != nil {
		stop = watchWaveCancel(ctx, rr, rr.setWriteDeadline)
	}
	return func() {
		stop()
		clearWriteDeadline(rr)
	}, nil
}

func prepareMuxRead(rr wireConn, readTimeout time.Duration) error {
	return rr.setReadDeadline(operationDeadline(context.Background(), readTimeout))
}

func operationDeadline(ctx context.Context, timeout time.Duration) time.Time {
	ctxDL, hasCtx := ctx.Deadline()
	dl, _ := combineDeadline(timeout, ctxDL, hasCtx, time.Now)
	return dl
}

// dispatchViaStream runs one req/resp on a shared stream when enabled.
func (c *Client) dispatchViaStream(ctx context.Context, node *addr, req *request, resp *response) (sendPhase, error) {
	err := c.enqueueStreamJob(ctx, node, &streamJob{req: req, resp: resp})
	if attempt, ok := err.(*streamAttemptError); ok {
		err = attempt.err
		if resp != nil && resp.endIndicator == _endIndicatorRetrieval && errors.Is(err, ErrTransport) {
			// The worker already discarded any interrupted exchange. Don't
			// expose its transport marker as a retryable caller cancellation.
			err, _ = pipelineIOFailure(ctx, err)
		}
		return attempt.phase, err
	}
	if err == nil {
		return _sendComplete, nil
	}
	return _sendNone, err
}

// send phase travels with the completion, not on caller-owned request state.
type streamAttemptError struct {
	phase sendPhase
	err   error
}

func (e *streamAttemptError) Error() string { return e.err.Error() }
func (e *streamAttemptError) Unwrap() error { return e.err }

func streamAttemptResult(phase sendPhase, err error) error {
	if err == nil || phase == _sendNone {
		return err
	}
	return &streamAttemptError{phase: phase, err: err}
}

// dispatchWaveViaStream runs an exclusive multi-frame wave on a shared stream.
func (c *Client) dispatchWaveViaStream(
	ctx context.Context, node *addr, run func(context.Context, wireConn) error,
) error {
	return c.enqueueStreamJob(ctx, node, &streamJob{
		run:  run,
		done: make(chan error, 1),
	})
}

var errNoStream = fmt.Errorf("shared stream unavailable: %w", ErrNotSupported)
