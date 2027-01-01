package memcached

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

// waveSize counts logical operations, before coalescing any wire frames.
func (c *Client) waveSize(n int) int {
	if c.rt != nil && c.rt.maxWaveOps > 0 {
		return min(n, c.rt.maxWaveOps)
	}
	return n
}

func (p *Pipeline) runAddr(ctx context.Context, node *addr, ops []pipeOp) error {
	return p.runAddrWaves(ctx, node, ops, nil)
}

func (p *Pipeline) runAddrWaves(
	ctx context.Context,
	node *addr,
	ops []pipeOp,
	prepared []*pipelineFrameScratch,
) error {
	if isUDPNetwork(node.Network) {
		err := fmt.Errorf("udp pipeline: %w", ErrNotSupported)
		failNotExecuted(ops, err)
		return err
	}
	return p.runWaves(
		ctx,
		ops,
		prepared,
		func(wave []pipeOp, frames *pipelineFrameScratch) (bool, error) {
			return p.runAddrWave(ctx, node, wave, frames)
		},
	)
}

// runWaves owns only wave boundaries and outcomes, not connection lifetime.
func (p *Pipeline) runWaves(ctx context.Context, ops []pipeOp, prepared []*pipelineFrameScratch,
	run func([]pipeOp, *pipelineFrameScratch) (terminal bool, err error),
) error {
	var errs []error
	for i := 0; len(ops) > 0; i++ {
		if err := p.stopErr(ctx); err != nil {
			failNotExecuted(ops, err)
			errs = append(errs, err)
			break
		}
		n := p.c.waveSize(len(ops))
		wave := ops[:n]
		ops = ops[n:]
		var frames *pipelineFrameScratch
		if prepared != nil {
			frames = prepared[i]
		}
		if terminal, err := run(wave, frames); err != nil {
			errs = append(errs, err)
			if terminal {
				failNotExecuted(ops, err)
				break
			}
		}
	}
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

func (p *Pipeline) stopErr(ctx context.Context) error {
	if p.c.closed.Load() {
		return ErrClosed
	}
	return ctx.Err()
}

func (p *Pipeline) runWaveOnConn(
	ctx context.Context,
	node *addr,
	cn wireConn,
	ops []pipeOp,
	frames *pipelineFrameScratch,
) error {
	if frames != nil {
		return p.runFrames(ctx, node, cn, ops, frames.frames)
	}
	return p.runConn(ctx, node, cn, ops)
}

func (p *Pipeline) runAddrWave(
	ctx context.Context,
	node *addr,
	ops []pipeOp,
	frames *pipelineFrameScratch,
) (terminal bool, err error) {
	if p.c.streamCount() > 0 {
		var started bool
		var waveErr error
		err := p.c.dispatchWaveViaStream(ctx, node, func(ctx context.Context, cn wireConn) error {
			started = true
			waveErr = p.runWaveOnConn(ctx, node, cn, ops, frames)
			return waveErr
		})
		if started {
			// Dispatch has joined the callback; a later cancellation must not
			// replace a completed wave's outcome.
			return pipelineWaveTerminal(waveErr), pipelineCallerError(waveErr)
		}
		if stop := p.stopErr(ctx); stop != nil {
			err = stop
		}
		if !errors.Is(err, errNoStream) {
			failNotExecuted(ops, err)
			return true, err
		}
	}
	cn, err := p.c.getConn(ctx, node)
	if err != nil {
		if stop := p.stopErr(ctx); stop != nil {
			err = stop
		} else {
			err = classifyDispatchAcquire(ctx, err)
		}
		p.c.recordNodeOutcome(ctx, node, err)
		failNotExecuted(ops, err)
		return true, err
	}
	var opErr error
	defer func() { finishPipelineConn(cn, opErr) }()
	opErr = p.runWaveOnConn(ctx, node, cn, ops, frames)
	return pipelineWaveTerminal(opErr), pipelineCallerError(opErr)
}

func pipelineWaveTerminal(err error) bool {
	return shouldDiscardPipelineConn(err) || errors.Is(err, ErrClosed) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// runConn executes ops on an already-exclusive connection without releasing it.
func (p *Pipeline) runConn(ctx context.Context, node *addr, cn wireConn, ops []pipeOp) error {
	scratch, err := pipelineFrames(ops)
	if err != nil {
		failNotExecuted(ops, err)
		return err
	}
	if scratch != nil {
		defer releasePipelineFrames(scratch)
		return p.runFrames(ctx, node, cn, ops, scratch.frames)
	}
	var frameStack [32]pipelineFrame
	var frames []pipelineFrame
	if len(ops) <= len(frameStack) {
		frames = frameStack[:len(ops)]
	} else {
		frames = make([]pipelineFrame, len(ops))
	}
	for i := range ops {
		frames[i] = pipelineFrame{
			req: ops[i].req, resp: ops[i].resp, start: i, end: i + 1,
		}
	}
	return p.runFrames(ctx, node, cn, ops, frames)
}

func (p *Pipeline) pipelineFailBatchWrite(
	ctx context.Context,
	node *addr,
	ops []pipeOp,
	frames []pipelineFrame,
	possiblySent int64,
	writeErr error,
) error {
	opErr, waveErr := p.classifyIOFailure(ctx, fmt.Errorf("send: %w", writeErr))
	// Writev supplies an exact count; TLS supplies a conservative upper bound.
	logicalEnd := 0
	for i := range frames {
		if possiblySent <= 0 {
			break
		}
		logicalEnd = frames[i].end
		possiblySent -= int64(requestWireSize(frames[i].req))
	}
	failUnknown(ops[:logicalEnd], opErr)
	failNotExecuted(ops[logicalEnd:], opErr)
	p.c.recordNodeOutcome(ctx, node, opErr)
	return waveErr
}

func (p *Pipeline) pipelineTryTLSBatch(
	cn wireConn,
	frames []pipelineFrame,
) (batched bool, n int64, err error) {
	wire := concreteStreamConn(cn)
	if wire == nil || len(frames) <= 1 || wire.wr == nil || wire.wr.Buffered() != 0 ||
		!wire.isTLS() {
		return false, 0, nil
	}
	reqs := pipelineFrameReqs(frames)
	total := 0
	for i := range frames {
		reqs[i] = frames[i].req
		total += requestWireSize(frames[i].req)
	}
	if total < _minTLSCoalesceBytes || total > _maxTLSCoalesceBytes {
		return false, 0, nil
	}
	n, writeErr := wire.writeTLSBatch(reqs, total)
	if writeErr != nil {
		return false, n, writeErr
	}
	return true, n, nil
}

func (p *Pipeline) pipelineTryWritevBatch(
	cn wireConn,
	frames []pipelineFrame,
) (batched bool, n int64, err error) {
	wire := concreteStreamConn(cn)
	if wire == nil || len(frames) <= 1 || wire.wr == nil || wire.wr.Buffered() != 0 ||
		!wire.supportsPipelineWritev() {
		return false, 0, nil
	}
	reqs := pipelineFrameReqs(frames)
	hasLargeBody := false
	for i := range frames {
		reqs[i] = frames[i].req
		hasLargeBody = hasLargeBody || len(frames[i].req.body) >= _connWriteBufferSize
	}
	if !hasLargeBody {
		return false, 0, nil
	}
	n, writeErr := wire.writePipelineBatch(reqs)
	if writeErr != nil {
		return false, n, writeErr
	}
	return true, n, nil
}

func (p *Pipeline) pipelineWriteFrames(
	ctx context.Context, node *addr, cn wireConn, ops []pipeOp, frames []pipelineFrame,
) error {
	batched, n, err := p.pipelineTryTLSBatch(cn, frames)
	if err != nil {
		return p.pipelineFailBatchWrite(ctx, node, ops, frames, n, err)
	}
	if !batched {
		batched, n, err = p.pipelineTryWritevBatch(cn, frames)
		if err != nil {
			return p.pipelineFailBatchWrite(ctx, node, ops, frames, n, err)
		}
	}
	if batched {
		return nil
	}
	for i := range frames {
		if err := frames[i].req.writePipeline(cn); err != nil {
			opErr, waveErr := p.classifyIOFailure(ctx, fmt.Errorf("send: %w", err))
			failUnknown(ops[:frames[i].end], opErr)
			failNotExecuted(ops[frames[i].end:], opErr)
			p.c.recordNodeOutcome(ctx, node, opErr)
			return waveErr
		}
	}
	if err := cn.Flush(); err != nil {
		opErr, waveErr := p.classifyIOFailure(ctx, fmt.Errorf("send: %w", err))
		failUnknown(ops, opErr)
		p.c.recordNodeOutcome(ctx, node, opErr)
		return waveErr
	}
	return nil
}

func (p *Pipeline) pipelineReadOneFrame(
	ctx context.Context, node *addr, cn wireConn, ops []pipeOp,
	frame *pipelineFrame, logical []pipeOp, lastFrame bool, joined []error,
) ([]error, bool, error) {
	if frame.resp != nil {
		frame.resp.maxValueBytes = p.c.valueLimit()
		frame.resp.readTimeout = p.c.rt.readTimeout
		frame.resp.readCtx = ctx
		frame.resp.readConn = cn
		defer func() {
			frame.resp.readCtx = nil
			frame.resp.readConn = nil
		}()
	}
	err := ctx.Err()
	if err == nil {
		err = frame.resp.recvReady(ctx, cn)
		if lastFrame {
			err = checkResponseBoundary(cn, err)
		}
	}
	if frame.temporary {
		for j := range frame.tempDst {
			*logical[j].getDst = frame.tempDst[j]
		}
	}
	if err == nil && frame.resp.afterRecv != nil {
		err = frame.resp.afterRecv(frame.resp)
	}
	if err != nil {
		return pipelineFrameRecvError(ctx, p, node, ops, frame, logical, err, joined)
	}
	if logical[0].arithDst != nil {
		*logical[0].arithDst = frame.resp.arithValue
	}
	for j := range logical {
		if logical[j].result != nil {
			logical[j].result.State = PipelineDone
			logical[j].result.Err = nil
		}
	}
	return joined, false, nil
}

func (p *Pipeline) pipelineReadFrames(
	ctx context.Context, node *addr, cn wireConn, ops []pipeOp, frames []pipelineFrame,
) error {
	var joined []error
	for i := range frames {
		frame := &frames[i]
		logical := ops[frame.start:frame.end]
		var stop bool
		var retErr error
		joined, stop, retErr = p.pipelineReadOneFrame(
			ctx, node, cn, ops, frame, logical, i == len(frames)-1, joined,
		)
		if stop {
			return retErr
		}
	}
	p.c.recordNodeOutcome(ctx, node, nil)
	return errors.Join(joined...)
}

func (p *Pipeline) runFrames(
	ctx context.Context, node *addr, cn wireConn, ops []pipeOp, frames []pipelineFrame,
) error {
	if err := p.stopErr(ctx); err != nil {
		failNotExecuted(ops, err)
		return err
	}
	stop, err := prepareOpIO(ctx, cn, p.c.rt.readTimeout, p.c.rt.writeTimeout)
	if err != nil {
		opErr, waveErr := p.classifyIOFailure(ctx, err)
		failNotExecuted(ops, opErr)
		return waveErr
	}
	defer finishWaveIO(cn, stop)
	if err := p.stopErr(ctx); err != nil {
		failNotExecuted(ops, err)
		// No I/O started: stop the wave without marking the connection for discard.
		return err
	}
	resetPipelineGetDst(ops, frames)
	if err := p.pipelineWriteFrames(ctx, node, cn, ops, frames); err != nil {
		return err
	}
	markPipelineOpsUnknown(ops)
	return p.pipelineReadFrames(ctx, node, cn, ops, frames)
}

func resetPipelineGetDst(ops []pipeOp, frames []pipelineFrame) {
	for i := range ops {
		if ops[i].getDst != nil {
			resetGetResult(ops[i].getDst)
		}
	}
	for i := range frames {
		if !frames[i].temporary {
			continue
		}
		logical := ops[frames[i].start:frames[i].end]
		for j := range frames[i].tempDst {
			frames[i].tempDst[j] = GetResult{Value: logical[j].getDst.Value}
		}
	}
}

func pipelineFrameReqs(frames []pipelineFrame) []*request {
	var reqStack [32]*request
	if len(frames) <= len(reqStack) {
		return reqStack[:len(frames)]
	}
	return make([]*request, len(frames))
}

func markPipelineOpsUnknown(ops []pipeOp) {
	for i := range ops {
		if ops[i].result != nil {
			ops[i].result.State = PipelineUnknown
		}
	}
}

func pipelineFrameRecvError(
	ctx context.Context, p *Pipeline, node *addr, ops []pipeOp,
	frame *pipelineFrame, logical []pipeOp, err error, joined []error,
) ([]error, bool, error) {
	opErr, waveErr := p.classifyIOFailure(ctx, fmt.Errorf("recv: %w", err))
	if shouldDiscardPipelineConn(waveErr) {
		for i := range logical {
			if logical[i].getDst != nil {
				resetGetResult(logical[i].getDst)
			}
		}
		failUnknown(ops[frame.start:], opErr)
		p.c.recordNodeOutcome(ctx, node, opErr)
		// Do not join earlier keepalive replies into this terminal error:
		// finishPipelineConn must discard the socket. Those replies remain in their slots.
		return joined, true, waveErr
	}
	for j := range logical {
		if logical[j].result != nil {
			*logical[j].result = PipelineResult{State: PipelineDone, Err: opErr}
		}
	}
	return append(joined, opErr), false, nil
}

// pipelineInterruptedIO carries the discard requirement through the existing
// wave cleanup paths. Result slots only get the caller-visible cause.
type pipelineInterruptedIO struct{ cause error }

func (e *pipelineInterruptedIO) Error() string { return e.cause.Error() }
func (e *pipelineInterruptedIO) Unwrap() error { return e.cause }

func pipelineCallerError(err error) error {
	if err == nil {
		return nil
	}
	if interrupted, ok := errors.AsType[*pipelineInterruptedIO](err); ok {
		return interrupted.cause
	}
	return err
}

func (p *Pipeline) classifyIOFailure(ctx context.Context, err error) (opErr, waveErr error) {
	opErr, waveErr = pipelineIOFailure(ctx, err)
	if p.c.closed.Load() {
		if _, interrupted := waveErr.(*pipelineInterruptedIO); interrupted ||
			isTransportError(opErr) ||
			errors.Is(opErr, ErrClosed) {
			return ErrClosed, &pipelineInterruptedIO{cause: ErrClosed}
		}
	}
	return opErr, waveErr
}

func pipelineIOFailure(ctx context.Context, err error) (opErr, waveErr error) {
	// Keep completed protocol replies even if the caller canceled concurrently.
	if !isKeepaliveProtocolError(err) && !errors.Is(err, ErrServerError) {
		cause := ctx.Err()
		if cause == nil && errors.Is(err, os.ErrDeadlineExceeded) {
			// The socket can time out at the caller deadline before ctx.Err is set.
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				cause = context.DeadlineExceeded
			}
		}
		if cause != nil {
			return cause, &pipelineInterruptedIO{cause: cause}
		}
	}
	opErr = wrapTransport(err)
	return opErr, opErr
}

func finishWaveIO(cn wireConn, stop func()) {
	stop()
	_ = cn.setDeadline(time.Time{})
}
