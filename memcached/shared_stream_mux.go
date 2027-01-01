package memcached

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

// Entries keep their credit and opaque reserved until the owning job completes:
// after the body for a loud single, or at MN for a barrier job.
type streamPending struct {
	job       *muxJob
	prep      *preparedMetaOp
	tok       string
	num       uint64
	hasNum    bool
	delivered bool // guarded by muxMu; a second reply before MN is malformed
}

type streamBarrier struct{ job *muxJob }

// State is guarded by muxMu, except phase (written by the writer before it
// releases its claim). Only the writer and a claimed reader may use req/resp.
type muxJob struct {
	*streamJob

	muxErr      error
	muxFault    error
	muxStop     func() bool
	muxPending  []*streamPending
	muxUsers    int
	phase       sendPhase
	muxBarrier  bool
	muxFinished bool
}

func (s *sharedStream) initMux() {
	initial := min(s.maxCredit(), _defaultStreamCredit)
	s.pendingNum = make(map[uint64]*streamPending, initial)
	s.pendingTok = make(map[string]*streamPending, initial)
	s.readWake = make(chan struct{}, 1)
	s.metaIdle = make(chan struct{}, 1)
}

func (s *sharedStream) signalReadWake() {
	select {
	case s.readWake <- struct{}{}:
	default:
	}
}

func (s *sharedStream) signalMetaIdle() {
	// Only the writer consumes this signal, both for idle and for credit.
	select {
	case s.metaIdle <- struct{}{}:
	default:
	}
}

func (s *sharedStream) waitMetaIdle(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.closed.Load() {
			return ErrClosed
		}
		s.muxMu.Lock()
		idle := s.inFlight == 0 && len(s.barriers) == 0
		s.muxMu.Unlock()
		if idle {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return ErrClosed
		case <-s.metaIdle:
		}
	}
}

func (s *sharedStream) removePendingLocked(p *streamPending) {
	if p.hasNum {
		if s.pendingNum[p.num] != p {
			return
		}
		delete(s.pendingNum, p.num)
	} else {
		if s.pendingTok[p.tok] != p {
			return
		}
		delete(s.pendingTok, p.tok)
	}
	s.inFlight--
}

func (s *sharedStream) finishMuxJobLocked(j *muxJob, err error) {
	if j.muxFinished {
		return
	}
	if j.muxStop != nil {
		j.muxStop()
		j.muxStop = nil
	}
	for _, p := range j.muxPending {
		s.removePendingLocked(p)
	}
	j.muxPending = nil
	if err == errMuxCanceled && j.ctx.Err() != nil {
		err = j.ctx.Err()
	}
	j.muxFinished = true
	j.muxErr = err
	s.signalMetaIdle()
	if j.muxUsers == 0 {
		j.done <- streamAttemptResult(j.phase, err)
	}
}

func (s *sharedStream) releaseMuxJobLocked(j *muxJob) {
	j.muxUsers--
	if j.muxUsers == 0 && j.muxFinished {
		j.done <- streamAttemptResult(j.phase, j.muxErr)
	}
}

func (s *sharedStream) failAllPending(err error) {
	s.muxMu.Lock()
	defer s.muxMu.Unlock()
	s.failAllPendingLocked(err)
}

func (s *sharedStream) failAllPendingLocked(err error) {
	for _, b := range s.barriers {
		s.finishMuxJobLocked(b.job, err)
	}
	s.barriers = nil
	for _, p := range s.pendingNum {
		s.finishMuxJobLocked(p.job, err)
	}
	for _, p := range s.pendingTok {
		s.finishMuxJobLocked(p.job, err)
	}
	s.signalMetaIdle()
}

// failMuxConn retires only the socket that failed. In particular a reader
// unblocked by cancellation must not close a replacement socket. If canceled
// is set, its cancellation must still belong to a live job on this socket.
func (s *sharedStream) failMuxConn(cn wireConn, canceled *muxJob, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.muxMu.Lock()
	defer s.muxMu.Unlock()
	if s.cn != cn || (canceled != nil && canceled.muxFinished) {
		return
	}
	s.retireMuxConnLocked(cn, err, muxWireFault{})
}

type muxWireFault struct {
	owner *muxJob
	err   error
}

// Both locks are held. Only the owner, if known, gets the explicit wire fault.
func (s *sharedStream) retireMuxConnLocked(cn wireConn, err error, fault muxWireFault) {
	s.cn = nil
	// Return the lease before waking jobs that may immediately retry or send.
	_ = cn.closeSilent()
	if s.closed.Load() || s.c.closed.Load() {
		err = ErrClosed
	} else if fault.owner != nil {
		s.finishMuxJobLocked(fault.owner, fault.err)
	}
	s.failAllPendingLocked(err)
}

func (s *sharedStream) failQueued(err error) {
	s.qMu.Lock()
	q := s.queue
	s.queue = nil
	s.qMu.Unlock()
	for _, j := range q {
		if j != nil {
			j.done <- err
		}
	}
	select {
	case s.hasSpace <- struct{}{}:
	default:
	}
}

func (s *sharedStream) readerLoop() {
	defer s.wg.Done()
	for {
		s.mu.Lock()
		s.muxMu.Lock()
		cn := s.cn
		busy := s.inFlight != 0 || len(s.barriers) != 0
		s.muxMu.Unlock()
		s.mu.Unlock()
		if cn == nil || !busy {
			select {
			case <-s.stop:
				return
			case <-s.readWake:
			}
			continue
		}
		if err := s.readMuxFrame(cn); err != nil {
			s.failMuxConn(cn, nil, err)
		}
	}
}

// lockMuxConn acquires the mux lock only for the current socket. Lock order
// is mu before muxMu, including when a failed socket is detached.
func (s *sharedStream) lockMuxConn(cn wireConn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cn != cn {
		return false
	}
	s.muxMu.Lock()
	return true
}

func (s *sharedStream) readMuxFrame(cn wireConn) error {
	if err := prepareMuxRead(cn, s.c.rt.readTimeout); err != nil {
		return wrapTransport(err)
	}
	// Clear before releasing credit/idle, which can hand the reader to text I/O.
	var rr protocolReader = wireProtocolReader{c: cn}
	if c := concreteStreamConn(cn); c != nil {
		rr = c
	}
	sr, sliceOK := rr.(sliceReader)
	line, err := readProtocolLine(rr, sr, sliceOK)
	if err != nil {
		clearReadDeadline(cn)
		return wrapRecvError(fmt.Errorf("recv: %w", err))
	}
	if isMetaNoopLine(line) {
		clearReadDeadline(cn)
		return s.handleMuxMN(cn)
	}
	if fault := forecastCommonFaultLine(line); fault != nil {
		clearReadDeadline(cn)
		return s.handleMuxFault(cn, line, fault)
	}
	num, hasNum, tok := scanMetaOpaque(line)
	if !s.lockMuxConn(cn) {
		clearReadDeadline(cn)
		return nil
	}
	var p *streamPending
	if hasNum {
		p = s.pendingNum[num]
	} else if len(tok) > 0 {
		p = s.pendingTok[string(tok)]
	}
	if p == nil {
		s.muxMu.Unlock()
		clearReadDeadline(cn)
		return fmt.Errorf("unmatched meta opaque response: %w", ErrMalformedResponse)
	}
	if p.delivered {
		s.muxMu.Unlock()
		clearReadDeadline(cn)
		return fmt.Errorf("duplicate meta opaque response: %w", ErrMalformedResponse)
	}
	j := p.job
	j.muxUsers++ // Claim the destination before dropping the lock for body I/O.
	s.muxMu.Unlock()

	err = p.readReply(rr, line)
	clearReadDeadline(cn)

	s.muxMu.Lock()
	defer s.muxMu.Unlock()
	defer s.releaseMuxJobLocked(j)
	if j.muxFinished {
		return nil // Cancellation/close owns completion, once this claim is released.
	}
	if err != nil {
		return wrapRecvError(err) // Keep credit until the reader retires the socket.
	}
	// Keep credit until the last reply has been checked under muxMu. If
	// another job is registered, buffered bytes may belong to that job.
	if s.inFlight == 1 && len(s.barriers) == 0 {
		if err := checkResponseBoundary(cn, nil); err != nil {
			return err
		}
	}
	if !j.muxBarrier {
		s.finishMuxJobLocked(j, nil)
	} else {
		p.delivered = true
	}
	return nil
}

func (s *sharedStream) handleMuxFault(cn wireConn, line []byte, fault error) error {
	num, hasNum, tok := scanMetaOpaque(line)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cn != cn {
		return nil
	}
	s.muxMu.Lock()
	defer s.muxMu.Unlock()

	var p *streamPending
	var owner *muxJob
	switch {
	case hasNum:
		p = s.pendingNum[num]
	case len(tok) > 0:
		p = s.pendingTok[string(tok)]
	default:
		owner = s.soleMuxJobLocked()
	}
	if p != nil {
		if p.delivered {
			return fmt.Errorf("duplicate meta opaque response: %w", ErrMalformedResponse)
		}
		owner = p.job
	}
	if owner == nil || !isChargeMetaFault(fault) || errors.Is(fault, ErrServerError) {
		s.retireMuxConnLocked(cn, errMuxIncomplete, muxWireFault{owner: owner, err: fault})
		return nil
	}
	if owner.muxBarrier {
		if p != nil {
			p.delivered = true
		}
		if owner.muxFault == nil {
			owner.muxFault = fault
		}
		return nil
	}
	if s.inFlight == 1 && len(s.barriers) == 0 {
		fault = checkResponseBoundary(cn, fault)
		if errors.Is(fault, ErrMalformedResponse) {
			return fault
		}
	}
	s.finishMuxJobLocked(owner, fault)
	return nil
}

// A quiet reply can be suppressed, and opaque replies need not be in order.
// An untagged fault is attributable only when all outstanding work is one job.
func (s *sharedStream) soleMuxJobLocked() *muxJob {
	var owner *muxJob
	for _, b := range s.barriers {
		if owner != nil && owner != b.job {
			return nil
		}
		owner = b.job
	}
	for _, p := range s.pendingNum {
		if owner != nil && owner != p.job {
			return nil
		}
		owner = p.job
	}
	for _, p := range s.pendingTok {
		if owner != nil && owner != p.job {
			return nil
		}
		owner = p.job
	}
	return owner
}

// readReply decodes a non-fault reply while the reader holds the job's destination claim.
func (p *streamPending) readReply(rr protocolReader, line []byte) error {
	j := p.job
	resp := j.resp
	if p.prep != nil {
		if err := validateMetaBodyLength(line); err != nil {
			return err
		}
		return resp.fillMetaPipe(rr, line)
	}
	if resp.metaItem != nil {
		err := resp.fillMetaItem(rr, line) // Validates the length before touching the destination.
		resp.metaFilled = err == nil
		if err != nil {
			return err
		}
	} else {
		if err := validateMetaBodyLength(line); err != nil {
			return err
		}
		resp.rawLines = resp.rawLines[:0]
		if _, err := resp.appendDataBlock(rr, line); err != nil {
			return err
		}
	}
	if !j.muxBarrier {
		if err := finishMetaSingleReply(j.req, resp); err != nil {
			return err
		}
	}
	if resp.afterRecv != nil {
		return resp.afterRecv(resp)
	}
	return nil
}

func (s *sharedStream) handleMuxMN(cn wireConn) error {
	if !s.lockMuxConn(cn) {
		return nil
	}
	defer s.muxMu.Unlock()
	if len(s.barriers) == 0 {
		return fmt.Errorf("unexpected MN: %w", ErrMalformedResponse)
	}
	j := s.barriers[0].job
	err := j.muxFault
	if len(s.barriers) == 1 && s.inFlight == len(j.muxPending) {
		err = checkResponseBoundary(cn, err)
		if errors.Is(err, ErrMalformedResponse) {
			return err
		}
	}
	if j.resp.metaPipeDst != nil {
		err = finishMetaWaveResults(j.resp, err)
		if errors.Is(err, ErrMalformedResponse) {
			return err
		}
	} else if err == nil {
		if err = finishMetaSingleReply(j.req, j.resp); err != nil {
			return err
		}
	}
	s.barriers[0] = streamBarrier{}
	s.barriers = s.barriers[1:]
	s.finishMuxJobLocked(j, err)
	return nil
}

func (s *sharedStream) maxCredit() int {
	if s.maxInFlight > 0 {
		return s.maxInFlight
	}
	return _defaultStreamCredit
}

func (s *sharedStream) waitMetaWriteCredit(j *streamJob, cost int) error {
	for {
		if err := j.ctx.Err(); err != nil {
			return err
		}
		if s.closed.Load() {
			return ErrClosed
		}
		s.muxMu.Lock()
		left := s.maxCredit() - s.inFlight
		// Bound barrier-only jobs too. Oversized waves run alone.
		available := (s.inFlight == 0 && len(s.barriers) == 0) ||
			(cost <= left && len(s.barriers) < s.maxCredit())
		s.muxMu.Unlock()
		if available {
			return nil
		}
		select {
		case <-j.ctx.Done():
			return j.ctx.Err()
		case <-s.stop:
			return ErrClosed
		case <-s.metaIdle:
		}
	}
}

// Each job has its own write/cancel window. Replies still overlap subsequent
// writes on the same socket, but one job's write deadline cannot govern others.
func (s *sharedStream) writeMetaWindow(job *streamJob) {
	j := &muxJob{streamJob: job}
	if err := s.waitMetaWriteCredit(job, metaJobCreditCost(job)); err != nil {
		j.done <- err
		return
	}
	cn, err := s.ensureConn(j.ctx)
	if err != nil {
		j.done <- classifyDispatchAcquire(j.ctx, err)
		return
	}
	if err := j.ctx.Err(); err != nil {
		j.done <- err
		return
	}

	// Do not rewrite the pooled request: a retry or classic fallback still
	// needs the original frame, including its quiet barrier.
	req := *j.req
	if j.resp.metaPipeDst == nil {
		req.rawBox = nil
		req.rawPut = nil
	}
	pending, barrier, err := s.metaWriteEntries(j, &req)
	if err != nil {
		j.done <- err
		return
	}
	j.resp.maxValueBytes = s.c.valueLimit()
	if err = s.registerMuxJob(cn, j, pending, barrier); err != nil {
		j.done <- err
		return
	}

	stop, err := prepareMuxWrite(j.ctx, cn, s.c.rt.writeTimeout)
	if err == nil {
		j.phase = _sendUncertain
		err = req.sendReady(j.ctx, cn)
		if err == nil {
			j.phase = _sendComplete
		}
		stop()
	}
	if err != nil {
		err = wrapTransport(fmt.Errorf("send: %w", err))
		if j.ctx.Err() != nil {
			s.failMuxConn(cn, nil, errMuxCanceled)
		} else {
			s.failMuxConn(cn, nil, err)
		}
	}
	s.muxMu.Lock()
	if err != nil && j.muxErr == nil {
		j.muxErr = err // A fast reply can precede a write reporting a failure.
	}
	if !j.muxFinished && j.ctx.Done() != nil {
		j.muxStop = context.AfterFunc(j.ctx, func() {
			// Retire the socket so a late reply cannot match a reused opaque.
			s.failMuxConn(cn, j, errMuxCanceled)
		})
	}
	s.releaseMuxJobLocked(j)
	s.muxMu.Unlock()
}

var errMuxCanceled = fmt.Errorf(
	"shared meta socket retired after another request canceled: %w",
	ErrTransport,
)

// A collateral failure is retryable subject to send phase and replay safety,
// but it is not evidence that the node is unhealthy.
var errMuxIncomplete = fmt.Errorf(
	"shared meta exchange incomplete after socket retirement: %w",
	ErrTransport,
)

func metaJobCreditCost(j *streamJob) int {
	if j.resp.metaPipeDst == nil {
		return 1
	}
	n := 0
	for i := range j.resp.metaPipeGroup {
		if !j.resp.metaPipeGroup[i].noop {
			n++
		}
	}
	return max(n, 1)
}

func (s *sharedStream) metaWriteEntries(j *muxJob, req *request) ([]*streamPending, bool, error) {
	if j.resp.metaPipeDst == nil {
		barrier := j.isQuietMeta()
		if barrier && bytes.HasSuffix(req.raw, _MnCRLFBytes) {
			req.raw = req.raw[:len(req.raw)-len(_MnCRLFBytes)]
			req.tail = _MnCRLFBytes
		}
		num, hasNum, tok, err := s.ensureJobOpaque(&streamJob{req: req})
		return []*streamPending{{job: j, num: num, hasNum: hasNum, tok: tok}}, barrier, err
	}
	group := j.resp.metaPipeGroup
	pending := make([]*streamPending, 0, len(group))
	for i := range group {
		p := &group[i]
		if p.noop {
			continue
		}
		num, hasNum, tok, ok := preparedMetaOpaque(p)
		if !ok {
			return nil, false, fmt.Errorf("batch op missing opaque: %w", ErrInvalidArgument)
		}
		pending = append(
			pending,
			&streamPending{job: j, prep: p, num: num, hasNum: hasNum, tok: tok},
		)
	}
	return pending, true, nil
}

func (s *sharedStream) registerMuxJob(
	cn wireConn,
	j *muxJob,
	pending []*streamPending,
	barrier bool,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.muxMu.Lock()
	defer s.muxMu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	if s.cn != cn {
		return fmt.Errorf("shared socket retired before write: %w", errMuxIncomplete)
	}
	for i, p := range pending {
		var collision bool
		if p.hasNum {
			_, collision = s.pendingNum[p.num]
			if !collision {
				s.pendingNum[p.num] = p
			}
		} else {
			_, collision = s.pendingTok[p.tok]
			if !collision {
				s.pendingTok[p.tok] = p
			}
		}
		if collision {
			for _, added := range pending[:i] {
				s.removePendingLocked(added)
			}
			return fmt.Errorf("duplicate opaque: %w", ErrInvalidArgument)
		}
		s.inFlight++
	}
	j.muxPending = pending
	j.muxUsers = 1 // The writer still owns req/resp until send and watcher cleanup finish.
	j.muxBarrier = barrier
	if barrier {
		s.barriers = append(s.barriers, streamBarrier{job: j})
	}
	s.signalReadWake()
	return nil
}
