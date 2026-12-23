package memcached

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

// Keep the single-result call in TestMuxWriteCancelIsWriteOnlyAndJoinsWatcher.
func prepareMuxWrite(ctx context.Context, cn wireConn, timeout time.Duration) func() {
	stop, err := prepareMuxWriteChecked(ctx, cn, timeout)
	if err != nil {
		panic(err)
	}
	return stop
}

type streamDeadlineConn struct {
	closeTrackingConn
	writeErr      error
	cancel        context.CancelFunc
	reads, writes int
}

func (*streamDeadlineConn) setDeadline(time.Time) error     { return io.ErrClosedPipe }
func (*streamDeadlineConn) setReadDeadline(time.Time) error { return io.ErrClosedPipe }
func (cn *streamDeadlineConn) setWriteDeadline(time.Time) error {
	if cn.cancel != nil {
		cn.cancel()
	}
	return cn.writeErr
}

func (cn *streamDeadlineConn) readLine(byte) ([]byte, error) {
	cn.reads++
	return nil, io.EOF
}

func (cn *streamDeadlineConn) Write(b []byte) (int, error) {
	cn.writes++
	return len(b), nil
}

func newDeadlineStream(t *testing.T, cn *streamDeadlineConn) *sharedStream {
	t.Helper()
	pool := &connPool{streamOpen: 1}
	pool.open.Store(1)
	s := &sharedStream{
		c:    &Client{rt: &runtime{readTimeout: time.Second, writeTimeout: time.Second}},
		cn:   &streamLease{wireConn: cn, pool: pool},
		stop: make(chan struct{}),
	}
	s.initMux()
	t.Cleanup(func() {
		if s.cn != nil || !cn.isClosed() || pool.open.Load() != 0 || pool.streamOpen != 0 {
			t.Error("failed socket or stream lease still held")
		}
		equal(t, 0, cn.reads)
		equal(t, 0, s.inFlight)
		hasLen(t, s.barriers, 0)
		hasLen(t, s.pendingNum, 0)
		hasLen(t, s.pendingTok, 0)
	})
	return s
}

func checkStreamDeadlineError(t *testing.T, job *streamJob, phase sendPhase) {
	t.Helper()
	err := awaitStream(t, job.done)
	isErrorIs(t, err, ErrTransport)
	isErrorIs(t, err, io.ErrClosedPipe)
	var attempt *streamAttemptError
	if phase == sendNone {
		isFalse(t, errors.As(err, &attempt))
	} else {
		equal(t, phase, requireType[*streamAttemptError](t, err).phase)
	}
}

func TestSharedStreamDeadlineTextBatch(t *testing.T) {
	cn := &streamDeadlineConn{}
	s := newDeadlineStream(t, cn)
	batch := make([]*streamJob, 2)
	for i := range batch {
		batch[i] = &streamJob{ctx: context.Background(), req: &request{raw: []byte("delete k\r\n")}, resp: &response{}, done: make(chan error, 1)}
	}
	s.runBatch(batch)
	for _, j := range batch {
		checkStreamDeadlineError(t, j, sendNone)
	}
	equal(t, 0, cn.writes)
}

func TestSharedStreamDeadlineMuxWrite(t *testing.T) {
	cn := &streamDeadlineConn{writeErr: io.ErrClosedPipe}
	s := newDeadlineStream(t, cn)
	job := &streamJob{
		ctx: context.Background(), req: &request{raw: []byte("md k O1 q\r\nmn\r\n")},
		resp: &response{endIndicator: _endIndicatorQuietBarrier}, done: make(chan error, 1),
	}
	s.writeMetaWindow(job)
	checkStreamDeadlineError(t, job, sendNone)
	equal(t, 0, cn.writes)
}

func TestSharedStreamDeadlineMuxWriteCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cn := &streamDeadlineConn{writeErr: io.ErrClosedPipe, cancel: cancel}
	s := newDeadlineStream(t, cn)
	job := &streamJob{ctx: ctx, req: &request{raw: []byte("md k O1\r\n")}, resp: &response{}, done: make(chan error, 1)}
	s.writeMetaWindow(job)
	equal(t, context.Canceled, awaitStream(t, job.done))
	equal(t, 0, cn.writes)
}

func TestSharedStreamDeadlineMuxReadWaitsForWriter(t *testing.T) {
	cn := &streamDeadlineConn{}
	s := newDeadlineStream(t, cn)
	j := &muxJob{streamJob: &streamJob{ctx: context.Background(), done: make(chan error, 1)}}
	noError(t, s.registerMuxJob(s.cn, j, []*streamPending{{job: j, tok: "token"}}, false))
	s.wg.Add(1)
	go s.readerLoop()
	defer func() { close(s.stop); s.wg.Wait() }()
	awaitStream(t, s.metaIdle)
	s.muxMu.Lock()
	premature := len(j.done) != 0
	j.phase = sendComplete
	s.releaseMuxJobLocked(j)
	s.muxMu.Unlock()
	isFalse(t, premature)
	checkStreamDeadlineError(t, j.streamJob, sendComplete)
}
