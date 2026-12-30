package memcached

import (
	"context"
	"sync"
	"sync/atomic"
)

// streamJob is one exclusive request/response wave on a shared stream.
// Single-op jobs set req/resp; pipeline waves set run instead.
type streamJob struct {
	ctx  context.Context
	node *addr
	req  *request
	resp *response
	// run executes an exclusive multi-frame wave on the stream connection.
	// When non-nil, req/resp are ignored and the job is not write-coalesced
	// with sibling single-ops (fairness: huge waves do not absorb small jobs).
	run         func(ctx context.Context, cn wireConn) error
	done        chan error
	coalescible bool
}

// sharedStream is one hot connection. Meta mg/ms/md/ma and Meta().Batch
// multiplex by opaque with write-while-read up to maxInFlight. Text single-ops
// write-coalesce with ordered reads once meta in-flight is idle.
type sharedStream struct {
	c           *Client
	pool        *connPool
	maxInFlight int

	mu     sync.Mutex
	cn     wireConn
	closed atomic.Bool
	stop   chan struct{}
	wg     sync.WaitGroup

	// Mutex queue replaces a buffered channel (Uber: channel size 0 or 1).
	// hasWork/hasSpace are size-1 wake signals for the consumer and producers.
	qMu      sync.Mutex
	queue    []*streamJob
	hasWork  chan struct{}
	hasSpace chan struct{}

	// Meta opaque mux state (writer + reader).
	muxMu      sync.Mutex
	pendingNum map[uint64]*streamPending
	pendingTok map[string]*streamPending
	barriers   []streamBarrier
	inFlight   int
	readWake   chan struct{}
	metaIdle   chan struct{}
}

const _defaultStreamCredit = 256

func (c *Client) streamCount() int {
	if c == nil || c.rt == nil {
		return 0
	}
	return c.rt.sharedStreams
}

func (c *Client) ensureNodeStreams(node *addr) []*sharedStream {
	if c == nil || c.closed.Load() || c.streamCount() <= 0 || node == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// Close or membership retirement may have won the race.
	if c.closed.Load() || node.isRetired() {
		return nil
	}
	key := node.id()
	if existing := c.streams[key]; len(existing) > 0 {
		return existing
	}
	pool, err := c.poolForNodeLocked(node)
	if err != nil {
		return nil
	}
	if c.streams == nil {
		c.streams = make(map[string][]*sharedStream, len(c.addrs))
	}
	n := c.rt.sharedStreams
	out := make([]*sharedStream, 0, n)
	maxIn := c.rt.maxInFlightWrites
	if maxIn <= 0 {
		maxIn = _defaultStreamCredit
	}
	for i := 0; i < n; i++ {
		// Grow on demand above the default credit. tryPush enforces the
		// configured queue limit independently of the initial capacity.
		s := &sharedStream{
			c:           c,
			pool:        pool,
			maxInFlight: maxIn,
			stop:        make(chan struct{}),
			queue:       make([]*streamJob, 0, min(maxIn, _defaultStreamCredit)),
			hasWork:     make(chan struct{}, 1),
			hasSpace:    make(chan struct{}, 1),
		}
		s.initMux()
		s.wg.Add(2)
		go s.loop()
		go s.readerLoop()
		out = append(out, s)
	}
	c.streams[key] = out
	return out
}

func (c *Client) pickStream(node *addr) *sharedStream {
	streams := c.ensureNodeStreams(node)
	if streams == nil {
		return nil
	}
	n := len(streams)
	if n == 0 {
		return nil
	}
	u := c.streamRR.Add(1) % uint64(n)
	if u > uint64(^uint(0)>>1) {
		return streams[0]
	}
	return streams[int(u)]
}

// detachRemovedStreams drops hot streams whose node id is absent from keep.
// Caller holds c.mu. Close the returned streams only after releasing c.mu.
func (c *Client) detachRemovedStreams(keep map[string]struct{}) []*sharedStream {
	if len(c.streams) == 0 {
		return nil
	}
	var dropped []*sharedStream
	for id, group := range c.streams {
		if _, ok := keep[id]; ok {
			continue
		}
		dropped = append(dropped, group...)
		delete(c.streams, id)
	}
	return dropped
}

// streamLease returns the pool slot through either stream-close path (normal
// discard or mux failure), without parking a stream socket back into idle.
type streamLease struct {
	wireConn

	pool *connPool
	once sync.Once
}

var _ wireConn = (*streamLease)(nil)

// concreteStreamConn unwraps only the lease; lifecycle operations must still use the lease.
func concreteStreamConn(cn wireConn) *conn {
	if lease, ok := cn.(*streamLease); ok {
		cn = lease.wireConn
	}
	c, ok := cn.(*conn)
	if !ok {
		return nil
	}
	return c
}

func (cn *streamLease) Close() error           { return cn.closeSilent() }
func (cn *streamLease) release() error         { return cn.closeSilent() }
func (cn *streamLease) getConnPool() *connPool { return nil }

func (cn *streamLease) closeSilent() (err error) {
	cn.once.Do(func() {
		// A mux reader or writer may still be unwinding; do not wipe buffers here.
		err = cn.pool.closeAndRelease(cn.wireConn)
		cn.pool.releaseStream()
	})
	return err
}

func (cn *streamLease) buffered() int {
	if raw, ok := cn.wireConn.(interface{ buffered() int }); ok {
		return raw.buffered()
	}
	return 0
}

func (s *sharedStream) stopStream() {
	if s == nil || !s.closed.CompareAndSwap(_stateOpen, _stateClosed) {
		return
	}
	close(s.stop)
	// Drop the socket first so in-flight mux reads/writes abort, then fail
	// waiters. Discard before Wait so callers are not stuck on a live read.
	s.discardConn()
	select {
	case s.hasWork <- struct{}{}:
	default:
	}
	select {
	case s.hasSpace <- struct{}{}:
	default:
	}
	s.signalReadWake()
	s.signalMetaIdle()
	s.failAllPending(ErrClosed)
	s.failQueued(ErrClosed)
}

// Only the stream writer calls ensureConn. The reader and shutdown may detach
// the current socket, but neither must wait for a dial under s.mu.
func (s *sharedStream) ensureConn(ctx context.Context) (wireConn, error) {
	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	if s.cn != nil && !s.cn.isClosed() {
		cn := s.cn
		s.mu.Unlock()
		if s.pool != nil {
			s.pool.scheduleMinIdle()
		}
		return cn, nil
	}
	old := s.cn
	s.cn = nil
	s.mu.Unlock()
	if old != nil {
		_ = old.closeSilent()
	}
	cn, err := s.pool.tryStreamConn(ctx)
	if err != nil {
		if s.c.closed.Load() || s.closed.Load() {
			return nil, ErrClosed
		}
		return nil, err
	}
	s.mu.Lock()
	if s.closed.Load() || s.c.closed.Load() || cn.isClosed() {
		s.mu.Unlock()
		_ = cn.closeSilent()
		return nil, ErrClosed
	}
	s.cn = cn
	s.mu.Unlock()
	return cn, nil
}

// tryPush enqueues job when under maxIn. ok means enqueued; closed means shutting down.
func (s *sharedStream) tryPush(job *streamJob, maxIn int) (ok, closed bool) {
	s.qMu.Lock()
	defer s.qMu.Unlock()
	if s.closed.Load() {
		return false, true
	}
	if len(s.queue) >= maxIn {
		return false, false
	}
	s.queue = append(s.queue, job)
	select {
	case s.hasWork <- struct{}{}:
	default:
	}
	return true, false
}

func (s *sharedStream) pushJob(ctx context.Context, job *streamJob) error {
	// Evaluate caller-supplied Context methods outside the queue lock.
	job.coalescible = job.run == nil && ctx.Done() == nil && !job.isMetaMux()
	maxIn := s.maxCredit()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return ErrClosed
		default:
		}
		ok, closed := s.tryPush(job, maxIn)
		if closed {
			return ErrClosed
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return ErrClosed
		case <-s.hasSpace:
		}
	}
}

// tryRemoveJob drops a still-queued job (caller cancel before write).
func (s *sharedStream) tryRemoveJob(job *streamJob) bool {
	if s == nil || job == nil {
		return false
	}
	s.qMu.Lock()
	defer s.qMu.Unlock()
	for i, j := range s.queue {
		if j != job {
			continue
		}
		copy(s.queue[i:], s.queue[i+1:])
		s.queue[len(s.queue)-1] = nil
		s.queue = s.queue[:len(s.queue)-1]
		select {
		case s.hasSpace <- struct{}{}:
		default:
		}
		return true
	}
	return false
}

func (s *sharedStream) popJob(coalescing bool) (*streamJob, bool) {
	s.qMu.Lock()
	defer s.qMu.Unlock()
	for len(s.queue) > 0 {
		job := s.queue[0]
		// A rejected successor must remain visible to tryRemoveJob throughout.
		if coalescing && job != nil && !job.coalescible {
			return nil, false
		}
		s.queue[0] = nil
		s.queue = s.queue[1:]
		select {
		case s.hasSpace <- struct{}{}:
		default:
		}
		if job != nil {
			return job, true
		}
	}
	return nil, false
}

func (s *sharedStream) waitJob() (*streamJob, bool) {
	for {
		if job, ok := s.popJob(false /* coalescing */); ok {
			return job, true
		}
		select {
		case <-s.stop:
			if job, ok := s.popJob(false /* coalescing */); ok {
				return job, true
			}
			return nil, false
		case <-s.hasWork:
		}
	}
}
