package memcached

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var errPoolClosed = errors.New("connection pool is closed")

// connPool is the idle set for one node: get takes or dials, put parks or closes at the idle cap.
// Idle reuse is LIFO (hot end) so recently used sockets stay warm.
type connPool struct {
	// mu guards idle, waitCh, cleanerCh, and the closed* / idle* counters below.
	// Named field (not embedded) per Uber: Zero-value Mutexes are Valid.
	mu sync.Mutex

	maxIdle, maxOpen int
	maxLifetime      time.Duration
	maxIdleTime      time.Duration

	udpHistory *udpPortHistory // guarded by mu; allocated only for UDP

	sockets        map[wireConn]struct{} // live sockets, including checked out and shared
	warmed         atomic.Bool
	maxStreams     int
	streamOpen     int        // live or reserved streams; guarded by mu
	idle           []wireConn // LIFO stack; last element is hottest
	createConn     func(ctx context.Context) (wireConn, error)
	createReserved func(ctx context.Context, release func()) (cn wireConn, pending bool, err error)
	open           atomic.Int32
	closed         atomic.Bool
	// closedCh is closed once so get waiters unblock (unbuffered).
	closedCh chan struct{}
	// Only multi-session constructors compete for this token. Single checkouts
	// (including replacements in existing pools) must remain independent.
	sessionBuild chan struct{}
	// cleanerCh wakes the idle reaper; size 1 so close/put never block on send.
	cleanerCh   chan struct{}
	cleanerNext time.Time      // next scheduled scan, in the pool clock
	cleanerWG   sync.WaitGroup // joins the cleaner and background MinIdle refill
	warming     bool           // under mu; only one MinIdle refill at a time
	refillAfter time.Time      // earliest next refill, in the timer clock
	// waitCh wakes MaxOpen waiters after open-- or an idle push (unbuffered;
	// closed and replaced under mu). Non-nil only while at least one get waits.
	waitCh chan struct{}
	// beforeWait runs after waitCh is published and mu is dropped, before select.
	// Tests only; nil in production.
	beforeWait func(*connPool)

	// lifeCtx is canceled before socket shutdown and worker joins.
	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	closedIdleCap  int64
	closedIdleAge  int64
	closedLifetime int64
	idleHits       int64
	idleMisses     int64

	minIdle int

	server    Server
	onAcquire func(PoolEvent) // MaxOpen slot-wait only
	now       clockFunc
}

// newConnPool constructs an empty idle pool that dials through createConn.
func newConnPool(
	maxIdle, maxOpen int,
	maxLifetime, maxIdleTime time.Duration,
	createConn func(ctx context.Context) (wireConn, error),
) *connPool {
	idleCap := max(maxIdle, 1)
	if maxOpen > 0 && idleCap > maxOpen {
		idleCap = maxOpen
	}
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	p := &connPool{
		maxIdle:      maxIdle,
		maxOpen:      maxOpen,
		maxLifetime:  maxLifetime,
		maxIdleTime:  maxIdleTime,
		idle:         make([]wireConn, 0, idleCap),
		createConn:   createConn,
		closedCh:     make(chan struct{}),
		sessionBuild: make(chan struct{}, 1),
		lifeCtx:      lifeCtx,
		lifeCancel:   lifeCancel,
		now:          time.Now,
	}

	return p
}

// mergeDialContext returns a context canceled when either the caller context or
// the pool lifecycle ends. The returned cancel must be called.
func (p *connPool) mergeDialContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.lifeCtx == nil {
		return context.WithCancel(ctx)
	}
	return withLifetime(ctx, p.lifeCtx)
}

// closePool is the standalone stop-and-join path. Client shutdown stops every
// pool and stream before it waits for any individual worker.
func (p *connPool) closePool() error {
	p.stopPool()
	p.cleanerWG.Wait()
	return nil
}

func (p *connPool) stopPool() {
	p.mu.Lock()
	if p.closed.Load() {
		p.mu.Unlock()
		return
	}
	p.closed.Store(true)
	close(p.closedCh)
	p.signalWaitersLocked()
	idle, sockets := p.idle, p.sockets
	p.idle, p.sockets = nil, nil
	p.mu.Unlock()

	if p.lifeCancel != nil {
		p.lifeCancel()
	}
	// Close idle sockets before releasing their slots, and do not send QUIT:
	// sockets may be under backpressure during shutdown.
	for _, cn := range idle {
		if cn != nil {
			delete(sockets, cn)
			_ = cn.closeSilent()
			p.releaseOpen()
		}
	}
	for cn := range sockets {
		_ = cn.closeSilent()
		// Checkouts retain ownership of accounting until put/discard.
	}
}

// trackConn publishes a newly opened socket before its consumer can start I/O.
func (p *connPool) trackConn(cn wireConn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return false
	}
	if p.sockets == nil {
		p.sockets = make(map[wireConn]struct{})
	}
	p.sockets[cn] = struct{}{}
	return true
}

func (p *connPool) untrackConn(cn wireConn) {
	p.mu.Lock()
	delete(p.sockets, cn)
	p.mu.Unlock()
}

type udpPortSet [1 << 10]uint64 // one bit per uint16 port; zero means unknown

func (s *udpPortSet) contains(port uint16) bool {
	return s[port/64]&(uint64(1)<<(port%64)) != 0
}

// udpPortHistory tracks ports of sockets that may have sent, not failed dial
// candidates. UDP's MaxOpen=1 ensures retirements are recorded in epoch order.
// Keep the newest epoch separate: within it, the allocator still has unique IDs.
type udpPortHistory struct {
	epoch  uint64
	latest udpPortSet
	prior  *udpPortSet // union of all epochs before epoch; never expires
}

func (p *connPool) rememberUDPPortLocked(port uint16, epoch uint64) {
	h := p.udpHistory
	if h == nil {
		h = &udpPortHistory{epoch: epoch}
		p.udpHistory = h
	} else if h.epoch != epoch {
		if h.prior == nil {
			h.prior = new(udpPortSet)
		}
		for i, word := range h.latest {
			h.prior[i] |= word
		}
		clear(h.latest[:])
		h.epoch = epoch
	}
	h.latest[port/64] |= uint64(1) << (port % 64)
}

func (p *connPool) closeAndRelease(cn wireConn) error {
	c, ok := cn.(*conn)
	udpUsed := ok && isUDPNetwork(c.network) && len(c.udpOut) >= _udpHeaderSize
	var port uint16
	if udpUsed {
		port = udpLocalPort(c)
	}
	err := cn.closeSilent()
	p.mu.Lock()
	if udpUsed {
		p.rememberUDPPortLocked(port, c.udpEpoch)
	}
	delete(p.sockets, cn)
	p.open.Add(-1)
	p.signalWaitersLocked()
	p.mu.Unlock()
	return err
}

func (p *connPool) popIdleLocked() (wireConn, bool) {
	for {
		n := len(p.idle)
		if n == 0 {
			return nil, false
		}
		cn := p.idle[n-1]
		p.idle[n-1] = nil
		p.idle = p.idle[:n-1]
		if cn != nil {
			return cn, true
		}
	}
}

func (p *connPool) pushIdleLocked(cn wireConn) bool {
	if p.maxIdle <= 0 || len(p.idle) >= p.maxIdle {
		return false
	}
	p.idle = append(p.idle, cn)
	p.signalWaitersLocked()
	return true
}

// connReusable reports whether cn is still within maxLifetime and maxIdleTime.
func (p *connPool) connReusable(cn wireConn) bool {
	if cn == nil || cn.isClosed() {
		return false
	}
	if p.maxLifetime <= 0 && p.maxIdleTime <= 0 {
		return true
	}
	now := resolveClock(p.now)()
	if p.maxLifetime > 0 {
		if _, expired := cn.expired(now.Add(-p.maxLifetime)); expired {
			return false
		}
	}
	if p.maxIdleTime > 0 {
		if _, idle := cn.idle(now.Add(-p.maxIdleTime)); idle {
			return false
		}
	}
	return true
}

// closeIdle closes cn and decrements the open-connection count.
func (p *connPool) closeIdle(cn wireConn) {
	if cn == nil {
		return
	}
	_ = p.closeAndRelease(cn)
}

// closeReaped silently closes sockets the cleaner dropped from the idle set.
func (p *connPool) closeReaped(closing []wireConn) {
	for _, cn := range closing {
		if cn == nil {
			continue
		}
		_ = p.closeAndRelease(cn)
	}
}

// releaseOpen decrements open and wakes MaxOpen waiters.
// Always take mu after open--: a get may have decided to wait (open >= maxOpen)
// under mu before publishing waitCh; checking waiters without mu misses that window.
func (p *connPool) releaseOpen() {
	p.open.Add(-1)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.signalWaitersLocked()
}

// signalWaitersLocked wakes every get waiting for a free MaxOpen slot or idle conn.
func (p *connPool) signalWaitersLocked() {
	if p.waitCh == nil {
		return
	}
	close(p.waitCh)
	p.waitCh = nil
}

// reserveOpenSlotLocked increments open when under MaxOpen and the pool is open.
// Caller must hold p.mu. Returns false when closed or at capacity.
func (p *connPool) reserveOpenSlotLocked() bool {
	if p.closed.Load() || int(p.open.Load()) >= p.maxOpen {
		return false
	}
	p.open.Add(1)
	return true
}

// get returns an idle reusable conn or dials a new one, waiting if the pool is at maxOpen.
// OnAcquire fires only for MaxOpen slot waits (not idle hits or dials).
func (p *connPool) get(ctx context.Context) (wireConn, error) {
	return p.getLocked(ctx)
}

// getLocked checks out an idle conn or dials under MaxOpen.
func (p *connPool) getLocked(ctx context.Context) (wireConn, error) {
	// Context methods can reenter the pool. Only poll the channel under mu.
	done := ctx.Done()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		for {
			if p.closed.Load() {
				p.mu.Unlock()
				return nil, errPoolClosed
			}
			// Taking mu or closing a stale socket can race cancellation.
			select {
			case <-done:
				p.mu.Unlock()
				return nil, ctx.Err()
			default:
			}
			cn, ok := p.popIdleLocked()
			if !ok {
				break
			}
			if p.connReusable(cn) {
				p.idleHits++
				p.mu.Unlock()
				return cn, nil
			}
			p.mu.Unlock()
			p.closeIdle(cn)
			p.mu.Lock()
		}

		if int(p.open.Load()) >= p.maxOpen {
			if p.waitCh == nil {
				p.waitCh = make(chan struct{})
			}
			waitCh := p.waitCh
			beforeWait := p.beforeWait
			p.mu.Unlock()
			if beforeWait != nil {
				beforeWait(p)
			}
			if err := p.waitForSlot(ctx, done, waitCh); err != nil {
				return nil, err
			}
			continue
		}
		if !p.reserveOpenSlotLocked() {
			p.mu.Unlock()
			continue
		}
		p.idleMisses++
		p.mu.Unlock()

		return p.dialReserved(ctx, false /* stream */)
	}
}

func (p *connPool) waitForSlot(ctx context.Context, done, waitCh <-chan struct{}) error {
	start := resolveClock(p.now)()
	var err error
	select {
	case <-waitCh:
	case <-p.closedCh:
		err = errPoolClosed
	case <-done:
		err = ctx.Err()
	}
	if p.onAcquire != nil {
		p.onAcquire(PoolEvent{Server: p.server, Err: err, Duration: resolveClock(p.now)().Sub(start)})
	}
	return err
}

// dialReserved takes ownership of an already-reserved open slot.
func (p *connPool) dialReserved(ctx context.Context, stream bool) (wireConn, error) {
	dialCtx, cancel := p.mergeDialContext(ctx)
	defer cancel()
	release := p.releaseOpen
	if stream {
		release = func() {
			p.releaseStream()
			p.releaseOpen()
		}
	}
	var cn wireConn
	var err error
	var pending bool
	if p.createReserved != nil {
		cn, pending, err = p.createReserved(dialCtx, release)
	} else {
		cn, err = p.createConn(dialCtx)
	}
	if err != nil {
		if !pending {
			release()
		}
		if p.closed.Load() {
			return nil, errPoolClosed
		}
		return nil, err
	}
	if err = p.checkUDPReplacement(cn); err != nil {
		_ = cn.closeSilent()
		p.releaseOpen()
		return nil, err
	}
	cn.setConnPool(p)
	if !p.trackConn(cn) {
		if stream {
			p.releaseStream()
		}
		return nil, errors.Join(errPoolClosed, p.closeAndRelease(cn))
	}
	return cn, nil
}

// checkUDPReplacement prevents recycled IDs from matching late replies to any
// earlier epoch's local port in this pool. It is not a guard across pools, NAT
// mappings, or spoofed replies. No retired socket stays open; a rejected dial
// releases its existing MaxOpen slot without retrying here.
func (p *connPool) checkUDPReplacement(cn wireConn) error {
	c, ok := cn.(*conn)
	if !ok || !isUDPNetwork(c.network) {
		return nil
	}
	port := udpLocalPort(c)
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.udpHistory
	if h != nil && ((h.prior != nil && udpPortConflicts(h.prior, port)) ||
		(h.epoch != c.udpEpoch && udpPortConflicts(&h.latest, port))) {
		return fmt.Errorf("cannot verify distinct local UDP port %d from earlier epochs: %w", port, errUDPLocal)
	}
	return nil
}

// udpPortConflicts fails closed if either endpoint's port is unknown.
func udpPortConflicts(used *udpPortSet, port uint16) bool {
	return port == 0 || used.contains(0) || used.contains(port)
}

// tryStreamConn leases from the same open budget as ordinary checkouts, but
// never waits behind them. No request has been sent when it asks for fallback.
func (p *connPool) tryStreamConn(ctx context.Context) (wireConn, error) {
	done := ctx.Done()
	for {
		p.mu.Lock()
		if p.closed.Load() {
			p.mu.Unlock()
			return nil, errPoolClosed
		}
		select {
		case <-done:
			p.mu.Unlock()
			return nil, ctx.Err()
		default:
		}
		if p.streamOpen >= p.maxStreams {
			p.mu.Unlock()
			return nil, errNoStream
		}
		if cn, ok := p.popIdleLocked(); ok {
			if p.connReusable(cn) {
				p.streamOpen++
				p.mu.Unlock()
				p.scheduleMinIdle()
				return &streamLease{wireConn: cn, pool: p}, nil
			}
			p.mu.Unlock()
			p.closeIdle(cn)
			continue
		}
		if !p.reserveOpenSlotLocked() {
			p.mu.Unlock()
			return nil, errNoStream
		}
		p.streamOpen++
		p.mu.Unlock()
		cn, err := p.dialReserved(ctx, true /* stream */)
		if err != nil {
			return nil, err
		}
		p.scheduleMinIdle()
		return &streamLease{wireConn: cn, pool: p}, nil
	}
}

func (p *connPool) releaseStream() {
	p.mu.Lock()
	p.streamOpen--
	p.mu.Unlock()
}

// discard ends an exclusive checkout and releases its slot without parking it.
// A shared stream can close while I/O is active and must use closeAndRelease instead.
func (p *connPool) discard(cn wireConn) error {
	if cn == nil {
		return nil
	}
	if c, ok := cn.(*conn); ok {
		c.clearWriteBuffer()
		c.clearReadDatagram()
	}
	return p.closeAndRelease(cn)
}

// put parks a clean, deadline-free socket in the idle set (LIFO), or closes it.
// Every checkout must reach exactly one of put or discard.
func (p *connPool) put(cn wireConn) error {
	if cn == nil {
		return fmt.Errorf("pool put nil connection: %w", ErrInvalidArgument)
	}
	c, concrete := cn.(*conn)
	if concrete {
		// These checks cover bufio state, not unread bytes still in the kernel.
		clean := c.buffered() == 0 && c.checkDirectWrite() == nil && !udpConnEpochStale(c)
		c.clearWriteBuffer()
		// Single-fragment UDP replies can borrow udpIn through the exchange.
		c.clearReadDatagram()
		if !clean {
			return p.closeAndRelease(cn)
		}
	}
	if p.closed.Load() || cn.isClosed() || cn.setDeadline(_zeroTime) != nil {
		return p.closeAndRelease(cn)
	}
	if concrete && (p.maxIdleTime > 0 || p.maxLifetime > 0) {
		c.returnedAt = resolveClock(c.now)()
	}
	p.mu.Lock()
	if p.closed.Load() || cn.isClosed() {
		p.mu.Unlock()
		return p.closeAndRelease(cn)
	}
	if !p.pushIdleLocked(cn) {
		p.closedIdleCap++
		p.mu.Unlock()
		return p.closeAndRelease(cn)
	}
	// Warmup and the cleaner also publish their freshly dialed connections here.
	if p.sockets == nil {
		p.sockets = make(map[wireConn]struct{})
	}
	p.sockets[cn] = struct{}{}
	if p.maxLifetime > 0 || p.maxIdleTime > 0 {
		p.startCleanerLocked(cn)
	}
	p.mu.Unlock()
	return nil
}
