package memcached

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// SessionPool owns a fixed number of Sessions bound to one node chosen at
// create time (via key routing or On(server)). Membership remaps do not move
// the pool; replacements reopen on that same node. SessionPool is safe for
// concurrent Do; a leased Session is not (exclusive until the Do callback
// returns). Its size is bounded by the node's effective classic connection
// capacity (MaxOpen minus the effective SharedStreams limit). A pool of that
// size owns the entire classic budget on its node, even between Do calls. Its
// callbacks must not call operations that need another classic checkout on
// that node. Leave headroom for such calls and give them a deadline: other
// checkouts can exhaust the remaining capacity.
type SessionPool struct {
	lifeCtx context.Context
	c       *Client
	cancel  context.CancelFunc

	waitCh chan struct{}

	server Server
	key    []byte // create-time routing key (empty for On().SessionPool)

	idle []*Session // a nil entry is a free lease slot that needs a replacement
	size int
	mu   sync.Mutex

	closed atomic.Bool
}

// SessionPool opens size stream sessions for key's current node and stays on
// that node for the pool lifetime. It keeps those connections checked out
// until Close. The caller must close the pool. UDP does not support session
// pools. size must not exceed the effective classic capacity for a node:
// Pool.MaxOpen minus the effective SharedStreams limit, even if no streams
// are currently connected. Other classic checkouts can still delay creation.
// A pool occupying the full classic budget allows no other classic checkout
// on that node until leases are released (normally by Close).
func (c *Client) SessionPool(ctx context.Context, key []byte, size int) (*SessionPool, error) {
	if err := c.textOpErr(ctx); err != nil {
		return nil, err
	}
	wired, box := c.nsKey(key)
	if err := c.checkKeyValue(wired, nil); err != nil {
		putBuilderBox(box)
		return nil, err
	}
	node, version, err := c.pickSessionNode(wired)
	putBuilderBox(box)
	if err != nil {
		return nil, err
	}
	p, err := c.sessionPoolOnAddr(ctx, node, size, &version)
	if err != nil {
		return nil, err
	}
	p.key = bytes.Clone(key)
	return p, nil
}

func (c *Client) sessionPoolOnAddr(
	ctx context.Context,
	node *addr,
	size int,
	routeVersion *uint64,
) (*SessionPool, error) {
	if err := c.sessionOpenErr(ctx, node); err != nil {
		return nil, err
	}
	if size <= 0 {
		return nil, fmt.Errorf("session pool size must be positive: %w", ErrInvalidArgument)
	}
	maxOpen := 100
	if c.rt != nil && c.rt.maxOpen > 0 {
		maxOpen = c.rt.maxOpen
	}
	streams := c.streamCount()
	if capacity := maxOpen - streams; size > capacity {
		return nil, fmt.Errorf(
			"session pool size %d exceeds classic capacity %d (Pool.MaxOpen %d minus %d shared streams): %w",
			size,
			capacity,
			maxOpen,
			streams,
			ErrInvalidArgument,
		)
	}
	if size > 1 {
		// Two partial pools can exhaust MaxOpen before either caller has a
		// handle to close. Serialize construction on this membership only.
		if err := c.sessionRouteErr(routeVersion); err != nil {
			return nil, err
		}
		pool, err := c.poolForNode(node)
		if err != nil {
			return nil, err
		}
		select {
		case pool.sessionBuild <- struct{}{}:
			defer func() { <-pool.sessionBuild }()
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.lifeCtx.Done():
			return nil, ErrClosed
		case <-pool.closedCh:
			if c.closed.Load() {
				return nil, ErrClosed
			}
			return nil, errServerRetired
		}
	}
	lifeCtx, cancel := context.WithCancel(context.Background())
	p := &SessionPool{
		c: c,

		server:  addrToServer(node),
		size:    size,
		lifeCtx: lifeCtx,
		cancel:  cancel,
		idle:    make([]*Session, 0, size),
	}
	for range size {
		session, err := c.sessionOnUsableAddr(ctx, node, routeVersion)
		if err != nil {
			_ = p.Close()
			return nil, err
		}
		p.idle = append(p.idle, session)
	}
	err := p.leaseErr(ctx)
	if err == nil {
		err = c.sessionTargetErr(node)
	}
	if err == nil {
		err = c.sessionRouteErr(routeVersion)
	}
	if err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

func (p *SessionPool) closedForLeases() bool {
	return p == nil || p.c == nil || p.closed.Load() || p.c.closed.Load()
}

func (p *SessionPool) leaseErr(ctx context.Context) error {
	err := ctx.Err()
	if p.closedForLeases() {
		return ErrClosed
	}
	return err
}

func (p *SessionPool) openSession(ctx context.Context) (*Session, error) {
	ctx, cancel := withLifetime(ctx, p.lifeCtx)
	defer cancel()
	c, node, err := p.c.On(p.server).resolve()
	if err != nil {
		return nil, err
	}
	return c.sessionOnUsableAddr(ctx, node, nil)
}

type sessionPoolLeaseKey struct{ pool *SessionPool }

// Do exclusively leases one Session until fn returns. Waiting honors ctx and
// stops when either the pool or the client closes. A stale or broken Session
// is replaced lazily on the original node; an ejected pin returns
// ErrInvalidAddress without calling fn. Close does not wait for callbacks
// already admitted. Use the supplied context for calls made during fn: a
// nested Do on this pool with that context returns ErrInvalidArgument.
func (p *SessionPool) Do(ctx context.Context, fn func(context.Context, *Session) error) error {
	if err := p.leaseErr(ctx); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("nil session callback: %w", ErrInvalidArgument)
	}
	leaseKey := sessionPoolLeaseKey{p}
	if ctx.Value(leaseKey) != nil {
		return fmt.Errorf("reentrant session pool lease: %w", ErrInvalidArgument)
	}
	session, err := p.take(ctx)
	if err != nil {
		return err
	}
	defer func() { p.returnSession(session) }()
	if err := p.leaseErr(ctx); err != nil {
		return err
	}
	if session == nil || session.closed.Load() || session.stale() {
		if session != nil {
			_ = session.Close()
			session = nil
		}
		session, err = p.openSession(ctx)
		if err != nil {
			if p.closedForLeases() {
				return ErrClosed
			}
			return err
		}
	}
	pinErr := p.c.sessionPinErr(session.node)
	if err := p.leaseErr(ctx); err != nil {
		return err
	}
	if pinErr != nil {
		_ = session.Close()
		return pinErr
	}
	return fn(context.WithValue(ctx, leaseKey, true), session)
}

func (p *SessionPool) take(ctx context.Context) (*Session, error) {
	var clientDone <-chan struct{}
	if p.c.lifeCtx != nil {
		clientDone = p.c.lifeCtx.Done()
	}
	for {
		if err := p.leaseErr(ctx); err != nil {
			return nil, err
		}
		p.mu.Lock()
		if p.closedForLeases() {
			p.mu.Unlock()
			return nil, ErrClosed
		}
		if n := len(p.idle); n > 0 {
			session := p.idle[n-1]
			p.idle[n-1] = nil
			p.idle = p.idle[:n-1]
			p.mu.Unlock()
			return session, nil
		}
		if p.waitCh == nil {
			p.waitCh = make(chan struct{})
		}
		wait := p.waitCh
		p.mu.Unlock()

		select {
		case <-wait:
		case <-ctx.Done():
			return nil, p.leaseErr(ctx)
		case <-p.lifeCtx.Done():
			return nil, ErrClosed
		case <-clientDone:
			return nil, ErrClosed
		}
	}
}

// Size returns the fixed number of Session leases.
func (p *SessionPool) Size() int {
	if p == nil {
		return 0
	}
	return p.size
}

// Server returns the node chosen when the pool was created.
func (p *SessionPool) Server() Server {
	if p == nil {
		return Server{}
	}
	return p.server
}

// Close releases all idle Sessions and prevents new leases. Sessions active in
// Do are released when their callbacks return; Close does not wait for them.
func (p *SessionPool) Close() error {
	if p == nil || !p.closed.CompareAndSwap(_stateOpen, _stateClosed) {
		return nil
	}
	if p.cancel != nil {
		p.cancel()
	}
	p.mu.Lock()
	idle := p.idle
	p.idle = nil
	p.waitCh = nil
	p.mu.Unlock()

	var first error
	for _, session := range idle {
		if session != nil {
			if err := session.Close(); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}

func (p *SessionPool) returnSession(session *Session) {
	if session != nil && (session.closed.Load() || session.stale() ||
		p.c.sessionPinErr(session.node) != nil) {
		_ = session.Close()
		session = nil
	}
	p.mu.Lock()
	if p.closedForLeases() {
		p.mu.Unlock()
		if session != nil {
			_ = session.Close()
		}
		return
	}
	p.idle = append(p.idle, session)
	if p.waitCh != nil {
		// An individual waiter may cancel while a slot is published. Wake all
		// waiters so that no canceled waiter can consume the only notification.
		close(p.waitCh)
		p.waitCh = nil
	}
	p.mu.Unlock()
}
