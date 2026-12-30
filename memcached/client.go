package memcached

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	_wireDecimalBase = 10
	_wireBitsInt64   = 64
	_singleKeyCount  = 1
)

// Client is a concurrent memcached client with a pool per server.
// With more than one node, each key is hashed onto a member.
// Methods are safe for concurrent use by multiple goroutines.
// Do not mutate Config after New.
type Client struct {
	rt *runtime

	mu               sync.RWMutex
	addrs            []*addr
	picker           picker
	connPools        map[string]*connPool
	resolveSpec      string
	resolveSpecFixed bool

	healthMu    sync.Mutex
	failCount   map[string]int
	deadUntil   map[string]time.Time
	healthDirty atomic.Bool
	deadDirty   atomic.Bool

	refreshStop chan struct{}
	refreshOnce sync.Once
	refreshWG   sync.WaitGroup
	healthStop  chan struct{}
	healthOnce  sync.Once
	healthWG    sync.WaitGroup

	lifeCtx    context.Context
	lifeCancel context.CancelCauseFunc
	dedicated  map[*dedicatedConn]struct{} // guarded by mu
	retiring   sync.WaitGroup              // membership cleanup registered under mu
	poolHooks  *poolHookQueue

	resolverMu  sync.Mutex
	resolverErr error

	closed         atomic.Bool
	single         atomic.Pointer[addr]
	clusterVersion atomic.Uint64
	sessionVersion atomic.Uint64 // ignores order-only updates for built-in rendezvous
	healthVersion  atomic.Uint64
	meta           MetaClient
	fanout         *fanoutPool

	streams  map[string][]*sharedStream
	streamRR atomic.Uint64
	// opaqueSeq allocates unique O tokens across SharedStreams meta mux
	// (single-ops and Meta().Batch waves share one namespace).
	opaqueSeq atomic.Uint64

	now clockFunc
}

// New builds a Client from Config.
func New(cfg Config) (*Client, error) {
	// Copy slice/pointer config inputs so caller mutations after New cannot
	// race with validation or runtime setup (Uber: copy at boundaries).
	if n := len(cfg.Servers); n > 0 {
		servers := make([]Server, n)
		copy(servers, cfg.Servers)
		cfg.Servers = servers
	}
	if cfg.Auth != nil {
		auth := *cfg.Auth
		cfg.Auth = &auth
	}
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	addrs, err := serversToAddrs(cfg.Servers)
	if err != nil {
		return nil, err
	}
	rt, err := runtimeFromConfig(cfg)
	if err != nil {
		return nil, err
	}

	resolveSpec := cfg.Cluster.ResolveSpec
	resolveSpecFixed := resolveSpec != ""
	if resolveSpec == "" {
		resolveSpec = formatServerSpec(cfg.Servers)
	}

	lifeCtx, lifeCancel := context.WithCancelCause(context.Background())
	c := &Client{
		rt:               rt,
		addrs:            addrs,
		picker:           rt.pickBuilder.Build(addrs),
		connPools:        make(map[string]*connPool, len(addrs)),
		resolveSpec:      resolveSpec,
		resolveSpecFixed: resolveSpecFixed,
		failCount:        make(map[string]int, len(addrs)),
		deadUntil:        make(map[string]time.Time, len(addrs)),
		now:              time.Now,
		lifeCtx:          lifeCtx,
		lifeCancel:       lifeCancel,
	}
	c.startPoolHooks()
	c.meta.c = c
	c.fanout = newFanoutPool(rt.fanoutWorkers)
	c.clusterVersion.Store(1)
	c.publishSingleLocked()
	c.startResolverRefresh()
	c.startIdleHealthPing()
	// AutoDiscovery: resolve once before returning so membership is not stuck
	// on the seed until the first ticker tick. Failures keep the seed and
	// surface via ResolverErr (do not fail New).
	if rt.autoDiscovery {
		c.refreshMembership(false /* fromTicker */)
	}
	return c, nil
}

// uninitialized reports whether the client has no runtime from New.
func (c *Client) uninitialized() bool {
	return c == nil || c.rt == nil
}

// Close prevents new work and aborts client-owned sockets, including checked-out
// connections and Sessions, even when transport timeouts are disabled. Callers
// must still close their Session and SessionPool handles. A concurrent or
// reentrant Close returns immediately once shutdown has started. With a custom
// dialer, fanout workers may finish unwinding after Close returns. Close on a
// nil client is a no-op.
func (c *Client) Close() error {
	const open, closed = false, true
	if c == nil || !c.closed.CompareAndSwap(open, closed) {
		return nil
	}
	if c.lifeCancel != nil {
		c.lifeCancel(ErrClosed)
	}
	c.refreshOnce.Do(func() {
		if c.refreshStop != nil {
			close(c.refreshStop)
		}
	})
	c.healthOnce.Do(func() {
		if c.healthStop != nil {
			close(c.healthStop)
		}
	})
	c.fanout.stopFanout()

	c.mu.Lock()
	pools, dedicated := c.connPools, c.dedicated
	streams := c.detachRemovedStreams(nil)
	c.single.Store(nil)
	c.connPools, c.dedicated = nil, nil
	c.mu.Unlock()

	for _, stream := range streams {
		stream.stopStream()
	}
	for _, pool := range pools {
		pool.stopPool()
	}
	for cn := range dedicated {
		_ = cn.closeSilent()
	}
	if c.rt != nil {
		if ms, ok := c.rt.resolver.(*autoDiscoveryResolver); ok {
			ms.closeConn()
		}
	}

	for _, stream := range streams {
		stream.wg.Wait()
	}
	for _, pool := range pools {
		pool.cleanerWG.Wait()
	}
	// A custom socket's Close may have initiated shutdown on a fanout
	// worker (or inline reentry). Neither can synchronously join itself.
	if c.fanout != nil && c.rt != nil && c.rt.customDial {
		go c.fanout.joinFanout()
	} else {
		c.fanout.joinFanout()
	}
	c.retiring.Wait()
	c.refreshWG.Wait()
	c.healthWG.Wait()
	return nil
}

// clientContext keeps caller values/deadlines and cancels with ErrClosed when
// the client closes. Long-lived operations must call the returned cancel on exit.
func (c *Client) clientContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if c == nil || c.lifeCtx == nil {
		return ctx, func() {}
	}
	return withLifetime(ctx, c.lifeCtx)
}

// publishSingleLocked caches the only member. Ejecting cannot select an
// alternative when the cluster has only one member.
func (c *Client) publishSingleLocked() {
	if len(c.addrs) == 1 {
		c.single.Store(c.addrs[0])
		return
	}
	c.single.Store(nil)
}

// snapshotCluster returns the current address list and picker under read lock.
// The slice aliases Client membership; callers must treat it as immutable.
// Membership swaps replace the slice rather than mutate it in place.
func (c *Client) snapshotCluster() ([]*addr, picker) {
	if c.uninitialized() {
		return nil, nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.addrs, c.picker
}

// pickNode returns the node for key from the common routing path.
func (c *Client) pickNode(key []byte) (*addr, error) {
	if c.uninitialized() {
		return nil, ErrClosed
	}
	return c.pickClusterNode(key)
}

// Servers returns a snapshot of the configured members, or nil if the client
// is nil, uninitialized, or closed.
func (c *Client) Servers() []Server {
	if c.uninitialized() {
		return nil
	}
	addrs, _, err := c.routingSnapshot()
	if err != nil {
		return nil
	}
	return addrsToServers(addrs)
}

// ResolverErr returns the most recent periodic resolver failure, if any.
// A nil or uninitialized client has no resolver failure.
func (c *Client) ResolverErr() error {
	if c.uninitialized() {
		return nil
	}
	c.resolverMu.Lock()
	defer c.resolverMu.Unlock()
	return c.resolverErr
}

// pickFirstLiveAddr returns the first live member, or the first if all are dead.
// An empty cluster is ErrInvalidAddress.
func (c *Client) pickFirstLiveAddr() (*addr, error) {
	if c.uninitialized() {
		return nil, ErrClosed
	}
	addrs, _, err := c.routingSnapshot()
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	var first *addr
	for _, a := range addrs {
		if a == nil {
			continue
		}
		if first == nil {
			first = a
		}
		if !c.isDead(a) {
			return a, nil
		}
	}
	if first == nil {
		return nil, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	return first, nil
}

// setResolverErr stores the latest periodic resolver failure.
func (c *Client) setResolverErr(err error) {
	c.resolverMu.Lock()
	defer c.resolverMu.Unlock()
	c.resolverErr = err
}

// serverKey identifies a Server by Network and Address for membership maps.
func serverKey(s Server) string {
	return serverNetwork(s) + "\x00" + s.Address
}
