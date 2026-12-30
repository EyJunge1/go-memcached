package memcached

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// DialContextFunc opens the raw socket. A non-nil Transport.TLS wraps it with tls.Client.
type DialContextFunc func(ctx context.Context, network, address string) (net.Conn, error)

// runtime is Config after New: defaults filled in and the TLS dialer applied.
type runtime struct {
	pickBuilder builder
	resolver    resolver

	dialTimeout  time.Duration
	readTimeout  time.Duration
	writeTimeout time.Duration

	maxOpen           int
	maxIdle           int
	maxLifetime       time.Duration
	maxIdleTime       time.Duration
	idleHealthPing    time.Duration
	maxInFlightWrites int
	sharedStreams     int // 0 = off; N write-coalescing hot conns per node
	onAcquire         func(PoolEvent)
	onCreate          func(PoolEvent)
	observer          Observer

	allowFlushAll   bool
	allowAdmin      bool
	allowSetServers bool

	dialContext    DialContextFunc
	customDial     bool
	dedicatedDials chan struct{}
	poolDials      endpointDialBudget

	tlsConfig        *tls.Config
	tlsSet           bool
	allowInsecureTLS bool
	udp              bool

	authUser        string
	authPass        string
	authAllowPlain  bool
	retryAttempts   int
	retryBackoff    time.Duration
	failover        Failover
	keepAlive       time.Duration
	minIdle         int
	namespace       string
	nsPrefix        []byte
	resolverRefresh time.Duration
	maxValueBytes   int
	fanoutWorkers   int
	maxWaveOps      int
	autoDiscovery   bool

	tcpNoDelay        bool
	unixSocketAnyMode bool
	unixSocketMaxMode os.FileMode
}

// runtimeFromConfig builds a runtime from Config, filling defaults and applying the TLS dialer.
func runtimeFromConfig(cfg Config) (*runtime, error) {
	rt := &runtime{
		pickBuilder: cfg.Cluster.pickBuilder,
		resolver:    cfg.Cluster.resolver,

		dialTimeout:  cfg.Transport.DialTimeout,
		readTimeout:  cfg.Transport.ReadTimeout,
		writeTimeout: cfg.Transport.WriteTimeout,

		maxOpen:           cfg.Pool.MaxOpen,
		maxIdle:           cfg.Pool.MaxIdle,
		maxLifetime:       cfg.Pool.MaxLifetime,
		maxIdleTime:       cfg.Pool.MaxIdleTime,
		minIdle:           cfg.Pool.MinIdle,
		idleHealthPing:    cfg.Pool.IdleHealthPing,
		maxInFlightWrites: cfg.Pool.MaxInFlightWrites,
		sharedStreams:     cfg.Pool.SharedStreams,
		onAcquire:         cfg.Pool.OnAcquire,
		onCreate:          cfg.Pool.OnCreate,
		observer:          cfg.Observer,

		allowFlushAll:   cfg.AllowFlushAll,
		allowAdmin:      cfg.AllowAdmin,
		allowSetServers: cfg.AllowSetServers,

		dialContext:   cfg.Transport.Dial,
		customDial:    cfg.Transport.Dial != nil,
		keepAlive:     cfg.Transport.KeepAlive,
		retryAttempts: cfg.Transport.RetryAttempts,
		retryBackoff:  cfg.Transport.RetryBackoff,

		namespace:         cfg.Cluster.Namespace,
		resolverRefresh:   cfg.Cluster.ResolverRefresh,
		maxValueBytes:     cfg.MaxValueBytes,
		fanoutWorkers:     cfg.Cluster.FanoutWorkers,
		maxWaveOps:        cfg.Cluster.MaxWaveOps,
		autoDiscovery:     cfg.Cluster.AutoDiscovery,
		tcpNoDelay:        !cfg.Transport.DisableTCPNoDelay,
		unixSocketAnyMode: cfg.Transport.UnixSocketAnyMode,
		unixSocketMaxMode: cfg.Transport.UnixSocketMaxMode,
	}
	rt.maxValueBytes = clampValueLimit(rt.maxValueBytes)
	if rt.namespace != "" {
		rt.nsPrefix = []byte(rt.namespace)
	}
	if rt.pickBuilder == nil {
		rt.pickBuilder = defaultPickBuilder()
		if cfg.Cluster.Selector != nil {
			rt.pickBuilder = selectorBuilder{sel: cfg.Cluster.Selector}
		}
	}
	rt.dialTimeout = timeoutOrDefault(cfg.Transport.DialTimeout, 3*time.Second)
	rt.readTimeout = timeoutOrDefault(cfg.Transport.ReadTimeout, 5*time.Second)
	rt.writeTimeout = timeoutOrDefault(cfg.Transport.WriteTimeout, 5*time.Second)
	if rt.retryAttempts == 0 {
		rt.retryAttempts = 1
	}
	if rt.maxOpen == 0 {
		rt.maxOpen = 100
	}
	// Hot streams cannot consume the last slot needed by Sessions and classic
	// requests. MaxOpen=1 always uses the classic path.
	rt.sharedStreams = min(rt.sharedStreams, max(0, rt.maxOpen-1))
	if cfg.Pool.MaxIdle < 0 {
		rt.maxIdle = 0
	} else if rt.maxIdle == 0 {
		rt.maxIdle = 10
	}
	if rt.minIdle < 0 {
		rt.minIdle = 0
	}
	rt.allowInsecureTLS = cfg.Transport.AllowInsecureTLS
	if cfg.Transport.TLS != nil {
		rt.tlsSet = true
		rt.tlsConfig = cfg.Transport.TLS.Clone()
	}
	rt.udp = serversAreUDP(cfg.Servers)
	if cfg.Auth != nil {
		rt.authUser = cfg.Auth.User
		rt.authPass = cfg.Auth.Pass
		rt.authAllowPlain = cfg.Auth.AllowPlaintext
	}
	rt.failover = cfg.Failover
	if err := applyTLSDialer(rt); err != nil {
		return nil, err
	}
	if rt.customDial || rt.tlsSet {
		rt.dedicatedDials = make(chan struct{}, rt.maxOpen)
	}
	if rt.resolver == nil {
		var resolver defaultResolver
		rt.resolver = resolver
		if rt.autoDiscovery {
			endpoint := cfg.Cluster.ResolveSpec
			if endpoint == "" {
				endpoint = formatServerSpec(cfg.Servers[:1])
			}
			rt.resolver = newAutoDiscoveryResolver(endpoint, rt)
		}
	}
	return rt, nil
}

// timeoutOrDefault returns v, or def when v is 0, or 0 when v is TimeoutNone.
func timeoutOrDefault(v, def time.Duration) time.Duration {
	if v == 0 {
		return def
	}
	if v == TimeoutNone {
		return 0
	}
	return v
}

// tlsConfigForDial clones cfg, requires TLS 1.2+, and fills ServerName from a TCP address when empty.
func tlsConfigForDial(cfg *tls.Config, network, address string) *tls.Config {
	if cfg == nil {
		cfg = &tls.Config{}
	}
	c := cfg.Clone()
	if c == nil {
		c = &tls.Config{}
	}
	if c.MinVersion == 0 {
		c.MinVersion = tls.VersionTLS12
	}
	if c.ServerName == "" && !strings.HasPrefix(network, "unix") {
		if host, _, err := net.SplitHostPort(address); err == nil {
			c.ServerName = host
		}
	}
	return c
}

// wrapTLSDial returns a dialer that TLS-wraps inner and completes the handshake.
func wrapTLSDial(inner DialContextFunc, cfg *tls.Config, allowInsecure bool) DialContextFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		raw, err := inner(ctx, network, address)
		if err != nil {
			return nil, err
		}
		closeRaw := true
		defer func() {
			if closeRaw {
				// Best effort: preserve the TLS configuration or handshake error.
				_ = raw.Close()
			}
		}()
		tcfg := tlsConfigForDial(cfg, network, address)
		if tcfg.InsecureSkipVerify && !allowInsecure {
			return nil, ErrInsecureTLS
		}
		tconn := tls.Client(raw, tcfg)
		if err := tconn.HandshakeContext(ctx); err != nil {
			return nil, err
		}
		closeRaw = false
		return tconn, nil
	}
}

// defaultRawDial returns a DialContextFunc that opens a raw socket with the given keep-alive.
func defaultRawDial(keepAlive time.Duration) DialContextFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		d := &net.Dialer{KeepAlive: keepAlive}
		return d.DialContext(ctx, network, address)
	}
}

// applyTLSDialer wraps runtime.dialContext with TLS when Transport.TLS was set.
func applyTLSDialer(rt *runtime) error {
	if !rt.tlsSet {
		return nil
	}
	if rt.tlsConfig == nil {
		return fmt.Errorf("tls: nil config: %w", ErrInvalidArgument)
	}
	inner := rt.dialContext
	if inner == nil {
		inner = defaultRawDial(rt.keepAlive)
	}
	rt.dialContext = wrapTLSDial(inner, rt.tlsConfig, rt.allowInsecureTLS)
	return nil
}

// withLifetime preserves the caller context while adding a shutdown cause.
func withLifetime(ctx, life context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(life, func() { cancel(context.Cause(life)) })
	if life.Err() != nil {
		cancel(context.Cause(life))
	}
	return ctx, func() {
		stop()
		cancel(nil)
	}
}

// Dedicated sockets have no pool reservation, so bound their pending custom
// dials and TLS handshakes separately. The caller context already includes life.
func newLifecycleConn(ctx, life context.Context, node *addr, rt *runtime) (*conn, error) {
	if life == nil || rt == nil || rt.dedicatedDials == nil {
		return newConnContext(ctx, node, rt)
	}
	select {
	case rt.dedicatedDials <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-life.Done():
		return nil, context.Cause(life)
	}
	release := func() { <-rt.dedicatedDials }
	cn, pending, err := dialAbandonable(ctx, node, rt, 0, release)
	if !pending {
		release()
	}
	return cn, err
}

// endpointDialBudget limits outstanding dial workers across pool generations.
// Entries exist only while a dial is holding or waiting for a slot, so endpoint
// churn does not retain historical identities after their dials finish.
type endpointDialBudget struct {
	mu      sync.Mutex
	entries map[string]*endpointDialSlots
}

type endpointDialSlots struct {
	slots chan struct{}
	refs  int // includes waiters; guarded by endpointDialBudget.mu
}

func (b *endpointDialBudget) acquire(ctx context.Context, key string, limit int) (func(), error) {
	b.mu.Lock()
	entry := b.entries[key]
	if entry == nil {
		entry = &endpointDialSlots{slots: make(chan struct{}, limit)}
		if b.entries == nil {
			b.entries = make(map[string]*endpointDialSlots)
		}
		b.entries[key] = entry
	}
	entry.refs++
	b.mu.Unlock()

	drop := func() {
		b.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(b.entries, key)
		}
		b.mu.Unlock()
	}
	select {
	case entry.slots <- struct{}{}:
		return func() {
			<-entry.slots
			drop()
		}, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}

// dialAbandonable can leave a custom dial or TLS callback on cancellation.
// Pool dials take an endpoint slot as well as a pool reservation. If pending
// is true, the worker keeps both until the dial returns and any late socket is
// closed. Otherwise the caller retains ownership of its original reservation.
func dialAbandonable(ctx context.Context, node *addr, rt *runtime, poolLimit int, release func()) (cn *conn, pending bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	caller := ctx
	if rt.dialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, rt.dialTimeout)
		defer cancel()
	}
	var releaseEndpoint func()
	if poolLimit > 0 {
		releaseEndpoint, err = rt.poolDials.acquire(ctx, node.id(), poolLimit)
		if err != nil {
			return nil, false, classifyDialFailure(caller, err)
		}
		defer func() {
			if !pending {
				releaseEndpoint()
			}
		}()
	}
	type result struct {
		cn  *conn
		err error
	}
	done := make(chan result)
	go func() {
		cn, err := newConnContext(ctx, node, rt)
		select {
		case done <- result{cn, err}:
		case <-ctx.Done():
			if cn != nil {
				_ = cn.closeSilent()
			}
			if releaseEndpoint != nil {
				releaseEndpoint()
			}
			release()
		}
	}()
	select {
	case r := <-done:
		if err := ctx.Err(); err != nil {
			if r.cn != nil {
				_ = r.cn.closeSilent()
			}
			return nil, false, classifyDialFailure(caller, err)
		}
		return r.cn, false, r.err
	case <-ctx.Done():
		return nil, true, classifyDialFailure(caller, ctx.Err())
	}
}

// Pool hooks run on a bounded, best-effort queue outside all joined workers.
// A slow or reentrant hook never gates socket ownership or Client.Close.
type poolHookCall struct {
	run    func(PoolEvent)
	event  PoolEvent
	notify func()
}

// The channel only signals an empty-to-nonempty transition. Keep the same
// 64-event burst allowance and never hold the queue lock during a callback.
type poolHookQueue struct {
	mu         sync.Mutex
	calls      [64]poolHookCall
	head, size int
	wake       chan struct{}
}

func (q *poolHookQueue) push(call poolHookCall) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.size == len(q.calls) {
		return
	}
	q.calls[(q.head+q.size)%len(q.calls)] = call
	q.size++
	if q.size == 1 {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

func (q *poolHookQueue) pop() (poolHookCall, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.size == 0 {
		return poolHookCall{}, false
	}
	call := q.calls[q.head]
	q.calls[q.head] = poolHookCall{}
	q.head = (q.head + 1) % len(q.calls)
	q.size--
	return call, true
}

func (call poolHookCall) invoke() {
	defer func() { _ = recover() }()
	if call.notify != nil {
		call.notify()
	} else {
		call.run(call.event)
	}
}

func (c *Client) startPoolHooks() {
	if c.rt.onCreate == nil && c.rt.onAcquire == nil && (c.rt.observer == nil || c.rt.resolverRefresh <= 0) {
		return
	}
	c.poolHooks = &poolHookQueue{wake: make(chan struct{}, 1)}
	go func() {
		for c.lifeCtx.Err() == nil {
			select {
			case <-c.lifeCtx.Done():
				return
			case <-c.poolHooks.wake:
				for c.lifeCtx.Err() == nil {
					call, ok := c.poolHooks.pop()
					if !ok {
						break
					}
					call.invoke()
				}
			}
		}
	}()
}

func (c *Client) emitPoolHook(run func(PoolEvent), event PoolEvent) {
	if c.closed.Load() {
		return
	}
	c.poolHooks.push(poolHookCall{run: run, event: event})
}
