package memcached

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

type directTextAPI interface {
	Store(context.Context, Item) error
	Get(context.Context, []byte, *GetResult, GetOpts) error
	GetMulti(context.Context, [][]byte, []GetResult, GetOpts) error
	Delete(context.Context, []byte, MutateOpts) error
	Touch(context.Context, []byte, Exptime, MutateOpts) error
	Incr(context.Context, []byte, uint64, *uint64, ArithmeticOpts) error
	Decr(context.Context, []byte, uint64, *uint64, ArithmeticOpts) error
}

func TestDirectTextLocalRejection(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	n := c.On(mustServers(t, c, 1)[0])
	s, err := n.Session(t.Context())
	noError(t, err)
	t.Cleanup(func() { noError(t, s.Close()) })
	canceled := canceledContext(t.Context())

	key := []byte("text-parity")
	badExtra := []string{"bad\r\nextra"}
	ops := []struct {
		name string
		want error
		call func(context.Context, directTextAPI, []GetResult, *uint64) error
	}{
		{
			"store-mode",
			ErrInvalidArgument,
			func(ctx context.Context, a directTextAPI, _ []GetResult, _ *uint64) error {
				return a.Store(ctx, Item{Key: key, Mode: StoreMode(255)})
			},
		},
		{
			"get-nil-dst",
			ErrInvalidArgument,
			func(ctx context.Context, a directTextAPI, _ []GetResult, _ *uint64) error {
				return a.Get(ctx, key, nil, GetOpts{})
			},
		},
		{
			"get-extra",
			ErrInvalidArgument,
			func(ctx context.Context, a directTextAPI, dst []GetResult, _ *uint64) error {
				return a.Get(ctx, key, &dst[0], GetOpts{Extra: badExtra})
			},
		},
		{
			"get-multi-length",
			ErrInvalidArgument,
			func(ctx context.Context, a directTextAPI, dst []GetResult, _ *uint64) error {
				return a.GetMulti(ctx, nil, dst, GetOpts{})
			},
		},
		{
			"get-multi-late-key",
			ErrInvalidKey,
			func(ctx context.Context, a directTextAPI, dst []GetResult, _ *uint64) error {
				return a.GetMulti(ctx, [][]byte{key, nil}, dst, GetOpts{})
			},
		},
		{
			"delete-key",
			ErrInvalidKey,
			func(ctx context.Context, a directTextAPI, _ []GetResult, _ *uint64) error {
				return a.Delete(ctx, nil, MutateOpts{})
			},
		},
		{
			"incr-nil-dst",
			ErrInvalidArgument,
			func(ctx context.Context, a directTextAPI, _ []GetResult, _ *uint64) error {
				const increment = 1
				return a.Incr(ctx, key, increment, nil, ArithmeticOpts{})
			},
		},
		{
			"decr-extra",
			ErrInvalidArgument,
			func(ctx context.Context, a directTextAPI, _ []GetResult, counter *uint64) error {
				return a.Decr(ctx, key, 1, counter, ArithmeticOpts{Extra: badExtra})
			},
		},
	}
	newDestinations := func() []GetResult {
		return []GetResult{
			{Found: true, Flags: 2, CAS: 3, Value: []byte("first")},
			{Found: true, Value: []byte("second")},
		}
	}
	for _, tc := range []struct {
		name string
		api  directTextAPI
		want error // non-nil means lifecycle/target rejection precedes both other checks
	}{
		{"client", c, nil},
		{"node", n, nil},
		{"session", s, nil},
		{"nil-client", (*Client)(nil), ErrClosed},
		{"nil-node", (*NodeClient)(nil), ErrClosed},
		{"zero-node", &NodeClient{}, ErrClosed},
		{"nil-session", (*Session)(nil), ErrClosed},
		{"zero-session", &Session{}, ErrClosed},
		{"unconfigured-node", c.On(Server{}), ErrInvalidAddress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, op := range ops {
				t.Run(op.name, func(t *testing.T) {
					dst := newDestinations()
					wantDst := newDestinations()
					counter := uint64(42)
					liveErr, cancelErr := op.want, context.Canceled
					if tc.want != nil {
						liveErr, cancelErr = tc.want, tc.want
					}
					isErrorIs(t, op.call(t.Context(), tc.api, dst, &counter), liveErr)
					equal(t, wantDst, dst)
					equal(t, uint64(42), counter)
					isErrorIs(
						t,
						op.call(canceledContext(t.Context()), tc.api, dst, &counter),
						cancelErr,
					)
					equal(t, wantDst, dst)
					equal(t, uint64(42), counter)
				})
			}
		})
	}

	// Touch shares the ordering on the pinned and leased paths.
	for _, a := range []directTextAPI{n, s} {
		isErrorIs(t, a.Touch(t.Context(), key, Exptime(-2), MutateOpts{}), ErrInvalidArgument)
		isErrorIs(t, a.Touch(canceled, key, Exptime(-2), MutateOpts{}), context.Canceled)
	}
	// Sessions still reject noreply once lifecycle and cancellation checks pass.
	quiet := MutateOpts{NoReply: true}
	for _, call := range []func(context.Context) error{
		func(ctx context.Context) error { return s.Store(ctx, Item{Key: key, NoReply: true}) },
		func(ctx context.Context) error { return s.Delete(ctx, key, quiet) },
		func(ctx context.Context) error { return s.Touch(ctx, key, ExptimeNever, quiet) },
	} {
		isErrorIs(t, call(canceled), context.Canceled)
		isErrorIs(t, call(t.Context()), ErrInvalidArgument)
	}
	noError(t, s.Store(t.Context(), Item{Key: key, Value: []byte("reusable")}))

	// Close the Session separately before testing client shutdown.
	noError(t, s.Close())
	for _, op := range ops {
		isErrorIs(t, op.call(canceled, s, make([]GetResult, 2), new(uint64)), ErrClosed)
	}
	s, err = n.Session(t.Context())
	noError(t, err)
	noError(t, c.Close())
	for _, a := range []directTextAPI{c, n, s} {
		for _, op := range ops {
			isErrorIs(t, op.call(canceled, a, make([]GetResult, 2), new(uint64)), ErrClosed)
		}
	}
}

func TestDirectTextSessionConstructorRejection(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Pool.MaxOpen = 1 })
	n := c.On(mustServers(t, c, 1)[0])
	canceled := canceledContext(t.Context())
	key := []byte("pin")

	var missingKey []byte
	for _, tc := range []struct {
		name string
		open func(context.Context) (*SessionPool, error)
		want error
	}{
		{"routed-bad-key", func(ctx context.Context) (*SessionPool, error) { return c.SessionPool(ctx, missingKey, 1) }, ErrInvalidKey},
		{"routed-bad-size", func(ctx context.Context) (*SessionPool, error) { return c.SessionPool(ctx, key, 0) }, ErrInvalidArgument},
		{"pinned-bad-size", func(ctx context.Context) (*SessionPool, error) { return n.SessionPool(ctx, 0) }, ErrInvalidArgument},
		{"pinned-over-budget", func(ctx context.Context) (*SessionPool, error) { return n.SessionPool(ctx, 2) }, ErrInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := tc.open(t.Context())
			isTrue(t, p == nil)
			isErrorIs(t, err, tc.want)
			p, err = tc.open(canceledContext(t.Context()))
			isTrue(t, p == nil)
			isErrorIs(t, err, context.Canceled)
		})
	}
	missing := c.On(Server{})
	s, err := missing.Session(canceled)
	isTrue(t, s == nil)
	isErrorIs(t, err, ErrInvalidAddress)
	p, err := missing.SessionPool(canceled, 0)
	isTrue(t, p == nil)
	isErrorIs(t, err, ErrInvalidAddress)
	noError(t, c.Close())
	s, err = n.Session(canceled)
	isTrue(t, s == nil)
	isErrorIs(t, err, ErrClosed)
	p, err = c.SessionPool(canceled, missingKey, 0)
	isTrue(t, p == nil)
	isErrorIs(t, err, ErrClosed)
	p, err = n.SessionPool(canceled, 0)
	isTrue(t, p == nil)
	isErrorIs(t, err, ErrClosed)
}

func TestDirectTextEjectedPin(t *testing.T) {
	one, two := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, one.Addr(), func(cfg *Config) {
		cfg.Servers = append(cfg.Servers, Server{Address: two.Addr()})
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Pool.MaxOpen = 1
	})
	n := c.On(mustServers(t, c, 1)[0])
	s, err := n.Session(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, s.Close()) })
	pool := requirePtr(t, s.cn.getConnPool())
	c.noteFailure(s.node)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	// The only checkout is held. Reject the ejected pin before trying to take it.
	live, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	for _, ctx := range []context.Context{live, canceled} {
		got, err := n.Session(ctx)
		isTrue(t, got == nil)
		isErrorIs(t, err, ErrInvalidAddress)
		p, err := n.SessionPool(ctx, 0)
		isTrue(t, p == nil)
		isErrorIs(t, err, ErrInvalidAddress)
	}
	var missingKey []byte
	isErrorIs(t, s.Get(canceled, missingKey, nil, GetOpts{}), ErrInvalidAddress)
	isTrue(t, s.closed.Load())
	stats := pool.stats()
	equal(t, stats.TotalConns, stats.IdleConns)

	// Unlike a lease, a regular pinned operation can probe an ejected node.
	isErrorIs(t, n.Get(canceled, missingKey, nil, GetOpts{}), context.Canceled)
	noError(t, n.Get(t.Context(), []byte("probe"), &GetResult{}, GetOpts{}))

	// With no live alternative, routing still permits the pin.
	addrs, _ := c.snapshotCluster()
	for _, node := range addrs {
		c.noteFailure(node)
	}
	fallback, err := n.Session(live)
	noError(t, err)
	noError(t, fallback.Close())
}

func TestDirectTextPinEjectedDuringCheckout(t *testing.T) {
	one, two := startFakeMemcached(t), startFakeMemcached(t)
	dialing, resume := make(chan struct{}), make(chan struct{})
	c := testClient(t, one.Addr(), func(cfg *Config) {
		cfg.Servers = append(cfg.Servers, Server{Address: two.Addr()})
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			close(dialing)
			select {
			case <-resume:
				return (&net.Dialer{}).DialContext(ctx, network, address)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	})
	n := c.On(mustServers(t, c, 1)[0])
	_, node, err := n.resolve()
	noError(t, err)
	type result struct {
		session *Session
		err     error
	}
	opened := make(chan result, 1)
	go func() {
		s, err := n.Session(t.Context())
		opened <- result{s, err}
	}()
	awaitLifecycle(t, dialing)
	c.noteFailure(node)
	close(resume)
	got := awaitLifecycle(t, opened)
	isTrue(t, got.session == nil)
	isErrorIs(t, got.err, ErrInvalidAddress)
	for _, stats := range c.PoolStats() {
		equal(t, stats.Total, stats.Idle)
	}
}

func TestDirectTextUDPGetBudgetPreservesDestination(t *testing.T) {
	previousValue := "previous"
	srv := startFakeMemcachedUDP(t)
	c := testClient(t, srv.Addr())
	n := c.On(mustServers(t, c, 1)[0])
	opts := GetOpts{Extra: make([]string, _maxUDPDatagram/_maxWireTokenBytes+1)}
	for i := range opts.Extra {
		opts.Extra[i] = strings.Repeat("x", _maxWireTokenBytes)
	}
	key := []byte("udp")
	want := GetResult{Found: true, Value: []byte(previousValue), CAS: 42}
	for _, a := range []directTextAPI{c, n} {
		dst := []GetResult{{Found: true, Value: []byte(previousValue), CAS: 42}}
		isErrorIs(t, a.Get(t.Context(), key, &dst[0], opts), ErrNotSupported)
		equal(t, want, dst[0])
		isErrorIs(t, a.GetMulti(t.Context(), [][]byte{key}, dst, opts), ErrNotSupported)
		equal(t, want, dst[0])
	}
}
