package memcached

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestSessionLogicalEvents(t *testing.T) {
	obs := &recordingObserver{}
	c := testClient(t, startFakeMemcached(t).Addr(), func(cfg *Config) { cfg.Observer = obs })
	ctx := t.Context()
	item := Item{Key: []byte("event-key"), Value: []byte("value")}
	s, err := c.Session(ctx, item.Key)
	noError(t, err)
	s = requirePtr(t, s)
	defer func() { _ = s.Close() }()
	b, err := c.Pipeline().Store(item, nil).Prepare()
	noError(t, err)
	defer func() { _ = b.Close() }()
	check := func(op string, want error, call func() error) {
		t.Helper()
		before := len(obs.snapshot())
		got := call()
		events := obs.snapshot()[before:]
		hasLen(t, events, 1)
		equal(t, op, events[0].Op)
		isTrue(t, errors.Is(got, want))
		isTrue(t, errors.Is(events[0].Err, want))
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	check(OpSet, context.Canceled, func() error { return s.Store(canceled, item) })
	check(OpSet, ErrInvalidArgument, func() error { return s.Store(ctx, Item{NoReply: true}) })
	check(OpPipeline, ErrInvalidArgument, func() error { return s.Run(ctx, nil) })
	check(OpPipeline, context.Canceled, func() error { return s.RunPrepared(canceled, b) })
	noError(t, s.begin())
	check(OpSet, ErrInvalidArgument, func() error { return s.Store(ctx, item) })
	check(OpPipeline, ErrInvalidArgument, func() error { return s.RunPrepared(ctx, b) })
	s.running.Store(false)
	before := len(obs.snapshot())
	isErrorIs(t, s.Store(ctx, Item{Mode: 255}), ErrInvalidArgument)
	hasLen(t, obs.snapshot(), before)
	check(OpSet, nil, func() error { return s.Store(ctx, item) })
	check(OpPipeline, nil, func() error { return s.RunPrepared(ctx, b) })
}

func TestQuietAdminLogicalEvent(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	for _, fail := range []bool{false, true} {
		obs := &recordingObserver{}
		dialErr := errors.New("admin dial failed")
		c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
			cfg.AllowAdmin = true
			cfg.Observer = obs
			if fail {
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
					return nil, dialErr
				}
			}
		})
		admin := mustAdmin(t, c)
		server := mustServers(t, c, 2)[0]
		node, all := admin.On(server), admin.All()
		ctx, opts := t.Context(), AdminOpts{NoReply: true}
		for _, tc := range []struct {
			op     string
			server Server
			keys   int
			call   func() error
		}{
			{OpVerbosity, server, 1, func() error { return node.SetVerbosity(ctx, 1, opts) }},
			{OpCacheMemLimit, server, 1, func() error { return node.SetCacheMemLimit(ctx, 64, opts) }},
			{OpVerbosity, Server{}, 2, func() error { return all.SetVerbosity(ctx, 1, opts) }},
			{OpCacheMemLimit, Server{}, 2, func() error { return all.SetCacheMemLimit(ctx, 64, opts) }},
		} {
			before := len(obs.snapshot())
			err := tc.call()
			events := obs.snapshot()[before:]
			hasLen(t, events, 1)
			e := events[0]
			equal(t, tc.op, e.Op)
			equal(t, tc.server, e.Server)
			equal(t, tc.keys, e.Keys)
			if fail {
				isErrorIs(t, err, dialErr)
				isErrorIs(t, e.Err, dialErr)
			} else {
				noError(t, err)
				noError(t, e.Err)
			}
			for _, stat := range c.PoolStats() {
				equal(t, 0, stat.Total)
			}
		}
	}
}

func TestQuietAdminBroadcastConcurrency(t *testing.T) {
	for _, workers := range []int{1, 2, 0} {
		synctest.Test(t, func(t *testing.T) {
			gate := make(chan struct{})
			var dials atomic.Int32
			dialErr := errors.New("dial refused")
			c := testClient(t, "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3", func(cfg *Config) {
				cfg.AllowAdmin = true
				cfg.Cluster.FanoutWorkers = workers
				cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
					dials.Add(1)
					select {
					case <-gate:
						return nil, dialErr
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
			})
			defer func() { _ = c.Close() }()
			all := mustAdmin(t, c).All()
			done := make(chan error, 1)
			go func() { done <- all.SetVerbosity(t.Context(), 1, AdminOpts{NoReply: true}) }()
			synctest.Wait()
			started := int(dials.Load())
			stats := c.PoolStats()
			close(gate)
			isErrorIs(t, awaitLifecycle(t, done), dialErr)
			equal(t, int32(3), dials.Load())
			want := workers
			if want == 0 {
				want = 3
			}
			equal(t, want, started)
			// No connection exists yet, but each pending dial owns a slot.
			var reserved int
			for _, stat := range stats {
				reserved += stat.Total
				equal(t, 0, stat.Idle)
			}
			equal(t, started, reserved)
		})
	}
}

func TestStoreObserverAttempts(t *testing.T) {
	good := startFakeMemcached(t)
	const bad = "127.0.0.1:1"
	item := Item{Key: []byte("key"), Value: []byte("value")}
	for _, pinned := range []bool{false, true} {
		obs := &recordingObserver{}
		c := testClient(t, bad+","+good.Addr(), func(cfg *Config) {
			cfg.Observer = obs
			cfg.Cluster.Selector = firstSelector{}
			cfg.Failover = Failover{FailureLimit: 1, Eject: true}
			cfg.Transport.MaxAttempts = 2
			cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
				if address == bad {
					return nil, errors.New("first node unavailable")
				}
				return (&net.Dialer{}).DialContext(ctx, network, address)
			}
		})
		if pinned {
			isErrorIs(
				t,
				c.On(Server{Network: "tcp", Address: bad}).Store(t.Context(), item),
				ErrTransport,
			)
		} else {
			noError(t, c.Store(t.Context(), item))
		}
		events := obs.snapshot()
		hasLen(t, events, 1)
		e := events[0]
		equal(t, OpSet, e.Op)
		equal(t, item.Key, e.Key)
		equal(t, int64(len(item.Value)), e.RequestBytes)
		hasLen(t, e.Attempts, 2)
		equal(t, 1, e.Retries())
		equal(t, bad, e.Attempts[0].Server.Address)
		isErrorIs(t, e.Attempts[0].Err, ErrTransport)
		equal(t, e.Attempts[1].Server, e.Server)
		isTrue(t, !e.StartedAt().IsZero() && !e.Attempts[0].StartedAt().Before(e.StartedAt()))
		if pinned {
			equal(t, bad, e.Server.Address)
			isErrorIs(t, e.Attempts[1].Err, ErrTransport)
			isErrorIs(t, e.Err, ErrTransport)
		} else {
			equal(t, good.Addr(), e.Server.Address)
			noError(t, e.Attempts[1].Err)
			noError(t, e.Err)
		}
	}
}

func TestDiscoveryObserverExcludesHookWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:11211"
		obs := &recordingObserver{}
		c := testClient(t, address, func(cfg *Config) {
			cfg.AllowSetServers = true
			cfg.Cluster.ResolverRefresh = time.Hour
			cfg.Cluster.resolver = testRefreshResolver(func(string) ([]*addr, error) {
				time.Sleep(time.Millisecond)
				return []*addr{newAddr("tcp", address)}, nil
			})
			cfg.Observer = obs
		})
		defer func() { _ = c.Close() }()
		gate := make(chan struct{})
		c.poolHooks.push(poolHookCall{notify: func() { <-gate }})
		start := time.Now()
		c.refreshMembership(true)
		time.Sleep(time.Second)
		before := obs.snapshot()
		close(gate)
		synctest.Wait()
		hasLen(t, before, 0)
		events := obs.snapshot()
		hasLen(t, events, 1)
		e := events[0]
		equal(t, OpDiscovery, e.Op)
		equal(t, time.Millisecond, e.Duration)
		isTrue(t, start.Equal(e.StartedAt()))
	})
}
