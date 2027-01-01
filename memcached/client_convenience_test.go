package memcached

import (
	"context"
	"testing"
	"time"
)

func TestNewFromAddrsRoundTrip(t *testing.T) {
	srv := startFakeMemcached(t)
	c, err := NewFromAddrs(srv.Addr())
	c = requireClient(t, c, err)
	t.Cleanup(func() { _ = c.Close() })

	ctx := context.Background()
	noError(t, c.Store(ctx, Item{Key: []byte("k"), Value: []byte("v"), Flags: 3}))
	var got GetResult
	exp := ExptimeFromDuration(0)
	noError(t, c.Get(ctx, []byte("k"), &got, GetOpts{Touch: &exp}))
	isTrue(t, got.Found)
	equal(t, []byte("v"), got.Value)
	equal(t, uint32(3), got.Flags)
	isErrorIs(t, c.Store(ctx, Item{
		Mode: StoreModeCAS, Key: []byte("k"), Value: []byte("x"), CAS: 99,
	}), ErrExists)
}

func TestNewFromAddrsEmpty(t *testing.T) {
	_, err := NewFromAddrs()
	isErrorIs(t, err, ErrInvalidAddress)
	_, err = NewFromAddrs(" ")
	isErrorIs(t, err, ErrInvalidAddress)
}

func TestNewProductionFromAddrsAppliesDefaults(t *testing.T) {
	srv := startFakeMemcached(t)
	c, err := NewProductionFromAddrs(srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	equal(t, Failover{}, c.rt.failover)
	equal(t, 30*time.Minute, c.rt.maxLifetime)
	equal(t, 5*time.Minute, c.rt.maxIdleTime)
	equal(t, 30*time.Second, c.rt.idleHealthPing)
	equal(t, 1, len(c.LiveServers()))
}

func TestNewProductionFromAddrsSingleServerReadinessIsMembership(t *testing.T) {
	// An endpoint that drops each connection makes both probes and requests fail.
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); <-done })
	c, err := NewProductionFromAddrs(ln.Addr().String())
	c = requireClient(t, c, err)
	t.Cleanup(func() { noError(t, c.Close()) })
	servers := c.Servers()
	for range DefaultFailover().FailureLimit {
		c.healthTick(0, time.Second)
	}
	isErrorIs(t, c.Get(t.Context(), []byte("k"), &GetResult{}, GetOpts{}), ErrTransport)
	equal(t, servers, c.LiveServers())
	hasLen(t, c.DeadServers(), 0)

	cfg := DefaultProduction()
	cfg.Servers = servers
	cfg.ApplyProductionDefaults()
	equal(t, c.rt.failover, cfg.Failover)
	equal(t, c.rt.maxLifetime, cfg.Pool.MaxLifetime)
	equal(t, c.rt.maxIdleTime, cfg.Pool.MaxIdleTime)
	equal(t, c.rt.idleHealthPing, cfg.Pool.IdleHealthPing)

	cfg.Failover = DefaultFailover()
	explicit := mustNewClient(t, cfg)
	t.Cleanup(func() { noError(t, explicit.Close()) })
	for range cfg.Failover.FailureLimit {
		explicit.healthTick(0, time.Second)
	}
	hasLen(t, explicit.LiveServers(), 0)
	equal(t, servers, explicit.DeadServers())
	isErrorIs(t, explicit.Get(t.Context(), []byte("k"), &GetResult{}, GetOpts{}), ErrTransport)
}

func TestNewProductionFromAddrsKeepsMultiServerFailover(t *testing.T) {
	c, err := NewProductionFromAddrs("127.0.0.1:11211,127.0.0.1:11212")
	c = requireClient(t, c, err)
	t.Cleanup(func() { noError(t, c.Close()) })
	equal(t, DefaultFailover(), c.rt.failover)
	hasLen(t, c.LiveServers(), 2)
}

func TestDiscoveryBackoff(t *testing.T) {
	equal(t, time.Second, discoveryBackoff(time.Second, 1))
	d4 := discoveryBackoff(time.Second, 4)
	if d4 < 6400*time.Millisecond || d4 > 8*time.Second {
		t.Fatalf("fail4=%v", d4)
	}
	d20 := discoveryBackoff(time.Second, 20)
	if d20 < 4*time.Minute || d20 > 5*time.Minute {
		t.Fatalf("capped=%v", d20)
	}
	equal(t, 290*time.Second, discoveryBackoff(290*time.Second, 1))
	if got := discoveryBackoff(290*time.Second, 20); got < 290*time.Second || got > 5*time.Minute {
		t.Fatalf("near cap=%v", got)
	}
	equal(t, time.Hour, discoveryBackoff(time.Hour, 20))
}
