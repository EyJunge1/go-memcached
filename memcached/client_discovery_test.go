package memcached

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

type testRefreshResolver func(string) ([]*addr, error)

func (r testRefreshResolver) Resolve(_ context.Context, spec string) ([]*addr, error) {
	return r(spec)
}

type testRefreshBuilder func([]*addr) picker

func (b testRefreshBuilder) Build(addrs []*addr) picker { return b(addrs) }

func TestResolverRefreshDoesNotOverwriteSetServers(t *testing.T) {
	for _, tc := range []struct {
		name, fixedSpec string
		aba, fail       bool
	}{
		{name: "changed spec"},
		{name: "fixed spec", fixedSpec: "127.0.0.1:11211"},
		{name: "membership ABA", aba: true},
		{name: "stale resolver error", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const original, manual, stale = "127.0.0.1:11211", "127.0.0.1:11212", "127.0.0.1:11213"
			entered, release, done := make(chan string, 1), make(chan struct{}), make(chan bool, 1)
			defer close(release)
			c := testClient(t, original, func(cfg *Config) {
				cfg.AllowSetServers = true
				cfg.Cluster.ResolveSpec = tc.fixedSpec
				cfg.Cluster.resolver = testRefreshResolver(func(spec string) ([]*addr, error) {
					entered <- spec
					<-release
					if tc.fail {
						return nil, errors.New("stale resolution failure")
					}
					return []*addr{newAddr("tcp", stale)}, nil
				})
			})
			go func() { done <- c.refreshMembership(false) }()
			equal(t, original, <-entered)
			noError(t, c.SetServers([]Server{{Address: manual}}))
			want := manual
			if tc.aba {
				noError(t, c.SetServers([]Server{{Address: original}}))
				want = original
			}
			version := c.clusterVersion.Load()
			release <- struct{}{}
			isFalse(t, <-done)
			equal(t, []Server{{Network: "tcp", Address: want}}, c.Servers())
			equal(t, version, c.clusterVersion.Load())
			noError(t, c.ResolverErr())
		})
	}
}

func TestResolverRefreshRechecksVersionAtCommit(t *testing.T) {
	const original, manual, resolved = "127.0.0.1:11211", "127.0.0.1:11212", "127.0.0.1:11213"
	building, release, done := make(chan struct{}), make(chan struct{}), make(chan bool, 1)
	defer close(release)
	c := testClient(t, original, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.resolver = testRefreshResolver(func(string) ([]*addr, error) {
			return []*addr{newAddr("tcp", resolved)}, nil
		})
		cfg.Cluster.pickBuilder = testRefreshBuilder(func(addrs []*addr) picker {
			if addrs[0].Address == resolved {
				close(building)
				<-release
			}
			return defaultPickBuilder().Build(addrs)
		})
	})
	go func() { done <- c.refreshMembership(false) }()
	<-building
	noError(t, c.SetServers([]Server{{Address: manual}}))
	release <- struct{}{}
	isFalse(t, <-done)
	equal(t, []Server{{Network: "tcp", Address: manual}}, c.Servers())
}

func TestResolverRefreshAppliesCurrentResult(t *testing.T) {
	const resolved = "127.0.0.1:11213"
	original := startFakeMemcached(t)
	c := testClient(t, original.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.resolver = testRefreshResolver(func(string) ([]*addr, error) {
			return []*addr{newAddr("tcp", resolved)}, nil
		})
	})
	noError(t, c.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("v")}))
	old, _ := c.snapshotCluster()
	if len(old) == 0 {
		t.Fatal("empty cluster before discovery")
	}
	pool := old[0].pool.Load()
	notNil(t, pool)
	version := c.clusterVersion.Load()
	isFalse(t, c.refreshMembership(false))
	equal(t, []Server{{Network: "tcp", Address: resolved}}, c.Servers())
	equal(t, version+1, c.clusterVersion.Load())
	isTrue(t, pool.closed.Load())
	noError(t, c.ResolverErr())

	isFalse(t, c.refreshMembership(false))
	equal(t, version+1, c.clusterVersion.Load())
}

func TestResolverRefreshBacksOffAfterConsecutiveFailures(t *testing.T) {
	const base = 15 * time.Millisecond
	minDelays := []time.Duration{0, base, 8 * base / 5, 16 * base / 5}
	var mu sync.Mutex
	var ticks []time.Time
	ready := make(chan struct{})
	_ = testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.ResolverRefresh = base
		cfg.Cluster.resolver = testRefreshResolver(func(string) ([]*addr, error) {
			mu.Lock()
			if len(ticks) < len(minDelays) {
				ticks = append(ticks, time.Now())
				if len(ticks) == len(minDelays) {
					close(ready)
				}
			}
			mu.Unlock()
			return nil, errors.New("resolve failed")
		})
	})
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for resolver tick")
	}
	for i := 1; i < len(ticks); i++ {
		if delay := ticks[i].Sub(ticks[i-1]); delay < minDelays[i] {
			t.Fatalf("retried after %v; want at least %v", delay, minDelays[i])
		}
	}
}

func TestResolverRefreshCloseCancelsDNSLookup(t *testing.T) {
	started := make(chan struct{})
	client, peer := net.Pipe()
	defer func() { _ = peer.Close(); _ = client.Close() }()
	var once sync.Once
	dns := &net.Resolver{
		PreferGo: true,
		Dial: func(context.Context, string, string) (net.Conn, error) {
			once.Do(func() { close(started) })
			return client, nil // DNS never answers the query.
		},
	}
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.ResolveSpec = "tcp4://blocked-dns.example.:11211"
		cfg.Cluster.resolver = defaultResolver{dns: dns}
		cfg.Transport.DialTimeout = time.Hour
	})
	pollDone := startJoinedDiscoveryPoll(c)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("DNS lookup did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		noError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel DNS lookup")
	}
	isTrue(t, <-pollDone)
}
