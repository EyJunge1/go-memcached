package memcached

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestTakeColdIdle(t *testing.T) {
	const poolLimit = 2
	p := newConnPool(poolLimit, poolLimit, _noConnLifetime, _noIdleTimeout, nil)
	if got := p.takeColdIdle(time.Second); got != nil {
		t.Fatal("empty pool should return nil")
	}

	const checkoutUnixSeconds = 100
	now := time.Unix(checkoutUnixSeconds, 0)
	p.now = func() time.Time { return now }
	young := &mockConn{returnedAt: now.Add(-100 * time.Millisecond)}
	cold := &mockConn{returnedAt: now.Add(-2 * time.Second)}
	young.setConnPool(p)
	cold.setConnPool(p)
	p.idle = []wireConn{cold, young}

	if got := p.takeColdIdle(5 * time.Second); got != nil {
		t.Fatal("cold idle younger than minIdle should stay")
	}
	got := p.takeColdIdle(time.Second)
	if got != cold {
		t.Fatalf("got %#v want cold", got)
	}
	hasLen(t, p.idle, 1)

	p.closed.Store(true)
	if got := p.takeColdIdle(0); got != nil {
		t.Fatal("closed pool should return nil")
	}
}

func TestPingOneIdleHealthy(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	noError(t, client.Store(ctx, Item{Key: []byte("k"), Value: []byte("v")}))

	client.mu.RLock()
	var pool *connPool
	var node *addr
	for _, a := range client.addrs {
		pool = client.connPools[a.id()]
		node = a
		break
	}
	client.mu.RUnlock()
	if pool == nil || node == nil {
		t.Fatal("missing pool")
	}
	pool.mu.Lock()
	for _, cn := range pool.idle {
		if c, ok := cn.(*conn); ok {
			c.returnedAt = time.Now().Add(-time.Minute)
		}
	}
	nIdle := len(pool.idle)
	pool.mu.Unlock()
	if nIdle == 0 {
		t.Fatal("expected idle conn after store")
	}

	client.probeNodeHealth(ctx, node, time.Millisecond, time.Second)
	ps := client.PoolStats()
	hasLen(t, ps, 1)
}

func TestHealthTickPoolPressureDoesNotStrikeOrStarveNextNode(t *testing.T) {
	busy := startFakeMemcached(t)
	good := startFakeMemcached(t)
	c := testClient(t, busy.Addr()+","+good.Addr(), func(cfg *Config) {
		cfg.Pool.MaxIdle, cfg.Pool.MaxOpen = 1, 1
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
	})
	addrs := mustClusterAddrs(t, c, 2)
	lease, err := c.getConn(context.Background(), addrs[0])
	noError(t, err)
	defer func() { _ = lease.release() }()
	c.noteFailure(addrs[1])
	hasLen(t, c.LiveServers(), 1)

	c.healthTick(0, 40*time.Millisecond)
	hasLen(t, c.LiveServers(), 2)
	hasLen(t, c.DeadServers(), 0)
}

func TestHealthTickStrikesAtMostOncePerNode(t *testing.T) {
	addr, dials := startCloseAfterCommand(t, "version")
	c := testClient(t, addr, func(cfg *Config) { cfg.Failover = DefaultFailover() })
	nodes := mustClusterAddrs(t, c, 1)
	cn, err := c.getConn(context.Background(), nodes[0])
	if err != nil {
		t.Fatal(err)
	}
	noError(t, cn.release())

	c.healthTick(0, time.Second)
	hasLen(t, c.LiveServers(), 1)
	equal(t, int32(1), dials.Load())
	c.healthTick(0, time.Second)
	hasLen(t, c.LiveServers(), 0)
	equal(t, int32(2), dials.Load())
}

func TestHealthTickDialUsingProbeBudgetIsATransportFailure(t *testing.T) {
	c := testClient(t, "127.0.0.1:1", func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.Transport.DialTimeout = TimeoutNone
		cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	c.healthTick(0, 20*time.Millisecond)
	hasLen(t, c.DeadServers(), 1)
}

func TestHealthTickConfiguredDialTimeoutStrikes(t *testing.T) {
	c := testClient(t, "127.0.0.1:1", func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.Transport.DialTimeout = 10 * time.Millisecond
		cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	c.healthTick(0, time.Second)
	hasLen(t, c.DeadServers(), 1)
}

func TestHealthTickBypassesMinIdleWarmup(t *testing.T) {
	srv := startFakeMemcached(t)
	var dials atomic.Int32
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MinIdle, cfg.Pool.MaxIdle, cfg.Pool.MaxOpen = 3, 3, 3
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	c.healthTick(0, time.Second)
	equal(t, int32(1), dials.Load())
	nodes := mustClusterAddrs(t, c, 1)
	p := nodes[0].pool.Load()
	isFalse(t, p.warmed.Load())
	equal(t, 1, p.stats().IdleConns)
}

func TestHealthTickAbandonsStuckDialWithoutFreeingSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bad, good = "127.0.0.1:11211", "127.0.0.1:11212"
		late, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		unblock := make(chan struct{})
		defer func() {
			select {
			case <-unblock:
			default:
				close(unblock)
			}
		}()
		dials := 0
		c := testClient(t, bad+","+good, func(cfg *Config) {
			cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
			cfg.Failover = Failover{FailureLimit: 1}
			cfg.Transport.DialTimeout = TimeoutNone
			cfg.Transport.Dial = func(_ context.Context, _, address string) (net.Conn, error) {
				if address == bad {
					dials++
					if dials == 1 {
						<-unblock
						return late, nil
					}
				}
				cn, server := net.Pipe()
				go func() {
					defer func() { _ = server.Close() }()
					r := bufio.NewReader(server)
					for {
						line, err := r.ReadString('\n')
						if err != nil || line != "version\r\n" {
							return
						}
						if _, err := io.WriteString(server, "VERSION test\r\n"); err != nil {
							return
						}
					}
				}()
				return cn, nil
			}
		})
		defer func() { noError(t, c.Close()) }()
		nodes, _ := c.snapshotCluster()
		equal(t, bad, nodes[0].Address)
		for range 3 {
			c.noteFailure(nodes[1])
			c.healthTick(0, time.Second)
			synctest.Wait()
			dead, live := c.DeadServers(), c.LiveServers()
			hasLen(t, dead, 1)
			hasLen(t, live, 1)
			equal(t, bad, dead[0].Address)
			equal(t, good, live[0].Address)
			equal(t, 1, dials)
			equal(t, 1, nodes[0].pool.Load().stats().TotalConns)
		}

		close(unblock)
		synctest.Wait()
		equal(t, 0, nodes[0].pool.Load().stats().TotalConns)
		_, err := peer.Read(make([]byte, 1))
		isErrorIs(t, err, io.EOF)
		c.healthTick(0, time.Second)
		hasLen(t, c.DeadServers(), 0)
		equal(t, 2, dials)
	})
}

func TestStoppedHealthProbeDoesNotStrike(t *testing.T) {
	started := make(chan struct{})
	c := testClient(t, "127.0.0.1:1", func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.Transport.DialTimeout = TimeoutNone
		cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	c.healthStop = make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); c.healthTick(0, time.Second) }()
	<-started
	c.healthOnce.Do(func() { close(c.healthStop) })
	<-done
	hasLen(t, c.DeadServers(), 0)
}
