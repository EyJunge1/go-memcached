package memcached

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func awaitLifecycle[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for lifecycle event")
		var zero T
		return zero
	}
}

func awaitPoolReservationsReleased(t *testing.T, pool *connPool) {
	t.Helper()
	for {
		pool.mu.Lock()
		if pool.open.Load() == 0 {
			pool.mu.Unlock()
			return
		}
		if pool.waitCh == nil {
			pool.waitCh = make(chan struct{})
		}
		wait := pool.waitCh
		pool.mu.Unlock()
		awaitLifecycle(t, wait)
	}
}

func TestLifecycleCloseAbortsFanoutStreamRead(t *testing.T) {
	key := []byte("k")
	for _, workers := range []int{0, 2} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			left, right := net.Pipe()
			t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.Cluster.FanoutWorkers = workers
				cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return left, nil }
				cfg.Transport.ReadTimeout = TimeoutNone
			})
			peerRead, peerClosed := make(chan error, 1), make(chan error, 1)
			go func() {
				r := bufio.NewReader(right)
				_, err := r.ReadString('\n')
				peerRead <- err
				_, err = r.ReadByte()
				peerClosed <- err
			}()
			result := make(chan error, 1)
			finished := make(chan error, 1)
			go func() {
				finished <- c.runFanout(context.Background(), 1, func(ctx context.Context, _ int) {
					var dst MetaResult
					result <- c.Meta().Get(ctx, key, &dst, MetaGetValue())
				})
			}()
			noError(t, awaitLifecycle(t, peerRead))
			pool := c.addrs[0].pool.Load()
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			noError(t, awaitLifecycle(t, closed))
			if err := awaitLifecycle(
				t,
				result,
			); !errors.Is(err, ErrClosed) &&
				!errors.Is(err, context.Canceled) {
				t.Fatalf("expected shutdown error, got %v", err)
			}
			noError(t, awaitLifecycle(t, finished))
			isErrorIs(t, awaitLifecycle(t, peerClosed), io.EOF)
			equal(t, 0, pool.stats().TotalConns)
		})
	}
}

func TestLifecycleShutdownAbandonsNonCooperativeStreamDial(t *testing.T) {
	key := []byte("k")
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprint(remove), func(t *testing.T) {
			left, right := net.Pipe()
			t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
			started, release, canceled := make(
				chan struct{},
			), make(
				chan struct{},
			), make(
				chan struct{},
			)
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.AllowSetServers = true
				cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
				cfg.Transport.DialTimeout = TimeoutNone
				cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
					close(started)
					<-ctx.Done()
					close(canceled)
					<-release
					return left, nil
				}
			})
			result := make(chan error, 1)
			go func() {
				var dst MetaResult
				result <- c.Meta().Get(context.Background(), key, &dst, MetaGetValue())
			}()
			awaitLifecycle(t, started)
			pool := c.addrs[0].pool.Load()
			stopped := make(chan error, 1)
			go func() {
				if remove {
					stopped <- c.SetServers(nil)
				} else {
					stopped <- c.Close()
				}
			}()
			noError(t, awaitLifecycle(t, stopped))
			awaitLifecycle(t, canceled)
			if err := awaitLifecycle(t, result); err == nil {
				t.Fatal("stream unexpectedly succeeded")
			}
			// The abandoned dial still owns its slot until it returns.
			equal(t, 1, pool.stats().TotalConns)
			equal(t, 0, len(c.Servers()))
			once.Do(func() { close(release) })
			peerClosed := make(chan error, 1)
			go func() { _, err := right.Read(make([]byte, 1)); peerClosed <- err }()
			isErrorIs(t, awaitLifecycle(t, peerClosed), io.EOF)
			awaitPoolReservationsReleased(t, pool)
		})
	}
}

func TestLifecycleTLSVerificationCanCloseClient(t *testing.T) {
	addr, roots := startTLSVersionServer(t, "tls-lifecycle")
	closed := make(chan error, 1)
	var c *Client
	c = testClient(t, addr, func(cfg *Config) {
		cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
		cfg.Transport.DialTimeout = TimeoutNone
		cfg.Transport.TLS = &tls.Config{
			RootCAs:    roots,
			ServerName: "localhost",
			VerifyConnection: func(tls.ConnectionState) error {
				err := c.Close()
				closed <- err
				return err
			},
		}
	})
	pool, err := c.poolForNode(c.addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		var dst MetaResult
		result <- c.Meta().Get(context.Background(), []byte("k"), &dst, MetaGetValue())
	}()
	noError(t, awaitLifecycle(t, closed))
	isErrorIs(t, awaitLifecycle(t, result), ErrClosed)
	awaitPoolReservationsReleased(t, pool)
}

func TestLifecycleSharedStreamsUsePoolBudget(t *testing.T) {
	srv := startFakeMemcached(t)
	missing, sessionKey := []byte("missing"), []byte("k")
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			var dials atomic.Int32
			c := testClient(t, srv.Addr(), func(cfg *Config) {
				cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = limit, 3
				cfg.Transport.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
					dials.Add(1)
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var dst MetaResult
			noError(t, c.Meta().Get(ctx, missing, &dst, MetaGetValue()))
			node := c.addrs[0]
			p := node.pool.Load()
			equal(t, 1, p.stats().TotalConns)
			session, err := c.Session(ctx, sessionKey)
			noError(t, err)
			defer func() { _ = session.Close() }()
			equal(t, limit, p.stats().TotalConns)
			equal(t, limit, int(dials.Load()))
			if limit == 1 {
				if c.pickStream(node) != nil {
					t.Fatal("MaxOpen=1 must use classic dispatch")
				}
				return
			}
			stream := c.pickStream(node)
			stream.discardConn()
			equal(t, 1, p.stats().TotalConns)
			noError(t, c.Meta().Get(ctx, missing, &dst, MetaGetValue()))
			equal(t, 2, p.stats().TotalConns)
		})
	}
}

func TestLifecycleSaturatedStreamFallsBackToClassic(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	node := c.addrs[0]
	first, err := c.getConn(ctx, node)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.getConn(ctx, node)
	noError(t, err)
	defer func() { _ = second.release() }()

	p := node.pool.Load()
	waiting := make(chan struct{})
	var once sync.Once
	p.mu.Lock()
	p.beforeWait = func(*connPool) { once.Do(func() { close(waiting) }) }
	p.mu.Unlock()
	result := make(chan error, 1)
	go func() {
		var dst MetaResult
		result <- c.Meta().Get(ctx, []byte("missing"), &dst, MetaGetValue())
	}()
	awaitLifecycle(t, waiting)
	noError(t, first.release())
	noError(t, awaitLifecycle(t, result))
	equal(t, 2, p.stats().TotalConns)
	stream := requirePtr(t, c.pickStream(node))
	stream.mu.Lock()
	streamConn := stream.cn
	stream.mu.Unlock()
	if streamConn != nil {
		t.Fatal("saturated operation should have used the classic checkout")
	}
}

func TestLifecyclePoolHookCanReenterPanicAndClose(t *testing.T) {
	srv := startFakeMemcached(t)
	var c *Client
	var calls atomic.Int32
	reentered, closed := make(chan error, 1), make(chan error, 1)
	c = testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, -1
		cfg.Pool.OnCreate = func(PoolEvent) {
			switch calls.Add(1) {
			case 1:
				var dst []byte
				err := c.Version(context.Background(), &dst)
				reentered <- err
				panic("test pool hook panic")
			case 2:
				closed <- c.Close()
			}
		}
	})
	var dst []byte
	err := c.Version(context.Background(), &dst)
	noError(t, err)
	noError(t, awaitLifecycle(t, reentered))
	noError(t, awaitLifecycle(t, closed))
	err = c.Version(context.Background(), &dst)
	isErrorIs(t, err, ErrClosed)
}

func TestLifecycleDedicatedConnAndContext(t *testing.T) {
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return left, nil }
	})
	ctx, cancel := c.clientContext(context.Background())
	defer cancel()
	_, err := c.dialDedicated(ctx, c.addrs[0])
	noError(t, err)
	peerClosed := make(chan error, 1)
	go func() { _, err := right.Read(make([]byte, 1)); peerClosed <- err }()
	noError(t, c.Close())
	awaitLifecycle(t, ctx.Done())
	isErrorIs(t, context.Cause(ctx), ErrClosed)
	isErrorIs(t, awaitLifecycle(t, peerClosed), io.EOF)
}
