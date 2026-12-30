package memcached

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestConnPoolCleanupMaxIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := newConnPool(_testPoolMaxIdle, _testPoolMaxOpen, time.Hour, time.Second, createConn)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		for range 10 {
			go func() {
				cn, err := pool.get(ctx)
				isNil(t, err)
				notNil(t, cn)

				time.Sleep(200 * time.Millisecond)
				_ = pool.put(cn)
			}()
		}

		time.Sleep(100 * time.Millisecond)
		stat := pool.stats()
		t.Logf("Before cleanup: %+v", stat)
		equal(t, 10, stat.TotalConns)
		equal(t, 0, stat.IdleConns)
		equal(t, 10, stat.MaxOpen)
		equal(t, 5, stat.MaxIdle)
		equal(t, int64(0), stat.closedIdleCap)
		equal(t, int64(0), stat.closedLifetime)
		equal(t, int64(0), stat.closedIdleAge)

		time.Sleep(3 * time.Second)
		equal(t, 0, int(pool.open.Load()))
		equal(t, 0, pool.stats().IdleConns)
		isFalse(t, pool.closed.Load())

		stat = pool.stats()
		t.Logf("After cleanup: %+v", stat)
		equal(t, 0, stat.TotalConns)
		equal(t, 0, stat.IdleConns)
		equal(t, 10, stat.MaxOpen)
		equal(t, 5, stat.MaxIdle)
		equal(t, int64(5), stat.closedIdleCap)
		equal(t, int64(0), stat.closedLifetime)
		equal(t, int64(5), stat.closedIdleAge)
		noError(t, pool.closePool())
	})
}

func TestConnPoolCleanupMaxLife(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := newConnPool(_testPoolMaxIdle, _testPoolMaxOpen, 2*time.Second, time.Hour, func(context.Context) (wireConn, error) {
			return &cleanerLifetimeConn{mockConn: newMockConn(), lifetime: conn{createdAt: time.Now()}}, nil
		})
		defer func() { noError(t, pool.closePool()) }()
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		for range 10 {
			go func() {
				cn, err := pool.get(ctx)
				isNil(t, err)
				notNil(t, cn)

				time.Sleep(200 * time.Millisecond)
				_ = pool.put(cn)
			}()
		}

		time.Sleep(100 * time.Millisecond)
		stat := pool.stats()
		t.Logf("Before cleanup: %+v", stat)
		equal(t, 10, stat.TotalConns)
		equal(t, 0, stat.IdleConns)
		equal(t, 10, stat.MaxOpen)
		equal(t, 5, stat.MaxIdle)
		equal(t, int64(0), stat.closedIdleCap)
		equal(t, int64(0), stat.closedLifetime)
		equal(t, int64(0), stat.closedIdleAge)

		time.Sleep(3 * time.Second)
		equal(t, 0, int(pool.open.Load()))
		equal(t, 0, pool.stats().IdleConns)
		isFalse(t, pool.closed.Load())

		stat = pool.stats()
		t.Logf("After cleanup: %+v", stat)
		equal(t, 0, stat.TotalConns)
		equal(t, 0, stat.IdleConns)
		equal(t, 10, stat.MaxOpen)
		equal(t, 5, stat.MaxIdle)
		equal(t, int64(5), stat.closedIdleCap)
		equal(t, int64(5), stat.closedLifetime)
		equal(t, int64(0), stat.closedIdleAge)
	})
}

func TestConnectionCleanerRunLockedBothLimits(t *testing.T) {
	const poolLimit = 10
	pool := newConnPool(poolLimit, poolLimit, time.Hour, time.Hour, createConn)
	fixedNow := testUTCDate(t, "2024-01-01")
	pool.now = func() time.Time { return fixedNow }

	idleExpired := newMockConn()
	idleExpired.createdAt = fixedNow.Add(-30 * time.Minute)
	idleExpired.returnedAt = fixedNow.Add(-2 * time.Hour)

	lifeExpired := newMockConn()
	lifeExpired.createdAt = fixedNow.Add(-2 * time.Hour)
	lifeExpired.returnedAt = fixedNow.Add(-time.Minute)

	fresh := newMockConn()
	fresh.createdAt = fixedNow.Add(-time.Minute)
	fresh.returnedAt = fixedNow.Add(-time.Minute)

	pool.idle = append(pool.idle, idleExpired)
	pool.idle = append(pool.idle, lifeExpired)
	pool.idle = append(pool.idle, fresh)
	pool.open.Store(3)
	pool.maxIdleTime = time.Hour
	pool.maxLifetime = time.Hour

	d, closing := pool.connectionCleanerRunLocked(time.Hour)
	hasLen(t, closing, 2)
	equal(t, int64(1), pool.closedIdleAge)
	equal(t, int64(1), pool.closedLifetime)
	equal(t, 1, len(pool.idle))
	greater(t, d, time.Duration(0))

	kept := pool.idle[len(pool.idle)-1]
	pool.idle = pool.idle[:len(pool.idle)-1]
	same(t, fresh, kept)
}

func TestConnectionCleanerRunLockedPutAfterCleaner(t *testing.T) {
	const maxIdle, maxOpen = 2, 3
	pool := newConnPool(maxIdle, maxOpen, time.Hour, time.Hour, createConn)
	t.Cleanup(func() { _ = pool.closePool() })
	now := time.Now()
	idle := &mockConn{createdAt: now, returnedAt: now}
	expired := &mockConn{createdAt: now, returnedAt: now.Add(-2 * time.Hour)}
	returned := &mockConn{createdAt: now, returnedAt: now}
	pool.idle = append(pool.idle, expired, idle)
	pool.open.Store(3)
	pool.maxIdleTime = time.Hour

	pool.mu.Lock()
	_, closing := pool.connectionCleanerRunLocked(time.Hour)
	pool.mu.Unlock()
	hasLen(t, closing, 1)

	noError(t, pool.put(returned))
	// maxIdle=2: idle survivor + returned, or returned replaces if full after cleaner
	equal(t, 2, pool.stats().IdleConns)
}

func TestConnPoolCleanupConcurrentGet(t *testing.T) {
	const poolLimit = 8
	pool := newConnPool(poolLimit, poolLimit, time.Hour, 100*time.Millisecond, createConn)
	ctx := context.Background()

	for range 8 {
		cn, err := pool.get(ctx)
		noError(t, err)
		noError(t, pool.put(cn))
	}

	done := make(chan struct{})
	var getErr error
	go func() {
		defer close(done)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			cn, err := pool.get(ctx)
			if err != nil {
				getErr = err
				return
			}
			if cn == nil {
				getErr = errors.New("nil conn")
				return
			}
			_ = pool.put(cn)
		}
	}()

	<-done
	noError(t, getErr)
	noError(t, pool.closePool())
	equal(t, 0, int(pool.open.Load()))
}

func TestMinIdleDoesNotRetainIdleExpired(t *testing.T) {
	var created atomic.Int32
	const maxIdle, maxOpen = 2, 4
	pool := newConnPool(maxIdle, maxOpen, _noConnLifetime, time.Hour, func(context.Context) (wireConn, error) {
		created.Add(1)
		return newMockConn(), nil
	})
	t.Cleanup(func() { _ = pool.closePool() })
	pool.minIdle = 1
	fixed := testUTCDate(t, "2024-01-01")
	pool.now = func() time.Time { return fixed }

	old := newMockConn()
	old.createdAt = fixed.Add(-time.Minute)
	old.returnedAt = fixed.Add(-2 * time.Hour)
	pool.idle = append(pool.idle, old)
	pool.open.Store(1)

	pool.mu.Lock()
	_, closing := pool.connectionCleanerRunLocked(time.Hour)
	pool.mu.Unlock()
	hasLen(t, closing, 1)
	equal(t, 0, pool.stats().IdleConns)
	pool.closeReaped(closing)
	pool.ensureMinIdle(context.Background())
	pool.mu.Lock()
	idle := append([]wireConn(nil), pool.idle...)
	pool.mu.Unlock()
	hasLen(t, idle, 1)
	equal(t, 1, int(pool.open.Load()))
	equal(t, int32(1), created.Load())
	if idle[0] == old {
		t.Fatal("minIdle retained the idle-expired connection")
	}
}

type cleanerTrackedConn struct {
	*mockConn
	onClose func()
}

func (c *cleanerTrackedConn) Close() error {
	c.onClose()
	return nil
}

func (c *cleanerTrackedConn) closeSilent() error { return c.Close() }

func TestCleanerDoesNotExceedMaxOpenUnderGet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 2
		var live, peak, dials atomic.Int32
		reaping, finishReap := make(chan struct{}), make(chan struct{})
		pool := newConnPool(limit, limit, 0, time.Hour, func(context.Context) (wireConn, error) {
			liveNow := live.Add(1)
			for prev := peak.Load(); liveNow > prev; prev = peak.Load() {
				if peak.CompareAndSwap(prev, liveNow) {
					break
				}
			}
			m := newMockConn()
			first := dials.Add(1) == 1
			if first {
				m.returnedAt = time.Now().Add(-2 * time.Hour)
			}
			return &cleanerTrackedConn{mockConn: m, onClose: func() {
				if first {
					close(reaping)
					<-finishReap
				}
				live.Add(-1)
			}}, nil
		})
		defer func() { noError(t, pool.closePool()) }()
		pool.minIdle = limit
		ctx := context.Background()
		old, err := pool.get(ctx)
		noError(t, err)
		held, err := pool.get(ctx)
		noError(t, err)
		noError(t, pool.put(old))
		<-reaping

		type result struct {
			conn wireConn
			err  error
		}
		got := make(chan result, 1)
		go func() {
			cn, err := pool.get(ctx)
			got <- result{cn, err}
		}()
		synctest.Wait()
		if len(got) != 0 || live.Load() != limit {
			t.Error("checkout did not wait for the reaped socket to close")
		}
		close(finishReap)
		synctest.Wait()
		select {
		case res := <-got:
			noError(t, res.err)
			noError(t, pool.put(res.conn))
		default:
			t.Fatal("checkout did not resume after reap")
		}
		noError(t, pool.put(held))
		equal(t, int64(1), pool.stats().closedIdleAge)
		equal(t, int32(3), dials.Load())
		equal(t, int32(limit), peak.Load())
		noError(t, pool.closePool())
		equal(t, int32(0), live.Load())
	})
}

func TestEnsureMinIdleStopsWithoutProgress(t *testing.T) {
	var pool *connPool
	var held wireConn
	var dials int
	ctx := context.Background()
	const maxIdle, maxOpen = 2, 4
	pool = newConnPool(maxIdle, maxOpen, _noConnLifetime, _noIdleTimeout, func(ctx context.Context) (wireConn, error) {
		dials++
		if dials == 2 {
			// Simulate the idle socket being checked out while prefill dials.
			var err error
			held, err = pool.get(ctx)
			noError(t, err)
		}
		return newMockConn(), nil
	})
	t.Cleanup(func() { _ = pool.closePool() })
	pool.minIdle = 2
	first, err := pool.get(ctx)
	noError(t, err)
	noError(t, pool.put(first))

	pool.ensureMinIdle(ctx)
	equal(t, 2, dials)
	equal(t, 1, pool.stats().IdleConns)
	same(t, first, held)
	noError(t, pool.put(held))
}

type cleanerLifetimeConn struct {
	*mockConn
	lifetime conn
}

func (c *cleanerLifetimeConn) expired(since time.Time) (time.Duration, bool) {
	return c.lifetime.expired(since)
}

func TestConnPoolCleanerReapsAtLifetimeBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lifetime = 10 * time.Second
		const remaining = 500 * time.Millisecond
		const poolLimit = 2
		pool := newConnPool(poolLimit, poolLimit, lifetime, _noIdleTimeout, func(context.Context) (wireConn, error) {
			return &cleanerLifetimeConn{mockConn: newMockConn(), lifetime: conn{createdAt: time.Now()}}, nil
		})
		defer func() { noError(t, pool.closePool()) }()
		older, err := pool.get(context.Background())
		noError(t, err)
		time.Sleep(lifetime - remaining)
		fresh, err := pool.get(context.Background())
		noError(t, err)
		noError(t, pool.put(fresh))
		synctest.Wait() // The cleaner initially sees only the fresh socket.
		noError(t, pool.put(older))

		time.Sleep(remaining - time.Nanosecond)
		synctest.Wait()
		equal(t, 2, pool.stats().IdleConns)
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		stats := pool.stats()
		equal(t, 1, stats.TotalConns)
		equal(t, 1, stats.IdleConns)
		equal(t, int64(1), stats.closedLifetime)
		survivor, err := pool.get(context.Background())
		noError(t, err)
		same(t, fresh, survivor)
		noError(t, pool.put(survivor))
	})
}

func TestCleanerExpiresIdleWhileMinIdleDialIsPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		var dials int
		const poolLimit = 2
		pool := newConnPool(poolLimit, poolLimit, _noConnLifetime, 2*time.Second, func(ctx context.Context) (wireConn, error) {
			dials++
			if dials == 3 {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return newMockConn(), nil
		})
		defer func() { noError(t, pool.closePool()) }()
		pool.minIdle = 2
		old, err := pool.get(context.Background())
		noError(t, err)
		fresh, err := pool.get(context.Background())
		noError(t, err)
		requireType[*mockConn](t, old).returnedAt = time.Now().Add(-time.Second)
		noError(t, pool.put(old))
		noError(t, pool.put(fresh))

		<-started // The older socket expired and refill is now blocked in Dial.
		equal(t, 1, pool.stats().IdleConns)
		time.Sleep(time.Second)
		synctest.Wait()
		stats := pool.stats()
		equal(t, 0, stats.IdleConns)
		equal(t, 1, stats.TotalConns) // only the pending dial still owns a slot
		equal(t, int64(2), stats.closedIdleAge)
		equal(t, 3, dials)
	})
}

func TestSharedLeaseWarmsClassicMinIdleWithinMaxOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const poolLimit = 3
		pool := newConnPool(poolLimit, poolLimit, _noConnLifetime, _noIdleTimeout, createConn)
		defer func() { noError(t, pool.closePool()) }()
		pool.minIdle, pool.maxStreams = 3, 1
		lease, err := pool.tryStreamConn(context.Background())
		noError(t, err)
		defer func() { noError(t, lease.release()) }()
		synctest.Wait()
		stats := pool.stats()
		equal(t, 2, stats.IdleConns)
		equal(t, 3, stats.TotalConns)
	})
}

func TestAbandonedStreamDialRetainsStreamReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		unblock := make(chan struct{})
		defer func() {
			select {
			case <-unblock:
			default:
				close(unblock)
			}
		}()
		c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
			cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
			cfg.Transport.DialTimeout = TimeoutNone
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
				<-unblock
				return raw, nil
			}
		})
		defer func() { noError(t, c.Close()) }()
		nodes, _ := c.snapshotCluster()
		p, err := c.poolForNode(nodes[0])
		noError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = p.tryStreamConn(ctx)
		isErrorIs(t, err, context.DeadlineExceeded)
		_, err = p.tryStreamConn(context.Background())
		isErrorIs(t, err, errNoStream) // MaxOpen still has a spare classic slot.
		equal(t, 1, p.stats().TotalConns)
		close(unblock)
		synctest.Wait()
		p.mu.Lock()
		streams := p.streamOpen
		p.mu.Unlock()
		equal(t, 0, streams)
		equal(t, 0, p.stats().TotalConns)
	})
}

func TestPoolShutdownTracksSocketDuringAuth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
			// net.Pipe has no verifiable peer address; this fixture tests shutdown during auth.
			cfg.Auth = &Auth{User: "user", Pass: "pass", AllowPlaintext: true}
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return raw, nil }
		})
		nodes, _ := c.snapshotCluster()
		p, err := c.poolForNode(nodes[0])
		noError(t, err)
		done := make(chan error, 1)
		go func() {
			_, err := c.getConn(context.Background(), nodes[0])
			done <- err
		}()
		reader := bufio.NewReader(peer)
		_, err = reader.ReadString('\n') // auth command header
		noError(t, err)
		_, err = reader.ReadString('\n') // auth command body; do not send a reply
		noError(t, err)
		p.mu.Lock()
		tracked := len(p.sockets)
		p.mu.Unlock()
		equal(t, 1, tracked)
		equal(t, 0, p.stats().IdleConns)
		now := time.Now()
		noError(t, c.Close())
		isErrorIs(t, <-done, ErrClosed)
		equal(t, now, time.Now()) // shutdown, not the auth deadline, interrupted I/O
		equal(t, 0, p.stats().TotalConns)
	})
}

func TestConnPoolCloseCancelsCleanerDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		const maxIdle, maxOpen = 1, 2
		pool := newConnPool(maxIdle, maxOpen, _noConnLifetime, _noIdleTimeout, func(ctx context.Context) (wireConn, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		pool.minIdle = 1

		pool.scheduleMinIdle()
		<-started
		noError(t, pool.closePool())
		equal(t, 0, int(pool.open.Load()))
	})
}
