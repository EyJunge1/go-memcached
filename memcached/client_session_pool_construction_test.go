package memcached

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestSessionPoolConstruction(t *testing.T) {
	for _, scenario := range []string{"progress", "cancel", "close", "retire", "replacement"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testSessionPoolConstruction(t, scenario)
			})
		})
	}
}

func testSessionPoolConstruction(t *testing.T, scenario string) {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 2, 2
		cfg.Transport.DialTimeout = TimeoutNone
		cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			if dials.Add(1) == 1 {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			local, peer := net.Pipe()
			t.Cleanup(func() { _ = peer.Close() })
			return local, nil
		}
	})
	defer func() { _ = c.Close() }()
	key := []byte("key")
	pin := c.On(mustServers(t, c, 1)[0])
	type result struct {
		pool *SessionPool
		err  error
	}
	first, second := make(chan result, 1), make(chan result, 1)
	buildCtx, abort := context.WithCancel(t.Context())
	defer abort()
	go func() {
		p, err := c.SessionPool(buildCtx, key, 2)
		first <- result{p, err}
	}()
	awaitLifecycle(t, started)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		p, err := pin.SessionPool(ctx, 2)
		second <- result{p, err}
	}()
	// Let the pinned constructor reach its wait while the routed dial is held.
	synctest.Wait()
	equal(t, int32(1), dials.Load())
	checkFailure := func(ch <-chan result, want error) {
		t.Helper()
		r := awaitLifecycle(t, ch)
		isNil(t, r.pool)
		isErrorIs(t, r.err, want)
	}
	switch scenario {
	case "close":
		noError(t, c.Close())
		checkFailure(second, ErrClosed)
		checkFailure(first, ErrClosed)
		return
	case "retire":
		noError(t, c.SetServers([]Server{{Address: "127.0.0.1:11212"}}))
		checkFailure(second, ErrInvalidAddress)
		checkFailure(first, errPoolClosed)
		return
	case "replacement":
		// Single checkouts and replacements can use the spare slot even
		// while one constructor holds the token and another waits for it.
		live, err := pin.SessionPool(t.Context(), 1)
		noError(t, err)
		live = requirePtr(t, live)
		defer func() { _ = live.Close() }()
		noError(
			t,
			live.Do(t.Context(), func(_ context.Context, s *Session) error { return s.Close() }),
		)
		noError(t, live.Do(t.Context(), func(context.Context, *Session) error { return nil }))
		close(release)
		synctest.Wait() // First now holds one session and waits for live's slot.
		abort()
		checkFailure(first, context.Canceled)
		noError(t, live.Close())
		r := awaitLifecycle(t, second)
		noError(t, r.err)
		noError(t, r.pool.Close())
		return
	case "cancel":
		cancel()
		checkFailure(second, context.Canceled)
	}
	close(release)
	r := awaitLifecycle(t, first)
	noError(t, r.err)
	equal(t, 2, r.pool.Size())
	noError(t, r.pool.Close())
	if scenario == "cancel" {
		go func() {
			p, err := pin.SessionPool(t.Context(), 2)
			second <- result{p, err}
		}()
	}
	r = awaitLifecycle(t, second)
	noError(t, r.err)
	equal(t, 2, r.pool.Size())
	noError(t, r.pool.Close())
	equal(t, int32(2), dials.Load())
}
