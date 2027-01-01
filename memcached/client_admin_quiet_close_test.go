package memcached

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestQuietAdminBroadcastPoolWait(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
		deny error
	}{
		{"client close", ErrClosed, context.Canceled},
		{"caller cancellation", context.Canceled, ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obs := &recordingObserver{}
				c := testClient(t, "127.0.0.1:1,127.0.0.1:2", func(cfg *Config) {
					cfg.AllowAdmin = true
					cfg.Observer = obs
					cfg.Cluster.FanoutWorkers = 1
					cfg.Pool.MaxOpen = 1
				})
				defer func() { _ = c.Close() }()
				all := mustAdmin(t, c).All()
				// The worker waits on the first member and drains the second after interruption.
				pool, err := c.poolForNode(c.addrs[0])
				noError(t, err)
				waiting, resume := make(chan struct{}), make(chan struct{})
				pool.mu.Lock()
				reserved := pool.reserveOpenSlotLocked()
				pool.beforeWait = func(*connPool) {
					close(waiting)
					<-resume
				}
				pool.mu.Unlock()
				isTrue(t, reserved)
				defer pool.releaseOpen()

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- all.SetVerbosity(ctx, 1, AdminOpts{NoReply: true}) }()
				awaitLifecycle(t, waiting)
				if tc.want == ErrClosed {
					closed := make(chan error, 1)
					go func() { closed <- c.Close() }()
					// Let Close cancel the worker context before checkout returns.
					synctest.Wait()
					close(resume)
					noError(t, awaitLifecycle(t, closed))
					noError(t, ctx.Err())
				} else {
					cancel()
					close(resume)
				}
				result := awaitLifecycle(t, done)
				events := obs.snapshot()
				hasLen(t, events, 1)
				equal(t, OpVerbosity, events[0].Op)
				for source, got := range map[string]error{"operation": result, "event": events[0].Err} {
					if !errors.Is(got, tc.want) || errors.Is(got, tc.deny) ||
						errors.Is(got, ErrTransport) {
						t.Errorf("%s: got %v, want %v without %v", source, got, tc.want, tc.deny)
					}
				}
			})
		})
	}
}
