package memcached

import (
	"context"
	"testing"
)

type rel36FirstErrContext struct {
	context.Context
	checked chan struct{}
}

func (c *rel36FirstErrContext) Err() error {
	err := c.Context.Err()
	if c.checked != nil {
		close(c.checked)
		c.checked = nil
	}
	return err
}

type rel36StaleConn struct {
	*mockConn
	stale   bool
	closing chan struct{}
	resume  chan struct{}
}

func (c *rel36StaleConn) isClosed() bool { return c.stale }

func (c *rel36StaleConn) closeSilent() error {
	close(c.closing)
	<-c.resume
	return c.mockConn.closeSilent()
}

func TestREL36CanceledIdleCheckout(t *testing.T) {
	for _, scenario := range []string{"mutex", "stale-classic", "stale-stream"} {
		t.Run(scenario, func(t *testing.T) {
			const poolLimit = 2
			p := newConnPool(
				poolLimit,
				poolLimit,
				_noConnLifetime,
				_noIdleTimeout,
				func(context.Context) (wireConn, error) {
					t.Error("idle checkout unexpectedly dialed")
					return nil, errPoolClosed
				},
			)
			defer p.closePool()
			p.maxStreams = 1
			idle := newMockConn()
			p.open.Add(1)
			noError(t, p.put(idle))

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type result struct {
				cn  wireConn
				err error
			}
			done := make(chan result, 1)
			if scenario == "mutex" {
				checked := make(chan struct{})
				caller := &rel36FirstErrContext{Context: ctx, checked: checked}
				p.mu.Lock()
				go func() {
					cn, err := p.get(caller)
					done <- result{cn, err}
				}()
				<-checked // The pre-lock Err check has already read nil.
				cancel()
				p.mu.Unlock()
			} else {
				stale := &rel36StaleConn{
					mockConn: newMockConn(),
					closing:  make(chan struct{}),
					resume:   make(chan struct{}),
				}
				p.open.Add(1)
				noError(t, p.put(stale))
				stale.stale = true // This is the hot end of the idle stack.
				checkout := p.get
				if scenario == "stale-stream" {
					checkout = p.tryStreamConn
				}
				go func() {
					cn, err := checkout(ctx)
					done <- result{cn, err}
				}()
				<-stale.closing
				// Close runs outside mu; force the same checkout to retake it
				// only after cancellation, with a healthy idle socket waiting.
				p.mu.Lock()
				close(stale.resume)
				cancel()
				p.mu.Unlock()
			}

			got := <-done
			if got.cn != nil || got.err != context.Canceled {
				t.Fatalf(
					"canceled checkout = (%v, %v); want (nil, context.Canceled)",
					got.cn,
					got.err,
				)
			}
			stats := p.stats()
			equal(t, 1, stats.TotalConns)
			equal(t, 1, stats.IdleConns)
			equal(t, int64(0), stats.IdleHits)
			equal(t, 0, p.streamOpen)
			cn, err := p.get(context.Background())
			noError(t, err)
			equal(t, wireConn(idle), cn)
			noError(t, p.put(cn))
		})
	}
}
