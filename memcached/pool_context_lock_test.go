package memcached

import (
	"context"
	"testing"
)

type poolLockContext struct {
	context.Context
	pool *connPool
	t    *testing.T
}

func (c poolLockContext) checkUnlocked() {
	// No other goroutine uses this pool. A blocking stats call here would
	// deadlock if checkout already holds the mutex.
	if !c.pool.mu.TryLock() {
		c.t.Error("checkout called the caller's context under the pool mutex")
		return
	}
	c.pool.mu.Unlock()
}

func (c poolLockContext) Err() error {
	c.checkUnlocked()
	return c.Context.Err()
}

func (c poolLockContext) Done() <-chan struct{} {
	c.checkUnlocked()
	return c.Context.Done()
}

func TestPoolCheckoutContextOutsideLock(t *testing.T) {
	for _, stream := range []bool{false, true} {
		const maxIdle, maxOpen = 1, 2
		p := newConnPool(maxIdle, maxOpen, _noConnLifetime, _noIdleTimeout, nil)
		p.maxStreams = 1
		p.open.Add(1)
		noError(t, p.put(newMockConn()))
		checkout := p.get
		if stream {
			checkout = p.tryStreamConn
		}
		cn, err := checkout(poolLockContext{t.Context(), p, t})
		noError(t, err)
		if cn == nil {
			t.Fatalf("checkout returned no connection (stream=%t)", stream)
		}
		if stream {
			noError(t, cn.release())
		} else {
			noError(t, p.put(cn))
		}
		p.closePool()
	}
}
