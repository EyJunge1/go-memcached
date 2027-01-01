package memcached

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestSessionPoolRunsConcurrentWorkersAndCloses(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	pool, err := client.SessionPool(ctx, []byte("worker"), 2)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, 2, pool.Size())

	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range 8 {
		wg.Go(func() {
			key := []byte("abcdefgh"[i : i+1])
			errs[i] = pool.Do(ctx, func(ctx context.Context, session *Session) error {
				return session.Store(ctx, Item{Key: key, Value: key})
			})
		})
	}
	wg.Wait()
	for _, err := range errs {
		noError(t, err)
	}
	for i := range 8 {
		key := []byte("abcdefgh"[i : i+1])
		equal(t, key, mustGet(ctx, t, client, key).Value)
	}

	noError(t, pool.Close())
	isErrorIs(t, pool.Do(ctx, func(context.Context, *Session) error { return nil }), ErrClosed)
}

func TestSessionPoolValidatesArguments(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	_, err := client.SessionPool(context.Background(), []byte("k"), 0)
	isErrorIs(t, err, ErrInvalidArgument)

	pool, err := client.SessionPool(context.Background(), []byte("k"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	isErrorIs(t, pool.Do(context.Background(), nil), ErrInvalidArgument)
}

func TestSessionPoolRejectsSizeAboveMaxOpen(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MaxOpen = 1
		cfg.Pool.MaxIdle = 1
	})
	_, err := client.SessionPool(context.Background(), []byte("k"), 2)
	isErrorIs(t, err, ErrInvalidArgument)
}

// waitObservedContext signals when Do evaluates its waiter select, without
// relying on scheduling sleeps or on the pool's choice of notification channel.
type waitObservedContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *waitObservedContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func TestSessionPoolDoContextCanceledWhileWaiting(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	pool, err := c.SessionPool(t.Context(), []byte("k"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	held, release := make(chan *Session, 1), make(chan struct{})
	var once sync.Once
	releaseLease := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseLease)
	owner := make(chan error, 1)
	go func() {
		owner <- pool.Do(context.Background(), func(_ context.Context, s *Session) error {
			held <- s
			<-release
			return nil
		})
	}()
	_ = awaitLifecycle(t, held)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waiting := &waitObservedContext{Context: ctx, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- pool.Do(waiting, func(context.Context, *Session) error { return ErrInvalidArgument })
	}()
	awaitLifecycle(t, waiting.waiting)
	cancel()
	isErrorIs(t, awaitLifecycle(t, done), context.Canceled)
	releaseLease()
	noError(t, awaitLifecycle(t, owner))
	noError(t, pool.Do(t.Context(), func(context.Context, *Session) error { return nil }))
}

func TestSessionPoolReservesCapacityForSharedStreams(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MaxOpen = 2
		cfg.Pool.SharedStreams = 1
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	key := []byte("worker")
	pool, err := c.SessionPool(ctx, key, 2)
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, pool)
	hasLen(t, c.PoolStats(), 0)

	mustStore(ctx, t, c, key, []byte("v"))
	node, err := c.pickNode(key)
	if err != nil {
		t.Fatal(err)
	}
	wirePool := node.pool.Load()
	notNil(t, wirePool)
	wirePool.mu.Lock()
	streams := wirePool.streamOpen
	wirePool.mu.Unlock()
	equal(t, 1, streams)

	pool, err = c.SessionPool(ctx, key, 2)
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, pool)
	pool, err = c.On(mustServers(t, c, 1)[0]).SessionPool(ctx, 2)
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, pool)
	equal(t, 1, wirePool.stats().TotalConns) // reject before a partial checkout

	pool, err = c.SessionPool(ctx, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	noError(t, pool.Do(ctx, func(ctx context.Context, s *Session) error {
		return s.Get(ctx, key, &GetResult{}, GetOpts{})
	}))
	equal(t, 2, wirePool.stats().TotalConns)
}

func TestSessionPoolUsesEffectiveStreamsLimit(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MaxOpen = 1
		cfg.Pool.SharedStreams = 3 // effectively disabled with only one slot
	})
	pool, err := c.SessionPool(t.Context(), []byte("k"), 1)
	noError(t, err)
	noError(t, pool.Close())
}

func TestSessionPoolClientCloseWakesWaiterAndRetiresActiveLease(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	pool, err := c.SessionPool(t.Context(), []byte("k"), 1)
	noError(t, err)
	t.Cleanup(func() { noError(t, pool.Close()) })
	held, release := make(chan *Session, 1), make(chan struct{})
	var once sync.Once
	releaseLease := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseLease)
	owner := make(chan error, 1)
	go func() {
		owner <- pool.Do(context.Background(), func(_ context.Context, s *Session) error {
			held <- s
			<-release
			return nil
		})
	}()
	s := awaitLifecycle(t, held)
	wirePool := requirePtr(t, s.cn.getConnPool())

	waiting := &waitObservedContext{Context: context.Background(), waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- pool.Do(waiting, func(context.Context, *Session) error { return ErrInvalidArgument })
	}()
	awaitLifecycle(t, waiting.waiting)
	noError(t, c.Close())
	isErrorIs(t, awaitLifecycle(t, done), ErrClosed)
	// The waiter must finish without waiting for the active callback to return.
	releaseLease()
	noError(t, awaitLifecycle(t, owner))
	isTrue(t, s.closed.Load())
	equal(t, 0, wirePool.stats().TotalConns)
}

func TestSessionPoolClientCloseRejectsIdleLease(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	pool, err := c.SessionPool(t.Context(), []byte("k"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	idle := requirePtr(t, pool.idle[0])
	wirePool := requirePtr(t, idle.cn.getConnPool())
	noError(t, c.Close())
	isErrorIs(
		t,
		pool.Do(t.Context(), func(context.Context, *Session) error { return ErrInvalidArgument }),
		ErrClosed,
	)
	noError(t, pool.Close())
	isTrue(t, idle.closed.Load())
	equal(t, 0, wirePool.stats().TotalConns)
}

func TestSessionPoolRetiresStaleLeaseAndKeepsReplacementSlot(t *testing.T) {
	one, two := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, one.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Pool.MaxOpen = 1
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	pool, err := c.SessionPool(ctx, []byte("k"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	var old *Session
	noError(t, pool.Do(ctx, func(_ context.Context, s *Session) error {
		old = s
		return c.SetServers([]Server{{Address: two.Addr()}})
	}))
	isTrue(t, requirePtr(t, old).closed.Load())
	// An unsuccessful replacement must return its empty slot to the pool.
	isErrorIs(
		t,
		pool.Do(ctx, func(context.Context, *Session) error { return ErrInvalidArgument }),
		ErrInvalidAddress,
	)
	noError(t, c.SetServers([]Server{{Address: one.Addr()}}))
	noError(t, pool.Do(ctx, func(_ context.Context, s *Session) error {
		isFalse(t, s == old)
		equal(t, pool.Server(), s.Server())
		return nil
	}))
}

func TestSessionPoolCON19RejectsReentry(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	pool, err := c.SessionPool(ctx, []byte("pin"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	noError(t, pool.Do(ctx, func(ctx context.Context, s *Session) error {
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		isErrorIs(t, pool.Do(child, func(context.Context, *Session) error {
			t.Error("nested callback ran")
			return nil
		}), ErrInvalidArgument)
		return s.Get(ctx, []byte("pin"), &GetResult{}, GetOpts{})
	}))
}

func TestSessionPoolCON19FullBudgetOwnsCheckoutUntilClose(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Pool.MaxOpen = 1 })
	key := []byte("pin")
	pool, err := c.SessionPool(t.Context(), key, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	idle := requirePtr(t, pool.idle[0])
	wirePool := requirePtr(t, idle.cn.getConnPool())
	waiting := make(chan struct{})
	wirePool.mu.Lock()
	wirePool.beforeWait = func(*connPool) { close(waiting) }
	wirePool.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- pool.Do(ctx, func(ctx context.Context, _ *Session) error {
			return c.Get(ctx, key, &GetResult{}, GetOpts{})
		})
	}()
	awaitLifecycle(t, waiting)
	cancel()
	isErrorIs(t, awaitLifecycle(t, done), context.Canceled)
	noError(t, pool.Close())
	noError(t, c.Get(t.Context(), key, &GetResult{}, GetOpts{}))
}

func TestSessionPoolREL22RetiresQuarantinedLease(t *testing.T) {
	one, two := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, one.Addr(), func(cfg *Config) {
		cfg.Servers = append(cfg.Servers, Server{Address: two.Addr()})
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Pool.MaxIdle = -1
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	key := []byte("pin")
	pool, err := c.SessionPool(ctx, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	old := requirePtr(t, pool.idle[0])
	wirePool := requirePtr(t, old.cn.getConnPool())
	isErrorIs(t, pool.Do(ctx, func(ctx context.Context, s *Session) error {
		c.noteFailure(s.node)
		return s.Get(ctx, key, &GetResult{}, GetOpts{})
	}), ErrInvalidAddress)
	isTrue(t, old.closed.Load())
	equal(t, 0, wirePool.stats().TotalConns)
	isErrorIs(t, pool.Do(ctx, func(context.Context, *Session) error {
		t.Error("callback admitted on a quarantined pin")
		return nil
	}), ErrInvalidAddress)
	c.noteSuccess(old.node)
	noError(t, pool.Do(ctx, func(ctx context.Context, s *Session) error {
		isFalse(t, s == old)
		equal(t, pool.Server(), s.Server())
		return s.Get(ctx, key, &GetResult{}, GetOpts{})
	}))
}

func TestSessionPoolCloseAbortsPendingReplacement(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Pool.MaxOpen = 1 })
	key := []byte("k")
	pool, err := c.SessionPool(t.Context(), key, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, pool.Close()) })
	noError(
		t,
		pool.Do(t.Context(), func(_ context.Context, s *Session) error { return s.Close() }),
	)

	external, err := c.Session(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, external.Close()) })
	wirePool := requirePtr(t, external.cn.getConnPool())
	waiting := make(chan struct{})
	wirePool.mu.Lock()
	wirePool.beforeWait = func(*connPool) { close(waiting) }
	wirePool.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		done <- pool.Do(context.Background(), func(context.Context, *Session) error { return ErrInvalidArgument })
	}()
	awaitLifecycle(t, waiting)
	noError(t, pool.Close())
	isErrorIs(t, awaitLifecycle(t, done), ErrClosed)
}
