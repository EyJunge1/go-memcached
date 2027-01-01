package memcached

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
)

// gatedOpContext stops the call at its first context check after taking
// ownership. Canceling on release avoids depending on network scheduling.
type gatedOpContext struct {
	context.Context
	entered, resume chan struct{}
	once            sync.Once
}

func (ctx *gatedOpContext) Err() error {
	ctx.once.Do(func() { close(ctx.entered) })
	<-ctx.resume
	return context.Canceled
}

func TestSessionAndPreparedRunOwnStateUntilReturn(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	key := []byte("owned")
	values := [][]byte{[]byte("replacement")}

	t.Run("session", func(t *testing.T) {
		ctx := t.Context()
		s, err := c.Session(ctx, key)
		noError(t, err)
		s = requirePtr(t, s)
		t.Cleanup(func() { _ = s.Close() })
		p := c.Pipeline().Store(Item{Key: key, Value: []byte("default")}, nil)
		assertRunOwnsState(
			t,
			func(runCtx context.Context) error { return s.Run(runCtx, p) },
			s.Close,
		)
		noError(t, s.Close())
		isErrorIs(t, s.Get(ctx, key, &GetResult{}, GetOpts{}), ErrClosed)
	})

	t.Run("prepared text", func(t *testing.T) {
		ctx := t.Context()
		b, err := c.Pipeline().Store(Item{Key: key, Value: []byte("default")}, nil).Prepare()
		noError(t, err)
		b = requirePtr(t, b)
		t.Cleanup(func() { _ = b.Close() })
		assertRunOwnsState(
			t,
			func(runCtx context.Context) error { return b.RunValues(runCtx, values) },
			b.Close,
		)
		noError(t, b.Close())
		isErrorIs(t, b.Run(ctx), ErrClosed)
		isErrorIs(t, b.RunValues(ctx, values), ErrClosed)
	})

	t.Run("session prepared text", func(t *testing.T) {
		ctx := t.Context()
		s, err := c.Session(ctx, key)
		noError(t, err)
		s = requirePtr(t, s)
		t.Cleanup(func() { _ = s.Close() })
		b, err := c.Pipeline().Store(Item{Key: key, Value: []byte("default")}, nil).Prepare()
		noError(t, err)
		b = requirePtr(t, b)
		t.Cleanup(func() { _ = b.Close() })
		assertRunOwnsState(t, func(runCtx context.Context) error {
			return s.RunPreparedValues(runCtx, b, values)
		}, s.Close, b.Close)
		noError(t, s.RunPrepared(ctx, b))
		noError(t, b.Close())
		isErrorIs(t, s.RunPreparedValues(ctx, b, values), ErrClosed)
	})

	t.Run("prepared meta", func(t *testing.T) {
		ctx := t.Context()
		b, err := c.Meta().
			Prepare([]MetaOp{{Key: key, Body: []byte("default"), Set: &MetaSetOpts{}}}, make([]MetaResult, 1))
		noError(t, err)
		b = requirePtr(t, b)
		t.Cleanup(func() { _ = b.Close() })
		assertRunOwnsState(
			t,
			func(runCtx context.Context) error { return b.RunValues(runCtx, values) },
			b.Close,
		)
		noError(t, b.Close())
		isErrorIs(t, b.Run(ctx), ErrClosed)
		isErrorIs(t, b.RunValues(ctx, values), ErrClosed)
	})
}

func assertRunOwnsState(t *testing.T, run func(context.Context) error, closes ...func() error) {
	t.Helper()
	ctx := &gatedOpContext{
		Context: t.Context(),
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	select {
	case <-ctx.entered:
	case err := <-done:
		close(ctx.resume)
		t.Fatalf("run returned before acquiring ownership: %v", err)
	}
	defer func() {
		close(ctx.resume)
		isErrorIs(t, <-done, context.Canceled)
	}()
	for _, closeOwner := range closes {
		isErrorIs(t, closeOwner(), ErrInvalidArgument)
	}
	isErrorIs(t, run(t.Context()), ErrInvalidArgument)
}

func TestSessionRunRejectsPreparedAndForeignQueuesWithoutReleasing(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	other := testClient(t, srv.Addr())
	ctx := t.Context()
	key := []byte("prepared-ownership")
	s, err := c.Session(ctx, key)
	noError(t, err)
	s = requirePtr(t, s)
	defer func() { noError(t, s.Close()) }()

	var got GetResult
	p := c.Pipeline().
		Store(Item{Key: key, Value: []byte("batch")}, nil).
		Get(key, &got, GetOpts{}, nil)
	b, err := p.Prepare()
	noError(t, err)
	b = requirePtr(t, b)
	defer func() { noError(t, b.Close()) }()
	isErrorIs(t, s.Run(ctx, p), ErrInvalidArgument)
	isErrorIs(t, (*Session)(nil).Run(ctx, p), ErrClosed)
	noError(t, s.RunPrepared(ctx, b))
	equal(t, "batch", string(got.Value))

	foreign := other.Pipeline().Store(Item{Key: key, Value: []byte("foreign")}, nil)
	isErrorIs(t, s.Run(ctx, foreign), ErrInvalidArgument)
	noError(t, foreign.Run(ctx))
	equal(t, "foreign", string(mustGet(ctx, t, other, key).Value))
}

func TestPipelinePrepareFailureIsSticky(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })
	ctx := t.Context()
	key := []byte("valid")
	var invalid, valid PipelineResult
	p := c.Pipeline().Store(Item{Key: key, Value: []byte("old")}, &valid).
		Store(Item{Key: []byte("bad key")}, &invalid)
	_, err := p.Prepare()
	isErrorIs(t, err, ErrInvalidKey)
	equal(t, PipelineStateInvalid, invalid.State)
	equal(t, PipelineStateNotExecuted, valid.State)
	isErrorIs(t, p.Run(ctx), err)
	_, again := p.Prepare()
	isErrorIs(t, again, err)
	isErrorIs(t, (*Session)(nil).Run(ctx, p), err)

	p = c.Pipeline().Store(Item{Key: key, Value: []byte("old")}, nil)
	noError(t, c.SetServers(nil))
	_, err = p.Prepare()
	isErrorIs(t, err, ErrInvalidAddress)
	noError(t, c.SetServers([]Server{{Address: srv.Addr()}}))
	isErrorIs(t, p.Run(ctx), err)
	got, err := doGet(ctx, c, key)
	noError(t, err)
	isFalse(t, got.Found)
	noError(t, c.Pipeline().Store(Item{Key: key, Value: []byte("new")}, nil).Run(ctx))
}

type sessionPoolSelectorFunc func([]Server, []byte) (Server, error)

func (f sessionPoolSelectorFunc) PickServer(servers []Server, key []byte) (Server, error) {
	return f(servers, key)
}

func TestSessionPoolNamespaceKeyStaysOwnedThroughPick(t *testing.T) {
	one, two := startFakeMemcached(t), startFakeMemcached(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	c := testClient(t, one.Addr()+","+two.Addr(), func(cfg *Config) {
		cfg.Cluster.Namespace = "tenant:"
		cfg.Cluster.Selector = sessionPoolSelectorFunc(
			func(servers []Server, key []byte) (Server, error) {
				close(entered)
				<-resume
				if string(key) != "tenant:pinned" {
					return Server{}, fmt.Errorf("routing key was overwritten: %q", key)
				}
				return servers[1], nil
			},
		)
	})
	churned := make(chan struct{})
	go func() {
		defer close(churned)
		<-entered
		churnKey := []byte("mutate")
		for range 256 {
			_, box := c.nsKey(churnKey)
			putBuilderBox(box)
		}
		close(resume)
	}()
	pool, err := c.SessionPool(t.Context(), []byte("pinned"), 1)
	<-churned
	noError(t, err)
	pool = requirePtr(t, pool)
	defer func() { noError(t, pool.Close()) }()
	equal(t, mustServers(t, c, 2)[1], pool.Server())
}

func TestSessionAndNodeObserveEachTextOperationOnce(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Observer = obs })
	ctx := t.Context()
	key := []byte("observed")
	pool, err := c.SessionPool(ctx, key, 1)
	noError(t, err)
	pool = requirePtr(t, pool)
	defer func() { noError(t, pool.Close()) }()
	noError(t, pool.Do(ctx, func(ctx context.Context, s *Session) error {
		var counter uint64
		noError(t, s.Store(ctx, Item{Key: key, Value: []byte("6")}))
		noError(t, s.Get(ctx, key, &GetResult{}, GetOpts{}))
		noError(
			t,
			s.GetMulti(ctx, [][]byte{key, []byte("missing")}, make([]GetResult, 2), GetOpts{}),
		)
		noError(t, s.Incr(ctx, key, 1, &counter, ArithmeticOpts{}))
		noError(t, s.Decr(ctx, key, 1, &counter, ArithmeticOpts{}))
		noError(t, s.Touch(ctx, key, ExptimeNever, MutateOpts{}))
		return s.Delete(ctx, key, MutateOpts{})
	}))
	n := c.On(pool.Server())
	noError(t, n.Store(ctx, Item{Key: key, Value: []byte("node")}))
	noError(t, n.Get(ctx, key, &GetResult{}, GetOpts{}))
	noError(t, n.GetMulti(ctx, [][]byte{key, []byte("missing")}, make([]GetResult, 2), GetOpts{}))

	want := []string{OpSet, OpGet, OpGet, OpIncr, OpDecr, OpTouch, OpDelete, OpSet, OpGet, OpGet}
	events := obs.snapshot()
	hasLen(t, events, len(want))
	for i, event := range events {
		equal(t, want[i], event.Op)
		equal(t, pool.Server(), event.Server)
		noError(t, event.Err)
	}
	for _, i := range []int{1, 2, 8, 9} {
		equal(t, 1, events[i].Hits)
	}
	equal(t, 1, events[2].Misses)
	equal(t, 1, events[9].Misses)
	equal(t, int64(4), events[9].ResponseBytes)
}

func TestSessionAndQuietStorageClassifyCheckoutOutcomes(t *testing.T) {
	key := []byte("key")
	for _, quiet := range []bool{false, true} {
		t.Run(fmt.Sprintf("quiet=%t", quiet), func(t *testing.T) {
			run := func(ctx context.Context, c *Client) error {
				if quiet {
					return c.Store(ctx, Item{Key: key, NoReply: true})
				}
				s, err := c.Session(ctx, key)
				if s != nil {
					_ = s.Close()
				}
				return err
			}
			t.Run("pool wait canceled", func(t *testing.T) {
				srv := startFakeMemcached(t)
				c := testClient(t, srv.Addr(), func(cfg *Config) {
					cfg.Pool.MaxOpen = 1
					cfg.Failover.FailureLimit = 1
				})
				s, err := c.Session(t.Context(), key)
				noError(t, err)
				s = requirePtr(t, s)
				defer func() { noError(t, s.Close()) }()
				waiting := make(chan struct{})
				p := requirePtr(t, s.cn.getConnPool())
				p.mu.Lock()
				p.beforeWait = func(*connPool) { close(waiting) }
				p.mu.Unlock()

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- run(ctx, c) }()
				<-waiting
				cancel()
				isErrorIs(t, <-done, context.Canceled)
				hasLen(t, c.DeadServers(), 0)
			})
			t.Run("dial deadline", func(t *testing.T) {
				c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
					cfg.Failover.FailureLimit = 1
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
						return nil, context.DeadlineExceeded
					}
				})
				err := run(t.Context(), c)
				isErrorIs(t, err, ErrTransport)
				isErrorIs(t, err, context.DeadlineExceeded)
				hasLen(t, c.DeadServers(), 1)
			})
		})
	}
}

func TestSessionSocketDiscardDoesNotImplyNodeFailure(t *testing.T) {
	key := []byte("k")
	for _, tc := range []struct {
		name, reply string
		cancel      bool
		closeClient bool
		wantDead    int
	}{
		{name: "malformed reply", reply: "not a retrieval reply\r\n"},
		{name: "caller canceled", cancel: true},
		{name: "client closed", closeClient: true},
		{name: "peer closed", wantDead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, peer := net.Pipe()
			t.Cleanup(func() { _ = local.Close(); _ = peer.Close() })
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.Failover.FailureLimit = 1
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return local, nil }
			})

			s, err := c.Session(t.Context(), key)
			noError(t, err)
			s = requirePtr(t, s)
			defer func() { noError(t, s.Close()) }()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.Get(ctx, key, &GetResult{}, GetOpts{}) }()
			var request [16]byte
			n, err := peer.Read(request[:])
			noError(t, err)
			equal(t, "get k\r\n", string(request[:n]))
			switch {
			case tc.cancel:
				cancel()
			case tc.closeClient:
				noError(t, c.Close())
			case tc.reply != "":
				_, err := peer.Write([]byte(tc.reply))
				noError(t, err)
			default:
				noError(t, peer.Close())
			}
			err = <-done
			switch {
			case tc.cancel:
				isErrorIs(t, err, context.Canceled)
			case tc.closeClient:
				isErrorIs(t, err, ErrClosed)
			default:
				isError(t, err)
			}
			isTrue(t, s.closed.Load())
			hasLen(t, c.DeadServers(), tc.wantDead)
		})
	}
}

type quietWriteNotifier struct {
	net.Conn
	writing chan struct{}
	once    sync.Once
}

func (c *quietWriteNotifier) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

func TestQuietStorageWriteCountsPeerFailureButNotCallerCancel(t *testing.T) {
	value := []byte("v")
	key := []byte("k")
	for _, cancelCaller := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelCaller), func(t *testing.T) {
			local, peer := net.Pipe()
			t.Cleanup(func() { _ = local.Close(); _ = peer.Close() })
			wire := &quietWriteNotifier{Conn: local, writing: make(chan struct{})}
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.Failover.FailureLimit = 1
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return wire, nil }
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- c.Store(ctx, Item{Key: key, Value: value, NoReply: true}) }()
			<-wire.writing
			if cancelCaller {
				cancel()
				isErrorIs(t, <-done, context.Canceled)
				hasLen(t, c.DeadServers(), 0)
			} else {
				noError(t, peer.Close())
				isErrorIs(t, <-done, ErrTransport)
				hasLen(t, c.DeadServers(), 1)
			}
		})
	}
}

func TestQuietRoutedAndPinnedOperationsObserveOnce(t *testing.T) {
	addr, _ := startCmdServer(t, func([]string) string { return "SERVER_ERROR test fault\r\n" })
	obs := &recordingObserver{}
	c := testClient(t, addr, func(cfg *Config) {
		cfg.Observer = obs
		cfg.Failover.FailureLimit = 1
	})
	server := mustServers(t, c, 1)[0]
	n := c.On(server)
	ctx, key := t.Context(), []byte("k")
	item := Item{Key: key, Value: []byte("v"), NoReply: true}
	mut := MutateOpts{NoReply: true}
	isErrorIs(t, c.Store(ctx, item), ErrServerError)
	isErrorIs(t, n.Store(ctx, item), ErrServerError)
	isErrorIs(t, c.Delete(ctx, key, mut), ErrServerError)
	isErrorIs(t, n.Delete(ctx, key, mut), ErrServerError)
	isErrorIs(t, c.Touch(ctx, key, ExptimeNever, mut), ErrServerError)
	isErrorIs(t, n.Touch(ctx, key, ExptimeNever, mut), ErrServerError)
	hasLen(t, c.DeadServers(), 0)
	events := obs.snapshot()
	want := []string{OpSet, OpSet, OpDelete, OpDelete, OpTouch, OpTouch}
	hasLen(t, events, len(want))
	for i, event := range events {
		equal(t, want[i], event.Op)
		equal(t, server, event.Server)
		isErrorIs(t, event.Err, ErrServerError)
	}
}
