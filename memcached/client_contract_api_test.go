package memcached

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestJoinMetaResultsSkipsDuplicateTransport(t *testing.T) {
	pipe := errors.New("pipe fault")
	dst := []MetaResult{
		metaResultWithErr(nil, MetaStatusHD, pipe),
		{Status: MetaStatusNF},
	}
	err := joinMetaResults(pipe, dst, false /* ignoreNotFound */)
	isTrue(t, errors.Is(err, pipe))
	isTrue(t, errors.Is(err, ErrNotFound))
	// Strict: pipe once + protocol miss once (not pipe twice via slot TransportErr).
	joined, ok := err.(interface{ Unwrap() []error })
	isTrue(t, ok)
	equal(t, 2, len(joined.Unwrap()))

	errIgnore := joinMetaResults(pipe, dst, true /* ignoreNotFound */)
	isTrue(t, errors.Is(errIgnore, pipe))
	isFalse(t, errors.Is(errIgnore, ErrNotFound))
	joinedIgnore, ok := errIgnore.(interface{ Unwrap() []error })
	isTrue(t, ok)
	equal(t, 1, len(joinedIgnore.Unwrap()))
}

func TestOutcomeChannels(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()

	var got GetResult
	noError(t, client.Get(ctx, []byte("missing"), &got, GetOpts{}))
	isFalse(t, got.Found)

	isErrorIs(t, client.Delete(ctx, []byte("missing"), MutateOpts{}), ErrNotFound)

	var meta MetaResult
	noError(t, client.Meta().Get(ctx, []byte("missing"), &meta, MetaGetValue()))
	equal(t, MetaStatusEN, meta.Status)
	equal(t, error(nil), meta.TransportErr())
}

func TestMetaBatchRejectsSharedValueBuffer(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	buf := make([]byte, 0, 8)
	dst := []MetaResult{{Item: MetaItem{Value: buf}}, {Item: MetaItem{Value: buf}}}
	err := client.Meta().Batch(context.Background(), []MetaOp{
		{Key: []byte("a"), Get: &MetaGet{}},
		{Key: []byte("b"), Get: &MetaGet{}},
	}, dst)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaResultTransportErr(t *testing.T) {
	te := errors.New("slot transport")
	r := MetaResult{Status: MetaStatusNF, err: te}
	equal(t, te, r.TransportErr())
	equal(t, te, r.Err())
	r2 := MetaResult{Status: MetaStatusNF}
	equal(t, error(nil), r2.TransportErr())
	isTrue(t, errors.Is(r2.Err(), ErrNotFound))
}

func TestMetaStatusZeroErrNotSuccess(t *testing.T) {
	// Cleared/unset slots must not look like hits via Err().
	isErrorIs(t, MetaStatus(0).Err(), ErrMalformedResponse)
	cleared := MetaResult{}
	equal(t, MetaStatus(0), cleared.Status)
	isErrorIs(t, cleared.Err(), ErrMalformedResponse)
	equal(t, error(nil), cleared.TransportErr())
	// Success and unknown remain nil on Status.Err.
	equal(t, error(nil), MetaStatusHD.Err())
	equal(t, error(nil), MetaStatusUnknown.Err())
}

func TestJoinMetaResultsSkipsClearedStatus(t *testing.T) {
	pipe := errors.New("pipe fault")
	dst := []MetaResult{
		{}, // Status 0 after wave clear
		{Status: MetaStatusNF},
	}
	err := joinMetaResults(pipe, dst, false /* ignoreNotFound */)
	isTrue(t, errors.Is(err, pipe))
	isTrue(t, errors.Is(err, ErrNotFound))
	isFalse(t, errors.Is(err, ErrMalformedResponse))
}

func TestSharedStreamsValidation(t *testing.T) {
	cfg := Config{Servers: []Server{{Address: "127.0.0.1:1"}}}
	cfg.Pool.SharedStreams = -1
	_, err := New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)

	cfg.Pool.SharedStreams = 0
	cfg.Pool.MaxInFlightWrites = -1
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaDeferredStoreAndExtraCopy(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()

	d := c.Meta().Deferred(ctx)
	wait, err := d.Store(Item{Key: []byte("ds"), Value: []byte("sv")})
	noError(t, err)
	noError(t, d.Commit())
	res, err := wait()
	noError(t, err)
	equal(t, MetaStatusHD, res.Status)

	extra := []string{"Y1"}
	key := []byte("ex-key")
	d2 := c.Meta().Deferred(ctx)
	wait2 := d2.Set(key, []byte("v"), MetaSet{Extra: extra})
	// Mutate caller buffers after enqueue; Deferred must have copied them.
	d2.mu.Lock()
	equal(t, "ex-key", string(d2.ops[0].Key))
	equal(t, []string{"Y1"}, d2.ops[0].Set.Extra)
	d2.mu.Unlock()
	extra[0] = "mutated"
	key[0] = 'Z'
	d2.mu.Lock()
	equal(t, "ex-key", string(d2.ops[0].Key))
	equal(t, []string{"Y1"}, d2.ops[0].Set.Extra)
	d2.mu.Unlock()
	noError(t, d2.Commit())
	res2, err := wait2()
	noError(t, err)
	equal(t, MetaStatusHD, res2.Status)
}

func TestNodeMetaBatchObservesOpMetaBatch(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Observer = obs })
	ctx := context.Background()
	meta := c.On(Server{Address: srv.Addr()}).Meta()
	dst := make([]MetaResult, 1)
	noError(t, meta.Batch(ctx, []MetaOp{{Key: []byte("k"), Set: &MetaSet{Quiet: true}}}, dst))
	events := obs.snapshot()
	found := false
	for _, e := range events {
		if e.Op == OpMetaBatch {
			found = true
			break
		}
	}
	isTrue(t, found)
}

func TestMetaGetObservesOpMetaGet(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Observer = obs })
	ctx := context.Background()
	var dst MetaResult
	noError(t, c.Meta().Get(ctx, []byte("k"), &dst, MetaGet{Return: MetaGetReturn{Value: true}}))
	found := false
	for _, e := range obs.snapshot() {
		if e.Op == OpMetaGet {
			found = true
			break
		}
	}
	isTrue(t, found)
}

func TestSessionPoolCloseAfterClientClose(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.MaxOpen = 4
	})
	pool, err := client.SessionPool(context.Background(), []byte("worker"), 2)
	noError(t, err)
	noError(t, client.Close())
	noError(t, pool.Close())
	err = pool.Do(context.Background(), func(*Session) error { return nil })
	isErrorIs(t, err, ErrClosed)
}

func TestClientCloseDoesNotAbortInFlightTimeoutNone(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	release := make(chan struct{})
	var once sync.Once
	go func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		br := bufio.NewReader(cn)
		// Read one request line + body delimiter.
		line, err := br.ReadBytes('\n')
		if err != nil {
			return
		}
		_ = line
		if _, err := io.ReadFull(br, make([]byte, 5+2)); err != nil { // "hello\r\n"
			return
		}
		<-release
		_, _ = cn.Write([]byte("STORED\r\n"))
	}()

	cfg := Config{
		Servers: []Server{{Address: ln.Addr().String()}},
		Transport: Transport{
			DialTimeout:  TimeoutNone,
			ReadTimeout:  TimeoutNone,
			WriteTimeout: TimeoutNone,
		},
		Pool: Pool{MaxOpen: 1},
	}
	client, err := New(cfg)
	noError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- client.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("hello")})
	}()

	// Give the Store a moment to dial and send.
	time.Sleep(50 * time.Millisecond)
	noError(t, client.Close())
	once.Do(func() { close(release) })

	select {
	case err := <-done:
		noError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Store did not complete after Client.Close")
	}
}

func TestSessionCloseDoesNotAbortInFlightTimeoutNone(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	release := make(chan struct{})
	go func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		br := bufio.NewReader(cn)
		line, err := br.ReadBytes('\n')
		if err != nil {
			return
		}
		_ = line
		if _, err := io.ReadFull(br, make([]byte, 5+2)); err != nil {
			return
		}
		<-release
		_, _ = cn.Write([]byte("STORED\r\n"))
	}()

	cfg := Config{
		Servers: []Server{{Address: ln.Addr().String()}},
		Transport: Transport{
			DialTimeout:  TimeoutNone,
			ReadTimeout:  TimeoutNone,
			WriteTimeout: TimeoutNone,
		},
		Pool: Pool{MaxOpen: 1},
	}
	client, err := New(cfg)
	noError(t, err)

	session, err := client.Session(context.Background(), []byte("k"))
	noError(t, err)
	t.Cleanup(func() { _ = session.Close() })

	done := make(chan error, 1)
	go func() {
		done <- session.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("hello")})
	}()

	time.Sleep(50 * time.Millisecond)
	noError(t, client.Close())
	close(release)

	select {
	case err := <-done:
		noError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Session.Store did not complete after Client.Close")
	}
}
