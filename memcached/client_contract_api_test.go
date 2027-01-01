package memcached

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"reflect"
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
	const sharedCapacity = 8
	buf := make([]byte, 0, sharedCapacity)
	dst := []MetaResult{{Item: MetaItem{Value: buf}}, {Item: MetaItem{Value: buf}}}
	err := client.Meta().Batch(context.Background(), []MetaOp{
		{Key: []byte("a"), Get: &MetaGetOpts{}},
		{Key: []byte("b"), Get: &MetaGetOpts{}},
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
	var cleared MetaResult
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
	item := Item{Key: []byte("ds"), Value: []byte("sv")}
	wait := d.Store(item)
	item.Key[0], item.Value[0] = 'X', 'X'
	invalid := d.Store(Item{Mode: StoreMode(99)})
	_, err := invalid()
	isErrorIs(t, err, ErrInvalidArgument)
	isFalse(t, d.committed)
	hasLen(t, d.ops, 1)
	noError(t, d.Commit())
	res, err := wait()
	noError(t, err)
	equal(t, MetaStatusHD, res.Status)

	equal(t, "sv", string(mustGet(ctx, t, c, []byte("ds")).Value))

	extra := []string{"Y1"}
	key := []byte("ex-key")
	d2 := c.Meta().Deferred(ctx)
	wait2 := d2.Set(key, []byte("v"), MetaSetOpts{Extra: extra})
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
	noError(t, meta.Batch(ctx, []MetaOp{{Key: []byte("k"), Set: &MetaSetOpts{Quiet: true}}}, dst))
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
	noError(
		t,
		c.Meta().Get(ctx, []byte("k"), &dst, MetaGetOpts{Return: MetaGetReturn{Value: true}}),
	)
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
	if err != nil {
		t.Fatal(err)
	}
	noError(t, client.Close())
	noError(t, pool.Close())
	err = pool.Do(context.Background(), func(context.Context, *Session) error { return nil })
	isErrorIs(t, err, ErrClosed)
}

func TestClientCloseAbortsInFlightTimeoutNone(t *testing.T) {
	ln, err := net.Listen(_clientTestTCPNetwork, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	requestRead := make(chan struct{})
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
		close(requestRead)
		_, _ = br.ReadByte()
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

	awaitLifecycle(t, requestRead)
	noError(t, client.Close())

	select {
	case err := <-done:
		isErrorIs(t, err, ErrClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Store did not complete after Client.Close")
	}
}

func TestClientCloseAbortsInFlightSessionTimeoutNone(t *testing.T) {
	ln, err := net.Listen(_clientTestTCPNetwork, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	requestRead := make(chan struct{})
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
		close(requestRead)
		_, _ = br.ReadByte()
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
	if err != nil {
		t.Fatal(err)
	}

	session, err := client.Session(context.Background(), []byte("k"))
	noError(t, err)
	t.Cleanup(func() { _ = session.Close() })

	done := make(chan error, 1)
	go func() {
		done <- session.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("hello")})
	}()

	awaitLifecycle(t, requestRead)
	noError(t, client.Close())

	select {
	case err := <-done:
		isErrorIs(t, err, ErrClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Session.Store did not complete after Client.Close")
	}
}

func TestSharedStreamsChargeFaultMatchesClassicBatch(t *testing.T) {
	addr, _ := startCmdServer(t, func(fields []string) string {
		switch fields[0] {
		case "md":
			return "CLIENT_ERROR bad meta\r\n"
		case "mn":
			return "MN\r\n"
		default:
			return "ERROR\r\n"
		}
	})
	client := testClient(t, addr, func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	got, err := doMetaPipeline(context.Background(), client, []MetaOp{
		{Key: []byte("k"), Delete: &MetaDeleteOpts{}},
	})
	isErrorIs(t, err, ErrClientError)
	hasLen(t, got, 1)
	equal(t, MetaStatusUnknown, got[0].Status)
	isErrorIs(t, got[0].TransportErr(), ErrClientError)
	isErrorIs(t, got[0].Err(), ErrClientError)
}

func TestTransportTimeoutValidation(t *testing.T) {
	base := Config{Servers: []Server{{Address: "127.0.0.1:1"}}}

	cfg := base
	cfg.Transport.DialTimeout = -2 * time.Millisecond
	_, err := New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)

	cfg = base
	cfg.Transport.ReadTimeout = -5
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)

	cfg = base
	cfg.Transport.WriteTimeout = TimeoutNone
	c, err := New(cfg)
	noError(t, err)
	_ = c.Close()

	cfg = base
	cfg.Transport.KeepAlive = TimeoutNone
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)

	cfg = base
	cfg.Transport.MaxAttempts = -1
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)

	cfg = base
	cfg.MaxValueBytes = -1
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestPinnedHandleServer(t *testing.T) {
	srv := startFakeMemcached(t)
	want := Server{Address: srv.Addr()}
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	equal(t, want.Address, client.On(want).Server().Address)
	a, err := client.Admin()
	noError(t, err)
	equal(t, want.Address, a.On(want).Server().Address)
}

func TestPipelineJoinCarriesProtocolOnResultAndRun(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("k"), []byte("old"))
	var (
		stored  PipelineResult
		fetched PipelineResult
		got     GetResult
	)
	err := client.Pipeline().
		Store(Item{Mode: StoreModeAdd, Key: []byte("k"), Value: []byte("new")}, &stored).
		Get([]byte("k"), &got, GetOpts{}, &fetched).
		Run(ctx)
	// Text Pipeline: protocol on PipelineResult.Err when Done AND joined into Run
	// (same channel as single-ops — not Meta dual-channel).
	isErrorIs(t, err, ErrNotStored)
	equal(t, PipelineStateDone, stored.State)
	isErrorIs(t, stored.Err, ErrNotStored)
	equal(t, PipelineStateDone, fetched.State)
	noError(t, fetched.Err)
	isTrue(t, got.Found)
	equal(t, []byte("old"), got.Value)
}

func TestMetaBatchWaveEndStatesInContract(t *testing.T) {
	// Malformed (duplicate opaque) → wipe then MetaStatusUnknown (not lasting Status 0).
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		cn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		r := bufio.NewReader(cn)
		w := bufio.NewWriter(cn)
		_, _ = r.ReadBytes('\n')
		_, _ = r.ReadBytes('\n')
		_, _ = r.ReadBytes('\n')
		_, _ = w.WriteString("HD O0\r\nHD O0\r\nMN\r\n")
		_ = w.Flush()
	}()
	client := testClient(t, ln.Addr().String())
	dst := make([]MetaResult, 2)
	err := client.Meta().Batch(context.Background(), []MetaOp{
		{Key: []byte("a"), Get: &MetaGetOpts{Opaque: []byte("0")}},
		{Key: []byte("b"), Get: &MetaGetOpts{Opaque: []byte("1")}},
	}, dst)
	isErrorIs(t, err, ErrMalformedResponse)
	equal(t, MetaStatusUnknown, dst[0].Status)
	equal(t, MetaStatusUnknown, dst[1].Status)

	// Transport before the MN barrier invalidates the entire wave.
	ln2 := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	t.Cleanup(func() { _ = ln2.Close() })
	go func() {
		cn, acceptErr := ln2.Accept()
		if acceptErr != nil {
			return
		}
		r := bufio.NewReader(cn)
		_, _ = r.ReadBytes('\n')
		_, _ = r.ReadBytes('\n')
		_, _ = r.ReadBytes('\n')
		_, _ = cn.Write([]byte("HD O0\r\n"))
		_ = cn.Close()
	}()
	client2 := testClient(t, ln2.Addr().String())
	dst2 := make([]MetaResult, 2)
	err = client2.Meta().Batch(context.Background(), []MetaOp{
		{Key: []byte("a"), Delete: &MetaDeleteOpts{Opaque: []byte("0")}},
		{Key: []byte("b"), Delete: &MetaDeleteOpts{Opaque: []byte("1")}},
	}, dst2)
	isErrorIs(t, err, ErrTransport)
	for i := range dst2 {
		equal(t, MetaStatusUnknown, dst2[i].Status)
		isErrorIs(t, dst2[i].Err(), ErrTransport)
	}
}

func TestNilClientCloseIsNoop(t *testing.T) {
	var c *Client
	noError(t, c.Close())
}

func TestNilMetaDeferredEnqueueReturnsClosed(t *testing.T) {
	var d *MetaDeferred
	wait := d.Get([]byte("k"), MetaGetOpts{})
	_, err := wait()
	isErrorIs(t, err, ErrClosed)
	waitStore := d.Store(Item{Key: []byte("k"), Value: []byte("v")})
	_, err = waitStore()
	isErrorIs(t, err, ErrClosed)
	_, err = d.Noop(MetaNoopOpts{})()
	isErrorIs(t, err, ErrClosed)
}

func TestSessionCloseWhileRunningReturnsInvalidArgument(t *testing.T) {
	ln, err := net.Listen(_clientTestTCPNetwork, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	release := make(chan struct{})
	go func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		br := bufio.NewReader(cn)
		if _, err := br.ReadBytes('\n'); err != nil {
			return
		}
		if _, err := io.ReadFull(br, make([]byte, 5+2)); err != nil {
			return
		}
		<-release
		_, _ = cn.Write([]byte("STORED\r\n"))
	}()

	client, err := New(Config{
		Servers: []Server{{Address: ln.Addr().String()}},
		Transport: Transport{
			DialTimeout: TimeoutNone, ReadTimeout: TimeoutNone, WriteTimeout: TimeoutNone,
		},
		Pool: Pool{MaxOpen: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	session, err := client.Session(context.Background(), []byte("k"))
	noError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- session.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("hello")})
	}()
	time.Sleep(50 * time.Millisecond)
	isErrorIs(t, session.Close(), ErrInvalidArgument)
	close(release)
	select {
	case err := <-done:
		noError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Session.Store did not complete after Session.Close")
	}
	noError(t, session.Close())
}

func TestSharedStreamsCloseAbortsInFlight(t *testing.T) {
	ln, err := net.Listen(_clientTestTCPNetwork, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	sawReq := make(chan struct{})
	go func() {
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(cn net.Conn) {
				defer func() { _ = cn.Close() }()
				br := bufio.NewReader(cn)
				if _, err := br.ReadBytes('\n'); err != nil {
					return
				}
				select {
				case <-sawReq:
				default:
					close(sawReq)
				}
				// Block until peer closes (Client.Close aborts SharedStreams).
				buf := make([]byte, 1)
				_, _ = br.Read(buf)
			}(cn)
		}
	}()

	client, err := New(Config{
		Servers: []Server{{Address: ln.Addr().String()}},
		Transport: Transport{
			DialTimeout: TimeoutNone, ReadTimeout: TimeoutNone, WriteTimeout: TimeoutNone,
		},
		Pool: Pool{MaxOpen: 2, SharedStreams: 1},
	})
	noError(t, err)

	done := make(chan error, 1)
	go func() {
		var dst MetaResult
		done <- client.Meta().Get(context.Background(), []byte("k"), &dst, MetaGetValue())
	}()
	select {
	case <-sawReq:
	case <-time.After(2 * time.Second):
		t.Fatal("SharedStreams Meta.Get did not send a request")
	}
	noError(t, client.Close())
	select {
	case err := <-done:
		isErrorIs(t, err, ErrClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("SharedStreams Meta.Get did not abort with ErrClosed")
	}
}

func TestAPIMethodParity(t *testing.T) {
	client, node, session := &Client{}, &NodeClient{}, &Session{}
	for _, name := range []string{"Get", "GetMulti", "Store", "Delete", "Touch", "Incr", "Decr"} {
		checkMethod(t, client, node, name)
		checkMethod(t, client, session, name)
	}
	checkMethod(t, client, session, "Close")
	checkMethod(t, client, node, "Stats")
	checkMethod(t, client, node, "Version")
	checkMethod(t, node, session, "Server")
	for _, pair := range []struct{ from, to any }{
		{&MetaClient{}, &NodeMetaClient{}},
		{&NodeMetaClient{}, &MetaClient{}},
		{&PreparedBatch{}, &PreparedMetaBatch{}},
		{&PreparedMetaBatch{}, &PreparedBatch{}},
		{&AdminBroadcast{}, &AdminNode{}},
	} {
		typ := reflect.TypeOf(pair.from)
		for method := range typ.Methods() {
			checkMethod(t, pair.from, pair.to, method.Name)
		}
	}
}

func TestMetaOptionTypes(t *testing.T) {
	client := reflect.TypeFor[*MetaClient]()
	deferred := reflect.TypeFor[*MetaDeferred]()
	op := reflect.TypeFor[MetaOp]()
	for _, name := range []string{"Get", "Set", "Delete", "Arithmetic", "Noop", "Debug"} {
		method, ok := client.MethodByName(name)
		if !ok {
			t.Errorf("missing MetaClient.%s", name)
			continue
		}
		opts := method.Type.In(method.Type.NumIn() - 1)
		if want := "Meta" + name + "Opts"; opts.Name() != want {
			t.Errorf("MetaClient.%s: last argument is %v, want %s", name, opts, want)
		}
		if name == "Debug" {
			continue // Debug is not a batch operation.
		}
		if field, ok := op.FieldByName(name); !ok || field.Type != reflect.PointerTo(opts) {
			t.Errorf("MetaOp.%s: want field of type *%v", name, opts)
		}
		if m, ok := deferred.MethodByName(name); !ok || m.Type.In(m.Type.NumIn()-1) != opts {
			t.Errorf("MetaDeferred.%s: want final argument of type %v", name, opts)
		}
	}
}

func checkMethod(t *testing.T, from, to any, name string) {
	t.Helper()
	// Bound method types exclude receivers but retain variadic signatures.
	a := reflect.ValueOf(from).MethodByName(name)
	b := reflect.ValueOf(to).MethodByName(name)
	if !a.IsValid() || !b.IsValid() {
		t.Errorf("expected %s on both %T and %T", name, from, to)
		return
	}
	if a.Type() != b.Type() {
		t.Errorf("%T.%s: %v differs from %T.%s: %v", from, name, a.Type(), to, name, b.Type())
	}
}
