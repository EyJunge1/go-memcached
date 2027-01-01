package memcached

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMetaGetValueStructMaps(t *testing.T) {
	f := MetaGetOpts{Return: MetaGetReturn{Value: true}}
	w := f.toFlags()
	if !w.v {
		t.Fatal("Value return did not set v")
	}
}

func TestClientConfigIDWithoutDiscovery(t *testing.T) {
	equal(t, int64(0), (*Client)(nil).ConfigID())
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	equal(t, int64(0), c.ConfigID())
}

func TestOpEventRetries(t *testing.T) {
	equal(t, 0, (OpEvent{}).Retries())
	equal(t, 0, (OpEvent{Attempts: []Attempt{{}}}).Retries())
	equal(t, 2, (OpEvent{Attempts: []Attempt{{}, {}, {}}}).Retries())
}

func TestObserveDispatchEmitsAttempts(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Observer = obs
	})
	req, resp := buildVersionCommand()
	defer releaseReqAndResp(req, resp)
	boom := errors.New("retry")
	c.observeDispatch(context.Background(), time.Now(), c.addrs[0], req, nil, []Attempt{
		{},
		{Err: boom},
	})
	ev := obs.snapshot()
	if len(ev) == 0 {
		t.Fatal("expected observer event")
	}
	greater(t, ev[len(ev)-1].Retries(), 0)
}

func TestParseShutdownReply(t *testing.T) {
	isErrorIs(t, parseShutdownReply(nil), io.EOF)
	isErrorIs(t, parseShutdownReply(&response{}), io.EOF)
	resp := &response{rawLines: [][]byte{[]byte("OK\r\n")}}
	noError(t, parseShutdownReply(resp))
	resp.rawLines = [][]byte{[]byte("SERVER_ERROR no\r\n")}
	isErrorIs(t, parseShutdownReply(resp), ErrServerError)
}

func TestMetaDeferredDelete(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	noError(t, c.Meta().Set(ctx, []byte("dmd"), []byte("1"), &MetaResult{}, MetaSetOpts{}))
	d := c.Meta().Deferred(ctx)
	wait := d.Delete([]byte("dmd"), MetaDeleteOpts{})
	noError(t, d.Commit())
	res, err := wait()
	noError(t, err)
	equal(t, MetaStatusHD, res.Status)
}

func TestPipelineFailBatchWriteDirect(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	var first, second PipelineResult
	p := c.Pipeline().
		Store(Item{Key: []byte("a"), Value: []byte("1")}, &first).
		Store(Item{Key: []byte("b"), Value: []byte("2")}, &second)
	req1 := &request{raw: []byte("set a 0 0 1\r\n"), body: []byte("1"), tail: []byte("\r\n")}
	req2 := &request{raw: []byte("set b 0 0 1\r\n"), body: []byte("2"), tail: []byte("\r\n")}
	frames := []pipelineFrame{
		{req: req1, end: 1},
		{req: req2, end: 2},
	}
	err := p.pipelineFailBatchWrite(
		context.Background(),
		c.addrs[0],
		p.ops,
		frames,
		10,
		errors.New("boom"),
	)
	isErrorIs(t, err, ErrTransport)
	equal(t, PipelineStateUnknown, first.State)
	equal(t, PipelineStateNotExecuted, second.State)
}

func TestSharedStreamHelperCoverage(t *testing.T) {
	const queueCapacity = 4
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	s := &sharedStream{
		c:        c,
		queue:    make([]*streamJob, 0, queueCapacity),
		hasSpace: make(chan struct{}, 1),
		hasWork:  make(chan struct{}, 1),
		readWake: make(chan struct{}, 1),
		metaIdle: make(chan struct{}, 1),
		stop:     make(chan struct{}),
	}
	j1 := &streamJob{done: make(chan error, 1)}
	j2 := &streamJob{done: make(chan error, 1)}
	j3 := &streamJob{done: make(chan error, 1)}
	s.queue = []*streamJob{j1, j2}
	isTrue(t, s.tryRemoveJob(j2))
	isFalse(t, s.tryRemoveJob(j2))
	isFalse(t, (*sharedStream)(nil).tryRemoveJob(nil))

	restErr := errors.New("rest")
	s.failRest([]*streamJob{j1, j3}, 1, restErr)
	if got := <-j3.done; !errors.Is(got, restErr) && got != restErr {
		t.Fatalf("failRest err=%v", got)
	}
}

func TestCountGetOutcomes(t *testing.T) {
	dst := []GetResult{
		{Found: true, Value: []byte("ab")},
		{Found: false},
		{Found: true, Value: []byte("c")},
	}
	hits, misses, respBytes := countGetOutcomes(dst)
	equal(t, 2, hits)
	equal(t, 1, misses)
	equal(t, int64(3), respBytes)
}

func TestWireProtocolReaderAndOpaqueCanonical(t *testing.T) {
	mc := &mockConn{}
	w := wireProtocolReader{c: mc}
	line, err := w.readLine('\n')
	noError(t, err)
	_ = line
	got, err := w.readExact(3)
	noError(t, err)
	hasLen(t, got, 3)
	const opaque, emptyOpaque = 7, 0
	isTrue(t, opaqueStringIsCanonical("7", opaque))
	isFalse(t, opaqueStringIsCanonical("07", opaque))
	isFalse(t, opaqueStringIsCanonical("", emptyOpaque))
	nopStop()
}

func TestSessionEmptyPipelineRun(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	session, err := c.Session(context.Background(), []byte("k"))
	noError(t, err)
	t.Cleanup(func() { noError(t, session.Close()) })
	noError(t, session.Run(context.Background(), c.Pipeline()))
}

func TestPreparedBatchEmptyAndClose(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	batch, err := c.Pipeline().Prepare()
	if err != nil {
		t.Fatal(err)
	}
	noError(t, batch.Run(context.Background()))
	noError(t, batch.Close())
	isErrorIs(t, batch.Run(context.Background()), ErrClosed)
}

func TestPipelineOpsCoverage(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()

	const delta = 1
	var missingCount *uint64
	var missingGet *GetResult
	// NoReply / validation error paths on the builder.
	p := c.Pipeline().
		Store(Item{Key: []byte("k"), Value: []byte("v"), NoReply: true}, nil).
		Delete([]byte("k"), MutateOpts{NoReply: true}, nil).
		Touch([]byte("k"), ExptimeFromDuration(time.Second), MutateOpts{NoReply: true}, nil).
		Incr([]byte("n"), delta, missingCount, ArithmeticOpts{}, nil).
		Get([]byte("k"), missingGet, GetOpts{}, nil)
	err := p.Run(ctx)
	isErrorIs(t, err, ErrInvalidArgument)

	noError(t, c.Store(ctx, Item{Key: []byte("base"), Value: []byte("v")}))
	noError(t, c.Store(ctx, Item{Key: []byte("num"), Value: []byte("10")}))
	var (
		appendRes, prependRes, delRes, touchRes, incrRes, getRes PipelineResult
		got                                                      GetResult
		n                                                        uint64
	)
	noError(t, c.Pipeline().
		Store(Item{Mode: StoreModeAppend, Key: []byte("base"), Value: []byte("x")}, &appendRes).
		Store(Item{Mode: StoreModePrepend, Key: []byte("base"), Value: []byte("p")}, &prependRes).
		Incr([]byte("num"), 2, &n, ArithmeticOpts{}, &incrRes).
		Touch([]byte("base"), ExptimeFromDuration(time.Minute), MutateOpts{}, &touchRes).
		Get([]byte("base"), &got, GetOpts{ReturnCAS: true}, &getRes).
		Delete([]byte("base"), MutateOpts{}, &delRes).
		Run(ctx))
	equal(t, PipelineStateDone, appendRes.State)
	equal(t, PipelineStateDone, prependRes.State)
	equal(t, PipelineStateDone, incrRes.State)
	equal(t, uint64(12), n)
	isTrue(t, got.Found)
}

func TestStoreModeToMetaAndMetaResultFrom(t *testing.T) {
	mode, err := storeModeToMeta(StoreModeSet)
	noError(t, err)
	equal(t, MetaSetModeSet, mode)
	mode, err = storeModeToMeta(StoreModeAdd)
	noError(t, err)
	equal(t, MetaSetModeAdd, mode)
	mode, err = storeModeToMeta(StoreModeReplace)
	noError(t, err)
	equal(t, MetaSetModeReplace, mode)
	mode, err = storeModeToMeta(StoreModeAppend)
	noError(t, err)
	equal(t, MetaSetModeAppend, mode)
	mode, err = storeModeToMeta(StoreModePrepend)
	noError(t, err)
	equal(t, MetaSetModePrepend, mode)
	mode, err = storeModeToMeta(StoreModeCAS)
	noError(t, err)
	equal(t, MetaSetModeSet, mode)
	_, err = storeModeToMeta(StoreMode(99))
	isErrorIs(t, err, ErrInvalidArgument)

	item := &MetaItem{Value: []byte("x")}
	res := metaResultFrom(item, MetaStatusVA)
	equal(t, MetaStatusVA, res.Status)
	equal(t, []byte("x"), res.Item.Value)
}

func TestConnReadHelpers(t *testing.T) {
	payload := []byte("LINE\r\nBODY\r\nhi\r\n")
	cn := &conn{rr: bufio.NewReader(bytes.NewReader(payload))}
	line, err := cn.readLine('\n')
	noError(t, err)
	equal(t, []byte("LINE\r\n"), line)
	slice, err := cn.readSlice('\n')
	noError(t, err)
	equal(t, []byte("BODY\r\n"), slice)
	empty, err := cn.readExact(0)
	noError(t, err)
	if empty != nil {
		t.Fatalf("empty=%q", empty)
	}
	_, err = cn.readExact(-1)
	isErrorIs(t, err, ErrMalformedResponse)
	dst := make([]byte, 2)
	noError(t, cn.readFramedValueInto(dst))
	equal(t, []byte("hi"), dst)

	closed := &conn{}
	closed.closed.Store(true)
	_, err = closed.readLine('\n')
	isTrue(t, err != nil)
	_, err = closed.readExact(1)
	isTrue(t, err != nil)
	isTrue(t, closed.readFramedValueInto(make([]byte, 1)) != nil)

	udp := &conn{}
	_, err = udp.readLine('\n')
	isErrorIs(t, err, ErrNotSupported)
}

func TestPreparedBatchCoalescedGetRunGroup(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	noError(t, c.Store(ctx, Item{Key: []byte("g1"), Value: []byte("1")}))
	noError(t, c.Store(ctx, Item{Key: []byte("g2"), Value: []byte("2")}))
	dst := make([]GetResult, 2)
	batch, err := c.Pipeline().
		GetMulti([][]byte{[]byte("g1"), []byte("g2")}, dst, GetOpts{}, nil).
		Prepare()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })
	noError(t, batch.Run(ctx))
	isTrue(t, dst[0].Found)
	isTrue(t, dst[1].Found)
	equal(t, []byte("1"), dst[0].Value)
	equal(t, []byte("2"), dst[1].Value)

	c2 := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	dst2 := make([]GetResult, 2)
	batch2, err := c2.Pipeline().
		GetMulti([][]byte{[]byte("g1"), []byte("g2")}, dst2, GetOpts{}, nil).
		Prepare()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch2.Close()) })
	noError(t, batch2.Run(ctx))
	isTrue(t, dst2[0].Found)
	equal(t, []byte("1"), dst2[0].Value)
}

func TestReadLimitedLineContinue(t *testing.T) {
	const delimiter = '\n'
	// Force bufio.ErrBufferFull by using a tiny buffer reader.
	long := append(bytes.Repeat([]byte("a"), 100), '\n')
	r := bufio.NewReaderSize(bytes.NewReader(long), 16)
	line, err := readLimitedLine(r, delimiter, 1000)
	noError(t, err)
	equal(t, long, line)

	r2 := bufio.NewReaderSize(bytes.NewReader(bytes.Repeat([]byte("b"), 80)), 8)
	_, err = readLimitedLine(r2, delimiter, 32)
	isErrorIs(t, err, ErrMalformedResponse)

	first := []byte("partial")
	r3 := bufio.NewReader(bytes.NewReader([]byte("tail\n")))
	got, err := readLimitedLineContinue(r3, delimiter, 100, first)
	noError(t, err)
	equal(t, []byte("partialtail\n"), got)
}

func TestSharedStreamRunBatchWaveAndFailures(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Pool.SharedStreams = 1 })
	s := requirePtr(t, c.pickStream(c.addrs[0]))
	t.Cleanup(s.stopStream)
	wave := &streamJob{
		ctx:  context.Background(),
		node: c.addrs[0],
		done: make(chan error, 1),
		run:  func(context.Context, wireConn) error { return nil },
	}
	s.runBatch([]*streamJob{wave})
	noError(t, <-wave.done)

	mixed := []*streamJob{
		{
			ctx:  context.Background(),
			node: c.addrs[0],
			done: make(chan error, 1),
			req:  &request{raw: []byte("version\r\n")},
			resp: &response{},
		},
		{
			ctx:  context.Background(),
			node: c.addrs[0],
			done: make(chan error, 1),
			run:  func(context.Context, wireConn) error { return nil },
		},
	}
	s.runBatch(mixed)
	isTrue(t, <-mixed[0].done != nil)

	udpJob := &streamJob{
		ctx:  context.Background(),
		node: newAddr("udp", c.addrs[0].Address),
		done: make(chan error, 1),
		req:  &request{raw: []byte("version\r\n")},
		resp: &response{},
	}
	s.runBatch([]*streamJob{udpJob})
	isErrorIs(t, <-udpJob.done, ErrNotSupported)

	j1 := &streamJob{ctx: context.Background(), done: make(chan error, 1), node: c.addrs[0]}
	j2 := &streamJob{ctx: context.Background(), done: make(chan error, 1), node: c.addrs[0]}
	noError(t, c.Close())
	s.runBatch([]*streamJob{j1, j2})
	isTrue(t, <-j1.done != nil)
	isTrue(t, <-j2.done != nil)
}

func TestSharedStreamRunBatchCompletesBothJobsOnLaterFailure(t *testing.T) {
	// Recv fails on job 1 after job 0 already read its line. Both jobs must
	// still be notified, but only job 1 gets the error.
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())

	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() {
		_ = clientSide.Close()
		_ = serverSide.Close()
	})
	cn := &conn{
		raw:     clientSide,
		network: "tcp",
		rr:      bufio.NewReader(clientSide),
		wr:      bufio.NewWriter(clientSide),
		now:     time.Now,
	}
	s := &sharedStream{
		c:        c,
		cn:       cn,
		hasSpace: make(chan struct{}, 1),
		hasWork:  make(chan struct{}, 1),
		readWake: make(chan struct{}, 1),
		metaIdle: make(chan struct{}, 1),
		stop:     make(chan struct{}),
	}

	j0 := &streamJob{
		ctx:  context.Background(),
		node: c.addrs[0],
		done: make(chan error, 1),
		req:  &request{raw: []byte("version\r\n")},
		resp: buildSingleLineResponse(),
	}
	j1 := &streamJob{
		ctx:  context.Background(),
		node: c.addrs[0],
		done: make(chan error, 1),
		req:  &request{raw: []byte("version\r\n")},
		resp: buildSingleLineResponse(),
	}

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		br := bufio.NewReader(serverSide)
		buf := make([]byte, len("version\r\n")*2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return
		}
		_, _ = serverSide.Write([]byte("VERSION 1.0\r\n"))
		_ = serverSide.Close()
	}()

	s.runBatch([]*streamJob{j0, j1})

	select {
	case err := <-j0.done:
		noError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("job 0 was not notified")
	}
	select {
	case err := <-j1.done:
		if err == nil {
			t.Fatal("job 1 expected recv error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("job 1 was not notified")
	}
	<-serverDone
}

func TestSessionOpsExtended(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	session, err := c.Session(ctx, []byte("s"))
	noError(t, err)
	t.Cleanup(func() { noError(t, session.Close()) })

	noError(t, session.Store(ctx, Item{Key: []byte("s"), Value: []byte("v")}))
	var got GetResult
	noError(
		t,
		session.Get(
			ctx,
			[]byte("s"),
			&got,
			GetOpts{Touch: new(ExptimeFromDuration(time.Minute)), ReturnCAS: true},
		),
	)
	isTrue(t, got.Found)
	noError(
		t,
		session.Store(
			ctx,
			Item{Mode: StoreModeCAS, Key: []byte("s"), Value: []byte("v2"), CAS: got.CAS},
		),
	)
	noError(
		t,
		session.Store(ctx, Item{Mode: StoreModeAppend, Key: []byte("s"), Value: []byte("x")}),
	)
	noError(
		t,
		session.Store(ctx, Item{Mode: StoreModePrepend, Key: []byte("s"), Value: []byte("p")}),
	)

	batch, err := c.Pipeline().Store(Item{Key: []byte("s"), Value: []byte("z")}, nil).Prepare()
	noError(t, err)
	t.Cleanup(func() { noError(t, batch.Close()) })
	noError(t, session.RunPreparedValues(ctx, batch, [][]byte{[]byte("zz")}))
	equal(t, []byte("zz"), mustGet(ctx, t, c, []byte("s")).Value)
}

func TestAdminDumpCancelMidStream(t *testing.T) {
	srv := startFakeMemcached(t)
	srv.mu.Lock()
	srv.dumpSendOK = true
	srv.mu.Unlock()
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	stream, err := admin.LRUCrawlerMetaDump(ctx, "all")
	if err != nil {
		t.Fatal(err)
	}
	<-stream.Entries
	cancel()
	if err := stream.Close(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("closing canceled dump: %v", err)
	}
}

func TestCopyMetaUserKeyAndFillMetaItem(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Cluster.Namespace = "ns:"
	})
	const keyCapacity = 32
	keep := make([]byte, 0, keyCapacity)
	item := &MetaItem{WireKey: []byte("ns:hello"), Key: []byte("ignored")}
	copyMetaUserKey(item, keep, c, []byte("fb"), true)
	equal(t, []byte("hello"), item.Key)
	copyMetaUserKey(item, keep, c, []byte("fb"), false)
	if item.Key != nil {
		t.Fatalf("key=%q", item.Key)
	}
	var missingItem *MetaItem
	const returnKey = true
	copyMetaUserKey(missingItem, keep, c, nil, returnKey)
	b64 := []byte("aGVsbG8=") // hello
	item = &MetaItem{WireKey: b64, KeyBase64: true}
	copyMetaUserKey(item, keep, c, []byte("fb"), true)
	equal(t, []byte("hello"), item.Key)
	item = &MetaItem{WireKey: []byte("!!!"), KeyBase64: true}
	copyMetaUserKey(item, keep, c, []byte("fb"), true)
	equal(t, []byte("fb"), item.Key)

	resp := &response{metaItem: &MetaItem{}, maxValueBytes: 64}
	rr := newPayloadReader([]byte("hi\r\n"))
	noError(t, resp.fillMetaItem(rr, []byte("VA 2\r\n")))
	equal(t, []byte("hi"), resp.metaItem.Value)
	isErrorIs(t, (&response{}).fillMetaItem(rr, []byte("VA 2\r\n")), ErrMalformedResponse)
	resp2 := &response{metaItem: &MetaItem{}, maxValueBytes: 64}
	noError(t, resp2.fillMetaItem(newPayloadReader(nil), []byte("HD\r\n"))) // non-VA ok
	resp3 := &response{metaItem: &MetaItem{}, maxValueBytes: 64}
	isErrorIs(
		t,
		resp3.fillMetaItem(newPayloadReader([]byte("x")), []byte("VA 2\r\n")),
		ErrMalformedResponse,
	)
}

func TestReadFramedValueFallback(t *testing.T) {
	pr := &protocolReaderAdapter{payload: []byte("xy\r\n")}
	dst := make([]byte, 2)
	noError(t, readFramedValueInto(pr, dst))
	equal(t, []byte("xy"), dst)
}

type protocolReaderAdapter struct {
	payload []byte
	off     int
}

func (p *protocolReaderAdapter) readLine(byte) ([]byte, error) { return nil, io.EOF }

func (p *protocolReaderAdapter) readExact(n int) ([]byte, error) {
	if n < 0 {
		return nil, ErrMalformedResponse
	}
	if p.off+n > len(p.payload) {
		return nil, io.ErrUnexpectedEOF
	}
	out := make([]byte, n)
	copy(out, p.payload[p.off:p.off+n])
	p.off += n
	return out, nil
}

func TestSessionRunPreparedValuesValidation(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	session, err := c.Session(context.Background(), []byte("k"))
	noError(t, err)
	t.Cleanup(func() { noError(t, session.Close()) })
	batch, err := c.Pipeline().Store(Item{Key: []byte("k"), Value: []byte("v")}, nil).Prepare()
	noError(t, err)
	t.Cleanup(func() { noError(t, batch.Close()) })
	isErrorIs(t, session.RunPreparedValues(context.Background(), batch, nil), ErrInvalidArgument)
	isErrorIs(
		t,
		session.RunPreparedValues(context.Background(), nil, [][]byte{[]byte("x")}),
		ErrClosed,
	)
}

func TestNilClosedErrorPaths(t *testing.T) {
	ctx := context.Background()
	var session *Session
	isErrorIs(t, session.Store(ctx, Item{Key: []byte("k"), Value: []byte("v")}), ErrClosed)
	isErrorIs(t, session.Get(ctx, []byte("k"), &GetResult{}, GetOpts{}), ErrClosed)
	isErrorIs(t, session.Delete(ctx, []byte("k"), MutateOpts{}), ErrClosed)
	isErrorIs(
		t,
		session.Touch(ctx, []byte("k"), ExptimeFromDuration(time.Second), MutateOpts{}),
		ErrClosed,
	)
	var n uint64
	isErrorIs(t, session.Incr(ctx, []byte("k"), 1, &n, ArithmeticOpts{}), ErrClosed)
	isErrorIs(t, session.Decr(ctx, []byte("k"), 1, &n, ArithmeticOpts{}), ErrClosed)

	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	s, err := c.Session(ctx, []byte("k"))
	noError(t, err)
	noError(t, s.Close())
	isErrorIs(t, s.Store(ctx, Item{Key: []byte("k"), Value: []byte("v")}), ErrClosed)
	isErrorIs(t, s.Run(ctx, c.Pipeline()), ErrClosed)

	nm := (*NodeMetaClient)(nil)
	isErrorIs(t, nm.Get(ctx, []byte("k"), &MetaResult{}, MetaGetOpts{}), ErrClosed)
	isErrorIs(t, nm.Noop(ctx, &MetaResult{}, MetaNoopOpts{}), ErrClosed)
	isErrorIs(
		t,
		nm.Arithmetic(ctx, []byte("k"), 1, &MetaResult{}, MetaArithmeticOpts{}),
		ErrClosed,
	)
	var emptyResults []MetaResult
	_, err = nm.Prepare(nil, emptyResults)
	isErrorIs(t, err, ErrClosed)
	isErrorIs(
		t,
		nm.GetMulti(ctx, [][]byte{[]byte("a")}, make([]MetaResult, 1), MetaGetOpts{}),
		ErrClosed,
	)
	isErrorIs(
		t,
		nm.StoreMulti(ctx, []Item{{Key: []byte("a"), Value: []byte("1")}}, make([]MetaResult, 1)),
		ErrClosed,
	)
	isErrorIs(
		t,
		nm.DeleteMulti(ctx, [][]byte{[]byte("a")}, make([]MetaResult, 1), DeleteMissModeIgnore),
		ErrClosed,
	)
	// length mismatch
	meta := c.On(Server{Address: srv.Addr()}).Meta()
	isErrorIs(
		t,
		meta.GetMulti(ctx, [][]byte{[]byte("a")}, make([]MetaResult, 2), MetaGetOpts{}),
		ErrInvalidArgument,
	)
	isErrorIs(t, meta.StoreMulti(ctx, nil, make([]MetaResult, 1)), ErrInvalidArgument)
	isErrorIs(
		t,
		meta.DeleteMulti(ctx, [][]byte{[]byte("a")}, nil, DeleteMissModeIgnore),
		ErrInvalidArgument,
	)
	noError(t, meta.GetMulti(ctx, nil, emptyResults, MetaGetOpts{}))
	noError(t, meta.StoreMulti(ctx, nil, emptyResults))
	noError(t, meta.DeleteMulti(ctx, nil, emptyResults, DeleteMissModeIgnore))

	adminClient := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, adminClient)
	_, err = admin.LRUCrawlerMetaDump(ctx, "bad selector!")
	isErrorIs(t, err, ErrInvalidArgument)
	_, err = admin.LRUCrawlerMgDump(ctx, "bad selector!")
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestSessionRunWithObserver(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Observer = obs })
	session, err := c.Session(context.Background(), []byte("k"))
	noError(t, err)
	t.Cleanup(func() { noError(t, session.Close()) })
	noError(
		t,
		session.Run(
			context.Background(),
			c.Pipeline().Store(Item{Key: []byte("k"), Value: []byte("v")}, nil),
		),
	)
	if len(obs.snapshot()) == 0 {
		t.Fatal("expected observer events")
	}
}

func TestSharedStreamTextTraffic(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 32
	})
	ctx := context.Background()
	var wg sync.WaitGroup
	value := []byte("v")
	for i := range 20 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := []byte{byte('t'), byte('0' + i%10)}
			noError(t, c.Store(ctx, Item{Key: key, Value: value}))
			var got GetResult
			noError(t, c.Get(ctx, key, &got, GetOpts{}))
			isTrue(t, got.Found)
		}(i)
	}
	wg.Wait()
}

func TestPipelineAliasIndexesAndFanoutHelpers(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	p := c.Pipeline()
	results := make([]PipelineResult, 20)
	for i := range 20 {
		key := []byte{byte('a' + i%26), byte('0' + i/26)}
		p.Store(Item{Key: key, Value: key}, &results[i])
	}
	// Crossing the alias threshold builds indexes; a duplicate result pointer must fail.
	p.Store(Item{Key: []byte("dup"), Value: []byte("x")}, &results[0])
	err := p.Run(ctx)
	isErrorIs(t, err, ErrInvalidArgument)

	const workers = 2
	const defaultWorkers = 0
	seen := make([]bool, 5)
	runFanout(len(seen), workers, func(i int) { seen[i] = true })
	for i := range seen {
		isTrue(t, seen[i])
	}
	runFanout(0, workers, func(int) { t.Fatal("should not run") })
	runFanout(1, workers, func(i int) { equal(t, 0, i) })
	runFanout(3, defaultWorkers, func(i int) { seen[i] = true })
}

func TestMetaPipelineChunkedByMaxOps(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Cluster.MaxWaveOps = 2
	})
	ctx := context.Background()
	ops := make([]MetaOp, 5)
	dst := make([]MetaResult, 5)
	body := []byte("v")
	for i := range ops {
		ops[i] = MetaOp{
			Key:  []byte{byte('m'), byte('0' + i)},
			Body: body,
			Set:  &MetaSetOpts{Quiet: true},
		}
	}
	noError(t, c.Meta().Batch(ctx, ops, dst))
	for i := range dst {
		equal(t, MetaStatusHD, dst[i].Status)
	}
}

func TestAdminEnumWireHelpers(t *testing.T) {
	for _, tc := range []struct {
		m    SlabsAutomoveMode
		want int
		err  bool
	}{
		{0, 0, true},
		{SlabsAutomoveModeStandby, 0, false},
		{SlabsAutomoveModeNormal, 1, false},
		{SlabsAutomoveModeAggressive, 2, false},
		{SlabsAutomoveMode(9), 0, true},
	} {
		got, err := tc.m.wire()
		if tc.err {
			isErrorIs(t, err, ErrInvalidArgument)
			continue
		}
		noError(t, err)
		equal(t, tc.want, got)
	}
	for _, tc := range []struct {
		m    StatsDetailMode
		want string
		err  bool
	}{
		{StatsDetailModeOn, "on", false},
		{StatsDetailModeOff, "off", false},
		{StatsDetailModeDump, "dump", false},
		{StatsDetailMode(9), "", true},
	} {
		got, err := tc.m.wire()
		if tc.err {
			isErrorIs(t, err, ErrInvalidArgument)
			continue
		}
		noError(t, err)
		equal(t, tc.want, got)
	}
}

func TestNodeMetaFinishDestErrors(t *testing.T) {
	ln := mustListen(t, _fixtureTCP, _fixtureListenAddr)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(cn net.Conn) {
				defer func() { _ = cn.Close() }()
				r := bufio.NewReader(cn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(strings.TrimSpace(line))
					if len(fields) == 0 {
						continue
					}
					switch fields[0] {
					case "ms":
						nbytes := 0
						if len(fields) >= 3 {
							nbytes, _ = strconv.Atoi(fields[2])
						}
						if nbytes >= 0 {
							_, _ = io.ReadFull(r, make([]byte, nbytes+2))
						}
						_, _ = io.WriteString(cn, "CLIENT_ERROR bad\r\n")
					case "mg", "md", "ma":
						_, _ = io.WriteString(cn, "CLIENT_ERROR bad\r\n")
					default:
						_, _ = io.WriteString(cn, "ERROR\r\n")
					}
				}
			}(cn)
		}
	}()
	c := testClient(t, ln.Addr().String())
	meta := c.On(Server{Address: ln.Addr().String()}).Meta()
	ctx := context.Background()
	isErrorIs(t, meta.Get(ctx, []byte("k"), &MetaResult{}, MetaGetValue()), ErrClientError)
	isErrorIs(
		t,
		meta.Set(ctx, []byte("k"), []byte("v"), &MetaResult{}, MetaSetOpts{}),
		ErrClientError,
	)
	isErrorIs(t, meta.Delete(ctx, []byte("k"), &MetaResult{}, MetaDeleteOpts{}), ErrClientError)
}

func TestMultiNodeGetFanout(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = prefixPickBuilder{}
		cfg.Cluster.FanoutWorkers = 2
	})
	ctx := context.Background()
	noError(t, c.Store(ctx, Item{Key: []byte("a-1"), Value: []byte("1")}))
	noError(t, c.Store(ctx, Item{Key: []byte("b-1"), Value: []byte("2")}))
	dst := make([]GetResult, 2)
	noError(t, c.GetMulti(ctx, [][]byte{[]byte("a-1"), []byte("b-1")}, dst, GetOpts{}))
	isTrue(t, dst[0].Found)
	isTrue(t, dst[1].Found)
}

func TestPipelineAndSessionMoreOps(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	noError(t, c.Store(ctx, Item{Key: []byte("g"), Value: []byte("1")}))
	noError(t, c.Store(ctx, Item{Key: []byte("n"), Value: []byte("5")}))
	touch := ExptimeFromDuration(time.Minute)
	var got GetResult
	var n, m uint64
	var r1, r2, r3 PipelineResult
	noError(t, c.Pipeline().
		Get([]byte("g"), &got, GetOpts{Touch: &touch, ReturnCAS: true}, &r1).
		Decr([]byte("n"), 1, &n, ArithmeticOpts{}, &r2).
		Incr([]byte("n"), 2, &m, ArithmeticOpts{}, &r3).
		Run(ctx))
	isTrue(t, got.Found)
	equal(t, uint64(4), n)
	equal(t, uint64(6), m)

	keys := [][]byte{[]byte("g"), []byte("missing")}
	dst := make([]GetResult, 2)
	results := make([]PipelineResult, 2)
	noError(t, c.Pipeline().GetMulti(keys, dst, GetOpts{}, results).Run(ctx))
	isTrue(t, dst[0].Found)
	isFalse(t, dst[1].Found)

	session, err := c.Session(ctx, []byte("g"))
	noError(t, err)
	t.Cleanup(func() { noError(t, session.Close()) })
	isErrorIs(t, session.Get(ctx, []byte("g"), nil, GetOpts{}), ErrInvalidArgument)
	const delta = 1
	isErrorIs(t, session.Incr(ctx, []byte("n"), delta, nil, ArithmeticOpts{}), ErrInvalidArgument)
}

func TestMultiNodePipelineRunGrouped(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = prefixPickBuilder{}
	})
	ctx := context.Background()
	var ra, rb PipelineResult
	noError(t, c.Pipeline().
		Store(Item{Key: []byte("a-p"), Value: []byte("1")}, &ra).
		Store(Item{Key: []byte("b-p"), Value: []byte("2")}, &rb).
		Run(ctx))
	equal(t, PipelineStateDone, ra.State)
	equal(t, PipelineStateDone, rb.State)
	equal(t, []byte("1"), mustGet(ctx, t, c, []byte("a-p")).Value)
	equal(t, []byte("2"), mustGet(ctx, t, c, []byte("b-p")).Value)
}

func TestSharedStreamOpaqueHelpers(t *testing.T) {
	isFalse(t, (*streamJob)(nil).isMetaMux())
	isFalse(t, (*streamJob)(nil).isQuietMeta())
	isTrue(t, (&streamJob{req: &request{cmd: []byte("mg")}}).isMetaMux())
	isTrue(t, (&streamJob{req: &request{cmd: []byte("ms")}}).isMetaMux())
	isTrue(t, (&streamJob{req: &request{cmd: []byte("md")}}).isMetaMux())
	isTrue(t, (&streamJob{req: &request{cmd: []byte("ma")}}).isMetaMux())
	isFalse(t, (&streamJob{req: &request{cmd: []byte("get")}}).isMetaMux())
	isTrue(t, (&streamJob{resp: &response{metaPipeDst: []MetaResult{}}}).isMetaMux())
	isTrue(t, (&streamJob{resp: &response{metaPipeDst: []MetaResult{}}}).isQuietMeta())
	isTrue(t, (&streamJob{resp: &response{endIndicator: _endIndicatorQuietBarrier}}).isQuietMeta())

	stripJobQuietNoop(nil)
	j := &streamJob{
		req:  &request{tail: append([]byte(nil), _CRLFMnCRLFBytes...)},
		resp: &response{endIndicator: _endIndicatorQuietBarrier},
	}
	stripJobQuietNoop(j)
	equal(t, _CRLFBytes, j.req.tail)

	raw := []byte("mg k v\r\n")
	out, err := injectMetaRequestOpaque(raw, "7")
	noError(t, err)
	equal(t, []byte("mg k v O7\r\n"), out)
	_, err = injectMetaRequestOpaque(raw, "")
	isErrorIs(t, err, ErrInvalidArgument)
	_, err = injectMetaRequestOpaque([]byte("mg k v"), "1")
	isErrorIs(t, err, ErrMalformedResponse)

	req := &request{raw: []byte("mg k v\r\n")}
	noError(t, injectMetaRequestOpaqueUint(req, 42))
	equal(t, []byte("mg k v O42\r\n"), req.raw)
	const opaqueID = 1
	isErrorIs(t, injectMetaRequestOpaqueUint(nil, opaqueID), ErrInvalidArgument)

	num, has, tok, found := scanMetaRequestOpaque([]byte("mg key O9\r\n"))
	isTrue(t, found && has)
	equal(t, uint64(9), num)
	_ = tok
	_, _, _, found = scanMetaRequestOpaque([]byte("mg"))
	isFalse(t, found)
}

func TestSharedStreamMuxBookkeeping(t *testing.T) {
	s := &sharedStream{cn: &mockConn{}, maxInFlight: 2}
	s.initMux()
	j := &muxJob{streamJob: &streamJob{done: make(chan error, 1)}}
	p := &streamPending{job: j, hasNum: true, num: 1}
	noError(t, s.registerMuxJob(s.cn, j, []*streamPending{p}, true))
	fault := errors.New("boom")
	s.failAllPending(fault)
	select {
	case err := <-j.done:
		t.Fatalf("job finished while the writer still held its claim: %v", err)
	default:
	}
	s.muxMu.Lock()
	s.releaseMuxJobLocked(j)
	s.muxMu.Unlock()
	isErrorIs(t, <-j.done, fault)
	noError(t, s.waitMetaIdle(context.Background()))
	s.closed.Store(true)
	isErrorIs(t, s.waitMetaIdle(context.Background()), ErrClosed)
}
