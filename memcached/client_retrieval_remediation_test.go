package memcached

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"
)

func TestRetrievalValidationPreservesDestination(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Observer = obs })
	ctx := t.Context()
	key := []byte("valid")
	bad := []byte("bad key")
	exp := Exptime(-99)
	badOpts := GetOpts{Touch: &exp}
	s, err := c.Session(ctx, key)
	noError(t, err)
	s = requirePtr(t, s)
	defer func() { noError(t, s.Close()) }()
	node := c.On(s.Server())
	type single = func(context.Context, []byte, *GetResult, GetOpts) error
	type multi = func(context.Context, [][]byte, []GetResult, GetOpts) error
	previous := []byte("previous")
	for _, api := range []struct {
		name string
		one  single
		many multi
	}{{"client", c.Get, c.GetMulti}, {"node", node.Get, node.GetMulti}, {"session", s.Get, s.GetMulti}} {
		t.Run(api.name, func(t *testing.T) {
			ctx := t.Context()
			before := GetResult{Found: true, CAS: 42, Flags: 7, Value: bytes.Clone(previous)}
			for _, tc := range []struct {
				ctx  context.Context
				key  []byte
				opts GetOpts
				err  error
			}{
				{ctx, bad, GetOpts{}, ErrInvalidKey},
				{ctx, key, badOpts, ErrInvalidArgument},
				{ctx, key, GetOpts{Extra: []string{"bad extra"}}, ErrInvalidArgument},
				{canceledContext(ctx), key, GetOpts{}, context.Canceled},
			} {
				one, many := before, []GetResult{before, before}
				isErrorIs(t, api.one(tc.ctx, tc.key, &one, tc.opts), tc.err)
				isErrorIs(t, api.many(tc.ctx, [][]byte{key, tc.key}, many, tc.opts), tc.err)
				equal(t, before, one)
				equal(t, []GetResult{before, before}, many)
			}
		})
	}
	for _, event := range obs.snapshot() {
		equal(t, 0, event.Hits)
		equal(t, 0, event.Misses)
	}
	prior := GetResult{Found: true, Value: []byte("previous")}
	p := c.Pipeline().Get(key, &prior, GetOpts{}, nil)
	isErrorIs(t, p.Run(canceledContext(ctx)), context.Canceled)
	equal(t, "previous", string(prior.Value))
	isTrue(t, prior.Found)
}

func TestMetaValidationPreservesDestination(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	meta := c.Meta()
	pin := c.On(mustServers(t, c, 1)[0]).Meta()
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	key, bad := []byte("valid"), []byte("bad key")
	before := MetaResult{
		Status: MetaStatusVA,
		Item:   MetaItem{Value: []byte("previous"), Key: key, Opaque: []byte("old")},
	}
	for _, api := range []struct {
		name string
		call func(context.Context, []byte, *MetaResult) error
	}{
		{"set", func(ctx context.Context, key []byte, dst *MetaResult) error {
			return meta.Set(ctx, key, nil, dst, MetaSetOpts{})
		}},
		{"delete", func(ctx context.Context, key []byte, dst *MetaResult) error {
			return meta.Delete(ctx, key, dst, MetaDeleteOpts{})
		}},
		{"arithmetic", func(ctx context.Context, key []byte, dst *MetaResult) error {
			return meta.Arithmetic(ctx, key, 1, dst, MetaArithmeticOpts{})
		}},
		{"noop", func(ctx context.Context, key []byte, dst *MetaResult) error {
			var f MetaNoopOpts
			if bytes.Equal(key, bad) {
				f.Extra = []string{"bad extra"}
			}
			return meta.Noop(ctx, dst, f)
		}},
	} {
		t.Run(api.name, func(t *testing.T) {
			dst := before
			want := ErrInvalidKey
			if api.name == "noop" {
				want = ErrInvalidArgument
			}
			isErrorIs(t, api.call(ctx, bad, &dst), want)
			equal(t, before, dst)
			isErrorIs(t, api.call(canceled, key, &dst), context.Canceled)
			equal(t, before, dst)
		})
	}

	ops := []MetaOp{{Key: key, Get: &MetaGetOpts{}}, {Key: bad, Get: &MetaGetOpts{}}}
	// Use disjoint buffers so the error comes from op validation, not alias validation.
	other := before
	other.Item.Value = bytes.Clone(before.Item.Value)
	other.Item.Key = bytes.Clone(before.Item.Key)
	other.Item.Opaque = bytes.Clone(before.Item.Opaque)
	out := []MetaResult{before, other}
	for _, api := range []struct {
		name    string
		batch   func(context.Context, []MetaOp, []MetaResult) error
		prepare func([]MetaOp, []MetaResult) (*PreparedMetaBatch, error)
	}{{"client", meta.Batch, meta.Prepare}, {"node", pin.Batch, pin.Prepare}} {
		t.Run(api.name, func(t *testing.T) {
			isErrorIs(t, api.batch(ctx, ops, out), ErrInvalidKey)
			equal(t, []MetaResult{before, other}, out)
			_, err := api.prepare(ops, out)
			isErrorIs(t, err, ErrInvalidKey)
			equal(t, []MetaResult{before, other}, out)
			valid := ops[:1]
			isErrorIs(t, api.batch(canceled, valid, out[:1]), context.Canceled)
			b, err := api.prepare(valid, out[:1])
			noError(t, err)
			b = requirePtr(t, b)
			defer func() { noError(t, b.Close()) }()
			equal(t, before, out[0])
			isErrorIs(t, b.Run(canceled), context.Canceled)
			equal(t, before, out[0])
		})
	}

	// A numeric caller opaque can collide with an automatically generated one.
	ops = []MetaOp{
		{Key: key, Get: &MetaGetOpts{Opaque: []byte("1")}},
		{Key: key, Get: &MetaGetOpts{}},
	}
	isErrorIs(t, meta.Batch(ctx, ops, out), ErrInvalidArgument)
	equal(t, []MetaResult{before, other}, out)
	_, err := meta.Prepare(ops, out)
	isErrorIs(t, err, ErrInvalidArgument)
	equal(t, []MetaResult{before, other}, out)
}

func TestRetrievalIndexCollision(t *testing.T) {
	keys := [][]byte{[]byte("other"), []byte("wanted"), []byte("wanted")}
	idx := make(retrievalIndex, 2*len(keys))
	start := idx.slot(keys, keys[1])
	idx[start] = 1
	next := (start + 1) % uint64(len(idx))
	equal(t, next, idx.slot(keys, keys[1]))
	idx[next] = 2
	equal(t, next, idx.slot(keys, keys[2]))
}

func TestRetrievalMatchesDuplicateKeysAndUnorderedFrames(t *testing.T) {
	thirdValue := []byte("b")
	firstValue := []byte("a1")
	keys := [][]byte{[]byte("a"), []byte("a"), []byte("b"), []byte("miss")}
	const missingKeyFormat = "miss%d"
	for i := range 13 {
		keys = append(keys, fmt.Appendf(nil, missingKeyFormat, i))
	}
	for _, tc := range []struct {
		name, payload string
		want          string
		malformed     bool
	}{
		{"one VALUE for a", "VALUE b 2 1 5\r\nb\r\nVALUE a 3 2 7\r\na1\r\nEND\r\n", "a1", false},
		{"two VALUEs for a", "VALUE b 2 1 5\r\nb\r\nVALUE a 3 2 7\r\na1\r\nVALUE a 3 2 7\r\na2\r\nEND\r\n", "a2", false},
		{"unknown key", "VALUE unknown 2 1 5\r\nb\r\nEND\r\n", "", true},
		{"too many VALUEs for b", "VALUE b 2 1 5\r\nb\r\nVALUE b 2 1 5\r\nb\r\nEND\r\n", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, pipeline := range []bool{false, true} {
				for _, batch := range [][][]byte{keys[:4], keys} {
					t.Run(
						fmt.Sprintf("pipeline=%t/keys=%d", pipeline, len(batch)),
						func(t *testing.T) {
							keys := batch
							c := fixedReplyClient(t, []byte(tc.payload))
							shared := make([]byte, 8)
							dst := make([]GetResult, len(keys))
							dst[0].Value, dst[1].Value = shared[:0], shared[1:1]

							var err error
							if pipeline {
								err = c.Pipeline().
									GetMulti(keys, dst, GetOpts{ReturnCAS: true}, nil).
									Run(t.Context())
							} else {
								err = c.GetMulti(t.Context(), keys, dst, GetOpts{ReturnCAS: true})
							}
							if tc.malformed {
								isErrorIs(t, err, ErrMalformedResponse)
								for _, slot := range dst {
									isFalse(t, slot.Found)
								}
								return
							}
							noError(t, err)
							equal(
								t,
								GetResult{Found: true, Flags: 3, CAS: 7, Value: firstValue},
								dst[0],
							)
							equal(
								t,
								GetResult{Found: true, Flags: 3, CAS: 7, Value: []byte(tc.want)},
								dst[1],
							)
							equal(
								t,
								GetResult{Found: true, Flags: 2, CAS: 5, Value: thirdValue},
								dst[2],
							)
							isFalse(t, dst[3].Found)
							dst[1].Value[0] = 'x'
							equal(t, "a1", string(dst[0].Value))
						},
					)
				}
			}
		})
	}
}

func TestRetrievalFanoutKeepsSuccessfulWaveOnMalformedPeer(t *testing.T) {
	good := fixedReplyPeer(t, nil, []byte("VALUE good 0 2\r\nok\r\nEND\r\n"))
	bad := fixedReplyPeer(
		t,
		nil,
		[]byte("VALUE bad 0 1\r\nx\r\nVALUE unexpected 0 1\r\ny\r\nEND\r\n"),
	)
	const goodAddr, badAddr = "127.0.0.1:11211", "127.0.0.1:11212"
	obs := &recordingObserver{}
	c := testClient(t, goodAddr+","+badAddr, func(cfg *Config) {
		cfg.Observer = obs
		cfg.Transport.Dial = func(_ context.Context, _, address string) (net.Conn, error) {
			if address == goodAddr {
				return good, nil
			}
			return bad, nil
		}
		cfg.Cluster.Selector = sessionPoolSelectorFunc(
			func(servers []Server, key []byte) (Server, error) {
				address := badAddr
				if string(key) == "good" {
					address = goodAddr
				}
				for _, server := range servers {
					if server.Address == address {
						return server, nil
					}
				}
				return Server{}, ErrInvalidAddress
			},
		)
	})
	dst := []GetResult{{Found: true, Value: []byte("old")}, {}, {}}
	err := c.GetMulti(
		t.Context(),
		[][]byte{[]byte("bad"), []byte("good"), []byte("good")},
		dst,
		GetOpts{},
	)
	isErrorIs(t, err, ErrMalformedResponse)
	events := obs.snapshot()
	hasLen(t, events, 1)
	equal(t, 2, events[0].Hits)
	equal(t, 0, events[0].Misses)
	equal(t, int64(4), events[0].ResponseBytes)
	isErrorIs(t, events[0].Err, ErrMalformedResponse)
	isFalse(t, dst[0].Found)
	hasLen(t, dst[0].Value, 0)
	for _, slot := range dst[1:] {
		isTrue(t, slot.Found)
		equal(t, "ok", string(slot.Value))
	}
	dst[1].Value[0] = 'n'
	equal(t, "ok", string(dst[2].Value))
}

func TestRetrievalDuplicateMatchingWithLargeIndexedWave(t *testing.T) {
	keys := make([][]byte, 20)
	for i := range keys {
		keys[i] = fmt.Appendf(keys[i], "k%d", i)
	}
	keys[18], keys[19] = keys[1], keys[1]
	dst := make([]GetResult, len(keys))
	const withCAS = false
	resp := buildRetrievalResponse(keys, nil, dst, withCAS)
	defer resp.release()
	noError(
		t,
		resp.readRetrieval(
			newPayloadReader([]byte("VALUE k17 0 1\r\nz\r\nVALUE k1 0 1\r\na\r\nEND\r\n")),
		),
	)
	for _, i := range []int{1, 18, 19} {
		equal(t, "a", string(dst[i].Value))
	}
	dst[18].Value[0] = 'b'
	equal(t, "a", string(dst[19].Value))
	equal(t, "z", string(dst[17].Value))
}

func TestOwnedEmptyOperationsReturnClosed(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := t.Context()
	key := []byte("empty")
	s, err := c.Session(ctx, key)
	noError(t, err)
	s = requirePtr(t, s)
	defer func() { noError(t, s.Close()) }()
	n := c.On(s.Server())
	p := c.Pipeline()
	noError(t, c.Close())
	var emptyKeys [][]byte
	var emptyOps []MetaOp
	isErrorIs(t, c.GetMulti(ctx, emptyKeys, nil, GetOpts{}), ErrClosed)
	isErrorIs(t, c.Meta().Batch(ctx, emptyOps, nil), ErrClosed)
	isErrorIs(t, n.GetMulti(ctx, emptyKeys, nil, GetOpts{}), ErrClosed)
	isErrorIs(t, n.Meta().Batch(ctx, emptyOps, nil), ErrClosed)
	isErrorIs(t, s.GetMulti(ctx, emptyKeys, nil, GetOpts{}), ErrClosed)
	isErrorIs(t, s.Run(ctx, c.Pipeline()), ErrClosed)
	isErrorIs(t, p.Run(ctx), ErrClosed)
}

func TestGetMultiContextAndDestinationValidation(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	s, err := c.Session(t.Context(), []byte("empty"))
	noError(t, err)
	t.Cleanup(func() { noError(t, s.Close()) })
	n := c.On(s.Server())

	var emptyKeys [][]byte
	previous := []byte("previous")
	for _, tc := range []struct {
		name string
		get  func(context.Context, [][]byte, []GetResult, GetOpts) error
	}{
		{"client", c.GetMulti},
		{"node", n.GetMulti},
		{"session", s.GetMulti},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			canceled := canceledContext(ctx)
			expired, stop := context.WithDeadline(ctx, time.Now().Add(-time.Second))
			defer stop()

			noError(t, tc.get(ctx, emptyKeys, nil, GetOpts{}))
			isErrorIs(t, tc.get(canceled, emptyKeys, nil, GetOpts{}), context.Canceled)
			isErrorIs(t, tc.get(expired, emptyKeys, nil, GetOpts{}), context.DeadlineExceeded)

			dst := []GetResult{{Found: true, Value: bytes.Clone(previous)}}
			isErrorIs(t, tc.get(ctx, emptyKeys, dst, GetOpts{}), ErrInvalidArgument)
			isErrorIs(t, tc.get(canceled, emptyKeys, dst, GetOpts{}), context.Canceled)
			isErrorIs(t, tc.get(expired, emptyKeys, dst, GetOpts{}), context.DeadlineExceeded)
			isTrue(t, dst[0].Found)
			equal(t, "previous", string(dst[0].Value))
		})
	}
}

// fixedReplyClient uses a net.Pipe peer with no per-request fake server allocations.
func fixedReplyClient(tb testing.TB, reply []byte) *Client {
	tb.Helper()
	return fixedReplyAfter(tb, nil, reply)
}

func fixedReplyAfter(tb testing.TB, command, reply []byte) *Client {
	tb.Helper()
	client := fixedReplyPeer(tb, command, reply)
	return testClient(tb, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return client, nil }
		cfg.Transport.ReadTimeout = TimeoutNone
		cfg.Transport.WriteTimeout = TimeoutNone
	})
}

func fixedReplyPeer(tb testing.TB, command, reply []byte) net.Conn {
	tb.Helper()
	client, peer := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r := bufio.NewReader(peer)
		for {
			line, err := r.ReadSlice('\n')
			if err != nil || string(line) == "quit\r\n" {
				return
			}
			if len(command) > 0 && !bytes.HasPrefix(line, command) {
				continue
			}
			if _, err := peer.Write(reply); err != nil {
				return
			}
		}
	}()
	tb.Cleanup(func() {
		_ = client.Close()
		_ = peer.Close()
		<-done
	})
	return client
}

func TestGetWithoutObserverAllocationBudget(t *testing.T) {
	if _raceEnabled {
		t.Skip("allocation count is not meaningful with the race detector")
	}
	c := fixedReplyClient(t, []byte("VALUE k 0 5\r\nvalue\r\nEND\r\n"))
	key, dst := []byte("k"), GetResult{Value: make([]byte, 0, len("value"))}
	ctx := context.Background()
	get := func() {
		if err := c.Get(ctx, key, &dst, GetOpts{}); err != nil || !dst.Found {
			t.Fatalf("Get: found=%v err=%v", dst.Found, err)
		}
	}
	node, err := c.pickNode(key)
	noError(t, err)
	// Compare with the same wire exchange without the Get wrapper. Transport
	// internals can allocate independently of whether Get wraps the context.
	wireGet := func() {
		req, err := encodeGetCommand(OpGet, ExptimeNever, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		resetGetResult(&dst)
		resp := buildRetrievalResponseOne(key, &dst, false)
		err = c.dispatchToAddr(ctx, node, req, resp)
		releaseReqAndResp(req, resp)
		if err != nil || !dst.Found {
			t.Fatalf("wire Get: found=%v err=%v", dst.Found, err)
		}
	}
	wireAllocs := testing.AllocsPerRun(200, wireGet)
	if allocs := testing.AllocsPerRun(200, get); allocs > wireAllocs+0.25 {
		t.Fatalf("Get allocations = %g/op, wire exchange = %g/op", allocs, wireAllocs)
	}
}

func TestMetaValueAliasChecking(t *testing.T) {
	for _, n := range []int{2, 16, 17, 128} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			dst := makeMetaAliasBenchResults(n)
			noError(t, rejectAliasedMetaValues(dst))
			if !_raceEnabled && n <= 16 {
				equal(
					t,
					float64(0),
					testing.AllocsPerRun(200, func() { _ = rejectAliasedMetaValues(dst) }),
				)
			}
			dst[n-1].Item.Value = dst[0].Item.Value
			isErrorIs(t, rejectAliasedMetaValues(dst), ErrInvalidArgument)
		})
	}
}

func makeMetaAliasBenchResults(n int) []MetaResult {
	values, dst := make([]byte, n*8), make([]MetaResult, n)
	for i := range dst {
		dst[i].Item.Value = values[8*i : 8*i : 8*i+8]
	}
	return dst
}

func BenchmarkGetObserverlessFixedReply(b *testing.B) {
	fill := []byte("x")
	key := []byte("k")
	for _, size := range []int{8, 64 << 10, 128 << 10, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			var reply []byte
			reply = fmt.Appendf(reply, "VALUE k 0 %d\r\n", size)
			reply = append(reply, bytes.Repeat(fill, size)...)
			reply = append(reply, "\r\nEND\r\n"...)
			c := fixedReplyClient(b, reply)
			dst := GetResult{Value: make([]byte, 0, size)}
			ctx := context.Background()
			noError(b, c.Get(ctx, key, &dst, GetOpts{}))
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				if err := c.Get(ctx, key, &dst, GetOpts{}); err != nil || !dst.Found {
					b.Fatalf("Get: found=%v err=%v", dst.Found, err)
				}
			}
		})
	}
}

func BenchmarkMetaValueAliasChecking(b *testing.B) {
	for _, n := range []int{8, 16, 32, 128, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			dst := makeMetaAliasBenchResults(n)
			b.ReportAllocs()
			for b.Loop() {
				if err := rejectAliasedMetaValues(dst); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPreparedMetaBatchReusedDestinations(b *testing.B) {
	key := []byte("k")
	reply := []byte("MN\r\n")
	barrier := []byte("mn")
	for _, n := range []int{8, 16, 32, 128} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c := fixedReplyAfter(b, barrier, reply)
			get := MetaGetOpts{Return: MetaGetReturn{Value: true}}
			ops, dst := make([]MetaOp, n), makeMetaAliasBenchResults(n)
			for i := range ops {
				ops[i] = MetaOp{Key: key, Get: &get}
			}
			batch, err := c.Meta().Prepare(ops, dst)
			noError(b, err)
			batch = requirePtr(b, batch)
			defer func() { noError(b, batch.Close()) }()
			ctx := context.Background()
			noError(b, batch.Run(ctx))
			b.ReportAllocs()
			for b.Loop() {
				if err := batch.Run(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestPinnedMetaPreCancelPreservesDestination(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211")
	m := c.On(mustServers(t, c, 1)[0]).Meta()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	key := []byte("pinned")
	before := MetaResult{
		Status: MetaStatusNF,
		Item:   MetaItem{Value: []byte("previous"), Key: key, Flags: 10},
	}
	for name, call := range map[string]func(*MetaResult) error{
		"get":        func(dst *MetaResult) error { return m.Get(ctx, key, dst, MetaGetOpts{}) },
		"set":        func(dst *MetaResult) error { return m.Set(ctx, key, []byte("new"), dst, MetaSetOpts{}) },
		"store":      func(dst *MetaResult) error { return m.Store(ctx, Item{Key: key}, dst) },
		"delete":     func(dst *MetaResult) error { return m.Delete(ctx, key, dst, MetaDeleteOpts{}) },
		"arithmetic": func(dst *MetaResult) error { return m.Arithmetic(ctx, key, 1, dst, MetaArithmeticOpts{}) },
		"noop":       func(dst *MetaResult) error { return m.Noop(ctx, dst, MetaNoopOpts{}) },
	} {
		t.Run(name, func(t *testing.T) {
			dst := before
			isErrorIs(t, call(&dst), context.Canceled)
			equal(t, before, dst)
		})
	}
	out := []MetaResult{before}
	err := m.DeleteMulti(ctx, [][]byte{key}, out, DeleteMissModeStrict)
	isErrorIs(t, err, context.Canceled)
	equal(t, context.Canceled, err) // don't join a stale NF from out
	equal(t, before, out[0])
}

func TestPinnedMetaEmptyMultiChecksClientAndMembership(t *testing.T) {
	ctx := t.Context()
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
	server := mustServers(t, c, 1)[0]
	m := c.On(server).Meta()
	var emptyResults []MetaResult
	calls := []func(context.Context) error{
		func(ctx context.Context) error { return m.GetMulti(ctx, nil, emptyResults, MetaGetOpts{}) },
		func(ctx context.Context) error { return m.StoreMulti(ctx, nil, emptyResults) },
		func(ctx context.Context) error { return m.DeleteMulti(ctx, nil, emptyResults, DeleteMissModeStrict) },
		func(ctx context.Context) error { return m.Batch(ctx, nil, emptyResults) },
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, call := range calls {
		noError(t, call(ctx))
		isErrorIs(t, call(canceled), context.Canceled)
	}
	noError(t, c.SetServers(nil))
	for _, call := range calls {
		isErrorIs(t, call(ctx), ErrInvalidAddress)
	}
	noError(t, c.SetServers([]Server{server}))
	noError(t, c.Close())
	for _, call := range calls {
		isErrorIs(t, call(ctx), ErrClosed)
	}
}
