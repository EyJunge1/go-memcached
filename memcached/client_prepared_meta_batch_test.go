package memcached

import (
	"context"
	"net"
	"strconv"
	"testing"
)

func TestPreparedMetaBatchReusesOwnedWireAndDestinations(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	key := []byte("k")
	value := []byte("owned")
	ops := []MetaOp{
		{Key: key, Body: value, Set: &MetaSetOpts{}},
		{Key: key, Get: &MetaGetOpts{}},
	}
	dst := make([]MetaResult, len(ops))
	batch, err := client.Meta().Prepare(ops, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })
	copy(key, "x")
	copy(value, "xxxxx")

	for range 2 {
		noError(t, batch.Run(ctx))
		equal(t, MetaStatusHD, dst[0].Status)
		equal(t, MetaStatusVA, dst[1].Status)
		equal(t, "owned", string(dst[1].Item.Value))
	}
}

func TestPreparedMetaBatchReusesLatestKeyBuffers(t *testing.T) {
	replacement := []byte("new")
	body := []byte("value")
	key := []byte("returned-key")
	for _, pinned := range []bool{false, true} {
		t.Run(strconv.FormatBool(pinned), func(t *testing.T) {
			srv := startFakeMemcached(t)
			c := testClient(t, srv.Addr())
			var m metaContractClient = c.Meta()
			if pinned {
				m = c.On(c.Servers()[0]).Meta()
			}
			ops := []MetaOp{
				{Key: key, Body: body, Set: &MetaSetOpts{}},
				{Key: key, Get: &MetaGetOpts{Return: MetaGetReturn{Key: true, Value: true}}},
			}
			dst := make([]MetaResult, len(ops))
			b, err := m.Prepare(ops, dst)
			noError(t, err)
			t.Cleanup(func() { noError(t, b.Close()) })
			noError(t, b.Run(t.Context()))
			equal(t, key, dst[1].Item.Key)
			first := &dst[1].Item.Key[0]
			noError(t, b.RunValues(t.Context(), [][]byte{replacement}))
			if first != &dst[1].Item.Key[0] {
				t.Fatal("second run replaced an adequate key buffer")
			}
			const bufferCap = 64
			keyBuf := make([]byte, 0, bufferCap)
			opaqueBuf := make([]byte, 0, bufferCap)
			dst[1].Item.Key, dst[1].Item.Opaque = keyBuf, opaqueBuf
			noError(t, b.Run(t.Context()))
			equal(t, key, dst[1].Item.Key)
			if &dst[1].Item.Key[0] != &keyBuf[:1][0] ||
				&dst[1].Item.Opaque[0] != &opaqueBuf[:1][0] {
				t.Fatal("run did not reuse current destination buffers")
			}
		})
	}
}

func TestPreparedMetaRunContractPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		t.Helper()
		stale := func() []MetaResult {
			return []MetaResult{{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}}
		}
		dst := stale()
		ops := []MetaOp{{Key: []byte("key"), Body: []byte("value"), Set: &MetaSetOpts{}}}
		b, err := m.Prepare(ops, dst)
		noError(t, err)
		t.Cleanup(func() { noError(t, b.Close()) })
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		isErrorIs(t, b.RunValues(t.Context(), nil), ErrInvalidArgument)
		isErrorIs(t, b.RunValues(ctx, nil), context.Canceled)
		isErrorIs(t, b.Run(ctx), context.Canceled)
		equal(t, stale(), dst)
		noError(t, c.Close())
		isErrorIs(t, b.RunValues(ctx, nil), ErrClosed)
		isErrorIs(t, b.Run(t.Context()), ErrClosed)
		_, err = m.Prepare(ops, nil)
		isErrorIs(t, err, ErrClosed)
		equal(t, stale(), dst)
	})
}

func TestPreparedMetaBatchValidatesAndCloses(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	_, err := client.Meta().Prepare(
		[]MetaOp{{Key: []byte("k"), Get: &MetaGetOpts{}}},
		nil,
	)
	isErrorIs(t, err, ErrInvalidArgument)

	dst := make([]MetaResult, 1)
	batch, err := client.Meta().Prepare(
		[]MetaOp{{Key: []byte("k"), Get: &MetaGetOpts{}}},
		dst,
	)
	if err != nil {
		t.Fatal(err)
	}
	noError(t, batch.Close())
	isErrorIs(t, batch.Run(context.Background()), ErrClosed)

	opaque := []byte("same")
	_, err = client.Meta().Prepare([]MetaOp{
		{Key: []byte("a"), Get: &MetaGetOpts{Opaque: opaque}},
		{Key: []byte("b"), Get: &MetaGetOpts{Opaque: opaque}},
	}, make([]MetaResult, 2))
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestPreparedMetaBatchReroutesAfterSetServers(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })
	dst := make([]MetaResult, 1)
	batch, err := client.Meta().Prepare([]MetaOp{{
		Key:  []byte("k"),
		Body: []byte("v"),
		Set:  &MetaSetOpts{},
	}}, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })

	servers, err := ParseServers(b.Addr())
	noError(t, err)
	noError(t, client.SetServers(servers))
	noError(t, batch.Run(context.Background()))
	equal(t, []byte("v"), mustGet(context.Background(), t, client, []byte("k")).Value)
}

func TestPreparedMetaRouteRefreshRevalidatesNoops(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.Selector = selectorFunc(func(servers []Server, key []byte) (Server, error) {
			for _, s := range servers {
				if s.Address == string(key) {
					return s, nil
				}
			}
			return Server{}, ErrInvalidAddress
		})
	})
	ops := []MetaOp{
		{Key: []byte(a.Addr()), Noop: &MetaNoopOpts{}},
		{Key: []byte(b.Addr()), Noop: &MetaNoopOpts{}},
	}
	dst := make([]MetaResult, len(ops))
	batch, err := c.Meta().Prepare(ops, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })
	noError(t, batch.Run(t.Context()))
	want := []MetaResult{{Status: MetaStatusMN}, {Status: MetaStatusMN}}
	equal(t, want, dst)
	nodes := mustServers(t, c, 2)
	noError(t, c.SetServers(nodes[:1]))
	isErrorIs(t, batch.Run(t.Context()), ErrInvalidArgument)
	equal(t, want, dst)
	noError(t, c.SetServers(nodes))
	noError(t, batch.Run(t.Context()))
	equal(t, want, dst)
}

func TestPreparedMetaBatchPinUsesCanonicalEndpoint(t *testing.T) {
	srv := startFakeMemcached(t)
	// Use a real wire exchange without requiring IPv6 loopback on the test host.
	c := testClient(t, "[::1]:11211", func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Addr())
		}
	})
	pin := Server{Network: "tcp6", Address: "[0:0:0:0:0:0:0:1]:11211"}
	dst := make([]MetaResult, 1)
	batch, err := c.On(pin).Meta().Prepare([]MetaOp{{Key: []byte("k"), Get: &MetaGetOpts{}}}, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })
	noError(t, batch.Run(context.Background()))
	equal(t, MetaStatusEN, dst[0].Status)

	noError(t, c.SetServers([]Server{
		{Network: "tcp", Address: "[::1]:11211"},
		{Network: "tcp", Address: "[::2]:11211"},
	}))
	noError(t, batch.Run(context.Background()))
	equal(t, MetaStatusEN, dst[0].Status)
	noError(t, c.SetServers([]Server{{Network: "tcp", Address: "[::2]:11211"}}))
	isErrorIs(t, batch.Run(context.Background()), ErrInvalidAddress)
}

func TestPreparedMetaBatchSupportsLargeBatches(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	const count = 4096
	ops := make([]MetaOp, count)
	dst := make([]MetaResult, count)
	for i := range ops {
		ops[i] = MetaOp{Key: []byte("missing-" + strconv.Itoa(i)), Get: &MetaGetOpts{}}
	}
	batch, err := client.Meta().Prepare(ops, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })
	noError(t, batch.Run(context.Background()))
	for i := range dst {
		equal(t, MetaStatusEN, dst[i].Status)
	}
}

func TestPreparedMetaBatchRunValuesAndPersistentIndex(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	ops := make([]MetaOp, _metaPipelineIndexThreshold)
	ops[0] = MetaOp{Key: []byte("a"), Body: []byte("default-a"), Set: &MetaSetOpts{}}
	ops[1] = MetaOp{Key: []byte("b"), Set: &MetaSetOpts{}}
	for i := 2; i < len(ops); i++ {
		ops[i] = MetaOp{Key: []byte("missing-index-" + strconv.Itoa(i)), Get: &MetaGetOpts{}}
	}
	dst := make([]MetaResult, len(ops))
	batch, err := client.Meta().Prepare(ops, dst)
	noError(t, err)
	batch = requirePtr(t, batch)
	t.Cleanup(func() { noError(t, batch.Close()) })
	index := batch.groups[0].waves[0].index
	isTrue(t, index != nil)

	noError(t, batch.RunValues(ctx, [][]byte{[]byte("x"), []byte("dynamic-b-long")}))
	equal(t, []byte("x"), mustGet(ctx, t, client, []byte("a")).Value)
	equal(t, []byte("dynamic-b-long"), mustGet(ctx, t, client, []byte("b")).Value)
	same(t, index, batch.groups[0].waves[0].index)

	noError(t, batch.Run(ctx))
	equal(t, []byte("default-a"), mustGet(ctx, t, client, []byte("a")).Value)
	equal(t, 0, len(mustGet(ctx, t, client, []byte("b")).Value))
	same(t, index, batch.groups[0].waves[0].index)
}

func BenchmarkPreparedMetaBatchRefreshRoutes(b *testing.B) {
	a := startFakeMemcached(b)
	z := startFakeMemcached(b)
	client := testClient(b, a.Addr()+","+z.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = prefixPickBuilder{}
	})
	ops := make([]MetaOp, 64)
	dst := make([]MetaResult, len(ops))
	for i := range ops {
		prefix := byte('a')
		if i&1 != 0 {
			prefix = 'b'
		}
		key := append([]byte{prefix}, "-key-"...)
		key = strconv.AppendInt(key, int64(i), 10)
		ops[i] = MetaOp{Key: key, Get: &MetaGetOpts{}}
	}
	batch, err := client.Meta().Prepare(ops, dst)
	noError(b, err)
	if batch == nil {
		b.Fatal("nil prepared meta batch")
	}
	b.Cleanup(func() { noError(b, batch.Close()) })
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := batch.refreshRoutes(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPreparedMetaFailureDoesNotBecomeEmptySuccess(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.Selector = sessionPoolSelectorFunc(
			func(servers []Server, key []byte) (Server, error) {
				if string(key) == "a" || len(servers) == 1 {
					return servers[0], nil
				}
				return servers[1], nil
			},
		)
	})
	ctx := t.Context()
	servers := mustServers(t, c, 2)
	get := MetaGetOpts{Opaque: []byte("same"), Return: MetaGetReturn{Value: true}}
	ops := []MetaOp{{Key: []byte("a"), Get: &get}, {Key: []byte("b"), Get: &get}}
	dst := []MetaResult{{Status: MetaStatusNF}, {Status: MetaStatusEX}}

	// The same opaque works across nodes, but isn't valid for one pin.
	bad, err := c.On(servers[0]).Meta().Prepare(ops, dst)
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, bad)
	isErrorIs(t, bad.Run(ctx), ErrClosed)
	isErrorIs(t, bad.RunValues(ctx, nil), ErrClosed)
	equal(t, []MetaResult{{Status: MetaStatusNF}, {Status: MetaStatusEX}}, dst)

	batch, err := c.Meta().Prepare(ops, dst)
	noError(t, err)
	batch = requirePtr(t, batch)
	defer func() { noError(t, batch.Close()) }()
	noError(t, c.SetServers(servers[:1]))
	isErrorIs(t, batch.Run(ctx), ErrInvalidArgument)
	hasLen(t, batch.groups, 0) // failed route rebuild discarded the old groups
	isErrorIs(t, batch.RunValues(ctx, nil), ErrInvalidArgument)
	equal(t, []MetaResult{{Status: MetaStatusNF}, {Status: MetaStatusEX}}, dst)

	noError(t, c.SetServers(servers))
	noError(t, batch.Run(ctx))
	equal(t, MetaStatusEN, dst[0].Status)
	equal(t, MetaStatusEN, dst[1].Status)
}
