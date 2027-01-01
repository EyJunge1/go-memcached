package memcached

import (
	"context"
	"strconv"
	"testing"
	"time"
)

func TestMetaGetCheckCASAndPipeline(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())

	ctx := context.Background()
	_, err := doMetaSet(
		ctx,
		client,
		[]byte("k"),
		[]byte("v"),
		MetaSetOpts{Return: MetaSetReturn{CAS: true}},
	)
	noError(t, err)
	item, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Return: MetaGetReturn{CAS: true, Value: true}},
	)
	noError(t, err)
	cas := item.Item.CAS
	matched, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Return: MetaGetReturn{Value: true}, CompareCAS: &cas},
	)
	noError(t, err)
	isTrue(t, matched.Item.CASMatched)
	isNil(t, matched.Item.Value)

	noValue, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{CompareCAS: &cas, Return: MetaGetReturn{NoValue: true}},
	)
	noError(t, err)
	isFalse(t, noValue.Item.CASMatched)

	wrong := cas + 1
	changed, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Return: MetaGetReturn{Value: true}, CompareCAS: &wrong},
	)
	noError(t, err)
	equal(t, []byte("v"), changed.Item.Value)
	isFalse(t, changed.Item.CASMatched)

	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("a"), Value: []byte("1")}))
	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("b"), Value: []byte("2")}))
	items, err := doMetaPipeline(ctx, client, []MetaOp{
		{Key: []byte("a"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
		{Key: []byte("b"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
	})
	noError(t, err)
	equal(t, 2, len(items))
	equal(t, []byte("1"), items[0].Item.Value)
	equal(t, []byte("2"), items[1].Item.Value)

	piped, err := doMetaPipeline(ctx, client, []MetaOp{
		{
			Key: []byte("k"),
			Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}, CompareCAS: &cas},
		},
	})
	noError(t, err)
	hasLen(t, piped, 1)
	isTrue(t, piped[0].Item.CASMatched)
	isNil(t, piped[0].Item.Value)
}

func TestMetaPipelineReusesValueCap(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("a"), []byte("v"))
	mustStore(ctx, t, client, []byte("b"), []byte("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"))

	const valueCap = 32
	buf := make([]byte, 0, valueCap)
	dst := []MetaResult{{Item: MetaItem{Value: buf}}}
	ops := []MetaOp{{Key: []byte("a"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}}}
	noError(t, client.Meta().Batch(ctx, ops, dst))
	noError(t, dst[0].Err())
	equal(t, []byte("v"), dst[0].Item.Value)
	equal(t, valueCap, cap(dst[0].Item.Value))
	same(t, buf[:1], dst[0].Item.Value[:1])

	ops[0].Key = []byte("b")
	noError(t, client.Meta().Batch(ctx, ops, dst))
	noError(t, dst[0].Err())
	equal(t, []byte("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), dst[0].Item.Value)
	equal(t, valueCap, cap(dst[0].Item.Value))
	same(t, buf[:1], dst[0].Item.Value[:1])
}

func TestMetaPipelineOpaqueKeep(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	const opaqueCap = 16
	dst := []MetaResult{{Item: MetaItem{Opaque: make([]byte, 0, opaqueCap)}}}
	noError(
		t,
		client.Meta().
			Batch(context.Background(), []MetaOp{{Key: []byte("missing"), Get: &MetaGetOpts{}}}, dst),
	)
	equal(t, MetaStatusEN, dst[0].Status)
	equal(t, opaqueCap, cap(dst[0].Item.Opaque))
}

func TestMetaPipelineGetHitWithoutValueIsHD(t *testing.T) {
	// Quiet mg without v used to synthesize EN for hits (PRT-01). Without q the
	// server returns HD and the slot must stay a hit.
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	noError(t, client.Store(ctx, Item{Key: []byte("hit"), Value: []byte("v")}))

	dst := make([]MetaResult, 1)
	noError(
		t,
		client.Meta().
			Batch(ctx, []MetaOp{{Key: []byte("hit"), Get: &MetaGetOpts{Return: MetaGetReturn{NoValue: true}}}}, dst),
	)
	equal(t, MetaStatusHD, dst[0].Status)
	noError(t, dst[0].Err())
}

func TestMetaPipelineGetHitWithoutValueIsHDSharedStreams(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	ctx := context.Background()
	noError(t, client.Store(ctx, Item{Key: []byte("hit"), Value: []byte("v")}))

	dst := make([]MetaResult, 1)
	noError(
		t,
		client.Meta().
			Batch(ctx, []MetaOp{{Key: []byte("hit"), Get: &MetaGetOpts{Return: MetaGetReturn{NoValue: true}}}}, dst),
	)
	equal(t, MetaStatusHD, dst[0].Status)
	noError(t, dst[0].Err())
}

func TestMetaPipelineRejectsInvalidOp(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	_, err := doMetaPipeline(ctx, client, []MetaOp{{Key: []byte("k")}})
	isErrorIs(t, err, ErrInvalidArgument)
	_, err = doMetaPipeline(
		ctx,
		client,
		[]MetaOp{{Key: []byte("k"), Get: &MetaGetOpts{}, Set: &MetaSetOpts{}}},
	)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaPipelineArithmetic(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("n"), []byte("10"))

	got, err := doMetaPipeline(ctx, client, []MetaOp{
		{
			Key:        []byte("n"),
			Delta:      3,
			Arithmetic: &MetaArithmeticOpts{Return: MetaArithmeticReturn{Value: true}},
		},
	})
	noError(t, err)
	hasLen(t, got, 1)
	equal(t, []byte("13"), got[0].Item.Value)
	equal(t, []byte("0"), got[0].Item.Opaque)
	equal(t, []byte("13"), mustGet(ctx, t, client, []byte("n")).Value)
}

func TestMetaPipelineAcrossNodes(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = prefixPickBuilder{}
	})
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("a-one"), []byte("1"))
	mustStore(ctx, t, client, []byte("b-two"), []byte("2"))

	got, err := doMetaPipeline(ctx, client, []MetaOp{
		{Key: []byte("a-one"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
		{Key: []byte("b-two"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
	})
	noError(t, err)
	hasLen(t, got, 2)
	equal(t, []byte("1"), got[0].Item.Value)
	equal(t, []byte("2"), got[1].Item.Value)
}

func TestMetaPipelineLargeUsesIndexedOpaqueMatching(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	const count = 64
	ops := make([]MetaOp, count)
	dst := make([]MetaResult, count)
	for i := range ops {
		key := []byte("key-" + strconv.Itoa(i))
		mustStore(ctx, t, client, key, key)
		ops[i] = MetaOp{
			Key: key,
			Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}},
		}
	}

	noError(t, client.Meta().Batch(ctx, ops, dst))
	for i := range dst {
		equal(t, []byte("key-"+strconv.Itoa(i)), dst[i].Item.Value)
	}
}

func TestMetaPipelineIndexRejectsDuplicateOpaque(t *testing.T) {
	group := make([]preparedMetaOp, _metaPipelineIndexThreshold)
	for i := range group {
		group[i] = preparedMetaOp{hasTok: true, tokNum: uint64(i)}
	}
	group[len(group)-1].tokNum = 0

	_, err := buildMetaPipelineIndex(group)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaPipelineIndexMatchesNumericAndStringOpaque(t *testing.T) {
	group := make([]preparedMetaOp, _metaPipelineIndexThreshold)
	for i := range group {
		group[i] = preparedMetaOp{idx: i, hasTok: true, tokNum: uint64(i)}
	}
	group[3].tok = "custom"
	index, err := buildMetaPipelineIndex(group)
	noError(t, err)
	defer putMetaPipelineIndex(index)

	pos, ok := matchMetaPipelineOpaque([]byte("HD O5\r\n"), group, index)
	isTrue(t, ok)
	equal(t, 5, pos)
	pos, ok = matchMetaPipelineOpaque([]byte("HD Ocustom\r\n"), group, index)
	isTrue(t, ok)
	equal(t, 3, pos)
}

func TestMetaPipelineEmptyAndCanceled(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())

	got, err := doMetaPipeline(context.Background(), client, nil)
	noError(t, err)
	hasLen(t, got, 0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = doMetaPipeline(ctx, client, []MetaOp{{Key: []byte("k"), Get: &MetaGetOpts{}}})
	isErrorIs(t, err, context.Canceled)
}

func TestMetaValueAliasCheckingSparse(t *testing.T) {
	dst := make([]MetaResult, 4096)
	const valueCap = 1
	dst[0].Item.Value = make([]byte, 0, valueCap)
	dst[len(dst)-1].Item.Value = make([]byte, 0, valueCap)
	noError(t, rejectAliasedMetaValues(dst))
	if !_raceEnabled {
		equal(
			t,
			float64(0),
			testing.AllocsPerRun(100, func() { _ = rejectAliasedMetaValues(dst) }),
		)
	}
	dst[len(dst)-1].Item.Value = dst[0].Item.Value
	isErrorIs(t, rejectAliasedMetaValues(dst), ErrInvalidArgument)
}

func TestMetaPipelineRejectsOverlappingDestinations(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	buf := []byte("0123456789abcdef")
	ops := []MetaOp{
		{Key: []byte("a"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true, Key: true}}},
		{Key: []byte("b"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
	}
	for _, batch := range []func(context.Context, []MetaOp, []MetaResult) error{
		c.Meta().Batch, c.On(mustServers(t, c, 1)[0]).Meta().Batch,
	} {
		for _, slot := range []int{0, 1} {
			for other := range 3 {
				dst := []MetaResult{{Status: MetaStatusHD}, {Status: MetaStatusNF}}
				dst[0].Item.Value = buf[:0:8]
				item := &dst[slot].Item
				fields := []*[]byte{&item.Key, &item.WireKey, &item.Opaque}
				*fields[other] = buf[4:4:12]
				isErrorIs(t, batch(t.Context(), ops, dst), ErrInvalidArgument)
				equal(t, MetaStatusHD, dst[0].Status)
				equal(t, MetaStatusNF, dst[1].Status)
				equal(t, "0123456789abcdef", string(buf))
			}
		}
	}
}

func TestMetaDestinationRangesAllowAdjacentCapacity(t *testing.T) {
	// Exercise both the stack path and the larger sort path, in reverse order.
	for _, n := range []int{32, 96} {
		buf := make([]byte, n*4)
		dst := make([]MetaResult, n)
		for i := range dst {
			start := (n - 1 - i) * 4
			dst[i].Item.Value = buf[start : start : start+4]
		}
		noError(t, rejectAliasedMetaValues(dst))
		if n == 32 && !_raceEnabled {
			equal(
				t,
				float64(0),
				testing.AllocsPerRun(100, func() { _ = rejectAliasedMetaValues(dst) }),
			)
		}
		dst[n-1].Item.Value = buf[:0:5]
		isErrorIs(t, rejectAliasedMetaValues(dst), ErrInvalidArgument)
	}
}

func TestMetaPipelineKeyArenaSnapshotsAcrossGrowth(t *testing.T) {
	key := []byte("a")
	arena := make([]byte, 0, len(key))
	const firstIndex, secondIndex = 0, 1
	g := MetaGetValue()
	first, err := encodeMetaPipelineOpWithKeys(nil, MetaOp{Key: key, Get: &g}, firstIndex, &arena)
	noError(t, err)
	defer putBuilderBox(first.lineBox)
	second, err := encodeMetaPipelineOpWithKeys(
		nil,
		MetaOp{Key: []byte("second"), Get: &g},
		secondIndex,
		&arena,
	)
	noError(t, err)
	defer putBuilderBox(second.lineBox)
	key[0] = 'z'
	equal(t, "a", string(first.key))
	equal(t, "second", string(second.key))
}

func TestMetaPipelineValidateRejects(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	init := uint64(1)

	tests := []struct {
		name string
		op   MetaOp
	}{
		{
			name: "autovivify-set",
			op: MetaOp{
				Key:  []byte("k"),
				Body: []byte("v"),
				Set:  &MetaSetOpts{Vivify: new(ExptimeFromDuration(time.Second))},
			},
		},
		{
			name: "md-ttl",
			op: MetaOp{
				Key:    []byte("k"),
				Delete: &MetaDeleteOpts{TTL: new(ExptimeFromDuration(time.Second))},
			},
		},
		{
			name: "ma-j",
			op:   MetaOp{Key: []byte("k"), Arithmetic: &MetaArithmeticOpts{Initial: &init}},
		},
		{
			name: "hints",
			op:   MetaOp{Key: []byte("k"), Get: &MetaGetOpts{ProxyHint: "bad token"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := doMetaPipeline(ctx, client, []MetaOp{tt.op})
			isErrorIs(t, err, ErrInvalidArgument)
		})
	}
}
