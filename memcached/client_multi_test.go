package memcached

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestStoreMultiDeleteMulti(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	m := c.Meta()

	storeDst := make([]MetaResult, 2)
	noError(t, m.StoreMulti(ctx, []Item{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
	}, storeDst))
	dst := make([]MetaResult, 2)
	noError(t, m.GetMulti(ctx, [][]byte{[]byte("a"), []byte("b")}, dst, MetaGetOpts{}))
	equal(t, MetaStatusVA, dst[0].Status)
	equal(t, []byte("1"), dst[0].Item.Value)
	equal(t, MetaStatusVA, dst[1].Status)

	storeDst = make([]MetaResult, 2)
	noError(t, m.StoreMulti(ctx, []Item{
		{Key: []byte("c"), Value: []byte("3")},
		{Key: []byte("d"), Value: []byte("4")},
	}, storeDst))
	equal(t, MetaStatusHD, storeDst[0].Status)
	equal(t, MetaStatusHD, storeDst[1].Status)

	delDst := make([]MetaResult, 2)
	noError(
		t,
		m.DeleteMulti(ctx, [][]byte{[]byte("a"), []byte("missing")}, delDst, DeleteMissModeIgnore),
	)
	var got GetResult
	noError(t, c.Get(ctx, []byte("a"), &got, GetOpts{}))
	isFalse(t, got.Found)
	noError(t, c.Get(ctx, []byte("b"), &got, GetOpts{}))
	isTrue(t, got.Found)

	err := m.DeleteMulti(
		ctx,
		[][]byte{[]byte("gone")},
		make([]MetaResult, 1),
		DeleteMissModeStrict,
	)
	isTrue(t, errors.Is(err, ErrNotFound))

	err = m.DeleteMulti(ctx, [][]byte{[]byte("gone")}, make([]MetaResult, 1), DeleteMissMode(0))
	isTrue(t, errors.Is(err, ErrInvalidArgument))
}

func TestStoreMultiPreservesPerItemCASAndTTL(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := t.Context()
	m := c.Meta()
	items := []Item{
		{Key: []byte("match"), Value: []byte("original")},
		{Key: []byte("conflict"), Value: []byte("original")},
	}
	dst := make([]MetaResult, len(items))
	noError(t, m.StoreMulti(ctx, items, dst))
	updated := []byte("updated")
	for i := range items {
		noError(t, m.Get(ctx, items[i].Key, &dst[i], MetaGetItem()))
		items[i].Mode = StoreModeCAS
		items[i].CAS = dst[i].Item.CAS
		items[i].Value = updated
	}
	items[0].TTL = ExptimeFromDuration(time.Minute)
	items[1].CAS++
	noError(t, m.StoreMulti(ctx, items, dst))
	equal(t, MetaStatusHD, dst[0].Status)
	equal(t, MetaStatusEX, dst[1].Status)
	noError(t, m.Get(ctx, items[0].Key, &dst[0], MetaGetItem()))
	equal(t, []byte("updated"), dst[0].Item.Value)
	isTrue(t, dst[0].Item.TTL > 0)
	equal(t, []byte("original"), mustGet(ctx, t, c, items[1].Key).Value)
}

func TestGetOrFill(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()

	var dst MetaResult
	fills := 0
	err := c.Meta().
		GetOrFill(ctx, []byte("gf"), func(_ context.Context, _ []byte) ([]byte, uint32, Exptime, error) {
			fills++
			return []byte("filled"), 9, ExptimeFromDuration(time.Minute), nil
		}, &dst, GetOrFillOpts{
			Vivify:  ExptimeFromDuration(time.Minute),
			Recache: 30 * time.Second,
		})
	noError(t, err)
	equal(t, 1, fills)
	var got GetResult
	noError(t, c.Get(ctx, []byte("gf"), &got, GetOpts{}))
	isTrue(t, got.Found)
	equal(t, []byte("filled"), got.Value)

	fills = 0
	err = c.Meta().
		GetOrFill(ctx, []byte("gf"), func(_ context.Context, _ []byte) ([]byte, uint32, Exptime, error) {
			fills++
			return []byte("again"), 0, ExptimeFromDuration(time.Minute), nil
		}, &dst, GetOrFillOpts{
			Vivify: ExptimeFromDuration(time.Minute),
		})
	noError(t, err)
	// Hit without win should not refill.
	equal(t, 0, fills)
	equal(t, MetaStatusVA, dst.Status)
	equal(t, "filled", string(dst.Item.Value))
}

func TestGetOrFillOwnsOverlappingAndEmptyValues(t *testing.T) {
	c := testClient(t, startFakeMemcached(t).Addr())
	buf := []byte("loaded")
	dst := MetaResult{Item: MetaItem{Value: buf[:0]}}
	for _, value := range [][]byte{buf[1:], buf[:0]} {
		fill := func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
			return value, 0, ExptimeNever, nil
		}
		want := string(value)
		noError(
			t,
			c.Meta().GetOrFill(t.Context(), []byte("key-"+want), fill, &dst, GetOrFillOpts{}),
		)
		equal(t, MetaStatusHD, dst.Status)
		equal(t, want, string(dst.Item.Value))
		isFalse(t, overlapsGetValue(dst.Item.Value, value))
	}
}

func TestGetOrFillFailedVivifyLeavesPlaceholder(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := t.Context()
	key := []byte("failed-vivify")
	fillErr := errors.New("load failed")
	var dst MetaResult
	isErrorIs(
		t,
		c.Meta().
			GetOrFill(ctx, key, func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
				return nil, 0, 0, fillErr
			}, &dst, GetOrFillOpts{Vivify: ExptimeFromDuration(time.Minute)}),
		fillErr,
	)
	isTrue(t, dst.Item.Won)
	cas := dst.Item.CAS
	noError(t, c.Meta().Get(ctx, key, &dst, MetaGetItem()))
	equal(t, MetaStatusVA, dst.Status)
	equal(t, 0, len(dst.Item.Value))
	equal(t, cas, dst.Item.CAS)
}

func TestGetOrFillUnusableCAS(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	srv.mu.Lock()
	srv.cas = ^uint64(0) // The next vivified entry gets CAS 0.
	srv.mu.Unlock()

	var dst MetaResult
	key := []byte("no-usable-cas")
	err := c.Meta().
		GetOrFill(t.Context(), key, func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
			t.Fatal("fill ran without a usable CAS")
			return nil, 0, 0, nil
		}, &dst, GetOrFillOpts{Vivify: ExptimeFromDuration(time.Minute)})
	isErrorIs(t, err, ErrMalformedResponse)
	isTrue(t, dst.Item.Won)
	equal(t, MetaStatusVA, dst.Status)
}

func TestGetOrFillCallbackFailureAndCASConflict(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := t.Context()
	fillErr := errors.New("load failed")
	opts := GetOrFillOpts{Vivify: ExptimeFromDuration(time.Minute)}
	loaded := []byte("loaded")
	newer := []byte("newer")
	stale := []byte("stale")
	for _, getOrFill := range []func(context.Context, []byte, FillFunc, *MetaResult, GetOrFillOpts) error{
		c.Meta().GetOrFill, c.On(mustServers(t, c, 1)[0]).Meta().GetOrFill,
	} {
		key := []byte(t.Name())
		noError(t, c.Store(ctx, Item{Key: key, Value: stale}))
		var dst MetaResult
		opts.Recache = time.Minute
		err := getOrFill(ctx, key, func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
			return nil, 0, 0, fillErr
		}, &dst, opts)
		isErrorIs(t, err, fillErr)
		isTrue(t, dst.Item.Won)
		equal(t, "stale", string(dst.Item.Value))
		equal(t, "stale", string(mustGet(ctx, t, c, key).Value))

		// Reset the recache state, then race the fill with a newer value.
		noError(t, c.Store(ctx, Item{Key: key, Value: stale}))
		noError(
			t,
			getOrFill(ctx, key, func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
				noError(t, c.Store(ctx, Item{Key: key, Value: newer}))
				return loaded, 0, ExptimeNever, nil
			}, &dst, opts),
		)
		isErrorIs(t, dst.Err(), ErrExists)
		hasLen(t, dst.Item.Value, 0)
		equal(t, "newer", string(mustGet(ctx, t, c, key).Value))
	}
}

func TestGetOrFillDoesNotApplyCASOnRemappedNode(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })
	other := testClient(t, b.Addr())
	ctx := t.Context()
	key := []byte("remapped")
	// Both fake servers independently issue the same first CAS.
	noError(t, other.Store(ctx, Item{Key: key, Value: []byte("other node")}))
	var dst MetaResult
	err := c.Meta().
		GetOrFill(ctx, key, func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
			noError(t, c.SetServers(other.Servers()))
			return []byte("loaded"), 0, ExptimeNever, nil
		}, &dst, GetOrFillOpts{Vivify: ExptimeFromDuration(time.Minute)})
	if err == nil {
		t.Fatal("write to retired node succeeded")
	}
	equal(t, []byte("other node"), mustGet(ctx, t, other, key).Value)
}

func TestNodeClientPinned(t *testing.T) {
	s1 := startFakeMemcached(t)
	s2 := startFakeMemcached(t)
	c := testClient(t, s1.Addr()+","+s2.Addr())
	ctx := context.Background()
	sv := mustServers(t, c, 2)
	hasLen(t, sv, 2)

	n := c.On(sv[0])
	noError(t, n.Store(ctx, Item{Key: []byte("pin"), Value: []byte("v")}))
	var got GetResult
	noError(t, n.Get(ctx, []byte("pin"), &got, GetOpts{}))
	isTrue(t, got.Found)
	equal(t, []byte("v"), got.Value)
	noError(t, n.Touch(ctx, []byte("pin"), ExptimeFromDuration(time.Minute), MutateOpts{}))
	noError(t, n.Delete(ctx, []byte("pin"), MutateOpts{}))
	noError(t, n.Get(ctx, []byte("pin"), &got, GetOpts{}))
	isFalse(t, got.Found)

	noError(t, n.Store(ctx, Item{Key: []byte("n"), Value: []byte("10")}))
	var inc, dec uint64
	noError(t, n.Incr(ctx, []byte("n"), 5, &inc, ArithmeticOpts{}))
	equal(t, uint64(15), inc)
	noError(t, n.Decr(ctx, []byte("n"), 3, &dec, ArithmeticOpts{}))
	equal(t, uint64(12), dec)

	var arith MetaResult
	noError(t, n.Meta().Arithmetic(ctx, []byte("n"), 1, &arith, MetaArithmeticOpts{
		Return: MetaArithmeticReturn{Value: true},
	}))
	equal(t, []byte("13"), arith.Item.Value)

	var noop MetaResult
	noError(t, n.Meta().Noop(ctx, &noop, MetaNoopOpts{}))
	equal(t, MetaStatusMN, noop.Status)

	d := n.Meta().Deferred(ctx)
	waitDef := d.Set([]byte("ndef"), []byte("1"), MetaSetOpts{})
	noError(t, d.Commit())
	rd, err := waitDef()
	noError(t, err)
	equal(t, MetaStatusHD, rd.Status)

	isErrorIs(
		t,
		c.On(Server{Address: "127.0.0.1:9"}).
			Store(ctx, Item{Key: []byte("x"), Value: []byte("y")}),
		ErrInvalidAddress,
	)
	isErrorIs(
		t,
		c.On(Server{Address: "127.0.0.1:9"}).Delete(ctx, []byte("x"), MutateOpts{}),
		ErrInvalidAddress,
	)
	var missing uint64
	isErrorIs(
		t,
		c.On(Server{Address: "127.0.0.1:9"}).Incr(ctx, []byte("x"), 1, &missing, ArithmeticOpts{}),
		ErrInvalidAddress,
	)
}

func TestApplyCacheLatencyTimeouts(t *testing.T) {
	var cfg Config
	cfg.ApplyCacheLatencyTimeouts()
	equal(t, 100*time.Millisecond, cfg.Transport.DialTimeout)
	equal(t, 100*time.Millisecond, cfg.Transport.ReadTimeout)
	equal(t, 100*time.Millisecond, cfg.Transport.WriteTimeout)
}

func TestApplyProductionDefaults(t *testing.T) {
	var cfg Config
	cfg.ApplyProductionDefaults()
	equal(t, DefaultFailover(), cfg.Failover)
	equal(t, 30*time.Minute, cfg.Pool.MaxLifetime)
	equal(t, 5*time.Minute, cfg.Pool.MaxIdleTime)
	equal(t, 30*time.Second, cfg.Pool.IdleHealthPing)
	prod := DefaultProduction()
	equal(t, cfg.Failover, prod.Failover)
	equal(t, cfg.Pool.MaxLifetime, prod.Pool.MaxLifetime)
	equal(t, cfg.Pool.MaxIdleTime, prod.Pool.MaxIdleTime)
	equal(t, cfg.Pool.IdleHealthPing, prod.Pool.IdleHealthPing)
}

func TestDeleteMultiStrictIgnoresStaleResultsOnPreflightError(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := t.Context()
	keys := [][]byte{[]byte("missing"), []byte("also-missing")}
	invalidKeys := [][]byte{keys[0], []byte("bad key")}
	for _, del := range []func(context.Context, [][]byte, []MetaResult, DeleteMissMode) error{
		c.Meta().DeleteMulti, c.On(mustServers(t, c, 1)[0]).Meta().DeleteMulti,
	} {
		dst := make([]MetaResult, len(keys))
		isErrorIs(t, del(ctx, keys, dst, DeleteMissModeStrict), ErrNotFound)
		equal(t, MetaStatusNF, dst[0].Status)
		equal(t, MetaStatusNF, dst[1].Status)

		err := del(ctx, invalidKeys, dst, DeleteMissModeStrict)
		isErrorIs(t, err, ErrInvalidKey)
		isTrue(t, !errors.Is(err, ErrNotFound))
		equal(t, MetaStatusNF, dst[0].Status)
		equal(t, MetaStatusNF, dst[1].Status)
	}
}

func TestMetaMultiEmptyChecksMembershipAndClose(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
	m := c.Meta()
	ctx := context.Background()
	var keys [][]byte
	var items []Item
	var ops []MetaOp
	var dst []MetaResult
	check := func(want error) {
		t.Helper()
		isErrorIs(t, m.StoreMulti(ctx, items, dst), want)
		isErrorIs(t, m.DeleteMulti(ctx, keys, dst, DeleteMissModeIgnore), want)
		isErrorIs(t, m.GetMulti(ctx, keys, dst, MetaGetOpts{}), want)
		isErrorIs(t, m.Batch(ctx, ops, dst), want)
		isErrorIs(t, m.Deferred(ctx).Commit(), want)
	}
	check(nil)
	noError(t, c.SetServers(nil))
	check(ErrInvalidAddress)
	noError(t, c.Close())
	check(ErrClosed)
}
