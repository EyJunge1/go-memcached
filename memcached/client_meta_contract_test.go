package memcached

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

type metaContractClient interface {
	Get(context.Context, []byte, *MetaResult, MetaGetOpts) error
	Debug(context.Context, []byte, *MetaItemDebug, MetaDebugOpts) error
	Set(context.Context, []byte, []byte, *MetaResult, MetaSetOpts) error
	Store(context.Context, Item, *MetaResult) error
	Delete(context.Context, []byte, *MetaResult, MetaDeleteOpts) error
	Arithmetic(context.Context, []byte, uint64, *MetaResult, MetaArithmeticOpts) error
	Noop(context.Context, *MetaResult, MetaNoopOpts) error
	GetOrFill(context.Context, []byte, FillFunc, *MetaResult, GetOrFillOpts) error
	Prepare([]MetaOp, []MetaResult) (*PreparedMetaBatch, error)
	Batch(context.Context, []MetaOp, []MetaResult) error
	GetMulti(context.Context, [][]byte, []MetaResult, MetaGetOpts) error
	StoreMulti(context.Context, []Item, []MetaResult) error
	DeleteMulti(context.Context, [][]byte, []MetaResult, DeleteMissMode) error
}

func testMetaContractClients(t *testing.T, run func(*testing.T, *Client, metaContractClient)) {
	t.Helper()
	for _, name := range []string{"routed", "pinned"} {
		t.Run(name, func(t *testing.T) {
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
			var m metaContractClient = c.Meta()
			if name == "pinned" {
				m = c.On(c.Servers()[0]).Meta()
			}
			run(t, c, m)
		})
	}
}

func TestMetaContractGetAndDebugPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		check := func(ctx context.Context, want error) {
			t.Helper()
			key := []byte("key")
			get := MetaResult{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}
			debug := MetaItemDebug{Status: MetaStatusME, Key: []byte("old key"), CAS: 42}
			isErrorIs(t, m.Get(ctx, key, nil, MetaGetOpts{}), want)
			isErrorIs(t, m.Debug(ctx, key, nil, MetaDebugOpts{}), want)
			isErrorIs(t, m.Get(ctx, []byte("bad key"), &get, MetaGetOpts{}), want)
			isErrorIs(t, m.Debug(ctx, []byte("bad key"), &debug, MetaDebugOpts{}), want)
			isErrorIs(t, m.Get(ctx, key, &get, MetaGetOpts{}), want)
			isErrorIs(t, m.Debug(ctx, key, &debug, MetaDebugOpts{}), want)
			equal(
				t,
				MetaResult{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}},
				get,
			)
			equal(t, MetaItemDebug{Status: MetaStatusME, Key: []byte("old key"), CAS: 42}, debug)
		}
		check(ctx, context.Canceled)
		noError(t, c.Close())
		check(ctx, ErrClosed)
		check(t.Context(), ErrClosed)
	})
}

func TestMetaContractMutationAndFillPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		t.Helper()
		const delta = 1
		key, value := []byte("key"), []byte("value")
		badItem := Item{Key: key, Value: value, Mode: StoreMode(99)}
		goodItem := Item{Key: key, Value: value}
		fill := func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
			t.Fatal("fill ran despite preflight failure")
			return nil, 0, 0, nil
		}
		stale := func() MetaResult {
			return MetaResult{
				Status: MetaStatusVA,
				Item:   MetaItem{Value: []byte("old value"), CAS: 42},
			}
		}
		dst := stale()
		invalid := []func(context.Context) error{
			func(ctx context.Context) error { return m.Set(ctx, key, value, nil, MetaSetOpts{}) },
			func(ctx context.Context) error { return m.Set(ctx, key, value, &dst, MetaSetOpts{Mode: 'X'}) },
			func(ctx context.Context) error { return m.Store(ctx, goodItem, nil) },
			func(ctx context.Context) error { return m.Store(ctx, badItem, &dst) },
			func(ctx context.Context) error { return m.Delete(ctx, key, nil, MetaDeleteOpts{}) },
			func(ctx context.Context) error {
				return m.Delete(ctx, key, &dst, MetaDeleteOpts{Opaque: []byte("bad token")})
			},
			func(ctx context.Context) error { return m.Arithmetic(ctx, key, delta, nil, MetaArithmeticOpts{}) },
			func(ctx context.Context) error {
				return m.Arithmetic(ctx, key, delta, &dst, MetaArithmeticOpts{Mode: 'X'})
			},
			func(ctx context.Context) error { return m.Noop(ctx, nil, MetaNoopOpts{}) },
			func(ctx context.Context) error { return m.Noop(ctx, &dst, MetaNoopOpts{ProxyHint: "bad hint"}) },
			func(ctx context.Context) error { return m.GetOrFill(ctx, key, fill, nil, GetOrFillOpts{}) },
			func(ctx context.Context) error { return m.GetOrFill(ctx, key, nil, &dst, GetOrFillOpts{}) },
		}
		valid := []func(context.Context) error{
			func(ctx context.Context) error { return m.Set(ctx, key, value, &dst, MetaSetOpts{}) },
			func(ctx context.Context) error { return m.Store(ctx, goodItem, &dst) },
			func(ctx context.Context) error { return m.Delete(ctx, key, &dst, MetaDeleteOpts{}) },
			func(ctx context.Context) error { return m.Arithmetic(ctx, key, delta, &dst, MetaArithmeticOpts{}) },
			func(ctx context.Context) error { return m.Noop(ctx, &dst, MetaNoopOpts{}) },
			func(ctx context.Context) error { return m.GetOrFill(ctx, key, fill, &dst, GetOrFillOpts{}) },
		}
		check := func(t *testing.T, ctx context.Context, want error, calls []func(context.Context) error) {
			t.Helper()
			for i, call := range calls {
				t.Run(fmt.Sprint(i), func(t *testing.T) {
					isErrorIs(t, call(ctx), want)
					equal(t, stale(), dst)
				})
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		t.Run(
			"live-invalid",
			func(t *testing.T) { check(t, t.Context(), ErrInvalidArgument, invalid) },
		)
		t.Run(
			"canceled",
			func(t *testing.T) { check(t, ctx, context.Canceled, append(invalid, valid...)) },
		)
		noError(t, c.Close())
		t.Run(
			"closed",
			func(t *testing.T) { check(t, t.Context(), ErrClosed, append(invalid, valid...)) },
		)
		t.Run(
			"closed-and-canceled",
			func(t *testing.T) { check(t, ctx, ErrClosed, append(invalid, valid...)) },
		)
	})
}

func TestMetaGetReturnDefaults(t *testing.T) {
	c := testClient(t, startFakeMemcached(t).Addr())
	ctx := t.Context()
	key := []byte("hit")
	keys := [][]byte{key, []byte("missing")}
	mustStore(ctx, t, c, key, []byte("body"))
	var item MetaResult
	noError(t, c.Meta().Get(ctx, key, &item, MetaGetItem()))
	cas := item.Item.CAS
	servers := c.Servers()
	if len(servers) != 1 {
		t.Fatalf("expected one server, got %d", len(servers))
	}
	for _, m := range []metaContractClient{c.Meta(), c.On(servers[0]).Meta()} {
		var single MetaResult
		dst := make([]MetaResult, len(keys))
		for _, tc := range []struct {
			get     MetaGetOpts
			status  MetaStatus
			body    string
			matched bool
		}{
			{MetaGetOpts{}, MetaStatusVA, "body", false},
			{MetaGetOpts{Return: MetaGetReturn{NoValue: true}}, MetaStatusHD, "", false},
			{MetaGetOpts{Return: MetaGetReturn{CAS: true}}, MetaStatusHD, "", false},
			{MetaGetOpts{Return: MetaGetReturn{CAS: true, Value: true}}, MetaStatusVA, "body", false},
			{MetaGetOpts{CompareCAS: &cas, Quiet: true}, MetaStatusHD, "", true},
			{MetaGetOpts{CompareCAS: &cas, Return: MetaGetReturn{NoValue: true}}, MetaStatusHD, "", false},
		} {
			noError(t, m.Get(ctx, key, &single, tc.get))
			noError(t, m.GetMulti(ctx, keys, dst, tc.get))
			equal(t, MetaStatusEN, dst[1].Status)
			for _, got := range []MetaResult{single, dst[0]} {
				equal(t, tc.status, got.Status)
				equal(t, tc.body, string(got.Item.Value))
				equal(t, tc.matched, got.Item.CASMatched)
				if tc.get.Return.CAS {
					equal(t, cas, got.Item.CAS)
				}
			}
		}
		bad := MetaGetOpts{Return: MetaGetReturn{Value: true, NoValue: true}}
		isErrorIs(t, m.Get(ctx, key, &single, bad), ErrInvalidArgument)
		isErrorIs(t, m.GetMulti(ctx, keys, dst, bad), ErrInvalidArgument)
	}
}

func TestMetaContractMutationAndFillResults(t *testing.T) {
	fillValue := []byte("filled")
	wantSum := []byte("13")
	addValue := []byte("12")
	initial := []byte("10")
	key := []byte("key")
	staleResult := func() MetaResult { return MetaResult{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}} }
	for _, name := range []string{"routed", "pinned"} {
		t.Run(name, func(t *testing.T) {
			c := testClient(t, startFakeMemcached(t).Addr())
			var m metaContractClient = c.Meta()
			if name == "pinned" {
				m = c.On(c.Servers()[0]).Meta()
			}
			ctx := t.Context()
			filled := append([]byte(nil), fillValue...)
			dst := staleResult()
			noError(t, m.Store(ctx, Item{Key: key, Value: initial, NoReply: true}, &dst))
			equal(t, MetaStatusHD, dst.Status)
			hasLen(t, dst.Item.Value, 0)
			noError(t, m.Set(ctx, key, addValue, &dst, MetaSetOpts{Mode: MetaSetModeAdd}))
			isErrorIs(t, dst.Err(), ErrNotStored)
			noError(
				t,
				m.Arithmetic(
					ctx,
					key,
					3,
					&dst,
					MetaArithmeticOpts{Return: MetaArithmeticReturn{Value: true}},
				),
			)
			equal(t, MetaStatusVA, dst.Status)
			equal(t, wantSum, dst.Item.Value)
			noError(t, m.Delete(ctx, key, &dst, MetaDeleteOpts{}))
			equal(t, MetaStatusHD, dst.Status)
			noError(t, m.Delete(ctx, key, &dst, MetaDeleteOpts{}))
			isErrorIs(t, dst.Err(), ErrNotFound)
			noError(t, m.Noop(ctx, &dst, MetaNoopOpts{}))
			equal(t, MetaStatusMN, dst.Status)
			noError(
				t,
				m.GetOrFill(
					ctx,
					key,
					func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
						return filled, 0, ExptimeNever, nil
					},
					&dst,
					GetOrFillOpts{},
				),
			)
			equal(t, MetaStatusHD, dst.Status)
			filled[0] = 'X'
			equal(t, "filled", string(dst.Item.Value))
			var stored MetaResult
			noError(t, m.Get(ctx, key, &stored, MetaGetItem()))
			equal(t, "filled", string(stored.Item.Value))
			isTrue(t, dst.Item.CAS != 0)
			equal(t, stored.Item.CAS, dst.Item.CAS)
		})
	}
}

func TestMetaContractFillPreservesGetWhenNodeIsRetired(t *testing.T) {
	filled := []byte("filled")
	key := []byte("key")
	for _, name := range []string{"routed", "pinned"} {
		t.Run(name, func(t *testing.T) {
			c := testClient(
				t,
				startFakeMemcached(t).Addr(),
				func(cfg *Config) { cfg.AllowSetServers = true },
			)
			var m metaContractClient = c.Meta()
			nodes := c.Servers()
			if name == "pinned" {
				m = c.On(nodes[0]).Meta()
			}
			var dst MetaResult
			err := m.GetOrFill(
				t.Context(),
				key,
				func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
					noError(t, c.SetServers(nil))
					noError(t, c.SetServers(nodes))
					return filled, 0, ExptimeNever, nil
				},
				&dst,
				GetOrFillOpts{},
			)
			isErrorIs(t, err, ErrInvalidAddress)
			isTrue(t, dst.Item.Won)
		})
	}
}

func TestMetaContractBatchPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var ops []MetaOp
		var emptyDst []MetaResult
		dst := []MetaResult{{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}}
		isErrorIs(t, m.Batch(ctx, ops, dst), context.Canceled)
		isErrorIs(t, m.Batch(ctx, ops, emptyDst), context.Canceled)
		isErrorIs(t, m.Batch(t.Context(), ops, dst), ErrInvalidArgument)
		noError(t, m.Batch(t.Context(), ops, emptyDst))
		equal(
			t,
			[]MetaResult{{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}},
			dst,
		)
		noError(t, c.Close())
		isErrorIs(t, m.Batch(ctx, ops, dst), ErrClosed)
	})
}

func TestMetaContractMultiPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var emptyKeys [][]byte
		var emptyItems []Item
		var emptyDst []MetaResult
		const invalidMode DeleteMissMode = 0
		keys := [][]byte{[]byte("key")}
		items := []Item{{Key: keys[0], Value: []byte("value")}}
		dst := []MetaResult{{Status: MetaStatusNF, Item: MetaItem{Value: []byte("old buffer")}}}

		isErrorIs(t, m.GetMulti(ctx, emptyKeys, dst, MetaGetOpts{}), context.Canceled)
		isErrorIs(t, m.StoreMulti(ctx, emptyItems, dst), context.Canceled)
		isErrorIs(t, m.DeleteMulti(ctx, emptyKeys, dst, DeleteMissModeStrict), context.Canceled)
		isErrorIs(
			t,
			m.StoreMulti(ctx, []Item{{Key: keys[0], Mode: StoreMode(99)}}, dst),
			context.Canceled,
		)
		isErrorIs(t, m.DeleteMulti(ctx, keys, dst, invalidMode), context.Canceled)
		isErrorIs(
			t,
			m.DeleteMulti(t.Context(), emptyKeys, emptyDst, invalidMode),
			ErrInvalidArgument,
		)

		isErrorIs(t, m.GetMulti(ctx, keys, dst, MetaGetOpts{}), context.Canceled)
		isErrorIs(t, m.StoreMulti(ctx, items, dst), context.Canceled)
		err := m.DeleteMulti(ctx, keys, dst, DeleteMissModeStrict)
		isErrorIs(t, err, context.Canceled)
		if errors.Is(err, ErrNotFound) {
			t.Fatalf("DeleteMulti joined a stale miss: %v", err)
		}
		equal(
			t,
			[]MetaResult{{Status: MetaStatusNF, Item: MetaItem{Value: []byte("old buffer")}}},
			dst,
		)

		checkEmpty := func(want error) {
			t.Helper()
			isErrorIs(t, m.GetMulti(ctx, emptyKeys, emptyDst, MetaGetOpts{}), want)
			isErrorIs(t, m.StoreMulti(ctx, emptyItems, emptyDst), want)
			isErrorIs(t, m.DeleteMulti(ctx, emptyKeys, emptyDst, DeleteMissModeStrict), want)
		}
		checkEmpty(context.Canceled)
		noError(t, c.SetServers(nil))
		checkEmpty(ErrInvalidAddress)
		noError(t, c.Close())
		checkEmpty(ErrClosed)
	})
}
