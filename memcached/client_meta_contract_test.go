package memcached

import (
	"context"
	"errors"
	"testing"
)

type metaContractClient interface {
	Get(context.Context, []byte, *MetaResult, MetaGet) error
	Debug(context.Context, []byte, *MetaItemDebug, MetaDebug) error
	Batch(context.Context, []MetaOp, []MetaResult) error
	GetMulti(context.Context, [][]byte, []MetaResult, MetaGet) error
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
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		check := func(ctx context.Context, want error) {
			t.Helper()
			key := []byte("key")
			get := MetaResult{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}
			debug := MetaItemDebug{Status: MetaStatusME, Key: []byte("old key"), CAS: 42}
			isErrorIs(t, m.Get(ctx, key, nil, MetaGet{}), want)
			isErrorIs(t, m.Debug(ctx, key, nil, MetaDebug{}), want)
			isErrorIs(t, m.Get(ctx, []byte("bad key"), &get, MetaGet{}), want)
			isErrorIs(t, m.Debug(ctx, []byte("bad key"), &debug, MetaDebug{}), want)
			isErrorIs(t, m.Get(ctx, key, &get, MetaGet{}), want)
			isErrorIs(t, m.Debug(ctx, key, &debug, MetaDebug{}), want)
			equal(t, MetaResult{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}, get)
			equal(t, MetaItemDebug{Status: MetaStatusME, Key: []byte("old key"), CAS: 42}, debug)
		}
		check(ctx, context.Canceled)
		noError(t, c.Close())
		check(ctx, ErrClosed)
		check(t.Context(), ErrClosed)
	})
}

func TestMetaContractBatchPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		dst := []MetaResult{{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}}
		isErrorIs(t, m.Batch(ctx, nil, dst), context.Canceled)
		isErrorIs(t, m.Batch(ctx, nil, nil), context.Canceled)
		isErrorIs(t, m.Batch(t.Context(), nil, dst), ErrInvalidArgument)
		noError(t, m.Batch(t.Context(), nil, nil))
		equal(t, []MetaResult{{Status: MetaStatusVA, Item: MetaItem{Value: []byte("old value")}}}, dst)
		noError(t, c.Close())
		isErrorIs(t, m.Batch(ctx, nil, dst), ErrClosed)
	})
}

func TestMetaContractMultiPreflight(t *testing.T) {
	testMetaContractClients(t, func(t *testing.T, c *Client, m metaContractClient) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		keys := [][]byte{[]byte("key")}
		items := []Item{{Key: keys[0], Value: []byte("value")}}
		dst := []MetaResult{{Status: MetaStatusNF, Item: MetaItem{Value: []byte("old buffer")}}}

		isErrorIs(t, m.GetMulti(ctx, nil, dst, MetaGet{}), context.Canceled)
		isErrorIs(t, m.StoreMulti(ctx, nil, dst), context.Canceled)
		isErrorIs(t, m.DeleteMulti(ctx, nil, dst, DeleteMissStrict), context.Canceled)
		isErrorIs(t, m.StoreMulti(ctx, []Item{{Key: keys[0], Mode: StoreMode(99)}}, dst), context.Canceled)
		isErrorIs(t, m.DeleteMulti(ctx, keys, dst, 0), context.Canceled)
		isErrorIs(t, m.DeleteMulti(t.Context(), nil, nil, 0), ErrInvalidArgument)

		isErrorIs(t, m.GetMulti(ctx, keys, dst, MetaGet{}), context.Canceled)
		isErrorIs(t, m.StoreMulti(ctx, items, dst), context.Canceled)
		err := m.DeleteMulti(ctx, keys, dst, DeleteMissStrict)
		isErrorIs(t, err, context.Canceled)
		if errors.Is(err, ErrNotFound) {
			t.Fatalf("DeleteMulti joined a stale miss: %v", err)
		}
		equal(t, []MetaResult{{Status: MetaStatusNF, Item: MetaItem{Value: []byte("old buffer")}}}, dst)

		checkEmpty := func(want error) {
			t.Helper()
			isErrorIs(t, m.GetMulti(ctx, nil, nil, MetaGet{}), want)
			isErrorIs(t, m.StoreMulti(ctx, nil, nil), want)
			isErrorIs(t, m.DeleteMulti(ctx, nil, nil, DeleteMissStrict), want)
		}
		checkEmpty(context.Canceled)
		noError(t, c.SetServers(nil))
		checkEmpty(ErrInvalidAddress)
		noError(t, c.Close())
		checkEmpty(ErrClosed)
	})
}
