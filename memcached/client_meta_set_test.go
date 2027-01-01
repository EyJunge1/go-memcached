package memcached

import (
	"context"
	"testing"
)

func TestMetaQuietStillReturnsExists(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())

	ctx := context.Background()
	_, err := doMetaSet(ctx, client, []byte("k"), []byte("v"), MetaSetOpts{})
	noError(t, err)

	cas := uint64(999)
	res, err := doMetaSet(
		ctx,
		client,
		[]byte("k"),
		[]byte("v2"),
		MetaSetOpts{Quiet: true, CompareCAS: &cas},
	)
	noError(t, err)
	isErrorIs(t, res.Err(), ErrExists)

	item, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Return: MetaGetReturn{Value: true}},
	)
	noError(t, err)
	equal(t, []byte("v"), item.Item.Value)
}

func TestMetaSetAdd(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())

	ctx := context.Background()
	_, err := doMetaSet(ctx, client, []byte("k"), []byte("v"), MetaSetOpts{Mode: MetaSetModeAdd})
	noError(t, err)
	res, err := doMetaSet(
		ctx,
		client,
		[]byte("k"),
		[]byte("v2"),
		MetaSetOpts{Mode: MetaSetModeAdd},
	)
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotStored)
}

func TestMetaMutateDestKeyContract(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Cluster.Namespace = "ns:"
	})
	ctx := context.Background()
	key := []byte("k")
	const storeWireKeyCap = 32
	wire := make([]byte, 0, storeWireKeyCap)
	var dst MetaResult
	dst.Item.WireKey = wire

	noError(t, client.Meta().Set(ctx, key, []byte("v"), &dst, MetaSetOpts{}))
	if dst.Item.Key != nil {
		t.Fatalf("Key without ReturnKey: %q", dst.Item.Key)
	}
	equal(t, 32, cap(dst.Item.WireKey))
	same(t, wire[:1], dst.Item.WireKey[:1])
	dst.Item.WireKey = append(dst.Item.WireKey, 'x')
	if dst.Item.Key != nil {
		t.Fatal("append on WireKey aliased Key")
	}

	if dst.Item.WireKey != nil {
		dst.Item.WireKey = dst.Item.WireKey[:0]
	}
	noError(
		t,
		client.Meta().
			Set(ctx, key, []byte("v2"), &dst, MetaSetOpts{Return: MetaSetReturn{Key: true}}),
	)
	equal(t, key, dst.Item.Key)
	if len(dst.Item.Key) > 0 && len(dst.Item.WireKey) > 0 && cap(dst.Item.WireKey) > 0 &&
		&dst.Item.Key[:1][0] == &dst.Item.WireKey[:1][0] &&
		len(dst.Item.Key) != len(dst.Item.WireKey) {
		t.Fatal("Key and WireKey share a buffer at different lengths")
	}

	const mutationWireKeyCap = 16
	var del MetaResult
	del.Item.WireKey = make([]byte, 0, mutationWireKeyCap)
	noError(t, client.Meta().Delete(ctx, key, &del, MetaDeleteOpts{}))
	if del.Item.Key != nil {
		t.Fatalf("Delete Key without ReturnKey: %q", del.Item.Key)
	}
	equal(t, 16, cap(del.Item.WireKey))

	mustStore(ctx, t, client, []byte("n"), []byte("1"))
	var arith MetaResult
	arith.Item.WireKey = make([]byte, 0, mutationWireKeyCap)
	noError(t, client.Meta().Arithmetic(ctx, []byte("n"), 1, &arith, MetaArithmeticOpts{}))
	if arith.Item.Key != nil {
		t.Fatalf("Arithmetic Key without ReturnKey: %q", arith.Item.Key)
	}
	equal(t, 16, cap(arith.Item.WireKey))
}

func TestMetaSetRejectsInjectedMode(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())

	_, err := doMetaSet(
		context.Background(),
		client,
		[]byte("k"),
		[]byte("v"),
		MetaSetOpts{Mode: MetaSetMode(255)},
	)
	isErrorIs(t, err, ErrInvalidArgument)
}
