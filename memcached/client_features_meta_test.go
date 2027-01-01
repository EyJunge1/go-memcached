package memcached

import (
	"context"
	"testing"
	"time"
)

func TestMetaSingleCommandStatusCodes(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()

	res, err := doMetaGet(ctx, client, []byte("missing"), MetaGetOpts{})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotFound)
	equal(t, MetaStatusEN, res.Status)

	_, err = doMetaSet(ctx, client, []byte("k"), []byte("v"), MetaSetOpts{})
	noError(t, err)
	res, err = doMetaSet(ctx, client, []byte("k"), []byte("v2"), MetaSetOpts{Mode: MetaSetModeAdd})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotStored)
	equal(t, MetaStatusNS, res.Status)

	hit, err := doMetaGet(ctx, client, []byte("k"), MetaGetOpts{Return: MetaGetReturn{CAS: true}})
	noError(t, err)
	cas := hit.Item.CAS
	wrong := cas + 1
	res, err = doMetaSet(ctx, client, []byte("k"), []byte("v3"), MetaSetOpts{CompareCAS: &wrong})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrExists)
	equal(t, MetaStatusEX, res.Status)

	res, err = doMetaDelete(ctx, client, []byte("nope"), MetaDeleteOpts{})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotFound)
	equal(t, MetaStatusNF, res.Status)
}

func TestMetaHintsRejectWhitespace(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	_, err := doMetaGet(
		context.Background(),
		client,
		[]byte("k"),
		MetaGetOpts{ProxyHint: "bad token"},
	)
	isErrorIs(t, err, ErrInvalidArgument)
	_, err = doMetaNoop(context.Background(), client, MetaNoopOpts{ProxyPath: "x y"})
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaNoopStatusAndProxyHints(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	res, err := doMetaNoop(context.Background(), client, MetaNoopOpts{})
	noError(t, err)
	equal(t, MetaStatusMN, res.Status)

	res, err = doMetaNoop(
		context.Background(),
		client,
		MetaNoopOpts{ProxyHint: "hint", ProxyPath: "/path"},
	)
	noError(t, err)
	equal(t, MetaStatusMN, res.Status)
	srv.mu.Lock()
	cmd := srv.lastCmd
	srv.mu.Unlock()
	contains(t, cmd, "Phint")
	contains(t, cmd, "L/path")
}

func TestMetaNoopUsesFirstLiveNodeUnlessPinned(t *testing.T) {
	seen := make(chan string, 1)
	first, _ := startCmdServer(t, func(_ []string) string {
		seen <- "first"
		return "MN\r\n"
	})
	last, _ := startCmdServer(t, func(_ []string) string {
		seen <- "last"
		return "MN\r\n"
	})
	c := testClient(t, first+","+last, func(cfg *Config) {
		cfg.Cluster.Selector = selectorFunc(func(servers []Server, _ []byte) (Server, error) {
			return servers[len(servers)-1], nil
		})
	})
	var dst MetaResult
	noError(t, c.Meta().Noop(t.Context(), &dst, MetaNoopOpts{}))
	equal(t, MetaStatusMN, dst.Status)
	equal(t, "first", <-seen)

	noError(t, c.On(mustServers(t, c, 2)[1]).Meta().Noop(t.Context(), &dst, MetaNoopOpts{}))
	equal(t, MetaStatusMN, dst.Status)
	equal(t, "last", <-seen)
}

func TestMetaDebugStatus(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()

	item, err := doMetaDebug(ctx, client, []byte("missing"), MetaDebugOpts{})
	noError(t, err)
	isErrorIs(t, item.Err(), ErrNotFound)
	equal(t, MetaStatusEN, item.Status)

	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")}))
	item, err = doMetaDebug(ctx, client, []byte("k"), MetaDebugOpts{})
	noError(t, err)
	equal(t, MetaStatusME, item.Status)

	bin := []byte("bin-key")
	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: bin, Value: []byte("v")}))
	item, err = doMetaDebug(ctx, client, bin, MetaDebugOpts{BinaryKey: true})
	noError(t, err)
	equal(t, bin, item.Key)
	isTrue(t, item.KeyBase64)
	equal(t, base64Encode(bin), item.WireKey)
}

func TestMetaDebugDestContract(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Cluster.Namespace = "ns:"
	})
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("k"), []byte("v"))

	const wireKeyCapacity = 32
	wire := make([]byte, 0, wireKeyCapacity)
	dst := MetaItemDebug{WireKey: wire}
	noError(t, client.Meta().Debug(ctx, []byte("k"), &dst, MetaDebugOpts{}))
	equal(t, MetaStatusME, dst.Status)
	equal(t, []byte("k"), dst.Key)
	equal(t, []byte("ns:k"), dst.WireKey)
	equal(t, 32, cap(dst.WireKey))
	same(t, wire[:1], dst.WireKey[:1])
	if sameByteArray(dst.Key, dst.WireKey) {
		t.Fatal("Key aliases WireKey")
	}

	isErrorIs(t, client.Meta().Debug(ctx, []byte("k"), nil, MetaDebugOpts{}), ErrInvalidArgument)
}

func TestMetaGetRecacheWindow(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	_, err := doMetaGet(ctx, client, []byte("k"), MetaGetOpts{Recache: -time.Second})
	isErrorIs(t, err, ErrInvalidArgument)

	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")}))
	_, err = doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Recache: 31 * 24 * time.Hour, Return: MetaGetReturn{Value: true}},
	)
	noError(t, err)
	srv.mu.Lock()
	cmd := srv.lastCmd
	srv.mu.Unlock()
	contains(t, cmd, "R2678400")

	_, err = doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Recache: 5 * time.Second, Return: MetaGetReturn{Value: true}},
	)
	noError(t, err)
	srv.mu.Lock()
	cmd = srv.lastCmd
	srv.mu.Unlock()
	contains(t, cmd, "R5")
}

func TestMetaArithmeticQuietReturnValueIsRejected(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("n"), Value: []byte("10")}))
	_, err := doMetaArith(
		ctx,
		client,
		[]byte("n"),
		1,
		MetaArithmeticOpts{Quiet: true, Return: MetaArithmeticReturn{Value: true}},
	)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaDeleteMissAndQuietNS(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	res, err := doMetaDelete(ctx, client, []byte("missing"), MetaDeleteOpts{})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotFound)
	res, err = doMetaDelete(ctx, client, []byte("missing"), MetaDeleteOpts{Quiet: true})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotFound)

	_, err = doMetaSet(ctx, client, []byte("k"), []byte("v"), MetaSetOpts{})
	noError(t, err)
	res, err = doMetaSet(
		ctx,
		client,
		[]byte("k"),
		[]byte("v2"),
		MetaSetOpts{Quiet: true, Mode: MetaSetModeAdd},
	)
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotStored)

	res, err = doMetaArith(ctx, client, []byte("nope"), 1, MetaArithmeticOpts{})
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotFound)
}

func TestMetaGetMissKeepsENFlags(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	res, err := doMetaGet(
		context.Background(),
		client,
		[]byte("missing"),
		MetaGetOpts{Return: MetaGetReturn{Key: true}},
	)
	noError(t, err)
	isErrorIs(t, res.Err(), ErrNotFound)
	equal(t, MetaStatusEN, res.Status)
}

func TestMetaDeleteInvalidateTTL(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("k"), []byte("v"))
	cas := uint64(1)
	newCAS := uint64(2)

	_, err := doMetaDelete(ctx, client, []byte("k"), MetaDeleteOpts{
		Invalidate: true,
		TTL:        new(ExptimeFromDuration(5 * time.Second)),
		CompareCAS: &cas,
		NewCAS:     &newCAS,
	})
	noError(t, err)
	waitLastCmdHasToken(t, srv, "I")
	waitLastCmdHasToken(t, srv, "T5")
	waitLastCmdHasToken(t, srv, "C1")
	waitLastCmdHasToken(t, srv, "E2")

	got, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Return: MetaGetReturn{Value: true}},
	)
	noError(t, err)
	equal(t, []byte("v"), got.Item.Value)
	isTrue(t, got.Item.Stale)
}

func TestMetaDeleteRemoveValueOnlyWire(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("k"), []byte("v"))

	_, err := doMetaDelete(ctx, client, []byte("k"), MetaDeleteOpts{RemoveValueOnly: true})
	noError(t, err)
	waitLastCmdHasToken(t, srv, "x")
}

func TestMetaSetVivifyAppend(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	ctx := context.Background()
	mustStore(ctx, t, client, []byte("k"), []byte("v"))

	_, err := doMetaSet(ctx, client, []byte("k"), []byte("x"), MetaSetOpts{
		Mode:   MetaSetModeAppend,
		Vivify: new(ExptimeFromDuration(time.Second)),
	})
	noError(t, err)
	waitLastCmdHasToken(t, srv, "MA")
	waitLastCmdHasToken(t, srv, "N1")
}
