package memcached

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNodeClientStatsAndVersion(t *testing.T) {
	first, dials := startCmdServer(t, func([]string) string { return "ERROR\r\n" })
	second, _ := startCmdServer(t, func(fields []string) string {
		if len(fields) == 2 && fields[0] == "stats" && fields[1] == "items" {
			return "STAT count 42\r\nEND\r\n"
		}
		if len(fields) == 1 && fields[0] == "version" {
			return "VERSION second\r\n"
		}
		return "SERVER_ERROR broken\r\n"
	})
	c := testClient(t, first+","+second)
	n := c.On(Server{Address: second})
	var stats []Stat
	var version []byte
	noError(t, n.Stats(t.Context(), &stats, "items"))
	noError(t, n.Version(t.Context(), &version))
	equal(t, []Stat{{Name: []byte("count"), Value: []byte("42")}}, stats)
	equal(t, "second", string(version))
	isErrorIs(t, n.Stats(t.Context(), &stats), ErrServerError)
	equal(t, 0, len(stats))
	equal(t, int32(0), dials.Load())
}

func TestNodeClientStatsAndVersionPreflight(t *testing.T) {
	addr, dials := startCmdServer(t, func([]string) string { return "ERROR\r\n" })
	c := testClient(t, addr)
	n := c.On(Server{Address: addr})
	ctx := t.Context()
	stats := []Stat{{Name: []byte("keep")}}
	version := []byte("keep")
	check := func(ctx context.Context, node *NodeClient, want error) {
		t.Helper()
		isErrorIs(t, node.Stats(ctx, &stats), want)
		isErrorIs(t, node.Version(ctx, &version), want)
	}
	check(ctx, nil, ErrClosed)
	check(ctx, c.On(Server{Address: "missing:11211"}), ErrInvalidAddress)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	check(canceled, n, context.Canceled)
	isErrorIs(t, n.Stats(ctx, nil), ErrInvalidArgument)
	isErrorIs(t, n.Version(ctx, nil), ErrInvalidArgument)
	for _, arg := range []string{"sizes", "reset"} {
		isErrorIs(t, n.Stats(ctx, &stats, arg), ErrAdminNotEnabled)
	}
	for _, arg := range []string{"cachedump", "detail", "bad token"} {
		isErrorIs(t, n.Stats(ctx, &stats, arg), ErrInvalidArgument)
	}
	noError(t, c.Close())
	check(ctx, n, ErrClosed)
	equal(t, []Stat{{Name: []byte("keep")}}, stats)
	equal(t, "keep", string(version))
	equal(t, int32(0), dials.Load())
}

func TestNodeClientSessionAndPool(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	n := c.On(Server{Address: srv.Addr()})
	session, err := n.Session(ctx)
	noError(t, err)
	equal(t, srv.Addr(), session.Server().Address)
	noError(t, session.Store(ctx, Item{Key: []byte("pin-s"), Value: []byte("v")}))
	noError(t, session.Close())

	pool, err := n.SessionPool(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, srv.Addr(), pool.Server().Address)
	equal(t, 2, pool.Size())
	noError(t, pool.Do(ctx, func(ctx context.Context, s *Session) error {
		return s.Store(ctx, Item{Key: []byte("pin-p"), Value: []byte("w")})
	}))
	noError(t, pool.Close())
}

func TestNodeClientGetStoreMulti(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	srvServer := Server{Address: srv.Addr()}
	n := c.On(srvServer)

	noError(t, n.Store(ctx, Item{Key: []byte("nk"), Value: []byte("v")}))
	dst := make([]GetResult, 1)
	noError(t, n.GetMulti(ctx, [][]byte{[]byte("nk")}, dst, GetOpts{}))
	isTrue(t, dst[0].Found)
	equal(t, []byte("v"), dst[0].Value)

	storeDst := make([]MetaResult, 2)
	noError(t, n.Meta().StoreMulti(ctx, []Item{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
	}, storeDst))
	mdst := make([]MetaResult, 2)
	noError(t, n.Meta().GetMulti(ctx, [][]byte{[]byte("a"), []byte("b")}, mdst, MetaGetOpts{}))
	equal(t, MetaStatusVA, mdst[0].Status)
	equal(t, MetaStatusVA, mdst[1].Status)

	noError(
		t,
		n.Meta().
			DeleteMulti(ctx, [][]byte{[]byte("a"), []byte("b")}, make([]MetaResult, 2), DeleteMissModeIgnore),
	)
}

func TestNodeMetaClientOps(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	meta := c.On(Server{Address: srv.Addr()}).Meta()

	var setDst MetaResult
	noError(t, meta.Set(ctx, []byte("nm-k"), []byte("v1"), &setDst, MetaSetOpts{}))
	equal(t, MetaStatusHD, setDst.Status)

	var storeDst MetaResult
	noError(t, meta.Store(ctx, Item{Key: []byte("nm-s"), Value: []byte("sv")}, &storeDst))
	equal(t, MetaStatusHD, storeDst.Status)

	var getDst MetaResult
	noError(t, meta.Get(ctx, []byte("nm-k"), &getDst, MetaGetValue()))
	equal(t, MetaStatusVA, getDst.Status)
	equal(t, []byte("v1"), getDst.Item.Value)

	var one MetaResult
	noError(t, meta.Get(ctx, []byte("nm-s"), &one, MetaGetValue()))
	equal(t, MetaStatusVA, one.Status)
	equal(t, []byte("sv"), one.Item.Value)

	var dbg MetaItemDebug
	noError(t, meta.Debug(ctx, []byte("nm-k"), &dbg, MetaDebugOpts{}))

	fills := 0
	var fillDst MetaResult
	noError(t, meta.GetOrFill(ctx, []byte("nm-fill"),
		func(context.Context, []byte) ([]byte, uint32, Exptime, error) {
			fills++
			return []byte("filled"), 1, ExptimeFromDuration(time.Minute), nil
		}, &fillDst, GetOrFillOpts{Vivify: ExptimeFromDuration(time.Minute)}))
	equal(t, 1, fills)

	var delDst MetaResult
	noError(t, meta.Delete(ctx, []byte("nm-k"), &delDst, MetaDeleteOpts{}))
	equal(t, MetaStatusHD, delDst.Status)

	// Closed / unbound node meta returns ErrClosed.
	isErrorIs(
		t,
		(*NodeMetaClient)(nil).Get(ctx, []byte("x"), &MetaResult{}, MetaGetOpts{}),
		ErrClosed,
	)
	isErrorIs(
		t,
		(&NodeMetaClient{}).Set(ctx, []byte("x"), []byte("y"), &MetaResult{}, MetaSetOpts{}),
		ErrClosed,
	)
	isErrorIs(
		t,
		(&NodeMetaClient{}).Delete(ctx, []byte("x"), &MetaResult{}, MetaDeleteOpts{}),
		ErrClosed,
	)
	isErrorIs(
		t,
		(&NodeMetaClient{}).Debug(ctx, []byte("x"), &MetaItemDebug{}, MetaDebugOpts{}),
		ErrClosed,
	)
}

func TestNodeMetaPreparePinsNode(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr())
	ctx := context.Background()
	pin := Server{Address: a.Addr()}
	ops := []MetaOp{
		{Key: []byte("pin-a"), Body: []byte("1"), Set: &MetaSetOpts{}},
		{Key: []byte("pin-b"), Body: []byte("2"), Set: &MetaSetOpts{}},
		{Key: []byte("pin-a"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
	}
	dst := make([]MetaResult, len(ops))
	batch, err := client.On(pin).Meta().Prepare(ops, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })

	noError(t, batch.Run(ctx))
	equal(t, MetaStatusHD, dst[0].Status)
	equal(t, MetaStatusHD, dst[1].Status)
	equal(t, MetaStatusVA, dst[2].Status)
	equal(t, []byte("1"), dst[2].Item.Value)

	// All keys land on the pinned node even when hashing would fan out.
	var got GetResult
	noError(t, client.On(pin).Get(ctx, []byte("pin-a"), &got, GetOpts{}))
	equal(t, []byte("1"), got.Value)
	noError(t, client.On(pin).Get(ctx, []byte("pin-b"), &got, GetOpts{}))
	equal(t, []byte("2"), got.Value)
}

func TestAdminRefreshCertsWire(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
	})
	admin, err := c.Admin()
	noError(t, err)
	// Fake server may not implement refresh_certs; accept OK or protocol ERROR.
	err = admin.On(Server{Address: srv.Addr()}).RefreshCerts(context.Background())
	if err != nil && !errors.Is(err, ErrNonexistentCommand) && !errors.Is(err, ErrCommandError) {
		t.Fatalf("unexpected refresh_certs error: %v", err)
	}
}
