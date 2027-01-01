package memcached

import (
	"context"
	"testing"
)

func TestREL29RendezvousReorderPreservesSessionButRefreshesPreparedRoutes(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })
	ctx, key := t.Context(), []byte("rel29")
	before, _, err := c.routingSnapshot()
	noError(t, err)
	original := addrsToServers(before)
	reversed := []Server{original[1], original[0]}

	s, err := c.Session(ctx, key)
	noError(t, err)
	defer func() { noError(t, s.Close()) }()
	pool, err := c.SessionPool(ctx, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { noError(t, pool.Close()) }()
	var leased *Session
	noError(t, pool.Do(ctx, func(_ context.Context, session *Session) error {
		leased = session
		return nil
	}))

	item := Item{Key: key, Value: []byte("reordered")}
	text, err := c.Pipeline().Store(item, nil).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { noError(t, text.Close()) }()
	meta, err := c.Meta().
		Prepare([]MetaOp{{Key: key, Set: &MetaSetOpts{}, Body: item.Value}}, make([]MetaResult, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { noError(t, meta.Close()) }()
	oldIndex, oldVersion := text.p.routed[0], text.clusterVersion

	noError(t, c.SetServers(reversed))
	equal(t, reversed, c.Servers())
	equal(t, original, addrsToServers(before))
	equal(t, oldVersion+1, c.clusterVersion.Load())
	noError(t, s.RunPrepared(ctx, text))
	noError(t, meta.Run(ctx))
	equal(t, oldVersion+1, text.clusterVersion)
	equal(t, oldVersion+1, meta.clusterVersion)
	equal(t, 1-oldIndex, text.p.routed[0])
	equal(t, 1-oldIndex, meta.routed[0])
	noError(t, pool.Do(ctx, func(ctx context.Context, session *Session) error {
		same(t, leased, session)
		return session.Store(ctx, item)
	}))

	// Removing a different node still invalidates the session, even though
	// its pin is retained and still owns the key.
	noError(t, c.SetServers([]Server{s.Server()}))
	isErrorIs(t, s.Store(ctx, item), ErrInvalidAddress)
	noError(t, c.SetServers(reversed))
	isErrorIs(t, s.Store(ctx, item), ErrInvalidAddress)
}

func TestREL29CustomSelectorReorderInvalidatesSession(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.Selector = firstSelector{}
	})
	ctx, key := t.Context(), []byte("rel29")
	s, err := c.Session(ctx, key)
	noError(t, err)
	defer func() { noError(t, s.Close()) }()
	equal(t, a.Addr(), s.Server().Address)

	servers := mustServers(t, c, 2)
	noError(t, c.SetServers([]Server{servers[1], servers[0]}))
	isErrorIs(t, s.Store(ctx, Item{Key: key, Value: []byte("old pin")}), ErrInvalidAddress)
	fresh, err := c.Session(ctx, key)
	noError(t, err)
	defer func() { noError(t, fresh.Close()) }()
	equal(t, b.Addr(), fresh.Server().Address)
}

func TestREL29ReorderedSessionPinStillEjects(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
	})
	ctx, key := t.Context(), []byte("rel29")
	s, err := c.Session(ctx, key)
	noError(t, err)
	defer func() { noError(t, s.Close()) }()
	pool, err := c.SessionPool(ctx, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { noError(t, pool.Close()) }()

	servers := mustServers(t, c, 2)
	noError(t, c.SetServers([]Server{servers[1], servers[0]}))
	current, err := c.configuredServer(s.Server())
	noError(t, err)
	c.noteFailure(current)
	// No keys to route: pin validation alone must reject and release it.
	var emptyKeys [][]byte
	isErrorIs(t, s.GetMulti(ctx, emptyKeys, nil, GetOpts{}), ErrInvalidAddress)
	isErrorIs(t, s.GetMulti(ctx, emptyKeys, nil, GetOpts{}), ErrClosed)
	isErrorIs(t, pool.Do(ctx, func(context.Context, *Session) error {
		t.Error("leased a session on the ejected node")
		return nil
	}), ErrInvalidAddress)
}
