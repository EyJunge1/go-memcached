package memcached

import (
	"context"
	"testing"
	"time"
)

type firstSelector struct{}

func (firstSelector) PickServers(servers []Server, _ []byte) (Server, error) {
	return servers[0], nil
}

func TestCustomServerSelector(t *testing.T) {
	s1 := startFakeMemcached(t)
	s2 := startFakeMemcached(t)
	c := mustNewClient(t, Config{
		Servers: []Server{{Address: s1.Addr()}, {Address: s2.Addr()}},
		Cluster: Cluster{Selector: firstSelector{}},
	})
	t.Cleanup(func() { _ = c.Close() })

	ctx := context.Background()
	for i := 0; i < 20; i++ {
		key := []byte{byte('a' + i%26)}
		noError(t, c.Store(ctx, Item{Key: key, Value: []byte("v")}))
	}
	// All keys on first server: second fake should be empty for gets via On.
	n2 := c.On(mustServers(t, c, 2)[1])
	var got GetResult
	noError(t, n2.Get(ctx, []byte("a"), &got, GetOpts{}))
	isFalse(t, got.Found)
	n1 := c.On(mustServers(t, c, 1)[0])
	noError(t, n1.Get(ctx, []byte("a"), &got, GetOpts{}))
	isTrue(t, got.Found)
}

func TestSelectorMembershipTransitions(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	d := startFakeMemcached(t)
	var s countingSelector
	c := testClient(t, a.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.Selector = &s
	})
	ctx := context.Background()
	quiet := MutateOpts{NoReply: true}
	noError(t, c.Delete(ctx, []byte("old"), quiet))
	equal(t, 0, s.calls)

	noError(t, c.SetServers([]Server{{Address: b.Addr()}, {Address: d.Addr()}}))
	node, err := c.pickClusterNode([]byte("new"))
	if err != nil {
		t.Fatal(err)
	}
	equal(t, b.Addr(), node.Address)
	noError(t, c.Touch(ctx, []byte("new"), Relative(time.Second), quiet))
	equal(t, 2, s.calls)

	noError(t, c.SetServers(nil))
	_, err = c.pickClusterNode([]byte("gone"))
	isErrorIs(t, err, ErrInvalidAddress)
	isErrorIs(t, c.Delete(ctx, []byte("gone"), quiet), ErrInvalidAddress)
	isErrorIs(t, c.Touch(ctx, []byte("gone"), Relative(time.Second), quiet), ErrInvalidAddress)
	equal(t, 2, s.calls)
}

type countingSelector struct{ calls int }

func (s *countingSelector) PickServers(servers []Server, _ []byte) (Server, error) {
	s.calls++
	return servers[0], nil
}

func TestRoutingSnapshotSurvivesMembershipSwap(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	c := testClient(t, "127.0.0.1:11211,127.0.0.1:11212", func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.Selector = blockingFirstSelector{entered: entered, release: release}
	})
	type result struct {
		node *addr
		err  error
	}
	old := make(chan result, 1)
	go func() {
		node, err := c.pickClusterNode([]byte("old"))
		old <- result{node, err}
	}()
	<-entered
	defer close(release)
	noError(t, c.SetServers([]Server{{Address: "127.0.0.1:11213"}}))
	node, err := c.pickClusterNode([]byte("new"))
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "127.0.0.1:11213", node.Address)
	// Let the first selector finish with the snapshot it already received.
	release <- struct{}{}
	r := <-old
	noError(t, r.err)
	equal(t, "127.0.0.1:11211", r.node.Address)
}

type selectorFunc func([]Server, []byte) (Server, error)

func (f selectorFunc) PickServers(servers []Server, key []byte) (Server, error) {
	return f(servers, key)
}

func TestCustomSelectorSnapshotsAndIndices(t *testing.T) {
	var snapshot []Server
	c := testClient(t, "127.0.0.1:11211,127.0.0.1:11212,127.0.0.1:11213", func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Cluster.Selector = selectorFunc(func(servers []Server, _ []byte) (Server, error) {
			snapshot = servers
			return servers[len(servers)-1], nil
		})
	})
	pick := func(wantIndex int, wantNode *addr) []Server {
		t.Helper()
		addrs, p, err := c.routingSnapshot()
		noError(t, err)
		i, picked, err := pickAddrIndex(p, c.liveAddrs(addrs), []byte("k"))
		noError(t, err)
		equal(t, wantIndex, i)
		same(t, wantNode, picked)
		return snapshot
	}
	original := mustClusterAddrs(t, c, 3)
	full := pick(2, original[2])
	same(t, &full[0], &pick(2, original[2])[0])
	c.noteFailure(original[1])
	filtered := pick(1, original[2])
	same(t, &filtered[0], &pick(1, original[2])[0])
	equal(t, []Server{full[0], full[2]}, filtered)

	c.noteSuccess(original[1])
	c.noteFailure(original[0])
	equal(t, full[1:], pick(1, original[2]))
	noError(t, c.SetServers([]Server{full[2], full[1]}))
	reordered := mustClusterAddrs(t, c, 2)
	equal(t, []Server{full[2], full[1]}, pick(1, reordered[1]))
	// Retained slices remain readable even when the cache and membership change.
	equal(t, addrsToServers(original), full)
	equal(t, []Server{full[0], full[2]}, filtered)
}

func TestCustomSelectorConcurrentFilteredSnapshots(t *testing.T) {
	a := []*addr{newAddr("tcp", "127.0.0.1:11211"), newAddr("tcp", "127.0.0.1:11212"), newAddr("tcp", "127.0.0.1:11213")}
	p := selectorBuilder{sel: firstSelector{}}.Build(a)
	for _, tc := range []struct {
		name string
		view []*addr
	}{
		{"first", []*addr{a[0], a[2]}},
		{"second", []*addr{a[1], a[2]}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			key := []byte("k")
			for range 1000 {
				i, node, err := pickAddrIndex(p, tc.view, key)
				noError(t, err)
				equal(t, 0, i)
				same(t, tc.view[0], node)
			}
		})
	}
}

func TestCustomSelectorIndexValidatesSelectedServer(t *testing.T) {
	a := []*addr{newAddr("tcp", "127.0.0.1:11211"), newAddr("tcp", "127.0.0.1:11212"), newAddr("tcp", "127.0.0.1:11213")}
	p := selectorBuilder{sel: selectorFunc(func(_ []Server, _ []byte) (Server, error) {
		return Server{Network: "tcp4", Address: "127.0.0.1:011212"}, nil
	})}.Build(a)
	i, node, err := pickAddrIndex(p, a, nil)
	noError(t, err)
	equal(t, 1, i)
	same(t, a[1], node)
	_, _, err = pickAddrIndex(p, []*addr{a[0], a[2]}, nil)
	isErrorIs(t, err, ErrInvalidAddress)
}

func TestCustomSelectorIndexedPicksDoNotAllocatePerKey(t *testing.T) {
	a := []*addr{newAddr("tcp", "127.0.0.1:11211"), newAddr("tcp", "127.0.0.1:11212"), newAddr("tcp", "127.0.0.1:11213")}
	p := selectorBuilder{sel: firstSelector{}}.Build(a)
	filtered := []*addr{a[1], a[2]}
	key := make([]byte, 250)
	for _, view := range [][]*addr{a, filtered} {
		allocs := testing.AllocsPerRun(1000, func() {
			i, node, err := pickAddrIndex(p, view, key)
			if err != nil || i != 0 || node != view[0] {
				t.Fatalf("pick = %d, %v, %v", i, node, err)
			}
		})
		equal(t, float64(0), allocs)
	}
}

func BenchmarkCustomSelectorIndexedPick(b *testing.B) {
	addrs := []*addr{
		newAddr("tcp", "127.0.0.1:11211"),
		newAddr("tcp", "127.0.0.1:11212"),
		newAddr("tcp", "127.0.0.1:11213"),
	}
	p := selectorBuilder{sel: firstSelector{}}.Build(addrs)
	for _, tc := range []struct {
		name  string
		addrs []*addr
	}{
		{"full", addrs},
		{"filtered", []*addr{addrs[1], addrs[2]}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			key := make([]byte, 250)
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := pickAddrIndex(p, tc.addrs, key); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type blockingFirstSelector struct {
	entered chan<- struct{}
	release <-chan struct{}
}

func (s blockingFirstSelector) PickServers(servers []Server, _ []byte) (Server, error) {
	close(s.entered)
	<-s.release
	return servers[0], nil
}
