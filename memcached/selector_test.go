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
	n2 := c.On(c.Servers()[1])
	var got GetResult
	noError(t, n2.Get(ctx, []byte("a"), &got, GetOpts{}))
	isFalse(t, got.Found)
	n1 := c.On(c.Servers()[0])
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
	noError(t, err)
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
	noError(t, err)
	equal(t, "127.0.0.1:11213", node.Address)
	// Let the first selector finish with the snapshot it already received.
	release <- struct{}{}
	r := <-old
	noError(t, r.err)
	equal(t, "127.0.0.1:11211", r.node.Address)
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
