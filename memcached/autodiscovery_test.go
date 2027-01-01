package memcached

import (
	"bufio"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseAutoDiscoveryConfig(t *testing.T) {
	// The ElastiCache documentation example, including the LF followed by CRLF.
	const body = "CONFIG cluster 0 136\r\n" +
		"12\n" +
		"myCluster.pc4ldq.0001.use1.cache.amazonaws.com|10.82.235.120|11211 myCluster.pc4ldq.0002.use1.cache.amazonaws.com|10.80.249.27|11211\n\r\n" +
		"END\r\n"
	r := bufio.NewReader(strings.NewReader(body + "NEXT\r\n"))
	cfg, err := parseAutoDiscoveryConfig(r)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConfigID != 12 {
		t.Fatalf("ConfigID=%d", cfg.ConfigID)
	}
	if len(cfg.Nodes) != 2 {
		t.Fatalf("nodes=%d", len(cfg.Nodes))
	}
	if cfg.Nodes[0].Host != "10.82.235.120" || cfg.Nodes[0].Port != 11211 {
		t.Fatalf("node0=%+v", cfg.Nodes[0])
	}
	if cfg.Nodes[1].Host != "10.80.249.27" || cfg.Nodes[1].Port != 11211 {
		t.Fatalf("node1=%+v", cfg.Nodes[1])
	}
	next, err := r.ReadString('\n')
	noError(t, err)
	equal(t, "NEXT\r\n", next)
}

func TestParseAutoDiscoveryConfigHostnameFallback(t *testing.T) {
	for _, payload := range []string{"1\r\nonlyhost||11211", "1\r\nonlyhost||11211\r\n"} {
		cfg, err := parseAutoDiscoveryConfig(
			bufio.NewReader(strings.NewReader(fakeDiscoveryFrame(payload))),
		)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Nodes) != 1 || cfg.Nodes[0].Host != "onlyhost" {
			t.Fatalf("nodes=%+v", cfg.Nodes)
		}
	}
}

func TestNewRejectsAutoDiscoveryWithoutRefresh(t *testing.T) {
	_, err := New(Config{
		Servers:         []Server{{Address: "127.0.0.1:11211"}},
		AllowSetServers: true,
		Cluster:         Cluster{AutoDiscovery: true},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestNewRejectsAutoDiscoveryRefreshUnderOneSecond(t *testing.T) {
	_, err := New(Config{
		Servers:         []Server{{Address: "127.0.0.1:11211"}},
		AllowSetServers: true,
		Cluster: Cluster{
			AutoDiscovery:   true,
			ResolverRefresh: 500 * time.Millisecond,
		},
	})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("got %v", err)
	}
}

func TestNewAutoDiscoverySetsResolver(t *testing.T) {
	disc := startFakeDiscovery(t)
	node := startFakeMemcached(t)
	disc.setConfig(1, []string{node.Addr()})

	c, err := New(Config{
		Servers:         []Server{{Address: "127.0.0.1:1"}}, // seed replaced by eager resolve
		AllowSetServers: true,
		Cluster: Cluster{
			AutoDiscovery:   true,
			ResolverRefresh: time.Hour,
			ResolveSpec:     disc.Addr(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, ok := c.rt.resolver.(*autoDiscoveryResolver); !ok {
		t.Fatalf("resolver=%T", c.rt.resolver)
	}
	sv := c.Servers()
	if len(sv) != 1 || sv[0].Address != node.Addr() {
		t.Fatalf("servers=%v want %s", sv, node.Addr())
	}
	if err := c.ResolverErr(); err != nil {
		t.Fatalf("ResolverErr=%v", err)
	}
}

func TestAutoDiscoveryEagerResolveKeepsSeedOnFailure(t *testing.T) {
	seed := startFakeMemcached(t)
	c, err := New(Config{
		Servers:         []Server{{Address: seed.Addr()}},
		AllowSetServers: true,
		Cluster: Cluster{
			AutoDiscovery:   true,
			ResolverRefresh: time.Hour,
			ResolveSpec:     "127.0.0.1:1", // nothing listening
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	sv := c.Servers()
	if len(sv) != 1 || sv[0].Address != seed.Addr() {
		t.Fatalf("seed not kept: %v", sv)
	}
	if c.ResolverErr() == nil {
		t.Fatal("expected ResolverErr after failed eager resolve")
	}
}

func TestAutoDiscoveryConfigIDCommitsOnlyAfterApply(t *testing.T) {
	disc := startFakeDiscovery(t)
	n1 := startFakeMemcached(t)
	disc.setConfig(1, []string{n1.Addr()})

	rt := &runtime{dialTimeout: time.Second, readTimeout: time.Second}
	ms := newAutoDiscoveryResolver(disc.Addr(), rt)
	defer ms.closeConn()
	addrs, err := ms.Resolve(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(addrs) != 1 {
		t.Fatalf("addrs=%d", len(addrs))
	}
	if ms.configID.Load() != 0 {
		t.Fatalf("configID committed early: %d", ms.configID.Load())
	}
	ms.clearPending()
	if ms.configID.Load() != 0 {
		t.Fatal("clearPending should not commit")
	}
	// Retry same ConfigID after rollback still returns pending (ID not committed).
	addrs, err = ms.Resolve(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	ms.commitPending()
	if ms.configID.Load() != 1 {
		t.Fatalf("configID=%d after commit", ms.configID.Load())
	}
	_ = addrs
}

func TestParseAutoDiscoveryConfigBounds(t *testing.T) {
	const trailerWithCRLF = "\n\r\nEND"
	const trailerWithoutCRLF = "\nEND"
	const payload = "1\nh|127.0.0.1|11211\n"
	const bodyAndTrailer = payload + "\r\nEND\r\n"
	wire := fakeDiscoveryFrame(payload)
	for name, wire := range map[string]string{
		"oversized line":       strings.Repeat("x", _protocolLineLimit) + "\n",
		"unterminated END":     strings.TrimSuffix(wire, "\r\n"),
		"unterminated node":    "CONFIG cluster 0 20\r\n1\nh|127.0.0.1|11211",
		"response budget":      strings.Repeat("\r\n", _autoDiscoveryResponseLimit/2-1) + wire,
		"declared size":        "CONFIG cluster 0 999999999\r\n",
		"declared too short":   "CONFIG cluster 0 19\r\n" + bodyAndTrailer,
		"declared too long":    "CONFIG cluster 0 21\r\n" + bodyAndTrailer + "X",
		"counts trailer CRLF":  "CONFIG cluster 0 22\r\n" + bodyAndTrailer,
		"missing trailer CRLF": strings.Replace(wire, trailerWithCRLF, trailerWithoutCRLF, 1),
		"extra line in body":   fakeDiscoveryFrame(payload + "\n"),
		"repeated body":        strings.TrimSuffix(wire, "END\r\n") + wire,
		"oversized node line":  fakeDiscoveryFrame("1\n" + strings.Repeat("x", _protocolLineLimit) + "\n"),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseAutoDiscoveryConfig(bufio.NewReader(strings.NewReader(wire)))
			isErrorIs(t, err, ErrMalformedResponse)
			if len(err.Error()) > 256 {
				t.Fatalf("error has %d bytes", len(err.Error()))
			}
		})
	}
}
