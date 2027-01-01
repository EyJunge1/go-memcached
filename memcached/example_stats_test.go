package memcached_test

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/EyJunge1/go-memcached/memcached"
)

func ExampleClient_Stats() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var got []memcached.Stat
	err = client.Stats(context.Background(), &got, "items")
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = got
}

func ExampleNodeClient_Stats() {
	const first, second = "localhost:11211", "localhost:11212"
	client, err := memcached.NewFromAddrs(first, second)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	node := client.On(memcached.Server{Address: second})
	ctx := context.Background()
	var stats []memcached.Stat
	if err := node.Stats(ctx, &stats, "items"); err != nil {
		fmt.Println("error:", err)
		return
	}
	var version []byte
	if err := node.Version(ctx, &version); err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Printf("%s: %s (%d stats)\n", node.Server().Address, version, len(stats))
}

func ExampleClient_StatsAll() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var all []memcached.NodeStats
	err = client.StatsAll(context.Background(), &all)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for _, ns := range all {
		_ = ns.Server
		_ = ns.Stats
	}
}

func ExampleClient_Version() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var ver []byte
	err = client.Version(context.Background(), &ver)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(string(ver))
}

func ExampleClient_VersionAll() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var all []memcached.NodeVersion
	err = client.VersionAll(context.Background(), &all)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for _, nv := range all {
		_ = nv.Server
		_ = nv.Version
	}
}

func ExampleTransport_TLS() {
	cfg := memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
		Transport: memcached.Transport{
			TLS: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "localhost"},
		},
	}
	client, err := memcached.New(cfg)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
}
