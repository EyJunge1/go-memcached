package memcached_test

import (
	"context"
	"fmt"
	"time"

	"github.com/EyJunge1/go-memcached/memcached"
)

func ExampleClient_Admin() {
	client, err := memcached.New(memcached.Config{
		Servers:    []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	ctx := context.Background()
	node := admin.On(servers[0])
	if err := node.SetLRUMode(ctx, memcached.LRUModeSegmented); err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := node.SetCacheMemLimit(ctx, 64, memcached.AdminOpts{}); err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := admin.All().SetVerbosity(ctx, 1, memcached.AdminOpts{}); err != nil {
		fmt.Println("error:", err)
	}
}

func ExampleAdminNode_FlushAll() {
	client, err := memcached.New(memcached.Config{
		Servers:       []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin:    true,
		AllowFlushAll: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	if err := admin.On(servers[0]).
		FlushAll(context.Background(), memcached.FlushAllOpts{}); err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleAdminBroadcast_FlushAll() {
	client, err := memcached.New(memcached.Config{
		Servers:       []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin:    true,
		AllowFlushAll: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := admin.All().FlushAll(context.Background(), memcached.FlushAllOpts{}); err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleAdminNode_Watch() {
	client, err := memcached.New(memcached.Config{
		Servers:    []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	stream, err := admin.On(servers[0]).Watch(ctx, memcached.WatchTopicFetchers)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for ev := range stream.Events {
		if ev.Err != nil {
			break
		}
		fmt.Println(ev.GID)
	}
	if err := stream.Close(); err != nil {
		fmt.Println("watch:", err)
	}
}

func ExampleAdminNode_StatsDetail() {
	client, err := memcached.New(memcached.Config{
		Servers:    []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	var got []memcached.Stat
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	err = admin.On(servers[0]).
		StatsDetail(context.Background(), memcached.StatsDetailModeDump, &got)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = got
}

func ExampleAdminNode_LRUCrawlerMetaDump() {
	client, err := memcached.New(memcached.Config{
		Servers:    []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	stream, err := admin.On(servers[0]).LRUCrawlerMetaDump(ctx, "all")
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for e := range stream.Entries {
		if e.Err != nil {
			break
		}
		fmt.Println(e.Fields["key"])
	}
	if err := stream.Close(); err != nil {
		fmt.Println("dump:", err)
	}
}

func ExampleAdminNode_StatsReset() {
	client, err := memcached.New(memcached.Config{
		Servers:    []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	if err := admin.On(servers[0]).ResetStats(context.Background()); err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleAdminNode_StatsSizes() {
	client, err := memcached.New(memcached.Config{
		Servers:    []memcached.Server{{Address: "localhost:11211"}},
		AllowAdmin: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	admin, err := client.Admin()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	var got []memcached.Stat
	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	if err := admin.On(servers[0]).StatsSizes(context.Background(), &got); err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = got
}
