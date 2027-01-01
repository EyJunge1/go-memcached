package memcached_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/EyJunge1/go-memcached/memcached"
)

func Example() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.Store(
		ctx,
		memcached.Item{Key: []byte("key"), Value: []byte("value")},
	); err != nil {
		fmt.Println("error:", err)
		return
	}
	var got memcached.GetResult
	err = client.Get(ctx, []byte("key"), &got, memcached.GetOpts{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if !got.Found {
		return
	}
	_ = got.Value
}

func ExampleNew() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
}

func ExampleConfig() {
	cfg := memcached.Config{
		Servers:  []memcached.Server{{Address: "localhost:11211"}},
		Pool:     memcached.Pool{MaxOpen: 20},
		Failover: memcached.DefaultFailover(),
	}
	client, err := memcached.New(cfg)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
}

func ExampleConfig_sharedStreams() {
	cfg := memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
		Pool: memcached.Pool{
			SharedStreams:     2, // hot streams per node (meta mux + text coalesce)
			MaxInFlightWrites: 64,
		},
	}
	client, err := memcached.New(cfg)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
}

type exampleObserver struct{}

func (exampleObserver) ObserveOp(context.Context, memcached.OpEvent) {}

func ExampleConfig_Observer() {
	cfg := memcached.Config{
		Servers:  []memcached.Server{{Address: "localhost:11211"}},
		Observer: exampleObserver{},
	}
	fmt.Println(cfg.Observer != nil)
	// Output: true
}

func ExampleClient_PoolStats() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
	// Members that have never been dialed are omitted from PoolStats.
	_ = client.PoolStats()
}

func ExampleClient_Store() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	err = client.Store(context.Background(), memcached.Item{
		Key:   []byte("key"),
		Value: []byte("value"),
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_GetMulti() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	dst := make([]memcached.GetResult, 1)
	err = client.GetMulti(context.Background(), [][]byte{[]byte("key")}, dst, memcached.GetOpts{})
	for i := range dst {
		if dst[i].Found {
			_ = dst[i].Value
		}
	}
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_Close() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := client.Close(); err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleExptimeFromDuration() {
	item := memcached.Item{
		Key:   []byte("k"),
		Value: []byte("v"),
		TTL:   memcached.ExptimeFromDuration(30 * time.Second),
	}
	fmt.Println(item.TTL)
	// Output: 30
}

func ExampleParseServers() {
	servers, err := memcached.ParseServers("localhost:11211,unix:///tmp/memcached.sock")
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(len(servers), servers[0].Address, servers[1].Network)
	// Output: 2 localhost:11211 unix
}

func ExampleConfig_failover() {
	_ = memcached.Config{
		Servers:  []memcached.Server{{Address: "localhost:11211"}},
		Failover: memcached.DefaultFailover(),
	}
}

func ExampleConfig_retryBackoff() {
	_ = memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
		Transport: memcached.Transport{
			MaxAttempts:  3,
			RetryBackoff: 25 * time.Millisecond, // same-node pause; failover hops skip wait
		},
		Failover: memcached.DefaultFailover(),
	}
}

func ExampleClient_Delete() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	if err := client.Delete(
		context.Background(),
		[]byte("key"),
		memcached.MutateOpts{},
	); err != nil {
		if errors.Is(err, memcached.ErrNotFound) {
			// text Delete miss is a method error (unlike Get Found==false)
			return
		}
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_Incr() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var n uint64
	if err := client.Incr(
		context.Background(),
		[]byte("n"),
		1,
		&n,
		memcached.ArithmeticOpts{},
	); err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = n
}

func ExampleExptimeFromTime() {
	const expirySeconds = 2_000_000_000
	exp, err := memcached.ExptimeFromTime(time.Unix(expirySeconds, 0))
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println(exp)
	// Output: 2000000000
}

func ExampleDefaultFailover() {
	f := memcached.DefaultFailover()
	fmt.Println(f.FailureLimit, f.QuarantineDuration, f.Eject)
	// Output: 2 31s true
}

func ExampleConfig_ApplyProductionDefaults() {
	cfg := memcached.Config{Servers: []memcached.Server{{Address: "localhost:11211"}}}
	cfg.ApplyProductionDefaults() // One configured server: no automatic quarantine.
	client, err := memcached.New(cfg)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
	_ = client.LiveServers()
}

func ExampleNewProductionFromAddrs() {
	client, err := memcached.NewProductionFromAddrs("localhost:11211")
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()
}

func ExampleMetaGetItem() {
	f := memcached.MetaGetItem()
	fmt.Println(f.Return.Value, f.Return.CAS, f.Return.EchoFlags, f.Return.TTL)
	// Output: true true true true
}

func ExampleClient_Get() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var got memcached.GetResult
	err = client.Get(context.Background(), []byte("key"), &got, memcached.GetOpts{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if !got.Found {
		return
	}
	_ = got.Value
}

func ExampleClient_Touch() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	err = client.Touch(
		context.Background(),
		[]byte("key"),
		memcached.ExptimeFromDuration(time.Minute),
		memcached.MutateOpts{},
	)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_Store_errorsIs() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	err = client.Store(context.Background(), memcached.Item{
		Mode:  memcached.StoreModeAdd,
		Key:   []byte("key"),
		Value: []byte("value"),
	})
	if errors.Is(err, memcached.ErrNotStored) {
		return
	}
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_Store_cas() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	var got memcached.GetResult
	err = client.Get(ctx, []byte("key"), &got, memcached.GetOpts{ReturnCAS: true})
	if err != nil || !got.Found {
		return
	}
	err = client.Store(ctx, memcached.Item{
		Mode:  memcached.StoreModeCAS,
		Key:   []byte("key"),
		Value: []byte("next"),
		CAS:   got.CAS,
	})
	if errors.Is(err, memcached.ErrExists) {
		// CAS conflict — reload and retry
		return
	}
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_On() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	servers := client.Servers()
	if len(servers) == 0 {
		return
	}
	node := client.On(servers[0])
	err = node.Store(context.Background(), memcached.Item{
		Key:   []byte("key"),
		Value: []byte("value"),
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = node.Server()
}

func ExampleClient_SetServers() {
	client, err := memcached.New(memcached.Config{
		Servers:         []memcached.Server{{Address: "localhost:11211"}},
		AllowSetServers: true,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	// Remaps the ring; does not migrate cached data.
	err = client.SetServers([]memcached.Server{
		{Address: "localhost:11211"},
		{Address: "localhost:11212"},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_Decr() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var n uint64
	err = client.Decr(context.Background(), []byte("counter"), 1, &n, memcached.ArithmeticOpts{})
	if errors.Is(err, memcached.ErrNotFound) {
		return
	}
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = n
}

func ExampleClient_Incr_afterStore() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	if err := client.Store(
		ctx,
		memcached.Item{Key: []byte("n"), Value: []byte("10")},
	); err != nil {
		fmt.Println("error:", err)
		return
	}
	var n uint64
	if err := client.Incr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{}); err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = n
}
