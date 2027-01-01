package memcached_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/EyJunge1/go-memcached/memcached"
)

func ExamplePipeline_Run() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var stored, fetched memcached.PipelineResult
	var got memcached.GetResult
	err = client.Pipeline().
		Store(memcached.Item{Key: []byte("k"), Value: []byte("v")}, &stored).
		Get([]byte("k"), &got, memcached.GetOpts{}, &fetched).
		Touch([]byte("k"), memcached.ExptimeFromDuration(time.Minute), memcached.MutateOpts{}, nil).
		Delete([]byte("k"), memcached.MutateOpts{}, nil).
		Run(context.Background())
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if stored.Err != nil || fetched.Err != nil || !got.Found {
		fmt.Println("error: pipeline operation failed")
		return
	}
}

func ExamplePipeline_Prepare() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var got memcached.GetResult
	batch, err := client.Pipeline().
		Store(memcached.Item{Key: []byte("k"), Value: []byte("v")}, nil).
		Get([]byte("k"), &got, memcached.GetOpts{}, nil).
		Prepare()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = batch.Close() }()
	if err = batch.Run(context.Background()); err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExamplePreparedBatch_RunValues() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	batch, err := client.Pipeline().
		Store(memcached.Item{Key: []byte("a")}, nil).
		Store(memcached.Item{Key: []byte("b")}, nil).
		Prepare()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = batch.Close() }()
	err = batch.RunValues(context.Background(), [][]byte{
		[]byte("dynamic-a"),
		[]byte("dynamic-b"),
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_Session() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	session, err := client.Session(context.Background(), []byte("k"))
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = session.Close() }()
	if err = session.Store(context.Background(), memcached.Item{
		Key: []byte("k"), Value: []byte("v"),
	}); err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleClient_SessionPool() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	pool, err := client.SessionPool(context.Background(), []byte("worker-key"), 4)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = pool.Close() }()
	err = pool.Do(
		context.Background(),
		func(ctx context.Context, session *memcached.Session) error {
			return session.Store(ctx, memcached.Item{
				Key: []byte("worker-key"), Value: []byte("v"),
			})
		},
	)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleMetaClient_Batch() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ops := []memcached.MetaOp{
		{
			Key: []byte("a"),
			Get: &memcached.MetaGetOpts{Return: memcached.MetaGetReturn{Value: true}},
		},
		{Key: []byte("b"), Set: &memcached.MetaSetOpts{}, Body: []byte("v")},
	}
	got := make([]memcached.MetaResult, len(ops))
	err = client.Meta().Batch(context.Background(), ops, got)
	if err != nil {
		// Method error is transport/parse; sibling slots may still hold outcomes.
		fmt.Println("error:", err)
		return
	}
	for i := range got {
		if err := got[i].Err(); err != nil {
			log.Print(i, got[i].Status, err)
			continue
		}
		_ = got[i].Status
	}
}

func ExampleMetaClient_Prepare() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ops := []memcached.MetaOp{
		{Key: []byte("k"), Set: &memcached.MetaSetOpts{}},
		{
			Key: []byte("k"),
			Get: &memcached.MetaGetOpts{Return: memcached.MetaGetReturn{Value: true}},
		},
	}
	got := make([]memcached.MetaResult, len(ops))
	batch, err := client.Meta().Prepare(ops, got)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = batch.Close() }()
	if err = batch.RunValues(context.Background(), [][]byte{[]byte("dynamic")}); err != nil {
		fmt.Println("error:", err)
		return
	}
	for i := range got {
		if err := got[i].Err(); err != nil {
			log.Print(i, got[i].Status, err)
			continue
		}
		_ = got[i].Status
	}
}
