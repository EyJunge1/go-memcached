package memcached_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/EyJunge1/go-memcached/memcached"
)

func ExampleMetaClient_Get() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var res memcached.MetaResult
	err = client.Meta().Get(context.Background(), []byte("key"), &res, memcached.MetaGetValue())
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := res.Err(); err != nil {
		log.Print(err)
		return
	}
	_ = res.Item.Value
}

func ExampleMetaClient_Get_recache() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	vivify := memcached.Relative(30 * time.Second)
	var res memcached.MetaResult
	err = client.Meta().Get(ctx, []byte("key"), &res, memcached.MetaGet{
		Vivify:  &vivify,
		Recache: 10 * time.Second,
		Return:  memcached.MetaGetReturn{Value: true},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if res.Item.Won {
		_ = client.Meta().Set(ctx, []byte("key"), []byte("fresh"), &res, memcached.MetaSet{})
	}
}

func ExampleMetaClient_GetOrFill() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	var res memcached.MetaResult
	err = client.Meta().GetOrFill(ctx, []byte("key"), func(_ context.Context, _ []byte) ([]byte, uint32, memcached.Exptime, error) {
		return []byte("fresh"), 0, memcached.Relative(time.Minute), nil
	}, &res, memcached.GetOrFillOpts{
		Vivify:  memcached.Relative(30 * time.Second),
		Recache: 10 * time.Second,
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := res.Err(); err != nil {
		log.Print(err)
		return
	}
	_ = res.Item.Value
}

func ExampleMetaClient_Set() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var res memcached.MetaResult
	err = client.Meta().Set(context.Background(), []byte("key"), []byte("value"), &res, memcached.MetaSet{
		Return: memcached.MetaSetReturn{CAS: true},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := res.Err(); err != nil {
		log.Print(err)
	}
}

func ExampleMetaClient_Delete() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var res memcached.MetaResult
	err = client.Meta().Delete(context.Background(), []byte("key"), &res, memcached.MetaDelete{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := res.Err(); err != nil {
		log.Print(err)
	}
}

func ExampleMetaClient_Arithmetic() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var res memcached.MetaResult
	ttl := memcached.Relative(time.Hour)
	initial := uint64(0)
	err = client.Meta().Arithmetic(context.Background(), []byte("n"), 1, &res, memcached.MetaArithmetic{
		Vivify:  &ttl,
		Initial: &initial,
		Return:  memcached.MetaArithmeticReturn{Value: true},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = res.Item.Value
}

func ExampleMetaClient_Debug() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var dst memcached.MetaItemDebug
	err = client.Meta().Debug(context.Background(), []byte("key"), &dst, memcached.MetaDebug{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := dst.Err(); err != nil {
		log.Print(err)
	}
}

func ExampleMetaDeferred_Commit() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	d := client.Meta().Deferred(ctx)
	waitA := d.Get([]byte("a"), memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}})
	waitB := d.Set([]byte("b"), []byte("v"), memcached.MetaSet{})
	if err := d.Commit(); err != nil {
		fmt.Println("error:", err)
		return
	}
	resA, err := waitA()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := resA.Err(); err != nil {
		log.Print(err)
		return
	}
	resB, err := waitB()
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = resA
	_ = resB
}

func ExampleMetaClient_GetMulti() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	dst := make([]memcached.MetaResult, 2)
	err = client.Meta().GetMulti(
		context.Background(),
		[][]byte{[]byte("a"), []byte("b")},
		dst,
		memcached.MetaGetValue(),
	)
	for i := range dst {
		if err := dst[i].Err(); err != nil {
			log.Print(i, err)
			continue
		}
		_ = dst[i].Item.Value
	}
	if err != nil {
		fmt.Println("error:", err)
		return
	}
}

func ExampleMetaClient_StoreMulti() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	items := []memcached.Item{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
	}
	dst := make([]memcached.MetaResult, len(items))
	err = client.Meta().StoreMulti(context.Background(), items, dst)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for i := range dst {
		if err := dst[i].Err(); err != nil {
			log.Print(i, err)
		}
	}
}

func ExampleMetaClient_DeleteMulti() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	dst := make([]memcached.MetaResult, 2)
	err = client.Meta().DeleteMulti(context.Background(), [][]byte{[]byte("a"), []byte("missing")}, dst, memcached.DeleteMissIgnore)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = dst
}

func ExampleMetaClient_DeleteMulti_strict() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	dst := make([]memcached.MetaResult, 2)
	err = client.Meta().DeleteMulti(
		context.Background(),
		[][]byte{[]byte("a"), []byte("missing")},
		dst,
		memcached.DeleteMissStrict,
	)
	if err != nil {
		// Misses join into the method error; per-key Status remains on dst.
		fmt.Println("error:", err)
		return
	}
	_ = dst[0].Status
}

func ExampleMetaClient_Noop() {
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	var dst memcached.MetaResult
	err = client.Meta().Noop(context.Background(), &dst, memcached.MetaNoop{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = dst.Status
}
