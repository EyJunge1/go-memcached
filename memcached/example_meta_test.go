package memcached_test

import (
	"context"
	"errors"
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
	// For a header-only check, use MetaGetOpts{Return: MetaGetReturn{NoValue: true}}.
	err = client.Meta().Get(context.Background(), []byte("key"), &res, memcached.MetaGetOpts{})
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

func ExampleMetaClient_GetOrFill() {
	client, err := memcached.NewFromAddrs("localhost:11211")
	if err != nil {
		log.Print(err)
		return
	}
	defer func() { _ = client.Close() }()

	fill := func(_ context.Context, _ []byte) ([]byte, uint32, memcached.Exptime, error) {
		return []byte("fresh"), 0, memcached.ExptimeFromDuration(time.Minute), nil
	}
	var res memcached.MetaResult
	err = client.Meta().
		GetOrFill(context.Background(), []byte("key"), fill, &res, memcached.GetOrFillOpts{
			Vivify:  memcached.ExptimeFromDuration(30 * time.Second),
			Recache: 10 * time.Second,
		})
	if err != nil {
		log.Print(err) // A callback error leaves the Get reply in res.
		return
	}
	switch slotErr := res.Err(); {
	case errors.Is(slotErr, memcached.ErrExists):
		log.Print("CAS conflict; read again rather than overwrite")
	case slotErr != nil:
		log.Print(slotErr)
	case res.Status == memcached.MetaStatusHD:
		fmt.Printf("stored: %s\n", res.Item.Value)
	case res.Item.RecacheBusy:
		log.Print("another caller is filling the item")
	case res.Status == memcached.MetaStatusVA:
		fmt.Printf("hit: %s\n", res.Item.Value)
	}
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
	err = client.Meta().
		Set(context.Background(), []byte("key"), []byte("value"), &res, memcached.MetaSetOpts{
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
	err = client.Meta().
		Delete(context.Background(), []byte("key"), &res, memcached.MetaDeleteOpts{})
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
	ttl := memcached.ExptimeFromDuration(time.Hour)
	initial := uint64(0)
	err = client.Meta().
		Arithmetic(context.Background(), []byte("n"), 1, &res, memcached.MetaArithmeticOpts{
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
	err = client.Meta().Debug(context.Background(), []byte("key"), &dst, memcached.MetaDebugOpts{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	if err := dst.Err(); err != nil {
		log.Print(err)
	}
}

func ExampleMetaDeferred_Commit() {
	client, err := memcached.NewFromAddrs("localhost:11211")
	if err != nil {
		log.Print(err)
		return
	}
	defer func() { _ = client.Close() }()

	d := client.Meta().Deferred(context.Background())
	waitA := d.Get([]byte("a"), memcached.MetaGetOpts{})
	waitB := d.Store(memcached.Item{Key: []byte("b"), Value: []byte("v")})
	if err := d.Commit(); err != nil {
		log.Print(err)
		return
	}
	// Both operations ran, even if the first was a miss.
	if a, err := waitA(); err != nil {
		log.Print(err)
	} else if err := a.Err(); err != nil {
		log.Print("get: ", err)
	} else {
		fmt.Printf("hit: %s\n", a.Item.Value)
	}
	if b, err := waitB(); err != nil {
		log.Print(err)
	} else if err := b.Err(); err != nil {
		log.Print("set: ", err)
	}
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
		memcached.MetaGetOpts{},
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
	err = client.Meta().
		DeleteMulti(context.Background(), [][]byte{[]byte("a"), []byte("missing")}, dst, memcached.DeleteMissModeIgnore)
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
		memcached.DeleteMissModeStrict,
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
	err = client.Meta().Noop(context.Background(), &dst, memcached.MetaNoopOpts{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = dst.Status
}

func ExampleMetaStatus_Err() {
	// These are client-side states, not protocol replies. Check the original
	// MetaResult.Err() for the execution cause, not just its Status.Err().
	for _, status := range []memcached.MetaStatus{memcached.MetaStatusUnknown, memcached.MetaStatusNotExecuted} {
		fmt.Println(status, status.Err())
	}
	// Output:
	// ?? <nil>
	// ?? <nil>
}
