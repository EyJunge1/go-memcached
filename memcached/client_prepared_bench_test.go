package memcached

import (
	"context"
	"fmt"
	"testing"
)

// Unlike the RefreshRoutes microbenchmarks, these measure a warmed Run with
// stable membership. The loopback fake contributes to time and allocations.
func BenchmarkPreparedBatchRunSteadyState(b *testing.B) {
	c, keys := preparedBenchCluster(b)
	ctx := context.Background()
	p := c.Pipeline()
	value := []byte("v")
	for _, key := range keys {
		p.Store(Item{Key: key, Value: value}, nil)
	}
	batch, err := p.Prepare()
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { noError(b, batch.Close()) })
	benchmarkPreparedRun(ctx, b, batch.Run)
}

func BenchmarkPreparedMetaBatchRunSteadyState(b *testing.B) {
	c, keys := preparedBenchCluster(b)
	ctx := context.Background()
	value := []byte("v")
	get := MetaGetOpts{Return: MetaGetReturn{Value: true}}
	ops, dst := make([]MetaOp, len(keys)), make([]MetaResult, len(keys))
	for i, key := range keys {
		noError(b, c.Store(ctx, Item{Key: key, Value: value}))
		ops[i] = MetaOp{Key: key, Get: &get}
		dst[i].Item.Value = make([]byte, 0, len(value))
	}
	batch, err := c.Meta().Prepare(ops, dst)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { noError(b, batch.Close()) })
	benchmarkPreparedRun(ctx, b, batch.Run)
	for i := range dst {
		if dst[i].Status != MetaStatusVA || string(dst[i].Item.Value) != "v" {
			b.Fatalf("slot %d: status=%v, value=%q", i, dst[i].Status, dst[i].Item.Value)
		}
	}
}

func preparedBenchCluster(b *testing.B) (*Client, [][]byte) {
	b.Helper()
	a, z := startFakeMemcached(b), startFakeMemcached(b)
	c := testClient(b, a.Addr()+","+z.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = prefixPickBuilder{}
	})
	keys := make([][]byte, 64)
	const keyFormat = "%c-key-%d"
	for i := range keys {
		keys[i] = fmt.Appendf(nil, keyFormat, 'a'+rune(i%2), i)
	}
	return c, keys
}

func benchmarkPreparedRun(ctx context.Context, b *testing.B, run func(context.Context) error) {
	b.Helper()
	noError(b, run(ctx))
	b.ReportAllocs()
	for b.Loop() {
		if err := run(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
