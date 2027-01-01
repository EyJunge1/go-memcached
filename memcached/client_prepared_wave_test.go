package memcached

import (
	"bytes"
	"context"
	"testing"
)

func TestPreparedTextWaveCapBeforeCoalescing(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Cluster.MaxWaveOps = 2
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
	})
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	p := c.Pipeline().GetMulti(keys, make([]GetResult, 3), GetOpts{}, nil)
	value := []byte("v")
	for _, key := range keys[:2] {
		p.Store(Item{Key: key, Value: value}, nil)
	}
	b, err := p.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, b.Close()) })
	noError(t, b.Run(t.Context()))
	stats := requireMinLen(t, c.PoolStats(), 1)[0]
	equal(t, 3, int(stats.IdleHits+stats.IdleMisses))
}

func TestPreparedTextReplacementRestoredOnAborts(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	var got GetResult
	var result PipelineResult
	p := c.Pipeline().Store(Item{Key: []byte("k"), Value: []byte("v")}, nil).
		Store(Item{Key: []byte("other"), Value: []byte("w")}, nil).
		Get([]byte("k"), &got, GetOpts{}, &result)
	b, err := p.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, b.Close()) })
	noError(t, b.Run(t.Context()))
	isTrue(t, got.Found)
	first, second := b.p.ops[0].req, b.p.ops[1].req
	original := bytes.Clone(first.raw)
	values := [][]byte{[]byte("replacement"), []byte("another replacement")}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	isErrorIs(t, b.RunValues(ctx, values), context.Canceled)
	equal(t, PipelineStateNotExecuted, result.State)
	isTrue(t, got.Found)
	equal(t, []byte("v"), got.Value)
	equal(t, original, first.raw)

	// Force a failure after the first patch, before a byte can be sent.
	secondDefault := second.raw
	second.raw = []byte("invalid")
	isErrorIs(t, b.RunValues(t.Context(), values), ErrInvalidArgument)
	equal(t, PipelineStateNotExecuted, result.State)
	isErrorIs(t, result.Err, ErrInvalidArgument)
	isTrue(t, got.Found)
	equal(t, []byte("v"), got.Value)
	equal(t, original, first.raw)
	equal(t, []byte("v"), first.body)
	equal(t, []byte("w"), second.body)
	second.raw = secondDefault
	noError(t, b.Run(t.Context()))
	equal(t, []byte("v"), got.Value)
}

func TestPreparedRouteRefreshCancellationAndRetryBound(t *testing.T) {
	keyB := []byte("b")
	keyA := []byte("a")
	for _, kind := range []string{"text", "meta"} {
		t.Run(kind, func(t *testing.T) {
			a, z := startFakeMemcached(t), startFakeMemcached(t)
			var c *Client
			var onPick func()
			c = testClient(t, a.Addr()+","+z.Addr(), func(cfg *Config) {
				cfg.Cluster.Selector = sessionPoolSelectorFunc(
					func(servers []Server, _ []byte) (Server, error) {
						if onPick != nil {
							onPick()
						}
						return servers[0], nil
					},
				)
			})
			dst := []MetaResult{{Status: MetaStatusNF}, {Status: MetaStatusEX}}
			prepare := func() (func(context.Context) error, func() error, error) {
				if kind == "text" {
					b, err := c.Pipeline().Delete(keyA, MutateOpts{}, nil).
						Delete(keyB, MutateOpts{}, nil).Prepare()
					return b.Run, b.Close, err
				}
				b, err := c.Meta().Prepare([]MetaOp{
					{Key: keyA, Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
					{Key: keyB, Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
				}, dst)
				return b.Run, b.Close, err
			}
			picks := 0
			onPick = func() {
				picks++
				// Eventually stop perturbing even if the implementation lacks a bound.
				if picks <= 2*(_maxPreparedRouteAttempts+1) {
					c.healthVersion.Add(1)
				}
			}
			_, closeFailed, err := prepare()
			t.Cleanup(func() { noError(t, closeFailed()) })
			isErrorIs(t, err, ErrInvalidAddress)
			equal(t, 2*_maxPreparedRouteAttempts, picks)

			onPick = nil
			run, closeBatch, err := prepare()
			noError(t, err)
			t.Cleanup(func() { noError(t, closeBatch()) })
			c.healthVersion.Add(1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			picks = 0
			onPick = func() {
				picks++
				cancel()
			}
			isErrorIs(t, run(ctx), context.Canceled)
			equal(t, 1, picks)
			equal(t, []MetaResult{{Status: MetaStatusNF}, {Status: MetaStatusEX}}, dst)
			noError(t, closeBatch())
		})
	}
}
