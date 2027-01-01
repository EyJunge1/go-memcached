package memcached

import (
	"bytes"
	"testing"
)

func TestTextFanoutRejectsOverlappingDestinationsBeforeIO(t *testing.T) {
	initialBuffer := []byte("xxxxxxxx")
	replacement := []byte("replacement")
	defaultValue := []byte("default")
	extraKey := []byte("a-extra")
	value := []byte("data")
	keys := [][]byte{[]byte("a-k"), []byte("b-k")}
	for _, mode := range []string{"pipeline", "prepared", "prepared-values"} {
		t.Run(mode, func(t *testing.T) {
			a, b := startFakeMemcached(t), startFakeMemcached(t)
			c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
				cfg.Cluster.pickBuilder = prefixPickBuilder{}
			})
			ctx := t.Context()
			for _, key := range keys {
				noError(t, c.Store(ctx, Item{Key: key, Value: value}))
			}

			buf := bytes.Clone(initialBuffer)
			dst := []GetResult{{Value: buf[:0:4]}, {Value: buf[4:4:8]}}
			results := make([]PipelineResult, len(dst))
			makePipeline := func() *Pipeline {
				return c.Pipeline().GetMulti(keys, dst, GetOpts{}, results)
			}
			run := func() error { return makePipeline().Run(ctx) }
			if mode != "pipeline" {
				p := makePipeline()
				if mode == "prepared-values" {
					p.Store(Item{Key: extraKey, Value: defaultValue}, nil)
				}
				batch, err := p.Prepare()
				noError(t, err)
				t.Cleanup(func() { noError(t, batch.Close()) })
				run = func() error { return batch.Run(ctx) }
				if mode == "prepared-values" {
					run = func() error { return batch.RunValues(ctx, [][]byte{replacement}) }
				}
			}

			// Mutating the slice header after Prepare must not bypass preflight.
			dst[1].Value = buf[2:2:8]
			before := textFanoutCheckouts(c)
			isErrorIs(t, run(), ErrInvalidArgument)
			equal(t, before, textFanoutCheckouts(c))
			equal(t, "xxxxxxxx", string(buf))
			for _, result := range results {
				equal(t, PipelineStateNotExecuted, result.State)
				isErrorIs(t, result.Err, ErrInvalidArgument)
			}

			// Capped adjacent windows in the same backing array are independent.
			dst[1].Value = buf[4:4:8]
			noError(t, run())
			for _, slot := range dst {
				isTrue(t, slot.Found)
				equal(t, "data", string(slot.Value))
			}
		})
	}
}

func TestTextFanoutRejectsArithmeticAliasOfGetSlot(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = prefixPickBuilder{}
	})
	var dst GetResult
	var getResult, incrResult PipelineResult
	p := c.Pipeline().Get([]byte("a-k"), &dst, GetOpts{}, &getResult).
		Incr([]byte("b-k"), 1, &dst.CAS, ArithmeticOpts{}, &incrResult)
	before := textFanoutCheckouts(c)
	isErrorIs(t, p.Run(t.Context()), ErrInvalidArgument)
	equal(t, before, textFanoutCheckouts(c))
	equal(t, PipelineStateNotExecuted, getResult.State)
	equal(t, PipelineStateNotExecuted, incrResult.State)
}

func TestTextFanoutDestinationPreflightAllocations(t *testing.T) {
	for _, n := range []int{2, 64, 65} {
		buf := make([]byte, n*4)
		dst := make([]GetResult, n)
		p := &Pipeline{ops: make([]pipeOp, n), arithDsts: make(map[*uint64]struct{})}
		for i := range dst {
			start := i * 4
			dst[i].Value = buf[start : start : start+4]
			p.ops[i].getDst = &dst[i]
		}
		noError(t, p.validateFanoutDestinations())
		if n <= 64 && !_raceEnabled {
			equal(t, float64(0), testing.AllocsPerRun(100, func() {
				_ = p.validateFanoutDestinations()
			}))
		}
		dst[n-1].Value = buf[:0:5]
		isErrorIs(t, p.validateFanoutDestinations(), ErrInvalidArgument)
	}
}

func TestTextPreparedRouteRefreshReusesGroupsAndRetriesAfterFailure(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	both, err := ParseServers(a.Addr() + "," + b.Addr())
	if err != nil {
		t.Fatal(err)
	}
	failPick := false
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.Selector = sessionPoolSelectorFunc(
			func(servers []Server, key []byte) (Server, error) {
				if bytes.HasPrefix(key, []byte("b-")) {
					if failPick {
						return Server{}, ErrInvalidAddress
					}
					return servers[1], nil
				}
				return servers[0], nil
			},
		)
	})
	var out PipelineResult
	batch, err := c.Pipeline().Store(Item{Key: []byte("a-k"), Value: []byte("a")}, nil).
		Store(Item{Key: []byte("b-k"), Value: []byte("b")}, &out).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, batch.Close()) })
	original := &batch.groups[0]

	noError(t, c.SetServers(both[:1]))
	noError(t, batch.Run(t.Context()))
	equal(t, 1, len(batch.groups))
	isTrue(t, original == &batch.groups[0])
	isTrue(t, batch.groups[:cap(batch.groups)][1].node == nil)

	noError(t, c.SetServers(both))
	failPick = true
	before := textFanoutCheckouts(c)
	isErrorIs(t, batch.Run(t.Context()), ErrInvalidAddress)
	equal(t, before, textFanoutCheckouts(c))
	equal(t, PipelineStateNotExecuted, out.State)
	equal(t, 0, len(batch.groups))
	isTrue(t, batch.clusterVersion != c.clusterVersion.Load())

	failPick = false
	// Retry without a version bump: the failed refresh must not be current.
	noError(t, batch.Run(t.Context()))
	equal(t, PipelineStateDone, out.State)
	equal(t, c.clusterVersion.Load(), batch.clusterVersion)
	equal(t, 2, len(batch.groups))
	isTrue(t, original == &batch.groups[0])
	equal(t, "b", string(mustGet(t.Context(), t, testClient(t, b.Addr()), []byte("b-k")).Value))
}

func textFanoutCheckouts(c *Client) int64 {
	var total int64
	for _, stat := range c.PoolStats() {
		total += stat.IdleHits + stat.IdleMisses
	}
	return total
}

func TestCoalescedEncodingFailureBeforeWrite(t *testing.T) {
	keys := [][]byte{[]byte("a"), []byte("b")}
	for _, mode := range []string{"pipeline", "prepared", "prepared-waves"} {
		t.Run(mode, func(t *testing.T) {
			c := testClient(t, startFakeMemcached(t).Addr(), func(cfg *Config) {
				if mode == "prepared-waves" {
					cfg.Cluster.MaxWaveOps = 2
				}
			})
			var results [4]PipelineResult
			dst := make([]GetResult, 4)
			p := c.Pipeline().GetMulti(keys, dst[:2], GetOpts{}, results[:2]).
				GetMulti(keys, dst[2:], GetOpts{}, results[2:])
			// Simulate a builder rejecting an already validated group during re-encoding.
			p.ops[2].getExtra = []string{"noreply"}
			if mode == "pipeline" {
				isErrorIs(t, p.Run(t.Context()), ErrInvalidArgument)
			} else {
				batch, err := p.Prepare()
				if batch != nil {
					noError(t, batch.Close())
					t.Fatal("prepared a batch with an invalid frame")
				}
				isErrorIs(t, err, ErrInvalidArgument)
			}
			for _, result := range results {
				equal(t, PipelineStateNotExecuted, result.State)
				isErrorIs(t, result.Err, ErrInvalidArgument)
			}
		})
	}
}
