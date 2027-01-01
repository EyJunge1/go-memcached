package memcached

import (
	"context"
	"strconv"
	"testing"
)

func BenchmarkMemoryAliases(b *testing.B) {
	for _, tc := range []struct {
		name        string
		n, distinct int
		overlap     bool
	}{
		{"small", 128, 1, false},
		{"duplicate512", 512, 1, false},
		{"duplicate2048", 2048, 1, false},
		{"duplicate8192", 8192, 1, false},
		{"mixed", 8192, 16, false},
		{"unique", 8192, 8192, false},
		{"overlap", 8192, 1, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			keys := make([][]byte, tc.n)
			dst := make([]GetResult, tc.n)
			for i := range keys {
				keys[i] = []byte(strconv.Itoa(i % tc.distinct))
				dst[i].Value = make([]byte, 0, _multiBenchValueCap)
				if tc.overlap {
					dst[i].Value = dst[0].Value
				}
			}
			ctx := b.Context()
			p := getWavePlan{maxKeys: 64, keyBytes: 1024}
			for b.Loop() {
				if p.crossWaveAliases(ctx, keys, nil, dst)["0"] != tc.overlap {
					b.Fatal("unexpected overlap")
				}
			}
		})
	}
}

func BenchmarkMemorySparseFanout(b *testing.B) {
	a, z := startFakeMemcached(b), startFakeMemcached(b)
	c := testClient(
		b,
		a.Addr()+","+z.Addr(),
		func(cfg *Config) { cfg.Cluster.pickBuilder = prefixPickBuilder{} },
	)
	const nodes = 10000
	// Only the first two slots are picked; no need to open 10,000 servers.
	c.mu.Lock()
	for len(c.addrs) < nodes {
		c.addrs = append(c.addrs, c.addrs[0])
	}
	c.mu.Unlock()
	keys := [][]byte{[]byte("a-k"), []byte("b-k")}
	dst := make([]GetResult, len(keys))
	ctx := b.Context()
	for b.Loop() {
		if err := c.GetMulti(ctx, keys, dst, GetOpts{}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestMemoryAliasIntervals(t *testing.T) {
	const n = 160
	keys := make([][]byte, n)
	idx := make([]int, n)
	dst := make([]GetResult, n)
	key := []byte("k")
	for i := range keys {
		keys[i] = key
		idx[i] = n - 1 - i
		dst[i].Value = make([]byte, 0, _multiBenchValueCap)
	}
	p := getWavePlan{command: "get", maxKeys: 80, keyBytes: 1024}
	data := []byte("abcdefgh")
	dst[idx[0]].Value = data[:0:6]
	dst[idx[1]].Value = data[1:1:2]
	dst[idx[n-1]].Value = data[6:]
	isFalse(t, p.crossWaveAliases(t.Context(), keys, idx, dst)["k"])
	dst[idx[n-1]].Value = data[5:]
	isTrue(t, p.crossWaveAliases(t.Context(), keys, idx, dst)["k"])
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := p.run(ctx, keys, idx, dst, nil, func(_ *request, r *response) error {
		slot := r.getSlot(0)
		slot.Value = append(slot.Value, "123456"...)
		cancel()
		return nil
	})
	isErrorIs(t, err, context.Canceled)
	equal(t, "fgh", string(dst[idx[n-1]].Value))
	equal(t, "123456", string(dst[idx[0]].Value))
}

func TestMemorySparseFanout(t *testing.T) {
	const nodes = 10000
	keys := [][]byte{[]byte("c"), []byte("a"), []byte("b")}
	s := takeGetFanoutScratch(len(keys), nodes)
	defer putGetFanoutScratch(s)
	copy(s.routed, []int{nodes - 1, 2, nodes - 1})
	equal(t, []int{2, nodes - 1}, s.groupKeys(keys))
	equal(t, []int{1, 0, 2}, s.idx)
	equal(t, []int{0, 1, 3}, s.offsets)
	equal(t, [][]byte{keys[1], keys[0], keys[2]}, s.keys)
	if cap(s.counts) > _maxPooledGetFanout || cap(s.offsets) > _maxPooledGetFanout+1 {
		t.Fatal("node arrays exceed pool limit")
	}
}
