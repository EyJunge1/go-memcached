package memcached

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestMetaBatchTerminalWaveStopsNode(t *testing.T) {
	ops := []MetaOp{
		{Key: []byte("a"), Delete: &MetaDeleteOpts{Opaque: []byte("first")}},
		{Key: []byte("b"), Delete: &MetaDeleteOpts{}},
		{Key: []byte("c"), Delete: &MetaDeleteOpts{}},
	}
	for _, streams := range []int{0, 1} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams=%d/prepared=%t", streams, prepared), func(t *testing.T) {
				var dials atomic.Int32
				c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
					cfg.Pool.SharedStreams = streams
					cfg.Cluster.MaxWaveOps = 1
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
						if dials.Add(1) != 1 {
							return nil, io.EOF
						}
						left, right := net.Pipe()
						t.Cleanup(func() { _ = right.Close() })
						go func() {
							defer func() { _ = right.Close() }()
							r := bufio.NewReader(right)
							for i := range 4 {
								if _, err := r.ReadString('\n'); err != nil {
									return
								}
								if i == 1 {
									_, _ = io.WriteString(right, "NF Ofirst\r\nMN\r\n")
								}
							}
						}()
						return left, nil
					}
				})
				dst := make([]MetaResult, len(ops))
				var err error
				if prepared {
					b, prepErr := c.Meta().Prepare(ops, dst)
					noError(t, prepErr)
					t.Cleanup(func() { noError(t, b.Close()) })
					err = b.Run(t.Context())
				} else {
					err = c.Meta().Batch(t.Context(), ops, dst)
				}
				isErrorIs(t, err, ErrTransport)
				equal(t, MetaStatusNF, dst[0].Status)
				isErrorIs(t, joinMetaResults(err, dst, false), ErrNotFound)
				equal(t, MetaStatusUnknown, dst[1].Status)
				isErrorIs(t, dst[1].Err(), ErrTransport)
				equal(t, MetaStatusNotExecuted, dst[2].Status)
				isErrorIs(t, dst[2].Err(), ErrTransport)
				equal(t, int32(1), dials.Load())
			})
		}
	}
}

func TestMetaBatchCancellationBetweenWaves(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.Cluster.MaxWaveOps = 1 })
	nodes := mustClusterAddrs(t, c, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	group := []preparedMetaOp{{idx: 0}, {idx: 1}, {idx: 2}}
	dst := make([]MetaResult, len(group))
	err := c.runMetaWaves(ctx, nodes[0], group, dst, func(i int, _ []preparedMetaOp) error {
		equal(t, 0, i)
		dst[i].Status = MetaStatusHD
		cancel()
		return nil
	})
	isErrorIs(t, err, context.Canceled)
	equal(t, MetaStatusHD, dst[0].Status)
	for _, res := range dst[1:] {
		equal(t, MetaStatusNotExecuted, res.Status)
		isErrorIs(t, res.Err(), context.Canceled)
	}
}

func TestPreparedMetaBatchWaveCapAndReplacementValues(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Cluster.MaxWaveOps = 1
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
	})
	opaque := &MetaSetOpts{Opaque: []byte("same-token")}
	ops := []MetaOp{
		{Key: []byte("a"), Set: opaque, Body: []byte("default-a")},
		{Key: []byte("b"), Set: opaque, Body: []byte("default-b")},
	}
	dst := make([]MetaResult, len(ops))
	// Exercise the pinned prepare path as well as duplicate opaque reuse across waves.
	b, err := c.On(mustServers(t, c, 1)[0]).Meta().Prepare(ops, dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, b.Close()) })
	noError(t, b.RunValues(t.Context(), [][]byte{[]byte("x"), []byte("longer-replacement")}))
	for _, res := range dst {
		equal(t, MetaStatusHD, res.Status)
	}
	stats := requireMinLen(t, c.PoolStats(), 1)[0]
	equal(t, 2, int(stats.IdleHits+stats.IdleMisses))
	equal(t, []byte("x"), mustGet(t.Context(), t, c, []byte("a")).Value)
	equal(t, []byte("longer-replacement"), mustGet(t.Context(), t, c, []byte("b")).Value)
	noError(t, b.Run(t.Context()))
	equal(t, []byte("default-a"), mustGet(t.Context(), t, c, []byte("a")).Value)
	equal(t, []byte("default-b"), mustGet(t.Context(), t, c, []byte("b")).Value)
}

func TestMetaBatchRejectsUDPBeforeDial(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "udp://127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, io.EOF
		}
	})
	ops := []MetaOp{{Key: []byte("a"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}}}
	meta, pinned := c.Meta(), c.On(mustServers(t, c, 1)[0]).Meta()
	for _, run := range []func(context.Context, []MetaOp, []MetaResult) error{meta.Batch, pinned.Batch} {
		dst := make([]MetaResult, len(ops))
		isErrorIs(t, run(t.Context(), ops, dst), ErrNotSupported)
		equal(t, MetaStatusNotExecuted, dst[0].Status)
		isErrorIs(t, dst[0].Err(), ErrNotSupported)
	}
	for _, prepare := range []func([]MetaOp, []MetaResult) (*PreparedMetaBatch, error){meta.Prepare, pinned.Prepare} {
		dst := make([]MetaResult, len(ops))
		b, err := prepare(ops, dst)
		noError(t, err)
		isErrorIs(t, b.Run(t.Context()), ErrNotSupported)
		equal(t, MetaStatusNotExecuted, dst[0].Status)
		isErrorIs(t, dst[0].Err(), ErrNotSupported)
		noError(t, b.Close())
	}
	equal(t, int32(0), dials.Load())
}

func TestMetaBatchExplicitNoopScope(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	takeCommands := func() []string {
		mu.Lock()
		defer mu.Unlock()
		commands := seen
		seen = nil
		return commands
	}
	addr, _ := startCmdServer(t, func(fields []string) string {
		mu.Lock()
		seen = append(seen, strings.Join(fields, " "))
		mu.Unlock()
		return "MN\r\n"
	})
	ops := []MetaOp{
		{Noop: &MetaNoopOpts{ProxyHint: "one", Extra: []string{"Xone"}}},
		{Noop: &MetaNoopOpts{ProxyPath: "two"}},
	}
	c := testClient(t, addr)
	for _, m := range []metaContractClient{c.Meta(), c.On(mustServers(t, c, 1)[0]).Meta()} {
		assertMetaBatchRejectedUnchanged(t, m, ops)
	}
	hasLen(t, takeCommands(), 0)

	c = testClient(t, addr, func(cfg *Config) { cfg.Cluster.MaxWaveOps = 1 })
	for _, m := range []metaContractClient{c.Meta(), c.On(mustServers(t, c, 1)[0]).Meta()} {
		dst := make([]MetaResult, len(ops))
		assertWaves := func() {
			t.Helper()
			equal(t, []string{"mn Pone Xone", "mn Ltwo"}, takeCommands())
			for _, res := range dst {
				equal(t, MetaStatusMN, res.Status)
			}
		}
		noError(t, m.Batch(t.Context(), ops, dst))
		assertWaves()
		b, err := m.Prepare(ops, dst)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { noError(t, b.Close()) })
		noError(t, b.Run(t.Context()))
		assertWaves()
	}
}

func assertMetaBatchRejectedUnchanged(t *testing.T, m metaContractClient, ops []MetaOp) {
	t.Helper()
	staleResult := func() MetaResult {
		return MetaResult{Status: MetaStatusVA, Item: MetaItem{
			Key: []byte("old key"), WireKey: []byte("old wire key"),
			Opaque: []byte("old opaque"), Value: []byte("old value"), CAS: 42,
		}}
	}
	stale := func() []MetaResult {
		dst := make([]MetaResult, len(ops))
		for i := range dst {
			dst[i] = staleResult()
		}
		return dst
	}
	dst := stale()
	isErrorIs(t, m.Batch(t.Context(), ops, dst), ErrInvalidArgument)
	equal(t, stale(), dst)
	b, err := m.Prepare(ops, dst)
	isErrorIs(t, err, ErrInvalidArgument)
	equal(t, (*PreparedMetaBatch)(nil), b)
	equal(t, stale(), dst)
}

func TestMetaBatchRejectsLaterGroupAndWaveBeforeDispatch(t *testing.T) {
	var dials atomic.Int32
	a, b := "127.0.0.1:11211", "127.0.0.1:11212"
	c := testClient(t, a+","+b, func(cfg *Config) {
		cfg.Cluster.MaxWaveOps = 2
		cfg.Cluster.Selector = selectorFunc(func(servers []Server, key []byte) (Server, error) {
			for _, s := range servers {
				if s.Address == string(key) {
					return s, nil
				}
			}
			return Server{}, ErrInvalidAddress
		})
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, io.EOF
		}
	})
	ops := []MetaOp{
		{Key: []byte(a), Noop: &MetaNoopOpts{}},
		{Key: []byte(b), Get: &MetaGetOpts{}},
		{Key: []byte(b), Get: &MetaGetOpts{}},
		{Key: []byte(b), Noop: &MetaNoopOpts{}},
		{Key: []byte(b), Noop: &MetaNoopOpts{}},
	}
	assertMetaBatchRejectedUnchanged(t, c.Meta(), ops)
	assertMetaBatchRejectedUnchanged(
		t,
		requirePtr(t, c.On(mustServers(t, c, 1)[0]).Meta()),
		ops[1:],
	)
	equal(t, int32(0), dials.Load())
}
