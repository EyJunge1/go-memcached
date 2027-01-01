package memcached

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

type allocExchange struct {
	command, reply string
}

// allocPeer scripts whole exchanges on the calling goroutine, below the
// client's normal connection buffering and parser. No server work, socket
// scheduling, or per-exchange fixture allocations enter the allocation count.
// This is only for serial, successful round trips, not transport behavior.
type allocPeer struct {
	script           []allocExchange
	next, sent, read int
	closed           bool
}

func (p *allocPeer) Write(buf []byte) (int, error) {
	if p.closed {
		return 0, net.ErrClosed
	}
	if p.sent == 0 && string(buf) == "quit\r\n" {
		return len(buf), nil
	}
	want := p.script[p.next].command[p.sent:]
	if len(buf) > len(want) || want[:len(buf)] != string(buf) {
		return 0, fmt.Errorf(
			"allocation fixture: write %q does not match remaining command %q",
			buf,
			want,
		)
	}
	p.sent += len(buf)
	return len(buf), nil
}

func (p *allocPeer) Read(buf []byte) (int, error) {
	if p.closed {
		return 0, net.ErrClosed
	}
	x := p.script[p.next]
	if p.sent != len(x.command) {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(buf, x.reply[p.read:])
	p.read += n
	if p.read == len(x.reply) {
		p.next = (p.next + 1) % len(p.script)
		p.sent, p.read = 0, 0
	}
	return n, nil
}

func (p *allocPeer) Close() error                   { p.closed = true; return nil }
func (*allocPeer) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (*allocPeer) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (*allocPeer) SetDeadline(time.Time) error      { return nil }
func (*allocPeer) SetReadDeadline(time.Time) error  { return nil }
func (*allocPeer) SetWriteDeadline(time.Time) error { return nil }

func hotPathClient(tb testing.TB, script ...allocExchange) *Client {
	tb.Helper()
	peer := &allocPeer{script: script}
	return testClient(tb, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			if peer.closed {
				return nil, net.ErrClosed
			}
			return peer, nil
		}
		cfg.Transport.ReadTimeout = TimeoutNone
		cfg.Transport.WriteTimeout = TimeoutNone
	})
}

func skipRaceAllocs(t *testing.T) {
	t.Helper()
	if _raceEnabled {
		t.Skip("allocation counts are not meaningful under -race")
	}
}

const _noAllocs = 0

func checkHotPathAllocs(t *testing.T, name string, budget float64, run func()) {
	t.Helper()
	got := testing.AllocsPerRun(200, run)
	if got > budget {
		t.Fatalf("%s: %g allocs/op, want <= %g", name, got, budget)
	}
	t.Logf("%s: %g allocs/op", name, got)
}

func hotPathGetExchange(value string) allocExchange {
	return allocExchange{
		"get k\r\n",
		fmt.Sprintf("VALUE k 0 %d\r\n%s\r\nEND\r\n", len(value), value),
	}
}

func TestGetHotPathAllocs(t *testing.T) {
	getKey := "k"
	skipRaceAllocs(t)
	const largeValueBytes = 4096
	const oneShotBudget = 2
	for _, value := range []string{"test_value", strings.Repeat("x", largeValueBytes)} {
		t.Run(fmt.Sprint(len(value)), func(t *testing.T) {
			c := hotPathClient(t, hotPathGetExchange(value))
			ctx := context.Background()
			keys := [][]byte{[]byte(getKey)}
			dst := []GetResult{{Value: make([]byte, 0, len(value))}}
			get := func(dst []GetResult) {
				if err := c.GetMulti(
					ctx,
					keys,
					dst,
					GetOpts{},
				); err != nil || !dst[0].Found ||
					string(dst[0].Value) != value {
					t.Fatalf("get: %v, found=%v, bytes=%d", err, dst[0].Found, len(dst[0].Value))
				}
			}
			checkHotPathAllocs(t, "Get reused", _noAllocs, func() { get(dst) })
			checkHotPathAllocs(
				t,
				"Get one-shot",
				oneShotBudget,
				func() { get(make([]GetResult, 1)) },
			)
		})
	}
}

func TestStoreHotPathAllocs(t *testing.T) {
	skipRaceAllocs(t)
	c := hotPathClient(t, allocExchange{"set k 0 0 1\r\nv\r\n", "STORED\r\n"})
	ctx := context.Background()
	item := Item{Key: []byte("k"), Value: []byte("v")}
	checkHotPathAllocs(t, "Store", _noAllocs, func() { noError(t, c.Store(ctx, item)) })
}

func BenchmarkSingleGet(b *testing.B) {
	key := []byte("k")
	for _, tc := range []struct {
		name string
		x    allocExchange
	}{
		{"Hit", hotPathGetExchange("test_value")},
		{"Miss", allocExchange{"get k\r\n", "END\r\n"}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := hotPathClient(b, tc.x)
			ctx := context.Background()
			var dst GetResult
			b.ReportAllocs()
			for b.Loop() {
				if err := c.Get(ctx, key, &dst, GetOpts{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSingleStore(b *testing.B) {
	c := hotPathClient(b, allocExchange{"set k 0 0 1\r\nv\r\n", "STORED\r\n"})
	ctx := context.Background()
	item := Item{Key: []byte("k"), Value: []byte("v")}
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Store(ctx, item); err != nil {
			b.Fatal(err)
		}
	}
}

func TestMetaHotPathAllocs(t *testing.T) {
	skipRaceAllocs(t)
	set := allocExchange{"ms k 1\r\nv\r\n", "HD\r\n"}
	get := allocExchange{"mg k v\r\n", "VA 1\r\nv\r\n"}
	m := hotPathClient(t, set, get).Meta()
	getOnly := hotPathClient(t, get).Meta()
	ctx := context.Background()
	key, value := []byte("k"), []byte("v")
	var setDst MetaResult
	getDst := MetaResult{Item: MetaItem{Value: make([]byte, 0, len(value))}}
	flags := MetaGetOpts{Return: MetaGetReturn{Value: true}}
	runGet := func(m *MetaClient) {
		if err := m.Get(
			ctx,
			key,
			&getDst,
			flags,
		); err != nil || getDst.Err() != nil ||
			string(getDst.Item.Value) != "v" {
			t.Fatalf("meta get: %v, status=%v, value=%q", err, getDst.Status, getDst.Item.Value)
		}
	}
	checkHotPathAllocs(t, "Meta Set+Get", _noAllocs, func() {
		noError(t, m.Set(ctx, key, value, &setDst, MetaSetOpts{}))
		runGet(m)
	})
	checkHotPathAllocs(t, "Meta Get reused", _noAllocs, func() { runGet(getOnly) })
}

func multiGetFixture(tb testing.TB, n int) (*Client, [][]byte, []GetResult) {
	tb.Helper()
	var cmd, reply strings.Builder
	cmd.WriteString("get")
	keys := make([][]byte, n)
	dst := make([]GetResult, len(keys))
	for i := range keys {
		key := fmt.Sprintf("k%d", i)
		keys[i] = []byte(key)
		cmd.WriteByte(' ')
		cmd.WriteString(key)
		dst[i].Value = make([]byte, 0, len(key))
	}
	for i := n - 1; i >= 0; i-- {
		fmt.Fprintf(&reply, "VALUE %s 0 %d\r\n%s\r\n", keys[i], len(keys[i]), keys[i])
	}
	cmd.WriteString("\r\n")
	reply.WriteString("END\r\n")
	return hotPathClient(tb, allocExchange{cmd.String(), reply.String()}), keys, dst
}

func BenchmarkClientGetMulti(b *testing.B) {
	for _, n := range []int{8, 16, 17, 32, 64, 128} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c, keys, dst := multiGetFixture(b, n)
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				if err := c.GetMulti(ctx, keys, dst, GetOpts{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestMultiGetHotPathAllocs(t *testing.T) {
	skipRaceAllocs(t)
	for _, n := range []int{8, 16, 17, 32, 64, 128} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c, keys, dst := multiGetFixture(t, n)
			ctx := context.Background()
			get := func(dst []GetResult) {
				noError(t, c.GetMulti(ctx, keys, dst, GetOpts{}))
				for i := range dst {
					if !dst[i].Found || string(dst[i].Value) != string(keys[i]) {
						t.Fatalf(
							"multiget slot %d: found=%v, value=%q",
							i,
							dst[i].Found,
							dst[i].Value,
						)
					}
				}
			}
			checkHotPathAllocs(t, "MultiGet reused", _noAllocs, func() { get(dst) })
			oneShotBudget := float64(n + 1)
			checkHotPathAllocs(
				t,
				"MultiGet one-shot",
				oneShotBudget,
				func() { get(make([]GetResult, len(keys))) },
			)
		})
	}
}

func pipelineGetRunner(tb testing.TB, n int, mode string) func() {
	tb.Helper()
	x := hotPathGetExchange("v")
	c := hotPathClient(tb, allocExchange{strings.Repeat(x.command, n), strings.Repeat(x.reply, n)})
	ctx := context.Background()
	key := []byte("k")
	dst := make([]GetResult, n)
	enqueue := func(p *Pipeline) *Pipeline {
		for i := range dst {
			p.Get(key, &dst[i], GetOpts{}, nil)
		}
		return p
	}
	switch mode {
	case "fresh":
		return func() { noError(tb, enqueue(c.Pipeline()).Run(ctx)) }
	case "reused":
		p := c.Pipeline()
		return func() { noError(tb, enqueue(p).Run(ctx)) }
	default:
		batch, err := enqueue(c.Pipeline()).Prepare()
		noError(tb, err)
		tb.Cleanup(func() { noError(tb, batch.Close()) })
		return func() { noError(tb, batch.Run(ctx)) }
	}
}

func TestPipelineGetWidthsAllocs(t *testing.T) {
	skipRaceAllocs(t)
	for _, n := range []int{8, 32, 33, 64, 128} {
		for _, mode := range []string{"fresh", "reused", "prepared"} {
			t.Run(fmt.Sprintf("%s/%d", mode, n), func(t *testing.T) {
				budget := float64(_noAllocs)
				if mode == "fresh" {
					budget = 1
				}
				checkHotPathAllocs(t, mode, budget, pipelineGetRunner(t, n, mode))
			})
		}
	}
}

func TestPipelineQueueAfterCancellation(t *testing.T) {
	const n = 64
	c := hotPathClient(t, hotPathGetExchange("v"))
	p := c.Pipeline()
	key := []byte("k")
	var dst [n]GetResult
	var results [n]PipelineResult
	for i := range dst {
		p.Get(key, &dst[i], GetOpts{}, &results[i])
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	isErrorIs(t, p.Run(ctx), context.Canceled)
	if p.queue != nil || p.keyBuf != nil || p.resultDsts != nil || p.getDsts != nil ||
		p.arithDsts != nil || len(p.ops) != 0 || p.single[0].req != nil {
		t.Fatal("pipeline retained queue references after cancellation")
	}
	noError(t, p.Get(key, &dst[0], GetOpts{}, &results[0]).Run(context.Background()))
	equal(t, PipelineStateDone, results[0].State)
	equal(t, "v", string(dst[0].Value))
}

func BenchmarkPipelineGetWidths(b *testing.B) {
	for _, n := range []int{8, 32, 33, 64, 128} {
		for _, mode := range []string{"fresh", "reused", "prepared"} {
			b.Run(fmt.Sprintf("%s/%d", mode, n), func(b *testing.B) {
				run := pipelineGetRunner(b, n, mode)
				run()
				b.ReportAllocs()
				for b.Loop() {
					run()
				}
			})
		}
	}
}

func TestPipelineHotPathAllocs(t *testing.T) {
	skipRaceAllocs(t)
	const n = 8
	c := hotPathClient(
		t,
		allocExchange{strings.Repeat("set k 0 0 1\r\nv\r\n", n), strings.Repeat("STORED\r\n", n)},
	)
	ctx := context.Background()
	p := c.Pipeline()
	item := Item{Key: []byte("k"), Value: []byte("v")}
	const pipelineBudget = 2
	checkHotPathAllocs(t, "Pipeline Store x8", pipelineBudget, func() {
		for range n {
			p.Store(item, nil)
		}
		noError(t, p.Run(ctx))
	})
}

func BenchmarkClientGetSmall(b *testing.B) {
	const value = "test_value"
	c := hotPathClient(b, hotPathGetExchange(value))
	ctx := context.Background()
	keys := [][]byte{[]byte("k")}
	dst := []GetResult{{Value: make([]byte, 0, len(value))}}
	noError(b, c.GetMulti(ctx, keys, dst, GetOpts{}))
	b.ReportAllocs()
	for b.Loop() {
		if err := c.GetMulti(ctx, keys, dst, GetOpts{}); err != nil || !dst[0].Found {
			b.Fatalf("get: %v, found=%v", err, dst[0].Found)
		}
	}
}
