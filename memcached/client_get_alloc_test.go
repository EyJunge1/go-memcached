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
	if !strings.HasPrefix(want, string(buf)) {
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
	const storeBudget = 1
	checkHotPathAllocs(t, "Store", storeBudget, func() { noError(t, c.Store(ctx, item)) })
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
	flags := MetaGet{Return: MetaGetReturn{Value: true}}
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
		noError(t, m.Set(ctx, key, value, &setDst, MetaSet{}))
		runGet(m)
	})
	checkHotPathAllocs(t, "Meta Get reused", _noAllocs, func() { runGet(getOnly) })
}

func TestMultiGetHotPathAllocs(t *testing.T) {
	skipRaceAllocs(t)
	var cmd, reply strings.Builder
	cmd.WriteString("get")
	keys := make([][]byte, 8)
	dst := make([]GetResult, len(keys))
	for i := range keys {
		key := fmt.Sprintf("k%d", i)
		keys[i] = []byte(key)
		cmd.WriteByte(' ')
		cmd.WriteString(key)
		fmt.Fprintf(&reply, "VALUE %s 0 1\r\nv\r\n", key)
		dst[i].Value = make([]byte, 0, len("v"))
	}
	cmd.WriteString("\r\n")
	reply.WriteString("END\r\n")
	c := hotPathClient(t, allocExchange{cmd.String(), reply.String()})
	ctx := context.Background()
	get := func(dst []GetResult) {
		noError(t, c.GetMulti(ctx, keys, dst, GetOpts{}))
		for i := range dst {
			if !dst[i].Found || string(dst[i].Value) != "v" {
				t.Fatalf("multiget slot %d: found=%v, value=%q", i, dst[i].Found, dst[i].Value)
			}
		}
	}
	checkHotPathAllocs(t, "MultiGet8 reused", _noAllocs, func() { get(dst) })
	const oneShotBudget = 9
	checkHotPathAllocs(
		t,
		"MultiGet8 one-shot",
		oneShotBudget,
		func() { get(make([]GetResult, len(keys))) },
	)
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
