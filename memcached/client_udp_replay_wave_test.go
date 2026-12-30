package memcached

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func serveUDPReplayTest(t *testing.T, reply func(line string, id uint16, send func(uint16, string))) string {
	t.Helper()
	pc, err := net.ListenPacket(_fixtureUDP, _fixtureListenAddr)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, _maxUDPDatagram)
		for {
			n, peer, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < _udpHeaderSize {
				continue
			}
			reply(string(buf[_udpHeaderSize:n]), binary.BigEndian.Uint16(buf), func(id uint16, body string) {
				frame := make([]byte, _udpHeaderSize, _udpHeaderSize+len(body))
				binary.BigEndian.PutUint16(frame, id)
				binary.BigEndian.PutUint16(frame[4:], 1)
				_, _ = pc.WriteTo(append(frame, body...), peer)
			})
		}
	}()
	t.Cleanup(func() { _ = pc.Close(); <-done })
	return "udp://" + pc.LocalAddr().String()
}

func TestUDPReplayWaveFreshIDAfterDrop(t *testing.T) {
	key := []byte("k")
	for _, api := range []string{"first-live", "routed", "pinned"} {
		t.Run(api, func(t *testing.T) {
			type packet struct {
				id   uint16
				line string
			}
			var mu sync.Mutex
			var seen []packet
			var firstID uint16
			addr := serveUDPReplayTest(t, func(line string, id uint16, send func(uint16, string)) {
				mu.Lock()
				seen = append(seen, packet{id, line})
				mu.Unlock()
				if firstID == 0 {
					firstID = id
					return
				}
				send(firstID, "unexpected stale response\r\n")
				if api == "first-live" {
					send(id, "VERSION retry-ok\r\n")
				} else {
					send(id, "VALUE k 0 2\r\nok\r\nEND\r\n")
				}
			})
			obs := &recordingObserver{}
			c := testClient(t, addr, func(cfg *Config) {
				cfg.Transport.RetryAttempts = 2
				cfg.Transport.ReadTimeout = 100 * time.Millisecond
				cfg.Observer = obs
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			cmd := "get k\r\n"
			var got GetResult
			switch api {
			case "first-live":
				cmd = "version\r\n"
				var version []byte
				noError(t, c.Version(ctx, &version))
				equal(t, "retry-ok", string(version))
			case "routed":
				noError(t, c.Get(ctx, key, &got, GetOpts{}))
				equal(t, "ok", string(got.Value))
			case "pinned":
				noError(t, c.On(c.Servers()[0]).Get(ctx, key, &got, GetOpts{}))
				equal(t, "ok", string(got.Value))
			}
			mu.Lock()
			defer mu.Unlock()
			hasLen(t, seen, 2)
			first, second := seen[0], seen[1]
			if first.id == 0 || second.id == 0 || first.id == second.id {
				t.Fatalf("expected different nonzero UDP IDs, got %d and %d", first.id, second.id)
			}
			equal(t, cmd, first.line)
			equal(t, cmd, second.line)
			events := obs.snapshot()
			hasLen(t, events, 1)
			if api != "pinned" {
				hasLen(t, events[0].Attempts, 2)
				isErrorIs(t, events[0].Attempts[0].Err, ErrTransport)
				noError(t, events[0].Attempts[1].Err)
			}
		})
	}
}

func TestUDPReplayWaveReselectsOnlyForRoutedRead(t *testing.T) {
	key := []byte("k")
	for _, routed := range []bool{false, true} {
		t.Run(fmt.Sprint(routed), func(t *testing.T) {
			var first, second atomic.Int32
			a := serveUDPReplayTest(t, func(_ string, id uint16, send func(uint16, string)) {
				if first.Add(1) > 1 {
					send(id, "VALUE k 0 1\r\na\r\nEND\r\n")
				}
			})
			b := serveUDPReplayTest(t, func(_ string, id uint16, send func(uint16, string)) {
				second.Add(1)
				send(id, "VALUE k 0 1\r\nb\r\nEND\r\n")
			})
			c := testClient(t, a+","+b, func(cfg *Config) {
				cfg.Transport.RetryAttempts = 2
				cfg.Transport.ReadTimeout = 100 * time.Millisecond
				cfg.Failover = Failover{Eject: true, FailureLimit: 1}
				cfg.Cluster.Selector = firstSelector{}
			})
			get := c.Get
			if !routed {
				get = c.On(c.Servers()[0]).Get
			}
			var dst GetResult
			noError(t, get(t.Context(), key, &dst, GetOpts{}))
			if routed {
				equal(t, "b", string(dst.Value))
				equal(t, int32(1), first.Load())
				equal(t, int32(1), second.Load())
			} else {
				equal(t, "a", string(dst.Value))
				equal(t, int32(2), first.Load())
				equal(t, int32(0), second.Load())
			}
		})
	}
}

func TestUDPReplayWaveDoesNotRetryUnsupportedFrame(t *testing.T) {
	var dials atomic.Int32
	dialErr := errors.New("test dial error")
	c := testClient(t, "udp://127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.RetryAttempts = 3
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, dialErr
		}
	})
	nodes := mustClusterAddrs(t, c, 1)
	for _, raw := range []string{"mg k N10\r\n", "mg k R10\r\n", "mg k T10\r\n", "mg k E10\r\n", "mg k v\r\nms k 1\r\nx\r\n"} {
		req := request{cmd: _MgBytes, raw: []byte(raw)}
		before := dials.Load()
		isErrorIs(t, c.dispatchToAddr(t.Context(), nodes[0], &req, &response{}), ErrTransport)
		equal(t, before+1, dials.Load())
	}
}

func TestUDPGetWaveBudgetKeepsLaterWaveAfterOversizedReply(t *testing.T) {
	const maxValueBytes, waveKeys = 1, 1
	var seen atomic.Int32
	addr := serveUDPReplayTest(t, func(line string, id uint16, send func(uint16, string)) {
		seen.Add(1)
		if line == "get bad\r\n" {
			send(id, strings.Repeat("x", udpAssemblyBudget(maxValueBytes, waveKeys)+1))
		} else {
			send(id, "VALUE k 0 1\r\nv\r\nEND\r\n")
		}
	})
	c := testClient(t, addr, func(cfg *Config) {
		cfg.MaxValueBytes = maxValueBytes
		cfg.Cluster.MaxWaveOps = waveKeys
		cfg.Transport.RetryAttempts = 2
	})
	dst := []GetResult{{Found: true, Value: []byte("old")}, {}}
	err := c.GetMulti(t.Context(), [][]byte{[]byte("bad"), []byte("k")}, dst, GetOpts{})
	isErrorIs(t, err, ErrNotSupported)
	isFalse(t, dst[0].Found)
	hasLen(t, dst[0].Value, 0)
	equal(t, "v", string(dst[1].Value))
	equal(t, int32(2), seen.Load())
}

func TestUDPGetWaveBudgetSplitsWorstCaseReply(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	addr := serveUDPReplayTest(t, func(line string, id uint16, send func(uint16, string)) {
		mu.Lock()
		seen = append(seen, line)
		mu.Unlock()
		var out strings.Builder
		for _, key := range strings.Fields(line)[1:] {
			fmt.Fprintf(&out, "VALUE %s 0 1\r\n%s\r\n", key, key)
		}
		send(id, out.String()+"END\r\n")
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.MaxValueBytes = _maxUDPAssemblyBytes / 2 })
	keys := [][]byte{[]byte("a"), []byte("b")}
	dst := make([]GetResult, len(keys))
	noError(t, c.GetMulti(t.Context(), keys, dst, GetOpts{}))
	noError(t, c.On(mustServers(t, c, 1)[0]).GetMulti(t.Context(), keys, dst, GetOpts{}))
	mu.Lock()
	defer mu.Unlock()
	hasLen(t, seen, 4)
	for i := range 2 {
		equal(t, "get a\r\n", seen[2*i])
		equal(t, "get b\r\n", seen[2*i+1])
	}
	for i := range keys {
		equal(t, string(keys[i]), string(dst[i].Value))
	}
}
