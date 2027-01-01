package memcached

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func textBatchPipeClient(t *testing.T, conn net.Conn, streams int) (*Client, *atomic.Int32) {
	t.Helper()
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle, cfg.Pool.SharedStreams = 1+streams, 1, streams
		cfg.Cluster.MaxWaveOps = 2
		cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = TimeoutNone, TimeoutNone
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			if dials.Add(1) != 1 {
				return nil, errors.New("unexpected additional dial")
			}
			return conn, nil
		}
		cfg.Failover = DefaultFailover()
		cfg.Failover.FailureLimit = 1
	})
	return c, &dials
}

func expectTextBatchWave(t *testing.T, peer net.Conn, want string) {
	t.Helper()
	// These frames fit in the write buffer, so net.Pipe exposes one wave's Flush in one Read.
	var buf [256]byte
	n, err := peer.Read(buf[:])
	noError(t, err)
	equal(t, want, string(buf[:n]))
}

func replyTextBatchWave(t *testing.T, peer net.Conn, reply string) {
	t.Helper()
	_, err := io.WriteString(peer, reply)
	noError(t, err)
}

func TestSessionTextBatchWaveCapAndCachedFrames(t *testing.T) {
	const (
		initialBody, replacementBody     = "2", "12"
		firstValue, secondValue          = "x", "y"
		initialResult, replacementResult = 3, 13
	)
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}
	replacement := []byte(replacementBody)
	initialValue := []byte(initialBody)
	counterKey := []byte("counter")
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared=%t", prepared), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				left, peer := net.Pipe()
				defer func() { _ = left.Close(); _ = peer.Close() }()
				c, dials := textBatchPipeClient(t, left, 1)
				ctx := context.Background()
				s, err := c.Session(ctx, keys[0])
				noError(t, err)
				defer func() { noError(t, s.Close()) }()
				var dst [4]GetResult
				var results [6]PipelineResult
				var counter uint64
				p := c.Pipeline().GetMulti(keys, dst[:], GetOpts{}, results[:4]).
					Store(Item{Key: counterKey, Value: initialValue}, &results[4]).
					Incr(counterKey, 1, &counter, ArithmeticOpts{}, &results[5])
				var b *PreparedBatch
				if prepared {
					b, err = p.Prepare()
					noError(t, err)
					defer func() { noError(t, b.Close()) }()
					equal(t, 3, len(b.groups[0].waveFrames))
				}
				checkRun := func(run func() error, body, value string, number uint64) {
					t.Helper()
					done := make(chan error, 1)
					go func() { done <- run() }()
					expectTextBatchWave(t, peer, "get a b\r\n")
					replyTextBatchWave(t, peer, "VALUE a 0 1\r\n"+value+"\r\nEND\r\n")
					expectTextBatchWave(t, peer, "get c d\r\n")
					replyTextBatchWave(t, peer, "VALUE d 0 1\r\n"+value+"\r\nEND\r\n")
					expectTextBatchWave(
						t,
						peer,
						fmt.Sprintf(
							"set counter 0 0 %d\r\n%s\r\nincr counter 1\r\n",
							len(body),
							body,
						),
					)
					replyTextBatchWave(t, peer, fmt.Sprintf("STORED\r\n%d\r\n", number))
					noError(t, <-done)
					for _, result := range results {
						equal(t, PipelineResult{State: PipelineStateDone}, result)
					}
					equal(t, value, string(dst[0].Value))
					equal(t, value, string(dst[3].Value))
					equal(t, number, counter)
					if b != nil {
						// The cached response destinations themselves must have been filled.
						for i, j := range []int{0, 1} {
							equal(
								t,
								value,
								string(b.groups[0].waveFrames[i].frames[0].tempDst[j].Value),
							)
						}
					}
				}
				if b == nil {
					checkRun(
						func() error { return s.Run(ctx, p) },
						initialBody,
						firstValue,
						initialResult,
					)
				} else {
					checkRun(
						func() error { return s.RunPreparedValues(ctx, b, [][]byte{replacement}) },
						replacementBody,
						firstValue,
						replacementResult,
					)
					checkRun(
						func() error { return s.RunPrepared(ctx, b) },
						initialBody,
						secondValue,
						initialResult,
					)
				}
				stats := c.PoolStats()[0]
				equal(t, 1, int(stats.IdleHits+stats.IdleMisses))
				equal(t, int32(1), dials.Load())
			})
		})
	}
}

func TestTextBatchPartialWaveOutcomes(t *testing.T) {
	oldValue := []byte("old")
	keyA := []byte("a")
	keyB := []byte("b")
	keyC := []byte("c")
	keyD := []byte("d")
	keyE := []byte("e")
	keyF := []byte("f")
	for _, mode := range []struct {
		name                     string
		prepared, pinned, shared bool
	}{
		{name: "pipeline"},
		{name: "prepared", prepared: true},
		{name: "shared-pipeline", shared: true},
		{name: "shared-prepared", shared: true, prepared: true},
		{name: "session", pinned: true},
		{name: "session-prepared-values", pinned: true, prepared: true},
	} {
		for _, failure := range []string{"eof", "cancel", "deadline", "shutdown"} {
			t.Run(mode.name+"/"+failure, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					left, peer := net.Pipe()
					defer func() { _ = left.Close(); _ = peer.Close() }()
					streams := 0
					if mode.shared {
						streams = 1
					}
					c, dials := textBatchPipeClient(t, left, streams)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					if failure == "deadline" {
						var stop context.CancelFunc
						ctx, stop = context.WithTimeout(ctx, time.Second)
						defer stop()
					}
					var s *Session
					if mode.pinned {
						var err error
						s, err = c.Session(ctx, keyA)
						noError(t, err)
						defer func() { noError(t, s.Close()) }()
					}
					old := GetResult{Found: true, Flags: 7, CAS: 9, Value: oldValue}
					inFlight, later := old, old
					later.Value = bytes.Clone(oldValue)
					inFlight.Value = bytes.Clone(oldValue)
					var n, unstarted uint64 = 41, 42
					var results [6]PipelineResult
					p := c.Pipeline().Delete(keyA, MutateOpts{}, &results[0]).
						Delete(keyB, MutateOpts{}, &results[1]).
						Incr(keyC, 1, &n, ArithmeticOpts{}, &results[2]).
						Get(keyD, &inFlight, GetOpts{}, &results[3]).
						Get(keyE, &later, GetOpts{}, &results[4]).
						Incr(keyF, 1, &unstarted, ArithmeticOpts{}, &results[5])
					run := p.Run
					if mode.prepared {
						b, err := p.Prepare()
						noError(t, err)
						defer func() { noError(t, b.Close()) }()
						run = b.Run
						if s != nil {
							run = func(ctx context.Context) error { return s.RunPreparedValues(ctx, b, nil) }
						}
					} else if s != nil {
						run = func(ctx context.Context) error { return s.Run(ctx, p) }
					}
					done := make(chan error, 1)
					go func() { done <- run(ctx) }()
					expectTextBatchWave(t, peer, "delete a\r\ndelete b\r\n")
					replyTextBatchWave(t, peer, "NOT_FOUND\r\nDELETED\r\n")
					expectTextBatchWave(t, peer, "incr c 1\r\nget d\r\n")
					replyTextBatchWave(t, peer, "13\r\n")
					synctest.Wait()
					var want error
					switch failure {
					case "eof":
						want = ErrTransport
						noError(t, peer.Close())
					case "cancel":
						want = context.Canceled
						cancel()
					case "deadline":
						want = context.DeadlineExceeded
					case "shutdown":
						want = ErrClosed
						noError(t, c.Close())
					}
					err := <-done
					isErrorIs(t, err, want)
					isErrorIs(t, err, ErrNotFound)
					isErrorIs(t, results[0].Err, ErrNotFound)
					for i, state := range []PipelineState{PipelineStateDone, PipelineStateDone, PipelineStateDone, PipelineStateUnknown, PipelineStateNotExecuted, PipelineStateNotExecuted} {
						equal(t, state, results[i].State)
						if i >= 3 {
							isErrorIs(t, results[i].Err, want)
							if failure != "eof" {
								isFalse(t, errors.Is(results[i].Err, ErrTransport))
							}
						}
					}
					equal(t, uint64(13), n)
					isFalse(t, inFlight.Found)
					hasLen(t, inFlight.Value, 0)
					equal(t, old, later)
					equal(t, "old", string(later.Value))
					equal(t, uint64(42), unstarted)
					equal(t, int32(1), dials.Load())
					if failure != "eof" {
						isFalse(t, errors.Is(err, ErrTransport))
						var buf [1]byte
						_, err = peer.Read(buf[:])
						isErrorIs(t, err, io.EOF)
						hasLen(t, c.DeadServers(), 0)
					}
					if s != nil {
						isTrue(t, s.closed.Load())
						isTrue(t, s.cn == nil)
						isErrorIs(t, s.Run(context.Background(), c.Pipeline()), ErrClosed)
					}
				})
			})
		}
	}
}

type textBatchCancelAfterWaveConn struct {
	net.Conn
	cancel context.CancelFunc
	read   bool
}

func (c *textBatchCancelAfterWaveConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read = c.read || n > 0
	return n, err
}

func (c *textBatchCancelAfterWaveConn) SetDeadline(deadline time.Time) error {
	if deadline.IsZero() && c.read {
		c.cancel()
	}
	return c.Conn.SetDeadline(deadline)
}

func TestSessionTextBatchCancelBetweenWavesKeepsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		left, peer := net.Pipe()
		defer func() { _ = left.Close(); _ = peer.Close() }()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c, dials := textBatchPipeClient(
			t,
			&textBatchCancelAfterWaveConn{Conn: left, cancel: cancel},
			0,
		)
		s, err := c.Session(ctx, []byte("a"))
		noError(t, err)
		defer func() { noError(t, s.Close()) }()
		var results [3]PipelineResult
		p := c.Pipeline().Delete([]byte("a"), MutateOpts{}, &results[0]).
			Delete([]byte("b"), MutateOpts{}, &results[1]).
			Delete([]byte("c"), MutateOpts{}, &results[2])
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx, p) }()
		expectTextBatchWave(t, peer, "delete a\r\ndelete b\r\n")
		replyTextBatchWave(t, peer, "DELETED\r\nDELETED\r\n")
		isErrorIs(t, <-done, context.Canceled)
		equal(t, PipelineResult{State: PipelineStateDone}, results[0])
		equal(t, PipelineResult{State: PipelineStateDone}, results[1])
		equal(
			t,
			PipelineResult{State: PipelineStateNotExecuted, Err: context.Canceled},
			results[2],
		)

		go func() {
			done <- s.Run(context.Background(), c.Pipeline().Delete([]byte("next"), MutateOpts{}, nil))
		}()
		expectTextBatchWave(t, peer, "delete next\r\n")
		replyTextBatchWave(t, peer, "DELETED\r\n")
		noError(t, <-done)
		equal(t, int32(1), dials.Load())
	})
}

func TestTextBatchEarlyCloseRetainsQueuedErrors(t *testing.T) {
	oldValue := []byte("old")
	invalidKey := []byte("bad key")
	key := []byte("a")
	for _, mode := range []string{"pipeline", "prepare", "session", "session-client"} {
		t.Run(mode, func(t *testing.T) {
			c := testClient(t, startFakeMemcached(t).Addr())
			ctx := t.Context()
			var s *Session
			if mode == "session" || mode == "session-client" {
				var err error
				s, err = c.Session(ctx, key)
				noError(t, err)
				defer func() { noError(t, s.Close()) }()
			}
			var invalid, pending PipelineResult
			old := GetResult{Found: true, Flags: 7, Value: oldValue}
			got := old
			got.Value = bytes.Clone(oldValue)
			p := c.Pipeline().Delete(invalidKey, MutateOpts{}, &invalid).
				Get(key, &got, GetOpts{}, &pending)
			if mode == "session" {
				noError(t, s.Close())
			} else {
				noError(t, c.Close())
			}
			var err error
			switch mode {
			case "pipeline":
				err = p.Run(ctx)
			case "prepare":
				_, err = p.Prepare()
				isTrue(t, p.Run(ctx) == err)
			default:
				err = s.Run(ctx, p)
			}
			isErrorIs(t, err, ErrClosed)
			isErrorIs(t, err, ErrInvalidKey)
			equal(t, PipelineStateInvalid, invalid.State)
			isErrorIs(t, invalid.Err, ErrInvalidKey)
			equal(t, PipelineResult{State: PipelineStateNotExecuted, Err: ErrClosed}, pending)
			equal(t, old, got)
			hasLen(t, p.ops, 0)
		})
	}
}
