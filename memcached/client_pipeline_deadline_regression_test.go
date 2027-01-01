package memcached

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type pipelineCancelOnDeadlineConn struct {
	net.Conn
	waveDeadline time.Time
	cancel       context.CancelFunc
	deadlineSet  atomic.Bool
	writes       atomic.Int32
}

func (c *pipelineCancelOnDeadlineConn) SetDeadline(d time.Time) error {
	err := c.Conn.SetDeadline(d)
	c.deadlineSet.Store(!d.IsZero())
	if d.Equal(c.waveDeadline) {
		c.cancel()
	}
	return err
}

func (c *pipelineCancelOnDeadlineConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

func TestPipelineCancelDuringDeadlineSetupKeepsLease(t *testing.T) {
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	original := []byte("original")
	retryKey := []byte("retry")
	for _, mode := range []struct {
		name             string
		prepared, pinned bool
		streams          int
	}{
		{name: "pipeline"},
		{name: "prepared", prepared: true},
		{name: "shared-prepared", prepared: true, streams: 1},
		{name: "session-prepared", prepared: true, pinned: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				left, peer := net.Pipe()
				defer func() { _ = left.Close(); _ = peer.Close() }()
				deadline := time.Now().Add(time.Hour)
				ctx, cancel := context.WithDeadline(context.Background(), deadline)
				defer cancel()
				cn := &pipelineCancelOnDeadlineConn{
					Conn:         left,
					waveDeadline: deadline,
					cancel:       cancel,
				}
				var dials atomic.Int32
				c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
					cfg.Pool.MaxOpen, cfg.Pool.MaxIdle, cfg.Pool.SharedStreams = 1+mode.streams, 1, mode.streams
					cfg.Cluster.MaxWaveOps = 2
					cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = TimeoutNone, TimeoutNone
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
						if dials.Add(1) != 1 {
							return nil, errors.New("unexpected additional dial")
						}
						return cn, nil
					}
				})

				var s *Session
				if mode.pinned {
					var err error
					s, err = c.Session(context.Background(), keys[0])
					noError(t, err)
					defer func() { _ = s.Close() }()
				}
				want := GetResult{Found: true, Flags: 42, Value: original}
				initial := want
				initial.Value = bytes.Clone(original)
				dst := []GetResult{initial, initial, initial}
				var results [3]PipelineResult
				p := c.Pipeline().GetMulti(keys, dst, GetOpts{}, results[:])
				run := p.Run
				if mode.prepared {
					b, err := p.Prepare()
					noError(t, err)
					defer func() { _ = b.Close() }()
					run = b.Run
					if s != nil {
						run = func(ctx context.Context) error { return s.RunPrepared(ctx, b) }
					}
				}
				err := run(ctx)
				isErrorIs(t, err, context.Canceled)
				isFalse(t, errors.Is(err, ErrTransport))
				equal(t, int32(0), cn.writes.Load())
				isFalse(t, cn.deadlineSet.Load())
				for i, result := range results {
					equal(
						t,
						PipelineResult{State: PipelineStateNotExecuted, Err: context.Canceled},
						result,
					)
					equal(t, want, dst[i])
				}

				// A subsequent wave must succeed on the same connection.
				var retryResult PipelineResult
				retry := c.Pipeline().Get(retryKey, &GetResult{}, GetOpts{}, &retryResult)
				done := make(chan error, 1)
				go func() {
					if s != nil {
						done <- s.Run(context.Background(), retry)
					} else {
						done <- retry.Run(context.Background())
					}
				}()
				noError(t, peer.SetDeadline(time.Now().Add(time.Second)))
				const request = "get retry\r\n"
				var wire [len(request)]byte
				_, err = io.ReadFull(peer, wire[:])
				noError(t, err)
				equal(t, request, string(wire[:]))
				_, err = io.WriteString(peer, "END\r\n")
				noError(t, err)
				noError(t, <-done)
				equal(t, PipelineResult{State: PipelineStateDone}, retryResult)
				equal(t, int32(1), dials.Load())
			})
		})
	}
}

func TestPipelineDeadlineFailureBeforeWrite(t *testing.T) {
	value := []byte("value")
	key := []byte("k")
	for _, prepared := range []bool{false, true} {
		left, peer := net.Pipe()
		t.Cleanup(func() { _ = left.Close(); _ = peer.Close() })
		raw := &deadlineFailureConn{Conn: left}
		c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
			cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = time.Second, time.Second
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
				return raw, nil
			}
		})
		var result PipelineResult
		p := c.Pipeline().Store(Item{Key: key, Value: value}, &result)
		run := p.Run
		if prepared {
			batch, err := p.Prepare()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { noError(t, batch.Close()) })
			run = batch.Run
		}
		err := run(t.Context())
		isErrorIs(t, err, ErrTransport)
		isErrorIs(t, result.Err, io.ErrClosedPipe)
		equal(t, PipelineStateNotExecuted, result.State)
		isFalse(t, raw.wrote)
		isTrue(t, raw.closed)
	}
}
