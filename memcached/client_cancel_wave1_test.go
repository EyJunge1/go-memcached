package memcached

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type wave1CancelDeadlineConn struct {
	*mockConn
	expiring chan struct{}
	resume   chan struct{}
}

func (c *wave1CancelDeadlineConn) setDeadline(d time.Time) error {
	if !d.IsZero() && !d.After(time.Now()) {
		close(c.expiring)
		<-c.resume
	}
	return c.mockConn.setDeadline(d)
}

func TestWave1PrepareOpIOJoinsCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cn := &wave1CancelDeadlineConn{newMockConn(), make(chan struct{}), make(chan struct{})}
		ctx, cancel := context.WithCancel(context.Background())
		stop, err := prepareOpIO(ctx, cn, time.Hour, time.Hour)
		noError(t, err)
		cancel()
		<-cn.expiring
		stopped := make(chan struct{})
		go func() {
			stop()
			close(stopped)
		}()
		synctest.Wait()
		select {
		case <-stopped:
			t.Error(
				"operation released the deadline watcher while it was still setting a deadline",
			)
		default:
		}
		close(cn.resume)
		<-stopped
	})
}

type wave1RetrievalDeadlineConn struct {
	*mockConn
	cancel context.CancelFunc
}

func (c *wave1RetrievalDeadlineConn) setReadDeadline(d time.Time) error {
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
		// Simulate the watcher expiring the deadline before the refresh takes effect.
		_ = c.setDeadline(time.Now())
	}
	return c.mockConn.setReadDeadline(d)
}

func TestWave1RetrievalCancelPreventsRearmAndBufferedRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cn := newMockConn()
	var dst GetResult
	resp := buildRetrievalResponseOne([]byte("k"), &dst, false)
	defer resp.release()
	resp.readCtx, resp.readConn, resp.readTimeout = ctx, cn, time.Hour
	noError(t, refreshReadDeadlineIfIdle(resp, &byteFrame{}))
	equal(t, 0, cn.readDeadlineCalls)
	frame := &byteFrame{buf: []byte("VALUE k 0 1\r\nv\r\nEND\r\n")}
	isErrorIs(t, resp.readRetrieval(frame), context.Canceled)
	equal(t, len(frame.buf), frame.buffered())
	isFalse(t, dst.Found)
}

func TestWave1RetrievalCancelRacingRearmLeavesExpiredDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cn := &wave1RetrievalDeadlineConn{mockConn: newMockConn(), cancel: cancel}
	resp := &response{readCtx: ctx, readConn: cn, readTimeout: time.Hour}
	noError(t, refreshReadDeadlineIfIdle(resp, &byteFrame{}))
	isErrorIs(t, ctx.Err(), context.Canceled)
	if cn.readDeadline.IsZero() || cn.readDeadline.After(time.Now()) {
		t.Fatalf("canceled retrieval left an active future deadline: %v", cn.readDeadline)
	}
}

type wave1PipelineConn struct {
	net.Conn
	reading, writing chan struct{}
	onRead, onWrite  sync.Once
}

func (c *wave1PipelineConn) Read(p []byte) (int, error) {
	c.onRead.Do(func() { close(c.reading) })
	return c.Conn.Read(p)
}

func (c *wave1PipelineConn) Write(p []byte) (int, error) {
	c.onWrite.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

func TestWave1PipelineCancellationReportsCallerAndDiscards(t *testing.T) {
	storeKey := "k"
	storeValue := "v"
	for _, streams := range []int{0, 1} {
		for _, phase := range []string{"read", "write", "deadline"} {
			t.Run(fmt.Sprintf("streams=%d/%s", streams, phase), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					left, right := net.Pipe()
					defer func() { _ = left.Close() }()
					defer func() { _ = right.Close() }()
					cn := &wave1PipelineConn{
						Conn:    left,
						reading: make(chan struct{}),
						writing: make(chan struct{}),
					}
					c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
						cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, streams
						cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = TimeoutNone, TimeoutNone
						cfg.Failover = DefaultFailover()
						cfg.Failover.FailureLimit = 1
						cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return cn, nil }
					})
					var ctx context.Context
					var cancel context.CancelFunc
					want := context.Canceled
					if phase == "deadline" {
						ctx, cancel = context.WithTimeout(context.Background(), time.Second)
						want = context.DeadlineExceeded
					} else {
						ctx, cancel = context.WithCancel(context.Background())
					}
					defer cancel()
					var result PipelineResult
					done := make(chan error, 1)
					go func() {
						done <- c.Pipeline().Store(Item{Key: []byte(storeKey), Value: []byte(storeValue)}, &result).Run(ctx)
					}()
					<-cn.writing
					if phase != "write" {
						_, err := io.ReadFull(right, make([]byte, len("set k 0 0 1\r\nv\r\n")))
						noError(t, err)
						<-cn.reading
					}
					if phase != "deadline" {
						cancel()
					}
					err := <-done
					isErrorIs(t, err, want)
					isFalse(t, errors.Is(err, ErrTransport))
					equal(t, PipelineStateUnknown, result.State)
					equal(t, want, result.Err)
					equal(t, 0, len(c.DeadServers()))
					_, err = right.Read(make([]byte, 1))
					isErrorIs(t, err, io.EOF)
				})
			})
		}
	}
}
