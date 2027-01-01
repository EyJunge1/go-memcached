package memcached

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type failCancelDeadlineConn struct {
	*pipelineCancelOnDeadlineConn
}

func (c *failCancelDeadlineConn) SetDeadline(d time.Time) error {
	if !d.IsZero() && !d.After(time.Now()) {
		return errors.New("cannot interrupt socket with expired deadline")
	}
	return c.pipelineCancelOnDeadlineConn.SetDeadline(d)
}

func TestSessionCancelDuringDeadlineSetupReplacesClosedSocket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		left, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		replacement, nextPeer := net.Pipe()
		defer func() { _ = nextPeer.Close() }()
		deadline := time.Now().Add(time.Hour)
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		first := &pipelineCancelOnDeadlineConn{Conn: left, waveDeadline: deadline, cancel: cancel}
		var dials atomic.Int32
		c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
			cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
			cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = TimeoutNone, TimeoutNone
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
				if dials.Add(1) == 1 {
					return &failCancelDeadlineConn{first}, nil
				}
				return replacement, nil
			}
		})
		key := []byte("k")
		pool, err := c.SessionPool(context.Background(), key, 1)
		noError(t, err)
		defer func() { _ = pool.Close() }()
		err = pool.Do(ctx, func(ctx context.Context, s *Session) error {
			return s.Store(ctx, Item{Key: key, Value: []byte("1")})
		})
		isErrorIs(t, err, context.Canceled)
		equal(t, int32(0), first.writes.Load())
		next, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		noError(t, pool.Do(next, func(_ context.Context, s *Session) error {
			isFalse(t, s.cn.isClosed())
			return nil
		}))
		equal(t, int32(2), dials.Load())
	})
}

func TestSessionCancelDuringDeadlineSetup(t *testing.T) {
	value := []byte("1")
	key := []byte("k")
	for _, op := range []string{"Store", "Incr", "VersionAll"} {
		t.Run(op, func(t *testing.T) {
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
					cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
					cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = TimeoutNone, TimeoutNone
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
						if dials.Add(1) != 1 {
							return nil, errors.New("unexpected additional dial")
						}
						return cn, nil
					}
				})

				var err error
				var s *Session
				if op == "VersionAll" {
					err = c.VersionAll(ctx, new([]NodeVersion))
				} else {
					s, err = c.Session(context.Background(), key)
					noError(t, err)
					defer func() { _ = s.Close() }()
					if op == "Store" {
						err = s.Store(ctx, Item{Key: key, Value: value})
					} else {
						err = s.Incr(ctx, key, 1, new(uint64), ArithmeticOpts{})
					}
				}
				isErrorIs(t, err, context.Canceled)
				isFalse(t, errors.Is(err, ErrTransport))
				equal(t, int32(0), cn.writes.Load())
				isFalse(t, cn.deadlineSet.Load())

				done := make(chan error, 1)
				go func() {
					if s != nil {
						done <- s.Get(context.Background(), key, &GetResult{}, GetOpts{})
					} else {
						done <- c.Get(context.Background(), key, &GetResult{}, GetOpts{})
					}
				}()
				noError(t, peer.SetDeadline(time.Now().Add(time.Second)))
				const request = "get k\r\n"
				var wire [len(request)]byte
				_, err = io.ReadFull(peer, wire[:])
				noError(t, err)
				equal(t, request, string(wire[:]))
				_, err = io.WriteString(peer, "END\r\n")
				noError(t, err)
				noError(t, <-done)
				equal(t, int32(1), dials.Load())
			})
		})
	}
}
