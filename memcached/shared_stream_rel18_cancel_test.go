package memcached

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

type rel18ReadConn struct {
	net.Conn
	afterFirstRead func()
	secondRead     chan struct{}
	reads          int
}

func (c *rel18ReadConn) Read(p []byte) (int, error) {
	c.reads++
	if c.reads == 2 {
		close(c.secondRead)
	}
	n, err := c.Conn.Read(p)
	if c.reads == 1 && n > 0 && c.afterFirstRead != nil {
		c.afterFirstRead()
	}
	return n, err
}

// Model a caller deadline firing on the socket before the context timer runs.
type rel18SocketFirstDeadline struct {
	context.Context
	at time.Time
}

func (c rel18SocketFirstDeadline) Deadline() (time.Time, bool) { return c.at, true }

func TestREL18SharedRetrievalCancellation(t *testing.T) {
	for _, op := range []string{"Get", "GetMulti"} {
		for _, mode := range []string{"buffered", "midresponse", "socket-first-deadline", "transport-timeout"} {
			t.Run(op+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					left, right := net.Pipe()
					defer func() { _ = left.Close(); _ = right.Close() }()
					noError(t, right.SetReadDeadline(time.Now().Add(5*time.Second)))
					caller, cancel := context.WithCancel(context.Background())
					defer cancel()
					ctx, want := caller, context.Canceled
					cn := &rel18ReadConn{Conn: left, secondRead: make(chan struct{})}
					switch mode {
					case "buffered":
						cn.afterFirstRead = cancel
					case "socket-first-deadline":
						ctx = rel18SocketFirstDeadline{caller, time.Now().Add(time.Second)}
						want = context.DeadlineExceeded
					}

					dials := 0
					c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
						cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
						cfg.Transport.ReadTimeout, cfg.Transport.WriteTimeout = TimeoutNone, TimeoutNone
						cfg.Transport.RetryAttempts = 2
						if mode == "transport-timeout" {
							cfg.Transport.ReadTimeout = time.Second
							cfg.Transport.RetryAttempts = 1
						}
						cfg.Failover = DefaultFailover()
						cfg.Failover.FailureLimit = 1
						cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
							dials++
							if dials != 1 {
								return nil, errors.New("unexpected retry dial")
							}
							return cn, nil
						}
					})
					keys := [][]byte{[]byte("k"), []byte("other")}
					dst := make([]GetResult, len(keys))
					request := "get k\r\n"
					if op == "GetMulti" {
						request = "get k other\r\n"
					}
					done := make(chan error, 1)
					go func() {
						if op == "GetMulti" {
							done <- c.GetMulti(ctx, keys, dst, GetOpts{})
						} else {
							done <- c.Get(ctx, keys[0], &dst[0], GetOpts{})
						}
					}()
					wire := make([]byte, len(request))
					_, err := io.ReadFull(right, wire)
					noError(t, err)
					equal(t, request, string(wire))
					reply := "VALUE k 7 3\r\nhit\r\n"
					if mode == "buffered" {
						reply += "END\r\n"
					}
					_, err = io.WriteString(right, reply)
					noError(t, err)
					if mode == "midresponse" {
						<-cn.secondRead
						cancel()
					}

					err = <-done
					if mode == "transport-timeout" {
						isErrorIs(t, err, ErrTransport)
						isFalse(t, errors.Is(err, context.DeadlineExceeded))
						equal(t, 1, len(c.DeadServers()))
					} else {
						if !errors.Is(err, want) || errors.Is(err, ErrTransport) {
							t.Errorf("%s error = %v; want %v without ErrTransport", op, err, want)
						}
						equal(t, 0, len(c.DeadServers()))
					}
					equal(t, 1, dials)
					for _, result := range dst {
						isFalse(t, result.Found)
						equal(t, 0, len(result.Value))
					}
					_, err = right.Read(make([]byte, 1))
					isErrorIs(t, err, io.EOF)
				})
			})
		}
	}
}
