package memcached

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type adminDeadlineConn struct {
	net.Conn
	failRead, failWrite int
	fail                func() error
}

func (c *adminDeadlineConn) SetReadDeadline(d time.Time) error {
	c.failRead--
	if c.failRead == 0 {
		return c.fail()
	}
	return c.Conn.SetReadDeadline(d)
}

func (c *adminDeadlineConn) SetWriteDeadline(d time.Time) error {
	c.failWrite--
	if c.failWrite == 0 {
		return c.fail()
	}
	return c.Conn.SetWriteDeadline(d)
}

type adminDeadlineObserver chan OpEvent

func (o adminDeadlineObserver) ObserveOp(_ context.Context, e OpEvent) { o <- e }

func TestAdminStreamDeadlineFailure(t *testing.T) {
	fault := errors.New("socket deadline failed")
	caller := errors.New("caller canceled")
	for _, tc := range []struct {
		name, op    string
		read, write int
		stream      bool
		cause       error
	}{
		{name: "dump write", op: OpMgDump, write: 1},
		{name: "dump clear write", op: OpMgDump, write: 2},
		{name: "dump header", op: OpMgDump, read: 1},
		{name: "dump after OK", op: OpMgDump, read: 2},
		{name: "dump clear", op: OpMgDump, read: 3, stream: true},
		{name: "dump rearm", op: OpMgDump, read: 4, stream: true},
		{name: "dump canceled", op: OpMgDump, read: 2, cause: caller},
		{name: "dump shutdown", op: OpMgDump, read: 3, stream: true, cause: ErrClosed},
		{name: "watch write", op: OpWatch, write: 1},
		{name: "watch header", op: OpWatch, read: 1},
		{name: "watch clear", op: OpWatch, read: 2, stream: true},
		{name: "watch canceled", op: OpWatch, read: 2, stream: true, cause: caller},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancelCause(deadline)
			defer cancel(nil)
			local, peer := net.Pipe()
			t.Cleanup(func() { _ = peer.Close(); _ = local.Close() })
			noError(t, peer.SetDeadline(time.Now().Add(3*time.Second)))
			conn := &adminDeadlineConn{Conn: local, failRead: tc.read, failWrite: tc.write}
			obs := make(adminDeadlineObserver, 1)
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.AllowAdmin = true
				cfg.Observer = obs
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return conn, nil }
			})
			conn.fail = func() error {
				if tc.cause == ErrClosed {
					_ = c.Close()
				} else if tc.cause != nil {
					cancel(tc.cause)
				}
				return fault
			}
			go func() {
				if _, err := bufio.NewReader(peer).ReadString('\n'); err == nil {
					_, _ = io.WriteString(peer, "OK\r\nmg first\r\nEN\r\n")
				}
			}()
			admin := mustAdminOn(t, c)
			var terminal, delivered error
			if tc.op == OpWatch {
				s, err := admin.Watch(ctx, WatchTopicFetchers)
				equal(t, tc.stream, s != nil)
				terminal = err
				if s != nil {
					defer func() { _ = s.Close() }()
					noError(t, err)
					if tc.cause == nil {
						delivered = awaitLifecycle(t, s.Events).Err
					}
					_, ok := <-s.Events
					isFalse(t, ok)
					terminal = s.Err()
				}
			} else {
				s, err := admin.LRUCrawlerMgDump(ctx, "all")
				equal(t, tc.stream, s != nil)
				terminal = err
				if s != nil {
					defer func() { _ = s.Close() }()
					noError(t, err)
					equal(t, "mg first", awaitLifecycle(t, s.Entries).Line)
					if tc.cause == nil {
						delivered = awaitLifecycle(t, s.Entries).Err
					}
					_, ok := <-s.Entries
					isFalse(t, ok)
					terminal = s.Err()
				}
			}
			if tc.cause != nil {
				isTrue(t, terminal == tc.cause)
			} else {
				isErrorIs(t, terminal, ErrTransport)
				isErrorIs(t, terminal, fault)
				if tc.stream {
					isErrorIs(t, delivered, terminal)
				}
			}
			e := awaitLifecycle(t, obs)
			equal(t, tc.op, e.Op)
			isErrorIs(t, e.Err, terminal)
			_, err := peer.Read(make([]byte, 1))
			isErrorIs(t, err, io.EOF)
		})
	}
}
