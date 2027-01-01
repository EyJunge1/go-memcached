package memcached

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func adminStreamContractPipe(t *testing.T, wrap func(net.Conn) net.Conn) (*Client, net.Conn) {
	t.Helper()
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close(); _ = peer.Close() })
	if wrap != nil {
		local = wrap(local)
	}
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return local, nil }
	})
	return c, peer
}

func TestAdminStreamNilClose(t *testing.T) {
	for _, stream := range []io.Closer{(*WatchStream)(nil), (*DumpStream)(nil)} {
		noError(t, stream.Close())
	}
}

func TestWatchStreamTerminalContract(t *testing.T) {
	callerCause := errors.New("caller stopped watching")
	for _, tc := range []struct {
		name, reply string
		want        error
	}{
		{name: "protocol failure", reply: "SERVER_ERROR broken\r\n", want: ErrServerError},
		{name: "peer EOF", want: io.EOF},
		{name: "caller cancellation", want: callerCause},
		{name: "client shutdown", want: ErrClosed},
		{name: "explicit close"},
		{name: "deadline", want: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := adminStreamContractPipe(t, nil)
			// With separate writes, delivery of the second line to the reader
			// guarantees the first event is already buffered.
			sent := make(chan error, 1)
			go func() {
				_, err := bufio.NewReader(peer).ReadString('\n')
				for _, line := range []string{"OK\r\n", "gid=1\r\n", "gid=2\r\n"} {
					if err != nil {
						break
					}
					_, err = io.WriteString(peer, line)
				}
				sent <- err
			}()
			timeout := 5 * time.Second
			if tc.name == "deadline" {
				timeout = time.Second
			}
			deadline, stop := context.WithTimeout(context.Background(), timeout)
			defer stop()
			ctx, cancel := context.WithCancelCause(deadline)
			defer cancel(nil)
			s := mustWatch(ctx, t, mustAdminOn(t, c), WatchTopicFetchers)
			noError(t, awaitLifecycle(t, sent))
			activeErr := make(chan error, 1)
			go func() { activeErr <- s.Err() }()
			noError(t, awaitLifecycle(t, activeErr))

			switch tc.name {
			case "protocol failure":
				go func() { _, _ = io.WriteString(peer, tc.reply) }()
			case "peer EOF":
				noError(t, peer.Close())
			case "caller cancellation":
				cancel(callerCause)
			case "client shutdown":
				noError(t, c.Close())
			case "explicit close":
				closed := make(chan error, 1)
				go func() { closed <- s.Close() }()
				// Close must join without draining even when the buffer is full.
				noError(t, awaitLifecycle(t, closed))
				noError(t, s.Close())
				noError(t, s.Err())
			}

			type terminal struct{ eventErr, streamErr error }
			ended := make(chan terminal, 1)
			go func() {
				var eventErr error
				for event := range s.Events {
					if event.Err != nil {
						eventErr = event.Err
					}
				}
				ended <- terminal{eventErr, s.Err()}
			}()
			got := awaitLifecycle(t, ended)
			if tc.want == nil {
				noError(t, got.streamErr)
			} else {
				isErrorIs(t, got.streamErr, tc.want)
			}
			if tc.reply != "" || tc.want == io.EOF {
				isErrorIs(t, got.eventErr, tc.want)
			} else {
				noError(t, got.eventErr)
			}
			for range 2 {
				if err := s.Close(); !errors.Is(err, got.streamErr) {
					t.Fatalf("Close = %v, Err = %v", err, got.streamErr)
				}
			}
		})
	}
}

func TestDumpStreamCloseReturnsErr(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		want        error
	}{
		{"empty", "END\r\n", nil},
		{"complete", "key=a\r\nEND\r\n", nil},
		{"failure", "key=a\r\nSERVER_ERROR broken\r\n", ErrServerError},
		{"early stop", "key=a\r\n", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, _ := startCmdServer(t, func([]string) string { return tc.reply })
			c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s := mustMetaDump(ctx, t, mustAdminOn(t, c))
			if tc.want != context.Canceled {
				for range s.Entries {
				}
			}
			for range 2 {
				if err := s.Close(); !errors.Is(err, tc.want) || !errors.Is(err, s.Err()) {
					t.Fatalf("Close = %v, Err = %v, want %v", err, s.Err(), tc.want)
				}
			}
		})
	}
}

type adminStreamStartupWrite struct {
	net.Conn
	writing chan struct{}
	once    sync.Once
}

func (c *adminStreamStartupWrite) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

func TestDumpStartupWriteReportsCancellationCause(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{name: "caller cancellation", want: context.Canceled},
		{name: "client shutdown", want: ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writing := make(chan struct{})
			c, _ := adminStreamContractPipe(t, func(conn net.Conn) net.Conn {
				return &adminStreamStartupWrite{Conn: conn, writing: writing}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			admin := mustAdminOn(t, c)
			type result struct {
				stream *DumpStream
				err    error
			}
			finished := make(chan result, 1)
			go func() {
				s, err := admin.LRUCrawlerMetaDump(ctx, "all")
				finished <- result{s, err}
			}()
			awaitLifecycle(t, writing)
			// The peer never reads, so startup is blocked in the write.
			if tc.want == ErrClosed {
				noError(t, c.Close())
			} else {
				cancel()
			}
			got := awaitLifecycle(t, finished)
			if got.stream != nil || got.err != tc.want {
				t.Fatalf(
					"got stream=%v, err=%v; want nil stream and %v",
					got.stream,
					got.err,
					tc.want,
				)
			}
		})
	}
}
