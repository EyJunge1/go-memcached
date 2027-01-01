package memcached

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdminWatchBufferedEventsAfterOK(t *testing.T) {
	addr, _ := startCmdServer(t, func([]string) string {
		return "OK\r\ngid=1 key=first\r\ngid=2 key=second\r\n"
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := mustAdminOn(t, c).Watch(ctx, WatchTopicFetchers)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	for i, key := range []string{"first", "second"} {
		event, ok := <-stream.Events
		isTrue(t, ok)
		noError(t, event.Err)
		equal(t, uint64(i+1), event.GID)
		equal(t, key, event.Raw["key"])
	}
}

func TestAdminDumpBufferedLineBoundary(t *testing.T) {
	line := "mg " + strings.Repeat("x", _adminStreamLineLimit-len("mg \r\n"))
	addr, _ := startCmdServer(t, func([]string) string {
		return "OK\r\n" + line + "\r\nmg next\r\nEN\r\n"
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := mustAdminOn(t, c).LRUCrawlerMgDump(ctx, "all")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	for _, want := range []string{line, "mg next"} {
		entry, ok := <-stream.Entries
		isTrue(t, ok)
		noError(t, entry.Err)
		equal(t, want, entry.Line)
	}
	_, ok := <-stream.Entries
	isFalse(t, ok)
	noError(t, stream.Err())
}

func TestFlushAllStaggerRejectsFractionalSecondsBeforeDial(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	var dials atomic.Int32
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowFlushAll = true
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	for _, stagger := range []time.Duration{100 * time.Millisecond, 1500 * time.Millisecond} {
		isErrorIs(
			t,
			mustAdmin(t, c).All().FlushAll(context.Background(), FlushAllOpts{Stagger: stagger}),
			ErrInvalidArgument,
		)
	}
	equal(t, int32(0), dials.Load())
}

type quietProbeDeadlineSpy struct {
	wireConn
	cleared   atomic.Bool
	deadlines chan time.Time
	read      func() ([]byte, error)
}

func (s *quietProbeDeadlineSpy) setReadDeadline(deadline time.Time) error {
	s.cleared.Store(deadline.IsZero())
	// Keep the first pending observation, even if cancellation races with the read.
	select {
	case s.deadlines <- deadline:
	default:
	}
	return nil
}

func (s *quietProbeDeadlineSpy) initialDeadline(t *testing.T) time.Time {
	t.Helper()
	// The initial deadline must be set synchronously before readLine.
	select {
	case d := <-s.deadlines:
		return d
	default:
		t.Fatal("read started without a probe deadline")
		return time.Time{}
	}
}

func (s *quietProbeDeadlineSpy) readLine(byte) ([]byte, error) { return s.read() }
func (s *quietProbeDeadlineSpy) buffered() int                 { return 1 }

func TestReadQuietFaultCancellationInterruptsPendingRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	spy := &quietProbeDeadlineSpy{deadlines: make(chan time.Time, 1)}
	start := time.Now()
	spy.read = func() ([]byte, error) {
		first := spy.initialDeadline(t)
		if first.Before(start) || first.After(time.Now().Add(_quietFaultWait)) {
			t.Errorf("unexpected initial probe deadline: %v", first)
		}
		cancel()
		select {
		case deadline := <-spy.deadlines:
			if deadline.IsZero() || deadline.After(time.Now()) {
				t.Errorf("cancellation did not expire read deadline: %v", deadline)
			}
		case <-time.After(time.Second):
			t.Error("cancellation did not interrupt the read")
		}
		return nil, context.Canceled
	}
	noError(t, readQuietFault(ctx, spy))
	isTrue(t, spy.cleared.Load())
}

func TestReadQuietFaultCancelledWithPartialBufferUsesExpiredDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	spy := &quietProbeDeadlineSpy{deadlines: make(chan time.Time, 1)}
	spy.read = func() ([]byte, error) {
		deadline := spy.initialDeadline(t)
		if deadline.IsZero() || deadline.After(time.Now()) {
			t.Errorf("cancelled probe would wait for more bytes: %v", deadline)
		}
		return []byte("SERVER_ERROR"), context.Canceled
	}
	noError(t, readQuietFault(ctx, spy))
	isTrue(t, spy.cleared.Load())
}
