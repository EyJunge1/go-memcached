package memcached

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestDialDeadlineStrikesButCallerCancelDoesNot(t *testing.T) {
	t.Run("dial timeout", func(t *testing.T) {
		c := testClient(t, "127.0.0.1:1", func(cfg *Config) {
			cfg.Failover = Failover{FailureLimit: 1}
			cfg.Transport.DialTimeout = 10 * time.Millisecond
			cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
		})
		err := c.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("v")})
		isErrorIs(t, err, ErrTransport)
		isErrorIs(t, err, context.DeadlineExceeded)
		hasLen(t, c.DeadServers(), 1)
	})
	t.Run("caller cancel", func(t *testing.T) {
		dialing := make(chan struct{})
		c := testClient(t, "127.0.0.1:1", func(cfg *Config) {
			cfg.Failover = Failover{FailureLimit: 1}
			cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(dialing)
				<-ctx.Done()
				return nil, ctx.Err()
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			var dst []NodeVersion
			result <- c.VersionAll(ctx, &dst)
		}()
		<-dialing
		cancel()
		isErrorIs(t, <-result, context.Canceled)
		hasLen(t, c.DeadServers(), 0)
	})
}

func TestBroadcastOutcomesDoNotEjectOnReplyOrCallerCancel(t *testing.T) {
	seenStats := make(chan struct{})
	addr, _ := startCmdServer(t, func(fields []string) string {
		switch fields[0] {
		case "version", "flush_all":
			return "CLIENT_ERROR unavailable command\r\n"
		case "stats":
			close(seenStats)
			return ""
		default:
			return "ERROR\r\n"
		}
	})
	c := testClient(t, addr, func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.AllowAdmin, cfg.AllowFlushAll = true, true
	})
	var versions []NodeVersion
	isErrorIs(t, c.VersionAll(context.Background(), &versions), ErrClientError)
	isErrorIs(t, mustAdmin(t, c).All().FlushAll(context.Background(), FlushAllOpts{}), ErrClientError)
	hasLen(t, c.DeadServers(), 0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		var dst []NodeStats
		done <- c.StatsAll(ctx, &dst)
	}()
	<-seenStats
	cancel()
	isErrorIs(t, <-done, context.Canceled)
	hasLen(t, c.DeadServers(), 0)
}

func TestLiveServersIsEmptyAfterClose(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211")
	hasLen(t, c.LiveServers(), 1)
	noError(t, c.Close())
	hasLen(t, c.LiveServers(), 0)
	hasLen(t, c.DeadServers(), 0)
}

func TestRoutedDialDeadlineCanFailOverBeforeSending(t *testing.T) {
	good := startFakeMemcached(t)
	const bad = "127.0.0.1:1"
	c := testClient(t, bad+","+good.Addr(), func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Cluster.Selector = firstSelector{}
		cfg.Transport.RetryAttempts = 2
		cfg.Transport.DialTimeout = 30 * time.Millisecond
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == bad {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	ctx := context.Background()
	noError(t, c.Store(ctx, Item{Key: []byte("k"), Value: []byte("v")}))
	equal(t, []Server{{Network: "tcp", Address: bad}}, c.DeadServers())
	equal(t, []byte("v"), mustGet(ctx, t, c, []byte("k")).Value)
}

func TestRoutedCallerDialDeadlineDoesNotRetryOrStrike(t *testing.T) {
	var dials int
	c := testClient(t, "127.0.0.1:1", func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.Transport.RetryAttempts = 2
		cfg.Transport.DialTimeout = time.Second
		cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			dials++
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := c.Store(ctx, Item{Key: []byte("k"), Value: []byte("v")})
	isErrorIs(t, err, context.DeadlineExceeded)
	isFalse(t, isTransportError(err))
	equal(t, 1, dials)
	hasLen(t, c.DeadServers(), 0)
}

func TestRetryLoopsClearQuarantineOnNotFound(t *testing.T) {
	for _, mode := range []string{"routed", "fixed", "first live"} {
		t.Run(mode, func(t *testing.T) {
			addr, _ := startCmdServer(t, func([]string) string { return "NOT_FOUND\r\n" })
			var dials atomic.Int32
			c := testClient(t, addr, func(cfg *Config) {
				cfg.Failover = Failover{FailureLimit: 1, Eject: true}
				cfg.Transport.RetryAttempts = 2
				cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
					if dials.Add(1) == 1 {
						return nil, errors.New("test dial failure")
					}
					return (&net.Dialer{}).DialContext(ctx, network, address)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			key := []byte("missing")
			var err error
			switch mode {
			case "routed":
				err = c.Delete(ctx, key, MutateOpts{})
			case "fixed":
				err = c.On(c.Servers()[0]).Delete(ctx, key, MutateOpts{})
			case "first live":
				req, resp, buildErr := buildDeleteCommand(key, nil, false)
				noError(t, buildErr)
				defer releaseReqAndResp(req, resp)
				resp.afterRecv = mapDeletedReply
				err = c.dispatchFirstLive(ctx, req, resp)
			}
			isErrorIs(t, err, ErrNotFound)
			equal(t, int32(2), dials.Load())
			hasLen(t, c.LiveServers(), 1)

			c.healthMu.Lock()
			strikes := len(c.failCount)
			c.healthMu.Unlock()
			equal(t, 0, strikes)
		})
	}
}

// Delay delivery of the socket error until the same endpoint ID is readded.
type retirementReadConn struct {
	net.Conn
	reading chan struct{}
	failed  chan struct{}
	release chan struct{}
}

func (c *retirementReadConn) Read(p []byte) (int, error) {
	close(c.reading)
	n, err := c.Conn.Read(p)
	if err != nil {
		close(c.failed)
		<-c.release
	}
	return n, err
}

func TestRetiredPinnedGetDoesNotQuarantineReaddedServer(t *testing.T) {
	for _, mode := range []string{"node", "session"} {
		t.Run(mode, func(t *testing.T) {
			good := startFakeMemcached(t)
			left, right := net.Pipe()
			defer func() { _ = left.Close(); _ = right.Close() }()
			oldConn := &retirementReadConn{
				Conn: left, reading: make(chan struct{}), failed: make(chan struct{}), release: make(chan struct{}),
			}
			readReleased := false
			defer func() {
				if !readReleased {
					close(oldConn.release)
				}
			}()
			var dials atomic.Int32
			c := testClient(t, good.Addr(), func(cfg *Config) {
				cfg.AllowSetServers = true
				cfg.Failover = Failover{FailureLimit: 1, DeadAfter: time.Hour, Eject: true}
				cfg.Transport.ReadTimeout = TimeoutNone
				cfg.Transport.RetryAttempts = 1
				cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
					if dials.Add(1) == 1 {
						return oldConn, nil
					}
					return (&net.Dialer{}).DialContext(ctx, network, address)
				}
			})
			servers := c.Servers()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			key := []byte("k")
			pin := c.On(servers[0])
			get := pin.Get
			if mode == "session" {
				s, err := pin.Session(ctx)
				noError(t, err)
				defer func() { _ = s.Close() }()
				get = s.Get
			}
			request := make(chan error, 1)
			go func() {
				_, err := io.ReadFull(right, make([]byte, len("get k\r\n")))
				request <- err
			}()
			done := make(chan error, 1)
			go func() { done <- get(ctx, key, new(GetResult), GetOpts{}) }()
			select {
			case err := <-request:
				noError(t, err)
			case <-ctx.Done():
				t.Fatal("old socket did not receive get")
			}
			select {
			case <-oldConn.reading:
			case <-ctx.Done():
				t.Fatal("old get did not start reading the reply")
			}
			noError(t, c.SetServers(nil))
			select {
			case <-oldConn.failed:
			case <-ctx.Done():
				t.Fatal("removal did not interrupt the old socket")
			}
			noError(t, c.SetServers(servers))
			close(oldConn.release)
			readReleased = true
			select {
			case err := <-done:
				isErrorIs(t, err, ErrInvalidAddress)
				isFalse(t, isTransportError(err))
			case <-ctx.Done():
				t.Fatal("old get did not finish")
			}
			equal(t, servers, c.LiveServers())
			hasLen(t, c.DeadServers(), 0)
			noError(t, pin.Store(ctx, Item{Key: key, Value: []byte("healthy")}))
			var dst GetResult
			noError(t, pin.Get(ctx, key, &dst, GetOpts{}))
			equal(t, []byte("healthy"), dst.Value)
		})
	}
}

func TestNodeOutcomesTrackContinuousMembership(t *testing.T) {
	const first, second = "127.0.0.1:11211", "127.0.0.1:11212"
	c := testClient(t, first, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Failover = Failover{FailureLimit: 1}
	})
	ctx := context.Background()
	original, _ := c.snapshotCluster()
	noError(t, c.SetServers([]Server{{Address: second}, {Address: first}}))
	c.recordNodeOutcome(ctx, original[0], ErrTransport)
	equal(t, []Server{{Network: "tcp", Address: first}}, c.DeadServers())
	noError(t, c.SetServers([]Server{{Address: second}}))
	noError(t, c.SetServers([]Server{{Address: first}}))
	c.recordNodeOutcome(ctx, original[0], ErrTransport)
	hasLen(t, c.DeadServers(), 0)
	current, _ := c.snapshotCluster()
	c.recordNodeOutcome(ctx, current[0], ErrTransport)
	c.recordNodeOutcome(ctx, original[0], nil)
	equal(t, []Server{{Network: "tcp", Address: first}}, c.DeadServers())
}

func TestBroadcastInterruptedByCloseReportsErrClosed(t *testing.T) {
	seenStats := make(chan struct{})
	addr, _ := startCmdServer(t, func(fields []string) string {
		if fields[0] == "stats" {
			close(seenStats)
		}
		return ""
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.Transport.ReadTimeout = TimeoutNone })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		var dst []NodeStats
		done <- c.StatsAll(ctx, &dst)
	}()
	select {
	case <-seenStats:
	case <-ctx.Done():
		t.Fatal("server did not receive stats")
	}
	noError(t, c.Close())
	isErrorIs(t, <-done, ErrClosed)
}
