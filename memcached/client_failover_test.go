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
	isErrorIs(
		t,
		mustAdmin(t, c).All().FlushAll(context.Background(), FlushAllOpts{}),
		ErrClientError,
	)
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

const _quarantineStartSeconds = 100

func TestTimedQuarantineExpiresAndResetsStrikeBudget(t *testing.T) {
	routeKey := "k"
	for _, firstRead := range []string{"routing", "first live", "live servers", "dead servers", "failure"} {
		t.Run(firstRead, func(t *testing.T) {
			c := testClient(t, "127.0.0.1:11211,127.0.0.1:11212", func(cfg *Config) {
				cfg.Failover = DefaultFailover()
				cfg.Cluster.Selector = firstSelector{}
			})
			start := time.Unix(_quarantineStartSeconds, 0)
			now := start
			c.now = func() time.Time { return now }
			a, _ := c.snapshotCluster()
			servers := c.Servers()
			fail := func() { c.recordNodeOutcome(t.Context(), a[0], ErrTransport) }
			pick := func(want *addr) {
				t.Helper()
				got, err := c.pickClusterNode([]byte(routeKey))
				noError(t, err)
				same(t, want, got)
			}

			fail()
			pick(a[0])
			fail()
			version := c.healthVersion.Load()
			for _, elapsed := range []time.Duration{0, time.Second / 2, time.Second, 31*time.Second - 1} {
				now = start.Add(elapsed)
				fail()
				pick(a[1])
				isTrue(t, c.isDead(a[0]))
				equal(t, servers[1:], c.LiveServers())
				equal(t, servers[:1], c.DeadServers())
				equal(t, version, c.healthVersion.Load())
			}
			now = start.Add(31 * time.Second)
			switch firstRead {
			case "routing":
				pick(a[0])
			case "first live":
				got, err := c.pickFirstLiveAddr()
				noError(t, err)
				same(t, a[0], got)
			case "live servers":
				equal(t, servers, c.LiveServers())
			case "dead servers":
				hasLen(t, c.DeadServers(), 0)
			case "failure":
				fail()
			}
			equal(t, version+1, c.healthVersion.Load())
			if firstRead != "failure" {
				fail()
			}
			pick(a[0])
			fail()
			pick(a[1])
		})
	}
}

func TestQuarantineOptionalWindowsAndRecovery(t *testing.T) {
	routeKey := "key"
	for _, tc := range []struct {
		name        string
		retry, dead time.Duration
	}{
		{"retry only", time.Second, 0},
		{"dead only", 0, time.Second},
		{"until success", 0, 0},
		{"both", time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, "127.0.0.1:11211,127.0.0.1:11212", func(cfg *Config) {
				cfg.Failover = Failover{FailureLimit: 2, RetryAfter: tc.retry, DeadAfter: tc.dead}
				cfg.Cluster.Selector = firstSelector{}
			})
			start := time.Unix(_quarantineStartSeconds, 0)
			now := start
			c.now = func() time.Time { return now }
			a, _ := c.snapshotCluster()
			fail := func() { c.noteFailure(a[0]) }
			fail()
			fail()
			// With Eject off, routed and first-live selection intentionally differ.
			node, err := c.pickClusterNode([]byte(routeKey))
			noError(t, err)
			same(t, a[0], node)
			node, err = c.pickFirstLiveAddr()
			noError(t, err)
			same(t, a[1], node)

			c.noteSuccess(a[0])
			fail()
			isFalse(t, c.isDead(a[0]))
			fail()
			if window := tc.retry + tc.dead; window != 0 {
				now = start.Add(window - 1)
				isTrue(t, c.isDead(a[0]))
				now = start.Add(window)
				isFalse(t, c.isDead(a[0]))
			} else {
				const yearsLater, monthsLater = 100, 0
				now = start.AddDate(yearsLater, monthsLater, 0)
				isTrue(t, c.isDead(a[0]))
				c.noteSuccess(a[0])
				isFalse(t, c.isDead(a[0]))
			}
			fail()
			isFalse(t, c.isDead(a[0]))
		})
	}
}

func TestPreparedRoutesObserveQuarantineExpiry(t *testing.T) {
	routeKey := "k"
	firstValue := "first"
	secondValue := "second"
	for _, kind := range []string{"text", "meta"} {
		t.Run(kind, func(t *testing.T) {
			first, second := startFakeMemcached(t), startFakeMemcached(t)
			c := testClient(t, first.Addr()+","+second.Addr(), func(cfg *Config) {
				cfg.Failover = Failover{
					FailureLimit: 1,
					RetryAfter:   time.Second,
					DeadAfter:    time.Second,
					Eject:        true,
				}
				cfg.Cluster.Selector = firstSelector{}
			})
			start := time.Unix(_quarantineStartSeconds, 0)
			now := start
			c.now = func() time.Time { return now }
			key := []byte(routeKey)
			servers := c.Servers()
			noError(
				t,
				c.On(servers[0]).Store(t.Context(), Item{Key: key, Value: []byte(firstValue)}),
			)
			noError(
				t,
				c.On(servers[1]).Store(t.Context(), Item{Key: key, Value: []byte(secondValue)}),
			)
			a, _ := c.snapshotCluster()
			c.noteFailure(a[0])

			var read func() []byte
			if kind == "text" {
				var got GetResult
				batch, err := c.Pipeline().Get(key, &got, GetOpts{}, nil).Prepare()
				noError(t, err)
				t.Cleanup(func() { noError(t, batch.Close()) })
				read = func() []byte {
					noError(t, batch.Run(t.Context()))
					return got.Value
				}
			} else {
				got := make([]MetaResult, 1)
				batch, err := c.Meta().
					Prepare([]MetaOp{{Key: key, Get: &MetaGet{Return: MetaGetReturn{Value: true}}}}, got)
				noError(t, err)
				t.Cleanup(func() { noError(t, batch.Close()) })
				read = func() []byte {
					noError(t, batch.Run(t.Context()))
					return got[0].Item.Value
				}
			}
			equal(t, []byte(secondValue), read())
			now = start.Add(time.Second)
			equal(t, []byte(secondValue), read())
			now = start.Add(2 * time.Second)
			// No readiness read or retry is needed to invalidate the prepared route.
			equal(t, []byte(firstValue), read())
		})
	}
}

func TestQuarantineAllDeadFallback(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211,127.0.0.1:11212", func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Cluster.Selector = firstSelector{}
	})
	a := mustClusterAddrs(t, c, 1)
	for _, node := range a {
		c.noteFailure(node)
	}
	hasLen(t, c.LiveServers(), 0)
	equal(t, c.Servers(), c.DeadServers())
	got, err := c.pickClusterNode([]byte("key"))
	noError(t, err)
	same(t, a[0], got)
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
	missingKey := "missing"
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
			key := []byte(missingKey)
			var err error
			switch mode {
			case "routed":
				err = c.Delete(ctx, key, MutateOpts{})
			case "fixed":
				err = c.On(c.Servers()[0]).Delete(ctx, key, MutateOpts{})
			case "first live":
				var opts MutateOpts
				req, resp, buildErr := buildDeleteCommand(key, opts.Extra, opts.NoReply)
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
	routeKey := "k"
	healthyValue := "healthy"
	for _, mode := range []string{"node", "session"} {
		t.Run(mode, func(t *testing.T) {
			good := startFakeMemcached(t)
			left, right := net.Pipe()
			defer func() { _ = left.Close(); _ = right.Close() }()
			oldConn := &retirementReadConn{
				Conn:    left,
				reading: make(chan struct{}),
				failed:  make(chan struct{}),
				release: make(chan struct{}),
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
			key := []byte(routeKey)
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
			go func() { done <- get(ctx, key, &GetResult{}, GetOpts{}) }()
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
			noError(t, pin.Store(ctx, Item{Key: key, Value: []byte(healthyValue)}))
			var dst GetResult
			noError(t, pin.Get(ctx, key, &dst, GetOpts{}))
			equal(t, []byte(healthyValue), dst.Value)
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
	original := mustClusterAddrs(t, c, 1)
	noError(t, c.SetServers([]Server{{Address: second}, {Address: first}}))
	c.recordNodeOutcome(ctx, original[0], ErrTransport)
	equal(t, []Server{{Network: "tcp", Address: first}}, c.DeadServers())
	noError(t, c.SetServers([]Server{{Address: second}}))
	noError(t, c.SetServers([]Server{{Address: first}}))
	c.recordNodeOutcome(ctx, original[0], ErrTransport)
	hasLen(t, c.DeadServers(), 0)
	current := mustClusterAddrs(t, c, 1)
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
