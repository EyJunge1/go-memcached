package memcached

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestVersionAllAndSetServers(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })

	ctx := context.Background()
	errVer := client.VersionAll(ctx, new([]NodeVersion))
	noError(t, errVer)

	dead := mustListen(t, _fixtureTCP, _fixtureListenAddr)
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	servers, err := ParseServers(a.Addr() + "," + deadAddr)
	noError(t, err)
	noError(t, client.SetServers(servers))
	errVer = client.VersionAll(ctx, new([]NodeVersion))
	isError(t, errVer)

	servers, err = ParseServers(a.Addr() + "," + b.Addr())
	noError(t, err)
	noError(t, client.SetServers(servers))
	errVer = client.VersionAll(ctx, new([]NodeVersion))
	noError(t, errVer)

	servers, err = ParseServers(a.Addr())
	noError(t, err)
	noError(t, client.SetServers(servers))
	errVer = client.VersionAll(ctx, new([]NodeVersion))
	noError(t, errVer)
}

func TestSetServersRequiresPrivilege(t *testing.T) {
	a := startFakeMemcached(t)
	client := testClient(t, a.Addr())
	servers, err := ParseServers(a.Addr())
	noError(t, err)
	isErrorIs(t, client.SetServers(servers), ErrSetServersNotAllowed)
}

func TestVersionAllStatsAllAndServers(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr())

	ctx := context.Background()
	servers := mustServers(t, client, 2)
	hasLen(t, servers, 2)
	equal(t, a.Addr(), servers[0].Address)

	vers, err := doVersionAll(ctx, client)
	noError(t, err)
	hasLen(t, vers, 2)
	wantVersion := []byte("fake-1.0")
	for _, v := range vers {
		equal(t, wantVersion, v.Version)
	}

	stats, err := doStatsAll(ctx, client)
	noError(t, err)
	hasLen(t, stats, 2)
	for _, st := range stats {
		v, ok := lookupStat(st.Stats, "version")
		isTrue(t, ok)
		equal(t, "fake-1.0", v)
	}

	noError(t, client.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")}))
	ps := requireMinLen(t, client.PoolStats(), 1)
	greater(t, ps[0].Total, 0)
}

func TestStatsAllAndVersionAllRejectEmptyMembership(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })
	ctx := context.Background()
	var stats []NodeStats
	var versions []NodeVersion
	noError(t, c.StatsAll(ctx, &stats))
	noError(t, c.VersionAll(ctx, &versions))
	hasLen(t, stats, 1)
	hasLen(t, versions, 1)

	noError(t, c.SetServers(nil))
	isErrorIs(t, c.StatsAll(ctx, &stats), ErrInvalidAddress)
	isErrorIs(t, c.VersionAll(ctx, &versions), ErrInvalidAddress)
	hasLen(t, stats, 0)
	hasLen(t, versions, 0)
}

func TestStatsAndVersionPreserveDestinationOnPreflight(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, ErrTransport
		}
	})
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	expired, stop := context.WithDeadline(ctx, time.Time{})
	defer stop()

	const slotCapacity = 2
	const resetCommand = "reset"
	check := func(c *Client, ctx context.Context, want error) {
		t.Helper()
		stats := make([]NodeStats, 1, slotCapacity)
		stats[0].Stats = []Stat{{Name: []byte("previous")}}
		versions := make([]NodeVersion, 1, slotCapacity)
		versions[0].Version = []byte("previous")
		statsSlot, versionSlot := &stats[0], &versions[0]
		firstStats := make([]Stat, 1, slotCapacity)
		firstStats[0].Name = []byte("previous")
		firstVersion := make([]byte, len("previous"), 16)
		copy(firstVersion, "previous")
		firstStatsSlot, firstVersionSlot := &firstStats[0], &firstVersion[0]

		isErrorIs(t, c.Stats(ctx, &firstStats, "bad token"), want)
		isErrorIs(t, c.Stats(ctx, nil, resetCommand), want)
		isErrorIs(t, c.Version(ctx, nil), want)
		if want != ErrInvalidArgument {
			isErrorIs(t, c.Stats(ctx, &firstStats), want)
			isErrorIs(t, c.Stats(ctx, &firstStats, "sizes"), want)
			isErrorIs(t, c.Version(ctx, &firstVersion), want)
		}
		equal(t, []Stat{{Name: []byte("previous")}}, firstStats)
		equal(t, "previous", string(firstVersion))
		if &firstStats[0] != firstStatsSlot || &firstVersion[0] != firstVersionSlot ||
			cap(firstStats) != slotCapacity ||
			cap(firstVersion) != 16 {
			t.Fatal("preflight replaced first-live destination storage")
		}

		isErrorIs(t, c.StatsAll(ctx, &stats, "bad token"), want)
		isErrorIs(t, c.StatsAll(ctx, nil, resetCommand), want)
		isErrorIs(t, c.VersionAll(ctx, nil), want)
		if want != ErrInvalidArgument {
			isErrorIs(t, c.StatsAll(ctx, &stats), want)
			isErrorIs(t, c.VersionAll(ctx, &versions), want)
		}
		hasLen(t, stats, 1)
		hasLen(t, versions, 1)
		if &stats[0] != statsSlot || &versions[0] != versionSlot || cap(stats) != slotCapacity ||
			cap(versions) != slotCapacity {
			t.Fatal("preflight replaced destination storage")
		}
		equal(t, []Stat{{Name: []byte("previous")}}, stats[0].Stats)
		equal(t, "previous", string(versions[0].Version))
	}

	check(c, ctx, ErrInvalidArgument)
	check(c, canceled, context.Canceled)
	check(c, expired, context.DeadlineExceeded)
	firstStats := []Stat{{Name: []byte("previous")}}
	isErrorIs(t, c.Stats(ctx, &firstStats, "sizes"), ErrAdminNotEnabled)
	equal(t, []Stat{{Name: []byte("previous")}}, firstStats)
	stats := []NodeStats{{Stats: []Stat{{Name: []byte("previous")}}}}
	isErrorIs(t, c.StatsAll(ctx, &stats, "sizes"), ErrAdminNotEnabled)
	equal(t, []NodeStats{{Stats: []Stat{{Name: []byte("previous")}}}}, stats)
	noError(t, c.Close())
	for _, c := range []*Client{nil, {}, c} {
		check(c, canceled, ErrClosed)
	}
	equal(t, int32(0), dials.Load())
}

func TestUDPStatsPreflightPreservesDestination(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "udp://127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowSetServers = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, ErrTransport
		}
	})
	ctx := t.Context()
	on := mustAdminOn(t, c)
	stats := []Stat{{Name: []byte("previous")}}
	all := []NodeStats{{Stats: []Stat{{Name: []byte("previous")}}}}
	isErrorIs(t, c.Stats(ctx, &stats, "bad token"), ErrInvalidArgument)
	isErrorIs(t, c.StatsAll(ctx, &all, "reset"), ErrAdminNotEnabled)
	isErrorIs(t, c.Stats(ctx, &stats), ErrNotSupported)
	isErrorIs(t, c.On(mustServers(t, c, 1)[0]).Stats(ctx, &stats), ErrNotSupported)
	isErrorIs(t, c.StatsAll(ctx, &all), ErrNotSupported)
	isErrorIs(t, on.StatsSizes(ctx, &stats), ErrNotSupported)
	isErrorIs(t, on.StatsDetail(ctx, StatsDetailModeOn, &stats), ErrNotSupported)
	equal(t, []Stat{{Name: []byte("previous")}}, stats)
	equal(t, []NodeStats{{Stats: []Stat{{Name: []byte("previous")}}}}, all)

	noError(t, c.SetServers(nil))
	isErrorIs(t, c.Stats(ctx, &stats), ErrInvalidAddress)
	isErrorIs(t, c.StatsAll(ctx, &all), ErrInvalidAddress)
	hasLen(t, stats, 0)
	hasLen(t, all, 0)
	equal(t, int32(0), dials.Load())
}

func TestStatsAllAndVersionAllPartialResultsUseQueriedOrder(t *testing.T) {
	for _, op := range []string{"stats", "version"} {
		t.Run(op, func(t *testing.T) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			first, _ := startCmdServer(t, func(_ []string) string {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
				if op == "stats" {
					return "STAT version first\r\nEND\r\n"
				}
				return "VERSION first\r\n"
			})
			last := startFakeMemcached(t).Addr()
			failed, _ := startCmdServer(
				t,
				func(_ []string) string { return "SERVER_ERROR test failure\r\n" },
			)
			c := testClient(
				t,
				first+","+failed+","+last,
				func(cfg *Config) { cfg.AllowSetServers = true },
			)
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var stats []NodeStats
			var versions []NodeVersion
			done := make(chan error, 1)
			go func() {
				if op == "stats" {
					done <- c.StatsAll(ctx, &stats)
				} else {
					done <- c.VersionAll(ctx, &versions)
				}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("broadcast did not reach first member")
			}
			servers := c.Servers()
			noError(t, c.SetServers([]Server{servers[2], servers[1], servers[0]}))
			close(release)
			select {
			case err := <-done:
				isErrorIs(t, err, ErrServerError)
			case <-ctx.Done():
				t.Fatal("broadcast did not finish")
			}

			if op == "stats" {
				hasLen(t, stats, 2)
				equal(t, first, stats[0].Server.Address)
				equal(t, last, stats[1].Server.Address)
				v, ok := lookupStat(stats[0].Stats, "version")
				isTrue(t, ok)
				equal(t, "first", v)
			} else {
				hasLen(t, versions, 2)
				equal(t, first, versions[0].Server.Address)
				equal(t, last, versions[1].Server.Address)
				equal(t, "first", string(versions[0].Version))
			}
		})
	}
}

func lastCmdOf(srv *fakeMemcached) string {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.lastCmd
}

func TestVersionAndStatsHitFirstLiveNotPicker(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	c := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr()+","+c.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = lastAddrPickBuilder{}
	})

	ver, err := doVersion(context.Background(), client)
	noError(t, err)
	equal(t, []byte("fake-1.0"), ver)
	equal(t, "version", lastCmdOf(a))
	if lastCmdOf(b) == "version" || lastCmdOf(c) == "version" {
		t.Fatalf("Version used picker last node, want first live")
	}

	err = doStats(context.Background(), client)
	noError(t, err)
	contains(t, lastCmdOf(a), "stats")
}

func TestVersionAndStatsSkipDeadFirstServer(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	c := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr()+","+c.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = lastAddrPickBuilder{}
		cfg.Failover = Failover{FailureLimit: 1, QuarantineDuration: time.Hour, Eject: true}
	})
	addrs := mustClusterAddrs(t, client, 1)
	client.noteFailure(addrs[0])
	hasLen(t, client.DeadServers(), 1)

	ver, err := doVersion(context.Background(), client)
	noError(t, err)
	equal(t, []byte("fake-1.0"), ver)
	equal(t, "version", lastCmdOf(b))
	if lastCmdOf(c) == "version" {
		t.Fatalf("Version retried via picker last node")
	}

	err = doStats(context.Background(), client, "items")
	noError(t, err)
	contains(t, lastCmdOf(b), "stats")
}

func TestVersionRetryReevaluatesFirstLive(t *testing.T) {
	good := startFakeMemcached(t)
	last := startFakeMemcached(t)
	client := testClient(t, "127.0.0.1:1,"+good.Addr()+","+last.Addr(), func(cfg *Config) {
		cfg.Cluster.pickBuilder = lastAddrPickBuilder{}
		cfg.Transport.MaxAttempts = 2
		cfg.Transport.DialTimeout = 50 * time.Millisecond
		cfg.Failover = Failover{FailureLimit: 1, QuarantineDuration: time.Hour, Eject: true}
	})

	ver, err := doVersion(context.Background(), client)
	noError(t, err)
	equal(t, []byte("fake-1.0"), ver)
	equal(t, "version", lastCmdOf(good))
	if lastCmdOf(last) == "version" {
		t.Fatalf("retry used last picker, want first remaining live")
	}
}

func TestCloseThenOpsReturnErrClosed(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowSetServers = true
	})
	noError(t, client.Close())
	noError(t, client.Close())

	tests := []struct {
		name string
		run  func() error
	}{
		{
			name: "version",
			run:  func() error { return client.Version(context.Background(), new([]byte)) },
		},
		{
			name: "stats",
			run:  func() error { return doStats(context.Background(), client) },
		},
		{name: "store", run: func() error {
			return client.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("v")})
		}},
		{name: "admin", run: func() error { _, err := client.Admin(); return err }},
		{name: "set servers", run: func() error { return client.SetServers(client.Servers()) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErrorIs(t, tt.run(), ErrClosed)
		})
	}
}

func TestVersionStatsDestContract(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	ctx := context.Background()

	tests := []struct {
		name string
		run  func() error
	}{
		{name: "version", run: func() error { return client.Version(ctx, nil) }},
		{name: "version all", run: func() error { return client.VersionAll(ctx, nil) }},
		{name: "stats", run: func() error { return client.Stats(ctx, nil) }},
		{name: "stats all", run: func() error { return client.StatsAll(ctx, nil) }},
		{
			name: "stats sizes",
			run:  func() error { return mustAdminOn(t, client).StatsSizes(ctx, nil) },
		},
		{name: "stats detail", run: func() error {
			return mustAdminOn(t, client).StatsDetail(ctx, StatsDetailModeOn, nil)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErrorIs(t, tt.run(), ErrInvalidArgument)
		})
	}

	const versionCapacity, statCapacity = 32, 16
	ver := make([]byte, 0, versionCapacity)
	noError(t, client.Version(ctx, &ver))
	equal(t, []byte("fake-1.0"), ver)
	equal(t, versionCapacity, cap(ver))

	all := []NodeVersion{{Version: make([]byte, 0, versionCapacity)}}
	noError(t, client.VersionAll(ctx, &all))
	hasLen(t, all, 1)
	equal(t, []byte("fake-1.0"), all[0].Version)
	equal(t, versionCapacity, cap(all[0].Version))

	stats := []Stat{{Name: make([]byte, 0, statCapacity), Value: make([]byte, 0, statCapacity)}}
	noError(t, client.Stats(ctx, &stats))
	v, ok := lookupStat(stats, "version")
	isTrue(t, ok)
	equal(t, "fake-1.0", v)
	equal(t, statCapacity, cap(stats[0].Name))
}

func TestUnixSocketRoundTrip(t *testing.T) {
	srv, path := startFakeMemcachedUnix(t)
	_ = srv
	client := testClient(t, "unix://"+path)
	ver, err := doVersion(context.Background(), client)
	noError(t, err)
	equal(t, []byte("fake-1.0"), ver)
	noError(
		t,
		client.Store(
			context.Background(),
			Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")},
		),
	)
	item := mustGet(context.Background(), t, client, []byte("k"))
	equal(t, []byte("v"), item.Value)
}
