package memcached

import (
	"context"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	_sourceSlabClass      = 1
	_destinationSlabClass = 2
)

func TestParseWatchGID(t *testing.T) {
	equal(t, ^uint64(0), parseWatchEvent("gid=18446744073709551615").GID)
	const overflow = "18446744073709551616"
	event := parseWatchEvent("gid=" + overflow)
	equal(t, uint64(0), event.GID)
	equal(t, overflow, event.Raw["gid"])
}

func TestParseWatchTS(t *testing.T) {
	const watchSeconds = 100
	equal(t, time.Unix(watchSeconds, 0), parseWatchTS("100"))
	equal(t, time.Unix(watchSeconds, 789*1000), parseWatchTS("100.000789"))
	equal(t, time.Unix(1619123456, 123*1000), parseWatchTS("1619123456.123"))
	equal(t, time.Unix(watchSeconds, 0), parseWatchTS("100.1000000"))
	equal(t, time.Time{}, parseWatchTS("not-a-ts"))
}

func TestAdminStatsSizesClearsDestOnError(t *testing.T) {
	client := testClient(t, "127.0.0.1:1", func(cfg *Config) { cfg.AllowAdmin = true })
	dst := []Stat{{Name: []byte("stale")}}
	err := mustAdminOn(t, client).StatsSizes(context.Background(), &dst)
	isError(t, err)
	equal(t, 0, len(dst))
}

func TestAdminLRUAndStreamPreflight(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, ErrTransport
		}
	})
	a := mustAdmin(t, c)
	on := mustAdminOn(t, c)
	live, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stopExpired := context.WithDeadline(t.Context(), time.Time{})
	defer stopExpired()

	check := func(on *AdminNode, ctx context.Context, want error) {
		t.Helper()
		dst := []Stat{{Name: []byte("previous"), Value: []byte("value")}}
		isErrorIs(t, on.StatsDetail(ctx, 0, &dst), want)
		isErrorIs(t, on.StatsDetail(ctx, StatsDetailModeOn, nil), want)
		isErrorIs(t, on.StatsSizes(ctx, nil), want)
		isErrorIs(t, on.SetSlabsAutomove(ctx, 0), want)
		isErrorIs(t, on.SetLRUMode(ctx, "other"), want)
		const hotPercent, warmPercent, ageFactor = 20, 40, 1.5
		isErrorIs(t, on.TuneLRU(ctx, -1, warmPercent, ageFactor, ageFactor), want)
		for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			isErrorIs(t, on.TuneLRU(ctx, hotPercent, warmPercent, invalid, ageFactor), want)
			isErrorIs(t, on.TuneLRU(ctx, hotPercent, warmPercent, ageFactor, invalid), want)
		}
		isErrorIs(t, on.SetLRUCrawlerMode(ctx, 0), want)
		isErrorIs(t, on.SetLRUCrawlerSleep(ctx, -time.Second), want)
		isErrorIs(t, on.CrawlLRU(ctx, "hash"), want)
		watch, err := on.Watch(ctx, WatchTopic("unknown"))
		isErrorIs(t, err, want)
		isTrue(t, watch == nil)
		meta, err := on.LRUCrawlerMetaDump(ctx, "bad selector")
		isErrorIs(t, err, want)
		isTrue(t, meta == nil)
		mg, err := on.LRUCrawlerMgDump(ctx, "bad selector")
		isErrorIs(t, err, want)
		isTrue(t, mg == nil)
		if want != ErrInvalidArgument {
			isErrorIs(t, on.StatsDetail(ctx, StatsDetailModeOn, &dst), want)
			isErrorIs(t, on.StatsDetail(ctx, StatsDetailModeDump, &dst), want)
			isErrorIs(t, on.StatsSizes(ctx, &dst), want)
			isErrorIs(t, on.ResetStats(ctx), want)
			isErrorIs(t, on.ReassignSlabs(ctx, _sourceSlabClass, _destinationSlabClass), want)
			isErrorIs(t, on.SetLRUTempTTL(ctx, -time.Second), want)
			isErrorIs(t, on.SetLRUCrawlerToCrawl(ctx, 1), want)
		}
		equal(t, []Stat{{Name: []byte("previous"), Value: []byte("value")}}, dst)
	}
	check(on, live, ErrInvalidArgument)
	check(on, canceled, context.Canceled)
	check(on, expired, context.DeadlineExceeded)
	check(a.On(Server{}), canceled, ErrAdminTargetRequired)
	check(a.On(Server{Address: "127.0.0.1:11212"}), canceled, ErrInvalidAddress)
	check(nil, canceled, ErrClosed)
	check(&AdminNode{}, canceled, ErrClosed)
	check(&AdminNode{c: &Client{}}, canceled, ErrClosed)
	_, err := on.Watch(context.Background(), WatchTopicFetchers)
	isErrorIs(t, err, ErrDeadlineRequired)
	_, err = on.LRUCrawlerMetaDump(context.Background(), "hash")
	isErrorIs(t, err, ErrDeadlineRequired)
	_, err = on.LRUCrawlerMgDump(context.Background(), "1,3")
	isErrorIs(t, err, ErrDeadlineRequired)
	noError(t, c.Close())
	check(on, canceled, ErrClosed)
	check(a.On(Server{}), canceled, ErrClosed)
	equal(t, int32(0), dials.Load())
}

func TestAdminRequiresOptIn(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	_, err := client.Admin()
	isErrorIs(t, err, ErrAdminNotEnabled)
}

func TestAdminSyncCommands(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)

	ctx := context.Background()
	noError(t, admin.SetVerbosity(ctx, 1, AdminOpts{}))
	noError(t, admin.SetCacheMemLimit(ctx, 64, AdminOpts{}))
	noError(t, admin.SetSlabsAutomove(ctx, SlabsAutomoveModeNormal))
	noError(t, admin.SetLRUMode(ctx, LRUModeSegmented))
	const hotPercent, warmPercent, ageFactor = 20, 40, 2
	noError(t, admin.TuneLRU(ctx, hotPercent, warmPercent, ageFactor, ageFactor))
	noError(t, admin.SetLRUTempTTL(ctx, 60*time.Second))
	noError(t, admin.SetLRUCrawlerMode(ctx, LRUCrawlerModeEnabled))
	noError(t, admin.SetLRUCrawlerSleep(ctx, 100*time.Microsecond))
	noError(t, admin.SetLRUCrawlerToCrawl(ctx, 10))
	noError(t, admin.CrawlLRU(ctx, "all"))
	noError(t, admin.ReassignSlabs(ctx, _sourceSlabClass, _destinationSlabClass))
	isErrorIs(t, admin.ReassignSlabs(ctx, _sourceSlabClass, 999), ErrBusy)
	isErrorIs(t, admin.ReassignSlabs(ctx, _destinationSlabClass, _destinationSlabClass), ErrSame)
	isErrorIs(t, admin.SetLRUMode(ctx, LRUMode("flat\r\nshutdown")), ErrInvalidArgument)
	isErrorIs(t, admin.CrawlLRU(ctx, "all\r\nwatch"), ErrInvalidArgument)
	isErrorIs(t, admin.CrawlLRU(ctx, "hash"), ErrInvalidArgument)
	isErrorIs(t, admin.Shutdown(ctx, ShutdownMode(0)), ErrInvalidArgument)
	isErrorIs(t, admin.SetLRUCrawlerMode(ctx, LRUCrawlerMode(0)), ErrInvalidArgument)
	isErrorIs(t, admin.SetSlabsAutomove(ctx, SlabsAutomoveMode(0)), ErrInvalidArgument)
	noError(t, admin.Shutdown(ctx, ShutdownModeImmediate))
}

func TestAdminWatchRequiresDeadline(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	_, err := admin.Watch(context.Background(), WatchTopicFetchers)
	isErrorIs(t, err, ErrDeadlineRequired)
}

func TestAdminAllBroadcast(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
	})
	all := mustAdmin(t, client).All()
	ctx := context.Background()
	noError(t, all.SetVerbosity(ctx, 1, AdminOpts{}))
	noError(t, all.SetCacheMemLimit(ctx, 32, AdminOpts{}))
}

func TestAdminAllQuietBroadcast(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
	})
	all := mustAdmin(t, client).All()
	ctx := context.Background()
	noError(t, all.SetVerbosity(ctx, 1, AdminOpts{NoReply: true}))
	waitLastCmdContains(t, a, "verbosity 1 noreply")
	waitLastCmdContains(t, b, "verbosity 1 noreply")
	noError(t, all.SetCacheMemLimit(ctx, 32, AdminOpts{NoReply: true}))
	waitLastCmdContains(t, a, "cache_memlimit 32 noreply")
	waitLastCmdContains(t, b, "cache_memlimit 32 noreply")
}

func TestAdminVerbosityRejectsNegative(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	ctx := context.Background()
	isErrorIs(t, mustAdminOn(t, client).SetVerbosity(ctx, -1, AdminOpts{}), ErrInvalidArgument)
	isErrorIs(t, mustAdmin(t, client).All().SetVerbosity(ctx, -1, AdminOpts{}), ErrInvalidArgument)
}

func TestAdminOnUnknownServer(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	err := mustAdmin(
		t,
		client,
	).On(Server{Address: "127.0.0.1:1"}).
		SetVerbosity(context.Background(), 1, AdminOpts{})
	isErrorIs(t, err, ErrInvalidAddress)
}

func TestAdminWatchAndDumps(t *testing.T) {
	srv := startFakeMemcached(t)
	srv.mu.Lock()
	srv.dumpSendOK = true
	srv.mu.Unlock()
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	watch := mustWatch(ctx, t, admin, WatchTopicFetchers)
	defer func() { _ = watch.Close() }()
	ev := <-watch.Events
	equal(t, "foo", ev.Raw["key"])
	equal(t, uint64(1), ev.GID)
	equal(t, time.Unix(100, 789*1000), ev.TS)
	// Release the dedicated watch conn before dumps (Close is idempotent with defer).
	noError(t, watch.Close())
	cancel()

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	meta := mustMetaDump(ctx2, t, admin)
	defer func() { _ = meta.Close() }()
	row := <-meta.Entries
	equal(t, "foo", row.Fields["key"])
	_, ok := <-meta.Entries
	isFalse(t, ok)
	noError(t, meta.Err())

	mg := mustMgDump(ctx2, t, admin, "all")
	defer func() { _ = mg.Close() }()
	line := <-mg.Entries
	equal(t, "mg foo", line.Line)
}

func TestAdminDumpWithoutLaunchOK(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	meta := mustMetaDump(ctx, t, admin)
	defer func() { _ = meta.Close() }()
	row := <-meta.Entries
	equal(t, "foo", row.Fields["key"])
	_, ok := <-meta.Entries
	isFalse(t, ok)
	noError(t, meta.Err())

	mg := mustMgDump(ctx, t, admin, "all")
	defer func() { _ = mg.Close() }()
	line := <-mg.Entries
	equal(t, "mg foo", line.Line)
}

func TestAdminDumpBusy(t *testing.T) {
	srv := startFakeMemcached(t)
	srv.mu.Lock()
	srv.dumpBusy = true
	srv.mu.Unlock()
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := admin.LRUCrawlerMetaDump(ctx, "all")
	isErrorIs(t, err, ErrBusy)
}

func TestAdminWatchCancelDiscardsConn(t *testing.T) {
	srv := startFakeMemcached(t)
	var dials atomic.Int32
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.Pool.MaxIdle = 4
		cfg.Pool.MaxOpen = 100
		cfg.Transport.Dial = func(_ context.Context, network, address string) (net.Conn, error) {
			dials.Add(1)
			return net.Dial(network, address)
		}
	})
	admin := mustAdminOn(t, client)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	watch := mustWatch(ctx, t, admin, WatchTopicMutations)
	<-watch.Events
	afterWatch := dials.Load()
	noError(t, watch.Close()) // waits for reader; dedicated conn is discarded
	cancel()
	err := client.Version(context.Background(), new([]byte))
	noError(t, err)
	if dials.Load() <= afterWatch {
		t.Fatalf(
			"watch cancel should discard the conn; dials watch=%d after=%d",
			afterWatch,
			dials.Load(),
		)
	}
}

func TestAdminWatchCloseJoinsReader(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	watch := mustWatch(ctx, t, admin, WatchTopicFetchers)
	<-watch.Events
	done := make(chan struct{})
	go func() {
		_ = watch.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WatchStream.Close did not join reader")
	}
}

func TestAdminWatchLineCap(t *testing.T) {
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	var wg sync.WaitGroup
	wg.Go(func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		buf := make([]byte, 64)
		_, _ = cn.Read(buf)
		_, _ = cn.Write([]byte("OK\r\n"))
		huge := make([]byte, _adminStreamLineLimit+8)
		for i := range huge {
			huge[i] = 'x'
		}
		_, _ = cn.Write(huge)
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	client := testClient(t, ln.Addr().String(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	watch := mustWatch(ctx, t, admin, WatchTopicFetchers)
	defer func() { _ = watch.Close() }()
	ev, ok := <-watch.Events
	isTrue(t, ok)
	isErrorIs(t, ev.Err, ErrMalformedResponse)
}

func TestAdminDumpSendFails(t *testing.T) {
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	var wg sync.WaitGroup
	wg.Go(func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		_ = cn.Close()
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	client := testClient(t, ln.Addr().String(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := admin.LRUCrawlerMetaDump(ctx, "all")
	isErrorIs(t, err, ErrTransport)
}

func TestAdminDumpOKThenError(t *testing.T) {
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	var wg sync.WaitGroup
	wg.Go(func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		buf := make([]byte, 64)
		_, _ = cn.Read(buf)
		_, _ = cn.Write([]byte("OK\r\nERROR locked try again later\r\n"))
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	client := testClient(t, ln.Addr().String(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := admin.LRUCrawlerMetaDump(ctx, "all")
	isErrorIs(t, err, ErrCommandError)
}

func TestAdminWatchAfterClose(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	admin := mustAdminOn(t, client)
	noError(t, client.Close())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := admin.Watch(ctx, WatchTopicFetchers)
	isErrorIs(t, err, ErrClosed)
}

func TestAdminShutdownEmptyReplyOK(t *testing.T) {
	addr, _ := startCmdServer(t, func(_ []string) string {
		return ""
	})
	client := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
	noError(t, mustAdminOn(t, client).Shutdown(context.Background(), ShutdownModeImmediate))
}
