package memcached

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

type recordingObserver struct {
	mu     sync.Mutex
	events []OpEvent
}

var _ Observer = (*recordingObserver)(nil)

func (o *recordingObserver) ObserveOp(_ context.Context, e OpEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, e)
}

func (o *recordingObserver) snapshot() []OpEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]OpEvent, len(o.events))
	copy(out, o.events)
	return out
}

func TestObserverNilIsZeroCost(t *testing.T) {
	ln := mustListen(t, "tcp", _testListenAddr)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		acceptClose(ln)
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	client, err := New(Config{
		Servers: []Server{{Address: ln.Addr().String()}},
		Transport: Transport{
			DialTimeout:  time.Second,
			ReadTimeout:  time.Second,
			WriteTimeout: time.Second,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if client.observer() != nil {
		t.Fatal("expected nil observer")
	}
}

func TestObserverGetReportsFinalServerAndAttempts(t *testing.T) {
	good := startFakeMemcached(t)
	setup := testClient(t, good.Addr())
	ctx := context.Background()
	key, value := []byte("k"), []byte("value")
	mustStore(ctx, t, setup, key, value)

	const bad = "127.0.0.1:1"
	obs := &recordingObserver{}
	c := testClient(t, bad+","+good.Addr(), func(cfg *Config) {
		cfg.Observer = obs
		cfg.Cluster.Selector = firstSelector{}
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Transport.RetryAttempts = 2
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == bad {
				return nil, errors.New("test dial failure")
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	var dst GetResult
	noError(t, c.Get(ctx, key, &dst, GetOpts{}))
	isTrue(t, dst.Found)
	equal(t, value, dst.Value)
	events := obs.snapshot()
	hasLen(t, events, 1)
	e := events[0]
	equal(t, OpGet, e.Op)
	noError(t, e.Err)
	equal(t, Server{Network: "tcp", Address: good.Addr()}, e.Server)
	equal(t, key, e.Key)
	equal(t, 1, e.Keys)
	equal(t, 1, e.Hits)
	equal(t, 0, e.Misses)
	equal(t, int64(len(value)), e.ResponseBytes)
	hasLen(t, e.Attempts, 2)
	equal(t, 1, e.Retries())
	equal(t, Server{Network: "tcp", Address: bad}, e.Attempts[0].Server)
	isErrorIs(t, e.Attempts[0].Err, ErrTransport)
	equal(t, e.Server, e.Attempts[1].Server)
	noError(t, e.Attempts[1].Err)
}

func TestObserverSeesStoreAndGet(t *testing.T) {
	srv := startFakeMemcached(t)

	obs := &recordingObserver{}
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Observer = obs
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mustStore(ctx, t, client, []byte("k"), []byte("v"))
	_ = mustGet(ctx, t, client, []byte("k"))

	events := obs.snapshot()
	if len(events) < 2 {
		t.Fatalf("events=%d want>=2 %#v", len(events), events)
	}
	foundSet, foundGet := false, false
	for _, e := range events {
		if e.Duration <= 0 {
			t.Fatalf("duration=%v", e.Duration)
		}
		if e.Keys < 1 {
			t.Fatalf("keys=%d", e.Keys)
		}
		switch e.Op {
		case "set":
			foundSet = true
		case "get":
			foundGet = true
		}
	}
	if !foundSet || !foundGet {
		t.Fatalf("ops missing set/get in %#v", events)
	}
}

func TestObserverSeesPipeline(t *testing.T) {
	srv := startFakeMemcached(t)

	obs := &recordingObserver{}
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Observer = obs
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Pipeline().
		Store(Item{Key: []byte("a"), Value: []byte("1")}, nil).
		Store(Item{Key: []byte("b"), Value: []byte("2")}, nil).
		Run(ctx); err != nil {
		t.Fatal(err)
	}

	var pipe OpEvent
	found := false
	for _, e := range obs.snapshot() {
		if e.Op == OpPipeline {
			pipe = e
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("no pipeline event in %#v", obs.snapshot())
	}
	if pipe.Keys != 2 {
		t.Fatalf("keys=%d want 2", pipe.Keys)
	}
	if pipe.Err != nil {
		t.Fatalf("err=%v", pipe.Err)
	}
}

func TestObserverSeesAdminAndStats(t *testing.T) {
	srv := startFakeMemcached(t)

	obs := &recordingObserver{}
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Observer = obs
		cfg.AllowAdmin = true
		cfg.AllowFlushAll = true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var stats []Stat
	if err := client.Stats(ctx, &stats); err != nil {
		t.Fatal(err)
	}
	admin, err := client.Admin()
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.On(mustServers(t, client, 1)[0]).FlushAll(ctx, FlushAllOpts{}); err != nil {
		t.Fatal(err)
	}

	snap := obs.snapshot()
	ops := make(map[string]bool, len(snap))
	for _, e := range snap {
		ops[e.Op] = true
	}
	if !ops["stats"] {
		t.Fatalf("missing stats in %#v", obs.snapshot())
	}
	if !ops["flush_all"] {
		t.Fatalf("missing flush_all in %#v", obs.snapshot())
	}
}

func TestOpNameMapsMetaWireToGoAPI(t *testing.T) {
	cases := []struct {
		cmd  []byte
		want string
	}{
		{[]byte("mg"), OpMetaGet},
		{[]byte("ms"), OpMetaSet},
		{[]byte("md"), OpMetaDelete},
		{[]byte("ma"), OpMetaArithmetic},
		{[]byte("me"), OpMetaDebug},
		{[]byte("mn"), OpMetaNoop},
		{[]byte("get"), OpGet},
		{nil, OpUnknown},
		{[]byte{}, OpUnknown},
	}
	for _, tt := range cases {
		got := opName(&request{cmd: tt.cmd})
		if got != tt.want {
			t.Fatalf("cmd=%q got %q want %q", tt.cmd, got, tt.want)
		}
	}
}

func acceptClose(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		_ = c.Close()
	}
}
