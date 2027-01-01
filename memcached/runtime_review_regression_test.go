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

func TestRuntimeQueuedCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
			cfg.Pool.MaxOpen, cfg.Pool.SharedStreams = 2, 1
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return local, nil }
		})
		defer func() { _ = c.Close() }()
		node := mustClusterAddrs(t, c, 1)[0]
		s := c.pickStream(node)
		// Hold the writer after its first dequeue but before text coalescing.
		s.muxMu.Lock()
		s.inFlight++
		s.muxMu.Unlock()
		first, next := make(chan error, 1), make(chan error, 1)
		item := Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")}
		go func() { first <- c.Store(context.Background(), item) }()
		awaitLifecycle(t, s.hasSpace)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { next <- c.Store(ctx, item) }()
		synctest.Wait()
		s.muxMu.Lock()
		s.inFlight--
		s.muxMu.Unlock()
		s.signalMetaIdle()
		wire := make([]byte, len("set k 0 0 1\r\nv\r\n"))
		_, err := io.ReadFull(peer, wire)
		noError(t, err)
		equal(t, "set k 0 0 1\r\nv\r\n", string(wire))
		// Even a transient dequeue would signal space and make cancellation miss.
		select {
		case <-s.hasSpace:
			t.Error("coalescing removed the cancelable successor")
		default:
		}
		cancel()
		isErrorIs(t, awaitLifecycle(t, next), context.Canceled)
		_, err = io.WriteString(peer, "STORED\r\n")
		noError(t, err)
		noError(t, awaitLifecycle(t, first))
	})
}

func TestRuntimeBroadcastLimit(t *testing.T) {
	for _, op := range []string{"version", "stats", "admin", "quiet", "flush"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var dials atomic.Int32
				gate := make(chan struct{})
				fail := errors.New("dial refused")
				c := testClient(t, "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3", func(cfg *Config) {
					cfg.AllowAdmin, cfg.AllowFlushAll = true, true
					cfg.Cluster.FanoutWorkers = 1
					cfg.Transport.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
						dials.Add(1)
						select {
						case <-gate:
							return nil, fail
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
				})
				defer func() { _ = c.Close() }()
				all := mustAdmin(t, c).All()
				done := make(chan error, 1)
				ctx := t.Context()
				go func() {
					switch op {
					case "version":
						done <- c.VersionAll(ctx, new([]NodeVersion))
					case "stats":
						done <- c.StatsAll(ctx, new([]NodeStats))
					case "admin", "quiet":
						done <- all.SetVerbosity(ctx, 1, AdminOpts{NoReply: op == "quiet"})
					case "flush":
						done <- all.FlushAll(ctx, FlushAllOpts{})
					}
				}()
				synctest.Wait()
				started := dials.Load()
				close(gate)
				isErrorIs(t, awaitLifecycle(t, done), fail)
				equal(t, int32(3), dials.Load())
				equal(t, int32(1), started)
			})
		})
	}
}

func TestRuntimeServerSpecRefresh(t *testing.T) {
	servers := []Server{
		{Network: "tcp", Address: "unix:11211"},
		{Network: "tcp", Address: "localhost:11212"},
		{Network: "tcp", Address: "[::1]:11213"},
		{Network: "unix", Address: "/tmp/memcached.sock"},
	}
	// Exercise the real spec parser without requiring a DNS record for unix.
	resolve := testRefreshResolver(func(spec string) ([]*addr, error) {
		parsed, err := parseServerSpec(spec)
		if err != nil {
			return nil, err
		}
		return serversToAddrs(parsed)
	})
	c := mustNewClient(
		t,
		Config{
			Servers:         servers,
			AllowSetServers: true,
			Cluster:         Cluster{ResolverRefresh: time.Hour, resolver: resolve},
		},
	)
	defer func() { _ = c.Close() }()
	for _, want := range [][]Server{servers, {servers[1], servers[0], servers[2]}} {
		if len(want) != len(servers) {
			noError(t, c.SetServers(want))
		}
		c.refreshMembership(false /* fromTicker */)
		noError(t, c.ResolverErr())
		equal(t, want, c.Servers())
		got, err := parseServerSpec(formatServerSpec(want))
		noError(t, err)
		equal(t, want, got)
	}
}

func TestRuntimeDiscoveryDoesNotSendDataAuth(t *testing.T) {
	disc := startFakeDiscovery(t)
	disc.setConfig(1, []string{"127.0.0.1:11211"})
	c := testClient(t, disc.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Auth = &Auth{User: "user", Pass: "pass"}
		cfg.Cluster = Cluster{
			AutoDiscovery:   true,
			ResolverRefresh: time.Hour,
			ResolveSpec:     disc.Addr(),
		}
	})
	// The fake only accepts config get cluster as the first command and closes after each response.
	noError(t, c.ResolverErr())
	disc.setConfig(2, []string{"127.0.0.1:11212"})
	c.refreshMembership(false /* fromTicker */)
	noError(t, c.ResolverErr())
	equal(t, "127.0.0.1:11212", mustServers(t, c, 1)[0].Address)
}

type runtimeCloseConn struct {
	net.Conn
	client  *Client
	entered chan struct{}
	resume  chan struct{}
	calls   atomic.Int32
}

func (r *runtimeCloseConn) Close() error {
	if r.calls.Add(1) == 1 {
		close(r.entered)
		<-r.resume
	}
	_ = r.client.Close()
	return r.Conn.Close()
}

func TestRuntimeReentrantSocketClose(t *testing.T) {
	srv := startFakeMemcached(t)
	raw := &runtimeCloseConn{entered: make(chan struct{}), resume: make(chan struct{})}
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			cn, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			raw.Conn = cn
			return raw, nil
		}
	})
	raw.client = c
	pool, err := c.poolForNode(mustClusterAddrs(t, c, 1)[0])
	noError(t, err)
	pool = requirePtr(t, pool)
	done := make(chan error, 1)
	ctx := t.Context()
	go func() { done <- c.Store(ctx, Item{Mode: StoreModeSet, Key: []byte("k"), NoReply: true}) }()
	awaitLifecycle(t, raw.entered)
	pool.mu.Lock()
	var active wireConn
	for cn := range pool.sockets {
		active = cn
		break
	}
	pool.mu.Unlock()
	if active == nil {
		close(raw.resume)
		t.Fatal("socket untracked before close completed")
	}
	other := make(chan error, 1)
	go func() { other <- active.Close() }()
	select {
	case err := <-other:
		open := pool.open.Load()
		close(raw.resume)
		noError(t, err)
		equal(t, 1, int(open))
	case <-time.After(time.Second):
		close(raw.resume)
		t.Fatal("concurrent close waited on socket wrapper")
	}
	noError(t, awaitLifecycle(t, done))
	awaitPoolReservationsReleased(t, pool)
	equal(t, int32(1), raw.calls.Load())
	isTrue(t, c.closed.Load())
}

func TestRuntimeQuietBroadcastReentrantClose(t *testing.T) {
	local, peer := net.Pipe()
	defer func() { _ = local.Close(); _ = peer.Close() }()
	raw := &runtimeCloseConn{
		Conn:    local,
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.Cluster.FanoutWorkers = 1
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return raw, nil }
	})
	raw.client = c
	pool, err := c.poolForNode(mustClusterAddrs(t, c, 1)[0])
	noError(t, err)
	pool = requirePtr(t, pool)
	all := mustAdmin(t, c).All()
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { done <- all.SetVerbosity(ctx, 1, AdminOpts{NoReply: true}) }()
	noError(t, peer.SetReadDeadline(time.Now().Add(3*time.Second)))
	wire := make([]byte, len("verbosity 1 noreply\r\n"))
	_, err = io.ReadFull(peer, wire)
	noError(t, err)
	awaitLifecycle(t, raw.entered)
	close(raw.resume)
	equal(t, "verbosity 1 noreply\r\n", string(wire))
	noError(t, awaitLifecycle(t, done))
	isErrorIs(t, all.SetVerbosity(ctx, 1, AdminOpts{}), ErrClosed)
	awaitPoolReservationsReleased(t, pool)
	equal(t, int32(1), raw.calls.Load())
	exited := make(chan struct{})
	go func() { c.fanout.workers.Wait(); close(exited) }()
	awaitLifecycle(t, exited)
}

func TestRuntimeBroadcastReentrantPartialResults(t *testing.T) {
	first, last := startFakeMemcached(t), startFakeMemcached(t)
	fail := errors.New("middle node unavailable")
	c := testClient(t, first.Addr()+",127.0.0.1:1,"+last.Addr(), func(cfg *Config) {
		cfg.Cluster.FanoutWorkers = 1
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == "127.0.0.1:1" {
				return nil, fail
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var results []NodeVersion
	var nested error
	noError(t, c.runFanout(ctx, 1, func(runCtx context.Context, _ int) {
		nested = c.VersionAll(runCtx, &results)
	}))
	isErrorIs(t, nested, fail)
	if len(results) != 2 {
		t.Fatalf("got %d partial results, want 2", len(results))
	}
	equal(t, first.Addr(), results[0].Server.Address)
	equal(t, last.Addr(), results[1].Server.Address)
}

func TestRuntimeBroadcastWaitingForWorker(t *testing.T) {
	for _, action := range []string{"cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var dials atomic.Int32
				c := testClient(t, "127.0.0.1:1,127.0.0.1:2", func(cfg *Config) {
					cfg.Cluster.FanoutWorkers = 1
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
						dials.Add(1)
						return nil, io.ErrClosedPipe
					}
				})
				defer func() { _ = c.Close() }()
				busy := make(chan error, 1)
				go func() {
					busy <- c.runFanout(context.Background(), 1, func(ctx context.Context, _ int) { <-ctx.Done() })
				}()
				synctest.Wait()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- c.VersionAll(ctx, new([]NodeVersion)) }()
				synctest.Wait()
				if action == "cancel" {
					cancel()
					isErrorIs(t, awaitLifecycle(t, done), context.Canceled)
				}
				noError(t, c.Close())
				if action == "close" {
					isErrorIs(t, awaitLifecycle(t, done), ErrClosed)
				}
				noError(t, awaitLifecycle(t, busy))
				equal(t, int32(0), dials.Load())
			})
		})
	}
}
