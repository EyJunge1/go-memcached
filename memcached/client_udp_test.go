package memcached

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUDPGetRoundTrip(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	srv.mu.Lock()
	srv.items["k"] = []byte("v")
	srv.mu.Unlock()
	client := testClient(t, srv.Addr())
	item := mustGet(context.Background(), t, client, []byte("k"))
	equal(t, []byte("v"), item.Value)
	ver, err := doVersion(context.Background(), client)
	noError(t, err)
	equal(t, []byte("fake-udp"), ver)
	var pinned []byte
	noError(t, client.On(mustServers(t, client, 1)[0]).Version(t.Context(), &pinned))
	equal(t, ver, pinned)
}

func TestUDPRejectsMutation(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	client := testClient(t, srv.Addr())
	err := client.Store(
		context.Background(),
		Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")},
	)
	isErrorIs(t, err, ErrNotSupported)
	_, err = doMetaGet(
		context.Background(),
		client,
		[]byte("k"),
		MetaGetOpts{TTL: new(ExptimeFromDuration(time.Second))},
	)
	isErrorIs(t, err, ErrNotSupported)
	_, err = doStatsAll(context.Background(), client)
	isErrorIs(t, err, ErrNotSupported)
	err = doStats(context.Background(), client)
	isErrorIs(t, err, ErrNotSupported)
	_, err = doMetaPipeline(context.Background(), client, []MetaOp{
		{Key: []byte("a"), Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
		{Key: []byte("b"), Body: []byte("v"), Set: &MetaSetOpts{}},
	})
	isErrorIs(t, err, ErrNotSupported)
}

func TestUDPMetaGetAndVersionAllAllowed(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	srv.mu.Lock()
	srv.items["k"] = []byte("v")
	srv.mu.Unlock()
	client := testClient(t, srv.Addr())
	got, err := doMetaGet(
		context.Background(),
		client,
		[]byte("k"),
		MetaGetOpts{Return: MetaGetReturn{Value: true}},
	)
	noError(t, err)
	equal(t, []byte("v"), got.Item.Value)
	errVer := client.VersionAll(context.Background(), new([]NodeVersion))
	noError(t, errVer)
}

func TestUDPMetaDebugAllowed(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	srv.mu.Lock()
	srv.items["k"] = []byte("v")
	srv.mu.Unlock()
	client := testClient(t, srv.Addr())
	item, err := doMetaDebug(context.Background(), client, []byte("k"), MetaDebugOpts{})
	noError(t, err)
	equal(t, MetaStatusME, item.Status)
	equal(t, []byte("k"), item.Key)
}

func TestUDPAdminBroadcastRejected(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	err := mustAdmin(t, client).All().SetVerbosity(context.Background(), 1, AdminOpts{})
	isErrorIs(t, err, ErrNotSupported)
}

func TestUDPLateResponseWithOldIDIgnored(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	srv.mu.Lock()
	srv.items["k"] = []byte("v")
	srv.spoofFirst = true
	srv.mu.Unlock()
	client := testClient(t, srv.Addr())
	item := mustGet(context.Background(), t, client, []byte("k"))
	equal(t, []byte("v"), item.Value)
}

func udpTestAddr(c net.Conn) (*net.UDPAddr, error) {
	addr := c.LocalAddr()
	udp, ok := addr.(*net.UDPAddr)
	if !ok || udp == nil {
		return nil, fmt.Errorf("expected UDP local address, got %T", addr)
	}
	return udp, nil
}

type udpWrapTestConn struct {
	*net.UDPConn

	writes   atomic.Int32
	closed   atomic.Bool
	hidePort bool
}

func (c *udpWrapTestConn) LocalAddr() net.Addr {
	if c.hidePort {
		return nil
	}
	return c.UDPConn.LocalAddr()
}

func (c *udpWrapTestConn) Write(b []byte) (int, error) {
	c.writes.Add(1)
	return c.UDPConn.Write(b)
}

func (c *udpWrapTestConn) Close() error {
	err := c.UDPConn.Close()
	c.closed.Store(true)
	return err
}

type udpRotationGate struct {
	context.Context

	pool   *connPool
	parked chan struct{}
	resume chan struct{}
	once   sync.Once
}

func (ctx *udpRotationGate) Err() error {
	if ctx.pool.open.Load() == 0 {
		ctx.once.Do(func() {
			close(ctx.parked)
			select {
			case <-ctx.resume:
			case <-ctx.Done():
			}
		})
	}
	return ctx.Context.Err()
}

func TestUDPConcurrentRotationReservesIDAfterCheckout(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	remote := requireType[*net.UDPAddr](t, srv.pc.LocalAddr())
	oldID, oldEpoch := _udpRequestID.Load(), _udpRequestEpoch.Load()
	t.Cleanup(func() {
		_udpRequestID.Store(oldID)
		_udpRequestEpoch.Store(oldEpoch)
	})
	_udpRequestID.Store(41)
	var retired *net.UDPAddr
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			const network = "udp4"
			if retired != nil {
				// With the first socket closed, prevent its port being selected again.
				guard, err := net.ListenUDP(network, retired)
				if err != nil {
					return nil, err
				}
				defer func() { _ = guard.Close() }()
			}
			raw, err := net.DialUDP(network, nil, remote)
			if err == nil && retired == nil {
				retired, err = udpTestAddr(raw)
				if err != nil {
					return nil, errors.Join(err, raw.Close())
				}
			}
			return raw, err
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := doVersion(ctx, c)
	noError(t, err)
	node := c.addrs[0]
	pool := node.pool.Load()
	gate := &udpRotationGate{
		Context: ctx,
		pool:    pool,
		parked:  make(chan struct{}),
		resume:  make(chan struct{}),
	}
	_udpRequestID.Store(math.MaxUint16)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	done := make(chan error, 1)
	wg.Go(func() {
		_, err := doVersion(gate, c)
		done <- err
	})
	select {
	case <-gate.parked: // A has released the pre-wrap slot but hasn't checked out again.
	case <-ctx.Done():
		t.Fatal("first request did not reach UDP rotation")
	}
	// Let B take the slot, send and return it before A resumes.
	v, err := doVersion(ctx, c)
	noError(t, err)
	equal(t, "fake-udp", string(v))
	secondID := _udpRequestID.Load()
	close(gate.resume)
	err = <-done
	hasLen(t, c.LiveServers(), 1)
	noError(t, err)
	equal(t, uint32(1), secondID)
	equal(t, uint32(2), _udpRequestID.Load())
	equal(t, pool, node.pool.Load())
	stats := requireMinLen(t, c.PoolStats(), 1)
	hasLen(t, stats, 1)
	equal(t, 1, stats[0].MaxOpen)
	equal(t, 1, stats[0].Total)
}

func TestUDPGenerationChurnStopsWithoutStrike(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	oldID, oldEpoch := _udpRequestID.Load(), _udpRequestEpoch.Load()
	t.Cleanup(func() {
		_udpRequestID.Store(oldID)
		_udpRequestEpoch.Store(oldEpoch)
	})
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
	})
	p, err := c.poolForNode(c.addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	var creates int
	create := p.createReserved
	p.createReserved = func(ctx context.Context, release func()) (wireConn, bool, error) {
		cn, pending, err := create(ctx, release)
		if err == nil {
			creates++
			// Force another allocation to wrap after the new socket gets its epoch.
			_udpRequestID.Store(math.MaxUint16)
			nextUDPRequestID()
		}
		return cn, pending, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = doVersion(ctx, c)
	isErrorIs(t, err, errUDPGeneration)
	equal(t, 4, creates) // Initial checkout plus three bounded rotation attempts.
	equal(t, 0, requireMinLen(t, c.PoolStats(), 1)[0].Total)
	hasLen(t, c.LiveServers(), 1)
}

func TestUDPRouteRejectsReboundPortAfterWrap(t *testing.T) {
	for _, wrapBeforeSecondPort := range []bool{false, true} {
		t.Run(fmt.Sprintf("different epochs=%t", wrapBeforeSecondPort), func(t *testing.T) {
			testUDPRouteRetiredPorts(t, wrapBeforeSecondPort)
		})
	}
}

func testUDPRouteRetiredPorts(t *testing.T, wrapBeforeSecondPort bool) {
	t.Helper()
	srv := startFakeMemcachedUDP(t)
	remote := requireType[*net.UDPAddr](t, srv.pc.LocalAddr())
	oldID, oldEpoch := _udpRequestID.Load(), _udpRequestEpoch.Load()
	t.Cleanup(func() {
		_udpRequestID.Store(oldID)
		_udpRequestEpoch.Store(oldEpoch)
	})
	_udpRequestID.Store(41)

	var (
		retired *net.UDPAddr
		conns   []*udpWrapTestConn
	)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1}
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			n := len(conns)
			if n != 0 && !conns[n-1].closed.Load() {
				return nil, errors.New("previous socket still open during UDP dial")
			}
			var local *net.UDPAddr
			switch n {
			case 2:
				local = retired // A, not the most recently retired endpoint B
			case 3:
				var err error
				local, err = udpTestAddr(conns[1]) // B
				if err != nil {
					return nil, err
				}
			case 1, 4, 5:
				// Prevent the kernel from picking a retired port for the fresh dial.
				for _, old := range conns[:n] {
					if old.writes.Load() == 0 {
						continue
					}
					addr, err := udpTestAddr(old)
					if err != nil {
						return nil, err
					}
					guard, err := net.ListenUDP("udp4", addr)
					if err != nil {
						return nil, err
					}
					defer func() { _ = guard.Close() }()
				}
			}
			raw, err := net.DialUDP("udp4", local, remote)
			if err != nil {
				return nil, err
			}
			if n == 0 {
				retired, err = udpTestAddr(raw)
				if err != nil {
					return nil, errors.Join(err, raw.Close())
				}
			}
			cn := &udpWrapTestConn{UDPConn: raw, hidePort: n == 4}
			conns = append(conns, cn)
			return cn, nil
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := doVersion(ctx, client)
	noError(t, err)
	if len(conns) != 1 {
		t.Fatalf("expected one UDP connection, got %d", len(conns))
	}
	equal(t, int32(1), conns[0].writes.Load())

	if wrapBeforeSecondPort {
		_udpRequestID.Store(math.MaxUint16)
	} else {
		// Retire A without wrapping, so A and B have both sent in one epoch.
		cn, acquireErr := client.getConn(ctx, client.addrs[0])
		if acquireErr != nil {
			t.Fatal(acquireErr)
		}
		noError(t, requirePtr(t, cn.getConnPool()).discard(cn))
	}
	_, err = doVersion(ctx, client)
	noError(t, err)
	hasLen(t, conns, 2)
	equal(t, int32(1), conns[1].writes.Load())

	_udpRequestID.Store(math.MaxUint16)
	for i := 2; i <= 4; i++ {
		_, err = doVersion(ctx, client)
		isErrorIs(t, err, errUDPLocal)
		hasLen(t, client.LiveServers(), 1)
		hasLen(t, conns, i+1)
		if i == 4 {
			equal(t, nil, conns[i].LocalAddr())
		} else {
			previous := requireType[*net.UDPAddr](t, conns[i-2].LocalAddr())
			current := requireType[*net.UDPAddr](t, conns[i].LocalAddr())
			equal(t, previous.Port, current.Port)
		}
		equal(t, int32(0), conns[i].writes.Load())
		isTrue(t, conns[i].closed.Load())
		stats := requireMinLen(t, client.PoolStats(), 1)
		hasLen(t, stats, 1)
		equal(t, 1, stats[0].MaxOpen)
		equal(t, 0, stats[0].Total)
	}

	v, err := doVersion(ctx, client)
	noError(t, err)
	equal(t, []byte("fake-udp"), v)
	hasLen(t, conns, 6)
	equal(t, int32(1), conns[5].writes.Load())
	equal(t, 1, requireMinLen(t, client.PoolStats(), 1)[0].Total)
	noError(t, client.Close())
	isTrue(t, conns[5].closed.Load())
}

func TestUDPReservedIsMalformed(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	srv.mu.Lock()
	srv.items["k"] = []byte("v")
	srv.reserved = true
	srv.mu.Unlock()
	client := testClient(t, srv.Addr())
	_, err := doGetMulti(context.Background(), client, [][]byte{[]byte("k")}, GetOpts{})
	isErrorIs(t, err, ErrMalformedResponse)
}

func TestUDPRejectsFlushAll(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowFlushAll = true
	})
	err := mustAdmin(t, client).All().FlushAll(context.Background(), FlushAllOpts{})
	isErrorIs(t, err, ErrNotSupported)
}

func TestWatchRejectsUDP(t *testing.T) {
	srv := startFakeMemcachedUDP(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowAdmin = true })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := mustAdminOn(t, client).Watch(ctx, WatchTopicFetchers)
	isErrorIs(t, err, ErrNotSupported)
}
