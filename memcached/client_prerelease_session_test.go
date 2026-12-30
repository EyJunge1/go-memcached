package memcached

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
)

func TestSetServersRemoveBeforeFirstDial(t *testing.T) {
	a := startFakeMemcached(t)
	b := startFakeMemcached(t)
	client := testClient(t, a.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
	})

	addrs := mustClusterAddrs(t, client, 1)
	old := addrs[0]
	noError(t, client.SetServers([]Server{{Address: b.Addr()}}))

	_, err := client.getConn(context.Background(), old)
	isErrorIs(t, err, ErrInvalidAddress)
	client.mu.RLock()
	_, exists := client.connPools[old.id()]
	client.mu.RUnlock()
	isFalse(t, exists)
}

func TestSessionCloseAfterClientCloseReleasesCheckout(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr())
	session, err := client.Session(context.Background(), []byte("k"))
	noError(t, err)
	session = requirePtr(t, session)
	pool := requirePtr(t, session.cn.getConnPool())
	notNil(t, pool)
	equal(t, 1, int(pool.open.Load()))

	noError(t, client.Close())
	err = session.Store(context.Background(), Item{Key: []byte("k"), Value: []byte("v")})
	isErrorIs(t, err, ErrClosed)
	noError(t, session.Close())
	equal(t, 0, int(pool.open.Load()))
	equal(t, 0, len(pool.idle))
}

func newSingleCheckoutPool(dial func(context.Context) (wireConn, error)) *connPool {
	const maxIdle, maxOpen = 1, 1
	const maxLifetime, maxIdleTime = 0, 0
	return newConnPool(maxIdle, maxOpen, maxLifetime, maxIdleTime, dial)
}

func TestCheckoutPoolMapsErrPoolClosedToErrClosed(t *testing.T) {
	pool := newSingleCheckoutPool(createConn)
	noError(t, pool.closePool())
	client := &Client{}
	client.closed.Store(true)
	_, err := client.checkoutPool(context.Background(), pool)
	isErrorIs(t, err, ErrClosed)
}

func TestCheckoutPoolKeepsErrPoolClosedWhenClientOpen(t *testing.T) {
	pool := newSingleCheckoutPool(createConn)
	noError(t, pool.closePool())
	client := &Client{}
	_, err := client.checkoutPool(context.Background(), pool)
	isErrorIs(t, err, errPoolClosed)
}

func TestUDPConnReleaseRotatesOnEpoch(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() { _ = serverSide.Close() })
	pool := newSingleCheckoutPool(nil)
	oldEpoch := _udpRequestEpoch.Load()
	cn := &conn{
		raw:      clientSide,
		network:  "udp",
		udpEpoch: oldEpoch,
		pool:     pool,
	}
	pool.open.Store(1)
	_udpRequestEpoch.Store(oldEpoch + 1)
	t.Cleanup(func() { _udpRequestEpoch.Store(oldEpoch) })

	noError(t, cn.release())
	isTrue(t, cn.closed.Load())
	equal(t, 0, int(pool.open.Load()))
	equal(t, 0, pool.stats().IdleConns)
	noError(t, pool.closePool())
}

func TestUDPWrapRequestRotatesBeforeRecv(t *testing.T) {
	oldEpoch := _udpRequestEpoch.Load()
	t.Cleanup(func() {
		_udpRequestEpoch.Store(oldEpoch)
		_udpRequestID.Store(1)
	})

	const packetSize = 64
	var dials atomic.Int32
	freshSide, _ := net.Pipe()
	t.Cleanup(func() { _ = freshSide.Close() })

	pool := newSingleCheckoutPool(func(context.Context) (wireConn, error) {
		dials.Add(1)
		return &conn{
			raw:      freshSide,
			network:  "udp",
			udpEpoch: _udpRequestEpoch.Load(),
			udpIn:    make([]byte, packetSize),
			udpOut:   make([]byte, 0, packetSize),
		}, nil
	})

	staleSide, _ := net.Pipe()
	t.Cleanup(func() { _ = staleSide.Close() })
	stale := &conn{
		raw:      staleSide,
		network:  "udp",
		udpEpoch: oldEpoch,
		pool:     pool,
		udpIn:    make([]byte, packetSize),
		udpOut:   make([]byte, 0, packetSize),
	}
	pool.open.Store(1)

	_udpRequestEpoch.Store(oldEpoch + 1)
	client := &Client{}
	const serverAddr = "127.0.0.1:11211"
	node := newAddr("udp", serverAddr)
	node.pool.Store(pool)

	got, err := client.rotateUDPConnIfStale(context.Background(), node, stale)
	noError(t, err)
	isTrue(t, stale.closed.Load())
	equal(t, int32(1), dials.Load())
	fresh, ok := got.(*conn)
	isTrue(t, ok)
	equal(t, oldEpoch+1, fresh.udpEpoch)
	isFalse(t, udpConnEpochStale(fresh))
	noError(t, pool.discard(got))
	noError(t, pool.closePool())
}
