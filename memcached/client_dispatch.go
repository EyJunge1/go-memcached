package memcached

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"
)

// getConn checks out a live socket from the node's pool.
func (c *Client) getConn(ctx context.Context, node *addr) (wireConn, error) {
	pool, err := c.poolForNode(node)
	if err != nil {
		return nil, err
	}
	pool.warmOnCheckout(ctx)
	return c.checkoutPool(ctx, pool)
}

// poolForNode only publishes pool state; neither I/O nor user hooks run under c.mu.
func (c *Client) poolForNode(node *addr) (*connPool, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if node == nil {
		return nil, fmt.Errorf("nil node: %w", ErrInvalidAddress)
	}
	if p := node.pool.Load(); p != nil && !p.closed.Load() && !node.isRetired() {
		return p, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.poolForNodeLocked(node)
}

func (c *Client) poolForNodeLocked(node *addr) (*connPool, error) {
	key := node.id()
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if node.isRetired() {
		return nil, errServerRetired
	}
	if p := c.connPools[key]; p != nil {
		node.pool.Store(p)
		return p, nil
	}
	var member *addr
	for _, a := range c.addrs {
		if a != nil && a.id() == key {
			member = a
			break
		}
	}
	if member == nil {
		return nil, fmt.Errorf("server no longer configured: %w", ErrInvalidAddress)
	}

	server := addrToServer(member)
	var p *connPool
	create := func(ctx context.Context, release func()) (cn wireConn, pending bool, err error) {
		if c.rt.onDial != nil {
			start := time.Now()
			defer func() {
				c.emitPoolHook(
					c.rt.onDial,
					PoolEvent{Server: server, Err: err, Duration: time.Since(start)},
				)
			}()
		}
		return c.openPoolConn(ctx, p, member, release)
	}
	if isUDPNetwork(member.Network) {
		const udpSockets, noExpiry = 1, 0
		p = newConnPool(udpSockets, udpSockets, noExpiry, noExpiry, nil)
	} else {
		p = newConnPool(c.rt.maxIdle, c.rt.maxOpen, c.rt.maxLifetime, c.rt.maxIdleTime, nil)
		p.minIdle = c.rt.minIdle
		p.maxStreams = c.rt.sharedStreams
	}
	p.createReserved = create
	p.server = server
	p.now = resolveClock(c.now)
	if c.rt.onAcquireWait != nil {
		p.onAcquireWait = func(event PoolEvent) { c.emitPoolHook(c.rt.onAcquireWait, event) }
	}
	c.connPools[key] = p
	member.pool.Store(p)
	node.pool.Store(p)
	return p, nil
}

func (c *Client) openPoolConn(
	ctx context.Context,
	p *connPool,
	node *addr,
	release func(),
) (wireConn, bool, error) {
	switch node.Network {
	case "tcp", "tcp4", "tcp6", "unix", "udp", "udp4", "udp6":
	default:
		return nil, false, ErrInvalidNetworkProtocol
	}
	var cn *conn
	var err error
	var pending bool
	if c.rt.customDial || c.rt.tlsSet {
		cn, pending, err = dialAbandonable(ctx, node, c.rt, p.maxOpen, release)
	} else {
		cn, err = newConnContext(ctx, node, c.rt)
	}
	if err != nil {
		return nil, pending, fmt.Errorf("newConnContext: %w", err)
	}
	cn.now = resolveClock(c.now)
	if (c.rt.authUser != "" || c.rt.authPass != "") && !isUDPNetwork(node.Network) {
		// Publish for shutdown, but not for checkout. On ordinary auth failure
		// authenticateConn still gets to attempt cleanup (and the probe has a TTL).
		if !p.trackConn(cn) {
			_ = cn.closeSilent()
			return nil, false, errPoolClosed
		}
		if err = ctx.Err(); err == nil {
			err = c.authenticateConn(ctx, cn, node)
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = cn.closeSilent()
		p.untrackConn(cn)
		return nil, false, err
	}
	return cn, false, nil
}

func (c *Client) authenticateConn(ctx context.Context, cn wireConn, node *addr) error {
	if err := validateAuthPeer(cn, node, c.rt); err != nil {
		return err
	}
	if err := validAuthSecret(c.rt.authUser); err != nil {
		return err
	}
	if err := validAuthSecret(c.rt.authPass); err != nil {
		return err
	}
	return authHandshake(
		ctx,
		cn,
		c.rt.authUser,
		c.rt.authPass,
		c.rt.writeTimeout,
		c.rt.readTimeout,
	)
}

// checkoutPool leases from pool and maps a closed-client race to ErrClosed.
func (c *Client) checkoutPool(ctx context.Context, pool *connPool) (wireConn, error) {
	cn, err := pool.get(ctx)
	if c.closed.Load() {
		if cn != nil {
			_ = pool.discard(cn)
		}
		return nil, ErrClosed
	}
	return cn, err
}

// dedicatedConn unregisters when its Watch/Dump owner closes it. Client.Close
// can also close it directly to interrupt reads and writes before worker joins.
type dedicatedConn struct {
	*conn

	client *Client
}

var _ wireConn = (*dedicatedConn)(nil)

func (cn *dedicatedConn) Close() error   { return cn.closeSilent() }
func (cn *dedicatedConn) release() error { return cn.closeSilent() }

func (cn *dedicatedConn) closeSilent() error {
	err := cn.conn.closeSilent()
	cn.client.mu.Lock()
	delete(cn.client.dedicated, cn)
	cn.client.mu.Unlock()
	return err
}

// beginUDPExchange retries only generation changes that prevented a write.
// A request never keeps its ID across checkout, because another request can
// win the released slot and send first. On success, the caller stops wave I/O
// after receiving the response, before returning the checkout to the pool.
func (c *Client) beginUDPExchange(
	ctx context.Context,
	h *connHolder,
	req *request,
	resp *response,
) (func(), sendPhase, error) {
	const maxAttempts = 3
	for range maxAttempts {
		if err := ctx.Err(); err != nil {
			return nil, _sendNone, err
		}
		fresh, err := c.rotateUDPConnIfStale(ctx, nil, h.cn)
		if err != nil {
			// Rotation already discarded the stale checkout.
			h.cn = nil
			return nil, _sendNone, err
		}
		h.cn = fresh
		socket, ok := fresh.(*conn)
		if !ok || !isUDPNetwork(socket.network) {
			return nil, _sendNone, fmt.Errorf("invalid UDP checkout: %w", errUDPLocal)
		}
		epoch := socket.udpEpoch
		id := reserveUDPRequestID(epoch)
		if id == 0 {
			continue
		}
		req.udpReqID, req.udpEpoch, resp.udpReqID = id, epoch, id
		stop, err := prepareOpIO(ctx, socket, c.rt.readTimeout, c.rt.writeTimeout)
		if err != nil {
			return nil, _sendNone, wrapTransport(err)
		}
		if err = ctx.Err(); err != nil {
			finishWaveIO(socket, stop)
			return nil, _sendNone, err
		}
		if err = req.sendUDP(socket); err == nil {
			return stop, _sendComplete, nil
		}
		finishWaveIO(socket, stop)
		if errors.Is(err, errUDPGeneration) {
			continue
		}
		phase := _sendUncertain
		if errors.Is(err, errUDPLocal) || errors.Is(err, ErrNotSupported) {
			phase = _sendNone
		}
		return nil, phase, wrapTransport(fmt.Errorf("send: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return nil, _sendNone, err
	}
	return nil, _sendNone, errUDPGeneration
}

// rotateUDPConnIfStale replaces a pre-wrap socket via the same pool, which
// remembers retired ports even if another checkout wins the released slot.
func (c *Client) rotateUDPConnIfStale(
	ctx context.Context,
	_ *addr,
	cn wireConn,
) (wireConn, error) {
	if cn == nil || !udpConnEpochStale(cn) {
		return cn, nil
	}
	p := cn.getConnPool()
	if p == nil {
		_ = cn.closeSilent()
		return nil, fmt.Errorf("cannot rotate unpooled UDP connection: %w", errUDPLocal)
	}
	_ = p.discard(cn)
	fresh, err := c.checkoutPool(ctx, p)
	if err != nil {
		return nil, classifyDispatchAcquire(ctx, err)
	}
	return fresh, nil
}

// udpLocalPort compares ports rather than IP strings: wildcard binds and
// IPv4-mapped addresses must not hide reuse of the retired endpoint.
// A zero result means the transport did not expose a verifiable local port.
func udpLocalPort(cn *conn) uint16 {
	addr := cn.raw.LocalAddr()
	if udp, ok := addr.(*net.UDPAddr); ok && udp != nil {
		if udp.Port > 0 && udp.Port <= 65535 {
			return uint16(udp.Port) // #nosec G115 -- checked above
		}
		return 0
	}
	if addr != nil {
		if endpoint, err := netip.ParseAddrPort(addr.String()); err == nil {
			return endpoint.Port()
		}
	}
	return 0
}

// connHolder owns a checked-out wireConn so callers can replace it (e.g. UDP
// epoch rotation) without taking a pointer to the interface.
type connHolder struct {
	cn wireConn
}

// callFunc runs one request on an already checked-out connection. It receives
// a holder so UDP epoch rotation can replace the owned checkout safely.
type callFunc func(ctx context.Context, node *addr, conn *connHolder) error

// wrapTransport marks unclassified I/O failures as ErrTransport.
func wrapTransport(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrTransport) {
		return err
	}
	if isClassifiedNonTransport(err) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrTransport, err)
}

// isClassifiedNonTransport is true for protocol, validation, and context errors.
func isClassifiedNonTransport(err error) bool {
	return isKeepaliveProtocolError(err) ||
		errors.Is(err, errUDPLocal) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrServerError) ||
		errors.Is(err, ErrMalformedResponse) ||
		errors.Is(err, ErrInvalidArgument) ||
		errors.Is(err, ErrInvalidKey) ||
		errors.Is(err, ErrInvalidValue) ||
		errors.Is(err, ErrInvalidAddress) ||
		errors.Is(err, ErrInvalidNetworkProtocol) ||
		errors.Is(err, ErrNotSupported) ||
		errors.Is(err, ErrFlushAllNotAllowed) ||
		errors.Is(err, ErrAdminNotEnabled) ||
		errors.Is(err, ErrSetServersNotAllowed) ||
		errors.Is(err, ErrMixedTransport) ||
		errors.Is(err, ErrInsecureTLS) ||
		errors.Is(err, ErrDeadlineRequired) ||
		errors.Is(err, ErrAdminTargetRequired) ||
		errors.Is(err, ErrClosed)
}

// isTransportError reports whether err is or wraps ErrTransport.
func isTransportError(err error) bool {
	return errors.Is(err, ErrTransport)
}

// isKeepaliveProtocolError reports protocol replies that leave the connection reusable.
func isKeepaliveProtocolError(err error) bool {
	return errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrExists) ||
		errors.Is(err, ErrNotStored) ||
		errors.Is(err, ErrClientError) ||
		errors.Is(err, ErrNonexistentCommand) ||
		errors.Is(err, ErrCommandError) ||
		errors.Is(err, ErrBusy) ||
		errors.Is(err, ErrBadClass) ||
		errors.Is(err, ErrNoSpare) ||
		errors.Is(err, ErrNotFull) ||
		errors.Is(err, ErrUnsafe) ||
		errors.Is(err, ErrSame) ||
		errors.Is(err, ErrWatcherTooMany) ||
		errors.Is(err, ErrWatcherFailed) ||
		errors.Is(err, ErrMemlimitTooSmall) ||
		errors.Is(err, ErrMemlimitAdjustFailed) ||
		errors.Is(err, ErrNotStarted)
}

// wrapRecvError classifies a receive-path failure the same way as wrapTransport.
func wrapRecvError(err error) error {
	return wrapTransport(err)
}

// shouldDiscardConn reports whether err means the pooled socket can no longer be reused.
func shouldDiscardConn(err error) bool {
	if err == nil {
		return false
	}
	if isKeepaliveProtocolError(err) {
		return false
	}
	return isTransportError(err) ||
		errors.Is(err, ErrMalformedResponse) ||
		errors.Is(err, ErrServerError)
}

// finishConn returns cn to its pool, or closes it when shouldDiscardConn is true.
func finishConn(cn wireConn, err error) {
	if cn == nil {
		return
	}
	if shouldDiscardConn(err) {
		if p := cn.getConnPool(); p != nil {
			_ = p.discard(cn)
			return
		}
		_ = cn.closeSilent()
		return
	}
	_ = cn.release()
}

// udpConnEpochStale reports whether a UDP socket predates the current request-id epoch.
func udpConnEpochStale(cn wireConn) bool {
	c, ok := cn.(*conn)
	if !ok || !isUDPNetwork(c.network) {
		return false
	}
	return c.udpEpoch != _udpRequestEpoch.Load()
}
