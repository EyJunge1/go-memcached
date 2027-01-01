package memcached

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

const (
	_retryBackoffCap     = 250 * time.Millisecond
	_initialAttemptLimit = 4
)

func (c *Client) dispatchFirstOrPinned(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
) error {
	if node == nil {
		return c.dispatchFirstLive(ctx, req, resp)
	}
	return c.dispatchToAddr(ctx, node, req, resp)
}

func (c *Client) dispatchFirstLive(ctx context.Context, req *request, resp *response) (err error) {
	obs := c.observer()
	maxTries := max(c.rt.maxAttempts, 1)
	var (
		start  time.Time
		node   *addr
		tryLog []Attempt
	)
	if obs != nil {
		tryLog = make([]Attempt, 0, min(maxTries, _initialAttemptLimit))
		start = time.Now()
		defer func() {
			c.observeEvent(ctx, OpEvent{
				Op:           opName(req),
				Server:       serverFromAddr(node),
				StartTime:    start,
				Duration:     time.Since(start),
				Err:          err,
				Keys:         1,
				RequestBytes: requestWireBytes(req),
				Attempts:     tryLog,
			})
		}()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	var last error
	var prev *addr
	for i := range maxTries {
		node, err = c.pickFirstLiveAddr()
		if err != nil {
			return err
		}
		if i > 0 {
			if err = c.maybeWaitRetry(ctx, prev, node, i); err != nil {
				return err
			}
			resetDispatchResponse(resp)
		}
		var attemptStart time.Time
		if obs != nil {
			attemptStart = time.Now()
		}
		phase, err := c.dispatchOnce(ctx, node, req, resp)
		err = classifyRetiredOutcome(node, err)
		if obs != nil {
			tryLog = append(tryLog, Attempt{
				Server:    serverFromAddr(node),
				StartTime: attemptStart,
				Duration:  time.Since(attemptStart),
				Err:       err,
			})
		}
		c.recordNodeOutcome(ctx, node, err)
		if err == nil || ctx.Err() != nil || !isRetryable(err) {
			return err
		}
		last = err
		prev = node
		if i+1 < maxTries && !dispatchCanRetry(node, req, resp, phase) {
			return err
		}
	}
	return last
}

// dispatchToAddr retries only on node, even if it is ejected. This also applies
// to waves whose keys have already been grouped by node.
func (c *Client) dispatchToAddr(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
) error {
	const reselect = false
	return c.dispatchWithRetry(ctx, node, req, resp, reselect, nil)
}

// dispatchRoutedToAddr may reselect after ejection for a single key routed by
// the cluster. Fanout workers must use dispatchToAddr instead.
func (c *Client) dispatchRoutedToAddr(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
) error {
	const reselect = true
	return c.dispatchWithRetry(ctx, node, req, resp, reselect, nil)
}

func (c *Client) dispatchWithRetry(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
	reselect bool,
	attempts *[]Attempt, // when non-nil, the caller owns the logical event
) (err error) {
	observe := attempts == nil && c.observer() != nil && !observeSkipped(ctx)
	logAttempts := observe || attempts != nil
	maxTries := max(c.rt.maxAttempts, 1)
	var (
		start  time.Time
		tryLog []Attempt
	)
	if logAttempts {
		tryLog = make([]Attempt, 0, min(maxTries, _initialAttemptLimit))
	}
	if observe {
		start = time.Now()
		defer func() { c.observeDispatch(ctx, start, node, req, err, tryLog) }()
	} else if attempts != nil {
		defer func() { *attempts = tryLog }()
	}
	var last error
	var prev *addr
	for i := range maxTries {
		if i > 0 {
			next, pickErr := c.retryNode(ctx, node, req, reselect)
			if pickErr != nil {
				return pickErr
			}
			node = next
			if err = c.maybeWaitRetry(ctx, prev, node, i); err != nil {
				return err
			}
			resetDispatchResponse(resp)
		}
		var attemptStart time.Time
		if logAttempts {
			attemptStart = time.Now()
		}
		phase, err := c.dispatchOnce(ctx, node, req, resp)
		err = classifyRetiredOutcome(node, err)
		if logAttempts {
			tryLog = append(tryLog, Attempt{
				Server:    serverFromAddr(node),
				StartTime: attemptStart,
				Duration:  time.Since(attemptStart),
				Err:       err,
			})
		}
		c.recordNodeOutcome(ctx, node, err)
		if err == nil || ctx.Err() != nil || !isRetryable(err) {
			return err
		}
		last = err
		prev = node
		if i+1 < maxTries && !dispatchCanRetry(node, req, resp, phase) {
			return err
		}
	}
	return last
}

func (c *Client) retryNode(
	ctx context.Context,
	node *addr,
	req *request,
	reselect bool,
) (*addr, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reselect && c.rt.failover.Eject && c.isDead(node) {
		return c.pickClusterNode(req.key)
	}
	return node, nil
}

// maybeWaitRetry pauses before a same-node retry when RetryBackoff is set.
func (c *Client) maybeWaitRetry(ctx context.Context, prev, node *addr, attemptIndex int) error {
	if c == nil || c.rt == nil || c.rt.retryBackoff <= 0 || !sameNode(prev, node) {
		return nil
	}
	return waitRetry(ctx, retryDelay(c.rt.retryBackoff, attemptIndex))
}

// sameNode reports whether a and b identify the same cluster member.
func sameNode(a, b *addr) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.id() == b.id()
}

// retryDelay returns a full-jitter pause before retry attemptIndex (1 = before 2nd try).
// delay ∈ [0, min(base*2^(attemptIndex-1), 250ms)]. base <= 0 yields 0.
func retryDelay(base time.Duration, attemptIndex int) time.Duration {
	if base <= 0 || attemptIndex < 1 {
		return 0
	}
	bound := base
	for i := 1; i < attemptIndex && bound < _retryBackoffCap; i++ {
		bound *= 2
	}
	if bound > _retryBackoffCap {
		bound = _retryBackoffCap
	}
	if bound <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(bound) + 1)) // #nosec G404 -- non-security retry jitter
}

// waitRetry sleeps for d or returns ctx.Err() if the context ends first.
func waitRetry(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// A failed Write or Flush does not prove that the server saw no bytes.
type sendPhase uint8

// A zero-initialized stream job has not started writing.
const _sendNone sendPhase = 0

const (
	_sendUncertain sendPhase = iota + 1
	_sendComplete
)

// UDP allows retries only for safe datagrams, even for a pre-send failure.
// Each dispatchOnce reserves a new ID and resets framing for its node.
func dispatchCanRetry(node *addr, req *request, resp *response, phase sendPhase) bool {
	if node != nil && isUDPNetwork(node.Network) {
		return udpRequestAllowed(req) == nil && dispatchReplaySafe(req, resp)
	}
	return phase == _sendNone || dispatchReplaySafe(req, resp)
}

// dispatchReplaySafe classifies the entire wave, not the routing verb.
func dispatchReplaySafe(req *request, resp *response) bool {
	if resp != nil && resp.metaPipeGroup != nil {
		for i := range resp.metaPipeGroup {
			p := &resp.metaPipeGroup[i]
			if !p.noop && (!p.hasGet || !metaGetReplaySafe(p.getFlags)) {
				return false
			}
		}
		return true
	}
	if isMetaGetCommand(req.cmd) {
		flags := metaGetWireFlags(req.raw)
		return metaGetReplaySafe(flags)
	}
	return idempotentReadCommand(req.cmd)
}

func resetDispatchResponse(resp *response) {
	if resp == nil {
		return
	}
	resp.rawLines = resp.rawLines[:0]
	resp.resetRetrievalDest()
	if resp.metaPipeDst != nil && resp.metaSawReply {
		invalidateMetaPipelineDest(resp.metaPipeC, resp.metaPipeDst, resp.metaPipeGroup)
		resetMetaPipeSeen(resp, len(resp.metaPipeGroup))
		resp.metaSawReply = false
	}
	if item := resp.metaItem; item != nil {
		*item = MetaItem{Value: item.Value[:0], WireKey: item.WireKey[:0], Opaque: item.Opaque[:0]}
		resp.metaFilled = false
	}
}

func classifyDispatchAcquire(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, errNoStream) || errors.Is(err, errPoolClosed) {
		return err
	}
	return wrapTransport(fmt.Errorf("alloc connection: %w", err))
}

func (c *Client) dispatchOnce(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
) (phase sendPhase, err error) {
	if err = ctx.Err(); err != nil {
		return _sendNone, err
	}
	if err = validateQuietMetaEcho(req, resp); err != nil {
		return _sendNone, err
	}
	if c.streamCount() > 0 && node != nil && !isUDPNetwork(node.Network) {
		phase, err = c.dispatchViaStream(ctx, node, req, resp)
		if !errors.Is(err, errNoStream) {
			return phase, err
		}
	}

	cn, err := c.getConn(ctx, node)
	if err != nil {
		return _sendNone, classifyDispatchAcquire(ctx, err)
	}
	defer func() {
		if err != nil && c.closed.Load() {
			finishDispatch(cn, ErrTransport)
			err = ErrClosed
			return
		}
		if err != nil && ctx.Err() != nil && phase != _sendNone {
			finishDispatch(cn, ErrTransport) // A canceled exchange may leave unread bytes.
			err = ctx.Err()
			return
		}
		finishDispatch(cn, err)
	}()

	c.enableUDPFraming(node, req, resp)
	if req.udpEnabled {
		if err = udpRequestAllowed(req); err != nil {
			return _sendNone, err
		}
		var stop func()
		h := connHolder{cn: cn}
		stop, phase, err = c.beginUDPExchange(ctx, &h, req, resp)
		cn = h.cn
		if err != nil {
			return phase, err
		}
		defer finishWaveIO(cn, stop)
	}
	if resp != nil {
		resp.maxValueBytes = c.valueLimit()
		resp.readTimeout = c.rt.readTimeout
		resp.readCtx = ctx
		resp.readConn = cn
	}

	if !req.udpEnabled {
		stop, err := prepareOpIO(ctx, cn, c.rt.readTimeout, c.rt.writeTimeout)
		if err != nil {
			return _sendNone, wrapTransport(err)
		}
		defer finishWaveIO(cn, stop)
		if err = ctx.Err(); err != nil {
			return _sendNone, err
		}
		if err = req.sendReady(ctx, cn); err != nil {
			return _sendUncertain, wrapTransport(fmt.Errorf("send: %w", err))
		}
	}
	return _sendComplete, recvDispatchReply(ctx, cn, req, resp)
}

func recvDispatchReply(ctx context.Context, cn wireConn, req *request, resp *response) error {
	if err := resp.recvStandaloneReady(ctx, cn); err != nil {
		return wrapRecvError(fmt.Errorf("recv: %w", err))
	}
	if resp.afterRecv != nil {
		if err := resp.afterRecv(resp); err != nil {
			return wrapRecvError(err)
		}
	}
	if resp.metaPipeDst != nil {
		return finishMetaWaveResults(resp, nil)
	}
	return finishMetaSingleReply(req, resp)
}

// valueLimit is the maximum VALUE/VA body the client will accept from the server.
// The limit is also capped at MaxUint32 so outbound nbytes stay on the wire.
func (c *Client) valueLimit() int {
	if c == nil || c.rt == nil || c.rt.maxValueBytes <= 0 {
		return clampValueLimit(_defaultMaxValueBytes)
	}
	return clampValueLimit(c.rt.maxValueBytes)
}

// dialDedicated opens an unpooled, client-owned TCP or Unix socket for admin streams.
func (c *Client) dialDedicated(ctx context.Context, node *addr) (wireConn, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if node == nil {
		return nil, fmt.Errorf("no available address: %w", ErrInvalidAddress)
	}
	if isUDPNetwork(node.Network) {
		return nil, fmt.Errorf("admin streams: %w", ErrNotSupported)
	}
	ctx, cancel := c.clientContext(ctx)
	defer cancel()
	cn, err := newLifecycleConn(ctx, c.lifeCtx, node, c.rt)
	if err != nil {
		if c.closed.Load() {
			return nil, ErrClosed
		}
		return nil, fmt.Errorf("newConnContext: %w", err)
	}
	cn.now = resolveClock(c.now)
	owned := &dedicatedConn{conn: cn, client: c}
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		_ = cn.closeSilent()
		return nil, ErrClosed
	}
	if c.dedicated == nil {
		c.dedicated = make(map[*dedicatedConn]struct{})
	}
	c.dedicated[owned] = struct{}{}
	c.mu.Unlock()
	if c.rt.authUser != "" || c.rt.authPass != "" {
		err = c.authenticateConn(ctx, cn, node)
	}
	if c.closed.Load() {
		err = ErrClosed
	} else if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = owned.closeSilent()
		return nil, err
	}
	return owned, nil
}

func finishDispatch(cn wireConn, err error) {
	finishConn(cn, err)
}
