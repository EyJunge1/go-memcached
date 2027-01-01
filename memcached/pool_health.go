package memcached

import (
	"context"
	"errors"
	"time"
)

var errHealthProbeDeadline = errors.New("health probe deadline exceeded")

// startIdleHealthPing launches a loop that versions cold idle pooled sockets
// and actively probes each node so Failover can quarantine before traffic fails.
// Close waits on healthWG after closing healthStop (Uber: goroutine lifecycle).
func (c *Client) startIdleHealthPing() {
	if c.rt == nil || c.rt.idleHealthPing <= 0 || c.rt.udp {
		return
	}
	if c.healthStop != nil {
		return
	}
	interval := c.rt.idleHealthPing
	c.healthStop = make(chan struct{}) // unbuffered stop signal
	c.healthWG.Add(1)
	go c.idleHealthLoop(interval)
}

func (c *Client) idleHealthLoop(interval time.Duration) {
	defer c.healthWG.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if c.closed.Load() {
				return
			}
			c.healthTick(interval, 2*time.Second)
		case <-c.healthStop:
			return
		}
	}
}

// healthTick runs one VERSION attempt per member. Prefer a cold idle socket
// so the active check also detects stale pooled connections.
func (c *Client) healthTick(minIdle, budget time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if c.healthStop != nil {
		select {
		case <-c.healthStop:
			return
		default:
		}
		go func() {
			select {
			case <-c.healthStop:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	addrs, _, err := c.routingSnapshot()
	if err != nil {
		return
	}
	seen := make(map[string]struct{}, len(addrs))
	for _, node := range addrs {
		if ctx.Err() != nil || c.closed.Load() {
			return
		}
		if node == nil {
			continue
		}
		id := node.id()
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		c.probeNodeHealth(ctx, node, minIdle, budget)
	}
}

func (c *Client) probeNodeHealth(
	parent context.Context,
	node *addr,
	minIdle, budget time.Duration,
) {
	ctx, cancel := context.WithTimeoutCause(parent, budget, errHealthProbeDeadline)
	defer cancel()
	pool, err := c.poolForNode(node)
	if err != nil {
		c.recordNodeOutcome(parent, node, err)
		return
	}
	cn := pool.takeColdIdle(minIdle)
	if cn == nil {
		// A probe gets one checkout; it must not spend its budget prefilling.
		cn, err = c.checkoutPool(ctx, pool)
		if err != nil {
			// A checkout timeout alone is not a strike. The dial boundary
			// distinguishes a dial using up the budget from a wait for a slot.
			c.recordNodeOutcome(parent, node, err)
			return
		}
	}
	if ctx.Err() != nil {
		_ = cn.release()
		return
	}
	c.checkHealthConn(parent, ctx, node, cn)
}

func (c *Client) checkHealthConn(parent, ctx context.Context, node *addr, cn wireConn) {
	req, resp := buildVersionCommand()
	defer releaseReqAndResp(req, resp)
	var version []byte
	resp.versionDst, resp.afterRecv = &version, mapVersionReply
	h := &connHolder{cn: cn}
	if err := c.sendOnConn(ctx, node, h, req, resp); err != nil {
		finishConn(h.cn, ErrTransport)
		// Once VERSION is in progress, expiration of the probe's own I/O
		// budget is evidence of a failure, unless the tick was stopped.
		if errors.Is(err, context.DeadlineExceeded) &&
			context.Cause(ctx) == errHealthProbeDeadline {
			err = errors.Join(ErrTransport, err)
		}
		c.recordNodeOutcome(parent, node, err)
		return
	}
	c.recordNodeOutcome(parent, node, nil)
	cn = h.cn // UDP rotation may have replaced the probe's checkout.
	// Pool return clears deadlines and retires the socket if the reset fails.
	if raw, ok := cn.(*conn); ok {
		raw.returnedAt = resolveClock(raw.now)()
	}
	_ = cn.release()
}

// takeColdIdle pops the coldest idle conn when unused for at least minIdle.
func (p *connPool) takeColdIdle(minIdle time.Duration) wireConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.idle) == 0 || p.closed.Load() {
		return nil
	}
	cn := p.idle[0]
	if cn == nil || !p.connReusable(cn) {
		return nil
	}
	if minIdle > 0 {
		if _, tooIdle := cn.idle(resolveClock(p.now)().Add(-minIdle)); !tooIdle {
			return nil
		}
	}
	copy(p.idle, p.idle[1:])
	p.idle[len(p.idle)-1] = nil
	p.idle = p.idle[:len(p.idle)-1]
	return cn
}
