package memcached

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// liveAddrs drops quarantined members when Eject is enabled and there is a live alternative.
func (c *Client) liveAddrs(addrs []*addr) []*addr {
	if len(addrs) < 2 || c.rt == nil || !c.rt.failover.Eject || c.rt.failover.FailureLimit <= 0 ||
		!c.deadDirty.Load() {
		return addrs
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	now := resolveClock(c.now)()
	dead, candidates := 0, 0
	for _, a := range addrs {
		if a == nil || a.isRetired() {
			continue
		}
		candidates++
		if c.isQuarantinedLocked(a.id(), now) {
			dead++
		}
	}
	if dead == 0 || dead == candidates {
		return addrs
	}
	live := make([]*addr, 0, len(addrs)-dead)
	for _, a := range addrs {
		if a == nil || a.isRetired() {
			continue
		}
		if _, ok := c.deadUntil[a.id()]; !ok {
			live = append(live, a)
		}
	}
	return live
}

// isDead reports whether node is still inside its failover quarantine window.
func (c *Client) isDead(node *addr) bool {
	if node == nil || !c.deadDirty.Load() {
		return false
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	if node.isRetired() {
		return false
	}
	return c.isQuarantinedLocked(node.id(), resolveClock(c.now)())
}

// isQuarantinedLocked expires quarantine and resets the strike budget together.
// A present zero deadline represents quarantine until success.
func (c *Client) isQuarantinedLocked(id string, now time.Time) bool {
	until, ok := c.deadUntil[id]
	if !ok {
		return false
	}
	if until.IsZero() || now.Before(until) {
		return true
	}
	c.clearQuarantineLocked(id)
	return false
}

func (c *Client) clearQuarantineLocked(id string) {
	_, wasDead := c.deadUntil[id]
	delete(c.failCount, id)
	delete(c.deadUntil, id)
	if wasDead {
		c.healthVersion.Add(1)
	}
	c.healthDirty.Store(len(c.failCount) != 0)
	c.deadDirty.Store(len(c.deadUntil) != 0)
}

// noteFailure increments the node's failure count and quarantines it once FailureLimit is reached.
func (c *Client) noteFailure(node *addr) {
	if node == nil || c.rt == nil || c.rt.failover.FailureLimit <= 0 {
		return
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	if node.isRetired() {
		return
	}
	id := node.id()
	now := resolveClock(c.now)()
	if c.isQuarantinedLocked(id, now) {
		return // Probe and fallback failures do not move either quarantine window.
	}
	c.failCount[id]++
	c.healthDirty.Store(true)
	fo := c.rt.failover
	if c.failCount[id] >= fo.FailureLimit {
		// With no routing change between RetryAfter and DeadAfter, only the
		// final deadline is needed. Either window can be used on its own.
		var until time.Time
		if fo.RetryAfter > 0 || fo.DeadAfter > 0 {
			until = now.Add(max(fo.RetryAfter, 0)).Add(max(fo.DeadAfter, 0))
		}
		c.deadUntil[id] = until
		c.deadDirty.Store(true)
		c.healthVersion.Add(1)
	}
}

// noteSuccess clears the node's failure count and lifts any quarantine.
func (c *Client) noteSuccess(node *addr) {
	if node == nil || c.rt == nil || c.rt.failover.FailureLimit <= 0 || !c.healthDirty.Load() {
		return
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	if node.isRetired() {
		return
	}
	c.clearQuarantineLocked(node.id())
}

// LiveServers lists configured members that are not in failover quarantine.
// Readyz can use len(LiveServers()) > 0 (or a quorum). Unlike liveAddrs routing,
// this stays empty when every member is quarantined. With Failover off, every
// configured member is live. An explicit Failover policy can report a single
// member as quarantined even though routing has no alternative. A closed
// client has no live members.
func (c *Client) LiveServers() []Server {
	return c.serversByQuarantine(false)
}

// DeadServers lists members that are in failover quarantine right now.
func (c *Client) DeadServers() []Server {
	return c.serversByQuarantine(true)
}

func (c *Client) serversByQuarantine(dead bool) []Server {
	if c == nil {
		return nil
	}
	addrs, _, err := c.routingSnapshot()
	if err != nil || len(addrs) == 0 {
		return nil
	}
	if !c.deadDirty.Load() {
		if dead {
			return nil
		}
		return addrsToServers(addrs)
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	now := resolveClock(c.now)()
	out := make([]Server, 0, len(addrs))
	for _, a := range addrs {
		if a != nil && !a.isRetired() && c.isQuarantinedLocked(a.id(), now) == dead {
			out = append(out, addrToServer(a))
		}
	}
	return out
}

// classifyDialFailure runs at the actual dial boundary: a checkout's bare
// DeadlineExceeded may instead be a caller timing out while waiting for a slot.
func classifyDialFailure(caller context.Context, err error) error {
	if err == nil {
		return nil
	}
	if context.Cause(caller) == errHealthProbeDeadline {
		return fmt.Errorf("%w: health probe dial: %w", ErrTransport, err)
	}
	if cause := caller.Err(); cause != nil {
		return cause
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: dial deadline: %w", ErrTransport, err)
	}
	return wrapTransport(err)
}

// nodeFailure reports whether the outcome is evidence of a node failure,
// independently of whether it is safe to retry the command.
func (c *Client) nodeFailure(ctx context.Context, err error) bool {
	if !isRetryable(err) || errors.Is(err, errMuxCanceled) || errors.Is(err, errMuxIncomplete) ||
		c.closed.Load() ||
		ctx.Err() != nil {
		return false
	}
	// The socket can report its deadline before the caller timer fires.
	deadline, hasDeadline := ctx.Deadline()
	return !hasDeadline || time.Now().Before(deadline)
}

func (c *Client) recordNodeOutcome(ctx context.Context, node *addr, err error) {
	if c.closed.Load() || ctx.Err() != nil {
		return
	}
	if err == nil || isKeepaliveProtocolError(err) || errors.Is(err, ErrServerError) {
		c.noteSuccess(node)
	} else if c.nodeFailure(ctx, err) {
		c.noteFailure(node)
	}
}

var errServerRetired = fmt.Errorf("server removed from membership: %w", ErrInvalidAddress)

// A retired member's pool can interrupt I/O locally. Report removal rather than
// a transport failure; do not turn completed protocol replies into errors.
func classifyRetiredOutcome(node *addr, err error) error {
	if err != nil && node.isRetired() && (isRetryable(err) || errors.Is(err, errPoolClosed)) {
		return errServerRetired
	}
	return err
}

// isRetryable reports whether err is a transport failure that dispatch may try on another attempt.
func isRetryable(err error) bool {
	if err == nil {
		return false
	}
	if isKeepaliveProtocolError(err) ||
		errors.Is(err, ErrClosed) ||
		errors.Is(err, errPoolClosed) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, ErrMalformedResponse) ||
		errors.Is(err, ErrServerError) ||
		errors.Is(err, ErrCommandError) {
		return false
	}
	return isTransportError(err)
}
