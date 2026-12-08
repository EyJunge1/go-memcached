package memcached

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// liveAddrs drops members currently in failover quarantine, unless every member is dead.
func (c *Client) liveAddrs(addrs []*addr) []*addr {
	if len(addrs) < 2 || c.rt == nil || !c.rt.failover.Eject || c.rt.failover.FailureLimit <= 0 || !c.deadDirty.Load() {
		return addrs
	}
	now := resolveClock(c.now)()
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	dead, candidates := 0, 0
	changed := false
	for _, a := range addrs {
		if a == nil || a.isRetired() {
			continue
		}
		candidates++
		id := a.id()
		until, ok := c.deadUntil[id]
		if !ok {
			continue
		}
		if !now.Before(until) {
			delete(c.deadUntil, id)
			changed = true
			continue
		}
		dead++
	}
	if changed {
		c.healthVersion.Add(1)
	}
	c.deadDirty.Store(len(c.deadUntil) != 0)
	if dead == 0 || dead == candidates {
		return addrs
	}
	live := make([]*addr, 0, len(addrs)-dead)
	for _, a := range addrs {
		if a == nil || a.isRetired() {
			continue
		}
		if until, ok := c.deadUntil[a.id()]; !ok || !now.Before(until) {
			live = append(live, a)
		}
	}
	return live
}

// isDead reports whether node is still inside its failover quarantine window.
func (c *Client) isDead(node *addr) bool {
	if node == nil || c.rt.failover.FailureLimit <= 0 || !c.deadDirty.Load() {
		return false
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	if node.isRetired() {
		return false
	}
	id := node.id()
	until, ok := c.deadUntil[id]
	if !ok {
		return false
	}
	if resolveClock(c.now)().Before(until) {
		return true
	}
	delete(c.deadUntil, id)
	c.healthVersion.Add(1)
	c.deadDirty.Store(len(c.deadUntil) != 0)
	return false
}

// noteFailure increments the node's failure count and quarantines it once FailureLimit is reached.
func (c *Client) noteFailure(node *addr) {
	if node == nil || c.rt.failover.FailureLimit <= 0 {
		return
	}
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	if node.isRetired() {
		return
	}
	id := node.id()
	c.failCount[id]++
	c.healthDirty.Store(true)
	if c.failCount[id] >= c.rt.failover.FailureLimit {
		before, existed := c.deadUntil[id]
		until := _deadUntilRevived
		if dur := quarantineDuration(c.rt.failover, c.failCount[id]); dur > 0 {
			until = resolveClock(c.now)().Add(dur)
		}
		c.deadUntil[id] = until
		if !existed || until != before {
			c.healthVersion.Add(1)
		}
		c.deadDirty.Store(true)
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
	id := node.id()
	_, wasDead := c.deadUntil[id]
	delete(c.failCount, id)
	delete(c.deadUntil, id)
	if wasDead {
		c.healthVersion.Add(1)
	}
	c.healthDirty.Store(len(c.failCount) != 0)
	c.deadDirty.Store(len(c.deadUntil) != 0)
}

// LiveServers lists configured members that are not in failover quarantine.
// Readyz can use len(LiveServers()) > 0 (or a quorum). Unlike liveAddrs routing,
// this stays empty when every member is quarantined. With Failover off, every
// configured member is live. A closed client has no live members.
func (c *Client) LiveServers() []Server {
	addrs, _, err := c.routingSnapshot()
	if err != nil {
		return nil
	}
	if len(addrs) == 0 {
		return nil
	}
	if c.rt == nil || c.rt.failover.FailureLimit <= 0 || !c.deadDirty.Load() {
		return addrsToServers(addrs)
	}
	now := resolveClock(c.now)()
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	out := make([]Server, 0, len(addrs))
	changed := false
	for _, a := range addrs {
		if a == nil || a.isRetired() {
			continue
		}
		id := a.id()
		until, ok := c.deadUntil[id]
		if !ok {
			out = append(out, addrToServer(a))
			continue
		}
		if !now.Before(until) {
			delete(c.deadUntil, id)
			changed = true
			out = append(out, addrToServer(a))
			continue
		}
	}
	if changed {
		c.healthVersion.Add(1)
	}
	c.deadDirty.Store(len(c.deadUntil) != 0)
	return out
}

// DeadServers lists members that are in failover quarantine right now.
func (c *Client) DeadServers() []Server {
	addrs, _, err := c.routingSnapshot()
	if err != nil || !c.deadDirty.Load() {
		return nil
	}
	now := resolveClock(c.now)()
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	out := make([]Server, 0, len(addrs))
	changed := false
	for _, a := range addrs {
		if a == nil || a.isRetired() {
			continue
		}
		id := a.id()
		until, ok := c.deadUntil[id]
		if !ok {
			continue
		}
		if !now.Before(until) {
			delete(c.deadUntil, id)
			changed = true
			continue
		}
		out = append(out, addrToServer(a))
	}
	if changed {
		c.healthVersion.Add(1)
	}
	c.deadDirty.Store(len(c.deadUntil) != 0)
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
	if !isRetryable(err) || errors.Is(err, errMuxCanceled) || errors.Is(err, errMuxIncomplete) || c.closed.Load() || ctx.Err() != nil {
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

// _deadUntilRevived is the quarantine end when RetryAfter and DeadAfter are
// both 0: the node stays out until noteSuccess.
var _deadUntilRevived = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

// quarantineDuration returns RetryAfter, or DeadAfter once failures exceed FailureLimit.
func quarantineDuration(fo Failover, failures int) time.Duration {
	if failures > fo.FailureLimit && fo.DeadAfter > 0 {
		return fo.DeadAfter
	}
	if fo.RetryAfter > 0 {
		return fo.RetryAfter
	}
	return fo.DeadAfter
}
