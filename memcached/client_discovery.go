package memcached

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// startResolverRefresh launches the periodic Cluster.ResolverRefresh loop when
// that interval is set. Consecutive resolve/apply failures use capped
// exponential backoff (with jitter) instead of the fixed ticker interval; a
// successful tick resets the delay.
func (c *Client) startResolverRefresh() {
	if c.rt == nil || c.rt.resolverRefresh <= 0 {
		return
	}
	c.refreshStop = make(chan struct{})
	c.refreshWG.Add(1)
	go func() {
		defer c.refreshWG.Done()
		base := c.rt.resolverRefresh
		delay := base
		fails := 0
		timer := time.NewTimer(delay)
		defer timer.Stop()
		for {
			select {
			case <-timer.C:
				stop, applied, err := c.pollMembership(true /* fromTicker */)
				if stop {
					return
				}
				if applied {
					if err != nil {
						fails++
						delay = discoveryBackoff(base, fails)
					} else {
						fails = 0
						delay = base
					}
				}
				timer.Reset(delay)
			case <-c.refreshStop:
				return
			}
		}
	}()
}

func (c *Client) refreshMembership(fromTicker bool) (stop bool) {
	stop, _, _ = c.pollMembership(fromTicker)
	return stop
}

// pollMembership resolves and applies one tick. The applied flag indicates
// whether this result was current, including failures and unchanged membership.
func (c *Client) pollMembership(fromTicker bool) (stop, applied bool, pollErr error) {
	if c.rt == nil || c.rt.resolver == nil {
		return false, false, nil
	}
	start := time.Now()
	var configID int64
	var nodes int
	var err error
	report := true
	defer func() {
		if !report || c.observer() == nil {
			return
		}
		if !fromTicker {
			c.observeDiscovery(start, configID, nodes, err)
			return
		}
		// Close joins the refresh loop; the observer must run outside it.
		select {
		case c.poolHooks <- poolHookCall{notify: func() { c.observeDiscovery(start, configID, nodes, err) }}:
		default:
		}
	}()

	// Only auto-discovery has two poll sources (eager New and the ticker)
	// and a shared staged configuration. Serialize all the way through apply
	// and commit, not just the network fetch. Observe outside the critical section.
	ms, auto := c.rt.resolver.(*autoDiscoveryResolver)
	if auto {
		ms.pollMu.Lock()
		defer ms.pollMu.Unlock()
		defer ms.clearPending()
	}
	if c.resolverRefreshStopped() {
		err = ErrClosed
		return true, false, err
	}
	c.mu.RLock()
	token := refreshMembershipToken{spec: c.resolveSpec, version: c.clusterVersion.Load()}
	c.mu.RUnlock()
	ctx := c.lifeCtx
	if !auto {
		budget := c.rt.dialTimeout
		if budget <= 0 {
			budget = 3 * time.Second
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	var addrs []*addr
	addrs, err = c.rt.resolver.Resolve(ctx, token.spec)
	if err == nil {
		err = ctx.Err()
	}
	nodes = len(addrs)
	if auto {
		configID = ms.pendingConfigID()
	}
	report, err = c.applyServerRefresh(token, addrs, err, ms)
	return errors.Is(err, ErrClosed), report, err
}

func (c *Client) resolverRefreshStopped() bool {
	select {
	case <-c.refreshStop:
		return true
	default:
		return c.closed.Load()
	}
}

// refreshMembershipToken records the inputs of a resolver poll. The
// version also catches SetServers with a fixed spec or an A→B→A change.
// A SetServers call that leaves membership and the spec unchanged is a no-op.
type refreshMembershipToken struct {
	spec    string
	version uint64
}

func (t refreshMembershipToken) currentLocked(c *Client) bool {
	return c.resolveSpec == t.spec && c.clusterVersion.Load() == t.version
}

// applyServerRefresh publishes membership, the staged ConfigID, and resolver
// status only while the poll's input token is current. For auto-discovery,
// nil addrs with no error means the endpoint did not offer a new ConfigID.
func (c *Client) applyServerRefresh(t refreshMembershipToken, addrs []*addr, err error, auto *autoDiscoveryResolver) (bool, error) {
	c.mu.Lock()
	if c.resolverRefreshStopped() {
		c.mu.Unlock()
		return true, ErrClosed
	}
	if !t.currentLocked(c) {
		c.mu.Unlock()
		return false, nil
	}
	if err != nil || (auto != nil && addrs == nil) || c.sameRefreshMembership(addrs, auto != nil) {
		if err == nil && auto != nil && addrs != nil {
			auto.commitPending()
		}
		c.setResolverErr(err)
		c.mu.Unlock()
		return true, err
	}
	c.mu.Unlock()

	servers := addrsToServers(addrs)
	addrs, err = c.validateApplyServers(servers)
	var p picker
	var keep map[string]struct{}
	if err == nil {
		p = c.rt.pickBuilder.Build(addrs)
		keep = applyServersKeepSet(addrs)
	}

	c.mu.Lock()
	if c.resolverRefreshStopped() {
		c.mu.Unlock()
		return true, ErrClosed
	}
	if !t.currentLocked(c) {
		c.mu.Unlock()
		return false, nil
	}
	var retire func()
	if err == nil {
		if !c.sameRefreshMembership(addrs, auto != nil) {
			retire = c.replaceServerMembershipLocked(servers, addrs, p, keep, false /* updateSpec */)
		}
		if auto != nil {
			auto.commitPending()
		}
	}
	c.setResolverErr(err)
	c.mu.Unlock()
	if retire != nil {
		retire()
	}
	return true, err
}

func (c *Client) observeDiscovery(start time.Time, configID int64, nodes int, err error) {
	c.observeEvent(context.Background(), OpEvent{
		Op:       OpDiscovery,
		Duration: time.Since(start),
		Err:      err,
		Keys:     nodes,
		ConfigID: configID,
	})
}

// sameResolvedAddrs reports whether a resolver refresh returned the current
// ordered membership, avoiding picker rebuilds and address churn on no-op ticks.
func (c *Client) sameResolvedAddrs(addrs []*addr) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return sameAddrMembership(c.addrs, addrs)
}

// sameRefreshMembership is called under c.mu. Discovery advertises a node
// set; for rendezvous, keep the current order on a reorder-only poll so
// first-node operations and snapshot indices cannot change. Explicit specs
// and custom pickers may use order and must publish it.
func (c *Client) sameRefreshMembership(addrs []*addr, auto bool) bool {
	if sameAddrMembership(c.addrs, addrs) {
		return true
	}
	_, rendezvous := c.picker.(*rendezvousPicker)
	return auto && rendezvous && sameAddrSet(c.addrs, addrs)
}

// discoveryBackoff applies up to 20% downward jitter to exponential backoff,
// never polling faster than base (even when base itself exceeds the cap).
func discoveryBackoff(base time.Duration, fails int) time.Duration {
	return discoveryBackoffWithJitter(base, fails, rand.N[time.Duration]) // #nosec G404 -- only desynchronizes resolver retries.
}

func discoveryBackoffWithJitter(base time.Duration, fails int, jitter func(time.Duration) time.Duration) time.Duration {
	const capDelay = 5 * time.Minute
	if base <= 0 || base >= capDelay || fails <= 1 {
		return base
	}
	d := base
	for i := 1; i < fails && d < capDelay; i++ {
		d = min(d*2, capDelay)
	}
	return max(base, d-jitter(d/5+1))
}

// sameAddrSet compares exact dial endpoints, not pool identities, and does
// not mistake a duplicate in an unvalidated resolver result for a reorder.
func sameAddrSet(current, next []*addr) bool {
	if len(current) != len(next) {
		return false
	}
	counts := make(map[Server]int, len(current))
	for _, a := range current {
		if a == nil {
			return false
		}
		counts[addrToServer(a)]++
	}
	for _, a := range next {
		if a == nil {
			return false
		}
		s := addrToServer(a)
		if counts[s] == 0 {
			return false
		}
		counts[s]--
	}
	return true
}

func sameAddrMembership(current, next []*addr) bool {
	if len(current) != len(next) {
		return false
	}
	for i, a := range next {
		have := current[i]
		if a == nil || have == nil {
			if a != have {
				return false
			}
			continue
		}
		if a.Network != have.Network || a.Address != have.Address {
			return false
		}
	}
	return true
}
