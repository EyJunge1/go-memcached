package memcached

import (
	"context"
	"time"
)

const _minIdleRefillInterval = time.Second

// startCleanerLocked starts the idle reaper and MinIdle retry loop under mu.
// A nil cn starts the loop without supplying a socket expiry deadline.
func (p *connPool) startCleanerLocked(cn wireConn) {
	if p.closed.Load() || (!p.maintainsMinIdle() && (p.shortestIdleTimeLocked() <= 0 || p.open.Load() == 0)) {
		return
	}
	if p.cleanerCh == nil {
		p.cleanerCh = make(chan struct{}, 1)
		p.cleanerWG.Add(1)
		p.cleanerNext = time.Time{}
		go p.connectionsCleaner(p.cleanerCh)
		return
	}
	if cn == nil || p.cleanerNext.IsZero() {
		return // no new expiry deadline, or a scan is already pending
	}
	var earlier bool
	if p.maxLifetime > 0 {
		d, expired := cn.expired(p.cleanerNext.Add(-p.maxLifetime))
		earlier = expired || d < 0
	}
	if !earlier && p.maxIdleTime > 0 {
		d, idle := cn.idle(p.cleanerNext.Add(-p.maxIdleTime))
		earlier = idle || d < 0
	}
	if earlier {
		// Only one wake can be pending: the cleaner drains it under mu
		// before publishing the next scan time.
		p.cleanerNext = time.Time{}
		p.cleanerCh <- struct{}{}
	}
}

// connectionsCleaner periodically reaps aged idle sockets and restores MinIdle.
func (p *connPool) connectionsCleaner(wake <-chan struct{}) {
	defer p.cleanerWG.Done()
	const minPollInterval = time.Second
	t := time.NewTimer(0)
	defer t.Stop()

	for {
		select {
		case <-t.C:
		case <-wake:
		case <-p.closedCh:
			p.mu.Lock()
			p.cleanerCh = nil
			p.mu.Unlock()
			return
		}

		p.mu.Lock()
		ageInterval := p.shortestIdleTimeLocked()
		minIdle := p.maintainsMinIdle()
		if p.closed.Load() || (!minIdle && (p.open.Load() == 0 || ageInterval <= 0)) {
			p.cleanerCh = nil
			p.mu.Unlock()
			return
		}

		// Poll at a bounded rate when no idle socket supplies a deadline.
		// A return and the timer can race to request the same scan.
		select {
		case <-wake:
		default:
		}
		started := time.Now()
		now := resolveClock(p.now)()
		d := max(ageInterval, minPollInterval)
		if minIdle {
			d = min(d, _minIdleRefillInterval)
		}
		var closing []wireConn
		if ageInterval > 0 {
			d, closing = p.pruneIdleLocked(d, now)
		}
		p.cleanerNext = now.Add(d)
		next := started.Add(d)
		p.mu.Unlock()

		p.closeReaped(closing)
		p.scheduleMinIdle()

		if p.closed.Load() {
			p.mu.Lock()
			p.cleanerCh = nil
			p.mu.Unlock()
			return
		}

		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		t.Reset(max(time.Until(next), time.Nanosecond))
	}
}

// shortestIdleTimeLocked returns the smaller enabled of maxLifetime and maxIdleTime.
func (p *connPool) shortestIdleTimeLocked() time.Duration {
	if p.maxIdleTime <= 0 {
		return p.maxLifetime
	}
	if p.maxLifetime <= 0 {
		return p.maxIdleTime
	}

	return min(p.maxLifetime, p.maxIdleTime)
}

// connectionCleanerRunLocked drops idle-aged and lifetime-expired sockets and keeps survivors.
func (p *connPool) connectionCleanerRunLocked(d time.Duration) (time.Duration, []wireConn) {
	return p.pruneIdleLocked(d, resolveClock(p.now)())
}

func (p *connPool) pruneIdleLocked(d time.Duration, now time.Time) (time.Duration, []wireConn) {
	var closing []wireConn
	kept := p.idle[:0]
	var idleSince, expiredSince time.Time
	checkIdle := p.maxIdleTime > 0
	checkLife := p.maxLifetime > 0
	if checkIdle {
		idleSince = now.Add(-p.maxIdleTime)
	}
	if checkLife {
		expiredSince = now.Add(-p.maxLifetime)
	}

	for _, c := range p.idle {
		if c == nil {
			continue
		}
		shouldClose := false
		if checkIdle {
			if d2, ok := c.idle(idleSince); ok || d2 == 0 {
				shouldClose = true
				p.closedIdleAge++
			} else if d2 < d {
				d = d2
			}
		}
		if !shouldClose && checkLife {
			if d2, ok := c.expired(expiredSince); ok {
				shouldClose = true
				p.closedLifetime++
			} else if d2 < d {
				d = d2
			}
		}
		if shouldClose {
			closing = append(closing, c)
		} else if len(kept) >= p.maxIdle {
			closing = append(closing, c)
			p.closedIdleCap++
		} else {
			kept = append(kept, c)
		}
	}
	clear(p.idle[len(kept):])
	p.idle = kept
	return d, closing
}

// connPoolStats is occupancy and eviction counters for one node pool.
type connPoolStats struct {
	TotalConns int
	IdleConns  int
	MaxOpen    int
	MaxIdle    int

	IdleHits   int64
	IdleMisses int64

	closedIdleCap  int64
	closedIdleAge  int64
	closedLifetime int64
}

// stats returns a snapshot of open, idle, and eviction counters.
func (p *connPool) stats() *connPoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &connPoolStats{
		TotalConns:     int(p.open.Load()),
		IdleConns:      len(p.idle),
		MaxOpen:        p.maxOpen,
		MaxIdle:        p.maxIdle,
		IdleHits:       p.idleHits,
		IdleMisses:     p.idleMisses,
		closedIdleCap:  p.closedIdleCap,
		closedIdleAge:  p.closedIdleAge,
		closedLifetime: p.closedLifetime,
	}
}

// ensureMinIdle tops up the idle set while each dial makes progress.
func (p *connPool) ensureMinIdle(ctx context.Context) {
	p.warmup(ctx, p.minIdle)
}

func (p *connPool) warmup(ctx context.Context, n int) {
	target := min(n, p.maxIdle)
	if target <= 0 {
		return
	}
	previousIdle := -1
	for {
		p.mu.Lock()
		idle := len(p.idle)
		// put can return nil without growing the idle set, and concurrent
		// checkouts can take the new socket before we observe it.
		if idle <= previousIdle || idle >= target || !p.reserveOpenSlotLocked() {
			p.mu.Unlock()
			return
		}
		previousIdle = idle
		p.mu.Unlock()
		cn, err := p.dialReserved(ctx, false /* stream */)
		if err != nil {
			return
		}
		if err := p.put(cn); err != nil {
			return
		}
	}
}

// warmOnCheckout preserves first-checkout prefill for classic requests.
func (p *connPool) warmOnCheckout(ctx context.Context) {
	if p.minIdle <= 0 || p.warmed.Load() {
		return
	}
	p.mu.Lock()
	if p.warmed.Load() || !p.beginMinIdleLocked() {
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	p.refillMinIdle(ctx)
}

// scheduleMinIdle lets the cleaner and shared requests request classic idle
// sockets without waiting for a dial or starting concurrent refills.
func (p *connPool) scheduleMinIdle() {
	if p.minIdle <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.beginMinIdleLocked() {
		return
	}
	p.cleanerWG.Add(1)
	go func() {
		defer p.cleanerWG.Done()
		p.refillMinIdle(p.lifeCtx)
	}()
}

func (p *connPool) maintainsMinIdle() bool { return p.minIdle > 0 && p.maxIdle > 0 }

func (p *connPool) beginMinIdleLocked() bool {
	if p.closed.Load() || p.warming || len(p.idle) >= min(p.minIdle, p.maxIdle) || int(p.open.Load()) >= p.maxOpen || time.Now().Before(p.refillAfter) {
		return false
	}
	p.warming = true
	p.warmed.Store(true)
	p.startCleanerLocked(nil)
	return true
}

func (p *connPool) refillMinIdle(ctx context.Context) {
	defer func() {
		p.mu.Lock()
		p.warming = false
		// Early cleaner wakes or shared traffic must not hammer a failed dial.
		p.refillAfter = time.Now().Add(_minIdleRefillInterval)
		p.mu.Unlock()
	}()
	p.ensureMinIdle(ctx)
}
