package memcached

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// FlushAllOpts controls node-global invalidation, including keys outside
// Cluster.Namespace. The zero value flushes immediately. Use After for a
// uniform delay or Stagger for per-node delays.
type FlushAllOpts struct {
	// Delay is a legacy wire delay (relative seconds or Unix time). Nil
	// leaves the delay unset. ExptimeImmediate sends -1; ExptimeNever is
	// invalid because flush_all has no "never" mode. Prefer After.
	Delay *Exptime
	// After delays invalidation by this duration. Zero means no delay.
	// After cannot be combined with Delay or Stagger.
	After time.Duration
	// Stagger is the per-node delay step for Admin().All().FlushAll only.
	// It must be a non-negative whole number of seconds.
	Stagger time.Duration
	// NoReply adds noreply and discards the connection after send.
	// As with Client.Store, faults are probed for at most 25 ms, subject
	// to context cancellation. A nil error does not acknowledge the flush.
	NoReply bool
	// Extra appends raw wire tokens before noreply.
	Extra []string
}

// flushDelayFor returns the flush_all delay for node index i from FlushAllOpts.
func flushDelayFor(o FlushAllOpts) func(int) Exptime {
	if o.Delay != nil {
		delay := *o.Delay
		return func(int) Exptime { return delay }
	}
	now := time.Now()
	return func(i int) Exptime {
		return relAt(o.After+time.Duration(i)*o.Stagger, now)
	}
}

func flushAllOptsValid(o FlushAllOpts) error {
	if o.Stagger < 0 || o.After < 0 {
		return fmt.Errorf("flush_all delay cannot be negative: %w", ErrInvalidArgument)
	}
	if o.Stagger%time.Second != 0 {
		return fmt.Errorf("flush_all stagger must be in whole seconds: %w", ErrInvalidArgument)
	}
	if (o.Delay != nil && (o.After != 0 || o.Stagger != 0)) || (o.After != 0 && o.Stagger != 0) {
		return fmt.Errorf("flush_all Delay, After and Stagger are mutually exclusive: %w", ErrInvalidArgument)
	}
	if o.Delay != nil && *o.Delay == ExptimeNever {
		return fmt.Errorf("flush_all has no ExptimeNever; use zero options to flush immediately: %w", ErrInvalidArgument)
	}
	if err := validateOptionalExptime(o.Delay); err != nil {
		return err
	}
	return validTextExtras(o.Extra)
}

// FlushAll invalidates the entire On() node, regardless of namespace.
// Config.AllowFlushAll must be set.
func (a *AdminNode) FlushAll(ctx context.Context, o FlushAllOpts) error {
	if err := a.preflight(ctx); err != nil {
		return err
	}
	if err := flushAllOptsValid(o); err != nil {
		return err
	}
	if o.Stagger != 0 {
		return fmt.Errorf("flush_all stagger requires Admin().All(): %w", ErrInvalidArgument)
	}
	addr, c, err := a.resolveTarget()
	if err != nil {
		return err
	}
	if !c.rt.allowFlushAll {
		return ErrFlushAllNotAllowed
	}
	return c.flushAllOnAddr(ctx, addr, flushDelayFor(o)(0), o.Extra, o.NoReply)
}

// FlushAll invalidates every configured server, regardless of namespace.
func (b *AdminBroadcast) FlushAll(ctx context.Context, o FlushAllOpts) error {
	if err := b.preflight(ctx); err != nil {
		return err
	}
	if err := flushAllOptsValid(o); err != nil {
		return err
	}
	return b.c.flushAllBroadcast(ctx, o)
}

// flushAllBroadcast sends flush_all to every configured node.
func (c *Client) flushAllBroadcast(ctx context.Context, o FlushAllOpts) (err error) {
	if !c.rt.allowFlushAll {
		return ErrFlushAllNotAllowed
	}

	start := time.Now()
	addrs, err := c.broadcastSnapshot(ctx)
	defer func() { c.observeOp(ctx, start, OpFlushAll, nil, len(addrs), err) }()
	if err != nil {
		return err
	}
	if len(addrs) == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	// Validate the full schedule before sending the first destructive command.
	last := len(addrs) - 1
	if last > 0 && o.Stagger > time.Duration(math.MaxInt64/int64(last)) {
		return fmt.Errorf("flush_all stagger overflows: %w", ErrInvalidArgument)
	}
	delayFor := flushDelayFor(o)
	if err := validateExptime(delayFor(last)); err != nil {
		return err
	}
	skipCtx := withObserveSkip(ctx)
	if len(addrs) == 1 {
		return c.flushAllOnAddr(skipCtx, addrs[0], delayFor(0), o.Extra, o.NoReply)
	}
	var wg sync.WaitGroup
	errs := make([]error, len(addrs))
	for i, addr := range addrs {
		wg.Go(func() {
			errs[i] = c.flushAllOnAddr(skipCtx, addr, delayFor(i), o.Extra, o.NoReply)
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// flushAllOnAddr sends flush_all to one node, using NoReply when requested.
func (c *Client) flushAllOnAddr(
	ctx context.Context,
	node *addr,
	delay Exptime,
	extra []string,
	quiet bool,
) (err error) {
	start := time.Now()
	if !observeSkipped(ctx) {
		defer func() { c.observeOp(ctx, start, OpFlushAll, node, 1, err) }()
	}
	if node != nil && isUDPNetwork(node.Network) {
		return fmt.Errorf("udp flush_all: %w", ErrNotSupported)
	}
	req, resp, err := buildFlushAllCommand(delay, extra, quiet)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	resp.afterRecv = func(r *response) error { return mapStatusLine(r, _OKCRLFBytes) }
	return c.broadcastOne(ctx, node, func(ctx context.Context, node *addr, h *connHolder) error {
		if !quiet {
			return c.sendOnConn(ctx, node, h, req, resp)
		}
		cn := h.cn
		h.cn = nil
		defer func() {
			if p := cn.getConnPool(); p != nil {
				_ = p.discard(cn)
			} else {
				_ = cn.closeSilent()
			}
		}()
		stop, err := prepareOpIO(ctx, cn, c.rt.readTimeout, c.rt.writeTimeout)
		if err != nil {
			return wrapTransport(err)
		}
		err = req.sendReady(ctx, cn)
		stop()
		if err != nil {
			return wrapTransport(fmt.Errorf("send: %w", err))
		}
		return readQuietFault(ctx, cn)
	})
}
