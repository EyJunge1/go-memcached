package memcached

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// FlushAllOpts sets flush_all delay, cluster stagger, and noreply.
// Nil Delay runs now and may stagger as Relative(i*Stagger); ExptimeImmediate sends -1.
// NoReply is text noreply: the connection is discarded after send; CLIENT_ERROR and
// SERVER_ERROR are still returned when the server already replied.
// Stagger applies only to Admin().All().FlushAll.
type FlushAllOpts struct {
	// Delay is the flush_all exptime; nil means now (may stagger on All).
	Delay *Exptime
	// Stagger is the per-node delay step for Admin().All().FlushAll only.
	Stagger time.Duration
	// NoReply adds noreply and discards the connection after send.
	NoReply bool
	// Extra appends raw wire tokens before noreply.
	Extra []string
}

// flushDelayFor returns the flush_all delay for node index i from FlushAllOpts.
func flushDelayFor(o FlushAllOpts) func(int) Exptime {
	return func(i int) Exptime {
		if o.Delay != nil {
			return *o.Delay
		}
		return Relative(time.Duration(i) * o.Stagger)
	}
}

// flushAllOptsValid rejects a negative Stagger or Delay combined with Stagger.
func flushAllOptsValid(o FlushAllOpts) error {
	if o.Stagger < 0 {
		return fmt.Errorf("flush_all: %w", ErrInvalidArgument)
	}
	if o.Delay != nil && o.Stagger != 0 {
		return fmt.Errorf("flush_all Delay excludes Stagger: %w", ErrInvalidArgument)
	}
	return nil
}

// FlushAll sends flush_all on the On() node. Config.AllowFlushAll must be set.
func (a *AdminNode) FlushAll(ctx context.Context, o FlushAllOpts) error {
	if a == nil || a.c == nil {
		return ErrClosed
	}
	if err := flushAllOptsValid(o); err != nil {
		return err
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

// FlushAll sends flush_all to every configured server.
func (b *AdminBroadcast) FlushAll(ctx context.Context, o FlushAllOpts) error {
	if b == nil || b.c == nil {
		return ErrClosed
	}
	if err := flushAllOptsValid(o); err != nil {
		return err
	}
	return b.c.flushAllBroadcast(ctx, flushDelayFor(o), o.Extra, o.NoReply)
}

// flushAllBroadcast sends flush_all to every configured node.
func (c *Client) flushAllBroadcast(
	ctx context.Context,
	delayFor func(int) Exptime,
	extra []string,
	quiet bool,
) (err error) {
	if !c.rt.allowFlushAll {
		return ErrFlushAllNotAllowed
	}

	start := time.Now()
	addrs, _ := c.snapshotCluster()
	defer func() { c.observeOp(ctx, start, OpFlushAll, nil, len(addrs), err) }()
	skipCtx := withObserveSkip(ctx)
	if len(addrs) == 1 {
		return c.flushAllOnAddr(skipCtx, addrs[0], delayFor(0), extra, quiet)
	}
	var wg sync.WaitGroup
	errs := make([]error, len(addrs))
	for i, addr := range addrs {
		wg.Go(func() {
			errs[i] = c.flushAllOnAddr(skipCtx, addr, delayFor(i), extra, quiet)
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
	if quiet {
		return c.sendQuietToAddr(ctx, node, req, resp, true /* probeFault */)
	}

	cn, err := c.getConn(ctx, node)
	if err != nil {
		c.noteFailure(node)
		return err
	}
	var opErr error
	defer func() { finishConn(cn, opErr) }()

	c.enableUDPFraming(node, req, resp)
	stop := prepareOpIO(ctx, cn, c.rt.readTimeout, c.rt.writeTimeout)
	defer stop()
	if err := req.sendReady(ctx, cn); err != nil {
		opErr = wrapTransport(fmt.Errorf("send: %w", err))
		c.noteFailure(node)
		return opErr
	}
	if err := resp.recvReady(ctx, cn); err != nil {
		opErr = wrapRecvError(fmt.Errorf("recv: %w", err))
		c.noteFailure(node)
		return opErr
	}
	if err := mapStatusLine(resp, _OKCRLFBytes); err != nil {
		opErr = wrapRecvError(err)
		if isKeepaliveProtocolError(opErr) {
			c.noteSuccess(node)
			return opErr
		}
		c.noteFailure(node)
		return opErr
	}
	if err := ensureNoTrailingBytes(cn); err != nil {
		opErr = wrapRecvError(err)
		c.noteFailure(node)
		return opErr
	}
	c.noteSuccess(node)
	return nil
}
