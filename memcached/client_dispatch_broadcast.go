package memcached

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

// A context error alone does not tell broadcastOne whether a write started.
type canceledBeforeSend struct{ cause error }

func (e *canceledBeforeSend) Error() string { return e.cause.Error() }
func (e *canceledBeforeSend) Unwrap() error { return e.cause }

func (c *Client) sendOnConn(
	ctx context.Context,
	node *addr,
	h *connHolder,
	req *request,
	resp *response,
) error {
	if h == nil || h.cn == nil {
		return fmt.Errorf("missing connection: %w", ErrTransport)
	}
	c.enableUDPFraming(node, req, resp)
	if req.udpEnabled {
		if err := udpRequestAllowed(req); err != nil {
			return err
		}
		stop, _, err := c.beginUDPExchange(ctx, h, req, resp)
		if err != nil {
			return err
		}
		defer finishWaveIO(h.cn, stop)
	}
	if resp != nil {
		resp.maxValueBytes = c.valueLimit()
		resp.readTimeout = c.rt.readTimeout
		resp.readCtx = ctx
		resp.readConn = h.cn
	}
	if !req.udpEnabled {
		stop, err := prepareOpIO(ctx, h.cn, c.rt.readTimeout, c.rt.writeTimeout)
		if err != nil {
			return wrapTransport(err)
		}
		if err := ctx.Err(); err != nil {
			finishWaveIO(h.cn, stop)
			return &canceledBeforeSend{cause: err}
		}
		defer stop()
		if err := req.sendReady(ctx, h.cn); err != nil {
			return wrapTransport(fmt.Errorf("send: %w", err))
		}
	}
	if err := resp.recvStandaloneReady(ctx, h.cn); err != nil {
		return wrapRecvError(fmt.Errorf("recv: %w", err))
	}
	if resp.afterRecv != nil {
		if err := resp.afterRecv(resp); err != nil {
			return wrapRecvError(err)
		}
	}
	return nil
}

// enableUDPFraming sets the wire format; beginUDPExchange reserves the ID.
func (c *Client) enableUDPFraming(node *addr, req *request, resp *response) {
	if req == nil || resp == nil {
		return
	}
	if node == nil || !node.udp {
		req.udpEnabled = false
		resp.udpEnabled = false
		return
	}

	req.udpEnabled = true
	resp.udpEnabled = true
}

// commandPreflight checks client state before context and command arguments.
func (c *Client) commandPreflight(ctx context.Context) error {
	if c.uninitialized() || c.closed.Load() {
		return ErrClosed
	}
	return ctx.Err()
}

// broadcastSnapshot captures the membership to use for the entire call.
// Callers run commandPreflight before validating arguments.
func (c *Client) broadcastSnapshot(ctx context.Context) ([]*addr, error) {
	addrs, _, err := c.routingSnapshot()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return addrs, nil
}

// broadcastRequest runs call on every member of the supplied snapshot.
func (c *Client) broadcastRequest(ctx context.Context, addrs []*addr, call callFunc) error {
	return c.broadcastNodes(ctx, addrs, func(ctx context.Context, node *addr) error {
		return c.broadcastOne(ctx, node, call)
	})
}

func (c *Client) broadcastNodes(
	ctx context.Context,
	addrs []*addr,
	call func(context.Context, *addr) error,
) error {
	return c.runBroadcast(ctx, len(addrs), func(runCtx context.Context, i int) error {
		return call(runCtx, addrs[i])
	})
}

// runBroadcast joins errors in membership order, independent of worker completion.
func (c *Client) runBroadcast(
	ctx context.Context,
	n int,
	call func(context.Context, int) error,
) error {
	if n == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	errs := make([]error, n)
	if err := c.runFanout(ctx, n, func(runCtx context.Context, i int) {
		errs[i] = call(runCtx, i)
	}); err != nil {
		return err
	}
	if n == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

// orderBroadcastResults sorts successful results by the membership used for fan-out.
func orderBroadcastResults[T any](addrs []*addr, out []T, server func(T) Server) {
	if len(out) <= 1 {
		return
	}
	order := make(map[string]int, len(addrs))
	for i, node := range addrs {
		order[serverKey(addrToServer(node))] = i
	}
	sort.SliceStable(out, func(i, j int) bool {
		return order[serverKey(server(out[i]))] < order[serverKey(server(out[j]))]
	})
}

func (c *Client) broadcastOne(ctx context.Context, node *addr, call callFunc) (err error) {
	if c.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	defer func() {
		// Classify after checkout or exchange cleanup has resolved the outcome.
		err = classifyRetiredOutcome(node, err)
		c.recordNodeOutcome(ctx, node, err)
	}()
	cn, err := c.getConn(ctx, node)
	if err != nil {
		if c.closed.Load() {
			return ErrClosed
		}
		return classifyDispatchAcquire(ctx, err)
	}
	h := &connHolder{cn: cn}
	defer func() {
		if err != nil {
			cause := ctx.Err()
			if c.closed.Load() {
				cause = ErrClosed
			} else if canceled, ok := err.(*canceledBeforeSend); ok {
				finishDispatch(h.cn, nil)
				err = canceled.cause
				return
			}
			if cause != nil {
				// An interrupted exchange can leave unread bytes on the socket.
				finishDispatch(h.cn, ErrTransport)
				err = cause
				return
			}
		}
		finishDispatch(h.cn, err)
	}()
	return call(ctx, node, h)
}

// dispatchRequest picks a live cluster member for req.key and runs the request there.
func (c *Client) dispatchRequest(ctx context.Context, req *request, resp *response) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	start := time.Now()
	node, err := c.pickNode(req.key)
	if err != nil {
		if !observeSkipped(ctx) {
			c.observeOp(ctx, start, opName(req), nil, _singleKeyCount, err)
		}
		return err
	}
	return c.dispatchRoutedToAddr(ctx, node, req, resp)
}
