package memcached

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"
)

// statsArgsRestricted reports whether args require Admin (reset or sizes).
func statsArgsRestricted(args []string) bool {
	for _, a := range args {
		if strings.EqualFold(a, "reset") || strings.EqualFold(a, "sizes") {
			return true
		}
	}
	return false
}

// validFreeStatsArgs rejects empty, control, cachedump, and detail stats args.
func validFreeStatsArgs(args []string) error {
	for _, a := range args {
		if err := validWireToken(a); err != nil {
			return err
		}
		if strings.EqualFold(a, "cachedump") {
			return fmt.Errorf("stats cachedump: %w", ErrInvalidArgument)
		}
		if strings.EqualFold(a, "detail") {
			return fmt.Errorf(
				"stats detail: use Admin().On(server).StatsDetail: %w",
				ErrInvalidArgument,
			)
		}
		for _, r := range a {
			if unicode.IsControl(r) {
				return fmt.Errorf("invalid stats arg: %w", ErrInvalidArgument)
			}
		}
	}
	return nil
}

// NodeStats is the STAT list from one member.
type NodeStats struct {
	Server Server
	Stats  []Stat
}

// Stats reads STAT pairs from the first live node into dst.
// dst must be non-nil. Reusing dst is the zero-allocation path when caps fit.
// Closed, already-canceled, argument, and UDP rejections leave dst unchanged.
// reset, sizes, detail, and cachedump are refused; not supported over UDP.
func (c *Client) Stats(ctx context.Context, dst *[]Stat, args ...string) error {
	return c.stats(ctx, nil, dst, args)
}

// Stats reads STAT pairs from the pinned node. It has the same argument,
// destination and UDP restrictions as [Client.Stats]. An invalid pin leaves dst unchanged.
func (n *NodeClient) Stats(ctx context.Context, dst *[]Stat, args ...string) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.stats(ctx, node, dst, args)
}

func (c *Client) stats(ctx context.Context, node *addr, dst *[]Stat, args []string) error {
	if err := c.commandPreflight(ctx); err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	if err := validFreeStatsArgs(args); err != nil {
		return err
	}
	if statsArgsRestricted(args) {
		return fmt.Errorf("stats reset or sizes requires Admin: %w", ErrAdminNotEnabled)
	}
	return c.statsIntoOnAddr(ctx, node, dst, args)
}

func (c *Client) statsIntoOnAddr(
	ctx context.Context,
	node *addr,
	dst *[]Stat,
	args []string,
) error {
	req, resp, err := buildStatsCommand(args)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	if node != nil && node.udp {
		return fmt.Errorf("request: %w", udpRequestAllowed(req))
	}
	if node == nil && c.rt.udp {
		// An empty cluster still has the same no-address result as stream transports.
		addrs, _, err := c.routingSnapshot()
		if err != nil {
			return fmt.Errorf("request: %w", err)
		}
		if len(addrs) != 0 {
			return fmt.Errorf("request: %w", udpRequestAllowed(req))
		}
	}
	resp.statsDst = dst
	resp.afterRecv = mapStatsReply
	if err := c.dispatchFirstOrPinned(ctx, node, req, resp); err != nil {
		*dst = (*dst)[:0]
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// StatsAll collects stats from a snapshot of configured nodes into dst.
// dst must be non-nil. Filter and TCP-only match Stats.
// Closed, already-canceled, argument, and UDP rejections leave dst unchanged.
// Node errors are joined; dst holds successful replies in snapshot order.
// Empty membership returns ErrInvalidAddress with an empty result.
func (c *Client) StatsAll(ctx context.Context, dst *[]NodeStats, args ...string) (err error) {
	if err = c.commandPreflight(ctx); err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	if err = validFreeStatsArgs(args); err != nil {
		return err
	}
	if statsArgsRestricted(args) {
		return fmt.Errorf("stats reset or sizes requires Admin: %w", ErrAdminNotEnabled)
	}
	start := time.Now()
	addrs, err := c.broadcastSnapshot(ctx)
	defer func() { c.observeOp(ctx, start, OpStats, nil, len(addrs), err) }()
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	if len(addrs) != 0 && c.rt.udp {
		req, resp, err := buildStatsCommand(args)
		if err != nil {
			return err
		}
		defer releaseReqAndResp(req, resp)
		return fmt.Errorf("request: %w", udpRequestAllowed(req))
	}
	previous := *dst
	acc := previous[:0]
	if cap(acc) < len(addrs) {
		previous = nil
		acc = make([]NodeStats, 0, len(addrs))
	}
	var mu sync.Mutex
	err = c.broadcastRequest(
		ctx,
		addrs,
		func(ctx context.Context, node *addr, h *connHolder) error {
			req, resp, err := buildStatsCommand(args)
			if err != nil {
				return err
			}
			defer releaseReqAndResp(req, resp)
			var slot []Stat
			resp.statsDst = &slot
			resp.afterRecv = mapStatsReply
			if err := c.sendOnConn(ctx, node, h, req, resp); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			acc = append(acc, NodeStats{Server: addrToServer(node), Stats: slot})
			return nil
		},
	)
	if len(acc) < len(previous) {
		clear(previous[len(acc):])
	}
	*dst = acc
	orderBroadcastResults(addrs, acc, func(n NodeStats) Server { return n.Server })
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}
