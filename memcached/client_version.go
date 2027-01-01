package memcached

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// NodeVersion is the VERSION token from one member.
type NodeVersion struct {
	Server  Server
	Version []byte
}

// Version reads VERSION from the first live node into dst.
// dst must be non-nil. Reusing dst is the zero-allocation path.
// Closed, already-canceled, and argument rejections leave dst unchanged.
func (c *Client) Version(ctx context.Context, dst *[]byte) error {
	return c.version(ctx, nil, dst)
}

// Version reads VERSION from the pinned node, including over UDP.
// As with [Client.Version], dst must be non-nil. Local rejections, including
// an invalid pin, leave dst unchanged.
func (n *NodeClient) Version(ctx context.Context, dst *[]byte) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.version(ctx, node, dst)
}

func (c *Client) version(ctx context.Context, node *addr, dst *[]byte) error {
	if err := c.commandPreflight(ctx); err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("version dst: %w", ErrInvalidArgument)
	}
	req, resp := buildVersionCommand()
	defer releaseReqAndResp(req, resp)

	resp.versionDst = dst
	resp.afterRecv = mapVersionReply
	if err := c.dispatchFirstOrPinned(ctx, node, req, resp); err != nil {
		*dst = (*dst)[:0]
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// VersionAll reads VERSION from a snapshot of configured nodes into dst.
// dst must be non-nil. Closed, already-canceled, and argument rejections leave it unchanged.
// Node errors are joined; dst holds successful replies in snapshot order.
// Empty membership returns ErrInvalidAddress with an empty result.
func (c *Client) VersionAll(ctx context.Context, dst *[]NodeVersion) (err error) {
	if err = c.commandPreflight(ctx); err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("version dst: %w", ErrInvalidArgument)
	}
	start := time.Now()
	addrs, err := c.broadcastSnapshot(ctx)
	defer func() { c.observeOp(ctx, start, OpVersion, nil, len(addrs), err) }()
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	acc := (*dst)[:0]
	if cap(acc) < len(addrs) {
		acc = make([]NodeVersion, 0, len(addrs))
	}
	var mu sync.Mutex
	err = c.broadcastRequest(
		ctx,
		addrs,
		func(ctx context.Context, node *addr, h *connHolder) error {
			req, resp := buildVersionCommand()
			defer releaseReqAndResp(req, resp)
			if err := c.sendOnConn(ctx, node, h, req, resp); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			i := len(acc)
			acc = acc[:i+1]
			if perr := parseVersionInto(resp.rawLines, &acc[i].Version); perr != nil {
				acc = acc[:i]
				return wrapRecvError(perr)
			}
			acc[i].Server = addrToServer(node)
			return nil
		},
	)
	*dst = acc
	orderBroadcastResults(addrs, acc, func(n NodeVersion) Server { return n.Server })
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}
