package memcached

import (
	"context"
	"fmt"
	"time"
)

// NodeClient sends data-plane ops, Stats and Version to one configured server via its pool.
// Unlike Session, pool ops do not lease a connection; keys are not hash-checked.
// There is no NodeClient.Pipeline: use Session / SessionPool on this pin for text
// batches, or Meta().Batch / Prepare for quiet meta batches on this node.
// Safe for concurrent use; pins routing only.
type NodeClient struct {
	c      *Client
	target Server
}

// NodeMetaClient is Meta() scoped to one configured server (hash skipped).
// Safe for concurrent use; pins routing only.
type NodeMetaClient struct {
	n *NodeClient
}

// On returns a handle pinned to server. server must be in the current membership.
func (c *Client) On(server Server) *NodeClient {
	if c == nil {
		return nil
	}
	return &NodeClient{c: c, target: server}
}

// Meta returns a meta-protocol handle pinned to this node.
func (n *NodeClient) Meta() *NodeMetaClient {
	if n == nil {
		return nil
	}
	return &NodeMetaClient{n: n}
}

// Server returns the node this handle is pinned to.
func (n *NodeClient) Server() Server {
	if n == nil {
		return Server{}
	}
	return n.target
}

// Session checks out a stream connection on this pinned node (no key hash).
// UDP and pins ejected from routing are not supported. The caller must Close
// the Session.
func (n *NodeClient) Session(ctx context.Context) (*Session, error) {
	c, node, err := n.resolve()
	if err != nil {
		return nil, err
	}
	return c.sessionOnUsableAddr(ctx, node, nil)
}

// SessionPool opens size stream sessions on this pinned node (no key hash).
// size must fit the classic checkout budget after shared streams. UDP is not supported.
func (n *NodeClient) SessionPool(ctx context.Context, size int) (*SessionPool, error) {
	c, node, err := n.resolve()
	if err != nil {
		return nil, err
	}
	return c.sessionPoolOnAddr(ctx, node, size, nil)
}

func (n *NodeClient) resolve() (*Client, *addr, error) {
	if n == nil || n.c == nil {
		return nil, nil, ErrClosed
	}
	if n.c.closed.Load() {
		return nil, nil, ErrClosed
	}
	node, err := n.c.configuredServer(n.target)
	if err != nil {
		return nil, nil, err
	}
	if node != nil {
		return n.c, node, nil
	}
	return nil, nil, fmt.Errorf("node target %s: %w", n.target.Address, ErrInvalidAddress)
}

// Store writes item on the pinned node.
func (n *NodeClient) Store(ctx context.Context, item Item) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.storeOnAddr(ctx, node, item)
}

// Get reads one key from the pinned node (text single-get; multi is GetMulti).
func (n *NodeClient) Get(
	ctx context.Context,
	key []byte,
	dst *GetResult,
	opts GetOpts,
) (err error) {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	if c.observer() != nil {
		start := time.Now()
		defer func(ctx context.Context) {
			c.observeTextGet(ctx, start, node, opts, key, _singleKeyCount, nil, dst, err)
		}(ctx)
		ctx = withObserveSkip(ctx)
	}
	return c.getOneOnAddr(ctx, node, key, dst, opts)
}

// Delete removes key on the pinned node.
func (n *NodeClient) Delete(ctx context.Context, key []byte, opts MutateOpts) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.deleteKey(ctx, node, key, opts)
}

// Touch updates expiry on the pinned node.
func (n *NodeClient) Touch(
	ctx context.Context,
	key []byte,
	expiry Exptime,
	opts MutateOpts,
) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.touchKey(ctx, node, key, expiry, opts)
}

// Incr adds delta to the key on the pinned node and writes the updated counter into dst.
func (n *NodeClient) Incr(
	ctx context.Context,
	key []byte,
	delta uint64,
	dst *uint64,
	opts ArithmeticOpts,
) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.arithmetic(ctx, node, "incr", key, delta, dst, opts)
}

// Decr subtracts delta from the key on the pinned node and writes the updated counter into dst.
func (n *NodeClient) Decr(
	ctx context.Context,
	key []byte,
	delta uint64,
	dst *uint64,
	opts ArithmeticOpts,
) error {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	return c.arithmetic(ctx, node, "decr", key, delta, dst, opts)
}

// GetMulti loads keys from the pinned node into dst (hash skipped).
// len(dst) must equal len(keys). Semantics match Client.GetMulti.
func (n *NodeClient) GetMulti(
	ctx context.Context,
	keys [][]byte,
	dst []GetResult,
	opts GetOpts,
) (err error) {
	c, node, err := n.resolve()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"get dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
	}
	if len(keys) == 0 {
		return nil
	}
	if c.observer() != nil {
		start := time.Now()
		var key []byte
		if len(keys) == 1 {
			key = keys[0]
		}
		defer func(ctx context.Context) { c.observeTextGet(ctx, start, node, opts, key, len(keys), dst, nil, err) }(
			ctx,
		)
		ctx = withObserveSkip(ctx)
	}
	command, withCAS := getCommand(opts)
	var exp Exptime
	if opts.Touch != nil {
		exp = *opts.Touch
	}
	wired, box, hdrp, err := c.wireGetKeys(keys)
	if err != nil {
		return err
	}
	defer releaseWiredGetKeys(box, hdrp)
	return c.getFromAddr(ctx, node, command, exp, wired, nil, dst, withCAS, opts.Extra)
}
