package memcached

import (
	"context"
	"fmt"
)

// MutateOpts adds optional noreply on Delete and Touch.
// Text Incr and Decr have no NoReply; use Meta().Arithmetic with Quiet (wire q).
// NoReply is text noreply + connection discard after send (not Meta wire q).
// CLIENT_ERROR and SERVER_ERROR are still returned when the server already replied.
type MutateOpts struct {
	// NoReply adds text noreply and discards the connection after send.
	NoReply bool
	// Extra appends raw wire tokens before noreply.
	Extra []string
}

// Delete drops the key. A miss is ErrNotFound.
func (c *Client) Delete(ctx context.Context, key []byte, opts MutateOpts) error {
	return c.deleteKey(ctx, nil, key, opts)
}

// textOpErr checks lifecycle and cancellation without bypassing the argument
// validation some routed operations support on a zero Client.
func (c *Client) textOpErr(ctx context.Context) error {
	if c == nil || c.closed.Load() {
		return ErrClosed
	}
	return ctx.Err()
}

// deleteKey sends delete. node nil routes by key; non-nil pins the node.
func (c *Client) deleteKey(ctx context.Context, node *addr, key []byte, opts MutateOpts) error {
	if err := c.textOpErr(ctx); err != nil {
		return err
	}
	key, keyBox := c.nsKey(key)
	if err := validateKeyAndValue(key, nil); err != nil {
		putBuilderBox(keyBox)
		return err
	}

	req, resp, err := buildDeleteCommand(key, opts.Extra, opts.NoReply)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	req.adoptKeyBox(keyBox)
	defer releaseReqAndResp(req, resp)

	if opts.NoReply {
		if node != nil {
			return c.sendQuietToAddr(ctx, node, req, resp, true /* probeFault */)
		}
		return c.dispatchQuiet(ctx, req, resp)
	}

	resp.afterRecv = mapDeletedReply
	if node != nil {
		err = c.dispatchToAddr(ctx, node, req, resp)
	} else {
		err = c.dispatchRequest(ctx, req, resp)
	}
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}
