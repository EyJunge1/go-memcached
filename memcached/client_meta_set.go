package memcached

import (
	"context"
	"fmt"
)

// Set sends ms for key with opts and writes the outcome into dst.
// dst must be non-nil. Reusing dst is the zero-allocation path.
// Key is copied only when opts.Return.Key is set. TTL and flags in dst reflect
// response tokens, not the requested TTL and flags.
// Transport and parse failures are the method error. EN, NF, NS, and EX live
// on dst.Status / dst.Err(); the method error stays nil.
func (m *MetaClient) Set(
	ctx context.Context,
	key, value []byte,
	dst *MetaResult,
	opts MetaSetOpts,
) error {
	c, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaSet(ctx, nil, key, value, dst, opts)
}

func (c *Client) metaSet(
	ctx context.Context,
	node *addr,
	key, value []byte,
	dst *MetaResult,
	f MetaSetOpts,
) error {
	req, resp, keep, userKey, quiet, returnKey, err := prepareMetaSet(c, key, value, dst, f)
	if err != nil {
		return err
	}
	return c.finishMetaDest(
		ctx,
		node,
		req,
		resp,
		dst,
		keep,
		quiet,
		false, /* quietMiss */
		returnKey,
		userKey,
	)
}

// Store maps item onto Meta Set (parity with Client.Store / StoreMulti).
// Item.NoReply maps to MetaSetOpts.Quiet. Protocol outcomes land on dst.
func (m *MetaClient) Store(ctx context.Context, item Item, dst *MetaResult) error {
	c, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaStore(ctx, nil, item, dst)
}

func (c *Client) metaStore(ctx context.Context, node *addr, item Item, dst *MetaResult) error {
	f, err := itemToMetaSet(item)
	if err != nil {
		return err
	}
	return c.metaSet(ctx, node, item.Key, item.Value, dst, f)
}

// prepareMetaSet validates flags and builds the ms request.
// On success the caller owns req/resp (via finishMetaDest).
func prepareMetaSet(
	c *Client,
	key, value []byte,
	dst *MetaResult,
	f MetaSetOpts,
) (req *request, resp *response, keep metaKeep, userKey []byte, quiet, returnKey bool, err error) {
	if err = f.validate(); err != nil {
		return nil, nil, metaKeep{}, nil, false, false, err
	}
	msFlags := f.toFlags()
	if err = msFlags.validateQuietEcho(); err != nil {
		return nil, nil, metaKeep{}, nil, false, false, err
	}
	userKey = key
	wired, keyBox := c.nsKey(key)
	if err = c.checkKeyValueFlags(wired, value, msFlags.b); err != nil {
		putBuilderBox(keyBox)
		return nil, nil, metaKeep{}, nil, false, false, err
	}
	if !validMetaSetMode(msFlags.M) {
		putBuilderBox(keyBox)
		return nil, nil, metaKeep{}, nil, false, false, fmt.Errorf(
			"invalid meta set mode: %w",
			ErrInvalidArgument,
		)
	}
	if msFlags.OtokenSet {
		if err = validOpaqueToken(msFlags.Otoken); err != nil {
			putBuilderBox(keyBox)
			return nil, nil, metaKeep{}, nil, false, false, err
		}
	}
	keep, err = prepareMetaDest(dst)
	if err != nil {
		putBuilderBox(keyBox)
		return nil, nil, metaKeep{}, nil, false, false, err
	}

	req, resp, err = buildMetaSetCommand(wired, value, &msFlags)
	if err != nil {
		putBuilderBox(keyBox)
		return nil, nil, metaKeep{}, nil, false, false, err
	}
	req.adoptKeyBox(keyBox)
	return req, resp, keep, userKey, msFlags.q, msFlags.k, nil
}
