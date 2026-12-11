package memcached

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// resolveContext checks the pin and caller context before any operation can
// reset its destination or queue a request.
func (m *NodeMetaClient) resolveContext(ctx context.Context) (*Client, *addr, error) {
	if m == nil {
		return nil, nil, ErrClosed
	}
	c, node, err := m.n.resolve()
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return c, node, nil
}

// Get is Meta Get on the pinned node.
func (m *NodeMetaClient) Get(ctx context.Context, key []byte, dst *MetaResult, f MetaGet) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaGet(ctx, node, key, dst, f)
}

// Debug is Meta Debug on the pinned node.
func (m *NodeMetaClient) Debug(ctx context.Context, key []byte, dst *MetaItemDebug, f MetaDebug) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaDebug(ctx, node, key, dst, f)
}

// Noop is Meta Noop on the pinned node.
func (m *NodeMetaClient) Noop(ctx context.Context, dst *MetaResult, f MetaNoop) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaNoop(ctx, node, dst, f)
}

// GetOrFill is Meta GetOrFill on the pinned node.
func (m *NodeMetaClient) GetOrFill(
	ctx context.Context, key []byte, fill FillFunc, dst *MetaResult, opts GetOrFillOpts,
) error {
	return metaGetOrFill(ctx, m, key, fill, dst, opts)
}

// Prepare prepares mixed meta operations pinned to this node (hash skipped).
// dst and its reusable buffers must remain valid until Close.
// Name matches MetaClient.Prepare / Pipeline.Prepare.
func (m *NodeMetaClient) Prepare(ops []MetaOp, dst []MetaResult) (*PreparedMetaBatch, error) {
	if m == nil || m.n == nil {
		return nil, ErrClosed
	}
	c, _, err := m.n.resolve()
	if err != nil {
		return nil, err
	}
	pin := m.n.target
	return prepareMetaPipeline(c, ops, dst, &pin)
}

// Deferred starts a deferred meta batch pinned to this node.
// A nil or unbound NodeMetaClient yields a handle whose Commit returns ErrClosed.
func (m *NodeMetaClient) Deferred(ctx context.Context) *MetaDeferred {
	if m == nil || m.n == nil {
		return newMetaDeferred(ctx, nil)
	}
	return newMetaDeferred(ctx, m)
}

// Set is Meta Set on the pinned node.
func (m *NodeMetaClient) Set(ctx context.Context, key, value []byte, dst *MetaResult, f MetaSet) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	req, resp, keep, userKey, quiet, returnKey, err := prepareMetaSet(c, key, value, dst, f)
	if err != nil {
		return err
	}
	return finishMetaDestOnAddr(ctx, c, node, req, resp, dst, keep, quiet, false /* quietMiss */, returnKey, userKey)
}

// Store maps item onto Meta Set on the pinned node (parity with Client.Store).
func (m *NodeMetaClient) Store(ctx context.Context, item Item, dst *MetaResult) error {
	f, err := itemToMetaSet(item)
	if err != nil {
		return err
	}
	return m.Set(ctx, item.Key, item.Value, dst, f)
}

// Delete is Meta Delete on the pinned node.
// Semantics match MetaClient.Delete (quietMiss false).
func (m *NodeMetaClient) Delete(ctx context.Context, key []byte, dst *MetaResult, f MetaDelete) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	req, resp, keep, userKey, quiet, returnKey, err := prepareMetaDelete(c, key, dst, f)
	if err != nil {
		return err
	}
	return finishMetaDestOnAddr(ctx, c, node, req, resp, dst, keep, quiet, false /* quietMiss */, returnKey, userKey)
}

// Arithmetic is Meta Arithmetic on the pinned node.
// Semantics match MetaClient.Arithmetic (quietMiss false).
func (m *NodeMetaClient) Arithmetic(
	ctx context.Context,
	key []byte,
	delta uint64,
	dst *MetaResult,
	f MetaArithmetic,
) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	req, resp, keep, userKey, quiet, returnKey, err := prepareMetaArithmetic(c, key, delta, dst, f)
	if err != nil {
		return err
	}
	return finishMetaDestOnAddr(ctx, c, node, req, resp, dst, keep, quiet, false /* quietMiss */, returnKey, userKey)
}

// GetMulti fetches keys on the pinned node via Meta quiet gets + mn.
// Keys are borrowed until GetMulti returns (same as Meta().Batch).
func (m *NodeMetaClient) GetMulti(ctx context.Context, keys [][]byte, dst []MetaResult, f MetaGet) error {
	if m == nil || m.n == nil {
		return ErrClosed
	}
	if len(keys) != len(dst) {
		return fmt.Errorf("meta get multi dst length %d != keys %d: %w", len(dst), len(keys), ErrInvalidArgument)
	}
	if len(keys) == 0 {
		_, _, err := m.resolveContext(ctx)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.Batch(ctx, metaGetMultiOps(keys, f), dst)
}

// StoreMulti stores items on the pinned node via Meta quiet sets + mn.
// dst must have len(items). Protocol outcomes live on dst; method error is
// transport/parse only (same as GetMulti). Keys and values are borrowed until
// StoreMulti returns.
func (m *NodeMetaClient) StoreMulti(ctx context.Context, items []Item, dst []MetaResult) error {
	if m == nil || m.n == nil {
		return ErrClosed
	}
	if len(items) != len(dst) {
		return fmt.Errorf("meta store multi dst length %d != items %d: %w", len(dst), len(items), ErrInvalidArgument)
	}
	if len(items) == 0 {
		_, _, err := m.resolveContext(ctx)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ops, err := metaStoreMultiOps(items)
	if err != nil {
		return err
	}
	return m.Batch(ctx, ops, dst)
}

// DeleteMulti deletes keys on the pinned node via Meta quiet deletes + mn.
// dst must have len(keys). Keys are borrowed until DeleteMulti returns.
// Parameter order: ctx, keys, dst, misses (dst before options).
func (m *NodeMetaClient) DeleteMulti(
	ctx context.Context, keys [][]byte, dst []MetaResult, misses DeleteMissMode,
) error {
	if m == nil || m.n == nil {
		return ErrClosed
	}
	if len(keys) == 0 && len(dst) == 0 {
		if _, _, err := m.resolveContext(ctx); err != nil {
			return err
		}
		return validDeleteMissMode(misses)
	}
	if err := validDeleteMissMode(misses); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf("meta delete multi dst length %d != keys %d: %w", len(dst), len(keys), ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return runMetaDeleteMulti(ctx, m, keys, dst, misses)
}

func finishMetaDestOnAddr(
	ctx context.Context, c *Client, node *addr, req *request, resp *response,
	dst *MetaResult, keep metaKeep, quiet, quietMiss, returnKey bool, userKey []byte,
) error {
	resp.metaItem = &dst.Item
	defer releaseReqAndResp(req, resp)
	if err := c.dispatchToAddr(ctx, node, req, resp); err != nil {
		resetMetaGetDest(dst, keep)
		return fmt.Errorf("request: %w", err)
	}
	if err := resp.metaStatusErr(quiet, quietMiss); err != nil {
		if cd := dst.Item.status.Err(); cd != nil && errors.Is(err, cd) {
			applyMetaMutateDest(dst, keep, c, userKey, returnKey)
			return nil
		}
		resetMetaGetDest(dst, keep)
		return fmt.Errorf("request: %w", err)
	}
	applyMetaMutateDest(dst, keep, c, userKey, returnKey)
	return nil
}

// Batch runs mixed meta ops on the pinned node (hash skipped).
// Observes OpMetaBatch like MetaClient.Batch.
func (m *NodeMetaClient) Batch(ctx context.Context, ops []MetaOp, dst []MetaResult) error {
	return m.batch(ctx, ops, dst, nil)
}

func (m *NodeMetaClient) batch(ctx context.Context, ops []MetaOp, dst []MetaResult, dstReset *bool) (err error) {
	if m == nil {
		return ErrClosed
	}
	c, node, err := m.n.resolve()
	if err != nil {
		return err
	}
	var reset bool
	if c.observer() != nil {
		if dstReset == nil {
			dstReset = &reset
		}
		start := time.Now()
		defer func() {
			c.observeMetaBatch(ctx, start, node, err, ops, dst, *dstReset)
		}()
	}
	if len(ops) != len(dst) {
		return fmt.Errorf("meta batch dst length %d != ops %d: %w", len(dst), len(ops), ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ops) == 0 {
		return nil
	}
	if err := rejectAliasedMetaValues(dst); err != nil {
		return err
	}
	keyArena, err := takeMetaBatchKeyArena(c, ops)
	if err != nil {
		return err
	}
	defer putMetaBatchBuffer(keyArena)
	prepBox := getPreparedMeta(len(ops))
	defer putPreparedMeta(prepBox)
	var explicitOpaque bool
	for i, op := range ops {
		p, err := encodeMetaPipelineOpWithKeys(c, op, i, keyArena)
		if err != nil {
			return err
		}
		explicitOpaque = explicitOpaque || hasExplicitMetaOpaque(op)
		p.keepUser = dst[i].Item.Key
		p.keepOpaque = dst[i].Item.Opaque
		*prepBox = append(*prepBox, p)
	}
	return c.runValidatedMetaGroup(ctx, node, *prepBox, dst, explicitOpaque, dstReset)
}
