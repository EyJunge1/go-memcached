package memcached

import (
	"context"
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
func (m *NodeMetaClient) Debug(
	ctx context.Context,
	key []byte,
	dst *MetaItemDebug,
	f MetaDebug,
) error {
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
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaGetOrFill(ctx, node, key, fill, dst, opts)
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
func (m *NodeMetaClient) Set(
	ctx context.Context,
	key, value []byte,
	dst *MetaResult,
	f MetaSet,
) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaSet(ctx, node, key, value, dst, f)
}

// Store maps item onto Meta Set on the pinned node (parity with Client.Store).
func (m *NodeMetaClient) Store(ctx context.Context, item Item, dst *MetaResult) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaStore(ctx, node, item, dst)
}

// Delete is Meta Delete on the pinned node.
// Semantics match MetaClient.Delete (quietMiss false).
func (m *NodeMetaClient) Delete(
	ctx context.Context,
	key []byte,
	dst *MetaResult,
	f MetaDelete,
) error {
	c, node, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaDelete(ctx, node, key, dst, f)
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
	return c.metaArithmetic(ctx, node, key, delta, dst, f)
}

// GetMulti fetches keys on the pinned node via Meta quiet gets + mn.
// Unlike Get, GetMulti requests the value by default when all f.Return fields
// are false. If requesting metadata such as CAS, also set f.Return.Value to
// receive the body.
// Keys are borrowed until GetMulti returns (same as Meta().Batch).
func (m *NodeMetaClient) GetMulti(
	ctx context.Context,
	keys [][]byte,
	dst []MetaResult,
	f MetaGet,
) error {
	if _, _, err := m.resolveContext(ctx); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"meta get multi dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
	}
	if len(keys) == 0 {
		return nil
	}
	return m.Batch(ctx, metaGetMultiOps(keys, f), dst)
}

// StoreMulti stores items on the pinned node via Meta quiet sets + mn.
// dst must have len(items). Protocol outcomes live on dst; method error is
// transport/parse only (same as GetMulti). Keys and values are borrowed until
// StoreMulti returns.
func (m *NodeMetaClient) StoreMulti(ctx context.Context, items []Item, dst []MetaResult) error {
	if _, _, err := m.resolveContext(ctx); err != nil {
		return err
	}
	if len(items) != len(dst) {
		return fmt.Errorf(
			"meta store multi dst length %d != items %d: %w",
			len(dst),
			len(items),
			ErrInvalidArgument,
		)
	}
	if len(items) == 0 {
		return nil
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
	if _, _, err := m.resolveContext(ctx); err != nil {
		return err
	}
	if err := validDeleteMissMode(misses); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"meta delete multi dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
	}
	if len(keys) == 0 {
		return nil
	}
	return runMetaDeleteMulti(ctx, m.batch, keys, dst, misses)
}

// Batch runs mixed meta ops on the pinned node (hash skipped).
// Observes OpMetaBatch like MetaClient.Batch.
func (m *NodeMetaClient) Batch(ctx context.Context, ops []MetaOp, dst []MetaResult) error {
	return m.batch(ctx, ops, dst, nil)
}

func (m *NodeMetaClient) batch(
	ctx context.Context,
	ops []MetaOp,
	dst []MetaResult,
	dstReset *bool,
) (err error) {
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
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ops) != len(dst) {
		return fmt.Errorf(
			"meta batch dst length %d != ops %d: %w",
			len(dst),
			len(ops),
			ErrInvalidArgument,
		)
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
