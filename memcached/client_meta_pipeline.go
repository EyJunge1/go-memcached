package memcached

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
	"unsafe"
)

// Batch runs mixed meta ops, assigns O when missing, appends mn, and fans out by node.
// Replies are matched by opaque. With Pool.SharedStreams > 0, waves share the
// stream's opaque demux with concurrent meta single-ops (write-while-read);
// without SharedStreams, matching stays within each dispatch wave on a
// checked-out connection.
// len(dst) must equal len(ops). Each dst[i] is filled for ops[i]. Reusable
// Value, Key, WireKey, and Opaque buffers must have disjoint capacity ranges,
// including within a slot. The caller must exclusively own dst and its buffers
// until Batch returns; overlapping storage across concurrent calls is not checked.
// Local validation errors and a pre-canceled context leave dst unchanged.
// Transport failures are the method error. Protocol misses and conflicts
// (EN, NF, NS, EX) live on dst[i].Status / dst[i].Err().
// CLIENT_ERROR/SERVER_ERROR after some opaque replies may leave matched
// siblings populated (per-opaque partial success). ErrMalformedResponse and
// transport failures clear that node wave's destinations before returning.
func (m *MetaClient) Batch(ctx context.Context, ops []MetaOp, dst []MetaResult) error {
	return m.batch(ctx, ops, dst, nil)
}

func (m *MetaClient) batch(ctx context.Context, ops []MetaOp, dst []MetaResult, dstReset *bool) (err error) {
	c, err := m.boundClient()
	if err != nil || c.closed.Load() {
		return ErrClosed
	}
	var reset bool
	if c.observer() != nil {
		if dstReset == nil {
			dstReset = &reset
		}
		start := time.Now()
		defer func() {
			c.observeMetaBatch(ctx, start, nil, err, ops, dst, *dstReset)
		}()
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if len(ops) != len(dst) {
		return fmt.Errorf("meta batch dst length %d != ops %d: %w", len(dst), len(ops), ErrInvalidArgument)
	}
	addrs, picker, err := c.nonemptyRoutingSnapshot()
	if err != nil {
		return err
	}
	if len(ops) == 0 {
		return nil
	}
	if err = rejectAliasedMetaValues(dst); err != nil {
		return err
	}
	keyArena, err := takeMetaBatchKeyArena(c, ops)
	if err != nil {
		return err
	}
	defer putMetaBatchBuffer(keyArena)
	prepBox := getPreparedMeta(len(ops))
	defer putPreparedMeta(prepBox)
	out := dst
	var explicitOpaque bool
	for i, op := range ops {
		p, err := encodeMetaPipelineOpWithKeys(c, op, i, keyArena)
		if err != nil {
			return err
		}
		explicitOpaque = explicitOpaque || hasExplicitMetaOpaque(op)
		p.keepUser = out[i].Item.Key
		p.keepOpaque = out[i].Item.Opaque
		*prepBox = append(*prepBox, p)
	}
	prepared := *prepBox

	addrs = c.liveAddrs(addrs)
	if len(addrs) == 1 {
		return c.runValidatedMetaGroup(ctx, addrs[0], prepared, out, explicitOpaque, dstReset)
	}

	var first *addr
	sameNode := true
	for i := range prepared {
		nodeIndex, addr, err := pickAddrIndex(picker, addrs, prepared[i].key)
		if err != nil {
			return fmt.Errorf("pick node: %w", err)
		}
		prepared[i].nodeIndex = nodeIndex
		if first == nil {
			first = addr
		} else if addr != first {
			sameNode = false
		}
	}
	if sameNode {
		if first == nil {
			return fmt.Errorf("no available address: %w", ErrInvalidAddress)
		}
		return c.runValidatedMetaGroup(ctx, first, prepared, out, explicitOpaque, dstReset)
	}

	return c.runMetaFanout(ctx, addrs, prepared, out, explicitOpaque, dstReset)
}

func (c *Client) runMetaFanout(ctx context.Context, addrs []*addr, prepared []preparedMetaOp, out []MetaResult, explicitOpaque bool, dstReset *bool) error {
	var countStack [32]int
	var offsetStack [33]int
	var counts, offsets []int
	if len(addrs) <= len(countStack) {
		counts = countStack[:len(addrs)]
		offsets = offsetStack[:len(addrs)+1]
	} else {
		counts = make([]int, len(addrs))
		offsets = make([]int, len(addrs)+1)
	}
	for i := range prepared {
		counts[prepared[i].nodeIndex]++
	}
	for i := range addrs {
		offsets[i+1] = offsets[i] + counts[i]
		counts[i] = offsets[i]
	}
	groupBox := getPreparedMeta(len(prepared))
	if cap(*groupBox) < len(prepared) {
		*groupBox = make([]preparedMetaOp, len(prepared))
	}
	*groupBox = (*groupBox)[:len(prepared)]
	defer putPreparedMeta(groupBox)
	grouped := *groupBox
	for i := range prepared {
		group := prepared[i].nodeIndex
		copyOp := prepared[i]
		copyOp.keyBox = nil
		grouped[counts[group]] = copyOp
		counts[group]++
		prepared[i].lineBox = nil
	}

	active := 0
	for i := range addrs {
		if offsets[i] != offsets[i+1] {
			if explicitOpaque {
				if err := c.validateMetaGroup(grouped[offsets[i]:offsets[i+1]]); err != nil {
					return err
				}
			}
			counts[active] = i
			active++
		}
	}
	if err := resetMetaBatchDest(ctx, out, dstReset); err != nil {
		return err
	}
	errs := make([]error, len(addrs))
	if err := c.runFanout(ctx, active, func(runCtx context.Context, groupIndex int) {
		i := counts[groupIndex]
		errs[i] = c.metaPipelineDispatch(runCtx, addrs[i], grouped[offsets[i]:offsets[i+1]], out)
	}); err != nil {
		setMetaWaveError(c, out, grouped, MetaStatusNotExecuted, err)
		return err
	}
	return errors.Join(errs...)
}

// nonemptyRoutingSnapshot checks membership even when there are no keys to route.
func (c *Client) nonemptyRoutingSnapshot() ([]*addr, picker, error) {
	addrs, p, err := c.routingSnapshot()
	if err != nil {
		return nil, nil, err
	}
	if len(addrs) == 0 || p == nil {
		return nil, nil, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	return addrs, p, nil
}

func hasExplicitMetaOpaque(op MetaOp) bool {
	return (op.Get != nil && len(op.Get.Opaque) > 0) ||
		(op.Set != nil && len(op.Set.Opaque) > 0) ||
		(op.Delete != nil && len(op.Delete.Opaque) > 0) ||
		(op.Arithmetic != nil && len(op.Arithmetic.Opaque) > 0)
}

// validateMetaGroup checks caller-assigned opaque tokens before resetting any
// destination. Generated tokens are unique within each dispatch wave.
func (c *Client) validateMetaGroup(group []preparedMetaOp) error {
	limit := len(group)
	if c.rt != nil && c.rt.maxWaveOps > 0 {
		limit = min(limit, c.rt.maxWaveOps)
	}
	for len(group) > 0 {
		wave := group[:min(limit, len(group))]
		group = group[len(wave):]
		index, err := buildMetaPipelineIndex(wave)
		putMetaPipelineIndex(index)
		if err != nil {
			return err
		}
	}
	return nil
}

// dstReset lets callers that aggregate slot errors distinguish fresh results
// from stale slots left untouched by preflight failures.
func resetMetaBatchDest(ctx context.Context, dst []MetaResult, dstReset *bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for i := range dst {
		_ = takeMetaKeep(&dst[i])
	}
	if dstReset != nil {
		*dstReset = true
	}
	return nil
}

func (c *Client) runValidatedMetaGroup(
	ctx context.Context, node *addr, group []preparedMetaOp, dst []MetaResult, explicitOpaque bool, dstReset *bool,
) error {
	if explicitOpaque {
		if err := c.validateMetaGroup(group); err != nil {
			return err
		}
	}
	if err := resetMetaBatchDest(ctx, dst, dstReset); err != nil {
		return err
	}
	return c.metaPipelineDispatch(ctx, node, group, dst)
}

type metaWritableRange struct {
	start *byte // Keep a Go pointer, not a uintptr, while collecting/sorting ranges.
	size  int
}

// rejectAliasedMetaValues checks every reusable result buffer, even for zero
// lengths: the decoder can append up to cap. Pinned and prepared batches also
// use this preflight.
func rejectAliasedMetaValues(dst []MetaResult) error {
	var stack [64]metaWritableRange
	ranges := stack[:0]
	for i := range dst {
		item := &dst[i].Item
		for _, b := range [...][]byte{item.Value, item.Key, item.WireKey, item.Opaque} {
			if cap(b) != 0 {
				ranges = append(ranges, metaWritableRange{&b[:1][0], cap(b)})
			}
		}
	}
	slices.SortFunc(ranges, func(a, b metaWritableRange) int {
		x, y := uintptr(unsafe.Pointer(a.start)), uintptr(unsafe.Pointer(b.start)) // #nosec G103 -- compare addresses only; no conversion back to pointers
		if x < y {
			return -1
		}
		if x > y {
			return 1
		}
		return 0
	})
	for i := 1; i < len(ranges); i++ {
		prev, next := ranges[i-1], ranges[i]
		x, y := uintptr(unsafe.Pointer(prev.start)), uintptr(unsafe.Pointer(next.start)) // #nosec G103 -- compare ranges only; no conversion back to pointers
		if y-x < uintptr(prev.size) {
			return fmt.Errorf("overlapping meta result buffers: %w", ErrInvalidArgument)
		}
	}
	return nil
}
