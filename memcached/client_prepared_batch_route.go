package memcached

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
)

// Prepare has no caller context; bound snapshot retries there as well as in Run.
const _maxPreparedRouteAttempts = 8

func preparedRouteChurn(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf("routing changed during prepared batch refresh: %w", ErrInvalidAddress)
}

type preparedRouteSnapshot struct {
	picker         picker
	addrs          []*addr
	clusterVersion uint64
	healthVersion  uint64
}

func (c *Client) preparedRouteSnapshot(ctx context.Context) (preparedRouteSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return preparedRouteSnapshot{}, err
	}
	s := preparedRouteSnapshot{
		clusterVersion: c.clusterVersion.Load(),
		healthVersion:  c.healthVersion.Load(),
	}
	s.addrs, s.picker = c.snapshotCluster()
	if s.picker == nil || len(s.addrs) == 0 {
		return preparedRouteSnapshot{}, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	return s, nil
}

func (s preparedRouteSnapshot) changed(c *Client) bool {
	return s.clusterVersion != c.clusterVersion.Load() || s.healthVersion != c.healthVersion.Load()
}

func (b *PreparedBatch) refreshRoutes() error {
	return b.refreshRoutesContext(context.Background())
}

func (b *PreparedBatch) refreshRoutesContext(ctx context.Context) error {
	// Groups can refer to p.groupedOps, which is overwritten in place. Drop
	// the old route before reusing either slice. Client versions start at 1;
	// leave the cache invalid if a refresh fails after discarding its groups.
	b.clusterVersion = 0
	b.releaseGroups()
	for range _maxPreparedRouteAttempts {
		s, err := b.c.preparedRouteSnapshot(ctx)
		if err != nil {
			return err
		}
		addrs := b.c.liveAddrs(s.addrs)
		switch {
		case len(b.p.ops) == 0:
		case len(addrs) == 1:
			b.groups = append(b.groups, preparedBatchGroup{node: addrs[0], ops: b.p.ops})
		default:
			if err := b.routePreparedOps(ctx, addrs, s.picker); err != nil {
				return err
			}
			if s.changed(b.c) {
				continue
			}
			b.appendRoutedGroups(addrs)
		}
		if err := b.buildGroupFrames(ctx); err != nil {
			b.releaseGroups()
			return err
		}
		if s.changed(b.c) {
			b.releaseGroups()
			continue
		}
		b.clusterVersion = s.clusterVersion
		b.healthVersion = s.healthVersion
		return nil
	}
	return preparedRouteChurn(ctx)
}

func (b *PreparedBatch) routePreparedOps(ctx context.Context, addrs []*addr, picker picker) error {
	p := b.p
	if cap(p.routed) < len(p.ops) {
		p.routed = make([]int, len(p.ops))
	}
	p.routed = p.routed[:len(p.ops)]
	for i := range p.ops {
		if err := ctx.Err(); err != nil {
			return err
		}
		nodeIndex, _, err := pickAddrIndex(picker, addrs, p.ops[i].key)
		if err != nil {
			return fmt.Errorf("pick node: %w", err)
		}
		p.routed[i] = nodeIndex
	}
	return ctx.Err()
}

func (b *PreparedBatch) appendRoutedGroups(addrs []*addr) {
	p := b.p
	activeGroups := p.buildOpGroups(addrs, p.routed, len(p.ops))
	if cap(b.groups) < activeGroups {
		b.groups = make([]preparedBatchGroup, 0, activeGroups)
	}
	for i, node := range addrs {
		start, end := p.groupOffsets[i], p.groupOffsets[i+1]
		if start != end {
			b.groups = append(b.groups, preparedBatchGroup{
				node: node,
				ops:  p.groupedOps[start:end],
			})
		}
	}
}

func (b *PreparedBatch) buildGroupFrames(ctx context.Context) error {
	for i := range b.groups {
		if err := b.buildFrames(ctx, &b.groups[i]); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (b *PreparedBatch) buildFrames(ctx context.Context, group *preparedBatchGroup) error {
	if len(group.ops) == b.c.waveSize(len(group.ops)) {
		frames, err := pipelineFrames(group.ops)
		if err != nil {
			return err
		}
		group.frames = frames
		return ctx.Err()
	}
	for ops := group.ops; len(ops) > 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := b.c.waveSize(len(ops))
		frames, err := pipelineFrames(ops[:n])
		if err != nil {
			return err
		}
		group.waveFrames = append(group.waveFrames, frames)
		ops = ops[n:]
	}
	return ctx.Err()
}

func (b *PreparedBatch) bindValues(values [][]byte) error {
	for i, value := range values {
		req := b.p.ops[b.valueOps[i]].req
		req.body = value
		if len(req.body) == len(b.defaultValues[i]) {
			continue
		}
		if b.valueHeaders == nil {
			b.valueHeaders = make([]preparedValueHeader, len(b.valueOps))
		}
		// Patch scratch, not the captured header: even a partial patch failure
		// can be rolled back without reparsing any frame.
		header := &b.valueHeaders[i]
		header.original = req.raw
		req.raw = append(header.scratch[:0], req.raw...)
		if err := patchStorageValueLength(req, len(req.body)); err != nil {
			return err
		}
	}
	return nil
}

func (b *PreparedBatch) restoreDefaultValues() {
	for i, opIndex := range b.valueOps {
		req := b.p.ops[opIndex].req
		req.body = b.defaultValues[i]
		if b.valueHeaders == nil {
			continue
		}
		header := &b.valueHeaders[i]
		if header.original == nil {
			continue
		}
		header.scratch, req.raw, header.original = req.raw, header.original, nil
		if req.rawBox != nil {
			*req.rawBox = req.raw
		}
	}
}

func resetPreparedBatch(ops []pipeOp) {
	for i := range ops {
		op := &ops[i]
		if op.result != nil {
			*op.result = PipelineResult{}
		}

		if op.resp != nil {
			// Clear without writing nil literals (NilAway treats those as
			// flowing into later trimCRLF/parse sites). Truncate is enough;
			// reused slots overwrite on the next recv.
			op.resp.rawLines = op.resp.rawLines[:0]
			op.resp.arithValue = 0
		}
	}
}

func isPreparedValueOp(req *request) bool {
	if req == nil {
		return false
	}
	return bytes.Equal(req.cmd, _SetBytes) ||
		bytes.Equal(req.cmd, _AddBytes) ||
		bytes.Equal(req.cmd, _ReplaceBytes) ||
		bytes.Equal(req.cmd, _AppendBytes) ||
		bytes.Equal(req.cmd, _PrependBytes) ||
		bytes.Equal(req.cmd, _CasBytes)
}

// patchStorageValueLength updates the ASCII bytes field without rebuilding the
// command. Prepared request buffers normally have enough spare capacity even
// when the decimal field grows.
func patchStorageValueLength(req *request, valueLen int) error {
	if req == nil || len(req.raw) < 3 || !bytes.HasSuffix(req.raw, _CRLFBytes) {
		return fmt.Errorf("invalid prepared storage frame: %w", ErrInvalidArgument)
	}
	tokenEnd := len(req.raw) - len(_CRLFBytes)
	if bytes.Equal(req.cmd, _CasBytes) {
		casStart := bytes.LastIndexByte(req.raw[:tokenEnd], _SpaceByte)
		if casStart < 0 {
			return fmt.Errorf("invalid prepared cas frame: %w", ErrInvalidArgument)
		}
		tokenEnd = casStart
	}
	tokenStart := bytes.LastIndexByte(req.raw[:tokenEnd], _SpaceByte) + 1
	if tokenStart <= 0 || tokenStart >= tokenEnd {
		return fmt.Errorf("invalid prepared storage length: %w", ErrInvalidArgument)
	}
	var digits [20]byte
	encoded := strconv.AppendInt(digits[:0], int64(valueLen), 10)
	oldLen := tokenEnd - tokenStart
	newTotal := len(req.raw) + len(encoded) - oldLen
	if newTotal > cap(req.raw) {
		raw := make([]byte, newTotal)
		copy(raw, req.raw[:tokenStart])
		copy(raw[tokenStart:], encoded)
		copy(raw[tokenStart+len(encoded):], req.raw[tokenEnd:])
		req.raw = raw
	} else {
		oldTotal := len(req.raw)
		req.raw = req.raw[:newTotal]
		copy(req.raw[tokenStart+len(encoded):], req.raw[tokenEnd:oldTotal])
		copy(req.raw[tokenStart:], encoded)
	}
	if req.rawBox != nil {
		*req.rawBox = req.raw
	}
	return nil
}
