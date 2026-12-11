package memcached

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
)

func (b *PreparedMetaBatch) refreshRoutes(ctx context.Context) error {
	for range maxPreparedRouteAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		clusterVersion := b.c.clusterVersion.Load()
		healthVersion := b.c.healthVersion.Load()
		addrs, picker := b.c.snapshotCluster()
		if picker == nil || len(addrs) == 0 {
			return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
		}
		if b.pinned {
			node, err := resolvePinnedAddr(addrs, b.pin)
			if err != nil {
				return err
			}
			if clusterVersion != b.c.clusterVersion.Load() ||
				healthVersion != b.c.healthVersion.Load() {
				continue
			}
			releasePreparedMetaGroups(b)
			if err := b.buildGroup(ctx, node, b.ops); err != nil {
				releasePreparedMetaGroups(b)
				return err
			}
			b.defaultWire = true
			b.clusterVersion = clusterVersion
			b.healthVersion = healthVersion
			return nil
		}
		addrs = b.c.liveAddrs(addrs)

		if len(b.ops) == 0 {
			releasePreparedMetaGroups(b)
			b.clusterVersion = clusterVersion
			b.healthVersion = healthVersion
			return nil
		}
		if cap(b.routed) < len(b.ops) {
			b.routed = make([]int, len(b.ops))
		}
		b.routed = b.routed[:len(b.ops)]
		if cap(b.counts) < len(addrs) {
			b.counts = make([]int, len(addrs))
			b.offsets = make([]int, len(addrs)+1)
		}
		b.counts = b.counts[:len(addrs)]
		b.offsets = b.offsets[:len(addrs)+1]
		clear(b.counts)
		clear(b.offsets)
		for i := range b.ops {
			if err := ctx.Err(); err != nil {
				return err
			}
			nodeIndex, _, err := pickAddrIndex(picker, addrs, b.ops[i].key)
			if err != nil {
				return fmt.Errorf("pick node: %w", err)
			}
			b.routed[i] = nodeIndex
			b.counts[nodeIndex]++
		}
		for i := range addrs {
			b.offsets[i+1] = b.offsets[i] + b.counts[i]
			b.counts[i] = b.offsets[i]
		}
		if cap(b.grouped) < len(b.ops) {
			b.grouped = make([]preparedMetaOp, len(b.ops))
		}
		b.grouped = b.grouped[:len(b.ops)]
		for i, group := range b.routed {
			b.grouped[b.counts[group]] = b.ops[i]
			b.counts[group]++
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if clusterVersion != b.c.clusterVersion.Load() ||
			healthVersion != b.c.healthVersion.Load() {
			continue
		}
		releasePreparedMetaGroups(b)
		for i, node := range addrs {
			start, end := b.offsets[i], b.offsets[i+1]
			if err := b.buildGroup(ctx, node, b.grouped[start:end]); err != nil {
				releasePreparedMetaGroups(b)
				return err
			}
		}
		b.defaultWire = true
		b.clusterVersion = clusterVersion
		b.healthVersion = healthVersion
		return nil
	}
	return preparedRouteChurn(ctx)
}

func resolvePinnedAddr(addrs []*addr, pin Server) (*addr, error) {
	want := endpointID(serverNetwork(pin), pin.Address)
	for _, a := range addrs {
		if a != nil && a.id() == want {
			return a, nil
		}
	}
	return nil, fmt.Errorf("node target %s: %w", pin.Address, ErrInvalidAddress)
}

func (b *PreparedMetaBatch) buildGroup(ctx context.Context, node *addr, ops []preparedMetaOp) error {
	if len(ops) == 0 {
		return ctx.Err()
	}
	b.groups = append(b.groups, preparedMetaBatchGroup{node: node, ops: ops})
	group := &b.groups[len(b.groups)-1]
	for len(ops) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := b.c.waveSize(len(ops))
		wave := ops[:n]
		if err := validateMetaWaveNoops(wave); err != nil {
			return err
		}
		index, err := buildMetaPipelineIndex(wave)
		if err != nil {
			return err
		}
		raw := b.takeRaw()
		if raw == nil {
			raw = encodePreparedMetaBatch(wave)
		} else {
			raw = encodePreparedMetaBatchInto(raw[:0], wave)
		}
		group.waves = append(group.waves, preparedMetaBatchWave{raw: raw, index: index})
		ops = ops[n:]
	}
	return ctx.Err()
}

func (b *PreparedMetaBatch) rebuildWire(values [][]byte) {
	for i := range b.groups {
		group := &b.groups[i]
		ops := group.ops
		for j := range group.waves {
			wave := &group.waves[j]
			n := b.c.waveSize(len(ops))
			wave.raw = encodePreparedMetaBatchValues(wave.raw[:0], ops[:n], b.valueSlot, b.defaultValues, values)
			ops = ops[n:]
		}
	}
	b.defaultWire = values == nil
}

func (b *PreparedMetaBatch) takeRaw() []byte {
	if len(b.raws) == 0 {
		return nil
	}
	last := len(b.raws) - 1
	raw := b.raws[last]
	b.raws[last] = nil
	b.raws = b.raws[:last]
	return raw
}

func (b *PreparedMetaBatch) release() {
	if b == nil {
		return
	}
	for i := range b.ops {
		putBuilderBox(b.ops[i].lineBox)
		putBuilderBox(b.ops[i].keyBox)
		b.ops[i] = preparedMetaOp{}
	}
	b.ops = nil
	b.dst = nil
	releasePreparedMetaGroups(b)
	b.groups = nil
	b.valueOps = nil
	b.valueSlot = nil
	b.defaultValues = nil
	b.routed = nil
	b.counts = nil
	b.offsets = nil
	b.grouped = nil
	b.raws = nil
	b.pin = Server{}
	b.pinned = false
	b.c = nil
}

func encodePreparedMetaBatch(ops []preparedMetaOp) []byte {
	var barrier encodedMetaBarrier
	need := 0
	for i := range ops {
		need += len(ops[i].line) + len(ops[i].body) + len(ops[i].tail)
		if ops[i].noop {
			barrier = ops[i].barrier
		}
	}
	need += metaQuietBarrierLen(barrier)
	return encodePreparedMetaBatchInto(make([]byte, 0, need), ops)
}

func encodePreparedMetaBatchInto(raw []byte, ops []preparedMetaOp) []byte {
	var barrier encodedMetaBarrier
	for i := range ops {
		raw = append(raw, ops[i].line...)
		raw = append(raw, ops[i].body...)
		raw = append(raw, ops[i].tail...)
		if ops[i].noop {
			barrier = ops[i].barrier
		}
	}
	return appendMetaQuietBarrier(raw, barrier)
}

func encodePreparedMetaBatchValues(
	raw []byte,
	ops []preparedMetaOp,
	valueSlot []int,
	defaultValues, values [][]byte,
) []byte {
	var barrier encodedMetaBarrier
	for i := range ops {
		op := &ops[i]
		body := op.body
		if slot := valueSlot[op.idx]; slot >= 0 {
			body = defaultValues[slot]
			if values != nil {
				body = values[slot]
			}
			raw = appendMetaSetHeaderLength(raw, op.line, len(body))
		} else {
			raw = append(raw, op.line...)
		}
		raw = append(raw, body...)
		raw = append(raw, op.tail...)
		if op.noop {
			barrier = op.barrier
		}
	}
	return appendMetaQuietBarrier(raw, barrier)
}

func appendMetaSetHeaderLength(dst, line []byte, valueLen int) []byte {
	commandEnd := bytes.IndexByte(line, _SpaceByte)
	if commandEnd < 0 {
		return append(dst, line...)
	}
	keyEndRel := bytes.IndexByte(line[commandEnd+1:], _SpaceByte)
	if keyEndRel < 0 {
		return append(dst, line...)
	}
	tokenStart := commandEnd + 1 + keyEndRel + 1
	tokenEndRel := bytes.IndexByte(line[tokenStart:], _SpaceByte)
	tokenEnd := len(line) - len(_CRLFBytes)
	if tokenEndRel >= 0 {
		tokenEnd = tokenStart + tokenEndRel
	}
	dst = append(dst, line[:tokenStart]...)
	dst = strconv.AppendInt(dst, int64(valueLen), 10)
	return append(dst, line[tokenEnd:]...)
}

func releasePreparedMetaGroups(b *PreparedMetaBatch) {
	if b == nil {
		return
	}
	for i := range b.groups {
		for _, wave := range b.groups[i].waves {
			putMetaPipelineIndex(wave.index)
			if wave.raw != nil {
				b.raws = append(b.raws, wave.raw[:0])
			}
		}
		b.groups[i] = preparedMetaBatchGroup{}
	}
	b.groups = b.groups[:0]
}
