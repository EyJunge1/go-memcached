package memcached

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

func (c *Client) getFromNodes(
	ctx context.Context,
	command string,
	expiry Exptime,
	keys [][]byte,
	dst []GetResult,
	withCAS bool,
	extra []string,
	partial *getOutcomes,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	addrs, picker := c.snapshotCluster()
	if picker == nil || len(addrs) == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	addrs = c.liveAddrs(addrs)

	wired, box, hdrp, err := c.wireGetKeys(keys)
	if err != nil {
		return err
	}
	defer releaseWiredGetKeys(box, hdrp)
	plan, err := newGetWavePlan(command, expiry, withCAS, extra)
	if err != nil {
		return err
	}
	runSingle := func(node *addr) error {
		p, err := plan.forNode(c, node, wired)
		if err != nil {
			return err
		}
		return c.runGetAddrWaves(ctx, node, p, wired, nil, dst, partial)
	}

	if len(addrs) == 1 {
		return runSingle(addrs[0])
	}

	if len(wired) == 1 {
		addr, err := picker.Pick(addrs, wired[0])
		if err != nil {
			return fmt.Errorf("pick node: %w", err)
		}
		return runSingle(addr)
	}

	scratch := takeGetFanoutScratch(len(wired), len(addrs))
	defer putGetFanoutScratch(scratch)
	routed := scratch.routed
	same := true
	for i := range wired {
		nodeIndex, _, err := pickAddrIndex(picker, addrs, wired[i])
		if err != nil {
			return fmt.Errorf("pick node: %w", err)
		}
		routed[i] = nodeIndex
		if i > 0 && nodeIndex != routed[0] {
			same = false
		}
	}
	if same {
		return runSingle(addrs[routed[0]])
	}

	scratch.groupKeys(wired)

	type getGroup struct {
		node       *addr
		start, end int
		plan       getWavePlan
		outcomes   getOutcomes
	}
	groups := make([]getGroup, 0, len(addrs))
	for i, node := range addrs {
		start, end := scratch.offsets[i], scratch.offsets[i+1]
		if start == end {
			continue
		}
		p, err := plan.forNode(c, node, scratch.keys[start:end])
		if err != nil {
			return err
		}
		groups = append(groups, getGroup{node: node, start: start, end: end, plan: p})
	}
	errs := make([]error, len(groups))
	runErr := c.runFanout(ctx, len(groups), func(runCtx context.Context, i int) {
		g := &groups[i]
		var outcomes *getOutcomes
		if partial != nil {
			outcomes = &g.outcomes
		}
		errs[i] = c.runGetAddrWaves(runCtx, g.node, g.plan,
			scratch.keys[g.start:g.end], scratch.idx[g.start:g.end], dst, outcomes)
	})
	if partial != nil {
		for _, g := range groups {
			partial.hits += g.outcomes.hits
			partial.misses += g.outcomes.misses
			partial.bytes += g.outcomes.bytes
		}
	}
	if runErr != nil {
		return runErr
	}
	return errors.Join(errs...)
}

type getFanoutScratch struct {
	routed  []int
	keys    [][]byte
	idx     []int
	counts  []int
	offsets []int
}

func (s *getFanoutScratch) groupKeys(wired [][]byte) {
	for _, nodeIndex := range s.routed {
		s.counts[nodeIndex]++
	}
	for i := range s.counts {
		s.offsets[i+1] = s.offsets[i] + s.counts[i]
		s.counts[i] = s.offsets[i]
	}
	for i, group := range s.routed {
		at := s.counts[group]
		s.keys[at] = wired[i]
		s.idx[at] = i
		s.counts[group]++
	}
}

const _maxPooledGetFanout = 1024

func newGetFanoutScratch() *getFanoutScratch {
	const initialKeys, initialNodes = 32, 4
	return &getFanoutScratch{
		routed:  make([]int, 0, initialKeys),
		keys:    make([][]byte, 0, initialKeys),
		idx:     make([]int, 0, initialKeys),
		counts:  make([]int, 0, initialNodes),
		offsets: make([]int, 0, initialNodes+1),
	}
}

var _getFanoutPool = sync.Pool{
	New: func() any { return newGetFanoutScratch() },
}

func takeGetFanoutScratch(keys, nodes int) *getFanoutScratch {
	s, ok := _getFanoutPool.Get().(*getFanoutScratch)
	if !ok || s == nil {
		s = newGetFanoutScratch()
	}
	if cap(s.routed) < keys {
		s.routed = make([]int, keys)
		s.keys = make([][]byte, keys)
		s.idx = make([]int, keys)
	}
	s.routed = s.routed[:keys]
	s.keys = s.keys[:keys]
	s.idx = s.idx[:keys]
	if cap(s.counts) < nodes {
		s.counts = make([]int, nodes)
		s.offsets = make([]int, nodes+1)
	}
	s.counts = s.counts[:nodes]
	s.offsets = s.offsets[:nodes+1]
	clear(s.counts)
	clear(s.offsets)
	return s
}

func putGetFanoutScratch(s *getFanoutScratch) {
	if s == nil {
		return
	}
	clear(s.routed)
	clear(s.keys)
	if cap(s.routed) > _maxPooledGetFanout {
		return
	}
	s.routed = s.routed[:0]
	s.keys = s.keys[:0]
	s.idx = s.idx[:0]
	s.counts = s.counts[:0]
	s.offsets = s.offsets[:0]
	_getFanoutPool.Put(s)
}
