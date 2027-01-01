package memcached

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	same, err := scratch.routeKeys(picker, addrs, wired)
	if err != nil {
		return err
	}
	if same {
		return runSingle(addrs[scratch.routed[0]])
	}

	nodes := scratch.groupKeys(wired)

	type getGroup struct {
		node       *addr
		plan       getWavePlan
		outcomes   getOutcomes
		start, end int
	}
	groups := make([]getGroup, 0, min(len(wired), len(addrs)))
	for i := range scratch.counts {
		start, end := scratch.offsets[i], scratch.offsets[i+1]
		if start == end {
			continue
		}
		nodeIndex := i
		if nodes != nil {
			nodeIndex = nodes[i]
		}
		node := addrs[nodeIndex]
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

// routeKeys records each key's node and reports whether all keys share one node.
func (s *getFanoutScratch) routeKeys(p picker, addrs []*addr, wired [][]byte) (bool, error) {
	routed := s.routed
	same := true
	for i := range wired {
		nodeIndex, _, err := pickAddrIndex(p, addrs, wired[i])
		if err != nil {
			return false, fmt.Errorf("pick node: %w", err)
		}
		routed[i] = nodeIndex
		if i > 0 && nodeIndex != routed[0] {
			same = false
		}
	}
	return same, nil
}

// For sparse membership, compact node indices in membership order. This
// avoids two node-sized arrays while preserving per-node request order.
func (s *getFanoutScratch) groupKeys(wired [][]byte) []int {
	var nodes []int
	if len(s.counts) == 0 {
		nodes = slices.Clone(s.routed)
		slices.Sort(nodes)
		nodes = slices.Compact(nodes)
		for i, node := range s.routed {
			s.routed[i], _ = slices.BinarySearch(nodes, node)
		}
		s.resizeNodes(len(nodes))
	}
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
	return nodes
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
	if nodes > _maxPooledGetFanout && keys <= _maxPooledGetFanout {
		nodes = 0
	}
	s.resizeNodes(nodes)
	return s
}

func (s *getFanoutScratch) resizeNodes(nodes int) {
	if cap(s.counts) < nodes {
		s.counts = make([]int, nodes)
		s.offsets = make([]int, nodes+1)
	}
	s.counts = s.counts[:nodes]
	s.offsets = s.offsets[:nodes+1]
	clear(s.counts)
	clear(s.offsets)
}

func putGetFanoutScratch(s *getFanoutScratch) {
	if s == nil {
		return
	}
	clear(s.routed)
	clear(s.keys)
	if cap(s.routed) > _maxPooledGetFanout || cap(s.counts) > _maxPooledGetFanout {
		return
	}
	s.routed = s.routed[:0]
	s.keys = s.keys[:0]
	s.idx = s.idx[:0]
	s.counts = s.counts[:0]
	s.offsets = s.offsets[:0]
	_getFanoutPool.Put(s)
}
