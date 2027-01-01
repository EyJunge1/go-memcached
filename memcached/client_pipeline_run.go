package memcached

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// release returns pooled request and response objects for every queued op.
func (p *Pipeline) release() {
	for _, op := range p.ops {
		releaseReqAndResp(op.req, op.resp)
	}
	clear(p.ops)
	p.ops = p.ops[:0]
	clear(p.errs)
	p.errs = p.errs[:0]
	clear(p.resultDsts)
	clear(p.getDsts)
	clear(p.arithDsts)
	clear(p.routed)
	p.routed = p.routed[:0]
	clear(p.groupedOps)
	p.groupedOps = p.groupedOps[:0]
	clear(p.groupCounts)
	p.groupCounts = p.groupCounts[:0]
	clear(p.groupOffsets)
	p.groupOffsets = p.groupOffsets[:0]
	if q := p.queue; q != nil {
		clear(p.keyBuf)
		q.keys = p.keyBuf[:0]
		if cap(q.keys) > _maxPooledBufferCap {
			q.keys = nil
		}
		p.queue, p.keyBuf = nil, nil
		p.resultDsts, p.getDsts, p.arithDsts = nil, nil, nil
		if cap(p.ops) > _maxPooledPipelineFrames {
			p.ops = nil
			return
		}
		if cap(p.ops) > 1 {
			q.ops = p.ops
		}
		p.ops = p.single[:0]
		_pipelineQueuePool.Put(q)
	}
}

func (p *Pipeline) routedBuf() []int {
	var routedStack [32]int
	if len(p.ops) <= len(routedStack) {
		return routedStack[:len(p.ops)]
	}
	if cap(p.routed) < len(p.ops) {
		p.routed = make([]int, len(p.ops))
	}
	p.routed = p.routed[:len(p.ops)]
	return p.routed
}

func (p *Pipeline) routeOps(
	addrs []*addr,
	picker picker,
	routed []int,
) (valid, first int, sameNode bool) {
	for i := range routed {
		routed[i] = -1
	}
	first = -1
	sameNode = true
	for i := range p.ops {
		nodeIndex, _, err := pickAddrIndex(picker, addrs, p.ops[i].key)
		if err != nil {
			err = fmt.Errorf("pick node: %w", err)
			if p.ops[i].result != nil {
				p.ops[i].result.State = PipelineStateNotExecuted
				p.ops[i].result.Err = err
			}
			p.errs = append(p.errs, err)
			continue
		}
		routed[i] = nodeIndex
		valid++
		if first < 0 {
			first = nodeIndex
		} else if nodeIndex != first {
			sameNode = false
		}
	}
	return valid, first, sameNode
}

func (p *Pipeline) buildOpGroups(addrs []*addr, routed []int, valid int) int {
	if cap(p.groupCounts) < len(addrs) {
		p.groupCounts = make([]int, len(addrs))
	}
	p.groupCounts = p.groupCounts[:len(addrs)]
	clear(p.groupCounts)
	if cap(p.groupOffsets) < len(addrs)+1 {
		p.groupOffsets = make([]int, len(addrs)+1)
	}
	p.groupOffsets = p.groupOffsets[:len(addrs)+1]
	clear(p.groupOffsets)
	if cap(p.groupedOps) < valid {
		p.groupedOps = make([]pipeOp, valid)
	}
	p.groupedOps = p.groupedOps[:valid]
	for _, nodeIndex := range routed {
		if nodeIndex >= 0 {
			p.groupCounts[nodeIndex]++
		}
	}
	activeGroups := 0
	for i := range addrs {
		p.groupOffsets[i+1] = p.groupOffsets[i] + p.groupCounts[i]
		if p.groupCounts[i] > 0 {
			activeGroups++
		}
		p.groupCounts[i] = p.groupOffsets[i]
	}
	for i, group := range routed {
		if group < 0 {
			continue
		}
		p.groupedOps[p.groupCounts[group]] = p.ops[i]
		p.groupCounts[group]++
	}
	return activeGroups
}

func (p *Pipeline) runGrouped(ctx context.Context, addrs []*addr, activeGroups int) []error {
	if activeGroups > 1 {
		if err := p.validateFanoutDestinations(); err != nil {
			failNotExecuted(p.groupedOps, err)
			return []error{err}
		}
	}
	if activeGroups == 1 {
		for i, node := range addrs {
			if p.groupOffsets[i] != p.groupOffsets[i+1] {
				ops := p.groupedOps[p.groupOffsets[i]:p.groupOffsets[i+1]]
				return []error{p.runAddr(ctx, node, ops)}
			}
		}
	}
	n := 0
	for i := range addrs {
		if p.groupOffsets[i] != p.groupOffsets[i+1] {
			p.groupCounts[n] = i
			n++
		}
	}
	// Keep node errors in address order, followed by any fanout failure.
	errs := make([]error, n+1)
	if err := p.c.runFanout(ctx, n, func(runCtx context.Context, group int) {
		i := p.groupCounts[group]
		ops := p.groupedOps[p.groupOffsets[i]:p.groupOffsets[i+1]]
		errs[group] = p.runAddr(runCtx, addrs[i], ops)
	}); err != nil {
		failNotExecuted(p.groupedOps, err)
		errs[n] = err
		return errs
	}
	return errs[:n]
}

// Run writes every queued frame, then reads every reply. Distinct nodes run concurrently.
// After Run the queue is empty and p may be reused.
func (p *Pipeline) Run(ctx context.Context) (err error) {
	if p == nil || p.c == nil {
		return fmt.Errorf("nil pipeline: %w", ErrInvalidArgument)
	}
	if p.prepareErr != nil {
		return p.prepareErr
	}
	if p.prepared {
		return fmt.Errorf("prepared pipeline: %w", ErrInvalidArgument)
	}
	nOps := len(p.ops)
	if p.c.observer() != nil {
		start := time.Now()
		defer func() {
			p.c.observeEvent(ctx, OpEvent{
				Op:       OpPipeline,
				Duration: time.Since(start),
				Err:      err,
				Keys:     nOps,
			})
		}()
	}
	defer p.release()
	if p.c.closed.Load() {
		return p.abortRun(ErrClosed)
	}
	if err = ctx.Err(); err != nil {
		return p.abortRun(err)
	}
	addrs, picker, routeErr := p.c.nonemptyRoutingSnapshot()
	if routeErr != nil {
		return p.abortRun(routeErr)
	}
	if len(p.ops) == 0 {
		return errors.Join(p.errs...)
	}
	addrs = p.c.liveAddrs(addrs)
	if len(addrs) == 1 {
		if err := p.runAddr(ctx, addrs[0], p.ops); err != nil {
			return errors.Join(append(p.errs, err)...)
		}
		return errors.Join(p.errs...)
	}

	routed := p.routedBuf()
	valid, first, sameNode := p.routeOps(addrs, picker, routed)
	if valid == len(p.ops) && sameNode {
		if err := p.runAddr(ctx, addrs[first], p.ops); err != nil {
			return errors.Join(append(p.errs, err)...)
		}
		return errors.Join(p.errs...)
	}

	activeGroups := p.buildOpGroups(addrs, routed, valid)
	errs := p.runGrouped(ctx, addrs, activeGroups)
	return errors.Join(append(p.errs, errs...)...)
}

func (p *Pipeline) abortRun(err error) error {
	failNotExecuted(p.ops, err)
	if len(p.errs) == 0 {
		return err
	}
	return errors.Join(append(p.errs, err)...)
}

// shouldDiscardPipelineConn reports whether a pipeline error must drop the socket.
func shouldDiscardPipelineConn(err error) bool {
	if err == nil {
		return false
	}
	_, interrupted := errors.AsType[*pipelineInterruptedIO](err)
	return interrupted || shouldDiscardConn(err)
}

func finishPipelineConn(cn wireConn, err error) {
	if shouldDiscardPipelineConn(err) {
		if pool := cn.getConnPool(); pool != nil {
			_ = pool.discard(cn)
			return
		}
		_ = cn.closeSilent()
		return
	}
	_ = cn.release()
}

func pipelineAddrIndex(addrs []*addr, want *addr) (int, error) {
	if want != nil && want.slot >= 0 && want.slot < len(addrs) && addrs[want.slot] == want {
		return want.slot, nil
	}
	for i, node := range addrs {
		if node == want {
			return i, nil
		}
	}
	return -1, fmt.Errorf("picker returned an address outside its snapshot: %w", ErrInvalidAddress)
}
