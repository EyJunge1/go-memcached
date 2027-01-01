package memcached

import (
	"fmt"
	"sync"
)

// Pipeline queues text commands, then writes every frame and reads every reply.
// NoReply mutations belong on Meta().Batch.
// A Pipeline must not be used concurrently; enqueue then Run on one goroutine.
// Each operation needs its own destinations, including disjoint GetResult.Value
// capacity ranges. Multi-node runs check destination overlap before I/O.
// The caller must exclusively own destinations and their writable buffers from
// enqueue through Run; overlapping storage across concurrent calls is not checked.
// Borrowed storage values must not overlap writable destinations.
// A Pipeline without a bound client rejects Run and Prepare with ErrInvalidArgument.
type Pipeline struct {
	prepareErr   error
	c            *Client
	queue        *pipelineQueue
	resultDsts   map[*PipelineResult]struct{}
	getDsts      map[*GetResult]struct{}
	arithDsts    map[*uint64]struct{}
	ops          []pipeOp
	errs         []error
	keyBuf       []byte
	routed       []int
	groupedOps   []pipeOp
	groupCounts  []int
	groupOffsets []int
	single       [1]pipeOp
	nextGetGroup uint64
	prepared     bool
}

// PipelineState describes how far one queued operation progressed.
type PipelineState uint8

const (
	// PipelineStateNotExecuted means no frame is known to have reached the server.
	// Zero PipelineState is unset/invalid (enums start at one).
	PipelineStateNotExecuted PipelineState = iota + 1
	// PipelineStateInvalid means local validation rejected the operation.
	PipelineStateInvalid
	// PipelineStateUnknown means the frame may have executed but no trustworthy reply was available.
	PipelineStateUnknown
	// PipelineStateDone means a complete, valid server reply was read. Err may still report
	// a nominal protocol outcome such as ErrNotStored or ErrExists.
	PipelineStateDone
)

// PipelineResult receives the outcome of one queued operation.
// Reuse it across runs to avoid allocations, but do not attach the same
// destination to more than one operation in a run.
type PipelineResult struct {
	// Err reports the operation's protocol outcome or why it could not complete.
	// Nil Err with State Done means
	// success (or a Get miss with Found false on the GetResult destination).
	Err error
	// State is how far this queued op progressed (see PipelineState).
	State PipelineState
}

// pipeOp is one queued text Pipeline frame.
type pipeOp struct {
	req      *request
	resp     *response
	getDst   *GetResult
	arithDst *uint64
	result   *PipelineResult

	getCommand string
	key        []byte
	getExtra   []string

	getGroup   uint64
	getExpiry  Exptime
	getWithCAS bool
}

type pipelineQueue struct {
	resultDsts map[*PipelineResult]struct{}
	getDsts    map[*GetResult]struct{}
	arithDsts  map[*uint64]struct{}
	ops        []pipeOp
	keys       []byte
}

var _pipelineQueuePool sync.Pool

// Borrow only on first use, including after a previous Run returned its queue.
func (p *Pipeline) acquireQueue() {
	q, _ := _pipelineQueuePool.Get().(*pipelineQueue)
	if q == nil {
		q = &pipelineQueue{keys: make([]byte, 0, _defaultBufferSize)}
	}
	p.queue = q
	p.keyBuf = q.keys
	if cap(q.ops) > 1 {
		p.ops = q.ops
	} else {
		p.ops = p.single[:0]
	}
}

// Pipeline begins a write-then-read text batch. Meta commands use Meta().Batch.
func (c *Client) Pipeline() *Pipeline {
	return &Pipeline{c: c}
}

// wireKey returns a key owned by the pipeline until Run completes.
// This keeps routing and the already-encoded wire frame consistent if the
// caller reuses its key buffer before Run.
func (p *Pipeline) wireKey(key []byte) (wired []byte, box *[]byte) {
	if p.queue == nil {
		p.acquireQueue()
	}
	if p.c.hasNS() {
		return p.c.nsKey(key)
	}
	start := len(p.keyBuf)
	p.keyBuf = append(p.keyBuf, key...)
	return p.keyBuf[start:], nil
}

func (p *Pipeline) pipelineResult(out *PipelineResult) (*PipelineResult, bool) {
	if out == nil {
		return nil, true
	}
	p.ensureAliasIndexes()
	if p.resultDsts != nil {
		if _, exists := p.resultDsts[out]; exists {
			p.errs = append(p.errs, fmt.Errorf(
				"duplicate pipeline result destination: %w", ErrInvalidArgument,
			))
			return nil, false
		}
		*out = PipelineResult{}
		return out, true
	}
	for i := range p.ops {
		if p.ops[i].result == out {
			p.errs = append(p.errs, fmt.Errorf(
				"duplicate pipeline result destination: %w", ErrInvalidArgument,
			))
			return nil, false
		}
	}
	*out = PipelineResult{}
	return out, true
}

func (p *Pipeline) hasGetDst(dst *GetResult) bool {
	p.ensureAliasIndexes()
	if p.getDsts != nil {
		_, exists := p.getDsts[dst]
		return exists
	}
	for i := range p.ops {
		if p.ops[i].getDst == dst {
			return true
		}
	}
	return false
}

func (p *Pipeline) hasArithmeticDst(dst *uint64) bool {
	if p.arithDsts != nil {
		_, exists := p.arithDsts[dst]
		return exists
	}
	for i := range p.ops {
		if p.ops[i].arithDst == dst {
			return true
		}
	}
	return false
}

const _pipelineAliasIndexThreshold = 16

func (p *Pipeline) ensureAliasIndexes() {
	if p.resultDsts != nil || len(p.ops) < _pipelineAliasIndexThreshold {
		return
	}
	q := p.queue
	if q.resultDsts == nil {
		q.resultDsts = make(map[*PipelineResult]struct{}, len(p.ops))
		q.getDsts = make(map[*GetResult]struct{}, len(p.ops))
		q.arithDsts = make(map[*uint64]struct{}, len(p.ops))
	}
	p.resultDsts, p.getDsts, p.arithDsts = q.resultDsts, q.getDsts, q.arithDsts
	for i := range p.ops {
		op := &p.ops[i]
		if op.result != nil {
			p.resultDsts[op.result] = struct{}{}
		}
		if op.getDst != nil {
			p.getDsts[op.getDst] = struct{}{}
		}
		if op.arithDst != nil {
			p.arithDsts[op.arithDst] = struct{}{}
		}
	}
}

func (p *Pipeline) appendOp(op pipeOp) {
	p.ops = append(p.ops, op)
	if len(p.ops) == 2 {
		clear(p.single[:])
	}
	if p.resultDsts == nil {
		return
	}
	if op.result != nil {
		p.resultDsts[op.result] = struct{}{}
	}
	if op.getDst != nil {
		p.getDsts[op.getDst] = struct{}{}
	}
	if op.arithDst != nil {
		p.arithDsts[op.arithDst] = struct{}{}
	}
}

func failPipelineResult(dst *PipelineResult, err error) {
	if dst != nil {
		dst.State = PipelineStateInvalid
		dst.Err = err
	}
}

func failNotExecuted(ops []pipeOp, err error) {
	for i := range ops {
		if ops[i].result != nil {
			ops[i].result.State = PipelineStateNotExecuted
			ops[i].result.Err = err
		}
	}
}

func failUnknown(ops []pipeOp, err error) {
	for i := range ops {
		if ops[i].result != nil {
			ops[i].result.State = PipelineStateUnknown
			ops[i].result.Err = err
		}
	}
}

func invalidatePipelineResults(dst []PipelineResult, err error) {
	for i := range dst {
		dst[i].State = PipelineStateInvalid
		dst[i].Err = err
	}
}
