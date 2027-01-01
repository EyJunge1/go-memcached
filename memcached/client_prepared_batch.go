package memcached

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

const (
	_stateIdle    = false
	_stateRunning = true
	_stateOpen    = false
	_stateClosed  = true
)

const (
	_useDefaultValues = false
	_replaceValues    = true
)

// PreparedBatch is a reusable prepared Pipeline execution plan. It owns the
// queued keys, default storage values, and wire metadata; result destinations
// remain borrowed. RunValues may supply per-run values without changing the
// captured defaults. A PreparedBatch must not be run concurrently. Each run
// requires exclusive access to its destinations and their writable capacity,
// as with Pipeline. Overlap with other calls is not checked. Get destinations
// are reset when their I/O wave starts, and arithmetic destinations are written
// only on a successful numeric reply.
type PreparedBatch struct {
	c *Client
	p *Pipeline

	groups         []preparedBatchGroup
	valueOps       []int
	defaultValues  [][]byte
	valueHeaders   []preparedValueHeader
	clusterVersion uint64
	healthVersion  uint64

	running atomic.Bool
	closed  atomic.Bool
}

type preparedValueHeader struct {
	original []byte
	scratch  []byte
}

type preparedBatchGroup struct {
	node       *addr
	ops        []pipeOp
	frames     *pipelineFrameScratch // single-wave fast path
	waveFrames []*pipelineFrameScratch
}

// Prepare transfers this Pipeline's queued operations into a PreparedBatch.
// After any Prepare attempt on a valid Pipeline, build a new Pipeline to
// enqueue more operations. A failed Prepare leaves its error on the Pipeline
// for subsequent Run or Prepare calls. Storage values are copied as defaults;
// destination pointers must remain valid until the batch is closed.
func (p *Pipeline) Prepare() (*PreparedBatch, error) {
	if p == nil || p.c == nil {
		return nil, fmt.Errorf("nil pipeline: %w", ErrInvalidArgument)
	}
	if p.prepareErr != nil {
		return nil, p.prepareErr
	}
	if p.prepared {
		return nil, fmt.Errorf("pipeline already prepared: %w", ErrInvalidArgument)
	}
	if p.c.closed.Load() {
		return nil, p.failPrepare(ErrClosed)
	}
	if len(p.errs) > 0 {
		return nil, p.failPrepare(nil)
	}
	p.prepared = true
	for i := range p.ops {
		if isPreparedValueOp(p.ops[i].req) {
			p.ops[i].req.body = bytes.Clone(p.ops[i].req.body)
		}
	}
	b := &PreparedBatch{c: p.c, p: p}
	b.valueOps = make([]int, 0, len(p.ops))
	b.defaultValues = make([][]byte, 0, len(p.ops))
	for i := range p.ops {
		if isPreparedValueOp(p.ops[i].req) {
			b.valueOps = append(b.valueOps, i)
			b.defaultValues = append(b.defaultValues, p.ops[i].req.body)
		}
	}
	if err := b.refreshRoutes(); err != nil {
		failNotExecuted(p.ops, err)
		b.release()
		p.prepareErr = err
		return nil, err
	}
	return b, nil
}

func (p *Pipeline) failPrepare(err error) error {
	if err == nil {
		err = errors.Join(p.errs...)
		failNotExecuted(p.ops, err)
	} else {
		err = p.abortRun(err)
	}
	p.release()
	p.prepared = true
	p.prepareErr = err
	return err
}

// Run executes the prepared plan. Cluster and failover changes trigger a
// route refresh; the normal case reuses validation, encoding, and grouping.
// A terminal wave error stops later waves on the same node.
func (b *PreparedBatch) Run(ctx context.Context) error {
	return b.run(ctx, nil, _useDefaultValues)
}

// RunValues executes the prepared plan while borrowing replacement values for
// its storage operations, in enqueue order. Values are only borrowed until
// RunValues returns and must not overlap writable destinations. Keys, flags,
// expiration, CAS, and destinations remain those captured by Prepare.
// On a usable batch, an already-done context takes precedence over invalid
// replacement values. Either rejection leaves data destinations unchanged and
// marks queued PipelineResults as PipelineStateNotExecuted.
func (b *PreparedBatch) RunValues(ctx context.Context, values [][]byte) error {
	return b.run(ctx, values, _replaceValues)
}

func (b *PreparedBatch) validateValues(values [][]byte) error {
	if len(values) != len(b.valueOps) {
		return fmt.Errorf("got %d values for %d storage operations: %w",
			len(values), len(b.valueOps), ErrInvalidArgument)
	}
	for i, opIndex := range b.valueOps {
		if err := b.c.checkKeyValue(b.p.ops[opIndex].key, values[i]); err != nil {
			return err
		}
	}
	return nil
}

func (b *PreparedBatch) begin() error {
	if b == nil || b.closed.Load() {
		return ErrClosed
	}
	if !b.running.CompareAndSwap(_stateIdle, _stateRunning) {
		return fmt.Errorf("prepared batch is already running: %w", ErrInvalidArgument)
	}
	if b.closed.Load() || b.c == nil || b.p == nil || b.c.closed.Load() {
		b.running.Store(false)
		return ErrClosed
	}
	// Sessions also enter here before deciding whether their cached routes are stale.
	b.c.expireRoutingQuarantines()
	return nil
}

func (b *PreparedBatch) run(ctx context.Context, values [][]byte, replaceValues bool) (err error) {
	if err = b.begin(); err != nil {
		return err
	}
	c := b.c
	if c.observer() != nil {
		start := time.Now()
		nOps := len(b.p.ops)
		defer func() {
			c.observeEvent(ctx, OpEvent{
				Op:       OpPipeline,
				Duration: time.Since(start),
				Err:      err,
				Keys:     nOps,
			})
		}()
	}
	defer b.running.Store(false)
	if err = b.preflightRun(ctx, values, replaceValues); err != nil {
		failNotExecuted(b.p.ops, err)
		return err
	}
	if len(b.groups) > 1 {
		if err = b.p.validateFanoutDestinations(); err != nil {
			failNotExecuted(b.p.ops, err)
			return err
		}
	}
	if replaceValues {
		defer b.restoreDefaultValues()
		if err = b.bindValues(values); err != nil {
			failNotExecuted(b.p.ops, err)
			return err
		}
	}
	if len(b.groups) == 0 {
		return nil
	}
	resetPreparedBatch(b.p.ops)
	if len(b.groups) == 1 {
		return b.runGroup(ctx, &b.groups[0])
	}

	errs := make([]error, len(b.groups))
	if err := c.runFanout(ctx, len(b.groups), func(runCtx context.Context, i int) {
		errs[i] = b.runGroup(runCtx, &b.groups[i])
	}); err != nil {
		failNotExecuted(b.p.ops, err)
		return err
	}
	return errors.Join(errs...)
}

func (b *PreparedBatch) preflightRun(
	ctx context.Context,
	values [][]byte,
	replaceValues bool,
) error {
	if err := b.p.stopErr(ctx); err != nil {
		return err
	}
	if replaceValues {
		if err := b.validateValues(values); err != nil {
			return err
		}
	}
	if b.clusterVersion != b.c.clusterVersion.Load() ||
		b.healthVersion != b.c.healthVersion.Load() {
		return b.refreshRoutesContext(ctx)
	}
	return nil
}

// Close releases retained wire buffers. It returns ErrInvalidArgument when a
// Run is currently active.
func (b *PreparedBatch) Close() error {
	if b == nil || b.closed.Load() {
		return nil
	}
	if !b.running.CompareAndSwap(_stateIdle, _stateRunning) {
		return fmt.Errorf("prepared batch is running: %w", ErrInvalidArgument)
	}
	defer b.running.Store(false)
	if !b.closed.CompareAndSwap(_stateOpen, _stateClosed) {
		return nil
	}
	b.release()
	return nil
}

func (b *PreparedBatch) release() {
	if b == nil || b.p == nil {
		return
	}
	b.releaseGroups()
	b.groups = nil
	b.p.release()
	b.p = nil
	b.c = nil
	b.valueOps = nil
	b.defaultValues = nil
	b.valueHeaders = nil
}

func (b *PreparedBatch) releaseGroups() {
	for i := range b.groups {
		releasePipelineFrames(b.groups[i].frames)
		for _, frames := range b.groups[i].waveFrames {
			releasePipelineFrames(frames)
		}
		b.groups[i] = preparedBatchGroup{}
	}
	b.groups = b.groups[:0]
}

func (group *preparedBatchGroup) cachedFrames() []*pipelineFrameScratch {
	if group.frames != nil {
		return []*pipelineFrameScratch{group.frames}
	}
	return group.waveFrames
}

func (b *PreparedBatch) runGroup(ctx context.Context, group *preparedBatchGroup) error {
	return b.p.runAddrWaves(ctx, group.node, group.ops, group.cachedFrames())
}
