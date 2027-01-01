package memcached

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

// metaPipeliner runs a meta batch (MetaClient or NodeMetaClient).
type metaPipeliner interface {
	Batch(ctx context.Context, ops []MetaOp, dst []MetaResult) error
}

var (
	_ metaPipeliner = (*MetaClient)(nil)
	_ metaPipeliner = (*NodeMetaClient)(nil)
)

// MetaDeferred is an opt-in enqueue-then-wait helper on top of Meta().Batch.
// Enqueue, Commit, and waiters are safe across goroutines. The first Commit
// or waiter for an enqueued operation commits the whole batch once. Enqueue
// all operations first: later enqueues are rejected, even if Commit failed.
//
// Key, Body, Opaque, and Extra slices and values referenced by option pointers
// are copied at enqueue. Callers may reuse or mutate those inputs afterward.
// A waiter's result buffers are shared across calls to that waiter; copy them
// before mutating if the result may be used again.
type MetaDeferred struct {
	pipe metaPipeliner
	ctx  context.Context

	err  error
	cond *sync.Cond
	ops  []MetaOp
	dst  []MetaResult

	mu        sync.Mutex
	committed bool
	finished  bool
}

func newMetaDeferred(ctx context.Context, pipe metaPipeliner) *MetaDeferred {
	d := &MetaDeferred{pipe: pipe, ctx: ctx}
	d.cond = sync.NewCond(&d.mu)
	return d
}

// Deferred starts a deferred meta batch bound to ctx.
// A nil, unbound, or closed Client yields a handle whose Commit returns ErrClosed
// (same early closed check as MetaClient.Prepare).
func (m *MetaClient) Deferred(ctx context.Context) *MetaDeferred {
	c, err := m.boundClient()
	if err != nil || c.closed.Load() {
		return newMetaDeferred(ctx, nil)
	}
	return newMetaDeferred(ctx, m)
}

// Get enqueues a meta get with the same quiet handling as Batch.
func (d *MetaDeferred) Get(key []byte, opts MetaGetOpts) func() (MetaResult, error) {
	opts.Quiet = true
	opts.CompareCAS = cloneMetaOption(opts.CompareCAS)
	opts.NewCAS = cloneMetaOption(opts.NewCAS)
	opts.Vivify = cloneMetaOption(opts.Vivify)
	opts.TTL = cloneMetaOption(opts.TTL)
	opts.Opaque = slices.Clone(opts.Opaque)
	opts.Extra = slices.Clone(opts.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Get: &opts})
}

// Set enqueues a meta set and returns a waiter for its result.
func (d *MetaDeferred) Set(key, value []byte, opts MetaSetOpts) func() (MetaResult, error) {
	opts.CompareCAS = cloneMetaOption(opts.CompareCAS)
	opts.NewCAS = cloneMetaOption(opts.NewCAS)
	opts.Vivify = cloneMetaOption(opts.Vivify)
	opts.TTL = cloneMetaOption(opts.TTL)
	opts.Opaque = slices.Clone(opts.Opaque)
	opts.Extra = slices.Clone(opts.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Body: slices.Clone(value), Set: &opts})
}

// Store maps item as in MetaClient.Store, copying Key and Value at enqueue.
// Item.Extra is text-only. An invalid Mode returns a waiter reporting the
// mapping error without enqueueing an operation or committing the batch.
func (d *MetaDeferred) Store(item Item) func() (MetaResult, error) {
	if d == nil {
		return func() (MetaResult, error) { return MetaResult{}, ErrClosed }
	}
	f, err := itemToMetaSet(item)
	if err != nil {
		return func() (MetaResult, error) { return MetaResult{}, err }
	}
	return d.Set(item.Key, item.Value, f)
}

// Delete enqueues a meta delete and returns a waiter for its result.
func (d *MetaDeferred) Delete(key []byte, opts MetaDeleteOpts) func() (MetaResult, error) {
	opts.CompareCAS = cloneMetaOption(opts.CompareCAS)
	opts.NewCAS = cloneMetaOption(opts.NewCAS)
	opts.TTL = cloneMetaOption(opts.TTL)
	opts.Opaque = slices.Clone(opts.Opaque)
	opts.Extra = slices.Clone(opts.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Delete: &opts})
}

// Arithmetic enqueues a meta arithmetic and returns a waiter for its result.
func (d *MetaDeferred) Arithmetic(
	key []byte,
	delta uint64,
	opts MetaArithmeticOpts,
) func() (MetaResult, error) {
	opts.CompareCAS = cloneMetaOption(opts.CompareCAS)
	opts.NewCAS = cloneMetaOption(opts.NewCAS)
	opts.Vivify = cloneMetaOption(opts.Vivify)
	opts.Initial = cloneMetaOption(opts.Initial)
	opts.TTL = cloneMetaOption(opts.TTL)
	opts.Opaque = slices.Clone(opts.Opaque)
	opts.Extra = slices.Clone(opts.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Delta: delta, Arithmetic: &opts})
}

// Noop enqueues a meta noop and returns a waiter for its result.
// opts.Extra is copied; the caller's buffers may be reused afterward.
func (d *MetaDeferred) Noop(opts MetaNoopOpts) func() (MetaResult, error) {
	opts.Extra = slices.Clone(opts.Extra)
	return d.enqueue(MetaOp{Noop: &opts})
}

func cloneMetaOption[P ~*T, T any](p P) P {
	if p == nil {
		return nil
	}
	return new(*p)
}

func (d *MetaDeferred) enqueue(op MetaOp) func() (MetaResult, error) {
	if d == nil {
		return func() (MetaResult, error) {
			return MetaResult{}, ErrClosed
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.committed {
		return func() (MetaResult, error) {
			return MetaResult{}, fmt.Errorf(
				"deferred meta already committed: %w",
				ErrInvalidArgument,
			)
		}
	}
	idx := len(d.ops)
	d.ops = append(d.ops, op)
	d.dst = append(d.dst, MetaResult{})
	return func() (MetaResult, error) {
		if err := d.Commit(); err != nil {
			return MetaResult{}, err
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		if idx >= len(d.dst) {
			return MetaResult{}, fmt.Errorf("deferred meta index: %w", ErrInvalidArgument)
		}
		// Protocol miss/conflict live on res (Status / Err()); waiter error is
		// only Commit/transport — same model as MetaClient.Get.
		return d.dst[idx], nil
	}
}

// Commit runs the queued Batch once using the context from Deferred(ctx).
// An empty Commit still checks the bound client and context. Safe to call
// repeatedly; subsequent calls return the original result. On Commit error,
// waiters return that error without per-slot MetaResult values (unlike
// Meta().Batch partial success,
// where other nodes' slots may remain valid).
func (d *MetaDeferred) Commit() error {
	if d == nil {
		return ErrClosed
	}
	d.mu.Lock()
	if d.cond == nil {
		d.cond = sync.NewCond(&d.mu)
	}
	for d.committed && !d.finished {
		d.cond.Wait()
	}
	if d.finished {
		err := d.err
		d.mu.Unlock()
		return err
	}
	d.committed = true
	ops := d.ops
	dst := d.dst
	ctx := d.ctx
	d.mu.Unlock()

	// Unblock other waiters even if Batch panics, without intercepting the panic.
	var err error
	completed := false
	defer func() {
		if !completed {
			d.publish(fmt.Errorf("deferred meta batch interrupted"))
			return
		}
		d.publish(err)
	}()

	if d.pipe == nil {
		err = ErrClosed
	} else {
		err = d.pipe.Batch(ctx, ops, dst)
	}
	completed = true
	return err
}

func (d *MetaDeferred) publish(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err = err
	d.finished = true
	d.cond.Broadcast()
}
