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
// Enqueue ops, then call the returned waiters (or Commit). The first waiter or
// Commit publishes the whole batch once. Calling a waiter before more enqueues
// finish kills cross-op batching for later ops — prefer Commit after enqueueing
// all. Explicit Meta().Batch / Prepare remain the primary APIs.
// Enqueue, Commit, and waiters are safe across goroutines; the first waiter or
// Commit publishes the batch once.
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

// Get enqueues a quiet meta get and returns a waiter for its result.
func (d *MetaDeferred) Get(key []byte, f MetaGet) func() (MetaResult, error) {
	f.Quiet = true
	f.CompareCAS = cloneMetaOption(f.CompareCAS)
	f.NewCAS = cloneMetaOption(f.NewCAS)
	f.Vivify = cloneMetaOption(f.Vivify)
	f.TTL = cloneMetaOption(f.TTL)
	f.Opaque = slices.Clone(f.Opaque)
	f.Extra = slices.Clone(f.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Get: &f})
}

// Set enqueues a meta set and returns a waiter for its result.
func (d *MetaDeferred) Set(key, value []byte, f MetaSet) func() (MetaResult, error) {
	f.CompareCAS = cloneMetaOption(f.CompareCAS)
	f.NewCAS = cloneMetaOption(f.NewCAS)
	f.Vivify = cloneMetaOption(f.Vivify)
	f.TTL = cloneMetaOption(f.TTL)
	f.Opaque = slices.Clone(f.Opaque)
	f.Extra = slices.Clone(f.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Body: slices.Clone(value), Set: &f})
}

// Store maps item onto a meta set (parity with MetaClient.Store) and returns a waiter.
// Unlike Get/Set/Delete/Arithmetic (which return only a waiter), Store returns an eager
// error when itemToMetaSet rejects Mode.
// Key and Value are copied via Set (Opaque/Extra only if present on the mapped MetaSet;
// Item.Extra is not mapped today).
func (d *MetaDeferred) Store(item Item) (func() (MetaResult, error), error) {
	if d == nil {
		return func() (MetaResult, error) {
			return MetaResult{}, ErrClosed
		}, nil
	}
	f, err := itemToMetaSet(item)
	if err != nil {
		return nil, err
	}
	return d.Set(item.Key, item.Value, f), nil
}

// Delete enqueues a meta delete and returns a waiter for its result.
func (d *MetaDeferred) Delete(key []byte, f MetaDelete) func() (MetaResult, error) {
	f.CompareCAS = cloneMetaOption(f.CompareCAS)
	f.NewCAS = cloneMetaOption(f.NewCAS)
	f.TTL = cloneMetaOption(f.TTL)
	f.Opaque = slices.Clone(f.Opaque)
	f.Extra = slices.Clone(f.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Delete: &f})
}

// Arithmetic enqueues a meta arithmetic and returns a waiter for its result.
func (d *MetaDeferred) Arithmetic(
	key []byte,
	delta uint64,
	f MetaArithmetic,
) func() (MetaResult, error) {
	f.CompareCAS = cloneMetaOption(f.CompareCAS)
	f.NewCAS = cloneMetaOption(f.NewCAS)
	f.Vivify = cloneMetaOption(f.Vivify)
	f.Initial = cloneMetaOption(f.Initial)
	f.TTL = cloneMetaOption(f.TTL)
	f.Opaque = slices.Clone(f.Opaque)
	f.Extra = slices.Clone(f.Extra)
	return d.enqueue(MetaOp{Key: slices.Clone(key), Delta: delta, Arithmetic: &f})
}

// Noop enqueues a meta noop and returns a waiter for its result.
// f.Extra is copied; the caller's buffers may be reused afterward.
func (d *MetaDeferred) Noop(f MetaNoop) func() (MetaResult, error) {
	f.Extra = slices.Clone(f.Extra)
	return d.enqueue(MetaOp{Noop: &f})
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
	if d == nil || d.pipe == nil {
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

	err = d.pipe.Batch(ctx, ops, dst)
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
