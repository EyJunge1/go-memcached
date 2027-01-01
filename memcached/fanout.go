package memcached

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
)

type fanoutPool struct {
	rootCtx context.Context

	jobs     chan *fanoutCall // unbuffered (Uber: channel size 0 or 1)
	closing  chan struct{}    // unbuffered stop signal
	stopRoot context.CancelCauseFunc
	enqueue  sync.WaitGroup

	workers     sync.WaitGroup
	workerCount int
	// mu guards closed and coordinates enqueue with close (named, not embedded).
	mu     sync.Mutex
	closed bool
}

type fanoutCall struct {
	ctx  context.Context
	run  func(context.Context, int)
	n    int64
	next atomic.Int64
	done sync.WaitGroup
}

var _fanoutCallPool sync.Pool

func newFanoutPool(workers int) *fanoutPool {
	if workers <= 0 {
		return nil
	}
	rootCtx, stopRoot := context.WithCancelCause(context.Background())
	// Unbuffered jobs channel: senders select on closing for cancel, so Close
	// cannot block behind a saturated buffer (Uber: channel size 0 or 1).
	p := &fanoutPool{
		jobs:        make(chan *fanoutCall),
		workerCount: workers,
		closing:     make(chan struct{}),
		rootCtx:     rootCtx,
		stopRoot:    stopRoot,
	}
	for range workers {
		p.workers.Go(func() {
			for call := range p.jobs {
				for {
					raw := call.next.Add(1) - 1
					if raw < 0 || raw >= call.n {
						break
					}
					idx, ok := int64ToInt(raw)
					if !ok {
						break
					}
					call.run(call.ctx, idx)
				}
				call.done.Done()
			}
		})
	}
	return p
}

// beginEnqueue reserves an enqueue slot under mu.
func (p *fanoutPool) beginEnqueue() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.enqueue.Add(1)
	return true
}

// run returns an admission error only if no callback was dispatched. Once
// one worker takes the call it can drain all indices, even if enqueue stops.
func (p *fanoutPool) run(ctx context.Context, n int, run func(context.Context, int)) error {
	if n <= 0 {
		return nil
	}
	if !p.beginEnqueue() {
		return ErrClosed
	}

	reentrant := ctx.Value(p) == p
	ctx, cancel := fanoutContext(ctx, p.rootCtx)
	defer cancel()
	if err := p.admissionErr(ctx); err != nil {
		p.enqueue.Done()
		return err
	}
	if reentrant {
		// Waiting for another worker can deadlock. Keep the reservation until
		// inline work completes so joinFanout includes even forked reentry.
		defer p.enqueue.Done()
		for i := range n {
			run(ctx, i)
		}
		return nil
	}

	call, ok := _fanoutCallPool.Get().(*fanoutCall)
	if !ok {
		call = &fanoutCall{}
	}
	call.ctx = context.WithValue(ctx, p, p)
	call.run = run
	call.n = int64(n)
	call.next.Store(0)
	participants := min(n, p.workerCount)
	call.done.Add(participants)
	sent := 0
send:
	for sent < participants {
		select {
		case p.jobs <- call:
			sent++
		case <-p.closing:
			break send
		case <-ctx.Done():
			break send
		}
	}
	for i := sent; i < participants; i++ {
		call.done.Done()
	}
	p.enqueue.Done()
	call.done.Wait()
	releaseFanoutCall(call)
	if sent == 0 {
		return p.admissionErr(ctx)
	}
	return nil
}

func fanoutContext(ctx, root context.Context) (context.Context, context.CancelFunc) {
	// Empty callers need only the pool lifetime, without a second cancellation hook.
	if ctx == context.Background() || ctx == context.TODO() {
		return context.WithCancel(root)
	}
	return withLifetime(ctx, root)
}

func (p *fanoutPool) admissionErr(ctx context.Context) error {
	select {
	case <-p.closing:
		return ErrClosed
	default:
		return ctx.Err()
	}
}

func (p *fanoutPool) closeFanout() {
	if p.stopFanout() {
		p.joinFanout()
	}
}

func (p *fanoutPool) stopFanout() bool {
	if p == nil || !p.markClosed() {
		return false
	}
	p.stopRoot(ErrClosed)
	return true
}

// joinFanout runs once after stopFanout, outside any admitted callback.
// Each run still waits for its own callbacks before releasing caller buffers.
func (p *fanoutPool) joinFanout() {
	if p == nil {
		return
	}
	p.enqueue.Wait()
	close(p.jobs)
	p.workers.Wait()
}

// markClosed flips closed under mu; false if already closed.
func (p *fanoutPool) markClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.closed = true
	close(p.closing)
	return true
}

// runFanout callbacks must pass their supplied context to nested client calls.
func (c *Client) runFanout(ctx context.Context, n int, run func(context.Context, int)) error {
	if n <= 0 {
		return nil
	}
	if c != nil && c.closed.Load() {
		return ErrClosed
	}
	if c != nil && c.fanout != nil {
		return c.fanout.run(ctx, n, run)
	}
	ctx, cancel := c.clientContext(ctx)
	defer cancel()
	runFanout(n, 0, func(i int) { run(ctx, i) })
	return nil
}

// int64ToInt converts v when it fits in int (used after an explicit range check).
func int64ToInt(v int64) (int, bool) {
	if v < 0 || v > math.MaxInt {
		return 0, false
	}
	return int(v), true
}

func releaseFanoutCall(call *fanoutCall) {
	call.ctx = nil
	call.run = nil
	call.n = 0
	_fanoutCallPool.Put(call)
}

// runFanout runs every index once. workers <= 0 preserves the minimum-latency
// goroutine-per-node path; a positive limit avoids O(nodes) live goroutines.
func runFanout(n, workers int, run func(int)) {
	if n <= 0 {
		return
	}
	if n == 1 {
		run(0)
		return
	}
	var wg sync.WaitGroup
	if workers <= 0 || workers >= n {
		for i := range n {
			wg.Go(func() { run(i) })
		}
		wg.Wait()
		return
	}

	var next atomic.Int64
	for range workers {
		wg.Go(func() {
			for {
				raw := next.Add(1) - 1
				if raw < 0 || raw >= int64(n) {
					return
				}
				i, ok := int64ToInt(raw)
				if !ok {
					return
				}
				run(i)
			}
		})
	}
	wg.Wait()
}
