package memcached

import (
	"context"
	"errors"
	"net"
	goruntime "runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func BenchmarkRunFanout256(b *testing.B) {
	for _, workers := range []int{0, goruntime.GOMAXPROCS(0)} {
		b.Run(fanoutBenchmarkName(workers), func(b *testing.B) {
			var calls atomic.Uint64
			b.ReportAllocs()
			for b.Loop() {
				runFanout(256, workers, func(int) { calls.Add(1) })
			}
			if calls.Load() != uint64(b.N)*256 { // #nosec G115 -- b.N is non-negative
				b.Fatal("fanout dropped work")
			}
		})
	}
}

func TestFanoutPoolConcurrentCallsAndClose(t *testing.T) {
	pool := requirePtr(t, newFanoutPool(4))
	var calls atomic.Uint64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			noError(
				t,
				pool.run(context.Background(), 256, func(context.Context, int) { calls.Add(1) }),
			)
		})
	}
	wg.Wait()
	equal(t, uint64(16*256), calls.Load())
	pool.closeFanout()
	isErrorIs(t, pool.run(context.Background(), 1, func(context.Context, int) {}), ErrClosed)
}

func TestFanoutPoolCloseCancelsActiveWork(t *testing.T) {
	pool := newFanoutPool(1)
	started := make(chan struct{})
	result := make(chan error, 1)
	cause := make(chan error, 1)
	go func() {
		result <- pool.run(context.Background(), 1, func(ctx context.Context, _ int) {
			close(started)
			<-ctx.Done()
			cause <- context.Cause(ctx)
		})
	}()
	<-started
	pool.closeFanout()
	noError(t, <-result)
	isTrue(t, errors.Is(<-cause, ErrClosed))
}

func TestFanoutPoolCloseWithFullQueue(t *testing.T) {
	pool := newFanoutPool(1)
	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = pool.run(context.Background(), 1, func(ctx context.Context, _ int) {
			close(started)
			<-ctx.Done()
		})
	})
	<-started

	const queued = 8
	var pending sync.WaitGroup
	pending.Add(queued)
	for range queued {
		go func() {
			defer pending.Done()
			_ = pool.run(context.Background(), 1, func(context.Context, int) {})
		}()
	}
	time.Sleep(20 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		pool.closeFanout()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked on saturated fanout queue")
	}
	wg.Wait()
	pending.Wait()
}

func TestFanoutCON17Reentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Client{fanout: newFanoutPool(1)}
		defer c.fanout.closeFanout()
		done := make(chan error, 1)
		var calls atomic.Int32
		go func() {
			var nestedErr error
			err := c.runFanout(t.Context(), 1, func(ctx context.Context, _ int) {
				child, cancel := context.WithCancel(ctx)
				defer cancel()
				nestedErr = c.runFanout(child, 2, func(context.Context, int) { calls.Add(1) })
			})
			done <- errors.Join(err, nestedErr)
		}()
		synctest.Wait()
		select {
		case err := <-done:
			noError(t, err)
			equal(t, int32(2), calls.Load())
		default:
			t.Fatal("nested wave is waiting for its own worker")
		}
	})
}

func TestFanoutREL33RejectsQueuedWaveOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Client{fanout: newFanoutPool(1)}
		started, release := make(chan struct{}), make(chan struct{})
		go func() {
			_ = c.runFanout(t.Context(), 1, func(context.Context, int) {
				close(started)
				<-release
			})
		}()
		<-started
		var calls atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- c.runFanout(t.Context(), 2, func(context.Context, int) { calls.Add(1) })
		}()
		defer c.fanout.joinFanout()
		defer close(release)
		synctest.Wait()
		c.fanout.stopFanout()
		isErrorIs(t, <-done, ErrClosed)
		equal(t, int32(0), calls.Load())
	})
}

func TestFanoutREL33PublicCallsReturnAdmissionError(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211,127.0.0.1:11212", func(cfg *Config) {
		cfg.Cluster.FanoutWorkers = 1
		cfg.Cluster.Selector = sessionPoolSelectorFunc(
			func(servers []Server, key []byte) (Server, error) {
				return servers[key[0]-'a'], nil
			},
		)
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("unexpected dial")
		}
	})
	c.fanout.stopFanout()
	// Close will join the stopped pool. Keeping the client open here ensures
	// the error comes from fanout admission, not the public entry-point check.
	ctx := t.Context()
	keys := [][]byte{[]byte("a"), []byte("b")}
	isErrorIs(t, c.GetMulti(ctx, keys, make([]GetResult, 2), GetOpts{}), ErrClosed)

	var textResults [2]PipelineResult
	pipeline := func() *Pipeline {
		p := c.Pipeline()
		for i, key := range keys {
			p.Get(key, &GetResult{}, GetOpts{}, &textResults[i])
		}
		return p
	}
	checkText := func() {
		for _, result := range textResults {
			equal(t, PipelineStateNotExecuted, result.State)
			isErrorIs(t, result.Err, ErrClosed)
		}
	}
	isErrorIs(t, pipeline().Run(ctx), ErrClosed)
	checkText()
	prepared, err := pipeline().Prepare()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, prepared.Close()) })
	isErrorIs(t, prepared.Run(ctx), ErrClosed)
	checkText()

	ops := []MetaOp{{Key: keys[0], Get: &MetaGetOpts{}}, {Key: keys[1], Get: &MetaGetOpts{}}}
	metaResults := make([]MetaResult, 2)
	checkMeta := func() {
		for _, result := range metaResults {
			equal(t, MetaStatusNotExecuted, result.Status)
			isErrorIs(t, result.Err(), ErrClosed)
		}
	}
	isErrorIs(t, c.Meta().Batch(ctx, ops, metaResults), ErrClosed)
	checkMeta()
	preparedMeta, err := c.Meta().Prepare(ops, metaResults)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, preparedMeta.Close()) })
	isErrorIs(t, preparedMeta.Run(ctx), ErrClosed)
	checkMeta()
	equal(t, int32(0), dials.Load())
}

func TestFanoutCON17CanceledQueuedWaveDoesNotWaitForWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newFanoutPool(1)
		defer p.closeFanout()
		started, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		go func() {
			_ = p.run(t.Context(), 1, func(context.Context, int) {
				close(started)
				<-release
			})
		}()
		<-started
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		var calls atomic.Int32
		go func() {
			done <- p.run(ctx, 2, func(context.Context, int) { calls.Add(1) })
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			isErrorIs(t, err, context.Canceled)
			equal(t, int32(0), calls.Load())
		default:
			t.Fatal("canceled wave still waiting for a worker")
		}
	})
}

func TestFanoutCON17CloseCancelsAndJoinsForkedReentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newFanoutPool(1)
		started, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		finish := func() { once.Do(func() { close(release) }) }
		defer finish()
		cause, nested := make(chan error, 1), make(chan error, 1)
		noError(t, p.run(t.Context(), 1, func(ctx context.Context, _ int) {
			go func() {
				nested <- p.run(context.WithoutCancel(ctx), 1, func(ctx context.Context, _ int) {
					close(started)
					<-ctx.Done()
					cause <- context.Cause(ctx)
					<-release
				})
			}()
			<-started
		}))
		closed := make(chan struct{})
		go func() {
			p.closeFanout()
			close(closed)
		}()
		isErrorIs(t, <-cause, ErrClosed)
		synctest.Wait()
		select {
		case <-closed:
			t.Fatal("Close returned before admitted reentry finished")
		default:
		}
		finish()
		noError(t, <-nested)
		<-closed
	})
}

func BenchmarkFanoutPool256(b *testing.B) {
	pool := requirePtr(b, newFanoutPool(goruntime.GOMAXPROCS(0)))
	b.Cleanup(pool.closeFanout)
	var calls atomic.Uint64
	run := func(context.Context, int) { calls.Add(1) }
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := pool.run(context.Background(), 256, run); err != nil {
			b.Fatal(err)
		}
	}
	if calls.Load() != uint64(b.N)*256 { // #nosec G115 -- b.N is non-negative
		b.Fatal("fanout dropped work")
	}
}

func BenchmarkPipelineAddrIndex256(b *testing.B) {
	addrs := make([]*addr, 256)
	for i := range addrs {
		addrs[i] = newAddr("tcp", stringInt(i))
		addrs[i].slot = i
	}
	want := addrs[len(addrs)-1]
	b.Run("slot", func(b *testing.B) {
		for b.Loop() {
			idx, err := pipelineAddrIndex(addrs, want)
			if err != nil || idx != len(addrs)-1 {
				b.Fatal("wrong slot")
			}
		}
	})
	want.slot = 0
	b.Run("linear-fallback", func(b *testing.B) {
		for b.Loop() {
			idx, err := pipelineAddrIndex(addrs, want)
			if err != nil || idx != len(addrs)-1 {
				b.Fatal("wrong fallback slot")
			}
		}
	})
}

func fanoutBenchmarkName(workers int) string {
	if workers == 0 {
		return "per-node"
	}
	return "workers-" + stringInt(workers)
}

func stringInt(n int) string {
	var buf [20]byte
	i := len(buf)
	for {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
		if n == 0 {
			return string(buf[i:])
		}
	}
}
