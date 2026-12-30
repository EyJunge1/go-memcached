package memcached

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolHookQueueBurst(t *testing.T) {
	q := &poolHookQueue{wake: make(chan struct{}, 1)}
	const capacity = 64
	for cycle := range 2 {
		for i := range capacity + 1 {
			q.push(poolHookCall{event: PoolEvent{Duration: time.Duration(i)}})
		}
		awaitLifecycle(t, q.wake)
		for i := range capacity {
			call, ok := q.pop()
			if !ok || call.event.Duration != time.Duration(i) {
				t.Fatalf("burst %d: missing or out-of-order event %d", cycle, i)
			}
		}
		if _, ok := q.pop(); ok {
			t.Fatal("overflow event was not dropped")
		}
	}
}

func TestPoolHooksOnAcquireAndOnCreate(t *testing.T) {
	ln := mustListen(t, "tcp", _testListenAddr)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	var acquires, creates atomic.Int32
	created, acquired := make(chan struct{}), make(chan struct{})
	client, err := New(Config{
		Servers: []Server{{Address: ln.Addr().String()}},
		Pool: Pool{
			MaxOpen: 2,
			MaxIdle: 1,
			OnAcquire: func(ev PoolEvent) {
				first := acquires.Add(1) == 1
				if ev.Server.Address != ln.Addr().String() {
					t.Errorf("acquire server=%q", ev.Server.Address)
				}
				if first {
					close(acquired)
				}
			},
			OnCreate: func(ev PoolEvent) {
				first := creates.Add(1) == 1
				if ev.Err != nil {
					t.Errorf("create err=%v", ev.Err)
				}
				if first {
					close(created)
				}
			},
		},
		Transport: Transport{
			DialTimeout:  time.Second,
			ReadTimeout:  time.Second,
			WriteTimeout: time.Second,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cn, err := client.getConn(ctx, client.addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	_ = cn.release()

	// First checkout dials: OnCreate fires; OnAcquire only on MaxOpen waits.
	awaitLifecycle(t, created)
	if acquires.Load() != 0 {
		t.Fatalf("acquires=%d want 0 without MaxOpen wait", acquires.Load())
	}

	// Saturate MaxOpen and force a wait.
	c1, err := client.getConn(ctx, client.addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	c2, err := client.getConn(ctx, client.addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan struct{})
	p := requirePtr(t, c1.getConnPool())
	p.beforeWait = func(*connPool) { close(waiting) }
	done := make(chan struct{})
	go func() {
		defer close(done)
		c3, err := client.getConn(ctx, client.addrs[0])
		if err == nil {
			_ = c3.release()
		}
	}()
	awaitLifecycle(t, waiting)
	_ = c1.release()
	_ = c2.release()
	<-done
	awaitLifecycle(t, acquired)
}

func TestMaxWaveOpsValidation(t *testing.T) {
	_, err := New(Config{
		Servers: []Server{{Address: "127.0.0.1:11211"}},
		Cluster: Cluster{MaxWaveOps: -1},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestDefaultPickerIsRendezvousXXH3(t *testing.T) {
	c, err := New(Config{
		Servers: []Server{
			{Address: "10.0.0.1:11211"},
			{Address: "10.0.0.2:11211"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, ok := c.picker.(*rendezvousPicker); !ok {
		t.Fatalf("picker=%T", c.picker)
	}
}
