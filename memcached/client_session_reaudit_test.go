package memcached

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSessionReauditStopsWavesAfterRosterChange(t *testing.T) {
	original := []byte("old")
	values := [][]byte{[]byte("one"), []byte("two"), []byte("three")}
	key := []byte("key")
	for _, mode := range []string{"plain", "prepared", "prepared values"} {
		t.Run(mode, func(t *testing.T) {
			started, reply := make(chan struct{}), make(chan struct{})
			allowReply := sync.OnceFunc(func() { close(reply) })
			defer allowReply()
			var commands atomic.Int32
			address, _ := startCmdServer(t, func([]string) string {
				if commands.Add(1) == 1 {
					close(started)
					<-reply
				}
				return "STORED\r\n"
			})
			c := testClient(t, address, func(cfg *Config) {
				cfg.AllowSetServers = true
				cfg.Cluster.MaxWaveOps = 1
				cfg.Cluster.Selector = firstSelector{}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			s, err := c.Session(ctx, key)
			noError(t, err)
			t.Cleanup(func() { _ = s.Close() })
			var results [3]PipelineResult
			p := c.Pipeline()
			for i := range results {
				p.Store(Item{Key: key, Value: original}, &results[i])
			}
			run := func() error { return s.Run(ctx, p) }
			if mode != "plain" {
				b, err := p.Prepare()
				noError(t, err)
				t.Cleanup(func() { _ = b.Close() })
				run = func() error { return s.RunPrepared(ctx, b) }
				if mode == "prepared values" {
					run = func() error { return s.RunPreparedValues(ctx, b, values) }
				}
			}
			done := make(chan error, 1)
			go func() { done <- run() }()
			awaitLifecycle(t, started)
			// Remap the key while keeping the held connection's node in the roster.
			noError(t, c.SetServers([]Server{{Address: "127.0.0.1:1"}, s.Server()}))
			isFalse(t, s.node.isRetired())
			allowReply()
			isErrorIs(t, awaitLifecycle(t, done), ErrInvalidAddress)
			equal(t, PipelineResult{State: PipelineStateDone}, results[0])
			for _, result := range results[1:] {
				equal(t, PipelineStateNotExecuted, result.State)
				isErrorIs(t, result.Err, ErrInvalidAddress)
			}
			equal(t, int32(1), commands.Load())
		})
	}
}

type sessionWaveBoundaryConn struct {
	wireConn
	afterWave func()
}

func (cn *sessionWaveBoundaryConn) setDeadline(deadline time.Time) error {
	if deadline.IsZero() {
		cn.afterWave()
	}
	return cn.wireConn.setDeadline(deadline)
}

func TestSessionReauditStopsWavesAfterPinEjection(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr()+",127.0.0.1:1", func(cfg *Config) {
		cfg.Cluster.MaxWaveOps = 1
		cfg.Cluster.Selector = firstSelector{}
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
	})
	ctx, key := t.Context(), []byte("key")
	s, err := c.Session(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	// Eject after the successful wave has recorded its outcome and cleared
	// deadlines, so that success cannot undo the ejection.
	wirePool := requirePtr(t, s.cn.getConnPool())
	s.cn = &sessionWaveBoundaryConn{s.cn, sync.OnceFunc(func() { c.noteFailure(s.node) })}
	var results [3]PipelineResult
	p := c.Pipeline()
	value := []byte("value")
	for i := range results {
		p.Store(Item{Key: key, Value: value}, &results[i])
	}
	isErrorIs(t, s.Run(ctx, p), ErrInvalidAddress)
	equal(t, PipelineResult{State: PipelineStateDone}, results[0])
	for _, result := range results[1:] {
		equal(t, PipelineStateNotExecuted, result.State)
		isErrorIs(t, result.Err, ErrInvalidAddress)
	}
	isTrue(t, s.closed.Load())
	equal(t, 1, wirePool.stats().IdleConns)
}

func TestSessionReauditRejectsRosterChangeDuringCheckout(t *testing.T) {
	key := []byte("key")
	for _, tc := range []struct {
		name string
		size int
	}{{"session", 1}, {"partially opened pool", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			srv := startFakeMemcached(t)
			c := testClient(t, srv.Addr(), func(cfg *Config) {
				cfg.AllowSetServers = true
				cfg.Cluster.Selector = firstSelector{}
				cfg.Pool.MaxOpen = tc.size
				cfg.Pool.MaxIdle = tc.size
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			held, err := c.Session(ctx, key)
			noError(t, err)
			defer func() { _ = held.Close() }()
			wirePool := requirePtr(t, held.cn.getConnPool())
			waiting := make(chan struct{})
			signalWait := sync.OnceFunc(func() { close(waiting) })
			wirePool.mu.Lock()
			wirePool.beforeWait = func(*connPool) { signalWait() }
			wirePool.mu.Unlock()

			type result struct {
				session *Session
				pool    *SessionPool
				err     error
			}
			done := make(chan result, 1)
			go func() {
				var r result
				if tc.size == 1 {
					r.session, r.err = c.Session(ctx, key)
				} else {
					r.pool, r.err = c.SessionPool(ctx, key, tc.size)
				}
				done <- r
			}()
			awaitLifecycle(t, waiting)
			noError(t, c.SetServers([]Server{{Address: "127.0.0.1:1"}, held.Server()}))
			isFalse(t, held.node.isRetired())
			noError(t, held.Close())
			r := awaitLifecycle(t, done)
			defer func() { _ = r.session.Close(); _ = r.pool.Close() }()
			isErrorIs(t, r.err, ErrInvalidAddress)
			isNil(t, r.session)
			isNil(t, r.pool)
			// Both the just-acquired checkout and any earlier pool leases were released.
			equal(t, tc.size, wirePool.stats().IdleConns)
		})
	}
}

func TestSessionReauditUDPCancellationPrecedesUnsupported(t *testing.T) {
	c := testClient(t, "udp://127.0.0.1:11211")
	n := c.On(mustServers(t, c, 1)[0])
	key := []byte("key")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{{ctx, context.Canceled}, {t.Context(), ErrNotSupported}} {
		_, err := c.Session(tc.ctx, key)
		isErrorIs(t, err, tc.want)
		_, err = c.SessionPool(tc.ctx, key, 1)
		isErrorIs(t, err, tc.want)
		_, err = n.Session(tc.ctx)
		isErrorIs(t, err, tc.want)
		_, err = n.SessionPool(tc.ctx, 1)
		isErrorIs(t, err, tc.want)
	}
}
