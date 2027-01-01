package memcached

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func awaitStream[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shared stream")
		var zero T
		return zero
	}
}

type muxBodyGate struct {
	net.Conn
	reads           int
	bodyStarted     chan struct{}
	bodyInterrupted chan struct{}
	finishRead      chan struct{}
}

func (c *muxBodyGate) Read(p []byte) (int, error) {
	c.reads++
	if c.reads != 2 {
		return c.Conn.Read(p)
	}
	close(c.bodyStarted)
	n, err := c.Conn.Read(p)
	close(c.bodyInterrupted)
	<-c.finishRead
	return n, err
}

func TestMuxCancelWhileBodyClaimed(t *testing.T) {
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	gate := &muxBodyGate{
		Conn:            left,
		bodyStarted:     make(chan struct{}),
		bodyInterrupted: make(chan struct{}),
		finishRead:      make(chan struct{}),
	}
	var release sync.Once
	finishRead := func() { release.Do(func() { close(gate.finishRead) }) }
	t.Cleanup(finishRead)
	cn := &conn{raw: gate, rr: bufio.NewReader(gate), wr: bufio.NewWriter(gate), network: "tcp"}
	s := &sharedStream{c: &Client{rt: &runtime{}}, cn: cn, stop: make(chan struct{})}
	s.initMux()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	const bodyCapacity = 8
	item := &MetaItem{Value: make([]byte, 0, bodyCapacity)}
	j := &streamJob{
		ctx: ctx, req: &request{cmd: _MgBytes, raw: []byte("mg k v O1\r\n")},
		resp: &response{metaItem: item}, done: make(chan error, 1),
	}
	peerResult := make(chan error, 1)
	go func() {
		_, err := bufio.NewReader(right).ReadString('\n')
		if err == nil {
			_, err = io.WriteString(right, "VA 4 O1\r\n")
		}
		peerResult <- err
	}()
	readerDone := make(chan struct{})
	s.wg.Add(1)
	go func() { s.readerLoop(); close(readerDone) }()
	defer func() {
		close(s.stop)
		_ = left.Close()
		finishRead()
		awaitStream(t, readerDone)
	}()
	writerDone := make(chan struct{})
	go func() { s.writeMetaWindow(j); close(writerDone) }()
	awaitStream(t, writerDone)
	noError(t, awaitStream(t, peerResult))
	awaitStream(t, gate.bodyStarted)
	cancel()
	awaitStream(t, gate.bodyInterrupted) // The socket closed, but the body reader still owns dst.
	select {
	case err := <-j.done:
		t.Fatalf("completed while reader still owned the destination: %v", err)
	default:
	}
	finishRead()
	isErrorIs(t, awaitStream(t, j.done), context.Canceled)
	*item = MetaItem{Value: []byte("reused")}
	noError(t, s.waitMetaIdle(context.Background()))
	select {
	case err := <-j.done:
		t.Fatalf("duplicate completion: %v", err)
	default:
	}
}

type destinationReadConn struct {
	net.Conn
	dst    *byte
	direct bool
}

func (c *destinationReadConn) Read(p []byte) (int, error) {
	if len(p) > 0 && &p[0] == c.dst {
		c.direct = true
	}
	return c.Conn.Read(p)
}

func TestStreamLeaseReadsDirectlyIntoDestination(t *testing.T) {
	for _, mux := range []bool{false, true} {
		t.Run(fmt.Sprintf("mux=%v", mux), func(t *testing.T) {
			left, right := net.Pipe()
			t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
			body := make([]byte, _connWriteBufferSize+2)
			copy(body[len(body)-2:], "\r\n")
			buf := make([]byte, len(body)-2)
			raw := &destinationReadConn{Conn: left, dst: &buf[0]}
			lease := &streamLease{wireConn: &conn{raw: raw, rr: bufio.NewReader(raw)}}
			peerDone := make(chan error, 1)
			go func() {
				// Write the header separately so the body can't be prefetched into bufio.
				_, err := fmt.Fprintf(right, "VA %d O1\r\n", len(buf))
				if err == nil {
					_, err = right.Write(body)
				}
				peerDone <- err
			}()
			ctx := context.Background()
			item := &MetaItem{Value: buf[:0]}
			resp := &response{endIndicator: _endIndicatorLimitedLines, metaItem: item}
			if mux {
				s := &sharedStream{c: &Client{rt: &runtime{readTimeout: time.Second}}, cn: lease}
				s.initMux()
				j := &muxJob{streamJob: &streamJob{
					ctx: ctx, req: &request{cmd: _MgBytes}, resp: resp, done: make(chan error, 1),
				}}
				noError(
					t,
					s.registerMuxJob(
						lease,
						j,
						[]*streamPending{{job: j, hasNum: true, num: 1}},
						false,
					),
				)
				s.releaseMuxJobLocked(j) // Single-threaded fixture: no writer is using req/resp.
				noError(t, s.readMuxFrame(lease))
				noError(t, awaitStream(t, j.done))
			} else {
				noError(t, resp.recv(ctx, lease, time.Second))
			}
			noError(t, awaitStream(t, peerDone))
			hasLen(t, item.Value, len(buf))
			isTrue(t, raw.direct)
		})
	}
}

type muxWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *muxWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestMuxCancelWhileWaitingForCredit(t *testing.T) {
	s := &sharedStream{cn: &mockConn{}, maxInFlight: 1}
	s.initMux()
	hold := &muxJob{streamJob: &streamJob{done: make(chan error, 1)}}
	noError(
		t,
		s.registerMuxJob(s.cn, hold, []*streamPending{{job: hold, hasNum: true, num: 1}}, false),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wait := &muxWaitContext{Context: ctx, waiting: make(chan struct{})}
	j := &streamJob{ctx: wait, resp: &response{}, done: make(chan error, 1)}
	go s.writeMetaWindow(j)
	awaitStream(t, wait.waiting)
	cancel()
	isErrorIs(t, awaitStream(t, j.done), context.Canceled)
	select {
	case err := <-hold.done:
		t.Fatalf("canceling a credit waiter completed the unrelated job: %v", err)
	default:
	}
}

func TestMuxOpaqueCollisionIsLocal(t *testing.T) {
	entered := make(chan struct{})
	reply := make(chan struct{})
	var release sync.Once
	var sent atomic.Int32
	addr, _ := startCmdServer(t, func(fields []string) string {
		switch fields[0] {
		case "mn":
			return "MN\r\n"
		case "mg":
			sent.Add(1)
			if fields[1] == "hold" {
				close(entered)
				<-reply
				return "HD O41\r\n"
			}
			return "HD O42\r\n"
		default:
			return "ERROR\r\n"
		}
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.Pool.SharedStreams = 1 })
	// Release the peer before client/server cleanups even on failure.
	t.Cleanup(func() { release.Do(func() { close(reply) }) })
	header := MetaGetReturn{NoValue: true}
	first := make(chan error, 1)
	go func() {
		var dst MetaResult
		first <- c.Meta().Get(context.Background(), []byte("hold"), &dst, MetaGetOpts{Return: header, Opaque: []byte("41")})
	}()
	awaitStream(t, entered)
	var duplicate MetaResult
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	isErrorIs(
		t,
		c.Meta().
			Get(ctx, []byte("dupe"), &duplicate, MetaGetOpts{Return: header, Opaque: []byte("41")}),
		ErrInvalidArgument,
	)
	isErrorIs(t, c.Meta().Batch(ctx, []MetaOp{
		{Key: []byte("new"), Get: &MetaGetOpts{Return: header, Opaque: []byte("42")}},
		{Key: []byte("dupe"), Get: &MetaGetOpts{Return: header, Opaque: []byte("41")}},
	}, make([]MetaResult, 2)), ErrInvalidArgument)
	release.Do(func() { close(reply) })
	noError(t, awaitStream(t, first))
	noError(
		t,
		c.Meta().
			Get(ctx, []byte("new"), &duplicate, MetaGetOpts{Return: header, Opaque: []byte("42")}),
	)
	equal(t, MetaStatusHD, duplicate.Status)
	equal(t, int32(2), sent.Load())
}

func TestMuxOpaqueReservationThroughBarrier(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		t.Run(fmt.Sprintf("duplicate-reply=%v", duplicate), func(t *testing.T) {
			opaque := "41"
			if duplicate {
				opaque = "token"
			}
			var collisions atomic.Int32
			quietSent := make(chan struct{})
			addr, _ := startCmdServer(t, func(fields []string) string {
				if fields[0] == "mn" {
					return "" // Hold the barrier until a different job asks for it.
				}
				switch fields[1] {
				case "quiet":
					close(quietSent)
					return "VA 1 O" + opaque + "\r\n1\r\n"
				case "reuse":
					return "HD O" + opaque + "\r\n"
				case "overlap":
					return "HD O42\r\n"
				case "collision":
					collisions.Add(1)
					return "HD O" + opaque + "\r\n"
				case "finish":
					if duplicate {
						return "HD O" + opaque + "\r\nMN\r\nHD O43\r\n"
					}
					return "MN\r\nHD O43\r\n"
				}
				return "ERROR\r\n"
			})
			c := testClient(t, addr, func(cfg *Config) {
				cfg.Pool.SharedStreams = 1
				cfg.Transport.ReadTimeout = TimeoutNone
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			meta := c.Meta()
			const quietRequest, loudRequest = true, false
			const overlapToken, finishToken = "42", "43"
			get := func(key, token string, quiet bool) error {
				return meta.Get(ctx, []byte(key), &MetaResult{}, MetaGetOpts{
					Opaque: []byte(
						token,
					),
					Quiet:  quiet,
					Return: MetaGetReturn{Value: quiet, NoValue: !quiet},
				})
			}
			quiet := make(chan error, 1)
			go func() {
				quiet <- get("quiet", opaque, quietRequest)
			}()
			awaitStream(t, quietSent)
			noError(
				t,
				get("overlap", overlapToken, loudRequest),
			) // The reader has already delivered the quiet reply.
			isErrorIs(t, get("collision", opaque, loudRequest), ErrInvalidArgument)
			equal(t, int32(0), collisions.Load())
			err := get("finish", finishToken, loudRequest)
			if duplicate {
				isErrorIs(t, err, ErrMalformedResponse)
				isErrorIs(t, awaitStream(t, quiet), ErrMalformedResponse)
			} else {
				noError(t, err)
				noError(t, awaitStream(t, quiet))
				noError(t, get("reuse", opaque, loudRequest))
			}
		})
	}
}

func TestMuxCancellationRetriesCollateralReadButNotMutation(t *testing.T) {
	cancelSent := make(chan struct{})
	readSent := make(chan struct{})
	mutationSent := make(chan struct{})
	var reads, mutations atomic.Int32
	addr, _ := startCmdServer(t, func(fields []string) string {
		switch fields[1] {
		case "cancel":
			close(cancelSent)
		case "read":
			if reads.Add(1) > 1 {
				return "HD O2\r\n"
			}
			close(readSent)
		case "mutation":
			if mutations.Add(1) > 1 {
				return "HD O3\r\n"
			}
			close(mutationSent)
		}
		return ""
	})
	c := testClient(t, addr, func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxOpen = 2 // A single open slot disables shared streams.
		cfg.Transport.MaxAttempts = 2
		cfg.Transport.ReadTimeout = TimeoutNone
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	meta := c.Meta()
	canceled := make(chan error, 1)
	go func() {
		canceled <- meta.Get(ctx, []byte("cancel"), &MetaResult{}, MetaGetOpts{Opaque: []byte("1")})
	}()
	awaitStream(t, cancelSent)
	read := make(chan error, 1)
	go func() {
		read <- meta.Get(context.Background(), []byte("read"), &MetaResult{}, MetaGetOpts{Opaque: []byte("2")})
	}()
	mutation := make(chan error, 1)
	go func() {
		mutation <- meta.Delete(context.Background(), []byte("mutation"), &MetaResult{}, MetaDeleteOpts{Opaque: []byte("3")})
	}()
	awaitStream(t, readSent)
	awaitStream(t, mutationSent)
	cancel()
	isErrorIs(t, awaitStream(t, canceled), context.Canceled)
	noError(t, awaitStream(t, read))
	err := awaitStream(t, mutation)
	isErrorIs(t, err, ErrTransport)
	isFalse(t, c.nodeFailure(context.Background(), err))
	equal(t, int32(2), reads.Load())
	equal(t, int32(1), mutations.Load())
}

func BenchmarkSharedStreamMetaParallelGet(b *testing.B) {
	srv := startFakeMemcached(b)
	dialed := make(chan *writeCountConn, 1)
	c := testClient(b, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxOpen = 2
		cfg.Transport.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			cn := &writeCountConn{Conn: raw}
			select {
			case dialed <- cn:
			default:
			}
			return cn, nil
		}
	})
	ctx := context.Background()
	meta := c.Meta()
	key := []byte("k")
	noError(b, meta.Set(ctx, key, []byte("v"), &MetaResult{}, MetaSetOpts{}))
	cn := <-dialed
	before := cn.n.Load()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var dst MetaResult
		for pb.Next() {
			if err := meta.Get(ctx, key, &dst, MetaGetOpts{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	select {
	case <-dialed:
		b.Fatal("benchmark did not stay on the original stream")
	default:
	}
	b.ReportMetric(float64(cn.n.Load()-before)/float64(b.N), "socket-writes/op")
}

type muxDeadlineRecorder struct {
	mockConn
	write  []time.Time
	setAll atomic.Int32
	armed  chan struct{}
	leave  chan struct{}
}

func (c *muxDeadlineRecorder) setDeadline(time.Time) error { c.setAll.Add(1); return nil }

func (c *muxDeadlineRecorder) setWriteDeadline(d time.Time) error {
	c.write = append(c.write, d)
	if len(c.write) == 2 {
		close(c.armed)
		<-c.leave
	}
	return nil
}

func TestMuxWriteCancelIsWriteOnlyAndJoinsWatcher(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cn := &muxDeadlineRecorder{armed: make(chan struct{}), leave: make(chan struct{})}
	stop, err := prepareMuxWrite(ctx, cn, time.Second)
	noError(t, err)
	cancel()
	awaitStream(t, cn.armed)
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	close(cn.leave)
	awaitStream(t, stopped)
	equal(t, int32(0), cn.setAll.Load())
	hasLen(t, cn.write, 3)
	isFalse(t, cn.write[0].IsZero())
	isFalse(t, cn.write[1].IsZero())
	isTrue(t, cn.write[2].IsZero())
}

type uncertainSendConn struct {
	net.Conn
	n *atomic.Int32
}

func (c *uncertainSendConn) Write(p []byte) (int, error) {
	if c.n.Add(1) == 1 {
		n, err := c.Conn.Write(p)
		if err == nil {
			err = io.ErrUnexpectedEOF // Server can have executed every byte.
		}
		return n, err
	}
	return c.Conn.Write(p)
}

func TestDispatchDoesNotReplayUncertainMutation(t *testing.T) {
	key, value := []byte("k"), []byte("v")
	for _, streams := range []int{0, 1} {
		for _, kind := range []string{"store", "mixed", "touch-get", "read-only"} {
			t.Run(fmt.Sprintf("streams=%d/%s", streams, kind), func(t *testing.T) {
				srv := startFakeMemcached(t)
				var writes atomic.Int32
				c := testClient(t, srv.Addr(), func(cfg *Config) {
					cfg.Pool.SharedStreams = streams
					cfg.Transport.MaxAttempts = 2
					cfg.Transport.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
						cn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
						if err != nil {
							return nil, err
						}
						return &uncertainSendConn{Conn: cn, n: &writes}, nil
					}
				})
				ctx := context.Background()
				var err error
				switch kind {
				case "store":
					err = c.Store(ctx, Item{Key: key, Value: value})
				case "touch-get":
					ttl := ExptimeNever
					err = c.Meta().Get(ctx, key, &MetaResult{}, MetaGetOpts{TTL: &ttl})
				case "mixed", "read-only":
					ops := []MetaOp{{Key: key, Get: &MetaGetOpts{}}}
					if kind == "mixed" {
						ops = append(ops, MetaOp{Key: key, Body: value, Set: &MetaSetOpts{}})
					}
					err = c.Meta().Batch(ctx, ops, make([]MetaResult, len(ops)))
				}
				if kind == "read-only" {
					noError(t, err)
					equal(t, int32(2), writes.Load())
				} else {
					isErrorIs(t, err, ErrTransport)
					equal(t, int32(1), writes.Load())
				}
			})
		}
	}
}

func TestSharedDispatchRetriesUnsentMutation(t *testing.T) {
	srv := startFakeMemcached(t)
	key, value := []byte("k"), []byte("v")
	for _, meta := range []bool{false, true} {
		t.Run(fmt.Sprintf("meta=%v", meta), func(t *testing.T) {
			var dials atomic.Int32
			c := testClient(t, srv.Addr(), func(cfg *Config) {
				cfg.Pool.SharedStreams = 1
				cfg.Transport.MaxAttempts = 2
				cfg.Transport.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
					if dials.Add(1) == 1 {
						return nil, errors.New("before send")
					}
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				}
			})
			ctx := context.Background()
			if meta {
				var dst MetaResult
				noError(t, c.Meta().Set(ctx, key, value, &dst, MetaSetOpts{}))
				equal(t, MetaStatusHD, dst.Status)
			} else {
				noError(t, c.Store(ctx, Item{Key: key, Value: value}))
			}
			if dials.Load() < 2 {
				t.Fatal("expected a retry after the first dial failed")
			}
		})
	}
}

// Record actual socket deadlines at the handoff, before another operation can
// re-arm and mask a stale deadline.
type waveDeadlineConn struct {
	net.Conn
	mu          sync.Mutex
	read, write time.Time
	writes      atomic.Int32
}

func (c *waveDeadlineConn) SetDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read, c.write = d, d
	return c.Conn.SetDeadline(d)
}

func (c *waveDeadlineConn) SetReadDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read = d
	return c.Conn.SetReadDeadline(d)
}

func (c *waveDeadlineConn) SetWriteDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.write = d
	return c.Conn.SetWriteDeadline(d)
}

func (c *waveDeadlineConn) Write(b []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(b)
}

func TestPipelineClearsDeadlineBeforeSocketReuse(t *testing.T) {
	key, value := []byte("k"), []byte("v")
	for _, streams := range []int{0, 1} {
		t.Run(fmt.Sprintf("streams=%d", streams), func(t *testing.T) {
			srv := startFakeMemcached(t)
			var dialsMu sync.Mutex
			var dials []*waveDeadlineConn
			c := testClient(t, srv.Addr(), func(cfg *Config) {
				cfg.Pool.SharedStreams = streams
				cfg.Pool.MaxOpen = 4
				cfg.Transport.ReadTimeout = TimeoutNone
				cfg.Transport.WriteTimeout = TimeoutNone
				cfg.Transport.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
					raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
					if err != nil {
						return nil, err
					}
					cn := &waveDeadlineConn{Conn: raw}
					dialsMu.Lock()
					dials = append(dials, cn)
					dialsMu.Unlock()
					return cn, nil
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var result PipelineResult
			noError(t, c.Pipeline().Store(Item{Key: key, Value: value}, &result).Run(ctx))
			if streams != 0 {
				// Check the mux's own directional deadlines on the same socket, too.
				var dst MetaResult
				noError(t, c.Meta().Get(ctx, key, &dst, MetaGetValue()))
			}
			cancel()
			var used *waveDeadlineConn
			dialsMu.Lock()
			for _, cn := range dials {
				if cn.writes.Load() != 0 {
					used = cn
				}
			}
			dialsMu.Unlock()
			if used == nil {
				t.Fatal("no used socket recorded")
			}
			used.mu.Lock()
			read, write := used.read, used.write
			used.mu.Unlock()
			if !read.IsZero() || !write.IsZero() {
				t.Fatalf("socket kept read=%v write=%v", read, write)
			}
			before := used.writes.Load()
			var got GetResult
			noError(t, c.Get(context.Background(), key, &got, GetOpts{}))
			isTrue(t, got.Found)
			if used.writes.Load() <= before {
				t.Fatal("expected the same socket to be reused")
			}
		})
	}
}
