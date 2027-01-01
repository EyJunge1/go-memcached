package memcached

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSharedStreamMetaConcurrentGet(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 64
	})
	ctx := context.Background()
	meta := c.Meta()

	const keyFormat, valueFormat = "a%d", "A%d"
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Appendf(nil, keyFormat, i)
			val := fmt.Appendf(nil, valueFormat, i)
			var setDst MetaResult
			noError(t, meta.Set(ctx, key, val, &setDst, MetaSetOpts{}))
			var got MetaResult
			noError(t, meta.Get(ctx, key, &got, MetaGetValue()))
			equal(t, MetaStatusVA, got.Status)
			equal(t, val, got.Item.Value)
		}(i)
	}
	wg.Wait()
}

func TestSharedStreamMetaQuietBatch(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 32
	})
	ctx := context.Background()
	meta := c.Meta()

	const keyFormat = "q%d"
	value := []byte("v")
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Appendf(nil, keyFormat, i)
			var dst MetaResult
			noError(t, meta.Set(ctx, key, value, &dst, MetaSetOpts{Quiet: true}))
		}(i)
	}
	wg.Wait()

	wantValue := []byte("v")
	for i := range 16 {
		key := fmt.Appendf(nil, keyFormat, i)
		var got MetaResult
		noError(t, meta.Get(ctx, key, &got, MetaGetValue()))
		isTrue(t, got.Status == MetaStatusVA)
		equal(t, wantValue, got.Item.Value)
	}
}

func TestSharedStreamMetaPipelineAndSingle(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 64
	})
	ctx := context.Background()
	meta := c.Meta()

	var wg sync.WaitGroup
	wg.Go(func() {
		ops := make([]MetaOp, 8)
		dst := make([]MetaResult, 8)
		batchValue := []byte("x")
		for i := range ops {
			ops[i] = MetaOp{
				Key:  []byte{byte('p'), byte('0' + i)},
				Body: batchValue,
				Set:  &MetaSetOpts{},
			}
		}
		noError(t, meta.Batch(ctx, ops, dst))
		for i := range dst {
			noError(t, dst[i].Err())
		}
	})

	const singleKeyFormat = "s%d"
	singleValue := []byte("y")
	wantSingleValue := []byte("y")
	for i := range 16 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Appendf(nil, singleKeyFormat, i)
			var dst MetaResult
			noError(t, meta.Set(ctx, key, singleValue, &dst, MetaSetOpts{}))
			var got MetaResult
			noError(t, meta.Get(ctx, key, &got, MetaGetValue()))
			equal(t, wantSingleValue, got.Item.Value)
		}(i)
	}
	wg.Wait()
}

func TestSharedStreamTextWaitsForMeta(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 32
	})
	ctx := context.Background()

	metaValue, textValue := []byte("m"), []byte("t")
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			key := []byte{byte('m'), byte('0' + i%10)}
			var dst MetaResult
			noError(t, c.Meta().Set(ctx, key, metaValue, &dst, MetaSetOpts{}))
		}(i)
		go func(i int) {
			defer wg.Done()
			key := []byte{byte('t'), byte('0' + i%10)}
			noError(t, c.Store(ctx, Item{Key: key, Value: textValue}))
			var got GetResult
			noError(t, c.Get(ctx, key, &got, GetOpts{}))
			isTrue(t, got.Found)
		}(i)
	}
	wg.Wait()
}

func TestSharedStreamMetaOpaqueReorder(t *testing.T) {
	ln := mustListen(t, _streamTestTCPNetwork, "127.0.0.1:0")
	t.Cleanup(func() { _ = ln.Close() })
	go serveOpaqueReorder(t, ln)

	c := testClient(t, ln.Addr().String(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 32
	})
	ctx := context.Background()
	meta := c.Meta()

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := []byte("k" + strconv.Itoa(i))
			opaque := []byte(strconv.Itoa(i))
			var dst MetaResult
			errs[i] = meta.Get(
				ctx,
				key,
				&dst,
				MetaGetOpts{Return: MetaGetReturn{Value: true}, Opaque: opaque},
			)
			if dst.Status == MetaStatusVA {
				equal(t, []byte("v"+strconv.Itoa(i)), dst.Item.Value)
			}
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		noError(t, err)
	}
}

func serveOpaqueReorder(tb testing.TB, ln net.Listener) {
	tb.Helper()
	for {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		go func(cn net.Conn) {
			defer func() { _ = cn.Close() }()
			r := bufio.NewReader(cn)
			w := bufio.NewWriter(cn)
			var pending []string
			flushPending := func() {
				for _, p := range slices.Backward(pending) {
					_, _ = w.WriteString(p)
				}
				pending = pending[:0]
				_ = w.Flush()
			}
			for {
				line, err := r.ReadString('\n')
				if err != nil {
					return
				}
				fields := strings.Fields(strings.TrimSpace(line))
				if len(fields) == 0 {
					continue
				}
				switch fields[0] {
				case "mn":
					flushPending()
					_, _ = w.WriteString("MN\r\n")
					_ = w.Flush()
				case "mg":
					opaque := ""
					for _, tok := range fields[2:] {
						if strings.HasPrefix(tok, "O") {
							opaque = tok[1:]
						}
					}
					key := fields[1]
					val := "v" + strings.TrimPrefix(key, "k")
					reply := "VA " + strconv.Itoa(len(val))
					if opaque != "" {
						reply += " O" + opaque
					}
					reply += "\r\n" + val + "\r\n"
					pending = append(pending, reply)
					// Flush reversed when the buffer is large enough or next cmd forces it.
					if len(pending) >= 4 {
						flushPending()
					}
				default:
					flushPending()
				}
			}
		}(cn)
	}
}

func TestScanMetaRequestOpaqueAndInject(t *testing.T) {
	num, hasNum, tok, found := scanMetaRequestOpaque([]byte("mg key v h\r\n"))
	isTrue(t, !found)
	_ = num
	_ = hasNum
	_ = tok

	num, hasNum, _, found = scanMetaRequestOpaque([]byte("mg key v O7\r\n"))
	isTrue(t, found && hasNum)
	equal(t, uint64(7), num)

	raw, err := injectMetaRequestOpaque([]byte("mg key v\r\n"), "9")
	noError(t, err)
	equal(t, []byte("mg key v O9\r\n"), raw)

	const requestCapacity = 32
	box := make([]byte, 0, requestCapacity)
	box = append(box, "mg key v\r\n"...)
	req := &request{raw: box, rawBox: &box}
	noError(t, injectMetaRequestOpaqueUint(req, 9))
	equal(t, []byte("mg key v O9\r\n"), req.raw)
	isTrue(t, req.rawBox != nil)
	equal(t, []byte("mg key v O9\r\n"), *req.rawBox)

	j := &streamJob{
		req:  &request{raw: []byte("mg k v q\r\nmn\r\n"), cmd: _MgBytes},
		resp: buildQuietBarrierResponse(),
	}
	stripJobQuietNoop(j)
	equal(t, []byte("mg k v q\r\n"), j.req.raw)
}

func TestSharedStreamMetaUnknownOpaque(t *testing.T) {
	ln := mustListen(t, _streamTestTCPNetwork, "127.0.0.1:0")
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		cn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = cn.Close() }()
		r := bufio.NewReader(cn)
		w := bufio.NewWriter(cn)
		_, _ = r.ReadString('\n')
		_, _ = w.WriteString("HD O999\r\n")
		_ = w.Flush()
		_, _ = io.Copy(io.Discard, r)
	}()

	c := testClient(t, ln.Addr().String(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	var dst MetaResult
	err := c.Meta().Get(context.Background(), []byte("k"), &dst, MetaGetOpts{Opaque: []byte("1")})
	isError(t, err)
}

func TestSharedStreamMetaQuietAndLoudSameWindow(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 64
	})
	ctx := context.Background()
	meta := c.Meta()

	loudValue, quietValue := []byte("loud"), []byte("quiet")
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			key := []byte{byte('L'), byte('0' + i%10)}
			var dst MetaResult
			noError(t, meta.Set(ctx, key, loudValue, &dst, MetaSetOpts{}))
		}(i)
		go func(i int) {
			defer wg.Done()
			key := []byte{byte('Q'), byte('0' + i%10)}
			var dst MetaResult
			noError(t, meta.Set(ctx, key, quietValue, &dst, MetaSetOpts{Quiet: true}))
		}(i)
	}
	wg.Wait()

	wantLoud, wantQuiet := []byte("loud"), []byte("quiet")
	for i := range 12 {
		var got MetaResult
		noError(t, meta.Get(ctx, []byte{byte('L'), byte('0' + i%10)}, &got, MetaGetValue()))
		equal(t, wantLoud, got.Item.Value)
		noError(t, meta.Get(ctx, []byte{byte('Q'), byte('0' + i%10)}, &got, MetaGetValue()))
		equal(t, wantQuiet, got.Item.Value)
	}
}

func TestSharedStreamMetaWriteWhileReadOverlap(t *testing.T) {
	ln := mustListen(t, _streamTestTCPNetwork, "127.0.0.1:0")
	t.Cleanup(func() { _ = ln.Close() })

	var mu sync.Mutex
	maxBatched := 0

	go func() {
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(cn net.Conn) {
				defer func() { _ = cn.Close() }()
				r := bufio.NewReader(cn)
				w := bufio.NewWriter(cn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(strings.TrimSpace(line))
					if len(fields) == 0 || fields[0] != "mg" {
						continue
					}
					pending := []string{line}
					_ = cn.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
					for {
						more, err := r.ReadString('\n')
						if err != nil {
							break
						}
						pending = append(pending, more)
					}
					_ = cn.SetReadDeadline(time.Time{})
					mu.Lock()
					if len(pending) > maxBatched {
						maxBatched = len(pending)
					}
					mu.Unlock()
					for _, req := range pending {
						f := strings.Fields(strings.TrimSpace(req))
						if len(f) == 0 || f[0] != "mg" {
							if len(f) > 0 && f[0] == "mn" {
								_, _ = w.WriteString("MN\r\n")
							}
							continue
						}
						opaque := ""
						for _, tok := range f[2:] {
							if strings.HasPrefix(tok, "O") {
								opaque = tok[1:]
							}
						}
						reply := "HD"
						if opaque != "" {
							reply += " O" + opaque
						}
						_, _ = w.WriteString(reply + "\r\n")
					}
					_ = w.Flush()
				}
			}(cn)
		}
	}()

	c := testClient(t, ln.Addr().String(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 32
	})
	ctx := context.Background()
	meta := c.Meta()

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var dst MetaResult
			errs[i] = meta.Get(ctx, []byte("k"+strconv.Itoa(i)), &dst, MetaGetOpts{})
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		noError(t, err)
	}
	mu.Lock()
	got := maxBatched
	mu.Unlock()
	if got < 2 {
		t.Fatalf("expected coalesced/overlapped meta writes (>=2), got %d", got)
	}
}

func TestSharedStreamMetaCancelQueued(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 2
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var dst MetaResult
	err := c.Meta().Get(ctx, []byte("k"), &dst, MetaGetValue())
	isTrue(t, err != nil)
}

func TestSharedStreamCloseFailsInFlight(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	ctx := context.Background()
	var dst MetaResult
	noError(t, c.Meta().Set(ctx, []byte("k"), []byte("v"), &dst, MetaSetOpts{}))
	noError(t, c.Close())
	err := c.Meta().Get(ctx, []byte("k"), &dst, MetaGetValue())
	isTrue(t, err != nil)
}

func TestSharedStreamCompleteMuxFaultWithOpaque(t *testing.T) {
	addr, _ := startCmdServer(t, func(fields []string) string {
		if fields[0] == "mg" {
			opaque := "1"
			for _, tok := range fields[2:] {
				if len(tok) > 1 && tok[0] == 'O' {
					opaque = tok[1:]
				}
			}
			return "CLIENT_ERROR bad meta O" + opaque + "\r\n"
		}
		return "ERROR\r\n"
	})
	c := testClient(t, addr, func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	var dst MetaResult
	err := c.Meta().
		Get(context.Background(), []byte("k"), &dst, MetaGetOpts{Return: MetaGetReturn{Value: true}, Opaque: []byte("7")})
	isErrorIs(t, err, ErrClientError)
}

func TestSharedStreamFaultDoesNotRejectUnrelatedJobs(t *testing.T) {
	batchKey, batchToken := []byte("bad"), []byte("41")
	mutationKey, mutationToken := []byte("unrelated"), []byte("42")
	readKey, readToken := []byte("read"), []byte("43")
	for _, tc := range []struct {
		name, line string
		batchErr   error
	}{
		{"untagged client error", "CLIENT_ERROR bad meta\r\n", ErrTransport},
		{"untagged server error", "SERVER_ERROR out of memory\r\n", ErrTransport},
		{"tagged server error", "SERVER_ERROR out of memory O41\r\n", ErrServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batchSent, mutationSent := make(chan struct{}), make(chan struct{})
			var waves, reads, mutations atomic.Int32
			addr, dials := startCmdServer(t, func(fields []string) string {
				switch fields[0] {
				case "mn":
					if waves.Add(1) == 1 {
						close(batchSent)
					} else {
						return "HD O41\r\nMN\r\n"
					}
				case "md":
					if fields[1] == "unrelated" {
						if mutations.Add(1) > 1 {
							return "HD O42\r\n"
						}
						close(mutationSent)
					}
				case "mg":
					if reads.Add(1) == 1 {
						// All three jobs are now sent on the original socket. The
						// fault belongs to the batch, not to this triggering Get.
						return tc.line
					}
					return "HD O43\r\n"
				}
				return ""
			})
			c := testClient(t, addr, func(cfg *Config) {
				cfg.Pool.SharedStreams = 1
				cfg.Pool.MaxInFlightWrites = 8
				cfg.Transport.MaxAttempts = 2
				cfg.Failover = Failover{FailureLimit: 1}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			health := c.healthVersion.Load()
			batchDone, mutationDone := make(chan error, 1), make(chan error, 1)
			dst := make([]MetaResult, 2)
			go func() {
				batchDone <- c.Meta().Batch(ctx, []MetaOp{
					{Key: batchKey, Delete: &MetaDeleteOpts{Opaque: batchToken}},
					{Noop: &MetaNoopOpts{}},
				}, dst)
			}()
			awaitStream(t, batchSent)
			go func() {
				var dst MetaResult
				mutationDone <- c.Meta().Delete(ctx, mutationKey, &dst, MetaDeleteOpts{Opaque: mutationToken})
			}()
			awaitStream(t, mutationSent)
			var got MetaResult
			noError(t, c.Meta().Get(ctx, readKey, &got, MetaGetOpts{Opaque: readToken}))
			equal(t, MetaStatusHD, got.Status)
			batchErr := awaitStream(t, batchDone)
			isErrorIs(t, batchErr, tc.batchErr)
			if tc.batchErr == ErrTransport &&
				(errors.Is(batchErr, ErrClientError) || errors.Is(batchErr, ErrServerError)) {
				t.Fatalf("batch got an attributed rejection for an ambiguous fault: %v", batchErr)
			}
			if dst[1].Status == MetaStatusMN {
				t.Fatalf("batch synthesized an unobserved MN: %+v, %v", dst, batchErr)
			}
			mutationErr := awaitStream(t, mutationDone)
			isErrorIs(t, mutationErr, ErrTransport)
			if errors.Is(mutationErr, ErrClientError) || errors.Is(mutationErr, ErrServerError) {
				t.Fatalf("unrelated mutation got the batch fault: %v", mutationErr)
			}
			equal(t, int32(1), waves.Load())
			equal(t, int32(1), mutations.Load())
			equal(t, int32(2), reads.Load())
			equal(t, int32(2), dials.Load())
			equal(t, health, c.healthVersion.Load())
		})
	}
}

func TestSharedStreamQuietDefaultOnMN(t *testing.T) {
	ln := mustListen(t, _streamTestTCPNetwork, "127.0.0.1:0")
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(cn net.Conn) {
				defer func() { _ = cn.Close() }()
				r := bufio.NewReader(cn)
				w := bufio.NewWriter(cn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(strings.TrimSpace(line))
					if len(fields) == 0 {
						continue
					}
					switch fields[0] {
					case "ms":
						nbytes := 0
						if len(fields) >= 3 {
							nbytes, _ = strconv.Atoi(fields[2])
						}
						if nbytes >= 0 {
							_, _ = io.ReadFull(r, make([]byte, nbytes+2))
						}
						// Quiet: no HD reply.
					case "mn":
						_, _ = w.WriteString("MN\r\n")
						_ = w.Flush()
					default:
						_, _ = w.WriteString("ERROR\r\n")
						_ = w.Flush()
					}
				}
			}(cn)
		}
	}()

	c := testClient(t, ln.Addr().String(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
	})
	var dst MetaResult
	noError(
		t,
		c.Meta().
			Set(context.Background(), []byte("k2"), []byte("v"), &dst, MetaSetOpts{Quiet: true}),
	)
	equal(t, MetaStatusHD, dst.Status)
}

func TestSharedStreamFailWriteBatch(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = 32
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			cn, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return &failPipelineWriteConn{Conn: cn}, nil
		}
	})
	var dst MetaResult
	err := c.Meta().Set(context.Background(), []byte("k"), []byte("v"), &dst, MetaSetOpts{})
	isErrorIs(t, err, ErrTransport)
}
