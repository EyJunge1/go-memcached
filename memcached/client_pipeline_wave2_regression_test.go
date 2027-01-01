package memcached

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
)

func TestWave2SessionAndPreparedCancelDiscardWithoutTransportError(t *testing.T) {
	keys := [][]byte{[]byte("a"), []byte("b")}
	for _, mode := range []string{"session", "session-prepared", "prepared-classic", "prepared-shared"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				left, right := net.Pipe()
				defer func() { _ = left.Close() }()
				defer func() { _ = right.Close() }()
				c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
					cfg.Pool.MaxOpen = 2
					if mode == "prepared-shared" {
						cfg.Pool.SharedStreams = 1
					}
					cfg.Transport.ReadTimeout = TimeoutNone
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return left, nil }
					cfg.Failover = DefaultFailover()
					cfg.Failover.FailureLimit = 1
				})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				dst, results := make([]GetResult, 2), make([]PipelineResult, 2)
				p := c.Pipeline().GetMulti(keys, dst, GetOpts{}, results)
				var s *Session
				if mode == "session" || mode == "session-prepared" {
					var err error
					s, err = c.Session(ctx, keys[0])
					noError(t, err)
					defer func() { _ = s.Close() }()
				}
				var run func() error
				if mode == "session" {
					run = func() error { return s.Run(ctx, p) }
				} else {
					b, err := p.Prepare()
					noError(t, err)
					defer func() { _ = b.Close() }()
					isTrue(t, b.groups[0].frames != nil)
					if s != nil {
						run = func() error { return s.RunPrepared(ctx, b) }
					} else {
						run = func() error { return b.Run(ctx) }
					}
				}
				done := make(chan error, 1)
				go func() { done <- run() }()
				wire := make([]byte, len("get a b\r\n"))
				_, err := io.ReadFull(right, wire)
				noError(t, err)
				equal(t, "get a b\r\n", string(wire))
				synctest.Wait()
				cancel()
				err = <-done
				isErrorIs(t, err, context.Canceled)
				isFalse(t, errors.Is(err, ErrTransport))
				for _, result := range results {
					equal(t, PipelineStateUnknown, result.State)
					equal(t, context.Canceled, result.Err)
				}
				_, err = right.Read(wire[:1])
				isErrorIs(t, err, io.EOF)
				equal(t, 0, len(c.DeadServers()))
				if s != nil {
					isErrorIs(
						t,
						s.Get(context.Background(), keys[0], &dst[0], GetOpts{}),
						ErrClosed,
					)
				}
			})
		})
	}
}

func TestWave2TextArithmeticPublishesOnlyOnSuccess(t *testing.T) {
	ctx := context.Background()
	c := testClient(t, startFakeMemcached(t).Addr())
	noError(t, c.Store(ctx, Item{Key: []byte("zero"), Value: []byte("1")}))
	s, err := c.Session(ctx, []byte("zero"))
	noError(t, err)
	defer func() { _ = s.Close() }()

	var got uint64 = 41
	isErrorIs(t, c.Incr(ctx, []byte("missing"), 1, &got, ArithmeticOpts{}), ErrNotFound)
	equal(t, uint64(41), got)
	isErrorIs(t, s.Decr(ctx, []byte("missing"), 1, &got, ArithmeticOpts{}), ErrNotFound)
	equal(t, uint64(41), got)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	isErrorIs(t, c.Decr(canceled, []byte("zero"), 1, &got, ArithmeticOpts{}), context.Canceled)
	equal(t, uint64(41), got)
	noError(t, s.Decr(ctx, []byte("zero"), 1, &got, ArithmeticOpts{}))
	equal(t, uint64(0), got)

	got = 41
	var result PipelineResult
	p := c.Pipeline().Incr([]byte("missing"), 1, &got, ArithmeticOpts{}, &result)
	isErrorIs(t, p.Run(ctx), ErrNotFound)
	equal(t, uint64(41), got)
	equal(t, PipelineStateDone, result.State)
}

func TestWave2InvalidPipelineEnqueuePreservesValueDestinations(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211")
	var counter uint64 = 42
	get := GetResult{Found: true, Value: []byte("old")}
	var incrResult, getResult, extraResult PipelineResult
	p := c.Pipeline().
		Incr([]byte("bad key"), 1, &counter, ArithmeticOpts{}, &incrResult).
		Get([]byte("bad key"), &get, GetOpts{}, &getResult).
		Decr([]byte("valid"), 1, &counter, ArithmeticOpts{Extra: []string{"bad token"}}, &extraResult)
	for _, result := range []PipelineResult{incrResult, getResult, extraResult} {
		equal(t, PipelineStateInvalid, result.State)
	}
	isErrorIs(t, incrResult.Err, ErrInvalidKey)
	isErrorIs(t, getResult.Err, ErrInvalidKey)
	isErrorIs(t, extraResult.Err, ErrInvalidArgument)
	equal(t, uint64(42), counter)
	isTrue(t, get.Found)
	equal(t, "old", string(get.Value))
	isErrorIs(t, p.Run(context.Background()), ErrInvalidKey)
}

func TestWave2PipelineEarlyRunPreservesEnqueueErrors(t *testing.T) {
	validKey := []byte("good")
	invalidKey := []byte("bad key")
	for _, stop := range []string{"cancel", "close", "no-members"} {
		t.Run(stop, func(t *testing.T) {
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
			var invalid, pending PipelineResult
			p := c.Pipeline().Delete(invalidKey, MutateOpts{}, &invalid).
				Delete(validKey, MutateOpts{}, &pending)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var want error
			switch stop {
			case "cancel":
				cancel()
				want = context.Canceled
			case "close":
				noError(t, c.Close())
				want = ErrClosed
			default:
				noError(t, c.SetServers(nil))
				want = ErrInvalidAddress
			}
			err := p.Run(ctx)
			isErrorIs(t, err, want)
			isErrorIs(t, err, ErrInvalidKey)
			equal(t, PipelineStateInvalid, invalid.State)
			isErrorIs(t, invalid.Err, ErrInvalidKey)
			equal(t, PipelineStateNotExecuted, pending.State)
			isErrorIs(t, pending.Err, want)
		})
	}
}

func TestWave2PipelineBatchWriteCountsOnlyTouchedFrames(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211")
	const first, second = "get a b\r\n", "delete c\r\n"
	frames := []pipelineFrame{
		{req: &request{raw: []byte(first)}, start: 0, end: 2},
		{req: &request{raw: []byte(second)}, start: 2, end: 3},
	}
	for _, tc := range []struct {
		name       string
		n, touched int
	}{
		{"zero", 0, 0},
		{"partial-first", 1, 2},
		{"frame-boundary", len(first), 2},
		{"partial-second", len(first) + 1, 3},
		{"complete", len(first) + len(second), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result [3]PipelineResult
			ops := []pipeOp{{result: &result[0]}, {result: &result[1]}, {result: &result[2]}}
			err := c.Pipeline().
				pipelineFailBatchWrite(context.Background(), c.addrs[0], ops, frames, int64(tc.n), io.ErrShortWrite)
			isErrorIs(t, err, ErrTransport)
			for i, r := range result {
				state := PipelineStateNotExecuted
				if i < tc.touched {
					state = PipelineStateUnknown
				}
				equal(t, state, r.State)
				isErrorIs(t, r.Err, io.ErrShortWrite)
			}
		})
	}
}

func TestPipelineTLSBatchWriteErrorAfterRecordDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, peer := net.Pipe()
		defer func() { _ = raw.Close(); _ = peer.Close() }()
		cert, key := mustTestTLSCert(t)
		roots := x509.NewCertPool()
		roots.AddCert(cert)
		// TLS 1.2 keeps handshake and application record types distinct on the wire.
		server := tls.Server(
			peer,
			&tls.Config{ // #nosec G402 -- TLS 1.2 is pinned only in this test fixture.
				Certificates: []tls.Certificate{
					{Certificate: [][]byte{cert.Raw}, PrivateKey: key},
				},
				MinVersion:             tls.VersionTLS12,
				MaxVersion:             tls.VersionTLS12,
				SessionTicketsDisabled: true,
			},
		)
		writeErr := errors.New("write failed after delivering TLS record")
		c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
			cfg.Transport.TLS = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
				return &pipelineTLSRecordErrorConn{Conn: raw, err: writeErr}, nil
			}
		})

		const want = "delete a\r\nincr b 1\r\n"
		var received [len(want)]byte
		readDone := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(server, received[:])
			readDone <- err
		}()

		var result [3]PipelineResult
		var counter uint64
		err := c.Pipeline().
			Delete([]byte("a"), MutateOpts{}, &result[0]).
			Incr([]byte("b"), 1, &counter, ArithmeticOpts{}, &result[1]).
			Store(Item{Key: []byte("c"), Value: make([]byte, _minTLSCoalesceBytes)}, &result[2]).
			Run(context.Background())
		isErrorIs(t, err, ErrTransport)
		isErrorIs(t, err, writeErr)
		noError(t, <-readDone)
		equal(t, want, string(received[:]))
		for _, r := range result {
			equal(t, PipelineStateUnknown, r.State)
			isErrorIs(t, r.Err, writeErr)
		}
	})
}

type pipelineTLSRecordErrorConn struct {
	net.Conn
	err error
}

func (c *pipelineTLSRecordErrorConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	const applicationData = 23
	if err == nil && n == len(p) && len(p) > 0 && p[0] == applicationData {
		return n, c.err
	}
	return n, err
}

func TestWave2PipelineTerminalRepliesConsistentlyUnknown(t *testing.T) {
	key := []byte("k")
	for _, tc := range []struct {
		name, line string
		want       error
		state      PipelineState
	}{
		{"server-fault", "SERVER_ERROR unable to finish\r\n", ErrServerError, PipelineStateUnknown},
		{"unrecognized", "FOO\r\n", ErrMalformedResponse, PipelineStateUnknown},
		{"trailing", "DELETED\r\nEXTRA\r\n", ErrMalformedResponse, PipelineStateUnknown},
		{"miss", "NOT_FOUND\r\n", ErrNotFound, PipelineStateDone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := trailingReplyClient(t, tc.line)
			var result PipelineResult
			err := c.Pipeline().Delete(key, MutateOpts{}, &result).Run(context.Background())
			isErrorIs(t, err, tc.want)
			isErrorIs(t, result.Err, tc.want)
			equal(t, tc.state, result.State)
		})
	}
}
