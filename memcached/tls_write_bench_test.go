package memcached

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"strconv"
	"testing"
)

// tlsWriteCountConn counts encrypted transport writes, not plaintext writes.
type tlsWriteCountConn struct {
	net.Conn
	writes uint64
}

func (c *tlsWriteCountConn) Write(p []byte) (int, error) {
	c.writes++
	return c.Conn.Write(p)
}

// The TLS peer drains plaintext; it does not parse commands or send replies.
func testTLSWriteConn(tb testing.TB) (*conn, *tlsWriteCountConn) {
	tb.Helper()
	cert, key := mustTestTLSCert(tb)
	ln := mustTLSListen(tb, _streamTestTCPNetwork, "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{cert.Raw}, PrivateKey: key}},
		MinVersion:   tls.VersionTLS13,
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		peer, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = peer.Close() }()
		_, _ = io.Copy(io.Discard, peer)
	}()
	tb.Cleanup(func() {
		_ = ln.Close()
		<-done
	})

	ctx := context.Background()
	var dialer net.Dialer
	raw, err := dialer.DialContext(ctx, "tcp", ln.Addr().String())
	noError(tb, err)
	tb.Cleanup(func() { _ = raw.Close() })
	counted := &tlsWriteCountConn{Conn: raw}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	tlsConn := tls.Client(
		counted,
		&tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13},
	)
	noError(tb, tlsConn.HandshakeContext(ctx))
	return &conn{
		raw: tlsConn,
		wr:  bufio.NewWriterSize(tlsConn, _connWriteBufferSize),
	}, counted
}

func tlsStoreFrame(tb testing.TB, size int) *request {
	tb.Helper()
	req, resp, err := buildStorageCommand(
		_SetBytes,
		[]byte("key"),
		make([]byte, size),
		_testNoFlags,
		ExptimeNever,
		nil,
		_testNoReplyDisabled,
	)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { releaseReqAndResp(req, resp) })
	return req
}

func TestTLSMediumStoreUsesBoundedCoalescing(t *testing.T) {
	cn, counted := testTLSWriteConn(t)
	ctx := context.Background()
	req := tlsStoreFrame(t, 64<<10)
	// Let adaptive record sizing reach its steady-state before counting writes.
	warm := tlsStoreFrame(t, 256<<10)
	noError(t, warm.sendReady(ctx, cn))
	counted.writes = 0

	noError(t, req.sendReady(ctx, cn))
	lessOrEqual(t, counted.writes, 5)
}

func BenchmarkTLSStoreSendReady(b *testing.B) {
	// The coalescing decision uses the whole frame, so 256 KiB of payload
	// (plus header and tail) is just outside the upper limit.
	for _, size := range []int{2 << 10, 16 << 10, 32 << 10, 64 << 10, 255 << 10, 256 << 10, 1 << 20} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			cn, counted := testTLSWriteConn(b)
			req := tlsStoreFrame(b, size)
			ctx := context.Background()
			noError(b, req.sendReady(ctx, cn))
			counted.writes = 0
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				if err := req.sendReady(ctx, cn); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(counted.writes)/float64(b.N), "writes/op")
		})
	}
}

func BenchmarkTLSPipelineWriteFrames(b *testing.B) {
	const batch = 8
	// Aggregate wire size puts the 2 KiB case below the coalescing window,
	// 4 and 16 KiB inside it, and 32 KiB above it.
	for _, size := range []int{2 << 10, 4 << 10, 16 << 10, 32 << 10} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			cn, counted := testTLSWriteConn(b)
			var p Pipeline
			var frames [batch]pipelineFrame
			var ops [batch]pipeOp
			for i := range frames {
				frames[i] = pipelineFrame{req: tlsStoreFrame(b, size), start: i, end: i + 1}
			}
			ctx := context.Background()
			noError(b, p.pipelineWriteFrames(ctx, nil, cn, ops[:], frames[:]))
			counted.writes = 0
			b.ReportAllocs()
			b.SetBytes(int64(batch * size))
			for b.Loop() {
				if err := p.pipelineWriteFrames(ctx, nil, cn, ops[:], frames[:]); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(counted.writes)/float64(b.N), "writes/op")
		})
	}
}
