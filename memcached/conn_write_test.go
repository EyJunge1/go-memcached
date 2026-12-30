package memcached

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestRequestSendWrappedConnUsesSingleBufferedWrite(t *testing.T) {
	c1, c2 := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(io.Discard, c2)
	}()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
		<-done
	})
	wc := &writeCountConn{Conn: c1}
	cn := &conn{raw: wc, wr: bufio.NewWriterSize(wc, _connWriteBufferSize)}
	req := &request{
		raw:  []byte("set k 0 0 2048\r\n"),
		body: make([]byte, _writevBodyThreshold),
		tail: []byte("\r\n"),
	}
	noError(t, req.sendReady(context.Background(), cn))
	equal(t, 0, cn.wr.Buffered())
	equal(t, 1, int(wc.n.Load()))
}

func TestRequestSendSmallUsesBufio(t *testing.T) {
	c1, c2 := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(io.Discard, c2)
	}()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
		<-done
	})
	wc := &writeCountConn{Conn: c1}
	cn := &conn{raw: wc, wr: bufio.NewWriterSize(wc, _connWriteBufferSize)}
	req := &request{raw: []byte("get k\r\n")}
	noError(t, req.sendReady(context.Background(), cn))
	equal(t, 1, int(wc.n.Load()))
}

func TestRequestWriteKeepsPipelineBuffered(t *testing.T) {
	c1, c2 := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(io.Discard, c2)
	}()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
		<-done
	})
	wc := &writeCountConn{Conn: c1}
	cn := &conn{raw: wc, wr: bufio.NewWriterSize(wc, _connWriteBufferSize)}
	req := &request{
		raw:  []byte("set k 0 0 2048\r\n"),
		body: make([]byte, _writevBodyThreshold),
		tail: []byte("\r\n"),
	}
	noError(t, req.write(cn))
	equal(t, 0, int(wc.n.Load()))
	greater(t, cn.wr.Buffered(), 0)
	noError(t, cn.Flush())
	equal(t, 1, int(wc.n.Load()))
}

func TestRequestWritePipelineWrappedConnStaysBuffered(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	wc := &writeCountConn{Conn: c1}
	cn := &conn{raw: wc, wr: bufio.NewWriterSize(wc, _connWriteBufferSize)}
	small := &request{raw: []byte("get k\r\n")}
	large := &request{
		raw:  []byte("set k 0 0 16384\r\n"),
		body: make([]byte, _connWriteBufferSize),
		tail: []byte("\r\n"),
	}
	expected := make([]byte, 0, len(small.raw)+len(large.raw)+len(large.body)+len(large.tail))
	expected = append(expected, small.raw...)
	expected = append(expected, large.raw...)
	expected = append(expected, large.body...)
	expected = append(expected, large.tail...)
	received := make(chan []byte, 1)
	go func() {
		got := make([]byte, len(expected))
		_, _ = io.ReadFull(c2, got)
		received <- got
	}()

	noError(t, small.writePipeline(cn))
	greater(t, cn.wr.Buffered(), 0)
	noError(t, large.writePipeline(cn))
	greater(t, cn.wr.Buffered(), 0)
	noError(t, cn.Flush())
	greater(t, int(wc.n.Load()), 1)
	equal(t, expected, <-received)
}

func TestConnDirectWritesRejectBufferedData(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() { _ = c1.Close(); _ = c2.Close() })
	raw := &writeCountConn{Conn: c1}
	cn := &conn{raw: raw, wr: bufio.NewWriter(raw)}
	_, err := cn.Write([]byte("first"))
	noError(t, err)
	reqs := []*request{{raw: []byte("second")}}
	var emptyBody []byte
	isErrorIs(t, cn.writeLargeBody(reqs[0].raw, emptyBody, nil), errBufferedWrite)
	n, err := cn.writePipelineBatch(reqs)
	isErrorIs(t, err, errBufferedWrite)
	equal(t, int64(0), n)
	n, err = cn.writeTLSBatch(reqs, 6)
	isErrorIs(t, err, errBufferedWrite)
	equal(t, int64(0), n)
	equal(t, int32(0), raw.n.Load())
	equal(t, 5, cn.wr.Buffered())
}

type rejectDeadlineResetConn struct{ net.Conn }

func (c rejectDeadlineResetConn) SetDeadline(time.Time) error { return io.ErrClosedPipe }

type deadlineFailureConn struct {
	net.Conn

	wrote, closed bool
}

func (*deadlineFailureConn) SetDeadline(time.Time) error      { return io.ErrClosedPipe }
func (*deadlineFailureConn) SetWriteDeadline(time.Time) error { return io.ErrClosedPipe }

func (c *deadlineFailureConn) Write([]byte) (int, error) {
	c.wrote = true
	return 0, io.ErrUnexpectedEOF
}

func (c *deadlineFailureConn) Close() error {
	c.closed = true
	return nil
}

func TestConnCloseSkipsQuitWithoutDeadline(t *testing.T) {
	raw := &deadlineFailureConn{}
	cn := &conn{raw: raw, network: "tcp"}
	noError(t, cn.Close())
	isFalse(t, raw.wrote)
	isTrue(t, raw.closed)
}

func TestConnPoolReturnRejectsUnsafeSocket(t *testing.T) {
	payload := []byte("sensitive")
	for _, state := range []string{"buffered read", "buffered write", "closed", "deadline reset failure"} {
		t.Run(state, func(t *testing.T) {
			c1, c2 := net.Pipe()
			t.Cleanup(func() { _ = c1.Close(); _ = c2.Close() })
			pool := newSingleTestConnPool()
			t.Cleanup(func() { _ = pool.closePool() })
			raw := &writeCountConn{Conn: c1}
			cn := &conn{raw: raw, pool: pool, wr: bufio.NewWriter(raw)}
			pool.open.Add(1)
			isTrue(t, pool.trackConn(cn))
			buf := cn.wr.AvailableBuffer()
			switch state {
			case "buffered read":
				cn.rr = bufio.NewReader(strings.NewReader("trailing"))
				_, err := cn.rr.Peek(1)
				noError(t, err)
			case "buffered write":
				_, err := cn.Write(payload)
				noError(t, err)
				greater(t, cn.wr.Buffered(), 0)
			case "closed":
				noError(t, cn.closeSilent())
			case "deadline reset failure":
				cn.raw = rejectDeadlineResetConn{raw}
			}
			// Direct put (used by warmup) must enforce the same checks as release.
			noError(t, pool.put(cn))
			isTrue(t, cn.isClosed())
			equal(t, 0, pool.stats().IdleConns)
			equal(t, 0, pool.stats().TotalConns)
			equal(t, 0, len(pool.sockets))
			equal(t, int32(0), raw.n.Load())
			equal(t, make([]byte, cap(buf)), buf[:cap(buf)])
		})
	}
}

func TestTLSWriteBufferWipesOwnedBytes(t *testing.T) {
	for _, capacity := range []int{64, _maxTLSCoalesceBytes + 1} {
		buf := make([]byte, 0, capacity)
		buf = append(buf, "sensitive"...)
		box := buf
		putTLSWriteBuffer(&box)
		equal(t, make([]byte, len(buf)), buf)
	}
}

func TestTLSWriteBatchDoesNotWipeBorrowedFrame(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() { _ = c1.Close() })
	noError(t, c2.Close())
	cn := &conn{raw: c1}
	req := &request{raw: []byte("set k 0 0 5\r\n"), body: []byte("value"), tail: []byte("\r\n")}
	_, err := cn.writeTLSBatch([]*request{req}, requestWireSize(req))
	isErrorIs(t, err, io.ErrClosedPipe)
	equal(t, []byte("set k 0 0 5\r\n"), req.raw)
	equal(t, []byte("value"), req.body)
	equal(t, []byte("\r\n"), req.tail)
}

func TestConnWritePipelineBatch(t *testing.T) {
	ln := mustListen(t, _fixtureTCP, _fixtureListenAddr)
	t.Cleanup(func() { _ = ln.Close() })
	raw, err := net.Dial("tcp", ln.Addr().String())
	noError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	server, err := ln.Accept()
	noError(t, err)
	t.Cleanup(func() { _ = server.Close() })

	cn := &conn{raw: raw, wr: bufio.NewWriterSize(raw, _connWriteBufferSize)}
	isTrue(t, cn.supportsPipelineWritev())
	reqs := []*request{
		{raw: []byte("set a 0 0 1\r\n"), body: []byte("1"), tail: []byte("\r\n")},
		{raw: []byte("set b 0 0 1\r\n"), body: []byte("2"), tail: []byte("\r\n")},
	}
	expected := []byte("set a 0 0 1\r\n1\r\nset b 0 0 1\r\n2\r\n")
	received := make(chan []byte, 1)
	go func() {
		got := make([]byte, len(expected))
		_, _ = io.ReadFull(server, got)
		received <- got
	}()

	n, err := cn.writePipelineBatch(reqs)
	noError(t, err)
	equal(t, int64(len(expected)), n)
	equal(t, expected, <-received)
	greater(t, cap(cn.batchIOV), 0)
}
