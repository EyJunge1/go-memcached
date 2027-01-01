package memcached

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"
)

func (c *conn) Write(p []byte) (n int, err error) {
	if c.isClosed() {
		return 0, errConnClosed
	}
	if c.wr == nil {
		return c.raw.Write(p)
	}

	// Write may fill and flush the buffer internally, even on failure.
	end := c.wr.Buffered() + min(len(p), c.wr.Available())
	c.writeHighWater = max(c.writeHighWater, end)
	return c.wr.Write(p)
}

// Flush implements flushing the write buffer to the socket.
func (c *conn) Flush() error {
	if c.isClosed() {
		return errConnClosed
	}
	if c.wr == nil {
		return nil
	}
	return c.wr.Flush()
}

var errBufferedWrite = errors.New("connection writer has pending bytes")

// checkDirectWrite prevents socket writes from overtaking buffered data.
func (c *conn) checkDirectWrite() error {
	if c.isClosed() {
		return errConnClosed
	}
	if c.wr == nil {
		return nil
	}
	if c.wr.Buffered() != 0 {
		return errBufferedWrite
	}
	return c.wr.Flush() // An empty writer can still have a sticky write error.
}

// clearWriteBuffer requires exclusive ownership of the writer. Closing the
// socket itself can happen during I/O and must not mutate the bufio buffer.
func (c *conn) clearWriteBuffer() {
	if c.wr != nil {
		c.wr.Reset(c.raw)
		buf := c.wr.AvailableBuffer()
		clear(buf[:c.writeHighWater])
		c.writeHighWater = 0
	}
}

// writeLargeBody writes header, body, and tail with writev so the payload
// is not copied through bufio. Caller must have an empty writer.
// iovBuf is the stable backing store: Buffers.WriteTo consume() advances
// the slice start and would otherwise drop cap to 0 (alloc per call).
func (c *conn) writeLargeBody(raw, body, tail []byte) error {
	if err := c.checkDirectWrite(); err != nil {
		return err
	}
	n := 2
	c.iovBuf[0] = raw
	c.iovBuf[1] = body
	if len(tail) > 0 {
		c.iovBuf[2] = tail
		n = 3
	}
	c.iov = c.iovBuf[:n]
	_, err := c.iov.WriteTo(c.raw)
	c.iovBuf = [3][]byte{}
	c.iov = c.iovBuf[:0]
	return err
}

// supportsPipelineWritev reports whether net.Buffers can use the concrete
// socket's vectored-write implementation. Wrapped sockets such as tls.Conn
// deliberately stay on the buffered path.
func (c *conn) supportsPipelineWritev() bool {
	switch c.raw.(type) {
	case *net.TCPConn, *net.UnixConn:
		return true
	default:
		return false
	}
}

func (c *conn) isTLS() bool {
	_, ok := c.raw.(*tls.Conn)
	return ok
}

// writeTLSBatch coalesces medium frames into one tls.Conn.Write. The bounded
// copy avoids tiny records without copying very large values. The returned
// count is an upper bound on the plaintext bytes that may have been sent.
func (c *conn) writeTLSBatch(reqs []*request, total int) (int64, error) {
	if err := c.checkDirectWrite(); err != nil {
		return 0, err
	}
	box := takeTLSWriteBuffer(total)
	defer putTLSWriteBuffer(box)
	for _, req := range reqs {
		*box = append(*box, req.raw...)
		*box = append(*box, req.body...)
		*box = append(*box, req.tail...)
	}
	written := 0
	for written < len(*box) {
		n, err := c.raw.Write((*box)[written:])
		written += n
		if err != nil {
			// TLS can omit a failed record from n even if the underlying
			// transport accepted it in full. Without a guaranteed bound on
			// the unreported plaintext, treat the whole batch as touched.
			return int64(len(*box)), err
		}
		if n == 0 {
			return int64(len(*box)), io.ErrShortWrite
		}
	}
	return int64(written), nil
}

// writePipelineBatch emits several frames with one vectored socket write
// sequence. The caller must have an empty buffered writer.
func (c *conn) writePipelineBatch(reqs []*request) (int64, error) {
	if err := c.checkDirectWrite(); err != nil {
		return 0, err
	}
	parts := 0
	for _, req := range reqs {
		parts++
		if len(req.body) > 0 {
			parts++
		}
		if len(req.tail) > 0 {
			parts++
		}
	}
	if cap(c.batchIOV) < parts {
		c.batchIOV = make(net.Buffers, 0, parts)
	}
	bufs := c.batchIOV[:0]
	for _, req := range reqs {
		bufs = append(bufs, req.raw)
		if len(req.body) > 0 {
			bufs = append(bufs, req.body)
		}
		if len(req.tail) > 0 {
			bufs = append(bufs, req.tail)
		}
	}
	c.iov = bufs
	n, err := c.iov.WriteTo(c.raw)
	for i := range bufs {
		bufs[i] = nil
	}
	c.batchIOV = bufs[:0]
	if cap(bufs) > 1024 {
		c.batchIOV = nil
	}
	c.iov = c.iovBuf[:0]
	return n, err
}

// Close implements io.Closer on the buffered socket.
func (c *conn) Close() error {
	return c.shutdown(true /* quit */)
}

// closeSilent aborts the socket without sending quit or TLS close_notify.
func (c *conn) closeSilent() error {
	return c.shutdown(false /* quit */)
}

func (c *conn) shutdown(quit bool) error {
	// A custom socket may synchronously reenter Client.Close. Only the
	// first caller owns shutdown; subsequent callers must not wait for it.
	if !c.closed.CompareAndSwap(_stateOpen, _stateClosed) {
		return nil
	}

	if !quit {
		return abortSocket(c.raw)
	}
	if !isUDPNetwork(c.network) {
		// Never risk an unbounded write for an optional quit message.
		deadline := resolveClock(c.now)().Add(100 * time.Millisecond)
		if err := c.raw.SetWriteDeadline(deadline); err == nil {
			_, _ = c.raw.Write(_QuitCRLFBytes)
		}
	}

	return c.raw.Close()
}

// abortSocket bypasses TLS close_notify, which can block on a peer that stops reading.
func abortSocket(raw net.Conn) error {
	for {
		tc, ok := raw.(*tls.Conn)
		if !ok {
			return raw.Close()
		}
		raw = tc.NetConn()
	}
}

// expired reports the remaining lifetime, or the conn age if since is zero.
func (c *conn) expired(since time.Time) (time.Duration, bool) {
	if since.IsZero() {
		return resolveClock(c.now)().Sub(c.createdAt), false
	}
	remaining := c.createdAt.Sub(since)
	if remaining <= 0 {
		return 0, true
	}
	return remaining, false
}

// idle reports remaining idle time and whether returnedAt is before since.
func (c *conn) idle(since time.Time) (time.Duration, bool) {
	if since.IsZero() {
		return c.returnedAt.Sub(since), false
	}

	ok := c.returnedAt.Before(since)
	if ok {
		return 0, true
	}

	return c.returnedAt.Sub(since), false
}

// release returns ownership to the pool, or closes an unpooled checkout.
func (c *conn) release() error {
	if p := c.pool; p != nil {
		return p.put(c)
	}
	c.clearWriteBuffer()
	return c.closeSilent()
}

func takeTLSWriteBuffer(n int) *[]byte {
	box, ok := _tlsWriteBufferPool.Get().(*[]byte)
	if !ok || box == nil {
		buf := make([]byte, 0, 64<<10)
		box = &buf
	}
	*box = (*box)[:0]
	if cap(*box) < n {
		*box = make([]byte, 0, n)
	}
	return box
}

func putTLSWriteBuffer(box *[]byte) {
	if box == nil {
		return
	}
	clear(*box)
	if cap(*box) > _maxTLSCoalesceBytes {
		return
	}
	*box = (*box)[:0]
	_tlsWriteBufferPool.Put(box)
}

func requestWireSize(req *request) int {
	return len(req.raw) + len(req.body) + len(req.tail)
}
