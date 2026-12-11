package memcached

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

type protocolReader interface {
	readLine(delim byte) ([]byte, error)
	readExact(n int) ([]byte, error)
}

// payloadReader is an in-memory protocolReader for tests.
type payloadReader struct {
	r *bufio.Reader
}

var (
	_ protocolReader        = (*payloadReader)(nil)
	_ protocolReader        = (*byteFrame)(nil)
	_ protocolReader        = wireProtocolReader{}
	_ sliceReader           = (*payloadReader)(nil)
	_ sliceReader           = (*byteFrame)(nil)
	_ framedValueIntoReader = (*payloadReader)(nil)
	_ framedValueIntoReader = (*byteFrame)(nil)
)

// newPayloadReader wraps payload for line and exact reads.
func newPayloadReader(payload []byte) *payloadReader {
	return &payloadReader{r: bufio.NewReader(bytes.NewReader(payload))}
}

// readLine reads through the next delim, subject to the protocol line limit.
func (p *payloadReader) readLine(delim byte) ([]byte, error) {
	return readLimitedLine(p.r, delim, _protocolLineLimit)
}

// readSlice returns a line that is only valid until the next read.
func (p *payloadReader) readSlice(delim byte) ([]byte, error) {
	line, err := p.r.ReadSlice(delim)
	if errors.Is(err, bufio.ErrBufferFull) {
		return readLimitedLineContinue(p.r, delim, _protocolLineLimit, line)
	}
	if len(line) > _protocolLineLimit {
		return nil, fmt.Errorf("protocol line too long: %w", ErrMalformedResponse)
	}
	return line, err
}

// readExact reads exactly n bytes.
func (p *payloadReader) readExact(n int) ([]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("negative read: %w", ErrMalformedResponse)
	}
	if n == 0 {
		return nil, nil
	}
	scratch := getSizedBytes(n)
	buf := scratch[:n]
	if err := readFullFast(p.r, buf); err != nil {
		releaseBytes(scratch)
		return nil, err
	}
	return buf, nil
}

func (p *payloadReader) readFramedValueInto(dst []byte) error {
	return readFramedValueIntoFrom(p.r, dst)
}

func (p *payloadReader) buffered() int {
	if p == nil || p.r == nil {
		return 0
	}
	return p.r.Buffered()
}

// byteFrame is an in-memory protocolReader over an assembled UDP payload.
// Lines from readSlice are views into buf and are only valid until release.
type byteFrame struct {
	buf []byte
	off int
}

func (f *byteFrame) readLine(delim byte) ([]byte, error) {
	line, err := f.readSlice(delim)
	if err != nil {
		if len(line) == 0 {
			return nil, err
		}
		return bytes.Clone(line), err
	}
	return bytes.Clone(line), nil
}

func (f *byteFrame) readSlice(delim byte) ([]byte, error) {
	if f.off >= len(f.buf) {
		return nil, io.EOF
	}
	i := bytes.IndexByte(f.buf[f.off:], delim)
	if i < 0 {
		line := f.buf[f.off:]
		f.off = len(f.buf)
		return line, io.EOF
	}
	end := f.off + i + 1
	line := f.buf[f.off:end]
	f.off = end
	return line, nil
}

func (f *byteFrame) readExact(n int) ([]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("negative read: %w", ErrMalformedResponse)
	}
	if n > f.buffered() {
		return nil, io.ErrUnexpectedEOF
	}
	if n == 0 {
		return nil, nil
	}
	end := f.off + n
	out := getSizedBytes(n)[:n]
	copy(out, f.buf[f.off:end])
	f.off = end
	return out, nil
}

func (f *byteFrame) readFramedValueInto(dst []byte) error {
	value, err := f.readValueView(len(dst))
	if err != nil {
		return err
	}
	copy(dst, value)
	return nil
}

// readValueView validates the complete frame before any destination allocation.
func (f *byteFrame) readValueView(n int) ([]byte, error) {
	need, err := framedValueSize(n)
	if err != nil {
		return nil, err
	}
	if need > f.buffered() {
		return nil, io.ErrUnexpectedEOF
	}
	end := f.off + need
	block := f.buf[f.off:end]
	f.off = end
	if !bytes.HasSuffix(block, _CRLFBytes) {
		return nil, fmt.Errorf("data block length mismatch: %w", ErrMalformedResponse)
	}
	return block[:n], nil
}

func (f *byteFrame) buffered() int {
	if f == nil {
		return 0
	}
	n := len(f.buf) - f.off
	if n < 0 {
		return 0
	}
	return n
}

type wireProtocolReader struct{ c wireConn }

func (w wireProtocolReader) readLine(delim byte) ([]byte, error) {
	return w.c.readLine(delim)
}

func (w wireProtocolReader) readExact(n int) ([]byte, error) {
	return w.c.readExact(n)
}
