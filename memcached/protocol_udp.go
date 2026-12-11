package memcached

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

const (
	_udpHeaderSize  = 8
	_maxUDPDatagram = 65507

	_maxUDPFragments        = 65535
	_udpFragmentPayloadSize = 1392
	_udpPooledBuf           = 8 << 10
	_udpMaxPooled           = 1 << 16
	// Bound assembly by a full reply at memcached's nominal fragment size.
	_maxUDPAssemblyBytes = _maxUDPFragments * _udpFragmentPayloadSize
	_udpAssemblyOverhead = 4 << 10
	// Allow for a 250-byte key, decimal flags, length, CAS, and delimiters.
	_udpValueOverhead = 320
)

// Process-wide UDP request-id space (memcached UDP header is 16-bit).
// Shared deliberately across Client instances so concurrent clients do not
// collide on the same local port/socket path; not per-Client mutable state.
var (
	_udpRequestMu    sync.Mutex // publishes the epoch before any wrapped ID can escape
	_udpRequestID    atomic.Uint32
	_udpRequestEpoch atomic.Uint64
	_udpSeedOnce     sync.Once
	_udpBufPool      = sync.Pool{New: func() any {
		b := make([]byte, 0, _udpPooledBuf)
		return &b
	}}
)

// seedUDPRequestID seeds the UDP request-id counter from crypto/rand.
// CompareAndSwap keeps an explicit test Store (e.g. wrap-around setup) intact
// when seed runs on the first reserveUDPRequestID call after that Store.
func seedUDPRequestID() {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return
	}
	start := binary.BigEndian.Uint16(b[:])
	if start == 0 {
		start = 1
	}
	_udpRequestID.CompareAndSwap(0, uint32(start))
}

func takeUDPBuf() *[]byte {
	p, ok := _udpBufPool.Get().(*[]byte)
	if !ok || p == nil {
		b := make([]byte, 0, _udpPooledBuf)
		p = &b
	}
	*p = (*p)[:0]
	return p
}

func putUDPBuf(p *[]byte) {
	if p == nil {
		return
	}
	clear(*p)
	if cap(*p) > _udpMaxPooled {
		return
	}
	*p = (*p)[:0]
	_udpBufPool.Put(p)
}

// Local UDP failures happen before any write and are not evidence of node failure.
var (
	errUDPLocal      = errors.New("udp local pre-send failure")
	errUDPGeneration = fmt.Errorf("udp request generation changed: %w", errUDPLocal)
)

// reserveUDPRequestID returns a non-zero ID reserved for the checked-out socket.
// Zero means the socket must be rotated: a wrap publishes the new generation
// without reserving any ID for a request that must give up its checkout.
func reserveUDPRequestID(epoch uint64) uint16 {
	_udpSeedOnce.Do(seedUDPRequestID)
	_udpRequestMu.Lock()
	defer _udpRequestMu.Unlock()
	if epoch != _udpRequestEpoch.Load() {
		return 0
	}
	id := uint16((_udpRequestID.Load() + 1) & 0xffff)
	if id == 0 {
		_udpRequestEpoch.Add(1)
	}
	_udpRequestID.Store(uint32(id))
	return id
}

// udpAssemblyBudget allows one value by default and one per key for retrieval.
// Clamp before adding or multiplying so extreme inputs fit even on 32-bit hosts.
func udpAssemblyBudget(maxValue, keys int) int {
	const available = _maxUDPAssemblyBytes - _udpAssemblyOverhead
	perKey := min(clampValueLimit(maxValue), available) + _udpValueOverhead
	keys = max(keys, 1)
	if keys > available/perKey {
		return _maxUDPAssemblyBytes
	}
	return _udpAssemblyOverhead + keys*perKey
}

// udpFragmentCap returns how many nominal fragments the byte budget permits.
func udpFragmentCap(budget int) int {
	budget = min(max(budget, 1), _maxUDPAssemblyBytes)
	return 1 + (budget-1)/_udpFragmentPayloadSize
}

// udpDatagramSize checks the single-datagram request budget before summing lengths.
func udpDatagramSize(raw, body, tail int) (int, error) {
	remaining := _maxUDPDatagram - _udpHeaderSize
	for _, n := range [...]int{raw, body, tail} {
		if n < 0 || n > remaining {
			return 0, fmt.Errorf("udp request exceeds single-datagram budget: %w", ErrNotSupported)
		}
		remaining -= n
	}
	return _maxUDPDatagram - remaining, nil
}

// isUDPNetwork reports whether network is udp, udp4, or udp6.
func isUDPNetwork(network string) bool {
	return network == "udp" || network == "udp4" || network == "udp6"
}

// udpRequestAllowed rejects commands that are unsafe on UDP.
func udpRequestAllowed(req *request) error {
	if req == nil {
		return fmt.Errorf("udp: %w", ErrNotSupported)
	}
	if _, err := udpDatagramSize(len(req.raw), len(req.body), len(req.tail)); err != nil {
		return err
	}
	if len(req.body) != 0 || len(req.tail) != 0 {
		return fmt.Errorf("udp read request must not have a body or tail: %w", ErrNotSupported)
	}
	switch {
	case bytes.Equal(req.cmd, _GetBytes), bytes.Equal(req.cmd, _GetsBytes),
		bytes.Equal(req.cmd, _VersionCmdBytes), bytes.Equal(req.cmd, _MeBytes):
		return udpSingleLineAllowed(req.raw, req.cmd)
	case bytes.Equal(req.cmd, _MgBytes), bytes.Equal(req.cmd, _MnBytes):
		return udpMetaRawAllowed(req.raw)
	default:
		return fmt.Errorf("unsupported udp command: %w", ErrNotSupported)
	}
}

// udpSingleLineAllowed checks the frame itself instead of trusting retry metadata.
func udpSingleLineAllowed(raw, cmd []byte) error {
	line, ok := bytes.CutSuffix(raw, _CRLFBytes)
	verb, _, _ := bytes.Cut(line, _SpaceBytes)
	if !ok || !bytes.Equal(verb, cmd) {
		return fmt.Errorf("udp command does not match request frame: %w", ErrNotSupported)
	}
	for _, c := range line[len(verb):] {
		if c < ' ' || c == 0x7f {
			return fmt.Errorf("invalid udp request framing: %w", ErrNotSupported)
		}
	}
	return nil
}

// udpMetaRawAllowed rejects meta lines other than mn, me, or side-effect-free mg.
func udpMetaRawAllowed(raw []byte) error {
	for len(raw) > 0 {
		line := raw
		raw = nil
		if i := bytes.IndexByte(line, '\n'); i >= 0 {
			raw = line[i+1:]
			line = line[:i]
		}
		if n := len(line); n > 0 && line[n-1] == '\r' {
			line = line[:n-1]
		}
		cmd, rest := nextASCIIToken(line)
		if len(cmd) == 0 {
			continue
		}
		switch {
		case bytes.Equal(cmd, _MnBytes), bytes.Equal(cmd, _MeBytes):
			continue
		case bytes.Equal(cmd, _MgBytes):
			if mgRestHasSideEffect(rest) {
				return fmt.Errorf("udp meta side-effect: %w", ErrNotSupported)
			}
		default:
			return fmt.Errorf("unsupported udp meta command: %w", ErrNotSupported)
		}
	}
	return nil
}

func nextASCIIToken(line []byte) (token, rest []byte) {
	i := 0
	for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
		i++
	}
	j := i
	for j < len(line) && line[j] != ' ' && line[j] != '\t' {
		j++
	}
	return line[i:j], line[j:]
}

// mgRestHasSideEffect reports whether mg flags after the verb include N, R, T, or E.
func mgRestHasSideEffect(rest []byte) bool {
	_, rest = nextASCIIToken(rest)
	for {
		var flag []byte
		flag, rest = nextASCIIToken(rest)
		if len(flag) == 0 {
			return false
		}
		switch flag[0] {
		case 'N', 'R', 'T', 'E':
			return true
		}
	}
}

// idempotentReadCommand reports whether cmd is a UDP-safe read.
func idempotentReadCommand(cmd []byte) bool {
	return bytes.Equal(cmd, _GetBytes) ||
		bytes.Equal(cmd, _GetsBytes) ||
		bytes.Equal(cmd, _VersionCmdBytes) ||
		bytes.Equal(cmd, _MgBytes) ||
		bytes.Equal(cmd, _MnBytes) ||
		bytes.Equal(cmd, _MeBytes)
}

// sendUDP writes one 8-byte framed datagram (protocol.txt UDP section).
func (req *request) sendUDP(rr wireConn) error {
	need, err := udpDatagramSize(len(req.raw), len(req.body), len(req.tail))
	if err != nil {
		return err
	}
	if c, ok := rr.(*conn); ok {
		if c.isClosed() {
			return fmt.Errorf("%w: %w", errUDPLocal, errConnClosed)
		}
		buf := c.udpOut
		if req.udpEpoch != c.udpEpoch || udpConnEpochStale(c) {
			return errUDPGeneration
		}
		// Preserve increasing IDs on this socket. The epoch check above also
		// rejects an overtaken ID on a fresh socket with no last ID to compare.
		if len(buf) >= _udpHeaderSize && req.udpReqID <= binary.BigEndian.Uint16(buf[:2]) {
			return fmt.Errorf("udp request ID out of order on socket: %w", errUDPLocal)
		}
		if cap(buf) < need {
			buf = make([]byte, need)
		}
		buf = buf[:need]
		c.udpOut = buf
		fillUDPDatagram(buf, req)
		n, err := c.raw.Write(buf)
		// The header retains the last request ID for this socket's ordering check.
		clear(buf[_udpHeaderSize:])
		if err == nil && n != len(buf) {
			return io.ErrShortWrite
		}
		return err
	}
	box := takeUDPBuf()
	defer putUDPBuf(box)
	if cap(*box) < need {
		*box = make([]byte, need)
	}
	*box = (*box)[:need]
	fillUDPDatagram(*box, req)
	if _, err := rr.Write(*box); err != nil {
		return err
	}
	return rr.Flush()
}

func fillUDPDatagram(buf []byte, req *request) {
	binary.BigEndian.PutUint16(buf[0:2], req.udpReqID)
	binary.BigEndian.PutUint16(buf[2:4], 0)
	binary.BigEndian.PutUint16(buf[4:6], 1)
	buf[6] = 0
	buf[7] = 0
	off := _udpHeaderSize
	off += copy(buf[off:], req.raw)
	off += copy(buf[off:], req.body)
	copy(buf[off:], req.tail)
}
