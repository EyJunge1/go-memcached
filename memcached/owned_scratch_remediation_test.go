package memcached

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
)

func TestOwnedMetaKeyArenaDoesNotGrowAndWipesOnDrop(t *testing.T) {
	key := bytes.Repeat([]byte("k"), _maxKeySize)
	get := MetaGetValue()
	ops := make([]MetaOp, _maxMetaBatchBuffer/len(key)+1)
	for i := range ops {
		ops[i] = MetaOp{Key: key, Get: &get}
	}
	arena, err := takeMetaBatchKeyArena(nil, ops)
	if err != nil {
		t.Fatal(err)
	}
	arena = requirePtr(t, arena)
	backing := (*arena)[:cap(*arena)]
	for i, op := range ops {
		p, err := encodeMetaPipelineOpWithKeys(nil, op, i, arena)
		noError(t, err)
		putBuilderBox(p.lineBox)
		if &p.key[0] != &backing[i*len(key)] || cap(p.key) != len(key) {
			t.Fatalf("key %d escaped the reserved arena", i)
		}
	}
	putMetaBatchBuffer(arena) // Oversized, so the test still owns backing.
	assertOwnedScratchZero(t, backing)
	if !bytes.Equal(key, bytes.Repeat([]byte("k"), len(key))) {
		t.Fatal("arena cleanup changed borrowed key")
	}
}

func TestOwnedMetaKeyArenaPinnedBatchPreservesInputsAndResults(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	meta := c.On(Server{Address: srv.Addr()}).Meta()
	key, value := []byte("pinned-key"), []byte("borrowed-body")
	ops := []MetaOp{
		{Key: key, Body: value, Set: &MetaSetOpts{}},
		{Key: key, Get: &MetaGetOpts{Return: MetaGetReturn{Value: true, Key: true}}},
	}
	dst := make([]MetaResult, len(ops))
	noError(t, meta.Batch(t.Context(), ops, dst))
	equal(t, MetaStatusHD, dst[0].Status)
	equal(t, MetaStatusVA, dst[1].Status)
	equal(t, "pinned-key", string(key))
	equal(t, "borrowed-body", string(value))
	equal(t, "pinned-key", string(dst[1].Item.Key))
	equal(t, "borrowed-body", string(dst[1].Item.Value))
}

func TestOwnedWriterDiscardWipesPendingBytes(t *testing.T) {
	raw, peer := net.Pipe()
	defer func() { _ = peer.Close(); _ = raw.Close() }()
	cn := &conn{raw: raw, wr: bufio.NewWriterSize(raw, 64)}
	backing := cn.wr.AvailableBuffer()[:cn.wr.Size()]
	_, err := cn.Write([]byte("secret"))
	noError(t, err)
	p := newConnPool(_singleConnLimit, _singleConnLimit, _noConnLifetime, _noIdleTimeout, nil)
	p.open.Store(1)
	noError(t, p.discard(cn))
	assertOwnedScratchZero(t, backing)
	if cn.wr.Buffered() != 0 || p.open.Load() != 0 {
		t.Fatal("discard left buffered bytes or an open slot")
	}
}

type ownedScratchBlockingWriter struct {
	net.Conn
	inWrite chan []byte
	resume  chan struct{}
}

func (w *ownedScratchBlockingWriter) Write(b []byte) (int, error) {
	w.inWrite <- b
	<-w.resume
	return 0, net.ErrClosed
}

func TestOwnedWriterStreamCloseDoesNotWipeInFlightBytes(t *testing.T) {
	raw, peer := net.Pipe()
	defer func() { _ = peer.Close(); _ = raw.Close() }()
	w := &ownedScratchBlockingWriter{
		Conn:    raw,
		inWrite: make(chan []byte, 1),
		resume:  make(chan struct{}),
	}
	cn := &conn{raw: w, wr: bufio.NewWriterSize(w, 64)}
	p := newConnPool(_singleConnLimit, _singleConnLimit, _noConnLifetime, _noIdleTimeout, nil)
	p.open.Store(1)
	p.streamOpen = 1
	lease := &streamLease{wireConn: cn, pool: p}
	_, err := cn.Write([]byte("in flight"))
	noError(t, err)
	done := make(chan error, 1)
	go func() { done <- cn.Flush() }()
	defer func() {
		close(w.resume)
		isErrorIs(t, <-done, net.ErrClosed)
	}()
	inFlight := <-w.inWrite
	noError(t, lease.closeSilent())
	equal(t, "in flight", string(inFlight))
	equal(t, int32(0), p.open.Load())
	equal(t, 0, p.streamOpen)
}

type ownedScratchScriptConn struct {
	net.Conn
	replies  [][]byte
	readErr  error
	writeErr error
	writes   int
}

func (c *ownedScratchScriptConn) Read(dst []byte) (int, error) {
	if len(c.replies) == 0 {
		return 0, io.EOF
	}
	reply := c.replies[0]
	c.replies = c.replies[1:]
	return copy(dst, reply), c.readErr
}

func (c *ownedScratchScriptConn) Write(b []byte) (int, error) {
	c.writes++
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(b), nil
}

func TestOwnedWriterWipesAcrossImplicitFlush(t *testing.T) {
	first, second := []byte("secret"), []byte("123")
	for _, writeErr := range []error{nil, io.ErrUnexpectedEOF} {
		raw := &ownedScratchScriptConn{writeErr: writeErr}
		cn := &conn{raw: raw, wr: bufio.NewWriterSize(raw, 8)}
		backing := cn.wr.AvailableBuffer()[:cn.wr.Size()]
		_, err := cn.Write(first)
		noError(t, err)
		_, err = cn.Write(second)
		if !errors.Is(err, writeErr) {
			t.Fatalf("implicit flush: got %v, want %v", err, writeErr)
		}
		cn.clearWriteBuffer()
		assertOwnedScratchZero(t, backing)
		equal(t, 0, cn.writeHighWater)
	}
}

func TestOwnedWriterAuthWipesBeforeReuseOrClose(t *testing.T) {
	for _, tc := range []struct {
		name     string
		replies  [][]byte
		writeErr error
		wantErr  error
		writes   int
	}{
		{name: "success", replies: [][]byte{[]byte("STORED\r\n"), []byte("END\r\n")}, writes: 2},
		{name: "cleanup", replies: [][]byte{[]byte("STORED\r\n"), []byte("CLIENT_ERROR verify\r\n"), []byte("DELETED\r\n")}, wantErr: ErrClientError, writes: 3},
		{name: "failed flush", writeErr: io.ErrUnexpectedEOF, wantErr: ErrTransport, writes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, peer := net.Pipe()
			defer func() { _ = peer.Close(); _ = raw.Close() }()
			w := &ownedScratchScriptConn{Conn: raw, replies: tc.replies, writeErr: tc.writeErr}
			cn := &conn{raw: w, rr: bufio.NewReader(w), wr: bufio.NewWriter(w)}
			backing := cn.wr.AvailableBuffer()[:cn.wr.Size()]
			const password = "secret-that-outlasts-the-verify-line"
			const noTimeout = 0
			err := authHandshake(t.Context(), cn, "user", password, noTimeout, noTimeout)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("authHandshake = %v, want %v", err, tc.wantErr)
			}
			equal(t, tc.writes, w.writes)
			equal(t, tc.wantErr != nil, cn.isClosed())
			assertOwnedScratchZero(t, backing)
		})
	}
}

func TestOwnedUDPScratchWipesAfterCopyOrCheckout(t *testing.T) {
	const id = 23
	makeDatagram := func(id uint16, body string) []byte {
		d := make([]byte, _udpHeaderSize+len(body))
		binary.BigEndian.PutUint16(d, id)
		binary.BigEndian.PutUint16(d[4:], 1)
		copy(d[_udpHeaderSize:], body)
		return d
	}
	for _, mode := range []string{"copy", "put", "discard", "partial read error"} {
		t.Run(mode, func(t *testing.T) {
			raw, peer := net.Pipe()
			defer func() { _ = peer.Close(); _ = raw.Close() }()
			long := makeDatagram(id+1, "longer skipped payload")
			short := makeDatagram(id, "reply")
			w := &ownedScratchScriptConn{Conn: raw, replies: [][]byte{long, short}}
			if mode == "partial read error" {
				w.readErr = io.ErrUnexpectedEOF
			}
			backing := make([]byte, len(long))
			cn := &conn{
				raw:      w,
				network:  "udp",
				udpIn:    backing[:0],
				udpEpoch: _udpRequestEpoch.Load(),
			}
			box, payload, err := assembleUDPPayload(cn, id, 1, len(long), mode == "copy")
			if mode == "partial read error" {
				isErrorIs(t, err, io.ErrUnexpectedEOF)
				assertOwnedScratchZero(t, backing)
				return
			}
			noError(t, err)
			defer putUDPBuf(box)
			equal(t, "reply", string(payload))
			assertOwnedScratchZero(t, backing[len(short):])
			if mode != "copy" {
				p := newConnPool(
					_singleConnLimit,
					_singleConnLimit,
					_noConnLifetime,
					_noIdleTimeout,
					nil,
				)
				p.open.Store(1)
				defer p.closePool()
				if mode == "put" {
					noError(t, p.put(cn))
				} else {
					noError(t, p.discard(cn))
				}
			}
			assertOwnedScratchZero(t, backing)
			equal(t, "reply", string(short[_udpHeaderSize:]))
		})
	}
	borrowed := makeDatagram(id, "borrowed input")
	mock := &recordUDPConn{mockConn: newMockConn(), datagrams: [][]byte{borrowed}}
	box, _, err := assembleUDPPayload(mock, id, 1, _defaultUDPByteLimit, _ownUDPPayload)
	noError(t, err)
	putUDPBuf(box)
	equal(t, "borrowed input", string(borrowed[_udpHeaderSize:]))
}

func TestOwnedUDPAssemblyWipesReplacedBacking(t *testing.T) {
	old := []byte("old fragment")
	box := slices.Clip(old)
	next := []byte("new fragment")
	appendUDPFragment(&box, next)
	equal(t, "old fragmentnew fragment", string(box))
	assertOwnedScratchZero(t, old)
	equal(t, "new fragment", string(next))
}

func assertOwnedScratchZero(t *testing.T, data []byte) {
	t.Helper()
	for i, b := range data {
		if b != 0 {
			t.Fatalf("scratch byte %d was not wiped", i)
		}
	}
}
