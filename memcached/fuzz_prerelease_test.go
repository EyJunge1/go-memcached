package memcached

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

// Keep allocations bounded even when fuzzing declared lengths without bodies.
const _fuzzFrameValueLimit = 1024

func FuzzReadRetrievalFrame(f *testing.F) {
	for _, seed := range []string{
		"", "END\r\n", "SERVER_ERROR out of memory\r\n",
		"VALUE k 0 1\r\nx\r\nEND\r\n",
		"VALUE  k  0  1\r\nx\r\nEND\r\n",
		"VALUE k  7 3  42\r\na\x00b\r\nEND\r\n",
		"VALUE k 4294967295 0\r\n\r\nEND\r\n",
		"VALUE k 7 3 42\r\na\x00b\r\nEND\r\n",
		"VALUE k 0 1\r\nx\r\nEND\r\nEND\r\n",
		"VALUE k 0 3\r\nab\r\nEND\r\n",
		"VALUE k 7 1\r\nx\r\n",
		"VALUE k 0 1\r\na\r\nVALUE k 0 1\r\nb\r\nEND\r\n",
		"VALUE other 0 0\r\n\r\nEND\r\n",
		"VALUE k 4294967296 0\r\n\r\nEND\r\n",
		"VALUE k 0 18446744073709551616\r\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		keys := [][]byte{{'k'}}
		header, body, terminated := bytes.Cut(payload, []byte{'\n'})
		for _, withCAS := range []bool{false, true} {
			dst := make([]GetResult, 1)
			resp := buildRetrievalResponse(keys, nil, dst, withCAS)
			resp.maxValueBytes = _fuzzFrameValueLimit
			err := resp.readRetrieval(newPayloadReader(payload))
			resp.release()
			got := dst[0]
			if err != nil || !got.Found {
				if got.Found || len(got.Value) != 0 || got.Flags != 0 || got.CAS != 0 {
					t.Fatalf("retrieval retained result on miss or error (%v): %+v", err, got)
				}
				if err == nil &&
					(!terminated || !bytes.Equal(bytes.TrimSpace(header), _EndBytes)) {
					t.Fatal("miss without END")
				}
				continue
			}
			fields := bytes.Fields(header)
			if !terminated || len(fields) < 2 || !bytes.Equal(fields[0], _ValueBytes) ||
				!bytes.Equal(fields[1], keys[0]) {
				t.Fatal("hit without matching VALUE header")
			}
			n := len(got.Value)
			if n > _fuzzFrameValueLimit || len(body) < n+2 || !bytes.Equal(body[:n], got.Value) ||
				string(body[n:n+2]) != "\r\n" || (!withCAS && got.CAS != 0) {
				t.Fatalf("inconsistent hit (withCAS=%t): %+v", withCAS, got)
			}
		}
	})
}

func FuzzMetaPipelineFrames(f *testing.F) {
	for _, seed := range []string{
		"MN\r\n", "HD O0\r\nMN\r\n", "EN O0\r\nMN\r\n",
		"VA 1 O0\r\nx\r\nMN\r\n", "VA 0 O1\r\n\r\nHD O0\r\nMN\r\n",
		"VA 3 O1\r\na\x00b\r\nEN O0\r\nMN\r\n",
		"HD O0\r\nHD O0\r\nMN\r\n", "HD O999\r\nMN\r\n",
		"HD O0 Qevil\r\nMN\r\n", "HD O0 O1\r\nMN\r\n", "HD\r\nMN\r\n",
		"VA 1 O0\r\nx\r\n", "VA 2 O0\r\nx\r\nMN\r\n",
		"VA 4294967296 O0\r\nMN\r\n", "HD O1\r\nSERVER_ERROR failed\r\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		ops := []preparedMetaOp{
			{idx: 0, hasGet: true, getFlags: metaGetFlags{Oset: true}, hasTok: true, tok: "0"},
			{idx: 1, hasGet: true, getFlags: metaGetFlags{Oset: true}, hasTok: true, tok: "1"},
		}
		index, err := buildMetaPipelineIndex(ops)
		if err != nil {
			t.Fatal(err)
		}
		dst := make([]MetaResult, len(ops))
		resp := buildQuietBarrierResponse()
		defer resp.release()
		resp.maxValueBytes = _fuzzFrameValueLimit
		resp.metaPipeDst = dst
		resp.metaPipeGroup = ops
		resp.metaPipeIndex = index
		resetMetaPipeSeen(resp, len(ops))
		err = resp.read2(newPayloadReader(payload), true)
		if err != nil {
			invalidateMetaPipelineDest(nil, dst, ops)
		}
		for i, got := range dst {
			if err != nil || !metaPipeOpaqueSeen(resp, i) {
				if got.Status != 0 || len(got.Item.Value) != 0 || len(got.Item.Opaque) != 0 ||
					got.TransportErr() != nil {
					t.Fatalf("failed or unseen slot %d retained result: %+v", i, got)
				}
				continue
			}
			if got.Status == 0 || string(got.Item.Opaque) != ops[i].tok ||
				len(got.Item.Value) > _fuzzFrameValueLimit ||
				(got.Status != MetaStatusVA && len(got.Item.Value) != 0) {
				t.Fatalf("inconsistent meta slot %d: %+v", i, got)
			}
		}
	})
}

func FuzzAssembleUDPPayload(f *testing.F) {
	const maxFragments, maxBytes = 8, 64
	const requestID = 3
	const firstSeq, secondSeq = 0, 1
	const invalidTotal, single, pair, triple = 0, 1, 2, 3
	const ownPayload = true
	mk := func(id, seq, total uint16, payload []byte) []byte {
		h := make([]byte, _udpHeaderSize+len(payload))
		binary.BigEndian.PutUint16(h, id)
		binary.BigEndian.PutUint16(h[2:], seq)
		binary.BigEndian.PutUint16(h[4:], total)
		copy(h[_udpHeaderSize:], payload)
		return h
	}
	f.Add(mk(requestID, firstSeq, single, []byte("END\r\n")))
	f.Add(mk(requestID, firstSeq, pair, []byte("A")))
	f.Add(mk(requestID, firstSeq, invalidTotal, nil))
	f.Add(mk(requestID, secondSeq, single, nil))
	f.Add(mk(requestID, firstSeq, maxFragments, nil))
	f.Add(mk(requestID, firstSeq, maxFragments+1, nil))
	f.Add(mk(requestID, firstSeq, single, make([]byte, maxBytes+1)))
	reserved := mk(requestID, firstSeq, single, nil)
	reserved[7] = 1
	f.Add(reserved)
	f.Add([]byte{0, requestID})
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte("ab"), maxBytes/2))
	f.Add(bytes.Repeat([]byte("a"), maxBytes+1))
	f.Fuzz(func(t *testing.T, dgram []byte) {
		check := func(want []byte, wantErr error, packets ...[]byte) {
			t.Helper()
			cn := &recordUDPConn{mockConn: newMockConn(), datagrams: packets}
			box, got, err := assembleUDPPayload(cn, requestID, maxFragments, maxBytes, ownPayload)
			defer putUDPBuf(box)
			if !errors.Is(err, wantErr) {
				t.Fatalf("UDP error = %v, want %v", err, wantErr)
			}
			if err != nil {
				if box != nil || got != nil {
					t.Fatal("UDP failure returned a buffer or payload")
				}
				return
			}
			if box == nil || len(got) > maxBytes || !bytes.Equal(got, want) ||
				!bytes.Equal(*box, want) {
				t.Fatalf("UDP reconstruction: got %x, want %x", got, want)
			}
		}

		// With only one datagram, even a valid multipart reply runs out of input.
		switch {
		case len(dgram) < 2 || binary.BigEndian.Uint16(dgram) != requestID:
			check(nil, io.EOF, dgram)
		case len(dgram) < _udpHeaderSize:
			check(nil, ErrMalformedResponse, dgram)
		default:
			seq, total := binary.BigEndian.Uint16(dgram[2:]), binary.BigEndian.Uint16(dgram[4:])
			switch {
			case seq >= total || binary.BigEndian.Uint16(dgram[6:]) != 0:
				check(nil, ErrMalformedResponse, dgram)
			case total > maxFragments || len(dgram)-_udpHeaderSize > maxBytes:
				check(nil, ErrNotSupported, dgram)
			case total != single:
				check(nil, io.EOF, dgram)
			default:
				check(dgram[_udpHeaderSize:], nil, dgram)
			}
		}

		payload := dgram[:min(len(dgram), 2*maxBytes)]
		cut := len(payload) / 2
		first := mk(requestID, firstSeq, pair, payload[:cut])
		second := mk(requestID, secondSeq, pair, payload[cut:])
		var wantErr error
		if len(payload) > maxBytes {
			wantErr = ErrNotSupported
		}
		check(payload, wantErr, first, second)
		check(payload, wantErr, mk(requestID+1, firstSeq, single, nil), second, second, first)
		check(nil, ErrMalformedResponse, first, mk(requestID, secondSeq, triple, nil))
		conflict := mk(requestID, firstSeq, pair, nil)
		if cut == 0 {
			conflict = append(conflict, 1)
		}
		check(nil, ErrMalformedResponse, first, conflict, second)
	})
}

func FuzzProtocolLine(f *testing.F) {
	const bufferSize = 1024
	for _, seed := range []string{"", "\n", "STORED\r\n", "STAT k v\r\nEND\r\n", "partial\r"} {
		f.Add([]byte(seed))
	}
	for _, n := range []int{bufferSize - 1, bufferSize, _protocolLineLimit - 1, _protocolLineLimit, _protocolLineLimit + 1} {
		line := bytes.Repeat([]byte{'A'}, n)
		f.Add(line)
		f.Add(append(line, '\n'))
	}
	f.Fuzz(func(t *testing.T, line []byte) {
		r := bufio.NewReaderSize(bytes.NewReader(line), bufferSize)
		got, err := readLimitedLine(r, '\n', _protocolLineLimit)
		end := bytes.IndexByte(line, '\n') + 1
		want := line
		var wantErr error
		if end != 0 {
			want = line[:end]
		} else {
			wantErr = io.EOF
		}
		// A full final buffer exhausts the limit before ReadSlice can observe EOF.
		if len(want) > _protocolLineLimit || (end == 0 && len(want) == _protocolLineLimit) {
			want, wantErr = nil, ErrMalformedResponse
		}
		if !errors.Is(err, wantErr) || !bytes.Equal(got, want) {
			t.Fatalf(
				"line: got %d bytes, %v; want %d bytes, %v",
				len(got),
				err,
				len(want),
				wantErr,
			)
		}
	})
}
