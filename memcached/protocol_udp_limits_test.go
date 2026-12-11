package memcached

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"testing"
)

func udpLimitTestDatagram(id, seq, total uint16, payload []byte) []byte {
	d := make([]byte, _udpHeaderSize+len(payload))
	binary.BigEndian.PutUint16(d[:2], id)
	binary.BigEndian.PutUint16(d[2:4], seq)
	binary.BigEndian.PutUint16(d[4:6], total)
	copy(d[_udpHeaderSize:], payload)
	return d
}

func TestUDPDatagramSizeBoundaries(t *testing.T) {
	const raw = _maxUDPDatagram - _udpHeaderSize - 3
	n, err := udpDatagramSize(raw, 1, 2)
	noError(t, err)
	equal(t, _maxUDPDatagram, n)
	_, err = udpDatagramSize(raw, 2, 2)
	isErrorIs(t, err, ErrNotSupported)
	_, err = udpDatagramSize(math.MaxInt, math.MaxInt, math.MaxInt)
	isErrorIs(t, err, ErrNotSupported)
}

func TestUDPAssemblyBudgetBoundaries(t *testing.T) {
	equal(t, udpAssemblyBudget(_defaultMaxValueBytes, 1), udpAssemblyBudget(0, 0))
	equal(t, _udpAssemblyOverhead+3*(1024+_udpValueOverhead), udpAssemblyBudget(1024, 3))
	equal(t, _maxUDPAssemblyBytes, udpAssemblyBudget(math.MaxInt, 1))
	equal(t, _maxUDPAssemblyBytes, udpAssemblyBudget(1, math.MaxInt))
}

func TestUDPRetrievalBudgetAllowsMultipleFullValues(t *testing.T) {
	const valueLimit = 8 << 10
	value := bytes.Repeat([]byte("x"), valueLimit)
	var frame bytes.Buffer
	for _, key := range []string{"a", "b"} {
		fmt.Fprintf(&frame, "VALUE %s 0 %d\r\n", key, len(value))
		frame.Write(value)
		frame.WriteString("\r\n")
	}
	frame.WriteString("END\r\n")

	dst := make([]GetResult, 2)
	resp := buildRetrievalResponse([][]byte{[]byte("a"), []byte("b")}, nil, dst, false)
	defer resp.release()
	resp.udpEnabled, resp.udpReqID, resp.maxValueBytes = true, 7, valueLimit
	cn := &recordUDPConn{mockConn: newMockConn()}
	payload := frame.Bytes()
	total := (len(payload) + _udpFragmentPayloadSize - 1) / _udpFragmentPayloadSize
	if total < 1 || total > math.MaxUint16 {
		t.Errorf("fixture needs %d UDP fragments", total)
		return
	}
	fragments := uint16(total)
	for seq := range fragments {
		end := min(len(payload), _udpFragmentPayloadSize)
		cn.datagrams = append(cn.datagrams, udpLimitTestDatagram(7, seq, fragments, payload[:end]))
		payload = payload[end:]
	}
	noError(t, resp.recvReady(t.Context(), cn))
	for _, slot := range dst {
		isTrue(t, slot.Found)
		equal(t, value, slot.Value)
	}
}

func TestUDPDatagramAttributionAndReceiveErrors(t *testing.T) {
	first := udpLimitTestDatagram(7, 0, 2, []byte("VERSION "))
	last := udpLimitTestDatagram(7, 1, 2, []byte("ok\r\n"))
	foreign := udpLimitTestDatagram(8, 0, 1, nil)
	for _, tc := range []struct {
		name  string
		grams [][]byte
		want  error
	}{
		{"unattributed and foreign datagrams", [][]byte{first, nil, {0}, foreign[:2], foreign, last}, nil},
		{"short matching header", [][]byte{first[:2]}, ErrMalformedResponse},
		{"incomplete assembly", [][]byte{first}, ErrTransport},
		{"incomplete assembled reply", [][]byte{udpLimitTestDatagram(7, 0, 1, nil)}, ErrMalformedResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cn := &recordUDPConn{mockConn: newMockConn(), datagrams: tc.grams}
			resp := buildLimitedLineResponse(1)
			defer resp.release()
			resp.udpEnabled, resp.udpReqID = true, 7
			err := wrapRecvError(resp.recvReady(t.Context(), cn))
			isErrorIs(t, err, tc.want)
			switch tc.want {
			case nil:
				equal(t, [][]byte{[]byte("VERSION ok\r\n")}, resp.rawLines)
			case ErrTransport:
				isErrorIs(t, err, io.EOF)
			}
		})
	}
}
