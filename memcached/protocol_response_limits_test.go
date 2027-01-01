package memcached

import (
	"io"
	"math"
	"testing"
)

func TestFramedValueSizeBoundaries(t *testing.T) {
	n, err := framedValueSize(0)
	noError(t, err)
	equal(t, 2, n)
	n, err = framedValueSize(math.MaxInt - 2)
	noError(t, err)
	equal(t, math.MaxInt, n)
	_, err = framedValueSize(math.MaxInt - 1)
	isErrorIs(t, err, ErrMalformedResponse)
}

func TestByteFrameReadsWithinRemainingBytes(t *testing.T) {
	frame := byteFrame{buf: []byte("xhi\r\n"), off: 1}
	_, err := frame.readExact(5)
	isErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = frame.readValueView(3)
	isErrorIs(t, err, io.ErrUnexpectedEOF)
	equal(t, 1, frame.off)
	got, err := frame.readValueView(2)
	noError(t, err)
	equal(t, "hi", string(got))
	equal(t, 0, frame.buffered())
}

func TestUDPDuplicateResultsRespectRemainingBudget(t *testing.T) {
	dst := []GetResult{{Found: true, Value: []byte("a")}, {}}
	resp := buildRetrievalResponse(
		[][]byte{[]byte("k"), []byte("k")},
		nil,
		dst,
		_protocolGetWithoutCAS,
	)
	defer resp.release()
	matches := []retrievalMatch{{next: 2, pending: 2}, {pending: 2}}
	isErrorIs(t, resp.fillRetrievalDuplicates(matches, 0), ErrNotSupported)
	isFalse(t, dst[1].Found)
	noError(t, resp.fillRetrievalDuplicates(matches, 1))
	isTrue(t, dst[1].Found)
	equal(t, "a", string(dst[1].Value))
}
