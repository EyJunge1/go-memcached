package memcached

import (
	"bytes"
	"strings"
	"testing"
)

func TestProtocolReleaseScrubsOwnedBuilderStorage(t *testing.T) {
	// Use a discarded box so the test can inspect it without racing pool reuse.
	const capacity = _maxPooledBufferCap + 1
	backing := bytes.Repeat([]byte("x"), capacity)
	short := backing[:1]
	b := newProtocolBuilder()
	putBuilderBox(b.box)
	b.box = &short
	b.release()
	equal(t, make([]byte, capacity), backing)

	backing = bytes.Repeat([]byte("y"), capacity)
	short = backing[:1]
	key := []byte("routing-key")
	body := []byte("test-value")
	req := buildRequest(_SetBytes, key, short)
	req.rawBox = &short
	req.body, req.tail = body, []byte("\r\n")
	tail := req.tail
	req.release()
	equal(t, make([]byte, capacity), backing)
	equal(t, []byte("routing-key"), key)
	equal(t, []byte("test-value"), body)
	equal(t, []byte("\r\n"), tail)
}

func TestProtocolReleaseScrubsCustomBoxButNotUnboxedRaw(t *testing.T) {
	raw := []byte("borrowed header")
	owned := []byte("owned batch")
	req := buildRequest(_GetBytes, nil, raw)
	req.rawBox = &owned
	called := false
	req.rawPut = func(box *[]byte) {
		called = true
		equal(t, make([]byte, len(owned)), *box)
	}
	req.release()
	isTrue(t, called)
	equal(t, []byte("borrowed header"), raw)

	req = buildRequest(_GetBytes, nil, raw)
	req.release()
	equal(t, []byte("borrowed header"), raw)
}

func TestProtocolReleaseScrubsDiscardedUDPBox(t *testing.T) {
	box := bytes.Repeat([]byte("x"), _udpMaxPooled+1)
	view := box
	putUDPBuf(&box)
	equal(t, make([]byte, len(view)), view)
}

func TestProtocolErrorDetailScrubsASCIIControlsWithoutChangingReply(t *testing.T) {
	line := []byte("CLIENT_ERROR bad\x1b[0m\rline\x7f\r\n")
	original := bytes.Clone(line)
	err := mapWireLine(line, _wireApp).Err
	isErrorIs(t, err, ErrClientError)
	contains(t, errText(t, err), "bad?[0m?line?")
	isFalse(t, strings.ContainsAny(err.Error(), "\x1b\r\x7f"))
	equal(t, original, line)
}

func TestUDPReadRequestChecksFrameMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  []byte
		raw  string
		body string
		want error
	}{
		{name: "matching read", cmd: _GetBytes, raw: "get a b\r\n"},
		{name: "quiet read with barrier", cmd: _MgBytes, raw: "mg a v q\r\nmn\r\n"},
		{name: "mismatched verb", cmd: _VersionCmdBytes, raw: "get a\r\n", want: ErrNotSupported},
		{name: "extra blank line", cmd: _GetBytes, raw: "get a\r\n\r\n", want: ErrNotSupported},
		{name: "control byte", cmd: _GetBytes, raw: "get a\tb\r\n", want: ErrNotSupported},
		{name: "unexpected body", cmd: _GetBytes, raw: "get a\r\n", body: "data", want: ErrNotSupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := buildRequest(tc.cmd, nil, []byte(tc.raw))
			defer req.release()
			req.body = []byte(tc.body)
			isErrorIs(t, udpRequestAllowed(req), tc.want)
		})
	}
}
