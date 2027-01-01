package memcached

import (
	"strings"
	"testing"
)

func TestProtocolMalformedErrorsOmitReplyData(t *testing.T) {
	const marker = "private-example"
	tests := []struct {
		name  string
		line  string
		parse func([]byte) error
	}{
		{"status", "VALUE " + marker + " 0 1", func(line []byte) error {
			return mapStatusLine(&response{rawLines: [][]byte{line}}, _StoredCRLFBytes)
		}},
		{"stats streaming", "STAT " + marker, func(line []byte) error {
			var dst []Stat
			return consumeStatsLine(&dst, line, false)
		}},
		{"stats collected", "STAT " + marker, func(line []byte) error {
			var dst []Stat
			return parseStatsInto([][]byte{line}, &dst)
		}},
		{"stats detail", "STAT " + marker, func(line []byte) error {
			var dst []Stat
			return parseStatsDetailInto([][]byte{line}, &dst)
		}},
		{"version", "VERSION" + marker, func(line []byte) error {
			var dst []byte
			return parseVersionInto([][]byte{line}, &dst)
		}},
		{"meta", marker + " Oecho", func(line []byte) error {
			return parseMetaItem(
				[][]byte{line}, &MetaItem{},
				_requireMetaReply, _quietAsHit,
			)
		}},
		{"meta debug", marker + " key", func(line []byte) error {
			return parseMetaItemDebug([][]byte{line}, &MetaItemDebug{}, false)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.parse([]byte(tt.line + "\r\n"))
			isErrorIs(t, err, ErrMalformedResponse)
			isFalse(t, strings.Contains(errText(t, err), marker))
		})
	}
}

func TestProtocolRecognizedStatusKeepsSanitizedDetail(t *testing.T) {
	line := []byte(
		"CLIENT_ERROR bad\targument " + strings.Repeat(
			"x",
			_maxServerErrorTextBytes,
		) + "omitted\r\n",
	)
	err := mapStatusLine(&response{rawLines: [][]byte{line}}, _StoredCRLFBytes)
	isErrorIs(t, err, ErrClientError)
	text := errText(t, err)
	contains(t, text, "bad?argument")
	isFalse(t, strings.Contains(text, "omitted"))
	lessOrEqual(t, len(text), _maxServerErrorTextBytes+len(ErrClientError.Error())+2)
}

func TestProtocolBuilderRejectsInvalidTokensWithoutPublishingFrame(t *testing.T) {
	const invalidToken, invalidPrefix = "two words", " "
	tests := []struct {
		name string
		add  func(*protocolBuilder)
		want error
	}{
		{"string", func(b *protocolBuilder) { b.AddString("two words") }, ErrInvalidArgument},
		{"bytes", func(b *protocolBuilder) { b.AddBytes([]byte{'a', 0x7f}) }, ErrInvalidArgument},
		{"key", func(b *protocolBuilder) { b.addKey([]byte("two words"), false) }, ErrInvalidKey},
		{
			"empty binary key",
			func(b *protocolBuilder) { b.addKey(nil, _binaryKey) },
			ErrInvalidKey,
		},
		{
			"oversized token",
			func(b *protocolBuilder) { b.AddString(strings.Repeat("a", _maxWireTokenBytes+1)) },
			ErrInvalidArgument,
		},
		{
			"flag text",
			func(b *protocolBuilder) { b.AddFlagString("P", invalidToken) },
			ErrInvalidArgument,
		},
		{
			"flag prefix",
			func(b *protocolBuilder) { b.AddFlagUint(invalidPrefix, 1) },
			ErrInvalidArgument,
		},
		{"explicit empty opaque", func(b *protocolBuilder) {
			const numSet, tokenSet = false, true
			const emptyToken = ""
			b.AddOpaque(emptyToken, 0, numSet, tokenSet)
		}, ErrInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newProtocolBuilder().addLiteral(_MgBytes)
			defer b.release()
			tt.add(b)
			b.AddString("valid").AddCRLF()
			req, err := b.request(_MgBytes, nil)
			isErrorIs(t, err, tt.want)
			isNil(t, req)
			raw, box, err := b.takeBytes()
			isErrorIs(t, err, tt.want)
			isNil(t, raw)
			isNil(t, box)
		})
	}
}

func TestProtocolEncoderBoundaries(t *testing.T) {
	const invalidCommand = "two words"
	req, err := encodeGetCommand(invalidCommand, ExptimeNever, []byte("key"), nil)
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, req)

	req, resp, err := buildMetaGetCommand([]byte("key"), &metaGetFlags{P: "two words", q: true})
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, req)
	isNil(t, resp)

	line, box, err := encodeMetaGetOwned(
		[]byte("key"),
		&metaGetFlags{extra: []string{"two words"}},
	)
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, line)
	isNil(t, box)

	req, resp, err = buildStatsCommand([]string{"items", "two words"})
	isErrorIs(t, err, ErrInvalidArgument)
	isNil(t, req)
	isNil(t, resp)
	req, resp, err = buildStatsCommand([]string{"items", "arg"})
	req, resp = mustBuildPair(t, req, resp, err)
	defer releaseReqAndResp(req, resp)
	equal(t, "stats items arg\r\n", string(req.raw))
}

func TestProtocolLengthFramedBodiesStayOpaque(t *testing.T) {
	body := []byte{'a', ' ', '\r', '\n', 0, 0x7f}
	req, resp, err := buildStorageCommand(
		_SetBytes,
		[]byte("key"),
		body,
		_noStorageFlags,
		ExptimeNever,
		nil,
		_waitForReply,
	)
	req, resp = mustBuildPair(t, req, resp, err)
	defer releaseReqAndResp(req, resp)
	equal(t, "set key 0 0 6\r\n", string(req.raw))
	equal(t, body, req.body)

	metaReq, metaResp, err := buildMetaGetCommand(body, &metaGetFlags{b: true})
	metaReq, metaResp = mustBuildPair(t, metaReq, metaResp, err)
	defer releaseReqAndResp(metaReq, metaResp)
	equal(t, "mg YSANCgB/ b\r\n", string(metaReq.raw))

	item := &MetaItem{}
	lines := [][]byte{[]byte("VA 2\r\n"), []byte("MN\r\n"), _MetaMNCRLFBytes}
	noError(t, parseMetaItem(lines, item, _allowQuietReply, _quietAsMiss))
	equal(t, []byte("MN"), item.Value)
}
