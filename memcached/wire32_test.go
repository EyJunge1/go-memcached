package memcached

import (
	"math"
	"testing"
	"time"
)

func TestExptimeFromEcho(t *testing.T) {
	equal(t, ExptimeNever, ExptimeFromEcho(-time.Second))
	equal(t, ExptimeImmediate, ExptimeFromEcho(0))
	equal(t, Exptime(2), ExptimeFromEcho(2*time.Second))
	equal(t, ExptimeImmediate, ExptimeFromDuration(-time.Second))
}

func TestValidateExptime(t *testing.T) {
	tests := []struct {
		name    string
		in      Exptime
		wantErr error
	}{
		{name: "never", in: ExptimeNever},
		{name: "immediate", in: ExptimeImmediate},
		{name: "relative", in: 60},
		{name: "max relative", in: Exptime(_maxRelativeExpirySecs)},
		{name: "unix min", in: Exptime(_maxRelativeExpirySecs + 1)},
		{name: "max int32", in: Exptime(math.MaxInt32)},
		{name: "over max int32", in: Exptime(math.MaxInt32) + 1, wantErr: ErrInvalidArgument},
		{name: "too negative", in: -2, wantErr: ErrInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateExptime(tt.in)
			isErrorIs(t, err, tt.wantErr)
		})
	}
}

const (
	_testNoFlags         = 0
	_testNoReplyDisabled = false
)

func TestRelPastY2038RejectedOnEncode(t *testing.T) {
	// Fixed now near MaxInt32 so ExptimeFromDuration(>30d) yields Unix > MaxInt32.
	now := time.Unix(math.MaxInt32-10, 0).UTC()
	exp := relAt(31*24*time.Hour, now)
	if exp <= Exptime(math.MaxInt32) {
		t.Fatalf("expected ExptimeFromDuration to exceed MaxInt32, got %d", exp)
	}

	tests := []struct {
		name string
		run  func() error
	}{
		{
			name: "storage",
			run: func() error {
				_, _, err := buildStorageCommand(
					_SetBytes,
					[]byte("k"),
					[]byte("v"),
					_testNoFlags,
					exp,
					nil,
					_testNoReplyDisabled,
				)
				return err
			},
		},
		{
			name: "touch",
			run: func() error {
				_, _, err := buildTouchCommand([]byte("k"), exp, nil, _testNoReplyDisabled)
				return err
			},
		},
		{
			name: "gat",
			run: func() error {
				_, err := encodeGetAndTouchesCommand(OpGat, exp, nil, []byte("k"))
				return err
			},
		},
		{
			name: "flush",
			run: func() error {
				_, _, err := buildFlushAllCommand(exp, nil, _testNoReplyDisabled)
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErrorIs(t, tt.run(), ErrInvalidArgument)
		})
	}
}

func TestRawExptimeOverMaxInt32Rejected(t *testing.T) {
	bad := Exptime(math.MaxInt32) + 1
	const casToken = 1
	_, _, err := buildCASCommand(
		[]byte("k"),
		[]byte("v"),
		_testNoFlags,
		bad,
		casToken,
		nil,
		_testNoReplyDisabled,
	)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestMetaValidateRejectsOversizeExptime(t *testing.T) {
	bad := Exptime(math.MaxInt32) + 1
	tests := []struct {
		name string
		err  error
	}{
		{name: "mg vivify", err: MetaGetOpts{Vivify: new(bad)}.validate()},
		{name: "mg touch", err: MetaGetOpts{TTL: new(bad)}.validate()},
		{name: "ms ttl", err: MetaSetOpts{TTL: new(bad)}.validate()},
		{
			name: "ms auto vivify",
			err:  MetaSetOpts{Mode: MetaSetModeAppend, Vivify: new(bad)}.validate(),
		},
		{name: "md ttl", err: MetaDeleteOpts{Invalidate: true, TTL: new(bad)}.validate()},
		{name: "ma ttl", err: MetaArithmeticOpts{TTL: new(bad)}.validate()},
		{name: "ma auto create", err: MetaArithmeticOpts{Vivify: new(bad)}.validate()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErrorIs(t, tt.err, ErrInvalidArgument)
		})
	}
}

func TestParseUintFromBytesWidth32Reject(t *testing.T) {
	tests := []struct {
		name    string
		raw     []byte
		bitSize int
		want    uint64
		wantErr bool
	}{
		{name: "ok 32", raw: []byte("4294967295"), bitSize: _wireBitsUint32, want: math.MaxUint32},
		{name: "overflow 32", raw: []byte("4294967296"), bitSize: _wireBitsUint32, wantErr: true},
		{
			name:    "ok 64",
			raw:     []byte("18446744073709551615"),
			bitSize: _wireBitsUint64,
			want:    math.MaxUint64,
		},
		{
			name:    "overflow 64",
			raw:     []byte("18446744073709551616"),
			bitSize: _wireBitsUint64,
			wantErr: true,
		},
		{name: "bad bit size", raw: []byte("1"), bitSize: 0, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseUintFromBytesWidth(tt.raw, tt.bitSize)
			if tt.wantErr {
				isError(t, err)
				isErrorIs(t, err, ErrMalformedResponse)
				return
			}
			noError(t, err)
			equal(t, tt.want, got)
		})
	}
}

func TestVALUEFlagsAndBytesRejectOverUint32(t *testing.T) {
	tests := []struct {
		name string
		run  func() error
	}{
		{
			name: "flags",
			run: func() error {
				_, err := parseValueLine([]byte("VALUE k 4294967296 1"), &Item{}, false)
				return err
			},
		},
		{
			name: "bytes",
			run: func() error {
				_, err := parseValueLine([]byte("VALUE k 1 4294967296"), &Item{}, false)
				return err
			},
		},
		{
			name: "data len only",
			run: func() error {
				_, err := parseValueDataLen([]byte("VALUE k 1 4294967296"))
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErrorIs(t, tt.run(), ErrMalformedResponse)
		})
	}
}

func TestVALengthRejectOverUint32(t *testing.T) {
	tests := []struct {
		name string
		run  func() error
	}{
		{
			name: "meta header",
			run: func() error {
				_, _, _, err := parseMetaHeader([]byte("VA 4294967296 f1\r\n"), &MetaItem{})
				return err
			},
		},
		{
			name: "data block size",
			run: func() error {
				_, has, err := protocolDataBlockSize([]byte("VA 4294967296\r\n"))
				equal(t, true, has)
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErrorIs(t, tt.run(), ErrMalformedResponse)
		})
	}
}

func TestMetaFlagsFRejectOverUint32(t *testing.T) {
	item := &MetaItem{}
	err := applyMetaFlag([]byte("f4294967296"), item)
	isErrorIs(t, err, ErrMalformedResponse)
}

func TestMeClsRejectOverUint32(t *testing.T) {
	item := &MetaItemDebug{}
	err := parseMetaDebugFields([]byte("cls=4294967296"), item)
	isErrorIs(t, err, ErrMalformedResponse)
}

func TestClampValueLimit(t *testing.T) {
	equal(t, _defaultMaxValueBytes, clampValueLimit(0))
	equal(t, 4, clampValueLimit(4))
	wireCap := wireValueCap()
	equal(t, wireCap, clampValueLimit(wireCap))
	maxU32 := uint64(math.MaxUint32)
	if uint64(math.MaxInt) > maxU32 {
		equal(t, int(maxU32), clampValueLimit(math.MaxInt))
	}
	equal(t, true, uint64FitsUint32(math.MaxUint32))
	equal(t, false, uint64FitsUint32(math.MaxUint32+1))
}
