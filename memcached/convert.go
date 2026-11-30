package memcached

import "math"

const (
	// Wire bit widths for protocol.txt numeric fields.
	_wireBitsUint32 = 32
	_wireBitsUint64 = 64
)

// uint64FitsUint32 reports whether v fits in a protocol 32-bit unsigned field.
func uint64FitsUint32(v uint64) bool {
	return v <= math.MaxUint32
}

// wireValueCap is the maximum nbytes the text protocol can carry (uint32),
// clamped to host int so this builds on 32-bit GOARCH.
func wireValueCap() int {
	maxU32 := uint64(math.MaxUint32)
	// Avoid int(math.MaxUint32): that constant overflows int on 32-bit hosts.
	if uint64(math.MaxInt) < maxU32 {
		return math.MaxInt
	}
	return int(maxU32)
}

// clampValueLimit returns a positive value-size limit that never exceeds
// the wire uint32 nbytes ceiling (or host MaxInt on 32-bit).
func clampValueLimit(limit int) int {
	if limit <= 0 {
		limit = _defaultMaxValueBytes
	}
	if wireCap := wireValueCap(); limit > wireCap {
		return wireCap
	}
	return limit
}
