package memcached

import (
	"math/bits"
	"sync"
)

const (
	_minSizedPoolShift = 6  // 64 B
	_smallPoolMaxShift = 16 // 64 KiB
	_maxSizedPoolShift = 20 // 1 MiB
)

var _smallSizedPools [_smallPoolMaxShift - _minSizedPoolShift + 1]sync.Pool

// Keep at most one spare per large size class (1,920 KiB total), even after
// a burst of concurrent reads. Smaller buffers use GC-managed sync.Pools.
var _largeSizedPools = func() [_maxSizedPoolShift - _smallPoolMaxShift]chan []byte {
	var pools [_maxSizedPoolShift - _smallPoolMaxShift]chan []byte
	for i := range pools {
		pools[i] = make(chan []byte, 1)
	}
	return pools
}()

// getSizedBytes returns a non-nil []byte with len 0 and cap >= need.
// Buffers larger than 1 MiB are not pooled. Returning a buffer is optional.
func getSizedBytes(need int) []byte {
	i := sizedPoolIndex(need)
	if i < 0 {
		buf := make([]byte, 0, need)
		return buf
	}
	if i < len(_smallSizedPools) {
		if box, ok := _smallSizedPools[i].Get().(*[]byte); ok {
			return *box
		}
	} else {
		select {
		case buf := <-_largeSizedPools[i-len(_smallSizedPools)]:
			return buf
		default:
		}
	}
	buf := make([]byte, 0, sizedPoolCap(i))
	return buf
}

// releaseBytes returns buf to the pool only if its capacity matches a class.
// Callers must not use buf or its aliases after release.
func releaseBytes(buf []byte) {
	if buf == nil {
		return
	}
	c := cap(buf)
	i := sizedPoolIndex(c)
	if i < 0 || c != sizedPoolCap(i) {
		return
	}
	// Read errors can return a zero-length scratch slice after writing into
	// its backing array. Clear the full capacity before allowing reuse.
	clear(buf[:c])
	if i < len(_smallSizedPools) {
		box := buf[:0]
		_smallSizedPools[i].Put(&box)
	} else {
		select {
		case _largeSizedPools[i-len(_smallSizedPools)] <- buf[:0]:
		default:
		}
	}
}

func sizedPoolIndex(need int) int {
	if need <= 1<<_minSizedPoolShift {
		return 0
	}
	if need > 1<<_maxSizedPoolShift {
		return -1
	}
	return bits.Len(uint(need-1)) - _minSizedPoolShift
}

func sizedPoolCap(i int) int {
	return 1 << (_minSizedPoolShift + i)
}
