package memcached

import (
	"strconv"
	"testing"
)

func TestGetSizedBytesPoolClasses(t *testing.T) {
	cases := []struct {
		need int
		want int
	}{
		{-1, 64},
		{0, 64},
		{1, 64},
		{64, 64},
		{65, 128},
		{1024, 1024},
		{65536, 65536},
		{65537, 131072},
		{131072, 131072},
		{131073, 262144},
		{(1 << 20) - 1, 1 << 20},
		{1 << 20, 1 << 20},
	}
	for _, tc := range cases {
		buf := getSizedBytes(tc.need)
		if buf == nil {
			t.Fatalf("need=%d: nil buffer", tc.need)
		}
		if len(buf) != 0 {
			t.Fatalf("need=%d: len=%d want 0", tc.need, len(buf))
		}
		if cap(buf) != tc.want {
			t.Fatalf("need=%d: cap=%d want %d", tc.need, cap(buf), tc.want)
		}
		releaseBytes(buf)
	}
}

func TestGetSizedBytesAboveMaxAllocates(t *testing.T) {
	need := (1 << 20) + 1
	buf := getSizedBytes(need)
	if cap(buf) < need {
		t.Fatalf("cap=%d want >= %d", cap(buf), need)
	}
	// Non-pool capacity must be ignored by releaseBytes.
	releaseBytes(buf)
}

func TestReleaseBytesIgnoresOddCaps(t *testing.T) {
	releaseBytes(nil)
	for _, n := range []int{63, 100, 131073, (1 << 20) + 1} {
		odd := make([]byte, n)
		odd[0] = 1
		releaseBytes(odd[:0])
		if odd[0] != 1 {
			t.Errorf("release cleared non-pool capacity %d", n)
		}
	}
}

func TestReleaseBytesLargeReuseAndRetention(t *testing.T) {
	for _, n := range []int{65537, 131072, 131073, 1 << 19, 1 << 20} {
		first, second := getSizedBytes(n), getSizedBytes(n)
		want := &first[:cap(first)][0]
		dropped := &second[:cap(second)][0]
		first[:cap(first)][0] = 1
		first[:cap(first)][cap(first)-1] = 2
		releaseBytes(first) // len=0, as on a partial read error
		releaseBytes(second)

		reused := getSizedBytes(n)
		full := reused[:cap(reused)]
		if &full[0] != want {
			t.Fatalf("need=%d: first released buffer was not reused", n)
		}
		if full[0] != 0 || full[len(full)-1] != 0 {
			t.Fatalf("need=%d: released contents were not cleared", n)
		}
		if other := getSizedBytes(n); &other[:cap(other)][0] == dropped {
			t.Fatalf("need=%d: retained more than one large buffer", n)
		}
		releaseBytes(reused)
	}
}

func BenchmarkSizedBytesRoundTrip(b *testing.B) {
	for _, n := range []int{1024, 65536, 65537, 131072, 131073, 1 << 20} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				releaseBytes(getSizedBytes(n)[:n])
			}
		})
	}
}

func TestSizedPoolIndex(t *testing.T) {
	if got := sizedPoolIndex(64); got != 0 {
		t.Fatalf("64 -> %d", got)
	}
	if got := sizedPoolIndex(65); got != 1 {
		t.Fatalf("65 -> %d", got)
	}
	if got := sizedPoolIndex((1 << 20) + 1); got != -1 {
		t.Fatalf("oversize -> %d", got)
	}
}
