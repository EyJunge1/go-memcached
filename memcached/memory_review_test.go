package memcached

import (
	"fmt"
	"strconv"
	"testing"
)

func BenchmarkMemoryValueDecode(b *testing.B) {
	for _, tc := range []struct {
		name                string
		n, distinct, frames int
	}{
		{"unique16", 16, 16, 16},
		{"unique8192", 8192, 8192, 8192},
		{"duplicate512", 512, 1, 512},
		{"duplicate2048", 2048, 1, 2048},
		{"duplicate8192", 8192, 1, 8192},
		{"fill8192", 8192, 1, 1},
		{"mixed8192", 8192, 16, 8192},
	} {
		b.Run(tc.name, func(b *testing.B) {
			keys := make([][]byte, tc.n)
			dst := make([]GetResult, tc.n)
			var payload []byte
			const format = "VALUE %s 0 1\r\nx\r\n"
			for i := range keys {
				keys[i] = []byte(strconv.Itoa(i % tc.distinct))
				dst[i].Value = make([]byte, 0, _multiBenchValueCap)
				if i < tc.frames {
					payload = fmt.Appendf(payload, format, keys[i])
				}
			}
			payload = append(payload, "END\r\n"...)
			resp := buildRetrievalResponse(keys, nil, dst, _protocolGetWithoutCAS)
			defer resp.release()
			for b.Loop() {
				resp.resetRetrievalDest()
				if err := resp.readRetrieval(newPayloadReader(payload)); err != nil {
					b.Fatal(err)
				}
			}
			if string(dst[tc.n-1].Value) != "x" {
				b.Fatal("missing last value")
			}
		})
	}
}

func TestMemoryValueDecodeIndexed(t *testing.T) {
	const n = 128
	key := []byte("k")
	keys := make([][]byte, n)
	idx := make([]int, n)
	dst := make([]GetResult, n)
	for i := range keys {
		keys[i] = key
		idx[i] = n - 1 - i
		dst[i].Value = make([]byte, 0, _multiBenchValueCap)
	}
	data := make([]byte, 32)
	dst[idx[0]].Value = data[:0:8]
	dst[idx[1]].Value = data[6:6:10]
	dst[idx[2]].Value = data[8:8:12]
	dst[idx[3]].Value = data[10:10:11]
	dst[idx[4]].Value = nil
	dst[idx[n-1]].Value = data[11:11:16]
	resp := buildRetrievalResponse(keys, idx, dst, _protocolGetWithoutCAS)
	defer resp.release()
	payload := []byte("VALUE k 1 1\r\na\r\nVALUE k 2 1\r\nb\r\nVALUE k 3 2\r\ncc\r\nEND\r\n")
	noError(t, resp.readRetrieval(newPayloadReader(payload)))
	for i, j := range idx {
		want := "a"
		switch i {
		case 1:
			want = "b"
		case 2:
			want = "cc"
		}
		equal(t, want, string(dst[j].Value))
		for _, prior := range idx[:i] {
			if overlapsGetValue(dst[j].Value, dst[prior].Value) {
				t.Fatalf("overlapping results at %d and %d", j, prior)
			}
		}
	}
	first := requireMinLen(t, dst[idx[0]].Value, 1)
	third := requireMinLen(t, dst[idx[2]].Value, 2)
	if &first[0] != &data[0] || &third[0] != &data[8] {
		t.Fatal("disjoint buffers not reused")
	}
	resp.resetRetrievalDest()
	dst[idx[0]].Value = data[:0:1]
	dst[idx[1]].Value = data[:0:8]
	noError(t, resp.readRetrieval(newPayloadReader([]byte("VALUE k 1 2\r\nxy\r\nEND\r\n"))))
	second := requireMinLen(t, dst[idx[1]].Value, 2)
	if &second[0] != &data[0] {
		t.Fatal("growth of first slot should release its original capacity")
	}
	second[0] = 'z'
	equal(t, "xy", string(dst[idx[0]].Value))
}

func TestMemoryDuplicateGrowthReleasesReservation(t *testing.T) {
	const n = 65
	key := []byte("k")
	for _, tc := range []struct {
		name, reply string
		small       int
	}{
		{"synthesized", "VALUE k 0 4\r\nword\r\nEND\r\n", 1},
		{"later synthesized", "VALUE k 0 4\r\nword\r\nEND\r\n", 2},
		{"second wire hit", "VALUE k 0 4\r\nword\r\nVALUE k 0 4\r\nword\r\nEND\r\n", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := make([][]byte, n)
			dst := make([]GetResult, n)
			for i := range keys {
				keys[i] = key
				dst[i].Value = make([]byte, 0, _multiBenchValueCap)
			}
			buf := make([]byte, 9)
			dst[tc.small].Value = buf[:0:2]
			dst[tc.small+1].Value = buf[1:1:9]
			resp := buildRetrievalResponse(keys, nil, dst, _protocolGetWithoutCAS)
			defer resp.release()
			noError(t, resp.readRetrieval(newPayloadReader([]byte(tc.reply))))
			for _, slot := range dst {
				equal(t, "word", string(slot.Value))
			}
			if &dst[tc.small+1].Value[0] != &buf[1] {
				t.Fatal("growing slot blocked reuse of the next buffer")
			}
			dst[tc.small+1].Value[0] = 'X'
			equal(t, "word", string(dst[tc.small].Value))
			equal(t, "word", string(dst[0].Value))
		})
	}
}
