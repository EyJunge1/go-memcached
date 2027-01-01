package memcached

import (
	"cmp"
	"fmt"
	"slices"
	"unsafe"
)

type pipelineValueRange struct {
	start *byte
	size  int
}

// Check the current destinations, not their enqueue-time values: callers may
// replace buffers between prepared runs. Exact same-type destination pointers
// are already checked at enqueue.
func (p *Pipeline) validateFanoutDestinations() error {
	var stack [64]pipelineValueRange
	ranges := stack[:0]
	for i := range p.ops {
		dst := p.ops[i].getDst
		if dst == nil {
			continue
		}
		if p.hasArithmeticDst(&dst.CAS) {
			return fmt.Errorf(
				"overlapping pipeline get and arithmetic destinations: %w",
				ErrInvalidArgument,
			)
		}
		if cap(dst.Value) != 0 {
			ranges = append(ranges, pipelineValueRange{&dst.Value[:1][0], cap(dst.Value)})
		}
	}
	// Use full capacity, not length: retrieval can write through the end of cap.
	slices.SortFunc(ranges, func(a, b pipelineValueRange) int {
		return cmp.Compare(pipelineValueAddress(a.start), pipelineValueAddress(b.start))
	})
	for i := 1; i < len(ranges); i++ {
		prev, next := ranges[i-1], ranges[i]
		if pipelineValueAddress(next.start)-pipelineValueAddress(prev.start) < uintptr(prev.size) {
			return fmt.Errorf("overlapping pipeline get value buffers: %w", ErrInvalidArgument)
		}
	}
	return nil
}

func pipelineValueAddress(start *byte) uintptr {
	return uintptr(
		unsafe.Pointer(start),
	) // #nosec G103 -- compare addresses only; no conversion back to pointers
}
