package memcached

import (
	"sync"
)

type pipelineFrame struct {
	req       *request
	resp      *response
	tempDst   []GetResult
	start     int
	end       int
	temporary bool
}

type pipelineFrameScratch struct {
	frames []pipelineFrame
	keys   [][]byte
	dst    []GetResult
}

const (
	_pipelineStackFrames     = 32
	_maxPooledPipelineFrames = 256
)

func newPipelineFrameScratch() *pipelineFrameScratch {
	const initialFrameCapacity = 16
	return &pipelineFrameScratch{
		frames: make([]pipelineFrame, 0, initialFrameCapacity),
		keys:   make([][]byte, 0, initialFrameCapacity),
		dst:    make([]GetResult, 0, initialFrameCapacity),
	}
}

var _pipelineFramePool = sync.Pool{
	New: func() any { return newPipelineFrameScratch() },
}

func pipelineGroupEnd(ops []pipeOp, start int) int {
	end := start + 1
	if group := ops[start].getGroup; group != 0 {
		for end < len(ops) && ops[end].getGroup == group {
			end++
		}
	}
	return end
}

// pipelineFrames combines consecutive keys from one GetMulti on this node.
func pipelineFrames(ops []pipeOp) (*pipelineFrameScratch, error) {
	coalescedKeys := 0
	for i := 0; i < len(ops); {
		j := pipelineGroupEnd(ops, i)
		if j-i > 1 {
			coalescedKeys += j - i
		}
		i = j
	}
	if coalescedKeys == 0 && len(ops) <= _pipelineStackFrames {
		return nil, nil
	}

	scratch, ok := _pipelineFramePool.Get().(*pipelineFrameScratch)
	if !ok || scratch == nil {
		scratch = newPipelineFrameScratch()
	}
	if cap(scratch.keys) < coalescedKeys {
		scratch.keys = make([][]byte, coalescedKeys)
	}
	scratch.keys = scratch.keys[:coalescedKeys]
	if cap(scratch.dst) < coalescedKeys {
		scratch.dst = make([]GetResult, coalescedKeys)
	}
	scratch.dst = scratch.dst[:coalescedKeys]
	if cap(scratch.frames) < len(ops) {
		scratch.frames = make([]pipelineFrame, 0, len(ops))
	}
	scratch.frames = scratch.frames[:0]
	keys := scratch.keys
	dst := scratch.dst
	frames := scratch.frames
	tempAt := 0
	for i := 0; i < len(ops); {
		j := pipelineGroupEnd(ops, i)
		if j-i == 1 {
			frames = append(frames, pipelineFrame{
				req: ops[i].req, resp: ops[i].resp, start: i, end: j,
			})
			i = j
			continue
		}

		groupKeys := keys[tempAt : tempAt+j-i]
		groupDst := dst[tempAt : tempAt+j-i]
		for k := i; k < j; k++ {
			groupKeys[k-i] = ops[k].key
			groupDst[k-i].Value = ops[k].getDst.Value
		}
		req, err := encodeGetGroup(&ops[i], groupKeys)
		if err != nil {
			scratch.frames = frames
			releasePipelineFrames(scratch)
			return nil, err
		}
		frames = append(frames, pipelineFrame{
			req:       req,
			resp:      buildRetrievalResponse(groupKeys, nil, groupDst, ops[i].getWithCAS),
			start:     i,
			end:       j,
			tempDst:   groupDst,
			temporary: true,
		})
		tempAt += j - i
		i = j
	}
	scratch.frames = frames
	return scratch, nil
}

func encodeGetGroup(op *pipeOp, keys [][]byte) (*request, error) {
	if op.getCommand == "gat" || op.getCommand == "gats" {
		return encodeGetAndTouchesCommand(op.getCommand, op.getExpiry, op.getExtra, keys...)
	}
	return encodeGetsCommand(op.getCommand, op.getExtra, keys...)
}

func releasePipelineFrames(scratch *pipelineFrameScratch) {
	if scratch == nil {
		return
	}
	for i := range scratch.frames {
		if scratch.frames[i].temporary {
			releaseReqAndResp(scratch.frames[i].req, scratch.frames[i].resp)
		}
		scratch.frames[i] = pipelineFrame{}
	}
	for i := range scratch.keys {
		scratch.keys[i] = nil
		scratch.dst[i] = GetResult{}
	}
	if cap(scratch.frames) > _maxPooledPipelineFrames ||
		cap(scratch.keys) > _maxPooledPipelineFrames ||
		cap(scratch.dst) > _maxPooledPipelineFrames {
		return
	}
	scratch.frames = scratch.frames[:0]
	scratch.keys = scratch.keys[:0]
	scratch.dst = scratch.dst[:0]
	_pipelineFramePool.Put(scratch)
}
