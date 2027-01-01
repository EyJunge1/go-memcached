package memcached

import (
	"bytes"
	"fmt"
	"math"
	"sync"
)

// preparedMetaOp is one encoded Meta().Batch step plus its opaque token.
type preparedMetaOp struct {
	lineBox     *[]byte
	keyBox      *[]byte
	tok         string
	barrier     encodedMetaBarrier
	key         []byte
	cmd         []byte
	line        []byte
	body        []byte
	tail        []byte
	keepUser    []byte
	keepOpaque  []byte
	getFlags    metaGetFlags
	idx         int
	nodeIndex   int
	tokNum      uint64
	hasTok      bool
	hasGet      bool
	returnKey   bool
	valueBinary bool
	noop        bool
}

const _maxPooledPreparedMeta = 256

const _initialPreparedMetaCap = 16

var _preparedMetaPool = sync.Pool{
	New: func() any {
		s := make([]preparedMetaOp, 0, _initialPreparedMetaCap)
		return &s
	},
}

const (
	_defaultMetaBatchBuffer = 8 << 10
	_maxMetaBatchBuffer     = 64 << 10
)

var _metaBatchBufferPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, _defaultMetaBatchBuffer)
		return &buf
	},
}

func takeMetaBatchBuffer() *[]byte {
	box, ok := _metaBatchBufferPool.Get().(*[]byte)
	if !ok || box == nil {
		buf := make([]byte, 0, _defaultMetaBatchBuffer)
		box = &buf
	}
	*box = (*box)[:0]
	return box
}

func putMetaBatchBuffer(box *[]byte) {
	if box == nil {
		return
	}
	clear(*box)
	if cap(*box) > _maxMetaBatchBuffer {
		return
	}
	*box = (*box)[:0]
	_metaBatchBufferPool.Put(box)
}

// Reserve before encoding: growing after publishing key slices would leave
// live keys on an old backing array that the batch cannot wipe on release.
func takeMetaBatchKeyArena(c *Client, ops []MetaOp) (*[]byte, error) {
	if c != nil && c.rt != nil && len(c.rt.nsPrefix) != 0 {
		return nil, nil // Namespaced keys already own a builder box.
	}
	need := 0
	for _, op := range ops {
		n := len(op.Key)
		if op.Noop == nil {
			// An oversized key will fail validation and never enter the arena.
			n = min(n, _maxKeySize)
		}
		if n > math.MaxInt-need {
			return nil, fmt.Errorf("meta batch key arena too large: %w", ErrInvalidArgument)
		}
		need += n
	}
	if need == 0 {
		return nil, nil
	}
	box := takeMetaBatchBuffer()
	if cap(*box) < need {
		putMetaBatchBuffer(box)
		buf := make([]byte, 0, need)
		return &buf, nil
	}
	return box, nil
}

func getPreparedMeta(n int) *[]preparedMetaOp {
	p, ok := _preparedMetaPool.Get().(*[]preparedMetaOp)
	if !ok || p == nil {
		s := make([]preparedMetaOp, 0, _initialPreparedMetaCap)
		p = &s
	}
	if cap(*p) < n {
		s := make([]preparedMetaOp, 0, n)
		*p = s
		return p
	}
	*p = (*p)[:0]
	return p
}

func putPreparedMeta(p *[]preparedMetaOp) {
	if p == nil {
		return
	}
	s := *p
	for i := range s {
		putBuilderBox(s[i].lineBox)
		putBuilderBox(s[i].keyBox)
		s[i] = preparedMetaOp{}
	}
	if cap(s) > _maxPooledPreparedMeta {
		return
	}
	*p = s[:0]
	_preparedMetaPool.Put(p)
}

// metaOpKinds counts how many of Get, Set, Delete, Arithmetic, and Noop are set on op.
func metaOpKinds(op MetaOp) int {
	n := 0
	if op.Get != nil {
		n++
	}
	if op.Set != nil {
		n++
	}
	if op.Delete != nil {
		n++
	}
	if op.Arithmetic != nil {
		n++
	}
	if op.Noop != nil {
		n++
	}
	return n
}

// encodeMetaPipelineOp validates one MetaOp and encodes its wire line for Batch.
func encodeMetaPipelineOp(c *Client, op MetaOp, idx int) (preparedMetaOp, error) {
	return encodeMetaPipelineOpWithKeys(c, op, idx, nil)
}

// keyArena, when supplied, outlives one-shot dispatch. Longer-lived callers
// keep independently owned keys instead.
func encodeMetaPipelineOpWithKeys(
	c *Client,
	op MetaOp,
	idx int,
	keyArena *[]byte,
) (preparedMetaOp, error) {
	if metaOpKinds(op) != 1 {
		return preparedMetaOp{}, fmt.Errorf("meta op: %w", ErrInvalidArgument)
	}
	if idx < 0 {
		return preparedMetaOp{}, fmt.Errorf("batch index: %w", ErrInvalidArgument)
	}
	opaque := uint64(idx)
	if c != nil && c.streamCount() > 0 {
		opaque = c.opaqueSeq.Add(1)
	}
	key, keyBox := c.nsKey(op.Key)
	prep := preparedMetaOp{idx: idx, key: key, keyBox: keyBox}

	var err error
	switch {
	case op.Get != nil:
		err = encodeMetaPipelineGet(c, &prep, *op.Get, opaque)
	case op.Set != nil:
		err = encodeMetaPipelineSet(c, &prep, *op.Set, op.Body, opaque)
	case op.Delete != nil:
		err = encodeMetaPipelineDelete(c, &prep, *op.Delete, opaque)
	case op.Arithmetic != nil:
		err = encodeMetaPipelineArithmetic(c, &prep, *op.Arithmetic, op.Delta, opaque)
	case op.Noop != nil:
		err = encodeMetaPipelineNoop(&prep, *op.Noop)
	}
	if err != nil {
		putBuilderBox(keyBox)
		return preparedMetaOp{}, err
	}
	if keyBox == nil {
		if keyArena == nil {
			prep.key = bytes.Clone(key)
		} else if len(key) != 0 {
			start := len(*keyArena)
			*keyArena = append(*keyArena, key...)
			end := len(*keyArena)
			prep.key = (*keyArena)[start:end:end]
		}
	}
	return prep, nil
}

func encodeMetaPipelineGet(c *Client, prep *preparedMetaOp, f MetaGetOpts, opaque uint64) error {
	if err := f.validate(); err != nil {
		return err
	}
	mg := f.toFlags()
	// Keep metadata-only and CAS gets loud so silence never hides an outcome.
	mg.q = quietGetMiss(mg)
	if err := c.checkKeyValueFlags(prep.key, nil, mg.b); err != nil {
		return err
	}
	if err := ensurePipelineOpaque(&mg, opaque); err != nil {
		return err
	}
	line, box, err := encodeMetaGetOwned(prep.key, &mg)
	if err != nil {
		return err
	}
	prep.cmd = _MgBytes
	prep.line = line
	prep.lineBox = box
	prep.tok = mg.Otoken
	prep.tokNum = mg.O
	prep.hasTok = mg.Oset || mg.OtokenSet
	prep.getFlags = mg
	prep.hasGet = true
	prep.returnKey = f.Return.Key
	return nil
}

func encodeMetaPipelineSet(
	c *Client,
	prep *preparedMetaOp,
	f MetaSetOpts,
	body []byte,
	opaque uint64,
) error {
	if err := f.validate(); err != nil {
		return err
	}
	ms := f.toFlags()
	if err := ms.validateQuietEcho(); err != nil {
		return err
	}
	// A batch always promises mutation status and requested echoes.
	ms.q = false
	if err := c.checkKeyValueFlags(prep.key, body, ms.b); err != nil {
		return err
	}
	if !validMetaSetMode(ms.M) {
		return fmt.Errorf("invalid meta set mode: %w", ErrInvalidArgument)
	}
	if err := ensureSetOpaque(&ms, opaque); err != nil {
		return err
	}
	header, box, encBody, tail, err := encodeMetaSetOwned(prep.key, body, &ms)
	if err != nil {
		return err
	}
	prep.cmd = _MsBytes
	prep.line = header
	prep.lineBox = box
	prep.body = encBody
	prep.tail = tail
	prep.valueBinary = ms.b
	prep.tok = ms.Otoken
	prep.tokNum = ms.O
	prep.hasTok = ms.Oset || ms.OtokenSet
	prep.returnKey = f.Return.Key
	return nil
}

func encodeMetaPipelineDelete(
	c *Client,
	prep *preparedMetaOp,
	f MetaDeleteOpts,
	opaque uint64,
) error {
	if err := f.validate(); err != nil {
		return err
	}
	md := f.toFlags()
	if err := md.validateQuietEcho(); err != nil {
		return err
	}
	md.q = false
	if err := c.checkKeyValueFlags(prep.key, nil, md.b); err != nil {
		return err
	}
	if err := ensureDeleteOpaque(&md, opaque); err != nil {
		return err
	}
	line, box, err := encodeMetaDeleteOwned(prep.key, &md)
	if err != nil {
		return err
	}
	prep.cmd = _MdBytes
	prep.line = line
	prep.lineBox = box
	prep.tok = md.Otoken
	prep.tokNum = md.O
	prep.hasTok = md.Oset || md.OtokenSet
	prep.returnKey = f.Return.Key
	return nil
}

func encodeMetaPipelineArithmetic(
	c *Client,
	prep *preparedMetaOp,
	f MetaArithmeticOpts,
	delta, opaque uint64,
) error {
	if err := f.validate(); err != nil {
		return err
	}
	ma := f.toFlags()
	if err := ma.validateQuietEcho(); err != nil {
		return err
	}
	ma.q = false
	if err := c.checkKeyValueFlags(prep.key, nil, ma.b); err != nil {
		return err
	}
	if !validMetaArithmeticMode(ma.M) {
		return fmt.Errorf("invalid meta arithmetic mode: %w", ErrInvalidArgument)
	}
	if err := ensureArithOpaque(&ma, opaque); err != nil {
		return err
	}
	line, box, err := encodeMetaArithmeticOwned(prep.key, delta, &ma)
	if err != nil {
		return err
	}
	prep.cmd = _MaBytes
	prep.line = line
	prep.lineBox = box
	prep.tok = ma.Otoken
	prep.tokNum = ma.O
	prep.hasTok = ma.Oset || ma.OtokenSet
	prep.returnKey = f.Return.Key
	return nil
}

func encodeMetaPipelineNoop(prep *preparedMetaOp, f MetaNoopOpts) error {
	// The batch already ends with mn; another mn would make the barrier reader stop early.
	if err := f.validate(); err != nil {
		return err
	}
	prep.cmd = _MnBytes
	prep.line = nil
	prep.noop = true
	barrier, err := encodeMetaBarrier(f)
	if err != nil {
		return err
	}
	prep.barrier = barrier
	return nil
}

// ensurePipelineOpaque assigns a unique O token for a batched mg when the caller omitted one.
func ensurePipelineOpaque(flags *metaGetFlags, idx uint64) error {
	if flags.OtokenSet {
		return validOpaqueToken(flags.Otoken)
	}
	if flags.Oset {
		return nil
	}
	flags.O = idx
	flags.Oset = true
	return nil
}

// ensureSetOpaque assigns a unique O token for a pipelined ms when the caller omitted one.
func ensureSetOpaque(flags *metaSetFlags, idx uint64) error {
	if flags.OtokenSet {
		return validOpaqueToken(flags.Otoken)
	}
	if flags.Oset {
		return nil
	}
	flags.O = idx
	flags.Oset = true
	return nil
}

// ensureDeleteOpaque assigns a unique O token for a pipelined md when the caller omitted one.
func ensureDeleteOpaque(flags *metaDeleteFlags, idx uint64) error {
	if flags.OtokenSet {
		return validOpaqueToken(flags.Otoken)
	}
	if flags.Oset {
		return nil
	}
	flags.O = idx
	flags.Oset = true
	return nil
}

// ensureArithOpaque assigns a unique O token for a pipelined ma when the caller omitted one.
func ensureArithOpaque(flags *metaArithmeticFlags, idx uint64) error {
	if flags.OtokenSet {
		return validOpaqueToken(flags.Otoken)
	}
	if flags.Oset {
		return nil
	}
	flags.O = idx
	flags.Oset = true
	return nil
}

func isMetaGetCommand(cmd []byte) bool { return bytes.Equal(cmd, _MgBytes) }

func quietGetMiss(flags metaGetFlags) bool { return flags.v && !flags.Cset }

func metaGetReplaySafe(flags metaGetFlags) bool {
	// Touch, vivify, recache token acquisition and a new CAS can mutate state.
	return !flags.Tset && !flags.Nset && !flags.Rset && !flags.Eset
}

// metaGetWireFlags extracts only the flags needed for retry/quiet semantics.
func metaGetWireFlags(raw []byte) (flags metaGetFlags) {
	line, _, _ := bytes.Cut(raw, []byte("\n"))
	n := 0
	for tok := range bytes.FieldsSeq(line) {
		n++
		if n <= 2 { // verb and key
			continue
		}
		switch tok[0] {
		case 'v':
			flags.v = true
		case 'C':
			flags.Cset = true
		case 'T':
			flags.Tset = true
		case 'N':
			flags.Nset = true
		case 'R':
			flags.Rset = true
		case 'E':
			flags.Eset = true
		}
	}
	return flags
}

func (f metaSetFlags) validateQuietEcho() error {
	if f.q && (f.c || f.k || f.s) {
		return quietMetaEchoError()
	}
	return nil
}

func (f metaDeleteFlags) validateQuietEcho() error {
	if f.q && f.k {
		return quietMetaEchoError()
	}
	return nil
}

func (f metaArithmeticFlags) validateQuietEcho() error {
	if f.q && (f.c || f.k || f.t || f.v) {
		return quietMetaEchoError()
	}
	return nil
}

func quietMetaEchoError() error {
	return fmt.Errorf("quiet meta mutation cannot return item echoes: %w", ErrInvalidArgument)
}

func validateQuietMetaEcho(req *request, resp *response) error {
	if resp.endIndicator != _endIndicatorQuietBarrier || resp.metaPipeDst != nil ||
		!isMetaMuxCmd(req.cmd) || isMetaGetCommand(req.cmd) {
		return nil
	}
	skip := 2 // verb and key
	if bytes.Equal(req.cmd, _MsBytes) {
		skip++ // body length
	}
	line, _, _ := bytes.Cut(req.raw, []byte("\n"))
	for tok := range bytes.FieldsSeq(line) {
		if skip > 0 {
			skip--
			continue
		}
		if len(tok) == 1 {
			switch tok[0] {
			case 'c', 'k', 's', 't', 'v':
				return quietMetaEchoError()
			}
		}
	}
	return nil
}
