package memcached

import (
	"bufio"
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"slices"
	"sync"
	"time"
	"unsafe"
)

// Single replies reuse Key again when publishing the user key. Reserve it
// first and let append allocate only for fields with conflicting capacity.
func separateMetaBuffers(item *MetaItem) {
	if overlapsGetValue(item.WireKey, item.Key) {
		item.WireKey = nil
	}
	if overlapsGetValue(item.Opaque, item.Key) || overlapsGetValue(item.Opaque, item.WireKey) {
		item.Opaque = nil
	}
	if overlapsGetValue(item.Value, item.Key) || overlapsGetValue(item.Value, item.WireKey) ||
		overlapsGetValue(item.Value, item.Opaque) {
		item.Value = nil
	}
}

func (resp *response) fillMetaItem(rr protocolReader, header []byte) error {
	item := resp.metaItem
	if item == nil {
		return fmt.Errorf("missing meta dest: %w", ErrMalformedResponse)
	}
	if err := validateMetaBodyLength(header); err != nil {
		return err
	}
	separateMetaBuffers(item)
	_, size, hasSize, err := parseMetaHeader(header, item)
	if err != nil {
		return err
	}
	if item.status != MetaStatusVA {
		return nil
	}
	if !hasSize {
		return fmt.Errorf("missing value size: %w", ErrMalformedResponse)
	}
	n, err := cappedValueSize(size, resp.maxValueBytes)
	if err != nil {
		return err
	}
	item.Value, err = readValueInto(rr, item.Value, n)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("short data block: %w", ErrMalformedResponse)
		}
		return fmt.Errorf("read data block: %w", err)
	}
	return nil
}

// readRetrieval reads VALUE/data pairs until END into getDst.
func (resp *response) readRetrieval(rr protocolReader) error {
	sr, sliceOK := rr.(sliceReader)
	var small [8]retrievalMatch
	var matches []retrievalMatch
	var firstByKey retrievalIndex
	if len(resp.getKeys) <= len(small) {
		matches = small[:len(resp.getKeys)]
	} else {
		scratch := acquireRetrievalScratch(len(resp.getKeys))
		defer scratch.release()
		matches, firstByKey = scratch.matches, scratch.index
	}
	indexRetrievalKeys(resp.getKeys, matches, firstByKey)

	for {
		if err := resp.checkRetrievalCancel(); err != nil {
			return err
		}
		line, err := readProtocolLine(rr, sr, sliceOK)
		if err != nil {
			resp.resetRetrievalDest()
			return fmt.Errorf("dispatchRequest read: %w", err)
		}
		trimmed := trimCRLF(line)
		if bytes.Equal(trimmed, _EndBytes) {
			remaining := -1 // Unbounded for stream retrievals.
			if frame, ok := rr.(*byteFrame); ok && resp.udpEnabled {
				// Bound bytes synthesized from duplicate keys as well as wire bytes.
				remaining = resp.udpReplyBudget() - len(frame.buf)
			}
			if err := resp.fillRetrievalDuplicates(matches, remaining); err != nil {
				resp.resetRetrievalDest()
				return err
			}
			return nil
		}
		if !bytes.HasPrefix(trimmed, _ValueSpaceBytes) {
			if err = forecastCommonFaultLine(line); err != nil {
				resp.resetRetrievalDest()
				return err
			}
			resp.resetRetrievalDest()
			return fmt.Errorf("unexpected retrieval line: %w", ErrMalformedResponse)
		}

		if err := resp.checkRetrievalCancel(); err != nil {
			return err
		}
		if err := resp.readRetrievalValue(rr, trimmed, matches, firstByKey); err != nil {
			resp.resetRetrievalDest()
			return err
		}
	}
}

func (resp *response) readRetrievalValue(
	rr protocolReader,
	header []byte,
	matches []retrievalMatch,
	firstByKey retrievalIndex,
) error {
	var parsed Item
	dataLen, err := parseValueLineBorrowed(header, &parsed, resp.withCAS)
	if err != nil {
		return err
	}
	valueLen, err := cappedValueSize(dataLen, resp.maxValueBytes)
	if err != nil {
		return err
	}
	slot, err := resp.retrievalSlot(parsed.Key, valueLen, matches, firstByKey)
	if err != nil {
		return err
	}
	if slot.Found {
		return fmt.Errorf("duplicate VALUE for key: %w", ErrMalformedResponse)
	}

	slot.Found = true
	slot.Flags = parsed.Flags
	slot.CAS = parsed.CAS
	slot.Value, err = readValueInto(rr, slot.Value, valueLen)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("short data block: %w", ErrMalformedResponse)
		}
		return fmt.Errorf("read data block: %w", err)
	}
	return refreshReadDeadlineIfIdle(resp, rr)
}

func (resp *response) checkRetrievalCancel() error {
	if ctx := resp.readCtx; ctx != nil {
		if err := ctx.Err(); err != nil {
			resp.resetRetrievalDest()
			// The reader stopped without draining the response. Owners such
			// as Session must discard before reporting the caller's error.
			return fmt.Errorf("%w: retrieval interrupted: %w", ErrTransport, err)
		}
	}
	return nil
}

// resetRetrievalDest clears this wave's slots before I/O or on failure.
// Other node groups sharing getDst stay untouched when getIdx is set.
func (resp *response) resetRetrievalDest() {
	if resp.getOneDst != nil {
		resetGetResult(resp.getOneDst)
		return
	}
	if resp.getIdx != nil {
		for _, dstIdx := range resp.getIdx {
			if dstIdx >= 0 && dstIdx < len(resp.getDst) {
				resetGetResult(&resp.getDst[dstIdx])
			}
		}
		return
	}
	for i := range resp.getDst {
		resetGetResult(&resp.getDst[i])
	}
}

// retrievalMatch links equal keys in request order. The head's pending is
// the next slot to fill (one-based, zero means end). Non-head slots initially
// point to themselves; large chains reuse that field for buffer decisions.
type retrievalMatch struct {
	next, pending int
}

// Only one-based offsets are pooled, never caller-owned keys or values.
type retrievalIndex []int

type retrievalScratch struct {
	matches []retrievalMatch
	index   retrievalIndex
}

const _maxPooledRetrievalKeys = 1024

var (
	_retrievalSeed = maphash.MakeSeed()
	_retrievalPool sync.Pool
)

func acquireRetrievalScratch(n int) *retrievalScratch {
	s, ok := _retrievalPool.Get().(*retrievalScratch)
	if !ok {
		s = &retrievalScratch{}
	}
	if cap(s.matches) < n {
		s.matches = make([]retrievalMatch, n)
		s.index = make(retrievalIndex, 2*n)
		return s
	}
	s.matches = s.matches[:n]
	s.index = s.index[:2*n]
	clear(s.index)
	return s
}

func (s *retrievalScratch) release() {
	if cap(s.matches) <= _maxPooledRetrievalKeys {
		_retrievalPool.Put(s)
	}
}

// At most half the slots are occupied, so even a miss reaches an empty slot.
func (idx retrievalIndex) slot(keys [][]byte, key []byte) uint64 {
	i := maphash.Bytes(_retrievalSeed, key) % uint64(len(idx))
	for idx[i] != 0 && !bytes.Equal(keys[idx[i]-1], key) {
		i++
		if i == uint64(len(idx)) {
			i = 0
		}
	}
	return i
}

func indexRetrievalKeys(keys [][]byte, matches []retrievalMatch, firstByKey retrievalIndex) {
	for i := len(keys) - 1; i >= 0; i-- {
		matches[i].pending = i + 1
		if firstByKey != nil {
			slot := firstByKey.slot(keys, keys[i])
			matches[i].next = firstByKey[slot]
			firstByKey[slot] = i + 1
			continue
		}
		for j := i + 1; j < len(keys); j++ {
			if bytes.Equal(keys[i], keys[j]) {
				matches[i].next = j + 1
				break
			}
		}
	}
}

func (resp *response) retrievalSlot(
	want []byte,
	valueLen int,
	matches []retrievalMatch,
	firstByKey retrievalIndex,
) (*GetResult, error) {
	if resp.getOneDst != nil {
		if !bytes.Equal(resp.getOneKey, want) {
			return nil, fmt.Errorf("unexpected VALUE key: %w", ErrMalformedResponse)
		}
		return resp.getOneDst, nil
	}
	var head int
	if firstByKey != nil {
		head = firstByKey[firstByKey.slot(resp.getKeys, want)]
	} else {
		for i, key := range resp.getKeys {
			if bytes.Equal(key, want) {
				head = i + 1
				break
			}
		}
	}
	if head == 0 {
		return nil, fmt.Errorf("unexpected VALUE key: %w", ErrMalformedResponse)
	}
	first := &matches[head-1]
	i := first.pending
	if i == 0 {
		return nil, fmt.Errorf("duplicate VALUE for key: %w", ErrMalformedResponse)
	}
	first.pending = matches[i-1].next
	if i == head {
		return resp.getSlot(i - 1), nil
	}
	// Later wire hits may have different lengths.
	const unknownLength = 0
	return resp.independentRetrievalSlot(matches, head, i, valueLen, unknownLength), nil
}

func (resp *response) getSlot(i int) *GetResult {
	if resp.getIdx != nil {
		i = resp.getIdx[i]
	}
	return &resp.getDst[i]
}

const (
	_retrievalReuse     = 0
	_retrievalDetach    = -1
	_retrievalScanLimit = 64
)

func (resp *response) independentRetrievalSlot(
	matches []retrievalMatch,
	head, i, valueLen, tailLen int,
) *GetResult {
	dst := resp.getSlot(i - 1)
	if i == matches[head-1].next && len(matches) > _retrievalScanLimit {
		resp.planDuplicateBuffers(matches, head, valueLen, tailLen)
	}
	switch matches[i-1].pending {
	case _retrievalDetach:
		dst.Value = nil
		return dst
	case _retrievalReuse:
		return dst
	}
	if cap(dst.Value) > 0 {
		for j := head; j != i; j = matches[j-1].next {
			if overlapsGetValue(dst.Value, resp.getSlot(j-1).Value) {
				dst.Value = nil
				break
			}
		}
	}
	return dst
}

// Called once, at the second hit (wire or synthesized). The first slot has
// already been filled and must win. Reserve disjoint capacities for the rest;
// a later growth can only replace a reservation with independent storage.
func (resp *response) planDuplicateBuffers(matches []retrievalMatch, head, valueLen, tailLen int) {
	count := 0
	for j := matches[head-1].next; j != 0; j = matches[j-1].next {
		if cap(resp.getSlot(j-1).Value) > 0 {
			count++
		}
	}
	if count < _retrievalScanLimit {
		return
	}
	first := resp.getSlot(head - 1).Value
	order := make([]int, 0, count)
	for j := matches[head-1].next; j != 0; j = matches[j-1].next {
		value := resp.getSlot(j - 1).Value
		// At END every remaining copy has the same known length. A buffer
		// that must grow cannot conflict with any other reservation.
		need := tailLen
		if j == matches[head-1].next {
			need = valueLen
		}
		if cap(value) == 0 {
			continue
		}
		if cap(value) < need || overlapsGetValue(first, value) {
			matches[j-1].pending = _retrievalDetach
			continue
		}
		order = append(order, j-1)
	}
	address := func(i int) uintptr { return pipelineValueAddress(&resp.getSlot(i).Value[:1][0]) }
	slices.SortFunc(order, func(i, j int) int { return cmp.Compare(address(i), address(j)) })
	var end uintptr
	for _, i := range order {
		start := address(i)
		if start < end {
			matches[i].pending = _retrievalDetach
			continue
		}
		matches[i].pending = _retrievalReuse
		end = start + uintptr(cap(resp.getSlot(i).Value))
	}
}

func overlapsGetValue(a, b []byte) bool {
	if cap(a) == 0 || cap(b) == 0 {
		return false
	}
	// Nonzero capacity identifies real backing storage even when len is zero.
	// Compare the half-open writable ranges as integers: no address is retained,
	// converted back to a pointer, or dereferenced.
	startA := uintptr(
		unsafe.Pointer(unsafe.SliceData(a)),
	) // #nosec G103 -- address comparison only
	startB := uintptr(
		unsafe.Pointer(unsafe.SliceData(b)),
	) // #nosec G103 -- address comparison only
	return startA < startB+uintptr(cap(b)) && startB < startA+uintptr(cap(a))
}

// A server may emit fewer VALUE frames than there are requests for a key.
// Preserve all frames it did send, and fill remaining duplicates from the first
// hit. A key with no frame at all stays a miss in all its slots.
func (resp *response) fillRetrievalDuplicates(matches []retrievalMatch, remaining int) error {
	for i, match := range matches {
		if match.pending <= 0 || match.pending == i+1 {
			continue
		}
		src := resp.getSlot(i)
		for j := match.pending; j != 0; j = matches[j-1].next {
			if remaining >= 0 {
				if len(src.Value) > remaining {
					return udpReplyBudgetError(resp.udpReplyBudget())
				}
				remaining -= len(src.Value)
			}
			dst := resp.independentRetrievalSlot(matches, i+1, j, len(src.Value), len(src.Value))
			buf := takeValueBuffer(dst.Value, len(src.Value))
			copy(buf, src.Value)
			*dst = GetResult{Found: true, Flags: src.Flags, CAS: src.CAS, Value: buf}
		}
	}
	return nil
}

// sliceReader can return a line that is only valid until the next read.
type sliceReader interface {
	readSlice(delim byte) ([]byte, error)
}

type framedValueIntoReader interface {
	readFramedValueInto(dst []byte) error
}

func readFramedValueIntoFrom(r io.Reader, dst []byte) error {
	if br, ok := r.(*bufio.Reader); ok {
		return readFramedValueIntoBufio(br, dst)
	}
	if _, err := io.ReadFull(r, dst); err != nil {
		return err
	}
	return readCRLF(r)
}

func readFramedValueIntoBufio(r *bufio.Reader, dst []byte) error {
	for len(dst) > 0 {
		n, err := r.Read(dst)
		dst = dst[n:]
		if err != nil {
			if errors.Is(err, io.EOF) && len(dst) > 0 {
				return io.ErrUnexpectedEOF
			}
			return err
		}
	}
	b0, err := r.ReadByte()
	if err != nil {
		return err
	}
	b1, err := r.ReadByte()
	if err != nil {
		return err
	}
	if b0 != '\r' || b1 != '\n' {
		return fmt.Errorf("data block missing CRLF: %w", ErrMalformedResponse)
	}
	return nil
}

func readCRLF(r io.Reader) error {
	b0, err := readOneByte(r)
	if err != nil {
		return err
	}
	b1, err := readOneByte(r)
	if err != nil {
		return err
	}
	if b0 != '\r' || b1 != '\n' {
		return fmt.Errorf("data block missing CRLF: %w", ErrMalformedResponse)
	}
	return nil
}

func readOneByte(r io.Reader) (byte, error) {
	if br, ok := r.(*bufio.Reader); ok {
		return br.ReadByte()
	}
	var b [1]byte
	_, err := io.ReadFull(r, b[:])
	return b[0], err
}

func framedValueSize(n int) (int, error) {
	const trailer = len("\r\n")
	if n < 0 || n > math.MaxInt-trailer {
		return 0, fmt.Errorf("invalid framed data block size: %w", ErrMalformedResponse)
	}
	return n + trailer, nil
}

func readValueInto(rr protocolReader, dst []byte, n int) ([]byte, error) {
	if frame, ok := rr.(*byteFrame); ok {
		value, err := frame.readValueView(n)
		if err != nil {
			return dst, err
		}
		dst = takeValueBuffer(dst, n)
		copy(dst, value)
		return dst, nil
	}
	if _, err := framedValueSize(n); err != nil {
		return dst, err
	}
	dst = takeValueBuffer(dst, n)
	return dst, readFramedValueInto(rr, dst)
}

func readFramedValueInto(rr protocolReader, dst []byte) error {
	if fr, ok := rr.(framedValueIntoReader); ok {
		return fr.readFramedValueInto(dst)
	}
	need, err := framedValueSize(len(dst))
	if err != nil {
		return err
	}
	payload, err := rr.readExact(need)
	if err != nil {
		return err
	}
	value, err := dataBlockValue(payload, uint64(len(dst)))
	if err != nil {
		return err
	}
	copy(dst, value)
	return nil
}

// mapStatusLine accepts want, else a known protocol error, else ErrMalformedResponse.
func mapStatusLine(resp *response, want []byte) error {
	if resp.endIndicator == _endIndicatorNoReply {
		return nil
	}
	if n := len(resp.rawLines); n != 1 {
		return fmt.Errorf("expect only 1 line, but got %d: %w", n, ErrMalformedResponse)
	}

	line := resp.rawLines[0]
	if bytes.Equal(line, want) || bytes.Equal(trimCRLF(line), trimCRLF(want)) {
		return nil
	}
	if err := forecastCommonFaultLine(line); err != nil {
		return err
	}

	return fmt.Errorf("unexpected status line: %w", ErrMalformedResponse)
}

func mapDeletedReply(resp *response) error {
	return mapStatusLine(resp, _DeletedCRLFBytes)
}

func mapTouchedReply(resp *response) error {
	return mapStatusLine(resp, _TouchedCRLFBytes)
}

func readerBuffered(rr protocolReader) int {
	type withBuf interface{ buffered() int }
	if b, ok := rr.(withBuf); ok {
		return b.buffered()
	}
	return -1
}

// ensureNoTrailingBytes reports ErrMalformedResponse when unread reply bytes
// remain after a complete response wave. n < 0 means the reader cannot report
// buffered size and the check is skipped.
func ensureNoTrailingBytes(rr any) error {
	type withBuf interface{ buffered() int }
	n := -1
	switch v := rr.(type) {
	case withBuf:
		n = v.buffered()
	case protocolReader:
		n = readerBuffered(v)
	}
	if n > 0 {
		return fmt.Errorf("trailing bytes after response: %w", ErrMalformedResponse)
	}
	return nil
}

func refreshReadDeadlineIfIdle(resp *response, rr protocolReader) error {
	if resp == nil || resp.readConn == nil {
		return nil
	}
	ctx := resp.readCtx
	// Leave the cancellation deadline intact and avoid rearming for buffered reads.
	canceled := ctx != nil && ctx.Err() != nil
	if canceled || readerBuffered(rr) > 0 {
		return nil
	}
	armed, err := selectProximateDeadline(
		ctx,
		resp.readConn,
		resp.readTimeout,
		time.Now,
		true, /* isRead */
	)
	if err != nil {
		return wrapTransport(err)
	}
	// If cancel raced the setter, the watcher may have run before it.
	// Restore the expired deadline before the next read can start.
	if armed && ctx != nil && ctx.Err() != nil {
		return wrapTransport(resp.readConn.setReadDeadline(time.Now()))
	}
	return nil
}
