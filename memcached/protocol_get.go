package memcached

import (
	"bytes"
	"fmt"
	"math"
)

func pickKey(keys [][]byte) []byte {
	if len(keys) == 1 {
		return keys[0]
	}
	return nil
}

// encodeGetsCommand encodes get/gets <key>* [extra…]\r\n.
func encodeGetsCommand(command string, extra []string, keys ...[]byte) (*request, error) {
	b := newProtocolBuilder()
	defer b.release()
	cmd := b.addVerb(command)

	for _, key := range keys {
		b.addKey(key, false /* binary */)
	}
	if err := validTextExtras(extra); err != nil {
		return nil, err
	}
	b.appendExtraTokens(extra)
	b.AddCRLF()
	return b.request(cmd, pickKey(keys))
}

// buildGetsCommand encodes get/gets and reads until END (auth and tests).
func buildGetsCommand(command string, keys ...[]byte) (*request, *response, error) {
	req, err := encodeGetsCommand(command, nil, keys...)
	if err != nil {
		return nil, nil, err
	}
	resp := buildSpecEndLineResponse(_EndCRLFBytes, len(keys)*2+1)
	return req, resp, nil
}

// encodeGetCommand encodes get/gets/gat/gats for a single key without a keys slice.
func encodeGetCommand(
	command string,
	expiry Exptime,
	key []byte,
	extra []string,
) (*request, error) {
	b := newProtocolBuilder()
	defer b.release()
	cmd := b.addVerb(command)
	if bytes.Equal(cmd, _GatBytes) || bytes.Equal(cmd, _GatsBytes) {
		if err := validateExptime(expiry); err != nil {
			return nil, err
		}
		b.AddInt64(expiryToken(expiry))
	}
	b.addKey(key, false /* binary */)
	if err := validTextExtras(extra); err != nil {
		return nil, err
	}
	b.appendExtraTokens(extra)
	b.AddCRLF()
	return b.request(cmd, key)
}

// encodeGetAndTouchesCommand encodes gat/gats <exptime> <key>* [extra…]\r\n.
func encodeGetAndTouchesCommand(
	command string,
	expiry Exptime,
	extra []string,
	keys ...[]byte,
) (*request, error) {
	if err := validateExptime(expiry); err != nil {
		return nil, err
	}
	b := newProtocolBuilder()
	defer b.release()
	cmd := b.addVerb(command)
	b.AddInt64(expiryToken(expiry))

	for _, key := range keys {
		b.addKey(key, false /* binary */)
	}
	if err := validTextExtras(extra); err != nil {
		return nil, err
	}
	b.appendExtraTokens(extra)
	b.AddCRLF()
	return b.request(cmd, pickKey(keys))
}

// parseValueItems reads VALUE/data pairs ending with END.
func parseValueItems(lines [][]byte, withCAS bool) (_ []Item, err error) {
	n := len(lines)
	if n%2 == 0 {
		return nil, fmt.Errorf("want odd lines, got %d: %w", n, ErrMalformedResponse)
	}

	items := make([]Item, 0, (n/2)+1)
	pairs := lines[:n-1]

	for len(pairs) >= 2 {
		line := trimCRLF(pairs[0])
		raw := pairs[1]
		pairs = pairs[2:]
		if !bytes.HasPrefix(line, _ValueSpaceBytes) {
			return nil, fmt.Errorf("unexpected retrieval line: %w", ErrMalformedResponse)
		}

		var item Item
		dataLen, err := parseValueLine(line, &item, withCAS)
		if err != nil {
			return nil, err
		}

		item.Value, err = dataBlockValue(raw, dataLen)
		if err != nil {
			return nil, err
		}

		items = append(items, item)
	}

	return items, nil
}

// dataBlockValue slices a length-framed VALUE/VA body to the declared size, not by trimming CRLF.
func dataBlockValue(raw []byte, size uint64) ([]byte, error) {
	if uint64(len(raw)) == size+2 && bytes.HasSuffix(raw, _CRLFBytes) {
		return raw[:size], nil
	}
	return nil, fmt.Errorf("data block length mismatch: %w", ErrMalformedResponse)
}

// parseValueLine fills item from VALUE <key> <flags> <bytes> [cas] and owns the key.
func parseValueLine(line []byte, item *Item, withCas bool) (dataLen uint64, err error) {
	return parseValueLineInto(line, item, withCas, true /* copyKey */)
}

// parseValueLineBorrowed fills item while leaving Key backed by line.
// Callers must copy Key before their next read invalidates line.
func parseValueLineBorrowed(line []byte, item *Item, withCas bool) (dataLen uint64, err error) {
	return parseValueLineInto(line, item, withCas, false /* copyKey */)
}

func parseValueLineInto(
	line []byte,
	item *Item,
	withCas, copyKey bool,
) (dataLen uint64, err error) {
	rest, ok := bytes.CutPrefix(line, _ValueSpaceBytes)
	key, rest, _ := bytes.Cut(rest, _SpaceBytes)
	if !ok || len(key) == 0 {
		return 0, fmt.Errorf("empty VALUE key: %w", ErrMalformedResponse)
	}
	flagsToken, rest, _ := bytes.Cut(rest, _SpaceBytes)
	flags, err := parseUintFromBytesWidth(flagsToken, _wireBitsUint32)
	if len(flagsToken) == 0 || err != nil {
		return 0, fmt.Errorf("invalid flags: %w", ErrMalformedResponse)
	}
	length, cas, hasCAS := bytes.Cut(rest, _SpaceBytes)
	dataLen, err = parseBodyLength(length)
	if err != nil {
		return 0, fmt.Errorf("invalid data length: %w", ErrMalformedResponse)
	}
	if withCas && len(cas) == 0 {
		return 0, fmt.Errorf("missing CAS field: %w", ErrMalformedResponse)
	}
	if hasCAS != withCas || bytes.IndexByte(cas, ' ') >= 0 {
		return 0, fmt.Errorf("invalid VALUE line: %w", ErrMalformedResponse)
	}
	if withCas {
		item.CAS, err = parseUintFromBytes(cas)
		if err != nil {
			return 0, fmt.Errorf("invalid CAS: %w", ErrMalformedResponse)
		}
	}
	item.Flags = uint32(flags) // #nosec G115 -- width-32 parse guarantees range
	if copyKey {
		item.Key = append(item.Key[:0], key...)
	} else {
		item.Key = key
	}
	return dataLen, nil
}

// parseValueDataLen reads only the <bytes> field from a VALUE header.
func parseValueDataLen(line []byte) (uint64, error) {
	const dataLenIndex = 3

	n := len(line)
	start := len(_ValueBytes)
	fieldStart := start
	nField := 0

	for i := start; i < n; i++ {
		if nField > 5 {
			return 0, fmt.Errorf("invalid VALUE line: %w", ErrMalformedResponse)
		}
		if line[i] != ' ' && i != n-1 {
			continue
		}
		if nField == dataLenIndex {
			return parseValueLengthField(line, fieldStart, i)
		}
		fieldStart = i + 1
		nField++
	}
	return 0, fmt.Errorf("invalid VALUE line: %w", ErrMalformedResponse)
}

// end points to the separator or the last digit when the length ends the line.
func parseValueLengthField(line []byte, start, end int) (uint64, error) {
	if line[end] != ' ' {
		end++
	}
	size, err := parseBodyLength(line[start:end])
	if err != nil {
		return 0, fmt.Errorf("invalid data length: %w", ErrMalformedResponse)
	}
	return size, nil
}

// parseBodyLength requires an explicit length; a zero-byte value still has a CRLF body.
func parseBodyLength(token []byte) (uint64, error) {
	if len(token) == 0 {
		return 0, fmt.Errorf("missing body length: %w", ErrMalformedResponse)
	}
	return parseUintFromBytesWidth(token, _wireBitsUint32)
}

// parseUintFromBytes decodes an ASCII unsigned integer. Empty input is 0.
func parseUintFromBytes(bs []byte) (uint64, error) {
	return parseUintFromBytesWidth(bs, _wireBitsUint64)
}

// parseUintFromBytesWidth decodes an ASCII unsigned integer constrained to bitSize
// bits (same range rule as strconv.ParseUint). Overflow and out-of-range values
// are rejected — never clamped.
func parseUintFromBytesWidth(bs []byte, bitSize int) (uint64, error) {
	if len(bs) == 0 {
		return 0, nil
	}
	if bitSize <= 0 || bitSize > 64 {
		return 0, fmt.Errorf("invalid uint bit size: %w", ErrMalformedResponse)
	}

	r := uint64(0)
	var maxVal uint64
	if bitSize == 64 {
		maxVal = math.MaxUint64
	} else {
		maxVal = uint64(1)<<uint(bitSize) - 1
	}
	for _, b := range bs {
		if b < '0' || b > '9' {
			return 0, fmt.Errorf("invalid uint number: %w", ErrMalformedResponse)
		}

		digit := uint64(b - '0')
		if r > (maxVal-digit)/10 {
			return 0, fmt.Errorf("uint number overflows %d-bit: %w", bitSize, ErrMalformedResponse)
		}
		r = r*10 + digit
	}

	return r, nil
}

// parseIntFromBytes decodes an ASCII signed integer. Empty input is 0.
func parseIntFromBytes(bs []byte) (int64, error) {
	if len(bs) == 0 {
		return 0, nil
	}
	neg := bs[0] == '-'
	if neg {
		bs = bs[1:]
		if len(bs) == 0 {
			return 0, fmt.Errorf("invalid int number: %w", ErrMalformedResponse)
		}
	}
	u, err := parseUintFromBytes(bs)
	if err != nil {
		return 0, err
	}
	if u > math.MaxInt64 {
		if !neg || u != uint64(math.MaxInt64)+1 {
			return 0, fmt.Errorf("int number overflows int64: %w", ErrMalformedResponse)
		}
		return math.MinInt64, nil
	}
	n := int64(u)
	if neg {
		return -n, nil
	}
	return n, nil
}
