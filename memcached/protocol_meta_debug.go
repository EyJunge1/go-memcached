package memcached

import (
	"bytes"
	"fmt"
	"math"
	"time"
)

// metaDebugFlags is the encoded me flag set.
type metaDebugFlags struct {
	P     string
	L     string
	extra []string
	b     bool // key is Base64
}

var (
	_expBytes   = []byte("exp")
	_laBytes    = []byte("la")
	_casBytes   = []byte("cas")
	_fetchBytes = []byte("fetch")
	_yesBytes   = []byte("yes")
	_clsBytes   = []byte("cls")
	_sizeBytes  = []byte("size")
)

// buildMetaDebugCommand encodes me <key> [b]\r\n.
func buildMetaDebugCommand(key []byte, flags *metaDebugFlags) (*request, *response, error) {
	b := newProtocolBuilder()
	defer b.release()
	b.addLiteral(_MeBytes)
	b.addMetaKey(key, flags != nil && flags.b)
	if flags != nil {
		b.AddFlagBool("b", flags.b)
		b.AddFlagString("P", flags.P)
		b.AddFlagString("L", flags.L)
		b.appendExtraTokens(flags.extra)
	}
	b.AddCRLF()

	req, err := b.request(_MeBytes, key)
	if err != nil {
		return nil, nil, err
	}
	resp := buildSingleLineResponse()

	return req, resp, nil
}

// mapDebugReply parses me into debugDst while the connection is still held.
func mapDebugReply(resp *response) error {
	if resp.debugDst == nil {
		return fmt.Errorf("meta debug dst: %w", ErrInvalidArgument)
	}
	err := parseMetaItemDebug(resp.rawLines, resp.debugDst, resp.debugBinary)
	// Only parsed protocol outcomes belong on dst; zero means no status was parsed.
	status := resp.debugDst.Status
	parsedOutcome := err != nil && status != 0 && status.Err() != nil
	if parsedOutcome {
		return nil
	}
	return err
}

// parseMetaItemDebug reads ME <key> key=value… or EN.
func parseMetaItemDebug(lines [][]byte, item *MetaItemDebug, binaryKey bool) error {
	if len(lines) != 1 {
		return fmt.Errorf("invalid response: %w", ErrMalformedResponse)
	}

	line := lines[0]
	if err := forecastCommonFaultLine(line); err != nil {
		return err
	}

	trimmed := trimCRLF(line)
	if len(trimmed) == 0 {
		return fmt.Errorf("invalid response: %w", ErrMalformedResponse)
	}
	cd := trimmed
	var rest []byte
	if before, after, ok := bytes.Cut(trimmed, []byte{' '}); ok {
		cd = before
		rest = after
	}

	item.Status = metaStatusFromCD(cd)
	if err := item.Status.Err(); err != nil {
		return err
	}
	if !bytes.Equal(cd, _MEBytes) {
		return fmt.Errorf("unexpected meta debug status: %w", ErrMalformedResponse)
	}

	if len(rest) == 0 {
		return nil
	}
	keyTok := rest
	var fields []byte
	if i := bytes.IndexByte(rest, ' '); i >= 0 {
		keyTok = rest[:i]
		fields = rest[i+1:]
	}
	item.WireKey = append(item.WireKey[:0], keyTok...)
	item.KeyBase64 = binaryKey
	item.Key = item.WireKey
	if binaryKey {
		dst := item.Key
		if sameByteArray(dst, item.WireKey) {
			dst = nil
		}
		dec, derr := base64DecodeInto(dst, item.WireKey)
		if derr != nil {
			return fmt.Errorf("invalid me b key: %w", ErrMalformedResponse)
		}
		item.Key = dec
	}
	if len(fields) == 0 {
		return nil
	}
	return parseMetaDebugFields(fields, item)
}

func parseMetaDebugFields(fields []byte, item *MetaItemDebug) error {
	start := 0
	for i := 0; i <= len(fields); i++ {
		if i < len(fields) && fields[i] != ' ' {
			continue
		}
		if i == start {
			if i == len(fields) {
				return nil
			}
			start = i + 1
			continue
		}
		if err := applyMetaDebugField(fields[start:i], item); err != nil {
			return err
		}
		start = i + 1
	}
	return nil
}

func applyMetaDebugField(tok []byte, item *MetaItemDebug) error {
	before, after, ok := bytes.Cut(tok, []byte{'='})
	if !ok {
		return nil
	}
	key, val := before, after
	var err error
	switch {
	case bytes.Equal(key, _fetchBytes):
		item.HitBefore = bytes.Equal(val, _yesBytes)
		return nil
	case bytes.Equal(key, _expBytes), bytes.Equal(key, _laBytes):
		const limit = math.MaxInt64 / int64(time.Second)
		sec, parseErr := parseIntFromBytes(val)
		switch {
		case parseErr != nil || sec < -limit || sec > limit:
			err = ErrMalformedResponse
		case bytes.Equal(key, _expBytes):
			item.TTL = time.Duration(sec) * time.Second
		default:
			item.LastAccess = time.Duration(sec) * time.Second
		}
	case bytes.Equal(key, _casBytes):
		item.CAS, err = parseUintFromBytes(val)
	case bytes.Equal(key, _clsBytes):
		item.SlabClassID, err = parseUintFromBytesWidth(val, _wireBitsUint32)
	case bytes.Equal(key, _sizeBytes):
		item.Size, err = parseUintFromBytes(val)
	default:
		item.Fields = appendStatField(item.Fields, key, val)
		return nil
	}
	if len(val) == 0 || err != nil {
		return fmt.Errorf("invalid meta debug field %s: %w", key, ErrMalformedResponse)
	}
	return nil
}

func appendStatField(dst []DebugField, key, val []byte) []DebugField {
	n := len(dst)
	if n < cap(dst) {
		dst = dst[:n+1]
	} else {
		dst = append(dst, DebugField{})
	}
	dst[n].Key = append(dst[n].Key[:0], key...)
	dst[n].Value = append(dst[n].Value[:0], val...)
	return dst
}
