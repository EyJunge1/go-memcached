package memcached

import (
	"bytes"
	"fmt"
)

var (
	_STATSpaceBytes   = []byte("STAT ")
	_PREFIXBytes      = []byte("PREFIX")
	_PREFIXSpaceBytes = []byte("PREFIX ")
	_DetailBytes      = []byte("detail")
)

// cutStatLine splits a STAT <key> <value> line.
func cutStatLine(line []byte) (key, val []byte, ok bool) {
	if line == nil || !bytes.HasPrefix(line, _STATSpaceBytes) {
		return nil, nil, false
	}
	rest := line[len(_STATSpaceBytes):]
	name, value, found := bytes.Cut(rest, _SpaceBytes)
	if !found || len(name) == 0 {
		return nil, nil, false
	}
	return name, value, true
}

func skipStatsNoise(trimmed []byte) bool {
	return bytes.Equal(trimmed, _EndBytes) ||
		bytes.Equal(trimmed, _RESETBytes) ||
		bytes.Equal(trimmed, _OKBytes) ||
		bytes.Equal(trimmed, _PREFIXBytes) ||
		bytes.HasPrefix(trimmed, _PREFIXSpaceBytes)
}

func appendStat(dst []Stat, name, val []byte) []Stat {
	if dst == nil {
		const initialStatCapacity = 8
		dst = make([]Stat, 0, initialStatCapacity)
	}
	n := len(dst)
	if n < cap(dst) {
		dst = dst[:n+1]
	} else {
		dst = append(dst, Stat{})
	}
	dst[n].Name = append(dst[n].Name[:0], name...)
	dst[n].Value = append(dst[n].Value[:0], val...)
	return dst
}

// buildStatsCommand encodes stats [arg...]\r\n and reads until END.
func buildStatsCommand(args []string) (*request, *response, error) {
	b := newProtocolBuilder().
		addLiteral(_StatsCmdBytes)

	defer b.release()

	for _, arg := range args {
		b.AddString(arg)
	}

	req, err := b.AddCRLF().request(_StatsCmdBytes, nil)
	if err != nil {
		return nil, nil, err
	}
	if len(args) == 1 && args[0] == "reset" {
		return req, buildLimitedLineResponse(1), nil
	}
	resp := buildSpecEndLineResponse(_EndCRLFBytes, 64)

	return req, resp, nil
}

// buildStatsDetailCommand encodes stats detail <mode>.
func buildStatsDetailCommand(mode string) (*request, *response, error) {
	b := newProtocolBuilder().addLiteral(_StatsCmdBytes).addLiteral(_DetailBytes).AddString(mode)
	defer b.release()
	req, err := b.AddCRLF().request(_StatsCmdBytes, nil)
	if err != nil {
		return nil, nil, err
	}
	if mode == "dump" {
		return req, buildSpecEndLineResponse(_EndCRLFBytes, 64), nil
	}
	return req, buildLimitedLineResponse(1), nil
}

func mapStatsResetReply(resp *response) error {
	if len(resp.rawLines) != 1 || !bytes.Equal(trimCRLF(resp.rawLines[0]), _RESETBytes) {
		return fmt.Errorf("expected RESET: %w", ErrMalformedResponse)
	}
	return nil
}

func mapStatsReply(resp *response) error {
	if resp.statsFilled {
		return nil
	}
	return parseStatsInto(resp.rawLines, resp.statsDst)
}

func mapStatsDetailDump(resp *response) error {
	if resp.statsFilled {
		return nil
	}
	return parseStatsDetailInto(resp.rawLines, resp.statsDst)
}

func consumeStatsLine(dst *[]Stat, line []byte, detail bool) error {
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	trimmed := trimCRLF(line)
	if bytes.Equal(trimmed, _EndBytes) ||
		bytes.Equal(trimmed, _RESETBytes) ||
		bytes.Equal(trimmed, _OKBytes) ||
		bytes.Equal(trimmed, _PREFIXBytes) {
		return nil
	}
	if bytes.HasPrefix(trimmed, _PREFIXSpaceBytes) {
		if !detail {
			return nil
		}
		rest := trimmed[len(_PREFIXSpaceBytes):]
		key, val, ok := bytes.Cut(rest, _SpaceBytes)
		if !ok {
			*dst = appendStat(*dst, rest, nil)
			return nil
		}
		*dst = appendStat(*dst, key, val)
		return nil
	}
	if key, val, ok := cutStatLine(trimmed); ok {
		*dst = appendStat(*dst, key, val)
		return nil
	}
	hit := mapWireLine(line, _wireStats)
	if hit.Class == _wireFault {
		return hit.Err
	}
	return fmt.Errorf("invalid stats line: %w", ErrMalformedResponse)
}

// parseStatsDetailInto copies PREFIX and STAT lines from a detail dump into dst.
func parseStatsDetailInto(lines [][]byte, dst *[]Stat) error {
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	acc := (*dst)[:0]
	for _, line := range lines {
		trimmed := trimCRLF(line)
		if bytes.Equal(trimmed, _EndBytes) {
			continue
		}
		if bytes.HasPrefix(trimmed, _PREFIXSpaceBytes) {
			rest := trimmed[len(_PREFIXSpaceBytes):]
			key, val, ok := bytes.Cut(rest, _SpaceBytes)
			if !ok {
				acc = appendStat(acc, rest, nil)
				continue
			}
			acc = appendStat(acc, key, val)
			continue
		}
		if key, val, ok := cutStatLine(trimmed); ok {
			acc = appendStat(acc, key, val)
			continue
		}
		hit := mapWireLine(line, _wireStats)
		if hit.Class == _wireFault {
			*dst = acc
			return hit.Err
		}
		*dst = acc
		return fmt.Errorf("invalid stats line: %w", ErrMalformedResponse)
	}
	*dst = acc
	return nil
}

// parseStatsInto copies STAT lines into dst, skipping END, RESET, OK, and PREFIX.
func parseStatsInto(lines [][]byte, dst *[]Stat) error {
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	acc := (*dst)[:0]
	for _, line := range lines {
		trimmed := trimCRLF(line)
		if skipStatsNoise(trimmed) {
			continue
		}
		if key, val, ok := cutStatLine(trimmed); ok {
			acc = appendStat(acc, key, val)
			continue
		}
		hit := mapWireLine(line, _wireStats)
		if hit.Class == _wireFault {
			*dst = acc
			return hit.Err
		}
		*dst = acc
		return fmt.Errorf("invalid stats line: %w", ErrMalformedResponse)
	}
	*dst = acc
	return nil
}
