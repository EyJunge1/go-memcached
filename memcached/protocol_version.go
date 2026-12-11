package memcached

import (
	"bytes"
	"fmt"
)

// buildVersionCommand encodes version\r\n.
func buildVersionCommand() (*request, *response) {
	req := buildRequest(_VersionCmdBytes, nil, _VersionCRLFBytes)
	resp := buildLimitedLineResponse(1)
	return req, resp
}

// parseVersionInto copies the token after VERSION into dst.
func parseVersionInto(lines [][]byte, dst *[]byte) error {
	if dst == nil {
		return fmt.Errorf("version dst: %w", ErrInvalidArgument)
	}
	if len(lines) == 0 {
		*dst = (*dst)[:0]
		return fmt.Errorf("unexpected version: %w", ErrMalformedResponse)
	}
	line := trimCRLF(lines[0])
	version, rest, ok := bytes.Cut(line, _SpaceBytes)
	ver := bytes.TrimSpace(rest)
	if !ok || !bytes.Equal(version, _VersionBytes) || len(ver) == 0 {
		*dst = (*dst)[:0]
		if hit, ok := mapGlobalErrorLine(line, ""); ok {
			return hit.Err
		}
		return fmt.Errorf("invalid version line: %w", ErrMalformedResponse)
	}
	*dst = append((*dst)[:0], ver...)
	return nil
}

func mapVersionReply(resp *response) error {
	return parseVersionInto(resp.rawLines, resp.versionDst)
}
