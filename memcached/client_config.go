package memcached

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

// GetConfigResult is one raw `config get <type>` payload (auto-discovery style).
// Body format is vendor-specific; typed cluster membership uses Cluster.AutoDiscovery.
type GetConfigResult struct {
	// Type is the config key requested (default "cluster").
	Type string
	// Body contains the CONFIG header line (including CRLF), the declared
	// payload bytes and their trailing CRLF, but not the END line. An END-only
	// reply leaves Body empty. A successful call may reuse Body's storage.
	Body []byte
}

// GetConfig runs raw `config get <type>` on the first live node.
// UDP returns ErrNotSupported before checkout. Empty typ defaults to "cluster".
// Replies larger than 128 KiB, including framing, are rejected.
// Prefer Cluster.AutoDiscovery for typed updates.
func (c *Client) GetConfig(ctx context.Context, typ string, dst *GetConfigResult) error {
	if dst == nil {
		return fmt.Errorf("config get dst: %w", ErrInvalidArgument)
	}
	if typ == "" {
		typ = "cluster"
	}
	if strings.ContainsAny(typ, " \r\n") {
		return fmt.Errorf("config type: %w", ErrInvalidArgument)
	}
	node, err := c.pickFirstLiveAddr()
	if err != nil {
		return err
	}
	if node.udp {
		return fmt.Errorf("config get over UDP: %w", ErrNotSupported)
	}
	cn, err := c.getConn(ctx, node)
	if err != nil {
		return wrapTransport(fmt.Errorf("alloc connection: %w", err))
	}
	var opErr error
	defer func() { finishDispatch(cn, opErr) }()

	cmd := "config get " + typ + "\r\n"
	stop, err := prepareOpIO(ctx, cn, c.rt.readTimeout, c.rt.writeTimeout)
	if err != nil {
		opErr = wrapTransport(err)
		return opErr
	}
	defer stop()
	if _, err = io.WriteString(cn, cmd); err != nil {
		opErr = wrapTransport(err)
		return opErr
	}
	if err = cn.Flush(); err != nil {
		opErr = wrapTransport(err)
		return opErr
	}
	body, err := readConfigGetBody(cn, typ)
	if err != nil {
		opErr = err
		return err
	}
	dst.Type = typ
	dst.Body = append(dst.Body[:0], body...)
	return nil
}

const _configGetResponseLimit = 128 << 10

func readConfigGetBody(cn wireConn, typ string) ([]byte, error) {
	const trailer = "\r\nEND\r\n"
	line, err := cn.readLine('\n')
	if err != nil {
		return nil, configGetReadError(err)
	}
	header, ok := bytes.CutSuffix(line, _CRLFBytes)
	if !ok || bytes.IndexByte(header, '\r') >= 0 {
		return nil, fmt.Errorf("config get invalid header framing: %w", ErrMalformedResponse)
	}
	if bytes.Equal(header, _EndBytes) {
		return nil, checkResponseBoundary(cn, nil)
	}
	if err := configGetStatusError(header); err != nil {
		return nil, checkResponseBoundary(cn, fmt.Errorf("config get: %w", err))
	}

	fields := bytes.SplitN(header, _SpaceBytes, 5)
	if len(fields) != 4 || !bytes.Equal(fields[0], []byte("CONFIG")) ||
		!bytes.Equal(fields[1], []byte(typ)) {
		return nil, fmt.Errorf("config get invalid CONFIG header: %w", ErrMalformedResponse)
	}
	if _, err := parseBodyLength(fields[2]); err != nil {
		return nil, fmt.Errorf("config get invalid flags: %w", ErrMalformedResponse)
	}
	n, err := parseBodyLength(fields[3])
	if err != nil {
		return nil, fmt.Errorf("config get invalid payload length: %w", ErrMalformedResponse)
	}
	if n > _configGetResponseLimit {
		return nil, fmt.Errorf(
			"config get response exceeds %d bytes: %w",
			_configGetResponseLimit,
			ErrMalformedResponse,
		)
	}
	frameSize := len(line) + int(n) + len(trailer)
	if frameSize > _configGetResponseLimit {
		return nil, fmt.Errorf(
			"config get response exceeds %d bytes: %w",
			_configGetResponseLimit,
			ErrMalformedResponse,
		)
	}

	// The payload is opaque and can contain newlines. Only the declared byte
	// count determines where to look for the protocol trailer.
	frame := make([]byte, frameSize)
	copy(frame, line)
	if _, err := io.ReadFull(cn, frame[len(line):]); err != nil {
		return nil, configGetReadError(err)
	}
	if !bytes.HasSuffix(frame, []byte(trailer)) {
		return nil, fmt.Errorf("config get invalid trailer: %w", ErrMalformedResponse)
	}
	if err := checkResponseBoundary(cn, nil); err != nil {
		return nil, err
	}
	// Preserve the raw header, payload, and its CRLF, but not the END line.
	return frame[:len(frame)-len(_EndCRLFBytes)], nil
}

func configGetStatusError(line []byte) error {
	end := bytes.IndexAny(line, " :")
	if end < 0 {
		end = len(line)
	}
	// Classify the status without retaining untrusted diagnostic text.
	switch string(line[:end]) {
	case "CLIENT_ERROR":
		return ErrClientError
	case "SERVER_ERROR":
		return ErrServerError
	case "ERROR":
		if end == len(line) {
			return ErrNonexistentCommand
		}
		return ErrCommandError
	default:
		return nil
	}
}

func configGetReadError(err error) error {
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("config get incomplete response: %w", ErrMalformedResponse)
	case errors.Is(err, ErrMalformedResponse):
		return fmt.Errorf("config get invalid response line: %w", ErrMalformedResponse)
	default:
		return fmt.Errorf("%w: config get read: %w", ErrTransport, err)
	}
}
