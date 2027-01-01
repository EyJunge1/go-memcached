package memcached

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var _ resolver = (*autoDiscoveryResolver)(nil)

// ErrDiscoveryConfigID indicates a regressed ConfigID or an ID reused for a
// different node set. The client keeps its last accepted membership.
var ErrDiscoveryConfigID = errors.New("auto-discovery configuration ID rejected")

// autoDiscoveryResolver polls a config endpoint (ElastiCache / Memorystore / compatible) with
// `config get cluster` and returns the node list when ConfigID advances.
// ConfigID commits only after its membership has been accepted by the client.
type autoDiscoveryResolver struct {
	lifeCtx      context.Context
	conn         net.Conn
	rt           *runtime
	stop         context.CancelFunc
	br           *bufio.Reader
	endpoint     string
	connNet      string
	connAddr     string
	pendingNodes []*addr
	committed    []*addr

	configID atomic.Int64

	pendingID int64

	// pollMu serializes the client's Resolve -> apply -> commit transaction.
	pollMu sync.Mutex

	// pendingMu guards ConfigID staging and distinguishes an initial ID of zero
	// from the absence of a committed ID.
	pendingMu sync.Mutex

	// connMu guards the reused config endpoint connection.
	connMu  sync.Mutex
	dialing atomic.Bool // a timed-out custom dial may still be running
}

func newAutoDiscoveryResolver(endpoint string, rt *runtime) *autoDiscoveryResolver {
	lifeCtx, stop := context.WithCancel(context.Background())
	return &autoDiscoveryResolver{
		endpoint: strings.TrimSpace(endpoint),
		rt:       rt,
		lifeCtx:  lifeCtx,
		stop:     stop,
	}
}

// Resolve dials (or reuses) the config endpoint and parses `config get cluster`.
// Spec is ignored; the endpoint is fixed at construction (ResolveSpec / first Server).
// A new ConfigID is staged for the caller to commit after accepting membership.
// A repeated ConfigID is a no-op only for the same discovered node set.
func (r *autoDiscoveryResolver) Resolve(ctx context.Context, _ string) ([]*addr, error) {
	if r == nil || r.endpoint == "" {
		return nil, fmt.Errorf("empty auto-discovery endpoint: %w", ErrInvalidAddress)
	}
	if r.lifeCtx.Err() != nil {
		return nil, ErrClosed
	}
	ctx, detach := withLifetime(ctx, r.lifeCtx)
	defer detach()
	ctx, cancel := context.WithTimeout(ctx, autoDiscoveryDialBudget(r.rt))
	defer cancel()

	endpoints, err := parseServerSpec(r.endpoint)
	if err != nil {
		return nil, err
	}
	if len(endpoints) != 1 {
		return nil, fmt.Errorf(
			"auto-discovery requires one config endpoint: %w",
			ErrInvalidAddress,
		)
	}
	endpoint := endpoints[0]
	if isUDPNetwork(endpoint.Network) {
		return nil, fmt.Errorf("auto-discovery on UDP: %w", ErrNotSupported)
	}
	if err := (defaultResolver{}).validateEndpoint(ctx, endpoint); err != nil {
		if r.lifeCtx.Err() != nil {
			return nil, ErrClosed
		}
		return nil, fmt.Errorf("auto-discovery config endpoint: %w", err)
	}

	cfg, err := r.fetchConfig(ctx, endpoint.Network, endpoint.Address)
	if err != nil {
		return nil, err
	}
	if len(cfg.Nodes) == 0 {
		return nil, fmt.Errorf("auto-discovery config empty: %w", ErrInvalidAddress)
	}

	addrs := make([]*addr, 0, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		addrs = append(
			addrs,
			newAddr("tcp", net.JoinHostPort(n.Host, strconv.FormatInt(n.Port, _wireDecimalBase))),
		)
	}
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	r.pendingNodes = nil
	if r.committed != nil {
		id := r.configID.Load()
		if cfg.ConfigID < id {
			return nil, fmt.Errorf(
				"%w: received %d after %d",
				ErrDiscoveryConfigID,
				cfg.ConfigID,
				id,
			)
		}
		if cfg.ConfigID == id {
			if sameAddrMembership(r.committed, addrs) || sameAddrSet(r.committed, addrs) {
				return nil, nil
			}
			return nil, fmt.Errorf(
				"%w: configuration %d changed node set",
				ErrDiscoveryConfigID,
				id,
			)
		}
	}
	r.pendingID = cfg.ConfigID
	r.pendingNodes = addrs
	return addrs, nil
}

func (r *autoDiscoveryResolver) fetchConfig(
	ctx context.Context,
	network, address string,
) (autoDiscoveryConfig, error) {
	if r.lifeCtx.Err() != nil {
		return autoDiscoveryConfig{}, ErrClosed
	}
	try := func(raw net.Conn, br *bufio.Reader) (autoDiscoveryConfig, error) {
		if err := ctx.Err(); err != nil {
			return autoDiscoveryConfig{}, err
		}
		stop := context.AfterFunc(ctx, func() { _ = abortSocket(raw) })
		defer stop()
		deadline, _ := ctx.Deadline()
		if err := raw.SetDeadline(deadline); err != nil {
			return autoDiscoveryConfig{}, fmt.Errorf(
				"%w: auto-discovery deadline: %w",
				ErrTransport,
				err,
			)
		}
		if _, err := io.WriteString(raw, "config get cluster\r\n"); err != nil {
			return autoDiscoveryConfig{}, fmt.Errorf(
				"%w: auto-discovery write: %w",
				ErrTransport,
				err,
			)
		}
		cfg, err := parseAutoDiscoveryConfig(br)
		if err == nil && br.Buffered() != 0 {
			return autoDiscoveryConfig{}, fmt.Errorf(
				"auto-discovery trailing bytes: %w",
				ErrMalformedResponse,
			)
		}
		return cfg, err
	}

	// Detach the reusable socket while it is in use. Close cancels the I/O via
	// lifeCtx, and connMu is never held across a dial, read, write, or close.
	r.connMu.Lock()
	cached, br := r.conn, r.br
	matches := r.connNet == network && r.connAddr == address
	r.conn, r.br = nil, nil
	r.connMu.Unlock()
	if cached != nil {
		if matches {
			if cfg, err := try(cached, br); err == nil {
				return cfg, r.cacheConfigConn(ctx, network, address, cached, br)
			}
		}
		_ = abortSocket(cached)
	}

	raw, err := r.dialConfigEndpoint(ctx, network, address)
	if err != nil {
		if raw != nil {
			_ = abortSocket(raw)
		}
		if r.lifeCtx.Err() != nil {
			return autoDiscoveryConfig{}, ErrClosed
		}
		return autoDiscoveryConfig{}, fmt.Errorf("%w: auto-discovery dial: %w", ErrTransport, err)
	}
	if raw == nil {
		return autoDiscoveryConfig{}, fmt.Errorf(
			"auto-discovery dial returned no connection: %w",
			ErrTransport,
		)
	}
	br = bufio.NewReader(raw)
	cfg, err := try(raw, br)
	if err != nil {
		_ = abortSocket(raw)
		if r.lifeCtx.Err() != nil {
			return autoDiscoveryConfig{}, ErrClosed
		}
		if ctx.Err() != nil {
			return autoDiscoveryConfig{}, ctx.Err()
		}
		return autoDiscoveryConfig{}, err
	}
	return cfg, r.cacheConfigConn(ctx, network, address, raw, br)
}

func (r *autoDiscoveryResolver) cacheConfigConn(
	ctx context.Context,
	network, address string,
	raw net.Conn,
	br *bufio.Reader,
) error {
	r.connMu.Lock()
	if r.lifeCtx.Err() != nil {
		r.connMu.Unlock()
		_ = abortSocket(raw)
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		r.connMu.Unlock()
		_ = abortSocket(raw)
		return err
	}
	previous := r.conn
	r.conn, r.br = raw, br
	r.connNet, r.connAddr = network, address
	r.connMu.Unlock()
	if previous != nil {
		_ = abortSocket(previous)
	}
	return nil
}

func (r *autoDiscoveryResolver) dialConfigEndpoint(
	ctx context.Context,
	network, address string,
) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.lifeCtx.Err() != nil {
		return nil, ErrClosed
	}
	dial := r.rt.dialContext
	if dial == nil {
		dial = defaultRawDial(r.rt.keepAlive)
		if network != "unix" {
			return dial(ctx, network, address)
		}
	}
	// A custom dial can call Close or ignore its context; Unix path checks
	// can also block in the filesystem. Keep one slot until abandoned work
	// returns, so subsequent polls cannot pile up.
	const dialIdle, dialRunning = false, true
	if !r.dialing.CompareAndSwap(dialIdle, dialRunning) {
		return nil, errors.New("previous auto-discovery dial is still running")
	}
	type result struct {
		conn net.Conn
		err  error
	}
	done := make(chan result)
	go func() {
		defer r.dialing.Store(dialIdle)
		var raw net.Conn
		err := ctx.Err()
		if err == nil && network == "unix" {
			err = checkUnixSocketMode(address, r.rt.unixSocketAnyMode, r.rt.unixSocketMaxMode)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			raw, err = dial(ctx, network, address)
		}
		select {
		case done <- result{conn: raw, err: err}:
		case <-ctx.Done():
			if raw != nil {
				_ = abortSocket(raw)
			}
		}
	}()
	select {
	case result := <-done:
		if err := ctx.Err(); err != nil {
			if result.conn != nil {
				_ = abortSocket(result.conn)
			}
			return nil, err
		}
		return result.conn, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *autoDiscoveryResolver) closeConn() {
	r.stop()
	r.connMu.Lock()
	cached := r.conn
	r.conn, r.br = nil, nil
	r.connMu.Unlock()
	if cached != nil {
		_ = abortSocket(cached)
	}
}

func (r *autoDiscoveryResolver) commitPending() {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	if r.pendingNodes == nil {
		return
	}
	r.committed = r.pendingNodes
	r.configID.Store(r.pendingID)
	r.pendingNodes = nil
}

func (r *autoDiscoveryResolver) clearPending() {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	r.pendingNodes = nil
}

func (r *autoDiscoveryResolver) pendingConfigID() int64 {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	if r.pendingNodes != nil {
		return r.pendingID
	}
	return r.configID.Load()
}

func autoDiscoveryDialBudget(rt *runtime) time.Duration {
	d := 3 * time.Second
	if rt != nil {
		if rt.dialTimeout > 0 {
			d = rt.dialTimeout
		}
		if rt.readTimeout > 0 && rt.readTimeout > d {
			d = rt.readTimeout
		}
	}
	return d
}

// autoDiscoveryConfig is one `config get cluster` payload.
type autoDiscoveryConfig struct {
	Nodes    []autoDiscoveryNode
	ConfigID int64
}

type autoDiscoveryNode struct {
	Host string
	Port int64
}

// parseAutoDiscoveryConfig reads a CONFIG cluster response from r.
//
// Wire shape (config get cluster):
//
//	CONFIG cluster 0 <nbytes>\r\n
//	<config-id>\n
//	host|ip|port host|ip|port ...\n\r\n
//	END\r\n
//
// nbytes counts the payload, including its LFs, but not the following
// protocol CRLF or END. Compatible endpoints may use CRLF within the payload.
func parseAutoDiscoveryConfig(r *bufio.Reader) (autoDiscoveryConfig, error) {
	const trailer = "\r\nEND\r\n"
	var out autoDiscoveryConfig
	remaining := _autoDiscoveryResponseLimit
	readLine := func() (string, error) { return readAutoDiscoveryLine(r, &remaining) }
	for {
		line, err := readLine()
		if err != nil {
			return out, err
		}
		if line == "" {
			continue
		}

		if len(line) > len("CONFIG") && strings.EqualFold(line[:len("CONFIG ")], "CONFIG ") {
			fields := strings.Fields(line)
			if len(fields) != 4 || !strings.EqualFold(fields[1], "cluster") {
				return out, fmt.Errorf("auto-discovery config header: %w", ErrMalformedResponse)
			}
			n, err := strconv.ParseUint(fields[3], _wireDecimalBase, _wireBitsUint32)
			if err != nil || n == 0 || remaining < len(trailer) ||
				n > uint64(remaining-len(trailer)) {
				return out, fmt.Errorf("auto-discovery config length: %w", ErrMalformedResponse)
			}
			frame := make([]byte, int(n)+len(trailer))
			if _, err := io.ReadFull(r, frame); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return out, fmt.Errorf(
						"auto-discovery truncated config frame: %w",
						ErrMalformedResponse,
					)
				}
				return out, fmt.Errorf("%w: auto-discovery read: %w", ErrTransport, err)
			}
			if !bytes.EqualFold(frame[n:], []byte(trailer)) {
				return out, fmt.Errorf(
					"auto-discovery config length or trailer mismatch: %w",
					ErrMalformedResponse,
				)
			}
			return parseAutoDiscoveryPayload(frame[:n])
		}
		if err := faultForStatusLine([]byte(line)); err != nil {
			return out, fmt.Errorf("auto-discovery config: %w", err)
		}
		return out, fmt.Errorf("auto-discovery unexpected line: %w", ErrMalformedResponse)
	}
}

func parseAutoDiscoveryPayload(payload []byte) (autoDiscoveryConfig, error) {
	idLine, nodesLine, ok := bytes.Cut(payload, []byte{'\n'})
	nodesLine = bytes.TrimSuffix(nodesLine, []byte{'\n'})
	if !ok || len(idLine) >= _protocolLineLimit || len(nodesLine) >= _protocolLineLimit ||
		bytes.ContainsRune(nodesLine, '\n') {
		return autoDiscoveryConfig{}, fmt.Errorf(
			"auto-discovery expected two payload lines: %w",
			ErrMalformedResponse,
		)
	}
	id, err := strconv.ParseInt(
		strings.TrimSpace(string(idLine)),
		_wireDecimalBase,
		_wireBitsInt64,
	)
	if err != nil {
		return autoDiscoveryConfig{}, fmt.Errorf(
			"auto-discovery config id: %w",
			ErrMalformedResponse,
		)
	}
	nodes, err := parseAutoDiscoveryNodes(string(nodesLine))
	if err != nil {
		return autoDiscoveryConfig{}, err
	}
	return autoDiscoveryConfig{ConfigID: id, Nodes: nodes}, nil
}

func parseAutoDiscoveryNodes(line string) ([]autoDiscoveryNode, error) {
	line = strings.TrimSpace(line)
	if line == "" {
		return nil, fmt.Errorf("auto-discovery nodes empty: %w", ErrMalformedResponse)
	}
	parts := strings.Fields(line)
	out := make([]autoDiscoveryNode, 0, len(parts))
	for _, part := range parts {
		fields := strings.Split(part, "|")
		if len(fields) < 3 {
			return nil, fmt.Errorf("auto-discovery invalid node: %w", ErrMalformedResponse)
		}
		host := strings.TrimSpace(fields[1])
		if host == "" {
			host = strings.TrimSpace(fields[0])
		}
		port, err := strconv.ParseInt(
			strings.TrimSpace(fields[2]),
			_wireDecimalBase,
			_wireBitsInt64,
		)
		if err != nil || port <= 0 || port > 65535 {
			return nil, fmt.Errorf("auto-discovery invalid port: %w", ErrMalformedResponse)
		}
		if host == "" {
			return nil, fmt.Errorf("auto-discovery empty host: %w", ErrMalformedResponse)
		}
		out = append(out, autoDiscoveryNode{Host: host, Port: port})
	}
	return out, nil
}

const _autoDiscoveryResponseLimit = 2 * _protocolLineLimit

func readAutoDiscoveryLine(r *bufio.Reader, remaining *int) (string, error) {
	if *remaining <= 0 {
		return "", fmt.Errorf("auto-discovery response too large: %w", ErrMalformedResponse)
	}
	line, err := readLimitedLine(r, '\n', min(_protocolLineLimit, *remaining))
	if err != nil {
		if errors.Is(err, ErrMalformedResponse) {
			return "", fmt.Errorf("auto-discovery: %w", err)
		}
		if errors.Is(err, io.EOF) && len(line) != 0 {
			return "", fmt.Errorf("auto-discovery unterminated line: %w", ErrMalformedResponse)
		}
		return "", fmt.Errorf("%w: auto-discovery read: %w", ErrTransport, err)
	}
	*remaining -= len(line)
	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	return string(line), nil
}
