package memcached

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

type (
	// Admin is the factory for On and All handles.
	// Get it from Client.Admin when Config.AllowAdmin is set.
	// Safe for concurrent use (delegates to Client).
	Admin struct {
		c *Client
	}

	// AdminNode runs admin commands on one configured member.
	// Safe for concurrent use (delegates to Client).
	AdminNode struct {
		c      *Client
		target Server
	}

	// AdminBroadcast runs the subset of admin ops that may hit every node.
	// Safe for concurrent use (delegates to Client).
	AdminBroadcast struct {
		c *Client
	}

	// AdminOpts adds optional tokens for verbosity and cache_memlimit.
	// NoReply means only that the noreply write was sent; no fault probe is made.
	// The connection is discarded because reply position cannot be proven.
	// Extra appends raw wire tokens before noreply.
	AdminOpts struct {
		// Extra appends raw wire tokens before noreply.
		Extra []string
		// NoReply adds noreply and discards the connection after send.
		NoReply bool
	}

	// StatsDetailMode is the on/off/dump argument to AdminNode.StatsDetail.
	// The zero value is invalid; it does not enable detail.
	StatsDetailMode uint8
)

// StatsDetailModeOn enables per-key stats detail. StatsDetailModeOff disables it.
// StatsDetailModeDump returns the current detail keys.
const (
	StatsDetailModeOn StatsDetailMode = iota + 1
	StatsDetailModeOff
	StatsDetailModeDump
)

// LRUMode is flat or segmented LRU. Other strings are rejected.
type LRUMode string

// LRUModeFlat and LRUModeSegmented are the accepted LRU modes.
const (
	LRUModeFlat      LRUMode = "flat"
	LRUModeSegmented LRUMode = "segmented"
)

// SlabsAutomoveMode is the slabs automove policy.
// The zero value is invalid. Pass SlabsAutomoveModeStandby, SlabsAutomoveModeNormal, or SlabsAutomoveModeAggressive.
type SlabsAutomoveMode uint8

// SlabsAutomoveModeStandby, SlabsAutomoveModeNormal, and SlabsAutomoveModeAggressive
// are the slabs automove policies. Wire values are 0/1/2 (see wire()).
const (
	SlabsAutomoveModeStandby SlabsAutomoveMode = iota + 1
	SlabsAutomoveModeNormal
	SlabsAutomoveModeAggressive
)

// wire returns the memcached slabs automove integer (0=standby, 1=normal, 2=aggressive).
func (m SlabsAutomoveMode) wire() (int, error) {
	switch m {
	case SlabsAutomoveModeStandby:
		return 0, nil
	case SlabsAutomoveModeNormal:
		return 1, nil
	case SlabsAutomoveModeAggressive:
		return 2, nil
	default:
		return 0, fmt.Errorf("slabs automove: %w", ErrInvalidArgument)
	}
}

// wire maps the mode onto the on/off/dump token stats detail expects.
func (m StatsDetailMode) wire() (string, error) {
	switch m {
	case StatsDetailModeOn:
		return "on", nil
	case StatsDetailModeOff:
		return "off", nil
	case StatsDetailModeDump:
		return "dump", nil
	default:
		return "", fmt.Errorf("stats detail: %w", ErrInvalidArgument)
	}
}

// Admin returns the admin factory. Config.AllowAdmin must be set.
// A nil, uninitialized, or closed client returns ErrClosed before the opt-in check.
func (c *Client) Admin() (*Admin, error) {
	if c.uninitialized() || c.closed.Load() {
		return nil, ErrClosed
	}
	if !c.rt.allowAdmin {
		return nil, ErrAdminNotEnabled
	}
	return &Admin{c: c}, nil
}

// On pins admin commands to one configured server.
// The returned handle is never nil; methods return ErrClosed when unbound.
func (a *Admin) On(server Server) *AdminNode {
	if a == nil || a.c == nil {
		return &AdminNode{}
	}
	return &AdminNode{c: a.c, target: server}
}

// Server returns the node this admin handle is pinned to.
func (a *AdminNode) Server() Server {
	if a == nil {
		return Server{}
	}
	return a.target
}

// All returns a handle for FlushAll, SetVerbosity, and SetCacheMemLimit on every node.
// Shutdown is not available here; use On(server). FlushAll needs AllowFlushAll.
// The returned handle is never nil; methods return ErrClosed when unbound.
func (a *Admin) All() *AdminBroadcast {
	if a == nil || a.c == nil {
		return &AdminBroadcast{}
	}
	return &AdminBroadcast{c: a.c}
}

func (a *AdminNode) preflight(ctx context.Context) error {
	if a == nil {
		return ErrClosed
	}
	return a.c.commandPreflight(ctx)
}

func (b *AdminBroadcast) preflight(ctx context.Context) error {
	if b == nil {
		return ErrClosed
	}
	return b.c.commandPreflight(ctx)
}

func (a *AdminNode) boundClient() (*Client, error) {
	if a == nil || a.c == nil {
		return nil, ErrClosed
	}
	return a.c, nil
}

// resolveTarget finds the configured member that matches the pinned AdminNode server.
// On success it also returns the bound client (never nil).
func (a *AdminNode) resolveTarget() (*addr, *Client, error) {
	c, err := a.boundClient()
	if err != nil {
		return nil, nil, err
	}
	if c.uninitialized() || c.closed.Load() {
		return nil, nil, ErrClosed
	}
	if a.target.Address == "" {
		return nil, nil, ErrAdminTargetRequired
	}
	node, err := c.configuredServer(a.target)
	if err != nil {
		return nil, nil, err
	}
	if node != nil {
		return node, c, nil
	}
	return nil, nil, fmt.Errorf("admin target %s: %w", a.target.Address, ErrInvalidAddress)
}

// targetPreflight checks the pinned target before the caller's context.
func (a *AdminNode) targetPreflight(ctx context.Context) (*addr, *Client, error) {
	node, c, err := a.resolveTarget()
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return node, c, nil
}

// doAdminOnAddr dispatches a validated admin command and maps the reply.
func (c *Client) doAdminOnAddr(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
) error {
	resp.afterRecv = parseAdminReply
	if err := c.dispatchToAddr(ctx, node, req, resp); err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// doAdminQuietOnAddr sends a validated noreply admin command.
func (c *Client) doAdminQuietOnAddr(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
) (err error) {
	start := time.Now()
	defer func() { c.observeOp(ctx, start, opName(req), node, 1, err) }()
	if err = c.sendQuietToAddr(
		withObserveSkip(ctx),
		node,
		req,
		resp,
		false, /* probeFault */
	); err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// SetVerbosity sets the log level on the bound node.
func (a *AdminNode) SetVerbosity(ctx context.Context, level int, opts AdminOpts) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if level < 0 {
		return fmt.Errorf("verbosity: %w", ErrInvalidArgument)
	}
	req, resp, err := buildVerbosityCommand(level, opts.Extra, opts.NoReply)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	if opts.NoReply {
		return c.doAdminQuietOnAddr(ctx, node, req, resp)
	}
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// ShutdownMode selects how the server stops.
// The zero value is invalid; callers must pass ShutdownModeImmediate or ShutdownModeGraceful.
type ShutdownMode int

const (
	// ShutdownModeImmediate stops the server without draining.
	ShutdownModeImmediate ShutdownMode = iota + 1
	// ShutdownModeGraceful asks the server to finish in-flight work first.
	ShutdownModeGraceful
)

func validShutdownMode(mode ShutdownMode) error {
	switch mode {
	case ShutdownModeImmediate, ShutdownModeGraceful:
		return nil
	default:
		return fmt.Errorf("shutdown mode: %w", ErrInvalidArgument)
	}
}

// Shutdown tells the bound server to stop. On() is required.
// A peer close is accepted only after the complete command has been sent.
// The command is not retried. Mode must be ShutdownModeImmediate or ShutdownModeGraceful.
func (a *AdminNode) Shutdown(ctx context.Context, mode ShutdownMode) (err error) {
	addr, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if err := validShutdownMode(mode); err != nil {
		return err
	}
	req, resp, err := buildShutdownCommand(mode == ShutdownModeGraceful)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	start := time.Now()
	defer func() { c.observeOp(ctx, start, OpShutdown, addr, 1, err) }()
	if isUDPNetwork(addr.Network) {
		return fmt.Errorf("shutdown over UDP: %w", ErrNotSupported)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	// Use an exclusive checkout: only a read-side close after a successful
	// flush is an acknowledgment. Do not retry an uncertain shutdown write.
	cn, err := c.getConn(ctx, addr)
	if err != nil {
		return wrapTransport(fmt.Errorf("shutdown checkout: %w", err))
	}
	defer func() {
		if err == nil {
			// The peer may close immediately after an explicit OK as well.
			finishConn(cn, ErrTransport)
			return
		}
		finishConn(cn, err)
	}()
	stop, err := prepareOpIO(ctx, cn, c.rt.readTimeout, c.rt.writeTimeout)
	if err != nil {
		return wrapTransport(err)
	}
	defer stop()
	if err = req.sendReady(ctx, cn); err != nil {
		return wrapTransport(fmt.Errorf("shutdown send: %w", err))
	}
	if err = resp.recvStandaloneReady(ctx, cn); err != nil {
		if ctx.Err() == nil && !cn.isClosed() && !errors.Is(err, net.ErrClosed) &&
			isShutdownClosed(err) {
			return nil
		}
		return wrapRecvError(fmt.Errorf("shutdown recv: %w", err))
	}
	return wrapRecvError(parseShutdownReply(resp))
}

// SetCacheMemLimit sets the runtime cache size in megabytes.
func (a *AdminNode) SetCacheMemLimit(ctx context.Context, megabytes uint32, opts AdminOpts) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	req, resp, err := buildCacheMemLimitCommand(megabytes, opts.Extra, opts.NoReply)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	if opts.NoReply {
		return c.doAdminQuietOnAddr(ctx, node, req, resp)
	}
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// RefreshCerts asks a TLS-enabled server to reload its certificate chain/key.
// New connections use the refreshed material; existing sockets are not interrupted.
// Node-local only (On); replies map OK / ERROR like other admin verbs.
func (a *AdminNode) RefreshCerts(ctx context.Context) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	req, resp, err := buildRefreshCertsCommand()
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// doAll validates and runs an admin command on one membership snapshot.
func (b *AdminBroadcast) doAll(
	ctx context.Context,
	quiet bool,
	build func() (*request, *response, error),
) (err error) {
	start := time.Now()
	sample, sampleResp, err := build()
	if err != nil {
		return err
	}
	op := opName(sample)
	releaseReqAndResp(sample, sampleResp)
	addrs, err := b.c.broadcastSnapshot(ctx)
	defer func() { b.c.observeOp(ctx, start, op, nil, len(addrs), err) }()
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	if quiet {
		err = b.c.broadcastNodes(
			withObserveSkip(ctx),
			addrs,
			func(runCtx context.Context, node *addr) error {
				req, resp, err := build()
				if err != nil {
					return err
				}
				defer releaseReqAndResp(req, resp)
				return b.c.sendQuietToAddr(runCtx, node, req, resp, false /* probeFault */)
			},
		)
	} else {
		err = b.c.broadcastRequest(
			ctx,
			addrs,
			func(ctx context.Context, node *addr, h *connHolder) error {
				req, resp, err := build()
				if err != nil {
					return err
				}
				defer releaseReqAndResp(req, resp)
				if err := b.c.sendOnConn(ctx, node, h, req, resp); err != nil {
					return err
				}
				return parseAdminReply(resp)
			},
		)
	}
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// SetVerbosity sets the log level on every configured node.
func (b *AdminBroadcast) SetVerbosity(ctx context.Context, level int, opts AdminOpts) error {
	if err := b.preflight(ctx); err != nil {
		return err
	}
	if level < 0 {
		return fmt.Errorf("verbosity: %w", ErrInvalidArgument)
	}
	return b.doAll(ctx, opts.NoReply, func() (*request, *response, error) {
		return buildVerbosityCommand(level, opts.Extra, opts.NoReply)
	})
}

// SetCacheMemLimit sets the cache size on every configured node.
func (b *AdminBroadcast) SetCacheMemLimit(
	ctx context.Context,
	megabytes uint32,
	opts AdminOpts,
) error {
	if err := b.preflight(ctx); err != nil {
		return err
	}
	return b.doAll(ctx, opts.NoReply, func() (*request, *response, error) {
		return buildCacheMemLimitCommand(megabytes, opts.Extra, opts.NoReply)
	})
}
