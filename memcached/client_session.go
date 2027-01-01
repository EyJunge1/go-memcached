package memcached

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// Session exclusively holds one pooled stream connection for sequential
// operations on a single routed node. It must not be used concurrently.
// Client.Close aborts the underlying socket; the caller must still call
// Session.Close. If failover ejects the pinned node from routing, an operation
// returns ErrInvalidAddress and releases the checkout; it does not move the
// Session to another node. Membership changes invalidate a held Session,
// except that reordering the same servers with built-in rendezvous does not.
type Session struct {
	c       *Client
	node    *addr
	cn      wireConn
	version uint64

	running atomic.Bool
	closed  atomic.Bool
}

// Session checks out a connection for key's current node. Every later key must
// route to that node. Close returns a healthy connection to its pool. UDP does
// not support stream sessions.
func (c *Client) Session(ctx context.Context, key []byte) (*Session, error) {
	if c.uninitialized() {
		return nil, ErrClosed
	}
	if err := c.textOpErr(ctx); err != nil {
		return nil, err
	}
	wired, box := c.nsKey(key)
	defer putBuilderBox(box)
	if err := validateKeyAndValue(wired, nil); err != nil {
		return nil, err
	}
	node, version, err := c.pickSessionNode(wired)
	if err != nil {
		return nil, err
	}
	return c.sessionOnUsableAddr(ctx, node, &version)
}

// pickSessionNode captures the version with the routing snapshot, without
// holding the cluster lock while a custom selector runs.
func (c *Client) pickSessionNode(key []byte) (*addr, uint64, error) {
	if c.uninitialized() {
		return nil, 0, ErrClosed
	}
	c.mu.RLock()
	closed, addrs, picker, version := c.closed.Load(), c.addrs, c.picker, c.sessionVersion.Load()
	c.mu.RUnlock()
	if closed {
		return nil, 0, ErrClosed
	}
	_, node, err := pickAddrIndex(picker, c.liveAddrs(addrs), key)
	if err != nil {
		return nil, 0, fmt.Errorf("pick node: %w", err)
	}
	return node, version, nil
}

// Server returns the node held by the session.
func (s *Session) Server() Server {
	if s == nil || s.node == nil {
		return Server{}
	}
	return addrToServer(s.node)
}

// Run executes and releases a Pipeline on the held connection. Every queued
// key must route to this Session's node. A prepared Pipeline or a Pipeline
// for another client is rejected without consuming its queue. Early execution
// failures are returned with queued validation errors. Cluster.MaxWaveOps
// bounds each wave without releasing the connection between waves.
func (s *Session) Run(ctx context.Context, p *Pipeline) (err error) {
	var nOps int
	if s != nil && s.c != nil && s.c.observer() != nil {
		start := time.Now()
		defer func() { s.c.observeOp(ctx, start, OpPipeline, s.node, nOps, err) }()
	}
	if p == nil {
		return fmt.Errorf("nil pipeline: %w", ErrInvalidArgument)
	}
	if p.prepareErr != nil {
		return p.prepareErr
	}
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if p.prepared || p.c != s.c {
		return fmt.Errorf("pipeline belongs to another execution mode: %w", ErrInvalidArgument)
	}
	nOps = len(p.ops)
	defer p.release()
	if err = s.begin(); err != nil {
		return p.abortRun(err)
	}
	defer s.running.Store(false)
	if err = ctx.Err(); err != nil {
		return p.abortRun(err)
	}
	if len(p.ops) == 0 {
		return errors.Join(p.errs...)
	}
	if err = s.validateOps(p.ops); err != nil {
		return p.abortRun(err)
	}
	return errors.Join(append(p.errs, s.runPipelineWaves(ctx, p, p.ops, nil))...)
}

// RunPrepared executes a single-node PreparedBatch on the held connection,
// avoiding connection checkout, validation, encoding, and routing in the
// steady state. It uses the prepared waves without releasing the connection
// between them.
func (s *Session) RunPrepared(ctx context.Context, b *PreparedBatch) error {
	return s.runPrepared(ctx, b, nil, _useDefaultValues)
}

// RunPreparedValues executes a PreparedBatch with borrowed replacement
// storage values while retaining this session's dedicated connection. For a
// usable session and batch belonging to the same client, cancellation and
// replacement validation follow the same contract as PreparedBatch.RunValues.
func (s *Session) RunPreparedValues(ctx context.Context, b *PreparedBatch, values [][]byte) error {
	return s.runPrepared(ctx, b, values, _replaceValues)
}

func (s *Session) runPrepared(
	ctx context.Context,
	b *PreparedBatch,
	values [][]byte,
	replaceValues bool,
) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	var nOps int
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.c.observeOp(ctx, start, OpPipeline, s.node, nOps, err) }()
	}
	if err = s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	if b == nil {
		return ErrClosed
	}
	if err = b.begin(); err != nil {
		return err
	}
	defer b.running.Store(false)
	nOps = len(b.p.ops)
	if b.c != s.c {
		return fmt.Errorf("prepared batch belongs to another client: %w", ErrInvalidArgument)
	}
	if err = b.preflightRun(ctx, values, replaceValues); err != nil {
		failNotExecuted(b.p.ops, err)
		return err
	}
	if len(b.p.ops) == 0 {
		return nil
	}
	if len(b.groups) != 1 || b.groups[0].node.id() != s.node.id() {
		err := s.checkPin()
		if err == nil {
			err = fmt.Errorf(
				"prepared batch does not belong to session node: %w",
				ErrInvalidArgument,
			)
		}
		failNotExecuted(b.p.ops, err)
		return err
	}
	if replaceValues {
		defer b.restoreDefaultValues()
		if err = b.bindValues(values); err != nil {
			failNotExecuted(b.p.ops, err)
			return err
		}
	}
	resetPreparedBatch(b.p.ops)
	group := &b.groups[0]
	return s.runPipelineWaves(ctx, b.p, group.ops, group.cachedFrames())
}

func (s *Session) runPipelineWaves(
	ctx context.Context,
	p *Pipeline,
	ops []pipeOp,
	prepared []*pipelineFrameScratch,
) error {
	return p.runWaves(
		ctx,
		ops,
		prepared,
		func(wave []pipeOp, frames *pipelineFrameScratch) (bool, error) {
			if err := s.checkPin(); err != nil {
				failNotExecuted(wave, err)
				return true, err
			}
			err := p.runWaveOnConn(ctx, s.node, s.cn, wave, frames)
			s.afterRun(err)
			return pipelineWaveTerminal(err), pipelineCallerError(err)
		},
	)
}
