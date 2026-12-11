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
	if c == nil || c.closed.Load() {
		return nil, ErrClosed
	}
	wired, box := c.nsKey(key)
	defer putBuilderBox(box)
	if err := validateKeyAndValue(wired, nil); err != nil {
		return nil, err
	}
	node, err := c.pickNode(wired)
	if err != nil {
		return nil, err
	}
	return c.sessionOnAddr(ctx, node)
}

// sessionOnAddr checks out a stream connection for node.
func (c *Client) sessionOnAddr(ctx context.Context, node *addr) (*Session, error) {
	if c == nil || c.closed.Load() || node == nil {
		return nil, ErrClosed
	}
	if isUDPNetwork(node.Network) {
		return nil, fmt.Errorf("udp session: %w", ErrNotSupported)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cn, err := c.getConn(ctx, node)
	if err != nil {
		err = classifyDispatchAcquire(ctx, err)
		c.recordNodeOutcome(ctx, node, err)
		return nil, err
	}
	return &Session{
		c: c, node: node, cn: cn, version: c.sessionVersion.Load(),
	}, nil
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
// for another client is rejected without consuming its queue. A pre-canceled
// run returns any queued validation errors along with the context error.
func (s *Session) Run(ctx context.Context, p *Pipeline) (err error) {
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
	nOps := len(p.ops)
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.c.observeOp(ctx, start, OpPipeline, s.node, nOps, err) }()
	}
	defer p.release()
	if err = s.begin(); err != nil {
		failNotExecuted(p.ops, err)
		return err
	}
	defer s.running.Store(false)
	if err = ctx.Err(); err != nil {
		return p.abortRun(err)
	}
	if len(p.ops) == 0 {
		return errors.Join(p.errs...)
	}
	if err = s.validateOps(p.ops); err != nil {
		failNotExecuted(p.ops, err)
		return errors.Join(append(p.errs, err)...)
	}
	runErr := p.runConn(ctx, s.node, s.cn, p.ops)
	s.afterRun(runErr)
	return errors.Join(append(p.errs, runErr)...)
}

// RunPrepared executes a single-node PreparedBatch on the held connection,
// avoiding connection checkout, validation, encoding, and routing in the
// steady state.
func (s *Session) RunPrepared(ctx context.Context, b *PreparedBatch) error {
	return s.runPrepared(ctx, b, nil, false)
}

// RunPreparedValues executes a PreparedBatch with borrowed replacement
// storage values while retaining this session's dedicated connection. For a
// usable session and batch belonging to the same client, cancellation and
// replacement validation follow the same contract as PreparedBatch.RunValues.
func (s *Session) RunPreparedValues(ctx context.Context, b *PreparedBatch, values [][]byte) error {
	return s.runPrepared(ctx, b, values, true)
}

func (s *Session) runPrepared(ctx context.Context, b *PreparedBatch, values [][]byte, replaceValues bool) (err error) {
	if err = s.begin(); err != nil {
		return err
	}
	if err = b.begin(); err != nil {
		s.running.Store(false)
		return err
	}
	if s.c.observer() != nil {
		start, nOps := time.Now(), len(b.p.ops)
		defer func() { s.c.observeOp(ctx, start, OpPipeline, s.node, nOps, err) }()
	}
	defer s.running.Store(false)
	defer b.running.Store(false)
	if b.c != s.c {
		return fmt.Errorf("prepared batch belongs to another client: %w", ErrInvalidArgument)
	}
	if err = ctx.Err(); err != nil {
		failNotExecuted(b.p.ops, err)
		return err
	}
	if replaceValues {
		if err = b.validateValues(values); err != nil {
			failNotExecuted(b.p.ops, err)
			return err
		}
		for i, opIndex := range b.valueOps {
			b.p.ops[opIndex].req.body = values[i]
		}
		defer b.restoreDefaultValues()
	}
	if err := b.updateValueLengths(); err != nil {
		failNotExecuted(b.p.ops, err)
		return err
	}
	resetPreparedBatch(b.p.ops)
	if b.clusterVersion != b.c.clusterVersion.Load() ||
		b.healthVersion != b.c.healthVersion.Load() {
		if err := b.refreshRoutesContext(ctx); err != nil {
			failNotExecuted(b.p.ops, err)
			return err
		}
	}
	if len(b.p.ops) == 0 {
		return nil
	}
	if len(b.groups) != 1 || b.groups[0].node.id() != s.node.id() {
		err := s.checkPin()
		if err == nil {
			err = fmt.Errorf("prepared batch does not belong to session node: %w", ErrInvalidArgument)
		}
		failNotExecuted(b.p.ops, err)
		return err
	}
	group := &b.groups[0]
	if group.frames == nil {
		err = b.p.runConn(ctx, s.node, s.cn, group.ops)
	} else {
		err = b.p.runFrames(ctx, s.node, s.cn, group.ops, group.frames.frames)
	}
	s.afterRun(err)
	return err
}
