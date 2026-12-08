package memcached

import (
	"context"
	"fmt"
	"time"
)

// Store executes one storage command on the held connection. The key must
// route to the Session's node. Item.NoReply returns ErrInvalidArgument because
// noreply would make a reusable Session connection unsafe.
func (s *Session) Store(ctx context.Context, item Item) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if item.NoReply {
		return fmt.Errorf("session NoReply: %w", ErrInvalidArgument)
	}
	command, err := storeCommand(item.Mode)
	if err != nil {
		return err
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() {
			s.c.observeEvent(ctx, OpEvent{
				Op: string(command), Server: serverFromAddr(s.node), Duration: time.Since(start),
				Err: err, Keys: 1, Key: item.Key, RequestBytes: int64(len(item.Value)),
			})
		}()
	}
	if err = s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	key, keyBox, err := s.prepareKey(ctx, item.Key, item.Value)
	if err != nil {
		return err
	}
	flags, exp := item.Flags, item.Exp
	if item.Mode == StoreAppend || item.Mode == StorePrepend {
		flags, exp = 0, 0
	}
	var req *request
	var resp *response
	var buildErr error
	if item.Mode == StoreCAS {
		req, resp, buildErr = buildCASCommand(key, item.Value, flags, exp, item.CAS, item.Extra, false /* noReply */)
	} else {
		req, resp, buildErr = buildStorageCommand(command, key, item.Value, flags, exp, item.Extra, false /* noReply */)
	}
	if buildErr != nil {
		putBuilderBox(keyBox)
		return buildErr
	}
	req.adoptKeyBox(keyBox)
	resp.afterRecv = mapStorageReply
	defer releaseReqAndResp(req, resp)
	return s.execute(ctx, req, resp)
}

// GetMulti loads keys into dst on the held connection. len(dst) must equal len(keys).
// Every key must route to the Session's node. A miss leaves Found false and is
// not ErrNotFound. Prefer Get for a single key.
func (s *Session) GetMulti(ctx context.Context, keys [][]byte, dst []GetResult, opts GetOpts) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if len(keys) != len(dst) {
		return fmt.Errorf("get dst length %d != keys %d: %w", len(dst), len(keys), ErrInvalidArgument)
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.c.observeTextGet(ctx, start, s.node, opts, nil, len(keys), dst, nil, err) }()
	}
	if err := s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	wired, box, hdrp, err := s.c.wireGetKeys(keys)
	if err != nil {
		return err
	}
	defer releaseWiredGetKeys(box, hdrp)
	for _, k := range wired {
		if err := s.validateKey(k); err != nil {
			return err
		}
	}
	command, withCAS := getCommand(opts)
	var exp Exptime
	if opts.Touch != nil {
		exp = *opts.Touch
	}
	var req *request
	if command == "gats" || command == "gat" {
		req, err = encodeGetAndTouchesCommand(command, exp, opts.Extra, wired...)
	} else {
		req, err = encodeGetsCommand(command, opts.Extra, wired...)
	}
	if err != nil {
		return err
	}
	resp := buildRetrievalResponse(wired, nil, dst, withCAS)
	defer releaseReqAndResp(req, resp)
	return s.executeRetrieval(ctx, req, resp)
}

// Get retrieves one key on the held connection (text single-get; multi is GetMulti).
// A miss leaves dst.Found false and is not ErrNotFound. The key must route to
// the Session's node. Meta single-key get is Meta().Get.
func (s *Session) Get(ctx context.Context, key []byte, dst *GetResult, opts GetOpts) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if dst == nil {
		return fmt.Errorf("get dst: %w", ErrInvalidArgument)
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.c.observeTextGet(ctx, start, s.node, opts, key, 1, nil, dst, err) }()
	}
	if err := s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	wired, keyBox, err := s.prepareKey(ctx, key, nil)
	if err != nil {
		return err
	}
	command, withCAS := getCommand(opts)
	var exp Exptime
	if opts.Touch != nil {
		exp = *opts.Touch
	}
	req, err := encodeGetCommand(command, exp, wired, opts.Extra)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	req.adoptKeyBox(keyBox)
	resp := buildRetrievalResponseOne(wired, dst, withCAS)
	defer releaseReqAndResp(req, resp)
	return s.executeRetrieval(ctx, req, resp)
}

func (s *Session) executeRetrieval(ctx context.Context, req *request, resp *response) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	resp.resetRetrievalDest()
	if err := s.execute(ctx, req, resp); err != nil {
		resp.resetRetrievalDest()
		return err
	}
	return nil
}

// Delete removes one key on the held connection. A miss is ErrNotFound.
// MutateOpts.NoReply returns ErrInvalidArgument (noreply is unsafe on a Session).
func (s *Session) Delete(ctx context.Context, key []byte, opts MutateOpts) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if opts.NoReply {
		return fmt.Errorf("session NoReply: %w", ErrInvalidArgument)
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.observeKeyOp(ctx, start, OpDelete, key, err) }()
	}
	if err := s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	wired, keyBox, err := s.prepareKey(ctx, key, nil)
	if err != nil {
		return err
	}
	req, resp, err := buildDeleteCommand(wired, opts.Extra, false /* noReply */)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	req.adoptKeyBox(keyBox)
	resp.afterRecv = mapDeletedReply
	defer releaseReqAndResp(req, resp)
	return s.execute(ctx, req, resp)
}

// Touch changes one key's expiration on the held connection.
// MutateOpts.NoReply returns ErrInvalidArgument (noreply is unsafe on a Session).
func (s *Session) Touch(ctx context.Context, key []byte, expiry Exptime, opts MutateOpts) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if opts.NoReply {
		return fmt.Errorf("session NoReply: %w", ErrInvalidArgument)
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.observeKeyOp(ctx, start, OpTouch, key, err) }()
	}
	if err := s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	wired, keyBox, err := s.prepareKey(ctx, key, nil)
	if err != nil {
		return err
	}
	req, resp, err := buildTouchCommand(wired, expiry, opts.Extra, false /* noReply */)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	req.adoptKeyBox(keyBox)
	resp.afterRecv = mapTouchedReply
	defer releaseReqAndResp(req, resp)
	return s.execute(ctx, req, resp)
}

// Incr increments one key and writes the updated counter into dst.
func (s *Session) Incr(ctx context.Context, key []byte, delta uint64, dst *uint64, opts ArithmeticOpts) error {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	return s.arithmetic(ctx, "incr", key, delta, dst, opts)
}

// Decr decrements one key and writes the updated counter into dst.
func (s *Session) Decr(ctx context.Context, key []byte, delta uint64, dst *uint64, opts ArithmeticOpts) error {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	return s.arithmetic(ctx, "decr", key, delta, dst, opts)
}

func (s *Session) arithmetic(
	ctx context.Context, cmd string, key []byte, delta uint64, dst *uint64, opts ArithmeticOpts,
) (err error) {
	if dst == nil {
		return fmt.Errorf("arithmetic dst: %w", ErrInvalidArgument)
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.observeKeyOp(ctx, start, cmd, key, err) }()
	}
	if err := s.begin(); err != nil {
		return err
	}
	defer s.running.Store(false)
	wired, keyBox, err := s.prepareKey(ctx, key, nil)
	if err != nil {
		return err
	}
	req, resp, err := buildArithmeticCommand(cmd, wired, delta, opts.Extra, false /* noReply */)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	req.adoptKeyBox(keyBox)
	resp.afterRecv = mapArithmeticReply
	*dst = 0
	defer releaseReqAndResp(req, resp)
	if err = s.execute(ctx, req, resp); err != nil {
		return err
	}
	*dst = resp.arithValue
	return nil
}

func (s *Session) observeKeyOp(ctx context.Context, start time.Time, op string, key []byte, err error) {
	s.c.observeEvent(ctx, OpEvent{
		Op: op, Server: serverFromAddr(s.node), Duration: time.Since(start), Err: err, Key: key, Keys: 1,
	})
}

func (s *Session) prepareKey(ctx context.Context, key, value []byte) ([]byte, *[]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	wired, keyBox := s.c.nsKey(key)
	if err := s.c.checkKeyValue(wired, value); err != nil {
		putBuilderBox(keyBox)
		return nil, nil, err
	}
	if err := s.validateKey(wired); err != nil {
		putBuilderBox(keyBox)
		return nil, nil, err
	}
	return wired, keyBox, nil
}

func (s *Session) validateKey(key []byte) error {
	addrs, picker := s.c.snapshotCluster()
	if picker == nil || len(addrs) == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	addrs = s.c.liveAddrs(addrs)
	node := addrs[0]
	if len(addrs) > 1 {
		var err error
		node, err = picker.Pick(addrs, key)
		if err != nil {
			return fmt.Errorf("pick node: %w", err)
		}
	}
	if node.id() != s.node.id() {
		return fmt.Errorf("key routes to another session node: %w", ErrInvalidArgument)
	}
	return nil
}

func (s *Session) execute(ctx context.Context, req *request, resp *response) error {
	h := &connHolder{cn: s.cn}
	err := s.c.sendOnConn(ctx, s.node, h, req, resp)
	s.cn = h.cn
	s.c.recordNodeOutcome(ctx, s.node, err)
	s.afterRun(err)
	if err != nil {
		if s.c.closed.Load() {
			return ErrClosed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return classifyRetiredOutcome(s.node, err)
}

// Close returns a healthy connection to its pool. An operation automatically
// discards the connection and closes the Session when protocol position becomes
// indeterminate. Close while an op is running returns ErrInvalidArgument and does
// not cancel in-flight I/O. Use the operation context or Client.Close to
// interrupt a blocked operation.
func (s *Session) Close() error {
	if s == nil || s.closed.Load() {
		return nil
	}
	if !s.running.CompareAndSwap(false, true) {
		return fmt.Errorf("session is running: %w", ErrInvalidArgument)
	}
	defer s.running.Store(false)
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if s.cn == nil {
		return nil
	}
	err := s.cn.release()
	s.cn = nil
	return err
}

func (s *Session) begin() error {
	if s == nil || s.closed.Load() {
		return ErrClosed
	}
	if !s.running.CompareAndSwap(false, true) {
		return fmt.Errorf("session is already running: %w", ErrInvalidArgument)
	}
	if s.closed.Load() || s.c == nil || s.cn == nil || s.c.closed.Load() {
		s.running.Store(false)
		return ErrClosed
	}
	if s.node.isRetired() || s.version != s.c.clusterVersion.Load() {
		s.running.Store(false)
		return fmt.Errorf("cluster changed while session was held: %w", ErrInvalidAddress)
	}
	return nil
}

func (s *Session) validateOps(ops []pipeOp) error {
	addrs, picker := s.c.snapshotCluster()
	if picker == nil || len(addrs) == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	addrs = s.c.liveAddrs(addrs)
	for i := range ops {
		node := addrs[0]
		if len(addrs) > 1 {
			var err error
			node, err = picker.Pick(addrs, ops[i].key)
			if err != nil {
				return fmt.Errorf("pick node: %w", err)
			}
		}
		if node.id() != s.node.id() {
			return fmt.Errorf("pipeline key routes to another session node: %w", ErrInvalidArgument)
		}
	}
	return nil
}

func (s *Session) afterRun(err error) {
	if !shouldDiscardPipelineConn(err) || s.cn == nil {
		return
	}
	if pool := s.cn.getConnPool(); pool != nil {
		_ = pool.discard(s.cn)
	} else {
		_ = s.cn.closeSilent()
	}
	s.cn = nil
	s.closed.Store(true)
}
