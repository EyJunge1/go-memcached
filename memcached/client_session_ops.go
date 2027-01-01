package memcached

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// Store executes one storage command on the held connection. The key must
// route to the Session's node. Item.NoReply returns ErrInvalidArgument because
// noreply would make a reusable Session connection unsafe.
func (s *Session) Store(ctx context.Context, item Item) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	command, modeErr := storeCommand(item.Mode)
	if modeErr == nil && s.c.observer() != nil {
		start := time.Now()
		defer func() {
			s.c.observeEvent(ctx, OpEvent{
				Op: string(
					command,
				),
				Server:       serverFromAddr(s.node),
				StartTime:    start,
				Duration:     time.Since(start),
				Err:          err,
				Keys:         1,
				Key:          item.Key,
				RequestBytes: int64(len(item.Value)),
			})
		}()
	}
	if err = s.beginText(ctx); err != nil {
		return err
	}
	defer s.running.Store(false)
	if item.NoReply {
		return fmt.Errorf("session NoReply: %w", ErrInvalidArgument)
	}
	if modeErr != nil {
		return modeErr
	}
	key, keyBox, err := s.prepareKey(ctx, item.Key, item.Value)
	if err != nil {
		return err
	}
	flags, exp := item.Flags, item.TTL
	if item.Mode == StoreModeAppend || item.Mode == StoreModePrepend {
		flags, exp = 0, 0
	}
	var req *request
	var resp *response
	var buildErr error
	if item.Mode == StoreModeCAS {
		req, resp, buildErr = buildCASCommand(
			key,
			item.Value,
			flags,
			exp,
			item.CAS,
			item.Extra,
			false, /* noReply */
		)
	} else {
		req, resp, buildErr = buildStorageCommand(
			command,
			key,
			item.Value,
			flags,
			exp,
			item.Extra,
			false, /* noReply */
		)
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
// not ErrNotFound. Waves use the same bounds and result semantics as
// Client.GetMulti. Prefer Get for a single key.
func (s *Session) GetMulti(
	ctx context.Context,
	keys [][]byte,
	dst []GetResult,
	opts GetOpts,
) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	var partial *getOutcomes
	if s.c.observer() != nil {
		partial = &getOutcomes{}
		start := time.Now()
		defer func() {
			e := textGetEvent(start, s.node, opts, nil, len(keys), err)
			e.Hits, e.Misses, e.ResponseBytes = partial.hits, partial.misses, partial.bytes
			s.c.observeEvent(ctx, e)
		}()
	}
	if err := s.beginText(ctx); err != nil {
		return err
	}
	defer s.running.Store(false)
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"get dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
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
	plan, err := newGetWavePlan(command, exp, withCAS, opts.Extra)
	if err != nil {
		return err
	}
	plan, err = plan.forNode(s.c, s.node, wired)
	if err != nil {
		return err
	}
	plan.beforeWave = func() error {
		if s.closed.Load() || s.c.closed.Load() {
			return ErrClosed
		}
		return s.checkPin()
	}
	return plan.run(ctx, wired, nil, dst, partial, func(req *request, resp *response) error {
		return s.execute(ctx, req, resp)
	})
}

// Get retrieves one key on the held connection (text single-get; multi is GetMulti).
// A miss leaves dst.Found false and is not ErrNotFound. The key must route to
// the Session's node. Meta single-key get is Meta().Get.
func (s *Session) Get(ctx context.Context, key []byte, dst *GetResult, opts GetOpts) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.c.observeTextGet(ctx, start, s.node, opts, key, _singleKeyCount, nil, dst, err) }()
	}
	if err := s.beginText(ctx); err != nil {
		return err
	}
	defer s.running.Store(false)
	if dst == nil {
		return fmt.Errorf("get dst: %w", ErrInvalidArgument)
	}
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
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.observeKeyOp(ctx, start, OpDelete, key, err) }()
	}
	if err := s.beginText(ctx); err != nil {
		return err
	}
	defer s.running.Store(false)
	if opts.NoReply {
		return fmt.Errorf("session NoReply: %w", ErrInvalidArgument)
	}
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
func (s *Session) Touch(
	ctx context.Context,
	key []byte,
	expiry Exptime,
	opts MutateOpts,
) (err error) {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.observeKeyOp(ctx, start, OpTouch, key, err) }()
	}
	if err := s.beginText(ctx); err != nil {
		return err
	}
	defer s.running.Store(false)
	if opts.NoReply {
		return fmt.Errorf("session NoReply: %w", ErrInvalidArgument)
	}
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

// Incr increments one key and writes the updated counter into dst on success.
func (s *Session) Incr(
	ctx context.Context,
	key []byte,
	delta uint64,
	dst *uint64,
	opts ArithmeticOpts,
) error {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	return s.arithmetic(ctx, "incr", key, delta, dst, opts)
}

// Decr decrements one key and writes the updated counter into dst on success.
func (s *Session) Decr(
	ctx context.Context,
	key []byte,
	delta uint64,
	dst *uint64,
	opts ArithmeticOpts,
) error {
	if s == nil || s.c == nil {
		return ErrClosed
	}
	return s.arithmetic(ctx, "decr", key, delta, dst, opts)
}

func (s *Session) arithmetic(
	ctx context.Context, cmd string, key []byte, delta uint64, dst *uint64, opts ArithmeticOpts,
) (err error) {
	if s.c.observer() != nil {
		start := time.Now()
		defer func() { s.observeKeyOp(ctx, start, cmd, key, err) }()
	}
	if err := s.beginText(ctx); err != nil {
		return err
	}
	defer s.running.Store(false)
	if dst == nil {
		return fmt.Errorf("arithmetic dst: %w", ErrInvalidArgument)
	}
	wired, keyBox, err := s.prepareKey(ctx, key, nil)
	if err != nil {
		return err
	}
	req, resp, err := buildArithmeticCommand(cmd, wired, delta, opts.Extra)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	req.adoptKeyBox(keyBox)
	resp.afterRecv = mapArithmeticReply
	defer releaseReqAndResp(req, resp)
	if err = s.execute(ctx, req, resp); err != nil {
		return err
	}
	*dst = resp.arithValue
	return nil
}

func (s *Session) observeKeyOp(
	ctx context.Context,
	start time.Time,
	op string,
	key []byte,
	err error,
) {
	s.c.observeEvent(ctx, OpEvent{
		Op:       op,
		Server:   serverFromAddr(s.node),
		Duration: time.Since(start),
		Err:      err,
		Key:      key,
		Keys:     1,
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

// sessionTargetErr checks whether node is still an eligible pin.
func (c *Client) sessionTargetErr(node *addr) error {
	if c.uninitialized() || c.closed.Load() || node == nil {
		return ErrClosed
	}
	if node.isRetired() {
		return errServerRetired
	}
	return c.sessionPinErr(node)
}

func (c *Client) sessionOpenErr(ctx context.Context, node *addr) error {
	if err := c.sessionTargetErr(node); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if isUDPNetwork(node.Network) {
		return fmt.Errorf("udp session: %w", ErrNotSupported)
	}
	return nil
}

// routeVersion is nil for explicit pins, which do not depend on key routing.
func (c *Client) sessionOnUsableAddr(
	ctx context.Context,
	node *addr,
	routeVersion *uint64,
) (*Session, error) {
	if err := c.sessionOpenErr(ctx, node); err != nil {
		return nil, err
	}
	if err := c.sessionRouteErr(routeVersion); err != nil {
		return nil, err
	}
	cn, err := c.getConn(ctx, node)
	if err != nil {
		err = classifyDispatchAcquire(ctx, err)
		c.recordNodeOutcome(ctx, node, err)
		return nil, err
	}
	version := c.sessionVersion.Load()
	// Membership or pin health may have changed while waiting for checkout.
	if err = c.sessionTargetErr(node); err == nil {
		err = c.sessionRouteErr(routeVersion)
	}
	if err != nil {
		_ = cn.release()
		return nil, err
	}
	if routeVersion != nil {
		version = *routeVersion
	}
	return &Session{c: c, node: node, cn: cn, version: version}, nil
}

func (c *Client) sessionRouteErr(version *uint64) error {
	if version != nil && *version != c.sessionVersion.Load() {
		return fmt.Errorf("cluster changed since session routing: %w", ErrInvalidAddress)
	}
	return nil
}

// sessionPinErr follows the same ejection policy as routing, including its
// single-node and all-nodes-quarantined fallbacks.
func (c *Client) sessionPinErr(node *addr) error {
	if c.rt == nil || !c.rt.failover.Eject || !c.isDead(node) {
		return nil
	}
	addrs, _ := c.snapshotCluster()
	if len(addrs) < 2 {
		return nil
	}
	return sessionEjectionErr(node, addrs, c.liveAddrs(addrs))
}

func sessionEjectionErr(node *addr, addrs, live []*addr) error {
	// A session can outlive a reorder that publishes new addr pointers.
	matchesPin := func(a *addr) bool { return a != nil && a.id() == node.id() }
	if len(live) < len(addrs) && !slices.ContainsFunc(live, matchesPin) &&
		slices.ContainsFunc(addrs, matchesPin) {
		return fmt.Errorf("session node is quarantined: %w", ErrInvalidAddress)
	}
	return nil
}

// checkPin is called while the operation owns running.
func (s *Session) checkPin() error {
	pinErr := s.c.sessionPinErr(s.node)
	if s.stale() {
		return fmt.Errorf("cluster changed while session was held: %w", ErrInvalidAddress)
	}
	if pinErr != nil {
		_ = s.closeHeld()
	}
	return pinErr
}

func (s *Session) validateKey(key []byte) error {
	addrs, picker := s.c.snapshotCluster()
	if picker == nil || len(addrs) == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	live := s.c.liveAddrs(addrs)
	if err := sessionEjectionErr(s.node, addrs, live); err != nil {
		_ = s.closeHeld()
		return err
	}
	node := live[0]
	if len(live) > 1 {
		var err error
		node, err = picker.Pick(live, key)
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
	if !s.running.CompareAndSwap(_stateIdle, _stateRunning) {
		return fmt.Errorf("session is running: %w", ErrInvalidArgument)
	}
	defer s.running.Store(false)
	return s.closeHeld()
}

// closeHeld releases a checkout while the caller owns running.
func (s *Session) closeHeld() error {
	if !s.closed.CompareAndSwap(_stateOpen, _stateClosed) {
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
	if !s.running.CompareAndSwap(_stateIdle, _stateRunning) {
		return fmt.Errorf("session is already running: %w", ErrInvalidArgument)
	}
	if s.closed.Load() || s.c == nil || s.cn == nil || s.c.closed.Load() {
		s.running.Store(false)
		return ErrClosed
	}
	if err := s.checkPin(); err != nil {
		s.running.Store(false)
		return err
	}
	return nil
}

// beginText holds running on success, after checking the session and its pin
// before cancellation. A locally canceled call leaves the checkout reusable.
func (s *Session) beginText(ctx context.Context) error {
	if err := s.begin(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		s.running.Store(false)
		return err
	}
	return nil
}

func (s *Session) stale() bool {
	return s.node.isRetired() || s.version != s.c.sessionVersion.Load()
}

func (s *Session) validateOps(ops []pipeOp) error {
	addrs, picker := s.c.snapshotCluster()
	if picker == nil || len(addrs) == 0 {
		return fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	live := s.c.liveAddrs(addrs)
	if err := sessionEjectionErr(s.node, addrs, live); err != nil {
		_ = s.closeHeld()
		return err
	}
	for i := range ops {
		node := live[0]
		if len(live) > 1 {
			var err error
			node, err = picker.Pick(live, ops[i].key)
			if err != nil {
				return fmt.Errorf("pick node: %w", err)
			}
		}
		if node.id() != s.node.id() {
			return fmt.Errorf(
				"pipeline key routes to another session node: %w",
				ErrInvalidArgument,
			)
		}
	}
	return nil
}

func (s *Session) afterRun(err error) {
	// The cancellation watcher can close the socket even before a request is sent.
	if s.cn == nil || (!shouldDiscardPipelineConn(err) && !s.cn.isClosed()) {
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
