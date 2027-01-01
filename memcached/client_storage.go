package memcached

import (
	"context"
	"fmt"
	"time"
)

// StoreMode picks which text storage verb Store sends.
// The zero value is treated as StoreModeSet (unset → default).
type StoreMode uint8

const (
	// StoreModeSet overwrites regardless of prior existence.
	StoreModeSet StoreMode = iota + 1
	// StoreModeAdd stores only when the key is missing.
	StoreModeAdd
	// StoreModeReplace stores only when the key already exists.
	StoreModeReplace
	// StoreModeAppend appends to an existing value. Flags and Exptime are sent as 0 0.
	StoreModeAppend
	// StoreModePrepend prepends to an existing value. Flags and Exptime are sent as 0 0.
	StoreModePrepend
	// StoreModeCAS stores only when Item.CAS matches the server Unique.
	StoreModeCAS
)

// Store sends one text storage command. NOT_STORED, EXISTS, and NOT_FOUND are sentinels.
// NoReply adds noreply and discards the connection after send. A successful
// write is followed by a best-effort fault probe of at most 25 ms, shortened
// by the context deadline or cancellation. A complete fault already buffered
// can still be returned after cancellation. Nil does not acknowledge storage.
func (c *Client) Store(ctx context.Context, item Item) error {
	return c.storeItem(ctx, nil, item)
}

// storeOnAddr is Store routed to a fixed node.
func (c *Client) storeOnAddr(ctx context.Context, node *addr, item Item) error {
	return c.storeItem(ctx, node, item)
}

// storeItem sends one storage command. node nil picks by key; non-nil pins the node.
func (c *Client) storeItem(ctx context.Context, node *addr, item Item) (err error) {
	if err = c.textOpErr(ctx); err != nil {
		return err
	}
	command, cmdErr := storeCommand(item.Mode)
	if cmdErr != nil {
		return cmdErr
	}
	var tryLog []Attempt
	var attempts *[]Attempt
	if c.observer() != nil {
		op := string(command)
		attempts = &tryLog
		start := time.Now()
		defer func() {
			server := serverFromAddr(node)
			if n := len(tryLog); n != 0 {
				server = tryLog[n-1].Server
			}
			c.observeEvent(ctx, OpEvent{
				Op:           op,
				Server:       server,
				StartTime:    start,
				Attempts:     tryLog,
				Duration:     time.Since(start),
				Err:          err,
				Keys:         1,
				RequestBytes: int64(len(item.Value)),
				Key:          item.Key,
			})
		}()
	}
	key, keyBox := c.nsKey(item.Key)
	if err = c.checkKeyValue(key, item.Value); err != nil {
		putBuilderBox(keyBox)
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
			item.NoReply,
		)
	} else {
		req, resp, buildErr = buildStorageCommand(
			command,
			key,
			item.Value,
			flags,
			exp,
			item.Extra,
			item.NoReply,
		)
	}
	if buildErr != nil {
		putBuilderBox(keyBox)
		return buildErr
	}
	req.adoptKeyBox(keyBox)
	defer releaseReqAndResp(req, resp)

	routed := node == nil
	if routed {
		node, err = c.pickNode(key)
		if err != nil {
			return err
		}
	}

	if item.NoReply {
		skip := ctx
		if attempts != nil {
			skip = withObserveSkip(ctx)
		}
		return c.sendQuietToAddr(skip, node, req, resp, true /* probeFault */)
	}
	resp.afterRecv = mapStorageReply
	if err = c.dispatchWithRetry(ctx, node, req, resp, routed, attempts); err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// dispatchQuiet writes a noreply command on the key's picked node.
func (c *Client) dispatchQuiet(ctx context.Context, req *request, resp *response) (err error) {
	observe := c.observer() != nil && !observeSkipped(ctx)
	var start time.Time
	var node *addr
	if observe {
		start = time.Now()
		defer func() {
			c.observeEvent(ctx, OpEvent{
				Op:           opName(req),
				Server:       serverFromAddr(node),
				Duration:     time.Since(start),
				Err:          err,
				Keys:         1,
				RequestBytes: requestWireBytes(req),
			})
		}()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	node, err = c.pickNode(req.key)
	if err != nil {
		return err
	}
	if observe {
		return c.sendQuietToAddr(withObserveSkip(ctx), node, req, resp, true /* probeFault */)
	}
	return c.sendQuietToAddr(ctx, node, req, resp, true /* probeFault */)
}

// sendQuietToAddr writes a noreply frame to node and optionally probes for a fault line.
func (c *Client) sendQuietToAddr(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
	probeFault bool,
) (err error) {
	if req == nil || resp == nil || node == nil {
		return fmt.Errorf("quiet request: %w", ErrInvalidArgument)
	}
	if c.observer() != nil && !observeSkipped(ctx) {
		start := time.Now()
		defer func() {
			c.observeEvent(ctx, OpEvent{
				Op: opName(req), Server: serverFromAddr(node), Duration: time.Since(start),
				Err: err, Keys: 1, RequestBytes: requestWireBytes(req),
			})
		}()
	}
	if c.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if isUDPNetwork(node.Network) {
		return fmt.Errorf("udp %s: %w", req.cmd, ErrNotSupported)
	}
	defer func() { c.recordNodeOutcome(ctx, node, err) }()
	cn, err := c.getConn(ctx, node)
	if err != nil {
		// Close also cancels the fanout context; preserve the shutdown error.
		if c.closed.Load() {
			return ErrClosed
		}
		return classifyDispatchAcquire(ctx, err)
	}
	defer func() {
		if p := cn.getConnPool(); p != nil {
			_ = p.discard(cn)
		} else {
			_ = cn.closeSilent()
		}
	}()
	stop, err := prepareOpIO(ctx, cn, c.rt.readTimeout, c.rt.writeTimeout)
	if err != nil {
		return wrapTransport(err)
	}
	sendErr := req.sendReady(ctx, cn)
	stop()
	if sendErr != nil {
		if c.closed.Load() {
			return ErrClosed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return wrapTransport(fmt.Errorf("send: %w", sendErr))
	}
	if probeFault {
		return readQuietFault(ctx, cn)
	}
	return nil
}

// storeCommand maps StoreMode to the text storage verb.
func storeCommand(mode StoreMode) ([]byte, error) {
	switch mode {
	case 0, StoreModeSet:
		return _SetBytes, nil
	case StoreModeAdd:
		return _AddBytes, nil
	case StoreModeReplace:
		return _ReplaceBytes, nil
	case StoreModeAppend:
		return _AppendBytes, nil
	case StoreModePrepend:
		return _PrependBytes, nil
	case StoreModeCAS:
		return _CasBytes, nil
	default:
		return nil, fmt.Errorf("store mode: %w", ErrInvalidArgument)
	}
}

// _quietFaultWait caps the best-effort fault probe after a noreply write.
const _quietFaultWait = 25 * time.Millisecond

// connBuffered reports unread bytes on cn, or -1 if the conn does not expose a buffer.
func connBuffered(cn wireConn) int {
	type withBuf interface{ buffered() int }
	if b, ok := cn.(withBuf); ok {
		return b.buffered()
	}
	return -1
}

// readQuietFault briefly reads for CLIENT_ERROR or SERVER_ERROR after a noreply write.
func readQuietFault(ctx context.Context, cn wireConn) error {
	now := time.Now()
	deadline := now.Add(_quietFaultWait)
	if ctx != nil {
		if ctx.Err() != nil {
			if connBuffered(cn) <= 0 {
				return nil
			}
			// An expired deadline still permits a complete buffered line,
			// but prevents waiting for the rest of a partial line.
			deadline = now
		} else if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
	}
	if err := cn.setReadDeadline(deadline); err != nil {
		return nil
	}
	defer clearReadDeadline(cn)
	defer watchWaveCancel(ctx, cn, cn.setReadDeadline)()
	line, err := cn.readLine('\n')
	if err != nil {
		return nil
	}
	if hit, ok := mapGlobalErrorLine(line, string(trimCRLF(line))); ok {
		return hit.Err
	}
	return nil
}
