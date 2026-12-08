package memcached

import (
	"context"
	"fmt"
	"time"
)

// GetOpts chooses get, gets, gat, or gats.
type GetOpts struct {
	ReturnCAS bool     // ReturnCAS requests gets or gats (echo Unique; does not compare).
	Touch     *Exptime // Touch uses gat or gats; UDP returns ErrNotSupported.
	// Extra appends raw wire tokens after keys (escape hatch for new server options).
	Extra []string
}

// GetMulti loads multiple keys into dst (text multi-get). len(dst) must equal len(keys).
// For a single key prefer Get. Meta single-key get is Meta().Get; quiet multi
// is Meta().GetMulti. dst[i] belongs to keys[i]. A miss leaves Found false; an
// empty hit is Found with len(Value)==0. Missing keys are not ErrNotFound.
// Invalid arguments and a pre-canceled context leave dst unchanged. Once a
// node wave starts, its slots are reset and remain empty on failure. Other
// waves may succeed independently.
// A reply for a repeated key also fills any matching slots without a reply.
//
// Keys must not be mutated during the call. GetMulti does not copy keys into dst.
//
// If dst[i].Value has enough cap, the body is written there. Duplicate-key
// slots get separate writable values even if their supplied buffers overlap.
// Value buffers supplied for different keys must not overlap.
func (c *Client) GetMulti(
	ctx context.Context,
	keys [][]byte,
	dst []GetResult,
	opts GetOpts,
) (err error) {
	if c == nil || c.closed.Load() {
		return ErrClosed
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf("get dst length %d != keys %d: %w", len(dst), len(keys), ErrInvalidArgument)
	}
	if len(keys) == 0 {
		_, _, err = c.nonemptyRoutingSnapshot()
		return err
	}
	command, withCAS := getCommand(opts)
	var exp Exptime
	if opts.Touch != nil {
		exp = *opts.Touch
	}
	var partial *getOutcomes
	if c.observer() != nil {
		partial = &getOutcomes{}
		start := time.Now()
		var key []byte
		if len(keys) == 1 {
			key = keys[0]
		}
		defer func(ctx context.Context) {
			if err == nil {
				c.observeTextGet(ctx, start, nil, opts, key, len(keys), dst, nil, nil)
				return
			}
			e := textGetEvent(start, nil, opts, key, len(keys), err)
			e.Hits, e.Misses, e.ResponseBytes = partial.hits, partial.misses, partial.bytes
			c.observeEvent(ctx, e)
		}(ctx)
		ctx = withObserveSkip(ctx)
	}
	return c.getFromNodes(ctx, command, exp, keys, dst, withCAS, opts.Extra, partial)
}

// Get loads one key (text single-get). For multiple keys use GetMulti.
// Meta single-key get is Meta().Get. dst must be non-nil. Reusing dst is the
// zero-allocation path when dst.Value has enough cap.
func (c *Client) Get(
	ctx context.Context,
	key []byte,
	dst *GetResult,
	opts GetOpts,
) (err error) {
	if c == nil || c.closed.Load() {
		return ErrClosed
	}
	if dst == nil {
		return fmt.Errorf("get dst: %w", ErrInvalidArgument)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	var node *addr
	var tryLog []Attempt
	var attempts *[]Attempt
	if c.observer() != nil {
		attempts = &tryLog
		start := time.Now()
		defer func() {
			e := textGetResultEvent(start, node, opts, key, 1, nil, dst, err)
			if n := len(tryLog); n != 0 {
				e.Server = tryLog[n-1].Server
				e.Attempts = tryLog
			}
			c.observeEvent(ctx, e)
		}()
	}

	wired, keyBox := c.nsKey(key)
	if err = validateKeyAndValue(wired, nil); err != nil {
		putBuilderBox(keyBox)
		return err
	}
	node, err = c.pickNode(wired)
	if err != nil {
		putBuilderBox(keyBox)
		return err
	}
	return c.getOneWired(ctx, node, wired, keyBox, dst, opts, true /* routed */, attempts)
}

// getOneOnAddr is Get pinned to node (NodeClient path).
func (c *Client) getOneOnAddr(ctx context.Context, node *addr, key []byte, dst *GetResult, opts GetOpts) error {
	if dst == nil {
		return fmt.Errorf("get dst: %w", ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wired, keyBox := c.nsKey(key)
	if err := validateKeyAndValue(wired, nil); err != nil {
		putBuilderBox(keyBox)
		return err
	}
	return c.getOneWired(ctx, node, wired, keyBox, dst, opts, false /* routed */, nil)
}

func (c *Client) getOneWired(
	ctx context.Context,
	node *addr,
	wired []byte,
	keyBox *[]byte,
	dst *GetResult,
	opts GetOpts,
	routed bool,
	attempts *[]Attempt,
) error {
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
	if opts.Touch != nil && isUDPNetwork(node.Network) {
		return fmt.Errorf("udp get and touch: %w", ErrNotSupported)
	}
	return c.dispatchRetrieval(ctx, node, req, resp, routed, attempts)
}

func (c *Client) hasNS() bool {
	return c != nil && c.rt != nil && c.rt.namespace != ""
}

// getFromAddr fetches keys from one node into dst using origIdx (nil = identity).
func (c *Client) getFromAddr(
	ctx context.Context,
	node *addr,
	command string,
	expiry Exptime,
	keys [][]byte,
	origIdx []int,
	dst []GetResult,
	withCAS bool,
	extra []string,
) error {
	var req *request
	var err error
	if command == "gats" || command == "gat" {
		if isUDPNetwork(node.Network) {
			return fmt.Errorf("udp get and touch: %w", ErrNotSupported)
		}
		req, err = encodeGetAndTouchesCommand(command, expiry, extra, keys...)
	} else {
		req, err = encodeGetsCommand(command, extra, keys...)
	}
	if err != nil {
		return err
	}
	resp := buildRetrievalResponse(keys, origIdx, dst, withCAS)
	defer releaseReqAndResp(req, resp)
	return c.dispatchRetrieval(ctx, node, req, resp, false /* routed */, nil)
}

func (c *Client) dispatchRetrieval(
	ctx context.Context, node *addr, req *request, resp *response, routed bool, attempts *[]Attempt,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	resp.resetRetrievalDest()
	err := c.dispatchWithRetry(ctx, node, req, resp, routed, attempts)
	if err != nil {
		resp.resetRetrievalDest()
	}
	return err
}

func (c *Client) observeTextGet(
	ctx context.Context, start time.Time, node *addr, opts GetOpts,
	key []byte, n int, multi []GetResult, one *GetResult, err error,
) {
	c.observeEvent(ctx, textGetResultEvent(start, node, opts, key, n, multi, one, err))
}

func textGetResultEvent(
	start time.Time, node *addr, opts GetOpts, key []byte, n int, multi []GetResult, one *GetResult, err error,
) OpEvent {
	e := textGetEvent(start, node, opts, key, n, err)
	if err == nil {
		if one != nil {
			multi = []GetResult{*one}
		}
		e.Hits, e.Misses, e.ResponseBytes = countGetOutcomes(multi)
	}
	return e
}

func textGetEvent(start time.Time, node *addr, opts GetOpts, key []byte, n int, err error) OpEvent {
	command, _ := getCommand(opts)
	return OpEvent{Op: command, Server: serverFromAddr(node), Duration: time.Since(start), Err: err, Keys: n, Key: key}
}

type getOutcomes struct {
	hits, misses int
	bytes        int64
}

func countGetOutcomes(dst []GetResult) (hits, misses int, respBytes int64) {
	for i := range dst {
		if !dst[i].Found {
			misses++
			continue
		}
		hits++
		respBytes += int64(len(dst[i].Value))
	}
	return hits, misses, respBytes
}

func resetGetResult(dst *GetResult) {
	dst.Found = false
	dst.Flags = 0
	dst.CAS = 0
	if dst.Value != nil {
		dst.Value = dst.Value[:0]
	}
}

// getCommand selects get, gets, gat, or gats from GetOpts.
func getCommand(opts GetOpts) (command string, withCAS bool) {
	if opts.Touch != nil {
		if opts.ReturnCAS {
			return "gats", true
		}
		return "gat", false
	}
	if opts.ReturnCAS {
		return "gets", true
	}
	return "get", false
}
