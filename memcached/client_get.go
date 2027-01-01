package memcached

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"
)

// GetOpts chooses get, gets, gat, or gats.
type GetOpts struct {
	Touch *Exptime // Touch uses gat or gats; UDP returns ErrNotSupported.
	// Extra appends raw wire tokens after keys (escape hatch for new server options).
	Extra     []string
	ReturnCAS bool // ReturnCAS requests gets or gats (echo Unique; does not compare).
}

// GetMulti loads multiple keys into dst (text multi-get). len(dst) must equal len(keys).
// For a single key prefer Get. Meta single-key get is Meta().Get; quiet multi
// is Meta().GetMulti. dst[i] belongs to keys[i]. A miss leaves Found false; an
// empty hit is Found with len(Value)==0. Missing keys are not ErrNotFound.
// A nil, uninitialized, or closed client cannot run a get (ErrClosed).
// Invalid arguments and a pre-canceled context leave dst unchanged. On a valid
// handle, an already-done context takes precedence over a length mismatch. Once a
// wave starts, its slots are reset and remain empty on failure. Completed
// waves keep their results; waves not started keep their original slots.
// Per-node waves are bounded by request bytes, Cluster.MaxWaveOps (if set),
// and, on UDP, by the reply assembly budget.
// A reply for a repeated key also fills matching slots within the same wave.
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
	if err = c.textOpErr(ctx); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"get dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
	}
	if c.rt == nil {
		return ErrClosed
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
			e := textGetEvent(start, nil, opts, key, len(keys), err)
			if err == nil {
				e.Hits, e.Misses, e.ResponseBytes = countGetOutcomes(dst)
			} else {
				e.Hits, e.Misses, e.ResponseBytes = partial.hits, partial.misses, partial.bytes
			}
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
	if err = c.textOpErr(ctx); err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("get dst: %w", ErrInvalidArgument)
	}
	var node *addr
	var tryLog []Attempt
	var attempts *[]Attempt
	if c.observer() != nil {
		attempts = &tryLog
		start := time.Now()
		defer func() {
			e := textGetResultEvent(start, node, opts, key, _singleKeyCount, nil, dst, err)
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
func (c *Client) getOneOnAddr(
	ctx context.Context,
	node *addr,
	key []byte,
	dst *GetResult,
	opts GetOpts,
) error {
	if err := c.textOpErr(ctx); err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("get dst: %w", ErrInvalidArgument)
	}
	wired, keyBox := c.nsKey(key)
	if err := validateKeyAndValue(wired, nil); err != nil {
		putBuilderBox(keyBox)
		return err
	}
	const routed = false // Pinned to the supplied node.
	return c.getOneWired(ctx, node, wired, keyBox, dst, opts, routed, nil)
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
	if isUDPNetwork(node.Network) {
		if opts.Touch != nil {
			return fmt.Errorf("udp get and touch: %w", ErrNotSupported)
		}
		// Check the datagram budget before dispatchRetrieval resets dst.
		const bodyBytes, tailBytes = 0, 0
		if _, err := udpDatagramSize(len(req.raw), bodyBytes, tailBytes); err != nil {
			return err
		}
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
	plan, err := newGetWavePlan(command, expiry, withCAS, extra)
	if err != nil {
		return err
	}
	plan, err = plan.forNode(c, node, keys)
	if err != nil {
		return err
	}
	return c.runGetAddrWaves(ctx, node, plan, keys, origIdx, dst, nil)
}

// Keep text retrieval lines well below the server's usual request buffer.
const _maxGetRequestBytes = 64 << 10

type getWavePlan struct {
	beforeWave        func() error // optional lease check before changing dst or sending
	command           string
	extra             []string
	expiry            Exptime
	keyBytes, maxKeys int
	withCAS, touch    bool
}

func newGetWavePlan(
	command string,
	expiry Exptime,
	withCAS bool,
	extra []string,
) (p getWavePlan, err error) {
	p = getWavePlan{
		command: command, expiry: expiry, withCAS: withCAS, extra: extra,
		touch: command == "gat" || command == "gats",
	}
	// Each key and extra adds a leading space; CRLF is part of the budget.
	p.keyBytes = _maxGetRequestBytes - len(command) - len(_CRLFBytes)
	if p.touch {
		if err := validateExptime(expiry); err != nil {
			return p, err
		}
		var digits [20]byte
		p.keyBytes -= 1 + len(strconv.AppendInt(digits[:0], expiryToken(expiry), 10))
	}
	if err := validTextExtras(extra); err != nil {
		return p, err
	}
	for _, tok := range extra {
		if len(tok) >= p.keyBytes {
			p.keyBytes = 0 // No singleton fits; forNode reports the transport-specific error.
			break
		}
		p.keyBytes -= 1 + len(tok)
	}
	return p, nil
}

// forNode preflights every key before any wave can change a destination.
func (p getWavePlan) forNode(c *Client, node *addr, keys [][]byte) (getWavePlan, error) {
	p.maxKeys = c.waveSize(len(keys))
	budgetErr := ErrInvalidArgument
	if isUDPNetwork(node.Network) {
		if p.touch {
			return p, fmt.Errorf("udp get and touch: %w", ErrNotSupported)
		}
		p.keyBytes -= _maxGetRequestBytes - (_maxUDPDatagram - _udpHeaderSize)
		budgetErr = ErrNotSupported
		// Use the same worst-case per-key cost as udpAssemblyBudget, but
		// split before the aggregate hits the hard cap. A singleton keeps
		// the existing per-value/assembly limits even if configured larger.
		const available = _maxUDPAssemblyBytes - _udpAssemblyOverhead
		perKey := min(c.valueLimit(), available) + _udpValueOverhead
		p.maxKeys = min(p.maxKeys, max(1, available/perKey))
	}
	for _, key := range keys {
		if len(key) >= p.keyBytes {
			return p, fmt.Errorf("get key and options exceed request budget: %w", budgetErr)
		}
	}
	return p, nil
}

func (p getWavePlan) waveLen(keys [][]byte) int {
	remaining := p.keyBytes
	for i, key := range keys[:min(len(keys), p.maxKeys)] {
		if len(key) >= remaining {
			return i
		}
		remaining -= 1 + len(key)
	}
	return min(len(keys), p.maxKeys)
}

func (c *Client) runGetAddrWaves(ctx context.Context, node *addr, plan getWavePlan,
	keys [][]byte, idx []int, dst []GetResult, partial *getOutcomes,
) error {
	return plan.run(ctx, keys, idx, dst, partial, func(req *request, resp *response) error {
		// Grouped keys stay on their original node, including on retries.
		return c.dispatchToAddr(ctx, node, req, resp)
	})
}

func (p getWavePlan) run(ctx context.Context, keys [][]byte, idx []int, dst []GetResult,
	partial *getOutcomes, execute func(*request, *response) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var aliases map[string]bool
	if p.waveLen(keys) < len(keys) {
		aliases = p.crossWaveAliases(ctx, keys, idx, dst)
	}
	var errs []error
	for start := 0; start < len(keys); {
		if err := ctx.Err(); err != nil {
			return joinGetErrors(append(errs, err))
		}
		end := start + p.waveLen(keys[start:])
		wave, waveDst := keys[start:end], dst
		var waveIdx []int
		if idx == nil {
			waveDst = dst[start:end]
		} else {
			waveIdx = idx[start:end]
		}
		var req *request
		var err error
		if p.touch {
			req, err = encodeGetAndTouchesCommand(p.command, p.expiry, p.extra, wave...)
		} else {
			req, err = encodeGetsCommand(p.command, p.extra, wave...)
		}
		if err != nil {
			return joinGetErrors(append(errs, err))
		}
		resp := buildRetrievalResponse(wave, waveIdx, waveDst, p.withCAS)
		if p.beforeWave != nil {
			if err := p.beforeWave(); err != nil {
				releaseReqAndResp(req, resp)
				return joinGetErrors(append(errs, err))
			}
		}
		if err := ctx.Err(); err != nil {
			releaseReqAndResp(req, resp)
			return joinGetErrors(append(errs, err))
		}
		err = executeGetWave(req, resp, wave, aliases, partial, execute)
		releaseReqAndResp(req, resp)
		if err != nil {
			errs = append(errs, err)
			// A UDP reply over its local budget leaves later exchanges safe.
			if !isKeepaliveProtocolError(err) && !errors.Is(err, ErrNotSupported) {
				break
			}
		}
		start = end
	}
	return joinGetErrors(errs)
}

func executeGetWave(req *request, resp *response, wave [][]byte, aliases map[string]bool,
	partial *getOutcomes, execute func(*request, *response) error,
) error {
	resp.resetRetrievalDest()
	if len(aliases) > 0 {
		for i, key := range wave {
			if aliases[string(key)] {
				resp.getSlot(i).Value = nil
			}
		}
	}
	err := execute(req, resp)
	if err != nil {
		resp.resetRetrievalDest()
	} else if partial != nil {
		for i := range wave {
			partial.add(resp.getSlot(i))
		}
	}
	return err
}

type getAliasLink struct {
	previous, wave int
}

const _getAliasScanLimit = 64

type getAliasGroup struct{ head, count int }

// crossWaveAliases finds duplicate keys whose writable capacities overlap.
// Neither side may write through an overlap: one wave might not even start.
// Cancellation discards the partial plan; run checks ctx before touching dst.
func (p getWavePlan) crossWaveAliases(
	ctx context.Context,
	keys [][]byte,
	idx []int,
	dst []GetResult,
) map[string]bool {
	seen := make(map[string]getAliasGroup)
	var links []getAliasLink
	var aliases map[string]bool
	largest := 0
	for start := 0; start < len(keys); {
		end := start + p.waveLen(keys[start:])
		for i := start; i < end; i++ {
			if i%_getAliasScanLimit == 0 && ctx.Err() != nil {
				return nil
			}
			value := getWaveSlot(dst, idx, i).Value
			if cap(value) == 0 || aliases[string(keys[i])] {
				continue
			}
			if links == nil {
				links = make([]getAliasLink, len(keys))
			}
			k := string(keys[i])
			g := seen[k]
			if g.count <= _getAliasScanLimit && g.overlaps(value, start, links, idx, dst) {
				if aliases == nil {
					aliases = make(map[string]bool)
				}
				aliases[k] = true
			}
			links[i] = getAliasLink{previous: g.head, wave: start}
			g.head = i + 1
			g.count++
			seen[k] = g
			largest = max(largest, g.count)
		}
		start = end
	}
	if largest <= _getAliasScanLimit || links == nil {
		return aliases
	}
	return largeWaveAliases(ctx, seen, links, largest, idx, dst, aliases)
}

func (g getAliasGroup) overlaps(
	value []byte,
	wave int,
	links []getAliasLink,
	idx []int,
	dst []GetResult,
) bool {
	for j := g.head; j != 0; j = links[j-1].previous {
		if links[j-1].wave != wave && overlapsGetValue(value, getWaveSlot(dst, idx, j-1).Value) {
			return true
		}
	}
	return false
}

func largeWaveAliases(ctx context.Context, seen map[string]getAliasGroup, links []getAliasLink,
	largest int, idx []int, dst []GetResult, aliases map[string]bool,
) map[string]bool {
	var order []int
	for k, g := range seen {
		if ctx.Err() != nil {
			return nil
		}
		if g.count <= _getAliasScanLimit || aliases[k] || links[g.head-1].wave == 0 {
			continue
		}
		if order == nil {
			order = make([]int, 0, largest)
		}
		order = order[:0]
		for j := g.head; j != 0; j = links[j-1].previous {
			order = append(order, j-1)
		}
		if sortedWaveOverlap(order, links, idx, dst) {
			if aliases == nil {
				aliases = make(map[string]bool)
			}
			aliases[k] = true
		}
	}
	return aliases
}

func sortedWaveOverlap(order []int, links []getAliasLink, idx []int, dst []GetResult) bool {
	address := func(i int) uintptr { return pipelineValueAddress(&getWaveSlot(dst, idx, i).Value[:1][0]) }
	slices.SortFunc(order, func(i, j int) int { return cmp.Compare(address(i), address(j)) })
	// Until the first cross-wave overlap, all intervals still open at the
	// current start belong to one wave. Keep the furthest end, not just the
	// preceding interval, since buffers in that wave can be nested.
	var end uintptr
	var wave int
	for _, i := range order {
		start := address(i)
		if start < end && links[i].wave != wave {
			return true
		}
		end = max(end, start+uintptr(cap(getWaveSlot(dst, idx, i).Value)))
		wave = links[i].wave
	}
	return false
}

func getWaveSlot(dst []GetResult, idx []int, i int) *GetResult {
	if idx != nil {
		i = idx[i]
	}
	return &dst[i]
}

func joinGetErrors(errs []error) error {
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

func (c *Client) dispatchRetrieval(
	ctx context.Context,
	node *addr,
	req *request,
	resp *response,
	routed bool,
	attempts *[]Attempt,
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
	start time.Time,
	node *addr,
	opts GetOpts,
	key []byte,
	n int,
	multi []GetResult,
	one *GetResult,
	err error,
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

func textGetEvent(
	start time.Time,
	node *addr,
	opts GetOpts,
	key []byte,
	n int,
	err error,
) OpEvent {
	command, _ := getCommand(opts)
	return OpEvent{
		Op:        command,
		Server:    serverFromAddr(node),
		StartTime: start,
		Duration:  time.Since(start),
		Err:       err,
		Keys:      n,
		Key:       key,
	}
}

type getOutcomes struct {
	hits, misses int
	bytes        int64
}

func (o *getOutcomes) add(result *GetResult) {
	if result.Found {
		o.hits++
		o.bytes += int64(len(result.Value))
	} else {
		o.misses++
	}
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
	return OpGet, false
}
