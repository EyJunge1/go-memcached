package memcached

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

// MetaStatusNotExecuted marks commands in a wave that was never dispatched.
// This is not a wire reply: use MetaResult.Err (not Status.Err) for the cause.
const MetaStatusNotExecuted MetaStatus = MetaStatusME + 1

func (c *Client) metaPipelineDispatch(
	ctx context.Context,
	node *addr,
	group []preparedMetaOp,
	out []MetaResult,
) error {
	return c.runMetaWaves(ctx, node, group, out, func(_ int, wave []preparedMetaOp) error {
		return c.metaPipelineDispatchWave(ctx, node, wave, out)
	})
}

func (c *Client) runMetaWaves(
	ctx context.Context,
	node *addr,
	group []preparedMetaOp,
	out []MetaResult,
	run func(int, []preparedMetaOp) error,
) error {
	if len(group) > 0 && isUDPNetwork(node.Network) {
		err := fmt.Errorf("udp meta batch: %w", ErrNotSupported)
		setMetaWaveError(c, out, group, MetaStatusNotExecuted, err)
		return err
	}
	for i := 0; len(group) > 0; i++ {
		if err := ctx.Err(); err != nil {
			setMetaWaveError(c, out, group, MetaStatusNotExecuted, err)
			return err
		}
		n := c.waveSize(len(group))
		if err := run(i, group[:n]); err != nil {
			setMetaWaveError(c, out, group[n:], MetaStatusNotExecuted, err)
			return err
		}
		group = group[n:]
	}
	return nil
}

// A supplied Noop annotates the wave's one trailing MN barrier, regardless
// of its position in that wave. Reject competing annotations instead of
// sending only the last one's flags and reporting success for both.
func validateMetaWave(wave []preparedMetaOp, buildIndex bool) (*metaPipelineIndex, error) {
	var seen bool
	for i := range wave {
		if wave[i].noop {
			if seen {
				return nil, fmt.Errorf("multiple meta noops in one wave: %w", ErrInvalidArgument)
			}
			seen = true
		}
	}
	if buildIndex {
		return buildMetaPipelineIndex(wave)
	}
	// Without caller-assigned opaques, generated tokens cannot collide.
	return nil, nil
}

func setMetaWaveError(
	c *Client,
	out []MetaResult,
	group []preparedMetaOp,
	status MetaStatus,
	err error,
) {
	for i := range group {
		p := &group[i]
		storeMetaPipelineResult(c, out, p.idx, p, MetaResult{Status: status, err: err})
	}
}

func (c *Client) metaPipelineDispatchWave(
	ctx context.Context, node *addr, group []preparedMetaOp, out []MetaResult,
) error {
	if len(group) == 0 {
		return nil
	}
	box := takeMetaBatchBuffer()
	index, err := buildMetaPipelineIndex(group)
	if err != nil {
		putMetaBatchBuffer(box)
		setMetaWaveError(c, out, group, MetaStatusNotExecuted, err)
		return err
	}
	var barrier encodedMetaBarrier
	need := 0
	for i := range group {
		p := &group[i]
		need += len(p.line) + len(p.body) + len(p.tail)
		if p.noop {
			barrier = p.barrier
		}
	}
	need += metaQuietBarrierLen(barrier)
	if cap(*box) < need {
		*box = make([]byte, 0, need)
	}
	raw := (*box)[:0]
	for i := range group {
		p := &group[i]
		raw = append(raw, p.line...)
		raw = append(raw, p.body...)
		raw = append(raw, p.tail...)
	}
	raw = appendMetaQuietBarrier(raw, barrier)
	*box = raw

	req := buildRequest(group[0].cmd, group[0].key, raw)
	req.rawBox = box
	req.rawPut = putMetaBatchBuffer
	resp := buildQuietBarrierResponse()
	resp.metaPipeC = c
	resp.metaPipeDst = out
	resp.metaPipeGroup = group
	resp.metaPipeIndex = index
	resetMetaPipeSeen(resp, len(group))
	defer releaseReqAndResp(req, resp)

	return c.finishMetaPipelineDispatch(ctx, node, group, out, req, resp)
}

func (c *Client) finishMetaPipelineDispatch(
	ctx context.Context,
	node *addr,
	group []preparedMetaOp,
	out []MetaResult,
	req *request,
	resp *response,
) error {
	dispatchErr := c.dispatchToAddr(withObserveSkip(ctx), node, req, resp)
	switch {
	case dispatchErr == nil:
	case isChargeMetaFault(dispatchErr) && !errors.Is(dispatchErr, ErrMalformedResponse):
		// An explicit fault can abort before MN. Preserve opaque replies, but
		// leave any slot not completed by the reader (including Noop) failed.
		for i := range group {
			p := &group[i]
			if out[p.idx].Status == 0 || out[p.idx].Status == MetaStatusUnknown {
				storeMetaPipelineResult(
					c,
					out,
					p.idx,
					p,
					MetaResult{Status: MetaStatusUnknown, err: dispatchErr},
				)
			}
		}
	default:
		// Dispatch does not expose whether any bytes reached the peer.
		setMetaWaveError(c, out, group, MetaStatusUnknown, dispatchErr)
	}
	return dispatchErr
}

// quietMetaStatus is used only after a real MN with no reply for this command.
// Mutation success can be quiet for explicit single requests on memcached;
// Batch deliberately sends mutations loud to preserve status and echoes.
func quietMetaStatus(cmd []byte, quiet bool, get metaGetFlags) MetaStatus {
	if !quiet {
		return 0
	}
	switch {
	case isMetaGetCommand(cmd):
		if quietGetMiss(get) {
			return MetaStatusEN
		}
	case bytes.Equal(cmd, _MsBytes), bytes.Equal(cmd, _MdBytes), bytes.Equal(cmd, _MaBytes):
		return MetaStatusHD
	}
	return 0
}

func finishMetaSingleReply(req *request, resp *response) error {
	if resp.metaItem == nil || !isMetaMuxCmd(req.cmd) {
		return nil
	}
	if resp.metaFilled {
		if validMetaOpStatus(resp.metaItem.status) {
			return validateMetaSingleEcho(req, resp.metaItem)
		}
		return fmt.Errorf("unexpected meta status: %w", ErrMalformedResponse)
	}
	if resp.endIndicator == _endIndicatorQuietBarrier {
		var get metaGetFlags
		if isMetaGetCommand(req.cmd) {
			get = metaGetWireFlags(req.raw)
		}
		status := quietMetaStatus(req.cmd, true /* quiet */, get)
		if status != 0 {
			resp.metaItem.status = status
			resp.metaItem.gotHD = status == MetaStatusHD
			resp.metaFilled = true
			return nil
		}
	}
	return fmt.Errorf("missing or ambiguous meta response: %w", ErrMalformedResponse)
}

// Compare with the encoded request, not caller slices that may also back dst.
// Only the first line belongs to the command; quiet requests can include mn.
func validateMetaSingleEcho(req *request, item *MetaItem) error {
	if len(item.Opaque) == 0 && len(item.WireKey) == 0 {
		return nil
	}
	line, _, _ := bytes.Cut(req.raw, _CRLFBytes)
	_, rest, _ := bytes.Cut(line, _SpaceBytes)
	key, flags, _ := bytes.Cut(rest, _SpaceBytes)
	binary := false
	for flag := range bytes.SplitSeq(flags, _SpaceBytes) {
		if len(flag) == 0 {
			continue
		}
		switch flag[0] {
		case 'b':
			binary = true
		case 'O':
			// SharedStreams can inject an opaque into a private copy and
			// validate it in the mux. Only compare explicit request tokens here.
			if len(item.Opaque) != 0 && !bytes.Equal(item.Opaque, flag[1:]) {
				return fmt.Errorf("meta opaque mismatch: %w", ErrMalformedResponse)
			}
		}
	}
	if len(item.WireKey) == 0 {
		return nil
	}
	// The parser has already decoded k/b, but not stripped the namespace.
	if binary {
		var decoded [_maxKeySize]byte
		var err error
		key, err = base64DecodeInto(decoded[:0], key)
		if err != nil {
			return fmt.Errorf("invalid binary request key: %w", ErrMalformedResponse)
		}
	}
	if !bytes.Equal(item.Key, key) {
		return fmt.Errorf("meta key mismatch: %w", ErrMalformedResponse)
	}
	return nil
}

func validMetaOpStatus(status MetaStatus) bool {
	switch status {
	case MetaStatusHD, MetaStatusVA, MetaStatusEN, MetaStatusNF, MetaStatusNS, MetaStatusEX:
		return true
	case MetaStatusUnknown, MetaStatusNotExecuted, MetaStatusMN, MetaStatusME:
	}
	return false
}

// finishMetaWaveResults runs only after the barrier, on pooled and shared connections.
func finishMetaWaveResults(resp *response, fault error) error {
	out, group, c := resp.metaPipeDst, resp.metaPipeGroup, resp.metaPipeC
	// Validate before writing any defaults (a malformed wave is not a partial success).
	for i := range group {
		p := &group[i]
		status := out[p.idx].Status
		if p.noop || validMetaOpStatus(status) {
			continue
		}
		if status != 0 ||
			(fault == nil && quietMetaStatus(p.cmd, p.hasGet && p.getFlags.q, p.getFlags) == 0) {
			return fmt.Errorf(
				"missing or invalid meta batch response for slot %d: %w",
				p.idx,
				ErrMalformedResponse,
			)
		}
	}
	for i := range group {
		p := &group[i]
		var status MetaStatus
		switch {
		case p.noop:
			status = MetaStatusMN
		case out[p.idx].Status != 0:
			continue
		case fault != nil:
			status = MetaStatusUnknown
		default:
			status = quietMetaStatus(p.cmd, p.hasGet && p.getFlags.q, p.getFlags)
		}
		res := MetaResult{Status: status}
		if status == MetaStatusUnknown {
			res.err = fault
		}
		storeMetaPipelineResult(c, out, p.idx, p, res)
	}
	return fault
}

// invalidateMetaPipelineDest clears slots written by this node wave so a
// malformed response cannot leave opaque siblings looking successful.
func invalidateMetaPipelineDest(c *Client, out []MetaResult, group []preparedMetaOp) {
	for _, p := range group {
		if p.idx < 0 || p.idx >= len(out) {
			continue
		}
		storeMetaPipelineResult(c, out, p.idx, &p, MetaResult{})
	}
}

func finishMetaPipelineDest(c *Client, out []MetaResult, idx int, p *preparedMetaOp) {
	dst := &out[idx]
	dst.Status = dst.Item.status
	dst.Item.status = 0
	if p == nil || !p.returnKey {
		dst.Item.Key = nil
		if dst.Item.WireKey != nil {
			dst.Item.WireKey = dst.Item.WireKey[:0]
		}
		return
	}
	var fallback []byte
	if c != nil {
		fallback = c.stripNS(p.key)
	}
	copyMetaUserKey(&dst.Item, p.keepUser, c, fallback, true /* returnKey */)
}

func storeMetaPipelineResult(
	c *Client,
	out []MetaResult,
	idx int,
	p *preparedMetaOp,
	res MetaResult,
) {
	keepVal := out[idx].Item.Value
	keepWire := out[idx].Item.WireKey
	var keepUser, keepOpaque []byte
	if p != nil {
		keepUser = p.keepUser
		keepOpaque = p.keepOpaque
	}
	if p == nil || !p.returnKey {
		res.Item.Key = nil
		res.Item.WireKey = nil
	} else {
		var fallback []byte
		if c != nil {
			fallback = c.stripNS(p.key)
		}
		copyMetaUserKey(&res.Item, keepUser, c, fallback, true /* returnKey */)
	}
	if keepVal != nil || res.Item.Value != nil {
		res.Item.Value = ownValue(keepVal, res.Item.Value)
	}
	if len(res.Item.Opaque) == 0 {
		if keepOpaque != nil {
			res.Item.Opaque = keepOpaque[:0]
		}
	} else if keepOpaque != nil {
		res.Item.Opaque = append(keepOpaque[:0], res.Item.Opaque...)
	}
	if len(res.Item.WireKey) == 0 && keepWire != nil {
		res.Item.WireKey = keepWire[:0]
	}
	out[idx] = res
}
