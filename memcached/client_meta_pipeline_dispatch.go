package memcached

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

func (c *Client) metaPipelineDispatch(ctx context.Context, node *addr, group []preparedMetaOp, out []MetaResult) error {
	if len(group) == 0 {
		return nil
	}
	limit := 0
	if c.rt != nil {
		limit = c.rt.maxWaveOps
	}
	if limit > 0 && len(group) > limit {
		errs := make([]error, 0, (len(group)+limit-1)/limit)
		for i := 0; i < len(group); i += limit {
			end := i + limit
			if end > len(group) {
				end = len(group)
			}
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				break
			}
			if err := c.metaPipelineDispatchWave(ctx, node, group[i:end], out); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	return c.metaPipelineDispatchWave(ctx, node, group, out)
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
		return err
	}
	var barrier MetaNoop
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
	case errors.Is(dispatchErr, ErrMalformedResponse):
		for i := range group {
			p := &group[i]
			storeMetaPipelineResult(c, out, p.idx, p, MetaResult{Status: MetaStatusUnknown, err: dispatchErr})
		}
	case isChargeMetaFault(dispatchErr):
		// An explicit fault can abort before MN. Preserve opaque replies, but
		// leave any slot not completed by the reader (including Noop) failed.
		for i := range group {
			p := &group[i]
			if out[p.idx].Status == 0 {
				storeMetaPipelineResult(c, out, p.idx, p, MetaResult{Status: MetaStatusUnknown, err: dispatchErr})
			}
		}
	case dispatchErr != nil && resp.metaSawReply:
		invalidateMetaPipelineDest(c, out, group)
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
			return nil
		}
		return fmt.Errorf("unexpected meta status: %w", ErrMalformedResponse)
	}
	if resp.endIndicator == _endIndicatorQuietBarrier {
		var get metaGetFlags
		if isMetaGetCommand(req.cmd) {
			get = metaGetWireFlags(req.raw)
		}
		status := quietMetaStatus(req.cmd, true, get)
		if status != 0 {
			resp.metaItem.status = status
			resp.metaItem.gotHD = status == MetaStatusHD
			resp.metaFilled = true
			return nil
		}
	}
	return fmt.Errorf("missing or ambiguous meta response: %w", ErrMalformedResponse)
}

func validMetaOpStatus(status MetaStatus) bool {
	switch status {
	case MetaStatusHD, MetaStatusVA, MetaStatusEN, MetaStatusNF, MetaStatusNS, MetaStatusEX:
		return true
	default:
		return false
	}
}

// finishMetaWaveResults runs only after the barrier and on both transports.
func finishMetaWaveResults(resp *response, fault error) error {
	out, group, c := resp.metaPipeDst, resp.metaPipeGroup, resp.metaPipeC
	// Validate before writing any defaults (a malformed wave is not a partial success).
	for i := range group {
		p := &group[i]
		status := out[p.idx].Status
		if p.noop || validMetaOpStatus(status) {
			continue
		}
		if status != 0 || (fault == nil && quietMetaStatus(p.cmd, p.hasGet && p.getFlags.q, p.getFlags) == 0) {
			return fmt.Errorf("missing or invalid meta batch response for slot %d: %w", p.idx, ErrMalformedResponse)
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
		storeMetaPipelineResult(c, out, p.idx, p, MetaResult{Status: status})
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

func metaQuietBarrierLen(f MetaNoop) int {
	n := len(_MnCRLFBytes)
	if f.ProxyHint != "" {
		n += 2 + len(f.ProxyHint)
	}
	if f.ProxyPath != "" {
		n += 2 + len(f.ProxyPath)
	}
	for _, tok := range f.Extra {
		n += 1 + len(tok) // leading space + token
	}
	return n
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

func storeMetaPipelineResult(c *Client, out []MetaResult, idx int, p *preparedMetaOp, res MetaResult) {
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
	out[idx] = res
	if (p == nil || !p.returnKey) && keepWire != nil {
		out[idx].Item.WireKey = keepWire[:0]
	}
}
