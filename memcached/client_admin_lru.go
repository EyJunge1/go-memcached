package memcached

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"
)

// StatsDetail runs stats detail on, off, or dump into dst.
// dump fills PREFIX/STAT pairs; on/off leaves dst empty. dst must be non-nil.
// Preflight rejections leave dst unchanged.
// Parameter order: ctx, mode, dst (required args before destination).
func (a *AdminNode) StatsDetail(ctx context.Context, mode StatsDetailMode, dst *[]Stat) error {
	addr, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	wire, err := mode.wire()
	if err != nil {
		return err
	}
	req, resp, err := buildStatsDetailCommand(wire)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	if addr.udp {
		return fmt.Errorf("request: %w", udpRequestAllowed(req))
	}
	if mode == StatsDetailDump {
		resp.statsDst = dst
		resp.statsDetail = true
		resp.afterRecv = mapStatsDetailDump
	} else {
		resp.afterRecv = parseAdminReply
		*dst = (*dst)[:0]
	}
	if err := c.dispatchToAddr(ctx, addr, req, resp); err != nil {
		*dst = (*dst)[:0]
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// StatsReset runs stats reset on the bound node.
func (a *AdminNode) StatsReset(ctx context.Context) error {
	addr, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	req, resp, err := buildStatsCommand([]string{"reset"})
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	if addr.udp {
		return fmt.Errorf("request: %w", udpRequestAllowed(req))
	}
	resp.afterRecv = mapStatsResetReply
	if err := c.dispatchToAddr(ctx, addr, req, resp); err != nil {
		return fmt.Errorf("request: %w", err)
	}
	return nil
}

// StatsSizes runs stats sizes on the bound node into dst.
// dst must be non-nil. Reusing dst is the zero-allocation path when caps fit.
// Preflight rejections leave dst unchanged.
func (a *AdminNode) StatsSizes(ctx context.Context, dst *[]Stat) error {
	addr, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if dst == nil {
		return fmt.Errorf("stats dst: %w", ErrInvalidArgument)
	}
	return c.statsIntoOnAddr(ctx, addr, dst, []string{"sizes"})
}

// SlabsReassign moves pages from source to dest. source -1 means any class.
func (a *AdminNode) SlabsReassign(ctx context.Context, source, dest int) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	req, resp, err := buildSlabsReassignCommand(source, dest)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// SlabsAutomove sets the automove policy.
// mode must be SlabsAutomoveStandby, SlabsAutomoveNormal, or SlabsAutomoveAggressive (zero is invalid).
func (a *AdminNode) SlabsAutomove(ctx context.Context, mode SlabsAutomoveMode) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	wire, err := mode.wire()
	if err != nil {
		return err
	}
	req, resp, err := buildSlabsAutomoveCommand(wire)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// LRUTune updates segmented LRU percentages and age multipliers.
// Both multipliers must be finite and non-negative.
func (a *AdminNode) LRUTune(
	ctx context.Context,
	hotPct, warmPct int,
	hotFactor, warmFactor float64,
) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if hotPct < 0 || warmPct < 0 || !validLRUFactor(hotFactor) || !validLRUFactor(warmFactor) {
		return fmt.Errorf("lru tune: %w", ErrInvalidArgument)
	}
	req, resp, err := buildLRUTuneCommand(hotPct, warmPct, hotFactor, warmFactor)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

func validLRUFactor(factor float64) bool {
	return factor >= 0 && !math.IsInf(factor, 0) // The comparison also rejects NaN.
}

// SetLRUMode switches between flat and segmented LRU.
func (a *AdminNode) SetLRUMode(ctx context.Context, mode LRUMode) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if mode != LRUFlat && mode != LRUSegmented {
		return fmt.Errorf("lru mode: %w", ErrInvalidArgument)
	}
	req, resp, err := buildLRUModeCommand(string(mode))
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// LRUTempTTL sets the TEMP_LRU window. A negative value turns TEMP_LRU off.
// Positive durations are truncated to whole seconds and must fit a signed 32-bit integer.
func (a *AdminNode) LRUTempTTL(ctx context.Context, ttl time.Duration) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	secs := int64(ttl / time.Second)
	if secs > math.MaxInt32 {
		return fmt.Errorf("lru temp_ttl: %w", ErrInvalidArgument)
	}
	if ttl < 0 {
		secs = -1
	}
	req, resp, err := buildLRUTempTTLCommand(int(secs))
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// LRUCrawlerMode turns the LRU crawler on or off.
// The zero value is invalid; callers must pass LRUCrawlerDisabled or LRUCrawlerEnabled.
type LRUCrawlerMode int

const (
	// LRUCrawlerDisabled stops the crawler.
	LRUCrawlerDisabled LRUCrawlerMode = iota + 1
	// LRUCrawlerEnabled starts the crawler.
	LRUCrawlerEnabled
)

func validLRUCrawlerMode(mode LRUCrawlerMode) error {
	switch mode {
	case LRUCrawlerDisabled, LRUCrawlerEnabled:
		return nil
	default:
		return fmt.Errorf("lru crawler mode: %w", ErrInvalidArgument)
	}
}

// LRUCrawlerMode turns the LRU crawler on or off.
// mode must be LRUCrawlerDisabled or LRUCrawlerEnabled (zero is invalid).
func (a *AdminNode) LRUCrawlerMode(ctx context.Context, mode LRUCrawlerMode) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if err := validLRUCrawlerMode(mode); err != nil {
		return err
	}
	arg := "disable"
	if mode == LRUCrawlerEnabled {
		arg = "enable"
	}
	req, resp, err := buildLRUCrawlerCommand(arg)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// LRUCrawlerSleep sets crawler pause (0 through 1s; truncated to microseconds).
func (a *AdminNode) LRUCrawlerSleep(ctx context.Context, d time.Duration) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if d < 0 || d > time.Second {
		return fmt.Errorf("lru_crawler sleep: %w", ErrInvalidArgument)
	}
	usec := uint32(d / time.Microsecond)
	req, resp, err := buildLRUCrawlerCommand("sleep", strconvU32(usec))
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// LRUCrawlerToCrawl caps items per slab class on each crawler pass.
func (a *AdminNode) LRUCrawlerToCrawl(ctx context.Context, n uint32) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	req, resp, err := buildLRUCrawlerCommand("tocrawl", strconvU32(n))
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// LRUCrawlerCrawl starts a crawl of classes ("all" or "1,3,10").
func (a *AdminNode) LRUCrawlerCrawl(ctx context.Context, classes string) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if err := validCrawlClasses(classes); err != nil {
		return err
	}
	req, resp, err := buildLRUCrawlerCommand("crawl", classes)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// strconvU32 formats n as a decimal token for admin command arguments.
func strconvU32(n uint32) string {
	return strconv.FormatUint(uint64(n), 10)
}

// requireDeadline returns ErrDeadlineRequired when ctx is nil or has no deadline.
func requireDeadline(ctx context.Context) error {
	if ctx == nil {
		return ErrDeadlineRequired
	}
	if _, ok := ctx.Deadline(); !ok {
		return ErrDeadlineRequired
	}
	return nil
}
