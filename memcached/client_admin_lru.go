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
	if mode == StatsDetailModeDump {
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

// ResetStats runs stats reset on the bound node.
func (a *AdminNode) ResetStats(ctx context.Context) error {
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

// ReassignSlabs moves pages from source to dest. source -1 means any class.
func (a *AdminNode) ReassignSlabs(ctx context.Context, source, dest int) error {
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

// SetSlabsAutomove sets the automove policy.
// mode must be SlabsAutomoveModeStandby, SlabsAutomoveModeNormal, or SlabsAutomoveModeAggressive (zero is invalid).
func (a *AdminNode) SetSlabsAutomove(ctx context.Context, mode SlabsAutomoveMode) error {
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

// TuneLRU updates segmented LRU percentages and age multipliers.
// Both multipliers must be finite and non-negative.
func (a *AdminNode) TuneLRU(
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
	if mode != LRUModeFlat && mode != LRUModeSegmented {
		return fmt.Errorf("lru mode: %w", ErrInvalidArgument)
	}
	req, resp, err := buildLRUModeCommand(string(mode))
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// SetLRUTempTTL sets the TEMP_LRU window. A negative value turns TEMP_LRU off.
// Positive durations are truncated to whole seconds and must fit a signed 32-bit integer.
func (a *AdminNode) SetLRUTempTTL(ctx context.Context, ttl time.Duration) error {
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
// The zero value is invalid; callers must pass LRUCrawlerModeDisabled or LRUCrawlerModeEnabled.
type LRUCrawlerMode int

const (
	// LRUCrawlerModeDisabled stops the crawler.
	LRUCrawlerModeDisabled LRUCrawlerMode = iota + 1
	// LRUCrawlerModeEnabled starts the crawler.
	LRUCrawlerModeEnabled
)

func validLRUCrawlerMode(mode LRUCrawlerMode) error {
	switch mode {
	case LRUCrawlerModeDisabled, LRUCrawlerModeEnabled:
		return nil
	default:
		return fmt.Errorf("lru crawler mode: %w", ErrInvalidArgument)
	}
}

// SetLRUCrawlerMode turns the LRU crawler on or off.
// mode must be LRUCrawlerModeDisabled or LRUCrawlerModeEnabled (zero is invalid).
func (a *AdminNode) SetLRUCrawlerMode(ctx context.Context, mode LRUCrawlerMode) error {
	node, c, err := a.targetPreflight(ctx)
	if err != nil {
		return err
	}
	if err := validLRUCrawlerMode(mode); err != nil {
		return err
	}
	arg := "disable"
	if mode == LRUCrawlerModeEnabled {
		arg = "enable"
	}
	req, resp, err := buildLRUCrawlerCommand(arg)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	return c.doAdminOnAddr(ctx, node, req, resp)
}

// SetLRUCrawlerSleep sets crawler pause (0 through 1s; truncated to microseconds).
func (a *AdminNode) SetLRUCrawlerSleep(ctx context.Context, d time.Duration) error {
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

// SetLRUCrawlerToCrawl caps items per slab class on each crawler pass.
func (a *AdminNode) SetLRUCrawlerToCrawl(ctx context.Context, n uint32) error {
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

// CrawlLRU starts a crawl of classes ("all" or "1,3,10").
func (a *AdminNode) CrawlLRU(ctx context.Context, classes string) error {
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
