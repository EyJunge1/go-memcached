package memcached

import (
	"bytes"
	"context"
	"time"
)

// Stable OpEvent.Op vocabulary. Meta single-ops use Go-facing names
// (OpMetaGet for Meta().Get); text ops keep wire verbs that already match
// method names (OpGet, OpSet, …). Observers and exporters should match these
// strings (prefer the Op* constants) rather than inventing aliases.
const (
	// OpGet is text get.
	OpGet = "get"
	// OpGets is text gets.
	OpGets = "gets"
	// OpGat is text gat.
	OpGat = "gat"
	// OpGats is text gats.
	OpGats = "gats"
	// OpSet is text set.
	OpSet = "set"
	// OpAdd is text add.
	OpAdd = "add"
	// OpReplace is text replace.
	OpReplace = "replace"
	// OpAppend is text append.
	OpAppend = "append"
	// OpPrepend is text prepend.
	OpPrepend = "prepend"
	// OpCAS is text cas (wire string "cas").
	OpCAS = "cas"
	// OpDelete is text delete.
	OpDelete = "delete"
	// OpTouch is text touch.
	OpTouch = "touch"
	// OpIncr is text incr.
	OpIncr = "incr"
	// OpDecr is text decr.
	OpDecr = "decr"
	// OpMetaGet is Meta().Get (mg).
	OpMetaGet = "meta_get"
	// OpMetaSet is Meta().Set (ms).
	OpMetaSet = "meta_set"
	// OpMetaDelete is Meta().Delete (md).
	OpMetaDelete = "meta_delete"
	// OpMetaArithmetic is Meta().Arithmetic (ma).
	OpMetaArithmetic = "meta_arithmetic"
	// OpMetaDebug is Meta().Debug (me).
	OpMetaDebug = "meta_debug"
	// OpMetaNoop is Meta().Noop (mn).
	OpMetaNoop = "meta_noop"
	// OpStats is stats.
	OpStats = "stats"
	// OpVersion is version.
	OpVersion = "version"
	// OpFlushAll is flush_all.
	OpFlushAll = "flush_all"
	// OpWatch is watch.
	OpWatch = "watch"
	// OpMetaDump / OpMgDump are dump-stream overrides; the wire verb is lru_crawler.
	// Constant names match MgDump/MetaDump methods; values stay wire tokens.
	OpMetaDump = "metadump"
	// OpMgDump is the mgdump dump-stream observer name.
	OpMgDump = "mgdump"
	// OpPipeline is text Pipeline.Run.
	OpPipeline = "pipeline"
	// OpMetaBatch is Meta().Batch / NodeMetaClient.Batch.
	OpMetaBatch = "meta_batch"
	// OpDiscovery is AutoDiscovery refresh.
	OpDiscovery = "discovery"
	// OpUnknown is a fallback when no Op* matches.
	OpUnknown = "unknown"
	// OpVerbosity is admin verbosity.
	OpVerbosity = "verbosity"
	// OpShutdown is admin shutdown.
	OpShutdown = "shutdown"
	// OpCacheMemLimit is admin cache_memlimit.
	OpCacheMemLimit = "cache_memlimit"
	// OpRefreshCerts is admin refresh_certs.
	OpRefreshCerts = "refresh_certs"
	// OpSlabs is admin slabs.
	OpSlabs = "slabs"
	// OpLRU is admin lru.
	OpLRU = "lru"
	// OpLRUCrawler is admin lru_crawler.
	OpLRUCrawler = "lru_crawler"
)

type (
	// Observer receives operation timing after each logical client call.
	// A bound Session reports local rejections too, except unknown Store modes
	// with no corresponding operation. Pipeline size is zero until available.
	// Implementations must be non-blocking; nil Config.Observer disables observation.
	// Periodic discovery notifications are asynchronous and may be dropped under load.
	// OpenTelemetry adapters live in a separate module so this package stays dep-free.
	Observer interface {
		ObserveOp(ctx context.Context, e OpEvent)
	}

	// Attempt is one transport try within a logical operation (including the first).
	Attempt struct {
		// StartTime is when this transport try began, excluding retry backoff.
		StartTime time.Time
		// Err is set when the attempt failed.
		Err error
		// Server is the node tried for this attempt.
		Server Server
		// Duration covers this single transport try.
		Duration time.Duration
	}

	// OpEvent is one observed client operation (single command or pipeline run).
	OpEvent struct {
		// StartTime is the logical operation start, when recorded.
		StartTime time.Time
		// Err is the returned call error (nil on success).
		Err error
		// Server is the primary node when known; zero when routing failed early.
		Server Server
		// Op is the command or batch name; see Op* constants for the stable vocabulary.
		Op string
		// Key is an optional single key for opt-in exporters. The core may set it
		// for single-key calls; exporters must not record it unless explicitly enabled.
		Key []byte
		// Attempts lists each transport try for dispatch paths that retry.
		// Empty when the observer sits above fanout/pipeline aggregation.
		// Retries() is max(0, len(Attempts)-1).
		Attempts []Attempt
		// Duration covers the full logical call including retries and fanout wait.
		Duration time.Duration
		// Keys is the number of keys or queued ops, not key contents.
		Keys int
		// Hits counts completed retrieval hits, including metadata-only hits.
		Hits int
		// Misses counts completed retrieval misses, including quiet misses.
		Misses int
		// RequestBytes is approximate outbound payload size (wire body / stored value).
		RequestBytes int64
		// ResponseBytes is approximate inbound value bytes on retrievals.
		ResponseBytes int64
		// ConfigID is set for OpDiscovery (auto-discovery) when known.
		ConfigID int64
	}
)

// StartedAt returns the recorded transport start, or zero if it was not recorded.
func (a Attempt) StartedAt() time.Time { return a.StartTime }

// StartedAt returns the recorded logical operation start, or zero if it was not recorded.
func (e OpEvent) StartedAt() time.Time { return e.StartTime }

// Retries returns how many times the op was retried after the first attempt.
func (e OpEvent) Retries() int {
	if len(e.Attempts) <= 1 {
		return 0
	}
	return len(e.Attempts) - 1
}

func (c *Client) observer() Observer {
	if c == nil || c.rt == nil {
		return nil
	}
	return c.rt.observer
}

func (c *Client) observeOp(
	ctx context.Context,
	start time.Time,
	op string,
	node *addr,
	keys int,
	err error,
) {
	c.observeEvent(ctx, OpEvent{
		Op:        op,
		Server:    serverFromAddr(node),
		StartTime: start,
		Duration:  time.Since(start),
		Err:       err,
		Keys:      keys,
	})
}

func (c *Client) observeEvent(ctx context.Context, e OpEvent) {
	obs := c.observer()
	if obs == nil {
		return
	}
	// Defensive copies: Observer may retain OpEvent slices after return.
	if n := len(e.Attempts); n > 0 {
		e.Attempts = append([]Attempt(nil), e.Attempts...)
	}
	if n := len(e.Key); n > 0 {
		e.Key = append([]byte(nil), e.Key...)
	}
	defer func() { _ = recover() }()
	obs.ObserveOp(ctx, e)
}

func (c *Client) observeDispatch(
	ctx context.Context, start time.Time, node *addr, req *request, err error, attempts []Attempt,
) {
	if observeSkipped(ctx) {
		return
	}
	c.observeEvent(ctx, OpEvent{
		Op:           opName(req),
		Server:       serverFromAddr(node),
		StartTime:    start,
		Duration:     time.Since(start),
		Err:          err,
		Keys:         1,
		RequestBytes: requestWireBytes(req),
		Attempts:     attempts,
	})
}

// addMetaGetResult accepts only a finalized, fresh retrieval slot. Unset
// slots (unsent or invalidated) and per-slot failures do not count.
func (e *OpEvent) addMetaGetResult(dst *MetaResult) {
	if dst.err != nil {
		return
	}
	switch dst.Status {
	case MetaStatusVA:
		e.Hits++
		e.ResponseBytes += int64(len(dst.Item.Value))
	case MetaStatusHD:
		e.Hits++
	case MetaStatusEN, MetaStatusNF:
		e.Misses++
	case MetaStatusUnknown,
		MetaStatusNotExecuted,
		MetaStatusNS,
		MetaStatusEX,
		MetaStatusMN,
		MetaStatusME:
		return
	}
}

func (c *Client) observeMetaBatch(
	ctx context.Context,
	start time.Time,
	node *addr,
	err error,
	ops []MetaOp,
	dst []MetaResult,
	dstReset bool,
) {
	e := OpEvent{
		Op:        OpMetaBatch,
		Server:    serverFromAddr(node),
		StartTime: start,
		Err:       err,
		Keys:      len(ops),
	}
	if dstReset {
		for i := range ops {
			if ops[i].Get != nil {
				e.addMetaGetResult(&dst[i])
			}
		}
	}
	e.Duration = time.Since(start)
	c.observeEvent(ctx, e)
}

type ctxKeyObserveSkip struct{}

// withObserveSkip marks ctx so nested dispatchToAddr does not emit OpEvents.
// Used when a higher-level call (Get, pipeline, broadcast) already observes.
func withObserveSkip(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxKeyObserveSkip{}, true /* present */)
}

func observeSkipped(ctx context.Context) bool {
	return ctx.Value(ctxKeyObserveSkip{}) != nil
}

func serverFromAddr(a *addr) Server {
	if a == nil {
		return Server{}
	}
	return Server{Network: a.Network, Address: a.Address}
}

func opName(req *request) string {
	if req == nil || len(req.cmd) == 0 {
		return OpUnknown
	}
	switch {
	case bytes.Equal(req.cmd, _MgBytes):
		return OpMetaGet
	case bytes.Equal(req.cmd, _MsBytes):
		return OpMetaSet
	case bytes.Equal(req.cmd, _MdBytes):
		return OpMetaDelete
	case bytes.Equal(req.cmd, _MaBytes):
		return OpMetaArithmetic
	case bytes.Equal(req.cmd, _MeBytes):
		return OpMetaDebug
	case bytes.Equal(req.cmd, _MnBytes):
		return OpMetaNoop
	default:
		return string(req.cmd)
	}
}

func requestWireBytes(req *request) int64 {
	if req == nil {
		return 0
	}
	return int64(len(req.raw) + len(req.body) + len(req.tail))
}
