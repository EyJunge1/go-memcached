package memcachedotel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/EyJunge1/go-memcached/memcached"
)

// Apply replaces cfg.Observer. With metrics enabled it also chains the existing
// Pool.OnAcquireWait and Pool.OnDial hooks. Call Apply once per config before
// memcached.New: applying again to the config or a copy duplicates pool metrics.
func (i *Instrumentation) Apply(cfg *memcached.Config) {
	if i == nil || cfg == nil {
		return
	}
	cfg.Observer = i
	if onAcquire, onCreate := i.poolHooks(); onAcquire != nil {
		prevA, prevC := cfg.Pool.OnAcquireWait, cfg.Pool.OnDial
		cfg.Pool.OnAcquireWait = func(e memcached.PoolEvent) {
			onAcquire(e)
			if prevA != nil {
				prevA(e)
			}
		}
		cfg.Pool.OnDial = func(e memcached.PoolEvent) {
			onCreate(e)
			if prevC != nil {
				prevC(e)
			}
		}
	}
}

type poolRegistration struct {
	client atomic.Pointer[memcached.Client]
	reg    metric.Registration
}

// RegisterPoolStats registers observable gauges that sample client.PoolStats.
// The total includes slots reserved for pending dials, not just open connections.
// Call after memcached.New. Subsequent calls replace the registration. Calls
// to RegisterPoolStats and Close are serialized.
// With metrics disabled, RegisterPoolStats returns nil even for a nil client.
// With metrics enabled, a nil client returns [ErrNilClient].
func (i *Instrumentation) RegisterPoolStats(client *memcached.Client) error {
	if i == nil || i.metrics == nil || i.meter == nil {
		return nil
	}
	if client == nil {
		return ErrNilClient
	}
	i.poolRegMu.Lock()
	defer i.poolRegMu.Unlock()
	if err := i.unregisterPoolStatsLocked(); err != nil {
		return err
	}

	const poolState attribute.Key = "pool.state"

	// The SDK can collect while holding its own lock. Use a snapshot specific
	// to this registration so the callback needs no lifecycle lock and a
	// retired callback cannot sample a later registration's client.
	state := &poolRegistration{}
	state.client.Store(client)
	reg, err := i.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		c := state.client.Load()
		if c == nil {
			return nil
		}
		for _, s := range c.PoolStats() {
			base := serverAttributes(s.Server, true /* includeTransport */)
			totalAttrs := make([]attribute.KeyValue, 0, len(base)+1)
			totalAttrs = append(totalAttrs, base...)
			totalAttrs = append(totalAttrs, poolState.String("total"))
			idleAttrs := make([]attribute.KeyValue, 0, len(base)+1)
			idleAttrs = append(idleAttrs, base...)
			idleAttrs = append(idleAttrs, poolState.String("idle"))
			o.ObserveInt64(
				i.metrics.poolConns,
				int64(s.Total),
				metric.WithAttributes(totalAttrs...),
			)
			o.ObserveInt64(i.metrics.poolConns, int64(s.Idle), metric.WithAttributes(idleAttrs...))
		}
		return nil
	}, i.metrics.poolConns)
	if err != nil {
		state.client.Store(nil)
		return fmt.Errorf("memcachedotel: register pool stats: %w", err)
	}
	state.reg = reg
	i.poolReg = state
	return nil
}

// Close stops only the pool observation started by [Instrumentation.RegisterPoolStats].
// It does not close the client or disable operation instrumentation or pool hooks.
// If unregistration fails, Close retains the registration so a later call can retry.
func (i *Instrumentation) Close() error {
	if i == nil {
		return nil
	}
	i.poolRegMu.Lock()
	defer i.poolRegMu.Unlock()
	return i.unregisterPoolStatsLocked()
}

func (i *Instrumentation) unregisterPoolStatsLocked() error {
	if state := i.poolReg; state != nil {
		if err := state.reg.Unregister(); err != nil {
			return fmt.Errorf("memcachedotel: unregister pool stats: %w", err)
		}
		state.client.Store(nil)
		i.poolReg = nil
	}
	return nil
}

type opResult struct {
	outcome string
	errType string
}

func classifyOpResult(err error) opResult {
	switch {
	case err == nil:
		return opResult{outcome: "success"}
	case errors.Is(err, memcached.ErrTransport):
		// Core marks socket/dial timeouts as transport failures even when
		// the underlying error also matches context.DeadlineExceeded.
		return opResult{outcome: "error", errType: "transport"}
	case errors.Is(err, memcached.ErrClientError):
		return opResult{outcome: "error", errType: "client_error"}
	case errors.Is(err, memcached.ErrServerError):
		return opResult{outcome: "error", errType: "server_error"}
	case errors.Is(err, memcached.ErrMalformedResponse):
		return opResult{outcome: "error", errType: "malformed_response"}
	}

	// A non-failure match anywhere in the tree is not enough: another
	// branch can still be an unclassified failure. Typed failures already won.
	if outcome := nonFailureOutcome(err); outcome != "" && !hasUnclassifiedBranch(err) {
		return opResult{outcome: outcome}
	}
	return opResult{outcome: "error", errType: "other"}
}

func nonFailureOutcome(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, memcached.ErrNotFound):
		return "not_found"
	case errors.Is(err, memcached.ErrNotStored):
		return "not_stored"
	case errors.Is(err, memcached.ErrExists):
		return "exists"
	default:
		return ""
	}
}

func hasUnclassifiedBranch(err error) bool {
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if multi, ok := cause.(interface{ Unwrap() []error }); ok {
			if branches := multi.Unwrap(); len(branches) > 0 {
				for _, branch := range branches {
					if branch != nil && hasUnclassifiedBranch(branch) {
						return true
					}
				}
				return false
			}
		}
	}
	// Use the original chain so errors.Is can honor matches on wrappers.
	return nonFailureOutcome(err) == ""
}

func (r opResult) outcomeAttribute() attribute.KeyValue {
	return attribute.String("memcached.outcome", r.outcome)
}

// recordSpan exports only classifier values: wrapped errors can contain peer text.
func (r opResult) recordSpan(span trace.Span, end time.Time) {
	span.SetAttributes(r.outcomeAttribute())
	switch {
	case r.errType != "":
		span.SetAttributes(semconv.ErrorTypeKey.String(r.errType))
		span.AddEvent(
			"exception",
			trace.WithTimestamp(end),
			trace.WithAttributes(semconv.ExceptionType(r.errType)),
		)
		span.SetStatus(codes.Error, "")
	case r.outcome != "canceled" && r.outcome != "deadline_exceeded":
		span.SetStatus(codes.Ok, "")
	}
}

// ObserveOp implements memcached.Observer.
func (i *Instrumentation) ObserveOp(ctx context.Context, e memcached.OpEvent) {
	if i == nil {
		return
	}
	result := classifyOpResult(e.Err)
	if i.tracer != nil {
		start, end := operationSpanTimes(e)
		withAttempts := i.retrySpans && e.Retries() > 0
		spanCtx, span := i.tracer.Start(ctx, "memcached."+e.Op,
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithTimestamp(start),
			trace.WithAttributes(opSpanAttributes(e, i.includeKeys)...),
		)
		result.recordSpan(span, end)
		if withAttempts {
			i.emitRetrySpans(spanCtx, e, start, end)
		}
		span.End(trace.WithTimestamp(end))
	}
	if i.metrics != nil {
		o := metric.WithAttributes(opDimensions(e, false /* includeTransport */)...)
		i.metrics.opCalls.Add(ctx, 1, o, metric.WithAttributes(result.outcomeAttribute()))
		i.metrics.opDuration.Record(ctx, e.Duration.Seconds(), o)
		if result.errType != "" {
			i.metrics.opErrors.Add(
				ctx,
				1,
				o,
				metric.WithAttributes(semconv.ErrorTypeKey.String(result.errType)),
			)
		}
		if e.Hits > 0 {
			i.metrics.opHits.Add(ctx, int64(e.Hits), o)
		}
		if e.Misses > 0 {
			i.metrics.opMisses.Add(ctx, int64(e.Misses), o)
		}
		if e.Keys > 0 {
			i.metrics.opBatchSize.Record(ctx, int64(e.Keys), o)
		}
		if e.RequestBytes > 0 {
			i.metrics.opReqBytes.Record(ctx, e.RequestBytes, o)
		}
		if e.ResponseBytes > 0 {
			i.metrics.opRespBytes.Record(ctx, e.ResponseBytes, o)
		}
		if r := e.Retries(); r > 0 {
			i.metrics.opRetries.Add(ctx, int64(r), o)
		}
	}
}

// Core v0.3.0 events carry only durations, not recorded start times.
func recordedStart(event any) time.Time {
	if timed, ok := event.(interface{ StartedAt() time.Time }); ok {
		return timed.StartedAt()
	}
	return time.Time{}
}

func operationSpanTimes(e memcached.OpEvent) (start, end time.Time) {
	start = recordedStart(e)
	if start.IsZero() {
		end = time.Now()
		start = end.Add(-e.Duration)
	} else {
		end = start.Add(e.Duration)
	}
	// An event with no logical start can arrive after observer work or queuing.
	// Keep the recorded attempt intervals inside even an estimated parent.
	for _, a := range e.Attempts {
		aStart := recordedStart(a)
		if aStart.IsZero() {
			continue
		}
		if aStart.Before(start) {
			start = aStart
		}
		if aEnd := aStart.Add(a.Duration); aEnd.After(end) {
			end = aEnd
		}
	}
	return start, end
}

func (i *Instrumentation) emitRetrySpans(
	ctx context.Context,
	e memcached.OpEvent,
	parentStart, parentEnd time.Time,
) {
	previousEnd := parentStart
	for idx, a := range e.Attempts {
		aStart := recordedStart(a)
		aEnd := aStart.Add(a.Duration)
		if aStart.IsZero() {
			// Duration-only events cannot locate backoff, so lay them out in order.
			aStart = previousEnd
			aEnd = aStart.Add(a.Duration)
			if aEnd.After(parentEnd) {
				aEnd = parentEnd
			}
		}
		serverAttrs := serverAttributes(a.Server, true /* includeTransport */)
		attrs := make([]attribute.KeyValue, 0, 3+len(serverAttrs))
		attrs = append(attrs,
			semconv.DBSystemNameMemcached,
			semconv.DBOperationName(e.Op),
			attribute.Int("memcached.attempt", idx),
		)
		attrs = append(attrs, serverAttrs...)
		_, span := i.tracer.Start(ctx, "memcached."+e.Op+".attempt",
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithTimestamp(aStart),
			trace.WithAttributes(attrs...),
		)
		classifyOpResult(a.Err).recordSpan(span, aEnd)
		span.End(trace.WithTimestamp(aEnd))
		previousEnd = aEnd
	}
}

// poolHooks returns OnAcquireWait/OnDial callbacks for memcached.Pool.
// Prefer Apply, which wires them automatically.
func (i *Instrumentation) poolHooks() (onAcquire, onCreate func(memcached.PoolEvent)) {
	if i == nil || i.metrics == nil {
		return nil, nil
	}
	return func(e memcached.PoolEvent) {
			i.recordPool(context.Background(), e, true /* acquire */)
		}, func(e memcached.PoolEvent) {
			i.recordPool(context.Background(), e, false /* acquire */)
		}
}

func (i *Instrumentation) recordPool(ctx context.Context, e memcached.PoolEvent, acquire bool) {
	attrs := serverAttributes(e.Server, true /* includeTransport */)
	o := metric.WithAttributes(attrs...)
	sec := e.Duration.Seconds()
	if acquire {
		i.metrics.poolAcquireCalls.Add(ctx, 1, o)
		i.metrics.poolAcquire.Record(ctx, sec, o)
		return
	}
	i.metrics.poolCreateCalls.Add(ctx, 1, o)
	i.metrics.poolCreate.Record(ctx, sec, o)
}

func opDimensions(e memcached.OpEvent, includeTransport bool) []attribute.KeyValue {
	return append([]attribute.KeyValue{
		semconv.DBSystemNameMemcached,
		semconv.DBOperationName(e.Op),
	}, serverAttributes(e.Server, includeTransport)...)
}

func opSpanAttributes(e memcached.OpEvent, includeKeys bool) []attribute.KeyValue {
	attrs := append(opDimensions(e, true /* includeTransport */),
		attribute.Int("db.operation.batch.size", e.Keys),
		attribute.Int("memcached.retry_count", e.Retries()),
	)
	if e.Hits > 0 || e.Misses > 0 {
		attrs = append(attrs,
			attribute.Int("memcached.hits", e.Hits),
			attribute.Int("memcached.misses", e.Misses),
		)
	}
	if e.RequestBytes > 0 {
		attrs = append(attrs, attribute.Int64("memcached.request.size", e.RequestBytes))
	}
	if e.ResponseBytes > 0 {
		attrs = append(attrs, attribute.Int64("memcached.response.size", e.ResponseBytes))
	}
	if includeKeys && len(e.Key) > 0 {
		attrs = append(attrs, attribute.String("memcached.key", string(e.Key)))
	}
	return attrs
}

func serverAttributes(s memcached.Server, includeTransport bool) []attribute.KeyValue {
	if s.Address == "" {
		return nil
	}
	host, portStr, err := net.SplitHostPort(s.Address)
	if err != nil {
		return []attribute.KeyValue{semconv.ServerAddress(s.Address)}
	}
	const maxServerAttributes = 3
	attrs := make([]attribute.KeyValue, 0, maxServerAttributes)
	attrs = append(attrs, semconv.ServerAddress(host))
	if port, err := strconv.Atoi(portStr); err == nil {
		attrs = append(attrs, semconv.ServerPort(port))
	}
	if includeTransport && s.Network != "" && s.Network != "tcp" {
		attrs = append(attrs, attribute.String("network.transport", s.Network))
	}
	return attrs
}
