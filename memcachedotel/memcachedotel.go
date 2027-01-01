// Package memcachedotel implements memcached.Observer with OpenTelemetry traces and metrics.
//
// Import this module only when you want OTel; the core client stays free of
// go.opentelemetry.io dependencies. Pass TracerProvider and MeterProvider from
// the application SDK; exporters (OTLP HTTP/gRPC, …) are not configured here.
//
// Operation metrics are labeled by database system, operation, and server
// address and port (when available). Per-operation sizes and counts are
// measurements rather than labels; keys are only available on opt-in spans.
// Duration histograms use second-scale buckets and size histograms use buckets
// in bytes or, for batch size, counts of keys or queued operations.
package memcachedotel

import (
	"errors"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/EyJunge1/go-memcached/memcached"
)

// Sentinel errors returned by New and RegisterPoolStats (setup-only, not I/O).
var (
	// ErrNoProvider is returned when New has neither tracer nor meter provider.
	ErrNoProvider = errors.New("memcachedotel: set WithTracerProvider and/or WithMeterProvider")
	// ErrNilTracerProvider is returned when WithTracerProvider(nil) is used.
	ErrNilTracerProvider = errors.New(
		"memcachedotel: WithTracerProvider requires a non-nil TracerProvider",
	)
	// ErrNilMeterProvider is returned when WithMeterProvider(nil) is used.
	ErrNilMeterProvider = errors.New(
		"memcachedotel: WithMeterProvider requires a non-nil MeterProvider",
	)
	// ErrNilClient is returned by RegisterPoolStats for a nil client only when metrics are enabled.
	ErrNilClient = errors.New("memcachedotel: nil client")
)

const (
	_instrumentationName    = "github.com/EyJunge1/go-memcached/memcachedotel"
	_instrumentationVersion = "0.5.0"

	_metricOpDuration   = "memcached.client.operation.duration"
	_metricOpCalls      = "memcached.client.operation.calls"
	_metricOpErrors     = "memcached.client.operation.errors"
	_metricOpHits       = "memcached.client.operation.hits"
	_metricOpMisses     = "memcached.client.operation.misses"
	_metricOpBatchSize  = "memcached.client.operation.batch.size"
	_metricOpReqBytes   = "memcached.client.operation.request.size"
	_metricOpRespBytes  = "memcached.client.operation.response.size"
	_metricPoolAcquire  = "memcached.client.pool.acquire.duration"
	_metricPoolCreate   = "memcached.client.pool.create.duration"
	_metricPoolAcquireN = "memcached.client.pool.acquire.calls"
	_metricPoolCreateN  = "memcached.client.pool.create.calls"
	_metricPoolConns    = "memcached.client.pool.connections"
	_metricOpRetries    = "memcached.client.operation.retries"
)

type (
	// Option configures New.
	Option interface {
		apply(*options)
	}

	options struct {
		tracerProvider trace.TracerProvider
		meterProvider  metric.MeterProvider
		enableTrace    bool
		enableMetric   bool
		includeKeys    bool
		retrySpans     bool
	}
)

type tracerProviderOption struct {
	tp trace.TracerProvider
}

func (o tracerProviderOption) apply(opts *options) {
	opts.enableTrace = true
	opts.tracerProvider = o.tp
}

type meterProviderOption struct {
	mp metric.MeterProvider
}

func (o meterProviderOption) apply(opts *options) {
	opts.enableMetric = true
	opts.meterProvider = o.mp
}

type keyAttributeOption struct{}

func (keyAttributeOption) apply(opts *options) {
	opts.includeKeys = true
}

type retrySpansOption struct{}

func (retrySpansOption) apply(opts *options) {
	opts.retrySpans = true
}

var (
	_ Option = tracerProviderOption{}
	_ Option = meterProviderOption{}
	_ Option = keyAttributeOption{}
	_ Option = retrySpansOption{}
)

// Instrumentation is a memcached.Observer backed by OpenTelemetry.
type Instrumentation struct {
	tracer  trace.Tracer
	meter   metric.Meter
	metrics *clientMetrics
	poolReg *poolRegistration

	// Only lifecycle callers take this lock; SDK callbacks never acquire it.
	poolRegMu   sync.Mutex
	includeKeys bool
	retrySpans  bool
}

var _ memcached.Observer = (*Instrumentation)(nil)

type clientMetrics struct {
	opDuration       metric.Float64Histogram
	opCalls          metric.Int64Counter
	opErrors         metric.Int64Counter
	opHits           metric.Int64Counter
	opMisses         metric.Int64Counter
	opBatchSize      metric.Int64Histogram
	opReqBytes       metric.Int64Histogram
	opRespBytes      metric.Int64Histogram
	opRetries        metric.Int64Counter
	poolAcquire      metric.Float64Histogram
	poolCreate       metric.Float64Histogram
	poolAcquireCalls metric.Int64Counter
	poolCreateCalls  metric.Int64Counter
	poolConns        metric.Int64ObservableGauge
}

// New builds an Observer. Call WithTracerProvider and/or WithMeterProvider.
func New(opts ...Option) (*Instrumentation, error) {
	var o options
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(&o)
	}
	if !o.enableTrace && !o.enableMetric {
		return nil, ErrNoProvider
	}

	inst := &Instrumentation{includeKeys: o.includeKeys, retrySpans: o.retrySpans}
	if o.enableTrace {
		if o.tracerProvider == nil {
			return nil, ErrNilTracerProvider
		}
		inst.tracer = o.tracerProvider.Tracer(
			_instrumentationName,
			trace.WithInstrumentationVersion(_instrumentationVersion),
		)
	}
	if o.enableMetric {
		if o.meterProvider == nil {
			return nil, ErrNilMeterProvider
		}
		inst.meter = o.meterProvider.Meter(
			_instrumentationName,
			metric.WithInstrumentationVersion(_instrumentationVersion),
		)
		m, err := newClientMetrics(inst.meter)
		if err != nil {
			return nil, fmt.Errorf("memcachedotel: metrics: %w", err)
		}
		inst.metrics = m
	}
	return inst, nil
}

// WithTracerProvider enables tracing. tp must be non-nil.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return tracerProviderOption{tp: tp}
}

// WithMeterProvider enables metrics. mp must be non-nil.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return meterProviderOption{mp: mp}
}

// WithKeyAttribute records OpEvent.Key on spans when present, never on metrics.
// Off by default (keys may be sensitive).
func WithKeyAttribute() Option {
	return keyAttributeOption{}
}

// WithRetrySpans emits a child span per transport attempt when Retries()>0.
// Off by default; retry counts are still recorded on the parent span and as a metric value.
func WithRetrySpans() Option {
	return retrySpansOption{}
}

func newClientMetrics(meter metric.Meter) (*clientMetrics, error) {
	durationSeconds := []float64{
		0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5,
	}
	durationBuckets := metric.WithExplicitBucketBoundaries(durationSeconds...)
	payloadBytes := []float64{
		64, 256, 1024, 4096, 16384, 65536, 131072, 262144, 1048576,
	}
	byteBuckets := metric.WithExplicitBucketBoundaries(payloadBytes...)
	opDuration, err := meter.Float64Histogram(
		_metricOpDuration,
		metric.WithUnit("s"),
		metric.WithDescription("Duration of memcached client operations"),
		durationBuckets,
	)
	if err != nil {
		return nil, err
	}
	opCalls, err := meter.Int64Counter(
		_metricOpCalls,
		metric.WithUnit("{call}"),
		metric.WithDescription("Number of memcached client operations"),
	)
	if err != nil {
		return nil, err
	}
	opErrors, err := meter.Int64Counter(
		_metricOpErrors,
		metric.WithUnit("{error}"),
		metric.WithDescription(
			"Number of failed memcached client operations, excluding ordinary cache outcomes and caller cancellations or deadlines",
		),
	)
	if err != nil {
		return nil, err
	}
	opHits, err := meter.Int64Counter(
		_metricOpHits,
		metric.WithUnit("{hit}"),
		metric.WithDescription("Cache hits on retrieval operations"),
	)
	if err != nil {
		return nil, err
	}
	opMisses, err := meter.Int64Counter(
		_metricOpMisses,
		metric.WithUnit("{miss}"),
		metric.WithDescription("Cache misses on retrieval operations"),
	)
	if err != nil {
		return nil, err
	}
	batchKeys := []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024}
	opBatchSize, err := meter.Int64Histogram(
		_metricOpBatchSize,
		metric.WithUnit("{key}"),
		metric.WithDescription("Number of keys or queued operations in a memcached client call"),
		metric.WithExplicitBucketBoundaries(batchKeys...),
	)
	if err != nil {
		return nil, err
	}
	opReqBytes, err := meter.Int64Histogram(
		_metricOpReqBytes,
		metric.WithUnit("By"),
		metric.WithDescription("Outbound request payload size"),
		byteBuckets,
	)
	if err != nil {
		return nil, err
	}
	opRespBytes, err := meter.Int64Histogram(
		_metricOpRespBytes,
		metric.WithUnit("By"),
		metric.WithDescription("Inbound response value size"),
		byteBuckets,
	)
	if err != nil {
		return nil, err
	}
	opRetries, err := meter.Int64Counter(
		_metricOpRetries,
		metric.WithUnit("{retry}"),
		metric.WithDescription("Number of transport retries after the first attempt"),
	)
	if err != nil {
		return nil, err
	}
	poolAcquire, err := meter.Float64Histogram(
		_metricPoolAcquire,
		metric.WithUnit("s"),
		metric.WithDescription("Duration of each MaxOpen slot wait, including failed waits"),
		durationBuckets,
	)
	if err != nil {
		return nil, err
	}
	poolCreate, err := meter.Float64Histogram(
		_metricPoolCreate,
		metric.WithUnit("s"),
		metric.WithDescription("Duration of connection dial/create"),
		durationBuckets,
	)
	if err != nil {
		return nil, err
	}
	poolAcquireCalls, err := meter.Int64Counter(
		_metricPoolAcquireN,
		metric.WithUnit("{call}"),
		metric.WithDescription("Number of MaxOpen slot waits, including failed waits"),
	)
	if err != nil {
		return nil, err
	}
	poolCreateCalls, err := meter.Int64Counter(
		_metricPoolCreateN,
		metric.WithUnit("{call}"),
		metric.WithDescription("Number of connection dial/create attempts"),
	)
	if err != nil {
		return nil, err
	}
	poolConns, err := meter.Int64ObservableGauge(
		_metricPoolConns,
		metric.WithUnit("{connection}"),
		metric.WithDescription(
			"Pool occupancy: total includes slots reserved for pending dials; idle counts idle connections",
		),
	)
	if err != nil {
		return nil, err
	}
	return &clientMetrics{
		opDuration:       opDuration,
		opCalls:          opCalls,
		opErrors:         opErrors,
		opHits:           opHits,
		opMisses:         opMisses,
		opBatchSize:      opBatchSize,
		opReqBytes:       opReqBytes,
		opRespBytes:      opRespBytes,
		opRetries:        opRetries,
		poolAcquire:      poolAcquire,
		poolCreate:       poolCreate,
		poolAcquireCalls: poolAcquireCalls,
		poolCreateCalls:  poolCreateCalls,
		poolConns:        poolConns,
	}, nil
}
