package memcachedotel_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/EyJunge1/go-memcached/memcached"
	"github.com/EyJunge1/go-memcached/memcachedotel"
)

const _expectedDBSystem = "memcached"

func TestApplyChainsPoolHooksOnce(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(ctx) }()
	inst, err := memcachedotel.New(memcachedotel.WithMeterProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	var cfg memcached.Config
	var waits, creates int
	cfg.Pool.OnAcquireWait = func(memcached.PoolEvent) { waits++ }
	cfg.Pool.OnDial = func(memcached.PoolEvent) { creates++ }
	inst.Apply(&cfg)
	cfg.Pool.OnAcquireWait(
		memcached.PoolEvent{Duration: time.Second, Err: context.DeadlineExceeded},
	)
	cfg.Pool.OnDial(memcached.PoolEvent{Duration: time.Second})
	if waits != 1 || creates != 1 {
		t.Fatalf("user hooks: waits=%d creates=%d; want one each", waits, creates)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	metrics := collectedMetrics(rm)
	for _, hook := range []string{"acquire", "create"} {
		prefix := "memcached.client.pool." + hook + "."
		calls, duration := metrics[prefix+"calls"], metrics[prefix+"duration"]
		sum, ok := calls.Data.(metricdata.Sum[int64])
		if !ok || len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1 {
			t.Errorf("expected one %s call, got %+v", hook, calls)
		}
		hist, ok := duration.Data.(metricdata.Histogram[float64])
		if !ok || len(hist.DataPoints) != 1 || hist.DataPoints[0].Count != 1 ||
			hist.DataPoints[0].Sum != 1 {
			t.Errorf("expected one one-second %s sample, got %+v", hook, duration)
		}
	}
	for _, suffix := range []string{"calls", "duration"} {
		m := metrics["memcached.client.pool.acquire."+suffix]
		if !strings.Contains(m.Description, "MaxOpen") ||
			!strings.Contains(m.Description, "wait") {
			t.Errorf("%s should describe MaxOpen waits, got %q", m.Name, m.Description)
		}
	}
}

func TestMetricDimensionsAndMeasurements(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	tp := &recordingTracerProvider{}
	inst, err := memcachedotel.New(memcachedotel.WithMeterProvider(provider),
		memcachedotel.WithTracerProvider(tp), memcachedotel.WithKeyAttribute())
	if err != nil {
		t.Fatal(err)
	}

	const (
		operation          = "get_multi"
		serverHost         = "127.0.0.1"
		serverPort         = 11211
		successOutcome     = "success"
		firstKey           = "user:1"
		firstBatchSize     = 3
		firstHits          = 1
		firstMisses        = 2
		firstRequestBytes  = 64
		firstResponseBytes = 65536
		firstRetries       = 1
	)
	server := memcached.Server{Address: "127.0.0.1:11211", Network: "tcp4"}
	var cfg memcached.Config
	inst.Apply(&cfg)
	for _, e := range []memcached.OpEvent{
		{
			Op: operation, Server: server, Duration: 400 * time.Microsecond,
			Key: []byte(firstKey), Keys: firstBatchSize, Hits: firstHits, Misses: firstMisses,
			RequestBytes: firstRequestBytes, ResponseBytes: firstResponseBytes, Attempts: make([]memcached.Attempt, 2),
		},
		{
			Op: operation, Server: server, Duration: 12 * time.Millisecond,
			Key: []byte("user:2"), Keys: 7, Hits: 4, Misses: 3,
			RequestBytes: 256, ResponseBytes: 1048576, Attempts: make([]memcached.Attempt, 3),
		},
	} {
		inst.ObserveOp(ctx, e)
		p := memcached.PoolEvent{Server: server, Duration: e.Duration}
		cfg.Pool.OnAcquireWait(p)
		cfg.Pool.OnDial(p)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	metrics := collectedMetrics(rm)
	opAttrs := attribute.NewSet(
		attribute.String(
			"db.system.name",
			_expectedDBSystem,
		),
		attribute.String("db.operation.name", operation),
		attribute.String("server.address", serverHost),
		attribute.Int("server.port", serverPort),
	)
	const op = "memcached.client.operation."
	for name, want := range map[string]int64{"calls": 2, "hits": 5, "misses": 5, "retries": 3} {
		t.Run(name, func(t *testing.T) {
			sum, ok := metrics[op+name].Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) != 1 {
				t.Fatalf("expected one sum series, got %#v", metrics[op+name].Data)
			}
			p := sum.DataPoints[0]
			wantAttrs := opAttrs
			if name == "calls" {
				wantAttrs = attribute.NewSet(
					append(
						opAttrs.ToSlice(),
						attribute.String("memcached.outcome", successOutcome),
					)...,
				)
			}
			if !p.Attributes.Equals(&wantAttrs) || p.Value != want {
				t.Fatalf(
					"point = %v, %d; want %v, %d",
					p.Attributes.ToSlice(),
					p.Value,
					wantAttrs.ToSlice(),
					want,
				)
			}
		})
	}
	for _, tt := range []struct {
		name, unit string
		low, high  int64
	}{
		{"batch.size", "{key}", 3, 7},
		{"request.size", "By", 64, 256},
		{"response.size", "By", 65536, 1048576},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := metrics[op+tt.name]
			h, ok := m.Data.(metricdata.Histogram[int64])
			if m.Unit != tt.unit || !ok || len(h.DataPoints) != 1 {
				t.Fatalf("expected one histogram series in %s, got %#v", tt.unit, m)
			}
			p := h.DataPoints[0]
			if !p.Attributes.Equals(&opAttrs) || p.Count != 2 || p.Sum != tt.low+tt.high {
				t.Fatalf("unexpected histogram point: %+v", p)
			}
			if tt.unit == "By" && (!slices.Contains(p.Bounds, float64(tt.low)) ||
				!slices.Contains(p.Bounds, float64(tt.high))) {
				t.Fatalf("byte buckets %v do not cover %d and %d", p.Bounds, tt.low, tt.high)
			}
		})
	}
	for _, name := range []string{op + "duration", "memcached.client.pool.acquire.duration", "memcached.client.pool.create.duration"} {
		t.Run(name, func(t *testing.T) {
			m := metrics[name]
			h, ok := m.Data.(metricdata.Histogram[float64])
			if m.Unit != "s" || !ok || len(h.DataPoints) != 1 {
				t.Fatalf("expected one duration histogram series in seconds, got %#v", m)
			}
			p := h.DataPoints[0]
			subMS, twelveMS := slices.Index(p.Bounds, 0.0005), slices.Index(p.Bounds, 0.025)
			if subMS < 0 || twelveMS < 0 || p.Count != 2 || p.BucketCounts[subMS] != 1 ||
				p.BucketCounts[twelveMS] != 1 {
				t.Fatalf("400µs and 12ms did not land in their expected seconds buckets: %+v", p)
			}
			if name == op+"duration" && !p.Attributes.Equals(&opAttrs) {
				t.Fatalf(
					"duration attributes = %v; want %v",
					p.Attributes.ToSlice(),
					opAttrs.ToSlice(),
				)
			}
		})
	}

	spans := tp.ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want 2", len(spans))
	}
	attrs := attribute.NewSet(spans[0].Attrs...)
	for _, want := range []attribute.KeyValue{
		attribute.String("memcached.key", firstKey), attribute.Int("db.operation.batch.size", firstBatchSize),
		attribute.Int("memcached.hits", firstHits), attribute.Int("memcached.misses", firstMisses),
		attribute.Int64("memcached.request.size", firstRequestBytes), attribute.Int64("memcached.response.size", firstResponseBytes),
		attribute.Int("memcached.retry_count", firstRetries),
	} {
		if got, ok := attrs.Value(want.Key); !ok || got != want.Value {
			t.Errorf("span attribute %s = %v; want %v", want.Key, got, want.Value)
		}
	}
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func collectedMetrics(rm metricdata.ResourceMetrics) map[string]metricdata.Metrics {
	out := make(map[string]metricdata.Metrics)
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			out[m.Name] = m
		}
	}
	return out
}
