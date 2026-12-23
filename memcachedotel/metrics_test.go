package memcachedotel_test

import (
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/EyJunge1/go-memcached/memcached"
	"github.com/EyJunge1/go-memcached/memcachedotel"
)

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

	server := memcached.Server{Address: "127.0.0.1:11211", Network: "tcp4"}
	var cfg memcached.Config
	inst.Apply(&cfg)
	for _, e := range []memcached.OpEvent{
		{
			Op: "get_multi", Server: server, Duration: 400 * time.Microsecond,
			Key: []byte("user:1"), Keys: 3, Hits: 1, Misses: 2,
			RequestBytes: 64, ResponseBytes: 65536, Attempts: make([]memcached.Attempt, 2),
		},
		{
			Op: "get_multi", Server: server, Duration: 12 * time.Millisecond,
			Key: []byte("user:2"), Keys: 7, Hits: 4, Misses: 3,
			RequestBytes: 256, ResponseBytes: 1048576, Attempts: make([]memcached.Attempt, 3),
		},
	} {
		inst.ObserveOp(ctx, e)
		p := memcached.PoolEvent{Server: server, Duration: e.Duration}
		cfg.Pool.OnAcquire(p)
		cfg.Pool.OnCreate(p)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	metrics := collectedMetrics(rm)
	opAttrs := attribute.NewSet(
		attribute.String("db.system.name", "memcached"), attribute.String("db.operation.name", "get_multi"),
		attribute.String("server.address", "127.0.0.1"), attribute.Int("server.port", 11211),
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
				wantAttrs = attribute.NewSet(append(opAttrs.ToSlice(), attribute.String("memcached.outcome", "success"))...)
			}
			if !p.Attributes.Equals(&wantAttrs) || p.Value != want {
				t.Fatalf("point = %v, %d; want %v, %d", p.Attributes.ToSlice(), p.Value, wantAttrs.ToSlice(), want)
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
			if subMS < 0 || twelveMS < 0 || p.Count != 2 || p.BucketCounts[subMS] != 1 || p.BucketCounts[twelveMS] != 1 {
				t.Fatalf("400µs and 12ms did not land in their expected seconds buckets: %+v", p)
			}
			if name == op+"duration" && !p.Attributes.Equals(&opAttrs) {
				t.Fatalf("duration attributes = %v; want %v", p.Attributes.ToSlice(), opAttrs.ToSlice())
			}
		})
	}

	spans := tp.ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want 2", len(spans))
	}
	attrs := attribute.NewSet(spans[0].Attrs...)
	for _, want := range []attribute.KeyValue{
		attribute.String("memcached.key", "user:1"), attribute.Int("db.operation.batch.size", 3),
		attribute.Int("memcached.hits", 1), attribute.Int("memcached.misses", 2),
		attribute.Int64("memcached.request.size", 64), attribute.Int64("memcached.response.size", 65536),
		attribute.Int("memcached.retry_count", 1),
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
