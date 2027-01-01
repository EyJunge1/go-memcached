package memcachedotel_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/EyJunge1/go-memcached/memcached"
	"github.com/EyJunge1/go-memcached/memcachedotel"
)

func TestRetrySpansPreserveTimelineAndExceptionContainment(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	inst, err := memcachedotel.New(
		memcachedotel.WithTracerProvider(tp),
		memcachedotel.WithRetrySpans(),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Deliberately observe long after completion, with a gap between attempts.
	start := time.Now().Add(-time.Second)
	ctx, outer := tp.Tracer("test").
		Start(t.Context(), "outer", trace.WithTimestamp(start.Add(-time.Millisecond)))
	defer outer.End()
	const peerText = "peer-secret"
	opErr := fmt.Errorf("%s: %w", peerText, memcached.ErrTransport)
	e := memcached.OpEvent{
		Op: memcached.OpMetaGet, Err: opErr, StartTime: start, Duration: 50 * time.Millisecond,
		Attempts: []memcached.Attempt{
			{
				StartTime: start.Add(3 * time.Millisecond),
				Duration:  7 * time.Millisecond,
				Err:       opErr,
			},
			{
				StartTime: start.Add(35 * time.Millisecond),
				Duration:  9 * time.Millisecond,
				Err:       opErr,
			},
		},
	}
	inst.ObserveOp(ctx, e)

	spans := exporter.GetSpans()
	if len(spans) != 3 {
		t.Fatalf("got %d spans, want one operation and two attempts", len(spans))
	}
	parent := spans[2]
	if parent.Name != "memcached.meta_get" ||
		parent.Parent.SpanID() != outer.SpanContext().SpanID() ||
		!parent.StartTime.Equal(start) ||
		!parent.EndTime.Equal(start.Add(e.Duration)) {
		t.Errorf("unexpected logical span: %+v", parent)
	}
	for i, a := range e.Attempts {
		s := spans[i]
		if s.Name != "memcached.meta_get.attempt" ||
			s.Parent.SpanID() != parent.SpanContext.SpanID() ||
			!s.StartTime.Equal(a.StartTime) ||
			!s.EndTime.Equal(a.StartTime.Add(a.Duration)) ||
			s.StartTime.Before(parent.StartTime) ||
			s.EndTime.After(parent.EndTime) {
			t.Errorf("attempt %d: unexpected span: %+v", i, s)
		}
	}
	for _, s := range spans {
		if len(s.Events) != 1 || s.Events[0].Name != "exception" ||
			!s.Events[0].Time.Equal(s.EndTime) {
			t.Errorf("%s: expected one exception at span end, got %+v", s.Name, s.Events)
		}
		if strings.Contains(fmt.Sprintf("%v %v %v", s.Status, s.Attributes, s.Events), peerText) {
			t.Errorf("%s: exported peer error text", s.Name)
		}
	}
}
