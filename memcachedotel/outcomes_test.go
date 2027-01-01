package memcachedotel_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/EyJunge1/go-memcached/memcached"
	"github.com/EyJunge1/go-memcached/memcachedotel"
)

func TestOperationOutcomesAndErrorRedaction(t *testing.T) {
	const peerText = "echoed-peer-secret"
	type result struct {
		outcome, errType string
		status           codes.Code
	}
	success := result{"success", "", codes.Ok}
	transport := result{"error", "transport", codes.Error}
	other := result{"error", "other", codes.Error}
	canceled := result{"canceled", "", codes.Unset}
	deadline := result{"deadline_exceeded", "", codes.Unset}
	notFound := result{"not_found", "", codes.Ok}
	unknown := errors.New("unclassified")
	socketTimeout := &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}
	contextTimeout := &net.OpError{Op: "dial", Err: context.DeadlineExceeded}
	for _, tc := range []struct {
		name      string
		err       error
		want      result
		recovered bool
	}{
		{name: "success", want: success},
		{name: "not found", err: memcached.ErrNotFound, want: notFound},
		{name: "not stored", err: memcached.ErrNotStored, want: result{"not_stored", "", codes.Ok}},
		{name: "exists", err: memcached.ErrExists, want: result{"exists", "", codes.Ok}},
		{name: "canceled", err: context.Canceled, want: canceled},
		{name: "caller deadline", err: context.DeadlineExceeded, want: deadline},
		{name: "wrapped context deadline", err: contextTimeout, want: deadline},
		{name: "untyped socket timeout", err: socketTimeout, want: other},
		{name: "typed socket timeout", err: fmt.Errorf("%w: %w", memcached.ErrTransport, socketTimeout), want: transport},
		{name: "typed transport with context cause", err: fmt.Errorf("%w: %w", memcached.ErrTransport, contextTimeout), want: transport},
		{name: "client error", err: memcached.ErrClientError, want: result{"error", "client_error", codes.Error}},
		{name: "server error", err: memcached.ErrServerError, want: result{"error", "server_error", codes.Error}},
		{name: "malformed response", err: memcached.ErrMalformedResponse, want: result{"error", "malformed_response", codes.Error}},
		{name: "unknown error", err: unknown, want: other},
		{name: "failure and miss", err: errors.Join(unknown, memcached.ErrNotFound), want: other},
		{name: "miss and failure", err: errors.Join(memcached.ErrNotFound, unknown), want: other},
		{name: "failure and cancellation", err: errors.Join(unknown, context.Canceled), want: other},
		{name: "nested wrapped joins", err: errors.Join(context.DeadlineExceeded,
			fmt.Errorf("inner: %w", errors.Join(memcached.ErrNotStored, fmt.Errorf("failure: %w", unknown)))), want: other},
		{name: "multiple percent-w operands", err: fmt.Errorf("%w: %w", memcached.ErrExists, unknown), want: other},
		{name: "typed failure wins", err: errors.Join(unknown, context.Canceled, memcached.ErrNotFound,
			memcached.ErrMalformedResponse, memcached.ErrServerError), want: result{"error", "server_error", codes.Error}},
		{name: "ordinary outcomes only", err: errors.Join(memcached.ErrExists, memcached.ErrNotFound), want: notFound},
		{name: "cancellation and ordinary outcomes only", err: errors.Join(context.DeadlineExceeded,
			memcached.ErrNotFound, context.Canceled), want: canceled},
		{name: "recovered retry", err: memcached.ErrTransport, want: transport, recovered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			exporter := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				if err := errors.Join(
					tp.Shutdown(context.Background()),
					mp.Shutdown(context.Background()),
				); err != nil {
					t.Error(err)
				}
			})
			inst, err := memcachedotel.New(
				memcachedotel.WithTracerProvider(tp),
				memcachedotel.WithMeterProvider(mp),
				memcachedotel.WithRetrySpans(),
			)
			if err != nil {
				t.Fatal(err)
			}
			var replyErr error
			if tc.err != nil {
				replyErr = fmt.Errorf(
					"operation: %w",
					fmt.Errorf("peer reply %s: %w", peerText, tc.err),
				)
			}
			opErr, opWant := replyErr, tc.want
			if tc.recovered {
				opErr, opWant = nil, success
			}
			inst.ObserveOp(ctx, memcached.OpEvent{
				Op:       memcached.OpDelete,
				Err:      opErr,
				Key:      []byte(peerText),
				Duration: 2 * time.Millisecond,
				Attempts: []memcached.Attempt{
					{Err: replyErr, Duration: time.Millisecond},
					{Err: opErr, Duration: time.Millisecond},
				},
			})

			spans := exporter.GetSpans()
			if len(spans) != 3 {
				t.Fatalf("got %d exported spans, want two attempts and one operation", len(spans))
			}
			for idx, want := range []result{tc.want, opWant, opWant} {
				span := spans[idx] // Synchronous exporter receives the children before the parent.
				if span.Status.Code != want.status || span.Status.Description != "" {
					t.Errorf(
						"span %d: status = %+v, want %v with no description",
						idx,
						span.Status,
						want.status,
					)
				}
				attrs := attribute.NewSet(span.Attributes...)
				if got, _ := attrs.Value("memcached.outcome"); got.AsString() != want.outcome {
					t.Errorf("span %d: outcome = %v, want %q", idx, got, want.outcome)
				}
				if got, ok := attrs.Value(
					"error.type",
				); ok != (want.errType != "") ||
					got.AsString() != want.errType {
					t.Errorf(
						"span %d: error.type = %v (present %t), want %q",
						idx,
						got,
						ok,
						want.errType,
					)
				}
				if want.errType == "" {
					if len(span.Events) != 0 {
						t.Errorf("span %d: unexpected events: %+v", idx, span.Events)
					}
				} else if len(span.Events) != 1 || span.Events[0].Name != "exception" ||
					len(
						span.Events[0].Attributes,
					) != 1 || span.Events[0].Attributes[0] != attribute.String("exception.type", want.errType) {
					t.Errorf(
						"span %d: want a type-only exception event; got %+v",
						idx,
						span.Events,
					)
				}
				if strings.Contains(
					fmt.Sprintf(
						"%s %v %v %v",
						span.Name,
						span.Status,
						span.Attributes,
						span.Events,
					),
					peerText,
				) {
					t.Errorf("span %d exported peer text", idx)
				}
			}

			var rm metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &rm); err != nil {
				t.Fatal(err)
			}
			metrics := collectedMetrics(rm)
			assertOperationCount(
				t,
				metrics["memcached.client.operation.calls"],
				"memcached.outcome",
				opWant.outcome,
			)
			failures, ok := metrics["memcached.client.operation.errors"]
			if opWant.errType != "" {
				assertOperationCount(t, failures, "error.type", opWant.errType)
			} else if ok {
				t.Errorf("unexpected operation error counter: %+v", failures)
			}
		})
	}
}

func assertOperationCount(
	t *testing.T,
	m metricdata.Metrics,
	dimension attribute.Key,
	value string,
) {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok || len(sum.DataPoints) != 1 {
		t.Fatalf("want one counter series for %s=%s, got %+v", dimension, value, m)
	}
	point := sum.DataPoints[0]
	wantAttrs := attribute.NewSet(
		attribute.String(
			"db.system.name",
			_expectedDBSystem,
		),
		attribute.String("db.operation.name", memcached.OpDelete),
		dimension.String(value),
	)
	if point.Value != 1 || !point.Attributes.Equals(&wantAttrs) {
		t.Errorf(
			"%s = %d with %v, want 1 with %v",
			m.Name,
			point.Value,
			point.Attributes.ToSlice(),
			wantAttrs.ToSlice(),
		)
	}
}
