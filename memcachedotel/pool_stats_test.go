package memcachedotel_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/EyJunge1/go-memcached/memcached"
	"github.com/EyJunge1/go-memcached/memcachedotel"
)

func TestPoolStatsCollectDuringLifecycleChange(t *testing.T) {
	for _, replace := range []bool{false, true} {
		name := "close"
		if replace {
			name = "replace"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			reader := sdkmetric.NewManualReader()
			sdk := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			unregistering := make(chan struct{}, 1)
			provider := notifyingProvider{MeterProvider: sdk, unregistering: unregistering}
			inst, err := memcachedotel.New(memcachedotel.WithMeterProvider(provider))
			if err != nil {
				t.Fatal(err)
			}

			// The SDK runs single-instrument callbacks before multi-instrument
			// callbacks while holding its pipeline mutex.
			entered, resume := make(chan struct{}), make(chan struct{})
			var armed atomic.Bool
			_, err = sdk.Meter("test").Int64ObservableGauge("test.collect.barrier",
				metric.WithInt64Callback(func(ctx context.Context, _ metric.Int64Observer) error {
					if armed.Swap(false) {
						close(entered)
						select {
						case <-resume:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				}))
			if err != nil {
				t.Fatal(err)
			}

			oldClient := clientWithPool(t, "127.0.0.1:11211")
			newClient := clientWithPool(t, "127.0.0.1:11212")
			if err := inst.RegisterPoolStats(oldClient); err != nil {
				t.Fatal(err)
			}
			assertPoolGauge(ctx, t, reader, 11211)

			armed.Store(true)
			collected := make(chan error, 1)
			go func() {
				var rm metricdata.ResourceMetrics
				collected <- reader.Collect(ctx, &rm)
			}()
			awaitPoolTest(ctx, t, entered, "collect entering the SDK callback")
			changed := make(chan error, 1)
			go func() {
				if replace {
					changed <- inst.RegisterPoolStats(newClient)
				} else {
					changed <- inst.Close()
				}
			}()
			awaitPoolTest(ctx, t, unregistering, "lifecycle change entering SDK unregister")
			close(resume)
			if err := awaitPoolTest(ctx, t, collected, "concurrent collect"); err != nil {
				t.Fatal(err)
			}
			if err := awaitPoolTest(ctx, t, changed, "concurrent lifecycle change"); err != nil {
				t.Fatal(err)
			}
			if replace {
				assertPoolGauge(ctx, t, reader, 11212)
			}
			if err := inst.Close(); err != nil {
				t.Fatal(err)
			}
			assertPoolGauge(ctx, t, reader, 0)
			if err := sdk.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func awaitPoolTest[T any](ctx context.Context, t *testing.T, ch <-chan T, step string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s: %v", step, ctx.Err())
		var zero T
		return zero
	}
}

func assertPoolGauge(ctx context.Context, t *testing.T, reader *sdkmetric.ManualReader, port int) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	m, present := collectedMetrics(rm)["memcached.client.pool.connections"]
	if port == 0 {
		if present {
			t.Fatalf("pool gauge still reported after Close: %+v", m)
		}
		return
	}
	g, ok := m.Data.(metricdata.Gauge[int64])
	if !ok || len(g.DataPoints) != 2 {
		t.Fatalf("expected two pool gauge points for port %d, got %+v", port, m)
	}
	want := map[string]bool{"idle": true, "total": true}
	for _, p := range g.DataPoints {
		state, _ := p.Attributes.Value("pool.state")
		gotPort, _ := p.Attributes.Value("server.port")
		if gotPort != attribute.IntValue(port) || !want[state.AsString()] || p.Value != 0 {
			t.Fatalf("unexpected gauge point for port %d: %+v", port, p)
		}
		delete(want, state.AsString())
	}
}

func clientWithPool(t *testing.T, addr string) *memcached.Client {
	t.Helper()
	// Create a pool without opening a socket. Its server identifies the sampled client.
	dialErr := errors.New("test dial error")
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: addr}},
		Transport: memcached.Transport{Dial: func(context.Context, string, string) (net.Conn, error) {
			return nil, dialErr
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.Session(t.Context(), []byte("key")); !errors.Is(err, dialErr) {
		t.Fatalf("session error = %v; want %v", err, dialErr)
	}
	return client
}

type notifyingProvider struct {
	metric.MeterProvider
	unregistering chan<- struct{}
}

func (p notifyingProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return notifyingMeter{Meter: p.MeterProvider.Meter(name, opts...), unregistering: p.unregistering}
}

type notifyingMeter struct {
	metric.Meter
	unregistering chan<- struct{}
}

func (m notifyingMeter) RegisterCallback(cb metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	reg, err := m.Meter.RegisterCallback(cb, instruments...)
	if err != nil {
		return nil, err
	}
	return notifyingRegistration{Registration: reg, unregistering: m.unregistering}, nil
}

type notifyingRegistration struct {
	metric.Registration
	unregistering chan<- struct{}
}

func (r notifyingRegistration) Unregister() error {
	r.unregistering <- struct{}{}
	return r.Registration.Unregister()
}
