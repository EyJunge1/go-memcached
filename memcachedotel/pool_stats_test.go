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

func TestPoolStatsIncludePendingDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(ctx) }()
	inst, err := memcachedotel.New(memcachedotel.WithMeterProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inst.Close() }()
	entered, release := make(chan struct{}), make(chan struct{})
	dialErr := errors.New("test dial error")
	client, err := memcached.New(memcached.Config{
		Servers: []memcached.Server{{Address: "127.0.0.1:11211"}},
		Transport: memcached.Transport{
			Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(entered)
				select {
				case <-release:
					return nil, dialErr
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if err := inst.RegisterPoolStats(client); err != nil {
		t.Fatal(err)
	}
	dialCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := client.Session(dialCtx, []byte("key"))
		done <- err
	}()
	awaitPoolTest(ctx, t, entered, "pending dial")
	assertPoolGauge(ctx, t, reader, poolGaugeWant{port: 11211, total: 1})
	close(release)
	if err := awaitPoolTest(ctx, t, done, "dial failure"); !errors.Is(err, dialErr) {
		t.Fatalf("session error = %v; want %v", err, dialErr)
	}
	assertPoolGauge(ctx, t, reader, poolGaugeWant{port: 11211})
}

func TestPoolStatsCloseRetriesUnregister(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	sdk := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = sdk.Shutdown(ctx) }()
	unregisterErr := errors.New("test unregister error")
	calls := 0
	provider := notifyingProvider{MeterProvider: sdk, beforeUnregister: func() error {
		calls++
		if calls == 1 {
			return unregisterErr
		}
		return nil
	}}
	inst, err := memcachedotel.New(memcachedotel.WithMeterProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.RegisterPoolStats(clientWithPool(t, "127.0.0.1:11211")); err != nil {
		t.Fatal(err)
	}
	if err := inst.Close(); !errors.Is(err, unregisterErr) {
		t.Fatalf("Close error = %v; want %v", err, unregisterErr)
	}
	assertPoolGauge(ctx, t, reader, poolGaugeWant{port: 11211})
	if err := inst.Close(); err != nil {
		t.Fatal(err)
	}
	assertPoolGauge(ctx, t, reader, poolGaugeWant{})
	if err := inst.Close(); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("Unregister calls = %d; want 2", calls)
	}
}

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
			provider := notifyingProvider{MeterProvider: sdk, beforeUnregister: func() error {
				unregistering <- struct{}{}
				return nil
			}}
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
			assertPoolGauge(ctx, t, reader, poolGaugeWant{port: 11211})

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
				assertPoolGauge(ctx, t, reader, poolGaugeWant{port: 11212})
			}
			if err := inst.Close(); err != nil {
				t.Fatal(err)
			}
			assertPoolGauge(ctx, t, reader, poolGaugeWant{})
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

type poolGaugeWant struct {
	port  int
	total int64
}

func assertPoolGauge(
	ctx context.Context,
	t *testing.T,
	reader *sdkmetric.ManualReader,
	expected poolGaugeWant,
) {
	t.Helper()
	port := expected.port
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
	want := map[string]int64{"idle": 0, "total": expected.total}
	for _, p := range g.DataPoints {
		state, _ := p.Attributes.Value("pool.state")
		gotPort, _ := p.Attributes.Value("server.port")
		value, ok := want[state.AsString()]
		if gotPort != attribute.IntValue(port) || !ok || p.Value != value {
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
		Transport: memcached.Transport{
			Dial: func(context.Context, string, string) (net.Conn, error) {
				return nil, dialErr
			},
		},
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
	beforeUnregister func() error
}

func (p notifyingProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return notifyingMeter{
		Meter:            p.MeterProvider.Meter(name, opts...),
		beforeUnregister: p.beforeUnregister,
	}
}

type notifyingMeter struct {
	metric.Meter
	beforeUnregister func() error
}

func (m notifyingMeter) RegisterCallback(
	cb metric.Callback,
	instruments ...metric.Observable,
) (metric.Registration, error) {
	reg, err := m.Meter.RegisterCallback(cb, instruments...)
	if err != nil {
		return nil, err
	}
	return notifyingRegistration{Registration: reg, beforeUnregister: m.beforeUnregister}, nil
}

type notifyingRegistration struct {
	metric.Registration
	beforeUnregister func() error
}

func (r notifyingRegistration) Unregister() error {
	if err := r.beforeUnregister(); err != nil {
		return err
	}
	return r.Registration.Unregister()
}
