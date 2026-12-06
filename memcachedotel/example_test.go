package memcachedotel_test

import (
	"fmt"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/EyJunge1/go-memcached/memcached"
	"github.com/EyJunge1/go-memcached/memcachedotel"
)

func ExampleNew() {
	// Pass your app's TracerProvider / MeterProvider (SDK + exporters).
	// noop is only for this example so the module stays SDK-free.
	tp := tracenoop.NewTracerProvider()
	mp := metricnoop.NewMeterProvider()

	obs, err := memcachedotel.New(
		memcachedotel.WithTracerProvider(tp),
		memcachedotel.WithMeterProvider(mp),
	)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = obs.Close() }()
	fmt.Println(obs != nil)
	// Output: true
}

func ExampleInstrumentation_Apply() {
	obs, err := memcachedotel.New(
		memcachedotel.WithTracerProvider(tracenoop.NewTracerProvider()),
		memcachedotel.WithMeterProvider(metricnoop.NewMeterProvider()),
	)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = obs.Close() }()

	cfg := memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	}
	obs.Apply(&cfg)
	fmt.Println(cfg.Observer != nil)
	// Output: true
}

func ExampleInstrumentation_RegisterPoolStats() {
	obs, err := memcachedotel.New(
		memcachedotel.WithMeterProvider(metricnoop.NewMeterProvider()),
	)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = obs.Close() }()

	cfg := memcached.Config{
		Servers: []memcached.Server{{Address: "localhost:11211"}},
	}
	obs.Apply(&cfg)

	client, err := memcached.New(cfg)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	defer func() { _ = client.Close() }()

	if err := obs.RegisterPoolStats(client); err != nil {
		fmt.Println("error:", err)
		return
	}
	_ = client
}
