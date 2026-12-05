# OpenTelemetry

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/otel.md)

Tracing and metrics live in a **separate module**: `github.com/EyJunge1/go-memcached/memcachedotel` (own git tag `memcachedotel/v…`).

> [!NOTE]
> Wire your app’s TracerProvider / MeterProvider, then `Apply(&cfg)` **before** `memcached.New`.

> [!IMPORTANT]
> Release coupling: tag core `memcached/vX.Y.Z` first, then bump this module’s `require` and `_instrumentationVersion` and tag `memcachedotel/vX.Y.Z`.

- [Wire-up](#wire-up)
- [What you get](#what-you-get)

## Wire-up

```mermaid
flowchart LR
  TP[TracerProvider] --> NewObs[memcachedotel New]
  MP[MeterProvider] --> NewObs
  NewObs --> Apply[Apply cfg]
  Apply --> NewClient[memcached New]
  NewClient --> PoolStats[RegisterPoolStats]
```

```go
obs, err := memcachedotel.New(
	memcachedotel.WithTracerProvider(otel.GetTracerProvider()),
	memcachedotel.WithMeterProvider(otel.GetMeterProvider()),
)
if err != nil {
	return err
}
defer obs.Close()

cfg := memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
}
obs.Apply(&cfg) // sets Observer + pool hooks

client, err := memcached.New(cfg)
if err != nil {
	return err
}
defer client.Close()

_ = obs.RegisterPoolStats(client) // occupancy gauges
```

Pass your app's SDK providers (exporters included). Options such as `WithKeyAttribute` / `WithRetrySpans` are available on `memcachedotel.New`.

## What you get

- Per-op timing via `Config.Observer` (text / meta / pipeline / admin / stats / watch / dumps)
- Pool hooks from `Apply`
- Optional pool occupancy gauges from `RegisterPoolStats`

Observer callbacks must stay non-blocking — same rule as custom `Pool.OnAcquire` / `OnCreate`.

Install:

```bash
go get github.com/EyJunge1/go-memcached/memcachedotel@v0.3.0
```

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md) · [Limitations](./limitations.md)

