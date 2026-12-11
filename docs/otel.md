# OpenTelemetry

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/otel.md)

Tracing and metrics live in a **separate module**: `github.com/EyJunge1/go-memcached/memcachedotel` (own git tag `memcachedotel/v…`).

> [!NOTE]
> Wire your app’s TracerProvider / MeterProvider, then `Apply(&cfg)` **before** `memcached.New`.

> [!IMPORTANT]
> **Lockstep release:** tag core `memcached/vX.Y.Z` first, then bump this module’s `require` and `_instrumentationVersion` and tag `memcachedotel/vX.Y.Z` with the same `X.Y.Z`. Keep the Compat-Set below in sync across both modules. Release CI checks that `memcachedotel`’s `require` matches the tagged core version.

Setup-only sentinels from `memcachedotel.New` / `RegisterPoolStats` (not I/O outcomes): `ErrNoProvider`, `ErrNilTracerProvider`, `ErrNilMeterProvider`, `ErrNilClient`.

- [Wire-up](#wire-up)
- [What you get](#what-you-get)
- [Compat-Set](#compat-set)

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

Spans are named `memcached.` + `OpEvent.Op` (for example `memcached.get`, `memcached.meta_get` for `OpMetaGet`, `memcached.meta_batch` for `OpMetaBatch`). Instrument names and attribute keys below are **stable** — treat renames as SemVer-sensitive.

### Metric instruments

| Name | Type | Unit |
| --- | --- | --- |
| `memcached.client.operation.duration` | histogram | `s` |
| `memcached.client.operation.calls` | counter | `{call}` |
| `memcached.client.operation.errors` | counter | `{error}` |
| `memcached.client.operation.hits` | counter | `{hit}` |
| `memcached.client.operation.misses` | counter | `{miss}` |
| `memcached.client.operation.request.size` | histogram | `By` |
| `memcached.client.operation.response.size` | histogram | `By` |
| `memcached.client.operation.retries` | counter | `{retry}` |
| `memcached.client.pool.acquire.duration` | histogram | `s` |
| `memcached.client.pool.create.duration` | histogram | `s` |
| `memcached.client.pool.acquire.calls` | counter | `{call}` |
| `memcached.client.pool.create.calls` | counter | `{call}` |
| `memcached.client.pool.connections` | observable gauge | `{connection}` |

`operation.calls` is split by `memcached.outcome`: `success`, `not_found`, `not_stored`, `exists`, `canceled`, `deadline_exceeded`, or `error`. This classifies the operation's returned error; a retrieval miss reported through a result rather than an error still uses the existing hit/miss measurements when available.

`operation.errors` counts only failed logical operations, not ordinary cache outcomes, caller cancellations or caller deadlines. It is split by `error.type`: `transport`, `client_error`, `server_error`, `malformed_response`, or `other`. A dial or socket timeout classified by core as `ErrTransport` is still `transport`. Sum across `memcached.outcome` or `error.type` when dashboards need totals; error rates may be lower than when every non-nil error was counted.

Joined errors (including wrapped joins) produce one classification regardless of branch order. The first matching category wins in this order: `transport`, `client_error`, `server_error`, `malformed_response`, any other failure (`other`), `canceled`, `deadline_exceeded`, `not_found`, `not_stored`, `exists`. A miss or cancellation cannot hide a failure in another branch.

Operation and optional retry-attempt spans use the same classification for their own result. Ordinary cache outcomes are OK, caller cancellation/deadline leaves span status unset, and failures set Error and record a type-only exception event. Neither span status nor exception events include the error message, even if it wraps peer text. `WithKeyAttribute` is a separate, explicit opt-in for span keys; keys are never metric labels.

Install:

```bash
go get github.com/EyJunge1/go-memcached/memcachedotel@v0.3.0
```

## Compat-Set

These core surfaces are the instrumentation contract; change them only lockstep with `memcachedotel`:

| Surface | Role |
| --- | --- |
| `Observer` / `OpEvent` | Per-op timing callback payload |
| `Op*` constants | Stable `OpEvent.Op` vocabulary (`OpMetaGet` = `"meta_get"`, `OpMetaBatch` = `"meta_batch"`, …) |
| `Pool.OnAcquire` / `OnCreate` | Pool hooks wired by `Apply` |
| `PoolStats` / `RegisterPoolStats` | Occupancy gauges |

**`OpEvent` fields read by memcachedotel:** `Op`, `Server`, `Duration`, `Err`, `Keys`, `Hits`, `Misses`, `RequestBytes`, `ResponseBytes`, `Key` (only with `WithKeyAttribute`), `Attempts` / `Retries()` (retry count; optional child spans with `WithRetrySpans`). **Not** wired: `ConfigID` (still set on `OpDiscovery` for custom observers).

**`PoolStat` fields used by `RegisterPoolStats`:** `Server`, `Total`, `Idle` only. Other exported fields (`MaxOpen`, `MaxIdle`, `IdleHits`, `IdleMisses`, `Evicted`) are public but not OTel gauges.

**Custom attribute keys (SemVer-sensitive):**

| Key | Where |
| --- | --- |
| `memcached.retry_count` | op spans/metrics |
| `memcached.hits` / `memcached.misses` | op spans/metrics when non-zero |
| `memcached.request.size` / `memcached.response.size` | op spans/metrics when non-zero |
| `memcached.key` | only with `WithKeyAttribute` |
| `memcached.attempt` | retry child spans (`WithRetrySpans`) |
| `memcached.outcome` | operation and attempt spans, `operation.calls` |
| `error.type` | failed operation and attempt spans, `operation.errors` |
| `pool.state` | pool connections gauge (`total` / `idle`) |
| `db.system.name` / `db.operation.name` / `db.operation.batch.size` | semconv on ops |
| `server.address` / `server.port` | server attributes |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
