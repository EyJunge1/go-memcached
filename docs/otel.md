# OpenTelemetry

← [Docs](./README.md)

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

For the development API in this guide, install both modules from `main` in one command.
For production, pin both modules to the same released version.

```bash
go get github.com/EyJunge1/go-memcached/memcached@main \
  github.com/EyJunge1/go-memcached/memcachedotel@main
```

In an error-returning function, after configuring your application's SDK providers and exporters (`otel` is `go.opentelemetry.io/otel`):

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

if err := obs.RegisterPoolStats(client); err != nil {
	return err
}
// Use client here.
```

You can pass the configured providers directly instead of using the globals. Supply either provider or both.

Call `Apply` **once per config** before `memcached.New`. It replaces the observer and, with metrics enabled, chains the existing pool hooks. A copy of an instrumented config already contains those hooks. Applying the same instrumentation again to either config records each pool wait and dial twice.

`RegisterPoolStats` is optional and requires metrics to collect anything. Calling it again replaces the registration. Without metrics, even `RegisterPoolStats(nil)` is a no-op. `obs.Close()` unregisters only the pool callback, not the SDK providers. If unregistering fails, the registration is retained; retry `Close()`.

## What you get

- Per-op timing via `Config.Observer` (text / meta / pipeline / admin / stats / watch / dumps)
- Pool hooks from `Apply`
- Optional pool occupancy gauges from `RegisterPoolStats`

Observer callbacks must stay non-blocking — same rule as custom `Pool.OnAcquireWait` / `OnDial`.

Operation spans are named `memcached.` + `OpEvent.Op` (for example, `memcached.get`, `memcached.meta_get`, and `memcached.meta_batch`). With tracing and `WithRetrySpans()` enabled, a retried operation emits a child span for every recorded transport attempt, including the first. Each child is named `memcached.<op>.attempt` (for example, `memcached.get.attempt`) and has a zero-based `memcached.attempt` index. Retry counts are recorded even when retry spans are disabled.

Spans are emitted after the operation completes. With nonzero `StartedAt()` timestamps, the operation and attempt spans use their recorded starts and durations, preserving gaps such as retry backoff. Without an operation start, OTel estimates it from observation time minus duration; the parent interval is extended if needed to contain recorded attempts. Untimed attempts are placed in order, starting at the parent start or the previous attempt's end, and capped at the parent's end. The fallback handles duration-only events (as in core `v0.3.0`) or missing timestamps; it does not reconstruct backoff. OTel `v0.4.1` requires core `v0.4.1`.

Instrument names and attribute keys below are SemVer-sensitive.

### Metric instruments

| Name | Type | Unit |
| --- | --- | --- |
| `memcached.client.operation.duration` | histogram | `s` |
| `memcached.client.operation.calls` | counter | `{call}` |
| `memcached.client.operation.errors` | counter | `{error}` |
| `memcached.client.operation.hits` | counter | `{hit}` |
| `memcached.client.operation.misses` | counter | `{miss}` |
| `memcached.client.operation.batch.size` | histogram | `{key}` |
| `memcached.client.operation.request.size` | histogram | `By` |
| `memcached.client.operation.response.size` | histogram | `By` |
| `memcached.client.operation.retries` | counter | `{retry}` |
| `memcached.client.pool.acquire.duration` | histogram | `s` |
| `memcached.client.pool.create.duration` | histogram | `s` |
| `memcached.client.pool.acquire.calls` | counter | `{call}` |
| `memcached.client.pool.create.calls` | counter | `{call}` |
| `memcached.client.pool.connections` | observable gauge | `{connection}` |

`pool.acquire.calls` counts individual waits for a `MaxOpen` slot, and `pool.acquire.duration` measures each wait, including waits that time out or otherwise fail. A checkout can wait more than once. Idle hits and immediate dials produce no wait measurement.

`pool.connections` reports pool occupancy by `pool.state`. `total` includes idle and in-use connections **and slots reserved for pending dials**. `idle` counts only idle connections. Subtracting `idle` from `total` therefore does not isolate established connections in use.

Operation metric labels are `db.system.name`, `db.operation.name`, and, when available, `server.address` and `server.port`, plus the instrument-specific labels below. Batch size, request/response sizes, hits, misses, and retries are **measurements**, not labels. Each is recorded only when its value is positive. `operation.batch.size` records the key or logical operation count (`OpEvent.Keys`), including single-key operations that report one. Duration histograms use second-scale buckets.

`operation.calls` is split by `memcached.outcome`: `success`, `not_found`, `not_stored`, `exists`, `canceled`, `deadline_exceeded`, or `error`. This classifies the operation's returned error; a retrieval miss reported through a result rather than an error still uses the existing hit/miss measurements when available.

`operation.errors` counts only failed logical operations, not ordinary cache outcomes, caller cancellations or caller deadlines. It is split by `error.type`: `transport`, `client_error`, `server_error`, `malformed_response`, or `other`. A dial or socket timeout classified by core as `ErrTransport` is still `transport`. Sum across `memcached.outcome` or `error.type` when dashboards need totals; error rates may be lower than when every non-nil error was counted.

Joined errors (including wrapped joins) produce one classification regardless of branch order. The first matching category wins in this order: `transport`, `client_error`, `server_error`, `malformed_response`, any other failure (`other`), `canceled`, `deadline_exceeded`, `not_found`, `not_stored`, `exists`. A miss or cancellation cannot hide a failure in another branch.

Operation and optional retry-attempt spans use the same classification for their own result. Ordinary cache outcomes are OK, caller cancellation/deadline leaves span status unset, and failures set Error and record a type-only exception event. Neither span status nor exception events include the error message, even if it wraps peer text. `WithKeyAttribute` is a separate, explicit opt-in for span keys; keys are never metric labels.

## Compat-Set

These core surfaces are the instrumentation contract; change them only lockstep with `memcachedotel`:

| Surface | Role |
| --- | --- |
| `Observer` / `OpEvent` | Per-op timing callback payload |
| `Op*` constants | Stable `OpEvent.Op` vocabulary (`OpMetaGet` = `"meta_get"`, `OpMetaBatch` = `"meta_batch"`, …) |
| `Pool.OnAcquireWait` / `OnDial` | Pool hooks wired by `Apply` |
| `PoolStats` / `RegisterPoolStats` | Occupancy gauges |

**`OpEvent` fields read by memcachedotel:** `Op`, `Server`, `Duration`, `Err`, `Keys`, `Hits`, `Misses`, `RequestBytes`, `ResponseBytes`, `Key` (only with `WithKeyAttribute`), and `Attempts` / `Retries()`. For span timing it also checks for `StartedAt() time.Time` on `OpEvent` and `Attempt`; attempt spans use `Attempt.Server`, `Duration`, and `Err`. **Not wired:** `ConfigID` (still set on `OpDiscovery` for custom observers).

**`PoolStat` fields used by `RegisterPoolStats`:** `Server`, `Total`, `Idle` only. Other exported fields (`MaxOpen`, `MaxIdle`, `IdleHits`, `IdleMisses`, `Evicted`) are public but not OTel gauges.

**Span attributes and metric labels (SemVer-sensitive):**

| Key | Spans | Metric labels |
| --- | --- | --- |
| `db.system.name` / `db.operation.name` | Operation and attempt | Operation metrics |
| `server.address` / `server.port` | Operation and attempt, when available | Operation and pool metrics, when available |
| `network.transport` | Operation and attempt, when set to a non-`tcp` network and the address splits into host and port | Pool metrics only, under the same conditions |
| `db.operation.batch.size` / `memcached.retry_count` | Operation, including zero | — |
| `memcached.hits` / `memcached.misses` | Operation, both included if either is positive | — |
| `memcached.request.size` / `memcached.response.size` | Operation, each included when positive | — |
| `memcached.key` | Operation, when nonempty and `WithKeyAttribute` is enabled | — |
| `memcached.attempt` | Attempt, zero-based | — |
| `memcached.outcome` | Operation and attempt | `operation.calls` |
| `error.type` | Failed operation and attempt | `operation.errors` |
| `pool.state` | — | Pool connections gauge (`total` / `idle`) |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
