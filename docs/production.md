# Production

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/production.md)

Defaults and health checks for multi-node deployments.

- [Production defaults](#production-defaults)
- [Request path](#request-path)
- [Pool sizing](#pool-sizing)
- [Readyz](#readyz)
- [Contexts](#contexts)
- [Observer](#observer)

## Production defaults

```go
client, err := memcached.NewProductionFromAddrs("mc1:11211", "mc2:11211")

// Or mutate an existing Config:
cfg := memcached.Config{Servers: []memcached.Server{{Address: "mc1:11211"}}}
cfg.ApplyProductionDefaults()
// optional: cfg.ApplyCacheLatencyTimeouts() // 100ms dial/read/write
client, err = memcached.New(cfg)
```

`ApplyProductionDefaults` sets:

| Field | Value |
| --- | --- |
| `Failover` | `DefaultFailover()` (2 failures, 1s retry, 30s dead, eject on) |
| `Pool.MaxLifetime` | 30m |
| `Pool.MaxIdleTime` | 5m |
| `Pool.IdleHealthPing` | 30s |

> [!TIP]
> `NewFromAddrs` stays bare on purpose — call `NewProductionFromAddrs` or `ApplyProductionDefaults` explicitly for multi-node production. These helpers set pool/failover/health defaults only; they do **not** enable `RequireTLS` or attach a TLS config.

> [!NOTE]
> Enum zero policy: `StoreMode` / `MetaSetMode` / `MetaArithmeticMode` treat `0` as the named default; admin/miss/pipeline enums reject zero as invalid.

## Request path

```mermaid
flowchart LR
  App[App call plus context] --> Pick[Route key to node]
  Pick --> Pool[Pool checkout or SharedStream]
  Pool --> Op[Wire op]
  Op --> Release[Release to pool]
  Idle[IdleHealthPing version] -.-> Pool
```

## Pool sizing

Defaults: `MaxOpen` 100, `MaxIdle` 10. Idle reuse is LIFO. Tune `MaxOpen` to concurrent in-flight ops per process; raise `MinIdle` for warmup. `MaxInFlightWrites` caps unacknowledged commands per connection (especially with SharedStreams).

> [!WARNING]
> Pool hooks `OnAcquire` / `OnCreate` and `Config.Observer` must be **non-blocking** — slow hooks stall checkouts.

## Readyz

```go
live := client.LiveServers()
if len(live) == 0 {
	// not ready
}
```

Combine with `DeadServers()`, `PoolStats()`, and `ResolverErr()` when discovery is enabled. Remember `LiveServers` vs `Eject` (see [Cluster failover](./cluster.md#failover)).

## Contexts

Prefer short context deadlines for cache calls. Streaming admin calls (`Watch`, `LRUCrawlerMetaDump`, and `LRUCrawlerMgDump`) require a context deadline and return `ErrDeadlineRequired` if it is missing.

## Retry and replay

After a request may have been sent, retryable failures are retried only for replay-safe requests. An `mg` with any of `N` (vivify), `R` (recache), `T` (touch), or `E` (new CAS) is not replay-safe. A Meta batch wave is replay-safe only if every operation in it is a replay-safe `mg` or an `mn`. Failures before send can still be retried under the configured retry policy.

## Observer

`Config.Observer` receives per-op timing. Must be non-blocking. Prefer the separate [OpenTelemetry](./otel.md) module over embedding OTel in app code by hand.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

