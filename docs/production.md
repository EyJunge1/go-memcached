# Production

← [Docs](./README.md)

Defaults and health checks for multi-node deployments.

- [Production defaults](#production-defaults)
- [Request path](#request-path)
- [Pool sizing](#pool-sizing)
- [Readyz](#readyz)
- [Contexts](#contexts)
- [Retry and replay](#retry-and-replay)
- [Observer](#observer)

## Production defaults

Choose one setup. To use the convenience constructor:

```go
client, err := memcached.NewProductionFromAddrs("mc1:11211", "mc2:11211")
```

To customize a `Config` before constructing the client:

```go
cfg := memcached.Config{Servers: []memcached.Server{
	{Address: "mc1:11211"},
	{Address: "mc2:11211"},
}}
cfg.ApplyProductionDefaults()
// cfg.ApplyCacheLatencyTimeouts() // Optional: 100ms dial/read/write.
client, err := memcached.New(cfg)
```

Check `err` before using the client, then `defer client.Close()` on success. Both production helpers leave failover off for exactly one configured server. `DefaultProduction()` is a serverless template with failover enabled. Apply defaults after setting servers and before any custom overrides.

`ApplyProductionDefaults` sets:

| Field | Value |
| --- | --- |
| `Failover` | Off for one server; otherwise `DefaultFailover()` (2 failures, 31s quarantine, eject on) |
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

`MaxOpen` (100) and `MaxIdle` (10) are defaults **per node, per client**. Idle reuse is LIFO. Size `MaxOpen` for concurrent connection demand at each node; use `MinIdle` to warm idle connections per node.

`Pool.SharedStreams` sets the maximum number of shared streams per node, capped at the effective `MaxOpen - 1`. With `MaxOpen: 1`, shared streams are disabled. `Pool.MaxInFlightWrites` sets the write credit for concurrent Meta commands on each shared stream (256 when zero); it does not apply to ordinary pool checkouts or held sessions. An oversized wave can run alone. Use `Cluster.MaxWaveOps` to limit batch wave size separately.

`Pool.OnAcquireWait` reports waits for a `MaxOpen` slot, not idle hits or routine dials. `Pool.OnDial` reports pool dial attempts, including warmup. Both run asynchronously through a bounded, best-effort queue. Slow hooks do not stall checkouts or `Client.Close()`, but events are dropped when the queue fills, so keep hooks non-blocking.

## Readyz

`LiveServers()` reports configured members that are not quarantined, not members that have passed a reachability check. With failover off it reports membership only. Use it with `DeadServers()`, `PoolStats()`, and, when discovery is enabled, `ResolverErr()` to diagnose state; see [Cluster failover](./cluster.md#failover).

To check the node selected by `Version`, use a short deadline (100ms is an example; tune it to your deployment):

```go
func cacheReady(ctx context.Context, client *memcached.Client) bool {
	probeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	var version []byte
	return client.Version(probeCtx, &version) == nil
}
```

A successful `Version` verifies one responding node; a failure does not prove that every node is unreachable. For an any-node policy, use `VersionAll` with a short deadline and require at least one successful result, even if the call returns a partial error. For quorum or all-node readiness, evaluate the results and error against that policy.

## Contexts

Prefer short context deadlines for cache calls. Streaming admin calls (`Watch`, `LRUCrawlerMetaDump`, and `LRUCrawlerMgDump`) require a context deadline and return `ErrDeadlineRequired` if it is missing.

## Retry and replay

`Transport.MaxAttempts` includes the first attempt; 0 and 1 disable retries. Negative values for `MaxAttempts`, `RetryBackoff`, `Pool.MaxLifetime`, `Pool.MaxIdleTime`, `Failover.FailureLimit` or `Failover.QuarantineDuration` return `ErrInvalidArgument`.

After a request may have been sent, retryable failures are retried only for replay-safe requests. An `mg` with any of `N` (vivify), `R` (recache), `T` (touch), or `E` (new CAS) is not replay-safe. A Meta batch wave is replay-safe only if every operation in it is a replay-safe `mg` or an `mn`. Failures before send can still be retried under the configured retry policy.

## Observer

`Config.Observer` receives per-operation timing. Request observations run synchronously, so keep the observer non-blocking to avoid adding request latency. Prefer the separate [OpenTelemetry](./otel.md) module over embedding OTel in app code by hand.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

