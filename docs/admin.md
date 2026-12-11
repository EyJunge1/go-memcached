# Admin

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/admin.md)

Ops-plane commands are **opt-in**. Keep them off in application hot paths.

> [!CAUTION]
> `AllowAdmin` / `AllowFlushAll` unlock destructive ops (`flush_all`, `shutdown`, crawlers). Leave them off unless you intentionally build an ops tool. Membership changes need `AllowSetServers` separately — see [Cluster](./cluster.md) (ring remap does not migrate data).

- [Gates](#gates)
- [On vs All](#on-vs-all)
- [FlushAll](#flushall)
- [Stats and Version](#stats-and-version)
- [Watch](#watch)

## Gates

```mermaid
flowchart TB
  Want[Need admin op] --> AllowAdmin{AllowAdmin?}
  AllowAdmin -->|no| Refuse[Admin refused]
  AllowAdmin -->|yes| Admin[Client Admin]
  Admin --> FlushGate{FlushAll?}
  FlushGate -->|yes| AllowFlush{AllowFlushAll?}
  AllowFlush -->|no| RefuseFlush[FlushAll refused]
  AllowFlush -->|yes| DoFlush[On or All FlushAll]
  FlushGate -->|no| Other[Stats slabs lru watch shutdown]
```

```go
client, err := memcached.New(memcached.Config{
	Servers:       []memcached.Server{{Address: "localhost:11211"}},
	AllowAdmin:    true,
	AllowFlushAll: true, // only if you need flush_all
})
admin, err := client.Admin()
```

## On vs All

| Target | Use for |
| --- | --- |
| `Admin().On(server)` | Node-local ops, `Shutdown`, `RefreshCerts`, watch, crawlers, dumps |
| `Admin().All()` | Broadcast `FlushAll`, `Verbosity`, `CacheMemLimit` |

`Shutdown` and `RefreshCerts` are `On` only.

### Mode zero values

| Mode | Zero |
| --- | --- |
| `ShutdownMode`, `LRUCrawlerMode`, `SlabsAutomoveMode`, `StatsDetailMode` | **invalid** — pass an explicit constant |
| `StoreMode` / `MetaSetMode` / `MetaArithmeticMode` | intentional default (`set` / `set` / `incr`) — see [Operations](./operations.md) |

`FlushAllOpts{}` means flush **now** (only behind `AllowFlushAll`). `CacheMemLimit(…, 0)` is accepted as a wire value (server-defined). Admin `NoReply` discards the connection **without** a fault probe (unlike text NoReply).

## FlushAll

```go
_ = admin.On(client.Servers()[0]).FlushAll(ctx, memcached.FlushAllOpts{})
_ = admin.All().FlushAll(ctx, memcached.FlushAllOpts{After: 10 * time.Second})
```

FlushAll invalidates the entire node, including keys outside `Cluster.Namespace`.
Use `After` for a uniform delay, `Stagger` to offset cluster nodes, or zero options
for immediate invalidation. An explicit legacy `Delay` of `ExptimeNever` is rejected.
`FlushAllOpts.NoReply` sends `noreply` and discards the connection after a fault probe.

## Stats and Version

These do **not** require `AllowAdmin`:

```go
var stats []memcached.Stat
_ = client.Stats(ctx, &stats, "items")

var all []memcached.NodeStats
_ = client.StatsAll(ctx, &all)

var ver []byte
_ = client.Version(ctx, &ver)
```

Detail toggles, sizes, reset, slabs/LRU/crawler helpers live under `Admin().On(…)`.

Typed `ParseStats*` helpers (`ParseStatsSettings`, `ParseStatsItemsClasses`, …) are **advanced-stable** best-effort views over `[]Stat`. Fields may grow; use `Raw` / raw `Stats` when a key is missing from the struct.

`LRUCrawlerMetaDump` / `LRUCrawlerMgDump` stream keyspace metadata (wire `lru_crawler metadump` / `mgdump`; method names expand Meta, keep Mg as the wire token) on a dedicated connection via `DumpStream` — ops/inventory only, not app hot path. Always `Close` the stream. `Client.Close` also aborts Watch/Dump streams. After draining `Entries`, check `DumpStream.Err()` to distinguish a complete dump from an interrupted one.

## Watch

`Admin().On(server).Watch` streams events (`fetchers`, `mutations`, `evictions`, …). Watch, dumps, and LRU/Slabs are **advanced-stable** behind `AllowAdmin`. One consumer should read `Events`; `Close` is safe from another goroutine.

> [!IMPORTANT]
> `Watch`, `LRUCrawlerMetaDump`, and `LRUCrawlerMgDump` all require a context **deadline** (`ErrDeadlineRequired` otherwise). This applies even when a read timeout is configured.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
