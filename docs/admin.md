# Admin

← [Docs](./README.md)

Ops-plane commands are **opt-in**. Keep them off in application hot paths.

> [!CAUTION]
> `AllowAdmin` / `AllowFlushAll` unlock destructive ops (`flush_all`, `shutdown`, crawlers). Leave them off unless you intentionally build an ops tool. Membership changes need `AllowSetServers` separately — see [Cluster](./cluster.md) (ring remap does not migrate data).

- [Gates](#gates)
- [On vs All](#on-vs-all)
  - [Mode zero values](#mode-zero-values)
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
  FlushGate -->|no| Other[Stats detail, slabs, LRU, watch, shutdown]
```

```go
client, err := memcached.New(memcached.Config{
	Servers:       []memcached.Server{{Address: "localhost:11211"}},
	AllowAdmin:    true,
	AllowFlushAll: true, // only if you need flush_all
})
if err != nil {
	return err
}
defer client.Close()

admin, err := client.Admin()
if err != nil {
	return err
}
```

`Client.Admin()` returns `ErrClosed` for a nil, uninitialized, or closed client, before checking `AllowAdmin` (`ErrAdminNotEnabled`).

## On vs All

| Target | Use for |
| --- | --- |
| `Admin().On(server)` | Node-local ops, `Shutdown`, `RefreshCerts`, watch, crawlers, dumps |
| `Admin().All()` | Broadcast `FlushAll`, `SetVerbosity`, `SetCacheMemLimit` |

`Shutdown` and `RefreshCerts` are `On` only. For these commands and for `FlushAll`, `SetVerbosity`, and `SetCacheMemLimit`, an unbound or closed client is rejected first, then an already-canceled or expired context, then command arguments. This also applies to the no-reply variants. `On` requires a configured target; `All` uses one membership snapshot and rejects empty membership.

These admin commands are not supported over UDP. Once a broadcast starts, some members may apply the command even if others fail. Errors are joined; there is no rollback.

### Mode zero values

| Mode | Zero |
| --- | --- |
| `ShutdownMode`, `LRUCrawlerMode`, `SlabsAutomoveMode`, `StatsDetailMode` | **invalid** — pass an explicit constant |
| `StoreMode` / `MetaSetMode` / `MetaArithmeticMode` | intentional default (`set` / `set` / `incr`) — see [Operations](./operations.md) |

`FlushAllOpts{}` means flush **now** (only behind `AllowFlushAll`). `SetCacheMemLimit(…, 0)` is accepted as a wire value (server-defined). `AdminOpts.NoReply` for `SetVerbosity` and `SetCacheMemLimit` discards the connection **without** a fault probe. A nil error reports a successful write, not server acknowledgement.

## FlushAll

Choose exactly one operation. For an immediate flush on one node, verify the intended endpoint before running the command. Use an explicit configured target, not a position in `client.Servers()`. `On` binds the target; `FlushAll` checks it against current membership before sending.

```go
// Explicit target for the client configured above.
target := memcached.Server{Address: "localhost:11211"}
if err := admin.On(target).FlushAll(ctx, memcached.FlushAllOpts{}); err != nil {
	return err
}
```

Alternatively, to flush **every configured node** after the same delay:

```go
if err := admin.All().FlushAll(ctx, memcached.FlushAllOpts{After: 10 * time.Second}); err != nil {
	return err
}
```

A broadcast error can mean partial success; do not assume no node was flushed.

FlushAll invalidates the entire node, including keys outside `Cluster.Namespace`.
Use `After` for a uniform delay, `Stagger` to offset cluster nodes, or zero options
for immediate invalidation.
`Stagger` is `All` only; the full delay schedule is validated before any send.
`FlushAllOpts.NoReply` sends `noreply`, probes for faults for at most 25 ms (subject to context cancellation), and discards the connection. A nil error still does not acknowledge the flush.

## Stats and Version

`client.On(server).Stats` and `client.On(server).Version` target a specific configured server. Like their routed counterparts, neither requires `AllowAdmin`. Only `Version` supports UDP:

```go
var stats []memcached.Stat
_ = client.Stats(ctx, &stats, "items")

var all []memcached.NodeStats
_ = client.StatsAll(ctx, &all)

var ver []byte
_ = client.Version(ctx, &ver)
```

Detail toggles, sizes, reset, and slabs/LRU/crawler helpers live under `Admin().On(…)`. Stats is not supported over UDP; Version is.

`StatsAll` and `VersionAll` check client state, then context, then arguments. These preflight rejections leave `dst` unchanged. The calls replace `dst` with successful replies in the order of the queried membership snapshot and join node errors. Empty membership returns `ErrInvalidAddress` with an empty result.

Typed `ParseStats*` helpers (`ParseStatsSettings`, `ParseStatsItemsClasses`, …) are **advanced-stable** best-effort views over `[]Stat`. Fields may grow; use `Raw` / raw `Stats` when a key is missing from the struct.

`LRUCrawlerMetaDump` / `LRUCrawlerMgDump` stream keyspace metadata (wire `lru_crawler metadump` / `mgdump`; method names expand Meta, keep Mg as the wire token) on a dedicated connection via `DumpStream` — ops/inventory only, not app hot path. Both dump and watch streams implement `io.Closer`. `Close()` waits and returns the same terminal error as `Err()`. Stopping a dump early can return `context.Canceled`; stopping a watch normally returns nil. `Client.Close` also aborts Watch/Dump streams. After draining `Entries`, check `DumpStream.Err()` to distinguish a complete dump from an interrupted one.

## Watch

`Admin().On(server).Watch` streams events (`fetchers`, `mutations`, `evictions`, …). Watch, dumps, and LRU/Slabs are **advanced-stable** behind `AllowAdmin`. One consumer should read `Events`; `Close` is safe from another goroutine.

> [!IMPORTANT]
> `Watch`, `LRUCrawlerMetaDump`, and `LRUCrawlerMgDump` all require a context **deadline** (`ErrDeadlineRequired` otherwise). This applies even when a read timeout is configured.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
