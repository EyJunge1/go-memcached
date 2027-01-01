# Supported commands

← [Docs](./README.md)

Full **text + meta** coverage (typed API, no raw command passthrough). Optional `Extra []string` on text/meta option structs appends raw wire tokens for forward-compatible server flags.

> [!NOTE]
> Binary / SASL / TAP are not implemented. Guides: [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Admin](./admin.md) · [Cluster](./cluster.md)


| Command | Status | API Usage | Description |
| --- | --- | --- | --- |
| `set` / `add` / `replace` / `cas` | ✅ | `Store` + `Item.Mode` | flags, `Exptime`, bytes; `noreply` via `Item.NoReply` |
| `append` / `prepend` | ✅ | `Store` + `StoreModeAppend` / `StoreModePrepend` | wire still has Storage-grammar `0 0` (server ignores them) |
| `get` / `gets` / `gat` / `gats` | ✅ | `Get` / `GetMulti` + dest + `GetOpts` | `Get` is single-key; `GetMulti` fills `dst` index-aligned; miss is `!Found`; `ReturnCAS` → `gets`/`gats`; `Touch` → `gat`/`gats` (TCP or Unix socket; not UDP) |
| `delete` / `incr` / `decr` / `touch` | ✅ | typed; `MutateOpts` / `ArithmeticOpts` | `Delete`/`Touch` support `NoReply` → `noreply` (`Extra` comes first); `Incr`/`Decr` take `dst *uint64` + `ArithmeticOpts` and have no `NoReply`; use `Meta().Arithmetic` + `q` for quiet arithmetic |
| `mg` / `ms` / `md` / `ma` / `me` / `mn` | ✅ | `Meta().Get` / `Set`/`Store` / `Delete` / `Arithmetic` / `Debug` / `Noop` + dest | documented flags + `Extra` escape hatch; response extras (`W X Z`); statuses HD/VA/EN/NF/NS/EX/MN/ME; `q` always pairs with `mn` |
| Recache | ✅ | `MetaGetOpts.Vivify` / `MetaGetOpts.Recache` / `MetaDeleteOpts.Invalidate` | `mg N` / `mg R` (Duration, no 30-day cap) / `md I T` |
| `Pipeline` / `Meta().Batch` | ✅ | `Pipeline().Store/Get/GetMulti/…Run` / `Meta().Batch` | text is write-then-read with optional per-op results (no `noreply`); `Delete`/`Touch` match Store/Get (`opts`, optional `result *PipelineResult`); Meta batch (`OpMetaBatch`) uses `q` only for eligible gets; mutations return replies |
| Prepared batch / session | ✅ | `Pipeline().…Prepare` / `Meta().Prepare` / `Client.Session` / `Client.SessionPool` | reusable owned text/meta plans, dynamic text values, and leased single-node connections; each plan/session is sequential, pools provide parallel leases |
| `stats` + subcommands | ✅ | `Stats` / `On(server).Stats` / `StatsAll` + dest; Admin `On().StatsSizes` / `ResetStats`; `detail` via `StatsDetail` | no args, `items`, `slabs`, `settings`, `conns`; TCP or Unix socket, not UDP |
| `version` | ✅ | `Version` / `On(server).Version` / `VersionAll` + dest | `Version` first live node; `VersionAll` every node |
| `flush_all` | ✅ | `Admin().On().FlushAll` / `All().FlushAll` | `AllowAdmin` + `AllowFlushAll`; `FlushAllOpts`: choose `After` (uniform delay) or `Stagger` (per-node step, `All` only); `NoReply` → `noreply` |
| `cache_memlimit` / `verbosity` | ✅ | `SetCacheMemLimit` / `SetVerbosity` on `Admin().On()` or `All()` | MB + `noreply`; level + `noreply` |
| `refresh_certs` | ✅ | `Admin().On().RefreshCerts` | TLS cert reload; `On` only |
| `shutdown` | ✅ | `Admin().On().Shutdown` | `ShutdownModeImmediate` / `ShutdownModeGraceful` (zero invalid); no retry; a peer close can acknowledge only after a complete send |
| `slabs` | ✅ | `ReassignSlabs` / `SetSlabsAutomove` | source `-1` supported; standby, normal or aggressive automove |
| `lru` | ✅ | `TuneLRU` / `SetLRUMode` / `SetLRUTempTTL` | tuning, mode and temporary-item TTL |
| `lru_crawler` | ✅ | `SetLRUCrawlerMode` / `SetLRUCrawlerSleep` / `SetLRUCrawlerToCrawl` / `CrawlLRU` | enable or disable, configure and start the crawler |
| `lru_crawler metadump` / `mgdump` | ✅ | `LRUCrawlerMetaDump` / `LRUCrawlerMgDump` | dump streams (`all`/`hash`) |
| `watch` | ✅ | `Admin().On().Watch` | `fetchers` `mutations` `evictions` `connevents` `proxyreqs` `proxyevents` `proxyuser` `deletions`; stackable |
| Token auth `-Y` | ✅ | `Config.Auth` | fake `set` on each new data connection, not on AutoDiscovery connections; leftover probe uses a random `__mc_auth_*` key |
| UDP framing | ✅ | `udp://` / `udp4` / `udp6` | 8-byte header, one request datagram, reserved=0; only `get`, `gets`, `version` (`Version`/`VersionAll`), `me`, `mn`, and `mg` without `N`, `R`, `T`, or `E` |
| `quit` | internal | — | Normal TCP connection close can send `quit` best-effort; `Client.Close` aborts sockets, so do not rely on it sending `quit` |
| `SetServers` | ✅ | requires `AllowSetServers` | replaces the node list |
| `config get cluster` | ✅ | `Cluster.AutoDiscovery` + `ResolverRefresh` / `GetConfig` / `ConfigID` | AutoDiscovery polls a trusted config endpoint (ElastiCache / Memorystore / compatible) with configured TLS but no `Config.Auth` credentials, even on reconnect. Manual `GetConfig` uses a TCP or Unix data connection and rejects UDP before dialing. |
| `Admin()` | opt-in | `On(server)` / `All()` | all admin/ops above; `Shutdown` and node-local ops need `On` |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

