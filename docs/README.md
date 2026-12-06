# Docs

← [go-memcached](../README.md)

Languages: **🇬🇧** | [🇨🇳](./zh/README.md)

[![pkg.go.dev](https://pkg.go.dev/badge/github.com/EyJunge1/go-memcached/memcached.svg)](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)
[![Go](https://img.shields.io/badge/Go-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![memcached](https://img.shields.io/badge/memcached-text%20%2B%20meta-blueviolet?style=flat-square)](./commands.md)

Guides for **go-memcached** — click a card below or follow the path.

> [!TIP]
> **New?** Open [Getting started](./getting-started.md) first (install + working Store/Get in one page).

> [!NOTE]
> **API signatures** live on [pkg.go.dev](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached). These pages are how-to guides with copy-paste Go and diagrams. Naming: text/Meta `Get` is single-key, `GetMulti` is multi-key. Before tagging v1, run `make gorelease` and keep an apidiff baseline.

> [!WARNING]
> **Pre-v1 breaking (since v0.3.0):** `GetOrFillOpts.Touch` → `TTL`; `AdminNode.LRUCrawlerEnable` → `LRUCrawlerMode`; `OpMetaDump` → `OpMetadump` (value still `"metadump"`); Pipeline outcome args are `result *PipelineResult` / `results []PipelineResult` (pass `nil` when unused, no longer variadic); `(*Client)(nil).Close()` is a no-op; nil/closed `PreparedBatch` on `Session.RunPrepared*` returns `ErrClosed`; new `On(server).Session` / `SessionPool`.

## Learning path

```mermaid
flowchart LR
  Start[GettingStarted] --> Connect[Connecting]
  Connect --> Ops[Operations]
  Ops --> Meta[Meta]
  Meta --> Batch[Batching]
  Connect --> Cluster[Cluster]
  Cluster --> Prod[Production]
  Ops --> Errors[Errors]
  Prod --> Admin[Admin]
  Prod --> Otel[OpenTelemetry]
  Ops --> Commands[Commands]
```

## Contents

| # | Guide | Topic |
| --- | --- | --- |
| 1 | [Getting started](./getting-started.md) | Install + minimal Store/Get |
| 2 | [Connecting](./connecting.md) | Dial, TLS, auth, transports |
| 3 | [Cluster](./cluster.md) | Routing, failover, AutoDiscovery |
| 4 | [Operations](./operations.md) | Store, Get, GetMulti, CAS, expiry, Incr/Decr |
| 5 | [Meta](./meta.md) | Recache, vivify, Deferred, quiet multi |
| 6 | [Batching](./batching.md) | Pipeline, session, SharedStreams |
| 7 | [Production](./production.md) | Pool, health, Readyz |
| 8 | [Errors](./errors.md) | Miss vs error, Close |
| 9 | [Admin](./admin.md) | Opt-in ops plane |
| 10 | [OpenTelemetry](./otel.md) | Traces and metrics |
| 11 | [Commands](./commands.md) | Full text + meta coverage |

## Quick picks

> [!IMPORTANT]
> **Multi-node production:** [Cluster](./cluster.md) → [Production](./production.md) → check [Errors](./errors.md) for miss vs failure.

> [!WARNING]
> **Before Admin/FlushAll/SetServers:** read [Admin](./admin.md) gates (`AllowAdmin` / `AllowFlushAll`) and [Cluster](./cluster.md) for `AllowSetServers` (ring remap without data migration).

> [!CAUTION]
> **UDP / Auth / Ownership:** easy to get wrong — see [Connecting](./connecting.md) and [Operations](./operations.md#value-ownership).
