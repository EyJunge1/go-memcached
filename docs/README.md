# Docs

← [Project README](../README.md) · **English** · [简体中文](./zh/README.md)

[![pkg.go.dev](https://pkg.go.dev/badge/github.com/EyJunge1/go-memcached/memcached.svg)](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)
[![Go](https://img.shields.io/badge/Go-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![memcached](https://img.shields.io/badge/memcached-text%20%2B%20meta-blueviolet?style=flat-square)](./commands.md)

How-to guides for **go-memcached**. For API signatures, see [pkg.go.dev](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached).

## Development checks

Run `make check` from the repository root with Go 1.27.5 and a C compiler for race tests. Both modules are checked, including an 80% statement coverage floor per module. The Makefile runs pinned tools via `go run`; downloads, vulnerability lookups and release comparisons may require network access. `make tools-install` optionally installs those binaries (replacing existing versions); `make tools` checks their availability on `PATH`.

- `make -k check-strict` runs additional advisory checks: NilAway, cognitive complexity (limit 30), `golines` (99 columns) and `gofumpt -extra`. Findings fail the local command but do not block CI. `make fmt-strict` rewrites files.
- `make uberlint` runs every [uberlint](https://github.com/aagumin/uberlint) rule on both modules, including tests. It is required by `make check` and CI. The analyzer and vet driver use Go 1.26.12 for export-data compatibility; Go may download this toolchain on first use.
- `make uber-guide` separately runs the external [Uber Guide analyzer](https://github.com/EyJunge1/uber-go-guide-linter) in standard and review modes. Install it separately with `go install ./cmd/uber-go-guide` from its checkout, or pass `UBER_GUIDE=/absolute/path/to/uber-go-guide`.

## Learning path

- **First cache call:** [Getting started](./getting-started.md) → [Connecting](./connecting.md) → [Operations](./operations.md)
- **Advanced commands:** [Meta](./meta.md) → [Batching](./batching.md)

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
