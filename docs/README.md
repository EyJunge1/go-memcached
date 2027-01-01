# Docs

← [Project README](../README.md)

[![pkg.go.dev](https://pkg.go.dev/badge/github.com/EyJunge1/go-memcached/memcached.svg)](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)
[![Go](https://img.shields.io/badge/Go-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![memcached](https://img.shields.io/badge/memcached-text%20%2B%20meta-blueviolet?style=flat-square)](./commands.md)

How-to guides for **go-memcached**. For API signatures, see [pkg.go.dev](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached).

## Pre-v1 migration: struct field order

Public structs in both modules, including `Item`, `GetResult` and `Config`, have reordered fields to reduce padding or GC scanning. Use named fields (for example, `memcached.Item{Key: key, Value: value}`) instead of positional literals. Review code that depends on field indexes or offsets.

## Development checks

Run `make check` from the repository root with Go 1.27.5 and a C compiler for race tests. Both modules are checked, including an 85% statement coverage floor for each library package. The Makefile resolves pinned tools from [`tools/go.mod`](../tools/go.mod) with `go tool -n`. `make tools` (alias `make tools-install`) prebuilds them in the Go cache without replacing binaries on `PATH`. Downloads, vulnerability lookups and release comparisons may require network access. Both test suites use `goleak` to detect leftover goroutines.

- `make check` (alias `make check-strict`) and CI require `go mod tidy -diff`, module verification, `go fix -diff`, NilAway, cognitive complexity (limit 30), cyclomatic complexity (limit 28), `golines` (99 columns) and `gofumpt -extra`. `make fmt` rewrites formatting; `make fix` applies Go fixes and formats.
- `make betteralign` checks struct layouts in both modules without rewriting files. Findings fail `make check` and CI.
- `make check-pointer` runs both test suites with `checkptr=1` locally and in CI. Lint includes `nilerr`, `unparam`, `exhaustive`, `contextcheck` and `thelper`.
- `go vet` runs with and without `-race`. Staticcheck runs all checks. `gosec` and `govulncheck` include tests; each `#nosec` needs rule IDs and a justification.
- `make uberlint` runs every [uberlint](https://github.com/aagumin/uberlint) rule on both modules, including tests. It is required by `make check` and CI. The analyzer uses the tools module’s `x/tools` version and runs via `go vet` with and without `-race`.
- `make uber-guide` separately runs the external [Uber Guide analyzer](https://github.com/EyJunge1/uber-go-guide-linter) in standard and review modes. Install it separately with `go install ./cmd/uber-go-guide` from its checkout, or pass `UBER_GUIDE=/absolute/path/to/uber-go-guide`.

### Extended checks

`make check` shuffles both race suites. To reproduce a failure, run `go test -race -count=1 -shuffle=SEED ./...` in the affected module with the printed seed.

| Target | What runs |
| --- | --- |
| `make check-stress` | Two shuffled race passes at each of 1, 2, 4 and 8 CPUs in both modules, then `stress` runs core tests matching `Concurrent` in two processes (`STRESS_COUNT=10` runs total). |
| `make check-fuzz` | Every core fuzz target, one at a time (`FUZZ_TIME=15s` per target). Retain failing inputs under `memcached/testdata/fuzz/` for regression tests. |
| `make check-perf` | Allocation tests and a `benchstat` comparison of offline ProtocolBuilder benchmarks against `HEAD` (`BENCH_COUNT=10`, `BENCH_TIME=200ms`). Use `BENCH_BASE=memcached/v0.4.1` for a locally available trusted tag, or `BENCH_PATTERN=.` for all core benchmarks. This executes test code from the reference. Timing changes are reported, not gated. |
| `make check-pointer-strict` | Run core alias, overlap and destination tests with `checkptr=2`. This instrumentation changes escape analysis and can invalidate allocation budgets. |
| `make check-all` | `check`, then strict pointer, stress, fuzz and performance checks in sequence. |

### Optional Go diagnostics


- `make check-asan` and `CC=clang make check-msan` run the two suites separately with native sanitizers. They require cgo, a compatible C toolchain and a supported platform (see `go help build`); neither runs on macOS. They are not part of `check-all`.
- `make escape` prints compiler escape and inlining diagnostics for both modules.
- `make profile-cpu`, `make profile-memory`, `make profile-block`, `make profile-mutex` and `make trace` run `BenchmarkSharedStreamMetaParallelGet` in the core for `PROFILE_TIME=2s`. Select another benchmark with `PROFILE_BENCH`. Inspect output with e.g. `go tool pprof profiles/profile-cpu.test profiles/profile-cpu.out` or `go tool trace profiles/trace.out`. `make clean` removes these generated files.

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
