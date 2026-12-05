# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
from **v1** onward (see [Stability classes](docs/limitations.md#supported-surface)).

## [Unreleased]

### Breaking

- Text API: `GetOne` → `Get` (single-key); multi-key `Get` → `GetMulti`. Meta `Get` / `GetMulti` unchanged — naming is now unified across text and Meta.
- Meta helpers: `MetaGet.WithTouch` / field `Touch` → `WithTTL` / `TTL`; `MetaGet.WithFlags` → `WithReturnFlags`; `MetaSet.WithClientFlags` → `WithFlags`.
- Observer: `OpMetaPipeline` → `OpMetaBatch` (string value `meta_batch`).
- Config: `Cluster.MaxPipelineOps` → `Cluster.MaxWaveOps`.
- Pipeline: `Delete(key, result *PipelineResult, opts)` and `Touch(key, expiry, result, opts)` — result before opts (`nil` result allowed).
- `validMetaExtras` rejects Extra tokens whose first letter is already owned by typed meta flags (including `P`/`L`/`T`/`t`/`v`/`F`/…).
- Cluster discovery: `MemorystoreDiscovery` → `AutoDiscovery` (earlier unreleased rename on main).

### Changed

- Docs: SemVer stability classes, EN/ZH contract clarity (Close vs SharedStreams, Deferred vs Batch partial success, FlushAll naming).
- Examples: Meta multi helpers, Batch slot `Err()`, `DeleteMissStrict`.

## [memcached/v0.3.0] - 2025

See GitHub release notes.

## [memcached/v0.2.0] - 2025

See GitHub release notes.

## [memcached/v0.1.0] - 2025

Initial module tag.
