# Limitations

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/limitations.md)

What this client covers — and what it deliberately does not.

- [Supported surface](#supported-surface)
- [Not implemented](#not-implemented)
- [Transport constraints](#transport-constraints)
- [Behavioral gotchas](#behavioral-gotchas)

## Supported surface

Full typed coverage of memcached **text** and **meta** protocols (see [Commands](./commands.md)). Upstream treats text + meta as the long-term surface; binary is deprecated.

Stability classes (SemVer promise from **v1**):

| Class | Examples | Promise |
| --- | --- | --- |
| Core | `New*`, Config, text Store/`Get`/`GetMulti`/Delete/Touch/Incr/Decr, `Meta()`, Session, Pipeline, Observer | **SemVer-stable** from v1 — breaking changes require a major bump |
| Ops-plane | `Admin()` (Watch/Dump/LRU/Slabs/…, `FlushAll`) under `AllowAdmin` / `AllowFlushAll` | May change in a **minor** release with a CHANGELOG entry |
| Advanced / escape | `Extra`/`WithExtra`, `Pool.SharedStreams`, raw `GetConfig`, `ParseStats*` helpers | May change in a **minor** release with a CHANGELOG entry |

`Extra` / `WithExtra`: first letters already owned by typed meta fields are **reserved** (rejected). Token contents beyond that reservation are otherwise **non-SemVer** — they exist for forward-compatible server options.

Before tagging v1, run `make gorelease` and keep an apidiff baseline so unexpected exported-API drift is caught.

## Not implemented

> [!NOTE]
> These are out of scope by design — not missing TODOs.

| Feature | Status |
| --- | --- |
| Binary protocol | Not implemented (deprecated upstream) |
| SASL | Not implemented (token auth `-Y` is supported) |
| TAP | Not implemented |
| VBucket / range ops | Not implemented |
| Raw command passthrough | Not implemented (use typed APIs + `Extra` / `WithExtra`) |

## Transport constraints

> [!WARNING]
> One `Client` = one transport family. UDP cannot mix with TCP, Unix, TLS, or Auth (`ErrMixedTransport`).

| Constraint | Detail |
| --- | --- |
| UDP | No mutations, no Session; limited reads (Get/`gets`/Version/`me`/`mn`, `mg` without mutate flags) |
| Stats / Get+Touch | TCP required |
| Auth without TLS | Requires `Auth.AllowPlaintext` |
| Custom `Transport.Dial` | Trust boundary — must not silently redirect (auth policy keys off `Config.Servers`) |

## Behavioral gotchas

| Topic | Guide |
| --- | --- |
| Miss outcome depends on verb (Get→Found; Delete/Incr/Touch→ErrNotFound; Meta on `dst`) | [Errors](./errors.md#outcome-matrix) |
| Value ownership / borrowed buffers (Keys/`Extra` too) | [Operations](./operations.md#value-ownership) |
| Ring change remaps keys (no migrate) | [Cluster](./cluster.md#routing) |
| Quiet noreply on text Pipeline/Session | [Batching](./batching.md) |
| Admin / `FlushAll` opt-in (not Deferred `Commit`) | [Admin](./admin.md) |
| `Close` vs SharedStreams / Sessions | [Errors](./errors.md#close) |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md) · [Limitations](./limitations.md)
