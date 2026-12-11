# Upgrading after the audit fixes

The core and OpenTelemetry modules should be upgraded together. No version or tag is set by this document.

## Release compatibility (STA-02)

Neither module has published a v1 release. The API breaks below are accepted for this pre-v1 upgrade. `make gorelease` reported incompatibilities against the inferred `v0.3.0` baseline for both modules and suggested `v0.4.0` for each. Those are tool suggestions, not release version decisions.

- **Core (`memcached`):** Migrate single-key `GetOne` and multi-key `Get` calls on the classic client to `Get` and `GetMulti`, respectively. On the Meta clients, use `Batch` instead of `Pipeline`. Use `FlushAll` with `FlushAllOpts` instead of `Flush` with `FlushOpts`. `AdminNode.StatsDetail` now takes `mode` before `dst`. These are examples; review the full report when migrating.
- **OpenTelemetry (`memcachedotel`):** `(*Instrumentation).PoolHooks` was removed. Use `(*Instrumentation).Apply` on the client config to wire the observer and chain existing pool hooks.

**Report vs. gate.** PRs and pushes to `main` run `make gorelease` for both modules. An exit code of zero does not mean the API is compatible, and tool or setup failures are not suppressed. The OTel report drops the local `replace` in a temporary copy and checks against its declared core dependency (`v0.4.0` for this release), not the local core tree. OTel uses exact recorded operation and attempt start times when the core provides `StartedAt()`. With `v0.3.0` or missing timestamps, it estimates the operation start from the duration and places untimed retry attempts in order without reconstructing backoff gaps. The tag-triggered release workflow checks tag validity and lockstep, not API compatibility. STA-02 does not change module versions or tags.

**Lockstep releases.** When a release version `vX.Y.Z` is chosen, release core first. The matching OTel release must require core `vX.Y.Z` in `memcachedotel/go.mod` and set `_instrumentationVersion` to `X.Y.Z`. The local `replace` is for development and CI; published OTel consumers resolve the versioned core requirement. The release workflow checks that the matching core tag already exists before releasing OTel.

## Protocol verification (TST-06, TST-10)

- **Scripted peers** check client behavior: Stats → Version with and without buffered trailing bytes, Dump → Version after a clean end or terminal fault, and credential probe cleanup after an injected verification error following `STORED`. These fixtures control wire replies; they are not evidence of real-daemon protocol behavior.
- **Real daemon** checks use a private Unix socket and require an already installed memcached `1.6.39`. They cover a seeded LRU crawler metadump through completion, unauthenticated/valid/wrong-password `-Y` behavior, and the existing Meta quiet matrix. They do not reproduce the injected auth cleanup fault or verify Watch/MgDump, real TLS, or UDP fragmentation. Fake UDP datagrams, TLS socket helpers, and canned admin/auth replies do not close those gaps.

Run `make test-memcached-1639 MEMCACHED_1_6_39=/absolute/path/to/memcached`. Normal test runs skip the daemon checks when the variable is unset; the explicit target fails if it is missing. In CI, dispatch **Go** from `main` with **pinned-daemon** enabled. This requires a trusted Linux self-hosted runner labelled `memcached-oracle` and a repository variable `MEMCACHED_1_6_39` pointing to the preinstalled binary on that runner. Neither path downloads memcached.

## Runtime behavior changes

- **Shutdown:** `Client.Close` aborts client-owned I/O, including Sessions and Watch/Dump, even with `TimeoutNone`. An overlapping `Close` returns once shutdown has started, not necessarily when cleanup is done. Close Session/SessionPool handles as before. After draining `DumpStream.Entries`, check `DumpStream.Err()`; a closed channel alone does not mean the dump completed.
- **Pool budget:** `MaxOpen` includes shared streams for the same node. Classic requests can fall back when a shared-stream slot is unavailable. A `SessionPool` cannot reserve slots configured for shared streams; reduce its size or adjust `MaxOpen`/`SharedStreams`. Dedicated admin streams are not pooled.
- **Session callbacks:** `SessionPool.Do` now takes `func(context.Context, *Session) error`. Pass the callback's context to operations started inside it. A nested call to the same pool with that context returns `ErrInvalidArgument` rather than waiting on its own lease. A pool that reserves the entire classic budget leaves no slot for an additional classic checkout on the same node.
- **Auth with custom transports:** Custom dialers no longer bypass connected-peer validation. If a custom transport provides neither a verifiably local connection nor verified TLS, migrate it to one of those options. Use `Auth.AllowPlaintext` only if you explicitly trust the transport. Empty passwords are rejected.
- **Callbacks:** Pool hooks and periodic discovery notifications run asynchronously on a bounded best-effort queue. They can be dropped on overload or shutdown. Do not rely on them for application correctness. Keep callbacks non-blocking.
- **Routing:** Equivalent IP literal spellings now share a routing identity. Existing deployments using noncanonical literals or mixed `tcp` and family-specific spellings can see remapping or duplicate-endpoint validation errors. DNS names remain stable routing identities; they are not replaced with the current resolved address. Custom selectors are bypassed when only one member is eligible, including for quiet Delete and Touch; do not use a selector as an authorization hook. Pinned requests and already-routed multi-key waves never change their selected server during a retry.
- **Flush:** `FlushAllOpts{}` still flushes immediately. Use `After` for an explicit delay. `Stagger` requires whole seconds. An explicit `Delay: &ExptimeNever` now returns `ErrInvalidArgument`. Flush always applies to the whole node, not just the current namespace.
- **Meta and retries:** Batches preserve mutation statuses rather than forcing quiet replies. A wave that could have executed a mutation is not replayed after an uncertain send. Rejected calls preserve caller-owned destination slots during validation.
- **OpenTelemetry:** Duration histograms use second-scale buckets. Keys remain opt-in for spans, not metrics. Batch size, response/request bytes, hits, misses, and retries are measurements, not labels. Review dashboards and alert thresholds when upgrading.
