# Errors

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/errors.md)

How to tell transport failures from cache misses, and what Close actually stops.

> [!IMPORTANT]
> **Outcome depends on the verb.** Text Get misses use `Found == false`. Text CAS, Delete, Incr, Decr, and Touch misses are method `ErrNotFound`. Meta EN/NF map to that sentinel through `Status.Err()`.

- [Outcome matrix](#outcome-matrix)
- [Decision tree](#decision-tree)
- [Sentinel taxonomy](#sentinel-taxonomy)
- [Text Get misses](#text-get-misses)
- [Text Delete / Incr / Decr / Touch](#text-delete--incr--decr--touch)
- [Meta statuses](#meta-statuses)
- [GetOrFill](#getorfill)
- [errors.Is](#errorsis)
- [Partial success](#partial-success)
- [Close](#close)

## Outcome matrix

| Call | Cache miss / protocol refuse | Method `error` |
| --- | --- | --- |
| Text `Get` / `GetMulti` / `Session.Get` / `Session.GetMulti` / `NodeClient.Get*` | `Found == false`, `err == nil` | transport / parse / args |
| Text `Delete` / `Incr` / `Decr` / `Touch` / `Store` CAS (Client / Node / Session) | `errors.Is(err, ErrNotFound)` | same channel |
| Text `Store` (add/replace/cas/…) | `ErrNotStored` / `ErrExists` / `ErrNotFound` via `errors.Is` | same channel |
| Text `*NoReply` (`Store`/`Delete`/`Touch`/…) | protocol miss/EXISTS/NOT_STORED **invisible** | `err == nil` unless CLIENT/SERVER_ERROR fault-probe |
| Text `Pipeline.Get` / `GetMulti` | `Found == false`; `PipelineResult.Err == nil` when `State=Done` | `Run` may join other op errors |
| Text `Pipeline` mutations | protocol may sit on `PipelineResult.Err` (field) when `State=Done` | `Run` may `errors.Join` the same channel |
| Text `PreparedBatch` / `RunValues` | same as Pipeline | same as Pipeline |
| Meta single / `GetMulti` / `StoreMulti` / Node Meta | `dst[i].Status` / `dst[i].Err()` | transport / parse only |
| `DeleteMulti` + `DeleteMissIgnore` | miss on `dst` only | transport / parse only |
| `DeleteMulti` + `DeleteMissStrict` | miss on `dst` **and** joined into method error | transport / parse / joined misses |
| Meta `Batch` / `Prepare` / `PreparedMetaBatch` | protocol on `dst` | transport / parse only |
| `MetaDeferred` waiters | protocol on `MetaResult` | Commit / transport only |

`MetaResult.Err()` is a **method** (merges slot transport then `Status.Err()`). Text `PipelineResult.Err` is a **field** on the single error channel — same semantics as the method error, not Meta dual-channel. Use `TransportErr()` for the transport/parse channel alone. After `Batch`, always check the method error **and** inspect populated slots (partial success). Treat success only via concrete statuses (`HD`/`VA`/`MN`/`ME`, …) — never via `Err() == nil` alone. On `CLIENT_ERROR` / `SERVER_ERROR`, unmatched quiet slots may stay `MetaStatusUnknown` with `Err() == nil` / `TransportErr() == nil` — the method error is mandatory (classic Batch and `Pool.SharedStreams` share this rule).

`DeleteMissStrict` joins **protocol** misses (`Status.Err()` → `ErrNotFound`) into the method error while leaving them on `dst`. Slot transport errors already represented in the batch method error are not joined twice. Cleared/unset slots (`Status == 0`) are not joined as protocol outcomes.

`MetaItemDebug.Err()` maps only `Status.Err()` (no slot transport merge). Debug transport/parse stays on the method error.

## Decision tree

```mermaid
flowchart TB
  Call[Call returns] --> MethodErr{Method error non-nil?}
  MethodErr -->|yes| Kind[Transport/parse OR Store refuse OR Delete/Incr/Decr/Touch miss OR DeleteMissStrict joins]
  Kind --> Partial{Meta Batch / multi-node?}
  Partial -->|yes| Inspect[Still inspect populated dst slots]
  Partial -->|no| Handle[Handle method error]
  MethodErr -->|no| TextOrMeta{Text or Meta?}
  TextOrMeta -->|text Get / GetMulti| Found{Found?}
  Found -->|false| Miss[Cache miss OK]
  Found -->|true| Hit[Use Value]
  TextOrMeta -->|meta| DstErr{dst Err Status}
  DstErr -->|NF EN EX NS| Proto[Protocol miss or conflict]
  DstErr -->|ok| MetaHit[Use Item]
```

A non-nil method error is **not** only “transport broke.” It also covers Store refuse (`ErrNotStored` / `ErrExists` / `ErrNotFound`), text Delete/Incr/Decr/Touch misses, and `DeleteMissStrict` joined misses. For Meta `Batch` (and multi-node retrieval), when `err != nil` still inspect populated `dst` slots — partial success is documented.

## Sentinel taxonomy

Stable for `errors.Is` (wrapped with `%w` / `errors.Join` keep identity):

| Group | Sentinels | Caller use |
| --- | --- | --- |
| Miss / store | `ErrNotFound`, `ErrExists`, `ErrNotStored` | App outcomes on text mutations / Meta `Status.Err` |
| Wire faults | `ErrClientError`, `ErrServerError`, `ErrNonexistentCommand`, `ErrCommandError` | Fault replies; `ErrServerError` discards the conn; client/command errors usually keep it |
| Admin wire | `ErrBusy`, `ErrBadClass`, `ErrNoSpare`, `ErrNotFull`, `ErrUnsafe`, `ErrSame`, `ErrWatcherTooMany`, `ErrWatcherFailed`, `ErrMemlimitTooSmall`, `ErrMemlimitAdjustFailed`, `ErrNotStarted` | Ops-plane `errors.Is` (e.g. retry on `ErrBusy`) |
| Transport / life | `ErrTransport`, `ErrClosed`, `ErrDeadlineRequired` | I/O wrap root (`ErrTransport`); post-`Close`; streaming without deadline |
| Validation / config | `ErrInvalidArgument`, `ErrInvalidKey`, `ErrInvalidValue`, `ErrInvalidAddress`, `ErrInvalidNetworkProtocol`, `ErrNotSupported`, `ErrMixedTransport`, `ErrInsecureTLS`, `ErrFlushAllNotAllowed`, `ErrAdminNotEnabled`, `ErrSetServersNotAllowed`, `ErrAdminTargetRequired`, `ErrMalformedResponse` | Bad args, gates, parse |

Unclassified dial/send/receive failures wrap `ErrTransport`. Protocol sentinels are not double-wrapped as transport.

## Text Get misses

`Get` / `GetMulti` / `Session.Get` / `Session.GetMulti` leave `Found == false` on a miss. They do **not** return `ErrNotFound` as the method error.

## Text Delete / Incr / Decr / Touch

A missing key is a method error: `errors.Is(err, memcached.ErrNotFound)`. `Store` with `StoreCAS` returns the same sentinel on `NOT_FOUND`.

## Meta statuses

Method error = transport/parse failure (or Commit failure for Deferred). Protocol outcomes (HD/VA/EN/NF/NS/EX/…) live on `MetaResult` / `MetaItemDebug` via `Err()` and status fields. `DeleteMulti` with `DeleteMissStrict` additionally joins missing-key protocol errors into the method error.

Zero `MetaStatus` (cleared/unset) returns `ErrMalformedResponse` from `Status.Err()` / `MetaResult.Err()` — not a hit. Prefer checking `Status == 0` when distinguishing cleared slots from a real malformed reply.

`Client.Stats("reset")` / `Stats("sizes")` return `ErrAdminNotEnabled` to steer callers onto `Admin().On().StatsReset` / `StatsSizes` (entrypoint steering; the AllowAdmin gate still applies to `Admin()` itself).

## GetOrFill

Three channels:

1. Get transport/parse failure → method error, `dst` reset
2. Protocol miss / no win (`!Won`) → method `nil`, status on `dst`
3. `fill` failure → method error (`dst` may still hold the Won get); subsequent Set protocol outcomes (EX/NS) live on `dst` with method `nil`

`GetOrFillOpts` zero defaults: `Vivify` = `ExptimeNever` (`N0`); `Recache` omits `R`; `TTL` nil omits refresh. Always override `Vivify` with a finite TTL when “never expire” is wrong for your fill.

## errors.Is

```go
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreAdd,
	Key:   []byte("key"),
	Value: []byte("value"),
})
if errors.Is(err, memcached.ErrNotStored) {
	// already exists for add
	return nil
}
```

## Partial success

> [!WARNING]
> On multi-node retrieval, a failed node wave clears that wave's slots — but successful slots from other nodes may still be populated when the joined error is non-nil (documented partial success). Callers must still read successful slots when `err != nil`.

Meta `Batch` keeps per-opaque siblings on CLIENT_ERROR/SERVER_ERROR. On `ErrMalformedResponse` the node wave is wiped then stamped `MetaStatusUnknown` (not left at Status 0). On transport failure after a reply was already seen on that wave, slots are cleared to Status 0. Text `PipelineResult.State` tracks per-op completion on the text builder path; protocol errors on Done ops use the same method-error channel as text single-ops (not Meta dual-channel).

Do **not** confuse Meta `Batch` partial success with `MetaDeferred`: Deferred `Commit` is a single flush for the deferred wave; waiter errors are Commit/transport only, not a dual-channel partial-success story.

## Close

`Close` shuts idle pooled sockets, cancels persistent fanout workers (`FanoutWorkers > 0`), and **aborts** `Pool.SharedStreams` in-flight work with `ErrClosed`.

> [!CAUTION]
> `Close` **never actively cancels** already checked-out pool I/O (single-node calls, ephemeral fanout with `FanoutWorkers == 0`, `VersionAll` / `StatsAll` / `Admin.All` broadcasts, Watch/Dump streams, or in-flight Session I/O). Those calls end via peer response, caller context, or transport deadlines. `TimeoutNone` plus an uncancellable context can hang until the peer answers — timeouts only bound I/O; they do not make `Close` abort checkout work. `Session.Close` while an op is running returns `ErrInvalidArgument` and does not cancel that I/O. **New** Session (and other client) ops after `Close` return `ErrClosed` immediately. `(*Client)(nil).Close()` is a no-op. Callers must still close Sessions and SessionPools after `Client.Close`.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
