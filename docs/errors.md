# Errors

← [Docs](./README.md)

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
| Text `NoReply` (`Store`/`Delete`/`Touch`, where supported) | protocol miss/EXISTS/NOT_STORED **invisible** | local, I/O, or detected wire fault |
| Text `Pipeline.Get` / `GetMulti` | `Found == false`; `PipelineResult.Err == nil` when `State == PipelineStateDone` | `Run` may join other op errors |
| Text `Pipeline` mutations | protocol refusal can be on `PipelineResult.Err` (field) when `State == PipelineStateDone` | `Run` may `errors.Join` the same channel |
| Text `PreparedBatch` / `RunValues` | same as Pipeline | same as Pipeline |
| Meta single / `GetMulti` / `StoreMulti` (routed or pinned) | `Status` / `Err()` on the destination | local or execution failure |
| `DeleteMulti` + `DeleteMissModeIgnore` | miss on `dst` only | local or execution failure |
| `DeleteMulti` + `DeleteMissModeStrict` | miss on `dst` **and** joined into method error | local or execution failure / joined misses |
| Meta `Batch` / `PreparedMetaBatch` runs | protocol on `dst` | local or execution failure (`Prepare` itself only builds the plan) |
| `MetaDeferred` waiters | protocol on `MetaResult` after successful commit | Commit failure or local enqueue rejection |

`MetaResult.Err()` is a **method**: it returns the slot's execution cause when set, otherwise `Status.Err()`. `TransportErr()` returns only the slot cause, which can include a wire fault, cancellation, or a reason a wave never ran. Text `PipelineResult.Err` is a **field** on the same error channel as `Run`, not Meta's separate protocol status channel. Check the method error first: preflight can leave old results untouched. For partial execution, inspect the current slots too, and look for the concrete success status expected by the command (`HD`, `VA`, `MN`, or `ME`), not just `Err() == nil`.

`DeleteMissModeStrict` joins **protocol** misses (`Status.Err()` → `ErrNotFound`) into the method error while leaving them on `dst`. Slot transport errors already represented in the batch method error are not joined twice. Cleared/unset slots (`Status == 0`) are not joined as protocol outcomes.

`MetaItemDebug.Err()` maps only `Status.Err()` (no slot transport merge). Debug transport/parse stays on the method error.

## Decision tree

```mermaid
flowchart TB
  Call[Call returns] --> MethodErr{Method error non-nil?}
  MethodErr -->|yes| Kind[Check for local rejection, execution failure, or a method-level protocol error]
  Kind --> Partial{Batch or multi-node work started?}
  Partial -->|yes| Inspect[Inspect per-op outcomes; reused text GetMulti slots can be stale]
  Partial -->|no| Handle[Handle method error]
  MethodErr -->|no| TextOrMeta{Text or Meta?}
  TextOrMeta -->|text Get / GetMulti| Found{Found?}
  Found -->|false| Miss[Cache miss OK]
  Found -->|true| Hit[Use Value]
  TextOrMeta -->|meta| DstErr{dst Err Status}
  DstErr -->|EN or NF| MetaMiss[Cache miss or missing key]
  DstErr -->|EX or NS| Proto[Conflict or not stored]
  DstErr -->|expected success status| MetaHit[Use fields returned by this command]
  DstErr -->|unset or execution state| Slot[Check slot cause; not a success]
```

A non-nil method error is **not** only “transport broke.” It can report local rejection (such as a closed handle, a canceled context, or invalid arguments), Store refusal (`ErrNotStored` / `ErrExists` / `ErrNotFound`), text Delete/Incr/Decr/Touch misses, and `DeleteMissModeStrict` joined misses. Meta `Batch` can return current slot outcomes alongside a method error once execution starts. Text `GetMulti` can also return partial results, but on error a populated slot in a reused destination is not necessarily current.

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

A missing key is a method error: `errors.Is(err, memcached.ErrNotFound)`. `Store` with `StoreModeCAS` returns the same sentinel on `NOT_FOUND`.

For direct text `Store`, `Get`/`GetMulti`, `Delete`, `Touch`, and `Incr`/`Decr`, `Client`, `NodeClient`, and `Session` share the outcome rules above. Handle, configured pin (where applicable), and Session lease checks precede the entry context check; an already-canceled context on a usable handle is reported before command argument validation. These local rejections do not send a command or change retrieval or counter destinations. A Session also rejects `NoReply` where applicable and requires valid keys to route to its leased node, even when opened with `On(server).Session(ctx)`. This ordering is for these direct calls, not for Admin, builders, or batch execution.

## Meta statuses

The method error reports local or execution failures (including transport, parse, and server fault replies). Ordinary protocol outcomes (`HD`/`VA`/`EN`/`NF`/`NS`/`EX`/…) live on the destination. `DeleteMulti` with `DeleteMissModeStrict` additionally joins missing-key protocol errors into the method error. `EN` (miss/end) and `NF` (not found) map to `ErrNotFound`, `NS` (not stored) to `ErrNotStored`, and `EX` (exists/CAS conflict) to `ErrExists`. `HD` (no value body), `VA` (value), `MN` (no-op/barrier), and `ME` (debug) are command-specific success replies.

`MetaStatusUnknown` means there is no trustworthy outcome for the slot. `MetaStatusNotExecuted` means its wave was not dispatched. Neither is a success or a protocol miss; `Status.Err()` alone returns nil for both, so use `MetaResult.Err()` for the slot cause.

Zero `MetaStatus` (cleared/unset) returns `ErrMalformedResponse` from `Status.Err()` / `MetaResult.Err()` — not a hit. Prefer checking `Status == 0` when distinguishing cleared slots from a real malformed reply.

`Client.Stats` and `Version`, and their `All` forms, check client state and the entry context before argument validation; these rejections preserve `dst`. The `All` forms join node errors and return successful replies in snapshot order; an empty snapshot returns `ErrInvalidAddress` with an empty result. Passing `reset` or `sizes` to `Stats` or `StatsAll` is rejected with `ErrAdminNotEnabled`; use `Admin().On().ResetStats` or `StatsSizes` instead. See [Admin](./admin.md#stats-and-version).

Use `Server` on successful `StatsAll` and `VersionAll` results. Broadcast errors (including `Admin().All().FlushAll`) do not consistently identify the failed server. Do not match errors to servers by index: `errors.Join` skips nil entries. Use `errors.Is` to check for a cause across the error tree; `errors.As` returns only the first matching error.

## GetOrFill

Three channels:

1. Local rejection before Get → method error, `dst` unchanged. Get transport/parse failure → method error, `dst` reset.
2. No win (`!Won`) → method `nil`, Get status on `dst`. A win without a nonzero CAS → `ErrMalformedResponse`, no call to `fill`.
3. `fill` failure or rejection before the Set starts → method error, the won Get remains in `dst`. The CAS Set targets the same node that issued the CAS; its protocol outcome (including EX/NS) replaces the Get result with method `nil`. Only a successful Set (`HD`) copies the loaded bytes into `dst.Item.Value`.

`GetOrFillOpts` zero defaults: `Vivify` = `ExptimeNever` (`N0`); `Recache` omits `R`; `TTL` nil omits refresh. Always override `Vivify` with a finite TTL when “never expire” is wrong for your fill.

## errors.Is

```go
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreModeAdd,
	Key:   []byte("key"),
	Value: []byte("value"),
})
if errors.Is(err, memcached.ErrNotStored) {
	// already exists for add
	return nil
}
if err != nil {
	return err
}
```

## Partial success

> [!WARNING]
> On text `GetMulti`, a failed wave can clear its slots while successful waves keep fresh results. Waves that never start may leave stale values and `Found` flags in a reused destination. If consuming partial hits, start with a fresh or reset destination; do not treat unset slots as confirmed misses.

Meta `Batch` and prepared Meta runs preserve completed waves and can return results from other nodes. In a failed wave, `CLIENT_ERROR` / `SERVER_ERROR` preserve valid opaque replies and mark unresolved slots `MetaStatusUnknown` with the fault. A malformed response or transport failure invalidates the entire affected wave and marks it `MetaStatusUnknown` with the cause, even if some replies had arrived. Waves skipped after a failure on the same node are `MetaStatusNotExecuted`, also with the cause. Classic checkout and `Pool.SharedStreams` use the same outcome rules. See [Batching](./batching.md#meta-batch) for the preflight boundary and the `MN` barrier.

Text batches use `PipelineResult.State` instead: `PipelineStateInvalid` marks local validation rejection, not an execution failure or a protocol refusal. See [Text Pipeline](./batching.md#text-pipeline). `MetaDeferred` does not expose partial slot results after a failed `Commit`.

## Close

`Client.Close` prevents new work and aborts client-owned I/O, including checked-out sockets, fanout, SharedStreams, Sessions, and Watch/Dump streams, even with `TimeoutNone`. Work rejected by the client's shutdown check returns `ErrClosed`; this does not change validation order on APIs that check other conditions first. A concurrent or reentrant `Close` returns once shutdown has started, without waiting for cleanup. `(*Client)(nil).Close()` is a no-op.

Check `WatchStream.Err()` after draining `Events` or calling `WatchStream.Close()`; a terminal error is not guaranteed to arrive as an event. `Err()` returns nil while active or after a normal explicit stop, and reports caller cancellation, deadline expiry, or client shutdown (`ErrClosed`) when that is the terminal cause. Likewise, check `DumpStream.Err()` after `Entries` closes. An interrupted dump is not a complete dump, even if the caller stopped it via `DumpStream.Close()`.

`Session.Close` while an op is running returns `ErrInvalidArgument` and does not cancel that I/O. Callers must still close Sessions and SessionPools after `Client.Close`.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
