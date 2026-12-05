# Errors

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/errors.md)

How to tell transport failures from cache misses, and what Close actually stops.

> [!IMPORTANT]
> **Outcome depends on the verb.** Text Get misses use `Found == false`. Text Delete/Incr/Decr misses are method `ErrNotFound`. Meta protocol outcomes live on `dst` (`Status` / `Err()`).

- [Outcome matrix](#outcome-matrix)
- [Decision tree](#decision-tree)
- [Text Get misses](#text-get-misses)
- [Text Delete / Incr / Decr](#text-delete--incr--decr)
- [Meta statuses](#meta-statuses)
- [errors.Is](#errorsis)
- [Partial success](#partial-success)
- [Close](#close)

## Outcome matrix

| Call | Cache miss / protocol refuse | Method `error` |
| --- | --- | --- |
| Text `Get` / `GetOne` / `Session.Get` | `Found == false`, `err == nil` | transport / parse / args |
| Text `Delete` / `Incr` / `Decr` | `errors.Is(err, ErrNotFound)` | same channel |
| Text `Store` (add/replace/cas/…) | `ErrNotStored` / `ErrExists` / … via `errors.Is` | same channel |
| Meta single / `GetMulti` / `StoreMulti` | `dst[i].Status` / `dst[i].Err()` | transport / parse only |
| `DeleteMulti` + `DeleteMissIgnore` | miss on `dst` only | transport / parse only |
| `DeleteMulti` + `DeleteMissStrict` | miss on `dst` **and** joined into method error | transport / parse / joined misses |
| `DeferredMeta` waiters | protocol on `MetaResult` | Commit / transport only |

`MetaResult.Err()` returns a per-slot transport/parse error when the Batch wrote one into the slot; otherwise it returns `Status.Err()`. After `Batch`, always check the method error **and** inspect populated slots (partial success).

## Decision tree

```mermaid
flowchart TB
  Call[Call returns] --> MethodErr{Method error non-nil?}
  MethodErr -->|yes| Transport[Transport parse framing or Delete/Incr miss]
  MethodErr -->|no| TextOrMeta{Text or Meta?}
  TextOrMeta -->|text Get| Found{Found?}
  Found -->|false| Miss[Cache miss OK]
  Found -->|true| Hit[Use Value]
  TextOrMeta -->|meta| DstErr{dst Err Status}
  DstErr -->|NF EN EX NS| Proto[Protocol miss or conflict]
  DstErr -->|ok| MetaHit[Use Item]
```

## Text Get misses

`GetOne` / `Get` / `Session.Get` leave `Found == false` on a miss. They do **not** return `ErrNotFound` as the method error.

## Text Delete / Incr / Decr

A missing key is a method error: `errors.Is(err, memcached.ErrNotFound)`.

## Meta statuses

Method error = transport/parse failure (or Commit failure for Deferred). Protocol outcomes (HD/VA/EN/NF/NS/EX/…) live on `MetaResult` / `MetaItemDebug` via `Err()` and status fields. `DeleteMulti` with `DeleteMissStrict` additionally joins missing-key protocol errors into the method error.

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

Meta `Batch` keeps per-opaque siblings on CLIENT_ERROR/SERVER_ERROR, but clears the node wave on `ErrMalformedResponse` or transport failure. Text `PipelineResult.State` tracks per-op completion on the text builder path.

## Close

`Close` shuts idle pooled sockets and cancels persistent fanout workers.

> [!CAUTION]
> `Close` does **not** abort already checked-out single-node calls, ephemeral fanout (`FanoutWorkers == 0`), `VersionAll` / `StatsAll` / `Admin.All` broadcasts, or Sessions/streams using `TimeoutNone` with an uncancellable / `context.Background` caller context. Callers must still close Sessions after `Client.Close`.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md) · [Limitations](./limitations.md)
