# Errors

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/errors.md)

How to tell transport failures from cache misses, and what Close actually stops.

> [!IMPORTANT]
> Text miss → `Found == false`. Meta miss/conflict → `dst.Err()` / status. Method `error` means transport or parse failure.

- [Decision tree](#decision-tree)
- [Text misses](#text-misses)
- [Meta statuses](#meta-statuses)
- [errors.Is](#errorsis)
- [Partial success](#partial-success)
- [Close](#close)

## Decision tree

```mermaid
flowchart TB
  Call[Call returns] --> MethodErr{Method error non-nil?}
  MethodErr -->|yes| Transport[Transport parse protocol framing]
  MethodErr -->|no| TextOrMeta{Text or Meta?}
  TextOrMeta -->|text Get| Found{Found?}
  Found -->|false| Miss[Cache miss OK]
  Found -->|true| Hit[Use Value]
  TextOrMeta -->|meta| DstErr{dst Err Status}
  DstErr -->|NF EN EX NS| Proto[Protocol miss or conflict]
  DstErr -->|ok| MetaHit[Use Item]
```

## Text misses

`GetOne` / `Get` leave `Found == false` on a miss. They do **not** return `ErrNotFound` as the method error.

## Meta statuses

Method error = transport/parse failure. Protocol outcomes (HD/VA/EN/NF/NS/EX/…) live on `MetaResult` / `MetaItemDebug` via `Err()` and status fields. The same rule applies to `GetMulti` / `StoreMulti` and `DeferredMeta` waiters (protocol on the result; Flush/transport is the method/waiter error). `DeleteMulti` with `DeleteMissStrict` additionally joins missing-key protocol errors into the method error.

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
> On multi-node retrieval, a failed node wave clears that wave's slots — but successful slots from other nodes may still be populated when the joined error is non-nil (documented partial success).

Meta pipelines keep per-opaque siblings on CLIENT_ERROR/SERVER_ERROR, but clear the node wave on `ErrMalformedResponse` or transport failure.

## Close

`Close` shuts idle pooled sockets and cancels persistent fanout workers.

> [!CAUTION]
> `Close` does **not** abort already checked-out single-node calls, ephemeral fanout (`FanoutWorkers == 0`), `VersionAll` / `StatsAll` / `Admin.All` broadcasts, or Sessions using `TimeoutNone` with an uncancellable context. Callers must still close Sessions after `Client.Close`.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md) · [Limitations](./limitations.md)

