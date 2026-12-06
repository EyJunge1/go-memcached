# Meta protocol

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/meta.md)

Typed meta surface via `client.Meta()`. Use it for greenfield work that needs flags (recache, vivify, quiet, opaque, binary keys). Text stays first-class for adoption and debugging.

- [When to use Meta](#when-to-use-meta)
- [Get / Set / Delete](#get--set--delete)
- [Misses and conflicts](#misses-and-conflicts)
- [Recache and GetOrFill](#recache-and-getorfill)
- [Quiet multi helpers](#quiet-multi-helpers)
- [Deferred](#deferred)

## When to use Meta

```mermaid
flowchart TB
  Need[Need flags recache quiet opaque binary keys?]
  Need -->|yes| Meta[Meta Client]
  Need -->|no simple cache| Text[Text Store Get]
  Meta --> Advanced[Batch Deferred GetOrFill]
  Text --> Ops[Operations guide]
```

Both protocols are supported indefinitely upstream; only the binary protocol is deprecated.

## Get / Set / Delete

```go
var res memcached.MetaResult
err := client.Meta().Get(ctx, []byte("key"), &res, memcached.MetaGet{
	Quiet:  true,
	Return: memcached.MetaGetReturn{CAS: true, Value: true},
})
if err != nil {
	return err // transport / parse
}
if err := res.Err(); err != nil {
	return err // protocol status (NF, EX, …)
}
_ = res.Item.Value

err = client.Meta().Set(ctx, []byte("key"), []byte("value"), &res, memcached.MetaSet{
	Return: memcached.MetaSetReturn{CAS: true},
})
```

Per-call options are always structs (same style as text `GetOpts`). `MetaGetValue()` / `MetaGetItem()` are optional presets. Wire `N` is the `Vivify` field (mg/ms/ma). Wire `T` is the `TTL` field on MetaGet/MetaSet/MetaDelete/MetaArithmetic. `MetaGetReturn.EchoFlags` requests the flags echo (`f`); `MetaSet.Flags` sets wire `F`. Zero `MetaSet.Mode` / `MetaArithmetic.Mode` means **set** / **incr** (intentional defaults). `Extra` appends raw tokens for forward-compatible server options. Reserved first letters (rejected; SemVer-sensitive) are `b c C D E f F h I J k l L M N O P q R s t T u v x`. Echo TTL (`-1s` means never) goes back on the wire through `ExptimeFromEcho`, not `Relative`. `ma` with Quiet and a value echo is rejected. After a failed `MetaDeferred.Commit`, waiter results are unspecified (waiters do not return per-slot outcomes — unlike `Meta().Batch` partial success).

`Item.Extra` is text-only today: `Meta().Store` / `MetaDeferred.Store` map `Item` onto `MetaSet` and **do not** forward `Item.Extra`. Put meta escape-hatch tokens on `MetaSet.Extra` (or the typed Meta flags) instead.

Meta `ms` without `T` leaves the existing item TTL unchanged; text `cas` always sends exptime.

## Misses and conflicts

> [!IMPORTANT]
> Method error = transport/parse failure. Protocol misses and conflicts live on `dst` (`MetaResult.Status` / `MetaResult.Err()`). NF is **not** returned as the method error.

## Recache and GetOrFill

```mermaid
sequenceDiagram
  participant App
  participant Meta
  participant Server
  participant Source
  App->>Meta: GetOrFill
  Meta->>Server: mg with Vivify Recache
  alt hit
    Server-->>Meta: VA
    Meta-->>App: value
  else miss and won
    Server-->>Meta: EN Won
    Meta->>Source: fill callback
    Source-->>Meta: fresh bytes
    Meta->>Server: ms
    Meta-->>App: value
  end
```

```go
var res memcached.MetaResult
err := client.Meta().GetOrFill(ctx, []byte("key"), func(_ context.Context, _ []byte) ([]byte, uint32, memcached.Exptime, error) {
	return []byte("fresh"), 0, memcached.Relative(time.Minute), nil
}, &res, memcached.GetOrFillOpts{
	Vivify:  memcached.Relative(30 * time.Second),
	Recache: 10 * time.Second,
})
```

`GetOrFillOpts` defaults: zero `Vivify` is `ExptimeNever` (wire `N0` — create-on-miss until eviction); zero `Recache` omits `R`; nil `TTL` omits TTL refresh. GetOrFill always sends `N`; pick a finite TTL with `Relative`/`Unix` instead of “never”. There is no flag to turn vivify off.

Manual path: `MetaGet.Vivify` / `MetaGet.Recache`, then `Set` when `res.Item.Won`.

## Quiet multi helpers

`GetMulti` / `StoreMulti` / `DeleteMulti` are the quiet multi helpers. Protocol outcomes live on each `dst` slot; the method error is transport/parse only (same as single Meta ops). `DeleteMulti` can additionally join misses when `DeleteMissStrict` is set.

> [!WARNING]
> `DeleteMulti` requires an explicit `DeleteMissMode` (`DeleteMissIgnore` or `DeleteMissStrict`). The zero value is **invalid**.

For mixed quiet batches and opaque mux, see [Batching](./batching.md).

## Deferred

`Meta().Deferred(ctx)` enqueues quiet Get/Set/Store/Delete/Arithmetic plus optional Batch-barrier `Noop`, then commits **once** via `Commit` or the first waiter. Keys/bodies/Opaque/Extra are copied at enqueue so buffers may be reused. Waiter errors are Commit/transport only; protocol miss/conflict lives on `MetaResult` (`Status` / `Err()`), same as `Meta().Get`. `Store` alone returns `(waiter, error)` — Mode/Extra mapping can fail eagerly via `itemToMetaSet`; Get/Set/Delete/Arithmetic/Noop return only a waiter.

> [!NOTE]
> `Commit` flushes the deferred meta wave. It is **not** Admin `FlushAll` (`flush_all`). On Commit failure, waiters do not return per-slot outcomes (unlike `Meta().Batch` partial success).

```go
d := client.Meta().Deferred(ctx)
waitA := d.Get([]byte("a"), memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}})
waitB := d.Set([]byte("b"), []byte("v"), memcached.MetaSet{})
if err := d.Commit(); err != nil {
	return err
}
resA, err := waitA()
if err != nil {
	return err // transport already surfaced by Commit; normally nil here
}
if err := resA.Err(); err != nil {
	return err // protocol status
}
resB, err := waitB()
_ = resA
_ = resB
```

> [!TIP]
> Prefer enqueueing **all** ops, then `Commit` once. Calling a waiter early commits the batch and reduces cross-op batching for later enqueues. For reusable plans, use `Prepare` ([Batching](./batching.md)).

`On(server).Meta().Deferred` pins the batch to one node.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

