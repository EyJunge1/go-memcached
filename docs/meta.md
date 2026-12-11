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

Per-call options are always structs (same style as text `GetOpts`). `MetaGetValue()` / `MetaGetItem()` are optional presets. Wire `N` is the `Vivify` field (mg/ms/ma). Wire `T` is the `TTL` field on MetaGet/MetaSet/MetaDelete/MetaArithmetic. `MetaGetReturn.EchoFlags` requests the flags echo (`f`); `MetaSet.Flags` sets wire `F`. Zero `MetaSet.Mode` / `MetaArithmetic.Mode` means **set** / **incr** (intentional defaults). `Extra` appends raw tokens for forward-compatible server options. Reserved first letters (rejected; SemVer-sensitive) are `b c C D E f F h I J k l L M N O P q R s t T u v x`. `ma` with Quiet and a value echo is rejected. After a failed `MetaDeferred.Commit`, waiter results are unspecified (waiters do not return per-slot outcomes — unlike `Meta().Batch` partial success).

`Item.Extra` is text-only today: `Meta().Store` / `MetaDeferred.Store` map `Item` onto `MetaSet` and **do not** forward `Item.Extra`. Put meta escape-hatch tokens on `MetaSet.Extra` (or the typed Meta flags) instead.

`Meta().Store` and `MetaDeferred.Store` always map `Item.Exp` to `MetaSet.TTL` and send `T`. A zero `Exp` (`ExptimeNever`) sends `T0` (no expiry). With `Meta().Set`, a nil `MetaSet.TTL` only omits `T`: ordinary `ms` set/replace does not guarantee that the old TTL is kept and may default to no expiry.

To re-apply an observed TTL, check `MetaItem.HasTTL` before converting `MetaItem.TTL` with `ExptimeFromEcho` (not `Relative`), then set `MetaSet.TTL` explicitly. A missing echo is not `t0`: `t0` maps to immediate expiry (`T-1`), while `t-1` means no expiry (`T0`).

On `Meta().Store`, `Item.NoReply` maps to `MetaSet.Quiet`: the client sends `q` with an `mn` barrier and can reuse the connection after a successful exchange. Text `Store` with `Item.NoReply` sends `noreply` and discards the connection.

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
  Meta->>Server: mg with N and optional R
  alt W flag present
    Server-->>Meta: HD + W (or VA + W)
    Meta->>Source: fill callback
    Source-->>Meta: value, flags, TTL
    Meta->>Server: ms with CAS if available
    Server-->>Meta: ms outcome
    Meta-->>App: dst holds the ms outcome
  else no W flag
    Server-->>Meta: mg outcome (for example VA or EN)
    Meta-->>App: dst holds the mg outcome
  end
```

The `W` flag (`dst.Item.Won`), not the `mg` status alone, triggers the fill. If `ms` completes, its protocol outcome (for example `HD`, `EX`, or `NS`) replaces the `mg` result in `dst`; the newly loaded bytes are not returned in `dst.Item.Value`.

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

`Meta().Deferred(ctx)` enqueues Get/Set/Store/Delete/Arithmetic plus an optional Batch-barrier `Noop`, then commits **once** via `Commit` or the first waiter. Deferred uses the same wire rules as `Meta().Batch`: eligible value gets can run quiet, and mutations are sent without `q` so their statuses come back. Keys/bodies/Opaque/Extra are copied at enqueue so buffers may be reused. Waiter errors are Commit/transport only; protocol miss/conflict lives on `MetaResult` (`Status` / `Err()`), same as `Meta().Get`. `Store` alone returns `(waiter, error)` — Mode/Extra mapping can fail eagerly via `itemToMetaSet`; Get/Set/Delete/Arithmetic/Noop return only a waiter.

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

