# Meta protocol

← [Docs](./README.md)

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
err := client.Meta().Get(ctx, []byte("key"), &res, memcached.MetaGetOpts{
	Quiet:  true,
	Return: memcached.MetaGetReturn{CAS: true, Value: true},
})
if err != nil {
	return err // local or execution failure
}
if err := res.Err(); err != nil {
	return err // protocol status (NF, EX, …)
}
_ = res.Item.Value

if err := client.Meta().Set(ctx, []byte("key"), []byte("value"), &res, memcached.MetaSetOpts{
	Return: memcached.MetaSetReturn{CAS: true},
}); err != nil {
	return err
}
if err := res.Err(); err != nil {
	return err
}
```

Per-call options are always structs (same style as text `GetOpts`). `MetaGetValue()` / `MetaGetItem()` are optional presets. Wire `N` is the `Vivify` field (mg/ms/ma). Wire `T` is the `TTL` field on MetaGetOpts/MetaSetOpts/MetaDeleteOpts/MetaArithmeticOpts. `MetaGetReturn.EchoFlags` requests the flags echo (`f`); `MetaSetOpts.Flags` sets wire `F`. Zero `MetaSetOpts.Mode` / `MetaArithmeticOpts.Mode` means **set** / **incr** (intentional defaults). `Extra` appends raw tokens for forward-compatible server options. Reserved first letters (rejected; SemVer-sensitive) are `b c C D E f F h I J k l L M N O P q R s t T u v x`. `ma` with Quiet and a value echo is rejected. After a failed `MetaDeferred.Commit`, waiters report the commit error without per-slot outcomes, unlike `Meta().Batch` partial success.

`Item.Extra` is text-only today: `Meta().Store` / `MetaDeferred.Store` map `Item` onto `MetaSetOpts` and **do not** forward `Item.Extra`. Put meta escape-hatch tokens on `MetaSetOpts.Extra` (or the typed Meta flags) instead.

`Meta().Store` and `MetaDeferred.Store` always map `Item.TTL` to `MetaSetOpts.TTL` and send `T`. A zero `TTL` (`ExptimeNever`) sends `T0` (no expiry). With `Meta().Set`, a nil `MetaSetOpts.TTL` only omits `T`: ordinary `ms` set/replace does not guarantee that the old TTL is kept and may default to no expiry.

To re-apply an observed TTL, check `MetaItem.HasTTL` before converting `MetaItem.TTL` with `ExptimeFromEcho` (not `ExptimeFromDuration`), then set `MetaSetOpts.TTL` explicitly. A missing echo is not `t0`: `t0` maps to immediate expiry (`T-1`), while `t-1` means no expiry (`T0`).

On `Meta().Store`, `Item.NoReply` maps to `MetaSetOpts.Quiet`: the client sends `q` with an `mn` barrier and can reuse the connection after a successful exchange. Text `Store` with `Item.NoReply` sends `noreply` and discards the connection.

## Misses and conflicts

> [!IMPORTANT]
> Method errors report local rejection or execution failure (including transport, parse, and server faults). Ordinary protocol misses and conflicts live on `dst` (`MetaResult.Status` / `MetaResult.Err()`). `NF` is **not** the single-call method error.

Routed and pinned single operations (`Get`, `Set`, `Store`, `Delete`, `Arithmetic`, `Debug`, and `Noop`) check the handle and, for pinned calls, the configured target before checking an already-canceled context and validating command arguments. Local argument validation leaves a supplied destination unchanged. Once dispatch starts, a failed single request can clear the destination instead. `Debug` uses `MetaItemDebug`, whose `Err()` maps only the status; its execution failures are returned by the method.

Standalone `Noop(ctx, dst, flags)` requires a non-nil destination and sends `mn` to the first live node (or the explicit pin). Invalid flags, an already-canceled context on a usable handle, and handle/pin rejection leave an existing destination intact and do not send `mn`. Success sets `MetaStatusMN`. An explicit `Noop` in a batch instead annotates that wave's barrier; see [Batching](./batching.md#meta-batch).

## Recache and GetOrFill

```mermaid
sequenceDiagram
  participant App
  participant Meta
  participant Server
  participant Source
  App->>Meta: GetOrFill
  Meta->>Server: mg with N and optional R
  alt W flag and nonzero CAS
    Server-->>Meta: HD or VA with W and CAS
    Meta->>Source: fill callback
    Source-->>Meta: value, flags, TTL
    Meta->>Server: ms with the returned CAS
    Server-->>Meta: ms outcome
    Meta-->>App: dst holds the ms outcome
  else W flag but no usable CAS
    Server-->>Meta: mg outcome with W but no nonzero CAS
    Meta-->>App: ErrMalformedResponse; no fill callback
  else no W flag
    Server-->>Meta: mg outcome (for example VA or EN)
    Meta-->>App: dst holds the mg outcome
  end
```

The `W` flag (`dst.Item.Won`), not the `mg` status alone, selects the fill path. A win without a nonzero CAS returns `ErrMalformedResponse` without calling `fill`. Both routed and pinned calls send the CAS Set to the node that issued the CAS, never to a replacement node. A `fill` error leaves the Get outcome in `dst`. If `ms` completes, its protocol outcome (for example `HD`, `EX`, or `NS`) replaces the `mg` result in `dst`; only a successful Set (`HD`) also copies the loaded bytes into `dst.Item.Value`. Do not modify the callback buffer until `GetOrFill` returns.

```go
var res memcached.MetaResult
if err := client.Meta().GetOrFill(ctx, []byte("key"), func(_ context.Context, _ []byte) ([]byte, uint32, memcached.Exptime, error) {
	return []byte("fresh"), 0, memcached.ExptimeFromDuration(time.Minute), nil
}, &res, memcached.GetOrFillOpts{
	Vivify:  memcached.ExptimeFromDuration(30 * time.Second),
	Recache: 10 * time.Second,
}); err != nil {
	return err
}
switch err := res.Err(); {
case errors.Is(err, memcached.ErrExists):
	return err // CAS conflict: don't overwrite the winner
case err != nil:
	return err
case res.Status == memcached.MetaStatusHD:
	fmt.Printf("stored: %s\n", res.Item.Value)
case res.Item.RecacheBusy:
	fmt.Println("fill in progress")
case res.Status == memcached.MetaStatusVA:
	fmt.Printf("hit: %s\n", res.Item.Value)
}
```

Check `res.Item.RecacheBusy` (wire `Z`) separately: another caller is filling the item. It can be set even when `res.Err()` is nil, so don't treat a returned placeholder as a fresh value.

`GetOrFillOpts` defaults: zero `Vivify` is `ExptimeNever` (wire `N0` — create-on-miss until eviction); zero `Recache` omits `R`; nil `TTL` omits TTL refresh. GetOrFill always sends `N`; pick a finite TTL with `ExptimeFromDuration`/`ExptimeFromTime` instead of “never”. There is no flag to turn vivify off.

Manual path: use `MetaGetOpts.Vivify` / `MetaGetOpts.Recache` and request the CAS echo. On `res.Item.Won` with a nonzero CAS, use it as `MetaSetOpts.CompareCAS` on the same node.

## Quiet multi helpers

A zero `MetaGetOpts.Return` requests the value (`v`) in single, multi, batch and deferred gets, routed or pinned. Set `Return: memcached.MetaGetReturn{NoValue: true}` for a header-only request. Requesting only CAS omits the body too. Setting both `Value` and `NoValue` is invalid. To get both CAS and the body:

```go
opts := memcached.MetaGetValue() // v
opts.Return.CAS = true          // also c
```

Use `MetaGetItem()` for value, CAS, flags and TTL (`v`, `c`, `f`, `t`).

`GetMulti` / `StoreMulti` / `DeleteMulti` use Meta batch waves. Eligible value gets can run quiet; mutations are sent without `q` so each returns a status (`StoreMulti` ignores `Item.NoReply`). On both routed and pinned helpers, `dst` must match the input length. Local validation errors leave it unchanged. The method reports local or execution failures; ordinary protocol outcomes live on each `dst` slot. `DeleteMulti` with `DeleteMissModeStrict` also joins protocol misses into the method error, but does not join slot execution causes a second time.

> [!WARNING]
> `DeleteMulti` requires an explicit `DeleteMissMode` (`DeleteMissModeIgnore` or `DeleteMissModeStrict`). The zero value is **invalid**.

Even with empty input, routed multi helpers require a nonempty routing snapshot before checking the context; pinned helpers resolve their configured target first. An empty slice is not a way to bypass these checks. For mixed quiet batches and opaque multiplexing, see [Batching](./batching.md).

## Deferred

`Meta().Deferred(ctx)` enqueues Get/Set/Store/Delete/Arithmetic plus an optional Batch-barrier `Noop`, then commits **once** via `Commit` or the first waiter. Deferred uses the same wire rules as `Meta().Batch`: eligible value gets can run quiet, and mutations are sent without `q` so their statuses come back. Keys/bodies/Opaque/Extra are copied at enqueue so buffers may be reused. Waiter errors report Commit failure (including local rejection); protocol miss/conflict lives on `MetaResult` (`Status` / `Err()`), same as `Meta().Get`. Every enqueue method returns just a waiter. An unsupported `Item.Mode` returns a waiter that reports the error without enqueuing or committing anything.

> [!NOTE]
> `Commit` flushes the deferred meta wave. It is **not** Admin `FlushAll` (`flush_all`). On Commit failure, waiters do not return per-slot outcomes (unlike `Meta().Batch` partial success).

```go
d := client.Meta().Deferred(ctx)
waitA := d.Get([]byte("a"), memcached.MetaGetOpts{Return: memcached.MetaGetReturn{Value: true}})
waitB := d.Set([]byte("b"), []byte("v"), memcached.MetaSetOpts{})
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
if err != nil {
	return err
}
if err := resB.Err(); err != nil {
	return err
}
_ = resA.Item.Value
```

> [!TIP]
> Prefer enqueueing **all** ops, then `Commit` once. Calling a waiter early commits the ops already queued. Even a failed `Commit` (including `ErrClosed`) finalizes the batch. Later enqueues are rejected: their waiters return an error matching `ErrInvalidArgument`. For reusable plans, use `Prepare` ([Batching](./batching.md)).

`On(server).Meta().Deferred` pins the batch to one node.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

