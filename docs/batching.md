# Batching

← [Docs](./README.md)

Fewer round-trips and leased connections. Pick the tool that matches concurrency and quiet needs.

- [Which tool](#which-tool)
- [Text Pipeline](#text-pipeline)
- [Prepared batches](#prepared-batches)
- [Meta Batch](#meta-batch)
- [Session and SessionPool](#session-and-sessionpool)
- [SharedStreams](#sharedstreams)

## Which tool

```mermaid
flowchart TB
  Q[Batching cache operations?]
  Q -->|quiet eligible gets| MetaPipe[Meta Batch or Prepare]
  Q -->|mixed text operations| TextPipe[Client Pipeline]
  Reuse[Same shape many times?]
  Reuse -->|yes| Prepared[Text or Meta Prepare]
  Lease[Exclusive connection sequential ops?]
  Lease -->|one| Session[Client Session]
  Lease -->|many parallel| SessPool[SessionPool]
  Hot[Hot meta mux write-while-read?]
  Hot -->|yes| Shared[Pool SharedStreams]
```

## Text Pipeline

Write-then-read batch for mixed mutations and retrievals. Optional `PipelineResult` destinations retain each op's outcome. Protocol errors on Done ops use the **same method-error channel** as text single-ops (`Run` may `errors.Join` them) — not Meta dual-channel on `dst`.

> [!WARNING]
> `NoReply` / `noreply` is **rejected** on text `Pipeline` and `Session`. Meta batches can use quiet gets, but they do not suppress mutation replies.

```mermaid
sequenceDiagram
  participant App
  participant Pipeline
  participant Server
  App->>Pipeline: Store Get
  App->>Pipeline: Run
  Pipeline->>Server: write all requests
  Server-->>Pipeline: read all responses
  Pipeline-->>App: per-op PipelineResult
```

```go
var stored, fetched memcached.PipelineResult
var got memcached.GetResult
if err := client.Pipeline().
	Store(memcached.Item{Key: []byte("k"), Value: []byte("v")}, &stored).
	Get([]byte("k"), &got, memcached.GetOpts{}, &fetched).
	Run(ctx); err != nil {
	return err
}
```

`Pipeline.Get` is single-key; `Pipeline.GetMulti` coalesces compatible retrievals per node within each wave, after applying `MaxWaveOps`. `Delete` / `Touch` match `Store` / `Get`: opts first, optional `result *PipelineResult` (pass `nil` when unused):

```go
if err := client.Pipeline().
	Touch([]byte("k"), memcached.ExptimeFromDuration(time.Minute), memcached.MutateOpts{}, nil).
	Delete([]byte("k"), memcached.MutateOpts{}, nil).
	Run(ctx); err != nil {
	return err
}
```

`Cluster.MaxWaveOps`, when positive, caps logical operations per node wave before wire coalescing. It applies to text and Meta batches, one-shot or prepared. Pooled execution ends its checkout or stream turn between waves; Session runs keep their lease.

Text `Pipeline.Run`, prepared runs, and Session batch runs share the per-op states: `PipelineStateInvalid` means local validation rejected the operation; `PipelineStateDone` means a complete, valid reply was read (including a protocol refusal); `PipelineStateUnknown` means the frame may have executed without a trustworthy reply; `PipelineStateNotExecuted` means no frame is known to have reached the server (for example, work skipped after a terminal failure). Read the cause on `PipelineResult.Err`. A retrieval that entered a wave can be cleared on failure; undispatched retrievals keep their old data. Early execution failure in a one-shot `Pipeline.Run` or an accepted `Session.Run` preserves queued validation errors in the returned error.

## Prepared batches

`Pipeline().…Prepare()` builds a reusable owned plan. `PreparedBatch.RunValues` borrows per-run storage values.

```go
batch, err := client.Pipeline().
	Store(memcached.Item{Key: []byte("a")}, nil).
	Store(memcached.Item{Key: []byte("b")}, nil).
	Prepare()
if err != nil {
	return err
}
defer batch.Close()
if err := batch.RunValues(ctx, [][]byte{[]byte("dynamic-a"), []byte("dynamic-b")}); err != nil {
	return err
}
```

Text prepared runs (including `Session.RunPrepared` and `Session.RunPreparedValues`) write an `Incr`/`Decr` counter destination only on a successful arithmetic reply. A miss, failure, or skipped operation leaves the previous number intact; check the current `PipelineResult` before using it. After a run passes the handle checks, cancellation or invalid replacement values can mark text `PipelineResult` slots `PipelineStateNotExecuted` without overwriting the retrieval or counter destinations.

Meta equivalent: `Meta().Prepare` or `On(server).Meta().Prepare` → `PreparedMetaBatch`. `RunValues` supplies replacement Set bodies in enqueue order. Meta preparation and run preflight leave `dst` unchanged on rejection rather than writing failure statuses. The runner uses the destination's current reusable buffers, including any grown or replaced since preparation or a previous run.

## Meta Batch

`Meta().Batch` and `On(server).Meta().Batch` take `(ctx, ops, dst)` and correlate replies by opaque token. The client adds one trailing `mn` barrier per node wave. An explicit `MetaOp.Noop` supplies that barrier's flags regardless of its position in the wave; the slot succeeds only on an observed `MN`. Observer name: `OpMetaBatch` (`"meta_batch"`).

Batch and prepared Meta runs use `q` for gets that request a value without a CAS comparison. Silence for an eligible get means `MetaStatusEN` (miss) only after the `MN` barrier. Set, Delete, and Arithmetic are sent without `q` so each returns its status and any requested echoes.

```go
ops := []memcached.MetaOp{
	{Key: []byte("a"), Get: &memcached.MetaGetOpts{Return: memcached.MetaGetReturn{Value: true}}},
	{Key: []byte("b"), Set: &memcached.MetaSetOpts{}, Body: []byte("v")},
}
got := make([]memcached.MetaResult, len(ops))
if err := client.Meta().Batch(ctx, ops, got); err != nil {
	return err
}
if err := got[0].Err(); err != nil && !errors.Is(err, memcached.ErrNotFound) {
	return err // import "errors"; a Get miss does not mean the Set failed
}
if err := got[1].Err(); err != nil {
	return err
}
```

One-shot and prepared Meta batches validate all groups and waves before sending anything or resetting `dst`: opaque tokens must not collide within a wave, and at most one explicit `Noop` may annotate a wave. A violation (including in a later node or wave) is `ErrInvalidArgument` and leaves `dst` unchanged. Prepared runs revalidate wave grouping when routes change. A nonempty wave on UDP is different: execution rejects it without I/O, marking its slots `MetaStatusNotExecuted` with `ErrNotSupported`.

Once execution starts, completed waves stay populated. A failed wave can leave `MetaStatusUnknown` with a cause; later waves skipped on that node are `MetaStatusNotExecuted` with a cause. Check the method error and `MetaResult.Err()` for current results, not `Status.Err()` alone. See [Errors](./errors.md#partial-success) for which replies survive a failure.

`Meta().Deferred` / `On().Meta().Deferred` enqueue Get/Set/Store/Delete/Arithmetic and optional `Noop` barriers, then `Commit` once (or call a waiter, which commits immediately and prevents further enqueues). As in `Meta().Batch`, eligible value gets can run quiet, but mutations are sent without `q` so their statuses come back.

> [!NOTE]
> Deferred `Commit` is **not** the same as Meta `Batch` partial success. Deferred waiters return Commit failures without per-slot outcomes; Batch can return a non-nil method error while some `dst` slots remain populated — see [Errors](./errors.md#partial-success).

## Session and SessionPool

`Client.Session(ctx, key)` leases one routed stream connection for sequential work. Not concurrent — close when done. `Session.Run` applies `MaxWaveOps` on the held connection; `RunPrepared` and `RunPreparedValues` use the cached waves for a same-client batch that stays on the leased node. A prepared builder or a builder belonging to another client is rejected by `Session.Run` without consuming its queue. A preflight cancellation or cancellation between waves need not invalidate a healthy lease; interruption during I/O can close it.

> [!CAUTION]
> `Client.Close` aborts in-flight Session I/O even with `TimeoutNone`, and new Session operations return `ErrClosed`. Callers still own and must close Sessions / SessionPools.

```go
session, err := client.Session(ctx, []byte("k"))
if err != nil {
	return err
}
defer session.Close()
if err := session.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")}); err != nil {
	return err
}
```

`Client.SessionPool(ctx, key, size)` supplies a fixed number of parallel Session leases (`pool.Do`) on the node chosen at create time; `pool.Server()` returns that node. Membership remaps do not move the pool. For a pin without a routing key, use `client.On(server).Session(ctx)` / `SessionPool(ctx, size)`. A pin must be configured and usable for a lease: Session constructors reject UDP and apply routing's ejection policy, including its single-node and all-quarantined fallbacks. A pin skips key routing only when selecting the lease; later commands still validate their keys and require them to route to the leased node.

The pool size must be positive and fit the per-node classic checkout budget: effective `Pool.MaxOpen` minus the effective `Pool.SharedStreams` limit, even if no shared streams are currently connected. Leases remain checked out between `Do` calls. At full classic capacity, a callback must not request another classic checkout on that node; leave headroom and use a deadline if it needs one.

## SharedStreams

`Pool.SharedStreams > 0` enables up to `min(SharedStreams, MaxOpen - 1)` hot streams per node (using the effective `MaxOpen`): meta opaque mux with write-while-read (capped by `MaxInFlightWrites`); text single-ops coalesce after meta drain. Session still uses classic pool checkout. Zero keeps classic checkout only. `Client.Close` aborts SharedStreams in-flight work with `ErrClosed`.

```go
cfg := memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
	Pool: memcached.Pool{
		SharedStreams:     2,
		MaxInFlightWrites: 64,
	},
}
```

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
