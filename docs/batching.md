# Batching

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/batching.md)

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
  Q[Need quiet noreply?]
  Q -->|yes| MetaPipe[Meta Batch or Prepare]
  Q -->|no mixed Store Get| TextPipe[Client Pipeline]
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
> NoReply / `noreply` is **rejected** on text `Pipeline` and `Session`. Use `Meta().Batch` for quiet batches.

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
err := client.Pipeline().
	Store(memcached.Item{Key: []byte("k"), Value: []byte("v")}, &stored).
	Get([]byte("k"), &got, memcached.GetOpts{}, &fetched).
	Run(ctx)
```

`Pipeline.Get` is single-key; `Pipeline.GetMulti` coalesces multi-key retrievals. `Delete` / `Touch` match `Store` / `Get`: opts first, optional `result *PipelineResult` (pass `nil` when unused):

```go
_ = client.Pipeline().
	Delete([]byte("k"), memcached.MutateOpts{}, nil).
	Touch([]byte("k"), memcached.Relative(time.Minute), memcached.MutateOpts{}, nil).
	Run(ctx)
```

`Cluster.MaxWaveOps`, when positive, caps logical operations per node wave before wire coalescing. It applies to text and Meta batches, one-shot or prepared. Pooled execution ends its checkout or stream turn between waves; Session runs keep their lease.

Text `Pipeline.Run`, prepared runs, and Session batch runs share the per-op states: completed replies stay `PipelineDone` (including protocol refusals); an in-flight op without a reliable result can be `PipelineUnknown`; work skipped after a terminal failure is `PipelineNotExecuted`. Read the cause on `PipelineResult.Err`. A retrieval that entered a wave can be cleared on failure; undispatched retrievals keep their old data. Early execution failure in a one-shot `Pipeline.Run` or an accepted `Session.Run` preserves queued validation errors in the returned error.

## Prepared batches

`Pipeline().…Prepare()` builds a reusable owned plan. `PreparedBatch.RunValues` borrows per-run storage values.

```go
batch, err := client.Pipeline().
	Store(memcached.Item{Key: []byte("a")}, nil).
	Store(memcached.Item{Key: []byte("b")}, nil).
	Prepare()
defer batch.Close()
err = batch.RunValues(ctx, [][]byte{[]byte("dynamic-a"), []byte("dynamic-b")})
```

Text prepared runs (including `Session.RunPrepared` and `Session.RunPreparedValues`) write an `Incr`/`Decr` counter destination only on a successful arithmetic reply. A miss, failure, or skipped operation leaves the previous number intact; check the current `PipelineResult` before using it. After a run passes the handle checks, cancellation or invalid replacement values can mark text `PipelineResult` slots `PipelineNotExecuted` without overwriting the retrieval or counter destinations.

Meta equivalent: `Meta().Prepare` or `On(server).Meta().Prepare` → `PreparedMetaBatch`. `RunValues` supplies replacement Set bodies in enqueue order. Meta preparation and run preflight leave `dst` unchanged on rejection rather than writing failure statuses. The runner uses the destination's current reusable buffers, including any grown or replaced since preparation or a previous run.

## Meta Batch

`Meta().Batch` and `On(server).Meta().Batch` take `(ctx, ops, dst)` and correlate replies by opaque token. The client adds one trailing `mn` barrier per node wave. An explicit `MetaOp.Noop` supplies that barrier's flags regardless of its position in the wave; the slot succeeds only on an observed `MN`. Observer name: `OpMetaBatch` (`"meta_batch"`).

```go
ops := []memcached.MetaOp{
	{Key: []byte("a"), Get: &memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}}},
	{Key: []byte("b"), Set: &memcached.MetaSet{}, Body: []byte("v")},
}
got := make([]memcached.MetaResult, len(ops))
err := client.Meta().Batch(ctx, ops, got)
```

One-shot and prepared Meta batches validate all groups and waves before sending anything or resetting `dst`: opaque tokens must not collide within a wave, and at most one explicit `Noop` may annotate a wave. A violation (including in a later node or wave) is `ErrInvalidArgument` and leaves `dst` unchanged. Prepared runs revalidate wave grouping when routes change. A nonempty wave on UDP is different: execution rejects it without I/O, marking its slots `MetaStatusNotExecuted` with `ErrNotSupported`.

Once execution starts, completed waves stay populated. A failed wave can leave `MetaStatusUnknown` with a cause; later waves skipped on that node are `MetaStatusNotExecuted` with a cause. Check the method error and `MetaResult.Err()` for current results, not `Status.Err()` alone. See [Errors](./errors.md#partial-success) for which replies survive a failure.

`Meta().Deferred` / `On().Meta().Deferred` enqueue Get/Set/Store/Delete/Arithmetic and optional `Noop` barriers, then `Commit` once. As in `Meta().Batch`, eligible value gets can run quiet, but mutations are sent without `q` so their statuses come back.

> [!NOTE]
> Deferred `Commit` is **not** the same as Meta `Batch` partial success. Deferred waiters return Commit failures without per-slot outcomes; Batch can return a non-nil method error while some `dst` slots remain populated — see [Errors](./errors.md#partial-success).

## Session and SessionPool

`Client.Session(ctx, key)` leases one routed stream connection for sequential work. Not concurrent — close when done. `Session.Run` applies `MaxWaveOps` on the held connection; `RunPrepared` and `RunPreparedValues` use the cached waves for a same-client batch that stays on the leased node. A prepared builder or a builder belonging to another client is rejected by `Session.Run` without consuming its queue. A preflight cancellation or cancellation between waves need not invalidate a healthy lease; interruption during I/O can close it.

> [!CAUTION]
> `Client.Close` aborts in-flight Session I/O even with `TimeoutNone`, and new Session operations return `ErrClosed`. Callers still own and must close Sessions / SessionPools.

```go
session, err := client.Session(ctx, []byte("k"))
defer session.Close()
err = session.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")})
// Single-get on the lease:
// err = session.Get(ctx, []byte("k"), &got, memcached.GetOpts{})
// Multi-get on the lease (all keys must route to this node):
// err = session.GetMulti(ctx, keys, dst, memcached.GetOpts{})
// Or run a text Pipeline that stays on-node: session.Run(ctx, pipeline)
```

`Client.SessionPool(ctx, key, size)` supplies a fixed number of parallel Session leases (`pool.Do`) on the node chosen at create time; `pool.Server()` returns that node. Membership remaps do not move the pool. For a pin without a routing key, use `client.On(server).Session(ctx)` / `SessionPool(ctx, size)`. A pin must be configured and usable for a lease: Session constructors reject UDP and apply routing's ejection policy, including its single-node and all-quarantined fallbacks.

## SharedStreams

`Pool.SharedStreams > 0` enables N hot streams per node: meta opaque mux with write-while-read (capped by `MaxInFlightWrites`); text single-ops coalesce after meta drain. Session still uses classic pool checkout. Zero keeps classic checkout only. `Client.Close` aborts SharedStreams in-flight work with `ErrClosed`.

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
