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
> Quiet / `noreply` is **rejected** on text `Pipeline` and `Session`. Use `Meta().Batch` for quiet batches.

```mermaid
sequenceDiagram
  participant App
  participant Pipeline
  participant Server
  App->>Pipeline: Store GetOne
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
	GetOne([]byte("k"), &got, memcached.GetOpts{}, &fetched).
	Run(ctx)
```

`Cluster.MaxPipelineOps` chunks large batches into waves for both text `Pipeline` and Meta `Batch` so MaxOpen waiters can progress.

## Prepared batches

`Pipeline().…Prepare()` builds a reusable owned plan. `PreparedBatch.RunValues` borrows per-run storage values.

```go
batch, err := client.Pipeline().
	Store(memcached.Item{Key: []byte("a")}).
	Store(memcached.Item{Key: []byte("b")}).
	Prepare()
defer batch.Close()
err = batch.RunValues(ctx, [][]byte{[]byte("dynamic-a"), []byte("dynamic-b")})
```

Meta equivalent: `Meta().Prepare` → `PreparedMetaBatch`.

## Meta Batch

Quiet meta stays on `Meta().Batch` (opaque multiplexing): one-shot `(ctx, ops, dst)` rather than the text builder shape. Pair quiet ops with `mn` as required by the protocol.

```go
ops := []memcached.MetaOp{
	{Key: []byte("a"), Get: &memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}}},
	{Key: []byte("b"), Set: &memcached.MetaSet{}, Body: []byte("v")},
}
got := make([]memcached.MetaResult, len(ops))
err := client.Meta().Batch(ctx, ops, got)
```

`Meta().Deferred` / `On().Meta().Deferred` enqueue quiet Get/Set/Store/Delete/Arithmetic then `Commit` once.

## Session and SessionPool

`Client.Session(ctx, key)` leases one routed connection for sequential work. Not concurrent — close when done.

> [!CAUTION]
> `Client.Close` does not abort checked-out Sessions that use `TimeoutNone` with an uncancellable context. Callers still own and must close Sessions.

```go
session, err := client.Session(ctx, []byte("k"))
defer session.Close()
err = session.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")})
// Multi-get on the lease (all keys must route to this node):
// err = session.Get(ctx, keys, dst, memcached.GetOpts{})
// Or run a text Pipeline that stays on-node: session.Run(ctx, pipeline)
```

`Client.SessionPool(ctx, key, size)` supplies a fixed number of parallel Session leases (`pool.Do`).

## SharedStreams

`Pool.SharedStreams > 0` enables N hot streams per node: meta opaque mux with write-while-read (capped by `MaxInFlightWrites`); text single-ops coalesce after meta drain. Session still uses classic pool checkout. Zero keeps classic checkout only.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md) · [Limitations](./limitations.md)

