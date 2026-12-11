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

`Cluster.MaxWaveOps` chunks large batches into waves for both text `Pipeline` and Meta `Batch` so MaxOpen waiters can progress.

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

Meta equivalent: `Meta().Prepare` → `PreparedMetaBatch`.

## Meta Batch

Quiet meta stays on `Meta().Batch` (opaque multiplexing): one-shot `(ctx, ops, dst)` rather than the text builder shape. Pair quiet ops with `mn` as required by the protocol. Observer name: `OpMetaBatch` (`"meta_batch"`).

```go
ops := []memcached.MetaOp{
	{Key: []byte("a"), Get: &memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}}},
	{Key: []byte("b"), Set: &memcached.MetaSet{}, Body: []byte("v")},
}
got := make([]memcached.MetaResult, len(ops))
err := client.Meta().Batch(ctx, ops, got)
```

`Meta().Deferred` / `On().Meta().Deferred` enqueue Get/Set/Store/Delete/Arithmetic, then `Commit` once. As in `Meta().Batch`, eligible value gets can run quiet, but mutations are sent without `q` so their statuses come back.

> [!NOTE]
> Deferred `Commit` is **not** the same as Meta `Batch` partial success. Deferred waiters see Commit/transport only; Batch can return a non-nil method error while some `dst` slots remain populated — see [Errors](./errors.md#partial-success).

## Session and SessionPool

`Client.Session(ctx, key)` leases one routed connection for sequential work. Not concurrent — close when done.

> [!CAUTION]
> After `Client.Close`, **new** Session ops return `ErrClosed`. In-flight Session I/O with `TimeoutNone` and an uncancellable context is **not** aborted. Callers still own and must close Sessions / SessionPools.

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

`Client.SessionPool(ctx, key, size)` supplies a fixed number of parallel Session leases (`pool.Do`) on the node chosen at create time; `pool.Server()` returns that node. Membership remaps do not move the pool. For a pin without a routing key, use `client.On(server).Session(ctx)` / `SessionPool(ctx, size)`.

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
