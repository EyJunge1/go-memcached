# 批处理

← [文档](./README.md) · [🇬🇧](../batching.md) | **🇨🇳**

减少往返次数并租用连接。按并发与 quiet 需求选择工具。

- [选哪种工具](#which-tool)
- [Text Pipeline](#text-pipeline)
- [Prepared 批处理](#prepared-batches)
- [Meta Batch](#meta-batch)
- [Session 与 SessionPool](#session-and-sessionpool)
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

先写后读的批处理，可混合变更与读取。可选 `PipelineResult` 目标保留各操作结果。Done 上的协议错误与 text 单键操作使用**同一方法 error 通道**（`Run` 可 `errors.Join`）——不是 Meta 的 `dst` 双通道。

> [!WARNING]
> text `Pipeline` 与 `Session` **拒绝** NoReply / `noreply`。quiet 批处理请用 `Meta().Batch`。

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

`Pipeline.Get` 为单键；`Pipeline.GetMulti` 合并多键检索。`Delete` / `Touch` 与 `Store` / `Get` 同形：先 opts，可选 `result *PipelineResult`（不用时传 `nil`）：

```go
_ = client.Pipeline().
	Delete([]byte("k"), memcached.MutateOpts{}, nil).
	Touch([]byte("k"), memcached.Relative(time.Minute), memcached.MutateOpts{}, nil).
	Run(ctx)
```

`Cluster.MaxWaveOps` 将 text `Pipeline` 与 Meta `Batch` 的大批切分为波次，以便 MaxOpen 等待者能推进。

## Prepared batches

`Pipeline().…Prepare()` 构建可复用的自有计划。`PreparedBatch.RunValues` 按次借用每次运行的存储值。

```go
batch, err := client.Pipeline().
	Store(memcached.Item{Key: []byte("a")}, nil).
	Store(memcached.Item{Key: []byte("b")}, nil).
	Prepare()
defer batch.Close()
err = batch.RunValues(ctx, [][]byte{[]byte("dynamic-a"), []byte("dynamic-b")})
```

Meta 等价物：`Meta().Prepare` → `PreparedMetaBatch`。

## Meta Batch

quiet meta 保留在 `Meta().Batch`（opaque 多路复用）：一次性 `(ctx, ops, dst)`，而非 text builder 形态。按协议要求将 quiet 操作与 `mn` 配对。观察名：`OpMetaBatch`（`"meta_batch"`）。

```go
ops := []memcached.MetaOp{
	{Key: []byte("a"), Get: &memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}}},
	{Key: []byte("b"), Set: &memcached.MetaSet{}, Body: []byte("v")},
}
got := make([]memcached.MetaResult, len(ops))
err := client.Meta().Batch(ctx, ops, got)
```

`Meta().Deferred` / `On().Meta().Deferred` 将 Get/Set/Store/Delete/Arithmetic 入队后调用一次 `Commit`。与 `Meta().Batch` 一样，符合条件的取值操作可使用 quiet 模式；修改操作不发送 `q`，以便获取返回状态。

> [!NOTE]
> Deferred `Commit` **不是** Meta `Batch` 的部分成功。Deferred waiter 仅见 Commit/传输；Batch 可在方法 error 非 nil 时仍保留部分已填充 `dst` 槽位——见 [错误](./errors.md#partial-success)。

## Session and SessionPool

`Client.Session(ctx, key)` 租用单条已路由连接用于顺序操作。不可并发——用毕须关闭。

> [!CAUTION]
> `Client.Close` 之后，**新** Session 操作返回 `ErrClosed`。使用 `TimeoutNone` 且不可取消 context 的**在途** Session I/O **不会**被中止。调用方仍须拥有并关闭 Session / SessionPool。

```go
session, err := client.Session(ctx, []byte("k"))
defer session.Close()
err = session.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")})
// 租约上的单键 Get：
// err = session.Get(ctx, []byte("k"), &got, memcached.GetOpts{})
// 租约上的多键 Get（全部键须路由到本节点）：
// err = session.GetMulti(ctx, keys, dst, memcached.GetOpts{})
// 或在本节点运行 text Pipeline：session.Run(ctx, pipeline)
```

`Client.SessionPool(ctx, key, size)` 提供固定数量的并行 Session 租用（`pool.Do`），绑定创建 时选中的节点；`pool.Server()` 返回该节点。Membership-Remap 不会移动已有 Pool。无路由 key 的 pin 请用 `client.On(server).Session(ctx)` / `SessionPool(ctx, size)`。

## SharedStreams

`Pool.SharedStreams > 0` 为每节点启用 N 条热流：meta opaque mux 边读边写（由 `MaxInFlightWrites` 封顶）；meta 排空后 text 单操作合并。Session 仍使用经典池检出。零值仅保留经典检出。`Client.Close` 以 `ErrClosed` 中止 SharedStreams 在途工作。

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
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

