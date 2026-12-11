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
  Q[需要批量执行缓存操作？]
  Q -->|符合条件的 quiet Get| MetaPipe[Meta Batch 或 Prepare]
  Q -->|混合文本操作| TextPipe[Client Pipeline]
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
> 文本 `Pipeline` 与 `Session` **拒绝** `NoReply` / `noreply`。Meta 批处理可以对 Get 使用 quiet 模式，但不会抑制修改操作的回复。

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

`Pipeline.Get` 为单键；`Pipeline.GetMulti` 合并多键检索。`Delete` / `Touch` 与 `Store` / `Get` 同形：先 opts，可选 `result *PipelineResult`（不用时传 `nil`）：

```go
if err := client.Pipeline().
	Touch([]byte("k"), memcached.Relative(time.Minute), memcached.MutateOpts{}, nil).
	Delete([]byte("k"), memcached.MutateOpts{}, nil).
	Run(ctx); err != nil {
	return err
}
```

`Cluster.MaxWaveOps` 为正值时，限制每个节点波次在合并线上请求前的逻辑操作数，适用于一次性和 prepared 的 text、Meta 批处理。使用连接池时，每个波次结束后归还连接或让出共享流本次执行机会；Session 则保留租约。

Text `Pipeline.Run`、prepared 运行和 Session 批处理共享逐项状态：`PipelineInvalid` 表示操作未通过本地校验；`PipelineDone` 表示收到完整有效的回复（包括协议拒绝）；`PipelineUnknown` 表示命令可能已执行，但没有可靠回复；`PipelineNotExecuted` 表示没有证据表明命令已到达服务端（例如因终止性错误而跳过）。通过 `PipelineResult.Err` 查看原因。已进入波次的读取可能在失败时清空，未分发的读取则保留旧数据。一次性 `Pipeline.Run` 或已接受该构建器的 `Session.Run` 提前执行失败时，返回的错误还会保留入队阶段的校验错误。

## Prepared batches

`Pipeline().…Prepare()` 构建可复用的自有计划。`PreparedBatch.RunValues` 按次借用每次运行的存储值。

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

Text prepared 运行（包括 `Session.RunPrepared` 和 `Session.RunPreparedValues`）仅在算术回复成功时写入 `Incr`/`Decr` 的计数目标。未命中、失败或跳过都保留原数值，使用前请检查本次的 `PipelineResult`。运行通过句柄检查后，上下文取消或替换值无效可能将 text `PipelineResult` 槽位标为 `PipelineNotExecuted`，但不会覆盖读取或计数目标。

Meta 对应接口：`Meta().Prepare` 或 `On(server).Meta().Prepare` → `PreparedMetaBatch`。`RunValues` 按入队顺序提供替换用的 Set 正文。Meta 准备和运行预检拒绝时保留 `dst`，不写入失败状态。运行使用目标当前的可复用缓冲区，包括准备或上次运行后扩容或替换的缓冲区。

## Meta Batch

`Meta().Batch` 和 `On(server).Meta().Batch` 接收 `(ctx, ops, dst)`，通过 opaque token 匹配回复。客户端在每个节点波次末尾添加一个 `mn` 屏障。显式 `MetaOp.Noop` 无论在波次中的位置如何，都为该屏障提供标志；只有实际收到 `MN`，该槽位才算成功。观察名：`OpMetaBatch`（`"meta_batch"`）。

一次性和预编译的 Meta 批处理只对请求值且不比较 CAS 的 Get 使用 `q`。对这类 Get，只有收到 `MN` 屏障回复后，未收到单独回复才表示 `MetaStatusEN`（未命中）。Set、Delete 和 Arithmetic 不发送 `q`，以便逐项返回状态及请求的回显。

```go
ops := []memcached.MetaOp{
	{Key: []byte("a"), Get: &memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}}},
	{Key: []byte("b"), Set: &memcached.MetaSet{}, Body: []byte("v")},
}
got := make([]memcached.MetaResult, len(ops))
if err := client.Meta().Batch(ctx, ops, got); err != nil {
	return err
}
if err := got[0].Err(); err != nil && !errors.Is(err, memcached.ErrNotFound) {
	return err // 导入 "errors"；Get 未命中不代表 Set 失败
}
if err := got[1].Err(); err != nil {
	return err
}
```

一次性和 prepared Meta 批处理在发送任何命令或重置 `dst` 前会校验所有分组和波次：同一波次内 opaque token 不得冲突，且最多有一个显式 `Noop` 为屏障提供标志。即使冲突出现在后续节点或波次，也会返回 `ErrInvalidArgument`，并保留 `dst`。路由变化后，prepared 运行会重新校验波次分组。UDP 上的非空波次不同：执行时拒绝该波次，不进行 I/O，但会将其槽位标为 `MetaStatusNotExecuted`，原因为 `ErrNotSupported`。

开始执行后，已完成波次的结果仍保留。失败波次可能留下带原因的 `MetaStatusUnknown`；同一节点上后续跳过的波次标为 `MetaStatusNotExecuted`，也带有原因。请检查方法 error 和本次结果的 `MetaResult.Err()`，不要只看 `Status.Err()`。哪些回复能在失败后保留，见[错误](./errors.md#partial-success)。

`Meta().Deferred` / `On().Meta().Deferred` 将 Get/Set/Store/Delete/Arithmetic 及可选的 `Noop` 屏障入队后调用一次 `Commit`（也可调用 waiter，它会立即提交并阻止后续入队）。与 `Meta().Batch` 一样，符合条件的取值操作可使用 quiet 模式；修改操作不发送 `q`，以便获取返回状态。

> [!NOTE]
> Deferred `Commit` **不是** Meta `Batch` 的部分成功。Deferred waiter 返回 Commit 失败，不返回槽位结果；Batch 可在方法 error 非 nil 时仍保留部分已填充 `dst` 槽位——见 [错误](./errors.md#partial-success)。

## Session and SessionPool

`Client.Session(ctx, key)` 租用单条已路由的流式连接用于顺序操作。不可并发，用毕须关闭。`Session.Run` 在租用的连接上应用 `MaxWaveOps`；`RunPrepared` 和 `RunPreparedValues` 在同一客户端、且批处理只涉及租用节点时复用缓存的波次。`Session.Run` 拒绝已 Prepare 或属于其他客户端的构建器，且不消耗其队列。预检或波次之间取消不一定使健康的租约失效；I/O 中断则可能关闭租约。

> [!CAUTION]
> 即使使用 `TimeoutNone`，`Client.Close` 也会中止进行中的 Session I/O；新的 Session 操作返回 `ErrClosed`。调用方仍负责关闭 Session / SessionPool。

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

`Client.SessionPool(ctx, key, size)` 提供固定数量的并行 Session 租用（`pool.Do`），绑定创建时选中的节点；`pool.Server()` 返回该节点。成员变更不会移动已有的池。不使用路由键时，可用 `client.On(server).Session(ctx)` / `SessionPool(ctx, size)` 固定节点。该节点必须已配置且可租用：Session 构造函数拒绝 UDP，并遵循路由的节点隔离规则，包括单节点和所有节点均被隔离时的回退行为。显式固定节点只在选择租约时跳过键路由；后续命令仍会校验键，并要求键路由到租用的节点。

池大小必须为正，并且不能超过该节点普通连接池的可借用额度：生效的 `Pool.MaxOpen` 减去生效的 `Pool.SharedStreams` 上限，即使当前没有共享流连接也一样。两次 `Do` 调用之间仍持有这些连接。若用尽普通连接额度，回调不得再从该节点借用普通连接；若需要额外借用，请预留额度并设置截止时间。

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

