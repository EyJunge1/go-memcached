# 错误

← [文档](./README.md) · [🇬🇧](../errors.md) | **🇨🇳**

如何区分传输失败与缓存未命中，以及 `Close` 实际会停止什么。

> [!IMPORTANT]
> **结果取决于命令。** Text Get 未命中使用 `Found == false`。Text CAS、Delete、Incr、Decr、Touch 未命中是方法 `ErrNotFound`。Meta EN/NF 通过 `Status.Err()` 映射到同一 sentinel。

- [结果矩阵](#outcome-matrix)
- [决策树](#decision-tree)
- [Sentinel 分类](#sentinel-taxonomy)
- [Text Get 未命中](#text-get-misses)
- [Text Delete / Incr / Decr / Touch](#text-delete--incr--decr--touch)
- [Meta 状态](#meta-statuses)
- [GetOrFill](#getorfill)
- [errors.Is](#errorsis)
- [部分成功](#partial-success)
- [Close](#close)

## Outcome matrix

| 调用 | 缓存未命中 / 协议拒绝 | 方法 `error` |
| --- | --- | --- |
| Text `Get` / `GetMulti` / `Session.Get` / `Session.GetMulti` / `NodeClient.Get*` | `Found == false`，`err == nil` | 传输 / 解析 / 参数 |
| Text `Delete` / `Incr` / `Decr` / `Touch` / `Store` CAS（Client / Node / Session） | `errors.Is(err, ErrNotFound)` | 同一通道 |
| Text `Store`（add/replace/cas/…） | 通过 `errors.Is` 检查 `ErrNotStored` / `ErrExists` / `ErrNotFound` | 同一通道 |
| Text `NoReply`（支持该选项的 `Store`/`Delete`/`Touch`） | 协议未命中 / EXISTS / NOT_STORED **不可见** | 本地拒绝、I/O 失败或检测到的协议故障 |
| Text `Pipeline.Get` / `GetMulti` | `Found == false`；`State == PipelineDone` 时 `PipelineResult.Err == nil` | `Run` 可合并其他操作的错误 |
| Text `Pipeline` 变更 | 协议拒绝可记录在 `PipelineResult.Err`（字段，`State == PipelineDone`） | `Run` 可 `errors.Join` 同一通道 |
| Text `PreparedBatch` / `RunValues` | 同 Pipeline | 同 Pipeline |
| Meta 单操作 / `GetMulti` / `StoreMulti`（路由或固定节点） | 目标中的 `Status` / `Err()` | 本地拒绝或执行失败 |
| `DeleteMulti` + `DeleteMissIgnore` | 未命中仅在 `dst` | 本地拒绝或执行失败 |
| `DeleteMulti` + `DeleteMissStrict` | 未命中在 `dst` **且**合并到方法 error | 本地拒绝、执行失败或合并的未命中 |
| Meta `Batch` / `PreparedMetaBatch` 的运行 | 协议结果在 `dst` | 本地拒绝或执行失败（`Prepare` 本身只构建计划） |
| `MetaDeferred` waiter | 提交成功后，协议结果在 `MetaResult` | Commit 失败 |

`MetaResult.Err()` 是**方法**：槽位有执行错误时返回其原因，否则返回 `Status.Err()`。`TransportErr()` 只返回槽位原因，可能是协议故障、取消或波次未执行的原因。Text `PipelineResult.Err` 是与 `Run` 同一错误通道上的**字段**，不同于 Meta 单独的协议状态通道。先检查方法 error：预检失败可能保留旧结果。若已部分执行，还应检查本次的槽位；判断成功请看命令预期的具体状态（`HD`、`VA`、`MN` 或 `ME`），不要只看 `Err() == nil`。

`DeleteMissStrict` 把**协议**未命中（`Status.Err()` → `ErrNotFound`）join 进方法 error，同时仍留在 `dst`。已包含在 batch 方法 error 中的槽位传输错误**不会**被二次 join。清空/未设置槽位（`Status == 0`）不会作为协议结果 join。

`MetaItemDebug.Err()` 只映射 `Status.Err()`（无槽位传输合并）。Debug 的传输/解析仍在方法 error 上。

## Decision tree

```mermaid
flowchart TB
  Call[调用返回] --> MethodErr{方法返回非 nil 错误？}
  MethodErr -->|是| Kind[区分本地拒绝、执行失败或方法级协议错误]
  Kind --> Partial{批处理或多节点执行已开始？}
  Partial -->|是| Inspect[检查逐项结果；复用的文本 GetMulti 槽位可能仍有旧值]
  Partial -->|否| Handle[处理方法错误]
  MethodErr -->|否| TextOrMeta{文本还是 Meta？}
  TextOrMeta -->|文本 Get / GetMulti| Found{Found？}
  Found -->|false| Miss[缓存未命中，不是错误]
  Found -->|true| Hit[使用 Value]
  TextOrMeta -->|Meta| DstErr{检查目标状态和错误}
  DstErr -->|EN 或 NF| MetaMiss[缓存未命中或键不存在]
  DstErr -->|EX 或 NS| Proto[冲突或未存储]
  DstErr -->|预期的成功状态| MetaHit[使用此命令返回的字段]
  DstErr -->|未设置或执行状态| Slot[检查槽位原因；不表示成功]
```

非 nil 的方法 error **不只是**“传输坏了”。它还可表示本地拒绝（如句柄已关闭、上下文已取消、参数无效）、Store 拒绝（`ErrNotStored` / `ErrExists` / `ErrNotFound`）、text Delete/Incr/Decr/Touch 未命中，以及 `DeleteMissStrict` join 的未命中。开始执行后，Meta `Batch` 可同时返回本次槽位结果和方法错误。文本 `GetMulti` 也可能返回部分结果，但出错时，复用目标中的已填充槽位不一定来自本次调用。

## Sentinel taxonomy

对 `errors.Is` 稳定（`%w` / `errors.Join` 保留身份）：

| 分组 | Sentinels | 调用方用途 |
| --- | --- | --- |
| 未命中 / 存储 | `ErrNotFound`, `ErrExists`, `ErrNotStored` | App 结果（text 变更 / Meta `Status.Err`） |
| Wire 故障 | `ErrClientError`, `ErrServerError`, `ErrNonexistentCommand`, `ErrCommandError` | 故障回复；`ErrServerError` 丢弃连接；client/command 错误通常保留连接 |
| Admin wire | `ErrBusy`, `ErrBadClass`, `ErrNoSpare`, `ErrNotFull`, `ErrUnsafe`, `ErrSame`, `ErrWatcherTooMany`, `ErrWatcherFailed`, `ErrMemlimitTooSmall`, `ErrMemlimitAdjustFailed`, `ErrNotStarted` | Ops 面 `errors.Is`（如 `ErrBusy` 重试） |
| 传输 / 生命周期 | `ErrTransport`, `ErrClosed`, `ErrDeadlineRequired` | I/O 包装根（`ErrTransport`）；`Close` 之后；无 deadline 的流式调用 |
| 校验 / 配置 | `ErrInvalidArgument`, `ErrInvalidKey`, `ErrInvalidValue`, `ErrInvalidAddress`, `ErrInvalidNetworkProtocol`, `ErrNotSupported`, `ErrMixedTransport`, `ErrInsecureTLS`, `ErrFlushAllNotAllowed`, `ErrAdminNotEnabled`, `ErrSetServersNotAllowed`, `ErrAdminTargetRequired`, `ErrMalformedResponse` | 参数、门控、解析 |

未分类的 dial/send/receive 失败包装 `ErrTransport`。协议 sentinel 不会再被双重包装为 transport。

## Text Get misses

`Get` / `GetMulti` / `Session.Get` / `Session.GetMulti` 在未命中时设置 `Found == false`。它们**不会**将 `ErrNotFound` 作为方法 error 返回。

## Text Delete / Incr / Decr / Touch

缺失键是方法 error：`errors.Is(err, memcached.ErrNotFound)`。`Store` 使用 `StoreCAS` 时，`NOT_FOUND` 返回同一 sentinel。

对于直接执行的 text `Store`、`Get`/`GetMulti`、`Delete`、`Touch` 和 `Incr`/`Decr`，`Client`、`NodeClient`、`Session` 共用上述结果规则。先检查句柄、固定节点（如适用）和 Session 租约，再检查传入的上下文；句柄可用时，已取消的上下文优先于命令参数校验。这些本地拒绝不会发送命令，也不会修改读取或计数目标。Session 还会拒绝适用操作的 `NoReply`，并要求键有效且路由到租用节点，即使用 `On(server).Session(ctx)` 打开也一样。此顺序仅适用于这些直接调用，不适用于 Admin、构建器或批处理执行。

## Meta statuses

方法 error 报告本地拒绝或执行失败（包括传输、解析及服务端故障回复）。普通协议结果（`HD`/`VA`/`EN`/`NF`/`NS`/`EX` 等）保留在目标中。`DeleteMulti` 使用 `DeleteMissStrict` 时还会把协议未命中合并到方法 error。`EN`（未命中/结束）和 `NF`（未找到）映射到 `ErrNotFound`，`NS`（未存储）映射到 `ErrNotStored`，`EX`（已存在/CAS 冲突）映射到 `ErrExists`。`HD`（无值正文）、`VA`（值）、`MN`（空操作/屏障）和 `ME`（调试）是各命令对应的成功回复。

`MetaStatusUnknown` 表示该槽位没有可靠结果，`MetaStatusNotExecuted` 表示该波次未分发。两者都不表示成功或协议未命中；`Status.Err()` 均返回 nil，应通过 `MetaResult.Err()` 查看槽位原因。

零值 `MetaStatus`（清空/未设置）从 `Status.Err()` / `MetaResult.Err()` 返回 `ErrMalformedResponse` — 不是命中。区分清空槽位与真正的畸形回复时，优先检查 `Status == 0`。

`Client.Stats`、`Version` 及其 `All` 变体都先检查客户端状态和传入的上下文，再校验参数；这些拒绝保留 `dst`。`All` 变体合并节点错误，按快照顺序返回成功回复；空快照返回 `ErrInvalidAddress` 和空结果。向 `Stats` 或 `StatsAll` 传入 `reset` 或 `sizes` 会返回 `ErrAdminNotEnabled`；请改用 `Admin().On().StatsReset` 或 `StatsSizes`。见[管理](./admin.md#stats-and-version)。

## GetOrFill

三条通道：

1. Get 前被本地拒绝 → 方法 error，`dst` 不变。Get 传输/解析失败 → 方法 error，`dst` 重置。
2. 未赢（`!Won`）→ 方法返回 `nil`，Get 状态保留在 `dst`。赢得回填资格但没有非零 CAS → `ErrMalformedResponse`，不调用 `fill`。
3. `fill` 失败或 Set 开始前被拒绝 → 方法 error，`dst` 仍保留赢得回填资格时的 Get 结果。带 CAS 的 Set 发送到签发 CAS 的同一节点；其协议结果（包括 EX/NS）替换 Get 结果，方法返回 `nil`。

`GetOrFillOpts` 零值默认：`Vivify` = `ExptimeNever`（`N0`）；`Recache` 省略 `R`；`TTL` nil 省略刷新。当“永不过期”不合适时，请用有限 TTL 覆盖 `Vivify`。

## errors.Is

```go
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreAdd,
	Key:   []byte("key"),
	Value: []byte("value"),
})
if errors.Is(err, memcached.ErrNotStored) {
	// add 时键已存在
	return nil
}
if err != nil {
	return err
}
```

## Partial success

> [!WARNING]
> 文本 `GetMulti` 中，失败波次可能清空槽位，成功波次则保留本次结果。未开始的波次可能在复用目标中留下旧值和旧的 `Found` 标志。若要使用部分命中结果，请使用新的目标切片或先重置槽位；不要把未设置的槽位当作已确认的未命中。

Meta `Batch` 和 prepared Meta 运行会保留已完成的波次，也可能返回其他节点的结果。失败波次中，`CLIENT_ERROR` / `SERVER_ERROR` 会保留已通过 opaque 匹配的有效回复，未确定的槽位标为 `MetaStatusUnknown` 并记录故障原因。畸形回复或传输失败使受影响的整个波次失效，即使已有部分回复，仍标为 `MetaStatusUnknown` 并记录原因。同一节点上因失败而跳过的后续波次标为 `MetaStatusNotExecuted`，也带有原因。经典连接检出和 `Pool.SharedStreams` 的结果规则相同。预检边界和 `MN` 屏障见[批处理](./batching.md#meta-batch)。

文本批处理使用 `PipelineResult.State`：`PipelineInvalid` 表示未通过本地校验，而非执行失败或协议拒绝。见 [Text Pipeline](./batching.md#text-pipeline)。`MetaDeferred` 的 `Commit` 失败后不会暴露部分槽位结果。

## Close

`Client.Close` 拒绝新操作并中止客户端持有的 I/O，包括已检出的连接、扇出、SharedStreams、Session 和 Watch/Dump 流，即使使用 `TimeoutNone` 也是如此。被客户端关闭检查拒绝的操作返回 `ErrClosed`；这不会改变先检查其他条件的 API 的校验顺序。并发或重入调用 `Close` 时，关闭一旦开始便会返回，不等待清理完成。`(*Client)(nil).Close()` 不执行任何操作。

读完 `Events` 或调用 `WatchStream.Close()` 后，请检查 `WatchStream.Err()`；终止错误不一定通过事件送达。监听仍在运行或显式正常停止时，`Err()` 返回 nil；若因调用方取消、截止时间到期或客户端关闭（`ErrClosed`）而终止，则返回相应原因。类似地，`Entries` 关闭后请检查 `DumpStream.Err()`。中途终止的转储不是完整转储，即使是调用方通过 `DumpStream.Close()` 停止的。

Session 操作进行期间，`Session.Close` 返回 `ErrInvalidArgument`，不会取消该 I/O。调用方在 `Client.Close` 之后仍须关闭 Session 和 SessionPool。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)
