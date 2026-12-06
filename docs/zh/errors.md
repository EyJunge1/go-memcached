# 错误

← [文档](./README.md) · [🇬🇧](../errors.md) | **🇨🇳**

如何区分传输失败与缓存未命中，以及 `Close` 实际会停止什么。

> [!IMPORTANT]
> **结果取决于动词。** Text Get 未命中使用 `Found == false`。Text CAS、Delete、Incr、Decr、Touch 未命中是方法 `ErrNotFound`。Meta EN/NF 通过 `Status.Err()` 映射到同一 sentinel。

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
| Text `Store`（add/replace/cas/…） | `ErrNotStored` / `ErrExists` / `ErrNotFound` via `errors.Is` | 同一通道 |
| Text `*NoReply`（`Store`/`Delete`/`Touch`/…） | 协议 miss/EXISTS/NOT_STORED **不可见** | 除 CLIENT/SERVER_ERROR fault-probe 外 `err == nil` |
| Text `Pipeline.Get` / `GetMulti` | `Found == false`；`State=Done` 时 `PipelineResult.Err == nil` | `Run` 可 join 其他 op 错误 |
| Text `Pipeline` 变更 | Protocol 可在 `PipelineResult.Err`（字段，`State=Done`） | `Run` 可 `errors.Join` 同一通道 |
| Text `PreparedBatch` / `RunValues` | 同 Pipeline | 同 Pipeline |
| Meta 单键 / `GetMulti` / `StoreMulti` / Node Meta | `dst[i].Status` / `dst[i].Err()` | 仅传输 / 解析 |
| `DeleteMulti` + `DeleteMissIgnore` | 未命中仅在 `dst` | 仅传输 / 解析 |
| `DeleteMulti` + `DeleteMissStrict` | 未命中在 `dst` **且** join 进方法 error | 传输 / 解析 / join 的未命中 |
| Meta `Batch` / `Prepare` / `PreparedMetaBatch` | 协议在 `dst` | 仅传输 / 解析 |
| `MetaDeferred` waiter | 协议在 `MetaResult` | 仅 Commit / 传输 |

`MetaResult.Err()` 是**方法**（先槽位传输再 `Status.Err()`）。Text `PipelineResult.Err` 是单通道上的**字段**。`TransportErr()` 只暴露传输/解析通道。`Batch` 之后请同时检查方法 error **并**查看已填充槽位（部分成功）。成功只认具体状态（`HD`/`VA`/`MN`/`ME` 等），不要仅凭 `Err() == nil`。在 `CLIENT_ERROR` / `SERVER_ERROR` 时，未匹配的 quiet 槽位可能保持 `MetaStatusUnknown` 且 `Err() == nil` / `TransportErr() == nil` — 方法 error 仍必须检查（经典 Batch 与 `Pool.SharedStreams` 同一规则）。

`DeleteMissStrict` 把**协议**未命中（`Status.Err()` → `ErrNotFound`）join 进方法 error，同时仍留在 `dst`。已包含在 batch 方法 error 中的槽位传输错误**不会**被二次 join。清空/未设置槽位（`Status == 0`）不会作为协议结果 join。

`MetaItemDebug.Err()` 只映射 `Status.Err()`（无槽位传输合并）。Debug 的传输/解析仍在方法 error 上。

## Decision tree

```mermaid
flowchart TB
  Call[Call returns] --> MethodErr{Method error non-nil?}
  MethodErr -->|yes| Kind[Transport/parse OR Store refuse OR Delete/Incr/Decr/Touch miss OR DeleteMissStrict joins]
  Kind --> Partial{Meta Batch / multi-node?}
  Partial -->|yes| Inspect[Still inspect populated dst slots]
  Partial -->|no| Handle[Handle method error]
  MethodErr -->|no| TextOrMeta{Text or Meta?}
  TextOrMeta -->|text Get / GetMulti| Found{Found?}
  Found -->|false| Miss[Cache miss OK]
  Found -->|true| Hit[Use Value]
  TextOrMeta -->|meta| DstErr{dst Err Status}
  DstErr -->|NF EN EX NS| Proto[Protocol miss or conflict]
  DstErr -->|ok| MetaHit[Use Item]
```

非 nil 的方法 error **不只是**“传输坏了”。它还覆盖 Store 拒绝（`ErrNotStored` / `ErrExists` / `ErrNotFound`）、text Delete/Incr/Decr/Touch 未命中，以及 `DeleteMissStrict` join 的未命中。对 Meta `Batch`（及多节点检索），当 `err != nil` 时仍须检查已填充的 `dst` 槽位——部分成功已文档化。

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

## Meta statuses

方法 error = 传输/解析失败（或 Deferred 的 Commit 失败）。协议结果（HD/VA/EN/NF/NS/EX/…）在 `MetaResult` / `MetaItemDebug` 上通过 `Err()` 与 status 字段体现。`DeleteMulti` 使用 `DeleteMissStrict` 时会额外把未命中协议错误 join 进方法 error（未命中仍留在 `dst`）；与 batch 方法 error 相同的槽位传输错误不会二次 join。

零值 `MetaStatus`（清空/未设置）从 `Status.Err()` / `MetaResult.Err()` 返回 `ErrMalformedResponse` — 不是命中。区分清空槽位与真正的畸形回复时，优先检查 `Status == 0`。

`Client.Stats("reset")` / `Stats("sizes")` 返回 `ErrAdminNotEnabled`，引导调用方使用 `Admin().On().StatsReset` / `StatsSizes`（入口引导；`AllowAdmin` 门控仍作用于 `Admin()` 本身）。

## GetOrFill

三条通道：

1. Get 传输/解析失败 → 方法 error，`dst` 重置
2. 协议未命中 / 未赢（`!Won`）→ 方法 `nil`，状态在 `dst`
3. `fill` 失败 → 方法 error（`dst` 可仍含 Won-Get）；随后 Set 的协议结果（EX/NS）在 `dst`，方法 `nil`

`GetOrFillOpts` 零值默认：`Vivify` = `ExptimeNever`（`N0`）；`Recache` 省略 `R`；`TTL` nil 省略刷新。当“永不过期”不合适时，请用有限 TTL 覆盖 `Vivify`。

## errors.Is

```go
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreAdd,
	Key:   []byte("key"),
	Value: []byte("value"),
})
if errors.Is(err, memcached.ErrNotStored) {
	// already exists for add
	return nil
}
```

## Partial success

> [!WARNING]
> 多节点检索中，失败节点波次会清空该波次槽位——但其他节点已成功的槽位在合并 error 非 nil 时仍可能有数据（文档化的部分成功）。调用方在 `err != nil` 时仍须读取成功槽位。

Meta `Batch` 在 CLIENT_ERROR/SERVER_ERROR 时保留 per-opaque 兄弟项。在 `ErrMalformedResponse` 时节点波次先清空再盖章为 `MetaStatusUnknown`（不会停留在 Status 0）。在该波次已见回复后的传输失败时，槽位清空为 Status 0。Text `PipelineResult.State` 跟踪 text builder 路径上的 per-op 完成度；Done 操作上的协议错误使用与 text 单操作相同的 method-error 通道（不是 Meta 双通道）。

不要将 Meta `Batch` 的部分成功与 `MetaDeferred` 混淆：Deferred `Commit` 是一次提交；waiter 错误仅为 Commit/传输，不是双通道部分成功语义。

## Close

`Close` 关闭空闲池化套接字、取消持久扇出 worker（`FanoutWorkers > 0`），并以 `ErrClosed` **中止** `Pool.SharedStreams` 上的进行中工作。

> [!CAUTION]
> `Close` **从不主动取消**已检出的池 I/O（单节点调用、`FanoutWorkers == 0` 临时扇出、`VersionAll` / `StatsAll` / `Admin.All` 广播、Watch/Dump 流、进行中 Session I/O）。这些调用靠对端响应、调用方 context 或传输 deadline 结束。`TimeoutNone` 加不可取消 context 可能一直等到对端——超时只约束 I/O，不会让 `Close` 中止 checkout。运行中 `Session.Close` 返回 `ErrInvalidArgument` 且不取消该 I/O。`Close` 之后的 **新** 操作立即返回 `ErrClosed`。`(*Client)(nil).Close()` 为 no-op。调用方仍须关闭 Session 与 SessionPool。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)
