# 管理

← [文档](./README.md) · [🇬🇧](../admin.md) | **🇨🇳**

运维面命令为**可选**。应用热路径中应保持关闭。

> [!CAUTION]
> `AllowAdmin` / `AllowFlushAll` 会解锁破坏性操作（`flush_all`、`shutdown`、crawler）。除非你有意构建运维工具，否则请保持关闭。成员变更另需 `AllowSetServers` — 见 [集群](./cluster.md)（环重映射不迁移数据）。

- [门控](#gates)
- [On 与 All](#on-vs-all)
  - [模式零值](#mode-零值)
- [FlushAll](#flushall)
- [Stats 与 Version](#stats-and-version)
- [Watch](#watch)

## Gates

```mermaid
flowchart TB
  Want[Need admin op] --> AllowAdmin{AllowAdmin?}
  AllowAdmin -->|no| Refuse[Admin refused]
  AllowAdmin -->|yes| Admin[Client Admin]
  Admin --> FlushGate{FlushAll?}
  FlushGate -->|yes| AllowFlush{AllowFlushAll?}
  AllowFlush -->|no| RefuseFlush[FlushAll refused]
  AllowFlush -->|yes| DoFlush[On or All FlushAll]
  FlushGate -->|no| Other[Stats detail, slabs, LRU, watch, shutdown]
```

```go
client, err := memcached.New(memcached.Config{
	Servers:       []memcached.Server{{Address: "localhost:11211"}},
	AllowAdmin:    true,
	AllowFlushAll: true, // only if you need flush_all
})
if err != nil {
	return err
}
defer client.Close()

admin, err := client.Admin()
if err != nil {
	return err
}
```

客户端为 `nil`、未初始化或已关闭时，`Client.Admin()` 返回 `ErrClosed`；只有客户端可用时才检查 `AllowAdmin`（未启用时返回 `ErrAdminNotEnabled`）。

## On vs All

| Target | 用途 |
| --- | --- |
| `Admin().On(server)` | 节点本地操作、`Shutdown`、`RefreshCerts`、watch、crawler、dumps |
| `Admin().All()` | 广播 `FlushAll`、`Verbosity`、`CacheMemLimit` |

`Shutdown` 与 `RefreshCerts` 仅可通过 `On` 调用。对于这两个命令以及 `FlushAll`、`Verbosity`、`CacheMemLimit`，先检查客户端是否未绑定或已关闭，再检查 context 是否已取消或超时，最后检查命令参数。无回复模式也遵循此顺序。`On` 要求目标是已配置的节点；`All` 使用同一份成员快照，并拒绝空成员列表。

这些管理命令不支持 UDP。广播开始后，即使部分节点失败，其他节点也可能已执行命令。错误会合并返回，不会回滚。

### Mode 零值

| Mode | Zero |
| --- | --- |
| `ShutdownMode`、`LRUCrawlerMode`、`SlabsAutomoveMode`、`StatsDetailMode` | **无效** — 须显式常量 |
| `StoreMode` / `MetaSetMode` / `MetaArithmeticMode` | 有意默认（`set` / `set` / `incr`）— 见 [操作](./operations.md) |

`FlushAllOpts{}` 表示**立即** flush（仅在 `AllowFlushAll` 下）。`CacheMemLimit(…, 0)` 作为线网值接受（语义由服务端定义）。`Verbosity` 和 `CacheMemLimit` 的 `AdminOpts.NoReply` 会丢弃连接，且**不做**故障探测。返回 `nil` 仅表示写入成功，不代表服务端已确认。

## FlushAll

以下操作二选一。若要立即清空单个节点，执行前请确认目标端点。应显式指定已配置的目标，不要按 `client.Servers()` 中的位置选择。`On` 绑定目标；`FlushAll` 会在发送前检查目标是否仍属于当前成员。

```go
// 显式指定上面配置的节点。
target := memcached.Server{Address: "localhost:11211"}
if err := admin.On(target).FlushAll(ctx, memcached.FlushAllOpts{}); err != nil {
	return err
}
```

或者，在相同延迟后清空**所有已配置的节点**：

```go
if err := admin.All().FlushAll(ctx, memcached.FlushAllOpts{After: 10 * time.Second}); err != nil {
	return err
}
```

广播出错时可能已有部分节点执行成功，不要假定没有节点被清空。

FlushAll 会使整个节点的键失效，包括 `Cluster.Namespace` 之外的键。
`After` 为所有节点指定相同延迟，`Stagger` 使各节点错开，零值选项则立即执行。
旧版 `Delay` 显式传入 `ExptimeNever` 会被拒绝。
`Stagger` 仅用于 `All`；发送任何命令前都会验证完整的延迟计划。
`FlushAllOpts.NoReply` 发送 `noreply`，最多探测故障 25 毫秒（受 context 取消限制），随后丢弃连接。返回 `nil` 仍不代表服务端已确认 flush。

## Stats and Version

以下**不需要** `AllowAdmin`：

```go
var stats []memcached.Stat
_ = client.Stats(ctx, &stats, "items")

var all []memcached.NodeStats
_ = client.StatsAll(ctx, &all)

var ver []byte
_ = client.Version(ctx, &ver)
```

detail 开关、sizes、reset 以及 slabs/LRU/crawler 辅助命令位于 `Admin().On(…)` 下。Stats 不支持 UDP，Version 支持。

`StatsAll` 和 `VersionAll` 依次检查客户端状态、context 和参数。这些前置检查失败时不会修改 `dst`。调用按实际查询的成员快照顺序将成功的回复写入 `dst`，并合并返回各节点的错误。成员列表为空时返回 `ErrInvalidAddress`，结果为空。

类型化 `ParseStats*` 辅助（`ParseStatsSettings`、`ParseStatsItemsClasses` 等）是 **advanced-stable** 的尽力而为视图，基于 `[]Stat`。字段可能增长；结构体缺少的键请用 `Raw` / 原始 `Stats`。

`LRUCrawlerMetaDump` / `LRUCrawlerMgDump` 在专用连接上通过 `DumpStream` 流式输出 keyspace 元数据（线网 `lru_crawler metadump` / `mgdump`；方法名展开 Meta，保留 Mg 为线网词）— 仅 ops/盘点，非应用热路径。务必 `Close` 流。`Client.Close` 也会中止 Watch/Dump 流。读完 `Entries` 后，调用 `DumpStream.Err()` 区分完整转储和中途终止。

## Watch

`Admin().On(server).Watch` 流式事件（`fetchers`、`mutations`、`evictions` 等）。Watch、dumps 与 LRU/Slabs 在 `AllowAdmin` 后为 **advanced-stable**。应由一个消费者读取 `Events`；`Close` 可从另一 goroutine 安全调用。

> [!IMPORTANT]
> `Watch`、`LRUCrawlerMetaDump` 和 `LRUCrawlerMgDump` 都要求 context 带有**截止时间**（否则返回 `ErrDeadlineRequired`）。即使已配置读取超时，也仍需提供截止时间。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

