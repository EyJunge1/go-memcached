# 管理

← [文档](./README.md) · [🇬🇧](../admin.md) | **🇨🇳**

运维面命令为**可选**。应用热路径中应保持关闭。

> [!CAUTION]
> `AllowAdmin` / `AllowFlushAll` 会解锁破坏性操作（`flush_all`、`shutdown`、crawler）。除非你有意构建运维工具，否则请保持关闭。成员变更另需 `AllowSetServers` — 见 [集群](./cluster.md)（环重映射不迁移数据）。

- [门控](#gates)
- [On 与 All](#on-vs-all)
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
  FlushGate -->|no| Other[Stats slabs lru watch shutdown]
```

```go
client, err := memcached.New(memcached.Config{
	Servers:       []memcached.Server{{Address: "localhost:11211"}},
	AllowAdmin:    true,
	AllowFlushAll: true, // only if you need flush_all
})
admin, err := client.Admin()
```

## On vs All

| Target | 用途 |
| --- | --- |
| `Admin().On(server)` | 节点本地操作、`Shutdown`、`RefreshCerts`、watch、crawler、dumps |
| `Admin().All()` | 广播 `FlushAll`、`Verbosity`、`CacheMemLimit` |

`Shutdown` 与 `RefreshCerts` 仅 `On`。

### Mode 零值

| Mode | Zero |
| --- | --- |
| `ShutdownMode`、`LRUCrawlerMode`、`SlabsAutomoveMode`、`StatsDetailMode` | **无效** — 须显式常量 |
| `StoreMode` / `MetaSetMode` / `MetaArithmeticMode` | 有意默认（`set` / `set` / `incr`）— 见 [操作](./operations.md) |

`FlushAllOpts{}` 表示**立即** flush（仅在 `AllowFlushAll` 下）。`CacheMemLimit(…, 0)` 作为线网值接受（语义由服务端定义）。Admin `NoReply` 丢弃连接且**不做**故障探测（与 text NoReply 不同）。

## FlushAll

```go
_ = admin.On(client.Servers()[0]).FlushAll(ctx, memcached.FlushAllOpts{})
_ = admin.All().FlushAll(ctx, memcached.FlushAllOpts{After: 10 * time.Second})
```

FlushAll 会使整个节点的键失效，包括 `Cluster.Namespace` 之外的键。
`After` 为所有节点指定相同延迟，`Stagger` 使各节点错开，零值选项则立即执行。
旧版 `Delay` 显式传入 `ExptimeNever` 会被拒绝。
`FlushAllOpts.NoReply` 发送 `noreply`，并在故障探测后丢弃连接。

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

detail 开关、sizes、reset、slabs/LRU/crawler 辅助在 `Admin().On(…)` 下。

类型化 `ParseStats*` 辅助（`ParseStatsSettings`、`ParseStatsItemsClasses` 等）是 **advanced-stable** 的尽力而为视图，基于 `[]Stat`。字段可能增长；结构体缺少的键请用 `Raw` / 原始 `Stats`。

`LRUCrawlerMetaDump` / `LRUCrawlerMgDump` 在专用连接上通过 `DumpStream` 流式输出 keyspace 元数据（线网 `lru_crawler metadump` / `mgdump`；方法名展开 Meta，保留 Mg 为线网词）— 仅 ops/盘点，非应用热路径。务必 `Close` 流。`Client.Close` 也会中止 Watch/Dump 流。读完 `Entries` 后，调用 `DumpStream.Err()` 区分完整转储和中途终止。

## Watch

`Admin().On(server).Watch` 流式事件（`fetchers`、`mutations`、`evictions` 等）。Watch、dumps 与 LRU/Slabs 在 `AllowAdmin` 后为 **advanced-stable**。应由一个消费者读取 `Events`；`Close` 可从另一 goroutine 安全调用。

> [!IMPORTANT]
> `Watch`、`LRUCrawlerMetaDump` 和 `LRUCrawlerMgDump` 都要求 context 带有**截止时间**（否则返回 `ErrDeadlineRequired`）。即使已配置读取超时，也仍需提供截止时间。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

