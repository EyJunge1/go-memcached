# 文档

← [go-memcached](../../README.zh.md)

Languages: [🇬🇧](../README.md) | **🇨🇳**

[![pkg.go.dev](https://pkg.go.dev/badge/github.com/EyJunge1/go-memcached/memcached.svg)](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)
[![Go](https://img.shields.io/badge/Go-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![memcached](https://img.shields.io/badge/memcached-text%20%2B%20meta-blueviolet?style=flat-square)](./commands.md)

go-memcached **指南** — 点击下表或跟随学习路径。

> [!TIP]
> **新手？** 先打开 [入门](./getting-started.md)（安装 + 可用的 Store/Get）。

> [!NOTE]
> **API 签名** 见 [pkg.go.dev](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)。本目录是带 Go 示例与图示的 how-to。命名：text/Meta `Get` 为单键，`GetMulti` 为多键。打 v1 标签前请运行 `make gorelease` 并保留 apidiff baseline。

> [!WARNING]
> **v1 前破坏性变更（自 v0.3.0）：** `GetOrFillOpts.Touch` → `TTL`；`AdminNode.LRUCrawlerEnable` → `LRUCrawlerMode`；`OpMetaDump` → `OpMetadump`（值仍为 `"metadump"`）；Pipeline 结果参数为 `result *PipelineResult` / `results []PipelineResult`（不用时传 `nil`，不再 variadic）；`(*Client)(nil).Close()` 为 no-op；Session 上 nil/closed `PreparedBatch` 返回 `ErrClosed`；新增 `On(server).Session` / `SessionPool`。

## 学习路径

```mermaid
flowchart LR
  Start[GettingStarted] --> Connect[Connecting]
  Connect --> Ops[Operations]
  Ops --> Meta[Meta]
  Meta --> Batch[Batching]
  Connect --> Cluster[Cluster]
  Cluster --> Prod[Production]
  Ops --> Errors[Errors]
  Prod --> Admin[Admin]
  Prod --> Otel[OpenTelemetry]
  Ops --> Commands[Commands]
```

## 目录

| # | 指南 | 主题 |
| --- | --- | --- |
| 1 | [入门](./getting-started.md) | 安装 + 最小 Store/Get |
| 2 | [连接](./connecting.md) | Dial、TLS、认证、传输 |
| 3 | [集群](./cluster.md) | 路由、故障转移、AutoDiscovery |
| 4 | [操作](./operations.md) | Store、Get、GetMulti、CAS、过期、Incr/Decr |
| 5 | [Meta](./meta.md) | Recache、vivify、Deferred、quiet multi |
| 6 | [批处理](./batching.md) | Pipeline、session、SharedStreams |
| 7 | [生产环境](./production.md) | 连接池、健康检查、Readyz |
| 8 | [错误](./errors.md) | Miss vs error、Close |
| 9 | [管理](./admin.md) | 可选运维接口 |
| 10 | [OpenTelemetry](./otel.md) | 追踪与指标 |
| 11 | [命令](./commands.md) | 完整 text + meta 覆盖 |

## 快速入口

> [!IMPORTANT]
> **多节点生产：** [集群](./cluster.md) → [生产环境](./production.md) → [错误](./errors.md)（miss vs failure）。

> [!WARNING]
> **Admin/`FlushAll`/`SetServers` 前：** 阅读 [管理](./admin.md) 开关（`AllowAdmin` / `AllowFlushAll`）以及 [集群](./cluster.md) 中的 `AllowSetServers`（环重映射不迁移数据）。

> [!CAUTION]
> **UDP / Auth / Ownership：** 易踩坑 — 见 [连接](./connecting.md) 与 [操作](./operations.md#value-ownership)。
