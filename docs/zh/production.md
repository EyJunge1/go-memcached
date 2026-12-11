# 生产环境

← [文档](./README.md) · [🇬🇧](../production.md) | **🇨🇳**

多节点部署的默认项与健康检查。

- [生产默认项](#production-defaults)
- [请求路径](#request-path)
- [连接池规模](#pool-sizing)
- [Readyz](#readyz)
- [Context](#contexts)
- [Observer](#observer)

## Production defaults

```go
client, err := memcached.NewProductionFromAddrs("mc1:11211", "mc2:11211")

// Or mutate an existing Config:
cfg := memcached.Config{Servers: []memcached.Server{{Address: "mc1:11211"}}}
cfg.ApplyProductionDefaults()
// optional: cfg.ApplyCacheLatencyTimeouts() // 100ms dial/read/write
client, err = memcached.New(cfg)
```

`ApplyProductionDefaults` 设置：

| Field | Value |
| --- | --- |
| `Failover` | `DefaultFailover()`（2 次失败、1s 重试、30s 死亡、eject 开） |
| `Pool.MaxLifetime` | 30m |
| `Pool.MaxIdleTime` | 5m |
| `Pool.IdleHealthPing` | 30s |

> [!TIP]
> `NewFromAddrs` 故意保持裸配置——多节点生产请显式调用 `NewProductionFromAddrs` 或 `ApplyProductionDefaults`。这些 helper 只设置池/故障转移/健康默认值；**不会**启用 `RequireTLS` 或附加 TLS 配置。

> [!NOTE]
> Enum 零值策略：`StoreMode` / `MetaSetMode` / `MetaArithmeticMode` 将 `0` 视为命名默认；admin/miss/pipeline 枚举将零值视为无效。

## Request path

```mermaid
flowchart LR
  App[App call plus context] --> Pick[Route key to node]
  Pick --> Pool[Pool checkout or SharedStream]
  Pool --> Op[Wire op]
  Op --> Release[Release to pool]
  Idle[IdleHealthPing version] -.-> Pool
```

## Pool sizing

默认：`MaxOpen` 100、`MaxIdle` 10。空闲复用为 LIFO。按进程内并发在途操作调 `MaxOpen`；预热可提高 `MinIdle`。`MaxInFlightWrites` 限制每连接未确认命令数（尤其与 SharedStreams 联用时）。

> [!WARNING]
> 池钩子 `OnAcquire` / `OnCreate` 与 `Config.Observer` 必须**非阻塞**——慢钩子会阻塞检出。

## Readyz

```go
live := client.LiveServers()
if len(live) == 0 {
	// not ready
}
```

启用发现时结合 `DeadServers()`、`PoolStats()` 与 `ResolverErr()`。`LiveServers()` 与 `Failover.Eject` 不是同一件事，见 [集群故障转移](./cluster.md#failover)。

## Contexts

缓存调用宜使用较短的 context 截止时间。流式管理调用（`Watch`、`LRUCrawlerMetaDump` 和 `LRUCrawlerMgDump`）要求 context 带有截止时间，否则返回 `ErrDeadlineRequired`。

## Retry and replay

请求可能已经发出时，即使错误可重试，也只有能安全重放的请求才会重试。带有 `N`（vivify）、`R`（recache）、`T`（刷新 TTL）或 `E`（设置新 CAS）中任一标志的 `mg` 不能安全重放。只有当 Meta 批次的一轮发送中每个操作都是可安全重放的 `mg` 或 `mn` 时，该轮才可安全重放。发送前发生的错误仍可按配置的重试策略重试。

## Observer

`Config.Observer` 接收各操作耗时。必须非阻塞。相对在应用代码中手写 OTel，更宜用独立 [OpenTelemetry](./otel.md) 模块。
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

