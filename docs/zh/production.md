# 生产环境

← [文档](./README.md) · [🇬🇧](../production.md) | **🇨🇳**

多节点部署的默认项与健康检查。

- [生产默认项](#production-defaults)
- [请求路径](#request-path)
- [连接池规模](#pool-sizing)
- [Readyz](#readyz)
- [Context](#contexts)
- [重试与重放](#retry-and-replay)
- [Observer](#observer)

## Production defaults

任选一种方式。使用便捷构造函数：

```go
client, err := memcached.NewProductionFromAddrs("mc1:11211", "mc2:11211")
```

或先自定义 `Config`，再构造客户端：

```go
cfg := memcached.Config{Servers: []memcached.Server{
	{Address: "mc1:11211"},
	{Address: "mc2:11211"},
}}
cfg.ApplyProductionDefaults()
// cfg.ApplyCacheLatencyTimeouts() // 可选：拨号、读、写超时均为 100 毫秒。
client, err := memcached.New(cfg)
```

使用客户端前先检查 `err`，构造成功后使用 `defer client.Close()`。只有一个节点时，`NewProductionFromAddrs` 不启用故障转移；`ApplyProductionDefaults` 不论节点数量都会设置 `DefaultFailover()`。

`ApplyProductionDefaults` 设置：

| Field | Value |
| --- | --- |
| `Failover` | `DefaultFailover()`（两次失败后隔离 31 秒，启用 `Eject`） |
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

`MaxOpen`（100）和 `MaxIdle`（10）是**每个客户端中每个节点**的默认值。空闲连接按后进先出顺序复用。根据各节点的并发连接需求调整 `MaxOpen`；使用 `MinIdle` 为每个节点预热空闲连接。

`Pool.SharedStreams` 设置每个节点的共享流数量上限，不超过实际生效的 `MaxOpen - 1`。`MaxOpen: 1` 时禁用共享流。`Pool.MaxInFlightWrites` 设置每条共享流上并发 Meta 命令的写入额度（零值使用 256），不适用于普通连接池借用或已持有的会话。超过额度的批次轮次仍可独占共享流执行。批处理每轮的操作数可通过 `Cluster.MaxWaveOps` 单独限制。

`Pool.OnAcquire` 只报告等待 `MaxOpen` 名额的情况，不报告命中空闲连接或普通拨号。`Pool.OnCreate` 报告连接池的拨号尝试，包括预热。两个钩子都通过有界队列异步执行，尽力投递。慢钩子不会阻塞连接借用或 `Client.Close()`，但队列满时会丢弃事件，因此钩子应保持非阻塞。

## Readyz

`LiveServers()` 返回未被隔离的已配置节点，并不表示这些节点通过了可达性检查。关闭故障转移时，它只反映当前成员。诊断时可结合 `DeadServers()`、`PoolStats()`，以及启用发现时的 `ResolverErr()`；见[集群故障转移](./cluster.md#failover)。

要检查 `Version` 选中的节点，可设置较短的截止时间（100 毫秒仅为示例，请按部署情况调整）：

```go
func cacheReady(ctx context.Context, client *memcached.Client) bool {
	probeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	var version []byte
	return client.Version(probeCtx, &version) == nil
}
```

`Version` 成功说明有一个节点响应；失败并不能证明所有节点都不可达。如果任一节点可达即可就绪，请用较短的截止时间调用 `VersionAll`，即使返回部分错误，只要有一个成功结果即可。如果要求法定数量或所有节点可达，则按相应策略判断结果和错误。

## Contexts

缓存调用宜使用较短的 context 截止时间。流式管理调用（`Watch`、`LRUCrawlerMetaDump` 和 `LRUCrawlerMgDump`）要求 context 带有截止时间，否则返回 `ErrDeadlineRequired`。

## Retry and replay

请求可能已经发出时，即使错误可重试，也只有能安全重放的请求才会重试。带有 `N`（vivify）、`R`（recache）、`T`（刷新 TTL）或 `E`（设置新 CAS）中任一标志的 `mg` 不能安全重放。只有当 Meta 批次的一轮发送中每个操作都是可安全重放的 `mg` 或 `mn` 时，该轮才可安全重放。发送前发生的错误仍可按配置的重试策略重试。

## Observer

`Config.Observer` 接收各操作的耗时。请求的观测回调同步执行，应保持非阻塞，以免增加请求延迟。建议使用独立的 [OpenTelemetry](./otel.md) 模块，而不是在应用代码中手写 OTel。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

