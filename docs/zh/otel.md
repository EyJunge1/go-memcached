# OpenTelemetry

← [文档](./README.md) · [🇬🇧](../otel.md) | **🇨🇳**

追踪与指标位于**独立模块**：`github.com/EyJunge1/go-memcached/memcachedotel`（独立 git 标签 `memcachedotel/v…`）。

> [!NOTE]
> 接入应用的 TracerProvider / MeterProvider，然后在 `memcached.New` **之前**调用 `Apply(&cfg)`。

> [!IMPORTANT]
> **发布锁步：** 先打 core `memcached/vX.Y.Z`，再更新本模块的 `require` 与 `_instrumentationVersion` 并打同版本号的 `memcachedotel/vX.Y.Z`。下方 Compat-Set 须在两模块间保持同步。Release CI 会检查 `memcachedotel` 的 `require` 与打标签的 core 版本一致。

`memcachedotel.New` / `RegisterPoolStats` 的 setup-only sentinel（非 I/O）：`ErrNoProvider`、`ErrNilTracerProvider`、`ErrNilMeterProvider`、`ErrNilClient`。

- [接入](#wire-up)
- [你能得到什么](#what-you-get)
- [Compat-Set](#compat-set)

## Wire-up

```mermaid
flowchart LR
  TP[TracerProvider] --> NewObs[memcachedotel New]
  MP[MeterProvider] --> NewObs
  NewObs --> Apply[Apply cfg]
  Apply --> NewClient[memcached New]
  NewClient --> PoolStats[RegisterPoolStats]
```

安装版本一致的 `v0.4.0` 模块：

```bash
go get github.com/EyJunge1/go-memcached/memcached@v0.4.0 \
  github.com/EyJunge1/go-memcached/memcachedotel@v0.4.0
```

先配置应用的 SDK Provider 和导出器，再在返回 `error` 的函数中接入（`otel` 指 `go.opentelemetry.io/otel`）：

```go
obs, err := memcachedotel.New(
	memcachedotel.WithTracerProvider(otel.GetTracerProvider()),
	memcachedotel.WithMeterProvider(otel.GetMeterProvider()),
)
if err != nil {
	return err
}
defer obs.Close()

cfg := memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
}
obs.Apply(&cfg) // 设置 Observer 和连接池钩子

client, err := memcached.New(cfg)
if err != nil {
	return err
}
defer client.Close()

if err := obs.RegisterPoolStats(client); err != nil {
	return err
}
// 在这里使用 client。
```

也可以直接传入已配置的 Provider，不必使用全局实例。可只传入一种，也可同时传入两种。`Apply` 设置 Observer，并在启用指标时保留并串接已有的连接池钩子。`RegisterPoolStats` 可选，仅在启用指标时采集数据；`obs.Close()` 注销采集回调，不会关闭 SDK Provider。

## What you get

- 通过 `Config.Observer` 记录每次操作的耗时（文本协议、Meta、流水线、管理、统计、Watch 和 Dump）
- 通过 `Apply` 接入连接池钩子
- 通过 `RegisterPoolStats` 按需采集连接池占用量

Observer 回调必须保持非阻塞——与自定义 `Pool.OnAcquire` / `OnCreate` 相同规则。

操作 span 的名称为 `memcached.` + `OpEvent.Op`（例如 `memcached.get`、`memcached.meta_get` 和 `memcached.meta_batch`）。同时启用追踪和 `WithRetrySpans()` 后，只要发生重试，每次记录的传输尝试都会生成一个子 span，包括首次尝试。子 span 名为 `memcached.<op>.attempt`（例如 `memcached.get.attempt`），`memcached.attempt` 从 0 开始编号。即使不启用重试 span，也会记录重试次数。

操作完成后才生成 span。若 `StartedAt()` 返回非零时间，操作和尝试 span 使用记录的起始时间和耗时，因此能保留重试退避等间隔。若缺少操作的起始时间，OTel 用观测时刻减去操作耗时来估算起点，并在需要时扩展父 span 的时间范围以覆盖有时间戳的尝试。没有起始时间的尝试按顺序排列，从父 span 起点或上一次尝试的终点开始，且不超过父 span 的终点。这种回退方式适用于只有耗时的事件（如 core `v0.3.0`）或时间戳缺失的情况，不会重建退避间隔。发布的 OTel `v0.4.0` 仍依赖 core `v0.4.0`。

下列指标名称与属性键的变更涉及 SemVer 兼容性。

### 指标

| 名称 | 类型 | 单位 |
| --- | --- | --- |
| `memcached.client.operation.duration` | histogram | `s` |
| `memcached.client.operation.calls` | counter | `{call}` |
| `memcached.client.operation.errors` | counter | `{error}` |
| `memcached.client.operation.hits` | counter | `{hit}` |
| `memcached.client.operation.misses` | counter | `{miss}` |
| `memcached.client.operation.batch.size` | histogram | `{key}` |
| `memcached.client.operation.request.size` | histogram | `By` |
| `memcached.client.operation.response.size` | histogram | `By` |
| `memcached.client.operation.retries` | counter | `{retry}` |
| `memcached.client.pool.acquire.duration` | histogram | `s` |
| `memcached.client.pool.create.duration` | histogram | `s` |
| `memcached.client.pool.acquire.calls` | counter | `{call}` |
| `memcached.client.pool.create.calls` | counter | `{call}` |
| `memcached.client.pool.connections` | observable gauge | `{connection}` |

操作指标的标签包括 `db.system.name`、`db.operation.name`，以及可用时的 `server.address` 和 `server.port`。部分指标还有下文所列的专用标签。批次大小、请求和响应大小、命中数、未命中数以及重试次数都是**测量值**，不是标签；仅在对应值大于零时记录。`operation.batch.size` 记录上报的键数（`OpEvent.Keys`），也包括上报键数为 1 的单键操作。耗时直方图的分桶以秒为单位。

`operation.calls` 按 `memcached.outcome` 分组：`success`、`not_found`、`not_stored`、`exists`、`canceled`、`deadline_exceeded` 或 `error`。分类依据是操作返回的错误；如果未命中通过结果而非错误报告，仍由现有的命中／未命中指标记录（若该操作提供这些数据）。

`operation.errors` 只统计失败的逻辑操作，不包括正常的缓存结果、调用方取消或调用方截止时间到期。它按 `error.type` 分组：`transport`、`client_error`、`server_error`、`malformed_response` 或 `other`。核心库归类为 `ErrTransport` 的拨号或套接字超时仍计为 `transport`。看板需要总量时，请对 `memcached.outcome` 或 `error.type` 分组求和；与统计所有非空错误时相比，错误率可能降低。

合并错误（包括被包装的合并错误）只归为一类，与分支顺序无关。分类优先级从高到低为：`transport`、`client_error`、`server_error`、`malformed_response`、其他失败（`other`）、`canceled`、`deadline_exceeded`、`not_found`、`not_stored`、`exists`。未命中或取消不会掩盖其他分支中的失败。

操作 span 和可选的重试尝试 span 分别对自身结果使用相同的分类规则。正常缓存结果的状态为 OK；调用方取消或截止时间到期时保留未设置状态；失败时将状态设为 Error，并记录仅含类型的异常事件。即使错误包装了对端返回的文本，span 状态和异常事件也不会包含错误消息。`WithKeyAttribute` 可单独显式开启 span 键属性；键不会成为指标标签。

## Compat-Set

以下 core 面是 instrumentation 契约；变更须与 `memcachedotel` 锁步：

| 面 | 作用 |
| --- | --- |
| `Observer` / `OpEvent` | 每操作耗时回调载荷 |
| `Op*` 常量 | 稳定的 `OpEvent.Op` 词表（`OpMetaGet` = `"meta_get"`、`OpMetaBatch` = `"meta_batch"` 等） |
| `Pool.OnAcquire` / `OnCreate` | 由 `Apply` 接入的池钩子 |
| `PoolStats` / `RegisterPoolStats` | 占用 gauge |

**memcachedotel 读取的 `OpEvent` 字段：** `Op`、`Server`、`Duration`、`Err`、`Keys`、`Hits`、`Misses`、`RequestBytes`、`ResponseBytes`、`Key`（仅启用 `WithKeyAttribute` 时）以及 `Attempts` / `Retries()`。为确定 span 时间，还会检查 `OpEvent` 和 `Attempt` 是否提供 `StartedAt() time.Time`；尝试 span 也使用 `Attempt` 的 `Server`、`Duration` 和 `Err`。**未使用：** `ConfigID`（`OpDiscovery` 仍会设置该字段，供自定义 Observer 使用）。

**`RegisterPoolStats` 使用的 `PoolStat` 字段：** 仅 `Server`、`Total`、`Idle`。其他导出字段（`MaxOpen`、`MaxIdle`、`IdleHits`、`IdleMisses`、`Evicted`）公开但不是 OTel gauge。

**Span 属性与指标标签（涉及 SemVer 兼容性）：**

| 键 | Span | 指标标签 |
| --- | --- | --- |
| `db.system.name` / `db.operation.name` | 操作、尝试 | 操作指标 |
| `server.address` / `server.port` | 操作、尝试（有值时） | 操作与连接池指标（有值时） |
| `network.transport` | 操作、尝试（网络类型非空且不是 `tcp`，地址可拆分为主机和端口时） | 仅连接池指标，条件相同 |
| `db.operation.batch.size` / `memcached.retry_count` | 操作（包括零值） | — |
| `memcached.hits` / `memcached.misses` | 操作（任一项大于零时，两项都记录） | — |
| `memcached.request.size` / `memcached.response.size` | 操作（分别在大于零时记录） | — |
| `memcached.key` | 操作（键非空且启用 `WithKeyAttribute` 时） | — |
| `memcached.attempt` | 尝试（从 0 开始编号） | — |
| `memcached.outcome` | 操作、尝试 | `operation.calls` |
| `error.type` | 失败的操作、尝试 | `operation.errors` |
| `pool.state` | — | 连接数 gauge（`total` / `idle`） |

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)
