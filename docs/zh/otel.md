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
obs.Apply(&cfg) // sets Observer + pool hooks

client, err := memcached.New(cfg)
if err != nil {
	return err
}
defer client.Close()

_ = obs.RegisterPoolStats(client) // occupancy gauges
```

传入应用的 SDK Provider（含 exporter）。`memcachedotel.New` 提供 `WithKeyAttribute` / `WithRetrySpans` 等选项。

## What you get

- 通过 `Config.Observer` 的每操作耗时（text / meta / pipeline / admin / stats / watch / dumps）
- 来自 `Apply` 的池钩子
- 来自 `RegisterPoolStats` 的可选池占用 gauge

Observer 回调必须保持非阻塞——与自定义 `Pool.OnAcquire` / `OnCreate` 相同规则。

Span 名为 `memcached.` + `OpEvent.Op`（例如 `memcached.get`，`OpMetaGet` 对应 `memcached.meta_get`，`OpMetaBatch` 对应 `memcached.meta_batch`）。下列仪器名与属性键视为**稳定**——重命名具有 SemVer 影响。

### 指标仪器

| 名称 | 类型 | 单位 |
| --- | --- | --- |
| `memcached.client.operation.duration` | histogram | `s` |
| `memcached.client.operation.calls` | counter | `{call}` |
| `memcached.client.operation.errors` | counter | `{error}` |
| `memcached.client.operation.hits` | counter | `{hit}` |
| `memcached.client.operation.misses` | counter | `{miss}` |
| `memcached.client.operation.request.size` | histogram | `By` |
| `memcached.client.operation.response.size` | histogram | `By` |
| `memcached.client.operation.retries` | counter | `{retry}` |
| `memcached.client.pool.acquire.duration` | histogram | `s` |
| `memcached.client.pool.create.duration` | histogram | `s` |
| `memcached.client.pool.acquire.calls` | counter | `{call}` |
| `memcached.client.pool.create.calls` | counter | `{call}` |
| `memcached.client.pool.connections` | observable gauge | `{connection}` |

`operation.calls` 按 `memcached.outcome` 分组：`success`、`not_found`、`not_stored`、`exists`、`canceled`、`deadline_exceeded` 或 `error`。分类依据是操作返回的错误；如果未命中通过结果而非错误报告，仍由现有的命中／未命中指标记录（若该操作提供这些数据）。

`operation.errors` 只统计失败的逻辑操作，不包括正常的缓存结果、调用方取消或调用方截止时间到期。它按 `error.type` 分组：`transport`、`client_error`、`server_error`、`malformed_response` 或 `other`。核心库归类为 `ErrTransport` 的拨号或套接字超时仍计为 `transport`。看板需要总量时，请对 `memcached.outcome` 或 `error.type` 分组求和；与统计所有非空错误时相比，错误率可能降低。

合并错误（包括被包装的合并错误）只归为一类，与分支顺序无关。分类优先级从高到低为：`transport`、`client_error`、`server_error`、`malformed_response`、其他失败（`other`）、`canceled`、`deadline_exceeded`、`not_found`、`not_stored`、`exists`。未命中或取消不会掩盖其他分支中的失败。

操作 span 和可选的重试尝试 span 分别对自身结果使用相同的分类规则。正常缓存结果的状态为 OK；调用方取消或截止时间到期时保留未设置状态；失败时将状态设为 Error，并记录仅含类型的异常事件。即使错误包装了对端返回的文本，span 状态和异常事件也不会包含错误消息。`WithKeyAttribute` 可单独显式开启 span 键属性；键不会成为指标标签。

安装：

```bash
go get github.com/EyJunge1/go-memcached/memcachedotel@v0.3.0
```

## Compat-Set

以下 core 面是 instrumentation 契约；变更须与 `memcachedotel` 锁步：

| 面 | 作用 |
| --- | --- |
| `Observer` / `OpEvent` | 每操作耗时回调载荷 |
| `Op*` 常量 | 稳定的 `OpEvent.Op` 词表（`OpMetaGet` = `"meta_get"`、`OpMetaBatch` = `"meta_batch"` 等） |
| `Pool.OnAcquire` / `OnCreate` | 由 `Apply` 接入的池钩子 |
| `PoolStats` / `RegisterPoolStats` | 占用 gauge |

**memcachedotel 读取的 `OpEvent` 字段：** `Op`、`Server`、`Duration`、`Err`、`Keys`、`Hits`、`Misses`、`RequestBytes`、`ResponseBytes`、`Key`（仅 `WithKeyAttribute`）、`Attempts` / `Retries()`（重试计数；`WithRetrySpans` 时可选子 span）。**未接线：** `ConfigID`（仍会在 `OpDiscovery` 上设置，供自定义 Observer）。

**`RegisterPoolStats` 使用的 `PoolStat` 字段：** 仅 `Server`、`Total`、`Idle`。其他导出字段（`MaxOpen`、`MaxIdle`、`IdleHits`、`IdleMisses`、`Evicted`）公开但不是 OTel gauge。

**自定义属性键（SemVer 敏感）：**

| 键 | 位置 |
| --- | --- |
| `memcached.retry_count` | op spans/metrics |
| `memcached.hits` / `memcached.misses` | 非零时 |
| `memcached.request.size` / `memcached.response.size` | 非零时 |
| `memcached.key` | 仅 `WithKeyAttribute` |
| `memcached.attempt` | 重试子 span（`WithRetrySpans`） |
| `memcached.outcome` | 操作和重试尝试 span、`operation.calls` |
| `error.type` | 失败的操作和重试尝试 span、`operation.errors` |
| `pool.state` | 连接 gauge（`total` / `idle`） |
| `db.system.name` / `db.operation.name` / `db.operation.batch.size` | op semconv |
| `server.address` / `server.port` | server 属性 |

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)
