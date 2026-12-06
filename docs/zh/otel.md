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

Span 名为 `memcached.` + `OpEvent.Op`（例如 `memcached.get`，`OpMetaGet` 对应 `memcached.meta_get`，`OpMetaBatch` 对应 `memcached.meta_batch`）。指标名（`memcached.client.operation.*`、`memcached.client.pool.*`）视为**稳定**——重命名具有 SemVer 影响。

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

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)
