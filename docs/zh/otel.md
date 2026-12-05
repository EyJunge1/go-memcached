# OpenTelemetry

← [文档](./README.md) · [🇬🇧](../otel.md) | **🇨🇳**

追踪与指标位于**独立模块**：`github.com/EyJunge1/go-memcached/memcachedotel`（独立 git 标签 `memcachedotel/v…`）。

> [!IMPORTANT]
> 发布耦合：先打 core `memcached/vX.Y.Z`，再更新本模块的 `require` 与 `_instrumentationVersion` 并打 `memcachedotel/vX.Y.Z`。

> [!NOTE]
> 接入应用的 TracerProvider / MeterProvider，然后在 `memcached.New` **之前**调用 `Apply(&cfg)`。

- [接入](#wire-up)
- [你能得到什么](#what-you-get)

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

安装：

```bash
go get github.com/EyJunge1/go-memcached/memcachedotel@v0.3.0
```
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md) · [限制](./limitations.md)

