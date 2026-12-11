# 连接

← [文档](./README.md) · [🇬🇧](../connecting.md) | **🇨🇳**

如何创建客户端并选择合适的传输层。

- [构造函数](#constructors)
- [地址格式](#address-formats)
- [Config → New](#config--new)
- [传输](#transports)
- [TLS](#tls)
- [认证](#auth)
- [超时](#timeouts)

## Constructors

```go
// Bare defaults (no failover / idle health ping).
client, err := memcached.NewFromAddrs("localhost:11211")

// Multi-node production defaults (Failover, MaxLifetime, MaxIdleTime, IdleHealthPing).
client, err := memcached.NewProductionFromAddrs(
	"mc1:11211", "mc2:11211", "mc3:11211",
)

// Full control.
client, err := memcached.New(memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
})
```

务必使用 `defer client.Close()`。每次调用都应传入带截止时间的 context。

> [!TIP]
> 多节点生产环境请优先使用 `NewProductionFromAddrs`（或 `ApplyProductionDefaults`）——裸 `NewFromAddrs` 不会启用故障转移与空闲健康 ping。详见 [生产环境](./production.md)。

## Address formats

`ParseServers` / `NewFromAddrs` 接受逗号分隔的地址说明：

| Spec | 含义 |
| --- | --- |
| `host:11211` | TCP（默认） |
| `tcp4://host:11211` / `tcp6://…` | 仅使用 IPv4 / IPv6 的 TCP |
| `unix:///tmp/memcached.sock` 或 `unix:/tmp/memcached.sock` | 文件系统 Unix 套接字 |
| `udp://host:11211` | UDP（仅支持部分命令；见下文） |
| `udp4://host:11211` / `udp6://…` | 仅使用 IPv4 / IPv6 的 UDP |

```go
servers, err := memcached.ParseServers(`localhost:11211,"unix:///tmp/cache,local.sock"`)
```

Unix 路径包含逗号时，请用双引号包裹整个地址项（引号内采用 Go 字符串转义规则）。使用 `Server{Network: "unix", Address: path}` 时直接提供路径，无需引号或协议前缀。Unix 路径在使用前会按字面规范化；抽象 Unix 套接字（`@name`）无法检查文件系统权限，因此不予接受。`ParseServersContext` 支持取消地址验证或为其设置期限。

## Config → New

```mermaid
flowchart LR
  Servers[Servers] --> Config[Config]
  Transport[Transport] --> Config
  Pool[Pool] --> Config
  Cluster[Cluster] --> Config
  Config --> New[New]
  New --> Client[Client]
  Client --> NodePool[Per-node conn pools]
```

`Config` 是 `New` 的唯一输入。零值使用包默认值（Dial 3s、Read/Write 5s、MaxOpen 100、MaxIdle 10）。使用 `TimeoutNone`（`-1`）可跳过额外截止时间，仅依赖调用方的 context。

## Transports

一个客户端对应一种传输族。混合 UDP 与 TCP/Unix/TLS/Auth 会在校验时失败（`ErrMixedTransport`）。

> [!WARNING]
> UDP 不能与 TCP、Unix、TLS 或 Auth 共用同一 `Client`。UDP 不支持 Session、文本 Pipeline 或共享流。

```mermaid
flowchart TB
  Start[Choose transport] --> TCP[TCP plaintext]
  Start --> Unix[Unix socket]
  Start --> TLS[TCP plus TLS]
  Start --> UDP[UDP only]
  TCP --> OK[Same Client OK]
  Unix --> OK
  TLS --> OK
  UDP --> Alone[Dedicated Client]
  Alone --> Limits[仅支持部分命令]
```

UDP 允许 `get`、`gets`、`version`（`Version` 和 `VersionAll`）、`me`、`mn`，以及不带 `N`、`R`、`T` 或 `E` 的 `mg`。其他命令（包括 `stats`、`gat`/`gats`（`GetOpts.Touch`），以及 `set`、`add`、`incr`、`decr` 等变更命令）会被拒绝并返回 `ErrNotSupported`。见[支持的命令](./commands.md)。

## TLS

```go
cfg := memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
	Transport: memcached.Transport{
		TLS: &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: "localhost",
		},
	},
}
client, err := memcached.New(cfg)
```

当所有服务端都必须使用 TLS 时设置 `RequireTLS`。`AllowInsecureTLS` 仅用于实验室环境的跳过校验场景。

## Auth

通过 `Config.Auth` 使用文本 token 认证（`-Y`）。未使用 TLS 时必须设置 `AllowPlaintext: true`（在 `New` 时校验）。每次新 dial 都会执行认证。

> [!CAUTION]
> 无 TLS 的 Auth 需要 `AllowPlaintext: true`。自定义 `Transport.Dial` 不得静默重定向——明文策略仍由 `Config.Servers` 决定。

```go
cfg := memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
	Auth: &memcached.Auth{
		User:           "user",
		Pass:           "token",
		AllowPlaintext: true, // required when Transport.TLS is nil
	},
}
```

## Timeouts

| Setting | 默认 | 说明 |
| --- | --- | --- |
| `DialTimeout` | 3s | `0` → 默认；`TimeoutNone` → 仅 context；其他负值拒绝 |
| `ReadTimeout` / `WriteTimeout` | 5s | 同上 |
| `KeepAlive` | Dialer 默认 | `0` → Dialer 默认；`> 0` → 周期；**必须 ≥ 0**。`TimeoutNone` / 负值拒绝 — 无法通过 Config 关闭 TCP keepalive |
| `ApplyCacheLatencyTimeouts()` | 100ms | 缓存路径快速失败 |
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

