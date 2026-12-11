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

任选一种构造方式。使用基础默认配置（不开启故障转移或空闲健康探测）：

```go
client, err := memcached.NewFromAddrs("localhost:11211")
```

使用多节点生产默认配置：

```go
client, err := memcached.NewProductionFromAddrs(
	"mc1:11211", "mc2:11211", "mc3:11211",
)
```

需要完整控制配置时：

```go
client, err := memcached.New(memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
})
```

使用客户端前先检查 `err`。构造成功后使用 `defer client.Close()`。每次调用都应传入带截止时间的 context。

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

UDP 须使用独立客户端。将 UDP 节点与 TCP 或 Unix 节点混用会返回 `ErrMixedTransport`。UDP 不支持 TLS 或 token 认证（`ErrNotSupported`）；认证配置若先未通过参数校验，则可能返回 `ErrInvalidArgument`。

> [!WARNING]
> UDP 不支持 Session、文本 Pipeline 或共享流。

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

通过 `Config.Auth` 使用文本 token 认证（`-Y`），`Auth.User` 和 `Auth.Pass` 都须为非空 token。每次建立新连接时都会执行认证；默认只向通过验证的 TLS 对端、TCP 回环对端或配置中指定的 Unix 套接字发送凭据。自定义 `Transport.Dial` 也须遵循同样的检查：返回的连接必须通过 `RemoteAddr()` 如实报告实际对端。仅在配置中写 `localhost` 并不能授权拨号器连接到非回环的明文对端。

> [!CAUTION]
> `Auth.AllowPlaintext: true` 显式允许向其他明文对端发送凭据，也允许通过未经验证的 TLS 发送凭据。使用 `TLS.InsecureSkipVerify` 时，token 认证需要同时开启 `Auth.AllowPlaintext` 和 `Transport.AllowInsecureTLS`。优先使用经过验证的 TLS。

```go
cfg := memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
	Auth: &memcached.Auth{
		User: "user",
		Pass: "token",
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

