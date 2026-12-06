# Connecting

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/connecting.md)

How to create a client and pick the right transport.

- [Constructors](#constructors)
- [Address formats](#address-formats)
- [Config → New](#config--new)
- [Transports](#transports)
- [TLS](#tls)
- [Auth](#auth)
- [Timeouts](#timeouts)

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

Always `defer client.Close()`. Pass a context with a deadline on every call.

> [!TIP]
> Prefer `NewProductionFromAddrs` (or `ApplyProductionDefaults`) for multi-node production — bare `NewFromAddrs` leaves failover and idle health ping off. Details: [Production](./production.md).

## Address formats

`ParseServers` / `NewFromAddrs` accept comma-separated specs:

| Spec | Meaning |
| --- | --- |
| `host:11211` | TCP (default) |
| `tcp4://host:11211` / `tcp6://…` | Dual-stack forms |
| `unix:///tmp/memcached.sock` | Unix socket |
| `udp://host:11211` | UDP (read-ish only; see below) |

```go
servers, err := memcached.ParseServers("localhost:11211,unix:///tmp/memcached.sock")
```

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

`Config` is the sole input to `New`. Zero values select package defaults (Dial 3s, Read/Write 5s, MaxOpen 100, MaxIdle 10). Use `TimeoutNone` (`-1`) to skip an extra deadline and rely on the caller's context only.

## Transports

One client = one transport family. Mixing UDP with TCP/Unix/TLS/Auth fails validation (`ErrMixedTransport`).

> [!WARNING]
> UDP cannot share a `Client` with TCP, Unix, TLS, or Auth. UDP cannot mutate and cannot use Session.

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
  Alone --> Limits[Gets Version MetaGet without mutate flags]
```

UDP cannot mutate, cannot use Session, and cannot share a client with other transports.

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

Set `RequireTLS` when every server must use TLS. `AllowInsecureTLS` is for lab-only skip-verify setups.

## Auth

Text token auth (`-Y`) via `Config.Auth`. Without TLS you must set `AllowPlaintext: true` (validated at `New`). Auth runs on every new dial.

> [!CAUTION]
> Auth without TLS requires `AllowPlaintext: true`. A custom `Transport.Dial` must not silently redirect — plaintext policy still keys off `Config.Servers`.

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

| Setting | Default | Notes |
| --- | --- | --- |
| `DialTimeout` | 3s | `0` → default; `TimeoutNone` → context only; other negatives rejected |
| `ReadTimeout` / `WriteTimeout` | 5s | Same |
| `KeepAlive` | Dialer default | `0` → Dialer default; `> 0` → period; **must be ≥ 0**. `TimeoutNone` / negatives rejected — TCP keepalive cannot be disabled via Config |
| `ApplyCacheLatencyTimeouts()` | 100ms | Fail-fast cache paths |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

