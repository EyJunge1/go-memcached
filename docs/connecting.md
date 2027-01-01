# Connecting

← [Docs](./README.md)

How to create a client and pick the right transport.

- [Constructors](#constructors)
- [Address formats](#address-formats)
- [Config → New](#config--new)
- [Transports](#transports)
- [TLS](#tls)
- [Auth](#auth)
- [Timeouts](#timeouts)

## Constructors

Choose one constructor. For bare defaults (no failover or idle health pings):

```go
client, err := memcached.NewFromAddrs("localhost:11211")
```

For multi-node production defaults:

```go
client, err := memcached.NewProductionFromAddrs(
	"mc1:11211", "mc2:11211", "mc3:11211",
)
```

For full control:

```go
client, err := memcached.New(memcached.Config{
	Servers: []memcached.Server{{Address: "localhost:11211"}},
})
```

Check `err` before using the client. On success, `defer client.Close()`. Pass a context with a deadline on every call.

> [!TIP]
> Prefer `NewProductionFromAddrs` (or `ApplyProductionDefaults`) for multi-node production — bare `NewFromAddrs` leaves failover and idle health ping off. Details: [Production](./production.md).

## Address formats

`ParseServers` / `NewFromAddrs` accept comma-separated specs:

| Spec | Meaning |
| --- | --- |
| `host:11211` | TCP (default) |
| `tcp4://host:11211` / `tcp6://…` | TCP restricted to IPv4 / IPv6 |
| `unix:///tmp/memcached.sock` or `unix:/tmp/memcached.sock` | Filesystem Unix socket |
| `udp://host:11211` | UDP (restricted command set; see below) |
| `udp4://host:11211` / `udp6://…` | UDP restricted to IPv4 / IPv6 |

```go
servers, err := memcached.ParseServers(`localhost:11211,"unix:///tmp/cache,local.sock"`)
```

Double-quote the entire token when a Unix path contains a comma (Go string literal escaping applies inside the quotes). With `Server{Network: "unix", Address: path}`, pass the path directly, without quotes or a scheme. Unix paths are cleaned lexically before use; abstract Unix sockets (`@name`) are rejected because there is no filesystem permission check for them. `ParseServersContext` lets you cancel or set a deadline for address validation.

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

Use a dedicated client for UDP. Mixing UDP servers with TCP or Unix servers returns `ErrMixedTransport`. TLS and token auth are not supported on UDP (`ErrNotSupported`); an auth configuration that fails argument validation first can return `ErrInvalidArgument`.

> [!WARNING]
> Sessions, text pipelines, and shared streams are not supported over UDP.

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
  Alone --> Limits[Restricted command set]
```

UDP allows `get`, `gets`, `version` (`Version` and `VersionAll`), `me`, `mn`, and `mg` without `N`, `R`, `T`, or `E`. Other commands, including `stats`, `gat`/`gats` (`GetOpts.Touch`), and mutations such as `set`, `add`, `incr`, and `decr`, are rejected with `ErrNotSupported`. See [Supported commands](./commands.md).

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

When configured, text token auth (`-Y`) runs on each new data connection. Set both `Auth.User` and `Auth.Pass` to non-empty tokens. By default the connected peer must use verified TLS, be a loopback TCP peer, or be the configured Unix socket. The same check applies to custom `Transport.Dial` implementations: the returned connection must report its actual peer via `RemoteAddr()`. A configured `localhost` address does not authorize a dialer to connect to a non-loopback plaintext peer.

`Cluster.AutoDiscovery` uses a separate connection to a trusted configuration endpoint. Configured transport TLS still applies, but the client sends `config get cluster` without `Config.Auth` credentials, including on reconnect. Use an endpoint that accepts this command without token authentication. Manual `GetConfig` uses a normal TCP or Unix data connection, not UDP.

> [!CAUTION]
> `Auth.AllowPlaintext: true` explicitly permits sending credentials to other plaintext peers or over unverified TLS. With `TLS.InsecureSkipVerify`, token auth requires this opt-in in addition to `Transport.AllowInsecureTLS`. Prefer verified TLS.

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

| Setting | Default | Notes |
| --- | --- | --- |
| `DialTimeout` | 3s | `0` → default; `TimeoutNone` → context only; other negatives rejected |
| `ReadTimeout` / `WriteTimeout` | 5s | Same |
| `KeepAlive` | Dialer default | `0` → Dialer default; `> 0` → period; **must be ≥ 0**. `TimeoutNone` / negatives rejected — TCP keepalive cannot be disabled via Config |
| `ApplyCacheLatencyTimeouts()` | 100ms | Fail-fast cache paths |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

