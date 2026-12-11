# Cluster

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/cluster.md)

How keys land on nodes, how membership changes, and how failover works.

- [Routing](#routing)
- [Namespaces](#namespaces)
- [Membership](#membership)
- [Failover](#failover)
- [Discovery](#discovery)
- [AutoDiscovery recipe](#autodiscovery-recipe)
- [GetConfig and ConfigID](#getconfig-and-configid)
- [Fanout](#fanout)

## Routing

Default key→node routing is **Rendezvous + XXH3** (not Ketama). Each live node gets a score for the key; the highest score wins.

```mermaid
flowchart LR
  Key[Key bytes] --> NS[Optional Cluster.Namespace]
  NS --> Pick[Rendezvous plus XXH3]
  Pick --> Node[Chosen node]
  Node --> Pool[Per-node conn pool]
  Selector[Custom Cluster.Selector] -.-> Pick
```

`Cluster.Selector` replaces the built-in picker when set. `Client.On(server)` pins text/meta key ops to one configured node (bypass routing for that call chain).

> [!IMPORTANT]
> Changing the ring remaps keys. The client does **not** migrate data — plan membership changes carefully.

IP literals use a canonical routing identity. Upgrading from raw-string identities
can remap keys for alternate IP spellings or equivalent family-specific network
names. DNS names remain routing tokens; changing a DNS answer alone does not remap keys.

## Namespaces

`Cluster.Namespace` is prepended on the wire only. It counts toward the 250-byte key limit. Whitespace and control bytes are rejected.

## Membership

```go
cfg := memcached.Config{
	Servers: []memcached.Server{
		{Address: "mc1:11211"},
		{Address: "mc2:11211"},
		{Address: "mc3:11211"},
	},
	AllowSetServers: true, // required before SetServers / discovery refresh
	Failover:        memcached.DefaultFailover(),
}
client, err := memcached.New(cfg)
// …
if err := client.SetServers([]memcached.Server{
	{Address: "mc1:11211"},
	{Address: "mc4:11211"},
}); err != nil {
	return err
}
```

`SetServers(nil)` clears membership. Prefer `NewProductionFromAddrs` or `ApplyProductionDefaults` for multi-node production (see [Production](./production.md)).

## Failover

Zero `Failover` disables the feature. `DefaultFailover()` restores the multi-node policy: 2 failures → quarantine for `RetryAfter`, then `DeadAfter`, with `Eject` removing the node from live picker snapshots.

```mermaid
stateDiagram-v2
  [*] --> Live
  Live --> Quarantine: FailureLimit reached
  Quarantine --> Live: request succeeds
  Quarantine --> Dead: DeadAfter elapsed
  Dead --> Live: later request succeeds
  Quarantine --> Ejected: Eject true and removed from live snapshot
```

Use `LiveServers()` / `DeadServers()` for readiness checks. Idle `version` pings (`Pool.IdleHealthPing`) also probe nodes into quarantine.

> [!NOTE]
> `LiveServers()` always omits quarantined members. Routing (`liveAddrs`) only ejects them when `Failover.Eject` is true (`DefaultFailover` sets `Eject: true`). With `Eject: false`, Readyz can look empty while ordinary routed ops may still hit quarantined nodes. If every candidate is quarantined, routing temporarily uses the full membership again while `LiveServers()` stays empty.

## Discovery

Two refresh modes (both need `AllowSetServers`):

1. **DNS / spec refresh** — `Cluster.ResolverRefresh` re-resolves `ResolveSpec` (or the formatted server list, including any explicit IPv4/IPv6 family).
2. **AutoDiscovery** — with `ResolverRefresh >= 1s`, poll `config get cluster` on a config endpoint (ElastiCache / Memorystore / compatible). After the first accepted config, only a strictly higher `ConfigID` can update membership.

Consecutive periodic failures back off exponentially with jitter, never polling more often than `ResolverRefresh` and never waiting more than five minutes unless `ResolverRefresh` itself is longer. A successful poll restores the base interval. Lookup and config-endpoint I/O are time-bounded and canceled by `Close()`.

```mermaid
sequenceDiagram
  participant App
  participant Client
  participant ConfigEndpoint
  App->>Client: New with AutoDiscovery
  Client->>ConfigEndpoint: config get cluster
  ConfigEndpoint-->>Client: nodes plus ConfigID
  Client-->>App: Client ready
  loop ResolverRefresh
    Client->>ConfigEndpoint: config get cluster
    ConfigEndpoint-->>Client: ConfigID
    alt ConfigID increased
      Client->>Client: SetServers apply
    end
  end
```

> [!WARNING]
> On eager AutoDiscovery failure, `New` may still return a client seeded from `Servers` plus a recorded `ResolverErr()` — check that in production readiness.

## AutoDiscovery recipe

ElastiCache / Memorystore / compatible config endpoint:

```go
cfg := memcached.Config{
	// Seed used if the first eager resolve fails; replaced on success.
	Servers:         []memcached.Server{{Address: "config-endpoint.example:11211"}},
	AllowSetServers: true,
	Failover:        memcached.DefaultFailover(),
	Cluster: memcached.Cluster{
		AutoDiscovery:   true,
		ResolverRefresh: 10 * time.Second, // must be >= 1s
		ResolveSpec:     "config-endpoint.example:11211",
	},
}
client, err := memcached.New(cfg)
if err != nil {
	return err
}
defer client.Close()

if err := client.ResolverErr(); err != nil {
	// still usable on seed; surface in Readyz
	log.Printf("discovery: %v", err)
}
```

The first successfully applied config establishes the client's watermark, even if its ID is zero. A lower ID, or the same ID with a different node set, leaves membership unchanged and surfaces `ErrDiscoveryConfigID` via `ResolverErr()`. An identical node set at the same ID is a successful no-op. If the endpoint intentionally resets its numbering (for example, after a cluster replacement), verify the endpoint and create a replacement client; `SetServers` does not reset the watermark.

With built-in rendezvous routing, a higher ID that only reorders the discovered nodes commits the ID but keeps the current server order and sessions. Explicit `SetServers` and spec changes still honor supplied order, and custom selectors receive the new order when discovery applies a higher ID.

## GetConfig and ConfigID

Manual one-shot `config get` (first live node):

```go
var cfg memcached.GetConfigResult
if err := client.GetConfig(ctx, "cluster", &cfg); err != nil {
	return err
}
_ = cfg.Body // raw payload
```

`Client.ConfigID()` returns the last **committed** auto-discovery ConfigID, or `0` when discovery is off or nothing has committed yet. Since zero is also a valid committed ID, do not use `ConfigID() == 0` alone as a readiness check.

## Fanout

Multi-key `Get` and broadcasts group work per node. `Cluster.FanoutWorkers > 0` keeps a bounded persistent worker pool; `0` (default) uses one temporary goroutine per participating node.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)

