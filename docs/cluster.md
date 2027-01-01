# Cluster

← [Docs](./README.md)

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

Default key→node routing is **Rendezvous + XXH3** (not Ketama). Each routing candidate gets a score for the namespaced key; the highest score wins.

```mermaid
flowchart LR
  Key[Key bytes] --> NS[Prepend Cluster.Namespace if set]
  NS --> Candidates{One routing candidate?}
  Candidates -->|Yes| Node[Chosen node]
  Candidates -->|No| Pick[Rendezvous plus XXH3 or custom selector]
  Pick --> Node
  Node --> Pool[Per-node conn pool]
```

`Cluster.Selector` (`ServerSelector.PickServer`) replaces the built-in picker when there is more than one routing candidate. With only one candidate, including after failover filtering, routing selects it directly without calling the selector. `Client.On(server)` pins text/meta key ops to one configured node and bypasses key routing.

> [!IMPORTANT]
> Changing the ring remaps keys. The client does **not** migrate data — plan membership changes carefully.

IP literals use a canonical routing identity. Upgrading from raw-string identities
can remap keys for alternate IP spellings or equivalent family-specific network
names. DNS names remain routing tokens; changing a DNS answer alone does not remap keys.

## Namespaces

`Cluster.Namespace` is prepended before routing and sending the key. Both the built-in picker and a custom selector see the prefixed key, so changing the namespace can change which node is selected. The prefix also applies to pinned operations and counts toward the 250-byte key limit. Whitespace and control bytes are rejected.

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
if err != nil {
	return err
}
defer client.Close()
if err := client.SetServers([]memcached.Server{
	{Address: "mc1:11211"},
	{Address: "mc4:11211"},
}); err != nil {
	return err
}
```

`SetServers(nil)` clears membership. Prefer `NewProductionFromAddrs` or `ApplyProductionDefaults` for multi-node production (see [Production](./production.md)).

## Failover

`FailureLimit: 0` disables quarantine. At the failure limit a node enters quarantine for `QuarantineDuration`. With a zero duration it stays quarantined until a response confirms reachability. `DefaultFailover()` sets two failures, 31 seconds and `Eject: true`. Failures during quarantine do not extend it.

```mermaid
stateDiagram-v2
  [*] --> NotQuarantined
  NotQuarantined --> Quarantined: FailureLimit reached
  Quarantined --> NotQuarantined: Response confirms reachability or quarantine expires
```

A successful operation, a keep-alive protocol error, or `ErrServerError` confirms reachability and clears the failure count. Quarantine expiry also clears the count. Expiry makes the node eligible again without a successful probe. Idle `version` pings (`Pool.IdleHealthPing`) can also contribute to failover tracking.

> [!NOTE]
> `LiveServers()` lists non-quarantined members and `DeadServers()` lists quarantined members, regardless of `Eject`. Key routing skips quarantined nodes only when `Eject` is enabled and a non-quarantined candidate exists. If all candidates are quarantined, key routing can still use the full membership even though `LiveServers()` is empty. Neither list proves reachability; see [Readyz](./production.md#readyz) for an active check.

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

Manual `config get` selects the first live node over TCP or a Unix socket. UDP returns `ErrNotSupported` before dialing. `GetConfigResult.Body` includes the `CONFIG` header and payload, each followed by CRLF, but not the final `END` line:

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

