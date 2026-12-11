# 集群

← [文档](./README.md) · [🇬🇧](../cluster.md) | **🇨🇳**

键如何落到节点、成员如何变化以及故障转移如何工作。

- [路由](#routing)
- [命名空间](#namespaces)
- [成员](#membership)
- [故障转移](#failover)
- [发现](#discovery)
- [AutoDiscovery 示例](#autodiscovery-recipe)
- [GetConfig 与 ConfigID](#getconfig-and-configid)
- [扇出](#fanout)

## Routing

默认 key→node 路由为 **Rendezvous + XXH3**（非 Ketama）。每个存活节点对键计算得分；最高分获胜。

```mermaid
flowchart LR
  Key[Key bytes] --> NS[Optional Cluster.Namespace]
  NS --> Pick[Rendezvous plus XXH3]
  Pick --> Node[Chosen node]
  Node --> Pool[Per-node conn pool]
  Selector[Custom Cluster.Selector] -.-> Pick
```

设置 `Cluster.Selector` 后会替换内置选择器。`Client.On(server)` 将 text/meta 键操作固定到某一配置节点（该调用链绕过路由）。

> [!IMPORTANT]
> 更改环会重映射键。客户端**不会**迁移数据——请谨慎规划成员变更。

IP 字面量使用规范化后的路由标识。从使用原始字符串标识的版本升级时，使用不同 IP 写法或等效网络类型的节点可能导致键重映射。DNS 名称本身仍是路由标识；仅变更 DNS 解析结果不会重映射键。

## Namespaces

`Cluster.Namespace` 仅在线上前缀追加。其长度计入 250 字节键上限。空白与控制字节会被拒绝。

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

`SetServers(nil)` 清空成员。多节点生产环境请优先 `NewProductionFromAddrs` 或 `ApplyProductionDefaults`（见 [生产环境](./production.md)）。

## Failover

零值 `Failover` 会关闭该功能。`DefaultFailover()` 恢复多节点策略：2 次失败 → 隔离 `RetryAfter`，再 `DeadAfter`；`Eject` 将节点从存活选择器快照中移除。

```mermaid
stateDiagram-v2
  [*] --> Live
  Live --> Quarantine: FailureLimit reached
  Quarantine --> Live: request succeeds
  Quarantine --> Dead: DeadAfter elapsed
  Dead --> Live: later request succeeds
  Quarantine --> Ejected: Eject true and removed from live snapshot
```

就绪检查使用 `LiveServers()` / `DeadServers()`。空闲 `version` ping（`Pool.IdleHealthPing`）也会将节点探入隔离状态。

> `LiveServers()` 始终省略被隔离的成员。路由（`liveAddrs`）仅在 `Failover.Eject` 为 true 时把它们从存活快照中去掉（`DefaultFailover` 设置 `Eject: true`）。`Eject: false` 时，就绪检查可以是空的，而普通路由仍可能打到隔离节点。如果每个候选都被隔离，路由会暂时再用全部成员，而 `LiveServers()` 保持为空。

## Discovery

两种刷新模式（均需 `AllowSetServers`）：

1. **DNS / 地址说明刷新** — `Cluster.ResolverRefresh` 重新解析 `ResolveSpec`（未设置时，使用格式化后的服务器列表并保留指定的 IPv4 或 IPv6 协议族）。
2. **AutoDiscovery** — 当 `ResolverRefresh >= 1s` 时，在配置端点轮询 `config get cluster`（ElastiCache / Memorystore 及兼容实现）。首次接受配置后，仅接受 `ConfigID` 更高的成员更新。

周期刷新连续失败时，采用带抖动的指数退避，间隔不低于 `ResolverRefresh`，上限为五分钟（若 `ResolverRefresh` 本身更长，则使用该间隔）。刷新成功后恢复基本间隔。地址查询和配置端点 I/O 均有时限，`Close()` 会取消它们。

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
> 主动 AutoDiscovery 失败时，`New` 仍可能返回用 `Servers` 播种的客户端并记录 `ResolverErr()`——生产就绪检查中请留意。

## AutoDiscovery recipe

ElastiCache / Memorystore 及兼容配置端点：

```go
cfg := memcached.Config{
	// 首次主动解析失败时用作种子；成功后会被替换。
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
	// 仍可在种子上工作；在 Readyz 中暴露
	log.Printf("discovery: %v", err)
}
```

首次成功应用的配置会建立客户端的版本基准，即使 ID 为 `0`。若收到更低的 ID，或相同 ID 对应不同的节点集合，客户端保留当前成员，并通过 `ResolverErr()` 报告 `ErrDiscoveryConfigID`。相同 ID 和相同节点集合视为成功但不更新。如果端点主动重置编号（例如替换集群后），请确认端点后创建新客户端；`SetServers` 不会重置版本基准。

使用内置 rendezvous 路由时，如果更高的 ID 只改变发现节点的顺序，客户端会提交该 ID，但保留当前服务器顺序和会话。显式 `SetServers` 和地址说明的更新仍采用指定顺序；使用自定义选择器时，发现更高 ID 后也会采用新顺序。

## GetConfig and ConfigID

手动一次性 `config get`（首个存活节点）：

```go
var cfg memcached.GetConfigResult
if err := client.GetConfig(ctx, "cluster", &cfg); err != nil {
	return err
}
_ = cfg.Body // raw payload
```

`Client.ConfigID()` 返回最近一次**已提交**的自动发现 ConfigID；未开启发现或尚无提交时为 `0`。由于 `0` 也是有效的已提交 ID，请勿仅凭 `ConfigID() == 0` 判断是否就绪。

## Fanout

多键 `Get` 与广播按节点分组工作。`Cluster.FanoutWorkers > 0` 使用有界持久 worker 池；`0`（默认）为每个参与节点临时起一个 goroutine。
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

