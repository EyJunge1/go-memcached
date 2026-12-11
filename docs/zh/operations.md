# 操作

← [文档](./README.md) · [🇬🇧](../operations.md) | **🇨🇳**

文本协议 Store / Get / GetMulti / Delete / Touch / Incr / Decr——迁移与调试的常规路径。若新项目需要 recache、quiet、opaque、二进制键等标志，请优先 [Meta](./meta.md)。

> [!NOTE]
> 命名已统一：text 与 Meta 均为 `Get`（单键）、`GetMulti`（多键）——见 [Meta](./meta.md)。

- [Store 与 Get](#store-and-get)
- [过期时间](#expiry)
- [CAS](#cas)
- [未命中处理](#miss-handling)
- [多键获取](#multi-get)
- [变更操作](#mutations)
- [值所有权](#value-ownership)
- [固定节点](#pinning-a-node)

## Store and Get

零值 `Item.Mode` / `StoreMode` 表示 **set**（覆盖）——有意的线网默认，不是无效值。
可读性需要时请显式写 `Mode: memcached.StoreSet`。

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

if err := client.Store(ctx, memcached.Item{
	Key:   []byte("key"),
	Value: []byte("value"),
	Exp:   memcached.Relative(30 * time.Second),
}); err != nil {
	return err
}

var got memcached.GetResult
if err := client.Get(ctx, []byte("key"), &got, memcached.GetOpts{}); err != nil {
	return err
}
if !got.Found {
	// cache miss — not an error
	return nil
}
_ = got.Value
```

`Item.Mode` 选择 `set` / `add` / `replace` / `cas` / append / prepend。用 `errors.Is` 检查 store 结果（见 [错误](./errors.md)）。

## Expiry

`Item.Exp` 是线网上的 `Exptime` token：

| 辅助函数 | 含义 |
| --- | --- |
| `0` / `ExptimeNever` | 不过期 |
| `ExptimeImmediate`（`-1`） | 立即过期 |
| `Relative(d)` | 相对 TTL；超过 30 天的 duration 按协议规则转为 Unix 风格 token |
| `Unix(t)` | 绝对 Unix 时间——必须**超出** 30 天相对窗口（否则会被拒绝） |

```go
_ = memcached.Item{Key: []byte("k"), Value: []byte("v"), Exp: memcached.Relative(30 * time.Second)}

exp, err := memcached.Unix(time.Now().Add(time.Hour))
if err != nil {
	return err
}
_ = memcached.Item{Key: []byte("k"), Value: []byte("v"), Exp: exp}
```

> [!TIP]
> `Meta().Store` 总是将 `Item.Exp` 作为 `T` 发送；`Exp` 为零时也会发送 `T0`（永不过期）。`MetaSet.TTL` 为 nil 只表示省略 `T`；普通 meta set/replace 可能默认设为永不过期，而不是保留原有 TTL。文本 `cas` 总是发送 exptime。如何写回 TTL 回显，见 [Meta](./meta.md)。

## CAS

1. 用 `GetOpts{ReturnCAS: true}` 读取（`gets` / `gats`）。
2. 以 `Mode: StoreCAS` 写入并回传 `CAS`。

```go
var got memcached.GetResult
if err := client.Get(ctx, []byte("k"), &got, memcached.GetOpts{ReturnCAS: true}); err != nil {
	return err
}
if !got.Found {
	return nil
}
err = client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreCAS,
	Key:   []byte("k"),
	Value: []byte("v2"),
	CAS:   got.CAS,
	Exp:   memcached.Relative(time.Minute),
})
if errors.Is(err, memcached.ErrExists) { // import "errors"
	// 他人先写入——重试
	return err
}
```

若 meta CAS 还需重新应用 TTL/flags，请优先 `MetaGetItem()` 再 `Meta().Set`（见 [Meta](./meta.md)）。

## Miss handling

> [!IMPORTANT]
> 缓存未命中**不是**方法错误。检查 `Found == false`（text）——不要期望 `Get` / `GetMulti` 返回 `ErrNotFound`。见 [错误](./errors.md)。

```mermaid
sequenceDiagram
  participant App
  participant Client
  participant Server
  App->>Client: Get key
  Client->>Server: get key
  alt hit
    Server-->>Client: VALUE
    Client-->>App: err nil Found true
  else miss
    Server-->>Client: END
    Client-->>App: err nil Found false
  end
```

复用目标结构体（`GetResult`、`[]GetResult`）以减少分配。

## Multi-get

`GetMulti` 按 key 切片索引对齐填充 `dst`。键按路由节点分组后并行获取（见 [集群扇出](./cluster.md#fanout)）。

```mermaid
flowchart LR
  Keys[Keys] --> Group[Group by routed node]
  Group --> N1[Node A wave]
  Group --> N2[Node B wave]
  N1 --> Dst[dst index-aligned]
  N2 --> Dst
```

多节点部分失败时，部分 `dst[i]` 槽位可能仍有数据，同时合并错误非 nil。见 [错误](./errors.md)。

```go
keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
dst := make([]memcached.GetResult, len(keys))
err := client.GetMulti(ctx, keys, dst, memcached.GetOpts{})
for i := range dst {
	if !dst[i].Found {
		continue
	}
	_ = dst[i].Value
}
if err != nil {
	return err
}
```

`GetOpts.ReturnCAS` 使用 `gets`/`gats`。`GetOpts.Touch` 使用 `gat`/`gats`（仅 TCP）。

## Mutations

```go
_ = client.Delete(ctx, []byte("key"), memcached.MutateOpts{})
_ = client.Touch(ctx, []byte("key"), memcached.Relative(time.Minute), memcached.MutateOpts{})

var n uint64
_ = client.Incr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{})
_ = client.Decr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{})
```

文本 `Store`、`Delete` 和 `Touch` 支持 `NoReply`；文本 `Incr`/`Decr` 和文本 `Pipeline`/`Session` 不支持。quiet 批处理请用 `Meta().Batch`（[批处理](./batching.md)）。

> [!WARNING]
> 文本 `noreply`（`Store`、`Delete`、`Touch` 和 `FlushAll`）在发送后**丢弃连接**。若服务端已回复，故障探测仍可发现 `CLIENT_ERROR` / `SERVER_ERROR`。使用 `AdminOpts.NoReply` 的命令会丢弃连接且**不做**故障探测。相比之下，`Meta().Store` 的 `Item.NoReply` 使用 `MetaSet.Quiet`（`q` + `mn`）；交互成功后连接仍可复用。

## Value ownership

> [!WARNING]
> `Item.Value`、`MetaOp.Body`、调用方的 key 与 `Extra` 切片在调用（或 `Pipeline.Run`）返回前为**借用**——进行中勿修改。text `Pipeline` 上：mutate 的 `Extra` 在入队时写入帧（此后可视为已消费）；Get 的 `Extra` 在入队时克隆。Body 仍到 `Run` 别名。`GetMulti` 不会把 key 复制进 `dst`。Cap-reuse：`GetResult.Value` 与 `MetaItem` 的 `Key` / `Value` / `Opaque` / `WireKey`（以及 Stats/Debug 字节字段）仅在再次填充该目标槽位前有效——若需保留字节请复制。`MetaDeferred` 例外：入队时**复制** Key/Body/Opaque/Extra，调用方可立即复用缓冲区。`FillFunc` 返回值在 GetOrFill 内部 Set 返回前为借用。`Item.Extra` 仅用于 text：`Meta().Store` 不会转发 — meta 路径请用 `MetaSet.Extra`。

## Pinning a node

```go
node := client.On(client.Servers()[0])
_ = node.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")})
```

固定节点操作仍使用该节点连接池；不会重新哈希键。
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

