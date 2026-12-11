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
| `Relative(d)` | 零表示永不过期，负数表示立即过期；不超过 30 天的正时长使用相对秒数（至少 1 秒），超过 30 天则使用当前时间加 `d` 的 Unix 时间戳 |
| `Unix(t)` | 绝对 Unix 时间戳（秒）；接受 `2592001` 至 `math.MaxInt32`（`2147483647`） |

有效的 `Exptime` 值为 `-1`、`0`、相对秒数 `1`–`2592000`，以及 Unix 秒数 `2592001`–`2147483647`。`Relative` 可能产生超出上限的时间戳；命令在编码时会以 `ErrInvalidArgument` 拒绝该值。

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
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreCAS,
	Key:   []byte("k"),
	Value: []byte("v2"),
	CAS:   got.CAS,
	Exp:   memcached.Relative(time.Minute),
})
if errors.Is(err, memcached.ErrExists) { // import "errors"
	// 他人先写入；再次尝试 CAS 前请重新读取。
	return err
}
if err != nil {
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

先检查方法返回的错误，再将 `dst` 当作本次结果使用。出错时，已完成的波次可保留本次结果，失败波次可能清空槽位，而未开始的波次可能在复用的 `dst` 中保留旧的 `Found`、`Value` 和元数据。固定节点和 Session 的 `GetMulti` 也一样。若要使用部分命中结果，请使用新的目标切片或先重置槽位；此时 `Found == false` 仍无法区分未命中、未执行和读取失败。见[错误](./errors.md#partial-success)。

```go
keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
dst := make([]memcached.GetResult, len(keys))
if err := client.GetMulti(ctx, keys, dst, memcached.GetOpts{}); err != nil {
	return err
}
for i := range dst {
	if !dst[i].Found {
		continue
	}
	_ = dst[i].Value
}
```

`GetOpts.ReturnCAS` 使用 `gets`/`gats`。`GetOpts.Touch` 通过流式传输使用 `gat`/`gats`（TCP 或 Unix 套接字，不支持 UDP）。

## Mutations

```go
if err := client.Touch(ctx, []byte("key"), memcached.Relative(time.Minute), memcached.MutateOpts{}); err != nil {
	return err
}
if err := client.Delete(ctx, []byte("key"), memcached.MutateOpts{}); err != nil {
	return err
}

// 计数器键必须已存有无符号十进制数值。
var n uint64
if err := client.Incr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{}); err != nil {
	return err
}
if err := client.Decr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{}); err != nil {
	return err
}
```

文本 `Store`、`Delete` 和 `Touch` 支持 `NoReply`；文本 `Incr`/`Decr` 和文本 `Pipeline`/`Session` 不支持。在 Meta 批处理中，符合条件的 Get 可使用 quiet 模式，但修改操作仍要求回复（见[批处理](./batching.md)）。

> [!WARNING]
> 文本 `noreply`（`Store`、`Delete`、`Touch` 和 `FlushAll`）在发送后**丢弃连接**。若服务端已回复，故障探测仍可发现 `CLIENT_ERROR` / `SERVER_ERROR`。使用 `AdminOpts.NoReply` 的命令会丢弃连接且**不做**故障探测。相比之下，`Meta().Store` 的 `Item.NoReply` 使用 `MetaSet.Quiet`（`q` + `mn`）；交互成功后连接仍可复用。

## Value ownership

> [!WARNING]
> `Item.Value`、`MetaOp.Body`、调用方的 key 与 `Extra` 切片在调用（或 `Pipeline.Run`）返回前为**借用**——进行中勿修改。text `Pipeline` 上：mutate 的 `Extra` 在入队时写入帧（此后可视为已消费）；Get 的 `Extra` 在入队时克隆。Body 仍到 `Run` 别名。`GetMulti` 不会把 key 复制进 `dst`。Cap-reuse：`GetResult.Value` 与 `MetaItem` 的 `Key` / `Value` / `Opaque` / `WireKey`（以及 Stats/Debug 字节字段）仅在再次填充该目标槽位前有效——若需保留字节请复制。`MetaDeferred` 例外：入队时**复制** Key/Body/Opaque/Extra，调用方可立即复用缓冲区。`FillFunc` 返回值在 GetOrFill 内部 Set 返回前为借用。`Item.Extra` 仅用于 text：`Meta().Store` 不会转发 — meta 路径请用 `MetaSet.Extra`。

## Pinning a node

```go
servers := client.Servers()
if len(servers) == 0 {
	return memcached.ErrInvalidAddress
}
node := client.On(servers[0])
if err := node.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")}); err != nil {
	return err
}
```

固定节点操作仍使用该节点连接池；不会重新哈希键。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

