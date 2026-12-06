# Meta 协议

← [文档](./README.md) · [🇬🇧](../meta.md) | **🇨🇳**

通过 `client.Meta()` 使用类型化 meta 接口。适合需要 recache、vivify、quiet、opaque、二进制键等标志的新项目。文本协议在迁移与调试中仍是一等公民。

- [何时使用 Meta](#when-to-use-meta)
- [Get / Set / Delete](#get--set--delete)
- [未命中与冲突](#misses-and-conflicts)
- [Recache 与 GetOrFill](#recache-and-getorfill)
- [Quiet 多键辅助](#quiet-multi-helpers)
- [Deferred](#deferred)

## When to use Meta

```mermaid
flowchart TB
  Need[Need flags recache quiet opaque binary keys?]
  Need -->|yes| Meta[Meta Client]
  Need -->|no simple cache| Text[Text Store Get]
  Meta --> Advanced[Batch Deferred GetOrFill]
  Text --> Ops[Operations guide]
```

上游长期同时支持两种协议；仅二进制协议已弃用。

## Get / Set / Delete

```go
var res memcached.MetaResult
err := client.Meta().Get(ctx, []byte("key"), &res, memcached.MetaGet{
	Quiet:  true,
	Return: memcached.MetaGetReturn{CAS: true, Value: true},
})
if err != nil {
	return err // transport / parse
}
if err := res.Err(); err != nil {
	return err // protocol status (NF, EX, …)
}
_ = res.Item.Value

err = client.Meta().Set(ctx, []byte("key"), []byte("value"), &res, memcached.MetaSet{
	Return: memcached.MetaSetReturn{CAS: true},
})
```

每次调用的选项始终是结构体（与 text `GetOpts` 同风格）。`MetaGetValue()` / `MetaGetItem()` 为可选预设。Wire `N` 对应 `Vivify` 字段。Wire `T` 对应 MetaGet/MetaSet/MetaDelete/MetaArithmetic 的 `TTL` 字段。`MetaGetReturn.EchoFlags` 仅请求 flags 回显（`f`）；`MetaSet.Flags` 设置 wire `F`。零值 `MetaSet.Mode` / `MetaArithmetic.Mode` 表示 **set** / **incr**（有意默认）。`Extra` 追加原始 token，以兼容未来服务端选项。保留的首字母（拒绝；对 v1 具 SemVer 敏感）是 `b c C D E f F h I J k l L M N O P q R s t T u v x`。回显 TTL（`-1s` 表示永不过期）用 `ExptimeFromEcho` 写回，不要用 `Relative`。`ma` 同时带 Quiet 和 value 回显会被拒绝。`MetaDeferred.Commit` 失败后，waiter 的结果未定义（waiter 不返回槽位结果 — 与 `Meta().Batch` 的部分成功不同）。

`Item.Extra` 目前仅用于 text：`Meta().Store` / `MetaDeferred.Store` 会把 `Item` 映射到 `MetaSet`，**不会**转发 `Item.Extra`。请把 meta 逃逸 token 放在 `MetaSet.Extra`（或类型化 Meta 标志）上。

不带 `T` 的 meta `ms` 保持现有项 TTL 不变；text `cas` 总是发送 exptime。

## Misses and conflicts

> [!IMPORTANT]
> 方法 error = 传输/解析失败。协议未命中与冲突在 `dst` 上（`MetaResult.Status` / `MetaResult.Err()`）。NF **不会**作为方法 error 返回。

## Recache and GetOrFill

```mermaid
sequenceDiagram
  participant App
  participant Meta
  participant Server
  participant Source
  App->>Meta: GetOrFill
  Meta->>Server: mg with Vivify Recache
  alt hit
    Server-->>Meta: VA
    Meta-->>App: value
  else miss and won
    Server-->>Meta: EN Won
    Meta->>Source: fill callback
    Source-->>Meta: fresh bytes
    Meta->>Server: ms
    Meta-->>App: value
  end
```

```go
var res memcached.MetaResult
err := client.Meta().GetOrFill(ctx, []byte("key"), func(_ context.Context, _ []byte) ([]byte, uint32, memcached.Exptime, error) {
	return []byte("fresh"), 0, memcached.Relative(time.Minute), nil
}, &res, memcached.GetOrFillOpts{
	Vivify:  memcached.Relative(30 * time.Second),
	Recache: 10 * time.Second,
})
```

`GetOrFillOpts` 默认：零值 `Vivify` 为 `ExptimeNever`（wire `N0` — create-on-miss 直到淘汰）；零值 `Recache` 省略 `R`；nil `TTL` 省略 TTL 刷新。GetOrFill 总会发送 `N`；用 `Relative`/`Unix` 选有限 TTL，而不是“永不过期”。没有关闭 vivify 的开关。

手动路径：`MetaGet.Vivify` / `MetaGet.Recache`，当 `res.Item.Won` 时 `Set`。

## Quiet multi helpers

`GetMulti` / `StoreMulti` / `DeleteMulti` 是 quiet 多键辅助函数。协议结果写在各 `dst` 槽位；方法 error 仅表示传输/解析失败（与单键 Meta 一致）。`DeleteMissStrict` 时 `DeleteMulti` 还会把未命中 join 进方法 error。

> [!WARNING]
> `DeleteMulti` 必须显式指定 `DeleteMissMode`（`DeleteMissIgnore` 或 `DeleteMissStrict`）。零值为**无效**。

混合 quiet 批处理与 opaque 多路复用见 [批处理](./batching.md)。

## Deferred

`Meta().Deferred(ctx)` 入队 quiet Get/Set/Store/Delete/Arithmetic 以及可选的 Batch-Barrier `Noop`，随后通过 `Commit` 或首个 waiter **一次性提交**。入队时复制键/正文/Opaque/Extra，因而可复用缓冲区。Waiter error 仅为 Commit/传输；协议未命中/冲突在 `MetaResult`（`Status` / `Err()`）上，与 `Meta().Get` 相同。仅 `Store` 返回 `(waiter, error)` — Mode/Extra 映射可经 `itemToMetaSet` 立即失败；Get/Set/Delete/Arithmetic/Noop 只返回 waiter。

> [!NOTE]
> `Commit` 提交 deferred meta 波次。它**不是** Admin `FlushAll`（`flush_all`）。Commit 失败时 waiter 不返回槽位结果（与 `Meta().Batch` 的部分成功不同）。

```go
d := client.Meta().Deferred(ctx)
waitA := d.Get([]byte("a"), memcached.MetaGet{Return: memcached.MetaGetReturn{Value: true}})
waitB := d.Set([]byte("b"), []byte("v"), memcached.MetaSet{})
if err := d.Commit(); err != nil {
	return err
}
resA, err := waitA()
if err != nil {
	return err // 传输错误通常已由 Commit 返回；此处一般为 nil
}
if err := resA.Err(); err != nil {
	return err // 协议状态
}
resB, err := waitB()
_ = resA
_ = resB
```

> [!TIP]
> 建议**先**入队全部操作，再调用一次 `Commit`。过早调用 waiter 会提交批次，降低后续入队的跨操作批处理效果。可复用计划请用 `Prepare`（[批处理](./batching.md)）。

`On(server).Meta().Deferred` 将整个批次固定到单一节点。
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

