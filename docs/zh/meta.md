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
	return err // 本地拒绝或执行失败
}
if err := res.Err(); err != nil {
	return err // 协议状态（NF、EX 等）
}
_ = res.Item.Value

if err := client.Meta().Set(ctx, []byte("key"), []byte("value"), &res, memcached.MetaSet{
	Return: memcached.MetaSetReturn{CAS: true},
}); err != nil {
	return err
}
if err := res.Err(); err != nil {
	return err
}
```

每次调用的选项始终是结构体（与 text `GetOpts` 同风格）。`MetaGetValue()` / `MetaGetItem()` 为可选预设。Wire `N` 对应 `Vivify` 字段。Wire `T` 对应 MetaGet/MetaSet/MetaDelete/MetaArithmetic 的 `TTL` 字段。`MetaGetReturn.EchoFlags` 仅请求 flags 回显（`f`）；`MetaSet.Flags` 设置 wire `F`。零值 `MetaSet.Mode` / `MetaArithmetic.Mode` 表示 **set** / **incr**（有意默认）。`Extra` 追加原始 token，以兼容未来服务端选项。保留的首字母（拒绝；对 v1 具 SemVer 敏感）是 `b c C D E f F h I J k l L M N O P q R s t T u v x`。`ma` 同时带 Quiet 和 value 回显会被拒绝。`MetaDeferred.Commit` 失败后，waiter 的结果未定义（waiter 不返回槽位结果 — 与 `Meta().Batch` 的部分成功不同）。

`Item.Extra` 目前仅用于 text：`Meta().Store` / `MetaDeferred.Store` 会把 `Item` 映射到 `MetaSet`，**不会**转发 `Item.Extra`。请把 meta 逃逸 token 放在 `MetaSet.Extra`（或类型化 Meta 标志）上。

`Meta().Store` 和 `MetaDeferred.Store` 总是将 `Item.Exp` 映射到 `MetaSet.TTL` 并发送 `T`。`Exp` 为零（`ExptimeNever`）时发送 `T0`（永不过期）。调用 `Meta().Set` 时，`MetaSet.TTL` 为 nil 只表示省略 `T`；普通 `ms` 的 set/replace 操作不保证保留原有 TTL，可能默认设为永不过期。

若要写回已读取的 TTL，请先检查 `MetaItem.HasTTL`，再用 `ExptimeFromEcho`（而不是 `Relative`）转换 `MetaItem.TTL`，并显式设置 `MetaSet.TTL`。缺少 TTL 回显不等于 `t0`：`t0` 转换为立即过期（`T-1`），而 `t-1` 表示永不过期（`T0`）。

在 `Meta().Store` 中，`Item.NoReply` 映射为 `MetaSet.Quiet`：客户端发送 `q` 并用 `mn` 作屏障，交互成功后连接可复用。文本 `Store` 的 `Item.NoReply` 则发送 `noreply` 并丢弃连接。

## Misses and conflicts

> [!IMPORTANT]
> 方法 error 报告本地拒绝或执行失败（包括传输、解析和服务端故障）。普通协议未命中与冲突在 `dst` 上（`MetaResult.Status` / `MetaResult.Err()`）。`NF` **不会**作为单次调用的方法 error 返回。

路由和固定节点版本的单操作（`Get`、`Set`、`Store`、`Delete`、`Arithmetic`、`Debug` 和 `Noop`）先检查句柄及已配置的目标（固定节点时），再检查上下文是否已取消，最后校验命令参数。本地参数校验失败不会修改已有目标；开始分发后，单次请求失败则可能清空目标。`Debug` 使用 `MetaItemDebug`，其 `Err()` 只映射协议状态；执行失败由方法返回。

独立调用 `Noop(ctx, dst, flags)` 要求目标非 nil，并向首个存活节点（或显式固定的节点）发送 `mn`。标志无效、可用句柄上的上下文已取消，或句柄/固定节点被拒绝时，不会发送 `mn`，也不会改变已有目标。成功时状态为 `MetaStatusMN`。批处理中的显式 `Noop` 则为所在波次的屏障提供标志，见[批处理](./batching.md#meta-batch)。

## Recache and GetOrFill

```mermaid
sequenceDiagram
  participant App
  participant Meta
  participant Server
  participant Source
  App->>Meta: GetOrFill
  Meta->>Server: mg，带 N 和可选的 R
  alt 带 W 标志且 CAS 非零
    Server-->>Meta: HD 或 VA，带 W 和 CAS
    Meta->>Source: 调用 fill
    Source-->>Meta: 值、flags、TTL
    Meta->>Server: ms，带上回显的 CAS
    Server-->>Meta: ms 结果
    Meta-->>App: dst 保存 ms 结果
  else 带 W 标志但没有可用的 CAS
    Server-->>Meta: mg 结果，带 W 但无非零 CAS
    Meta-->>App: ErrMalformedResponse，不调用 fill
  else 不带 W 标志
    Server-->>Meta: mg 结果（例如 VA 或 EN）
    Meta-->>App: dst 保存 mg 结果
  end
```

是否进入回填流程取决于 `W` 标志（`dst.Item.Won`），而不是 `mg` 的状态本身。若赢得回填资格却没有非零 CAS，则返回 `ErrMalformedResponse`，不调用 `fill`。无论是路由还是固定节点调用，带 CAS 的 Set 都发往签发该 CAS 的节点，而非替代节点。`fill` 失败时，`dst` 保留 Get 结果。若 `ms` 完成，其协议结果（例如 `HD`、`EX` 或 `NS`）会覆盖 `dst` 中的 `mg` 结果；新加载的字节不会通过 `dst.Item.Value` 返回。

```go
var res memcached.MetaResult
if err := client.Meta().GetOrFill(ctx, []byte("key"), func(_ context.Context, _ []byte) ([]byte, uint32, memcached.Exptime, error) {
	return []byte("fresh"), 0, memcached.Relative(time.Minute), nil
}, &res, memcached.GetOrFillOpts{
	Vivify:  memcached.Relative(30 * time.Second),
	Recache: 10 * time.Second,
}); err != nil {
	return err
}
if err := res.Err(); err != nil {
	return err // 例如 CAS 冲突时的 EX
}
```

请单独检查 `res.Item.RecacheBusy`（线路标记 `Z`）：它表示另一个调用方正在回填。即使 `res.Err()` 为 nil，该标记也可能存在，不要把返回的占位值当成新值。

`GetOrFillOpts` 默认：零值 `Vivify` 为 `ExptimeNever`（wire `N0` — create-on-miss 直到淘汰）；零值 `Recache` 省略 `R`；nil `TTL` 省略 TTL 刷新。GetOrFill 总会发送 `N`；用 `Relative`/`Unix` 选有限 TTL，而不是“永不过期”。没有关闭 vivify 的开关。

手动回填：使用 `MetaGet.Vivify` / `MetaGet.Recache` 并请求 CAS 回显。若 `res.Item.Won` 为真且 CAS 非零，将该 CAS 用作 `MetaSet.CompareCAS`，向同一节点写入。

## Quiet multi helpers

`GetMulti` / `StoreMulti` / `DeleteMulti` 按 Meta 批处理波次执行。符合条件的取值操作可使用 quiet；修改操作不发送 `q`，以便逐项返回状态（`StoreMulti` 忽略 `Item.NoReply`）。路由和固定节点版本都要求 `dst` 与输入等长；本地校验失败时不修改 `dst`。方法 error 报告本地拒绝或执行失败，普通协议结果保留在各 `dst` 槽位。`DeleteMissStrict` 时，`DeleteMulti` 还会把协议未命中合并到方法 error，但不会重复合并槽位执行错误。

> [!WARNING]
> `DeleteMulti` 必须显式指定 `DeleteMissMode`（`DeleteMissIgnore` 或 `DeleteMissStrict`）。零值为**无效**。

即使输入为空，路由版本也先要求非空路由快照，再检查上下文；固定节点版本先解析已配置的目标。空切片不能跳过这些检查。混合 quiet 批处理与 opaque 多路复用见[批处理](./batching.md)。

## Deferred

`Meta().Deferred(ctx)` 将 Get/Set/Store/Delete/Arithmetic 和可选的批次屏障 `Noop` 入队，随后通过 `Commit` 或首个 waiter **一次性提交**。Deferred 遵循 `Meta().Batch` 的线路规则：符合条件的取值操作可使用 quiet 模式；修改操作不发送 `q`，以便获取返回状态。入队时复制键/正文/Opaque/Extra，因而可复用缓冲区。Waiter error 报告 Commit 失败（包括本地拒绝）；协议未命中/冲突在 `MetaResult`（`Status` / `Err()`）上，与 `Meta().Get` 相同。仅 `Store` 返回 `(waiter, error)` — 不支持的 `Item.Mode` 可在入队时立即报错；Get/Set/Delete/Arithmetic/Noop 只返回 waiter。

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
if err != nil {
	return err
}
if err := resB.Err(); err != nil {
	return err
}
_ = resA.Item.Value
```

> [!TIP]
> 建议**先**入队全部操作，再调用一次 `Commit`。过早调用 waiter 会提交已入队的操作。之后的入队请求会被拒绝：对应的 waiter 会返回匹配 `ErrInvalidArgument` 的错误。可复用计划请用 `Prepare`（[批处理](./batching.md)）。

`On(server).Meta().Deferred` 将整个批次固定到单一节点。

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

