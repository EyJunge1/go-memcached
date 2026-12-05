# 错误

← [文档](./README.md) · [🇬🇧](../errors.md) | **🇨🇳**

如何区分传输失败与缓存未命中，以及 `Close` 实际会停止什么。

> [!IMPORTANT]
> text 未命中 → `Found == false`。meta 未命中/冲突 → `dst.Err()` / status。方法 `error` 表示传输或解析失败。

- [决策树](#decision-tree)
- [Text 未命中](#text-misses)
- [Meta 状态](#meta-statuses)
- [errors.Is](#errorsis)
- [部分成功](#partial-success)
- [Close](#close)

## Decision tree

```mermaid
flowchart TB
  Call[Call returns] --> MethodErr{Method error non-nil?}
  MethodErr -->|yes| Transport[Transport parse protocol framing]
  MethodErr -->|no| TextOrMeta{Text or Meta?}
  TextOrMeta -->|text Get| Found{Found?}
  Found -->|false| Miss[Cache miss OK]
  Found -->|true| Hit[Use Value]
  TextOrMeta -->|meta| DstErr{dst Err Status}
  DstErr -->|NF EN EX NS| Proto[Protocol miss or conflict]
  DstErr -->|ok| MetaHit[Use Item]
```

## Text misses

`GetOne` / `Get` 在未命中时设置 `Found == false`。它们**不会**将 `ErrNotFound` 作为方法 error 返回。

## Meta statuses

方法 error = 传输/解析失败。协议结果（HD/VA/EN/NF/NS/EX/…）在 `MetaResult` / `MetaItemDebug` 上通过 `Err()` 与 status 字段体现。`GetMulti` / `StoreMulti` 与 `DeferredMeta` waiter 同样：协议在结果上；Commit/传输才是方法/waiter error。`DeleteMissStrict` 的 `DeleteMulti` 会额外把未命中 join 进方法 error。

## errors.Is

```go
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreAdd,
	Key:   []byte("key"),
	Value: []byte("value"),
})
if errors.Is(err, memcached.ErrNotStored) {
	// already exists for add
	return nil
}
```

## Partial success

> [!WARNING]
> 多节点检索中，失败节点波次会清空该波次槽位——但其他节点已成功的槽位在合并 error 非 nil 时仍可能有数据（文档化的部分成功）。

meta pipeline 在 CLIENT_ERROR/SERVER_ERROR 时保留 per-opaque 兄弟项，但在 `ErrMalformedResponse` 或传输失败时清空节点波次。

## Close

`Close` 关闭空闲池化套接字并取消持久扇出 worker。

> [!CAUTION]
> `Close` **不会**中止已检出的单节点调用、临时扇出（`FanoutWorkers == 0`）、`VersionAll` / `StatsAll` / `Admin.All` 广播，或使用 `TimeoutNone` 与不可取消 context 的 Session。`Client.Close` 后调用方仍须关闭 Session。
---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md) · [限制](./limitations.md)

