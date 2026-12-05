# Migrating (pre-v1 API polish)

← [Docs](./README.md) · **🇬🇧**

Breaking renames and behavior tweaks on the way to a later v1 freeze. Apply these when upgrading past the polish release.

## Renames

| Old | New |
| --- | --- |
| `MetaClient.GetOne` / `NodeMetaClient.GetOne` | `Get` |
| `MetaClient.PreparePipeline` / `NodeMetaClient.PreparePipeline` | `Prepare` |
| `MetaGet.WithTTL()` (echo remaining TTL) | `WithReturnTTL()` |
| `MetaArithmetic.WithTTLEcho()` | `WithReturnTTL()` |
| `ErrCacheMiss` | `ErrNotFound` |
| `ErrCASConflict` | `ErrExists` |
| `ErrMalformedKey` | `ErrInvalidKey` |

Unchanged: text `Client.Get` / `GetOne`, text `Pipeline.Prepare`, Meta `Set` / `Store`, MetaSet/Delete/Arithmetic `WithTTL(exp)` (set wire `T`).

OTel option name in docs was corrected to `WithKeyAttribute` (API was already that name).

## Behavior

- **`StoreMulti`:** Protocol outcomes (NS/EX/…) stay on `dst` only. Method error is transport/parse — same as `GetMulti`.
- **`DeferredMeta` waiters:** Protocol miss/conflict on `MetaResult` (`Status` / `Err()`). Waiter error is Flush/transport only.
- **Unbound `AdminNode` / `AdminBroadcast`:** `ErrClosed` (was `ErrAdminNotEnabled`). `Client.Admin()` without `AllowAdmin` still returns `ErrAdminNotEnabled`.

## Still dual-stack

Text and Meta remain parallel first-class APIs. Text `Get` = multi-key; Meta `Get` = single-key + `GetMulti`. Text Pipeline = builder; Meta Pipeline = one-shot batch.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Errors](./errors.md)
