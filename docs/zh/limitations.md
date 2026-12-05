# 限制

← [文档](./README.md) · [🇬🇧](../limitations.md) | **🇨🇳**

本客户端涵盖什么——以及有意不涵盖什么。

- [已支持面](#supported-surface)
- [未实现](#not-implemented)
- [传输约束](#transport-constraints)
- [行为注意点](#behavioral-gotchas)

## Supported surface

完整类型化覆盖 memcached **text** 与 **meta** 协议（见 [命令](./commands.md)）。上游将 text + meta 视为长期面；binary 已弃用。

稳定性类别（自 **v1** 起的 SemVer 承诺）：

| 类别 | 示例 | 承诺 |
| --- | --- | --- |
| Core | `New*`、Config、text Store/`Get`/`GetMulti`/Delete/Touch/Incr/Decr、`Meta()`、Session、Pipeline、Observer | 自 v1 起 **SemVer 稳定** — 破坏性变更需 major |
| Ops-plane | `Admin()`（Watch/Dump/LRU/Slabs/…、`FlushAll`），需 `AllowAdmin` / `AllowFlushAll` | 可在 **minor** 中变更，并写入 CHANGELOG |
| Advanced / escape | `Extra`/`WithExtra`、`Pool.SharedStreams`、原始 `GetConfig`、`ParseStats*` 辅助函数 | 可在 **minor** 中变更，并写入 CHANGELOG |

`Extra` / `WithExtra`：已被类型化 meta 字段占用的首字母 **保留**（会拒绝）。除此之外的 token 内容 **非 SemVer** — 用于前向兼容的服务端选项。

打 v1 标签前请运行 `make gorelease`，并保留 apidiff baseline，以便发现意外的导出 API 漂移。

## Not implemented

> [!NOTE]
> 以下属于设计上的范围外——并非遗漏的 TODO。

| 功能 | 状态 |
| --- | --- |
| Binary protocol | 未实现（上游已弃用） |
| SASL | 未实现（支持 token 认证 `-Y`） |
| TAP | 未实现 |
| VBucket / range ops | 未实现 |
| Raw command passthrough | 未实现（请用类型化 API + `Extra` / `WithExtra`） |

## Transport constraints

> [!WARNING]
> 一个 `Client` 对应一种传输族。UDP 不能与 TCP、Unix、TLS 或 Auth 混用（`ErrMixedTransport`）。

| 约束 | 说明 |
| --- | --- |
| UDP | 无变更、无 Session；读取受限（Get/`gets`/Version/`me`/`mn`，无 mutate 标志的 `mg`） |
| Stats / Get+Touch | 需要 TCP |
| 无 TLS 的 Auth | 需要 `Auth.AllowPlaintext` |
| 自定义 `Transport.Dial` | 信任边界——不得静默重定向（认证策略键 off `Config.Servers`） |

## Behavioral gotchas

| 主题 | 指南 |
| --- | --- |
| 未命中结果取决于动词（Get→Found；Delete/Incr/Touch→ErrNotFound；Meta 在 `dst`） | [错误](./errors.md#outcome-matrix) |
| 值所有权 / 借用缓冲区（含 Keys/`Extra`） | [操作](./operations.md#value-ownership) |
| 环变更重映射键（无迁移） | [集群](./cluster.md#routing) |
| text Pipeline/Session 上的 quiet noreply | [批处理](./batching.md) |
| 管理 / `FlushAll` 需显式开启（不是 Deferred `Commit`） | [管理](./admin.md) |
| `Close` 与 SharedStreams / Session | [错误](./errors.md#close) |

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md) · [限制](./limitations.md)
