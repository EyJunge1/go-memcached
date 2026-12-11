# 支持的命令

← [文档](./README.md) · [🇬🇧](../commands.md) | **🇨🇳**

完整 **text + meta** 覆盖（类型化 API，无原始命令透传）。可选 text/meta 选项结构上的 `Extra []string` 追加原始线网 token，以兼容未来服务端标志。

> [!NOTE]
> 未实现 Binary / SASL / TAP。指南：[操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [管理](./admin.md) · [集群](./cluster.md)


| 命令 | 状态 | API 用法 | 说明 |
| --- | --- | --- | --- |
| `set` / `add` / `replace` / `cas` | ✅ | `Store` + `Item.Mode` | flags、`Exptime`、字节；经 `Item.NoReply` 使用 `noreply` |
| `append` / `prepend` | ✅ | `Store` + `StoreAppend` / `StorePrepend` | 线网仍为 Storage 语法的 `0 0`（服务端忽略） |
| `get` / `gets` / `gat` / `gats` | ✅ | `Get` / `GetMulti` + dest + `GetOpts` | `Get` 为单键；`GetMulti` 按索引对齐填充 `dst`；未命中为 `!Found`；`ReturnCAS` → `gets`/`gats`；`Touch` → `gat`/`gats`（TCP 或 Unix 套接字，不支持 UDP） |
| `delete` / `incr` / `decr` / `touch` | ✅ | 类型化；`MutateOpts` / `ArithmeticOpts` | `Delete`/`Touch` 支持 `NoReply` → `noreply`（`Extra` 在前）；`Incr`/`Decr` 接收 `dst *uint64` 和 `ArithmeticOpts`，不支持 `NoReply`；quiet 算术请用 `Meta().Arithmetic` + `q` |
| `mg` / `ms` / `md` / `ma` / `me` / `mn` | ✅ | `Meta().Get` / `Set`/`Store` / `Delete` / `Arithmetic` / `Debug` / `Noop` + dest | 已文档化标志 + `Extra` 逃生舱；响应 extra（`W X Z`）；状态 HD/VA/EN/NF/NS/EX/MN/ME；`q` 总是与 `mn` 配对 |
| Recache | ✅ | `MetaGet.Vivify` / `MetaGet.Recache` / `MetaDelete.Invalidate` | `mg N` / `mg R`（Duration，无 30 天上限）/ `md I T` |
| `Pipeline` / `Meta().Batch` | ✅ | `Pipeline().Store/Get/GetMulti/…Run` / `Meta().Batch` | text 为先写后读、可选每操作结果（无 `noreply`）；`Delete`/`Touch` 与 Store/Get 同形（`opts`，可选 `result *PipelineResult`）；Meta 批处理（`OpMetaBatch`）只对符合条件的 Get 使用 `q`；修改操作仍返回回复 |
| Prepared batch / session | ✅ | `Pipeline().…Prepare` / `Meta().Prepare` / `Client.Session` / `Client.SessionPool` | 可复用自有 text/meta 计划、动态 text 值、租用单节点连接；每计划/session 顺序执行，池提供并行租用 |
| `stats` + subcommands | ✅ | `Stats` / `StatsAll` + dest；Admin `On().StatsSizes` / `StatsReset`；经 `StatsDetail` 的 `detail` | 无参、`items`、`slabs`、`settings`、`conns`；TCP 或 Unix 套接字，不支持 UDP |
| `version` | ✅ | `Version` / `VersionAll` + dest | `Version` 第一个存活节点；`VersionAll` 全部节点 |
| `flush_all` | ✅ | `Admin().On().FlushAll` / `All().FlushAll` | `AllowAdmin` + `AllowFlushAll`；`FlushAllOpts`：`After`（统一延迟）、旧版 `Delay`、`Stagger`（逐节点延迟步长，仅 `All`）三选一；`NoReply` → `noreply` |
| `cache_memlimit` / `verbosity` | ✅ | `Admin().On()` / `All()` | MB + `noreply`；级别 + `noreply` |
| `refresh_certs` | ✅ | `Admin().On().RefreshCerts` | TLS 证书重载；仅 `On` |
| `shutdown` | ✅ | `Admin().On().Shutdown` | `ShutdownImmediate` / `ShutdownGraceful`（零值无效）；不重试；只有完整发出命令后，对端断开才可视为确认 |
| `slabs` / `lru` / `lru_crawler` | ✅ | `Admin().On()` | `reassign`（src `-1`）；`SlabsAutomove` Standby/Normal/Aggressive；`LRUTune` / `LRUMode` / `LRUTempTTL`；enable/disable/sleep/tocrawl/crawl；`metadump`/`mgdump`（`all`/`hash`） |
| `watch` | ✅ | `Admin().On().Watch` | `fetchers` `mutations` `evictions` `connevents` `proxyreqs` `proxyevents` `proxyuser` `deletions`；可堆叠 |
| Token auth `-Y` | ✅ | `Config.Auth` | 每次新 dial 假 `set`；剩余探测使用随机 `__mc_auth_*` 键 |
| UDP framing | ✅ | `udp://` / `udp4` / `udp6` | 8 字节头、单请求数据报、reserved=0；仅支持 `get`、`gets`、`version`（`Version`/`VersionAll`）、`me`、`mn` 及不带 `N`、`R`、`T` 或 `E` 的 `mg` |
| `quit` | 内部使用 | — | 正常关闭 TCP 连接时可尝试发送 `quit`；`Client.Close` 会中止连接，不应依赖它发送 `quit` |
| `SetServers` | ✅ | 需要 `AllowSetServers` | 替换节点列表 |
| `config get cluster` | ✅ | `Cluster.AutoDiscovery` + `ResolverRefresh` / `GetConfig` / `ConfigID` | 在配置端点轮询节点列表（ElastiCache / Memorystore 及兼容实现）；无厂商特定 API 名 |
| `Admin()` | opt-in | `On(server)` / `All()` | 上述全部 admin/ops；`Shutdown` 与节点本地操作需要 `On` |

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [入门](./getting-started.md) · [连接](./connecting.md) · [集群](./cluster.md) · [操作](./operations.md) · [Meta](./meta.md) · [批处理](./batching.md) · [生产环境](./production.md) · [错误](./errors.md) · [管理](./admin.md) · [OpenTelemetry](./otel.md) · [命令](./commands.md)

