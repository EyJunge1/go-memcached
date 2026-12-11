# 文档

← [项目首页](../../README.zh.md) · [English](../README.md) · **简体中文**

[![pkg.go.dev](https://pkg.go.dev/badge/github.com/EyJunge1/go-memcached/memcached.svg)](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)
[![Go](https://img.shields.io/badge/Go-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![memcached](https://img.shields.io/badge/memcached-text%20%2B%20meta-blueviolet?style=flat-square)](./commands.md)

**go-memcached** 使用指南。API 签名见 [pkg.go.dev](https://pkg.go.dev/github.com/EyJunge1/go-memcached/memcached)。

## 学习路径

- **首次调用缓存：** [入门](./getting-started.md) → [连接](./connecting.md) → [操作](./operations.md)
- **进阶命令：** [Meta](./meta.md) → [批处理](./batching.md)

## 目录

| # | 指南 | 主题 |
| --- | --- | --- |
| 1 | [入门](./getting-started.md) | 安装 + 最小 Store/Get |
| 2 | [连接](./connecting.md) | Dial、TLS、认证、传输 |
| 3 | [集群](./cluster.md) | 路由、故障转移、AutoDiscovery |
| 4 | [操作](./operations.md) | Store、Get、GetMulti、CAS、过期、Incr/Decr |
| 5 | [Meta](./meta.md) | Recache、vivify、Deferred、quiet multi |
| 6 | [批处理](./batching.md) | Pipeline、session、SharedStreams |
| 7 | [生产环境](./production.md) | 连接池、健康检查、Readyz |
| 8 | [错误](./errors.md) | Miss vs error、Close |
| 9 | [管理](./admin.md) | 可选运维接口 |
| 10 | [OpenTelemetry](./otel.md) | 追踪与指标 |
| 11 | [命令](./commands.md) | 完整 text + meta 覆盖 |

## 快速入口

> [!IMPORTANT]
> **多节点生产：** [集群](./cluster.md) → [生产环境](./production.md) → [错误](./errors.md)（miss vs failure）。

> [!WARNING]
> **Admin/`FlushAll`/`SetServers` 前：** 阅读 [管理](./admin.md) 开关（`AllowAdmin` / `AllowFlushAll`）以及 [集群](./cluster.md) 中的 `AllowSetServers`（环重映射不迁移数据）。

> [!CAUTION]
> **UDP / Auth / Ownership：** 易踩坑 — 见 [连接](./connecting.md) 与 [操作](./operations.md#value-ownership)。
