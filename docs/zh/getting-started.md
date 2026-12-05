# 入门

← [文档](./README.md) · [🇬🇧](../getting-started.md) | **🇨🇳**

从安装到一次可用缓存调用的完整路径。

- [要求](#要求)
- [安装](#安装)
- [流程](#流程)
- [最小示例](#最小示例)
- [运行检查清单](#运行检查清单)
- [接下来读什么](#接下来读什么)

## 要求

Go **1.26.0** 或更新（模块 `go` 指令）。

## 安装

```bash
go get github.com/EyJunge1/go-memcached/memcached@v0.3.0
```

> [!TIP]
> 可选 OpenTelemetry 适配器：[OpenTelemetry](./otel.md)（`memcachedotel` 为独立模块）。下方 text Store/Get 是**采用**路径；需要 meta 标志的新项目请从 [Meta](./meta.md) 开始。

## 流程

```mermaid
sequenceDiagram
  participant App
  participant Client
  participant Memcached
  App->>Client: NewFromAddrs
  App->>Client: Store hello
  Client->>Memcached: set
  Memcached-->>Client: STORED
  App->>Client: Get hello
  Client->>Memcached: get
  Memcached-->>Client: VALUE
  Client-->>App: Found true plus Value
```

## 最小示例

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/EyJunge1/go-memcached/memcached"
)

func main() {
	client, err := memcached.NewFromAddrs("localhost:11211")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Store(ctx, memcached.Item{
		Key:   []byte("hello"),
		Value: []byte("world"),
		Exp:   memcached.Rel(time.Minute),
	}); err != nil {
		log.Fatal(err)
	}

	var got memcached.GetResult
	if err := client.Get(ctx, []byte("hello"), &got, memcached.GetOpts{}); err != nil {
		log.Fatal(err)
	}
	if !got.Found {
		log.Fatal("cache miss")
	}
	log.Printf("value=%s", got.Value)
}
```

> [!IMPORTANT]
> 未命中是 `Found == false`，**不是**方法错误。详情：[错误](./errors.md)。

## 运行检查清单

> [!NOTE]
> 1. Memcached 监听 `localhost:11211`  
> 2. 在依赖 `…/memcached` 的模块中 `go run .`  
> 3. 期望日志 `value=world`

<details>
<summary>多节点 / 生产：不要用裸 NewFromAddrs</summary>

```go
client, err := memcached.NewProductionFromAddrs(
	"mc1:11211",
	"mc2:11211",
	"mc3:11211",
)
```

会启用 failover、连接生命周期与空闲健康检查。完整指南：[生产环境](./production.md)。

</details>

> [!WARNING]
> 不要把缓存未命中当成硬失败 — 用 `got.Found` 分支。

## 接下来读什么

| 目标 | 指南 |
| --- | --- |
| TLS、Unix、UDP、认证 | [连接](./connecting.md) |
| 多节点 / 发现 | [集群](./cluster.md) |
| Store / Get / GetMulti / CAS / Incr / Decr | [操作](./operations.md) |
| Recache、quiet multi | [Meta](./meta.md) |
| Pipeline 与 session | [批处理](./batching.md) |
| 不支持的内容 | [限制](./limitations.md) |

---

> [!NOTE]
> **浏览：** [文档索引](./README.md) · [连接](./connecting.md) · [操作](./operations.md) · [命令](./commands.md) · [限制](./limitations.md)
