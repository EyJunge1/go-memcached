# 入门

← [指南索引](./README.md) · [English](../getting-started.md) · **简体中文**

使用 memcached 文本协议写入并读取一个缓存值。需要 Go **1.26.0** 或更新版本，以及 `memcached` 可执行文件（例如在 macOS 上运行 `brew install memcached`，在 Debian/Ubuntu 上运行 `sudo apt install memcached`）。

## 1. 启动本地 memcached

在一个终端中以前台模式启动 memcached，仅监听 IPv4 回环地址并禁用 UDP。运行示例期间请保持它运行。

```bash
memcached -l 127.0.0.1 -p 11211 -U 0
```

## 2. 创建 Go 模块

在另一个终端中创建新目录，并安装客户端：

```bash
mkdir memcached-quickstart
cd memcached-quickstart
go mod init example.com/memcached-quickstart
go get github.com/EyJunge1/go-memcached/memcached@v0.4.0
```

## 3. 编写 `main.go`

将以下程序保存为该目录下的 `main.go`：

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/EyJunge1/go-memcached/memcached"
)

func main() {
	client, err := memcached.NewFromAddrs("127.0.0.1:11211")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Store(ctx, memcached.Item{
		Key:   []byte("hello"),
		Value: []byte("world"),
		Exp:   memcached.Relative(time.Minute),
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

## 4. 运行程序

在包含 `go.mod` 和 `main.go` 的目录中运行：

```bash
go run .
```

日志应包含 `value=world`。在第一个终端中按 `Ctrl+C` 可停止 memcached。

缓存未命中时，`got.Found` 为 `false`，方法不会因此返回错误。示例在未命中时退出，是因为它刚写入该键。详见[错误处理](./errors.md)。

## 接下来读什么

| 目标 | 指南 |
| --- | --- |
| TLS、Unix、UDP、认证 | [连接](./connecting.md) |
| 多节点 / 发现 | [集群](./cluster.md) |
| 故障转移、连接生命周期、空闲连接健康检查 | [生产环境](./production.md) |
| Store / Get / GetMulti / CAS / Incr / Decr | [操作](./operations.md) |
| Recache、quiet multi | [Meta](./meta.md) |
| Pipeline 与 session | [批处理](./batching.md) |
| 可选的 `memcachedotel` 模块 | [OpenTelemetry](./otel.md) |
