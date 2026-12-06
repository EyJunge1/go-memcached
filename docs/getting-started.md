# Getting started

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/getting-started.md)

End-to-end path from install to a working cache call.

- [Install](#install)
- [Flow](#flow)
- [Minimal program](#minimal-program)
- [Run checklist](#run-checklist)
- [What to read next](#what-to-read-next)

## Requirements

Go **1.26.0** or newer (module `go` directive). The floor tracks the language
features and standard-library APIs this client uses; older toolchains are not
supported.

## Install

```bash
go get github.com/EyJunge1/go-memcached/memcached@v0.3.0
```

> [!TIP]
> Optional OpenTelemetry adapter: [OpenTelemetry](./otel.md) (`memcachedotel` is a separate module). The text Store/Get path below is the **adoption** path; for greenfield work that needs meta flags, start with [Meta](./meta.md).

## Flow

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

## Minimal program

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

> [!IMPORTANT]
> A miss is `Found == false`, **not** a method error. Details: [Errors](./errors.md).

## Run checklist

> [!NOTE]
> 1. Memcached listening on `localhost:11211`  
> 2. `go run .` in a module that depends on `…/memcached`  
> 3. Expect log line `value=world`

<details>
<summary>Multi-node / production instead of bare NewFromAddrs</summary>

```go
client, err := memcached.NewProductionFromAddrs(
	"mc1:11211",
	"mc2:11211",
	"mc3:11211",
)
```

That enables failover, connection lifetimes, and idle health pings. Full guide: [Production](./production.md).

</details>

> [!WARNING]
> Do not treat cache misses as hard failures in app logic — branch on `got.Found`.

## What to read next

| Goal | Guide |
| --- | --- |
| TLS, Unix, UDP, auth | [Connecting](./connecting.md) |
| Several nodes / discovery | [Cluster](./cluster.md) |
| Store / Get / GetMulti / CAS / Incr / Decr | [Operations](./operations.md) |
| Recache, quiet multi | [Meta](./meta.md) |
| Pipelines & sessions | [Batching](./batching.md) |

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Connecting](./connecting.md) · [Operations](./operations.md) · [Commands](./commands.md)
