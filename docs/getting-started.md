# Getting started

← [Guide index](./README.md)

Store and read a value using the memcached text protocol. You’ll need Go **1.26.0** or newer and the `memcached` executable (for example, `brew install memcached` on macOS or `sudo apt install memcached` on Debian/Ubuntu).

## 1. Start memcached locally

In one terminal, start memcached in the foreground on IPv4 loopback, with UDP disabled. Leave it running while you try the example.

```bash
memcached -l 127.0.0.1 -p 11211 -U 0
```

## 2. Create a Go module

In another terminal, create a new directory and install the client from `main`.
This example uses the development API. Go records the resolved revision in `go.mod`.

```bash
mkdir memcached-quickstart
cd memcached-quickstart
go mod init example.com/memcached-quickstart
go get github.com/EyJunge1/go-memcached/memcached@main
```

## 3. Write `main.go`

Save this program as `main.go` in that directory:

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
		TTL:   memcached.ExptimeFromDuration(time.Minute),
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

## 4. Run the program

From the directory containing `go.mod` and `main.go`:

```bash
go run .
```

The log should include `value=world`. To stop memcached, press `Ctrl+C` in the first terminal.

A cache miss sets `got.Found` to `false`; it is not a method error. The example exits on a miss because it just stored the key. See [Errors](./errors.md).

## What to read next

| Goal | Guide |
| --- | --- |
| TLS, Unix, UDP, auth | [Connecting](./connecting.md) |
| Several nodes / discovery | [Cluster](./cluster.md) |
| Failover, connection lifetimes, idle health checks | [Production](./production.md) |
| Store / Get / GetMulti / CAS / Incr / Decr | [Operations](./operations.md) |
| Recache, quiet multi | [Meta](./meta.md) |
| Pipelines & sessions | [Batching](./batching.md) |
| Optional `memcachedotel` module | [OpenTelemetry](./otel.md) |
