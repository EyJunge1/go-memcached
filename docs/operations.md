# Operations

← [Docs](./README.md) · **🇬🇧** | [🇨🇳](./zh/operations.md)

Text-protocol Store / Get / GetMulti / Delete / Touch / Incr / Decr — the usual path for adoption and debugging. Prefer [Meta](./meta.md) for greenfield work that needs flags (recache, quiet, opaque, binary keys).

> [!NOTE]
> Naming is unified: `Get` is single-key, `GetMulti` is multi-key on both text and Meta — see [Meta](./meta.md).

- [Store and Get](#store-and-get)
- [Expiry](#expiry)
- [CAS](#cas)
- [Miss handling](#miss-handling)
- [Multi-get](#multi-get)
- [Mutations](#mutations)
- [Value ownership](#value-ownership)
- [Pinning a node](#pinning-a-node)

## Store and Get

Zero `Item.Mode` / `StoreMode` means **set** (overwrite) — intentional wire default, not invalid.
Prefer an explicit `Mode: memcached.StoreSet` when readability matters.

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

if err := client.Store(ctx, memcached.Item{
	Key:   []byte("key"),
	Value: []byte("value"),
	Exp:   memcached.Relative(30 * time.Second),
}); err != nil {
	return err
}

var got memcached.GetResult
if err := client.Get(ctx, []byte("key"), &got, memcached.GetOpts{}); err != nil {
	return err
}
if !got.Found {
	// cache miss — not an error
	return nil
}
_ = got.Value
```

`Item.Mode` selects `set` / `add` / `replace` / `cas` / append / prepend. Check store outcomes with `errors.Is` (see [Errors](./errors.md)).

## Expiry

`Item.Exp` is an `Exptime` wire token:

| Helper | Meaning |
| --- | --- |
| `0` / `ExptimeNever` | No expiry |
| `ExptimeImmediate` (`-1`) | Expire immediately |
| `Relative(d)` | Relative TTL; durations beyond 30 days become Unix-style tokens per protocol rules |
| `Unix(t)` | Absolute Unix time — must be **outside** the 30-day relative window (otherwise rejected) |

```go
_ = memcached.Item{Key: []byte("k"), Value: []byte("v"), Exp: memcached.Relative(30 * time.Second)}

exp, err := memcached.Unix(time.Now().Add(time.Hour))
if err != nil {
	return err
}
_ = memcached.Item{Key: []byte("k"), Value: []byte("v"), Exp: exp}
```

> [!TIP]
> `Meta().Store` always sends `Item.Exp` as `T`, including `T0` (no expiration) when `Exp` is zero. A nil `MetaSet.TTL` only omits `T`; ordinary meta set/replace may default to no expiry instead of keeping the existing TTL. Text `cas` always sends exptime. See [Meta](./meta.md) for how to re-apply a TTL echo.

## CAS

1. Read with `GetOpts{ReturnCAS: true}` (`gets` / `gats`).
2. Write with `Mode: StoreCAS` and the echoed `CAS`.

```go
var got memcached.GetResult
if err := client.Get(ctx, []byte("k"), &got, memcached.GetOpts{ReturnCAS: true}); err != nil {
	return err
}
if !got.Found {
	return nil
}
err = client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreCAS,
	Key:   []byte("k"),
	Value: []byte("v2"),
	CAS:   got.CAS,
	Exp:   memcached.Relative(time.Minute),
})
if errors.Is(err, memcached.ErrExists) { // import "errors"
	// someone else won — retry
	return err
}
```

For meta CAS that also re-applies TTL/flags, prefer `MetaGetItem()` then `Meta().Set` (see [Meta](./meta.md)).

## Miss handling

> [!IMPORTANT]
> A cache miss is **not** a method error. Check `Found == false` (text) — do not expect `ErrNotFound` from `Get` / `GetMulti`. See [Errors](./errors.md).

```mermaid
sequenceDiagram
  participant App
  participant Client
  participant Server
  App->>Client: Get key
  Client->>Server: get key
  alt hit
    Server-->>Client: VALUE
    Client-->>App: err nil Found true
  else miss
    Server-->>Client: END
    Client-->>App: err nil Found false
  end
```

Reuse destination structs (`GetResult`, `[]GetResult`) to avoid allocations.

## Multi-get

`GetMulti` fills `dst` index-aligned with the key slice. Keys are grouped by node, then fetched in parallel (see [Cluster fanout](./cluster.md#fanout)).

```mermaid
flowchart LR
  Keys[Keys] --> Group[Group by routed node]
  Group --> N1[Node A wave]
  Group --> N2[Node B wave]
  N1 --> Dst[dst index-aligned]
  N2 --> Dst
```

On a partial multi-node failure, some `dst[i]` slots may still be populated while the joined error is non-nil. See [Errors](./errors.md).

```go
keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
dst := make([]memcached.GetResult, len(keys))
err := client.GetMulti(ctx, keys, dst, memcached.GetOpts{})
for i := range dst {
	if !dst[i].Found {
		continue
	}
	_ = dst[i].Value
}
if err != nil {
	return err
}
```

`GetOpts.ReturnCAS` uses `gets`/`gats`. `GetOpts.Touch` uses `gat`/`gats` (TCP-only).

## Mutations

```go
_ = client.Delete(ctx, []byte("key"), memcached.MutateOpts{})
_ = client.Touch(ctx, []byte("key"), memcached.Relative(time.Minute), memcached.MutateOpts{})

var n uint64
_ = client.Incr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{})
_ = client.Decr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{})
```

Text `Store`, `Delete`, and `Touch` accept `NoReply`; text `Incr`/`Decr` and text `Pipeline`/`Session` do not. Use `Meta().Batch` for quiet batches ([Batching](./batching.md)).

> [!WARNING]
> Text `noreply` (`Store`, `Delete`, `Touch`, and `FlushAll`) **discards the connection** after send. A fault probe still surfaces `CLIENT_ERROR` / `SERVER_ERROR` when the server already replied. Commands using `AdminOpts.NoReply` discard **without** a fault probe. In contrast, `Item.NoReply` on `Meta().Store` uses `MetaSet.Quiet` (`q` + `mn`); a successful exchange leaves the connection reusable.

## Value ownership

> [!WARNING]
> `Item.Value`, `MetaOp.Body`, call keys, and `Extra` slices are **borrowed** until the call (or `Pipeline.Run`) returns — do not mutate them while the op is in flight. On text `Pipeline`, mutate `Extra` is encoded into the frame at enqueue (safe to treat as consumed then); Get `Extra` is cloned at enqueue. Bodies stay aliased until `Run`. `GetMulti` does not copy keys into `dst`. Cap-reuse: `GetResult.Value` and `MetaItem` `Key` / `Value` / `Opaque` / `WireKey` (plus Stats/Debug byte fields) stay valid only until that destination slot is filled again — copy if you need to keep the bytes. `MetaDeferred` is the exception: it **copies** Key/Body/Opaque/Extra at enqueue so callers may reuse buffers immediately. `FillFunc` return values are borrowed until GetOrFill's internal Set returns. `Item.Extra` is text-only: `Meta().Store` does not forward it — use `MetaSet.Extra` on the meta path.

## Pinning a node

```go
node := client.On(client.Servers()[0])
_ = node.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")})
```

Pinned ops still use that node's pool; they do not re-hash the key.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
