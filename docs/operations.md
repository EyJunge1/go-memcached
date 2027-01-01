# Operations

← [Docs](./README.md)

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
Prefer an explicit `Mode: memcached.StoreModeSet` when readability matters.

```go
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

if err := client.Store(ctx, memcached.Item{
	Key:   []byte("key"),
	Value: []byte("value"),
	TTL:   memcached.ExptimeFromDuration(30 * time.Second),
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

`Item.TTL` is an `Exptime` wire token:

| Helper | Meaning |
| --- | --- |
| `0` / `ExptimeNever` | No expiry |
| `ExptimeImmediate` (`-1`) | Expire immediately |
| `ExptimeFromDuration(d)` | Zero means no expiry; negative means immediate; positive durations up to 30 days use relative seconds (at least 1), and longer durations use the Unix timestamp of now plus `d` |
| `ExptimeFromTime(t)` | Absolute Unix timestamp in seconds; accepts `2592001` through `math.MaxInt32` (`2147483647`) |

Valid `Exptime` tokens are `-1`, `0`, relative seconds `1`–`2592000`, and Unix seconds `2592001`–`2147483647`. `ExptimeFromDuration` can produce a timestamp above that limit; commands that encode it reject it with `ErrInvalidArgument`.

```go
_ = memcached.Item{Key: []byte("k"), Value: []byte("v"), TTL: memcached.ExptimeFromDuration(30 * time.Second)}

exp, err := memcached.ExptimeFromTime(time.Now().Add(time.Hour))
if err != nil {
	return err
}
_ = memcached.Item{Key: []byte("k"), Value: []byte("v"), TTL: exp}
```

> [!TIP]
> `Meta().Store` always sends `Item.TTL` as `T`, including `T0` (no expiration) when `TTL` is zero. A nil `MetaSetOpts.TTL` only omits `T`; ordinary meta set/replace may default to no expiry instead of keeping the existing TTL. Text `cas` always sends exptime. See [Meta](./meta.md) for how to re-apply a TTL echo.

## CAS

1. Read with `GetOpts{ReturnCAS: true}` (`gets` / `gats`).
2. Write with `Mode: StoreModeCAS` and the echoed `CAS`.

```go
var got memcached.GetResult
if err := client.Get(ctx, []byte("k"), &got, memcached.GetOpts{ReturnCAS: true}); err != nil {
	return err
}
if !got.Found {
	return nil
}
err := client.Store(ctx, memcached.Item{
	Mode:  memcached.StoreModeCAS,
	Key:   []byte("k"),
	Value: []byte("v2"),
	CAS:   got.CAS,
	TTL:   memcached.ExptimeFromDuration(time.Minute),
})
if errors.Is(err, memcached.ErrExists) { // import "errors"
	// Someone else won; re-read before attempting another CAS.
	return err
}
if err != nil {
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

Check the method error before treating `dst` as current. On error, completed waves can retain fresh results, a failed wave can clear its slots, and waves that never started can leave old `Found`, `Value`, and metadata intact in a reused `dst`. This also applies to pinned and Session `GetMulti`. If you want to use partial hits, start with a fresh or reset destination; `Found == false` then does not distinguish a miss from an unexecuted or failed read. See [Errors](./errors.md#partial-success).

```go
keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
dst := make([]memcached.GetResult, len(keys))
if err := client.GetMulti(ctx, keys, dst, memcached.GetOpts{}); err != nil {
	return err
}
for i := range dst {
	if !dst[i].Found {
		continue
	}
	_ = dst[i].Value
}
```

`GetOpts.ReturnCAS` uses `gets`/`gats`. `GetOpts.Touch` uses `gat`/`gats` over stream transports (TCP or Unix sockets, not UDP).

## Mutations

```go
if err := client.Touch(ctx, []byte("key"), memcached.ExptimeFromDuration(time.Minute), memcached.MutateOpts{}); err != nil {
	return err
}
if err := client.Delete(ctx, []byte("key"), memcached.MutateOpts{}); err != nil {
	return err
}

// The counter key must already hold an unsigned decimal value.
var n uint64
if err := client.Incr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{}); err != nil {
	return err
}
if err := client.Decr(ctx, []byte("n"), 1, &n, memcached.ArithmeticOpts{}); err != nil {
	return err
}
```

Text `Store`, `Delete`, and `Touch` accept `NoReply`; text `Incr`/`Decr` and text `Pipeline`/`Session` do not. In Meta batches, eligible gets can run quiet, but mutations still request replies (see [Batching](./batching.md)).

> [!WARNING]
> Text `noreply` (`Store`, `Delete`, `Touch`, and `FlushAll`) **discards the connection** after send. A fault probe still surfaces `CLIENT_ERROR` / `SERVER_ERROR` when the server already replied. Commands using `AdminOpts.NoReply` discard **without** a fault probe. In contrast, `Item.NoReply` on `Meta().Store` uses `MetaSetOpts.Quiet` (`q` + `mn`); a successful exchange leaves the connection reusable.

## Value ownership

> [!WARNING]
> `Item.Value`, `MetaOp.Body`, call keys, and `Extra` slices are **borrowed** until the call (or `Pipeline.Run`) returns — do not mutate them while the op is in flight. On text `Pipeline`, mutate `Extra` is encoded into the frame at enqueue (safe to treat as consumed then); Get `Extra` is cloned at enqueue. Bodies stay aliased until `Run`. `GetMulti` does not copy keys into `dst`. Cap-reuse: `GetResult.Value` and `MetaItem` `Key` / `Value` / `Opaque` / `WireKey` (plus Stats/Debug byte fields) stay valid only until that destination slot is filled again — copy if you need to keep the bytes. `MetaDeferred` is the exception: it **copies** Key/Body/Opaque/Extra at enqueue so callers may reuse buffers immediately. `FillFunc` bytes are borrowed until `GetOrFill` returns. A successful fill copies them into `dst.Item.Value`. `Item.Extra` is text-only: `Meta().Store` does not forward it — use `MetaSetOpts.Extra` on the meta path.

## Pinning a node

```go
servers := client.Servers()
if len(servers) == 0 {
	return memcached.ErrInvalidAddress
}
node := client.On(servers[0])
if err := node.Store(ctx, memcached.Item{Key: []byte("k"), Value: []byte("v")}); err != nil {
	return err
}
```

Pinned ops still use that node's pool; they do not re-hash the key.

---

> [!NOTE]
> **Browse:** [Docs index](./README.md) · [Getting started](./getting-started.md) · [Connecting](./connecting.md) · [Cluster](./cluster.md) · [Operations](./operations.md) · [Meta](./meta.md) · [Batching](./batching.md) · [Production](./production.md) · [Errors](./errors.md) · [Admin](./admin.md) · [OpenTelemetry](./otel.md) · [Commands](./commands.md)
