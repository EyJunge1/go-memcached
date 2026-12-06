// Package memcached is a concurrent client with full coverage of memcached's
// text and meta protocols.
//
// # API layers
//
// Core (usual path): New, Store, Get/GetMulti, Delete, Touch, Incr/Decr, Meta()
// single ops, Version/Stats, and Config.Pool / Cluster / Transport. Text Get/Store
// stays first-class for adoption and debugging; Meta() is recommended for
// greenfield work that needs flags (recache, quiet, opaque, binary keys).
// Text and meta are both supported indefinitely upstream; only the binary
// protocol is deprecated.
//
// Naming: Get is always single-key; GetMulti is multi-key on both text Client
// and Meta(). Text Pipeline is a builder (ctx on Run) with Pipeline.Prepare;
// Meta Batch is a one-shot (ctx, ops, dst) call with Meta().Prepare for reusable
// plans. Cluster.MaxWaveOps chunks both text Pipeline and Meta Batch.
// NodeClient has no Pipeline (use On().Session / On().SessionPool or Meta().Batch). Admin flush_all is
// FlushAll (not MetaDeferred.Commit). MetaSet.Flags sets wire F;
// MetaGetReturn.EchoFlags only requests the flags echo. Wire T is the TTL field on
// MetaGet/MetaSet/MetaDelete/MetaArithmetic; echo t is Meta*Return.TTL. Wire N is
// Vivify. Text NoReply is noreply+conn discard; Meta Quiet is wire q with a
// normal reply path. Option parameter names: text/admin use opts (or o on short
// Admin/Flush helpers); Meta flag structs use f. MetaDeferred.Store is the only
// Deferred enqueue that returns (waiter, error) — Mode mapping can fail eagerly.
//
// Advanced (stable ops/tooling surface, not hot-path core): Client.On /
// NodeClient / NodeMetaClient, Client.Pipeline and Pipeline.Prepare /
// PreparedBatch, Meta().Batch / Meta().Deferred / Meta Multi helpers
// (GetMulti/StoreMulti/DeleteMulti/GetOrFill) and Meta().Prepare /
// PreparedMetaBatch (also On().Meta().Prepare, pinned), Client.Session /
// SessionPool, and Admin() (AllowAdmin) including Watch, RefreshCerts, LRU/Slabs,
// and LRUCrawler MetaDump/MgDump streams (wire metadump/mgdump). ParseStats*
// helpers are best-effort typed views over []Stat (fields may grow; prefer Raw
// when a key is missing). Cluster readiness helpers LiveServers / DeadServers /
// ResolverErr / ConfigID / GetConfig / PoolStats / SetServers / Servers.
// Convenience constructors NewFromAddrs, NewProductionFromAddrs,
// DefaultProduction, ApplyProductionDefaults, ApplyCacheLatencyTimeouts,
// DefaultFailover (pool/failover/health defaults — not implicit TLS).
// Enum zero: StoreMode / MetaSetMode / MetaArithmeticMode treat 0 as the named
// default; DeleteMissMode / ShutdownMode / LRUCrawlerMode / SlabsAutomoveMode /
// StatsDetailMode / PipelineState / LRUMode reject zero as invalid. Underlying
// enum types mix uint8/int/string historically (LRUMode is a wire token string).
// Item.Extra is text-only; Meta().Store / MetaDeferred.Store do not forward it
// (use MetaSet.Extra). Optional pool hooks (Pool.OnAcquire / OnCreate),
// Pool.SharedStreams (opt-in hot streams: meta opaque mux with write-while-read
// across callers; text ordered coalesce after meta drain), and Config.Observer
// for per-op timing (text/meta/pipeline/admin/stats/watch/dumps) are advanced
// but SemVer-sensitive with memcachedotel (Op* / PoolStats Compat-Set).
// Cluster.MaxWaveOps chunking, Rendezvous+XXH3 cluster routing, and
// Cluster.AutoDiscovery (config get cluster; ElastiCache/Memorystore/compatible)
// live here too. OpenTelemetry lives in the separate
// github.com/EyJunge1/go-memcached/memcachedotel module. These add batching,
// leased connections, and ops-plane commands; they account for much of the
// package size alongside the dual protocol stacks—not dead code.
//
// Create a Client with New or NewFromAddrs (bare defaults). For multi-node
// production, use NewProductionFromAddrs or Config.ApplyProductionDefaults
// (Failover, MaxLifetime/MaxIdleTime, IdleHealthPing). LiveServers supports
// Readyz; IdleHealthPing also probes nodes into Failover quarantine. Store and
// Get are the usual path: values are raw []byte, keys hash onto the cluster
// with Rendezvous+XXH3, and a Get miss leaves Found false rather than returning
// ErrNotFound. Methods take context first, then required arguments, then a
// caller dst, then options (including text Incr/Decr → dst *uint64). Reuse dst
// to avoid allocations. Check store outcomes with errors.Is. Example shows a
// complete program. Meta().Store maps Item onto Set. MetaGetItem requests
// Value+CAS+Flags+TTL for CAS writes that re-apply TTL. Meta().GetMulti /
// StoreMulti / DeleteMulti are the quiet multi helpers (DeleteMulti requires
// DeleteMissIgnore or DeleteMissStrict; the zero mode is invalid). StoreMulti
// and GetMulti keep protocol outcomes on dst; the method error is
// transport/parse only.
//
// Ownership: Store/Item.Value and MetaOp.Body are borrowed until the call (or
// Pipeline.Run) returns. Pipeline copies keys at enqueue (wireKey) but aliases
// store bodies until Run; mutate Extra is encoded at enqueue, Get Extra is
// cloned at enqueue. GetResult.Value and MetaItem Key/Value/Opaque/WireKey
// remain valid until that destination slot is filled again (cap-reuse; copy to
// keep). Do not share the same dst slot across concurrent Client calls.
// MetaDeferred copies Key/Body/Opaque/Extra at enqueue so callers may
// reuse buffers; after Commit, waiter MetaResult byte slices stay valid for the
// caller (no later refill of those slots). PreparedBatch / PreparedMetaBatch keep dst (and reusable
// buffers) valid until Close; response Value bytes still follow slot-refill
// rules across Runs. RunValues borrows per-run bodies until the Run returns.
// On a retrieval parse/transport error for one node wave, that wave's
// destination slots are cleared; successful slots from other nodes may still be
// populated when the joined error is non-nil (documented partial success).
// Meta().Batch keeps per-opaque siblings on CLIENT_ERROR/SERVER_ERROR (unmatched
// quiet slots become MetaStatusUnknown with nil TransportErr — SharedStreams
// matches classic Batch). On ErrMalformedResponse the wave is wiped then
// stamped MetaStatusUnknown; on transport failure after a reply was seen, slots
// stay Status 0 (cleared).
//
// Close shuts idle pooled sockets, cancels persistent fanout workers
// (FanoutWorkers > 0), and aborts Pool.SharedStreams in-flight work with
// ErrClosed. It never actively cancels already checked-out pool I/O;
// those calls end via peer response, caller context, or transport deadlines
// (TimeoutNone + uncancellable ctx can hang until the peer answers). Not
// aborted: checked-out single-node calls, ephemeral fanout (FanoutWorkers == 0),
// VersionAll/StatsAll/Admin.All broadcasts, Watch/Dump streams, or in-flight
// Session I/O. Session.Close while an op runs returns ErrInvalidArgument and
// does not cancel that I/O. New API calls after Close return ErrClosed
// immediately. Callers still own and must close Sessions and SessionPools after
// Client.Close. SetServers(nil) clears membership; changing the ring remaps keys
// and does not migrate data.
//
// Meta() is the typed meta-protocol surface. Transport and parse failures are
// the method error; protocol misses and conflicts live on dst (no miss
// compatibility layer). MetaDeferred waiters follow the same rule: Commit/
// transport is the waiter error; protocol status lives on MetaResult.
// MetaResult.Err() returns a slot transport/parse error when set, otherwise
// Status.Err() — so dst.Err() can surface both channels after Batch.
// MetaResult.TransportErr() exposes only the slot transport/parse channel.
// Meta ms without T leaves the existing item TTL unchanged; text cas always
// sends exptime. Unknown response flags are ignored for forward compatibility;
// malformed values of known numeric fields are rejected. MetaGet/MetaSet/…
// accept Meta* option structs (presets MetaGetItem / MetaGetValue map to the
// same wire flags). Extra []string appends raw wire tokens after typed flags
// so unknown server options work without a library release; first letters
// already owned by typed fields are rejected. The reserved set is
// b c C D E f F h I J k l L M N O P q R s t T u v x.
// Text Item/GetOpts/MutateOpts/FlushAllOpts/AdminOpts/ArithmeticOpts use the
// same Extra field before noreply (or after get keys), including Pipeline and
// Session text ops (NoReply remains rejected on Pipeline/Session). Pipeline and
// Meta Prepare/Deferred enqueue methods take no context; deadlines apply on
// Run/Commit (Deferred captures ctx from Deferred(ctx)).
// Client.On(server) pins text/meta key ops (including Incr/Decr and
// Meta Get/Set/Delete/Arithmetic/Debug/Noop/GetOrFill/Deferred) to one
// configured node, and offers Session / SessionPool without key hashing.
// Meta().Deferred / On().Meta().Deferred enqueue quiet
// Get/Set/Store/Delete/Arithmetic/Noop then Commit once. Client.Pipeline is a text
// write-then-read batch for mixed mutations and retrievals. Optional
// PipelineResult destinations retain each operation's outcome (protocol errors
// on PipelineResult.Err when State is Done; Run may also errors.Join them —
// same channel as text single-ops, not Meta dual-channel).
// Pipeline.Prepare creates a reusable prepared execution plan;
// PreparedBatch.RunValues borrows per-run storage values.
// Meta().Prepare creates the corresponding quiet meta plan, and
// PreparedMetaBatch.RunValues borrows per-run set bodies. Client.Session leases
// one routed connection for direct sequential work (Get / GetMulti / …);
// Client.SessionPool supplies fixed parallel Session leases.
// On(server).Session / SessionPool lease the pinned node without a routing key.
// Cluster.FanoutWorkers optionally enables persistent, bounded multi-node
// workers.
//
// Admin commands, FlushAll, and membership changes are opt-in (AllowAdmin,
// AllowFlushAll, AllowSetServers). Admin().On targets one node; Admin().All
// broadcasts FlushAll, Verbosity, and CacheMemLimit. Shutdown is On only.
// Unbound AdminNode / AdminBroadcast handles return ErrClosed; calling Admin()
// without AllowAdmin still returns ErrAdminNotEnabled.
//
// The default transport is plaintext TCP. UDP cannot share a Client with
// TCP, Unix, TLS, or Auth, and it cannot mutate. Stats and Get with Touch
// require TCP. SASL, binary, TAP, VBucket, and range ops are not implemented.
// A custom Transport.Dial is a trust boundary: Auth plaintext policy still
// keys off Config.Servers, so Dial must not silently redirect remote.
// Unix socket mode checks are best-effort before connect (TOCTOU).
package memcached
