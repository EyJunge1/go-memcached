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
// Naming: Per-call options end in Opts. Enum constants start with their type
// name (StoreModeAdd, MetaSetModeAdd). Admin setters start with Set.
// Get is always single-key; GetMulti is multi-key on both text Client
// and Meta(). Text Pipeline is a builder (ctx on Run) with Pipeline.Prepare;
// Meta Batch is a one-shot (ctx, ops, dst) call with Meta().Prepare for reusable
// plans. Cluster.MaxWaveOps caps logical ops per node wave for text and Meta
// batches, including prepared runs. Session batch runs keep the lease across waves.
// NodeClient has no Pipeline (use On().Session / On().SessionPool or Meta().Batch). Admin flush_all is
// FlushAll (not MetaDeferred.Commit). MetaSetOpts.Flags sets wire F;
// MetaGetReturn.EchoFlags only requests the flags echo. Wire T is the TTL field on
// MetaGetOpts/MetaSetOpts/MetaDeleteOpts/MetaArithmeticOpts; echo t is Meta*Return.TTL. Wire N is
// Vivify. Text NoReply is noreply+conn discard; Meta Quiet uses q with an
// mn barrier when eligible. Option parameter names: text/admin use opts (or o on short
// Admin/Flush helpers); Meta flag structs use f. All MetaDeferred enqueues
// return a waiter; Store reports invalid modes through that waiter.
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
// (use MetaSetOpts.Extra). Optional pool hooks (Pool.OnAcquireWait / OnDial),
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
// Readyz; IdleHealthPing also probes nodes into Failover quarantine.
// With one server already specified, both helpers disable failover. At a positive
// FailureLimit, QuarantineDuration sets one window (31s with DefaultFailover).
// A response can end it early; a zero duration means no deadline. Store and
// Get are the usual path: values are raw []byte, keys hash onto the cluster
// with Rendezvous+XXH3, and a Get miss leaves Found false rather than returning
// ErrNotFound. Direct key operations generally take context first, then required
// arguments, then a caller dst (when needed), then options. Reuse dst
// to avoid allocations. Check store outcomes with errors.Is. Example shows a
// complete program. Meta().Store maps Item onto Set. MetaGetItem requests
// Value+CAS+Flags+TTL for CAS writes that re-apply TTL. Meta().GetMulti /
// StoreMulti / DeleteMulti are Batch helpers (DeleteMulti requires
// DeleteMissModeIgnore or DeleteMissModeStrict; the zero mode is invalid). StoreMulti
// and GetMulti keep ordinary protocol outcomes on dst; the method error covers
// local and execution failures. DeleteMissModeStrict also joins protocol misses.
// Direct text Store, Get/GetMulti, Delete, Touch, and Incr/Decr on Client,
// NodeClient, and Session check handle/target/lease availability as applicable,
// then the entry context, before command argument validation. Local rejections
// do not issue commands or change retrieval or counter destinations.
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
// Text retrieval failures can clear an affected wave while earlier or other
// node waves retain results. Meta Batch and prepared Meta runs preserve dst on
// preflight rejection. Each node wave has one trailing mn, optionally annotated
// by a single MetaOp.Noop; an explicit Noop succeeds only on an observed MN.
// CLIENT_ERROR/SERVER_ERROR preserve valid opaque replies and mark unresolved
// slots MetaStatusUnknown with the fault. Malformed or interrupted exchanges
// can invalidate the whole wave as MetaStatusUnknown with a cause; later waves
// skipped on that node are MetaStatusNotExecuted with a cause. SharedStreams
// and classic checkout share these rules.
//
// Client.Close prevents new work and aborts client-owned I/O, including
// checked-out connections, SharedStreams, Sessions, and Watch/Dump streams,
// even with TimeoutNone. WatchStream and DumpStream implement io.Closer.
// Close waits and returns the terminal error also available from Err after
// Events or Entries closes. Stopping a watch normally succeeds; stopping a
// dump early can report context.Canceled. Failures need not arrive as events.
// A concurrent or reentrant Client.Close returns once shutdown has started,
// without waiting for cleanup. Session.Close while an op runs returns
// ErrInvalidArgument and does not cancel that I/O. Callers still own and must
// close Sessions and SessionPools after Client.Close. SetServers(nil) clears
// membership; changing the ring remaps keys and does not migrate data.
//
// Meta() is the typed meta-protocol surface. Local and execution failures are
// method errors; ordinary protocol misses and conflicts live on dst. Routed
// and pinned single ops (Get, Set, Store, Delete, Arithmetic, Debug, Noop) check
// the handle/configured pin and context before validating command arguments.
// Standalone Noop sends mn, requires a non-nil dst, and preserves it on local
// flag, context, or handle/pin rejection. MetaDeferred waiters return Commit
// failures without per-slot results; after success, protocol status lives on
// MetaResult.
// MetaResult.Err() returns the slot execution cause when set, otherwise
// Status.Err(). TransportErr() exposes only the cause, including for
// MetaStatusUnknown and MetaStatusNotExecuted. Status.Err() returns nil for
// both because neither is a protocol error; neither indicates success.
// Meta ms without T does not guarantee retention of the old TTL; text cas
// always sends exptime. Unknown response flags are ignored for forward compatibility;
// malformed values of known numeric fields are rejected.
//
// MetaGetValue requests the body (v); MetaGetItem also requests CAS, flags and
// TTL (c, f, t). Get and GetMulti request the body by default. Use MetaGetReturn.NoValue
// for a header-only get, or select metadata such as CAS and set Value explicitly
// to include the body.
// GetOrFill uses a conditional Set on a win. On success, dst retains the
// Set reply (HD) and owns a copy of the loaded value. Without a win,
// check RecacheBusy before treating a Get reply as a fresh hit.
//
// Extra []string appends raw wire tokens after typed flags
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
// configured node. On(server).Stats and Version query only that node without
// requiring AllowAdmin. Session / SessionPool on the pin skip key hashing.
// Meta().Deferred / On().Meta().Deferred enqueue
// Get/Set/Store/Delete/Arithmetic/Noop then Commit once. Meta batches use q
// only for value gets without CompareCAS, never for mutations. Client.Pipeline is a text
// write-then-read batch for mixed mutations and retrievals. Optional
// PipelineResult destinations retain each operation's outcome (protocol errors
// on PipelineResult.Err when State is Done; Run may also errors.Join them —
// same channel as text single-ops, not Meta dual-channel).
// Pipeline.Prepare creates a reusable prepared execution plan;
// PreparedBatch.RunValues borrows per-run storage values. In prepared text runs,
// including on a Session, arithmetic destinations change only on success.
// Meta().Prepare creates the corresponding meta plan, and
// PreparedMetaBatch.RunValues borrows per-run set bodies. Client.Session leases
// one routed connection for direct sequential work (Get / GetMulti / …);
// Client.SessionPool supplies fixed parallel Session leases.
// On(server).Session / SessionPool lease the pinned node without a routing key.
// Cluster.FanoutWorkers optionally enables persistent, bounded multi-node
// workers.
//
// Admin commands, FlushAll, and membership changes are opt-in (AllowAdmin,
// AllowFlushAll, AllowSetServers). Admin().On targets one node and offers
// SetLRUMode. Admin().All broadcasts FlushAll, SetVerbosity, and
// SetCacheMemLimit. Only Admin().On offers Shutdown, which is not retried.
// A peer close counts as acknowledgment only after the complete command
// has been sent.
// Unbound AdminNode / AdminBroadcast handles return ErrClosed; calling Admin()
// without AllowAdmin still returns ErrAdminNotEnabled.
//
// The default transport is plaintext TCP. UDP cannot share a Client with
// TCP, Unix, TLS, or Auth, and it cannot mutate. Stats, GetConfig, and Get with Touch
// require a stream transport. SASL, binary, TAP, VBucket, and range ops are not implemented.
// A custom Transport.Dial is a trust boundary: Auth plaintext policy still
// keys off Config.Servers, so Dial must not silently redirect remote.
// Unix socket mode checks are best-effort before connect (TOCTOU).
package memcached
