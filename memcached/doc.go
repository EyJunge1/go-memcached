// Package memcached provides a concurrent client for the memcached text and meta protocols.
//
// # Getting started
//
// Create a [Client] with [NewFromAddrs] or pass a [Config] to [New]. Share the
// client across goroutines and call [Client.Close] when finished. Use
// [Client.Store] to write an [Item] and [Client.Get] to read it:
//
//	var result memcached.GetResult
//	if err := client.Get(ctx, key, &result, memcached.GetOpts{}); err != nil {
//		return err
//	}
//	if result.Found {
//		// Use result.Value before reusing result.
//	}
//
// A cache miss sets Found to false and returns no error. [Client.GetMulti]
// fills one result per key in input order. Reuse destinations to reduce
// allocations, but never share a destination between concurrent calls.
// Check store errors with [errors.Is].
//
// # Choosing an API
//
// Use the text methods on [Client] for ordinary reads and writes. Choose
// [Client.Meta] for recaching, quiet requests, opaque tokens or binary keys.
// [MetaClient.Store] accepts an [Item]; [MetaClient.Set] exposes meta flags.
// [Client.Pipeline] queues text commands, while [MetaClient.Batch] takes a
// slice of operations. Both support reusable plans through Prepare.
//
// [Client.On] targets one configured server. [Client.Session] leases a
// connection for sequential calls. [Client.Admin] requires Config.AllowAdmin.
// OpenTelemetry instrumentation is in github.com/EyJunge1/go-memcached/memcachedotel.
//
// # Conventions
//
// Direct key operations take context first, then required arguments, a
// destination when needed, and per-call options (opts). Option types end in
// Opts. Enum constants start with their type name, such as [StoreModeAdd].
// Admin setters start with Set.
//
// Zero values: StoreMode / MetaSetMode / MetaArithmeticMode treat 0 as the named
// default; DeleteMissMode / ShutdownMode / LRUCrawlerMode / SlabsAutomoveMode /
// StatsDetailMode / PipelineState / LRUMode reject zero as invalid. Underlying
// enum types vary; LRUMode is a wire token string.
//
// Item.Extra is text-only. For meta storage, use MetaSetOpts.Extra instead.
//
// # Routing and production defaults
//
// Keys are routed using rendezvous hashing with XXH3. [Client.LiveServers]
// reports available nodes. For multi-node production deployments, use
// [NewProductionFromAddrs] or [Config.ApplyProductionDefaults] to configure
// failover, connection lifetimes and idle health checks. TLS is not implicit.
// With one server already specified, both helpers disable failover. At a positive
// FailureLimit, QuarantineDuration sets one window (31s with DefaultFailover).
// A response can end it early; a zero duration means no deadline.
//
// # Text operations
//
// Text NoReply discards the connection after sending. Neither [Pipeline] nor
// [Session] accepts NoReply.
//
// Direct text Store, Get/GetMulti, Delete, Touch, and Incr/Decr on Client,
// NodeClient, and Session check handle/target/lease availability as applicable,
// then the entry context, before command argument validation. Local rejections
// do not issue commands or change retrieval or counter destinations.
//
// # Buffer ownership
//
// Item.Value and MetaOp.Body are borrowed until the call (or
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
// # Shutdown and streams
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
// # Meta operations
//
// [MetaClient.GetMulti] and [MetaClient.StoreMulti] report misses and conflicts
// in the corresponding result, not as method errors. [MetaClient.DeleteMulti]
// requires an explicit mode: [DeleteMissModeIgnore] keeps misses in the results,
// while [DeleteMissModeStrict] also joins them into the returned error.
//
// Single operations return local and execution failures as method errors and
// report ordinary protocol misses and conflicts in dst. Routed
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
// MetaSetOpts.Flags sets wire F; MetaGetReturn.EchoFlags requests the echo.
// TTL sets wire T, returned TTL uses t, and Vivify sets N.
// MetaGetValue requests the body (v); MetaGetItem also requests CAS, flags and
// TTL (c, f, t). Get and GetMulti request the body by default. Use MetaGetReturn.NoValue
// for a header-only get, or select metadata such as CAS and set Value explicitly
// to include the body.
// GetOrFill uses a conditional Set on a win. On success, dst retains the
// Set reply (HD) and owns a copy of the loaded value. Without a win,
// check RecacheBusy before treating a Get reply as a fresh hit.
//
// # Protocol extensions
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
//
// # Batching and sessions
//
// Cluster.MaxWaveOps limits operations per node wave, including prepared runs.
// Sessions keep their lease across waves. NodeClient has no Pipeline; use a
// pinned session or a pinned meta batch instead.
// Client.On(server) pins text/meta key ops (including Incr/Decr and
// Meta Get/Set/Delete/Arithmetic/Debug/Noop/GetOrFill/Deferred) to one
// configured node. On(server).Stats and Version query only that node without
// requiring AllowAdmin. Session / SessionPool on the pin skip key hashing.
// Meta().Deferred / On().Meta().Deferred enqueue
// Get/Set/Store/Delete/Arithmetic/Noop then Commit once. Meta batches use q
// only for value gets without CompareCAS, never for mutations. Client.Pipeline is a text
// write-then-read batch for mixed mutations and retrievals. Optional
// PipelineResult destinations retain each operation's outcome (protocol errors
// in PipelineResult.Err when State is [PipelineStateDone]). Run can also
// combine those errors with [errors.Join].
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
// # Administration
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
// # Transport
//
// The default transport is plaintext TCP. UDP cannot share a Client with
// TCP, Unix, TLS, or Auth, and it cannot mutate. Stats, GetConfig, and Get with Touch
// require a stream transport. SASL, binary, TAP, VBucket, and range ops are not implemented.
// A custom Transport.Dial is a trust boundary: Auth plaintext policy still
// keys off Config.Servers, so Dial must not silently redirect remote.
// Unix socket mode checks are best-effort before connect (TOCTOU).
package memcached
