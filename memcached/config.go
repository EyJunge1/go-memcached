package memcached

import (
	"crypto/tls"
	"os"
	"time"
)

// TimeoutNone leaves a Transport timeout unlimited aside from the caller's context.
// A zero DialTimeout, ReadTimeout, or WriteTimeout still selects the package default.
const TimeoutNone time.Duration = -1

type (
	// Config is the sole input to New.
	// Zero or nil turns optional features off (Failover, Auth). A pointer field
	// is used when 0 is a legal wire token (GetOpts.Touch);
	// otherwise a zero value omits the flag (MetaGetOpts.Recache). Numeric zeros
	// become package defaults (DialTimeout 3s); TimeoutNone skips the extra
	// deadline. Features that default on use an inverted bool (DisableTCPNoDelay).
	Config struct {
		// Observer receives per-op timing. Must be non-blocking; nil disables it.
		// Prefer the separate memcachedotel module over embedding OpenTelemetry here.
		Observer Observer
		// Auth enables text-protocol token auth (-Y) on data connections only;
		// nil disables auth. AutoDiscovery does not send these credentials.
		Auth *Auth
		// Servers is the initial membership; empty is invalid for New.
		Servers []Server
		// Cluster configures key routing, fanout, and optional DNS/auto-discovery.
		Cluster Cluster
		// Transport sets dialing, TLS, and I/O deadlines (see Transport).
		Transport Transport
		// Pool sizes the per-node connection set shared across Client callers.
		Pool Pool
		// Failover tracks unhealthy nodes and optionally skips them in key routing.
		// The zero value disables tracking.
		Failover Failover
		// MaxValueBytes caps write checks and VALUE/VA reads; 0 becomes 1 MiB.
		MaxValueBytes int
		// AllowFlushAll must be set before Admin On/All Flush; otherwise flush_all is refused.
		AllowFlushAll bool
		// AllowAdmin must be set before Client.Admin.
		AllowAdmin bool
		// AllowSetServers must be set before SetServers and Cluster.ResolverRefresh.
		AllowSetServers bool
	}

	// Server names one cluster member.
	Server struct {
		// Network is empty/"tcp" by default, or unix, udp, and the dual-stack
		// forms tcp4, tcp6, udp4, udp6.
		Network string
		// Address is host:port or a unix socket path.
		Address string
	}

	// Transport configures dialing, TLS, and I/O deadlines.
	// Zero timeouts become DialTimeout 3s and Read/WriteTimeout 5s; MaxAttempts 0 becomes 1 attempt.
	// TimeoutNone skips the extra deadline. Dial is the raw socket; a non-nil TLS wraps it.
	Transport struct {
		// TLS enables TLS. MinVersion 0 defaults to TLS 1.2; explicit versions
		// below TLS 1.2 are rejected.
		TLS *tls.Config
		// Dial overrides the default net dialer when non-nil.
		Dial DialContextFunc
		// DialTimeout is 0 → 3s; TimeoutNone skips the extra deadline.
		DialTimeout time.Duration
		// ReadTimeout is 0 → 5s; TimeoutNone skips the extra deadline.
		ReadTimeout time.Duration
		// WriteTimeout is 0 → 5s; TimeoutNone skips the extra deadline.
		WriteTimeout time.Duration
		// KeepAlive is 0 → leave net.Dialer's keep-alive; > 0 sets the period.
		// Negative values (including TimeoutNone) are rejected: Go would treat
		// KeepAlive < 0 as "disable keepalive", which collides with TimeoutNone
		// and is intentionally unsupported — TCP keepalive cannot be turned off
		// via Config.
		KeepAlive time.Duration
		// MaxAttempts bounds attempts including the initial request, not just retries.
		// Zero and one both mean no retries. Must be non-negative.
		MaxAttempts int
		// RetryBackoff is the base pause before retrying the same node after a
		// transport/network error. Zero keeps immediate retries (default).
		// Delay is full-jitter min(base*2^(n-1), 250ms). Failover hops to another
		// live node skip the wait. Must be non-negative.
		RetryBackoff time.Duration
		// AllowInsecureTLS permits tls.Config.InsecureSkipVerify when true.
		AllowInsecureTLS bool
		// DisableTCPNoDelay is false to keep TCP_NODELAY enabled.
		DisableTCPNoDelay bool
		// RequireTLS rejects New unless TLS is present. The transport default stays plaintext.
		RequireTLS bool
		// UnixSocketAnyMode accepts sockets that are other-writable (mode bit 002).
		UnixSocketAnyMode bool
		// UnixSocketMaxMode, if set, rejects sockets whose mode has bits outside the mask.
		// Zero means no mask check; there is no way to express "reject all modes"
		// with this field alone (use a non-zero mask such as 0777).
		UnixSocketMaxMode os.FileMode
	}

	// PoolEvent is one pool acquire or dial observation for optional hooks.
	PoolEvent struct {
		// Err is set when the acquire or dial failed.
		Err error
		// Server is the node whose pool emitted the event.
		Server Server
		// Duration covers the wait or dial attempt.
		Duration time.Duration
	}

	// Pool sizes the per-node connection set shared across Client callers.
	// Zero MaxOpen/MaxIdle become 100/10. Negative MaxIdle keeps nothing idle.
	// Zero MaxLifetime, MaxIdleTime, and MinIdle mean no age limit and no warmup.
	// Idle reuse is LIFO (most recently returned first).
	// SharedStreams > 0 multiplexes concurrent meta ops on hot streams.
	Pool struct {
		// OnAcquireWait runs only for MaxOpen slot waits (not idle hits or dials).
		// Must be non-blocking; nil disables the hook.
		OnAcquireWait func(PoolEvent)
		// OnDial reports successful and failed pool dial attempts, including MinIdle warmup.
		// Must be non-blocking; nil disables the hook.
		OnDial func(PoolEvent)
		// MinIdle warms this many idle conns per node; 0 disables warmup.
		MinIdle int
		// MaxIdle caps idle conns kept; 0 → 10; negative keeps nothing idle.
		MaxIdle int
		// MaxOpen caps total conns per node; 0 → 100.
		MaxOpen int
		// MaxLifetime limits connection age. Zero disables the limit; negative values are invalid.
		MaxLifetime time.Duration
		// MaxIdleTime limits time spent idle. Zero disables the limit; negative values are invalid.
		MaxIdleTime time.Duration
		// IdleHealthPing, when > 0, periodically sends `version` on idle pooled
		// sockets that have been unused for at least this duration.
		IdleHealthPing time.Duration
		// MaxInFlightWrites sets the Meta write credit per shared stream (0 uses 256).
		// An oversized wave can run alone. Use Cluster.MaxWaveOps to limit wave size.
		// Does not apply to ordinary checkouts or held sessions. Must be >= 0.
		MaxInFlightWrites int
		// SharedStreams requests hot streams per node, capped at effective
		// MaxOpen minus one to leave room for classic checkouts and Sessions.
		// Zero or MaxOpen == 1 disables streams. Must be non-negative.
		// Eligible Meta operations multiplex by opaque with write-while-read.
		// Text single operations coalesce writes and read in order after Meta
		// drains. Sessions use classic checkout; UDP does not use hot streams.
		SharedStreams int
	}

	// Cluster configures key routing, bounded fanout, and optional DNS refresh.
	// Key→node routing is Rendezvous + XXH3-64.
	Cluster struct {
		// Selector replaces Rendezvous+XXH3 when more than one routing
		// candidate remains. A sole candidate is selected directly. Pinned
		// operations bypass the selector. See ServerSelector and Failover.Eject.
		Selector ServerSelector

		pickBuilder builder
		resolver    resolver
		// Namespace prefixes keys before hashing or calling the selector and
		// before sending, including on pinned operations. It counts toward the
		// 250-byte key limit. Dumps and watch streams show the wire key.
		Namespace string
		// ResolveSpec is re-resolved on each tick; empty uses formatted Servers.
		ResolveSpec string
		// FanoutWorkers creates this many persistent workers and bounds concurrent
		// node operations for large clusters. Zero uses one temporary goroutine per
		// participating node for minimum latency and retains no workers.
		FanoutWorkers int
		// MaxWaveOps caps ops per write/read wave on one connection for
		// Client.Pipeline and Meta().Batch (and their prepared runners).
		// Zero means unlimited. Larger batches are split so MaxOpen waiters
		// can progress between waves.
		MaxWaveOps int
		// ResolverRefresh > 0 re-resolves ResolveSpec (or formatted Servers) on that interval.
		// AllowSetServers is required.
		ResolverRefresh time.Duration
		// AutoDiscovery, when true with ResolverRefresh >= 1s, treats
		// ResolveSpec (or the first Server when ResolveSpec is empty) as a
		// config endpoint and polls `config get cluster` (ElastiCache /
		// Memorystore / compatible). New runs one eager resolve before returning
		// (seed kept + ResolverErr on failure). Membership updates only when the
		// returned ConfigID increases, and the ConfigID commits only after a
		// successful apply. AllowSetServers is required. Use a trusted endpoint:
		// it controls data node selection and must accept config requests
		// without token authentication. Transport TLS settings still apply.
		AutoDiscovery bool
	}

	// Failover quarantines a node after FailureLimit consecutive transport errors.
	// A response confirming reachability clears the failure count and quarantine.
	Failover struct {
		// FailureLimit is the number of consecutive failures that triggers
		// quarantine. Zero disables tracking. Must be non-negative.
		FailureLimit int
		// QuarantineDuration sets the time until quarantine expires and the
		// failure count resets. Zero waits for a response without a deadline.
		// Further failures do not extend quarantine. Must be non-negative.
		QuarantineDuration time.Duration
		// Eject excludes quarantined nodes from key routing only when a live
		// alternative exists. LiveServers and DeadServers track quarantine
		// regardless of Eject.
		Eject bool
	}

	// Auth is text-protocol token authentication (-Y).
	Auth struct {
		// User is the -Y username token.
		User string
		// Pass is the -Y password/token.
		Pass string
		// AllowPlaintext permits auth over non-TLS transports.
		AllowPlaintext bool
	}
)
