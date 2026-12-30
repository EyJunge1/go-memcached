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
	// is used when 0 is a legal wire token (GetOpts.Touch, FlushAllOpts.Delay);
	// otherwise a zero value omits the flag (MetaGet.Recache). Numeric zeros
	// become package defaults (DialTimeout 3s); TimeoutNone skips the extra
	// deadline. Features that default on use an inverted bool (DisableTCPNoDelay).
	Config struct {
		// Servers is the initial membership; empty is invalid for New.
		Servers []Server
		// Transport sets dialing, TLS, and I/O deadlines (see Transport).
		Transport Transport
		// Pool sizes the per-node connection set shared across Client callers.
		Pool Pool
		// Cluster configures key routing, fanout, and optional DNS/auto-discovery.
		Cluster Cluster
		// Failover skips unhealthy nodes; zero disables it.
		// DefaultFailover restores the previous multi-node policy.
		Failover Failover
		// Auth enables text-protocol token auth (-Y) on data connections only;
		// nil disables auth. AutoDiscovery does not send these credentials.
		Auth *Auth
		// AllowFlushAll must be set before Admin On/All Flush; otherwise flush_all is refused.
		AllowFlushAll bool
		// AllowAdmin must be set before Client.Admin.
		AllowAdmin bool
		// AllowSetServers must be set before SetServers and Cluster.ResolverRefresh.
		AllowSetServers bool
		// MaxValueBytes caps write checks and VALUE/VA reads; 0 becomes 1 MiB.
		MaxValueBytes int
		// Observer receives per-op timing. Must be non-blocking; nil disables it.
		// Prefer the separate memcachedotel module over embedding OpenTelemetry here.
		Observer Observer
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
	// Zero timeouts become DialTimeout 3s and Read/WriteTimeout 5s; RetryAttempts 0 becomes 1 attempt.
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
		// RetryAttempts is the number of attempts. 0 and 1 mean one attempt and no retry.
		RetryAttempts int
		// RetryBackoff is the base pause before retrying the same node after a
		// transport/network error. Zero keeps immediate retries (default).
		// Delay is full-jitter min(base*2^(n-1), 250ms). Failover hops to another
		// live node skip the wait. This is not Failover.RetryAfter (quarantine).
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
		// Server is the node whose pool emitted the event.
		Server Server
		// Err is set when the acquire or dial failed.
		Err error
		// Duration covers the wait or dial attempt.
		Duration time.Duration
	}

	// Pool sizes the per-node connection set shared across Client callers.
	// Zero MaxOpen/MaxIdle become 100/10. Negative MaxIdle keeps nothing idle.
	// Zero MaxLifetime, MaxIdleTime, and MinIdle mean no age limit and no warmup.
	// Idle reuse is LIFO (most recently returned first).
	// SharedStreams > 0 multiplexes concurrent meta ops on hot streams.
	Pool struct {
		// MinIdle warms this many idle conns per node; 0 disables warmup.
		MinIdle int
		// MaxIdle caps idle conns kept; 0 → 10; negative keeps nothing idle.
		MaxIdle int
		// MaxOpen caps total conns per node; 0 → 100.
		MaxOpen int
		// MaxLifetime closes conns older than this; 0 means no age limit.
		MaxLifetime time.Duration
		// MaxIdleTime closes idle conns after this duration; 0 means no idle limit.
		MaxIdleTime time.Duration
		// IdleHealthPing, when > 0, periodically sends `version` on idle pooled
		// sockets that have been unused for at least this duration.
		IdleHealthPing time.Duration
		// MaxInFlightWrites sets the Meta write credit per shared stream (0 uses 256).
		// An oversized wave can run alone. Use Cluster.MaxWaveOps to limit wave size.
		// Does not apply to ordinary checkouts or held sessions. Must be >= 0.
		MaxInFlightWrites int
		// SharedStreams, when > 0, enables N hot streams per node. Meta
		// mg/ms/md/ma (and Meta().Batch) multiplex by opaque with
		// write-while-read up to MaxInFlightWrites. Text single-ops still
		// write-coalesce with ordered reads, gated until meta in-flight is
		// idle. Session stays on pool checkout. Zero keeps classic pool checkout.
		// Advanced multiplex knob; must be >= 0.
		SharedStreams int
		// OnAcquire runs only for MaxOpen slot waits (not idle hits or dials).
		// Must be non-blocking; nil disables the hook.
		OnAcquire func(PoolEvent)
		// OnCreate runs after each dial attempt from the pool (including warmup/MinIdle).
		// Must be non-blocking; nil disables the hook.
		OnCreate func(PoolEvent)
	}

	// Cluster configures key routing, bounded fanout, and optional DNS refresh.
	// Key→node routing is Rendezvous + XXH3-64.
	Cluster struct {
		// Namespace is prepended on the wire only (250-byte key limit includes it).
		// Dumps and watch streams still show the wired key.
		Namespace string
		// Selector, when non-nil, replaces built-in Rendezvous+XXH3 routing.
		// Each PickServers call receives the current live membership snapshot;
		// return one of those servers.
		Selector ServerSelector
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
		// ResolveSpec is re-resolved on each tick; empty uses formatted Servers.
		ResolveSpec string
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

		pickBuilder builder
		resolver    resolver
	}

	// Failover quarantines a node after FailureLimit consecutive transport errors.
	// The positive parts of RetryAfter and DeadAfter add up to one quarantine
	// window. A successful response can end it early. If neither duration is
	// positive, quarantine has no deadline.
	Failover struct {
		// FailureLimit is consecutive transport failures before quarantine.
		FailureLimit int
		// RetryAfter contributes to the window; it does not schedule a retry.
		RetryAfter time.Duration
		// DeadAfter adds to the same window, not a separate routing phase.
		DeadAfter time.Duration
		// Eject removes a quarantined node from live picker snapshots after
		// FailureLimit. When Eject is false, liveAddrs keeps the full membership so
		// ordinary routed ops may still hit the node; only first-live paths can
		// skip quarantined members.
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
