package memcached

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"time"
)

// StatsSettings is a best-effort typed view of common `stats settings` keys.
// Advanced-stable helper: unknown keys are ignored, and malformed numeric
// values leave the last valid value unchanged. Fields may grow in minor
// releases; prefer Raw when a key is missing from this struct.
type StatsSettings struct {
	// OldestLive is stats settings oldest_live as Unix time.
	OldestLive time.Time
	// Raw is an independent copy of the input, including names and values.
	Raw []Stat
	// MaxBytes is stats settings maxbytes.
	MaxBytes uint64
	// MaxConns is stats settings maxconns.
	MaxConns int64
	// TCPPort is stats settings tcpport.
	TCPPort int64
	// UDPPort is stats settings udpport.
	UDPPort int64
	// Verbose is stats settings verbosity.
	Verbose int64
	// ItemSizeMax is stats settings item_size_max.
	ItemSizeMax uint64
	// MaxReqsPerEvent is stats settings reqs_per_event.
	MaxReqsPerEvent int64
	// Evictions is whether evictions are enabled.
	Evictions bool
}

// StatsItemsClass is one `stats items` slab class row (prefix items:<class>:).
type StatsItemsClass struct {
	// Class is the slab class id.
	Class uint64
	// Number is items in the class.
	Number uint64
	// Age is the oldest item age.
	Age time.Duration
	// Evicted is the eviction counter.
	Evicted uint64
	// Outofmemory is the OOM counter.
	Outofmemory uint64
}

// ParseStatsSettings maps STAT pairs into StatsSettings (best-effort helper).
// Advanced-stable: prefer []Stat / Raw for keys not listed on the struct.
func ParseStatsSettings(stats []Stat) StatsSettings {
	out := StatsSettings{Raw: cloneStats(stats)}
	for _, s := range stats {
		val := string(s.Value)
		switch string(s.Name) {
		case "maxbytes":
			setStatUint(&out.MaxBytes, val)
		case "maxconns":
			setStatInt(&out.MaxConns, val)
		case "tcpport":
			setStatInt(&out.TCPPort, val)
		case "udpport":
			setStatInt(&out.UDPPort, val)
		case "verbosity":
			setStatInt(&out.Verbose, val)
		case "oldest_live":
			if sec, err := strconv.ParseInt(val, _wireDecimalBase, _wireBitsInt64); err == nil {
				out.OldestLive = time.Unix(sec, 0)
			}
		case "evictions":
			out.Evictions = val == "on" || val == "1"
		case "item_size_max":
			setStatUint(&out.ItemSizeMax, val)
		case "reqs_per_event":
			setStatInt(&out.MaxReqsPerEvent, val)
		}
	}
	return out
}

// ParseStatsItemsClasses extracts items:<id>:* counters into per-class rows.
// Advanced-stable best-effort helper; prefer Raw []Stat for unmapped keys.
func ParseStatsItemsClasses(stats []Stat) []StatsItemsClass {
	byClass := make(map[uint64]*StatsItemsClass, len(stats))
	order := make([]uint64, 0, len(stats))
	for _, s := range stats {
		name := string(s.Name)
		// items:<class>:<field>
		if len(name) < 8 || name[:6] != "items:" {
			continue
		}
		rest := name[6:]
		classStr, field, ok := splitOnce(rest, ':')
		if !ok {
			continue
		}
		class, err := strconv.ParseUint(classStr, _wireDecimalBase, _wireBitsUint64)
		if err != nil {
			continue
		}
		row, exists := byClass[class]
		if !exists {
			row = &StatsItemsClass{Class: class}
			byClass[class] = row
			order = append(order, class)
		}
		val := string(s.Value)
		switch field {
		case "number":
			setStatUint(&row.Number, val)
		case "age":
			setStatDuration(&row.Age, val)
		case "evicted":
			setStatUint(&row.Evicted, val)
		case "outofmemory":
			setStatUint(&row.Outofmemory, val)
		}
	}
	out := make([]StatsItemsClass, 0, len(order))
	for _, c := range order {
		row := byClass[c]
		if row == nil {
			continue
		}
		out = append(out, *row)
	}
	return out
}

// StatsTLS is a typed view of common TLS-related STAT keys (default stats / tls builds).
// Advanced-stable best-effort; fields may grow — prefer Raw when a key is missing.
type StatsTLS struct {
	// SSLMinVersion is ssl_min_version.
	SSLMinVersion string
	// Raw is an independent copy of the input, including names and values.
	Raw []Stat
	// SSLHandshakeErrors is ssl_handshake_errors.
	SSLHandshakeErrors uint64
	// SSLProtoErrors is ssl_proto_errors.
	SSLProtoErrors uint64
	// SSLNewSessions is ssl_new_sessions.
	SSLNewSessions uint64
	// TimeSinceServerCertRefresh is time_since_server_cert_refresh.
	TimeSinceServerCertRefresh time.Duration
}

// ParseStatsTLS maps STAT pairs into StatsTLS (advanced-stable best-effort).
func ParseStatsTLS(stats []Stat) StatsTLS {
	out := StatsTLS{Raw: cloneStats(stats)}
	for _, s := range stats {
		val := string(s.Value)
		switch string(s.Name) {
		case "ssl_handshake_errors":
			setStatUint(&out.SSLHandshakeErrors, val)
		case "ssl_proto_errors":
			setStatUint(&out.SSLProtoErrors, val)
		case "ssl_min_version":
			out.SSLMinVersion = val
		case "ssl_new_sessions":
			setStatUint(&out.SSLNewSessions, val)
		case "time_since_server_cert_refresh":
			setStatDuration(&out.TimeSinceServerCertRefresh, val)
		}
	}
	return out
}

// StatsProxy is a typed view of common proxy_* STAT keys.
// Advanced-stable best-effort; fields may grow — prefer Raw/Extra when missing.
type StatsProxy struct {
	// Extra holds other proxy_* keys not mapped above.
	Extra map[string]string
	// Raw is an independent copy of the input, including names and values.
	Raw []Stat
	// ConfigVersion is proxy_config_version.
	ConfigVersion uint64
	// ConfigBytes is proxy_config_bytes.
	ConfigBytes uint64
	// ConfigReload is proxy_config_reload.
	ConfigReload uint64
}

// ParseStatsProxy maps STAT pairs whose names start with proxy_ into StatsProxy.
func ParseStatsProxy(stats []Stat) StatsProxy {
	out := StatsProxy{Raw: cloneStats(stats), Extra: make(map[string]string, len(stats))}
	for _, s := range stats {
		name := string(s.Name)
		if len(name) < 6 || name[:6] != "proxy_" {
			continue
		}
		val := string(s.Value)
		switch name {
		case "proxy_config_version":
			setStatUint(&out.ConfigVersion, val)
		case "proxy_config_bytes":
			setStatUint(&out.ConfigBytes, val)
		case "proxy_config_reload":
			setStatUint(&out.ConfigReload, val)
		default:
			out.Extra[name] = val
		}
	}
	return out
}

// StatsExtstore is a typed view of common extstore STAT keys.
// Advanced-stable best-effort; fields may grow — prefer Raw/Extra when missing.
type StatsExtstore struct {
	// Extra holds other extstore_* keys not mapped above.
	Extra map[string]string
	// Raw is an independent copy of the input, including names and values.
	Raw []Stat
	// PageAllocs is extstore page alloc counter.
	PageAllocs uint64
	// PageExpiries is extstore page expiry counter.
	PageExpiries uint64
	// PageEvictions is extstore page eviction counter.
	PageEvictions uint64
	// PageReclaims is extstore page reclaim counter.
	PageReclaims uint64
	// PageOutBytes is extstore page out bytes.
	PageOutBytes uint64
}

// ParseStatsExtstore maps STAT pairs whose names start with extstore_ or are
// known extstore counters into StatsExtstore.
func ParseStatsExtstore(stats []Stat) StatsExtstore {
	out := StatsExtstore{Raw: cloneStats(stats), Extra: make(map[string]string, len(stats))}
	for _, s := range stats {
		name := string(s.Name)
		val := string(s.Value)
		switch name {
		case "extstore_page_allocs", "page_allocs":
			setStatUint(&out.PageAllocs, val)
		case "extstore_page_expiries", "page_expiries":
			setStatUint(&out.PageExpiries, val)
		case "extstore_page_evictions", "page_evictions":
			setStatUint(&out.PageEvictions, val)
		case "extstore_page_reclaims", "page_reclaims":
			setStatUint(&out.PageReclaims, val)
		case "extstore_bytes_written":
			setStatUint(&out.PageOutBytes, val)
		default:
			if len(name) >= 9 && name[:9] == "extstore_" {
				out.Extra[name] = val
			}
		}
	}
	return out
}

func cloneStats(stats []Stat) []Stat {
	if len(stats) == 0 {
		return nil
	}
	out := make([]Stat, len(stats))
	for i, s := range stats {
		out[i] = Stat{Name: bytes.Clone(s.Name), Value: bytes.Clone(s.Value)}
	}
	return out
}

func setStatUint(dst *uint64, val string) {
	if n, err := strconv.ParseUint(val, _wireDecimalBase, _wireBitsUint64); err == nil {
		*dst = n
	}
}

func setStatInt(dst *int64, val string) {
	if n, err := strconv.ParseInt(val, _wireDecimalBase, _wireBitsInt64); err == nil {
		*dst = n
	}
}

func setStatDuration(dst *time.Duration, val string) {
	if sec, err := strconv.ParseInt(
		val,
		_wireDecimalBase,
		_wireBitsInt64,
	); err == nil &&
		sec >= 0 {
		const maxSec = math.MaxInt64 / int64(time.Second)
		*dst = time.Duration(min(sec, maxSec)) * time.Second
	}
}

func splitOnce(s string, sep byte) (a, b string, ok bool) {
	return strings.Cut(s, string(sep))
}
