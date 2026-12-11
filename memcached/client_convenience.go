package memcached

import (
	"fmt"
	"strings"
)

// NewFromAddrs builds a Client from host specs (host:port, unix://, udp://).
// Specs are joined and parsed with ParseServers, then passed to New with default Config
// (Failover and IdleHealthPing remain off). Prefer NewProductionFromAddrs or
// Config.ApplyProductionDefaults for multi-node production defaults.
func NewFromAddrs(addrs ...string) (*Client, error) {
	servers, err := parseAddrs(addrs...)
	if err != nil {
		return nil, err
	}
	return New(Config{Servers: servers})
}

// NewProductionFromAddrs applies production pool defaults and enables
// DefaultFailover for multiple servers. A single server is always routed to,
// so it is not quarantined by default and LiveServers reports membership,
// not reachability. Use an active check for single-server readiness, or use
// New with an explicit Failover policy to report quarantine.
func NewProductionFromAddrs(addrs ...string) (*Client, error) {
	servers, err := parseAddrs(addrs...)
	if err != nil {
		return nil, err
	}
	cfg := DefaultProduction()
	cfg.Servers = servers
	if len(servers) == 1 {
		cfg.Failover = Failover{}
	}
	return New(cfg)
}

func parseAddrs(addrs ...string) ([]Server, error) {
	if len(addrs) == 0 {
		return nil, fmt.Errorf("empty address: %w", ErrInvalidAddress)
	}
	for _, a := range addrs {
		if strings.TrimSpace(a) == "" {
			return nil, fmt.Errorf("empty address: %w", ErrInvalidAddress)
		}
	}
	return ParseServers(strings.Join(addrs, ","))
}

// ConfigID returns the last committed auto-discovery ConfigID, or 0
// when discovery is off or nothing has committed yet.
func (c *Client) ConfigID() int64 {
	if c == nil || c.rt == nil {
		return 0
	}
	if ms, ok := c.rt.resolver.(*autoDiscoveryResolver); ok {
		return ms.configID.Load()
	}
	return 0
}
