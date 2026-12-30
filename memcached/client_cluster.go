package memcached

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

var _ resolver = defaultResolver{}

type (
	// resolver turns a server spec into addresses.
	resolver interface {
		Resolve(ctx context.Context, spec string) ([]*addr, error)
	}

	// picker chooses a node for a key.
	picker interface {
		Pick(addrs []*addr, key []byte) (*addr, error)
	}

	indexedPicker interface {
		PickIndex(addrs []*addr, key []byte) (int, *addr, error)
	}
)

type (
	// builder constructs a picker for a snapshot of addrs.
	builder interface {
		Build(addrs []*addr) picker
	}

	// defaultResolver validates parsed address specs without replacing DNS names.
	defaultResolver struct{ dns *net.Resolver }
)

// Resolve parses and validates a server spec within ctx.
func (r defaultResolver) Resolve(ctx context.Context, spec string) ([]*addr, error) {
	servers, err := parseServerSpec(spec)
	if err != nil {
		return nil, err
	}
	result := make([]*addr, 0, len(servers))
	for _, s := range servers {
		if err := r.validateEndpoint(ctx, s); err != nil {
			return nil, fmt.Errorf("invalid address %s %s: %w", s.Network, s.Address, err)
		}
		_, address := canonicalEndpoint(s.Network, s.Address)
		result = append(result, newAddr(s.Network, address))
	}
	return result, nil
}

func (r defaultResolver) validateEndpoint(ctx context.Context, s Server) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.Network == "unix" {
		return nil // parseServerSpec already checked and cleaned the path.
	}
	host, port, err := net.SplitHostPort(s.Address)
	if err != nil {
		return err
	}
	dns := r.dns
	if dns == nil {
		dns = net.DefaultResolver
	}
	if _, err := dns.LookupPort(ctx, s.Network[:3], port); err != nil {
		return err
	}
	if host == "" {
		return nil // wildcard; the dial network still determines the family
	}
	family := "ip" + s.Network[3:]
	matches := func(ip netip.Addr) bool {
		switch family {
		case "ip4":
			return ip.Unmap().Is4() && ip.Zone() == ""
		case "ip6":
			return ip.Is6() && !ip.Is4In6()
		default:
			return true
		}
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if matches(ip) {
			return nil
		}
	} else {
		ips, err := dns.LookupNetIP(ctx, family, host)
		if err != nil {
			return err
		}
		for _, ip := range ips {
			if matches(ip) {
				return nil
			}
		}
	}
	return fmt.Errorf("no address for %s: %w", family, ErrInvalidAddress)
}

// canonicalEndpoint normalizes equivalent IP literals without resolving DNS or
// changing the network used to dial. Incompatible family-specific endpoints
// retain their identity rather than sharing a pool with a dialable endpoint.
func canonicalEndpoint(network, address string) (string, string) {
	switch network {
	case "unix":
		if clean, err := cleanUnixPath(address); err == nil {
			address = clean
		}
		return network, address
	case "tcp", "tcp4", "tcp6", "udp", "udp4", "udp6":
	default:
		return network, address
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return network, address
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return network, address
	}
	if ip.Zone() == "" {
		ip = ip.Unmap()
	}
	switch network {
	case "tcp4", "udp4":
		if !ip.Is4() {
			return network, address
		}
		network = network[:3]
	case "tcp6", "udp6":
		if ip.Is4() {
			return network, address
		}
		network = network[:3]
	}
	const portBits = 16
	if n, err := strconv.ParseUint(port, _wireDecimalBase, portBits); err == nil {
		port = strconv.FormatUint(n, _wireDecimalBase)
	}
	return network, net.JoinHostPort(ip.String(), port)
}

func endpointID(network, address string) string {
	network, address = canonicalEndpoint(network, address)
	return network + "\x00" + address
}

// configuredServer matches a pin by the same endpoint identity used by routing.
func (c *Client) configuredServer(server Server) (*addr, error) {
	addrs, _, err := c.routingSnapshot()
	if err != nil {
		return nil, err
	}
	id := endpointID(serverNetwork(server), server.Address)
	for _, node := range addrs {
		if node != nil && node.id() == id {
			return node, nil
		}
	}
	return nil, nil
}

// replaceServerMembershipLocked installs prepared membership and registers
// retirement with Close. Callers must invoke the returned cleanup, if any,
// after unlocking c.mu.
func (c *Client) replaceServerMembershipLocked(
	servers []Server, addrs []*addr, p picker, keep map[string]struct{}, updateSpec bool,
) (retire func()) {
	c.retireRemovedHealth(addrs, keep)
	next, pools := c.rotateConnPools(addrs, keep)
	streams := c.detachRemovedStreams(keep)
	c.commitServerMembership(servers, addrs, p, next, updateSpec)
	if len(pools) == 0 && len(streams) == 0 {
		return nil
	}
	c.retiring.Add(1)
	return func() {
		defer c.retiring.Done()
		for _, pool := range pools {
			pool.stopPool()
		}
		for _, stream := range streams {
			stream.stopStream()
		}
		for _, stream := range streams {
			stream.wg.Wait()
		}
		for _, pool := range pools {
			pool.cleanerWG.Wait()
		}
	}
}

// routingSnapshot reads membership and its picker at the same linearization
// point as SetServers. Published slices and routing fields are immutable.
func (c *Client) routingSnapshot() ([]*addr, picker, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed.Load() {
		return nil, nil, ErrClosed
	}
	return c.addrs, c.picker, nil
}

// pickClusterNode is the common entry point for key-routed operations.
func (c *Client) pickClusterNode(key []byte) (*addr, error) {
	addrs, p, err := c.routingSnapshot()
	if err != nil {
		return nil, err
	}
	addrs = c.liveAddrs(addrs)
	_, node, err := pickAddrIndex(p, addrs, key)
	if err != nil {
		return nil, fmt.Errorf("pick node: %w", err)
	}
	return node, nil
}

// expireRoutingQuarantines publishes elapsed quarantines before cached routes are reused.
func (c *Client) expireRoutingQuarantines() {
	if c.rt != nil && c.rt.failover.Eject && c.deadDirty.Load() {
		c.healthMu.Lock()
		now := resolveClock(c.now)()
		for id := range c.deadUntil {
			c.isQuarantinedLocked(id, now)
		}
		c.healthMu.Unlock()
	}
}

func pickAddrIndex(p picker, addrs []*addr, key []byte) (int, *addr, error) {
	if len(addrs) == 0 || p == nil {
		return 0, nil, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	}
	if len(addrs) == 1 && addrs[0] != nil {
		return 0, addrs[0], nil
	}
	if indexed, ok := p.(indexedPicker); ok {
		i, node, err := indexed.PickIndex(addrs, key)
		if err != nil {
			return 0, nil, err
		}
		if i < 0 || i >= len(addrs) || addrs[i] != node {
			return 0, nil, fmt.Errorf(
				"indexed picker returned an address outside its snapshot: %w",
				ErrInvalidAddress,
			)
		}
		return i, node, nil
	}
	node, err := p.Pick(addrs, key)
	if err != nil {
		return 0, nil, err
	}
	i, err := pipelineAddrIndex(addrs, node)
	if err != nil {
		return 0, nil, err
	}
	return i, node, nil
}

// cleanAddr rejects address query parameters (legacy ?weight= is unsupported).
func cleanAddr(address string) (string, error) {
	if strings.Contains(address, "?") {
		return "", fmt.Errorf("address query parameters are not supported: %w", ErrInvalidAddress)
	}
	return address, nil
}
