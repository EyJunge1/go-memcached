package memcached

import (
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
		Resolve(spec string) ([]*addr, error)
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

	// defaultResolver parses host:port, unix://, and udp:// specs.
	defaultResolver struct{}
)

// Resolve parses a comma-separated server spec into addrs.
func (r defaultResolver) Resolve(spec string) ([]*addr, error) {
	if spec == "" {
		return nil, fmt.Errorf("empty address: %w", ErrInvalidAddress)
	}

	addrs := strings.Split(spec, ",")
	result := make([]*addr, 0, len(addrs))

	for _, address := range addrs {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}

		raw, err := cleanAddr(address)
		if err != nil {
			return nil, err
		}

		network, resolvedAddr, err := r.resolveAddr(raw)
		if err != nil {
			return nil, err
		}

		result = append(result, newAddr(network, resolvedAddr))
	}

	if len(result) == 0 {
		return nil, fmt.Errorf("no available address: %w", ErrInvalidAddress)
	}

	return result, nil
}

// resolveAddr maps one host, unix://, or udp:// token onto a network and address.
func (r defaultResolver) resolveAddr(address string) (network, addr string, err error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return "", "", fmt.Errorf("empty address: %w", ErrInvalidAddress)
	}

	network, addr = "tcp", address
	switch {
	case strings.HasPrefix(address, "unix://"):
		network = "unix"
		addr = strings.TrimPrefix(address, "unix://")
	case strings.HasPrefix(address, "udp://"):
		network = "udp"
		addr = strings.TrimPrefix(address, "udp://")
	}

	switch network {
	case "tcp":
		_, err = net.ResolveTCPAddr(network, addr)
	case "udp":
		_, err = net.ResolveUDPAddr(network, addr)
	case "unix":
		_, err = net.ResolveUnixAddr(network, addr)
	}
	if err != nil {
		return "", "", fmt.Errorf("invalid address: %s: %w", address, err)
	}
	_, addr = canonicalEndpoint(network, addr)
	return network, addr, nil
}

// canonicalEndpoint normalizes equivalent IP literals without resolving DNS or
// changing the network used to dial. Incompatible family-specific endpoints
// retain their identity rather than sharing a pool with a dialable endpoint.
func canonicalEndpoint(network, address string) (string, string) {
	switch network {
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
	if n, err := strconv.ParseUint(port, 10, 16); err == nil {
		port = strconv.FormatUint(n, 10)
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
