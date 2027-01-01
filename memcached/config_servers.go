package memcached

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"unicode"
)

// ParseServers splits a comma-separated spec (TCP, UDP, or Unix sockets).
// Double-quote a complete token that contains a comma, e.g. `"unix:///tmp/a,b"`.
// Unix paths are cleaned lexically; abstract Unix sockets are not supported.
// DNS names are validated but kept as stable routing tokens. IP literals are
// canonicalized. Use ParseServersContext to bound name and service lookups.
func ParseServers(spec string) ([]Server, error) {
	return ParseServersContext(context.Background(), spec)
}

// ParseServersContext is ParseServers with cancellation for address validation.
func ParseServersContext(ctx context.Context, spec string) ([]Server, error) {
	var resolver defaultResolver
	addrs, err := resolver.Resolve(ctx, spec)
	if err != nil {
		return nil, err
	}
	return addrsToServers(addrs), nil
}

// addrsToServers converts resolved cluster addrs into the public Server list.
func addrsToServers(addrs []*addr) []Server {
	out := make([]Server, 0, len(addrs))
	for _, a := range addrs {
		if a == nil {
			continue
		}
		out = append(out, addrToServer(a))
	}
	return out
}

// addrToServer copies one cluster addr into a Server.
func addrToServer(a *addr) Server {
	return Server{Network: a.Network, Address: a.Address}
}

// serversToAddrs validates Config servers and builds the corresponding cluster addrs.
func serversToAddrs(servers []Server) ([]*addr, error) {
	if len(servers) == 0 {
		return nil, fmt.Errorf("empty address: %w", ErrInvalidAddress)
	}
	out := make([]*addr, 0, len(servers))
	seen := make(map[string]struct{}, len(servers))
	for _, s := range servers {
		network := s.Network
		if network == "" {
			network = "tcp"
		}
		switch network {
		case "tcp", "tcp4", "tcp6", "unix", "udp", "udp4", "udp6":
		default:
			return nil, fmt.Errorf("invalid network %q: %w", network, ErrInvalidNetworkProtocol)
		}
		if strings.TrimSpace(s.Address) == "" {
			return nil, fmt.Errorf("empty address: %w", ErrInvalidAddress)
		}
		if network == "unix" {
			var err error
			s.Address, err = cleanUnixPath(s.Address)
			if err != nil {
				return nil, err
			}
		}
		a := newAddr(network, s.Address)
		if _, ok := seen[a.id()]; ok {
			return nil, fmt.Errorf(
				"duplicate server %s %s: %w",
				network,
				s.Address,
				ErrInvalidAddress,
			)
		}
		seen[a.id()] = struct{}{}
		a.slot = len(out)
		a.retired = &atomic.Bool{}
		out = append(out, a)
	}
	return out, nil
}

// formatServerSpec renders servers as a comma-separated ParseServers spec.
func formatServerSpec(servers []Server) string {
	parts := make([]string, 0, len(servers))
	for _, s := range servers {
		p := s.Address
		network := serverNetwork(s)
		// A bare unix:port is parsed as a Unix socket, not a TCP host.
		if network != "tcp" || strings.HasPrefix(p, "unix:") {
			p = network + "://" + p
		}
		if strings.ContainsAny(p, ",\"") || strings.TrimSpace(p) != p {
			p = strconv.Quote(p)
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, ",")
}

// serverNetwork returns s.Network, or "tcp" when the field is empty.
func serverNetwork(s Server) string {
	if s.Network == "" {
		return "tcp"
	}
	return s.Network
}

// isLoopbackServer reports whether s is a Unix socket, localhost, or a loopback IP.
func isLoopbackServer(s Server) bool {
	if strings.HasPrefix(serverNetwork(s), "unix") {
		return true
	}
	host := s.Address
	if h, _, err := net.SplitHostPort(s.Address); err == nil {
		host = h
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// isStreamNetwork reports whether network is TCP or Unix (including the empty TCP default).
func isStreamNetwork(network string) bool {
	switch network {
	case "", "tcp", "tcp4", "tcp6", "unix":
		return true
	default:
		return false
	}
}

// serversAreUDP reports whether servers use UDP. Call after validateTransportServers.
func serversAreUDP(servers []Server) bool {
	for _, s := range servers {
		if isUDPNetwork(serverNetwork(s)) {
			return true
		}
	}
	return false
}

// parseServerSpec parses the address list without doing DNS lookups.
func parseServerSpec(spec string) ([]Server, error) {
	var out []Server
	for spec != "" {
		spec = strings.TrimLeftFunc(spec, unicode.IsSpace)
		var part string
		if strings.HasPrefix(spec, "\"") {
			quoted, err := strconv.QuotedPrefix(spec)
			if err != nil {
				return nil, fmt.Errorf("invalid quoted address: %w", ErrInvalidAddress)
			}
			part, _ = strconv.Unquote(quoted)
			spec = strings.TrimLeftFunc(spec[len(quoted):], unicode.IsSpace)
			if spec != "" && spec[0] != ',' {
				return nil, fmt.Errorf("missing comma after quoted address: %w", ErrInvalidAddress)
			}
			spec = strings.TrimPrefix(spec, ",")
		} else {
			part, spec, _ = strings.Cut(spec, ",")
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
		}
		s, err := parseServerToken(part)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no available address: %w", ErrInvalidAddress)
	}
	return out, nil
}

func parseServerToken(token string) (Server, error) {
	if after, ok := strings.CutPrefix(token, "unix:"); ok {
		// unix:/path and unix:///path both name an absolute filesystem path.
		p := strings.TrimPrefix(after, "//")
		p, err := cleanUnixPath(p)
		return Server{Network: "unix", Address: p}, err
	}
	network, address := "tcp", token
	if scheme, rest, ok := strings.Cut(token, "://"); ok {
		switch scheme {
		case "tcp", "tcp4", "tcp6", "udp", "udp4", "udp6":
			network, address = scheme, rest
		default:
			return Server{}, fmt.Errorf(
				"invalid network %q: %w",
				scheme,
				ErrInvalidNetworkProtocol,
			)
		}
	}
	if strings.TrimSpace(address) == "" {
		return Server{}, fmt.Errorf("empty address: %w", ErrInvalidAddress)
	}
	address, err := cleanAddr(address)
	return Server{Network: network, Address: address}, err
}

func cleanUnixPath(p string) (string, error) {
	if strings.TrimSpace(p) == "" || strings.ContainsRune(p, 0) {
		return "", fmt.Errorf("invalid unix socket path: %w", ErrInvalidAddress)
	}
	clean := filepath.Clean(p)
	// Abstract sockets have no filesystem mode to check before dialing.
	if strings.HasPrefix(p, "@") || strings.HasPrefix(clean, "@") {
		return "", fmt.Errorf("abstract unix sockets are not supported: %w", ErrInvalidAddress)
	}
	return clean, nil
}

// validateTransportServers rejects mixed UDP/stream clusters and TLS on UDP.
func validateTransportServers(servers []Server, tlsCfg *tls.Config) error {
	var sawUDP, sawStream bool
	for _, s := range servers {
		if isUDPNetwork(serverNetwork(s)) {
			sawUDP = true
		} else if isStreamNetwork(serverNetwork(s)) {
			sawStream = true
		}
	}
	if sawUDP && sawStream {
		return fmt.Errorf("udp cannot be mixed with tcp/unix: %w", ErrMixedTransport)
	}
	if tlsCfg != nil && sawUDP {
		return fmt.Errorf("tls is not supported on UDP: %w", ErrNotSupported)
	}
	return nil
}

// validateAuthAgainstServers rejects token auth on UDP and plaintext auth to non-loopback hosts.
func validateAuthAgainstServers(servers []Server, allowPlain, hasTLS bool) error {
	hasUDP := false
	needsPlaintextGuard := !hasTLS && !allowPlain
	for _, s := range servers {
		if isUDPNetwork(serverNetwork(s)) {
			hasUDP = true
		}
		if needsPlaintextGuard && !isLoopbackServer(s) {
			return fmt.Errorf(
				"token auth requires TLS, unix, loopback, or Auth.AllowPlaintext: %w",
				ErrInvalidArgument,
			)
		}
	}
	if hasUDP {
		return fmt.Errorf("token auth is not supported on UDP: %w", ErrNotSupported)
	}
	return nil
}
