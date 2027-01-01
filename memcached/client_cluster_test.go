package memcached

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"
)

const (
	_clientTestTCPNetwork      = "tcp"
	_clientTestTCP4Network     = "tcp4"
	_clientTestTCP6Network     = "tcp6"
	_clientTestLoopbackAddress = "127.0.0.1:11211"
)

func TestCanonicalMembershipPinsAndDuplicateAliases(t *testing.T) {
	const expanded = "[0:0:0:0:0:0:0:1]:11211"
	const compressed = "[::1]:11211"
	c := testClient(t, compressed, func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowSetServers = true
	})
	pin := Server{Network: "tcp6", Address: expanded}
	_, node, err := c.On(pin).resolve()
	if err != nil {
		t.Fatal(err)
	}
	equal(t, compressed, node.Address)
	admin := mustAdmin(t, c).On(pin)
	adminNode, _, err := admin.resolveTarget()
	noError(t, err)
	equal(t, node, adminNode)

	aliases := []Server{{Address: compressed}, pin}
	_, err = New(Config{Servers: aliases})
	isErrorIs(t, err, ErrInvalidAddress)
	isErrorIs(t, c.SetServers(aliases), ErrInvalidAddress)
	equal(t, []Server{{Network: "tcp", Address: compressed}}, c.Servers())
}

func TestEmptyTextOperationsRejectEmptyMembership(t *testing.T) {
	var noKeys [][]byte
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
	ctx := context.Background()
	noError(t, c.GetMulti(ctx, noKeys, nil, GetOpts{}))
	noError(t, c.Pipeline().Run(ctx))
	noError(t, c.SetServers(nil))
	isErrorIs(t, c.GetMulti(ctx, noKeys, nil, GetOpts{}), ErrInvalidAddress)
	isErrorIs(t, c.Pipeline().Run(ctx), ErrInvalidAddress)
	noError(t, c.Close())
	isErrorIs(t, c.GetMulti(ctx, noKeys, nil, GetOpts{}), ErrClosed)
	isErrorIs(t, c.Pipeline().Run(ctx), ErrClosed)
}

func newDefaultResolver() defaultResolver {
	return defaultResolver{}
}

func TestDefaultResolverResolve(t *testing.T) {
	addrs, err := newDefaultResolver().Resolve(context.Background(), "localhost:11211,localhost:11212,localhost:11213")
	if err != nil {
		t.Fatal(err)
	}

	if len(addrs) != 3 {
		t.Fatalf("expected 3 addrs, got %d", len(addrs))
	}

	for i, addr := range addrs {
		equal(t, "localhost:1121"+strconv.Itoa(i+1), addr.Address)
		equal(t, "tcp", addr.Network)
	}
}

func TestDefaultResolverResolveAddr(t *testing.T) {
	type args struct {
		addr string
	}

	tests := []struct {
		name        string
		args        args
		wantErr     bool
		wantNetwork string
		wantAddress string
	}{
		{
			name: "case1: v4",
			args: args{
				addr: "localhost:11211",
			},
			wantErr:     false,
			wantNetwork: "tcp",
			wantAddress: "localhost:11211",
		},

		{
			name: "case2: ip v6",
			args: args{
				addr: "[::1]:11211",
			},
			wantErr:     false,
			wantNetwork: "tcp",
			wantAddress: "[::1]:11211",
		},
		{
			name: "case3: Unix socket",
			args: args{
				addr: "unix:///tmp/memcached.sock",
			},
			wantErr:     false,
			wantNetwork: "unix",
			wantAddress: "/tmp/memcached.sock",
		},
		{
			name: "case4: invalid address",
			args: args{
				addr: "invalid_address",
			},
			wantErr: true,
		},
		{
			name:    "case5: empty address",
			wantErr: true,
		},

		{
			name: "case7: udp",
			args: args{
				addr: "udp://localhost:11211",
			},
			wantErr:     false,
			wantNetwork: "udp",
			wantAddress: "localhost:11211",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addrs, err := newDefaultResolver().Resolve(context.Background(), tt.args.addr)
			if tt.wantErr {
				isError(t, err)
				return
			}

			noError(t, err)
			hasLen(t, addrs, 1)
			equal(t, tt.wantNetwork, addrs[0].Network)
			equal(t, tt.wantAddress, addrs[0].Address)
		})
	}
}

func TestCanonicalEndpointIdentity(t *testing.T) {
	v4 := newAddr(_clientTestTCPNetwork, _clientTestLoopbackAddress)
	for _, a := range []*addr{
		newAddr(_clientTestTCPNetwork, "[::ffff:127.0.0.1]:11211"),
		newAddr(_clientTestTCP4Network, "127.0.0.1:011211"),
	} {
		equal(t, v4.id(), a.id())
		equal(t, v4.hashSeed, a.hashSeed)
	}
	v6 := newAddr(_clientTestTCPNetwork, "[::1]:11211")
	equal(t, v6.id(), newAddr(_clientTestTCP6Network, "[0:0:0:0:0:0:0:1]:11211").id())
	isFalse(t, v6.id() == v4.id())
	isFalse(t, v4.id() == newAddr(_clientTestTCP6Network, "[::ffff:127.0.0.1]:11211").id())
	isFalse(t, v4.id() == newAddr("udp4", _clientTestLoopbackAddress).id())
	isFalse(
		t,
		newAddr(
			_clientTestTCPNetwork,
			"[fe80::1%en0]:11211",
		).id() ==
			newAddr(
				_clientTestTCPNetwork,
				"[fe80::1%en1]:11211",
			).id(),
	)

	servers, err := ParseServers("[0:0:0:0:0:0:0:1]:11211,localhost:11211")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "[::1]:11211", servers[0].Address)
	equal(t, "localhost:11211", servers[1].Address)
}

func TestUnixServerSpecs(t *testing.T) {
	for _, spec := range []string{"unix:", "unix://", "unix://@abstract", `"unix://\x00abstract"`} {
		_, err := ParseServers(spec)
		isErrorIs(t, err, ErrInvalidAddress)
	}
	for _, path := range []string{"", "@abstract", "\x00abstract"} {
		_, err := New(Config{Servers: []Server{{Network: "unix", Address: path}}})
		isErrorIs(t, err, ErrInvalidAddress)
	}
	servers, err := ParseServers(
		`127.0.0.1:11211, "unix:/tmp/nested/../a,b?.sock", unix:///tmp/c.sock`,
	)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, []Server{
		{Network: "tcp", Address: "127.0.0.1:11211"},
		{Network: "unix", Address: "/tmp/a,b?.sock"},
		{Network: "unix", Address: "/tmp/c.sock"},
	}, servers)
	_, err = New(
		Config{Servers: []Server{servers[1], {Network: "unix", Address: "/tmp/sub/../a,b?.sock"}}},
	)
	isErrorIs(t, err, ErrInvalidAddress)

	c, err := NewProductionFromAddrs(_clientTestLoopbackAddress, `"unix:///tmp/a,b?.sock"`)
	c = requireClient(t, c, err)
	defer func() { _ = c.Close() }()
	equal(t, servers[:2], c.Servers())
	roundTrip, err := ParseServers(c.resolveSpec)
	noError(t, err)
	equal(t, servers[:2], roundTrip)
}

func TestUnixHandBuiltServerRefresh(t *testing.T) {
	server := Server{Network: "unix", Address: t.TempDir() + "/nested/../a,b.sock "}
	c := mustNewClient(t, Config{Servers: []Server{server}})
	defer func() { _ = c.Close() }()
	want := Server{Network: "unix", Address: filepath.Clean(server.Address)}
	version := c.clusterVersion.Load()
	isFalse(t, c.refreshMembership(false))
	noError(t, c.ResolverErr())
	equal(t, []Server{want}, c.Servers())
	equal(t, version, c.clusterVersion.Load())
	pinned, err := c.configuredServer(server)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, want, addrToServer(requirePtr(t, pinned)))
}

func TestResolverRefreshKeepsExactNetworkFamily(t *testing.T) {
	for _, s := range []Server{
		{Network: "tcp4", Address: "127.0.0.1:11211"},
		{Network: "tcp6", Address: "[::1]:11211"},
		{Network: "udp4", Address: "127.0.0.1:11211"},
		{Network: "udp6", Address: "[::1]:11211"},
	} {
		t.Run(s.Network, func(t *testing.T) {
			c := mustNewClient(t, Config{Servers: []Server{s}, AllowSetServers: true})
			defer func() { _ = c.Close() }()
			for _, address := range []string{s.Address, s.Address[:len(s.Address)-1] + "2"} {
				s.Address = address
				noError(t, c.SetServers([]Server{s}))
				version := c.clusterVersion.Load()
				parsed, err := ParseServers(c.resolveSpec)
				noError(t, err)
				equal(t, []Server{s}, parsed)
				isFalse(t, c.refreshMembership(false))
				noError(t, c.ResolverErr())
				equal(t, []Server{s}, c.Servers())
				equal(t, version, c.clusterVersion.Load())
			}
		})
	}
	for _, spec := range []string{"tcp4://[::1]:11211", "tcp6://127.0.0.1:11211", "udp6://[::ffff:127.0.0.1]:11211"} {
		_, err := ParseServers(spec)
		isErrorIs(t, err, ErrInvalidAddress)
	}
}
