package memcached

import (
	"context"
	"strconv"
	"testing"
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
	noError(t, err)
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
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
	ctx := context.Background()
	noError(t, c.GetMulti(ctx, nil, nil, GetOpts{}))
	noError(t, c.Pipeline().Run(ctx))
	noError(t, c.SetServers(nil))
	isErrorIs(t, c.GetMulti(ctx, nil, nil, GetOpts{}), ErrInvalidAddress)
	isErrorIs(t, c.Pipeline().Run(ctx), ErrInvalidAddress)
	noError(t, c.Close())
	isErrorIs(t, c.GetMulti(ctx, nil, nil, GetOpts{}), ErrClosed)
	isErrorIs(t, c.Pipeline().Run(ctx), ErrClosed)
}

func newDefaultResolver() defaultResolver {
	return defaultResolver{}
}

func TestDefaultResolverResolve(t *testing.T) {
	addrs, err := newDefaultResolver().Resolve("localhost:11211,localhost:11212,localhost:11213")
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
			name: "case1: v4 with domain host",
			args: args{
				addr: "google.com:11211",
			},
			wantErr:     false,
			wantNetwork: "tcp",
			wantAddress: "google.com:11211",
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
			name: "case3: unix socket, not supported yet",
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
			name: "case5: empty address",
			args: args{
				addr: "",
			},
			wantErr: true,
		},
		{
			name: "case6: multiple addresses",
			args: args{
				addr: "localhost:11211,localhost:11212,localhost:11213",
			},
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
			network, addrs, err := newDefaultResolver().resolveAddr(tt.args.addr)
			if tt.wantErr {
				isError(t, err)
				return
			}

			noError(t, err)
			equal(t, tt.wantNetwork, network)
			equal(t, tt.wantAddress, addrs)
		})
	}
}

func TestCanonicalEndpointIdentity(t *testing.T) {
	v4 := newAddr("tcp", "127.0.0.1:11211")
	for _, a := range []*addr{
		newAddr("tcp", "[::ffff:127.0.0.1]:11211"),
		newAddr("tcp4", "127.0.0.1:011211"),
	} {
		equal(t, v4.id(), a.id())
		equal(t, v4.hashSeed, a.hashSeed)
	}
	v6 := newAddr("tcp", "[::1]:11211")
	equal(t, v6.id(), newAddr("tcp6", "[0:0:0:0:0:0:0:1]:11211").id())
	isFalse(t, v6.id() == v4.id())
	isFalse(t, v4.id() == newAddr("tcp6", "[::ffff:127.0.0.1]:11211").id())
	isFalse(t, v4.id() == newAddr("udp4", "127.0.0.1:11211").id())
	isFalse(t, newAddr("tcp", "[fe80::1%en0]:11211").id() == newAddr("tcp", "[fe80::1%en1]:11211").id())

	servers, err := ParseServers("[0:0:0:0:0:0:0:1]:11211,localhost:11211")
	noError(t, err)
	equal(t, "[::1]:11211", servers[0].Address)
	equal(t, "localhost:11211", servers[1].Address)
}
