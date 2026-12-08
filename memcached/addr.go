package memcached

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/zeebo/xxh3"
)

// addr is one cluster member after Config validation.
type addr struct {
	Network  string
	Address  string
	ident    string
	hashSeed uint64 // xxh3(ident); Rendezvous node seed for HashSeed(key, seed)
	udp      bool
	slot     int
	pool     atomic.Pointer[connPool]
	// retired is shared by routing snapshots for one continuous membership.
	// A remove/readd gets a fresh flag even when the endpoint ID is unchanged.
	retired *atomic.Bool
}

func (a *addr) isRetired() bool {
	return a != nil && a.retired != nil && a.retired.Load()
}

// newAddr returns a cluster addr with the given network and host.
func newAddr(network, address string) *addr {
	a := &addr{
		Network: network,
		Address: address,
		udp:     isUDPNetwork(network),
	}
	a.ident = endpointID(network, address)
	a.hashSeed = xxh3.HashString(a.ident)
	return a
}

// id returns the canonical identity used by the ring and connection pools.
func (a *addr) id() string {
	if a.ident == "" {
		return endpointID(a.Network, a.Address)
	}
	return a.ident
}

// dial opens a socket to this addr using dialFn when set, otherwise net.Dialer.
func (a *addr) dial(
	ctx context.Context,
	dialTimeout, keepAlive time.Duration,
	dialFn DialContextFunc,
) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	caller := ctx
	if dialFn != nil {
		if dialTimeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, dialTimeout)
			defer cancel()
		}
		raw, err := dialFn(ctx, a.Network, a.Address)
		return raw, classifyDialFailure(caller, err)
	}
	d := &net.Dialer{Timeout: dialTimeout, KeepAlive: keepAlive}
	raw, err := d.DialContext(ctx, a.Network, a.Address)
	return raw, classifyDialFailure(caller, err)
}
