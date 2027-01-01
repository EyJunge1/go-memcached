package memcached

import (
	"fmt"
	"slices"
	"sync/atomic"
)

// ServerSelector picks a configured server for a key. Implementations must be
// safe for concurrent use and treat each PickServer snapshot as immutable.
// When set on Config.Cluster.Selector, it replaces built-in Rendezvous+XXH3 routing.
type ServerSelector interface {
	// PickServer selects a server for the namespace-prefixed key. It is called
	// only for multiple candidates. With Eject enabled, quarantined servers
	// are omitted unless all members are quarantined.
	// The servers slice is read-only and may be shared across calls. It can be
	// retained; copy it before modifying, sorting, or appending to it.
	// The key is borrowed only for this call: do not modify it, and copy it
	// before retaining it. Return an element of servers or an error.
	PickServer(servers []Server, key []byte) (Server, error)
}

var (
	_ builder       = selectorBuilder{}
	_ picker        = (*selectorPicker)(nil)
	_ indexedPicker = (*selectorPicker)(nil)
)

// selectorBuilder adapts a public ServerSelector into the internal builder.
type selectorBuilder struct {
	sel ServerSelector
}

func (b selectorBuilder) Build(addrs []*addr) picker {
	return &selectorPicker{sel: b.sel, full: newSelectorSnapshot(addrs)}
}

type selectorSnapshot struct {
	addrs   []*addr
	servers []Server
}

// Both slices stay immutable after publication. Only servers is exposed to the selector.
func newSelectorSnapshot(addrs []*addr) selectorSnapshot {
	servers := addrsToServers(addrs)
	return selectorSnapshot{addrs: addrs, servers: slices.Clip(servers)}
}

type selectorPicker struct {
	sel ServerSelector
	// Cache only the most recent filtered view, so health churn cannot grow the cache.
	filtered atomic.Pointer[selectorSnapshot]
	full     selectorSnapshot
}

func (p *selectorPicker) serversFor(addrs []*addr) []Server {
	if slices.Equal(p.full.addrs, addrs) {
		return p.full.servers
	}
	if view := p.filtered.Load(); view != nil && slices.Equal(view.addrs, addrs) {
		return view.servers
	}
	view := newSelectorSnapshot(addrs)
	p.filtered.Store(&view)
	return view.servers
}

func (p *selectorPicker) Pick(addrs []*addr, key []byte) (*addr, error) {
	_, node, err := p.PickIndex(addrs, key)
	return node, err
}

func (p *selectorPicker) PickIndex(addrs []*addr, key []byte) (int, *addr, error) {
	switch len(addrs) {
	case 0:
		return 0, nil, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
	case 1:
		if addrs[0] == nil {
			return 0, nil, fmt.Errorf("no servers configured: %w", ErrInvalidAddress)
		}
		return 0, addrs[0], nil
	}
	if p == nil || p.sel == nil {
		return 0, nil, fmt.Errorf("nil selector: %w", ErrInvalidArgument)
	}
	got, err := p.sel.PickServer(p.serversFor(addrs), key)
	if err != nil {
		return 0, nil, err
	}
	// A selector normally returns a Server verbatim. Keep canonical matching for
	// equivalent spellings without paying for normalization on the common path.
	network := serverNetwork(got)
	for i, a := range addrs {
		if a != nil && a.Network == network && a.Address == got.Address {
			return i, a, nil
		}
	}
	id := endpointID(network, got.Address)
	for i, a := range addrs {
		if a != nil && a.id() == id {
			return i, a, nil
		}
	}
	return 0, nil, fmt.Errorf(
		"selector returned unknown server %s: %w",
		got.Address,
		ErrInvalidAddress,
	)
}
