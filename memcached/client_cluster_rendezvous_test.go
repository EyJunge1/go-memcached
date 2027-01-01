package memcached

import (
	"strings"
	"testing"

	"github.com/zeebo/xxh3"
)

func TestRendezvousPickStableAndDeterministic(t *testing.T) {
	addrs := []*addr{
		newAddr(_clientTestTCPNetwork, "192.0.2.1:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.2:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.3:11211"),
	}
	p := rendezvousPickBuilder{}.Build(addrs)

	key := []byte("user:42")
	idx, node, err := pickAddrIndex(p, addrs, key)
	if err != nil {
		t.Fatal(err)
	}
	if node != addrs[idx] {
		t.Fatalf("index/node mismatch")
	}
	for range 20 {
		idx2, node2, err := pickAddrIndex(p, addrs, key)
		if err != nil {
			t.Fatal(err)
		}
		if idx2 != idx || node2 != node {
			t.Fatalf("unstable pick: first=%d/%v later=%d/%v", idx, node, idx2, node2)
		}
	}
}

func TestRendezvousGoldenScoresAndPicks(t *testing.T) {
	const longKeyRepeats = 25
	addrs := []*addr{
		newAddr(_clientTestTCPNetwork, "192.0.2.1:11211"),
		newAddr(_clientTestTCPNetwork, "cache.example:11211"),
		newAddr(_clientTestTCP6Network, "[2001:0db8::1]:11211"),
	}
	p := &rendezvousPicker{}
	for _, tc := range []struct {
		name   string
		key    string
		scores [3]uint64
		owner  int
	}{
		{"short", "user:42", [3]uint64{0x31f833d0ab860b7b, 0x6e5eba467975ea2a, 0x89b5d8ec8f2d60e2}, 2},
		{"medium", "inventory:17", [3]uint64{0x2d01bbfc690aaf71, 0x95a56fd6219dcb68, 0x118e685d61b279ce}, 1},
		{"long", "session:" + strings.Repeat("0123456789", longKeyRepeats), [3]uint64{0x605bccb44b078e3b, 0xa9fe8ee34a4823c2, 0x00397fda329299fa}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := []byte(tc.key)
			for i, addr := range addrs {
				if got := xxh3.HashSeed(key, addr.hashSeed); got != tc.scores[i] {
					t.Errorf("score for %q = %#016x, want %#016x", addr.id(), got, tc.scores[i])
				}
			}
			idx, node, err := p.PickIndex(addrs, key)
			noError(t, err)
			equal(t, tc.owner, idx)
			same(t, addrs[tc.owner], node)
		})
	}
}

func TestRendezvousRemapOnMembershipChange(t *testing.T) {
	a := []*addr{
		newAddr(_clientTestTCPNetwork, "192.0.2.1:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.2:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.3:11211"),
	}
	p := rendezvousPickBuilder{}.Build(a)
	n1, err := p.Pick(a, []byte("k"))
	if err != nil {
		t.Fatal(err)
	}
	// Drop middle node: remaining owners should stay stable for keys that
	// were not on the removed node (rendezvous property).
	b := []*addr{a[0], a[2]}
	n2, err := p.Pick(b, []byte("k"))
	if err != nil {
		t.Fatal(err)
	}
	if n1 == a[1] {
		// key mapped to removed node — remap is expected
		if n2 != a[0] && n2 != a[2] {
			t.Fatalf("unexpected remap target %v", n2)
		}
		return
	}
	if n2 != n1 {
		t.Fatalf("key remapped away from live owner: before=%v after=%v", n1, n2)
	}
}

func TestDefaultPickBuilderIsRendezvous(t *testing.T) {
	_, ok := defaultPickBuilder().(rendezvousPickBuilder)
	if !ok {
		t.Fatalf("default picker builder = %T", defaultPickBuilder())
	}
}

func TestCleanAddrRejectsQuery(t *testing.T) {
	if _, err := cleanAddr("localhost:11211?weight=2"); err == nil {
		t.Fatal("expected error")
	}
	got, err := cleanAddr("localhost:11211")
	noError(t, err)
	equal(t, "localhost:11211", got)
}

func TestRendezvousPickHotPathDoesNotAllocate(t *testing.T) {
	addrs := []*addr{
		newAddr(_clientTestTCPNetwork, "192.0.2.1:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.2:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.3:11211"),
	}
	p := rendezvousPickBuilder{}.Build(addrs)
	key := []byte("hot-key")
	if _, err := p.Pick(addrs, key); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if _, err := p.Pick(addrs, key); err != nil {
			t.Fatal(err)
		}
	})
	equal(t, float64(0), allocs)
}

func TestRendezvousPickIndexMatchesPick(t *testing.T) {
	addrs := []*addr{
		newAddr(_clientTestTCPNetwork, "192.0.2.1:11211"),
		newAddr(_clientTestTCPNetwork, "192.0.2.2:11211"),
	}
	picker, ok := (&rendezvousPickBuilder{}).Build(addrs).(*rendezvousPicker)
	isTrue(t, ok)
	index, indexed, err := picker.PickIndex(addrs, []byte("key"))
	noError(t, err)
	picked, err := picker.Pick(addrs, []byte("key"))
	noError(t, err)
	equal(t, addrs[index], indexed)
	equal(t, picked, indexed)
}
