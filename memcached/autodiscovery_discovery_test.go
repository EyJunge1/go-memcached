package memcached

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAutoDiscoveryRejectsDeadlineFailure(t *testing.T) {
	raw := &deadlineFailureConn{}
	r := &autoDiscoveryResolver{
		lifeCtx: t.Context(),
		rt: &runtime{dialContext: func(context.Context, string, string) (net.Conn, error) {
			return raw, nil
		}},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := r.fetchConfig(ctx, _clientTestTCPNetwork, "127.0.0.1:11211")
	isErrorIs(t, err, ErrTransport)
	isErrorIs(t, err, io.ErrClosedPipe)
	isFalse(t, raw.wrote)
	isTrue(t, raw.closed)
}

func TestAutoDiscoveryE2E(t *testing.T) {
	disc := startFakeDiscovery(t)
	n1 := startFakeMemcached(t)
	n2 := startFakeMemcached(t)
	disc.setConfig(1, []string{n1.Addr()})

	obs := &recordingObserver{}
	c, err := New(Config{
		Servers:         []Server{{Address: "127.0.0.1:1"}},
		AllowSetServers: true,
		Observer:        obs,
		Cluster: Cluster{
			AutoDiscovery:   true,
			ResolverRefresh: time.Hour, // manual refresh via refreshMembership
			ResolveSpec:     disc.Addr(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	if got := c.Servers(); len(got) != 1 || got[0].Address != n1.Addr() {
		t.Fatalf("eager servers=%v", got)
	}
	ms := requireType[*autoDiscoveryResolver](t, c.rt.resolver)
	if ms.configID.Load() != 1 {
		t.Fatalf("configID=%d", ms.configID.Load())
	}

	// Same ConfigID: membership unchanged, ID stays committed.
	disc.setConfig(1, []string{n1.Addr()})
	c.refreshMembership(false)
	if got := c.Servers(); len(got) != 1 || got[0].Address != n1.Addr() {
		t.Fatalf("same-id servers=%v", got)
	}

	// ConfigID regression: keep prior membership.
	disc.setConfig(0, []string{n2.Addr()})
	c.refreshMembership(false)
	isErrorIs(t, c.ResolverErr(), ErrDiscoveryConfigID)
	if got := c.Servers(); len(got) != 1 || got[0].Address != n1.Addr() {
		t.Fatalf("regress servers=%v", got)
	}

	// ConfigID advance: swap nodes.
	disc.setConfig(2, []string{n2.Addr()})
	c.refreshMembership(false)
	if got := c.Servers(); len(got) != 1 || got[0].Address != n2.Addr() {
		t.Fatalf("advance servers=%v", got)
	}
	if ms.configID.Load() != 2 {
		t.Fatalf("configID after advance=%d", ms.configID.Load())
	}

	// Broken payload: stand remains, ResolverErr set.
	disc.setBroken()
	c.refreshMembership(false)
	if got := c.Servers(); len(got) != 1 || got[0].Address != n2.Addr() {
		t.Fatalf("broken servers=%v", got)
	}
	if c.ResolverErr() == nil {
		t.Fatal("expected ResolverErr on broken payload")
	}

	// A valid-looking update with a short declaration must not commit.
	disc.setRaw("CONFIG cluster 0 19\r\n9\nh|127.0.0.1|11211\n\r\nEND\r\n")
	c.refreshMembership(false)
	isErrorIs(t, c.ResolverErr(), ErrMalformedResponse)
	equal(t, int64(2), ms.configID.Load())
	equal(t, n2.Addr(), mustServers(t, c, 1)[0].Address)

	// Empty nodes: stand remains.
	disc.setRaw(fakeDiscoveryFrame("9\n\n"))
	c.refreshMembership(false)
	if got := c.Servers(); len(got) != 1 || got[0].Address != n2.Addr() {
		t.Fatalf("empty servers=%v", got)
	}

	// Poll dial error: stand remains.
	disc.closeListener()
	c.refreshMembership(false)
	if got := c.Servers(); len(got) != 1 || got[0].Address != n2.Addr() {
		t.Fatalf("dial-fail servers=%v", got)
	}

	evs := obs.snapshot()
	var sawDiscovery bool
	for _, e := range evs {
		if e.Op == OpDiscovery {
			sawDiscovery = true
			break
		}
	}
	if !sawDiscovery {
		t.Fatal("expected discovery OpEvent")
	}
}

type fakeDiscovery struct {
	ln      net.Listener
	wg      sync.WaitGroup
	mu      sync.Mutex
	payload []byte
	closed  atomic.Bool
}

func (f *fakeDiscovery) Addr() string {
	return f.ln.Addr().String()
}

func (f *fakeDiscovery) closeListener() {
	if f.closed.Swap(true) {
		return
	}
	_ = f.ln.Close()
}

func (f *fakeDiscovery) setConfig(id int64, nodes []string) {
	parts := make([]string, 0, len(nodes))
	for _, n := range nodes {
		host, port, err := net.SplitHostPort(n)
		if err != nil {
			host, port = n, "11211"
		}
		parts = append(parts, host+"|"+host+"|"+port)
	}
	body := strconv.FormatInt(id, 10) + "\n" + strings.Join(parts, " ") + "\n"
	f.setRaw(fakeDiscoveryFrame(body))
}

func fakeDiscoveryFrame(body string) string {
	return "CONFIG cluster 0 " + strconv.Itoa(len(body)) + "\r\n" + body + "\r\nEND\r\n"
}

func (f *fakeDiscovery) setBroken() {
	f.setRaw("NOT CONFIG\r\n")
}

func (f *fakeDiscovery) setRaw(payload string) {
	f.mu.Lock()
	f.payload = []byte(payload)
	f.mu.Unlock()
}

func (f *fakeDiscovery) serve() {
	defer f.wg.Done()
	for {
		cn, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.wg.Add(1)
		go f.handle(cn)
	}
}

func (f *fakeDiscovery) handle(cn net.Conn) {
	defer f.wg.Done()
	defer func() { _ = cn.Close() }()
	_ = cn.SetDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(cn)
	line, err := r.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return
	}
	if !strings.HasPrefix(strings.TrimSpace(line), "config get cluster") {
		_, _ = io.WriteString(cn, "ERROR\r\n")
		return
	}
	f.mu.Lock()
	payload := append([]byte(nil), f.payload...)
	f.mu.Unlock()
	_, _ = cn.Write(payload)
}

func startFakeDiscovery(t testing.TB) *fakeDiscovery {
	t.Helper()
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	f := &fakeDiscovery{ln: ln}
	f.setConfig(1, []string{"127.0.0.1:11211"})
	f.wg.Add(1)
	go f.serve()
	t.Cleanup(func() {
		f.closeListener()
		f.wg.Wait()
	})
	return f
}

func TestAutoDiscoveryObserverDiscoveryEvent(t *testing.T) {
	disc := startFakeDiscovery(t)
	node := startFakeMemcached(t)
	disc.setConfig(7, []string{node.Addr()})
	obs := &recordingObserver{}
	c, err := New(Config{
		Servers:         []Server{{Address: "127.0.0.1:1"}},
		AllowSetServers: true,
		Observer:        obs,
		Cluster: Cluster{
			AutoDiscovery:   true,
			ResolverRefresh: time.Hour,
			ResolveSpec:     disc.Addr(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_ = context.Background()
	evs := obs.snapshot()
	found := false
	for _, e := range evs {
		if e.Op == OpDiscovery && e.ConfigID == 7 && e.Keys == 1 && e.Err == nil {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("discovery events=%v", evs)
	}
}

func TestAutoDiscoveryOverlappingPollsKeepNewestMembership(t *testing.T) {
	clientConn, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close(); _ = clientConn.Close() })
	c := testClient(t, "127.0.0.1:1")
	r := newAutoDiscoveryResolver("127.0.0.1:11211", c.rt)
	r.conn, r.br = clientConn, bufio.NewReader(clientConn)
	r.connNet, r.connAddr = "tcp", "127.0.0.1:11211"
	c.rt.resolver = r
	first, next := make(chan struct{}), make(chan struct{})
	go func() { defer close(first); c.refreshMembership(true) }()
	reader := bufio.NewReader(peer)
	_ = peer.SetDeadline(time.Now().Add(time.Second))
	line, err := reader.ReadString('\n')
	noError(t, err)
	equal(t, "config get cluster\r\n", line)
	// The lock must cover the fetch as well as the membership and ID commit.
	if r.pollMu.TryLock() {
		r.pollMu.Unlock()
		t.Fatal("discovery transaction is not locked while polling")
	}
	go func() { defer close(next); c.refreshMembership(false) }()
	_, err = io.WriteString(peer, fakeDiscoveryFrame("2\nh|127.0.0.1|11212\n"))
	noError(t, err)
	line, err = reader.ReadString('\n')
	noError(t, err)
	equal(t, "config get cluster\r\n", line)
	// The second poll observes the first commit even though they overlapped.
	_, err = io.WriteString(peer, fakeDiscoveryFrame("1\nh|127.0.0.1|11213\n"))
	noError(t, err)
	<-first
	<-next
	isErrorIs(t, c.ResolverErr(), ErrDiscoveryConfigID)
	equal(t, int64(2), r.configID.Load())
	equal(t, "127.0.0.1:11212", mustServers(t, c, 1)[0].Address)
}

func TestAutoDiscoveryCloseInterruptsConfigRead(t *testing.T) {
	client, peer := net.Pipe()
	defer func() { _ = peer.Close(); _ = client.Close() }()
	r := newAutoDiscoveryResolver("127.0.0.1:11211", &runtime{
		dialTimeout: time.Hour,
		dialContext: func(context.Context, string, string) (net.Conn, error) { return client, nil },
	})
	defer r.closeConn()
	result := make(chan error, 1)
	go func() {
		_, err := r.Resolve(context.Background(), "")
		result <- err
	}()
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	line, err := bufio.NewReader(peer).ReadString('\n')
	noError(t, err)
	equal(t, "config get cluster\r\n", line)

	r.closeConn()
	isErrorIs(t, <-result, ErrClosed)
	_, err = r.Resolve(context.Background(), "")
	isErrorIs(t, err, ErrClosed)
}

func TestAutoDiscoveryOldIDDoesNotUndoSetServers(t *testing.T) {
	disc := startFakeDiscovery(t)
	const original, manual = "127.0.0.1:11211", "127.0.0.1:11212"
	disc.setConfig(2, []string{original})
	c := testClient(t, original, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.AutoDiscovery = true
		cfg.Cluster.ResolverRefresh = time.Hour
		cfg.Cluster.ResolveSpec = disc.Addr()
	})
	r := requireType[*autoDiscoveryResolver](t, c.rt.resolver)
	equal(t, int64(2), r.configID.Load())
	noError(t, c.SetServers([]Server{{Address: manual}}))
	version := c.clusterVersion.Load()
	for _, id := range []int64{2, 1} {
		disc.setConfig(id, []string{original})
		isFalse(t, c.refreshMembership(false))
		if id == 2 {
			noError(t, c.ResolverErr())
		} else {
			isErrorIs(t, c.ResolverErr(), ErrDiscoveryConfigID)
		}
		equal(t, int64(2), r.configID.Load())
		equal(t, manual, mustServers(t, c, 1)[0].Address)
		equal(t, version, c.clusterVersion.Load())
	}

	// A new ConfigID describing the already installed membership commits
	// without invalidating the routing snapshot.
	disc.setConfig(3, []string{manual})
	isFalse(t, c.refreshMembership(false))
	equal(t, int64(3), r.configID.Load())
	equal(t, version, c.clusterVersion.Load())
}

func TestAutoDiscoveryStagedIDRechecksGenerationAtCommit(t *testing.T) {
	disc := startFakeDiscovery(t)
	const original, manual, discovered = "127.0.0.1:11211", "127.0.0.1:11212", "127.0.0.1:11213"
	disc.setConfig(1, []string{original})
	building, release, done := make(chan struct{}), make(chan struct{}), make(chan bool, 1)
	defer close(release)
	var once sync.Once
	c := testClient(t, original, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.AutoDiscovery = true
		cfg.Cluster.ResolverRefresh = time.Hour
		cfg.Cluster.ResolveSpec = disc.Addr()
		cfg.Cluster.pickBuilder = testRefreshBuilder(func(addrs []*addr) picker {
			if addrs[0].Address == discovered {
				once.Do(func() { close(building); <-release })
			}
			return defaultPickBuilder().Build(addrs)
		})
	})
	r := requireType[*autoDiscoveryResolver](t, c.rt.resolver)
	disc.setConfig(2, []string{discovered})
	go func() { done <- c.refreshMembership(false) }()
	<-building
	noError(t, c.SetServers([]Server{{Address: manual}}))
	release <- struct{}{}
	isFalse(t, <-done)
	equal(t, manual, mustServers(t, c, 1)[0].Address)
	equal(t, int64(1), r.configID.Load())
	equal(t, int64(1), r.pendingConfigID())

	// The same ID can be offered again because the stale attempt did not commit.
	isFalse(t, c.refreshMembership(false))
	equal(t, discovered, mustServers(t, c, 1)[0].Address)
	equal(t, int64(2), r.configID.Load())
}

func TestAutoDiscoveryConfigIDZeroAndConflicts(t *testing.T) {
	disc := startFakeDiscovery(t)
	const first, second = "127.0.0.1:11211", "127.0.0.1:11212"
	disc.setConfig(0, []string{first})
	newClient := func() *Client {
		return testClient(t, second, func(cfg *Config) {
			cfg.AllowSetServers = true
			cfg.Cluster.AutoDiscovery = true
			cfg.Cluster.ResolverRefresh = time.Hour
			cfg.Cluster.ResolveSpec = disc.Addr()
		})
	}
	c := newClient()
	noError(t, c.ResolverErr())
	equal(t, first, mustServers(t, c, 1)[0].Address)
	version := c.clusterVersion.Load()

	disc.setConfig(0, []string{second})
	isFalse(t, c.refreshMembership(false))
	isErrorIs(t, c.ResolverErr(), ErrDiscoveryConfigID)
	equal(t, first, mustServers(t, c, 1)[0].Address)
	equal(t, version, c.clusterVersion.Load())

	disc.setConfig(-1, []string{second})
	isFalse(t, c.refreshMembership(false))
	isErrorIs(t, c.ResolverErr(), ErrDiscoveryConfigID)
	equal(t, first, mustServers(t, c, 1)[0].Address)
	equal(t, int64(0), c.ConfigID())

	// A replacement client establishes its own watermark after an endpoint reset.
	disc.setConfig(0, []string{second})
	replacement := newClient()
	noError(t, replacement.ResolverErr())
	equal(t, second, mustServers(t, replacement, 1)[0].Address)
	disc.setConfig(1, []string{second})
	isFalse(t, c.refreshMembership(false))
	noError(t, c.ResolverErr())
	equal(t, second, mustServers(t, c, 1)[0].Address)
	equal(t, int64(1), c.ConfigID())
}

func TestAutoDiscoveryReorderWithRendezvousKeepsSession(t *testing.T) {
	disc := startFakeDiscovery(t)
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	disc.setConfig(1, []string{a.Addr(), b.Addr()})
	c := testClient(t, a.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.AutoDiscovery = true
		cfg.Cluster.ResolverRefresh = time.Hour
		cfg.Cluster.ResolveSpec = disc.Addr()
	})
	ctx := context.Background()
	key := []byte("key")
	session, err := c.Session(ctx, key)
	noError(t, err)
	defer func() { _ = session.Close() }()
	before, version := mustServers(t, c, 2), c.clusterVersion.Load()
	disc.setConfig(2, []string{b.Addr(), a.Addr()})
	isFalse(t, c.refreshMembership(false))
	noError(t, c.ResolverErr())
	equal(t, int64(2), c.ConfigID())
	equal(t, version, c.clusterVersion.Load())
	equal(t, before, c.Servers())
	noError(t, session.Store(ctx, Item{Key: key, Value: []byte("v")}))

	// Explicit SetServers still controls the first-node order.
	noError(t, c.SetServers([]Server{before[1], before[0]}))
	equal(t, before[1], mustServers(t, c, 1)[0])
	equal(t, version+1, c.clusterVersion.Load())
}

func TestAutoDiscoveryReorderWithCustomSelectorPublishesOrder(t *testing.T) {
	disc := startFakeDiscovery(t)
	const a, b = "127.0.0.1:11211", "127.0.0.1:11212"
	disc.setConfig(1, []string{a, b})
	c := testClient(t, a, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.AutoDiscovery = true
		cfg.Cluster.ResolverRefresh = time.Hour
		cfg.Cluster.ResolveSpec = disc.Addr()
		cfg.Cluster.Selector = firstSelector{}
	})
	key := []byte("key")
	before, err := c.pickNode(key)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, a, before.Address)
	version := c.clusterVersion.Load()
	disc.setConfig(2, []string{b, a})
	isFalse(t, c.refreshMembership(false))
	noError(t, c.ResolverErr())
	after, err := c.pickNode(key)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, b, after.Address)
	equal(t, version+1, c.clusterVersion.Load())
}

// Register the manual poll as a refresh worker, so these tests exercise the
// Close join without waiting for the real periodic timer.
func startJoinedDiscoveryPoll(c *Client) <-chan bool {
	done := make(chan bool, 1)
	c.refreshWG.Add(1)
	go func() {
		defer c.refreshWG.Done()
		done <- c.refreshMembership(true)
	}()
	return done
}

func TestAutoDiscoveryCustomDialMayCloseClient(t *testing.T) {
	var c *Client
	closed := make(chan error, 1)
	var r *autoDiscoveryResolver
	r = newAutoDiscoveryResolver("127.0.0.1:11211", &runtime{
		dialTimeout: time.Hour,
		dialContext: func(context.Context, string, string) (net.Conn, error) {
			if !r.connMu.TryLock() {
				err := errors.New("auto-discovery holds connMu while dialing")
				closed <- err
				return nil, err
			}
			r.connMu.Unlock()
			closed <- c.Close()
			return nil, ErrClosed
		},
	})
	c = testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.Cluster.resolver = r })
	pollDone := startJoinedDiscoveryPoll(c)
	select {
	case err := <-closed:
		noError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close called from discovery Dial did not return")
	}
	isTrue(t, <-pollDone)
}

func TestAutoDiscoveryCloseAbandonsCustomDialAndClosesLateSocket(t *testing.T) {
	raw, peer := net.Pipe()
	defer func() { _ = raw.Close(); _ = peer.Close() }()
	dialing, release := make(chan struct{}), make(chan struct{})
	releaseDial := sync.OnceFunc(func() { close(release) })
	defer releaseDial()
	r := newAutoDiscoveryResolver("127.0.0.1:11211", &runtime{
		dialTimeout: time.Hour,
		dialContext: func(context.Context, string, string) (net.Conn, error) {
			close(dialing)
			<-release // Deliberately ignore cancellation.
			return raw, nil
		},
	})
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.Cluster.resolver = r })
	pollDone := startJoinedDiscoveryPoll(c)
	<-dialing
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		noError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close waited for the canceled discovery dial")
	}
	isTrue(t, <-pollDone)
	noError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	releaseDial()
	var b [1]byte
	_, err := peer.Read(b[:])
	isErrorIs(t, err, io.EOF)
}

func TestAutoDiscoveryTimedOutCustomDialRetainsSlotUntilItReturns(t *testing.T) {
	raw, peer := net.Pipe()
	defer func() { _ = raw.Close(); _ = peer.Close() }()
	dialing, release := make(chan struct{}), make(chan struct{})
	releaseDial := sync.OnceFunc(func() { close(release) })
	defer releaseDial()
	var once sync.Once
	r := newAutoDiscoveryResolver("127.0.0.1:11211", &runtime{
		dialContext: func(context.Context, string, string) (net.Conn, error) {
			called := false
			once.Do(func() { called = true; close(dialing) })
			if !called {
				return nil, errors.New("unexpected second dial")
			}
			<-release
			return raw, nil
		},
	})
	defer r.closeConn()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := r.dialConfigEndpoint(ctx, _clientTestTCPNetwork, "127.0.0.1:11211")
		result <- err
	}()
	select {
	case <-dialing:
	case err := <-result:
		t.Fatalf("dial did not start: %v", err)
	}
	isErrorIs(t, <-result, context.DeadlineExceeded)
	_, err := r.dialConfigEndpoint(context.Background(), _clientTestTCPNetwork, "127.0.0.1:11211")
	contains(t, errText(t, err), "previous auto-discovery dial is still running")
	noError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	releaseDial()
	var b [1]byte
	_, err = peer.Read(b[:])
	isErrorIs(t, err, io.EOF)
}
