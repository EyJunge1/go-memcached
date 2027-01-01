package memcached

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

const _testListenAddr = "127.0.0.1:0"

func testUTCDate(tb testing.TB, date string) time.Time {
	tb.Helper()
	midnight, err := time.Parse(time.DateOnly, date)
	noError(tb, err)
	return midnight
}

func testConfig(addr string, tweak ...func(*Config)) (Config, error) {
	servers, err := ParseServers(addr)
	if err != nil {
		return Config{}, err
	}
	cfg := Config{Servers: servers}
	for _, fn := range tweak {
		fn(&cfg)
	}
	return cfg, nil
}

func mustServers(tb testing.TB, c *Client, minLen int) []Server {
	tb.Helper()
	return requireMinLen(tb, c.Servers(), minLen)
}

func mustClusterAddrs(tb testing.TB, c *Client, minLen int) []*addr {
	tb.Helper()
	addrs, _ := c.snapshotCluster()
	return requireMinLen(tb, addrs, minLen)
}

func requireMinLen[T any](tb testing.TB, items []T, minLen int) []T {
	tb.Helper()
	if items == nil || len(items) < minLen {
		tb.Fatalf("got %d entries, want at least %d", len(items), minLen)
	}
	return items
}

func mustAdmin(t *testing.T, c *Client) *Admin {
	t.Helper()
	admin, err := c.Admin()
	noError(t, err)
	if admin == nil {
		t.Fatal("nil admin")
	}
	return admin
}

func mustAdminOn(t *testing.T, c *Client) *AdminNode {
	t.Helper()
	sv := c.Servers()
	if len(sv) == 0 {
		t.Fatal("no servers")
	}
	return mustAdmin(t, c).On(sv[0])
}

func testClient(tb testing.TB, addr string, tweak ...func(*Config)) *Client {
	tb.Helper()
	cfg, err := testConfig(addr, tweak...)
	noError(tb, err)
	c := mustNewClient(tb, cfg)
	tb.Cleanup(func() { _ = c.Close() })
	return c
}

func mustNewClient(tb testing.TB, cfg Config) *Client {
	tb.Helper()
	c, err := New(cfg)
	return requireClient(tb, c, err)
}

func requireClient(tb testing.TB, c *Client, err error) *Client {
	tb.Helper()
	if err != nil {
		tb.Fatalf("unexpected error: %v", err)
	}
	if c == nil {
		tb.Fatal("nil client")
	}
	return c
}

func noError(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatalf("unexpected error: %v", err)
	}
}

func mustListen(tb testing.TB, network, address string) net.Listener {
	tb.Helper()
	ln, err := net.Listen(network, address)
	if err != nil {
		tb.Fatalf("listen %s %s: %v", network, address, err)
	}
	if ln == nil {
		tb.Fatal("nil listener")
	}
	return ln
}

func mustTLSListen(tb testing.TB, network, address string, cfg *tls.Config) net.Listener {
	tb.Helper()
	ln, err := tls.Listen(network, address, cfg)
	if err != nil {
		tb.Fatalf("tls listen %s %s: %v", network, address, err)
	}
	if ln == nil {
		tb.Fatal("nil tls listener")
	}
	return ln
}

func mustWatch(
	ctx context.Context,
	tb testing.TB,
	a *AdminNode,
	topics ...WatchTopic,
) *WatchStream {
	tb.Helper()
	w, err := a.Watch(ctx, topics...)
	noError(tb, err)
	if w == nil {
		tb.Fatal("nil watch stream")
	}
	return w
}

func mustMetaDump(ctx context.Context, tb testing.TB, a *AdminNode) *DumpStream {
	tb.Helper()
	d, err := a.LRUCrawlerMetaDump(ctx, "all")
	noError(tb, err)
	if d == nil {
		tb.Fatal("nil meta dump stream")
	}
	return d
}

func mustMgDump(ctx context.Context, tb testing.TB, a *AdminNode, selector string) *DumpStream {
	tb.Helper()
	d, err := a.LRUCrawlerMgDump(ctx, selector)
	noError(tb, err)
	if d == nil {
		tb.Fatal("nil mg dump stream")
	}
	return d
}

func errText(tb testing.TB, err error) string {
	tb.Helper()
	if err == nil {
		tb.Fatal("nil error")
	}
	return err.Error()
}

func requireType[T any](tb testing.TB, value any) T {
	tb.Helper()
	v, ok := value.(T)
	if !ok {
		tb.Fatalf("got %T, want %T", value, v)
	}
	return v
}

func requirePtr[P ~*T, T any](tb testing.TB, v P) P {
	tb.Helper()
	if v == nil {
		tb.Fatal("nil pointer")
	}
	return v
}

func requireSlice[T any](tb testing.TB, s []T) []T {
	tb.Helper()
	if s == nil {
		tb.Fatal("nil slice")
	}
	return s
}

func mustBuildReq(tb testing.TB, req *request, err error) *request {
	tb.Helper()
	noError(tb, err)
	return requirePtr(tb, req)
}

func mustBuildPair(tb testing.TB, req *request, resp *response, err error) (*request, *response) {
	tb.Helper()
	noError(tb, err)
	return requirePtr(tb, req), requirePtr(tb, resp)
}

func mustStore(ctx context.Context, tb testing.TB, c *Client, key, value []byte) {
	tb.Helper()
	noError(tb, c.Store(ctx, Item{Mode: StoreModeSet, Key: key, Value: value}))
}

func mustGet(ctx context.Context, t *testing.T, c *Client, key []byte) GetResult {
	t.Helper()
	got, err := doGet(ctx, c, key)
	noError(t, err)
	if !got.Found {
		t.Fatalf("get miss for %q", key)
	}
	return got
}

func doGet(ctx context.Context, c *Client, key []byte) (GetResult, error) {
	var dst GetResult
	err := c.Get(ctx, key, &dst, GetOpts{})
	return dst, err
}

func doVersion(ctx context.Context, c *Client) ([]byte, error) {
	var dst []byte
	err := c.Version(ctx, &dst)
	return dst, err
}

func doVersionAll(ctx context.Context, c *Client) ([]NodeVersion, error) {
	var dst []NodeVersion
	err := c.VersionAll(ctx, &dst)
	return dst, err
}

func doStats(ctx context.Context, c *Client, args ...string) error {
	var dst []Stat
	return c.Stats(ctx, &dst, args...)
}

func doStatsAll(ctx context.Context, c *Client, args ...string) ([]NodeStats, error) {
	var dst []NodeStats
	err := c.StatsAll(ctx, &dst, args...)
	return dst, err
}

func doAdminStatsReset(ctx context.Context, a *AdminNode) error {
	return a.ResetStats(ctx)
}

func doAdminStatsDetail(ctx context.Context, a *AdminNode, mode StatsDetailMode) ([]Stat, error) {
	var dst []Stat
	err := a.StatsDetail(ctx, mode, &dst)
	return dst, err
}

func lookupStat(stats []Stat, name string) (string, bool) {
	for i := range stats {
		if string(stats[i].Name) == name {
			return string(stats[i].Value), true
		}
	}
	return "", false
}

func debugField(item MetaItemDebug, key string) string {
	for i := range item.Fields {
		if string(item.Fields[i].Key) == key {
			return string(item.Fields[i].Value)
		}
	}
	return ""
}

func doGetMulti(ctx context.Context, c *Client, keys [][]byte, opts GetOpts) ([]GetResult, error) {
	dst := make([]GetResult, len(keys))
	err := c.GetMulti(ctx, keys, dst, opts)
	return dst, err
}

func doMetaGet(ctx context.Context, c *Client, key []byte, f MetaGetOpts) (MetaResult, error) {
	var dst MetaResult
	err := c.Meta().Get(ctx, key, &dst, f)
	return dst, err
}

func doMetaSet(
	ctx context.Context,
	c *Client,
	key, value []byte,
	f MetaSetOpts,
) (MetaResult, error) {
	var dst MetaResult
	err := c.Meta().Set(ctx, key, value, &dst, f)
	return dst, err
}

func doMetaDelete(
	ctx context.Context,
	c *Client,
	key []byte,
	f MetaDeleteOpts,
) (MetaResult, error) {
	var dst MetaResult
	err := c.Meta().Delete(ctx, key, &dst, f)
	return dst, err
}

func doMetaArith(
	ctx context.Context,
	c *Client,
	key []byte,
	delta uint64,
	f MetaArithmeticOpts,
) (MetaResult, error) {
	var dst MetaResult
	err := c.Meta().Arithmetic(ctx, key, delta, &dst, f)
	return dst, err
}

func doMetaNoop(ctx context.Context, c *Client, f MetaNoopOpts) (MetaResult, error) {
	var dst MetaResult
	err := c.Meta().Noop(ctx, &dst, f)
	return dst, err
}

func doMetaDebug(
	ctx context.Context,
	c *Client,
	key []byte,
	f MetaDebugOpts,
) (MetaItemDebug, error) {
	var dst MetaItemDebug
	err := c.Meta().Debug(ctx, key, &dst, f)
	return dst, err
}

func doMetaPipeline(ctx context.Context, c *Client, ops []MetaOp) ([]MetaResult, error) {
	dst := make([]MetaResult, len(ops))
	err := c.Meta().Batch(ctx, ops, dst)
	return dst, err
}

func isError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error")
	}
}

func isErrorIs(t *testing.T, err, target error) {
	t.Helper()
	if target == nil {
		if err != nil {
			t.Fatalf("got %v, want nil", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("got nil, want errors.Is(..., %v)", target)
	}
	if !errors.Is(err, target) {
		t.Fatalf("got %v, want errors.Is(..., %v)", err, target)
	}
}

func equal(t *testing.T, want, got any) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("want %#v, got %#v", want, got)
	}
}

func isTrue(t *testing.T, got bool) {
	t.Helper()
	if !got {
		t.Fatal("want true")
	}
}

func isFalse(t *testing.T, got bool) {
	t.Helper()
	if got {
		t.Fatal("want false")
	}
}

func isNil(t *testing.T, got any) {
	t.Helper()
	if !isNilValue(got) {
		t.Fatalf("want nil, got %#v", got)
	}
}

func notNil(t *testing.T, got any) {
	t.Helper()
	if isNilValue(got) {
		t.Fatal("want non-nil")
	}
}

func notZero[T comparable](t *testing.T, got T) {
	t.Helper()
	var zero T
	if got == zero {
		t.Fatal("want non-zero")
	}
}

func hasLen(t *testing.T, got any, n int) {
	t.Helper()
	gotLen := reflect.ValueOf(got).Len()
	if gotLen != n {
		t.Fatalf("want len %d, got %d", n, gotLen)
	}
}

func contains(t *testing.T, s, sub string) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("%q does not contain %q", s, sub)
	}
}

func lessOrEqual[T int | int64 | uint64](t *testing.T, got, wantMax T) {
	t.Helper()
	if got > wantMax {
		t.Fatalf("got %v, want <= %v", got, wantMax)
	}
}

func greater[T ~int | ~int64](t *testing.T, got, wantMin T) {
	t.Helper()
	if got <= wantMin {
		t.Fatalf("got %v, want > %v", got, wantMin)
	}
}

func same(t *testing.T, want, got any) {
	t.Helper()
	if reflect.ValueOf(want).Pointer() != reflect.ValueOf(got).Pointer() {
		t.Fatal("want same pointer")
	}
}

func isNilValue(got any) bool {
	if got == nil {
		return true
	}
	v := reflect.ValueOf(got)
	k := v.Kind()
	return (k == reflect.Chan || k == reflect.Func || k == reflect.Interface ||
		k == reflect.Map || k == reflect.Pointer || k == reflect.Slice) && v.IsNil()
}

func canceledContext(parent context.Context) context.Context {
	ctx, cancel := context.WithCancel(parent)
	cancel()
	return ctx
}
