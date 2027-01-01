package memcached

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMetaQuietFakeStatusMatrix(t *testing.T) {
	srv := startFakeMemcached(t)
	testMetaQuietWireMatrix(t, "tcp", srv.Addr())
	testMetaQuietClientMatrix(t, srv.Addr())
}

// Run with MEMCACHED_1_6_39=/path/to/memcached. Check the version rather than
// silently accepting whatever daemon happens to be installed or listening.
func TestMetaQuietMemcached1639StatusMatrix(t *testing.T) {
	bin := os.Getenv("MEMCACHED_1_6_39")
	if bin == "" {
		t.Skip("set MEMCACHED_1_6_39 to run against the pinned real daemon")
	}
	versionCmd := exec.Command(bin, "-V") // #nosec G204 G702 -- opted-in test binary
	out, err := versionCmd.CombinedOutput()
	noError(t, err)
	equal(t, "memcached 1.6.39", strings.TrimSpace(string(out)))
	const shortSocketDir = "/tmp"
	dir, err := os.MkdirTemp(shortSocketDir, "mc-quiet-")
	noError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "mc.sock")
	args := []string{"-s", socket, "-U", "0", "-m", "16"}
	if os.Geteuid() == 0 {
		const runAsUser = "-u"
		args = append(args, runAsUser, "root")
	}
	cmd := exec.Command(bin, args...) // #nosec G204 G702 -- explicitly opted-in local test binary
	cmd.Stderr = os.Stderr
	noError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	until := time.Now().Add(3 * time.Second)
	for {
		cn, dialErr := net.Dial("unix", socket)
		if dialErr == nil {
			_ = cn.Close()
			break
		}
		if time.Now().After(until) {
			t.Fatalf("pinned memcached didn't start: %v", dialErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	testMetaQuietWireMatrix(t, "unix", socket)
	testMetaQuietClientMatrix(t, "unix://"+socket)
}

func testMetaQuietWireMatrix(t *testing.T, network, addr string) {
	t.Helper()
	cn, err := net.DialTimeout(network, addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cn.Close() }()
	noError(t, cn.SetDeadline(time.Now().Add(3*time.Second)))
	r := bufio.NewReader(cn)
	for _, tc := range []struct{ cmd, reply string }{
		{"ms wire 1 q Oquiet\r\n1\r\n", "MN\r\n"},
		{"mg wire q Ohit\r\n", "HD Ohit\r\nMN\r\n"},
		{"mg wire q v f Ovalue\r\n", "VA 1 f0 Ovalue\r\n1\r\nMN\r\n"},
		{"mg absent q v Omiss\r\n", "MN\r\n"},
		{"mg absent q Omiss\r\n", "MN\r\n"},
		{"ms wire 1 ME q Oadd\r\n2\r\n", "NS Oadd\r\nMN\r\n"},
		{"ms wire 1 C999999 q Ocas\r\n2\r\n", "EX Ocas\r\nMN\r\n"},
		{"ma absent q Oarith\r\n", "NF Oarith\r\nMN\r\n"},
		{"ma wire q Ochange\r\n", "MN\r\n"},
		{"md absent q Odelete\r\n", "NF Odelete\r\nMN\r\n"},
		{"md wire q Odelete\r\n", "MN\r\n"},
	} {
		t.Run(
			strings.Fields(tc.cmd)[0]+"/"+strings.Fields(tc.cmd)[len(strings.Fields(tc.cmd))-1],
			func(t *testing.T) {
				_, err := io.WriteString(cn, tc.cmd+"mn\r\n")
				noError(t, err)
				var got strings.Builder
				for {
					line, err := r.ReadString('\n')
					noError(t, err)
					got.WriteString(line)
					if line == "MN\r\n" {
						break
					}
				}
				equal(t, tc.reply, got.String())
			},
		)
	}
}

func testMetaQuietClientMatrix(t *testing.T, addr string) {
	t.Helper()
	const counterPattern, missingPattern = "counter-%d", "absent-%d"
	initialValue := []byte("1")
	rejectedValue := []byte("2")
	storedValue := []byte("3")
	incrementedValue := []byte("4")
	opaque := []byte("quiet")
	for _, streams := range []int{0, 1} {
		t.Run(fmt.Sprintf("streams=%d", streams), func(t *testing.T) {
			c := testClient(t, addr, func(cfg *Config) { cfg.Pool.SharedStreams = streams })
			ctx := context.Background()
			m := c.Meta()
			key := fmt.Appendf(nil, counterPattern, streams)
			missing := fmt.Appendf(nil, missingPattern, streams)
			var single MetaResult
			noError(
				t,
				m.Set(ctx, key, initialValue, &single, MetaSetOpts{Quiet: true, Opaque: opaque}),
			)
			equal(t, MetaStatusHD, single.Status)
			noError(
				t,
				m.Get(
					ctx,
					missing,
					&single,
					MetaGetOpts{Quiet: true, Return: MetaGetReturn{Value: true}},
				),
			)
			equal(t, MetaStatusEN, single.Status)
			metaOnly := MetaGetOpts{Quiet: true, Return: MetaGetReturn{CAS: true}}
			for _, get := range []func(context.Context, []byte, *MetaResult, MetaGetOpts) error{
				m.Get, c.On(c.Servers()[0]).Meta().Get,
			} {
				noError(t, get(ctx, key, &single, metaOnly))
				equal(t, MetaStatusHD, single.Status)
				isTrue(t, single.Item.CAS > 0)
				noError(t, get(ctx, missing, &single, metaOnly))
				equal(t, MetaStatusEN, single.Status)
			}
			cas := uint64(999999)
			noError(
				t,
				m.Get(
					ctx,
					missing,
					&single,
					MetaGetOpts{Quiet: true, CompareCAS: &cas, Return: MetaGetReturn{Value: true}},
				),
			)
			equal(t, MetaStatusEN, single.Status)
			ops := []MetaOp{
				{Key: key, Get: &MetaGetOpts{Quiet: true, Return: MetaGetReturn{NoValue: true}}},
				{Key: key, Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
				{Key: missing, Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}}},
				{Key: key, Body: rejectedValue, Set: &MetaSetOpts{Mode: MetaSetModeAdd}},
				{Key: key, Body: rejectedValue, Set: &MetaSetOpts{CompareCAS: &cas}},
				{
					Key:  key,
					Body: storedValue,
					Set:  &MetaSetOpts{Return: MetaSetReturn{CAS: true, Key: true}},
				},
				{Key: missing, Delete: &MetaDeleteOpts{}},
				{Key: missing, Arithmetic: &MetaArithmeticOpts{}, Delta: 1},
				{
					Key:        key,
					Arithmetic: &MetaArithmeticOpts{Return: MetaArithmeticReturn{Value: true}},
					Delta:      1,
				},
				{Key: key, Delete: &MetaDeleteOpts{Return: MetaDeleteReturn{Key: true}}},
				{Noop: &MetaNoopOpts{}},
			}
			dst := make([]MetaResult, len(ops))
			noError(t, m.Batch(ctx, ops, dst))
			want := []MetaStatus{
				MetaStatusHD, MetaStatusVA, MetaStatusEN, MetaStatusNS, MetaStatusEX,
				MetaStatusHD, MetaStatusNF, MetaStatusNF, MetaStatusVA, MetaStatusHD, MetaStatusMN,
			}
			for i, w := range want {
				equal(t, w, dst[i].Status)
			}
			isTrue(t, dst[5].Item.CAS > 0)
			equal(t, key, dst[5].Item.Key)
			equal(t, incrementedValue, dst[8].Item.Value)
			equal(t, key, dst[9].Item.Key)
		})
	}
}

func TestMetaQuietAvoidsAmbiguityAndRejectsUnknownStatus(t *testing.T) {
	absentKey := []byte("absent")
	unknownKey := []byte("unknown")
	silentKey := []byte("silent")
	opaque := []byte("9")
	for _, streams := range []int{0, 1} {
		t.Run(fmt.Sprintf("streams=%d", streams), func(t *testing.T) {
			addr, _ := startCmdServer(t, func(fields []string) string {
				if fields[0] == "mn" {
					return "MN\r\n"
				}
				if fields[1] == "unknown" {
					return "XX O9\r\n"
				}
				if fields[1] == "absent" && !slices.Contains(fields[2:], "q") {
					for _, flag := range fields[2:] {
						if strings.HasPrefix(flag, "O") {
							return "EN " + flag + "\r\n"
						}
					}
					return "EN\r\n"
				}
				return ""
			})
			c := testClient(t, addr, func(cfg *Config) { cfg.Pool.SharedStreams = streams })
			var got MetaResult
			qValue := MetaGetReturn{Value: true}
			cas := uint64(7)
			noError(
				t,
				c.Meta().
					Get(context.Background(), absentKey, &got, MetaGetOpts{Quiet: true, Return: MetaGetReturn{NoValue: true}}),
			)
			equal(t, MetaStatusEN, got.Status)
			noError(
				t,
				c.Meta().
					Get(context.Background(), absentKey, &got, MetaGetOpts{Quiet: true, Return: qValue, CompareCAS: &cas}),
			)
			equal(t, MetaStatusEN, got.Status)
			isErrorIs(
				t,
				c.Meta().
					Get(context.Background(), unknownKey, &got, MetaGetOpts{Quiet: true, Return: qValue, Opaque: opaque}),
				ErrMalformedResponse,
			)
			dst := make([]MetaResult, 1)
			isErrorIs(
				t,
				c.Meta().
					Batch(context.Background(), []MetaOp{{Key: silentKey, Get: &MetaGetOpts{Return: MetaGetReturn{NoValue: true}}}}, dst),
				ErrMalformedResponse,
			)
			isErrorIs(t, dst[0].Err(), ErrMalformedResponse)
		})
	}
}

func TestMetaQuietMutationRejectsEcho(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()
	key := []byte("item")
	set := MetaSetOpts{Quiet: true, Return: MetaSetReturn{CAS: true}}
	del := MetaDeleteOpts{Quiet: true, Return: MetaDeleteReturn{Key: true}}
	arith := MetaArithmeticOpts{Quiet: true, Return: MetaArithmeticReturn{TTL: true}}
	before := MetaResult{
		Status: MetaStatusVA,
		Item:   MetaItem{Value: []byte("old"), Opaque: []byte("token"), CAS: 42},
	}
	value := []byte("1")
	for _, m := range []interface {
		Set(context.Context, []byte, []byte, *MetaResult, MetaSetOpts) error
		Delete(context.Context, []byte, *MetaResult, MetaDeleteOpts) error
		Arithmetic(context.Context, []byte, uint64, *MetaResult, MetaArithmeticOpts) error
		Batch(context.Context, []MetaOp, []MetaResult) error
	}{c.Meta(), c.On(mustServers(t, c, 1)[0]).Meta()} {
		one := before
		isErrorIs(t, m.Set(ctx, key, value, &one, set), ErrInvalidArgument)
		equal(t, before, one)
		isErrorIs(t, m.Delete(ctx, key, &one, del), ErrInvalidArgument)
		equal(t, before, one)
		isErrorIs(t, m.Arithmetic(ctx, key, 1, &one, arith), ErrInvalidArgument)
		equal(t, before, one)
		for _, op := range []MetaOp{{Key: key, Set: &set}, {Key: key, Delete: &del}, {Key: key, Arithmetic: &arith}} {
			dst := []MetaResult{before}
			isErrorIs(t, m.Batch(ctx, []MetaOp{op}, dst), ErrInvalidArgument)
			equal(t, before, dst[0])
		}
	}
}
