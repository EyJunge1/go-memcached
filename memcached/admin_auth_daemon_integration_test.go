package memcached

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// These are real-daemon protocol checks over a private Unix socket, not fault
// injection. The binary must already be installed; the tests never fetch it.
func startAdminAuthOracle1639(t *testing.T, auth *Auth, flags ...string) string {
	t.Helper()
	bin := os.Getenv("MEMCACHED_1_6_39")
	if bin == "" {
		t.Skip("set MEMCACHED_1_6_39 to run against the pinned real daemon")
	}
	versionCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	versionCmd := exec.CommandContext(
		versionCtx,
		bin,
		"-V",
	) // #nosec G204 G702 -- opted-in test binary
	out, err := versionCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("checking memcached version: %v: %s", err, out)
	}
	equal(t, "memcached 1.6.39", strings.TrimSpace(string(out)))

	// Keep the socket path inside the platform's sockaddr_un limit.
	const socketTempDir = "/tmp"
	dir, err := os.MkdirTemp(socketTempDir, "mc-oracle-")
	noError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "mc.sock")
	args := []string{"-s", socket, "-U", "0", "-m", "16"}
	if auth != nil {
		file := filepath.Join(dir, "auth.txt")
		noError(t, os.WriteFile(file, []byte(auth.User+":"+auth.Pass+"\n"), 0o600))
		args = append(args, "-Y", file)
	}
	if os.Geteuid() == 0 {
		const daemonUser = "root"
		args = append(args, "-u", daemonUser)
	}
	args = append(args, flags...)
	cmd := exec.Command(bin, args...) // #nosec G204 G702 -- explicitly opted-in local test binary
	cmd.Stderr = os.Stderr
	noError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	until := time.Now().Add(3 * time.Second)
	for {
		cn, err := net.DialTimeout("unix", socket, 100*time.Millisecond)
		if err == nil {
			_ = cn.Close()
			return "unix://" + socket
		}
		if time.Now().After(until) {
			t.Fatalf("pinned memcached didn't start: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAdminMemcached1639MetaDump(t *testing.T) {
	const extendedOptionsFlag, crawlerOption = "-o", "lru_crawler"
	addr := startAdminAuthOracle1639(t, nil, extendedOptionsFlag, crawlerOption)
	c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := []byte("admin-oracle-key")
	mustStore(ctx, t, c, key, []byte("value"))

	dump := mustMetaDump(ctx, t, mustAdminOn(t, c))
	defer func() { _ = dump.Close() }()
	var found bool
	for row := range dump.Entries {
		noError(t, row.Err)
		found = found || row.Fields["key"] == string(key)
	}
	noError(t, dump.Err())
	if !found {
		t.Fatalf("metadump did not include stored key %q", key)
	}
	v, err := doVersion(ctx, c)
	noError(t, err)
	equal(t, "1.6.39", string(v))
}

func TestAuthMemcached1639RejectsWrongPassword(t *testing.T) {
	credentials := Auth{User: "oracle-user", Pass: "oracle-token"}
	addr := startAdminAuthOracle1639(t, &credentials)
	bad := testClient(t, addr, func(cfg *Config) {
		cfg.Auth = &Auth{User: credentials.User, Pass: "wrong-token"}
	})
	good := testClient(t, addr, func(cfg *Config) { cfg.Auth = &credentials })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := []byte("auth-oracle-rejected-key")
	err := bad.Store(ctx, Item{Mode: StoreModeSet, Key: key, Value: []byte("rejected")})
	isErrorIs(t, err, ErrClientError)

	// The rejected application's write must not become visible to an
	// authenticated client. This isn't the scripted post-STORED cleanup case.
	result, err := doGet(ctx, good, key)
	noError(t, err)
	isFalse(t, result.Found)
}
