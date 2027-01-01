package memcached

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewAuthProbeKey(t *testing.T) {
	a, err := newAuthProbeKey()
	noError(t, err)
	b, err := newAuthProbeKey()
	noError(t, err)
	isTrue(t, isAuthProbeKey(string(a)))
	isTrue(t, isAuthProbeKey(string(b)))
	if string(a) == string(b) {
		t.Fatalf("expected unique probe keys, got %q", a)
	}
	isFalse(t, isAuthProbeKey("__mc_auth"))
}

func TestNewAuthProbeKeyRequiresEntropy(t *testing.T) {
	_, err := newAuthProbeKeyWith(func([]byte) (int, error) { return 0, errors.New("no rand") })
	isError(t, err)
}

func TestValidateAuthPeerRequiresActualLoopback(t *testing.T) {
	rt := &runtime{}
	node := newAddr(_clientTestTCPNetwork, "localhost:11211")
	loopback := &conn{addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 11211}}
	noError(t, validateAuthPeer(loopback, node, rt))

	remote := &conn{addr: &net.TCPAddr{IP: net.ParseIP("192.0.2.1"), Port: 11211}}
	isErrorIs(t, validateAuthPeer(remote, node, rt), ErrInvalidArgument)

	rt.customDial = true
	isErrorIs(t, validateAuthPeer(remote, node, rt), ErrInvalidArgument)
	noError(t, validateAuthPeer(loopback, node, rt))
	rt.authAllowPlain = true
	noError(t, validateAuthPeer(remote, node, rt))
}

func TestValidateAuthPeerUsesActualTLSState(t *testing.T) {
	for _, insecure := range []bool{false, true} {
		addr, roots := startTLSVersionServer(t, "auth-peer")
		tlsCfg := &tls.Config{
			RootCAs:            roots,
			ServerName:         "localhost",
			InsecureSkipVerify: insecure,
		} // #nosec G402 -- tests both trust modes
		rt := &runtime{
			tlsSet:           true,
			tlsConfig:        tlsCfg,
			allowInsecureTLS: insecure,
			dialTimeout:      time.Second,
		}
		noError(t, applyTLSDialer(rt))
		node := newAddr("tcp", addr)
		cn, err := newConnContext(t.Context(), node, rt)
		noError(t, err)
		t.Cleanup(func() { _ = cn.closeSilent() })
		if insecure {
			isErrorIs(t, validateAuthPeer(cn, node, rt), ErrInvalidArgument)
			rt.authAllowPlain = true
		}
		noError(t, validateAuthPeer(cn, node, rt))
	}
}

func TestNewAuthOverUnverifiedTLSRequiresExplicitOptIn(t *testing.T) {
	cfg, err := testConfig("127.0.0.1:11211")
	noError(t, err)
	cfg.Auth = &Auth{User: "u", Pass: "p"}
	cfg.Transport.TLS = &tls.Config{InsecureSkipVerify: true} // #nosec G402 -- validation only
	cfg.Transport.AllowInsecureTLS = true
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
	cfg.Auth.AllowPlaintext = true
	client := mustNewClient(t, cfg)
	t.Cleanup(func() { _ = client.Close() })
}

func TestOpaqueTokenRejectedAndAuth(t *testing.T) {
	srv := startFakeMemcachedAuth(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: "p"}
	})

	_, err := doMetaGet(
		context.Background(),
		client,
		[]byte("k"),
		MetaGetOpts{Opaque: []byte("bad token")},
	)
	isErrorIs(t, err, ErrInvalidArgument)

	noError(
		t,
		client.Store(
			context.Background(),
			Item{Mode: StoreModeSet, Key: []byte("k"), Value: []byte("v")},
		),
	)
	item := mustGet(context.Background(), t, client, []byte("k"))
	equal(t, []byte("v"), item.Value)
}

// Set MEMCACHED_1_6_39 to the same pinned binary used by the quiet oracle.
func TestAuthMemcached1639(t *testing.T) {
	bin := os.Getenv("MEMCACHED_1_6_39")
	if bin == "" {
		t.Skip("set MEMCACHED_1_6_39 to run against the pinned real daemon")
	}
	versionCtx, stopVersion := context.WithTimeout(t.Context(), 3*time.Second)
	defer stopVersion()
	versionCmd := exec.CommandContext(
		versionCtx,
		bin,
		"-V",
	) // #nosec G204 G702 -- opted-in test binary
	out, err := versionCmd.CombinedOutput()
	noError(t, err)
	equal(t, "memcached 1.6.39", strings.TrimSpace(string(out)))

	// Use a short Unix socket path on platforms with a small sockaddr_un limit.
	const socketTempDir = "/tmp"
	dir, err := os.MkdirTemp(socketTempDir, "mc-auth-")
	noError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "mc.sock")
	authFile := filepath.Join(dir, "auth.txt")
	fixture := Auth{User: "oracle-user", Pass: "oracle-token"}
	noError(t, os.WriteFile(authFile, []byte(fixture.User+":"+fixture.Pass+"\n"), 0o600))
	args := []string{"-s", socket, "-U", "0", "-m", "16", "-Y", authFile}
	if os.Geteuid() == 0 {
		const daemonUser = "root"
		args = append(args, "-u", daemonUser)
	}
	cmd := exec.Command(bin, args...) // #nosec G204 G702 -- explicitly opted-in local test binary
	cmd.Stderr = os.Stderr
	noError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	until := time.Now().Add(3 * time.Second)
	for {
		cn, dialErr := net.DialTimeout("unix", socket, 100*time.Millisecond)
		if dialErr == nil {
			_ = cn.Close()
			break
		}
		if time.Now().After(until) {
			t.Fatalf("pinned memcached didn't start: %v", dialErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	addr := "unix://" + socket
	plain := testClient(t, addr)
	_, err = doVersion(ctx, plain)
	isErrorIs(t, err, ErrClientError)

	client := testClient(t, addr, func(cfg *Config) { cfg.Auth = &fixture })
	key, value := []byte("auth-oracle-key"), []byte("auth-oracle-value")
	mustStore(ctx, t, client, key, value)
	equal(t, value, mustGet(ctx, t, client, key).Value)
}

func TestAuthDoesNotLeaveCredentialItem(t *testing.T) {
	srv := startFakeMemcached(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: "p"}
	})
	err := client.VersionAll(context.Background(), new([]NodeVersion))
	isErrorIs(t, err, ErrInvalidArgument)
	srv.mu.Lock()
	line := srv.lastSet
	n := srv.authSets
	srv.mu.Unlock()
	contains(t, line, "set __mc_auth_")
	greater(t, n, 0)

	plain := testClient(t, srv.Addr())
	func() {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		for k := range srv.items {
			if isAuthProbeKey(k) {
				t.Fatalf("leftover probe key %q", k)
			}
		}
	}()
	items, err := doGetMulti(context.Background(), plain, [][]byte{[]byte("__mc_auth")}, GetOpts{})
	noError(t, err)
	hasLen(t, items, 1)
	isFalse(t, items[0].Found)
}

func TestAuthInvalidFramingDoesNotReuseSocketOrSendCleanup(t *testing.T) {
	for _, tc := range []struct{ name, stored, verify string }{
		{"probe trailing frame", "STORED\r\nEND\r\n", ""},
		{"verify trailing frame", "STORED\r\n", "END\r\nEND\r\n"},
		{"oversize value", "STORED\r\n", "VALUE %s 0 4\r\n"},
		{"duplicate value", "STORED\r\n", "VALUE %s 0 3\r\nu p\r\nVALUE %s 0 3\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var deletes atomic.Int32
			var versions atomic.Int32
			addr, dials := startCmdServer(t, func(fields []string) string {
				switch fields[0] {
				case "set":
					if versions.Load() == 0 {
						return tc.stored
					}
					return "STORED\r\n"
				case "get":
					if versions.Load() == 0 {
						return strings.ReplaceAll(tc.verify, "%s", fields[1])
					}
					return "END\r\n"
				case "delete":
					deletes.Add(1)
					return "DELETED\r\n"
				default:
					return "VERSION healthy\r\n"
				}
			})
			client := testClient(
				t,
				addr,
				func(cfg *Config) { cfg.Auth = &Auth{User: "u", Pass: "p"} },
			)
			_, err := doVersion(context.Background(), client)
			isErrorIs(t, err, ErrMalformedResponse)
			versions.Add(1)
			v, err := doVersion(context.Background(), client)
			noError(t, err)
			equal(t, "healthy", string(v))
			equal(t, int32(0), deletes.Load())
			equal(t, int32(2), dials.Load())
		})
	}
}

// Cancel after STORED has been read, before verify has sent any bytes.
type authCancelOnRead struct {
	net.Conn
	cancel context.CancelFunc
}

func (c authCancelOnRead) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.cancel()
	}
	return n, err
}

func TestAuthCleanupAfterCancellationOnSynchronizedSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	local, peer := net.Pipe()
	defer func() { _ = local.Close() }()
	defer func() { _ = peer.Close() }()
	noError(t, peer.SetDeadline(time.Now().Add(time.Second)))
	result := make(chan error, 1)
	go func() {
		r := bufio.NewReader(peer)
		line, err := r.ReadString('\n')
		if err != nil {
			result <- err
			return
		}
		parts := strings.Fields(line)
		if len(parts) != 5 || parts[0] != "set" || parts[3] != "5" || parts[4] != "3" {
			result <- fmt.Errorf("unexpected auth probe header %q", line)
			return
		}
		var body [5]byte
		if _, err = io.ReadFull(r, body[:]); err == nil {
			_, err = io.WriteString(peer, "STORED\r\n")
		}
		if err == nil {
			line, err = r.ReadString('\n')
		}
		if err == nil && line != "delete "+parts[1]+"\r\n" {
			err = fmt.Errorf("wanted cleanup of probe key, got %q", line)
		}
		if err == nil {
			_, err = io.WriteString(peer, "DELETED\r\n")
		}
		result <- err
	}()
	raw := authCancelOnRead{local, cancel}
	cn := &conn{raw: raw, rr: bufio.NewReader(raw), wr: bufio.NewWriter(raw)}
	credentials := Auth{User: "u", Pass: "p"}
	const noTimeout time.Duration = 0
	isErrorIs(
		t,
		authHandshake(ctx, cn, credentials.User, credentials.Pass, noTimeout, noTimeout),
		context.Canceled,
	)
	noError(t, <-result)
	isTrue(t, cn.isClosed())
}

func TestAuthCleanupAfterVerifyError(t *testing.T) {
	const dummyPass = "test-only-auth-token" // #nosec G101 -- fixture marker used to verify redaction.
	var mu sync.Mutex
	var probeKey string
	var stored, verified bool
	addr, _ := startCmdServer(t, func(fields []string) string {
		mu.Lock()
		defer mu.Unlock()
		switch fields[0] {
		case "set":
			probeKey, stored = fields[1], true
			return "STORED\r\n"
		case "get":
			if fields[1] == probeKey && !verified {
				verified = true
				return "CLIENT_ERROR fixture rejected verify for " + dummyPass + "\r\n"
			}
			if fields[1] == probeKey && stored {
				return "VALUE " + probeKey + " 0 1\r\nx\r\nEND\r\n"
			}
			return "END\r\n"
		case "delete":
			if fields[1] == probeKey && stored {
				stored = false
				return "DELETED\r\n"
			}
			return "NOT_FOUND\r\n"
		default:
			return "ERROR\r\n"
		}
	})

	hook := make(chan error, 1)
	client := testClient(t, addr, func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: dummyPass}
		cfg.Pool.OnDial = func(event PoolEvent) {
			select {
			case hook <- event.Err:
			default:
			}
		}
	})
	_, err := doVersion(t.Context(), client)
	if err == nil {
		t.Fatal("expected client error")
	}
	isErrorIs(t, err, ErrClientError)
	isFalse(t, strings.Contains(err.Error(), dummyPass))
	select {
	case hookErr := <-hook:
		isErrorIs(t, hookErr, ErrClientError)
		isFalse(t, strings.Contains(hookErr.Error(), dummyPass))
	case <-time.After(time.Second):
		t.Fatal("expected OnDial error")
	}

	mu.Lock()
	key := probeKey
	mu.Unlock()
	isTrue(t, isAuthProbeKey(key))
	plain := testClient(t, addr)
	item, err := doGet(t.Context(), plain, []byte(key))
	noError(t, err)
	isFalse(t, item.Found)
}

func TestAuthLeavesUnrelatedProbeKey(t *testing.T) {
	appKey := []byte("__mc_auth")
	srv := startFakeMemcachedAuth(t)
	srv.mu.Lock()
	srv.items[string(appKey)] = &fakeItem{value: []byte("app-data")}
	srv.mu.Unlock()
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: "p"}
	})
	errVer := client.VersionAll(context.Background(), new([]NodeVersion))
	noError(t, errVer)
	item := mustGet(context.Background(), t, client, appKey)
	equal(t, []byte("app-data"), item.Value)
}

func TestAuthHitsEveryNode(t *testing.T) {
	a := startFakeMemcachedAuth(t)
	b := startFakeMemcachedAuth(t)
	var dials atomic.Int32
	client := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: "p"}
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	errVer := client.VersionAll(context.Background(), new([]NodeVersion))
	noError(t, errVer)
	equal(t, int32(2), dials.Load())
	a.mu.Lock()
	aSets := a.authSets
	a.mu.Unlock()
	b.mu.Lock()
	bSets := b.authSets
	b.mu.Unlock()
	equal(t, 1, aSets)
	equal(t, 1, bSets)
}

func TestAuthRejectsWhitespaceUser(t *testing.T) {
	cfg, err := testConfig("127.0.0.1:11211")
	noError(t, err)
	cfg.Auth = &Auth{User: "u p", Pass: "p"}
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestNewRejectsAuthOnUDP(t *testing.T) {
	cfg, err := testConfig("udp://127.0.0.1:11211")
	noError(t, err)
	cfg.Auth = &Auth{User: "u", Pass: "p", AllowPlaintext: true}
	_, err = New(cfg)
	isErrorIs(t, err, ErrNotSupported)
}

func TestNewRejectsEmptyAuthUser(t *testing.T) {
	cfg, err := testConfig("127.0.0.1:11211")
	noError(t, err)
	cfg.Auth = &Auth{Pass: "p"}
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestNewRejectsEmptyAuthPassword(t *testing.T) {
	cfg, err := testConfig("127.0.0.1:11211")
	noError(t, err)
	cfg.Auth = &Auth{User: "u"}
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestNewRejectsPlaintextAuthRemote(t *testing.T) {
	cfg, err := testConfig("192.0.2.3:11211")
	noError(t, err)
	cfg.Auth = &Auth{User: "u", Pass: "p"}
	_, err = New(cfg)
	isErrorIs(t, err, ErrInvalidArgument)
}

func TestAuthAllowsUnix(t *testing.T) {
	srv, path := startFakeMemcachedUnix(t)
	srv.tokenAuth = true
	srv.authUser = "u"
	srv.authPass = "p"
	client := testClient(t, "unix://"+path, func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: "p"}
	})
	errVer := client.VersionAll(context.Background(), new([]NodeVersion))
	noError(t, errVer)
}

func TestSetServersRejectsAuthBypass(t *testing.T) {
	srv := startFakeMemcachedAuth(t)
	client := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Auth = &Auth{User: "u", Pass: "p"}
		cfg.AllowSetServers = true
	})

	remote, err := ParseServers("192.0.2.3:11211")
	noError(t, err)
	isErrorIs(t, client.SetServers(remote), ErrInvalidArgument)
	equal(t, srv.Addr(), mustServers(t, client, 1)[0].Address)

	udp, err := ParseServers("udp://127.0.0.1:11211")
	noError(t, err)
	isErrorIs(t, client.SetServers(udp), ErrMixedTransport)
	equal(t, srv.Addr(), mustServers(t, client, 1)[0].Address)
}
