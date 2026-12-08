package memcached

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
	"unicode"
)

const (
	_authProbeKeyPrefix = "__mc_auth_"
	_authProbeTTL       = Exptime(5) // relative seconds on a server that stores the probe
	_authCleanupBudget  = 250 * time.Millisecond
	// Keep verification well inside the fallback TTL so expiry cannot look like auth.
	_authVerifyBudget = 2 * time.Second
)

// newAuthProbeKey returns a unique key used only for the token-auth handshake probe.
func newAuthProbeKey() ([]byte, error) {
	return newAuthProbeKeyWith(rand.Read)
}

// newAuthProbeKeyWith mints a probe key using read for entropy (tests inject failures).
func newAuthProbeKeyWith(read func([]byte) (int, error)) ([]byte, error) {
	var b [8]byte
	if _, err := read(b[:]); err != nil {
		return nil, fmt.Errorf("auth probe entropy: %w", err)
	}
	return []byte(_authProbeKeyPrefix + hex.EncodeToString(b[:])), nil
}

// isAuthProbeKey reports whether key was minted by newAuthProbeKey.
func isAuthProbeKey(key string) bool {
	return strings.HasPrefix(key, _authProbeKeyPrefix)
}

// validAuthSecret rejects credentials that contain whitespace or ASCII controls.
func validAuthSecret(s string) error {
	if strings.IndexFunc(s, func(r rune) bool {
		return r <= 0x20 || r == 0x7f || unicode.IsSpace(r)
	}) >= 0 {
		return fmt.Errorf("auth credential invalid: %w", ErrInvalidArgument)
	}
	return nil
}

// validateAuthPeer verifies the actual standard-dial peer when plaintext auth
// relies on the loopback exception. Custom dialers are an explicit trust boundary.
func validateAuthPeer(cn wireConn, node *addr, rt *runtime) error {
	if rt == nil || rt.tlsSet || rt.authAllowPlain || rt.customDial ||
		node == nil || strings.HasPrefix(node.Network, "unix") {
		return nil
	}
	c, ok := cn.(*conn)
	if !ok || c.addr == nil {
		return fmt.Errorf("cannot verify plaintext auth peer: %w", ErrInvalidArgument)
	}
	var ip net.IP
	switch a := c.addr.(type) {
	case *net.TCPAddr:
		ip = a.IP
	default:
		host, _, err := net.SplitHostPort(c.addr.String())
		if err == nil {
			ip = net.ParseIP(host)
		}
	}
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("plaintext auth peer is not loopback: %w", ErrInvalidArgument)
	}
	return nil
}

// buildAuthCommand encodes the set used to plant the -Y token-auth probe item.
func buildAuthCommand(username, password string, key []byte) (*request, *response, error) {
	payload := []byte(username + " " + password)
	return buildStorageCommand(_SetBytes, key, payload, 0, _authProbeTTL, nil, false /* noReply */)
}

// authHandshake runs -Y token auth on a new connection and fails if the probe item remains.
func authHandshake(
	ctx context.Context,
	cn wireConn,
	user, pass string,
	writeTimeout, readTimeout time.Duration,
) (err error) {
	defer func() {
		if err != nil {
			_ = cn.closeSilent()
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, _authVerifyBudget)
	defer cancel()
	probeKey, err := newAuthProbeKey()
	if err != nil {
		return err
	}
	req, resp, err := buildAuthCommand(user, pass, probeKey)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	defer clear(req.body)
	resp.afterRecv = mapStorageReply
	if _, err = authProbeExchange(ctx, cn, req, resp, writeTimeout, readTimeout); err != nil {
		return fmt.Errorf("auth probe: %w", err)
	}

	synced := true
	defer func() {
		// If a verify may still be in flight, the TTL is the cleanup fallback.
		if err != nil && synced {
			if cleanupErr := cleanupAuthProbe(cn, probeKey); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("auth cleanup: %w", cleanupErr))
			}
		}
	}()

	greq, err := encodeGetCommand("get", ExptimeNever, probeKey, nil)
	if err != nil {
		return err
	}
	var probe GetResult
	gresp := buildRetrievalResponseOne(probeKey, &probe, false)
	gresp.maxValueBytes = len(req.body)
	defer releaseReqAndResp(greq, gresp)
	defer func() {
		clear(probe.Value[:cap(probe.Value)])
		releaseBytes(probe.Value)
	}()
	synced, err = authProbeExchange(ctx, cn, greq, gresp, writeTimeout, readTimeout)
	if err != nil {
		return fmt.Errorf("auth verify: %w", err)
	}
	if probe.Found {
		return fmt.Errorf("auth probe item was stored: %w", ErrInvalidArgument)
	}
	return ctx.Err()
}

func cleanupAuthProbe(cn wireConn, key []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), _authCleanupBudget)
	defer cancel()
	req, resp, err := buildDeleteCommand(key, nil, false /* noReply */)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	resp.afterRecv = mapDeletedReply
	_, err = authProbeExchange(ctx, cn, req, resp, 0, 0)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// authProbeExchange reports whether the next command can safely use this socket.
func authProbeExchange(ctx context.Context, cn wireConn, req *request, resp *response, writeTimeout, readTimeout time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return true, err
	}
	applyOpDeadlines(ctx, cn, readTimeout, writeTimeout)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = cn.setDeadline(time.Now())
		close(done)
	})
	defer func() {
		// Join the cancellation callback before clearing deadlines or starting cleanup.
		if !stop() {
			<-done
		}
		_ = cn.setDeadline(time.Time{})
	}()
	if err := req.sendReady(ctx, cn); err != nil {
		return false, wrapTransport(fmt.Errorf("send: %w", err))
	}
	err := resp.recvStandaloneReady(ctx, cn)
	if err == nil && resp.afterRecv != nil {
		err = resp.afterRecv(resp)
	}
	return err == nil || isKeepaliveProtocolError(err), wrapRecvError(err)
}
