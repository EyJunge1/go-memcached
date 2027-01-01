package memcached

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
	"unicode"
)

const (
	_authProbeFlags     = 0
	_authProbeNoReply   = false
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

// validAuthSecret rejects empty credentials, whitespace, and ASCII controls.
func validAuthSecret(s string) error {
	if s == "" {
		return fmt.Errorf("auth credential empty: %w", ErrInvalidArgument)
	}
	if strings.IndexFunc(s, func(r rune) bool {
		return r <= 0x20 || r == 0x7f || unicode.IsSpace(r)
	}) >= 0 {
		return fmt.Errorf("auth credential invalid: %w", ErrInvalidArgument)
	}
	return nil
}

// validateAuthPeer checks the connected socket before credentials are sent.
// A custom dialer is trusted to report its real peer, but does not bypass checks.
func validateAuthPeer(cn wireConn, node *addr, rt *runtime) error {
	if rt != nil && rt.authAllowPlain {
		return nil
	}
	c, ok := cn.(*conn)
	if !ok || c == nil {
		return fmt.Errorf("cannot verify auth peer: %w", ErrInvalidArgument)
	}
	if tc, ok := c.raw.(*tls.Conn); ok {
		state := tc.ConnectionState()
		if state.HandshakeComplete && len(state.VerifiedChains) > 0 {
			return nil
		}
		return fmt.Errorf(
			"token auth over unverified TLS requires Auth.AllowPlaintext: %w",
			ErrInvalidArgument,
		)
	}
	if rt != nil && rt.tlsSet {
		return fmt.Errorf("cannot verify TLS auth peer: %w", ErrInvalidArgument)
	}
	switch a := c.addr.(type) {
	case *net.TCPAddr:
		if a != nil && a.IP.IsLoopback() {
			return nil
		}
	case *net.UnixAddr:
		if a != nil && node != nil && node.Network == "unix" && a.Net == "unix" &&
			a.Name == node.Address {
			return nil
		}
	}
	return fmt.Errorf(
		"token auth requires a verified TLS, loopback, or configured Unix peer, or Auth.AllowPlaintext: %w",
		ErrInvalidArgument,
	)
}

// buildAuthCommand encodes the set used to plant the -Y token-auth probe item.
func buildAuthCommand(username, password string, key []byte) (*request, *response, error) {
	payload := make([]byte, 0, len(username)+1+len(password))
	payload = append(payload, username...)
	payload = append(payload, ' ')
	payload = append(payload, password...)
	req, resp, err := buildStorageCommand(
		_SetBytes,
		key,
		payload,
		_authProbeFlags,
		_authProbeTTL,
		nil,
		_authProbeNoReply,
	)
	if err != nil {
		clear(payload)
	}
	return req, resp, err
}

// authHandshake runs -Y token auth on a new connection and fails if the probe item remains.
func authHandshake(
	ctx context.Context,
	cn wireConn,
	user, pass string,
	writeTimeout, readTimeout time.Duration,
) (err error) {
	defer func() {
		// The dialer still owns the writer, and all probe exchanges and
		// their cancellation callbacks have finished, including cleanup.
		if c, ok := cn.(*conn); ok {
			c.clearWriteBuffer()
		}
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
		return fmt.Errorf("auth probe: %w", authErrorClass(err))
	}

	synced := true
	defer func() {
		// If a verify may still be in flight, the TTL is the cleanup fallback.
		if err != nil && synced {
			if cleanupErr := cleanupAuthProbe(ctx, cn, probeKey); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("auth cleanup: %w", authErrorClass(cleanupErr)))
			}
		}
	}()

	greq, err := encodeGetCommand(OpGet, ExptimeNever, probeKey, nil)
	if err != nil {
		return err
	}
	var probe GetResult
	gresp := buildRetrievalResponseOne(probeKey, &probe, false /* withCAS */)
	gresp.maxValueBytes = len(req.body)
	defer releaseReqAndResp(greq, gresp)
	defer func() {
		clear(probe.Value[:cap(probe.Value)])
		releaseBytes(probe.Value)
	}()
	synced, err = authProbeExchange(ctx, cn, greq, gresp, writeTimeout, readTimeout)
	if err != nil {
		return fmt.Errorf("auth verify: %w", authErrorClass(err))
	}
	if probe.Found {
		return fmt.Errorf("auth probe item was stored: %w", ErrInvalidArgument)
	}
	return ctx.Err()
}

// authErrorClass keeps error classification without exposing peer-controlled
// text (even a truncated reply can contain part of a credential).
func authErrorClass(err error) error {
	for _, class := range [...]error{
		context.Canceled, context.DeadlineExceeded, ErrMalformedResponse,
		ErrClientError, ErrServerError, ErrNonexistentCommand, ErrCommandError,
		ErrNotFound, ErrNotStored, ErrExists, ErrInvalidArgument, ErrTransport,
	} {
		if errors.Is(err, class) {
			return class
		}
	}
	return ErrTransport
}

func cleanupAuthProbe(ctx context.Context, cn wireConn, key []byte) error {
	// Verification may have timed out; give the delete its own budget.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), _authCleanupBudget)
	defer cancel()
	req, resp, err := buildDeleteCommand(key, nil, _authProbeNoReply)
	if err != nil {
		return err
	}
	defer releaseReqAndResp(req, resp)
	resp.afterRecv = mapDeletedReply
	const contextOnlyTimeout = 0
	_, err = authProbeExchange(ctx, cn, req, resp, contextOnlyTimeout, contextOnlyTimeout)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// authProbeExchange reports whether the next command can safely use this socket.
func authProbeExchange(
	ctx context.Context,
	cn wireConn,
	req *request,
	resp *response,
	writeTimeout, readTimeout time.Duration,
) (synced bool, err error) {
	if err := ctx.Err(); err != nil {
		return true, err
	}
	stop, err := prepareOpIO(ctx, cn, readTimeout, writeTimeout)
	if err != nil {
		return false, wrapTransport(err)
	}
	defer func() {
		stop()
		if resetErr := cn.setDeadline(time.Time{}); resetErr != nil {
			synced = false
			if err == nil {
				err = wrapTransport(resetErr)
			}
		}
	}()
	if err := req.sendReady(ctx, cn); err != nil {
		return false, wrapTransport(fmt.Errorf("send: %w", err))
	}
	err = resp.recvStandaloneReady(ctx, cn)
	if err == nil && resp.afterRecv != nil {
		err = resp.afterRecv(resp)
	}
	return err == nil || isKeepaliveProtocolError(err), wrapRecvError(err)
}
