package memcached

import (
	"bytes"
	"errors"
	"unicode"
	"unicode/utf8"
)

// wireKind chooses which token set mapWireLine applies after the global errors.
type wireKind uint8

const (
	_wireApp wireKind = iota + 1
	_wireMeta
	_wireAdmin
	_wireStats
	_wireDump
)

// wireClass is the coarse class of one status line.
type wireClass uint8

const (
	_wireNominal wireClass = iota + 1
	_wireFault
	_wireStreamEnd
)

// wireHit is the mapping of one protocol line.
type wireHit struct {
	Err     error
	Class   wireClass
	Status  MetaStatus
	Discard bool
}

// mapWireLine classifies one text, meta, admin, stats, or dump status line.
func mapWireLine(line []byte, kind wireKind) wireHit {
	tok := trimCRLF(line)
	if kind == _wireDump && (bytes.Equal(tok, _EndBytes) || bytes.Equal(tok, _ENBytes)) {
		return wireHit{Class: _wireStreamEnd}
	}
	if hit, ok := mapGlobalErrorLine(line, ""); ok {
		return hit
	}
	switch kind {
	case _wireDump:
		if hit, ok := mapAdminKeywordHit(tok); ok {
			return hit
		}
		return wireHit{Class: _wireNominal}
	case _wireAdmin:
		if bytes.Equal(tok, _OKBytes) {
			return wireHit{Class: _wireNominal}
		}
		if hit, ok := mapAdminKeywordHit(tok); ok {
			return hit
		}
		return malformedHit()
	case _wireStats:
		if skipStatsNoise(tok) || bytes.HasPrefix(tok, _STATBytes) {
			return wireHit{Class: _wireNominal}
		}
		return malformedHit()
	case _wireMeta:
		return mapMetaCDLine(tok)
	case _wireApp:
	}
	return mapAppLine(tok)
}

// isDumpEnd reports whether s is END or EN.
func isDumpEnd(s string) bool {
	return s == "END" || s == "EN"
}

// malformedHit returns a discardable ErrMalformedResponse hit.
func malformedHit() wireHit {
	return wireHit{
		Class:   _wireFault,
		Err:     ErrMalformedResponse,
		Discard: true,
	}
}

// faultForStatusLine maps a CLIENT_ERROR, SERVER_ERROR, or ERROR line.
// It returns nil for other lines.
func faultForStatusLine(line []byte) error {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	field, _, _ := bytes.Cut(trimmed, []byte(" "))
	tok := string(bytes.ToUpper(field))
	hit, ok := mapGlobalErrorLine(bytes.ToUpper(trimmed), tok)
	if !ok {
		return nil
	}
	return hit.Err
}

// mapGlobalErrorLine maps CLIENT_ERROR, SERVER_ERROR, and ERROR lines.
func mapGlobalErrorLine(line []byte, tok string) (wireHit, bool) {
	if err := prefixedProtocolError(line, _ClientErrorBytes, ErrClientError); err != nil {
		return wireHit{Class: _wireFault, Err: err}, true
	}
	if err := prefixedProtocolError(line, _ServerErrorBytes, ErrServerError); err != nil {
		return wireHit{Class: _wireFault, Err: err, Discard: true}, true
	}
	if tok == "ERROR" || bytes.Equal(trimCRLF(line), _ErrorBytes) {
		return wireHit{Class: _wireFault, Err: ErrNonexistentCommand}, true
	}
	if err := prefixedProtocolError(line, _ErrorBytes, ErrCommandError); err != nil {
		return wireHit{Class: _wireFault, Err: err}, true
	}
	return wireHit{}, false
}

// mapAppLine maps a classic text-protocol status line.
func mapAppLine(tok []byte) wireHit {
	switch string(tok) {
	case "NOT_FOUND":
		return wireHit{Class: _wireFault, Err: ErrNotFound}
	case "EXISTS":
		return wireHit{Class: _wireFault, Err: ErrExists}
	case "NOT_STORED":
		return wireHit{Class: _wireFault, Err: ErrNotStored}
	case "STORED", "DELETED", "TOUCHED", "OK", "END":
		return wireHit{Class: _wireNominal}
	}
	if bytes.HasPrefix(tok, _ValueBytes) || bytes.HasPrefix(tok, _VersionBytes) ||
		bytes.HasPrefix(tok, _STATBytes) {
		return wireHit{Class: _wireNominal}
	}
	if isArithmeticValue(tok) {
		return wireHit{Class: _wireNominal}
	}
	return malformedHit()
}

// isArithmeticValue reports whether tok is an incr/decr decimal reply.
func isArithmeticValue(tok []byte) bool {
	if len(tok) == 0 {
		return false
	}
	for len(tok) > 0 {
		r, n := utf8.DecodeRune(tok)
		if r != ' ' && !unicode.IsDigit(r) {
			return false
		}
		tok = tok[n:]
	}
	return true
}

// mapMetaCDLine maps a two-letter meta status and optional flags.
func mapMetaCDLine(tok []byte) wireHit {
	cd, _, _ := bytes.Cut(tok, _SpaceBytes)
	switch string(cd) {
	case "HD":
		return wireHit{Class: _wireNominal, Status: MetaStatusHD}
	case "DE":
		// Some quiet md replies use DE (deleted) instead of HD; treat as success.
		return wireHit{Class: _wireNominal, Status: MetaStatusHD}
	case "VA":
		return wireHit{Class: _wireNominal, Status: MetaStatusVA}
	case "EN":
		return wireHit{Class: _wireFault, Err: ErrNotFound, Status: MetaStatusEN}
	case "NF":
		return wireHit{Class: _wireFault, Err: ErrNotFound, Status: MetaStatusNF}
	case "NS":
		return wireHit{Class: _wireFault, Err: ErrNotStored, Status: MetaStatusNS}
	case "EX":
		return wireHit{Class: _wireFault, Err: ErrExists, Status: MetaStatusEX}
	case "MN":
		return wireHit{Class: _wireNominal, Status: MetaStatusMN}
	case "ME":
		return wireHit{Class: _wireNominal, Status: MetaStatusME}
	default:
		return malformedHit()
	}
}

// mapAdminKeywordHit maps a known admin fault keyword.
func mapAdminKeywordHit(tok []byte) (wireHit, bool) {
	keyword, _, _ := bytes.Cut(tok, _SpaceBytes)
	type kw struct {
		err    error
		prefix string
	}
	for _, k := range []kw{
		{prefix: "BUSY", err: ErrBusy},
		{prefix: "BADCLASS", err: ErrBadClass},
		{prefix: "NOSPARE", err: ErrNoSpare},
		{prefix: "NOTFULL", err: ErrNotFull},
		{prefix: "UNSAFE", err: ErrUnsafe},
		{prefix: "SAME", err: ErrSame},
		{prefix: "WATCHER_TOO_MANY", err: ErrWatcherTooMany},
		{prefix: "WATCHER_FAILED", err: ErrWatcherFailed},
		{prefix: "MEMLIMIT_TOO_SMALL", err: ErrMemlimitTooSmall},
		{prefix: "MEMLIMIT_ADJUST_FAILED", err: ErrMemlimitAdjustFailed},
		{prefix: "NOTSTARTED", err: ErrNotStarted},
	} {
		if eqStringBytes(k.prefix, keyword) {
			return wireHit{Class: _wireFault, Err: protocolErrorDetail(tok, k.err)}, true
		}
	}
	return wireHit{}, false
}

// isChargeMetaFault reports whether err must abort a meta parse.
func isChargeMetaFault(err error) bool {
	return errors.Is(err, ErrClientError) ||
		errors.Is(err, ErrServerError) ||
		errors.Is(err, ErrNonexistentCommand) ||
		errors.Is(err, ErrCommandError) ||
		errors.Is(err, ErrMalformedResponse)
}
