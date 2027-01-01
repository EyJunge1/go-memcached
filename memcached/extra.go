package memcached

import (
	"fmt"
	"strings"
)

const _maxWireTokenBytes = 4 << 10

// validWireToken rejects empty, oversized, or non-atomic wire tokens.
func validWireToken[T ~string | ~[]byte](tok T) error {
	if len(tok) > _maxWireTokenBytes {
		return fmt.Errorf(
			"wire token exceeds %d bytes: %w",
			_maxWireTokenBytes,
			ErrInvalidArgument,
		)
	}
	if !isWireToken(tok) {
		return fmt.Errorf("invalid wire token: %w", ErrInvalidArgument)
	}
	return nil
}

// _reservedMetaExtraFirst is the set of first-bytes already owned by typed meta
// option fields across mg/ms/md/ma/me/mn. Extra may only carry unknown
// forward-compat tokens. Treat this set as SemVer-sensitive for v1.
var _reservedMetaExtraFirst = [256]bool{
	'b': true, // BinaryKey
	'c': true, // Return.CAS
	'C': true, // CompareCAS
	'D': true, // Arithmetic delta
	'E': true, // NewCAS
	'f': true, // Return.EchoFlags
	'F': true, // client flags (ms)
	'h': true, // Return.HitBefore
	'I': true, // Invalidate
	'J': true, // Arithmetic initial
	'k': true, // Return.Key
	'l': true, // Return.LastAccess
	'L': true, // ProxyPath
	'M': true, // Mode
	'N': true, // Vivify
	'O': true, // Opaque
	'P': true, // ProxyHint
	'q': true, // Quiet
	'R': true, // Recache
	's': true, // Return.Size
	't': true, // Return.TTL
	'T': true, // TTL / Touch
	'u': true, // NoLRUBump
	'v': true, // Return.Value
	'x': true, // MetaDeleteOpts no-value
}

// validMetaExtras rejects empty/control tokens and typed/framing flags.
// Typed flags must stay on BinaryKey, Quiet, Opaque, Proxy*, TTL, Return.*, etc.
func validMetaExtras(extra []string) error {
	for _, tok := range extra {
		if err := validWireToken(tok); err != nil {
			return err
		}
		if _reservedMetaExtraFirst[tok[0]] {
			return fmt.Errorf("extra uses a typed flag: %w", ErrInvalidArgument)
		}
	}
	return nil
}

// validTextExtras rejects empty/control tokens and the noreply keyword.
// Quiet must stay typed.
func validTextExtras(extra []string) error {
	for _, tok := range extra {
		if err := validWireToken(tok); err != nil {
			return err
		}
		if strings.EqualFold(tok, "noreply") {
			return fmt.Errorf("extra noreply: %w", ErrInvalidArgument)
		}
	}
	return nil
}

// appendExtraTokens writes each Extra token with a trailing space.
// Callers still enforce command-specific reservations (validTextExtras / validMetaExtras).
func (b *protocolBuilder) appendExtraTokens(extra []string) {
	for _, tok := range extra {
		b.AddString(tok)
	}
}

// appendTextTrail validates Extra, writes tokens, then optional noreply.
func (b *protocolBuilder) appendTextTrail(extra []string, noReply bool) error {
	if err := validTextExtras(extra); err != nil {
		return err
	}
	b.appendExtraTokens(extra)
	if noReply {
		b.addLiteral(_NoReplyBytes)
	}
	return nil
}
