package memcached

import (
	"fmt"
	"strings"
)

// validWireToken rejects empty tokens and tokens with whitespace or controls.
func validWireToken(tok string) error {
	if tok == "" {
		return fmt.Errorf("extra token empty: %w", ErrInvalidArgument)
	}
	for i := 0; i < len(tok); i++ {
		if tok[i] <= ' ' || tok[i] == 0x7f {
			return fmt.Errorf("extra token invalid: %w", ErrInvalidArgument)
		}
	}
	return nil
}

// reservedMetaExtraFirst is the set of first-bytes already owned by typed meta
// option fields across mg/ms/md/ma/me/mn. Extra may only carry unknown
// forward-compat tokens. Treat this set as SemVer-sensitive for v1.
var reservedMetaExtraFirst = [256]bool{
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
	'x': true, // MetaDelete no-value
}

// validMetaExtras rejects empty/control tokens and typed/framing flags.
// Typed flags must stay on BinaryKey, Quiet, Opaque, Proxy*, TTL, Return.*, etc.
func validMetaExtras(extra []string) error {
	for _, tok := range extra {
		if err := validWireToken(tok); err != nil {
			return err
		}
		if reservedMetaExtraFirst[tok[0]] {
			return fmt.Errorf("extra typed flag %q: %w", tok, ErrInvalidArgument)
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
// Callers must validate first (validTextExtras / validMetaExtras).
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
		b.AddBytes(_NoReplyBytes)
	}
	return nil
}
