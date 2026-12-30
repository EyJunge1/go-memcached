package memcached

import (
	"bytes"
	"testing"
)

func TestValidOpaqueToken(t *testing.T) {
	isErrorIs(t, validOpaqueToken(""), ErrInvalidArgument)
	isErrorIs(t, validOpaqueToken("has space"), ErrInvalidArgument)
	isErrorIs(t, validOpaqueToken(string(bytes.Repeat([]byte("a"), 33))), ErrInvalidArgument)
	noError(t, validOpaqueToken("opaque"))
}

func TestValidMetaHints(t *testing.T) {
	const noHint, proxyHint = "", "hint"
	noError(t, validMetaHints(noHint, noHint))
	noError(t, validMetaHints(proxyHint, "/path"))
	isErrorIs(t, validMetaHints("bad token", noHint), ErrInvalidArgument)
	isErrorIs(t, validMetaHints(noHint, "x y"), ErrInvalidArgument)
}
