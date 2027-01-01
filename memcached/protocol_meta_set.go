package memcached

// metaSetFlags is the encoded ms flag set.
type metaSetFlags struct {
	Otoken string // string opaque (1–32 bytes) wins over O
	P      string
	L      string
	extra  []string
	C      uint64 // compare CAS
	E      uint64 // replacement CAS
	O      uint64 // numeric opaque, echoed
	T      int64  // item TTL
	N      int64  // append/prepend create-on-miss TTL

	F uint32      // client flags
	b bool        // key is Base64
	c bool        // echo CAS on store
	I bool        // invalidate if supplied CAS is older
	k bool        // echo key
	q bool        // quiet: skip HD; still return EX/NS
	s bool        // echo stored size
	M MetaSetMode // add/replace/append/prepend/set

	Cset      bool
	Eset      bool
	Oset      bool
	OtokenSet bool
	Tset      bool
	Nset      bool
}

// MetaSetMode is the ms M token (add, replace, append, prepend, set).
// The zero value is treated as MetaSetModeSet and omits M (server default is set).
type MetaSetMode uint8

const (
	// MetaSetModeSet overwrites regardless of prior existence.
	MetaSetModeSet MetaSetMode = iota + 1
	// MetaSetModeAdd stores only when the key is missing.
	MetaSetModeAdd
	// MetaSetModeReplace stores only when the key already exists.
	MetaSetModeReplace
	// MetaSetModeAppend appends to an existing value.
	MetaSetModeAppend
	// MetaSetModePrepend prepends to an existing value.
	MetaSetModePrepend
)

// metaSetModeToken maps Mode onto the wire M token. Set omits M.
func metaSetModeToken(m MetaSetMode) (string, bool) {
	switch m {
	case 0, MetaSetModeSet:
		return "", false
	case MetaSetModeAdd:
		return "E", true
	case MetaSetModeReplace:
		return "R", true
	case MetaSetModeAppend:
		return "A", true
	case MetaSetModePrepend:
		return "P", true
	default:
		return "", false
	}
}

// validMetaSetMode reports whether m is a known ms mode.
func validMetaSetMode(m MetaSetMode) bool {
	switch m {
	case 0,
		MetaSetModeSet,
		MetaSetModeAdd,
		MetaSetModeReplace,
		MetaSetModeAppend,
		MetaSetModePrepend:
		return true
	default:
		return false
	}
}

func writeMetaSet(b *protocolBuilder, key []byte, valueLen int, flags *metaSetFlags) {
	b.addLiteral(_MsBytes)
	b.addMetaKey(key, flags != nil && flags.b)
	b.AddInt(valueLen)
	if flags == nil {
		b.AddCRLF()
		return
	}
	b.AddFlagBool("b", flags.b)
	b.AddFlagBool("c", flags.c)
	b.AddFlagUintPresent("C", flags.C, flags.Cset)
	b.AddFlagUintPresent("E", flags.E, flags.Eset)
	b.AddFlagUintNonZero("F", uint64(flags.F))
	b.AddFlagBool("I", flags.I)
	b.AddFlagBool("k", flags.k)
	b.AddOpaque(flags.Otoken, flags.O, flags.Oset, flags.OtokenSet)
	b.AddFlagBool("q", flags.q)
	b.AddFlagBool("s", flags.s)
	b.AddFlagInt64Present("T", flags.T, flags.Tset)
	if tok, ok := metaSetModeToken(flags.M); ok {
		b.AddFlagString("M", tok)
	}
	b.AddFlagInt64Present("N", flags.N, flags.Nset)
	b.AddFlagString("P", flags.P)
	b.AddFlagString("L", flags.L)
	b.appendExtraTokens(flags.extra)
	b.AddCRLF()
}

func encodeMetaSetOwned(
	key, value []byte,
	flags *metaSetFlags,
) (header []byte, box *[]byte, body, tail []byte, err error) {
	b := newProtocolBuilder()
	defer b.release()
	writeMetaSet(b, key, len(value), flags)
	header, box, err = b.takeBytes()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return header, box, value, _CRLFBytes, nil
}

// buildMetaSetCommand encodes ms <key> <datalen> <flags>*\r\n plus the body.
func buildMetaSetCommand(key, value []byte, flags *metaSetFlags) (*request, *response, error) {
	b := newProtocolBuilder()
	defer b.release()
	writeMetaSet(b, key, len(value), flags)
	req, err := b.request(_MsBytes, key)
	if err != nil {
		return nil, nil, err
	}
	req.body = value

	req.tail = _CRLFBytes
	resp := buildSingleLineResponse()
	if flags != nil && flags.q {
		req.tail = _CRLFMnCRLFBytes
		resp = buildQuietBarrierResponse()
	}

	return req, resp, nil
}
