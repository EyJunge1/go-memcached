package memcached

// metaArithmeticFlags is the encoded ma flag set.
type metaArithmeticFlags struct {
	Otoken string
	P      string
	L      string
	extra  []string
	C      uint64             // compare CAS
	E      uint64             // replacement CAS
	N      int64              // create on miss (TTL)
	J      uint64             // initial value if created (default 0)
	D      uint64             // delta (default 1)
	T      int64              // TTL on success
	O      uint64             // numeric opaque, echoed
	b      bool               // key is Base64
	M      MetaArithmeticMode // incr or decr
	q      bool               // quiet: skip HD/EN; still return EX/NF/NS
	t      bool               // echo TTL
	c      bool               // echo CAS
	v      bool               // echo new value
	k      bool               // echo key

	Cset      bool
	Eset      bool
	Nset      bool
	Jset      bool
	Tset      bool
	Oset      bool
	OtokenSet bool
}

// MetaArithmeticMode is the ma M token (incr or decr).
// The zero value is treated as MetaArithmeticModeIncr and omits M (server default is incr).
type MetaArithmeticMode uint8

const (
	// MetaArithmeticModeIncr adds the delta.
	MetaArithmeticModeIncr MetaArithmeticMode = iota + 1
	// MetaArithmeticModeDecr subtracts the delta.
	MetaArithmeticModeDecr
)

// metaArithModeToken maps Mode onto the wire M token. Incr omits M.
func metaArithModeToken(m MetaArithmeticMode) (string, bool) {
	switch m {
	case 0, MetaArithmeticModeIncr:
		return "", false
	case MetaArithmeticModeDecr:
		return "D", true
	default:
		return "", false
	}
}

// validMetaArithmeticMode reports whether m is incr or decr.
func validMetaArithmeticMode(m MetaArithmeticMode) bool {
	switch m {
	case 0, MetaArithmeticModeIncr, MetaArithmeticModeDecr:
		return true
	default:
		return false
	}
}

func writeMetaArithmetic(b *protocolBuilder, key []byte, flags *metaArithmeticFlags) {
	b.addLiteral(_MaBytes)
	b.addMetaKey(key, flags != nil && flags.b)
	if flags == nil {
		b.AddCRLF()
		return
	}
	b.AddFlagBool("b", flags.b)
	b.AddFlagUintPresent("C", flags.C, flags.Cset)
	b.AddFlagUintPresent("E", flags.E, flags.Eset)
	b.AddFlagInt64Present("N", flags.N, flags.Nset)
	b.AddFlagUintPresent("J", flags.J, flags.Jset)
	b.AddFlagUint("D", flags.D)
	b.AddFlagInt64Present("T", flags.T, flags.Tset)
	if tok, ok := metaArithModeToken(flags.M); ok {
		b.AddFlagString("M", tok)
	}
	b.AddOpaque(flags.Otoken, flags.O, flags.Oset, flags.OtokenSet)
	b.AddFlagBool("q", flags.q)
	b.AddFlagBool("t", flags.t)
	b.AddFlagBool("c", flags.c)
	b.AddFlagBool("v", flags.v)
	b.AddFlagBool("k", flags.k)
	b.AddFlagString("P", flags.P)
	b.AddFlagString("L", flags.L)
	b.appendExtraTokens(flags.extra)
	b.AddCRLF()
}

func encodeMetaArithmeticOwned(
	key []byte,
	delta uint64,
	flags *metaArithmeticFlags,
) (line []byte, box *[]byte, err error) {
	flags.D = delta
	b := newProtocolBuilder()
	defer b.release()
	writeMetaArithmetic(b, key, flags)
	return b.takeBytes()
}

// buildMetaArithmeticCommand encodes ma <key> <flags>*\r\n. Quiet appends mn.
func buildMetaArithmeticCommand(
	key []byte,
	delta uint64,
	flags *metaArithmeticFlags,
) (*request, *response, error) {
	flags.D = delta

	b := newProtocolBuilder()
	defer b.release()
	writeMetaArithmetic(b, key, flags)
	if flags != nil && flags.q {
		writeMetaNoop(b, MetaNoopOpts{})
	}
	req, err := b.request(_MaBytes, key)
	if err != nil {
		return nil, nil, err
	}

	resp := buildSingleLineResponse()
	if flags != nil && flags.q {
		resp = buildQuietBarrierResponse()
	}

	return req, resp, nil
}
