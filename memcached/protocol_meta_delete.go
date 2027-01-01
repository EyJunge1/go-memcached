package memcached

// metaDeleteFlags is the encoded md flag set.
type metaDeleteFlags struct {
	Otoken string
	P      string
	L      string
	extra  []string
	C      uint64 // compare CAS
	E      uint64 // replacement CAS
	O      uint64 // numeric opaque, echoed
	T      int64  // TTL, only with I
	b      bool   // key is Base64
	I      bool   // mark stale and bump CAS
	k      bool   // echo key
	q      bool   // quiet: skip HD; still return EX/NF
	x      bool   // drop the value, keep the item

	Cset      bool
	Eset      bool
	Oset      bool
	OtokenSet bool
	Tset      bool
}

func writeMetaDelete(b *protocolBuilder, key []byte, flags *metaDeleteFlags) {
	b.addLiteral(_MdBytes)
	b.addMetaKey(key, flags != nil && flags.b)
	if flags == nil {
		b.AddCRLF()
		return
	}
	b.AddFlagBool("b", flags.b)
	b.AddFlagUintPresent("C", flags.C, flags.Cset)
	b.AddFlagUintPresent("E", flags.E, flags.Eset)
	b.AddFlagBool("I", flags.I)
	b.AddFlagBool("k", flags.k)
	b.AddOpaque(flags.Otoken, flags.O, flags.Oset, flags.OtokenSet)
	b.AddFlagBool("q", flags.q)
	b.AddFlagInt64Present("T", flags.T, flags.Tset)
	b.AddFlagBool("x", flags.x)
	b.AddFlagString("P", flags.P)
	b.AddFlagString("L", flags.L)
	b.appendExtraTokens(flags.extra)
	b.AddCRLF()
}

func encodeMetaDeleteOwned(
	key []byte,
	flags *metaDeleteFlags,
) (line []byte, box *[]byte, err error) {
	b := newProtocolBuilder()
	defer b.release()
	writeMetaDelete(b, key, flags)
	return b.takeBytes()
}

// buildMetaDeleteCommand encodes md <key> <flags>*\r\n.
func buildMetaDeleteCommand(key []byte, flags *metaDeleteFlags) (*request, *response, error) {
	b := newProtocolBuilder()
	defer b.release()
	writeMetaDelete(b, key, flags)
	if flags != nil && flags.q {
		writeMetaNoop(b, MetaNoopOpts{})
	}
	req, err := b.request(_MdBytes, key)
	if err != nil {
		return nil, nil, err
	}

	resp := buildSingleLineResponse()
	if flags != nil && flags.q {
		resp = buildQuietBarrierResponse()
	}

	return req, resp, nil
}
