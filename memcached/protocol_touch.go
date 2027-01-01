package memcached

// buildTouchCommand encodes touch <key> <exptime> [extra…] [noreply]\r\n.
func buildTouchCommand(
	key []byte,
	expTime Exptime,
	extra []string,
	noReply bool,
) (*request, *response, error) {
	if err := validateExptime(expTime); err != nil {
		return nil, nil, err
	}
	b := newProtocolBuilder().
		addLiteral(_TouchBytes).
		addKey(key, false /* binary */).
		AddInt64(expiryToken(expTime))
	defer b.release()

	if err := b.appendTextTrail(extra, noReply); err != nil {
		return nil, nil, err
	}
	req, err := b.AddCRLF().request(_TouchBytes, key)
	if err != nil {
		return nil, nil, err
	}

	resp := buildSingleLineResponse()
	if noReply {
		resp = buildNoReplyResponse()
	}

	return req, resp, nil
}
