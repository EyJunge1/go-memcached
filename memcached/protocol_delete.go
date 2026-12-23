package memcached

// buildDeleteCommand encodes delete <key> [extra…] [noreply]\r\n.
func buildDeleteCommand(key []byte, extra []string, noReply bool) (*request, *response, error) {
	b := newProtocolBuilder().
		addLiteral(_DeleteBytes).
		addKey(key, false /* binary */)
	defer b.release()

	if err := b.appendTextTrail(extra, noReply); err != nil {
		return nil, nil, err
	}
	req, err := b.AddCRLF().request(_DeleteBytes, key)
	if err != nil {
		return nil, nil, err
	}

	resp := buildLimitedLineResponse(1)
	if noReply {
		resp = buildNoReplyResponse()
	}

	return req, resp, nil
}
