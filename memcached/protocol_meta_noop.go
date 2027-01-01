package memcached

// buildMetaNoopCommand encodes mn [P] [L] [Extra...]\r\n.
func buildMetaNoopCommand(f MetaNoopOpts) (*request, *response, error) {
	b := newProtocolBuilder()
	defer b.release()
	writeMetaNoop(b, f)
	req, err := b.request(_MnBytes, nil)
	if err != nil {
		return nil, nil, err
	}
	resp := buildSingleLineResponse()
	return req, resp, nil
}
