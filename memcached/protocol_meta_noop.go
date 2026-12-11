package memcached

// buildMetaNoopCommand encodes mn [P] [L] [Extra...]\r\n.
func buildMetaNoopCommand(f MetaNoop) (*request, *response, error) {
	b := newProtocolBuilder()
	defer b.release()
	writeMetaNoop(b, f)
	req, err := b.request(_MnBytes, nil)
	if err != nil {
		return nil, nil, err
	}
	resp := buildLimitedLineResponse(1)
	return req, resp, nil
}
