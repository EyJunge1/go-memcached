package memcached

import (
	"testing"
)

func TestBuildMetaNoopCommand(t *testing.T) {
	req, resp, err := buildMetaNoopCommand(MetaNoopOpts{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer releaseReqAndResp(req, resp)
	equal(t, []byte("mn\r\n"), req.raw)
	equal(t, []byte("mn"), req.cmd)
	equal(t, _endIndicatorLimitedLines, resp.endIndicator)

	req, resp, err = buildMetaNoopCommand(
		MetaNoopOpts{ProxyHint: "hint", ProxyPath: "/path", Extra: []string{"Xone", "Ytwo"}},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer releaseReqAndResp(req, resp)
	equal(t, []byte("mn Phint L/path Xone Ytwo\r\n"), req.raw)
}
