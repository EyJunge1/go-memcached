package memcached

import (
	"testing"
)

func TestBuildMetaNoopCommand(t *testing.T) {
	req, resp, err := buildMetaNoopCommand(MetaNoop{})
	noError(t, err)
	defer releaseReqAndResp(req, resp)
	equal(t, []byte("mn\r\n"), req.raw)
	equal(t, []byte("mn"), req.cmd)
	equal(t, _endIndicatorLimitedLines, resp.endIndicator)

	req, resp, err = buildMetaNoopCommand(MetaNoop{ProxyHint: "hint", ProxyPath: "/path", Extra: []string{"Xone", "Ytwo"}})
	noError(t, err)
	defer releaseReqAndResp(req, resp)
	equal(t, []byte("mn Phint L/path Xone Ytwo\r\n"), req.raw)
}
