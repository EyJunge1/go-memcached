package memcached

import (
	"bufio"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

func TestCoalescedTextGetKeepsCompletedReply(t *testing.T) {
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	cn := &conn{raw: left, rr: bufio.NewReader(left), wr: bufio.NewWriter(left), network: "tcp"}
	s := &sharedStream{
		c:  &Client{rt: &runtime{readTimeout: time.Second, writeTimeout: time.Second}},
		cn: cn,
	}

	var dst [3]GetResult
	batch := make([]*streamJob, len(dst))
	for i, key := range []string{"first", "partial", "unread"} {
		req, err := encodeGetCommand(OpGet, ExptimeNever, []byte(key), nil)
		noError(t, err)
		resp := buildRetrievalResponseOne([]byte(key), &dst[i], false)
		defer releaseReqAndResp(req, resp)
		batch[i] = &streamJob{
			ctx:  context.Background(),
			req:  req,
			resp: resp,
			done: make(chan error, 1),
		}
	}
	peerResult := make(chan error, 1)
	go func() {
		defer func() { _ = right.Close() }()
		r := bufio.NewReader(right)
		for range batch {
			if _, err := r.ReadString('\n'); err != nil {
				peerResult <- err
				return
			}
		}
		// The first reply ends normally. The second lacks END and the third
		// is missing entirely, despite all three requests having been sent.
		_, err := io.WriteString(
			right,
			"VALUE first 7 3\r\nhit\r\nEND\r\nVALUE partial 8 3\r\nold\r\n",
		)
		peerResult <- err
	}()

	s.runBatch(batch)
	noError(t, awaitStream(t, peerResult))
	noError(t, awaitStream(t, batch[0].done))
	equal(t, GetResult{Found: true, Flags: 7, Value: []byte("hit")}, dst[0])
	for i := 1; i < len(batch); i++ {
		err := awaitStream(t, batch[i].done)
		isErrorIs(t, err, ErrTransport)
		equal(t, _sendComplete, requirePtr(t, requireType[*streamAttemptError](t, err)).phase)
		isFalse(t, dst[i].Found)
	}
	if s.cn != nil {
		t.Fatal("broken stream connection was not discarded")
	}
}
