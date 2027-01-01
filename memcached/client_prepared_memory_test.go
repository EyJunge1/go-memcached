package memcached

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
)

func TestMemoryPreparedReadLifetime(t *testing.T) {
	keys := [][]byte{[]byte("a"), []byte("b")}
	third := []byte("c")
	for _, mode := range []string{"classic", "shared", "session"} {
		for _, outcome := range []string{"success", "eof", "cancel"} {
			t.Run(mode+"/"+outcome, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					left, peer := net.Pipe()
					defer func() { _ = left.Close(); _ = peer.Close() }()
					streams := 0
					if mode == "shared" {
						streams = 1
					}
					c, _ := textBatchPipeClient(t, left, streams)

					var dst [3]GetResult
					batch, err := c.Pipeline().
						GetMulti(keys, dst[:2], GetOpts{}, nil).
						Get(third, &dst[2], GetOpts{}, nil).
						Prepare()
					noError(t, err)
					defer func() { noError(t, batch.Close()) }()
					run := batch.Run
					if mode == "session" {
						s, err := c.Session(t.Context(), keys[0])
						noError(t, err)
						defer func() { _ = s.Close() }()
						run = func(ctx context.Context) error { return s.RunPrepared(ctx, batch) }
					}
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					done := make(chan error, 1)
					go func() { done <- run(ctx) }()
					expectTextBatchWave(t, peer, "get a b\r\n")
					replyTextBatchWave(t, peer, "VALUE a 0 1\r\nx\r\nEND\r\n")
					expectTextBatchWave(t, peer, "get c\r\n")
					synctest.Wait()
					switch outcome {
					case "success":
						replyTextBatchWave(t, peer, "END\r\n")
						noError(t, <-done)
					case "eof":
						noError(t, peer.Close())
						isError(t, <-done)
					case "cancel":
						cancel()
						isErrorIs(t, <-done, context.Canceled)
					}
					equal(t, "x", string(dst[0].Value))
					checkPreparedReads(t, batch)
					cancel()
					isError(t, run(ctx))
					checkPreparedReads(t, batch)
				})
			})
		}
	}
}

func checkPreparedReads(t *testing.T, b *PreparedBatch) {
	t.Helper()
	for _, op := range b.p.ops {
		if op.resp != nil && (op.resp.readCtx != nil || op.resp.readConn != nil) {
			t.Error("operation retained read state")
		}
	}
	for i := range b.groups {
		for _, wave := range b.groups[i].cachedFrames() {
			if wave == nil {
				continue
			}
			for _, frame := range wave.frames {
				if frame.resp.readCtx != nil || frame.resp.readConn != nil {
					t.Error("cached frame retained read state")
				}
			}
		}
	}
}
