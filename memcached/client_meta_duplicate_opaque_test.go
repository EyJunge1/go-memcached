package memcached

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
)

func TestMetaHeaderDuplicateOpaque(t *testing.T) {
	for _, header := range []string{"VA 1 O0 O1", "HD O0 O0", "HD Ofoo f1 Ofoo", "HD O O1", "HD O0 O"} {
		_, _, _, err := parseMetaHeader([]byte(header+"\r\n"), &MetaItem{})
		isErrorIs(t, err, ErrMalformedResponse)
	}
}

func TestMetaBatchDuplicateOpaqueHeader(t *testing.T) {
	for _, streams := range []int{0, 1} {
		for _, prepared := range []bool{false, true} {
			for _, flags := range []string{"O0 O1", "O0 O0"} {
				t.Run(
					fmt.Sprintf("streams=%d/prepared=%t/%s", streams, prepared, flags),
					func(t *testing.T) {
						testMetaBatchDuplicateOpaque(t, streams, prepared, flags)
					},
				)
			}
		}
	}
}

func testMetaBatchDuplicateOpaque(t *testing.T, streams int, prepared bool, flags string) {
	t.Helper()
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Pool.SharedStreams = streams
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			reply := "VA 1 O1\r\ny\r\nMN\r\n"
			if dials.Add(1) == 1 {
				reply = "VA 1 " + flags + "\r\nx\r\nMN\r\n"
			}
			client, peer := net.Pipe()
			t.Cleanup(func() { _ = peer.Close() })
			go func() {
				defer func() { _ = peer.Close() }()
				r := bufio.NewReader(peer)
				// Keep the peer open so only the client can retire the bad stream.
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if line == "mn\r\n" {
						if _, err := io.WriteString(peer, reply); err != nil {
							return
						}
					}
				}
			}()
			return client, nil
		}
	})
	ops := []MetaOp{
		{
			Key: []byte("a"),
			Get: &MetaGetOpts{
				Quiet:  true,
				Return: MetaGetReturn{Value: true},
				Opaque: []byte("0"),
			},
		},
		{
			Key: []byte("b"),
			Get: &MetaGetOpts{
				Quiet:  true,
				Return: MetaGetReturn{Value: true},
				Opaque: []byte("1"),
			},
		},
	}
	dst := make([]MetaResult, len(ops))
	run := func(ctx context.Context) error { return c.Meta().Batch(ctx, ops, dst) }
	if prepared {
		batch, err := c.Meta().Prepare(ops, dst)
		noError(t, err)
		t.Cleanup(func() { noError(t, batch.Close()) })
		run = batch.Run
	}
	isErrorIs(t, run(t.Context()), ErrMalformedResponse)
	equal(t, int32(1), dials.Load())
	for _, res := range dst {
		equal(t, MetaStatusUnknown, res.Status)
		isErrorIs(t, res.Err(), ErrMalformedResponse)
		equal(t, 0, len(res.Item.Value))
		equal(t, 0, len(res.Item.Opaque))
	}

	noError(t, run(t.Context()))
	equal(t, int32(2), dials.Load())
	equal(t, MetaStatusEN, dst[0].Status)
	equal(t, 0, len(dst[0].Item.Value))
	equal(t, MetaStatusVA, dst[1].Status)
	noError(t, dst[1].Err())
	equal(t, []byte("1"), dst[1].Item.Opaque)
	equal(t, []byte("y"), dst[1].Item.Value)
}
