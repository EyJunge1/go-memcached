package memcached

import (
	"bufio"
	"context"
	"encoding/base64"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
)

func TestMetaSingleEcho(t *testing.T) {
	const binaryKey = "a\x00 b"
	encoded := base64.StdEncoding.EncodeToString([]byte("ns:" + binaryKey))
	plainKey, binaryBytes := []byte("foo"), []byte(binaryKey)
	nextKey := []byte("next")
	setValue, setToken := []byte("v"), []byte("abc")
	staleResult := func() MetaResult {
		return MetaResult{Status: MetaStatusVA, Item: MetaItem{
			Value: []byte(
				"old",
			),
			Opaque:  []byte("123"),
			Key:     []byte("old"),
			WireKey: []byte("ns:old"),
		}}
	}
	for _, route := range []string{"routed", "pinned"} {
		for _, tc := range []struct {
			name, cmd, reply string
			quiet, binary    bool
			want             MetaStatus // zero rejects the reply
		}{
			{name: "opaque", cmd: "mg", reply: "VA 3 O123 kns:foo\r\nxyz\r\n", want: MetaStatusVA},
			{name: "wrong opaque", cmd: "mg", reply: "VA 3 O456\r\nxyz\r\n"},
			{name: "base64 echo", cmd: "mg", reply: "VA 3 kbnM6Zm9v b O123\r\nxyz\r\n", want: MetaStatusVA},
			{name: "wrong base64 echo", cmd: "mg", reply: "VA 3 kZm9v b O123\r\nxyz\r\n"},
			{name: "noncanonical opaque", cmd: "mg", reply: "VA 3 O0123\r\nxyz\r\n"},
			{name: "wrong key", cmd: "mg", reply: "VA 3 O123 kns:bar\r\nxyz\r\n"},
			{name: "missing namespace", cmd: "mg", reply: "VA 3 O123 kfoo\r\nxyz\r\n"},
			{name: "absent echoes", cmd: "mg", reply: "VA 3\r\nxyz\r\n", want: MetaStatusVA},
			{name: "quiet miss", cmd: "mg", quiet: true, want: MetaStatusEN},
			{name: "quiet hit", cmd: "mg", quiet: true, reply: "VA 3 O123\r\nxyz\r\n", want: MetaStatusVA},
			{name: "quiet mismatch", cmd: "mg", quiet: true, reply: "VA 3 O456\r\nxyz\r\n"},
			{name: "binary", cmd: "mg", binary: true, reply: "VA 3 k" + encoded + " b O123\r\nxyz\r\n", want: MetaStatusVA},
			{name: "wrong binary", cmd: "mg", binary: true, reply: "VA 3 b kbnM6Zm9v O123\r\nxyz\r\n"},
			{name: "set token", cmd: "ms", reply: "HD Oabc kns:foo\r\n", want: MetaStatusHD},
			{name: "set conflict", cmd: "ms", quiet: true, reply: "EX Oxyz\r\n"},
			{name: "delete miss", cmd: "md", reply: "NF O123 kfoo\r\n"},
			{name: "arithmetic", cmd: "ma", reply: "VA 1 O456\r\n7\r\n"},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				c, dials := metaSingleEchoClient(t, tc.reply)
				var m metaContractClient = c.Meta()
				if route == "pinned" {
					m = c.On(mustServers(t, c, 1)[0]).Meta()
				}
				ctx := t.Context()
				key := plainKey
				if tc.binary {
					key = binaryBytes
				}
				// The request token must survive writes into the previous result.
				dst := staleResult()
				opaque := dst.Item.Opaque
				var err error
				switch tc.cmd {
				case "mg":
					err = m.Get(
						ctx,
						key,
						&dst,
						MetaGetOpts{
							Quiet:     tc.quiet,
							BinaryKey: tc.binary,
							Opaque:    opaque,
							Return:    MetaGetReturn{Key: true, Value: true},
						},
					)
				case "ms":
					err = m.Set(
						ctx,
						key,
						setValue,
						&dst,
						MetaSetOpts{
							Quiet:  tc.quiet,
							Opaque: setToken,
							Return: MetaSetReturn{Key: !tc.quiet},
						},
					)
				case "md":
					err = m.Delete(
						ctx,
						key,
						&dst,
						MetaDeleteOpts{Opaque: opaque, Return: MetaDeleteReturn{Key: true}},
					)
				case "ma":
					err = m.Arithmetic(
						ctx,
						key,
						1,
						&dst,
						MetaArithmeticOpts{
							Opaque: opaque,
							Return: MetaArithmeticReturn{Value: true},
						},
					)
				}
				equal(t, int32(1), dials.Load())
				equal(t, tc.want, dst.Status)
				wantDials := int32(1)
				if tc.want == 0 {
					isErrorIs(t, err, ErrMalformedResponse)
					equal(
						t,
						0,
						len(
							dst.Item.Value,
						)+len(
							dst.Item.Key,
						)+len(
							dst.Item.WireKey,
						)+len(
							dst.Item.Opaque,
						),
					)
					wantDials++
				} else {
					noError(t, err)
					equal(t, key, dst.Item.Key)
					switch {
					case tc.cmd == "ms":
						equal(t, "abc", string(dst.Item.Opaque))
					case strings.Contains(tc.reply, " O123"):
						equal(t, "123", string(dst.Item.Opaque))
					default:
						equal(t, 0, len(dst.Item.Opaque))
					}
					if tc.want == MetaStatusVA {
						equal(t, "xyz", string(dst.Item.Value))
					}
					if tc.binary {
						equal(t, encoded, string(dst.Item.WireKey))
					}
				}
				noError(t, m.Get(ctx, nextKey, &dst, MetaGetValue()))
				equal(t, "ok", string(dst.Item.Value))
				equal(t, wantDials, dials.Load())
			})
		}
	}
}

func TestMetaSingleEchoBinaryPlainKey(t *testing.T) {
	key := []byte("foo")
	for _, echo := range []string{"ns:foo", "ns:bar"} {
		t.Run(echo, func(t *testing.T) {
			c, _ := metaSingleEchoClient(t, "HD k"+echo+"\r\n")
			var dst MetaResult
			err := c.Meta().
				Get(t.Context(), key, &dst, MetaGetOpts{BinaryKey: true, Return: MetaGetReturn{Key: true}})
			if echo == "ns:foo" {
				noError(t, err)
				equal(t, "foo", string(dst.Item.Key))
			} else {
				isErrorIs(t, err, ErrMalformedResponse)
			}
		})
	}
}

func metaSingleEchoClient(t *testing.T, reply string) (*Client, *atomic.Int32) {
	t.Helper()
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Cluster.Namespace = "ns:"
		cfg.Pool.MaxOpen, cfg.Pool.MaxIdle = 1, 1
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			client, peer := net.Pipe()
			go func() {
				defer func() { _ = peer.Close() }()
				r := bufio.NewReader(peer)
				// Keep serving until the client retires the connection.
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if strings.HasPrefix(line, "ms ") {
						if _, err := r.ReadString('\n'); err != nil {
							return
						}
					}
					frame := reply
					if strings.HasPrefix(line, "mg ns:next ") {
						frame = "VA 2\r\nok\r\n"
					} else if line == "mn\r\n" {
						frame = "MN\r\n"
					}
					if frame != "" {
						if _, err := io.WriteString(peer, frame); err != nil {
							return
						}
					}
				}
			}()
			return client, nil
		}
	})
	return c, &dials
}
