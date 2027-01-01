package memcached

import (
	"fmt"
	"testing"
)

func TestMetaBatchWireKeyBacking(t *testing.T) {
	const wireKeyCap = 32
	for _, streams := range []int{0, 1} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams=%d/prepared=%t", streams, prepared), func(t *testing.T) {
				addr, _ := startCmdServer(t, func(fields []string) string {
					switch fields[0] {
					case "mn":
						return "MN\r\n"
					case "mg":
						switch fields[1] {
						case "ns:echo":
							return "HD Oecho kns:echo\r\n"
						case "ns:loud":
							return "EN Oloud\r\n"
						case "ns:quiet", "ns:broken":
							return "" // Only the quiet miss may be synthesized at MN.
						}
					}
					return "ERROR\r\n"
				})
				c := testClient(t, addr, func(cfg *Config) {
					cfg.Pool.SharedStreams = streams
					cfg.Cluster.Namespace = "ns:"
					cfg.Cluster.MaxWaveOps = 1
				})
				cases := []struct {
					key, wire string
					value     bool
					status    MetaStatus
					err       error
				}{
					{key: "echo", wire: "ns:echo", status: MetaStatusHD},
					{key: "loud", status: MetaStatusEN, err: ErrNotFound},
					{key: "quiet", value: true, status: MetaStatusEN, err: ErrNotFound},
					{key: "broken", status: MetaStatusUnknown, err: ErrMalformedResponse},
					{key: "skipped", status: MetaStatusNotExecuted, err: ErrMalformedResponse},
				}
				ops := make([]MetaOp, len(cases))
				dst := make([]MetaResult, len(cases))
				buffers := make([][]byte, len(cases))
				for i, tc := range cases {
					ops[i] = MetaOp{Key: []byte(tc.key), Get: &MetaGetOpts{
						Opaque: []byte(tc.key), Return: MetaGetReturn{Key: true, Value: tc.value},
					}}
					buffers[i] = append(make([]byte, 0, wireKeyCap), "stale wire key"...)
					dst[i].Item.WireKey = buffers[i]
				}

				var err error
				if prepared {
					b, prepErr := c.Meta().Prepare(ops, dst)
					noError(t, prepErr)
					t.Cleanup(func() { noError(t, b.Close()) })
					err = b.Run(t.Context())
				} else {
					err = c.Meta().Batch(t.Context(), ops, dst)
				}
				isErrorIs(t, err, ErrMalformedResponse)
				for i, tc := range cases {
					t.Run(tc.key, func(t *testing.T) {
						res := dst[i]
						equal(t, tc.status, res.Status)
						isErrorIs(t, res.Err(), tc.err)
						if tc.err == ErrMalformedResponse {
							isErrorIs(t, res.TransportErr(), tc.err)
						} else {
							noError(t, res.TransportErr())
						}
						equal(t, tc.key, string(res.Item.Key))
						equal(t, tc.wire, string(res.Item.WireKey))
						equal(t, cap(buffers[i]), cap(res.Item.WireKey))
						if &res.Item.WireKey[:1][0] != &buffers[i][0] {
							t.Fatal("WireKey backing array was not reused")
						}
					})
				}
			})
		}
	}
}
