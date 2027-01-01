package memcached

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
)

func TestDispatchTerminalFaultBoundary(t *testing.T) {
	for _, mode := range []string{"routed", "broadcast", "shared"} {
		for _, trailing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/trailing=%t", mode, trailing), func(t *testing.T) {
				fault := "STAT hits 1\r\nCLIENT_ERROR unsupported\r\n"
				wantErr := ErrClientError
				if trailing {
					fault += "END\r\n"
					wantErr = ErrMalformedResponse
				}
				addr, dials := startCmdServer(t, func(fields []string) string {
					if fields[0] == "stats" {
						return fault
					}
					return "VERSION clean\r\n"
				})
				c := testClient(t, addr, func(cfg *Config) {
					if mode == "shared" {
						cfg.Pool.SharedStreams = 1
					}
				})
				ctx := context.Background()
				var err error
				if mode == "broadcast" {
					var stats []NodeStats
					err = c.StatsAll(ctx, &stats)
				} else {
					var stats []Stat
					err = c.Stats(ctx, &stats)
				}
				isErrorIs(t, err, wantErr)
				if trailing && errors.Is(err, ErrClientError) {
					t.Fatal("framing error retained a keepalive sentinel")
				}
				before := dials.Load()
				if mode == "broadcast" {
					var versions []NodeVersion
					noError(t, c.VersionAll(ctx, &versions))
					hasLen(t, versions, 1)
					equal(t, "clean", string(versions[0].Version))
				} else {
					v, err := doVersion(ctx, c)
					noError(t, err)
					equal(t, "clean", string(v))
				}
				if trailing {
					before++
				}
				equal(t, before, dials.Load())
			})
		}
	}
}

func TestTextPipelineTerminalFaultBoundary(t *testing.T) {
	lastKey := []byte("last")
	firstKey := []byte("first")
	for _, streams := range []int{0, 1} {
		for _, trailing := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams=%d/trailing=%t", streams, trailing), func(t *testing.T) {
				// Write both replies together, so the first terminal reply has
				// bytes buffered that belong to the next slot, not the first.
				reply := "CLIENT_ERROR rejected first\r\nNOT_FOUND\r\n"
				if trailing {
					reply += "EXTRA\r\n"
				}
				addr, dials := startCmdServer(t, func(fields []string) string {
					if fields[0] == "version" {
						return "VERSION clean\r\n"
					}
					if fields[1] == "first" {
						return ""
					}
					return reply
				})
				c := testClient(t, addr, func(cfg *Config) { cfg.Pool.SharedStreams = streams })
				ctx := context.Background()
				var first, last PipelineResult
				err := c.Pipeline().Delete(firstKey, MutateOpts{}, &first).
					Delete(lastKey, MutateOpts{}, &last).Run(ctx)
				isErrorIs(t, first.Err, ErrClientError)
				equal(t, PipelineStateDone, first.State)
				if trailing {
					isErrorIs(t, err, ErrMalformedResponse)
					isErrorIs(t, last.Err, ErrMalformedResponse)
				} else {
					isErrorIs(t, err, ErrClientError)
					isErrorIs(t, last.Err, ErrNotFound)
				}
				before := dials.Load()
				v, err := doVersion(ctx, c)
				noError(t, err)
				equal(t, "clean", string(v))
				if trailing {
					before++
				}
				equal(t, before, dials.Load())
			})
		}
	}
}

func TestSharedCoalescedTextFaultPreservesNextReply(t *testing.T) {
	left, right := net.Pipe()
	defer func() { _ = left.Close() }()
	defer func() { _ = right.Close() }()
	cn := &conn{raw: left, rr: bufio.NewReader(left), wr: bufio.NewWriter(left), network: "tcp"}
	s := &sharedStream{c: &Client{rt: &runtime{}}, cn: cn, stop: make(chan struct{})}
	ctx := context.Background()
	const batchCapacity = 2
	batch := make([]*streamJob, 0, batchCapacity)
	for _, cmd := range []string{"delete a\r\n", "version\r\n"} {
		resp := buildSingleLineResponse()
		defer resp.release()
		batch = append(
			batch,
			&streamJob{
				ctx:  ctx,
				req:  &request{raw: []byte(cmd)},
				resp: resp,
				done: make(chan error, 1),
			},
		)
	}
	peerDone := make(chan error, 1)
	go func() {
		r := bufio.NewReader(right)
		for range 2 {
			if _, err := r.ReadString('\n'); err != nil {
				peerDone <- err
				return
			}
		}
		_, err := io.WriteString(right, "NOT_FOUND\r\nVERSION second\r\n")
		peerDone <- err
	}()
	s.runBatch(batch)
	isErrorIs(t, awaitStream(t, batch[0].done), ErrNotFound)
	noError(t, awaitStream(t, batch[1].done))
	equal(t, "VERSION second\r\n", string(batch[1].resp.rawLines[0]))
	noError(t, awaitStream(t, peerDone))
	isFalse(t, cn.isClosed())
}

func TestSharedMetaResponseBoundaryAndValueLength(t *testing.T) {
	opaque := []byte("44")
	key := []byte("k")
	for _, tc := range []struct {
		name, frame string
		quiet       bool
		want        MetaStatus
	}{
		{name: "loud fault trailing", frame: "CLIENT_ERROR invalid O44\r\nEXTRA\r\n"},
		{name: "loud success trailing", frame: "HD O44\r\nEXTRA\r\n"},
		{name: "quiet barrier trailing", frame: "MN\r\nEXTRA\r\n", quiet: true},
		{name: "missing length", frame: "VA  O44\r\n"},
		{name: "zero length", frame: "VA 0 O44\r\n\r\n", want: MetaStatusVA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, dials := startCmdServer(t, func(fields []string) string {
				switch fields[0] {
				case "mg":
					if tc.quiet {
						return ""
					}
					return tc.frame
				case "mn":
					return tc.frame
				default:
					return "VERSION clean\r\n"
				}
			})
			c := testClient(t, addr, func(cfg *Config) { cfg.Pool.SharedStreams = 1 })
			ctx := context.Background()
			var dst MetaResult
			err := c.Meta().Get(ctx, key, &dst, MetaGetOpts{
				Quiet: tc.quiet, Opaque: opaque, Return: MetaGetReturn{Value: true},
			})
			if tc.want == 0 {
				isErrorIs(t, err, ErrMalformedResponse)
			} else {
				noError(t, err)
				equal(t, tc.want, dst.Status)
				equal(t, 0, len(dst.Item.Value))
			}
			before := dials.Load()
			v, err := doVersion(ctx, c)
			noError(t, err)
			equal(t, "clean", string(v))
			if tc.want == 0 {
				before++
			}
			equal(t, before, dials.Load())
		})
	}
}
