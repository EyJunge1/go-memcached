package memcached

import (
	"fmt"
	"testing"
)

func TestTextPipelineTerminalWaveStopsNode(t *testing.T) {
	getKey := []byte("b")
	deleteKey := []byte("a")
	for _, streams := range []int{0, 1} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams=%d/prepared=%t", streams, prepared), func(t *testing.T) {
				addr, dials := startCloseAfterCommand(t, "delete")
				c := testClient(t, addr, func(cfg *Config) {
					cfg.Pool.SharedStreams = streams
					cfg.Cluster.MaxWaveOps = 1
					cfg.Failover = DefaultFailover()
					cfg.Failover.FailureLimit = 1
				})
				var first, later PipelineResult
				var get GetResult
				p := c.Pipeline().Delete(deleteKey, MutateOpts{}, &first).
					Get(getKey, &get, GetOpts{}, &later)
				run := p.Run
				if prepared {
					b, err := p.Prepare()
					noError(t, err)
					t.Cleanup(func() { noError(t, b.Close()) })
					run = b.Run
				}
				isErrorIs(t, run(t.Context()), ErrTransport)
				equal(t, PipelineStateUnknown, first.State)
				isErrorIs(t, first.Err, ErrTransport)
				equal(t, PipelineStateNotExecuted, later.State)
				isErrorIs(t, later.Err, ErrTransport)
				equal(t, int32(1), dials.Load())
				hasLen(t, c.DeadServers(), 1)
			})
		}
	}
}

func TestTextPipelineKeepaliveReplyAllowsLaterWave(t *testing.T) {
	addr, dials := startCmdServer(t, func(fields []string) string {
		if fields[1] == "first" {
			return "NOT_FOUND\r\n"
		}
		return "DELETED\r\n"
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.Cluster.MaxWaveOps = 1 })
	var first, later PipelineResult
	err := c.Pipeline().Delete([]byte("first"), MutateOpts{}, &first).
		Delete([]byte("later"), MutateOpts{}, &later).Run(t.Context())
	isErrorIs(t, err, ErrNotFound)
	equal(t, PipelineStateDone, first.State)
	equal(t, PipelineStateDone, later.State)
	noError(t, later.Err)
	equal(t, int32(1), dials.Load())
}
