package memcached

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSessionGetMultiStopsWavesAfterRosterChange(t *testing.T) {
	started, reply := make(chan struct{}), make(chan struct{})
	allowReply := sync.OnceFunc(func() { close(reply) })
	defer allowReply()
	var commands atomic.Int32
	address, _ := startCmdServer(t, func(fields []string) string {
		if commands.Add(1) == 1 {
			close(started)
			<-reply
		}
		return "VALUE " + fields[1] + " 7 3\r\nnew\r\nEND\r\n"
	})
	c := testClient(t, address, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.MaxWaveOps = 1
		cfg.Cluster.Selector = firstSelector{}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	keys := [][]byte{[]byte("first"), []byte("second"), []byte("third")}
	s, err := c.Session(ctx, keys[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { noError(t, s.Close()) })
	dst := []GetResult{
		{Value: []byte("old")},
		{Found: true, Value: []byte("keep second"), Flags: 11, CAS: 12},
		{Found: true, Value: []byte("keep third"), Flags: 21, CAS: 22},
	}
	done := make(chan error, 1)
	go func() { done <- s.GetMulti(ctx, keys, dst, GetOpts{}) }()
	awaitLifecycle(t, started)
	// Remap the keys without retiring the node whose socket is still held.
	noError(t, c.SetServers([]Server{{Address: "127.0.0.1:1"}, s.Server()}))
	isFalse(t, s.node.isRetired())
	allowReply()
	isErrorIs(t, awaitLifecycle(t, done), ErrInvalidAddress)
	equal(t, GetResult{Found: true, Value: []byte("new"), Flags: 7}, dst[0])
	equal(t, GetResult{Found: true, Value: []byte("keep second"), Flags: 11, CAS: 12}, dst[1])
	equal(t, GetResult{Found: true, Value: []byte("keep third"), Flags: 21, CAS: 22}, dst[2])
	equal(t, int32(1), commands.Load())
}
