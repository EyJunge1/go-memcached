package memcached

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
)

func TestMemoryAttemptCapacity(t *testing.T) {
	const limit = 100000
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Transport.RetryAttempts = limit })
	req, resp := buildVersionCommand()
	defer releaseReqAndResp(req, resp)
	var attempts []Attempt
	const reselect = false
	noError(
		t,
		c.dispatchWithRetry(
			t.Context(),
			mustClusterAddrs(t, c, 1)[0],
			req,
			resp,
			reselect,
			&attempts,
		),
	)
	hasLen(t, attempts, 1)
	equal(t, _initialAttemptLimit, cap(attempts))
}

func TestMemoryAttemptGrowth(t *testing.T) {
	srv := startFakeMemcached(t)
	key := []byte("key")
	for _, mode := range []string{"version", "get"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			obs := &recordingObserver{}
			const tries = _initialAttemptLimit + 1
			c := testClient(t, srv.Addr(), func(cfg *Config) {
				cfg.Observer = obs
				cfg.Transport.RetryAttempts = tries
				cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
					if calls.Add(1) < tries {
						return nil, errors.New("test dial failure")
					}
					return (&net.Dialer{}).DialContext(ctx, network, address)
				}
			})
			if mode == "version" {
				noError(t, c.Version(t.Context(), new([]byte)))
			} else {
				noError(t, c.Get(t.Context(), key, &GetResult{}, GetOpts{}))
			}
			events := obs.snapshot()
			hasLen(t, events, 1)
			hasLen(t, events[0].Attempts, tries)
			noError(t, events[0].Attempts[tries-1].Err)
		})
	}
}

func TestMemoryStreamCredit(t *testing.T) {
	const credit = 100000
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Pool.MaxOpen = 2
		cfg.Pool.SharedStreams = 1
		cfg.Pool.MaxInFlightWrites = credit
	})
	streams := c.ensureNodeStreams(mustClusterAddrs(t, c, 1)[0])
	if len(streams) != 1 {
		t.Fatalf("got %d streams, want 1", len(streams))
	}
	s := streams[0]
	s.qMu.Lock()
	initial := cap(s.queue)
	s.qMu.Unlock()
	equal(t, _defaultStreamCredit, initial)
	equal(t, credit, s.maxCredit())
	local := &sharedStream{maxInFlight: initial + 1, queue: make([]*streamJob, 0, initial)}
	job := &streamJob{}
	for range local.maxCredit() {
		ok, _ := local.tryPush(job, local.maxCredit())
		isTrue(t, ok)
	}
	ok, _ := local.tryPush(job, local.maxCredit())
	isFalse(t, ok)
}

func TestMemoryStatsTail(t *testing.T) {
	srv := startFakeMemcached(t)
	const bad = "127.0.0.1:1"
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == bad {
				return nil, errors.New("test dial failure")
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	old := NodeStats{Stats: make([]Stat, 1)}
	backing := []NodeStats{old, old, old}
	dst := backing[:2]
	isError(t, c.StatsAll(t.Context(), &dst, "bad token"))
	equal(t, old, backing[1])
	noError(t, c.StatsAll(t.Context(), &dst))
	hasLen(t, dst, 1)
	equal(t, NodeStats{}, backing[1])
	servers, err := ParseServers(srv.Addr() + "," + bad)
	noError(t, err)
	servers = requireMinLen(t, servers, 2)
	noError(t, c.SetServers(servers))
	dst = append(dst, old)
	isError(t, c.StatsAll(t.Context(), &dst))
	hasLen(t, dst, 1)
	equal(t, NodeStats{}, backing[1])
	noError(t, c.SetServers(servers[1:]))
	isError(t, c.StatsAll(t.Context(), &dst))
	hasLen(t, dst, 0)
	equal(t, NodeStats{}, backing[0])
	equal(t, old, backing[2])
}
