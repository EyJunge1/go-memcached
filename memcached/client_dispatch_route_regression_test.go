package memcached

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestDispatchRetryClearsRetrievalBeforeMiss(t *testing.T) {
	var reads atomic.Int32
	addr, _ := startCmdServer(t, func(_ []string) string {
		if reads.Add(1) == 1 {
			return "VALUE k 7 3 42\r\nhit\r\nEND\r\n"
		}
		return "END\r\n"
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.Transport.RetryAttempts = 2 })
	key := []byte("k")
	node, err := c.pickNode(key)
	noError(t, err)
	var noExtras []string
	req, err := encodeGetCommand("gets", ExptimeNever, key, noExtras)
	if err != nil {
		t.Fatal(err)
	}
	const valueCapacity = 8
	dst := GetResult{Value: make([]byte, 0, valueCapacity)}
	resp := buildRetrievalResponseOne(key, &dst, true)
	defer releaseReqAndResp(req, resp)
	resp.afterRecv = func(*response) error {
		if reads.Load() == 1 {
			// Simulate failure after the parser has populated the destination.
			return io.ErrUnexpectedEOF
		}
		return nil
	}

	noError(t, c.dispatchToAddr(context.Background(), node, req, resp))
	equal(t, int32(2), reads.Load())
	equal(t, GetResult{Value: dst.Value[:0]}, dst)
	equal(t, 8, cap(dst.Value))
}

func TestPinnedStoreDialTimeoutDoesNotFailOver(t *testing.T) {
	good := startFakeMemcached(t)
	const bad = "127.0.0.1:1"
	var badDials, goodDials atomic.Int32
	c := testClient(t, bad+","+good.Addr(), func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Cluster.Selector = firstSelector{}
		cfg.Transport.RetryAttempts = 2
		cfg.Transport.DialTimeout = 30 * time.Millisecond
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == bad {
				badDials.Add(1)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			goodDials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	ctx := context.Background()
	key := []byte("k")
	pinned := c.On(Server{Address: bad})
	err := pinned.Store(ctx, Item{Key: key, Value: []byte("wrong node")})
	isErrorIs(t, err, ErrTransport)
	isErrorIs(t, err, context.DeadlineExceeded)
	equal(t, int32(2), badDials.Load())
	equal(t, int32(0), goodDials.Load())
	equal(t, []Server{{Network: "tcp", Address: bad}}, c.DeadServers())
	var dst GetResult
	noError(t, c.On(Server{Address: good.Addr()}).Get(ctx, key, &dst, GetOpts{}))
	isFalse(t, dst.Found)
}

func TestRoutedGetCanFailOverAfterDialTimeout(t *testing.T) {
	good := startFakeMemcached(t)
	const bad = "127.0.0.1:1"
	c := testClient(t, bad+","+good.Addr(), func(cfg *Config) {
		cfg.Failover = Failover{FailureLimit: 1, Eject: true}
		cfg.Cluster.Selector = firstSelector{}
		cfg.Transport.RetryAttempts = 2
		cfg.Transport.DialTimeout = 30 * time.Millisecond
		cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == bad {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	})
	ctx := context.Background()
	key := []byte("k")
	noError(t, c.On(Server{Address: good.Addr()}).Store(ctx, Item{Key: key, Value: []byte("hit")}))
	var dst GetResult
	noError(t, c.Get(ctx, key, &dst, GetOpts{}))
	isTrue(t, dst.Found)
	equal(t, "hit", string(dst.Value))
	equal(t, []Server{{Network: "tcp", Address: bad}}, c.DeadServers())
}

func TestRoutedStoreStopsOnReselectionError(t *testing.T) {
	storeKey := "k"
	storeValue := "v"
	rejected := errors.New("selector rejected remaining servers")
	for _, tc := range []struct {
		name          string
		pickErr, want error
	}{
		{"selector-error", rejected, rejected},
		{"unknown-server", nil, ErrInvalidAddress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dials atomic.Int32
			c := testClient(t, "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3", func(cfg *Config) {
				cfg.Failover = Failover{FailureLimit: 1, Eject: true}
				cfg.Transport.RetryAttempts = 2
				cfg.Cluster.Selector = selectorFunc(
					func(servers []Server, _ []byte) (Server, error) {
						if len(servers) == 3 {
							return servers[0], nil
						}
						return Server{Address: "127.0.0.1:4"}, tc.pickErr
					},
				)
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
					dials.Add(1)
					return nil, errors.New("node unavailable")
				}
			})
			err := c.Store(
				context.Background(),
				Item{Key: []byte(storeKey), Value: []byte(storeValue)},
			)
			isErrorIs(t, err, tc.want)
			equal(t, int32(1), dials.Load())
		})
	}
}

type fanoutCloseSelector struct {
	client *Client
	bad    string
	good   string
}

func (s *fanoutCloseSelector) PickServers(servers []Server, key []byte) (Server, error) {
	if len(servers) == 2 {
		// The initial snapshot has three members. Reselecting after ejection
		// would call Close from a worker which Close itself needs to join.
		_ = s.client.Close()
		return servers[0], nil
	}
	want := s.bad
	if string(key) == "healthy" {
		want = s.good
	}
	for _, server := range servers {
		if server.Address == want {
			return server, nil
		}
	}
	return Server{}, ErrInvalidAddress
}

func TestFanoutRetryDoesNotReenterSelector(t *testing.T) {
	firstKey := "failed-first"
	secondKey := "failed-second"
	healthyKey := "healthy"
	healthyValue := "hit"
	for _, kind := range []string{"text", "meta", "prepared-meta"} {
		t.Run(kind, func(t *testing.T) {
			good := startFakeMemcached(t)
			const bad, spare = "127.0.0.1:1", "127.0.0.1:2"
			selector := &fanoutCloseSelector{bad: bad, good: good.Addr()}
			var badDials, spareDials atomic.Int32
			c := testClient(t, bad+","+good.Addr()+","+spare, func(cfg *Config) {
				cfg.Failover = Failover{FailureLimit: 1, Eject: true}
				cfg.Cluster.FanoutWorkers = 1
				cfg.Cluster.Selector = selector
				cfg.Transport.RetryAttempts = 2
				cfg.Transport.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
					switch address {
					case bad:
						badDials.Add(1)
						return nil, errors.New("node unavailable")
					case spare:
						spareDials.Add(1)
						return nil, errors.New("unexpected spare dial")
					default:
						return (&net.Dialer{}).DialContext(ctx, network, address)
					}
				}
			})
			selector.client = c
			ctx := context.Background()
			keys := [][]byte{[]byte(firstKey), []byte(secondKey), []byte(healthyKey)}
			noError(
				t,
				c.On(Server{Address: good.Addr()}).
					Store(ctx, Item{Key: keys[2], Value: []byte(healthyValue)}),
			)

			var textDst [3]GetResult
			var metaDst [3]MetaResult
			get := MetaGetValue()
			ops := []MetaOp{
				{Key: keys[0], Get: &get},
				{Key: keys[1], Get: &get},
				{Key: keys[2], Get: &get},
			}
			var run func() error
			switch kind {
			case "text":
				run = func() error { return c.GetMulti(ctx, keys, textDst[:], GetOpts{}) }
			case "meta":
				run = func() error { return c.Meta().Batch(ctx, ops, metaDst[:]) }
			case "prepared-meta":
				batch, err := c.Meta().Prepare(ops, metaDst[:])
				noError(t, err)
				run = func() error {
					defer func() { _ = batch.Close() }()
					return batch.Run(ctx)
				}
			}
			result := make(chan error, 1)
			go func() { result <- run() }()
			select {
			case err := <-result:
				isErrorIs(t, err, ErrTransport)
			case <-time.After(3 * time.Second):
				t.Fatal("fanout retry deadlocked in selector Close")
			}
			equal(t, int32(2), badDials.Load())
			equal(t, int32(0), spareDials.Load())
			if kind == "text" {
				isFalse(t, textDst[0].Found)
				isFalse(t, textDst[1].Found)
				isTrue(t, textDst[2].Found)
				equal(t, []byte(healthyValue), textDst[2].Value)
			} else {
				isFalse(t, metaDst[0].Status == MetaStatusVA)
				isFalse(t, metaDst[1].Status == MetaStatusVA)
				equal(t, MetaStatusVA, metaDst[2].Status)
				equal(t, []byte(healthyValue), metaDst[2].Item.Value)
			}
		})
	}
}
