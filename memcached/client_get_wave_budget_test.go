package memcached

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestGetWaveBudgetPartialResults(t *testing.T) {
	for _, api := range []string{"routed", "pinned", "session"} {
		for _, terminal := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/terminal=%t", api, terminal), func(t *testing.T) {
				seen := make(chan string, 8)
				addr, dials := startCmdServer(t, func(fields []string) string {
					seen <- strings.Join(fields, " ")
					switch fields[1] {
					case "ns:hit":
						return "VALUE ns:hit 4 2\r\nok\r\nEND\r\n"
					case "ns:bad":
						if terminal {
							return "VALUE ns:bad 0 1\r\nx\r\nVALUE unrequested 0 1\r\ny\r\nEND\r\n"
						}
						return "CLIENT_ERROR rejected\r\n"
					default:
						return "END\r\n"
					}
				})
				obs := &recordingObserver{}
				c := testClient(t, addr, func(cfg *Config) {
					cfg.Cluster.Namespace = "ns:"
					cfg.Cluster.MaxWaveOps = 1
					cfg.Observer = obs
				})
				ctx := t.Context()
				get := c.GetMulti
				switch api {
				case "pinned":
					get = c.On(c.Servers()[0]).GetMulti
				case "session":
					s, err := c.Session(ctx, []byte("hit"))
					noError(t, err)
					t.Cleanup(func() { _ = s.Close() })
					get = s.GetMulti
				}
				before := GetResult{Found: true, CAS: 7, Flags: 9, Value: []byte("old")}
				dst := []GetResult{{}, {}, before}
				err := get(ctx, [][]byte{[]byte("hit"), []byte("bad"), []byte("later")}, dst, GetOpts{})
				equal(t, GetResult{Found: true, Flags: 4, Value: []byte("ok")}, dst[0])
				isFalse(t, dst[1].Found)
				hasLen(t, dst[1].Value, 0)
				wantWaves := 3
				if terminal {
					wantWaves = 2
				}
				hasLen(t, seen, wantWaves)
				equal(t, "get ns:hit", <-seen)
				equal(t, "get ns:bad", <-seen)
				if terminal {
					isErrorIs(t, err, ErrMalformedResponse)
					equal(t, before, dst[2])
				} else {
					isErrorIs(t, err, ErrClientError)
					isFalse(t, dst[2].Found)
					hasLen(t, dst[2].Value, 0)
					equal(t, "get ns:later", <-seen)
				}
				hasLen(t, seen, 0)
				equal(t, int32(1), dials.Load())
				if api != "pinned" {
					events := obs.snapshot()
					event := events[len(events)-1]
					equal(t, 3, event.Keys)
					equal(t, 1, event.Hits)
					equal(t, int64(2), event.ResponseBytes)
					if terminal {
						equal(t, 0, event.Misses)
					} else {
						equal(t, 1, event.Misses)
					}
				}
			})
		}
	}
}

func TestGetWaveBudgetCountsWireOptionsAndNamespace(t *testing.T) {
	seen := make(chan int, 4)
	addr, _ := startCmdServer(t, func(fields []string) string {
		seen <- len(strings.Join(fields, " ")) + 2
		return "END\r\n"
	})
	c := testClient(t, addr, func(cfg *Config) { cfg.Cluster.Namespace = "ns:" })
	exp := Exptime(123)
	// Exactly one namespaced key fits with the verb, expiry, extra and CRLF.
	var extra []string
	for remaining := _maxGetRequestBytes - len("gats 123 ns:a\r\n"); remaining > 0; {
		n := min(2048, remaining-1)
		extra = append(extra, strings.Repeat("x", n))
		remaining -= n + 1
	}
	keys := [][]byte{[]byte("a"), []byte("b")}
	dst := make([]GetResult, len(keys))
	opts := GetOpts{ReturnCAS: true, Touch: &exp, Extra: extra}
	noError(t, c.GetMulti(t.Context(), keys, dst, opts))
	hasLen(t, seen, 2)
	equal(t, _maxGetRequestBytes, <-seen)
	equal(t, _maxGetRequestBytes, <-seen)

	// A later key that does not fit invalidates the entire call pre-I/O.
	keys[1] = []byte("bb")
	dst[0] = GetResult{Found: true, Value: []byte("prior")}
	isErrorIs(t, c.GetMulti(t.Context(), keys, dst, opts), ErrInvalidArgument)
	equal(t, "prior", string(dst[0].Value))
	hasLen(t, seen, 0)
}

func TestGetWaveBudgetFanoutKeepsPartialNodeAndPeerResults(t *testing.T) {
	a, _ := startCmdServer(t, func(fields []string) string {
		if fields[1] == "first" {
			return "VALUE first 0 1\r\na\r\nEND\r\n"
		}
		return "SERVER_ERROR test failure\r\n"
	})
	b, _ := startCmdServer(t, func([]string) string { return "END\r\n" })
	obs := &recordingObserver{}
	c := testClient(t, a+","+b, func(cfg *Config) {
		cfg.Observer = obs
		cfg.Cluster.MaxWaveOps = 1
		cfg.Cluster.FanoutWorkers = 2
		cfg.Cluster.Selector = sessionPoolSelectorFunc(func(servers []Server, key []byte) (Server, error) {
			want := a
			if string(key) == "peer" {
				want = b
			}
			for _, server := range servers {
				if server.Address == want {
					return server, nil
				}
			}
			return Server{}, ErrInvalidAddress
		})
	})
	old := GetResult{Found: true, Value: []byte("old")}
	dst := []GetResult{{}, {Found: true, Value: []byte("old")}, {}, old}
	err := c.GetMulti(t.Context(), [][]byte{[]byte("first"), []byte("peer"), []byte("fail"), []byte("skipped")}, dst, GetOpts{})
	isErrorIs(t, err, ErrServerError)
	equal(t, "a", string(dst[0].Value))
	isFalse(t, dst[1].Found)
	isFalse(t, dst[2].Found)
	equal(t, old, dst[3])
	events := obs.snapshot()
	hasLen(t, events, 1)
	equal(t, 1, events[0].Hits)
	equal(t, 1, events[0].Misses)
	equal(t, int64(1), events[0].ResponseBytes)
}

func TestGetWaveBudgetDuplicateOverlapAndCancellation(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelEarly), func(t *testing.T) {
			addr, _ := startCmdServer(t, func([]string) string { return "VALUE k 0 3\r\nnew\r\nEND\r\n" })
			c := testClient(t, addr, func(cfg *Config) { cfg.Cluster.MaxWaveOps = 1 })
			keys := [][]byte{[]byte("k"), []byte("k")}
			backing := []byte("old!")
			dst := []GetResult{{Value: backing[:3]}, {Found: true, Value: backing[1:]}}
			if cancelEarly {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				plan, err := newGetWavePlan("get", 0, false, nil)
				noError(t, err)
				nodes, _ := c.snapshotCluster()
				plan, err = plan.forNode(c, nodes[0], keys)
				noError(t, err)
				err = plan.run(ctx, keys, nil, dst, nil, func(_ *request, resp *response) error {
					*resp.getSlot(0) = GetResult{Found: true, Value: append(resp.getSlot(0).Value, "new"...)}
					cancel()
					return nil
				})
				isErrorIs(t, err, context.Canceled)
				equal(t, "new", string(dst[0].Value))
				equal(t, GetResult{Found: true, Value: []byte("ld!")}, dst[1])
				return
			}
			noError(t, c.GetMulti(t.Context(), keys, dst, GetOpts{}))
			dst[1].Value[0] = 'N'
			equal(t, "new", string(dst[0].Value))
			equal(t, "New", string(dst[1].Value))
		})
	}
}
