package memcached

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestObserverMetaGetOutcomes(t *testing.T) {
	addr, _ := startCmdServer(t, func(fields []string) string {
		if fields[0] == "mn" {
			return "MN\r\n"
		}
		switch fields[1] {
		case "value":
			return "VA 3\r\nabc\r\n"
		case "empty":
			return "VA 0\r\n\r\n"
		case "metadata":
			return "HD\r\n"
		case "loud-miss":
			return "NF\r\n"
		case "quiet-miss":
			return ""
		default:
			return "SERVER_ERROR test fault\r\n"
		}
	})
	obs := &recordingObserver{}
	c := testClient(t, addr, func(cfg *Config) { cfg.Observer = obs })
	getters := []struct {
		name string
		get  func(context.Context, []byte, *MetaResult, MetaGetOpts) error
	}{
		{"routed", c.Meta().Get},
		{"pinned", c.On(mustServers(t, c, 1)[0]).Meta().Get},
	}
	stale := []byte("stale")
	for _, getter := range getters {
		t.Run(getter.name, func(t *testing.T) {
			dst := MetaResult{Status: MetaStatusVA, Item: MetaItem{Value: bytes.Clone(stale)}}
			for _, tt := range []struct {
				key          string
				value, quiet bool
				hits, misses int
				bytes        int64
				err          error
			}{
				{"value", true, false, 1, 0, 3, nil},
				{"metadata", false, false, 1, 0, 0, nil},
				{"empty", true, false, 1, 0, 0, nil},
				{"loud-miss", true, false, 0, 1, 0, nil},
				{"quiet-miss", true, true, 0, 1, 0, nil},
				{"fault", true, false, 0, 0, 0, ErrServerError},
			} {
				before := len(obs.snapshot())
				err := getter.get(
					t.Context(),
					[]byte(tt.key),
					&dst,
					MetaGetOpts{
						Return: MetaGetReturn{Value: tt.value, NoValue: !tt.value},
						Quiet:  tt.quiet,
					},
				)
				events := obs.snapshot()[before:]
				hasLen(t, events, 1)
				e := events[0]
				wrongOp := e.Op != OpMetaGet || e.Server.Address != addr
				if !errors.Is(err, tt.err) || e.Err != err || wrongOp ||
					e.Hits != tt.hits ||
					e.Misses != tt.misses ||
					e.ResponseBytes != tt.bytes ||
					e.RequestBytes == 0 {
					t.Fatalf("%s: err=%v event=%+v", tt.key, err, e)
				}
				hasLen(t, e.Attempts, 1)
			}
		})
	}
}

func TestObserverPinnedMetaBatchCountsFreshSlots(t *testing.T) {
	stale := []byte("stale")
	ops := []MetaOp{
		{
			Key: []byte("value"),
			Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}, Opaque: []byte("1")},
		},
		{Key: []byte("metadata"), Get: &MetaGetOpts{Opaque: []byte("2")}},
		{
			Key: []byte("miss"),
			Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}, Opaque: []byte("3")},
		},
		{Key: []byte("delete"), Delete: &MetaDeleteOpts{Opaque: []byte("4")}},
	}

	for _, tt := range []struct {
		name, barrier string
		err           error
		hits, misses  int
		bytes         int64
	}{
		{"complete", "MN\r\n", nil, 2, 1, 3},
		{"partial", "SERVER_ERROR test fault\r\n", ErrServerError, 2, 0, 3},
		{"malformed", "MN unexpected\r\n", ErrMalformedResponse, 0, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			addr, _ := startCmdServer(t, func(fields []string) string {
				switch fields[0] {
				case "mn":
					return tt.barrier
				case "md":
					return "HD O4\r\n"
				}
				switch fields[1] {
				case "value":
					return "VA 3 O1\r\nabc\r\n"
				case "metadata":
					return "HD O2\r\n"
				default:
					return ""
				}
			})
			obs := &recordingObserver{}
			c := testClient(t, addr, func(cfg *Config) { cfg.Observer = obs })
			m := c.On(c.Servers()[0]).Meta()
			dst := make([]MetaResult, len(ops))
			for i := range dst {
				dst[i] = MetaResult{
					Status: MetaStatusVA,
					Item:   MetaItem{Value: bytes.Clone(stale)},
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			isErrorIs(t, m.Batch(ctx, ops, dst), context.Canceled)
			equal(t, MetaStatusVA, dst[0].Status)
			err := m.Batch(t.Context(), ops, dst)
			if !errors.Is(err, tt.err) {
				t.Fatalf("batch error=%v, want %v", err, tt.err)
			}
			events := obs.snapshot()
			hasLen(t, events, 2)
			if e := events[0]; e.Hits != 0 || e.Misses != 0 || e.ResponseBytes != 0 {
				t.Fatalf("preflight counted stale slots: %+v", e)
			}
			if e := events[1]; e.Op != OpMetaBatch || e.Keys != len(ops) ||
				e.Server.Address != addr ||
				e.Hits != tt.hits ||
				e.Misses != tt.misses ||
				e.ResponseBytes != tt.bytes {
				t.Fatalf("batch event: %+v", e)
			}
		})
	}
}

func TestObserverRetryAttemptStartTimes(t *testing.T) {
	missingKey := []byte("missing")
	for _, op := range []string{OpMetaGet, OpVersion} {
		t.Run(op, func(t *testing.T) {
			srv := startFakeMemcached(t)
			obs := &recordingObserver{}
			var dials []time.Time
			c := testClient(t, srv.Addr(), func(cfg *Config) {
				cfg.Observer = obs
				cfg.Transport.MaxAttempts = 2
				cfg.Transport.RetryBackoff = 10 * time.Millisecond
				cfg.Transport.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
					dials = append(dials, time.Now())
					if len(dials) == 1 {
						return nil, errors.New("test dial failure")
					}
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				}
			})
			if op == OpVersion {
				var version []byte
				noError(t, c.Version(t.Context(), &version))
			} else {
				var dst MetaResult
				noError(t, c.Meta().Get(t.Context(), missingKey, &dst, MetaGetOpts{}))
			}
			events := obs.snapshot()
			hasLen(t, events, 1)
			e := events[0]
			hasLen(t, e.Attempts, 2)
			hasLen(t, dials, 2)
			prevEnd := e.StartTime
			for i, a := range e.Attempts {
				end := a.StartTime.Add(a.Duration)
				if e.StartTime.IsZero() || a.StartTime.Before(prevEnd) ||
					a.StartTime.After(dials[i]) ||
					end.Before(dials[i]) ||
					end.After(e.StartTime.Add(e.Duration)) {
					t.Fatalf("attempt %d = %+v, dial=%v, parent=%+v", i, a, dials[i], e)
				}
				prevEnd = end
			}
		})
	}
}
