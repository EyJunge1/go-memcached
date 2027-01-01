package memcached

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestMetaBatchObservationRoutedAndPreparedFreshResults(t *testing.T) {
	stale := []byte("stale")
	ops := []MetaOp{
		{
			Key: []byte("value"),
			Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}, Opaque: []byte("v")},
		},
		{Key: []byte("metadata"), Get: &MetaGetOpts{Opaque: []byte("h")}},
		{
			Key: []byte("missing"),
			Get: &MetaGetOpts{Return: MetaGetReturn{Value: true}, Opaque: []byte("m")},
		},
		{Key: []byte("delete"), Delete: &MetaDeleteOpts{Opaque: []byte("d")}},
	}
	for _, mode := range []string{"routed", "prepared"} {
		for _, tc := range []struct {
			name, barrier string
			wantErr       error
			hits, misses  int
			bytes         int64
		}{
			{"complete", "MN\r\n", nil, 2, 1, 3},
			{"partial", "SERVER_ERROR test fault\r\n", ErrServerError, 2, 0, 3},
			{"malformed", "MN unexpected\r\n", ErrMalformedResponse, 0, 0, 0},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				addr, _ := startCmdServer(t, func(fields []string) string {
					if fields[0] == "mn" {
						return tc.barrier
					}
					switch fields[1] {
					case "value":
						return "VA 3 Ov\r\nabc\r\n"
					case "metadata":
						return "HD Oh\r\n"
					case "delete":
						return "HD Od\r\n"
					default:
						return ""
					}
				})
				obs := &recordingObserver{}
				c := testClient(t, addr, func(cfg *Config) { cfg.Observer = obs })
				dst := make([]MetaResult, len(ops))
				for i := range dst {
					dst[i] = MetaResult{
						Status: MetaStatusVA,
						Item:   MetaItem{Value: bytes.Clone(stale)},
					}
				}
				m := c.Meta()
				run := func(ctx context.Context) error { return m.Batch(ctx, ops, dst) }
				if mode == "prepared" {
					b, err := m.Prepare(ops, dst)
					noError(t, err)
					t.Cleanup(func() { noError(t, b.Close()) })
					run = b.Run
				}

				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				isErrorIs(t, run(ctx), context.Canceled)
				equal(t, MetaStatusVA, dst[0].Status)
				before := time.Now()
				err := run(t.Context())
				after := time.Now()
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("batch error=%v, want %v", err, tc.wantErr)
				}
				events := obs.snapshot()
				hasLen(t, events, 2)
				if e := events[0]; !errors.Is(e.Err, context.Canceled) || e.Hits != 0 ||
					e.Misses != 0 ||
					e.ResponseBytes != 0 {
					t.Fatalf("canceled batch event: %+v", e)
				}
				if e := events[1]; e.Op != OpMetaBatch || e.Keys != len(ops) || e.Err != err ||
					e.Hits != tc.hits || e.Misses != tc.misses || e.ResponseBytes != tc.bytes ||
					e.StartTime.Before(before) || e.StartTime.Add(e.Duration).After(after) {
					t.Fatalf("batch event: %+v", e)
				}
			})
		}
	}
}

func TestTextGetObservedStartTimeEnclosesAttempt(t *testing.T) {
	srv := startFakeMemcached(t)
	obs := &recordingObserver{}
	c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.Observer = obs })
	var dst GetResult
	before := time.Now()
	noError(t, c.Get(t.Context(), []byte("missing"), &dst, GetOpts{}))
	after := time.Now()

	events := obs.snapshot()
	hasLen(t, events, 1)
	e := events[0]
	hasLen(t, e.Attempts, 1)
	a := e.Attempts[0]
	end := e.StartTime.Add(e.Duration)
	if e.StartTime.Before(before) || a.StartTime.Before(e.StartTime) ||
		a.StartTime.Add(a.Duration).After(end) ||
		end.After(after) {
		t.Fatalf("start/end timestamps are out of order: event=%+v attempt=%+v", e, a)
	}
}

func TestSessionPreparedRouteRefreshUsesCallerContext(t *testing.T) {
	a, b := startFakeMemcached(t), startFakeMemcached(t)
	var onPick func()
	c := testClient(t, a.Addr()+","+b.Addr(), func(cfg *Config) {
		cfg.Cluster.Selector = sessionPoolSelectorFunc(
			func(servers []Server, _ []byte) (Server, error) {
				if onPick != nil {
					onPick()
				}
				return servers[0], nil
			},
		)
	})
	key := []byte("session-key")
	s, err := c.Session(t.Context(), key)
	noError(t, err)
	t.Cleanup(func() { noError(t, s.Close()) })

	var result PipelineResult
	batch, err := c.Pipeline().Store(Item{Key: key, Value: []byte("value")}, &result).
		Store(Item{Key: []byte("second-key"), Value: []byte("second")}, nil).Prepare()
	noError(t, err)
	t.Cleanup(func() { noError(t, batch.Close()) })
	c.healthVersion.Add(1)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	picks := 0
	onPick = func() {
		picks++
		cancel()
	}
	isErrorIs(t, s.RunPrepared(ctx, batch), context.Canceled)
	equal(t, 1, picks)
	equal(t, PipelineStateNotExecuted, result.State)
	isErrorIs(t, result.Err, context.Canceled)

	onPick = nil
	noError(t, s.RunPrepared(t.Context(), batch))
	equal(t, PipelineStateDone, result.State)
}
