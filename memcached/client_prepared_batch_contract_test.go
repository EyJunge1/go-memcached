package memcached

import (
	"bytes"
	"context"
	"testing"
)

func TestTextPreparedValuesLocalRejection(t *testing.T) {
	oldValue := []byte("old")
	replacement := []byte("12")
	initialValue := []byte("2")
	tooLarge := [][]byte{[]byte("12345")}
	key := []byte("counter")
	for _, mode := range []string{"batch", "session"} {
		t.Run(mode, func(t *testing.T) {
			c := testClient(
				t,
				startFakeMemcached(t).Addr(),
				func(cfg *Config) { cfg.MaxValueBytes = 4 },
			)
			ctx := t.Context()
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			var got GetResult
			var counter uint64
			var stored, read, incremented PipelineResult
			b, err := c.Pipeline().
				Store(Item{Key: key, Value: initialValue}, &stored).
				Get(key, &got, GetOpts{}, &read).
				Incr(key, 1, &counter, ArithmeticOpts{}, &incremented).
				Prepare()
			noError(t, err)
			t.Cleanup(func() { noError(t, b.Close()) })
			run := b.RunValues
			if mode == "session" {
				s, err := c.Session(ctx, key)
				noError(t, err)
				t.Cleanup(func() { noError(t, s.Close()) })
				run = func(ctx context.Context, values [][]byte) error { return s.RunPreparedValues(ctx, b, values) }
			}

			results := []*PipelineResult{&stored, &read, &incremented}
			for _, tc := range []struct {
				name   string
				ctx    context.Context
				values [][]byte
				want   error
			}{
				{"canceled-before-count-check", canceled, nil, context.Canceled},
				{"canceled-before-size-check", canceled, tooLarge, context.Canceled},
				{"invalid-count", ctx, nil, ErrInvalidArgument},
				{"invalid-size", ctx, tooLarge, ErrInvalidValue},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got = GetResult{Found: true, Flags: 7, CAS: 9, Value: bytes.Clone(oldValue)}
					counter = 41
					for _, result := range results {
						*result = PipelineResult{State: PipelineStateDone, Err: ErrExists}
					}
					isErrorIs(t, run(tc.ctx, tc.values), tc.want)
					equal(t, GetResult{Found: true, Flags: 7, CAS: 9, Value: oldValue}, got)
					equal(t, uint64(41), counter)
					for _, result := range results {
						equal(t, PipelineStateNotExecuted, result.State)
						isErrorIs(t, result.Err, tc.want)
					}
				})
			}

			noError(t, run(ctx, [][]byte{replacement}))
			isTrue(t, got.Found)
			equal(t, "12", string(got.Value))
			equal(t, uint64(13), counter)
			for _, result := range results {
				equal(t, PipelineResult{State: PipelineStateDone}, *result)
			}
		})
	}
}

func TestTextPreparedArithmeticPublishesOnlyOnSuccess(t *testing.T) {
	const afterDecrement, atZero = 2, 0
	one := []byte("1")
	three := []byte("3")
	key := []byte("counter")
	for _, mode := range []struct {
		name                     string
		prepared, pinned, values bool
	}{
		{name: "direct"},
		{name: "session-direct", pinned: true},
		{name: "batch", prepared: true},
		{name: "batch-values", prepared: true, values: true},
		{name: "session-batch", prepared: true, pinned: true},
		{name: "session-batch-values", prepared: true, pinned: true, values: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			c := testClient(t, startFakeMemcached(t).Addr())
			ctx := t.Context()
			store, deleteKey, decr := c.Store, c.Delete, c.Decr
			var s *Session
			if mode.pinned {
				var err error
				s, err = c.Session(ctx, key)
				noError(t, err)
				t.Cleanup(func() { noError(t, s.Close()) })
				store, deleteKey, decr = s.Store, s.Delete, s.Decr
			}
			var got uint64 = 41
			var result PipelineResult
			run := func() error { return decr(ctx, key, 1, &got, ArithmeticOpts{}) }
			if mode.prepared {
				b, err := c.Pipeline().Decr(key, 1, &got, ArithmeticOpts{}, &result).Prepare()
				noError(t, err)
				t.Cleanup(func() { noError(t, b.Close()) })
				run = func() error {
					switch {
					case mode.pinned && mode.values:
						return s.RunPreparedValues(ctx, b, nil)
					case mode.pinned:
						return s.RunPrepared(ctx, b)
					case mode.values:
						return b.RunValues(ctx, nil)
					default:
						return b.Run(ctx)
					}
				}
			}
			checkReply := func(wantErr error, wantValue uint64) {
				t.Helper()
				err := run()
				if wantErr == nil {
					noError(t, err)
				} else {
					isErrorIs(t, err, wantErr)
				}
				equal(t, wantValue, got)
				if mode.prepared {
					equal(t, PipelineStateDone, result.State)
					if wantErr == nil {
						noError(t, result.Err)
					} else {
						isErrorIs(t, result.Err, wantErr)
					}
				}
			}

			checkReply(ErrNotFound, 41)
			noError(t, store(ctx, Item{Key: key, Value: three}))
			checkReply(nil, afterDecrement)
			noError(t, deleteKey(ctx, key, MutateOpts{}))
			checkReply(ErrNotFound, afterDecrement)
			noError(t, store(ctx, Item{Key: key, Value: one}))
			checkReply(nil, atZero)
		})
	}
}

func TestSessionRunPreCancelRetainsQueuedErrors(t *testing.T) {
	c := testClient(t, startFakeMemcached(t).Addr())
	key := []byte("counter")
	s, err := c.Session(t.Context(), key)
	noError(t, err)
	t.Cleanup(func() { noError(t, s.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var invalid, pending PipelineResult
	var counter uint64 = 41
	p := c.Pipeline().Delete([]byte("bad key"), MutateOpts{}, &invalid).
		Incr(key, 1, &counter, ArithmeticOpts{}, &pending)

	err = s.Run(ctx, p)
	isErrorIs(t, err, context.Canceled)
	isErrorIs(t, err, ErrInvalidKey)
	equal(t, PipelineStateInvalid, invalid.State)
	isErrorIs(t, invalid.Err, ErrInvalidKey)
	equal(t, PipelineStateNotExecuted, pending.State)
	isErrorIs(t, pending.Err, context.Canceled)
	equal(t, uint64(41), counter)
	noError(t, s.Run(t.Context(), p)) // The canceled run consumed the queue.
}
