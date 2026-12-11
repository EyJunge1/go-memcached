package memcached

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdminBroadcastPreflight(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowSetServers = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("unexpected dial")
		}
	})
	all := mustAdmin(t, c).All()
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	check := func(ctx context.Context, want error) {
		t.Helper()
		for _, quiet := range []bool{false, true} {
			opts := AdminOpts{NoReply: quiet}
			if err := all.Verbosity(ctx, 1, opts); !errors.Is(err, want) {
				t.Errorf("Verbosity(NoReply: %t) = %v, want %v", quiet, err, want)
			}
			if err := all.CacheMemLimit(ctx, 64, opts); !errors.Is(err, want) {
				t.Errorf("CacheMemLimit(NoReply: %t) = %v, want %v", quiet, err, want)
			}
		}
	}

	check(canceled, context.Canceled)
	noError(t, c.SetServers(nil))
	check(ctx, ErrInvalidAddress)
	check(canceled, context.Canceled)
	noError(t, c.Close())
	check(ctx, ErrClosed)
	check(canceled, ErrClosed)
	equal(t, int32(0), dials.Load())
}

func TestFlushAllOnRejectsStaggerBeforeDial(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.AllowFlushAll = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("unexpected dial")
		}
	})
	on := mustAdminOn(t, c)
	for _, quiet := range []bool{false, true} {
		isErrorIs(t, on.FlushAll(t.Context(), FlushAllOpts{Stagger: time.Second, NoReply: quiet}), ErrInvalidArgument)
	}
	equal(t, int32(0), dials.Load())
}

func TestBroadcastCheckoutErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cause     error
		transport bool
	}{
		{name: "I/O", cause: errors.New("checkout I/O failure"), transport: true},
		{name: "pool closed", cause: errPoolClosed},
		{name: "invalid address", cause: ErrInvalidAddress},
		{name: "canceled", cause: context.Canceled},
		{name: "deadline", cause: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.AllowAdmin = true
				cfg.AllowFlushAll = true
			})
			addrs, _ := c.snapshotCluster()
			p, err := c.poolForNode(addrs[0])
			noError(t, err)
			// Inject a failure at checkout, after the dial path's own classification.
			p.createReserved = func(context.Context, func()) (wireConn, bool, error) {
				return nil, false, tc.cause
			}

			ctx := t.Context()
			for _, op := range []struct {
				name string
				call func() error
			}{
				{"VersionAll", func() error { return c.VersionAll(ctx, new([]NodeVersion)) }},
				{"FlushAll", func() error { return mustAdminOn(t, c).FlushAll(ctx, FlushAllOpts{}) }},
			} {
				err := op.call()
				if !errors.Is(err, tc.cause) || errors.Is(err, ErrTransport) != tc.transport {
					t.Errorf("%s = %v, want cause %v with ErrTransport = %t", op.name, err, tc.cause, tc.transport)
				}
			}
		})
	}
}
