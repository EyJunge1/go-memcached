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
			if err := all.SetVerbosity(ctx, 1, opts); !errors.Is(err, want) {
				t.Errorf("SetVerbosity(NoReply: %t) = %v, want %v", quiet, err, want)
			}
			if err := all.SetCacheMemLimit(ctx, 64, opts); !errors.Is(err, want) {
				t.Errorf("SetCacheMemLimit(NoReply: %t) = %v, want %v", quiet, err, want)
			}
		}
	}

	for _, quiet := range []bool{false, true} {
		opts := AdminOpts{NoReply: quiet, Extra: []string{"bad\r\ntoken"}}
		isErrorIs(t, all.SetVerbosity(ctx, 1, opts), ErrInvalidArgument)
		isErrorIs(t, all.SetCacheMemLimit(ctx, 64, opts), ErrInvalidArgument)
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

func TestAdminCommandPreflightPrecedence(t *testing.T) {
	var dials atomic.Int32
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("unexpected dial")
		}
	})
	admin := mustAdmin(t, c)
	on, all := admin.On(mustServers(t, c, 1)[0]), admin.All()
	missing := admin.On(Server{})
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	expired, stop := context.WithDeadline(ctx, time.Time{})
	defer stop()

	type target interface {
		SetVerbosity(context.Context, int, AdminOpts) error
		SetCacheMemLimit(context.Context, uint32, AdminOpts) error
		FlushAll(context.Context, FlushAllOpts) error
	}
	check := func(ctx context.Context, want error, targets ...target) {
		t.Helper()
		for _, h := range targets {
			for _, quiet := range []bool{false, true} {
				opts := AdminOpts{NoReply: quiet, Extra: []string{"bad token"}}
				isErrorIs(t, h.SetVerbosity(ctx, -1, AdminOpts{NoReply: quiet}), want)
				isErrorIs(t, h.SetVerbosity(ctx, 1, opts), want)
				isErrorIs(t, h.SetCacheMemLimit(ctx, 0, opts), want)
				isErrorIs(
					t,
					h.FlushAll(ctx, FlushAllOpts{NoReply: quiet, After: -time.Second}),
					want,
				)
				isErrorIs(
					t,
					h.FlushAll(ctx, FlushAllOpts{NoReply: quiet, Extra: opts.Extra}),
					want,
				)
			}
		}
	}
	check(ctx, ErrInvalidArgument, on, all)
	check(canceled, context.Canceled, on, all)
	check(expired, context.DeadlineExceeded, on, all)
	check(
		canceled,
		ErrClosed,
		(*AdminNode)(nil),
		(*AdminBroadcast)(nil),
		&AdminNode{},
		&AdminBroadcast{},
	)
	for _, quiet := range []bool{false, true} {
		opts := AdminOpts{NoReply: quiet, Extra: []string{"bad token"}}
		isErrorIs(t, missing.SetVerbosity(canceled, -1, opts), ErrAdminTargetRequired)
		isErrorIs(t, missing.SetCacheMemLimit(canceled, 0, opts), ErrAdminTargetRequired)
	}
	isErrorIs(t, missing.Shutdown(canceled, 0), ErrAdminTargetRequired)
	isErrorIs(t, missing.RefreshCerts(canceled), ErrAdminTargetRequired)
	isErrorIs(t, on.Shutdown(canceled, 0), context.Canceled)
	isErrorIs(t, on.RefreshCerts(canceled), context.Canceled)
	isErrorIs(t, all.FlushAll(ctx, FlushAllOpts{}), ErrFlushAllNotAllowed)
	isErrorIs(t, all.FlushAll(canceled, FlushAllOpts{}), context.Canceled)
	noError(t, c.Close())
	check(canceled, ErrClosed, on, all)
	isErrorIs(t, on.Shutdown(canceled, 0), ErrClosed)
	isErrorIs(t, on.RefreshCerts(canceled), ErrClosed)
	equal(t, int32(0), dials.Load())
}

func TestAdminClosedTakesPrecedenceOverDisabled(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211")
	_, err := c.Admin()
	isErrorIs(t, err, ErrAdminNotEnabled)
	noError(t, c.Close())
	for _, c := range []*Client{nil, {}, c} {
		a, err := c.Admin()
		isErrorIs(t, err, ErrClosed)
		if a != nil {
			t.Fatalf("Admin returned a handle on ErrClosed: %v", a)
		}
	}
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
		isErrorIs(
			t,
			on.FlushAll(t.Context(), FlushAllOpts{Stagger: time.Second, NoReply: quiet}),
			ErrInvalidArgument,
		)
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
					t.Errorf(
						"%s = %v, want cause %v with ErrTransport = %t",
						op.name,
						err,
						tc.cause,
						tc.transport,
					)
				}
			}
		})
	}
}
