package memcached

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBroadcastRetirementDuringCheckout(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"retired", errServerRetired},
		{"canceled", context.Canceled},
		{"closed", ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
			addrs, _ := c.snapshotCluster()
			p, err := c.poolForNode(addrs[0])
			noError(t, err)
			entered, release := make(chan struct{}), make(chan struct{})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			p.createReserved = func(context.Context, func()) (wireConn, bool, error) {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
				return nil, false, errPoolClosed
			}

			done := make(chan error, 1)
			go func() { done <- c.VersionAll(ctx, new([]NodeVersion)) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("broadcast did not begin checkout")
			}
			noError(t, c.SetServers(nil))
			switch tc.want {
			case context.Canceled:
				cancel()
			case ErrClosed:
				noError(t, c.Close())
			}
			close(release)
			select {
			case err := <-done:
				isErrorIs(t, err, tc.want)
				isFalse(t, errors.Is(err, errPoolClosed))
			case <-time.After(5 * time.Second):
				t.Fatal("broadcast did not finish checkout")
			}
		})
	}
}

func TestBroadcastRetirementDuringReply(t *testing.T) {
	for _, cmd := range []string{"stats", "version", "verbosity", "flush_all"} {
		t.Run(cmd, func(t *testing.T) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			retiring, _ := startCmdServer(t, func(fields []string) string {
				if fields[0] != cmd {
					t.Errorf("retiring member received %q, want %q", fields[0], cmd)
				}
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
				return ""
			})
			defer close(release)
			retained, dials := startCmdServer(t, func(fields []string) string {
				if fields[0] != cmd {
					t.Errorf("retained member received %q, want %q", fields[0], cmd)
				}
				switch cmd {
				case "stats":
					return "STAT version retained\r\nEND\r\n"
				case "version":
					return "VERSION retained\r\n"
				default:
					return "OK\r\n"
				}
			})
			c := testClient(t, retiring+","+retained, func(cfg *Config) {
				cfg.AllowSetServers = true
				cfg.AllowAdmin = true
				cfg.AllowFlushAll = true
				cfg.Transport.ReadTimeout = TimeoutNone
			})
			servers := c.Servers()
			admin := mustAdmin(t, c).All()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var stats []NodeStats
			var versions []NodeVersion
			done := make(chan error, 1)
			go func() {
				switch cmd {
				case "stats":
					done <- c.StatsAll(ctx, &stats)
				case "version":
					done <- c.VersionAll(ctx, &versions)
				case "verbosity":
					done <- admin.SetVerbosity(ctx, 1, AdminOpts{})
				case "flush_all":
					done <- admin.FlushAll(ctx, FlushAllOpts{})
				}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("broadcast did not send to retiring member")
			}
			noError(t, c.SetServers(servers[1:]))
			select {
			case err := <-done:
				isErrorIs(t, err, errServerRetired)
				isFalse(t, errors.Is(err, ErrTransport))
			case <-ctx.Done():
				t.Fatal("retirement did not interrupt the broadcast")
			}

			equal(t, int32(1), dials.Load())
			switch cmd {
			case "stats":
				hasLen(t, stats, 1)
				equal(t, retained, stats[0].Server.Address)
				v, ok := lookupStat(stats[0].Stats, "version")
				isTrue(t, ok)
				equal(t, "retained", v)
			case "version":
				hasLen(t, versions, 1)
				equal(t, retained, versions[0].Server.Address)
				equal(t, "retained", string(versions[0].Version))
			}
		})
	}
}

func TestBroadcastRetirementPreservesNonTransportOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"success", nil},
		{"server reply", ErrServerError},
		{"raw semantic error", errors.New("raw semantic error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := startFakeMemcached(t)
			c := testClient(t, srv.Addr(), func(cfg *Config) { cfg.AllowSetServers = true })
			addrs, _ := c.snapshotCluster()
			got := c.broadcastOne(
				t.Context(),
				addrs[0],
				func(context.Context, *addr, *connHolder) error {
					noError(t, c.SetServers(nil))
					return tc.want
				},
			)
			if got != tc.want {
				t.Fatalf("broadcastOne = %v, want %v", got, tc.want)
			}
		})
	}
}
