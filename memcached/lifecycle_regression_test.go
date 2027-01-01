package memcached

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestLifecycleTLSAbortDoesNotWaitForCloseNotify(t *testing.T) {
	for _, closeClient := range []bool{false, true} {
		name := "closeSilent"
		if closeClient {
			name = "Client.Close"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				raw, peer := net.Pipe()
				defer func() { _ = raw.Close(); _ = peer.Close() }()
				cert, key := mustTestTLSCert(t)
				roots := x509.NewCertPool()
				roots.AddCert(cert)
				server := tls.Server(peer, &tls.Config{
					Certificates: []tls.Certificate{
						{Certificate: [][]byte{cert.Raw}, PrivateKey: key},
					},
					MinVersion:             tls.VersionTLS13,
					SessionTicketsDisabled: true,
				})
				handshake := make(chan error, 1)
				go func() { handshake <- server.Handshake() }()
				c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
					cfg.Transport.TLS = &tls.Config{RootCAs: roots}
					cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return raw, nil }
				})
				defer func() { noError(t, c.Close()) }()
				nodes, _ := c.snapshotCluster()
				cn, err := c.getConn(context.Background(), nodes[0])
				noError(t, err)
				noError(t, <-handshake)
				defer func() { noError(t, cn.release()) }()

				// With the peer not reading, sending close_notify advances virtual time.
				now := time.Now()
				if closeClient {
					noError(t, c.Close())
				} else {
					noError(t, cn.closeSilent())
				}
				equal(t, now, time.Now())
				_, err = peer.Read(make([]byte, 1))
				isErrorIs(t, err, io.EOF)
			})
		})
	}
}

func TestLifecycleDiscoveryTLSAbortDoesNotWaitForCloseNotify(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, peer := net.Pipe()
		defer func() { _ = raw.Close(); _ = peer.Close() }()
		cert, key := mustTestTLSCert(t)
		roots := x509.NewCertPool()
		roots.AddCert(cert)
		server := tls.Server(peer, &tls.Config{
			Certificates: []tls.Certificate{
				{Certificate: [][]byte{cert.Raw}, PrivateKey: key},
			},
			MinVersion:             tls.VersionTLS13,
			SessionTicketsDisabled: true,
		})
		client := tls.Client(
			raw,
			&tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12},
		)
		handshake := make(chan error, 1)
		go func() { handshake <- server.Handshake() }()
		noError(t, client.Handshake())
		noError(t, <-handshake)

		r := newAutoDiscoveryResolver("127.0.0.1:11211", &runtime{})
		r.conn = client
		now := time.Now()
		r.closeConn()
		equal(t, now, time.Now())
		_, err := peer.Read(make([]byte, 1))
		isErrorIs(t, err, io.EOF)
	})
}

func TestLifecyclePendingDialBudgetSurvivesEndpointReaddition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const endpoint = "127.0.0.1:11211"
		late, latePeer := net.Pipe()
		fresh, freshPeer := net.Pipe()
		defer func() { _ = late.Close(); _ = latePeer.Close(); _ = fresh.Close(); _ = freshPeer.Close() }()
		started, unblock := make(chan struct{}), make(chan struct{})
		var dials atomic.Int32
		c := testClient(t, endpoint, func(cfg *Config) {
			cfg.AllowSetServers = true
			cfg.Pool.MaxOpen = 1
			cfg.Transport.DialTimeout = TimeoutNone
			cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
				if dials.Add(1) == 1 {
					close(started)
					<-unblock // deliberately ignores cancellation
					return late, nil
				}
				return fresh, nil
			}
		})
		defer func() { noError(t, c.Close()) }()
		defer func() {
			select {
			case <-unblock:
			default:
				close(unblock)
			}
		}()
		servers := c.Servers()
		nodes, _ := c.snapshotCluster()
		first, err := c.poolForNode(nodes[0])
		noError(t, err)
		done := make(chan error, 1)
		go func() {
			_, err := first.get(context.Background())
			done <- err
		}()
		<-started

		for range 3 {
			noError(t, c.SetServers(nil))
			noError(t, c.SetServers(servers))
			nodes, _ = c.snapshotCluster()
			p, err := c.poolForNode(nodes[0])
			noError(t, err)
			if p == first {
				t.Fatal("expected a new pool generation")
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			cn, err := p.get(ctx)
			cancel()
			if cn != nil {
				_ = cn.release()
			}
			isErrorIs(t, err, context.DeadlineExceeded)
			equal(t, int32(1), dials.Load())
			equal(t, 0, p.stats().TotalConns)
		}
		isErrorIs(t, <-done, errPoolClosed)
		equal(t, 1, first.stats().TotalConns)

		go func() {
			cn, err := c.getConn(context.Background(), nodes[0])
			if err == nil {
				err = cn.release()
			}
			done <- err
		}()
		synctest.Wait()
		equal(t, int32(1), dials.Load())
		close(unblock)
		noError(t, <-done)
		synctest.Wait()
		equal(t, 0, first.stats().TotalConns)
		_, err = latePeer.Read(make([]byte, 1))
		isErrorIs(t, err, io.EOF)
		equal(t, int32(2), dials.Load())
	})
}

func TestLifecycleClassicMinIdleRetriesWithoutEvictions(t *testing.T) {
	for _, keepIdle := range []bool{false, true} {
		name := "empty_without_age_limits"
		if keepIdle {
			name = "short_with_unexpired_idle"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var maxIdleTime time.Duration
				initialIdle := 0
				if keepIdle {
					maxIdleTime = time.Hour
					initialIdle = 1
				}
				var dials atomic.Int32
				transient := errors.New("transient dial failure")
				const poolLimit = 2
				p := newConnPool(
					poolLimit,
					poolLimit,
					_noConnLifetime,
					maxIdleTime,
					func(context.Context) (wireConn, error) {
						n := dials.Add(1)
						if n == 1 || (n == 2 && !keepIdle) || n == 3 {
							return nil, transient
						}
						return newMockConn(), nil
					},
				)
				defer p.closePool()
				p.minIdle = initialIdle + 1
				ctx := context.Background()
				p.warmOnCheckout(ctx)
				cn, err := p.get(ctx)
				if keepIdle {
					noError(t, err)
					noError(t, p.put(cn))
				} else {
					isErrorIs(t, err, transient)
				}

				time.Sleep(time.Second - time.Nanosecond)
				synctest.Wait()
				equal(t, int32(2), dials.Load())
				equal(t, initialIdle, p.stats().IdleConns)
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				equal(t, int32(3), dials.Load()) // first periodic retry also fails
				p.scheduleMinIdle()              // another trigger does not bypass the cooldown
				time.Sleep(time.Second - time.Nanosecond)
				synctest.Wait()
				equal(t, int32(3), dials.Load())
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				equal(t, int32(4), dials.Load())
				stats := p.stats()
				equal(t, p.minIdle, stats.IdleConns)
				equal(t, p.minIdle, stats.TotalConns)
				equal(t, int64(0), stats.closedIdleAge)
			})
		})
	}
}
