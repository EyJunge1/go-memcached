package memcached

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"testing"
	"time"
)

type remediationObserver func(OpEvent)

func (f remediationObserver) ObserveOp(_ context.Context, e OpEvent) { f(e) }

func TestAdminStreamObserverCanCloseItsStream(t *testing.T) {
	for _, dump := range []bool{false, true} {
		t.Run(fmt.Sprint(dump), func(t *testing.T) {
			left, right := net.Pipe()
			t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
			observed := make(chan error, 1)
			closeStream := make(chan func(), 1)
			c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
				cfg.AllowAdmin = true
				cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return left, nil }
				cfg.Observer = remediationObserver(func(e OpEvent) {
					if e.Op == OpWatch || e.Op == OpMetadump {
						(<-closeStream)()
						observed <- e.Err
					}
				})
			})
			peerDone := make(chan struct{})
			go func() {
				defer close(peerDone)
				_, _ = bufio.NewReader(right).ReadString('\n')
				if dump {
					_, _ = fmt.Fprint(right, "key=a\r\n")
				} else {
					_, _ = fmt.Fprint(right, "OK\r\n")
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			admin := mustAdminOn(t, c)
			var readTerminal func()
			if dump {
				s := mustMetaDump(ctx, t, admin, "all")
				closeStream <- s.Close
				readTerminal = func() {
					for range s.Entries {
					}
					isErrorIs(t, s.Err(), ErrClosed)
				}
			} else {
				s := mustWatch(ctx, t, admin, WatchFetchers)
				closeStream <- s.Close
				readTerminal = func() {
					for range s.Events {
					}
				}
			}
			awaitLifecycle(t, peerDone)
			noError(t, c.Close())
			isErrorIs(t, awaitLifecycle(t, observed), ErrClosed)
			readTerminal()
		})
	}
}

func TestDumpCancellationReportsIncompleteResult(t *testing.T) {
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.AllowAdmin = true
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) { return left, nil }
	})
	go func() {
		_, _ = bufio.NewReader(right).ReadString('\n')
		_, _ = fmt.Fprint(right, "key=a\r\nkey=b\r\nkey=c\r\n")
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := mustMetaDump(ctx, t, mustAdminOn(t, c), "all")
	equal(t, "a", awaitLifecycle(t, stream.Entries).Fields["key"])
	cancel()
	closed := make(chan struct{})
	go func() { stream.Close(); close(closed) }()
	awaitLifecycle(t, closed)
	isErrorIs(t, stream.Err(), context.Canceled)
}

func TestPeriodicDiscoveryObserverCanCloseClient(t *testing.T) {
	const address = "127.0.0.1:11211"
	observed := make(chan error, 1)
	published := make(chan *Client, 1)
	c := testClient(t, address, func(cfg *Config) {
		cfg.AllowSetServers = true
		cfg.Cluster.ResolverRefresh = time.Hour
		cfg.Cluster.resolver = testRefreshResolver(func(string) ([]*addr, error) {
			return []*addr{newAddr("tcp", address)}, nil
		})
		cfg.Observer = remediationObserver(func(e OpEvent) {
			if e.Op == OpDiscovery {
				observed <- (<-published).Close()
			}
		})
	})
	published <- c
	// Emulate the ticker's joined call without sleeping until its first tick.
	c.refreshWG.Add(1)
	go func() {
		defer c.refreshWG.Done()
		c.refreshMembership(true)
	}()
	noError(t, awaitLifecycle(t, observed))
}

func TestPanickingObserverDoesNotEscapeOperations(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr(), func(cfg *Config) {
		cfg.Observer = remediationObserver(func(OpEvent) { panic("observer") })
	})
	ctx := context.Background()
	key := []byte("k")
	noError(t, c.Store(ctx, Item{Key: key, Value: []byte("v")}))
	var got GetResult
	noError(t, c.Get(ctx, key, &got, GetOpts{}))
	var result GetResult
	noError(t, c.Pipeline().Get(key, &result, GetOpts{}, nil).Run(ctx))
}
