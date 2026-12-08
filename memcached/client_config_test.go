package memcached

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestGetConfigCluster(t *testing.T) {
	ln := mustListen(t, "tcp", "127.0.0.1:0")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(cn net.Conn) {
				defer wg.Done()
				defer func() { _ = cn.Close() }()
				r := bufio.NewReader(cn)
				line, _ := r.ReadString('\n')
				if !strings.HasPrefix(line, "config get cluster") {
					_, _ = io.WriteString(cn, "ERROR\r\n")
					return
				}
				_, _ = io.WriteString(cn, fakeDiscoveryFrame("1\nh|127.0.0.1|11211\n"))
			}(cn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	c := testClient(t, ln.Addr().String(), func(cfg *Config) {
		cfg.Transport.DialTimeout = time.Second
		cfg.Transport.ReadTimeout = time.Second
		cfg.Transport.WriteTimeout = time.Second
	})
	var dst GetConfigResult
	noError(t, c.GetConfig(context.Background(), "cluster", &dst))
	contains(t, string(dst.Body), "CONFIG")
	equal(t, "cluster", dst.Type)
}

func TestGetConfigResponseBoundary(t *testing.T) {
	for _, terminal := range []string{"END\r\n", "CLIENT_ERROR unsupported\r\n"} {
		for _, trailing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/trailing=%t", strings.TrimSpace(terminal), trailing), func(t *testing.T) {
				reply := terminal
				var wantErr error
				if strings.HasPrefix(terminal, "CLIENT_ERROR") {
					wantErr = ErrClientError
				}
				if trailing {
					reply += "VERSION unsolicited\r\n"
					wantErr = ErrMalformedResponse
				}
				addr, dials := startCmdServer(t, func(fields []string) string {
					if fields[0] == "config" {
						return reply
					}
					return "VERSION clean\r\n"
				})
				c := testClient(t, addr)
				ctx := context.Background()
				err := c.GetConfig(ctx, "", new(GetConfigResult))
				isErrorIs(t, err, wantErr)
				if trailing && errors.Is(err, ErrClientError) {
					t.Fatal("framing error retained a keepalive sentinel")
				}
				v, err := doVersion(ctx, c)
				noError(t, err)
				equal(t, "clean", string(v))
				wantDials := int32(1)
				if trailing {
					wantDials++
				}
				equal(t, wantDials, dials.Load())
			})
		}
	}
}
