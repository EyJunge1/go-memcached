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

func TestGetConfigRejectsUDPBeforeDial(t *testing.T) {
	c := testClient(t, "udp://127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			t.Error("GetConfig dialed a UDP server")
			return nil, ErrTransport
		}
	})
	dst := GetConfigResult{Type: "previous", Body: []byte("previous")}
	isErrorIs(t, c.GetConfig(t.Context(), "", &dst), ErrNotSupported)
	equal(t, "previous", dst.Type)
	equal(t, "previous", string(dst.Body))
}

func TestGetConfigCluster(t *testing.T) {
	ln := mustListen(t, _clientTestTCPNetwork, "127.0.0.1:0")
	var wg sync.WaitGroup
	wg.Go(func() {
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
	})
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
	equal(
		t,
		strings.TrimSuffix(fakeDiscoveryFrame("1\nh|127.0.0.1|11211\n"), "END\r\n"),
		string(dst.Body),
	)
	equal(t, "cluster", dst.Type)
}

func TestGetConfigResponseBoundary(t *testing.T) {
	for name, terminal := range map[string]string{
		"missing": "END\r\n",
		"fault":   "CLIENT_ERROR unsupported\r\n",
		"config":  fakeDiscoveryFrame("1\nh|127.0.0.1|11211\n"),
	} {
		for _, trailing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/trailing=%t", name, trailing), func(t *testing.T) {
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
				err := c.GetConfig(ctx, "", &GetConfigResult{})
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

func TestGetConfigResponseLimit(t *testing.T) {
	previous := "previous"
	const overhead = len("CONFIG cluster 0 123456\r\n\r\nEND\r\n")
	n := _configGetResponseLimit - overhead
	frame := fakeDiscoveryFrame(strings.Repeat("x", n))
	equal(t, _configGetResponseLimit, len(frame))

	for _, tc := range []struct {
		name, reply string
		wantErr     error
		wantDials   int32
	}{
		{"at limit", frame, nil, 1},
		{"over limit", fmt.Sprintf("CONFIG cluster 0 %d\r\n", n+1), ErrMalformedResponse, 2},
		{"bad trailer", "CONFIG cluster 0 1\r\nx\r\nend\r\n", ErrMalformedResponse, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, dials := startCmdServer(t, func(fields []string) string {
				if fields[0] == "config" {
					return tc.reply
				}
				return "VERSION clean\r\n"
			})
			c := testClient(t, addr)
			ctx := context.Background()
			dst := GetConfigResult{Type: previous, Body: []byte(previous)}
			isErrorIs(t, c.GetConfig(ctx, "", &dst), tc.wantErr)
			if tc.wantErr == nil {
				equal(t, "cluster", dst.Type)
				equal(t, strings.TrimSuffix(frame, "END\r\n"), string(dst.Body))
			} else {
				equal(t, "previous", dst.Type)
				equal(t, "previous", string(dst.Body))
			}
			v, err := doVersion(ctx, c)
			noError(t, err)
			equal(t, "clean", string(v))
			equal(t, tc.wantDials, dials.Load())
		})
	}
}

func TestReadConfigGetBodyFraming(t *testing.T) {
	const payload = "one\r\n\ntwo\x00"
	header := fmt.Sprintf("CONFIG custom 0 %d\r\n", len(payload))
	for _, tc := range []struct {
		name, reply string
		wantBody    string
		wantErr     error
	}{
		{"opaque payload", header + payload + "\r\nEND\r\n", header + payload + "\r\n", nil},
		{"truncated header", "CONFIG custom 0 1", "", ErrMalformedResponse},
		{"truncated payload", header + "one", "", ErrMalformedResponse},
		{"missing terminator", header + payload + "\r\n", "", ErrMalformedResponse},
		{"bare LF", "END\n", "", ErrMalformedResponse},
		{"padded terminator", " END\r\n", "", ErrMalformedResponse},
		{"different type", "CONFIG cluster 0 0\r\n\r\nEND\r\n", "", ErrMalformedResponse},
		{"invalid length", "CONFIG custom 0 -1\r\n", "", ErrMalformedResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cn := &conn{rr: bufio.NewReader(strings.NewReader(tc.reply))}
			body, err := readConfigGetBody(cn, "custom")
			isErrorIs(t, err, tc.wantErr)
			equal(t, tc.wantBody, string(body))
		})
	}
}

func TestReadConfigGetBodyOmitsPeerDiagnostics(t *testing.T) {
	const detailRepeats = 4096
	reply := "CLIENT_ERROR " + strings.Repeat("detail", detailRepeats) + "\r\n"
	cn := &conn{rr: bufio.NewReader(strings.NewReader(reply))}
	_, err := readConfigGetBody(cn, "cluster")
	if err == nil {
		t.Fatal("expected client error")
	}
	isErrorIs(t, err, ErrClientError)
	equal(t, "config get: "+ErrClientError.Error(), err.Error())
}
