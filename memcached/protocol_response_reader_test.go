package memcached

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestResponseFaultBoundary(t *testing.T) {
	for _, tc := range []struct {
		frame string
		fault error
	}{
		{"NOT_FOUND\r\n", ErrNotFound},
		{"STAT hits 1\r\nCLIENT_ERROR unsupported\r\n", ErrClientError},
	} {
		resp := buildSingleLineResponse()
		if strings.HasPrefix(tc.frame, "STAT") {
			resp.release()
			resp = buildSpecEndLineResponse(_EndCRLFBytes, 2)
			resp.statsDst = new([]Stat)
		}
		reader := newPayloadReader([]byte(tc.frame))
		isErrorIs(t, checkResponseBoundary(reader, resp.recvFrom(reader)), tc.fault)

		reader = newPayloadReader([]byte(tc.frame + "VERSION next\r\n"))
		err := resp.recvFrom(reader)
		isErrorIs(t, err, tc.fault)
		isErrorIs(t, checkResponseBoundary(reader, err), ErrMalformedResponse)
		// With another pipeline slot, the bytes belong to that slot instead.
		line, err := reader.readLine('\n')
		noError(t, err)
		equal(t, "VERSION next\r\n", string(line))
		resp.release()
	}
}

func TestMetaBarrierRejectsSecondValueAndRedials(t *testing.T) {
	addr, dials := startCmdServer(t, func(fields []string) string {
		switch fields[0] {
		case "mg":
			return "VA 1\r\nx\r\nVA 1\r\ny\r\n"
		case "mn":
			return "MN\r\n"
		case "version":
			return "VERSION clean\r\n"
		default:
			return "ERROR\r\n"
		}
	})
	client := testClient(t, addr)
	ctx := context.Background()
	_, err := doMetaGet(
		ctx,
		client,
		[]byte("k"),
		MetaGetOpts{Quiet: true, Return: MetaGetReturn{Value: true}},
	)
	isErrorIs(t, err, ErrMalformedResponse)
	v, err := doVersion(ctx, client)
	noError(t, err)
	equal(t, "clean", string(v))
	equal(t, int32(2), dials.Load())
}

func TestMetaValueLengthRequired(t *testing.T) {
	for _, line := range []string{"VA\r\n", "VA \r\n", "VA  f0\r\n", "VA 0\r\n"} {
		t.Run(strings.TrimSuffix(line, "\r\n"), func(t *testing.T) {
			resp := buildSingleLineResponse()
			defer resp.release()
			resp.metaItem = &resp.metaSlot
			err := resp.recvFrom(newPayloadReader([]byte(line + "\r\n")))
			if line == "VA 0\r\n" {
				noError(t, err)
				isTrue(t, resp.metaFilled)
				equal(t, 0, len(resp.metaSlot.Value))
			} else {
				isErrorIs(t, err, ErrMalformedResponse)
			}
		})
	}
}

func TestPayloadReaderReadExact(t *testing.T) {
	p := newPayloadReader([]byte("abcdef"))
	got, err := p.readExact(3)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	equal(t, []byte("abc"), got)
	if got != nil {
		releaseBytes(got)
	}

	empty, err := p.readExact(0)
	noError(t, err)
	if empty != nil {
		t.Fatalf("empty readExact want nil, got %q", empty)
	}

	_, err = p.readExact(-1)
	isErrorIs(t, err, ErrMalformedResponse)

	_, err = p.readExact(10)
	if err == nil {
		t.Fatal("expected short-buffer error")
	}
}

func TestPayloadReaderReadLineAndBuffered(t *testing.T) {
	p := newPayloadReader([]byte("one\ntwo\n"))
	line, err := p.readLine('\n')
	noError(t, err)
	equal(t, []byte("one\n"), line)
	if p.buffered() <= 0 {
		t.Fatal("expected buffered bytes")
	}
	line, err = p.readSlice('\n')
	noError(t, err)
	equal(t, []byte("two\n"), line)
	equal(t, 0, (*payloadReader)(nil).buffered())
}

func TestPayloadReaderLineLimitsMatchConn(t *testing.T) {
	const spanningLength = 4096
	const prefix = "STAT prefix "
	for _, tc := range []struct {
		name string
		line string
		err  error
	}{
		{"spans buffer", prefix + strings.Repeat("x", spanningLength) + "\r\n", nil},
		{"exact limit", prefix + strings.Repeat("x", _protocolLineLimit-len(prefix)-2) + "\r\n", nil},
		{"over limit", prefix + strings.Repeat("x", _protocolLineLimit-len(prefix)-1) + "\r\n", ErrMalformedResponse},
		{"partial EOF", prefix + strings.Repeat("x", spanningLength), io.EOF},
		{"over limit without delimiter", prefix + strings.Repeat("x", _protocolLineLimit), ErrMalformedResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := tc.line
			if tc.err == nil {
				input += "END\r\n"
			}
			for _, borrowed := range []bool{false, true} {
				p := newPayloadReader([]byte(input))
				c := &conn{rr: bufio.NewReader(strings.NewReader(input))}
				readPayload, readConn := p.readLine, c.readLine
				if borrowed {
					readPayload, readConn = p.readSlice, c.readSlice
				}
				got, err := readPayload('\n')
				want, connErr := readConn('\n')
				isErrorIs(t, err, tc.err)
				isErrorIs(t, connErr, tc.err)
				if !bytes.Equal(got, want) {
					t.Fatalf(
						"borrowed=%t: payload line differs from conn (length %d vs %d)",
						borrowed,
						len(got),
						len(want),
					)
				}
				if tc.err != ErrMalformedResponse && string(got) != tc.line {
					t.Fatalf(
						"borrowed=%t: payload line did not preserve all %d bytes",
						borrowed,
						len(tc.line),
					)
				}
				if tc.err == nil {
					next, err := readPayload('\n')
					noError(t, err)
					equal(t, "END\r\n", string(next))
				}
			}
		})
	}
}

func TestGetRejectsTruncatedValueBody(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close(); _ = peer.Close() })
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) {
		cfg.Transport.MaxAttempts = 1
		cfg.Transport.Dial = func(context.Context, string, string) (net.Conn, error) {
			return local, nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	peerResult := make(chan error, 1)
	go func() {
		defer func() { _ = peer.Close() }()
		_, err := bufio.NewReader(peer).ReadString('\n')
		if err == nil {
			_, err = io.WriteString(peer, "VALUE k 0 5\r\nab")
		}
		peerResult <- err
	}()

	dst := GetResult{Found: true, Value: []byte("previous")}
	isErrorIs(t, c.Get(ctx, []byte("k"), &dst, GetOpts{}), ErrMalformedResponse)
	isFalse(t, dst.Found)
	hasLen(t, dst.Value, 0)
	noError(t, awaitLifecycle(t, peerResult))
}

func TestByteFrameReads(t *testing.T) {
	f := &byteFrame{buf: []byte("HD\r\nva")}
	line, err := f.readLine('\n')
	noError(t, err)
	equal(t, []byte("HD\r\n"), line)

	chunk, err := f.readExact(2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	equal(t, []byte("va"), chunk)
	if chunk != nil {
		releaseBytes(chunk)
	}

	_, err = f.readExact(1)
	isErrorIs(t, err, io.ErrUnexpectedEOF)

	f2 := &byteFrame{buf: []byte("no-delim")}
	rest, err := f2.readSlice('\n')
	isErrorIs(t, err, io.EOF)
	equal(t, []byte("no-delim"), rest)

	_, err = (&byteFrame{buf: []byte("x")}).readExact(-1)
	isErrorIs(t, err, ErrMalformedResponse)

	f3 := &byteFrame{buf: []byte("hi\r\n")}
	dst := make([]byte, 2)
	noError(t, f3.readFramedValueInto(dst))
	equal(t, []byte("hi"), dst)

	f4 := &byteFrame{buf: []byte("hiXX")}
	isErrorIs(t, f4.readFramedValueInto(make([]byte, 2)), ErrMalformedResponse)
	equal(t, 0, (&byteFrame{}).buffered())
}

func TestReadCRLFAndOneByte(t *testing.T) {
	noError(t, readCRLF(bytes.NewReader([]byte("\r\n"))))
	isErrorIs(t, readCRLF(bytes.NewReader([]byte("\n\n"))), ErrMalformedResponse)
	err := readCRLF(bytes.NewReader([]byte("\r")))
	if err == nil {
		t.Fatal("expected short CRLF error")
	}

	b, err := readOneByte(bytes.NewReader([]byte("Z")))
	noError(t, err)
	equal(t, byte('Z'), b)

	dst := make([]byte, 2)
	noError(t, readFramedValueIntoFrom(bytes.NewReader([]byte("ab\r\n")), dst))
	equal(t, []byte("ab"), dst)
}
