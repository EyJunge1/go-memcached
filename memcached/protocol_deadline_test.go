package memcached

import (
	"context"
	"io"
	"math"
	"testing"
	"time"
)

func TestSelectProximateDeadline(t *testing.T) {
	mockNowFunc := func() time.Time {
		return testUTCDate(t, "2021-07-05")
	}
	baseTime := mockNowFunc()

	tests := []struct {
		name         string
		ctx          context.Context
		conn         *mockConn
		timeout      time.Duration
		wantDeadline time.Time
		wantHas      bool
	}{
		{
			name:         "nil context and zero timeout",
			ctx:          nil,
			conn:         newMockConn(),
			timeout:      0,
			wantDeadline: time.Time{},
			wantHas:      false,
		},
		{
			name:         "nil context and negative timeout",
			ctx:          nil,
			conn:         newMockConn(),
			timeout:      -1 * time.Second,
			wantDeadline: time.Time{},
			wantHas:      false,
		},
		{
			name:         "background context and positive timeout",
			ctx:          context.Background(),
			conn:         newMockConn(),
			timeout:      time.Second,
			wantDeadline: baseTime.Add(time.Second),
			wantHas:      true,
		},
		{
			name: "context with deadline and zero timeout",
			ctx: func() context.Context {
				ctx, cancel := context.WithDeadline(
					context.Background(),
					baseTime.Add(2*time.Second),
				)
				t.Cleanup(cancel)
				return ctx
			}(),
			conn:         newMockConn(),
			timeout:      0,
			wantDeadline: baseTime.Add(2 * time.Second),
			wantHas:      true,
		},
		{
			name: "context with earlier deadline",
			ctx: func() context.Context {
				ctx, cancel := context.WithDeadline(
					context.Background(),
					baseTime.Add(time.Second),
				)
				t.Cleanup(cancel)
				return ctx
			}(),
			conn:         newMockConn(),
			timeout:      2 * time.Second,
			wantDeadline: baseTime.Add(time.Second),
			wantHas:      true,
		},
		{
			name: "timeout earlier than context deadline",
			ctx: func() context.Context {
				ctx, cancel := context.WithDeadline(
					context.Background(),
					baseTime.Add(2*time.Second),
				)
				t.Cleanup(cancel)
				return ctx
			}(),
			conn:         newMockConn(),
			timeout:      time.Second,
			wantDeadline: baseTime.Add(time.Second),
			wantHas:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotHas, err := selectProximateDeadline(tt.ctx, tt.conn, tt.timeout, mockNowFunc, true)
			noError(t, err)
			equal(t, tt.wantHas, gotHas)
			equal(t, tt.wantDeadline, tt.conn.readDeadline)
		})
	}
}

func TestPrepareOpIOBackgroundIsNop(t *testing.T) {
	cn := newMockConn()
	stop, err := prepareOpIO(context.Background(), cn, time.Second, time.Second)
	noError(t, err)
	stop()
	equal(t, 1, cn.deadlineCalls)
}

func TestApplyOpDeadlinesCombined(t *testing.T) {
	mockNow := func() time.Time {
		return testUTCDate(t, "2021-07-05")
	}
	cn := newMockConn()
	noError(t, applyOpDeadlinesAt(context.Background(), cn, time.Second, time.Second, mockNow))
	want := mockNow().Add(time.Second)
	equal(t, want, cn.readDeadline)
	equal(t, want, cn.writeDeadline)
	equal(t, 1, cn.deadlineCalls)
	equal(t, 0, cn.readDeadlineCalls)
	equal(t, 0, cn.writeDeadlineCalls)
}

func TestApplyOpDeadlinesSplit(t *testing.T) {
	mockNow := func() time.Time {
		return testUTCDate(t, "2021-07-05")
	}
	cn := newMockConn()
	noError(t, applyOpDeadlinesAt(context.Background(), cn, 2*time.Second, time.Second, mockNow))
	equal(t, mockNow().Add(time.Second), cn.writeDeadline)
	equal(t, mockNow().Add(2*time.Second), cn.readDeadline)
	equal(t, 0, cn.deadlineCalls)
	equal(t, 1, cn.readDeadlineCalls)
	equal(t, 1, cn.writeDeadlineCalls)
}

func TestApplyOpDeadlinesClearsCombinedDeadline(t *testing.T) {
	cn := newMockConn()
	cn.readDeadline = time.Now()
	cn.writeDeadline = time.Now()

	const noTimeout = 0
	noError(t, applyOpDeadlinesAt(context.Background(), cn, noTimeout, noTimeout, time.Now))

	isTrue(t, cn.readDeadline.IsZero())
	isTrue(t, cn.writeDeadline.IsZero())
	equal(t, 1, cn.deadlineCalls)
}

func TestApplyOpDeadlinesClearsDisabledHalf(t *testing.T) {
	now := time.Now()
	cn := newMockConn()
	cn.readDeadline = now
	cn.writeDeadline = now

	noError(
		t,
		applyOpDeadlinesAt(
			context.Background(),
			cn,
			0,
			time.Second,
			func() time.Time { return now },
		),
	)

	isTrue(t, cn.readDeadline.IsZero())
	equal(t, now.Add(time.Second), cn.writeDeadline)
	equal(t, 1, cn.readDeadlineCalls)
	equal(t, 1, cn.writeDeadlineCalls)
}

func TestCappedValueSize(t *testing.T) {
	const valueLimit = 4
	n, err := cappedValueSize(valueLimit, 0)
	noError(t, err)
	equal(t, 4, n)

	_, err = cappedValueSize(8, valueLimit)
	isErrorIs(t, err, ErrMalformedResponse)

	_, err = cappedValueSize(uint64(math.MaxInt)+1, math.MaxInt)
	isErrorIs(t, err, ErrMalformedResponse)
}

func TestDeadlineFailurePreventsIO(t *testing.T) {
	for _, tc := range []struct {
		name        string
		read, write time.Duration
		writeErr    error
	}{
		{name: "combined", read: time.Second, write: time.Second},
		{name: "split read", read: time.Second},
		{name: "split write", write: time.Second, writeErr: io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cn := &streamDeadlineConn{writeErr: tc.writeErr}
			req, resp := buildVersionCommand()
			defer releaseReqAndResp(req, resp)
			synced, err := authProbeExchange(t.Context(), cn, req, resp, tc.write, tc.read)
			isFalse(t, synced)
			isErrorIs(t, err, ErrTransport)
			isErrorIs(t, err, io.ErrClosedPipe)
			equal(t, 0, cn.writes)
			equal(t, 0, cn.reads)
		})
	}
}

func TestFailedCancellationDeadlineClosesSocket(t *testing.T) {
	cn := &streamDeadlineConn{}
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{})
	stop := watchWaveCancel(ctx, cn, func(d time.Time) error {
		close(started)
		return cn.setDeadline(d)
	})
	cancel()
	<-started
	stop()
	isTrue(t, cn.isClosed())
}

func TestRetrievalDeadlineFailureClearsPartialResult(t *testing.T) {
	var dst GetResult
	resp := buildRetrievalResponseOne([]byte("k"), &dst, false)
	defer resp.release()
	resp.readConn, resp.readTimeout = &streamDeadlineConn{}, time.Second
	err := resp.readRetrieval(&byteFrame{buf: []byte("VALUE k 0 1\r\nv\r\n")})
	isErrorIs(t, err, ErrTransport)
	isErrorIs(t, err, io.ErrClosedPipe)
	isFalse(t, dst.Found)
}
