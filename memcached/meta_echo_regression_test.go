package memcached

import (
	"context"
	"testing"
	"time"
)

func TestMetaGetTTLEchoPresenceOnDestinationReuse(t *testing.T) {
	addr, _ := startCmdServer(t, func(fields []string) string {
		if len(fields) < 2 || fields[0] != "mg" {
			return "ERROR\r\n"
		}
		switch fields[1] {
		case "never":
			return "HD t-1\r\n"
		case "remaining":
			return "HD t9\r\n"
		case "immediate":
			return "HD t0\r\n"
		default:
			return "HD\r\n"
		}
	})
	c := testClient(t, addr)
	var dst MetaResult
	for _, tc := range []struct {
		key     string
		hasTTL  bool
		ttl     time.Duration
		exptime Exptime
	}{
		{key: "never", hasTTL: true, ttl: -time.Second, exptime: ExptimeNever},
		{key: "remaining", hasTTL: true, ttl: 9 * time.Second, exptime: 9},
		{key: "absent"},
		{key: "immediate", hasTTL: true, exptime: ExptimeImmediate},
	} {
		t.Run(tc.key, func(t *testing.T) {
			opts := MetaGetOpts{Return: MetaGetReturn{TTL: true}}
			noError(t, c.Meta().Get(context.Background(), []byte(tc.key), &dst, opts))
			equal(t, MetaStatusHD, dst.Status)
			equal(t, tc.hasTTL, dst.Item.HasTTL)
			equal(t, tc.ttl, dst.Item.TTL)
			if dst.Item.HasTTL {
				equal(t, tc.exptime, ExptimeFromEcho(dst.Item.TTL))
			}
		})
	}
}

func TestMetaSetDoesNotReportRequestMetadataAsEcho(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	const expiryUnixSeconds = 2_000_000_000
	key, value := []byte("item"), []byte("value")
	expires, err := ExptimeFromTime(time.Unix(expiryUnixSeconds, 0))
	noError(t, err)
	for _, tc := range []struct {
		name string
		opts MetaSetOpts
	}{
		{name: "without T", opts: MetaSetOpts{Flags: 7}},
		{name: "with Unix T", opts: MetaSetOpts{Flags: 7, TTL: &expires, Return: MetaSetReturn{CAS: true}}},
		{name: "quiet", opts: MetaSetOpts{Flags: 7, TTL: &expires, Quiet: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := MetaResult{Item: MetaItem{TTL: time.Minute, HasTTL: true, Flags: 99}}
			noError(t, c.Meta().Set(context.Background(), key, value, &dst, tc.opts))
			equal(t, MetaStatusHD, dst.Status)
			isFalse(t, dst.Item.HasTTL)
			equal(t, time.Duration(0), dst.Item.TTL)
			equal(t, uint32(0), dst.Item.Flags)
			if tc.opts.Return.CAS {
				isTrue(t, dst.Item.CAS != 0)
			}
		})
	}
}

func TestParseMetaNumericEchoRequiresValidPayload(t *testing.T) {
	for _, flag := range []string{
		"c", "f", "t", "l", "s", "h", "h2", "cxyz", "t-", "t9223372037", "t-9223372037", "l9223372037",
	} {
		t.Run(flag, func(t *testing.T) {
			var item MetaItem
			line := []byte("HD " + flag + "\r\n")
			isErrorIs(t, parseMetaItem(
				[][]byte{line}, &item,
				_requireMetaReply, _quietAsHit,
			), ErrMalformedResponse)
		})
	}

	var item MetaItem
	line := []byte("HD c0 f0 t0 l0 s0 h0 Oopaque\r\n")
	noError(t, parseMetaItem(
		[][]byte{line}, &item,
		_requireMetaReply, _quietAsHit,
	))
	isTrue(t, item.HasTTL)
	isFalse(t, item.HitBefore)
	equal(t, "opaque", string(item.Opaque))
}
