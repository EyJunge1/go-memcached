package memcached

import (
	"bytes"
	"context"
	"math"
	"strings"
	"testing"
	"time"
)

func TestProtocolMetaSingleBuffers(t *testing.T) {
	key, opaque := []byte("foo"), []byte("123")
	for _, route := range []string{"routed", "pinned"} {
		t.Run(route, func(t *testing.T) {
			c, _ := metaSingleEchoClient(t, "VA 3 O123 kns:foo\r\nxyz\r\n")
			var m metaContractClient = c.Meta()
			if route == "pinned" {
				m = c.On(mustServers(t, c, 1)[0]).Meta()
			}
			for _, stride := range []int{0, 1, 8} {
				buf := make([]byte, 32)
				window := func(i int) []byte {
					start := i * stride
					return buf[start : start : start+8]
				}
				dst := MetaResult{
					Item: MetaItem{
						Key:     window(0),
						WireKey: window(1),
						Value:   window(2),
						Opaque:  window(3),
					},
				}
				flags := MetaGetOpts{Opaque: opaque, Return: MetaGetReturn{Key: true, Value: true}}
				noError(t, m.Get(t.Context(), key, &dst, flags))
				item := dst.Item
				for i, b := range [][]byte{item.Key, item.WireKey, item.Value, item.Opaque} {
					equal(t, []string{"foo", "ns:foo", "xyz", "123"}[i], string(b))
					if stride == 8 {
						same(t, window(i)[:1], b[:1])
					}
				}
				noError(t, rejectAliasedMetaValues([]MetaResult{dst}))
			}
		})
	}
}

func TestProtocolMetaDisjointAllocs(t *testing.T) {
	skipRaceAllocs(t)
	var buf [32]byte
	item := MetaItem{
		Key:     buf[:0:8],
		WireKey: buf[8:8:16],
		Value:   buf[16:16:24],
		Opaque:  buf[24:24:32],
	}
	equal(t, float64(0), testing.AllocsPerRun(100, func() { separateMetaBuffers(&item) }))
}

func TestProtocolMetaCASMatched(t *testing.T) {
	c := testClient(t, startFakeMemcached(t).Addr())
	ctx, key := t.Context(), []byte("k")
	stored, err := doMetaSet(
		ctx,
		c,
		key,
		[]byte("v"),
		MetaSetOpts{Return: MetaSetReturn{CAS: true}},
	)
	noError(t, err)
	cas := stored.Item.CAS
	for _, m := range []metaContractClient{c.Meta(), c.On(mustServers(t, c, 1)[0]).Meta()} {
		var dst [1]MetaResult
		for _, value := range []bool{true, false} {
			flags := MetaGetOpts{
				CompareCAS: &cas,
				Return:     MetaGetReturn{Value: value, NoValue: !value},
			}
			noError(t, m.Get(ctx, key, &dst[0], flags))
			equal(t, MetaStatusHD, dst[0].Status)
			equal(t, value, dst[0].Item.CASMatched)
			noError(t, m.Batch(ctx, []MetaOp{{Key: key, Get: &flags}}, dst[:]))
			equal(t, MetaStatusHD, dst[0].Status)
			equal(t, value, dst[0].Item.CASMatched)
		}
	}
}

func TestProtocolValueHeader(t *testing.T) {
	key, next, old := []byte("k"), []byte("next"), []byte("old")
	for _, path := range []string{"get", "pinned", "multi", "pipeline", "prepared", "session"} {
		for _, tc := range []struct {
			header  string
			withCAS bool
		}{
			{header: "VALUE k  1"},
			{header: "VALUE k 0 1 42"},
			{header: "VALUE k 0 1 42 extra", withCAS: true},
			{header: "VALUE k 0 1 ", withCAS: true},
		} {
			t.Run(path+"/"+tc.header, func(t *testing.T) {
				addr, dials := startCmdServer(t, func(fields []string) string {
					if len(fields) == 2 && fields[1] == "next" {
						return "VALUE next 0 2\r\nok\r\nEND\r\n"
					}
					return tc.header + "\r\nx\r\nEND\r\n"
				})
				c := testClient(t, addr)
				ctx := t.Context()
				opts := GetOpts{ReturnCAS: tc.withCAS}
				dst := []GetResult{{Found: true, Value: bytes.Clone(old)}}
				var err error
				switch path {
				case "get":
					err = c.Get(ctx, key, &dst[0], opts)
				case "pinned":
					err = c.On(mustServers(t, c, 1)[0]).Get(ctx, key, &dst[0], opts)
				case "multi":
					err = c.GetMulti(ctx, [][]byte{key}, dst, opts)
				case "pipeline":
					err = c.Pipeline().Get(key, &dst[0], opts, nil).Run(ctx)
				case "prepared":
					batch, prepErr := c.Pipeline().Get(key, &dst[0], opts, nil).Prepare()
					noError(t, prepErr)
					err = batch.Run(ctx)
					noError(t, batch.Close())
				case "session":
					s, openErr := c.Session(ctx, key)
					noError(t, openErr)
					err = s.Get(ctx, key, &dst[0], opts)
					_ = s.Close()
				}
				isErrorIs(t, err, ErrMalformedResponse)
				isFalse(t, dst[0].Found)
				equal(t, 0, len(dst[0].Value))
				noError(t, c.Get(ctx, next, &dst[0], GetOpts{}))
				equal(t, "ok", string(dst[0].Value))
				equal(t, int32(2), dials.Load())
			})
		}
	}
}

func TestProtocolDebugNumbers(t *testing.T) {
	for _, token := range []string{"cas=", "cls=", "size=", "exp=", "la=", "exp=9223372037", "exp=-9223372037", "la=9223372037", "la=-9223372037"} {
		t.Run(token, func(t *testing.T) {
			var item MetaItemDebug
			isErrorIs(t, applyMetaDebugField([]byte(token), &item), ErrMalformedResponse)
		})
	}
	const limit = 9223372036 * time.Second
	for sec, want := range map[string]time.Duration{"0": 0, "9223372036": limit, "-9223372036": -limit} {
		var item MetaItemDebug
		noError(
			t,
			parseMetaDebugFields(
				[]byte("exp="+sec+" la="+sec+" cas=0 cls=0 size=0 future="),
				&item,
			),
		)
		equal(t, want, item.TTL)
		equal(t, want, item.LastAccess)
		hasLen(t, item.Fields, 1)
		equal(t, "future", string(item.Fields[0].Key))
	}
}

func TestProtocolStatsReset(t *testing.T) {
	for _, tc := range []struct {
		reply string
		want  error
		dials int32
	}{
		{"RESET", nil, 1},
		{"END", ErrMalformedResponse, 2},
		{"OK", ErrMalformedResponse, 2},
		{"STAT k 1", ErrMalformedResponse, 2},
		{"PREFIX", ErrMalformedResponse, 2},
		{"SERVER_ERROR busy", ErrServerError, 2},
		{"CLIENT_ERROR bad", ErrClientError, 1},
	} {
		t.Run(tc.reply, func(t *testing.T) {
			addr, dials := startCmdServer(t, func(fields []string) string {
				if strings.Join(fields, " ") == "stats reset" {
					return tc.reply + "\r\n"
				}
				return "STAT k 1\r\nEND\r\n"
			})
			c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
			isErrorIs(t, mustAdminOn(t, c).ResetStats(t.Context()), tc.want)
			var stats []Stat
			noError(t, c.Stats(t.Context(), &stats))
			hasLen(t, stats, 1)
			equal(t, tc.dials, dials.Load())
		})
	}
}

func TestProtocolLRUTempTTL(t *testing.T) {
	commands := make(chan string, 1)
	addr, dials := startCmdServer(t, func(fields []string) string {
		select {
		case commands <- strings.Join(fields, " "):
			return "OK\r\n"
		default:
			return "ERROR\r\n"
		}
	})
	admin := mustAdminOn(t, testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true }))
	const limit = math.MaxInt32 * time.Second
	ctx := t.Context()
	isErrorIs(t, admin.SetLRUTempTTL(ctx, limit+time.Second), ErrInvalidArgument)
	isErrorIs(t, admin.SetLRUTempTTL(ctx, math.MaxInt64), ErrInvalidArgument)
	equal(t, int32(0), dials.Load())
	noError(t, admin.SetLRUTempTTL(ctx, limit))
	equal(t, "lru temp_ttl 2147483647", <-commands)
	noError(t, admin.SetLRUTempTTL(ctx, -time.Nanosecond))
	equal(t, "lru temp_ttl -1", <-commands)
}

func TestProtocolMemcached1639ValueAndReset(t *testing.T) {
	addr := startAdminAuthOracle1639(t, nil)
	c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := []byte("k")
	mustStore(ctx, t, c, key, []byte("v"))
	noError(t, mustAdminOn(t, c).ResetStats(ctx))
	var touch Exptime
	for _, opts := range []GetOpts{{}, {ReturnCAS: true}, {Touch: &touch}, {Touch: &touch, ReturnCAS: true}} {
		var dst GetResult
		noError(t, c.Get(ctx, key, &dst, opts))
		equal(t, "v", string(dst.Value))
		equal(t, opts.ReturnCAS, dst.CAS != 0)
	}
}
