package memcached

import (
	"context"
	"math"
	"strconv"
	"testing"
	"time"
)

func TestParseStatsSettings(t *testing.T) {
	got := ParseStatsSettings([]Stat{
		{Name: []byte("maxbytes"), Value: []byte("64")},
		{Name: []byte("evictions"), Value: []byte("on")},
		{Name: []byte("tcpport"), Value: []byte("11211")},
		{Name: []byte("oldest_live"), Value: []byte("1700000000")},
	})
	equal(t, uint64(64), got.MaxBytes)
	isTrue(t, got.Evictions)
	equal(t, int64(11211), got.TCPPort)
	const oldestLiveUnix = 1700000000
	equal(t, time.Unix(oldestLiveUnix, 0), got.OldestLive)
}

func TestParseStatsItemsClasses(t *testing.T) {
	got := ParseStatsItemsClasses([]Stat{
		{Name: []byte("items:1:number"), Value: []byte("3")},
		{Name: []byte("items:1:age"), Value: []byte("42")},
		{Name: []byte("items:1:evicted"), Value: []byte("1")},
		{Name: []byte("items:2:number"), Value: []byte("9")},
	})
	hasLen(t, got, 2)
	equal(t, uint64(1), got[0].Class)
	equal(t, uint64(3), got[0].Number)
	equal(t, 42*time.Second, got[0].Age)
	equal(t, uint64(1), got[0].Evicted)
	equal(t, uint64(2), got[1].Class)
}

func TestParseStatsTLSProxyExtstore(t *testing.T) {
	tlsStats := ParseStatsTLS([]Stat{
		{Name: []byte("ssl_handshake_errors"), Value: []byte("2")},
		{Name: []byte("ssl_min_version"), Value: []byte("tlsv1.2")},
		{Name: []byte("time_since_server_cert_refresh"), Value: []byte("9")},
	})
	equal(t, uint64(2), tlsStats.SSLHandshakeErrors)
	equal(t, "tlsv1.2", tlsStats.SSLMinVersion)
	equal(t, 9*time.Second, tlsStats.TimeSinceServerCertRefresh)

	proxy := ParseStatsProxy([]Stat{
		{Name: []byte("proxy_config_version"), Value: []byte("3")},
		{Name: []byte("proxy_foo"), Value: []byte("bar")},
		{Name: []byte("curr_items"), Value: []byte("1")},
	})
	equal(t, uint64(3), proxy.ConfigVersion)
	equal(t, "bar", proxy.Extra["proxy_foo"])

	ext := ParseStatsExtstore([]Stat{
		{Name: []byte("extstore_page_allocs"), Value: []byte("4")},
		{Name: []byte("extstore_custom"), Value: []byte("x")},
	})
	equal(t, uint64(4), ext.PageAllocs)
	equal(t, "x", ext.Extra["extstore_custom"])
}

func TestParseStatsInvalidNumericDuplicatesPreserveLastValid(t *testing.T) {
	first, lastValid := []byte("7"), []byte("8")
	for _, invalid := range []string{"nope", "9999999999999999999999999999999999999999"} {
		t.Run(invalid, func(t *testing.T) {
			duplicates := func(name string) []Stat {
				key := []byte(name)
				return []Stat{
					{Name: key, Value: first},
					{Name: key, Value: lastValid},
					{Name: key, Value: []byte(invalid)},
				}
			}
			settings := ParseStatsSettings(
				append(duplicates("maxbytes"), duplicates("maxconns")...),
			)
			equal(t, uint64(8), settings.MaxBytes)
			equal(t, int64(8), settings.MaxConns)
			items := ParseStatsItemsClasses(
				append(duplicates("items:1:number"), duplicates("items:1:age")...),
			)
			hasLen(t, items, 1)
			equal(t, uint64(8), items[0].Number)
			equal(t, 8*time.Second, items[0].Age)
			equal(
				t,
				uint64(8),
				ParseStatsTLS(duplicates("ssl_handshake_errors")).SSLHandshakeErrors,
			)
			equal(t, uint64(8), ParseStatsProxy(duplicates("proxy_config_version")).ConfigVersion)
			equal(
				t,
				uint64(8),
				ParseStatsExtstore(duplicates("extstore_bytes_written")).PageOutBytes,
			)
		})
	}
}

func TestParseStatsDurationsSaturateAtWholeSeconds(t *testing.T) {
	const maxSec = math.MaxInt64 / int64(time.Second)
	ageName := []byte("items:1:age")
	refreshName := []byte("time_since_server_cert_refresh")
	for _, sec := range []int64{maxSec - 1, maxSec, maxSec + 1, math.MaxInt64} {
		val := strconv.FormatInt(sec, 10)
		t.Run(val, func(t *testing.T) {
			want := time.Duration(min(sec, maxSec)) * time.Second
			items := ParseStatsItemsClasses([]Stat{{Name: ageName, Value: []byte(val)}})
			hasLen(t, items, 1)
			equal(t, want, items[0].Age)
			tlsStats := ParseStatsTLS([]Stat{{Name: refreshName, Value: []byte(val)}})
			equal(t, want, tlsStats.TimeSinceServerCertRefresh)
		})
	}
}

func TestParseStatsRawOwnsBuffersAfterStatsRefill(t *testing.T) {
	addr, _ := startCmdServer(t, func(fields []string) string {
		if len(fields) == 2 && fields[1] == "settings" {
			return "STAT maxbytes 64\r\nEND\r\n"
		}
		return "STAT curr_con 99\r\nEND\r\n"
	})
	c := testClient(t, addr)
	ctx := context.Background()
	var stats []Stat
	noError(t, c.Stats(ctx, &stats, "settings"))
	if len(stats) != 1 {
		t.Fatalf("want one entry, got %d", len(stats))
	}
	oldName, oldValue := stats[0].Name, stats[0].Value
	settings := ParseStatsSettings(stats)
	tlsStats := ParseStatsTLS(stats)
	proxy := ParseStatsProxy(stats)
	extstore := ParseStatsExtstore(stats)

	noError(t, c.Stats(ctx, &stats))
	hasLen(t, stats, 1)
	equal(t, "curr_con", string(oldName))
	equal(t, "99", string(oldValue))
	equal(t, uint64(64), settings.MaxBytes)
	for _, raw := range [][]Stat{settings.Raw, tlsStats.Raw, proxy.Raw, extstore.Raw} {
		hasLen(t, raw, 1)
		equal(t, "maxbytes", string(raw[0].Name))
		equal(t, "64", string(raw[0].Value))
	}
}

func TestParseStatsExtstoreIgnoresGlobalBytesWritten(t *testing.T) {
	global := Stat{Name: []byte("bytes_written"), Value: []byte("99")}
	extstore := Stat{Name: []byte("extstore_bytes_written"), Value: []byte("42")}

	got := ParseStatsExtstore([]Stat{global})
	equal(t, uint64(0), got.PageOutBytes)
	equal(t, []Stat{global}, got.Raw)
	got = ParseStatsExtstore([]Stat{extstore, global})
	equal(t, uint64(42), got.PageOutBytes)
}
