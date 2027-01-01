package memcached

import (
	"context"
	"testing"
	"time"
)

// A scripted peer tests client framing and socket ownership, not crawler behavior.
func TestScriptedMetaDumpTerminalTransition(t *testing.T) {
	for _, tc := range []struct {
		name, terminal string
		wantErr        error
	}{
		{name: "end", terminal: "END\r\n"},
		{name: "fault", terminal: "CLIENT_ERROR crawler fault\r\n", wantErr: ErrClientError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, dials := startCmdServer(t, func(fields []string) string {
				switch fields[0] {
				case "version":
					return "VERSION pooled\r\n"
				case "lru_crawler":
					return "key=foo exp=-1 la=0 cas=1 fetch=no cls=1 size=3\r\n" + tc.terminal
				default:
					return "ERROR\r\n"
				}
			})
			c := testClient(t, addr, func(cfg *Config) { cfg.AllowAdmin = true })
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			v, err := doVersion(ctx, c)
			noError(t, err)
			equal(t, "pooled", string(v))
			equal(t, int32(1), dials.Load())

			dump := mustMetaDump(ctx, t, mustAdminOn(t, c))
			defer func() { _ = dump.Close() }()
			row, ok := <-dump.Entries
			isTrue(t, ok)
			noError(t, row.Err)
			equal(t, "foo", row.Fields["key"])
			if tc.wantErr != nil {
				fault, ok := <-dump.Entries
				isTrue(t, ok)
				isErrorIs(t, fault.Err, tc.wantErr)
			}
			_, ok = <-dump.Entries
			isFalse(t, ok)
			if tc.wantErr == nil {
				noError(t, dump.Err())
			} else {
				isErrorIs(t, dump.Err(), tc.wantErr)
			}
			equal(t, int32(2), dials.Load())

			v, err = doVersion(ctx, c)
			noError(t, err)
			equal(t, "pooled", string(v))
			equal(t, int32(2), dials.Load())
		})
	}
}
