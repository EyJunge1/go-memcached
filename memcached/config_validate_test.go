package memcached

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewRejectsNegativePolicyValues(t *testing.T) {
	for _, tc := range []struct {
		field string
		set   func(*Config)
	}{
		{"Transport.MaxAttempts", func(c *Config) { c.Transport.MaxAttempts = -1 }},
		{"Transport.RetryBackoff", func(c *Config) { c.Transport.RetryBackoff = -time.Nanosecond }},
		{"Pool.MaxLifetime", func(c *Config) { c.Pool.MaxLifetime = -time.Nanosecond }},
		{"Pool.MaxIdleTime", func(c *Config) { c.Pool.MaxIdleTime = -time.Nanosecond }},
		{"Failover.FailureLimit", func(c *Config) { c.Failover.FailureLimit = -1 }},
		{"Failover.QuarantineDuration", func(c *Config) { c.Failover.QuarantineDuration = -time.Nanosecond }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			cfg := Config{Servers: []Server{{Address: "127.0.0.1:11211"}}}
			tc.set(&cfg)
			c, err := New(cfg)
			if c != nil {
				_ = c.Close()
				t.Fatal("unexpected client")
			}
			if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("New = %v, want invalid %s", err, tc.field)
			}
		})
	}
}

func TestNewPreservesNegativeSentinels(t *testing.T) {
	c := mustNewClient(t, Config{
		Servers: []Server{{Address: "127.0.0.1:11211"}},
		Pool:    Pool{MaxIdle: -1},
		Transport: Transport{
			DialTimeout:  TimeoutNone,
			ReadTimeout:  TimeoutNone,
			WriteTimeout: TimeoutNone,
		},
	})
	t.Cleanup(func() { noError(t, c.Close()) })
	equal(t, 0, c.rt.maxIdle)
	equal(t, time.Duration(0), c.rt.dialTimeout)
	equal(t, time.Duration(0), c.rt.readTimeout)
	equal(t, time.Duration(0), c.rt.writeTimeout)
	equal(t, 1, c.rt.maxAttempts)
}

func TestValidateConfigPoolDefaultMaxIdle(t *testing.T) {
	for _, tc := range []struct {
		name             string
		minIdle, maxIdle int
		wantErr          bool
	}{
		{"default at limit", 10, 0, false},
		{"default above limit", 11, 0, true},
		{"explicit higher limit", 11, 11, false},
		{"explicit lower limit", 10, 9, true},
		{"disabled", 0, -1, false},
		{"disabled with min idle", 1, -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultProduction()
			cfg.Pool.MinIdle = tc.minIdle
			cfg.Pool.MaxIdle = tc.maxIdle
			err := validateConfigPool(cfg)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidArgument) ||
					!strings.Contains(err.Error(), "Pool.MinIdle") {
					t.Fatalf("validateConfigPool = %v, want invalid Pool.MinIdle", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
