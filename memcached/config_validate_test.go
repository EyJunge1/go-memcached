package memcached

import (
	"errors"
	"strings"
	"testing"
)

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
