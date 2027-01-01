package memcached

import (
	"errors"
	"testing"
)

func TestAPI05UninitializedClient(t *testing.T) {
	itemKey := "key"
	itemValue := "value"
	previousVersion := "previous"
	for _, tc := range []struct {
		name string
		c    *Client
	}{
		{name: "nil"},
		{name: "zero", c: &Client{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, ctx := tc.c, t.Context()
			key := []byte(itemKey)
			item := Item{Key: key, Value: []byte(itemValue)}
			quiet := MutateOpts{NoReply: true}
			version := []byte(previousVersion)
			versions := []NodeVersion{{Version: []byte(previousVersion)}}
			for _, op := range []struct {
				name string
				call func() error
			}{
				{"Get", func() error { return c.Get(ctx, key, &GetResult{}, GetOpts{}) }},
				{"Store", func() error { return c.Store(ctx, item) }},
				{"StoreNoReply", func() error {
					quietItem := item
					quietItem.NoReply = true
					return c.Store(ctx, quietItem)
				}},
				{"Delete", func() error { return c.Delete(ctx, key, MutateOpts{}) }},
				{"DeleteNoReply", func() error { return c.Delete(ctx, key, quiet) }},
				{"TouchNoReply", func() error { return c.Touch(ctx, key, ExptimeNever, quiet) }},
				{"Incr", func() error { return c.Incr(ctx, key, 1, new(uint64), ArithmeticOpts{}) }},
				{"Version", func() error { return c.Version(ctx, &version) }},
				{"VersionAll", func() error { return c.VersionAll(ctx, &versions) }},
				{"Stats", func() error { return c.Stats(ctx, new([]Stat)) }},
				{"StatsAll", func() error { return c.StatsAll(ctx, new([]NodeStats)) }},
				{"GetConfig", func() error { return c.GetConfig(ctx, "cluster", &GetConfigResult{}) }},
			} {
				t.Run(op.name, func(t *testing.T) {
					if err := op.call(); !errors.Is(err, ErrClosed) {
						t.Fatalf("got %v, want ErrClosed", err)
					}
				})
			}
			if string(version) != previousVersion || len(versions) != 1 ||
				string(versions[0].Version) != previousVersion {
				t.Fatalf(
					"rejected version calls changed their destinations: %q, %+v",
					version,
					versions,
				)
			}
			if a, err := c.Admin(); a != nil || !errors.Is(err, ErrClosed) {
				t.Errorf("Admin() = (%v, %v), want (nil, ErrClosed)", a, err)
			}
			if got := c.Servers(); got != nil {
				t.Errorf("Servers() = %v, want nil", got)
			}
			if got := c.LiveServers(); got != nil {
				t.Errorf("LiveServers() = %v, want nil", got)
			}
			if got := c.DeadServers(); got != nil {
				t.Errorf("DeadServers() = %v, want nil", got)
			}
			if got := c.PoolStats(); len(got) != 0 || (c == nil && got != nil) {
				t.Errorf("PoolStats() = %#v, want no pool stats (nil for a nil receiver)", got)
			}
			wantSetServers := ErrSetServersNotAllowed
			if c == nil {
				wantSetServers = ErrClosed
			}
			isErrorIs(t, c.SetServers(nil), wantSetServers)
			if err := c.ResolverErr(); err != nil {
				t.Errorf("ResolverErr() = %v, want nil", err)
			}
			if err := c.Close(); err != nil {
				t.Errorf("Close() = %v, want nil", err)
			}
		})
	}
}

func TestAPI05UninitializedClientGetMulti(t *testing.T) {
	var noKeys [][]byte
	previousValue := "previous"
	ctx := t.Context()
	keys := [][]byte{[]byte("key")}
	for _, c := range []*Client{nil, {}} {
		dst := []GetResult{{Found: true, Value: []byte(previousValue)}}
		isErrorIs(t, c.GetMulti(ctx, keys, dst, GetOpts{}), ErrClosed)
		isErrorIs(t, c.GetMulti(ctx, noKeys, nil, GetOpts{}), ErrClosed)
		isTrue(t, dst[0].Found)
		equal(t, previousValue, string(dst[0].Value))
	}
	isErrorIs(t, (&Client{}).GetMulti(ctx, keys, nil, GetOpts{}), ErrInvalidArgument)
}

func TestAPI05ZeroClientValidation(t *testing.T) {
	c, ctx := &Client{}, t.Context()
	key := []byte("key")
	isErrorIs(t, c.Store(ctx, Item{Mode: StoreMode(255), Key: key}), ErrInvalidArgument)
	isErrorIs(t, c.Store(ctx, Item{}), ErrInvalidKey)
	isErrorIs(t, c.Store(ctx, Item{Key: key, TTL: Exptime(-2)}), ErrInvalidArgument)
	isErrorIs(t, c.Stats(ctx, nil), ErrClosed)
	isErrorIs(t, c.Stats(ctx, new([]Stat), ""), ErrClosed)
	isErrorIs(t, c.Stats(ctx, new([]Stat), "reset"), ErrClosed)
}

func TestAPI05UnboundPipeline(t *testing.T) {
	var c *Client
	for _, p := range []*Pipeline{nil, {}, c.Pipeline()} {
		isErrorIs(t, p.Run(t.Context()), ErrInvalidArgument)
		batch, err := p.Prepare()
		isErrorIs(t, err, ErrInvalidArgument)
		isTrue(t, batch == nil)
	}

	// A pipeline bound to a zero client still reports enqueue validation errors.
	var result PipelineResult
	p := (&Client{}).Pipeline().Store(Item{}, &result)
	isErrorIs(t, p.Run(t.Context()), ErrInvalidKey)
	equal(t, PipelineStateInvalid, result.State)
	isErrorIs(t, result.Err, ErrInvalidKey)
}
