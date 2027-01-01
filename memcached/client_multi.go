package memcached

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DeleteMissMode controls whether missing keys fail DeleteMulti.
// The zero value is invalid; callers must pass DeleteMissIgnore or DeleteMissStrict.
type DeleteMissMode int

const (
	// DeleteMissIgnore treats missing keys as success.
	DeleteMissIgnore DeleteMissMode = iota + 1
	// DeleteMissStrict returns an error when any key is missing.
	DeleteMissStrict
)

func validDeleteMissMode(misses DeleteMissMode) error {
	switch misses {
	case DeleteMissIgnore, DeleteMissStrict:
		return nil
	default:
		return fmt.Errorf("delete miss mode: %w", ErrInvalidArgument)
	}
}

func (m *MetaClient) checkMultiClient(ctx context.Context) error {
	c, err := m.boundClient()
	if err != nil {
		return err
	}
	if _, _, err := c.nonemptyRoutingSnapshot(); err != nil {
		return err
	}
	return ctx.Err()
}

// StoreMulti stores items via batched Meta sets + mn barrier.
// dst must have len(items) and receives per-item outcomes.
// Protocol outcomes (NS/EX/…) live on dst, not in the method error.
// Item.NoReply is ignored so every set reports its outcome.
// Keys and values are borrowed until StoreMulti returns (same as Meta().Batch).
func (m *MetaClient) StoreMulti(ctx context.Context, items []Item, dst []MetaResult) error {
	if err := m.checkMultiClient(ctx); err != nil {
		return err
	}
	if len(items) != len(dst) {
		return fmt.Errorf(
			"meta store multi dst length %d != items %d: %w",
			len(dst),
			len(items),
			ErrInvalidArgument,
		)
	}
	if len(items) == 0 {
		return nil
	}
	ops, err := metaStoreMultiOps(items)
	if err != nil {
		return err
	}
	return m.Batch(ctx, ops, dst)
}

// DeleteMulti deletes keys via batched Meta deletes + mn barrier.
// dst must have len(keys) and receives per-item outcomes.
// Keys are borrowed until DeleteMulti returns (same as Meta().Batch).
// Parameter order: ctx, keys, dst, misses (dst before options).
func (m *MetaClient) DeleteMulti(
	ctx context.Context,
	keys [][]byte,
	dst []MetaResult,
	misses DeleteMissMode,
) error {
	if err := m.checkMultiClient(ctx); err != nil {
		return err
	}
	if err := validDeleteMissMode(misses); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"meta delete multi dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
	}
	if len(keys) == 0 {
		return nil
	}
	return runMetaDeleteMulti(ctx, m.batch, keys, dst, misses)
}

// GetMulti fetches multiple keys via Meta quiet gets + opaque + mn barrier.
// Unlike Get, GetMulti requests the value by default when all f.Return fields
// are false. If requesting metadata such as CAS, also set f.Return.Value to
// receive the body. For text multi-get, use Client.GetMulti.
// dst must have len(keys); misses leave Status EN/NF without a method error.
// Keys are borrowed until GetMulti returns (same as Meta().Batch).
func (m *MetaClient) GetMulti(
	ctx context.Context,
	keys [][]byte,
	dst []MetaResult,
	f MetaGet,
) error {
	if err := m.checkMultiClient(ctx); err != nil {
		return err
	}
	if len(keys) != len(dst) {
		return fmt.Errorf(
			"meta get multi dst length %d != keys %d: %w",
			len(dst),
			len(keys),
			ErrInvalidArgument,
		)
	}
	if len(keys) == 0 {
		return nil
	}
	return m.Batch(ctx, metaGetMultiOps(keys, f), dst)
}

// FillFunc loads a value when GetOrFill wins the recache/vivify race.
// Treat key as read-only, and do not mutate GetOrFill's destination.
// The returned value slice is borrowed until GetOrFill's internal Meta().Set
// returns (same ownership as MetaOp.Body / Item.Value). Do not mutate or reuse
// that buffer until GetOrFill returns.
type FillFunc func(ctx context.Context, key []byte) (value []byte, flags uint32, ttl Exptime, err error)

// GetOrFillOpts configures GetOrFill.
//
// Defaults (zero opts): Vivify is ExptimeNever (wire N0, create-on-miss never
// expires until eviction); Recache omits wire R; TTL nil omits TTL refresh.
// Override Vivify with Relative/Unix for a finite create TTL. There is no
// "disable vivify" switch — GetOrFill always sends N; choose the TTL instead.
type GetOrFillOpts struct {
	// TTL optionally refreshes TTL on hit (wire T). Nil omits the flag.
	TTL *Exptime
	// Vivify is the create-on-miss TTL (wire N). Zero means ExptimeNever (N0).
	Vivify Exptime
	// Recache is the remaining-TTL window (wire R). Zero omits R.
	Recache time.Duration
}

// GetOrFill performs mg with vivify/recache. Without a win, dst holds the Get
// outcome. A win without a nonzero CAS returns ErrMalformedResponse without
// calling fill. Otherwise it calls fill and conditionally sets on the same node.
// A fill error is returned with the Get outcome still in dst. No cleanup delete
// is sent: it could remove a stale value or a concurrent write. A miss placeholder
// can remain for its Vivify TTL, so prefer a finite TTL.
// Once Set runs, dst follows Set's result contract: a CAS conflict or expired
// placeholder is a protocol outcome on dst, not a method error. A successful Set
// returns its reply in dst, not the loaded value.
// Parameter order: ctx, key, fill, dst, opts (required fill before dst/options).
func (m *MetaClient) GetOrFill(
	ctx context.Context, key []byte, fill FillFunc, dst *MetaResult, opts GetOrFillOpts,
) error {
	c, err := m.resolveContext(ctx)
	if err != nil {
		return err
	}
	return c.metaGetOrFill(ctx, nil, key, fill, dst, opts)
}

func (c *Client) metaGetOrFill(
	ctx context.Context,
	node *addr,
	key []byte,
	fill FillFunc,
	dst *MetaResult,
	opts GetOrFillOpts,
) error {
	if dst == nil {
		return fmt.Errorf("get-or-fill dst: %w", ErrInvalidArgument)
	}
	if fill == nil {
		return fmt.Errorf("get-or-fill fill: %w", ErrInvalidArgument)
	}
	vivify := opts.Vivify
	g := MetaGet{
		Vivify:  &vivify,
		Recache: opts.Recache,
		TTL:     opts.TTL,
		Return:  MetaGetItem().Return,
	}
	if node == nil {
		if err := g.validate(); err != nil {
			return err
		}
		wired, box := c.nsKey(key)
		err := c.checkKeyValue(wired, nil)
		if err == nil {
			node, err = c.pickClusterNode(wired)
		}
		putBuilderBox(box)
		if err != nil {
			return err
		}
	}
	if err := c.metaGet(ctx, node, key, dst, g); err != nil {
		return err
	}
	if !dst.Item.Won {
		return nil
	}
	cas := dst.Item.CAS
	if cas == 0 {
		return fmt.Errorf("get-or-fill won without a usable CAS: %w", ErrMalformedResponse)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	value, flags, ttl, err := fill(ctx, key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return ErrClosed
	}
	// Never apply a CAS to a replacement node, even if its address is reused.
	if node.isRetired() {
		return errServerRetired
	}
	return c.metaSet(ctx, node, key, value, dst, MetaSet{
		CompareCAS: &cas, Flags: flags, TTL: &ttl, Return: MetaSetReturn{CAS: true},
	})
}

func metaGetMultiOps(keys [][]byte, f MetaGet) []MetaOp {
	f.Quiet = true
	if !f.Return.Value && !f.Return.CAS && !f.Return.EchoFlags && !f.Return.TTL &&
		!f.Return.HitBefore && !f.Return.Key && !f.Return.LastAccess && !f.Return.Size {
		f.Return.Value = true
	}
	ops := make([]MetaOp, len(keys))
	for i := range keys {
		ops[i] = MetaOp{Key: keys[i], Get: &f}
	}
	return ops
}

// itemToMetaSet maps a text Item onto MetaSet flags (shared by Store / StoreMulti).
func itemToMetaSet(it Item) (MetaSet, error) {
	return itemToMetaSetWithStorage(it, new(Exptime), nil)
}

func itemToMetaSetWithStorage(it Item, ttl *Exptime, cas *uint64) (MetaSet, error) {
	mode, err := storeModeToMeta(it.Mode)
	if err != nil {
		return MetaSet{}, err
	}
	*ttl = it.Exp
	ms := MetaSet{
		Quiet: it.NoReply,
		Flags: it.Flags,
		Mode:  mode,
		TTL:   ttl,
	}
	if it.Mode == StoreCAS {
		if cas == nil {
			cas = new(uint64)
		}
		*cas = it.CAS
		ms.CompareCAS = cas
	}
	return ms, nil
}

func metaStoreMultiOps(items []Item) ([]MetaOp, error) {
	ops := make([]MetaOp, len(items))
	sets := make([]struct {
		flags MetaSet
		ttl   Exptime
		cas   uint64
	}, len(items))
	for i := range items {
		it, set := items[i], &sets[i]
		ms, err := itemToMetaSetWithStorage(it, &set.ttl, &set.cas)
		if err != nil {
			return nil, err
		}
		ms.Quiet = false // Every slot needs a mutation outcome.
		set.flags = ms
		ops[i] = MetaOp{Key: it.Key, Body: it.Value, Set: &set.flags}
	}
	return ops, nil
}

type metaDeleteBatcher func(context.Context, []MetaOp, []MetaResult, *bool) error

func runMetaDeleteMulti(
	ctx context.Context,
	batch metaDeleteBatcher,
	keys [][]byte,
	dst []MetaResult,
	misses DeleteMissMode,
) error {
	var dstReset bool
	err := batch(ctx, metaDeleteMultiOps(keys), dst, &dstReset)
	if !dstReset {
		return err
	}
	return joinMetaResults(err, dst, misses != DeleteMissStrict)
}

func metaDeleteMultiOps(keys [][]byte) []MetaOp {
	ops := make([]MetaOp, len(keys))
	var f MetaDelete
	for i := range keys {
		ops[i] = MetaOp{Key: keys[i], Delete: &f}
	}
	return ops
}

func storeModeToMeta(mode StoreMode) (MetaSetMode, error) {
	switch mode {
	case 0, StoreSet:
		return MetaSetSet, nil
	case StoreAdd:
		return MetaSetAdd, nil
	case StoreReplace:
		return MetaSetReplace, nil
	case StoreAppend:
		return MetaSetAppend, nil
	case StorePrepend:
		return MetaSetPrepend, nil
	case StoreCAS:
		return MetaSetSet, nil
	default:
		return 0, fmt.Errorf("store mode: %w", ErrInvalidArgument)
	}
}

// joinMetaResults merges a batch/pipe method error with per-slot outcomes.
// Slot transport/parse errors (MetaResult.TransportErr) that are already
// represented in pipeErr are not joined again. When ignoreNotFound is true,
// protocol ErrNotFound on slots is omitted (DeleteMissIgnore). When false
// (DeleteMissStrict), protocol misses are joined into the method error while
// remaining on dst.
func joinMetaResults(pipeErr error, dst []MetaResult, ignoreNotFound bool) error {
	var errs []error
	if pipeErr != nil {
		errs = append(errs, pipeErr)
	}
	for i := range dst {
		if te := dst[i].TransportErr(); te != nil {
			if pipeErr != nil && errors.Is(pipeErr, te) {
				continue
			}
			errs = append(errs, te)
			continue
		}
		// Cleared/unset slots are not protocol outcomes (Status.Err would be
		// ErrMalformedResponse); only join real reply statuses.
		if dst[i].Status == 0 {
			continue
		}
		err := dst[i].Status.Err()
		if err == nil {
			continue
		}
		if ignoreNotFound && errors.Is(err, ErrNotFound) {
			continue
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
