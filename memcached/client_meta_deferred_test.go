package memcached

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestMetaDeferredBatch(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()

	d := c.Meta().Deferred(ctx)
	waitA := d.Set([]byte("da"), []byte("1"), MetaSetOpts{})
	waitB := d.Set([]byte("db"), []byte("2"), MetaSetOpts{})
	noError(t, d.Commit())
	ra, err := waitA()
	noError(t, err)
	equal(t, MetaStatusHD, ra.Status)
	rb, err := waitB()
	noError(t, err)
	equal(t, MetaStatusHD, rb.Status)

	d2 := c.Meta().Deferred(ctx)
	getA := d2.Get([]byte("da"), MetaGetOpts{})
	getB := d2.Get([]byte("db"), MetaGetOpts{Return: MetaGetReturn{Value: true}})
	ga, err := getA()
	noError(t, err)
	equal(t, []byte("1"), ga.Item.Value)
	gb, err := getB()
	noError(t, err)
	equal(t, []byte("2"), gb.Item.Value)

	d3 := c.Meta().Deferred(ctx)
	waitN := d3.Set([]byte("dn"), []byte("10"), MetaSetOpts{})
	waitInc := d3.Arithmetic([]byte("dn"), 5, MetaArithmeticOpts{})
	noError(t, d3.Commit())
	rn, err := waitN()
	noError(t, err)
	equal(t, MetaStatusHD, rn.Status)
	ri, err := waitInc()
	noError(t, err)
	equal(t, MetaStatusHD, ri.Status)
	got, err := doMetaGet(ctx, c, []byte("dn"), MetaGetOpts{Return: MetaGetReturn{Value: true}})
	noError(t, err)
	equal(t, []byte("15"), got.Item.Value)
}

func TestMetaDeferredMutationEchoes(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := t.Context()
	key := []byte("deferred-counter")
	wantSum := []byte("2")
	addValue := []byte("0")
	initial := []byte("1")
	for _, newDeferred := range []func(context.Context) *MetaDeferred{
		c.Meta().Deferred, c.On(mustServers(t, c, 1)[0]).Meta().Deferred,
	} {
		d := newDeferred(ctx)
		set := d.Set(key, initial, MetaSetOpts{Return: MetaSetReturn{CAS: true, Key: true}})
		conflict := d.Set(key, addValue, MetaSetOpts{Mode: MetaSetModeAdd})
		arith := d.Arithmetic(
			key,
			1,
			MetaArithmeticOpts{Return: MetaArithmeticReturn{Value: true}},
		)
		del := d.Delete(key, MetaDeleteOpts{Return: MetaDeleteReturn{Key: true}})
		missing := d.Delete(key, MetaDeleteOpts{})
		noError(t, d.Commit())
		got, err := set()
		noError(t, err)
		equal(t, MetaStatusHD, got.Status)
		equal(t, key, got.Item.Key)
		isTrue(t, got.Item.CAS > 0)
		got, err = conflict()
		noError(t, err)
		equal(t, MetaStatusNS, got.Status)
		got, err = arith()
		noError(t, err)
		equal(t, MetaStatusVA, got.Status)
		equal(t, wantSum, got.Item.Value)
		got, err = del()
		noError(t, err)
		equal(t, MetaStatusHD, got.Status)
		equal(t, key, got.Item.Key)
		got, err = missing()
		noError(t, err)
		equal(t, MetaStatusNF, got.Status)

		for _, enqueue := range []func(*MetaDeferred){
			func(d *MetaDeferred) { d.Set(key, nil, MetaSetOpts{Quiet: true, Return: MetaSetReturn{CAS: true}}) },
			func(d *MetaDeferred) { d.Delete(key, MetaDeleteOpts{Quiet: true, Return: MetaDeleteReturn{Key: true}}) },
			func(d *MetaDeferred) {
				d.Arithmetic(key, 1, MetaArithmeticOpts{Quiet: true, Return: MetaArithmeticReturn{Value: true}})
			},
		} {
			d := newDeferred(ctx)
			enqueue(d)
			isErrorIs(t, d.Commit(), ErrInvalidArgument)
		}
	}
}

func TestMetaDeferredCopiesInputs(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()

	key := []byte("copy-key")
	val := []byte("copy-val")
	opaque := []byte("tok1")

	d := c.Meta().Deferred(ctx)
	wait := d.Set(key, val, MetaSetOpts{Opaque: opaque})
	key[0] = 'X'
	val[0] = 'X'
	opaque[0] = 'X'

	noError(t, d.Commit())
	res, err := wait()
	noError(t, err)
	equal(t, MetaStatusHD, res.Status)

	got, err := doMetaGet(
		ctx,
		c,
		[]byte("copy-key"),
		MetaGetOpts{Return: MetaGetReturn{Value: true}},
	)
	noError(t, err)
	equal(t, []byte("copy-val"), got.Item.Value)
}

type captureMetaBatch func([]MetaOp)

func (f captureMetaBatch) Batch(_ context.Context, ops []MetaOp, _ []MetaResult) error {
	f(ops)
	return nil
}

func TestMetaDeferredSnapshotsOptionPointers(t *testing.T) {
	cas, ttl := uint64(0), ExptimeNever
	get := MetaGetOpts{CompareCAS: &cas, NewCAS: &cas, Vivify: &ttl, TTL: &ttl}
	set := MetaSetOpts{CompareCAS: &cas, NewCAS: &cas, Vivify: &ttl, TTL: &ttl}
	del := MetaDeleteOpts{CompareCAS: &cas, NewCAS: &cas, TTL: &ttl}
	arith := MetaArithmeticOpts{
		CompareCAS: &cas,
		NewCAS:     &cas,
		Initial:    &cas,
		Vivify:     &ttl,
		TTL:        &ttl,
	}

	d := newMetaDeferred(t.Context(), captureMetaBatch(func(ops []MetaOp) {
		g, s, d, a := ops[0].Get, ops[1].Set, ops[2].Delete, ops[3].Arithmetic
		for _, p := range []*uint64{
			g.CompareCAS, g.NewCAS, s.CompareCAS, s.NewCAS, d.CompareCAS,
			d.NewCAS, a.CompareCAS, a.NewCAS, a.Initial,
		} {
			equal(t, uint64(0), *p)
		}
		for _, p := range []*Exptime{g.Vivify, g.TTL, s.Vivify, s.TTL, d.TTL, a.Vivify, a.TTL} {
			equal(t, ExptimeNever, *p)
		}
		equal(t, uint64(42), *ops[4].Get.CompareCAS)
		isNil(t, ops[4].Get.NewCAS)
		isNil(t, ops[4].Get.TTL)
	}))
	d.Get([]byte("g"), get)
	d.Set([]byte("s"), nil, set)
	d.Delete([]byte("d"), del)
	d.Arithmetic([]byte("a"), 1, arith)
	cas, ttl = 42, ExptimeFromDuration(time.Minute)
	d.Get([]byte("next"), MetaGetOpts{CompareCAS: &cas})
	cas = 43
	noError(t, d.Commit())
}

func TestMetaDeferredNoop(t *testing.T) {
	srv := startFakeMemcached(t)
	c := testClient(t, srv.Addr())
	ctx := context.Background()

	extra := []string{"acustom"}
	d := c.Meta().Deferred(ctx)
	waitSet := d.Set([]byte("dn"), []byte("1"), MetaSetOpts{})
	waitNoop := d.Noop(MetaNoopOpts{Extra: extra})
	extra[0] = "mutated"
	noError(t, d.Commit())
	rs, err := waitSet()
	noError(t, err)
	equal(t, MetaStatusHD, rs.Status)
	rn, err := waitNoop()
	noError(t, err)
	equal(t, MetaStatusMN, rn.Status)

	var nilD *MetaDeferred
	_, err = nilD.Noop(MetaNoopOpts{})()
	isErrorIs(t, err, ErrClosed)
}

type blockingMetaPipe struct {
	started chan struct{}
	release chan struct{}
	err     error
}

func (p *blockingMetaPipe) Batch(_ context.Context, _ []MetaOp, dst []MetaResult) error {
	close(p.started)
	<-p.release
	if len(dst) > 0 {
		dst[0].Status = MetaStatusHD
	}
	return p.err
}

func TestMetaDeferredCommitWaitsForBatch(t *testing.T) {
	// Second Commit/waiter must not return nil while Batch still writes dst
	// (CON-02). Without finished/cond it published committed before Batch ended.
	synctest.Test(t, func(t *testing.T) {
		batchErr := errors.New("batch failed")
		pipe := &blockingMetaPipe{
			started: make(chan struct{}),
			release: make(chan struct{}),
			err:     batchErr,
		}
		d := newMetaDeferred(context.Background(), pipe)
		wait := d.Set([]byte("k"), []byte("v"), MetaSetOpts{})

		firstDone := make(chan error, 1)
		go func() {
			firstDone <- d.Commit()
		}()
		<-pipe.started

		secondDone := make(chan error, 1)
		go func() {
			secondDone <- d.Commit()
		}()
		// Waiters block in Cond.Wait; advance fake time so an early return
		// would show up before we release Batch.
		time.Sleep(time.Second)
		select {
		case err := <-secondDone:
			t.Fatalf("second Commit returned early: %v", err)
		default:
		}
		close(pipe.release)
		synctest.Wait()

		isErrorIs(t, <-firstDone, batchErr)
		isErrorIs(t, <-secondDone, batchErr)

		_, err := wait()
		isErrorIs(t, err, batchErr)
	})
}

func TestMetaDeferredClosedCommitFinalizes(t *testing.T) {
	c := testClient(t, "127.0.0.1:11211")
	servers := c.Servers()
	if len(servers) != 1 {
		t.Fatalf("expected one server, got %d", len(servers))
	}
	pin := c.On(servers[0]).Meta()
	noError(t, c.Close())
	key, late := []byte("key"), []byte("late")
	for _, d := range []*MetaDeferred{c.Meta().Deferred(t.Context()), pin.Deferred(t.Context()), {}} {
		wait := d.Get(key, MetaGetOpts{})
		isErrorIs(t, d.Commit(), ErrClosed)
		isTrue(t, d.committed && d.finished)
		isErrorIs(t, d.err, ErrClosed)
		_, err := wait()
		isErrorIs(t, err, ErrClosed)
		_, err = d.Store(Item{Key: late})()
		isErrorIs(t, err, ErrInvalidArgument)
		hasLen(t, d.ops, 1)
		isErrorIs(t, d.Commit(), ErrClosed)
	}
}

func TestMetaDeferredEmptyCommitChecksLifetimeAndContextOnce(t *testing.T) {
	ctx := t.Context()
	c := testClient(t, "127.0.0.1:11211", func(cfg *Config) { cfg.AllowSetServers = true })
	server := mustServers(t, c, 1)[0]
	pin := c.On(server).Meta()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, d := range []*MetaDeferred{c.Meta().Deferred(canceled), pin.Deferred(canceled)} {
		isErrorIs(t, d.Commit(), context.Canceled)
		isErrorIs(t, d.Commit(), context.Canceled)
	}

	ok := pin.Deferred(ctx)
	noError(t, ok.Commit())
	removed := pin.Deferred(ctx)
	noError(t, c.SetServers(nil))
	isErrorIs(t, removed.Commit(), ErrInvalidAddress)
	noError(t, c.SetServers([]Server{server}))
	isErrorIs(t, removed.Commit(), ErrInvalidAddress)

	beforeClose := []*MetaDeferred{c.Meta().Deferred(ctx), pin.Deferred(ctx)}
	noError(t, c.Close())
	noError(t, ok.Commit()) // a completed empty Commit is still cached
	for _, d := range append(beforeClose, c.Meta().Deferred(ctx), pin.Deferred(ctx)) {
		isErrorIs(t, d.Commit(), ErrClosed)
		isErrorIs(t, d.Commit(), ErrClosed)
	}
}
