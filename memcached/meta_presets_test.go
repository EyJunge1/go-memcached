package memcached

import (
	"testing"
	"time"
)

func TestMetaGetItemConvenience(t *testing.T) {
	w := MetaGetItem().toFlags()
	if !w.v || !w.c || !w.f || !w.t {
		t.Fatalf("MetaGetItem flags incomplete: %+v", w)
	}
}

func TestMetaGetStructMapsToFlags(t *testing.T) {
	vivify := ExptimeFromDuration(time.Minute)
	ttl := ExptimeFromDuration(time.Hour)
	compare := uint64(9)
	newCAS := uint64(11)
	f := MetaGetOpts{
		Return: MetaGetReturn{
			Value:      true,
			CAS:        true,
			EchoFlags:  true,
			HitBefore:  true,
			Key:        true,
			LastAccess: true,
			Size:       true,
			TTL:        true,
		},
		Quiet:      true,
		NoLRUBump:  true,
		BinaryKey:  true,
		Opaque:     []byte("7"),
		CompareCAS: &compare,
		NewCAS:     &newCAS,
		Vivify:     &vivify,
		Recache:    5 * time.Second,
		TTL:        &ttl,
		ProxyHint:  "h",
		ProxyPath:  "p",
		Extra:      []string{"Z1"},
	}

	w := f.toFlags()
	if !w.v || !w.c || !w.f || !w.h || !w.k || !w.l || !w.s || !w.t || !w.q || !w.u || !w.b {
		t.Fatalf("bool flags incomplete: %+v", w)
	}
	if !w.Cset || w.C != 9 || !w.Eset || w.E != 11 {
		t.Fatalf("CAS flags: Cset=%v C=%d Eset=%v E=%d", w.Cset, w.C, w.Eset, w.E)
	}
	if !w.Nset || !w.Rset || !w.Tset {
		t.Fatalf("expiry flags: Nset=%v Rset=%v Tset=%v", w.Nset, w.Rset, w.Tset)
	}
	if w.P != "h" || w.L != "p" {
		t.Fatalf("proxy P=%q L=%q", w.P, w.L)
	}
	if len(w.extra) != 1 || w.extra[0] != "Z1" {
		t.Fatalf("extra=%v", w.extra)
	}
}

func TestMetaSetDeleteArithStructs(t *testing.T) {
	setTTL := ExptimeFromDuration(time.Second)
	setVivify := ExptimeFromDuration(time.Minute)
	setCompare := uint64(2)
	setNew := uint64(4)
	set := MetaSetOpts{
		Quiet:      true,
		Invalidate: true,
		BinaryKey:  true,
		Flags:      3,
		Mode:       MetaSetModeAdd,
		TTL:        &setTTL,
		Return:     MetaSetReturn{CAS: true, Key: true, Size: true},
		Opaque:     []byte("9"),
		CompareCAS: &setCompare,
		NewCAS:     &setNew,
		Vivify:     &setVivify,
		ProxyHint:  "hp",
		ProxyPath:  "lp",
		Extra:      []string{"Z1"},
	}
	sf := set.toFlags()
	if !sf.q || !sf.I || !sf.b || sf.F != 3 || sf.M != MetaSetModeAdd || !sf.Tset || !sf.c ||
		!sf.k ||
		!sf.s {
		t.Fatalf("set flags=%+v", sf)
	}
	if !sf.Cset || sf.C != 2 || !sf.Eset || sf.E != 4 || !sf.Nset {
		t.Fatalf("set CAS/N flags=%+v", sf)
	}
	if sf.P != "hp" || sf.L != "lp" || len(sf.extra) != 1 || sf.extra[0] != "Z1" {
		t.Fatalf("set proxy/extra=%+v", sf)
	}

	delTTL := ExptimeFromDuration(time.Second)
	delCompare := uint64(7)
	delNew := uint64(8)
	del := MetaDeleteOpts{
		Invalidate:      true,
		RemoveValueOnly: true,
		Return:          MetaDeleteReturn{Key: true},
		Quiet:           true,
		BinaryKey:       true,
		Opaque:          []byte("3"),
		CompareCAS:      &delCompare,
		NewCAS:          &delNew,
		TTL:             &delTTL,
		ProxyHint:       "hd",
		ProxyPath:       "ld",
		Extra:           []string{"Zd"},
	}
	df := del.toFlags()
	if !df.I || !df.x || !df.k || !df.q || !df.b || !df.Tset || !df.Cset || df.C != 7 ||
		!df.Eset ||
		df.E != 8 {
		t.Fatalf("delete flags=%+v", df)
	}
	if df.P != "hd" || df.L != "ld" || len(df.extra) != 1 || df.extra[0] != "Zd" {
		t.Fatalf("delete proxy/extra=%+v", df)
	}

	arTTL := ExptimeFromDuration(time.Second)
	arVivify := ExptimeFromDuration(time.Minute)
	arCompare := uint64(1)
	arReplacementCAS := uint64(2)
	arInitial := uint64(1)
	ar := MetaArithmeticOpts{
		Mode:       MetaArithmeticModeDecr,
		Return:     MetaArithmeticReturn{Value: true, CAS: true, Key: true, TTL: true},
		Initial:    &arInitial,
		Quiet:      true,
		BinaryKey:  true,
		Opaque:     []byte("5"),
		CompareCAS: &arCompare,
		NewCAS:     &arReplacementCAS,
		TTL:        &arTTL,
		Vivify:     &arVivify,
		ProxyHint:  "ha",
		ProxyPath:  "la",
		Extra:      []string{"Za"},
	}
	af := ar.toFlags()
	if af.M != MetaArithmeticModeDecr || !af.v || !af.Jset || af.J != 1 || !af.q || !af.b ||
		!af.c ||
		!af.k ||
		!af.t {
		t.Fatalf("arith flags=%+v", af)
	}
	if !af.Cset || af.C != 1 || !af.Eset || af.E != 2 || !af.Tset || !af.Nset {
		t.Fatalf("arith CAS/exp flags=%+v", af)
	}
	if af.P != "ha" || af.L != "la" || len(af.extra) != 1 || af.extra[0] != "Za" {
		t.Fatalf("arith proxy/extra=%+v", af)
	}
}

func TestMetaDebugNoopStructs(t *testing.T) {
	d := MetaDebugOpts{
		BinaryKey: true,
		ProxyHint: "h",
		ProxyPath: "p",
		Extra:     []string{"Ze"},
	}
	df := d.toFlags()
	if !df.b || df.P != "h" || df.L != "p" || len(df.extra) != 1 || df.extra[0] != "Ze" {
		t.Fatalf("debug flags=%+v", df)
	}

	n := MetaNoopOpts{
		ProxyHint: "hn",
		ProxyPath: "ln",
		Extra:     []string{"Zn"},
	}
	if n.ProxyHint != "hn" || n.ProxyPath != "ln" || len(n.Extra) != 1 || n.Extra[0] != "Zn" {
		t.Fatalf("noop=%+v", n)
	}
	noError(t, n.validate())
}
