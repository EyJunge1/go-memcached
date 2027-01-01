package memcached

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestValidMetaExtras(t *testing.T) {
	noError(t, validMetaExtras(nil))
	noError(t, validMetaExtras([]string{"Z1", "Y"}))
	isErrorIs(t, validMetaExtras([]string{""}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"bad tok"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"q"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"b1"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"Otok"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"P"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"T30"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"v"}), ErrInvalidArgument)
	isErrorIs(t, validMetaExtras([]string{"F1"}), ErrInvalidArgument)
}

func TestValidTextExtras(t *testing.T) {
	noError(t, validTextExtras(nil))
	noError(t, validTextExtras([]string{"foo", "bar"}))
	isErrorIs(t, validTextExtras([]string{""}), ErrInvalidArgument)
	isErrorIs(t, validTextExtras([]string{"a b"}), ErrInvalidArgument)
	isErrorIs(t, validTextExtras([]string{"noreply"}), ErrInvalidArgument)
	isErrorIs(t, validTextExtras([]string{"NoReply"}), ErrInvalidArgument)
}

func TestExtraAdminAndCrawlerTokenBounds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		valid func(string) error
	}{
		{"text extra", func(s string) error { return validTextExtras([]string{s}) }},
		{"meta extra", func(s string) error { return validMetaExtras([]string{s}) }},
		{"admin selector", validAdminToken},
		{"crawler selector", validCrawlerSelector},
		{"crawler classes", validCrawlClasses},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := strings.Repeat("1,", _maxWireTokenBytes/2-1) + "11"
			noError(t, tc.valid(limit))
			err := tc.valid(limit + "1")
			isErrorIs(t, err, ErrInvalidArgument)
			lessOrEqual(t, len(errText(t, err)), 100)
		})
	}
}

func TestBuildAdminLineRejectsInvalidToken(t *testing.T) {
	const command, subcommand = "lru", "mode"
	const noReply = false
	for _, arg := range []string{"two words", "has\x7fcontrol", strings.Repeat("a", _maxWireTokenBytes+1)} {
		req, resp, err := buildAdminLine(command, nil, noReply, subcommand, arg)
		isErrorIs(t, err, ErrInvalidArgument)
		isNil(t, req)
		isNil(t, resp)
	}
}

func TestMetaGetExtraEncoding(t *testing.T) {
	f := MetaGetOpts{Return: MetaGetReturn{Value: true, CAS: true}, Extra: []string{"Z1", "Y"}}
	noError(t, f.validate())
	flags := f.toFlags()
	req, _, err := buildMetaGetCommand([]byte("k"), &flags)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseReqAndResp(req, nil)
	if !bytes.HasSuffix(req.raw, []byte("c v Z1 Y\r\n")) &&
		!bytes.Contains(req.raw, []byte(" c v Z1 Y\r\n")) {
		// Flag order is fixed in writeMetaGet: c before v, extras last.
		idxC := bytes.Index(req.raw, []byte("c "))
		idxV := bytes.Index(req.raw, []byte("v "))
		idxZ := bytes.Index(req.raw, []byte("Z1"))
		idxY := bytes.Index(req.raw, []byte("Y"))
		if idxC < 0 || idxV < 0 || idxZ < 0 || idxY < 0 || idxC >= idxV || idxV >= idxZ ||
			idxZ >= idxY {
			t.Fatalf("unexpected wire %q", req.raw)
		}
	}
}

func TestMetaGetExtraRejectsFraming(t *testing.T) {
	err := MetaGetOpts{Extra: []string{"q"}}.validate()
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("got %v", err)
	}
}

func TestTextStoreExtraBeforeNoreply(t *testing.T) {
	const noReply = true
	req, resp, err := buildStorageCommand(
		_SetBytes,
		[]byte("k"),
		[]byte("v"),
		0,
		ExptimeNever,
		[]string{"foo"},
		noReply,
	)
	req, resp = mustBuildPair(t, req, resp, err)
	defer releaseReqAndResp(req, resp)
	want := []byte("set k 0 0 1 foo noreply\r\n")
	if !bytes.Equal(req.raw, want) {
		t.Fatalf("got %q want %q", req.raw, want)
	}
}

func TestTextGetExtraAfterKeys(t *testing.T) {
	req, err := encodeGetsCommand("get", []string{"foo"}, []byte("a"), []byte("b"))
	req = mustBuildReq(t, req, err)
	defer releaseReqAndResp(req, nil)
	want := []byte("get a b foo\r\n")
	if !bytes.Equal(req.raw, want) {
		t.Fatalf("got %q want %q", req.raw, want)
	}
}

func TestTextDeleteExtraBeforeNoreply(t *testing.T) {
	req, resp, err := buildDeleteCommand([]byte("k"), []string{"x"}, true)
	req, resp = mustBuildPair(t, req, resp, err)
	defer releaseReqAndResp(req, resp)
	want := []byte("delete k x noreply\r\n")
	if !bytes.Equal(req.raw, want) {
		t.Fatalf("got %q want %q", req.raw, want)
	}
}

func TestTextIncrExtra(t *testing.T) {
	const delta = 2
	req, resp, err := buildArithmeticCommand("incr", []byte("n"), delta, []string{"foo"})
	req, resp = mustBuildPair(t, req, resp, err)
	defer releaseReqAndResp(req, resp)
	want := []byte("incr n 2 foo\r\n")
	if !bytes.Equal(req.raw, want) {
		t.Fatalf("got %q want %q", req.raw, want)
	}
}

func TestStoreRejectsNoreplyExtra(t *testing.T) {
	c := &Client{}
	err := c.Store(
		context.TODO(),
		Item{Key: []byte("k"), Value: []byte("v"), Extra: []string{"noreply"}},
	)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("got %v", err)
	}
}

func TestPipelineDeleteTouchIncrExtraEncoding(t *testing.T) {
	const delta = 1
	p := (&Client{}).Pipeline()
	var n uint64
	p.Delete([]byte("k"), MutateOpts{Extra: []string{"x"}}, nil).
		Touch([]byte("k"), ExptimeFromDuration(0), MutateOpts{Extra: []string{"y"}}, nil).
		Incr([]byte("n"), delta, &n, ArithmeticOpts{Extra: []string{"z"}}, nil)
	if len(p.ops) != 3 {
		t.Fatalf("ops=%d", len(p.ops))
	}
	if !bytes.Equal(p.ops[0].req.raw, []byte("delete k x\r\n")) {
		t.Fatalf("delete wire %q", p.ops[0].req.raw)
	}
	if !bytes.Equal(p.ops[1].req.raw, []byte("touch k 0 y\r\n")) {
		t.Fatalf("touch wire %q", p.ops[1].req.raw)
	}
	if !bytes.Equal(p.ops[2].req.raw, []byte("incr n 1 z\r\n")) {
		t.Fatalf("incr wire %q", p.ops[2].req.raw)
	}
}

func TestPipelineRejectsQuietMutate(t *testing.T) {
	p := (&Client{}).Pipeline().Delete([]byte("k"), MutateOpts{NoReply: true}, nil)
	if len(p.errs) == 0 || !errors.Is(p.errs[0], ErrInvalidArgument) {
		t.Fatalf("errs=%v", p.errs)
	}
}
