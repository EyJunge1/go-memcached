package memcached

import (
	"bytes"
	"time"
)

// MetaStatus is a two-letter meta reply (HD, VA, EN, NF, NS, EX, MN, ME).
type MetaStatus uint8

// MetaStatus constants are two-letter meta replies. Zero MetaStatus is
// unset/invalid (enums start at one).
const (
	// MetaStatusUnknown is an explicit unknown/malformed status token.
	MetaStatusUnknown MetaStatus = iota + 1
	// MetaStatusHD is wire HD (header/done without value body).
	MetaStatusHD
	// MetaStatusVA is wire VA (value).
	MetaStatusVA
	// MetaStatusEN is wire EN (miss / end).
	MetaStatusEN
	// MetaStatusNF is wire NF (not found).
	MetaStatusNF
	// MetaStatusNS is wire NS (not stored).
	MetaStatusNS
	// MetaStatusEX is wire EX (exists / CAS conflict).
	MetaStatusEX
	// MetaStatusMN is wire MN (noop / barrier).
	MetaStatusMN
	// MetaStatusME is wire ME (meta debug).
	MetaStatusME
)

// Err maps EN and NF to ErrNotFound, NS to ErrNotStored, and EX to ErrExists.
// Zero MetaStatus (unset/cleared) returns ErrMalformedResponse so callers that
// only check Status.Err() / MetaResult.Err() do not treat an empty slot as success.
// Success replies (HD, VA, MN, ME) return nil. MetaStatusUnknown and
// MetaStatusNotExecuted also return nil but do not indicate success;
// use MetaResult.Err to check the slot's execution error.
func (s MetaStatus) Err() error {
	switch s {
	case 0:
		return ErrMalformedResponse
	case MetaStatusEN, MetaStatusNF:
		return ErrNotFound
	case MetaStatusNS:
		return ErrNotStored
	case MetaStatusEX:
		return ErrExists
	case MetaStatusHD,
		MetaStatusVA,
		MetaStatusMN,
		MetaStatusME,
		MetaStatusUnknown,
		MetaStatusNotExecuted:
	}
	return nil
}

// String is the two-letter wire token, or "??" when the status is unknown.
func (s MetaStatus) String() string {
	switch s {
	case MetaStatusHD:
		return "HD"
	case MetaStatusVA:
		return "VA"
	case MetaStatusEN:
		return "EN"
	case MetaStatusNF:
		return "NF"
	case MetaStatusNS:
		return "NS"
	case MetaStatusEX:
		return "EX"
	case MetaStatusMN:
		return "MN"
	case MetaStatusME:
		return "ME"
	case MetaStatusUnknown, MetaStatusNotExecuted:
	}
	return "??"
}

// MetaResult is the outcome of a single meta command.
type MetaResult struct {
	err error
	// Item holds parsed tokens and optional value body.
	Item MetaItem
	// Status is the protocol outcome (HD/VA/EN/NF/…).
	Status MetaStatus
}

// Err returns a slot transport/parse error when set, otherwise Status.Err().
// This merge is a stable contract: callers that need the channels separately
// use TransportErr and Status.Err.
func (r MetaResult) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.Status.Err()
}

// TransportErr returns a slot transport or parse error when set, else nil.
// Protocol outcomes remain on Status / Status.Err; they are not returned here.
func (r MetaResult) TransportErr() error {
	return r.err
}

// metaStatusFromCD maps a two-letter meta status token to MetaStatus.
func metaStatusFromCD(cd []byte) MetaStatus {
	switch {
	case bytes.Equal(cd, _HDBytes):
		return MetaStatusHD
	case bytes.Equal(cd, _VABytes):
		return MetaStatusVA
	case bytes.Equal(cd, _ENBytes):
		return MetaStatusEN
	case bytes.Equal(cd, _NFBytes):
		return MetaStatusNF
	case bytes.Equal(cd, _NSBytes):
		return MetaStatusNS
	case bytes.Equal(cd, _EXBytes):
		return MetaStatusEX
	case bytes.Equal(cd, _MNBytes):
		return MetaStatusMN
	case bytes.Equal(cd, _MEBytes):
		return MetaStatusME
	default:
		return MetaStatusUnknown
	}
}

// metaResultFrom builds a MetaResult from item and status.
func metaResultFrom(item *MetaItem, status MetaStatus) MetaResult {
	if item == nil {
		return MetaResult{Status: status}
	}
	if status == 0 || status == MetaStatusUnknown {
		status = item.status
	}
	cp := *item
	cp.status = 0
	return MetaResult{
		Status: status,
		Item:   cp,
	}
}

// metaResultWithErr builds a MetaResult that also carries err.
func metaResultWithErr(item *MetaItem, status MetaStatus, err error) MetaResult {
	res := metaResultFrom(item, status)
	res.err = err
	return res
}

type (
	// MetaGetReturn chooses which tokens mg should echo (wire c/f/h/k/l/s/t/v).
	// The zero value requests the body. When selecting metadata, set Value
	// explicitly to receive the body too. Use NoValue for a header-only get.
	MetaGetReturn struct {
		// CAS requests wire c.
		CAS bool
		// EchoFlags requests wire f (flags echo); not MetaSetOpts.Flags (wire F).
		EchoFlags bool
		// HitBefore requests wire h.
		HitBefore bool
		// Key requests wire k.
		Key bool
		// LastAccess requests wire l.
		LastAccess bool
		// Size requests wire s.
		Size bool
		// TTL requests wire t (echo TTL).
		TTL bool
		// Value requests wire v (body).
		Value bool
		// NoValue omits v even when no metadata is selected. Combining it
		// with Value returns ErrInvalidArgument.
		NoValue bool
	}

	// MetaGetOpts is the flag set for mg.
	// ProxyHint/ProxyPath fields on meta options are wire P/L tokens ignored by
	// memcached and limited to 4 KiB each.
	// CompareCAS, Vivify (create-if-missing TTL), and TTL are pointers: nil drops the flag.
	// Recache is a duration: zero omits R.
	// Extra appends raw wire tokens after typed flags (escape hatch for new server flags).
	MetaGetOpts struct {
		// CompareCAS sets wire C; nil omits the flag.
		CompareCAS *uint64
		// NewCAS sets wire E; nil omits the flag.
		NewCAS *uint64
		// Vivify is create-if-missing TTL (wire N); nil omits the flag.
		Vivify *Exptime
		// TTL updates remaining TTL (wire T); nil omits the flag.
		TTL *Exptime
		// ProxyHint is wire P; ignored by memcached.
		ProxyHint string
		// ProxyPath is wire L; ignored by memcached.
		ProxyPath string
		// Opaque sets wire O (at most 32 bytes).
		Opaque []byte
		// Extra appends raw wire tokens after typed flags.
		Extra []string
		// Recache is the remaining-TTL window sent as R (seconds).
		// Zero drops the flag. It is not an item Exptime and has no 30-day split.
		Recache time.Duration
		// Return selects echo tokens (see MetaGetReturn).
		Return MetaGetReturn
		// BinaryKey sets wire b (base64 key on the wire).
		BinaryKey bool
		// Quiet suppresses misses (q) only for value gets without CompareCAS.
		// Batches automatically use q for those gets, regardless of Quiet.
		Quiet bool
		// NoLRUBump sets wire u.
		NoLRUBump bool
	}

	// MetaNoopOpts is the flag set for mn. ProxyHint and ProxyPath are ignored by the daemon.
	// In a batch, Noop adds its flags to the wave's mn barrier instead of sending a separate line.
	MetaNoopOpts struct {
		// ProxyHint is wire P on mn.
		ProxyHint string
		// ProxyPath is wire L on mn.
		ProxyPath string
		// Extra appends raw tokens to the standalone mn or the batch barrier.
		Extra []string
	}

	// MetaSetReturn chooses which tokens ms should echo (wire c/k/s).
	MetaSetReturn struct {
		// CAS requests wire c.
		CAS bool
		// Key requests wire k.
		Key bool
		// Size requests wire s.
		Size bool
	}

	// MetaSetOpts is the flag set for ms.
	// Extra appends raw wire tokens after typed flags.
	// Set TTL explicitly when re-applying a TTL read via MetaGetItem.
	// Text cas always sends exptime.
	MetaSetOpts struct {
		// CompareCAS sets wire C; nil omits the flag.
		CompareCAS *uint64
		// NewCAS sets wire E; nil omits the flag.
		NewCAS *uint64
		// TTL is wire T; nil only omits the flag. Ordinary set/replace may
		// default to no expiry rather than preserving the existing TTL.
		TTL *Exptime
		// Vivify is create-if-missing TTL (wire N); nil omits the flag.
		Vivify *Exptime
		// ProxyHint is wire P.
		ProxyHint string
		// ProxyPath is wire L.
		ProxyPath string
		// Opaque sets wire O.
		Opaque []byte
		// Extra appends raw wire tokens after typed flags.
		Extra []string
		// Flags sets client flags on the wire (F).
		Flags uint32
		// Return selects echo tokens (see MetaSetReturn).
		Return MetaSetReturn
		// BinaryKey sets wire b.
		BinaryKey bool
		// Invalidate sets wire I.
		Invalidate bool
		// Quiet suppresses success (q) on single calls, using mn for connection reuse.
		// Combining Quiet with any Return field is invalid, even in batches,
		// which always request mutation replies for per-slot outcomes.
		Quiet bool
		// Mode selects set/add/append/… (wire M). Zero is MetaSetModeSet.
		Mode MetaSetMode
	}

	// MetaDeleteReturn chooses which tokens md should echo (wire k).
	MetaDeleteReturn struct {
		// Key requests wire k.
		Key bool
	}

	// MetaDeleteOpts is the flag set for md.
	// Extra appends raw wire tokens after typed flags.
	MetaDeleteOpts struct {
		// CompareCAS sets wire C; nil omits the flag.
		CompareCAS *uint64
		// NewCAS sets wire E; nil omits the flag.
		NewCAS *uint64
		// TTL is wire T; nil omits the flag.
		TTL *Exptime
		// ProxyHint is wire P.
		ProxyHint string
		// ProxyPath is wire L.
		ProxyPath string
		// Opaque sets wire O.
		Opaque []byte
		// Extra appends raw wire tokens after typed flags.
		Extra []string
		// BinaryKey sets wire b.
		BinaryKey bool
		// Invalidate sets wire I.
		Invalidate bool
		// Return selects echo tokens.
		Return MetaDeleteReturn
		// Quiet suppresses success (q) on single calls, using mn for connection reuse.
		// Combining Quiet with any Return field is invalid, even in batches,
		// which always request mutation replies for per-slot outcomes.
		Quiet bool
		// RemoveValueOnly sets wire x.
		RemoveValueOnly bool
	}

	// MetaDebugOpts is the flag set for me.
	// Extra appends raw wire tokens after typed flags.
	MetaDebugOpts struct {
		// ProxyHint is wire P.
		ProxyHint string
		// ProxyPath is wire L.
		ProxyPath string
		// Extra appends raw wire tokens after typed flags.
		Extra []string
		// BinaryKey sets wire b.
		BinaryKey bool
	}

	// MetaArithmeticReturn chooses which tokens ma should echo (wire t/c/v/k).
	MetaArithmeticReturn struct {
		// TTL requests wire t.
		TTL bool
		// CAS requests wire c.
		CAS bool
		// Value requests wire v.
		Value bool
		// Key requests wire k.
		Key bool
	}

	// MetaArithmeticOpts is the flag set for ma.
	// Extra appends raw wire tokens after typed flags.
	MetaArithmeticOpts struct {
		// CompareCAS sets wire C; nil omits the flag.
		CompareCAS *uint64
		// NewCAS sets wire E; nil omits the flag.
		NewCAS *uint64
		// Vivify is create-if-missing TTL (wire N); nil omits the flag.
		Vivify *Exptime
		// Initial sets wire J; nil omits the flag.
		Initial *uint64
		// TTL is wire T; nil omits the flag.
		TTL *Exptime
		// ProxyHint is wire P.
		ProxyHint string
		// ProxyPath is wire L.
		ProxyPath string
		// Opaque sets wire O.
		Opaque []byte
		// Extra appends raw wire tokens after typed flags.
		Extra []string
		// Return selects echo tokens.
		Return MetaArithmeticReturn
		// BinaryKey sets wire b.
		BinaryKey bool
		// Mode selects incr/decr (wire M). Zero is MetaArithmeticModeIncr.
		Mode MetaArithmeticMode
		// Quiet suppresses success (q) on single calls, using mn for connection reuse.
		// Combining Quiet with any Return field is invalid, even in batches,
		// which always request mutation replies for per-slot outcomes.
		Quiet bool
	}

	// MetaOp is one step in Meta().Batch. Batch writes into a caller dst
	// of the same length. Request Key is snapshotted at encode; Body is borrowed
	// until Batch returns (PreparedMetaBatch.RunValues borrows per-run set
	// bodies). Response Key is only filled when Return.Key is set. Multi helpers
	// pass Key/Body through to Batch without retaining them after the call.
	// MetaDeferred copies Key/Body/Opaque/Extra at enqueue. Exactly one of Get,
	// Set, Delete, Arithmetic, or Noop must be set. Debug (me) cannot be batched.
	// Batch Noop adds ProxyHint, ProxyPath and Extra to the wave's mn barrier.
	MetaOp struct {
		// Get, when non-nil, runs mg with these flags.
		Get *MetaGetOpts
		// Set, when non-nil, runs ms with these flags.
		Set *MetaSetOpts
		// Delete, when non-nil, runs md with these flags.
		Delete *MetaDeleteOpts
		// Arithmetic, when non-nil, runs ma with these flags.
		Arithmetic *MetaArithmeticOpts
		// Noop, when non-nil, configures the batch barrier only (no mn line).
		Noop *MetaNoopOpts
		// Key is the item key for this step.
		Key []byte
		// Body is the set payload when Set is non-nil (borrowed until Batch returns).
		Body []byte
		// Delta is the arithmetic delta when Arithmetic is non-nil.
		Delta uint64
	}
)

// MetaGetValue returns MetaGetOpts flags that request the value body (wire v).
// Prefer MetaGetOpts literals for additional flags, or MetaGetItem for CAS-ready reads.
func MetaGetValue() MetaGetOpts {
	return MetaGetOpts{Return: MetaGetReturn{Value: true}}
}

// MetaGetItem returns Value+CAS+Flags+TTL (wire v, c, f, t).
// To re-apply the observed TTL on a CAS write, check MetaItem.HasTTL before
// converting MetaItem.TTL with ExptimeFromEcho and setting MetaSetOpts.TTL explicitly.
// Omitting T does not guarantee TTL preservation. Text cas always sends exptime.
// Protocol misses/conflicts stay on dst (method error nil); see MetaClient.Get.
func MetaGetItem() MetaGetOpts {
	return MetaGetOpts{Return: MetaGetReturn{Value: true, CAS: true, EchoFlags: true, TTL: true}}
}
