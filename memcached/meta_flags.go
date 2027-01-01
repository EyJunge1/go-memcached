package memcached

import (
	"fmt"
)

// toFlags maps MetaGetOpts onto the mg wire flags.
func (f MetaGetOpts) toFlags() metaGetFlags {
	out := metaGetFlags{
		b: f.BinaryKey,
		c: f.Return.CAS,
		f: f.Return.EchoFlags,
		h: f.Return.HitBefore,
		k: f.Return.Key,
		l: f.Return.LastAccess,
		q: f.Quiet,
		s: f.Return.Size,
		t: f.Return.TTL,
		u: f.NoLRUBump,
		v: f.Return.Value || f.Return == (MetaGetReturn{}),
	}
	applyOpaque(f.Opaque, &out.O, &out.Oset, &out.Otoken, &out.OtokenSet)
	if f.CompareCAS != nil {
		out.C = *f.CompareCAS
		out.Cset = true
	}
	if f.NewCAS != nil {
		out.E = *f.NewCAS
		out.Eset = true
	}
	if f.Vivify != nil {
		out.N = expiryToken(*f.Vivify)
		out.Nset = true
	}
	if tok, ok := recacheToken(f.Recache); ok {
		out.R = tok
		out.Rset = true
	}
	if f.TTL != nil {
		out.T = expiryToken(*f.TTL)
		out.Tset = true
	}
	out.P = f.ProxyHint
	out.L = f.ProxyPath
	out.extra = f.Extra
	return out
}

// validate checks the options before encoding mg.
func (f MetaGetOpts) validate() error {
	if f.Return.Value && f.Return.NoValue {
		return fmt.Errorf(
			"meta get Value and NoValue are mutually exclusive: %w",
			ErrInvalidArgument,
		)
	}
	if err := validMetaHints(f.ProxyHint, f.ProxyPath); err != nil {
		return err
	}
	if err := validMetaExtras(f.Extra); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.Vivify); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.TTL); err != nil {
		return err
	}
	if f.Recache == 0 {
		return nil
	}
	if _, ok := recacheToken(f.Recache); !ok {
		return fmt.Errorf("recache window: %w", ErrInvalidArgument)
	}
	return nil
}

// toFlags maps MetaSetOpts onto the ms wire flags.
func (f MetaSetOpts) toFlags() metaSetFlags {
	out := metaSetFlags{
		b: f.BinaryKey,
		c: f.Return.CAS,
		F: f.Flags,
		I: f.Invalidate,
		k: f.Return.Key,
		q: f.Quiet,
		s: f.Return.Size,
		M: f.Mode,
	}
	applyOpaque(f.Opaque, &out.O, &out.Oset, &out.Otoken, &out.OtokenSet)
	if f.CompareCAS != nil {
		out.C = *f.CompareCAS
		out.Cset = true
	}
	if f.NewCAS != nil {
		out.E = *f.NewCAS
		out.Eset = true
	}
	if f.TTL != nil {
		out.T = expiryToken(*f.TTL)
		out.Tset = true
	}
	if f.Vivify != nil {
		out.N = expiryToken(*f.Vivify)
		out.Nset = true
	}
	out.P = f.ProxyHint
	out.L = f.ProxyPath
	out.extra = f.Extra
	return out
}

// validate checks MetaSetOpts proxy hints, Extra tokens, expiry tokens, and that N is only set for append or prepend.
func (f MetaSetOpts) validate() error {
	if err := validMetaHints(f.ProxyHint, f.ProxyPath); err != nil {
		return err
	}
	if err := validMetaExtras(f.Extra); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.TTL); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.Vivify); err != nil {
		return err
	}
	if f.Vivify != nil && f.Mode != MetaSetModeAppend && f.Mode != MetaSetModePrepend {
		return fmt.Errorf("ms N requires append or prepend: %w", ErrInvalidArgument)
	}
	return nil
}

// toFlags maps MetaDeleteOpts onto the md wire flags.
func (f MetaDeleteOpts) toFlags() metaDeleteFlags {
	out := metaDeleteFlags{
		b: f.BinaryKey,
		I: f.Invalidate,
		k: f.Return.Key,
		q: f.Quiet,
		x: f.RemoveValueOnly,
	}
	applyOpaque(f.Opaque, &out.O, &out.Oset, &out.Otoken, &out.OtokenSet)
	if f.CompareCAS != nil {
		out.C = *f.CompareCAS
		out.Cset = true
	}
	if f.NewCAS != nil {
		out.E = *f.NewCAS
		out.Eset = true
	}
	if f.TTL != nil {
		out.T = expiryToken(*f.TTL)
		out.Tset = true
	}
	out.P = f.ProxyHint
	out.L = f.ProxyPath
	out.extra = f.Extra
	return out
}

// validate checks MetaDeleteOpts proxy hints, Extra tokens, expiry tokens, and that T requires invalidate.
func (f MetaDeleteOpts) validate() error {
	if err := validMetaHints(f.ProxyHint, f.ProxyPath); err != nil {
		return err
	}
	if err := validMetaExtras(f.Extra); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.TTL); err != nil {
		return err
	}
	if f.TTL != nil && !f.Invalidate {
		return fmt.Errorf("md T requires invalidate: %w", ErrInvalidArgument)
	}
	return nil
}

// toFlags maps MetaArithmeticOpts onto the ma wire flags.
func (f MetaArithmeticOpts) toFlags() metaArithmeticFlags {
	out := metaArithmeticFlags{
		b: f.BinaryKey,
		q: f.Quiet,
		t: f.Return.TTL,
		c: f.Return.CAS,
		v: f.Return.Value,
		k: f.Return.Key,
		M: f.Mode,
	}
	applyOpaque(f.Opaque, &out.O, &out.Oset, &out.Otoken, &out.OtokenSet)
	if f.CompareCAS != nil {
		out.C = *f.CompareCAS
		out.Cset = true
	}
	if f.NewCAS != nil {
		out.E = *f.NewCAS
		out.Eset = true
	}
	if f.Vivify != nil {
		out.N = expiryToken(*f.Vivify)
		out.Nset = true
	}
	if f.Initial != nil {
		out.J = *f.Initial
		out.Jset = true
	}
	if f.TTL != nil {
		out.T = expiryToken(*f.TTL)
		out.Tset = true
	}
	out.P = f.ProxyHint
	out.L = f.ProxyPath
	out.extra = f.Extra
	return out
}

// validate checks MetaArithmeticOpts proxy hints, Extra tokens, expiry tokens, rejects Quiet with
// Return.Value, and requires Vivify when Initial is set.
func (f MetaArithmeticOpts) validate() error {
	if err := validMetaHints(f.ProxyHint, f.ProxyPath); err != nil {
		return err
	}
	if err := validMetaExtras(f.Extra); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.TTL); err != nil {
		return err
	}
	if err := validateOptionalExptime(f.Vivify); err != nil {
		return err
	}
	if f.Quiet && f.Return.Value {
		return fmt.Errorf("ma q+v: %w", ErrInvalidArgument)
	}
	if f.Initial != nil && f.Vivify == nil {
		return fmt.Errorf("ma J requires auto-create: %w", ErrInvalidArgument)
	}
	return nil
}

// toFlags maps MetaDebugOpts onto the me wire flags.
func (f MetaDebugOpts) toFlags() metaDebugFlags {
	return metaDebugFlags{b: f.BinaryKey, P: f.ProxyHint, L: f.ProxyPath, extra: f.Extra}
}

// validate checks MetaDebugOpts proxy hints and Extra tokens.
func (f MetaDebugOpts) validate() error {
	if err := validMetaHints(f.ProxyHint, f.ProxyPath); err != nil {
		return err
	}
	return validMetaExtras(f.Extra)
}

// validate checks MetaNoopOpts proxy hints and Extra tokens.
func (f MetaNoopOpts) validate() error {
	if err := validMetaHints(f.ProxyHint, f.ProxyPath); err != nil {
		return err
	}
	return validMetaExtras(f.Extra)
}

func applyOpaque(
	token []byte,
	flagsO *uint64,
	flagsOset *bool,
	flagsTok *string,
	flagsTokSet *bool,
) {
	if len(token) == 0 {
		return
	}
	// Numeric opaques stay on []byte to avoid a string conversion.
	if v, err := parseUintFromBytes(token); err == nil && opaqueIsCanonical(token, v) {
		*flagsO = v
		*flagsOset = true
		return
	}
	*flagsTok = string(token)
	*flagsTokSet = true
}
