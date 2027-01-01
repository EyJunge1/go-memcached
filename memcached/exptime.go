package memcached

import (
	"fmt"
	"math"
	"time"
)

// Exptime is the item expiry token on the wire.
// 0 is no expiry (ExptimeNever), 1–2592000 are relative seconds, larger values
// are Unix time up to MaxInt32. The only legal negative token is
// ExptimeImmediate (-1); other negatives are rejected by validateExptime.
type Exptime int64

const (
	// ExptimeNever leaves the item without an expiry.
	ExptimeNever Exptime = 0
	// ExptimeImmediate expires the item at once. The client sends -1.
	ExptimeImmediate Exptime = -1

	_maxRelativeExpirySecs int64 = 2592000

	_maxRelativeExpiry = 30 * 24 * time.Hour
)

// ExptimeFromEcho maps an observed meta TTL echo onto a wire Exptime.
// Check MetaItem.HasTTL before passing MetaItem.TTL: an omitted TTL is not
// an echo of zero. The echo uses -1s for never and 0s for immediate expiry.
func ExptimeFromEcho(d time.Duration) Exptime {
	switch {
	case d < 0:
		return ExptimeNever
	case d == 0:
		return ExptimeImmediate
	default:
		return ExptimeFromDuration(d)
	}
}

// ExptimeFromDuration converts a duration to Exptime under the protocol 30-day split.
// Durations that become Unix times above MaxInt32 still return a value;
// encode paths reject them via validateExptime.
func ExptimeFromDuration(d time.Duration) Exptime {
	return relAt(d, time.Now())
}

// ExptimeFromTime encodes t as a Unix-timestamp Exptime. Times inside the 30-day
// relative window are rejected so the server cannot read them as a TTL.
// Values above math.MaxInt32 are rejected because wire Unix expiry is 32-bit.
func ExptimeFromTime(t time.Time) (Exptime, error) {
	u := t.Unix()
	if u <= _maxRelativeExpirySecs {
		return 0, fmt.Errorf(
			"unix expiry must be > %d: %w",
			_maxRelativeExpirySecs,
			ErrInvalidArgument,
		)
	}
	if u > math.MaxInt32 {
		return 0, fmt.Errorf("unix expiry exceeds 32-bit: %w", ErrInvalidArgument)
	}
	return Exptime(u), nil
}

// validateExptime rejects tokens that cannot be represented as protocol
// expiry: only -1, 0, relative 1..2592000, or Unix 2592001..MaxInt32.
func validateExptime(e Exptime) error {
	switch {
	case e == ExptimeImmediate, e == ExptimeNever:
		return nil
	case e > 0 && int64(e) <= math.MaxInt32:
		return nil
	default:
		return fmt.Errorf("exptime out of 32-bit wire range: %w", ErrInvalidArgument)
	}
}

// validateOptionalExptime validates e when set; nil is a no-op.
func validateOptionalExptime(e *Exptime) error {
	if e == nil {
		return nil
	}
	return validateExptime(*e)
}

// relAt is ExptimeFromDuration with an explicit now (tests inject a fixed time).
func relAt(d time.Duration, now time.Time) Exptime {
	switch {
	case d == 0:
		return ExptimeNever
	case d < 0:
		return ExptimeImmediate
	case d < time.Second:
		return 1
	case d > _maxRelativeExpiry:
		return Exptime(now.Add(d).Unix())
	default:
		return Exptime(d / time.Second)
	}
}

// expiryToken returns the integer sent on the wire for this Exptime.
// Callers must validateExptime first.
func expiryToken(e Exptime) int64 {
	return int64(e)
}

// recacheToken turns a remaining-TTL window into relative seconds.
// This is not an item Exptime and must not use ExptimeFromDuration: a window longer than
// 30 days stays relative (mg R compares remaining TTL). Zero and negative
// omit the flag (ok=false). Sub-second windows become 1.
func recacheToken(d time.Duration) (int64, bool) {
	if d <= 0 {
		return 0, false
	}
	secs := max(int64(d/time.Second), 1)
	return secs, true
}
