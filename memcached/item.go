package memcached

import "time"

type (
	// GetResult is one index-aligned Get/GetMulti slot.
	// Found distinguishes a hit from a miss; an empty stored value is Found with
	// len(Value)==0. GetMulti does not copy the key — use keys[i].
	//
	// Reusing the same slot is intended. Value stays valid until this slot is
	// filled again. If Value has enough cap, Get/GetMulti writes into that buffer
	// and the previous slice header that shared it becomes invalid.
	GetResult struct {
		// Value is the stored body; valid until this slot is filled again.
		Value []byte
		// CAS is set when ReturnCAS / gets / gats was requested.
		CAS uint64
		// Flags are the client flags from the VALUE line.
		Flags uint32
		// Found is true on a hit (including empty stored values).
		Found bool
	}

	// Item is the Store / Pipeline.Store payload.
	// On Client.Store, Key and Value are borrowed for the call. On Pipeline.Store,
	// Key is copied at enqueue; Value is borrowed until Pipeline.Run returns.
	// Do not mutate borrowed buffers concurrently with the call.
	// PreparedBatch copies default values at Prepare; RunValues borrows per-run bodies.
	// Meta().Store and MetaDeferred.Store map TTL to MetaSetOpts.TTL and ignore Extra.
	Item struct {
		// Key is the item key (borrowed for the call; see type docs).
		Key []byte
		// Value is the stored body (borrowed for the call; see type docs).
		Value []byte
		// Extra appends raw wire tokens before noreply (escape hatch for new server options).
		Extra []string
		// TTL is the wire expiry: relative seconds or an absolute Unix timestamp.
		// Zero means no expiry. See ExptimeFromDuration and ExptimeFromTime.
		TTL Exptime
		// CAS is sent only when Mode is StoreModeCAS.
		CAS uint64
		// Flags are opaque client flags on the wire.
		Flags uint32
		// Mode selects set/add/replace/append/prepend/cas (zero is StoreModeSet).
		Mode StoreMode
		// NoReply sends text noreply and discards the connection after the write.
		// Pipeline.Store and Session.Store reject it. Meta().Store uses quiet
		// with a barrier and keeps the connection. Deferred and multi stores
		// ignore NoReply so every mutation receives a status.
		NoReply bool
	}

	// MetaItem is a parsed mg, ms, md, ma, or mn reply.
	// Key, Value, Opaque, and WireKey may reuse their backing buffers. Copy
	// any bytes you need to keep before filling this destination slot again.
	//
	// When decoding a single reply, the client detaches overlapping buffers
	// as needed. Batch and prepared operations reject overlapping buffers
	// within or across slots with ErrInvalidArgument before I/O. Overlap is
	// measured by capacity, even for zero-length slices.
	MetaItem struct {
		// Key is the decoded key when requested (k); may be empty on quiet replies.
		// Valid until this slot is filled again (cap-reuse).
		Key []byte
		// Value is the requested body (v) or a copy of a successful GetOrFill
		// fill. It is valid until this slot is filled again.
		Value []byte

		// Opaque is the O token (at most 32 bytes). Valid until this slot is filled
		// again (cap-reuse).
		Opaque []byte
		// WireKey is the k token as the server sent it (may be Base64).
		// Valid until this slot is filled again (cap-reuse).
		WireKey []byte

		// CAS is the c token. Ask for it with MetaGetOpts.Return.CAS or MetaSetOpts.Return.CAS.
		CAS uint64
		// TTL is the t token as a duration, valid only when HasTTL is true.
		// -1*time.Second means never; 0 means no whole seconds remain.
		// Re-apply an observed TTL with ExptimeFromEcho, not ExptimeFromDuration.
		TTL time.Duration
		// LastAccess is the l token (time since last use).
		LastAccess time.Duration
		// Size is the s token on success.
		Size      uint64
		opaqueNum uint64
		// Flags is the f token, if echoed by the server.
		Flags uint32
		// HasTTL reports whether the reply contained the t token.
		HasTTL bool
		// HitBefore is the h token.
		HitBefore bool
		// Won is set when this client won the Recache race (flag W).
		Won bool
		// Stale is flag X.
		Stale bool
		// RecacheBusy is flag Z (another client already won).
		RecacheBusy bool
		// CASMatched is true only when MetaGetOpts.CompareCAS is non-nil,
		// the request includes v (also by default), and the server replies HD.
		CASMatched bool
		// KeyBase64 is set when the server sent the key in Base64 (b).
		KeyBase64    bool
		status       MetaStatus
		gotHD        bool
		hasOpaqueNum bool
	}

	// MetaItemDebug is a parsed me reply.
	// Cap-reuse: Key, WireKey, and Fields Key/Value stay valid only until this
	// destination is filled again (same rule as MetaItem.Value).
	MetaItemDebug struct {
		// Key is decoded when the request set BinaryKey.
		// Valid until this destination is filled again (cap-reuse).
		Key []byte
		// WireKey is the ME key token as received.
		// Valid until this destination is filled again (cap-reuse).
		WireKey []byte
		// Fields holds me pairs that are not one of the six typed keys.
		// Reusing dst keeps Key/Value caps; each Field's slices are valid until
		// this destination is filled again.
		Fields []DebugField
		// TTL is exp; -1*time.Second means never expires.
		TTL time.Duration
		// LastAccess is la (time since last use).
		LastAccess time.Duration
		// CAS is the item CAS from me.
		CAS uint64
		// SlabClassID is cls.
		SlabClassID uint64
		// Size is the item size.
		Size uint64
		// Status is the ME/NF status token.
		Status MetaStatus
		// KeyBase64 is set when the server sent the key in Base64.
		KeyBase64 bool
		// HitBefore is fetch (item was accessed before).
		HitBefore bool
	}

	// DebugField is one unknown me key=value pair.
	DebugField struct {
		// Key is the me field name; valid until the parent MetaItemDebug is refilled.
		Key []byte
		// Value is the me field value; valid until the parent MetaItemDebug is refilled.
		Value []byte
	}

	// Stat is one STAT name/value pair. Cap-reuse: Name and Value stay valid
	// only until that destination slot is filled again. Reusing dst keeps caps.
	Stat struct {
		// Name is the STAT key; valid until this slot is filled again.
		Name []byte
		// Value is the STAT value; valid until this slot is filled again.
		Value []byte
	}
)

// Err is the error for Status, if any.
func (d MetaItemDebug) Err() error {
	return d.Status.Err()
}
