package memcached

import (
	"bytes"
	"math"
	"sync"
)

// PoolStat is one node's connection-pool occupancy and reuse counters.
// Server/Total/Idle are the SemVer-sensitive occupancy Compat-Set for otel gauges.
type PoolStat struct {
	// Server is the node this row describes.
	Server Server
	// Total counts idle and in-use connections plus slots reserved for pending dials.
	Total int
	// Idle is connections currently in the idle pool.
	Idle int
	// MaxOpen is the configured open cap.
	MaxOpen int
	// MaxIdle is the configured idle cap.
	MaxIdle int
	// IdleHits counts LIFO idle reuse.
	IdleHits int64
	// IdleMisses counts dials when no idle conn was available.
	IdleMisses int64
	// Evicted counts conns closed at idle cap, max age, or max lifetime.
	Evicted int64
}

// PoolStats reports pool occupancy for each configured node. Members that
// have never been dialed are skipped.
func (c *Client) PoolStats() []PoolStat {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]PoolStat, 0, len(c.connPools))
	for _, addr := range c.addrs {
		if addr == nil {
			continue
		}
		pool, ok := c.connPools[addr.id()]
		if !ok {
			continue
		}
		s := pool.stats()
		out = append(out, PoolStat{
			Server:     addrToServer(addr),
			Total:      s.TotalConns,
			Idle:       s.IdleConns,
			MaxOpen:    s.MaxOpen,
			MaxIdle:    s.MaxIdle,
			IdleHits:   s.IdleHits,
			IdleMisses: s.IdleMisses,
			Evicted:    s.closedIdleCap + s.closedIdleAge + s.closedLifetime,
		})
	}
	return out
}

// nsKey prefixes key with Config.Cluster.Namespace.
// The box must be adopted by a request or returned with putBuilderBox.
func (c *Client) nsKey(key []byte) (wired []byte, box *[]byte) {
	if len(key) == 0 || c == nil || c.rt == nil || len(c.rt.nsPrefix) == 0 {
		return key, nil
	}
	if len(key) > _maxKeySize-len(c.rt.nsPrefix) {
		return nil, nil // Existing wire-key validation reports ErrInvalidKey.
	}
	need := len(c.rt.nsPrefix) + len(key)
	box = takeBuilderBox()
	buf := (*box)[:0]
	if cap(buf) < need {
		buf = make([]byte, 0, need)
	}
	buf = append(buf, c.rt.nsPrefix...)
	buf = append(buf, key...)
	*box = buf
	return buf, box
}

// stripNS removes the configured namespace from a returned key.
func (c *Client) stripNS(key []byte) []byte {
	if key == nil {
		return nil
	}
	if c == nil || c.rt == nil || len(c.rt.nsPrefix) == 0 {
		return key
	}
	if !bytes.HasPrefix(key, c.rt.nsPrefix) {
		return key
	}
	return key[len(c.rt.nsPrefix):]
}

// wireGetKeys prefixes keys with the namespace when one is configured.
// The caller must defer releaseWiredGetKeys(box, hdrp). On error both are nil.
func (c *Client) wireGetKeys(
	keys [][]byte,
) (wired [][]byte, box *[]byte, hdrp *[][]byte, err error) {
	if !c.hasNS() {
		for _, key := range keys {
			if err := validateKeyAndValue(key, nil); err != nil {
				return nil, nil, nil, err
			}
		}
		return keys, nil, nil, nil
	}
	prefix := c.rt.nsPrefix
	n := len(keys)
	need, ok := namespacePrefixSize(len(prefix), n)
	if !ok {
		return nil, nil, nil, ErrInvalidKey
	}
	for _, key := range keys {
		if len(key) > _maxKeySize-len(prefix) || len(key) > math.MaxInt-need {
			return nil, nil, nil, ErrInvalidKey
		}
		if err := validateKeyAndValue(key, nil); err != nil {
			return nil, nil, nil, err
		}
		need += len(key)
	}
	box = takeBuilderBox()
	buf := (*box)[:0]
	if cap(buf) < need {
		buf = make([]byte, 0, need)
	}
	hdrp, ok = _nsHdrPool.Get().(*[][]byte)
	if !ok || hdrp == nil {
		hdrp = newNamespaceHeaders()
	}
	if cap(*hdrp) < n {
		*hdrp = make([][]byte, n)
	}
	*hdrp = (*hdrp)[:n]
	hdr := *hdrp
	for i, key := range keys {
		start := len(buf)
		buf = append(buf, prefix...)
		buf = append(buf, key...)
		hdr[i] = buf[start:]
	}
	*box = buf
	return hdr, box, hdrp, nil
}

// namespacePrefixSize checks the product before it can overflow int on any architecture.
func namespacePrefixSize(prefixLen, n int) (int, bool) {
	if prefixLen != 0 && n > math.MaxInt/prefixLen {
		return 0, false
	}
	return prefixLen * n, true
}

func newNamespaceHeaders() *[][]byte {
	const initialKeyCapacity = 8
	headers := make([][]byte, 0, initialKeyCapacity)
	return &headers
}

var _nsHdrPool = sync.Pool{
	New: func() any { return newNamespaceHeaders() },
}

func releaseWiredGetKeys(box *[]byte, hdrp *[][]byte) {
	if hdrp != nil {
		clear(*hdrp)
		*hdrp = (*hdrp)[:0]
		_nsHdrPool.Put(hdrp)
	}
	if box != nil {
		clear(*box)
		putBuilderBox(box)
	}
}
