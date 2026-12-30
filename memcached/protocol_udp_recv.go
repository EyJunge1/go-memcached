package memcached

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// assembleUDP reassembles datagrams with wantID into a pooled payload box.
func assembleUDP(rr wireConn, wantID uint16, maxFragments int) (*[]byte, error) {
	const ownPayload = true
	box, _, err := assembleUDPPayload(rr, wantID, maxFragments, 0, ownPayload)
	return box, err
}

// assembleUDPPayload reassembles wantID. If own is false and the reply is a
// single fragment, payload is a view into the last datagram (valid until the
// next readDatagram or exchange end). Otherwise it is backed by the box.
func assembleUDPPayload(rr wireConn, wantID uint16, maxFragments, maxBytes int, own bool) (*[]byte, []byte, error) {
	if maxBytes <= 0 {
		maxBytes = udpAssemblyBudget(0, _singleKeyCount)
	}
	maxBytes = min(maxBytes, _maxUDPAssemblyBytes)
	if maxFragments <= 0 {
		maxFragments = udpFragmentCap(maxBytes)
	}
	var (
		box     *[]byte
		total   int
		got     int
		offStor [32]int
		lenStor [32]int
	)
	offs, lens := offStor[:0], lenStor[:0]
	borrowed := false
	if c, ok := rr.(*conn); ok {
		defer func() {
			if !borrowed {
				c.clearReadDatagram()
			}
		}()
	}
	for {
		dgram, err := rr.readDatagram()
		if err != nil {
			return udpAssembleFail(box, fmt.Errorf("udp datagram: %w", err))
		}
		// Without a complete ID, the datagram cannot be attributed to this reply.
		if len(dgram) < 2 || binary.BigEndian.Uint16(dgram[:2]) != wantID {
			continue
		}
		seq, tot, err := udpFragmentHeader(dgram, total, maxFragments)
		if err != nil {
			return udpAssembleFail(box, err)
		}
		payload := dgram[_udpHeaderSize:]
		if len(payload) > maxBytes {
			return udpAssembleFail(box, udpReplyBudgetError(maxBytes))
		}
		if tot == 1 {
			if !own {
				borrowed = true
				return nil, payload, nil
			}
			box = takeUDPBuf()
			*box = append(*box, payload...)
			return box, *box, nil
		}
		if box == nil {
			total = tot
			box = takeUDPBuf()
			offs, lens = udpFragmentSlots(total, offs, lens)
		}

		added, err := storeUDPFragment(box, offs, lens, seq, payload, maxBytes)
		if err != nil {
			return udpAssembleFail(box, err)
		}
		if added {
			got++
		}
		if got != total {
			continue
		}
		box = orderedUDPPayload(box, offs, lens)
		return box, *box, nil
	}
}

// Only size the index from the untrusted total. Grow the payload as bytes arrive.
func udpFragmentSlots(total int, offs, lens []int) ([]int, []int) {
	if total > cap(offs) {
		offs = make([]int, total)
		lens = make([]int, total)
	}
	lens = lens[:total]
	for i := range lens {
		lens[i] = -1
	}
	return offs[:total], lens
}

func udpFragmentHeader(dgram []byte, total, maxFragments int) (seq, tot int, err error) {
	if len(dgram) < _udpHeaderSize {
		return 0, 0, fmt.Errorf("short udp header: %w", ErrMalformedResponse)
	}
	if binary.BigEndian.Uint16(dgram[6:8]) != 0 {
		return 0, 0, fmt.Errorf("udp reserved must be 0: %w", ErrMalformedResponse)
	}
	seq = int(binary.BigEndian.Uint16(dgram[2:4]))
	tot = int(binary.BigEndian.Uint16(dgram[4:6]))
	if tot == 0 {
		return 0, 0, fmt.Errorf("invalid udp total: %w", ErrMalformedResponse)
	}
	if seq >= tot {
		return 0, 0, fmt.Errorf("udp sequence out of range: %w", ErrMalformedResponse)
	}
	if total != 0 && tot != total {
		return 0, 0, fmt.Errorf("udp total mismatch: %w", ErrMalformedResponse)
	}
	if tot > maxFragments {
		return 0, 0, fmt.Errorf("udp reply exceeds %d-fragment budget: %w", maxFragments, ErrNotSupported)
	}
	return seq, tot, nil
}

// A matching duplicate uses neither a fragment slot nor additional byte budget.
func storeUDPFragment(box *[]byte, offs, lens []int, seq int, payload []byte, maxBytes int) (bool, error) {
	if lens[seq] >= 0 {
		existing := (*box)[offs[seq] : offs[seq]+lens[seq]]
		if !bytes.Equal(existing, payload) {
			return false, fmt.Errorf("udp fragment conflict: %w", ErrMalformedResponse)
		}
		return false, nil
	}
	if len(payload) > maxBytes-len(*box) {
		return false, udpReplyBudgetError(maxBytes)
	}
	offs[seq] = len(*box)
	lens[seq] = len(payload)
	appendUDPFragment(box, payload)
	return true, nil
}

// appendUDPFragment can drop the old assembly backing array when it grows.
// No consumers have received a view of that array yet.
func appendUDPFragment(box *[]byte, payload []byte) {
	old := *box
	*box = append(old, payload...)
	if len(payload) > cap(old)-len(old) {
		clear(old)
	}
}

// orderedUDPPayload replaces the arrival-order box only when needed.
func orderedUDPPayload(box *[]byte, offs, lens []int) *[]byte {
	if udpArrivalInSeq(offs, lens) {
		return box
	}
	ord := takeUDPBuf()
	if cap(*ord) < len(*box) {
		*ord = make([]byte, 0, len(*box))
	}
	for i, off := range offs {
		*ord = append(*ord, (*box)[off:off+lens[i]]...)
	}
	putUDPBuf(box)
	return ord
}

// A reply over the local budget need not be malformed. The next UDP exchange
// uses another ID, so any unread fragments can be ignored without discarding the socket.
func udpReplyBudgetError(maxBytes int) error {
	return fmt.Errorf("udp reply exceeds %d-byte budget: %w", maxBytes, ErrNotSupported)
}

func udpAssembleFail(box *[]byte, err error) (*[]byte, []byte, error) {
	putUDPBuf(box)
	return nil, nil, err
}

func udpArrivalInSeq(offs, lens []int) bool {
	pos := 0
	for i := range offs {
		if offs[i] != pos {
			return false
		}
		pos += lens[i]
	}
	return true
}
