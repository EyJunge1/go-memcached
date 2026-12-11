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
		maxBytes = udpAssemblyBudget(0, 1)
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
	offs := offStor[:0]
	lens := lenStor[:0]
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
		if len(dgram) < _udpHeaderSize {
			return udpAssembleFail(box, fmt.Errorf("short udp header: %w", ErrMalformedResponse))
		}
		if binary.BigEndian.Uint16(dgram[6:8]) != 0 {
			return udpAssembleFail(box, fmt.Errorf("udp reserved must be 0: %w", ErrMalformedResponse))
		}
		seq := int(binary.BigEndian.Uint16(dgram[2:4]))
		tot := int(binary.BigEndian.Uint16(dgram[4:6]))
		if tot == 0 {
			return udpAssembleFail(box, fmt.Errorf("invalid udp total: %w", ErrMalformedResponse))
		}
		if seq >= tot {
			return udpAssembleFail(box, fmt.Errorf("udp sequence out of range: %w", ErrMalformedResponse))
		}
		if total != 0 && tot != total {
			return udpAssembleFail(box, fmt.Errorf("udp total mismatch: %w", ErrMalformedResponse))
		}
		if tot > maxFragments {
			return udpAssembleFail(box, fmt.Errorf("udp reply exceeds %d-fragment budget: %w", maxFragments, ErrNotSupported))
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
			box = takeUDPBuf()
		}
		if total == 0 {
			// The total field is untrusted and says nothing about the actual
			// payload sizes. Grow from received bytes instead of reserving up
			// to several MiB for a tiny or incomplete response.
			*box = (*box)[:0]
			if tot <= len(offStor) {
				offs = offStor[:tot]
				lens = lenStor[:tot]
			} else {
				offs = make([]int, tot)
				lens = make([]int, tot)
			}
			for i := range lens {
				lens[i] = -1
			}
			total = tot
		}

		if lens[seq] >= 0 {
			existing := (*box)[offs[seq] : offs[seq]+lens[seq]]
			if !bytes.Equal(existing, payload) {
				return udpAssembleFail(box, fmt.Errorf("udp fragment conflict: %w", ErrMalformedResponse))
			}
			continue
		}
		if len(payload) > maxBytes-len(*box) {
			return udpAssembleFail(box, udpReplyBudgetError(maxBytes))
		}
		offs[seq] = len(*box)
		lens[seq] = len(payload)
		appendUDPFragment(box, payload)
		got++
		if got != total {
			continue
		}
		if udpArrivalInSeq(offs, lens) {
			return box, *box, nil
		}
		ord := reorderUDPPayload(box, offs, lens)
		return ord, *ord, nil
	}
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

// reorderUDPPayload swaps the arrival-order box for a sequence-order box.
func reorderUDPPayload(box *[]byte, offs, lens []int) *[]byte {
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
