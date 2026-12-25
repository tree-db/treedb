package replication

import (
	"bytes"
	"errors"
	"fmt"
	"math"
)

const (
	// SystemRangePrefix is the reserved system subspace for per-range consensus
	// watermarks and idempotency rings when Options.UseSystemRangeNamespace is
	// enabled. It is strictly disjoint from mvcc.Store's "\x00TDBMVCC\x01"
	// physical namespace.
	SystemRangePrefix = "\x00sys/range/"

	// SystemIntentPrefix is the reserved range-local subspace for co-located
	// distributed transaction write intents: "\x00sys/intent/<LogicalKey>".
	SystemIntentPrefix = "\x00sys/intent/"

	// SystemTxnPrefix is the reserved range-local subspace for co-located
	// distributed transaction records: "\x00sys/txn/<AnchorKey>/<TxnID>".
	SystemTxnPrefix = "\x00sys/txn/"

	mvccTimestampSize = 8
	mvccMaxEncodedLen = math.MaxUint16
)

var (
	// ErrOutOfRangeBounds is returned when an ApplyFunc mutation or snapshot
	// record targets a key outside the configured RangeBounds or writes directly
	// into a forbidden reserved system/MVCC namespace.
	ErrOutOfRangeBounds = errors.New("replication: key outside configured range bounds")

	// ErrInvalidRangeBounds is returned when RangeBounds has StartKey >= EndKey
	// or a bound that starts with the reserved NUL namespace prefix.
	ErrInvalidRangeBounds = errors.New("replication: invalid range bounds")

	systemIntentPrefixBytes = []byte(SystemIntentPrefix)
	systemTxnPrefixBytes    = []byte(SystemTxnPrefix)
	mvccNamespaceV1         = [...]byte{0x00, 'T', 'D', 'B', 'M', 'V', 'C', 'C', 0x01}
	mvccNamespaceV1Upper    = [...]byte{0x00, 'T', 'D', 'B', 'M', 'V', 'C', 'C', 0x02}
)

// RangeBounds defines a half-open logical key range [StartKey, EndKey).
// An empty StartKey denotes the start of the non-NUL user keyspace; a nil or
// empty EndKey denotes +infinity (KeyMax).
type RangeBounds struct {
	StartKey []byte
	EndKey   []byte
}

// Validate checks that b is a well-formed half-open user-key range.
func (b RangeBounds) Validate() error {
	if len(b.StartKey) > 0 && b.StartKey[0] == 0x00 {
		return fmt.Errorf("%w: StartKey must not begin with reserved NUL byte", ErrInvalidRangeBounds)
	}
	if len(b.EndKey) > 0 && b.EndKey[0] == 0x00 {
		return fmt.Errorf("%w: EndKey must not begin with reserved NUL byte", ErrInvalidRangeBounds)
	}
	if len(b.EndKey) > 0 && bytes.Compare(b.StartKey, b.EndKey) >= 0 {
		return fmt.Errorf("%w: StartKey must be strictly less than EndKey", ErrInvalidRangeBounds)
	}
	return nil
}

// Clone returns a defensive copy of b.
func (b RangeBounds) Clone() RangeBounds {
	var out RangeBounds
	if len(b.StartKey) > 0 {
		out.StartKey = make([]byte, len(b.StartKey))
		copy(out.StartKey, b.StartKey)
	}
	if len(b.EndKey) > 0 {
		out.EndKey = make([]byte, len(b.EndKey))
		copy(out.EndKey, b.EndKey)
	}
	return out
}

// ContainsKey reports whether a non-empty, non-NUL logical user key falls
// within [b.StartKey, b.EndKey). It performs zero allocations.
func (b RangeBounds) ContainsKey(key []byte) bool {
	if len(key) == 0 || key[0] == 0x00 {
		return false
	}
	if len(b.StartKey) > 0 && bytes.Compare(key, b.StartKey) < 0 {
		return false
	}
	if len(b.EndKey) > 0 && bytes.Compare(key, b.EndKey) >= 0 {
		return false
	}
	return true
}

// AllowsBatchKey reports whether an ApplyFunc batch mutation targeting key is
// permitted within b. It allows:
//  1. Non-NUL raw user keys within [b.StartKey, b.EndKey),
//  2. Co-located intent keys "\x00sys/intent/<LogicalKey>" whose <LogicalKey>
//     lies within [b.StartKey, b.EndKey), and
//  3. Co-located transaction records "\x00sys/txn/<AnchorKey>/<TxnID>" whose
//     <AnchorKey> lies within [b.StartKey, b.EndKey).
//
// Direct ApplyFunc writes into "\x00TDBMVCC\x01", "\x00sys/range/", or any
// other reserved NUL namespace are rejected fail-closed. Zero allocations.
func (b RangeBounds) AllowsBatchKey(key []byte) bool {
	if len(key) == 0 {
		return false
	}
	if key[0] != 0x00 {
		return b.ContainsKey(key)
	}
	if bytes.HasPrefix(key, systemIntentPrefixBytes) {
		logical := key[len(systemIntentPrefixBytes):]
		return b.ContainsKey(logical)
	}
	if bytes.HasPrefix(key, systemTxnPrefixBytes) {
		rest := key[len(systemTxnPrefixBytes):]
		sep := bytes.LastIndexByte(rest, '/')
		if sep <= 0 || sep+1 >= len(rest) {
			return false
		}
		anchor := rest[:sep]
		return b.ContainsKey(anchor)
	}
	return false
}

// AllowsDeleteRange reports whether batch.DeleteRange(start, end) is strictly
// contained within b's raw user subspace.
func (b RangeBounds) AllowsDeleteRange(start, end []byte) bool {
	if !b.ContainsKey(start) {
		return false
	}
	if len(end) == 0 {
		return len(b.EndKey) == 0
	}
	if end[0] == 0x00 || bytes.Compare(start, end) > 0 {
		return false
	}
	if len(b.EndKey) > 0 && bytes.Compare(end, b.EndKey) > 0 {
		return false
	}
	return true
}

// RawSubspaceBounds returns the physical iterator bounds [start, end) covering
// all non-NUL raw user keys within b.
func (b RangeBounds) RawSubspaceBounds() (start, end []byte) {
	if len(b.StartKey) == 0 {
		start = []byte{0x01}
	} else {
		start = append([]byte(nil), b.StartKey...)
	}
	if len(b.EndKey) > 0 {
		end = append([]byte(nil), b.EndKey...)
	}
	return start, end
}

// MVCCPhysicalBounds returns the exact half-open physical key bounds
// [physStart, physEnd) in TreeDB's "\x00TDBMVCC\x01" namespace corresponding to
// logical range [b.StartKey, b.EndKey). Parity with mvcc.PhysicalRangeBounds is
// enforced by unit tests in treedb.dev/engine/mvcc.
func (b RangeBounds) MVCCPhysicalBounds() (physStart, physEnd []byte, err error) {
	if len(b.EndKey) > 0 && bytes.Compare(b.StartKey, b.EndKey) >= 0 {
		return nil, nil, fmt.Errorf("%w: StartKey must be strictly less than EndKey", ErrInvalidRangeBounds)
	}
	if len(b.StartKey) == 0 {
		physStart = append([]byte(nil), mvccNamespaceV1[:]...)
	} else {
		physStart, err = appendMVCCKeyVersionsLower(nil, b.StartKey)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(b.EndKey) == 0 {
		physEnd = append([]byte(nil), mvccNamespaceV1Upper[:]...)
	} else {
		physEnd, err = appendMVCCKeyVersionsLower(nil, b.EndKey)
		if err != nil {
			return nil, nil, err
		}
	}
	return physStart, physEnd, nil
}

func appendMVCCKeyVersionsLower(dst, logical []byte) ([]byte, error) {
	const fixed = len(mvccNamespaceV1) + 2 + mvccTimestampSize
	if len(logical) > mvccMaxEncodedLen-fixed {
		return dst, fmt.Errorf("%w: logical key too large for MVCC bound (%d bytes)", ErrInvalidRangeBounds, len(logical))
	}
	zeros := 0
	for _, c := range logical {
		if c == 0 {
			zeros++
		}
	}
	if fixed+len(logical)+zeros > mvccMaxEncodedLen {
		return dst, fmt.Errorf("%w: escaped logical key too large for MVCC bound", ErrInvalidRangeBounds)
	}
	out := make([]byte, len(dst), len(dst)+len(mvccNamespaceV1)+len(logical)+zeros+2)
	copy(out, dst)
	out = append(out, mvccNamespaceV1[:]...)
	for _, c := range logical {
		if c == 0 {
			out = append(out, 0x00, 0xff)
		} else {
			out = append(out, c)
		}
	}
	out = append(out, 0x00, 0x00)
	return out, nil
}

func decodeMVCCLogicalKey(physical []byte) (logical []byte, ok bool) {
	if len(physical) < len(mvccNamespaceV1)+2+mvccTimestampSize || !bytes.HasPrefix(physical, mvccNamespaceV1[:]) {
		return nil, false
	}
	bodyLimit := len(physical) - mvccTimestampSize
	if bodyLimit < len(mvccNamespaceV1)+2 || physical[bodyLimit-2] != 0x00 || physical[bodyLimit-1] != 0x00 {
		return nil, false
	}
	body := physical[len(mvccNamespaceV1) : bodyLimit-2]
	out := make([]byte, 0, len(body))
	for i := 0; i < len(body); {
		if body[i] != 0x00 {
			out = append(out, body[i])
			i++
			continue
		}
		if i+1 >= len(body) || body[i+1] != 0xff {
			return nil, false
		}
		out = append(out, 0x00)
		i += 2
	}
	return out, true
}

func prefixUpperBound(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func (b RangeBounds) intentSubspaceBounds() (start, end []byte) {
	start = make([]byte, 0, len(systemIntentPrefixBytes)+len(b.StartKey)+1)
	start = append(start, systemIntentPrefixBytes...)
	if len(b.StartKey) == 0 {
		start = append(start, 0x01)
	} else {
		start = append(start, b.StartKey...)
	}
	if len(b.EndKey) == 0 {
		end = prefixUpperBound(systemIntentPrefixBytes)
	} else {
		end = make([]byte, 0, len(systemIntentPrefixBytes)+len(b.EndKey))
		end = append(end, systemIntentPrefixBytes...)
		end = append(end, b.EndKey...)
	}
	return start, end
}

// txnSubspaceBounds returns a conservative scan interval covering every
// "\x00sys/txn/<AnchorKey>/<TxnID>" key whose <AnchorKey> lies in
// [b.StartKey, b.EndKey). Callers MUST still filter yielded keys via
// b.AllowsBatchKey because AnchorKey prefixes followed by '/' can sort past
// EndKey when EndKey contains bytes <= '/' (0x2f).
func (b RangeBounds) txnSubspaceBounds() (start, end []byte) {
	start = make([]byte, 0, len(systemTxnPrefixBytes)+len(b.StartKey)+1)
	start = append(start, systemTxnPrefixBytes...)
	if len(b.StartKey) == 0 {
		start = append(start, 0x01)
	} else {
		start = append(start, b.StartKey...)
	}
	if len(b.EndKey) == 0 {
		end = prefixUpperBound(systemTxnPrefixBytes)
		return start, end
	}
	// If EndKey has a byte <= '/' at index i (i > 0), an AnchorKey equal to
	// EndKey[:i] satisfies AnchorKey < EndKey, yet AnchorKey + '/' + TxnID can
	// sort >= EndKey (both when EndKey[i] < '/' and when EndKey[i] == '/' and
	// TxnID > EndKey[i+1:]). Extending the scan upper bound to
	// EndKey[:i] + ('/'+1) guarantees all such keys are visited and then
	// filtered accurately by b.AllowsBatchKey.
	for i := 1; i < len(b.EndKey); i++ {
		if b.EndKey[i] <= '/' {
			end = make([]byte, 0, len(systemTxnPrefixBytes)+i+1)
			end = append(end, systemTxnPrefixBytes...)
			end = append(end, b.EndKey[:i]...)
			end = append(end, '/'+1)
			return start, end
		}
	}
	end = make([]byte, 0, len(systemTxnPrefixBytes)+len(b.EndKey))
	end = append(end, systemTxnPrefixBytes...)
	end = append(end, b.EndKey...)
	return start, end
}
