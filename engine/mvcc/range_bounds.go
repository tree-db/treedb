package mvcc

import (
	"bytes"
	"fmt"

	"treedb.dev/internal/mvcckey"
)

// PhysicalRangeBounds maps a half-open logical key range [startKey, endKey)
// (where an empty endKey denotes +infinity) onto its exact half-open physical
// key interval [physStart, physEnd) inside TreeDB's reserved \x00TDBMVCC\x01
// namespace.
//
// Adjacent logical ranges [a, m) and [m, nil) map onto contiguous physical
// intervals with R1.physEnd == R2.physStart (zero gaps and zero overlaps).
func PhysicalRangeBounds(startKey, endKey []byte) (physStart, physEnd []byte, err error) {
	if len(endKey) > 0 && bytes.Compare(startKey, endKey) >= 0 {
		return nil, nil, fmt.Errorf("%w: startKey must be strictly less than endKey", ErrInvalidKey)
	}
	if len(startKey) == 0 {
		physStart = mvcckey.AppendNamespaceLower(nil)
	} else {
		physStart, err = mvcckey.AppendKeyVersionsLower(nil, startKey)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
		}
	}
	if len(endKey) == 0 {
		physEnd = mvcckey.AppendNamespaceUpper(nil)
	} else {
		physEnd, err = mvcckey.AppendKeyVersionsLower(nil, endKey)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
		}
	}
	return physStart, physEnd, nil
}
