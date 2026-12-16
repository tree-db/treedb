package db

import "testing"

func TestFragmentationPageSet_BitsetAndOverflowDeduplication(t *testing.T) {
	set := newFragmentationPageSet(130)
	if len(set.bits) != 3 {
		t.Fatalf("bits len=%d want 3", len(set.bits))
	}

	inRange := []uint64{0, 1, 63, 64, 127, 129}
	for _, id := range inRange {
		if !set.add(id) {
			t.Fatalf("first add(%d) = false, want true", id)
		}
		if set.add(id) {
			t.Fatalf("second add(%d) = true, want false", id)
		}
	}
	if set.overflow != nil {
		t.Fatalf("overflow map allocated for in-range page IDs: %+v", set.overflow)
	}

	outOfRange := []uint64{130, 1024, (uint64(1) << 63) | 7}
	for _, id := range outOfRange {
		if !set.add(id) {
			t.Fatalf("first overflow add(%d) = false, want true", id)
		}
		if set.add(id) {
			t.Fatalf("second overflow add(%d) = true, want false", id)
		}
	}

	// Zero-sized bitset falls back cleanly to overflow map without panicking.
	zero := newFragmentationPageSet(0)
	if !zero.add(0) || zero.add(0) {
		t.Fatalf("zero-sized page set failed duplicate check on page 0")
	}
}
