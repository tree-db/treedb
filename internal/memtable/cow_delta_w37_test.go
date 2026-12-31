package memtable

import "testing"

func TestW37_CowDeltaEntryFreelistTierCapsAndInvariants(t *testing.T) {
	if got, want := cowDeltaEntryFreelistLargeClassStart, 9; got != want {
		t.Fatalf("cowDeltaEntryFreelistLargeClassStart = %d, want %d", got, want)
	}
	if got, want := cowDeltaEntryFreelistSmallMaxBytes, int64(16<<20); got != want {
		t.Fatalf("cowDeltaEntryFreelistSmallMaxBytes = %d, want %d", got, want)
	}
	if got, want := cowDeltaEntryFreelistSmallPerClassMax, int64(6<<20); got != want {
		t.Fatalf("cowDeltaEntryFreelistSmallPerClassMax = %d, want %d", got, want)
	}
	if got, want := cowDeltaEntryFreelistLargeMaxBytes, int64(36<<20); got != want {
		t.Fatalf("cowDeltaEntryFreelistLargeMaxBytes = %d, want %d", got, want)
	}
	if got, want := cowDeltaEntryFreelistLargePerClassMax, int64(12<<20); got != want {
		t.Fatalf("cowDeltaEntryFreelistLargePerClassMax = %d, want %d", got, want)
	}
	if got, want := cowDeltaEntryFreelistGlobalMaxBytes, int64(52<<20); got != want {
		t.Fatalf("cowDeltaEntryFreelistGlobalMaxBytes = %d, want %d", got, want)
	}
	if got, want := cowDeltaEntryFreelistGlobalMaxBytes, cowDeltaEntryFreelistSmallMaxBytes+cowDeltaEntryFreelistLargeMaxBytes; got != want {
		t.Fatalf("global cap = %d, want small+large=%d", got, want)
	}
	// Preserve 4-class saturation invariant relied upon by TestW24 tier tests.
	if 4*cowDeltaEntryFreelistSmallPerClassMax <= cowDeltaEntryFreelistSmallMaxBytes {
		t.Fatalf("4 * smallPerClass (%d) must exceed smallMax (%d)", 4*cowDeltaEntryFreelistSmallPerClassMax, cowDeltaEntryFreelistSmallMaxBytes)
	}
	if 4*cowDeltaEntryFreelistLargePerClassMax <= cowDeltaEntryFreelistLargeMaxBytes {
		t.Fatalf("4 * largePerClass (%d) must exceed largeMax (%d)", 4*cowDeltaEntryFreelistLargePerClassMax, cowDeltaEntryFreelistLargeMaxBytes)
	}
	// Large per-class cap must hold at least 2x class-13 slabs (~4 MiB each)
	// and global large tier must hold wave-sized classes 9/10 alongside 11..13.
	if max13 := cowDeltaEntrySlabCharges[cowDeltaEntryPoolNumClasses-1]; 2*int64(max13) > cowDeltaEntryFreelistLargePerClassMax {
		t.Fatalf("largePerClass (%d) cannot hold 2x class-13 slabs (%d)", cowDeltaEntryFreelistLargePerClassMax, 2*int64(max13))
	}
}
