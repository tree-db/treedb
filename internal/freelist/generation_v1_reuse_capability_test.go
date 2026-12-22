package freelist

import (
	"math"
	"testing"
)

func TestReuseCapability_BlockingCapabilityBlocksAllReuse(t *testing.T) {
	if _, err := NewBlockingReuseCapability(0); err == nil {
		t.Fatal("expected error for zero oldestRecoverable")
	}
	blocking, err := NewBlockingReuseCapability(math.MaxUint64)
	if err != nil {
		t.Fatalf("NewBlockingReuseCapability: %v", err)
	}
	if got := capabilityThreshold(blocking); got != 0 {
		t.Fatalf("capabilityThreshold(blocking)=%d, want 0", got)
	}
	for _, seq := range []uint64{0, 1, 2, 100, math.MaxUint64 - 1, math.MaxUint64} {
		if blocking.permits(seq) {
			t.Fatalf("blocking capability unexpectedly permitted seq=%d", seq)
		}
	}

	g := MustNewFreelistGenerationV1(100, 16, nil, map[uint64]uint64{2: 1, 3: 5, 4: 50})
	txn := NewFreelistTxn(g, NewReservationLedger())
	txn.PruneWithCapability(blocking)
	if txn.root.freeCount != 0 {
		t.Fatalf("blocking prune freed %d pages, want 0", txn.root.freeCount)
	}
	if txn.root.retiredCount != 3 {
		t.Fatalf("blocking prune retiredCount=%d, want 3", txn.root.retiredCount)
	}
	if txn.Stats().PageVisits != 0 {
		t.Fatalf("blocking prune PageVisits=%d, want 0", txn.Stats().PageVisits)
	}
	if txn.Stats().OldestRecoverableCommitSeq != math.MaxUint64 {
		t.Fatalf("blocking prune OldestRecoverableCommitSeq=%d, want MaxUint64", txn.Stats().OldestRecoverableCommitSeq)
	}
	if txn.Stats().MinPinnedSnapshotCommitSeq != 0 {
		t.Fatalf("blocking prune MinPinnedSnapshotCommitSeq=%d, want 0", txn.Stats().MinPinnedSnapshotCommitSeq)
	}

	// Standalone NewReuseCapability(oldest, 0, 0) remains unconstrained.
	unconstrained, err := NewReuseCapability(10, 0, 0)
	if err != nil {
		t.Fatalf("NewReuseCapability: %v", err)
	}
	if !unconstrained.permits(1) || !unconstrained.permits(9) || unconstrained.permits(10) {
		t.Fatalf("standalone unconstrained capability semantics changed")
	}
	txn2 := NewFreelistTxn(g, NewReservationLedger())
	txn2.PruneWithCapability(unconstrained)
	if txn2.root.freeCount != 2 {
		t.Fatalf("unconstrained prune freed %d pages, want 2 (seqs 1 and 5)", txn2.root.freeCount)
	}
}
