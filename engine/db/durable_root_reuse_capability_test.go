package db

import (
	"testing"

	"treedb.dev/internal/freelist"
)

func TestDurableRootReuseCapabilityV1_BlocksReuseOnInFlightSnapshotAcquire(t *testing.T) {
	db := &DB{snapPool: NewSnapshotPool()}
	current := durableRootRuntimeV1{
		slotCommit: [2]uint64{100, 120},
	}

	// Simulate an in-flight snapshot acquisition: MinPinnedSnapshotCommitSeq() returns 0.
	db.snapshotAcquireRO[0].Store(1)
	if got := db.MinPinnedSnapshotCommitSeq(); got != 0 {
		t.Fatalf("MinPinnedSnapshotCommitSeq()=%d, want 0 during in-flight acquire", got)
	}

	capV1, err := db.durableRootReuseCapabilityV1(current)
	if err != nil {
		t.Fatalf("durableRootReuseCapabilityV1: %v", err)
	}
	capPublish, err := db.durableRootReuseCapabilityForPublishV1(current)
	if err != nil {
		t.Fatalf("durableRootReuseCapabilityForPublishV1: %v", err)
	}

	for _, tc := range []struct {
		name string
		cap  freelist.ReuseCapability
	}{
		{name: "durableRootReuseCapabilityV1", cap: capV1},
		{name: "durableRootReuseCapabilityForPublishV1", cap: capPublish},
	} {
		g := freelist.MustNewFreelistGenerationV1(120, 16, nil, map[uint64]uint64{2: 1, 3: 50, 4: 99})
		txn := freelist.NewFreelistTxn(g, freelist.NewReservationLedger())
		txn.PruneWithCapability(tc.cap)
		if g2 := txn.Stats(); g2.PageVisits != 0 || g2.OldestRecoverableCommitSeq != 100 || g2.MinPinnedSnapshotCommitSeq != 0 {
			t.Fatalf("%s stats=%+v, want PageVisits=0 Oldest=100 MinPinned=0", tc.name, g2)
		}
		// Materialize via PruneWithCapability: FreeCount must remain 0.
		cand, err := txn.MaterializeCandidate(121, 121, freelist.CandidateIDV1{1}, freelist.NewMemoryPageStoreV1())
		if err != nil {
			t.Fatalf("%s MaterializeCandidate: %v", tc.name, err)
		}
		if got := cand.Generation().FreeCount(); got != 0 {
			t.Fatalf("%s freed %d retired pages during in-flight snapshot acquire, want 0", tc.name, got)
		}
		if got := cand.Generation().RetiredCount(); got != 3 {
			t.Fatalf("%s retiredCount=%d during in-flight snapshot acquire, want 3", tc.name, got)
		}
	}

	// Once in-flight acquisition drains, reuse below oldest=100 resumes.
	db.snapshotAcquireRO[0].Store(0)
	capAfter, err := db.durableRootReuseCapabilityV1(current)
	if err != nil {
		t.Fatalf("durableRootReuseCapabilityV1 after drain: %v", err)
	}
	g := freelist.MustNewFreelistGenerationV1(120, 16, nil, map[uint64]uint64{2: 1, 3: 50, 4: 99, 5: 100})
	txn := freelist.NewFreelistTxn(g, freelist.NewReservationLedger())
	txn.PruneWithCapability(capAfter)
	cand, err := txn.MaterializeCandidate(121, 121, freelist.CandidateIDV1{2}, freelist.NewMemoryPageStoreV1())
	if err != nil {
		t.Fatalf("MaterializeCandidate after drain: %v", err)
	}
	if got := cand.Generation().FreeCount(); got != 3 {
		t.Fatalf("after drain freed %d pages, want 3 (seqs 1, 50, 99)", got)
	}
	if got := cand.Generation().RetiredCount(); got != 1 {
		t.Fatalf("after drain retiredCount=%d, want 1 (seq 100)", got)
	}
}
