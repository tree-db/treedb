package lifecycle

import (
	"slices"
	"testing"
)

func TestReaderRegistry_AppendPinnedSeqs(t *testing.T) {
	var nilReg *ReaderRegistry
	if got, overflow := nilReg.AppendPinnedSeqs(nil); overflow || len(got) != 0 {
		t.Fatalf("nil registry got=%v overflow=%v", got, overflow)
	}

	r := NewReaderRegistry()
	if got, overflow := r.AppendPinnedSeqs(nil); overflow || len(got) != 0 {
		t.Fatalf("empty registry got=%v overflow=%v", got, overflow)
	}

	// Both readerPin and pageRetentionPin must be reported across fast shards and fallback.
	h1, err := r.Register(10)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := r.RegisterPageRetention(25)
	if err != nil {
		t.Fatal(err)
	}
	// Register a duplicate seq that should share/coalesce cleanly.
	h3, err := r.Register(10)
	if err != nil {
		t.Fatal(err)
	}

	// Fill past fast shards into fallback slots.
	handles := []int64{h1, h2, h3}
	want := map[uint64]bool{10: true, 25: true}
	for seq := uint64(100); seq < 130; seq++ {
		h, err := r.Register(seq)
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, h)
		want[seq] = true
	}

	// Preserve pre-seeded caller elements (e.g. slotCommit/dataFloor).
	seeded := []uint64{7}
	got, overflow := r.AppendPinnedSeqs(seeded)
	if overflow {
		t.Fatalf("unexpected overflow with %d distinct pins", len(want))
	}
	if len(got) == 0 || got[0] != 7 {
		t.Fatalf("pre-seeded prefix lost: %v", got)
	}
	gotSet := make(map[uint64]bool, len(got))
	for _, s := range got[1:] {
		gotSet[s] = true
	}
	for s := range want {
		if !gotSet[s] {
			t.Fatalf("missing pinned seq %d in %v", s, got)
		}
	}

	// Release all and verify empty again.
	for _, h := range handles {
		r.Unregister(h)
	}
	if got, overflow := r.AppendPinnedSeqs(nil); overflow || len(got) != 0 {
		t.Fatalf("after release got=%v overflow=%v", got, overflow)
	}
}

func TestReaderRegistry_AppendPinnedSeqsCapAndOverflow(t *testing.T) {
	r := NewReaderRegistry()
	handles := make([]int64, 0, MaxPinnedSeqs+2)
	for seq := uint64(1); seq <= MaxPinnedSeqs; seq++ {
		h, err := r.Register(seq)
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, h)
	}

	// Exactly MaxPinnedSeqs distinct sequences with a pre-seeded sequence that
	// overlaps a registry pin must succeed without consuming a duplicate slot.
	seeded := make([]uint64, 1, MaxPinnedSeqs)
	seeded[0] = 1
	got, overflow := r.AppendPinnedSeqs(seeded)
	if overflow {
		t.Fatalf("unexpected overflow at exact cap %d with overlapping seeded pin", MaxPinnedSeqs)
	}
	slices.Sort(got)
	got = slices.Compact(got)
	if len(got) != MaxPinnedSeqs {
		t.Fatalf("got %d unique seqs, want %d", len(got), MaxPinnedSeqs)
	}

	// Duplicate sequences inside dst itself must also not consume extra capacity.
	dupSeeded := make([]uint64, 2, MaxPinnedSeqs+1)
	dupSeeded[0], dupSeeded[1] = 1, 1
	if _, overflow := r.AppendPinnedSeqs(dupSeeded); overflow {
		t.Fatalf("unexpected overflow at exact cap %d with duplicate seeded pins", MaxPinnedSeqs)
	}

	// Adding a duplicate sequence at the cap must NOT overflow.
	hDup, err := r.Register(42)
	if err != nil {
		t.Fatal(err)
	}
	if _, overflow := r.AppendPinnedSeqs(make([]uint64, 0, MaxPinnedSeqs)); overflow {
		t.Fatalf("duplicate seq at cap falsely overflowed")
	}

	// Adding a 257th distinct sequence MUST signal overflow.
	hOver, err := r.Register(MaxPinnedSeqs + 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, overflow := r.AppendPinnedSeqs(make([]uint64, 0, MaxPinnedSeqs)); !overflow {
		t.Fatalf("expected overflow with %d distinct seqs", MaxPinnedSeqs+1)
	}

	// Also ensure pageRetentionPin triggers overflow when pushing past cap.
	r.Unregister(hOver)
	hRetOver, err := r.RegisterPageRetention(MaxPinnedSeqs + 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, overflow := r.AppendPinnedSeqs(make([]uint64, 0, MaxPinnedSeqs)); !overflow {
		t.Fatalf("expected overflow with pageRetentionPin past cap")
	}

	// Clean up.
	r.Unregister(hDup)
	r.Unregister(hRetOver)
	for _, h := range handles {
		r.Unregister(h)
	}
}

func TestReaderRegistry_AppendPointAndRayPinnedSeqsOwners(t *testing.T) {
	r := NewReaderRegistry()

	// Empty registry.
	pts, ray, hasZero, overflow := r.AppendPointAndRayPinnedSeqs(nil)
	if len(pts) != 0 || ray != 0 || hasZero || overflow {
		t.Fatalf("empty: pts=%v ray=%d hasZero=%v overflow=%v", pts, ray, hasZero, overflow)
	}

	// Exact single-commit point pins go into pointSeqs only.
	hSnap, err := r.RegisterWithOwner(10, PinOwnerSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	hBuild, err := r.RegisterWithOwner(20, PinOwnerBuildGroup)
	if err != nil {
		t.Fatal(err)
	}
	hOpt, err := r.RegisterWithOwner(30, PinOwnerOptimisticWrite)
	if err != nil {
		t.Fatal(err)
	}
	hRewrite, err := r.RegisterWithOwner(40, PinOwnerVlogRewrite)
	if err != nil {
		t.Fatal(err)
	}

	// RecoverableRoot sharing the same seq as Snapshot MUST route into rayFloor
	// (even when coalesced onto the same fast shard cohort).
	hRec, err := r.RegisterWithOwner(10, PinOwnerRecoverableRoot)
	if err != nil {
		t.Fatal(err)
	}
	hRecLow, err := r.RegisterWithOwner(15, PinOwnerRecoverableRoot)
	if err != nil {
		t.Fatal(err)
	}
	hPageRet, err := r.RegisterPageRetentionWithOwner(12, PinOwnerPageRetention)
	if err != nil {
		t.Fatal(err)
	}
	hUnknown, err := r.RegisterWithOwner(50, PinOwnerUnknown)
	if err != nil {
		t.Fatal(err)
	}

	pts, ray, hasZero, overflow = r.AppendPointAndRayPinnedSeqs(nil)
	if hasZero || overflow {
		t.Fatalf("unexpected hasZero=%v overflow=%v", hasZero, overflow)
	}
	if ray != 10 {
		t.Fatalf("rayFloor=%d, want 10", ray)
	}
	for _, p := range pts {
		if p == 15 || p == 12 || p == 50 {
			t.Fatalf("ray owner seq %d leaked into pointSeqs=%v", p, pts)
		}
	}
	// Release the seq=10 recoverable root; rayFloor should move to min(12, 15, 50) = 12.
	r.Unregister(hRec)
	pts, ray, hasZero, overflow = r.AppendPointAndRayPinnedSeqs(nil)
	if hasZero || overflow || ray != 12 {
		t.Fatalf("after releasing seq=10 recoverable root: ray=%d hasZero=%v overflow=%v", ray, hasZero, overflow)
	}
	for _, p := range pts {
		if p == 12 || p == 15 || p == 50 {
			t.Fatalf("ray owner seq %d leaked into pointSeqs=%v", p, pts)
		}
	}

	// Zero seq fails closed with hasZero=true.
	hZero, err := r.RegisterWithOwner(0, PinOwnerSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	_, _, hasZero, _ = r.AppendPointAndRayPinnedSeqs(nil)
	if !hasZero {
		t.Fatal("expected hasZero=true when seq=0 pin is active")
	}
	r.Unregister(hZero)

	for _, h := range []int64{hSnap, hBuild, hOpt, hRewrite, hRecLow, hPageRet, hUnknown} {
		r.Unregister(h)
	}

	// Overflow on distinct point pins signals overflow=true.
	var overHandles []int64
	for i := 1; i <= MaxPinnedSeqs+1; i++ {
		h, err := r.RegisterWithOwner(uint64(100+i), PinOwnerSnapshot)
		if err != nil {
			t.Fatal(err)
		}
		overHandles = append(overHandles, h)
	}
	_, _, hasZero, overflow = r.AppendPointAndRayPinnedSeqs(nil)
	if hasZero || !overflow {
		t.Fatalf("expected overflow=true with %d distinct point pins, got hasZero=%v overflow=%v", MaxPinnedSeqs+1, hasZero, overflow)
	}
	for _, h := range overHandles {
		r.Unregister(h)
	}
}
