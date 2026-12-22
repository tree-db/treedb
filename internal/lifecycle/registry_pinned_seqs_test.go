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
