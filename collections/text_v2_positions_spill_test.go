package collections

import "testing"

func TestTextV2PositionValidation_SpillReclaimsArenasAndClonesMultiField(t *testing.T) {
	v := newTextV2PositionValidation()
	const fieldCount = 6

	makeEntry := func(ordinal, generation uint64, base uint32) textV2PostingBlockEntry {
		freqs := make([]uint32, fieldCount)
		for i := range freqs {
			freqs[i] = base + uint32(i)
		}
		return textV2PostingBlockEntry{
			Ordinal:          ordinal,
			Generation:       generation,
			FieldFrequencies: freqs,
		}
	}

	// Sequential sealed-block postings for "alpha" populate both v.flat and v.fieldArena.
	if err := v.add("alpha", makeEntry(1, 1, 10), fieldCount); err != nil {
		t.Fatalf("add alpha 1: %v", err)
	}
	if err := v.add("alpha", makeEntry(2, 1, 20), fieldCount); err != nil {
		t.Fatalf("add alpha 2: %v", err)
	}
	if err := v.add("alpha", makeEntry(3, 1, 30), fieldCount); err != nil {
		t.Fatalf("add alpha 3: %v", err)
	}
	if v.flatLive != 3 || v.fieldArenaLive != 3 || len(v.flat) != 3 || len(v.fieldArena) == 0 {
		t.Fatalf("unexpected arena state before spill: flatLive=%d fieldArenaLive=%d len(flat)=%d len(fieldArena)=%d",
			v.flatLive, v.fieldArenaLive, len(v.flat), len(v.fieldArena))
	}

	// Interleave a second term, then revisit "alpha" with an overlapping ordinal
	// (simulating an overlapping mutation block) to force a spill to map.
	// Save the original backing slice so we verify alpha's >4-field slice does
	// not alias the arena it came from.
	origAlphaFieldArena := v.fieldArena
	if err := v.add("beta", makeEntry(1, 1, 40), fieldCount); err != nil {
		t.Fatalf("add beta 1: %v", err)
	}
	if err := v.add("alpha", makeEntry(2, 2, 50), fieldCount); err != nil {
		t.Fatalf("add alpha overlap: %v", err)
	}

	// All flat entries spilled: both arena backing slices must be reclaimed.
	if v.flatLive != 0 || v.flat != nil || v.fieldArenaLive != 0 || v.fieldArena != nil {
		t.Fatalf("expected reclaimed arenas after full spill, got flatLive=%d flatNil=%v fieldArenaLive=%d fieldArenaNil=%v",
			v.flatLive, v.flat == nil, v.fieldArenaLive, v.fieldArena == nil)
	}

	// Overwrite the original arena backing slice and re-lookup alpha to verify no aliasing.
	for i := range origAlphaFieldArena {
		origAlphaFieldArena[i] = 9999
	}

	// Verify >4-field postings survived intact and do not alias the original fieldArena.
	p, ok, dup := v.lookup("alpha", 1, 1)
	if !ok || dup {
		t.Fatalf("lookup alpha (1,1): ok=%v dup=%v", ok, dup)
	}
	if p.fieldCount != fieldCount || len(p.fields) != fieldCount {
		t.Fatalf("alpha (1,1) fieldCount=%d len(fields)=%d want %d", p.fieldCount, len(p.fields), fieldCount)
	}
	for i := 0; i < fieldCount; i++ {
		if got, want := p.fieldFrequency(i), uint32(10+i); got != want {
			t.Fatalf("alpha (1,1) field[%d]=%d want %d", i, got, want)
		}
	}

	// Partial spill check: tail-truncate both v.flat and v.fieldArena when
	// spilling only the newest run.
	if err := v.add("gamma", makeEntry(1, 1, 60), fieldCount); err != nil {
		t.Fatalf("add gamma 1: %v", err)
	}
	if err := v.add("gamma", makeEntry(2, 1, 70), fieldCount); err != nil {
		t.Fatalf("add gamma 2: %v", err)
	}
	gammaFieldLen := len(v.fieldArena)
	if err := v.add("delta", makeEntry(1, 1, 80), fieldCount); err != nil {
		t.Fatalf("add delta 1: %v", err)
	}
	if err := v.add("delta", makeEntry(2, 1, 90), fieldCount); err != nil {
		t.Fatalf("add delta 2: %v", err)
	}
	if len(v.flat) != 4 || v.flatLive != 4 {
		t.Fatalf("expected 4 flat entries before tail spill, got len=%d live=%d", len(v.flat), v.flatLive)
	}
	// Revisit delta out of order to spill the tail run while gamma stays flat.
	if err := v.add("delta", makeEntry(1, 2, 100), fieldCount); err != nil {
		t.Fatalf("add delta overlap: %v", err)
	}
	if len(v.flat) != 2 || v.flatLive != 2 {
		t.Fatalf("expected tail truncation to len=2 live=2, got len=%d live=%d", len(v.flat), v.flatLive)
	}
	if v.fieldArenaLive != 2 || len(v.fieldArena) != gammaFieldLen {
		t.Fatalf("expected fieldArenaLive=2 len=%d after delta tail spill, got live=%d len=%d",
			gammaFieldLen, v.fieldArenaLive, len(v.fieldArena))
	}

	// Large partial tail spill shrinks disproportionately oversized backing arrays.
	for ord := uint64(1); ord <= 300; ord++ {
		if err := v.add("omega", makeEntry(ord, 1, 200), fieldCount); err != nil {
			t.Fatalf("add omega %d: %v", ord, err)
		}
	}
	if cap(v.flat) < 256 || cap(v.fieldArena) < 256 {
		t.Fatalf("expected large omega tail capacities >= 256, got flatCap=%d fieldCap=%d", cap(v.flat), cap(v.fieldArena))
	}
	if err := v.add("omega", makeEntry(1, 2, 300), fieldCount); err != nil {
		t.Fatalf("spill omega: %v", err)
	}
	if len(v.flat) != 2 || cap(v.flat) >= 256 {
		t.Fatalf("expected flat arena shrunk after large tail spill, got len=%d cap=%d", len(v.flat), cap(v.flat))
	}
	if len(v.fieldArena) != gammaFieldLen || cap(v.fieldArena) >= 256 {
		t.Fatalf("expected field arena shrunk after large tail spill, got len=%d cap=%d", len(v.fieldArena), cap(v.fieldArena))
	}
	if gp, ok, dup := v.lookup("gamma", 2, 1); !ok || dup || gp.fieldFrequency(5) != 75 {
		t.Fatalf("gamma (2,1) corrupted after arena shrink: ok=%v dup=%v f5=%d", ok, dup, gp.fieldFrequency(5))
	}
}
