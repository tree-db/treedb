package collections

import (
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func TestVectorIndexOrdinalFilterSparseMemBytes(t *testing.T) {
	// 10 hits across a 100,000-row domain should use SmallSorted (<512 B)
	// rather than allocating a 12.5 KiB dense bitset + uint32 slice.
	raw := []uint32{95000, 12, 4000, 12, 77777, 1, 50000, 333, 99999, 25000, 65536}
	set, err := buildOrdinalSetFromUnsortedU32(raw)
	if err != nil {
		t.Fatalf("buildOrdinalSetFromUnsortedU32: %v", err)
	}
	f := &VectorIndexOrdinalFilter{
		rowCount: 100_000,
		set:      set,
	}
	if f.EligibleCount() != 10 {
		t.Fatalf("EligibleCount=%d want 10", f.EligibleCount())
	}
	if got := f.MemBytes(); got >= 512 {
		t.Fatalf("sparse 10-of-100k MemBytes=%d want <512", got)
	}
	for _, want := range []int{1, 12, 333, 4000, 25000, 50000, 65536, 77777, 95000, 99999} {
		if !f.containsOrdinal(want) {
			t.Fatalf("missing expected ordinal %d", want)
		}
	}
	for _, absent := range []int{-1, 0, 2, 13, 65535, 100_000} {
		if f.containsOrdinal(absent) {
			t.Fatalf("unexpected hit for absent ordinal %d", absent)
		}
	}
	ords := f.materializeOrdinals(nil)
	if len(ords) != 10 || ords[0] != 1 || ords[9] != 99999 {
		t.Fatalf("materializeOrdinals=%v", ords)
	}
	bm := f.materializeBitmap(nil)
	if !onlineBitsetContains(bm, 65536) || onlineBitsetContains(bm, 65535) {
		t.Fatalf("materializeBitmap mismatch at 65536 boundary")
	}
}

func TestResolveQuantizedPreparedAllowedOrdinals(t *testing.T) {
	// Passthrough when HasCandidateRows is false.
	base := []uint64{0b1010}
	got, has, adm, empty, err := resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		AllowedOrdinals:    base,
		HasAllowedOrdinals: true,
	}, 4)
	if err != nil || empty || adm != nil || !has || len(got) != 1 || got[0] != 0b1010 {
		t.Fatalf("passthrough got=(%v,%v,%v,%v,%v)", got, has, adm, empty, err)
	}

	// Domain mismatch fails closed.
	wrong, err := typedcolumn.NewAllRowSelection(5)
	if err != nil {
		t.Fatalf("NewAllRowSelection: %v", err)
	}
	if _, _, _, _, err := resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		CandidateRows:    wrong,
		HasCandidateRows: true,
	}, 4); err == nil {
		t.Fatal("expected domain mismatch error")
	}

	// Positive CandidateLimit and StrictScoreBudget fail closed.
	one, err := typedcolumn.NewSparseRowSelection(4, []int{1})
	if err != nil {
		t.Fatalf("NewSparseRowSelection: %v", err)
	}
	if _, _, _, _, err := resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		CandidateRows:    one,
		HasCandidateRows: true,
		CandidateLimit:   1,
	}, 4); err == nil {
		t.Fatal("expected CandidateLimit rejection")
	}
	if _, _, _, _, err := resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		CandidateRows:     one,
		HasCandidateRows:  true,
		StrictScoreBudget: true,
	}, 4); err == nil {
		t.Fatal("expected StrictScoreBudget rejection")
	}

	// Empty candidate rows short-circuits.
	none, err := typedcolumn.NewEmptyRowSelection(4)
	if err != nil {
		t.Fatalf("NewEmptyRowSelection: %v", err)
	}
	if _, _, _, empty, err := resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		CandidateRows:    none,
		HasCandidateRows: true,
	}, 4); err != nil || !empty {
		t.Fatalf("empty got=(empty=%v,err=%v)", empty, err)
	}

	// Intersection with AllowedOrdinals returns sparse admission (no dense bitmap).
	cand, err := typedcolumn.NewSparseRowSelection(4, []int{1, 2})
	if err != nil {
		t.Fatalf("NewSparseRowSelection: %v", err)
	}
	got, has, adm, empty, err = resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		AllowedOrdinals:    []uint64{0b1010}, // rows 1, 3
		HasAllowedOrdinals: true,
		CandidateRows:      cand,
		HasCandidateRows:   true,
	}, 4)
	if err != nil || empty || has || len(got) != 0 || adm == nil {
		t.Fatalf("intersection got=(%v,%v,%v,%v,%v)", got, has, adm, empty, err)
	}
	if adm.bitmap != nil || adm.eligibleCount() != 1 || !adm.hasSelectedSeeds() || adm.selectedSeedCount() != 1 {
		t.Fatalf("unexpected sparse admission: %+v", adm)
	}
	if seed, ok := adm.selectedSeedAt(0); !ok || seed != 1 {
		t.Fatalf("selectedSeedAt(0)=(%d,%v) want (1,true)", seed, ok)
	}
	if !adm.admits(1) || adm.admits(2) || adm.admits(3) || adm.admits(-1) || adm.admits(4) {
		t.Fatalf("unexpected admits results for sparse admission")
	}

	// Disjoint intersection short-circuits empty.
	disjoint, err := typedcolumn.NewSparseRowSelection(4, []int{0, 2})
	if err != nil {
		t.Fatalf("NewSparseRowSelection: %v", err)
	}
	if _, _, _, empty, err := resolveQuantizedPreparedAllowedOrdinals(columnVectorGraphNativeSearchOptions{
		AllowedOrdinals:    []uint64{0b1010}, // rows 1, 3
		HasAllowedOrdinals: true,
		CandidateRows:      disjoint,
		HasCandidateRows:   true,
	}, 4); err != nil || !empty {
		t.Fatalf("disjoint got=(empty=%v,err=%v)", empty, err)
	}
}
