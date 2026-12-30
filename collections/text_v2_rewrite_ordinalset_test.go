package collections

import (
	"fmt"
	"math"
	"sort"
	"testing"
)

// TestRewriteTextIndexOrdinalSetParity verifies the contiguity fast path and
// sparse-block fallback in findTextV2RewriteValidityEntry match sort.Search
// across contiguous, gapped, boundary, and single-entry blocks.
func TestRewriteTextIndexOrdinalSetParity(t *testing.T) {
	contiguous := make([]textV2RewriteValidityEntry, 128)
	for i := range contiguous {
		contiguous[i] = textV2RewriteValidityEntry{Ordinal: uint64(1000 + i), Generation: uint64(i + 1)}
	}
	sparse := make([]textV2RewriteValidityEntry, 0, 64)
	for i := 0; i < 128; i += 2 {
		sparse = append(sparse, textV2RewriteValidityEntry{Ordinal: uint64(2000 + i), Generation: uint64(i + 1)})
	}
	single := []textV2RewriteValidityEntry{{Ordinal: 42, Generation: 7}}

	for _, tc := range []struct {
		name    string
		entries []textV2RewriteValidityEntry
		probes  []uint64
	}{
		{name: "empty", entries: nil, probes: []uint64{0, 1}},
		{name: "single", entries: single, probes: []uint64{41, 42, 43}},
		{name: "contiguous", entries: contiguous, probes: []uint64{999, 1000, 1064, 1127, 1128}},
		{name: "sparse_post_rewrite", entries: sparse, probes: []uint64{1999, 2000, 2001, 2064, 2126, 2127}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, ord := range tc.probes {
				got, gotOK := findTextV2RewriteValidityEntry(tc.entries, ord)
				idx := sort.Search(len(tc.entries), func(i int) bool { return tc.entries[i].Ordinal >= ord })
				wantOK := idx < len(tc.entries) && tc.entries[idx].Ordinal == ord
				var want textV2RewriteValidityEntry
				if wantOK {
					want = tc.entries[idx]
				}
				if gotOK != wantOK || got != want {
					t.Fatalf("ord=%d got=(%v,%v) want=(%v,%v)", ord, got, gotOK, want, wantOK)
				}
			}
		})
	}
}

// TestTextIndexStorageStatsLowAllocParity verifies flat-arena single-field,
// multi-field, tail-duplicate, out-of-order spill, and zero-alloc stack-mask
// validation parity in textV2PositionValidation.
func TestTextIndexStorageStatsLowAllocParity(t *testing.T) {
	v := newTextV2PositionValidation()
	// Single-field sequential term uses flat arena with zero inner map.
	for ord := uint64(1); ord <= 64; ord++ {
		if err := v.add("alpha", textV2PostingBlockEntry{
			Ordinal: ord, Generation: 1, TermFrequency: 3, FieldFrequencies: []uint32{3},
		}, 1); err != nil {
			t.Fatalf("add alpha ord=%d: %v", ord, err)
		}
	}
	// Tail duplicate marks duplicate without allocating inner map.
	if err := v.add("alpha", textV2PostingBlockEntry{
		Ordinal: 64, Generation: 1, TermFrequency: 3, FieldFrequencies: []uint32{3},
	}, 1); err != nil {
		t.Fatalf("add alpha dup: %v", err)
	}
	if v.postings["alpha"].entries != nil {
		t.Fatalf("sequential single-field term unexpectedly allocated inner map")
	}
	if p, ok, dup := v.lookup("alpha", 1, 1); !ok || dup || p.fieldFrequency(0) != 3 {
		t.Fatalf("alpha ord=1 got=(%v,%v,%v)", p, ok, dup)
	}
	if _, ok, dup := v.lookup("alpha", 64, 1); !ok || !dup {
		t.Fatalf("alpha ord=64 dup got=(%v,%v)", ok, dup)
	}

	// Multi-field sequential term uses flat arena + fieldArena.
	for ord := uint64(1); ord <= 16; ord++ {
		if err := v.add("beta", textV2PostingBlockEntry{
			Ordinal: ord, Generation: 2, TermFrequency: 5, FieldFrequencies: []uint32{2, 3},
		}, 2); err != nil {
			t.Fatalf("add beta ord=%d: %v", ord, err)
		}
	}
	if v.postings["beta"].entries != nil {
		t.Fatalf("sequential multi-field term unexpectedly allocated inner map")
	}
	if p, ok, dup := v.lookup("beta", 10, 2); !ok || dup || p.fieldFrequency(0) != 2 || p.fieldFrequency(1) != 3 {
		t.Fatalf("beta ord=10 got=(%v,%v,%v)", p, ok, dup)
	}

	// Out-of-order revisit spills only that term safely to the map fallback.
	if err := v.add("alpha", textV2PostingBlockEntry{
		Ordinal: 10, Generation: 1, TermFrequency: 3, FieldFrequencies: []uint32{3},
	}, 1); err != nil {
		t.Fatalf("add alpha revisit: %v", err)
	}
	if _, ok, dup := v.lookup("alpha", 10, 1); !ok || !dup {
		t.Fatalf("alpha ord=10 revisit dup got=(%v,%v)", ok, dup)
	}
	if _, ok, dup := v.lookup("alpha", 1, 1); !ok || dup {
		t.Fatalf("alpha ord=1 after spill got=(%v,%v)", ok, dup)
	}
	if v.postings["beta"].entries != nil {
		t.Fatalf("spilling alpha affected beta")
	}

	// Zero-alloc stack bitmask in validateTextV2PositionValueMatchesPosting.
	def := TextIndexDefinition{Name: "lex", Version: TextIndexVersionV2, StorePositions: true, Fields: []TextIndexField{{Field: "a"}, {Field: "b"}}}
	pos := textV2PositionValue{
		FormatVersion: textV2FormatVersion,
		Ordinal:       10,
		Generation:    2,
		Term:          "beta",
		Fields: []textV2PositionFieldValue{
			{FieldIndex: 0, Frequency: 2, Positions: []uint32{1, 4}},
			{FieldIndex: 1, Frequency: 3, Positions: []uint32{0, 2, 7}},
		},
	}
	posting, _, _ := v.lookup("beta", 10, 2)
	if err := validateTextV2PositionValueMatchesPosting(pos, def, posting); err != nil {
		t.Fatalf("validateTextV2PositionValueMatchesPosting: %v", err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if err := validateTextV2PositionValueMatchesPosting(pos, def, posting); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("validateTextV2PositionValueMatchesPosting allocs=%v want 0", allocs)
	}

	// FieldIndex above MaxInt32 must fail closed without panicking on 32-bit targets.
	badPos := textV2PositionValue{
		FormatVersion: textV2FormatVersion,
		Ordinal:       10,
		Generation:    2,
		Term:          "beta",
		Fields:        []textV2PositionFieldValue{{FieldIndex: math.MaxUint32, Frequency: 1, Positions: []uint32{0}}},
	}
	if err := validateTextV2PositionValueForDefinition(badPos, def); err == nil {
		t.Fatal("expected error for FieldIndex=MaxUint32")
	}
	if err := validateTextV2PositionValueMatchesPosting(badPos, def, posting); err == nil {
		t.Fatal("expected error for FieldIndex=MaxUint32 in matches check")
	}
}

func BenchmarkTextIndexStorageStats50k(b *testing.B) {
	const (
		numTerms   = 1000
		docsPerTrm = 250
	)
	terms := make([]string, numTerms)
	for i := range terms {
		terms[i] = fmt.Sprintf("t%04d", i)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		v := newTextV2PositionValidation()
		for tIdx, term := range terms {
			for d := uint64(1); d <= docsPerTrm; d++ {
				if err := v.add(term, textV2PostingBlockEntry{
					Ordinal: d + uint64(tIdx), Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1},
				}, 1); err != nil {
					b.Fatal(err)
				}
			}
		}
		if v.termEntryCount(terms[0]) != docsPerTrm {
			b.Fatal("unexpected count")
		}
	}
}

func BenchmarkRewriteTextIndexChurn(b *testing.B) {
	contiguous := make([]textV2RewriteValidityEntry, 128)
	for i := range contiguous {
		contiguous[i] = textV2RewriteValidityEntry{Ordinal: uint64(1000 + i), Generation: uint64(i + 1)}
	}
	b.Run("Contiguous_FastPath", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, ok := findTextV2RewriteValidityEntry(contiguous, uint64(1000+(i&127))); !ok {
				b.Fatal("miss")
			}
		}
	})
	b.Run("Contiguous_SortSearch", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			ord := uint64(1000 + (i & 127))
			idx := sort.Search(len(contiguous), func(j int) bool { return contiguous[j].Ordinal >= ord })
			if idx >= len(contiguous) || contiguous[idx].Ordinal != ord {
				b.Fatal("miss")
			}
		}
	})
}
