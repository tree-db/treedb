package collections

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

var w24TextPostBenchSink uint64

func w24TextPostMakeSortedEntries(count int, fieldCount uint32) []textV2PostingBlockEntry {
	entries := make([]textV2PostingBlockEntry, count)
	for i := 0; i < count; i++ {
		fields := make([]uint32, fieldCount)
		var tf uint32
		for f := uint32(0); f < fieldCount; f++ {
			v := uint32((i+int(f))%3 + 1)
			fields[f] = v
			tf += v
		}
		entries[i] = textV2PostingBlockEntry{
			Ordinal:          uint64(i*3 + 1),
			Generation:       uint64(i%7 + 1),
			TermFrequency:    tf,
			FieldFrequencies: fields,
		}
	}
	return entries
}

func w24TextPostShuffleEntries(src []textV2PostingBlockEntry, seed int64) []textV2PostingBlockEntry {
	out := cloneTextV2PostingBlockEntries(src)
	rng := rand.New(rand.NewSource(seed))
	rng.Shuffle(len(out), func(i, j int) {
		out[i], out[j] = out[j], out[i]
	})
	return out
}

func TestW24BuildPostingBlockKVsSortedVsUnsortedParity(t *testing.T) {
	cases := []struct {
		name       string
		term       string
		count      int
		fieldCount uint32
		opts       textV2PostingBlockBuildOptions
	}{
		{
			name:       "single_sealed_2f",
			term:       "w24-single",
			count:      1,
			fieldCount: 2,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed},
		},
		{
			name:       "micro_32_3f",
			term:       "w24-micro",
			count:      32,
			fieldCount: 3,
			opts: textV2PostingBlockBuildOptions{
				Kind:         textV2PostingBlockKindMicro,
				FixedBlockID: true,
				BlockIDStart: 7,
			},
		},
		{
			name:       "sealed_128_2f_tight_summary",
			term:       "w24-tight",
			count:      128,
			fieldCount: 2,
			opts: textV2PostingBlockBuildOptions{
				Kind:    textV2PostingBlockKindSealed,
				docMeta: w19TextPostDocMeta(2),
			},
		},
		{
			name:       "delta_300_4f_chunk_halving",
			term:       "w24-halving",
			count:      300,
			fieldCount: 4,
			opts: textV2PostingBlockBuildOptions{
				Kind:              textV2PostingBlockKindDelta,
				TargetPostings:    128,
				InlineTargetBytes: 128,
				docMeta:           w19TextPostDocMeta(4),
			},
		},
		{
			name:       "sealed_1024_2f_multiblock",
			term:       "w24-multi",
			count:      1024,
			fieldCount: 2,
			opts: textV2PostingBlockBuildOptions{
				Kind:           textV2PostingBlockKindSealed,
				TargetPostings: 128,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sortedInput := w24TextPostMakeSortedEntries(tc.count, tc.fieldCount)
			sortedSnapshot := cloneTextV2PostingBlockEntries(sortedInput)
			unsortedInput := w24TextPostShuffleEntries(sortedInput, int64(tc.count+int(tc.fieldCount)))
			if tc.count > 1 && slices.IsSortedFunc(unsortedInput, func(a, b textV2PostingBlockEntry) int {
				return compareUint64(a.Ordinal, b.Ordinal)
			}) {
				unsortedInput[0], unsortedInput[len(unsortedInput)-1] = unsortedInput[len(unsortedInput)-1], unsortedInput[0]
			}
			unsortedSnapshot := cloneTextV2PostingBlockEntries(unsortedInput)

			gotSorted, err := buildTextV2PostingBlockKVs(tc.term, sortedInput, tc.fieldCount, tc.opts)
			if err != nil {
				t.Fatalf("sorted build failed: %v", err)
			}
			gotUnsorted, err := buildTextV2PostingBlockKVs(tc.term, unsortedInput, tc.fieldCount, tc.opts)
			if err != nil {
				t.Fatalf("unsorted build failed: %v", err)
			}
			if len(gotSorted) != len(gotUnsorted) {
				t.Fatalf("block count mismatch: sorted=%d unsorted=%d", len(gotSorted), len(gotUnsorted))
			}
			for i := range gotSorted {
				if !bytes.Equal(gotSorted[i].Key, gotUnsorted[i].Key) {
					t.Fatalf("block[%d] key mismatch", i)
				}
				if !bytes.Equal(gotSorted[i].Value, gotUnsorted[i].Value) {
					t.Fatalf("block[%d] value mismatch", i)
				}
				if cap(gotSorted[i].Value) != len(gotSorted[i].Value) {
					t.Fatalf("sorted block[%d] cap=%d want exact len=%d", i, cap(gotSorted[i].Value), len(gotSorted[i].Value))
				}
				if cap(gotUnsorted[i].Value) != len(gotUnsorted[i].Value) {
					t.Fatalf("unsorted block[%d] cap=%d want exact len=%d", i, cap(gotUnsorted[i].Value), len(gotUnsorted[i].Value))
				}
			}

			// Verify neither input slice was mutated.
			for i := range sortedInput {
				if sortedInput[i].Ordinal != sortedSnapshot[i].Ordinal ||
					sortedInput[i].Generation != sortedSnapshot[i].Generation ||
					sortedInput[i].TermFrequency != sortedSnapshot[i].TermFrequency ||
					!slices.Equal(sortedInput[i].FieldFrequencies, sortedSnapshot[i].FieldFrequencies) {
					t.Fatalf("sorted input mutated at index %d", i)
				}
				if unsortedInput[i].Ordinal != unsortedSnapshot[i].Ordinal ||
					unsortedInput[i].Generation != unsortedSnapshot[i].Generation ||
					unsortedInput[i].TermFrequency != unsortedSnapshot[i].TermFrequency ||
					!slices.Equal(unsortedInput[i].FieldFrequencies, unsortedSnapshot[i].FieldFrequencies) {
					t.Fatalf("unsorted input mutated at index %d", i)
				}
			}
		})
	}

	t.Run("duplicate_ordinal_error_parity", func(t *testing.T) {
		sortedDup := []textV2PostingBlockEntry{
			{Ordinal: 1, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
			{Ordinal: 5, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
			{Ordinal: 5, Generation: 2, TermFrequency: 1, FieldFrequencies: []uint32{1}},
			{Ordinal: 9, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
		}
		unsortedDup := []textV2PostingBlockEntry{
			{Ordinal: 9, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
			{Ordinal: 5, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
			{Ordinal: 1, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
			{Ordinal: 5, Generation: 2, TermFrequency: 1, FieldFrequencies: []uint32{1}},
		}
		_, errSorted := buildTextV2PostingBlockKVs("dup", sortedDup, 1, textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed})
		_, errUnsorted := buildTextV2PostingBlockKVs("dup", unsortedDup, 1, textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed})
		if errSorted == nil || errUnsorted == nil {
			t.Fatalf("expected duplicate ordinal error: sorted=%v unsorted=%v", errSorted, errUnsorted)
		}
		if errSorted.Error() != errUnsorted.Error() {
			t.Fatalf("duplicate error mismatch: sorted=%q unsorted=%q", errSorted.Error(), errUnsorted.Error())
		}
	})

	t.Run("cow_admission_parity", func(t *testing.T) {
		sortedInput := w24TextPostMakeSortedEntries(64, 2)
		unsortedInput := w24TextPostShuffleEntries(sortedInput, 42)

		var sortedCharge, unsortedCharge uint64
		_, err := buildTextV2PostingBlockKVs("cow", sortedInput, 2, textV2PostingBlockBuildOptions{
			Kind:  textV2PostingBlockKindSealed,
			admit: func(n uint64) error { sortedCharge += n; return nil },
		})
		if err != nil {
			t.Fatalf("sorted COW build failed: %v", err)
		}
		_, err = buildTextV2PostingBlockKVs("cow", unsortedInput, 2, textV2PostingBlockBuildOptions{
			Kind:  textV2PostingBlockKindSealed,
			admit: func(n uint64) error { unsortedCharge += n; return nil },
		})
		if err != nil {
			t.Fatalf("unsorted COW build failed: %v", err)
		}
		if sortedCharge != unsortedCharge {
			t.Fatalf("COW admission charge mismatch: sorted=%d unsorted=%d", sortedCharge, unsortedCharge)
		}

		// Verify ErrCOWCapacity triggers identically when budget is exhausted.
		limit := sortedCharge - 1
		var usedSorted, usedUnsorted uint64
		_, errSorted := buildTextV2PostingBlockKVs("cow", sortedInput, 2, textV2PostingBlockBuildOptions{
			Kind: textV2PostingBlockKindSealed,
			admit: func(n uint64) error {
				if usedSorted+n > limit {
					return memtable.ErrCOWCapacity
				}
				usedSorted += n
				return nil
			},
		})
		_, errUnsorted := buildTextV2PostingBlockKVs("cow", unsortedInput, 2, textV2PostingBlockBuildOptions{
			Kind: textV2PostingBlockKindSealed,
			admit: func(n uint64) error {
				if usedUnsorted+n > limit {
					return memtable.ErrCOWCapacity
				}
				usedUnsorted += n
				return nil
			},
		})
		if !errors.Is(errSorted, memtable.ErrCOWCapacity) || !errors.Is(errUnsorted, memtable.ErrCOWCapacity) {
			t.Fatalf("expected ErrCOWCapacity: sorted=%v unsorted=%v", errSorted, errUnsorted)
		}
	})
}

func TestW24ProcessRewriteTermOwnershipNoAliasing(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const numDocs = 6
	for i := 1; i <= numDocs; i++ {
		if _, err := col.Insert([]byte(fmt.Sprintf("d%d", i)), []byte(`{"body":"alpha beta"}`)); err != nil {
			t.Fatalf("Insert d%d: %v", i, err)
		}
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "body"}},
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
		if !ok {
			t.Fatal("missing lexical index")
		}
		searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
		if err != nil {
			t.Fatalf("newTextV2SearchContext: %v", err)
		}

		entries := make([]textV2PostingBlockEntry, numDocs)
		for i := 0; i < numDocs; i++ {
			entries[i] = textV2PostingBlockEntry{
				Ordinal:          uint64(i + 1),
				Generation:       1,
				TermFrequency:    1,
				FieldFrequencies: []uint32{1},
			}
		}
		termStats := textV2TermStatsValue{
			StatsGeneration:    searchCtx.status.RootGeneration,
			DocumentFrequency:  numDocs,
			TotalTermFrequency: numDocs,
			PostingBlockCount:  3,
		}

		t.Run("with_old_keys_replaces_and_deletes_obsolete", func(t *testing.T) {
			plan := &textV2RewritePlan{
				postingBlocksTable: nativeTextTable(0),
				termsTable:         nativeTextTable(0),
				docIDTable:         nativeTextTable(0),
				docMapTable:        nativeTextTable(0),
				normTable:          nativeTextTable(0),
				generationsTable:   nativeTextTable(1),
				nextStatus:         searchCtx.status,
			}
			defer resetTextV2RewritePlanTables(plan)

			keptKey := encodeTextV2PostingBlockKey("alpha", 1, 1)
			obsoleteKey1 := encodeTextV2PostingBlockKey("alpha", 1, 99)
			obsoleteKey2 := encodeTextV2PostingBlockKey("alpha", 4, 100)
			term := &textV2PostingRewriteTerm{
				term:            "alpha",
				oldKeys:         [][]byte{append([]byte(nil), keptKey...), append([]byte(nil), obsoleteKey1...), append([]byte(nil), obsoleteKey2...)},
				oldBlocks:       3,
				oldSealedBlocks: 1,
				oldMicroBlocks:  2,
				nonSealed:       true,
				postings:        numDocs,
				entries:         cloneTextV2PostingBlockEntries(entries),
			}

			cache := newTextV2RewriteBlockCache()
			// TargetPostings=2 splits 6 postings into 3 sealed blocks:
			// (start=1,id=1), (start=3,id=2), (start=5,id=3).
			if err := plan.processRewriteTerm(snap, catalog, idxDef, searchCtx, searchCtx.status, cache, term, termStats, 2, true, nil); err != nil {
				t.Fatalf("processRewriteTerm: %v", err)
			}

			// Mutate term.oldKeys after processRewriteTerm to prove no aliasing.
			for i := range term.oldKeys {
				for j := range term.oldKeys[i] {
					term.oldKeys[i][j] ^= 0xff
				}
			}

			if plan.stats.PostingBlocksWritten != 3 {
				t.Fatalf("PostingBlocksWritten=%d want 3", plan.stats.PostingBlocksWritten)
			}
			if plan.stats.PostingBlocksDeleted != 2 {
				t.Fatalf("PostingBlocksDeleted=%d want 2", plan.stats.PostingBlocksDeleted)
			}

			// Check new blocks exist and decode cleanly with exact ordinals.
			wantStarts := []struct {
				start uint64
				id    uint64
				ords  []uint64
			}{
				{1, 1, []uint64{1, 2}},
				{3, 2, []uint64{3, 4}},
				{5, 3, []uint64{5, 6}},
			}
			seenVals := make([][]byte, 0, len(wantStarts))
			for _, w := range wantStarts {
				key := encodeTextV2PostingBlockKey("alpha", w.start, w.id)
				val, deleted, found := plan.postingBlocksTable.Get(key)
				if !found || deleted {
					t.Fatalf("new block (%d,%d): found=%v deleted=%v want live", w.start, w.id, found, deleted)
				}
				decoded, err := decodeTextV2PostingBlockValue(val)
				if err != nil {
					t.Fatalf("decode block (%d,%d): %v", w.start, w.id, err)
				}
				if len(decoded.Entries) != len(w.ords) {
					t.Fatalf("block (%d,%d) entries=%d want %d", w.start, w.id, len(decoded.Entries), len(w.ords))
				}
				for i, ord := range w.ords {
					if decoded.Entries[i].Ordinal != ord {
						t.Fatalf("block (%d,%d) entry[%d] ord=%d want %d", w.start, w.id, i, decoded.Entries[i].Ordinal, ord)
					}
				}
				seenVals = append(seenVals, val)
			}

			// Verify obsolete keys are tombstoned in postingBlocksTable.
			for _, obs := range [][]byte{obsoleteKey1, obsoleteKey2} {
				_, deleted, found := plan.postingBlocksTable.Get(obs)
				if !found || !deleted {
					t.Fatalf("obsolete key: found=%v deleted=%v want deleted", found, deleted)
				}
			}

			// Verify stored block values do not alias each other.
			if len(seenVals) >= 2 && &seenVals[0][0] == &seenVals[1][0] {
				t.Fatalf("distinct blocks alias the same backing array")
			}
		})

		t.Run("without_old_keys_skips_newKeySet", func(t *testing.T) {
			plan := &textV2RewritePlan{
				postingBlocksTable: nativeTextTable(0),
				termsTable:         nativeTextTable(0),
				docIDTable:         nativeTextTable(0),
				docMapTable:        nativeTextTable(0),
				normTable:          nativeTextTable(0),
				generationsTable:   nativeTextTable(1),
				nextStatus:         searchCtx.status,
			}
			defer resetTextV2RewritePlanTables(plan)

			term := &textV2PostingRewriteTerm{
				term:            "alpha",
				oldBlocks:       1,
				oldSealedBlocks: 1,
				postings:        numDocs,
				entries:         cloneTextV2PostingBlockEntries(entries),
			}
			cache := newTextV2RewriteBlockCache()
			if err := plan.processRewriteTerm(snap, catalog, idxDef, searchCtx, searchCtx.status, cache, term, termStats, 3, true, nil); err != nil {
				t.Fatalf("processRewriteTerm: %v", err)
			}
			if plan.stats.PostingBlocksWritten != 2 || plan.stats.PostingBlocksDeleted != 0 {
				t.Fatalf("written=%d deleted=%d want written=2 deleted=0", plan.stats.PostingBlocksWritten, plan.stats.PostingBlocksDeleted)
			}
			for i, start := range []uint64{1, 4} {
				key := encodeTextV2PostingBlockKey("alpha", start, uint64(i+1))
				val, deleted, found := plan.postingBlocksTable.Get(key)
				if !found || deleted {
					t.Fatalf("block (%d,%d): found=%v deleted=%v want live", start, i+1, found, deleted)
				}
				if _, err := decodeTextV2PostingBlockValue(val); err != nil {
					t.Fatalf("decode block (%d,%d): %v", start, i+1, err)
				}
			}
		})
	})
}

func BenchmarkW24BuildPostingBlockKVsSorted(b *testing.B) {
	cases := []struct {
		name       string
		count      int
		fieldCount uint32
		reverse    bool
	}{
		{name: "sorted_256_2f", count: 256, fieldCount: 2, reverse: false},
		{name: "sorted_20000_2f", count: 20000, fieldCount: 2, reverse: false},
		{name: "unsorted_20000_2f", count: 20000, fieldCount: 2, reverse: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			entries := w19TextPostMakeEntries(tc.count, tc.fieldCount, tc.reverse)
			opts := textV2PostingBlockBuildOptions{
				Kind:           textV2PostingBlockKindSealed,
				TargetPostings: textV2PostingBlockTargetPostings,
				BlockIDStart:   1,
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint64
			for i := 0; i < b.N; i++ {
				kvs, err := buildTextV2PostingBlockKVs("benchmark-term", entries, tc.fieldCount, opts)
				if err != nil {
					b.Fatal(err)
				}
				sink += uint64(len(kvs))
			}
			w24TextPostBenchSink = sink
		})
	}
}
