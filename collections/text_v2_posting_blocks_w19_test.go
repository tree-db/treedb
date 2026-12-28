package collections

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"treedb.dev/internal/memtable"
)

var w19TextPostBenchSink uint64

func w19TextPostMakeEntries(count int, fieldCount uint32, reverse bool) []textV2PostingBlockEntry {
	entries := make([]textV2PostingBlockEntry, count)
	for i := 0; i < count; i++ {
		idx := i
		if reverse {
			idx = count - 1 - i
		}
		fields := make([]uint32, fieldCount)
		var tf uint32
		for f := uint32(0); f < fieldCount; f++ {
			v := uint32((idx+int(f))%3 + 1)
			fields[f] = v
			tf += v
		}
		entries[i] = textV2PostingBlockEntry{
			Ordinal:          uint64(idx*3 + 1),
			Generation:       uint64(idx%7 + 1),
			TermFrequency:    tf,
			FieldFrequencies: fields,
		}
	}
	return entries
}

func w19TextPostSnapshotEntries(entries []textV2PostingBlockEntry) []textV2PostingBlockEntry {
	return cloneTextV2PostingBlockEntries(entries)
}

func w19TextPostDocMeta(fieldCount uint32) func(ordinal uint64) ([]uint32, []byte, bool) {
	return func(ordinal uint64) ([]uint32, []byte, bool) {
		lens := make([]uint32, fieldCount)
		for i := range lens {
			lens[i] = uint32(ordinal%19 + uint64(i) + 1)
		}
		return lens, []byte(fmt.Sprintf("doc-%06d", ordinal)), true
	}
}

func w19TextPostReferenceEncode(t testing.TB, kind textV2PostingBlockKind, entries []textV2PostingBlockEntry, fieldCount uint32, blockID uint64, docMeta func(uint64) ([]uint32, []byte, bool)) []byte {
	t.Helper()
	if kind == 0 {
		kind = textV2PostingBlockKindSealed
	}
	block, err := newTextV2PostingBlockValueFromSorted(kind, cloneTextV2PostingBlockEntries(entries), fieldCount, blockID)
	if err != nil {
		t.Fatalf("reference newTextV2PostingBlockValueFromSorted: %v", err)
	}
	populateTextV2PostingBlockTightSummary(&block, fieldCount, docMeta)
	return encodeTextV2PostingBlockValueFromSorted(block, block.Entries)
}

func TestW19TextPostParityAndExactCapacity(t *testing.T) {
	cases := []struct {
		name       string
		term       string
		count      int
		fieldCount uint32
		reverse    bool
		opts       textV2PostingBlockBuildOptions
	}{
		{
			name:       "single_sealed_2f",
			term:       "alpha",
			count:      1,
			fieldCount: 2,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed},
		},
		{
			name:       "micro_reverse_3f",
			term:       "beta",
			count:      16,
			fieldCount: 3,
			reverse:    true,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindMicro, FixedBlockID: true, BlockIDStart: 9},
		},
		{
			name:       "sealed_128_2f_with_meta",
			term:       "gamma",
			count:      128,
			fieldCount: 2,
			reverse:    true,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed, docMeta: w19TextPostDocMeta(2)},
		},
		{
			name:       "delta_multichunk_300_4f",
			term:       "delta-term",
			count:      300,
			fieldCount: 4,
			reverse:    true,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindDelta, TargetPostings: 100, BlockIDStart: 5, docMeta: w19TextPostDocMeta(4)},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entries := w19TextPostMakeEntries(tc.count, tc.fieldCount, tc.reverse)
			sortedRef := cloneTextV2PostingBlockEntries(entries)
			slices.SortFunc(sortedRef, func(a, b textV2PostingBlockEntry) int {
				return compareUint64(a.Ordinal, b.Ordinal)
			})

			kvs, err := buildTextV2PostingBlockKVs(tc.term, entries, tc.fieldCount, tc.opts)
			if err != nil {
				t.Fatalf("buildTextV2PostingBlockKVs: %v", err)
			}
			if len(kvs) == 0 {
				t.Fatalf("expected non-empty output")
			}

			blockID := tc.opts.BlockIDStart
			if blockID == 0 {
				blockID = 1
			}
			offset := 0
			for i, kv := range kvs {
				if cap(kv.Value) != len(kv.Value) {
					t.Fatalf("kv[%d] cap(Value)=%d want exact len(Value)=%d", i, cap(kv.Value), len(kv.Value))
				}
				decoded, err := decodeTextV2PostingBlockValue(kv.Value)
				if err != nil {
					t.Fatalf("kv[%d] decode: %v", i, err)
				}
				chunkLen := len(decoded.Entries)
				wantKey := encodeTextV2PostingBlockKey(tc.term, sortedRef[offset].Ordinal, blockID)
				if !bytes.Equal(kv.Key, wantKey) {
					t.Fatalf("kv[%d] key mismatch", i)
				}
				wantVal := w19TextPostReferenceEncode(t, tc.opts.Kind, sortedRef[offset:offset+chunkLen], tc.fieldCount, blockID, tc.opts.docMeta)
				if !bytes.Equal(kv.Value, wantVal) {
					t.Fatalf("kv[%d] value bytes differ from reference encoder (got len=%d want len=%d)", i, len(kv.Value), len(wantVal))
				}
				offset += chunkLen
				if !tc.opts.FixedBlockID {
					blockID++
				}
			}
			if offset != len(sortedRef) {
				t.Fatalf("consumed %d entries want %d", offset, len(sortedRef))
			}
		})
	}
}

func TestW19TextPostShrinkingRetryPath(t *testing.T) {
	const fieldCount = uint32(4)
	const inlineTarget = 96
	entries := w19TextPostMakeEntries(64, fieldCount, true)
	sortedRef := cloneTextV2PostingBlockEntries(entries)
	slices.SortFunc(sortedRef, func(a, b textV2PostingBlockEntry) int {
		return compareUint64(a.Ordinal, b.Ordinal)
	})

	kvs, err := buildTextV2PostingBlockKVs("shrink", entries, fieldCount, textV2PostingBlockBuildOptions{
		Kind:              textV2PostingBlockKindSealed,
		TargetPostings:    64,
		InlineTargetBytes: inlineTarget,
		docMeta:           w19TextPostDocMeta(fieldCount),
	})
	if err != nil {
		t.Fatalf("buildTextV2PostingBlockKVs shrinking retry: %v", err)
	}
	if len(kvs) < 2 {
		t.Fatalf("expected shrinking retry to split into multiple blocks, got %d", len(kvs))
	}

	offset := 0
	blockID := uint64(1)
	for i, kv := range kvs {
		if cap(kv.Value) != len(kv.Value) {
			t.Fatalf("kv[%d] cap(Value)=%d want exact len(Value)=%d", i, cap(kv.Value), len(kv.Value))
		}
		decoded, err := decodeTextV2PostingBlockValue(kv.Value)
		if err != nil {
			t.Fatalf("kv[%d] decode: %v", i, err)
		}
		chunkLen := len(decoded.Entries)
		if chunkLen > 1 && len(kv.Value) > inlineTarget {
			t.Fatalf("kv[%d] chunkLen=%d len(Value)=%d exceeds inlineTarget=%d", i, chunkLen, len(kv.Value), inlineTarget)
		}
		wantVal := w19TextPostReferenceEncode(t, textV2PostingBlockKindSealed, sortedRef[offset:offset+chunkLen], fieldCount, blockID, w19TextPostDocMeta(fieldCount))
		if !bytes.Equal(kv.Value, wantVal) {
			t.Fatalf("kv[%d] value mismatch after shrinking retry", i)
		}
		offset += chunkLen
		blockID++
	}
	if offset != len(sortedRef) {
		t.Fatalf("consumed %d entries want %d", offset, len(sortedRef))
	}

	// Verify admission error path preserves ErrCOWCapacity and leaves pools usable.
	var charged uint64
	admitCalls := 0
	_, err = buildTextV2PostingBlockKVs("admit-fail", entries, fieldCount, textV2PostingBlockBuildOptions{
		Kind:              textV2PostingBlockKindSealed,
		TargetPostings:    64,
		InlineTargetBytes: inlineTarget,
		admit: func(n uint64) error {
			admitCalls++
			charged += n
			if admitCalls >= 3 {
				return memtable.ErrCOWCapacity
			}
			return nil
		},
	})
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected ErrCOWCapacity, got %v", err)
	}
	if charged == 0 {
		t.Fatalf("expected positive COW admission charge before error")
	}

	// Follow-up call must succeed cleanly after error-path defer return.
	followUp, err := buildTextV2PostingBlockKVs("admit-ok", entries[:8], fieldCount, textV2PostingBlockBuildOptions{
		Kind: textV2PostingBlockKindSealed,
	})
	if err != nil || len(followUp) != 1 {
		t.Fatalf("follow-up build failed: len=%d err=%v", len(followUp), err)
	}
}

func TestW19TextPostInputAndOutputIsolation(t *testing.T) {
	const fieldCount = uint32(2)
	entries := w19TextPostMakeEntries(40, fieldCount, true)
	origSnapshot := w19TextPostSnapshotEntries(entries)

	kvs1, err := buildTextV2PostingBlockKVs("iso-1", entries, fieldCount, textV2PostingBlockBuildOptions{
		Kind:           textV2PostingBlockKindSealed,
		TargetPostings: 16,
	})
	if err != nil {
		t.Fatalf("build iso-1: %v", err)
	}

	// Input slice order and FieldFrequencies must remain completely untouched.
	if len(entries) != len(origSnapshot) {
		t.Fatalf("input len changed")
	}
	for i := range entries {
		if entries[i].Ordinal != origSnapshot[i].Ordinal ||
			entries[i].Generation != origSnapshot[i].Generation ||
			entries[i].TermFrequency != origSnapshot[i].TermFrequency ||
			entries[i].Flags != origSnapshot[i].Flags ||
			!slices.Equal(entries[i].FieldFrequencies, origSnapshot[i].FieldFrequencies) {
			t.Fatalf("input entry[%d] mutated: got %+v want %+v", i, entries[i], origSnapshot[i])
		}
	}

	savedVals := make([][]byte, len(kvs1))
	savedKeys := make([][]byte, len(kvs1))
	for i, kv := range kvs1 {
		savedKeys[i] = bytes.Clone(kv.Key)
		savedVals[i] = bytes.Clone(kv.Value)
	}

	// Mutate caller input and rebuild another term to force pool reuse.
	for i := range entries {
		entries[i].FieldFrequencies[0] += 10
		entries[i].TermFrequency += 10
	}
	if _, err := buildTextV2PostingBlockKVs("iso-2", entries, fieldCount, textV2PostingBlockBuildOptions{
		Kind:           textV2PostingBlockKindSealed,
		TargetPostings: 16,
	}); err != nil {
		t.Fatalf("build iso-2: %v", err)
	}

	for i, kv := range kvs1 {
		if !bytes.Equal(kv.Key, savedKeys[i]) {
			t.Fatalf("kvs1[%d].Key corrupted after subsequent pool reuse", i)
		}
		if !bytes.Equal(kv.Value, savedVals[i]) {
			t.Fatalf("kvs1[%d].Value corrupted after subsequent pool reuse", i)
		}
	}
}

func TestW19TextPostConcurrentRace(t *testing.T) {
	const workers = 12
	const iters = 20
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			fieldCount := uint32(id%4 + 1)
			base := w19TextPostMakeEntries(48+(id%5)*17, fieldCount, id%2 == 0)
			opts := textV2PostingBlockBuildOptions{
				Kind:           textV2PostingBlockKindSealed,
				TargetPostings: uint32(16 + (id%3)*16),
			}
			if id%3 == 0 {
				opts.InlineTargetBytes = 128
				opts.docMeta = w19TextPostDocMeta(fieldCount)
			}
			for iter := 0; iter < iters; iter++ {
				kvs, err := buildTextV2PostingBlockKVs(fmt.Sprintf("w%d-i%d", id, iter), base, fieldCount, opts)
				if err != nil {
					errCh <- err
					return
				}
				for _, kv := range kvs {
					if cap(kv.Value) != len(kv.Value) {
						errCh <- fmt.Errorf("worker %d iter %d: cap=%d len=%d", id, iter, cap(kv.Value), len(kv.Value))
						return
					}
					if _, err := decodeTextV2PostingBlockValue(kv.Value); err != nil {
						errCh <- fmt.Errorf("worker %d iter %d decode: %w", id, iter, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestW19TextPostPoolBoundsAndClear(t *testing.T) {
	// Normal unsorted call must leave any pooled entry slice cleared and within cap.
	small := w19TextPostMakeEntries(32, 2, true)
	if _, err := buildTextV2PostingBlockKVs("pool-clear", small, 2, textV2PostingBlockBuildOptions{
		Kind: textV2PostingBlockKindSealed,
	}); err != nil {
		t.Fatalf("small build: %v", err)
	}
	if s, ok := textV2PostingBlockEntryPool.pop(); ok {
		if len(s) != 0 {
			t.Fatalf("pooled entry slice len=%d want 0", len(s))
		}
		if cap(s) > textV2PostingBlockEntryPoolMaxCap {
			t.Fatalf("pooled entry slice cap=%d exceeds max %d", cap(s), textV2PostingBlockEntryPoolMaxCap)
		}
		for i, entry := range s[:cap(s)] {
			if entry.FieldFrequencies != nil || entry.Ordinal != 0 || entry.Generation != 0 || entry.TermFrequency != 0 || entry.Flags != 0 {
				t.Fatalf("pooled entry[%d] not cleared: %+v", i, entry)
			}
		}
		textV2PostingBlockEntryPool.put(s)
	} else {
		t.Fatalf("expected unsorted small build to populate bounded entry freelist")
	}
	if pooled, _ := textV2PostingBlockEncScratchPool.Get().(*[]byte); pooled != nil {
		b := *pooled
		if len(b) != 0 {
			t.Fatalf("pooled encScratch len=%d want 0", len(b))
		}
		if cap(b) > textV2PostingBlockMaxValueBytes {
			t.Fatalf("pooled encScratch cap=%d exceeds max %d", cap(b), textV2PostingBlockMaxValueBytes)
		}
		textV2PostingBlockEncScratchPool.Put(pooled)
	}

	// Oversized unsorted input (> textV2PostingBlockEntryPoolMaxCap) must succeed
	// without returning an oversized slice into textV2PostingBlockEntryPool.
	oversizedCount := textV2PostingBlockEntryPoolMaxCap + 1
	oversized := w19TextPostMakeEntries(oversizedCount, 1, true)
	kvs, err := buildTextV2PostingBlockKVs("pool-oversized", oversized, 1, textV2PostingBlockBuildOptions{
		Kind:           textV2PostingBlockKindSealed,
		TargetPostings: 128,
	})
	if err != nil {
		t.Fatalf("oversized build: %v", err)
	}
	if len(kvs) == 0 {
		t.Fatalf("expected non-empty oversized output")
	}
	if cap(kvs[0].Value) != len(kvs[0].Value) {
		t.Fatalf("oversized kvs[0] cap=%d want exact len=%d", cap(kvs[0].Value), len(kvs[0].Value))
	}
	var popped [][]textV2PostingBlockEntry
	defer func() {
		for _, p := range popped {
			textV2PostingBlockEntryPool.put(p)
		}
	}()
	for {
		s, ok := textV2PostingBlockEntryPool.pop()
		if !ok {
			break
		}
		if cap(s) > textV2PostingBlockEntryPoolMaxCap {
			t.Fatalf("oversized entry slice retained in pool: cap=%d > max=%d", cap(s), textV2PostingBlockEntryPoolMaxCap)
		}
		popped = append(popped, s)
	}
	if items, idleBytes := textV2PostingBlockEntryPool.stats(); items != 0 || idleBytes != 0 {
		t.Fatalf("drained pool stats=(%d, %d) want (0, 0)", items, idleBytes)
	}
	// Verify idle-byte bound holds under repeated max-sized puts.
	for i := 0; i < 6; i++ {
		textV2PostingBlockEntryPool.put(make([]textV2PostingBlockEntry, textV2PostingBlockEntryPoolMaxCap))
	}
	if _, idleBytes := textV2PostingBlockEntryPool.stats(); idleBytes > textV2PostingBlockEntryPoolMaxIdleBytes {
		t.Fatalf("idleBytes=%d exceeds max %d", idleBytes, textV2PostingBlockEntryPoolMaxIdleBytes)
	}
	for {
		if _, ok := textV2PostingBlockEntryPool.pop(); !ok {
			break
		}
	}
}

func BenchmarkW19BuildTextV2PostingBlockKVs(b *testing.B) {
	cases := []struct {
		name       string
		count      int
		fieldCount uint32
		opts       textV2PostingBlockBuildOptions
	}{
		{
			name:       "sealed_128_2f",
			count:      128,
			fieldCount: 2,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed, TargetPostings: 128},
		},
		{
			name:       "sealed_512_4f",
			count:      512,
			fieldCount: 4,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed, TargetPostings: 128},
		},
		{
			name:       "shrinking_retry_128_2f",
			count:      128,
			fieldCount: 2,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed, TargetPostings: 128, InlineTargetBytes: 192},
		},
		{
			name:       "tight_summary_128_4f",
			count:      128,
			fieldCount: 4,
			opts:       textV2PostingBlockBuildOptions{Kind: textV2PostingBlockKindSealed, TargetPostings: 128, docMeta: w19TextPostDocMeta(4)},
		},
	}

	for _, tc := range cases {
		entries := w19TextPostMakeEntries(tc.count, tc.fieldCount, true)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				kvs, err := buildTextV2PostingBlockKVs("bench-term", entries, tc.fieldCount, tc.opts)
				if err != nil {
					b.Fatal(err)
				}
				var sum uint64
				for _, kv := range kvs {
					sum += uint64(len(kv.Key) + len(kv.Value))
				}
				w19TextPostBenchSink += sum
			}
		})
	}
}
