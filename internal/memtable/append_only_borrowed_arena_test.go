package memtable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"testing"
	"unsafe"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

type testDirectChunkArena struct {
	chunkCap int
	chunks   [][]byte
	cur      []byte
	pos      int
}

func (a *testDirectChunkArena) copyValue(value []byte) (chunk []byte, off uint32, length uint32) {
	if len(value) == 0 {
		return nil, 0, 0
	}
	if a.cur == nil || len(a.cur)-a.pos < len(value) {
		c := a.chunkCap
		if c < len(value) {
			c = len(value)
		}
		buf := make([]byte, c)
		a.chunks = append(a.chunks, buf)
		a.cur = buf
		a.pos = 0
	}
	off = uint32(a.pos)
	copy(a.cur[a.pos:a.pos+len(value)], value)
	a.pos += len(value)
	return a.cur, off, uint32(len(value))
}

func TestAppendOnlyBorrowedChunkDirectArena_RoundTripZeroExtVals(t *testing.T) {
	m := NewAppendOnlyWithCapacity(64 << 10)
	arena := &testDirectChunkArena{chunkCap: 4096}

	const total = 400
	entries := make([]batchpkg.Entry, 0, total)
	expected := make(map[string][]byte, total)
	for i := 0; i < total; i++ {
		var k [16]byte
		binary.BigEndian.PutUint64(k[0:8], 1)
		binary.BigEndian.PutUint64(k[8:16], uint64(i))
		v := make([]byte, 256)
		for j := range v {
			v[j] = byte((i*37 + j) & 0xff)
		}
		keyCopy := append([]byte(nil), k[:]...)
		entries = append(entries, batchpkg.Entry{
			Type:     batchpkg.OpPut,
			Key:      keyCopy,
			Value:    v,
			Revision: page.EntryRevision(i + 1),
		})
		expected[string(keyCopy)] = append([]byte(nil), v...)
	}

	copied := m.ApplyCopySortedBatchWithValueChunkCopierTrusted(entries, arena.copyValue, false, nil)
	if !copied {
		t.Fatalf("expected ApplyCopySortedBatchWithValueChunkCopierTrusted to report copiedValues=true")
	}

	// Mutate caller input buffers to prove values were copied into arena chunks.
	for i := range entries {
		entries[i].Value[0] ^= 0xff
		entries[i].Key[0] ^= 0xff
	}

	if got := m.ExtValsLen(); got != 0 {
		t.Fatalf("extVals len=%d want 0 on borrowed chunk path", got)
	}
	m.mu.RLock()
	extValsCap := cap(m.extVals)
	borrowedChunks := len(m.borrowedValChunks)
	m.mu.RUnlock()
	if extValsCap != 0 {
		t.Fatalf("extVals cap=%d want 0 on borrowed chunk path", extValsCap)
	}
	if borrowedChunks != len(arena.chunks) || borrowedChunks < 2 {
		t.Fatalf("borrowedValChunks=%d want=%d (>=2)", borrowedChunks, len(arena.chunks))
	}

	// Overwrite and delete via ApplyIndexedBatchWithValueChunkCopier (unsorted path).
	var k10, k20, kEmpty [16]byte
	binary.BigEndian.PutUint64(k10[0:8], 1)
	binary.BigEndian.PutUint64(k10[8:16], 10)
	binary.BigEndian.PutUint64(k20[0:8], 1)
	binary.BigEndian.PutUint64(k20[8:16], 20)
	binary.BigEndian.PutUint64(kEmpty[0:8], 1)
	binary.BigEndian.PutUint64(kEmpty[8:16], total+5)
	newV10 := bytes.Repeat([]byte{0xab}, 256)
	updateEntries := []batchpkg.Entry{
		{Type: batchpkg.OpDelete, Key: k20[:], Revision: 9001},
		{Type: batchpkg.OpPut, Key: k10[:], Value: newV10, Revision: 9002},
		{Type: batchpkg.OpPut, Key: kEmpty[:], Value: nil, Revision: 9003},
	}
	m.ApplyIndexedBatchWithValueChunkCopier(updateEntries, []int{0, 1, 2}, nil, false, false, arena.copyValue, false)
	delete(expected, string(k20[:]))
	expected[string(k10[:])] = append([]byte(nil), newV10...)
	expected[string(kEmpty[:])] = nil

	if got := m.ExtValsLen(); got != 0 {
		t.Fatalf("extVals len after indexed updates=%d want 0", got)
	}

	verify := func(phase string) {
		t.Helper()
		// Verify deleted key returns tombstone.
		if _, deleted, ok := m.Get(k20[:]); !ok || !deleted {
			t.Fatalf("%s: expected deleted key k20 to report deleted=true ok=true, got deleted=%v ok=%v", phase, deleted, ok)
		}
		// Verify Get + subslice cap safety (append cannot clobber adjacent chunk bytes).
		for kStr, want := range expected {
			got, deleted, ok := m.Get([]byte(kStr))
			if !ok || deleted {
				t.Fatalf("%s: Get missing/deleted key", phase)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("%s: Get value mismatch", phase)
			}
			if len(got) > 0 && cap(got) != len(got) {
				t.Fatalf("%s: borrowed chunk value cap=%d want len=%d (3-index slice required)", phase, cap(got), len(got))
			}
		}

		// Verify forward iterator.
		it := m.NewIterator(nil, nil)
		seen := 0
		var prev []byte
		for it.Valid() {
			k := append([]byte(nil), it.UnsafeKey()...)
			if seen > 0 && bytes.Compare(prev, k) >= 0 {
				_ = it.Close()
				t.Fatalf("%s: forward iterator out of order", phase)
			}
			prev = k
			if bytes.Equal(k, k20[:]) {
				if !it.IsDeleted() {
					_ = it.Close()
					t.Fatalf("%s: forward iterator missing tombstone for k20", phase)
				}
			} else {
				want, ok := expected[string(k)]
				if !ok {
					_ = it.Close()
					t.Fatalf("%s: unexpected key in forward iterator", phase)
				}
				got := it.UnsafeValue()
				if !bytes.Equal(got, want) {
					_ = it.Close()
					t.Fatalf("%s: forward iterator value mismatch", phase)
				}
				if len(got) > 0 && cap(got) != len(got) {
					_ = it.Close()
					t.Fatalf("%s: forward iterator value cap=%d want %d", phase, cap(got), len(got))
				}
			}
			seen++
			it.Next()
		}
		_ = it.Close()
		if seen != len(expected)+1 {
			t.Fatalf("%s: forward iterator seen=%d want=%d", phase, seen, len(expected)+1)
		}

		// Verify reverse iterator.
		rit := m.NewReverseIterator(nil, nil)
		rseen := 0
		prev = nil
		for rit.Valid() {
			k := append([]byte(nil), rit.UnsafeKey()...)
			if rseen > 0 && bytes.Compare(prev, k) <= 0 {
				_ = rit.Close()
				t.Fatalf("%s: reverse iterator out of order", phase)
			}
			prev = k
			if !bytes.Equal(k, k20[:]) {
				want := expected[string(k)]
				if !bytes.Equal(rit.UnsafeValue(), want) {
					_ = rit.Close()
					t.Fatalf("%s: reverse iterator value mismatch", phase)
				}
			}
			rseen++
			rit.Next()
		}
		_ = rit.Close()
		if rseen != len(expected)+1 {
			t.Fatalf("%s: reverse iterator seen=%d want=%d", phase, rseen, len(expected)+1)
		}
	}

	verify("mutable")
	m.Freeze()
	verify("frozen")

	// Also verify extVals fallback still works for non-chunk external slices.
	m2 := NewAppendOnlyWithCapacity(0)
	extVal := []byte("non-chunk-external-slice")
	m2.SetEntryBorrowValue([]byte("ext-k"), extVal, page.ValuePtr{}, node.FlagInline)
	if got := m2.ExtValsLen(); got != 1 {
		t.Fatalf("extVals fallback len=%d want 1", got)
	}
	if got, del, ok := m2.Get([]byte("ext-k")); !ok || del || !bytes.Equal(got, extVal) {
		t.Fatalf("extVals fallback Get=(%q, %v, %v)", got, del, ok)
	}

	// Reset must clear borrowedValChunks so chunks are not pinned.
	m.Reset()
	if got := m.BorrowedValChunkCount(); got != 0 {
		t.Fatalf("borrowedValChunks after Reset=%d want 0", got)
	}
	m.Set([]byte("after-reset"), []byte("ok"))
	if got, del, ok := m.Get([]byte("after-reset")); !ok || del || string(got) != "ok" {
		t.Fatalf("post-reset Get=(%q, %v, %v)", got, del, ok)
	}
}

func TestAppendOnlyKeyAndValueArenaStrongFreelists_BoundedAndDrained(t *testing.T) {
	DropAppendOnlyKeyArenaPools()
	DropAppendOnlyValueArenaPools()
	t.Cleanup(func() {
		DropAppendOnlyKeyArenaPools()
		DropAppendOnlyValueArenaPools()
	})

	// 1. Key arena chunk survives GC via strong freelist.
	keyChunk := make([]byte, 0, appendOnlyKeyArenaMaxChunk)
	keyPtr := uintptr(unsafe.Pointer(unsafe.SliceData(keyChunk[:cap(keyChunk)])))
	putAppendOnlyKeyArenaChunk(keyChunk)
	if got := AppendOnlyKeyArenaStrongRetainedBytes(); got != uint64(appendOnlyKeyArenaMaxChunk) {
		t.Fatalf("key arena strong retained=%d want %d", got, appendOnlyKeyArenaMaxChunk)
	}
	runtime.GC()
	runtime.GC()
	reusedKey := getAppendOnlyKeyArenaChunk(appendOnlyKeyArenaMaxChunk)
	if uintptr(unsafe.Pointer(unsafe.SliceData(reusedKey))) != keyPtr {
		t.Fatalf("expected key arena chunk to be reused across GC via strong freelist")
	}
	if got := AppendOnlyKeyArenaStrongRetainedBytes(); got != 0 {
		t.Fatalf("key arena strong retained after pop=%d want 0", got)
	}

	// 2. Value arena chunk survives GC via strong freelist while preserving pool stats.
	beforeVal := AppendOnlyValueArenaPoolStatsSnapshot()
	valChunk := make([]byte, 0, appendOnlyValueArenaDefaultChunk)
	valPtr := uintptr(unsafe.Pointer(unsafe.SliceData(valChunk[:cap(valChunk)])))
	putAppendOnlyValueArenaChunk(valChunk)
	if got := AppendOnlyValueArenaStrongRetainedBytes(); got != uint64(appendOnlyValueArenaDefaultChunk) {
		t.Fatalf("value arena strong retained=%d want %d", got, appendOnlyValueArenaDefaultChunk)
	}
	afterPut := AppendOnlyValueArenaPoolStatsSnapshot()
	if afterPut.RetainedBytesEstimate != uint64(appendOnlyValueArenaDefaultChunk) {
		t.Fatalf("value arena pool retained estimate=%d want %d", afterPut.RetainedBytesEstimate, appendOnlyValueArenaDefaultChunk)
	}
	if afterPut.PutsTotal != beforeVal.PutsTotal+1 {
		t.Fatalf("value arena puts=%d want %d", afterPut.PutsTotal, beforeVal.PutsTotal+1)
	}
	runtime.GC()
	runtime.GC()
	reusedVal := getAppendOnlyValueArenaChunk(appendOnlyValueArenaDefaultChunk)
	if uintptr(unsafe.Pointer(unsafe.SliceData(reusedVal[:cap(reusedVal)]))) != valPtr {
		t.Fatalf("expected value arena chunk to be reused across GC via strong freelist")
	}
	afterGet := AppendOnlyValueArenaPoolStatsSnapshot()
	if afterGet.GetsTotal != afterPut.GetsTotal+1 || afterGet.RetainedBytesEstimate != 0 {
		t.Fatalf("value arena pool stats after strong pop=%+v want gets=%d retained=0", afterGet, afterPut.GetsTotal+1)
	}

	// 3. Combined strong freelist cap <= 16 MiB and drains to 0 on quiescent release.
	for i := 0; i < 400; i++ {
		putAppendOnlyKeyArenaChunk(make([]byte, 0, appendOnlyKeyArenaMaxChunk))
	}
	for i := 0; i < 512; i++ {
		putAppendOnlyValueArenaChunk(make([]byte, 0, appendOnlyValueArenaDefaultChunk))
	}
	totalStrong := AppendOnlyKeyArenaStrongRetainedBytes() + AppendOnlyValueArenaStrongRetainedBytes()
	if totalStrong == 0 || totalStrong > 16<<20 {
		t.Fatalf("combined key+value strong retained=%d want (0, %d]", totalStrong, 16<<20)
	}

	ReleaseQuiescentAppendOnlyKeyArenaPools(0)
	ReleaseQuiescentAppendOnlyValueArenaPools(0)
	if got := AppendOnlyKeyArenaStrongRetainedBytes(); got != 0 {
		t.Fatalf("key arena strong retained after quiescent drain=%d want 0", got)
	}
	if got := AppendOnlyValueArenaStrongRetainedBytes(); got != 0 {
		t.Fatalf("value arena strong retained after quiescent drain=%d want 0", got)
	}
	if got := AppendOnlyValueArenaPoolStatsSnapshot().RetainedBytesEstimate; got != 0 {
		t.Fatalf("value arena retained estimate after quiescent drain=%d want 0", got)
	}
}

func TestAppendOnlyEntryPool_GrowthRoundingReusesAcrossSkewedShardSizes(t *testing.T) {
	DropAppendOnlyEntryPools()
	t.Cleanup(DropAppendOnlyEntryPools)

	// Simulate skewed per-shard entry demands within the same power-of-two size class
	// (e.g. 15800 -> 15850 -> 15920 -> 16000) across rotations.
	skewedSizes := []int{15800, 15850, 15920, 16000}
	mt := NewAppendOnlyWithCapacityHint(skewedSizes[0]*96, 96)
	mt.ReserveAdditionalEntries(64)
	mt.ResetWithCapacityLimit(128*96, 96) // returns slice to appendOnlyEntryPoolBins

	beforeGets := AppendOnlyEntryPoolStatsSnapshot().GetsTotal
	for i, sz := range skewedSizes[1:] {
		m := NewAppendOnlyWithCapacityHint(sz*96, 96)
		m.ReserveAdditionalEntries(64)
		m.ResetWithCapacityLimit(128*96, 96)
		gotGets := AppendOnlyEntryPoolStatsSnapshot().GetsTotal
		if gotGets != beforeGets+uint64(i+1) {
			t.Fatalf("step %d (size=%d): expected pool hit (gets=%d want=%d); non-power-of-two allocation caused pool miss",
				i, sz, gotGets, beforeGets+uint64(i+1))
		}
	}

	// Verify quiescent trim respects 2 MiB budget.
	ReleaseQuiescentAppendOnlyEntryPools(2 << 20)
	if got := AppendOnlyEntryPoolStatsSnapshot().RetainedBytesEstimate; got > 2<<20 {
		t.Fatalf("entry pool retained after 2 MiB quiescent trim=%d want <= %d", got, 2<<20)
	}
}

func TestAppendOnlyBorrowedChunkDirectArena_SelectedSortedBatch(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	arena := &testDirectChunkArena{chunkCap: 1024}
	entries := make([]batchpkg.Entry, 60)
	selectors := make([]int, 60)
	for i := range entries {
		k := []byte(fmt.Sprintf("sel-%06d", i))
		v := bytes.Repeat([]byte{byte(i)}, 64)
		entries[i] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: v, Revision: page.EntryRevision(i + 1)}
		selectors[i] = i % 3
	}
	copied := m.ApplyCopySelectedSortedBatchWithValueChunkCopierTrusted(entries, selectors, 1, 20, entries[1].Key, arena.copyValue, false, nil)
	if !copied {
		t.Fatalf("expected copied=true")
	}
	if m.Len() != 20 {
		t.Fatalf("len=%d want 20", m.Len())
	}
	if m.ExtValsLen() != 0 {
		t.Fatalf("extVals len=%d want 0", m.ExtValsLen())
	}
	for i := 1; i < len(entries); i += 3 {
		got, del, ok := m.Get(entries[i].Key)
		if !ok || del || !bytes.Equal(got, entries[i].Value) {
			t.Fatalf("key %q mismatch: got=%x del=%v ok=%v", entries[i].Key, got, del, ok)
		}
	}
}

func benchmarkAppendOnlySequentialBatchWriteDirectArena(b *testing.B, useChunkCopier bool) {
	const (
		batchEntries = 1000
		batches      = 64
		valSize      = 256
	)
	val := bytes.Repeat([]byte{'v'}, valSize)
	allBatches := make([][]batchpkg.Entry, batches)
	var seq uint64
	for bi := 0; bi < batches; bi++ {
		ents := make([]batchpkg.Entry, batchEntries)
		for j := 0; j < batchEntries; j++ {
			seq++
			var k [16]byte
			binary.BigEndian.PutUint64(k[0:8], seq>>16)
			binary.BigEndian.PutUint64(k[8:16], seq)
			keyCopy := append([]byte(nil), k[:]...)
			ents[j] = batchpkg.Entry{
				Type:     batchpkg.OpPut,
				Key:      keyCopy,
				Value:    val,
				Revision: page.EntryRevision(seq),
			}
		}
		allBatches[bi] = ents
	}

	// Preallocate reusable 32 KiB direct-arena chunks (mirrors shard direct arena reuse).
	const chunkCap = 32 << 10
	const chunksNeeded = (batchEntries*batches*valSize)/chunkCap + 2
	preallocChunks := make([][]byte, chunksNeeded)
	for i := range preallocChunks {
		preallocChunks[i] = make([]byte, chunkCap)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var totalExtVals int64
	for i := 0; i < b.N; i++ {
		mt := NewAppendOnlyWithCapacityHint(4<<20, 96)
		chunkIdx := 0
		pos := 0
		if useChunkCopier {
			copyChunk := func(v []byte) ([]byte, uint32, uint32) {
				if pos+len(v) > chunkCap {
					chunkIdx++
					pos = 0
				}
				c := preallocChunks[chunkIdx]
				off := uint32(pos)
				copy(c[pos:pos+len(v)], v)
				pos += len(v)
				return c, off, uint32(len(v))
			}
			for bi := 0; bi < batches; bi++ {
				mt.ApplyCopySortedBatchWithValueChunkCopierTrusted(allBatches[bi], copyChunk, false, nil)
			}
		} else {
			copySlice := func(v []byte) []byte {
				if pos+len(v) > chunkCap {
					chunkIdx++
					pos = 0
				}
				c := preallocChunks[chunkIdx]
				dst := c[pos : pos+len(v) : pos+len(v)]
				copy(dst, v)
				pos += len(v)
				return dst
			}
			for bi := 0; bi < batches; bi++ {
				mt.ApplyCopySortedBatchWithValueCopierTrusted(allBatches[bi], copySlice, false, nil)
			}
		}
		totalExtVals += int64(mt.ExtValsLen())
		mt.Release()
	}
	if b.N > 0 {
		b.ReportMetric(float64(totalExtVals)/float64(b.N), "extVals/op")
	}
}

func BenchmarkAppendOnlySequentialBatchWrite_LegacyExtValsCopier(b *testing.B) {
	benchmarkAppendOnlySequentialBatchWriteDirectArena(b, false)
}

func BenchmarkAppendOnlySequentialBatchWrite_BorrowedChunkCopier(b *testing.B) {
	benchmarkAppendOnlySequentialBatchWriteDirectArena(b, true)
}
