package caching

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/internal/memtable"
)

func TestCachingAppendOnlyBatchWrite_UsesPointerFreeBorrowedChunksAndZeroExtVals(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "append_only",
		MemtableShards: 4,
		FlushThreshold: 64 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	expected := make(map[string][]byte, 1200)

	// 1. Large sorted batches (exercises applyShardEntriesLocked -> CopySortedBatchValueChunkCopier).
	for base := 0; base < 1000; base += 500 {
		b := db.NewBatch()
		for j := 0; j < 500; j++ {
			idx := base + j
			var k [16]byte
			binary.BigEndian.PutUint64(k[0:8], 1)
			binary.BigEndian.PutUint64(k[8:16], uint64(idx))
			v := make([]byte, 256)
			for p := range v {
				v[p] = byte((idx*17 + p) & 0xff)
			}
			if err := b.Set(k[:], v); err != nil {
				_ = b.Close()
				t.Fatalf("large batch set %d: %v", idx, err)
			}
			expected[string(k[:])] = v
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("large batch write: %v", err)
		}
		_ = b.Close()
	}

	// 2. Small sorted batch (exercises tryApplySmallFlatIndexedBatch -> ApplyIndexedBatchWithValueChunkCopier).
	bSmall := db.NewBatch()
	for j := 0; j < 32; j++ {
		idx := 2000 + j
		var k [16]byte
		binary.BigEndian.PutUint64(k[0:8], 1)
		binary.BigEndian.PutUint64(k[8:16], uint64(idx))
		v := bytes.Repeat([]byte{byte(j + 1)}, 256)
		if err := bSmall.Set(k[:], v); err != nil {
			_ = bSmall.Close()
			t.Fatalf("small sorted set: %v", err)
		}
		expected[string(k[:])] = v
	}
	if err := bSmall.Write(); err != nil {
		_ = bSmall.Close()
		t.Fatalf("small sorted write: %v", err)
	}
	_ = bSmall.Close()

	// 2b. Sorted SetView batch (forces !allowBatchArenaBorrow -> appendOnlyDirectValueArena chunk copier).
	bView := db.NewBatch()
	viewVals := make([][]byte, 200)
	for j := 0; j < 200; j++ {
		idx := 3000 + j
		var k [16]byte
		binary.BigEndian.PutUint64(k[0:8], 1)
		binary.BigEndian.PutUint64(k[8:16], uint64(idx))
		v := bytes.Repeat([]byte{byte((j*7 + 3) & 0xff)}, 256)
		viewVals[j] = v
		if err := bView.SetView(k[:], v); err != nil {
			_ = bView.Close()
			t.Fatalf("setView %d: %v", idx, err)
		}
		expected[string(k[:])] = append([]byte(nil), v...)
	}
	if err := bView.Write(); err != nil {
		_ = bView.Close()
		t.Fatalf("setView write: %v", err)
	}
	_ = bView.Close()
	// Mutate caller view slices to prove values were copied into appendOnlyDirectValueArena.
	for _, v := range viewVals {
		v[0] ^= 0xff
	}

	// 3. Small unsorted overwrite + delete batch.
	bUnsorted := db.NewBatch()
	var delKey, ovKey [16]byte
	binary.BigEndian.PutUint64(delKey[0:8], 1)
	binary.BigEndian.PutUint64(delKey[8:16], 42)
	binary.BigEndian.PutUint64(ovKey[0:8], 1)
	binary.BigEndian.PutUint64(ovKey[8:16], 17)
	ovVal := bytes.Repeat([]byte{0xee}, 256)
	if err := bUnsorted.Delete(delKey[:]); err != nil {
		_ = bUnsorted.Close()
		t.Fatalf("delete: %v", err)
	}
	if err := bUnsorted.Set(ovKey[:], ovVal); err != nil {
		_ = bUnsorted.Close()
		t.Fatalf("overwrite: %v", err)
	}
	if err := bUnsorted.Write(); err != nil {
		_ = bUnsorted.Close()
		t.Fatalf("unsorted write: %v", err)
	}
	_ = bUnsorted.Close()
	delete(expected, string(delKey[:]))
	expected[string(ovKey[:])] = ovVal

	// Assert pointer-free borrowed chunks are active and extVals stayed empty across all shards.
	totalBorrowedChunks := 0
	for i := range db.mutableShards {
		shard := &db.mutableShards[i]
		shard.mu.Lock()
		ao, ok := shard.mem.(*memtable.AppendOnly)
		if !ok {
			shard.mu.Unlock()
			t.Fatalf("shard %d memtable=%T want *memtable.AppendOnly", i, shard.mem)
		}
		extLen := ao.ExtValsLen()
		chunkCount := ao.BorrowedValChunkCount()
		shard.mu.Unlock()
		if extLen != 0 {
			t.Fatalf("shard %d extVals len=%d want 0", i, extLen)
		}
		totalBorrowedChunks += chunkCount
	}
	if totalBorrowedChunks == 0 {
		t.Fatalf("expected non-zero borrowedValChunks across shards")
	}

	verifyDB := func(phase string) {
		t.Helper()
		if got, err := db.Get(delKey[:]); err != nil || got != nil {
			t.Fatalf("%s: deleted key returned val=%x err=%v", phase, got, err)
		}
		for kStr, want := range expected {
			got, err := db.Get([]byte(kStr))
			if err != nil {
				t.Fatalf("%s: Get err=%v", phase, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("%s: Get mismatch", phase)
			}
		}

		// Forward iterator check.
		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("%s: Iterator: %v", phase, err)
		}
		seen := 0
		for it.Valid() {
			want, ok := expected[string(it.Key())]
			if !ok || !bytes.Equal(it.Value(), want) {
				_ = it.Close()
				t.Fatalf("%s: forward iterator mismatch", phase)
			}
			seen++
			it.Next()
		}
		_ = it.Close()
		if seen != len(expected) {
			t.Fatalf("%s: forward iterator seen=%d want=%d", phase, seen, len(expected))
		}

		// Reverse iterator check.
		rit, err := db.ReverseIterator(nil, nil)
		if err != nil {
			t.Fatalf("%s: ReverseIterator: %v", phase, err)
		}
		rseen := 0
		for rit.Valid() {
			want, ok := expected[string(rit.Key())]
			if !ok || !bytes.Equal(rit.Value(), want) {
				_ = rit.Close()
				t.Fatalf("%s: reverse iterator mismatch", phase)
			}
			rseen++
			rit.Next()
		}
		_ = rit.Close()
		if rseen != len(expected) {
			t.Fatalf("%s: reverse iterator seen=%d want=%d", phase, rseen, len(expected))
		}
	}

	verifyDB("before-checkpoint")

	// Flush replay to backend via Checkpoint and verify persisted data matches.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	verifyDB("after-checkpoint")
}

func TestAppendOnlyDirectValueArenaStrongFreelist_PressureQuiescentAndCloseDrain(t *testing.T) {
	poolPressureTestMu.Lock()
	defer poolPressureTestMu.Unlock()

	resetPoolPressureStateForTest()
	drainAppendOnlyDirectValueArenaStrongFreelist()
	memtable.DropAppendOnlyKeyArenaPools()
	memtable.DropAppendOnlyValueArenaPools()

	savedNow := poolPressureNow
	savedReadMemStats := poolPressureReadMemStats
	savedMemLimit := poolPressureMemoryLimit
	t.Cleanup(func() {
		poolPressureNow = savedNow
		poolPressureReadMemStats = savedReadMemStats
		poolPressureMemoryLimit = savedMemLimit
		resetPoolPressureStateForTest()
		drainAppendOnlyDirectValueArenaStrongFreelist()
		memtable.DropAppendOnlyKeyArenaPools()
		memtable.DropAppendOnlyValueArenaPools()
	})

	now := time.Unix(100, 0)
	poolPressureNow = func() time.Time { return now }
	var fake runtime.MemStats
	fake.HeapInuse = 512 << 20 // poolPressureNormal
	poolPressureReadMemStats = func(ms *runtime.MemStats) { *ms = fake }
	poolPressureMemoryLimit = func() int64 { return -1 }

	// 1. Under normal pressure, chunks survive GC in the strong freelist.
	chunk := make([]byte, 0, appendOnlyDirectValueArenaDefaultChunk)
	wantPtr := uintptr(unsafe.Pointer(unsafe.SliceData(chunk[:cap(chunk)])))
	putAppendOnlyDirectValueArenaChunk(chunk)
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != int64(appendOnlyDirectValueArenaDefaultChunk) {
		t.Fatalf("strong freelist bytes=%d want %d", got, appendOnlyDirectValueArenaDefaultChunk)
	}
	runtime.GC()
	runtime.GC()
	reused := getAppendOnlyDirectValueArenaChunk(appendOnlyDirectValueArenaDefaultChunk)
	if uintptr(unsafe.Pointer(unsafe.SliceData(reused[:cap(reused)]))) != wantPtr {
		t.Fatalf("expected direct value arena chunk to survive GC via strong freelist")
	}
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != 0 {
		t.Fatalf("strong freelist bytes after pop=%d want 0", got)
	}

	// 2. Cap enforcement: strong freelist never exceeds 32 MiB.
	const overCapChunks = 40 // 40 * 1 MiB > 32 MiB
	for i := 0; i < overCapChunks; i++ {
		putAppendOnlyDirectValueArenaChunk(make([]byte, 0, appendOnlyDirectValueArenaPoolMaxCap))
	}
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != appendOnlyDirectValueArenaStrongFreelistMaxBytes {
		t.Fatalf("strong freelist bytes=%d want cap %d", got, appendOnlyDirectValueArenaStrongFreelistMaxBytes)
	}

	// 3. poolPressureHigh immediately drains strong freelist to 0 and skips strong admission.
	now = now.Add(poolPressureRefreshInterval + time.Millisecond)
	fake.HeapInuse = 5 << 30 // high
	if lvl := currentPoolPressureSnapshot().level; lvl != poolPressureHigh {
		t.Fatalf("pressure level=%v want high", lvl)
	}
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != 0 {
		t.Fatalf("strong freelist bytes after high pressure=%d want 0", got)
	}
	putAppendOnlyDirectValueArenaChunk(make([]byte, 0, appendOnlyDirectValueArenaDefaultChunk))
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != 0 {
		t.Fatalf("strong freelist admitted chunk under high pressure: bytes=%d", got)
	}

	// 4. poolPressureCritical drains to 0 as well.
	now = now.Add(poolPressureRefreshInterval + time.Millisecond)
	fake.HeapInuse = 512 << 20 // back to normal
	_ = currentPoolPressureSnapshot()
	putAppendOnlyDirectValueArenaChunk(make([]byte, 0, appendOnlyDirectValueArenaDefaultChunk))
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got == 0 {
		t.Fatalf("expected normal pressure to admit chunk")
	}
	now = now.Add(poolPressureRefreshInterval + time.Millisecond)
	fake.HeapInuse = 9 << 30 // critical
	if lvl := currentPoolPressureSnapshot().level; lvl != poolPressureCritical {
		t.Fatalf("pressure level=%v want critical", lvl)
	}
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != 0 {
		t.Fatalf("strong freelist bytes after critical pressure=%d want 0", got)
	}

	// 5. ReleaseQuiescentArenas() and Close() drain strong freelists to 0.
	now = now.Add(poolPressureRefreshInterval + time.Millisecond)
	fake.HeapInuse = 512 << 20 // normal
	_ = currentPoolPressureSnapshot()

	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "append_only",
		MemtableShards: 2,
		FlushThreshold: 4 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	putAppendOnlyDirectValueArenaChunk(make([]byte, 0, appendOnlyDirectValueArenaDefaultChunk))
	if appendOnlyDirectValueArenaStrongBytes.Load() == 0 {
		t.Fatalf("expected strong freelist populated before ReleaseQuiescentArenas")
	}
	db.ReleaseQuiescentArenas()
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != 0 {
		t.Fatalf("strong freelist bytes after ReleaseQuiescentArenas=%d want 0", got)
	}
	if got := memtable.AppendOnlyKeyArenaStrongRetainedBytes(); got != 0 {
		t.Fatalf("key arena strong bytes after ReleaseQuiescentArenas=%d want 0", got)
	}
	if got := memtable.AppendOnlyValueArenaStrongRetainedBytes(); got != 0 {
		t.Fatalf("value arena strong bytes after ReleaseQuiescentArenas=%d want 0", got)
	}

	putAppendOnlyDirectValueArenaChunk(make([]byte, 0, appendOnlyDirectValueArenaDefaultChunk))
	if appendOnlyDirectValueArenaStrongBytes.Load() == 0 {
		t.Fatalf("expected strong freelist populated before Close")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := appendOnlyDirectValueArenaStrongBytes.Load(); got != 0 {
		t.Fatalf("strong freelist bytes after Close=%d want 0", got)
	}
}
