package zipper

import (
	"bytes"
	"runtime"
	"sync"
	"testing"
	"unsafe"
)

func TestMergeScratch_InternalKeyFreelistSurvivesGC(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	const (
		keySize   = 64
		totalSize = 2 << 20
		nKeys     = totalSize / keySize
	)
	key := w20ZipKeyMakePayload(keySize, 51)
	s := newMergeScratch()

	for i := 0; i < nKeys; i++ {
		out := s.cloneInternalKey(key)
		if !bytes.Equal(out, key) {
			t.Fatalf("warmup iter %d: corrupted key", i)
		}
	}
	origPtr := unsafe.SliceData(s.internalKeyScratch)
	origCap := cap(s.internalKeyScratch)
	if origCap <= mergeSplitKeyArenaKeepCap {
		t.Fatalf("expected oversized cap > %d, got %d", mergeSplitKeyArenaKeepCap, origCap)
	}
	s.resetInternalKeyScratch()

	entries, totalBytes := mergeInternalKeyScratchPool.stats()
	if entries != 1 || totalBytes != origCap {
		t.Fatalf("after reset: stats=(%d, %d), want (1, %d)", entries, totalBytes, origCap)
	}

	// Multiple GC cycles must not wipe the bounded freelist.
	runtime.GC()
	runtime.GC()

	entries, totalBytes = mergeInternalKeyScratchPool.stats()
	if entries != 1 || totalBytes != origCap {
		t.Fatalf("after GC: stats=(%d, %d), want (1, %d)", entries, totalBytes, origCap)
	}

	// Steady-state pass after GC must reuse the exact buffer with 0 allocs.
	allocs := testing.AllocsPerRun(5, func() {
		runtime.GC()
		for i := 0; i < nKeys; i++ {
			_ = s.cloneInternalKey(key)
		}
		if gotPtr := unsafe.SliceData(s.internalKeyScratch); gotPtr != origPtr {
			t.Fatalf("expected GC-surviving buffer reuse: got=%p want=%p", gotPtr, origPtr)
		}
		s.resetInternalKeyScratch()
	})
	if !testRaceEnabled && allocs != 0 {
		t.Fatalf("expected 0 allocs/run across GC, got %v", allocs)
	}
}

func TestMergeScratch_InternalKeyHighWaterSizing(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	const (
		keySize   = 64
		totalSize = 2 << 20
		nKeys     = totalSize / keySize
	)
	key := w20ZipKeyMakePayload(keySize, 73)
	s := newMergeScratch()

	// Pass 1: grow to 2 MiB and reset; high-water mark must record 2 MiB.
	for i := 0; i < nKeys; i++ {
		_ = s.cloneInternalKey(key)
	}
	s.resetInternalKeyScratch()
	if s.internalKeyHighWaterCap != totalSize {
		t.Fatalf("internalKeyHighWaterCap = %d, want %d", s.internalKeyHighWaterCap, totalSize)
	}

	// Drain freelist to simulate concurrent miss; next cloneInternalKey must
	// allocate directly at high-water cap (2 MiB) in 1 allocation instead of
	// geometrically regrowing from 4 KiB.
	mergeInternalKeyScratchPool.drain()

	out := s.cloneInternalKey(key)
	if !bytes.Equal(out, key) {
		t.Fatalf("corrupted key after high-water allocation")
	}
	if cap(s.internalKeyScratch) != totalSize {
		t.Fatalf("cap(internalKeyScratch) = %d, want %d (high-water sizing)", cap(s.internalKeyScratch), totalSize)
	}
	ptrBefore := unsafe.SliceData(s.internalKeyScratch)
	for i := 1; i < nKeys; i++ {
		_ = s.cloneInternalKey(key)
	}
	if ptrAfter := unsafe.SliceData(s.internalKeyScratch); ptrAfter != ptrBefore {
		t.Fatalf("unexpected regrowth during pass 2: before=%p after=%p", ptrBefore, ptrAfter)
	}
	s.resetInternalKeyScratch()

	// Verify rounding & clamping helper boundaries.
	if got := internalKeyScratchHighWaterCap(1); got != mergeSplitKeyArenaInitCap {
		t.Fatalf("highWater(1) = %d, want %d", got, mergeSplitKeyArenaInitCap)
	}
	if got := internalKeyScratchHighWaterCap(mergeSplitKeyArenaInitCap + 1); got != mergeSplitKeyArenaInitCap*2 {
		t.Fatalf("highWater(init+1) = %d, want %d", got, mergeSplitKeyArenaInitCap*2)
	}
	if got := internalKeyScratchHighWaterCap(mergeInternalKeyScratchChunkMaxCap + 4096); got != mergeInternalKeyScratchChunkMaxCap {
		t.Fatalf("highWater(>chunkMax) = %d, want %d", got, mergeInternalKeyScratchChunkMaxCap)
	}
}

func TestMergeScratch_HighWaterFallsBackToSmallerPooledBuffer(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	key := w20ZipKeyMakePayload(64, 83)
	s := newMergeScratch()
	s.internalKeyHighWaterCap = mergeInternalKeyScratchPoolMaxCap // 8 MiB high-water demand

	// Seed freelist with 2 MiB and 4 MiB buffers (both < 8 MiB high-water).
	buf2MiB := make([]byte, 0, 2<<20)
	ptr2MiB := unsafe.SliceData(buf2MiB[:cap(buf2MiB)])
	buf4MiB := make([]byte, 0, 4<<20)
	ptr4MiB := unsafe.SliceData(buf4MiB[:cap(buf4MiB)])
	if !mergeInternalKeyScratchPool.put(buf2MiB) || !mergeInternalKeyScratchPool.put(buf4MiB) {
		t.Fatalf("failed to seed freelist with 2 MiB and 4 MiB buffers")
	}

	// Must reuse the largest idle buffer (4 MiB) instead of allocating a fresh 8 MiB buffer.
	out := s.cloneInternalKey(key)
	if !bytes.Equal(out, key) {
		t.Fatalf("corrupted key on fallback reuse")
	}
	if gotPtr := unsafe.SliceData(s.internalKeyScratch); gotPtr != ptr4MiB {
		t.Fatalf("expected fallback reuse of largest idle 4 MiB buffer: got=%p (cap=%d) want=%p", gotPtr, cap(s.internalKeyScratch), ptr4MiB)
	}

	// Second high-water scratch with only the 2 MiB buffer remaining must reuse it too.
	s2 := newMergeScratch()
	s2.internalKeyHighWaterCap = mergeInternalKeyScratchPoolMaxCap
	out2 := s2.cloneInternalKey(key)
	if !bytes.Equal(out2, key) {
		t.Fatalf("corrupted key on second fallback reuse")
	}
	if gotPtr := unsafe.SliceData(s2.internalKeyScratch); gotPtr != ptr2MiB {
		t.Fatalf("expected fallback reuse of remaining idle 2 MiB buffer: got=%p (cap=%d) want=%p", gotPtr, cap(s2.internalKeyScratch), ptr2MiB)
	}

	s.resetInternalKeyScratch()
	s2.resetInternalKeyScratch()
}

func TestMergeScratch_InternalKeyFreelistBudgetAndEviction(t *testing.T) {
	var f internalKeyScratchFreelist

	// Reject <= keepCap and > maxCap.
	if f.put(make([]byte, 0, mergeSplitKeyArenaKeepCap)) {
		t.Fatalf("expected buffer at keepCap to be rejected")
	}
	if f.put(make([]byte, 0, mergeInternalKeyScratchPoolMaxCap+1)) {
		t.Fatalf("expected buffer > maxCap to be rejected")
	}

	// Fill up to 16 MiB with eight 2 MiB buffers.
	for i := 0; i < 8; i++ {
		if !f.put(make([]byte, 0, 2<<20)) {
			t.Fatalf("put #%d of 2 MiB buffer failed", i)
		}
	}
	entries, totalBytes := f.stats()
	if entries != 8 || totalBytes != mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("after 8x2MiB: stats=(%d, %d), want (8, %d)", entries, totalBytes, mergeInternalKeyScratchPoolMaxBytes)
	}

	// Another 2 MiB buffer must be rejected (no strictly smaller buffers to evict).
	if f.put(make([]byte, 0, 2<<20)) {
		t.Fatalf("expected 9th 2 MiB buffer to be rejected when full of equal-sized buffers")
	}

	// A larger 4 MiB buffer must evict two strictly smaller 2 MiB buffers to stay <= 16 MiB.
	buf4MiB := make([]byte, 0, 4<<20)
	ptr4MiB := unsafe.SliceData(buf4MiB[:cap(buf4MiB)])
	if !f.put(buf4MiB) {
		t.Fatalf("expected 4 MiB buffer to displace smaller 2 MiB buffers")
	}
	entries, totalBytes = f.stats()
	if entries != 7 || totalBytes != mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("after 4MiB displacement: stats=(%d, %d), want (7, %d)", entries, totalBytes, mergeInternalKeyScratchPoolMaxBytes)
	}

	// Best-fit get(2 MiB) returns a 2 MiB buffer, leaving the 4 MiB buffer intact.
	got2, ok := f.get(2 << 20)
	if !ok || cap(got2) != 2<<20 {
		t.Fatalf("get(2MiB) = (cap=%d, ok=%v), want (2MiB, true)", cap(got2), ok)
	}
	got4, ok := f.get(3 << 20)
	if !ok || cap(got4) != 4<<20 || unsafe.SliceData(got4[:cap(got4)]) != ptr4MiB {
		t.Fatalf("get(3MiB) did not return the 4 MiB buffer")
	}

	// Verify 8 MiB ceiling: two 8 MiB buffers fit, third 8 MiB is rejected.
	f.drain()
	if !f.put(make([]byte, 0, mergeInternalKeyScratchPoolMaxCap)) {
		t.Fatalf("first 8 MiB put failed")
	}
	if !f.put(make([]byte, 0, mergeInternalKeyScratchPoolMaxCap)) {
		t.Fatalf("second 8 MiB put failed")
	}
	if f.put(make([]byte, 0, mergeInternalKeyScratchPoolMaxCap)) {
		t.Fatalf("third 8 MiB put must be rejected (exceeds 16 MiB budget)")
	}
	entries, totalBytes = f.stats()
	if entries != 2 || totalBytes != mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("after 2x8MiB: stats=(%d, %d), want (2, %d)", entries, totalBytes, mergeInternalKeyScratchPoolMaxBytes)
	}
}

func TestMergeScratch_InternalKeyFreelistConcurrentRace(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	key := w20ZipKeyMakePayload(64, 91)
	bigKey := w20ZipKeyMakePayload(1536<<10, 97)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s := newMergeScratch()
			for i := 0; i < 48; i++ {
				if i%6 == 0 {
					out := s.cloneInternalKey(bigKey)
					if len(out) != len(bigKey) || out[0] != bigKey[0] || out[len(out)-1] != bigKey[len(bigKey)-1] {
						t.Errorf("goroutine %d iter %d: corrupted big key", id, i)
						return
					}
					s.resetInternalKeyScratch()
					continue
				}
				out := s.cloneInternalKey(key)
				if !bytes.Equal(out, key) {
					t.Errorf("goroutine %d iter %d: corrupted key", id, i)
					return
				}
				if i%12 == 11 {
					s.reset()
				}
			}
			s.reset()
		}(g)
	}
	wg.Wait()

	entries, totalBytes := mergeInternalKeyScratchPool.stats()
	if entries > mergeInternalKeyScratchPoolMaxEntries || totalBytes > mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("freelist budget exceeded under concurrency: entries=%d totalBytes=%d", entries, totalBytes)
	}
}

func BenchmarkMergeScratch_CloneInternalKey_AcrossGC(b *testing.B) {
	const (
		keySize   = 64
		totalSize = 2 << 20
		nKeys     = totalSize / keySize
	)
	key := w20ZipKeyMakePayload(keySize, 37)

	cases := []struct {
		name      string
		fullReset bool
	}{
		{name: "Large2MiB_ResetInternal", fullReset: false},
		{name: "Large2MiB_FullReset", fullReset: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			s := newMergeScratch()
			// Warm once so the oversized buffer is returned to the pool/freelist.
			for i := 0; i < nKeys; i++ {
				_ = s.cloneInternalKey(key)
			}
			if tc.fullReset {
				s.reset()
			} else {
				s.resetInternalKeyScratch()
			}

			b.ReportAllocs()
			b.SetBytes(int64(nKeys * keySize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				runtime.GC()
				b.StartTimer()

				for j := 0; j < nKeys; j++ {
					_ = s.cloneInternalKey(key)
				}
				if tc.fullReset {
					s.reset()
				} else {
					s.resetInternalKeyScratch()
				}
			}
		})
	}
}
