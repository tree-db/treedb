package zipper

import (
	"bytes"
	"sync"
	"testing"
	"unsafe"
)

const w20ZipKeyPoolMaxCap = 8 << 20

func w20ZipKeyMakePayload(n int, seed byte) []byte {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = byte((i*31 + int(seed)) & 0xff)
	}
	return buf
}

func w20ZipKeyDrainPoolForTest(t *testing.T) func() {
	t.Helper()
	mergeInternalKeyScratchPool.drain()
	return func() {
		mergeInternalKeyScratchPool.drain()
	}
}

func w20ZipKeySeedOversized(s *mergeScratch, size int) *byte {
	s.mu.Lock()
	buf := make([]byte, 0, size)
	buf = append(buf, 0xaa)
	s.internalKeyScratch = buf
	ptr := unsafe.SliceData(s.internalKeyScratch)
	s.mu.Unlock()
	return ptr
}

func TestW20ZipKey_OversizedResetInternalKeyScratchPoolsAndReuses(t *testing.T) {
	restoreGC := w20ZipKeyDrainPoolForTest(t)
	defer restoreGC()

	const oversizedCap = mergeSplitKeyArenaKeepCap + (1 << 20)
	s := newMergeScratch()
	if cap(s.internalKeyScratch) != 0 {
		t.Fatalf("initial cap(internalKeyScratch) = %d, want 0 (lazy)", cap(s.internalKeyScratch))
	}

	origPtr := w20ZipKeySeedOversized(s, oversizedCap)
	s.resetInternalKeyScratch()
	if s.internalKeyScratch != nil || cap(s.internalKeyScratch) != 0 {
		t.Fatalf("after resetInternalKeyScratch, cap=%d nil=%v, want 0/true", cap(s.internalKeyScratch), s.internalKeyScratch == nil)
	}

	key := w20ZipKeyMakePayload(48, 7)
	out := s.cloneInternalKey(key)
	if !bytes.Equal(out, key) {
		t.Fatalf("cloneInternalKey returned unexpected bytes")
	}
	if cap(out) != len(out) {
		t.Fatalf("cloneInternalKey cap(out)=%d len(out)=%d, want full-slice cap==len", cap(out), len(out))
	}
	if gotPtr := unsafe.SliceData(s.internalKeyScratch); !testRaceEnabled && gotPtr != origPtr {
		t.Fatalf("expected pooled buffer reuse after resetInternalKeyScratch: got=%p want=%p", gotPtr, origPtr)
	}

	// Cross-scratch reuse via the shared pool.
	s.resetInternalKeyScratch()
	s2 := newMergeScratch()
	out2 := s2.cloneInternalKey(key)
	if !bytes.Equal(out2, key) {
		t.Fatalf("cross-scratch cloneInternalKey returned unexpected bytes")
	}
	if gotPtr := unsafe.SliceData(s2.internalKeyScratch); !testRaceEnabled && gotPtr != origPtr {
		t.Fatalf("expected cross-scratch pooled buffer reuse: got=%p want=%p", gotPtr, origPtr)
	}
	s2.resetInternalKeyScratch()
}

func TestW20ZipKey_OversizedResetPoolsAndReuses(t *testing.T) {
	restoreGC := w20ZipKeyDrainPoolForTest(t)
	defer restoreGC()

	const oversizedCap = mergeSplitKeyArenaKeepCap + (1 << 20)
	s := newMergeScratch()
	origPtr := w20ZipKeySeedOversized(s, oversizedCap)

	s.reset()
	if s.internalKeyScratch != nil || cap(s.internalKeyScratch) != 0 {
		t.Fatalf("after reset, cap=%d nil=%v, want 0/true", cap(s.internalKeyScratch), s.internalKeyScratch == nil)
	}

	key := w20ZipKeyMakePayload(64, 13)
	out := s.cloneInternalKey(key)
	if !bytes.Equal(out, key) {
		t.Fatalf("cloneInternalKey returned unexpected bytes")
	}
	if cap(out) != len(out) {
		t.Fatalf("cloneInternalKey cap(out)=%d len(out)=%d, want full-slice cap==len", cap(out), len(out))
	}
	if gotPtr := unsafe.SliceData(s.internalKeyScratch); !testRaceEnabled && gotPtr != origPtr {
		t.Fatalf("expected pooled buffer reuse after reset: got=%p want=%p", gotPtr, origPtr)
	}
	s.reset()
}

func TestW20ZipKey_RetainsWithinKeepCap(t *testing.T) {
	s := newMergeScratch()
	origPtr := w20ZipKeySeedOversized(s, mergeSplitKeyArenaKeepCap)

	s.resetInternalKeyScratch()
	if len(s.internalKeyScratch) != 0 || cap(s.internalKeyScratch) != mergeSplitKeyArenaKeepCap {
		t.Fatalf("after resetInternalKeyScratch at keep cap: len=%d cap=%d, want 0/%d", len(s.internalKeyScratch), cap(s.internalKeyScratch), mergeSplitKeyArenaKeepCap)
	}
	if unsafe.SliceData(s.internalKeyScratch) != origPtr {
		t.Fatalf("expected buffer at keep cap to remain retained on mergeScratch")
	}

	s.reset()
	if len(s.internalKeyScratch) != 0 || cap(s.internalKeyScratch) != mergeSplitKeyArenaKeepCap {
		t.Fatalf("after reset at keep cap: len=%d cap=%d, want 0/%d", len(s.internalKeyScratch), cap(s.internalKeyScratch), mergeSplitKeyArenaKeepCap)
	}
	if unsafe.SliceData(s.internalKeyScratch) != origPtr {
		t.Fatalf("expected buffer at keep cap to remain retained after reset")
	}
}

func TestW20ZipKey_MaxPoolCapBoundaryAndDiscard(t *testing.T) {
	restoreGC := w20ZipKeyDrainPoolForTest(t)
	defer restoreGC()

	key := w20ZipKeyMakePayload(32, 21)

	// Exact max cap (8 MiB) must be kept and reused.
	sExact := newMergeScratch()
	exactPtr := w20ZipKeySeedOversized(sExact, w20ZipKeyPoolMaxCap)
	sExact.resetInternalKeyScratch()
	if sExact.internalKeyScratch != nil {
		t.Fatalf("expected exact max-cap scratch to be cleared from mergeScratch")
	}
	sExact.cloneInternalKey(key)
	if gotPtr := unsafe.SliceData(sExact.internalKeyScratch); !testRaceEnabled && gotPtr != exactPtr {
		t.Fatalf("expected exact 8MiB buffer to be pooled and reused: got=%p want=%p", gotPtr, exactPtr)
	}
	// Reset via full reset() and discard later by growing past max.
	sExact.reset()

	// Drain pool before discard checks.
	mergeInternalKeyScratchPool.drain()

	for _, tc := range []struct {
		name  string
		reset func(*mergeScratch)
	}{
		{name: "resetInternalKeyScratch", reset: (*mergeScratch).resetInternalKeyScratch},
		{name: "reset", reset: (*mergeScratch).reset},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mergeInternalKeyScratchPool.drain()
			s := newMergeScratch()
			hugePtr := w20ZipKeySeedOversized(s, w20ZipKeyPoolMaxCap+1)
			tc.reset(s)
			if s.internalKeyScratch != nil || cap(s.internalKeyScratch) != 0 {
				t.Fatalf("after %s of >8MiB scratch, cap=%d nil=%v, want 0/true", tc.name, cap(s.internalKeyScratch), s.internalKeyScratch == nil)
			}
			out := s.cloneInternalKey(key)
			if !bytes.Equal(out, key) {
				t.Fatalf("cloneInternalKey returned unexpected bytes")
			}
			if gotPtr := unsafe.SliceData(s.internalKeyScratch); gotPtr == hugePtr {
				t.Fatalf("expected >8MiB buffer to be discarded, not reused after %s", tc.name)
			}
			if cap(s.internalKeyScratch) != mergeSplitKeyArenaInitCap {
				t.Fatalf("after >8MiB discard, next lazy cap=%d, want %d", cap(s.internalKeyScratch), mergeSplitKeyArenaInitCap)
			}
		})
	}
}

func TestW20ZipKey_CloneLargerThanInitCapAndPooledCap(t *testing.T) {
	restoreGC := w20ZipKeyDrainPoolForTest(t)
	defer restoreGC()

	// 1. Empty pool, src larger than init cap.
	s := newMergeScratch()
	bigSrc := w20ZipKeyMakePayload(mergeSplitKeyArenaInitCap*2+13, 3)
	out := s.cloneInternalKey(bigSrc)
	if !bytes.Equal(out, bigSrc) {
		t.Fatalf("cloneInternalKey lost or corrupted bigSrc on empty scratch")
	}
	if cap(out) != len(out) {
		t.Fatalf("cloneInternalKey cap(out)=%d len(out)=%d, want cap==len", cap(out), len(out))
	}

	// 2. Non-empty scratch at init cap, src larger than current cap.
	sSmall := newMergeScratch()
	small := w20ZipKeyMakePayload(16, 5)
	_ = sSmall.cloneInternalKey(small)
	biggerSrc := w20ZipKeyMakePayload(mergeSplitKeyArenaInitCap*3+7, 9)
	outBigger := sSmall.cloneInternalKey(biggerSrc)
	if !bytes.Equal(outBigger, biggerSrc) {
		t.Fatalf("cloneInternalKey lost or corrupted biggerSrc on non-empty scratch")
	}
	if cap(outBigger) != len(outBigger) {
		t.Fatalf("cloneInternalKey cap(outBigger)=%d len(outBigger)=%d, want cap==len", cap(outBigger), len(outBigger))
	}

	// 3. Pooled 2MiB buffer is too small for a 3MiB src; src must not be lost
	// and the 2MiB buffer must be returned to the pool for another caller.
	mergeInternalKeyScratchPool.drain()
	sPool := newMergeScratch()
	pooled2MiBPtr := w20ZipKeySeedOversized(sPool, 2<<20)
	sPool.resetInternalKeyScratch()

	s3 := newMergeScratch()
	src3MiB := w20ZipKeyMakePayload(3<<20, 17)
	out3MiB := s3.cloneInternalKey(src3MiB)
	if !bytes.Equal(out3MiB, src3MiB) {
		t.Fatalf("cloneInternalKey lost or corrupted 3MiB src when pool held 2MiB buffer")
	}
	if cap(out3MiB) != len(out3MiB) {
		t.Fatalf("cloneInternalKey cap(out3MiB)=%d len(out3MiB)=%d, want cap==len", cap(out3MiB), len(out3MiB))
	}

	s4 := newMergeScratch()
	outSmall := s4.cloneInternalKey(small)
	if !bytes.Equal(outSmall, small) {
		t.Fatalf("cloneInternalKey returned unexpected small key bytes")
	}
	if gotPtr := unsafe.SliceData(s4.internalKeyScratch); !testRaceEnabled && gotPtr != pooled2MiBPtr {
		t.Fatalf("expected smaller 2MiB pooled buffer to remain available after oversized borrow miss: got=%p want=%p", gotPtr, pooled2MiBPtr)
	}
	s3.reset()
	s4.reset()
}

func TestW20ZipKey_ConcurrentCloneAndReset(t *testing.T) {
	key := w20ZipKeyMakePayload(128, 29)
	largeKey := w20ZipKeyMakePayload(1536<<10, 41)

	// 1. Concurrent cloneInternalKey calls against a single shared mergeScratch
	// (no reset while returned slices are still live).
	shared := newMergeScratch()
	var sharedWG sync.WaitGroup
	for g := 0; g < 4; g++ {
		sharedWG.Add(1)
		go func(id int) {
			defer sharedWG.Done()
			for i := 0; i < 64; i++ {
				out := shared.cloneInternalKey(key)
				if !bytes.Equal(out, key) {
					t.Errorf("shared goroutine %d iter %d: corrupted clone", id, i)
					return
				}
			}
		}(g)
	}
	sharedWG.Wait()
	shared.resetInternalKeyScratch()

	// 2. Concurrent clone + reset across independent mergeScratch instances
	// sharing the global oversized pool.
	var poolWG sync.WaitGroup
	for g := 0; g < 8; g++ {
		poolWG.Add(1)
		go func(id int) {
			defer poolWG.Done()
			s := newMergeScratch()
			for i := 0; i < 64; i++ {
				if i%16 == 0 {
					out := s.cloneInternalKey(largeKey)
					if len(out) != len(largeKey) || out[0] != largeKey[0] || out[len(out)-1] != largeKey[len(largeKey)-1] {
						t.Errorf("pool goroutine %d iter %d: corrupted large clone", id, i)
						return
					}
					if i%32 == 0 {
						s.resetInternalKeyScratch()
					} else {
						s.reset()
					}
					continue
				}
				out := s.cloneInternalKey(key)
				if len(out) != len(key) || out[0] != key[0] {
					t.Errorf("pool goroutine %d iter %d: corrupted small clone", id, i)
					return
				}
				if i%8 == 7 {
					s.resetInternalKeyScratch()
				}
			}
			s.reset()
		}(g)
	}
	poolWG.Wait()
}

func BenchmarkW20CloneInternalKey(b *testing.B) {
	const keySize = 64
	key := w20ZipKeyMakePayload(keySize, 11)

	cases := []struct {
		name      string
		totalSize int
		fullReset bool
	}{
		{name: "Large2MiB_ResetInternal", totalSize: 2 << 20, fullReset: false},
		{name: "Large2MiB_FullReset", totalSize: 2 << 20, fullReset: true},
		{name: "Small16KiB_ResetInternal", totalSize: 16 << 10, fullReset: false},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			nKeys := tc.totalSize / keySize
			s := newMergeScratch()
			// Warm once.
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
