package db

import (
	"sync"
	"testing"
	"unsafe"
)

func TestW21Reach_GlobalByteAndEntryCap(t *testing.T) {
	defer drainReachabilitySlicePools()
	drainReachabilitySlicePools()

	var (
		zeroPtr  scannedPtr
		zeroLeaf pendingOuterLeaf
	)
	if got := unsafe.Sizeof(zeroPtr); got != 24 {
		t.Fatalf("sizeof(scannedPtr)=%d want 24", got)
	}
	if got := unsafe.Sizeof(zeroLeaf); got != 32 {
		t.Fatalf("sizeof(pendingOuterLeaf)=%d want 32", got)
	}

	// 1. Sequential max-cap saturation: at most one 6 MiB scannedPtr slice and
	// one 8 MiB pendingOuterLeaf slice may be retained.
	for i := 0; i < 16; i++ {
		buf := make([]scannedPtr, 1, maxPooledReachabilitySliceCap)
		bp := &buf
		releaseReachabilityScannedPtrBuf(bp)
		if i == 0 && *bp == nil {
			t.Fatal("first max-cap scannedPtr slice should be retained")
		}
		if i > 0 && *bp != nil {
			t.Fatalf("iter %d: expected excess max-cap scannedPtr slice to be dropped", i)
		}
	}
	for i := 0; i < 16; i++ {
		buf := make([]pendingOuterLeaf, 1, maxPooledReachabilitySliceCap)
		bp := &buf
		releaseReachabilityPendingOuterLeaves(bp)
		if i == 0 && *bp == nil {
			t.Fatal("first max-cap pendingOuterLeaf slice should be retained")
		}
		if i > 0 && *bp != nil {
			t.Fatalf("iter %d: expected excess max-cap pendingOuterLeaf slice to be dropped", i)
		}
	}
	ptrEntries, ptrBytes := reachabilityScannedPtrBufPool.stats()
	leafEntries, leafBytes := reachabilityPendingOuterLeafPool.stats()
	if ptrEntries != 1 || ptrBytes != int64(maxPooledReachabilitySliceCap)*24 {
		t.Fatalf("scannedPtr stats=(%d, %d) want (1, %d)", ptrEntries, ptrBytes, int64(maxPooledReachabilitySliceCap)*24)
	}
	if leafEntries != 1 || leafBytes != int64(maxPooledReachabilitySliceCap)*32 {
		t.Fatalf("pendingOuterLeaf stats=(%d, %d) want (1, %d)", leafEntries, leafBytes, int64(maxPooledReachabilitySliceCap)*32)
	}

	// 2. Entry-count saturation with tiny slices.
	drainReachabilitySlicePools()
	for i := 0; i < maxPooledScannedPtrEntries*4; i++ {
		buf := make([]scannedPtr, 0, 64)
		releaseReachabilityScannedPtrBuf(&buf)
	}
	for i := 0; i < maxPooledPendingOuterLeafEntries*4; i++ {
		buf := make([]pendingOuterLeaf, 0, 64)
		releaseReachabilityPendingOuterLeaves(&buf)
	}
	ptrEntries, ptrBytes = reachabilityScannedPtrBufPool.stats()
	leafEntries, leafBytes = reachabilityPendingOuterLeafPool.stats()
	if ptrEntries != maxPooledScannedPtrEntries || ptrBytes != int64(maxPooledScannedPtrEntries)*64*24 {
		t.Fatalf("small scannedPtr stats=(%d, %d) want (%d, %d)", ptrEntries, ptrBytes, maxPooledScannedPtrEntries, int64(maxPooledScannedPtrEntries)*64*24)
	}
	if leafEntries != maxPooledPendingOuterLeafEntries || leafBytes != int64(maxPooledPendingOuterLeafEntries)*64*32 {
		t.Fatalf("small pendingOuterLeaf stats=(%d, %d) want (%d, %d)", leafEntries, leafBytes, maxPooledPendingOuterLeafEntries, int64(maxPooledPendingOuterLeafEntries)*64*32)
	}

	// 3. Concurrent multi-goroutine acquire/grow/release bursts across mixed sizes.
	drainReachabilitySlicePools()
	sizes := [...]int{4096, 16384, 65536, maxPooledReachabilitySliceCap}
	const goroutines = 16
	const loops = 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < loops; i++ {
				sz := sizes[(id+i)%len(sizes)]
				ptrBP := acquireReachabilityScannedPtrBuf(4096)
				if cap(*ptrBP) < sz {
					*ptrBP = make([]scannedPtr, 0, sz)
				}
				*ptrBP = (*ptrBP)[:sz]
				releaseReachabilityScannedPtrBuf(ptrBP)

				leafBP := acquireReachabilityPendingOuterLeaves()
				if cap(*leafBP) < sz {
					*leafBP = make([]pendingOuterLeaf, 0, sz)
				}
				*leafBP = (*leafBP)[:sz]
				releaseReachabilityPendingOuterLeaves(leafBP)

				pe, pb := reachabilityScannedPtrBufPool.stats()
				if pe < 0 || pe > maxPooledScannedPtrEntries || pb < 0 || pb > maxPooledScannedPtrTotalBytes {
					t.Errorf("scannedPtr pool out of bounds: entries=%d bytes=%d", pe, pb)
					return
				}
				le, lb := reachabilityPendingOuterLeafPool.stats()
				if le < 0 || le > maxPooledPendingOuterLeafEntries || lb < 0 || lb > maxPooledPendingOuterLeafTotalBytes {
					t.Errorf("pendingOuterLeaf pool out of bounds: entries=%d bytes=%d", le, lb)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	ptrEntries, ptrBytes = reachabilityScannedPtrBufPool.stats()
	leafEntries, leafBytes = reachabilityPendingOuterLeafPool.stats()
	if ptrEntries > maxPooledScannedPtrEntries || ptrBytes > maxPooledScannedPtrTotalBytes {
		t.Fatalf("post-burst scannedPtr stats=(%d, %d) exceed cap (%d, %d)", ptrEntries, ptrBytes, maxPooledScannedPtrEntries, maxPooledScannedPtrTotalBytes)
	}
	if leafEntries > maxPooledPendingOuterLeafEntries || leafBytes > maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("post-burst pendingOuterLeaf stats=(%d, %d) exceed cap (%d, %d)", leafEntries, leafBytes, maxPooledPendingOuterLeafEntries, maxPooledPendingOuterLeafTotalBytes)
	}
	if combined := ptrBytes + leafBytes; combined > maxPooledScannedPtrTotalBytes+maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("combined retained bytes=%d exceed 16 MiB", combined)
	}

	drainReachabilitySlicePools()
	ptrEntries, ptrBytes = reachabilityScannedPtrBufPool.stats()
	leafEntries, leafBytes = reachabilityPendingOuterLeafPool.stats()
	if ptrEntries != 0 || ptrBytes != 0 || leafEntries != 0 || leafBytes != 0 {
		t.Fatalf("expected drained pools empty, got ptr=(%d,%d) leaf=(%d,%d)", ptrEntries, ptrBytes, leafEntries, leafBytes)
	}
}

func TestW21Reach_MidSizeReuseAndMaxCapFitWhenDrained(t *testing.T) {
	defer drainReachabilitySlicePools()

	for _, sz := range []int{4096, 16384, 65536, maxPooledReachabilitySliceCap} {
		drainReachabilitySlicePools()

		ptrBP1 := acquireReachabilityScannedPtrBuf(4096)
		if cap(*ptrBP1) < sz {
			*ptrBP1 = make([]scannedPtr, 0, sz)
		}
		*ptrBP1 = (*ptrBP1)[:sz]
		releaseReachabilityScannedPtrBuf(ptrBP1)

		pe, pb := reachabilityScannedPtrBufPool.stats()
		if pe != 1 || pb != int64(sz)*24 {
			t.Fatalf("sz=%d scannedPtr stats=(%d, %d) want (1, %d)", sz, pe, pb, int64(sz)*24)
		}
		ptrBP2 := acquireReachabilityScannedPtrBuf(4096)
		if ptrBP2 != ptrBP1 || cap(*ptrBP2) != sz || len(*ptrBP2) != 0 {
			t.Fatalf("sz=%d scannedPtr not reused cleanly: bp1=%p bp2=%p len=%d cap=%d", sz, ptrBP1, ptrBP2, len(*ptrBP2), cap(*ptrBP2))
		}
		pe, pb = reachabilityScannedPtrBufPool.stats()
		if pe != 0 || pb != 0 {
			t.Fatalf("sz=%d expected empty scannedPtr pool after acquire, got (%d, %d)", sz, pe, pb)
		}
		releaseReachabilityScannedPtrBuf(ptrBP2)

		drainReachabilitySlicePools()
		leafBP1 := acquireReachabilityPendingOuterLeaves()
		if cap(*leafBP1) < sz {
			*leafBP1 = make([]pendingOuterLeaf, 0, sz)
		}
		*leafBP1 = (*leafBP1)[:sz]
		releaseReachabilityPendingOuterLeaves(leafBP1)

		le, lb := reachabilityPendingOuterLeafPool.stats()
		if le != 1 || lb != int64(sz)*32 {
			t.Fatalf("sz=%d pendingOuterLeaf stats=(%d, %d) want (1, %d)", sz, le, lb, int64(sz)*32)
		}
		leafBP2 := acquireReachabilityPendingOuterLeaves()
		if leafBP2 != leafBP1 || cap(*leafBP2) != sz || len(*leafBP2) != 0 {
			t.Fatalf("sz=%d pendingOuterLeaf not reused cleanly: bp1=%p bp2=%p len=%d cap=%d", sz, leafBP1, leafBP2, len(*leafBP2), cap(*leafBP2))
		}
		le, lb = reachabilityPendingOuterLeafPool.stats()
		if le != 0 || lb != 0 {
			t.Fatalf("sz=%d expected empty pendingOuterLeaf pool after acquire, got (%d, %d)", sz, le, lb)
		}
		releaseReachabilityPendingOuterLeaves(leafBP2)
	}
}

func TestW21Reach_ReleaseHookOrder(t *testing.T) {
	defer drainReachabilitySlicePools()
	drainReachabilitySlicePools()

	origHook := reachabilityScannedPtrReleaseHook
	defer func() { reachabilityScannedPtrReleaseHook = origHook }()

	var (
		calls      int
		seenNonNil bool
	)
	reachabilityScannedPtrReleaseHook = func(bp *[]scannedPtr) {
		calls++
		seenNonNil = bp != nil && *bp != nil
	}

	// nil must not invoke the hook.
	releaseReachabilityScannedPtrBuf(nil)
	if calls != 0 {
		t.Fatalf("expected 0 hook calls for nil release, got %d", calls)
	}

	// Oversized buffer must invoke hook BEFORE cap check drops backing slice.
	over := make([]scannedPtr, 1, maxPooledReachabilitySliceCap+1)
	overBP := &over
	releaseReachabilityScannedPtrBuf(overBP)
	if calls != 1 || !seenNonNil {
		t.Fatalf("oversized release hook mismatch: calls=%d seenNonNil=%v", calls, seenNonNil)
	}
	if *overBP != nil {
		t.Fatal("expected oversized scannedPtr backing slice dropped after hook")
	}

	// Zero-cap buffer must invoke hook BEFORE cap check drops slice.
	seenNonNil = false
	zero := []scannedPtr{}
	zeroBP := &zero
	releaseReachabilityScannedPtrBuf(zeroBP)
	if calls != 2 || !seenNonNil {
		t.Fatalf("zero-cap release hook mismatch: calls=%d seenNonNil=%v", calls, seenNonNil)
	}
	if *zeroBP != nil {
		t.Fatal("expected zero-cap scannedPtr slice dropped after hook")
	}

	// Budget-rejected buffer must invoke hook BEFORE pool rejection drops slice.
	first := make([]scannedPtr, 1, maxPooledReachabilitySliceCap)
	releaseReachabilityScannedPtrBuf(&first)
	seenNonNil = false
	second := make([]scannedPtr, 1, maxPooledReachabilitySliceCap)
	secondBP := &second
	releaseReachabilityScannedPtrBuf(secondBP)
	if calls != 4 || !seenNonNil {
		t.Fatalf("budget-rejected release hook mismatch: calls=%d seenNonNil=%v", calls, seenNonNil)
	}
	if *secondBP != nil {
		t.Fatal("expected budget-rejected scannedPtr backing slice dropped after hook")
	}
}

func BenchmarkW21ReachabilitySlicePool(b *testing.B) {
	b.Run("ScannedPtr_MidSizeReuse", func(b *testing.B) {
		const targetLen = 16384
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			bp := acquireReachabilityScannedPtrBuf(4096)
			if cap(*bp) < targetLen {
				*bp = make([]scannedPtr, 0, targetLen)
			}
			*bp = (*bp)[:targetLen]
			releaseReachabilityScannedPtrBuf(bp)
		}
	})

	b.Run("ScannedPtr_ConcurrentBurst", func(b *testing.B) {
		const targetLen = 16384 // 384 KiB per slice
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				bp := acquireReachabilityScannedPtrBuf(4096)
				if cap(*bp) < targetLen {
					*bp = make([]scannedPtr, 0, targetLen)
				}
				*bp = (*bp)[:targetLen]
				releaseReachabilityScannedPtrBuf(bp)
			}
		})
	})

	b.Run("ScannedPtr_ConcurrentMaxCapBurst", func(b *testing.B) {
		const targetLen = maxPooledReachabilitySliceCap // 6 MiB per slice
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				bp := acquireReachabilityScannedPtrBuf(4096)
				if cap(*bp) < targetLen {
					*bp = make([]scannedPtr, 0, targetLen)
				}
				*bp = (*bp)[:targetLen]
				releaseReachabilityScannedPtrBuf(bp)
			}
		})
	})

	b.Run("PendingOuterLeaf_ConcurrentBurst", func(b *testing.B) {
		const targetLen = 16384 // 512 KiB per slice
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				bp := acquireReachabilityPendingOuterLeaves()
				if cap(*bp) < targetLen {
					*bp = make([]pendingOuterLeaf, 0, targetLen)
				}
				*bp = (*bp)[:targetLen]
				releaseReachabilityPendingOuterLeaves(bp)
			}
		})
	})

	b.Run("PendingOuterLeaf_ConcurrentMaxCapBurst", func(b *testing.B) {
		const targetLen = maxPooledReachabilitySliceCap // 8 MiB per slice
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				bp := acquireReachabilityPendingOuterLeaves()
				if cap(*bp) < targetLen {
					*bp = make([]pendingOuterLeaf, 0, targetLen)
				}
				*bp = (*bp)[:targetLen]
				releaseReachabilityPendingOuterLeaves(bp)
			}
		})
	})
}
