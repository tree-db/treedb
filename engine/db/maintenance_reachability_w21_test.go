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

func TestW21Reach_EvictSmallerIdleBuffersOnPut(t *testing.T) {
	defer drainReachabilitySlicePools()

	// 1. Byte-budget eviction on pendingOuterLeaf: prepopulate to exact 8 MiB
	// with 16 * 16384-entry (512 KiB) slices, then release a 32768-entry (1 MiB)
	// grown slice. Exactly 2 smaller slices must be evicted and the grown slice
	// must be reused with 0 allocations on the next acquire.
	drainReachabilitySlicePools()
	for i := 0; i < 16; i++ {
		buf := make([]pendingOuterLeaf, 0, 16384)
		releaseReachabilityPendingOuterLeaves(&buf)
	}
	if e, b := reachabilityPendingOuterLeafPool.stats(); e != 16 || b != maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("prepopulated pendingOuterLeaf stats=(%d, %d) want (16, %d)", e, b, maxPooledPendingOuterLeafTotalBytes)
	}
	grownLeaf := make([]pendingOuterLeaf, 16, 32768)
	grownLeafBP := &grownLeaf
	releaseReachabilityPendingOuterLeaves(grownLeafBP)
	if *grownLeafBP == nil || len(*grownLeafBP) != 0 || cap(*grownLeafBP) != 32768 {
		t.Fatalf("expected grown pendingOuterLeaf retained after evicting smaller idle entries, got nil=%v len=%d cap=%d",
			*grownLeafBP == nil, len(*grownLeafBP), cap(*grownLeafBP))
	}
	if e, b := reachabilityPendingOuterLeafPool.stats(); e != 15 || b != maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("post-evict pendingOuterLeaf stats=(%d, %d) want (15, %d)", e, b, maxPooledPendingOuterLeafTotalBytes)
	}
	if allocs := testing.AllocsPerRun(1, func() {
		got := acquireReachabilityPendingOuterLeaves()
		if got != grownLeafBP || cap(*got) != 32768 || len(*got) != 0 {
			t.Fatalf("expected exact grown pendingOuterLeaf reused: got=%p want=%p len=%d cap=%d",
				got, grownLeafBP, len(*got), cap(*got))
		}
		releaseReachabilityPendingOuterLeaves(got)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs reusing grown pendingOuterLeaf, got %v", allocs)
	}

	// 2. Smallest-first byte-budget eviction on scannedPtr: fill 8 MiB with a
	// mix of small and larger slices; releasing a 65536-entry (1.5 MiB) slice
	// must evict the smallest entries first and retain the grown slice.
	drainReachabilitySlicePools()
	// 21 * 16384 * 24B = 8,257,536 B; remaining 131,072 B holds 1 * 4096 (98,304 B) + 1 * 1024 (24,576 B).
	for i := 0; i < 21; i++ {
		buf := make([]scannedPtr, 0, 16384)
		releaseReachabilityScannedPtrBuf(&buf)
	}
	med := make([]scannedPtr, 0, 4096)
	releaseReachabilityScannedPtrBuf(&med)
	tiny := make([]scannedPtr, 0, 1024)
	releaseReachabilityScannedPtrBuf(&tiny)
	expectedBefore := int64(21*16384+4096+1024) * 24
	if e, b := reachabilityScannedPtrBufPool.stats(); e != 23 || b != expectedBefore {
		t.Fatalf("prepopulated scannedPtr stats=(%d, %d) want (23, %d)", e, b, expectedBefore)
	}
	grownPtr := make([]scannedPtr, 8, 65536) // 1,572,864 B
	grownPtrBP := &grownPtr
	releaseReachabilityScannedPtrBuf(grownPtrBP)
	if *grownPtrBP == nil || cap(*grownPtrBP) != 65536 {
		t.Fatalf("expected grown scannedPtr retained after evicting smallest idle entries")
	}
	// Evicting tiny (1024), med (4096), and 4 * 16384 frees (1024+4096+65536)*24 B = 1,695,744 B,
	// leaving 17 * 16384 + 1 * 65536 = 8,257,536 B (18 entries).
	expectedAfter := int64(17*16384+65536) * 24
	if e, b := reachabilityScannedPtrBufPool.stats(); e != 18 || b != expectedAfter {
		t.Fatalf("post-evict scannedPtr stats=(%d, %d) want (18, %d)", e, b, expectedAfter)
	}
	gotPtr := acquireReachabilityScannedPtrBuf(4096)
	if gotPtr != grownPtrBP || cap(*gotPtr) != 65536 {
		t.Fatalf("expected grown scannedPtr reused first: got=%p want=%p cap=%d", gotPtr, grownPtrBP, cap(*gotPtr))
	}
	releaseReachabilityScannedPtrBuf(gotPtr)

	// 3. Entry-limit eviction: 63 * 64-entry + 1 * 128-entry = 64 entries.
	// Releasing a 256-entry slice must evict one 64-entry slice, not the 128.
	drainReachabilitySlicePools()
	for i := 0; i < maxPooledScannedPtrEntries-1; i++ {
		buf := make([]scannedPtr, 0, 64)
		releaseReachabilityScannedPtrBuf(&buf)
	}
	b128 := make([]scannedPtr, 0, 128)
	releaseReachabilityScannedPtrBuf(&b128)
	b256 := make([]scannedPtr, 0, 256)
	b256BP := &b256
	releaseReachabilityScannedPtrBuf(b256BP)
	if *b256BP == nil || cap(*b256BP) != 256 {
		t.Fatal("expected 256-entry scannedPtr slice retained via entry-limit eviction")
	}
	wantEntryBytes := int64((maxPooledScannedPtrEntries-2)*64+128+256) * 24
	if e, b := reachabilityScannedPtrBufPool.stats(); e != maxPooledScannedPtrEntries || b != wantEntryBytes {
		t.Fatalf("entry-limit evict stats=(%d, %d) want (%d, %d)", e, b, maxPooledScannedPtrEntries, wantEntryBytes)
	}

	// 4. Negative: equal-or-larger idle entries must NOT be displaced.
	drainReachabilitySlicePools()
	var kept []*[]pendingOuterLeaf
	for i := 0; i < 8; i++ {
		buf := make([]pendingOuterLeaf, 0, 32768) // 1 MiB each -> 8 MiB exact
		bp := &buf
		kept = append(kept, bp)
		releaseReachabilityPendingOuterLeaves(bp)
	}
	eq := make([]pendingOuterLeaf, 1, 32768)
	eqBP := &eq
	releaseReachabilityPendingOuterLeaves(eqBP)
	if *eqBP != nil {
		t.Fatal("expected equal-cap pendingOuterLeaf rejected without displacing idle entries")
	}
	smaller := make([]pendingOuterLeaf, 1, 16384)
	smallerBP := &smaller
	releaseReachabilityPendingOuterLeaves(smallerBP)
	if *smallerBP != nil {
		t.Fatal("expected smaller pendingOuterLeaf rejected without displacing larger idle entries")
	}
	if e, b := reachabilityPendingOuterLeafPool.stats(); e != 8 || b != maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("after rejected puts stats=(%d, %d) want (8, %d)", e, b, maxPooledPendingOuterLeafTotalBytes)
	}
	for i := len(kept) - 1; i >= 0; i-- {
		got := acquireReachabilityPendingOuterLeaves()
		if got != kept[i] {
			t.Fatalf("idle entry %d displaced unexpectedly: got=%p want=%p", i, got, kept[i])
		}
	}

	// 5. Negative: insufficient strictly smaller idle entries must leave pool untouched.
	drainReachabilitySlicePools()
	tinyLeaf := make([]pendingOuterLeaf, 0, 64) // 2 KiB (strictly smaller than 32768)
	tinyLeafBP := &tinyLeaf
	releaseReachabilityPendingOuterLeaves(tinyLeafBP)
	largeLeaf := make([]pendingOuterLeaf, 0, 245760) // 7.5 MiB (strictly larger than 32768)
	releaseReachabilityPendingOuterLeaves(&largeLeaf)
	beforeE, beforeB := reachabilityPendingOuterLeafPool.stats()
	needOneMiB := make([]pendingOuterLeaf, 1, 32768) // 1 MiB; evicting 2 KiB leaves only ~512 KiB free
	needOneMiBBP := &needOneMiB
	releaseReachabilityPendingOuterLeaves(needOneMiBBP)
	if *needOneMiBBP != nil {
		t.Fatal("expected 1 MiB slice rejected when strictly smaller entries cannot free enough room")
	}
	afterE, afterB := reachabilityPendingOuterLeafPool.stats()
	if afterE != beforeE || afterB != beforeB {
		t.Fatalf("pool mutated despite infeasible eviction: before=(%d,%d) after=(%d,%d)", beforeE, beforeB, afterE, afterB)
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
