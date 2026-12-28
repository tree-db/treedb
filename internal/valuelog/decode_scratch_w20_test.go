package valuelog

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestW20ValScratchMixedClassConcurrentBurst(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	const (
		smallCount = 64
		largeCount = 12
		smallNeed  = (8 << 10) + zstdDecodeFastSlack
		largeNeed  = 512 << 10
	)

	runBurst := func() {
		start := make(chan struct{})
		ready := make(chan struct{}, smallCount+largeCount)
		release := make(chan struct{})
		var heldWG sync.WaitGroup
		var doneWG sync.WaitGroup
		heldWG.Add(smallCount + largeCount)
		doneWG.Add(smallCount + largeCount)

		for i := 0; i < smallCount+largeCount; i++ {
			need := smallNeed
			if i >= smallCount {
				need = largeNeed
			}
			go func(need int) {
				defer doneWG.Done()
				ready <- struct{}{}
				<-start
				buf := getDecodeScratch(need)
				if cap(buf) < need {
					t.Errorf("getDecodeScratch(%d) cap=%d < need", need, cap(buf))
				}
				heldWG.Done()
				<-release
				putDecodeScratch(buf)
			}(need)
		}

		for i := 0; i < smallCount+largeCount; i++ {
			<-ready
		}
		close(start)
		heldWG.Wait()
		close(release)
		doneWG.Wait()
	}

	// First burst warms the freelists with 64 small + 12 large buffers.
	runBurst()

	smallDecodeScratchPool.mu.Lock()
	gotSmallEntries := smallDecodeScratchPool.entries
	gotSmallBytes := smallDecodeScratchPool.bytes
	smallDecodeScratchPool.mu.Unlock()

	largeDecodeScratchPool.mu.Lock()
	gotLargeEntries := largeDecodeScratchPool.entries
	gotLargeBytes := largeDecodeScratchPool.bytes
	largeDecodeScratchPool.mu.Unlock()

	wantSmallBytes := smallCount * smallNeed
	if gotSmallEntries != smallCount || gotSmallBytes != wantSmallBytes {
		t.Fatalf("after burst1 small pool=(entries=%d bytes=%d) want=(%d %d)",
			gotSmallEntries, gotSmallBytes, smallCount, wantSmallBytes)
	}
	wantLargeBytes := largeCount * largeNeed
	if gotLargeEntries != largeCount || gotLargeBytes != wantLargeBytes {
		t.Fatalf("after burst1 large pool=(entries=%d bytes=%d) want=(%d %d)",
			gotLargeEntries, gotLargeBytes, largeCount, wantLargeBytes)
	}

	// Second burst must reuse all 64+12 buffers with exact accounting and zero drops.
	before := DecodeScratchStatsSnapshot()
	runBurst()
	after := DecodeScratchStatsSnapshot()

	if after.SmallPoolEntries != smallCount || after.LargePoolEntries != largeCount {
		t.Fatalf("after burst2 entries=(small=%d large=%d) want=(%d %d)",
			after.SmallPoolEntries, after.LargePoolEntries, smallCount, largeCount)
	}
	if HotPathStatsCompiledIn {
		if delta := after.SmallPoolHitsTotal - before.SmallPoolHitsTotal; delta != smallCount {
			t.Fatalf("burst2 small hits=%d want %d", delta, smallCount)
		}
		if delta := after.LargePoolHitsTotal - before.LargePoolHitsTotal; delta != largeCount {
			t.Fatalf("burst2 large hits=%d want %d", delta, largeCount)
		}
		if delta := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; delta != 0 {
			t.Fatalf("burst2 small drops=%d want 0", delta)
		}
		if delta := after.LargePoolDropsTotal - before.LargePoolDropsTotal; delta != 0 {
			t.Fatalf("burst2 large drops=%d want 0", delta)
		}
	}

	// Sequential mixed burst must execute with 0 allocs/op after warmup.
	smallBufs := make([][]byte, smallCount)
	largeBufs := make([][]byte, largeCount)
	allocs := testing.AllocsPerRun(50, func() {
		for i := 0; i < smallCount; i++ {
			smallBufs[i] = getDecodeScratch(smallNeed)
		}
		for i := 0; i < largeCount; i++ {
			largeBufs[i] = getDecodeScratch(largeNeed)
		}
		for i := 0; i < smallCount; i++ {
			putDecodeScratch(smallBufs[i])
			smallBufs[i] = nil
		}
		for i := 0; i < largeCount; i++ {
			putDecodeScratch(largeBufs[i])
			largeBufs[i] = nil
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for warm 64x8K + 12x512K burst, got %f", allocs)
	}
}

func TestW20ValScratchByteBudgetAndEntryCap(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	// 1. Small pool exact byte budget: mixed classes totaling exactly smallDecodeScratchPoolMaxBytes.
	const (
		cap256K = 256 << 10
		cap128K = 128 << 10
	)
	seed256K := smallDecodeScratchPoolMaxBytes/cap256K - 1
	for i := 0; i < seed256K; i++ {
		putDecodeScratch(make([]byte, 0, cap256K))
	}
	putDecodeScratch(make([]byte, 0, cap128K))
	putDecodeScratch(make([]byte, 0, cap128K))

	wantInitialEntries := seed256K + 2
	smallDecodeScratchPool.mu.Lock()
	sEntries, sBytes := smallDecodeScratchPool.entries, smallDecodeScratchPool.bytes
	smallDecodeScratchPool.mu.Unlock()
	if sBytes != smallDecodeScratchPoolMaxBytes || sEntries != wantInitialEntries {
		t.Fatalf("small mixed exact budget=(entries=%d bytes=%d) want=(%d %d)", sEntries, sBytes, wantInitialEntries, smallDecodeScratchPoolMaxBytes)
	}
	// Putting an empty-class 8 KiB+32 B buffer evicts one bloated 256 KiB entry
	// instead of dropping the empty class, while keeping hard byte/entry caps.
	smallBefore := DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[0]))
	smallAfter := DecodeScratchStatsSnapshot()
	smallDecodeScratchPool.mu.Lock()
	sEntries, sBytes = smallDecodeScratchPool.entries, smallDecodeScratchPool.bytes
	sC0 := len(smallDecodeScratchPool.buckets[0])
	sC5 := len(smallDecodeScratchPool.buckets[smallDecodeScratchClassCount-1])
	smallDecodeScratchPool.mu.Unlock()
	wantSmallBytesAfterEvict := smallDecodeScratchPoolMaxBytes - cap256K + smallDecodeScratchClassCaps[0]
	if sC0 != 1 || sC5 != seed256K-1 || sEntries != wantInitialEntries || sBytes != wantSmallBytesAfterEvict || sBytes > smallDecodeScratchPoolMaxBytes {
		t.Fatalf("small cross-class evict=(entries=%d bytes=%d c0=%d c5=%d) want=(%d %d 1 %d)",
			sEntries, sBytes, sC0, sC5, wantInitialEntries, wantSmallBytesAfterEvict, seed256K-1)
	}
	if HotPathStatsCompiledIn {
		if got := smallAfter.SmallPoolDropsTotal - smallBefore.SmallPoolDropsTotal; got != 1 {
			t.Fatalf("small cross-class evict drops delta=%d want 1", got)
		}
		if got := smallAfter.SmallPoolDroppedBytes - smallBefore.SmallPoolDroppedBytes; got != uint64(cap256K) {
			t.Fatalf("small cross-class evict dropped bytes delta=%d want %d", got, cap256K)
		}
	}

	// Verify popped freelist backing-array slot is cleared to nil.
	cls128 := smallDecodeScratchClassForPut(cap128K)
	_ = getDecodeScratch(cap128K)
	smallDecodeScratchPool.mu.Lock()
	b128 := smallDecodeScratchPool.buckets[cls128]
	full128 := b128[:cap(b128)]
	poppedSlot := full128[len(b128)]
	smallDecodeScratchPool.mu.Unlock()
	if poppedSlot != nil {
		t.Fatalf("expected popped small freelist slot to be nil, got cap=%d", cap(poppedSlot))
	}

	// 2. Small pool exact byte cap on smallest class (8 KiB+32B): 1020 * 8224 = 8,388,480 <= 8 MiB.
	drainDecodeScratchPoolsForTest()
	smallCap := smallDecodeScratchClassCaps[0]
	wantSmallMax := smallDecodeScratchPoolMaxBytes / smallCap
	for i := 0; i < smallDecodeScratchPoolEntries+16; i++ {
		putDecodeScratch(make([]byte, 0, smallCap))
	}
	smallDecodeScratchPool.mu.Lock()
	sEntries, sBytes = smallDecodeScratchPool.entries, smallDecodeScratchPool.bytes
	smallDecodeScratchPool.mu.Unlock()
	if sEntries != wantSmallMax || sBytes != wantSmallMax*smallCap || sBytes > smallDecodeScratchPoolMaxBytes {
		t.Fatalf("small 8KiB+32B cap=(entries=%d bytes=%d) want=(%d %d)", sEntries, sBytes, wantSmallMax, wantSmallMax*smallCap)
	}

	// 3. Large pool exact byte budget: mixed classes totaling exactly 16 MiB.
	for i := 0; i < 3; i++ {
		putDecodeScratch(make([]byte, 0, 4<<20))
	}
	putDecodeScratch(make([]byte, 0, 2<<20))
	putDecodeScratch(make([]byte, 0, 1<<20))
	putDecodeScratch(make([]byte, 0, 512<<10))
	putDecodeScratch(make([]byte, 0, 512<<10))

	largeDecodeScratchPool.mu.Lock()
	lEntries, lBytes := largeDecodeScratchPool.entries, largeDecodeScratchPool.bytes
	largeDecodeScratchPool.mu.Unlock()
	if lBytes != largeDecodeScratchPoolMaxBytes || lEntries != 7 {
		t.Fatalf("large mixed exact budget=(entries=%d bytes=%d) want=(7 %d)", lEntries, lBytes, largeDecodeScratchPoolMaxBytes)
	}
	// Putting an under-fair-share 512 KiB buffer evicts one bloated 4 MiB entry
	// instead of dropping, while keeping hard byte/entry caps intact.
	largeBefore := DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, 512<<10))
	largeAfter := DecodeScratchStatsSnapshot()
	largeDecodeScratchPool.mu.Lock()
	lEntries, lBytes = largeDecodeScratchPool.entries, largeDecodeScratchPool.bytes
	lC0 := len(largeDecodeScratchPool.buckets[0])
	lC3 := len(largeDecodeScratchPool.buckets[largeDecodeScratchClassCount-1])
	largeDecodeScratchPool.mu.Unlock()
	wantLargeBytesAfterEvict := largeDecodeScratchPoolMaxBytes - (4 << 20) + (512 << 10)
	if lC0 != 3 || lC3 != 2 || lEntries != 7 || lBytes != wantLargeBytesAfterEvict || lBytes > largeDecodeScratchPoolMaxBytes {
		t.Fatalf("large cross-class evict=(entries=%d bytes=%d c0=%d c3=%d) want=(7 %d 3 2)",
			lEntries, lBytes, lC0, lC3, wantLargeBytesAfterEvict)
	}
	if HotPathStatsCompiledIn {
		if got := largeAfter.LargePoolDropsTotal - largeBefore.LargePoolDropsTotal; got != 1 {
			t.Fatalf("large cross-class evict drops delta=%d want 1", got)
		}
		if got := largeAfter.LargePoolDroppedBytes - largeBefore.LargePoolDroppedBytes; got != uint64(4<<20) {
			t.Fatalf("large cross-class evict dropped bytes delta=%d want %d", got, 4<<20)
		}
	}

	// Verify popped large freelist backing-array slot is cleared to nil.
	cls512 := largeDecodeScratchClassForPut(512 << 10)
	_ = getDecodeScratch(512 << 10)
	largeDecodeScratchPool.mu.Lock()
	b512 := largeDecodeScratchPool.buckets[cls512]
	full512 := b512[:cap(b512)]
	poppedLargeSlot := full512[len(b512)]
	largeDecodeScratchPool.mu.Unlock()
	if poppedLargeSlot != nil {
		t.Fatalf("expected popped large freelist slot to be nil, got cap=%d", cap(poppedLargeSlot))
	}

	// 4. Large pool entry cap on 512 KiB: exactly 32 entries (16 MiB).
	drainDecodeScratchPoolsForTest()
	for i := 0; i < largeDecodeScratchPoolEntries+8; i++ {
		putDecodeScratch(make([]byte, 0, 512<<10))
	}
	largeDecodeScratchPool.mu.Lock()
	lEntries, lBytes = largeDecodeScratchPool.entries, largeDecodeScratchPool.bytes
	largeDecodeScratchPool.mu.Unlock()
	if lEntries != largeDecodeScratchPoolEntries || lBytes != largeDecodeScratchPoolMaxBytes {
		t.Fatalf("large 512KiB cap=(entries=%d bytes=%d) want=(%d %d)",
			lEntries, lBytes, largeDecodeScratchPoolEntries, largeDecodeScratchPoolMaxBytes)
	}

	// 5. Verify exact Stats snapshot fields match contract.
	snap := DecodeScratchStatsSnapshot()
	if snap.SmallPoolMaxEntries != smallDecodeScratchPoolEntries || snap.LargePoolMaxEntries != largeDecodeScratchPoolEntries {
		t.Fatalf("max entries mismatch: small=%d/%d large=%d/%d",
			snap.SmallPoolMaxEntries, smallDecodeScratchPoolEntries,
			snap.LargePoolMaxEntries, largeDecodeScratchPoolEntries)
	}
	if snap.LargePoolEntries != largeDecodeScratchPoolEntries {
		t.Fatalf("large pool entries=%d want %d", snap.LargePoolEntries, largeDecodeScratchPoolEntries)
	}
}

func BenchmarkW20DecodeScratchBurst(b *testing.B) {
	const (
		smallCount = 64
		largeCount = 12
		smallNeed  = (8 << 10) + zstdDecodeFastSlack
		largeNeed  = 512 << 10
	)

	b.Run("MixedBurst64x8K_12x512K", func(b *testing.B) {
		drainDecodeScratchPoolsForTest()
		b.Cleanup(drainDecodeScratchPoolsForTest)

		smallBufs := make([][]byte, smallCount)
		largeBufs := make([][]byte, largeCount)
		for i := 0; i < smallCount; i++ {
			smallBufs[i] = getDecodeScratch(smallNeed)
		}
		for i := 0; i < largeCount; i++ {
			largeBufs[i] = getDecodeScratch(largeNeed)
		}
		for i := 0; i < smallCount; i++ {
			putDecodeScratch(smallBufs[i])
			smallBufs[i] = nil
		}
		for i := 0; i < largeCount; i++ {
			putDecodeScratch(largeBufs[i])
			largeBufs[i] = nil
		}

		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for i := 0; i < smallCount; i++ {
				smallBufs[i] = getDecodeScratch(smallNeed)
			}
			for i := 0; i < largeCount; i++ {
				largeBufs[i] = getDecodeScratch(largeNeed)
			}
			for i := 0; i < smallCount; i++ {
				putDecodeScratch(smallBufs[i])
				smallBufs[i] = nil
			}
			for i := 0; i < largeCount; i++ {
				putDecodeScratch(largeBufs[i])
				largeBufs[i] = nil
			}
		}
	})

	b.Run("ParallelMixedBurst", func(b *testing.B) {
		drainDecodeScratchPoolsForTest()
		b.Cleanup(drainDecodeScratchPoolsForTest)

		var next atomic.Int64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := next.Add(1)
			need := smallNeed
			if id%6 == 0 {
				need = largeNeed
			}
			for pb.Next() {
				buf := getDecodeScratch(need)
				putDecodeScratch(buf)
			}
		})
	})
}
