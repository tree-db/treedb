package valuelog

import (
	"sync/atomic"
	"testing"
)

func assertSmallPoolInvariants(t *testing.T) {
	t.Helper()
	smallDecodeScratchPool.mu.Lock()
	defer smallDecodeScratchPool.mu.Unlock()

	totalEntries := 0
	totalBytes := 0
	for cls, bucket := range smallDecodeScratchPool.buckets {
		clsBytes := 0
		for _, buf := range bucket {
			clsBytes += cap(buf)
		}
		if smallDecodeScratchPool.classBytes[cls] != clsBytes {
			t.Fatalf("small pool classBytes[%d]=%d want %d", cls, smallDecodeScratchPool.classBytes[cls], clsBytes)
		}
		// Ensure backing-array slots past len are cleared to nil.
		full := bucket[:cap(bucket)]
		for i := len(bucket); i < len(full); i++ {
			if full[i] != nil {
				t.Fatalf("small pool bucket[%d][%d] not nil after pop/evict", cls, i)
			}
		}
		totalEntries += len(bucket)
		totalBytes += clsBytes
	}
	if smallDecodeScratchPool.entries != totalEntries {
		t.Fatalf("small pool entries=%d want %d", smallDecodeScratchPool.entries, totalEntries)
	}
	if smallDecodeScratchPool.bytes != totalBytes {
		t.Fatalf("small pool bytes=%d want %d", smallDecodeScratchPool.bytes, totalBytes)
	}
	if totalEntries > smallDecodeScratchPoolEntries {
		t.Fatalf("small pool entries=%d > max %d", totalEntries, smallDecodeScratchPoolEntries)
	}
	if totalBytes > smallDecodeScratchPoolMaxBytes {
		t.Fatalf("small pool bytes=%d > max %d", totalBytes, smallDecodeScratchPoolMaxBytes)
	}
}

func assertLargePoolInvariants(t *testing.T) {
	t.Helper()
	largeDecodeScratchPool.mu.Lock()
	defer largeDecodeScratchPool.mu.Unlock()

	totalEntries := 0
	totalBytes := 0
	for cls, bucket := range largeDecodeScratchPool.buckets {
		clsBytes := 0
		for _, buf := range bucket {
			clsBytes += cap(buf)
		}
		if largeDecodeScratchPool.classBytes[cls] != clsBytes {
			t.Fatalf("large pool classBytes[%d]=%d want %d", cls, largeDecodeScratchPool.classBytes[cls], clsBytes)
		}
		full := bucket[:cap(bucket)]
		for i := len(bucket); i < len(full); i++ {
			if full[i] != nil {
				t.Fatalf("large pool bucket[%d][%d] not nil after pop/evict", cls, i)
			}
		}
		totalEntries += len(bucket)
		totalBytes += clsBytes
	}
	if largeDecodeScratchPool.entries != totalEntries {
		t.Fatalf("large pool entries=%d want %d", largeDecodeScratchPool.entries, totalEntries)
	}
	if largeDecodeScratchPool.bytes != totalBytes {
		t.Fatalf("large pool bytes=%d want %d", largeDecodeScratchPool.bytes, totalBytes)
	}
	if totalEntries > largeDecodeScratchPoolEntries {
		t.Fatalf("large pool entries=%d > max %d", totalEntries, largeDecodeScratchPoolEntries)
	}
	if totalBytes > largeDecodeScratchPoolMaxBytes {
		t.Fatalf("large pool bytes=%d > max %d", totalBytes, largeDecodeScratchPoolMaxBytes)
	}
}

func TestW21DecodeScratch_SmallCrossClassEvictionPreventsStarvation(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	const (
		cap256K = 256 << 10
		cap128K = 128 << 10
		cap64K  = (64 << 10) + zstdDecodeFastSlack
	)

	// Fill small pool to exact 8 MiB ceiling with 256 KiB buffers.
	for i := 0; i < smallDecodeScratchPoolMaxBytes/cap256K; i++ {
		putDecodeScratch(make([]byte, 0, cap256K))
	}
	assertSmallPoolInvariants(t)

	before := DecodeScratchStatsSnapshot()

	// Warm up one 64 KiB+32 B and one 128 KiB buffer and return them.
	// Cross-class eviction must evict from the bloated 256 KiB class (1 buffer
	// covers both puts) instead of dropping the empty classes.
	b64 := getDecodeScratch(cap64K)
	b128 := getDecodeScratch(cap128K)
	putDecodeScratch(b64)
	putDecodeScratch(b128)
	assertSmallPoolInvariants(t)

	after := DecodeScratchStatsSnapshot()
	if HotPathStatsCompiledIn {
		if got := after.SmallPoolRetainedBuffers; got != uint64(after.SmallPoolEntries) {
			t.Fatalf("small retained buffers=%d want %d", got, after.SmallPoolEntries)
		}
		smallDecodeScratchPool.mu.Lock()
		gotBytes := uint64(smallDecodeScratchPool.bytes)
		smallDecodeScratchPool.mu.Unlock()
		if after.SmallPoolRetainedBytes != gotBytes {
			t.Fatalf("small retained bytes=%d want %d", after.SmallPoolRetainedBytes, gotBytes)
		}
		if gotDrops := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; gotDrops != 1 {
			t.Fatalf("small drops delta=%d want 1 (single 256KiB eviction covers 64K+32 and 128K)", gotDrops)
		}
		if gotDropBytes := after.SmallPoolDroppedBytes - before.SmallPoolDroppedBytes; gotDropBytes != uint64(cap256K) {
			t.Fatalf("small dropped bytes delta=%d want %d", gotDropBytes, cap256K)
		}
	}

	// Both empty classes must now be retained and execute with 0 allocs/op.
	allocs := testing.AllocsPerRun(200, func() {
		x := getDecodeScratch(cap64K)
		y := getDecodeScratch(cap128K)
		if cap(x) < cap64K || cap(y) < cap128K {
			t.Fatalf("unexpected caps: %d, %d", cap(x), cap(y))
		}
		putDecodeScratch(x)
		putDecodeScratch(y)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for 64K+32 and 128K after 256K saturation, got %f", allocs)
	}
	assertSmallPoolInvariants(t)
}

func TestW21DecodeScratch_LargeCrossClassEvictionPreventsStarvation(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	const (
		cap4M   = 4 << 20
		cap1M   = 1 << 20
		cap512K = 512 << 10
	)

	// Fill large pool to exact 16 MiB ceiling with 4 MiB buffers.
	for i := 0; i < largeDecodeScratchPoolMaxBytes/cap4M; i++ {
		putDecodeScratch(make([]byte, 0, cap4M))
	}
	assertLargePoolInvariants(t)

	before := DecodeScratchStatsSnapshot()

	b512 := getDecodeScratch(cap512K)
	b1M := getDecodeScratch(cap1M)
	putDecodeScratch(b512)
	putDecodeScratch(b1M)
	assertLargePoolInvariants(t)

	after := DecodeScratchStatsSnapshot()
	if HotPathStatsCompiledIn {
		if got := after.LargePoolRetainedBuffers; got != uint64(after.LargePoolEntries) {
			t.Fatalf("large retained buffers=%d want %d", got, after.LargePoolEntries)
		}
		largeDecodeScratchPool.mu.Lock()
		gotBytes := uint64(largeDecodeScratchPool.bytes)
		largeDecodeScratchPool.mu.Unlock()
		if after.LargePoolRetainedBytes != gotBytes {
			t.Fatalf("large retained bytes=%d want %d", after.LargePoolRetainedBytes, gotBytes)
		}
		if gotDrops := after.LargePoolDropsTotal - before.LargePoolDropsTotal; gotDrops != 1 {
			t.Fatalf("large drops delta=%d want 1 (single 4MiB eviction covers 512K and 1M)", gotDrops)
		}
		if gotDropBytes := after.LargePoolDroppedBytes - before.LargePoolDroppedBytes; gotDropBytes != uint64(cap4M) {
			t.Fatalf("large dropped bytes delta=%d want %d", gotDropBytes, cap4M)
		}
	}

	allocs := testing.AllocsPerRun(200, func() {
		x := getDecodeScratch(cap512K)
		y := getDecodeScratch(cap1M)
		if cap(x) < cap512K || cap(y) < cap1M {
			t.Fatalf("unexpected caps: %d, %d", cap(x), cap(y))
		}
		putDecodeScratch(x)
		putDecodeScratch(y)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for 512K and 1M after 4M saturation, got %f", allocs)
	}
	assertLargePoolInvariants(t)
}

func TestW21DecodeScratch_FairShareProtectsHealthyClasses(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	// Fill every large class to its exact 4 MiB fair share (1x4M, 2x2M, 4x1M, 8x512K = 16 MiB).
	putDecodeScratch(make([]byte, 0, 4<<20))
	for i := 0; i < 2; i++ {
		putDecodeScratch(make([]byte, 0, 2<<20))
	}
	for i := 0; i < 4; i++ {
		putDecodeScratch(make([]byte, 0, 1<<20))
	}
	for i := 0; i < 8; i++ {
		putDecodeScratch(make([]byte, 0, 512<<10))
	}
	assertLargePoolInvariants(t)

	// Any extra buffer in any class must drop without evicting healthy peers.
	before := DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, 4<<20))
	putDecodeScratch(make([]byte, 0, 512<<10))
	after := DecodeScratchStatsSnapshot()

	if after.LargePoolEntries != before.LargePoolEntries {
		t.Fatalf("balanced large pool entries changed: before=%d after=%d", before.LargePoolEntries, after.LargePoolEntries)
	}
	if HotPathStatsCompiledIn {
		if got := after.LargePoolDropsTotal - before.LargePoolDropsTotal; got != 2 {
			t.Fatalf("balanced large pool drops delta=%d want 2", got)
		}
		if got := after.LargePoolDroppedBytes - before.LargePoolDroppedBytes; got != uint64((4<<20)+(512<<10)) {
			t.Fatalf("balanced large pool dropped bytes delta=%d want %d", got, (4<<20)+(512<<10))
		}
	}
	assertLargePoolInvariants(t)

	// Now fill large pool with 32 x 512 KiB (hits both entry cap 32 and byte cap 16 MiB).
	drainDecodeScratchPoolsForTest()
	for i := 0; i < largeDecodeScratchPoolEntries; i++ {
		putDecodeScratch(make([]byte, 0, 512<<10))
	}
	assertLargePoolInvariants(t)
	before = DecodeScratchStatsSnapshot()

	// Putting a 2 MiB buffer into empty class 2 must evict exactly 4 x 512 KiB.
	putDecodeScratch(make([]byte, 0, 2<<20))
	after = DecodeScratchStatsSnapshot()
	assertLargePoolInvariants(t)

	largeDecodeScratchPool.mu.Lock()
	c0Len := len(largeDecodeScratchPool.buckets[0])
	c2Len := len(largeDecodeScratchPool.buckets[2])
	largeDecodeScratchPool.mu.Unlock()
	if c0Len != 28 || c2Len != 1 {
		t.Fatalf("after 2MiB eviction got class0=%d class2=%d want 28, 1", c0Len, c2Len)
	}
	if HotPathStatsCompiledIn {
		if got := after.LargePoolDropsTotal - before.LargePoolDropsTotal; got != 4 {
			t.Fatalf("large 2MiB eviction drops delta=%d want 4", got)
		}
		if got := after.LargePoolDroppedBytes - before.LargePoolDroppedBytes; got != uint64(2<<20) {
			t.Fatalf("large 2MiB eviction dropped bytes delta=%d want %d", got, 2<<20)
		}
	}
}

func TestW21DecodeScratch_StopsEvictingDonorAtFairShare(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	// Put 4 classes in small pool:
	// class 0 (8K+32): 170 entries (~1,398,080 B <= 1,398,101 B fair share)
	// class 1 (16K+32): 85 entries (~1,395,360 B <= fair share)
	// class 2 (32K+32): 42 entries (~1,377,600 B <= fair share)
	// class 3 (64K+32): 21 entries (~1,376,928 B <= fair share)
	// class 4 (128K):   11 entries (1,441,792 B > fair share by 43,691 B)
	// class 5 (256K):   empty, then fill remaining headroom with 5x256K (1,310,720 B)
	for i := 0; i < 170; i++ {
		putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[0]))
	}
	for i := 0; i < 85; i++ {
		putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[1]))
	}
	for i := 0; i < 42; i++ {
		putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[2]))
	}
	for i := 0; i < 21; i++ {
		putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[3]))
	}
	for i := 0; i < 11; i++ {
		putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[4]))
	}
	for i := 0; i < 5; i++ {
		putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[5]))
	}
	assertSmallPoolInvariants(t)

	// Total bytes = 8,300,480 (88,128 B headroom). Class 4 is over fair share by
	// only 1 buffer (128K). Putting a 256K buffer into class 5 (already at 5 < 1.33M)
	// needs 174,016 B, which cannot be satisfied without draining class 4 below
	// its fair share (evicting 1x128K leaves class 4 at 1,310,720 <= 1,398,101).
	// It must NOT drain class 4 or any healthy class.
	smallDecodeScratchPool.mu.Lock()
	beforeBytes := smallDecodeScratchPool.bytes
	beforeC4 := len(smallDecodeScratchPool.buckets[4])
	beforeC5 := len(smallDecodeScratchPool.buckets[5])
	smallDecodeScratchPool.mu.Unlock()
	before := DecodeScratchStatsSnapshot()

	putDecodeScratch(make([]byte, 0, smallDecodeScratchClassCaps[5]))

	smallDecodeScratchPool.mu.Lock()
	afterBytes := smallDecodeScratchPool.bytes
	afterC4 := len(smallDecodeScratchPool.buckets[4])
	afterC5 := len(smallDecodeScratchPool.buckets[5])
	smallDecodeScratchPool.mu.Unlock()
	after := DecodeScratchStatsSnapshot()

	if afterBytes != beforeBytes || afterC4 != beforeC4 || afterC5 != beforeC5 {
		t.Fatalf("healthy/barely-over donor drained unnecessarily: bytes %d->%d c4 %d->%d c5 %d->%d",
			beforeBytes, afterBytes, beforeC4, afterC4, beforeC5, afterC5)
	}
	if HotPathStatsCompiledIn {
		if got := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; got != 1 {
			t.Fatalf("drops delta=%d want 1", got)
		}
	}
}

func BenchmarkDecodeScratchPool_CrossClassBurst(b *testing.B) {
	const (
		cap256K = 256 << 10
		cap128K = 128 << 10
		cap64K  = (64 << 10) + zstdDecodeFastSlack
		cap4M   = 4 << 20
		cap1M   = 1 << 20
		cap512K = 512 << 10
	)

	b.Run("SmallSaturated256K_GetPut64KAnd128K", func(b *testing.B) {
		drainDecodeScratchPoolsForTest()
		b.Cleanup(drainDecodeScratchPoolsForTest)
		for i := 0; i < smallDecodeScratchPoolMaxBytes/cap256K; i++ {
			putDecodeScratch(make([]byte, 0, cap256K))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			x := getDecodeScratch(cap64K)
			y := getDecodeScratch(cap128K)
			putDecodeScratch(x)
			putDecodeScratch(y)
		}
	})

	b.Run("LargeSaturated4M_GetPut512KAnd1M", func(b *testing.B) {
		drainDecodeScratchPoolsForTest()
		b.Cleanup(drainDecodeScratchPoolsForTest)
		for i := 0; i < largeDecodeScratchPoolMaxBytes/cap4M; i++ {
			putDecodeScratch(make([]byte, 0, cap4M))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			x := getDecodeScratch(cap512K)
			y := getDecodeScratch(cap1M)
			putDecodeScratch(x)
			putDecodeScratch(y)
		}
	})

	b.Run("ParallelSmallCrossClassBurst", func(b *testing.B) {
		drainDecodeScratchPoolsForTest()
		b.Cleanup(drainDecodeScratchPoolsForTest)
		for i := 0; i < smallDecodeScratchPoolMaxBytes/cap256K; i++ {
			putDecodeScratch(make([]byte, 0, cap256K))
		}
		var next atomic.Int64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := next.Add(1)
			need := cap64K
			switch id % 4 {
			case 0:
				need = cap256K
			case 1:
				need = cap128K
			}
			for pb.Next() {
				buf := getDecodeScratch(need)
				putDecodeScratch(buf)
			}
		})
	})
}
