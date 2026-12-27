package valuelog

import "testing"

func drainSmallDecodeScratchClassForTest(cls int) int {
	smallDecodeScratchPool.mu.Lock()
	bucket := smallDecodeScratchPool.buckets[cls]
	drained := len(bucket)
	for i := range bucket {
		c := cap(bucket[i])
		bucket[i] = nil
		smallDecodeScratchPool.classBytes[cls] -= c
		smallDecodeScratchPool.bytes -= c
		smallDecodeScratchPool.entries--
		noteDecodeScratchSmallPoolTake(c)
	}
	smallDecodeScratchPool.buckets[cls] = bucket[:0]
	smallDecodeScratchPool.classBytes[cls] = 0
	smallDecodeScratchPool.mu.Unlock()
	return drained
}

func drainDecodeScratchPoolsForTest() {
	smallDecodeScratchPool.mu.Lock()
	for cls := range smallDecodeScratchPool.buckets {
		bucket := smallDecodeScratchPool.buckets[cls]
		for i := range bucket {
			c := cap(bucket[i])
			bucket[i] = nil
			noteDecodeScratchSmallPoolTake(c)
		}
		smallDecodeScratchPool.buckets[cls] = bucket[:0]
		smallDecodeScratchPool.classBytes[cls] = 0
	}
	smallDecodeScratchPool.bytes = 0
	smallDecodeScratchPool.entries = 0
	smallDecodeScratchPool.mu.Unlock()

	largeDecodeScratchPool.mu.Lock()
	for cls := range largeDecodeScratchPool.buckets {
		bucket := largeDecodeScratchPool.buckets[cls]
		for i := range bucket {
			c := cap(bucket[i])
			bucket[i] = nil
			noteDecodeScratchLargePoolTake(c)
		}
		largeDecodeScratchPool.buckets[cls] = bucket[:0]
		largeDecodeScratchPool.classBytes[cls] = 0
	}
	largeDecodeScratchPool.bytes = 0
	largeDecodeScratchPool.entries = 0
	largeDecodeScratchPool.mu.Unlock()
}

func TestDecodeScratchPool_ReusesSmallBuffer_NoAllocsAfterWarmup(t *testing.T) {
	minCap := 1024

	buf := getDecodeScratch(minCap)
	if cap(buf) < minCap {
		t.Fatalf("cap(buf)=%d < minCap=%d", cap(buf), minCap)
	}
	putDecodeScratch(buf)

	allocs := testing.AllocsPerRun(1000, func() {
		b := getDecodeScratch(minCap)
		if cap(b) < minCap {
			t.Fatalf("cap(b)=%d < minCap=%d", cap(b), minCap)
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs after warm-up, got %f", allocs)
	}
}

func TestDecodeScratchPool_BoundsSmallRetainedBytes(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	max256K := smallDecodeScratchPoolMaxBytes / maxDecodeScratchKeep
	before := DecodeScratchStatsSnapshot()
	for i := 0; i < max256K+7; i++ {
		putDecodeScratch(make([]byte, 0, maxDecodeScratchKeep))
	}
	after := DecodeScratchStatsSnapshot()

	if got := after.SmallPoolEntries; got != max256K {
		t.Fatalf("small pool entries=%d want %d", got, max256K)
	}
	if HotPathStatsCompiledIn {
		if got := after.SmallPoolRetainedBuffers; got != uint64(max256K) {
			t.Fatalf("small retained buffers=%d want %d", got, max256K)
		}
		wantBytes := uint64(max256K * maxDecodeScratchKeep)
		if got := after.SmallPoolRetainedBytes; got != wantBytes {
			t.Fatalf("small retained bytes=%d want %d", got, wantBytes)
		}
		if got := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; got != 7 {
			t.Fatalf("small pool drops delta=%d want 7", got)
		}
	}

	// Smallest class (8 KiB + 32 B) must admit far more than the old 32-entry
	// cap while still stopping at the 8 MiB byte budget.
	drainDecodeScratchPoolsForTest()
	smallCap := smallDecodeScratchClassCaps[0]
	wantSmall := smallDecodeScratchPoolMaxBytes / smallCap
	if wantSmall > smallDecodeScratchPoolEntries {
		wantSmall = smallDecodeScratchPoolEntries
	}
	before = DecodeScratchStatsSnapshot()
	for i := 0; i < smallDecodeScratchPoolEntries+7; i++ {
		putDecodeScratch(make([]byte, 0, smallCap))
	}
	after = DecodeScratchStatsSnapshot()
	if got := after.SmallPoolEntries; got != wantSmall {
		t.Fatalf("small 8KiB+32B pool entries=%d want %d", got, wantSmall)
	}
	smallDecodeScratchPool.mu.Lock()
	gotBytes := smallDecodeScratchPool.bytes
	smallDecodeScratchPool.mu.Unlock()
	if wantBytes := wantSmall * smallCap; gotBytes != wantBytes {
		t.Fatalf("small 8KiB+32B retained bytes=%d want %d", gotBytes, wantBytes)
	}
	if HotPathStatsCompiledIn {
		wantDrops := uint64(smallDecodeScratchPoolEntries + 7 - wantSmall)
		if got := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; got != wantDrops {
			t.Fatalf("small 8KiB+32B pool drops delta=%d want %d", got, wantDrops)
		}
	}
}

func TestDecodeScratchPool_DropRollsBackRetainedGauge(t *testing.T) {
	if !HotPathStatsCompiledIn {
		t.Skip("requires -tags treedb_hot_path_stats")
	}
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	max256K := smallDecodeScratchPoolMaxBytes / maxDecodeScratchKeep
	for i := 0; i < max256K; i++ {
		putDecodeScratch(make([]byte, 0, maxDecodeScratchKeep))
	}
	before := DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, maxDecodeScratchKeep))
	after := DecodeScratchStatsSnapshot()

	if got := after.SmallPoolRetainedBuffers; got != before.SmallPoolRetainedBuffers {
		t.Fatalf("small retained buffers changed after drop: got %d want %d", got, before.SmallPoolRetainedBuffers)
	}
	if got := after.SmallPoolRetainedBytes; got != before.SmallPoolRetainedBytes {
		t.Fatalf("small retained bytes changed after drop: got %d want %d", got, before.SmallPoolRetainedBytes)
	}
	if got := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; got != 1 {
		t.Fatalf("small pool drops delta=%d want 1", got)
	}

	drainDecodeScratchPoolsForTest()
	largeCap := largeDecodeScratchClassCaps[0]
	maxLarge := largeDecodeScratchPoolMaxBytes / largeCap
	if maxLarge > largeDecodeScratchPoolEntries {
		maxLarge = largeDecodeScratchPoolEntries
	}
	for i := 0; i < maxLarge; i++ {
		putDecodeScratch(make([]byte, 0, largeCap))
	}
	before = DecodeScratchStatsSnapshot()
	if before.LargePoolRetainedBuffers != uint64(maxLarge) {
		t.Fatalf("large pool not saturated before drop check: retained=%d want %d", before.LargePoolRetainedBuffers, maxLarge)
	}
	putDecodeScratch(make([]byte, 0, largeCap))
	after = DecodeScratchStatsSnapshot()

	if got := after.LargePoolRetainedBuffers; got != before.LargePoolRetainedBuffers {
		t.Fatalf("large retained buffers changed after drop: got %d want %d", got, before.LargePoolRetainedBuffers)
	}
	if got := after.LargePoolRetainedBytes; got != before.LargePoolRetainedBytes {
		t.Fatalf("large retained bytes changed after drop: got %d want %d", got, before.LargePoolRetainedBytes)
	}
	if got := after.LargePoolDropsTotal - before.LargePoolDropsTotal; got != 1 {
		t.Fatalf("large pool drops delta=%d want 1", got)
	}
}

func TestDecodeScratchPool_ReusesLargeBuffer(t *testing.T) {
	// Ensure we exercise the large-scratch pool path (>maxDecodeScratchKeep).
	minCap := maxDecodeScratchKeep + (64 << 10) // 320KiB
	if minCap > maxLargeDecodeScratchKeep {
		t.Fatalf("test expects minCap <= maxLargeDecodeScratchKeep")
	}

	buf := getDecodeScratch(minCap)
	if cap(buf) < minCap {
		t.Fatalf("cap(buf)=%d < minCap=%d", cap(buf), minCap)
	}
	putDecodeScratch(buf)

	allocs := testing.AllocsPerRun(1000, func() {
		b := getDecodeScratch(minCap)
		if cap(b) < minCap {
			t.Fatalf("cap(b)=%d < minCap=%d", cap(b), minCap)
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs after warm-up, got %f", allocs)
	}
}

func TestFileDecodeScratch_RetainsParallelSmallBuffers(t *testing.T) {
	f := &File{}
	t.Cleanup(f.dropReadCaches)
	first := make([]byte, 0, 32<<10)
	second := make([]byte, 0, 64<<10)
	f.releaseDecodeScratch(first)
	f.releaseDecodeScratch(second)

	gotA := f.takeDecodeScratch(64 << 10)
	if cap(gotA) < 64<<10 {
		t.Fatalf("first take cap=%d want >=64KiB", cap(gotA))
	}
	gotB := f.takeDecodeScratch(32 << 10)
	if cap(gotB) < 32<<10 {
		t.Fatalf("second take cap=%d want >=32KiB", cap(gotB))
	}
	f.releaseDecodeScratch(gotA)
	f.releaseDecodeScratch(gotB)
}

func TestFileDecodeScratch_BoundsPerFileSmallSpares(t *testing.T) {
	f := &File{}
	t.Cleanup(f.dropReadCaches)
	for i := 0; i < fileDecodeScratchSpareKeep+4; i++ {
		f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	}
	if cap(f.decodeScratch) == 0 {
		t.Fatalf("expected primary decode scratch")
	}
	if got := len(f.decodeScratchSpare); got > fileDecodeScratchSpareKeep {
		t.Fatalf("decodeScratchSpare len=%d want <=%d", got, fileDecodeScratchSpareKeep)
	}
	stats := DecodeScratchStats{}
	f.addDecodeScratchStats(&stats)
	if got := stats.FileRetainedBytes; got > fileDecodeScratchRetainMaxBytes {
		t.Fatalf("file retained bytes=%d want <=%d", got, fileDecodeScratchRetainMaxBytes)
	}
}

func TestFileDecodeScratch_TrimsAfterPrimaryRefill(t *testing.T) {
	t.Cleanup(drainDecodeScratchPoolsForTest)

	f := &File{}
	t.Cleanup(f.dropReadCaches)
	f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	checkedOut := f.takeDecodeScratch(fileDecodeScratchRetainMaxBytes / 2)
	if cap(checkedOut) < fileDecodeScratchRetainMaxBytes/2 {
		t.Fatalf("checkedOut cap=%d want >=%d", cap(checkedOut), fileDecodeScratchRetainMaxBytes/2)
	}
	if cap(f.decodeScratch) != 0 {
		t.Fatalf("expected empty primary after take, got cap=%d", cap(f.decodeScratch))
	}
	if got := len(f.decodeScratchSpare); got == 0 {
		t.Fatalf("expected retained spare after primary take")
	}

	f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))

	stats := DecodeScratchStats{}
	f.addDecodeScratchStats(&stats)
	if got := stats.FileRetainedBytes; got > fileDecodeScratchRetainMaxBytes {
		t.Fatalf("file retained bytes=%d want <=%d", got, fileDecodeScratchRetainMaxBytes)
	}
}

func TestFileDecodeScratch_BoundsGlobalRetentionAcrossManyFiles(t *testing.T) {
	t.Cleanup(drainDecodeScratchPoolsForTest)
	beforeGlobal := fileDecodeScratchGlobalBytes.Load()

	const numFiles = 128 // 128 * 128 KiB = 16 MiB > 8 MiB global cap
	files := make([]*File, numFiles)
	for i := range files {
		files[i] = &File{}
		files[i].releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))
	}
	t.Cleanup(func() {
		for _, f := range files {
			f.dropReadCaches()
		}
	})

	var stats DecodeScratchStats
	for _, f := range files {
		f.addDecodeScratchStats(&stats)
	}
	if stats.FileRetainedBytes == 0 {
		t.Fatal("expected some files to retain decode scratch within global cap")
	}
	if stats.FileRetainedBytes > fileDecodeScratchGlobalMaxBytes {
		t.Fatalf("total retained bytes across %d files=%d want <=%d", numFiles, stats.FileRetainedBytes, fileDecodeScratchGlobalMaxBytes)
	}
	if got := fileDecodeScratchGlobalBytes.Load(); got > fileDecodeScratchGlobalMaxBytes {
		t.Fatalf("fileDecodeScratchGlobalBytes=%d want <=%d", got, fileDecodeScratchGlobalMaxBytes)
	}

	// Dropping read caches releases all per-file reservations cleanly.
	for _, f := range files {
		f.dropReadCaches()
	}
	if got := fileDecodeScratchGlobalBytes.Load(); got != beforeGlobal {
		t.Fatalf("fileDecodeScratchGlobalBytes after dropReadCaches=%d want %d", got, beforeGlobal)
	}

	// Closed or zombie files must not retain scratch or consume global budget.
	closedFile := &File{}
	closedFile.closed.Store(true)
	closedFile.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))
	zombieFile := &File{}
	zombieFile.IsZombie.Store(true)
	zombieFile.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))
	if got := fileDecodeScratchGlobalBytes.Load(); got != beforeGlobal {
		t.Fatalf("closed/zombie files leaked global budget: got=%d want=%d", got, beforeGlobal)
	}

	// Net-delta replacement: with only 64 KiB of global headroom remaining,
	// a file already holding a 64 KiB primary must still be allowed to replace
	// it with a 128 KiB buffer (charging only the +64 KiB net increase).
	target := &File{}
	t.Cleanup(target.dropReadCaches)
	target.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	fillerCount := int((fileDecodeScratchGlobalMaxBytes - beforeGlobal - fileDecodeScratchRetainMaxBytes) / fileDecodeScratchRetainMaxBytes)
	fillers := make([]*File, 0, fillerCount)
	for i := 0; i < fillerCount; i++ {
		ff := &File{}
		ff.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))
		fillers = append(fillers, ff)
	}
	t.Cleanup(func() {
		for _, ff := range fillers {
			ff.dropReadCaches()
		}
	})
	// Headroom is now exactly 64 KiB; target holds 64 KiB primary + 64 KiB spare?
	// No, target holds only 64 KiB primary, so replacing with 128 KiB trims the
	// displaced 64 KiB spare and grows retained bytes by exactly +64 KiB.
	target.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))
	if got := cap(target.decodeScratch); got != fileDecodeScratchRetainMaxBytes {
		t.Fatalf("net-delta replacement cap=%d want %d (global=%d/%d)",
			got, fileDecodeScratchRetainMaxBytes, fileDecodeScratchGlobalBytes.Load(), fileDecodeScratchGlobalMaxBytes)
	}
	if got := fileDecodeScratchGlobalBytes.Load(); got > fileDecodeScratchGlobalMaxBytes {
		t.Fatalf("net-delta replacement exceeded global cap: got=%d want<=%d", got, fileDecodeScratchGlobalMaxBytes)
	}
	target.dropReadCaches()
	for _, ff := range fillers {
		ff.dropReadCaches()
	}
	if got := fileDecodeScratchGlobalBytes.Load(); got != beforeGlobal {
		t.Fatalf("global bytes after net-delta cleanup=%d want %d", got, beforeGlobal)
	}
}

func TestFileDecodeScratch_ReusesLargeBuffer(t *testing.T) {
	minCap := maxDecodeScratchKeep + (64 << 10) // 320KiB
	if minCap > maxLargeDecodeScratchKeep {
		t.Fatalf("test expects minCap <= maxLargeDecodeScratchKeep")
	}

	f := &File{}
	t.Cleanup(f.dropReadCaches)
	buf := f.takeDecodeScratch(minCap)
	if cap(buf) < minCap {
		t.Fatalf("cap(buf)=%d < minCap=%d", cap(buf), minCap)
	}
	f.releaseDecodeScratch(buf)

	allocs := testing.AllocsPerRun(1000, func() {
		b := f.takeDecodeScratch(minCap)
		if cap(b) < minCap {
			t.Fatalf("cap(b)=%d < minCap=%d", cap(b), minCap)
		}
		f.releaseDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs after warm-up, got %f", allocs)
	}
}

func TestDecodeScratchPool_MixedGroupedFrameSizesZeroAllocsAfterWarmup(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	warmSizes := []int{
		12 << 10,
		48 << 10,
		180 << 10,
		240 << 10,
		380 << 10,
	}

	// Warm up one buffer per requested size.
	held := make([][]byte, len(warmSizes))
	for i, sz := range warmSizes {
		b := getDecodeScratch(sz)
		if cap(b) < sz {
			t.Fatalf("warmup cap(b)=%d < minCap=%d", cap(b), sz)
		}
		held[i] = b
	}
	for i, b := range held {
		putDecodeScratch(b)
		held[i] = nil
	}

	// Step requested capacities upward within each power-of-2 class across runs
	// (12->15 KiB, 48->63 KiB, 180->252 KiB, 240->255 KiB, 380->508 KiB) while
	// keeping all 5 classes concurrently in flight and alternating order.
	iter := 0
	allocs := testing.AllocsPerRun(16, func() {
		iter++
		step := iter
		sizes := [5]int{
			(12 << 10) + (step * 192),
			(48 << 10) + (step * 768),
			(180 << 10) + (step * 4096),
			(240 << 10) + (step * 896),
			(380 << 10) + (step * 7168),
		}
		for j := 0; j < len(sizes); j++ {
			idx := j
			if iter&1 == 1 {
				idx = len(sizes) - 1 - j
			}
			sz := sizes[idx]
			b := getDecodeScratch(sz)
			if cap(b) < sz {
				t.Fatalf("cap(b)=%d < minCap=%d", cap(b), sz)
			}
			held[j] = b
		}
		for j, b := range held {
			putDecodeScratch(b)
			held[j] = nil
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs across mixed grouped frame sizes after warm-up, got %f", allocs)
	}
}

func BenchmarkDecodeScratch_MixedGroupedFrameSizes(b *testing.B) {
	drainDecodeScratchPoolsForTest()
	b.Cleanup(drainDecodeScratchPoolsForTest)

	baseSizes := []int{
		12 << 10,
		48 << 10,
		180 << 10,
		240 << 10,
		380 << 10,
	}
	held := make([][]byte, len(baseSizes))
	for i, sz := range baseSizes {
		held[i] = getDecodeScratch(sz)
	}
	for i, buf := range held {
		putDecodeScratch(buf)
		held[i] = nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		jitter := (i * 131) & 1023
		for j := 0; j < len(baseSizes); j++ {
			idx := j
			if i&1 == 1 {
				idx = len(baseSizes) - 1 - j
			}
			held[j] = getDecodeScratch(baseSizes[idx] + jitter)
		}
		for j, buf := range held {
			putDecodeScratch(buf)
			held[j] = nil
		}
	}
}

func TestDecodeScratchPool_RoundUpCapAndTotalEntryBound(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	cases := [][2]int{
		{0, 0},
		{1, (8 << 10) + zstdDecodeFastSlack},
		{8 << 10, (8 << 10) + zstdDecodeFastSlack},
		{(8 << 10) + zstdDecodeFastSlack, (8 << 10) + zstdDecodeFastSlack},
		{(8 << 10) + zstdDecodeFastSlack + 1, (16 << 10) + zstdDecodeFastSlack},
		{32 << 10, (32 << 10) + zstdDecodeFastSlack},
		{(32 << 10) + zstdDecodeFastSlack, (32 << 10) + zstdDecodeFastSlack},
		{(32 << 10) + zstdDecodeFastSlack + 1, (64 << 10) + zstdDecodeFastSlack},
		{64 << 10, (64 << 10) + zstdDecodeFastSlack},
		{(64 << 10) + zstdDecodeFastSlack, (64 << 10) + zstdDecodeFastSlack},
		{(64 << 10) + zstdDecodeFastSlack + 1, 128 << 10},
		{180 << 10, 256 << 10},
		{256 << 10, 256 << 10},
		{(256 << 10) + 1, 512 << 10},
		{380 << 10, 512 << 10},
		{(512 << 10) + 1, 1 << 20},
		{(1 << 20) + 1, 2 << 20},
		{(2 << 20) + 1, 4 << 20},
		{(4 << 20) + 123, (4 << 20) + 123},
	}
	for _, tc := range cases {
		if got := roundUpDecodeScratchCap(tc[0]); got != tc[1] {
			t.Fatalf("roundUpDecodeScratchCap(%d)=%d want %d", tc[0], got, tc[1])
		}
	}

	// Fill across all 6 small classes and confirm retained entries and bytes
	// stay strictly within the byte-budgeted freelist caps.
	for i := 0; i < smallDecodeScratchPoolEntries+24; i++ {
		c := smallDecodeScratchClassCaps[i%len(smallDecodeScratchClassCaps)]
		putDecodeScratch(make([]byte, 0, c))
	}
	snap := DecodeScratchStatsSnapshot()
	smallDecodeScratchPool.mu.Lock()
	smallBytes := smallDecodeScratchPool.bytes
	smallDecodeScratchPool.mu.Unlock()
	if snap.SmallPoolEntries > smallDecodeScratchPoolEntries || snap.SmallPoolEntries <= 32 {
		t.Fatalf("small pool entries=%d want in (32, %d]", snap.SmallPoolEntries, smallDecodeScratchPoolEntries)
	}
	if smallBytes > smallDecodeScratchPoolMaxBytes {
		t.Fatalf("small pool bytes=%d want <= %d", smallBytes, smallDecodeScratchPoolMaxBytes)
	}
	if HotPathStatsCompiledIn {
		if snap.SmallPoolRetainedBytes != uint64(smallBytes) {
			t.Fatalf("small retained bytes gauge=%d want %d", snap.SmallPoolRetainedBytes, smallBytes)
		}
		if snap.SmallPoolRetainedBuffers != uint64(snap.SmallPoolEntries) {
			t.Fatalf("small retained buffers gauge=%d want %d", snap.SmallPoolRetainedBuffers, snap.SmallPoolEntries)
		}
	}

	// Fill across all 4 large classes and confirm retained entries and bytes
	// stay strictly within the byte-budgeted freelist caps.
	for i := 0; i < largeDecodeScratchPoolEntries+8; i++ {
		c := largeDecodeScratchClassCaps[i%len(largeDecodeScratchClassCaps)]
		putDecodeScratch(make([]byte, 0, c))
	}
	snap = DecodeScratchStatsSnapshot()
	largeDecodeScratchPool.mu.Lock()
	largeBytes := largeDecodeScratchPool.bytes
	largeDecodeScratchPool.mu.Unlock()
	if snap.LargePoolEntries > largeDecodeScratchPoolEntries || snap.LargePoolEntries <= 4 {
		t.Fatalf("large pool entries=%d want in (4, %d]", snap.LargePoolEntries, largeDecodeScratchPoolEntries)
	}
	if largeBytes > largeDecodeScratchPoolMaxBytes {
		t.Fatalf("large pool bytes=%d want <= %d", largeBytes, largeDecodeScratchPoolMaxBytes)
	}
	if HotPathStatsCompiledIn {
		if snap.LargePoolRetainedBytes != uint64(largeBytes) {
			t.Fatalf("large retained bytes gauge=%d want %d", snap.LargePoolRetainedBytes, largeBytes)
		}
		if snap.LargePoolRetainedBuffers != uint64(snap.LargePoolEntries) {
			t.Fatalf("large retained buffers gauge=%d want %d", snap.LargePoolRetainedBuffers, snap.LargePoolEntries)
		}
	}
}

func TestFileDecodeScratch_TryReleaseFallsBackToPoolWhenContended(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	f := &File{}
	f.scratchMu.Lock()
	defer f.scratchMu.Unlock()

	buf := make([]byte, 0, 64<<10)
	f.tryReleaseDecodeScratch(buf)

	snap := DecodeScratchStatsSnapshot()
	if snap.SmallPoolEntries != 1 {
		t.Fatalf("expected contended tryReleaseDecodeScratch to return buffer to global pool, got SmallPoolEntries=%d", snap.SmallPoolEntries)
	}
}

func TestDecodeScratchPool_HeadroomAndDropAtByteBudget(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	// 1. Small pool: filling 32 x 8 KiB+32B (the old global cap) leaves ample
	// headroom for 180 KiB (256 KiB class) with 0 allocs/op after warm-up.
	smallCap := smallDecodeScratchClassCaps[0]
	for i := 0; i < 32; i++ {
		putDecodeScratch(make([]byte, 0, smallCap))
	}
	warmSmall := getDecodeScratch(180 << 10)
	if cap(warmSmall) != 256<<10 {
		t.Fatalf("warmSmall cap=%d want %d", cap(warmSmall), 256<<10)
	}
	putDecodeScratch(warmSmall)

	snap := DecodeScratchStatsSnapshot()
	if snap.SmallPoolEntries != 33 {
		t.Fatalf("small pool entries=%d want 33", snap.SmallPoolEntries)
	}
	if HotPathStatsCompiledIn {
		wantBytes := uint64(32*smallCap + (256 << 10))
		if snap.SmallPoolRetainedBytes != wantBytes {
			t.Fatalf("small retained bytes=%d want %d", snap.SmallPoolRetainedBytes, wantBytes)
		}
	}

	allocs := testing.AllocsPerRun(200, func() {
		b := getDecodeScratch(180 << 10)
		if cap(b) < 180<<10 {
			t.Fatalf("cap(b)=%d < 180KiB", cap(b))
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("small pool with 32x 8KiB buffers: expected 0 allocs for 180KiB, got %f", allocs)
	}

	// Once the full 8 MiB small budget is saturated by class 0, putting a
	// 256 KiB buffer into empty class 5 evicts the minimum needed entries from
	// class 0 (32 x 8224 B) while staying strictly within the 8 MiB ceiling.
	drainDecodeScratchPoolsForTest()
	fullSmall := smallDecodeScratchPoolMaxBytes / smallCap
	for i := 0; i < fullSmall; i++ {
		putDecodeScratch(make([]byte, 0, smallCap))
	}
	before := DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, 256<<10))
	after := DecodeScratchStatsSnapshot()
	smallDecodeScratchPool.mu.Lock()
	gotSmallBytes := smallDecodeScratchPool.bytes
	gotSmallC5 := len(smallDecodeScratchPool.buckets[5])
	smallDecodeScratchPool.mu.Unlock()
	if gotSmallC5 != 1 {
		t.Fatalf("expected empty 256KiB class to be retained via cross-class eviction, got len=%d", gotSmallC5)
	}
	if after.SmallPoolEntries != before.SmallPoolEntries-31 {
		t.Fatalf("small pool entries after cross-class eviction=%d want %d", after.SmallPoolEntries, before.SmallPoolEntries-31)
	}
	if gotSmallBytes > smallDecodeScratchPoolMaxBytes {
		t.Fatalf("small pool bytes=%d exceeded max %d", gotSmallBytes, smallDecodeScratchPoolMaxBytes)
	}
	if HotPathStatsCompiledIn && after.SmallPoolDropsTotal-before.SmallPoolDropsTotal != 32 {
		t.Fatalf("expected 32 evicted drops on saturated small pool, got %d", after.SmallPoolDropsTotal-before.SmallPoolDropsTotal)
	}

	// 2. Large pool: filling 4 x 512 KiB (the old global cap) leaves ample
	// headroom for 2 MiB with 0 allocs/op after warm-up.
	drainDecodeScratchPoolsForTest()
	largeBaseCap := largeDecodeScratchClassCaps[0]
	for i := 0; i < 4; i++ {
		putDecodeScratch(make([]byte, 0, largeBaseCap))
	}
	warmLarge := getDecodeScratch(2 << 20)
	if cap(warmLarge) != 2<<20 {
		t.Fatalf("warmLarge cap=%d want %d", cap(warmLarge), 2<<20)
	}
	putDecodeScratch(warmLarge)

	snap = DecodeScratchStatsSnapshot()
	if snap.LargePoolEntries != 5 {
		t.Fatalf("large pool entries=%d want 5", snap.LargePoolEntries)
	}
	if HotPathStatsCompiledIn {
		wantBytes := uint64(4*largeBaseCap + (2 << 20))
		if snap.LargePoolRetainedBytes != wantBytes {
			t.Fatalf("large retained bytes=%d want %d", snap.LargePoolRetainedBytes, wantBytes)
		}
	}

	allocs = testing.AllocsPerRun(200, func() {
		b := getDecodeScratch(2 << 20)
		if cap(b) < 2<<20 {
			t.Fatalf("cap(b)=%d < 2MiB", cap(b))
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("large pool with 4x 512KiB buffers: expected 0 allocs for 2MiB, got %f", allocs)
	}

	// Once the full 16 MiB large budget is saturated by class 0, putting a
	// 2 MiB buffer into empty class 2 evicts the minimum needed entries from
	// class 0 (4 x 512 KiB) while staying strictly within the 16 MiB ceiling.
	drainDecodeScratchPoolsForTest()
	fullLarge := largeDecodeScratchPoolMaxBytes / largeBaseCap
	for i := 0; i < fullLarge; i++ {
		putDecodeScratch(make([]byte, 0, largeBaseCap))
	}
	before = DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, 2<<20))
	after = DecodeScratchStatsSnapshot()
	largeDecodeScratchPool.mu.Lock()
	gotLargeBytes := largeDecodeScratchPool.bytes
	gotLargeC2 := len(largeDecodeScratchPool.buckets[2])
	largeDecodeScratchPool.mu.Unlock()
	if gotLargeC2 != 1 {
		t.Fatalf("expected empty 2MiB class to be retained via cross-class eviction, got len=%d", gotLargeC2)
	}
	if after.LargePoolEntries != before.LargePoolEntries-3 {
		t.Fatalf("large pool entries after cross-class eviction=%d want %d", after.LargePoolEntries, before.LargePoolEntries-3)
	}
	if gotLargeBytes > largeDecodeScratchPoolMaxBytes {
		t.Fatalf("large pool bytes=%d exceeded max %d", gotLargeBytes, largeDecodeScratchPoolMaxBytes)
	}
	if HotPathStatsCompiledIn && after.LargePoolDropsTotal-before.LargePoolDropsTotal != 4 {
		t.Fatalf("expected 4 evicted drops on saturated large pool, got %d", after.LargePoolDropsTotal-before.LargePoolDropsTotal)
	}
}

func TestDecodeScratchPool_PowerOfTwoZSTDAndCodecAwareCaps(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	const raw32K = 32 << 10
	zstdBlockFrame := FrameHeader{Flags: FrameFlagCompressed, Reserved: byte(BlockCodecZSTD)}
	zstdSplitFrame := FrameHeader{Flags: FrameFlagCompressed, Reserved: byte(BlockCodecZSTDByteSplit4)}
	zstdDictFrame := FrameHeader{Flags: FrameFlagCompressed, DictID: 42}
	zstdNoDictFrame := FrameHeader{Flags: FrameFlagCompressed}
	lz4DictFrame := FrameHeader{Flags: FrameFlagCompressed, DictID: 42, Reserved: byte(BlockCodecLZ4)}
	minlzFrame := FrameHeader{Flags: FrameFlagCompressed, Reserved: byte(BlockCodecMinLZ)}
	lz4Frame := FrameHeader{Flags: FrameFlagCompressed, Reserved: byte(BlockCodecLZ4)}
	snappyFrame := FrameHeader{Flags: FrameFlagCompressed, Reserved: byte(BlockCodecSnappy)}
	rawFrame := FrameHeader{Flags: 0}
	encRawFrame := FrameHeader{Flags: FrameFlagEncrypted}

	for _, f := range []FrameHeader{zstdBlockFrame, zstdSplitFrame, zstdDictFrame, zstdNoDictFrame} {
		if got := decodeDstCapForFrame(f, raw32K); got != raw32K+zstdDecodeFastSlack {
			t.Fatalf("ZSTD frame %+v decodeDstCapForFrame=%d want %d", f, got, raw32K+zstdDecodeFastSlack)
		}
		if got := decodeScratchCapForFrame(f, raw32K); got != raw32K+zstdDecodeFastSlack {
			t.Fatalf("ZSTD frame %+v decodeScratchCapForFrame=%d want %d", f, got, raw32K+zstdDecodeFastSlack)
		}
	}
	for _, f := range []FrameHeader{lz4DictFrame, minlzFrame, lz4Frame, snappyFrame, rawFrame, encRawFrame} {
		if got := decodeDstCapForFrame(f, raw32K); got != raw32K {
			t.Fatalf("non-ZSTD frame %+v decodeDstCapForFrame=%d want %d", f, got, raw32K)
		}
		if got := decodeScratchCapForFrame(f, raw32K); got != raw32K {
			t.Fatalf("non-ZSTD frame %+v decodeScratchCapForFrame=%d want %d", f, got, raw32K)
		}
	}

	// Exact power-of-two ZSTD frames (8 KiB, 16 KiB, 32 KiB = K=32*1024B, 64 KiB)
	// must stay in their matching class instead of doubling into the next class.
	for cls, base := range []int{8 << 10, 16 << 10, 32 << 10, 64 << 10} {
		need := decodeScratchCapForFrame(zstdBlockFrame, uint32(base))
		gotCls, gotCap := smallDecodeScratchClassForGet(need)
		wantCap := base + zstdDecodeFastSlack
		if gotCls != cls || gotCap != wantCap {
			t.Fatalf("base=%d need=%d got=(cls=%d cap=%d) want=(cls=%d cap=%d)", base, need, gotCls, gotCap, cls, wantCap)
		}
		buf := getDecodeScratch(need)
		if cap(buf) != wantCap {
			t.Fatalf("getDecodeScratch(%d) cap=%d want %d", need, cap(buf), wantCap)
		}
		putDecodeScratch(buf)
	}

	// Returning exact power-of-two buffers (without +32B slack) must NEVER cause
	// SmallPoolTooSmallTotal misses on subsequent +32B ZSTD gets.
	before := DecodeScratchStatsSnapshot()
	for _, c := range []int{8 << 10, 16 << 10, 32 << 10, 64 << 10} {
		putDecodeScratch(make([]byte, 0, c))
	}
	for _, base := range []int{8 << 10, 16 << 10, 32 << 10, 64 << 10} {
		need := base + zstdDecodeFastSlack
		b := getDecodeScratch(need)
		if cap(b) < need {
			t.Fatalf("getDecodeScratch(%d) cap=%d < need", need, cap(b))
		}
		putDecodeScratch(b)
	}
	after := DecodeScratchStatsSnapshot()
	if HotPathStatsCompiledIn {
		if delta := after.SmallPoolTooSmallTotal - before.SmallPoolTooSmallTotal; delta != 0 {
			t.Fatalf("SmallPoolTooSmallTotal delta=%d want 0", delta)
		}
	}
}
