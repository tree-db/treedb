package valuelog

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
)

func TestW27_PeerEvictionReturnsScratchToProcessPoolNotVictimStash(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	defer drainDecodeScratchPoolsForTest()

	dir := t.TempDir()
	id1, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := EncodeFileID(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range []struct {
		id   uint32
		name string
	}{
		{id1, "value-l0-000001.log"},
		{id2, "value-l0-000002.log"},
	} {
		w, err := NewWriter(filepath.Join(dir, spec.name), spec.id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.AppendFrame(0, nil, []Record{{RID: 1, Value: bytes.Repeat([]byte{'x'}, 64)}}); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()

	const frameBytes = 16 << 10
	raw1 := getDecodeScratch(frameBytes)[:frameBytes]
	raw2 := getDecodeScratch(frameBytes)[:frameBytes]
	chargePerFrame := int64(groupedFrameRawChargeBytes(raw1, true))
	m.SetGroupedFrameCacheEntries(64)
	m.SetGroupedFrameCacheMaxBytes(2 * chargePerFrame)

	f1 := m.files[id1]
	f2 := m.files[id2]
	offsets := groupedCacheOffsets(frameBytes)

	// Populate f1 with 2 pooled decode scratch frames to fill the shared budget.
	ptr1 := &raw1[0]
	ptr2 := &raw2[0]
	if !f1.groupedFrameCacheStore(100, true, 1, offsets, raw1, true) {
		t.Fatal("f1 store 100 failed")
	}
	if !f1.groupedFrameCacheStore(200, true, 1, offsets, raw2, true) {
		t.Fatal("f1 store 200 failed")
	}
	// Ensure f1's per-file scratch stash is empty before peer eviction.
	f1.scratchMu.Lock()
	f1.dropDecodeScratchLocked()
	f1.scratchMu.Unlock()

	// Warm f2's candidate key (touch #1 via store miss initializes sketch + records
	// 1st obs, touch #2 via readTo miss increments estimate to 2).
	cand := getDecodeScratch(frameBytes)[:frameBytes]
	if f2.groupedFrameCacheStore(300, true, 1, offsets, cand, true) {
		t.Fatal("expected 1-hit cold f2 store not to peer-evict f1")
	}
	_, _, _, _ = f2.groupedFrameCacheReadTo(300, true, 1, &offsets, frameBytes, 0, nil)
	if !f2.groupedFrameCacheStore(300, true, 1, offsets, cand, true) {
		t.Fatal("expected 2-hit warm f2 store to peer-evict f1")
	}

	// Victim f1's per-file decodeScratch stash must remain empty (no victim hoarding).
	f1.scratchMu.Lock()
	victimStashLen, _ := f1.decodeScratchRetainedLocked()
	f1.scratchMu.Unlock()
	if victimStashLen != 0 {
		t.Fatalf("victim f1 hoarded %d scratch buffers in per-file stash, want 0", victimStashLen)
	}

	// Process-wide scratch pool must immediately return the peer-evicted buffer
	// with zero new allocations.
	reused := getDecodeScratch(frameBytes)[:frameBytes]
	defer putDecodeScratch(reused)
	if &reused[0] != ptr1 && &reused[0] != ptr2 {
		t.Fatalf("getDecodeScratch did not reuse peer-evicted buffer from process pool")
	}
}

func TestW27_ColdScanUnderFullSharedBudgetAvoidsShardAllocsAndAdmitsOnSecondTouch(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	defer drainDecodeScratchPoolsForTest()

	dir := t.TempDir()
	const (
		numColdFiles = 4
		frameBytes   = 16 << 10
	)
	hotID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	coldIDs := make([]uint32, numColdFiles)
	for i := range coldIDs {
		id, err := EncodeFileID(0, uint32(i+2))
		if err != nil {
			t.Fatal(err)
		}
		coldIDs[i] = id
	}
	allIDs := append([]uint32{hotID}, coldIDs...)
	for idx, id := range allIDs {
		w, err := NewWriter(filepath.Join(dir, fmt.Sprintf("value-l0-%06d.log", idx+1)), id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.AppendFrame(0, nil, []Record{{RID: 1, Value: bytes.Repeat([]byte{'a'}, 64)}}); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()

	// Shared budget fits exactly 4 hot pooled frames.
	probeRaw := getDecodeScratch(frameBytes)[:frameBytes]
	chargePerFrame := int64(groupedFrameRawChargeBytes(probeRaw, true))
	putDecodeScratch(probeRaw)
	m.SetGroupedFrameCacheEntries(64)
	m.SetGroupedFrameCacheMaxBytes(4 * chargePerFrame)

	hotFile := m.files[hotID]
	offsets := groupedCacheOffsets(frameBytes)
	for i := 0; i < 4; i++ {
		raw := getDecodeScratch(frameBytes)[:frameBytes]
		raw[0] = byte('H' + i)
		if !hotFile.groupedFrameCacheStore(int64(100+i*100), true, 1, offsets, raw, true) {
			t.Fatalf("hotFile store %d failed", i)
		}
	}

	// 1-pass cold scan across 4 brand-new files (unallocated shards, sketch == nil):
	// must NOT allocate any cold shards, must NOT evict hotFile's 4 warm frames,
	// must record SkippedAdmission, and must immediately return decodeScratch for reuse.
	for _, cid := range coldIDs {
		cf := m.files[cid]
		for j := 0; j < 16; j++ {
			start := int64(1000 + j*100)
			_, _, _, _ = cf.groupedFrameCacheReadTo(start, true, 1, &offsets, frameBytes, 0, nil)
			raw := cf.takeDecodeScratch(frameBytes)[:frameBytes]
			stored := cf.groupedFrameCacheStore(start, true, 1, offsets, raw, true)
			if stored {
				t.Fatalf("cold file %d start=%d unexpectedly admitted on 1st touch under full peer budget", cid, start)
			}
			cf.releaseDecodeScratch(raw)
		}
		st := cf.groupedFrameCacheDetailedStats()
		if st.AllocatedShards != 0 {
			t.Fatalf("cold file %d allocated %d shards on 1-pass cold scan, want 0", cid, st.AllocatedShards)
		}
		if st.Entries != 0 {
			t.Fatalf("cold file %d cached %d entries on 1-pass cold scan, want 0", cid, st.Entries)
		}
		if st.SkippedAdmission != 16 {
			t.Fatalf("cold file %d SkippedAdmission=%d want 16", cid, st.SkippedAdmission)
		}
	}

	// Hot peer must still hold all 4 frames untouched.
	if hotSt := hotFile.groupedFrameCacheDetailedStats(); hotSt.Entries != 4 || hotSt.RetainedBytes != uint64(4*chargePerFrame) {
		t.Fatalf("hot peer frames were evicted by cold scan: %+v", hotSt)
	}

	// Brand-new file hot key: touch #1 initializes sketch & records 1st observation
	// (no shard alloc, no peer eviction), touch #2 admits cleanly with zero starvation!
	freshFile := m.files[coldIDs[0]]
	const hotKeyStart = int64(99999)
	// First touch (simulate read miss + store):
	_, _, _, _ = freshFile.groupedFrameCacheReadTo(hotKeyStart, true, 1, &offsets, frameBytes, 0, nil)
	rawFirst := freshFile.takeDecodeScratch(frameBytes)[:frameBytes]
	if freshFile.groupedFrameCacheStore(hotKeyStart, true, 1, offsets, rawFirst, true) {
		t.Fatal("hotKeyStart admitted on 1st touch, want 2nd touch")
	}
	freshFile.releaseDecodeScratch(rawFirst)

	// Second touch (read miss increments estimate to 2 -> store admits via peer eviction):
	_, _, _, _ = freshFile.groupedFrameCacheReadTo(hotKeyStart, true, 1, &offsets, frameBytes, 0, nil)
	rawSecond := freshFile.takeDecodeScratch(frameBytes)[:frameBytes]
	if !freshFile.groupedFrameCacheStore(hotKeyStart, true, 1, offsets, rawSecond, true) {
		freshFile.releaseDecodeScratch(rawSecond)
		t.Fatal("hotKeyStart starved on 2nd touch under saturated peer budget")
	}
	if st := freshFile.groupedFrameCacheDetailedStats(); st.Entries != 1 {
		t.Fatalf("freshFile Entries=%d want 1 after 2nd touch admission", st.Entries)
	}
}

func TestW27_ScanWindowFallbackDoesNotBypassPeerEvictionGate(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	defer drainDecodeScratchPoolsForTest()

	dir := t.TempDir()
	idA, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	idB, err := EncodeFileID(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range []struct {
		id   uint32
		name string
	}{
		{idA, "value-l0-000001.log"},
		{idB, "value-l0-000002.log"},
	} {
		w, err := NewWriter(filepath.Join(dir, spec.name), spec.id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.AppendFrame(0, nil, []Record{{RID: 1, Value: bytes.Repeat([]byte{'x'}, 64)}}); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()

	const frameBytes = 16 << 10
	probeRaw := getDecodeScratch(frameBytes)[:frameBytes]
	chargePerFrame := int64(groupedFrameRawChargeBytes(probeRaw, true))
	putDecodeScratch(probeRaw)

	// Shared budget fits exactly 2 hot frames on fileA.
	m.SetGroupedFrameCacheEntries(64)
	m.SetGroupedFrameCacheMaxBytes(2 * chargePerFrame)

	fileA := m.files[idA]
	fileB := m.files[idB]
	offsetsK2 := groupedCacheOffsets(frameBytes/2, frameBytes/2)

	// Populate fileA with 2 hot frames filling 100% of shared budget.
	for i := 0; i < 2; i++ {
		raw := getDecodeScratch(frameBytes)[:frameBytes]
		raw[0] = byte('A' + i)
		if !fileA.groupedFrameCacheStore(int64(100+i*100), true, 2, offsetsK2, raw, true) {
			t.Fatalf("fileA store %d failed", i)
		}
	}

	// Ensure fileB has an initialized cache with active scan window (windowCap > 0
	// and scanModeBudget > 0 so shouldAdmitScanWindow would accept 1st-touch k>1).
	cacheB := fileB.ensureGroupedFrameCache()
	if cacheB == nil || cacheB.windowCap == 0 {
		t.Fatalf("expected fileB scan window active, cache=%v", cacheB)
	}
	cacheB.scanModeBudget.Store(8)

	// (a) First-touch k>1 cold frame on fileB must NOT evict fileA's hot frames
	// via scan-window fallback under a full shared budget.
	coldRaw := getDecodeScratch(frameBytes)[:frameBytes]
	if fileB.groupedFrameCacheStore(500, true, 2, offsetsK2, coldRaw, true) {
		t.Fatal("first-touch k>1 cold frame unexpectedly evicted fileA via scan window")
	}
	putDecodeScratch(coldRaw)
	if stA := fileA.groupedFrameCacheDetailedStats(); stA.Entries != 2 || stA.RetainedBytes != uint64(2*chargePerFrame) {
		t.Fatalf("fileA hot frames evicted by fileB 1st-touch k>1 scan: %+v", stA)
	}
	if stB := fileB.groupedFrameCacheDetailedStats(); stB.Entries != 0 || stB.AllocatedShards != 0 {
		t.Fatalf("fileB should not have cached or allocated shard on 1st touch: %+v", stB)
	}

	// (b) Second touch on the same k>1 frame raises TinyLFU estimate to >= 2 and
	// admits cleanly via peer eviction.
	_, _, _, _ = fileB.groupedFrameCacheReadTo(500, true, 2, &offsetsK2, frameBytes, 0, nil)
	warmRaw := getDecodeScratch(frameBytes)[:frameBytes]
	if !fileB.groupedFrameCacheStore(500, true, 2, offsetsK2, warmRaw, true) {
		putDecodeScratch(warmRaw)
		t.Fatal("expected 2nd-touch k>1 frame on fileB to be admitted")
	}
	if stB := fileB.groupedFrameCacheDetailedStats(); stB.Entries != 1 {
		t.Fatalf("fileB Entries=%d want 1 after 2nd touch", stB.Entries)
	}

	// (c) When free shared budget headroom exists, a first-touch k>1 frame
	// rejected from a hot main shard can still enter the scan window cleanly.
	m.SetGroupedFrameCacheMaxBytes(6 * chargePerFrame)
	// Recreate hot entries in fileB's shard and confirm direct scan-window admission
	// with allowPeerEvict=false succeeds when budget headroom is available.
	cacheB = fileB.groupedFrameCache.Load()
	if cacheB == nil {
		_, _, _, _ = fileB.groupedFrameCacheReadTo(900, true, 2, &offsetsK2, frameBytes, 0, nil)
		cacheB = fileB.groupedFrameCache.Load()
	}
	cacheB.scanModeBudget.Store(4)
	winRaw := getDecodeScratch(frameBytes)[:frameBytes]
	if !cacheB.storeScanWindowWithPinMode(900, true, frameBytes, 2, offsetsK2, winRaw, true, false, COWRecordShape{}, nil, nil, false) {
		putDecodeScratch(winRaw)
		t.Fatal("expected 1st-touch k>1 frame to enter scan window when budget headroom exists")
	}
	if cacheB.windowLive.Load() != 1 {
		t.Fatalf("windowLive=%d want 1", cacheB.windowLive.Load())
	}
}

func TestW27_TryPutDecodeScratchAndNonBlockingReleaseNeverBlockOnContention(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	defer drainDecodeScratchPoolsForTest()

	// 1. Small pool contention: tryPutDecodeScratch returns immediately without
	// blocking, and releaseRawNonBlocking unconditionally refunds cache + shared
	// budget bytes.
	const smallCap = 16 << 10
	smallBuf := make([]byte, smallCap)
	smallDecodeScratchPool.mu.Lock()
	doneSmall := make(chan struct{})
	go func() {
		tryPutDecodeScratch(smallBuf)
		close(doneSmall)
	}()
	<-doneSmall

	budget := newGroupedFrameCacheBudget(1 << 20)
	c := newGroupedFrameCache(nil, 16, 1<<20, 1<<20, budget)
	smallRaw := make([]byte, smallCap)
	chargeSmall := groupedFrameRawChargeBytes(smallRaw, true)
	if !c.reserve(chargeSmall) {
		smallDecodeScratchPool.mu.Unlock()
		t.Fatal("reserve small failed")
	}
	doneReleaseSmall := make(chan struct{})
	go func() {
		c.releaseRawNonBlocking(smallRaw, true)
		close(doneReleaseSmall)
	}()
	<-doneReleaseSmall
	smallDecodeScratchPool.mu.Unlock()

	if got := c.retainedBytes.Load(); got != 0 {
		t.Fatalf("retainedBytes after contended small nonBlocking release = %d, want 0", got)
	}
	if got := budget.retained.Load(); got != 0 {
		t.Fatalf("budget.retained after contended small nonBlocking release = %d, want 0", got)
	}

	// 2. Large pool contention: tryPutDecodeScratch returns immediately without
	// blocking, and releaseRawNonBlocking unconditionally refunds cache + shared
	// budget bytes.
	const largeCap = maxDecodeScratchKeep + (64 << 10)
	largeBuf := make([]byte, largeCap)
	largeDecodeScratchPool.mu.Lock()
	doneLarge := make(chan struct{})
	go func() {
		tryPutDecodeScratch(largeBuf)
		close(doneLarge)
	}()
	<-doneLarge

	largeRaw := make([]byte, largeCap)
	chargeLarge := groupedFrameRawChargeBytes(largeRaw, true)
	if !c.reserve(chargeLarge) {
		largeDecodeScratchPool.mu.Unlock()
		t.Fatal("reserve large failed")
	}
	doneReleaseLarge := make(chan struct{})
	go func() {
		c.releaseRawNonBlocking(largeRaw, true)
		close(doneReleaseLarge)
	}()
	<-doneReleaseLarge
	largeDecodeScratchPool.mu.Unlock()

	if got := c.retainedBytes.Load(); got != 0 {
		t.Fatalf("retainedBytes after contended large nonBlocking release = %d, want 0", got)
	}
	if got := budget.retained.Load(); got != 0 {
		t.Fatalf("budget.retained after contended large nonBlocking release = %d, want 0", got)
	}

	// 3. Uncontended nonBlocking puts still return buffers to both small and
	// large pools for immediate reuse.
	drainDecodeScratchPoolsForTest()
	smallClassCap := smallDecodeScratchClassCaps[1]
	uncontendedSmall := make([]byte, smallClassCap)
	smallPtr := &uncontendedSmall[0]
	tryPutDecodeScratch(uncontendedSmall)
	reusedSmall := getDecodeScratch(smallClassCap)[:smallClassCap]
	defer putDecodeScratch(reusedSmall)
	if &reusedSmall[0] != smallPtr {
		t.Fatal("uncontended tryPutDecodeScratch did not return small buffer to pool")
	}

	uncontendedLarge := make([]byte, largeDecodeScratchClassCaps[0])
	largePtr := &uncontendedLarge[0]
	tryPutDecodeScratch(uncontendedLarge)
	reusedLarge := getDecodeScratch(largeDecodeScratchClassCaps[0])[:largeDecodeScratchClassCaps[0]]
	defer putDecodeScratch(reusedLarge)
	if &reusedLarge[0] != largePtr {
		t.Fatal("uncontended tryPutDecodeScratch did not return large buffer to pool")
	}
}

func buildGrowingGroupedFixture(tb testing.TB, count int, minSize, maxSize int) (*Manager, *File, []page.ValuePtr, [][]byte) {
	tb.Helper()
	dir := tb.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		tb.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	w, err := NewWriter(path, fileID)
	if err != nil {
		tb.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecSnappy, true)

	ptrs := make([]page.ValuePtr, 0, count)
	wants := make([][]byte, 0, count)
	step := 0
	if count > 1 {
		step = (maxSize - minSize) / (count - 1)
	}
	// Group in frames of k=4 so scan-window, main-cache, cache-miss, and
	// readByOffsetTo paths can all be exercised cleanly.
	const k = 4
	for base := 0; base < count; base += k {
		end := base + k
		if end > count {
			end = count
		}
		recs := make([]Record, end-base)
		for i := range recs {
			idx := base + i
			sz := minSize + idx*step
			if idx == count-1 {
				sz = maxSize
			}
			val := bytes.Repeat([]byte(fmt.Sprintf("grow-%03d-", idx)), sz/9+1)[:sz]
			recs[i] = Record{RID: uint64(idx + 1), Value: val}
			wants = append(wants, val)
		}
		framePtrs, stats, err := w.AppendFrameWithStatsInto(0, nil, recs, make([]page.ValuePtr, len(recs)))
		if err != nil {
			_ = w.Close()
			tb.Fatalf("AppendFrameWithStatsInto(%d): %v", base, err)
		}
		if !stats.Kept {
			_ = w.Close()
			tb.Fatalf("expected compressed grouped frame to be kept at base=%d", base)
		}
		ptrs = append(ptrs, framePtrs...)
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("Close writer: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		tb.Fatalf("NewManager: %v", err)
	}
	f := m.files[fileID]
	// Force readAppendFromFile path (avoiding mmap shortcut) so all 4 grouped
	// read allocation sites are exercised deterministically across platforms.
	mapped := []byte{0}
	f.mmapData.Store(mapped)
	f.deadMappingsCount.Store(uint64(effectiveMaxDeadMappings(len(mapped))))
	return m, f, ptrs, wants
}

func TestW27_ReadAppendGeometricGrowthAllPathsAndExactCapPreservation(t *testing.T) {
	const (
		numRecords = 64
		minSize    = 12 << 10
		maxSize    = 64 << 10
	)

	// 1. Cache-miss path (finishGroupedFromPayloadTo): disable cache so every
	// read goes through finishGroupedFromPayloadTo.
	t.Run("CacheMiss_FinishGroupedFromPayloadTo", func(t *testing.T) {
		m, f, ptrs, wants := buildGrowingGroupedFixture(t, numRecords, minSize, maxSize)
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(0)

		dst := make([]byte, 0, 4<<10)
		grows := 0
		prevCap := cap(dst)
		for i, ptr := range ptrs {
			got, err := f.ReadAppend(ptr, true, dst[:0])
			if err != nil {
				t.Fatalf("ReadAppend(%d): %v", i, err)
			}
			if !bytes.Equal(got, wants[i]) {
				t.Fatalf("ReadAppend(%d) mismatch", i)
			}
			if cap(got) != prevCap {
				grows++
				prevCap = cap(got)
			}
			if cap(got) > maxDecodeScratchKeep {
				t.Fatalf("cap(got)=%d exceeded maxDecodeScratchKeep=%d", cap(got), maxDecodeScratchKeep)
			}
			dst = got
		}
		if grows > 4 {
			t.Fatalf("cache-miss geometric growth did %d reallocs across %d growing records, want <= 4", grows, numRecords)
		}
	})

	// 2. Main-cache-hit path (groupedFrameCache.readAppendTo): warm cache first,
	// then scan growing records reusing dst[:0].
	t.Run("MainCacheHit_ReadAppendTo", func(t *testing.T) {
		m, f, ptrs, wants := buildGrowingGroupedFixture(t, numRecords, minSize, maxSize)
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(128)
		m.SetGroupedFrameCacheMaxBytes(64 << 20)
		for i, ptr := range ptrs {
			if _, err := f.ReadAppend(ptr, true, nil); err != nil {
				t.Fatalf("warm ReadAppend(%d): %v", i, err)
			}
		}
		hitsBefore, _, _, _ := f.groupedFrameCacheStats()

		dst := make([]byte, 0, 4<<10)
		grows := 0
		prevCap := cap(dst)
		for i, ptr := range ptrs {
			got, err := f.ReadAppend(ptr, true, dst[:0])
			if err != nil {
				t.Fatalf("ReadAppend(%d): %v", i, err)
			}
			if !bytes.Equal(got, wants[i]) {
				t.Fatalf("ReadAppend(%d) mismatch", i)
			}
			if cap(got) != prevCap {
				grows++
				prevCap = cap(got)
			}
			dst = got
		}
		hitsAfter, _, _, _ := f.groupedFrameCacheStats()
		if hitsAfter-hitsBefore < numRecords {
			t.Fatalf("expected %d main cache hits, got %d", numRecords, hitsAfter-hitsBefore)
		}
		if grows > 4 {
			t.Fatalf("main-cache-hit geometric growth did %d reallocs across %d growing records, want <= 4", grows, numRecords)
		}
	})

	// 3. Scan-window-hit path (groupedFrameCache.readScanWindowAppendTo):
	// fill main cache with warm entries, then read cold multi-entry frames (k=4)
	// which route to the scan window on 1st touch and hit scan window on subIndex 1..3.
	t.Run("ScanWindowHit_ReadScanWindowAppendTo", func(t *testing.T) {
		m, f, ptrs, wants := buildGrowingGroupedFixture(t, numRecords, minSize, maxSize)
		defer func() { _ = m.Close() }()
		f.setGroupedFrameCacheEntries(16)
		dst := make([]byte, 0, 4<<10)
		grows := 0
		prevCap := cap(dst)
		for base := 0; base < numRecords; base += 4 {
			got, err := f.ReadAppend(ptrs[base], true, dst[:0])
			if err != nil {
				t.Fatalf("ReadAppend(%d): %v", base, err)
			}
			if !bytes.Equal(got, wants[base]) {
				t.Fatalf("ReadAppend(%d) mismatch", base)
			}
			if cap(got) != prevCap {
				grows++
				prevCap = cap(got)
			}
			dst = got
		}
		// Direct scan-window unit check with growing values stored in window slots.
		winCache := newGroupedFrameCache(nil, 16, 16<<20, 16<<20, nil)
		if winCache.windowCap == 0 {
			t.Fatal("expected non-zero scan window capacity")
		}
		winCache.scanModeBudget.Store(int32(numRecords))
		winDst := make([]byte, 0, 4<<10)
		winGrows := 0
		winPrevCap := cap(winDst)
		for i := 0; i < numRecords; i++ {
			sz := minSize + i*((maxSize-minSize)/(numRecords-1))
			raw := bytes.Repeat([]byte{byte('a' + i%26)}, sz*2)
			offs := groupedCacheOffsets(sz, sz)
			start := int64(1000 + i*100)
			if !winCache.storeScanWindowWithPin(start, true, uint32(len(raw)), 2, offs, raw, false, false, COWRecordShape{}, nil, nil) {
				t.Fatalf("storeScanWindowWithPin(%d) failed", i)
			}
			got, _, err, hit := winCache.readToWithGrow(start, true, 2, &offs, uint32(len(raw)), 1, winDst, true, nil)
			if !hit || err != nil || len(got) != sz {
				t.Fatalf("scan window read(%d): hit=%v err=%v len=%d want %d", i, hit, err, len(got), sz)
			}
			if cap(got) != winPrevCap {
				winGrows++
				winPrevCap = cap(got)
			}
			winDst = got
		}
		if winGrows > 4 {
			t.Fatalf("scan-window geometric growth did %d reallocs across %d growing records, want <= 4", winGrows, numRecords)
		}
		if grows > 4 {
			t.Fatalf("ReadAppend scan-window path did %d reallocs, want <= 4", grows)
		}
	})

	// 4. Unchecked readByOffsetTo path (!verifyCRC cache hit).
	t.Run("Unchecked_ReadByOffsetTo", func(t *testing.T) {
		m, f, ptrs, wants := buildGrowingGroupedFixture(t, numRecords, minSize, maxSize)
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(128)
		m.SetGroupedFrameCacheMaxBytes(64 << 20)
		// Warm cache with unverified reads.
		for i, ptr := range ptrs {
			if _, err := f.ReadAppend(ptr, false, nil); err != nil {
				t.Fatalf("warm unchecked ReadAppend(%d): %v", i, err)
			}
		}
		dst := make([]byte, 0, 4<<10)
		grows := 0
		prevCap := cap(dst)
		for i, ptr := range ptrs {
			got, err := f.ReadAppend(ptr, false, dst[:0])
			if err != nil {
				t.Fatalf("unchecked ReadAppend(%d): %v", i, err)
			}
			if !bytes.Equal(got, wants[i]) {
				t.Fatalf("unchecked ReadAppend(%d) mismatch", i)
			}
			if cap(got) != prevCap {
				grows++
				prevCap = cap(got)
			}
			dst = got
		}
		if grows > 4 {
			t.Fatalf("readByOffsetTo geometric growth did %d reallocs across %d growing records, want <= 4", grows, numRecords)
		}
	})

	// 5. Exact-cap preservation for dst == nil, File.Read, and len(dst) > 0 prefix append.
	t.Run("ExactCapPreservedForNilAndPrefixAppend", func(t *testing.T) {
		m, f, ptrs, wants := buildGrowingGroupedFixture(t, 8, 16<<10, 24<<10)
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(32)
		m.SetGroupedFrameCacheMaxBytes(16 << 20)

		// dst == nil (cache miss + cache hit + unchecked hit) must return exact cap == len.
		for _, verify := range []bool{true, false} {
			for pass := 0; pass < 2; pass++ {
				got, err := f.ReadAppend(ptrs[0], verify, nil)
				if err != nil || !bytes.Equal(got, wants[0]) {
					t.Fatalf("nil dst verify=%v pass=%d err=%v", verify, pass, err)
				}
				if cap(got) != len(got) {
					t.Fatalf("nil dst verify=%v pass=%d cap=%d != len=%d", verify, pass, cap(got), len(got))
				}
			}
		}

		// File.Read (non-append) must stay exact cap.
		gotRead, err := f.Read(ptrs[0], true)
		if err != nil || !bytes.Equal(gotRead, wants[0]) {
			t.Fatalf("File.Read err=%v", err)
		}
		if cap(gotRead) != len(gotRead) {
			t.Fatalf("File.Read cap=%d != len=%d", cap(gotRead), len(gotRead))
		}

		// len(dst) > 0 prefix append must NOT grow intermediate val buffer beyond exact len(val).
		prefix := make([]byte, 16, 64)
		copy(prefix, "caller-prefix-16")
		gotPref, err := f.ReadAppend(ptrs[1], true, prefix)
		if err != nil {
			t.Fatalf("prefix ReadAppend: %v", err)
		}
		if !bytes.HasPrefix(gotPref, prefix) || !bytes.Equal(gotPref[len(prefix):], wants[1]) {
			t.Fatal("prefix ReadAppend payload mismatch")
		}
		// Verify direct allocGroupedReadBuf returns exact cap when growDst == false or cap(dst) == 0.
		if b := allocGroupedReadBuf(nil, 0, 16<<10, true); cap(b) != 16<<10 {
			t.Fatalf("allocGroupedReadBuf(nil) cap=%d want %d", cap(b), 16<<10)
		}
		if b := allocGroupedReadBuf(make([]byte, 8, 64), 8, 16<<10, false); cap(b) != 8+(16<<10) {
			t.Fatalf("allocGroupedReadBuf(growDst=false) cap=%d want %d", cap(b), 8+(16<<10))
		}
		if b := allocGroupedReadBuf(make([]byte, 0, 64<<10), 0, maxDecodeScratchKeep+1024, true); cap(b) != maxDecodeScratchKeep+1024 {
			t.Fatalf("allocGroupedReadBuf(>maxDecodeScratchKeep) cap=%d want exact %d", cap(b), maxDecodeScratchKeep+1024)
		}
	})
}

func BenchmarkGroupedFrameCache_ColdScanUnderFullPeerBudget(b *testing.B) {
	dir := b.TempDir()
	const (
		numColdFiles = 16
		framesPerCol = 32
		frameBytes   = 32 << 10
		hotFrames    = 8
	)
	hotID, err := EncodeFileID(0, 1)
	if err != nil {
		b.Fatal(err)
	}
	coldIDs := make([]uint32, numColdFiles)
	for i := range coldIDs {
		id, err := EncodeFileID(0, uint32(i+2))
		if err != nil {
			b.Fatal(err)
		}
		coldIDs[i] = id
	}
	allIDs := append([]uint32{hotID}, coldIDs...)
	for idx, id := range allIDs {
		w, err := NewWriter(filepath.Join(dir, fmt.Sprintf("value-l0-%06d.log", idx+1)), id)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.AppendFrame(0, nil, []Record{{RID: 1, Value: bytes.Repeat([]byte{'a'}, 64)}}); err != nil {
			_ = w.Close()
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}

	m, err := NewManager(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = m.Close() }()

	probeRaw := getDecodeScratch(frameBytes)[:frameBytes]
	chargePerFrame := int64(groupedFrameRawChargeBytes(probeRaw, true))
	putDecodeScratch(probeRaw)
	m.SetGroupedFrameCacheEntries(256)
	m.SetGroupedFrameCacheMaxBytes(hotFrames * chargePerFrame)

	hotFile := m.files[hotID]
	offsets := groupedCacheOffsets(frameBytes)
	coldFiles := make([]*File, len(coldIDs))
	for i, cid := range coldIDs {
		coldFiles[i] = m.files[cid]
	}

	resetWave := func() {
		for _, cf := range coldFiles {
			cf.groupedMu.Lock()
			cf.resetGroupedFrameCacheIfPresentLocked()
			cf.groupedMu.Unlock()
			cf.scratchMu.Lock()
			cf.dropDecodeScratchLocked()
			cf.scratchMu.Unlock()
		}
		hotFile.scratchMu.Lock()
		hotFile.dropDecodeScratchLocked()
		hotFile.scratchMu.Unlock()
		if hotFile.groupedFrameCacheDetailedStats().Entries != hotFrames {
			hotFile.groupedMu.Lock()
			hotFile.resetGroupedFrameCacheIfPresentLocked()
			hotFile.groupedMu.Unlock()
			for i := 0; i < hotFrames; i++ {
				raw := getDecodeScratch(frameBytes)[:frameBytes]
				if !hotFile.groupedFrameCacheStore(int64(100+i*100), true, 1, offsets, raw, true) {
					b.Fatalf("hotFile store %d failed", i)
				}
			}
		}
		drainDecodeScratchPoolsForTest()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		resetWave()
		b.StartTimer()
		// Simulate a 1-pass cold scan across 16 fresh cold files while hotFile
		// fills the shared peer budget.
		base := int64(10_000 + iter*framesPerCol*numColdFiles)
		for fi, cf := range coldFiles {
			for j := 0; j < framesPerCol; j++ {
				start := base + int64(fi*framesPerCol+j)*64
				_, _, _, _ = cf.groupedFrameCacheReadTo(start, true, 1, &offsets, frameBytes, 0, nil)
				raw := cf.takeDecodeScratch(frameBytes)[:frameBytes]
				if !cf.groupedFrameCacheStore(start, true, 1, offsets, raw, true) {
					cf.releaseDecodeScratch(raw)
				}
			}
		}
	}
}

func BenchmarkReadAppend_VariableGrowingValues(b *testing.B) {
	const (
		numRecords = 64
		minSize    = 12 << 10
		maxSize    = 64 << 10
	)
	m, f, ptrs, _ := buildGrowingGroupedFixture(b, numRecords, minSize, maxSize)
	defer func() { _ = m.Close() }()
	// Keep grouped cache disabled so every ReadAppend decodes via
	// finishGroupedFromPayloadTo while reusing the caller's dst[:0] scratch.
	m.SetGroupedFrameCacheEntries(0)

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		dst := make([]byte, 0, 4<<10)
		for _, ptr := range ptrs {
			var err error
			dst, err = f.ReadAppend(ptr, true, dst[:0])
			if err != nil {
				b.Fatalf("ReadAppend: %v", err)
			}
		}
	}
}
