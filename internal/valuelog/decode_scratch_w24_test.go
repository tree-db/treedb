package valuelog

import (
	"bytes"
	"testing"
)

func TestW24StoreEntryRejectedOversizedPooledZeroClone(t *testing.T) {
	const oversizedCap = 256 << 10
	clsOversized, classCap := smallDecodeScratchClassForGet(oversizedCap)
	if classCap != oversizedCap {
		t.Fatalf("unexpected classCap=%d want=%d", classCap, oversizedCap)
	}
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	c := newGroupedFrameCache(nil, 4, 1<<20, 1<<20, nil)
	c.shards = c.shards[:1]
	c.shards[0].cap = 2
	c.windowCap = 0

	var offsets [MaxFrameK + 1]uint32
	offsets[1] = 4 << 10
	offsets[2] = 8 << 10

	// Fill shard 0 with 2 hot entries (freq >= 4) so cold candidates are
	// rejected by TinyLFU.
	for i, start := range []int64{100, 200} {
		raw := make([]byte, 8<<10)
		if !c.storeEntryWithPin(start, false, 8<<10, 2, offsets, raw, false, false, COWRecordShape{}, nil, nil) {
			t.Fatalf("seed slot %d failed", i)
		}
		h := groupedFrameCacheHash(start, false)
		c.shards[0].mu.Lock()
		sk := c.ensureTinyLFU()
		for range 4 {
			sk.increment(h)
		}
		c.shards[0].mu.Unlock()
	}

	retainedBefore := c.retainedBytes.Load()
	oversized := make([]byte, 8<<10, oversizedCap)
	for i := range oversized {
		oversized[i] = byte(i)
	}

	var stored bool
	var start int64 = 1000
	allocs := testing.AllocsPerRun(50, func() {
		start += 16
		stored = c.storeEntryWithPin(start, false, 8<<10, 2, offsets, oversized, true, false, COWRecordShape{}, nil, nil)
	})
	if stored {
		t.Fatal("expected cold candidate to be rejected by TinyLFU")
	}
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on TinyLFU-rejected oversized pooled store, got %f", allocs)
	}
	if got := c.retainedBytes.Load(); got != retainedBefore {
		t.Fatalf("retainedBytes=%d want %d", got, retainedBefore)
	}
	// Caller must keep ownership of oversized (nothing returned to pool).
	if returned := drainSmallDecodeScratchClassForTest(clsOversized); returned != 0 {
		t.Fatalf("rejected oversized pooled buffer returned %d times to pool, want 0", returned)
	}
}

func TestW24StoreEntryAdmittedOversizedPooledReusesPool(t *testing.T) {
	const (
		rawLen       = 5 << 10
		oversizedCap = 256 << 10
	)
	clsOversized, _ := smallDecodeScratchClassForGet(oversizedCap)
	clsTarget, targetCap := smallDecodeScratchClassForGet(rawLen)
	if targetCap > rawLen*2 {
		t.Fatalf("expected targetCap=%d <= %d", targetCap, rawLen*2)
	}

	t.Run("MainShardPooledShrinkAndExactAccounting", func(t *testing.T) {
		drainDecodeScratchPoolsForTest()
		t.Cleanup(drainDecodeScratchPoolsForTest)

		// Warm the target class so commitOversizedPooledShrink reuses a pooled buffer.
		putDecodeScratch(make([]byte, 0, targetCap))

		c := newGroupedFrameCache(nil, 4, 1<<20, 1<<20, nil)
		c.shards = c.shards[:1]
		c.shards[0].cap = 2
		c.windowCap = 0

		var offsets [MaxFrameK + 1]uint32
		offsets[1] = rawLen

		oversized := make([]byte, rawLen, oversizedCap)
		for i := range oversized {
			oversized[i] = byte(i*7 + 3)
		}
		wantPayload := append([]byte(nil), oversized...)

		if !c.storeEntryWithPin(100, false, rawLen, 1, offsets, oversized, true, false, COWRecordShape{}, nil, nil) {
			t.Fatal("expected admission into empty main shard")
		}

		// Original oversized buffer must be returned to the 256 KiB class once.
		if returned := drainSmallDecodeScratchClassForTest(clsOversized); returned != 1 {
			t.Fatalf("oversized buffer returned %d times, want 1", returned)
		}
		if got := c.retainedBytes.Load(); got != int64(targetCap) {
			t.Fatalf("retainedBytes after admit=%d want %d", got, targetCap)
		}

		c.shards[0].mu.Lock()
		slot := &c.shards[0].slots[0]
		if !slot.valid || !slot.rawPooled || cap(slot.raw) != targetCap || !bytes.Equal(slot.raw, wantPayload) {
			c.shards[0].mu.Unlock()
			t.Fatalf("unexpected stored slot: valid=%v pooled=%v cap=%d wantCap=%d", slot.valid, slot.rawPooled, cap(slot.raw), targetCap)
		}
		c.shards[0].evictSlotLocked(c, 0)
		c.shards[0].mu.Unlock()

		if got := c.retainedBytes.Load(); got != 0 {
			t.Fatalf("retainedBytes after evict=%d want 0", got)
		}
		if returned := drainSmallDecodeScratchClassForTest(clsTarget); returned != 1 {
			t.Fatalf("shrunk pooled buffer returned %d times on evict, want 1", returned)
		}
	})

	t.Run("MainShardNonExactCapFallbackReconcilesRetained", func(t *testing.T) {
		drainDecodeScratchPoolsForTest()
		t.Cleanup(drainDecodeScratchPoolsForTest)

		// Seed clsTarget with a buffer whose cap != targetCap (still in clsTarget
		// because it is < smallDecodeScratchClassCaps[1]).
		nonExactCap := targetCap + 1024
		if smallDecodeScratchClassForPut(nonExactCap) != clsTarget {
			t.Fatalf("nonExactCap=%d did not map to clsTarget=%d", nonExactCap, clsTarget)
		}
		putDecodeScratch(make([]byte, 0, nonExactCap))

		c := newGroupedFrameCache(nil, 4, 1<<20, 1<<20, nil)
		c.shards = c.shards[:1]
		c.shards[0].cap = 2
		c.windowCap = 0

		var offsets [MaxFrameK + 1]uint32
		offsets[1] = rawLen
		oversized := make([]byte, rawLen, oversizedCap)
		for i := range oversized {
			oversized[i] = byte(i ^ 0x5a)
		}
		wantPayload := append([]byte(nil), oversized...)

		if !c.storeEntryWithPin(200, false, rawLen, 1, offsets, oversized, true, false, COWRecordShape{}, nil, nil) {
			t.Fatal("expected admission into empty main shard")
		}

		// Fallback produces an unpooled slice of exact length rawLen and releases
		// the targetCap - rawLen delta from retainedBytes.
		if got := c.retainedBytes.Load(); got != int64(rawLen) {
			t.Fatalf("retainedBytes after fallback admit=%d want %d", got, rawLen)
		}
		c.shards[0].mu.Lock()
		slot := &c.shards[0].slots[0]
		if !slot.valid || slot.rawPooled || len(slot.raw) != rawLen || !bytes.Equal(slot.raw, wantPayload) {
			c.shards[0].mu.Unlock()
			t.Fatalf("unexpected fallback slot: valid=%v pooled=%v len=%d", slot.valid, slot.rawPooled, len(slot.raw))
		}
		c.shards[0].evictSlotLocked(c, 0)
		c.shards[0].mu.Unlock()

		if got := c.retainedBytes.Load(); got != 0 {
			t.Fatalf("retainedBytes after fallback evict=%d want 0", got)
		}
		if returned := drainSmallDecodeScratchClassForTest(clsOversized); returned != 1 {
			t.Fatalf("oversized buffer returned %d times, want 1", returned)
		}
	})

	t.Run("ScanWindowPooledShrinkAndExactAccounting", func(t *testing.T) {
		drainDecodeScratchPoolsForTest()
		t.Cleanup(drainDecodeScratchPoolsForTest)
		putDecodeScratch(make([]byte, 0, targetCap))

		c := newGroupedFrameCache(nil, 4, 1<<20, 1<<20, nil)
		c.shards = c.shards[:1]
		c.shards[0].cap = 2
		c.windowCap = 2
		c.scanModeBudget.Store(4)

		var offsets [MaxFrameK + 1]uint32
		offsets[1] = rawLen / 2
		offsets[2] = rawLen

		oversized := make([]byte, rawLen, oversizedCap)
		for i := range oversized {
			oversized[i] = byte(i + 11)
		}
		wantPayload := append([]byte(nil), oversized...)

		if !c.storeScanWindowWithPin(300, false, rawLen, 2, offsets, oversized, true, false, COWRecordShape{}, nil, nil) {
			t.Fatal("expected admission into scan window")
		}
		if returned := drainSmallDecodeScratchClassForTest(clsOversized); returned != 1 {
			t.Fatalf("oversized buffer returned %d times, want 1", returned)
		}
		if got := c.retainedBytes.Load(); got != int64(targetCap) {
			t.Fatalf("window retainedBytes after admit=%d want %d", got, targetCap)
		}

		c.windowMu.Lock()
		slot := &c.windowSlots[0]
		if !slot.valid || !slot.rawPooled || cap(slot.raw) != targetCap || !bytes.Equal(slot.raw, wantPayload) {
			c.windowMu.Unlock()
			t.Fatalf("unexpected window slot: valid=%v pooled=%v cap=%d wantCap=%d", slot.valid, slot.rawPooled, cap(slot.raw), targetCap)
		}
		c.evictWindowSlotLocked(0)
		c.windowMu.Unlock()

		if got := c.retainedBytes.Load(); got != 0 {
			t.Fatalf("window retainedBytes after evict=%d want 0", got)
		}
		if returned := drainSmallDecodeScratchClassForTest(clsTarget); returned != 1 {
			t.Fatalf("window shrunk pooled buffer returned %d times on evict, want 1", returned)
		}
	})
}

func TestW24TakeDecodeScratchRejectsOversizedStash(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	const (
		cap8K   = (8 << 10) + zstdDecodeFastSlack
		cap16K  = (16 << 10) + zstdDecodeFastSlack
		cap128K = 128 << 10
	)

	f := &File{}
	t.Cleanup(func() {
		f.scratchMu.Lock()
		if f.decodeScratch != nil {
			releaseFileDecodeScratchGlobal(int64(cap(f.decodeScratch)))
			f.decodeScratch = nil
		}
		for i, b := range f.decodeScratchSpare {
			if b != nil {
				releaseFileDecodeScratchGlobal(int64(cap(b)))
				f.decodeScratchSpare[i] = nil
			}
		}
		f.decodeScratchSpare = nil
		f.scratchMu.Unlock()
	})

	// Stash a 128 KiB buffer in f.decodeScratch (within fileDecodeScratchRetainMaxBytes).
	f.releaseDecodeScratch(make([]byte, 0, cap128K))
	f.scratchMu.Lock()
	stashedCap := cap(f.decodeScratch)
	f.scratchMu.Unlock()
	if stashedCap != cap128K {
		t.Fatalf("expected f.decodeScratch cap=%d, got %d", cap128K, stashedCap)
	}

	// Requesting 8 KiB must NOT receive the stashed 128 KiB buffer.
	got8K := f.takeDecodeScratch(8 << 10)
	if cap(got8K) >= cap128K || cap(got8K) > (8<<10)*2 {
		t.Fatalf("takeDecodeScratch(8KiB) returned oversized cap=%d", cap(got8K))
	}
	putDecodeScratch(got8K)

	// The 128 KiB buffer must still be stashed for a matching 100 KiB request.
	got128K := f.takeDecodeScratch(100 << 10)
	if cap(got128K) != cap128K {
		t.Fatalf("takeDecodeScratch(100KiB) cap=%d want %d", cap(got128K), cap128K)
	}
	putDecodeScratch(got128K)

	// Tightest-fit selection: stash 64 KiB+32, 16 KiB+32, and 8 KiB+32 (total <= 128 KiB).
	const cap64K = (64 << 10) + zstdDecodeFastSlack
	f.releaseDecodeScratch(make([]byte, 0, cap64K))
	f.releaseDecodeScratch(make([]byte, 0, cap16K))
	f.releaseDecodeScratch(make([]byte, 0, cap8K))

	// Tiny 2 KiB read should reuse the 8 KiB+32 class-0 buffer (floor = smallDecodeScratchClassCaps[0]).
	got2K := f.takeDecodeScratch(2 << 10)
	if cap(got2K) != cap8K {
		t.Fatalf("takeDecodeScratch(2KiB) cap=%d want %d", cap(got2K), cap8K)
	}
	f.releaseDecodeScratch(got2K)

	// 9 KiB read has maxCap=18 KiB -> selects 16 KiB+32, ignoring 8 KiB+32 (<minCap) and 64 KiB+32 (>maxCap).
	got9K := f.takeDecodeScratch(9 << 10)
	if cap(got9K) != cap16K {
		t.Fatalf("takeDecodeScratch(9KiB) cap=%d want %d", cap(got9K), cap16K)
	}
	putDecodeScratch(got9K)
}

func BenchmarkW24StoreEntryRejectedOversizedPooled(b *testing.B) {
	drainDecodeScratchPoolsForTest()
	b.Cleanup(drainDecodeScratchPoolsForTest)

	c := newGroupedFrameCache(nil, 4, 1<<20, 1<<20, nil)
	c.shards = c.shards[:1]
	c.shards[0].cap = 2
	c.windowCap = 0

	var offsets [MaxFrameK + 1]uint32
	offsets[1] = 4 << 10
	offsets[2] = 8 << 10

	for i, start := range []int64{100, 200} {
		raw := make([]byte, 8<<10)
		if !c.storeEntryWithPin(start, false, 8<<10, 2, offsets, raw, false, false, COWRecordShape{}, nil, nil) {
			b.Fatalf("seed slot %d failed", i)
		}
		h := groupedFrameCacheHash(start, false)
		c.shards[0].mu.Lock()
		sk := c.ensureTinyLFU()
		for range 8 {
			sk.increment(h)
		}
		c.shards[0].mu.Unlock()
	}

	oversized := make([]byte, 8<<10, 256<<10)
	var start int64 = 1000

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start += 16
		_ = c.storeEntryWithPin(start, false, 8<<10, 2, offsets, oversized, true, false, COWRecordShape{}, nil, nil)
	}
}

func BenchmarkW24TakeDecodeScratchMixedSizes(b *testing.B) {
	drainDecodeScratchPoolsForTest()
	b.Cleanup(drainDecodeScratchPoolsForTest)

	const (
		cap8K   = (8 << 10) + zstdDecodeFastSlack
		cap128K = 128 << 10
	)
	// Warm the 8 KiB+32 and 128 KiB classes in the shared pool.
	for range 4 {
		putDecodeScratch(make([]byte, 0, cap8K))
		putDecodeScratch(make([]byte, 0, cap128K))
	}

	f := &File{}
	b.Cleanup(func() {
		f.scratchMu.Lock()
		if f.decodeScratch != nil {
			releaseFileDecodeScratchGlobal(int64(cap(f.decodeScratch)))
			f.decodeScratch = nil
		}
		for i, buf := range f.decodeScratchSpare {
			if buf != nil {
				releaseFileDecodeScratchGlobal(int64(cap(buf)))
				f.decodeScratchSpare[i] = nil
			}
		}
		f.decodeScratchSpare = nil
		f.scratchMu.Unlock()
	})

	// Seed a 128 KiB buffer on the file (within fileDecodeScratchRetainMaxBytes),
	// then alternate 8 KiB frame cache admits and 100 KiB reads on the same file.
	f.releaseDecodeScratch(make([]byte, 0, cap128K))

	c := newGroupedFrameCache(f, 4, 1<<20, 1<<20, nil)
	c.shards = c.shards[:1]
	c.shards[0].cap = 2
	c.windowCap = 0

	var offsets [MaxFrameK + 1]uint32
	offsets[1] = 4 << 10
	offsets[2] = 8 << 10

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bufSmall := f.takeDecodeScratch(8 << 10)
		bufSmall = bufSmall[:8<<10]
		if !c.storeEntryWithPin(int64(i)*16+100, false, 8<<10, 2, offsets, bufSmall, true, false, COWRecordShape{}, nil, nil) {
			f.releaseDecodeScratch(bufSmall)
		}
		bufLarge := f.takeDecodeScratch(100 << 10)
		f.releaseDecodeScratch(bufLarge)
	}
}
