package memtable

import (
	"fmt"
	"sync"
	"testing"
)

func assertFastCarvedMaskInvariant(t *testing.T, b *COWBudget) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fastExt == nil {
		return
	}
	var wantMask uint64
	var wantCarved uint64
	activeCount := 0
	for bucket := 0; bucket < cowFastExtShards; bucket++ {
		s := b.fastExt.carvedShards[bucket]
		activePtr := b.fastExt.active[bucket].Load()
		if s != activePtr {
			t.Fatalf("bucket %d carvedShards=%p != active=%p", bucket, s, activePtr)
		}
		if s != nil {
			if s.carved == 0 {
				t.Fatalf("bucket %d carvedShard has carved==0", bucket)
			}
			if s.bucket != uint8(bucket) {
				t.Fatalf("bucket %d carvedShard has bucket=%d", bucket, s.bucket)
			}
			wantMask |= uint64(1) << uint(bucket)
			wantCarved += s.carved
			activeCount++
		}
	}
	if b.fastExt.carvedMask != wantMask {
		t.Fatalf("carvedMask=%#x, want %#x", b.fastExt.carvedMask, wantMask)
	}
	if b.fastExt.carved != wantCarved {
		t.Fatalf("carved=%d, want %d", b.fastExt.carved, wantCarved)
	}
	frozenCount := 0
	for bucket := 0; bucket < cowFastExtShards; bucket++ {
		bucketFrozen := 0
		for cur := b.fastExt.frozenByBucket[bucket]; cur != nil; cur = cur.frozenNext {
			if cur.bucket != uint8(bucket) {
				t.Fatalf("frozenByBucket[%d] contains shard with bucket=%d", bucket, cur.bucket)
			}
			if cur.carved != 0 || cur.orphans <= 0 || cur.metaReleased {
				t.Fatalf("frozenByBucket[%d] contains invalid shard: carved=%d orphans=%d metaReleased=%v",
					bucket, cur.carved, cur.orphans, cur.metaReleased)
			}
			bucketFrozen++
			frozenCount++
		}
		if bucketFrozen > cowFastExtMaxFrozenPerBucket {
			t.Fatalf("frozenByBucket[%d] len=%d exceeds cowFastExtMaxFrozenPerBucket=%d", bucket, bucketFrozen, cowFastExtMaxFrozenPerBucket)
		}
		if int(b.fastExt.frozenBucketCount[bucket]) != bucketFrozen {
			t.Fatalf("frozenBucketCount[%d]=%d != walked count=%d", bucket, b.fastExt.frozenBucketCount[bucket], bucketFrozen)
		}
	}
	if b.fastExt.frozenCount != frozenCount {
		t.Fatalf("frozenCount=%d != walked frozenByBucket count=%d", b.fastExt.frozenCount, frozenCount)
	}
	if b.fastExt.liveShards != activeCount+frozenCount {
		t.Fatalf("liveShards=%d != activeCount(%d)+frozenCount(%d)", b.fastExt.liveShards, activeCount, frozenCount)
	}
	wantExtra := 0
	if b.fastExt.liveShards > cowFastExtShards {
		wantExtra = b.fastExt.liveShards - cowFastExtShards
	}
	if b.fastExt.extraMetaShards != wantExtra {
		t.Fatalf("extraMetaShards=%d, want %d (liveShards=%d)", b.fastExt.extraMetaShards, wantExtra, b.fastExt.liveShards)
	}
	inUseFast := b.fastInUseLocked()
	inUseFull, _, _ := b.fastUsageLocked()
	if inUseFast != inUseFull {
		t.Fatalf("fastInUseLocked()=%d != fastUsageLocked().inUse=%d", inUseFast, inUseFull)
	}
}

func TestCOWBudgetFastCarvedMaskAndPeakInvariants(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Empty pool.
	assertFastCarvedMaskInvariant(t, b)

	// Carve two buckets, then verify mask and fastInUseLocked parity.
	b.mu.Lock()
	shard5, ok := b.tryCarveFastShardLocked(5, 1024)
	if !ok {
		b.mu.Unlock()
		t.Fatal("tryCarveFastShardLocked(5) failed")
	}
	shard63, ok := b.tryCarveFastShardLocked(63, 2048)
	if !ok {
		b.mu.Unlock()
		t.Fatal("tryCarveFastShardLocked(63) failed")
	}
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	// Promote lease on bucket 5's shard and confirm mask stays set while carved > 0.
	b.mu.Lock()
	l := &COWExternalLease{budget: b, charge: 1024, state: shard5.epoch, fastBucket: shard5.bucket}
	if !b.promoteFastLeaseLocked(l) {
		b.mu.Unlock()
		t.Fatal("promoteFastLeaseLocked failed")
	}
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)
	l.Close()

	// Drain all shards and verify mask & carved reset to 0.
	b.mu.Lock()
	b.drainFastShardsLocked()
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	// Re-carve multiple buckets including bucket 63 (which still has an active orphan on shard63):
	// bucket 63 MUST re-carve cleanly onto a brand-new ABA-free shard != shard63!
	b.mu.Lock()
	if _, ok := b.tryCarveFastShardLocked(0, 512); !ok {
		b.mu.Unlock()
		t.Fatal("re-carve bucket 0 failed")
	}
	if _, ok := b.tryCarveFastShardLocked(31, 512); !ok {
		b.mu.Unlock()
		t.Fatal("re-carve bucket 31 failed")
	}
	if _, ok := b.tryCarveFastShardLocked(62, 512); !ok {
		b.mu.Unlock()
		t.Fatal("re-carve bucket 62 failed")
	}
	recarved63, ok := b.tryCarveFastShardLocked(63, 512)
	if !ok || recarved63 == nil || recarved63 == shard63 {
		b.mu.Unlock()
		t.Fatalf("re-carve bucket 63 with active orphan got shard=%p ok=%v, want distinct shard != %p", recarved63, ok, shard63)
	}
	b.refundFrozenFastLeaseLocked(shard63, 2048)
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	// Verify updatePeakWithFastLocked skips without changing PeakBytes when
	// TotalBytes + carved <= PeakBytes, and updates PeakBytes accurately when
	// TotalBytes + carved > PeakBytes.
	b.mu.Lock()
	origTotal := b.stats.TotalBytes
	origPeak := b.stats.PeakBytes
	// Force PeakBytes high enough that TotalBytes + carved <= PeakBytes.
	b.stats.PeakBytes = origTotal + b.fastExt.carved + 100
	highPeak := b.stats.PeakBytes
	b.updatePeakWithFastLocked()
	if b.stats.PeakBytes != highPeak {
		b.mu.Unlock()
		t.Fatalf("PeakBytes changed under upper-bound skip: got %d, want %d", b.stats.PeakBytes, highPeak)
	}
	// Force PeakBytes == TotalBytes so upper-bound check must scan and raise PeakBytes by inUse (2048 = 4 * 512).
	b.stats.PeakBytes = origTotal
	b.updatePeakWithFastLocked()
	if want := origTotal + 2048; b.stats.PeakBytes != want {
		b.mu.Unlock()
		t.Fatalf("PeakBytes=%d, want %d", b.stats.PeakBytes, want)
	}
	b.stats.PeakBytes = max(origPeak, b.stats.PeakBytes)
	b.mu.Unlock()

	// Concurrent stress with mixed fast leases, ordinary leases, and Stats.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if (id+i)%5 == 0 {
					ol, err := b.AcquireExternal(b.fastExt.maxLease + 1024)
					if err == nil {
						ol.Close()
					}
					continue
				}
				fl, err := b.AcquireExternalValue(256)
				if err == nil {
					if i%13 == 0 {
						_ = b.Stats()
					}
					fl.Close()
				}
			}
		}(g)
	}
	wg.Wait()
	assertFastCarvedMaskInvariant(t, b)
}

func TestCOWBudgetFastResizeOverlapPeakPreservedOnOrdinaryClose(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	b.mu.Lock()
	control := b.stats.ControlBytes
	b.mu.Unlock()

	fl, err := b.AcquireExternal(128)
	if err != nil {
		t.Fatal(err)
	}
	defer fl.Close()
	if cowLeaseEpochOf(fl.state) == 0 {
		t.Fatalf("expected 128B lease to use fast path")
	}

	ol, err := b.AcquireExternal(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if cowLeaseEpochOf(ol.state) != 0 {
		t.Fatalf("expected 1MiB lease to use ordinary path")
	}
	olCharge := ol.charge

	if err := fl.Resize(2048); err != nil {
		t.Fatal(err)
	}
	flPeakCharge := fl.charge
	if cowLeaseEpochOf(fl.state) == 0 || cowLeaseStateOf(fl.state) != cowLeaseStateOpen {
		t.Fatalf("expected 2048B resize to stay on fast path")
	}

	if err := fl.Resize(128); err != nil {
		t.Fatal(err)
	}
	if cowLeaseEpochOf(fl.state) == 0 || cowLeaseStateOf(fl.state) != cowLeaseStateOpen {
		t.Fatalf("expected shrink to 128B to stay on fast path")
	}

	// Close ordinary lease without any intermediate Stats() call.
	ol.Close()

	wantPeak := control + olCharge + flPeakCharge
	gotPeak := b.Stats().PeakBytes
	if gotPeak < wantPeak {
		t.Fatalf("PeakBytes=%d, want >= %d (missing %d bytes of fast/ordinary overlap)", gotPeak, wantPeak, wantPeak-gotPeak)
	}
}

func TestCOWBudgetExternalAllocationFitsWithConcurrentFastResize(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	fl, err := b.AcquireExternal(128)
	if err != nil {
		t.Fatal(err)
	}
	defer fl.Close()
	if cowLeaseEpochOf(fl.state) == 0 {
		t.Fatalf("expected 128B lease to use fast path")
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = b.ExternalAllocationFitsWith(1024, fl)
				}
			}
		}()
	}

	for i := 0; i < 2000; i++ {
		target := uint64(128)
		if i%2 == 0 {
			target = 2048
		}
		if err := fl.Resize(target); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("Resize(%d) failed: %v", target, err)
		}
	}
	close(stop)
	wg.Wait()
	if cowLeaseEpochOf(fl.state) == 0 || cowLeaseStateOf(fl.state) != cowLeaseStateOpen {
		t.Fatalf("expected lease to remain on fast path during concurrent fit queries")
	}
}

func setupBudgetWithCarvedShards(b *testing.B, n int) *COWBudget {
	b.Helper()
	budget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		b.Fatal(err)
	}
	budget.mu.Lock()
	for i := 0; i < n; i++ {
		if _, ok := budget.tryCarveFastShardLocked(uint8(i), 256); !ok {
			budget.mu.Unlock()
			b.Fatalf("tryCarveFastShardLocked(%d) failed", i)
		}
	}
	budget.mu.Unlock()
	return budget
}

func BenchmarkCOWBudgetFastUsageLocked(b *testing.B) {
	for _, carved := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d/full", carved), func(b *testing.B) {
			budget := setupBudgetWithCarvedShards(b, carved)
			defer budget.Close()
			budget.mu.Lock()
			var sink uint64
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				inUse, sumPeak, leases := budget.fastUsageLocked()
				sink += inUse + sumPeak + uint64(leases)
			}
			b.StopTimer()
			budget.mu.Unlock()
			_ = sink
		})

		b.Run(fmt.Sprintf("shards=%d/inUseOnly", carved), func(b *testing.B) {
			budget := setupBudgetWithCarvedShards(b, carved)
			defer budget.Close()
			budget.mu.Lock()
			var sink uint64
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += budget.fastInUseLocked()
			}
			b.StopTimer()
			budget.mu.Unlock()
			_ = sink
		})
	}
}

func BenchmarkCOWBudgetUpdatePeakWithFast(b *testing.B) {
	b.Run("shards=64/belowPeakSkip", func(b *testing.B) {
		budget := setupBudgetWithCarvedShards(b, 64)
		defer budget.Close()
		budget.mu.Lock()
		// Typical steady-state server after a brief allocation spike > 4 MiB.
		budget.stats.PeakBytes = budget.stats.TotalBytes + budget.fastExt.carved + (1 << 20)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			budget.updatePeakWithFastLocked()
		}
		b.StopTimer()
		budget.mu.Unlock()
	})

	b.Run("shards=64/atPeakScan", func(b *testing.B) {
		budget := setupBudgetWithCarvedShards(b, 64)
		defer budget.Close()
		budget.mu.Lock()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			budget.stats.PeakBytes = budget.stats.TotalBytes
			budget.updatePeakWithFastLocked()
		}
		b.StopTimer()
		budget.mu.Unlock()
	})
}
