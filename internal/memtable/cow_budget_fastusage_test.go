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
	for i := range b.fastExt.shards {
		if b.fastExt.shards[i].carved != 0 {
			wantMask |= uint64(1) << i
			wantCarved += b.fastExt.shards[i].carved
		}
	}
	if b.fastExt.carvedMask != wantMask {
		t.Fatalf("carvedMask=%#x, want %#x", b.fastExt.carvedMask, wantMask)
	}
	if b.fastExt.carved != wantCarved {
		t.Fatalf("carved=%d, want %d", b.fastExt.carved, wantCarved)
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

	// Carve a single shard, then verify mask and fastInUseLocked parity.
	b.mu.Lock()
	if !b.tryCarveFastShardLocked(5, 1024) {
		b.mu.Unlock()
		t.Fatal("tryCarveFastShardLocked(5) failed")
	}
	if !b.tryCarveFastShardLocked(63, 2048) {
		b.mu.Unlock()
		t.Fatal("tryCarveFastShardLocked(63) failed")
	}
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	// Promote leases on shard 5 and confirm mask stays set while carved > 0.
	b.mu.Lock()
	l := &COWExternalLease{budget: b, charge: 1024, fastSlot: 5 + 1}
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

	// Re-carve multiple shards including 0 and 31 after drain (shard 63 still has an orphan lease).
	b.mu.Lock()
	if !b.tryCarveFastShardLocked(0, 512) {
		b.mu.Unlock()
		t.Fatal("re-carve shard 0 failed")
	}
	if !b.tryCarveFastShardLocked(31, 512) {
		b.mu.Unlock()
		t.Fatal("re-carve shard 31 failed")
	}
	if !b.tryCarveFastShardLocked(62, 512) {
		b.mu.Unlock()
		t.Fatal("re-carve shard 62 failed")
	}
	if b.tryCarveFastShardLocked(63, 512) {
		b.mu.Unlock()
		t.Fatal("re-carve shard 63 with active orphan succeeded unexpectedly")
	}
	b.refundFrozenFastLeaseLocked(63, 2048)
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
	// Force PeakBytes == TotalBytes so upper-bound check must scan and raise PeakBytes by inUse (1536).
	b.stats.PeakBytes = origTotal
	b.updatePeakWithFastLocked()
	if want := origTotal + 1536; b.stats.PeakBytes != want {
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
					ol, err := b.AcquireExternal(cowFastExtMaxLease + 1024)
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
	if fl.fastSlot == 0 {
		t.Fatalf("expected 128B lease to use fast path")
	}

	ol, err := b.AcquireExternal(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if ol.fastSlot != 0 {
		t.Fatalf("expected 1MiB lease to use ordinary path")
	}
	olCharge := ol.charge

	if err := fl.Resize(2048); err != nil {
		t.Fatal(err)
	}
	flPeakCharge := fl.charge
	if fl.fastSlot == 0 {
		t.Fatalf("expected 2048B resize to stay on fast path")
	}

	if err := fl.Resize(128); err != nil {
		t.Fatal(err)
	}
	if fl.fastSlot == 0 {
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
	if fl.fastSlot == 0 {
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
	if fl.fastSlot == 0 {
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
		if !budget.tryCarveFastShardLocked(uint8(i), 256) {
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
