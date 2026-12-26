package memtable

import (
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func TestW10_1_COWBudgetFastShardRecarveWithLiveOrphan(t *testing.T) {
	if got := unsafe.Sizeof(COWExternalLease{}); got != 24 {
		t.Fatalf("sizeof(COWExternalLease) = %d, want 24", got)
	}
	if got := unsafe.Sizeof(cowFastExtShard{}); got != 64 {
		t.Fatalf("sizeof(cowFastExtShard) = %d, want 64", got)
	}

	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	const bucket uint8 = 17
	// Carve bucket 17 with 2 live leases: one orphan that will be Closed, and one
	// orphan that will be Resized + promoted via promoteFastLeaseLocked.
	b.mu.Lock()
	orphanShard, ok := b.carveNewFastShardLocked(bucket, 512)
	if !ok || orphanShard == nil {
		b.mu.Unlock()
		t.Fatalf("initial carveNewFastShardLocked failed: shard=%p ok=%v", orphanShard, ok)
	}
	b.mu.Unlock()
	if !b.tryFastAcquire(orphanShard, 1024) {
		t.Fatal("second fast acquire on orphanShard failed")
	}
	orphanClose := &COWExternalLease{budget: b, charge: 512, state: orphanShard.epoch, fastBucket: orphanShard.bucket, embedded: true, embeddedResize: true}
	orphanResize := &COWExternalLease{budget: b, charge: 1024, state: orphanShard.epoch, fastBucket: orphanShard.bucket, embedded: true, embeddedResize: true}

	// Drain all fast shards while both leases are live -> orphanShard becomes frozen with orphans=2.
	b.mu.Lock()
	b.drainFastShardsLocked()
	if got := b.fastExt.active[bucket].Load(); got != nil {
		b.mu.Unlock()
		t.Fatalf("active[%d] = %p after drain, want nil", bucket, got)
	}
	if got := orphanShard.orphans; got != 2 {
		b.mu.Unlock()
		t.Fatalf("orphanShard.orphans = %d, want 2", got)
	}
	// Re-carving the exact same bucket MUST succeed on a brand-new shard != orphanShard!
	freshShard, ok := b.carveNewFastShardLocked(bucket, 256)
	b.mu.Unlock()
	if !ok || freshShard == nil || freshShard == orphanShard {
		t.Fatalf("re-carve bucket %d with live orphans got shard=%p ok=%v, want distinct shard != %p", bucket, freshShard, ok, orphanShard)
	}
	freshLease := &COWExternalLease{budget: b, charge: 256, state: freshShard.epoch, fastBucket: freshShard.bucket, embedded: true, embeddedResize: true}
	assertFastCarvedMaskInvariant(t, b)

	// Record freshShard state before exercising orphan Resize, promote, and Close.
	freshBefore := freshShard.state.Load()

	// Orphan Resize (both small <= maxLease and grow) MUST promote via
	// orphanShard and NEVER touch freshShard.
	if err := orphanResize.Resize(2048); err != nil {
		t.Fatalf("orphanResize.Resize(2048): %v", err)
	}
	if cowLeaseStateOf(atomic.LoadUint32(&orphanResize.state)) != cowLeaseStateLocked {
		t.Fatalf("orphanResize.state = %d, want cowLeaseStateLocked", cowLeaseStateOf(atomic.LoadUint32(&orphanResize.state)))
	}
	if got := freshShard.state.Load(); got != freshBefore {
		t.Fatalf("orphan Resize mutated freshShard state: got %#x want %#x", got, freshBefore)
	}
	b.mu.Lock()
	if got := orphanShard.orphans; got != 1 {
		b.mu.Unlock()
		t.Fatalf("orphanShard.orphans after orphanResize promote = %d, want 1", got)
	}
	b.mu.Unlock()

	// Orphan Close MUST refund via orphanShard and NEVER touch freshShard.
	orphanClose.Close()
	if got := freshShard.state.Load(); got != freshBefore {
		t.Fatalf("orphan Close mutated freshShard state: got %#x want %#x", got, freshBefore)
	}
	b.mu.Lock()
	if got := orphanShard.orphans; got != 0 {
		b.mu.Unlock()
		t.Fatalf("orphanShard.orphans after all orphans closed/promoted = %d, want 0", got)
	}
	b.mu.Unlock()

	// Fresh lease MUST still resize and close lock-free on freshShard.
	if err := freshLease.Resize(4096); err != nil {
		t.Fatalf("freshLease.Resize(4096): %v", err)
	}
	if cur := atomic.LoadUint32(&freshLease.state); cowLeaseStateOf(cur) != cowLeaseStateOpen || cowLeaseEpochOf(cur) != freshShard.epoch {
		t.Fatalf("freshLease unexpectedly left freshShard epoch %d: epoch=%d state=%d", freshShard.epoch, cowLeaseEpochOf(cur), cowLeaseStateOf(cur))
	}
	freshLease.Close()
	orphanResize.Close()

	assertFastCarvedMaskInvariant(t, b)
	after := b.Stats()
	if after.TotalBytes != base.ControlBytes || after.ExternalBytes != 0 || after.ExternalLeases != 0 {
		t.Fatalf("budget at rest drifted: got %+v, want TotalBytes==ControlBytes (%d) ExternalLeases==0", after, base.ControlBytes)
	}
}

func TestW10_1_COWBudgetTwoPassIdleDrainPreservesActiveShards(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	chunk := b.fastExt.fastChunk
	// Carve 2 active buckets (buckets 0, 1) and 3 idle buckets (buckets 2, 3, 4).
	var activeShards [2]*cowFastExtShard
	var activeLeases [2]*COWExternalLease
	var idleShards [3]*cowFastExtShard

	b.mu.Lock()
	for i := 0; i < 2; i++ {
		s, ok := b.carveNewFastShardLocked(uint8(i), 1024)
		if !ok {
			b.mu.Unlock()
			t.Fatalf("carve active bucket %d failed", i)
		}
		activeShards[i] = s
		activeLeases[i] = &COWExternalLease{budget: b, charge: 1024, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}
	}
	for i := 0; i < 3; i++ {
		s, ok := b.carveNewFastShardLocked(uint8(2+i), 1024)
		if !ok {
			b.mu.Unlock()
			t.Fatalf("carve idle bucket %d failed", 2+i)
		}
		idleShards[i] = s
	}
	b.mu.Unlock()

	// Release leases on buckets 2, 3, 4 so their shards have leases == 0 (idle).
	for i := 0; i < 3; i++ {
		if !b.tryFastRelease(idleShards[i], 1024) {
			t.Fatalf("release idle shard %d failed", i)
		}
	}

	// Pass 1 test: ask for need == 2*chunk (satisfiable by 2 of the 3 idle shards).
	b.mu.Lock()
	reclaimed := b.drainFastShardsForNeedLocked(2 * chunk)
	if !reclaimed {
		b.mu.Unlock()
		t.Fatal("drainFastShardsForNeedLocked(2*chunk) returned false")
	}
	// Both active shards MUST remain carved, unfrozen, and mapped in active[0..1].
	for i := 0; i < 2; i++ {
		s := activeShards[i]
		if s.carved == 0 || s.orphans != 0 || (s.state.Load()&cowFastShardFrozen) != 0 {
			b.mu.Unlock()
			t.Fatalf("Pass 1 froze active shard %d: carved=%d orphans=%d state=%#x", i, s.carved, s.orphans, s.state.Load())
		}
		if got := b.fastExt.active[i].Load(); got != s {
			b.mu.Unlock()
			t.Fatalf("active[%d]=%p, want %p", i, got, s)
		}
	}
	// Exactly 2 of the 3 idle shards should have been reclaimed (1 idle shard still carved),
	// and ALL reclaimed idle shards must have orphans == 0.
	idleRemaining := 0
	for i := 0; i < 3; i++ {
		s := idleShards[i]
		if s.orphans != 0 {
			b.mu.Unlock()
			t.Fatalf("idle shard %d recorded orphans=%d, want 0", i, s.orphans)
		}
		if s.carved != 0 {
			idleRemaining++
		}
	}
	b.mu.Unlock()
	if idleRemaining != 1 {
		t.Fatalf("expected 1 idle shard remaining after targeted 2*chunk drain, got %d", idleRemaining)
	}
	assertFastCarvedMaskInvariant(t, b)

	// Pass 2 test: ask for need == chunk + (chunk - 1024), which requires draining the
	// last idle shard AND exactly 1 active shard (preserving the 2nd active shard!).
	b.mu.Lock()
	reclaimed = b.drainFastShardsForNeedLocked(chunk + (chunk - 1024))
	if !reclaimed {
		b.mu.Unlock()
		t.Fatal("Pass 2 drainFastShardsForNeedLocked returned false")
	}
	activeCarved := 0
	for i := 0; i < 2; i++ {
		if activeShards[i].carved != 0 {
			activeCarved++
		}
	}
	b.mu.Unlock()
	if activeCarved != 1 {
		t.Fatalf("expected Pass 2 to freeze exactly 1 active shard and keep 1 active, got activeCarved=%d", activeCarved)
	}
	assertFastCarvedMaskInvariant(t, b)

	activeLeases[0].Close()
	activeLeases[1].Close()
	assertFastCarvedMaskInvariant(t, b)
}

func TestW10_1_COWBudgetAll255SlotsExhaustedFailClosed(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	// Heap-epoch shards have no 255-slot cap: carving > 255 distinct shards with
	// live orphans must never experience ABA and must keep fast-path acquires working
	// while strictly accounting extra ControlBytes metadata.
	const totalOrphanShards = 300
	orphans := make([]*COWExternalLease, 0, totalOrphanShards)
	seenEpochs := make(map[uint32]bool, totalOrphanShards)
	for i := 0; i < totalOrphanShards; i++ {
		bucket := uint8(i & cowFastExtShardMask)
		b.mu.Lock()
		s, ok := b.carveNewFastShardLocked(bucket, 128)
		if !ok || s == nil {
			b.mu.Unlock()
			t.Fatalf("carve #%d failed: shard=%p ok=%v", i, s, ok)
		}
		if seenEpochs[s.epoch] {
			b.mu.Unlock()
			t.Fatalf("ABA violation: epoch %d reused while still pinned by live orphan", s.epoch)
		}
		seenEpochs[s.epoch] = true
		orphans = append(orphans, &COWExternalLease{budget: b, charge: 128, state: s.epoch, fastBucket: s.bucket, embedded: true})
		b.drainFastShardsLocked()
		b.mu.Unlock()
	}

	// Extra ControlBytes must cover the (300 - 64) shards above the upfront 64-shard reserve.
	mid := b.Stats()
	wantExtraMeta := uint64(totalOrphanShards-cowFastExtShards) * cowFastExtShardMetaCharge()
	if mid.ControlBytes != base.ControlBytes+wantExtraMeta {
		t.Fatalf("ControlBytes=%d, want %d (base=%d + extra=%d)", mid.ControlBytes, base.ControlBytes+wantExtraMeta, base.ControlBytes, wantExtraMeta)
	}

	// Even with 300 frozen orphan shards live, AcquireExternalValue(256) MUST
	// still succeed on a fresh fast-path heap-epoch shard!
	recovered, err := b.AcquireExternalValue(256)
	if err != nil {
		t.Fatalf("AcquireExternalValue(256) with 300 live orphan shards: %v", err)
	}
	recEpoch := cowLeaseEpochOf(atomic.LoadUint32(&recovered.state))
	if recEpoch == 0 || seenEpochs[recEpoch] {
		recovered.Close()
		t.Fatalf("expected fresh fast-path epoch with 300 live orphan shards, got epoch=%d", recEpoch)
	}
	recovered.Close()

	// Close all orphans and confirm ControlBytes returns to exact baseline.
	for _, l := range orphans {
		l.Close()
	}
	assertFastCarvedMaskInvariant(t, b)
	after := b.Stats()
	if after.TotalBytes != base.ControlBytes || after.ControlBytes != base.ControlBytes || after.ExternalBytes != 0 || after.ExternalLeases != 0 {
		t.Fatalf("budget leak after closing all %d orphans: got %+v, want TotalBytes==ControlBytes (%d)", totalOrphanShards, after, base.ControlBytes)
	}
}

func TestW10_1_COWBudgetConcurrentDrainRecarveOrphanResizeCloseRace(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	const workers = 64
	const iters = 200
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	stopDrainer := make(chan struct{})
	var drainerWG sync.WaitGroup
	drainerWG.Add(1)
	go func() {
		defer drainerWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopDrainer:
				return
			default:
				b.mu.Lock()
				if i%2 == 0 {
					b.drainFastShardsForNeedLocked(b.fastExt.fastChunk)
				} else {
					b.drainFastShardsLocked()
				}
				b.mu.Unlock()
			}
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// Each worker keeps one long-lived lease pinned across multiple drains
			// before resizing and closing it, while churning short-lived leases.
			var pinned COWExternalLease
			hasPinned := false
			defer func() {
				if hasPinned {
					pinned.Close()
				}
			}()
			for i := 0; i < iters; i++ {
				if !hasPinned {
					l, err := b.AcquireExternalResizableValue(256)
					if err != nil {
						errCh <- err
						return
					}
					pinned = l
					hasPinned = true
				}
				if i%11 == 0 {
					if err := pinned.Resize(1024); err != nil {
						errCh <- err
						return
					}
					if err := pinned.Resize(256); err != nil {
						errCh <- err
						return
					}
				}
				if i%23 == 0 {
					pinned.Close()
					hasPinned = false
				}

				v, err := b.AcquireExternalResizableValue(512)
				if err != nil {
					errCh <- err
					return
				}
				if err := v.Resize(2048); err != nil {
					v.Close()
					errCh <- err
					return
				}
				if (id+i)%17 == 0 {
					if err := v.Resize(b.fastExt.maxLease + 1024); err != nil {
						v.Close()
						errCh <- err
						return
					}
				}
				v.Close()

				if (id+i)%13 == 0 {
					p, err := b.AcquireExternal(128)
					if err != nil {
						errCh <- err
						return
					}
					p.Close()
				}
				if (id+i)%31 == 0 {
					_ = b.Stats()
				}
			}
		}(w)
	}
	wg.Wait()
	close(stopDrainer)
	drainerWG.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	assertFastCarvedMaskInvariant(t, b)
	after := b.Stats()
	if after.TotalBytes != base.ControlBytes || after.ExternalBytes != 0 || after.ExternalLeases != 0 {
		t.Fatalf("leaked accounting after 64-goroutine drain/recarve race: base=%+v after=%+v", base, after)
	}
	if after.PeakBytes <= base.ControlBytes || after.PeakBytes > b.Limits().MaxTotalBytes {
		t.Fatalf("invalid PeakBytes=%d (base=%d limit=%d)", after.PeakBytes, base.ControlBytes, b.Limits().MaxTotalBytes)
	}
}

func TestW10_1_COWBudgetPartialDrainOrphanClosePreservesRemainingShardPeak(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	control := b.Stats().ControlBytes
	// Carve 2 active buckets (0 and 1) with live leases.
	b.mu.Lock()
	shard0, ok := b.carveNewFastShardLocked(0, 4096)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 0 failed")
	}
	shard1, ok := b.carveNewFastShardLocked(1, 1024)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 1 failed")
	}
	chunk := b.fastExt.fastChunk
	// Partial drain with need == chunk - 4096 freezes ONLY shard0 (making its
	// 4096B lease an orphan folded into b.stats.TotalBytes), leaving shard1 active.
	if !b.drainFastShardsForNeedLocked(chunk - 4096) {
		b.mu.Unlock()
		t.Fatal("partial drainFastShardsForNeedLocked returned false")
	}
	if shard0.carved != 0 || shard0.orphans != 1 {
		b.mu.Unlock()
		t.Fatalf("expected shard0 frozen with 1 orphan, got carved=%d orphans=%d",
			shard0.carved, shard0.orphans)
	}
	if shard1.carved == 0 {
		b.mu.Unlock()
		t.Fatal("expected shard1 to remain active after partial drain")
	}
	b.mu.Unlock()

	orphan0 := &COWExternalLease{budget: b, charge: 4096, state: shard0.epoch, fastBucket: shard0.bucket, embedded: true}
	active1 := &COWExternalLease{budget: b, charge: 1024, state: shard1.epoch, fastBucket: shard1.bucket, embedded: true}

	// Raise shard1 to a new unsampled high-water mark (+16 KiB) while orphan0 is
	// still live in b.stats.TotalBytes, then release the temporary 16 KiB lease
	// WITHOUT calling Stats().
	if !b.tryFastAcquire(shard1, 16<<10) {
		t.Fatal("tryFastAcquire on remaining active shard1 failed")
	}
	if !b.tryFastRelease(shard1, 16<<10) {
		t.Fatal("tryFastRelease on remaining active shard1 failed")
	}

	// Closing orphan0 via refundFrozenFastLeaseLocked BEFORE Stats() MUST record
	// the overlap peak: control + 4096 (orphan0) + 1024 (active1) + 16384 (spike).
	orphan0.Close()
	active1.Close()

	wantPeak := control + 4096 + 1024 + (16 << 10)
	if got := b.Stats().PeakBytes; got < wantPeak {
		t.Fatalf("PeakBytes=%d, want >= %d (lost %d bytes of partial-drain orphan/active overlap)", got, wantPeak, wantPeak-got)
	}
}

func TestW10_1_COWBudgetPartialDrainFoldsRemainingSlotPeak(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	control := b.Stats().ControlBytes
	b.mu.Lock()
	shard0, ok := b.carveNewFastShardLocked(0, 4096)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 0 failed")
	}
	shard1, ok := b.carveNewFastShardLocked(1, 1024)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 1 failed")
	}
	chunk := b.fastExt.fastChunk
	b.mu.Unlock()

	// Raise unsampled peaks on both shards (shard0 peak = 4096+8192 = 12288,
	// shard1 peak = 1024+16384 = 17408), then drop back to base live charges.
	if !b.tryFastAcquire(shard0, 8<<10) || !b.tryFastRelease(shard0, 8<<10) {
		t.Fatal("shard0 spike failed")
	}
	if !b.tryFastAcquire(shard1, 16<<10) || !b.tryFastRelease(shard1, 16<<10) {
		t.Fatal("shard1 spike failed")
	}

	b.mu.Lock()
	// Reset PeakBytes to baseline so drainFastShardsForNeedLocked must fold
	// BOTH drained shard0's sumPeak AND remaining shard1's remPeak into PeakBytes.
	b.stats.PeakBytes = b.stats.TotalBytes
	if !b.drainFastShardsForNeedLocked(chunk - 4096) {
		b.mu.Unlock()
		t.Fatal("partial drainFastShardsForNeedLocked returned false")
	}
	if shard0.carved != 0 || shard1.carved == 0 {
		b.mu.Unlock()
		t.Fatalf("expected shard0 drained and shard1 still carved: shard0=%d shard1=%d",
			shard0.carved, shard1.carved)
	}
	gotPeakImmediately := b.stats.PeakBytes
	b.mu.Unlock()

	wantPeak := control + (4096 + (8 << 10)) + (1024 + (16 << 10))
	if gotPeakImmediately < wantPeak {
		t.Fatalf("PeakBytes immediately after partial drain = %d, want >= %d (missing %d bytes of remaining-shard peak)",
			gotPeakImmediately, wantPeak, wantPeak-gotPeakImmediately)
	}

	orphan0 := &COWExternalLease{budget: b, charge: 4096, state: shard0.epoch, fastBucket: shard0.bucket, embedded: true}
	active1 := &COWExternalLease{budget: b, charge: 1024, state: shard1.epoch, fastBucket: shard1.bucket, embedded: true}
	orphan0.Close()
	active1.Close()
}

func TestW10_1_COWBudgetSlowLeaseShrinkPreservesUnsampledFastPeak(t *testing.T) {
	cases := []struct {
		name   string
		shrink func(t *testing.T, slow *COWExternalLease)
	}{
		{
			name: "ResizeShrink",
			shrink: func(t *testing.T, slow *COWExternalLease) {
				if err := slow.Resize(1024); err != nil {
					t.Fatalf("Resize shrink: %v", err)
				}
			},
		},
		{
			name: "ShrinkNativeBytes",
			shrink: func(t *testing.T, slow *COWExternalLease) {
				if err := slow.ShrinkNativeBytes(32<<10, 32<<10); err != nil {
					t.Fatalf("ShrinkNativeBytes: %v", err)
				}
			},
		},
		{
			name: "ShrinkToNativeFloor",
			shrink: func(t *testing.T, slow *COWExternalLease) {
				if err := slow.ShrinkToNativeFloor(1024); err != nil {
					t.Fatalf("ShrinkToNativeFloor: %v", err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := NewCOWBudget(DefaultCOWLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				b.Close()
				if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
					t.Fatalf("leaked budget stats after Close: %+v", got)
				}
			}()

			// Pre-carve one fast shard in every 4-bucket probe window so the
			// upcoming 16 KiB acquisition is guaranteed to take the lock-free
			// path without entering b.mu / carveNewFastShardLocked regardless
			// of which bucket cowFastShardIndex() selects.
			b.mu.Lock()
			for bucket := uint8(0); bucket < cowFastExtShards; bucket += 4 {
				s, ok := b.carveNewFastShardLocked(bucket, 64)
				if !ok {
					b.mu.Unlock()
					t.Fatalf("carveNewFastShardLocked(bucket=%d) failed", bucket)
				}
				b.mu.Unlock()
				warm := COWExternalLease{budget: b, charge: 64, state: s.epoch, fastBucket: s.bucket, embedded: true}
				warm.Close()
				b.mu.Lock()
			}
			b.mu.Unlock()

			control := b.Stats().ControlBytes
			// Acquire a slow lease (> fastExt.maxLease) so it sits directly in b.stats.TotalBytes.
			slow, err := b.AcquireExternal(b.fastExt.maxLease + 4096)
			if err != nil {
				t.Fatal(err)
			}
			if cowLeaseEpochOf(slow.state) != 0 {
				slow.Close()
				t.Fatal("expected slow lease to use epoch==0")
			}
			slowCharge := slow.charge

			// Acquire and release an unsampled lock-free fast lease while slow is at full size.
			fl, err := b.AcquireExternalValue(16 << 10)
			if err != nil {
				slow.Close()
				t.Fatal(err)
			}
			if cowLeaseEpochOf(fl.state) == 0 {
				fl.Close()
				slow.Close()
				t.Fatal("expected fast-path lease")
			}
			fl.Close()

			// Confirm the 16 KiB spike is still unsampled in b.stats.PeakBytes before shrinking.
			b.mu.Lock()
			peakBeforeShrink := b.stats.PeakBytes
			b.mu.Unlock()
			if peakBeforeShrink >= control+slowCharge+(16<<10) {
				slow.Close()
				t.Fatalf("test setup error: 16 KiB fast spike was already sampled (peak=%d)", peakBeforeShrink)
			}

			// Shrink slow lease BEFORE calling Stats() — PeakBytes MUST include
			// control + slowCharge + 16 KiB overlap!
			tc.shrink(t, slow)
			wantPeak := control + slowCharge + (16 << 10)
			if got := b.Stats().PeakBytes; got < wantPeak {
				slow.Close()
				t.Fatalf("PeakBytes=%d, want >= %d (lost %d bytes of slow-shrink/fast overlap)", got, wantPeak, wantPeak-got)
			}
			slow.Close()
		})
	}
}

func TestW10_1_COWBudgetIdleBatchDrainPreservesUnsampledFastPeak(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	// Pre-carve one fast shard in every 4-bucket probe window so the upcoming
	// 16 KiB acquisition is guaranteed to take the lock-free path without
	// entering b.mu / carveNewFastShardLocked regardless of which bucket
	// cowFastShardIndex() selects.
	b.mu.Lock()
	for bucket := uint8(0); bucket < cowFastExtShards; bucket += 4 {
		s, ok := b.carveNewFastShardLocked(bucket, 64)
		if !ok {
			b.mu.Unlock()
			t.Fatalf("carveNewFastShardLocked(bucket=%d) failed", bucket)
		}
		b.mu.Unlock()
		warm := COWExternalLease{budget: b, charge: 64, state: s.epoch, fastBucket: s.bucket, embedded: true}
		warm.Close()
		b.mu.Lock()
	}
	b.mu.Unlock()

	control := b.Stats().ControlBytes
	// Acquire a slow batch lease (> fastExt.maxLease) and park it into idle batch scratch.
	payload := b.fastExt.maxLease + 4096
	l, err := b.AcquireExternal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !b.PutIdleBatchScratch(struct{}{}, l, payload) {
		l.Close()
		t.Fatal("PutIdleBatchScratch failed")
	}
	// Reset PeakBytes to current TotalBytes (control + payload) so only the
	// upcoming unsampled fast acquisition + idle batch drain overlap can raise it.
	b.mu.Lock()
	b.stats.PeakBytes = b.stats.TotalBytes
	baseTotal := b.stats.TotalBytes
	b.mu.Unlock()
	if baseTotal != control+payload {
		t.Fatalf("baseTotal=%d, want %d", baseTotal, control+payload)
	}

	// Unsampled lock-free fast acquisition overlapping the parked 64 KiB idle batch scratch.
	fl, err := b.AcquireExternalValue(16 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if cowLeaseEpochOf(fl.state) == 0 {
		fl.Close()
		t.Fatal("expected fast-path lease")
	}
	fl.Close()

	// Confirm the 16 KiB spike is still unsampled in b.stats.PeakBytes before draining.
	b.mu.Lock()
	peakBeforeDrain := b.stats.PeakBytes
	b.mu.Unlock()
	if peakBeforeDrain >= control+payload+(16<<10) {
		t.Fatalf("test setup error: 16 KiB fast spike was already sampled (peak=%d)", peakBeforeDrain)
	}

	// DrainIdleBatchScratch lowers b.stats.TotalBytes BEFORE Stats() is called;
	// PeakBytes MUST preserve control + payload + 16 KiB!
	b.DrainIdleBatchScratch()

	wantPeak := control + payload + (16 << 10)
	if got := b.Stats().PeakBytes; got < wantPeak {
		t.Fatalf("PeakBytes=%d, want >= %d (lost %d bytes of idle-batch-drain/fast overlap)", got, wantPeak, wantPeak-got)
	}
}

func BenchmarkW10_1_COWBudgetContendedAcquireResizeClose(b *testing.B) {
	b.Run("PostDrainWithLiveOrphans", func(b *testing.B) {
		budget, err := NewCOWBudget(DefaultCOWLimits())
		if err != nil {
			b.Fatal(err)
		}
		defer budget.Close()

		// Reproduce the real-world P4 multi-drain orphan lockout: run 4 rounds of
		// concurrent live-lease pinning + drainFastShardsLocked() so all 64 hash
		// buckets accumulate >= 1 live orphan (each round pins newly carved
		// idx..idx+3 probe neighbors until all 64 buckets have orphans > 0).
		const rounds = 4
		const pinnersPerRound = 256
		pinned := make([]*COWExternalLease, 0, rounds*pinnersPerRound)
		for round := 0; round < rounds; round++ {
			roundPinned := make([]*COWExternalLease, pinnersPerRound)
			var ready sync.WaitGroup
			release := make(chan struct{})
			var done sync.WaitGroup
			ready.Add(pinnersPerRound)
			done.Add(pinnersPerRound)
			for i := 0; i < pinnersPerRound; i++ {
				go func(idx int) {
					defer done.Done()
					l, err := budget.AcquireExternal(256)
					if err != nil {
						panic(err)
					}
					roundPinned[idx] = l
					ready.Done()
					<-release
				}(i)
			}
			ready.Wait()
			close(release)
			done.Wait()
			pinned = append(pinned, roundPinned...)

			budget.mu.Lock()
			budget.drainFastShardsLocked()
			budget.mu.Unlock()
		}
		defer func() {
			for _, l := range pinned {
				l.Close()
			}
		}()

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternalResizableValue(256)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Resize(1024); err != nil {
					l.Close()
					b.Fatal(err)
				}
				if err := l.Resize(256); err != nil {
					l.Close()
					b.Fatal(err)
				}
				l.Close()
			}
		})
	})

	b.Run("SteadyStateNoDrain", func(b *testing.B) {
		budget, err := NewCOWBudget(DefaultCOWLimits())
		if err != nil {
			b.Fatal(err)
		}
		defer budget.Close()

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternalResizableValue(256)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Resize(1024); err != nil {
					l.Close()
					b.Fatal(err)
				}
				if err := l.Resize(256); err != nil {
					l.Close()
					b.Fatal(err)
				}
				l.Close()
			}
		})
	})
}
