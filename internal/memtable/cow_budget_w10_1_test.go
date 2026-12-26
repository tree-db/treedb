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
	orphanSlot, ok := b.carveNewFastShardLocked(bucket, 512)
	if !ok || orphanSlot == 0 {
		b.mu.Unlock()
		t.Fatalf("initial carveNewFastShardLocked failed: slot=%d ok=%v", orphanSlot, ok)
	}
	b.mu.Unlock()
	if !b.tryFastAcquire(orphanSlot-1, 1024) {
		t.Fatal("second fast acquire on orphanSlot failed")
	}
	orphanClose := &COWExternalLease{budget: b, charge: 512, fastSlot: orphanSlot, embedded: true, embeddedResize: true}
	orphanResize := &COWExternalLease{budget: b, charge: 1024, fastSlot: orphanSlot, embedded: true, embeddedResize: true}

	// Drain all fast shards while both leases are live -> orphanSlot becomes frozen with orphans=2.
	b.mu.Lock()
	b.drainFastShardsLocked()
	if got := b.fastExt.active[bucket].Load(); got != 0 {
		b.mu.Unlock()
		t.Fatalf("active[%d] = %d after drain, want 0", bucket, got)
	}
	if got := b.fastExt.slots[orphanSlot-1].orphans; got != 2 {
		b.mu.Unlock()
		t.Fatalf("slots[%d].orphans = %d, want 2", orphanSlot-1, got)
	}
	// Re-carving the exact same bucket MUST succeed on a brand-new slotID' != orphanSlot!
	freshSlot, ok := b.carveNewFastShardLocked(bucket, 256)
	b.mu.Unlock()
	if !ok || freshSlot == 0 || freshSlot == orphanSlot {
		t.Fatalf("re-carve bucket %d with live orphans got slot=%d ok=%v, want distinct slot != %d", bucket, freshSlot, ok, orphanSlot)
	}
	freshLease := &COWExternalLease{budget: b, charge: 256, fastSlot: freshSlot, embedded: true, embeddedResize: true}
	assertFastCarvedMaskInvariant(t, b)

	// Record freshSlot state before exercising orphan Resize, promote, and Close.
	freshBefore := b.fastExt.slots[freshSlot-1].state.Load()

	// Orphan Resize (both small <= cowFastExtMaxLease and grow) MUST promote via
	// orphanSlot and NEVER touch freshSlot.
	if err := orphanResize.Resize(2048); err != nil {
		t.Fatalf("orphanResize.Resize(2048): %v", err)
	}
	if atomic.LoadUint32(&orphanResize.state) != cowLeaseStateLocked {
		t.Fatalf("orphanResize.state = %d, want cowLeaseStateLocked", atomic.LoadUint32(&orphanResize.state))
	}
	if got := b.fastExt.slots[freshSlot-1].state.Load(); got != freshBefore {
		t.Fatalf("orphan Resize mutated freshSlot state: got %#x want %#x", got, freshBefore)
	}
	b.mu.Lock()
	if got := b.fastExt.slots[orphanSlot-1].orphans; got != 1 {
		b.mu.Unlock()
		t.Fatalf("slots[%d].orphans after orphanResize promote = %d, want 1", orphanSlot-1, got)
	}
	b.mu.Unlock()

	// Orphan Close MUST refund via orphanSlot and NEVER touch freshSlot.
	orphanClose.Close()
	if got := b.fastExt.slots[freshSlot-1].state.Load(); got != freshBefore {
		t.Fatalf("orphan Close mutated freshSlot state: got %#x want %#x", got, freshBefore)
	}
	b.mu.Lock()
	if got := b.fastExt.slots[orphanSlot-1].orphans; got != 0 {
		b.mu.Unlock()
		t.Fatalf("slots[%d].orphans after all orphans closed/promoted = %d, want 0", orphanSlot-1, got)
	}
	b.mu.Unlock()

	// Fresh lease MUST still resize and close lock-free on freshSlot.
	if err := freshLease.Resize(4096); err != nil {
		t.Fatalf("freshLease.Resize(4096): %v", err)
	}
	if atomic.LoadUint32(&freshLease.state) != cowLeaseStateOpen || freshLease.fastSlot != freshSlot {
		t.Fatalf("freshLease unexpectedly left fastSlot %d: slot=%d state=%d", freshSlot, freshLease.fastSlot, atomic.LoadUint32(&freshLease.state))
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
	var activeSlots [2]uint8
	var activeLeases [2]*COWExternalLease
	var idleSlots [3]uint8

	b.mu.Lock()
	for i := 0; i < 2; i++ {
		sid, ok := b.carveNewFastShardLocked(uint8(i), 1024)
		if !ok {
			b.mu.Unlock()
			t.Fatalf("carve active bucket %d failed", i)
		}
		activeSlots[i] = sid
		activeLeases[i] = &COWExternalLease{budget: b, charge: 1024, fastSlot: sid, embedded: true, embeddedResize: true}
	}
	for i := 0; i < 3; i++ {
		sid, ok := b.carveNewFastShardLocked(uint8(2+i), 1024)
		if !ok {
			b.mu.Unlock()
			t.Fatalf("carve idle bucket %d failed", 2+i)
		}
		idleSlots[i] = sid
	}
	b.mu.Unlock()

	// Release leases on buckets 2, 3, 4 so their slots have leases == 0 (idle).
	for i := 0; i < 3; i++ {
		if !b.tryFastRelease(idleSlots[i]-1, 1024) {
			t.Fatalf("release idle slot %d failed", idleSlots[i])
		}
	}

	// Pass 1 test: ask for need == 2*chunk (satisfiable by 2 of the 3 idle slots).
	b.mu.Lock()
	reclaimed := b.drainFastShardsForNeedLocked(2 * chunk)
	if !reclaimed {
		b.mu.Unlock()
		t.Fatal("drainFastShardsForNeedLocked(2*chunk) returned false")
	}
	// Both active slots MUST remain carved, unfrozen, and mapped in active[0..1].
	for i := 0; i < 2; i++ {
		sid := activeSlots[i]
		s := &b.fastExt.slots[sid-1]
		if s.carved == 0 || s.orphans != 0 || (s.state.Load()&cowFastShardFrozen) != 0 {
			b.mu.Unlock()
			t.Fatalf("Pass 1 froze active slot %d: carved=%d orphans=%d state=%#x", sid, s.carved, s.orphans, s.state.Load())
		}
		if got := uint8(b.fastExt.active[i].Load()); got != sid {
			b.mu.Unlock()
			t.Fatalf("active[%d]=%d, want %d", i, got, sid)
		}
	}
	// Exactly 2 of the 3 idle slots should have been reclaimed (1 idle slot still carved),
	// and ALL reclaimed idle slots must have orphans == 0.
	idleRemaining := 0
	for i := 0; i < 3; i++ {
		s := &b.fastExt.slots[idleSlots[i]-1]
		if s.orphans != 0 {
			b.mu.Unlock()
			t.Fatalf("idle slot %d recorded orphans=%d, want 0", idleSlots[i], s.orphans)
		}
		if s.carved != 0 {
			idleRemaining++
		}
	}
	b.mu.Unlock()
	if idleRemaining != 1 {
		t.Fatalf("expected 1 idle slot remaining after targeted 2*chunk drain, got %d", idleRemaining)
	}
	assertFastCarvedMaskInvariant(t, b)

	// Pass 2 test: ask for need == chunk + (chunk - 1024), which requires draining the
	// last idle slot AND exactly 1 active slot (preserving the 2nd active slot!).
	b.mu.Lock()
	reclaimed = b.drainFastShardsForNeedLocked(chunk + (chunk - 1024))
	if !reclaimed {
		b.mu.Unlock()
		t.Fatal("Pass 2 drainFastShardsForNeedLocked returned false")
	}
	activeCarved := 0
	for i := 0; i < 2; i++ {
		if b.fastExt.slots[activeSlots[i]-1].carved != 0 {
			activeCarved++
		}
	}
	b.mu.Unlock()
	if activeCarved != 1 {
		t.Fatalf("expected Pass 2 to freeze exactly 1 active slot and keep 1 active, got activeCarved=%d", activeCarved)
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

	orphans := make([]*COWExternalLease, 0, cowFastExtMaxSlots)
	seenSlots := make(map[uint8]bool, cowFastExtMaxSlots)
	for i := 0; i < cowFastExtMaxSlots; i++ {
		bucket := uint8(i & cowFastExtShardMask)
		b.mu.Lock()
		slotID, ok := b.carveNewFastShardLocked(bucket, 128)
		if !ok || slotID == 0 {
			b.mu.Unlock()
			t.Fatalf("carve #%d failed before 255 slots exhausted: slot=%d ok=%v", i, slotID, ok)
		}
		if seenSlots[slotID] {
			b.mu.Unlock()
			t.Fatalf("ABA violation: slotID %d reused while still pinned by live orphan", slotID)
		}
		seenSlots[slotID] = true
		orphans = append(orphans, &COWExternalLease{budget: b, charge: 128, fastSlot: slotID, embedded: true})
		b.drainFastShardsLocked()
		b.mu.Unlock()
	}

	// All 255 slots now have orphans == 1. Next AcquireExternalValue MUST fail closed
	// cleanly to fastSlot == 0 (b.mu slow path) without error!
	fallback, err := b.AcquireExternalValue(256)
	if err != nil {
		t.Fatalf("fallback AcquireExternalValue(256) when all 255 slots pinned: %v", err)
	}
	if fallback.fastSlot != 0 {
		fallback.Close()
		t.Fatalf("expected fastSlot == 0 fail-closed when all 255 slots have live orphans, got fastSlot=%d", fallback.fastSlot)
	}
	fallback.Close()

	// Closing 1 orphan MUST immediately free that exact slot for fast-path re-carving!
	freedSlot := orphans[0].fastSlot
	orphans[0].Close()
	recovered, err := b.AcquireExternalValue(256)
	if err != nil {
		t.Fatalf("recovered AcquireExternalValue(256): %v", err)
	}
	if recovered.fastSlot != freedSlot {
		recovered.Close()
		t.Fatalf("expected recovered lease to claim freed slot %d, got %d", freedSlot, recovered.fastSlot)
	}
	recovered.Close()

	// Close all remaining orphans and confirm exact rest accounting.
	for i := 1; i < len(orphans); i++ {
		orphans[i].Close()
	}
	assertFastCarvedMaskInvariant(t, b)
	after := b.Stats()
	if after.TotalBytes != base.ControlBytes || after.ExternalBytes != 0 || after.ExternalLeases != 0 {
		t.Fatalf("budget leak after closing all 255 orphans: got %+v, want TotalBytes==ControlBytes (%d)", after, base.ControlBytes)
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
					if err := v.Resize(cowFastExtMaxLease + 1024); err != nil {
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
	slot0, ok := b.carveNewFastShardLocked(0, 4096)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 0 failed")
	}
	slot1, ok := b.carveNewFastShardLocked(1, 1024)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 1 failed")
	}
	chunk := b.fastExt.fastChunk
	// Partial drain with need == chunk - 4096 freezes ONLY slot0 (making its
	// 4096B lease an orphan folded into b.stats.TotalBytes), leaving slot1 active.
	if !b.drainFastShardsForNeedLocked(chunk - 4096) {
		b.mu.Unlock()
		t.Fatal("partial drainFastShardsForNeedLocked returned false")
	}
	if b.fastExt.slots[slot0-1].carved != 0 || b.fastExt.slots[slot0-1].orphans != 1 {
		b.mu.Unlock()
		t.Fatalf("expected slot0 frozen with 1 orphan, got carved=%d orphans=%d",
			b.fastExt.slots[slot0-1].carved, b.fastExt.slots[slot0-1].orphans)
	}
	if b.fastExt.slots[slot1-1].carved == 0 {
		b.mu.Unlock()
		t.Fatal("expected slot1 to remain active after partial drain")
	}
	b.mu.Unlock()

	orphan0 := &COWExternalLease{budget: b, charge: 4096, fastSlot: slot0, embedded: true}
	active1 := &COWExternalLease{budget: b, charge: 1024, fastSlot: slot1, embedded: true}

	// Raise slot1 to a new unsampled high-water mark (+16 KiB) while orphan0 is
	// still live in b.stats.TotalBytes, then release the temporary 16 KiB lease
	// WITHOUT calling Stats().
	if !b.tryFastAcquire(slot1-1, 16<<10) {
		t.Fatal("tryFastAcquire on remaining active slot1 failed")
	}
	if !b.tryFastRelease(slot1-1, 16<<10) {
		t.Fatal("tryFastRelease on remaining active slot1 failed")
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
	slot0, ok := b.carveNewFastShardLocked(0, 4096)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 0 failed")
	}
	slot1, ok := b.carveNewFastShardLocked(1, 1024)
	if !ok {
		b.mu.Unlock()
		t.Fatal("carve bucket 1 failed")
	}
	chunk := b.fastExt.fastChunk
	b.mu.Unlock()

	// Raise unsampled peaks on both slots (slot0 peak = 4096+8192 = 12288,
	// slot1 peak = 1024+16384 = 17408), then drop back to base live charges.
	if !b.tryFastAcquire(slot0-1, 8<<10) || !b.tryFastRelease(slot0-1, 8<<10) {
		t.Fatal("slot0 spike failed")
	}
	if !b.tryFastAcquire(slot1-1, 16<<10) || !b.tryFastRelease(slot1-1, 16<<10) {
		t.Fatal("slot1 spike failed")
	}

	b.mu.Lock()
	// Reset PeakBytes to baseline so drainFastShardsForNeedLocked must fold
	// BOTH drained slot0's sumPeak AND remaining slot1's remPeak into PeakBytes.
	b.stats.PeakBytes = b.stats.TotalBytes
	if !b.drainFastShardsForNeedLocked(chunk - 4096) {
		b.mu.Unlock()
		t.Fatal("partial drainFastShardsForNeedLocked returned false")
	}
	if b.fastExt.slots[slot0-1].carved != 0 || b.fastExt.slots[slot1-1].carved == 0 {
		b.mu.Unlock()
		t.Fatalf("expected slot0 drained and slot1 still carved: slot0=%d slot1=%d",
			b.fastExt.slots[slot0-1].carved, b.fastExt.slots[slot1-1].carved)
	}
	gotPeakImmediately := b.stats.PeakBytes
	b.mu.Unlock()

	wantPeak := control + (4096 + (8 << 10)) + (1024 + (16 << 10))
	if gotPeakImmediately < wantPeak {
		t.Fatalf("PeakBytes immediately after partial drain = %d, want >= %d (missing %d bytes of remaining-slot peak)",
			gotPeakImmediately, wantPeak, wantPeak-gotPeakImmediately)
	}

	orphan0 := &COWExternalLease{budget: b, charge: 4096, fastSlot: slot0, embedded: true}
	active1 := &COWExternalLease{budget: b, charge: 1024, fastSlot: slot1, embedded: true}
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

			// Pre-carve a fast shard so the upcoming 16 KiB acquisition takes the
			// lock-free path without entering b.mu / carveNewFastShardLocked.
			warm, err := b.AcquireExternalValue(64)
			if err != nil {
				t.Fatal(err)
			}
			warm.Close()

			control := b.Stats().ControlBytes
			// Acquire a slow lease (> cowFastExtMaxLease) so it sits directly in b.stats.TotalBytes.
			slow, err := b.AcquireExternal(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			if slow.fastSlot != 0 {
				slow.Close()
				t.Fatal("expected slow lease to use fastSlot==0")
			}
			slowCharge := slow.charge

			// Acquire and release an unsampled lock-free fast lease while slow is at full size.
			fl, err := b.AcquireExternalValue(16 << 10)
			if err != nil {
				slow.Close()
				t.Fatal(err)
			}
			if fl.fastSlot == 0 {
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

	// Pre-carve a fast shard so the upcoming 16 KiB acquisition takes the
	// lock-free path without entering b.mu / carveNewFastShardLocked.
	warm, err := b.AcquireExternalValue(64)
	if err != nil {
		t.Fatal(err)
	}
	warm.Close()

	control := b.Stats().ControlBytes
	// Acquire a slow batch lease (64 KiB payload) and park it into idle batch scratch.
	const payload = 64 << 10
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
	if fl.fastSlot == 0 {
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
