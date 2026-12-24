package memtable

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestW5CowTxnCOWBudgetTightBudgets(t *testing.T) {
	cases := []struct {
		name          string
		inFlight      uint64
		wantFastChunk uint64
		wantMaxCarved uint64
	}{
		{name: "1MiB", inFlight: 1 << 20, wantFastChunk: 64 << 10, wantMaxCarved: 4 << 20},
		{name: "2MiB", inFlight: 2 << 20, wantFastChunk: 64 << 10, wantMaxCarved: 4 << 20},
		{name: "16MiB", inFlight: 16 << 20, wantFastChunk: 128 << 10, wantMaxCarved: 4 << 20},
		{name: "64MiB", inFlight: 64 << 20, wantFastChunk: 128 << 10, wantMaxCarved: 16 << 20},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limits := DefaultCOWLimits()
			limits.MaxInFlightBytes = tc.inFlight
			limits.MaxTotalBytes = max(tc.inFlight*2, limits.MaxGenerationBytes)
			limits.MaxRetiredBytes = limits.MaxTotalBytes
			if limits.MaxGenerationBytes > tc.inFlight {
				limits.MaxGenerationBytes = tc.inFlight
			}
			b, err := NewCOWBudget(limits)
			if err != nil {
				t.Fatalf("NewCOWBudget(%s): %v", tc.name, err)
			}
			if b.fastExt == nil {
				b.Close()
				t.Fatalf("expected fastExt enabled for %s budget", tc.name)
			}
			if b.fastExt.fastChunk != tc.wantFastChunk {
				b.Close()
				t.Fatalf("fastChunk=%d, want %d", b.fastExt.fastChunk, tc.wantFastChunk)
			}
			if b.fastExt.maxCarved != tc.wantMaxCarved {
				b.Close()
				t.Fatalf("maxCarved=%d, want %d", b.fastExt.maxCarved, tc.wantMaxCarved)
			}

			// Verify initial fast-path lease succeeds even on tight 1 MiB budget
			// (4*chunk headroom gate fits cleanly).
			l1, err := b.AcquireExternal(1024)
			if err != nil {
				b.Close()
				t.Fatalf("AcquireExternal(1024): %v", err)
			}
			if l1.fastSlot == 0 {
				l1.Close()
				b.Close()
				t.Fatalf("expected fast-path lease on %s budget, got fastSlot=0", tc.name)
			}

			// Verify ExternalAllocationFitsWith accuracy with a live fast lease.
			overhead := COWAllocationCharge(uint64(24))
			availForSecond := limits.MaxInFlightBytes - l1.charge - overhead
			if !b.ExternalAllocationFitsWith(availForSecond, l1) {
				l1.Close()
				b.Close()
				t.Fatalf("ExternalAllocationFitsWith(%d, l1) = false, want true", availForSecond)
			}
			if b.ExternalAllocationFitsWith(availForSecond+1, l1) {
				l1.Close()
				b.Close()
				t.Fatalf("ExternalAllocationFitsWith(%d, l1) = true, want false", availForSecond+1)
			}

			// Verify exact-boundary admission drains unused fast shard credit cleanly.
			l2, err := b.AcquireExternal(availForSecond)
			if err != nil {
				l1.Close()
				b.Close()
				t.Fatalf("exact-boundary AcquireExternal(%d): %v", availForSecond, err)
			}
			if _, err := b.AcquireExternal(1); !errors.Is(err, ErrCOWCapacity) {
				l2.Close()
				l1.Close()
				b.Close()
				t.Fatalf("over-limit AcquireExternal err=%v, want ErrCOWCapacity", err)
			}
			l2.Close()
			l1.Close()

			stats := b.Stats()
			if stats.ExternalBytes != 0 || stats.ExternalLeases != 0 {
				b.Close()
				t.Fatalf("non-zero external stats after closing all leases: %+v", stats)
			}
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
				t.Fatalf("leaked budget stats after Close: %+v", got)
			}
		})
	}
}

func TestW5CowTxnCOWBudgetRefillMinAvailPeakAccounting(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 || got.ControlBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	base := b.Stats()
	const shard uint8 = 7
	const charge uint64 = 32 << 10 // 32 KiB (cowFastExtMaxLease)

	// Carve shard 7 with 128 KiB and fill all 4 slots (128 KiB used).
	b.mu.Lock()
	if !b.tryCarveFastShardLocked(shard, charge) {
		b.mu.Unlock()
		t.Fatal("initial carve failed")
	}
	b.mu.Unlock()
	for i := 0; i < 3; i++ {
		if !b.tryFastAcquire(shard, charge) {
			t.Fatalf("tryFastAcquire(%d) failed", i)
		}
	}
	// Peak so far: 4 * 32 KiB = 128 KiB.
	// Release 2 leases so current in-use drops to 64 KiB while prior peak is 128 KiB.
	if !b.tryFastRelease(shard, charge) || !b.tryFastRelease(shard, charge) {
		t.Fatal("tryFastRelease failed")
	}

	// Capture old epoch before refill to test stale recordMinAvail rejection later.
	oldEpoch := (b.fastExt.shards[shard].state.Load() >> cowFastEpochShift) & cowFastEpochMask

	// Refill shard 7 directly (+128 KiB -> carved=256 KiB) while acquiring one 32 KiB lease
	// (current in-use becomes 96 KiB, still below prior peak of 128 KiB!).
	b.mu.Lock()
	if !b.refillFastShardLocked(shard, charge, true) {
		b.mu.Unlock()
		t.Fatal("refillFastShardLocked failed")
	}
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	// Inject a stale recordMinAvail from oldEpoch with avail=0 (simulating a preempted
	// goroutine from before the refill). It MUST be ignored so peak is NOT overcounted!
	b.fastExt.shards[shard].recordMinAvail(oldEpoch, 0)

	// Peak MUST still be exactly base.TotalBytes + 128 KiB (NOT base + 256 KiB!).
	wantPeak1 := base.TotalBytes + 4*charge
	if got := b.Stats(); got.PeakBytes != wantPeak1 {
		t.Fatalf("PeakBytes after refill=%d, want exact %d (diff=%d)", got.PeakBytes, wantPeak1, int64(got.PeakBytes)-int64(wantPeak1))
	}

	// Now acquire 3 more 32 KiB leases on shard 7 -> total live = 6 * 32 KiB = 192 KiB.
	for i := 0; i < 3; i++ {
		if !b.tryFastAcquire(shard, charge) {
			t.Fatalf("post-refill tryFastAcquire(%d) failed", i)
		}
	}
	wantPeak2 := base.TotalBytes + 6*charge
	if got := b.Stats(); got.PeakBytes != wantPeak2 {
		t.Fatalf("PeakBytes at new high=%d, want exact %d", got.PeakBytes, wantPeak2)
	}

	// Release all 6 leases and drain fast shards; PeakBytes MUST stay exact wantPeak2.
	for i := 0; i < 6; i++ {
		if !b.tryFastRelease(shard, charge) {
			t.Fatalf("final tryFastRelease(%d) failed", i)
		}
	}
	b.mu.Lock()
	b.drainFastShardsLocked()
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	afterDrain := b.Stats()
	if afterDrain.PeakBytes != wantPeak2 {
		t.Fatalf("PeakBytes after drain=%d, want exact %d (overcount=%d)", afterDrain.PeakBytes, wantPeak2, int64(afterDrain.PeakBytes)-int64(wantPeak2))
	}
	if afterDrain.ExternalBytes != 0 || afterDrain.ExternalLeases != 0 {
		t.Fatalf("unexpected residual external stats after drain: %+v", afterDrain)
	}
}

func TestW5CowTxnCOWBudgetResizeRefillsFastShardInsteadOfPromoting(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 || got.ControlBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	// Acquire a fast lease and fill the remainder of its shard so a 24 KiB Resize
	// cannot fit without refilling that shard.
	l, err := b.AcquireExternal(1024)
	if err != nil {
		t.Fatal(err)
	}
	if l.fastSlot == 0 {
		l.Close()
		t.Fatal("expected fast-path lease")
	}
	slot := l.fastSlot
	idx := slot - 1

	// Consume remaining space on idx using value leases on the exact same shard.
	var fillers []COWExternalLease
	for b.tryFastAcquire(idx, 16<<10) {
		fillers = append(fillers, COWExternalLease{budget: b, charge: 16 << 10, fastSlot: slot, embedded: true})
	}
	for b.tryFastAcquire(idx, 1024) {
		fillers = append(fillers, COWExternalLease{budget: b, charge: 1024, fastSlot: slot, embedded: true})
	}
	defer func() {
		for i := range fillers {
			fillers[i].Close()
		}
	}()

	carvedBefore := b.fastExt.shards[idx].carved
	// Resize l to 24 KiB (<= cowFastExtMaxLease). It MUST refill idx and stay on
	// fastSlot == slot with state == cowLeaseStateOpen!
	if err := l.Resize(24 << 10); err != nil {
		l.Close()
		t.Fatalf("Resize(24KiB) failed: %v", err)
	}
	if l.fastSlot != slot || atomic.LoadUint32(&l.state) != cowLeaseStateOpen {
		l.Close()
		t.Fatalf("Resize demoted fast lease instead of refilling shard: slot=%d (want %d) state=%d", l.fastSlot, slot, atomic.LoadUint32(&l.state))
	}
	if b.fastExt.shards[idx].carved <= carvedBefore {
		l.Close()
		t.Fatalf("expected shard %d carved to grow on Resize refill: before=%d after=%d", idx, carvedBefore, b.fastExt.shards[idx].carved)
	}
	assertFastCarvedMaskInvariant(t, b)

	// Shrink back and close on the lock-free fast path.
	if err := l.Resize(1024); err != nil {
		l.Close()
		t.Fatalf("shrink Resize failed: %v", err)
	}
	if atomic.LoadUint32(&l.state) != cowLeaseStateOpen {
		l.Close()
		t.Fatalf("shrink Resize unexpectedly changed state=%d", atomic.LoadUint32(&l.state))
	}
	l.Close()
}

func TestW5CowTxnCOWBudgetParallel64AcquireResizeCloseStress(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()

	const workers = 64
	const iters = 300
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var held [4]*COWExternalLease
			for i := 0; i < iters; i++ {
				// Hold multiple fast leases per goroutine to force shard carving & refills.
				for k := range held {
					l, err := b.AcquireExternal(uint64(1024 + ((id+i+k)%8)*1024))
					if err != nil {
						for j := 0; j < k; j++ {
							held[j].Close()
						}
						errCh <- err
						return
					}
					held[k] = l
				}
				v, err := b.AcquireExternalValue(4096)
				if err != nil {
					for _, l := range held {
						l.Close()
					}
					errCh <- err
					return
				}
				// Grow & shrink fast leases across refill boundaries.
				if err := held[0].Resize(16 << 10); err != nil {
					v.Close()
					for _, l := range held {
						l.Close()
					}
					errCh <- err
					return
				}
				if (id+i)%19 == 0 {
					// Occasional promotion past cowFastExtMaxLease.
					if err := held[1].Resize(cowFastExtMaxLease + 4096); err != nil {
						v.Close()
						for _, l := range held {
							l.Close()
						}
						errCh <- err
						return
					}
				} else {
					if err := held[1].Resize(24 << 10); err != nil {
						v.Close()
						for _, l := range held {
							l.Close()
						}
						errCh <- err
						return
					}
				}
				if (id+i)%29 == 0 {
					_ = b.Stats()
					_ = b.ExternalAllocationFitsWith(1024, held[0], held[1])
				}
				_ = held[0].Resize(2048)
				v.Close()
				// Race Close vs Close on held[2] periodically.
				if (id+i)%31 == 0 {
					var cwg sync.WaitGroup
					cwg.Add(1)
					go func(l *COWExternalLease) {
						defer cwg.Done()
						l.Close()
					}(held[2])
					held[2].Close()
					cwg.Wait()
					held[0].Close()
					held[1].Close()
					held[3].Close()
				} else {
					for _, l := range held {
						l.Close()
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	assertFastCarvedMaskInvariant(t, b)
	after := b.Stats()
	if after.ExternalBytes != 0 || after.ExternalLeases != 0 {
		t.Fatalf("external leak after 64-goroutine stress: %+v", after)
	}
	if after.TotalBytes != base.TotalBytes || after.ReservedBytes != base.ReservedBytes {
		t.Fatalf("accounting drift after 64-goroutine stress: base=%+v after=%+v", base, after)
	}
	if after.PeakBytes <= base.TotalBytes || after.PeakBytes > b.Limits().MaxTotalBytes {
		t.Fatalf("unexpected PeakBytes=%d (base=%d limit=%d)", after.PeakBytes, base.TotalBytes, b.Limits().MaxTotalBytes)
	}

	b.Close()
	if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
		t.Fatalf("leaked budget stats after Close: %+v", got)
	}
}
