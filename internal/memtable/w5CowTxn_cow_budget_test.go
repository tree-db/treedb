package memtable

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func TestW5CowTxnCOWBudgetTightBudgets(t *testing.T) {
	cases := []struct {
		name          string
		inFlight      uint64
		wantFastChunk uint64
		wantMaxLease  uint64
		wantMaxCarved uint64
	}{
		{name: "1MiB", inFlight: 1 << 20, wantFastChunk: 64 << 10, wantMaxLease: 32 << 10, wantMaxCarved: 256 << 10},
		{name: "2MiB", inFlight: 2 << 20, wantFastChunk: 64 << 10, wantMaxLease: 32 << 10, wantMaxCarved: 512 << 10},
		{name: "16MiB", inFlight: 16 << 20, wantFastChunk: 128 << 10, wantMaxLease: 32 << 10, wantMaxCarved: 4 << 20},
		{name: "64MiB", inFlight: 64 << 20, wantFastChunk: 256 << 10, wantMaxLease: 64 << 10, wantMaxCarved: 16 << 20},
		{name: "256MiB", inFlight: 256 << 20, wantFastChunk: 256 << 10, wantMaxLease: 64 << 10, wantMaxCarved: 32 << 20},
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
			if b.fastExt.maxLease != tc.wantMaxLease {
				b.Close()
				t.Fatalf("maxLease=%d, want %d", b.fastExt.maxLease, tc.wantMaxLease)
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
			if cowLeaseEpochOf(l1.state) == 0 {
				l1.Close()
				b.Close()
				t.Fatalf("expected fast-path lease on %s budget, got epoch=0", tc.name)
			}

			// Verify ExternalAllocationFitsWith accuracy with a live fast lease.
			overhead := COWAllocationCharge(uint64(unsafe.Sizeof(COWExternalLease{})))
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
	charge := b.fastExt.maxLease // 64 KiB on DefaultCOWLimits (256 KiB chunk = 4 * charge)

	// Carve bucket 7 with 1 chunk (256 KiB) and fill all 4 slots (256 KiB used).
	b.mu.Lock()
	s, ok := b.tryCarveFastShardLocked(shard, charge)
	if !ok {
		b.mu.Unlock()
		t.Fatal("initial carve failed")
	}
	b.mu.Unlock()
	for i := 0; i < 3; i++ {
		if !b.tryFastAcquire(s, charge) {
			t.Fatalf("tryFastAcquire(%d) failed", i)
		}
	}
	// Peak so far: 4 * charge (avail == 0, minAvail == 0 atomically!).
	// Release 2 leases so current in-use drops to 2 * charge while prior peak is 4 * charge.
	if !b.tryFastRelease(s, charge) || !b.tryFastRelease(s, charge) {
		t.Fatal("tryFastRelease failed")
	}

	// Refill shard directly (+chunk -> carved=2*chunk) while acquiring one charge lease
	// (current in-use becomes 3 * charge, still below prior peak of 4 * charge!).
	b.mu.Lock()
	if !b.refillFastShardLocked(s, charge, true) {
		b.mu.Unlock()
		t.Fatal("refillFastShardLocked failed")
	}
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)

	// Peak MUST still be exactly base.TotalBytes + 4*charge.
	wantPeak1 := base.TotalBytes + 4*charge
	if got := b.Stats(); got.PeakBytes != wantPeak1 {
		t.Fatalf("PeakBytes after refill=%d, want exact %d (diff=%d)", got.PeakBytes, wantPeak1, int64(got.PeakBytes)-int64(wantPeak1))
	}

	// Now acquire 3 more leases on the shard -> total live = 6 * charge.
	for i := 0; i < 3; i++ {
		if !b.tryFastAcquire(s, charge) {
			t.Fatalf("post-refill tryFastAcquire(%d) failed", i)
		}
	}
	wantPeak2 := base.TotalBytes + 6*charge
	if got := b.Stats(); got.PeakBytes != wantPeak2 {
		t.Fatalf("PeakBytes at new high=%d, want exact %d", got.PeakBytes, wantPeak2)
	}

	// Release all 6 leases and drain fast shards; PeakBytes MUST stay exact wantPeak2.
	for i := 0; i < 6; i++ {
		if !b.tryFastRelease(s, charge) {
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
	if cowLeaseEpochOf(l.state) == 0 {
		l.Close()
		t.Fatal("expected fast-path lease")
	}
	b.mu.Lock()
	s := b.fastExt.carvedShards[l.fastBucket]
	b.mu.Unlock()
	if s == nil || s.epoch != cowLeaseEpochOf(l.state) {
		l.Close()
		t.Fatal("missing active shard for fast lease")
	}

	// Consume remaining space on s using value leases on the exact same shard.
	var fillers []COWExternalLease
	for b.tryFastAcquire(s, 16<<10) {
		fillers = append(fillers, COWExternalLease{budget: b, charge: 16 << 10, state: s.epoch, fastBucket: s.bucket, embedded: true})
	}
	for b.tryFastAcquire(s, 1024) {
		fillers = append(fillers, COWExternalLease{budget: b, charge: 1024, state: s.epoch, fastBucket: s.bucket, embedded: true})
	}
	defer func() {
		for i := range fillers {
			fillers[i].Close()
		}
	}()

	b.mu.Lock()
	carvedBefore := s.carved
	b.mu.Unlock()
	// Resize l to 24 KiB (<= maxLease). It MUST refill s and stay on
	// the exact same shard epoch with state == cowLeaseStateOpen!
	if err := l.Resize(24 << 10); err != nil {
		l.Close()
		t.Fatalf("Resize(24KiB) failed: %v", err)
	}
	if cur := atomic.LoadUint32(&l.state); cowLeaseEpochOf(cur) != s.epoch || cowLeaseStateOf(cur) != cowLeaseStateOpen {
		l.Close()
		t.Fatalf("Resize demoted fast lease instead of refilling shard: epoch=%d (want %d) state=%d", cowLeaseEpochOf(cur), s.epoch, cowLeaseStateOf(cur))
	}
	b.mu.Lock()
	carvedAfter := s.carved
	b.mu.Unlock()
	if carvedAfter <= carvedBefore {
		l.Close()
		t.Fatalf("expected shard carved to grow on Resize refill: before=%d after=%d", carvedBefore, carvedAfter)
	}
	assertFastCarvedMaskInvariant(t, b)

	// Shrink back and close on the lock-free fast path.
	if err := l.Resize(1024); err != nil {
		l.Close()
		t.Fatalf("shrink Resize failed: %v", err)
	}
	if cowLeaseStateOf(atomic.LoadUint32(&l.state)) != cowLeaseStateOpen {
		l.Close()
		t.Fatalf("shrink Resize unexpectedly changed state=%d", cowLeaseStateOf(atomic.LoadUint32(&l.state)))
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
					// Occasional promotion past fast-shard maxLease.
					if err := held[1].Resize(b.fastExt.maxLease + 4096); err != nil {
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

func TestW5CowTxnCOWBudgetRefillLinearizablePeakPreservation(t *testing.T) {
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

	// Verify single-CAS linearizable peak accounting on zero-avail hit -> rebound ->
	// refill -> partial use -> higher peak -> drain (impossible to lose or overcount
	// peak because minAvail transitions atomically in the same CAS word as avail).
	base := b.Stats()
	const shard uint8 = 9
	chunk := b.fastExt.fastChunk
	unit := chunk / 4 // 64 KiB on DefaultCOWLimits

	b.mu.Lock()
	s, ok := b.carveNewFastShardLocked(shard, unit)
	if !ok {
		b.mu.Unlock()
		t.Fatal("initial carve failed")
	}
	b.mu.Unlock()

	// Drive avail to exact 0 (chunk peak), then release 3*unit so avail rebounds to 3*unit.
	for i := 0; i < 3; i++ {
		if !b.tryFastAcquire(s, unit) {
			t.Fatalf("tryFastAcquire(%d) failed", i)
		}
	}
	if st := s.state.Load(); (st&cowFastAvailMask) != 0 || ((st>>cowFastMinShift)&cowFastMinMask) != 0 {
		t.Fatalf("expected avail=0 and minAvail=0 atomically, got avail=%d minAvail=%d",
			st&cowFastAvailMask, (st>>cowFastMinShift)&cowFastMinMask)
	}
	for i := 0; i < 3; i++ {
		if !b.tryFastRelease(s, unit) {
			t.Fatalf("tryFastRelease(%d) failed", i)
		}
	}
	// Refill shard (+chunk) while taking 16 KiB: newAvail = 3*unit+chunk-16KiB,
	// newMin = min(0+chunk, newAvail) = chunk -> peak = 2*chunk - chunk = chunk preserved!
	b.mu.Lock()
	if !b.refillFastShardLocked(s, 16<<10, true) {
		b.mu.Unlock()
		t.Fatal("refillFastShardLocked failed")
	}
	b.mu.Unlock()
	wantAvail := 3*unit + chunk - (16 << 10)
	if st := s.state.Load(); (st&cowFastAvailMask) != wantAvail || ((st>>cowFastMinShift)&cowFastMinMask) != chunk {
		t.Fatalf("unexpected post-refill state: avail=%d (want %d) minAvail=%d (want %d)",
			st&cowFastAvailMask, wantAvail, (st>>cowFastMinShift)&cowFastMinMask, chunk)
	}
	if got := b.Stats().PeakBytes; got != base.TotalBytes+chunk {
		t.Fatalf("PeakBytes after zero-avail rebound+refill=%d, want exact %d", got, base.TotalBytes+chunk)
	}
	// Release both live leases (unit + 16 KiB) and drain.
	if !b.tryFastRelease(s, unit) || !b.tryFastRelease(s, 16<<10) {
		t.Fatal("final releases failed")
	}
	b.mu.Lock()
	b.drainFastShardsLocked()
	b.mu.Unlock()
	assertFastCarvedMaskInvariant(t, b)
	if got := b.Stats().PeakBytes; got != base.TotalBytes+chunk {
		t.Fatalf("PeakBytes after drain=%d, want exact %d", got, base.TotalBytes+chunk)
	}

	// Concurrent refill + acquire/release stress on a single shard under -race.
	b2, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b2.Close()
		if got := b2.Stats(); got.TotalBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 || got.ControlBytes != 0 {
			t.Fatalf("leaked b2 stats: %+v", got)
		}
	}()
	base2 := b2.Stats()
	const stressShard uint8 = 11
	b2.mu.Lock()
	stressS, ok := b2.carveNewFastShardLocked(stressShard, 16<<10)
	if !ok {
		b2.mu.Unlock()
		t.Fatal("stress carve failed")
	}
	b2.mu.Unlock()
	if !b2.tryFastRelease(stressS, 16<<10) {
		t.Fatal("stress initial release failed")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var maxObservedLive atomic.Uint64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if b2.tryFastAcquire(stressS, 8<<10) {
						if b2.tryFastAcquire(stressS, 16<<10) {
							b2.tryFastRelease(stressS, 16<<10)
						}
						b2.tryFastRelease(stressS, 8<<10)
					}
				}
			}
		}()
	}
	for r := 0; r < 5; r++ {
		b2.mu.Lock()
		ok := b2.refillFastShardLocked(stressS, 8<<10, true)
		b2.mu.Unlock()
		if ok {
			st := b2.Stats()
			for {
				prev := maxObservedLive.Load()
				if st.TotalBytes <= prev || maxObservedLive.CompareAndSwap(prev, st.TotalBytes) {
					break
				}
			}
			b2.tryFastRelease(stressS, 8<<10)
		}
	}
	close(stop)
	wg.Wait()

	b2.mu.Lock()
	maxCarved := stressS.carved
	b2.drainFastShardsLocked()
	b2.mu.Unlock()
	final2 := b2.Stats()
	if final2.PeakBytes < maxObservedLive.Load() {
		t.Fatalf("PeakBytes underreported: peak=%d < maxObservedLive=%d", final2.PeakBytes, maxObservedLive.Load())
	}
	if final2.PeakBytes > base2.TotalBytes+maxCarved {
		t.Fatalf("PeakBytes overreported: peak=%d > base(%d)+maxCarved(%d)", final2.PeakBytes, base2.TotalBytes, maxCarved)
	}
}
