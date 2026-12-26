package memtable

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/node"
)

func w11StandaloneBudgetLimits() COWLimits {
	return COWLimits{
		MaxViews:           1024,
		MaxGenerations:     64,
		MaxSources:         32,
		MaxResources:       256,
		MaxGenerationBytes: 256 << 20,
		MaxTotalBytes:      1 << 30,
		MaxRetiredBytes:    512 << 20,
		MaxInFlightBytes:   256 << 20,
	}
}

func TestW11_1_COWBudgetFastShardRotationUnderLongLivedLeases(t *testing.T) {
	b, err := NewCOWBudget(w11StandaloneBudgetLimits())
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

	// Pin > 20 MiB (> 5000 leases of 4 KiB) of long-lived leases across 64
	// concurrent goroutines in a StandaloneCOWMemtableLimits-sized budget,
	// reproducing Wave 10 P4 where 64 workers fill all 64 hash buckets past the
	// 16 MiB carved cap and starve Wave 10's static 255-slot pool to 0% hits.
	const pinWorkers = 64
	const pinsPerWorker = 90 // 64 * 90 = 5760 leases * 4 KiB = 22.5 MiB
	const pinnedCount = pinWorkers * pinsPerWorker
	const pinnedBytes = uint64(4 << 10)
	pinned := make([]COWExternalLease, pinnedCount)
	var pinWG sync.WaitGroup
	pinErrCh := make(chan error, pinWorkers)
	for w := 0; w < pinWorkers; w++ {
		pinWG.Add(1)
		go func(id int) {
			defer pinWG.Done()
			baseIdx := id * pinsPerWorker
			for i := 0; i < pinsPerWorker; i++ {
				l, err := b.AcquireExternalValue(pinnedBytes)
				if err != nil {
					pinErrCh <- err
					return
				}
				pinned[baseIdx+i] = l
			}
		}(w)
	}
	pinWG.Wait()
	close(pinErrCh)
	for err := range pinErrCh {
		for i := range pinned {
			pinned[i].Close()
		}
		t.Fatalf("pin long-lived lease: %v", err)
	}

	const workers = 64
	const iters = 400
	var totalOps atomic.Uint64
	var fastHits atomic.Uint64
	var fastResizes atomic.Uint64
	var resizeOps atomic.Uint64
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				v, err := b.AcquireExternalValue(256)
				if err != nil {
					errCh <- err
					return
				}
				totalOps.Add(1)
				if cowLeaseEpochOf(atomic.LoadUint32(&v.state)) != 0 {
					fastHits.Add(1)
				}
				v.Close()

				r, err := b.AcquireExternalResizableValue(512)
				if err != nil {
					errCh <- err
					return
				}
				totalOps.Add(1)
				if cowLeaseEpochOf(atomic.LoadUint32(&r.state)) != 0 {
					fastHits.Add(1)
				}
				// Exercise large-tier maxLease (64 KiB) with resizes up to 48 KiB.
				target := uint64(4096)
				if (id+i)%5 == 0 {
					target = 48 << 10
				}
				if err := r.Resize(target); err != nil {
					r.Close()
					errCh <- err
					return
				}
				resizeOps.Add(1)
				if cur := atomic.LoadUint32(&r.state); cowLeaseEpochOf(cur) != 0 && cowLeaseStateOf(cur) == cowLeaseStateOpen {
					fastResizes.Add(1)
				}
				if err := r.Resize(512); err != nil {
					r.Close()
					errCh <- err
					return
				}
				r.Close()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	hitRate := float64(fastHits.Load()) / float64(totalOps.Load())
	resizeHitRate := float64(fastResizes.Load()) / float64(resizeOps.Load())
	t.Logf("fast acquire hit rate = %.3f%% (%d/%d), fast resize hit rate = %.3f%% (%d/%d)",
		hitRate*100, fastHits.Load(), totalOps.Load(), resizeHitRate*100, fastResizes.Load(), resizeOps.Load())
	if hitRate < 0.99 {
		t.Fatalf("fast-shard hit rate = %.3f%%, want >= 99%% under >20 MiB pinned leases", hitRate*100)
	}
	if resizeHitRate < 0.99 {
		t.Fatalf("fast-shard resize hit rate = %.3f%%, want >= 99%% for <=48 KiB resizes", resizeHitRate*100)
	}

	assertFastCarvedMaskInvariant(t, b)
	mid := b.Stats()
	wantPinnedBytes := uint64(pinnedCount) * pinnedBytes
	if mid.ExternalBytes != wantPinnedBytes || mid.ExternalLeases != pinnedCount {
		t.Fatalf("pinned accounting drift: got ExternalBytes=%d ExternalLeases=%d, want %d / %d",
			mid.ExternalBytes, mid.ExternalLeases, wantPinnedBytes, pinnedCount)
	}

	for i := range pinned {
		pinned[i].Close()
	}
	assertFastCarvedMaskInvariant(t, b)
	after := b.Stats()
	if after.TotalBytes != base.ControlBytes || after.ControlBytes != base.ControlBytes ||
		after.ExternalBytes != 0 || after.ExternalLeases != 0 {
		t.Fatalf("accounting drift after releasing all leases: base=%+v after=%+v", base, after)
	}
}

func TestW11_1_COWBudgetControlBytesZeroLeakAcrossRotations(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()

	// Force > 500 shard rotations with staggered orphan closes, promotions, and
	// concurrent drainFastShardsForNeedLocked calls.
	const rotations = 600
	orphans := make([]*COWExternalLease, 0, rotations*2)
	seen := make(map[*cowFastExtShard]bool, rotations)

	for i := 0; i < rotations; i++ {
		bucket := uint8(i & cowFastExtShardMask)
		b.mu.Lock()
		s, ok := b.carveNewFastShardLocked(bucket, 256)
		if !ok || s == nil {
			b.mu.Unlock()
			t.Fatalf("rotation %d carveNewFastShardLocked failed", i)
		}
		if seen[s] {
			b.mu.Unlock()
			t.Fatalf("rotation %d ABA reuse detected on shard %p", i, s)
		}
		seen[s] = true
		if !b.tryFastAcquire(s, 512) {
			b.mu.Unlock()
			t.Fatalf("rotation %d second fast acquire failed", i)
		}
		lClose := &COWExternalLease{budget: b, charge: 256, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}
		lPromote := &COWExternalLease{budget: b, charge: 512, state: s.epoch, fastBucket: s.bucket, embedded: true, embeddedResize: true}
		orphans = append(orphans, lClose, lPromote)
		// Alternate between explicit rotation freeze and partial/full drains.
		switch i % 3 {
		case 0:
			b.freezeAndFoldShardLocked(s)
		case 1:
			b.drainFastShardsForNeedLocked(b.fastExt.fastChunk)
		default:
			b.drainFastShardsLocked()
		}
		b.mu.Unlock()

		// Staggered orphan closes & promotions mid-stream.
		if i > 10 && i%4 == 0 {
			idx := (i - 10) * 2
			if orphans[idx] != nil {
				orphans[idx].Close()
				orphans[idx] = nil
			}
			if orphans[idx+1] != nil {
				// Promote via Resize past maxLease, then close later.
				if err := orphans[idx+1].Resize(b.fastExt.maxLease + 4096); err != nil {
					t.Fatalf("rotation %d orphan promote Resize: %v", i, err)
				}
			}
		}
	}

	assertFastCarvedMaskInvariant(t, b)
	mid := b.Stats()
	if mid.ControlBytes <= base.ControlBytes {
		t.Fatalf("expected extra ControlBytes admitted across %d live rotated shards: base=%d mid=%d",
			rotations, base.ControlBytes, mid.ControlBytes)
	}

	// Concurrently close/promote remaining orphans while draining fast shards.
	stopDrainer := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case <-stopDrainer:
				return
			default:
				b.mu.Lock()
				b.drainFastShardsForNeedLocked(b.fastExt.fastChunk)
				b.mu.Unlock()
			}
		}
	}()

	var wg sync.WaitGroup
	const closeWorkers = 16
	for w := 0; w < closeWorkers; w++ {
		wg.Add(1)
		go func(start int) {
			defer wg.Done()
			for i := start; i < len(orphans); i += closeWorkers {
				l := orphans[i]
				if l == nil {
					continue
				}
				if i%2 == 1 {
					_ = l.Resize(1024)
				}
				l.Close()
			}
		}(w)
	}
	wg.Wait()
	close(stopDrainer)
	drainWG.Wait()

	assertFastCarvedMaskInvariant(t, b)
	atRest := b.Stats()
	if atRest.ControlBytes != base.ControlBytes || atRest.TotalBytes != base.ControlBytes ||
		atRest.ExternalBytes != 0 || atRest.ExternalLeases != 0 {
		t.Fatalf("ControlBytes or TotalBytes leaked after closing all %d rotated shards: base=%+v atRest=%+v",
			rotations, base, atRest)
	}

	// Keep a few active + rotated leases across b.Close(), then close them and
	// verify exact zero leak (metaCharge refunded strictly before releaseControlLocked).
	var postClose []COWExternalLease
	for i := 0; i < 80; i++ {
		l, err := b.AcquireExternalValue(4096)
		if err != nil {
			t.Fatalf("post-close prep lease %d: %v", i, err)
		}
		postClose = append(postClose, l)
		if i%2 == 0 {
			b.mu.Lock()
			b.drainFastShardsLocked()
			b.mu.Unlock()
		}
	}
	b.Close()
	for i := range postClose {
		postClose[i].Close()
	}

	final := b.Stats()
	if final.TotalBytes != 0 || final.ControlBytes != 0 || final.ExternalBytes != 0 || final.ExternalLeases != 0 {
		t.Fatalf("leaked budget stats after Close across rotations: %+v", final)
	}
	b.mu.Lock()
	liveShards, extraMeta, frozenCount := b.fastExt.liveShards, b.fastExt.extraMetaShards, b.fastExt.frozenCount
	b.mu.Unlock()
	if liveShards != 0 || extraMeta != 0 || frozenCount != 0 {
		t.Fatalf("leaked shard counters after Close: liveShards=%d extraMetaShards=%d frozenCount=%d", liveShards, extraMeta, frozenCount)
	}
}

func TestW11_1_COWBudgetFrozenOrphanRegistryZeroAllocAtMaxTotalBytes(t *testing.T) {
	// 1) Verify freezing > 300 orphan shards into intrusive frozenByBucket and
	//    unlinking them on Close performs ZERO dynamic registry allocations.
	//    testing.AllocsPerRun(runs, fn) executes fn once for warm-up and then
	//    runs times for measurement, so we pre-carve 64 distinct shards per round
	//    and advance an index on every call so every measured iteration executes
	//    a real freeze/Close transition.
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()
	const rounds = 5
	const n = rounds * cowFastExtShards // 320 shards (5 per bucket <= 16)
	orphans := make([]COWExternalLease, 0, n)
	roundShards := make([]*cowFastExtShard, cowFastExtShards)
	for round := 0; round < rounds; round++ {
		b.mu.Lock()
		for bucket := 0; bucket < cowFastExtShards; bucket++ {
			s, ok := b.carveNewFastShardLocked(uint8(bucket), 256)
			if !ok || s == nil {
				b.mu.Unlock()
				t.Fatalf("round %d carve bucket %d failed", round, bucket)
			}
			roundShards[bucket] = s
			orphans = append(orphans, COWExternalLease{budget: b, charge: 256, state: s.epoch, fastBucket: s.bucket, embedded: true})
		}
		b.mu.Unlock()

		freezeIdx := 0
		allocs := testing.AllocsPerRun(cowFastExtShards-1, func() {
			s := roundShards[freezeIdx]
			freezeIdx++
			b.mu.Lock()
			b.freezeAndFoldShardLocked(s)
			b.mu.Unlock()
		})
		if freezeIdx != cowFastExtShards {
			t.Fatalf("round %d freezeIdx=%d, want %d", round, freezeIdx, cowFastExtShards)
		}
		if allocs != 0 {
			t.Fatalf("round %d freezeAndFoldShardLocked allocated %.2f objects/run, want 0", round, allocs)
		}
	}
	assertFastCarvedMaskInvariant(t, b)
	closeIdx := 0
	closeAllocs := testing.AllocsPerRun(len(orphans)-1, func() {
		l := &orphans[closeIdx]
		closeIdx++
		l.Close()
	})
	if closeIdx != len(orphans) {
		t.Fatalf("closeIdx=%d, want %d", closeIdx, len(orphans))
	}
	if closeAllocs != 0 {
		t.Fatalf("frozen orphan Close allocated %.2f objects/run, want 0", closeAllocs)
	}
	assertFastCarvedMaskInvariant(t, b)
	if got := b.Stats(); got.ControlBytes != base.ControlBytes || got.TotalBytes != base.ControlBytes || got.ExternalLeases != 0 {
		t.Fatalf("accounting drift after %d zero-alloc freeze/close cycles: base=%+v got=%+v", n, base, got)
	}
	b.Close()
	if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalLeases != 0 {
		t.Fatalf("leaked budget stats after Close: %+v", got)
	}

	// 2) Verify drainFastShardsForNeedLocked and Close() right at exact MaxTotalBytes
	//    freeze live shards into frozenByBucket cleanly with 0 allocations and exact zero leak.
	tightLimits := DefaultCOWLimits()
	tightLimits.MaxTotalBytes = 2 << 20
	tightLimits.MaxInFlightBytes = 2 << 20
	tightLimits.MaxRetiredBytes = 2 << 20
	tightLimits.MaxGenerationBytes = 1 << 20
	tight, err := NewCOWBudget(tightLimits)
	if err != nil {
		t.Fatal(err)
	}
	// Carve 4 active buckets with live fast leases.
	var active [4]COWExternalLease
	tight.mu.Lock()
	for i := 0; i < len(active); i++ {
		s, ok := tight.carveNewFastShardLocked(uint8(i), 512)
		if !ok || s == nil {
			tight.mu.Unlock()
			t.Fatalf("tight carve bucket %d failed", i)
		}
		active[i] = COWExternalLease{budget: tight, charge: 512, state: s.epoch, fastBucket: s.bucket, embedded: true}
	}
	tight.mu.Unlock()

	// Fill exact remaining headroom up to MaxTotalBytes; this forces
	// drainFastShardsForNeedLocked to freeze active shards into frozenByBucket
	// right at MaxTotalBytes.
	used := tight.Stats().TotalBytes
	filler, err := tight.AcquireExternalValue(tightLimits.MaxTotalBytes - used)
	if err != nil {
		t.Fatalf("exact-MaxTotalBytes filler AcquireExternalValue: %v", err)
	}
	if got := tight.Stats().TotalBytes; got != tightLimits.MaxTotalBytes {
		filler.Close()
		t.Fatalf("TotalBytes=%d, want exact MaxTotalBytes=%d", got, tightLimits.MaxTotalBytes)
	}
	assertFastCarvedMaskInvariant(t, tight)

	// Close budget while right at MaxTotalBytes with frozen orphans still held.
	tight.Close()
	filler.Close()
	for i := range active {
		active[i].Close()
	}
	if got := tight.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
		t.Fatalf("leaked tight budget stats after Close at MaxTotalBytes: %+v", got)
	}
	tight.mu.Lock()
	if tight.fastExt.liveShards != 0 || tight.fastExt.extraMetaShards != 0 || tight.fastExt.frozenCount != 0 {
		tight.mu.Unlock()
		t.Fatalf("leaked tight shard counters: live=%d extra=%d frozen=%d",
			tight.fastExt.liveShards, tight.fastExt.extraMetaShards, tight.fastExt.frozenCount)
	}
	tight.mu.Unlock()
}

func TestW11_1_COWBudgetFrozenPerBucketCapBoundedAndRecoverable(t *testing.T) {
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

	const bucket uint8 = 7
	orphans := make([]COWExternalLease, 0, cowFastExtMaxFrozenPerBucket)
	for i := 0; i < cowFastExtMaxFrozenPerBucket; i++ {
		b.mu.Lock()
		s, ok := b.carveNewFastShardLocked(bucket, 256)
		if !ok || s == nil {
			b.mu.Unlock()
			t.Fatalf("carve #%d on bucket %d failed before cap %d", i, bucket, cowFastExtMaxFrozenPerBucket)
		}
		orphans = append(orphans, COWExternalLease{budget: b, charge: 256, state: s.epoch, fastBucket: s.bucket, embedded: true})
		b.freezeAndFoldShardLocked(s)
		b.mu.Unlock()
	}
	assertFastCarvedMaskInvariant(t, b)

	// Bucket 7 is now at exact cowFastExtMaxFrozenPerBucket (16): carving a 17th
	// shard on the same bucket must fail closed to keep unlink depth strictly <= 16.
	b.mu.Lock()
	if got := b.fastExt.frozenBucketCount[bucket]; got != cowFastExtMaxFrozenPerBucket {
		b.mu.Unlock()
		t.Fatalf("frozenBucketCount[%d]=%d, want %d", bucket, got, cowFastExtMaxFrozenPerBucket)
	}
	if s, ok := b.carveNewFastShardLocked(bucket, 256); ok || s != nil {
		b.mu.Unlock()
		t.Fatalf("carve past per-bucket frozen cap unexpectedly succeeded: shard=%p ok=%v", s, ok)
	}
	b.mu.Unlock()

	// Closing the oldest orphan (tail of the 16-entry intrusive list) drops
	// frozenBucketCount[7] to 15 and immediately restores fast-shard carving.
	orphans[0].Close()
	assertFastCarvedMaskInvariant(t, b)

	b.mu.Lock()
	if got := b.fastExt.frozenBucketCount[bucket]; got != cowFastExtMaxFrozenPerBucket-1 {
		b.mu.Unlock()
		t.Fatalf("frozenBucketCount[%d] after oldest close = %d, want %d", bucket, got, cowFastExtMaxFrozenPerBucket-1)
	}
	fresh, ok := b.carveNewFastShardLocked(bucket, 256)
	b.mu.Unlock()
	if !ok || fresh == nil {
		t.Fatalf("carve after freeing 1 frozen slot failed: shard=%p ok=%v", fresh, ok)
	}
	freshLease := COWExternalLease{budget: b, charge: 256, state: fresh.epoch, fastBucket: fresh.bucket, embedded: true}
	freshLease.Close()

	// Drain remaining orphans oldest-first and confirm exact rest accounting.
	for i := 1; i < len(orphans); i++ {
		orphans[i].Close()
	}
	assertFastCarvedMaskInvariant(t, b)
	if got := b.Stats(); got.TotalBytes != base.ControlBytes || got.ControlBytes != base.ControlBytes || got.ExternalLeases != 0 {
		t.Fatalf("accounting drift after oldest-first cleanup: base=%+v got=%+v", base, got)
	}
}

func TestW11_1_GenerationUsageAndPressureStatsParity(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.ControlBytes != 0 || got.ExternalLeases != 0 || got.Generations != 0 || got.Sources != 0 {
			t.Fatalf("leaked budget stats after Close: %+v", got)
		}
	}()

	// Nil safety on PressureStats.
	var nilBudget *COWBudget
	if got := nilBudget.PressureStats(); got != (COWStats{}) {
		t.Fatalf("nil.PressureStats()=%+v, want zero", got)
	}

	// Small budget without fastExt falls back cleanly to Stats().
	tinyLimits := DefaultCOWLimits()
	tinyLimits.MaxGenerationBytes = 64 << 10
	tinyLimits.MaxInFlightBytes = 64 << 10
	tinyLimits.MaxRetiredBytes = 64 << 10
	tinyLimits.MaxTotalBytes = 128 << 10
	tiny, err := NewCOWBudget(tinyLimits)
	if err != nil {
		t.Fatal(err)
	}
	if tiny.fastExt != nil {
		tiny.Close()
		t.Fatal("expected tiny budget to have fastExt == nil")
	}
	if ps, s := tiny.PressureStats(), tiny.Stats(); ps != s {
		tiny.Close()
		t.Fatalf("tiny PressureStats=%+v != Stats=%+v", ps, s)
	}
	tiny.Close()

	// Verify lock-free GenerationUsage parity with attached nativeSource across
	// NewNativeCOWWriter -> Prepare -> Cancel -> Prepare -> Publish -> Fork.
	w, err := b.NewNativeCOWWriter(256)
	if err != nil {
		t.Fatal(err)
	}
	r0 := cowTestPublish(t, w, []COWMutation{{Key: []byte("k0"), Value: []byte("v0"), Flags: node.FlagInline}})
	defer cowTestRelease(r0)

	assertGenUsageParity := func(label string, r *COWRoot) {
		t.Helper()
		got, err := r.GenerationUsage()
		if err != nil {
			t.Fatalf("%s GenerationUsage: %v", label, err)
		}
		b.mu.Lock()
		want := COWGenerationUsage{
			HistoryBytes:       r.generation.generationHistoryLocked(),
			PendingBytes:       r.generation.pendingLocked(),
			MaxGenerationBytes: b.limits.MaxGenerationBytes,
		}
		b.mu.Unlock()
		if got != want {
			t.Fatalf("%s GenerationUsage=%+v != locked=%+v", label, got, want)
		}
	}

	assertPressureBounds := func(label string) {
		t.Helper()
		ps := b.PressureStats()
		auth := b.Stats()
		if ps.TotalBytes < auth.TotalBytes {
			t.Fatalf("%s PressureStats.TotalBytes=%d < Stats.TotalBytes=%d", label, ps.TotalBytes, auth.TotalBytes)
		}
		if ps.ReservedBytes < auth.ReservedBytes {
			t.Fatalf("%s PressureStats.ReservedBytes=%d < Stats.ReservedBytes=%d", label, ps.ReservedBytes, auth.ReservedBytes)
		}
		if ps.ExternalBytes < auth.ExternalBytes {
			t.Fatalf("%s PressureStats.ExternalBytes=%d < Stats.ExternalBytes=%d", label, ps.ExternalBytes, auth.ExternalBytes)
		}
		if ps.HistoryBytes != auth.HistoryBytes || ps.DeferredBytes != auth.DeferredBytes ||
			ps.Generations != auth.Generations || ps.Sources != auth.Sources {
			t.Fatalf("%s PressureStats mismatch: ps=%+v auth=%+v", label, ps, auth)
		}
	}

	assertGenUsageParity("initial_native", r0)
	assertPressureBounds("initial_native")

	// Prepare -> check pending -> Cancel -> check zero pending.
	prep, err := w.Prepare([]COWMutation{{Key: []byte("k1"), Value: []byte("val1"), Flags: node.FlagInline}}, COWPrepareOptions{})
	if err != nil {
		t.Fatal(err)
	}
	assertGenUsageParity("during_prepare", r0)
	assertPressureBounds("during_prepare")
	ret := prep.Cancel()
	ret.Drain()
	assertGenUsageParity("after_cancel", r0)

	// Prepare -> Publish -> check history grew and pending cleared.
	r1 := cowTestPublish(t, w, []COWMutation{{Key: []byte("k2"), Value: []byte("val2"), Flags: node.FlagInline}})
	defer cowTestRelease(r1)
	assertGenUsageParity("after_publish", r1)
	assertPressureBounds("after_publish")

	// Verify PressureStats().Views stays in sync immediately after COWRoot.Acquire.
	v, err := r1.Acquire(0)
	if err != nil {
		t.Fatal(err)
	}
	if ps, auth := b.PressureStats(), b.Stats(); ps.Views != auth.Views || ps.Views != 1 {
		v.Close()
		t.Fatalf("after Acquire: PressureStats.Views=%d Stats.Views=%d, want 1", ps.Views, auth.Views)
	}
	v.Close()
	if ps, auth := b.PressureStats(), b.Stats(); ps.Views != auth.Views || ps.Views != 0 {
		t.Fatalf("after View.Close: PressureStats.Views=%d Stats.Views=%d, want 0", ps.Views, auth.Views)
	}

	// Fast lease carved -> PressureStats includes carved upper bound; after drain, exact parity.
	fl, err := b.AcquireExternalValue(4096)
	if err != nil {
		t.Fatal(err)
	}
	assertPressureBounds("with_fast_lease")
	b.mu.Lock()
	b.drainFastShardsLocked()
	b.mu.Unlock()
	psDrained := b.PressureStats()
	authDrained := b.Stats()
	if psDrained.TotalBytes != authDrained.TotalBytes || psDrained.ReservedBytes != authDrained.ReservedBytes ||
		psDrained.ExternalBytes != authDrained.ExternalBytes || psDrained.HistoryBytes != authDrained.HistoryBytes ||
		psDrained.DeferredBytes != authDrained.DeferredBytes || psDrained.Generations != authDrained.Generations ||
		psDrained.Sources != authDrained.Sources {
		fl.Close()
		t.Fatalf("after drain PressureStats=%+v != Stats=%+v", psDrained, authDrained)
	}
	fl.Close()

	// Concurrent stress: race lock-free GenerationUsage + PressureStats against
	// Prepare/Cancel, fast leases, and drains under -race.
	fork, err := ForkCOWWriter(r1)
	if err != nil {
		t.Fatal(err)
	}
	defer cowTestClose(fork)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					u, err := r1.GenerationUsage()
					if err != nil {
						errCh <- err
						return
					}
					if u.HistoryBytes == 0 || u.MaxGenerationBytes != b.Limits().MaxGenerationBytes {
						errCh <- errors.New("corrupt GenerationUsage")
						return
					}
					ps := b.PressureStats()
					if ps.TotalBytes == 0 || ps.Generations < 1 {
						errCh <- errors.New("corrupt PressureStats")
						return
					}
				}
			}
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					l, err := b.AcquireExternalResizableValue(512)
					if err == nil {
						_ = l.Resize(4096)
						l.Close()
					}
				}
			}
		}()
	}
	for iter := 0; iter < 100; iter++ {
		p, err := fork.Prepare([]COWMutation{{Key: []byte("k3"), Value: []byte("tmp"), Flags: node.FlagInline}}, COWPrepareOptions{})
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
		if iter%7 == 0 {
			b.mu.Lock()
			b.drainFastShardsLocked()
			b.mu.Unlock()
		}
		r := p.Cancel()
		r.Drain()
	}
	close(stop)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	assertGenUsageParity("post_concurrent", r1)
	assertPressureBounds("post_concurrent")

	cowTestClose(w)
	// Verify GenerationUsage returns ErrCOWClosed after budget Close.
	b.Close()
	if got, err := r1.GenerationUsage(); !errors.Is(err, ErrCOWClosed) || got != (COWGenerationUsage{}) {
		t.Fatalf("GenerationUsage after Close: got=%+v err=%v, want ErrCOWClosed", got, err)
	}
}

func BenchmarkW11_1_COWBudgetParallel64With20MiBLongLivedLeases(b *testing.B) {
	budget, err := NewCOWBudget(w11StandaloneBudgetLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()

	// Pin 22.5 MiB (64 workers x 90 x 4 KiB = 5760 leases) concurrently across
	// all 64 hash buckets, reproducing Wave 10 P4's generation-retained leases
	// that filled all 16 MiB of carved shards and starved the static pool.
	const pinWorkers = 64
	const pinsPerWorker = 90
	pinned := make([]COWExternalLease, pinWorkers*pinsPerWorker)
	var pinWG sync.WaitGroup
	pinErrCh := make(chan error, pinWorkers)
	for w := 0; w < pinWorkers; w++ {
		pinWG.Add(1)
		go func(id int) {
			defer pinWG.Done()
			baseIdx := id * pinsPerWorker
			for i := 0; i < pinsPerWorker; i++ {
				l, err := budget.AcquireExternalValue(4 << 10)
				if err != nil {
					pinErrCh <- err
					return
				}
				pinned[baseIdx+i] = l
			}
		}(w)
	}
	pinWG.Wait()
	close(pinErrCh)
	for err := range pinErrCh {
		for i := range pinned {
			pinned[i].Close()
		}
		b.Fatal(err)
	}
	defer func() {
		for i := range pinned {
			pinned[i].Close()
		}
	}()

	p := (64 + runtime.GOMAXPROCS(0) - 1) / runtime.GOMAXPROCS(0)
	b.Run("AcquireResizeClose_c64", func(b *testing.B) {
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternalResizableValue(256)
				if err != nil {
					b.Error(err)
					return
				}
				if err := l.Resize(4096); err != nil {
					l.Close()
					b.Error(err)
					return
				}
				if err := l.Resize(256); err != nil {
					l.Close()
					b.Error(err)
					return
				}
				l.Close()
			}
		})
	})

	b.Run("AcquireValueClose_c64", func(b *testing.B) {
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternalValue(256)
				if err != nil {
					b.Error(err)
					return
				}
				l.Close()
			}
		})
	})

	b.Run("GenerationUsage_c64", func(b *testing.B) {
		w, err := budget.NewNativeCOWWriter(256)
		if err != nil {
			b.Fatal(err)
		}
		prep, err := w.Prepare([]COWMutation{{Key: []byte("k"), Value: []byte("v"), Flags: node.FlagInline}}, COWPrepareOptions{})
		if err != nil {
			wret := w.Close()
			wret.Drain()
			b.Fatal(err)
		}
		root := prep.Publish()
		defer func() {
			rret := root.Release()
			rret.Drain()
			wret := w.Close()
			wret.Drain()
		}()
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := root.GenerationUsage(); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})

	b.Run("PressureStats_c64", func(b *testing.B) {
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				s := budget.PressureStats()
				if s.TotalBytes == 0 {
					b.Error("unexpected zero TotalBytes")
					return
				}
			}
		})
	})
}
