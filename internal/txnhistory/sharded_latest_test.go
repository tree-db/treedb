package txnhistory

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/engine/batch"
)

func testParallelRunner(numTasks, totalWork int, fn func(taskIdx int)) {
	if numTasks <= 1 {
		for i := 0; i < numTasks; i++ {
			fn(i)
		}
		return
	}
	var wg sync.WaitGroup
	wg.Add(numTasks - 1)
	for i := 1; i < numTasks; i++ {
		idx := i
		go func() {
			defer wg.Done()
			fn(idx)
		}()
	}
	fn(0)
	wg.Wait()
}

func TestShardedLatestGeometryAndDisjointBits(t *testing.T) {
	// Small rings keep 1 shard for minimal overhead.
	for _, n := range []int{8, 16, 32, 64, 128, 256} {
		h, err := New(n, 1<<20, nil)
		if err != nil {
			t.Fatalf("New(%d): %v", n, err)
		}
		if h.numShards != 1 {
			t.Fatalf("n=%d numShards=%d want 1", n, h.numShards)
		}
		if int(h.shardMask)+1 != 2*n {
			t.Fatalf("n=%d shardCap=%d want %d", n, int(h.shardMask)+1, 2*n)
		}
		h.Close()
	}

	// Standard rings partition latest into 16 contiguous cache-local shards.
	for _, n := range []int{512, 1024, 4096, 65536} {
		h, err := New(n, 128<<20, nil)
		if err != nil {
			t.Fatalf("New(%d): %v", n, err)
		}
		if h.numShards != latestShardCount {
			t.Fatalf("n=%d numShards=%d want %d", n, h.numShards, latestShardCount)
		}
		wantShardCap := (2 * n) / latestShardCount
		if int(h.shardMask)+1 != wantShardCap {
			t.Fatalf("n=%d shardCap=%d want %d", n, int(h.shardMask)+1, wantShardCap)
		}
		if 1<<h.shardShift != wantShardCap {
			t.Fatalf("n=%d shardShift=%d want 1<<shift=%d", n, h.shardShift, wantShardCap)
		}
		// Shard bits [shardShift .. shardShift+3] must be disjoint from tag bits [52..63].
		if h.shardShift+4 > 52 {
			t.Fatalf("n=%d shard bits [%d..%d] overlap tag bits [52..63]", n, h.shardShift, h.shardShift+3)
		}
		// Every shard count struct must occupy its own 64B cache line.
		if sz := unsafe.Sizeof(latestShard{}); sz != 64 {
			t.Fatalf("sizeof(latestShard)=%d want 64", sz)
		}
		h.Close()
	}
}

func TestShardedLatestRandomizedEquivalenceAndAdmission(t *testing.T) {
	const ringSize = 1024
	const maxBytes = 16 << 20

	var leases []*countedHistoryLease
	h, err := New(ringSize, maxBytes, func(a, b, c, d, e uint64) (Lease, error) {
		l := new(countedHistoryLease)
		leases = append(leases, l)
		return l, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer h.Close()

	namespaces := []Namespace{
		{},
		{Kind: CatalogNamespace},
		{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1},
		{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
		{Kind: CollectionNamespace, Collection: 2, Domain: 0, Interpretation: 1},
	}

	rng := rand.New(rand.NewSource(2040))
	seq := uint64(0)

	for step := 0; step < 600; step++ {
		seq++
		op := rng.Intn(100)
		var effs []Effect
		var entries []batch.Entry
		var ranges []batch.DeleteRange
		barrier := false

		switch {
		case op < 45:
			// Single inline or native point.
			ns := namespaces[rng.Intn(len(namespaces))]
			key := []byte(fmt.Sprintf("k-%04d", rng.Intn(220)))
			if ns == (Namespace{}) {
				entries = []batch.Entry{{Type: batch.OpPut, Key: key}}
			} else {
				effs = []Effect{{Namespace: ns, Kind: PointEffect, Key: key}}
			}
		case op < 75:
			// Multi-point native batch (< 64 so indexed directly into 16-shard latest table).
			m := 2 + rng.Intn(24)
			effs = make([]Effect, m)
			for i := 0; i < m; i++ {
				ns := namespaces[rng.Intn(len(namespaces))]
				key := []byte(fmt.Sprintf("b-%04d", rng.Intn(300)))
				effs[i] = Effect{Namespace: ns, Kind: PointEffect, Key: key}
			}
		case op < 88:
			// Range effect.
			ns := namespaces[rng.Intn(len(namespaces))]
			lo := rng.Intn(200)
			hi := lo + 1 + rng.Intn(40)
			effs = []Effect{{
				Namespace: ns,
				Kind:      RangeEffect,
				Key:       []byte(fmt.Sprintf("k-%04d", lo)),
				End:       []byte(fmt.Sprintf("k-%04d", hi)),
			}}
		case op < 94:
			// Namespace barrier.
			ns := namespaces[rng.Intn(len(namespaces))]
			effs = []Effect{{Namespace: ns, Kind: BarrierEffect}}
		default:
			// Global raw barrier.
			barrier = true
		}

		// Verify exact PreparationAllocationSizes parity.
		wantSizes := PreparationAllocationSizes(ringSize, maxBytes, entries, ranges, barrier, effs)
		leasesBefore := len(leases)
		p, err := h.PrepareEffects(entries, ranges, barrier, effs)
		if err != nil {
			continue
		}
		if wantSizes == ([5]uint64{}) && len(leases) != leasesBefore {
			t.Fatalf("step %d unexpected lease alloc: before=%d after=%d", step, leasesBefore, len(leases))
		}
		if wantSizes != ([5]uint64{}) && len(leases) != leasesBefore+1 {
			t.Fatalf("step %d missing lease alloc: before=%d after=%d wantSizes=%v", step, leasesBefore, len(leases), wantSizes)
		}
		if !h.Install(p, seq) {
			t.Fatalf("step %d install failed", step)
		}

		if step%25 == 0 {
			verifyHistoryInvariants(t, h)
			// Verify shard counts sum exactly to h.points.
			var sum uint32
			for s := 0; s < int(h.numShards); s++ {
				sum += h.shards[s].count
			}
			if int(sum) != h.points {
				t.Fatalf("step %d points mismatch: sum=%d points=%d", step, sum, h.points)
			}

			// Validate randomized dependencies via both DependenciesChanged and ValidateDependenciesParallel.
			deps := make([]Dependency, 16)
			for i := range deps {
				ns := namespaces[rng.Intn(len(namespaces))]
				switch rng.Intn(3) {
				case 0:
					deps[i] = Dependency{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("k-%04d", rng.Intn(260)))}
				case 1:
					deps[i] = Dependency{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("b-%04d", rng.Intn(320)))}
				default:
					lo := rng.Intn(180)
					deps[i] = Dependency{Namespace: ns, Kind: RangeEffect, Key: []byte(fmt.Sprintf("k-%04d", lo)), End: []byte(fmt.Sprintf("k-%04d", lo+15))}
				}
			}
			_, _, floor := h.State()
			start := floor
			if seq > floor && rng.Intn(2) == 0 {
				start = floor + uint64(rng.Intn(int(seq-floor)))
			}
			cS, eS := h.DependenciesChanged(start, deps)
			cP, eP := h.ValidateDependenciesParallel(start, deps, testParallelRunner)
			if cS != cP || !errors.Is(eS, eP) {
				t.Fatalf("step %d start=%d validate mismatch: serial=(%v,%v) par=(%v,%v)",
					step, start, cS, eS, cP, eP)
			}
		}
	}

	verifyHistoryInvariants(t, h)

	// Confirm Close() drains every single lease without leaks.
	h.Close()
	for i, l := range leases {
		if l.closes != 1 {
			t.Fatalf("lease[%d] closes=%d want 1", i, l.closes)
		}
	}
}

func TestShardedLatestValidateDependenciesParallelEdgeCases(t *testing.T) {
	h, err := New(512, 8<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 5, Domain: 1, Interpretation: 1}
	installEffects(t, h, 1,
		Effect{Namespace: ns, Kind: PointEffect, Key: []byte("changed-key")},
		Effect{Namespace: ns, Kind: RangeEffect, Key: []byte("r-00"), End: []byte("r-99")},
	)

	// Empty dependencies -> false, nil.
	if ch, err := h.ValidateDependenciesParallel(0, nil, testParallelRunner); ch || err != nil {
		t.Fatalf("empty deps: (%v, %v)", ch, err)
	}

	// Changed before invalid -> must match DependenciesChanged (true, nil).
	depsChangedFirst := []Dependency{
		{Namespace: ns, Kind: PointEffect, Key: []byte("miss-1")},
		{Namespace: ns, Kind: PointEffect, Key: []byte("changed-key")},
		{Namespace: ns, Kind: 0}, // invalid after changed
	}
	for i := 0; i < 64; i++ {
		depsChangedFirst = append(depsChangedFirst, Dependency{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("miss-%d", i+2))})
	}
	cS, eS := h.DependenciesChanged(0, depsChangedFirst)
	cP, eP := h.ValidateDependenciesParallel(0, depsChangedFirst, testParallelRunner)
	if cS != true || eS != nil || cP != cS || eP != eS {
		t.Fatalf("changed-first mismatch: serial=(%v,%v) par=(%v,%v)", cS, eS, cP, eP)
	}

	// Invalid before changed -> must match DependenciesChanged (false, ErrInvalidEffect).
	depsInvalidFirst := make([]Dependency, 64)
	for i := range depsInvalidFirst {
		depsInvalidFirst[i] = Dependency{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("miss-%d", i))}
	}
	depsInvalidFirst[3] = Dependency{Namespace: ns, Kind: 0}
	depsInvalidFirst[45] = Dependency{Namespace: ns, Kind: PointEffect, Key: []byte("changed-key")}
	cS, eS = h.DependenciesChanged(0, depsInvalidFirst)
	cP, eP = h.ValidateDependenciesParallel(0, depsInvalidFirst, testParallelRunner)
	if cS != false || !errors.Is(eS, ErrInvalidEffect) || cP != cS || !errors.Is(eP, ErrInvalidEffect) {
		t.Fatalf("invalid-first mismatch: serial=(%v,%v) par=(%v,%v)", cS, eS, cP, eP)
	}

	// Range covered + barrier dependency.
	depsRange := make([]Dependency, 32)
	for i := range depsRange {
		depsRange[i] = Dependency{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("miss-%d", i))}
	}
	depsRange[29] = Dependency{Namespace: ns, Kind: PointEffect, Key: []byte("r-50")}
	if ch, err := h.ValidateDependenciesParallel(0, depsRange, testParallelRunner); !ch || err != nil {
		t.Fatalf("range-covered parallel: (%v, %v)", ch, err)
	}

	// Nil runner fallback.
	if ch, err := h.ValidateDependenciesParallel(0, depsRange, nil); !ch || err != nil {
		t.Fatalf("nil-runner fallback: (%v, %v)", ch, err)
	}

	// ErrTooOld check.
	h.Evict()
	if ch, err := h.ValidateDependenciesParallel(0, depsRange, testParallelRunner); ch || !errors.Is(err, ErrTooOld) {
		t.Fatalf("expired floor: (%v, %v) want ErrTooOld", ch, err)
	}
}

func TestShardedLatestValidateDependenciesParallelNilHistory(t *testing.T) {
	var h *History
	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1}

	// Single valid dependency.
	if ch, err := h.ValidateDependenciesParallel(0, []Dependency{
		{Namespace: ns, Kind: PointEffect, Key: []byte("a")},
	}, testParallelRunner); ch || err != nil {
		t.Fatalf("nil History single valid dep: (%v, %v) want (false, nil)", ch, err)
	}

	// Multiple valid dependencies (exercises the path that previously panicked on h.numShards).
	deps := []Dependency{
		{Namespace: ns, Kind: PointEffect, Key: []byte("a")},
		{Namespace: ns, Kind: RangeEffect, Key: []byte("b"), End: []byte("c")},
		{Namespace: ns, Kind: BarrierEffect},
		{Namespace: ns, Kind: CapacityBarrierEffect},
	}
	if ch, err := h.ValidateDependenciesParallel(0, deps, testParallelRunner); ch || err != nil {
		t.Fatalf("nil History multi valid deps: (%v, %v) want (false, nil)", ch, err)
	}

	// Invalid effect kind must return ErrInvalidEffect, matching DependenciesChanged.
	invalid := append(deps, Dependency{Namespace: ns, Kind: 0})
	if ch, err := h.ValidateDependenciesParallel(0, invalid, testParallelRunner); ch || !errors.Is(err, ErrInvalidEffect) {
		t.Fatalf("nil History invalid dep: (%v, %v) want (false, ErrInvalidEffect)", ch, err)
	}

	// Empty dependencies.
	if ch, err := h.ValidateDependenciesParallel(0, nil, testParallelRunner); ch || err != nil {
		t.Fatalf("nil History empty deps: (%v, %v) want (false, nil)", ch, err)
	}
}

func TestShardedLatestAdversarialSingleShardOverflowSafe(t *testing.T) {
	const ringSize = 512
	h, err := New(ringSize, 8<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
	indexMask := uint32(len(h.index) - 1)
	shardCap := int(h.shardMask) + 1 // 64

	// Find shardCap + 20 distinct keys that ALL hash to shard 0.
	wantKeys := shardCap + 20
	keys := make([][]byte, 0, wantKeys)
	for i := 0; len(keys) < wantKeys && i < 200000; i++ {
		k := []byte(fmt.Sprintf("adv-s0-%d", i))
		fullHash := h.hashKey(ns, string(k))
		globalHome := uint32(fullHash) & indexMask
		if (globalHome >> h.shardShift) == 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) < wantKeys {
		t.Fatalf("found only %d keys for shard 0, want %d", len(keys), wantKeys)
	}

	// Installing all of them must NEVER infinite-loop, evict unrelated FIFO
	// records, or break invariants: once shard 0 hits shardMask, the table
	// transitions in-place to 1-shard mode with zero evictions.
	for i, k := range keys {
		seq := uint64(i + 1)
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: k}})
		if err != nil || !h.Install(p, seq) {
			t.Fatalf("install %d failed: %v", i, err)
		}
	}
	verifyHistoryInvariants(t, h)
	if h.numShards != 1 {
		t.Fatalf("numShards=%d want 1 after shard overflow conversion", h.numShards)
	}
	_, _, floor := h.State()
	if floor != 0 {
		t.Fatalf("unexpected FIFO eviction on shard overflow: floor=%d want 0", floor)
	}
	// All keys must remain present.
	for i, k := range keys {
		if !h.PointChangedIn(0, ns, k) {
			t.Fatalf("key %d lost after shard overflow conversion", i)
		}
	}
}

func TestShardedLatestSkewedShardConversionNoPrematureEviction(t *testing.T) {
	// Matches production conditional history ring size (4096 records, 16 shards
	// of 512 slots each with max occupancy 511).
	const ringSize = 4096
	h, err := New(ringSize, 32<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
	indexMask := uint32(len(h.index) - 1)
	const otherCount = 3583
	const shard0Fill = 511
	const shard0Extra = 2 // 3583 + 511 + 2 = 4096 (exact ring capacity, 0 evictions)

	otherKeys := make([][]byte, 0, otherCount)
	shard0Keys := make([][]byte, 0, shard0Fill+shard0Extra)
	for i := 0; (len(otherKeys) < otherCount || len(shard0Keys) < shard0Fill+shard0Extra) && i < 200000; i++ {
		k := []byte(fmt.Sprintf("skew-%d", i))
		fullHash := h.hashKey(ns, string(k))
		s := (uint32(fullHash) & indexMask) >> h.shardShift
		if s == 0 {
			if len(shard0Keys) < shard0Fill+shard0Extra {
				shard0Keys = append(shard0Keys, k)
			}
		} else {
			if len(otherKeys) < otherCount {
				otherKeys = append(otherKeys, k)
			}
		}
	}
	if len(otherKeys) < otherCount || len(shard0Keys) < shard0Fill+shard0Extra {
		t.Fatalf("collected other=%d/%d shard0=%d/%d", len(otherKeys), otherCount, len(shard0Keys), shard0Fill+shard0Extra)
	}

	seq := uint64(0)
	// Insert 3,583 older records in shards 1..15.
	for _, k := range otherKeys {
		seq++
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: k}})
		if err != nil || !h.Install(p, seq) {
			t.Fatalf("install other seq=%d failed: %v", seq, err)
		}
	}
	// Fill shard 0 to its exact max occupancy (511/512).
	for i := 0; i < shard0Fill; i++ {
		seq++
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: shard0Keys[i]}})
		if err != nil || !h.Install(p, seq) {
			t.Fatalf("install shard0 seq=%d failed: %v", seq, err)
		}
	}
	if h.numShards != latestShardCount {
		t.Fatalf("expected %d shards before overflow, got %d", latestShardCount, h.numShards)
	}
	if h.shards[0].count != 511 {
		t.Fatalf("shard 0 count=%d want 511", h.shards[0].count)
	}

	// Insert 2 more distinct keys in shard 0 (total 4096 == ring capacity).
	// Must convert in-place to 1-shard with ZERO FIFO evictions and floor == 0.
	for i := shard0Fill; i < shard0Fill+shard0Extra; i++ {
		seq++
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: shard0Keys[i]}})
		if err != nil || !h.Install(p, seq) {
			t.Fatalf("install shard0 extra %d failed: %v", i, err)
		}
	}
	if h.numShards != 1 {
		t.Fatalf("numShards=%d want 1 after conversion", h.numShards)
	}
	count, _, floor := h.State()
	if count != ringSize || floor != 0 {
		t.Fatalf("state after conversion: count=%d want %d, floor=%d want 0", count, ringSize, floor)
	}
	// Unrelated conditional transaction opened at seq 0 must NOT see ErrTooOld.
	if err := h.Check(0); err != nil {
		t.Fatalf("Check(0)=%v want nil (no premature ErrTooOld)", err)
	}
	verifyHistoryInvariants(t, h)

	// Exact lookup parity for older records in other shards and all shard-0 keys.
	for i, k := range otherKeys {
		kSeq := uint64(i + 1)
		if !h.PointChangedIn(0, ns, k) || h.PointChangedIn(kSeq, ns, k) {
			t.Fatalf("other key %d lookup parity failed at seq=%d", i, kSeq)
		}
	}
	for i, k := range shard0Keys {
		kSeq := uint64(otherCount + i + 1)
		if !h.PointChangedIn(0, ns, k) || h.PointChangedIn(kSeq, ns, k) {
			t.Fatalf("shard0 key %d lookup parity failed at seq=%d", i, kSeq)
		}
	}

	// Post-conversion ValidateDependenciesParallel works cleanly.
	deps := []Dependency{
		{Namespace: ns, Kind: PointEffect, Key: otherKeys[0]},
		{Namespace: ns, Kind: PointEffect, Key: []byte("nonexistent-key")},
	}
	if ch, err := h.ValidateDependenciesParallel(0, deps, testParallelRunner); !ch || err != nil {
		t.Fatalf("post-conversion ValidateDependenciesParallel=(%v, %v) want (true, nil)", ch, err)
	}
	verifyHistoryInvariants(t, h)
}

func TestShardedLatestInlineShardOverflowConversion(t *testing.T) {
	const ringSize = 512
	h, err := New(ringSize, 8<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	indexMask := uint32(len(h.index) - 1)
	shardMask := h.shardMask // 63 (64-slot shard, max occupancy 63)
	wantKeys := int(shardMask) + 1
	keys := make([][]byte, 0, wantKeys)
	for i := 0; len(keys) < wantKeys && i < 200000; i++ {
		k := []byte(fmt.Sprintf("inl-s0-%d", i))
		fullHash := h.hashKey(Namespace{}, string(k))
		if (uint32(fullHash)&indexMask)>>h.shardShift == 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) < wantKeys {
		t.Fatalf("found only %d short raw keys for shard 0, want %d", len(keys), wantKeys)
	}

	// Fill shard 0 to exact shardMask occupancy through the inline raw write path.
	for i := 0; i < int(shardMask); i++ {
		seq := uint64(i + 1)
		p, err := h.Prepare([]batch.Entry{{Type: batch.OpPut, Key: keys[i]}}, nil, false)
		if err != nil {
			t.Fatalf("Prepare inline %d: %v", i, err)
		}
		if !h.pending.inline {
			t.Fatalf("expected inline preparation for key %q", keys[i])
		}
		if !h.Install(p, seq) {
			t.Fatalf("Install inline %d failed", i)
		}
	}
	if h.numShards != latestShardCount {
		t.Fatalf("expected %d shards before overflow, got %d", latestShardCount, h.numShards)
	}
	if h.shards[0].count != shardMask {
		t.Fatalf("shard 0 count=%d want %d", h.shards[0].count, shardMask)
	}
	if _, _, floor := h.State(); floor != 0 {
		t.Fatalf("prefill floor=%d want 0", floor)
	}

	// One more distinct short raw key in shard 0 triggers convertToSingleShard
	// inside the inline Install path with zero FIFO eviction.
	p, err := h.Prepare([]batch.Entry{{Type: batch.OpPut, Key: keys[shardMask]}}, nil, false)
	if err != nil {
		t.Fatalf("Prepare overflow inline: %v", err)
	}
	if !h.pending.inline {
		t.Fatalf("expected inline preparation for overflow key %q", keys[shardMask])
	}
	if !h.Install(p, uint64(wantKeys)) {
		t.Fatal("Install overflow inline failed")
	}

	if h.numShards != 1 {
		t.Fatalf("numShards=%d want 1 after inline shard overflow conversion", h.numShards)
	}
	count, _, floor := h.State()
	if count != wantKeys || floor != 0 {
		t.Fatalf("state after inline overflow: count=%d want %d, floor=%d want 0", count, wantKeys, floor)
	}
	verifyHistoryInvariants(t, h)
	for i, k := range keys {
		kSeq := uint64(i + 1)
		if !h.PointChanged(0, k) || h.PointChanged(kSeq, k) {
			t.Fatalf("key %d (%q) lookup parity failed at seq=%d", i, k, kSeq)
		}
	}
}

func BenchmarkTxnHistoryShardedOps(b *testing.B) {
	const ringSize = MaxJournalCapacity // 65536
	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}

	for _, batchSize := range []int{256, 1024, 4096} {
		keys := make([][]byte, batchSize)
		effs := make([]Effect, batchSize)
		for i := 0; i < batchSize; i++ {
			k := make([]byte, 16)
			copy(k, "bench---")
			binary.BigEndian.PutUint64(k[8:], uint64(i))
			keys[i] = k
			effs[i] = Effect{Namespace: ns, Kind: PointEffect, Key: k}
		}

		b.Run(fmt.Sprintf("ValidateCurrentDependencies/%d", batchSize), func(b *testing.B) {
			h, err := New(ringSize, 128<<20, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer h.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := h.ValidateCurrentDependencies(0, effs); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("DependenciesChanged_Miss/%d", batchSize), func(b *testing.B) {
			h, err := New(ringSize, 128<<20, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer h.Close()
			// Populate ring with single-point installs so keys sit in j.index (not bulkChunks).
			for i := 0; i < 16384; i++ {
				k := make([]byte, 16)
				copy(k, "old-----")
				binary.BigEndian.PutUint64(k[8:], uint64(i))
				p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: k}})
				if err != nil || !h.Install(p, uint64(i+1)) {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ch, err := h.DependenciesChanged(1000, effs)
				if ch || err != nil {
					b.Fatalf("unexpected (%v, %v)", ch, err)
				}
			}
		})

		b.Run(fmt.Sprintf("ValidateDepsParallel_Miss/%d", batchSize), func(b *testing.B) {
			h, err := New(ringSize, 128<<20, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer h.Close()
			for i := 0; i < 16384; i++ {
				k := make([]byte, 16)
				copy(k, "old-----")
				binary.BigEndian.PutUint64(k[8:], uint64(i))
				p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: k}})
				if err != nil || !h.Install(p, uint64(i+1)) {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ch, err := h.ValidateDependenciesParallel(1000, effs, testParallelRunner)
				if ch || err != nil {
					b.Fatalf("unexpected (%v, %v)", ch, err)
				}
			}
		})

		b.Run(fmt.Sprintf("PrepareAndInstall/%d", batchSize), func(b *testing.B) {
			h, err := New(ringSize, 128<<20, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer h.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p, err := h.PrepareEffects(nil, nil, false, effs)
				if err != nil || !h.Install(p, uint64(i+1)) {
					b.Fatalf("PrepareAndInstall %d failed: %v", i, err)
				}
			}
		})
	}
}
