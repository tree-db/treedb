package txnhistory

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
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

	var serialLeases, parLeases []*countedHistoryLease
	newTracked := func(leases *[]*countedHistoryLease) *History {
		h, err := New(ringSize, maxBytes, func(a, b, c, d, e uint64) (Lease, error) {
			l := new(countedHistoryLease)
			*leases = append(*leases, l)
			return l, nil
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return h
	}

	hSerial := newTracked(&serialLeases)
	hPar := newTracked(&parLeases)
	defer hSerial.Close()
	defer hPar.Close()

	// Align seeds so both histories share identical shard placement & probe chains.
	hPar.seed = hSerial.seed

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
		pS, errS := hSerial.PrepareEffects(entries, ranges, barrier, effs)
		pP, errP := hPar.PrepareEffects(entries, ranges, barrier, effs)
		if (errS != nil) != (errP != nil) {
			t.Fatalf("step %d prepare err mismatch: serial=%v par=%v", step, errS, errP)
		}
		if errS != nil {
			continue
		}
		if wantSizes != ([5]uint64{}) && len(serialLeases) != len(parLeases) {
			t.Fatalf("step %d lease count mismatch: serial=%d par=%d", step, len(serialLeases), len(parLeases))
		}
		if !hSerial.Install(pS, seq) || !hPar.IndexPreparedParallel(pP, seq, testParallelRunner) {
			t.Fatalf("step %d install failed", step)
		}

		if step%25 == 0 {
			verifyHistoryInvariants(t, hSerial)
			verifyHistoryInvariants(t, hPar)
			// Verify shard counts sum exactly to h.points.
			var sumS, sumP uint32
			for s := 0; s < latestShardCount; s++ {
				sumS += hSerial.shards[s].count
				sumP += hPar.shards[s].count
			}
			if int(sumS) != hSerial.points || int(sumP) != hPar.points || hSerial.points != hPar.points {
				t.Fatalf("step %d points mismatch: sumS=%d pointsS=%d sumP=%d pointsP=%d",
					step, sumS, hSerial.points, sumP, hPar.points)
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
			_, _, floor := hSerial.State()
			start := floor
			if seq > floor && rng.Intn(2) == 0 {
				start = floor + uint64(rng.Intn(int(seq-floor)))
			}
			cS, eS := hSerial.DependenciesChanged(start, deps)
			cP, eP := hPar.ValidateDependenciesParallel(start, deps, testParallelRunner)
			if cS != cP || !errors.Is(eS, eP) {
				t.Fatalf("step %d start=%d validate mismatch: serial=(%v,%v) par=(%v,%v)",
					step, start, cS, eS, cP, eP)
			}
		}
	}

	verifyHistoryInvariants(t, hSerial)
	verifyHistoryInvariants(t, hPar)

	// Confirm Close() drains every single lease without leaks.
	hSerial.Close()
	hPar.Close()
	for i, l := range serialLeases {
		if l.closes != 1 {
			t.Fatalf("serial lease[%d] closes=%d want 1", i, l.closes)
		}
	}
	for i, l := range parLeases {
		if l.closes != 1 {
			t.Fatalf("par lease[%d] closes=%d want 1", i, l.closes)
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

func TestShardedLatestIndexPreparedParallelNoSpeculativeEviction(t *testing.T) {
	const ringSize = 512
	h, err := New(ringSize, 8<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 2, Domain: 0, Interpretation: 1}
	indexMask := uint32(len(h.index) - 1)
	shardMask := h.shardMask // 63 (64-slot shard, max occupancy 63 leaving 1 sentinel)

	// Collect 64 distinct keys hashing to shard 0.
	keys := make([][]byte, 0, 64)
	for i := 0; len(keys) < 64 && i < 200000; i++ {
		k := []byte(fmt.Sprintf("nospec-s0-%d", i))
		fullHash := h.hashKey(ns, string(k))
		if (uint32(fullHash)&indexMask)>>h.shardShift == 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) < 64 {
		t.Fatalf("found only %d keys for shard 0, want 64", len(keys))
	}

	// Fill shard 0 to shardMask-2 = 61 entries.
	seq := uint64(0)
	for i := 0; i < int(shardMask)-2; i++ {
		seq++
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: keys[i]}})
		if err != nil || !h.Install(p, seq) {
			t.Fatalf("prefill %d failed: %v", i, err)
		}
	}
	if _, _, floor := h.State(); floor != 0 {
		t.Fatalf("prefill floor=%d want 0", floor)
	}

	// Two overwrites on a 61/63 shard (count+shardNeeded == 63 == shardMask) must NOT evict.
	seq++
	overwrites := []Effect{
		{Namespace: ns, Kind: PointEffect, Key: keys[0]},
		{Namespace: ns, Kind: PointEffect, Key: keys[1]},
	}
	p, err := h.PrepareEffects(nil, nil, false, overwrites)
	if err != nil || !h.IndexPreparedParallel(p, seq, testParallelRunner) {
		t.Fatalf("overwrite batch failed: %v", err)
	}
	if _, _, floor := h.State(); floor != 0 {
		t.Fatalf("speculative eviction on overwrites: floor=%d want 0", floor)
	}

	// Two brand-new inserts bringing shard 0 to exact max occupancy 63 == shardMask must NOT evict.
	seq++
	exactFit := []Effect{
		{Namespace: ns, Kind: PointEffect, Key: keys[shardMask-2]},
		{Namespace: ns, Kind: PointEffect, Key: keys[shardMask-1]},
	}
	p, err = h.PrepareEffects(nil, nil, false, exactFit)
	if err != nil || !h.IndexPreparedParallel(p, seq, testParallelRunner) {
		t.Fatalf("exact-fit batch failed: %v", err)
	}
	if _, _, floor := h.State(); floor != 0 {
		t.Fatalf("speculative eviction on exact-fit (63/64): floor=%d want 0", floor)
	}
	if h.shards[0].count != shardMask {
		t.Fatalf("shard 0 count=%d want %d", h.shards[0].count, shardMask)
	}

	// Two overwrites while shard 0 is ALREADY at exact max occupancy 63 must fall
	// back to Install cleanly without advancing floor.
	seq++
	p, err = h.PrepareEffects(nil, nil, false, overwrites)
	if err != nil || !h.IndexPreparedParallel(p, seq, testParallelRunner) {
		t.Fatalf("full-shard overwrite batch failed: %v", err)
	}
	if _, _, floor := h.State(); floor != 0 {
		t.Fatalf("speculative eviction on full-shard overwrites: floor=%d want 0", floor)
	}

	verifyHistoryInvariants(t, h)
}

func TestShardedLatestIndexPreparedParallelLargeDirect(t *testing.T) {
	// Test shard-parallel insertion directly on 256..4096 points by disabling
	// bulkChunks on a 16-shard ring (white-box check for W3 non-bulk paths).
	for _, nPoints := range []int{256, 1024, 4096} {
		t.Run(fmt.Sprintf("points=%d", nPoints), func(t *testing.T) {
			h, err := New(16384, 64<<20, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			h.bulkChunks = nil

			ns := Namespace{Kind: CollectionNamespace, Collection: 9, Domain: 2, Interpretation: 1}
			// Pre-intern ns so IndexPreparedParallel takes the parallel shard path
			// instead of falling back to serial Install for a brand-new namespace.
			h.internNamespace(ns)
			effs := make([]Effect, nPoints)
			for i := 0; i < nPoints; i++ {
				k := make([]byte, 16)
				copy(k, "paridx--")
				binary.BigEndian.PutUint64(k[8:], uint64(i))
				effs[i] = Effect{Namespace: ns, Kind: PointEffect, Key: k}
			}

			var runnerCalls atomic.Int64
			run := func(numTasks, totalWork int, fn func(taskIdx int)) {
				runnerCalls.Add(1)
				testParallelRunner(numTasks, totalWork, fn)
			}

			p, err := h.PrepareEffects(nil, nil, false, effs)
			if err != nil {
				t.Fatalf("PrepareEffects: %v", err)
			}
			if !h.IndexPreparedParallel(p, 1, run) {
				t.Fatal("IndexPreparedParallel returned false")
			}
			if runnerCalls.Load() == 0 {
				t.Fatal("expected IndexPreparedParallel to invoke parallel runner")
			}
			verifyHistoryInvariants(t, h)
			if h.points != nPoints {
				t.Fatalf("points=%d want %d", h.points, nPoints)
			}
			for i := 0; i < nPoints; i++ {
				if !h.PointChangedIn(0, ns, effs[i].Key) {
					t.Fatalf("key %d missing after parallel install", i)
				}
				if h.PointChangedIn(1, ns, effs[i].Key) {
					t.Fatalf("key %d falsely changed after seq 1", i)
				}
			}

			// Overwrite all keys at seq 2 via parallel runner.
			p2, err := h.PrepareEffects(nil, nil, false, effs)
			if err != nil {
				t.Fatalf("PrepareEffects 2: %v", err)
			}
			if !h.IndexPreparedParallel(p2, 2, run) {
				t.Fatal("IndexPreparedParallel 2 returned false")
			}
			verifyHistoryInvariants(t, h)
			if h.points != nPoints {
				t.Fatalf("post-overwrite points=%d want %d", h.points, nPoints)
			}
			if !h.PointChangedIn(1, ns, effs[0].Key) {
				t.Fatal("overwritten key missing at start=1")
			}
		})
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

	// Post-conversion ValidateDependenciesParallel and IndexPreparedParallel work cleanly.
	deps := []Dependency{
		{Namespace: ns, Kind: PointEffect, Key: otherKeys[0]},
		{Namespace: ns, Kind: PointEffect, Key: []byte("nonexistent-key")},
	}
	if ch, err := h.ValidateDependenciesParallel(0, deps, testParallelRunner); !ch || err != nil {
		t.Fatalf("post-conversion ValidateDependenciesParallel=(%v, %v) want (true, nil)", ch, err)
	}
	seq++
	p, err := h.PrepareEffects(nil, nil, false, []Effect{
		{Namespace: ns, Kind: PointEffect, Key: shard0Keys[0]},
		{Namespace: ns, Kind: PointEffect, Key: otherKeys[0]},
	})
	if err != nil || !h.IndexPreparedParallel(p, seq, testParallelRunner) {
		t.Fatalf("post-conversion IndexPreparedParallel failed: %v", err)
	}
	verifyHistoryInvariants(t, h)
}

func TestShardedLatestIndexPreparedParallelNamespaceSaturationParity(t *testing.T) {
	// At nsTableCap(n) == latestNSMask (32767), an uninterned namespace in a
	// batch triggers namespace compaction and FIFO eviction. Because
	// IndexPreparedParallel uses a read-only lookupNamespace pre-pass and falls
	// back directly to serial Install, both histories must match identically.
	const ringSize = 65536
	const maxBytes = 128 << 20
	nsCap := nsTableCap(ringSize) // latestNSMask (32767)

	hSerial, err := New(ringSize, maxBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hSerial.Close()
	hPar, err := New(ringSize, maxBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hPar.Close()
	hPar.seed = hSerial.seed

	nsFor := func(id uint64) Namespace {
		return Namespace{Kind: CollectionNamespace, Collection: id, Domain: 1, Interpretation: 1}
	}

	var eff [1]Effect
	key := []byte("ns-sat-k")
	for seq := uint64(1); seq <= uint64(nsCap); seq++ {
		eff[0] = Effect{Namespace: nsFor(seq), Kind: PointEffect, Key: key}
		pS, errS := hSerial.PrepareEffects(nil, nil, false, eff[:])
		if errS != nil || !hSerial.Install(pS, seq) {
			t.Fatalf("serial prefill seq=%d: %v", seq, errS)
		}
		pP, errP := hPar.PrepareEffects(nil, nil, false, eff[:])
		if errP != nil || !hPar.Install(pP, seq) {
			t.Fatalf("par prefill seq=%d: %v", seq, errP)
		}
	}
	if hSerial.nsLen != nsCap || hPar.nsLen != nsCap {
		t.Fatalf("expected saturated ns tables: serial=%d par=%d want=%d", hSerial.nsLen, hPar.nsLen, nsCap)
	}

	// Point 0 refreshes namespace 1 (whose prior record sits in the first
	// eviction chunk); point 1 introduces a brand-new uninterned namespace.
	nextSeq := uint64(nsCap + 1)
	batchEff := []Effect{
		{Namespace: nsFor(1), Kind: PointEffect, Key: []byte("refresh-ns-1")},
		{Namespace: nsFor(uint64(nsCap + 1)), Kind: PointEffect, Key: []byte("new-ns")},
	}
	pS, err := hSerial.PrepareEffects(nil, nil, false, batchEff)
	if err != nil || !hSerial.Install(pS, nextSeq) {
		t.Fatalf("serial install: %v", err)
	}
	pP, err := hPar.PrepareEffects(nil, nil, false, batchEff)
	if err != nil || !hPar.IndexPreparedParallel(pP, nextSeq, testParallelRunner) {
		t.Fatalf("parallel install: %v", err)
	}

	cntS, bytesS, floorS := hSerial.State()
	cntP, bytesP, floorP := hPar.State()
	if cntS != cntP || bytesS != bytesP || floorS != floorP {
		t.Fatalf("state mismatch: serial=(%d,%d,%d) par=(%d,%d,%d)", cntS, bytesS, floorS, cntP, bytesP, floorP)
	}
	if floorS == 0 {
		t.Fatal("expected namespace saturation eviction to advance floor")
	}
	if hSerial.nsLen != hPar.nsLen || hSerial.nsCompactions != hPar.nsCompactions {
		t.Fatalf("ns metadata mismatch: serial=(len=%d,comp=%d) par=(len=%d,comp=%d)",
			hSerial.nsLen, hSerial.nsCompactions, hPar.nsLen, hPar.nsCompactions)
	}
	for _, probe := range []struct {
		ns  Namespace
		key []byte
	}{
		{nsFor(1), []byte("refresh-ns-1")},
		{nsFor(uint64(nsCap + 1)), []byte("new-ns")},
		{nsFor(uint64(nsCap)), key},
		{nsFor(floorS + 1), key},
	} {
		if hSerial.PointChangedIn(floorS, probe.ns, probe.key) != hPar.PointChangedIn(floorS, probe.ns, probe.key) {
			t.Fatalf("lookup parity mismatch for ns=%+v key=%q", probe.ns, probe.key)
		}
	}
	if !hPar.PointChangedIn(floorS, nsFor(1), []byte("refresh-ns-1")) {
		t.Fatal("refreshed namespace 1 missing after saturation fallback")
	}
	if !hPar.PointChangedIn(floorS, nsFor(uint64(nsCap+1)), []byte("new-ns")) {
		t.Fatal("new namespace missing after saturation fallback")
	}
	verifyHistoryInvariants(t, hSerial)
	verifyHistoryInvariants(t, hPar)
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

		b.Run(fmt.Sprintf("PrepareAndIndexParallel_NoBulk/%d", batchSize), func(b *testing.B) {
			h, err := New(ringSize, 128<<20, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer h.Close()
			h.bulkChunks = nil
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p, err := h.PrepareEffects(nil, nil, false, effs)
				if err != nil || !h.IndexPreparedParallel(p, uint64(i+1), testParallelRunner) {
					b.Fatalf("PrepareAndIndexParallel %d failed: %v", i, err)
				}
			}
		})
	}
}
