package db

import (
	"math"
	"sync"
	"testing"

	"treedb.dev/internal/pager"
)

func TestPhysicalRootRewriteCertificatesInvalidateOnRetirementAndIncarnation(t *testing.T) {
	var d DB
	p1 := &pager.Pager{}
	p2 := &pager.Pager{}

	// Physical rewrite A(10) -> B(20) at commitSeq 12 (A was live at <= 11).
	d.applyPhysicalRootRewriteCommit(p1, []uint64{10}, map[uint64]uint64{10: 20}, 12)
	if !d.IsPhysicalRootRewrite(p1, 10, 10, 20) {
		t.Fatal("expected A(seq=10) -> B to be certified")
	}
	if !d.IsPhysicalRootRewrite(p1, 10, 11, 20) {
		t.Fatal("expected A(seq=11) -> B to be certified")
	}
	// A later incarnation of page 10 observed at seq=12 must NOT match.
	if d.IsPhysicalRootRewrite(p1, 10, 12, 20) {
		t.Fatal("expected reused page A(seq=12) -> B to be rejected")
	}
	// Different pager must NOT match.
	if d.IsPhysicalRootRewrite(p2, 10, 10, 20) {
		t.Fatal("expected different pager to be rejected")
	}

	// Chained physical rewrite B(20) -> C(30) at commitSeq 15 collapses A -> C
	// while preserving A's original [minBaseCommitSeq, fromCommitSeq] interval.
	d.applyPhysicalRootRewriteCommit(p1, []uint64{20}, map[uint64]uint64{20: 30}, 15)
	if !d.IsPhysicalRootRewrite(p1, 10, 11, 30) {
		t.Fatal("expected chained A(seq=11) -> C to be certified")
	}
	if d.IsPhysicalRootRewrite(p1, 10, 12, 30) {
		t.Fatal("expected chained A(seq=12) -> C to preserve original fromCommitSeq bound")
	}
	if !d.IsPhysicalRootRewrite(p1, 20, 14, 30) {
		t.Fatal("expected B(seq=14) -> C to be certified")
	}
	if d.IsPhysicalRootRewrite(p1, 10, 10, 20) {
		t.Fatal("expected superseded A -> B to no longer be certified")
	}

	// Logical commit retiring C(30) immediately invalidates both A -> C and B -> C
	// before page 30 can be reclaimed or reused by the freelist allocator.
	d.applyPhysicalRootRewriteCommit(p1, []uint64{30}, nil, 16)
	if d.IsPhysicalRootRewrite(p1, 10, 10, 30) {
		t.Fatal("expected A -> C to be invalidated when C is retired")
	}
	if d.IsPhysicalRootRewrite(p1, 20, 14, 30) {
		t.Fatal("expected B -> C to be invalidated when C is retired")
	}
	if d.physicalRootRewritesActive.Load() {
		t.Fatal("expected physicalRootRewritesActive=false after all certificates invalidated")
	}
}

func TestPhysicalRootRewriteRejectsStaleSourceIncarnationAfterLogicalRetirement(t *testing.T) {
	var d DB
	p := &pager.Pager{}

	// Suppose a domain observed page A(42) at baseCommitSeq=10.
	// A logical commit retires A(42) at commitSeq=11.
	d.applyPhysicalRootRewriteCommit(p, []uint64{42}, nil, 11)
	// Later, allocator reuses page 42 for different contents and a physical
	// rewrite replaces A(42) -> C(99) at commitSeq=20.
	d.applyPhysicalRootRewriteCommit(p, []uint64{42}, map[uint64]uint64{42: 99}, 20)

	// The pre-retirement domain (baseCommitSeq=10) MUST be rejected.
	if d.IsPhysicalRootRewrite(p, 42, 10, 99) {
		t.Fatal("expected pre-retirement baseCommitSeq=10 to be rejected after retirement at seq=11")
	}
	if d.IsPhysicalRootRewrite(p, 42, 11, 99) {
		t.Fatal("expected retirement-boundary baseCommitSeq=11 to be rejected")
	}
	// A domain that observed the new incarnation (e.g. seq=12..19) is valid.
	if !d.IsPhysicalRootRewrite(p, 42, 12, 99) {
		t.Fatal("expected post-retirement baseCommitSeq=12 to be certified")
	}
	if !d.IsPhysicalRootRewrite(p, 42, 19, 99) {
		t.Fatal("expected post-retirement baseCommitSeq=19 to be certified")
	}
	// A later reuse of 42 after seq=20 is rejected.
	if d.IsPhysicalRootRewrite(p, 42, 20, 99) {
		t.Fatal("expected post-rewrite baseCommitSeq=20 to be rejected")
	}
}

func TestPhysicalRootRewriteRetiredOverflowEvictsOldestEpochs(t *testing.T) {
	var d DB
	p := &pager.Pager{}

	// Fill retired tracking with two distinct epochs:
	//   - old half at commitSeq=10
	//   - recent half at commitSeq=100
	half := maxPhysicalRootRetiredEntries / 2
	oldBatch := make([]uint64, half)
	recentBatch := make([]uint64, half)
	for i := 0; i < half; i++ {
		oldBatch[i] = uint64(1000 + i)
		recentBatch[i] = uint64(100000 + i)
	}
	d.applyPhysicalRootRewriteCommit(p, oldBatch, nil, 10)
	d.applyPhysicalRootRewriteCommit(p, recentBatch, nil, 100)

	// One more retired page at commitSeq=200 triggers partial eviction.
	// Only the oldest epoch (seq=10) should advance the floor; seq=100 stays
	// intact so a domain observing a never-retired live root at seq=150 still
	// matches a subsequent physical rewrite.
	d.applyPhysicalRootRewriteCommit(p, []uint64{999999}, nil, 200)

	if d.physicalRootRetiredFloor != 10 {
		t.Fatalf("physicalRootRetiredFloor=%d, want 10", d.physicalRootRetiredFloor)
	}
	if got := len(d.physicalRootRetiredSeq); got > maxPhysicalRootRetiredEntries {
		t.Fatalf("physicalRootRetiredSeq len=%d exceeds cap %d", got, maxPhysicalRootRetiredEntries)
	}

	// Physically rewrite:
	//   - page 1000 (retired at seq=10, evicted into floor=10) -> 500000
	//   - page 100000 (still tracked at seq=100) -> 500001
	//   - page 777777 (never retired) -> 500002
	d.applyPhysicalRootRewriteCommit(p, []uint64{1000, 100000, 777777}, map[uint64]uint64{
		1000:   500000,
		100000: 500001,
		777777: 500002,
	}, 210)

	// Pre-eviction-floor domain for evicted page 1000 MUST be rejected.
	if d.IsPhysicalRootRewrite(p, 1000, 10, 500000) {
		t.Fatal("expected pre-floor domain for evicted page 1000 to be rejected")
	}
	if !d.IsPhysicalRootRewrite(p, 1000, 11, 500000) {
		t.Fatal("expected post-floor domain for page 1000 to be certified")
	}
	// Exact per-page retirement for page 100000 MUST still reject seq=100 and accept seq=101.
	if d.IsPhysicalRootRewrite(p, 100000, 100, 500001) {
		t.Fatal("expected pre-retirement domain for page 100000 to be rejected")
	}
	if !d.IsPhysicalRootRewrite(p, 100000, 101, 500001) {
		t.Fatal("expected post-retirement domain for page 100000 to be certified")
	}
	// Unrelated live root observed at seq=150 (after old floor=10, before burst commitSeq=200)
	// MUST stay certified instead of failing closed due to a full-map floor jump.
	if !d.IsPhysicalRootRewrite(p, 777777, 150, 500002) {
		t.Fatal("expected live root 777777 observed at seq=150 to remain certified")
	}
}

func TestPhysicalRootRewriteRetiredSingleHugeCommitDoesNotReOverflow(t *testing.T) {
	var d DB
	p := &pager.Pager{}

	// A single commit retiring >= maxPhysicalRootRetiredEntries distinct pages
	// must advance floor to commitSeq=500 and leave the map empty rather than
	// overflowing the cap and re-triggering on commitSeq=501.
	huge := make([]uint64, maxPhysicalRootRetiredEntries+1024)
	for i := range huge {
		huge[i] = uint64(1 + i)
	}
	d.applyPhysicalRootRewriteCommit(p, huge, nil, 500)
	if d.physicalRootRetiredFloor != 500 {
		t.Fatalf("physicalRootRetiredFloor=%d, want 500", d.physicalRootRetiredFloor)
	}
	if len(d.physicalRootRetiredSeq) != 0 {
		t.Fatalf("expected empty retired map after single huge commit, got %d", len(d.physicalRootRetiredSeq))
	}

	// Next commit retiring 1 page at commitSeq=501 must NOT advance the floor.
	d.applyPhysicalRootRewriteCommit(p, []uint64{42}, nil, 501)
	if d.physicalRootRetiredFloor != 500 {
		t.Fatalf("unexpected second floor advance: got %d, want 500", d.physicalRootRetiredFloor)
	}
	if len(d.physicalRootRetiredSeq) != 1 {
		t.Fatalf("expected 1 tracked retired page at seq=501, got %d", len(d.physicalRootRetiredSeq))
	}

	// Stale commitSeq <= floor must not re-insert redundant entries.
	d.applyPhysicalRootRewriteCommit(p, []uint64{99, 100}, nil, 500)
	if len(d.physicalRootRetiredSeq) != 1 {
		t.Fatalf("expected stale seq<=floor commit to skip inserts, got %d", len(d.physicalRootRetiredSeq))
	}
}

func TestPhysicalRootRewriteRetiredDuplicatesDoNotTriggerEviction(t *testing.T) {
	var d DB
	p := &pager.Pager{}

	// Fill the map to capacity with distinct entries at seq=10.
	base := make([]uint64, maxPhysicalRootRetiredEntries)
	for i := range base {
		base[i] = uint64(10 + i)
	}
	d.applyPhysicalRootRewriteCommit(p, base, nil, 10)

	// Commit with duplicate already-tracked PIDs at seq=20 must not evict or bump floor.
	dups := []uint64{10, 10, 10, 11, 11, 12, 0, 0}
	d.applyPhysicalRootRewriteCommit(p, dups, nil, 20)
	if d.physicalRootRetiredFloor != 0 {
		t.Fatalf("unexpected floor advance on duplicate PIDs: got %d, want 0", d.physicalRootRetiredFloor)
	}
	if got := len(d.physicalRootRetiredSeq); got != maxPhysicalRootRetiredEntries {
		t.Fatalf("retired map len=%d, want %d", got, maxPhysicalRootRetiredEntries)
	}
	if d.physicalRootRetiredSeq[10] != 20 {
		t.Fatalf("expected duplicate PID 10 seq to update to 20, got %d", d.physicalRootRetiredSeq[10])
	}
}

func TestPhysicalRootRewriteTableOverflowRetainsNewestCertificates(t *testing.T) {
	var d DB
	p := &pager.Pager{}

	// Insert maxPhysicalRootRewriteEntries old certificates at commitSeq=100.
	oldRelocs := make(map[uint64]uint64, maxPhysicalRootRewriteEntries)
	for i := 0; i < maxPhysicalRootRewriteEntries; i++ {
		oldRelocs[uint64(10+i)] = uint64(100000 + i)
	}
	d.applyPhysicalRootRewriteCommit(p, nil, oldRelocs, 100)

	// Add 16 brand-new certificates at commitSeq=200. Overflow must evict the
	// oldest certificates rather than wiping the newly published ones.
	newRelocs := make(map[uint64]uint64, 16)
	for i := 0; i < 16; i++ {
		newRelocs[uint64(200000+i)] = uint64(300000 + i)
	}
	d.applyPhysicalRootRewriteCommit(p, nil, newRelocs, 200)

	if got := len(d.physicalRootRewrites); got > maxPhysicalRootRewriteEntries {
		t.Fatalf("physicalRootRewrites len=%d exceeds cap %d", got, maxPhysicalRootRewriteEntries)
	}
	for oldRoot, newRoot := range newRelocs {
		if !d.IsPhysicalRootRewrite(p, oldRoot, 199, newRoot) {
			t.Fatalf("expected newly published cert %d -> %d to survive overflow eviction", oldRoot, newRoot)
		}
	}
	if len(d.physicalRootRewrites) > maxPhysicalRootRewriteEntries/2+len(newRelocs) {
		t.Fatalf("expected oldest certificates to be evicted down to half cap + new batch, got %d", len(d.physicalRootRewrites))
	}

	// Verify reverse index stays consistent with surviving entries.
	liveRefs := 0
	for liveRoot, olds := range d.physicalRootRewritesByLive {
		for _, oldRoot := range olds {
			entry, ok := d.physicalRootRewrites[oldRoot]
			if !ok || entry.newRootID != liveRoot {
				t.Fatalf("inconsistent reverse index: live=%d old=%d entry=%+v ok=%v", liveRoot, oldRoot, entry, ok)
			}
			liveRefs++
		}
	}
	if liveRefs != len(d.physicalRootRewrites) {
		t.Fatalf("reverse index ref count=%d, want %d", liveRefs, len(d.physicalRootRewrites))
	}

	// Retiring one of the surviving targets invalidates its certificate cleanly.
	d.applyPhysicalRootRewriteCommit(p, []uint64{300000}, nil, 201)
	if d.IsPhysicalRootRewrite(p, 200000, 199, 300000) {
		t.Fatal("expected retiring 300000 to invalidate surviving certificate 200000 -> 300000")
	}
}

func TestPhysicalRootRewriteOverlappingRelocationsAreDeterministic(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		var d DB
		p := &pager.Pager{}

		// Prior certificate 5 -> 10 at seq=10.
		d.applyPhysicalRootRewriteCommit(p, []uint64{5}, map[uint64]uint64{5: 10}, 10)
		// Same-batch overlapping chain {10: 20, 20: 30} at seq=20.
		d.applyPhysicalRootRewriteCommit(p, []uint64{10, 20}, map[uint64]uint64{10: 20, 20: 30}, 20)

		if !d.IsPhysicalRootRewrite(p, 5, 9, 20) {
			t.Fatalf("iter %d: expected 5 -> 20 to be certified", iter)
		}
		if !d.IsPhysicalRootRewrite(p, 10, 19, 20) {
			t.Fatalf("iter %d: expected 10 -> 20 to be certified", iter)
		}
		if !d.IsPhysicalRootRewrite(p, 20, 19, 30) {
			t.Fatalf("iter %d: expected 20 -> 30 to be certified", iter)
		}
		if d.IsPhysicalRootRewrite(p, 10, 20, 20) {
			t.Fatalf("iter %d: expected reused 10(seq=20) -> 20 to be rejected", iter)
		}
	}

	for iter := 0; iter < 50; iter++ {
		var d DB
		p := &pager.Pager{}
		d.applyPhysicalRootRewriteCommit(p, []uint64{5}, map[uint64]uint64{5: 10}, 10)
		// Same-batch swap {10: 20, 20: 10} at seq=20.
		d.applyPhysicalRootRewriteCommit(p, nil, map[uint64]uint64{10: 20, 20: 10}, 20)

		if !d.IsPhysicalRootRewrite(p, 5, 9, 20) {
			t.Fatalf("swap iter %d: expected 5 -> 20 to be certified", iter)
		}
		if !d.IsPhysicalRootRewrite(p, 10, 19, 20) {
			t.Fatalf("swap iter %d: expected 10 -> 20 to be certified", iter)
		}
		if !d.IsPhysicalRootRewrite(p, 20, 19, 10) {
			t.Fatalf("swap iter %d: expected 20 -> 10 to be certified", iter)
		}
	}
}

func TestPhysicalRootRewriteResetAndMaxUint64Floor(t *testing.T) {
	var d DB
	p1 := &pager.Pager{}
	p2 := &pager.Pager{}

	d.applyPhysicalRootRewriteCommit(p1, []uint64{10}, map[uint64]uint64{10: 20}, 12)
	if !d.physicalRootRewritesActive.Load() {
		t.Fatal("expected active=true before pager reset")
	}
	// Resetting for same pager is a no-op.
	d.resetPhysicalRootRewritesLocked(p1)
	if !d.IsPhysicalRootRewrite(p1, 10, 11, 20) {
		t.Fatal("expected same-pager reset to preserve certificates")
	}
	// Resetting for a new pager (online vacuum swap) clears old state immediately.
	d.resetPhysicalRootRewritesLocked(p2)
	if d.physicalRootRewritesActive.Load() {
		t.Fatal("expected active=false after new-pager reset")
	}
	if d.physicalRootRewritesPager != p2 || d.physicalRootRewrites != nil || d.physicalRootRewritesByLive != nil || d.physicalRootRetiredSeq != nil {
		t.Fatal("expected old-pager maps and pointer to be cleared immediately on swap")
	}

	// Floor at math.MaxUint64 must fail closed without uint64 wraparound.
	d.physicalRootRetiredFloor = math.MaxUint64
	d.applyPhysicalRootRewriteCommit(p2, []uint64{10}, map[uint64]uint64{10: 20}, math.MaxUint64)
	if d.IsPhysicalRootRewrite(p2, 10, 0, 20) || d.IsPhysicalRootRewrite(p2, 10, math.MaxUint64-1, 20) {
		t.Fatal("expected math.MaxUint64 floor to fail closed without wraparound")
	}
}

func TestPhysicalRootRewriteConcurrentStress(t *testing.T) {
	var d DB
	p := &pager.Pager{}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 200; i++ {
			d.applyPhysicalRootRewriteCommit(p, []uint64{i}, map[uint64]uint64{i: i + 1000}, i*2)
		}
	}()
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 200; i++ {
			_ = d.IsPhysicalRootRewrite(p, i, i*2-1, i+1000)
		}
	}()
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 20; i++ {
			d.mu.Lock()
			d.resetPhysicalRootRewritesLocked(&pager.Pager{})
			d.mu.Unlock()
		}
	}()
	wg.Wait()
}
