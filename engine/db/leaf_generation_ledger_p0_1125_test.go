package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"weak"

	"treedb.dev/internal/crc"
)

func TestLeafGenerationLedger_P0_1125_SubtreeCacheCannotPoisonLedgerOrDeleteLiveGen(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(ll)
	defer func() {
		_ = ll.Close()
		_ = d.Close()
	}()

	// Write enough keys into gen1, rotate leaf log, write more keys into gen2.
	val := bytes.Repeat([]byte("p0-1125-val-"), 16)
	b := d.NewBatch().(*Batch)
	for i := 0; i < 64; i++ {
		if err := b.Set([]byte(fmt.Sprintf("g1/%04d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	if err := ll.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	b = d.NewBatch().(*Batch)
	for i := 0; i < 64; i++ {
		if err := b.Set([]byte(fmt.Sprintf("g2/%04d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	// Rotate once more so gen1 and gen2 are both sealed and eligible for GC evaluation.
	if err := ll.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf #2: %v", err)
	}
	if err := d.Set([]byte("g3/0001"), val); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Poison the non-reallocation-safe subtree cache with a bogus deleted genID
	// (omitting all real live generations) on every root page.
	snap := d.AcquireSnapshot()
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil {
		t.Fatal("missing snapshot leaf generations")
	}
	userRoot := snap.state.RootPageID
	sysRoot := snap.state.SystemRootPageID
	liveGenIDs := make([]uint64, 0, len(snap.state.LeafGenerations.Generations))
	for gid := range snap.state.LeafGenerations.Generations {
		liveGenIDs = append(liveGenIDs, gid)
	}
	_ = snap.Close()
	if len(liveGenIDs) < 2 {
		t.Fatalf("expected >=2 active generations, got %v", liveGenIDs)
	}

	poison := leafGenerationSubtreeStats{
		999999: {LivePages: 1, LiveBytes: 128},
	}
	d.storeLeafGenerationSubtreeStats(userRoot, poison)
	if sysRoot != 0 {
		d.storeLeafGenerationSubtreeStats(sysRoot, poison)
	}

	// 1. LeafGenerationPlan must ignore the poisoned subtree cache when seeding
	// leaf_gen_ledger.meta (either leaving the ledger unseeded or without 999999).
	if _, err := d.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{}); err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	if l := d.existingLeafGenerationLedger(); l != nil {
		l.mu.RLock()
		_, hasBogus := l.totals[999999]
		l.mu.RUnlock()
		if hasBogus {
			t.Fatal("LeafGenerationPlan seeded bogus deleted gen 999999 from stale subtree cache")
		}
	}
	// Explicitly verify a pre-existing valid ledger is not overwritten by a cached scan.
	preLedger := d.leafGenerationLedger()
	preLedger.invalidate()
	if _, err := d.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{}); err != nil {
		t.Fatalf("LeafGenerationPlan #2: %v", err)
	}
	preLedger.mu.RLock()
	stillInvalid := !preLedger.valid
	_, hasBogus2 := preLedger.totals[999999]
	preLedger.mu.RUnlock()
	if hasBogus2 || !stillInvalid {
		t.Fatalf("expected poisoned LeafGenerationPlan not to seed ledger, got valid=%v bogus=%v", !stillInvalid, hasBogus2)
	}

	// 2. CompactStoragePlan must likewise ignore the poisoned subtree cache.
	if l := d.existingLeafGenerationLedger(); l != nil {
		l.invalidate()
	}
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if l := d.existingLeafGenerationLedger(); l != nil {
		l.mu.RLock()
		_, hasBogus := l.totals[999999]
		nTotals := len(l.totals)
		l.mu.RUnlock()
		if hasBogus {
			t.Fatal("CompactStoragePlan seeded bogus deleted gen 999999 from stale subtree cache")
		}
		if nTotals == 0 {
			t.Fatal("expected real live generations seeded in ledger")
		}
	}

	// 3. LeafGenerationGC must preserve every live generation (none deleted).
	gcStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC(DryRun): %v", err)
	}
	if gcStats.GenerationsEligible != 0 {
		t.Fatalf("expected 0 eligible generations with live data in all sealed gens, got %+v", gcStats)
	}
}

func TestLeafGenerationLedger_P0_1125_SeedForViewAndManifestPublishInvalidate(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := leafGenerationLedgerBasis{
		commitSeq:                  10,
		userRootPageID:             100,
		systemRootPageID:           200,
		leafGenerationStateVersion: 5,
		manifestRevision:           20,
		incarnation:                inc,
	}
	view := &leafGenerationView{
		Generations: map[uint64]leafGenerationViewGeneration{
			1: {State: leafGenerationStateSealed},
		},
	}

	// seedForView must reject totals containing a generation absent from view.
	l := newLeafGenerationLedger()
	l.seedForView(basis, view, map[uint64]leafGenerationLiveTotals{
		1: {LivePages: 10, LiveBytes: 1000},
		2: {LivePages: 5, LiveBytes: 500},
	})
	if l.valid {
		t.Fatal("expected seedForView to refuse totals containing generation absent from active view")
	}

	// Valid seed succeeds.
	l.seedForView(basis, view, map[uint64]leafGenerationLiveTotals{
		1: {LivePages: 10, LiveBytes: 1000},
	})
	if !l.valid {
		t.Fatal("expected seedForView to accept totals matching active view")
	}

	// advanceLeafGenerationLedgerManifestPublish must invalidate immediately when
	// a generation in l.totals disappears from newState.LeafGenerations.
	d := &DB{}
	leafGenerationLedgers.Store(weak.Make(d), l)
	defer leafGenerationLedgers.Delete(weak.Make(d))
	d.indexOuterLeavesInValueLog = true
	oldState := &DBState{
		CommitSeq:        10,
		RootPageID:       100,
		SystemRootPageID: 200,
		LeafGenerations:  view,
	}
	emptyView := &leafGenerationView{Generations: map[uint64]leafGenerationViewGeneration{}}
	newState := &DBState{
		CommitSeq:                  10,
		RootPageID:                 100,
		SystemRootPageID:           200,
		LeafGenerationStateVersion: 6,
		LeafGenerations:            emptyView,
	}
	d.advanceLeafGenerationLedgerManifestPublish(oldState, newState, &leafGenerationManifest{ManifestRevision: 21})
	if l.valid {
		t.Fatal("expected advanceLeafGenerationLedgerManifestPublish to invalidate when live gen disappears from view")
	}
}

func TestLeafGenerationResumeSession_P0_1125_ReuseEpochAndManifestRevision(t *testing.T) {
	s := newLeafGenerationResumeSession()
	idx := &indexGen{}
	s.idx = idx

	// onReusePage must advance reuseEpoch even when hasEntries is false.
	before := s.reuseEpoch.Load()
	s.onReusePage(42)
	if s.reuseEpoch.Load() <= before {
		t.Fatal("expected onReusePage to increment reuseEpoch when session is empty")
	}

	// syncPlanManifestRevision must drop cached plan entries on revision change.
	s.syncPlanManifestRevision(10)
	if !s.storePlanIfEpochAndRev(idx, 100, 1, leafGenerationSubtreeStats{27210: {LivePages: 40, LiveBytes: 1000}}, true, s.reuseEpoch.Load(), true, 10) {
		t.Fatal("storePlanIfEpochAndRev(rev=10) failed")
	}
	// Concurrent stale rev=9 store must be rejected under s.mu.
	if s.storePlanIfEpochAndRev(idx, 101, 1, leafGenerationSubtreeStats{27210: {LivePages: 1, LiveBytes: 10}}, true, s.reuseEpoch.Load(), true, 9) {
		t.Fatal("expected storePlanIfEpochAndRev to reject stale manifest revision")
	}
	// Stale reuseEpoch store must be rejected under s.mu.
	if s.storePlanIfEpochAndRev(idx, 102, 1, leafGenerationSubtreeStats{27210: {LivePages: 1, LiveBytes: 10}}, true, s.reuseEpoch.Load()-1, true, 10) {
		t.Fatal("expected storePlanIfEpochAndRev to reject stale reuseEpoch")
	}
	if _, ok := s.loadPlanForRev(idx, 100, true, 10); !ok {
		t.Fatal("expected plan hit before manifest revision change")
	}
	if _, ok := s.loadPlanForRev(idx, 100, true, 11); ok {
		t.Fatal("expected loadPlanForRev to reject mismatched manifest revision")
	}
	// An older snapshot (rev=9) must NOT evict rev=10 resume entries.
	s.syncPlanManifestRevision(9)
	if _, ok := s.loadPlanForRev(idx, 100, true, 10); !ok {
		t.Fatal("expected older syncPlanManifestRevision(9) to preserve rev=10 entries")
	}
	s.syncPlanManifestRevision(11)
	if _, ok := s.loadPlanForRev(idx, 100, true, 11); ok {
		t.Fatal("expected plan entry cleared after manifest revision change")
	}
}

func TestLeafGenerationLedger_P0_1125_RejectsLegacyVersion1Sidecar(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := leafGenerationLedgerBasis{
		commitSeq:                  10,
		userRootPageID:             100,
		systemRootPageID:           200,
		leafGenerationStateVersion: 1,
		manifestRevision:           1,
		incarnation:                inc,
	}
	blob, ok := encodeLeafGenerationLedger(basis, 10, map[uint64]leafGenerationLiveTotals{
		1: {LivePages: 5, LiveBytes: 500},
	}, nil)
	if !ok {
		t.Fatal("encodeLeafGenerationLedger failed")
	}
	// Downgrade version header from 2 -> 1 and recompute CRC.
	legacy := append([]byte(nil), blob...)
	binary.LittleEndian.PutUint32(legacy[8:12], 1)
	binary.LittleEndian.PutUint32(legacy[len(legacy)-4:], crc.Checksum(legacy[:len(legacy)-4]))
	if _, _, _, _, err := decodeLeafGenerationLedger(legacy); err == nil {
		t.Fatal("expected decodeLeafGenerationLedger to reject legacy version 1 sidecar")
	}
}
