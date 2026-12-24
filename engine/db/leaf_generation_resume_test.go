package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"treedb.dev/internal/freelist"
	"treedb.dev/internal/pager"
)

func openLeafGenerationResumeTestDB(t *testing.T, disablePostPinReuse bool) (*DB, *rewriteWriter, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		DisablePostPinReuse:        disablePostPinReuse,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open(DisablePostPinReuse=%v): %v", disablePostPinReuse, err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	t.Cleanup(func() { closeNoErr(t, leafLog) })
	t.Cleanup(func() { closeNoErr(t, db) })
	return db, leafLog, dir
}

func TestLeafGenerationResumeSession_BoundsAndReuseInvalidation(t *testing.T) {
	p1, err := pager.Open(filepath.Join(t.TempDir(), "idx1.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager1 open: %v", err)
	}
	defer func() { _ = p1.Close() }()
	if err := p1.Truncate(6); err != nil {
		t.Fatalf("p1.Truncate: %v", err)
	}
	a1 := freelist.New(p1, 0)
	if err := a1.EnableCOWV1(freelist.MustNewFreelistGenerationV1(1, 6, []uint64{3}, nil), freelist.NewReservationLedger()); err != nil {
		t.Fatalf("a1 EnableCOWV1: %v", err)
	}
	idx1 := newIndexGen(1, p1, a1, nil)

	p2, err := pager.Open(filepath.Join(t.TempDir(), "idx2.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager2 open: %v", err)
	}
	defer func() { _ = p2.Close() }()
	if err := p2.Truncate(2); err != nil {
		t.Fatalf("p2.Truncate: %v", err)
	}
	a2 := freelist.New(p2, 0)
	if err := a2.EnableCOWV1(freelist.MustNewFreelistGenerationV1(1, 2, nil, nil), freelist.NewReservationLedger()); err != nil {
		t.Fatalf("a2 EnableCOWV1: %v", err)
	}
	idx2 := newIndexGen(2, p2, a2, nil)

	db := &DB{}
	db.idx.Store(idx1)
	s := db.leafGenerationResumeSession()
	if !s.prepareForIndexGen(db, idx1, false) {
		t.Fatal("expected prepareForIndexGen to succeed for COW idx1")
	}

	// Verify raw sorted unique leafFileIDs canonicalization and defensive copy.
	input := []uint32{9, 2, 5, 2, 9, 0}
	if !s.storeGC(idx1, 100, 1, input) {
		t.Fatal("expected storeGC to insert entry")
	}
	input[0] = 999
	gotIDs, ok := s.loadGC(idx1, 100)
	if !ok {
		t.Fatal("expected loadGC hit for page 100")
	}
	wantIDs := []uint32{2, 5, 9}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("loadGC(100)=%v want %v", gotIDs, wantIDs)
	}

	// Verify synchronous SetOnReusePage eviction on recycled pageID.
	planStats := leafGenerationSubtreeStats{7: {LivePages: 3, LiveBytes: 1200}}
	if !s.storePlan(idx1, 100, 1, planStats) {
		t.Fatal("expected storePlan to insert entry")
	}
	s.onReusePage(100)
	if _, ok := s.loadGC(idx1, 100); ok {
		t.Fatal("expected onReusePage to evict GC entry 100")
	}
	if _, ok := s.loadPlan(idx1, 100); ok {
		t.Fatal("expected onReusePage to evict Plan entry 100")
	}

	// Verify real Allocator.SetOnReusePage callback fires synchronously on reuse.
	// Page 3 starts in the free set of idx1; store it in both GC and Plan memos,
	// then allocate page 3 via a1.Alloc(3) and assert synchronous eviction.
	const reusedID = uint64(3)
	if !s.storeGC(idx1, reusedID, 1, []uint32{42}) {
		t.Fatalf("expected storeGC(%d) to insert", reusedID)
	}
	if !s.storePlan(idx1, reusedID, 1, leafGenerationSubtreeStats{42: {LivePages: 1, LiveBytes: 128}}) {
		t.Fatalf("expected storePlan(%d) to insert", reusedID)
	}
	gotReused, err := a1.Alloc(reusedID)
	if err != nil {
		t.Fatalf("a1.Alloc(%d): %v", reusedID, err)
	}
	if gotReused != reusedID {
		t.Fatalf("a1.Alloc(%d)=%d, want %d", reusedID, gotReused, reusedID)
	}
	if _, ok := s.loadGC(idx1, reusedID); ok {
		t.Fatalf("expected Allocator.SetOnReusePage to synchronously evict GC entry %d", reusedID)
	}
	if _, ok := s.loadPlan(idx1, reusedID); ok {
		t.Fatalf("expected Allocator.SetOnReusePage to synchronously evict Plan entry %d", reusedID)
	}

	// Verify strict entry and byte caps (<= 16,384 entries, <= 2 MiB) and
	// depth-0/1 ability to evict depth-2 entries when full.
	for i := uint64(0); i < maxLeafGenerationResumeEntries+500; i++ {
		_ = s.storeGC(idx1, 1000+i, 2, []uint32{uint32(i%64 + 1)})
	}
	entries, totalBytes := s.stats()
	if entries > maxLeafGenerationResumeEntries {
		t.Fatalf("entries=%d exceeds cap %d", entries, maxLeafGenerationResumeEntries)
	}
	if totalBytes > maxLeafGenerationResumeBytes {
		t.Fatalf("totalBytes=%d exceeds cap %d", totalBytes, maxLeafGenerationResumeBytes)
	}
	if !s.storeGC(idx1, 50, 0, []uint32{1, 2, 3}) {
		t.Fatal("expected depth-0 parent insert to evict depth-2 entry when full")
	}
	if entries, totalBytes = s.stats(); entries > maxLeafGenerationResumeEntries || totalBytes > maxLeafGenerationResumeBytes {
		t.Fatalf("post-evict bounds violated: entries=%d bytes=%d", entries, totalBytes)
	}

	// Verify indexGen cutover clears all entries automatically.
	db.idx.Store(idx2)
	if !s.prepareForIndexGen(db, idx2, false) {
		t.Fatal("expected prepareForIndexGen to succeed for idx2")
	}
	entries, totalBytes = s.stats()
	if entries != 0 || totalBytes != 0 {
		t.Fatalf("expected cutover to clear session, got entries=%d bytes=%d", entries, totalBytes)
	}
	if _, ok := s.loadGC(idx1, 50); ok {
		t.Fatal("expected old idx1 entry inaccessible after cutover to idx2")
	}
}

func TestLeafGenerationGC_ResumesAcrossTightBudgetsAndConcurrentWrites(t *testing.T) {
	for _, disablePostPinReuse := range []bool{false, true} {
		name := "PostPinEnabled"
		if disablePostPinReuse {
			name = "PostPinDisabled"
		}
		t.Run(name, func(t *testing.T) {
			db, leafLog, dir := openLeafGenerationResumeTestDB(t, disablePostPinReuse)
			ctx := context.Background()

			const (
				numCollections = 64
				deadGenCount   = 40
				colKeyCount    = 128
				pageBudget     = 50
			)

			// 1. Create 64 live collections with enough entries per collection
			// to produce multi-page trees exceeding the 50-page slice budget.
			colValues := make(map[string]map[string][]byte, numCollections)
			sysDescriptors := make(map[string][]byte, numCollections)
			for c := 0; c < numCollections; c++ {
				if c%16 == 0 {
					if err := leafLog.rotateLeaf(); err != nil {
						t.Fatalf("rotateLeaf col %d: %v", c, err)
					}
				}
				prefix := fmt.Sprintf("c%02d", c)
				kvs := make([]any, 0, colKeyCount*2)
				expected := make(map[string][]byte, colKeyCount)
				for i := 0; i < colKeyCount; i++ {
					k := fmt.Sprintf("%s/k-%04d", prefix, i)
					v := bytes.Repeat([]byte{byte('A' + (c % 26)), byte(i)}, 64)
					kvs = append(kvs, k, v)
					expected[k] = v
				}
				colRootID, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, kvs...).NewIterator(nil, nil))
				if err != nil {
					t.Fatalf("PublishOrderedRootIterator col %d: %v", c, err)
				}
				descKey := fmt.Sprintf("%scol-%02d/primary", collectionRootDescriptorPrefix, c)
				sysDescriptors[descKey] = encodeMaintenanceRootID(colRootID)
				colValues[descKey] = expected
			}
			sysKVs := make([]any, 0, len(sysDescriptors)*2)
			for k, v := range sysDescriptors {
				sysKVs = append(sysKVs, k, v)
			}
			if _, err := db.PublishSystemRootIterator(mustFrozenRawMemtable(t, sysKVs...).NewIterator(nil, nil)); err != nil {
				t.Fatalf("PublishSystemRootIterator: %v", err)
			}

			// 2. Create 40 dead sealed leaf_vlog generations by writing batches
			// to a churn prefix, rotating each segment, then overwriting/deleting
			// the churn keys so all 40 sealed generations become unreachable.
			deadPaths := make([]string, 0, deadGenCount)
			for g := 0; g < deadGenCount; g++ {
				if err := leafLog.rotateLeaf(); err != nil {
					t.Fatalf("rotateLeaf dead %d: %v", g, err)
				}
				path, _ := currentLeafSegmentOrFatal(t, leafLog)
				writeLeafGenerationKeys(t, db, "dead-churn", 256, byte(g+1))
				deadPaths = append(deadPaths, path)
			}
			// Rotate off the last dead generation and delete all dead-churn keys.
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf post-dead: %v", err)
			}
			delBatch := db.NewBatch()
			for i := 0; i < 256; i++ {
				if err := delBatch.Delete([]byte(fmt.Sprintf("dead-churn-%04d", i))); err != nil {
					closeNoErr(t, delBatch)
					t.Fatalf("Delete dead-churn-%04d: %v", i, err)
				}
			}
			if err := delBatch.WriteSync(); err != nil {
				closeNoErr(t, delBatch)
				t.Fatalf("WriteSync delete dead-churn: %v", err)
			}
			closeNoErr(t, delBatch)

			// Seed a live user-root key in a fresh leaf segment so concurrent
			// churn between slices can move a recycled pageID onto this live gen.
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf live-churn: %v", err)
			}
			liveChurnExpected := make(map[string][]byte, 256)
			for i := 0; i < 256; i++ {
				k := fmt.Sprintf("live-anchor-%04d", i)
				v := bytes.Repeat([]byte{byte('L'), byte(i)}, 48)
				if err := db.SetSync([]byte(k), v); err != nil {
					t.Fatalf("SetSync(%s): %v", k, err)
				}
				liveChurnExpected[k] = v
			}
			// Advance the alternate durable root slot so dead generations aren't
			// retained by an older fallback root.
			if err := db.refreshDurableRootFallbackWithOwner(nil); err != nil {
				t.Fatalf("refreshDurableRootFallbackWithOwner: %v", err)
			}

			idx := db.idx.Load()
			if idx == nil || idx.allocator == nil || idx.registry == nil {
				t.Fatal("missing idx/allocator/registry")
			}
			reuseBefore := idx.allocator.Counters().ReuseAllocPages

			// 3. Run LeafGenerationGC across strict 50-page slices while
			// publishing concurrent foreground writes between slices to force
			// CoW page retirements and recycled pageIDs.
			var (
				slicesRun      int
				incompleteHits int
				totalDeleted   int
				finalErr       error
				churnSeq       int
			)
			for slicesRun < 120 {
				if minPin := idx.registry.MinPinnedSeq(); minPin != math.MaxUint64 {
					t.Fatalf("slice %d: snapshot pin leaked between slices (MinPinnedSeq=%d)", slicesRun, minPin)
				}
				stats, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{
					scanPageBudget: pageBudget,
				})
				slicesRun++
				totalDeleted += stats.GenerationsDeleted
				if errors.Is(err, ErrLeafGenerationScanIncomplete) {
					if !stats.PartialProgress {
						t.Fatalf("slice %d: expected PartialProgress=true on ErrLeafGenerationScanIncomplete (err=%v)", slicesRun, err)
					}
					incompleteHits++
					// Publish concurrent writes + deletes across a churn range
					// between slices to force page recycling.
					churnSeq++
					if churnSeq%5 == 0 {
						if err := leafLog.rotateLeaf(); err != nil {
							t.Fatalf("rotateLeaf churn %d: %v", churnSeq, err)
						}
					}
					writeLeafGenerationKeys(t, db, "mid-churn", 256, byte(churnSeq))
					k := fmt.Sprintf("live-mid-%04d", churnSeq)
					v := bytes.Repeat([]byte{byte('M'), byte(churnSeq)}, 48)
					if err := db.SetSync([]byte(k), v); err != nil {
						t.Fatalf("SetSync(%s): %v", k, err)
					}
					liveChurnExpected[k] = v
					continue
				}
				finalErr = err
				break
			}
			if finalErr != nil {
				t.Fatalf("LeafGenerationGC failed after %d slices: %v", slicesRun, finalErr)
			}
			if incompleteHits == 0 {
				t.Fatalf("expected strict %d-page budget to require multiple slices (slicesRun=%d)", pageBudget, slicesRun)
			}
			if minPin := idx.registry.MinPinnedSeq(); minPin != math.MaxUint64 {
				t.Fatalf("snapshot pin leaked after convergence (MinPinnedSeq=%d)", minPin)
			}
			reuseAfter := idx.allocator.Counters().ReuseAllocPages
			if reuseAfter <= reuseBefore {
				t.Fatalf("expected concurrent writes between slices to force recycled pageIDs (before=%d after=%d)", reuseBefore, reuseAfter)
			}

			// Wait/run one clean GC pass if any of the 40 dead generations were
			// deferred solely by mid-slice churn moving CommitSeq.
			if totalDeleted < deadGenCount {
				stats, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{
					ConvergeFallback: true,
				})
				if err != nil {
					t.Fatalf("follow-up LeafGenerationGC: %v", err)
				}
				totalDeleted += stats.GenerationsDeleted
			}
			if totalDeleted < deadGenCount {
				t.Fatalf("totalDeleted=%d want >= %d", totalDeleted, deadGenCount)
			}
			for _, p := range deadPaths {
				if _, err := os.Stat(p); !os.IsNotExist(err) {
					t.Fatalf("dead generation file still exists: %s (stat err=%v)", p, err)
				}
			}

			// 4. Verify every single live key across all 64 collections and
			// all live churn keys (including those placed on recycled pageIDs).
			snap := db.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			for descKey, expected := range colValues {
				rawRoot, err := snap.GetAtRoot(snap.state.SystemRootPageID, []byte(descKey))
				if err != nil {
					_ = snap.Close()
					t.Fatalf("GetAtRoot(system, %s): %v", descKey, err)
				}
				if len(rawRoot) != 8 {
					_ = snap.Close()
					t.Fatalf("unexpected raw root len=%d for %s", len(rawRoot), descKey)
				}
				colRootID := binary.BigEndian.Uint64(rawRoot)
				for k, want := range expected {
					got, err := snap.GetAtRoot(colRootID, []byte(k))
					if err != nil {
						_ = snap.Close()
						t.Fatalf("GetAtRoot(%s, %s): %v", descKey, k, err)
					}
					if !bytes.Equal(got, want) {
						_ = snap.Close()
						t.Fatalf("value mismatch for %s/%s: got len=%d want len=%d", descKey, k, len(got), len(want))
					}
				}
			}
			for k, want := range liveChurnExpected {
				got, err := snap.Get([]byte(k))
				if err != nil {
					_ = snap.Close()
					t.Fatalf("snap.Get(%s): %v", k, err)
				}
				if !bytes.Equal(got, want) {
					_ = snap.Close()
					t.Fatalf("value mismatch for %s: got len=%d want len=%d", k, len(got), len(want))
				}
			}
			_ = snap.Close()

			// Confirm reopen integrity too.
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
			reopened, err := Open(Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				DisablePostPinReuse:        disablePostPinReuse,
				IndexOuterLeavesInValueLog: true,
				LeafPrefixCompression:      true,
				IndexColumnarLeaves:        true,
				IndexPackedValuePtr:        true,
			})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { closeNoErr(t, reopened) }()
			for k, want := range liveChurnExpected {
				got, err := reopened.Get([]byte(k))
				if err != nil {
					t.Fatalf("reopened.Get(%s): %v", k, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("reopened mismatch for %s: got len=%d want len=%d", k, len(got), len(want))
				}
			}
		})
	}
}

func TestLeafGenerationPlan_ResumesAcrossTightBudgets(t *testing.T) {
	db, leafLog, _ := openLeafGenerationResumeTestDB(t, false)
	ctx := context.Background()

	sysDescriptors := make(map[string][]byte, 24)
	for c := 0; c < 24; c++ {
		if c%4 == 0 {
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf %d: %v", c, err)
			}
		}
		kvs := make([]any, 0, 128*2)
		for i := 0; i < 128; i++ {
			kvs = append(kvs, fmt.Sprintf("p%02d/k-%04d", c, i), bytes.Repeat([]byte{byte(c + 1), byte(i)}, 48))
		}
		rid, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, kvs...).NewIterator(nil, nil))
		if err != nil {
			t.Fatalf("PublishOrderedRootIterator %d: %v", c, err)
		}
		sysDescriptors[fmt.Sprintf("%splan-%02d/primary", collectionRootDescriptorPrefix, c)] = encodeMaintenanceRootID(rid)
	}
	sysKVs := make([]any, 0, len(sysDescriptors)*2)
	for k, v := range sysDescriptors {
		sysKVs = append(sysKVs, k, v)
	}
	if _, err := db.PublishSystemRootIterator(mustFrozenRawMemtable(t, sysKVs...).NewIterator(nil, nil)); err != nil {
		t.Fatalf("PublishSystemRootIterator: %v", err)
	}

	wantPlan, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("unbudgeted LeafGenerationPlan: %v", err)
	}
	// Clear both legacy caches AND detach the resume session (which
	// intentionally survives clearLeafGenerationReachabilityCaches on normal
	// batch commits) so the budgeted plan starts completely cold and must
	// resume solely via leafGenerationResumeSession across multiple slices.
	db.clearLeafGenerationReachabilityCaches()
	if l := db.existingLeafGenerationLedger(); l != nil {
		l.invalidate()
	}
	db.leafGenerationResumeSession().detach()
	prevLimit := leafSubtreeCacheMaxPagerPagesOverride.Swap(1)
	defer leafSubtreeCacheMaxPagerPagesOverride.Store(prevLimit)

	const pageBudget = 20
	var (
		gotPlan        LeafGenerationPlan
		incompleteHits int
		slicesRun      int
	)
	for slicesRun < 60 {
		plan, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{
			Force:          true,
			scanPageBudget: pageBudget,
		})
		slicesRun++
		if errors.Is(err, ErrLeafGenerationScanIncomplete) {
			incompleteHits++
			continue
		}
		if err != nil {
			t.Fatalf("budgeted LeafGenerationPlan slice %d: %v", slicesRun, err)
		}
		gotPlan = plan
		break
	}
	if incompleteHits == 0 {
		t.Fatalf("expected budgeted LeafGenerationPlan (budget=%d) to yield ErrLeafGenerationScanIncomplete at least once", pageBudget)
	}
	if !reflect.DeepEqual(gotPlan.Generations, wantPlan.Generations) {
		t.Fatalf("resumed plan Generations mismatch:\n got=%+v\nwant=%+v", gotPlan.Generations, wantPlan.Generations)
	}
	if entries, bytes := db.leafGenerationResumeSession().stats(); entries == 0 || bytes == 0 {
		t.Fatalf("expected leafGenerationResumeSession populated by budgeted plan, got entries=%d bytes=%d", entries, bytes)
	}
	// Warm resume session must now complete the same budgeted plan in a single slice.
	db.clearLeafGenerationReachabilityCaches()
	if l := db.existingLeafGenerationLedger(); l != nil {
		l.invalidate()
	}
	warmPlan, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{
		Force:          true,
		scanPageBudget: pageBudget,
	})
	if err != nil {
		t.Fatalf("warm budgeted LeafGenerationPlan: %v", err)
	}
	if !reflect.DeepEqual(warmPlan.Generations, wantPlan.Generations) {
		t.Fatalf("warm resumed plan Generations mismatch:\n got=%+v\nwant=%+v", warmPlan.Generations, wantPlan.Generations)
	}
}

func TestLeafGenerationGC_ResumesNonStreamingExplicitRoots(t *testing.T) {
	db, leafLog, _ := openLeafGenerationResumeTestDB(t, false)
	ctx := context.Background()

	const numRoots = 16
	explicitRoots := make([]uint64, 0, numRoots)
	for r := 0; r < numRoots; r++ {
		if r%2 == 0 {
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf %d: %v", r, err)
			}
		}
		kvs := make([]any, 0, 128*2)
		for i := 0; i < 128; i++ {
			kvs = append(kvs, fmt.Sprintf("ns%02d/k-%04d", r, i), bytes.Repeat([]byte{byte(r + 1), byte(i)}, 48))
		}
		rid, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, kvs...).NewIterator(nil, nil))
		if err != nil {
			t.Fatalf("PublishOrderedRootIterator %d: %v", r, err)
		}
		explicitRoots = append(explicitRoots, rid)
	}

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	// Baseline unbudgeted non-streaming scan (multiple ExplicitRootIDs disables streamDirect).
	wantScan, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafFileIDs,
		ExplicitRootIDs:         explicitRoots,
		DisableLeafSubtreeCache: true,
		disableStreamDirect:     true,
	})
	if err != nil {
		t.Fatalf("baseline explicit-root scan: %v", err)
	}
	if len(wantScan.leafFileIDs) == 0 {
		t.Fatal("expected non-empty baseline leafFileIDs")
	}

	session := db.leafGenerationResumeSession()
	session.detach()

	const pageBudget = 5
	var (
		gotScan        maintenanceReachabilityResult
		incompleteHits int
		slicesRun      int
	)
	for slicesRun < 80 {
		res, scanErr := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:              maintenanceReachabilityLeafFileIDs,
			ExplicitRootIDs:         explicitRoots,
			DisableLeafSubtreeCache: true,
			disableStreamDirect:     true,
			resumeSession:           session,
			resumePageBudget:        pageBudget,
		})
		slicesRun++
		if errors.Is(scanErr, ErrLeafGenerationScanIncomplete) {
			if res.resumeStored == 0 {
				t.Fatalf("slice %d: expected non-streaming GC scan to save forward progress (err=%v)", slicesRun, scanErr)
			}
			incompleteHits++
			continue
		}
		if scanErr != nil {
			t.Fatalf("budgeted non-streaming GC scan slice %d: %v", slicesRun, scanErr)
		}
		gotScan = res
		break
	}
	if incompleteHits == 0 {
		t.Fatalf("expected non-streaming GC scan with budget=%d to yield ErrLeafGenerationScanIncomplete", pageBudget)
	}
	if !reflect.DeepEqual(gotScan.leafFileIDs, wantScan.leafFileIDs) {
		t.Fatalf("non-streaming resumed leafFileIDs mismatch:\n got=%v\nwant=%v", gotScan.leafFileIDs, wantScan.leafFileIDs)
	}
}

func TestLeafGenerationResume_PreservesContextCanceled(t *testing.T) {
	// Explicit context.Canceled must remain unchanged even when saved > 0.
	canceledErr := makeLeafGenerationScanBudgetError(3, 1, 50, context.Canceled)
	if !errors.Is(canceledErr, context.Canceled) {
		t.Fatalf("expected errors.Is(err, context.Canceled), got %v", canceledErr)
	}
	if errors.Is(canceledErr, ErrLeafGenerationScanIncomplete) {
		t.Fatalf("context.Canceled must not be classified as ErrLeafGenerationScanIncomplete: %v", canceledErr)
	}

	// DeadlineExceeded with forward progress wraps both sentinels.
	dlErr := makeLeafGenerationScanBudgetError(3, 1, 50, context.DeadlineExceeded)
	if !errors.Is(dlErr, ErrLeafGenerationScanIncomplete) {
		t.Fatalf("expected ErrLeafGenerationScanIncomplete on DeadlineExceeded with progress, got %v", dlErr)
	}
	if !errors.Is(dlErr, context.DeadlineExceeded) {
		t.Fatalf("expected wrapped context.DeadlineExceeded preserved, got %v", dlErr)
	}
}

func TestLeafGenerationGC_DoesNotClobberNonDeadlineErrorWhenCtxExpired(t *testing.T) {
	// Non-deadline errors must survive verbatim even when savedSubtrees > 0.
	for _, sentinel := range []error{ErrRecoverableRootSetStale, errors.New("corrupt leaf"), context.Canceled} {
		got, partial := classifyLeafGenerationGCScanError(5, 50, sentinel)
		if partial {
			t.Fatalf("error %v must not set partial=true", sentinel)
		}
		if !errors.Is(got, sentinel) {
			t.Fatalf("error %v was clobbered into %v", sentinel, got)
		}
		if errors.Is(got, ErrLeafGenerationScanIncomplete) {
			t.Fatalf("error %v was rewritten to ErrLeafGenerationScanIncomplete: %v", sentinel, got)
		}
	}

	// DeadlineExceeded with saved progress wraps both sentinels and sets partial=true.
	got, partial := classifyLeafGenerationGCScanError(5, 50, context.DeadlineExceeded)
	if !partial || !errors.Is(got, ErrLeafGenerationScanIncomplete) || !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("DeadlineExceeded with saved progress: got=%v partial=%v", got, partial)
	}

	// LeafGenerationScanIncomplete with saved progress preserves partial=true.
	inc := makeLeafGenerationScanBudgetError(4, 1, 50, nil)
	got, partial = classifyLeafGenerationGCScanError(4, 50, inc)
	if !partial || !errors.Is(got, ErrLeafGenerationScanIncomplete) {
		t.Fatalf("ErrLeafGenerationScanIncomplete with saved progress: got=%v partial=%v", got, partial)
	}
}

func TestLeafGenerationResumeSession_PlanCompactSliceAndByteCap(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "idx-plan.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if err := p.Truncate(2); err != nil {
		t.Fatalf("p.Truncate: %v", err)
	}
	a := freelist.New(p, 0)
	if err := a.EnableCOWV1(freelist.MustNewFreelistGenerationV1(1, 2, nil, nil), freelist.NewReservationLedger()); err != nil {
		t.Fatalf("EnableCOWV1: %v", err)
	}
	idx := newIndexGen(1, p, a, nil)
	db := &DB{}
	db.idx.Store(idx)
	s := db.leafGenerationResumeSession()
	if !s.prepareForIndexGen(db, idx, false) {
		t.Fatal("prepareForIndexGen failed")
	}

	// Store unsorted multi-generation totals and verify defensive copy on both store and load.
	src := leafGenerationSubtreeStats{
		9: {LivePages: 4, LiveBytes: 400},
		2: {LivePages: 1, LiveBytes: 100},
		5: {LivePages: 3, LiveBytes: 300},
	}
	if !s.storePlan(idx, 10, 1, src) {
		t.Fatal("storePlan failed")
	}
	src[2] = leafGenerationLiveTotals{LivePages: 999, LiveBytes: 999}
	got, ok := s.loadPlan(idx, 10)
	if !ok {
		t.Fatal("loadPlan miss for page 10")
	}
	if got[2].LivePages != 1 || got[5].LiveBytes != 300 || got[9].LivePages != 4 {
		t.Fatalf("unexpected plan totals: %+v", got)
	}
	got[5] = leafGenerationLiveTotals{LivePages: 888, LiveBytes: 888}
	gotAgain, ok := s.loadPlan(idx, 10)
	if !ok || gotAgain[5].LivePages != 3 {
		t.Fatalf("loadPlan returned alias instead of fresh map: %+v", gotAgain)
	}

	// Compact slice representation keeps byte accounting strictly bounded under 2 MiB / 16,384 entries.
	for i := uint64(0); i < maxLeafGenerationResumeEntries+500; i++ {
		_ = s.storePlan(idx, 1000+i, 2, leafGenerationSubtreeStats{
			i%16 + 1: {LivePages: 1, LiveBytes: 128},
		})
	}
	entries, totalBytes := s.stats()
	if entries > maxLeafGenerationResumeEntries || totalBytes > maxLeafGenerationResumeBytes {
		t.Fatalf("plan bounds violated: entries=%d bytes=%d", entries, totalBytes)
	}
}

func TestLeafGenerationResumeSession_PerPageReuseInvalidation(t *testing.T) {
	s := newLeafGenerationResumeSession()
	idx := &indexGen{}
	s.idx = idx
	s.syncPlanManifestRevision(10)

	var walked leafGenerationPageFilter
	walked.add(100)
	walked.add(200)
	walked.add(300)

	// 1. Unrelated page reuse during an active scan must NOT veto GC or Plan checkpoints.
	startEpoch := s.beginScan()
	s.onReusePage(999)
	if s.reuseEpoch.Load() <= startEpoch {
		t.Fatal("expected onReusePage to keep advancing reuseEpoch")
	}
	if !s.storeGCForScan(idx, 100, 0, []uint32{7}, startEpoch, &walked) {
		t.Fatal("expected unrelated page reuse not to veto storeGCForScan")
	}
	if !s.storePlanForScanAndRev(idx, 100, 0, leafGenerationSubtreeStats{7: {LivePages: 2, LiveBytes: 256}}, startEpoch, &walked, true, 10) {
		t.Fatal("expected unrelated page reuse not to veto storePlanForScanAndRev")
	}
	s.endScan()

	// 2. Reusing a walked descendant page MUST veto both GC and Plan checkpoints.
	startEpoch = s.beginScan()
	s.onReusePage(200)
	if s.storeGCForScan(idx, 101, 0, []uint32{8}, startEpoch, &walked) {
		t.Fatal("expected reusing walked descendant page 200 to veto storeGCForScan")
	}
	if s.storePlanForScanAndRev(idx, 101, 0, leafGenerationSubtreeStats{8: {LivePages: 1, LiveBytes: 128}}, startEpoch, &walked, true, 10) {
		t.Fatal("expected reusing walked descendant page 200 to veto storePlanForScanAndRev")
	}
	s.endScan()

	// 3. Reusing the subtree root page itself MUST veto both GC and Plan checkpoints.
	startEpoch = s.beginScan()
	s.onReusePage(102)
	if s.storeGCForScan(idx, 102, 0, []uint32{9}, startEpoch, nil) {
		t.Fatal("expected reusing subtree root page 102 to veto storeGCForScan")
	}
	if s.storePlanForScanAndRev(idx, 102, 0, leafGenerationSubtreeStats{9: {LivePages: 1, LiveBytes: 128}}, startEpoch, nil, true, 10) {
		t.Fatal("expected reusing subtree root page 102 to veto storePlanForScanAndRev")
	}
	s.endScan()

	// 4. Overflowing the bounded reuse ring during an active scan MUST fail closed.
	startEpoch = s.beginScan()
	for i := 0; i <= maxLeafGenerationReuseRing; i++ {
		s.onReusePage(100000 + uint64(i))
	}
	if s.storeGCForScan(idx, 103, 0, []uint32{10}, startEpoch, &walked) {
		t.Fatal("expected reuse ring overflow to fail closed and veto storeGCForScan")
	}
	if s.storePlanForScanAndRev(idx, 103, 0, leafGenerationSubtreeStats{10: {LivePages: 1, LiveBytes: 128}}, startEpoch, &walked, true, 10) {
		t.Fatal("expected reuse ring overflow to fail closed and veto storePlanForScanAndRev")
	}
	s.endScan()
}
