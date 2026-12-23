package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
)

func TestLeafGenerationPackRunOnce_MovesSparseGeneration(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, dir := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 2048, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
	writeLeafGenerationKeys(t, db, "z", 32, 'z')

	manifestBefore := loadLeafGenerationManifestOrFatal(t, dir)
	gen1 := findLeafGenerationByFileID(t, manifestBefore, rawFileID1)

	stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{MaxGenerations: 1, Sync: true})
	if err != nil {
		t.Fatalf("LeafGenerationPackRunOnce: %v", err)
	}
	if !stats.Ran {
		t.Fatalf("expected run once to execute, skip_reason=%q plan=%+v", stats.SkipReason, stats.Plan)
	}
	if got, want := len(stats.Selection.GenerationIDs), 1; got != want || stats.Selection.GenerationIDs[0] != gen1.GenerationID {
		t.Fatalf("Selection.GenerationIDs=%v, want [%d]", stats.Selection.GenerationIDs, gen1.GenerationID)
	}
	if got, want := stats.Pack.GenerationsMatched, 1; got != want {
		t.Fatalf("Pack.GenerationsMatched=%d, want %d", got, want)
	}
	for i := 0; i < 1024; i++ {
		expectLeafGenerationValue(t, db, leafGenerationKey("k", i), 'b')
	}
	for i := 1024; i < 2048; i++ {
		expectLeafGenerationValue(t, db, leafGenerationKey("k", i), 'a')
	}
	for i := 0; i < 32; i++ {
		expectLeafGenerationValue(t, db, leafGenerationKey("z", i), 'z')
	}
	advanceLeafGenerationPackDurableRootHorizon(t, db, "run-once")
	if _, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC after run once: %v", err)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", path1, err)
	}
}

func TestLeafGenerationPackRunOnce_SkipsTooFewCandidateGenerations(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 2048, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
	writeLeafGenerationKeys(t, db, "z", 32, 'z')

	stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{MinCandidateGenerations: 2})
	if err != nil {
		t.Fatalf("LeafGenerationPackRunOnce: %v", err)
	}
	if stats.Ran {
		t.Fatalf("expected single sparse generation to skip, got pack=%+v", stats.Pack)
	}
	if got, want := stats.SkipReason, "plan_admission:too_few_generations"; got != want {
		t.Fatalf("SkipReason=%q, want %q", got, want)
	}
}

func TestLeafGenerationPackRunOnce_SkipsDensePlan(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 32768, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1, 'b')

	stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{MinReclaimPerByteCopiedPPM: leafGenerationPackDefaultMinReclaimPerByteCopiedPPM})
	if err != nil {
		t.Fatalf("LeafGenerationPackRunOnce: %v", err)
	}
	if stats.Ran {
		t.Fatalf("expected dense plan to skip, got pack=%+v", stats.Pack)
	}
	if got, want := stats.SkipReason, "selection:leaf generation pack selection: no candidate generations satisfy min-reclaim-per-byte-copied-ppm=10000"; got != want {
		t.Fatalf("SkipReason=%q, want %q", got, want)
	}
}

func TestLeafGenerationPackRunOnce_SkipsPlanWhenWindowYieldTooLow(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 32768, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1, 'b')

	stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{MinReclaimPerByteCopiedPPM: 200000})
	if err != nil {
		t.Fatalf("LeafGenerationPackRunOnce: %v", err)
	}
	if stats.Ran {
		t.Fatalf("expected low-yield window to skip, got pack=%+v", stats.Pack)
	}
	if got, want := stats.SkipReason, "selection:leaf generation pack selection: no candidate generations satisfy min-reclaim-per-byte-copied-ppm=200000"; got != want {
		t.Fatalf("SkipReason=%q, want %q", got, want)
	}
}

func TestLeafGenerationPackRunOnce_BoundedSelectionCanRunWhenWholePlanReclaimPerCopyIsLow(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "dense", 32768, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf dense: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "dense", 0, 1, 'b')

	writeLeafGenerationKeys(t, db, "sparse", 2048, 'c')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf sparse: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "sparse", 0, 1024, 'd')

	stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{
		MaxGenerations:             1,
		MinReclaimPerByteCopiedPPM: 200000,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPackRunOnce: %v", err)
	}
	if !stats.Ran {
		t.Fatalf("expected bounded selection to run, skip_reason=%q plan=%+v", stats.SkipReason, stats.Plan)
	}
	if got, want := len(stats.Selection.GenerationIDs), 1; got != want {
		t.Fatalf("len(Selection.GenerationIDs)=%d want %d", got, want)
	}
	if got := stats.Selection.ExpectedReclaimPerByteCopiedPPM; got < 200000 {
		t.Fatalf("ExpectedReclaimPerByteCopiedPPM=%d want >= 200000", got)
	}
}

func TestLeafGenerationPackRunOnce_CallsLeafGenerationPlanOnce(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 2048, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
	writeLeafGenerationKeys(t, db, "z", 32, 'z')

	var calls atomic.Int64
	unregister := registerLeafGenerationPlanCallHook(func() {
		calls.Add(1)
	})
	defer unregister()

	stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{MaxGenerations: 1, Sync: true})
	if err != nil {
		t.Fatalf("LeafGenerationPackRunOnce: %v", err)
	}
	if !stats.Ran {
		t.Fatalf("expected run once to execute, skip_reason=%q", stats.SkipReason)
	}
	if got, want := calls.Load(), int64(1); got != want {
		t.Fatalf("LeafGenerationPlan calls=%d, want %d", got, want)
	}
}

func TestLeafGenerationPackFromPlan_ForceBypassesSelectionThresholds(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 2048, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
	writeLeafGenerationKeys(t, db, "z", 32, 'z')

	stats, err := db.LeafGenerationPackFromPlan(context.Background(), LeafGenerationPackFromPlanOptions{
		Force:                      true,
		MaxGenerations:             1,
		MinExpectedReclaimBytes:    1 << 50,
		MinExpectedReclaimRatioPPM: 900000,
		MinReclaimPerByteCopiedPPM: 900000,
		Sync:                       true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPackFromPlan: %v", err)
	}
	if got, want := stats.GenerationsMatched, 1; got != want {
		t.Fatalf("GenerationsMatched=%d, want %d", got, want)
	}
}

func TestLeafGenerationPackRunOnce_DisappearedCandidateSkipsCleanly(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	cases := []struct {
		name   string
		mutate func(m *leafGenerationManifest, targetID uint64)
	}{
		{
			name: "removed",
			mutate: func(m *leafGenerationManifest, targetID uint64) {
				filtered := m.Generations[:0]
				for _, g := range m.Generations {
					if g.GenerationID != targetID {
						filtered = append(filtered, g)
					}
				}
				m.Generations = filtered
			},
		},
		{
			name: "non_sealed_retiring",
			mutate: func(m *leafGenerationManifest, targetID uint64) {
				for i := range m.Generations {
					if m.Generations[i].GenerationID == targetID {
						m.Generations[i].State = leafGenerationStateRetiring
					}
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, leafLog, dir := openLeafGenerationPackTestDB(t)

			writeLeafGenerationKeys(t, db, "k", 2048, 'a')
			_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
			rawFileID1 := page.ValueLogSegmentID(fileID1)
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf: %v", err)
			}
			writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
			writeLeafGenerationKeys(t, db, "z", 32, 'z')

			manifestBefore := loadLeafGenerationManifestOrFatal(t, dir)
			gen1 := findLeafGenerationByFileID(t, manifestBefore, rawFileID1)

			var saved *leafGenerationManifest
			var once sync.Once
			unregister := registerLeafGenerationLiveScanHook(func() {
				once.Do(func() {
					db.writeMu.Lock()
					db.mu.Lock()
					saved = db.leafGenerationManifest.clone()
					tc.mutate(db.leafGenerationManifest, gen1.GenerationID)
					db.mu.Unlock()
					db.writeMu.Unlock()
				})
			})
			defer unregister()
			t.Cleanup(func() {
				if saved != nil {
					db.writeMu.Lock()
					db.mu.Lock()
					db.leafGenerationManifest = saved
					db.mu.Unlock()
					db.writeMu.Unlock()
				}
			})

			stats, err := db.LeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{
				MaxGenerations: 1,
				Sync:           true,
			})
			if err != nil {
				t.Fatalf("LeafGenerationPackRunOnce returned error on %s candidate: %v", tc.name, err)
			}
			if stats.Ran {
				t.Fatalf("expected Ran=false on %s candidate, got stats=%+v", tc.name, stats)
			}
			if got, want := stats.SkipReason, "candidate_generation_gone"; got != want {
				t.Fatalf("SkipReason=%q, want %q", got, want)
			}

			// Explicit-ID direct LeafGenerationPack MUST still return an error.
			if _, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
				GenerationIDs: []uint64{gen1.GenerationID},
				Sync:          true,
			}); err == nil {
				t.Fatalf("expected direct LeafGenerationPack to error for %s candidate %d", tc.name, gen1.GenerationID)
			}
		})
	}
}

func TestIsLeafGenerationPackCandidateGoneError_Boundaries(t *testing.T) {
	cands := []uint64{7, 11}
	if !isLeafGenerationPackCandidateGoneError(fmt.Errorf("leaf generation pack: generation 7 not found"), cands) {
		t.Fatal("expected exact not-found error to match")
	}
	if !isLeafGenerationPackCandidateGoneError(fmt.Errorf("leaf generation pack: generation 11 state=%q, want %q", leafGenerationStateRetiring, leafGenerationStateSealed), cands) {
		t.Fatal("expected exact non-sealed state error to match")
	}
	if isLeafGenerationPackCandidateGoneError(fmt.Errorf("leaf generation pack: generation 99 not found"), cands) {
		t.Fatal("unexpected match for non-candidate generation ID")
	}
	if isLeafGenerationPackCandidateGoneError(errors.Join(fmt.Errorf("leaf generation pack: generation 7 not found"), errors.New("disk I/O")), cands) {
		t.Fatal("unexpected match for joined hard error")
	}
}

func TestMaintenanceActive_TracksMaintenanceMu(t *testing.T) {
	db, _, _ := openLeafGenerationPackTestDB(t)
	if db.MaintenanceActive() {
		t.Fatal("expected MaintenanceActive()==false initially")
	}
	db.maintenanceMu.Lock()
	if !db.MaintenanceActive() {
		db.maintenanceMu.Unlock()
		t.Fatal("expected MaintenanceActive()==true while maintenanceMu is locked")
	}
	db.maintenanceMu.Unlock()
	if db.MaintenanceActive() {
		t.Fatal("expected MaintenanceActive()==false after maintenanceMu unlock")
	}
	if !db.maintenanceMu.TryLock() {
		t.Fatal("expected TryLock to succeed")
	}
	if !db.MaintenanceActive() {
		db.maintenanceMu.Unlock()
		t.Fatal("expected MaintenanceActive()==true after TryLock")
	}
	db.maintenanceMu.Unlock()
	if db.MaintenanceActive() {
		t.Fatal("expected MaintenanceActive()==false after TryLock unlock")
	}
	if err := db.lockMaintenanceContext(context.Background()); err != nil {
		t.Fatalf("lockMaintenanceContext: %v", err)
	}
	if !db.MaintenanceActive() {
		db.maintenanceMu.Unlock()
		t.Fatal("expected MaintenanceActive()==true after lockMaintenanceContext")
	}
	db.maintenanceMu.Unlock()
	if db.MaintenanceActive() {
		t.Fatal("expected MaintenanceActive()==false after lockMaintenanceContext unlock")
	}
}

func TestTryMaintenanceEntrypoints_ReturnErrMaintenanceBusyWithoutWaiting(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 2048, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
	writeLeafGenerationKeys(t, db, "z", 32, 'z')

	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()

	start := time.Now()
	if _, err := db.TryLeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); !errors.Is(err, ErrMaintenanceBusy) {
		t.Fatalf("TryLeafGenerationGC err=%v want ErrMaintenanceBusy", err)
	}
	if _, _, err := db.TryPruneDeletedLeafGenerations(); !errors.Is(err, ErrMaintenanceBusy) {
		t.Fatalf("TryPruneDeletedLeafGenerations err=%v want ErrMaintenanceBusy", err)
	}
	stats, err := db.TryLeafGenerationPackRunOnce(context.Background(), LeafGenerationPackFromPlanOptions{
		MaxGenerations: 1,
		Sync:           true,
	})
	if !errors.Is(err, ErrMaintenanceBusy) {
		t.Fatalf("TryLeafGenerationPackRunOnce err=%v want ErrMaintenanceBusy", err)
	}
	if stats.Ran || stats.SkipReason != "maintenance_busy" {
		t.Fatalf("TryLeafGenerationPackRunOnce stats=%+v want Ran=false SkipReason=maintenance_busy", stats)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("non-blocking maintenance entrypoints waited %s", elapsed)
	}
}
