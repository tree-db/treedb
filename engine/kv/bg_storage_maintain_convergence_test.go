package kv

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

func TestBgStorageMaintain_AutonomousPassesUseBoundedBudgetsAndConverge(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	now := time.Unix(1_700_000_000, 0)

	var seenOpts []CompactStorageOptions
	var pass atomic.Int32

	// Simulate a large 6 GiB DB with 4 GiB reclaimable debt (Band 2).
	// Each bounded autonomous slice reclaims 64 MiB (< 10% of 4 GiB = 409 MiB,
	// but >= 16 MiB autonomous progress cap) so convergence progresses cleanly
	// across ticks without engaging exponential backoff.
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 30}},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 64,
				ValueLogRewriteBytes:    4 << 30,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		seenOpts = append(seenOpts, opts)
		p := pass.Add(1)
		if p == 1 {
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 30}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: (6 << 30) - (64 << 20)}},
				ValueLogRewrite: treedbdb.ValueLogRewriteStats{
					RecordsCopied:        1024,
					SourceBytesReclaimed: 64 << 20,
				},
				RemainingDebt: CompactStorageDebt{
					ValueLogRewriteSegments: 63,
					ValueLogRewriteBytes:    (4 << 30) - (64 << 20),
				},
			}, nil
		}
		// Pass 2 (manual): returns same stats.
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 30}},
			After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: (6 << 30) - (64 << 20)}},
			ValueLogRewrite: treedbdb.ValueLogRewriteStats{
				RecordsCopied:        1024,
				SourceBytesReclaimed: 64 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	didAuto, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !didAuto {
		t.Fatalf("autonomous pass: didWork=%v err=%v want true, nil", didAuto, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("bounded autonomous slice reclaiming 64 MiB falsely engaged backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	now = now.Add(time.Second)
	didManual, err := w.runOnceMode(context.Background(), db, false)
	if err != nil || !didManual {
		t.Fatalf("manual pass: didWork=%v err=%v want true, nil", didManual, err)
	}

	if len(seenOpts) != 2 {
		t.Fatalf("compactCore calls=%d want 2", len(seenOpts))
	}
	autoOpts := seenOpts[0]
	if autoOpts.Mode != CompactStorageFull {
		t.Fatalf("autonomous Band 2 mode=%v want CompactStorageFull", autoOpts.Mode)
	}
	if autoOpts.LeafPackMaxPasses != defaultBgCompactAutonomousLeafPackMaxPasses {
		t.Fatalf("autonomous LeafPackMaxPasses=%d want %d", autoOpts.LeafPackMaxPasses, defaultBgCompactAutonomousLeafPackMaxPasses)
	}
	if autoOpts.LeafPackMaxBytesToCopyPerPass != 0 {
		t.Fatalf("autonomous LeafPackMaxBytesToCopyPerPass=%d want 0 (preserve Full 1 GiB single-generation ceiling)", autoOpts.LeafPackMaxBytesToCopyPerPass)
	}
	if autoOpts.ValueLogRewriteMaxCopiedBytes != defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes {
		t.Fatalf("autonomous ValueLogRewriteMaxCopiedBytes=%d want %d", autoOpts.ValueLogRewriteMaxCopiedBytes, defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes)
	}

	// Verify an oversized (>256 MiB live) actionable generation remains selectable
	// under autonomous Band-2 Full-mode options (using Full's 1 GiB per-pass cap).
	const largeGenLive = 300 << 20
	const largeGenDead = 300 << 20
	largePlan := treedbdb.LeafGenerationPlan{
		Admission: "eligible",
		Candidates: []treedbdb.LeafGenerationPlanGeneration{
			{
				GenerationID: 7,
				BytesTotal:   largeGenLive + largeGenDead,
				BytesLive:    largeGenLive,
				BytesDead:    largeGenDead,
				BytesToCopy:  largeGenLive,
				DeadRatioPPM: 500_000,
				LiveRatioPPM: 500_000,
				Eligible:     true,
			},
		},
	}
	sel, err := treedbdb.SelectLeafGenerationPackCandidates(largePlan, treedbdb.LeafGenerationPackSelectOptions{
		MaxBytesToCopy: 1 << 30, // Full-mode default when LeafPackMaxBytesToCopyPerPass == 0
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates(300 MiB live / 300 MiB dead): %v", err)
	}
	if len(sel.GenerationIDs) != 1 || sel.GenerationIDs[0] != 7 {
		t.Fatalf("selected=%v want [7]", sel.GenerationIDs)
	}

	manualOpts := seenOpts[1]
	if manualOpts.LeafPackMaxPasses != 0 || manualOpts.ValueLogRewriteMaxCopiedBytes != 0 {
		t.Fatalf("manual pass should remain unbounded, got LeafPackMaxPasses=%d ValueLogRewriteMaxCopiedBytes=%d",
			manualOpts.LeafPackMaxPasses, manualOpts.ValueLogRewriteMaxCopiedBytes)
	}
}

func TestBgStorageMaintain_BoundedPartialRewriteSliceProgressAvoidsBackoff(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	now := time.Unix(1_700_000_000, 0)

	// Simulate a 512 MiB segment with 320 MiB live / 192 MiB stale. Pass 1
	// hits the 256 MiB ValueLogRewriteMaxCopiedBytes cap while leaving the
	// source segment still referenced (0 reclaimed bytes yet, 256 MiB copied).
	// It must count as progress so Pass 2 can finish evacuating the segment
	// without entering a 10-minute backoff.
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 512 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    192 << 20,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		if opts.ValueLogRewriteMaxCopiedBytes != defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes {
			t.Errorf("ValueLogRewriteMaxCopiedBytes=%d want %d", opts.ValueLogRewriteMaxCopiedBytes, defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes)
		}
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 512 << 20}},
			After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 768 << 20}},
			ValueLogRewrite: treedbdb.ValueLogRewriteStats{
				RecordsCopied:                4096,
				SourceBytesProcessed:         defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes,
				SourceSegmentsUnreferenced:   0,
				SourceBytesUnreferenced:      0,
				SourceFileIDsStillReferenced: []uint32{1},
			},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    448 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	didWork, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !didWork {
		t.Fatalf("partial slice pass: didWork=%v err=%v want true, nil", didWork, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("bounded partial rewrite slice falsely engaged backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestAssessBgStorageDebt_MetadataFastPlanAccountsIndexVacuumReclaimableBytes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index vacuum unsupported on windows")
	}
	const reclaimPages uint64 = 16384 // 64 MiB of 4 KiB pages
	fastPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "index", Bytes: 128 << 20},
			{Name: "leaf_vlog", Bytes: 128 << 20},
		},
		Audit: treedbdb.CompactStorageAuditStats{
			MetadataFastPath: true,
		},
		RemainingDebt: CompactStorageDebt{
			IndexVacuumRequired:                 true,
			IndexVacuumReason:                   "freelist",
			IndexVacuumFreelistReclaimablePages: reclaimPages,
		},
	}

	wantReclaim := int64(reclaimPages) * page.PageSize
	if got := corePlanReclaimableBytes(fastPlan); got != wantReclaim {
		t.Fatalf("corePlanReclaimableBytes=%d want %d", got, wantReclaim)
	}
	assessment := assessBgStorageDebt(fastPlan, treedbdb.CollectionMaintenancePlan{})
	if assessment.band != bgStorageBandBloated {
		t.Fatalf("band=%d want Band 2 (%d)", assessment.band, bgStorageBandBloated)
	}
	if assessment.reclaimableBytes != wantReclaim {
		t.Fatalf("reclaimableBytes=%d want %d", assessment.reclaimableBytes, wantReclaim)
	}
	if assessment.bloatRatio <= 1.2 {
		t.Fatalf("bloatRatio=%.3f want > 1.2", assessment.bloatRatio)
	}
}

func TestBgStorageMaintain_VacuumCreditsRetiringSmallLeafDebt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index vacuum unsupported on windows")
	}
	for _, tc := range []struct {
		name    string
		retired bool
	}{
		{name: "leaf_debt_retired", retired: true},
		{name: "leaf_debt_remains"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(Options{
				Dir:                                 t.TempDir(),
				BackgroundIndexVacuumInterval:       -1,
				BackgroundStorageCompactionInterval: -1,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			var plans int
			unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("vacuum-rotation", treedbdb.StorageMaintenanceCoordinatorHook{
				PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
					plans++
					return treedbdb.CollectionMaintenancePlan{IncompleteScan: true}, nil
				},
			})
			defer unreg()

			before := CompactStorageDebt{LeafPackGenerations: 2, LeafPackBytes: 2000, IndexVacuumRequired: true}
			after := before
			if tc.retired {
				after.LeafPackGenerations = 0
				after.LeafPackBytes = 0
			}
			usage := []CompactStorageUsage{{Name: "index", Bytes: 4 << 20}}
			w := &db.bgStorageMaintain
			w.stateMu.Lock()
			w.nowFn = func() time.Time { return time.Unix(1_700_000_000, 0) }
			w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
				return CompactStorageStats{Before: usage, RemainingDebt: before}, nil
			}
			w.compactCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
				return CompactStorageStats{
					Before: usage,
					After:  usage,
					Phases: []treedbdb.CompactStoragePhaseStats{
						{Name: "index-vacuum", Status: CompactStoragePhaseStatusSucceeded},
					},
					RemainingDebt: after,
				}, nil
			}
			w.stateMu.Unlock()

			if didWork, err := w.runOnceMode(context.Background(), db, true); !didWork || err != nil {
				t.Fatalf("vacuum pass: didWork=%v, err=%v", didWork, err)
			}
			if got := w.backoffUntilUnix.Load(); (got == 0) != tc.retired {
				t.Fatalf("backoff=%d after vacuum with retired leaf debt=%v", got, tc.retired)
			}
			if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
				t.Fatalf("next pass: %v", err)
			}
			wantPlans := 1
			if tc.retired {
				wantPlans = 2
			}
			if plans != wantPlans {
				t.Fatalf("collection plans=%d want %d", plans, wantPlans)
			}
		})
	}
}

func TestBgStorageMaintain_UnsupportedIndexVacuumDoesNotCountPlannedFreelistAsReclaimed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index vacuum unsupported on windows")
	}
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	now := time.Unix(1_700_000_000, 0)
	const reclaimPages uint64 = 32768 // 128 MiB of 4 KiB freelist pages

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
			RemainingDebt: CompactStorageDebt{
				IndexVacuumRequired:                 true,
				IndexVacuumReason:                   "freelist",
				IndexVacuumFreelistReclaimablePages: reclaimPages,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		// Execution reports Unsupported with zero actual index shrink.
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
			After:  []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
			Phases: []treedbdb.CompactStoragePhaseStats{
				{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported, Skipped: true, SkipReason: "unsupported"},
			},
			RemainingDebt: CompactStorageDebt{
				IndexVacuumRequired:                 true,
				IndexVacuumReason:                   "freelist",
				IndexVacuumFreelistReclaimablePages: reclaimPages,
			},
		}, nil
	}
	w.stateMu.Unlock()

	didWork, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || didWork {
		t.Fatalf("unsupported vacuum pass: didWork=%v err=%v want false, nil", didWork, err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("unsupported index-vacuum with zero shrink must engage backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBgStorageMaintain_RealDBConvergesUnderSteadyForegroundWrites(t *testing.T) {
	dir := t.TempDir()
	opts := planDebtTestOptions(dir, time.Hour)
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 64 << 10
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Seed and overwrite 64 x 4 KiB keys across 10 rounds so multiple dead
	// rotated value_vlog / leaf_vlog segments accumulate into actionable debt.
	const (
		numKeys = 64
		rounds  = 10
	)
	for round := 0; round < rounds; round++ {
		b := db.NewBatch()
		val := bytes.Repeat([]byte{byte('a' + round)}, 4096)
		for i := 0; i < numKeys; i++ {
			key := []byte(fmt.Sprintf("conv-%05d", i))
			if err := b.Set(key, val); err != nil {
				_ = b.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint round %d: %v", round, err)
		}
	}

	planBefore, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("CompactStoragePlan before: %v", err)
	}
	assessBefore := assessBgStorageDebt(planBefore, treedbdb.CollectionMaintenancePlan{})
	if assessBefore.band == bgStorageBandConverged || assessBefore.reclaimableBytes <= 0 {
		t.Fatalf("expected actionable initial debt before maintenance, got band=%d reclaimable=%d debt=%+v",
			assessBefore.band, assessBefore.reclaimableBytes, planBefore.RemainingDebt)
	}

	// Steady background foreground writes while autonomous maintenance runs.
	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	var fgWrites atomic.Int64
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		var seq int64
		for {
			select {
			case <-stopWriter:
				return
			case <-ticker.C:
				seq++
				if err := db.Set([]byte(fmt.Sprintf("steady-fg-%06d", seq)), []byte("active")); err == nil {
					fgWrites.Add(1)
				}
			}
		}
	}()

	waitDeadline := time.Now().Add(2 * time.Second)
	for fgWrites.Load() == 0 && time.Now().Before(waitDeadline) {
		time.Sleep(2 * time.Millisecond)
	}

	w := &db.bgStorageMaintain
	var didAnyWork bool
	for tick := 0; tick < 6; tick++ {
		worked, err := w.runOnceMode(context.Background(), db, true)
		if err != nil {
			close(stopWriter)
			writerWG.Wait()
			t.Fatalf("tick %d runOnceMode: %v", tick+1, err)
		}
		if worked {
			didAnyWork = true
		}
		if w.noProgressStreakAtomic.Load() > 0 {
			close(stopWriter)
			writerWG.Wait()
			t.Fatalf("tick %d unexpectedly engaged backoff: streak=%d", tick+1, w.noProgressStreakAtomic.Load())
		}
	}

	close(stopWriter)
	writerWG.Wait()

	if fgWrites.Load() == 0 {
		t.Fatalf("expected successful foreground writes during autonomous maintenance")
	}
	if !didAnyWork {
		t.Fatalf("expected autonomous maintenance to perform real compaction work under steady writes (initial debt=%+v)", planBefore.RemainingDebt)
	}

	planAfter, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("CompactStoragePlan after: %v", err)
	}
	assessAfter := assessBgStorageDebt(planAfter, treedbdb.CollectionMaintenancePlan{})
	if assessAfter.band != bgStorageBandConverged && assessAfter.reclaimableBytes >= assessBefore.reclaimableBytes {
		t.Fatalf("expected measurable reclamation or Band-0 convergence: before(band=%d reclaimable=%d) after(band=%d reclaimable=%d)",
			assessBefore.band, assessBefore.reclaimableBytes, assessAfter.band, assessAfter.reclaimableBytes)
	}

	// Verify all seeded keys remain intact and readable.
	wantVal := bytes.Repeat([]byte{byte('a' + rounds - 1)}, 4096)
	for _, idx := range []int{0, numKeys / 2, numKeys - 1} {
		got, err := db.Get([]byte(fmt.Sprintf("conv-%05d", idx)))
		if err != nil {
			t.Fatalf("Get conv-%05d: %v", idx, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("conv-%05d mismatch", idx)
		}
	}
}
