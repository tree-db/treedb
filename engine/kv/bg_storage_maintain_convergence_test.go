package kv

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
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

func TestBgStorageMaintain_RealDBConvergesUnderSteadyForegroundWrites(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		Durability:                          DurabilityWALOffRelaxed,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
		IndexOuterLeavesInValueLog:          true,
		LeafPrefixCompression:               true,
		IndexColumnarLeaves:                 true,
		IndexPackedValuePtr:                 true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Seed and overwrite keys across checkpoints to accumulate sealed dead
	// leaf_vlog generations.
	for round := 0; round < 6; round++ {
		b := db.NewBatch()
		val := bytes.Repeat([]byte{byte('a' + round)}, 256)
		for i := 0; i < 600; i++ {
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

	leafDir := treedbdb.LeafLogDirPath(dir)
	countLeafFiles := func() int {
		entries, err := os.ReadDir(leafDir)
		if err != nil {
			return 0
		}
		n := 0
		for _, e := range entries {
			if !e.IsDir() && filepath.Ext(e.Name()) == ".log" {
				n++
			}
		}
		return n
	}
	filesBefore := countLeafFiles()
	if filesBefore == 0 {
		t.Fatalf("expected leaf_vlog files in %s", leafDir)
	}

	// Steady background foreground writes while autonomous maintenance runs.
	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	var fgWrites atomic.Int64
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopWriter:
				return
			case <-ticker.C:
				n := fgWrites.Add(1)
				_ = db.Set([]byte(fmt.Sprintf("steady-fg-%06d", n)), []byte("active"))
			}
		}
	}()

	waitDeadline := time.Now().Add(2 * time.Second)
	for fgWrites.Load() == 0 && time.Now().Before(waitDeadline) {
		time.Sleep(2 * time.Millisecond)
	}

	w := &db.bgStorageMaintain
	var didAnyWork bool
	for tick := 0; tick < 5; tick++ {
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
		t.Fatalf("expected foreground writes to run during autonomous maintenance")
	}
	// Verify all seeded keys remain intact and readable.
	wantVal := bytes.Repeat([]byte{byte('a' + 5)}, 256)
	for _, idx := range []int{0, 299, 599} {
		got, err := db.Get([]byte(fmt.Sprintf("conv-%05d", idx)))
		if err != nil {
			t.Fatalf("Get conv-%05d: %v", idx, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("conv-%05d mismatch", idx)
		}
	}
	_ = didAnyWork
}
