package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
)

func TestAssessBgStorageDebt_ActionableLeafGenerationCountBands(t *testing.T) {
	baseUsage := []CompactStorageUsage{
		{Name: "value_vlog", Bytes: 10 << 20},
		{Name: "leaf_vlog", Bytes: 256 << 10},
	}

	// Below Band 1 count threshold (11 tiny generations, <1.25x bloat, <4 MiB reclaimable) -> Band 0.
	below := assessBgStorageDebt(CompactStorageStats{
		Before: baseUsage,
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 11,
			LeafPackBytes:       128 << 10,
		},
	}, treedbdb.CollectionMaintenancePlan{})
	if below.band != bgStorageBandConverged {
		t.Fatalf("11 tiny leaf generations: got band=%d, want %d", below.band, bgStorageBandConverged)
	}

	// At Band 1 count threshold (12 small actionable generations) -> Band 1 (Quick).
	band1 := assessBgStorageDebt(CompactStorageStats{
		Before: baseUsage,
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 10,
			LeafPackBytes:       128 << 10,
			LeafGCGenerations:   2,
			LeafGCBytes:         16 << 10,
		},
	}, treedbdb.CollectionMaintenancePlan{})
	if band1.band != bgStorageBandModerate || band1.actionableLeafGens != 12 {
		t.Fatalf("12 actionable leaf generations: got band=%d gens=%d, want band=%d gens=12",
			band1.band, band1.actionableLeafGens, bgStorageBandModerate)
	}

	// At Band 2 count threshold (24 small actionable generations) -> Band 2 (Full).
	band2 := assessBgStorageDebt(CompactStorageStats{
		Before: baseUsage,
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 24,
			LeafPackBytes:       192 << 10,
		},
	}, treedbdb.CollectionMaintenancePlan{})
	if band2.band != bgStorageBandBloated || band2.actionableLeafGens != 24 {
		t.Fatalf("24 actionable leaf generations: got band=%d gens=%d, want band=%d gens=24",
			band2.band, band2.actionableLeafGens, bgStorageBandBloated)
	}

	// Pure 0%-dead codec-upgrade candidates must NOT trigger leaf-gen count bands.
	codecCandidates := make([]treedbdb.LeafGenerationPlanGeneration, 30)
	for i := range codecCandidates {
		codecCandidates[i] = treedbdb.LeafGenerationPlanGeneration{
			GenerationID:         uint64(i + 1),
			BytesDead:            0,
			CodecUpgradeEligible: true,
		}
	}
	codecOnly := assessBgStorageDebt(CompactStorageStats{
		Before: baseUsage,
		LeafGenerationPlan: treedbdb.LeafGenerationPlan{
			Candidates:             codecCandidates,
			CodecUpgradeCandidates: len(codecCandidates),
		},
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: len(codecCandidates),
			LeafPackBytes:       0,
		},
	}, treedbdb.CollectionMaintenancePlan{})
	if codecOnly.band != bgStorageBandConverged || codecOnly.actionableLeafGens != 0 {
		t.Fatalf("pure codec-upgrade candidates: got band=%d gens=%d, want band=%d gens=0",
			codecOnly.band, codecOnly.actionableLeafGens, bgStorageBandConverged)
	}
}

func TestBgStorageMaintain_LeafGenCountReductionCountsAsProgress(t *testing.T) {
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
	var step atomic.Int32

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "value_vlog", Bytes: 10 << 20},
				{Name: "leaf_vlog", Bytes: 256 << 10},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 24,
				LeafPackBytes:       128 << 10,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		if opts.Mode != CompactStorageFull {
			t.Errorf("expected Band 2 CompactStorageFull for 24 leaf gens, got mode=%v", opts.Mode)
		}
		switch step.Add(1) {
		case 1:
			// Pass 1: reduced 24 -> 14 tiny generations (<64 KiB reclaimed) -> must count as progress.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 10 << 20}, {Name: "leaf_vlog", Bytes: 256 << 10}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 10 << 20}, {Name: "leaf_vlog", Bytes: 224 << 10}},
				LeafGenerationGC: treedbdb.LeafGenerationGCStats{
					GenerationsDeleted: 10,
					FilesDeleted:       10,
					BytesDeleted:       32 << 10,
				},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 14,
					LeafPackBytes:       96 << 10,
				},
			}, nil
		default:
			// Pass 2 (negative control): zero reduction (24 -> 24, 0 bytes) -> MUST arm backoff.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 10 << 20}, {Name: "leaf_vlog", Bytes: 256 << 10}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 10 << 20}, {Name: "leaf_vlog", Bytes: 256 << 10}},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 24,
					LeafPackBytes:       128 << 10,
				},
			}, nil
		}
	}
	w.stateMu.Unlock()

	did1, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did1 {
		t.Fatalf("pass 1: didWork=%v err=%v want true, nil", did1, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1: leaf-generation count reduction (24->14) unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 2: zero-reduction leaf-gen pass should arm backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBgStorageMaintain_CountOnlyLiveLeafGenerationsUsesFullModeAndBacksOffOnNoOp(t *testing.T) {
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
	var gotMode CompactStorageMode
	var step atomic.Int32

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		// 14 fully-live (0 dead bytes) small sealed generations -> Band 1 by count only.
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "value_vlog", Bytes: 20 << 20},
				{Name: "leaf_vlog", Bytes: 28 << 20},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 14,
				LeafPackBytes:       0,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		gotMode = opts.Mode
		switch step.Add(1) {
		case 1:
			// Pass 1: Full-mode consolidation packs 14 -> 2 generations (0 dead bytes).
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 20 << 20}, {Name: "leaf_vlog", Bytes: 28 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 20 << 20}, {Name: "leaf_vlog", Bytes: 28 << 20}},
				LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
					{Ran: true},
				},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 2,
					LeafPackBytes:       0,
				},
			}, nil
		default:
			// Pass 2 (negative control): 0-dead-byte count-only debt that stays at 14 -> MUST arm backoff.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 20 << 20}, {Name: "leaf_vlog", Bytes: 28 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 20 << 20}, {Name: "leaf_vlog", Bytes: 28 << 20}},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 14,
					LeafPackBytes:       0,
				},
			}, nil
		}
	}
	w.stateMu.Unlock()

	did1, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did1 {
		t.Fatalf("pass 1: didWork=%v err=%v want true, nil", did1, err)
	}
	if gotMode != CompactStorageFull {
		t.Fatalf("pass 1: count-only Band 1 leaf-gen consolidation used mode=%v, want %v", gotMode, CompactStorageFull)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1: successful consolidation (14->2) unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 2: zero-reduction 0-dead-byte leaf-gen pass must arm backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}
