package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"runtime"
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

	// Small sealed consolidation candidates that ALSO qualify for codec upgrade
	// must NOT be masked as pure codec-upgrade debt; they still trigger count bands.
	consolAndCodec := make([]treedbdb.LeafGenerationPlanGeneration, 14)
	for i := range consolAndCodec {
		consolAndCodec[i] = treedbdb.LeafGenerationPlanGeneration{
			GenerationID:          uint64(i + 1),
			BytesTotal:            64 << 10,
			BytesLive:             64 << 10,
			BytesDead:             0,
			Eligible:              true,
			ConsolidationEligible: true,
			CodecUpgradeEligible:  true,
		}
	}
	consolAssessment := assessBgStorageDebt(CompactStorageStats{
		Before: baseUsage,
		LeafGenerationPlan: treedbdb.LeafGenerationPlan{
			Candidates:              consolAndCodec,
			ConsolidationCandidates: len(consolAndCodec),
			CodecUpgradeCandidates:  len(consolAndCodec),
		},
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: len(consolAndCodec),
			LeafPackBytes:       0,
		},
	}, treedbdb.CollectionMaintenancePlan{})
	if consolAssessment.band != bgStorageBandModerate || consolAssessment.actionableLeafGens != len(consolAndCodec) {
		t.Fatalf("consolidation+codec candidates: got band=%d gens=%d, want band=%d gens=%d",
			consolAssessment.band, consolAssessment.actionableLeafGens, bgStorageBandModerate, len(consolAndCodec))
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

func TestBgStorageMaintain_Sub1MiBZeroDeadLeafGenerationsConvergeToNoOp(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online leaf-generation pack promotion unsupported on windows")
	}
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALDurable, dir)
	opts.FlushThreshold = 256 << 10
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = time.Hour
	opts.DisableBackgroundPrune = true
	opts.ValueLog.PointerThreshold = 512
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 16 << 10

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	dbClosed := false
	defer func() {
		if !dbClosed {
			_ = db.Close()
		}
	}()

	// Write one sorted batch followed by one Checkpoint so every rolled 16 KiB
	// sealed leaf_vlog generation is strictly 100%-live (0 dead bytes) and
	// sub-1 MiB, accumulating >= defaultBgCompactBand1LeafGenCount (12) gens.
	const numKeys = 10000
	expected := make(map[string][]byte, numKeys)
	b := db.NewBatch()
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("bg-sub1m-%06d", i)
		v := make([]byte, 200)
		copy(v[:120], bytes.Repeat([]byte(`{"kind":"trace","scope":"sub1m"}`), 4))
		binary.BigEndian.PutUint32(v[120:124], uint32(i))
		for j := 124; j < len(v); j++ {
			v[j] = byte((i*17 + j*31) ^ (i >> 2))
		}
		expected[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			_ = b.Close()
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	ctx := context.Background()
	beforePlan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageDefault})
	if err != nil {
		t.Fatalf("CompactStoragePlan(before): %v", err)
	}
	sub1MiBSealedBefore := 0
	for _, g := range beforePlan.LeafGenerationPlan.Generations {
		if g.State == "sealed" && g.BytesLive > 0 && g.BytesDead == 0 && g.BytesTotal > 0 && g.BytesTotal < 1<<20 && g.ConsolidationEligible {
			sub1MiBSealedBefore++
		}
	}
	if sub1MiBSealedBefore < defaultBgCompactBand1LeafGenCount {
		t.Fatalf("expected >= %d sub-1 MiB zero-dead sealed consolidation generations before maintenance, got %d (plan=%+v)",
			defaultBgCompactBand1LeafGenCount, sub1MiBSealedBefore, beforePlan.LeafGenerationPlan.Generations)
	}

	// Pass 1 (autonomous): must trigger Full consolidation and make progress without backoff.
	didWork, err := db.bgStorageMaintain.runOnceMode(ctx, db, true)
	if err != nil || !didWork {
		t.Fatalf("autonomous pass 1: didWork=%v err=%v want true, nil", didWork, err)
	}
	if db.bgStorageMaintain.noProgressStreakAtomic.Load() != 0 || db.bgStorageMaintain.backoffUntilUnix.Load() != 0 {
		t.Fatalf("autonomous pass 1 unexpectedly armed backoff: streak=%d until=%d",
			db.bgStorageMaintain.noProgressStreakAtomic.Load(), db.bgStorageMaintain.backoffUntilUnix.Load())
	}

	// Pass 2 (autonomous): must converge cleanly to a no-op Band 0 steady state.
	didWork2, err := db.bgStorageMaintain.runOnceMode(ctx, db, true)
	if err != nil {
		t.Fatalf("autonomous pass 2: err=%v", err)
	}
	if didWork2 {
		t.Fatalf("autonomous pass 2: expected converged no-op, got didWork=true (band=%d)",
			db.bgStorageMaintain.lastBand.Load())
	}
	if gotBand := bgStorageBand(db.bgStorageMaintain.lastBand.Load()); gotBand != bgStorageBandConverged {
		t.Fatalf("autonomous pass 2: got band=%d, want %d (converged)", gotBand, bgStorageBandConverged)
	}

	afterPlan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageDefault})
	if err != nil {
		t.Fatalf("CompactStoragePlan(after): %v", err)
	}
	sealedAfter := 0
	for _, g := range afterPlan.LeafGenerationPlan.Generations {
		if g.State == "sealed" && g.BytesLive > 0 {
			sealedAfter++
		}
	}
	if sealedAfter > 3 {
		t.Fatalf("expected <= 3 live sealed generations after autonomous consolidation, got %d (generations=%+v)",
			sealedAfter, afterPlan.LeafGenerationPlan.Generations)
	}
	if afterPlan.RemainingDebt.LeafPackGenerations != 0 {
		t.Fatalf("expected RemainingDebt.LeafPackGenerations=0 after convergence, got %+v", afterPlan.RemainingDebt)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	dbClosed = true

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for k, want := range expected {
		got, err := reopened.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("reopened Get(%q): err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
}

func TestBgStorageMaintain_LeafBackoffAfterNewCommitsSettle(t *testing.T) {
	for _, outcome := range []string{"progress", "stalled", "error", "no-leaf-debt"} {
		t.Run(outcome, func(t *testing.T) {
			db, err := openBackendWithCachedServices(Options{
				Dir:                                 t.TempDir(),
				BackgroundIndexVacuumInterval:       -1,
				BackgroundStorageCompactionInterval: time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			w := &db.bgStorageMaintain
			now := time.Unix(1_700_000_000, 0)
			var plans int
			usage := []CompactStorageUsage{{Name: "value_vlog", Bytes: 5 << 20}, {Name: "leaf_vlog", Bytes: 4 << 20}}
			debt := CompactStorageDebt{ValueLogGCSegments: 16, ValueLogGCBytes: 3 << 20}
			if outcome != "no-leaf-debt" {
				debt.LeafPackGenerations, debt.LeafGCGenerations = 7, 21
			}
			w.stateMu.Lock()
			w.nowFn = func() time.Time { return now }
			w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
				plans++
				return CompactStorageStats{Before: usage, RemainingDebt: debt}, nil
			}
			w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
				if opts.Mode != CompactStorageFull {
					t.Fatalf("mode %v, want full", opts.Mode)
				}
				if outcome == "error" {
					return CompactStorageStats{}, fmt.Errorf("storage failure")
				}
				if plans == 1 {
					// This publication belongs to the pass, so it must not
					// count as a later commit that can trigger a retry.
					if err := db.backend.Set([]byte("during-pass"), []byte("value")); err != nil {
						t.Fatal(err)
					}
				}
				if plans == 2 && outcome == "progress" {
					return CompactStorageStats{After: usage, LeafGenerationGC: treedbdb.LeafGenerationGCStats{FilesDeleted: 21}}, nil
				}
				return CompactStorageStats{After: usage, RemainingDebt: debt}, nil
			}
			w.stateMu.Unlock()

			run := func(after time.Duration, wantPlans int, wantStreak uint64) {
				t.Helper()
				now = now.Add(after)
				_, err := w.runOnceMode(context.Background(), db, true)
				if (err != nil) != (after == 0 && outcome == "error") {
					t.Fatalf("unexpected run result: %v", err)
				}
				if plans != wantPlans || w.noProgressStreakAtomic.Load() != wantStreak || (w.backoffUntilUnix.Load() != 0) != (wantStreak != 0) {
					t.Fatalf("plans=%d streak=%d deadline=%d, want plans=%d streak=%d", plans, w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load(), wantPlans, wantStreak)
				}
			}
			write := func(v byte) {
				t.Helper()
				if err := db.backend.Set([]byte("key"), []byte{v}); err != nil {
					t.Fatal(err)
				}
			}
			run(0, 1, 1)
			run(time.Second, 1, 1)
			run(time.Minute, 1, 1) // unchanged database
			write(1)
			run(time.Second, 1, 1)
			write(2)
			run(defaultBgCompactWriteQuietWindow, 1, 1) // another commit restarts the quiet period
			run(defaultBgCompactWriteQuietWindow-time.Millisecond, 1, 1)
			switch outcome {
			case "progress":
				run(time.Millisecond, 2, 0)
			case "stalled":
				run(time.Millisecond, 2, 2)
				write(3)
				run(time.Second, 2, 2)
				run(time.Minute, 2, 2)
			default:
				run(time.Minute, 1, 1)
			}
		})
	}
}
