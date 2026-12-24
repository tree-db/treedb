package db

import (
	"context"
	"errors"
	"testing"
)

func TestSelectLeafGenerationPackCandidates(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission:              leafGenerationPlanAdmissionEligible,
		CandidateGenerationIDs: []uint64{3, 5},
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 3, BytesTotal: 120, BytesLive: 100, BytesDead: 20, BytesToCopy: 100, LivePages: 4},
			{GenerationID: 5, BytesTotal: 240, BytesLive: 180, BytesDead: 60, BytesToCopy: 180, LivePages: 7},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := len(selected.GenerationIDs), 2; got != want {
		t.Fatalf("len(GenerationIDs)=%d, want %d", got, want)
	}
	if got, want := selected.BytesToCopy, int64(280); got != want {
		t.Fatalf("BytesToCopy=%d, want %d", got, want)
	}
	if got, want := selected.ExpectedReclaimBytes, int64(80); got != want {
		t.Fatalf("ExpectedReclaimBytes=%d, want %d", got, want)
	}
	if got, want := selected.ExpectedReclaimPerByteCopiedPPM, ratioPPM(80, 280); got != want {
		t.Fatalf("ExpectedReclaimPerByteCopiedPPM=%d, want %d", got, want)
	}

	selected, err = SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{MaxGenerations: 1})
	if err != nil {
		t.Fatalf("MaxGenerations: %v", err)
	}
	if got, want := len(selected.GenerationIDs), 1; got != want || selected.GenerationIDs[0] != 5 {
		t.Fatalf("GenerationIDs=%v, want [5]", selected.GenerationIDs)
	}

	selected, err = SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{MaxBytesToCopy: 150})
	if err != nil {
		t.Fatalf("MaxBytesToCopy: %v", err)
	}
	if got, want := len(selected.GenerationIDs), 1; got != want || selected.GenerationIDs[0] != 3 {
		t.Fatalf("GenerationIDs=%v, want [3]", selected.GenerationIDs)
	}
}

func TestSelectLeafGenerationPackCandidates_SkipsOversizeCandidateToFitLaterRankedGeneration(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 7, BytesDead: 100, BytesLive: 100, BytesToCopy: 100},
			{GenerationID: 8, BytesDead: 30, BytesLive: 30, BytesToCopy: 30},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{MaxBytesToCopy: 50})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := selected.GenerationIDs, []uint64{8}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("GenerationIDs=%v, want %v", got, want)
	}
}

func TestSelectLeafGenerationPackCandidates_SelectsSingleOversizeActionableWhenNothingFits(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 42, BytesTotal: 1000, BytesDead: 600, BytesLive: 400, BytesToCopy: 400},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxBytesToCopy:             256,
		MinReclaimPerByteCopiedPPM: 100_000,
		allowSingleOversize:        true,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := selected.GenerationIDs, []uint64{42}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("GenerationIDs=%v, want %v", got, want)
	}
}

func TestSelectLeafGenerationPackCandidates_BoundedSelectsSingleOversizeActionableWhenNothingFits(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 42, BytesTotal: 1000, BytesDead: 500, BytesLive: 500, BytesToCopy: 500},
			{GenerationID: 43, BytesTotal: 1200, BytesDead: 700, BytesLive: 500, BytesToCopy: 500},
		},
	}
	for _, tc := range []struct {
		name    string
		maxGens int
	}{
		{name: "maxGens=1", maxGens: 1},
		{name: "maxGens=2", maxGens: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
				MaxGenerations:             tc.maxGens,
				MaxBytesToCopy:             256,
				MinReclaimPerByteCopiedPPM: 100_000,
				allowSingleOversize:        true,
			})
			if err != nil {
				t.Fatalf("SelectLeafGenerationPackCandidates(allowSingleOversize=true): %v", err)
			}
			if got, want := selected.GenerationIDs, []uint64{43}; len(got) != len(want) || got[0] != want[0] {
				t.Fatalf("GenerationIDs=%v, want %v", got, want)
			}
			if _, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
				MaxGenerations:             tc.maxGens,
				MaxBytesToCopy:             256,
				MinReclaimPerByteCopiedPPM: 100_000,
				allowSingleOversize:        false,
			}); err == nil {
				t.Fatalf("expected error when allowSingleOversize=false")
			}
		})
	}
}

func TestSelectLeafGenerationPackCandidates_StopsBeforeLowYieldCandidate(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 11, BytesTotal: 100, BytesLive: 20, BytesDead: 80, BytesToCopy: 20},
			{GenerationID: 12, BytesTotal: 100, BytesLive: 95, BytesDead: 5, BytesToCopy: 95},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{MinReclaimPerByteCopiedPPM: 800000})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := selected.GenerationIDs, []uint64{11}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("GenerationIDs=%v, want %v", got, want)
	}
	if got, want := selected.ExpectedReclaimPerByteCopiedPPM, ratioPPM(80, 20); got != want {
		t.Fatalf("ExpectedReclaimPerByteCopiedPPM=%d, want %d", got, want)
	}
}

func TestSelectLeafGenerationPackCandidates_BoundedWindowPrefersHigherReclaimSubset(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 31, BytesDead: 50, BytesLive: 5, BytesToCopy: 5},
			{GenerationID: 32, BytesDead: 180, BytesLive: 30, BytesToCopy: 30},
			{GenerationID: 33, BytesDead: 180, BytesLive: 30, BytesToCopy: 30},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxGenerations: 2,
		MaxBytesToCopy: 60,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := selected.GenerationIDs, []uint64{32, 33}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("GenerationIDs=%v, want %v", got, want)
	}
	if got, want := selected.ExpectedReclaimBytes, int64(360); got != want {
		t.Fatalf("ExpectedReclaimBytes=%d, want %d", got, want)
	}
	if got, want := selected.BytesToCopy, int64(60); got != want {
		t.Fatalf("BytesToCopy=%d, want %d", got, want)
	}
}

func TestSelectLeafGenerationPackCandidates_RejectsLowYieldPlanForSelection(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 7, BytesDead: 5, BytesLive: 95, BytesToCopy: 95},
		},
	}
	if _, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{MinReclaimPerByteCopiedPPM: 100000}); err == nil {
		t.Fatalf("expected low-yield first candidate to fail selection")
	}
}

func TestSelectLeafGenerationPackCandidates_RejectsNonEligiblePlan(t *testing.T) {
	plan := LeafGenerationPlan{Admission: leafGenerationPlanAdmissionReclaimPerCopyTooLow}
	if _, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{}); err == nil {
		t.Fatalf("expected non-eligible plan to fail")
	}
}

func TestSelectLeafGenerationPackCandidates_PreservesOversizeDebtWhenRemainingCandidateLowYield(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 21, BytesDead: 100, BytesLive: 100, BytesToCopy: 100},
			{GenerationID: 22, BytesDead: 5, BytesLive: 35, BytesToCopy: 35},
		},
	}
	_, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxBytesToCopy:             50,
		MinReclaimPerByteCopiedPPM: 200000,
	})
	if err == nil {
		t.Fatal("expected oversize selection error")
	}
	if errors.Is(err, errLeafGenerationPackSelectionThreshold) {
		t.Fatalf("errors.Is(threshold)=true for mixed oversize/threshold rejection: %v", err)
	}
	if got := err.Error(); got != "leaf generation pack selection: no candidate generations fit max-bytes-to-copy=50" {
		t.Fatalf("error=%q, want oversize no-fit error", got)
	}
}

func TestSelectLeafGenerationPackCandidates_ThresholdErrorIsSentinelAndUnwrapsDetail(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 7, BytesDead: 5, BytesLive: 95, BytesToCopy: 95},
		},
	}
	_, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{MinReclaimPerByteCopiedPPM: 100000})
	if err == nil {
		t.Fatal("expected low-yield selection error")
	}
	if !errors.Is(err, errLeafGenerationPackSelectionThreshold) {
		t.Fatalf("errors.Is(threshold)=false for %T %v", err, err)
	}
	if unwrapped := errors.Unwrap(err); unwrapped == nil || unwrapped == errLeafGenerationPackSelectionThreshold {
		t.Fatalf("Unwrap()=%v, want underlying detail error", unwrapped)
	}
	if got := err.Error(); got != "leaf generation pack selection: no candidate generations satisfy min-reclaim-per-byte-copied-ppm=100000" {
		t.Fatalf("error=%q, want detailed threshold error", got)
	}
}

func TestSelectLeafGenerationPackCandidates_OversizeLowYieldCandidateIsThresholdDebt(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 40, BytesDead: 5, BytesLive: 95, BytesToCopy: 95},
		},
	}
	_, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxBytesToCopy:             50,
		MinReclaimPerByteCopiedPPM: 100000,
	})
	if err == nil {
		t.Fatal("expected low-yield threshold error")
	}
	if !errors.Is(err, errLeafGenerationPackSelectionThreshold) {
		t.Fatalf("errors.Is(threshold)=false for oversize low-yield candidate: %v", err)
	}
}

func TestSelectLeafGenerationPackCandidates_BoundedLowYieldCombinationsRemainThresholdDebt(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 41, BytesDead: 5, BytesLive: 45, BytesToCopy: 45},
			{GenerationID: 42, BytesDead: 5, BytesLive: 45, BytesToCopy: 45},
		},
	}
	_, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxGenerations:             2,
		MaxBytesToCopy:             50,
		MinReclaimPerByteCopiedPPM: 500000,
	})
	if err == nil {
		t.Fatal("expected low-yield threshold error")
	}
	if !errors.Is(err, errLeafGenerationPackSelectionThreshold) {
		t.Fatalf("errors.Is(threshold)=false for bounded low-yield copy-bound combinations: %v", err)
	}
}

func TestSelectLeafGenerationPackCandidates_PrioritizesOversizeErrorWhenNothingFits(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 13, BytesDead: 100, BytesLive: 100, BytesToCopy: 100},
			{GenerationID: 14, BytesDead: 90, BytesLive: 90, BytesToCopy: 90},
		},
	}
	_, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxBytesToCopy:             50,
		MinReclaimPerByteCopiedPPM: 900000,
	})
	if err == nil {
		t.Fatal("expected oversize selection error")
	}
	if got := err.Error(); got != "leaf generation pack selection: no candidate generations fit max-bytes-to-copy=50" {
		t.Fatalf("error=%q, want oversize no-fit error", got)
	}
}

func TestSelectLeafGenerationPackCandidates_ForceBypassesReclaimThresholds(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 17, BytesDead: 5, BytesLive: 95, BytesToCopy: 95},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		Force:                      true,
		MinExpectedReclaimBytes:    100,
		MinExpectedReclaimRatioPPM: 900000,
		MinReclaimPerByteCopiedPPM: 900000,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := selected.GenerationIDs, []uint64{17}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("GenerationIDs=%v, want %v", got, want)
	}
}

func TestSelectLeafGenerationPackCandidates_MaxBytesOnlyUsesGreedySelection(t *testing.T) {
	plan := LeafGenerationPlan{
		Admission: leafGenerationPlanAdmissionEligible,
		Candidates: []LeafGenerationPlanGeneration{
			{GenerationID: 21, BytesDead: 100, BytesLive: 10, BytesToCopy: 10},
			{GenerationID: 22, BytesDead: 300, BytesLive: 30, BytesToCopy: 30},
			{GenerationID: 23, BytesDead: 250, BytesLive: 20, BytesToCopy: 20},
		},
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxBytesToCopy: 30,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if got, want := selected.GenerationIDs, []uint64{21, 23}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("GenerationIDs=%v, want %v", got, want)
	}
}

func TestSelectLeafGenerationPackCandidates_BoundedAdversarialFrontier(t *testing.T) {
	candidates := make([]LeafGenerationPlanGeneration, 25)
	for i := range candidates {
		sz := int64(16<<20) + (int64(1) << uint(i))
		candidates[i] = LeafGenerationPlanGeneration{
			GenerationID: uint64(100 + i),
			BytesTotal:   sz * 2,
			BytesLive:    sz,
			BytesDead:    sz,
			BytesToCopy:  sz,
		}
	}
	plan := LeafGenerationPlan{
		Admission:  leafGenerationPlanAdmissionEligible,
		Candidates: candidates,
	}
	selected, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxGenerations: 14,
		MaxBytesToCopy: 256 << 20,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates(adversarial): %v", err)
	}
	if len(selected.GenerationIDs) == 0 || len(selected.GenerationIDs) > 14 {
		t.Fatalf("unexpected selected count=%d (want 1..14)", len(selected.GenerationIDs))
	}
	if selected.BytesToCopy > 256<<20 {
		t.Fatalf("BytesToCopy=%d exceeds 256 MiB budget", selected.BytesToCopy)
	}
}

func TestSelectLeafGenerationPackCandidatesWithContext_Canceled(t *testing.T) {
	candidates := make([]LeafGenerationPlanGeneration, 25)
	for i := range candidates {
		sz := int64(16<<20) + (int64(1) << uint(i))
		candidates[i] = LeafGenerationPlanGeneration{
			GenerationID: uint64(100 + i),
			BytesTotal:   sz * 2,
			BytesLive:    sz,
			BytesDead:    sz,
			BytesToCopy:  sz,
		}
	}
	plan := LeafGenerationPlan{
		Admission:  leafGenerationPlanAdmissionEligible,
		Candidates: candidates,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := SelectLeafGenerationPackCandidatesWithContext(ctx, plan, LeafGenerationPackSelectOptions{
		MaxGenerations: 0,
		MaxBytesToCopy: 256 << 20,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("greedy canceled err=%v want context.Canceled", err)
	}
	if _, err := SelectLeafGenerationPackCandidatesWithContext(ctx, plan, LeafGenerationPackSelectOptions{
		MaxGenerations: 12,
		MaxBytesToCopy: 256 << 20,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("bounded canceled err=%v want context.Canceled", err)
	}
}

func TestSelectLeafGenerationPackCandidates_CodecUpgradeContinuesPastThresholdRejectedZSTD(t *testing.T) {
	// Sealed ZSTD generation (gen 10) has small dead bytes below
	// MinReclaimPerByteCopiedPPM and ranks ahead of a sealed LZ4 generation
	// (gen 20) with 0 dead bytes. Unbounded greedy selection for
	// CompactStorageFull must skip gen 10 and still select gen 20 for ZSTD repack.
	plan := LeafGenerationPlan{
		Admission:              leafGenerationPlanAdmissionEligible,
		ExpectedReclaimBytes:   1 << 20,
		CodecUpgradeCandidates: 1,
		Candidates: []LeafGenerationPlanGeneration{
			{
				GenerationID:         10,
				State:                leafGenerationStateSealed,
				BytesTotal:           20 << 20,
				BytesLive:            19 << 20,
				BytesDead:            1 << 20, // ~5.3% dead/live, below 25% threshold
				BytesToCopy:          19 << 20,
				Eligible:             true,
				CodecUpgradeEligible: false,
			},
			{
				GenerationID:         20,
				State:                leafGenerationStateSealed,
				BytesTotal:           16 << 20,
				BytesLive:            16 << 20,
				BytesDead:            0,
				BytesToCopy:          16 << 20,
				Eligible:             true,
				CodecUpgradeEligible: true,
			},
		},
	}

	sel, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxGenerations:             0,
		MaxBytesToCopy:             1 << 30,
		MinReclaimPerByteCopiedPPM: 250_000,
		allowCodecUpgradeRepack:    true,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if len(sel.GenerationIDs) != 1 || sel.GenerationIDs[0] != 20 {
		t.Fatalf("selected generation IDs = %v, want [20]", sel.GenerationIDs)
	}
}

func TestLeafGenerationPlan_SmallGenWithMinorDeadBytesConsolidates(t *testing.T) {
	// Four sealed <12 MiB generations each with small non-zero dead bytes
	// (100 KiB / 8 MiB = 1.25%) must be admitted and consolidated instead of
	// falling into the dead zone between normal pack and zero-dead consolidation.
	var cands []LeafGenerationPlanGeneration
	for i := uint64(1); i <= 4; i++ {
		cands = append(cands, LeafGenerationPlanGeneration{
			GenerationID:          i,
			State:                 leafGenerationStateSealed,
			BytesTotal:            8 << 20,
			BytesLive:             (8 << 20) - (100 << 10),
			BytesDead:             100 << 10,
			BytesToCopy:           (8 << 20) - (100 << 10),
			Eligible:              true,
			ConsolidationEligible: true,
		})
	}
	plan := LeafGenerationPlan{
		Generations:             cands,
		Candidates:              cands,
		ConsolidationCandidates: len(cands),
		ExpectedReclaimBytes:    4 * (100 << 10),
		ExpectedReclaimRatioPPM: ratioPPM(4*(100<<10), 4*(8<<20)),
	}
	planOpts := LeafGenerationPlanOptions{
		MinExpectedReclaimBytes:                   256 << 10,
		MinExpectedReclaimRatioPPM:                250_000,
		consolidateSmallGenerationMinBytes:        compactStorageFullConsolidateSmallGenMinBytes,
		consolidateSmallGenerationMaxBytes:        compactStorageFullConsolidateSmallGenMaxBytes,
		consolidateSmallGenerationMinCount:        compactStorageFullConsolidateSmallGenMinCount,
		consolidateSmallGenerationStandaloneCount: compactStorageFullConsolidateSmallGenStandaloneCount,
	}
	plan.Admission = leafGenerationPlanAdmission(planOpts, plan)
	if plan.Admission != leafGenerationPlanAdmissionEligible {
		t.Fatalf("Admission=%q, want %q", plan.Admission, leafGenerationPlanAdmissionEligible)
	}
	sel, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MinExpectedReclaimBytes:    256 << 10,
		MinExpectedReclaimRatioPPM: 250_000,
		MaxBytesToCopy:             256 << 20,
		allowZeroDeadConsolidation: true,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if len(sel.GenerationIDs) != 4 {
		t.Fatalf("selected %d generations (%v), want 4", len(sel.GenerationIDs), sel.GenerationIDs)
	}
}

func TestLeafGenerationPackSelect_PositiveDeadConsolidationCandidatesMeetAggregateReclaim(t *testing.T) {
	// One non-small candidate (128 KiB dead) + two small consolidation-tagged
	// candidates (80 KiB dead each) meet a 256 KiB aggregate reclaim floor
	// together (288 KiB) even though only 2 consolidation candidates exist
	// (below standalone minimum 4) and the single large candidate alone is 128 KiB.
	plan := LeafGenerationPlan{
		Admission:               leafGenerationPlanAdmissionEligible,
		ConsolidationCandidates: 2,
		ExpectedReclaimBytes:    (128 + 80 + 80) << 10,
		Candidates: []LeafGenerationPlanGeneration{
			{
				GenerationID: 1,
				State:        leafGenerationStateSealed,
				BytesTotal:   16 << 20,
				BytesLive:    (16 << 20) - (128 << 10),
				BytesDead:    128 << 10,
				BytesToCopy:  (16 << 20) - (128 << 10),
				Eligible:     true,
			},
			{
				GenerationID:          2,
				State:                 leafGenerationStateSealed,
				BytesTotal:            8 << 20,
				BytesLive:             (8 << 20) - (80 << 10),
				BytesDead:             80 << 10,
				BytesToCopy:           (8 << 20) - (80 << 10),
				Eligible:              true,
				ConsolidationEligible: true,
			},
			{
				GenerationID:          3,
				State:                 leafGenerationStateSealed,
				BytesTotal:            8 << 20,
				BytesLive:             (8 << 20) - (80 << 10),
				BytesDead:             80 << 10,
				BytesToCopy:           (8 << 20) - (80 << 10),
				Eligible:              true,
				ConsolidationEligible: true,
			},
		},
	}

	sel, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MinExpectedReclaimBytes:    256 << 10,
		MaxBytesToCopy:             64 << 20,
		allowZeroDeadConsolidation: true,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if len(sel.GenerationIDs) != 3 {
		t.Fatalf("selected %v, want all 3 generations meeting aggregate reclaim", sel.GenerationIDs)
	}
}

func TestCompactStorageFullPlanOptions_ForwardsReclaimPerCopyToSmallGenClassification(t *testing.T) {
	// Verify the production CompactStorageFull -> leafGenerationPackFromPlanPlanOptions
	// conversion forwards default MinReclaimPerByteCopiedPPM (10,000 PPM) into
	// small-generation classification without applying it to whole-plan admission.
	fromPlan := compactStorageLeafPackFromPlanOptions(CompactStorageOptions{
		Mode: CompactStorageFull,
	}, nil, nil)
	planOpts := leafGenerationPackFromPlanPlanOptions(fromPlan)
	if planOpts.MinReclaimPerByteCopiedPPM != 0 {
		t.Fatalf("whole-plan MinReclaimPerByteCopiedPPM=%d, want 0", planOpts.MinReclaimPerByteCopiedPPM)
	}
	if planOpts.consolidateSmallGenerationMinReclaimPerByteCopiedPPM != leafGenerationPackDefaultMinReclaimPerByteCopiedPPM {
		t.Fatalf("consolidateSmallGenerationMinReclaimPerByteCopiedPPM=%d, want %d",
			planOpts.consolidateSmallGenerationMinReclaimPerByteCopiedPPM,
			leafGenerationPackDefaultMinReclaimPerByteCopiedPPM)
	}
}

func TestLeafGenerationPackSelect_InBudgetPositiveDeadPreferredOverOversizeAndCopyLimit(t *testing.T) {
	// One oversized regular generation (300 MiB copy, 4 MiB dead) + two small
	// consolidation-tagged generations (4 MiB copy, 100 KiB dead each) under
	// a 10 MiB copy cap and 192 KiB reclaim floor.
	plan := LeafGenerationPlan{
		Admission:               leafGenerationPlanAdmissionEligible,
		ConsolidationCandidates: 2,
		ExpectedReclaimBytes:    (4 << 20) + (200 << 10),
		Candidates: []LeafGenerationPlanGeneration{
			{
				GenerationID: 1,
				State:        leafGenerationStateSealed,
				BytesTotal:   304 << 20,
				BytesLive:    300 << 20,
				BytesDead:    4 << 20,
				BytesToCopy:  300 << 20,
				Eligible:     true,
			},
			{
				GenerationID:          2,
				State:                 leafGenerationStateSealed,
				BytesTotal:            (4 << 20) + (100 << 10),
				BytesLive:             4 << 20,
				BytesDead:             100 << 10,
				BytesToCopy:           4 << 20,
				Eligible:              true,
				ConsolidationEligible: true,
			},
			{
				GenerationID:          3,
				State:                 leafGenerationStateSealed,
				BytesTotal:            (4 << 20) + (100 << 10),
				BytesLive:             4 << 20,
				BytesDead:             100 << 10,
				BytesToCopy:           4 << 20,
				Eligible:              true,
				ConsolidationEligible: true,
			},
		},
	}

	for _, allowOversize := range []bool{false, true} {
		sel, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
			MinExpectedReclaimBytes:    192 << 10,
			MaxBytesToCopy:             10 << 20,
			allowZeroDeadConsolidation: true,
			allowSingleOversize:        allowOversize,
		})
		if err != nil {
			t.Fatalf("allowOversize=%t SelectLeafGenerationPackCandidates: %v", allowOversize, err)
		}
		if len(sel.GenerationIDs) != 2 || sel.GenerationIDs[0] != 2 || sel.GenerationIDs[1] != 3 {
			t.Fatalf("allowOversize=%t selected %v, want [2 3] (in-budget positive-dead batch)", allowOversize, sel.GenerationIDs)
		}
	}
}

func TestLeafGenerationPackSelect_BoundedOptimizesWithPositiveDeadConsolidationCandidates(t *testing.T) {
	// Regular candidate copies 10 MiB to reclaim 256 KiB; two consolidation-tagged
	// candidates each copy 5 MiB to reclaim 160 KiB (320 KiB total within the
	// 10 MiB / 2-generation budget). Bounded selection must pick [2 3].
	plan := LeafGenerationPlan{
		Admission:               leafGenerationPlanAdmissionEligible,
		ConsolidationCandidates: 2,
		ExpectedReclaimBytes:    (256 + 160 + 160) << 10,
		Candidates: []LeafGenerationPlanGeneration{
			{
				GenerationID: 1,
				State:        leafGenerationStateSealed,
				BytesTotal:   (10 << 20) + (256 << 10),
				BytesLive:    10 << 20,
				BytesDead:    256 << 10,
				BytesToCopy:  10 << 20,
				Eligible:     true,
			},
			{
				GenerationID:          2,
				State:                 leafGenerationStateSealed,
				BytesTotal:            (5 << 20) + (160 << 10),
				BytesLive:             5 << 20,
				BytesDead:             160 << 10,
				BytesToCopy:           5 << 20,
				Eligible:              true,
				ConsolidationEligible: true,
			},
			{
				GenerationID:          3,
				State:                 leafGenerationStateSealed,
				BytesTotal:            (5 << 20) + (160 << 10),
				BytesLive:             5 << 20,
				BytesDead:             160 << 10,
				BytesToCopy:           5 << 20,
				Eligible:              true,
				ConsolidationEligible: true,
			},
		},
	}

	sel, err := SelectLeafGenerationPackCandidates(plan, LeafGenerationPackSelectOptions{
		MaxGenerations:             2,
		MaxBytesToCopy:             10 << 20,
		MinExpectedReclaimBytes:    192 << 10,
		allowZeroDeadConsolidation: true,
	})
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
	}
	if len(sel.GenerationIDs) != 2 || sel.GenerationIDs[0] != 2 || sel.GenerationIDs[1] != 3 {
		t.Fatalf("selected %v, want [2 3] (320 KiB > 256 KiB within budget)", sel.GenerationIDs)
	}
}
