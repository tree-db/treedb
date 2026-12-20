package db

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func buildScaleLeafGenerationPlan(n int, seed int64, adversarialEqualRatio bool) LeafGenerationPlan {
	rng := rand.New(rand.NewSource(seed))
	candidates := make([]LeafGenerationPlanGeneration, n)
	var totalBytes, liveBytes, deadBytes int64
	for i := 0; i < n; i++ {
		var live, dead int64
		if adversarialEqualRatio {
			// Diverse sizes with identical 1:1 dead:live ratio so every subset
			// has a unique (bytesToCopy, bytesDead) point on the Pareto frontier.
			sz := int64(256<<10) + int64(rng.Intn(24<<20))
			live = sz
			dead = sz
		} else if i < n*5/6 {
			// Many tiny high-ratio generations that rank first by dead/live.
			live = int64(1<<10) + int64(rng.Intn(16<<10))
			dead = live * int64(4+rng.Intn(8))
		} else {
			// Larger generations with strong total reclaim and moderate ratio.
			live = int64(4<<20) + int64(rng.Intn(24<<20))
			dead = live * int64(2+rng.Intn(5))
		}
		total := live + dead
		candidates[i] = LeafGenerationPlanGeneration{
			GenerationID: uint64(1000 + i),
			State:        leafGenerationStateSealed,
			BytesTotal:   total,
			BytesLive:    live,
			BytesDead:    dead,
			BytesToCopy:  live,
			LivePages:    int(live/4096) + 1,
			DeadRatioPPM: ratioPPM(dead, total),
			LiveRatioPPM: ratioPPM(live, total),
			Eligible:     true,
		}
		totalBytes += total
		liveBytes += live
		deadBytes += dead
	}
	rankLeafGenerationPlanCandidates(candidates)
	ids := make([]uint64, len(candidates))
	for i, c := range candidates {
		ids[i] = c.GenerationID
	}
	return LeafGenerationPlan{
		Admission:                       leafGenerationPlanAdmissionEligible,
		Generations:                     candidates,
		Candidates:                      candidates,
		CandidateGenerationIDs:          ids,
		CandidateBytesTotal:             totalBytes,
		CandidateBytesLive:              liveBytes,
		CandidateBytesDead:              deadBytes,
		CandidateBytesToCopy:            liveBytes,
		ExpectedReclaimBytes:            deadBytes,
		ExpectedReclaimRatioPPM:         ratioPPM(deadBytes, totalBytes),
		ExpectedReclaimPerByteCopiedPPM: ratioPPM(deadBytes, liveBytes),
	}
}

func assertValidLeafGenerationSelection(t *testing.T, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions, sel LeafGenerationPackSelection) {
	t.Helper()
	if len(sel.GenerationIDs) == 0 {
		t.Fatal("selection is empty")
	}
	if opts.MaxGenerations > 0 && len(sel.GenerationIDs) > opts.MaxGenerations {
		t.Fatalf("len(GenerationIDs)=%d exceeds MaxGenerations=%d", len(sel.GenerationIDs), opts.MaxGenerations)
	}
	if opts.MaxBytesToCopy > 0 && sel.BytesToCopy > opts.MaxBytesToCopy {
		t.Fatalf("BytesToCopy=%d exceeds MaxBytesToCopy=%d", sel.BytesToCopy, opts.MaxBytesToCopy)
	}
	if len(sel.Generations) != len(sel.GenerationIDs) {
		t.Fatalf("len(Generations)=%d != len(GenerationIDs)=%d", len(sel.Generations), len(sel.GenerationIDs))
	}
	posByID := make(map[uint64]int, len(plan.Candidates))
	for i, c := range plan.Candidates {
		posByID[c.GenerationID] = i
	}
	prevPos := -1
	var sumTotal, sumLive, sumDead, sumCopy int64
	for i, id := range sel.GenerationIDs {
		pos, ok := posByID[id]
		if !ok {
			t.Fatalf("selected unknown GenerationID=%d", id)
		}
		if pos <= prevPos {
			t.Fatalf("selected GenerationIDs out of plan order or duplicated at %d: id=%d pos=%d prevPos=%d", i, id, pos, prevPos)
		}
		prevPos = pos
		g := sel.Generations[i]
		if g.GenerationID != id {
			t.Fatalf("sel.Generations[%d].GenerationID=%d != sel.GenerationIDs[%d]=%d", i, g.GenerationID, i, id)
		}
		sumTotal += g.BytesTotal
		sumLive += g.BytesLive
		sumDead += g.BytesDead
		sumCopy += g.BytesToCopy
	}
	if sel.BytesTotal != sumTotal || sel.BytesLive != sumLive || sel.BytesDead != sumDead || sel.BytesToCopy != sumCopy {
		t.Fatalf("totals mismatch: got (total=%d live=%d dead=%d copy=%d) want (%d %d %d %d)",
			sel.BytesTotal, sel.BytesLive, sel.BytesDead, sel.BytesToCopy,
			sumTotal, sumLive, sumDead, sumCopy)
	}
	if sel.ExpectedReclaimBytes != sumDead {
		t.Fatalf("ExpectedReclaimBytes=%d, want %d", sel.ExpectedReclaimBytes, sumDead)
	}
}

func TestSelectLeafGenerationPackCandidates_Scale1200_PrefersHighReclaimOverTiny(t *testing.T) {
	candidates := make([]LeafGenerationPlanGeneration, 1200)
	for i := 0; i < 1000; i++ {
		candidates[i] = LeafGenerationPlanGeneration{
			GenerationID: uint64(i + 1),
			State:        leafGenerationStateSealed,
			BytesTotal:   11 << 10,
			BytesLive:    1 << 10,
			BytesDead:    10 << 10,
			BytesToCopy:  1 << 10,
			Eligible:     true,
		}
	}
	for i := 1000; i < 1200; i++ {
		candidates[i] = LeafGenerationPlanGeneration{
			GenerationID: uint64(i + 1),
			State:        leafGenerationStateSealed,
			BytesTotal:   60 << 20,
			BytesLive:    10 << 20,
			BytesDead:    50 << 20,
			BytesToCopy:  10 << 20,
			Eligible:     true,
		}
	}
	rankLeafGenerationPlanCandidates(candidates)
	plan := LeafGenerationPlan{
		Admission:  leafGenerationPlanAdmissionEligible,
		Candidates: candidates,
	}
	opts := LeafGenerationPackSelectOptions{
		MaxGenerations: 4,
		MaxBytesToCopy: 64 << 20,
	}
	sel, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidatesWithContext: %v", err)
	}
	assertValidLeafGenerationSelection(t, plan, opts, sel)
	if got, want := sel.ExpectedReclaimBytes, int64(200<<20); got != want {
		t.Fatalf("ExpectedReclaimBytes=%d, want %d (selected=%v)", got, want, sel.GenerationIDs)
	}
}

func TestSelectLeafGenerationPackCandidates_Scale1200_Bounded32_MixedAndAdversarial(t *testing.T) {
	for _, tc := range []struct {
		name        string
		adversarial bool
		maxCopy     int64
	}{
		{name: "mixed_copy256M", adversarial: false, maxCopy: 256 << 20},
		{name: "mixed_noCopyCap", adversarial: false, maxCopy: 0},
		{name: "adversarial_copy256M", adversarial: true, maxCopy: 256 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := buildScaleLeafGenerationPlan(1200, 42, tc.adversarial)
			opts := LeafGenerationPackSelectOptions{
				MaxGenerations: 32,
				MaxBytesToCopy: tc.maxCopy,
			}
			sel, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
			if err != nil {
				t.Fatalf("SelectLeafGenerationPackCandidatesWithContext: %v", err)
			}
			assertValidLeafGenerationSelection(t, plan, opts, sel)
		})
	}
}

func TestSelectLeafGenerationPackCandidates_Scale1200_NoCopyCapOptimalTopK(t *testing.T) {
	plan := buildScaleLeafGenerationPlan(1200, 99, false)
	// Inject a tie on BytesDead to verify tie-break prefers lower BytesToCopy.
	plan.Candidates[5].BytesDead = 999 << 20
	plan.Candidates[5].BytesToCopy = 50 << 20
	plan.Candidates[6].BytesDead = 999 << 20
	plan.Candidates[6].BytesToCopy = 10 << 20
	plan.Candidates[7].BytesDead = 999 << 20
	plan.Candidates[7].BytesToCopy = 10 << 20

	opts := LeafGenerationPackSelectOptions{
		MaxGenerations: 1,
	}
	sel, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
	if err != nil {
		t.Fatalf("MaxGenerations=1: %v", err)
	}
	assertValidLeafGenerationSelection(t, plan, opts, sel)
	// Tie between idx 6 and idx 7 with same dead & copy must choose earlier idx 6.
	if sel.GenerationIDs[0] != plan.Candidates[6].GenerationID {
		t.Fatalf("MaxGenerations=1 picked gen %d, want %d", sel.GenerationIDs[0], plan.Candidates[6].GenerationID)
	}

	opts32 := LeafGenerationPackSelectOptions{
		MaxGenerations: 32,
	}
	sel32, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts32)
	if err != nil {
		t.Fatalf("MaxGenerations=32: %v", err)
	}
	assertValidLeafGenerationSelection(t, plan, opts32, sel32)
	// Verify sum of BytesDead matches top 32 positive-dead candidates.
	var wantDead int64
	sorted := append([]LeafGenerationPlanGeneration(nil), plan.Candidates...)
	for i := 0; i < 32; i++ {
		best := i
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j].BytesDead > sorted[best].BytesDead ||
				(sorted[j].BytesDead == sorted[best].BytesDead && sorted[j].BytesToCopy < sorted[best].BytesToCopy) {
				best = j
			}
		}
		sorted[i], sorted[best] = sorted[best], sorted[i]
		wantDead += sorted[i].BytesDead
	}
	if sel32.ExpectedReclaimBytes != wantDead {
		t.Fatalf("ExpectedReclaimBytes=%d, want exact top-32 %d", sel32.ExpectedReclaimBytes, wantDead)
	}
}

func TestSelectLeafGenerationPackCandidates_BoundedTieBreakMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	referenceBounded := func(plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
		maxGenerations := opts.MaxGenerations
		if maxGenerations <= 0 || maxGenerations > len(plan.Candidates) {
			maxGenerations = len(plan.Candidates)
		}
		frontiers := make([][]leafGenerationPackSelectionState, maxGenerations+1)
		frontiers[0] = []leafGenerationPackSelectionState{{}}
		rejectedOversizeActionable := false
		var rejected leafGenerationPackSelectionThresholdRejections
		for idx, gen := range plan.Candidates {
			for selected := maxGenerations - 1; selected >= 0; selected-- {
				if len(frontiers[selected]) == 0 {
					continue
				}
				next := append([]leafGenerationPackSelectionState(nil), frontiers[selected+1]...)
				for _, state := range frontiers[selected] {
					tentativeCopy := state.bytesToCopy + gen.BytesToCopy
					if opts.MaxBytesToCopy > 0 && tentativeCopy > opts.MaxBytesToCopy {
						if ok, flags := leafGenerationPackSelectionThresholdsOK(state.bytesDead+gen.BytesDead, tentativeCopy, opts); ok {
							rejectedOversizeActionable = true
						} else {
							rejected.merge(flags)
						}
						continue
					}
					indices := append(append([]int(nil), state.indices...), idx)
					next = append(next, leafGenerationPackSelectionState{
						indices:     indices,
						bytesDead:   state.bytesDead + gen.BytesDead,
						bytesToCopy: tentativeCopy,
					})
				}
				frontiers[selected+1] = pruneLeafGenerationPackSelectionStates(next)
			}
		}
		var (
			bestState leafGenerationPackSelectionState
			haveBest  bool
		)
		for selected := 1; selected <= maxGenerations; selected++ {
			for _, state := range frontiers[selected] {
				if ok, flags := leafGenerationPackSelectionThresholdsOK(state.bytesDead, state.bytesToCopy, opts); !ok {
					rejected.merge(flags)
					continue
				}
				if !haveBest || betterLeafGenerationPackSelectionState(state, bestState) {
					bestState = cloneLeafGenerationPackSelectionState(state)
					haveBest = true
				}
			}
		}
		if !haveBest {
			return finalizeLeafGenerationPackSelection(LeafGenerationPackSelection{}, opts, rejectedOversizeActionable, rejected)
		}
		var out LeafGenerationPackSelection
		for _, idx := range bestState.indices {
			appendLeafGenerationPackSelection(&out, plan.Candidates[idx])
		}
		return finalizeLeafGenerationPackSelection(out, opts, rejectedOversizeActionable, rejected)
	}

	for trial := 0; trial < 80; trial++ {
		n := 2 + rng.Intn(18)
		cands := make([]LeafGenerationPlanGeneration, n)
		allZero := trial%10 == 0
		for i := 0; i < n; i++ {
			// Deliberately create frequent ties and occasional zero-dead entries.
			dead := int64(rng.Intn(5) * 10)
			if allZero {
				dead = 0
			}
			copyBytes := int64((1 + rng.Intn(4)) * 10)
			cands[i] = LeafGenerationPlanGeneration{
				GenerationID: uint64(i + 1),
				State:        leafGenerationStateSealed,
				BytesTotal:   dead + copyBytes,
				BytesLive:    copyBytes,
				BytesDead:    dead,
				BytesToCopy:  copyBytes,
				Eligible:     true,
			}
		}
		plan := LeafGenerationPlan{
			Admission:  leafGenerationPlanAdmissionEligible,
			Candidates: cands,
		}
		opts := LeafGenerationPackSelectOptions{
			Force:                      trial%4 == 0,
			MaxGenerations:             1 + rng.Intn(min(n, 6)),
			MaxBytesToCopy:             int64(rng.Intn(10) * 10),
			MinExpectedReclaimBytes:    int64(rng.Intn(4) * 10),
			MinExpectedReclaimRatioPPM: rng.Intn(4) * 200_000,
			MinReclaimPerByteCopiedPPM: rng.Intn(4) * 250_000,
		}
		want, wantErr := referenceBounded(plan, opts)
		got, gotErr := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
		if (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("trial %d err mismatch: got=%v want=%v (opts=%+v cands=%+v)", trial, gotErr, wantErr, opts, cands)
		}
		if wantErr != nil {
			if gotErr.Error() != wantErr.Error() {
				t.Fatalf("trial %d err text mismatch: got=%q want=%q", trial, gotErr.Error(), wantErr.Error())
			}
			continue
		}
		if fmt.Sprint(got.GenerationIDs) != fmt.Sprint(want.GenerationIDs) {
			t.Fatalf("trial %d IDs mismatch: got=%v want=%v (opts=%+v)", trial, got.GenerationIDs, want.GenerationIDs, opts)
		}
		if got.BytesDead != want.BytesDead || got.BytesToCopy != want.BytesToCopy {
			t.Fatalf("trial %d totals mismatch: got=(%d,%d) want=(%d,%d)", trial, got.BytesDead, got.BytesToCopy, want.BytesDead, want.BytesToCopy)
		}
	}
}

type cancelAfterErrCallsContext struct {
	context.Context
	remaining int
	calls     int
}

func (c *cancelAfterErrCallsContext) Err() error {
	c.calls++
	if c.remaining > 0 {
		c.remaining--
		return nil
	}
	return context.Canceled
}

func TestSelectLeafGenerationPackCandidatesWithContext_FastPathsCancelMidScan(t *testing.T) {
	positivePlan := buildScaleLeafGenerationPlan(64, 17, false)
	allZeroCandidates := make([]LeafGenerationPlanGeneration, 64)
	for i := range allZeroCandidates {
		allZeroCandidates[i] = LeafGenerationPlanGeneration{
			GenerationID: uint64(i + 1),
			State:        leafGenerationStateSealed,
			BytesTotal:   16 << 20,
			BytesLive:    16 << 20,
			BytesToCopy:  16 << 20,
			Eligible:     true,
		}
	}
	allZeroPlan := LeafGenerationPlan{
		Admission:  leafGenerationPlanAdmissionEligible,
		Candidates: allZeroCandidates,
	}

	cases := []struct {
		name      string
		plan      LeafGenerationPlan
		opts      LeafGenerationPackSelectOptions
		remaining int
	}{
		{
			name:      "max_one",
			plan:      positivePlan,
			opts:      LeafGenerationPackSelectOptions{MaxGenerations: 1, MaxBytesToCopy: 64 << 20},
			remaining: 5,
		},
		{
			name:      "top_k_positive_dead",
			plan:      positivePlan,
			opts:      LeafGenerationPackSelectOptions{MaxGenerations: 8, MaxBytesToCopy: 0},
			remaining: 5,
		},
		{
			name:      "top_k_has_positive_scan",
			plan:      allZeroPlan,
			opts:      LeafGenerationPackSelectOptions{MaxGenerations: 8, MaxBytesToCopy: 0},
			remaining: 5, // cancels inside initial hasPositiveDead scan
		},
		{
			name:      "top_k_all_zero_dead",
			plan:      allZeroPlan,
			opts:      LeafGenerationPackSelectOptions{MaxGenerations: 8, MaxBytesToCopy: 0},
			remaining: 70, // passes initial hasPositiveDead scan (64 calls), cancels inside zero-dead loop
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &cancelAfterErrCallsContext{Context: context.Background(), remaining: tc.remaining}
			_, err := SelectLeafGenerationPackCandidatesWithContext(ctx, tc.plan, tc.opts)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err=%v, want context.Canceled (ctx.Err calls=%d)", err, ctx.calls)
			}
		})
	}
}

func TestLeafGenerationPackStateArena_MaybeCompactPreservesPathsAndReclaimsDeadNodes(t *testing.T) {
	arena := newLeafGenerationPackStateArena(4)
	arena.gcThreshold = 4

	// Build shared roots plus dead branches across multiple compaction cycles.
	rootA := arena.appendNode(-1, 0)
	rootDead := arena.appendNode(-1, 99) // unreachable after frontier drops it
	childDead := arena.appendNode(rootDead, 100)
	_ = childDead
	a1 := arena.appendNode(rootA, 1)
	a2 := arena.appendNode(rootA, 2)
	b1 := arena.appendNode(a1, 5)
	b2 := arena.appendNode(a2, 6)

	frontiers := [][]leafGenerationPackFrontierEntry{
		{{node: -1, candIdx: -1}},
		{{node: rootA, candIdx: -1}},
		{{node: a1, candIdx: -1}, {node: a2, candIdx: -1}},
		{{node: b1, candIdx: -1}, {node: b2, candIdx: -1}},
	}
	wantPaths := map[[2]int][]int{
		{1, 0}: {0},
		{2, 0}: {0, 1},
		{2, 1}: {0, 2},
		{3, 0}: {0, 1, 5},
		{3, 1}: {0, 2, 6},
	}

	nodesBefore := len(arena.nodes)
	arena.maybeCompact(frontiers)
	if len(arena.nodes) >= nodesBefore {
		t.Fatalf("first maybeCompact did not reclaim dead nodes: before=%d after=%d", nodesBefore, len(arena.nodes))
	}
	for pos, want := range wantPaths {
		got := arena.reconstruct(frontiers[pos[0]][pos[1]].node, pos[0])
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("after first compact frontier[%d][%d]=%v, want %v", pos[0], pos[1], got, want)
		}
	}
	// Verify prev < id invariant across compacted arena.
	for id, n := range arena.nodes {
		if n.prev >= int32(id) {
			t.Fatalf("compacted node %d has prev=%d >= id", id, n.prev)
		}
	}

	// Second cycle: grow live set past gcThreshold so threshold adapts while
	// preserving all paths and exact compareEntries tie-break ordering.
	prevThreshold := arena.gcThreshold
	c1 := arena.appendNode(frontiers[3][0].node, 10)
	c2 := arena.appendNode(frontiers[3][1].node, 9)
	d1 := arena.appendNode(c1, 20)
	d2 := arena.appendNode(c2, 20)
	// Add unreachable churn to exceed threshold.
	for i := 0; i < 8; i++ {
		dead := arena.appendNode(rootA, int32(200+i))
		_ = dead
	}
	frontiers = append(frontiers,
		[]leafGenerationPackFrontierEntry{{node: c1, candIdx: -1}, {node: c2, candIdx: -1}},
		[]leafGenerationPackFrontierEntry{{node: d1, candIdx: -1}, {node: d2, candIdx: -1}},
	)
	wantPaths[[2]int{4, 0}] = []int{0, 1, 5, 10}
	wantPaths[[2]int{4, 1}] = []int{0, 2, 6, 9}
	wantPaths[[2]int{5, 0}] = []int{0, 1, 5, 10, 20}
	wantPaths[[2]int{5, 1}] = []int{0, 2, 6, 9, 20}

	arena.maybeCompact(frontiers)
	if arena.gcThreshold <= prevThreshold {
		t.Fatalf("gcThreshold did not grow after live set exceeded half threshold: prev=%d got=%d live=%d", prevThreshold, arena.gcThreshold, len(arena.nodes))
	}
	for pos, want := range wantPaths {
		got := arena.reconstruct(frontiers[pos[0]][pos[1]].node, pos[0])
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("after second compact frontier[%d][%d]=%v, want %v", pos[0], pos[1], got, want)
		}
	}
	// [0,1,5,10,20] < [0,2,6,9,20]
	if cmp := arena.compareEntries(frontiers[5][0], frontiers[5][1], 5); cmp >= 0 {
		t.Fatalf("compareEntries after compaction=%d, want < 0", cmp)
	}
	if cmp := arena.compareEntries(frontiers[5][1], frontiers[5][0], 5); cmp <= 0 {
		t.Fatalf("reverse compareEntries after compaction=%d, want > 0", cmp)
	}
}

func TestSelectLeafGenerationPackCandidates_BoundedDPCompactionMatchesReference(t *testing.T) {
	// Use adversarial equal-ratio distinct sizes with MaxGenerations=4 and a
	// large copy budget so the DP appends well over the 16,384-node compaction
	// threshold and triggers arena.maybeCompact end-to-end.
	plan := buildScaleLeafGenerationPlan(180, 2026, true)
	opts := LeafGenerationPackSelectOptions{
		MaxGenerations: 4,
		MaxBytesToCopy: 64 << 20,
	}

	// Inline reference DP using slice-copying states.
	maxGenerations := opts.MaxGenerations
	frontiers := make([][]leafGenerationPackSelectionState, maxGenerations+1)
	frontiers[0] = []leafGenerationPackSelectionState{{}}
	for idx, gen := range plan.Candidates {
		for selected := maxGenerations - 1; selected >= 0; selected-- {
			if len(frontiers[selected]) == 0 {
				continue
			}
			next := append([]leafGenerationPackSelectionState(nil), frontiers[selected+1]...)
			for _, state := range frontiers[selected] {
				tentativeCopy := state.bytesToCopy + gen.BytesToCopy
				if opts.MaxBytesToCopy > 0 && tentativeCopy > opts.MaxBytesToCopy {
					continue
				}
				indices := append(append([]int(nil), state.indices...), idx)
				next = append(next, leafGenerationPackSelectionState{
					indices:     indices,
					bytesDead:   state.bytesDead + gen.BytesDead,
					bytesToCopy: tentativeCopy,
				})
			}
			frontiers[selected+1] = pruneLeafGenerationPackSelectionStates(next)
		}
	}
	var (
		bestState leafGenerationPackSelectionState
		haveBest  bool
	)
	for selected := 1; selected <= maxGenerations; selected++ {
		for _, state := range frontiers[selected] {
			if !haveBest || betterLeafGenerationPackSelectionState(state, bestState) {
				bestState = cloneLeafGenerationPackSelectionState(state)
				haveBest = true
			}
		}
	}
	if !haveBest {
		t.Fatal("reference DP found no selection")
	}
	var want LeafGenerationPackSelection
	for _, idx := range bestState.indices {
		appendLeafGenerationPackSelection(&want, plan.Candidates[idx])
	}

	got, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
	if err != nil {
		t.Fatalf("SelectLeafGenerationPackCandidatesWithContext: %v", err)
	}
	assertValidLeafGenerationSelection(t, plan, opts, got)
	if fmt.Sprint(got.GenerationIDs) != fmt.Sprint(want.GenerationIDs) {
		t.Fatalf("GenerationIDs mismatch: got=%v want=%v", got.GenerationIDs, want.GenerationIDs)
	}
	if got.ExpectedReclaimBytes != want.BytesDead || got.BytesToCopy != want.BytesToCopy {
		t.Fatalf("totals mismatch: got=(dead=%d copy=%d) want=(dead=%d copy=%d)", got.ExpectedReclaimBytes, got.BytesToCopy, want.BytesDead, want.BytesToCopy)
	}
}

func BenchmarkSelectLeafGenerationPackCandidates_Scale1200_Bounded32_CopyCap256M(b *testing.B) {
	plan := buildScaleLeafGenerationPlan(1200, 42, false)
	opts := LeafGenerationPackSelectOptions{
		MaxGenerations: 32,
		MaxBytesToCopy: 256 << 20,
	}
	b.ReportAllocs()
	b.ResetTimer()
	var last LeafGenerationPackSelection
	for i := 0; i < b.N; i++ {
		sel, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
		if err != nil {
			b.Fatalf("select: %v", err)
		}
		last = sel
	}
	b.ReportMetric(float64(last.ExpectedReclaimBytes)/(1<<20), "reclaim_MiB")
	b.ReportMetric(float64(last.ExpectedReclaimRatioPPM)/10000.0, "reclaim_pct")
}

func BenchmarkSelectLeafGenerationPackCandidates_Scale1200_Bounded32_NoCopyCap(b *testing.B) {
	plan := buildScaleLeafGenerationPlan(1200, 42, false)
	opts := LeafGenerationPackSelectOptions{
		MaxGenerations: 32,
		MaxBytesToCopy: 0,
	}
	b.ReportAllocs()
	b.ResetTimer()
	var last LeafGenerationPackSelection
	for i := 0; i < b.N; i++ {
		sel, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
		if err != nil {
			b.Fatalf("select: %v", err)
		}
		last = sel
	}
	b.ReportMetric(float64(last.ExpectedReclaimBytes)/(1<<20), "reclaim_MiB")
	b.ReportMetric(float64(last.ExpectedReclaimRatioPPM)/10000.0, "reclaim_pct")
}

func BenchmarkSelectLeafGenerationPackCandidates_Scale1200_Bounded32_AdversarialFrontier(b *testing.B) {
	plan := buildScaleLeafGenerationPlan(1200, 42, true)
	opts := LeafGenerationPackSelectOptions{
		MaxGenerations: 32,
		MaxBytesToCopy: 256 << 20,
	}
	b.ReportAllocs()
	b.ResetTimer()
	var last LeafGenerationPackSelection
	for i := 0; i < b.N; i++ {
		sel, err := SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
		if err != nil {
			b.Fatalf("select: %v", err)
		}
		last = sel
	}
	b.ReportMetric(float64(last.ExpectedReclaimBytes)/(1<<20), "reclaim_MiB")
	b.ReportMetric(float64(last.ExpectedReclaimRatioPPM)/10000.0, "reclaim_pct")
}

func BenchmarkRankLeafGenerationPlanCandidates_Scale1200(b *testing.B) {
	base := buildScaleLeafGenerationPlan(1200, 42, false).Candidates
	work := make([]LeafGenerationPlanGeneration, len(base))
	rng := rand.New(rand.NewSource(123))
	perm := rng.Perm(len(base))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		for j, p := range perm {
			work[j] = base[p]
		}
		b.StartTimer()
		rankLeafGenerationPlanCandidates(work)
	}
}
