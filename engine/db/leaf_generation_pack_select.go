package db

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// LeafGenerationPackSelectOptions bounds a selected ranked subset of plan
// candidates.
type LeafGenerationPackSelectOptions struct {
	Force                      bool
	MinExpectedReclaimBytes    int64
	MinExpectedReclaimRatioPPM int
	MaxGenerations             int
	MaxBytesToCopy             int64
	MinReclaimPerByteCopiedPPM int
	allowZeroDeadConsolidation bool
	allowCodecUpgradeRepack    bool
	allowSingleOversize        bool
}

// LeafGenerationPackSelection summarizes a bounded subset of pack candidates.
type LeafGenerationPackSelection struct {
	GenerationIDs                   []uint64
	Generations                     []LeafGenerationPlanGeneration
	BytesTotal                      int64
	BytesLive                       int64
	BytesDead                       int64
	BytesToCopy                     int64
	LivePages                       int
	ExpectedReclaimBytes            int64
	ExpectedReclaimRatioPPM         int
	ExpectedReclaimPerByteCopiedPPM int
}

type leafGenerationPackSelectionState struct {
	indices     []int
	bytesDead   int64
	bytesToCopy int64
}

// SelectLeafGenerationPackCandidates selects a bounded subset from an eligible
// leaf-generation plan. For bounded windows it maximizes reclaimable bytes
// within the requested generation/copy limits, then emits the chosen
// generations in their original plan order.
func SelectLeafGenerationPackCandidates(plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
	return SelectLeafGenerationPackCandidatesWithContext(context.Background(), plan, opts)
}

// SelectLeafGenerationPackCandidatesWithContext behaves like
// SelectLeafGenerationPackCandidates while honoring ctx cancellation during
// candidate and frontier evaluation.
func SelectLeafGenerationPackCandidatesWithContext(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return LeafGenerationPackSelection{}, err
	}
	if plan.Admission != leafGenerationPlanAdmissionEligible {
		return LeafGenerationPackSelection{}, fmt.Errorf("leaf generation pack selection: plan admission=%s", plan.Admission)
	}
	if len(plan.Candidates) == 0 {
		return LeafGenerationPackSelection{}, fmt.Errorf("leaf generation pack selection: plan produced no candidate generations")
	}
	if opts.allowCodecUpgradeRepack && plan.CodecUpgradeCandidates > 0 && plan.ExpectedReclaimBytes == 0 {
		opts.Force = true
		return selectLeafGenerationPackCandidatesGreedy(ctx, plan, opts)
	}
	if opts.allowZeroDeadConsolidation && plan.ConsolidationCandidates > 0 && plan.ExpectedReclaimBytes == 0 {
		opts.Force = true
		sel, err := selectLeafGenerationPackCandidatesGreedy(ctx, plan, opts)
		if err != nil {
			return LeafGenerationPackSelection{}, err
		}
		if len(sel.GenerationIDs) < 2 {
			return LeafGenerationPackSelection{}, leafGenerationPackSelectionThresholdErr{
				err: fmt.Errorf("leaf generation pack selection: standalone consolidation requires at least 2 generations within limits"),
			}
		}
		return sel, nil
	}
	selectReclaim := func(candidatePlan LeafGenerationPlan, selOpts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
		if selOpts.MaxGenerations <= 0 {
			return selectLeafGenerationPackCandidatesGreedy(ctx, candidatePlan, selOpts)
		}
		return selectLeafGenerationPackCandidatesBounded(ctx, candidatePlan, selOpts)
	}
	// Select an independently profitable reclaim batch before considering
	// optional small-generation consolidation add-ons so add-ons can never
	// dilute a profitable batch below thresholds or stop greedy selection.
	// When positive-dead consolidation candidates exist, prefer any in-budget
	// reclaim batch (first without, then with those positive-dead candidates)
	// before applying the single-oversize exception or standalone consolidation.
	evalPlan := plan
	var positiveDeadConsolidationCands []LeafGenerationPlanGeneration
	if opts.allowZeroDeadConsolidation && !opts.Force && plan.ConsolidationCandidates > 0 {
		hasExplicit := planHasExplicitConsolidationFlag(plan)
		reclaimCands := make([]LeafGenerationPlanGeneration, 0, len(plan.Candidates))
		positiveDeadConsolidationCands = make([]LeafGenerationPlanGeneration, 0, len(plan.Candidates))
		hasPositiveDeadExcluded := false
		for _, gen := range plan.Candidates {
			if leafGenerationIsConsolidationCandidate(gen, hasExplicit) && !(opts.allowCodecUpgradeRepack && gen.CodecUpgradeEligible) {
				if gen.BytesDead > 0 {
					hasPositiveDeadExcluded = true
					positiveDeadConsolidationCands = append(positiveDeadConsolidationCands, gen)
				}
				continue
			}
			reclaimCands = append(reclaimCands, gen)
			positiveDeadConsolidationCands = append(positiveDeadConsolidationCands, gen)
		}
		if !hasPositiveDeadExcluded {
			positiveDeadConsolidationCands = nil
		}
		if opts.MaxGenerations > 0 && len(positiveDeadConsolidationCands) > 0 {
			// Bounded selection optimizes over all subsets within MaxGenerations
			// and MaxBytesToCopy while enforcing reclaim thresholds, so include
			// positive-dead consolidation candidates directly (keeping zero-dead
			// candidates as optional add-ons or standalone consolidation).
			evalPlan.Candidates = positiveDeadConsolidationCands
			positiveDeadConsolidationCands = nil
		} else {
			evalPlan.Candidates = reclaimCands
		}
	}
	inBudgetOpts := opts
	if len(positiveDeadConsolidationCands) > 0 {
		inBudgetOpts.allowSingleOversize = false
	}
	var (
		sel LeafGenerationPackSelection
		err error
	)
	if len(evalPlan.Candidates) > 0 {
		sel, err = selectReclaim(evalPlan, inBudgetOpts)
	} else {
		err = leafGenerationPackSelectionThresholdErr{
			err: fmt.Errorf("leaf generation pack selection: no non-consolidation reclaim candidates"),
		}
	}
	if err != nil && (errors.Is(err, errLeafGenerationPackSelectionThreshold) || errors.Is(err, errLeafGenerationPackSelectionCopyLimit)) && len(positiveDeadConsolidationCands) > 0 {
		retryPlan := plan
		retryPlan.Candidates = positiveDeadConsolidationCands
		sel, err = selectReclaim(retryPlan, inBudgetOpts)
		if err != nil && (errors.Is(err, errLeafGenerationPackSelectionThreshold) || errors.Is(err, errLeafGenerationPackSelectionCopyLimit)) && opts.allowSingleOversize {
			if len(evalPlan.Candidates) > 0 {
				sel, err = selectReclaim(evalPlan, opts)
			}
			if err != nil && (errors.Is(err, errLeafGenerationPackSelectionThreshold) || errors.Is(err, errLeafGenerationPackSelectionCopyLimit)) {
				sel, err = selectReclaim(retryPlan, opts)
			}
		}
	}
	if opts.allowZeroDeadConsolidation && plan.ConsolidationCandidates >= compactStorageFullConsolidateSmallGenStandaloneCount {
		if err != nil {
			if errors.Is(err, errLeafGenerationPackSelectionThreshold) {
				return selectLeafGenerationPackStandaloneConsolidation(ctx, plan, opts)
			}
			return LeafGenerationPackSelection{}, err
		}
		return appendStandaloneConsolidationCandidates(sel, plan, opts), nil
	}
	if opts.allowZeroDeadConsolidation && err == nil && plan.ConsolidationCandidates > 0 && len(sel.GenerationIDs) > 0 {
		return appendStandaloneConsolidationCandidates(sel, plan, opts), nil
	}
	return sel, err
}

func leafGenerationIsConsolidationCandidate(gen LeafGenerationPlanGeneration, hasExplicitFlag bool) bool {
	if hasExplicitFlag {
		return gen.ConsolidationEligible
	}
	return gen.BytesDead == 0 && !gen.CodecUpgradeEligible
}

func planHasExplicitConsolidationFlag(plan LeafGenerationPlan) bool {
	for _, gen := range plan.Candidates {
		if gen.ConsolidationEligible {
			return true
		}
	}
	return false
}

func selectLeafGenerationPackStandaloneConsolidation(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
	hasExplicit := planHasExplicitConsolidationFlag(plan)
	var out LeafGenerationPackSelection
	for _, gen := range plan.Candidates {
		if err := ctx.Err(); err != nil {
			return LeafGenerationPackSelection{}, err
		}
		if !leafGenerationIsConsolidationCandidate(gen, hasExplicit) {
			continue
		}
		if opts.MaxGenerations > 0 && len(out.GenerationIDs) >= opts.MaxGenerations {
			break
		}
		if opts.MaxBytesToCopy > 0 && gen.BytesToCopy > 0 && out.BytesToCopy+gen.BytesToCopy > opts.MaxBytesToCopy {
			continue
		}
		appendLeafGenerationPackSelection(&out, gen)
	}
	if len(out.GenerationIDs) < 2 {
		return LeafGenerationPackSelection{}, leafGenerationPackSelectionThresholdErr{
			err: fmt.Errorf("leaf generation pack selection: standalone consolidation requires at least 2 generations within limits"),
		}
	}
	out.ExpectedReclaimBytes = out.BytesDead
	out.ExpectedReclaimRatioPPM = ratioPPM(out.BytesDead, out.BytesTotal)
	out.ExpectedReclaimPerByteCopiedPPM = ratioPPM(out.BytesDead, out.BytesToCopy)
	return out, nil
}

func appendStandaloneConsolidationCandidates(sel LeafGenerationPackSelection, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) LeafGenerationPackSelection {
	hasExplicit := planHasExplicitConsolidationFlag(plan)
	chosen := make(map[uint64]struct{}, len(sel.GenerationIDs))
	for _, id := range sel.GenerationIDs {
		chosen[id] = struct{}{}
	}
	added := false
	for _, gen := range plan.Candidates {
		if !leafGenerationIsConsolidationCandidate(gen, hasExplicit) {
			continue
		}
		if _, ok := chosen[gen.GenerationID]; ok {
			continue
		}
		if opts.MaxGenerations > 0 && len(sel.GenerationIDs) >= opts.MaxGenerations {
			break
		}
		if opts.MaxBytesToCopy > 0 && gen.BytesToCopy > 0 && sel.BytesToCopy+gen.BytesToCopy > opts.MaxBytesToCopy {
			continue
		}
		if !opts.Force && plan.ConsolidationCandidates < compactStorageFullConsolidateSmallGenStandaloneCount {
			if ok, _ := leafGenerationPackSelectionThresholdsOK(sel.BytesDead+gen.BytesDead, sel.BytesToCopy+gen.BytesToCopy, opts); !ok {
				continue
			}
		}
		appendLeafGenerationPackSelection(&sel, gen)
		chosen[gen.GenerationID] = struct{}{}
		added = true
	}
	if added {
		sel.ExpectedReclaimBytes = sel.BytesDead
		sel.ExpectedReclaimRatioPPM = ratioPPM(sel.BytesDead, sel.BytesTotal)
		sel.ExpectedReclaimPerByteCopiedPPM = ratioPPM(sel.BytesDead, sel.BytesToCopy)
	}
	return sel
}

func selectLeafGenerationPackCandidatesGreedy(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
	var out LeafGenerationPackSelection
	rejectedOversizeActionable := false
	hasCodecUpgrade := false
	remainingCodecUpgrades := 0
	if opts.allowCodecUpgradeRepack {
		for _, gen := range plan.Candidates {
			if gen.CodecUpgradeEligible {
				remainingCodecUpgrades++
			}
		}
	}
	var rejected leafGenerationPackSelectionThresholdRejections
	for i := range plan.Candidates {
		gen := plan.Candidates[i]
		if err := ctx.Err(); err != nil {
			return LeafGenerationPackSelection{}, err
		}
		if opts.MaxGenerations > 0 && len(out.GenerationIDs) >= opts.MaxGenerations {
			break
		}
		isCodecUpgrade := opts.allowCodecUpgradeRepack && gen.CodecUpgradeEligible
		if isCodecUpgrade {
			remainingCodecUpgrades--
		}
		if opts.MaxBytesToCopy > 0 && gen.BytesToCopy > 0 && out.BytesToCopy+gen.BytesToCopy > opts.MaxBytesToCopy {
			if ok, flags := leafGenerationPackSelectionThresholdsOK(out.BytesDead+gen.BytesDead, out.BytesToCopy+gen.BytesToCopy, opts); ok || isCodecUpgrade {
				rejectedOversizeActionable = true
			} else {
				rejected.merge(flags)
			}
			continue
		}
		if isCodecUpgrade {
			hasCodecUpgrade = true
		} else if !opts.Force && opts.MinReclaimPerByteCopiedPPM > 0 {
			tentativeDead := out.BytesDead + gen.BytesDead
			tentativeCopy := out.BytesToCopy + gen.BytesToCopy
			if tentativeCopy > 0 && ratioPPM(tentativeDead, tentativeCopy) < opts.MinReclaimPerByteCopiedPPM {
				rejected.minPerCopy = true
				if remainingCodecUpgrades > 0 {
					continue
				}
				break
			}
		}
		appendLeafGenerationPackSelection(&out, gen)
	}
	finalizeOpts := opts
	if opts.allowCodecUpgradeRepack && hasCodecUpgrade {
		finalizeOpts.Force = true
	}
	// When opts.allowSingleOversize is enabled (default CompactStorageFull copy
	// budget), never let a small trickle generation starve a high-dead-byte
	// oversize generation (e.g. 500-1107 MiB under a 256 MiB per-pass budget).
	if bestOversize, bestIsCodecUpgrade, ok := bestOversizeLeafGenerationPackCandidate(plan, opts); ok {
		outValid := len(out.GenerationIDs) > 0
		if outValid {
			outValid, _ = leafGenerationPackSelectionThresholdsOK(out.BytesDead, out.BytesToCopy, finalizeOpts)
		}
		if !outValid || bestOversize.BytesDead > out.BytesDead {
			return finalizeSingleOversizeLeafGenerationPackCandidate(bestOversize, bestIsCodecUpgrade, opts, rejected)
		}
	}
	return finalizeLeafGenerationPackSelection(out, finalizeOpts, rejectedOversizeActionable, rejected)
}

func selectLeafGenerationPackCandidatesBounded(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
	maxGenerations := opts.MaxGenerations
	if maxGenerations <= 0 || maxGenerations > len(plan.Candidates) {
		maxGenerations = len(plan.Candidates)
	}
	if maxGenerations == 1 {
		return selectLeafGenerationPackCandidatesMaxOne(ctx, plan, opts)
	}
	if opts.MaxBytesToCopy <= 0 && (opts.Force || (opts.MinExpectedReclaimRatioPPM <= 0 && opts.MinReclaimPerByteCopiedPPM <= 0)) {
		return selectLeafGenerationPackCandidatesTopK(ctx, plan, opts, maxGenerations)
	}
	return selectLeafGenerationPackCandidatesBoundedDP(ctx, plan, opts, maxGenerations)
}

func selectLeafGenerationPackCandidatesMaxOne(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (LeafGenerationPackSelection, error) {
	var (
		bestIdx                    = -1
		bestDead                   int64
		bestCopy                   int64
		rejectedOversizeActionable bool
		rejected                   leafGenerationPackSelectionThresholdRejections
	)
	for idx := range plan.Candidates {
		if err := ctx.Err(); err != nil {
			return LeafGenerationPackSelection{}, err
		}
		gen := &plan.Candidates[idx]
		if opts.MaxBytesToCopy > 0 && gen.BytesToCopy > opts.MaxBytesToCopy {
			if ok, flags := leafGenerationPackSelectionThresholdsOK(gen.BytesDead, gen.BytesToCopy, opts); ok {
				rejectedOversizeActionable = true
			} else {
				rejected.merge(flags)
			}
			continue
		}
		if ok, flags := leafGenerationPackSelectionThresholdsOK(gen.BytesDead, gen.BytesToCopy, opts); !ok {
			rejected.merge(flags)
			continue
		}
		if bestIdx < 0 || betterLeafGenerationPackSelectionMetrics(gen.BytesDead, gen.BytesToCopy, bestDead, bestCopy) {
			bestIdx = idx
			bestDead = gen.BytesDead
			bestCopy = gen.BytesToCopy
		}
	}
	if bestIdx < 0 {
		return finalizeLeafGenerationPackBoundedNoBest(plan, opts, 1, rejectedOversizeActionable, rejected)
	}
	return finalizeLeafGenerationPackBoundedSelection(plan, opts, 1, []int{bestIdx}, bestDead, bestCopy, rejectedOversizeActionable, rejected)
}

func selectLeafGenerationPackCandidatesTopK(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions, maxGenerations int) (LeafGenerationPackSelection, error) {
	hasPositiveDead := false
	for idx := range plan.Candidates {
		if err := ctx.Err(); err != nil {
			return LeafGenerationPackSelection{}, err
		}
		if plan.Candidates[idx].BytesDead > 0 {
			hasPositiveDead = true
			break
		}
	}
	var (
		chosen   []int
		bestDead int64
		bestCopy int64
		rejected leafGenerationPackSelectionThresholdRejections
	)
	if hasPositiveDead {
		cands := plan.Candidates
		worse := func(aIdx, bIdx int) bool {
			a := &cands[aIdx]
			b := &cands[bIdx]
			if a.BytesDead != b.BytesDead {
				return a.BytesDead < b.BytesDead
			}
			if a.BytesToCopy != b.BytesToCopy {
				return a.BytesToCopy > b.BytesToCopy
			}
			return aIdx > bIdx
		}
		top := make([]int, 0, maxGenerations)
		siftUp := func(i int) {
			for i > 0 {
				parent := (i - 1) / 2
				if !worse(top[i], top[parent]) {
					break
				}
				top[i], top[parent] = top[parent], top[i]
				i = parent
			}
		}
		siftDown := func(i int) {
			n := len(top)
			for {
				left := 2*i + 1
				if left >= n {
					break
				}
				worst := left
				if right := left + 1; right < n && worse(top[right], top[left]) {
					worst = right
				}
				if !worse(top[worst], top[i]) {
					break
				}
				top[i], top[worst] = top[worst], top[i]
				i = worst
			}
		}
		for idx := range cands {
			if err := ctx.Err(); err != nil {
				return LeafGenerationPackSelection{}, err
			}
			if cands[idx].BytesDead <= 0 {
				continue
			}
			if len(top) < maxGenerations {
				top = append(top, idx)
				siftUp(len(top) - 1)
			} else if worse(top[0], idx) {
				top[0] = idx
				siftDown(0)
			}
		}
		sort.Ints(top)
		for _, idx := range top {
			bestDead += cands[idx].BytesDead
			bestCopy += cands[idx].BytesToCopy
		}
		if ok, flags := leafGenerationPackSelectionThresholdsOK(bestDead, bestCopy, opts); ok {
			chosen = top
		} else {
			rejected.merge(flags)
		}
	} else {
		bestIdx := -1
		for idx := range plan.Candidates {
			if err := ctx.Err(); err != nil {
				return LeafGenerationPackSelection{}, err
			}
			gen := &plan.Candidates[idx]
			if bestIdx < 0 || gen.BytesToCopy < bestCopy {
				bestIdx = idx
				bestCopy = gen.BytesToCopy
			}
		}
		if bestIdx >= 0 {
			if ok, flags := leafGenerationPackSelectionThresholdsOK(0, bestCopy, opts); ok {
				chosen = []int{bestIdx}
			} else {
				rejected.merge(flags)
			}
		}
	}
	if len(chosen) == 0 {
		return finalizeLeafGenerationPackBoundedNoBest(plan, opts, maxGenerations, false, rejected)
	}
	return finalizeLeafGenerationPackBoundedSelection(plan, opts, maxGenerations, chosen, bestDead, bestCopy, false, rejected)
}

type leafGenerationPackStateNode struct {
	prev    int32
	candIdx int32
}

type leafGenerationPackFrontierEntry struct {
	node        int32
	candIdx     int32 // -1 when already materialized in arena; >= 0 for pending extension
	bytesDead   int64
	bytesToCopy int64
}

type leafGenerationPackStateArena struct {
	nodes       []leafGenerationPackStateNode
	compactBuf  []leafGenerationPackStateNode
	keep        []bool
	remap       []int32
	cmpBufA     []int32
	cmpBufB     []int32
	gcThreshold int
}

func newLeafGenerationPackStateArena(maxGenerations int) leafGenerationPackStateArena {
	initCap := maxGenerations * maxLeafPackFrontierStates
	if initCap > 16384 {
		initCap = 16384
	}
	if initCap < 64 {
		initCap = 64
	}
	gcThreshold := maxGenerations * maxLeafPackFrontierStates * 4
	if gcThreshold < 16384 {
		gcThreshold = 16384
	}
	return leafGenerationPackStateArena{
		nodes:       make([]leafGenerationPackStateNode, 0, initCap),
		gcThreshold: gcThreshold,
	}
}

func (a *leafGenerationPackStateArena) appendNode(prev, candIdx int32) int32 {
	id := int32(len(a.nodes))
	a.nodes = append(a.nodes, leafGenerationPackStateNode{prev: prev, candIdx: candIdx})
	return id
}

func (a *leafGenerationPackStateArena) compareEntries(x, y leafGenerationPackFrontierEntry, depth int) int {
	if cap(a.cmpBufA) < depth {
		a.cmpBufA = make([]int32, depth)
	}
	if cap(a.cmpBufB) < depth {
		a.cmpBufB = make([]int32, depth)
	}
	bufA := a.cmpBufA[:depth]
	bufB := a.cmpBufB[:depth]

	id := x.node
	start := depth - 1
	if x.candIdx >= 0 {
		bufA[start] = x.candIdx
		start--
	}
	for p := start; p >= 0; p-- {
		n := a.nodes[id]
		bufA[p] = n.candIdx
		id = n.prev
	}

	id = y.node
	start = depth - 1
	if y.candIdx >= 0 {
		bufB[start] = y.candIdx
		start--
	}
	for p := start; p >= 0; p-- {
		n := a.nodes[id]
		bufB[p] = n.candIdx
		id = n.prev
	}

	for p := 0; p < depth; p++ {
		if bufA[p] < bufB[p] {
			return -1
		}
		if bufA[p] > bufB[p] {
			return 1
		}
	}
	return 0
}

func (a *leafGenerationPackStateArena) reconstruct(nodeID int32, depth int) []int {
	out := make([]int, depth)
	id := nodeID
	for p := depth - 1; p >= 0; p-- {
		n := a.nodes[id]
		out[p] = int(n.candIdx)
		id = n.prev
	}
	return out
}

func (a *leafGenerationPackStateArena) maybeCompact(frontiers [][]leafGenerationPackFrontierEntry) {
	if len(a.nodes) <= a.gcThreshold {
		return
	}
	n := len(a.nodes)
	if cap(a.keep) < n {
		a.keep = make([]bool, n)
	} else {
		a.keep = a.keep[:n]
		clear(a.keep)
	}
	for s := 1; s < len(frontiers); s++ {
		for _, e := range frontiers[s] {
			id := e.node
			for id >= 0 && !a.keep[id] {
				a.keep[id] = true
				id = a.nodes[id].prev
			}
		}
	}
	if cap(a.remap) < n {
		a.remap = make([]int32, n)
	} else {
		a.remap = a.remap[:n]
	}
	a.compactBuf = a.compactBuf[:0]
	for id := 0; id < n; id++ {
		if !a.keep[id] {
			continue
		}
		node := a.nodes[id]
		newPrev := int32(-1)
		if node.prev >= 0 {
			newPrev = a.remap[node.prev]
		}
		a.remap[id] = int32(len(a.compactBuf))
		a.compactBuf = append(a.compactBuf, leafGenerationPackStateNode{
			prev:    newPrev,
			candIdx: node.candIdx,
		})
	}
	for s := 1; s < len(frontiers); s++ {
		f := frontiers[s]
		for k := range f {
			f[k].node = a.remap[f[k].node]
		}
	}
	a.nodes, a.compactBuf = a.compactBuf, a.nodes[:0]
	if len(a.nodes)*2 > a.gcThreshold {
		a.gcThreshold = len(a.nodes) * 2
	}
}

func selectLeafGenerationPackCandidatesBoundedDP(ctx context.Context, plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions, maxGenerations int) (LeafGenerationPackSelection, error) {
	frontiers := make([][]leafGenerationPackFrontierEntry, maxGenerations+1)
	frontiers[0] = []leafGenerationPackFrontierEntry{{node: -1, candIdx: -1}}
	arena := newLeafGenerationPackStateArena(maxGenerations)
	merged := make([]leafGenerationPackFrontierEntry, 0, maxLeafPackFrontierStates*2)
	next := make([]leafGenerationPackFrontierEntry, 0, maxLeafPackFrontierStates)

	skipZeroDead := !opts.Force && (opts.MinExpectedReclaimBytes > 0 || opts.MinExpectedReclaimRatioPPM > 0 || opts.MinReclaimPerByteCopiedPPM > 0)
	rejectedOversizeActionable := false
	var rejected leafGenerationPackSelectionThresholdRejections

	for idx := range plan.Candidates {
		if err := ctx.Err(); err != nil {
			return LeafGenerationPackSelection{}, err
		}
		gen := &plan.Candidates[idx]
		if skipZeroDead && gen.BytesDead <= 0 {
			_, flags := leafGenerationPackSelectionThresholdsOK(gen.BytesDead, gen.BytesToCopy, opts)
			rejected.merge(flags)
			continue
		}
		maxSelected := idx
		if maxSelected >= maxGenerations {
			maxSelected = maxGenerations - 1
		}
		for selected := maxSelected; selected >= 0; selected-- {
			if err := ctx.Err(); err != nil {
				return LeafGenerationPackSelection{}, err
			}
			prev := frontiers[selected]
			if len(prev) == 0 {
				continue
			}
			fitLen := len(prev)
			if opts.MaxBytesToCopy > 0 {
				// prev is sorted ascending by bytesToCopy; find the fitting prefix
				// and check oversize tails only while rejection flags can still change.
				for k := range prev {
					tentativeCopy := prev[k].bytesToCopy + gen.BytesToCopy
					if tentativeCopy > opts.MaxBytesToCopy {
						fitLen = k
						if !rejectedOversizeActionable {
							for t := k; t < len(prev); t++ {
								if ok, flags := leafGenerationPackSelectionThresholdsOK(prev[t].bytesDead+gen.BytesDead, prev[t].bytesToCopy+gen.BytesToCopy, opts); ok {
									rejectedOversizeActionable = true
									break
								} else {
									rejected.merge(flags)
								}
							}
						}
						break
					}
				}
			}
			if fitLen == 0 {
				continue
			}
			cur := frontiers[selected+1]
			merged = merged[:0]
			bestDead := int64(-1)
			depth := selected + 1
			i, j := 0, 0
			emit := func(e leafGenerationPackFrontierEntry) {
				if e.bytesDead <= bestDead {
					return
				}
				merged = append(merged, e)
				bestDead = e.bytesDead
			}
			for i < len(cur) && j < fitLen {
				a := cur[i]
				b := leafGenerationPackFrontierEntry{
					node:        prev[j].node,
					candIdx:     int32(idx),
					bytesDead:   prev[j].bytesDead + gen.BytesDead,
					bytesToCopy: prev[j].bytesToCopy + gen.BytesToCopy,
				}
				switch {
				case a.bytesToCopy < b.bytesToCopy:
					emit(a)
					i++
				case a.bytesToCopy > b.bytesToCopy:
					emit(b)
					j++
				case a.bytesDead > b.bytesDead:
					emit(a)
					i++
				case a.bytesDead < b.bytesDead:
					emit(b)
					j++
				default:
					if arena.compareEntries(a, b, depth) < 0 {
						emit(a)
						i++
					} else {
						emit(b)
						j++
					}
				}
			}
			for ; i < len(cur); i++ {
				emit(cur[i])
			}
			for ; j < fitLen; j++ {
				emit(leafGenerationPackFrontierEntry{
					node:        prev[j].node,
					candIdx:     int32(idx),
					bytesDead:   prev[j].bytesDead + gen.BytesDead,
					bytesToCopy: prev[j].bytesToCopy + gen.BytesToCopy,
				})
			}

			next = next[:0]
			if len(merged) <= maxLeafPackFrontierStates {
				next = append(next, merged...)
			} else {
				// Bound frontier memory on adversarial equal-ratio inputs while preserving
				// both endpoints (minimum copy cost and maximum reclaim) plus evenly
				// distributed intermediate trade-off points.
				n := len(merged)
				if cap(next) < maxLeafPackFrontierStates {
					next = make([]leafGenerationPackFrontierEntry, maxLeafPackFrontierStates)
				} else {
					next = next[:maxLeafPackFrontierStates]
				}
				for k := 0; k < maxLeafPackFrontierStates; k++ {
					srcIdx := k * (n - 1) / (maxLeafPackFrontierStates - 1)
					next[k] = merged[srcIdx]
				}
			}
			for k := range next {
				if next[k].candIdx >= 0 {
					next[k].node = arena.appendNode(next[k].node, next[k].candIdx)
					next[k].candIdx = -1
				}
			}
			frontiers[selected+1], next = next, cur[:0]
		}
		arena.maybeCompact(frontiers)
	}

	var (
		bestNode     int32 = -1
		bestSelected int
		bestDead     int64
		bestCopy     int64
		haveBest     bool
	)
	for selected := 1; selected <= maxGenerations; selected++ {
		for _, e := range frontiers[selected] {
			if ok, flags := leafGenerationPackSelectionThresholdsOK(e.bytesDead, e.bytesToCopy, opts); !ok {
				rejected.merge(flags)
				continue
			}
			if !haveBest || betterLeafGenerationPackSelectionEntry(arena, e, selected, bestNode, bestSelected, bestDead, bestCopy) {
				bestNode = e.node
				bestSelected = selected
				bestDead = e.bytesDead
				bestCopy = e.bytesToCopy
				haveBest = true
			}
		}
	}
	if !haveBest {
		return finalizeLeafGenerationPackBoundedNoBest(plan, opts, maxGenerations, rejectedOversizeActionable, rejected)
	}
	chosen := arena.reconstruct(bestNode, bestSelected)
	return finalizeLeafGenerationPackBoundedSelection(plan, opts, maxGenerations, chosen, bestDead, bestCopy, rejectedOversizeActionable, rejected)
}

func betterLeafGenerationPackSelectionMetrics(aDead, aCopy, bDead, bCopy int64) bool {
	if aDead != bDead {
		return aDead > bDead
	}
	aRatio := ratioPPM(aDead, aCopy)
	bRatio := ratioPPM(bDead, bCopy)
	if aRatio != bRatio {
		return aRatio > bRatio
	}
	return aCopy < bCopy
}

func betterLeafGenerationPackSelectionEntry(arena leafGenerationPackStateArena, a leafGenerationPackFrontierEntry, aLen int, bNode int32, bLen int, bDead, bCopy int64) bool {
	if a.bytesDead != bDead {
		return a.bytesDead > bDead
	}
	aRatio := ratioPPM(a.bytesDead, a.bytesToCopy)
	bRatio := ratioPPM(bDead, bCopy)
	if aRatio != bRatio {
		return aRatio > bRatio
	}
	if a.bytesToCopy != bCopy {
		return a.bytesToCopy < bCopy
	}
	if aLen != bLen {
		return aLen < bLen
	}
	return arena.compareEntries(a, leafGenerationPackFrontierEntry{node: bNode, candIdx: -1}, aLen) < 0
}

func bestOversizeLeafGenerationPackCandidate(plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions) (cand LeafGenerationPlanGeneration, isCodecUpgrade bool, ok bool) {
	if !opts.allowSingleOversize || opts.MaxBytesToCopy <= 0 {
		return LeafGenerationPlanGeneration{}, false, false
	}
	for i := range plan.Candidates {
		gen := plan.Candidates[i]
		if gen.BytesToCopy <= opts.MaxBytesToCopy {
			continue
		}
		candCodecUpgrade := opts.allowCodecUpgradeRepack && gen.CodecUpgradeEligible
		if !candCodecUpgrade {
			if pass, _ := leafGenerationPackSelectionThresholdsOK(gen.BytesDead, gen.BytesToCopy, opts); !pass {
				continue
			}
		}
		if !ok || betterLeafGenerationPackSelectionMetrics(gen.BytesDead, gen.BytesToCopy, cand.BytesDead, cand.BytesToCopy) {
			cand = gen
			isCodecUpgrade = candCodecUpgrade
			ok = true
		}
	}
	return cand, isCodecUpgrade, ok
}

func finalizeSingleOversizeLeafGenerationPackCandidate(cand LeafGenerationPlanGeneration, isCodecUpgrade bool, opts LeafGenerationPackSelectOptions, rejected leafGenerationPackSelectionThresholdRejections) (LeafGenerationPackSelection, error) {
	var single LeafGenerationPackSelection
	appendLeafGenerationPackSelection(&single, cand)
	finalizeOpts := opts
	if isCodecUpgrade {
		finalizeOpts.Force = true
	}
	return finalizeLeafGenerationPackSelection(single, finalizeOpts, false, rejected)
}

func finalizeLeafGenerationPackBoundedNoBest(plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions, maxGenerations int, rejectedOversizeActionable bool, rejected leafGenerationPackSelectionThresholdRejections) (LeafGenerationPackSelection, error) {
	bestOversize, bestOversizeCodecUpgrade, haveOversize := bestOversizeLeafGenerationPackCandidate(plan, opts)
	var out LeafGenerationPackSelection
	if opts.allowCodecUpgradeRepack && plan.CodecUpgradeCandidates > 0 {
		for _, gen := range plan.Candidates {
			if !gen.CodecUpgradeEligible {
				continue
			}
			if len(out.GenerationIDs) >= maxGenerations {
				break
			}
			if opts.MaxBytesToCopy > 0 && gen.BytesToCopy > 0 && out.BytesToCopy+gen.BytesToCopy > opts.MaxBytesToCopy {
				rejectedOversizeActionable = true
				continue
			}
			appendLeafGenerationPackSelection(&out, gen)
		}
		if len(out.GenerationIDs) > 0 {
			if haveOversize && bestOversize.BytesDead > out.BytesDead {
				return finalizeSingleOversizeLeafGenerationPackCandidate(bestOversize, bestOversizeCodecUpgrade, opts, rejected)
			}
			finalizeOpts := opts
			finalizeOpts.Force = true
			return finalizeLeafGenerationPackSelection(out, finalizeOpts, rejectedOversizeActionable, rejected)
		}
	}
	if haveOversize {
		return finalizeSingleOversizeLeafGenerationPackCandidate(bestOversize, bestOversizeCodecUpgrade, opts, rejected)
	}
	return finalizeLeafGenerationPackSelection(LeafGenerationPackSelection{}, opts, rejectedOversizeActionable, rejected)
}

func finalizeLeafGenerationPackBoundedSelection(plan LeafGenerationPlan, opts LeafGenerationPackSelectOptions, maxGenerations int, chosen []int, bestDead, bestCopy int64, rejectedOversizeActionable bool, rejected leafGenerationPackSelectionThresholdRejections) (LeafGenerationPackSelection, error) {
	if bestOversize, bestOversizeCodecUpgrade, ok := bestOversizeLeafGenerationPackCandidate(plan, opts); ok && bestOversize.BytesDead > bestDead {
		return finalizeSingleOversizeLeafGenerationPackCandidate(bestOversize, bestOversizeCodecUpgrade, opts, rejected)
	}
	if opts.allowCodecUpgradeRepack && plan.CodecUpgradeCandidates > 0 && len(chosen) < maxGenerations {
		inChosen := make([]bool, len(plan.Candidates))
		for _, idx := range chosen {
			inChosen[idx] = true
		}
		curCopy := bestCopy
		for idx, gen := range plan.Candidates {
			if len(chosen) >= maxGenerations {
				break
			}
			if inChosen[idx] || !gen.CodecUpgradeEligible {
				continue
			}
			tentativeCopy := curCopy + gen.BytesToCopy
			if opts.MaxBytesToCopy > 0 && tentativeCopy > opts.MaxBytesToCopy {
				continue
			}
			chosen = append(chosen, idx)
			inChosen[idx] = true
			curCopy = tentativeCopy
		}
		sort.Ints(chosen)
	}
	if opts.allowZeroDeadConsolidation && plan.ConsolidationCandidates > 0 && len(chosen) < maxGenerations {
		inChosen := make([]bool, len(plan.Candidates))
		for _, idx := range chosen {
			inChosen[idx] = true
		}
		curDead := bestDead
		curCopy := bestCopy
		for idx, gen := range plan.Candidates {
			if len(chosen) >= maxGenerations {
				break
			}
			if inChosen[idx] || gen.BytesDead > 0 {
				continue
			}
			tentativeCopy := curCopy + gen.BytesToCopy
			if opts.MaxBytesToCopy > 0 && tentativeCopy > opts.MaxBytesToCopy {
				continue
			}
			if ok, _ := leafGenerationPackSelectionThresholdsOK(curDead, tentativeCopy, opts); !ok {
				continue
			}
			chosen = append(chosen, idx)
			inChosen[idx] = true
			curCopy = tentativeCopy
		}
		sort.Ints(chosen)
	}
	var out LeafGenerationPackSelection
	hasCodecUpgrade := false
	for _, idx := range chosen {
		if plan.Candidates[idx].CodecUpgradeEligible {
			hasCodecUpgrade = true
		}
		appendLeafGenerationPackSelection(&out, plan.Candidates[idx])
	}
	finalizeOpts := opts
	if opts.allowCodecUpgradeRepack && hasCodecUpgrade {
		finalizeOpts.Force = true
	}
	return finalizeLeafGenerationPackSelection(out, finalizeOpts, rejectedOversizeActionable, rejected)
}

var (
	errLeafGenerationPackSelectionThreshold = errors.New("leaf generation pack selection threshold")
	errLeafGenerationPackSelectionCopyLimit = errors.New("leaf generation pack selection copy limit")
)

type leafGenerationPackSelectionCopyLimitErr struct {
	err error
}

func (e leafGenerationPackSelectionCopyLimitErr) Error() string { return e.err.Error() }
func (e leafGenerationPackSelectionCopyLimitErr) Unwrap() error {
	return errLeafGenerationPackSelectionCopyLimit
}

type leafGenerationPackSelectionThresholdErr struct {
	err error
}

func (e leafGenerationPackSelectionThresholdErr) Error() string {
	if e.err == nil {
		return errLeafGenerationPackSelectionThreshold.Error()
	}
	return e.err.Error()
}

func (e leafGenerationPackSelectionThresholdErr) Unwrap() error {
	return e.err
}

func (e leafGenerationPackSelectionThresholdErr) Is(target error) bool {
	return target == errLeafGenerationPackSelectionThreshold
}

type leafGenerationPackSelectionThresholdRejections struct {
	minBytes   bool
	minRatio   bool
	minPerCopy bool
}

func (r *leafGenerationPackSelectionThresholdRejections) merge(other leafGenerationPackSelectionThresholdRejections) {
	r.minBytes = r.minBytes || other.minBytes
	r.minRatio = r.minRatio || other.minRatio
	r.minPerCopy = r.minPerCopy || other.minPerCopy
}

func leafGenerationPackSelectionThresholdsOK(bytesDead, bytesToCopy int64, opts LeafGenerationPackSelectOptions) (bool, leafGenerationPackSelectionThresholdRejections) {
	var rejected leafGenerationPackSelectionThresholdRejections
	if opts.Force {
		return true, rejected
	}
	if opts.MinExpectedReclaimBytes > 0 && bytesDead < opts.MinExpectedReclaimBytes {
		rejected.minBytes = true
	}
	if opts.MinExpectedReclaimRatioPPM > 0 && ratioPPM(bytesDead, bytesDead+bytesToCopy) < opts.MinExpectedReclaimRatioPPM {
		rejected.minRatio = true
	}
	if opts.MinReclaimPerByteCopiedPPM > 0 && ratioPPM(bytesDead, bytesToCopy) < opts.MinReclaimPerByteCopiedPPM {
		rejected.minPerCopy = true
	}
	return !(rejected.minBytes || rejected.minRatio || rejected.minPerCopy), rejected
}

func leafGenerationPackSelectionThresholdError(opts LeafGenerationPackSelectOptions, rejected leafGenerationPackSelectionThresholdRejections) error {
	if opts.Force {
		return nil
	}
	var err error
	switch {
	case opts.MinExpectedReclaimBytes > 0 && rejected.minBytes:
		err = fmt.Errorf("leaf generation pack selection: no candidate generations satisfy min-expected-reclaim-bytes=%d", opts.MinExpectedReclaimBytes)
	case opts.MinExpectedReclaimRatioPPM > 0 && rejected.minRatio:
		err = fmt.Errorf("leaf generation pack selection: no candidate generations satisfy min-expected-reclaim-ratio-ppm=%d", opts.MinExpectedReclaimRatioPPM)
	case opts.MinReclaimPerByteCopiedPPM > 0 && rejected.minPerCopy:
		err = fmt.Errorf("leaf generation pack selection: no candidate generations satisfy min-reclaim-per-byte-copied-ppm=%d", opts.MinReclaimPerByteCopiedPPM)
	}
	if err == nil {
		return nil
	}
	return leafGenerationPackSelectionThresholdErr{err: err}
}

func finalizeLeafGenerationPackSelection(out LeafGenerationPackSelection, opts LeafGenerationPackSelectOptions, rejectedOversizeActionable bool, rejected leafGenerationPackSelectionThresholdRejections) (LeafGenerationPackSelection, error) {
	if len(out.GenerationIDs) == 0 {
		if opts.MaxBytesToCopy > 0 && rejectedOversizeActionable {
			return out, leafGenerationPackSelectionCopyLimitErr{
				err: fmt.Errorf("leaf generation pack selection: no candidate generations fit max-bytes-to-copy=%d", opts.MaxBytesToCopy),
			}
		}
		if err := leafGenerationPackSelectionThresholdError(opts, rejected); err != nil {
			return out, err
		}
		return out, fmt.Errorf("leaf generation pack selection: plan produced no candidate generations within limits")
	}
	if ok, thresholdRejected := leafGenerationPackSelectionThresholdsOK(out.BytesDead, out.BytesToCopy, opts); !ok {
		if opts.MaxBytesToCopy > 0 && rejectedOversizeActionable {
			return out, leafGenerationPackSelectionCopyLimitErr{
				err: fmt.Errorf("leaf generation pack selection: no candidate generations fit max-bytes-to-copy=%d", opts.MaxBytesToCopy),
			}
		}
		return out, leafGenerationPackSelectionThresholdError(opts, thresholdRejected)
	}
	out.ExpectedReclaimBytes = out.BytesDead
	out.ExpectedReclaimRatioPPM = ratioPPM(out.BytesDead, out.BytesTotal)
	out.ExpectedReclaimPerByteCopiedPPM = ratioPPM(out.BytesDead, out.BytesToCopy)
	return out, nil
}

func appendLeafGenerationPackSelection(out *LeafGenerationPackSelection, gen LeafGenerationPlanGeneration) {
	out.GenerationIDs = append(out.GenerationIDs, gen.GenerationID)
	out.Generations = append(out.Generations, gen)
	out.BytesTotal += gen.BytesTotal
	out.BytesLive += gen.BytesLive
	out.BytesDead += gen.BytesDead
	out.BytesToCopy += gen.BytesToCopy
	out.LivePages += gen.LivePages
}

const maxLeafPackFrontierStates = 256

func pruneLeafGenerationPackSelectionStates(states []leafGenerationPackSelectionState) []leafGenerationPackSelectionState {
	if len(states) <= 1 {
		return states
	}
	sort.SliceStable(states, func(i, j int) bool {
		a := states[i]
		b := states[j]
		if a.bytesToCopy != b.bytesToCopy {
			return a.bytesToCopy < b.bytesToCopy
		}
		if a.bytesDead != b.bytesDead {
			return a.bytesDead > b.bytesDead
		}
		return compareLeafGenerationPackSelectionIndices(a.indices, b.indices) < 0
	})
	pruned := states[:0]
	bestDead := int64(-1)
	for _, state := range states {
		if state.bytesDead <= bestDead {
			continue
		}
		pruned = append(pruned, state)
		bestDead = state.bytesDead
	}
	if len(pruned) <= maxLeafPackFrontierStates {
		return pruned
	}
	// Bound frontier memory on adversarial equal-ratio inputs while preserving
	// both endpoints (minimum copy cost and maximum reclaim) plus evenly
	// distributed intermediate trade-off points.
	n := len(pruned)
	capped := make([]leafGenerationPackSelectionState, maxLeafPackFrontierStates)
	for i := 0; i < maxLeafPackFrontierStates; i++ {
		srcIdx := i * (n - 1) / (maxLeafPackFrontierStates - 1)
		capped[i] = pruned[srcIdx]
	}
	return capped
}

func betterLeafGenerationPackSelectionState(a, b leafGenerationPackSelectionState) bool {
	if a.bytesDead != b.bytesDead {
		return a.bytesDead > b.bytesDead
	}
	aRatio := ratioPPM(a.bytesDead, a.bytesToCopy)
	bRatio := ratioPPM(b.bytesDead, b.bytesToCopy)
	if aRatio != bRatio {
		return aRatio > bRatio
	}
	if a.bytesToCopy != b.bytesToCopy {
		return a.bytesToCopy < b.bytesToCopy
	}
	if len(a.indices) != len(b.indices) {
		return len(a.indices) < len(b.indices)
	}
	return compareLeafGenerationPackSelectionIndices(a.indices, b.indices) < 0
}

func compareLeafGenerationPackSelectionIndices(a, b []int) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

func cloneLeafGenerationPackSelectionState(state leafGenerationPackSelectionState) leafGenerationPackSelectionState {
	cloned := state
	cloned.indices = append([]int(nil), state.indices...)
	return cloned
}
