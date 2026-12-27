package query

import (
	"math"
	"sync/atomic"
)

const (
	adaptiveConjunctSampleGranules = 8
	adaptiveConjunctCheckpoint0    = 0
	adaptiveConjunctCheckpoint1    = 3
	adaptiveConjunctRankEpsilon    = 1e-6
	adaptiveConjunctMaxPooledCap   = 64
)

// adaptiveConjunctReorderDisable is an unexported test/benchmark opt-out hook
// (matching lazyDictLikeForceDisable) for clean A/B measurements.
var adaptiveConjunctReorderDisable atomic.Bool

type conjunctStat struct {
	seenRows int64
	keptRows int64
	costNs   int64
}

// hellersteinRank computes Hellerstein's cost-weighted predicate rank:
//
//	(costNs / seenRows) / (1 - clamp(keptRows/seenRows, 0, 1) + 1e-6)
//
// Lower ranks should execute earlier. Unseen conjuncts (seenRows <= 0) return
// (+Inf, false) so they remain behind seen conjuncts in deterministic original
// predicate-index order.
func hellersteinRank(s conjunctStat) (rank float64, seen bool) {
	if s.seenRows <= 0 {
		return math.Inf(1), false
	}
	cost := s.costNs
	if cost < 0 {
		cost = 0
	}
	sel := float64(s.keptRows) / float64(s.seenRows)
	if sel < 0 {
		sel = 0
	} else if sel > 1 {
		sel = 1
	}
	costPerRow := float64(cost) / float64(s.seenRows)
	return costPerRow / (1.0 - sel + adaptiveConjunctRankEpsilon), true
}

// columnarConjunctOrderer tracks per-conjunct selectivity and CPU cost during
// the first 8 granules of a worker scan and deterministically reorders
// conjuncts within each group (cheapOrder and likeOrder separately) at
// granuleIdx == 0 and granuleIdx == 3 using Hellerstein's cost-weighted rank.
//
// Strictly per-worker: no shared mutable state and zero allocations in steady
// state (granuleIdx >= 8).
type columnarConjunctOrderer struct {
	stats          []conjunctStat
	ranks          []float64
	numPreds       int
	granuleIdx     int
	cheapReordered bool
	likeReordered  bool
	disabled       bool
	disabledInit   bool
}

func (o *columnarConjunctOrderer) reset() {
	clear(o.stats)
	for i := range o.ranks {
		o.ranks[i] = math.Inf(1)
	}
	o.numPreds = 0
	o.granuleIdx = 0
	o.cheapReordered = false
	o.likeReordered = false
	o.disabled = false
	o.disabledInit = false
}

func (o *columnarConjunctOrderer) release() {
	o.reset()
	if cap(o.stats) > adaptiveConjunctMaxPooledCap {
		o.stats = nil
	}
	if cap(o.ranks) > adaptiveConjunctMaxPooledCap {
		o.ranks = nil
	}
}

// setEnabled overrides the adaptiveConjunctReorderDisable hook for this
// worker's current query pass (snapshotted once per query).
func (o *columnarConjunctOrderer) setEnabled(enabled bool) {
	o.disabled = !enabled
	o.disabledInit = true
}

func (o *columnarConjunctOrderer) isEnabled() bool {
	if !o.disabledInit {
		o.disabled = adaptiveConjunctReorderDisable.Load()
		o.disabledInit = true
	}
	return !o.disabled
}

func (o *columnarConjunctOrderer) ensurePreds(n int) {
	if n == o.numPreds {
		return
	}
	if cap(o.stats) < n {
		o.stats = make([]conjunctStat, n)
	} else {
		o.stats = o.stats[:n]
		clear(o.stats)
	}
	if cap(o.ranks) < n {
		o.ranks = make([]float64, n)
	} else {
		o.ranks = o.ranks[:n]
	}
	for i := 0; i < n; i++ {
		o.ranks[i] = math.Inf(1)
	}
	o.numPreds = n
	o.granuleIdx = 0
	o.cheapReordered = false
	o.likeReordered = false
}

func (o *columnarConjunctOrderer) shouldSample() bool {
	return o.granuleIdx < adaptiveConjunctSampleGranules
}

func (o *columnarConjunctOrderer) record(predIdx, seenRows, keptRows int, costNs int64) {
	if predIdx < 0 || predIdx >= o.numPreds || seenRows <= 0 || o.granuleIdx >= adaptiveConjunctSampleGranules {
		return
	}
	if keptRows < 0 {
		keptRows = 0
	} else if keptRows > seenRows {
		keptRows = seenRows
	}
	if costNs < 0 {
		costNs = 0
	}
	s := &o.stats[predIdx]
	s.seenRows += int64(seenRows)
	s.keptRows += int64(keptRows)
	s.costNs += costNs
}

func (o *columnarConjunctOrderer) snapshotGroupRanks(group []int) bool {
	anySeen := false
	for _, pi := range group {
		if pi < 0 || pi >= o.numPreds {
			continue
		}
		r, seen := hellersteinRank(o.stats[pi])
		o.ranks[pi] = r
		if seen {
			anySeen = true
		}
	}
	return anySeen
}

// applyOrder sorts group in-place using the last checkpointed Hellerstein
// ranks, tie-breaking deterministically by original predicate index ascending.
// Zero allocations.
func (o *columnarConjunctOrderer) applyOrder(group []int) {
	if len(group) <= 1 || len(o.ranks) < o.numPreds {
		return
	}
	ranks := o.ranks
	for i := 1; i < len(group); i++ {
		pi := group[i]
		ri := ranks[pi]
		j := i - 1
		for j >= 0 {
			pj := group[j]
			rj := ranks[pj]
			if rj < ri || (rj == ri && pj < pi) {
				break
			}
			group[j+1] = pj
			j--
		}
		group[j+1] = pi
	}
}

// finishGranule advances the worker's granule counter and snapshots ranks at
// the two bounded checkpoints (granuleIdx == 0 and granuleIdx == 3).
// Reordering is performed within cheapGroup and within likeGroup separately.
func (o *columnarConjunctOrderer) finishGranule(cheapGroup, likeGroup []int) {
	g := o.granuleIdx
	if g == adaptiveConjunctCheckpoint0 || g == adaptiveConjunctCheckpoint1 {
		if len(cheapGroup) > 1 && o.snapshotGroupRanks(cheapGroup) {
			o.cheapReordered = true
		}
		if len(likeGroup) > 1 && o.snapshotGroupRanks(likeGroup) {
			o.likeReordered = true
		}
	}
	o.granuleIdx++
}
