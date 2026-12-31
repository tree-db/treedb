package query

import (
	"context"
	"errors"
	"sync/atomic"

	"treedb.dev/collections"
)

const (
	dictTopKFreqMaxK = 4096
	// dictTopKFreqMinDictEntries avoids multi-phase overhead on tiny
	// low-cardinality dictionaries (< 512 total entries across active parts)
	// where decoding the whole dictionary in one pass is already trivial.
	dictTopKFreqMinDictEntries = 512
	// dictTopKFreqMinMemBudget leaves sub-1 MiB tight memory budgets to the
	// external-spilling radix GROUP BY engine.
	dictTopKFreqMinMemBudget = 1 << 20
)

var (
	// Test/benchmark kill-switch and observability counters (unexported).
	dictTopKFreqForceDisable atomic.Bool
	dictTopKFreqLastRuns     atomic.Int64
	dictTopKFreqLastResHook  atomic.Pointer[func(collections.ColumnarDictTopKFreqResult)]

	errDictTopKFreqFilterFallback = errors.New("query: dict topk freq filter fallback")
)

func isInfallibleDictTopKOrderExpr(e *CompiledExpr) bool {
	if isInfallibleRadixExpr(e) {
		return true
	}
	if slot, _, ok := extractDirectDictLenFuncSlot(e); ok && slot == 0 {
		return true
	}
	return false
}

// tryExecColumnarDictTopKFreq executes the exact 3-phase pigeonhole/threshold
// Top-K frequency fast path for single-string-column GROUP BY col ORDER BY
// COUNT(*) DESC LIMIT K [OFFSET O] queries (such as ClickBench Q34, Q35, Q13,
// Q37, Q38) without decoding full multi-gigabyte string dictionaries or
// scattering millions of singleton groups into radix partitions.
//
// Returns (rows, true, nil) when handled, (nil, false, nil) to fall through to
// execColumnarRadixGroupBy, or (nil, false, err) on fail-closed I/O,
// corruption, or cancellation errors.
func (cp *CompiledPlan) tryExecColumnarDictTopKFreq(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if dictTopKFreqForceDisable.Load() {
		return nil, false, nil
	}
	// Preserve radix-specific unit tests that install radixTestHooks.
	if radixTestHooks.Load() != nil {
		return nil, false, nil
	}
	if !cp.hasGroupBy || cp.col == nil || len(cp.columnarFields) == 0 {
		return nil, false, nil
	}
	if cp.opts.NullSemantics != NullSemanticsSQL {
		return nil, false, nil
	}
	// Keep budgeted scans on the non-speculative path so uniform-data
	// fallbacks never double-charge tight MaxScanDocs limits.
	if maxScan > 0 {
		return nil, false, nil
	}
	// Leave very tight memory budgets (< 1 MiB) to the spilling radix engine.
	if maxMem > 0 && maxMem < dictTopKFreqMinMemBudget {
		return nil, false, nil
	}
	if cp.havingExpr != nil || cp.plan.Distinct || len(cp.preProject) != 0 {
		return nil, false, nil
	}
	if cp.plan.Limit <= 0 {
		return nil, false, nil
	}
	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	if int64(cp.plan.Limit) > int64(dictTopKFreqMaxK)-int64(offset) {
		return nil, false, nil
	}
	keep := offset + cp.plan.Limit
	if keep <= 0 || keep > dictTopKFreqMaxK {
		return nil, false, nil
	}

	// Single direct dictionary-encoded string group key + COUNT(*)-only aggregate.
	if len(cp.groupKeys) != 1 || len(cp.groupAggs) != 1 {
		return nil, false, nil
	}
	if cp.groupAggs[0].op != AggCountStar {
		return nil, false, nil
	}
	gk := cp.groupKeys[0].expr
	if gk == nil || gk.kind != ExprFieldRef || gk.slotIdx < 0 || gk.slotIdx >= len(cp.columnarFields) || len(gk.subPath) != 0 {
		return nil, false, nil
	}
	groupSlot := gk.slotIdx
	groupColName := cp.columnarFields[groupSlot]

	// Primary ORDER BY must be COUNT(*) DESC (slot 1 of [groupKey, countStar]).
	if len(cp.orderBy) == 0 {
		return nil, false, nil
	}
	ob0 := cp.orderBy[0]
	if !ob0.desc || ob0.expr == nil || ob0.expr.kind != ExprFieldRef || ob0.expr.slotIdx != 1 || len(ob0.expr.subPath) != 0 {
		return nil, false, nil
	}
	secOrder := collections.ColumnarDictTopKSecondaryNone
	if len(cp.orderBy) > 1 {
		for _, ob := range cp.orderBy[1:] {
			if !isInfallibleDictTopKOrderExpr(ob.expr) {
				return nil, false, nil
			}
		}
		secOrder = collections.ColumnarDictTopKSecondaryGeneral
		if len(cp.orderBy) == 2 {
			ob1 := cp.orderBy[1]
			if ob1.expr != nil && ob1.expr.kind == ExprFieldRef && ob1.expr.slotIdx == 0 && len(ob1.expr.subPath) == 0 {
				if ob1.desc {
					secOrder = collections.ColumnarDictTopKSecondaryColDesc
				} else {
					secOrder = collections.ColumnarDictTopKSecondaryColAsc
				}
			}
		}
	}

	// Verify typed storage schema: groupCol must be a dictionary-encoded string
	// column owned by typed_column_part.
	layout, err := collections.ResolveTypedStorageLayout(cp.col.MetaView())
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return nil, false, nil
	}
	fieldByName := make(map[string]collections.TypedStorageField, len(layout.Fields)*2)
	for _, f := range layout.Fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	groupField, ok := fieldByName[groupColName]
	if !ok && groupSlot < len(cp.projectedFields) {
		groupField, ok = fieldByName[cp.projectedFields[groupSlot]]
	}
	if !ok || groupField.ValueType != collections.ColumnStoreValueString || !groupField.Dictionary || groupField.Owner != collections.TypedStorageOwnerColumnPart {
		return nil, false, nil
	}
	canonGroupCol := groupField.Name
	if canonGroupCol == "" {
		canonGroupCol = groupField.Path
	}

	// Classify optional filter expression into:
	//  - groupCol <> '' / groupCol IS NOT NULL (handled with zero dict I/O via DLEN / code-0)
	//  - conjunctive fast predicates on other typed columns (e.g. CounterID, EventDate, DontCountHits, IsRefresh)
	var (
		excludeEmpty bool
		excludeNull  bool
		filterCols   []string
		otherPreds   []columnarFastPred
		zonePreds    []collections.ColumnZonePredicate
	)
	if cp.filterExpr != nil {
		fastFilter, residualFilter := compileColumnarFastFilterSplit(cp.filterExpr)
		if len(residualFilter) > 0 || len(fastFilter) == 0 {
			return nil, false, nil
		}
		slotToFilterIdx := make(map[int]int, len(fastFilter))
		for i := range fastFilter {
			p := fastFilter[i]
			if p.slotIdx < 0 || p.slotIdx >= len(cp.columnarFields) {
				return nil, false, nil
			}
			if p.slotIdx == groupSlot {
				switch {
				case p.kind == colPredDictNeq && len(p.strVal) == 0 && !p.negated:
					excludeEmpty = true
					excludeNull = true
				case p.kind == colPredIsNotNull && !p.negated:
					excludeNull = true
				default:
					return nil, false, nil
				}
				continue
			}
			// Do not push expensive LIKE predicates through this path; radix +
			// PartDictFilter already handles selective LIKE pruning.
			if p.kind == colPredDictLike || p.kind == colPredDictMultiLike {
				return nil, false, nil
			}
			colName := cp.columnarFields[p.slotIdx]
			f, hasField := fieldByName[colName]
			if !hasField && p.slotIdx < len(cp.projectedFields) {
				f, hasField = fieldByName[cp.projectedFields[p.slotIdx]]
			}
			if !hasField || f.Owner != collections.TypedStorageOwnerColumnPart || !collections.ColumnarProjectedScanSupportsType(f.ValueType) {
				return nil, false, nil
			}
			canon := f.Name
			if canon == "" {
				canon = f.Path
			}
			if canon == canonGroupCol {
				return nil, false, nil
			}
			fi, exists := slotToFilterIdx[p.slotIdx]
			if !exists {
				fi = len(filterCols)
				slotToFilterIdx[p.slotIdx] = fi
				filterCols = append(filterCols, colName)
			}
			remapped := p
			remapped.slotIdx = fi
			remapped.zonePredIdx = 0
			otherPreds = append(otherPreds, remapped)
		}
		if len(otherPreds) > 0 {
			rawZonePreds := cp.extractColumnarZonePredicates()
			for _, zp := range rawZonePreds {
				if f, ok := fieldByName[zp.Column]; ok {
					canon := f.Name
					if canon == "" {
						canon = f.Path
					}
					if canon == canonGroupCol {
						continue
					}
				}
				zonePreds = append(zonePreds, zp)
			}
			bindColumnarFastPredsToZone(otherPreds, filterCols, zonePreds)
		}
	}

	if workers < 1 {
		workers = 1
	}
	var filterGranule func(workerID int, batch *collections.ProjectedColumnBatch, selBuf []int) ([]int, bool, error)
	if len(otherPreds) > 0 {
		workerLUTs := make([][]uint8, workers)
		sem := cp.opts.NullSemantics
		filterGranule = func(workerID int, batch *collections.ProjectedColumnBatch, selBuf []int) ([]int, bool, error) {
			var lutPtr *[]uint8
			if workerID >= 0 && workerID < len(workerLUTs) {
				lutPtr = &workerLUTs[workerID]
			} else {
				var tmp []uint8
				lutPtr = &tmp
			}
			matched, ok := evalColumnarFastFilterMask(batch, otherPreds, selBuf[:0], lutPtr, sem)
			if !ok {
				return nil, false, errDictTopKFreqFilterFallback
			}
			if len(matched) == batch.Rows {
				return matched, true, nil
			}
			return matched, false, nil
		}
	}

	res, err := cp.col.ExecuteColumnarDictTopKFreq(ctx, collections.ColumnarDictTopKFreqOptions{
		GroupColumn:    groupColName,
		ExcludeEmpty:   excludeEmpty,
		ExcludeNull:    excludeNull,
		FilterColumns:  filterCols,
		ZonePredicates: zonePreds,
		FilterGranule:  filterGranule,
		TopK:           keep,
		MinDictEntries: dictTopKFreqMinDictEntries,
		SecondaryOrder: secOrder,
		Workers:        workers,
		MaxMem:         maxMem,
	})
	if err != nil {
		if errors.Is(err, errDictTopKFreqFilterFallback) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !res.Used {
		return nil, false, nil
	}

	dictTopKFreqLastRuns.Add(1)
	if hook := dictTopKFreqLastResHook.Load(); hook != nil && *hook != nil {
		(*hook)(res)
	}

	if stats != nil {
		stats.RowsExamined += res.ScanStats.VisibleRows
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		stats.GroupsCreated = int64(len(res.Groups))
		recordColumnarScanStats(stats, res.ScanStats)
	}
	notifyColumnarPreFilterStatsHook(res.ScanStats)

	if len(res.Groups) == 0 {
		return nil, true, nil
	}

	tuples := make([][]Value, len(res.Groups))
	for i, g := range res.Groups {
		var keyVal Value
		if g.IsNull {
			keyVal = NullValue()
		} else {
			keyVal = StringValue(g.Value)
		}
		tuples[i] = []Value{keyVal, Int64Value(g.Count)}
	}
	rows, err := cp.finalizeGroupedTuples(ctx, tuples, stats)
	if err != nil {
		if errors.Is(err, ErrMemoryLimitExceeded) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return rows, true, nil
}
