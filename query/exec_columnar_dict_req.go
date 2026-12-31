package query

import (
	"treedb.dev/collections"
)

// dictReqLevel orders per-slot dictionary metadata requirements in a join
// semi-lattice: None < EmptyOnly < LengthsOnly < Full.
type dictReqLevel uint8

const (
	dictReqNone dictReqLevel = iota
	dictReqEmptyOnly
	dictReqLengthsOnly
	dictReqFull
)

func mergeDictReq(cur, next dictReqLevel) dictReqLevel {
	if next > cur {
		return next
	}
	return cur
}

// dictEvalLenMode selects the length metric computed directly from dictionary
// length metadata (DLEN v1 DictRuneLens / DictByteLens) or flat dictionaries.
type dictEvalLenMode uint8

const (
	dictEvalLenRunes dictEvalLenMode = iota // LENGTH / CHAR_LENGTH / CHARACTER_LENGTH / STRLEN
	dictEvalLenBytes                        // OCTET_LENGTH
	dictEvalLenBits                         // BIT_LENGTH (octet_length * 8)
)

// extractDirectDictLenFuncSlot recognizes LENGTH/CHAR_LENGTH/CHARACTER_LENGTH/
// STRLEN, OCTET_LENGTH, and BIT_LENGTH applied directly to a top-level field
// slot.
func extractDirectDictLenFuncSlot(ce *CompiledExpr) (int, dictEvalLenMode, bool) {
	if ce == nil || ce.kind != ExprFunc || len(ce.args) != 1 {
		return -1, dictEvalLenRunes, false
	}
	var mode dictEvalLenMode
	switch ce.fn {
	case fnLength:
		mode = dictEvalLenRunes
	case fnOctetLength:
		mode = dictEvalLenBytes
	case fnBitLength:
		mode = dictEvalLenBits
	default:
		return -1, dictEvalLenRunes, false
	}
	arg := ce.args[0]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || len(arg.subPath) != 0 {
		return -1, dictEvalLenRunes, false
	}
	return arg.slotIdx, mode, true
}

func collectExprDictReq(ce *CompiledExpr, levels []dictReqLevel, allowLenFuncs bool) {
	if ce == nil {
		return
	}
	if allowLenFuncs {
		if slot, _, ok := extractDirectDictLenFuncSlot(ce); ok {
			if slot >= 0 && slot < len(levels) {
				levels[slot] = mergeDictReq(levels[slot], dictReqLengthsOnly)
			}
			return
		}
	}
	if ce.kind == ExprFieldRef && ce.slotIdx >= 0 && ce.slotIdx < len(levels) {
		levels[ce.slotIdx] = mergeDictReq(levels[ce.slotIdx], dictReqFull)
	}
	collectExprDictReq(ce.left, levels, false)
	collectExprDictReq(ce.right, levels, false)
	collectExprDictReq(ce.child, levels, false)
	for _, a := range ce.args {
		collectExprDictReq(a, levels, false)
	}
}

func collectFastFilterDictReq(preds []columnarFastPred, levels []dictReqLevel) {
	for i := range preds {
		p := &preds[i]
		if p.slotIdx < 0 || p.slotIdx >= len(levels) {
			continue
		}
		if isDictEmptyFilterPred(p) {
			levels[p.slotIdx] = mergeDictReq(levels[p.slotIdx], dictReqEmptyOnly)
		} else if isDictPredKind(p.kind) || isNullPredKind(p.kind) {
			levels[p.slotIdx] = mergeDictReq(levels[p.slotIdx], dictReqFull)
		}
	}
}

// buildColumnarDictRequirements converts per-slot requirement levels into a
// ScanProjectedColumnsParallel DictRequirements map containing only dictionary-
// encoded string columns whose tightest requirement is EmptyOnly or LengthsOnly.
func buildColumnarDictRequirements(
	meta collections.CollectionMeta,
	scanFields []string,
	scanCols []string,
	levels []dictReqLevel,
	semantics NullSemantics,
) map[string]collections.ProjectedDictRequirement {
	if semantics != NullSemanticsSQL || len(scanCols) == 0 || len(levels) != len(scanCols) || !hasLightDictReqLevel(levels) {
		return nil
	}
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled {
		return nil
	}
	return buildColumnarDictRequirementsFromLayout(collections.NewCachedTypedStorageLayoutForRead(layout), scanFields, scanCols, levels)
}

func buildColumnarDictRequirementsForCollection(
	col *collections.Collection,
	scanFields []string,
	scanCols []string,
	levels []dictReqLevel,
	semantics NullSemantics,
) map[string]collections.ProjectedDictRequirement {
	if col == nil || semantics != NullSemanticsSQL || len(scanCols) == 0 || len(levels) != len(scanCols) || !hasLightDictReqLevel(levels) {
		return nil
	}
	cachedLayout, err := col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled {
		return nil
	}
	return buildColumnarDictRequirementsFromLayout(cachedLayout, scanFields, scanCols, levels)
}

func hasLightDictReqLevel(levels []dictReqLevel) bool {
	for _, lvl := range levels {
		if lvl == dictReqEmptyOnly || lvl == dictReqLengthsOnly {
			return true
		}
	}
	return false
}

func buildColumnarDictRequirementsFromLayout(
	cachedLayout *collections.CachedTypedStorageLayout,
	scanFields []string,
	scanCols []string,
	levels []dictReqLevel,
) map[string]collections.ProjectedDictRequirement {
	if cachedLayout == nil || !cachedLayout.Layout.Enabled {
		return nil
	}
	mergedByCanon := make(map[string]dictReqLevel, len(scanCols))
	scanNamesByCanon := make(map[string]string, len(scanCols))
	for slot, lvl := range levels {
		if lvl == dictReqNone {
			continue
		}
		colName := scanCols[slot]
		f, ok := cachedLayout.FieldByNameOrPath(colName)
		if !ok && slot < len(scanFields) {
			f, ok = cachedLayout.FieldByNameOrPath(scanFields[slot])
		}
		if !ok || f.ValueType != collections.ColumnStoreValueString || !f.Dictionary {
			continue
		}
		canon := f.Name
		if canon == "" {
			canon = f.Path
		}
		mergedByCanon[canon] = mergeDictReq(mergedByCanon[canon], lvl)
		if _, exists := scanNamesByCanon[canon]; !exists {
			scanNamesByCanon[canon] = colName
		}
	}
	var out map[string]collections.ProjectedDictRequirement
	for canon, lvl := range mergedByCanon {
		var req collections.ProjectedDictRequirement
		switch lvl {
		case dictReqEmptyOnly:
			req = collections.ProjectedDictEmptyOnly
		case dictReqLengthsOnly:
			req = collections.ProjectedDictLengthsOnly
		default:
			continue
		}
		if out == nil {
			out = make(map[string]collections.ProjectedDictRequirement, len(mergedByCanon))
		}
		out[scanNamesByCanon[canon]] = req
	}
	return out
}

// computeGroupByDictRequirements derives tight DictRequirements for GROUP BY
// and global aggregate columnar scans.
func (cp *CompiledPlan) computeGroupByDictRequirements(
	fastFilter []columnarFastPred,
	residualFilter []*CompiledExpr,
	allowLenAggs bool,
) map[string]collections.ProjectedDictRequirement {
	if cp.opts.NullSemantics != NullSemanticsSQL || len(cp.columnarFields) == 0 {
		return nil
	}
	// If cp.filterExpr was not split into fastFilter (e.g. fallible residual
	// cleared fastFilter), mark all filter slots as Full.
	levels := make([]dictReqLevel, len(cp.columnarFields))
	if len(fastFilter) > 0 {
		collectFastFilterDictReq(fastFilter, levels)
		for _, re := range residualFilter {
			collectExprDictReq(re, levels, false)
		}
	} else if cp.filterExpr != nil {
		collectExprDictReq(cp.filterExpr, levels, false)
	}
	for _, pp := range cp.preProject {
		collectExprDictReq(pp.expr, levels, false)
	}
	for _, gk := range cp.groupKeys {
		collectExprDictReq(gk.expr, levels, false)
	}
	for _, a := range cp.groupAggs {
		allowLen := allowLenAggs && (a.op == AggCount || a.op == AggSum || a.op == AggAvg || a.op == AggMin || a.op == AggMax)
		collectExprDictReq(a.expr, levels, allowLen)
	}
	return buildColumnarDictRequirementsForCollection(cp.col, cp.projectedFields, cp.columnarFields, levels, cp.opts.NullSemantics)
}

// computeRowScanDictRequirements derives tight DictRequirements for row-scan
// and Phase-1 Top-N columnar scans.
func (cp *CompiledPlan) computeRowScanDictRequirements(
	scanFields []string,
	scanCols []string,
	filterExpr *CompiledExpr,
	fastFilter []columnarFastPred,
	residualFilter []*CompiledExpr,
	orderBy []compiledOrderBy,
	includePrePostHaving bool,
) map[string]collections.ProjectedDictRequirement {
	if cp.opts.NullSemantics != NullSemanticsSQL || len(scanCols) == 0 {
		return nil
	}
	// Without an explicit postProject projection, all scan columns are emitted
	// as output values and must be decoded in full.
	if includePrePostHaving && len(cp.postProject) == 0 {
		return nil
	}
	levels := make([]dictReqLevel, len(scanCols))
	if len(fastFilter) > 0 {
		collectFastFilterDictReq(fastFilter, levels)
		for _, re := range residualFilter {
			collectExprDictReq(re, levels, false)
		}
	} else if filterExpr != nil {
		collectExprDictReq(filterExpr, levels, false)
	}
	if includePrePostHaving {
		for _, pp := range cp.preProject {
			collectExprDictReq(pp.expr, levels, false)
		}
		for _, pp := range cp.postProject {
			collectExprDictReq(pp.expr, levels, false)
		}
		collectExprDictReq(cp.havingExpr, levels, false)
	}
	for _, ob := range orderBy {
		collectExprDictReq(ob.expr, levels, false)
	}
	return buildColumnarDictRequirementsForCollection(cp.col, scanFields, scanCols, levels, cp.opts.NullSemantics)
}

// dictEvalPlanSupportsLengthsOnly reports whether accumulateColumnarDictEvalPart
// is schema-guaranteed to handle every group key and aggregate in plan using
// dictionary/int64 typed slices (so requesting ProjectedDictLengthsOnly will
// never fall back to row materialization after scanning a batch).
func (cp *CompiledPlan) dictEvalPlanSupportsLengthsOnly(plan columnarDictEvalPlan) bool {
	if !plan.hasLenAgg || cp.opts.NullSemantics != NullSemanticsSQL || cp.col == nil {
		return false
	}
	cachedLayout, err := cp.col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled {
		return false
	}
	resolveSlot := func(slot int) (collections.TypedStorageField, bool) {
		if slot < 0 || slot >= len(cp.columnarFields) {
			return collections.TypedStorageField{}, false
		}
		if f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot]); ok {
			return f, true
		}
		if slot < len(cp.projectedFields) {
			if f, ok := cachedLayout.FieldByNameOrPath(cp.projectedFields[slot]); ok {
				return f, true
			}
		}
		return collections.TypedStorageField{}, false
	}
	switch plan.keyKind {
	case dictEvalKeyGlobal:
	case dictEvalKeyRegexpReplace, dictEvalKeyStringExpr:
		if !plan.sameColOnly {
			return false
		}
		f, ok := resolveSlot(plan.keySlot)
		if !ok || f.ValueType != collections.ColumnStoreValueString || !f.Dictionary {
			return false
		}
	case dictEvalKeyField:
		f, ok := resolveSlot(plan.keySlot)
		if !ok {
			return false
		}
		isDictStr := f.ValueType == collections.ColumnStoreValueString && f.Dictionary
		if !isDictStr && !isColumnarIntZoneType(f.ValueType) {
			return false
		}
	default:
		return false
	}
	for _, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
		case dictEvalAggLength:
			f, ok := resolveSlot(a.colSlot)
			if !ok || f.ValueType != collections.ColumnStoreValueString || !f.Dictionary {
				return false
			}
		case dictEvalAggSameDictField:
			if !plan.sameColOnly {
				return false
			}
			f, ok := resolveSlot(a.colSlot)
			if !ok || f.ValueType != collections.ColumnStoreValueString || !f.Dictionary {
				return false
			}
		case dictEvalAggInt64Field:
			f, ok := resolveSlot(a.colSlot)
			if !ok || !isColumnarIntZoneType(f.ValueType) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// stripLightDictZonePreds removes string col = "" and col <> "" zone
// predicates on columns that have a light DictRequirement (EmptyOnly or
// LengthsOnly) when maxScan <= 0. Leaving string zone predicates on those
// columns would force ScanProjectedColumnsParallel to promote them to
// ProjectedDictFull and decode part_dictionaries; instead, DLEN v1
// DictEmptyCode handles empty-string filtering with zero part_dictionaries I/O.
//
// When maxScan > 0 (budgeted scan), empty-string zone predicates are preserved
// so part-level zone pruning can skip non-matching parts before charging
// MaxScanDocs, and any column whose empty-string zone predicate was preserved
// is promoted out of dictReqs so query-side flags remain consistent with
// collections' automatic promotion to ProjectedDictFull.
func stripLightDictZonePreds(
	zonePreds []collections.ColumnZonePredicate,
	dictReqs map[string]collections.ProjectedDictRequirement,
	maxScan int64,
) ([]collections.ColumnZonePredicate, map[string]collections.ProjectedDictRequirement) {
	if len(zonePreds) == 0 || len(dictReqs) == 0 {
		return zonePreds, dictReqs
	}
	if maxScan > 0 {
		var trimmed map[string]collections.ProjectedDictRequirement
		for _, zp := range zonePreds {
			if zp.IsString && zp.StrVal == "" &&
				(zp.Op == collections.ColumnZoneOpEq || zp.Op == collections.ColumnZoneOpNeq) {
				if req, ok := dictReqs[zp.Column]; ok &&
					(req == collections.ProjectedDictEmptyOnly || req == collections.ProjectedDictLengthsOnly) {
					if trimmed == nil {
						trimmed = make(map[string]collections.ProjectedDictRequirement, len(dictReqs))
						for k, v := range dictReqs {
							trimmed[k] = v
						}
					}
					delete(trimmed, zp.Column)
				}
			}
		}
		if trimmed != nil {
			if len(trimmed) == 0 {
				return zonePreds, nil
			}
			return zonePreds, trimmed
		}
		return zonePreds, dictReqs
	}
	var out []collections.ColumnZonePredicate
	for i, zp := range zonePreds {
		if zp.IsString && zp.StrVal == "" &&
			(zp.Op == collections.ColumnZoneOpEq || zp.Op == collections.ColumnZoneOpNeq) {
			if req, ok := dictReqs[zp.Column]; ok &&
				(req == collections.ProjectedDictEmptyOnly || req == collections.ProjectedDictLengthsOnly) {
				if out == nil {
					out = make([]collections.ColumnZonePredicate, i, len(zonePreds)-1)
					copy(out, zonePreds[:i])
				}
				continue
			}
		}
		if out != nil {
			out = append(out, zp)
		}
	}
	if out != nil {
		return out, dictReqs
	}
	return zonePreds, dictReqs
}

// dictEvalNeedsPopulateRuneLens reports whether any length(col) aggregate in
// plan targets a column NOT already satisfied by ProjectedDictLengthsOnly.
func dictEvalNeedsPopulateRuneLens(
	plan columnarDictEvalPlan,
	scanCols []string,
	dictReqs map[string]collections.ProjectedDictRequirement,
) bool {
	if !plan.hasLenAgg {
		return false
	}
	for _, a := range plan.aggs {
		if a.kind != dictEvalAggLength || a.lenMode != dictEvalLenRunes {
			continue
		}
		if a.colSlot < 0 || a.colSlot >= len(scanCols) {
			return true
		}
		if dictReqs[scanCols[a.colSlot]] != collections.ProjectedDictLengthsOnly {
			return true
		}
	}
	return false
}

// fastFilterHasNonEmptyDictPred reports whether preds contains any dictionary
// predicate other than `col = ”` or `col <> ”` covered by dictReqs.
func fastFilterHasNonEmptyDictPred(
	preds []columnarFastPred,
	scanCols []string,
	dictReqs map[string]collections.ProjectedDictRequirement,
) bool {
	for i := range preds {
		p := &preds[i]
		if !isDictPredKind(p.kind) {
			continue
		}
		if isDictEmptyFilterPred(p) && p.slotIdx >= 0 && p.slotIdx < len(scanCols) {
			if req, ok := dictReqs[scanCols[p.slotIdx]]; ok &&
				(req == collections.ProjectedDictEmptyOnly || req == collections.ProjectedDictLengthsOnly) {
				continue
			}
		}
		return true
	}
	return false
}

func isDictEmptyFilterPred(p *columnarFastPred) bool {
	return p != nil && (p.kind == colPredDictEq || p.kind == colPredDictNeq) && len(p.strVal) == 0
}

func isLightDictEmptyPred(col *collections.ProjectedColumnSlice, p *columnarFastPred) bool {
	return col != nil && col.HasDictEmptyCode && isDictEmptyFilterPred(p)
}

func isDictColumnCodeReady(col *collections.ProjectedColumnSlice, rows int) bool {
	return col != nil && col.Kind == collections.ProjectedColumnString &&
		(len(col.DictCodesU32) == rows || len(col.DictCodes) == rows)
}

func isLightDictOnlyColumn(col *collections.ProjectedColumnSlice) bool {
	return col != nil && col.Kind == collections.ProjectedColumnString &&
		col.HasDictEmptyCode &&
		col.Dict == nil && col.DictBytes == nil && len(col.DictOffsets) <= 1 &&
		len(col.Strings) == 0 && len(col.Bytes) == 0
}

func batchHasLightDictOnlyColumn(batch *collections.ProjectedColumnBatch) bool {
	if batch == nil {
		return false
	}
	for i := range batch.Columns {
		if isLightDictOnlyColumn(&batch.Columns[i]) {
			return true
		}
	}
	return false
}

func columnarAllRowsNullOrMissing(col *collections.ProjectedColumnSlice, rows int) bool {
	if col.Valid == nil && col.Missing == nil {
		return false
	}
	for r := 0; r < rows; r++ {
		if !columnarRowIsNullOrMissing(col, r) {
			return false
		}
	}
	return true
}

func isDictColumnLenReady(col *collections.ProjectedColumnSlice, rows int, mode dictEvalLenMode) bool {
	if isDictStringColumn(col, rows) {
		return true
	}
	if !isDictColumnCodeReady(col, rows) || !col.HasDictEmptyCode {
		return false
	}
	if mode == dictEvalLenRunes {
		return len(col.DictRuneLens) > 0 || columnarAllRowsNullOrMissing(col, rows)
	}
	return len(col.DictByteLens) > 0 || columnarAllRowsNullOrMissing(col, rows)
}

func dictColumnByteLenAt(col *collections.ProjectedColumnSlice, code int) int64 {
	if uint(code) < uint(len(col.DictByteLens)) {
		return int64(col.DictByteLens[code])
	}
	if len(col.DictOffsets) > 1 {
		return int64(col.DictOffsets[code+1] - col.DictOffsets[code])
	}
	if col.DictBytes != nil {
		return int64(len(col.DictBytes[code]))
	}
	return int64(len(col.Dict[code]))
}

func dictColumnLenAt(col *collections.ProjectedColumnSlice, code int, mode dictEvalLenMode) int64 {
	switch mode {
	case dictEvalLenBytes:
		return dictColumnByteLenAt(col, code)
	case dictEvalLenBits:
		return dictColumnByteLenAt(col, code) * 8
	default:
		return dictColumnRuneLenAt(col, code)
	}
}

func dictColumnLenMemoAt(col *collections.ProjectedColumnSlice, code int, mode dictEvalLenMode, cache []uint32) int64 {
	switch mode {
	case dictEvalLenBytes:
		return dictColumnByteLenAt(col, code)
	case dictEvalLenBits:
		return dictColumnByteLenAt(col, code) * 8
	default:
		return dictColumnRuneLenMemoAt(col, code, cache)
	}
}

// Direct EmptyCode evaluation helpers (zero LUT memory, zero part_dictionaries I/O).

func evalDictEmptyPredFirstRange[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	isEq bool,
	vis []bool,
	nullable0 bool,
	start, end int,
	out []int,
) []int {
	emptyCode := col0.DictEmptyCode
	if isEq {
		if emptyCode < 0 {
			return out
		}
		ec := C(emptyCode)
		if !nullable0 && vis == nil {
			for r := start; r < end; r++ {
				if codes[r] == ec {
					out = append(out, r)
				}
			}
			return out
		}
		if !nullable0 {
			for r := start; r < end; r++ {
				if vis[r] && codes[r] == ec {
					out = append(out, r)
				}
			}
			return out
		}
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && codes[r] == ec {
				out = append(out, r)
			}
		}
		return out
	}
	// col <> ''
	if emptyCode < 0 {
		if !nullable0 && vis == nil {
			for r := start; r < end; r++ {
				out = append(out, r)
			}
			return out
		}
		if !nullable0 {
			for r := start; r < end; r++ {
				if vis[r] {
					out = append(out, r)
				}
			}
			return out
		}
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) {
				out = append(out, r)
			}
		}
		return out
	}
	ec := C(emptyCode)
	if !nullable0 && vis == nil {
		for r := start; r < end; r++ {
			if codes[r] != ec {
				out = append(out, r)
			}
		}
		return out
	}
	if !nullable0 {
		for r := start; r < end; r++ {
			if vis[r] && codes[r] != ec {
				out = append(out, r)
			}
		}
		return out
	}
	for r := start; r < end; r++ {
		if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && codes[r] != ec {
			out = append(out, r)
		}
	}
	return out
}

func evalDictEmptyPredRefine[C ~int64 | ~uint32](
	codes []C,
	col *collections.ProjectedColumnSlice,
	isEq bool,
	nullable bool,
	out []int,
) int {
	emptyCode := col.DictEmptyCode
	w := 0
	if isEq {
		if emptyCode < 0 {
			return 0
		}
		ec := C(emptyCode)
		if !nullable {
			for _, r := range out {
				if codes[r] == ec {
					out[w] = r
					w++
				}
			}
			return w
		}
		for _, r := range out {
			if !columnarRowIsNullOrMissing(col, r) && codes[r] == ec {
				out[w] = r
				w++
			}
		}
		return w
	}
	if emptyCode < 0 {
		if !nullable {
			return len(out)
		}
		for _, r := range out {
			if !columnarRowIsNullOrMissing(col, r) {
				out[w] = r
				w++
			}
		}
		return w
	}
	ec := C(emptyCode)
	if !nullable {
		for _, r := range out {
			if codes[r] != ec {
				out[w] = r
				w++
			}
		}
		return w
	}
	for _, r := range out {
		if !columnarRowIsNullOrMissing(col, r) && codes[r] != ec {
			out[w] = r
			w++
		}
	}
	return w
}

func rangeHasDictEmptyPredSingle[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	isEq bool,
	vis []bool,
	nullable0 bool,
	start, end int,
) bool {
	emptyCode := col0.DictEmptyCode
	if isEq {
		if emptyCode < 0 {
			return false
		}
		ec := C(emptyCode)
		if !nullable0 && vis == nil {
			for _, c := range codes[start:end] {
				if c == ec {
					return true
				}
			}
			return false
		}
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && codes[r] == ec {
				return true
			}
		}
		return false
	}
	if emptyCode < 0 {
		if !nullable0 && vis == nil {
			return start < end
		}
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) {
				return true
			}
		}
		return false
	}
	ec := C(emptyCode)
	if !nullable0 && vis == nil {
		for _, c := range codes[start:end] {
			if c != ec {
				return true
			}
		}
		return false
	}
	for r := start; r < end; r++ {
		if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && codes[r] != ec {
			return true
		}
	}
	return false
}

func countDictEmptyPredSingle[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	isEq bool,
	vis []bool,
	nullable0 bool,
	n int,
) int64 {
	emptyCode := col0.DictEmptyCode
	var cnt int64
	if isEq {
		if emptyCode < 0 {
			return 0
		}
		ec := C(emptyCode)
		if !nullable0 && vis == nil {
			for _, c := range codes[:n] {
				if c == ec {
					cnt++
				}
			}
			return cnt
		}
		for r := 0; r < n; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && codes[r] == ec {
				cnt++
			}
		}
		return cnt
	}
	if emptyCode < 0 {
		if !nullable0 && vis == nil {
			return int64(n)
		}
		for r := 0; r < n; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) {
				cnt++
			}
		}
		return cnt
	}
	ec := C(emptyCode)
	if !nullable0 && vis == nil {
		for _, c := range codes[:n] {
			if c != ec {
				cnt++
			}
		}
		return cnt
	}
	for r := 0; r < n; r++ {
		if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && codes[r] != ec {
			cnt++
		}
	}
	return cnt
}

func rowMatchesDictEmptyPred(col *collections.ProjectedColumnSlice, isEq bool, r int) bool {
	emptyCode := col.DictEmptyCode
	if isEq {
		if emptyCode < 0 {
			return false
		}
		c, ok := colDictCodeAt(col, r)
		return ok && c == int64(emptyCode)
	}
	if emptyCode < 0 {
		return true
	}
	c, ok := colDictCodeAt(col, r)
	return ok && c != int64(emptyCode)
}
