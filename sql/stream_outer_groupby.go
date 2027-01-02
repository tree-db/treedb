package sql

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
	"treedb.dev/query"
)

const (
	streamOuterSpillMaxDepth      = 4
	streamOuterSpillRecRaw        = 0
	streamOuterSpillRecPart       = 1
	streamOuterSpillRecTypedRaw   = 2
	streamOuterSpillRecTypedPart  = 3
	streamOuterSpillChunkCap      = 4 << 10
	streamOuterSpillChunkCapMed   = 64 << 10
	streamOuterSpillChunkCapLarge = 256 << 10
	streamOuterSynthCTEName       = "__cb1b3_sog_grp"
	streamOuterSetOpCTEName       = "__cb1b3_sog_setop"
)

func computeStreamOuterSpillChunkCap(budget int64, numParts int) int {
	chunkCap := streamOuterSpillChunkCap
	if budget >= 64<<20 {
		chunkCap = streamOuterSpillChunkCapLarge
	} else if budget >= 8<<20 {
		chunkCap = streamOuterSpillChunkCapMed
	}
	if budget > 0 && numParts > 0 {
		if c := int(budget / (int64(numParts) * 4)); c < chunkCap {
			if c < 256 {
				c = 256
			}
			chunkCap = c
		}
	}
	return chunkCap
}

var (
	streamOuterGroupByHits       atomic.Int64
	streamOuterStage2SpillEvents atomic.Int64
	streamOuterStage2SpillChunks atomic.Int64
	streamOuterTypedInt64Hits    atomic.Int64

	// Optional nil-default dispatch hooks invoked by extendedExecCtx.evalSelectWithModeHint.
	// CB1B-10 (#2567) binds tryEvalSelfCTEScalarAggHook; CB1B-9 (#2566) binds the
	// two deferred window Top-K CTE hooks via init().
	tryEvalSelfCTEScalarAggHook func(
		ec *extendedExecCtx,
		stmt *SelectStmt,
		outer *outerScope,
	) (*memTable, bool, error)

	tryDeferGroupByCTEForWindowTopKHook func(
		ec *extendedExecCtx,
		stmt *SelectStmt,
		cteIdx int,
		deferredCTEs map[string]*CTEDef,
	) (deferCTE bool, err error)

	tryEvalDeferredWindowTopKCTEHook func(
		ec *extendedExecCtx,
		stmt *SelectStmt,
		cteIdx int,
		cteHint *rowNumberTopKHint,
		deferredCTEs map[string]*CTEDef,
	) (mat *memTable, handled bool, err error)
)

type streamProjStage struct {
	stmt      *SelectStmt
	fromAlias string
	fromName  string
	filter    Expr
	items     []SelectItem
	outCol    []string
	schema    *memTable
}

type streamAggSpec struct {
	op       string
	star     bool
	distinct bool
	argExpr  Expr
	alias    string
	fn       *FuncExpr
}

type streamGroupStageSpec struct {
	stmt               *SelectStmt
	srcSchema          *memTable
	filterExpr         Expr
	groupKeyExprs      []Expr
	groupKeyAlias      []string
	aggs               []streamAggSpec
	hasDistinct        bool
	havingRewrit       Expr
	selectItems        []SelectItem
	orderByItems       []OrderByItem
	hiddenOrder        []SelectItem
	distinct           bool
	limitExpr          Expr
	offsetExpr         Expr
	outCols            []string
	hasExplicitCTECols bool
	grpTblCols         []string
	grpTblSchema       *memTable
	compiledFilter     *compiledMemExpr
	compiledKeys       []*compiledMemExpr
	compiledArgs       []*compiledMemExpr
}

type streamOuterPlan struct {
	innerStmt       *SelectStmt
	innerCTERename  []string
	preProj         []streamProjStage
	stage2          *streamGroupStageSpec
	postProj        []streamProjStage
	branches        []*streamGroupStageSpec
	isSetOp         bool
	setOpWrapSelect []SelectItem
	setOpWrapAlias  string
	setOpInnerStmt  *SelectStmt
	setOpOrderBy    []OrderByItem
	setOpLimit      Expr
	setOpOffset     Expr
	setOpHasLimit   bool
	setOpLimitVal   int
	setOpOffsetVal  int
}

// tryEvalStreamingOuterGroupBy matches single-consumer derived tables and CTE
// chains over a native columnar inner GROUP BY and streams inner grouped rows
// directly into outer group accumulators via QueryOptions.GroupRowSink.
//
// Supported shapes include:
//   - Single-stage outer GROUP BY / global aggregate (q086, q095, q099)
//   - Projection CTE -> outer GROUP BY / UNION ALL dual-branch fan-out (q015)
//   - 2-level re-aggregation uv -> c -> outer with queryspill.Store spillover
//     when intermediate stage c exceeds budget (q039)
func tryEvalStreamingOuterGroupBy(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	rnHint *rowNumberTopKHint,
) (*memTable, bool, error) {
	if ec == nil || stmt == nil || ec.mgr == nil || ec.loadTable != nil {
		return nil, false, nil
	}
	if err := ec.ctx.Err(); err != nil {
		return nil, true, err
	}
	if outer != nil || zeroRowMode || rnHint != nil {
		return nil, false, nil
	}
	if stmt.recursive != nil || stmt.Values != nil || stmt.Explain {
		return nil, false, nil
	}
	if ec.opts.MaxResultBytes > 0 {
		return nil, false, nil
	}
	if _, collides := ec.ctes[streamOuterSynthCTEName]; collides {
		return nil, false, nil
	}
	if _, collides := ec.ctes[streamOuterSetOpCTEName]; collides {
		return nil, false, nil
	}

	plan, ok := matchStreamOuterPlan(ec, stmt)
	if !ok {
		return nil, false, nil
	}

	// Check trailing set-op LIMIT / OFFSET before touching storage.
	if plan.isSetOp {
		if plan.setOpOffset != nil {
			v, err := evalStaticParamExpr(plan.setOpOffset, ec.params)
			if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
				return nil, false, nil
			}
			plan.setOpOffsetVal = int(v.I64)
		}
		if plan.setOpLimit != nil {
			v, err := evalStaticParamExpr(plan.setOpLimit, ec.params)
			if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
				return nil, false, nil
			}
			plan.setOpHasLimit = true
			plan.setOpLimitVal = int(v.I64)
			if plan.setOpLimitVal == 0 {
				return nil, false, nil
			}
		}
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, plan.innerStmt)
	if pErr != nil {
		return nil, false, pErr
	}
	if selIsPart {
		return nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(plan.innerStmt.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return nil, false, nil
	}

	// Compile inner native SELECT to verify eligibility and learn output schema
	// BEFORE delivering any rows.
	probeOpts := ec.opts
	if !selectStmtReferencesIDOrDoc(plan.innerStmt) {
		probeOpts.OmitRowID = true
		probeOpts.SkipOrderByDocIDTieBreak = true
	}
	var sinkRows atomic.Int64
	var sinkErr error
	var feedFn func([]query.Value) error

	probeOpts.GroupRowSink = func(r query.Row) error {
		if sinkErr != nil {
			return sinkErr
		}
		if err := ec.ctx.Err(); err != nil {
			sinkErr = err
			return err
		}
		sinkRows.Add(1)
		if err := feedFn(r.Values); err != nil {
			sinkErr = err
			return err
		}
		return nil
	}

	cs, err := compileSelectWithContext(ec.ctx, col, ec.mgr, plan.innerStmt, ec.params, probeOpts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if cs.LimitZero {
		return nil, false, nil
	}

	innerCols := cs.Columns
	if len(innerCols) == 0 {
		innerCols = cs.Plan.OutputColumns()
	}
	innerSchema := newMemTable(innerCols)
	innerSchema.asPGArrayCols = cs.AsPGArrayCols
	innerSchema.asJSONBCols = cs.AsJSONBCols
	innerSchema.decodedJSONCols = cs.DecodedJSONCols
	if len(cs.DocBackedCols) > 0 {
		innerSchema.docBackedCols = cs.DocBackedCols
	} else {
		innerSchema.markNativeProjectionDocBackedCols(plan.innerStmt)
	}
	innerSchema.markNativeProjectionScalarTypes(plan.innerStmt, meta.Options.RowSchema)
	if len(plan.innerCTERename) > 0 {
		if len(plan.innerCTERename) != len(innerSchema.columns) {
			return nil, false, nil
		}
		renamed := newMemTable(plan.innerCTERename)
		renamed.inheritColumnMetadata(innerSchema)
		innerSchema = renamed
	} else {
		innerSchema = normalizeDerivedMemTable(innerSchema, plan.innerStmt)
	}
	innerSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	innerSchema.catalogCtx = ec.ctx
	innerSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	// Compile downstream projection CTEs, optional Stage 2, and outer branches
	// against exact schemas BEFORE running the inner scan.
	preProjCompiled, curSchema, ok := compileStreamProjStages(plan.preProj, innerSchema, ec.params)
	if !ok {
		return nil, false, nil
	}

	var stage2Compiled *streamGroupStageSpec
	if plan.stage2 != nil {
		stage2Compiled, ok = compileStreamGroupStage(plan.stage2, curSchema, ec.params)
		if !ok {
			return nil, false, nil
		}
		if stage2Compiled.hasDistinct {
			// Stage 2 disk spill merges additive partial states; decline
			// DISTINCT inside intermediate Stage 2 (outer/inner DISTINCT are supported).
			return nil, false, nil
		}
		curSchema = stage2Compiled.outSchema()
	}

	postProjCompiled, tailSchema, ok := compileStreamProjStages(plan.postProj, curSchema, ec.params)
	if !ok {
		return nil, false, nil
	}

	branchCompiled := make([]*streamGroupStageSpec, len(plan.branches))
	for i, br := range plan.branches {
		bc, ok := compileStreamGroupStage(br, tailSchema, ec.params)
		if !ok {
			return nil, false, nil
		}
		branchCompiled[i] = bc
	}

	// Build reusable per-stage row buffers (zero per-row slice allocations on GroupRowSink).
	var extractBuf []query.Value
	if len(cs.JoinExtracts) > 0 {
		extractBuf = make([]query.Value, len(innerCols))
	}
	preProjBufs := make([][]query.Value, len(preProjCompiled))
	for i := range preProjCompiled {
		preProjBufs[i] = make([]query.Value, len(preProjCompiled[i].exprs))
	}
	postProjBufs := make([][]query.Value, len(postProjCompiled))
	for i := range postProjCompiled {
		postProjBufs[i] = make([]query.Value, len(postProjCompiled[i].exprs))
	}

	// Build outer branch accumulators (fan-out target for post-Stage2 rows).
	// When there is a single non-DISTINCT terminal branch under a memory budget
	// and no Stage 2, back it with a queryspill.Store-backed streamStage2Aggregator
	// so terminal CTE/query accumulators (e.g. q010 `p`) never overflow ec.budget.
	var terminalSpill *streamStage2Aggregator
	var terminalFinalize func() (*memTable, error)
	var outerAccs []*streamGroupAccumulator
	if stage2Compiled == nil && len(branchCompiled) == 1 && !branchCompiled[0].hasDistinct && !plan.isSetOp && ec.budget != nil && ec.budget.limit > 0 {
		bc := branchCompiled[0]
		var termBudget int64
		rem := ec.budget.limit - ec.budget.used
		if rem <= 0 {
			return nil, true, query.ErrMemoryLimitExceeded
		}
		termBudget = ec.budget.limit / 2
		if termBudget < 64<<10 && ec.budget.limit >= 64<<10 {
			termBudget = 64 << 10
		} else if termBudget == 0 {
			termBudget = ec.budget.limit
		}
		if rem < termBudget {
			termBudget = rem
		}
		var okT bool
		terminalSpill, terminalFinalize, okT = newSpillableTerminalBranch(ec, bc, termBudget)
		if okT {
			defer terminalSpill.close()
		}
	}
	if terminalSpill == nil {
		outerAccs = make([]*streamGroupAccumulator, len(branchCompiled))
		for i, bc := range branchCompiled {
			outerAccs[i] = newStreamGroupAccumulator(bc, ec.budget, 0)
		}
	}

	emitToOuter := func(row []query.Value) error {
		cur := row
		for i := range postProjCompiled {
			keep, err := postProjCompiled[i].evalInto(postProjBufs[i], cur)
			if err != nil {
				return err
			}
			if !keep {
				return nil
			}
			cur = postProjBufs[i]
		}
		if terminalSpill != nil {
			return terminalSpill.add(cur)
		}
		for _, acc := range outerAccs {
			if err := acc.add(cur); err != nil {
				return err
			}
		}
		return nil
	}

	// Optional Stage 2 streaming aggregator with queryspill.Store disk spillover.
	var stage2Spill *streamStage2Aggregator
	if stage2Compiled != nil {
		var stage2Budget int64
		if ec.budget != nil && ec.budget.limit > 0 {
			rem := ec.budget.limit - ec.budget.used
			if rem <= 0 {
				return nil, true, query.ErrMemoryLimitExceeded
			}
			stage2Budget = ec.budget.limit / 2
			if stage2Budget < 64<<10 && ec.budget.limit >= 64<<10 {
				stage2Budget = 64 << 10
			} else if stage2Budget == 0 {
				stage2Budget = ec.budget.limit
			}
			if rem < stage2Budget {
				stage2Budget = rem
			}
		}
		var ok2 bool
		stage2Spill, ok2 = newStreamStage2Aggregator(ec.ctx, stage2Compiled, ec.params, stage2Budget, ec.budget, emitToOuter)
		if !ok2 {
			return nil, false, nil
		}
		defer stage2Spill.close()
	}

	feedFn = func(raw []query.Value) error {
		row := raw
		if len(cs.JoinExtracts) > 0 {
			clear(extractBuf)
			for _, je := range cs.JoinExtracts {
				if je.OutColIdx >= len(extractBuf) {
					continue
				}
				var v query.Value
				if je.SourceColIdx >= 0 && je.SourceColIdx < len(raw) {
					v = raw[je.SourceColIdx]
				}
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				extractBuf[je.OutColIdx] = v
			}
			row = extractBuf
		} else if len(row) != len(innerCols) {
			if len(extractBuf) != len(innerCols) {
				extractBuf = make([]query.Value, len(innerCols))
			}
			for i := range extractBuf {
				if i < len(row) {
					extractBuf[i] = row[i]
				} else {
					extractBuf[i] = query.NullValue()
				}
			}
			row = extractBuf
		}
		cur := row
		for i := range preProjCompiled {
			keep, err := preProjCompiled[i].evalInto(preProjBufs[i], cur)
			if err != nil {
				return err
			}
			if !keep {
				return nil
			}
			cur = preProjBufs[i]
		}
		if stage2Spill != nil {
			return stage2Spill.add(cur)
		}
		return emitToOuter(cur)
	}

	// Execute inner native GROUP BY streaming into feedFn.
	res, err := cs.Plan.Execute(ec.ctx)
	if sinkErr != nil {
		return nil, true, sinkErr
	}
	if err != nil {
		if sinkRows.Load() > 0 {
			return nil, true, err
		}
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, true, err
	}
	// If the chosen query/ executor did not honor GroupRowSink, stream res.Rows.
	if sinkRows.Load() == 0 && res != nil && len(res.Rows) > 0 {
		for _, r := range res.Rows {
			if err := ec.ctx.Err(); err != nil {
				return nil, true, err
			}
			sinkRows.Add(1)
			if err := feedFn(r.Values); err != nil {
				return nil, true, err
			}
		}
	}

	// Flush Stage 2 (replaying spilled queryspill.Store partitions if any).
	if stage2Spill != nil {
		if err := stage2Spill.finish(); err != nil {
			return nil, true, err
		}
	}

	if terminalSpill != nil {
		if err := terminalSpill.finish(); err != nil {
			return nil, true, err
		}
		bt, err := terminalFinalize()
		if err != nil {
			return nil, true, err
		}
		streamOuterGroupByHits.Add(1)
		return bt, true, nil
	}

	// Finalize outer branches via ec.evalSelect over tiny O(outer_groups) memTables.
	branchTbls := make([]*memTable, len(outerAccs))
	for i, acc := range outerAccs {
		bt, err := acc.finalize(ec)
		if err != nil {
			return nil, true, err
		}
		branchTbls[i] = bt
	}

	streamOuterGroupByHits.Add(1)
	if !plan.isSetOp {
		return branchTbls[0], true, nil
	}

	// Combine UNION ALL branches, reconciling column metadata left-to-right to
	// match evalValuesSetOp (JSONB, decoded JSON, scalar types, and PG arrays).
	lhsTbl := branchTbls[0]
	if plan.setOpInnerStmt != nil {
		lhsTbl = normalizeDerivedMemTable(lhsTbl, plan.setOpInnerStmt)
	}
	combined := newMemTable(lhsTbl.columns)
	combined.databaseName = lhsTbl.databaseName
	combined.populateCols = lhsTbl.populateCols
	combined.asJSONBCols = append([]bool(nil), lhsTbl.asJSONBCols...)
	combined.decodedJSONCols = append([]bool(nil), lhsTbl.decodedJSONCols...)
	combined.scalarTypes = append([]string(nil), lhsTbl.scalarTypes...)
	if len(lhsTbl.asPGArrayCols) > 0 {
		combined.asPGArrayCols = append([]bool(nil), lhsTbl.asPGArrayCols...)
	}
	rows := make([][]query.Value, 0, len(lhsTbl.rows))
	rows = append(rows, lhsTbl.rows...)
	for i := 1; i < len(branchTbls); i++ {
		bt := branchTbls[i]
		if len(bt.columns) != len(combined.columns) {
			return nil, true, fmt.Errorf("%w: each UNION ALL query must have the same number of columns (expected %d, got %d)", ErrSyntax, len(combined.columns), len(bt.columns))
		}
		rhsRows := bt.rows
		var keepJSONB []bool
		for ci := range combined.columns {
			lhsDec := combined.isDecodedJSON(ci)
			rhsDec := bt.isDecodedJSON(ci)
			if lhsDec == rhsDec {
				continue
			}
			lhsIsJSONB := combined.isJSONB(ci)
			rhsIsJSONB := bt.isJSONB(ci)
			if lhsDec {
				if allRowsNullOrMissing(rhsRows, ci) {
					continue
				}
				if rhsIsJSONB || allNonNullValidJSONStrings(rhsRows, ci) {
					rows = encodeDecodedJSONStringCol(rows, ci)
					if !rhsIsJSONB {
						markAsPGArrayCol(&keepJSONB, ci)
					}
				}
				if ci < len(combined.decodedJSONCols) {
					combined.decodedJSONCols[ci] = false
				}
				continue
			}
			if allRowsNullOrMissing(rows, ci) {
				markAsPGArrayCol(&combined.decodedJSONCols, ci)
				continue
			}
			if lhsIsJSONB || allNonNullValidJSONStrings(rows, ci) {
				rhsRows = encodeDecodedJSONStringCol(rhsRows, ci)
				if !lhsIsJSONB {
					markAsPGArrayCol(&keepJSONB, ci)
				}
			}
		}
		for ci := range combined.columns {
			if ci < len(keepJSONB) && keepJSONB[ci] {
				markAsPGArrayCol(&combined.asJSONBCols, ci)
				continue
			}
			lhsJSONB := combined.isJSONB(ci)
			rhsJSONB := bt.isJSONB(ci)
			if lhsJSONB && !rhsJSONB {
				if !allRowsNullOrMissing(rhsRows, ci) {
					combined.asJSONBCols[ci] = false
				}
			} else if !lhsJSONB && rhsJSONB && allRowsNullOrMissing(rows, ci) {
				markAsPGArrayCol(&combined.asJSONBCols, ci)
			}
		}
		for ci, typ := range combined.scalarTypes {
			if ci >= len(bt.scalarTypes) || typ != bt.scalarTypes[ci] {
				combined.scalarTypes[ci] = ""
			}
		}
		for ci, isArr := range bt.asPGArrayCols {
			if isArr {
				if len(combined.asPGArrayCols) < len(combined.columns) {
					expanded := make([]bool, len(combined.columns))
					copy(expanded, combined.asPGArrayCols)
					combined.asPGArrayCols = expanded
				}
				combined.asPGArrayCols[ci] = true
			}
		}
		for _, r := range rhsRows {
			if ec.budget != nil {
				if err := ec.budget.addValues(r); err != nil {
					return nil, true, err
				}
			}
			rows = append(rows, r)
		}
	}
	combined.rows = rows

	if len(plan.setOpWrapSelect) == 0 && len(plan.setOpOrderBy) == 0 && plan.setOpLimit == nil && plan.setOpOffset == nil {
		return combined, true, nil
	}

	prev, hadPrev := ec.ctes[streamOuterSetOpCTEName]
	if ec.ctes == nil {
		ec.ctes = make(map[string]*memTable, 1)
	}
	ec.ctes[streamOuterSetOpCTEName] = combined
	defer func() {
		if hadPrev {
			ec.ctes[streamOuterSetOpCTEName] = prev
		} else {
			delete(ec.ctes, streamOuterSetOpCTEName)
		}
	}()
	wrapSelect := plan.setOpWrapSelect
	if len(wrapSelect) == 0 {
		wrapSelect = []SelectItem{{Star: true}}
	}
	finalTbl, err := ec.evalSelect(&SelectStmt{
		Select:      wrapSelect,
		From:        TableRef{Name: streamOuterSetOpCTEName, Alias: plan.setOpWrapAlias},
		OrderBy:     plan.setOpOrderBy,
		Limit:       plan.setOpLimit,
		Offset:      plan.setOpOffset,
		HasExtended: true,
	}, nil)
	if err != nil {
		return nil, true, err
	}
	return finalTbl, true, nil
}

// ============================================================================
// Pattern matching
// ============================================================================

func matchStreamOuterPlan(ec *extendedExecCtx, stmt *SelectStmt) (*streamOuterPlan, bool) {
	if stmt == nil {
		return nil, false
	}

	// Build CTE map for this statement only using exact CTE names (matching
	// evalSelect's ec.ctes lookup); decline if any CTE shadows or references
	// pre-existing ec.ctes entries.
	cteMap := make(map[string]*CTEDef, len(stmt.With))
	cteOrder := make(map[string]int, len(stmt.With))
	for i, cte := range stmt.With {
		if cte == nil || cte.Name == "" || cte.Query == nil {
			return nil, false
		}
		key := cte.Name
		if _, dup := cteMap[key]; dup {
			return nil, false
		}
		if _, ext := ec.ctes[cte.Name]; ext {
			return nil, false
		}
		if cte.Query.setOp != nil || cte.Query.recursive != nil || cte.Query.Values != nil || len(cte.Query.With) > 0 {
			return nil, false
		}
		cteMap[key] = cte
		cteOrder[key] = i
	}

	// Identify terminal branches (1 for plain SELECT, >= 2 for UNION ALL).
	// Also unwrap trivial outer SELECT cols FROM (branch1 UNION ALL branch2) t
	// [ORDER BY ...] [LIMIT ...] [OFFSET ...] (e.g. q015).
	var rawBranches []*SelectStmt
	var plan streamOuterPlan
	setOpStmt := stmt
	if stmt.setOp == nil && stmt.From.Subquery != nil && stmt.From.Subquery.setOp != nil {
		innerSet := stmt.From.Subquery
		if stmt.Join == nil && len(stmt.ExtraJoins) == 0 && stmt.Unnest == nil &&
			stmt.From.TableFunc == nil && !stmt.From.Lateral && len(stmt.From.ColumnAliases) == 0 &&
			stmt.Where == nil && stmt.Having == nil && len(stmt.GroupBy) == 0 && !stmt.Distinct &&
			len(innerSet.With) == 0 &&
			innerSet.setOp.limit == nil && innerSet.setOp.offset == nil && len(innerSet.setOp.orderBy) == 0 &&
			len(stmt.Select) > 0 {
			wrapOK := true
			for _, item := range stmt.Select {
				if !item.Star && (exprDisallowedForStreamOuter(item.Expr) || containsNonWindowAggregate(item.Expr)) {
					wrapOK = false
					break
				}
			}
			for _, ob := range stmt.OrderBy {
				if exprDisallowedForStreamOuter(ob.Expr) {
					wrapOK = false
					break
				}
			}
			if wrapOK {
				setOpStmt = innerSet
				plan.setOpWrapSelect = stmt.Select
				plan.setOpWrapAlias = stmt.From.Alias
				plan.setOpOrderBy = stmt.OrderBy
				plan.setOpLimit = stmt.Limit
				plan.setOpOffset = stmt.Offset
			}
		}
	}
	if setOpStmt.setOp != nil {
		if len(setOpStmt.setOp.branches) == 0 {
			return nil, false
		}
		for _, br := range setOpStmt.setOp.branches {
			if br.kind != valuesSetOpUnionAll || br.rhs == nil {
				return nil, false
			}
			if len(br.rhs.With) > 0 || br.rhs.setOp != nil || br.rhs.recursive != nil || br.rhs.Values != nil {
				return nil, false
			}
			if br.rhs.Limit != nil || br.rhs.Offset != nil || len(br.rhs.OrderBy) > 0 {
				return nil, false
			}
			rawBranches = append(rawBranches, br.rhs)
		}
		lhs := *setOpStmt
		lhs.setOp = nil
		lhs.With = nil
		if lhs.Limit != nil || lhs.Offset != nil || len(lhs.OrderBy) > 0 {
			return nil, false
		}
		rawBranches = append([]*SelectStmt{&lhs}, rawBranches...)
		plan.isSetOp = true
		plan.setOpInnerStmt = &lhs
		if len(plan.setOpWrapSelect) == 0 {
			plan.setOpOrderBy = setOpStmt.setOp.orderBy
			plan.setOpLimit = setOpStmt.setOp.limit
			plan.setOpOffset = setOpStmt.setOp.offset
		}
		for _, ob := range plan.setOpOrderBy {
			if exprDisallowedForStreamOuter(ob.Expr) {
				return nil, false
			}
		}
	} else {
		rawBranches = []*SelectStmt{stmt}
	}

	// Every terminal branch must be a single-source aggregate/GROUP BY query
	// sharing the same source table/CTE (or derived subquery when len(With)==0).
	var tailRef TableRef
	for i, br := range rawBranches {
		if br.Join != nil || len(br.ExtraJoins) > 0 || br.Unnest != nil {
			return nil, false
		}
		if br.From.TableFunc != nil || br.From.Lateral || len(br.From.ColumnAliases) > 0 {
			return nil, false
		}
		if !selectIsAggregateLike(br) {
			return nil, false
		}
		if !selectEligibleForOuterStream(br) {
			return nil, false
		}
		if i == 0 {
			tailRef = br.From
		} else {
			if br.From.Subquery != nil || tailRef.Subquery != nil {
				return nil, false
			}
			if br.From.Name != tailRef.Name {
				return nil, false
			}
		}
	}

	// Trace backwards from tailRef through single-consumer CTEs (or derived subquery).
	consumed := make(map[string]int, len(cteMap))
	type chainNode struct {
		cte  *CTEDef
		stmt *SelectStmt
	}
	var chain []chainNode

	if tailRef.Subquery != nil {
		if len(cteMap) > 0 || plan.isSetOp {
			return nil, false
		}
		curSub := tailRef.Subquery
		for curSub != nil {
			if curSub.setOp != nil || curSub.recursive != nil || curSub.Values != nil || len(curSub.With) > 0 {
				return nil, false
			}
			if curSub.Join != nil || len(curSub.ExtraJoins) > 0 || curSub.Unnest != nil {
				return nil, false
			}
			if curSub.From.TableFunc != nil || curSub.From.Lateral || len(curSub.From.ColumnAliases) > 0 {
				return nil, false
			}
			if curSub.From.Subquery == nil && curSub.From.Name == "" {
				return nil, false
			}
			chain = append(chain, chainNode{stmt: curSub})
			curSub = curSub.From.Subquery
		}
		if len(chain) == 0 {
			return nil, false
		}
	} else {
		if tailRef.Name == "" || len(cteMap) == 0 {
			return nil, false
		}
		curName := tailRef.Name
		curIdx := len(cteMap)
		for {
			cte, ok := cteMap[curName]
			if !ok {
				break
			}
			if cteOrder[curName] >= curIdx {
				return nil, false
			}
			curIdx = cteOrder[curName]
			consumed[curName]++
			if consumed[curName] > 1 {
				return nil, false
			}
			chain = append(chain, chainNode{cte: cte, stmt: cte.Query})
			next := cte.Query.From
			if len(next.ColumnAliases) > 0 {
				return nil, false
			}
			if next.Subquery != nil || next.TableFunc != nil || next.Lateral ||
				cte.Query.Join != nil || len(cte.Query.ExtraJoins) > 0 || cte.Query.Unnest != nil {
				if next.Name != "" {
					if _, isCTE := cteMap[next.Name]; isCTE {
						return nil, false
					}
				}
				break
			}
			if next.Name == "" {
				return nil, false
			}
			nextKey := next.Name
			if _, isCTE := cteMap[nextKey]; !isCTE {
				break
			}
			curName = nextKey
		}
		// Require every CTE in stmt.With to be consumed exactly once along this chain.
		if len(chain) == 0 || len(consumed) != len(cteMap) {
			return nil, false
		}
	}

	// Reverse chain so index 0 is the inner base-table GROUP BY query.
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}

	innerNode := chain[0]
	inner := innerNode.stmt
	if !isEligibleInnerGroupBy(ec, inner, cteMap) {
		return nil, false
	}
	plan.innerStmt = inner
	if innerNode.cte != nil && len(innerNode.cte.Columns) > 0 {
		plan.innerCTERename = append([]string(nil), innerNode.cte.Columns...)
	}

	// Classify intermediate stages (chain[1:]): projection stages and at most 1
	// intermediate GROUP BY stage (Stage 2, e.g. q039's `c`).
	for idx := 1; idx < len(chain); idx++ {
		node := chain[idx]
		prev := chain[idx-1]
		s := node.stmt
		if s.Join != nil || len(s.ExtraJoins) > 0 || s.Unnest != nil ||
			s.From.TableFunc != nil || s.From.Lateral {
			return nil, false
		}
		if s.From.Subquery != nil && (node.cte != nil || s.From.Subquery != prev.stmt) {
			return nil, false
		}
		if s.Distinct || s.Limit != nil || s.Offset != nil || len(s.OrderBy) > 0 {
			return nil, false
		}
		if exprDisallowedForStreamOuter(s.Where) || exprDisallowedForStreamOuter(s.Having) {
			return nil, false
		}
		if selectIsAggregateLike(s) {
			if plan.stage2 != nil {
				return nil, false
			}
			if !selectEligibleForOuterStream(s) {
				return nil, false
			}
			spec := &streamGroupStageSpec{stmt: s}
			if node.cte != nil && len(node.cte.Columns) > 0 {
				spec.outCols = append([]string(nil), node.cte.Columns...)
				spec.hasExplicitCTECols = true
			}
			plan.stage2 = spec
			continue
		}
		if s.Having != nil || len(s.GroupBy) > 0 {
			return nil, false
		}
		for _, item := range s.Select {
			if item.Star || exprDisallowedForStreamOuter(item.Expr) || containsNonWindowAggregate(item.Expr) {
				return nil, false
			}
		}
		var outCols []string
		if node.cte != nil && len(node.cte.Columns) > 0 {
			if len(node.cte.Columns) != len(s.Select) {
				return nil, false
			}
			outCols = append([]string(nil), node.cte.Columns...)
		}
		ps := streamProjStage{
			stmt:      s,
			fromAlias: s.From.Alias,
			fromName:  s.From.Name,
			filter:    s.Where,
			items:     s.Select,
			outCol:    outCols,
		}
		if plan.stage2 == nil {
			plan.preProj = append(plan.preProj, ps)
		} else {
			plan.postProj = append(plan.postProj, ps)
		}
	}

	plan.branches = make([]*streamGroupStageSpec, len(rawBranches))
	for i, br := range rawBranches {
		plan.branches[i] = &streamGroupStageSpec{stmt: br}
	}
	return &plan, true
}

func isEligibleInnerGroupBy(ec *extendedExecCtx, s *SelectStmt, cteMap map[string]*CTEDef) bool {
	if s == nil || s.From.Name == "" || s.From.Subquery != nil || s.From.TableFunc != nil || s.From.Lateral {
		return false
	}
	if s.Join != nil || len(s.ExtraJoins) > 0 || s.Unnest != nil {
		return false
	}
	if s.setOp != nil || s.recursive != nil || s.Values != nil || len(s.With) > 0 {
		return false
	}
	if s.Limit != nil || s.Offset != nil || len(s.OrderBy) > 0 || s.Distinct {
		return false
	}
	if _, isCTE := ec.ctes[s.From.Name]; isCTE {
		return false
	}
	if _, isLocalCTE := cteMap[s.From.Name]; isLocalCTE {
		return false
	}
	// Must actually be a GROUP BY / aggregate query.
	if len(s.GroupBy) == 0 && !selectIsAggregateLike(s) {
		return false
	}
	if exprDisallowedForStreamOuter(s.Where) || exprDisallowedForStreamOuter(s.Having) {
		return false
	}
	for _, g := range s.GroupBy {
		if exprDisallowedForStreamOuter(g) {
			return false
		}
	}
	for _, item := range s.Select {
		if item.Star || exprDisallowedForStreamOuter(item.Expr) {
			return false
		}
	}
	if selectStmtNeedsExtended(s) {
		return false
	}
	col, err := ec.mgr.OpenCollection(s.From.Name)
	if err != nil {
		return false
	}
	meta := col.Meta()
	if selectHasMixedJSONWithLookup(s, meta, nil) {
		return false
	}
	return true
}

func selectIsAggregateLike(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	if len(s.GroupBy) > 0 || s.Having != nil {
		return true
	}
	for _, item := range s.Select {
		if !item.Star && containsNonWindowAggregate(item.Expr) {
			return true
		}
	}
	for _, ob := range s.OrderBy {
		if containsNonWindowAggregate(ob.Expr) {
			return true
		}
	}
	return false
}

func selectEligibleForOuterStream(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	if exprDisallowedForStreamOuter(s.Where) || exprDisallowedForStreamOuter(s.Having) {
		return false
	}
	for _, g := range s.GroupBy {
		if exprDisallowedForStreamOuter(g) {
			return false
		}
	}
	for _, item := range s.Select {
		if item.Star || exprDisallowedForStreamOuter(item.Expr) {
			return false
		}
	}
	for _, ob := range s.OrderBy {
		if exprDisallowedForStreamOuter(ob.Expr) {
			return false
		}
	}
	return true
}

func exprHasAnySubquery(e Expr) bool {
	if e == nil {
		return false
	}
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		switch cur.(type) {
		case *SubqueryExpr, *InSubqueryExpr, *ExistsExpr,
			*resolvedInSubqueryExpr, *resolvedExistsExpr, *resolvedScalarAggSubqueryExpr:
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func exprDisallowedForStreamOuter(e Expr) bool {
	if e == nil {
		return false
	}
	return exprHasWindow(e) ||
		exprHasAnySubquery(e) ||
		exprHasAdvisoryLockFunc(e) ||
		exprIsVolatileForDecorrelate(e)
}

// ============================================================================
// Projection stages
// ============================================================================

type compiledStreamProjStage struct {
	filter *compiledMemExpr
	exprs  []*compiledMemExpr
}

func (c *compiledStreamProjStage) evalInto(dst, row []query.Value) (bool, error) {
	if c.filter != nil {
		ok, err := c.filter.evalBool(row)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	for i, ce := range c.exprs {
		v, err := ce.eval(row)
		if err != nil {
			return false, err
		}
		dst[i] = v
	}
	return true, nil
}

func (c *compiledStreamProjStage) eval(row []query.Value) ([]query.Value, bool, error) {
	out := make([]query.Value, len(c.exprs))
	keep, err := c.evalInto(out, row)
	if err != nil || !keep {
		return nil, false, err
	}
	return out, true, nil
}

func applyStreamExprColumnMeta(dst *memTable, colIdx int, expr Expr, ce *compiledMemExpr, src *memTable) {
	if ce != nil && ce.slotOnly {
		slot := ce.slotIdx
		if slot < len(src.scalarTypes) {
			setMemScalarType(&dst.scalarTypes, colIdx, src.scalarTypes[slot])
		}
		if src.isPopulateCol(slot) {
			markAsPGArrayCol(&dst.populateCols, colIdx)
		}
		if src.isJSONB(slot) {
			markAsPGArrayCol(&dst.asJSONBCols, colIdx)
		}
		if src.isDecodedJSON(slot) {
			markAsPGArrayCol(&dst.decodedJSONCols, colIdx)
		}
		if src.isDocBackedCol(slot) {
			markAsPGArrayCol(&dst.docBackedCols, colIdx)
		}
		if src.isPGArray(slot) {
			markAsPGArrayCol(&dst.asPGArrayCols, colIdx)
		}
	} else {
		t := InferExprType(expr, src.exprTypeScope())
		setMemScalarType(&dst.scalarTypes, colIdx, sqlTypeToMemScalarString(t))
		if t.IsJSONScalar() {
			markAsPGArrayCol(&dst.asJSONBCols, colIdx)
		}
		if exprHasMixedJSON(expr, src.isDecodedJSONIdent) {
			markAsPGArrayCol(&dst.asJSONBCols, colIdx)
		} else if exprIsJSON(expr, src.isDecodedJSONIdent) {
			markAsPGArrayCol(&dst.decodedJSONCols, colIdx)
		}
	}
	if exprProducesPGArray(expr, func(id *IdentExpr) bool {
		slot, subPath, ok := src.resolveIdent(id)
		return ok && subPath == "" && src.isPGArray(slot)
	}) {
		markAsPGArrayCol(&dst.asPGArrayCols, colIdx)
	}
}

func compileStreamProjStages(stages []streamProjStage, inSchema *memTable, params []ParamValue) ([]compiledStreamProjStage, *memTable, bool) {
	cur := inSchema
	out := make([]compiledStreamProjStage, len(stages))
	for i, st := range stages {
		stageSrc := cur.cloneWithAlias(st.fromAlias, st.fromName)
		var cs compiledStreamProjStage
		if st.filter != nil {
			cf, err := compileMemExpr(st.filter, stageSrc, params)
			if err != nil {
				return nil, nil, false
			}
			cs.filter = cf
		}
		cols := make([]string, len(st.items))
		cs.exprs = make([]*compiledMemExpr, len(st.items))
		nameTbl := newMemTable(nil)
		for j, item := range st.items {
			ce, err := compileMemExpr(item.Expr, stageSrc, params)
			if err != nil {
				return nil, nil, false
			}
			if !ce.slotOnly && exprHasMixedJSON(item.Expr, stageSrc.isDecodedJSONIdent) {
				ce = compileMixedJSONNormalizedExpr(item.Expr, stageSrc, params)
			}
			cs.exprs[j] = ce
			if len(st.outCol) == len(st.items) {
				cols[j] = st.outCol[j]
			} else if item.Alias != "" {
				cols[j] = item.Alias
			} else {
				cols[j] = nameTbl.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", j))
			}
		}
		next := newMemTable(cols)
		next.databaseName = cur.databaseName
		next.catalogCtx = cur.catalogCtx
		next.sessionLookup = cur.sessionLookup
		for j, item := range st.items {
			applyStreamExprColumnMeta(next, j, item.Expr, cs.exprs[j], stageSrc)
		}
		if len(st.outCol) != len(st.items) && st.stmt != nil {
			next = normalizeDerivedMemTable(next, st.stmt)
		}
		out[i] = cs
		cur = next
	}
	return out, cur, true
}

// ============================================================================
// Grouping stage compilation & rewrite
// ============================================================================

func compileStreamGroupStage(spec *streamGroupStageSpec, src *memTable, params []ParamValue) (*streamGroupStageSpec, bool) {
	stmt := spec.stmt
	src = src.cloneWithAlias(stmt.From.Alias, stmt.From.Name)
	out := *spec
	out.srcSchema = src
	out.filterExpr = stmt.Where
	out.distinct = stmt.Distinct
	out.limitExpr = stmt.Limit
	out.offsetExpr = stmt.Offset

	// Check source columns and explicit SELECT aliases using exact spelling
	// so quoted mixed-case aliases (e.g. "X" vs "x") never collide across
	// GROUP BY, HAVING, or ORDER BY rewrites.
	srcColSet := make(map[string]bool, len(src.columns))
	for _, cn := range src.columns {
		srcColSet[cn] = true
	}
	explicitAliasExpr := make(map[string]Expr, len(stmt.Select))
	exactAliasCounts := make(map[string]int, len(stmt.Select))
	for _, item := range stmt.Select {
		if item.Alias != "" {
			explicitAliasExpr[item.Alias] = item.Expr
			exactAliasCounts[item.Alias]++
		}
	}

	// Resolve GROUP BY expressions (supports SELECT alias and 1-based positional index).
	out.groupKeyExprs = make([]Expr, len(stmt.GroupBy))
	out.groupKeyAlias = make([]string, len(stmt.GroupBy))
	for i, g := range stmt.GroupBy {
		resolved := g
		if lit, ok := g.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			pos := int(lit.Val.I64)
			if pos < 1 || pos > len(stmt.Select) {
				return nil, false
			}
			resolved = stmt.Select[pos-1].Expr
		} else if id, ok := g.(*IdentExpr); ok && len(id.Parts) == 1 {
			name := id.Parts[0]
			if !srcColSet[name] {
				if cnt := exactAliasCounts[name]; cnt == 1 {
					resolved = explicitAliasExpr[name]
				} else if cnt > 1 {
					return nil, false
				}
			}
		}
		if containsNonWindowAggregate(resolved) {
			return nil, false
		}
		out.groupKeyExprs[i] = resolved
		out.groupKeyAlias[i] = fmt.Sprintf("__sog_gk_%d", i)
	}

	// Helper: check if e matches a GROUP BY expression or unambiguous exact
	// explicit SELECT alias for a GROUP BY expression.
	findGroupKeyAlias := func(e Expr) (string, bool) {
		for i, gk := range out.groupKeyExprs {
			if reflect.DeepEqual(gk, e) {
				return out.groupKeyAlias[i], true
			}
		}
		if id, ok := e.(*IdentExpr); ok && len(id.Parts) == 1 {
			name := id.Parts[0]
			if !srcColSet[name] && exactAliasCounts[name] == 1 {
				if ae, found := explicitAliasExpr[name]; found {
					for i, gk := range out.groupKeyExprs {
						if reflect.DeepEqual(gk, ae) {
							return out.groupKeyAlias[i], true
						}
					}
				}
			}
		}
		return "", false
	}

	var rewrite func(e Expr, allowAlias bool) (Expr, bool)
	rewrite = func(e Expr, allowAlias bool) (Expr, bool) {
		if e == nil {
			return nil, true
		}
		if gkAlias, ok := findGroupKeyAlias(e); ok {
			return &IdentExpr{Parts: []string{gkAlias}}, true
		}
		switch n := e.(type) {
		case *LiteralExpr, *ParamExpr:
			return n, true
		case *IdentExpr:
			if allowAlias && len(n.Parts) == 1 {
				name := n.Parts[0]
				if !srcColSet[name] {
					if cnt := exactAliasCounts[name]; cnt == 1 {
						return rewrite(explicitAliasExpr[name], false)
					} else if cnt > 1 {
						return nil, false
					}
				}
			}
			// Check unqualified or alias-qualified source column against GROUP BY keys.
			if slot, subPath, found := src.resolveIdent(n); found && subPath == "" {
				colName := src.columns[slot]
				for i, gk := range out.groupKeyExprs {
					if gid, ok := gk.(*IdentExpr); ok {
						if gSlot, gSub, gf := src.resolveIdent(gid); gf && gSub == "" && gSlot == slot {
							return &IdentExpr{Parts: []string{out.groupKeyAlias[i]}}, true
						}
					}
				}
				_ = colName
			}
			return nil, false
		case *FuncExpr:
			if isSupportedStreamAgg(n) {
				if len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
					return nil, false
				}
				if n.Star {
					if n.Name != "COUNT" || n.Distinct {
						return nil, false
					}
				} else if len(n.Args) != 1 {
					return nil, false
				} else if containsNonWindowAggregate(n.Args[0]) {
					return nil, false
				}
				var argExpr Expr
				if !n.Star {
					argExpr = n.Args[0]
				}
				for _, prev := range out.aggs {
					if prev.op == n.Name && prev.star == n.Star && prev.distinct == n.Distinct && reflect.DeepEqual(prev.argExpr, argExpr) {
						return &IdentExpr{Parts: []string{prev.alias}}, true
					}
				}
				alias := fmt.Sprintf("__sog_agg_%d", len(out.aggs))
				if n.Distinct {
					out.hasDistinct = true
				}
				out.aggs = append(out.aggs, streamAggSpec{
					op:       n.Name,
					star:     n.Star,
					distinct: n.Distinct,
					argExpr:  argExpr,
					alias:    alias,
					fn:       n,
				})
				return &IdentExpr{Parts: []string{alias}}, true
			}
			// Reject recognized aggregate functions not supported by the
			// streaming accumulator (e.g. STRING_AGG, ARRAY_AGG, JSONB_AGG,
			// PERCENTILE_CONT) before falling through to scalar rewriting.
			if isAggregateFuncName(n.Name) ||
				containsNonWindowAggregate(&FuncExpr{
					Name:        n.Name,
					Star:        n.Star,
					Distinct:    n.Distinct,
					OrderBy:     n.OrderBy,
					WithinGroup: n.WithinGroup,
				}) {
				return nil, false
			}
			newArgs := make([]Expr, len(n.Args))
			for i, a := range n.Args {
				ra, ok := rewrite(a, allowAlias)
				if !ok {
					return nil, false
				}
				newArgs[i] = ra
			}
			cp := *n
			cp.Args = newArgs
			return &cp, true
		case *BinaryExpr:
			l, ok1 := rewrite(n.Left, allowAlias)
			r, ok2 := rewrite(n.Right, allowAlias)
			if !ok1 || !ok2 {
				return nil, false
			}
			cp := *n
			cp.Left = l
			cp.Right = r
			return &cp, true
		case *UnaryExpr:
			ch, ok := rewrite(n.Child, allowAlias)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Child = ch
			return &cp, true
		case *CastExpr:
			ch, ok := rewrite(n.Expr, allowAlias)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Expr = ch
			return &cp, true
		case *CaseExpr:
			cp := *n
			if n.Operand != nil {
				op, ok := rewrite(n.Operand, allowAlias)
				if !ok {
					return nil, false
				}
				cp.Operand = op
			}
			if len(n.Whens) > 0 {
				cp.Whens = make([]CaseWhen, len(n.Whens))
				for i, w := range n.Whens {
					wc, ok1 := rewrite(w.Cond, allowAlias)
					wr, ok2 := rewrite(w.Result, allowAlias)
					if !ok1 || !ok2 {
						return nil, false
					}
					cp.Whens[i] = CaseWhen{Cond: wc, Result: wr}
				}
			}
			if n.Else != nil {
				el, ok := rewrite(n.Else, allowAlias)
				if !ok {
					return nil, false
				}
				cp.Else = el
			}
			return &cp, true
		case *BetweenExpr:
			ch, ok1 := rewrite(n.Child, allowAlias)
			lo, ok2 := rewrite(n.Low, allowAlias)
			hi, ok3 := rewrite(n.High, allowAlias)
			if !ok1 || !ok2 || !ok3 {
				return nil, false
			}
			cp := *n
			cp.Child, cp.Low, cp.High = ch, lo, hi
			return &cp, true
		case *InExpr:
			ch, ok := rewrite(n.Child, allowAlias)
			if !ok {
				return nil, false
			}
			list := make([]Expr, len(n.List))
			for i, it := range n.List {
				ri, ok := rewrite(it, allowAlias)
				if !ok {
					return nil, false
				}
				list[i] = ri
			}
			cp := *n
			cp.Child = ch
			cp.List = list
			return &cp, true
		case *LikeExpr:
			ch, ok1 := rewrite(n.Child, allowAlias)
			pat, ok2 := rewrite(n.Pattern, allowAlias)
			if !ok1 || !ok2 {
				return nil, false
			}
			cp := *n
			cp.Child = ch
			cp.Pattern = pat
			return &cp, true
		case *SubscriptExpr:
			t, ok1 := rewrite(n.Target, allowAlias)
			idx, ok2 := rewrite(n.Index, allowAlias)
			if !ok1 || !ok2 {
				return nil, false
			}
			cp := *n
			cp.Target = t
			cp.Index = idx
			return &cp, true
		case *JSONPathExpr:
			t, ok := rewrite(n.Target, allowAlias)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Target = t
			return &cp, true
		default:
			return nil, false
		}
	}

	if stmt.Having != nil {
		rh, ok := rewrite(stmt.Having, true)
		if !ok {
			return nil, false
		}
		out.havingRewrit = rh
	}

	nameTbl := newMemTable(nil)
	out.selectItems = make([]SelectItem, len(stmt.Select))
	declaredCols := make([]string, len(stmt.Select))
	for i, item := range stmt.Select {
		re, ok := rewrite(item.Expr, false)
		if !ok {
			return nil, false
		}
		var alias string
		if len(spec.outCols) == len(stmt.Select) {
			alias = spec.outCols[i]
		} else if item.Alias != "" {
			alias = item.Alias
		} else {
			alias = nameTbl.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
		out.selectItems[i] = SelectItem{Expr: re, Alias: alias}
		declaredCols[i] = alias
	}
	out.outCols = declaredCols

	out.orderByItems = make([]OrderByItem, len(stmt.OrderBy))
	usedOutNames := make(map[string]bool, len(out.outCols)+len(exactAliasCounts)+len(stmt.OrderBy))
	for _, c := range out.outCols {
		usedOutNames[c] = true
	}
	for a := range exactAliasCounts {
		usedOutNames[a] = true
	}
	hiddenIdx := 0
	for i, ob := range stmt.OrderBy {
		out.orderByItems[i] = ob
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(stmt.Select)) {
				return nil, false
			}
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			if cnt := exactAliasCounts[id.Parts[0]]; cnt == 1 {
				// Preserve unambiguous exact explicit SELECT aliases without
				// case-folding collisions (e.g. "X" vs "x").
				out.orderByItems[i].Expr = &IdentExpr{Parts: []string{id.Parts[0]}}
				continue
			} else if cnt > 1 {
				return nil, false
			}
		}
		ro, ok := rewrite(ob.Expr, true)
		if !ok {
			return nil, false
		}
		if out.distinct {
			// Cannot add hidden ORDER BY columns to SELECT DISTINCT.
			matched := false
			for _, si := range out.selectItems {
				if reflect.DeepEqual(si.Expr, ro) {
					matched = true
					break
				}
			}
			if !matched {
				return nil, false
			}
			out.orderByItems[i].Expr = ro
			continue
		}
		var hiddenAlias string
		for {
			cand := fmt.Sprintf("__sog_ob_%d", hiddenIdx)
			hiddenIdx++
			if !usedOutNames[cand] {
				hiddenAlias = cand
				usedOutNames[cand] = true
				break
			}
		}
		out.hiddenOrder = append(out.hiddenOrder, SelectItem{Expr: ro, Alias: hiddenAlias})
		out.orderByItems[i].Expr = &IdentExpr{Parts: []string{hiddenAlias}}
	}

	// Compile pre-group expressions against src schema.
	if out.filterExpr != nil {
		cf, err := compileMemExpr(out.filterExpr, src, params)
		if err != nil {
			return nil, false
		}
		out.compiledFilter = cf
	}
	out.compiledKeys = make([]*compiledMemExpr, len(out.groupKeyExprs))
	for i, ge := range out.groupKeyExprs {
		ck, err := compileMemExpr(ge, src, params)
		if err != nil {
			return nil, false
		}
		if !ck.slotOnly && exprHasMixedJSON(ge, src.isDecodedJSONIdent) {
			ck = compileMixedJSONNormalizedExpr(ge, src, params)
		}
		out.compiledKeys[i] = ck
	}
	out.compiledArgs = make([]*compiledMemExpr, len(out.aggs))
	for i, a := range out.aggs {
		if a.star {
			continue
		}
		ca, err := compileMemExpr(a.argExpr, src, params)
		if err != nil {
			return nil, false
		}
		if (a.op == "MIN" || a.op == "MAX") && exprHasMixedJSON(a.argExpr, src.isDecodedJSONIdent) {
			ca = compileMixedJSONNormalizedExpr(a.argExpr, src, params)
		}
		out.compiledArgs[i] = ca
	}

	// Build schema for synthetic post-group memTable (preserving JSON/JSONB,
	// doc-backed, populate, scalar type, and PG array provenance flags to match
	// execMemGroupBy in sql/subquery.go).
	out.grpTblCols = make([]string, 0, len(out.groupKeyAlias)+len(out.aggs))
	out.grpTblCols = append(out.grpTblCols, out.groupKeyAlias...)
	for _, a := range out.aggs {
		out.grpTblCols = append(out.grpTblCols, a.alias)
	}
	srcScope := src.exprTypeScope()
	grpSchema := newMemTable(out.grpTblCols)
	grpSchema.databaseName = src.databaseName
	grpSchema.catalogCtx = src.catalogCtx
	grpSchema.sessionLookup = src.sessionLookup
	srcIsPGArray := func(id *IdentExpr) bool {
		slot, subPath, ok := src.resolveIdent(id)
		return ok && subPath == "" && src.isPGArray(slot)
	}
	for i, ge := range out.groupKeyExprs {
		applyStreamExprColumnMeta(grpSchema, i, ge, out.compiledKeys[i], src)
	}
	for i, a := range out.aggs {
		t := InferExprType(a.fn, srcScope)
		if !t.IsJSONScalar() && !t.IsJSONArray() && t.Kind == SQLTypeUnknown && a.fn != nil && len(a.fn.Args) == 1 {
			if a.op == "MIN" || a.op == "MAX" {
				if shape := classifyJSONBBuildValShape(a.fn.Args[0], srcScope, src.lookupColumnType); shape.typ.IsJSONScalar() || shape.typ.IsJSONArray() {
					t = shape.typ
				}
			}
		}
		colIdx := len(out.groupKeyExprs) + i
		setMemScalarType(&grpSchema.scalarTypes, colIdx, sqlTypeToMemScalarString(t))
		if t.IsJSONScalar() {
			markAsPGArrayCol(&grpSchema.asJSONBCols, colIdx)
		}
		if (a.op == "MIN" || a.op == "MAX") && a.fn != nil && len(a.fn.Args) == 1 {
			if exprHasMixedJSON(a.fn.Args[0], src.isDecodedJSONIdent) {
				markAsPGArrayCol(&grpSchema.asJSONBCols, colIdx)
			} else if exprIsJSON(a.fn.Args[0], src.isDecodedJSONIdent) {
				markAsPGArrayCol(&grpSchema.decodedJSONCols, colIdx)
			}
		}
		if exprProducesPGArray(a.fn, srcIsPGArray) {
			markAsPGArrayCol(&grpSchema.asPGArrayCols, colIdx)
		}
	}
	out.grpTblSchema = grpSchema

	return &out, true
}

func (s *streamGroupStageSpec) outSchema() *memTable {
	out := newMemTable(s.outCols)
	out.databaseName = s.srcSchema.databaseName
	out.catalogCtx = s.srcSchema.catalogCtx
	out.sessionLookup = s.srcSchema.sessionLookup
	for i, si := range s.selectItems {
		var ce *compiledMemExpr
		if id, ok := si.Expr.(*IdentExpr); ok {
			if slot, subPath, found := s.grpTblSchema.resolveIdent(id); found && subPath == "" {
				ce = &compiledMemExpr{slotOnly: true, slotIdx: slot}
			}
		}
		applyStreamExprColumnMeta(out, i, si.Expr, ce, s.grpTblSchema)
	}
	if !s.hasExplicitCTECols && s.stmt != nil {
		out = normalizeDerivedMemTable(out, s.stmt)
	}
	return out
}

func isSupportedStreamAgg(fn *FuncExpr) bool {
	if fn == nil {
		return false
	}
	switch fn.Name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
		return true
	default:
		return false
	}
}

// ============================================================================
// Outer group accumulator (O(outer_groups) memory)
// ============================================================================

type streamGroupEntry struct {
	keys         []query.Value
	accs         []windowAggAcc
	distinctSets []map[uint64][]query.Value
}

type streamGroupAccumulator struct {
	spec    *streamGroupStageSpec
	budget  *memBudget
	maxMem  int64
	curMem  int64
	buckets map[uint64][]*streamGroupEntry
	groups  []*streamGroupEntry
	keyBuf  []query.Value
}

func newStreamGroupAccumulator(spec *streamGroupStageSpec, budget *memBudget, maxMem int64) *streamGroupAccumulator {
	return &streamGroupAccumulator{
		spec:    spec,
		budget:  budget,
		maxMem:  maxMem,
		buckets: make(map[uint64][]*streamGroupEntry),
		keyBuf:  make([]query.Value, len(spec.compiledKeys)),
	}
}

func (a *streamGroupAccumulator) charge(delta int64) error {
	if delta <= 0 {
		return nil
	}
	if a.maxMem > 0 && a.curMem+delta > a.maxMem {
		return query.ErrMemoryLimitExceeded
	}
	if a.budget != nil {
		if err := a.budget.addBytes(delta); err != nil {
			return err
		}
	}
	a.curMem += delta
	return nil
}

func (a *streamGroupAccumulator) newEntry(keys []query.Value) (*streamGroupEntry, error) {
	base := int64(unsafe.Sizeof(streamGroupEntry{})) +
		int64(len(a.spec.aggs))*int64(unsafe.Sizeof(windowAggAcc{})) +
		32
	for _, k := range keys {
		base += estimateValueBytes(k)
	}
	if a.spec.hasDistinct {
		base += int64(len(a.spec.aggs)) * 64
	}
	if err := a.charge(base); err != nil {
		return nil, err
	}
	accs := make([]windowAggAcc, len(a.spec.aggs))
	var dSets []map[uint64][]query.Value
	for i, ag := range a.spec.aggs {
		accs[i] = windowAggAcc{op: ag.op, star: ag.star}
		if ag.distinct {
			if dSets == nil {
				dSets = make([]map[uint64][]query.Value, len(a.spec.aggs))
			}
			dSets[i] = make(map[uint64][]query.Value)
		}
	}
	return &streamGroupEntry{
		keys:         keys,
		accs:         accs,
		distinctSets: dSets,
	}, nil
}

func (a *streamGroupAccumulator) add(row []query.Value) error {
	if a.spec.compiledFilter != nil {
		ok, err := a.spec.compiledFilter.evalBool(row)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
	for i, ck := range a.spec.compiledKeys {
		v, err := ck.eval(row)
		if err != nil {
			return err
		}
		a.keyBuf[i] = v
	}
	var e *streamGroupEntry
	if len(a.spec.compiledKeys) == 0 {
		if len(a.groups) == 0 {
			var err error
			e, err = a.newEntry(nil)
			if err != nil {
				return err
			}
			a.groups = append(a.groups, e)
		} else {
			e = a.groups[0]
		}
	} else {
		h := query.HashValueTuple(a.keyBuf)
		for _, cand := range a.buckets[h] {
			if valueTuplesEqual(cand.keys, a.keyBuf) {
				e = cand
				break
			}
		}
		if e == nil {
			kCopy := make([]query.Value, len(a.keyBuf))
			for i := range a.keyBuf {
				kCopy[i] = query.CloneValueOwned(a.keyBuf[i])
			}
			var err error
			e, err = a.newEntry(kCopy)
			if err != nil {
				return err
			}
			a.groups = append(a.groups, e)
			a.buckets[h] = append(a.buckets[h], e)
		}
	}
	for i, ag := range a.spec.aggs {
		if ag.star {
			e.accs[i].count++
			continue
		}
		v, err := a.spec.compiledArgs[i].eval(row)
		if err != nil {
			return err
		}
		if v.IsNullOrMissing() {
			continue
		}
		if ag.distinct {
			ds := e.distinctSets[i]
			vh := query.HashValue(v)
			dup := false
			for _, prev := range ds[vh] {
				if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			vc := query.CloneValueOwned(v)
			inc := estimateValueBytes(vc)
			if len(ds[vh]) == 0 {
				inc += 32
			}
			if err := a.charge(inc); err != nil {
				return err
			}
			ds[vh] = append(ds[vh], vc)
		}
		if err := addWindowAggOwned(&e.accs[i], v, a.charge); err != nil {
			return err
		}
	}
	return nil
}

func (a *streamGroupAccumulator) buildGroupMemTable() (*memTable, error) {
	// Empty input with empty GROUP BY (global aggregate) emits 1 row (e.g. q015 branch 2).
	if len(a.groups) == 0 && len(a.spec.compiledKeys) == 0 {
		e, err := a.newEntry(nil)
		if err != nil {
			return nil, err
		}
		a.groups = append(a.groups, e)
	}
	tbl := newMemTable(a.spec.grpTblCols)
	tbl.inheritColumnMetadata(a.spec.grpTblSchema)
	tbl.databaseName = a.spec.grpTblSchema.databaseName
	tbl.catalogCtx = a.spec.grpTblSchema.catalogCtx
	tbl.sessionLookup = a.spec.grpTblSchema.sessionLookup
	tbl.rows = make([][]query.Value, len(a.groups))
	nKeys := len(a.spec.compiledKeys)
	for gi, g := range a.groups {
		row := make([]query.Value, nKeys+len(a.spec.aggs))
		copy(row, g.keys)
		for i := range a.spec.aggs {
			row[nKeys+i] = g.accs[i].result()
		}
		tbl.rows[gi] = row
	}
	return tbl, nil
}

func (a *streamGroupAccumulator) finalize(ec *extendedExecCtx) (*memTable, error) {
	grpTbl, err := a.buildGroupMemTable()
	if err != nil {
		return nil, err
	}
	selectList := a.spec.selectItems
	if len(a.spec.hiddenOrder) > 0 {
		selectList = make([]SelectItem, 0, len(a.spec.selectItems)+len(a.spec.hiddenOrder))
		selectList = append(selectList, a.spec.selectItems...)
		selectList = append(selectList, a.spec.hiddenOrder...)
	}
	prev, hadPrev := ec.ctes[streamOuterSynthCTEName]
	if ec.ctes == nil {
		ec.ctes = make(map[string]*memTable, 1)
	}
	ec.ctes[streamOuterSynthCTEName] = grpTbl
	defer func() {
		if hadPrev {
			ec.ctes[streamOuterSynthCTEName] = prev
		} else {
			delete(ec.ctes, streamOuterSynthCTEName)
		}
	}()
	res, err := ec.evalSelect(&SelectStmt{
		From:        TableRef{Name: streamOuterSynthCTEName},
		Select:      selectList,
		Having:      nil,
		Where:       a.spec.havingRewrit,
		Distinct:    a.spec.distinct,
		OrderBy:     a.spec.orderByItems,
		Limit:       a.spec.limitExpr,
		Offset:      a.spec.offsetExpr,
		HasExtended: true,
	}, nil)
	if err != nil {
		return nil, err
	}
	if len(a.spec.hiddenOrder) > 0 {
		want := len(a.spec.selectItems)
		trimmed := newMemTable(a.spec.outCols)
		trimmed.databaseName = res.databaseName
		trimmed.populateCols = res.populateCols
		if len(res.asJSONBCols) > want {
			trimmed.asJSONBCols = append([]bool(nil), res.asJSONBCols[:want]...)
		} else {
			trimmed.asJSONBCols = append([]bool(nil), res.asJSONBCols...)
		}
		if len(res.decodedJSONCols) > want {
			trimmed.decodedJSONCols = append([]bool(nil), res.decodedJSONCols[:want]...)
		} else {
			trimmed.decodedJSONCols = append([]bool(nil), res.decodedJSONCols...)
		}
		if len(res.scalarTypes) > want {
			trimmed.scalarTypes = append([]string(nil), res.scalarTypes[:want]...)
		} else {
			trimmed.scalarTypes = append([]string(nil), res.scalarTypes...)
		}
		if len(res.asPGArrayCols) > 0 {
			if len(res.asPGArrayCols) > want {
				trimmed.asPGArrayCols = append([]bool(nil), res.asPGArrayCols[:want]...)
			} else {
				trimmed.asPGArrayCols = append([]bool(nil), res.asPGArrayCols...)
			}
		}
		trimmed.rows = make([][]query.Value, len(res.rows))
		for i, r := range res.rows {
			if len(r) > want {
				trimmed.rows[i] = r[:want]
			} else {
				trimmed.rows[i] = r
			}
		}
		return trimmed, nil
	}
	return res, nil
}

// ============================================================================
// Stage 2 (e.g. q039 `c`) streaming aggregator with queryspill.Store spillover
// ============================================================================

type streamStage2Entry struct {
	keys []query.Value
	accs []windowAggAcc
}

type typedInt64AggOp uint8

const (
	typedAggCountStar typedInt64AggOp = iota + 1
	typedAggCount
	typedAggSum
	typedAggAvg
	typedAggMin
	typedAggMax
)

type typedInt64AggState struct {
	count int64
	val   int64
}

func (st *typedInt64AggState) add(op typedInt64AggOp, v int64) (overflow bool) {
	switch op {
	case typedAggCountStar, typedAggCount:
		st.count++
	case typedAggSum, typedAggAvg:
		sum := st.val + v
		if (v > 0 && st.val > math.MaxInt64-v) || (v < 0 && st.val < math.MinInt64-v) {
			return true
		}
		st.val = sum
		st.count++
	case typedAggMin:
		if st.count == 0 || v < st.val {
			st.val = v
		}
		st.count++
	case typedAggMax:
		if st.count == 0 || v > st.val {
			st.val = v
		}
		st.count++
	}
	return false
}

func (st *typedInt64AggState) merge(op typedInt64AggOp, src typedInt64AggState) (overflow bool) {
	if src.count == 0 {
		return false
	}
	switch op {
	case typedAggCountStar, typedAggCount:
		st.count += src.count
	case typedAggSum, typedAggAvg:
		sum := st.val + src.val
		if (src.val > 0 && st.val > math.MaxInt64-src.val) || (src.val < 0 && st.val < math.MinInt64-src.val) {
			return true
		}
		st.val = sum
		st.count += src.count
	case typedAggMin:
		if st.count == 0 || src.val < st.val {
			st.val = src.val
		}
		st.count += src.count
	case typedAggMax:
		if st.count == 0 || src.val > st.val {
			st.val = src.val
		}
		st.count += src.count
	}
	return false
}

func (st typedInt64AggState) result(op typedInt64AggOp) query.Value {
	switch op {
	case typedAggCountStar, typedAggCount:
		return query.Int64Value(st.count)
	case typedAggSum:
		if st.count == 0 {
			return query.NullValue()
		}
		return query.Int64Value(st.val)
	case typedAggAvg:
		if st.count == 0 {
			return query.NullValue()
		}
		return query.Float64Value(float64(st.val) / float64(st.count))
	case typedAggMin, typedAggMax:
		if st.count == 0 {
			return query.NullValue()
		}
		return query.Int64Value(st.val)
	}
	return query.NullValue()
}

func typedInt64Hash(k int64) uint64 {
	x := uint64(k)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func isInt64ScalarTypeName(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "int", "integer", "bigint", "smallint", "tinyint", "int2", "int4", "int8", "int16", "int32", "int64", "serial", "bigserial", "smallserial":
		return true
	}
	return false
}

func isEligibleTypedInt64ScalarType(s string) bool {
	if strings.TrimSpace(s) == "" {
		return true
	}
	return isInt64ScalarTypeName(s)
}

func canUseTypedInt64Stage2(spec *streamGroupStageSpec) (keySlot int, ops []typedInt64AggOp, argSlots []int, ok bool) {
	if spec == nil || spec.hasDistinct || spec.compiledFilter != nil {
		return 0, nil, nil, false
	}
	if len(spec.compiledKeys) != 1 || !spec.compiledKeys[0].slotOnly {
		return 0, nil, nil, false
	}
	if len(spec.aggs) == 0 || len(spec.aggs) > 8 {
		return 0, nil, nil, false
	}
	ks := spec.compiledKeys[0].slotIdx
	if spec.srcSchema == nil || ks < 0 || ks >= len(spec.srcSchema.columns) {
		return 0, nil, nil, false
	}
	if spec.srcSchema.isJSONB(ks) || spec.srcSchema.isDecodedJSON(ks) || spec.srcSchema.isPGArray(ks) {
		return 0, nil, nil, false
	}
	if ks < len(spec.srcSchema.scalarTypes) && !isEligibleTypedInt64ScalarType(spec.srcSchema.scalarTypes[ks]) {
		return 0, nil, nil, false
	}
	ops = make([]typedInt64AggOp, len(spec.aggs))
	argSlots = make([]int, len(spec.aggs))
	for i, ag := range spec.aggs {
		if ag.star {
			ops[i] = typedAggCountStar
			argSlots[i] = -1
			continue
		}
		if i >= len(spec.compiledArgs) || spec.compiledArgs[i] == nil || !spec.compiledArgs[i].slotOnly {
			return 0, nil, nil, false
		}
		as := spec.compiledArgs[i].slotIdx
		if as < 0 || as >= len(spec.srcSchema.columns) {
			return 0, nil, nil, false
		}
		if spec.srcSchema.isJSONB(as) || spec.srcSchema.isDecodedJSON(as) || spec.srcSchema.isPGArray(as) {
			return 0, nil, nil, false
		}
		if as < len(spec.srcSchema.scalarTypes) && !isEligibleTypedInt64ScalarType(spec.srcSchema.scalarTypes[as]) {
			return 0, nil, nil, false
		}
		argSlots[i] = as
		switch ag.op {
		case "COUNT":
			ops[i] = typedAggCount
		case "SUM":
			ops[i] = typedAggSum
		case "AVG":
			ops[i] = typedAggAvg
		case "MIN":
			ops[i] = typedAggMin
		case "MAX":
			ops[i] = typedAggMax
		default:
			return 0, nil, nil, false
		}
	}
	return ks, ops, argSlots, true
}

func appendTypedRawRecord(dst []byte, key int64, ops []typedInt64AggOp, argSlots []int, row []query.Value) []byte {
	dst = append(dst, streamOuterSpillRecTypedRaw)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], uint64(key))
	dst = append(dst, tmp[:]...)
	var nullMask byte
	for i, op := range ops {
		if op == typedAggCountStar {
			continue
		}
		if row[argSlots[i]].IsNullOrMissing() {
			nullMask |= 1 << uint(i)
		}
	}
	dst = append(dst, nullMask)
	for i, op := range ops {
		if op == typedAggCountStar || (nullMask&(1<<uint(i))) != 0 {
			continue
		}
		binary.LittleEndian.PutUint64(tmp[:], uint64(row[argSlots[i]].I64))
		dst = append(dst, tmp[:]...)
	}
	return dst
}

func appendTypedPartialRecord(dst []byte, key int64, aggs []typedInt64AggState) []byte {
	dst = append(dst, streamOuterSpillRecTypedPart)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], uint64(key))
	dst = append(dst, tmp[:]...)
	for _, st := range aggs {
		binary.LittleEndian.PutUint64(tmp[:], uint64(st.count))
		dst = append(dst, tmp[:]...)
		binary.LittleEndian.PutUint64(tmp[:], uint64(st.val))
		dst = append(dst, tmp[:]...)
	}
	return dst
}

type streamStage2Aggregator struct {
	ctx          context.Context
	spec         *streamGroupStageSpec
	budget       int64
	sharedBudget *memBudget
	sharedCharge int64
	emit         func([]query.Value) error
	emitGroup    func([]query.Value) error
	emitGrpRow   []query.Value
	emitOutRow   []query.Value
	havingExpr   *compiledMemExpr
	projExprs    []*compiledMemExpr

	inMem        bool
	curMem       int64
	buckets      map[uint64][]*streamStage2Entry
	groups       []*streamStage2Entry
	keyBuf       []query.Value
	argBuf       []query.Value
	spillScratch []byte
	spill        *queryspill.Store
	numParts     int
	chunkCap     int
	spillCur     atomic.Int64
	spillPk      atomic.Int64
	partBufs     [][]byte
	partRecs     []int
	partMem      int64

	// Typed zero-alloc single-int64-key fast path (CB1B-15 #2581).
	typedActive   bool
	typedKeySlot  int
	typedOps      []typedInt64AggOp
	typedArgSlots []int
	typedIdx      map[int64]int32
	typedKeys     []int64
	typedAggs     []typedInt64AggState
}

func newStreamStage2Aggregator(
	ctx context.Context,
	spec *streamGroupStageSpec,
	params []ParamValue,
	budget int64,
	sharedBudget *memBudget,
	emit func([]query.Value) error,
) (*streamStage2Aggregator, bool) {
	var having *compiledMemExpr
	if spec.havingRewrit != nil {
		ch, err := compileMemExpr(spec.havingRewrit, spec.grpTblSchema, params)
		if err != nil {
			return nil, false
		}
		having = ch
	}
	proj := make([]*compiledMemExpr, len(spec.selectItems))
	for i, si := range spec.selectItems {
		var cp *compiledMemExpr
		var err error
		if exprHasMixedJSON(si.Expr, spec.grpTblSchema.isDecodedJSONIdent) {
			cp = compileMixedJSONNormalizedExpr(si.Expr, spec.grpTblSchema, params)
		} else {
			cp, err = compileMemExpr(si.Expr, spec.grpTblSchema, params)
			if err != nil {
				return nil, false
			}
		}
		proj[i] = cp
	}
	numParts := 16
	if budget > 0 && budget < 1<<20 {
		numParts = 8
	}
	chunkCap := computeStreamOuterSpillChunkCap(budget, numParts)
	ks, tOps, tArgSlots, tOK := canUseTypedInt64Stage2(spec)
	agg := &streamStage2Aggregator{
		ctx:           ctx,
		spec:          spec,
		budget:        budget,
		sharedBudget:  sharedBudget,
		emit:          emit,
		havingExpr:    having,
		projExprs:     proj,
		inMem:         true,
		buckets:       make(map[uint64][]*streamStage2Entry),
		keyBuf:        make([]query.Value, len(spec.compiledKeys)),
		argBuf:        make([]query.Value, len(spec.aggs)),
		numParts:      numParts,
		chunkCap:      chunkCap,
		typedActive:   tOK,
		typedKeySlot:  ks,
		typedOps:      tOps,
		typedArgSlots: tArgSlots,
	}
	if tOK {
		agg.typedIdx = make(map[int64]int32)
		streamOuterTypedInt64Hits.Add(1)
	}
	return agg, true
}

func (s *streamStage2Aggregator) canFitMem(curMem, delta int64) bool {
	if delta <= 0 {
		return true
	}
	if s.budget > 0 && curMem+delta > s.budget {
		return false
	}
	if s.sharedBudget != nil && s.sharedBudget.limit > 0 && s.sharedBudget.used+delta > s.sharedBudget.limit {
		return false
	}
	return true
}

func (s *streamStage2Aggregator) chargeShared(delta int64) {
	if delta == 0 || s.sharedBudget == nil || s.sharedBudget.limit <= 0 {
		return
	}
	s.sharedBudget.used += delta
	s.sharedCharge += delta
}

func (s *streamStage2Aggregator) releaseShared(delta int64) {
	if delta <= 0 || s.sharedBudget == nil || s.sharedBudget.limit <= 0 {
		return
	}
	if delta > s.sharedCharge {
		delta = s.sharedCharge
	}
	s.sharedBudget.used -= delta
	s.sharedCharge -= delta
}

func (s *streamStage2Aggregator) close() {
	if s.partMem > 0 {
		s.spillCur.Add(-s.partMem)
		s.releaseShared(s.partMem)
		s.partMem = 0
	}
	if s.curMem > 0 {
		s.releaseShared(s.curMem)
		s.curMem = 0
	}
	if s.sharedCharge > 0 {
		s.releaseShared(s.sharedCharge)
	}
	if s.spill != nil {
		s.spill.Close()
		s.spill = nil
	}
}

func mixStage2Hash(h uint64, depth int) uint64 {
	x := h ^ (uint64(depth+1) * 0x9e3779b97f4a7c15)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (s *streamStage2Aggregator) entryBaseBytes(keys []query.Value) int64 {
	b := int64(unsafe.Sizeof(streamStage2Entry{})) +
		int64(len(s.spec.aggs))*int64(unsafe.Sizeof(windowAggAcc{})) + 32
	for _, k := range keys {
		b += estimateValueBytes(k)
	}
	return b
}

func (s *streamStage2Aggregator) typedEntryBytes() int64 {
	return 24 + int64(len(s.typedOps))*int64(unsafe.Sizeof(typedInt64AggState{}))
}

func (s *streamStage2Aggregator) promoteTypedToGenericLocked() {
	if !s.typedActive {
		return
	}
	nAggs := len(s.typedOps)
	if len(s.typedKeys) > 0 {
		s.buckets = make(map[uint64][]*streamStage2Entry, len(s.typedKeys))
		s.groups = make([]*streamStage2Entry, 0, len(s.typedKeys))
		oldMem := s.curMem
		var newMem int64
		for gi, k := range s.typedKeys {
			base := gi * nAggs
			accs := make([]windowAggAcc, nAggs)
			for i, ag := range s.spec.aggs {
				st := s.typedAggs[base+i]
				accs[i] = windowAggAcc{op: ag.op, star: ag.star, count: st.count}
				if ag.op == "SUM" || ag.op == "AVG" {
					accs[i].sumInt = st.val
				} else if ag.op == "MIN" && st.count > 0 {
					accs[i].hasMin = true
					accs[i].minVal = query.Int64Value(st.val)
				} else if ag.op == "MAX" && st.count > 0 {
					accs[i].hasMax = true
					accs[i].maxVal = query.Int64Value(st.val)
				}
			}
			kv := []query.Value{query.Int64Value(k)}
			e := &streamStage2Entry{keys: kv, accs: accs}
			s.groups = append(s.groups, e)
			h := query.HashValueTuple(kv)
			s.buckets[h] = append(s.buckets[h], e)
			newMem += s.entryBaseBytes(kv)
		}
		if d := newMem - oldMem; d > 0 {
			s.chargeShared(d)
		} else if d < 0 {
			s.releaseShared(-d)
		}
		s.curMem = newMem
	}
	s.typedIdx = nil
	s.typedKeys = nil
	s.typedAggs = nil
	s.typedActive = false
}

func (s *streamStage2Aggregator) spillToDiskLocked() error {
	store := queryspill.New(
		s.numParts,
		s.budget,
		&s.spillCur,
		&s.spillPk,
		"",
		queryspill.WithTempDirPrefix("treedb-sog-stage2-*"),
		queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
	)
	s.spill = store
	s.partBufs = make([][]byte, s.numParts)
	s.partRecs = make([]int, s.numParts)
	streamOuterStage2SpillEvents.Add(1)

	if s.typedActive {
		nAggs := len(s.typedOps)
		for gi, k := range s.typedKeys {
			p := int(mixStage2Hash(typedInt64Hash(k), 0) % uint64(s.numParts))
			s.spillScratch = appendTypedPartialRecord(s.spillScratch[:0], k, s.typedAggs[gi*nAggs:(gi+1)*nAggs])
			if err := s.appendSpillRecord(p, s.spillScratch); err != nil {
				return err
			}
		}
		s.inMem = false
		s.typedIdx = nil
		s.typedKeys = nil
		s.typedAggs = nil
		if s.curMem > 0 {
			s.releaseShared(s.curMem)
			s.curMem = 0
		}
		return nil
	}

	// Flush existing partial states (tag=1).
	for _, g := range s.groups {
		h := query.HashValueTuple(g.keys)
		p := int(mixStage2Hash(h, 0) % uint64(s.numParts))
		var err error
		s.spillScratch, err = appendStage2PartialRecord(s.spillScratch[:0], g.keys, g.accs)
		if err != nil {
			return err
		}
		if err := s.appendSpillRecord(p, s.spillScratch); err != nil {
			return err
		}
	}
	s.inMem = false
	s.groups = nil
	s.buckets = nil
	if s.curMem > 0 {
		s.releaseShared(s.curMem)
		s.curMem = 0
	}
	return nil
}

func (s *streamStage2Aggregator) chargeSpillBuf(delta int64) {
	if delta == 0 {
		return
	}
	nv := s.spillCur.Add(delta)
	for {
		pk := s.spillPk.Load()
		if nv <= pk || s.spillPk.CompareAndSwap(pk, nv) {
			break
		}
	}
	if delta > 0 {
		s.chargeShared(delta)
	} else {
		s.releaseShared(-delta)
	}
}

func (s *streamStage2Aggregator) appendSpillRecord(p int, rec []byte) error {
	if len(s.partBufs[p]) > 0 && len(s.partBufs[p])+len(rec) > s.chunkCap {
		if err := s.spill.AppendChunk(p, s.partBufs[p], s.partRecs[p]); err != nil {
			return err
		}
		streamOuterStage2SpillChunks.Add(1)
		s.partBufs[p] = s.partBufs[p][:0]
		s.partRecs[p] = 0
	}
	if len(rec) > s.chunkCap {
		if err := s.spill.AppendChunk(p, rec, 1); err != nil {
			return err
		}
		streamOuterStage2SpillChunks.Add(1)
		return nil
	}
	prevCap := int64(cap(s.partBufs[p]))
	s.partBufs[p] = append(s.partBufs[p], rec...)
	if d := int64(cap(s.partBufs[p])) - prevCap; d != 0 {
		s.partMem += d
		s.chargeSpillBuf(d)
	}
	s.partRecs[p]++
	return nil
}

func canonicalTypedKeyPart(kv query.Value, depth, numParts int) int {
	if kv.IsNullOrMissing() {
		return 0
	}
	switch kv.Kind {
	case query.KindInt64, query.KindDateTime:
		return int(mixStage2Hash(typedInt64Hash(kv.I64), depth) % uint64(numParts))
	case query.KindUint64:
		if kv.U64 <= math.MaxInt64 {
			return int(mixStage2Hash(typedInt64Hash(int64(kv.U64)), depth) % uint64(numParts))
		}
	case query.KindFloat64:
		f := kv.F64
		if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) &&
			f >= float64(math.MinInt64) && f < 9223372036854775808.0 {
			return int(mixStage2Hash(typedInt64Hash(int64(f)), depth) % uint64(numParts))
		}
	}
	return int(mixStage2Hash(query.HashValue(kv), depth) % uint64(numParts))
}

func (s *streamStage2Aggregator) promoteOrSpillLocked(row []query.Value) (bool, error) {
	if len(s.typedKeys) > 0 {
		// Use the exact same estimate as promoteTypedToGenericLocked (entryBaseBytes).
		singleEntryBytes := s.entryBaseBytes([]query.Value{query.Int64Value(0)})
		expanded := int64(len(s.typedKeys)) * singleEntryBytes
		extra := expanded - s.curMem
		if extra > 0 && !s.canFitMem(s.curMem, extra) {
			if s.budget > 0 {
				if err := s.spillToDiskLocked(); err != nil {
					return true, err
				}
				return s.addTypedInt64(row)
			}
			return true, query.ErrMemoryLimitExceeded
		}
	}
	s.promoteTypedToGenericLocked()
	return false, nil
}

func (s *streamStage2Aggregator) addTypedInt64(row []query.Value) (bool, error) {
	kv := row[s.typedKeySlot]
	if kv.Kind != query.KindInt64 || kv.IsMicroTimestamp() {
		if s.inMem {
			return s.promoteOrSpillLocked(row)
		}
		// Route equivalent numeric keys (e.g. Float64(1), Uint64(1)) to the
		// exact same partition as Int64(1); preserve MicroTimestamp tags via tag=0.
		s.keyBuf[0] = kv
		for i, ag := range s.spec.aggs {
			if ag.star {
				s.argBuf[i] = query.NullValue()
			} else {
				s.argBuf[i] = row[s.typedArgSlots[i]]
			}
		}
		p := canonicalTypedKeyPart(kv, 0, s.numParts)
		var err error
		s.spillScratch, err = appendStage2RawRecord(s.spillScratch[:0], s.keyBuf, s.argBuf)
		if err != nil {
			return true, err
		}
		return true, s.appendSpillRecord(p, s.spillScratch)
	}
	key := kv.I64
	nAggs := len(s.typedOps)
	for i, op := range s.typedOps {
		if op == typedAggCountStar {
			continue
		}
		av := row[s.typedArgSlots[i]]
		if !av.IsNullOrMissing() && (av.Kind != query.KindInt64 || av.IsMicroTimestamp()) {
			if s.inMem {
				return s.promoteOrSpillLocked(row)
			}
			// Route generic tag=0 fallback record to the SAME typedInt64Hash partition.
			s.keyBuf[0] = kv
			for j, ag := range s.spec.aggs {
				if ag.star {
					s.argBuf[j] = query.NullValue()
				} else {
					s.argBuf[j] = row[s.typedArgSlots[j]]
				}
			}
			p := int(mixStage2Hash(typedInt64Hash(key), 0) % uint64(s.numParts))
			var err error
			s.spillScratch, err = appendStage2RawRecord(s.spillScratch[:0], s.keyBuf, s.argBuf)
			if err != nil {
				return true, err
			}
			return true, s.appendSpillRecord(p, s.spillScratch)
		}
	}

	if !s.inMem {
		p := int(mixStage2Hash(typedInt64Hash(key), 0) % uint64(s.numParts))
		s.spillScratch = appendTypedRawRecord(s.spillScratch[:0], key, s.typedOps, s.typedArgSlots, row)
		return true, s.appendSpillRecord(p, s.spillScratch)
	}

	gi, exists := s.typedIdx[key]
	if !exists {
		need := s.typedEntryBytes()
		if !s.canFitMem(s.curMem, need) {
			if s.budget > 0 && len(s.typedKeys) > 0 {
				if err := s.spillToDiskLocked(); err != nil {
					return true, err
				}
				p := int(mixStage2Hash(typedInt64Hash(key), 0) % uint64(s.numParts))
				s.spillScratch = appendTypedRawRecord(s.spillScratch[:0], key, s.typedOps, s.typedArgSlots, row)
				return true, s.appendSpillRecord(p, s.spillScratch)
			}
			return true, query.ErrMemoryLimitExceeded
		}
		gi = int32(len(s.typedKeys))
		s.typedIdx[key] = gi
		s.typedKeys = append(s.typedKeys, key)
		for i := 0; i < nAggs; i++ {
			s.typedAggs = append(s.typedAggs, typedInt64AggState{})
		}
		s.curMem += need
		s.chargeShared(need)
	}
	base := int(gi) * nAggs
	// Pre-check int64 SUM/AVG overflow BEFORE mutating any typed agg so
	// promoting or spilling to the generic big.Int path never double-applies earlier aggs.
	for i, op := range s.typedOps {
		if op != typedAggSum && op != typedAggAvg {
			continue
		}
		av := row[s.typedArgSlots[i]]
		if av.IsNullOrMissing() {
			continue
		}
		cur := s.typedAggs[base+i].val
		v := av.I64
		if (v > 0 && cur > math.MaxInt64-v) || (v < 0 && cur < math.MinInt64-v) {
			return s.promoteOrSpillLocked(row)
		}
	}
	for i, op := range s.typedOps {
		if op == typedAggCountStar {
			s.typedAggs[base+i].count++
			continue
		}
		av := row[s.typedArgSlots[i]]
		if av.IsNullOrMissing() {
			continue
		}
		_ = s.typedAggs[base+i].add(op, av.I64)
	}
	return true, nil
}

func (s *streamStage2Aggregator) add(row []query.Value) error {
	if s.typedActive {
		if handled, err := s.addTypedInt64(row); handled || err != nil {
			return err
		}
	}
	if s.spec.compiledFilter != nil {
		ok, err := s.spec.compiledFilter.evalBool(row)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
	for i, ck := range s.spec.compiledKeys {
		v, err := ck.eval(row)
		if err != nil {
			return err
		}
		s.keyBuf[i] = v
	}
	for i, ag := range s.spec.aggs {
		if ag.star {
			s.argBuf[i] = query.NullValue()
			continue
		}
		v, err := s.spec.compiledArgs[i].eval(row)
		if err != nil {
			return err
		}
		s.argBuf[i] = v
	}

	if s.inMem {
		h := query.HashValueTuple(s.keyBuf)
		var e *streamStage2Entry
		if len(s.keyBuf) == 0 {
			if len(s.groups) > 0 {
				e = s.groups[0]
			}
		} else {
			for _, cand := range s.buckets[h] {
				if valueTuplesEqual(cand.keys, s.keyBuf) {
					e = cand
					break
				}
			}
		}
		if e == nil {
			need := s.entryBaseBytes(s.keyBuf)
			if !s.canFitMem(s.curMem, need) {
				if s.budget > 0 && len(s.groups) > 0 {
					if err := s.spillToDiskLocked(); err != nil {
						return err
					}
					return s.spillRawCurrent()
				}
				return query.ErrMemoryLimitExceeded
			}
			kCopy := make([]query.Value, len(s.keyBuf))
			for i := range s.keyBuf {
				kCopy[i] = query.CloneValueOwned(s.keyBuf[i])
			}
			accs := make([]windowAggAcc, len(s.spec.aggs))
			for i, ag := range s.spec.aggs {
				accs[i] = windowAggAcc{op: ag.op, star: ag.star}
			}
			e = &streamStage2Entry{keys: kCopy, accs: accs}
			s.curMem += need
			s.chargeShared(need)
			s.groups = append(s.groups, e)
			if len(s.keyBuf) > 0 {
				s.buckets[h] = append(s.buckets[h], e)
			}
		}
		// Pre-check positive MIN/MAX state growth BEFORE mutating e.accs so
		// spilling never double-applies the current input row.
		var growth int64
		for i, ag := range s.spec.aggs {
			if !ag.star {
				growth += windowAggGrowthDelta(&e.accs[i], s.argBuf[i])
			}
		}
		if growth > 0 && !s.canFitMem(s.curMem, growth) {
			if len(s.groups) > 1 && s.budget > 0 {
				if err := s.spillToDiskLocked(); err != nil {
					return err
				}
				return s.spillRawCurrent()
			}
			return query.ErrMemoryLimitExceeded
		}
		for i, ag := range s.spec.aggs {
			if ag.star {
				e.accs[i].count++
			} else {
				if err := addWindowAggOwned(&e.accs[i], s.argBuf[i], func(delta int64) error {
					if delta > 0 {
						s.curMem += delta
						s.chargeShared(delta)
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return s.spillRawCurrent()
}

func (s *streamStage2Aggregator) spillRawCurrent() error {
	h := query.HashValueTuple(s.keyBuf)
	p := int(mixStage2Hash(h, 0) % uint64(s.numParts))
	var err error
	s.spillScratch, err = appendStage2RawRecord(s.spillScratch[:0], s.keyBuf, s.argBuf)
	if err != nil {
		return err
	}
	return s.appendSpillRecord(p, s.spillScratch)
}

func (s *streamStage2Aggregator) emitTypedEntry(key int64, aggs []typedInt64AggState) error {
	nAggs := len(s.typedOps)
	if len(s.emitGrpRow) != 1+nAggs {
		s.emitGrpRow = make([]query.Value, 1+nAggs)
	}
	grpRow := s.emitGrpRow
	grpRow[0] = query.Int64Value(key)
	for i, op := range s.typedOps {
		grpRow[1+i] = aggs[i].result(op)
	}
	if s.havingExpr != nil {
		ok, err := s.havingExpr.evalBool(grpRow)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
	if s.emitGroup != nil {
		return s.emitGroup(grpRow)
	}
	if len(s.emitOutRow) != len(s.projExprs) {
		s.emitOutRow = make([]query.Value, len(s.projExprs))
	}
	outRow := s.emitOutRow
	for i, pe := range s.projExprs {
		v, err := pe.eval(grpRow)
		if err != nil {
			return err
		}
		outRow[i] = v
	}
	return s.emit(outRow)
}

func (s *streamStage2Aggregator) emitEntry(g *streamStage2Entry) error {
	nKeys := len(s.spec.compiledKeys)
	if len(s.emitGrpRow) != nKeys+len(s.spec.aggs) {
		s.emitGrpRow = make([]query.Value, nKeys+len(s.spec.aggs))
	}
	grpRow := s.emitGrpRow
	copy(grpRow, g.keys)
	for i := range s.spec.aggs {
		grpRow[nKeys+i] = g.accs[i].result()
	}
	if s.havingExpr != nil {
		ok, err := s.havingExpr.evalBool(grpRow)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
	if s.emitGroup != nil {
		return s.emitGroup(grpRow)
	}
	if len(s.emitOutRow) != len(s.projExprs) {
		s.emitOutRow = make([]query.Value, len(s.projExprs))
	}
	outRow := s.emitOutRow
	for i, pe := range s.projExprs {
		v, err := pe.eval(grpRow)
		if err != nil {
			return err
		}
		outRow[i] = v
	}
	return s.emit(outRow)
}

func newSpillableTerminalBranch(
	ec *extendedExecCtx,
	bc *streamGroupStageSpec,
	termBudget int64,
) (*streamStage2Aggregator, func() (*memTable, error), bool) {
	agg, ok := newStreamStage2Aggregator(ec.ctx, bc, ec.params, termBudget, ec.budget, nil)
	if !ok {
		return nil, nil, false
	}

	// Build selectList = selectItems + hiddenOrder (matching streamGroupAccumulator.finalize).
	selectList := bc.selectItems
	if len(bc.hiddenOrder) > 0 {
		selectList = make([]SelectItem, 0, len(bc.selectItems)+len(bc.hiddenOrder))
		selectList = append(selectList, bc.selectItems...)
		selectList = append(selectList, bc.hiddenOrder...)
	}

	// Check whether we can do bounded Top-K batch reduction during replay (e.g. q010 LIMIT 20).
	// Evaluate ONLY ORDER BY keys during ranking so non-sort projections (including
	// fallible expressions on rows excluded by LIMIT/OFFSET and mixed-JSON normalization)
	// run strictly once in finalize() via ec.evalSelect.
	hasTopK := false
	keepK := 0
	var sortCEs []*compiledMemExpr
	if !bc.distinct && len(bc.orderByItems) > 0 && bc.limitExpr != nil {
		limV, limErr := evalStaticParamExpr(bc.limitExpr, ec.params)
		off := int64(0)
		offOK := true
		if bc.offsetExpr != nil {
			ov, oErr := evalStaticParamExpr(bc.offsetExpr, ec.params)
			if oErr != nil || ov.Kind != query.KindInt64 || ov.I64 < 0 {
				offOK = false
			} else {
				off = ov.I64
			}
		}
		if limErr == nil && limV.Kind == query.KindInt64 && limV.I64 >= 0 && offOK &&
			limV.I64 <= 10000 && off <= 10000 && limV.I64+off > 0 {
			nameTbl := newMemTable(nil)
			colExprByName := make(map[string]Expr, len(selectList))
			colsUnique := true
			for i, si := range selectList {
				if si.Star {
					colsUnique = false
					break
				}
				nm := si.Alias
				if nm == "" {
					nm = nameTbl.defaultProjectionName(si.Expr, fmt.Sprintf("col%d", i))
				}
				if nm == "" {
					colsUnique = false
					break
				}
				low := strings.ToLower(nm)
				if _, dup := colExprByName[low]; dup {
					colsUnique = false
					break
				}
				colExprByName[low] = si.Expr
			}
			if colsUnique {
				ces := make([]*compiledMemExpr, len(bc.orderByItems))
				ceOK := true
				for i, ob := range bc.orderByItems {
					var sortExpr Expr
					switch ex := ob.Expr.(type) {
					case *LiteralExpr:
						if ex.Val.Kind != query.KindInt64 || ex.Val.I64 < 1 || int(ex.Val.I64) > len(selectList) {
							ceOK = false
						} else {
							sortExpr = selectList[int(ex.Val.I64)-1].Expr
						}
					case *IdentExpr:
						if len(ex.Parts) != 1 {
							ceOK = false
						} else if e, found := colExprByName[strings.ToLower(ex.Parts[0])]; found {
							sortExpr = e
						} else {
							ceOK = false
						}
					default:
						ceOK = false
					}
					if !ceOK {
						break
					}
					if exprHasMixedJSON(sortExpr, bc.grpTblSchema.isDecodedJSONIdent) {
						ces[i] = compileMixedJSONNormalizedExpr(sortExpr, bc.grpTblSchema, ec.params)
					} else {
						ce, cErr := compileMemExpr(sortExpr, bc.grpTblSchema, ec.params)
						if cErr != nil {
							ceOK = false
							break
						}
						ces[i] = ce
					}
				}
				if ceOK {
					hasTopK = true
					keepK = int(limV.I64 + off)
					sortCEs = ces
				}
			}
		}
	}

	trimHidden := func(res *memTable) *memTable {
		if len(bc.hiddenOrder) == 0 {
			return res
		}
		want := len(bc.selectItems)
		trimmed := newMemTable(bc.outCols)
		trimmed.databaseName = res.databaseName
		trimmed.populateCols = res.populateCols
		if len(res.asJSONBCols) > want {
			trimmed.asJSONBCols = append([]bool(nil), res.asJSONBCols[:want]...)
		} else {
			trimmed.asJSONBCols = append([]bool(nil), res.asJSONBCols...)
		}
		if len(res.decodedJSONCols) > want {
			trimmed.decodedJSONCols = append([]bool(nil), res.decodedJSONCols[:want]...)
		} else {
			trimmed.decodedJSONCols = append([]bool(nil), res.decodedJSONCols...)
		}
		if len(res.scalarTypes) > want {
			trimmed.scalarTypes = append([]string(nil), res.scalarTypes[:want]...)
		} else {
			trimmed.scalarTypes = append([]string(nil), res.scalarTypes...)
		}
		if len(res.asPGArrayCols) > 0 {
			if len(res.asPGArrayCols) > want {
				trimmed.asPGArrayCols = append([]bool(nil), res.asPGArrayCols[:want]...)
			} else {
				trimmed.asPGArrayCols = append([]bool(nil), res.asPGArrayCols...)
			}
		}
		trimmed.rows = make([][]query.Value, len(res.rows))
		for i, r := range res.rows {
			if len(r) > want {
				trimmed.rows[i] = r[:want]
			} else {
				trimmed.rows[i] = r
			}
		}
		return trimmed
	}

	if hasTopK {
		type termTopKItem struct {
			keys   []query.Value
			grpRow []query.Value
			bytes  int64
		}
		var pending []termTopKItem
		var pendingBytes int64
		batchLimit := keepK * 2
		if batchLimit < 64 {
			batchLimit = 64
		}
		reducePending := func() {
			sort.SliceStable(pending, func(i, j int) bool {
				return compareOrderKeysOnly(pending[i].keys, pending[j].keys, bc.orderByItems) < 0
			})
			if len(pending) > keepK {
				var dropped int64
				for i := keepK; i < len(pending); i++ {
					dropped += pending[i].bytes
				}
				pending = pending[:keepK]
				if dropped > 0 {
					pendingBytes -= dropped
					if ec.budget != nil {
						ec.budget.releaseBytes(dropped)
					}
				}
			}
		}
		agg.emitGroup = func(grpRow []query.Value) error {
			keys := make([]query.Value, len(sortCEs))
			var rb int64 = 48
			for i, ce := range sortCEs {
				v, err := ce.eval(grpRow)
				if err != nil {
					return err
				}
				cv := query.CloneValueOwned(v)
				keys[i] = cv
				rb += estimateValueBytes(cv)
			}
			cp := make([]query.Value, len(grpRow))
			for i, v := range grpRow {
				cv := query.CloneValueOwned(v)
				cp[i] = cv
				rb += estimateValueBytes(cv)
			}
			if ec.budget != nil {
				if err := ec.budget.addBytes(rb); err != nil {
					return err
				}
			}
			pendingBytes += rb
			pending = append(pending, termTopKItem{keys: keys, grpRow: cp, bytes: rb})
			if len(pending) >= batchLimit {
				reducePending()
			}
			return nil
		}
		finalize := func() (*memTable, error) {
			if len(pending) > 1 {
				reducePending()
			}
			grpRows := make([][]query.Value, len(pending))
			for i := range pending {
				grpRows[i] = pending[i].grpRow
			}
			pending = nil
			grpTbl := newMemTable(bc.grpTblCols)
			grpTbl.inheritColumnMetadata(bc.grpTblSchema)
			grpTbl.databaseName = bc.grpTblSchema.databaseName
			grpTbl.catalogCtx = bc.grpTblSchema.catalogCtx
			grpTbl.sessionLookup = bc.grpTblSchema.sessionLookup
			grpTbl.rows = grpRows
			prev, hadPrev := ec.ctes[streamOuterSynthCTEName]
			if ec.ctes == nil {
				ec.ctes = make(map[string]*memTable, 1)
			}
			ec.ctes[streamOuterSynthCTEName] = grpTbl
			defer func() {
				if hadPrev {
					ec.ctes[streamOuterSynthCTEName] = prev
				} else {
					delete(ec.ctes, streamOuterSynthCTEName)
				}
				if pendingBytes > 0 && ec.budget != nil {
					ec.budget.releaseBytes(pendingBytes)
					pendingBytes = 0
				}
			}()
			res, err := ec.evalSelect(&SelectStmt{
				From:        TableRef{Name: streamOuterSynthCTEName},
				Select:      selectList,
				Having:      nil,
				Where:       nil, // HAVING already applied in streamStage2Aggregator.emitEntry
				Distinct:    false,
				OrderBy:     bc.orderByItems,
				Limit:       bc.limitExpr,
				Offset:      bc.offsetExpr,
				HasExtended: true,
			}, nil)
			if err != nil {
				return nil, err
			}
			return trimHidden(res), nil
		}
		return agg, finalize, true
	}

	// Non-Top-K terminal branch: spill during accumulation, then finalize once from emitted group rows.
	var grpRows [][]query.Value
	var grpBytes int64
	agg.emitGroup = func(grpRow []query.Value) error {
		cp := make([]query.Value, len(grpRow))
		var rb int64 = 24
		for i, v := range grpRow {
			cv := query.CloneValueOwned(v)
			cp[i] = cv
			rb += estimateValueBytes(cv)
		}
		if ec.budget != nil {
			if err := ec.budget.addBytes(rb); err != nil {
				return err
			}
		}
		grpBytes += rb
		grpRows = append(grpRows, cp)
		return nil
	}
	finalize := func() (*memTable, error) {
		grpTbl := newMemTable(bc.grpTblCols)
		grpTbl.inheritColumnMetadata(bc.grpTblSchema)
		grpTbl.databaseName = bc.grpTblSchema.databaseName
		grpTbl.catalogCtx = bc.grpTblSchema.catalogCtx
		grpTbl.sessionLookup = bc.grpTblSchema.sessionLookup
		grpTbl.rows = grpRows
		prev, hadPrev := ec.ctes[streamOuterSynthCTEName]
		if ec.ctes == nil {
			ec.ctes = make(map[string]*memTable, 1)
		}
		ec.ctes[streamOuterSynthCTEName] = grpTbl
		defer func() {
			if hadPrev {
				ec.ctes[streamOuterSynthCTEName] = prev
			} else {
				delete(ec.ctes, streamOuterSynthCTEName)
			}
			if grpBytes > 0 && ec.budget != nil {
				ec.budget.releaseBytes(grpBytes)
				grpBytes = 0
			}
		}()
		res, err := ec.evalSelect(&SelectStmt{
			From:        TableRef{Name: streamOuterSynthCTEName},
			Select:      selectList,
			Having:      nil,
			Where:       nil, // HAVING already applied in streamStage2Aggregator.emitEntry
			Distinct:    bc.distinct,
			OrderBy:     bc.orderByItems,
			Limit:       bc.limitExpr,
			Offset:      bc.offsetExpr,
			HasExtended: true,
		}, nil)
		if err != nil {
			return nil, err
		}
		return trimHidden(res), nil
	}
	return agg, finalize, true
}

func (s *streamStage2Aggregator) finish() error {
	if s.inMem {
		if s.typedActive {
			nAggs := len(s.typedOps)
			for i, k := range s.typedKeys {
				if i&1023 == 0 {
					if err := s.ctx.Err(); err != nil {
						return err
					}
				}
				if err := s.emitTypedEntry(k, s.typedAggs[i*nAggs:(i+1)*nAggs]); err != nil {
					return err
				}
			}
			return nil
		}
		if len(s.groups) == 0 && len(s.spec.compiledKeys) == 0 {
			accs := make([]windowAggAcc, len(s.spec.aggs))
			for i, ag := range s.spec.aggs {
				accs[i] = windowAggAcc{op: ag.op, star: ag.star}
			}
			s.groups = append(s.groups, &streamStage2Entry{accs: accs})
		}
		for i, g := range s.groups {
			if i&1023 == 0 {
				if err := s.ctx.Err(); err != nil {
					return err
				}
			}
			if err := s.emitEntry(g); err != nil {
				return err
			}
		}
		return nil
	}

	// Flush remaining buffered spill chunks and seal for reading.
	for p := 0; p < s.numParts; p++ {
		if s.partRecs[p] > 0 {
			if err := s.spill.AppendChunk(p, s.partBufs[p], s.partRecs[p]); err != nil {
				return err
			}
			streamOuterStage2SpillChunks.Add(1)
			s.partBufs[p] = nil
			s.partRecs[p] = 0
		}
	}
	s.partBufs = nil
	s.partRecs = nil
	s.spillScratch = nil
	if s.partMem > 0 {
		s.spillCur.Add(-s.partMem)
		s.releaseShared(s.partMem)
		s.partMem = 0
	}
	if err := s.spill.DropWriterBuffers(); err != nil {
		return err
	}
	if err := s.spill.SealForRead(); err != nil {
		return err
	}

	var nonEmpty []int
	for p := 0; p < s.numParts; p++ {
		if s.spill.PartitionRecCount(p) > 0 {
			nonEmpty = append(nonEmpty, p)
		}
	}
	if s.typedActive && s.budget >= 8<<20 && len(nonEmpty) >= 2 {
		type typedPartRes struct {
			keys     []int64
			aggs     []typedInt64AggState
			memUsed  int64
			fallback bool
			err      error
		}
		workers := runtime.GOMAXPROCS(0)
		if workers > 4 {
			workers = 4
		}
		if workers > len(nonEmpty) {
			workers = len(nonEmpty)
		}
		if workers > 1 && s.budget/int64(workers) >= 1<<20 {
			nAggs := len(s.typedOps)
			// Process partitions in bounded waves of size <= workers, sizing each
			// wave against available sharedBudget and replacing wave allowances with
			// actual retained memUsed immediately after workers join.
			for waveStart := 0; waveStart < len(nonEmpty); {
				waveCap := s.budget
				if s.sharedBudget != nil && s.sharedBudget.limit > 0 {
					avail := s.sharedBudget.limit - s.sharedBudget.used
					if avail < waveCap {
						waveCap = avail
					}
				}
				waveWorkers := workers
				if rem := len(nonEmpty) - waveStart; rem < waveWorkers {
					waveWorkers = rem
				}
				for waveWorkers > 1 && waveCap/int64(waveWorkers) < 1<<20 {
					waveWorkers--
				}
				if waveWorkers <= 1 || waveCap < 1<<20 {
					// Run remaining partitions sequentially under tight shared headroom.
					nonEmpty = nonEmpty[waveStart:]
					break
				}
				// Reserve half of waveCap for concurrent spill reader buffers and
				// downstream emit headroom so worker state + reader buffers never
				// exceed the configured query/stage budget.
				wave := nonEmpty[waveStart : waveStart+waveWorkers]
				waveBase := waveStart
				stateBudget := waveCap / 2
				workerBudget := stateBudget / int64(len(wave))
				if workerBudget < 512<<10 {
					nonEmpty = nonEmpty[waveStart:]
					break
				}
				waveReserve := int64(len(wave)) * workerBudget
				s.chargeShared(waveReserve)
				results := make([]typedPartRes, len(wave))
				done := make(chan struct{}, len(wave))
				for idx, p := range wave {
					go func(i, partIdx int) {
						defer func() { done <- struct{}{} }()
						ks, ag, mu, fb, err := s.replayTypedPartitionOnly(s.spill, partIdx, workerBudget, false)
						results[i] = typedPartRes{keys: ks, aggs: ag, memUsed: mu, fallback: fb, err: err}
					}(idx, p)
				}
				for range wave {
					<-done
				}
				// Release full unused wave allowances immediately and charge only
				// actual retained memory for completed non-fallback results.
				s.releaseShared(waveReserve)
				var retainedCharge int64
				for i := range results {
					if results[i].err == nil && !results[i].fallback {
						retainedCharge += results[i].memUsed
					}
				}
				if retainedCharge > 0 {
					s.chargeShared(retainedCharge)
				}
				releaseRetained := func(delta int64) {
					if delta > 0 {
						if delta > retainedCharge {
							delta = retainedCharge
						}
						retainedCharge -= delta
						s.releaseShared(delta)
					}
				}
				dropFrom := func(start int) {
					for j := start; j < len(results); j++ {
						if results[j].err == nil && !results[j].fallback && results[j].memUsed > 0 {
							releaseRetained(results[j].memUsed)
						}
						results[j] = typedPartRes{}
					}
				}
				nextStart := waveBase + len(wave)
				for i, p := range wave {
					r := results[i]
					if r.err != nil {
						// Drop all unconsumed speculative results before serial retry or error return.
						dropFrom(i)
						releaseRetained(retainedCharge)
						if errors.Is(r.err, query.ErrMemoryLimitExceeded) && s.ctx.Err() == nil {
							// Retry typed-first with full stage budget, then generic only if needed.
							ks, ag, mu, fb, err := s.replayTypedPartitionOnly(s.spill, p, s.budget, true)
							if err != nil {
								if mu > 0 {
									s.releaseShared(mu)
								}
								return err
							}
							if !fb {
								s.spill.ReleasePartition(p)
								for gi, k := range ks {
									if gi&1023 == 0 {
										if err := s.ctx.Err(); err != nil {
											if mu > 0 {
												s.releaseShared(mu)
											}
											return err
										}
									}
									if err := s.emitTypedEntry(k, ag[gi*nAggs:(gi+1)*nAggs]); err != nil {
										if mu > 0 {
											s.releaseShared(mu)
										}
										return err
									}
								}
								if mu > 0 {
									s.releaseShared(mu)
								}
							} else {
								if mu > 0 {
									s.releaseShared(mu)
								}
								if err := s.replayPartition(s.spill, p, 0); err != nil {
									return err
								}
							}
							nextStart = waveBase + i + 1
							break
						}
						return r.err
					}
					if r.fallback {
						// Drop all unconsumed speculative results before serial typed/generic fallback.
						dropFrom(i)
						releaseRetained(retainedCharge)
						if err := s.replayPartition(s.spill, p, 0); err != nil {
							return err
						}
						nextStart = waveBase + i + 1
						break
					}
					// If emitting this partition faces tight shared headroom, discard
					// unconsumed speculative results j > i before entering emit callbacks.
					if i+1 < len(wave) && s.sharedBudget != nil && s.sharedBudget.limit > 0 &&
						s.sharedBudget.limit-s.sharedBudget.used < workerBudget {
						dropFrom(i + 1)
						nextStart = waveBase + i + 1
					}
					s.spill.ReleasePartition(p)
					for gi, k := range r.keys {
						if gi&1023 == 0 {
							if err := s.ctx.Err(); err != nil {
								releaseRetained(retainedCharge)
								return err
							}
						}
						if err := s.emitTypedEntry(k, r.aggs[gi*nAggs:(gi+1)*nAggs]); err != nil {
							releaseRetained(retainedCharge)
							return err
						}
					}
					results[i] = typedPartRes{}
					releaseRetained(r.memUsed)
					if nextStart == waveBase+i+1 {
						break
					}
				}
				releaseRetained(retainedCharge)
				waveStart = nextStart
				if waveStart >= len(nonEmpty) {
					return nil
				}
			}
		}
	}
	for _, p := range nonEmpty {
		if s.typedActive {
			ks, ag, memUsed, fb, err := s.replayTypedPartitionOnly(s.spill, p, s.budget, true)
			if err != nil {
				if memUsed > 0 {
					s.releaseShared(memUsed)
				}
				return err
			}
			if !fb {
				s.spill.ReleasePartition(p)
				nAggs := len(s.typedOps)
				for gi, k := range ks {
					if gi&1023 == 0 {
						if err := s.ctx.Err(); err != nil {
							if memUsed > 0 {
								s.releaseShared(memUsed)
							}
							return err
						}
					}
					if err := s.emitTypedEntry(k, ag[gi*nAggs:(gi+1)*nAggs]); err != nil {
						if memUsed > 0 {
							s.releaseShared(memUsed)
						}
						return err
					}
				}
				if memUsed > 0 {
					s.releaseShared(memUsed)
				}
				continue
			}
			if memUsed > 0 {
				s.releaseShared(memUsed)
			}
		}
		if err := s.replayPartition(s.spill, p, 0); err != nil {
			return err
		}
	}
	return nil
}

var errTypedReplayFallback = errors.New("typed replay fallback")

// replayTypedPartitionOnly decodes fixed-width typed int64 spill records (tag 2/3)
// with zero per-row heap allocations. Returns fallback=true if a generic tag (0/1),
// int64 overflow, or budget ceiling is encountered so the caller replays via the
// full recursive generic/sub-splitting replayPartition path.
func (s *streamStage2Aggregator) replayTypedPartitionOnly(
	store *queryspill.Store,
	partIdx int,
	memCap int64,
	trackShared bool,
) ([]int64, []typedInt64AggState, int64, bool, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, nil, 0, false, err
	}
	nAggs := len(s.typedOps)
	entryBytes := s.typedEntryBytes()
	tIdx := make(map[int64]int32)
	var tKeys []int64
	var tAggs []typedInt64AggState
	var memUsed int64
	var readScratch []byte
	err := store.ForEachChunk(s.ctx, partIdx, &readScratch, func(chunk []byte, recs int) error {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		pos := 0
		for r := 0; r < recs; r++ {
			if pos >= len(chunk) {
				return fmt.Errorf("queryspill: truncated typed stage2 record")
			}
			tag := chunk[pos]
			pos++
			if tag != streamOuterSpillRecTypedRaw && tag != streamOuterSpillRecTypedPart {
				return errTypedReplayFallback
			}
			if pos+8 > len(chunk) {
				return fmt.Errorf("queryspill: truncated typed stage2 key")
			}
			key := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
			pos += 8
			gi, exists := tIdx[key]
			if !exists {
				fits := memCap <= 0 || memUsed+entryBytes <= memCap
				if fits && trackShared {
					fits = s.canFitMem(memUsed, entryBytes)
				}
				if !fits {
					return errTypedReplayFallback
				}
				gi = int32(len(tKeys))
				tIdx[key] = gi
				tKeys = append(tKeys, key)
				for i := 0; i < nAggs; i++ {
					tAggs = append(tAggs, typedInt64AggState{})
				}
				memUsed += entryBytes
				if trackShared {
					s.chargeShared(entryBytes)
				}
			}
			base := int(gi) * nAggs
			if tag == streamOuterSpillRecTypedRaw {
				if pos >= len(chunk) {
					return fmt.Errorf("queryspill: truncated typed stage2 null mask")
				}
				nullMask := chunk[pos]
				pos++
				for ai, op := range s.typedOps {
					if op == typedAggCountStar {
						tAggs[base+ai].count++
						continue
					}
					if (nullMask & (1 << uint(ai))) != 0 {
						continue
					}
					if pos+8 > len(chunk) {
						return fmt.Errorf("queryspill: truncated typed stage2 value")
					}
					v := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
					pos += 8
					if tAggs[base+ai].add(op, v) {
						return errTypedReplayFallback
					}
				}
			} else {
				for ai, op := range s.typedOps {
					if pos+16 > len(chunk) {
						return fmt.Errorf("queryspill: truncated typed stage2 partial")
					}
					st := typedInt64AggState{
						count: int64(binary.LittleEndian.Uint64(chunk[pos : pos+8])),
						val:   int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16])),
					}
					pos += 16
					if tAggs[base+ai].merge(op, st) {
						return errTypedReplayFallback
					}
				}
			}
		}
		return nil
	})
	if errors.Is(err, errTypedReplayFallback) {
		return nil, nil, memUsed, true, nil
	}
	if err != nil {
		return nil, nil, memUsed, false, err
	}
	return tKeys, tAggs, memUsed, false, nil
}

func (s *streamStage2Aggregator) replayPartition(store *queryspill.Store, partIdx int, depth int) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	nKeys := len(s.spec.compiledKeys)
	nAggs := len(s.spec.aggs)
	buckets := make(map[uint64][]*streamStage2Entry)
	var groups []*streamStage2Entry
	var memUsed int64
	defer func() {
		if memUsed > 0 {
			s.releaseShared(memUsed)
			memUsed = 0
		}
	}()

	var subStore *queryspill.Store
	var subParts int
	var subBufs [][]byte
	var subRecs []int
	var subBufMem int64
	splitting := false
	defer func() {
		if subBufMem > 0 {
			s.spillCur.Add(-subBufMem)
			s.releaseShared(subBufMem)
			subBufMem = 0
		}
		if subStore != nil {
			subStore.Close()
		}
	}()

	flushSubBuf := func(sp int, rec []byte) error {
		if len(subBufs[sp]) > 0 && len(subBufs[sp])+len(rec) > s.chunkCap {
			if err := subStore.AppendChunk(sp, subBufs[sp], subRecs[sp]); err != nil {
				return err
			}
			streamOuterStage2SpillChunks.Add(1)
			subBufs[sp] = subBufs[sp][:0]
			subRecs[sp] = 0
		}
		if len(rec) > s.chunkCap {
			if err := subStore.AppendChunk(sp, rec, 1); err != nil {
				return err
			}
			streamOuterStage2SpillChunks.Add(1)
			return nil
		}
		prevCap := int64(cap(subBufs[sp]))
		subBufs[sp] = append(subBufs[sp], rec...)
		if d := int64(cap(subBufs[sp])) - prevCap; d != 0 {
			subBufMem += d
			s.chargeSpillBuf(d)
		}
		subRecs[sp]++
		return nil
	}

	splitPartForKeys := func(ks []query.Value) int {
		if s.typedActive && nKeys == 1 {
			return canonicalTypedKeyPart(ks[0], depth+1, subParts)
		}
		return int(mixStage2Hash(query.HashValueTuple(ks), depth+1) % uint64(subParts))
	}

	startSubSplit := func() error {
		subParts = s.numParts
		subStore = queryspill.New(
			subParts,
			s.budget,
			&s.spillCur,
			&s.spillPk,
			"",
			queryspill.WithTempDirPrefix("treedb-sog-stage2-sub-*"),
			queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
		)
		subBufs = make([][]byte, subParts)
		subRecs = make([]int, subParts)
		streamOuterStage2SpillEvents.Add(1)
		var rec []byte
		for _, g := range groups {
			sp := splitPartForKeys(g.keys)
			rec = rec[:0]
			var err error
			rec, err = appendStage2PartialRecord(rec, g.keys, g.accs)
			if err != nil {
				return err
			}
			if err := flushSubBuf(sp, rec); err != nil {
				return err
			}
		}
		groups = nil
		buckets = nil
		if memUsed > 0 {
			s.releaseShared(memUsed)
			memUsed = 0
		}
		splitting = true
		return nil
	}

	// Store.ForEachChunk already reserves read scratch against spillCur and clears
	// it before returning; do not double-charge spillCur or carry it into child replay.
	var readScratch []byte
	err := store.ForEachChunk(s.ctx, partIdx, &readScratch, func(chunk []byte, recs int) error {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		pos := 0
		for r := 0; r < recs; r++ {
			if pos >= len(chunk) {
				return fmt.Errorf("queryspill: truncated stage2 record")
			}
			recStart := pos
			tag := chunk[pos]
			pos++
			var keys []query.Value
			var rawArgs []query.Value
			var partAccs []windowAggAcc
			switch tag {
			case streamOuterSpillRecRaw:
				keys = make([]query.Value, nKeys)
				for ki := 0; ki < nKeys; ki++ {
					v, n, err := query.DecodeStage2Value(chunk[pos:])
					if err != nil {
						return err
					}
					keys[ki] = v
					pos += n
				}
				rawArgs = make([]query.Value, nAggs)
				for ai := 0; ai < nAggs; ai++ {
					v, n, err := query.DecodeStage2Value(chunk[pos:])
					if err != nil {
						return err
					}
					rawArgs[ai] = v
					pos += n
				}
			case streamOuterSpillRecPart:
				keys = make([]query.Value, nKeys)
				for ki := 0; ki < nKeys; ki++ {
					v, n, err := query.DecodeStage2Value(chunk[pos:])
					if err != nil {
						return err
					}
					keys[ki] = v
					pos += n
				}
				partAccs = make([]windowAggAcc, nAggs)
				for ai := 0; ai < nAggs; ai++ {
					acc, n, err := decodeStage2AggAcc(chunk[pos:], s.spec.aggs[ai].op, s.spec.aggs[ai].star)
					if err != nil {
						return err
					}
					partAccs[ai] = acc
					pos += n
				}
			case streamOuterSpillRecTypedRaw:
				if pos+9 > len(chunk) || nKeys != 1 {
					return fmt.Errorf("queryspill: truncated typed raw stage2 record")
				}
				k := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
				pos += 8
				nullMask := chunk[pos]
				pos++
				keys = []query.Value{query.Int64Value(k)}
				rawArgs = make([]query.Value, nAggs)
				for ai, ag := range s.spec.aggs {
					if ag.star || (nullMask&(1<<uint(ai))) != 0 {
						rawArgs[ai] = query.NullValue()
						continue
					}
					if pos+8 > len(chunk) {
						return fmt.Errorf("queryspill: truncated typed raw stage2 value")
					}
					v := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
					pos += 8
					rawArgs[ai] = query.Int64Value(v)
				}
				tag = streamOuterSpillRecRaw
			case streamOuterSpillRecTypedPart:
				if pos+8 > len(chunk) || nKeys != 1 {
					return fmt.Errorf("queryspill: truncated typed partial stage2 record")
				}
				k := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
				pos += 8
				keys = []query.Value{query.Int64Value(k)}
				partAccs = make([]windowAggAcc, nAggs)
				for ai, ag := range s.spec.aggs {
					if pos+16 > len(chunk) {
						return fmt.Errorf("queryspill: truncated typed partial stage2 value")
					}
					cnt := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
					val := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
					pos += 16
					acc := windowAggAcc{op: ag.op, star: ag.star, count: cnt}
					if ag.op == "SUM" || ag.op == "AVG" {
						acc.sumInt = val
					} else if ag.op == "MIN" && cnt > 0 {
						acc.hasMin = true
						acc.minVal = query.Int64Value(val)
					} else if ag.op == "MAX" && cnt > 0 {
						acc.hasMax = true
						acc.maxVal = query.Int64Value(val)
					}
					partAccs[ai] = acc
				}
				tag = streamOuterSpillRecPart
			default:
				return fmt.Errorf("queryspill: unknown stage2 record tag %d", tag)
			}

			if splitting {
				if err := flushSubBuf(splitPartForKeys(keys), chunk[recStart:pos]); err != nil {
					return err
				}
				continue
			}

			h := query.HashValueTuple(keys)
			var e *streamStage2Entry
			if nKeys == 0 {
				if len(groups) > 0 {
					e = groups[0]
				}
			} else {
				for _, cand := range buckets[h] {
					if valueTuplesEqual(cand.keys, keys) {
						e = cand
						break
					}
				}
			}
			if e == nil {
				need := s.entryBaseBytes(keys)
				if !s.canFitMem(memUsed, need) {
					if len(groups) == 0 || depth >= streamOuterSpillMaxDepth {
						return query.ErrMemoryLimitExceeded
					}
					if err := startSubSplit(); err != nil {
						return err
					}
					if err := flushSubBuf(splitPartForKeys(keys), chunk[recStart:pos]); err != nil {
						return err
					}
					continue
				}
				accs := make([]windowAggAcc, nAggs)
				for ai, ag := range s.spec.aggs {
					accs[ai] = windowAggAcc{op: ag.op, star: ag.star}
				}
				e = &streamStage2Entry{keys: keys, accs: accs}
				memUsed += need
				s.chargeShared(need)
				groups = append(groups, e)
				if nKeys > 0 {
					buckets[h] = append(buckets[h], e)
				}
			}
			if tag == streamOuterSpillRecRaw {
				var growth int64
				for ai, ag := range s.spec.aggs {
					if !ag.star {
						growth += windowAggGrowthDelta(&e.accs[ai], rawArgs[ai])
					}
				}
				if growth > 0 && !s.canFitMem(memUsed, growth) {
					if len(groups) > 1 && depth < streamOuterSpillMaxDepth {
						if err := startSubSplit(); err != nil {
							return err
						}
						if err := flushSubBuf(splitPartForKeys(keys), chunk[recStart:pos]); err != nil {
							return err
						}
						continue
					}
					return query.ErrMemoryLimitExceeded
				}
				for ai, ag := range s.spec.aggs {
					if ag.star {
						e.accs[ai].count++
					} else {
						if err := addWindowAggOwned(&e.accs[ai], rawArgs[ai], func(delta int64) error {
							if delta > 0 {
								memUsed += delta
								s.chargeShared(delta)
							}
							return nil
						}); err != nil {
							return err
						}
					}
				}
			} else {
				var growth int64
				for ai := 0; ai < nAggs; ai++ {
					growth += mergeWindowAggGrowthDelta(&e.accs[ai], &partAccs[ai])
				}
				if growth > 0 && !s.canFitMem(memUsed, growth) {
					if len(groups) > 1 && depth < streamOuterSpillMaxDepth {
						if err := startSubSplit(); err != nil {
							return err
						}
						if err := flushSubBuf(splitPartForKeys(keys), chunk[recStart:pos]); err != nil {
							return err
						}
						continue
					}
					return query.ErrMemoryLimitExceeded
				}
				for ai := 0; ai < nAggs; ai++ {
					if d := mergeWindowAggAcc(&e.accs[ai], &partAccs[ai]); d > 0 {
						memUsed += d
						s.chargeShared(d)
					}
				}
			}
		}
		return nil
	})
	store.ReleasePartition(partIdx)
	if err != nil {
		return err
	}

	if splitting {
		for sp := 0; sp < subParts; sp++ {
			if subRecs[sp] > 0 {
				if err := subStore.AppendChunk(sp, subBufs[sp], subRecs[sp]); err != nil {
					return err
				}
				streamOuterStage2SpillChunks.Add(1)
			}
		}
		subBufs = nil
		subRecs = nil
		if subBufMem > 0 {
			s.spillCur.Add(-subBufMem)
			s.releaseShared(subBufMem)
			subBufMem = 0
		}
		if err := subStore.DropWriterBuffers(); err != nil {
			return err
		}
		if err := subStore.SealForRead(); err != nil {
			return err
		}
		for sp := 0; sp < subParts; sp++ {
			if subStore.PartitionRecCount(sp) == 0 {
				continue
			}
			if err := s.replayPartition(subStore, sp, depth+1); err != nil {
				return err
			}
		}
		return nil
	}

	for i, g := range groups {
		if i&1023 == 0 {
			if err := s.ctx.Err(); err != nil {
				return err
			}
		}
		if err := s.emitEntry(g); err != nil {
			return err
		}
	}
	return nil
}

func windowAggGrowthDelta(acc *windowAggAcc, v query.Value) int64 {
	if acc.star || v.IsNullOrMissing() {
		return 0
	}
	switch acc.op {
	case "MIN":
		if !acc.hasMin {
			return estimateValueBytes(v)
		}
		if cmp, ok := query.CompareValues(v, acc.minVal, query.NullSemanticsSQL); ok && cmp < 0 {
			if d := estimateValueBytes(v) - estimateValueBytes(acc.minVal); d > 0 {
				return d
			}
		}
	case "MAX":
		if !acc.hasMax {
			return estimateValueBytes(v)
		}
		if cmp, ok := query.CompareValues(v, acc.maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
			if d := estimateValueBytes(v) - estimateValueBytes(acc.maxVal); d > 0 {
				return d
			}
		}
	}
	return 0
}

func mergeWindowAggGrowthDelta(dst, src *windowAggAcc) int64 {
	var added int64
	if src.hasMin {
		if !dst.hasMin {
			added += estimateValueBytes(src.minVal)
		} else if cmp, ok := query.CompareValues(src.minVal, dst.minVal, query.NullSemanticsSQL); ok && cmp < 0 {
			if d := estimateValueBytes(src.minVal) - estimateValueBytes(dst.minVal); d > 0 {
				added += d
			}
		}
	}
	if src.hasMax {
		if !dst.hasMax {
			added += estimateValueBytes(src.maxVal)
		} else if cmp, ok := query.CompareValues(src.maxVal, dst.maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
			if d := estimateValueBytes(src.maxVal) - estimateValueBytes(dst.maxVal); d > 0 {
				added += d
			}
		}
	}
	return added
}

func addWindowAggOwned(acc *windowAggAcc, v query.Value, chargeFn func(int64) error) error {
	if acc.star || v.IsNullOrMissing() {
		if acc.star {
			acc.count++
		}
		return nil
	}
	if acc.op == "MIN" {
		acc.count++
		if !acc.hasMin {
			owned := query.CloneValueOwned(v)
			if chargeFn != nil {
				if err := chargeFn(estimateValueBytes(owned)); err != nil {
					return err
				}
			}
			acc.hasMin = true
			acc.minVal = owned
		} else if cmp, ok := query.CompareValues(v, acc.minVal, query.NullSemanticsSQL); ok && cmp < 0 {
			oldBytes := estimateValueBytes(acc.minVal)
			owned := query.CloneValueOwned(v)
			newBytes := estimateValueBytes(owned)
			if chargeFn != nil && newBytes > oldBytes {
				if err := chargeFn(newBytes - oldBytes); err != nil {
					return err
				}
			}
			acc.minVal = owned
		}
		return nil
	}
	if acc.op == "MAX" {
		acc.count++
		if !acc.hasMax {
			owned := query.CloneValueOwned(v)
			if chargeFn != nil {
				if err := chargeFn(estimateValueBytes(owned)); err != nil {
					return err
				}
			}
			acc.hasMax = true
			acc.maxVal = owned
		} else if cmp, ok := query.CompareValues(v, acc.maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
			oldBytes := estimateValueBytes(acc.maxVal)
			owned := query.CloneValueOwned(v)
			newBytes := estimateValueBytes(owned)
			if chargeFn != nil && newBytes > oldBytes {
				if err := chargeFn(newBytes - oldBytes); err != nil {
					return err
				}
			}
			acc.maxVal = owned
		}
		return nil
	}
	acc.add(v)
	return nil
}

// ============================================================================
// Binary encoding for Stage 2 queryspill.Store records (zero encoding/json)
// ============================================================================

func appendStage2RawRecord(dst []byte, keys, args []query.Value) ([]byte, error) {
	dst = append(dst, streamOuterSpillRecRaw)
	var err error
	for i := range keys {
		dst, err = query.EncodeStage2Value(dst, keys[i])
		if err != nil {
			return nil, err
		}
	}
	for i := range args {
		dst, err = query.EncodeStage2Value(dst, args[i])
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func appendStage2PartialRecord(dst []byte, keys []query.Value, accs []windowAggAcc) ([]byte, error) {
	dst = append(dst, streamOuterSpillRecPart)
	var err error
	for i := range keys {
		dst, err = query.EncodeStage2Value(dst, keys[i])
		if err != nil {
			return nil, err
		}
	}
	for i := range accs {
		dst, err = appendStage2AggAcc(dst, &accs[i])
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func appendStage2AggAcc(dst []byte, a *windowAggAcc) ([]byte, error) {
	var flags byte
	if a.useFloat {
		flags |= 1
	} else if a.sumBig != nil {
		flags |= 2
	}
	if a.hasMin {
		flags |= 4
	}
	if a.hasMax {
		flags |= 8
	}
	dst = append(dst, flags)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(a.count))
	dst = append(dst, buf[:]...)
	if a.useFloat {
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(a.sumFloat))
		dst = append(dst, buf[:]...)
	} else if a.sumBig != nil {
		sign := byte(0)
		if a.sumBig.Sign() < 0 {
			sign = 1
		}
		raw := a.sumBig.Bytes()
		dst = append(dst, sign)
		dst = binary.AppendUvarint(dst, uint64(len(raw)))
		dst = append(dst, raw...)
	} else {
		binary.LittleEndian.PutUint64(buf[:], uint64(a.sumInt))
		dst = append(dst, buf[:]...)
	}
	var err error
	if a.hasMin {
		dst, err = query.EncodeStage2Value(dst, a.minVal)
		if err != nil {
			return nil, err
		}
	}
	if a.hasMax {
		dst, err = query.EncodeStage2Value(dst, a.maxVal)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func decodeStage2AggAcc(src []byte, op string, star bool) (windowAggAcc, int, error) {
	if len(src) < 9 {
		return windowAggAcc{}, 0, fmt.Errorf("queryspill: truncated agg acc")
	}
	flags := src[0]
	acc := windowAggAcc{
		op:    op,
		star:  star,
		count: int64(binary.LittleEndian.Uint64(src[1:9])),
	}
	pos := 9
	switch {
	case flags&1 != 0:
		if pos+8 > len(src) {
			return windowAggAcc{}, 0, fmt.Errorf("queryspill: truncated agg float")
		}
		acc.useFloat = true
		acc.sumFloat = math.Float64frombits(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
	case flags&2 != 0:
		if pos >= len(src) {
			return windowAggAcc{}, 0, fmt.Errorf("queryspill: truncated agg bigint sign")
		}
		sign := src[pos]
		pos++
		n, vn := binary.Uvarint(src[pos:])
		if vn <= 0 || n > uint64(len(src)-pos-vn) {
			return windowAggAcc{}, 0, fmt.Errorf("queryspill: truncated agg bigint bytes")
		}
		pos += vn
		bi := new(big.Int).SetBytes(src[pos : pos+int(n)])
		if sign != 0 {
			bi.Neg(bi)
		}
		acc.sumBig = bi
		pos += int(n)
	default:
		if pos+8 > len(src) {
			return windowAggAcc{}, 0, fmt.Errorf("queryspill: truncated agg int")
		}
		acc.sumInt = int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
	}
	if flags&4 != 0 {
		v, used, err := query.DecodeStage2Value(src[pos:])
		if err != nil {
			return windowAggAcc{}, 0, err
		}
		acc.hasMin = true
		acc.minVal = v
		pos += used
	}
	if flags&8 != 0 {
		v, used, err := query.DecodeStage2Value(src[pos:])
		if err != nil {
			return windowAggAcc{}, 0, err
		}
		acc.hasMax = true
		acc.maxVal = v
		pos += used
	}
	return acc, pos, nil
}

func mergeWindowAggAcc(dst, src *windowAggAcc) int64 {
	var added int64
	dst.count += src.count
	if src.hasMin {
		if !dst.hasMin {
			dst.hasMin = true
			dst.minVal = query.CloneValueOwned(src.minVal)
			added += estimateValueBytes(dst.minVal)
		} else if cmp, ok := query.CompareValues(src.minVal, dst.minVal, query.NullSemanticsSQL); ok && cmp < 0 {
			oldB := estimateValueBytes(dst.minVal)
			owned := query.CloneValueOwned(src.minVal)
			newB := estimateValueBytes(owned)
			if newB > oldB {
				added += newB - oldB
			}
			dst.minVal = owned
		}
	}
	if src.hasMax {
		if !dst.hasMax {
			dst.hasMax = true
			dst.maxVal = query.CloneValueOwned(src.maxVal)
			added += estimateValueBytes(dst.maxVal)
		} else if cmp, ok := query.CompareValues(src.maxVal, dst.maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
			oldB := estimateValueBytes(dst.maxVal)
			owned := query.CloneValueOwned(src.maxVal)
			newB := estimateValueBytes(owned)
			if newB > oldB {
				added += newB - oldB
			}
			dst.maxVal = owned
		}
	}
	if dst.op != "SUM" && dst.op != "AVG" {
		return added
	}
	switch {
	case dst.useFloat || src.useFloat:
		var df, sf float64
		if dst.useFloat {
			df = dst.sumFloat
		} else if dst.sumBig != nil {
			df, _ = new(big.Float).SetInt(dst.sumBig).Float64()
		} else {
			df = float64(dst.sumInt)
		}
		if src.useFloat {
			sf = src.sumFloat
		} else if src.sumBig != nil {
			sf, _ = new(big.Float).SetInt(src.sumBig).Float64()
		} else {
			sf = float64(src.sumInt)
		}
		dst.useFloat = true
		dst.sumBig = nil
		dst.sumFloat = df + sf
	case dst.sumBig != nil || src.sumBig != nil:
		db := dst.sumBig
		if db == nil {
			db = big.NewInt(dst.sumInt)
		}
		sb := src.sumBig
		if sb == nil {
			sb = big.NewInt(src.sumInt)
		}
		db.Add(db, sb)
		dst.sumBig = db
	default:
		if (src.sumInt > 0 && dst.sumInt > math.MaxInt64-src.sumInt) ||
			(src.sumInt < 0 && dst.sumInt < math.MinInt64-src.sumInt) {
			db := big.NewInt(dst.sumInt)
			db.Add(db, big.NewInt(src.sumInt))
			dst.sumBig = db
		} else {
			dst.sumInt += src.sumInt
		}
	}
	return added
}

// ============================================================================
// T2 (q010) single-consumer CTE pair streaming & deferred CTE helpers
// ============================================================================

var streamCTEPairHits atomic.Int64

func countCTENameDefs(with []*CTEDef, name string) int {
	n := 0
	for _, c := range with {
		if c != nil && c.Name == name {
			n++
		}
	}
	return n
}

func countExactCTERefsInExpr(e Expr, name string) int {
	if e == nil || name == "" {
		return 0
	}
	count := 0
	switch n := e.(type) {
	case *SubqueryExpr:
		count += countExactCTERefsInSelect(n.Query, name)
	case *InSubqueryExpr:
		count += countExactCTERefsInExpr(n.Child, name)
		count += countExactCTERefsInSelect(n.Query, name)
	case *ExistsExpr:
		count += countExactCTERefsInSelect(n.Query, name)
	case *resolvedInSubqueryExpr:
		count += countExactCTERefsInExpr(n.Child, name)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			count += countExactCTERefsInExpr(oe, name)
		}
		for _, oe := range n.CmpOuterExprs {
			count += countExactCTERefsInExpr(oe, name)
		}
	case *resolvedScalarAggSubqueryExpr:
		for _, oe := range n.OuterExprs {
			count += countExactCTERefsInExpr(oe, name)
		}
	case *BinaryExpr:
		count += countExactCTERefsInExpr(n.Left, name)
		count += countExactCTERefsInExpr(n.Right, name)
	case *UnaryExpr:
		count += countExactCTERefsInExpr(n.Child, name)
	case *BetweenExpr:
		count += countExactCTERefsInExpr(n.Child, name)
		count += countExactCTERefsInExpr(n.Low, name)
		count += countExactCTERefsInExpr(n.High, name)
	case *InExpr:
		count += countExactCTERefsInExpr(n.Child, name)
		for _, item := range n.List {
			count += countExactCTERefsInExpr(item, name)
		}
	case *LikeExpr:
		count += countExactCTERefsInExpr(n.Child, name)
		count += countExactCTERefsInExpr(n.Pattern, name)
	case *JSONPathExpr:
		count += countExactCTERefsInExpr(n.Target, name)
	case *FuncExpr:
		for _, a := range n.Args {
			count += countExactCTERefsInExpr(a, name)
		}
		for _, ob := range n.OrderBy {
			count += countExactCTERefsInExpr(ob.Expr, name)
		}
		for _, ob := range n.WithinGroup {
			count += countExactCTERefsInExpr(ob.Expr, name)
		}
	case *CastExpr:
		count += countExactCTERefsInExpr(n.Expr, name)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			count += countExactCTERefsInExpr(elem, name)
		}
	case *SubscriptExpr:
		count += countExactCTERefsInExpr(n.Target, name)
		count += countExactCTERefsInExpr(n.Index, name)
	case *CaseExpr:
		count += countExactCTERefsInExpr(n.Operand, name)
		count += countExactCTERefsInExpr(n.Else, name)
		for _, w := range n.Whens {
			count += countExactCTERefsInExpr(w.Cond, name)
			count += countExactCTERefsInExpr(w.Result, name)
		}
	case *WindowExpr:
		count += countExactCTERefsInExpr(n.Func, name)
		if n.Over != nil {
			for _, pe := range n.Over.PartitionBy {
				count += countExactCTERefsInExpr(pe, name)
			}
			for _, ob := range n.Over.OrderBy {
				count += countExactCTERefsInExpr(ob.Expr, name)
			}
			if n.Over.Frame != nil {
				count += countExactCTERefsInExpr(n.Over.Frame.Start.Offset, name)
				count += countExactCTERefsInExpr(n.Over.Frame.End.Offset, name)
			}
		}
	}
	return count
}

func countExactCTERefsInJoin(j *JoinClause, name string) int {
	if j == nil || name == "" {
		return 0
	}
	count := 0
	if j.Subquery != nil {
		count += countExactCTERefsInSelect(j.Subquery, name)
	} else if j.TableFunc != nil {
		if j.TableFunc.JSONTable != nil {
			return 2
		}
		for _, a := range j.TableFunc.Args {
			count += countExactCTERefsInExpr(a, name)
		}
	} else if j.Table == name {
		count++
	}
	count += countExactCTERefsInExpr(j.OnExpr, name)
	return count
}

func countExactCTERefsInSelectBody(stmt *SelectStmt, name string) int {
	if stmt == nil || name == "" {
		return 0
	}
	count := 0
	if stmt.From.Subquery != nil {
		count += countExactCTERefsInSelect(stmt.From.Subquery, name)
	} else if stmt.From.TableFunc != nil {
		if stmt.From.TableFunc.JSONTable != nil {
			return 2
		}
		for _, a := range stmt.From.TableFunc.Args {
			count += countExactCTERefsInExpr(a, name)
		}
	} else if stmt.From.Name == name {
		count++
	}
	if stmt.Unnest != nil {
		count += countExactCTERefsInExpr(stmt.Unnest.PathIdent, name)
	}
	count += countExactCTERefsInJoin(stmt.Join, name)
	for _, ej := range stmt.ExtraJoins {
		count += countExactCTERefsInJoin(ej, name)
	}
	for _, item := range stmt.Select {
		if !item.Star {
			count += countExactCTERefsInExpr(item.Expr, name)
		}
	}
	for _, row := range stmt.Values {
		for _, e := range row {
			count += countExactCTERefsInExpr(e, name)
		}
	}
	count += countExactCTERefsInExpr(stmt.Where, name)
	for _, g := range stmt.GroupBy {
		count += countExactCTERefsInExpr(g, name)
	}
	count += countExactCTERefsInExpr(stmt.Having, name)
	for _, ob := range stmt.OrderBy {
		count += countExactCTERefsInExpr(ob.Expr, name)
	}
	count += countExactCTERefsInExpr(stmt.Limit, name)
	count += countExactCTERefsInExpr(stmt.Offset, name)
	if stmt.setOp != nil {
		for _, br := range stmt.setOp.branches {
			if br.rhs != nil {
				count += countExactCTERefsInSelect(br.rhs, name)
			}
		}
		for _, ob := range stmt.setOp.orderBy {
			count += countExactCTERefsInExpr(ob.Expr, name)
		}
		count += countExactCTERefsInExpr(stmt.setOp.limit, name)
		count += countExactCTERefsInExpr(stmt.setOp.offset, name)
	}
	if stmt.recursive != nil {
		// Conservatively fail closed on recursive CTEs.
		return 2
	}
	return count
}

func countExactCTERefsInSelect(stmt *SelectStmt, name string) int {
	if stmt == nil || name == "" {
		return 0
	}
	count := 0
	for _, c := range stmt.With {
		if c == nil {
			continue
		}
		if c.Name == name {
			// Inner CTE shadows name; bail out conservatively.
			return 2
		}
		count += countExactCTERefsInSelect(c.Query, name)
	}
	return count + countExactCTERefsInSelectBody(stmt, name)
}

func isSingleConsumerCTESource(consumer *SelectStmt, name string) bool {
	if consumer == nil || name == "" {
		return false
	}
	if consumer.setOp != nil || consumer.recursive != nil || consumer.Values != nil || len(consumer.With) > 0 {
		return false
	}
	if consumer.Join != nil || len(consumer.ExtraJoins) > 0 || consumer.Unnest != nil {
		return false
	}
	if consumer.From.Subquery != nil || consumer.From.TableFunc != nil || consumer.From.Lateral || len(consumer.From.ColumnAliases) > 0 {
		return false
	}
	if consumer.From.Name != name {
		return false
	}
	return countExactCTERefsInSelectBody(consumer, name) == 1
}

// findSingleCTEConsumerIdx returns the index of the sole downstream CTE (idx > cteIdx)
// referencing cteName (with exact name matching), or -1 if cteName is referenced by
// the main query, by multiple CTEs, by an earlier/self CTE, or by a non-simple source.
func findSingleCTEConsumerIdx(stmt *SelectStmt, cteIdx int, cteName string) int {
	if stmt == nil || cteName == "" || countCTENameDefs(stmt.With, cteName) != 1 {
		return -1
	}
	if countExactCTERefsInSelectBody(stmt, cteName) != 0 {
		return -1
	}
	consumerIdx := -1
	for i, c := range stmt.With {
		if c == nil || c.Query == nil {
			continue
		}
		refs := countExactCTERefsInSelect(c.Query, cteName)
		if refs == 0 {
			continue
		}
		if i <= cteIdx || refs != 1 || consumerIdx >= 0 {
			return -1
		}
		consumerIdx = i
	}
	if consumerIdx < 0 {
		return -1
	}
	if !isSingleConsumerCTESource(stmt.With[consumerIdx].Query, cteName) {
		return -1
	}
	return consumerIdx
}

func isSoleMainQueryCTEConsumer(stmt *SelectStmt, cteIdx int, cteName string) bool {
	if stmt == nil || cteName == "" || countCTENameDefs(stmt.With, cteName) != 1 {
		return false
	}
	for i, c := range stmt.With {
		if c == nil || c.Query == nil {
			continue
		}
		if countExactCTERefsInSelect(c.Query, cteName) != 0 {
			_ = i
			return false
		}
	}
	if stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return false
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return false
	}
	if stmt.From.Subquery != nil || stmt.From.TableFunc != nil || stmt.From.Lateral || len(stmt.From.ColumnAliases) > 0 {
		return false
	}
	if stmt.From.Name != cteName {
		return false
	}
	return countExactCTERefsInSelectBody(stmt, cteName) == 1
}

func collectSelectRelationNames(s *SelectStmt, out map[string]struct{}) {
	if s == nil {
		return
	}
	var walkExpr func(e Expr)
	walkExpr = func(e Expr) {
		if e == nil {
			return
		}
		_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
			switch n := cur.(type) {
			case *SubqueryExpr:
				collectSelectRelationNames(n.Query, out)
				return cur, false, false, nil
			case *InSubqueryExpr:
				walkExpr(n.Child)
				collectSelectRelationNames(n.Query, out)
				return cur, false, false, nil
			case *ExistsExpr:
				collectSelectRelationNames(n.Query, out)
				return cur, false, false, nil
			}
			return cur, false, true, nil
		})
	}
	for _, c := range s.With {
		if c != nil {
			collectSelectRelationNames(c.Query, out)
		}
	}
	if s.From.Subquery != nil {
		collectSelectRelationNames(s.From.Subquery, out)
	} else if s.From.Name != "" {
		out[s.From.Name] = struct{}{}
	}
	if s.Join != nil {
		if s.Join.Subquery != nil {
			collectSelectRelationNames(s.Join.Subquery, out)
		} else if s.Join.Table != "" {
			out[s.Join.Table] = struct{}{}
		}
		walkExpr(s.Join.OnExpr)
	}
	for _, ej := range s.ExtraJoins {
		if ej == nil {
			continue
		}
		if ej.Subquery != nil {
			collectSelectRelationNames(ej.Subquery, out)
		} else if ej.Table != "" {
			out[ej.Table] = struct{}{}
		}
		walkExpr(ej.OnExpr)
	}
	for _, item := range s.Select {
		walkExpr(item.Expr)
	}
	walkExpr(s.Where)
	for _, g := range s.GroupBy {
		walkExpr(g)
	}
	walkExpr(s.Having)
	for _, ob := range s.OrderBy {
		walkExpr(ob.Expr)
	}
	walkExpr(s.Limit)
	walkExpr(s.Offset)
	if s.setOp != nil {
		for _, br := range s.setOp.branches {
			collectSelectRelationNames(br.rhs, out)
		}
		for _, ob := range s.setOp.orderBy {
			walkExpr(ob.Expr)
		}
		walkExpr(s.setOp.limit)
		walkExpr(s.setOp.offset)
	}
}

// laterCTEShadowsRefs reports whether any sibling CTE defined after cteIdx
// shares a name with a relation referenced by q (which would shadow q's
// definition-time binding if q were deferred and evaluated later).
func laterCTEShadowsRefs(with []*CTEDef, cteIdx int, q *SelectStmt) bool {
	if cteIdx < 0 || cteIdx+1 >= len(with) || q == nil {
		return false
	}
	refs := make(map[string]struct{}, 4)
	collectSelectRelationNames(q, refs)
	if len(refs) == 0 {
		return false
	}
	for i := cteIdx + 1; i < len(with); i++ {
		later := with[i]
		if later == nil || later.Name == "" {
			continue
		}
		if _, hit := refs[later.Name]; hit {
			return true
		}
		for ref := range refs {
			if len(ref) == len(later.Name) && ref != later.Name && equalFoldASCII(ref, later.Name) {
				return true
			}
		}
	}
	return false
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// tryDeferStreamCTE decides whether stmt.With[cteIdx] should be deferred so a
// downstream single-consumer aggregate CTE (T2 / q010) or unpartitioned
// running-sum window query (T4 / q011) can stream directly via GroupRowSink
// without materializing the intermediate GROUP BY CTE into ec.ctes.
func isPlainSingleConsumerProjCTE(s *SelectStmt) bool {
	if s == nil || s.setOp != nil || s.recursive != nil || s.Values != nil || len(s.With) > 0 {
		return false
	}
	if s.Join != nil || len(s.ExtraJoins) > 0 || s.Unnest != nil {
		return false
	}
	if s.From.Subquery != nil || s.From.TableFunc != nil || s.From.Lateral || len(s.From.ColumnAliases) > 0 {
		return false
	}
	if s.Distinct || s.Having != nil || len(s.GroupBy) > 0 || s.Limit != nil || s.Offset != nil || len(s.OrderBy) > 0 {
		return false
	}
	if exprDisallowedForStreamOuter(s.Where) {
		return false
	}
	for _, item := range s.Select {
		if item.Star || exprDisallowedForStreamOuter(item.Expr) || containsNonWindowAggregate(item.Expr) {
			return false
		}
	}
	return true
}

// isEligibleRunningSumChainConsumer reports whether `ranked` (consuming `pages`)
// feeds either directly into an eligible main aggregate query (Shape A),
// directly into a single-consumer `bands` aggregate CTE (q011 Shape A-agg),
// or through a single-consumer plain projection/filter `bands` CTE into an
// eligible main aggregate query (q011 Shape A-proj).
func isEligibleRunningSumChainConsumer(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	pagesQuery *SelectStmt,
	rankedIdx int,
	ranked *CTEDef,
) bool {
	if ranked == nil || ranked.Name == "" || ranked.Query == nil {
		return false
	}
	if _, shadows := ec.ctes[ranked.Name]; shadows || countCTENameDefs(stmt.With, ranked.Name) != 1 {
		return false
	}
	// Existing Shape A: pages -> ranked -> main
	if isSoleMainQueryCTEConsumer(stmt, rankedIdx, ranked.Name) {
		return isEligibleRunningSumWindowCTE(ec, pagesQuery, ranked.Query, stmt)
	}
	// Extended 4-CTE chain: pages -> ranked -> bands -> main
	bandsIdx := findSingleCTEConsumerIdx(stmt, rankedIdx, ranked.Name)
	if bandsIdx <= rankedIdx {
		return false
	}
	bands := stmt.With[bandsIdx]
	if bands == nil || bands.Name == "" || bands.Query == nil {
		return false
	}
	if _, shadows := ec.ctes[bands.Name]; shadows || countCTENameDefs(stmt.With, bands.Name) != 1 {
		return false
	}
	if laterCTEShadowsRefs(stmt.With, rankedIdx, ranked.Query) {
		return false
	}
	// Subcase A-agg: `bands` itself is the GROUP BY aggregate CTE over `ranked`.
	if isEligibleRunningSumWindowCTE(ec, pagesQuery, ranked.Query, bands.Query) {
		return true
	}
	// Subcase A-proj: `bands` is a plain row-level projection/filter CTE over `ranked`,
	// consumed solely by an eligible aggregate `main`.
	if isPlainSingleConsumerProjCTE(bands.Query) &&
		!laterCTEShadowsRefs(stmt.With, bandsIdx, bands.Query) &&
		isSoleMainQueryCTEConsumer(stmt, bandsIdx, bands.Name) &&
		isEligibleRunningSumWindowCTE(ec, pagesQuery, ranked.Query, stmt) {
		return true
	}
	return false
}

func tryDeferStreamCTE(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	cteIdx int,
	streamDeferred map[string]*CTEDef,
) bool {
	if ec == nil || stmt == nil || ec.mgr == nil || ec.loadTable != nil {
		return false
	}
	if outer != nil || zeroRowMode || ec.opts.MaxResultBytes > 0 {
		return false
	}
	cte := stmt.With[cteIdx]
	if cte == nil || cte.Name == "" || cte.Query == nil {
		return false
	}
	if _, shadows := ec.ctes[cte.Name]; shadows {
		return false
	}
	if countCTENameDefs(stmt.With, cte.Name) != 1 {
		return false
	}
	q := cte.Query
	if q.setOp != nil || q.recursive != nil || q.Values != nil || len(q.With) > 0 {
		return false
	}
	// Preserve definition-time relation bindings: decline deferral if any later
	// sibling CTE shares a name with a table or CTE referenced by q.
	if laterCTEShadowsRefs(stmt.With, cteIdx, q) {
		return false
	}

	// Case 1: T2 (q010) — eligible inner GROUP BY CTE consumed solely by a
	// downstream aggregate CTE p (no shadowing of p.Name either).
	if consumerIdx := findSingleCTEConsumerIdx(stmt, cteIdx, cte.Name); consumerIdx > cteIdx {
		consumer := stmt.With[consumerIdx]
		if consumer != nil && consumer.Name != "" && consumer.Query != nil {
			if _, shadows := ec.ctes[consumer.Name]; !shadows && countCTENameDefs(stmt.With, consumer.Name) == 1 {
				if isEligibleInnerGroupBy(ec, q, nil) &&
					selectIsAggregateLike(consumer.Query) &&
					selectEligibleForOuterStream(consumer.Query) {
					return true
				}
			}
			// Case 2a: T4 (q011) — eligible inner GROUP BY CTE (optionally with
			// positive IN (SELECT col FROM small_cte) conjuncts) consumed solely
			// by a downstream running-sum window CTE `ranked` (3-CTE or 4-CTE chain).
			if isEligibleRunningSumChainConsumer(ec, stmt, q, consumerIdx, consumer) {
				return true
			}
		}
	}

	// Case 2b: T4 (q011) — running-sum window CTE `ranked` whose source CTE
	// `pages` is already deferred in streamDeferred (3-CTE or 4-CTE chain).
	if len(streamDeferred) > 0 {
		if pagesCTE, ok := streamDeferred[q.From.Name]; ok && pagesCTE != nil {
			if isEligibleRunningSumChainConsumer(ec, stmt, pagesCTE.Query, cteIdx, cte) {
				return true
			}
		}
		// Case 2d: T4 (q011 4-CTE Shape A-proj) — plain projection/filter CTE `bands`
		// whose source CTE `ranked` (and its source `pages`) are already in streamDeferred,
		// consumed solely by the main query.
		if isPlainSingleConsumerProjCTE(q) && isSoleMainQueryCTEConsumer(stmt, cteIdx, cte.Name) {
			if rankedCTE, ok := streamDeferred[q.From.Name]; ok && rankedCTE != nil && rankedCTE.Query != nil {
				if pagesCTE, ok2 := streamDeferred[rankedCTE.Query.From.Name]; ok2 && pagesCTE != nil && pagesCTE.Name != rankedCTE.Name {
					if isEligibleRunningSumWindowCTE(ec, pagesCTE.Query, rankedCTE.Query, stmt) {
						return true
					}
				}
			}
		}
	}

	// Case 2c: T4 (q011) — eligible inner GROUP BY CTE `pages` consumed directly
	// by a main query containing running-sum/total-sum window(s).
	if isSoleMainQueryCTEConsumer(stmt, cteIdx, cte.Name) {
		if isEligibleRunningSumWindowMain(ec, q, stmt) {
			return true
		}
	}

	return false
}

// tryEvalDeferredStreamCTE evaluates a downstream aggregate CTE `p` (T2 / q010)
// directly by streaming its deferred single-consumer GROUP BY predecessor `m`
// through tryEvalStreamingOuterGroupBy.
func tryEvalDeferredStreamCTE(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	cteIdx int,
	streamDeferred map[string]*CTEDef,
) (*memTable, bool, error) {
	if ec == nil || stmt == nil || outer != nil || zeroRowMode || len(streamDeferred) == 0 {
		return nil, false, nil
	}
	p := stmt.With[cteIdx]
	if p == nil || p.Query == nil {
		return nil, false, nil
	}
	mName := p.Query.From.Name
	m, ok := streamDeferred[mName]
	if !ok || m == nil {
		return nil, false, nil
	}
	if !isSingleConsumerCTESource(p.Query, mName) {
		return nil, false, nil
	}
	if !selectIsAggregateLike(p.Query) || !selectEligibleForOuterStream(p.Query) {
		return nil, false, nil
	}
	if _, shadows := ec.ctes[m.Name]; shadows {
		return nil, false, nil
	}

	// Validate consumer CTE's OFFSET / LIMIT before streaming; route LIMIT 0
	// through zeroRow evaluation so deferred predecessor m is never scanned.
	var limitZero bool
	if p.Query.Offset != nil {
		v, err := evalStaticParamExpr(p.Query.Offset, ec.params)
		if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, false, nil
		}
	}
	if p.Query.Limit != nil {
		v, err := evalStaticParamExpr(p.Query.Limit, ec.params)
		if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, false, nil
		}
		if v.I64 == 0 {
			limitZero = true
		}
	}

	// T3 (q011 4-CTE Shape A-agg): pages -> ranked -> bands(GROUP BY) -> main.
	if m.Query != nil {
		if pagesCTE, ok2 := streamDeferred[m.Query.From.Name]; ok2 && pagesCTE != nil && pagesCTE.Name != m.Name {
			if _, sh := ec.ctes[pagesCTE.Name]; !sh && isEligibleRunningSumWindowCTE(ec, pagesCTE.Query, m.Query, p.Query) {
				if limitZero {
					if err := materializeOneDeferredCTE(ec, stmt, outer, true, pagesCTE, -1); err != nil {
						return nil, true, err
					}
					if err := materializeOneDeferredCTE(ec, stmt, outer, true, m, -1); err != nil {
						return nil, true, err
					}
					delete(streamDeferred, pagesCTE.Name)
					delete(streamDeferred, mName)
					mat, err := ec.evalSelectWithModeHint(p.Query, outer, true, nil)
					if err != nil {
						return nil, true, err
					}
					return mat, true, nil
				}
				mat, handled, err := tryEvalRunningSumWindowSpill(ec, p.Query, pagesCTE, m)
				if err != nil {
					return nil, true, err
				}
				if handled {
					delete(streamDeferred, pagesCTE.Name)
					delete(streamDeferred, mName)
					return mat, true, nil
				}
				return nil, false, nil
			}
		}
	}

	if limitZero {
		if err := materializeOneDeferredCTE(ec, stmt, outer, true, m, -1); err != nil {
			return nil, true, err
		}
		delete(streamDeferred, mName)
		mat, err := ec.evalSelectWithModeHint(p.Query, outer, true, nil)
		if err != nil {
			return nil, true, err
		}
		return mat, true, nil
	}

	synth := *p.Query
	synth.With = []*CTEDef{m}
	mat, handled, err := tryEvalStreamingOuterGroupBy(ec, &synth, nil, false, nil)
	if err != nil {
		return nil, true, err
	}
	if !handled {
		return nil, false, nil
	}
	delete(streamDeferred, mName)
	streamCTEPairHits.Add(1)
	return mat, true, nil
}

// tryEvalDeferredStreamCTEsForMain evaluates deferred T4 (q011) running-sum
// window CTE chains directly for the terminal query.
func tryEvalDeferredStreamCTEsForMain(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	streamDeferred map[string]*CTEDef,
) (*memTable, bool, error) {
	if ec == nil || stmt == nil || outer != nil || zeroRowMode || len(streamDeferred) == 0 {
		return nil, false, nil
	}
	srcName := stmt.From.Name
	srcCTE, ok := streamDeferred[srcName]
	if !ok || srcCTE == nil || srcCTE.Query == nil {
		return nil, false, nil
	}

	// Shape A-proj (q011 4-CTE): pages -> ranked -> bands(proj/filter) -> main
	if rankedFrom := srcCTE.Query.From.Name; rankedFrom != "" {
		if rankedCTE, ok2 := streamDeferred[rankedFrom]; ok2 && rankedCTE != nil && rankedCTE.Query != nil && rankedCTE.Name != srcCTE.Name {
			if pagesFrom := rankedCTE.Query.From.Name; pagesFrom != "" {
				if pagesCTE, ok3 := streamDeferred[pagesFrom]; ok3 && pagesCTE != nil && pagesCTE.Name != rankedCTE.Name && pagesCTE.Name != srcCTE.Name {
					mat, handled, err := tryEvalRunningSumWindowSpillWithPostProj(ec, stmt, pagesCTE, rankedCTE, srcCTE)
					if err != nil {
						return nil, true, err
					}
					if handled {
						delete(streamDeferred, srcCTE.Name)
						delete(streamDeferred, rankedCTE.Name)
						delete(streamDeferred, pagesCTE.Name)
						return mat, true, nil
					}
					return nil, false, nil
				}
			}
		}
	}

	// Shape A: pages -> ranked -> main
	if rankedFrom := srcCTE.Query.From.Name; rankedFrom != "" {
		if pagesCTE, ok2 := streamDeferred[rankedFrom]; ok2 && pagesCTE != nil && pagesCTE.Name != srcCTE.Name {
			mat, handled, err := tryEvalRunningSumWindowSpill(ec, stmt, pagesCTE, srcCTE)
			if err != nil {
				return nil, true, err
			}
			if handled {
				delete(streamDeferred, srcCTE.Name)
				delete(streamDeferred, pagesCTE.Name)
				return mat, true, nil
			}
			return nil, false, nil
		}
	}

	// Shape B: pages -> main (no intermediate `ranked` CTE)
	mat, handled, err := tryEvalRunningSumWindowSpill(ec, stmt, srcCTE, nil)
	if err != nil {
		return nil, true, err
	}
	if handled {
		delete(streamDeferred, srcCTE.Name)
		return mat, true, nil
	}
	return nil, false, nil
}

func materializeOneDeferredCTE(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	cte *CTEDef,
	cteIdx int,
) error {
	var cteHint *rowNumberTopKHint
	if !zeroRowMode && cteIdx >= 0 {
		if h, ok := matchSingleRowNumberCTE(stmt, cteIdx, ec.params); ok {
			cteHint = h
		}
	}
	mat, err := ec.evalSelectWithModeHint(cte.Query, outer, zeroRowMode, cteHint)
	if err != nil {
		return err
	}
	if len(cte.Columns) > 0 {
		if len(cte.Columns) != len(mat.columns) {
			return fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
		}
		renamed := newMemTable(cte.Columns)
		renamed.inheritColumnMetadata(mat)
		renamed.rows = mat.rows
		mat = renamed
	} else {
		mat = normalizeDerivedMemTable(mat, cte.Query)
	}
	ec.ctes[cte.Name] = mat
	return nil
}

func materializeDeferredCTEsForQuery(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	queryStmt *SelectStmt,
	deferred map[string]*CTEDef,
) error {
	if len(deferred) == 0 || queryStmt == nil {
		return nil
	}
	for i, cte := range stmt.With {
		if cte == nil {
			continue
		}
		if _, isDef := deferred[cte.Name]; !isDef {
			continue
		}
		if countExactCTERefsInSelect(queryStmt, cte.Name) == 0 {
			continue
		}
		delete(deferred, cte.Name)
		// Recursively materialize any earlier deferred CTEs referenced by cte.Query.
		if err := materializeDeferredCTEsForQuery(ec, stmt, outer, zeroRowMode, cte.Query, deferred); err != nil {
			return err
		}
		if err := materializeOneDeferredCTE(ec, stmt, outer, zeroRowMode, cte, i); err != nil {
			return err
		}
	}
	return nil
}

func materializeRemainingDeferredCTEs(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	deferred map[string]*CTEDef,
) error {
	if len(deferred) == 0 {
		return nil
	}
	for i, cte := range stmt.With {
		if cte == nil {
			continue
		}
		if _, isDef := deferred[cte.Name]; !isDef {
			continue
		}
		delete(deferred, cte.Name)
		if err := materializeOneDeferredCTE(ec, stmt, outer, zeroRowMode, cte, i); err != nil {
			return err
		}
	}
	return nil
}
