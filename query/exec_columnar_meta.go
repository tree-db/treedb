package query

import (
	"context"
	"errors"

	"treedb.dev/collections"
)

func recordColumnarScanStats(stats *ExecutionStats, scanStats collections.ColumnarBatchScanStats) {
	if stats == nil {
		return
	}
	if scanStats.PartsTotal > 0 {
		stats.PartsTotal += scanStats.PartsTotal
	} else {
		stats.PartsTotal += scanStats.PartsScanned + scanStats.PartsPruned
	}
	stats.PartsPruned += scanStats.PartsPruned
}

// extractSimpleIntZeroFilter recognizes single-column integer zero comparisons
// of the form `col <> 0`, `col = 0`, `0 <> col`, `0 = col`, and unary `NOT`
// wrappers over them. Under SQL 3-valued logic, both `col <> 0` and `col = 0`
// (and `NOT (...)` over them) exclude NULLs, matching Int64ColumnStats.ZeroCount
// and (ValueCount - ZeroCount).
func extractSimpleIntZeroFilter(ce *CompiledExpr) (slot int, wantNonZero bool, ok bool) {
	if ce == nil {
		return -1, false, false
	}
	negated := false
	cur := ce
	for cur != nil && cur.kind == ExprUnary && cur.unOp == OpNot {
		negated = !negated
		cur = cur.child
	}
	if cur == nil || cur.kind != ExprBinary || cur.left == nil || cur.right == nil {
		return -1, false, false
	}
	if cur.matchArrayElem || cur.mongoTypeBracket {
		return -1, false, false
	}
	var field *CompiledExpr
	var lit *CompiledExpr
	if cur.left.kind == ExprFieldRef && cur.right.kind == ExprLiteral {
		field = cur.left
		lit = cur.right
	} else if cur.right.kind == ExprFieldRef && cur.left.kind == ExprLiteral {
		field = cur.right
		lit = cur.left
	} else {
		return -1, false, false
	}
	if field.slotIdx < 0 || len(field.subPath) != 0 {
		return -1, false, false
	}
	if lit.lit.Kind != KindInt64 || lit.lit.I64 != 0 {
		return -1, false, false
	}
	switch cur.binOp {
	case OpNeq:
		wantNonZero = true
	case OpEq:
		wantNonZero = false
	default:
		return -1, false, false
	}
	if negated {
		wantNonZero = !wantNonZero
	}
	return field.slotIdx, wantNonZero, true
}

// tryExecColumnarMetadataAggs answers unfiltered, compiler-injected single-tenant
// RLS-only, and simple integer zero/nonzero filtered (`col <> 0` / `col = 0`)
// global aggregates directly from typedcolumn part metadata (ColumnStats for
// integer COUNT/COUNT_NONZERO/COUNT_ZERO/SUM/AVG/MIN/MAX including 128-bit
// overflow-safe SUM/AVG, and dictionary metadata for string / DATE / TIMESTAMP
// MIN/MAX) without decoding column data payloads.
func (cp *CompiledPlan) tryExecColumnarMetadataAggs(ctx context.Context, maxScan int64, stats *ExecutionStats) ([]Row, bool, error) {
	if len(cp.groupKeys) != 0 || cp.rlsReadCheck != nil || len(cp.preProject) != 0 || len(cp.groupAggs) == 0 {
		return nil, false, nil
	}
	specs := make([]collections.ColumnMetadataAggSpec, len(cp.groupAggs))
	if cp.filterExpr != nil && !cp.rlsOnlyFilter {
		if cp.opts.NullSemantics != NullSemanticsSQL || maxScan > 0 {
			return nil, false, nil
		}
		filterSlot, wantNonZero, ok := extractSimpleIntZeroFilter(cp.filterExpr)
		if !ok || filterSlot < 0 || filterSlot >= len(cp.columnarFields) {
			return nil, false, nil
		}
		filterCol := cp.columnarFields[filterSlot]
		op := collections.ColumnMetadataAggCountZero
		if wantNonZero {
			op = collections.ColumnMetadataAggCountNonZero
		}
		for i, a := range cp.groupAggs {
			switch a.op {
			case AggCountStar:
				specs[i] = collections.ColumnMetadataAggSpec{Op: op, Column: filterCol}
			case AggCount:
				if a.fastKind != aggFastField || a.fastSlot != filterSlot {
					return nil, false, nil
				}
				specs[i] = collections.ColumnMetadataAggSpec{Op: op, Column: filterCol}
			default:
				return nil, false, nil
			}
		}
	} else {
		for i, a := range cp.groupAggs {
			switch a.op {
			case AggCountStar:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggCountStar}
			case AggCount:
				if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
					return nil, false, nil
				}
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggCount, Column: cp.columnarFields[a.fastSlot]}
			case AggSum:
				if a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
					return nil, false, nil
				}
				colName := cp.columnarFields[a.fastSlot]
				switch a.fastKind {
				case aggFastField:
					specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSum, Column: colName}
				case aggFastFieldAddInt:
					specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumAddConst, Column: colName, Const: a.fastConst}
				case aggFastFieldSubInt:
					specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumSubConst, Column: colName, Const: a.fastConst}
				case aggFastFieldMulInt:
					specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumMulConst, Column: colName, Const: a.fastConst}
				default:
					return nil, false, nil
				}
			case AggAvg:
				// Decline bound RLS metadata AVG so pure-tenant parts and mixed/indexed
				// fallbacks share identical float64 accumulation rounding (e.g., large
				// cancelling int64 values > 2^53).
				if cp.rlsOnlyFilter {
					return nil, false, nil
				}
				if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
					return nil, false, nil
				}
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggAvg, Column: cp.columnarFields[a.fastSlot]}
			case AggMin:
				if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
					return nil, false, nil
				}
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggMin, Column: cp.columnarFields[a.fastSlot]}
			case AggMax:
				if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
					return nil, false, nil
				}
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggMax, Column: cp.columnarFields[a.fastSlot]}
			default:
				return nil, false, nil
			}
		}
	}

	var (
		res collections.ColumnMetadataAggResult
		err error
	)
	if cp.rlsOnlyFilter {
		res, err = cp.col.QueryColumnMetadataAggregatesForBoundRLSEq(ctx, specs, cp.rlsOnlyTenantField, cp.rlsOnlyTenantVal)
	} else {
		res, err = cp.col.QueryColumnMetadataAggregates(ctx, specs)
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if maxScan > 0 && res.RowsExamined > maxScan {
		return nil, false, ErrScanLimitExceeded
	}
	tup := make([]Value, len(res.Values))
	for i, v := range res.Values {
		if !v.HasValue {
			if cp.opts.NullSemantics == NullSemanticsMongo && i < len(cp.groupAggs) && cp.groupAggs[i].op == AggSum {
				tup[i] = Int64Value(0)
			} else {
				tup[i] = NullValue()
			}
		} else if v.IsString {
			tup[i] = StringValue(v.String)
		} else if v.IsFloat {
			if i < len(cp.groupAggs) && cp.groupAggs[i].op == AggSum {
				return nil, false, nil
			}
			tup[i] = Float64Value(v.Float64)
		} else {
			tup[i] = Int64Value(v.Int64)
		}
	}
	stats.RowsExamined = res.RowsExamined
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = 1
	stats.PartsTotal = res.PartsScanned
	stats.PartsPruned = res.PartsScanned
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
	return rows, true, err
}
