package sql

// tryEvalStreamingOuterGroupByHook is an optional nil-default fast path invoked
// by extendedExecCtx.evalSelectWithModeHint before CTE and FROM materialization
// when outer == nil && !zeroRowMode. Wave-2 CB1B-3 (#2504) assigns this hook to
// stream outer GROUP BY / UNION ALL queries over high-cardinality inner GROUP BY
// CTEs or derived tables without modifying sql/subquery.go.
var tryEvalStreamingOuterGroupByHook func(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	outer *outerScope,
	zeroRowMode bool,
	rnHint *rowNumberTopKHint,
) (*memTable, bool, error)

func init() {
	tryEvalStreamingOuterGroupByHook = tryEvalStreamingOuterGroupBy
}
