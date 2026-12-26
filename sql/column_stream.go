package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// ErrColumnStreamUnsupported indicates that a SQL query cannot be executed via
// QueryColumnBatches without falling back to row-based database/sql execution.
// No partial batches are emitted when this error is returned.
var ErrColumnStreamUnsupported = query.ErrColumnStreamUnsupported

// MaxColumnStreamBatchRows caps the number of rows in any emitted ColumnBatch.
const MaxColumnStreamBatchRows = query.MaxColumnStreamBatchRows

// ColumnBatchKind identifies the Arrow-ready physical vector layout carried by
// a ColumnVector.
type ColumnBatchKind = query.ColumnBatchKind

const (
	ColumnBatchUnknown = query.ColumnBatchUnknown
	ColumnBatchInt64   = query.ColumnBatchInt64
	ColumnBatchUint64  = query.ColumnBatchUint64
	ColumnBatchFloat64 = query.ColumnBatchFloat64
	ColumnBatchBool    = query.ColumnBatchBool
	ColumnBatchUTF8    = query.ColumnBatchUTF8
	ColumnBatchBytes   = query.ColumnBatchBytes
)

// ColumnVector holds one projected column in Arrow-compatible layout for a
// bounded batch of rows.
type ColumnVector = query.ColumnVector

// ColumnBatch is a bounded Arrow-ready batch of projected columns.
//
// Lifetime rule: batch slices are BORROWED and valid only for the duration of
// emit(batch); consumers must copy or retain before returning from emit.
type ColumnBatch = query.ColumnBatch

// ColumnStreamOptions configures QueryColumnBatchesWithOptions.
type ColumnStreamOptions struct {
	// ConcurrentEmit permits invoking emit concurrently from multiple scan
	// workers without serializing on an internal mutex. Callers must ensure
	// emit is goroutine-safe.
	ConcurrentEmit bool
	// Workers overrides scan worker count when > 0.
	Workers int
}

// QueryColumnBatches streams projected columns directly from typedcolumn parts
// as bounded Arrow-ready batches (<= MaxColumnStreamBatchRows rows per emit).
//
// All eligibility checks (read-only SELECT, single table, active columnar
// parts, supported projection and LIMIT, non-bypass RLS, no joins/expressions)
// complete before the first emit call. When a query is ineligible,
// ErrColumnStreamUnsupported is returned with zero emits.
func QueryColumnBatches(
	ctx context.Context,
	db *stdsql.DB,
	queryStr string,
	args []any,
	emit func(*ColumnBatch) error,
) error {
	return QueryColumnBatchesWithOptions(ctx, db, queryStr, args, ColumnStreamOptions{}, emit)
}

// QueryColumnBatchesWithOptions is like QueryColumnBatches with explicit
// streaming options such as ConcurrentEmit.
func QueryColumnBatchesWithOptions(
	ctx context.Context,
	db *stdsql.DB,
	queryStr string,
	args []any,
	opts ColumnStreamOptions,
	emit func(*ColumnBatch) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if db == nil {
		return fmt.Errorf("%w: nil *sql.DB", ErrColumnStreamUnsupported)
	}
	if emit == nil {
		return errors.New("treedb/sql: nil column batch emit callback")
	}

	stmt, err := Parse(queryStr)
	if err != nil {
		return err
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		return fmt.Errorf("%w: only read-only SELECT statements are supported", ErrColumnStreamUnsupported)
	}
	if sel.Explain || sel.HasExtended || len(sel.With) > 0 || len(sel.Values) > 0 ||
		sel.From.Subquery != nil || sel.From.Name == "" ||
		sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil ||
		sel.Distinct || len(sel.GroupBy) > 0 || sel.Having != nil ||
		len(sel.OrderBy) > 0 || sel.Offset != nil || sel.Where != nil ||
		sel.Locking != nil || sel.setOp != nil || sel.recursive != nil {
		return fmt.Errorf("%w: SELECT uses clauses unsupported for direct column streaming", ErrColumnStreamUnsupported)
	}
	if len(args) != sel.NumParam {
		return fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, sel.NumParam, len(args))
	}

	limit, err := parseColumnStreamLimit(sel.Limit, args)
	if err != nil {
		return err
	}
	if len(sel.Select) == 0 {
		return fmt.Errorf("%w: empty SELECT projection", ErrColumnStreamUnsupported)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	return conn.Raw(func(driverConn any) error {
		sc, ok := driverConn.(*sqlConn)
		if !ok || sc == nil || sc.connector == nil || sc.connector.mgr == nil {
			return fmt.Errorf("%w: connection is not a TreeDB *sqlConn", ErrColumnStreamUnsupported)
		}
		return queryColumnBatchesOnConn(ctx, sc, sel, args, limit, opts, emit)
	})
}

func queryColumnBatchesOnConn(
	ctx context.Context,
	sc *sqlConn,
	sel *SelectStmt,
	args []any,
	limit int64,
	opts ColumnStreamOptions,
	emit func(*ColumnBatch) error,
) error {
	_ = args
	if sc == nil || sc.connector == nil || sc.connector.mgr == nil {
		return fmt.Errorf("%w: connection is not a TreeDB *sqlConn", ErrColumnStreamUnsupported)
	}
	if sc.activeTx != nil {
		return fmt.Errorf("%w: direct column streaming is disabled inside an active transaction", ErrColumnStreamUnsupported)
	}
	execCtx := sc.withSearchPathSession(ctx)
	resolvedStmt, rErr := sc.resolveStmtSearchPath(execCtx, sel)
	if rErr != nil {
		return rErr
	}
	resolvedSel, ok := resolvedStmt.(*SelectStmt)
	if !ok || resolvedSel == nil {
		return fmt.Errorf("%w: resolved statement is not a SELECT", ErrColumnStreamUnsupported)
	}
	if selIsPart, pErr := selectInvolvesPartitionedParent(sc.connector.mgr, resolvedSel); pErr != nil {
		return pErr
	} else if selIsPart {
		return fmt.Errorf("%w: partitioned parent tables are unsupported", ErrColumnStreamUnsupported)
	}
	if resolvesToVirtualCatalog(execCtx, sc.connector.mgr, resolvedSel.From.Name) {
		return fmt.Errorf("%w: virtual catalog tables are unsupported", ErrColumnStreamUnsupported)
	}
	col, colHandle, err := sc.connector.acquireCollection(resolvedSel.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(execCtx, sc.connector.mgr, resolvedSel.From.Name); vErr == nil && isView {
				return fmt.Errorf("%w: views are unsupported", ErrColumnStreamUnsupported)
			}
		}
		return err
	}
	defer sc.connector.releaseCollectionHandle(colHandle)

	if col.RLSEnabled() {
		rlsRes, rlsErr := col.ResolveRLSRead(execCtx)
		if rlsErr != nil {
			return rlsErr
		}
		if !rlsRes.Bypass && rlsRes.RowCheckRequired {
			return fmt.Errorf("%w: direct column streaming is disabled for opaque RLS ReadPredicate", ErrColumnStreamUnsupported)
		}
	}

	qopts := sc.effectiveQueryOptsWithCtx(ctx)
	if qopts.MaxScanDocs > 0 || qopts.MaxMemoryBytes > 0 {
		return fmt.Errorf("%w: query scan/memory limits are not enforced on direct column batch streaming", ErrColumnStreamUnsupported)
	}
	reqCols, err := resolveColumnStreamSpecs(col, resolvedSel)
	if err != nil {
		return err
	}

	workers := qopts.Workers
	if opts.Workers > 0 {
		workers = opts.Workers
	}
	return query.StreamColumnBatches(execCtx, query.ColumnStreamRequest{
		Collection:     col,
		Columns:        reqCols,
		Limit:          limit,
		Workers:        workers,
		ConcurrentEmit: opts.ConcurrentEmit,
	}, emit)
}

func parseColumnStreamLimit(expr Expr, args []any) (int64, error) {
	if expr == nil {
		return -1, nil
	}
	switch e := expr.(type) {
	case *LiteralExpr:
		switch v := e.Val.Kind; v {
		case query.KindInt64:
			if e.Val.I64 < 0 {
				return -1, fmt.Errorf("%w: negative LIMIT", ErrColumnStreamUnsupported)
			}
			return e.Val.I64, nil
		case query.KindUint64:
			if e.Val.U64 > math.MaxInt64 {
				return -1, fmt.Errorf("%w: LIMIT exceeds int64 range", ErrColumnStreamUnsupported)
			}
			return int64(e.Val.U64), nil
		default:
			return -1, fmt.Errorf("%w: non-integer LIMIT expression", ErrColumnStreamUnsupported)
		}
	case *ParamExpr:
		idx := e.Index
		if idx < 0 || idx >= len(args) {
			return -1, fmt.Errorf("%w: LIMIT parameter $%d out of range", ErrColumnStreamUnsupported, e.Index+1)
		}
		switch v := args[idx].(type) {
		case int:
			if v < 0 {
				return -1, fmt.Errorf("%w: negative LIMIT", ErrColumnStreamUnsupported)
			}
			return int64(v), nil
		case int8:
			if v < 0 {
				return -1, fmt.Errorf("%w: negative LIMIT", ErrColumnStreamUnsupported)
			}
			return int64(v), nil
		case int16:
			if v < 0 {
				return -1, fmt.Errorf("%w: negative LIMIT", ErrColumnStreamUnsupported)
			}
			return int64(v), nil
		case int32:
			if v < 0 {
				return -1, fmt.Errorf("%w: negative LIMIT", ErrColumnStreamUnsupported)
			}
			return int64(v), nil
		case int64:
			if v < 0 {
				return -1, fmt.Errorf("%w: negative LIMIT", ErrColumnStreamUnsupported)
			}
			return v, nil
		case uint:
			if uint64(v) > math.MaxInt64 {
				return -1, fmt.Errorf("%w: LIMIT exceeds int64 range", ErrColumnStreamUnsupported)
			}
			return int64(v), nil
		case uint8:
			return int64(v), nil
		case uint16:
			return int64(v), nil
		case uint32:
			return int64(v), nil
		case uint64:
			if v > math.MaxInt64 {
				return -1, fmt.Errorf("%w: LIMIT exceeds int64 range", ErrColumnStreamUnsupported)
			}
			return int64(v), nil
		default:
			return -1, fmt.Errorf("%w: unsupported LIMIT parameter type %T", ErrColumnStreamUnsupported, args[idx])
		}
	default:
		return -1, fmt.Errorf("%w: unsupported LIMIT expression", ErrColumnStreamUnsupported)
	}
}

func columnBatchKindForValueType(vt collections.ColumnStoreValueType) ColumnBatchKind {
	if !collections.ColumnarProjectedScanSupportsType(vt) {
		return ColumnBatchUnknown
	}
	switch vt {
	case collections.ColumnStoreValueInt64,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt8:
		return ColumnBatchInt64
	case collections.ColumnStoreValueUint64,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint8:
		return ColumnBatchUint64
	case collections.ColumnStoreValueDouble,
		collections.ColumnStoreValueFloat32:
		return ColumnBatchFloat64
	case collections.ColumnStoreValueBool:
		return ColumnBatchBool
	case collections.ColumnStoreValueString:
		return ColumnBatchUTF8
	case collections.ColumnStoreValueBytes:
		return ColumnBatchBytes
	default:
		return ColumnBatchUnknown
	}
}

func resolveColumnStreamSpecs(col *collections.Collection, sel *SelectStmt) ([]query.ColumnStreamColumn, error) {
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return nil, fmt.Errorf("%w: typed columnar storage is not enabled for table %q", ErrColumnStreamUnsupported, sel.From.Name)
	}

	type colMetaInfo struct {
		storageName string
		outputName  string
		valueType   collections.ColumnStoreValueType
		sqlType     string
		kind        ColumnBatchKind
	}

	ordered := make([]colMetaInfo, 0, len(meta.Options.ColumnStore.Columns))
	byLower := make(map[string]colMetaInfo, len(meta.Options.ColumnStore.Columns)*2)

	// Build row-schema declared SQL type lookup so ColumnVector.SQLType matches
	// ColumnTypeDatabaseTypeName() exactly.
	rowSQLTypes := make(map[string]string)
	rowColKinds := make(map[string]collections.RowColumnType)
	if meta.Options.RowSchema != nil {
		for _, rc := range meta.Options.RowSchema.Columns {
			key := strings.ToLower(rc.Name)
			rowColKinds[key] = rc.Type
			if st := canonicalRowColumnSQLType(rc); st != "" {
				rowSQLTypes[key] = st
			}
		}
	}

	for _, cs := range meta.Options.ColumnStore.Columns {
		name := cs.Name
		if name == "" {
			name = cs.Path
		}
		if name == "" {
			continue
		}
		lower := strings.ToLower(name)
		kind := columnBatchKindForValueType(cs.ValueType)
		if kind == ColumnBatchUnknown {
			// Skip non-streamable columns when building catalog; fail only if projected.
			continue
		}
		sqlType := rowSQLTypes[lower]
		if sqlType == "" {
			if st, err := typedFieldValueTypeToSQLType(string(cs.ValueType)); err == nil {
				sqlType = st
			}
		}
		info := colMetaInfo{
			storageName: name,
			outputName:  name,
			valueType:   cs.ValueType,
			sqlType:     sqlType,
			kind:        kind,
		}
		ordered = append(ordered, info)
		byLower[lower] = info
	}

	// Match sql/compiler.go SELECT * expansion strictly: reject SELECT * unless
	// every column in the full SQL star expansion is a streamable typed column.
	var (
		starCols []colMetaInfo
		starErr  error
	)
	if isExplicitZeroColumnTable(meta) {
		starErr = fmt.Errorf("%w: zero-column table %q is unsupported", ErrColumnStreamUnsupported, sel.From.Name)
	} else if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		rsOrdered := make([]colMetaInfo, 0, len(meta.Options.RowSchema.Columns))
		for _, rc := range meta.Options.RowSchema.Columns {
			info, ok := byLower[strings.ToLower(rc.Name)]
			if !ok {
				starErr = fmt.Errorf("%w: SELECT * includes non-streamable column %q", ErrColumnStreamUnsupported, rc.Name)
				rsOrdered = nil
				break
			}
			info.outputName = rc.Name
			rsOrdered = append(rsOrdered, info)
		}
		if rsOrdered != nil {
			starCols = rsOrdered
		}
	} else if cs := meta.Options.ColumnStore; cs != nil && cs.Enabled && len(cs.Columns) > 0 &&
		(meta.Options.Engine == collections.EngineColumn || cs.OmitPrimaryKeyIndex) {
		if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
			declOrdered := make([]colMetaInfo, 0, len(*meta.Options.DeclaredColumns))
			for _, colName := range *meta.Options.DeclaredColumns {
				info, ok := byLower[strings.ToLower(colName)]
				if !ok {
					starErr = fmt.Errorf("%w: SELECT * includes non-streamable declared column %q", ErrColumnStreamUnsupported, colName)
					declOrdered = nil
					break
				}
				info.outputName = colName
				declOrdered = append(declOrdered, info)
			}
			if declOrdered != nil {
				starCols = declOrdered
			}
		} else {
			if len(ordered) != len(cs.Columns) {
				starErr = fmt.Errorf("%w: SELECT * includes non-streamable columnar column in table %q", ErrColumnStreamUnsupported, sel.From.Name)
			} else {
				starCols = ordered
			}
		}
	} else {
		starErr = fmt.Errorf("%w: SELECT * on document/non-fixed-schema table %q is unsupported", ErrColumnStreamUnsupported, sel.From.Name)
	}

	primaryLower := strings.ToLower(sel.From.Name)
	aliasLower := strings.ToLower(sel.From.Alias)

	out := make([]query.ColumnStreamColumn, 0, len(sel.Select))
	for _, item := range sel.Select {
		if item.Star {
			if starErr != nil {
				return nil, starErr
			}
			if len(starCols) == 0 {
				return nil, fmt.Errorf("%w: table %q has no streamable columnar columns", ErrColumnStreamUnsupported, sel.From.Name)
			}
			for _, info := range starCols {
				out = append(out, query.ColumnStreamColumn{
					Name:       info.storageName,
					OutputName: info.outputName,
					SQLType:    info.sqlType,
					Kind:       info.kind,
				})
			}
			continue
		}
		id, ok := item.Expr.(*IdentExpr)
		if !ok || id == nil || len(id.Parts) == 0 {
			return nil, fmt.Errorf("%w: projection expressions are unsupported", ErrColumnStreamUnsupported)
		}
		var colName string
		switch len(id.Parts) {
		case 1:
			colName = id.Parts[0]
		case 2:
			pfx := strings.ToLower(id.Parts[0])
			if pfx != primaryLower && (aliasLower == "" || pfx != aliasLower) {
				return nil, fmt.Errorf("%w: unknown table qualifier %q", ErrColumnStreamUnsupported, id.Parts[0])
			}
			colName = id.Parts[1]
		default:
			return nil, fmt.Errorf("%w: nested identifier paths are unsupported", ErrColumnStreamUnsupported)
		}
		info, ok := byLower[strings.ToLower(colName)]
		if !ok {
			return nil, fmt.Errorf("%w: column %q is not a streamable typed column", ErrColumnStreamUnsupported, colName)
		}
		outName := defaultExprName(id, info.outputName)
		if item.Alias != "" {
			outName = item.Alias
		}
		out = append(out, query.ColumnStreamColumn{
			Name:       info.storageName,
			OutputName: outName,
			SQLType:    info.sqlType,
			Kind:       info.kind,
		})
	}
	return out, nil
}
