package sql

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
)

const defaultDMLChunkSize = 512

// sqlReadCommittedDeltaRebaseHits counts READ COMMITTED UPDATE statements
// dispatched onto the commit-time commutative signed-integer delta rebase path.
var sqlReadCommittedDeltaRebaseHits atomic.Int64

// txPKInPointFastPathHits counts transactional SELECT statements dispatched
// onto the point-ID-set (WHERE pk/_id IN (...)) lookup fast path.
var txPKInPointFastPathHits atomic.Int64

// UpdateStats reports DML execution fast-path counters for UPDATE statements.
type UpdateStats struct {
	TemplateV1PatchStats collections.TemplateV1PatchStats
	BSONSetUsed          int64
	JSONPatchUsed        int64
	ChunksExecuted       int64
}

func (s *UpdateStats) add(other UpdateStats) {
	s.TemplateV1PatchStats.FastPathSpliced += other.TemplateV1PatchStats.FastPathSpliced
	s.TemplateV1PatchStats.TemplateReusedWithoutJSON += other.TemplateV1PatchStats.TemplateReusedWithoutJSON
	s.TemplateV1PatchStats.NewTemplatePrepared += other.TemplateV1PatchStats.NewTemplatePrepared
	s.TemplateV1PatchStats.UnchangedNoOp += other.TemplateV1PatchStats.UnchangedNoOp
	s.BSONSetUsed += other.BSONSetUsed
	s.JSONPatchUsed += other.JSONPatchUsed
	s.ChunksExecuted += other.ChunksExecuted
}

// ExecInsert executes a parsed INSERT statement against the target collection,
// encoding documents to match the collection's DocumentFormat (json, template-v1, bson).
func ExecInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
) (int64, error) {
	return execInsertWithQueryOpts(ctx, mgr, stmt, params, defaultFormat, query.QueryOptions{})
}

func execInsertWithQueryOpts(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
	qOpts query.QueryOptions,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var vwErr error
	stmt, vwErr = rewriteInsertForView(ctx, mgr, stmt)
	if vwErr != nil {
		return 0, vwErr
	}
	if isReservedInternalCollection(stmt.Table) {
		return 0, fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", stmt.Table)
	}
	selectColCount := -1
	if stmt.Select != nil {
		colCount, selRows, jsonCols, err := materializeSelectForInsertWithJSONCols(ctx, mgr, stmt.Select, params, qOpts)
		if err != nil {
			return 0, err
		}
		selectColCount = colCount
		copied := *stmt
		copied.Select = nil
		copied.Rows = valuesToLiteralExprRowsWithJSONCols(selRows, jsonCols)
		stmt = &copied
	}
	hasTrigs := tableHasTriggers(mgr, stmt.Table)
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingBefore, triggerEventInsert, nil, int64(len(stmt.Rows)), defaultFormat, qOpts, defaultDMLChunkSize); err != nil {
			return 0, err
		}
	}
	n, err := func() (int64, error) {
		unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
		if err != nil {
			return 0, err
		}
		defer unlock()
		ctx = withTableLockHeld(ctx)
		if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
			return 0, pErr
		} else if isPart {
			return execPartitionedInsert(ctx, mgr, partMeta, stmt, selectColCount, params)
		}
		return execInsertLocked(ctx, mgr, stmt, selectColCount, params, defaultFormat, qOpts)
	}()
	if err != nil {
		return 0, err
	}
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingAfter, triggerEventInsert, nil, n, defaultFormat, qOpts, defaultDMLChunkSize); err != nil {
			return n, err
		}
	}
	return n, nil
}

func execInsertLocked(ctx context.Context, mgr *collections.CollectionManager, stmt *InsertStmt, selectColCount int, params []ParamValue, defaultFormat collections.DocumentFormat, qOpts query.QueryOptions) (int64, error) {
	if _, isView, err := lookupView(ctx, mgr, stmt.Table); err != nil {
		return 0, err
	} else if isView {
		return 0, fmt.Errorf("%w: cannot INSERT into view %q", ErrUnsupportedSQL, stmt.Table)
	}
	col, err := openOrAutoCreateCollection(mgr, stmt.Table, defaultFormat)
	if err != nil {
		return 0, err
	}
	meta := col.Meta()
	if stmt.OnConflict != nil {
		if metaHasCustomColumnJSONPath(meta) {
			return 0, fmt.Errorf("%w: ON CONFLICT is not yet supported on tables with custom column PATH mappings", ErrUnsupportedSQL)
		}
		return execInsertOnConflictAutocommit(ctx, mgr, stmt, params, selectColCount)
	}
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)

	effectiveStmt := stmt
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return 0, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return 0, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return 0, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *stmt
		copied.Columns = schemaCols
		copied.ColumnsQuoted = allTrueSlice(len(schemaCols))
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(stmt.Columns) {
		return 0, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(stmt.Columns))
	}

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, effectiveStmt)
	if err != nil {
		return 0, err
	}
	if len(effectiveStmt.Rows) == 0 {
		return 0, nil
	}

	// Strict RowSchema tables always insert through execInsertRowSchema so
	// column types, NOT NULL constraints, and PRIMARY KEY identity cannot be
	// bypassed via raw doc/_doc JSON payloads.
	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return 0, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, effectiveStmt.Columns[docColIdx], effectiveStmt.Table)
		}
		return execInsertRowSchema(ctx, mgr, col, meta.Options.RowSchema, effectiveStmt, params, idColIdx)
	}
	if err := docConstraintsRejectRawDoc(meta, effectiveStmt, docColIdx); err != nil {
		return 0, err
	}

	if affected, handled, err := tryExecBulkVectorInsert(ctx, mgr, col, meta, format, effectiveStmt, params, idColIdx, docColIdx); handled {
		return affected, err
	}

	ids, docs, err := prepareInsertDocsWithMeta(ctx, mgr, col, meta, effectiveStmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return 0, err
	}

	if hasCosineNormalizedF32V1(meta) {
		normIDs, retained, _, typedCols, err := prepareCosineNormalizedF32V1Batch(meta, ids, docs, idColIdx >= 0)
		if err != nil {
			return 0, err
		}
		if _, _, err := col.InsertTypedBatchWithStats(normIDs, retained, typedCols); err != nil {
			return 0, err
		}
		return int64(len(stmt.Rows)), nil
	}

	if format == collections.DocumentFormatTemplateV1 {
		var enc collections.TemplateV1Encoder
		encoded := make([][]byte, len(docs))
		for i, rawJSON := range docs {
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return 0, err
			}
			encoded[i] = b
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc); err != nil {
			return 0, err
		}
		return int64(len(stmt.Rows)), nil
	}

	if _, err := col.InsertBatch(ids, docs); err != nil {
		return 0, err
	}
	return int64(len(stmt.Rows)), nil
}

// ExecUpdate executes a parsed UPDATE statement using format-aware mutation
// paths (template-v1 patch splicing, BSON $set, or JSON field patching).
func ExecUpdate(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	if err := ctx.Err(); err != nil {
		return 0, stats, err
	}
	if chunkSize <= 0 {
		chunkSize = defaultDMLChunkSize
	}
	var vwErr error
	stmt, vwErr = rewriteUpdateForView(ctx, mgr, stmt)
	if vwErr != nil {
		return 0, stats, vwErr
	}
	if isReservedInternalCollection(stmt.Table) {
		return 0, stats, fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", stmt.Table)
	}
	hasTrigs := tableHasTriggers(mgr, stmt.Table)
	var updCols []string
	if hasTrigs {
		updCols = updateAssignmentColumns(stmt.Assignments)
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingBefore, triggerEventUpdate, updCols, 1, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return 0, stats, err
		}
	}
	n, stats, err := execUpdateCore(ctx, mgr, stmt, params, qOpts, chunkSize)
	if err != nil {
		return n, stats, err
	}
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingAfter, triggerEventUpdate, updCols, n, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return n, stats, err
		}
	}
	return n, stats, nil
}

func execUpdateCore(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, UpdateStats, error) {
	ctx = ensureColumnDefaultStatementCtx(ctx)
	var stats UpdateStats
	var (
		unlock func()
		err    error
	)
	if stmt.From != nil {
		// UPDATE ... FROM evaluates assignments against joined row snapshots
		// before applying them; serialize direct ExecUpdate callers on the
		// target table (matching execUpdateReturning) to prevent lost updates.
		unlock, err = acquireTableWriteLock(ctx, mgr, stmt.Table)
	} else {
		unlock, err = acquireTableReadLock(ctx, mgr, stmt.Table)
	}
	if err != nil {
		return 0, stats, err
	}
	defer unlock()
	ctx = withTableLockHeld(ctx)
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, stats, pErr
	} else if isPart {
		return execPartitionedUpdate(ctx, mgr, partMeta, stmt, params, qOpts, chunkSize)
	}
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return 0, stats, err
	}
	meta := col.Meta()
	schema := meta.Options.RowSchema
	dc := meta.Options.DocumentConstraints
	if updateAssignmentsTouchPrimaryKey(schema, dc, stmt.Assignments) {
		return 0, stats, fmt.Errorf("%w: updating PRIMARY KEY column requires a transactional connection", ErrUnsupportedSQL)
	}
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)

	// Multi-table UPDATE ... FROM execution.
	if stmt.From != nil {
		budget := newMemBudget(qOpts)
		budget.needRawBSON = dmlNeedsRawBSON(stmt.Assignments, stmt.Where, stmt.Returning)
		var (
			joinRes  *multiDMLJoinResult
			allOps   [][]compiledUpdateOp
			opsLease updateOpsLease
			err      error
		)
		defer opsLease.release()
		if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil {
			ctx = withoutPreflightedChildUpdate(ctx)
			joinRes = pf.joinRes
			allOps = pf.perRowOps
		} else {
			joinCtx := ctx
			if !dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Assignments, stmt.Where, stmt.Returning, tableHasTriggers(mgr, stmt.Table)) {
				joinCtx = withMultiDMLOmitDoc(ctx)
			}
			joinRes, err = evalMultiDMLJoin(joinCtx, mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, budget, nil)
			if err != nil {
				return 0, stats, err
			}
			defer joinRes.releaseIDChunks()
			defer joinRes.releaseMatchedIDs()
			defer joinRes.releaseJoinedSlab()
			allOps, opsLease, err = evalMultiUpdateOpsWithMetaCore(joinRes, stmt.Assignments, params, schema, meta, true)
			if err != nil {
				return 0, stats, err
			}
		}
		if err := validatePerRowUpdateOpsEnumColumns(ctx, mgr, stmt.Table, allOps); err != nil {
			return 0, stats, err
		}
		if len(joinRes.matchedIDs) == 0 {
			return 0, stats, nil
		}
		if format == collections.DocumentFormatTemplateV1 && rowSchemaHasGeneratedCols(schema) {
			return applyUpdateMultiRowWithGeneratedCols(ctx, mgr, col, format, joinRes.matchedIDs, allOps)
		}
		return applyUpdateMultiRowAtomic(ctx, mgr, col, format, joinRes.matchedIDs, allOps)
	}

	if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil {
		ctx = withoutPreflightedChildUpdate(ctx)
		if len(pf.matchedIDs) == 0 {
			return 0, stats, nil
		}
		for i, id := range pf.matchedIDs {
			if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, [][]byte{id}, pf.perRowOps[i]); err != nil {
				return 0, stats, err
			}
		}
		return applyUpdateMultiRowAtomic(ctx, mgr, col, format, pf.matchedIDs, pf.perRowOps)
	}

	// Compile assignments into structured patch ops.
	var opsBuf [4]compiledUpdateOp
	ops, err := compileUpdateOpsWithMetaInto(opsBuf[:0], ctx, stmt.Assignments, params, schema, meta, mgr, stmt.Table)
	if err != nil {
		return 0, stats, err
	}

	// Fast path: WHERE _id = ? or WHERE <pk_col> = ? (point update, no scan).
	if pointID, ok, err := extractPointIDPredicateForMeta(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
		return 0, stats, err
	} else if ok {
		if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, [][]byte{pointID}, ops); err != nil {
			return 0, stats, err
		}
		affected, st, err := applyUpdateSingle(ctx, mgr, col, format, pointID, ops)
		stats.add(st)
		return affected, stats, err
	}

	// Query-wide update: resolve matching _ids via TreeDB/query, then mutate in chunks.
	ids, err := resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
	if err != nil {
		return 0, stats, err
	}
	if len(ids) == 0 {
		return 0, stats, nil
	}
	if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, ids, ops); err != nil {
		return 0, stats, err
	}
	if format == collections.DocumentFormatTemplateV1 && rowSchemaHasGeneratedCols(schema) {
		affected, st, err := applyUpdateChunkWithGeneratedCols(ctx, mgr, col, format, ids, ops)
		stats.add(st)
		if affected > 0 {
			stats.ChunksExecuted++
		}
		return affected, stats, err
	}

	if format == collections.DocumentFormatTemplateV1 && hasVolatileDefaultOps(ops) {
		affected, st, err := applyUpdateTemplateV1VolatileDefaults(ctx, mgr, col, ids, ops)
		stats.add(st)
		return affected, stats, err
	}

	if dc != nil && len(ids) > chunkSize {
		affected, st, err := applyUpdateChunk(ctx, mgr, col, format, ids, ops)
		stats.add(st)
		stats.ChunksExecuted++
		return affected, stats, err
	}

	var totalAffected int64
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return totalAffected, stats, err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		chunk := ids[start:end]
		affected, st, err := applyUpdateChunk(ctx, mgr, col, format, chunk, ops)
		stats.add(st)
		stats.ChunksExecuted++
		totalAffected += affected
		if err != nil {
			return totalAffected, stats, err
		}
	}
	return totalAffected, stats, nil
}

// ExecDelete executes a parsed DELETE statement via fast _id point delete or
// query-resolved chunked DeleteBatch.
func ExecDelete(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if chunkSize <= 0 {
		chunkSize = defaultDMLChunkSize
	}
	var vwErr error
	stmt, vwErr = rewriteDeleteForView(ctx, mgr, stmt)
	if vwErr != nil {
		return 0, vwErr
	}
	if isReservedInternalCollection(stmt.Table) {
		return 0, fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", stmt.Table)
	}
	hasTrigs := tableHasTriggers(mgr, stmt.Table)
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingBefore, triggerEventDelete, nil, 1, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return 0, err
		}
	}
	n, err := execDeleteCore(ctx, mgr, stmt, params, qOpts, chunkSize)
	if err != nil {
		return n, err
	}
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingAfter, triggerEventDelete, nil, n, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return n, err
		}
	}
	return n, nil
}

func execDeleteCore(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, error) {
	unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
	if err != nil {
		return 0, err
	}
	defer unlock()
	ctx = withTableLockHeld(ctx)
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedDelete(ctx, mgr, partMeta, stmt, params, qOpts, chunkSize)
	}
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return 0, err
	}

	// Multi-table DELETE ... USING execution.
	if stmt.Using != nil {
		budget := newMemBudget(qOpts)
		budget.needRawBSON = dmlNeedsRawBSON(nil, stmt.Where, stmt.Returning)
		joinCtx := ctx
		if !dmlStatementNeedsDocWithFrom(col.MetaView(), stmt.Alias, stmt.Using, stmt.UsingJoins, nil, stmt.Where, stmt.Returning, tableHasTriggers(mgr, stmt.Table)) {
			joinCtx = withMultiDMLOmitDoc(ctx)
		}
		joinRes, err := evalMultiDMLJoin(joinCtx, mgr, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, budget, nil)
		if err != nil {
			return 0, err
		}
		defer joinRes.releaseIDChunks()
		defer joinRes.releaseMatchedIDs()
		joinRes.releaseJoinedSlab()
		ids := joinRes.matchedIDs
		if len(ids) == 0 {
			return 0, nil
		}
		var totalDeleted int64
		for start := 0; start < len(ids); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return totalDeleted, err
			}
			end := start + chunkSize
			if end > len(ids) {
				end = len(ids)
			}
			n, err := col.DeleteBatch(ids[start:end])
			totalDeleted += int64(n)
			if err != nil {
				return totalDeleted, err
			}
		}
		return totalDeleted, nil
	}

	// Fast path: WHERE _id = ? or WHERE <pk_col> = ?
	if pointID, ok, err := extractPointIDPredicateForMeta(stmt.Where, params, col.Meta(), stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
		return 0, err
	} else if ok {
		deleted, err := col.DeleteDocument(pointID)
		if err != nil {
			return 0, err
		}
		if deleted {
			return 1, nil
		}
		return 0, nil
	}

	ids, err := resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}

	var totalDeleted int64
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return totalDeleted, err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		n, err := col.DeleteBatch(ids[start:end])
		totalDeleted += int64(n)
		if err != nil {
			return totalDeleted, err
		}
	}
	return totalDeleted, nil
}

// --- Internal DML Helpers ---

type updateOpKind uint8

const (
	updateOpSet updateOpKind = iota + 1
	updateOpInc
	updateOpUnset
)

type compiledUpdateOp struct {
	Path            string
	Kind            updateOpKind
	Val             query.Value
	Vec             []float32
	IsVec           bool
	DeltaI64        int64
	DeltaU64        uint64
	DeltaNeg        bool
	DeltaF64        float64
	IsFloat         bool
	IsUint          bool
	RowCol          *collections.RowColumnDef
	DefaultCol      *collections.RowColumnDef
	DefaultVolatile bool
}

func compileUpdateOps(assignments []Assignment, params []ParamValue, schema *collections.RowSchema) ([]compiledUpdateOp, error) {
	return compileUpdateOpsWithMgr(context.Background(), assignments, params, schema, nil, "")
}

func compileUpdateOpsWithMgr(ctx context.Context, assignments []Assignment, params []ParamValue, schema *collections.RowSchema, mgr *collections.CollectionManager, table string) ([]compiledUpdateOp, error) {
	return compileUpdateOpsWithMgrInto(nil, ctx, assignments, params, schema, mgr, table)
}

func compileUpdateOpsWithMgrInto(dst []compiledUpdateOp, ctx context.Context, assignments []Assignment, params []ParamValue, schema *collections.RowSchema, mgr *collections.CollectionManager, table string) ([]compiledUpdateOp, error) {
	return compileUpdateOpsWithDocConstraintsInto(dst, ctx, assignments, params, schema, nil, mgr, table)
}

func compileUpdateOpsWithDocConstraintsInto(dst []compiledUpdateOp, ctx context.Context, assignments []Assignment, params []ParamValue, schema *collections.RowSchema, dc *collections.DocumentConstraints, mgr *collections.CollectionManager, table string) ([]compiledUpdateOp, error) {
	var meta collections.CollectionMeta
	meta.Options.DocumentConstraints = dc
	return compileUpdateOpsWithMetaInto(dst, ctx, assignments, params, schema, meta, mgr, table)
}

func compileUpdateOpsWithMetaInto(dst []compiledUpdateOp, ctx context.Context, assignments []Assignment, params []ParamValue, schema *collections.RowSchema, meta collections.CollectionMeta, mgr *collections.CollectionManager, table string) ([]compiledUpdateOp, error) {
	dc := meta.Options.DocumentConstraints
	var ops []compiledUpdateOp
	if dst != nil && cap(dst) >= len(assignments) {
		ops = dst[:0]
	} else {
		ops = make([]compiledUpdateOp, 0, len(assignments))
	}
	defaultCtx := ctx
	defaultStmtTimeInit := false
	var enumCols map[string]*persistedUserType
	enumColsLoaded := false
	for _, a := range assignments {
		if a.Column == "_id" {
			return nil, fmt.Errorf("%w: updating _id is not supported", ErrUnsupportedSQL)
		}
		var rowCol *collections.RowColumnDef
		if schema != nil {
			if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
				top := a.Column[:dot]
				idx := rowSchemaColumnIndexByName(schema, top)
				if idx < 0 {
					return nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", top)
				}
				sc := &schema.Columns[idx]
				if sc.PrimaryKey {
					return nil, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, top)
				}
				if sc.GeneratedExpr != "" {
					return nil, errGeneratedUpdateWrite(sc.Name)
				}
				if sc.Type != collections.RowColJSON || sc.ArrayElementType != "" {
					return nil, fmt.Errorf("treedb/sql: nested path %q only allowed on json columns", a.Column)
				}
			} else {
				idx := rowSchemaColumnIndexByName(schema, a.Column)
				if idx < 0 {
					return nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", a.Column)
				}
				sc := &schema.Columns[idx]
				if sc.GeneratedExpr != "" {
					if isDefaultKeywordExpr(a.Value) {
						continue
					}
					return nil, errGeneratedUpdateWrite(sc.Name)
				}
				rowCol = sc
			}
		} else {
			a.Column = resolveDocMetaColumn(meta, a.Column, a.ColumnQuoted)
			if dc != nil {
				var dcErr error
				rowCol, dcErr = docConstraintRowColDef(dc, a.Column)
				if dcErr != nil {
					return nil, dcErr
				}
				if err := rejectDocNestedDomainUpdate(ctx, mgr, table, dc, a.Column, &enumCols, &enumColsLoaded); err != nil {
					return nil, err
				}
			}
		}
		// Check for increment pattern: col = col + delta or col = col - delta.
		if bin, ok := a.Value.(*BinaryExpr); ok && (bin.Op == query.OpAdd || bin.Op == query.OpSub) {
			if id, ok := bin.Left.(*IdentExpr); ok && isSameDocUpdateTargetForMeta(meta, a.Column, id) {
				dv, err := evalDMLExprContext(ctx, bin.Right, params, mgr)
				if err != nil {
					return nil, err
				}
				sign := int64(1)
				if bin.Op == query.OpSub {
					sign = -1
				}
				switch dv.Kind {
				case query.KindInt64:
					if bin.Op == query.OpSub && dv.I64 == math.MinInt64 {
						return nil, fmt.Errorf("integer overflow negating subtraction delta for field %q", a.Column)
					}
					if rowCol != nil && rowCol.Type != collections.RowColInt64 && rowCol.Type != collections.RowColUint64 && rowCol.Type != collections.RowColFloat64 {
						return nil, fmt.Errorf("treedb/sql: numeric increment not allowed on %s column %q", rowCol.Type, rowCol.Name)
					}
					ops = append(ops, compiledUpdateOp{
						Path:     a.Column,
						Kind:     updateOpInc,
						DeltaI64: sign * dv.I64,
						RowCol:   rowCol,
					})
					continue
				case query.KindFloat64:
					if math.IsNaN(dv.F64) || math.IsInf(dv.F64, 0) {
						return nil, fmt.Errorf("treedb/sql: increment delta for %q must be finite", a.Column)
					}
					if rowCol != nil && rowCol.Type != collections.RowColFloat64 {
						return nil, fmt.Errorf("treedb/sql: float increment not allowed on %s column %q", rowCol.Type, rowCol.Name)
					}
					ops = append(ops, compiledUpdateOp{
						Path:     a.Column,
						Kind:     updateOpInc,
						DeltaF64: float64(sign) * dv.F64,
						IsFloat:  true,
						RowCol:   rowCol,
					})
					continue
				case query.KindUint64:
					if rowCol != nil && rowCol.Type == collections.RowColFloat64 {
						ops = append(ops, compiledUpdateOp{
							Path:     a.Column,
							Kind:     updateOpInc,
							DeltaF64: float64(sign) * float64(dv.U64),
							IsFloat:  true,
							RowCol:   rowCol,
						})
						continue
					}
					if rowCol != nil && rowCol.Type != collections.RowColInt64 && rowCol.Type != collections.RowColUint64 {
						return nil, fmt.Errorf("treedb/sql: numeric increment not allowed on %s column %q", rowCol.Type, rowCol.Name)
					}
					ops = append(ops, compiledUpdateOp{
						Path:     a.Column,
						Kind:     updateOpInc,
						DeltaU64: dv.U64,
						DeltaNeg: bin.Op == query.OpSub,
						IsUint:   true,
						RowCol:   rowCol,
					})
					continue
				default:
					return nil, fmt.Errorf("%w: increment delta for %q must be numeric", ErrSyntax, a.Column)
				}
			}
		}

		op := compiledUpdateOp{
			Path:   a.Column,
			Kind:   updateOpSet,
			RowCol: rowCol,
		}
		if pe, ok := a.Value.(*ParamExpr); ok {
			if pe.Index < 0 || pe.Index >= len(params) {
				return nil, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
			}
			if params[pe.Index].IsVec {
				if rowCol != nil && rowCol.Type != collections.RowColFloat32Vector {
					return nil, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", rowCol.Type, rowCol.Name)
				}
				if params[pe.Index].Vec == nil {
					op.Val = query.NullValue()
				} else {
					op.IsVec = true
					op.Vec = params[pe.Index].Vec
					v, err := evalDMLExpr(a.Value, params)
					if err != nil {
						return nil, err
					}
					op.Val = v
				}
			} else {
				op.Val = params[pe.Index].Val
			}
		} else if a.deferredNullDefault && rowCol != nil && !rowCol.Nullable {
			defCopy := *rowCol
			defCopy.DefaultExpr = "NULL"
			op.DefaultCol = &defCopy
		} else if isDefaultKeywordExpr(a.Value) {
			if a.parentDefaultCol != nil {
				defCopy := *a.parentDefaultCol
				op.DefaultCol = &defCopy
				op.DefaultVolatile = true
			} else if rowCol != nil {
				defCol, hasDefault, err := resolveEffectiveColumnDefault(ctx, mgr, table, *rowCol, &enumCols, &enumColsLoaded)
				if err != nil {
					return nil, err
				}
				if hasDefault {
					if defCol.AutoIncrement {
						defCopy := defCol
						op.DefaultCol = &defCopy
						op.DefaultVolatile = true
					} else {
						expr, err := parseColumnDefaultExprCached(defCol.DefaultExpr)
						if err != nil {
							return nil, err
						}
						if err := validateColumnDefaultExprASTWithMgr(defCol, expr, mgr); err != nil {
							return nil, err
						}
						if columnDefaultIsVolatile(expr) {
							if inferred, ok := inferVolatileDefaultType(expr); ok && !volatileDefaultExprCompatible(inferred, defCol) {
								targetType := rowDeclaredSQLType(defCol)
								if targetType == "" {
									targetType = string(defCol.Type)
								}
								return nil, fmt.Errorf("treedb/sql: default for column %q produces %s which is incompatible with %s", defCol.Name, inferred, targetType)
							}
							defCopy := defCol
							op.DefaultCol = &defCopy
							op.DefaultVolatile = true
						} else {
							if !defaultStmtTimeInit {
								defaultCtx = ensureColumnDefaultStatementCtx(ctx)
								defaultStmtTimeInit = true
							}
							valCol := defCol
							valCol.Nullable = true
							rv, err := evalColumnDefaultRowValue(defaultCtx, valCol, mgr)
							if err != nil {
								return nil, err
							}
							isJSONNull := defCol.Type == collections.RowColJSON && defCol.ArrayElementType == "" && !rv.IsNull && bytes.Equal(bytes.TrimSpace(rv.Bytes), []byte("null"))
							if (rv.IsNull || isJSONNull) && !rowCol.Nullable {
								defCopy := defCol
								op.DefaultCol = &defCopy
							} else {
								op.Val = defaultRowValueToUpdateQueryValue(defCol, rv)
							}
						}
					}
				} else {
					op.Val = query.NullValue()
				}
			} else {
				op.Val = query.NullValue()
			}
		} else if dc != nil && op.RowCol != nil && op.RowCol.Type == collections.RowColJSON && op.RowCol.ArrayElementType == "" {
			v, err := evalDMLExprForDocJSON(ctx, a.Value, params, mgr)
			if err != nil {
				return nil, err
			}
			op.Val = v
		} else {
			v, err := evalDMLExprContext(ctx, a.Value, params, mgr)
			if err != nil {
				return nil, err
			}
			op.Val = v
		}
		ops = append(ops, op)
	}
	if err := validateUpdateOpsEnumColumns(ctx, mgr, table, ops); err != nil {
		return nil, err
	}
	for i := range ops {
		if err := normalizeUpdateOpUUIDValue(&ops[i]); err != nil {
			return nil, err
		}
	}
	if schema == nil {
		hasCustomPath := metaHasCustomColumnJSONPath(meta)
		var effPaths []string
		if hasCustomPath {
			effPaths = make([]string, 0, len(ops))
		}
		for i := range ops {
			logicalTarget := ops[i].Path
			effPath := logicalTarget
			if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, logicalTarget); ok {
				if ops[i].Kind == updateOpInc && mgr != nil && table != "" {
					if !enumColsLoaded {
						loaded, lErr := loadTableEnumColumnsCtx(ctx, mgr, table)
						if lErr != nil {
							return nil, lErr
						}
						enumCols = loaded
						enumColsLoaded = true
					}
					if ut, hasUT := enumCols[logicalTarget]; hasUT && ut.Kind == UserTypeDomain {
						return nil, fmt.Errorf("%w: numeric increment on DOMAIN column %q with custom PATH is not supported", ErrUnsupportedSQL, logicalTarget)
					}
				}
				effPath = mappedPath
			} else if hasCustomPath {
				if err := checkUndeclaredWriteTargetAgainstCustomJSONPaths(meta, logicalTarget); err != nil {
					return nil, err
				}
			}
			if hasCustomPath {
				if err := checkOverlappingResolvedWritePath(effPaths, effPath); err != nil {
					return nil, err
				}
				effPaths = append(effPaths, effPath)
			}
			ops[i].Path = effPath
		}
	}
	for _, op := range ops {
		if op.Kind == updateOpSet && op.RowCol != nil && op.DefaultCol == nil {
			if dc != nil && op.Val.IsNullOrMissing() && !op.RowCol.Nullable {
				// Defer NOT NULL enforcement until an existing row is selected
				// so zero-row UPDATEs succeed without SQLSTATE 23502.
				continue
			}
			if dc != nil && op.RowCol.Type == collections.RowColJSON && op.RowCol.ArrayElementType == "" && !op.RowCol.Nullable &&
				(op.Val.Kind == query.KindString || op.Val.Kind == query.KindBytes) && bytes.Equal(bytes.TrimSpace(op.Val.Bytes), []byte("null")) {
				continue
			}
			if dc != nil {
				if err := checkDocUpdateOpIntBounds(op); err != nil {
					return nil, err
				}
			}
			if !op.IsVec && !op.Val.IsNullOrMissing() &&
				((op.RowCol.Type == collections.RowColString && op.Val.Kind == query.KindString) ||
					(op.RowCol.Type == collections.RowColBytes && op.Val.Kind == query.KindBytes)) {
				continue
			}
			if _, err := buildTemplateV1PatchForRowColumn(op); err != nil {
				if dc != nil {
					return nil, wrapDocNotNullErr(err, op.RowCol.Name)
				}
				return nil, err
			}
		}
	}
	return ops, nil
}

func buildTemplateV1PatchForRowColumn(op compiledUpdateOp) (collections.TemplateV1FieldPatch, error) {
	col := *op.RowCol
	if op.IsVec {
		if col.Type != collections.RowColFloat32Vector {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", col.Type, col.Name)
		}
		if op.Vec == nil {
			if !col.Nullable {
				return collections.TemplateV1FieldPatch{}, errDocNotNullViolation(col.Name)
			}
			return collections.PatchSetNull(op.Path), nil
		}
		if len(op.Vec) == 0 {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
		}
		for i, elem := range op.Vec {
			f := float64(elem)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector[%d] must be finite", col.Name, i)
			}
		}
		return collections.PatchSetFloat32Vector(op.Path, append([]float32(nil), op.Vec...)), nil
	}
	if op.Val.IsNullOrMissing() {
		if !col.Nullable {
			return collections.TemplateV1FieldPatch{}, errDocNotNullViolation(col.Name)
		}
		return collections.PatchSetNull(op.Path), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		switch op.Val.Kind {
		case query.KindInt64:
			return collections.PatchSetInt64(op.Path, op.Val.I64), nil
		case query.KindUint64:
			if op.Val.U64 > math.MaxInt64 {
				return collections.TemplateV1FieldPatch{}, schemaErr("22003", "treedb/sql: column %q int64 overflow", col.Name)
			}
			return collections.PatchSetInt64(op.Path, int64(op.Val.U64)), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires int64", col.Name)
		}
	case collections.RowColUint64:
		switch op.Val.Kind {
		case query.KindUint64:
			return collections.PatchSetUint64(op.Path, op.Val.U64), nil
		case query.KindInt64:
			if op.Val.I64 < 0 {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires non-negative uint64", col.Name)
			}
			return collections.PatchSetUint64(op.Path, uint64(op.Val.I64)), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires uint64", col.Name)
		}
	case collections.RowColFloat64:
		switch op.Val.Kind {
		case query.KindFloat64:
			if math.IsNaN(op.Val.F64) || math.IsInf(op.Val.F64, 0) {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float64 must be finite", col.Name)
			}
			return collections.PatchSetFloat64(op.Path, op.Val.F64), nil
		case query.KindInt64:
			return collections.PatchSetFloat64(op.Path, float64(op.Val.I64)), nil
		case query.KindUint64:
			return collections.PatchSetFloat64(op.Path, float64(op.Val.U64)), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires float64", col.Name)
		}
	case collections.RowColBool:
		if op.Val.Kind != query.KindBool {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires bool", col.Name)
		}
		return collections.PatchSetBool(op.Path, op.Val.Bool), nil
	case collections.RowColString:
		if op.Val.Kind != query.KindString {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires string", col.Name)
		}
		return collections.PatchSetString(op.Path, op.Val.AsString()), nil
	case collections.RowColBytes:
		switch op.Val.Kind {
		case query.KindBytes:
			return collections.PatchSetBytes(op.Path, append([]byte(nil), op.Val.Bytes...)), nil
		case query.KindString:
			decoded, err := decodeSQLBytesString(col.Name, op.Val.AsString())
			if err != nil {
				return collections.TemplateV1FieldPatch{}, err
			}
			return collections.PatchSetBytes(op.Path, decoded), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires bytes", col.Name)
		}
	case collections.RowColJSON:
		if col.ArrayElementType != "" {
			rv, err := evalArrayColRowValue(op.Val, col)
			if err != nil {
				return collections.TemplateV1FieldPatch{}, err
			}
			if rv.IsNull {
				return collections.PatchSetNull(op.Path), nil
			}
			return collections.PatchSetRawJSON(op.Path, rv.Bytes), nil
		}
		switch op.Val.Kind {
		case query.KindString, query.KindBytes:
			trimmed := bytes.TrimSpace(op.Val.Bytes)
			if len(trimmed) == 0 || !json.Valid(trimmed) {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires valid JSON", col.Name)
			}
			if bytes.Equal(trimmed, []byte("null")) {
				if !col.Nullable {
					return collections.TemplateV1FieldPatch{}, errDocNotNullViolation(col.Name)
				}
				return collections.PatchSetNull(op.Path), nil
			}
			return collections.PatchSetRawJSON(op.Path, append([]byte(nil), trimmed...)), nil
		default:
			sanitized, _ := sanitizeForJSON(queryValueToGo(op.Val))
			raw, err := json.Marshal(sanitized)
			if err != nil {
				return collections.TemplateV1FieldPatch{}, err
			}
			return collections.PatchSetRawJSON(op.Path, raw), nil
		}
	case collections.RowColFloat32Vector:
		switch op.Val.Kind {
		case query.KindArray:
			if len(op.Val.Elems) == 0 {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
			}
			vec := make([]float32, len(op.Val.Elems))
			for i, e := range op.Val.Elems {
				f, ok := e.AsFloat64()
				if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
					return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires finite numeric float32 vector elements", col.Name)
				}
				vec[i] = float32(f)
			}
			return collections.PatchSetFloat32Vector(op.Path, vec), nil
		case query.KindString, query.KindBytes:
			vec, err := parseFloat32VectorJSON(string(op.Val.Bytes))
			if err != nil {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires float32 vector: %w", col.Name, err)
			}
			if len(vec) == 0 {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
			}
			for i, elem := range vec {
				f := float64(elem)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector[%d] must be finite", col.Name, i)
				}
			}
			return collections.PatchSetFloat32Vector(op.Path, vec), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires float32 vector", col.Name)
		}
	default:
		return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
	}
}

func buildTemplateV1Patches(ops []compiledUpdateOp) ([]collections.TemplateV1FieldPatch, error) {
	if len(ops) == 0 {
		return nil, nil
	}
	return buildTemplateV1PatchesInto(make([]collections.TemplateV1FieldPatch, 0, len(ops)), ops)
}

func buildTemplateV1PatchesInto(dst []collections.TemplateV1FieldPatch, ops []compiledUpdateOp) ([]collections.TemplateV1FieldPatch, error) {
	patches := dst[:0]
	if cap(patches) < len(ops) {
		patches = make([]collections.TemplateV1FieldPatch, 0, len(ops))
	}
	for _, op := range ops {
		switch op.Kind {
		case updateOpInc:
			if op.IsFloat {
				patches = append(patches, collections.PatchIncFloat64(op.Path, op.DeltaF64))
			} else {
				patches = append(patches, collections.PatchIncInt64(op.Path, op.DeltaI64))
			}
		case updateOpUnset:
			patches = append(patches, collections.PatchUnset(op.Path))
		case updateOpSet:
			if op.RowCol != nil {
				p, err := buildTemplateV1PatchForRowColumn(op)
				if err != nil {
					return nil, err
				}
				patches = append(patches, p)
				continue
			}
			if op.IsVec {
				if op.Vec == nil {
					patches = append(patches, collections.PatchSetNull(op.Path))
				} else if len(op.Vec) > 0 {
					patches = append(patches, collections.PatchSetFloat32Vector(op.Path, append([]float32(nil), op.Vec...)))
				} else {
					patches = append(patches, collections.PatchSetRawJSON(op.Path, []byte("[]")))
				}
				continue
			}
			switch op.Val.Kind {
			case query.KindNull, query.KindMissing:
				patches = append(patches, collections.PatchSetNull(op.Path))
			case query.KindBool:
				patches = append(patches, collections.PatchSetBool(op.Path, op.Val.Bool))
			case query.KindInt64:
				patches = append(patches, collections.PatchSetInt64(op.Path, op.Val.I64))
			case query.KindUint64:
				patches = append(patches, collections.PatchSetUint64(op.Path, op.Val.U64))
			case query.KindFloat64:
				patches = append(patches, collections.PatchSetFloat64(op.Path, op.Val.F64))
			case query.KindString:
				patches = append(patches, collections.PatchSetString(op.Path, op.Val.AsString()))
			case query.KindBytes:
				patches = append(patches, collections.PatchSetBytes(op.Path, append([]byte(nil), op.Val.Bytes...)))
			default:
				raw, err := json.Marshal(queryValueToGo(op.Val))
				if err != nil {
					return nil, err
				}
				patches = append(patches, collections.PatchSetRawJSON(op.Path, raw))
			}
		}
	}
	return patches, nil
}

func canUseBSONSet(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind != updateOpSet {
			return false
		}
		if strings.Contains(op.Path, ".") {
			return false
		}
		if op.IsVec {
			return false
		}
		if op.RowCol != nil {
			if !op.RowCol.Nullable && op.Val.IsNullOrMissing() {
				return false
			}
			switch op.RowCol.Type {
			case collections.RowColJSON, collections.RowColFloat64, collections.RowColFloat32Vector, collections.RowColBytes:
				return false
			}
		}
	}
	return len(ops) > 0
}

func buildBSONSetFields(ops []compiledUpdateOp) ([]collections.BSONSetField, error) {
	fields := make([]collections.BSONSetField, len(ops))
	for i, op := range ops {
		if op.Val.IsNullOrMissing() {
			if op.RowCol != nil && !op.RowCol.Nullable {
				return nil, errDocNotNullViolation(op.RowCol.Name)
			}
			fields[i] = collections.BSONSetField{
				Key:   op.Path,
				Value: bson.RawValue{Type: bson.TypeNull},
			}
			continue
		}
		converted, err := convertJSONNumbersForBSON(sanitizeForBSON(queryValueToGo(op.Val)))
		if err != nil {
			return nil, err
		}
		t, raw, err := bson.MarshalValue(converted)
		if err != nil {
			return nil, err
		}
		fields[i] = collections.BSONSetField{
			Key:   op.Path,
			Value: bson.RawValue{Type: t, Value: raw},
		}
	}
	return fields, nil
}

func applyUpdateSingle(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	format collections.DocumentFormat,
	id []byte,
	ops []compiledUpdateOp,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	domChecks, err := loadDocDomainIncChecks(ctx, mgr, col, ops)
	if err != nil {
		return 0, stats, err
	}
	switch format {
	case collections.DocumentFormatTemplateV1:
		if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
			return applyUpdateSingleWithGeneratedCols(ctx, mgr, col, format, id, ops)
		}
		if hasUint64DocIncOp(ops) || len(domChecks) > 0 {
			results, err := applyTemplateV1JSONUpdateBatch(ctx, mgr, col, [][]byte{id}, ops, domChecks)
			if err != nil {
				return 0, stats, err
			}
			stats.JSONPatchUsed++
			if len(results) > 0 && results[0].Matched {
				return 1, stats, nil
			}
			return 0, stats, nil
		}
		hasNotNullSet := false
		for _, op := range ops {
			if op.Kind == updateOpSet && op.RowCol != nil && !op.RowCol.Nullable && op.DefaultCol == nil {
				if op.Val.IsNullOrMissing() || (op.RowCol.Type == collections.RowColJSON && op.RowCol.ArrayElementType == "" &&
					(op.Val.Kind == query.KindString || op.Val.Kind == query.KindBytes) && bytes.Equal(bytes.TrimSpace(op.Val.Bytes), []byte("null"))) {
					hasNotNullSet = true
					break
				}
			}
		}
		if hasIncOp(ops) || hasDeferredDefaultOps(ops) || hasNotNullSet {
			filteredOps, found, err := filterTemplateV1IncOpsForDoc(col, id, ops)
			if err != nil {
				return 0, stats, err
			}
			if !found {
				return 0, stats, nil
			}
			if len(filteredOps) == 0 {
				// All ops were increments on NULL/missing fields; SQL NULL + delta = NULL.
				return 1, stats, nil
			}
			if hasDeferredDefaultOps(filteredOps) {
				filteredOps, err = materializeDeferredDefaultOps(ctx, mgr, col.Meta().Name, filteredOps)
				if err != nil {
					return 0, stats, err
				}
			}
			ops = filteredOps
		}
		patches, err := buildTemplateV1Patches(ops)
		if err != nil {
			return 0, stats, err
		}
		matched, _, pstats, err := col.UpdateTemplateV1PatchChecked(id, patches)
		stats.TemplateV1PatchStats = pstats
		if err != nil {
			return 0, stats, wrapDocIntRangeErr(err)
		}
		if matched {
			return 1, stats, nil
		}
		return 0, stats, nil

	case collections.DocumentFormatBSON:
		if hasDeferredDefaultOps(ops) {
			if _, found, err := col.GetInto(id, nil); err != nil {
				return 0, stats, err
			} else if !found {
				return 0, stats, nil
			}
			var err error
			ops, err = materializeDeferredDefaultOps(ctx, mgr, col.Meta().Name, ops)
			if err != nil {
				return 0, stats, err
			}
		}
		if canUseBSONSet(ops) {
			fields, err := buildBSONSetFields(ops)
			if err != nil {
				return 0, stats, err
			}
			matched, _, err := col.UpdateBSONSet(id, fields)
			if err != nil {
				return 0, stats, err
			}
			stats.BSONSetUsed++
			if matched {
				return 1, stats, nil
			}
			return 0, stats, nil
		}
		matched, _, err := col.Update(id, func(current []byte) ([]byte, bool, error) {
			return patchBSONDocumentWithDomainChecks(ctx, current, ops, domChecks)
		})
		if err != nil {
			return 0, stats, err
		}
		if matched {
			return 1, stats, nil
		}
		return 0, stats, nil

	default:
		if hasDeferredDefaultOps(ops) {
			if _, found, err := col.GetInto(id, nil); err != nil {
				return 0, stats, err
			} else if !found {
				return 0, stats, nil
			}
			var err error
			ops, err = materializeDeferredDefaultOps(ctx, mgr, col.Meta().Name, ops)
			if err != nil {
				return 0, stats, err
			}
		}
		matched, _, err := col.Update(id, func(current []byte) ([]byte, bool, error) {
			return patchJSONDocumentWithDomainChecks(ctx, current, ops, domChecks)
		})
		if err != nil {
			return 0, stats, err
		}
		stats.JSONPatchUsed++
		if matched {
			return 1, stats, nil
		}
		return 0, stats, nil
	}
}

func buildTemplateV1UpdateItems(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	ids [][]byte,
	ops []compiledUpdateOp,
) ([]collections.TemplateV1PatchBatchItem, int64, error) {
	items := make([]collections.TemplateV1PatchBatchItem, 0, len(ids))
	var noopMatched int64
	colName := col.Meta().Name
	for _, id := range ids {
		filteredOps, found, err := filterTemplateV1IncOpsForDoc(col, id, ops)
		if err != nil {
			return nil, 0, err
		}
		if !found {
			continue
		}
		if len(filteredOps) == 0 {
			noopMatched++
			continue
		}
		if hasDeferredDefaultOps(filteredOps) {
			filteredOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, filteredOps)
			if err != nil {
				return nil, 0, err
			}
		}
		patches, err := buildTemplateV1Patches(filteredOps)
		if err != nil {
			return nil, 0, err
		}
		items = append(items, collections.TemplateV1PatchBatchItem{
			DocumentID: id,
			Patches:    patches,
		})
	}
	return items, noopMatched, nil
}

type docDomainCheckKey struct {
	path   string
	utName string
}

func appendUniqueDocDomainIncChecks(dst []docDomainIncCheck, seen map[docDomainCheckKey]struct{}, src []docDomainIncCheck) []docDomainIncCheck {
	for _, ck := range src {
		var utName string
		if ck.ut != nil {
			utName = ck.ut.Name
		}
		key := docDomainCheckKey{path: ck.op.Path, utName: utName}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		dst = append(dst, ck)
	}
	return dst
}

func applyUpdateMultiRowAtomic(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	format collections.DocumentFormat,
	ids [][]byte,
	allOps [][]compiledUpdateOp,
) (int64, UpdateStats, error) {
	if format == collections.DocumentFormatTemplateV1 && len(ids) > 1 {
		if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
			return applyUpdateMultiRowWithGeneratedCols(ctx, mgr, col, format, ids, allOps)
		}
		var (
			stats     UpdateStats
			domChecks []docDomainIncCheck
			seenDom   map[docDomainCheckKey]struct{}
		)
		needLockedJSON := false
		for _, rowOps := range allOps {
			if hasUint64DocIncOp(rowOps) {
				needLockedJSON = true
			}
			rowDC, dcErr := loadDocDomainIncChecks(ctx, mgr, col, rowOps)
			if dcErr != nil {
				return 0, stats, dcErr
			}
			if len(rowDC) > 0 {
				needLockedJSON = true
				if seenDom == nil {
					seenDom = make(map[docDomainCheckKey]struct{}, len(rowDC))
				}
				domChecks = appendUniqueDocDomainIncChecks(domChecks, seenDom, rowDC)
			}
		}
		if needLockedJSON {
			results, err := applyTemplateV1JSONUpdateBatchPerRow(ctx, mgr, col, ids, allOps, domChecks)
			if err != nil {
				return 0, stats, err
			}
			stats.JSONPatchUsed += int64(len(ids))
			stats.ChunksExecuted = 1
			var matched int64
			for _, r := range results {
				if r.Matched {
					matched++
				}
			}
			return matched, stats, nil
		}
		items := make([]collections.TemplateV1PatchBatchItem, 0, len(ids))
		var noopMatched int64
		colName := col.Meta().Name
		for i, id := range ids {
			if err := ctx.Err(); err != nil {
				return 0, stats, err
			}
			rowOps := allOps[i]
			if hasIncOp(rowOps) || hasDeferredDefaultOps(rowOps) {
				filteredOps, found, err := filterTemplateV1IncOpsForDoc(col, id, rowOps)
				if err != nil {
					return 0, stats, err
				}
				if !found {
					continue
				}
				if len(filteredOps) == 0 {
					noopMatched++
					continue
				}
				if hasDeferredDefaultOps(filteredOps) {
					filteredOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, filteredOps)
					if err != nil {
						return 0, stats, err
					}
				}
				rowOps = filteredOps
			}
			patches, err := buildTemplateV1Patches(rowOps)
			if err != nil {
				return 0, stats, err
			}
			items = append(items, collections.TemplateV1PatchBatchItem{
				DocumentID: id,
				Patches:    patches,
			})
		}
		if len(items) == 0 {
			return noopMatched, stats, nil
		}
		results, pstats, err := col.UpdateTemplateV1PatchBatchChecked(items)
		stats.TemplateV1PatchStats = pstats
		stats.ChunksExecuted = 1
		if err != nil {
			return 0, stats, wrapDocIntRangeErr(err)
		}
		matched := noopMatched
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil
	}
	if format != collections.DocumentFormatTemplateV1 && len(ids) > 1 && mgr != nil {
		var stats UpdateStats
		colName := col.Meta().Name
		tx, err := mgr.BeginTransaction()
		if err != nil {
			return 0, stats, err
		}
		var totalAffected int64
		for i, id := range ids {
			if err := ctx.Err(); err != nil {
				_ = tx.Abort()
				return 0, stats, err
			}
			var (
				matched bool
				uErr    error
			)
			rowOps := allOps[i]
			if hasDeferredDefaultOps(rowOps) {
				rowOps, uErr = materializeDeferredDefaultOps(ctx, mgr, colName, rowOps)
				if uErr != nil {
					_ = tx.Abort()
					return 0, stats, uErr
				}
			}
			rowDomChecks, dcErr := loadDocDomainIncChecks(ctx, mgr, col, rowOps)
			if dcErr != nil {
				_ = tx.Abort()
				return 0, stats, dcErr
			}
			if format == collections.DocumentFormatBSON {
				matched, _, uErr = tx.Update(colName, id, func(current []byte) ([]byte, bool, error) {
					return patchBSONDocumentWithDomainChecks(ctx, current, rowOps, rowDomChecks)
				})
			} else {
				matched, _, uErr = tx.Update(colName, id, func(current []byte) ([]byte, bool, error) {
					return patchJSONDocumentWithDomainChecks(ctx, current, rowOps, rowDomChecks)
				})
				if uErr == nil {
					stats.JSONPatchUsed++
				}
			}
			if uErr != nil {
				_ = tx.Abort()
				return 0, stats, uErr
			}
			if matched {
				totalAffected++
			}
		}
		if err := tx.Commit(ctx); err != nil {
			_ = tx.Abort()
			return 0, stats, err
		}
		stats.ChunksExecuted = 1
		return totalAffected, stats, nil
	}
	var stats UpdateStats
	var totalAffected int64
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return totalAffected, stats, err
		}
		affected, st, err := applyUpdateSingle(ctx, mgr, col, format, id, allOps[i])
		stats.add(st)
		totalAffected += affected
		if err != nil {
			return totalAffected, stats, err
		}
	}
	return totalAffected, stats, nil
}

func applyUpdateTemplateV1VolatileDefaults(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	ids [][]byte,
	ops []compiledUpdateOp,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	domChecks, err := loadDocDomainIncChecks(ctx, mgr, col, ops)
	if err != nil {
		return 0, stats, err
	}
	if hasUint64DocIncOp(ops) || len(domChecks) > 0 {
		results, err := applyTemplateV1JSONUpdateBatch(ctx, mgr, col, ids, ops, domChecks)
		if err != nil {
			return 0, stats, err
		}
		stats.JSONPatchUsed += int64(len(ids))
		stats.ChunksExecuted = 1
		var matched int64
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil
	}
	items, noopMatched, err := buildTemplateV1UpdateItems(ctx, mgr, col, ids, ops)
	if err != nil {
		return 0, stats, err
	}
	if len(items) == 0 {
		return noopMatched, stats, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, stats, err
	}
	results, pstats, err := col.UpdateTemplateV1PatchBatchChecked(items)
	stats.TemplateV1PatchStats = pstats
	stats.ChunksExecuted = 1
	if err != nil {
		return 0, stats, wrapDocIntRangeErr(err)
	}
	matched := noopMatched
	for _, r := range results {
		if r.Matched {
			matched++
		}
	}
	return matched, stats, nil
}

func applyUpdateChunk(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	format collections.DocumentFormat,
	ids [][]byte,
	ops []compiledUpdateOp,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	domChecks, err := loadDocDomainIncChecks(ctx, mgr, col, ops)
	if err != nil {
		return 0, stats, err
	}
	switch format {
	case collections.DocumentFormatTemplateV1:
		if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
			return applyUpdateChunkWithGeneratedCols(ctx, mgr, col, format, ids, ops)
		}
		if hasUint64DocIncOp(ops) || len(domChecks) > 0 {
			results, err := applyTemplateV1JSONUpdateBatch(ctx, mgr, col, ids, ops, domChecks)
			if err != nil {
				return 0, stats, err
			}
			stats.JSONPatchUsed += int64(len(ids))
			var matched int64
			for _, r := range results {
				if r.Matched {
					matched++
				}
			}
			return matched, stats, nil
		}
		var items []collections.TemplateV1PatchBatchItem
		var noopMatched int64
		if hasIncOp(ops) || hasDeferredDefaultOps(ops) {
			var err error
			items, noopMatched, err = buildTemplateV1UpdateItems(ctx, mgr, col, ids, ops)
			if err != nil {
				return 0, stats, err
			}
		} else {
			patches, err := buildTemplateV1Patches(ops)
			if err != nil {
				return 0, stats, err
			}
			items = make([]collections.TemplateV1PatchBatchItem, len(ids))
			for i, id := range ids {
				items[i] = collections.TemplateV1PatchBatchItem{
					DocumentID: id,
					Patches:    patches,
				}
			}
		}
		if len(items) == 0 {
			return noopMatched, stats, nil
		}
		results, pstats, err := col.UpdateTemplateV1PatchBatchChecked(items)
		stats.TemplateV1PatchStats = pstats
		if err != nil {
			return 0, stats, wrapDocIntRangeErr(err)
		}
		matched := noopMatched
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil

	case collections.DocumentFormatBSON:
		colName := col.Meta().Name
		volatile := hasVolatileDefaultOps(ops)
		if !volatile && hasDeferredDefaultOps(ops) {
			var err error
			ops, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
			if err != nil {
				return 0, stats, err
			}
		}
		if !volatile && canUseBSONSet(ops) {
			fields, err := buildBSONSetFields(ops)
			if err != nil {
				return 0, stats, err
			}
			bItems := make([]collections.BSONSetUpdateBatchItem, len(ids))
			for i, id := range ids {
				bItems[i] = collections.BSONSetUpdateBatchItem{
					DocumentID: id,
					Fields:     fields,
				}
			}
			results, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(bItems)
			if err != nil {
				return 0, stats, err
			}
			if batched {
				stats.BSONSetUsed += int64(len(ids))
				var matched int64
				for _, r := range results {
					if r.Matched {
						matched++
					}
				}
				return matched, stats, nil
			}
			// Fall through to atomic UpdateBatch when secondary unique indexes change.
		}
		items := make([]collections.UpdateBatchItem, len(ids))
		for i, id := range ids {
			items[i] = collections.UpdateBatchItem{
				DocumentID: id,
				Update: func(current []byte) ([]byte, bool, error) {
					rowOps := ops
					if volatile {
						var err error
						rowOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
						if err != nil {
							return nil, false, err
						}
					}
					return patchBSONDocumentWithDomainChecks(ctx, current, rowOps, domChecks)
				},
			}
		}
		results, err := col.UpdateBatch(items)
		if err != nil {
			return 0, stats, err
		}
		var matched int64
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil

	default:
		colName := col.Meta().Name
		volatile := hasVolatileDefaultOps(ops)
		if !volatile && hasDeferredDefaultOps(ops) {
			var err error
			ops, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
			if err != nil {
				return 0, stats, err
			}
		}
		items := make([]collections.UpdateBatchItem, len(ids))
		for i, id := range ids {
			items[i] = collections.UpdateBatchItem{
				DocumentID: id,
				Update: func(current []byte) ([]byte, bool, error) {
					rowOps := ops
					if volatile {
						var err error
						rowOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
						if err != nil {
							return nil, false, err
						}
					}
					return patchJSONDocumentWithDomainChecks(ctx, current, rowOps, domChecks)
				},
			}
		}
		results, err := col.UpdateBatch(items)
		if err != nil {
			return 0, stats, err
		}
		stats.JSONPatchUsed += int64(len(ids))
		var matched int64
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil
	}
}

func patchJSONDocument(current []byte, ops []compiledUpdateOp) ([]byte, bool, error) {
	return patchJSONDocumentWithDomainChecks(context.Background(), current, ops, nil)
}

func patchJSONDocumentVerified(current []byte, ops []compiledUpdateOp) ([]byte, bool, bool, error) {
	return patchJSONDocumentWithDomainChecksVerified(context.Background(), current, ops, nil)
}

func byteSlicesOverlap(a, b []byte) bool {
	if cap(a) == 0 || cap(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	aEnd := aStart + uintptr(cap(a))
	bEnd := bStart + uintptr(cap(b))
	return aStart < bEnd && bStart < aEnd
}

func patchJSONDocumentVerifiedInto(dst, current []byte, ops []compiledUpdateOp) ([]byte, bool, bool, error) {
	return patchJSONDocumentWithDomainChecksVerifiedInto(dst, context.Background(), current, ops, nil)
}

type flatJSONField struct {
	ks, ke int
	vs, ve int
	kind   byte // 's' string, 'n' number, 't' true, 'f' false, 'z' null
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func isJSONSafePlainASCII(b []byte) bool {
	for _, c := range b {
		if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return false
		}
	}
	return true
}

func scanFlatJSONString(b []byte, i int) (start, end, next int, ok bool) {
	if i >= len(b) || b[i] != '"' {
		return 0, 0, 0, false
	}
	start = i + 1
	hasNonASCII := false
	for j := start; j < len(b); j++ {
		c := b[j]
		if c == '"' {
			if hasNonASCII && !utf8.Valid(b[start:j]) {
				return 0, 0, 0, false
			}
			return start, j, j + 1, true
		}
		if c < 0x20 || c == '\\' {
			return 0, 0, 0, false
		}
		if c >= 0x80 {
			hasNonASCII = true
		}
	}
	return 0, 0, 0, false
}

func scanFlatJSONNumber(b []byte, i int) (int, bool) {
	n := len(b)
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return 0, false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		i++
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return 0, false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return 0, false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return 0, false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i, true
}

func scanFlatJSONValue(b []byte, i int) (kind byte, start, end, next int, ok bool) {
	if i >= len(b) {
		return 0, 0, 0, 0, false
	}
	switch b[i] {
	case '"':
		s, e, nx, valid := scanFlatJSONString(b, i)
		return 's', s, e, nx, valid
	case 't':
		if i+4 <= len(b) && string(b[i:i+4]) == "true" {
			return 't', i, i + 4, i + 4, true
		}
	case 'f':
		if i+5 <= len(b) && string(b[i:i+5]) == "false" {
			return 'f', i, i + 5, i + 5, true
		}
	case 'n':
		if i+4 <= len(b) && string(b[i:i+4]) == "null" {
			return 'z', i, i + 4, i + 4, true
		}
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		e, valid := scanFlatJSONNumber(b, i)
		return 'n', i, e, e, valid
	}
	return 0, 0, 0, 0, false
}

// scanFlatJSONFields validates and indexes a flat JSON object (scalar values
// only, unescaped strings, valid UTF-8, no duplicate keys, no trailing bytes)
// into dst without allocating. Returns ok=false on any unsupported construct or
// syntax error so callers fall back to json.NewDecoder with UseNumber().
func scanFlatJSONFields(current []byte, dst []flatJSONField) ([]flatJSONField, bool) {
	i := skipJSONWS(current, 0)
	if i >= len(current) || current[i] != '{' {
		return nil, false
	}
	i = skipJSONWS(current, i+1)
	if i >= len(current) {
		return nil, false
	}
	n := 0
	if current[i] == '}' {
		if skipJSONWS(current, i+1) != len(current) {
			return nil, false
		}
		return dst[:0], true
	}
	for {
		if n >= len(dst) {
			return nil, false
		}
		ks, ke, next, ok := scanFlatJSONString(current, i)
		if !ok {
			return nil, false
		}
		keyBytes := current[ks:ke]
		for j := 0; j < n; j++ {
			prev := dst[j]
			if bytes.Equal(current[prev.ks:prev.ke], keyBytes) {
				return nil, false
			}
		}
		i = skipJSONWS(current, next)
		if i >= len(current) || current[i] != ':' {
			return nil, false
		}
		i = skipJSONWS(current, i+1)
		kind, vs, ve, vnext, ok := scanFlatJSONValue(current, i)
		if !ok {
			return nil, false
		}
		dst[n] = flatJSONField{ks: ks, ke: ke, vs: vs, ve: ve, kind: kind}
		n++
		i = skipJSONWS(current, vnext)
		if i >= len(current) {
			return nil, false
		}
		if current[i] == '}' {
			if skipJSONWS(current, i+1) != len(current) {
				return nil, false
			}
			return dst[:n], true
		}
		if current[i] != ',' {
			return nil, false
		}
		i = skipJSONWS(current, i+1)
	}
}

func canSpliceFlatJSONOps(ops []compiledUpdateOp) bool {
	if len(ops) > 32 {
		return false
	}
	for i := range ops {
		op := &ops[i]
		if op.IsVec || strings.IndexByte(op.Path, '.') >= 0 || !isJSONSafePlainASCII([]byte(op.Path)) {
			return false
		}
		for j := i + 1; j < len(ops); j++ {
			if ops[j].Path == op.Path {
				return false
			}
		}
		switch op.Kind {
		case updateOpSet:
			if op.RowCol != nil {
				switch op.RowCol.Type {
				case collections.RowColJSON, collections.RowColBytes, collections.RowColFloat32Vector, collections.RowColFloat64:
					return false
				}
			}
			switch op.Val.Kind {
			case query.KindMissing, query.KindNull, query.KindBool, query.KindInt64, query.KindUint64:
			case query.KindString:
				if !isJSONSafePlainASCII(op.Val.Bytes) {
					return false
				}
			default:
				return false
			}
		case updateOpInc:
			if op.IsFloat {
				return false
			}
			if op.RowCol != nil && op.RowCol.Type == collections.RowColFloat64 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func needsJSONMarshalEscape(b []byte) bool {
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c == '<' || c == '>' || c == '&' {
			return true
		}
		if c == 0xe2 && i+2 < len(b) && b[i+1] == 0x80 && (b[i+2] == 0xa8 || b[i+2] == 0xa9) {
			return true
		}
	}
	return false
}

func checkDocSignedIncInt64OK(op compiledUpdateOp, v int64) bool {
	if op.RowCol == nil {
		return true
	}
	switch op.RowCol.Type {
	case collections.RowColInt64:
		return checkDocIntWidthBounds(*op.RowCol, v) == nil
	case collections.RowColUint64:
		return v >= 0
	}
	return true
}

func checkDocSignedIncUint64OK(op compiledUpdateOp, v uint64) bool {
	if op.RowCol == nil {
		return true
	}
	if op.RowCol.Type == collections.RowColInt64 {
		return v <= math.MaxInt64 && checkDocIntWidthBounds(*op.RowCol, int64(v)) == nil
	}
	return true
}

func encodeFlatJSONQueryIncResult(dst []byte, v query.Value, op compiledUpdateOp) ([]byte, bool) {
	switch v.Kind {
	case query.KindInt64:
		if !checkDocSignedIncInt64OK(op, v.I64) {
			return dst, false
		}
		return strconv.AppendInt(dst, v.I64, 10), true
	case query.KindUint64:
		if !checkDocSignedIncUint64OK(op, v.U64) {
			return dst, false
		}
		return strconv.AppendUint(dst, v.U64, 10), true
	default:
		return dst, false
	}
}

func encodeFlatJSONUint64Inc(dst []byte, u uint64, op compiledUpdateOp) ([]byte, bool) {
	if op.IsUint {
		v, err := applyExactSignedMagInc(false, u, op)
		if err != nil {
			return dst, false
		}
		return encodeFlatJSONQueryIncResult(dst, v, op)
	}
	if op.DeltaI64 >= 0 {
		d := uint64(op.DeltaI64)
		if u <= math.MaxUint64-d {
			next := u + d
			if !checkDocSignedIncUint64OK(op, next) {
				return dst, false
			}
			return strconv.AppendUint(dst, next, 10), true
		}
		return dst, false
	}
	mag := uint64(-(op.DeltaI64 + 1)) + 1
	if u >= mag {
		next := u - mag
		if !checkDocSignedIncUint64OK(op, next) {
			return dst, false
		}
		return strconv.AppendUint(dst, next, 10), true
	}
	next := int64(u) + op.DeltaI64
	if !checkDocSignedIncInt64OK(op, next) {
		return dst, false
	}
	return strconv.AppendInt(dst, next, 10), true
}

func encodeFlatJSONInc(dst []byte, valBytes []byte, op compiledUpdateOp) ([]byte, bool) {
	if i, iErr := strconv.ParseInt(string(valBytes), 10, 64); iErr == nil {
		if op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 && !op.IsUint && i >= 0 {
			return encodeFlatJSONUint64Inc(dst, uint64(i), op)
		}
		if !op.IsUint {
			d := op.DeltaI64
			if (d > 0 && i > math.MaxInt64-d) || (d < 0 && i < math.MinInt64-d) {
				return dst, false
			}
			next := i + d
			if !checkDocSignedIncInt64OK(op, next) {
				return dst, false
			}
			return strconv.AppendInt(dst, next, 10), true
		}
		curNeg := i < 0
		var curMag uint64
		if curNeg {
			curMag = uint64(-(i + 1)) + 1
		} else {
			curMag = uint64(i)
		}
		v, err := applyExactSignedMagInc(curNeg, curMag, op)
		if err != nil {
			return dst, false
		}
		return encodeFlatJSONQueryIncResult(dst, v, op)
	}
	if u, uErr := strconv.ParseUint(string(valBytes), 10, 64); uErr == nil {
		return encodeFlatJSONUint64Inc(dst, u, op)
	}
	return dst, false
}

// trySpliceFlatJSONFields emits canonical compact JSON matching json.Marshal
// byte-for-byte on already-sorted, escape-free flat objects when every op
// targets an existing field without errors. It validates all fields, key
// ordering, escapes, and replacement encodings (computing the exact output
// length on the stack with typed int64/uint64 arithmetic) before allocating
// the output buffer once, so late fallbacks allocate zero bytes and
// shrinking/growing string replacements never over-allocate or reallocate.
func trySpliceFlatJSONFields(current []byte, fields []flatJSONField, ops []compiledUpdateOp) ([]byte, bool, bool) {
	out, changed, _, handled := trySpliceFlatJSONFieldsVerified(current, fields, ops)
	return out, changed, handled
}

func parseASCIIInt64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 || b[1] == '0' {
			return 0, false
		}
	}
	if len(b)-i > 1 && b[i] == '0' {
		return 0, false
	}
	var u uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if u > (limit-d)/10 {
			return 0, false
		}
		u = u*10 + d
	}
	if neg {
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	return int64(u), true
}

// tryFastFlatJSONGuardAndSingleIntInc performs a single-pass, stateless,
// goroutine-safe flat-JSON parse + optional simple signed-int64 guard check +
// single signed-int64 delta increment splice. Returns handled=false on any
// non-canonical, non-integer, narrow-width, or unsupported document shape so
// the caller falls back cleanly to the general SQL evaluator/patcher.
func tryFastFlatJSONGuardAndSingleIntInc(
	current []byte,
	guardCol string,
	hasGuard bool,
	guard sqlSimpleIntGuard,
	op compiledUpdateOp,
) ([]byte, bool, bool, error) {
	return tryFastFlatJSONGuardAndSingleIntIncInto(nil, current, guardCol, hasGuard, guard, op)
}

func tryFastFlatJSONGuardAndSingleIntIncInto(
	dst []byte,
	current []byte,
	guardCol string,
	hasGuard bool,
	guard sqlSimpleIntGuard,
	op compiledUpdateOp,
) ([]byte, bool, bool, error) {
	return tryFastFlatJSONGuardAndSingleIntIncIntoCore(dst, current, guardCol, hasGuard, guard, op, false)
}

func tryFastFlatJSONGuardAndSingleIntIncIntoCore(
	dst []byte,
	current []byte,
	guardCol string,
	hasGuard bool,
	guard sqlSimpleIntGuard,
	op compiledUpdateOp,
	skipNarrowCheck bool,
) ([]byte, bool, bool, error) {
	if op.Kind != updateOpInc || op.IsFloat || op.IsUint || op.DefaultCol != nil || op.RowCol == nil {
		return nil, false, false, nil
	}
	if op.RowCol.Type != collections.RowColInt64 || op.Path != op.RowCol.Name || op.Path == "" {
		return nil, false, false, nil
	}
	var fieldsBuf [16]flatJSONField
	fields, ok := scanFlatJSONFields(current, fieldsBuf[:])
	if !ok || len(fields) == 0 || len(fields) > len(fieldsBuf) {
		return nil, false, false, nil
	}
	var (
		prevKey    []byte
		sawGuard   bool
		sawOp      bool
		guardVal   int64
		opVal      int64
		opVs, opVe int
	)
	compactLen := 2 // '{' + '}'
	for fi, f := range fields {
		keyBytes := current[f.ks:f.ke]
		if fi > 0 {
			if bytes.Compare(prevKey, keyBytes) >= 0 {
				return nil, false, false, nil
			}
			compactLen++ // ','
		}
		if needsJSONMarshalEscape(keyBytes) {
			return nil, false, false, nil
		}
		prevKey = keyBytes
		compactLen += len(keyBytes) + 3 // '"' + key + '":'
		if f.kind == 's' {
			if needsJSONMarshalEscape(current[f.vs:f.ve]) {
				return nil, false, false, nil
			}
			compactLen += (f.ve - f.vs) + 2
		} else {
			compactLen += f.ve - f.vs
		}
		isGuardField := hasGuard && len(guardCol) == len(keyBytes) && string(keyBytes) == guardCol
		isOpField := len(op.Path) == len(keyBytes) && string(keyBytes) == op.Path
		if isGuardField || isOpField {
			if f.kind != 'n' {
				return nil, false, false, nil
			}
			v, pok := parseASCIIInt64(current[f.vs:f.ve])
			if !pok {
				return nil, false, false, nil
			}
			if isGuardField {
				guardVal = v
				sawGuard = true
			}
			if isOpField {
				opVal = v
				opVs = f.vs
				opVe = f.ve
				sawOp = true
			}
		}
	}
	if compactLen != len(current) || !sawOp || (hasGuard && !sawGuard) {
		return nil, false, false, nil
	}
	if hasGuard {
		matched, gHandled := guard.evalInt64(guardVal)
		if !gHandled {
			return nil, false, false, nil
		}
		if !matched {
			return nil, false, true, collections.ErrTxnConflict
		}
	}
	if op.DeltaI64 == 0 {
		return nil, false, true, nil
	}
	next, err := checkedAddInt64(opVal, op.DeltaI64, op.Path)
	if err != nil {
		return nil, false, true, schemaErr("22003", "%s", err.Error())
	}
	if !skipNarrowCheck && !checkDocSignedIncInt64OK(op, next) {
		return nil, false, false, nil
	}
	var numBuf [24]byte
	enc := strconv.AppendInt(numBuf[:0], next, 10)
	outLen := len(current) - (opVe - opVs) + len(enc)
	var out []byte
	if cap(dst) >= outLen && !byteSlicesOverlap(dst[:outLen], current) {
		out = dst[:outLen:outLen]
	} else {
		out = make([]byte, outLen)
	}
	n := copy(out, current[:opVs])
	n += copy(out[n:], enc)
	copy(out[n:], current[opVe:])
	return out, true, true, nil
}

func trySpliceFlatJSONFieldsVerified(current []byte, fields []flatJSONField, ops []compiledUpdateOp) ([]byte, bool, bool, bool) {
	return trySpliceFlatJSONFieldsVerifiedInto(nil, current, fields, ops)
}

func trySpliceFlatJSONFieldsVerifiedInto(dst, current []byte, fields []flatJSONField, ops []compiledUpdateOp) ([]byte, bool, bool, bool) {
	if !canSpliceFlatJSONOps(ops) || len(fields) > 32 {
		return nil, false, false, false
	}
	var (
		matchedMask uint32
		prevKey     []byte
		fieldOp     [32]int8
		numBuf      [32][20]byte
		numLen      [32]uint8
	)
	notNullIncVerified := true
	outLen := 2 // '{' + '}'
	for fi, f := range fields {
		keyBytes := current[f.ks:f.ke]
		if fi > 0 {
			if bytes.Compare(prevKey, keyBytes) >= 0 {
				return nil, false, false, false
			}
			outLen++ // ','
		}
		if needsJSONMarshalEscape(keyBytes) {
			return nil, false, false, false
		}
		prevKey = keyBytes
		outLen += len(keyBytes) + 3 // '"' + key + '":'
		opIdx := -1
		for oi := range ops {
			if len(ops[oi].Path) == len(keyBytes) && string(keyBytes) == ops[oi].Path {
				opIdx = oi
				break
			}
		}
		fieldOp[fi] = int8(opIdx)
		if opIdx < 0 {
			if f.kind == 's' {
				if needsJSONMarshalEscape(current[f.vs:f.ve]) {
					return nil, false, false, false
				}
				outLen += (f.ve - f.vs) + 2
			} else {
				outLen += f.ve - f.vs
			}
			continue
		}
		matchedMask |= 1 << uint(opIdx)
		op := ops[opIdx]
		if op.Kind == updateOpSet {
			if op.Val.IsNullOrMissing() {
				if op.RowCol != nil && !op.RowCol.Nullable {
					return nil, false, false, false
				}
				outLen += 4 // "null"
				continue
			}
			switch op.Val.Kind {
			case query.KindBool:
				if op.Val.Bool {
					outLen += 4 // "true"
				} else {
					outLen += 5 // "false"
				}
			case query.KindInt64:
				enc := strconv.AppendInt(numBuf[fi][:0], op.Val.I64, 10)
				numLen[fi] = uint8(len(enc))
				outLen += len(enc)
			case query.KindUint64:
				enc := strconv.AppendUint(numBuf[fi][:0], op.Val.U64, 10)
				numLen[fi] = uint8(len(enc))
				outLen += len(enc)
			case query.KindString:
				outLen += len(op.Val.Bytes) + 2
			default:
				return nil, false, false, false
			}
			continue
		}
		// updateOpInc
		if f.kind == 'z' {
			if op.RowCol != nil && !op.RowCol.Nullable {
				notNullIncVerified = false
			}
			outLen += 4 // "null"
			continue
		}
		if f.kind != 'n' {
			return nil, false, false, false
		}
		if op.RowCol != nil && !op.RowCol.Nullable && op.Path != op.RowCol.Name {
			notNullIncVerified = false
		}
		enc, ok := encodeFlatJSONInc(numBuf[fi][:0], current[f.vs:f.ve], op)
		if !ok {
			return nil, false, false, false
		}
		numLen[fi] = uint8(len(enc))
		outLen += len(enc)
	}
	for oi := range ops {
		if matchedMask&(1<<uint(oi)) == 0 {
			if ops[oi].Kind == updateOpSet {
				// Fall back to map + json.Marshal so inserted keys stay canonically sorted.
				return nil, false, false, false
			}
			if ops[oi].Kind == updateOpInc && ops[oi].RowCol != nil && !ops[oi].RowCol.Nullable {
				notNullIncVerified = false
			}
		}
	}
	var out []byte
	if cap(dst) >= outLen && !byteSlicesOverlap(dst[:outLen], current) {
		out = dst[:0:outLen]
	} else {
		out = make([]byte, 0, outLen)
	}
	out = append(out, '{')
	for fi, f := range fields {
		if fi > 0 {
			out = append(out, ',')
		}
		out = append(out, '"')
		out = append(out, current[f.ks:f.ke]...)
		out = append(out, '"', ':')
		opIdx := int(fieldOp[fi])
		if opIdx < 0 {
			if f.kind == 's' {
				out = append(out, current[f.vs-1:f.ve+1]...)
			} else {
				out = append(out, current[f.vs:f.ve]...)
			}
			continue
		}
		if n := numLen[fi]; n > 0 {
			out = append(out, numBuf[fi][:n]...)
			continue
		}
		op := ops[opIdx]
		if op.Kind == updateOpInc || op.Val.IsNullOrMissing() {
			out = append(out, "null"...)
			continue
		}
		switch op.Val.Kind {
		case query.KindBool:
			if op.Val.Bool {
				out = append(out, "true"...)
			} else {
				out = append(out, "false"...)
			}
		case query.KindString:
			out = append(out, '"')
			out = append(out, op.Val.Bytes...)
			out = append(out, '"')
		}
	}
	out = append(out, '}')
	return out[:len(out):len(out)], !bytes.Equal(current, out), notNullIncVerified, true
}

func buildFlatJSONMap(current []byte, fields []flatJSONField) map[string]any {
	m := make(map[string]any, len(fields))
	for _, f := range fields {
		var val any
		switch f.kind {
		case 's':
			val = string(current[f.vs:f.ve])
		case 'n':
			val = json.Number(string(current[f.vs:f.ve]))
		case 't':
			val = true
		case 'f':
			val = false
		case 'z':
			val = nil
		}
		m[string(current[f.ks:f.ke])] = val
	}
	return m
}

func patchJSONDocumentWithDomainChecks(ctx context.Context, current []byte, ops []compiledUpdateOp, domChecks []docDomainIncCheck) ([]byte, bool, error) {
	out, changed, _, err := patchJSONDocumentWithDomainChecksVerified(ctx, current, ops, domChecks)
	return out, changed, err
}

func patchJSONDocumentWithDomainChecksVerified(ctx context.Context, current []byte, ops []compiledUpdateOp, domChecks []docDomainIncCheck) ([]byte, bool, bool, error) {
	return patchJSONDocumentWithDomainChecksVerifiedInto(nil, ctx, current, ops, domChecks)
}

func patchJSONDocumentWithDomainChecksVerifiedInto(dst []byte, ctx context.Context, current []byte, ops []compiledUpdateOp, domChecks []docDomainIncCheck) ([]byte, bool, bool, error) {
	var fieldBuf [32]flatJSONField
	if fields, ok := scanFlatJSONFields(current, fieldBuf[:]); ok {
		if len(domChecks) == 0 {
			if out, changed, notNullIncVerified, handled := trySpliceFlatJSONFieldsVerifiedInto(dst, current, fields, ops); handled {
				return out, changed, notNullIncVerified, nil
			}
		}
		m := buildFlatJSONMap(current, fields)
		if err := applyOpsToMap(m, ops); err != nil {
			return nil, false, false, err
		}
		if len(domChecks) > 0 {
			if err := validateDocDomainIncChecksOnMap(ctx, m, domChecks); err != nil {
				return nil, false, false, err
			}
		}
		out, err := json.Marshal(m)
		if err != nil {
			return nil, false, false, err
		}
		return out, !bytes.Equal(current, out), false, nil
	}
	dec := json.NewDecoder(bytes.NewReader(current))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, false, false, err
	}
	if m == nil {
		m = make(map[string]any)
	}
	if err := applyOpsToMap(m, ops); err != nil {
		return nil, false, false, err
	}
	if len(domChecks) > 0 {
		if err := validateDocDomainIncChecksOnMap(ctx, m, domChecks); err != nil {
			return nil, false, false, err
		}
	}
	out, err := json.Marshal(m)
	if err != nil {
		return nil, false, false, err
	}
	return out, !bytes.Equal(current, out), false, nil
}

func unmarshalBSONToMap(raw []byte) (map[string]any, error) {
	var m map[string]any
	if err := bson.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		return make(map[string]any), nil
	}
	normalizeBSONMapInPlace(m)
	return m, nil
}

func normalizeBSONMapInPlace(m map[string]any) {
	for k, v := range m {
		m[k] = normalizeBSONValue(v)
	}
}

func normalizeBSONValue(v any) any {
	switch x := v.(type) {
	case bson.D:
		out := make(map[string]any, len(x))
		for _, elem := range x {
			out[elem.Key] = normalizeBSONValue(elem.Value)
		}
		return out
	case bson.M:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeBSONValue(val)
		}
		return out
	case map[string]any:
		normalizeBSONMapInPlace(x)
		return x
	case bson.A:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = normalizeBSONValue(elem)
		}
		return out
	case []any:
		for i, elem := range x {
			x[i] = normalizeBSONValue(elem)
		}
		return x
	default:
		return v
	}
}

func patchBSONDocument(current []byte, ops []compiledUpdateOp) ([]byte, bool, error) {
	return patchBSONDocumentWithDomainChecks(context.Background(), current, ops, nil)
}

func patchBSONDocumentWithDomainChecks(ctx context.Context, current []byte, ops []compiledUpdateOp, domChecks []docDomainIncCheck) ([]byte, bool, error) {
	m, err := unmarshalBSONToMap(current)
	if err != nil {
		return nil, false, err
	}
	if err := applyOpsToMap(m, ops); err != nil {
		return nil, false, err
	}
	if len(domChecks) > 0 {
		if err := validateDocDomainIncChecksOnMap(ctx, m, domChecks); err != nil {
			return nil, false, err
		}
	}
	converted, err := convertJSONNumbersForBSON(sanitizeForBSON(m))
	if err != nil {
		return nil, false, err
	}
	out, err := bson.Marshal(converted)
	if err != nil {
		return nil, false, err
	}
	return out, !bytes.Equal(current, out), nil
}

func opFloatDelta(op compiledUpdateOp) float64 {
	if op.IsFloat {
		return op.DeltaF64
	}
	if op.IsUint {
		if op.DeltaNeg {
			return -float64(op.DeltaU64)
		}
		return float64(op.DeltaU64)
	}
	return float64(op.DeltaI64)
}

func applyExactSignedMagInc(curNeg bool, curMag uint64, op compiledUpdateOp) (query.Value, error) {
	deltaNeg := op.DeltaNeg
	deltaMag := op.DeltaU64
	if !op.IsUint {
		if op.DeltaI64 < 0 {
			deltaNeg = true
			deltaMag = uint64(-(op.DeltaI64 + 1)) + 1
		} else {
			deltaNeg = false
			deltaMag = uint64(op.DeltaI64)
		}
	}
	const minInt64Mag = uint64(1) << 63
	if curNeg == deltaNeg {
		sum, carry := bits.Add64(curMag, deltaMag, 0)
		if carry != 0 {
			return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
		}
		if curNeg {
			if sum == minInt64Mag {
				return query.Int64Value(math.MinInt64), nil
			}
			if sum < minInt64Mag {
				return query.Int64Value(-int64(sum)), nil
			}
			return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
		}
		if sum <= math.MaxInt64 {
			return query.Int64Value(int64(sum)), nil
		}
		return query.Uint64Value(sum), nil
	}
	if curMag >= deltaMag {
		diff := curMag - deltaMag
		if curNeg && diff > 0 {
			if diff == minInt64Mag {
				return query.Int64Value(math.MinInt64), nil
			}
			if diff < minInt64Mag {
				return query.Int64Value(-int64(diff)), nil
			}
			return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
		}
		if diff <= math.MaxInt64 {
			return query.Int64Value(int64(diff)), nil
		}
		return query.Uint64Value(diff), nil
	}
	diff := deltaMag - curMag
	if deltaNeg {
		if diff == minInt64Mag {
			return query.Int64Value(math.MinInt64), nil
		}
		if diff < minInt64Mag {
			return query.Int64Value(-int64(diff)), nil
		}
		return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
	}
	if diff <= math.MaxInt64 {
		return query.Int64Value(int64(diff)), nil
	}
	return query.Uint64Value(diff), nil
}

func applyInt64Inc(cv int64, op compiledUpdateOp) (any, error) {
	if op.IsFloat {
		return float64(cv) + op.DeltaF64, nil
	}
	if !op.IsUint {
		return checkedAddInt64(cv, op.DeltaI64, op.Path)
	}
	curNeg := cv < 0
	var curMag uint64
	if curNeg {
		curMag = uint64(-(cv + 1)) + 1
	} else {
		curMag = uint64(cv)
	}
	v, err := applyExactSignedMagInc(curNeg, curMag, op)
	if err != nil {
		return nil, err
	}
	return queryValueToGo(v), nil
}

func applyUint64Inc(u uint64, op compiledUpdateOp) (any, error) {
	if op.IsFloat {
		return float64(u) + op.DeltaF64, nil
	}
	if op.IsUint {
		v, err := applyExactSignedMagInc(false, u, op)
		if err != nil {
			return nil, err
		}
		return queryValueToGo(v), nil
	}
	if op.DeltaI64 >= 0 {
		d := uint64(op.DeltaI64)
		if u <= math.MaxUint64-d {
			return u + d, nil
		}
		return float64(u) + float64(op.DeltaI64), nil
	}
	mag := uint64(-(op.DeltaI64 + 1)) + 1
	if u >= mag {
		return u - mag, nil
	}
	return int64(u) + op.DeltaI64, nil
}

func applyOpsToMap(m map[string]any, ops []compiledUpdateOp) error {
	for _, op := range ops {
		switch op.Kind {
		case updateOpSet:
			if op.RowCol != nil && op.Val.IsNullOrMissing() && !op.RowCol.Nullable {
				return errDocNotNullViolation(op.RowCol.Name)
			}
			val := queryValueToGo(op.Val)
			if op.IsVec {
				val = op.Vec
			}
			if op.RowCol != nil && !op.Val.IsNullOrMissing() {
				switch op.RowCol.Type {
				case collections.RowColJSON:
					if op.RowCol.ArrayElementType != "" {
						rv, err := evalArrayColRowValue(op.Val, *op.RowCol)
						if err != nil {
							return err
						}
						if rv.IsNull {
							if !op.RowCol.Nullable {
								return errDocNotNullViolation(op.RowCol.Name)
							}
							val = nil
						} else {
							var parsed any
							dec := json.NewDecoder(bytes.NewReader(rv.Bytes))
							dec.UseNumber()
							if err := dec.Decode(&parsed); err != nil {
								return fmt.Errorf("treedb/sql: invalid array value for column %q: %w", op.RowCol.Name, err)
							}
							val = parsed
						}
					} else if op.Val.Kind == query.KindString || op.Val.Kind == query.KindBytes {
						var parsed any
						dec := json.NewDecoder(bytes.NewReader(op.Val.Bytes))
						dec.UseNumber()
						if err := dec.Decode(&parsed); err != nil {
							return fmt.Errorf("treedb/sql: invalid JSON for column %q: %w", op.RowCol.Name, err)
						}
						if parsed == nil && !op.RowCol.Nullable {
							return errDocNotNullViolation(op.RowCol.Name)
						}
						val = parsed
					}
				case collections.RowColBytes:
					switch op.Val.Kind {
					case query.KindBytes:
						out := make([]byte, len(op.Val.Bytes))
						copy(out, op.Val.Bytes)
						val = out
					case query.KindString:
						decoded, err := decodeSQLBytesString(op.RowCol.Name, op.Val.AsString())
						if err != nil {
							return err
						}
						val = decoded
					}
				case collections.RowColFloat32Vector:
					if !op.IsVec && (op.Val.Kind == query.KindString || op.Val.Kind == query.KindBytes) {
						vec, err := parseFloat32VectorJSON(string(op.Val.Bytes))
						if err != nil {
							return fmt.Errorf("treedb/sql: invalid VECTOR for column %q: %w", op.RowCol.Name, err)
						}
						if len(vec) == 0 {
							return fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", op.RowCol.Name)
						}
						for i, elem := range vec {
							f := float64(elem)
							if math.IsNaN(f) || math.IsInf(f, 0) {
								return fmt.Errorf("treedb/sql: column %q float32_vector[%d] must be finite", op.RowCol.Name, i)
							}
						}
						val = vec
					}
				case collections.RowColFloat64:
					switch op.Val.Kind {
					case query.KindInt64:
						val = float64(op.Val.I64)
					case query.KindUint64:
						val = float64(op.Val.U64)
					}
				}
			}
			setNestedMap(m, op.Path, val)
		case updateOpUnset:
			deleteNestedMap(m, op.Path)
		case updateOpInc:
			cur, exists := getNestedMap(m, op.Path)
			if !exists || cur == nil {
				// SQL arithmetic: NULL + delta remains NULL (missing stays unchanged).
				continue
			}
			if op.RowCol != nil && op.RowCol.Type == collections.RowColFloat64 {
				var base float64
				switch cv := cur.(type) {
				case float64:
					base = cv
				case int64:
					base = float64(cv)
				case int32:
					base = float64(cv)
				case uint64:
					base = float64(cv)
				case json.Number:
					f, err := cv.Float64()
					if err != nil {
						return fmt.Errorf("treedb/sql: cannot increment non-numeric float field %q: %w", op.Path, err)
					}
					base = f
				default:
					return fmt.Errorf("treedb/sql: cannot increment non-numeric float field %q (%T)", op.Path, cur)
				}
				next, err := checkedAddFloat64(base, opFloatDelta(op), op.Path)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
				continue
			}
			switch cv := cur.(type) {
			case int64:
				var (
					next any
					err  error
				)
				if op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 && !op.IsFloat && !op.IsUint && cv >= 0 {
					next, err = applyUint64Inc(uint64(cv), op)
				} else {
					next, err = applyInt64Inc(cv, op)
				}
				if err != nil {
					if op.RowCol != nil && (op.RowCol.Type == collections.RowColInt64 || op.RowCol.Type == collections.RowColUint64) {
						return wrapDocIntRangeErr(err)
					}
					return err
				}
				if err := checkDocSignedIncResult(op, next); err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case int32:
				var (
					next any
					err  error
				)
				if op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 && !op.IsFloat && !op.IsUint && cv >= 0 {
					next, err = applyUint64Inc(uint64(cv), op)
				} else {
					next, err = applyInt64Inc(int64(cv), op)
				}
				if err != nil {
					if op.RowCol != nil && (op.RowCol.Type == collections.RowColInt64 || op.RowCol.Type == collections.RowColUint64) {
						return wrapDocIntRangeErr(err)
					}
					return err
				}
				if err := checkDocSignedIncResult(op, next); err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case float64:
				next, err := checkedAddFloat64(cv, opFloatDelta(op), op.Path)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case uint64:
				next, err := applyUint64Inc(cv, op)
				if err != nil {
					if op.RowCol != nil && (op.RowCol.Type == collections.RowColInt64 || op.RowCol.Type == collections.RowColUint64) {
						return wrapDocIntRangeErr(err)
					}
					return err
				}
				if err := checkDocSignedIncResult(op, next); err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case bson.Decimal128:
				decStr := cv.String()
				if !op.IsFloat {
					if u, err := strconv.ParseUint(decStr, 10, 64); err == nil {
						next, err := applyUint64Inc(u, op)
						if err != nil {
							return err
						}
						if err := checkDocSignedIncResult(op, next); err != nil {
							return err
						}
						setNestedMap(m, op.Path, next)
						continue
					}
				}
				f, err := strconv.ParseFloat(decStr, 64)
				if err != nil {
					return fmt.Errorf("non-numeric field %q (%T) for increment", op.Path, cur)
				}
				next, err := checkedAddFloat64(f, opFloatDelta(op), op.Path)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case json.Number:
				if !op.IsFloat {
					if i, err := cv.Int64(); err == nil {
						var (
							next any
							iErr error
						)
						if op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 && !op.IsUint && i >= 0 {
							next, iErr = applyUint64Inc(uint64(i), op)
						} else {
							next, iErr = applyInt64Inc(i, op)
						}
						if iErr != nil {
							if op.RowCol != nil && (op.RowCol.Type == collections.RowColInt64 || op.RowCol.Type == collections.RowColUint64) {
								return wrapDocIntRangeErr(iErr)
							}
							return iErr
						}
						if err := checkDocSignedIncResult(op, next); err != nil {
							return err
						}
						setNestedMap(m, op.Path, next)
						continue
					}
					if u, err := strconv.ParseUint(cv.String(), 10, 64); err == nil {
						next, err := applyUint64Inc(u, op)
						if err != nil {
							return err
						}
						if err := checkDocSignedIncResult(op, next); err != nil {
							return err
						}
						setNestedMap(m, op.Path, next)
						continue
					}
				}
				f, err := cv.Float64()
				if err != nil {
					return fmt.Errorf("non-numeric field %q for increment", op.Path)
				}
				next, err := checkedAddFloat64(f, opFloatDelta(op), op.Path)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			default:
				return fmt.Errorf("non-numeric field %q (%T) for increment", op.Path, cur)
			}
		}
	}
	return nil
}

func extractPointIDPredicate(where Expr, params []ParamValue) ([]byte, bool, error) {
	return extractPointIDPredicateForSchema(where, params, nil, "", "")
}

func extractPointIDPredicateForSchema(
	where Expr,
	params []ParamValue,
	schema *collections.RowSchema,
	tableName string,
	tableAlias string,
) ([]byte, bool, error) {
	pkCol, hasPK := rowSchemaPrimaryKeyColumn(schema)
	hasUUIDID := false
	if schema != nil {
		if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
			hasUUIDID = true
		}
	}
	return extractPointIDPredicateForPK(where, params, pkCol, hasPK, hasUUIDID, tableName, tableAlias)
}

func extractPointIDPredicateForMeta(
	where Expr,
	params []ParamValue,
	meta collections.CollectionMeta,
	tableName string,
	tableAlias string,
) ([]byte, bool, error) {
	pkCol, hasPK := orderedPrimaryKeyColumn(meta)
	hasUUIDID := false
	if schema := meta.Options.RowSchema; schema != nil {
		if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
			hasUUIDID = true
		}
	}
	return extractPointIDPredicateForPK(where, params, pkCol, hasPK, hasUUIDID, tableName, tableAlias)
}

func extractPointIDPredicateForPK(
	where Expr,
	params []ParamValue,
	pkCol collections.RowColumnDef,
	hasPK bool,
	hasUUIDID bool,
	tableName string,
	tableAlias string,
) ([]byte, bool, error) {
	bin, ok := where.(*BinaryExpr)
	if !ok || bin.Op != query.OpEq {
		return nil, false, nil
	}
	var (
		valExpr Expr
		isPK    bool
	)
	if id, ok := bin.Left.(*IdentExpr); ok {
		if identMatchesColumn(id, "_id", tableName, tableAlias) {
			valExpr = bin.Right
		} else if hasPK && identMatchesColumn(id, pkCol.Name, tableName, tableAlias) {
			valExpr = bin.Right
			isPK = true
		} else {
			return nil, false, nil
		}
	} else if id, ok := bin.Right.(*IdentExpr); ok {
		if identMatchesColumn(id, "_id", tableName, tableAlias) {
			valExpr = bin.Left
		} else if hasPK && identMatchesColumn(id, pkCol.Name, tableName, tableAlias) {
			valExpr = bin.Left
			isPK = true
		} else {
			return nil, false, nil
		}
	} else {
		return nil, false, nil
	}
	switch ve := valExpr.(type) {
	case *LiteralExpr:
	case *ParamExpr:
		if ve.Index >= 0 && ve.Index < len(params) && params[ve.Index].IsVec {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	v, err := evalDMLExpr(valExpr, params)
	if err != nil {
		return nil, false, err
	}
	if isPK {
		encoded, ok := encodePKQueryValueForSeek(pkCol, v)
		if !ok {
			return nil, false, nil
		}
		return encoded, true, nil
	}
	if v.Kind != query.KindString {
		// Only string values match string-typed _id metadata in query evaluation.
		return nil, false, nil
	}
	if hasUUIDID {
		norm, ok := query.NormalizeUUID(v.AsString())
		if !ok {
			return nil, false, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
			}
		}
		return []byte(norm), true, nil
	}
	return append([]byte(nil), v.Bytes...), true, nil
}

const (
	pointIDSetScratchMaxIDs       = 8192
	pointIDSetScratchMaxPKSlabCap = pointIDSetScratchMaxIDs * 16 // 128 KiB
)

type pointIDSetScratch struct {
	ids    [][]byte
	pkSlab []byte
}

var pointIDSetScratchPool = sync.Pool{
	New: func() any {
		return &pointIDSetScratch{}
	},
}

func acquirePointIDSetScratch() *pointIDSetScratch {
	return pointIDSetScratchPool.Get().(*pointIDSetScratch)
}

func releasePointIDSetScratch(scratch *pointIDSetScratch) {
	if scratch == nil {
		return
	}
	if cap(scratch.ids) > pointIDSetScratchMaxIDs {
		scratch.ids = nil
	} else if cap(scratch.ids) > 0 {
		clear(scratch.ids[:cap(scratch.ids)])
		scratch.ids = scratch.ids[:0]
	} else {
		scratch.ids = nil
	}
	if cap(scratch.pkSlab) > pointIDSetScratchMaxPKSlabCap {
		scratch.pkSlab = nil
	} else if cap(scratch.pkSlab) > 0 {
		scratch.pkSlab = scratch.pkSlab[:0]
	} else {
		scratch.pkSlab = nil
	}
	pointIDSetScratchPool.Put(scratch)
}

// extractPointIDSetPredicateForSchema recognizes non-negated WHERE _id IN (...)
// or WHERE <pk_col> IN (...) predicates whose list contains only literal or
// non-vector parameter expressions. SQL NULL elements and empty non-UUID _id
// strings are skipped; if no usable IDs remain, an empty non-nil ids slice is
// returned with ok=true.
// Matching IDs are sorted and deduplicated in canonical bytes.Compare order.
func extractPointIDSetPredicateForSchema(
	where Expr,
	params []ParamValue,
	schema *collections.RowSchema,
	tableName string,
	tableAlias string,
) (ids [][]byte, ok bool, err error) {
	return extractPointIDSetPredicateForSchemaWithScratch(where, params, schema, tableName, tableAlias, nil)
}

// extractPointIDSetPredicateForSchemaWithScratch is the pooled-scratch variant
// of extractPointIDSetPredicateForSchema. When scratch is non-nil and
// len(in.List) <= pointIDSetScratchMaxIDs, it reuses scratch.ids and
// scratch.pkSlab; callers must keep scratch alive until the returned ids are no
// longer read, then release it via releasePointIDSetScratch.
func extractPointIDSetPredicateForSchemaWithScratch(
	where Expr,
	params []ParamValue,
	schema *collections.RowSchema,
	tableName string,
	tableAlias string,
	scratch *pointIDSetScratch,
) (ids [][]byte, ok bool, err error) {
	pkCol, hasPK := rowSchemaPrimaryKeyColumn(schema)
	hasUUIDID := false
	if schema != nil {
		if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
			hasUUIDID = true
		}
	}
	return extractPointIDSetPredicateForPKWithScratch(where, params, pkCol, hasPK, hasUUIDID, tableName, tableAlias, scratch)
}

func extractPointIDSetPredicateForMetaWithScratch(
	where Expr,
	params []ParamValue,
	meta collections.CollectionMeta,
	tableName string,
	tableAlias string,
	scratch *pointIDSetScratch,
) (ids [][]byte, ok bool, err error) {
	pkCol, hasPK := orderedPrimaryKeyColumn(meta)
	hasUUIDID := false
	if schema := meta.Options.RowSchema; schema != nil {
		if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
			hasUUIDID = true
		}
	}
	return extractPointIDSetPredicateForPKWithScratch(where, params, pkCol, hasPK, hasUUIDID, tableName, tableAlias, scratch)
}

func extractPointIDSetPredicateForPKWithScratch(
	where Expr,
	params []ParamValue,
	pkCol collections.RowColumnDef,
	hasPK bool,
	uuidIDCol bool,
	tableName string,
	tableAlias string,
	scratch *pointIDSetScratch,
) (ids [][]byte, ok bool, err error) {
	in, ok := where.(*InExpr)
	if !ok || in.Negated || len(in.List) == 0 {
		return nil, false, nil
	}
	idExpr, ok := in.Child.(*IdentExpr)
	if !ok {
		return nil, false, nil
	}
	var isPK bool
	if identMatchesColumn(idExpr, "_id", tableName, tableAlias) {
		isPK = false
	} else if hasPK && identMatchesColumn(idExpr, pkCol.Name, tableName, tableAlias) {
		isPK = true
	} else {
		return nil, false, nil
	}
	if scratch != nil && len(in.List) <= pointIDSetScratchMaxIDs {
		if cap(scratch.ids) < len(in.List) {
			scratch.ids = make([][]byte, 0, len(in.List))
		}
		ids = scratch.ids[:0]
	} else {
		ids = make([][]byte, 0, len(in.List))
	}
	fixedHexPK := isPK && (pkCol.Type == collections.RowColInt64 || pkCol.Type == collections.RowColUint64 || pkCol.Type == collections.RowColFloat64)
	var (
		pkSlab    []byte
		pkSlabPos int
	)
	const pointIDSetFixedPKMaxChunk = 4096
	for idx, item := range in.List {
		switch ve := item.(type) {
		case *LiteralExpr:
		case *ParamExpr:
			if ve.Index >= 0 && ve.Index < len(params) && params[ve.Index].IsVec {
				return nil, false, nil
			}
		default:
			return nil, false, nil
		}
		v, err := evalDMLExpr(item, params)
		if err != nil {
			return nil, false, err
		}
		if v.Kind == query.KindNull {
			continue
		}
		if isPK {
			if fixedHexPK {
				if pkSlabPos+16 > len(pkSlab) {
					if scratch != nil && len(in.List) <= pointIDSetScratchMaxIDs {
						need := (len(in.List) - idx) * 16
						if cap(scratch.pkSlab) < need {
							scratch.pkSlab = make([]byte, need)
						}
						pkSlab = scratch.pkSlab[:need]
						pkSlabPos = 0
					} else {
						rem := len(in.List) - idx
						if rem > pointIDSetFixedPKMaxChunk {
							rem = pointIDSetFixedPKMaxChunk
						}
						pkSlab = make([]byte, rem*16)
						pkSlabPos = 0
					}
				}
				dst := pkSlab[pkSlabPos : pkSlabPos+16 : pkSlabPos+16]
				encoded, ok := encodePKQueryValueForSeekInto(pkCol, v, (*[16]byte)(dst))
				if !ok {
					return nil, false, nil
				}
				pkSlabPos += 16
				ids = append(ids, encoded)
				continue
			}
			encoded, ok := encodePKQueryValueForSeek(pkCol, v)
			if !ok {
				return nil, false, nil
			}
			ids = append(ids, encoded)
			continue
		}
		if v.Kind != query.KindString {
			return nil, false, nil
		}
		if uuidIDCol {
			norm, ok := query.NormalizeUUID(v.AsString())
			if !ok {
				return nil, false, &SQLStateError{
					Code:    sqlStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
				}
			}
			ids = append(ids, []byte(norm))
			continue
		}
		if len(v.Bytes) == 0 {
			continue
		}
		ids = append(ids, append([]byte(nil), v.Bytes...))
	}
	if len(ids) > 1 {
		slices.SortFunc(ids, bytes.Compare)
		out := ids[:1]
		for _, id := range ids[1:] {
			if !bytes.Equal(id, out[len(out)-1]) {
				out = append(out, id)
			}
		}
		ids = out
	}
	return ids, true, nil
}

func resolveMatchingIDs(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	table string,
	alias string,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
) ([][]byte, error) {
	sel := &SelectStmt{
		Select: []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}},
		From:   TableRef{Name: table, Alias: dmlTargetAlias(table, alias)},
		Where:  where,
	}
	cs, err := compileSelectWithContext(ctx, col, mgr, sel, params, qOpts, DatabaseNameFromContext(ctx))
	if err != nil {
		return nil, err
	}
	switch cs.Plan.Explain().Route {
	case query.RouteTextBM25F, query.RouteVectorFilteredANN, query.RouteHybridRRF:
		return nil, fmt.Errorf("%w: ranked search predicates (MATCH/VECTOR_DISTANCE) are not supported in UPDATE/DELETE WHERE", ErrUnsupportedSQL)
	}
	res, err := cs.Plan.Execute(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([][]byte, 0, len(res.Rows))
	for _, r := range res.Rows {
		var id []byte
		if len(r.ID) > 0 {
			id = append([]byte(nil), r.ID...)
		} else if len(r.Values) > 0 && (r.Values[0].Kind == query.KindString || r.Values[0].Kind == query.KindBytes) {
			id = append([]byte(nil), r.Values[0].Bytes...)
		}
		if len(id) > 0 {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func evalDMLExpr(e Expr, params []ParamValue) (query.Value, error) {
	return evalDMLExprWithMgr(e, params, nil)
}

func evalDMLExprWithMgr(e Expr, params []ParamValue, mgr *collections.CollectionManager) (query.Value, error) {
	return evalDMLExprContext(context.Background(), e, params, mgr)
}

func isFromJSONColLit(expr Expr) bool {
	lit, ok := expr.(*LiteralExpr)
	return ok && lit.FromJSONCol && lit.Val.Kind == query.KindString
}

func evalDMLExprForDocJSON(ctx context.Context, expr Expr, params []ParamValue, mgr *collections.CollectionManager) (query.Value, error) {
	if lit, ok := expr.(*LiteralExpr); ok && lit.FromJSONCol && lit.Val.Kind == query.KindString {
		quoted, err := json.Marshal(lit.Val.AsString())
		if err != nil {
			return query.Value{}, err
		}
		return query.StringValue(string(quoted)), nil
	}
	evalSub := func(sub Expr) (query.Value, error) {
		return evalDMLExprContext(ctx, sub, params, mgr)
	}
	if exprHasMixedJSON(expr, nil) {
		v, isDec, err := evalExprWithJSONProvenance(expr, nil, evalSub)
		if err != nil {
			return query.Value{}, err
		}
		if v.Kind == query.KindString && isDec {
			quoted, mErr := json.Marshal(v.AsString())
			if mErr != nil {
				return query.Value{}, mErr
			}
			return query.StringValue(string(quoted)), nil
		}
		return v, nil
	}
	v, err := evalDMLExprContext(ctx, expr, params, mgr)
	if err != nil {
		return query.Value{}, err
	}
	if v.Kind == query.KindString && exprIsJSON(expr, nil) {
		quoted, mErr := json.Marshal(v.AsString())
		if mErr != nil {
			return query.Value{}, mErr
		}
		return query.StringValue(string(quoted)), nil
	}
	return v, nil
}

func evalDMLExprContext(ctx context.Context, e Expr, params []ParamValue, mgr *collections.CollectionManager) (query.Value, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(params) {
			return query.Value{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		if params[n.Index].IsVec {
			if params[n.Index].Vec == nil {
				return query.NullValue(), nil
			}
			vec := params[n.Index].Vec
			elems := make([]query.Value, len(vec))
			for i, f := range vec {
				elems[i] = query.Float64Value(float64(f))
			}
			return query.ArrayValue(elems), nil
		}
		return params[n.Index].Val, nil
	case *UnaryExpr:
		v, err := evalDMLExprContext(ctx, n.Child, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		return evalStaticUnaryValue(n.Op, v)
	case *CastExpr:
		v, err := evalDMLExprContext(ctx, n.Expr, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValueWithMgrContext(ctx, n.Expr, v, n.TargetType, mgr)
	case *ArrayExpr:
		vals := make([]query.Value, len(n.Elements))
		for i, elem := range n.Elements {
			v, err := evalDMLExprContext(ctx, elem, params, mgr)
			if err != nil {
				return query.Value{}, err
			}
			if v.Kind == query.KindMissing {
				v = query.NullValue()
			}
			vals[i] = v
		}
		return query.ArrayValue(vals), nil
	case *SubscriptExpr:
		arr, err := evalDMLExprContext(ctx, n.Target, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		idx, err := evalDMLExprContext(ctx, n.Index, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		return query.EvalArraySubscript(arr, idx)
	case *BinaryExpr, *CaseExpr, *FuncExpr, *InExpr, *BetweenExpr, *LikeExpr:
		if exprHasIdentOrSubquery(e) {
			return query.Value{}, fmt.Errorf("%w: unsupported DML value expression %T", ErrUnsupportedSQL, e)
		}
		ce, err := compileMemExpr(e, &memTable{
			catalogCtx:    ctx,
			databaseName:  DatabaseNameFromContext(ctx),
			sessionLookup: SessionParamLookupFromContext(ctx),
		}, params)
		if err != nil {
			return query.Value{}, err
		}
		return ce.eval(nil)
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported DML value expression %T", ErrUnsupportedSQL, e)
	}
}

func queryValueToIDBytes(v query.Value) ([]byte, error) {
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return append([]byte(nil), v.Bytes...), nil
	case query.KindInt64:
		return []byte(fmt.Sprintf("%d", v.I64)), nil
	case query.KindUint64:
		return []byte(fmt.Sprintf("%d", v.U64)), nil
	default:
		return nil, fmt.Errorf("%w: _id must be string, bytes, or integer", ErrSyntax)
	}
}

func queryValueToGo(v query.Value) any {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindBool:
		return v.Bool
	case query.KindInt64:
		return v.I64
	case query.KindUint64:
		return v.U64
	case query.KindFloat64:
		return v.F64
	case query.KindString:
		return v.AsString()
	case query.KindBytes:
		data := []byte{}
		if len(v.Bytes) > 0 {
			data = append([]byte(nil), v.Bytes...)
		}
		if v.I64 != 0 {
			return bson.Binary{Subtype: byte(v.I64), Data: data}
		}
		return data
	case query.KindDateTime:
		return time.UnixMilli(v.I64).UTC()
	case query.KindObjectID:
		if len(v.Bytes) == 12 {
			var oid bson.ObjectID
			copy(oid[:], v.Bytes)
			return oid
		}
		return append([]byte(nil), v.Bytes...)
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToGo(e)
		}
		return out
	case query.KindObject:
		out := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			out[v.Elems[i].AsString()] = queryValueToGo(v.Elems[i+1])
		}
		return out
	default:
		return nil
	}
}

func encodeRawDocForFormat(raw []byte, format collections.DocumentFormat, id []byte) ([]byte, error) {
	switch format {
	case collections.DocumentFormatBSON:
		isValidBSON := len(raw) >= 5 && raw[len(raw)-1] == 0 && int(binary.LittleEndian.Uint32(raw[:4])) == len(raw) && bson.Raw(raw).Validate() == nil
		trimmed := bytes.TrimSpace(raw)
		if !isValidBSON && len(trimmed) > 0 && trimmed[0] == '{' {
			dec := json.NewDecoder(bytes.NewReader(trimmed))
			dec.UseNumber()
			var m map[string]any
			if err := dec.Decode(&m); err != nil {
				return nil, err
			}
			var trailing any
			if err := dec.Decode(&trailing); err != io.EOF {
				return nil, fmt.Errorf("%w: trailing data after JSON document", ErrSyntax)
			}
			if m == nil {
				m = make(map[string]any)
			}
			converted, err := convertJSONNumbersForBSON(m)
			if err != nil {
				return nil, err
			}
			m = converted.(map[string]any)
			if len(id) > 0 {
				if _, exists := m["_id"]; !exists {
					m["_id"] = string(id)
				}
			}
			return bson.Marshal(m)
		}
		if len(id) > 0 && len(raw) > 0 {
			m, err := unmarshalBSONToMap(raw)
			if err != nil {
				return nil, err
			}
			if _, exists := m["_id"]; !exists {
				m["_id"] = string(id)
				return bson.Marshal(m)
			}
		}
		return raw, nil
	default:
		// Both JSON and template-v1 (encoded in caller) start from JSON bytes.
		return raw, nil
	}
}

// sanitizeForBSON converts uint64 values to BSON-safe representations (int64,
// bson.Decimal128, or float64) using copy-on-write so inputs with no uint64
// anywhere allocate zero bytes.
//
// Ownership invariant: all 3 callers (buildBSONSetFields,
// patchBSONDocumentWithDomainChecks, encodeMapForFormat) pass the returned
// value straight to convertJSONNumbersForBSON, which mutates owned maps and
// slices in place.
func sanitizeForBSON(v any) any {
	switch x := v.(type) {
	case uint64:
		return sanitizeUint64ForBSON(x)
	case []any:
		if out, changed := sanitizeForBSONSlice(x); changed {
			return out
		}
		return v
	case map[string]any:
		if out, changed := sanitizeForBSONMap(x); changed {
			return out
		}
		return v
	default:
		return v
	}
}

func sanitizeUint64ForBSON(x uint64) any {
	if x <= math.MaxInt64 {
		return int64(x)
	}
	if d, err := bson.ParseDecimal128(strconv.FormatUint(x, 10)); err == nil {
		return d
	}
	return float64(x)
}

func sanitizeForBSONElem(v any) (any, bool) {
	switch x := v.(type) {
	case uint64:
		return sanitizeUint64ForBSON(x), true
	case []any:
		if out, changed := sanitizeForBSONSlice(x); changed {
			return out, true
		}
		return nil, false
	case map[string]any:
		if out, changed := sanitizeForBSONMap(x); changed {
			return out, true
		}
		return nil, false
	default:
		return nil, false
	}
}

func sanitizeForBSONSlice(x []any) ([]any, bool) {
	var out []any
	for i, elem := range x {
		if se, changed := sanitizeForBSONElem(elem); changed {
			if out == nil {
				out = make([]any, len(x))
				copy(out, x)
			}
			out[i] = se
		}
	}
	if out != nil {
		return out, true
	}
	return x, false
}

func sanitizeForBSONMap(x map[string]any) (map[string]any, bool) {
	var out map[string]any
	for k, val := range x {
		if sv, changed := sanitizeForBSONElem(val); changed {
			if out == nil {
				out = make(map[string]any, len(x))
				for k2, v2 := range x {
					out[k2] = v2
				}
			}
			out[k] = sv
		}
	}
	if out != nil {
		return out, true
	}
	return x, false
}

func sanitizeForJSON(v any) (any, bool) {
	switch x := v.(type) {
	case bson.Binary:
		return x.Data, true
	case map[string]any:
		var out map[string]any
		for k, val := range x {
			sv, changed := sanitizeForJSON(val)
			if out != nil {
				out[k] = sv
			} else if changed {
				out = make(map[string]any, len(x))
				for k2, v2 := range x {
					out[k2] = v2
				}
				out[k] = sv
			}
		}
		if out != nil {
			return out, true
		}
		return x, false
	case []any:
		var out []any
		for i, elem := range x {
			se, changed := sanitizeForJSON(elem)
			if out != nil {
				out[i] = se
			} else if changed {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
				out[i] = se
			}
		}
		if out != nil {
			return out, true
		}
		return x, false
	default:
		return v, false
	}
}

func encodeMapForFormat(m map[string]any, format collections.DocumentFormat) ([]byte, error) {
	if format == collections.DocumentFormatBSON {
		converted, err := convertJSONNumbersForBSON(sanitizeForBSON(m))
		if err != nil {
			return nil, err
		}
		return bson.Marshal(converted)
	}
	sanitized, _ := sanitizeForJSON(m)
	return json.Marshal(sanitized)
}

func openOrAutoCreateCollection(mgr *collections.CollectionManager, name string, defaultFormat collections.DocumentFormat) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(name)
	if err == nil {
		return col, nil
	}
	if defaultFormat == "" {
		return nil, err
	}
	if _, cerr := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat: defaultFormat,
		},
	}); cerr != nil {
		if col, oerr := mgr.OpenCollection(name); oerr == nil {
			return col, nil
		}
		return nil, cerr
	}
	return mgr.OpenCollection(name)
}

func normalizeDocFormat(f collections.DocumentFormat) collections.DocumentFormat {
	if f == collections.DocumentFormatDefault {
		return collections.DocumentFormatJSON
	}
	return f
}

func setNestedMap(m map[string]any, path string, val any) {
	parts := strings.Split(path, ".")
	cur := m
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(map[string]any)
		if !ok {
			next = make(map[string]any)
			cur[parts[i]] = next
		}
		cur = next
	}
	cur[parts[len(parts)-1]] = val
}

func getNestedMap(m map[string]any, path string) (any, bool) {
	parts := strings.Split(path, ".")
	var cur any = m
	for _, p := range parts {
		cm, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, exists := cm[p]
		if !exists {
			return nil, false
		}
		cur = v
	}
	return cur, true
}

func deleteNestedMap(m map[string]any, path string) {
	parts := strings.Split(path, ".")
	cur := m
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(map[string]any)
		if !ok {
			return
		}
		cur = next
	}
	delete(cur, parts[len(parts)-1])
}

func checkedAddInt64(a, b int64, path string) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, fmt.Errorf("integer overflow updating field %q", path)
	}
	return a + b, nil
}

func convertJSONNumbersForBSON(v any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			c, err := convertJSONNumbersForBSON(val)
			if err != nil {
				return nil, err
			}
			x[k] = c
		}
		return x, nil
	case []any:
		for i, elem := range x {
			c, err := convertJSONNumbersForBSON(elem)
			if err != nil {
				return nil, err
			}
			x[i] = c
		}
		return x, nil
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			i, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("integer %q out of int64 range for BSON encoding: %w", s, err)
			}
			return i, nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return f, nil
	default:
		return v, nil
	}
}

func hasIncOp(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind == updateOpInc {
			return true
		}
	}
	return false
}

// filterTemplateV1IncOpsForDoc inspects the current values of increment target
// fields on a template-v1 document using RowFieldProjector (without full JSON
// materialization) so SQL NULL/missing operands remain unchanged while numeric
// fields still use the TD1D byte-splice fast-path (with checked int64 overflow).
func filterTemplateV1IncOpsForDoc(
	col *collections.Collection,
	id []byte,
	ops []compiledUpdateOp,
) ([]compiledUpdateOp, bool, error) {
	rawDoc, found, err := col.GetInto(id, nil)
	if err != nil || !found {
		return nil, found, err
	}
	filtered, err := filterTemplateV1IncOpsForRawDoc(col, rawDoc, ops)
	return filtered, true, err
}

func filterTemplateV1IncOpsForRawDoc(
	col *collections.Collection,
	rawDoc []byte,
	ops []compiledUpdateOp,
) ([]compiledUpdateOp, error) {
	return filterTemplateV1IncOpsForRawDocWithProj(col, rawDoc, ops, nil, nil)
}

// filterTemplateV1IncOpsForRawDocWithProj filters increment update ops against a
// raw template-v1 document using a caller-provided RowFieldProjector when
// non-nil and compatible with all increment target paths, avoiding per-row
// projector construction. Falls back to a per-call projector when proj is nil
// or does not cover every increment path in ops.
func filterTemplateV1IncOpsForRawDocWithProj(
	col *collections.Collection,
	raw []byte,
	ops []compiledUpdateOp,
	proj *collections.RowFieldProjector,
	projPaths []string,
) ([]compiledUpdateOp, error) {
	var incOpIdxBuf [8]int
	incOpIdx := incOpIdxBuf[:0]
	for i, op := range ops {
		if op.Kind == updateOpInc {
			incOpIdx = append(incOpIdx, i)
		}
	}
	if len(incOpIdx) == 0 {
		return ops, nil
	}

	var incProjSlotBuf [8]int
	var incProjSlot []int
	if len(incOpIdx) <= len(incProjSlotBuf) {
		incProjSlot = incProjSlotBuf[:len(incOpIdx)]
	} else {
		incProjSlot = make([]int, len(incOpIdx))
	}

	useSharedProj := false
	if proj != nil && len(projPaths) > 0 {
		useSharedProj = true
		for k, oi := range incOpIdx {
			path := ops[oi].Path
			slot := -1
			if k < len(projPaths) && projPaths[k] == path {
				slot = k
			} else {
				for pi, pp := range projPaths {
					if pp == path {
						slot = pi
						break
					}
				}
			}
			if slot < 0 {
				useSharedProj = false
				break
			}
			incProjSlot[k] = slot
		}
	}

	var valsBuf [8]collections.ProjectedScalar
	var vals []collections.ProjectedScalar
	if !useSharedProj {
		var incPathsBuf [8]string
		incPaths := incPathsBuf[:0]
		hasEscapedPath := false
		for k, oi := range incOpIdx {
			p := ops[oi].Path
			if strings.IndexByte(p, '\\') >= 0 {
				hasEscapedPath = true
			}
			incPaths = append(incPaths, p)
			incProjSlot[k] = k
		}
		extracted := false
		if !hasEscapedPath && col != nil && len(incPaths) <= len(valsBuf) &&
			len(raw) >= 4 && raw[0] == 'T' && raw[1] == 'D' && raw[2] == '1' && raw[3] == 'D' {
			var fastSlotBuf [8]int
			if fp, _, ok := col.BuildRowSchemaFastProjectionWithPK(incPaths, fastSlotBuf[:0]); ok {
				vals = valsBuf[:len(incPaths)]
				matched, err := fp.Extract(raw, vals)
				if err != nil {
					return nil, err
				}
				if matched {
					extracted = true
				} else {
					clear(vals)
				}
			}
		}
		if !extracted && collections.IsStagedTemplateV1Envelope(raw) {
			if len(incPaths) <= len(valsBuf) {
				vals = valsBuf[:len(incPaths)]
			} else {
				vals = make([]collections.ProjectedScalar, len(incPaths))
			}
			if _, err := collections.ExtractStagedTemplateV1Fields(raw, incPaths, vals); err != nil {
				return nil, err
			}
			extracted = true
		}
		if !extracted {
			localProj, err := col.NewRowFieldProjector(incPaths, collections.RowFieldProjectorOptions{})
			if err != nil {
				return nil, err
			}
			if len(incPaths) <= len(valsBuf) {
				vals = valsBuf[:len(incPaths)]
			} else {
				vals = make([]collections.ProjectedScalar, len(incPaths))
			}
			_, extractErr := localProj.Extract(raw, vals)
			_ = localProj.Close()
			if extractErr != nil {
				return nil, extractErr
			}
		}
	} else {
		numExtract := len(projPaths)
		if numExtract <= len(valsBuf) {
			vals = valsBuf[:numExtract]
		} else {
			vals = make([]collections.ProjectedScalar, numExtract)
		}
		if _, err := proj.Extract(raw, vals); err != nil {
			return nil, err
		}
	}

	var skipBuf [8]bool
	var skip []bool
	if len(ops) <= len(skipBuf) {
		skip = skipBuf[:len(ops)]
	} else {
		skip = make([]bool, len(ops))
	}
	skipCount := 0
	var rewritten []compiledUpdateOp
	ensureRewritten := func() {
		if rewritten == nil {
			rewritten = append([]compiledUpdateOp(nil), ops...)
		}
	}
	for k, oi := range incOpIdx {
		v := vals[incProjSlot[k]]
		op := ops[oi]
		switch v.Kind {
		case collections.ProjectedScalarMissing, collections.ProjectedScalarNull:
			skip[oi] = true
			skipCount++
		case collections.ProjectedScalarInt64:
			if op.IsUint {
				curNeg := v.Int64 < 0
				var curMag uint64
				if curNeg {
					curMag = uint64(-(v.Int64 + 1)) + 1
				} else {
					curMag = uint64(v.Int64)
				}
				nextVal, err := applyExactSignedMagInc(curNeg, curMag, op)
				if err != nil {
					return nil, err
				}
				if op.RowCol != nil && (op.RowCol.Type == collections.RowColInt64 || op.RowCol.Type == collections.RowColUint64) {
					if err := checkDocUpdateOpIntBounds(compiledUpdateOp{Kind: updateOpSet, RowCol: op.RowCol, Val: nextVal}); err != nil {
						return nil, err
					}
				}
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: nextVal, RowCol: op.RowCol}
			} else if !op.IsFloat {
				if op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 {
					if v.Int64 < 0 {
						return nil, schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
					}
					u := uint64(v.Int64)
					var nextU uint64
					if op.DeltaI64 >= 0 {
						if uint64(op.DeltaI64) > math.MaxUint64-u {
							return nil, schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
						}
						nextU = u + uint64(op.DeltaI64)
					} else {
						mag := uint64(-(op.DeltaI64 + 1)) + 1
						if mag > u {
							return nil, schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
						}
						nextU = u - mag
					}
					if nextU > math.MaxInt64 {
						ensureRewritten()
						rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: query.Uint64Value(nextU), RowCol: op.RowCol}
					}
				} else {
					next, err := checkedAddInt64(v.Int64, op.DeltaI64, op.Path)
					if err != nil {
						if op.RowCol != nil && op.RowCol.Type == collections.RowColInt64 {
							return nil, wrapDocIntRangeErr(err)
						}
						return nil, err
					}
					if op.RowCol != nil && op.RowCol.Type == collections.RowColInt64 {
						if err := checkDocIntWidthBounds(*op.RowCol, next); err != nil {
							return nil, err
						}
					}
				}
			}
		case collections.ProjectedScalarUint64:
			if op.IsUint {
				nextVal, err := applyExactSignedMagInc(false, v.Uint64, op)
				if err != nil {
					return nil, err
				}
				if op.RowCol != nil && (op.RowCol.Type == collections.RowColInt64 || op.RowCol.Type == collections.RowColUint64) {
					if err := checkDocUpdateOpIntBounds(compiledUpdateOp{Kind: updateOpSet, RowCol: op.RowCol, Val: nextVal}); err != nil {
						return nil, err
					}
				}
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: nextVal, RowCol: op.RowCol}
			} else if !op.IsFloat && op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 {
				var nextU uint64
				if op.DeltaI64 >= 0 {
					if uint64(op.DeltaI64) > math.MaxUint64-v.Uint64 {
						return nil, schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
					}
					nextU = v.Uint64 + uint64(op.DeltaI64)
				} else {
					mag := uint64(-(op.DeltaI64 + 1)) + 1
					if mag > v.Uint64 {
						return nil, schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
					}
					nextU = v.Uint64 - mag
				}
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: query.Uint64Value(nextU), RowCol: op.RowCol}
			}
		case collections.ProjectedScalarFloat64:
			if op.IsUint {
				nextF, err := checkedAddFloat64(v.Float64, opFloatDelta(op), op.Path)
				if err != nil {
					return nil, err
				}
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: query.Float64Value(nextF), RowCol: op.RowCol}
			} else if op.IsFloat {
				if _, err := checkedAddFloat64(v.Float64, opFloatDelta(op), op.Path); err != nil {
					return nil, err
				}
			}
		}
	}
	srcOps := ops
	if rewritten != nil {
		srcOps = rewritten
	}
	if skipCount == 0 {
		return srcOps, nil
	}
	out := make([]compiledUpdateOp, 0, len(srcOps)-skipCount)
	for i, op := range srcOps {
		if !skip[i] {
			out = append(out, op)
		}
	}
	return out, nil
}

func rowSchemaColumnIndexByName(schema *collections.RowSchema, name string) int {
	if schema == nil {
		return -1
	}
	for i := range schema.Columns {
		if schema.Columns[i].Name == name {
			return i
		}
	}
	return -1
}

func rowSchemaColumnByName(schema *collections.RowSchema, name string) (collections.RowColumnDef, bool) {
	idx := rowSchemaColumnIndexByName(schema, name)
	if idx < 0 {
		return collections.RowColumnDef{}, false
	}
	return schema.Columns[idx], true
}

func rowSchemaHasColumn(schema *collections.RowSchema, name string) bool {
	_, ok := rowSchemaColumnByName(schema, name)
	return ok
}

func collectionDeclaresTypedColumn(meta collections.CollectionMeta, name string) bool {
	if meta.Options.DeclaredColumns != nil {
		for _, c := range *meta.Options.DeclaredColumns {
			if c == name {
				return true
			}
		}
	}
	if rowSchemaHasColumn(meta.Options.RowSchema, name) || docConstraintsColumnIndexByName(meta.Options.DocumentConstraints, name) >= 0 {
		return true
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil {
		for _, f := range layout.Fields {
			if f.Name == name || f.Path == name {
				return true
			}
		}
	}
	if meta.Options.ColumnSidecars != nil {
		for _, c := range meta.Options.ColumnSidecars.Columns {
			if c.Name == name || c.Path == name {
				return true
			}
		}
	}
	return false
}

func isExplicitZeroColumnTable(meta collections.CollectionMeta) bool {
	return meta.Options.RowSchema == nil &&
		(meta.Options.DocumentConstraints == nil || len(meta.Options.DocumentConstraints.Columns) == 0) &&
		meta.Options.DeclaredColumns != nil &&
		len(*meta.Options.DeclaredColumns) == 0
}

func hasCosineNormalizedF32V1(meta collections.CollectionMeta) bool {
	for _, vi := range meta.VectorIndexes {
		if vi.Representation == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			return true
		}
	}
	return false
}

func prepareCosineNormalizedF32V1Batch(
	meta collections.CollectionMeta,
	ids [][]byte,
	docs [][]byte,
	explicitID bool,
) ([][]byte, [][]byte, [][]byte, []collections.TypedColumnBatch, error) {
	cfg := meta.Options.ColumnStore
	if cfg == nil {
		return nil, nil, nil, nil, errors.New("treedb/sql: cosine_normalized_f32_v1 table missing typed storage metadata")
	}
	n := len(docs)
	if n == 0 {
		return nil, nil, nil, nil, nil
	}
	normIDs := make([][]byte, n)
	retained := make([][]byte, n)
	canonicalDocs := make([][]byte, n)
	typedCols := make([]collections.TypedColumnBatch, len(cfg.Columns))
	for ci, c := range cfg.Columns {
		typedCols[ci].Name = c.Name
		if c.ValueType == collections.ColumnStoreValueString {
			typedCols[ci].Strings = make([]string, n)
		} else if c.ValueType == collections.ColumnStoreValueFloat32Vector {
			typedCols[ci].Float32Vectors = make([][]float32, n)
		} else {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 unsupported declared column %q", c.Name)
		}
	}

	for i, rawDoc := range docs {
		dec := json.NewDecoder(bytes.NewReader(rawDoc))
		dec.UseNumber()
		var docMap map[string]any
		if err := dec.Decode(&docMap); err != nil || docMap == nil {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 insert row %d must be a JSON object", i)
		}
		rowID := ids[i]
		if !explicitID {
			if rawID, ok := docMap["id"]; ok && rawID != nil {
				switch v := rawID.(type) {
				case string:
					if v != "" {
						rowID = []byte(v)
					}
				case json.Number:
					if len(rowID) == 0 && v.String() != "" {
						rowID = []byte(v.String())
					}
				}
			}
		}
		if len(rowID) == 0 {
			rowID = []byte(fmt.Sprintf("sql_%d_%d", time.Now().UnixNano(), i))
			docMap["id"] = string(rowID)
		} else if _, hasID := docMap["id"]; !hasID {
			docMap["id"] = string(rowID)
		}
		normIDs[i] = rowID

		for ci, c := range cfg.Columns {
			val, exists := docMap[c.Path]
			if !exists || val == nil {
				return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 requires non-null column %q", c.Name)
			}
			switch c.ValueType {
			case collections.ColumnStoreValueString:
				s, ok := val.(string)
				if !ok {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q requires string value", c.Name)
				}
				typedCols[ci].Strings[i] = s
			case collections.ColumnStoreValueFloat32Vector:
				arr, ok := val.([]any)
				if !ok {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q requires float vector", c.Name)
				}
				if len(arr) != c.VectorDims {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q dimension mismatch: got %d want %d", c.Name, len(arr), c.VectorDims)
				}
				vec := make([]float32, len(arr))
				var normSq float64
				for d, elem := range arr {
					var f float64
					switch num := elem.(type) {
					case json.Number:
						parsed, err := num.Float64()
						if err != nil {
							return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q invalid vector element: %w", c.Name, err)
						}
						f = parsed
					case float64:
						f = num
					default:
						return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q element %d is not numeric", c.Name, d)
					}
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q element %d must be finite", c.Name, d)
					}
					f32 := float32(f)
					vec[d] = f32
					normSq += float64(f32) * float64(f32)
				}
				if normSq == 0 {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q has zero magnitude", c.Name)
				}
				invNorm := 1.0 / math.Sqrt(normSq)
				for d := range vec {
					vec[d] = float32(float64(vec[d]) * invNorm)
				}
				typedCols[ci].Float32Vectors[i] = vec
				docMap[c.Path] = vec
			}
		}
		canonBytes, err := json.Marshal(docMap)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 marshal canonical JSON: %w", err)
		}
		canonicalDocs[i] = canonBytes

		for _, c := range cfg.Columns {
			delete(docMap, c.Path)
		}
		retBytes, err := json.Marshal(docMap)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 marshal retained JSON: %w", err)
		}
		retained[i] = retBytes
	}

	return normIDs, retained, canonicalDocs, typedCols, nil
}

func resolveInsertColumnLayout(meta collections.CollectionMeta, stmt *InsertStmt) (idColIdx int, docColIdx int, err error) {
	if isExplicitZeroColumnTable(meta) && len(stmt.Columns) > 0 {
		return -1, -1, fmt.Errorf("treedb/sql: column %q of relation %q does not exist", stmt.Columns[0], meta.Name)
	}
	seenCols := make(map[string]struct{}, len(stmt.Columns))
	for _, c := range stmt.Columns {
		if _, dup := seenCols[c]; dup {
			return -1, -1, fmt.Errorf("%w: duplicate column %q in INSERT", ErrSyntax, c)
		}
		seenCols[c] = struct{}{}
	}

	idColIdx = -1
	docColIdx = -1
	for i, c := range stmt.Columns {
		if c == "_id" {
			idColIdx = i
		} else if (c == "doc" || c == "_doc") && (len(stmt.Columns) == 1 || (len(stmt.Columns) == 2 && idColIdx >= 0)) {
			docColIdx = i
		}
	}
	// Handle (_id, doc) or (doc, _id) regardless of column order.
	if docColIdx < 0 && len(stmt.Columns) == 2 && idColIdx >= 0 {
		other := 1 - idColIdx
		if stmt.Columns[other] == "doc" || stmt.Columns[other] == "_doc" {
			docColIdx = other
		}
	}

	// If doc/_doc is itself a declared typed column (on a strict RowSchema or a
	// typed-column/hybrid/vector engine), treat it as a regular column value
	// rather than a raw JSON document payload.
	if docColIdx >= 0 && collectionDeclaresTypedColumn(meta, stmt.Columns[docColIdx]) {
		docColIdx = -1
	}
	return idColIdx, docColIdx, nil
}

func nextAutoRowID() []byte {
	return []byte(bson.NewObjectID().Hex())
}

func nextAutoUUID() ([]byte, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("treedb/sql: generate UUID: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant 10xx
	return []byte(query.FormatUUIDBytes(b)), nil
}

// DeclaredSchemaColumns returns the ordered declared column names for a
// collection, matching positional INSERT column resolution order.
func DeclaredSchemaColumns(meta collections.CollectionMeta) []string {
	if cols := documentDeclaredAndConstrainedColumns(meta); len(cols) > 0 {
		return cols
	}
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		cols := make([]string, len(meta.Options.RowSchema.Columns))
		for i, c := range meta.Options.RowSchema.Columns {
			cols[i] = c.Name
		}
		return cols
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && len(layout.Fields) > 0 {
		cols := make([]string, len(layout.Fields))
		for i, f := range layout.Fields {
			cols[i] = f.Name
		}
		return cols
	}
	if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.Columns) > 0 {
		cols := make([]string, len(meta.Options.ColumnSidecars.Columns))
		for i, c := range meta.Options.ColumnSidecars.Columns {
			cols[i] = c.Name
		}
		return cols
	}
	return nil
}

func resolveDeclaredTypedColumnJSONPath(meta collections.CollectionMeta, colName string) (string, bool) {
	if meta.Options.RowSchema != nil || colName == "" {
		return "", false
	}
	if cs := meta.Options.ColumnStore; cs != nil && cs.Enabled {
		for _, c := range cs.Columns {
			if c.Name == colName && c.Path != "" && c.Path != c.Name {
				return c.Path, true
			}
		}
	}
	if sc := meta.Options.ColumnSidecars; sc != nil {
		for _, c := range sc.Columns {
			if c.Name == colName && c.Path != "" && c.Path != c.Name {
				return c.Path, true
			}
		}
	}
	return "", false
}

func prepareInsertDocs(
	stmt *InsertStmt,
	params []ParamValue,
	format collections.DocumentFormat,
	idColIdx int,
	docColIdx int,
) ([][]byte, [][]byte, error) {
	return prepareInsertDocsWithMgr(context.Background(), nil, stmt, params, format, idColIdx, docColIdx)
}

func prepareInsertDocsWithMgr(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	format collections.DocumentFormat,
	idColIdx int,
	docColIdx int,
) ([][]byte, [][]byte, error) {
	return prepareInsertDocsWithMgrAndMeta(ctx, mgr, collections.CollectionMeta{}, stmt, params, format, idColIdx, docColIdx)
}

func prepareInsertDocsWithMgrAndMeta(
	ctx context.Context,
	mgr *collections.CollectionManager,
	meta collections.CollectionMeta,
	stmt *InsertStmt,
	params []ParamValue,
	format collections.DocumentFormat,
	idColIdx int,
	docColIdx int,
) ([][]byte, [][]byte, error) {
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, nil, err
	}
	hasCustomPath := metaHasCustomColumnJSONPath(meta)
	if docColIdx >= 0 && hasCustomPath {
		return nil, nil, fmt.Errorf("%w: raw doc INSERT is not supported on tables with custom column PATH mappings", ErrUnsupportedSQL)
	}
	resolvedCols := make([]string, len(stmt.Columns))
	if docColIdx < 0 {
		seenCols := make(map[string]struct{}, len(stmt.Columns))
		var effPaths []string
		if hasCustomPath {
			effPaths = make([]string, 0, len(stmt.Columns))
		}
		for ci, rawCol := range stmt.Columns {
			if ci == idColIdx {
				resolvedCols[ci] = rawCol
				continue
			}
			topQuoted := ci < len(stmt.ColumnsQuoted) && stmt.ColumnsQuoted[ci]
			colName := resolveDocMetaColumn(meta, rawCol, topQuoted)
			if _, dup := seenCols[colName]; dup {
				return nil, nil, schemaErr("42701", "treedb/sql: column %q specified more than once in INSERT", colName)
			}
			seenCols[colName] = struct{}{}
			if hasCustomPath {
				effPath := colName
				if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, colName); ok {
					effPath = mappedPath
				} else if err := checkUndeclaredWriteTargetAgainstCustomJSONPaths(meta, colName); err != nil {
					return nil, nil, err
				}
				if err := checkOverlappingResolvedWritePath(effPaths, effPath); err != nil {
					return nil, nil, err
				}
				effPaths = append(effPaths, effPath)
			}
			resolvedCols[ci] = colName
		}
	} else {
		copy(resolvedCols, stmt.Columns)
	}
	ids := make([][]byte, len(stmt.Rows))
	docs := make([][]byte, len(stmt.Rows))

	for ri, row := range stmt.Rows {
		if len(row) > len(stmt.Columns) {
			return nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(stmt.Columns))
		}
		if idColIdx >= 0 && idColIdx < len(row) {
			iv, err := evalDMLExprContext(ctx, row[idColIdx], params, mgr)
			if err != nil {
				return nil, nil, err
			}
			idBytes, err := queryValueToIDBytes(iv)
			if err != nil {
				return nil, nil, err
			}
			ids[ri] = idBytes
		} else {
			ids[ri] = nextAutoRowID()
		}

		if docColIdx >= 0 && docColIdx < len(row) {
			dv, err := evalDMLExprContext(ctx, row[docColIdx], params, mgr)
			if err != nil {
				return nil, nil, err
			}
			var raw []byte
			switch dv.Kind {
			case query.KindString, query.KindBytes:
				raw = dv.Bytes
			default:
				return nil, nil, fmt.Errorf("%w: INSERT doc column must be JSON string or bytes", ErrSyntax)
			}
			if len(enumCols) > 0 {
				dec := json.NewDecoder(bytes.NewReader(raw))
				dec.UseNumber()
				var parsed map[string]any
				if dec.Decode(&parsed) == nil && parsed != nil {
					modified := false
					for colName, ut := range enumCols {
						val, present := parsed[colName]
						coerced, changed, err := coerceJSONDocUserTypeValueContext(ctx, ut, val, present, mgr)
						if err != nil {
							return nil, nil, err
						}
						if changed {
							parsed[colName] = coerced
							modified = true
						}
					}
					if modified {
						if enc, err := json.Marshal(parsed); err == nil {
							raw = enc
						}
					}
				}
			}
			encoded, err := encodeRawDocForFormat(raw, format, ids[ri])
			if err != nil {
				return nil, nil, err
			}
			docs[ri] = encoded
		} else {
			docMap := make(map[string]any, len(stmt.Columns))
			providedCols := make(map[string]bool, len(stmt.Columns))
			for ci, colName := range resolvedCols {
				if ci == idColIdx {
					continue
				}
				targetPath := colName
				if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, colName); ok {
					targetPath = mappedPath
				}
				if ci >= len(row) {
					setNestedMap(docMap, targetPath, nil)
					continue
				}
				if isDefaultKeywordExpr(row[ci]) {
					if ut, isDom := enumCols[colName]; isDom && ut.Kind == UserTypeDomain {
						continue
					}
				}
				var (
					v   query.Value
					err error
				)
				if ut, isEnum := enumCols[colName]; isEnum && isJSONDomainUserType(ut) {
					v, err = evalDMLExprForDocJSON(ctx, row[ci], params, mgr)
				} else {
					v, err = evalDMLExprContext(ctx, row[ci], params, mgr)
				}
				if err != nil {
					return nil, nil, err
				}
				if ut, isEnum := enumCols[colName]; isEnum {
					if v, err = evalUserTypeCastValueContext(ctx, v, ut); err != nil {
						return nil, nil, err
					}
					if isJSONDomainUserType(ut) && !v.IsNullOrMissing() {
						_, goVal, _, cErr := convertDocJSONValue(colName, !ut.NotNull, v)
						if cErr != nil {
							return nil, nil, cErr
						}
						if format == collections.DocumentFormatBSON {
							goVal, cErr = convertJSONNumbersForBSONExact(sanitizeForBSON(goVal))
							if cErr != nil {
								return nil, nil, cErr
							}
						}
						setNestedMap(docMap, targetPath, goVal)
						providedCols[colName] = true
						continue
					}
				}
				setNestedMap(docMap, targetPath, queryValueToGo(v))
				providedCols[colName] = true
			}
			for colName, ut := range enumCols {
				if ut.Kind != UserTypeDomain || providedCols[colName] {
					continue
				}
				v, err := evalDomainDefaultQueryValueAndValidateContext(ctx, ut, mgr)
				if err != nil {
					return nil, nil, err
				}
				if !v.IsNullOrMissing() {
					targetPath := colName
					if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, colName); ok {
						targetPath = mappedPath
					}
					if isJSONDomainUserType(ut) {
						_, goVal, _, cErr := convertDocJSONValue(colName, !ut.NotNull, v)
						if cErr != nil {
							return nil, nil, cErr
						}
						if format == collections.DocumentFormatBSON {
							goVal, cErr = convertJSONNumbersForBSONExact(sanitizeForBSON(goVal))
							if cErr != nil {
								return nil, nil, cErr
							}
						}
						setNestedMap(docMap, targetPath, goVal)
					} else {
						setNestedMap(docMap, targetPath, queryValueToGo(v))
					}
				}
			}
			if format == collections.DocumentFormatBSON && len(ids[ri]) > 0 {
				docMap["_id"] = string(ids[ri])
			}
			encoded, err := encodeMapForFormat(docMap, format)
			if err != nil {
				return nil, nil, err
			}
			docs[ri] = encoded
		}
	}
	return ids, docs, nil
}

// serialReserveBlockSize controls how many serial IDs are reserved per durable
// high-water write. Reserving 65536 IDs with a 50% async prefetch runway
// (32768 IDs) keeps durable high-water writes off the hot path at 150K-300K+
// TPS while preserving the same gap-on-crash contract.
const (
	serialReserveBlockSize      int64 = 65536
	serialReserveSmallBlockSize int64 = 4096
	serialReserveMaxBlockSize   int64 = 1 << 20 // 1,048,576 adaptive ceiling for high-rate BIGSERIAL streams
	serialReserveMaxInt4Block   int64 = 262144  // 262,144 adaptive ceiling for high-rate 32-bit SERIAL streams
)

func serialMaxBlockSizeForMaxVal(maxVal int64) int64 {
	switch {
	case maxVal <= math.MaxInt16:
		return serialReserveSmallBlockSize
	case maxVal <= math.MaxInt32:
		return serialReserveMaxInt4Block
	default:
		return serialReserveMaxBlockSize
	}
}

func serialColumnBounds(col *collections.Collection, colName string) (blockSize, maxVal int64) {
	blockSize = serialReserveBlockSize
	maxVal = math.MaxInt64
	if col == nil {
		return blockSize, maxVal
	}
	meta := col.Meta()
	if meta.Options.RowSchema != nil {
		for _, rc := range meta.Options.RowSchema.Columns {
			if rc.Name != colName {
				continue
			}
			switch TypeFromRowColumn(rc).Kind {
			case SQLTypeInt2:
				return serialReserveSmallBlockSize, math.MaxInt16
			case SQLTypeInt4:
				return blockSize, math.MaxInt32
			}
			break
		}
	} else if meta.Options.DocumentConstraints != nil {
		for _, dc := range meta.Options.DocumentConstraints.Columns {
			if dc.Name != colName {
				continue
			}
			switch TypeFromRowColumn(dc.ToRowColumnDef()).Kind {
			case SQLTypeInt2:
				return serialReserveSmallBlockSize, math.MaxInt16
			case SQLTypeInt4:
				return blockSize, math.MaxInt32
			}
			break
		}
	}
	return blockSize, maxVal
}

type serialTableKey struct {
	dbID  any
	table string
}

type serialSeqKey struct {
	dbID   any
	table  string
	column string
}

type serialSeqEntry struct {
	mu                 sync.Mutex
	evicted            bool
	initialized        bool
	cur                int64
	persistedHighWater int64
	blockSize          int64
	blockSizeAtomic    atomic.Int64
	maxVal             int64
	// Lock-free fast-path state.
	// curAtomic >= 0 iff fast path is armed and authoritative for current value;
	// -1 is the disarmed/evicted sentinel (forces slow path under e.mu and
	// prevents a preempted reader from ever succeeding CAS(0, 1) on eviction).
	curAtomic       atomic.Int64
	highWaterAtomic atomic.Int64
	// Double-buffered async high-water prefetch state.
	// Strict lock order: prefetchMu is ALWAYS acquired outside e.mu, and
	// prefetchWG.Wait() is NEVER called while holding e.mu or prefetchMu.
	prefetchActive atomic.Bool
	prefetchMu     sync.Mutex
	prefetchWG     sync.WaitGroup
}

func (e *serialSeqEntry) startPrefetch(mgr *collections.CollectionManager, table, colName string, hw int64) {
	e.mu.Lock()
	if e.evicted || !e.initialized || e.persistedHighWater != hw || serialTableResetActive.Load() != 0 || e.persistedHighWater >= e.maxVal {
		e.mu.Unlock()
		e.prefetchActive.Store(false)
		return
	}
	persistFn := persistSerialValueFn
	e.prefetchWG.Add(1)
	e.mu.Unlock()

	go func() {
		defer e.prefetchWG.Done()
		e.runPrefetch(mgr, table, colName, hw, persistFn)
	}()
}

func (e *serialSeqEntry) runPrefetch(
	mgr *collections.CollectionManager,
	table, colName string,
	hw int64,
	persistFn func(*collections.CollectionManager, string, string, int64) error,
) {
	cleared := false
	defer func() {
		if !cleared {
			e.prefetchActive.Store(false)
		}
	}()

	e.prefetchMu.Lock()
	defer e.prefetchMu.Unlock()

	e.mu.Lock()
	if e.evicted || !e.initialized || e.persistedHighWater != hw || serialTableResetActive.Load() != 0 || e.persistedHighWater >= e.maxVal {
		e.mu.Unlock()
		return
	}
	remaining := e.maxVal - e.persistedHighWater
	step := e.blockSize
	if step <= 0 {
		step = serialReserveBlockSize
	}
	if remaining < step {
		step = remaining
	}
	targetHW := e.persistedHighWater + step
	e.mu.Unlock()

	if err := persistFn(mgr, table, colName, targetHW); err != nil {
		return
	}

	e.mu.Lock()
	if !e.evicted && e.initialized && targetHW > e.persistedHighWater {
		e.persistedHighWater = targetHW
		// Clear prefetchActive BEFORE publishing targetHW so any fast-path
		// batch that observes targetHW and crosses its midpoint can immediately
		// claim the next prefetch (a reader still observing old hw exits safely
		// in startPrefetch because e.persistedHighWater != hw).
		e.prefetchActive.Store(false)
		cleared = true
		if e.curAtomic.Load() >= 0 {
			e.highWaterAtomic.Store(targetHW)
		}
	}
	e.mu.Unlock()
}

func (e *serialSeqEntry) disarmFastPathLocked() {
	e.highWaterAtomic.Store(0)
	if prev := e.curAtomic.Swap(-1); prev >= 0 {
		e.cur = prev
	}
}

func (e *serialSeqEntry) armFastPathLocked() {
	if e.blockSize > 0 {
		e.blockSizeAtomic.Store(e.blockSize)
	}
	if !e.evicted && e.initialized && e.cur >= 0 && e.cur < e.persistedHighWater {
		e.highWaterAtomic.Store(e.persistedHighWater)
		e.curAtomic.Store(e.cur)
		return
	}
	e.highWaterAtomic.Store(0)
	e.curAtomic.Store(-1)
}

var (
	serialSeqMu            sync.RWMutex
	serialSeqMap           = make(map[serialSeqKey]*serialSeqEntry)
	serialSeqFastMap       sync.Map // map[serialSeqKey]*serialSeqEntry for O(1) lock-free lookup & O(1) registration
	serialTableResets      = make(map[serialTableKey]chan struct{})
	serialTableResetActive atomic.Int64

	// persistSerialValueFn and deletePersistedTableSerialDocsFn are indirections
	// used by unit tests to observe concurrent persistence and reset behavior
	// without holding serialSeqMu.
	persistSerialValueFn             = savePersistedSerialValue
	deletePersistedTableSerialDocsFn = deletePersistedTableSerialDocs
)

func lockSerialSeqEntry(key serialSeqKey) *serialSeqEntry {
	tkey := serialTableKey{dbID: key.dbID, table: key.table}
	for {
		serialSeqMu.RLock()
		if waitCh, resetting := serialTableResets[tkey]; resetting {
			serialSeqMu.RUnlock()
			<-waitCh
			continue
		}
		e, ok := serialSeqMap[key]
		serialSeqMu.RUnlock()
		if !ok {
			serialSeqMu.Lock()
			if waitCh, resetting := serialTableResets[tkey]; resetting {
				serialSeqMu.Unlock()
				<-waitCh
				continue
			}
			e, ok = serialSeqMap[key]
			if !ok {
				ownedKey := serialSeqKey{
					dbID:   key.dbID,
					table:  strings.Clone(key.table),
					column: strings.Clone(key.column),
				}
				e = &serialSeqEntry{}
				e.curAtomic.Store(-1)
				serialSeqMap[ownedKey] = e
				serialSeqFastMap.Store(ownedKey, e)
			}
			serialSeqMu.Unlock()
		}
		e.mu.Lock()
		if !e.evicted {
			e.disarmFastPathLocked()
			return e
		}
		e.mu.Unlock()
	}
}

// lockSerialSeqEntryForPersist locks key for a high-water mutation that may
// call persistSerialValueFn, preserving the strict lock order where
// e.prefetchMu is ALWAYS acquired outside e.mu. Callers MUST unlock with
// unlockSerialSeqEntryForPersist.
func lockSerialSeqEntryForPersist(key serialSeqKey) *serialSeqEntry {
	for {
		e := lockSerialSeqEntry(key)
		e.mu.Unlock()
		e.prefetchMu.Lock()
		e.mu.Lock()
		if !e.evicted {
			e.disarmFastPathLocked()
			return e
		}
		e.mu.Unlock()
		e.prefetchMu.Unlock()
	}
}

func unlockSerialSeqEntryForPersist(e *serialSeqEntry) {
	e.mu.Unlock()
	e.prefetchMu.Unlock()
}

func evictSerialSeqEntry(key serialSeqKey) {
	serialSeqMu.Lock()
	e, ok := serialSeqMap[key]
	if ok {
		delete(serialSeqMap, key)
		serialSeqFastMap.Delete(key)
	}
	serialSeqMu.Unlock()
	if ok {
		e.mu.Lock()
		e.evicted = true
		e.initialized = false
		e.disarmFastPathLocked()
		e.cur = 0
		e.persistedHighWater = 0
		e.mu.Unlock()
		e.prefetchWG.Wait()
	}
}

type persistedSerialRecord struct {
	Table  string `json:"table"`
	Column string `json:"column"`
	Value  int64  `json:"value"`
}

func serialSeqDocID(table, colName string) []byte {
	return []byte(fmt.Sprintf("%d:%s:%s", len(table), table, colName))
}

func serialSeqTablePrefix(table string) string {
	return fmt.Sprintf("%d:%s:", len(table), table)
}

func openOrCreateSequencesCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedSequencesCollection)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name: reservedSequencesCollection,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedSequencesCollection)
}

func loadPersistedSerialValue(mgr *collections.CollectionManager, table, colName string) (int64, bool, error) {
	if mgr == nil {
		return 0, false, nil
	}
	col, err := mgr.OpenCollection(reservedSequencesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	raw, err := col.Get(serialSeqDocID(table, colName))
	if err != nil {
		return 0, false, err
	}
	if len(raw) == 0 {
		return 0, false, nil
	}
	var rec persistedSerialRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return 0, false, fmt.Errorf("treedb/sql: corrupt SERIAL sequence metadata for %s.%s: %w", table, colName, err)
	}
	return rec.Value, true, nil
}

func savePersistedSerialValue(mgr *collections.CollectionManager, table, colName string, val int64) error {
	if mgr == nil {
		return nil
	}
	col, err := openOrCreateSequencesCollection(mgr)
	if err != nil {
		return err
	}
	id := serialSeqDocID(table, colName)
	payload, err := json.Marshal(persistedSerialRecord{
		Table:  table,
		Column: colName,
		Value:  val,
	})
	if err != nil {
		return err
	}
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace(id, payload)
		if err != nil {
			return err
		}
		if matched {
			return nil
		}
	}
	_, err = col.InsertBatch([][]byte{id}, [][]byte{payload})
	return err
}

func deletePersistedTableSerialDocs(mgr *collections.CollectionManager, table string) {
	col, err := mgr.OpenCollection(reservedSequencesCollection)
	if err != nil {
		return
	}
	prefix := serialSeqTablePrefix(table)
	var toDelete [][]byte
	_, _ = col.ScanDocumentIDsFunc(math.MaxInt, func(id []byte) (bool, error) {
		if strings.HasPrefix(string(id), prefix) {
			toDelete = append(toDelete, append([]byte(nil), id...))
		}
		return true, nil
	})
	if len(toDelete) > 0 {
		_, _ = col.DeleteBatch(toDelete)
	}
}

func deletePersistedTableSerialSequences(mgr *collections.CollectionManager, table string) {
	if mgr == nil {
		return
	}
	dbID := mgr.BackendIdentity()
	tkey := serialTableKey{dbID: dbID, table: table}
	var done chan struct{}
	var evicted []*serialSeqEntry
	for {
		serialSeqMu.Lock()
		if waitCh, resetting := serialTableResets[tkey]; resetting {
			serialSeqMu.Unlock()
			<-waitCh
			continue
		}
		serialTableResetActive.Add(1)
		done = make(chan struct{})
		serialTableResets[tkey] = done
		for k, e := range serialSeqMap {
			if k.dbID == dbID && k.table == table {
				delete(serialSeqMap, k)
				serialSeqFastMap.Delete(k)
				evicted = append(evicted, e)
			}
		}
		serialSeqMu.Unlock()
		break
	}
	defer func() {
		serialSeqMu.Lock()
		delete(serialTableResets, tkey)
		serialSeqMu.Unlock()
		close(done)
		serialTableResetActive.Add(-1)
	}()
	for _, e := range evicted {
		e.mu.Lock()
		e.evicted = true
		e.initialized = false
		e.disarmFastPathLocked()
		e.cur = 0
		e.persistedHighWater = 0
		e.mu.Unlock()
	}
	for _, e := range evicted {
		e.prefetchWG.Wait()
	}
	deletePersistedTableSerialDocsFn(mgr, table)
}

func resetTableSerialSequences(mgr *collections.CollectionManager, table string) {
	deletePersistedTableSerialSequences(mgr, table)
}

func initColumnSerialSequence(mgr *collections.CollectionManager, table, colName string, initialVal int64) {
	if mgr == nil {
		return
	}
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: table, column: colName}
	if initialVal > 0 {
		entry := lockSerialSeqEntryForPersist(key)
		entry.initialized = true
		entry.cur = initialVal
		entry.persistedHighWater = initialVal
		if entry.maxVal <= 0 || entry.blockSize <= 0 {
			col, _ := mgr.OpenCollection(table)
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
		}
		_ = persistSerialValueFn(mgr, table, colName, initialVal)
		entry.armFastPathLocked()
		unlockSerialSeqEntryForPersist(entry)
		return
	}
	evictSerialSeqEntry(key)
	if col, err := mgr.OpenCollection(reservedSequencesCollection); err == nil {
		_, _ = col.DeleteDocument(serialSeqDocID(table, colName))
	}
}

func seedSerialColumnMax(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
) (int64, error) {
	if col == nil {
		return 0, nil
	}
	nonEmpty := false
	if _, err := col.ScanDocumentIDsFunc(1, func(_ []byte) (bool, error) {
		nonEmpty = true
		return false, nil
	}); err != nil {
		return 0, err
	}
	if !nonEmpty {
		return 0, nil
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: table,
		PostProject:    []query.NamedExpr{{Name: colName, Expr: query.Field(colName)}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return 0, err
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return 0, err
	}
	var maxVal int64
	for _, r := range res.Rows {
		if len(r.Values) == 0 {
			continue
		}
		v := r.Values[0]
		switch v.Kind {
		case query.KindInt64:
			if v.I64 > maxVal {
				maxVal = v.I64
			}
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 && int64(v.U64) > maxVal {
				maxVal = int64(v.U64)
			}
		}
	}
	return maxVal, nil
}

func nextSerialValue(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
) (int64, error) {
	if scope := stagedSerialScopeFromContext(ctx, table); scope != nil {
		return scope.next(colName)
	}
	var dbID any
	if mgr != nil {
		dbID = mgr.BackendIdentity()
	}
	key := serialSeqKey{dbID: dbID, table: table, column: colName}
	if serialTableResetActive.Load() == 0 {
		if v, ok := serialSeqFastMap.Load(key); ok {
			e := v.(*serialSeqEntry)
			for {
				c := e.curAtomic.Load()
				hw := e.highWaterAtomic.Load()
				if c < 0 || c >= hw {
					break
				}
				maxV := e.maxVal
				if maxV <= 0 {
					maxV = math.MaxInt64
				}
				if c >= maxV {
					break
				}
				nextVal := c + 1
				if e.curAtomic.CompareAndSwap(c, nextVal) {
					block := e.blockSizeAtomic.Load()
					if block <= 0 {
						block = serialReserveBlockSize
					}
					trigger := hw - block/2
					if hw < maxV &&
						c < trigger && nextVal >= trigger &&
						serialTableResetActive.Load() == 0 &&
						e.prefetchActive.CompareAndSwap(false, true) {
						e.startPrefetch(mgr, table, colName, hw)
					}
					return nextVal, nil
				}
			}
		}
	}
	for {
		entry := lockSerialSeqEntry(key)
		if !entry.initialized {
			persisted, _, err := loadPersistedSerialValue(mgr, table, colName)
			if err != nil {
				entry.mu.Unlock()
				return 0, err
			}
			maxVal, err := seedSerialColumnMax(ctx, mgr, col, table, colName)
			if err != nil {
				entry.mu.Unlock()
				return 0, err
			}
			if persisted > maxVal {
				maxVal = persisted
			}
			entry.cur = maxVal
			entry.persistedHighWater = persisted
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
			entry.initialized = true
		}
		if entry.maxVal <= 0 || entry.blockSize <= 0 {
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
		}
		if entry.cur >= entry.maxVal {
			entry.mu.Unlock()
			return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
		}
		if entry.cur >= entry.persistedHighWater {
			// Strict lock order: acquire prefetchMu outside e.mu to serialize
			// against any in-flight async high-water prefetch without deadlock.
			entry.mu.Unlock()
			entry.prefetchMu.Lock()
			entry.mu.Lock()
			if entry.evicted {
				entry.mu.Unlock()
				entry.prefetchMu.Unlock()
				continue
			}
			entry.disarmFastPathLocked()
			if entry.cur >= entry.maxVal {
				entry.mu.Unlock()
				entry.prefetchMu.Unlock()
				return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
			}
			if entry.cur >= entry.persistedHighWater {
				nextBlockSize := entry.blockSize
				if entry.persistedHighWater >= 2*serialReserveBlockSize {
					if maxBlock := serialMaxBlockSizeForMaxVal(entry.maxVal); nextBlockSize < maxBlock {
						doubled := nextBlockSize * 2
						if doubled > maxBlock || doubled <= 0 {
							doubled = maxBlock
						}
						nextBlockSize = doubled
					}
				}
				remaining := entry.maxVal - entry.cur
				step := nextBlockSize
				if remaining < step {
					step = remaining
				}
				newHighWater := entry.cur + step
				if err := persistSerialValueFn(mgr, table, colName, newHighWater); err != nil {
					entry.mu.Unlock()
					entry.prefetchMu.Unlock()
					return 0, err
				}
				if nextBlockSize != entry.blockSize {
					entry.blockSize = nextBlockSize
					entry.blockSizeAtomic.Store(nextBlockSize)
				}
				entry.persistedHighWater = newHighWater
			}
			next := entry.cur + 1
			entry.cur = next
			entry.armFastPathLocked()
			entry.mu.Unlock()
			entry.prefetchMu.Unlock()
			return next, nil
		}
		next := entry.cur + 1
		entry.cur = next
		entry.armFastPathLocked()
		entry.mu.Unlock()
		return next, nil
	}
}

func nextSerialValues(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
	count int,
) (int64, error) {
	if count <= 0 {
		return 0, nil
	}
	if count == 1 {
		return nextSerialValue(ctx, mgr, col, table, colName)
	}
	n := int64(count)
	if scope := stagedSerialScopeFromContext(ctx, table); scope != nil {
		first := int64(0)
		for i := 0; i < count; i++ {
			v, err := scope.next(colName)
			if err != nil {
				return 0, err
			}
			if i == 0 {
				first = v
			}
		}
		return first, nil
	}
	var dbID any
	if mgr != nil {
		dbID = mgr.BackendIdentity()
	}
	key := serialSeqKey{dbID: dbID, table: table, column: colName}
	if serialTableResetActive.Load() == 0 {
		if v, ok := serialSeqFastMap.Load(key); ok {
			e := v.(*serialSeqEntry)
			for {
				c := e.curAtomic.Load()
				hw := e.highWaterAtomic.Load()
				if c < 0 || c >= hw {
					break
				}
				maxV := e.maxVal
				if maxV <= 0 {
					maxV = math.MaxInt64
				}
				if n > maxV-c || c+n > hw {
					break
				}
				endVal := c + n
				if e.curAtomic.CompareAndSwap(c, endVal) {
					block := e.blockSizeAtomic.Load()
					if block <= 0 {
						block = serialReserveBlockSize
					}
					trigger := hw - block/2
					if hw < maxV &&
						c < trigger && endVal >= trigger &&
						serialTableResetActive.Load() == 0 &&
						e.prefetchActive.CompareAndSwap(false, true) {
						e.startPrefetch(mgr, table, colName, hw)
					}
					return c + 1, nil
				}
			}
		}
	}
	for {
		entry := lockSerialSeqEntry(key)
		if !entry.initialized {
			persisted, _, err := loadPersistedSerialValue(mgr, table, colName)
			if err != nil {
				entry.mu.Unlock()
				return 0, err
			}
			maxVal, err := seedSerialColumnMax(ctx, mgr, col, table, colName)
			if err != nil {
				entry.mu.Unlock()
				return 0, err
			}
			if persisted > maxVal {
				maxVal = persisted
			}
			entry.cur = maxVal
			entry.persistedHighWater = persisted
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
			entry.initialized = true
		}
		if entry.maxVal <= 0 || entry.blockSize <= 0 {
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
		}
		if n > entry.maxVal-entry.cur {
			entry.mu.Unlock()
			return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
		}
		if entry.cur+n > entry.persistedHighWater {
			// Strict lock order: acquire prefetchMu outside e.mu to serialize
			// against any in-flight async high-water prefetch without deadlock.
			entry.mu.Unlock()
			entry.prefetchMu.Lock()
			entry.mu.Lock()
			if entry.evicted {
				entry.mu.Unlock()
				entry.prefetchMu.Unlock()
				continue
			}
			entry.disarmFastPathLocked()
			if n > entry.maxVal-entry.cur {
				entry.mu.Unlock()
				entry.prefetchMu.Unlock()
				return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
			}
			if entry.cur+n > entry.persistedHighWater {
				nextBlockSize := entry.blockSize
				if entry.persistedHighWater >= 2*serialReserveBlockSize {
					if maxBlock := serialMaxBlockSizeForMaxVal(entry.maxVal); nextBlockSize < maxBlock {
						doubled := nextBlockSize * 2
						if doubled > maxBlock || doubled <= 0 {
							doubled = maxBlock
						}
						nextBlockSize = doubled
					}
				}
				remaining := entry.maxVal - entry.cur
				step := nextBlockSize
				if n > step {
					step = n
				}
				if remaining < step {
					step = remaining
				}
				newHighWater := entry.cur + step
				if err := persistSerialValueFn(mgr, table, colName, newHighWater); err != nil {
					entry.mu.Unlock()
					entry.prefetchMu.Unlock()
					return 0, err
				}
				if nextBlockSize != entry.blockSize {
					entry.blockSize = nextBlockSize
					entry.blockSizeAtomic.Store(nextBlockSize)
				}
				entry.persistedHighWater = newHighWater
			}
			start := entry.cur + 1
			prevCur := entry.cur
			entry.cur += n
			hw := entry.persistedHighWater
			trigger := hw - entry.blockSize/2
			shouldPrefetch := hw < entry.maxVal && prevCur < trigger && entry.cur >= trigger && serialTableResetActive.Load() == 0
			entry.armFastPathLocked()
			entry.mu.Unlock()
			entry.prefetchMu.Unlock()
			if shouldPrefetch && entry.prefetchActive.CompareAndSwap(false, true) {
				entry.startPrefetch(mgr, table, colName, hw)
			}
			return start, nil
		}
		start := entry.cur + 1
		prevCur := entry.cur
		entry.cur += n
		hw := entry.persistedHighWater
		trigger := hw - entry.blockSize/2
		shouldPrefetch := hw < entry.maxVal && prevCur < trigger && entry.cur >= trigger && serialTableResetActive.Load() == 0
		entry.armFastPathLocked()
		entry.mu.Unlock()
		if shouldPrefetch && entry.prefetchActive.CompareAndSwap(false, true) {
			entry.startPrefetch(mgr, table, colName, hw)
		}
		return start, nil
	}
}

func observeSerialValue(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
	val int64,
) error {
	if scope := stagedSerialScopeFromContext(ctx, table); scope != nil {
		scope.observe(colName, val)
		return nil
	}
	var dbID any
	if mgr != nil {
		dbID = mgr.BackendIdentity()
	}
	key := serialSeqKey{dbID: dbID, table: table, column: colName}
	for {
		entry := lockSerialSeqEntry(key)
		if !entry.initialized {
			persisted, _, err := loadPersistedSerialValue(mgr, table, colName)
			if err != nil {
				entry.mu.Unlock()
				return err
			}
			maxVal, err := seedSerialColumnMax(ctx, mgr, col, table, colName)
			if err != nil {
				entry.mu.Unlock()
				return err
			}
			if persisted > maxVal {
				maxVal = persisted
			}
			entry.cur = maxVal
			entry.persistedHighWater = persisted
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
			entry.initialized = true
		}
		if entry.maxVal <= 0 || entry.blockSize <= 0 {
			entry.blockSize, entry.maxVal = serialColumnBounds(col, colName)
		}
		target := val
		if entry.cur > target {
			target = entry.cur
		}
		if target > entry.persistedHighWater {
			entry.mu.Unlock()
			entry.prefetchMu.Lock()
			entry.mu.Lock()
			if entry.evicted {
				entry.mu.Unlock()
				entry.prefetchMu.Unlock()
				continue
			}
			entry.disarmFastPathLocked()
			target = val
			if entry.cur > target {
				target = entry.cur
			}
			if target > entry.persistedHighWater {
				if err := persistSerialValueFn(mgr, table, colName, target); err != nil {
					entry.mu.Unlock()
					entry.prefetchMu.Unlock()
					return err
				}
				entry.persistedHighWater = target
			}
			if target > entry.cur {
				entry.cur = target
			}
			entry.armFastPathLocked()
			entry.mu.Unlock()
			entry.prefetchMu.Unlock()
			return nil
		}
		if target > entry.cur {
			entry.cur = target
		}
		entry.armFastPathLocked()
		entry.mu.Unlock()
		return nil
	}
}

func isDefaultKeywordExpr(expr Expr) bool {
	id, ok := expr.(*IdentExpr)
	return ok && len(id.Parts) == 1 && (len(id.quotedParts) == 0 || !id.quotedParts[0]) && strings.EqualFold(id.Parts[0], "DEFAULT")
}

// Bounded power-of-two size-classed sync.Pool for transient []collections.RowValue
// insert batch slabs (16 .. 16384 cells). Used only on paths (e.g. execInsertRowSchema)
// that strictly release the slabs before returning; every returned slab is cleared
// across its full capacity before Put to prevent GC retention and cross-query leaks.
const (
	minPooledRowValuesSlabShift = 4                                // 16 cells
	maxPooledRowValuesSlabShift = 14                               // 16384 cells
	maxPooledRowValuesSlabLen   = 1 << maxPooledRowValuesSlabShift // 16384 cells
	rowValuesSlabPoolCount      = maxPooledRowValuesSlabShift - minPooledRowValuesSlabShift + 1

	insertCellChunkMinRows  = 16
	insertCellChunkMaxRows  = 256
	insertCellChunkMaxCells = maxPooledRowValuesSlabLen
)

type pooledRowValuesSlab struct {
	buf      []collections.RowValue
	classIdx uint8
}

var rowValuesSlabPools [rowValuesSlabPoolCount]sync.Pool

func rowValuesSlabPoolClass(n int) (classIdx int, classCap int, ok bool) {
	if n <= 0 || n > maxPooledRowValuesSlabLen {
		return 0, 0, false
	}
	if n <= (1 << minPooledRowValuesSlabShift) {
		return 0, 1 << minPooledRowValuesSlabShift, true
	}
	shift := bits.Len(uint(n - 1))
	return shift - minPooledRowValuesSlabShift, 1 << shift, true
}

func getPooledRowValuesSlab(n int) ([]collections.RowValue, *pooledRowValuesSlab) {
	if n <= 0 {
		return nil, nil
	}
	classIdx, classCap, ok := rowValuesSlabPoolClass(n)
	if !ok {
		return make([]collections.RowValue, n), nil
	}
	if v := rowValuesSlabPools[classIdx].Get(); v != nil {
		if h, valid := v.(*pooledRowValuesSlab); valid && cap(h.buf) == classCap && int(h.classIdx) == classIdx {
			return h.buf[:n:n], h
		}
	}
	buf := make([]collections.RowValue, classCap)
	h := &pooledRowValuesSlab{
		buf:      buf,
		classIdx: uint8(classIdx),
	}
	return buf[:n:n], h
}

func putPooledRowValuesSlab(h *pooledRowValuesSlab) {
	if h == nil || cap(h.buf) == 0 {
		return
	}
	idx := int(h.classIdx)
	if idx >= len(rowValuesSlabPools) {
		return
	}
	classCap := 1 << (minPooledRowValuesSlabShift + idx)
	if cap(h.buf) != classCap {
		return
	}
	full := h.buf[:classCap:classCap]
	clear(full)
	h.buf = full
	rowValuesSlabPools[idx].Put(h)
}

const insertSingleRowInlineCols = 16

type insertSingleRowLease struct {
	ids       [1][]byte
	rowValues [1][]collections.RowValue
	idBytes   [16]byte
	cells     [insertSingleRowInlineCols]collections.RowValue
	usedCells int
}

var insertSingleRowLeasePool = sync.Pool{
	New: func() any {
		return &insertSingleRowLease{}
	},
}

const insertMultiRowSlicePoolMaxCap = 8192

var insertIDsSlicePool = sync.Pool{
	New: func() any {
		s := make([][]byte, 0, 64)
		return &s
	},
}

var insertRowValuesSlicePool = sync.Pool{
	New: func() any {
		s := make([][]collections.RowValue, 0, 64)
		return &s
	},
}

func acquireInsertIDsSlice(n int) (*[][]byte, [][]byte) {
	if n <= 0 || n > insertMultiRowSlicePoolMaxCap {
		return nil, make([][]byte, n)
	}
	sp := insertIDsSlicePool.Get().(*[][]byte)
	s := *sp
	if cap(s) < n {
		allocCap := 64
		for allocCap < n {
			allocCap <<= 1
		}
		if allocCap > insertMultiRowSlicePoolMaxCap {
			allocCap = insertMultiRowSlicePoolMaxCap
		}
		s = make([][]byte, n, allocCap)
		*sp = s[:0]
	} else {
		s = s[:n]
	}
	return sp, s
}

func releaseInsertIDsSlice(sp *[][]byte) {
	if sp == nil {
		return
	}
	s := *sp
	c := cap(s)
	if c == 0 || c > insertMultiRowSlicePoolMaxCap {
		if c > 0 {
			clear(s[:c])
		}
		*sp = nil
		return
	}
	clear(s[:c])
	*sp = s[:0]
	insertIDsSlicePool.Put(sp)
}

func acquireInsertRowValuesSlice(n int) (*[][]collections.RowValue, [][]collections.RowValue) {
	if n <= 0 || n > insertMultiRowSlicePoolMaxCap {
		return nil, make([][]collections.RowValue, n)
	}
	sp := insertRowValuesSlicePool.Get().(*[][]collections.RowValue)
	s := *sp
	if cap(s) < n {
		allocCap := 64
		for allocCap < n {
			allocCap <<= 1
		}
		if allocCap > insertMultiRowSlicePoolMaxCap {
			allocCap = insertMultiRowSlicePoolMaxCap
		}
		s = make([][]collections.RowValue, n, allocCap)
		*sp = s[:0]
	} else {
		s = s[:n]
	}
	return sp, s
}

func releaseInsertRowValuesSlice(sp *[][]collections.RowValue) {
	if sp == nil {
		return
	}
	s := *sp
	c := cap(s)
	if c == 0 || c > insertMultiRowSlicePoolMaxCap {
		if c > 0 {
			clear(s[:c])
		}
		*sp = nil
		return
	}
	clear(s[:c])
	*sp = s[:0]
	insertRowValuesSlicePool.Put(sp)
}

type insertRowValuesLease struct {
	single         *insertSingleRowLease
	idsPoolPtr     *[][]byte
	rowValsPoolPtr *[][]collections.RowValue
	inline         [8]*pooledRowValuesSlab
	n              int
	extra          []*pooledRowValuesSlab
}

func (l *insertRowValuesLease) add(h *pooledRowValuesSlab) {
	if h == nil {
		return
	}
	if l.n < len(l.inline) {
		l.inline[l.n] = h
		l.n++
		return
	}
	l.extra = append(l.extra, h)
}

func (l *insertRowValuesLease) release() {
	if s := l.single; s != nil {
		l.single = nil
		s.ids[0] = nil
		s.rowValues[0] = nil
		s.idBytes = [16]byte{}
		if n := s.usedCells; n > 0 {
			if n > len(s.cells) {
				n = len(s.cells)
			}
			clear(s.cells[:n])
			s.usedCells = 0
		}
		insertSingleRowLeasePool.Put(s)
	}
	if sp := l.idsPoolPtr; sp != nil {
		l.idsPoolPtr = nil
		releaseInsertIDsSlice(sp)
	}
	if sp := l.rowValsPoolPtr; sp != nil {
		l.rowValsPoolPtr = nil
		releaseInsertRowValuesSlice(sp)
	}
	for i := 0; i < l.n; i++ {
		putPooledRowValuesSlab(l.inline[i])
		l.inline[i] = nil
	}
	l.n = 0
	for i, h := range l.extra {
		putPooledRowValuesSlab(h)
		l.extra[i] = nil
	}
	l.extra = nil
}

func encodeOrderedRowPKIDInto(dst []byte, col collections.RowColumnDef, v collections.RowValue) bool {
	if v.IsNull || len(dst) < 16 {
		return false
	}
	var u uint64
	switch col.Type {
	case collections.RowColInt64:
		u = uint64(v.Int64) ^ (uint64(1) << 63)
	case collections.RowColUint64:
		u = v.Uint64
	case collections.RowColFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return false
		}
		f := v.Float64
		if f == 0 {
			f = 0 // canonicalize -0.0 to +0.0 to match collections.EncodeRowPrimaryKeyID
		}
		bitsVal := math.Float64bits(f)
		if bitsVal&(uint64(1)<<63) != 0 {
			bitsVal = ^bitsVal
		} else {
			bitsVal ^= uint64(1) << 63
		}
		u = bitsVal
	default:
		return false
	}
	for i := 15; i >= 0; i-- {
		dst[i] = pkLowerHexDigits[u&0xf]
		u >>= 4
	}
	return true
}

func execInsertRowSchema(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	stmt *InsertStmt,
	params []ParamValue,
	idColIdx int,
) (int64, error) {
	ids, rowValues, lease, err := prepareInsertRowSchemaCore(ctx, mgr, col, schema, stmt, params, idColIdx, true)
	if err != nil {
		return 0, err
	}
	defer lease.release()
	if _, err := col.InsertRowBatch(ids, rowValues); err != nil {
		return 0, err
	}
	return int64(len(stmt.Rows)), nil
}

func prepareInsertRowSchema(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	stmt *InsertStmt,
	params []ParamValue,
	idColIdx int,
) ([][]byte, [][]collections.RowValue, error) {
	ids, rowValues, _, err := prepareInsertRowSchemaCore(ctx, mgr, col, schema, stmt, params, idColIdx, false)
	return ids, rowValues, err
}

func prepareInsertRowSchemaCore(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	stmt *InsertStmt,
	params []ParamValue,
	idColIdx int,
	usePool bool,
) (retIDs [][]byte, retRowValues [][]collections.RowValue, lease insertRowValuesLease, retErr error) {
	defer func() {
		if retErr != nil {
			lease.release()
		}
	}()
	numSchemaCols := len(schema.Columns)
	pkSchemaIdx := -1
	idSchemaIdx := -1
	var schemaColByName map[string]int
	if numSchemaCols > insertSingleRowInlineCols {
		schemaColByName = make(map[string]int, numSchemaCols)
		for i, sc := range schema.Columns {
			schemaColByName[sc.Name] = i
			if sc.PrimaryKey {
				pkSchemaIdx = i
			}
			if sc.Name == "_id" {
				idSchemaIdx = i
			}
		}
	} else {
		for i, sc := range schema.Columns {
			if sc.PrimaryKey {
				pkSchemaIdx = i
			}
			if sc.Name == "_id" {
				idSchemaIdx = i
			}
		}
	}
	hasDeclaredIDCol := idSchemaIdx >= 0

	var colsBuf [insertSingleRowInlineCols]string
	cols := stmt.Columns
	if len(cols) == 0 {
		if numSchemaCols == 0 {
			return nil, nil, lease, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if numSchemaCols <= len(colsBuf) {
			cols = colsBuf[:numSchemaCols]
		} else {
			cols = make([]string, numSchemaCols)
		}
		for i, sc := range schema.Columns {
			cols[i] = sc.Name
		}
		idColIdx = idSchemaIdx
	}

	// Map each INSERT column to its schema index; reject unknown columns fail-closed.
	var insertToSchemaBuf [insertSingleRowInlineCols]int
	var insertToSchema []int
	if len(cols) <= len(insertToSchemaBuf) {
		insertToSchema = insertToSchemaBuf[:len(cols)]
	} else {
		insertToSchema = make([]int, len(cols))
	}
	var providedBuf [insertSingleRowInlineCols]bool
	var provided []bool
	if numSchemaCols <= len(providedBuf) {
		provided = providedBuf[:numSchemaCols]
	} else {
		provided = make([]bool, numSchemaCols)
	}
	for ci, colName := range cols {
		if ci == idColIdx {
			if hasDeclaredIDCol {
				insertToSchema[ci] = idSchemaIdx
				provided[idSchemaIdx] = true
			} else {
				insertToSchema[ci] = -1
			}
			continue
		}
		var si int
		var ok bool
		if schemaColByName != nil {
			si, ok = schemaColByName[colName]
		} else {
			si = rowSchemaColumnIndexByName(schema, colName)
			ok = si >= 0
		}
		if !ok {
			return nil, nil, lease, fmt.Errorf("treedb/sql: unknown column %q for row_schema table %q", colName, stmt.Table)
		}
		insertToSchema[ci] = si
		provided[si] = true
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, nil, lease, err
	}
	for si, sc := range schema.Columns {
		if !provided[si] && !sc.Nullable && !sc.AutoIncrement && sc.GeneratedExpr == "" && sc.DefaultExpr == "" && !hasEffectiveDomainDefault(enumCols, sc.Name) {
			return nil, nil, lease, fmt.Errorf("treedb/sql: missing required NOT NULL column %q in INSERT into %q", sc.Name, stmt.Table)
		}
	}

	numRows := len(stmt.Rows)
	var (
		ids       [][]byte
		rowValues [][]collections.RowValue
		single    *insertSingleRowLease
	)
	if usePool && numRows == 1 {
		single = insertSingleRowLeasePool.Get().(*insertSingleRowLease)
		lease.single = single
		ids = single.ids[:]
		rowValues = single.rowValues[:]
	} else if usePool && numRows > 1 && numRows <= insertMultiRowSlicePoolMaxCap {
		lease.idsPoolPtr, ids = acquireInsertIDsSlice(numRows)
		lease.rowValsPoolPtr, rowValues = acquireInsertRowValuesSlice(numRows)
	} else {
		ids = make([][]byte, numRows)
		rowValues = make([][]collections.RowValue, numRows)
	}

	var stmtCtx context.Context
	getStmtCtx := func() context.Context {
		if stmtCtx == nil {
			stmtCtx = ensureColumnDefaultStatementCtx(ctx)
		}
		return stmtCtx
	}
	evalInsertDefault := func(sc collections.RowColumnDef) (collections.RowValue, error) {
		evalCol := sc
		ut, isEnum := enumCols[sc.Name]
		if isEnum {
			evalCol = resolveColumnDefaultDomainType(evalCol, ut)
		}
		var (
			rv  collections.RowValue
			err error
		)
		if isEnum && ut.Kind == UserTypeDomain && evalCol.Type == collections.RowColFloat32Vector {
			defExpr, pErr := parseCheckExprCached(evalCol.DefaultExpr)
			if pErr != nil {
				return collections.RowValue{}, pErr
			}
			rv, err = evalExprToDomainRowValueContext(getStmtCtx(), defExpr, nil, ut, evalCol, mgr)
			if err != nil {
				return collections.RowValue{}, err
			}
		} else {
			rv, err = evalColumnDefaultRowValue(getStmtCtx(), evalCol, mgr)
			if err != nil {
				return collections.RowValue{}, err
			}
			if isEnum {
				if ut.Kind == UserTypeDomain {
					rv, err = coerceRowValueForDomainContext(ctx, ut, evalCol, rv)
					if err != nil {
						return collections.RowValue{}, err
					}
				} else if err := validateRowValueForEnumContext(ctx, ut, rv); err != nil {
					return collections.RowValue{}, err
				}
			}
		}
		if rv.IsNull && !sc.Nullable {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", sc.Name)
		}
		return rv, nil
	}

	var (
		assignedBuf       [insertSingleRowInlineCols]bool
		assigned          []bool
		cellSlab          []collections.RowValue
		cellSlabPos       int
		nextCellChunkRows = insertCellChunkMinRows
		idSlab            []byte
		idSlabPos         int
		nextIDChunkRows   = insertCellChunkMinRows
		hasGeneratedCols  = rowSchemaHasGeneratedCols(schema)
	)
	if single != nil {
		idSlab = single.idBytes[:]
	}
	if numRows > 0 && numSchemaCols > 0 {
		if numSchemaCols <= len(assignedBuf) {
			assigned = assignedBuf[:numSchemaCols]
		} else {
			assigned = make([]bool, numSchemaCols)
		}
	}
	allocFixedHexPKID := func(ri int, col collections.RowColumnDef, v collections.RowValue) ([]byte, error) {
		if v.IsNull || (col.Type != collections.RowColInt64 && col.Type != collections.RowColUint64 && col.Type != collections.RowColFloat64) {
			return rowValueToIDBytes(col, v)
		}
		if idSlabPos+16 > len(idSlab) {
			rem := numRows - ri
			chunkRows := 1
			if numRows > 1 {
				chunkRows = nextIDChunkRows
				if chunkRows > rem {
					chunkRows = rem
				}
				if nextIDChunkRows < insertCellChunkMaxRows {
					nextIDChunkRows *= 4
					if nextIDChunkRows > insertCellChunkMaxRows {
						nextIDChunkRows = insertCellChunkMaxRows
					}
				}
			}
			idSlab = make([]byte, chunkRows*16)
			idSlabPos = 0
		}
		dst := idSlab[idSlabPos : idSlabPos+16 : idSlabPos+16]
		if encodeOrderedRowPKIDInto(dst, col, v) {
			idSlabPos += 16
			return dst, nil
		}
		return rowValueToIDBytes(col, v)
	}

	var statementTimestamp string
	for ri, row := range stmt.Rows {
		if len(row) > len(cols) {
			return nil, nil, lease, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(cols))
		}
		for ci := len(row); ci < len(cols); ci++ {
			si := insertToSchema[ci]
			if si >= 0 && !schema.Columns[si].Nullable && !schema.Columns[si].AutoIncrement && schema.Columns[si].GeneratedExpr == "" && schema.Columns[si].DefaultExpr == "" && !hasEffectiveDomainDefault(enumCols, schema.Columns[si].Name) {
				return nil, nil, lease, fmt.Errorf("treedb/sql: missing required NOT NULL column %q in INSERT into %q", schema.Columns[si].Name, stmt.Table)
			}
		}
		var cells []collections.RowValue
		if numSchemaCols > 0 {
			if numRows == 1 {
				if single != nil && numSchemaCols <= len(single.cells) {
					single.usedCells = numSchemaCols
					cells = single.cells[:numSchemaCols:numSchemaCols]
				} else {
					// Exact single allocation for unpooled or wide (>16 col) 1-row INSERTs.
					cells = make([]collections.RowValue, numSchemaCols)
				}
			} else {
				if cellSlabPos+numSchemaCols > len(cellSlab) {
					rem := numRows - ri
					chunkRows := nextCellChunkRows
					if chunkRows > rem {
						chunkRows = rem
					}
					if maxByCells := insertCellChunkMaxCells / numSchemaCols; maxByCells < 1 {
						chunkRows = 1
					} else if chunkRows > maxByCells {
						chunkRows = maxByCells
					}
					chunkCells := chunkRows * numSchemaCols
					if usePool {
						var h *pooledRowValuesSlab
						cellSlab, h = getPooledRowValuesSlab(chunkCells)
						lease.add(h)
					} else {
						cellSlab = make([]collections.RowValue, chunkCells)
					}
					cellSlabPos = 0
					if nextCellChunkRows < insertCellChunkMaxRows {
						nextCellChunkRows *= 4
						if nextCellChunkRows > insertCellChunkMaxRows {
							nextCellChunkRows = insertCellChunkMaxRows
						}
					}
				}
				cells = cellSlab[cellSlabPos : cellSlabPos+numSchemaCols : cellSlabPos+numSchemaCols]
				cellSlabPos += numSchemaCols
			}
			if ri > 0 {
				clear(assigned)
			}
			for si := range cells {
				cells[si] = collections.RowNull()
			}
		}
		var explicitID []byte
		if idColIdx >= 0 && idColIdx < len(row) && !hasDeclaredIDCol {
			iv, err := evalDMLExprContext(ctx, row[idColIdx], params, mgr)
			if err != nil {
				return nil, nil, lease, err
			}
			idBytes, err := queryValueToIDBytes(iv)
			if err != nil {
				return nil, nil, lease, err
			}
			explicitID = idBytes
		}
		for ci, expr := range row {
			si := insertToSchema[ci]
			if si < 0 {
				continue
			}
			sc := schema.Columns[si]
			if sc.GeneratedExpr != "" {
				if isDefaultKeywordExpr(expr) {
					continue
				}
				return nil, nil, lease, errGeneratedInsertWrite(sc.Name)
			}
			if isDefaultKeywordExpr(expr) {
				if sc.AutoIncrement {
					continue
				}
				if sc.DefaultExpr != "" {
					rv, err := evalInsertDefault(sc)
					if err != nil {
						return nil, nil, lease, err
					}
					cells[si] = rv
					assigned[si] = true
					continue
				}
				if ut, isDom := enumCols[sc.Name]; isDom && ut.Kind == UserTypeDomain {
					continue
				}
				if !sc.Nullable {
					return nil, nil, lease, fmt.Errorf("treedb/sql: column %q is NOT NULL", sc.Name)
				}
				continue
			}
			var rv collections.RowValue
			ut, isEnum := enumCols[sc.Name]
			if sc.DeclaredType == "TIMESTAMP" && sc.Type == collections.RowColString && isInsertCurrentTimestamp(expr) {
				if statementTimestamp == "" {
					statementTimestamp, err = formatInsertCurrentTimestamp(getStmtCtx())
					if err != nil {
						return nil, nil, lease, err
					}
				}
				rv = collections.RowString(statementTimestamp)
				if isEnum {
					if ut.Kind == UserTypeDomain {
						rv, err = coerceRowValueForDomainContext(ctx, ut, sc, rv)
						if err != nil {
							return nil, nil, lease, err
						}
					} else if err := validateRowValueForEnumContext(ctx, ut, rv); err != nil {
						return nil, nil, lease, err
					}
				}
			} else {
				evalCtx := ctx
				switch expr.(type) {
				case *LiteralExpr, *ParamExpr:
				default:
					evalCtx = getStmtCtx()
				}
				if isEnum && ut.Kind == UserTypeDomain {
					rv, err = evalExprToDomainRowValueContext(evalCtx, expr, params, ut, sc, mgr)
					if err != nil {
						return nil, nil, lease, err
					}
				} else {
					rv, err = evalExprToRowValueContext(evalCtx, expr, params, sc, mgr)
					if err != nil {
						return nil, nil, lease, err
					}
					if isEnum {
						if err := validateRowValueForEnumContext(ctx, ut, rv); err != nil {
							return nil, nil, lease, err
						}
					}
				}
			}
			cells[si] = rv
			assigned[si] = true
			if sc.AutoIncrement && !rv.IsNull {
				var obsVal int64
				if sc.Type == collections.RowColUint64 {
					if rv.Uint64 > math.MaxInt64 {
						obsVal = math.MaxInt64
					} else {
						obsVal = int64(rv.Uint64)
					}
				} else {
					obsVal = rv.Int64
				}
				if err := observeSerialValue(ctx, mgr, col, stmt.Table, sc.Name, obsVal); err != nil {
					return nil, nil, lease, err
				}
			}
		}
		for si, sc := range schema.Columns {
			if sc.AutoIncrement && !assigned[si] {
				nextVal, err := nextSerialValue(ctx, mgr, col, stmt.Table, sc.Name)
				if err != nil {
					return nil, nil, lease, err
				}
				if sc.Type == collections.RowColUint64 {
					cells[si] = collections.RowUint64(uint64(nextVal))
				} else {
					cells[si] = collections.RowInt64(nextVal)
				}
				assigned[si] = true
			} else if !assigned[si] && sc.GeneratedExpr == "" {
				if sc.DefaultExpr != "" {
					rv, err := evalInsertDefault(sc)
					if err != nil {
						return nil, nil, lease, err
					}
					cells[si] = rv
					assigned[si] = true
				} else if ut, ok := enumCols[sc.Name]; ok && ut.Kind == UserTypeDomain {
					rv, err := evalDomainDefaultAndValidateContext(ctx, ut, sc, mgr)
					if err != nil {
						return nil, nil, lease, err
					}
					cells[si] = rv
					assigned[si] = true
				}
			}
		}
		explicitIDExpr := idColIdx >= 0 && idColIdx < len(row) && !isDefaultKeywordExpr(row[idColIdx])
		if hasDeclaredIDCol && pkSchemaIdx < 0 && !explicitIDExpr && cells[idSchemaIdx].IsNull && schema.Columns[idSchemaIdx].GeneratedExpr == "" {
			var genID []byte
			if isUUIDDeclaredType(schema.Columns[idSchemaIdx].DeclaredType) {
				var err error
				genID, err = nextAutoUUID()
				if err != nil {
					return nil, nil, lease, err
				}
			} else {
				genID = nextAutoRowID()
			}
			cells[idSchemaIdx] = collections.RowString(string(genID))
			assigned[idSchemaIdx] = false
			explicitID = genID
		}
		if hasGeneratedCols {
			if err := evalGeneratedColsOnRowValues(stmt.Table, schema, cells); err != nil {
				return nil, nil, lease, err
			}
			for si, sc := range schema.Columns {
				if sc.GeneratedExpr == "" {
					continue
				}
				if ut, isUT := enumCols[sc.Name]; isUT {
					rv, err := validateGeneratedColUserTypeContext(ctx, ut, sc, cells[si])
					if err != nil {
						return nil, nil, lease, err
					}
					cells[si] = rv
				}
			}
		}
		if hasDeclaredIDCol && (explicitIDExpr || (assigned[idSchemaIdx] && !cells[idSchemaIdx].IsNull)) {
			idBytes, err := allocFixedHexPKID(ri, schema.Columns[idSchemaIdx], cells[idSchemaIdx])
			if err != nil {
				return nil, nil, lease, err
			}
			explicitID = idBytes
		}

		if pkSchemaIdx >= 0 && pkSchemaIdx != idSchemaIdx {
			pkID, err := allocFixedHexPKID(ri, schema.Columns[pkSchemaIdx], cells[pkSchemaIdx])
			if err != nil {
				return nil, nil, lease, err
			}
			if idColIdx >= 0 && idColIdx < len(row) && !bytes.Equal(explicitID, pkID) {
				return nil, nil, lease, fmt.Errorf("treedb/sql: explicit _id %q conflicts with PRIMARY KEY column %q value %q", string(explicitID), schema.Columns[pkSchemaIdx].Name, string(pkID))
			}
			ids[ri] = pkID
		} else if len(explicitID) > 0 {
			ids[ri] = explicitID
		} else if pkSchemaIdx >= 0 {
			idBytes, err := allocFixedHexPKID(ri, schema.Columns[pkSchemaIdx], cells[pkSchemaIdx])
			if err != nil {
				return nil, nil, lease, err
			}
			ids[ri] = idBytes
		} else {
			genID := nextAutoRowID()
			ids[ri] = genID
			if hasDeclaredIDCol && cells[idSchemaIdx].IsNull {
				cells[idSchemaIdx] = collections.RowString(string(genID))
			}
		}
		rowValues[ri] = cells
	}

	return ids, rowValues, lease, nil
}

func evalExprToRowValue(expr Expr, params []ParamValue, col collections.RowColumnDef) (collections.RowValue, error) {
	return evalExprToRowValueWithMgr(expr, params, col, nil)
}

func evalExprToRowValueWithMgr(expr Expr, params []ParamValue, col collections.RowColumnDef, mgr *collections.CollectionManager) (collections.RowValue, error) {
	return evalExprToRowValueContext(context.Background(), expr, params, col, mgr)
}

func evalExprToRowValueContext(ctx context.Context, expr Expr, params []ParamValue, col collections.RowColumnDef, mgr *collections.CollectionManager) (collections.RowValue, error) {
	if pe, ok := expr.(*ParamExpr); ok {
		if pe.Index < 0 || pe.Index >= len(params) {
			return collections.RowValue{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
		}
		if params[pe.Index].IsVec {
			if col.Type != collections.RowColFloat32Vector {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", col.Type, col.Name)
			}
			if params[pe.Index].Vec == nil {
				if !col.Nullable {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
				}
				return collections.RowNull(), nil
			}
			return collections.RowFloat32Vector(params[pe.Index].Vec), nil
		}
	}
	var (
		v   query.Value
		err error
	)
	if col.Type == collections.RowColJSON && col.ArrayElementType == "" {
		v, err = evalDMLExprForDocJSON(ctx, expr, params, mgr)
	} else {
		v, err = evalDMLExprContext(ctx, expr, params, mgr)
	}
	if err != nil {
		return collections.RowValue{}, err
	}
	if v.IsNullOrMissing() {
		if !col.Nullable {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
		}
		return collections.RowNull(), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return collections.RowInt64(v.I64), nil
		case query.KindUint64:
			if v.U64 > math.MaxInt64 {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q int64 overflow", col.Name)
			}
			return collections.RowInt64(int64(v.U64)), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires int64", col.Name)
		}
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindInt64:
			if v.I64 < 0 {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires non-negative uint64", col.Name)
			}
			return collections.RowUint64(uint64(v.I64)), nil
		case query.KindUint64:
			return collections.RowUint64(v.U64), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires uint64", col.Name)
		}
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindFloat64:
			return collections.RowFloat64(v.F64), nil
		case query.KindInt64:
			return collections.RowFloat64(float64(v.I64)), nil
		case query.KindUint64:
			return collections.RowFloat64(float64(v.U64)), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires float64", col.Name)
		}
	case collections.RowColBool:
		if v.Kind != query.KindBool {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires bool", col.Name)
		}
		return collections.RowBool(v.Bool), nil
	case collections.RowColString:
		if v.Kind != query.KindString {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires string", col.Name)
		}
		s := v.AsString()
		if isUUIDDeclaredType(col.DeclaredType) {
			norm, ok := query.NormalizeUUID(s)
			if !ok {
				return collections.RowValue{}, &SQLStateError{
					Code:    "22P02",
					Message: fmt.Sprintf("invalid input syntax for type uuid: %q", s),
				}
			}
			s = norm
		}
		return collections.RowString(s), nil
	case collections.RowColBytes:
		switch v.Kind {
		case query.KindBytes:
			return collections.RowBytes(append([]byte(nil), v.Bytes...)), nil
		case query.KindString:
			decoded, err := decodeSQLBytesString(col.Name, v.AsString())
			if err != nil {
				return collections.RowValue{}, err
			}
			return collections.RowBytes(decoded), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires bytes or valid base64 string", col.Name)
		}
	case collections.RowColJSON:
		if col.ArrayElementType != "" {
			return evalArrayColRowValue(v, col)
		}
		switch v.Kind {
		case query.KindString, query.KindBytes:
			if !json.Valid(v.Bytes) {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires valid JSON", col.Name)
			}
			return collections.RowJSON(append([]byte(nil), v.Bytes...)), nil
		default:
			sanitized, _ := sanitizeForJSON(queryValueToGo(v))
			b, err := json.Marshal(sanitized)
			if err != nil {
				return collections.RowValue{}, err
			}
			return collections.RowJSON(b), nil
		}
	case collections.RowColFloat32Vector:
		if v.Kind == query.KindArray {
			vec := make([]float32, len(v.Elems))
			for i, e := range v.Elems {
				f, ok := e.AsFloat64()
				if !ok {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires numeric float32 vector elements", col.Name)
				}
				vec[i] = float32(f)
			}
			return collections.RowFloat32Vector(vec), nil
		}
		return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires float32 vector", col.Name)
	default:
		return collections.RowValue{}, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
	}
}

func updateAssignmentsTouchPrimaryKey(schema *collections.RowSchema, dc *collections.DocumentConstraints, assignments []Assignment) bool {
	if schema == nil {
		return docConstraintsAssignmentsTouchPK(dc, assignments)
	}
	var genPKExpr Expr
	for _, sc := range schema.Columns {
		if sc.PrimaryKey && sc.GeneratedExpr != "" {
			if e, err := parseGeneratedExprCached(sc.GeneratedExpr); err == nil {
				genPKExpr = e
			}
			break
		}
	}
	for _, a := range assignments {
		if a.Column == "_id" {
			continue
		}
		top := a.Column
		if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
			top = a.Column[:dot]
		} else if sc, ok := rowSchemaColumnByName(schema, a.Column); ok && sc.PrimaryKey {
			return true
		}
		if genPKExpr != nil && exprReferencesColumn("", top, genPKExpr) {
			return true
		}
	}
	return false
}

func rowValueToIDBytes(col collections.RowColumnDef, v collections.RowValue) ([]byte, error) {
	return EncodeRowPrimaryKeyID(col, v)
}

func checkedAddFloat64(base, delta float64, path string) (float64, error) {
	next := base + delta
	if math.IsNaN(next) || math.IsInf(next, 0) {
		return 0, schemaErr("22003", "treedb/sql: numeric overflow incrementing field %q", path)
	}
	return next, nil
}

func isJSONScalarSQLType(st string) bool {
	u := strings.ToUpper(strings.TrimSpace(st))
	return u == "JSON" || u == "JSONB"
}

func driverRowsJSONCols(rows driver.Rows) []bool {
	switch r := rows.(type) {
	case *queryRows:
		if len(r.colTypes) == 0 && len(r.decodedJSONCols) == 0 {
			return nil
		}
		var out []bool
		for i := range r.cols {
			if i < len(r.asTextCols) && r.asTextCols[i] {
				continue
			}
			isJSON := (i < len(r.colTypes) && isJSONScalarSQLType(r.colTypes[i])) || (i < len(r.decodedJSONCols) && r.decodedJSONCols[i])
			if isJSON {
				if out == nil {
					out = make([]bool, len(r.cols))
				}
				out[i] = true
			}
		}
		return out
	case *memTableRows:
		if len(r.dbTypes) == 0 && len(r.decodedJSONCols) == 0 {
			return nil
		}
		var out []bool
		for i := range r.cols {
			isJSON := (i < len(r.dbTypes) && isJSONScalarSQLType(r.dbTypes[i])) || (i < len(r.decodedJSONCols) && r.decodedJSONCols[i])
			if isJSON {
				if out == nil {
					out = make([]bool, len(r.cols))
				}
				out[i] = true
			}
		}
		return out
	}
	return nil
}

func materializeSelectForInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int, [][]query.Value, error) {
	nCols, rows, _, err := materializeSelectForInsertWithJSONCols(ctx, mgr, sel, params, qOpts)
	return nCols, rows, err
}

func materializeSelectForInsertWithJSONCols(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int, [][]query.Value, []bool, error) {
	cols, rows, jsonCols, err := materializeSelectWithColsAndJSON(ctx, mgr, sel, params, qOpts)
	if err != nil {
		return 0, nil, nil, err
	}
	return len(cols), rows, jsonCols, nil
}

func materializeSelectWithCols(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) ([]string, [][]query.Value, error) {
	cols, rows, _, err := materializeSelectWithColsAndJSON(ctx, mgr, sel, params, qOpts)
	return cols, rows, err
}

func materializeSelectWithColsAndJSON(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) ([]string, [][]query.Value, []bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	if sel.Explain {
		return nil, nil, nil, fmt.Errorf("%w: EXPLAIN is not allowed in SELECT materialization", ErrUnsupportedSQL)
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(mgr, sel)
	if pErr != nil {
		return nil, nil, nil, pErr
	}
	if sel.HasExtended || selIsPart {
		rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
		if err != nil {
			return nil, nil, nil, err
		}
		return drainDriverRowsWithColsAndJSON(rows)
	}
	col, err := mgr.OpenCollection(sel.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, mgr, sel.From.Name); (vErr == nil && isView) || isVirtualCatalogTable(sel.From.Name) {
				rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
				if err != nil {
					return nil, nil, nil, err
				}
				return drainDriverRowsWithColsAndJSON(rows)
			}
		}
		return nil, nil, nil, err
	}
	if sel.Join != nil {
		if _, jErr := mgr.OpenCollection(sel.Join.Table); errors.Is(jErr, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, mgr, sel.Join.Table); (vErr == nil && isView) || isVirtualCatalogTable(sel.Join.Table) {
				rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
				if err != nil {
					return nil, nil, nil, err
				}
				return drainDriverRowsWithColsAndJSON(rows)
			}
		}
		if postJoinUnnestResolvesToJoin(mgr, sel, nil) {
			rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
			if err != nil {
				return nil, nil, nil, err
			}
			return drainDriverRowsWithColsAndJSON(rows)
		}
	}
	lookupMeta := func(name string) (collections.CollectionMeta, bool) {
		jc, jErr := mgr.OpenCollection(name)
		if jErr != nil {
			return collections.CollectionMeta{}, false
		}
		return jc.Meta(), true
	}
	if selectHasMixedJSONWithLookup(sel, col.Meta(), lookupMeta) {
		rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
		if err != nil {
			return nil, nil, nil, err
		}
		return drainDriverRowsWithColsAndJSON(rows)
	}
	cs, err := compileSelectWithContext(ctx, col, mgr, sel, params, qOpts, DatabaseNameFromContext(ctx))
	if err != nil {
		return nil, nil, nil, err
	}
	if cs.LimitZero {
		cols := append([]string(nil), cs.Columns...)
		return cols, nil, nil, nil
	}
	res, err := cs.Plan.Execute(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	return drainDriverRowsWithColsAndJSON(newQueryRows(cs, res))
}

func drainDriverRowsWithColsAndJSON(rows driver.Rows) ([]string, [][]query.Value, []bool, error) {
	cols := append([]string(nil), rows.Columns()...)
	jsonCols := driverRowsJSONCols(rows)
	_, vals, err := drainDriverRowsToQueryValues(rows)
	if err != nil {
		return nil, nil, nil, err
	}
	return cols, vals, jsonCols, nil
}

func drainDriverRowsToQueryValues(rows driver.Rows) (int, [][]query.Value, error) {
	defer func() { _ = rows.Close() }()
	if mt, ok := rows.(*memTableRows); ok {
		nCols := len(mt.cols)
		out := make([][]query.Value, len(mt.rows))
		for i, r := range mt.rows {
			rowCopy := make([]query.Value, nCols)
			for j := 0; j < nCols; j++ {
				if j < len(r) && r[j].Kind != query.KindMissing {
					rowCopy[j] = r[j]
				} else {
					rowCopy[j] = query.NullValue()
				}
			}
			out[i] = rowCopy
		}
		return nCols, out, nil
	}
	if qr, ok := rows.(*queryRows); ok {
		return drainQueryRowsNative(qr)
	}
	nCols := len(rows.Columns())
	dest := make([]driver.Value, nCols)
	var out [][]query.Value
	for {
		err := rows.Next(dest)
		if errors.Is(err, io.EOF) {
			return nCols, out, nil
		}
		if err != nil {
			return 0, nil, err
		}
		rowVals := make([]query.Value, nCols)
		for i, dv := range dest {
			rowVals[i] = driverValueToQueryValue(dv)
		}
		out = append(out, rowVals)
	}
}

func driverValueToQueryValue(dv driver.Value) query.Value {
	switch v := dv.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(v)
	case int64:
		return query.Int64Value(v)
	case float64:
		return query.Float64Value(v)
	case string:
		return query.StringValue(v)
	case []byte:
		return query.BytesValue(append([]byte(nil), v...))
	case time.Time:
		return query.StringValue(v.UTC().Format(time.RFC3339Nano))
	default:
		return query.StringValue(fmt.Sprint(v))
	}
}

func valuesToLiteralExprRows(rows [][]query.Value) [][]Expr {
	return valuesToLiteralExprRowsWithJSONCols(rows, nil)
}

func valuesToLiteralExprRowsWithJSONCols(rows [][]query.Value, jsonCols []bool) [][]Expr {
	if len(rows) == 0 {
		return nil
	}
	out := make([][]Expr, len(rows))
	for i, r := range rows {
		exprRow := make([]Expr, len(r))
		for j, v := range r {
			if v.Kind == query.KindMissing {
				v = query.NullValue()
			}
			exprRow[j] = &LiteralExpr{
				Val:         v,
				FromJSONCol: j < len(jsonCols) && jsonCols[j] && v.Kind == query.KindString,
			}
		}
		out[i] = exprRow
	}
	return out
}

func drainQueryRowsNative(r *queryRows) (int, [][]query.Value, error) {
	nCols := len(r.cols)
	var out [][]query.Value
	for {
		if r.postDistinct && r.postLimit > 0 && r.postEmitted >= r.postLimit {
			return nCols, out, nil
		}
		if r.pos >= len(r.rows) {
			return nCols, out, nil
		}
		row := r.rows[r.pos]
		r.pos++

		vals := make([]query.Value, nCols)
		for i := range vals {
			vals[i] = query.NullValue()
		}
		if len(r.joinExtracts) > 0 {
			for _, je := range r.joinExtracts {
				if je.OutColIdx < 0 || je.OutColIdx >= nCols {
					continue
				}
				var v query.Value
				if je.SourceColIdx >= 0 && je.SourceColIdx < len(row.Values) {
					v = row.Values[je.SourceColIdx]
				}
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				nv, err := materializeNativeQueryColValue(r, je.OutColIdx, v)
				if err != nil {
					return 0, nil, err
				}
				vals[je.OutColIdx] = nv
			}
		} else {
			for i := 0; i < nCols; i++ {
				if i >= len(row.Values) {
					vals[i] = query.NullValue()
					continue
				}
				nv, err := materializeNativeQueryColValue(r, i, row.Values[i])
				if err != nil {
					return 0, nil, err
				}
				vals[i] = nv
			}
		}

		if r.postDistinct {
			dest := make([]driver.Value, nCols)
			for i, v := range vals {
				dv, err := queryValueToDriverValue(v)
				if err != nil {
					return 0, nil, err
				}
				dest[i] = dv
			}
			key := formatDistinctRowKey(dest)
			if _, dup := r.seenDistinct[key]; dup {
				continue
			}
			r.seenDistinct[key] = struct{}{}
			if r.postSkipped < r.postOffset {
				r.postSkipped++
				continue
			}
			r.postEmitted++
		}
		out = append(out, vals)
	}
}

func materializeNativeQueryColValue(r *queryRows, colIdx int, v query.Value) (query.Value, error) {
	if colIdx == r.docColIdx {
		dv, err := r.formatDocValue(v)
		if err != nil {
			return query.Value{}, err
		}
		return driverValueToQueryValue(dv), nil
	}
	if colIdx < len(r.asTextCols) && r.asTextCols[colIdx] {
		dv, err := queryValueToTextDriverValue(v)
		if err != nil {
			return query.Value{}, err
		}
		return driverValueToQueryValue(dv), nil
	}
	if v.Kind == query.KindMissing {
		return query.NullValue(), nil
	}
	return cloneTxSelectValueOwned(v), nil
}

func dmlImplicitAlias(table string) string {
	if strings.Contains(table, ".") {
		return bareTableQualifier(table)
	}
	return ""
}

func dmlTargetAlias(table, alias string) string {
	if alias != "" {
		return alias
	}
	return dmlImplicitAlias(table)
}

type multiDMLScanOmitDocKey struct{}

// withMultiDMLScanOmitDoc marks ctx strictly for an individual target scan
// call inside loadTargetTableOmitDoc. Never attach this key to ec.ctx or
// multi-table join contexts, because FROM/USING source loaders forward ec.ctx
// to loadCollectionToMemTableInTx.
func withMultiDMLScanOmitDoc(ctx context.Context) context.Context {
	return context.WithValue(ctx, multiDMLScanOmitDocKey{}, true)
}

func multiDMLScanOmitDocFromCtx(ctx context.Context) bool {
	v, _ := ctx.Value(multiDMLScanOmitDocKey{}).(bool)
	return v
}

type multiDMLTargetOmitDocOnlyKey struct{}

// withMultiDMLTargetOmitDocOnly marks a multi-table DML context (such as
// RETURNING) so target loaders omit _doc without enabling slab/buffer pooling
// and without omitting _doc from FROM/USING source table loads.
func withMultiDMLTargetOmitDocOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, multiDMLTargetOmitDocOnlyKey{}, true)
}

func multiDMLTargetOmitDocOnlyFromCtx(ctx context.Context) bool {
	v, _ := ctx.Value(multiDMLTargetOmitDocOnlyKey{}).(bool)
	return v
}

// multiDMLShouldOmitTargetDoc reports whether target loaders may omit the
// synthetic hidden _doc JSON column (either with pooling via
// withMultiDMLOmitDoc, or scan-only without pooling via
// withMultiDMLTargetOmitDocOnly for RETURNING paths).
func multiDMLShouldOmitTargetDoc(ctx context.Context) bool {
	return multiDMLOmitDocFromCtx(ctx) || multiDMLTargetOmitDocOnlyFromCtx(ctx)
}

func buildDMLFromQuals(from *TableRef) map[string]struct{} {
	if from == nil {
		return nil
	}
	if from.Alias != "" {
		return map[string]struct{}{from.Alias: {}}
	}
	if from.Name != "" {
		q := make(map[string]struct{}, 2)
		q[from.Name] = struct{}{}
		if bare := bareTableQualifier(from.Name); bare != "" {
			q[bare] = struct{}{}
		}
		return q
	}
	return nil
}

// dmlStatementNeedsDoc reports whether a DML statement may require the
// materialized synthetic _doc JSON column on loaded target rows.
// It is strictly conservative: it returns false ONLY when every expression in
// assignments, where, and returning is proven to reference only non-_doc
// declared columns, literals, parameters, and safe scalar operators/functions.
func dmlStatementNeedsDoc(
	meta collections.CollectionMeta,
	targetAlias string,
	assignments []Assignment,
	where Expr,
	returning []SelectItem,
	hasTriggers bool,
) bool {
	return dmlStatementNeedsDocWithFrom(meta, targetAlias, nil, nil, assignments, where, returning, hasTriggers)
}

func dmlStatementNeedsDocWithFrom(
	meta collections.CollectionMeta,
	targetAlias string,
	from *TableRef,
	fromJoins []*JoinClause,
	assignments []Assignment,
	where Expr,
	returning []SelectItem,
	hasTriggers bool,
) bool {
	if hasTriggers {
		return true
	}
	schema := meta.Options.RowSchema
	isDocConstraints := false
	if schema == nil {
		if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
			if len(fromJoins) > 0 {
				return true
			}
			schema = docConstraintsAsTempRowSchema(meta)
			isDocConstraints = true
		}
		if schema == nil {
			return true
		}
	}
	if len(schema.CheckConstraints) > 0 || rowSchemaHasGeneratedCols(schema) {
		return true
	}
	for _, c := range schema.Columns {
		if strings.EqualFold(c.Name, "_doc") {
			return true
		}
	}
	targetQuals := buildDMLTargetQuals(meta.Name, targetAlias)
	var fromQuals map[string]struct{}
	if isDocConstraints {
		fromQuals = buildDMLFromQuals(from)
	}
	checkExpr := func(e Expr) bool {
		return dmlExprReferencesDocForSchema(e, targetQuals, fromQuals, schema, isDocConstraints)
	}
	for _, a := range assignments {
		if strings.EqualFold(a.Column, "_doc") || strings.HasPrefix(strings.ToLower(a.Column), "_doc.") || strings.ContainsRune(a.Column, '.') {
			return true
		}
		if checkExpr(a.Value) {
			return true
		}
	}
	if where != nil && checkExpr(where) {
		return true
	}
	for _, item := range returning {
		if item.Star {
			return true
		}
		if item.Expr != nil && checkExpr(item.Expr) {
			return true
		}
	}
	return false
}

// dmlExprReferencesDoc conservatively reports whether expr might reference the
// synthetic _doc column or a whole-row / JSON-document / opaque expression.
func dmlExprReferencesDoc(e Expr) bool {
	return dmlExprReferencesDocForSchema(e, nil, nil, nil, false)
}

func dmlExprReferencesDocForSchema(e Expr, targetQuals, fromQuals map[string]struct{}, schema *collections.RowSchema, isDocConstraints bool) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *LiteralExpr, *ParamExpr:
		return false
	case *IdentExpr:
		if len(n.Parts) == 0 || len(n.Parts) >= 3 {
			return true
		}
		for _, part := range n.Parts {
			if strings.EqualFold(part, "_doc") || strings.EqualFold(part, "doc") || part == "*" || strings.ContainsRune(part, '.') {
				return true
			}
		}
		if schema != nil {
			if len(n.Parts) == 1 {
				if isDocConstraints {
					col := n.Parts[0]
					if col != "_id" && !rowSchemaHasColumn(schema, col) {
						// DocumentConstraints rows can carry undeclared fields resolved via _doc.
						return true
					}
				}
			} else if len(n.Parts) == 2 {
				if _, isTarget := targetQuals[n.Parts[0]]; isTarget {
					col := n.Parts[1]
					if col != "_id" && !rowSchemaHasColumn(schema, col) {
						// memTable.resolvePath falls back to <target>._doc for undeclared fields.
						return true
					}
				} else if isDocConstraints {
					if _, isFrom := fromQuals[n.Parts[0]]; !isFrom {
						// Unknown qualifier may resolve to a nested undeclared field on target._doc.
						return true
					}
				}
			}
		}
		return false
	case *BinaryExpr:
		return dmlExprReferencesDocForSchema(n.Left, targetQuals, fromQuals, schema, isDocConstraints) ||
			dmlExprReferencesDocForSchema(n.Right, targetQuals, fromQuals, schema, isDocConstraints)
	case *UnaryExpr:
		return dmlExprReferencesDocForSchema(n.Child, targetQuals, fromQuals, schema, isDocConstraints)
	case *CastExpr:
		return dmlExprReferencesDocForSchema(n.Expr, targetQuals, fromQuals, schema, isDocConstraints)
	case *BetweenExpr:
		return dmlExprReferencesDocForSchema(n.Child, targetQuals, fromQuals, schema, isDocConstraints) ||
			dmlExprReferencesDocForSchema(n.Low, targetQuals, fromQuals, schema, isDocConstraints) ||
			dmlExprReferencesDocForSchema(n.High, targetQuals, fromQuals, schema, isDocConstraints)
	case *LikeExpr:
		return dmlExprReferencesDocForSchema(n.Child, targetQuals, fromQuals, schema, isDocConstraints) ||
			dmlExprReferencesDocForSchema(n.Pattern, targetQuals, fromQuals, schema, isDocConstraints)
	case *InExpr:
		if dmlExprReferencesDocForSchema(n.Child, targetQuals, fromQuals, schema, isDocConstraints) {
			return true
		}
		for _, item := range n.List {
			if dmlExprReferencesDocForSchema(item, targetQuals, fromQuals, schema, isDocConstraints) {
				return true
			}
		}
		return false
	case *CaseExpr:
		if dmlExprReferencesDocForSchema(n.Operand, targetQuals, fromQuals, schema, isDocConstraints) {
			return true
		}
		for _, w := range n.Whens {
			if dmlExprReferencesDocForSchema(w.Cond, targetQuals, fromQuals, schema, isDocConstraints) ||
				dmlExprReferencesDocForSchema(w.Result, targetQuals, fromQuals, schema, isDocConstraints) {
				return true
			}
		}
		return dmlExprReferencesDocForSchema(n.Else, targetQuals, fromQuals, schema, isDocConstraints)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if dmlExprReferencesDocForSchema(el, targetQuals, fromQuals, schema, isDocConstraints) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return dmlExprReferencesDocForSchema(n.Target, targetQuals, fromQuals, schema, isDocConstraints) ||
			dmlExprReferencesDocForSchema(n.Index, targetQuals, fromQuals, schema, isDocConstraints)
	case *JSONPathExpr:
		// JSON path operators on root aliases / _doc / doc can read _doc.
		return true
	case *FuncExpr:
		if n.Star {
			return true
		}
		upper := strings.ToUpper(n.Name)
		bare := strings.TrimPrefix(upper, "PG_CATALOG.")
		bare = strings.TrimPrefix(bare, "PUBLIC.")
		if bare == "ROW_TO_JSON" || bare == "TO_JSON" || bare == "TO_JSONB" || bare == "ROW" ||
			strings.HasPrefix(bare, "JSONB_") || strings.HasPrefix(bare, "JSON_") {
			return true
		}
		for _, arg := range n.Args {
			if dmlExprReferencesDocForSchema(arg, targetQuals, fromQuals, schema, isDocConstraints) {
				return true
			}
		}
		for _, o := range n.OrderBy {
			if dmlExprReferencesDocForSchema(o.Expr, targetQuals, fromQuals, schema, isDocConstraints) {
				return true
			}
		}
		for _, o := range n.WithinGroup {
			if dmlExprReferencesDocForSchema(o.Expr, targetQuals, fromQuals, schema, isDocConstraints) {
				return true
			}
		}
		return false
	default:
		// Conservatively treat subqueries, window expressions, and any unknown/
		// opaque AST nodes as potentially needing _doc.
		return true
	}
}

// Bounded power-of-two size-classed sync.Pool for transient [][]byte matchedIDs
// slices (16 .. 4096 IDs) returned by evalMultiDMLJoin on non-escaping
// multiDMLOmitDocFromCtx paths. Returned slices are cleared across their full
// capacity before Put so GC never retains dead byte slices.
const (
	minPooledMatchedIDsShift = 4                             // 16 IDs
	maxPooledMatchedIDsShift = 12                            // 4096 IDs
	maxPooledMatchedIDsCap   = 1 << maxPooledMatchedIDsShift // 4096 IDs
	matchedIDsPoolCount      = maxPooledMatchedIDsShift - minPooledMatchedIDsShift + 1
)

var matchedIDsPools [matchedIDsPoolCount]sync.Pool

func matchedIDsPoolClass(n int) (classIdx int, classCap int, ok bool) {
	if n <= 0 || n > maxPooledMatchedIDsCap {
		return 0, 0, false
	}
	if n <= (1 << minPooledMatchedIDsShift) {
		return 0, 1 << minPooledMatchedIDsShift, true
	}
	shift := bits.Len(uint(n - 1))
	return shift - minPooledMatchedIDsShift, 1 << shift, true
}

func getPooledMatchedIDs(n int) ([][]byte, *[][]byte) {
	if n <= 0 {
		return nil, nil
	}
	classIdx, classCap, ok := matchedIDsPoolClass(n)
	if !ok {
		return make([][]byte, 0, n), nil
	}
	if v := matchedIDsPools[classIdx].Get(); v != nil {
		if h, valid := v.(*[][]byte); valid && cap(*h) == classCap {
			*h = (*h)[:0]
			return *h, h
		}
	}
	s := make([][]byte, 0, classCap)
	h := &s
	return s, h
}

func putPooledMatchedIDs(h *[][]byte) {
	if h == nil || cap(*h) == 0 {
		return
	}
	c := cap(*h)
	classIdx, classCap, ok := matchedIDsPoolClass(c)
	if !ok || c != classCap {
		return
	}
	full := (*h)[:classCap:classCap]
	clear(full)
	*h = full[:0]
	matchedIDsPools[classIdx].Put(h)
}

type multiDMLJoinResult struct {
	ec                   *extendedExecCtx
	curScope             *outerScope
	joinedTbl            *memTable
	fromTbl              *memTable
	targetTable          string
	nTarget              int
	matchedIDs           [][]byte
	matchedRawDocs       [][]byte
	pooledMatchedIDs     *[][]byte
	pooledMatchedRawDocs *[][]byte
	pooledIDChunks       []*[]byte
	usedPKFastPath       bool
}

func (r *multiDMLJoinResult) releaseJoinedSlab() {
	if r == nil || r.joinedTbl == nil {
		return
	}
	r.joinedTbl.releaseOwnedSlab()
}

// releaseMatchedIDs clears and returns any pooled matchedIDs and matchedRawDocs
// slices owned by this join result. Callers MUST invoke this only after all
// references to r.matchedIDs / r.matchedRawDocs are unreachable (NEVER inside
// evalMultiUpdateOpsCore).
func (r *multiDMLJoinResult) releaseMatchedIDs() {
	if r == nil {
		return
	}
	if r.pooledMatchedIDs != nil {
		h := r.pooledMatchedIDs
		r.pooledMatchedIDs = nil
		r.matchedIDs = nil
		putPooledMatchedIDs(h)
	}
	if r.pooledMatchedRawDocs != nil {
		h := r.pooledMatchedRawDocs
		r.pooledMatchedRawDocs = nil
		r.matchedRawDocs = nil
		putPooledMatchedIDs(h)
	}
}

// releaseIDChunks returns any pooled byte chunks transferred from targetTbl.
// Callers MUST invoke this only after all references to r.matchedIDs and any
// compiledUpdateOp values referencing target row bytes are unreachable.
func (r *multiDMLJoinResult) releaseIDChunks() {
	if r == nil || len(r.pooledIDChunks) == 0 {
		return
	}
	chunks := r.pooledIDChunks
	r.pooledIDChunks = nil
	putPooledIDChunks(chunks)
}

func (r *multiDMLJoinResult) scope() *outerScope {
	if r == nil {
		return nil
	}
	if r.curScope != nil {
		return r.curScope
	}
	if r.joinedTbl == nil {
		return nil
	}
	cols := make(map[string]bool, len(r.joinedTbl.columns))
	for _, c := range r.joinedTbl.columns {
		cols[c] = true
	}
	r.curScope = &outerScope{
		aliases: r.joinedTbl.rootAliases,
		columns: cols,
	}
	return r.curScope
}

// Strictly function-local scratch for evalMultiDMLJoin's PK-fastpath join loop.
// Never returned inside multiDMLJoinResult; small batches use stack arrays and
// medium batches (<= multiDMLJoinPoolScratchCap) reuse pooled slices cleared
// before Put.
const (
	multiDMLJoinStackScratchCap = 64
	multiDMLJoinPoolScratchCap  = 4096
)

type multiDMLJoinScratch struct {
	uniqueToTargetRow []int
	seenUnique        []bool
}

var multiDMLJoinScratchPool = sync.Pool{
	New: func() any {
		return &multiDMLJoinScratch{}
	},
}

func acquireMultiDMLJoinScratch(n int) *multiDMLJoinScratch {
	s := multiDMLJoinScratchPool.Get().(*multiDMLJoinScratch)
	if cap(s.uniqueToTargetRow) < n || cap(s.seenUnique) < n {
		targetCap := 128
		for targetCap < n && targetCap < multiDMLJoinPoolScratchCap {
			targetCap <<= 1
		}
		if targetCap < n {
			targetCap = n
		}
		if cap(s.uniqueToTargetRow) < n {
			s.uniqueToTargetRow = make([]int, targetCap)
		}
		if cap(s.seenUnique) < n {
			s.seenUnique = make([]bool, targetCap)
		}
	}
	return s
}

func releaseMultiDMLJoinScratch(s *multiDMLJoinScratch, n int) {
	if s == nil {
		return
	}
	if n > len(s.seenUnique) {
		n = len(s.seenUnique)
	}
	clear(s.seenUnique[:n])
	multiDMLJoinScratchPool.Put(s)
}

// evalMultiDMLJoin evaluates the target table cross-joined with the FROM/USING
// table list and filtered by WHERE, deduplicating matched rows by target _id
// (keeping the first matched source row per target row, matching PostgreSQL
// UPDATE ... FROM and DELETE ... USING semantics).
//
// When loadTable is non-nil (explicit MVCC transactions), all collections are
// testAfterMultiDMLJoin is an optional test-only hook invoked inside
// evalMultiDMLJoin right before returning a successful join result.
var testAfterMultiDMLJoin atomic.Pointer[func()]

// testMultiDMLFromEval is an optional test-only hook invoked inside
// evalMultiDMLJoin each time FROM / JOIN sources are evaluated (not on cache hit).
var testMultiDMLFromEval atomic.Pointer[func()]

type multiDMLFromCacheKey struct{}

// multiDMLFromCache retains evaluated volatile FROM / JOIN source rows across
// evalMultiDMLJoinWithRCLock snapshot-refresh retries so volatile or
// side-effecting expressions in FROM execute exactly once per statement.
type multiDMLFromCache struct {
	fromTbl     *memTable
	budgetBytes int64
	evaluated   bool
}

func withMultiDMLFromCache(ctx context.Context, cache *multiDMLFromCache) context.Context {
	if cache == nil {
		return ctx
	}
	return context.WithValue(ctx, multiDMLFromCacheKey{}, cache)
}

func multiDMLFromCacheFromCtx(ctx context.Context) *multiDMLFromCache {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(multiDMLFromCacheKey{}).(*multiDMLFromCache)
	return c
}

func (c *multiDMLFromCache) release() {
	if c == nil || c.fromTbl == nil {
		return
	}
	c.fromTbl.releaseOwnedSlab()
	c.fromTbl = nil
}

func updateFromHasVolatileSource(fromRef *TableRef, fromJoins []*JoinClause) bool {
	if tableRefHasVolatileSource(fromRef) {
		return true
	}
	for _, j := range fromJoins {
		if joinClauseHasVolatileSource(j) {
			return true
		}
	}
	return false
}

func funcNameIsVolatileForFrom(name string) bool {
	upper := strings.ToUpper(name)
	bare := strings.TrimPrefix(upper, "PG_CATALOG.")
	return isVolatileBuiltinName(upper) || isVolatileBuiltinName(bare) ||
		isVolatileGeneratedFuncName(upper) || isVolatileGeneratedFuncName(bare)
}

func tableRefHasVolatileSource(ref *TableRef) bool {
	if ref == nil {
		return false
	}
	if ref.TableFunc != nil {
		if funcNameIsVolatileForFrom(ref.TableFunc.Name) {
			return true
		}
		for _, arg := range ref.TableFunc.Args {
			if exprHasVolatileSource(arg) {
				return true
			}
		}
	}
	if ref.Subquery != nil && selectHasVolatileSource(ref.Subquery) {
		return true
	}
	return false
}

func joinClauseHasVolatileSource(j *JoinClause) bool {
	if j == nil {
		return false
	}
	if j.TableFunc != nil {
		if funcNameIsVolatileForFrom(j.TableFunc.Name) {
			return true
		}
		for _, arg := range j.TableFunc.Args {
			if exprHasVolatileSource(arg) {
				return true
			}
		}
	}
	if j.Subquery != nil && selectHasVolatileSource(j.Subquery) {
		return true
	}
	return j.OnExpr != nil && exprHasVolatileSource(j.OnExpr)
}

func selectHasVolatileSource(sel *SelectStmt) bool {
	if sel == nil {
		return false
	}
	for _, cte := range sel.With {
		if cte != nil && selectHasVolatileSource(cte.Query) {
			return true
		}
	}
	for _, row := range sel.Values {
		for _, e := range row {
			if exprHasVolatileSource(e) {
				return true
			}
		}
	}
	for _, item := range sel.Select {
		if !item.Star && exprHasVolatileSource(item.Expr) {
			return true
		}
	}
	if tableRefHasVolatileSource(&sel.From) || joinClauseHasVolatileSource(sel.Join) {
		return true
	}
	for _, j := range sel.ExtraJoins {
		if joinClauseHasVolatileSource(j) {
			return true
		}
	}
	if exprHasVolatileSource(sel.Where) || exprHasVolatileSource(sel.Having) ||
		exprHasVolatileSource(sel.Limit) || exprHasVolatileSource(sel.Offset) {
		return true
	}
	for _, e := range sel.GroupBy {
		if exprHasVolatileSource(e) {
			return true
		}
	}
	for _, ob := range sel.OrderBy {
		if exprHasVolatileSource(ob.Expr) {
			return true
		}
	}
	if sel.recursive != nil && sel.recursive.term != nil && selectHasVolatileSource(sel.recursive.term) {
		return true
	}
	if sel.setOp != nil {
		for _, br := range sel.setOp.branches {
			if selectHasVolatileSource(br.rhs) {
				return true
			}
		}
	}
	return false
}

func exprHasVolatileSource(e Expr) bool {
	if e == nil {
		return false
	}
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		switch n := cur.(type) {
		case *FuncExpr:
			if funcNameIsVolatileForFrom(n.Name) {
				found = true
				return cur, false, false, nil
			}
			for _, ob := range n.OrderBy {
				if exprHasVolatileSource(ob.Expr) {
					found = true
					return cur, false, false, nil
				}
			}
			for _, ob := range n.WithinGroup {
				if exprHasVolatileSource(ob.Expr) {
					found = true
					return cur, false, false, nil
				}
			}
		case *SubqueryExpr:
			if selectHasVolatileSource(n.Query) {
				found = true
				return cur, false, false, nil
			}
			return cur, false, false, nil
		case *ExistsExpr:
			if selectHasVolatileSource(n.Query) {
				found = true
				return cur, false, false, nil
			}
			return cur, false, false, nil
		case *InSubqueryExpr:
			if exprHasVolatileSource(n.Child) || selectHasVolatileSource(n.Query) {
				found = true
				return cur, false, false, nil
			}
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

// loaded through the transaction's RYOW snapshot.
func evalMultiDMLJoin(
	ctx context.Context,
	mgr *collections.CollectionManager,
	targetTable string,
	targetAlias string,
	fromRef *TableRef,
	fromJoins []*JoinClause,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
	budget *memBudget,
	loadTable extendedTableLoader,
) (*multiDMLJoinResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if budget == nil {
		budget = newMemBudget(qOpts)
	}
	if !budget.needRawBSON {
		if exprNeedsRawBSON(where) || tableRefNeedsRawBSON(fromRef) {
			budget.needRawBSON = true
		} else {
			for _, j := range fromJoins {
				if joinClauseNeedsRawBSON(j) {
					budget.needRawBSON = true
					break
				}
			}
		}
	}
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	ec := &extendedExecCtx{
		ctx:       ctx,
		mgr:       mgr,
		params:    params,
		qParams:   qParams,
		opts:      qOpts,
		budget:    budget,
		ctes:      make(map[string]*memTable),
		loadTable: loadTable,
	}

	effTargetAlias := targetAlias
	if effTargetAlias == "" {
		effTargetAlias = bareTableQualifier(targetTable)
	}

	// Evaluate the FROM / USING table source list into fromTbl first so we can
	// use a PK-point-lookup fast path for targetTable when WHERE has a top-level
	// conjunctive target.pk = from.col predicate.
	fromAlias := fromRef.Alias
	if fromAlias == "" {
		if fromRef.TableFunc != nil {
			fromAlias = strings.ToLower(fromRef.TableFunc.Name)
		} else {
			fromAlias = bareTableQualifier(fromRef.Name)
		}
	}
	if fromRef.Lateral {
		return nil, fmt.Errorf("%w: LATERAL is not supported in UPDATE FROM / DELETE USING", ErrUnsupportedSQL)
	}
	fromCache := multiDMLFromCacheFromCtx(ctx)
	var (
		fromTbl *memTable
		err     error
	)
	if fromCache != nil && fromCache.evaluated {
		fromTbl = fromCache.fromTbl
		if fromCache.budgetBytes > 0 {
			if err := ec.budget.addBytes(fromCache.budgetBytes); err != nil {
				return nil, err
			}
		}
	} else {
		if fromRef.TableFunc != nil {
			fromTbl, err = ec.evalTableFunc(fromRef.TableFunc, fromRef.Alias, fromRef.ColumnAliases, nil)
			if err != nil {
				return nil, err
			}
		} else if fromRef.Subquery != nil {
			if sub := fromRef.Subquery; len(sub.Values) > 0 && len(sub.With) == 0 && len(sub.OrderBy) == 0 && sub.Limit == nil && sub.Offset == nil && sub.setOp == nil && sub.recursive == nil && !sub.Distinct {
				// Fresh unshared VALUES subquery: evaluate directly and rename/alias in place.
				// Borrow from the DML slab pool only when len(fromJoins) == 0 and no
				// volatile-source cache retains fromTbl across retries.
				subTbl, sErr := ec.evalValuesListWithOptions(sub, nil, len(fromJoins) == 0 && fromCache == nil, fromRef.Alias, fromRef.ColumnAliases)
				if sErr != nil {
					return nil, sErr
				}
				if fromCache == nil {
					// Safe to release subTbl's pooled []query.Value backing slab once
					// evalMultiDMLJoin finishes: all matched values are shallow-copied
					// into joinedTbl.rows (Bytes/Elems live outside the pooled slab),
					// and callers of evalMultiDMLJoin only ever inspect fromTbl metadata
					// (columns, colIndex, rootAliases, asPGArrayCols), never fromTbl.rows.
					defer subTbl.releaseOwnedSlab()
				}
				fromTbl = subTbl
			} else {
				subTbl, sErr := ec.evalSelect(fromRef.Subquery, nil)
				if sErr != nil {
					return nil, sErr
				}
				subTbl = normalizeDerivedMemTable(subTbl, fromRef.Subquery)
				if len(fromRef.ColumnAliases) > 0 {
					subTbl, sErr = renameMemTableColumns(subTbl, fromRef.Alias, fromRef.ColumnAliases)
					if sErr != nil {
						return nil, sErr
					}
				}
				fromTbl = subTbl.cloneWithAlias(fromRef.Alias, "")
			}
		} else {
			fromTbl, err = ec.loadTableSource(fromRef.Name, fromAlias)
			if err != nil {
				return nil, err
			}
		}
		if fromAlias == "doc" && fromTbl != nil {
			fromTbl.explicitDocRootAlias = true
			fromTbl.docRootIsDeclaredCol = false
		}

		for idx, j := range fromJoins {
			if j.Lateral {
				return nil, fmt.Errorf("%w: LATERAL is not supported in UPDATE FROM / DELETE USING", ErrUnsupportedSQL)
			}
			rightAlias := j.Alias
			if rightAlias == "" {
				if j.TableFunc != nil {
					rightAlias = strings.ToLower(j.TableFunc.Name)
				} else {
					rightAlias = bareTableQualifier(j.Table)
				}
			}
			var rightTbl *memTable
			var jErr error
			if j.TableFunc != nil {
				rightTbl, jErr = ec.evalTableFunc(j.TableFunc, j.Alias, j.ColumnAliases, nil)
				if jErr != nil {
					return nil, jErr
				}
			} else if j.Subquery != nil {
				subTbl, sErr := ec.evalSelect(j.Subquery, nil)
				if sErr != nil {
					return nil, sErr
				}
				subTbl = normalizeDerivedMemTable(subTbl, j.Subquery)
				if len(j.ColumnAliases) > 0 {
					subTbl, sErr = renameMemTableColumns(subTbl, rightAlias, j.ColumnAliases)
					if sErr != nil {
						return nil, sErr
					}
				}
				rightTbl = subTbl.cloneWithAlias(rightAlias, "")
			} else {
				rightTbl, jErr = ec.loadTableSource(j.Table, rightAlias)
				if jErr != nil {
					return nil, jErr
				}
			}
			lAlias, lTable := "", ""
			if idx == 0 {
				lAlias = fromAlias
				lTable = fromRef.Name
			}
			fromTbl, jErr = ec.execMemJoin(fromTbl, lAlias, lTable, rightTbl, rightAlias, j)
			if jErr != nil {
				return nil, jErr
			}
		}
		if hook := testMultiDMLFromEval.Load(); hook != nil {
			(*hook)()
		}
		if fromCache != nil {
			if fromTbl != nil {
				fromTbl.detachPooledSlabToExact()
			}
			fromCache.fromTbl = fromTbl
			fromCache.budgetBytes = ec.budget.used
			fromCache.evaluated = true
		}
	}

	budgetBeforePK := ec.budget.used
	pkPlan, usePKFast, pkErr := ec.tryLoadMultiDMLTargetByPK(targetTable, targetAlias, effTargetAlias, fromTbl, where)
	if pkErr != nil && errors.Is(pkErr, query.ErrMemoryLimitExceeded) && fromTbl != nil && fromTbl.pooledSlab != nil && fromTbl.pooledSlab.slackBytes > 0 {
		// Retry once after detaching fromTbl's rounded pooled slab to exact size
		// so pool-class rounding slack never causes a spurious OOM during PK load.
		ec.budget.used = budgetBeforePK
		if refunded := fromTbl.detachPooledSlabToExact(); refunded > 0 && ec.budget.used <= ec.budget.limit {
			pkPlan, usePKFast, pkErr = ec.tryLoadMultiDMLTargetByPK(targetTable, targetAlias, effTargetAlias, fromTbl, where)
		}
	}
	if pkErr != nil {
		return nil, pkErr
	}
	var targetTbl *memTable
	if usePKFast {
		defer pkPlan.release()
		targetTbl = pkPlan.targetTbl
		// targetTbl never escapes evalMultiDMLJoin; all matched values are
		// copied into joinedTbl.rows (Bytes/Elems live in idChunk/docSlab/
		// CloneValueOwned buffers). pooledIDChunks are transferred to
		// multiDMLJoinResult on success, or released below on error/empty.
		defer targetTbl.releaseOwnedSlab()
		defer targetTbl.releaseOwnedIDChunks()
	} else {
		// Non-PK fallback: detach any rounded pooled slab on fromTbl to exact
		// size before loading the target table so pool rounding slack never
		// carries into full-table scan or nested-loop join budget charges.
		if fromTbl != nil {
			fromTbl.detachPooledSlabToExact()
		}
		if multiDMLShouldOmitTargetDoc(ctx) {
			targetTbl, err = ec.loadTargetTableOmitDoc(targetTable, effTargetAlias)
		} else {
			targetTbl, err = ec.loadTableSource(targetTable, effTargetAlias)
		}
		if err != nil {
			return nil, err
		}
	}
	targetIDSlot := -1
	for i, c := range targetTbl.columns {
		if c == "_id" {
			targetIDSlot = i
			break
		}
	}
	if targetIDSlot < 0 {
		return nil, fmt.Errorf("treedb/sql: target table %q is missing internal _id column", targetTable)
	}

	// Build combined schema for targetTbl CROSS JOIN fromTbl.
	nTarget := len(targetTbl.columns)
	nFrom := len(fromTbl.columns)
	outCols := make([]string, 0, nTarget+nFrom)
	outCols = append(outCols, targetTbl.columns...)
	outCols = append(outCols, fromTbl.columns...)

	var outHidden []bool
	if len(targetTbl.hidden) > 0 || len(fromTbl.hidden) > 0 {
		outHidden = make([]bool, nTarget+nFrom)
		copy(outHidden[:nTarget], targetTbl.hidden)
		copy(outHidden[nTarget:], fromTbl.hidden)
	}

	bareTarget := ""
	hasBareTarget := false
	targetQualCount := nTarget
	outRootsCap := 1 + len(fromTbl.rootAliases)
	if targetAlias == "" {
		bareTarget = bareTableQualifier(targetTable)
		if bareTarget != "" && bareTarget != targetTable {
			hasBareTarget = true
			targetQualCount += nTarget
			outRootsCap++
		}
	}
	fromIdxBudget := len(fromTbl.colIndex)
	if nFrom > fromIdxBudget {
		fromIdxBudget = nFrom
	}
	colIdx := make(map[string]int, targetQualCount+nTarget+fromIdxBudget)
	outRoots := make(map[string]bool, outRootsCap)

	// Register target qualified names first, packing all qualified strings into
	// a single allocation.
	// When an explicit alias is given on the target (e.g. UPDATE emp AS e FROM emp),
	// PostgreSQL exposes only the alias "e" for target so "emp" can bind to FROM.
	if targetAlias != "" {
		totalLen := 0
		for _, c := range targetTbl.columns {
			totalLen += len(targetAlias) + 1 + len(c)
		}
		var sb strings.Builder
		sb.Grow(totalLen)
		for _, c := range targetTbl.columns {
			sb.WriteString(targetAlias)
			sb.WriteByte('.')
			sb.WriteString(c)
		}
		packed := sb.String()
		off := 0
		prefixLen := len(targetAlias) + 1
		for i, c := range targetTbl.columns {
			n := prefixLen + len(c)
			if !targetTbl.isSyntheticRawDocCol(i) {
				colIdx[packed[off:off+n]] = i
			}
			off += n
		}
		outRoots[targetAlias] = true
	} else {
		totalLen := 0
		for _, c := range targetTbl.columns {
			totalLen += len(targetTable) + 1 + len(c)
			if hasBareTarget {
				totalLen += len(bareTarget) + 1 + len(c)
			}
		}
		var sb strings.Builder
		sb.Grow(totalLen)
		for _, c := range targetTbl.columns {
			sb.WriteString(targetTable)
			sb.WriteByte('.')
			sb.WriteString(c)
			if hasBareTarget {
				sb.WriteString(bareTarget)
				sb.WriteByte('.')
				sb.WriteString(c)
			}
		}
		packed := sb.String()
		off := 0
		tablePrefixLen := len(targetTable) + 1
		barePrefixLen := len(bareTarget) + 1
		for i, c := range targetTbl.columns {
			n := tablePrefixLen + len(c)
			if !targetTbl.isSyntheticRawDocCol(i) {
				colIdx[packed[off:off+n]] = i
			}
			off += n
			if hasBareTarget {
				bn := barePrefixLen + len(c)
				if !targetTbl.isSyntheticRawDocCol(i) {
					colIdx[packed[off:off+bn]] = i
				}
				off += bn
			}
		}
		outRoots[targetTable] = true
		if bareTarget != "" {
			outRoots[bareTarget] = true
		}
	}

	// Register qualified names from fromTbl (preserving all joined aliases).
	for k, idx := range fromTbl.colIndex {
		if strings.Contains(k, ".") {
			if _, exists := colIdx[k]; !exists {
				colIdx[k] = nTarget + idx
			}
		}
	}
	for k, v := range fromTbl.rootAliases {
		outRoots[k] = v
	}

	// Register unqualified names (target first, then fromTbl if not colliding).
	for i, c := range targetTbl.columns {
		if targetTbl.isSyntheticRawDocCol(i) {
			continue
		}
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = i
		}
	}
	for i, c := range fromTbl.columns {
		if fromTbl.isSyntheticRawDocCol(i) {
			continue
		}
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = nTarget + i
		}
	}

	joinedSynDocSlots := joinSyntheticDocSlots(targetTbl, fromTbl, targetAlias, targetTable, "", "")
	joinedSynBSONDocSlots := joinSyntheticBSONDocSlots(targetTbl, fromTbl, targetAlias, targetTable, "", "")
	if targetAlias == "" && bareTarget != "" && bareTarget != targetTable {
		if def, ok := targetTbl.syntheticDocSlots[""]; ok {
			if joinedSynDocSlots == nil {
				joinedSynDocSlots = make(map[string]int, 2)
			}
			if _, exists := joinedSynDocSlots[bareTarget]; !exists {
				joinedSynDocSlots[bareTarget] = def
			}
		}
		if def, ok := targetTbl.syntheticBSONDocSlots[""]; ok {
			if joinedSynBSONDocSlots == nil {
				joinedSynBSONDocSlots = make(map[string]int, 2)
			}
			if _, exists := joinedSynBSONDocSlots[bareTarget]; !exists {
				joinedSynBSONDocSlots[bareTarget] = def
			}
		}
	}

	explicitForeignDoc := targetTbl.explicitDocRootAlias || fromTbl.explicitDocRootAlias ||
		(targetAlias == "doc" && !targetTbl.isDeclaredDocColumn())
	docRootDeclared := !explicitForeignDoc && (targetTbl.docRootIsDeclaredCol || fromTbl.docRootIsDeclaredCol || targetTbl.isDeclaredDocColumn() || fromTbl.isDeclaredDocColumn())

	joinedTbl := &memTable{
		columns:               outCols,
		scalarTypes:           joinColumnMetadata(targetTbl.scalarTypes, fromTbl.scalarTypes, nTarget, nFrom),
		dbTypes:               joinColumnMetadata(targetTbl.dbTypes, fromTbl.dbTypes, nTarget, nFrom),
		decodedJSONCols:       joinColumnMetadata(targetTbl.decodedJSONCols, fromTbl.decodedJSONCols, nTarget, nFrom),
		docBackedCols:         joinColumnMetadata(targetTbl.docBackedCols, fromTbl.docBackedCols, nTarget, nFrom),
		hidden:                outHidden,
		syntheticDocCols:      joinColumnMetadata(targetTbl.syntheticDocCols, fromTbl.syntheticDocCols, nTarget, nFrom),
		syntheticDocSlots:     joinedSynDocSlots,
		syntheticBSONDocSlots: joinedSynBSONDocSlots,
		colIndex:              colIdx,
		rootAliases:           outRoots,
		hasDeclaredDocCol:     targetTbl.hasDeclaredDocCol || fromTbl.hasDeclaredDocCol,
		docRootIsDeclaredCol:  docRootDeclared,
		explicitDocRootAlias:  explicitForeignDoc,
		databaseName:          DatabaseNameFromContext(ctx),
		sessionLookup:         SessionParamLookupFromContext(ctx),
		catalogCtx:            ctx,
	}

	var (
		curScope *outerScope
		whereCE  *compiledMemExpr
	)
	if where != nil && !(usePKFast && pkPlan.exactWhereOnly) {
		scopeCols := make(map[string]bool, len(outCols))
		for _, c := range outCols {
			scopeCols[c] = true
		}
		curScope = &outerScope{
			aliases: outRoots,
			columns: scopeCols,
		}
		resolvedWhere, err := ec.resolveSubqueriesInExpr(where, curScope, joinedTbl)
		if err != nil {
			return nil, err
		}
		whereCE, err = compileMemExpr(resolvedWhere, joinedTbl, params)
		if err != nil {
			return nil, err
		}
	}

	omitDoc := multiDMLOmitDocFromCtx(ctx)
	captureRawDocs := targetTbl != nil && len(targetTbl.rawDocs) == len(targetTbl.rows) && len(targetTbl.rows) > 0
	var (
		matchedIDs           [][]byte
		matchedRawDocs       [][]byte
		pooledMatchedIDs     *[][]byte
		pooledMatchedRawDocs *[][]byte
	)
	if captureRawDocs {
		if omitDoc {
			matchedRawDocs, pooledMatchedRawDocs = getPooledMatchedIDs(len(targetTbl.rows))
		} else {
			matchedRawDocs = make([][]byte, 0, len(targetTbl.rows))
		}
	}
	defer func() {
		if pooledMatchedIDs != nil {
			putPooledMatchedIDs(pooledMatchedIDs)
		}
		if pooledMatchedRawDocs != nil {
			putPooledMatchedIDs(pooledMatchedRawDocs)
		}
	}()
	if whereCE == nil && len(targetTbl.rows) > 0 {
		if omitDoc {
			matchedIDs, pooledMatchedIDs = getPooledMatchedIDs(len(targetTbl.rows))
		} else {
			matchedIDs = make([][]byte, 0, len(targetTbl.rows))
		}
	}
	if usePKFast && len(targetTbl.rows) > 0 && len(fromTbl.rows) > 0 && len(pkPlan.candIDs) > 0 {
		numUnique := len(pkPlan.candIDs)
		var (
			uniqueToTargetStack [multiDMLJoinStackScratchCap]int
			seenUniqueStack     [multiDMLJoinStackScratchCap]bool
			uniqueToTargetRow   []int
			seenUnique          []bool
			joinScratch         *multiDMLJoinScratch
		)
		if numUnique <= multiDMLJoinStackScratchCap {
			uniqueToTargetRow = uniqueToTargetStack[:numUnique]
			seenUnique = seenUniqueStack[:numUnique]
		} else if numUnique <= multiDMLJoinPoolScratchCap {
			joinScratch = acquireMultiDMLJoinScratch(numUnique)
			defer releaseMultiDMLJoinScratch(joinScratch, numUnique)
			uniqueToTargetRow = joinScratch.uniqueToTargetRow[:numUnique]
			seenUnique = joinScratch.seenUnique[:numUnique]
		} else {
			uniqueToTargetRow = make([]int, numUnique)
			seenUnique = make([]bool, numUnique)
		}
		for i := range uniqueToTargetRow {
			uniqueToTargetRow[i] = -1
		}
		// Match loaded target rows back to their unique candidate index.
		// Fast path: loadCollectionRowsByIDs (and rcLock's origCandSet subset
		// filter) preserves the relative order of pkPlan.candIDs, so we match
		// in a single linear scan without allocating a map or strings.
		// Fallback: if a custom pointLoader returns rows out of order, build a
		// lookup map from pkPlan.candIDs.
		candCursor := 0
		var targetIDToUnique map[string]int
		for ti, tRow := range targetTbl.rows {
			v := tRow[targetIDSlot]
			var tID []byte
			switch v.Kind {
			case query.KindBytes, query.KindString:
				tID = v.Bytes
			default:
				tID = []byte(v.AsString())
			}
			if targetIDToUnique == nil {
				for candCursor < numUnique && !bytes.Equal(pkPlan.candIDs[candCursor], tID) {
					candCursor++
				}
				if candCursor < numUnique {
					uniqueToTargetRow[candCursor] = ti
					candCursor++
					continue
				}
				targetIDToUnique = make(map[string]int, numUnique)
				for u, cid := range pkPlan.candIDs {
					targetIDToUnique[string(cid)] = u
				}
			}
			if u, ok := targetIDToUnique[string(tID)]; ok {
				uniqueToTargetRow[u] = ti
			}
		}
		rowWidth := nTarget + nFrom
		var (
			joinedSlab         []query.Value
			joinedSlabHandle   *pooledValuesSlab
			joinedRowsHandle   *[][]query.Value
			joinedSlabPos      int
			nextResidChunkRows = 16
			scratch            []query.Value
		)
		defer func() {
			if joinedSlabHandle != nil {
				putPooledValuesSlab(joinedSlabHandle)
			}
			if joinedRowsHandle != nil {
				joinedTbl.rows = nil
				putPooledMemTableRows(joinedRowsHandle)
			}
		}()
		const maxResidChunkRows = 256
		if whereCE == nil {
			// Exact PK-only join: every loaded target row matches, so preallocate
			// a single contiguous slab up front. Borrow from the pool only on
			// non-RETURNING / non-partitioned paths (multiDMLOmitDocFromCtx) that
			// strictly release joinedTbl; otherwise allocate exact-size unpooled so
			// RETURNING never carries pool-class rounding slack or leaks pool slabs.
			if omitDoc {
				joinedTbl.rows, joinedRowsHandle = getPooledMemTableRows(len(targetTbl.rows))
				joinedSlab, joinedSlabHandle = acquireValuesSlabForBudget(ec.budget, len(targetTbl.rows), rowWidth)
			} else {
				joinedTbl.rows = make([][]query.Value, 0, len(targetTbl.rows))
				if ec.budget.canPreallocValuesSlab(len(targetTbl.rows), rowWidth) {
					joinedSlab = make([]query.Value, len(targetTbl.rows)*rowWidth)
				}
			}
		} else {
			// Residual WHERE predicate: allocate joined-row storage only in bounded
			// on-demand chunks as rows actually match and pass budget admission.
			scratch = make([]query.Value, rowWidth)
		}
		detachInputsSlack := func() {
			if budget == nil || budget.limit <= 0 {
				return
			}
			if budget.used > budget.limit && fromTbl != nil && fromTbl.pooledSlab != nil && fromTbl.pooledSlab.slackBytes > 0 {
				fromTbl.detachPooledSlabToExact()
			}
			if budget.used > budget.limit && targetTbl != nil && targetTbl.pooledSlab != nil && targetTbl.pooledSlab.slackBytes > 0 {
				targetTbl.detachPooledSlabToExact()
			}
		}
		for fi, fRow := range fromTbl.rows {
			if fi&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			uIdx := pkPlan.fromRowToUniqueIdx[fi]
			if uIdx < 0 || seenUnique[uIdx] {
				continue
			}
			ti := uniqueToTargetRow[uIdx]
			if ti < 0 {
				continue
			}
			// Extract idBytes from targetTbl.rows[ti][targetIDSlot] (owned
			// idChunk transferred to res.pooledIDChunks) rather than
			// pkPlan.candIDs[uIdx] (pooled idSlab) so matchedIDs never aliases
			// pooled pkPlan buffers after release().
			idVal := targetTbl.rows[ti][targetIDSlot]
			var idBytes []byte
			switch idVal.Kind {
			case query.KindBytes, query.KindString:
				idBytes = idVal.Bytes
			default:
				idBytes = []byte(idVal.AsString())
			}
			if whereCE != nil {
				copy(scratch[:nTarget], targetTbl.rows[ti])
				copy(scratch[nTarget:], fRow)
				matched, bErr := whereCE.evalBool(scratch)
				if bErr != nil {
					return nil, bErr
				}
				if !matched {
					continue
				}
				if err := budget.addValues(scratch); err != nil {
					if errors.Is(err, query.ErrMemoryLimitExceeded) {
						detachInputsSlack()
					}
					if budget == nil || budget.limit <= 0 || budget.used > budget.limit {
						return nil, err
					}
				}
				if err := budget.addBytes(int64(len(idBytes)) + 24); err != nil {
					if errors.Is(err, query.ErrMemoryLimitExceeded) {
						detachInputsSlack()
					}
					if budget == nil || budget.limit <= 0 || budget.used > budget.limit {
						return nil, err
					}
				}
			}
			seenUnique[uIdx] = true
			var rowCopy []query.Value
			if joinedSlab == nil || joinedSlabPos+rowWidth > len(joinedSlab) {
				if whereCE != nil {
					rem := len(targetTbl.rows) - len(joinedTbl.rows)
					chunkRows := nextResidChunkRows
					if rem > 0 && chunkRows > rem {
						chunkRows = rem
					}
					if chunkRows > 1 && ec.budget.canPreallocValuesSlab(chunkRows, rowWidth) {
						joinedSlab = make([]query.Value, chunkRows*rowWidth)
						joinedSlabPos = 0
						if nextResidChunkRows < maxResidChunkRows {
							nextResidChunkRows *= 4
							if nextResidChunkRows > maxResidChunkRows {
								nextResidChunkRows = maxResidChunkRows
							}
						}
					} else {
						joinedSlab = nil
					}
				}
			}
			if joinedSlab != nil && joinedSlabPos+rowWidth <= len(joinedSlab) {
				rowCopy = joinedSlab[joinedSlabPos : joinedSlabPos+rowWidth : joinedSlabPos+rowWidth]
				joinedSlabPos += rowWidth
			} else {
				rowCopy = make([]query.Value, rowWidth)
			}
			if whereCE != nil {
				copy(rowCopy, scratch)
			} else {
				copy(rowCopy[:nTarget], targetTbl.rows[ti])
				copy(rowCopy[nTarget:], fRow)
				if err := budget.addValues(rowCopy); err != nil {
					if !errors.Is(err, query.ErrMemoryLimitExceeded) || budget == nil || budget.limit <= 0 {
						return nil, err
					}
					if joinedSlabHandle != nil && joinedSlabHandle.slackBytes > 0 {
						exactSlab := make([]query.Value, len(targetTbl.rows)*rowWidth)
						copy(exactSlab[:joinedSlabPos], joinedSlab[:joinedSlabPos])
						for k := range joinedTbl.rows {
							base := k * rowWidth
							joinedTbl.rows[k] = exactSlab[base : base+rowWidth : base+rowWidth]
						}
						base := len(joinedTbl.rows) * rowWidth
						rowCopy = exactSlab[base : base+rowWidth : base+rowWidth]
						putPooledValuesSlab(joinedSlabHandle)
						joinedSlabHandle = nil
						joinedSlab = exactSlab
					}
					detachInputsSlack()
					if budget.used > budget.limit {
						return nil, err
					}
				}
				if err := budget.addBytes(int64(len(idBytes)) + 24); err != nil {
					if !errors.Is(err, query.ErrMemoryLimitExceeded) || budget == nil || budget.limit <= 0 {
						return nil, err
					}
					if joinedSlabHandle != nil && joinedSlabHandle.slackBytes > 0 {
						exactSlab := make([]query.Value, len(targetTbl.rows)*rowWidth)
						copy(exactSlab[:joinedSlabPos], joinedSlab[:joinedSlabPos])
						for k := range joinedTbl.rows {
							base := k * rowWidth
							joinedTbl.rows[k] = exactSlab[base : base+rowWidth : base+rowWidth]
						}
						base := len(joinedTbl.rows) * rowWidth
						rowCopy = exactSlab[base : base+rowWidth : base+rowWidth]
						putPooledValuesSlab(joinedSlabHandle)
						joinedSlabHandle = nil
						joinedSlab = exactSlab
					}
					detachInputsSlack()
					if budget.used > budget.limit {
						return nil, err
					}
				}
			}
			joinedTbl.rows = append(joinedTbl.rows, rowCopy)
			matchedIDs = append(matchedIDs, idBytes)
			if captureRawDocs {
				matchedRawDocs = append(matchedRawDocs, targetTbl.rawDocs[ti])
			}
		}
		if len(joinedTbl.rows) > 0 {
			joinedTbl.pooledSlab = joinedSlabHandle
			joinedSlabHandle = nil
			joinedTbl.pooledRows = joinedRowsHandle
			joinedRowsHandle = nil
		}
	} else if len(targetTbl.rows) > 0 && len(fromTbl.rows) > 0 {
		seenIDs := make(map[string]struct{}, len(targetTbl.rows))
		scratch := make([]query.Value, nTarget+nFrom)
		var evalCount int
		for ti, tRow := range targetTbl.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var idBytes []byte
			v := tRow[targetIDSlot]
			switch v.Kind {
			case query.KindBytes:
				idBytes = append([]byte(nil), v.Bytes...)
			default:
				idBytes = []byte(v.AsString())
			}
			if _, dup := seenIDs[string(idBytes)]; dup {
				continue
			}
			copy(scratch[:nTarget], tRow)
			for _, fRow := range fromTbl.rows {
				evalCount++
				if evalCount&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				copy(scratch[nTarget:], fRow)
				matched := true
				if whereCE != nil {
					var bErr error
					matched, bErr = whereCE.evalBool(scratch)
					if bErr != nil {
						return nil, bErr
					}
				}
				if matched {
					seenIDs[string(idBytes)] = struct{}{}
					rowCopy := make([]query.Value, nTarget+nFrom)
					copy(rowCopy, scratch)
					if err := budget.addValues(rowCopy); err != nil {
						return nil, err
					}
					if err := budget.addBytes(int64(len(idBytes)) + 24); err != nil {
						return nil, err
					}
					joinedTbl.rows = append(joinedTbl.rows, rowCopy)
					matchedIDs = append(matchedIDs, idBytes)
					if captureRawDocs {
						matchedRawDocs = append(matchedRawDocs, targetTbl.rawDocs[ti])
					}
					// PostgreSQL semantics: each target row is updated/deleted at most once
					// using the first matching joined row.
					break
				}
			}
		}
	}

	var transferredIDChunks []*[]byte
	if targetTbl != nil && len(targetTbl.pooledIDChunks) > 0 {
		if len(matchedIDs) > 0 || len(joinedTbl.rows) > 0 {
			transferredIDChunks = targetTbl.pooledIDChunks
			targetTbl.pooledIDChunks = nil
		}
	}
	var resPooledMatchedIDs *[][]byte
	if len(matchedIDs) > 0 {
		resPooledMatchedIDs = pooledMatchedIDs
		pooledMatchedIDs = nil
	} else if pooledMatchedIDs != nil {
		matchedIDs = nil
	}

	var resPooledMatchedRawDocs *[][]byte
	if len(matchedIDs) == 0 || len(matchedRawDocs) != len(matchedIDs) {
		matchedRawDocs = nil
	} else {
		resPooledMatchedRawDocs = pooledMatchedRawDocs
		pooledMatchedRawDocs = nil
	}

	if hook := testAfterMultiDMLJoin.Load(); hook != nil {
		(*hook)()
	}
	return &multiDMLJoinResult{
		ec:                   ec,
		curScope:             curScope,
		joinedTbl:            joinedTbl,
		fromTbl:              fromTbl,
		targetTable:          targetTable,
		nTarget:              nTarget,
		matchedIDs:           matchedIDs,
		matchedRawDocs:       matchedRawDocs,
		pooledMatchedIDs:     resPooledMatchedIDs,
		pooledMatchedRawDocs: resPooledMatchedRawDocs,
		pooledIDChunks:       transferredIDChunks,
		usedPKFastPath:       usePKFast,
	}, nil
}

// Bounded power-of-two size-classed sync.Pool for transient []compiledUpdateOp
// batch slabs (16 .. 65536 ops). Every returned slab is cleared across its full
// capacity before Put so GC never retains dead string/slice/pointer references
// and subsequent queries never observe stale ops.
//
// SAFETY INVARIANT: Callers that stage deferred commit-time RC rebase closures
// capturing per-row []compiledUpdateOp slices MUST NOT call lease.release()
// until strictly AFTER tx.Commit() or tx.Abort() returns!
const (
	minPooledUpdateOpsSlabShift = 4                                // 16 ops
	maxPooledUpdateOpsSlabShift = 16                               // 65536 ops
	maxPooledUpdateOpsSlabLen   = 1 << maxPooledUpdateOpsSlabShift // 65536 ops
	updateOpsSlabPoolCount      = maxPooledUpdateOpsSlabShift - minPooledUpdateOpsSlabShift + 1
)

type pooledUpdateOpsSlab struct {
	buf       []compiledUpdateOp
	rowSlices [][]compiledUpdateOp
	classIdx  uint8
	// usedLen tracks the exact slice length returned by getPooledUpdateOpsSlab.
	// Returned slices are 3-index capped to [:n:n] so callers cannot write past
	// usedLen, allowing putPooledUpdateOpsSlab to clear only full[:usedLen]
	// (falling back to full classCap if usedLen <= 0 || usedLen > classCap).
	usedLen int
	// usedRows tracks the number of slots in rowSlices leased by the caller
	// so putPooledUpdateOpsSlab clears only rowSlices[:usedRows] (with a
	// defensive full-slice fallback if usedRows <= 0 || usedRows > len(rowSlices)).
	usedRows int
}

var updateOpsSlabPools [updateOpsSlabPoolCount]sync.Pool

func updateOpsSlabPoolClass(n int) (classIdx int, classCap int, ok bool) {
	if n <= 0 || n > maxPooledUpdateOpsSlabLen {
		return 0, 0, false
	}
	if n <= (1 << minPooledUpdateOpsSlabShift) {
		return 0, 1 << minPooledUpdateOpsSlabShift, true
	}
	shift := bits.Len(uint(n - 1))
	return shift - minPooledUpdateOpsSlabShift, 1 << shift, true
}

func getPooledUpdateOpsSlab(n int) ([]compiledUpdateOp, *pooledUpdateOpsSlab) {
	if n <= 0 {
		return nil, nil
	}
	classIdx, classCap, ok := updateOpsSlabPoolClass(n)
	if !ok {
		return make([]compiledUpdateOp, n), nil
	}
	if v := updateOpsSlabPools[classIdx].Get(); v != nil {
		if h, valid := v.(*pooledUpdateOpsSlab); valid && cap(h.buf) == classCap && int(h.classIdx) == classIdx {
			h.usedLen = n
			return h.buf[:n:n], h
		}
	}
	buf := make([]compiledUpdateOp, classCap)
	h := &pooledUpdateOpsSlab{
		buf:      buf,
		classIdx: uint8(classIdx),
		usedLen:  n,
	}
	return buf[:n:n], h
}

func putPooledUpdateOpsSlab(h *pooledUpdateOpsSlab) {
	if h == nil || cap(h.buf) == 0 {
		return
	}
	idx := int(h.classIdx)
	if idx >= len(updateOpsSlabPools) {
		return
	}
	classCap := 1 << (minPooledUpdateOpsSlabShift + idx)
	if cap(h.buf) != classCap {
		return
	}
	full := h.buf[:classCap:classCap]
	clearLen := h.usedLen
	if clearLen <= 0 || clearLen > classCap {
		clearLen = classCap
	}
	clear(full[:clearLen])
	h.usedLen = 0
	if h.usedRows > 0 && h.usedRows <= len(h.rowSlices) {
		clear(h.rowSlices[:h.usedRows])
	} else if len(h.rowSlices) > 0 {
		clear(h.rowSlices)
	}
	h.usedRows = 0
	if cap(h.rowSlices) > classCap {
		h.rowSlices = nil
	} else {
		h.rowSlices = h.rowSlices[:0]
	}
	h.buf = full
	updateOpsSlabPools[idx].Put(h)
}

func acquireUpdateOpsSlabForBudget(b *memBudget, rows, assigns int, usePool bool) ([]compiledUpdateOp, *pooledUpdateOpsSlab) {
	if !b.canPreallocUpdateOpsSlab(rows, assigns) {
		return nil, nil
	}
	n := rows * assigns
	if !usePool {
		return make([]compiledUpdateOp, n), nil
	}
	_, classCap, ok := updateOpsSlabPoolClass(n)
	if !ok {
		return make([]compiledUpdateOp, n), nil
	}
	if b != nil && b.limit > 0 && !b.canPreallocUpdateOpsSlab(classCap, 1) {
		return make([]compiledUpdateOp, n), nil
	}
	return getPooledUpdateOpsSlab(n)
}

type updateOpsLease struct {
	inline [8]*pooledUpdateOpsSlab
	n      int
	extra  []*pooledUpdateOpsSlab
}

func (l *updateOpsLease) add(h *pooledUpdateOpsSlab) {
	if h == nil {
		return
	}
	if l.n < len(l.inline) {
		l.inline[l.n] = h
		l.n++
		return
	}
	l.extra = append(l.extra, h)
}

func (l *updateOpsLease) isEmpty() bool {
	return l == nil || (l.n == 0 && len(l.extra) == 0)
}

func (l *updateOpsLease) release() {
	if l == nil {
		return
	}
	for i := 0; i < l.n; i++ {
		putPooledUpdateOpsSlab(l.inline[i])
		l.inline[i] = nil
	}
	l.n = 0
	for i, h := range l.extra {
		putPooledUpdateOpsSlab(h)
		l.extra[i] = nil
	}
	l.extra = nil
}

// evalMultiUpdateOps validates all SET assignment targets against schema,
// compiles RHS expressions against the joined memTable, and evaluates per-row
// compiledUpdateOps before any mutations are applied.
func evalMultiUpdateOps(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
) ([][]compiledUpdateOp, error) {
	ops, _, err := evalMultiUpdateOpsCore(res, assignments, params, schema, false)
	return ops, err
}

func evalMultiUpdateOpsCore(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
	usePool bool,
) (retOps [][]compiledUpdateOp, lease updateOpsLease, retErr error) {
	return evalMultiUpdateOpsWithDocConstraintsCore(res, assignments, params, schema, nil, usePool)
}

func evalMultiUpdateOpsWithDocConstraints(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
	dc *collections.DocumentConstraints,
) ([][]compiledUpdateOp, error) {
	var meta collections.CollectionMeta
	meta.Options.DocumentConstraints = dc
	ops, _, err := evalMultiUpdateOpsWithMetaCore(res, assignments, params, schema, meta, false)
	return ops, err
}

func evalMultiUpdateOpsWithMeta(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
	meta collections.CollectionMeta,
) ([][]compiledUpdateOp, error) {
	ops, _, err := evalMultiUpdateOpsWithMetaCore(res, assignments, params, schema, meta, false)
	return ops, err
}

func evalMultiUpdateOpsWithDocConstraintsCore(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
	dc *collections.DocumentConstraints,
	usePool bool,
) (retOps [][]compiledUpdateOp, lease updateOpsLease, retErr error) {
	var meta collections.CollectionMeta
	meta.Options.DocumentConstraints = dc
	return evalMultiUpdateOpsWithMetaCore(res, assignments, params, schema, meta, usePool)
}

func evalMultiUpdateOpsWithMetaCore(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
	meta collections.CollectionMeta,
	usePool bool,
) (retOps [][]compiledUpdateOp, lease updateOpsLease, retErr error) {
	dc := meta.Options.DocumentConstraints
	defer func() {
		if retErr != nil {
			lease.release()
		}
	}()
	// Release joinedTbl's pooled backing slab once update ops are materialized
	// ONLY on non-RETURNING, non-partitioned paths that explicitly marked
	// withMultiDMLOmitDoc on ctx (execUpdateCore / execUpdateInTx). Callers
	// that retain joinedTbl.rows (RETURNING via attachFromColsForReturning,
	// partitioned preflights) never set withMultiDMLOmitDoc.
	if res != nil && res.ec != nil && multiDMLOmitDocFromCtx(res.ec.ctx) {
		defer res.releaseJoinedSlab()
	}

	const stackAssignCap = 8
	var (
		rowColsArr       [stackAssignCap]*collections.RowColumnDef
		compiledExprsArr [stackAssignCap]*compiledMemExpr
		vecParamIdxArr   [stackAssignCap]int
		skipAssignArr    [stackAssignCap]bool

		rowCols       []*collections.RowColumnDef
		compiledExprs []*compiledMemExpr
		vecParamIdx   []int
		skipAssign    []bool
		rowColCopies  []collections.RowColumnDef
	)
	nAssign := len(assignments)
	if nAssign <= stackAssignCap {
		rowCols = rowColsArr[:nAssign]
		compiledExprs = compiledExprsArr[:nAssign]
		vecParamIdx = vecParamIdxArr[:nAssign]
		skipAssign = skipAssignArr[:nAssign]
	} else {
		rowCols = make([]*collections.RowColumnDef, nAssign)
		compiledExprs = make([]*compiledMemExpr, nAssign)
		vecParamIdx = make([]int, nAssign)
		skipAssign = make([]bool, nAssign)
	}
	if (schema != nil || dc != nil) && nAssign > 0 {
		rowColCopies = make([]collections.RowColumnDef, nAssign)
	}

	var (
		enumCols            map[string]*persistedUserType
		enumColsLoaded      bool
		resolvedExprs       []Expr
		defaultCtx          context.Context
		defaultStmtTimeInit bool
		defaultCols         []*collections.RowColumnDef
		defaultVolatile     []bool
		defaultVals         []query.Value
		hasDefaultVal       []bool
	)

	for i, a := range assignments {
		vecParamIdx[i] = -1
		if a.Column == "_id" {
			return nil, lease, fmt.Errorf("%w: updating _id is not supported", ErrUnsupportedSQL)
		}
		if schema != nil || dc != nil {
			var (
				sc    collections.RowColumnDef
				hasSC bool
			)
			if schema != nil {
				if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
					top := a.Column[:dot]
					col, ok := rowSchemaColumnByName(schema, top)
					if !ok {
						return nil, lease, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", top)
					}
					if col.PrimaryKey {
						return nil, lease, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, top)
					}
					if col.GeneratedExpr != "" {
						return nil, lease, errGeneratedUpdateWrite(col.Name)
					}
					if col.Type != collections.RowColJSON || col.ArrayElementType != "" {
						return nil, lease, fmt.Errorf("treedb/sql: nested path %q only allowed on json columns", a.Column)
					}
				} else {
					col, ok := rowSchemaColumnByName(schema, a.Column)
					if !ok {
						return nil, lease, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", a.Column)
					}
					if col.PrimaryKey {
						return nil, lease, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, a.Column)
					}
					if col.GeneratedExpr != "" {
						if isDefaultKeywordExpr(a.Value) {
							skipAssign[i] = true
							continue
						}
						return nil, lease, errGeneratedUpdateWrite(col.Name)
					}
					sc = col
					hasSC = true
				}
			} else {
				targetCol := resolveDocMetaColumn(meta, a.Column, a.ColumnQuoted)
				rc, dcErr := docConstraintRowColDef(dc, targetCol)
				if dcErr != nil {
					return nil, lease, dcErr
				}
				var (
					targetMgr   *collections.CollectionManager
					targetTable string
				)
				if res.ec != nil {
					targetMgr = res.ec.mgr
					targetTable = res.targetTable
				}
				if err := rejectDocNestedDomainUpdate(res.ec.ctx, targetMgr, targetTable, dc, targetCol, &enumCols, &enumColsLoaded); err != nil {
					return nil, lease, err
				}
				if rc != nil {
					if rc.PrimaryKey {
						return nil, lease, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, targetCol)
					}
					sc = *rc
					hasSC = true
				}
			}
			if hasSC {
				rowColCopies[i] = sc
				rowCols[i] = &rowColCopies[i]
				if isDefaultKeywordExpr(a.Value) {
					if a.parentDefaultCol != nil {
						if defaultCols == nil {
							defaultCols = make([]*collections.RowColumnDef, len(assignments))
							defaultVolatile = make([]bool, len(assignments))
							defaultVals = make([]query.Value, len(assignments))
							hasDefaultVal = make([]bool, len(assignments))
						}
						defCopy := *a.parentDefaultCol
						defaultCols[i] = &defCopy
						defaultVolatile[i] = true
						continue
					}
					var targetMgr *collections.CollectionManager
					var targetTable string
					if res.ec != nil {
						targetMgr = res.ec.mgr
						targetTable = res.targetTable
					}
					defCol, hasDefault, dErr := resolveEffectiveColumnDefault(res.ec.ctx, targetMgr, targetTable, sc, &enumCols, &enumColsLoaded)
					if dErr != nil {
						return nil, lease, dErr
					}
					if hasDefault {
						if defaultCols == nil {
							defaultCols = make([]*collections.RowColumnDef, len(assignments))
							defaultVolatile = make([]bool, len(assignments))
							defaultVals = make([]query.Value, len(assignments))
							hasDefaultVal = make([]bool, len(assignments))
						}
						if defCol.AutoIncrement {
							defCopy := defCol
							defaultCols[i] = &defCopy
							defaultVolatile[i] = true
						} else {
							expr, err := parseColumnDefaultExprCached(defCol.DefaultExpr)
							if err != nil {
								return nil, lease, err
							}
							if err := validateColumnDefaultExprASTWithMgr(defCol, expr, targetMgr); err != nil {
								return nil, lease, err
							}
							if columnDefaultIsVolatile(expr) {
								if inferred, ok := inferVolatileDefaultType(expr); ok && !volatileDefaultExprCompatible(inferred, defCol) {
									targetType := rowDeclaredSQLType(defCol)
									if targetType == "" {
										targetType = string(defCol.Type)
									}
									return nil, lease, fmt.Errorf("treedb/sql: default for column %q produces %s which is incompatible with %s", defCol.Name, inferred, targetType)
								}
								defCopy := defCol
								defaultCols[i] = &defCopy
								defaultVolatile[i] = true
							} else {
								if !defaultStmtTimeInit {
									defaultCtx = ensureColumnDefaultStatementCtx(res.ec.ctx)
									defaultStmtTimeInit = true
								}
								valCol := defCol
								valCol.Nullable = true
								rv, err := evalColumnDefaultRowValue(defaultCtx, valCol, targetMgr)
								if err != nil {
									return nil, lease, err
								}
								isJSONNull := defCol.Type == collections.RowColJSON && defCol.ArrayElementType == "" && !rv.IsNull && bytes.Equal(bytes.TrimSpace(rv.Bytes), []byte("null"))
								if (rv.IsNull || isJSONNull) && !sc.Nullable {
									defCopy := defCol
									defaultCols[i] = &defCopy
								} else {
									defaultVals[i] = defaultRowValueToUpdateQueryValue(defCol, rv)
									hasDefaultVal[i] = true
								}
							}
						}
						continue
					}
				}
			}
		}

		if pe, ok := a.Value.(*ParamExpr); ok {
			if pe.Index < 0 || pe.Index >= len(params) {
				return nil, lease, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
			}
			if params[pe.Index].IsVec {
				if rowCols[i] != nil && rowCols[i].Type != collections.RowColFloat32Vector {
					return nil, lease, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", rowCols[i].Type, rowCols[i].Name)
				}
				vecParamIdx[i] = pe.Index
				continue
			}
		}

		resolvedVal, err := res.ec.resolveSubqueriesInExpr(a.Value, res.scope(), res.joinedTbl)
		if err != nil {
			return nil, lease, err
		}
		if resolvedVal != a.Value {
			if resolvedExprs == nil {
				resolvedExprs = make([]Expr, nAssign)
			}
			resolvedExprs[i] = resolvedVal
		}
		ce, err := compileMemExpr(resolvedVal, res.joinedTbl, params)
		if err != nil {
			return nil, lease, err
		}
		compiledExprs[i] = ce
	}

	activeAssigns := 0
	for i := range assignments {
		if !skipAssign[i] {
			activeAssigns++
		}
	}
	nRows := len(res.joinedTbl.rows)
	var opsBudget *memBudget
	if res.ec != nil {
		opsBudget = res.ec.budget
	}
	var (
		opsSlab          []compiledUpdateOp
		opsSlabPos       int
		nextOpsChunkRows = 16
	)
	const maxOpsChunkRows = 256
	if activeAssigns > 0 && nRows > 0 {
		var h *pooledUpdateOpsSlab
		opsSlab, h = acquireUpdateOpsSlabForBudget(opsBudget, nRows, activeAssigns, usePool)
		lease.add(h)
	}
	allOps := make([][]compiledUpdateOp, nRows)
	for ri, row := range res.joinedTbl.rows {
		if err := res.ec.ctx.Err(); err != nil {
			return nil, lease, err
		}
		var rowOps []compiledUpdateOp
		if activeAssigns > 0 {
			if opsSlabPos+activeAssigns > len(opsSlab) {
				rem := nRows - ri
				chunkRows := nextOpsChunkRows
				if chunkRows > rem {
					chunkRows = rem
				}
				if chunkRows > 1 {
					var h *pooledUpdateOpsSlab
					opsSlab, h = acquireUpdateOpsSlabForBudget(opsBudget, chunkRows, activeAssigns, usePool)
					lease.add(h)
					if opsSlab != nil {
						opsSlabPos = 0
						if nextOpsChunkRows < maxOpsChunkRows {
							nextOpsChunkRows *= 4
							if nextOpsChunkRows > maxOpsChunkRows {
								nextOpsChunkRows = maxOpsChunkRows
							}
						}
					}
				} else {
					opsSlab = nil
				}
			}
			if opsSlab != nil && opsSlabPos+activeAssigns <= len(opsSlab) {
				rowOps = opsSlab[opsSlabPos : opsSlabPos : opsSlabPos+activeAssigns]
				opsSlabPos += activeAssigns
			} else {
				rowOps = make([]compiledUpdateOp, 0, activeAssigns)
			}
		} else {
			rowOps = make([]compiledUpdateOp, 0)
		}
		for i, a := range assignments {
			if skipAssign[i] {
				continue
			}
			path := a.Column
			if schema == nil {
				path = resolveDocMetaColumn(meta, a.Column, a.ColumnQuoted)
			}
			op := compiledUpdateOp{
				Path:   path,
				Kind:   updateOpSet,
				RowCol: rowCols[i],
			}
			if pIdx := vecParamIdx[i]; pIdx >= 0 {
				if params[pIdx].Vec == nil {
					op.Val = query.NullValue()
				} else {
					op.IsVec = true
					op.Vec = params[pIdx].Vec
					v, err := evalDMLExpr(a.Value, params)
					if err != nil {
						return nil, lease, err
					}
					op.Val = v
				}
			} else if defaultCols != nil && defaultCols[i] != nil {
				if defaultVolatile[i] {
					defCol := *defaultCols[i]
					if defCol.AutoIncrement {
						var targetCol *collections.Collection
						if res.ec != nil && res.ec.mgr != nil && res.targetTable != "" && stagedSerialScopeFromContext(res.ec.ctx, res.targetTable) == nil {
							var oErr error
							targetCol, oErr = res.ec.mgr.OpenCollectionShared(res.targetTable)
							if oErr != nil {
								return nil, lease, oErr
							}
						}
						nextVal, nErr := nextSerialValue(res.ec.ctx, res.ec.mgr, targetCol, res.targetTable, defCol.Name)
						if nErr != nil {
							return nil, lease, nErr
						}
						if defCol.Type == collections.RowColUint64 {
							op.Val = query.Uint64Value(uint64(nextVal))
						} else {
							op.Val = query.Int64Value(nextVal)
						}
					} else {
						if !defaultStmtTimeInit {
							defaultCtx = ensureColumnDefaultStatementCtx(res.ec.ctx)
							defaultStmtTimeInit = true
						}
						rv, err := evalColumnDefaultRowValue(defaultCtx, defCol, res.ec.mgr)
						if err != nil {
							return nil, lease, err
						}
						op.Val = defaultRowValueToUpdateQueryValue(defCol, rv)
					}
				} else {
					op.DefaultCol = defaultCols[i]
				}
			} else if hasDefaultVal != nil && hasDefaultVal[i] {
				op.Val = defaultVals[i]
			} else {
				var (
					v   query.Value
					err error
				)
				if dc != nil && rowCols[i] != nil && rowCols[i].Type == collections.RowColJSON && rowCols[i].ArrayElementType == "" {
					idIsJSON := func(id *IdentExpr) bool { return memTableColIsJSON(res.joinedTbl, id) }
					evalTarget := a.Value
					if resolvedExprs != nil && resolvedExprs[i] != nil {
						evalTarget = resolvedExprs[i]
					}
					if exprHasMixedJSON(evalTarget, idIsJSON) {
						evalSub := func(sub Expr) (query.Value, error) {
							ce, cErr := compileMemExpr(sub, res.joinedTbl, params)
							if cErr != nil {
								return query.Value{}, cErr
							}
							return ce.eval(row)
						}
						var isDec bool
						v, isDec, err = evalExprWithJSONProvenance(evalTarget, idIsJSON, evalSub)
						if err != nil {
							return nil, lease, err
						}
						if v.Kind == query.KindString && isDec {
							if quoted, mErr := json.Marshal(v.AsString()); mErr == nil {
								v = query.StringValue(string(quoted))
							}
						}
					} else {
						v, err = compiledExprs[i].eval(row)
						if err != nil {
							return nil, lease, err
						}
						if v.Kind == query.KindString && exprIsJSON(evalTarget, idIsJSON) {
							if quoted, mErr := json.Marshal(v.AsString()); mErr == nil {
								v = query.StringValue(string(quoted))
							}
						}
					}
				} else {
					v, err = compiledExprs[i].eval(row)
					if err != nil {
						return nil, lease, err
					}
				}
				op.Val = v
			}
			if err := normalizeUpdateOpUUIDValue(&op); err != nil {
				return nil, lease, err
			}
			if rowCols[i] != nil && op.DefaultCol == nil {
				if dc != nil && op.Val.IsNullOrMissing() && !op.RowCol.Nullable {
					return nil, lease, errDocNotNullViolation(op.RowCol.Name)
				}
				if dc != nil {
					if err := checkDocUpdateOpIntBounds(op); err != nil {
						return nil, lease, err
					}
				}
				if _, err := buildTemplateV1PatchForRowColumn(op); err != nil {
					if dc != nil {
						return nil, lease, wrapDocNotNullErr(err, op.RowCol.Name)
					}
					return nil, lease, err
				}
			}
			rowOps = append(rowOps, op)
		}
		allOps[ri] = rowOps
	}
	if schema == nil {
		if res != nil && res.ec != nil && res.ec.mgr != nil && res.targetTable != "" {
			if err := validatePerRowUpdateOpsEnumColumns(res.ec.ctx, res.ec.mgr, res.targetTable, allOps); err != nil {
				return nil, lease, err
			}
		}
		hasCustomPath := metaHasCustomColumnJSONPath(meta)
		for ri := range allOps {
			var effPaths []string
			if hasCustomPath {
				effPaths = make([]string, 0, len(allOps[ri]))
			}
			for oi := range allOps[ri] {
				logicalTarget := allOps[ri][oi].Path
				effPath := logicalTarget
				if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, logicalTarget); ok {
					effPath = mappedPath
				} else if hasCustomPath {
					if err := checkUndeclaredWriteTargetAgainstCustomJSONPaths(meta, logicalTarget); err != nil {
						return nil, lease, err
					}
				}
				if hasCustomPath {
					if err := checkOverlappingResolvedWritePath(effPaths, effPath); err != nil {
						return nil, lease, err
					}
					effPaths = append(effPaths, effPath)
				}
				allOps[ri][oi].Path = effPath
			}
		}
	}
	return allOps, lease, nil
}

func jsonPathsEqualOrAncestorDescendant(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+".") || strings.HasPrefix(b, a+".")
}

func checkUndeclaredWriteTargetAgainstCustomJSONPaths(meta collections.CollectionMeta, target string) error {
	if meta.Options.ColumnStore == nil || target == "" {
		return nil
	}
	for _, col := range meta.Options.ColumnStore.Columns {
		if col.Path == "" || col.Name == "" || col.Path == col.Name {
			continue
		}
		if jsonPathsEqualOrAncestorDescendant(target, col.Path) {
			return fmt.Errorf("treedb/sql: write target %q conflicts with declared column %q PATH %q", target, col.Name, col.Path)
		}
	}
	return nil
}

func checkOverlappingResolvedWritePath(existing []string, candidate string) error {
	for _, prev := range existing {
		if jsonPathsEqualOrAncestorDescendant(prev, candidate) {
			return schemaErr("42701", "treedb/sql: conflicting write target JSON paths %q and %q", prev, candidate)
		}
	}
	return nil
}

func indexFieldCoversColumn(field, colName string) bool {
	return field == colName || strings.HasPrefix(field, colName+".")
}

func isColCoveredByUniqueTextOrVectorIndex(meta collections.CollectionMeta, colName string) bool {
	for _, idx := range meta.Indexes {
		if !idx.Unique {
			continue
		}
		if indexFieldCoversColumn(idx.Field, colName) {
			return true
		}
		for _, comp := range idx.Components {
			if indexFieldCoversColumn(comp.Field, colName) {
				return true
			}
		}
	}
	for _, tidx := range meta.TextIndexes {
		for _, f := range tidx.Fields {
			if indexFieldCoversColumn(f.Field, colName) {
				return true
			}
		}
	}
	for _, vidx := range meta.VectorIndexes {
		if indexFieldCoversColumn(vidx.Field, colName) {
			return true
		}
	}
	return false
}

func hasIndexedGeneratedColumn(meta collections.CollectionMeta) bool {
	schema := meta.Options.RowSchema
	if schema == nil {
		return false
	}
	for _, sc := range schema.Columns {
		if sc.GeneratedExpr != "" && isColCoveredByUniqueTextOrVectorIndex(meta, sc.Name) {
			return true
		}
	}
	return false
}

// isCommutativeSignedIntDeltaOps reports whether every assignment compiles to
// a commutative signed-integer (INT2/INT4/INT8) delta increment eligible for
// READ COMMITTED commit-time rebasing.
func isCommutativeSignedIntDeltaOps(ops []compiledUpdateOp, assignmentCount int, meta collections.CollectionMeta) bool {
	if len(ops) == 0 || len(ops) != assignmentCount || meta.Options.RowSchema == nil {
		return false
	}
	if hasIndexedGeneratedColumn(meta) {
		return false
	}
	var seen map[string]struct{}
	for i, op := range ops {
		if op.Kind != updateOpInc || op.IsFloat || op.IsUint || op.DefaultCol != nil || op.RowCol == nil {
			return false
		}
		if op.RowCol.PrimaryKey || op.RowCol.GeneratedExpr != "" || op.Path != op.RowCol.Name {
			return false
		}
		if !isSignedIntKind(TypeFromRowColumn(*op.RowCol).Kind) {
			return false
		}
		if isColCoveredByUniqueTextOrVectorIndex(meta, op.RowCol.Name) {
			return false
		}
		if len(ops) > 1 {
			if seen == nil {
				seen = make(map[string]struct{}, len(ops))
				for j := 0; j < i; j++ {
					seen[ops[j].RowCol.Name] = struct{}{}
				}
			}
			if _, dup := seen[op.RowCol.Name]; dup {
				return false
			}
			seen[op.RowCol.Name] = struct{}{}
		}
	}
	return true
}

func opsHaveNarrowSignedIntInc(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind == updateOpInc && !op.IsFloat && !op.IsUint && op.RowCol != nil {
			k := TypeFromRowColumn(*op.RowCol).Kind
			if k == SQLTypeInt2 || k == SQLTypeInt4 {
				return true
			}
		}
	}
	return false
}

// checkSignedIntWidthBounds enforces SQL INT2 (smallint) and INT4 (integer)
// range limits after applying a delta increment, returning SQLSTATE 22003 on
// overflow. INT8 overflow is enforced by checkedAddInt64 during patching.
func checkSignedIntWidthBounds(ops []compiledUpdateOp, schema *collections.RowSchema, tuple []query.Value) error {
	if schema == nil || len(ops) == 0 || len(tuple) == 0 {
		return nil
	}
	for _, op := range ops {
		if op.Kind != updateOpInc || op.IsFloat || op.IsUint || op.RowCol == nil {
			continue
		}
		sqlKind := TypeFromRowColumn(*op.RowCol).Kind
		if sqlKind != SQLTypeInt2 && sqlKind != SQLTypeInt4 {
			continue
		}
		idx := -1
		for ci, sc := range schema.Columns {
			if sc.Name == op.RowCol.Name {
				idx = ci
				break
			}
		}
		if idx < 0 || idx >= len(tuple) || tuple[idx].IsNullOrMissing() {
			continue
		}
		if tuple[idx].Kind != query.KindInt64 {
			continue
		}
		v := tuple[idx].I64
		if sqlKind == SQLTypeInt2 && (v < math.MinInt16 || v > math.MaxInt16) {
			return schemaErr("22003", "smallint out of range for column %q", op.RowCol.Name)
		}
		if sqlKind == SQLTypeInt4 && (v < math.MinInt32 || v > math.MaxInt32) {
			return schemaErr("22003", "integer out of range for column %q", op.RowCol.Name)
		}
	}
	return nil
}

func buildDMLTargetQuals(targetTable, targetAlias string) map[string]struct{} {
	targetQuals := make(map[string]struct{}, 2)
	if targetAlias != "" {
		targetQuals[targetAlias] = struct{}{}
	} else {
		targetQuals[targetTable] = struct{}{}
		if bare := bareTableQualifier(targetTable); bare != "" {
			targetQuals[bare] = struct{}{}
		}
	}
	return targetQuals
}

func exprHasOnlyPureNodes(e Expr, checkIdent func(*IdentExpr) bool) bool {
	if e == nil {
		return true
	}
	switch n := e.(type) {
	case *LiteralExpr, *ParamExpr:
		return true
	case *IdentExpr:
		return checkIdent(n)
	case *BinaryExpr:
		return exprHasOnlyPureNodes(n.Left, checkIdent) && exprHasOnlyPureNodes(n.Right, checkIdent)
	case *UnaryExpr:
		return exprHasOnlyPureNodes(n.Child, checkIdent)
	case *CastExpr:
		return exprHasOnlyPureNodes(n.Expr, checkIdent)
	case *FuncExpr:
		upper := strings.ToUpper(n.Name)
		bare := strings.TrimPrefix(upper, "PG_CATALOG.")
		if isVolatileGeneratedFuncName(upper) || isVolatileGeneratedFuncName(bare) || isAggregateFuncName(bare) {
			return false
		}
		for _, arg := range n.Args {
			if !exprHasOnlyPureNodes(arg, checkIdent) {
				return false
			}
		}
		return true
	case *CaseExpr:
		if n.Operand != nil && !exprHasOnlyPureNodes(n.Operand, checkIdent) {
			return false
		}
		for _, w := range n.Whens {
			if !exprHasOnlyPureNodes(w.Cond, checkIdent) || !exprHasOnlyPureNodes(w.Result, checkIdent) {
				return false
			}
		}
		return n.Else == nil || exprHasOnlyPureNodes(n.Else, checkIdent)
	case *BetweenExpr:
		return exprHasOnlyPureNodes(n.Child, checkIdent) && exprHasOnlyPureNodes(n.Low, checkIdent) && exprHasOnlyPureNodes(n.High, checkIdent)
	case *InExpr:
		if !exprHasOnlyPureNodes(n.Child, checkIdent) {
			return false
		}
		for _, item := range n.List {
			if !exprHasOnlyPureNodes(item, checkIdent) {
				return false
			}
		}
		return true
	case *LikeExpr:
		return exprHasOnlyPureNodes(n.Child, checkIdent) && exprHasOnlyPureNodes(n.Pattern, checkIdent)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if !exprHasOnlyPureNodes(el, checkIdent) {
				return false
			}
		}
		return true
	case *SubscriptExpr:
		return exprHasOnlyPureNodes(n.Target, checkIdent) && exprHasOnlyPureNodes(n.Index, checkIdent)
	case *JSONPathExpr:
		return exprHasOnlyPureNodes(n.Target, checkIdent)
	default:
		return false
	}
}

// isPureTargetPKJoinWhere reports whether where contains a top-level conjunctive
// equality target.pk = from.col and references ZERO non-PK target columns,
// subqueries, window functions, aggregates, or volatile functions.
func isPureTargetPKJoinWhere(
	where Expr,
	targetTable string,
	targetAlias string,
	pkColName string,
	targetCols []string,
	fromCols map[string]struct{},
) bool {
	if where == nil || pkColName == "" {
		return false
	}
	targetQuals := buildDMLTargetQuals(targetTable, targetAlias)
	targetColSet := make(map[string]struct{}, len(targetCols)+1)
	targetColSet["_id"] = struct{}{}
	for _, c := range targetCols {
		targetColSet[c] = struct{}{}
	}
	fromHasIdent := func(id *IdentExpr) bool {
		if fromCols == nil {
			return true
		}
		if len(id.Parts) == 2 {
			if _, ok := fromCols[id.Parts[0]+"."+id.Parts[1]]; ok {
				return true
			}
			_, ok := fromCols[id.Parts[1]]
			return ok
		}
		_, ok := fromCols[id.Parts[0]]
		return ok
	}
	resolveJoinIdent := func(id *IdentExpr) (isTargetPK bool, isFrom bool) {
		if id == nil {
			return false, false
		}
		switch len(id.Parts) {
		case 2:
			if _, isTarget := targetQuals[id.Parts[0]]; isTarget {
				return id.Parts[1] == pkColName, false
			}
			return false, fromHasIdent(id)
		case 1:
			col := id.Parts[0]
			if _, isTargetCol := targetColSet[col]; isTargetCol {
				return col == pkColName, false
			}
			return false, fromHasIdent(id)
		default:
			return false, false
		}
	}
	var hasTopLevelPKJoin func(e Expr) bool
	hasTopLevelPKJoin = func(e Expr) bool {
		bin, ok := e.(*BinaryExpr)
		if !ok || bin == nil {
			return false
		}
		if bin.Op == query.OpAnd {
			return hasTopLevelPKJoin(bin.Left) || hasTopLevelPKJoin(bin.Right)
		}
		if bin.Op != query.OpEq {
			return false
		}
		lid, lok := bin.Left.(*IdentExpr)
		rid, rok := bin.Right.(*IdentExpr)
		if !lok || !rok {
			return false
		}
		lPK, lFrom := resolveJoinIdent(lid)
		rPK, rFrom := resolveJoinIdent(rid)
		return (lPK && rFrom) || (rPK && lFrom)
	}
	if !hasTopLevelPKJoin(where) {
		return false
	}
	return exprHasOnlyPureNodes(where, func(id *IdentExpr) bool {
		isPK, isFrom := resolveJoinIdent(id)
		return isPK || isFrom
	})
}

func isPureValuesFromRef(from *TableRef) bool {
	if from == nil || from.Lateral || from.Name != "" || from.TableFunc != nil || from.Subquery == nil {
		return false
	}
	sub := from.Subquery
	if len(sub.Values) == 0 || sub.setOp != nil || len(sub.With) > 0 ||
		sub.From.Name != "" || sub.From.Subquery != nil || sub.From.TableFunc != nil ||
		sub.Unnest != nil || sub.Join != nil || len(sub.ExtraJoins) > 0 ||
		sub.Where != nil || len(sub.GroupBy) > 0 || sub.Having != nil ||
		len(sub.OrderBy) > 0 || sub.Limit != nil || sub.Offset != nil || sub.Locking != nil {
		return false
	}
	noIdent := func(*IdentExpr) bool { return false }
	for _, row := range sub.Values {
		for _, expr := range row {
			if expr == nil || !exprHasOnlyPureNodes(expr, noIdent) {
				return false
			}
		}
	}
	return true
}

func isMultiUpdateIntDeltaASTEligible(
	assignments []Assignment,
	targetTable string,
	targetAlias string,
	schema *collections.RowSchema,
	meta collections.CollectionMeta,
) bool {
	if len(assignments) == 0 || schema == nil || hasIndexedGeneratedColumn(meta) {
		return false
	}
	targetQuals := buildDMLTargetQuals(targetTable, targetAlias)
	targetColSet := make(map[string]struct{}, len(schema.Columns)+1)
	targetColSet["_id"] = struct{}{}
	for _, c := range schema.Columns {
		targetColSet[c.Name] = struct{}{}
	}
	seen := make(map[string]struct{}, len(assignments))
	for _, a := range assignments {
		if a.Column == "_id" || strings.IndexByte(a.Column, '.') >= 0 {
			return false
		}
		sc, ok := rowSchemaColumnByName(schema, a.Column)
		if !ok || sc.PrimaryKey || sc.GeneratedExpr != "" {
			return false
		}
		if !isSignedIntKind(TypeFromRowColumn(sc).Kind) {
			return false
		}
		if isColCoveredByUniqueTextOrVectorIndex(meta, sc.Name) {
			return false
		}
		if _, dup := seen[sc.Name]; dup {
			return false
		}
		seen[sc.Name] = struct{}{}
		bin, ok := a.Value.(*BinaryExpr)
		if !ok || bin == nil || (bin.Op != query.OpAdd && bin.Op != query.OpSub) {
			return false
		}
		leftID, ok := bin.Left.(*IdentExpr)
		if !ok || leftID == nil {
			return false
		}
		leftOK := false
		if len(leftID.Parts) == 1 && leftID.Parts[0] == a.Column {
			leftOK = true
		} else if len(leftID.Parts) == 2 && leftID.Parts[1] == a.Column {
			if _, isT := targetQuals[leftID.Parts[0]]; isT {
				leftOK = true
			}
		}
		if !leftOK {
			return false
		}
		rhsPure := exprHasOnlyPureNodes(bin.Right, func(id *IdentExpr) bool {
			if id == nil {
				return false
			}
			switch len(id.Parts) {
			case 2:
				_, isT := targetQuals[id.Parts[0]]
				return !isT
			case 1:
				_, isT := targetColSet[id.Parts[0]]
				return !isT
			default:
				return false
			}
		})
		if !rhsPure {
			return false
		}
	}
	return true
}

// tryCompileMultiUpdateIntDeltaOps recognizes UPDATE ... FROM assignments of the
// form target.col = target.col ± fromOnlyExpr where every delta evaluates to an
// exact signed int64, emitting commutative updateOpInc ops for commit-time
// READ COMMITTED rebasing. Returns (nil, false, nil) when ineligible so the
// caller falls back cleanly to evalMultiUpdateOps + pessimistic row locking.
func tryCompileMultiUpdateIntDeltaOps(
	joinRes *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
) ([][]compiledUpdateOp, bool, error) {
	ops, _, ok, err := tryCompileMultiUpdateIntDeltaOpsCore(joinRes, assignments, params, schema, false, false)
	return ops, ok, err
}

func tryCompileMultiUpdateIntDeltaOpsCore(
	joinRes *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
	usePool bool,
	keepJoinedSlab bool,
) (retOps [][]compiledUpdateOp, lease updateOpsLease, retOK bool, retErr error) {
	defer func() {
		if retErr != nil || !retOK {
			lease.release()
		}
	}()
	if joinRes == nil || joinRes.joinedTbl == nil || schema == nil || len(assignments) == 0 {
		return nil, lease, false, nil
	}
	const stackAssignCap = 8
	var (
		rowColsArr    [stackAssignCap]*collections.RowColumnDef
		deltaExprsArr [stackAssignCap]*compiledMemExpr
		rhsColIdxArr  [stackAssignCap]int
		isSubArr      [stackAssignCap]bool

		rowCols    []*collections.RowColumnDef
		deltaExprs []*compiledMemExpr
		rhsColIdx  []int
		isSub      []bool
		seen       map[string]struct{}
	)
	nAssign := len(assignments)
	if nAssign <= stackAssignCap {
		rowCols = rowColsArr[:nAssign]
		deltaExprs = deltaExprsArr[:nAssign]
		rhsColIdx = rhsColIdxArr[:nAssign]
		isSub = isSubArr[:nAssign]
	} else {
		rowCols = make([]*collections.RowColumnDef, nAssign)
		deltaExprs = make([]*compiledMemExpr, nAssign)
		rhsColIdx = make([]int, nAssign)
		isSub = make([]bool, nAssign)
		seen = make(map[string]struct{}, nAssign)
	}
	for i := range rhsColIdx {
		rhsColIdx[i] = -1
	}
	rowColCopies := make([]collections.RowColumnDef, nAssign)

	for i, a := range assignments {
		if a.Column == "_id" || strings.IndexByte(a.Column, '.') >= 0 {
			return nil, lease, false, nil
		}
		sc, ok := rowSchemaColumnByName(schema, a.Column)
		if !ok || sc.PrimaryKey || sc.GeneratedExpr != "" {
			return nil, lease, false, nil
		}
		if !isSignedIntKind(TypeFromRowColumn(sc).Kind) {
			return nil, lease, false, nil
		}
		if seen != nil {
			if _, dup := seen[sc.Name]; dup {
				return nil, lease, false, nil
			}
			seen[sc.Name] = struct{}{}
		} else {
			for j := 0; j < i; j++ {
				if rowCols[j] != nil && rowCols[j].Name == sc.Name {
					return nil, lease, false, nil
				}
			}
		}
		bin, ok := a.Value.(*BinaryExpr)
		if !ok || bin == nil || (bin.Op != query.OpAdd && bin.Op != query.OpSub) {
			return nil, lease, false, nil
		}
		leftID, ok := bin.Left.(*IdentExpr)
		if !ok || leftID == nil {
			return nil, lease, false, nil
		}
		leftIdx, ok := joinRes.joinedTbl.colIndex[leftID.Path()]
		if !ok || leftIdx < 0 || leftIdx >= joinRes.nTarget || joinRes.joinedTbl.columns[leftIdx] != a.Column {
			return nil, lease, false, nil
		}
		if rhsID, ok := bin.Right.(*IdentExpr); ok && rhsID != nil && (len(rhsID.Parts) == 1 || len(rhsID.Parts) == 2) {
			if idx, found := joinRes.joinedTbl.colIndex[rhsID.Path()]; found && idx >= joinRes.nTarget {
				rowColCopies[i] = sc
				rowCols[i] = &rowColCopies[i]
				rhsColIdx[i] = idx
				isSub[i] = bin.Op == query.OpSub
				continue
			}
		}
		rhsPure := exprHasOnlyPureNodes(bin.Right, func(id *IdentExpr) bool {
			if id == nil || (len(id.Parts) != 1 && len(id.Parts) != 2) {
				return false
			}
			idx, found := joinRes.joinedTbl.colIndex[id.Path()]
			return found && idx >= joinRes.nTarget
		})
		if !rhsPure {
			return nil, lease, false, nil
		}
		ce, err := compileMemExpr(bin.Right, joinRes.joinedTbl, params)
		if err != nil {
			return nil, lease, false, nil
		}
		rowColCopies[i] = sc
		rowCols[i] = &rowColCopies[i]
		deltaExprs[i] = ce
		isSub[i] = bin.Op == query.OpSub
	}

	nRows := len(joinRes.joinedTbl.rows)
	var opsBudget *memBudget
	if joinRes.ec != nil {
		opsBudget = joinRes.ec.budget
	}
	var (
		opsSlab          []compiledUpdateOp
		opsSlabPos       int
		nextOpsChunkRows = 16
	)
	const maxOpsChunkRows = 256
	var firstSlab *pooledUpdateOpsSlab
	if nRows > 0 && nAssign > 0 {
		var h *pooledUpdateOpsSlab
		opsSlab, h = acquireUpdateOpsSlabForBudget(opsBudget, nRows, nAssign, usePool)
		firstSlab = h
		lease.add(h)
	}
	var allOps [][]compiledUpdateOp
	if usePool && firstSlab != nil && nRows > 0 && nRows <= cap(firstSlab.buf) {
		if cap(firstSlab.rowSlices) < nRows {
			firstSlab.rowSlices = make([][]compiledUpdateOp, nRows)
		} else {
			firstSlab.rowSlices = firstSlab.rowSlices[:nRows]
		}
		firstSlab.usedRows = nRows
		allOps = firstSlab.rowSlices[:nRows:nRows]
	} else {
		allOps = make([][]compiledUpdateOp, nRows)
	}
	for ri, row := range joinRes.joinedTbl.rows {
		if joinRes.ec != nil {
			if err := joinRes.ec.ctx.Err(); err != nil {
				return nil, lease, false, err
			}
		}
		var rowOps []compiledUpdateOp
		if opsSlabPos+nAssign > len(opsSlab) {
			rem := nRows - ri
			chunkRows := nextOpsChunkRows
			if chunkRows > rem {
				chunkRows = rem
			}
			if chunkRows > 1 {
				var h *pooledUpdateOpsSlab
				opsSlab, h = acquireUpdateOpsSlabForBudget(opsBudget, chunkRows, nAssign, usePool)
				lease.add(h)
				if opsSlab != nil {
					opsSlabPos = 0
					if nextOpsChunkRows < maxOpsChunkRows {
						nextOpsChunkRows *= 4
						if nextOpsChunkRows > maxOpsChunkRows {
							nextOpsChunkRows = maxOpsChunkRows
						}
					}
				}
			} else {
				opsSlab = nil
			}
		}
		if opsSlab != nil && opsSlabPos+nAssign <= len(opsSlab) {
			rowOps = opsSlab[opsSlabPos : opsSlabPos : opsSlabPos+nAssign]
			opsSlabPos += nAssign
		} else {
			rowOps = make([]compiledUpdateOp, 0, nAssign)
		}
		for i, a := range assignments {
			var (
				dv  query.Value
				err error
			)
			if colIdx := rhsColIdx[i]; colIdx >= 0 {
				if colIdx < len(row) {
					dv = row[colIdx]
				} else {
					dv = query.NullValue()
				}
			} else {
				dv, err = deltaExprs[i].eval(row)
			}
			if err != nil || dv.Kind != query.KindInt64 {
				return nil, lease, false, nil
			}
			if isSub[i] && dv.I64 == math.MinInt64 {
				// Fall back to the normal UPDATE ... FROM evaluator so exact
				// subtraction handles e.g. -1 - MinInt64 == MaxInt64 and only
				// errors when the final result truly overflows.
				return nil, lease, false, nil
			}
			delta := dv.I64
			if isSub[i] {
				delta = -delta
			}
			rowOps = append(rowOps, compiledUpdateOp{
				Path:     a.Column,
				Kind:     updateOpInc,
				DeltaI64: delta,
				RowCol:   rowCols[i],
			})
		}
		allOps[ri] = rowOps
	}
	// Delta ops extracted pure int64 values and never reference joinRes.joinedTbl.
	// Release the pooled joined backing slab only on success (unless caller asks
	// to retain it across filterGuardedCandidates) so callers falling back to
	// evalMultiUpdateOps on deltaOK==false still see intact joined rows.
	if !keepJoinedSlab {
		joinRes.releaseJoinedSlab()
	}
	return allOps, lease, true, nil
}

func normalizeUpdateOpUUIDValue(op *compiledUpdateOp) error {
	if op == nil || op.Kind != updateOpSet || op.RowCol == nil || op.DefaultCol != nil || op.Val.IsNullOrMissing() {
		return nil
	}
	if op.RowCol.Type != collections.RowColString || !isUUIDDeclaredType(op.RowCol.DeclaredType) {
		return nil
	}
	if op.Val.Kind != query.KindString {
		return &SQLStateError{
			Code:    sqlStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for type uuid: %q", op.Val.AsString()),
		}
	}
	norm, ok := query.NormalizeUUID(op.Val.AsString())
	if !ok {
		return &SQLStateError{
			Code:    sqlStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for type uuid: %q", op.Val.AsString()),
		}
	}
	op.Val = query.StringValue(norm)
	return nil
}
