package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

type txDDLOpKind uint8

const (
	txDDLOpCreateIndex txDDLOpKind = iota + 1
	txDDLOpDropIndex
	txDDLOpCreateView
	txDDLOpDropView
)

type txDDLOp struct {
	kind      txDDLOpKind
	table     string
	createIdx *CreateIndexStmt
	dropIdx   *DropIndexStmt
}

func cloneStringBoolMap(src map[string]bool) map[string]bool {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]bool, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

type stagedSerialScopeCtxKey struct{}

type stagedSerialScope struct {
	table string
	conn  *sqlConn
}

func (s *stagedSerialScope) next(colName string) (int64, error) {
	if s == nil || s.conn == nil {
		return 0, fmt.Errorf("treedb/sql: missing staged serial scope for column %q", colName)
	}
	var cur int64
	if tbl := s.conn.txStagedSerial[s.table]; tbl != nil {
		cur = tbl[colName]
	}
	if cur == math.MaxInt64 {
		return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
	}
	next := cur + 1
	if s.conn.txStagedSerial == nil {
		s.conn.txStagedSerial = make(map[string]map[string]int64)
	}
	tbl := s.conn.txStagedSerial[s.table]
	if tbl == nil {
		tbl = make(map[string]int64)
		s.conn.txStagedSerial[s.table] = tbl
	}
	tbl[colName] = next
	return next, nil
}

func (s *stagedSerialScope) observe(colName string, val int64) {
	if s == nil || s.conn == nil || val <= 0 {
		return
	}
	var cur int64
	if tbl := s.conn.txStagedSerial[s.table]; tbl != nil {
		cur = tbl[colName]
	}
	if val <= cur {
		return
	}
	if s.conn.txStagedSerial == nil {
		s.conn.txStagedSerial = make(map[string]map[string]int64)
	}
	tbl := s.conn.txStagedSerial[s.table]
	if tbl == nil {
		tbl = make(map[string]int64)
		s.conn.txStagedSerial[s.table] = tbl
	}
	tbl[colName] = val
}

func (c *sqlConn) withStagedSerialCtx(ctx context.Context, tx *collections.Transaction, table string) context.Context {
	if c == nil || tx == nil || table == "" || !tx.IsStagedCreated(table) {
		return ctx
	}
	return context.WithValue(ctx, stagedSerialScopeCtxKey{}, &stagedSerialScope{
		table: table,
		conn:  c,
	})
}

func stagedSerialScopeFromContext(ctx context.Context, table string) *stagedSerialScope {
	if ctx == nil || table == "" {
		return nil
	}
	scope, _ := ctx.Value(stagedSerialScopeCtxKey{}).(*stagedSerialScope)
	if scope == nil || scope.table != table {
		return nil
	}
	return scope
}

func cloneStagedSerialMap(src map[string]map[string]int64) map[string]map[string]int64 {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string]int64, len(src))
	for tbl, cols := range src {
		if len(cols) == 0 {
			continue
		}
		cp := make(map[string]int64, len(cols))
		for col, val := range cols {
			cp[col] = val
		}
		dst[tbl] = cp
	}
	if len(dst) == 0 {
		return nil
	}
	return dst
}

func mergeStagedSerialValues(mgr *collections.CollectionManager, table string, cols map[string]int64) error {
	if mgr == nil || table == "" || len(cols) == 0 {
		return nil
	}
	colNames := make([]string, 0, len(cols))
	for colName := range cols {
		colNames = append(colNames, colName)
	}
	slices.Sort(colNames)
	dbID := mgr.BackendIdentity()
	for _, colName := range colNames {
		val := cols[colName]
		if val <= 0 {
			continue
		}
		key := serialSeqKey{dbID: dbID, table: table, column: colName}
		entry := lockSerialSeqEntryForPersist(key)
		if !entry.initialized || val > entry.persistedHighWater {
			if err := persistSerialValueFn(mgr, table, colName, val); err != nil {
				entry.armFastPathLocked()
				unlockSerialSeqEntryForPersist(entry)
				return err
			}
			entry.persistedHighWater = val
		}
		if !entry.initialized || val > entry.cur {
			entry.cur = val
			entry.initialized = true
		}
		entry.armFastPathLocked()
		unlockSerialSeqEntryForPersist(entry)
	}
	return nil
}

func openCollectionOptionalInTx(mgr *collections.CollectionManager, tx *collections.Transaction, name string) *collections.Collection {
	if mgr == nil || name == "" {
		return nil
	}
	if tx != nil && tx.IsStagedCreated(name) {
		return nil
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		return nil
	}
	return col
}

func docFormatForTx(col *collections.Collection, meta collections.CollectionMeta) collections.DocumentFormat {
	if col != nil {
		return normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	}
	return normalizeDocFormat(fallbackStorageLayoutSummary(meta).DocumentFormat)
}

func extractDocFieldsWithoutColForTx(
	docFmt collections.DocumentFormat,
	doc []byte,
	paths []string,
	rowSchema *collections.RowSchema,
	out []query.Value,
) error {
	for i := range out {
		out[i] = query.MissingValue()
	}
	if len(paths) == 0 {
		return nil
	}
	if docFmt == collections.DocumentFormatBSON {
		var docD bson.D
		if err := bson.Unmarshal(doc, &docD); err != nil {
			return err
		}
		for i, path := range paths {
			v, err := lookupBSONPathValue(docD, path)
			if err != nil {
				return err
			}
			out[i] = v
		}
		return nil
	}
	if docFmt == collections.DocumentFormatTemplateV1 && collections.IsStagedTemplateV1Envelope(doc) {
		scalars := make([]collections.ProjectedScalar, len(paths))
		if _, err := collections.ExtractStagedTemplateV1Fields(doc, paths, scalars); err != nil {
			return err
		}
		var matJSON []byte
		for i, sc := range scalars {
			if sc.Kind == collections.ProjectedScalarOther {
				if matJSON == nil {
					var mErr error
					matJSON, mErr = collections.MaterializeStagedTemplateV1JSON(doc)
					if mErr != nil {
						return mErr
					}
				}
				var single [1]query.Value
				if err := extractJSONFieldsForTx(matJSON, paths[i:i+1], rowSchema, single[:]); err != nil {
					return err
				}
				out[i] = single[0]
				continue
			}
			v := query.ValueFromProjectedScalar(sc)
			if v.Kind != query.KindMissing {
				v = query.CloneValueOwned(v)
			}
			if rowSchema != nil && i < len(paths) {
				v = coerceRowSchemaQueryValue(rowSchema, paths[i], v)
			}
			out[i] = v
		}
		return nil
	}
	return extractJSONFieldsForTx(doc, paths, rowSchema, out)
}

func listTablesInTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction) ([]TableInfo, error) {
	base, err := ListTables(ctx, mgr)
	if err != nil {
		return nil, err
	}
	if tx == nil || !tx.HasStagedDDL() {
		return base, nil
	}
	staged := tx.StagedDDLCollections()
	byName := make(map[string]TableInfo, len(base)+len(staged))
	for _, info := range base {
		byName[info.Name] = info
	}
	for _, st := range staged {
		if st.StagedDropped {
			delete(byName, st.Name)
			continue
		}
		summary := fallbackStorageLayoutSummary(st.Meta)
		byName[st.Name] = TableInfo{
			Name:              st.Name,
			Engine:            collections.InferCollectionEngine(st.Meta),
			PrimaryLayout:     summary.PrimaryLayout,
			DocumentFormat:    summary.DocumentFormat,
			HasColumnSidecars: summary.HasColumnSidecars,
			IndexCount:        int64(len(st.Meta.Indexes) + len(st.Meta.TextIndexes) + len(st.Meta.VectorIndexes)),
		}
	}
	out := make([]TableInfo, 0, len(byName))
	for _, info := range byName {
		out = append(out, info)
	}
	slices.SortFunc(out, func(a, b TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

var testAfterAbortedSeqExistsCheck func(table string)

// resetAbortedTableSequenceLocked checks tableExists under the caller-held
// table write lock, then coordinates with acquireTableStagedCreate via
// tableLockEntry.seqResetDone so:
//   - If another transaction holds a stagedCreates ref, pendingSeqReset is
//     retained so cleanup runs once that ref drains (if the table still does
//     not exist, e.g., after rollback or CREATE followed by DROP).
//   - resetTableSerialSequences runs outside sqlTableLockMu so storage I/O
//     never blocks unrelated table locks.
//   - acquireTableStagedCreate waits on seqResetDone until an in-flight reset
//     finishes, preventing any new staged table from allocating an ID that the
//     reset would wipe.
func resetAbortedTableSequenceLocked(mgr *collections.CollectionManager, name string) {
	if mgr == nil || name == "" || isReservedInternalCollection(name) {
		return
	}
	if exists, err := tableExists(mgr, name); err != nil || exists {
		return
	}
	if testAfterAbortedSeqExistsCheck != nil {
		testAfterAbortedSeqExistsCheck(name)
	}
	key := makeTableLockKey(mgr, name)
	for {
		sqlTableLockMu.Lock()
		entry := sqlTableLocks[key]
		if entry == nil {
			entry = &tableLockEntry{}
			sqlTableLocks[key] = entry
		}
		if entry.stagedCreates > 0 {
			entry.pendingSeqReset = true
			sqlTableLockMu.Unlock()
			return
		}
		if ch := entry.seqResetDone; ch != nil {
			entry.refs++
			sqlTableLockMu.Unlock()
			<-ch
			sqlTableLockMu.Lock()
			entry.refs--
			if entry.refs == 0 {
				delete(sqlTableLocks, key)
			}
			sqlTableLockMu.Unlock()
			continue
		}
		ch := make(chan struct{})
		entry.seqResetDone = ch
		entry.refs++
		sqlTableLockMu.Unlock()

		resetTableSerialSequences(mgr, name)

		sqlTableLockMu.Lock()
		entry.seqResetDone = nil
		close(ch)
		entry.refs--
		if entry.refs == 0 {
			delete(sqlTableLocks, key)
		}
		sqlTableLockMu.Unlock()
		return
	}
}

func cleanupAbortedTableNamesWithContext(ctx context.Context, mgr *collections.CollectionManager, tableSet map[string]struct{}) {
	if mgr == nil || len(tableSet) == 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	names := make([]string, 0, len(tableSet))
	for name := range tableSet {
		if name != "" && !isReservedInternalCollection(name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return
	}
	cleanupAbortedTableSliceWithLock(ctx, mgr, names, false)
}

func cleanupAbortedTableSliceWithLock(ctx context.Context, mgr *collections.CollectionManager, names []string, locksHeld bool) {
	if len(names) == 0 {
		return
	}
	slices.Sort(names)
	for _, name := range slices.Compact(names) {
		if locksHeld {
			resetAbortedTableSequenceLocked(mgr, name)
			continue
		}
		if ctx.Err() != nil {
			tryResetOrDeferAbortedTableSequence(mgr, name)
			continue
		}
		unlock, err := acquireTableWriteLock(ctx, mgr, name)
		if err != nil {
			tryResetOrDeferAbortedTableSequence(mgr, name)
			continue
		}
		resetAbortedTableSequenceLocked(mgr, name)
		unlock()
	}
}

func cleanupRolledBackSerialSequences(mgr *collections.CollectionManager, tx *collections.Transaction) {
	cleanupRolledBackSerialSequencesWithLock(context.Background(), mgr, tx, false)
}

func cleanupRolledBackSerialSequencesWithContext(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction) {
	cleanupRolledBackSerialSequencesWithLock(ctx, mgr, tx, false)
}

func cleanupRolledBackSerialSequencesLocked(mgr *collections.CollectionManager, tx *collections.Transaction) {
	cleanupRolledBackSerialSequencesWithLock(context.Background(), mgr, tx, true)
}

func cleanupRolledBackSerialSequencesWithLock(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, locksHeld bool) {
	if mgr == nil || tx == nil || !tx.HasStagedDDL() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	staged := tx.StagedDDLCollections()
	names := make([]string, 0, len(staged))
	for _, st := range staged {
		if st.StagedCreated && !st.ExistedInSnap && !isReservedInternalCollection(st.Name) {
			names = append(names, st.Name)
		}
	}
	cleanupAbortedTableSliceWithLock(ctx, mgr, names, locksHeld)
}

var testBeforeStageCreateInTx func(table string)

func (c *sqlConn) stageCreateTableInTx(ctx context.Context, stmt *CreateTableStmt, meta collections.CollectionMeta) (driver.Result, bool, error) {
	if testBeforeStageCreateInTx != nil {
		testBeforeStageCreateInTx(stmt.Name)
	}
	addedRef, err := c.trackStagedCreateCtx(ctx, stmt.Name)
	if err != nil {
		return nil, false, err
	}
	if err := c.activeTx.StageCreateCollection(meta); err != nil {
		if addedRef {
			if !c.savepointsRetainStagedCreate(stmt.Name) {
				c.untrackStagedCreate(stmt.Name)
			}
		}
		if errors.Is(err, collections.ErrCollectionAlreadyExists) {
			if stmt.IfNotExists {
				return driver.RowsAffected(0), true, nil
			}
			return nil, false, schemaErr("42P07", "relation %q already exists", stmt.Name)
		}
		return nil, false, err
	}
	delete(c.txStagedSerial, stmt.Name)
	return nil, false, nil
}

func (c *sqlConn) execCreateTableInTx(ctx context.Context, stmt *CreateTableStmt, params []ParamValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil CREATE TABLE statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Name) {
		return nil, fmt.Errorf("treedb/sql: table name %q is reserved for internal SQL views", stmt.Name)
	}
	if stmt.AsSelect != nil {
		return c.execCreateTableAsSelectInTx(ctx, stmt, params)
	}
	if stmt.IfNotExists {
		exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
		if err != nil {
			return nil, err
		}
		if exists {
			return driver.RowsAffected(0), nil
		}
	}

	meta, engine, compProfile, hasComp, err := buildCreateTableMetaWithProfile(ctx, c.connector.mgr, c.activeTx, stmt, false, c.txIndexCatalogMetas)
	if err != nil {
		return nil, err
	}
	if meta.Options.ColumnSidecars != nil || engine == collections.EngineColumn || engine == collections.EngineVector {
		if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil && layout.Enabled {
			return nil, fmt.Errorf("%w: transactional CREATE TABLE with ENGINE = %s is not supported", ErrTransactionsUnsupported, engine)
		}
		if meta.Options.ColumnSidecars != nil {
			return nil, fmt.Errorf("%w: transactional CREATE TABLE with column sidecars is not supported", ErrTransactionsUnsupported)
		}
	}

	exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
	if err != nil {
		return nil, err
	}
	if exists {
		if stmt.IfNotExists {
			return driver.RowsAffected(0), nil
		}
		return nil, schemaErr("42P07", "relation %q already exists", stmt.Name)
	}

	if res, noop, err := c.stageCreateTableInTx(ctx, stmt, meta); err != nil || noop {
		return res, err
	}
	colBindings, err := collectCreateTableUserTypes(ctx, c.connector.mgr, stmt)
	if err != nil {
		return nil, err
	}
	if c.txTypeBindings == nil {
		c.txTypeBindings = make(map[string]map[string]string)
	}
	c.txTypeBindings[stmt.Name] = colBindings
	if stmt.Temporary {
		if c.txTempTables == nil {
			c.txTempTables = make(map[string]bool)
		}
		c.txTempTables[stmt.Name] = true
	} else {
		delete(c.txTempTables, stmt.Name)
	}
	if c.txCompressionProfilesTx != c.activeTx {
		c.txCompressionProfilesTx = c.activeTx
		c.txCompressionProfiles = nil
	}
	if hasComp {
		metaHasProfile := (meta.Options.ColumnStore != nil && meta.Options.ColumnStore.BalanceProfile == compProfile) ||
			(meta.Options.ColumnSidecars != nil && meta.Options.ColumnSidecars.BalanceProfile == compProfile)
		if !metaHasProfile && compProfile != collections.CompressionBalanceAuto {
			if c.txCompressionProfiles == nil {
				c.txCompressionProfiles = make(map[string]collections.CompressionBalanceProfile)
			}
			c.txCompressionProfiles[stmt.Name] = compProfile
		} else {
			delete(c.txCompressionProfiles, stmt.Name)
		}
	} else if c.txCompressionProfiles != nil {
		delete(c.txCompressionProfiles, stmt.Name)
	}
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execCreateTableAsSelectInTx(ctx context.Context, stmt *CreateTableStmt, params []ParamValue) (driver.Result, error) {
	if stmt.AsSelect.Explain {
		return nil, fmt.Errorf("%w: EXPLAIN is not allowed in CREATE TABLE ... AS SELECT", ErrUnsupportedSQL)
	}
	if _, isView, err := lookupView(ctx, c.connector.mgr, stmt.Name); err != nil {
		return nil, err
	} else if isView {
		return nil, fmt.Errorf("treedb/sql: cannot create table %q: a view with the same name already exists", stmt.Name)
	}
	exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
	if err != nil {
		return nil, err
	}
	if exists {
		if stmt.IfNotExists {
			return driver.RowsAffected(0), nil
		}
		return nil, schemaErr("42P07", "relation %q already exists", stmt.Name)
	}

	var (
		cols      []string
		projTypes []string
		rows      [][]query.Value
	)
	if stmt.WithNoData {
		cols, projTypes, err = inferCTASProjectionSchema(ctx, c.connector.mgr, stmt.AsSelect, params, nil, nil)
		if err != nil {
			return nil, err
		}
	} else {
		var rowsDriver driver.Rows
		if stmt.AsSelect.HasExtended || stmt.AsSelect.From.Name == "" || stmt.AsSelect.Join != nil || len(stmt.AsSelect.ExtraJoins) > 0 || stmt.AsSelect.Unnest != nil ||
			resolvesToVirtualCatalog(ctx, c.connector.mgr, stmt.AsSelect.From.Name) ||
			(stmt.AsSelect.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, stmt.AsSelect.Join.Table)) {
			rowsDriver, err = c.execExtendedSelectInTx(ctx, stmt.AsSelect, params)
		} else {
			col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.AsSelect.From.Name)
			cs, res, sErr := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.AsSelect, params, c.connector.cfg.queryOpts)
			if sErr != nil {
				return nil, sErr
			}
			rowsDriver = newQueryRows(cs, res)
		}
		if err != nil {
			return nil, err
		}
		cols = append([]string(nil), rowsDriver.Columns()...)
		_, rows, err = drainDriverRowsToQueryValues(rowsDriver)
		if err != nil {
			return nil, err
		}
	}
	colDefs, colNames, mixedTypes, err := inferCTASColumns(cols, projTypes, rows, stmt.Name)
	if err != nil {
		return nil, err
	}
	createStmt := *stmt
	createStmt.AsSelect = nil
	createStmt.WithNoData = false
	createStmt.Columns = colDefs
	if !createStmt.HasEngine && mixedTypes {
		createStmt.Engine = "document"
		createStmt.HasEngine = true
	}
	meta, _, err := buildCreateTableMeta(ctx, c.connector.mgr, &createStmt, true)
	if err != nil {
		return nil, err
	}
	if res, noop, err := c.stageCreateTableInTx(ctx, stmt, meta); err != nil || noop {
		return res, err
	}
	colBindings, err := collectCreateTableUserTypes(ctx, c.connector.mgr, stmt)
	if err != nil {
		return nil, err
	}
	if c.txTypeBindings == nil {
		c.txTypeBindings = make(map[string]map[string]string)
	}
	c.txTypeBindings[stmt.Name] = colBindings
	if stmt.Temporary {
		if c.txTempTables == nil {
			c.txTempTables = make(map[string]bool)
		}
		c.txTempTables[stmt.Name] = true
	}
	if stmt.WithNoData || len(rows) == 0 {
		return driver.RowsAffected(0), nil
	}
	insStmt := &InsertStmt{
		Table:   stmt.Name,
		Columns: colNames,
		Rows:    valuesToLiteralExprRows(rows),
	}
	n, err := execInsertInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, insStmt, nil, -1)
	if err != nil {
		_ = c.activeTx.StageDropCollection(stmt.Name)
		delete(c.txTempTables, stmt.Name)
		delete(c.txStagedSerial, stmt.Name)
		if c.txCompressionProfilesTx == c.activeTx {
			delete(c.txCompressionProfiles, stmt.Name)
		}
		return nil, err
	}
	return driver.RowsAffected(n), nil
}

func (c *sqlConn) execDropTableInTx(ctx context.Context, stmt *DropTableStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil DROP TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Name) {
		return nil, fmt.Errorf("treedb/sql: cannot drop reserved collection %q", stmt.Name)
	}
	exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
	if err != nil {
		return nil, err
	}
	if !exists {
		if stmt.IfExists {
			return driver.RowsAffected(0), nil
		}
		if existsLive, lErr := tableExists(c.connector.mgr, stmt.Name); lErr == nil && existsLive {
			return nil, collections.ErrTxnConflict
		}
		return nil, fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Name)
	}
	if err := checkNoIncomingForeignKeysInTx(c.connector.mgr, c.activeTx, stmt.Name, "drop"); err != nil {
		return nil, err
	}
	if partMeta, ok, err := LookupTablePartitionMeta(c.connector.mgr, stmt.Name); err != nil {
		return nil, err
	} else if ok && partMeta != nil {
		return nil, fmt.Errorf("%w: dropping a partitioned table or partition is not supported inside a transaction", ErrTransactionsUnsupported)
	}
	if err := c.activeTx.StageDropCollection(stmt.Name); err != nil {
		if stmt.IfExists && errors.Is(err, collections.ErrCollectionNotFound) {
			return driver.RowsAffected(0), nil
		}
		return nil, err
	}
	delete(c.stagedTemplateJSON, stmt.Name)
	delete(c.txTempTables, stmt.Name)
	delete(c.txStagedSerial, stmt.Name)
	if c.txCompressionProfilesTx == c.activeTx && c.txCompressionProfiles != nil {
		delete(c.txCompressionProfiles, stmt.Name)
	}
	if !c.savepointsRetainStagedCreate(stmt.Name) {
		c.untrackStagedCreate(stmt.Name)
	}
	if c.txTypeBindings == nil {
		c.txTypeBindings = make(map[string]map[string]string)
	}
	c.txTypeBindings[stmt.Name] = nil
	if c.txTypeSnapshots != nil {
		delete(c.txTypeSnapshots, stmt.Name)
	}
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execCreateIndexInTx(ctx context.Context, stmt *CreateIndexStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil CREATE INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot create index on reserved collection %q", stmt.Table)
	}
	if stmt.Concurrently {
		return nil, fmt.Errorf("%w: CREATE INDEX CONCURRENTLY cannot run inside a transaction block", ErrUnsupportedSQL)
	}
	if existsInTx, exErr := c.activeTx.CollectionExistsInTx(stmt.Table); exErr != nil {
		return nil, exErr
	} else if !existsInTx {
		if existsLive, lErr := tableExists(c.connector.mgr, stmt.Table); lErr == nil && existsLive {
			return nil, collections.ErrTxnConflict
		}
		return nil, fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Table)
	}

	releaseBypass, err := c.activeTx.AuthorizeScopedRLSBypassForCollection(ctx, stmt.Table)
	if err != nil {
		return nil, err
	}
	defer releaseBypass()

	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	if stmt.Name != "" {
		if metas, lErr := c.txIndexCatalogMetas(); lErr != nil {
			return nil, lErr
		} else if err := checkIndexNameNotConstraint(stmt, metas); err != nil {
			return nil, err
		}
	}
	if stmt, err = c.withDefaultIndexNameInTx(stmt, meta); err != nil {
		return nil, err
	}
	newMeta, alreadyExists, err := stageCreateIndexOnMeta(meta, stmt)
	if err != nil {
		return nil, err
	}
	if alreadyExists {
		return driver.RowsAffected(0), nil
	}
	// If UNIQUE B-tree index, validate uniqueness against current tx RYOW rows now
	// so duplicate-key errors surface immediately on CREATE UNIQUE INDEX.
	if stmt.Kind == IndexKindBTree && stmt.Unique && len(newMeta.Indexes) > 0 {
		newDef := newMeta.Indexes[len(newMeta.Indexes)-1]
		if err := validateUniqueIndexInTx(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.Table, newMeta, newDef); err != nil {
			return nil, err
		}
	}
	if err := c.activeTx.StageIndexMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	c.activeTx.RetainDDLCommitRLSBypassForCollection(ctx, stmt.Table)
	c.txDDLOps = append(c.txDDLOps, txDDLOp{
		kind:      txDDLOpCreateIndex,
		table:     stmt.Table,
		createIdx: stmt,
	})
	return driver.RowsAffected(0), nil
}

func isStagedTemplateV1Envelope(doc []byte) bool {
	return len(doc) >= 4 && ((doc[0] == 'T' && doc[1] == 'D' && doc[2] == '1' && doc[3] == 'I') ||
		(doc[0] == 'T' && doc[1] == 'D' && doc[2] == '1' && doc[3] == 'H'))
}

func materializeTemplateV1DocJSON(
	doc []byte,
	stagedRawJSON []byte,
	hasStagedRaw bool,
	mat *collections.StoredDocumentJSONMaterializer,
	col *collections.Collection,
	matBuf *[]byte,
) ([]byte, error) {
	if hasStagedRaw && len(stagedRawJSON) > 0 {
		return stagedRawJSON, nil
	}
	if len(doc) == 0 || doc[0] == '{' {
		return doc, nil
	}
	if isStagedTemplateV1Envelope(doc) {
		return collections.MaterializeStagedTemplateV1JSON(doc)
	}
	if mat != nil {
		if matBuf != nil {
			var err error
			*matBuf, err = mat.MaterializeJSONInto((*matBuf)[:0], doc)
			return *matBuf, err
		}
		return mat.MaterializeJSONInto(nil, doc)
	}
	if col != nil {
		m, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = m.Close() }()
		return m.MaterializeJSONInto(nil, doc)
	}
	return doc, nil
}

func validateUniqueIndexInTx(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	meta collections.CollectionMeta,
	def collections.IndexDefinition,
) error {
	col := openCollectionOptionalInTx(mgr, tx, table)
	docFmt := docFormatForTx(col, meta)
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 && col != nil {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte
	seen := make(map[string]struct{})
	indexNames := []string{def.Name}
	_, err := tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var rawJSON []byte
		if docFmt == collections.DocumentFormatTemplateV1 {
			stagedRaw, hasStaged := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID)
			var mErr error
			rawJSON, mErr = materializeTemplateV1DocJSON(rec.Document, stagedRaw, hasStaged, mat, nil, &matBuf)
			if mErr != nil {
				return false, mErr
			}
		}
		perIdxKeys, kErr := collections.ExtractIndexKeysForDocument(meta, indexNames, rec.Document, rawJSON)
		if kErr != nil {
			return false, kErr
		}
		for _, idxKeys := range perIdxKeys {
			for _, k := range idxKeys {
				ks := string(k)
				if _, dup := seen[ks]; dup {
					return false, fmt.Errorf("%w: duplicate key value violates unique index %q", collections.ErrUniqueIndexConflict, def.Name)
				}
				seen[ks] = struct{}{}
			}
		}
		return true, nil
	})
	return err
}

func (c *sqlConn) execDropIndexInTx(ctx context.Context, stmt *DropIndexStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil DROP INDEX statement", ErrSyntax)
	}
	if stmt.Table == "" || len(stmt.ExtraNames) > 0 {
		return c.execDropIndexByNameInTx(ctx, stmt)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot drop index on reserved collection %q", stmt.Table)
	}
	if existsInTx, exErr := c.activeTx.CollectionExistsInTx(stmt.Table); exErr != nil {
		return nil, exErr
	} else if !existsInTx {
		if existsLive, lErr := tableExists(c.connector.mgr, stmt.Table); lErr == nil && existsLive {
			if stmt.IfExists {
				return driver.RowsAffected(0), nil
			}
			return nil, collections.ErrTxnConflict
		}
		if stmt.IfExists {
			return driver.RowsAffected(0), nil
		}
		return nil, fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Table)
	}

	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		if stmt.IfExists && errors.Is(err, collections.ErrCollectionNotFound) {
			return driver.RowsAffected(0), nil
		}
		return nil, err
	}
	newMeta, dropped, err := stageDropIndexOnMeta(meta, stmt)
	if err != nil {
		return nil, err
	}
	if !dropped {
		return driver.RowsAffected(0), nil
	}
	if err := c.activeTx.StageIndexMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	c.activeTx.RetainDDLCommitRLSBypassForCollection(ctx, stmt.Table)
	c.txDDLOps = append(c.txDDLOps, txDDLOp{
		kind:    txDDLOpDropIndex,
		table:   stmt.Table,
		dropIdx: stmt,
	})
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execAlterTableAddColumnInTx(ctx context.Context, stmt *AlterTableAddColumnStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if err := rejectAlterOnPartitionedTable(c.connector.mgr, stmt.Table); err != nil {
		return nil, err
	}
	colDef := stmt.Column
	if colDef.JSONPath != "" {
		return nil, fmt.Errorf("treedb/sql: ALTER TABLE %q ADD COLUMN %q does not support PATH %q", stmt.Table, colDef.Name, colDef.JSONPath)
	}
	if colDef.DefaultExpr != "" {
		return nil, fmt.Errorf("%w: ALTER TABLE ... ADD COLUMN ... DEFAULT is not supported", ErrUnsupportedSQL)
	}
	if colDef.Name == "" || colDef.Name == "_doc" || colDef.Name == "_score" {
		return nil, fmt.Errorf("treedb/sql: invalid or reserved column name %q", colDef.Name)
	}
	if strings.ContainsAny(colDef.Name, ".\\\x00") {
		return nil, fmt.Errorf("treedb/sql: column name %q cannot contain '.', '\\', or NUL characters", colDef.Name)
	}
	mc, colUT, isUserType, err := resolveSQLColumnTypeWithMgr(c.connector.mgr, colDef)
	if err != nil {
		return nil, err
	}
	var colUTFingerprint []byte
	if isUserType && colUT != nil {
		var fpErr error
		colUTFingerprint, fpErr = userTypeDefinitionFingerprint(colUT)
		if fpErr != nil {
			return nil, fpErr
		}
	}
	if colDef.Name == "_id" && (mc.rowType != collections.RowColString || mc.isJSON || mc.isVector) {
		return nil, fmt.Errorf("treedb/sql: declared column %q must have type TEXT (got %s)", colDef.Name, colDef.TypeName)
	}

	if col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table); col != nil && col.RLSEnabled() {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return nil, collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return nil, fmt.Errorf("%w: ALTER TABLE ADD COLUMN on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
	}

	if existsInTx, exErr := c.activeTx.CollectionExistsInTx(stmt.Table); exErr != nil {
		return nil, exErr
	} else if !existsInTx {
		if existsLive, lErr := tableExists(c.connector.mgr, stmt.Table); lErr == nil && existsLive {
			return nil, collections.ErrTxnConflict
		}
		return nil, fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Table)
	}

	releaseBypass, err := c.activeTx.AuthorizeScopedRLSBypassForCollection(ctx, stmt.Table)
	if err != nil {
		return nil, err
	}
	defer releaseBypass()

	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	engine := collections.InferCollectionEngine(meta)
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return nil, fmt.Errorf("%w: ALTER TABLE ADD COLUMN is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}

	// Document collection without strict RowSchema: update DeclaredColumns.
	// Explicitly empty ENGINE = row tables promote to a strict RowSchema on first ADD COLUMN.
	rowSchema := meta.Options.RowSchema
	if rowSchema == nil {
		if isExplicitZeroColumnTable(meta) && engine == collections.EngineRow {
			rowSchema = &collections.RowSchema{}
		} else {
			if documentColumnExistsInMeta(meta, colDef.Name) {
				if stmt.IfNotExists {
					return driver.RowsAffected(0), nil
				}
				return nil, fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
			}
			if colDef.Name == "_id" {
				return nil, fmt.Errorf("treedb/sql: declared column \"_id\" is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)")
			}
			if colDef.PrimaryKey {
				return nil, fmt.Errorf("treedb/sql: ALTER TABLE ADD COLUMN ... PRIMARY KEY on column %q is not supported on ENGINE = document", colDef.Name)
			}
			if isUUIDDeclaredType(colDef.TypeName) {
				return nil, &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UUID column %q is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name),
				}
			}
			if colDef.GeneratedExpr != "" {
				return nil, fmt.Errorf("treedb/sql: GENERATED ALWAYS AS (...) STORED column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			existingDeclared := documentDeclaredAndConstrainedColumns(meta)
			hasDomainDefaultExpr := isUserType && colUT.Kind == UserTypeDomain && effectiveDomainDefaultExpr(colUT) != ""
			var existingBindings map[string]string
			if c.txTypeBindings != nil && c.txTypeBindings[stmt.Table] != nil {
				existingBindings = c.txTypeBindings[stmt.Table]
			} else if isUserType || (meta.Options.DocumentConstraints == nil && (!colDef.Nullable || colDef.AutoIncrement) && len(existingDeclared) > 0) {
				var bErr error
				existingBindings, bErr = loadTableColumnBindingsCtx(ctx, c.connector.mgr, stmt.Table)
				if bErr != nil {
					return nil, bErr
				}
			}
			nextDC, dcErr := appendDocumentConstraintForAlter(meta, existingDeclared, existingBindings, colDef, mc, hasDomainDefaultExpr)
			if dcErr != nil {
				return nil, dcErr
			}
			docNonEmptyChecked := false
			docNonEmpty := false
			checkDocNonEmpty := func() (bool, error) {
				if docNonEmptyChecked {
					return docNonEmpty, nil
				}
				if _, sErr := c.activeTx.Scan(stmt.Table, 1, func(_ collections.DocumentRecord) (bool, error) {
					docNonEmpty = true
					return false, nil
				}); sErr != nil {
					return false, sErr
				}
				docNonEmptyChecked = true
				return docNonEmpty, nil
			}
			var evalRowDefault func() (query.Value, error)
			if hasDomainDefaultExpr {
				evalRowDefault = func() (query.Value, error) {
					dv, dErr := evalDomainDefaultQueryValueAndValidateContext(ctx, colUT, c.connector.mgr)
					if dErr != nil {
						return query.Value{}, dErr
					}
					if !colDef.Nullable && dv.IsNullOrMissing() {
						return query.Value{}, fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
					}
					return dv, nil
				}
			}
			var utPtr *persistedUserType
			if isUserType {
				utPtr = colUT
			}
			if hasDomainDefaultExpr || utPtr != nil || !colDef.Nullable || colDef.AutoIncrement || nextDC != nil || mc.rowType != "" {
				nonEmpty, nErr := checkDocNonEmpty()
				if nErr != nil {
					return nil, nErr
				}
				if nonEmpty {
					if err := c.stageDocumentColumnDefaultBackfillInTx(ctx, stmt.Table, meta, colDef, mc, utPtr, evalRowDefault); err != nil {
						return nil, err
					}
				}
			}
			extended := make([]string, len(existingDeclared)+1)
			copy(extended, existingDeclared)
			extended[len(existingDeclared)] = colDef.Name
			newMeta := meta
			newMeta.Options.DeclaredColumns = &extended
			if colDef.TypeName != "" || mc.rowType != "" {
				newMeta.Options.DeclaredColumnTypes = cloneAndSetDeclaredColumnType(meta.Options.DeclaredColumnTypes, colDef.Name, canonicalDeclaredDocumentColumnSQLType(colDef, mc), colDef.foldName)
			}
			newMeta.Options.DocumentConstraints = nextDC
			if err := c.activeTx.StageAlterMeta(stmt.Table, newMeta); err != nil {
				return nil, err
			}
			c.activeTx.RetainDDLCommitRLSBypassForCollection(ctx, stmt.Table)
			if isUserType {
				if c.txTypeBindings == nil {
					c.txTypeBindings = make(map[string]map[string]string)
				}
				if c.txTypeBindings[stmt.Table] == nil {
					cp := make(map[string]string, len(existingBindings)+1)
					for k, v := range existingBindings {
						cp[k] = v
					}
					c.txTypeBindings[stmt.Table] = cp
				}
				c.txTypeBindings[stmt.Table][colDef.Name] = colUT.Name
				if len(colUTFingerprint) > 0 {
					if c.txTypeSnapshots == nil {
						c.txTypeSnapshots = make(map[string]map[string][]byte)
					}
					if c.txTypeSnapshots[stmt.Table] == nil {
						c.txTypeSnapshots[stmt.Table] = make(map[string][]byte)
					}
					c.txTypeSnapshots[stmt.Table][colDef.Name] = bytes.Clone(colUTFingerprint)
				}
			}
			return driver.RowsAffected(0), nil
		}
	}

	var existingRowBindings map[string]string
	if isUserType && (c.txTypeBindings == nil || c.txTypeBindings[stmt.Table] == nil) {
		var bErr error
		existingRowBindings, bErr = loadTableColumnBindingsCtx(ctx, c.connector.mgr, stmt.Table)
		if bErr != nil {
			return nil, bErr
		}
	}
	if engine == collections.EngineRow && mc.isVector && colDef.VectorDims > 0 {
		return nil, fmt.Errorf("%w: fixed-dimension VECTOR(%d) on column %q is not supported by ENGINE = row", ErrUnsupportedSQL, colDef.VectorDims, colDef.Name)
	}
	for _, existing := range rowSchema.Columns {
		if existing.Name == colDef.Name {
			if stmt.IfNotExists {
				return driver.RowsAffected(0), nil
			}
			return nil, fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
		}
		if colDef.Name == "_id" && existing.PrimaryKey && existing.Name != "_id" {
			return nil, fmt.Errorf("treedb/sql: declared column \"_id\" cannot be combined with separate PRIMARY KEY column %q", existing.Name)
		}
	}

	nonEmpty := false
	if _, err := c.activeTx.Scan(stmt.Table, 1, func(_ collections.DocumentRecord) (bool, error) {
		nonEmpty = true
		return false, nil
	}); err != nil {
		return nil, err
	}
	hasDomainDefaultExpr := colDef.GeneratedExpr == "" && isUserType && colUT.Kind == UserTypeDomain && effectiveDomainDefaultExpr(colUT) != ""
	if !colDef.Nullable && !colDef.AutoIncrement && colDef.GeneratedExpr == "" && nonEmpty && !hasDomainDefaultExpr {
		return nil, fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
	}

	oldCols := rowSchema.Columns
	newCols := make([]collections.RowColumnDef, len(oldCols)+1)
	copy(newCols, oldCols)
	newCols[len(oldCols)] = collections.RowColumnDef{
		Name:             colDef.Name,
		Type:             mc.rowType,
		DeclaredType:     declaredRowColumnType(colDef.TypeName, colDef.declaredType),
		FoldName:         colDef.foldName,
		Nullable:         colDef.Nullable,
		AutoIncrement:    colDef.AutoIncrement,
		ArrayElementType: mc.arrayElemType,

		GeneratedExpr: colDef.GeneratedExpr,
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: rowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     slices.Clone(rowSchema.CheckConstraints),
		ForeignKeys:          slices.Clone(rowSchema.ForeignKeys),
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return nil, err
	}
	if err := validateRowSchemaGeneratedCols(stmt.Table, newSchema); err != nil {
		return nil, err
	}

	newMeta := meta
	newMeta.Options.RowSchema = newSchema
	if meta.Options.DeclaredColumns != nil {
		extended := append(append([]string(nil), (*meta.Options.DeclaredColumns)...), colDef.Name)
		newMeta.Options.DeclaredColumns = &extended
	}

	if nonEmpty && colDef.GeneratedExpr == "" && isUserType && colUT.Kind == UserTypeDomain && !hasDomainDefaultExpr {
		if _, dErr := evalDomainDefaultAndValidateContext(ctx, colUT, newCols[len(oldCols)], c.connector.mgr); dErr != nil {
			return nil, dErr
		}
	}

	// If non-empty and the new column has a computed value (_id, SERIAL, generated, or domain default),
	// materialize the updated rows into the tx write-set so RYOW sees them immediately.
	if nonEmpty && (colDef.Name == "_id" || colDef.AutoIncrement || colDef.GeneratedExpr != "" || hasDomainDefaultExpr) {
		col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
		format := docFormatForTx(col, meta)
		ids, oldRows, err := extractRowSchemaValuesFromTx(ctx, col, c.activeTx, c.stagedTemplateJSON, stmt.Table, meta)
		if err != nil {
			return nil, err
		}
		newRows := make([][]collections.RowValue, len(oldRows))
		var seenCanonicalIDs map[string]struct{}
		if colDef.Name == "_id" && isUUIDDeclaredType(newCols[len(oldCols)].DeclaredType) {
			seenCanonicalIDs = make(map[string]struct{}, len(oldRows))
		}
		for rIdx, oldRow := range oldRows {
			rv := make([]collections.RowValue, len(newCols))
			copy(rv, oldRow)
			if colDef.Name == "_id" {
				idVal := string(ids[rIdx])
				if seenCanonicalIDs != nil {
					norm, ok := query.NormalizeUUID(idVal)
					if !ok {
						return nil, &SQLStateError{
							Code:    sqlStateInvalidTextRepr,
							Message: fmt.Sprintf("invalid input syntax for type uuid: %q", idVal),
						}
					}
					if _, dup := seenCanonicalIDs[norm]; dup {
						return nil, &SQLStateError{
							Code:    "23505",
							Message: fmt.Sprintf("duplicate key value violates unique constraint %q: canonical uuid %q", stmt.Table+"_pkey", norm),
						}
					}
					seenCanonicalIDs[norm] = struct{}{}
					idVal = norm
					ids[rIdx] = []byte(idVal)
				}
				rv[len(oldCols)] = collections.RowString(idVal)
			} else if colDef.AutoIncrement {
				rv[len(oldCols)] = collections.RowInt64(int64(rIdx + 1))
			} else if colDef.GeneratedExpr != "" {
				gv, gErr := evalGeneratedColForBackfill(stmt.Table, newSchema, len(oldCols), rv)
				if gErr != nil {
					return nil, gErr
				}
				if isUserType {
					var vErr error
					gv, vErr = validateGeneratedColUserTypeContext(ctx, colUT, newCols[len(oldCols)], gv)
					if vErr != nil {
						return nil, vErr
					}
				}
				rv[len(oldCols)] = gv
			} else {
				dv, dErr := evalDomainDefaultAndValidateContext(ctx, colUT, newCols[len(oldCols)], c.connector.mgr)
				if dErr != nil {
					return nil, dErr
				}
				if !colDef.Nullable && dv.IsNull {
					return nil, fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
				}
				rv[len(oldCols)] = dv
			}
			newRows[rIdx] = rv
		}
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(newSchema, newRows, format)
		if err != nil {
			return nil, err
		}
		recs := make([]collections.DocumentRecord, len(ids))
		for i := range ids {
			recs[i] = collections.DocumentRecord{ID: ids[i], Document: docs[i]}
		}
		if err := c.activeTx.StageReplaceAllDocuments(stmt.Table, recs); err != nil {
			return nil, err
		}
		if format == collections.DocumentFormatTemplateV1 {
			for i := range ids {
				if len(rawJSONs) > i {
					setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, ids[i], rawJSONs[i])
				}
			}
		}
	}

	if err := c.activeTx.StageAlterMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	c.activeTx.RetainDDLCommitRLSBypassForCollection(ctx, stmt.Table)
	if isUserType {
		if c.txTypeBindings == nil {
			c.txTypeBindings = make(map[string]map[string]string)
		}
		if c.txTypeBindings[stmt.Table] == nil {
			cp := make(map[string]string, len(existingRowBindings)+1)
			for k, v := range existingRowBindings {
				cp[k] = v
			}
			c.txTypeBindings[stmt.Table] = cp
		}
		c.txTypeBindings[stmt.Table][colDef.Name] = colUT.Name
		if len(colUTFingerprint) > 0 {
			if c.txTypeSnapshots == nil {
				c.txTypeSnapshots = make(map[string]map[string][]byte)
			}
			if c.txTypeSnapshots[stmt.Table] == nil {
				c.txTypeSnapshots[stmt.Table] = make(map[string][]byte)
			}
			c.txTypeSnapshots[stmt.Table][colDef.Name] = bytes.Clone(colUTFingerprint)
		}
	}
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execAlterTableInTx(ctx context.Context, stmt *AlterTableStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil || len(stmt.Actions) == 0 {
		return nil, fmt.Errorf("%w: empty ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if isPartitionAlterStmt(stmt) {
		return nil, fmt.Errorf("%w: partitioned table DDL is not supported inside a transaction", ErrTransactionsUnsupported)
	}
	if isCompressionOptionsOnlyAlter(stmt) {
		if _, err := validateAlterCompressionOptions(stmt.Actions); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: ALTER TABLE SET/RESET (compression_profile) is not supported inside a transaction", ErrTransactionsUnsupported)
	}
	if err := rejectAlterOnPartitionedTable(c.connector.mgr, stmt.Table); err != nil {
		return nil, err
	}
	if existsInTx, exErr := c.activeTx.CollectionExistsInTx(stmt.Table); exErr != nil {
		return nil, exErr
	} else if !existsInTx {
		if existsLive, lErr := tableExists(c.connector.mgr, stmt.Table); lErr == nil && existsLive {
			return nil, collections.ErrTxnConflict
		}
		return nil, fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Table)
	}

	releaseBypass, err := c.activeTx.AuthorizeScopedRLSBypassForCollection(ctx, stmt.Table)
	if err != nil {
		return nil, err
	}
	defer releaseBypass()

	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		if errors.Is(err, collections.ErrTxnUnsupportedSchema) {
			if col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table); col != nil {
				cm := col.Meta()
				if cm.Options.RowSchema == nil && collections.InferCollectionEngine(cm) == collections.EngineDocument {
					allDrop := len(stmt.Actions) > 0
					for _, act := range stmt.Actions {
						if act.Kind != AlterActionDropConstraint {
							allDrop = false
							break
						}
					}
					if allDrop {
						return nil, &SQLStateError{
							Code:    "0A000",
							Message: "ALTER TABLE ... DROP CONSTRAINT on ENGINE = document is not supported inside a transaction; execute outside a transaction",
						}
					}
				}
			}
		}
		return nil, err
	}
	engine := collections.InferCollectionEngine(meta)
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return nil, fmt.Errorf("%w: ALTER TABLE is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}
	if meta.Options.RowSchema == nil {
		if engine == collections.EngineDocument {
			for _, act := range stmt.Actions {
				if act.Kind != AlterActionDropConstraint {
					return nil, fmt.Errorf("%w: ALTER TABLE DROP/ALTER COLUMN requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
				}
			}
			return nil, &SQLStateError{
				Code:    "0A000",
				Message: "ALTER TABLE ... DROP CONSTRAINT on ENGINE = document is not supported inside a transaction; execute outside a transaction",
			}
		}
		return nil, fmt.Errorf("%w: ALTER TABLE DROP/ALTER COLUMN requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
	}

	oldCols := meta.Options.RowSchema.Columns
	plan := make([]alterColPlan, len(oldCols))
	for i, col := range oldCols {
		plan[i] = alterColPlan{def: col, src: i, usingIdx: -1}
	}
	newChecks := slices.Clone(meta.Options.RowSchema.CheckConstraints)
	newFKs := slices.Clone(meta.Options.RowSchema.ForeignKeys)
	var addedChecks []collections.RowCheckConstraint
	var addedFKs []collections.RowForeignKeyConstraint
	var usings []Expr
	dropIdx := map[string]bool{}
	typeChangedCols := map[string]bool{}
	for _, act := range stmt.Actions {
		switch act.Kind {
		case AlterActionAddCheck:
			colByName := make(map[string]int, len(plan))
			for pi, p := range plan {
				colByName[p.def.Name] = pi
			}
			cc := act.Check
			expr := cc.Expr
			if expr == nil {
				var err error
				expr, err = parseCheckExprCached(cc.ExprSQL)
				if err != nil {
					return nil, err
				}
			}
			if err := validateCheckExprAST(stmt.Table, colByName, expr); err != nil {
				return nil, err
			}
			usedNames := make(map[string]struct{}, len(newChecks)+len(newFKs))
			for _, existing := range newChecks {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range newFKs {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range meta.Indexes {
				if existing.Constraint && !dropIdx[existing.Name] && existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			cname := cc.Name
			if cname != "" {
				if _, dup := usedNames[cname]; dup {
					return nil, fmt.Errorf("treedb/sql: duplicate constraint name %q on table %q", cname, stmt.Table)
				}
			} else {
				cname = allocateConstraintName(usedNames, fmt.Sprintf("%s_check", stmt.Table))
			}
			rc := collections.RowCheckConstraint{Name: cname, Expr: cc.ExprSQL}
			newChecks = append(newChecks, rc)
			addedChecks = append(addedChecks, rc)
			continue
		case AlterActionAddForeignKey:
			colByName := make(map[string]int, len(plan))
			curCols := make([]collections.RowColumnDef, len(plan))
			for pi, p := range plan {
				colByName[p.def.Name] = pi
				curCols[pi] = p.def
			}
			usedNames := make(map[string]struct{}, len(newChecks)+len(newFKs))
			for _, existing := range newChecks {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range newFKs {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range meta.Indexes {
				if existing.Constraint && !dropIdx[existing.Name] && existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			selfSchema := &collections.RowSchema{Columns: curCols, OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs}
			rfk, err := resolveForeignKeyDef(c.connector.mgr, c.activeTx, stmt.Table, selfSchema, colByName, usedNames, *act.ForeignKey)
			if err != nil {
				return nil, err
			}
			newFKs = append(newFKs, rfk)
			addedFKs = append(addedFKs, rfk)
			continue
		case AlterActionDropConstraint:
			found := dropConstraintAction(act, &newChecks, &newFKs, meta.Indexes, dropIdx)
			if !found && !act.IfExists {
				return nil, fmt.Errorf("treedb/sql: constraint %q of table %q does not exist", act.ConstraintName, stmt.Table)
			}
			continue
		}
		i := alterFindColumn(plan, act.Column)
		if i < 0 {
			if act.Kind == AlterActionDropColumn && act.IfExists {
				continue
			}
			return nil, fmt.Errorf("treedb/sql: column %q of table %q does not exist", act.Column, stmt.Table)
		}
		colPlan := &plan[i]
		switch act.Kind {
		case AlterActionDropColumn:
			if colPlan.def.PrimaryKey || colPlan.def.Name == "_id" {
				return nil, fmt.Errorf("%w: cannot drop primary key column %q", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if err := checkAlterDropColumnGeneratedDeps(stmt.Table, plan, colPlan.def.Name); err != nil {
				return nil, err
			}
			if err := checkColumnNotReferencedByIncomingFKInTx(c.connector.mgr, c.activeTx, stmt.Table, colPlan.def.Name); err != nil {
				return nil, err
			}
			if tix := alterTextIndexOnColumn(meta, colPlan.def.Name); tix != "" {
				return nil, fmt.Errorf("%w: cannot drop column %q used by text index %q", ErrUnsupportedSQL, colPlan.def.Name, tix)
			}
			for _, ix := range alterIndexesOnColumn(meta, colPlan.def.Name) {
				if dropIdx[ix] {
					continue
				}
				if !act.Cascade {
					return nil, fmt.Errorf("treedb/sql: cannot drop column %q because index %q depends on it (use CASCADE)", colPlan.def.Name, ix)
				}
				dropIdx[ix] = true
			}
			plan = append(plan[:i], plan[i+1:]...)
		case AlterActionSetDefault:
			if colPlan.def.GeneratedExpr != "" {
				return nil, errGeneratedAlterDefault(colPlan.def.Name)
			}
			return nil, fmt.Errorf("%w: ALTER COLUMN SET DEFAULT is not supported (column defaults are not persisted)", ErrUnsupportedSQL)
		case AlterActionDropDefault:
			if colPlan.def.GeneratedExpr != "" {
				return nil, errGeneratedAlterDefault(colPlan.def.Name)
			}
			colPlan.def.DefaultExpr = ""
		case AlterActionSetNotNull:
			colPlan.def.Nullable = false
		case AlterActionDropNotNull:
			if colPlan.def.PrimaryKey {
				return nil, fmt.Errorf("treedb/sql: cannot drop NOT NULL on primary key column %q", colPlan.def.Name)
			}
			colPlan.def.Nullable = true
		case AlterActionSetType:
			if err := checkAlterColumnTypeGeneratedDeps(stmt.Table, plan, colPlan.def.Name); err != nil {
				return nil, err
			}
			if colPlan.def.PrimaryKey || colPlan.def.Name == "_id" {
				return nil, fmt.Errorf("%w: cannot change the type of primary key column %q", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if tix := alterTextIndexOnColumn(meta, colPlan.def.Name); tix != "" {
				return nil, fmt.Errorf("%w: cannot change type of column %q used by text index %q", ErrUnsupportedSQL, colPlan.def.Name, tix)
			}
			if colPlan.retyped {
				return nil, fmt.Errorf("%w: column %q type changed more than once in one ALTER TABLE", ErrUnsupportedSQL, colPlan.def.Name)
			}
			for _, ix := range alterIndexesOnColumn(meta, colPlan.def.Name) {
				if !dropIdx[ix] {
					return nil, fmt.Errorf("%w: cannot change type of indexed column %q (drop the index first)", ErrUnsupportedSQL, colPlan.def.Name)
				}
			}
			mc, mErr := mapSQLColumnType(ColumnDef{Name: colPlan.def.Name, TypeName: act.TypeName, VectorDims: act.VectorDims})
			if mErr != nil {
				return nil, mErr
			}
			if mc.isVector || colPlan.def.Type == collections.RowColFloat32Vector {
				return nil, fmt.Errorf("%w: ALTER COLUMN TYPE involving vector columns is not supported", ErrUnsupportedSQL)
			}
			if mc.arrayElemType != "" || colPlan.def.ArrayElementType != "" {
				return nil, fmt.Errorf("%w: ALTER COLUMN TYPE involving array columns is not supported", ErrUnsupportedSQL)
			}
			if colPlan.def.AutoIncrement && mc.rowType != collections.RowColInt64 {
				return nil, fmt.Errorf("%w: SERIAL column %q can only change to an integer type", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if act.Using == nil && mc.rowType != colPlan.def.Type && !alterCanImplicitCast(colPlan.def.Type, mc.rowType) {
				return nil, fmt.Errorf("treedb/sql: column %q cannot be cast to type %s automatically; specify USING", colPlan.def.Name, act.TypeName)
			}
			prevDeclared := colPlan.def.DeclaredType
			colPlan.def.DeclaredType = declaredRowColumnType(act.TypeName, act.declaredType)
			colPlan.def.SQLIntegerBits = 0
			typeChangedCols[colPlan.def.Name] = true
			if mc.rowType != colPlan.def.Type || act.Using != nil || isUUIDDeclaredType(prevDeclared) != isUUIDDeclaredType(colPlan.def.DeclaredType) {
				colPlan.retyped = true
				colPlan.def.Type = mc.rowType
				if act.Using != nil {
					colPlan.usingIdx = len(usings)
					usings = append(usings, act.Using)
				}
			}
		}
	}
	for _, cp := range plan {
		if cp.def.DefaultExpr == "" || !typeChangedCols[cp.def.Name] {
			continue
		}
		if err := validateAlterColumnDefault(ctx, cp.def, c.connector.mgr, nil); err != nil {
			return nil, err
		}
	}
	origTypes := make(map[string]collections.RowColumnType, len(oldCols))
	for _, oc := range oldCols {
		origTypes[oc.Name] = oc.Type
	}
	for _, u := range usings {
		if err := alterValidateUsing(u, stmt.Table, origTypes); err != nil {
			return nil, err
		}
		if exprNeedsExtended(u) || containsAggregate(u) {
			return nil, fmt.Errorf("%w: ALTER COLUMN TYPE USING supports only scalar expressions over the table's columns", ErrUnsupportedSQL)
		}
	}
	if len(plan) == 0 {
		return nil, fmt.Errorf("treedb/sql: cannot drop all columns of table %q", stmt.Table)
	}

	newCols := make([]collections.RowColumnDef, len(plan))
	newColByName := make(map[string]int, len(plan))
	hasRetyped := false
	for i, p := range plan {
		newCols[i] = p.def
		newColByName[p.def.Name] = i
		if p.retyped {
			hasRetyped = true
		}
	}
	for _, cc := range newChecks {
		expr, err := parseCheckExprCached(cc.Expr)
		if err != nil {
			return nil, err
		}
		if err := validateCheckExprAST(stmt.Table, newColByName, expr); err != nil {
			return nil, err
		}
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     newChecks,
		ForeignKeys:          newFKs,
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return nil, err
	}

	// Read current RYOW rows (and evaluate USING expressions if present).
	items := make([]SelectItem, 0, 1+len(oldCols)+len(usings))
	items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{"_id"}}})
	for _, oc := range oldCols {
		items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{oc.Name}}})
	}
	for _, u := range usings {
		items = append(items, SelectItem{Expr: u})
	}
	sel := &SelectStmt{Select: items, From: TableRef{Name: stmt.Table}}
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
	_, res, err := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, nil, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return nil, err
	}
	ids := make([][]byte, len(res.Rows))
	newRows := make([][]collections.RowValue, len(res.Rows))
	changedUUIDCols := map[string]bool{}
	for rIdx, r := range res.Rows {
		ids[rIdx] = []byte(r.Values[0].AsString())
		out := make([]collections.RowValue, len(plan))
		for j, p := range plan {
			v := r.Values[1+p.src]
			var rv collections.RowValue
			var cErr error
			switch {
			case p.usingIdx >= 0:
				rv, cErr = alterStrictRowValue(r.Values[1+len(oldCols)+p.usingIdx], p.def.Type)
			case p.retyped:
				rv, cErr = alterImplicitCast(v, p.def.Type)
			default:
				rv, cErr = queryValueToRowValueForCol(v, p.def)
			}
			if cErr != nil {
				return nil, fmt.Errorf("treedb/sql: column %q: %w", p.def.Name, cErr)
			}
			if p.def.Type == collections.RowColString && isUUIDDeclaredType(p.def.DeclaredType) {
				if !rv.IsNull {
					norm, ok := query.NormalizeUUID(rv.String)
					if !ok {
						return nil, &SQLStateError{
							Code:    sqlStateInvalidTextRepr,
							Message: fmt.Sprintf("invalid input syntax for type uuid: %q", rv.String),
						}
					}
					rv.String = norm
					if typeChangedCols[p.def.Name] && (v.Kind != query.KindString || v.AsString() != rv.String) {
						changedUUIDCols[p.def.Name] = true
					}
				} else if typeChangedCols[p.def.Name] && !v.IsNullOrMissing() {
					changedUUIDCols[p.def.Name] = true
				}
			}
			if rv.IsNull && !p.def.Nullable {
				return nil, fmt.Errorf("treedb/sql: column %q of table %q contains null values", p.def.Name, stmt.Table)
			}
			out[j] = rv
		}
		newRows[rIdx] = out
	}
	if err := rejectAlterUUIDFKValueChange(c.connector.mgr, c.activeTx, stmt.Table, newFKs, changedUUIDCols); err != nil {
		return nil, err
	}

	checksToValidate := addedChecks
	if hasRetyped {
		checksToValidate = newChecks
	}
	if len(checksToValidate) > 0 {
		checkSchema := &collections.RowSchema{Columns: newCols, CheckConstraints: checksToValidate}
		for _, rv := range newRows {
			if err := validateCheckConstraintsOnRowValuesContext(ctx, stmt.Table, checkSchema, rv); err != nil {
				return nil, err
			}
		}
	}
	if len(addedFKs) > 0 {
		// Validate existing rows immediately (even for DEFERRABLE INITIALLY DEFERRED FKs).
		// For self-referencing FKs, validate against newRows directly so column rewrites
		// in the same ALTER TABLE statement are reflected.
		var selfTuples [][]query.Value
		for _, fk := range addedFKs {
			if fk.RefTable == stmt.Table {
				if selfTuples == nil {
					selfTuples = make([][]query.Value, len(newRows))
					for i, rv := range newRows {
						selfTuples[i] = rowValuesToQueryTuple(newSchema, rv)
					}
				}
				for _, tuple := range selfTuples {
					vals, hasNull := extractColsFromTuple(newSchema, tuple, fk.Columns)
					if hasNull {
						continue
					}
					matched := false
					for _, rt := range selfTuples {
						rVals, rNull := extractColsFromTuple(newSchema, rt, fk.RefColumns)
						if !rNull && tuplesMatchOnCols(rVals, vals) {
							matched = true
							break
						}
					}
					if !matched {
						return nil, fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, stmt.Table, fk.RefTable)
					}
				}
				continue
			}
			for _, rv := range newRows {
				tuple := rowValuesToQueryTuple(newSchema, rv)
				vals, hasNull := extractColsFromTuple(newSchema, tuple, fk.Columns)
				if hasNull {
					continue
				}
				exists, err := txParentRowExists(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, fk.RefTable, fk.RefColumns, vals)
				if err != nil {
					return nil, err
				}
				if !exists {
					return nil, fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, stmt.Table, fk.RefTable)
				}
			}
		}
	}

	format := docFormatForTx(col, meta)
	docs, rawJSONs, err := encodeRowSchemaValuesForTx(newSchema, newRows, format)
	if err != nil {
		return nil, err
	}
	recs := make([]collections.DocumentRecord, len(ids))
	for i := range ids {
		recs[i] = collections.DocumentRecord{ID: ids[i], Document: docs[i]}
	}

	newMeta := meta
	newMeta.Options.RowSchema = newSchema
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		declared := make([]string, len(newCols))
		for i, nc := range newCols {
			declared[i] = nc.Name
		}
		newMeta.Options.DeclaredColumns = &declared
	}
	newMeta.Indexes = nil
	for _, ix := range meta.Indexes {
		if !dropIdx[ix.Name] {
			if ix.Constraint && ix.Unique && !ix.Sparse && indexHasNullableColumn(ix, newCols) {
				ix.Sparse = true
			}
			newMeta.Indexes = append(newMeta.Indexes, ix)
		}
	}

	// Load persisted user-type bindings before staging any schema/data rewrite
	// so catalog read failures abort the ALTER cleanly instead of leaving stale
	// bindings behind after commit.
	var (
		updateBindings bool
		nextBindings   map[string]string
	)
	if len(typeChangedCols) > 0 || len(newCols) < len(oldCols) {
		curBindings, staged := c.txTypeBindings[stmt.Table]
		if !staged {
			persisted, bErr := loadTableColumnBindingsCtx(ctx, c.connector.mgr, stmt.Table)
			if bErr != nil {
				return nil, bErr
			}
			if len(persisted) > 0 {
				updateBindings = true
				nextBindings = make(map[string]string, len(persisted))
				for k, v := range persisted {
					nextBindings[k] = v
				}
			}
		} else {
			updateBindings = true
			nextBindings = make(map[string]string, len(curBindings))
			for k, v := range curBindings {
				nextBindings[k] = v
			}
		}
		if updateBindings {
			for colName := range typeChangedCols {
				delete(nextBindings, colName)
			}
			for colName := range nextBindings {
				if _, stillExists := newColByName[colName]; !stillExists {
					delete(nextBindings, colName)
				}
			}
		}
	}

	if err := c.activeTx.StageReplaceAllDocuments(stmt.Table, recs); err != nil {
		return nil, err
	}
	if format == collections.DocumentFormatTemplateV1 {
		delete(c.stagedTemplateJSON, stmt.Table)
		for i := range ids {
			if len(rawJSONs) > i {
				setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, ids[i], rawJSONs[i])
			}
		}
	}
	if err := c.activeTx.StageAlterMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	// Clear obsolete domain/user-type bindings for any retyped or dropped columns
	// so SHOW CREATE (in-tx and post-commit) reflects the new SQL column type.
	if updateBindings {
		if c.txTypeBindings == nil {
			c.txTypeBindings = make(map[string]map[string]string)
		}
		c.txTypeBindings[stmt.Table] = nextBindings
	}
	c.activeTx.RetainDDLCommitRLSBypassForCollection(ctx, stmt.Table)
	return driver.RowsAffected(0), nil
}

// extractRowSchemaValuesFromTx reads all visible rows in table from tx and
// converts them into RowValues conforming to meta.Options.RowSchema.
func extractRowSchemaValuesFromTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	meta collections.CollectionMeta,
) ([][]byte, [][]collections.RowValue, error) {
	schema := meta.Options.RowSchema
	paths := make([]string, len(schema.Columns))
	for i, sc := range schema.Columns {
		paths[i] = escapeRowFieldProjectorPath(sc.Name)
	}
	docFmt := docFormatForTx(col, meta)
	var proj *collections.RowFieldProjector
	if col != nil && len(paths) > 0 {
		var err error
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = proj.Close() }()
	}
	scalars := make([]collections.ProjectedScalar, len(paths))
	tuple := make([]query.Value, len(paths))

	var ids [][]byte
	var rows [][]collections.RowValue
	_, err := tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID); ok {
				if err := extractJSONFieldsForTx(stagedRaw, paths, schema, tuple); err != nil {
					return false, err
				}
			} else if proj != nil {
				if _, err := proj.Extract(rec.Document, scalars); err != nil {
					return false, err
				}
				if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, paths, scalars, tuple); err != nil {
					return false, err
				}
			} else {
				if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, schema, tuple); err != nil {
					return false, err
				}
			}
		} else if proj != nil {
			if _, err := proj.Extract(rec.Document, scalars); err != nil {
				return false, err
			}
			if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, paths, scalars, tuple); err != nil {
				return false, err
			}
		} else {
			if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, schema, tuple); err != nil {
				return false, err
			}
		}
		rvRow := make([]collections.RowValue, len(schema.Columns))
		for ci, sc := range schema.Columns {
			if sc.Name == "_id" && tuple[ci].IsNullOrMissing() {
				rvRow[ci] = collections.RowString(string(rec.ID))
				continue
			}
			rv, cErr := queryValueToRowValueForCol(tuple[ci], sc)
			if cErr != nil {
				return false, cErr
			}
			rvRow[ci] = rv
		}
		ids = append(ids, append([]byte(nil), rec.ID...))
		rows = append(rows, rvRow)
		return true, nil
	})
	if err != nil {
		return nil, nil, err
	}
	return ids, rows, nil
}

// commitActiveTx commits the connection's active transaction, handling both
// pure-DML transactions (fast path) and transactions containing staged DDL.
func (c *sqlConn) commitActiveTx(ctx context.Context, tx *collections.Transaction) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.activeTx == tx && !(c.inAutocommitConstraintTx && c.advAutoXactDepth > 0) {
		defer c.releaseAllXactAdvisoryLocks()
	}
	if err := c.validateDeferredFKChecksInTx(ctx, tx, nil); err != nil {
		stagedRefs := c.detachTxStagedCreateRefs(tx)
		unlockRead := c.detachTxDDLUnlock()
		c.clearActiveTx(tx)
		releaseTxDDLUnlock(unlockRead)
		if c.connector != nil {
			releaseStagedCreateRefs(c.connector.mgr, stagedRefs)
			cleanupRolledBackSerialSequencesWithContext(ctx, c.connector.mgr, tx)
		}
		_ = tx.Abort()
		return err
	}
	ddlOps := c.txDDLOps
	tempTables := c.txTempTables
	stagedCreateRefs := c.detachTxStagedCreateRefs(tx)
	stagedSerial := c.txStagedSerial
	typeBindings := c.txTypeBindings
	typeSnapshots := c.txTypeSnapshots
	var compressionProfiles map[string]collections.CompressionBalanceProfile
	if c.txCompressionProfilesTx == tx {
		compressionProfiles = c.txCompressionProfiles
	}
	c.txCompressionProfilesTx = nil
	c.txCompressionProfiles = nil
	stagedTemplateJSON := c.stagedTemplateJSON
	unlockRead := c.detachTxDDLUnlock()
	sessionUndo := c.detachTxLocalSessionUndo()
	if !tx.HasStagedDDL() && len(ddlOps) == 0 {
		// Keep tx-registered materializers alive across tx.Commit so commit-time
		// READ COMMITTED conflict rebases reuse the cached template-v1 handle
		// instead of opening a new materializer per conflicted row.
		c.clearActiveTxState(tx)
		defer closeTxMaterializers(tx)
		if c.beforeCommitTestHook != nil {
			c.beforeCommitTestHook()
		}
		if c.connector != nil {
			defer releaseStagedCreateRefs(c.connector.mgr, stagedCreateRefs)
		}
		defer releaseTxDDLUnlock(unlockRead)
		if err := ctx.Err(); err != nil {
			c.applySessionUndoSlice(sessionUndo, false)
			_ = tx.Abort()
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			c.applySessionUndoSlice(sessionUndo, false)
			_ = tx.Abort()
			return err
		}
		c.applySessionUndoSlice(sessionUndo, true)
		return nil
	}

	c.clearActiveTx(tx)
	if c.beforeCommitTestHook != nil {
		c.beforeCommitTestHook()
	}

	// Release shared DDL read lock before acquiring exclusive DDL barrier lock
	// so concurrent transactions can never deadlock on lock upgrade.
	releaseTxDDLUnlock(unlockRead)
	err := c.commitActiveTxWithDDL(ctx, tx, ddlOps, tempTables, stagedCreateRefs, stagedSerial, typeBindings, typeSnapshots, compressionProfiles, stagedTemplateJSON)
	c.applySessionUndoSlice(sessionUndo, err == nil || backenddb.CommitPublicationAccepted(err))
	return err
}

func (c *sqlConn) commitActiveTxWithDDL(
	ctx context.Context,
	tx *collections.Transaction,
	ddlOps []txDDLOp,
	tempTables map[string]bool,
	stagedCreateRefs map[string]struct{},
	stagedSerial map[string]map[string]int64,
	typeBindings map[string]map[string]string,
	typeSnapshots map[string]map[string][]byte,
	compressionProfiles map[string]collections.CompressionBalanceProfile,
	stagedTemplateJSON map[string]map[string][]byte,
) (retErr error) {
	mgr := c.connector.mgr
	releasedStagedRefs := false
	releaseStagedRefs := func() {
		if !releasedStagedRefs {
			releasedStagedRefs = true
			releaseStagedCreateRefs(mgr, stagedCreateRefs)
		}
	}
	defer releaseStagedRefs()

	if err := ctx.Err(); err != nil {
		releaseStagedRefs()
		cleanupRolledBackSerialSequencesWithContext(ctx, mgr, tx)
		_ = tx.Abort()
		return err
	}

	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		releaseStagedRefs()
		cleanupRolledBackSerialSequencesWithContext(ctx, mgr, tx)
		_ = tx.Abort()
		return err
	}
	barrierUnlocked := false
	releaseBarrier := func() {
		if !barrierUnlocked {
			barrierUnlocked = true
			unlockBarrier()
		}
	}
	defer releaseBarrier()
	releaseCommitBypass := tx.EnterAuthorizedDDLCommitRLSBypass()
	defer releaseCommitBypass()

	stagedList := tx.StagedDDLCollections()
	releaseNames, err := lockRelationCreates(ctx, mgr, stagedList, ddlOps)
	if err != nil {
		releaseBarrier()
		releaseStagedRefs()
		cleanupRolledBackSerialSequencesWithContext(ctx, mgr, tx)
		_ = tx.Abort()
		return err
	}
	defer releaseNames()

	// Pre-flight validation before mutating CollectionManager:
	// 1. Validate MVCC conflicts on non-DDL touched collections.
	if err := tx.Validate(ctx); err != nil {
		releaseStagedRefs()
		cleanupRolledBackSerialSequencesLocked(mgr, tx)
		_ = tx.Abort()
		return err
	}
	// 2. Verify catalog preconditions for every staged DDL collection.
	for _, st := range stagedList {
		if st.StagedCreated && !st.ExistedInSnap {
			exists, eErr := tableExists(mgr, st.Name)
			if eErr != nil {
				releaseStagedRefs()
				cleanupRolledBackSerialSequencesLocked(mgr, tx)
				_ = tx.Abort()
				return eErr
			}
			if exists && st.Name != reservedViewsCollection {
				releaseStagedRefs()
				cleanupRolledBackSerialSequencesLocked(mgr, tx)
				_ = tx.Abort()
				return schemaErr("42P07", "relation %q already exists", st.Name)
			}
		} else if st.ExistedInSnap {
			var chkErr error
			if st.SchemaAltered && !st.StagedDropped {
				chkErr = tx.CheckCollectionSnapshotFresh(st.Name)
			} else {
				chkErr = tx.CheckCollectionUnchanged(st.Name)
			}
			if chkErr != nil {
				releaseStagedRefs()
				cleanupRolledBackSerialSequencesLocked(mgr, tx)
				_ = tx.Abort()
				return chkErr
			}
		}
	}

	droppedSet := make(map[string]bool)
	earlyPhaseSet := make(map[string]bool)
	for _, st := range stagedList {
		if st.StagedDropped {
			droppedSet[st.Name] = true
			continue
		}
		if st.StagedCreated || (st.SchemaAltered && st.ExistedInSnap) {
			earlyPhaseSet[st.Name] = true
		}
	}

	if err := validateReferencedUserTypesExist(mgr, typeBindings, droppedSet); err != nil {
		releaseStagedRefs()
		cleanupRolledBackSerialSequencesLocked(mgr, tx)
		_ = tx.Abort()
		return err
	}
	if err := validateReferencedUserTypeSnapshotsMatch(mgr, typeBindings, typeSnapshots, droppedSet); err != nil {
		releaseStagedRefs()
		cleanupRolledBackSerialSequencesLocked(mgr, tx)
		_ = tx.Abort()
		return err
	}
	for _, st := range stagedList {
		if st.StagedDropped || (!st.StagedCreated && !st.SchemaAltered) {
			continue
		}
		if err := validateSchemaDefaultUserTypesExist(mgr, defaultUserTypeSchemaFromMeta(st.Meta)); err != nil {
			releaseStagedRefs()
			cleanupRolledBackSerialSequencesLocked(mgr, tx)
			_ = tx.Abort()
			return err
		}
	}

	// 2b. Re-check constraint-backed UNIQUE index names on newly staged CREATE
	// TABLEs (including dropped-and-recreated tables) against the live catalog
	// overlaid with this transaction's final metadata for altered/dropped tables,
	// scoped to each table's schema, before publishing any table.
	stagedCreatedSet := make(map[string]bool)
	stagedOverlaySet := make(map[string]bool)
	hasStagedUniqueConstraint := false
	for _, st := range stagedList {
		if st.StagedCreated {
			stagedCreatedSet[st.Name] = true
			if stMeta, mErr := tx.Meta(st.Name); mErr == nil {
				for _, idx := range stMeta.Indexes {
					if idx.Constraint {
						hasStagedUniqueConstraint = true
					}
				}
			}
		} else if st.SchemaAltered {
			stagedOverlaySet[st.Name] = true
		}
	}
	hasPendingCreateIndex := false
	for _, op := range ddlOps {
		if op.kind == txDDLOpCreateIndex || op.kind == txDDLOpDropIndex {
			stagedOverlaySet[op.table] = true
		}
		if op.kind == txDDLOpCreateIndex && op.createIdx != nil && op.createIdx.Name != "" {
			hasPendingCreateIndex = true
		}
		if op.kind == txDDLOpCreateView && op.table != "" {
			hasPendingCreateIndex = true
		}
	}
	if hasStagedUniqueConstraint || len(stagedCreatedSet) > 0 || hasPendingCreateIndex {
		liveMetas, lErr := mgr.ListCollections()
		if lErr != nil {
			releaseStagedRefs()
			cleanupRolledBackSerialSequencesLocked(mgr, tx)
			_ = tx.Abort()
			return lErr
		}
		liveTakenBySchema := make(map[string]map[string]struct{})
		liveConstraintIdxBySchema := make(map[string]map[string]struct{})
		// Include live views (minus views dropped in this tx) in liveTakenBySchema
		// so a staged CREATE TABLE with synthesized <table>_pkey cannot collide
		// with an existing view of the same name.
		droppedViews := make(map[string]bool)
		createdViews := make(map[string]bool)
		for _, op := range ddlOps {
			switch op.kind {
			case txDDLOpDropView:
				droppedViews[op.table] = true
				delete(createdViews, op.table)
			case txDDLOpCreateView:
				createdViews[op.table] = true
				delete(droppedViews, op.table)
			}
		}
		if vCol, vErr := mgr.OpenCollection(reservedViewsCollection); vErr == nil {
			_, _ = vCol.ScanDocumentIDsFunc(math.MaxInt, func(id []byte) (bool, error) {
				vName := string(id)
				if droppedViews[vName] || createdViews[vName] {
					return true, nil
				}
				sc := relationSchemaQualifier(vName)
				set := liveTakenBySchema[sc]
				if set == nil {
					set = make(map[string]struct{})
					liveTakenBySchema[sc] = set
				}
				set[bareTableQualifier(vName)] = struct{}{}
				return true, nil
			})
		}
		addLive := func(m collections.CollectionMeta) {
			sc := relationSchemaQualifier(m.Name)
			set := liveTakenBySchema[sc]
			if set == nil {
				set = make(map[string]struct{})
				liveTakenBySchema[sc] = set
			}
			addMetaConstraintRelationNames(set, m)
			cset := liveConstraintIdxBySchema[sc]
			if cset == nil {
				cset = make(map[string]struct{})
				liveConstraintIdxBySchema[sc] = cset
			}
			for _, idx := range m.Indexes {
				if idx.Constraint {
					cset[idx.Name] = struct{}{}
				}
			}
			if pkName, ok := metaPrimaryKeyRelationName(m); ok {
				cset[pkName] = struct{}{}
			}
		}
		for _, m := range liveMetas {
			if isReservedInternalCollection(m.Name) || droppedSet[m.Name] || stagedCreatedSet[m.Name] {
				continue
			}
			if stagedOverlaySet[m.Name] {
				if eff, mErr := tx.Meta(m.Name); mErr == nil {
					addLive(eff)
					continue
				}
			}
			addLive(m)
		}
		// Reject staged CREATE TABLE whose own name collides with an existing
		// constraint-backed UNIQUE index or synthesized <table>_pkey, or whose
		// synthesized <table>_pkey collides with any existing table/index/pkey
		// relation name in the same schema.
		for _, st := range stagedList {
			if !st.StagedCreated || st.Name == reservedViewsCollection {
				continue
			}
			sc := relationSchemaQualifier(st.Name)
			bare := bareTableQualifier(st.Name)
			if cset := liveConstraintIdxBySchema[sc]; cset != nil {
				if _, dup := cset[bare]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", bare)
				}
			}
			if stMeta, mErr := tx.Meta(st.Name); mErr == nil {
				if pkName, ok := metaPrimaryKeyRelationName(stMeta); ok {
					if taken := liveTakenBySchema[sc]; taken != nil {
						if _, dup := taken[pkName]; dup {
							releaseStagedRefs()
							cleanupRolledBackSerialSequencesLocked(mgr, tx)
							_ = tx.Abort()
							return schemaErr("42P07", "relation %q already exists", pkName)
						}
					}
				}
			}
		}
		// First reserve staged-created table names, synthesized <table>_pkey
		// names, and ordinary (non-constraint) indexes before checking staged
		// constraint-backed UNIQUE index names against liveTakenBySchema.
		stagedMetas := make(map[string]collections.CollectionMeta)
		for _, st := range stagedList {
			if !st.StagedCreated {
				continue
			}
			stMeta, mErr := tx.Meta(st.Name)
			if mErr != nil {
				releaseStagedRefs()
				cleanupRolledBackSerialSequencesLocked(mgr, tx)
				_ = tx.Abort()
				return mErr
			}
			stagedMetas[st.Name] = stMeta
			sc := relationSchemaQualifier(st.Name)
			taken := liveTakenBySchema[sc]
			if taken == nil {
				taken = make(map[string]struct{})
				liveTakenBySchema[sc] = taken
			}
			bare := bareTableQualifier(stMeta.Name)
			if cset := liveConstraintIdxBySchema[sc]; cset != nil {
				if _, dup := cset[bare]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", bare)
				}
			}
			taken[bare] = struct{}{}
			if pkName, ok := metaPrimaryKeyRelationName(stMeta); ok {
				if _, dup := taken[pkName]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", pkName)
				}
				taken[pkName] = struct{}{}
				cset := liveConstraintIdxBySchema[sc]
				if cset == nil {
					cset = make(map[string]struct{})
					liveConstraintIdxBySchema[sc] = cset
				}
				cset[pkName] = struct{}{}
			}
			for _, idx := range stMeta.Indexes {
				if !idx.Constraint {
					if cset := liveConstraintIdxBySchema[sc]; cset != nil {
						if _, dup := cset[idx.Name]; dup {
							releaseStagedRefs()
							cleanupRolledBackSerialSequencesLocked(mgr, tx)
							_ = tx.Abort()
							return schemaErr("42P07", "relation %q already exists", idx.Name)
						}
					}
					taken[idx.Name] = struct{}{}
				}
			}
			for _, idx := range stMeta.TextIndexes {
				if cset := liveConstraintIdxBySchema[sc]; cset != nil {
					if _, dup := cset[idx.Name]; dup {
						releaseStagedRefs()
						cleanupRolledBackSerialSequencesLocked(mgr, tx)
						_ = tx.Abort()
						return schemaErr("42P07", "relation %q already exists", idx.Name)
					}
				}
				taken[idx.Name] = struct{}{}
			}
			for _, idx := range stMeta.VectorIndexes {
				if cset := liveConstraintIdxBySchema[sc]; cset != nil {
					if _, dup := cset[idx.Name]; dup {
						releaseStagedRefs()
						cleanupRolledBackSerialSequencesLocked(mgr, tx)
						_ = tx.Abort()
						return schemaErr("42P07", "relation %q already exists", idx.Name)
					}
				}
				taken[idx.Name] = struct{}{}
			}
		}
		for _, st := range stagedList {
			if !st.StagedCreated {
				continue
			}
			stMeta := stagedMetas[st.Name]
			sc := relationSchemaQualifier(st.Name)
			taken := liveTakenBySchema[sc]
			for _, idx := range stMeta.Indexes {
				if !idx.Constraint {
					continue
				}
				if _, dup := taken[idx.Name]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", idx.Name)
				}
				taken[idx.Name] = struct{}{}
				cset := liveConstraintIdxBySchema[sc]
				if cset == nil {
					cset = make(map[string]struct{})
					liveConstraintIdxBySchema[sc] = cset
				}
				cset[idx.Name] = struct{}{}
			}
		}
		// Reject final non-constraint indexes on altered/existing tables whose
		// name collides with a constraint-backed UNIQUE index in the same schema.
		// Using final tx.Meta skips indexes created and subsequently dropped
		// within the same transaction.
		for tblName := range stagedOverlaySet {
			if droppedSet[tblName] || stagedCreatedSet[tblName] {
				continue
			}
			effMeta, mErr := tx.Meta(tblName)
			if mErr != nil {
				continue
			}
			sc := relationSchemaQualifier(tblName)
			cset := liveConstraintIdxBySchema[sc]
			if cset == nil {
				continue
			}
			for _, idx := range effMeta.Indexes {
				if idx.Constraint {
					continue
				}
				if _, dup := cset[idx.Name]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", idx.Name)
				}
			}
			for _, idx := range effMeta.TextIndexes {
				if _, dup := cset[idx.Name]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", idx.Name)
				}
			}
			for _, idx := range effMeta.VectorIndexes {
				if _, dup := cset[idx.Name]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", idx.Name)
				}
			}
		}
		for vName := range createdViews {
			sc := relationSchemaQualifier(vName)
			bare := bareTableQualifier(vName)
			if cset := liveConstraintIdxBySchema[sc]; cset != nil {
				if _, dup := cset[bare]; dup {
					releaseStagedRefs()
					cleanupRolledBackSerialSequencesLocked(mgr, tx)
					_ = tx.Abort()
					return schemaErr("42P07", "relation %q already exists", bare)
				}
			}
		}
	}

	// 3. Re-validate pending UNIQUE B-tree indexes on existing non-dropped,
	// non-early-phase tables against final RYOW state before Phase 1/4 so
	// duplicates inserted after CREATE UNIQUE INDEX cannot commit partially.
	validatedUnique := make(map[string]bool)
	for _, op := range ddlOps {
		if op.kind != txDDLOpCreateIndex || op.createIdx == nil || op.createIdx.Kind != IndexKindBTree || !op.createIdx.Unique {
			continue
		}
		if droppedSet[op.table] || earlyPhaseSet[op.table] {
			continue
		}
		meta, mErr := tx.Meta(op.table)
		if mErr != nil {
			releaseStagedRefs()
			cleanupRolledBackSerialSequencesLocked(mgr, tx)
			_ = tx.Abort()
			return mErr
		}
		for _, def := range meta.Indexes {
			if def.Name != op.createIdx.Name || !def.Unique {
				continue
			}
			key := op.table + "\x00" + def.Name
			if validatedUnique[key] {
				break
			}
			if vErr := validateUniqueIndexInTx(ctx, mgr, tx, stagedTemplateJSON, op.table, meta, def); vErr != nil {
				releaseStagedRefs()
				cleanupRolledBackSerialSequencesLocked(mgr, tx)
				_ = tx.Abort()
				return vErr
			}
			validatedUnique[key] = true
			break
		}
	}

	var undoFns []func() error
	var cleanupBackups []struct {
		name        string
		incarnation uint64
		lease       *collections.PrivateStagingLease
		hasPolicy   bool
	}
	var newTempOwners []struct {
		name  string
		token uint64
	}
	runUndo := func() error {
		releaseStagedRefs()
		var undoErr error
		for i := len(undoFns) - 1; i >= 0; i-- {
			if err := undoFns[i](); err != nil {
				undoErr = errors.Join(undoErr, err)
			}
		}
		for _, st := range stagedList {
			if st.StagedCreated && !st.ExistedInSnap {
				resetAbortedTableSequenceLocked(mgr, st.Name)
			}
		}
		_ = tx.Abort()
		return undoErr
	}

	// Track tables whose final schema+indexes were already published in Phases 1-3
	// so Phase 5 skips redundant index DDL on them.
	publishedInEarlyPhase := make(map[string]bool, len(stagedList))

	// Phase 1: Create newly created tables (not previously in snapshot) and bind
	// them to tx so Phase 4 (tx.Commit) atomically populates their staged rows.
	for _, st := range stagedList {
		if !st.StagedCreated || st.ExistedInSnap {
			continue
		}
		_, existed, cErr := createTableCollectionWithStatus(mgr, st.Meta)
		if cErr != nil {
			return errors.Join(cErr, runUndo())
		}
		if existed && st.Name != reservedViewsCollection {
			return errors.Join(schemaErr("42P07", "relation %q already exists", st.Name), runUndo())
		}
		tblName := st.Name
		// A second transaction can adopt this shared container immediately.
		// Rollback discards only our staged view rows, never another writer's.
		if tblName != reservedViewsCollection {
			undoFns = append(undoFns, func() error {
				_, _ = mgr.DropCollection(tblName)
				return nil
			})
		}
		if tempTables[tblName] {
			token := nextTempOwnerSeq.Add(1)
			key := makeTableLockKey(mgr, tblName)
			tempTableOwnerMu.Lock()
			tempTableOwners[key] = token
			tempTableOwnerMu.Unlock()
			newTempOwners = append(newTempOwners, struct {
				name  string
				token uint64
			}{name: tblName, token: token})
			undoFns = append(undoFns, func() error {
				tempTableOwnerMu.Lock()
				if tempTableOwners[key] == token {
					delete(tempTableOwners, key)
				}
				tempTableOwnerMu.Unlock()
				return nil
			})
		}
		if bErr := tx.BindCreatedCollection(tblName); bErr != nil {
			return errors.Join(bErr, runUndo())
		}
		publishedInEarlyPhase[tblName] = true
	}

	// Stage _treedb_sql_compression_profiles sidecar puts/deletes inside tx
	// BEFORE Phase 2/3 so that when DDL swaps run, sidecar updates are swept
	// into the SAME atomic SwapCollectionsIfTxFresh publication instead of
	// straddling two commits.
	profilePuts := make(map[string]collections.CompressionBalanceProfile)
	var profileDeletes []string
	for _, st := range stagedList {
		if isReservedInternalCollection(st.Name) {
			continue
		}
		if st.StagedDropped {
			// Delete DROP-only sidecar profiles in Phase 6 after DropCollection
			// succeeds under the DDL barrier (not Phase 4, before commit finishes).
			continue
		}
		if st.StagedCreated {
			recorded := false
			if prof, ok := compressionProfiles[st.Name]; ok && prof != collections.CompressionBalanceAuto {
				metaHasProfile := (st.Meta.Options.ColumnStore != nil && st.Meta.Options.ColumnStore.BalanceProfile == prof) ||
					(st.Meta.Options.ColumnSidecars != nil && st.Meta.Options.ColumnSidecars.BalanceProfile == prof)
				if !metaHasProfile {
					profilePuts[st.Name] = prof
					recorded = true
				}
			}
			if !recorded && st.ExistedInSnap {
				profileDeletes = append(profileDeletes, st.Name)
			}
		}
	}
	var deferredProfilePuts map[string]collections.CompressionBalanceProfile
	var deferredProfileDeletes []string
	if len(profilePuts) > 0 || len(profileDeletes) > 0 {
		unlockProf, profLockErr := acquireTableWriteLock(ctx, mgr, reservedCompressionProfilesCollection)
		if profLockErr != nil {
			return errors.Join(profLockErr, runUndo())
		}
		profExists, profExistsErr := tableExists(mgr, reservedCompressionProfilesCollection)
		if profExistsErr != nil {
			unlockProf()
			return errors.Join(profExistsErr, runUndo())
		}
		stagedInTx := false
		if !profExists {
			if len(profilePuts) > 0 {
				profMeta := collections.CollectionMeta{
					Name:    reservedCompressionProfilesCollection,
					Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
				}
				if sErr := tx.StageCreateCollection(profMeta); sErr != nil {
					unlockProf()
					return errors.Join(sErr, runUndo())
				}
				if _, _, cErr := mgr.CreateCollectionWithStatus(profMeta); cErr != nil {
					unlockProf()
					return errors.Join(cErr, runUndo())
				}
				if bErr := tx.BindCreatedCollection(reservedCompressionProfilesCollection); bErr != nil {
					unlockProf()
					return errors.Join(bErr, runUndo())
				}
				stagedInTx = true
			}
		} else if txExists, teErr := tx.CollectionExistsInTx(reservedCompressionProfilesCollection); teErr != nil {
			unlockProf()
			return errors.Join(teErr, runUndo())
		} else if txExists {
			stagedInTx = true
		} else {
			// Rare race: another transaction created _treedb_sql_compression_profiles
			// after tx opened its snapshot, so tx cannot write to it directly.
			deferredProfilePuts = profilePuts
			deferredProfileDeletes = profileDeletes
		}
		if stagedInTx {
			putNames := make([]string, 0, len(profilePuts))
			for name := range profilePuts {
				putNames = append(putNames, name)
			}
			slices.Sort(putNames)
			var insertIDs, insertDocs [][]byte
			for _, name := range putNames {
				prof := profilePuts[name]
				id := []byte(name)
				payload, mErr := json.Marshal(tableCompressionProfileRecord{
					Table:   name,
					Profile: prof.String(),
				})
				if mErr != nil {
					unlockProf()
					return errors.Join(mErr, runUndo())
				}
				existing, gErr := tx.Get(reservedCompressionProfilesCollection, id)
				if gErr != nil {
					unlockProf()
					return errors.Join(gErr, runUndo())
				}
				if len(existing) > 0 {
					matched, rErr := tx.Replace(reservedCompressionProfilesCollection, id, payload)
					if rErr != nil {
						unlockProf()
						return errors.Join(rErr, runUndo())
					}
					if matched {
						continue
					}
				}
				insertIDs = append(insertIDs, id)
				insertDocs = append(insertDocs, payload)
			}
			if len(insertIDs) > 0 {
				if iErr := tx.InsertBatch(reservedCompressionProfilesCollection, insertIDs, insertDocs); iErr != nil {
					unlockProf()
					return errors.Join(iErr, runUndo())
				}
			}
			slices.Sort(profileDeletes)
			for _, name := range slices.Compact(profileDeletes) {
				id := []byte(name)
				existing, gErr := tx.Get(reservedCompressionProfilesCollection, id)
				if gErr != nil {
					unlockProf()
					return errors.Join(gErr, runUndo())
				}
				if len(existing) > 0 {
					if _, dErr := tx.Delete(reservedCompressionProfilesCollection, id); dErr != nil {
						unlockProf()
						return errors.Join(dErr, runUndo())
					}
				}
			}
		}
		unlockProf()
	}

	// Phase 2 & 3+4: Stage replacements privately ONLY for dropped-and-recreated
	// tables (StagedCreated && ExistedInSnap) and schema-altered existing tables
	// (SchemaAltered && ExistedInSnap && !StagedDropped). All DML-only tables
	// (including newly created tables, RLS-protected tables, row-schema tables,
	// and non-swappable tables) stay on the normal MVCC write path and are
	// published atomically alongside the DDL swaps inside ONE storage commit and
	// ONE CommandWAL frame via tx.CommitWithCollectionSwaps.
	var stagedSwaps []stagedTxTableSwap
	cleanupStagedTemps := func() error {
		var dropErr error
		for i := range stagedSwaps {
			s := &stagedSwaps[i]
			if s.tempLease != nil {
				if _, err := s.tempLease.Drop(); err != nil {
					s.tempLease.Release()
					if !errors.Is(err, collections.ErrTxnConflict) {
						dropErr = errors.Join(dropErr, err)
					}
				}
			} else if s.tempName != "" && s.tempIncarnation != 0 {
				if _, err := mgr.DropCollectionIfIncarnation(s.tempName, s.tempIncarnation); err != nil {
					dropErr = errors.Join(dropErr, err)
				}
			}
		}
		return dropErr
	}
	for _, st := range stagedList {
		if st.StagedDropped {
			continue
		}
		isRecreate := st.StagedCreated && st.ExistedInSnap
		isSchemaAlter := st.SchemaAltered && st.ExistedInSnap && !st.StagedCreated
		if !isRecreate && !isSchemaAlter {
			continue
		}
		tblName := st.Name
		var origCol *collections.Collection
		var policy collections.RLSPolicy
		if !isRecreate {
			origCol = openCollectionOptionalInTx(mgr, tx, tblName)
			if origCol != nil {
				policy = origCol.RLSPolicy()
			}
		}
		tempName, tempInc, tempFresh, tempLease, stageErr := stageTxTableReplacement(ctx, mgr, tx, stagedTemplateJSON, origCol, tblName, st.Meta, policy)
		if stageErr != nil {
			cleanErr := cleanupStagedTemps()
			return errors.Join(stageErr, cleanErr, runUndo())
		}
		backupName := fmt.Sprintf("__treedb_sql_alter_bak_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		stagedSwaps = append(stagedSwaps, stagedTxTableSwap{
			table:                tblName,
			tempName:             tempName,
			tempIncarnation:      tempInc,
			tempFreshness:        tempFresh,
			tempLease:            tempLease,
			backupName:           backupName,
			policy:               policy,
			requireSnapshotFresh: isSchemaAlter,
		})
	}
	atomicSwappedTypeBindings := make(map[string]bool)
	finalizePossiblyPublishedMeta := func(includeBindings bool) error {
		for _, nt := range newTempOwners {
			c.trackTempTable(nt.name, nt.token)
		}
		if !includeBindings {
			return nil
		}
		var metaErr error
		for tbl, cols := range typeBindings {
			if droppedSet[tbl] || atomicSwappedTypeBindings[tbl] {
				continue
			}
			if err := persistTableColumnBindingsMap(ctx, mgr, tbl, cols); err != nil {
				metaErr = errors.Join(metaErr, err)
			}
		}
		for _, st := range stagedList {
			if st.StagedDropped || (!st.StagedCreated && !st.SchemaAltered) {
				continue
			}
			if err := recordTableDefaultUserTypes(ctx, mgr, st.Name, defaultUserTypeSchemaFromMeta(st.Meta)); err != nil {
				metaErr = errors.Join(metaErr, err)
			}
		}
		for tbl, prof := range deferredProfilePuts {
			if err := recordTableCompressionProfile(ctx, mgr, tbl, prof); err != nil {
				metaErr = errors.Join(metaErr, err)
			}
		}
		return metaErr
	}
	var phase4FinalizationErr error
	if len(stagedSwaps) > 0 {
		swapSpecs := make([]collections.CollectionSwapSpec, len(stagedSwaps))
		for i := range stagedSwaps {
			runStageAndSwapBeforeBackupRenameHook(stagedSwaps[i].table)
			freshCopy := stagedSwaps[i].tempFreshness
			swapSpecs[i] = collections.CollectionSwapSpec{
				Target:                         stagedSwaps[i].table,
				Replacement:                    stagedSwaps[i].tempName,
				Backup:                         stagedSwaps[i].backupName,
				AllowTargetIdentityOnly:        !stagedSwaps[i].requireSnapshotFresh,
				TargetWritesIncorporated:       true,
				ExpectedReplacementIncarnation: stagedSwaps[i].tempIncarnation,
				ExpectedReplacementFreshness:   &freshCopy,
				ReplacementLease:               stagedSwaps[i].tempLease,
				FenceBackupPrivateStaging:      true,
				PreserveTargetRLSOnBackup:      true,
				ClearReplacementRLSIncarnation: stagedSwaps[i].tempIncarnation,
			}
		}
		swappedTargetNames := make(map[string]bool, len(stagedSwaps))
		for _, s := range stagedSwaps {
			swappedTargetNames[s.table] = true
		}
		// Stage domain/user-type column bindings for swapped tables directly into
		// tx BEFORE computing hasOtherCommittedWork so they publish atomically in
		// the same storage transaction as the collection swaps, staging failures
		// abort before publication, and ambiguous publication errors cannot
		// selectively reverse only the catalog swaps while leaving published
		// domain bindings intact.
		stagedTypeBindingMutation := false
		for tbl, cols := range typeBindings {
			if droppedSet[tbl] || !swappedTargetNames[tbl] {
				continue
			}
			key := []byte("col:" + tbl)
			if len(cols) == 0 {
				deleted, dErr := tx.Delete(reservedTypesCollection, key)
				if dErr != nil {
					if errors.Is(dErr, collections.ErrCollectionNotFound) {
						// Confirmed absent type catalog -> successful no-op.
						atomicSwappedTypeBindings[tbl] = true
						continue
					}
					return errors.Join(dErr, cleanupStagedTemps(), runUndo())
				}
				if deleted {
					stagedTypeBindingMutation = true
				}
				atomicSwappedTypeBindings[tbl] = true
				continue
			}
			payload, mErr := json.Marshal(persistedTableTypeBindings{Table: tbl, Columns: cols})
			if mErr != nil {
				return errors.Join(mErr, cleanupStagedTemps(), runUndo())
			}
			replaced, rErr := tx.Replace(reservedTypesCollection, key, payload)
			if rErr != nil {
				return errors.Join(rErr, cleanupStagedTemps(), runUndo())
			}
			if !replaced {
				if _, iErr := tx.Insert(reservedTypesCollection, key, payload); iErr != nil {
					return errors.Join(iErr, cleanupStagedTemps(), runUndo())
				}
			}
			stagedTypeBindingMutation = true
			atomicSwappedTypeBindings[tbl] = true
		}
		// Track whether this combined commit also includes co-committed DML on
		// other collections (including staged domain/type bindings) or newly
		// created tables in Phase 1. If a combined commit returns a
		// published/ambiguous error without CommitPublicationAccepted, we must
		// NOT reverse only the catalog swaps or drop newly created tables (which
		// would leave other tables' DML or domain metadata half-committed).
		hasOtherCommittedWork := len(undoFns) > 0 || stagedTypeBindingMutation
		if !hasOtherCommittedWork {
			for _, tblName := range tx.PendingWriteCollections() {
				if !droppedSet[tblName] && !swappedTargetNames[tblName] {
					hasOtherCommittedWork = true
					break
				}
			}
		}
		swapRes, swapErr := tx.CommitWithCollectionSwaps(ctx, swapSpecs)
		if swapErr == nil {
			if hookRes, hookErr, fired := runSwapCollectionsAfterPublishErrHook(swapSpecs); fired && hookErr != nil {
				hookRes.Installed = swapRes.Installed
				swapRes = hookRes
				swapErr = hookErr
			}
		}
		if stagedTypeBindingMutation && (swapErr == nil || swapRes.Published || swapRes.Ambiguous || backenddb.CommitPublicationAccepted(swapErr) || errors.Is(swapErr, collections.ErrCommitAmbiguous)) {
			// Invalidate cached type-catalog bindings immediately upon publication
			// or ambiguous outcome so no early return in post-commit steps can
			// leave stale cached bindings visible.
			invalidateTypesCatalogCache()
		}
		if swapErr != nil {
			if backenddb.CommitPublicationAccepted(swapErr) || (hasOtherCommittedWork && swapRes.Published) {
				// Storage publication is confirmed: preserve committed DDL/DML
				// and run the full post-commit finalization (incarnation-guarded
				// backup cleanup, staged SERIAL merges, temp-table ownership,
				// and sidecar persistence) while surfacing the original error.
				phase4FinalizationErr = swapErr
			} else if hasOtherCommittedWork && (swapRes.Ambiguous || errors.Is(swapErr, collections.ErrCommitAmbiguous)) {
				// Combined swap + DML/CREATE commit outcome is still ambiguous:
				// preserve potentially published work without running
				// destructive undo and without persisting unconfirmed sidecars.
				// If catalog inspection confirms the swap did not publish,
				// restore temporary backup-name RLS policies by token before
				// releasing staging leases; otherwise keep backup RLS intact
				// while relinquishing in-memory staging leases so guarded
				// startup reclamation is not blocked while leaving
				// PrivateStaging intact.
				_, _ = mgr.ReconcileAmbiguousSwapNoInstall(swapRes.Installed)
				for _, s := range stagedSwaps {
					if s.tempLease != nil {
						s.tempLease.Release()
					}
				}
				for _, inst := range swapRes.Installed {
					if l := inst.BackupLease(); l != nil {
						l.Release()
					}
				}
				return errors.Join(swapErr, finalizePossiblyPublishedMeta(false))
			} else {
				var recErr error
				ambiguousSwap := swapRes.Published || swapRes.Ambiguous || errors.Is(swapErr, collections.ErrCommitAmbiguous)
				if ambiguousSwap {
					recErr = reconcileAbortedTxSwaps(mgr, stagedSwaps, swapRes.Installed, swapRes.Published)
				}
				var cleanErr error
				// Only drop staged replacements when publication never happened
				// or reverse-swap reconciliation succeeded cleanly; leave
				// unresolved replacements fenced for reconciliation while
				// releasing in-memory staging leases so guarded reclamation is
				// not blocked.
				if !ambiguousSwap || recErr == nil {
					cleanErr = cleanupStagedTemps()
				} else {
					for _, s := range stagedSwaps {
						if s.tempLease != nil {
							s.tempLease.Release()
						}
					}
					for _, inst := range swapRes.Installed {
						if l := inst.BackupLease(); l != nil {
							l.Release()
						}
					}
				}
				undoErr := runUndo()
				if errors.Is(swapErr, collections.ErrRenameCollectionUnsupported) {
					return errors.Join(fmt.Errorf("%w: %v", ErrUnsupportedSQL, swapErr), recErr, cleanErr, undoErr)
				}
				return errors.Join(swapErr, recErr, cleanErr, undoErr)
			}
		}
		for i, s := range stagedSwaps {
			var bakInc uint64
			var bakLease *collections.PrivateStagingLease
			if i < len(swapRes.Installed) {
				bakInc = swapRes.Installed[i].BackupIncarnation()
				bakLease = swapRes.Installed[i].BackupLease()
			}
			cleanupBackups = append(cleanupBackups, struct {
				name        string
				incarnation uint64
				lease       *collections.PrivateStagingLease
				hasPolicy   bool
			}{name: s.backupName, incarnation: bakInc, lease: bakLease})
			publishedInEarlyPhase[s.table] = true
		}
	} else {
		// Phase 4 (no catalog swaps): Commit all staged DML writes via standard
		// MVCC tx.Commit.
		phase4Err, phase4HookFired := runPhase4CommitHook(ctx, tx)
		if !phase4HookFired {
			phase4Err = tx.Commit(ctx)
		}
		if phase4Err != nil {
			if backenddb.CommitPublicationAccepted(phase4Err) {
				// Storage publication already succeeded; preserve committed DDL/DML
				// and continue post-commit cleanup rather than running destructive
				// undo, while still surfacing the post-publication durability error.
				phase4FinalizationErr = phase4Err
			} else if errors.Is(phase4Err, collections.ErrCommitAmbiguous) {
				// Commit outcome is ambiguous after submission; register
				// Phase-1 temp-table ownership and do not run destructive undo
				// against potentially published DDL/DML state.
				return errors.Join(phase4Err, finalizePossiblyPublishedMeta(false))
			} else {
				return errors.Join(phase4Err, runUndo())
			}
		}
	}

	// Phase 4 succeeded (or publication was accepted): always clean up backup
	// collections safely by incarnation and register committed temp table
	// ownership even if sequence persistence or Phase 5/6 fails.
	defer func() {
		for _, bak := range cleanupBackups {
			// Owned fenced backup leases drop atomically by incarnation (clearing
			// backup RLS under namespace locks) and release the fence only once
			// deletion is confirmed.
			var dropErr error
			if bak.lease != nil {
				_, dropErr = bak.lease.Drop()
				if dropErr != nil {
					// Hand off the persisted PrivateStaging backup incarnation to
					// the abandoned-staging reclaimer so retries (e.g. on another
					// manager open) can drop it with full incarnation and privacy
					// checks instead of leaving an unreachable live reservation.
					bak.lease.Release()
				}
			} else {
				_, dropErr = mgr.DropCollectionIfIncarnation(bak.name, bak.incarnation)
			}
			if dropErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("sql: cleanup backup %q: %w", bak.name, dropErr))
			}
		}
		for _, nt := range newTempOwners {
			c.trackTempTable(nt.name, nt.token)
		}
		if phase4FinalizationErr != nil {
			retErr = errors.Join(retErr, phase4FinalizationErr)
		}
	}()

	// Merge tx-local SERIAL sequence advances for successfully published staged
	// tables while table write locks and the exclusive DDL barrier are still held.
	var mergeSeqErr error
	for _, st := range stagedList {
		if !st.StagedCreated || st.StagedDropped {
			continue
		}
		if st.ExistedInSnap {
			resetTableSerialSequences(mgr, st.Name)
		}
		if cols := stagedSerial[st.Name]; len(cols) > 0 {
			if err := mergeStagedSerialValues(mgr, st.Name, cols); err != nil && mergeSeqErr == nil {
				mergeSeqErr = err
			}
		}
	}

	// Index DDL acquires its own table locks.
	releaseNames()
	if mergeSeqErr != nil {
		return mergeSeqErr
	}

	// Phase 5: Apply index-only DDL ops on existing non-altered, non-dropped tables.
	// Because Phase 4 already committed all staged DML, CreateIndex backfills
	// both pre-existing and newly inserted rows.
	for _, op := range ddlOps {
		if droppedSet[op.table] || publishedInEarlyPhase[op.table] {
			continue
		}
		switch op.kind {
		case txDDLOpCreateIndex:
			if err := execCreateIndexWithBarrierAndCheck(ctx, mgr, op.createIdx, false, false); err != nil {
				return err
			}
		case txDDLOpDropIndex:
			if err := execDropIndexWithBarrier(ctx, mgr, op.dropIdx, false); err != nil {
				return err
			}
		}
	}

	// Phase 6: Drop tables staged for deletion.
	for _, st := range stagedList {
		if !st.StagedDropped || !st.ExistedInSnap {
			continue
		}
		dropped, dErr := mgr.DropCollection(st.Name)
		if dErr != nil {
			return dErr
		}
		if dropped {
			resetTableSerialSequences(mgr, st.Name)
			_ = deleteTableColumnUserTypes(ctx, mgr, st.Name)
			_ = deleteTableCompressionProfile(ctx, mgr, st.Name)
			tempTableOwnerMu.Lock()
			delete(tempTableOwners, makeTableLockKey(mgr, st.Name))
			tempTableOwnerMu.Unlock()
		}
		c.untrackTempTable(st.Name)
	}

	for tbl, cols := range typeBindings {
		if atomicSwappedTypeBindings[tbl] {
			continue
		}
		if droppedSet[tbl] || len(cols) == 0 {
			_ = deleteTableColumnUserTypes(ctx, mgr, tbl)
			continue
		}
		if err := persistTableColumnBindingsMap(ctx, mgr, tbl, cols); err != nil {
			return err
		}
	}
	for _, st := range stagedList {
		if st.StagedDropped || (!st.StagedCreated && !st.SchemaAltered) {
			continue
		}
		if err := recordTableDefaultUserTypes(ctx, mgr, st.Name, defaultUserTypeSchemaFromMeta(st.Meta)); err != nil {
			return err
		}
	}
	for tbl, prof := range deferredProfilePuts {
		if err := recordTableCompressionProfile(ctx, mgr, tbl, prof); err != nil {
			return err
		}
	}
	for _, tbl := range deferredProfileDeletes {
		if err := deleteTableCompressionProfile(ctx, mgr, tbl); err != nil {
			return err
		}
	}

	return nil
}

func cloneCompressionProfiles(src map[string]collections.CompressionBalanceProfile) map[string]collections.CompressionBalanceProfile {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]collections.CompressionBalanceProfile, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

var stageAndSwapBeforeBackupRenameHook struct {
	mu sync.RWMutex
	fn func(table string)
}

func runStageAndSwapBeforeBackupRenameHook(table string) {
	stageAndSwapBeforeBackupRenameHook.mu.RLock()
	fn := stageAndSwapBeforeBackupRenameHook.fn
	stageAndSwapBeforeBackupRenameHook.mu.RUnlock()
	if fn != nil {
		fn(table)
	}
}

var swapCollectionsAfterPublishErrHook struct {
	mu sync.RWMutex
	fn func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error)
}

func runSwapCollectionsAfterPublishErrHook(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error, bool) {
	swapCollectionsAfterPublishErrHook.mu.RLock()
	fn := swapCollectionsAfterPublishErrHook.fn
	swapCollectionsAfterPublishErrHook.mu.RUnlock()
	if fn == nil {
		return collections.SwapCollectionsResult{}, nil, false
	}
	res, err := fn(swaps)
	return res, err, true
}

var phase4CommitHook struct {
	mu sync.RWMutex
	fn func(ctx context.Context, tx *collections.Transaction) error
}

func runPhase4CommitHook(ctx context.Context, tx *collections.Transaction) (error, bool) {
	phase4CommitHook.mu.RLock()
	fn := phase4CommitHook.fn
	phase4CommitHook.mu.RUnlock()
	if fn == nil {
		return nil, false
	}
	return fn(ctx, tx), true
}

type stagedTxTableSwap struct {
	table                string
	tempName             string
	tempIncarnation      uint64
	tempFreshness        collections.CollectionFreshnessToken
	tempLease            *collections.PrivateStagingLease
	backupName           string
	policy               collections.RLSPolicy
	requireSnapshotFresh bool
}

func reconcileAbortedTxSwaps(mgr *collections.CollectionManager, swaps []stagedTxTableSwap, installed []collections.CollectionSwapInstalledState, forwardPublished bool) error {
	if mgr == nil || len(swaps) == 0 {
		return nil
	}
	rbRes, err := mgr.RollbackSwappedCollections(installed, forwardPublished)
	if err != nil {
		if rbRes.Published {
			// The reverse swap became logically visible (and cleared the
			// consumed backup RLS policy under the swap namespace lock) even
			// though post-publish durability returned an error.
			return fmt.Errorf("sql: rollback of published DDL swap published with durability error: %w", err)
		}
		// Preserve backups (still protected under their original RLS policies)
		// and never fall back to unconditional overwrite so concurrent
		// acknowledged direct writes on swapped targets are never discarded.
		return fmt.Errorf("sql: incomplete rollback of published DDL swap (backups retained): %w", err)
	}
	return nil
}

// stageTxTableReplacement stages the final schema + RYOW rows of table into a
// private temporary collection without touching the public table name. The
// caller is responsible for either publishing the returned temporary collection
// via SwapCollectionsIfTxFresh or dropping it on failure.
func stageTxTableReplacement(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	origCol *collections.Collection,
	table string,
	finalMeta collections.CollectionMeta,
	policy collections.RLSPolicy,
) (retName string, retInc uint64, retFresh collections.CollectionFreshnessToken, retLease *collections.PrivateStagingLease, retErr error) {
	var (
		tempName  string
		tempCol   *collections.Collection
		tempInc   uint64
		privLease *collections.PrivateStagingLease
	)
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta := finalMeta
		tempMeta.Name = cand
		col, inc, existed, lease, cErr := mgr.CreatePrivateStagingCollection(tempMeta)
		if cErr != nil {
			return "", 0, collections.CollectionFreshnessToken{}, nil, cErr
		}
		if !existed {
			tempName = cand
			tempCol = col
			tempInc = inc
			privLease = lease
			break
		}
	}
	if tempName == "" || tempCol == nil || privLease == nil {
		return "", 0, collections.CollectionFreshnessToken{}, nil, fmt.Errorf("treedb/sql: failed to allocate staging collection for transactional DDL on %q", table)
	}
	stagedOK := false
	defer func() {
		if !stagedOK {
			// If cleanup drop fails before publication, hand the persisted
			// PrivateStaging incarnation off to the abandoned-staging reclaimer
			// via Release() while preserving the error.
			if _, dropErr := privLease.Drop(); dropErr != nil {
				privLease.Release()
				retErr = errors.Join(retErr, fmt.Errorf("sql: cleanup staged replacement %q: %w", tempName, dropErr))
			}
		}
	}()

	// Attach the original RLS policy as a temporary incarnation-bound binding
	// on the private staging collection prior to staging writes so it is
	// protected before publication and automatically restored when the swap
	// consumes tempInc or cleanup drops it.
	if policy.Enabled {
		privLease.BindTemporaryRLSPolicy(policy)
	}
	stageCtx := ctx
	if policy.Enabled || finalMeta.RequiresRLS {
		// Transactional DDL already authorized AllowBypass when the statement
		// executed; driver.Tx.Commit() runs without a caller principal context.
		stageCtx = collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
	}

	if finalMeta.Options.RowSchema != nil {
		ids, rows, err := extractRowSchemaValuesFromTx(ctx, origCol, tx, stagedTemplateJSON, table, finalMeta)
		if err != nil {
			return "", 0, collections.CollectionFreshnessToken{}, nil, err
		}
		const chunkSize = 1024
		for start := 0; start < len(ids); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return "", 0, collections.CollectionFreshnessToken{}, nil, err
			}
			end := min(start+chunkSize, len(ids))
			if _, err := tempCol.InsertRowBatchContext(stageCtx, ids[start:end], rows[start:end]); err != nil {
				return "", 0, collections.CollectionFreshnessToken{}, nil, err
			}
		}
	} else {
		format := docFormatForTx(origCol, finalMeta)
		var mat *collections.StoredDocumentJSONMaterializer
		if format == collections.DocumentFormatTemplateV1 && origCol != nil {
			var matErr error
			mat, matErr = origCol.NewStoredDocumentJSONMaterializer()
			if matErr != nil {
				return "", 0, collections.CollectionFreshnessToken{}, nil, matErr
			}
			defer func() { _ = mat.Close() }()
		}
		var savedIDs [][]byte
		var savedDocs [][]byte
		_, err := tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			rawDoc := rec.Document
			if format == collections.DocumentFormatTemplateV1 {
				if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID); ok {
					var enc collections.TemplateV1Encoder
					encoded, encErr := enc.EncodeDocumentJSON(stagedRaw)
					if encErr != nil {
						return false, encErr
					}
					rawDoc = encoded
				} else if mat != nil {
					env, envErr := mat.StoredDocumentTemplateV1IngestEnvelope(rawDoc)
					if envErr != nil {
						return false, envErr
					}
					rawDoc = env
				}
			}
			savedIDs = append(savedIDs, append([]byte(nil), rec.ID...))
			savedDocs = append(savedDocs, append([]byte(nil), rawDoc...))
			return true, nil
		})
		if err != nil {
			return "", 0, collections.CollectionFreshnessToken{}, nil, err
		}
		const chunkSize = 1024
		for start := 0; start < len(savedIDs); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return "", 0, collections.CollectionFreshnessToken{}, nil, err
			}
			end := min(start+chunkSize, len(savedIDs))
			if _, err := tempCol.InsertBatchContext(stageCtx, savedIDs[start:end], savedDocs[start:end]); err != nil {
				return "", 0, collections.CollectionFreshnessToken{}, nil, err
			}
		}
	}

	// Flush any buffered replacement writes while the private staging lease is
	// held so CaptureFreshness observes the exact committed primary root rather
	// than conflicting against a deferred flush during commit.
	if err := tempCol.Flush(); err != nil {
		return "", 0, collections.CollectionFreshnessToken{}, nil, err
	}

	tempFresh, fErr := privLease.CaptureFreshness()
	if fErr != nil {
		return "", 0, collections.CollectionFreshnessToken{}, nil, fErr
	}

	stagedOK = true
	return tempName, tempInc, tempFresh, privLease, nil
}

// A view is a document, a table is a collection. Their normal MVCC checks
// cannot detect a conflict between the two. Take the same name locks used
// by autocommit CREATE, in stable order after the DDL barrier. Check the
// live namespace under lock and hold through publication. txDDLOps already
// tracks savepoint rollback, including DROP followed by a new CREATE.
func lockRelationCreates(ctx context.Context, mgr *collections.CollectionManager, staged []collections.TxnStagedDDLState, ops []txDDLOp) (func(), error) {
	views := make(map[string]bool)
	tables := make(map[string]bool)
	var names []string
	for _, op := range ops {
		if op.kind == txDDLOpCreateView || op.kind == txDDLOpDropView {
			views[op.table] = op.kind == txDDLOpCreateView
		}
	}
	for name, create := range views {
		if create {
			names = append(names, name)
		}
	}
	for _, st := range staged {
		if isReservedInternalCollection(st.Name) {
			continue
		}
		if st.StagedDropped {
			tables[st.Name] = false
		} else if st.StagedCreated {
			tables[st.Name] = true
			names = append(names, st.Name)
		} else if st.SchemaAltered && st.ExistedInSnap {
			names = append(names, st.Name)
		}
	}
	// Physical table DDL and view documents publish separately. Reject a
	// relation-kind swap rather than expose both objects during commit.
	for name, tableCreated := range tables {
		if viewCreated, ok := views[name]; ok && tableCreated != viewCreated {
			return nil, schemaErr("0A000", "cannot replace table and view %q in one transaction", name)
		}
	}
	slices.Sort(names)
	var locks []func()
	release := func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i]()
		}
		locks = nil
	}
	for _, name := range slices.Compact(names) {
		unlock, err := acquireTableWriteLock(ctx, mgr, name)
		if err != nil {
			release()
			return nil, err
		}
		locks = append(locks, unlock)
		var taken bool
		if views[name] {
			var staged bool
			taken, staged = tables[name]
			if !staged {
				taken, err = tableExists(mgr, name)
			}
		} else if tables[name] {
			if _, dropped := views[name]; !dropped {
				var rec []byte
				// Do not consult the transaction snapshot for the competing name.
				rec, err = readViewRecord(nil, mgr, name)
				taken = len(rec) > 0
			}
		}
		if err != nil {
			release()
			return nil, err
		}
		if taken {
			release()
			return nil, schemaErr("42P07", "relation %q already exists", name)
		}
	}
	return release, nil
}

// stageDocumentColumnDefaultBackfillInTx backfills colName with defaultVal on
// every snapshot+RYOW-visible document in table and stages the rewritten
// documents into c.activeTx (and c.stagedTemplateJSON for template-v1) so both
// in-tx reads before commit and commit-time stageAndSwapTxTable observe the
// default while ROLLBACK leaves committed rows untouched.
func (c *sqlConn) stageDocumentColumnDefaultBackfillInTx(
	ctx context.Context,
	table string,
	meta collections.CollectionMeta,
	colDef ColumnDef,
	mc mappedSQLColumnType,
	colUT *persistedUserType,
	evalDefault func() (query.Value, error),
) error {
	colName := colDef.Name
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, table)
	format := docFormatForTx(col, meta)

	var mat *collections.StoredDocumentJSONMaterializer
	if format == collections.DocumentFormatTemplateV1 && col != nil {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return err
		}
		defer func() { _ = mat.Close() }()
	}

	// Process bounded pages via a cursor that snapshots preexisting staged
	// writes once up front so subsequent StagePatchDocuments batches never
	// force re-copying or re-sorting accumulated backfill writes. Release tx.mu
	// after each page BEFORE evaluating defaults or CHECK expressions (which
	// may call catalog functions like to_regclass that re-acquire tx.mu). Take
	// an internal savepoint lazily before staging the first modified batch so
	// any later validation error rolls back all staged writes atomically.
	const alterDocPageSize = 1024
	scanCursor, err := c.activeTx.BeginCollectionScan(table)
	if err != nil {
		return err
	}
	type scannedAlterDoc struct {
		id      []byte
		baseDoc []byte
	}
	pageDocs := make([]scannedAlterDoc, 0, alterDocPageSize)
	batchChanged := make([]collections.DocumentRecord, 0, alterDocPageSize)
	var (
		savepointName      string
		savedStagedTplJSON map[string][]byte
	)
	rollbackStaged := func() {
		if savepointName != "" {
			_ = c.activeTx.RollbackToSavepoint(savepointName)
			_ = c.activeTx.ReleaseSavepoint(savepointName)
			savepointName = ""
		}
		if len(savedStagedTplJSON) > 0 {
			if c.stagedTemplateJSON == nil {
				c.stagedTemplateJSON = make(map[string]map[string][]byte)
			}
			tblMap := c.stagedTemplateJSON[table]
			if tblMap == nil {
				tblMap = make(map[string][]byte, len(savedStagedTplJSON))
				c.stagedTemplateJSON[table] = tblMap
			}
			for k, v := range savedStagedTplJSON {
				tblMap[k] = v
			}
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			rollbackStaged()
			return err
		}
		pageDocs = pageDocs[:0]
		truncated, err := scanCursor.NextPage(alterDocPageSize, func(rec collections.DocumentRecord) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			baseDoc := rec.Document
			if format == collections.DocumentFormatTemplateV1 && mat == nil && !collections.IsStagedTemplateV1Envelope(baseDoc) {
				if stagedRaw, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, table, rec.ID); ok {
					baseDoc = stagedRaw
				}
			}
			pageDocs = append(pageDocs, scannedAlterDoc{id: rec.ID, baseDoc: baseDoc})
			return true, nil
		})
		if err != nil {
			rollbackStaged()
			return err
		}
		if len(pageDocs) == 0 {
			break
		}

		batchChanged = batchChanged[:0]
		for _, item := range pageDocs {
			if err := ctx.Err(); err != nil {
				rollbackStaged()
				return err
			}
			exVal, exists, envDoc, exErr := extractExistingDocFieldForAlter(format, mat, item.baseDoc, colName, isJSONDomainUserType(colUT))
			if exErr != nil {
				rollbackStaged()
				return exErr
			}
			if exists {
				coercedVal, needsWrite, err := validateExistingAlterDocFieldValue(ctx, colDef, mc, colUT, exVal)
				if err != nil {
					rollbackStaged()
					return err
				}
				if needsWrite {
					patched, pErr := patchAlterDocWithDefaultValue(format, mat, colDef, mc, colUT, coercedVal, item.baseDoc, envDoc)
					if pErr != nil {
						rollbackStaged()
						return pErr
					}
					batchChanged = append(batchChanged, collections.DocumentRecord{ID: item.id, Document: patched})
				}
				// Preserve existing field verbatim without retaining a copy or
				// evaluating/applying default.
				continue
			}
			if evalDefault == nil {
				if colUT != nil && colUT.Kind == UserTypeDomain {
					if _, dErr := evalDomainDefaultQueryValueAndValidateContext(ctx, colUT, c.connector.mgr); dErr != nil {
						rollbackStaged()
						return dErr
					}
				}
				if !colDef.Nullable {
					rollbackStaged()
					if colDef.AutoIncrement {
						return fmt.Errorf("treedb/sql: cannot add SERIAL/auto-increment column %q to non-empty ENGINE = document table %q", colDef.Name, table)
					}
					return fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, table)
				}
				continue
			}
			defaultVal, evalErr := evalDefault()
			if evalErr != nil {
				rollbackStaged()
				return evalErr
			}
			if defaultVal.IsNullOrMissing() {
				continue
			}
			// TransactionCollectionScan.NextPage already clones rec.ID and rec.Document.
			patched, pErr := patchAlterDocWithDefaultValue(format, mat, colDef, mc, colUT, defaultVal, item.baseDoc, envDoc)
			if pErr != nil {
				rollbackStaged()
				return pErr
			}
			batchChanged = append(batchChanged, collections.DocumentRecord{ID: item.id, Document: patched})
		}
		if len(batchChanged) > 0 {
			if savepointName == "" {
				sp := fmt.Sprintf("__treedb_sql_alter_backfill_%d", alterTempSeq.Add(1))
				if spErr := c.activeTx.Savepoint(sp); spErr != nil {
					return spErr
				}
				savepointName = sp
			}
			if err := c.activeTx.StagePatchDocuments(table, batchChanged); err != nil {
				rollbackStaged()
				return err
			}
			if format == collections.DocumentFormatTemplateV1 && c.stagedTemplateJSON != nil {
				for _, rec := range batchChanged {
					if prev, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, table, rec.ID); ok {
						if savedStagedTplJSON == nil {
							savedStagedTplJSON = make(map[string][]byte)
						}
						savedStagedTplJSON[string(rec.ID)] = prev
						deleteStagedTemplateJSON(c.stagedTemplateJSON, table, rec.ID)
					}
				}
			}
		}
		clear(pageDocs)
		clear(batchChanged)
		if !truncated {
			break
		}
	}
	if savepointName != "" {
		if err := c.activeTx.ReleaseSavepoint(savepointName); err != nil {
			return err
		}
	}
	return nil
}

func marshalJSONValueRaw(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	out := buf.Bytes()
	if len(out) > 0 && out[len(out)-1] == '\n' {
		out = out[:len(out)-1]
	}
	return append([]byte(nil), out...), nil
}

// patchJSONDocumentSetField patches only the target member (or dot-separated
// nested path) in a JSON object document while copying all untouched members'
// raw bytes verbatim (preserving duplicate keys, unpaired Unicode escapes, and
// exact numeric representations).
func patchJSONDocumentSetField(raw []byte, path string, encodedVal []byte) ([]byte, error) {
	parts := strings.Split(path, ".")
	trimmed := trimJSONWhitespace(raw)
	if bytes.Equal(trimmed, []byte("null")) {
		return buildJSONNestedObject(parts, encodedVal)
	}
	return patchJSONObjectPath(trimmed, parts, encodedVal, 0)
}

func buildJSONNestedObject(parts []string, encodedVal []byte) ([]byte, error) {
	val := encodedVal
	for i := len(parts) - 1; i >= 0; i-- {
		kBytes, err := marshalJSONValueRaw(parts[i])
		if err != nil {
			return nil, err
		}
		next := make([]byte, 0, len(kBytes)+len(val)+3)
		next = append(next, '{')
		next = append(next, kBytes...)
		next = append(next, ':')
		next = append(next, val...)
		next = append(next, '}')
		val = next
	}
	return val, nil
}

type rawJSONMemberSpan struct {
	start    int
	end      int
	valStart int
	valEnd   int
	matches  bool
}

const maxJSONPatchDepth = 1024

func patchJSONObjectPath(raw []byte, parts []string, encodedVal []byte, depth int) ([]byte, error) {
	if depth > maxJSONPatchDepth {
		return nil, fmt.Errorf("treedb/sql: JSON nesting depth exceeded")
	}
	if len(raw) == 0 || raw[0] != '{' {
		return nil, fmt.Errorf("treedb/sql: expected JSON object document")
	}
	pos := skipJSONWhitespace(raw, 1)
	var members []rawJSONMemberSpan
	lastMatch := -1
	if pos < len(raw) && raw[pos] == '}' {
		pos++
	} else {
		for {
			if pos >= len(raw) || raw[pos] != '"' {
				return nil, fmt.Errorf("treedb/sql: invalid JSON object key")
			}
			mStart := pos
			kEnd, err := scanJSONStringEnd(raw, pos)
			if err != nil {
				return nil, err
			}
			keyMatches := jsonQuotedKeyMatches(raw[pos:kEnd], parts[0])
			pos = skipJSONWhitespace(raw, kEnd)
			if pos >= len(raw) || raw[pos] != ':' {
				return nil, fmt.Errorf("treedb/sql: expected ':' after JSON object key")
			}
			pos = skipJSONWhitespace(raw, pos+1)
			vStart := pos
			vEnd, err := scanJSONValueEnd(raw, pos, depth+1)
			if err != nil {
				return nil, err
			}
			if keyMatches {
				lastMatch = len(members)
			}
			members = append(members, rawJSONMemberSpan{
				start:    mStart,
				end:      vEnd,
				valStart: vStart,
				valEnd:   vEnd,
				matches:  keyMatches,
			})
			pos = skipJSONWhitespace(raw, vEnd)
			if pos >= len(raw) {
				return nil, fmt.Errorf("treedb/sql: unterminated JSON object")
			}
			if raw[pos] == ',' {
				pos = skipJSONWhitespace(raw, pos+1)
				continue
			}
			if raw[pos] == '}' {
				pos++
				break
			}
			return nil, fmt.Errorf("treedb/sql: expected ',' or '}' in JSON object")
		}
	}
	if skipJSONWhitespace(raw, pos) != len(raw) {
		return nil, fmt.Errorf("treedb/sql: unexpected trailing JSON data")
	}

	var replacementVal []byte
	var err error
	if len(parts) == 1 {
		replacementVal = encodedVal
	} else if lastMatch >= 0 {
		existingVal := trimJSONWhitespace(raw[members[lastMatch].valStart:members[lastMatch].valEnd])
		if len(existingVal) > 0 && existingVal[0] == '{' {
			replacementVal, err = patchJSONObjectPath(existingVal, parts[1:], encodedVal, depth+1)
			if err != nil {
				return nil, err
			}
		} else {
			replacementVal, err = buildJSONNestedObject(parts[1:], encodedVal)
			if err != nil {
				return nil, err
			}
		}
	} else {
		replacementVal, err = buildJSONNestedObject(parts[1:], encodedVal)
		if err != nil {
			return nil, err
		}
	}

	out := make([]byte, 0, len(raw)+len(parts[0])+len(replacementVal)+8)
	out = append(out, '{')
	emitted := false
	for i, m := range members {
		if m.matches && i != lastMatch {
			continue
		}
		if emitted {
			out = append(out, ',')
		}
		if i == lastMatch {
			out = append(out, raw[m.start:m.valStart]...)
			out = append(out, replacementVal...)
		} else {
			out = append(out, raw[m.start:m.end]...)
		}
		emitted = true
	}
	if lastMatch < 0 {
		kBytes, err := marshalJSONValueRaw(parts[0])
		if err != nil {
			return nil, err
		}
		if emitted {
			out = append(out, ',')
		}
		out = append(out, kBytes...)
		out = append(out, ':')
		out = append(out, replacementVal...)
	}
	out = append(out, '}')
	return out, nil
}

func isJSONWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func skipJSONWhitespace(b []byte, pos int) int {
	for pos < len(b) && isJSONWhitespace(b[pos]) {
		pos++
	}
	return pos
}

func trimJSONWhitespace(b []byte) []byte {
	start := skipJSONWhitespace(b, 0)
	end := len(b)
	for end > start && isJSONWhitespace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func scanJSONStringEnd(b []byte, start int) (int, error) {
	if start >= len(b) || b[start] != '"' {
		return 0, fmt.Errorf("treedb/sql: expected JSON string")
	}
	i := start + 1
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1, nil
		}
		if c < 0x20 {
			return 0, fmt.Errorf("treedb/sql: unescaped control character in JSON string")
		}
		if c == '\\' {
			i++
			if i >= len(b) {
				return 0, fmt.Errorf("treedb/sql: unterminated JSON escape")
			}
			switch b[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i++
			case 'u':
				if i+4 >= len(b) {
					return 0, fmt.Errorf("treedb/sql: truncated \\u escape in JSON string")
				}
				for j := 1; j <= 4; j++ {
					if _, ok := hexNibble(b[i+j]); !ok {
						return 0, fmt.Errorf("treedb/sql: invalid hex digit in \\u escape")
					}
				}
				i += 5
			default:
				return 0, fmt.Errorf("treedb/sql: invalid JSON escape \\%c", b[i])
			}
			continue
		}
		i++
	}
	return 0, fmt.Errorf("treedb/sql: unterminated JSON string")
}

func scanJSONValueEnd(b []byte, start int, _ int) (int, error) {
	const (
		jsonContainerObj byte = '{'
		jsonContainerArr byte = '['
	)
	var stack []byte
	pos := start
	for {
		if pos >= len(b) {
			return 0, fmt.Errorf("treedb/sql: unexpected end of JSON value")
		}
		var err error
		switch b[pos] {
		case '"':
			pos, err = scanJSONStringEnd(b, pos)
			if err != nil {
				return 0, err
			}
		case '{':
			pos = skipJSONWhitespace(b, pos+1)
			if pos < len(b) && b[pos] == '}' {
				pos++
				break
			}
			stack = append(stack, jsonContainerObj)
			kEnd, kErr := scanJSONStringEnd(b, pos)
			if kErr != nil {
				return 0, kErr
			}
			pos = skipJSONWhitespace(b, kEnd)
			if pos >= len(b) || b[pos] != ':' {
				return 0, fmt.Errorf("treedb/sql: expected ':' in JSON object")
			}
			pos = skipJSONWhitespace(b, pos+1)
			continue
		case '[':
			pos = skipJSONWhitespace(b, pos+1)
			if pos < len(b) && b[pos] == ']' {
				pos++
				break
			}
			stack = append(stack, jsonContainerArr)
			continue
		case 't':
			if pos+4 <= len(b) && bytes.Equal(b[pos:pos+4], []byte("true")) {
				pos += 4
			} else {
				return 0, fmt.Errorf("treedb/sql: invalid JSON literal")
			}
		case 'f':
			if pos+5 <= len(b) && bytes.Equal(b[pos:pos+5], []byte("false")) {
				pos += 5
			} else {
				return 0, fmt.Errorf("treedb/sql: invalid JSON literal")
			}
		case 'n':
			if pos+4 <= len(b) && bytes.Equal(b[pos:pos+4], []byte("null")) {
				pos += 4
			} else {
				return 0, fmt.Errorf("treedb/sql: invalid JSON literal")
			}
		default:
			pos, err = scanJSONNumberEnd(b, pos)
			if err != nil {
				return 0, err
			}
		}

		for len(stack) > 0 {
			pos = skipJSONWhitespace(b, pos)
			top := stack[len(stack)-1]
			if top == jsonContainerObj {
				if pos >= len(b) {
					return 0, fmt.Errorf("treedb/sql: unterminated JSON object")
				}
				if b[pos] == '}' {
					pos++
					stack = stack[:len(stack)-1]
					continue
				}
				if b[pos] == ',' {
					pos = skipJSONWhitespace(b, pos+1)
					kEnd, kErr := scanJSONStringEnd(b, pos)
					if kErr != nil {
						return 0, kErr
					}
					pos = skipJSONWhitespace(b, kEnd)
					if pos >= len(b) || b[pos] != ':' {
						return 0, fmt.Errorf("treedb/sql: expected ':' in JSON object")
					}
					pos = skipJSONWhitespace(b, pos+1)
					break
				}
				return 0, fmt.Errorf("treedb/sql: invalid token in JSON object")
			}
			if pos >= len(b) {
				return 0, fmt.Errorf("treedb/sql: unterminated JSON array")
			}
			if b[pos] == ']' {
				pos++
				stack = stack[:len(stack)-1]
				continue
			}
			if b[pos] == ',' {
				pos = skipJSONWhitespace(b, pos+1)
				break
			}
			return 0, fmt.Errorf("treedb/sql: invalid token in JSON array")
		}
		if len(stack) == 0 {
			return pos, nil
		}
	}
}

func scanJSONNumberEnd(b []byte, start int) (int, error) {
	i := start
	if i < len(b) && b[i] == '-' {
		i++
	}
	if i >= len(b) {
		return 0, fmt.Errorf("treedb/sql: invalid JSON number")
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		i++
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return 0, fmt.Errorf("treedb/sql: invalid JSON number")
	}
	if i < len(b) && b[i] == '.' {
		i++
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return 0, fmt.Errorf("treedb/sql: invalid JSON fraction")
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return 0, fmt.Errorf("treedb/sql: invalid JSON exponent")
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i, nil
}

func hexNibble(c byte) (uint16, bool) {
	switch {
	case c >= '0' && c <= '9':
		return uint16(c - '0'), true
	case c >= 'a' && c <= 'f':
		return uint16(c-'a') + 10, true
	case c >= 'A' && c <= 'F':
		return uint16(c-'A') + 10, true
	default:
		return 0, false
	}
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) < 4 {
		return 0, false
	}
	n0, ok0 := hexNibble(b[0])
	n1, ok1 := hexNibble(b[1])
	n2, ok2 := hexNibble(b[2])
	n3, ok3 := hexNibble(b[3])
	if !ok0 || !ok1 || !ok2 || !ok3 {
		return 0, false
	}
	return (n0 << 12) | (n1 << 8) | (n2 << 4) | n3, true
}

func jsonQuotedKeyMatches(rawQuoted []byte, target string) bool {
	if len(rawQuoted) < 2 || rawQuoted[0] != '"' || rawQuoted[len(rawQuoted)-1] != '"' {
		return false
	}
	inner := rawQuoted[1 : len(rawQuoted)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return string(inner) == target
	}
	var sb strings.Builder
	sb.Grow(len(inner))
	for i := 0; i < len(inner); {
		if inner[i] != '\\' {
			sb.WriteByte(inner[i])
			i++
			continue
		}
		i++
		if i >= len(inner) {
			return false
		}
		switch inner[i] {
		case '"', '\\', '/':
			sb.WriteByte(inner[i])
			i++
		case 'b':
			sb.WriteByte('\b')
			i++
		case 'f':
			sb.WriteByte('\f')
			i++
		case 'n':
			sb.WriteByte('\n')
			i++
		case 'r':
			sb.WriteByte('\r')
			i++
		case 't':
			sb.WriteByte('\t')
			i++
		case 'u':
			u, ok := parseHex4(inner[i+1:])
			if !ok {
				return false
			}
			i += 5
			if utf16.IsSurrogate(rune(u)) {
				if u >= 0xD800 && u <= 0xDBFF && i+6 <= len(inner) && inner[i] == '\\' && inner[i+1] == 'u' {
					u2, ok2 := parseHex4(inner[i+2:])
					if ok2 && u2 >= 0xDC00 && u2 <= 0xDFFF {
						sb.WriteRune(utf16.DecodeRune(rune(u), rune(u2)))
						i += 6
						continue
					}
				}
				// Unpaired surrogate escape: never match a valid UTF-8 target key.
				return false
			}
			var tmp [utf8.UTFMax]byte
			n := utf8.EncodeRune(tmp[:], rune(u))
			sb.Write(tmp[:n])
		default:
			return false
		}
	}
	return sb.String() == target
}
