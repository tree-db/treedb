package pgwire

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

const (
	schemaOIDLinearScanLimit = 16
	schemaOIDCacheMaxEntries = 256
)

type cachedSchemaOIDs struct {
	oids      map[string]uint32
	paramOIDs map[string]uint32
}

var (
	schemaOIDCacheMu   sync.RWMutex
	schemaOIDCache     = make(map[*collections.RowSchema]*cachedSchemaOIDs, schemaOIDCacheMaxEntries)
	schemaOIDCacheRing [schemaOIDCacheMaxEntries]*collections.RowSchema
	schemaOIDCacheNext int
)

// lookupSchemaOID resolves the PostgreSQL OID for colName in schema without
// allocating a per-query map. Small schemas (<= 16 columns, the common case)
// use a zero-alloc linear scan; wider schemas use a bounded FIFO cache keyed by
// the immutable *collections.RowSchema pointer.
func lookupSchemaOID(schema *collections.RowSchema, colName string, param bool) (uint32, bool) {
	if schema == nil || len(schema.Columns) == 0 {
		return 0, false
	}
	if len(schema.Columns) <= schemaOIDLinearScanLimit {
		for i := range schema.Columns {
			if schema.Columns[i].Name == colName {
				if param {
					return rowColDefToParamOID(schema.Columns[i]), true
				}
				return rowColDefToOID(schema.Columns[i]), true
			}
		}
		return 0, false
	}
	entry := getOrBuildSchemaOIDCache(schema)
	if param {
		oid, ok := entry.paramOIDs[colName]
		return oid, ok
	}
	oid, ok := entry.oids[colName]
	return oid, ok
}

func getOrBuildSchemaOIDCache(schema *collections.RowSchema) *cachedSchemaOIDs {
	schemaOIDCacheMu.RLock()
	entry := schemaOIDCache[schema]
	schemaOIDCacheMu.RUnlock()
	if entry != nil {
		return entry
	}
	oids := make(map[string]uint32, len(schema.Columns))
	paramOIDs := make(map[string]uint32, len(schema.Columns))
	for i := range schema.Columns {
		sc := schema.Columns[i]
		oids[sc.Name] = rowColDefToOID(sc)
		paramOIDs[sc.Name] = rowColDefToParamOID(sc)
	}
	built := &cachedSchemaOIDs{oids: oids, paramOIDs: paramOIDs}
	schemaOIDCacheMu.Lock()
	if existing := schemaOIDCache[schema]; existing != nil {
		schemaOIDCacheMu.Unlock()
		return existing
	}
	if evict := schemaOIDCacheRing[schemaOIDCacheNext]; evict != nil {
		delete(schemaOIDCache, evict)
	}
	schemaOIDCacheRing[schemaOIDCacheNext] = schema
	schemaOIDCacheNext = (schemaOIDCacheNext + 1) % schemaOIDCacheMaxEntries
	schemaOIDCache[schema] = built
	schemaOIDCacheMu.Unlock()
	return built
}

func (c *connHandler) hasExplicitTx() bool {
	return c.directTx || c.tx != nil
}

func (c *connHandler) hasImplicitTx() bool {
	return c.directImplicit || c.implicitTx != nil
}

func (c *connHandler) hasAnyTx() bool {
	return c.directTx || c.directImplicit || c.tx != nil || c.implicitTx != nil
}

func (c *connHandler) hasSQLConn() bool {
	return c.directSess != nil || c.sqlConn != nil
}

func (c *connHandler) beginDirectTx(opts *stdsql.TxOptions) error {
	var dopts driver.TxOptions
	if opts != nil {
		dopts.ReadOnly = opts.ReadOnly
		// PostgreSQL reports READ UNCOMMITTED but provides READ COMMITTED visibility.
		iso := opts.Isolation
		if iso == stdsql.LevelReadUncommitted {
			iso = stdsql.LevelReadCommitted
		}
		dopts.Isolation = driver.IsolationLevel(iso)
	}
	return c.directSess.BeginTx(c.srv.baseCtx, dopts)
}

func (c *connHandler) beginActiveExplicitTx(opts *stdsql.TxOptions) error {
	if c.directSess != nil {
		if err := c.beginDirectTx(opts); err != nil {
			return err
		}
		c.directTx = true
		return nil
	}
	var pgOpts stdsql.TxOptions
	if opts != nil {
		pgOpts = *opts
	}
	tx, err := c.beginPGTx(&pgOpts)
	if err != nil {
		return err
	}
	c.tx = tx
	return nil
}

func (c *connHandler) commitActiveExplicitTx() error {
	if c.directSess != nil {
		c.directTx = false
		return c.directSess.CommitContext(c.baseDatabaseCtx())
	}
	tx := c.tx
	c.tx = nil
	if err := c.flushBufferedReplies(); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (c *connHandler) rollbackActiveExplicitTx() error {
	if c.directSess != nil {
		if !c.directTx {
			return nil
		}
		c.directTx = false
		return c.directSess.Rollback()
	}
	if c.tx == nil {
		return nil
	}
	tx := c.tx
	c.tx = nil
	return tx.Rollback()
}

func (c *connHandler) execSavepointControlActive(ctx context.Context, sqlStr string) error {
	if c.directSess != nil {
		_, err := c.directSess.ExecDirect(ctx, sqlStr, nil, nil)
		return err
	}
	_, err := c.tx.ExecContext(ctx, sqlStr)
	return err
}

func (c *connHandler) chainOptionsActiveValue() stdsql.TxOptions {
	if c.txOpts != nil {
		return *c.txOpts
	}
	level := c.defaultIsolation()
	if c.hasImplicitTx() {
		level = c.implicitIsolation
	}
	return stdsql.TxOptions{Isolation: level}
}

func (c *connHandler) chainOptionsActive() *stdsql.TxOptions {
	opts := c.chainOptionsActiveValue()
	return &opts
}

func (c *connHandler) setCurrentOptionsActive(opts *stdsql.TxOptions, tag string) error {
	if c.directSess == nil {
		if opts == nil {
			return c.setCurrentOptions(nil, tag)
		}
		cp := *opts
		return c.setCurrentOptions(&cp, tag)
	}
	if c.hasImplicitTx() {
		return &PGError{Code: SQLStateActiveSQLTransaction, Message: "SET TRANSACTION must be called before any query"}
	}
	if !c.hasExplicitTx() {
		return c.wc.writeCommandComplete(tag)
	}
	if c.txHasExecutedQuery || len(c.savepointNames) > 0 {
		return &PGError{Code: SQLStateActiveSQLTransaction, Message: "SET TRANSACTION must be called before any query"}
	}
	if err := c.rollbackActiveExplicitTx(); err != nil {
		return err
	}
	if err := c.beginActiveExplicitTx(opts); err != nil {
		c.finishIsolation(false)
		return err
	}
	if opts != nil {
		c.setTxOpts(*opts)
	} else {
		c.txOpts = nil
	}
	return c.wc.writeCommandComplete(tag)
}

func (c *connHandler) handleIsolationActive(sql string) (bool, error) {
	if c.directSess == nil {
		return c.handleIsolation(sql)
	}
	kw := firstKeywordUpper(sql)
	if kw != "SET" && kw != "RESET" {
		return false, nil
	}
	toks, err := tokenizeSQL(sql)
	if err != nil || len(toks) < 2 {
		return false, nil
	}
	word := func(i int) string {
		if i >= len(toks) {
			return ""
		}
		return strings.ToLower(toks[i].Raw)
	}
	i := 1
	local := word(1) == "local"
	if local || word(1) == "session" {
		i++
	}
	key := unquoteToken(word(i))
	reset := word(0) == "reset"
	level := stdsql.LevelReadCommitted
	tag := "SET"
	syntax := &PGError{Code: SQLStateSyntaxError, Message: "invalid transaction isolation syntax"}
	switch {
	case reset:
		if key != "all" && key != "default_transaction_isolation" && key != "transaction_isolation" {
			return false, nil
		}
		if len(toks) != 2 {
			return true, syntax
		}
		tag = "RESET"
		if key == "transaction_isolation" {
			level = c.defaultIsolation()
		}
	case word(1) == "session" && key == "characteristics":
		if word(3) != "as" || word(4) != "transaction" || word(5) != "isolation" || word(6) != "level" {
			return false, nil
		}
		if len(toks) < 8 || len(toks) > 9 {
			return true, syntax
		}
		opts, err := parseBeginTxOptionsValue(toks[5:])
		if err != nil {
			return true, err
		}
		level = opts.Isolation
	case key == "default_transaction_isolation" || key == "transaction_isolation":
		if len(toks) != i+3 || (word(i+1) != "=" && word(i+1) != "to") {
			return true, syntax
		}
		value := word(i + 2)
		if value == "default" && toks[i+2].Kind != tdbsql.TokString && toks[i+2].Kind != tdbsql.TokQuotedIdent {
			if key == "transaction_isolation" {
				level = c.defaultIsolation()
			}
		} else {
			level, err = parseIsolationLevelValue(value)
			if err != nil {
				return true, err
			}
		}
	default:
		return false, nil
	}
	if key == "transaction_isolation" {
		opts := c.chainOptionsActiveValue()
		opts.Isolation = level
		return true, c.setCurrentOptionsActive(&opts, tag)
	}
	c.stageIsolationDefault(level, local)
	return true, c.wc.writeCommandComplete(tag)
}

func (c *connHandler) fillNamedArgs(args []any) []driver.NamedValue {
	n := len(args)
	if n == 0 {
		return nil
	}
	if cap(c.namedArgsBuf) < n {
		c.namedArgsBuf = make([]driver.NamedValue, n)
	} else {
		c.namedArgsBuf = c.namedArgsBuf[:n]
	}
	for i, v := range args {
		c.namedArgsBuf[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return c.namedArgsBuf
}

func (c *connHandler) releaseNamedArgsBuf() {
	if len(c.namedArgsBuf) == 0 {
		return
	}
	clear(c.namedArgsBuf)
	if cap(c.namedArgsBuf) > 64 {
		c.namedArgsBuf = nil
	} else {
		c.namedArgsBuf = c.namedArgsBuf[:0]
	}
}

func (c *connHandler) ensureDirectQueryCallbacks() {
	if c.directOnColsFn != nil {
		return
	}
	c.directOnColsFn = func(colNames []string) error {
		cols := c.resolveSimpleDirectCols(colNames, c.directQueryAST)
		c.directQueryCols = cols
		needInfer := false
		for i := range cols {
			if cols[i].OID == 0 {
				needInfer = true
				break
			}
		}
		if !needInfer {
			if err := c.wc.writeRowDescription(cols); err != nil {
				c.directQueryWireErr = err
				return err
			}
			c.directQueryHeaderSent = true
			c.wc.beginDataRowBatch()
		}
		return nil
	}
	c.directOnRowFn = func(vals []query.Value) error {
		cols := c.directQueryCols
		if !c.directQueryHeaderSent {
			for i := range cols {
				if cols[i].OID == 0 {
					if i < len(vals) && !vals[i].IsNullOrMissing() {
						cols[i].OID = queryValueToOID(vals[i])
					} else {
						cols[i].OID = OIDText
					}
				}
			}
			if err := c.wc.writeRowDescription(cols); err != nil {
				c.directQueryWireErr = err
				return err
			}
			c.directQueryHeaderSent = true
			c.wc.beginDataRowBatch()
		}
		if err := c.wc.appendBatchedQueryValueDataRow(vals, cols); err != nil {
			var encErr valueEncodeError
			if !errors.As(err, &encErr) {
				c.directQueryWireErr = err
			}
			return err
		}
		return nil
	}
}

func (c *connHandler) execSimpleDirectQuery(ctx context.Context, execSQL string, parsed tdbsql.Stmt, params []tdbsql.ParamValue, classifyAST tdbsql.Stmt) (count int64, sqlErr error, wireErr error) {
	ctx = c.queryContext(ctx)
	if c.directTx {
		c.txHasExecutedQuery = true
	}
	c.ensureDirectQueryCallbacks()
	c.directQueryAST = classifyAST
	c.directQueryCols = nil
	c.directQueryHeaderSent = false
	c.directQueryWireErr = nil

	n, err := c.directSess.QueryDirectParams(ctx, execSQL, parsed, params, c.directOnColsFn, c.directOnRowFn)
	wireErr = c.directQueryWireErr
	headerSent := c.directQueryHeaderSent
	cols := c.directQueryCols

	c.directQueryAST = nil
	c.directQueryCols = nil
	c.directQueryHeaderSent = false
	c.directQueryWireErr = nil

	if wireErr != nil {
		return n, nil, wireErr
	}
	if err != nil {
		if headerSent {
			_ = c.wc.flushDataRowBatch()
		}
		var encErr valueEncodeError
		if errors.As(err, &encErr) {
			return n, encErr.Unwrap(), nil
		}
		return n, err, nil
	}
	if !headerSent {
		for i := range cols {
			if cols[i].OID == 0 {
				cols[i].OID = OIDText
			}
		}
		if werr := c.wc.writeRowDescription(cols); werr != nil {
			return n, nil, werr
		}
		return n, nil, nil
	}
	if ferr := c.wc.flushDataRowBatch(); ferr != nil {
		return n, nil, ferr
	}
	return n, nil, nil
}

func (c *connHandler) execSimpleDirectExec(ctx context.Context, execSQL string, preParsed tdbsql.Stmt, params []tdbsql.ParamValue) (int64, error) {
	ctx = c.queryContext(ctx)
	if c.directTx {
		c.txHasExecutedQuery = true
	}
	return c.directSess.ExecDirectParams(ctx, execSQL, preParsed, params)
}

func (c *connHandler) openDirectPortalRows(ctx context.Context, ps *preparedStmt, args []any) (*tdbsql.DirectRows, error) {
	ctx = c.queryContext(ctx)
	if c.directTx {
		c.txHasExecutedQuery = true
	}
	named := c.fillNamedArgs(args)
	defer c.releaseNamedArgsBuf()
	return c.directSess.OpenDirectRows(ctx, ps.rewrittenSQL, ps.ast, named)
}

func (c *connHandler) execDirectPrepared(ctx context.Context, ps *preparedStmt, args []any) (int64, error) {
	ctx = c.queryContext(ctx)
	if c.directTx {
		c.txHasExecutedQuery = true
	}
	named := c.fillNamedArgs(args)
	defer c.releaseNamedArgsBuf()
	return c.directSess.ExecDirect(ctx, ps.rewrittenSQL, ps.ast, named)
}

func (c *connHandler) streamDirectPortalRows(p *portal, maxRows int) (fetched int, suspended bool, sqlErr error, wireErr error) {
	c.wc.beginDataRowBatch()
	rowBuf := c.directRowBuf
	for {
		var (
			vals []query.Value
			ok   bool
			err  error
		)
		vals, ok, err = p.directRows.NextValues(rowBuf)
		if err != nil {
			_ = c.wc.flushDataRowBatch()
			c.saveDirectRowBuf(rowBuf)
			return fetched, false, err, nil
		}
		if !ok {
			break
		}
		rowBuf = vals
		if werr := c.wc.appendBatchedQueryValueDataRow(vals, p.cols); werr != nil {
			_ = c.wc.flushDataRowBatch()
			c.saveDirectRowBuf(rowBuf)
			var encErr valueEncodeError
			if errors.As(werr, &encErr) {
				var pgErr *PGError
				if errors.As(encErr.Unwrap(), &pgErr) {
					return fetched, false, pgErr, nil
				}
				return fetched, false, encErr.Unwrap(), nil
			}
			return fetched, false, nil, werr
		}
		fetched++
		p.rowsSent++
		if maxRows > 0 && fetched >= maxRows {
			if ferr := c.wc.flushDataRowBatch(); ferr != nil {
				c.saveDirectRowBuf(rowBuf)
				return fetched, false, nil, ferr
			}
			c.saveDirectRowBuf(rowBuf)
			return fetched, true, nil, nil
		}
	}
	if ferr := c.wc.flushDataRowBatch(); ferr != nil {
		c.saveDirectRowBuf(rowBuf)
		return fetched, false, nil, ferr
	}
	c.saveDirectRowBuf(rowBuf)
	return fetched, false, nil, nil
}

func (c *connHandler) saveDirectRowBuf(buf []query.Value) {
	clear(buf)
	if cap(buf) > 64 {
		c.directRowBuf = nil
	} else {
		c.directRowBuf = buf[:0]
	}
}

// resolveSimpleDirectCols fills c.simpleColsBuf in-place with zero heap
// allocations on steady-state Simple Query SELECT and DML ... RETURNING paths.
func (c *connHandler) resolveSimpleDirectCols(names []string, ast tdbsql.Stmt) []colDesc {
	prevLen := len(c.simpleColsBuf)
	var astCols []colDesc
	if ast != nil {
		astCols = c.describeSelectASTInto(c.simpleColsBuf[:0], ast, nil, false, nil, nil, nil)
		c.simpleColsBuf = astCols
	}
	n := len(names)
	if astCols != nil && len(astCols) == n {
		for i, name := range names {
			astCols[i].Name = name
			astCols[i].Format = FormatText
		}
		if prevLen > n && prevLen <= cap(c.simpleColsBuf) {
			clear(c.simpleColsBuf[n:prevLen])
		}
		return astCols
	}
	oldLen := max(prevLen, len(c.simpleColsBuf))
	if cap(c.simpleColsBuf) < n {
		c.simpleColsBuf = make([]colDesc, n)
	} else {
		c.simpleColsBuf = c.simpleColsBuf[:n]
	}
	for i, name := range names {
		var oid uint32
		if i < len(astCols) {
			oid = astCols[i].OID
		}
		c.simpleColsBuf[i] = colDesc{Name: name, OID: oid, Format: FormatText}
	}
	if oldLen > n && oldLen <= cap(c.simpleColsBuf) {
		clear(c.simpleColsBuf[n:oldLen])
	}
	return c.simpleColsBuf
}

func (c *connHandler) resolveColsFromNames(names []string, ast tdbsql.Stmt, formats []int16, paramOIDs []uint32, useDescribedNames bool) []colDesc {
	var astCols []colDesc
	if ast != nil {
		if useDescribedNames {
			views := populateViewDescription{recheck: true}
			astCols = c.describeSelectASTWithContext(ast, paramOIDs, false, nil, nil, &views)
		} else {
			astCols = c.describeSelectASTWithParams(ast, paramOIDs)
		}
	}
	cols := make([]colDesc, len(names))
	for i, name := range names {
		var oid uint32
		if i < len(astCols) {
			oid = astCols[i].OID
			if useDescribedNames {
				name = astCols[i].Name
			}
		}
		var fmtCode int16 = FormatText
		if len(formats) == 1 {
			fmtCode = formats[0]
		} else if i < len(formats) {
			fmtCode = formats[i]
		}
		cols[i] = colDesc{Name: name, OID: oid, Format: fmtCode}
	}
	return cols
}

// --- DirectSession COPY helpers (preserving full parity with copy.go / copy_from_file.go) ---

func (c *connHandler) handleCopyFromFileActive(ctx context.Context, sqlStr string) (int64, error) {
	if c.directSess == nil {
		return c.handleCopyFromFile(ctx, sqlStr)
	}
	if err := ctx.Err(); err != nil {
		return 0, MapError(err)
	}
	if c.txState == 'E' {
		return 0, ErrInFailedTxn
	}
	if c.hasExplicitTx() {
		return 0, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: "COPY FROM file cannot run inside an explicit transaction block",
		}
	}
	if c.hasImplicitTx() {
		return 0, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: "COPY FROM file cannot run inside an implicit transaction from earlier extended-protocol DML; send Sync to finish the pipeline before retrying",
		}
	}
	if c.srv.mgr == nil {
		return 0, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: "COPY FROM file requires a CollectionManager",
		}
	}
	if !c.srv.cfg.AllowCopyFromFile {
		return 0, MapError(tdbsql.ErrCopyFromFileDisabled)
	}

	rowsInserted, err := c.execSimpleDirectExec(ctx, sqlStr, nil, nil)
	if err != nil {
		return 0, c.mapCopyFromFileError(err)
	}
	return c.sealCopyFromFileCommit(rowsInserted)
}

func (c *connHandler) handleCopyActive(ctx context.Context, sqlStr string, extended bool) (int64, error) {
	if c.directSess == nil || !c.hasAnyTx() {
		return c.handleCopy(ctx, sqlStr, extended)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if c.txState == 'E' {
		return 0, ErrInFailedTxn
	}
	if c.srv.mgr == nil {
		return 0, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY requires a CollectionManager"}
	}
	spec, err := parseCopyStatement(sqlStr)
	if err != nil {
		return 0, err
	}
	col, err := c.srv.mgr.OpenCollection(spec.table)
	if err != nil {
		return 0, MapError(err)
	}
	meta := col.Meta()
	schema := copySchemaForMeta(meta)

	if spec.format == copyFormatJSON {
		if c.hasExplicitTx() {
			return 0, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "COPY FORMAT json cannot run inside an explicit transaction block",
			}
		}
		if c.hasImplicitTx() {
			return 0, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "COPY FORMAT json cannot run inside an implicit transaction from earlier extended-protocol DML; send Sync to finish the pipeline before retrying",
			}
		}
	}
	if schema != nil {
		return c.handleCopyRowSchemaDirectTx(ctx, schema, spec)
	}
	return c.handleCopyDocumentDirectTx(ctx, spec)
}

func (c *connHandler) preflightCopyDirectTx(ctx context.Context, table, probeCol string) error {
	probeSQL := fmt.Sprintf("INSERT INTO %s (%s) SELECT NULL WHERE FALSE", quotePGIdent(table), quotePGIdent(probeCol))
	if _, err := c.execSimpleDirectExec(ctx, probeSQL, nil, nil); err != nil {
		return MapError(err)
	}
	return nil
}

func (c *connHandler) execCopyInsertChunksDirectTx(
	ctx context.Context,
	table string,
	cols []string,
	totalRows int,
	fillRow func(rowIdx int, dst []any) error,
) error {
	numCols := len(cols)
	if totalRows == 0 || numCols == 0 {
		return nil
	}
	rowsPerChunk := copyTxBatchRows
	if rowsPerChunk*numCols > copyTxBatchParams {
		rowsPerChunk = copyTxBatchParams / numCols
		if rowsPerChunk < 1 {
			rowsPerChunk = 1
		}
	}

	var prefix strings.Builder
	prefix.WriteString("INSERT INTO ")
	prefix.WriteString(quotePGIdent(table))
	prefix.WriteString(" (")
	for i, col := range cols {
		if i > 0 {
			prefix.WriteString(", ")
		}
		prefix.WriteString(quotePGIdent(col))
	}
	prefix.WriteString(") VALUES ")
	prefixStr := prefix.String()

	buildInsertSQL := func(chunkRows int) string {
		var sb strings.Builder
		sb.Grow(len(prefixStr) + chunkRows*(numCols*5+4))
		sb.WriteString(prefixStr)
		paramIdx := 1
		for r := 0; r < chunkRows; r++ {
			if r > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('(')
			for ci := 0; ci < numCols; ci++ {
				if ci > 0 {
					sb.WriteString(", ")
				}
				sb.WriteByte('$')
				sb.WriteString(strconv.Itoa(paramIdx))
				paramIdx++
			}
			sb.WriteByte(')')
		}
		return sb.String()
	}

	var fullChunkSQL string
	if totalRows >= rowsPerChunk {
		fullChunkSQL = buildInsertSQL(rowsPerChunk)
	}
	args := make([]any, rowsPerChunk*numCols)
	named := make([]driver.NamedValue, rowsPerChunk*numCols)

	qctx := c.queryContext(ctx)
	for start := 0; start < totalRows; start += rowsPerChunk {
		if err := qctx.Err(); err != nil {
			return err
		}
		end := start + rowsPerChunk
		if end > totalRows {
			end = totalRows
		}
		chunkRows := end - start
		nParams := chunkRows * numCols
		chunkArgs := args[:nParams]
		for r := 0; r < chunkRows; r++ {
			rowSlice := chunkArgs[r*numCols : (r+1)*numCols]
			if err := fillRow(start+r, rowSlice); err != nil {
				return err
			}
		}
		chunkNamed := named[:nParams]
		for i, v := range chunkArgs {
			chunkNamed[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
		}
		var stmtSQL string
		if chunkRows == rowsPerChunk && fullChunkSQL != "" {
			stmtSQL = fullChunkSQL
		} else {
			stmtSQL = buildInsertSQL(chunkRows)
		}
		if _, err := c.directSess.ExecDirect(qctx, stmtSQL, nil, chunkNamed); err != nil {
			return MapError(err)
		}
	}
	return nil
}

func (c *connHandler) handleCopyRowSchemaDirectTx(ctx context.Context, schema *collections.RowSchema, spec *copySpec) (int64, error) {
	mapping, err := buildRowCopyMapping(spec.table, schema, spec.columns)
	if err != nil {
		return 0, err
	}
	probeCol := "_id"
	if len(spec.columns) > 0 {
		probeCol = spec.columns[0]
	} else if len(schema.Columns) > 0 {
		probeCol = schema.Columns[0].Name
	}
	if err := c.preflightCopyDirectTx(ctx, spec.table, probeCol); err != nil {
		return 0, err
	}
	numCols := len(mapping.copyToSchemaIdx)
	colFormats := make([]int16, numCols)
	var overallFormat int8
	if spec.binary {
		overallFormat = 1
		for i := range colFormats {
			colFormats[i] = FormatBinary
		}
	}
	if err := c.wc.writeCopyInResponse(overallFormat, colFormats); err != nil {
		return 0, err
	}
	if err := c.wc.flush(); err != nil {
		return 0, err
	}

	stream, stopCancel := newCopyDataReader(ctx, c.wc, c.nc)
	defer stopCancel()
	ids := make([][]byte, 0, copyInitialCap)
	rows := make([][]collections.RowValue, 0, copyInitialCap)
	maxRows := copyMaxAtomicRows
	maxMem := c.copyAdmittedBudget()
	var stagedBytes int64

	stageRow := func(id []byte, vals []collections.RowValue) error {
		if len(rows) >= maxRows {
			return &PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("COPY exceeds maximum atomic import limit (%d rows)", maxRows),
			}
		}
		if maxMem > 0 {
			rowBytes := estimateCopyRowSchemaBytes(id, vals)
			if rowBytes > maxMem-stagedBytes {
				return copyBudgetExceededError(maxMem)
			}
			stagedBytes += rowBytes
		}
		ids = append(ids, id)
		rows = append(rows, vals)
		return nil
	}

	var parseErr error
	if spec.binary {
		parseErr = readCopyBinaryRows(stream, mapping, stageRow)
	} else {
		parseErr = readCopyTextRows(stream, c.srv.cfg.MaxFrameBytes, mapping, stageRow)
	}
	if parseErr != nil {
		if !stream.done {
			c.discardTrailingCopy = true
		}
		return 0, parseErr
	}
	if err := stream.waitDone(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(rows) > 0 {
		cols := spec.columns
		if len(cols) == 0 {
			cols = make([]string, len(schema.Columns))
			for i, sc := range schema.Columns {
				cols[i] = sc.Name
			}
		}
		err := c.execCopyInsertChunksDirectTx(ctx, spec.table, cols, len(rows), func(rowIdx int, dst []any) error {
			row := rows[rowIdx]
			for ci := range cols {
				if ci == mapping.copyIDIdx {
					dst[ci] = string(ids[rowIdx])
					continue
				}
				si := mapping.copyToSchemaIdx[ci]
				arg, err := copyRowValueToSQLArg(schema.Columns[si], row[si])
				if err != nil {
					return err
				}
				dst[ci] = arg
			}
			return nil
		})
		if err != nil {
			return 0, MapError(err)
		}
	}
	return int64(len(rows)), nil
}

func (c *connHandler) handleCopyDocumentDirectTx(ctx context.Context, spec *copySpec) (int64, error) {
	if len(spec.columns) == 0 {
		return 0, &PGError{Code: SQLStateSyntaxError, Message: "COPY into document table requires an explicit column list"}
	}
	if spec.binary {
		return 0, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY BINARY requires a typed row-schema table"}
	}
	if err := c.preflightCopyDirectTx(ctx, spec.table, spec.columns[0]); err != nil {
		return 0, err
	}
	numCols := len(spec.columns)
	colFormats := make([]int16, numCols)
	if err := c.wc.writeCopyInResponse(0, colFormats); err != nil {
		return 0, err
	}
	if err := c.wc.flush(); err != nil {
		return 0, err
	}

	idColIdx := -1
	for i, name := range spec.columns {
		if name == "_id" {
			idColIdx = i
			break
		}
	}

	stream, stopCancel := newCopyDataReader(ctx, c.wc, c.nc)
	defer stopCancel()
	txRows := make([][]any, 0, copyInitialCap)
	maxRows := copyMaxAtomicRows
	maxMem := c.copyAdmittedBudget()
	var stagedBytes int64

	parseErr := readCopyTextLines(stream, c.srv.cfg.MaxFrameBytes, func(fields []copyTextField) error {
		if len(fields) != numCols {
			return &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("COPY expected %d columns, got %d", numCols, len(fields))}
		}
		if len(txRows) >= maxRows {
			return &PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("COPY exceeds maximum atomic import limit (%d rows)", maxRows),
			}
		}
		rowVals := make([]any, numCols)
		rowBytes := int64(copySliceHeaderBytes + numCols*copyAnyElemEstimateBytes)
		for i, f := range fields {
			if i == idColIdx && f.isNull {
				return &PGError{Code: SQLStateNotNullViolation, Message: "_id cannot be NULL"}
			}
			if f.isNull {
				rowVals[i] = nil
			} else {
				rowVals[i] = string(f.data)
				rowBytes += int64(len(f.data))
			}
		}
		if maxMem > 0 {
			if rowBytes > maxMem-stagedBytes {
				return copyBudgetExceededError(maxMem)
			}
			stagedBytes += rowBytes
		}
		txRows = append(txRows, rowVals)
		return nil
	})
	if parseErr != nil {
		if !stream.done {
			c.discardTrailingCopy = true
		}
		return 0, parseErr
	}
	if err := stream.waitDone(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(txRows) > 0 {
		err := c.execCopyInsertChunksDirectTx(ctx, spec.table, spec.columns, len(txRows), func(rowIdx int, dst []any) error {
			copy(dst, txRows[rowIdx])
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return int64(len(txRows)), nil
}
