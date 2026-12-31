package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"unsafe"

	"treedb.dev/query"
)

// ParseEphemeral parses sqlStr using the package-level parse cache without
// retaining ephemeral on cache hits. On a cache miss, ephemeral is cloned
// before parsing and insertion so neither the returned AST nor the cache key
// aliases the caller's ephemeral buffer.
func ParseEphemeral(ephemeral string) (Stmt, error) {
	return parseEphemeralWithCache(defaultParseCache, ephemeral)
}

// ParseEphemeral parses sqlStr using this Connector's parse cache (falling back
// to the package-level default cache) without retaining ephemeral on cache
// hits. On a cache miss, ephemeral is cloned before parsing and insertion.
func (c *Connector) ParseEphemeral(ephemeral string) (Stmt, error) {
	cache := defaultParseCache
	if c != nil && c.cfg.parseCache != nil {
		cache = c.cfg.parseCache
	}
	return parseEphemeralWithCache(cache, ephemeral)
}

func parseEphemeralWithCache(cache *ParseCache, ephemeral string) (Stmt, error) {
	if cache == nil {
		cache = defaultParseCache
	}
	if stmt, ok := cache.Get(ephemeral); ok {
		return stmt, nil
	}
	cloned := strings.Clone(ephemeral)
	stmt, err := parseSQL(cloned, true)
	if err != nil {
		return nil, err
	}
	cache.putOwned(cloned, stmt)
	return stmt, nil
}

// DirectSession wraps a single dedicated *sqlConn directly, bypassing Go's
// database/sql connection/transaction/rows wrappers and driver.Value boxing
// while preserving full session state (MVCC transactions, savepoints, temp
// tables, search_path, session parameters, SQL PREPARE registry, and advisory
// locks). A DirectSession is not safe for concurrent use by multiple goroutines.
type DirectSession struct {
	conn                *sqlConn
	inlineTx            sqlTx
	hasTx               bool
	closed              bool
	rowScratch          []query.Value
	dvScratch           []driver.Value
	autoParamTplScratch []byte
	autoParamScratch    []ParamValue
}

// OpenDirectSession opens a dedicated DirectSession backed by a single *sqlConn
// on this Connector.
func (c *Connector) OpenDirectSession() (*DirectSession, error) {
	if c == nil {
		return nil, fmt.Errorf("treedb/sql: nil connector")
	}
	return &DirectSession{
		conn: &sqlConn{connector: c},
	}, nil
}

// BeginTx starts a driver-managed MVCC transaction on the underlying *sqlConn.
func (s *DirectSession) BeginTx(ctx context.Context, opts driver.TxOptions) error {
	if s == nil || s.closed || s.conn == nil {
		return driver.ErrBadConn
	}
	if s.hasTx {
		return fmt.Errorf("%w: nested transactions are not supported", ErrTransactionsUnsupported)
	}
	if err := s.conn.beginMVCCInto(ctx, opts, &s.inlineTx); err != nil {
		s.inlineTx = sqlTx{}
		return err
	}
	s.hasTx = true
	return nil
}

// Commit commits the active transaction started via BeginTx.
func (s *DirectSession) Commit() error {
	return s.CommitContext(context.Background())
}

// CommitContext commits the active transaction using ctx for lock-wait
// cancellation and pre-wait callbacks (such as pgwire reply flushing before DDL
// barrier waits).
func (s *DirectSession) CommitContext(ctx context.Context) error {
	if s == nil || s.closed || s.conn == nil {
		return driver.ErrBadConn
	}
	if !s.hasTx {
		return fmt.Errorf("treedb/sql: transaction already closed")
	}
	s.hasTx = false
	defer func() {
		s.hasTx = false
		s.inlineTx = sqlTx{}
	}()
	return s.inlineTx.CommitContext(ctx)
}

// Rollback aborts the active transaction started via BeginTx.
func (s *DirectSession) Rollback() error {
	if s == nil || s.closed || s.conn == nil {
		return driver.ErrBadConn
	}
	if !s.hasTx {
		return fmt.Errorf("treedb/sql: transaction already closed")
	}
	s.hasTx = false
	defer func() {
		s.hasTx = false
		s.inlineTx = sqlTx{}
	}()
	return s.inlineTx.Rollback()
}

// InTx reports whether an active transaction exists on this session.
func (s *DirectSession) InTx() bool {
	return s != nil && !s.closed && s.conn != nil && (s.hasTx || s.conn.activeTx != nil)
}

// Close rolls back any active transaction and closes the underlying *sqlConn
// (releasing advisory locks, dropping temp tables, and clearing session state).
func (s *DirectSession) Close() error {
	if s == nil || s.closed {
		return nil
	}
	s.closed = true
	var firstErr error
	if s.hasTx {
		s.hasTx = false
		_ = s.inlineTx.Rollback()
		s.inlineTx = sqlTx{}
	}
	if s.conn != nil {
		firstErr = s.conn.Close()
		s.conn = nil
	}
	clear(s.rowScratch)
	s.rowScratch = nil
	clear(s.dvScratch)
	s.dvScratch = nil
	s.autoParamTplScratch = nil
	clear(s.autoParamScratch)
	s.autoParamScratch = nil
	return firstErr
}

func (s *DirectSession) leaseAutoParamScratch(sqlLen int) ([]byte, []ParamValue) {
	var tpl []byte
	if sqlLen+32 > autoParamStackTplSize && sqlLen <= maxAutoParamSQLLen {
		tpl = s.autoParamTplScratch
		s.autoParamTplScratch = nil
		if cap(tpl) < sqlLen+32 {
			tpl = make([]byte, 0, sqlLen+32)
		}
	}
	params := s.autoParamScratch
	s.autoParamScratch = nil
	if cap(params) < maxAutoParamLiterals {
		params = make([]ParamValue, 0, maxAutoParamLiterals)
	}
	return tpl, params
}

func (s *DirectSession) releaseAutoParamScratch(tpl []byte, params []ParamValue) {
	if cap(tpl) > 0 && cap(tpl) <= maxAutoParamSQLLen+64 {
		s.autoParamTplScratch = tpl[:0]
	}
	if cap(params) > 0 && cap(params) <= maxAutoParamLiterals {
		clear(params)
		s.autoParamScratch = params[:0]
	}
}

// ExecDirect executes a non-row-returning SQL statement directly on the session.
// When preParsed is non-nil, parsing is skipped completely. When preParsed is
// nil, queryStr may be an ephemeral string (cloned only on parse-cache miss or
// retention paths).
func (s *DirectSession) ExecDirect(ctx context.Context, queryStr string, preParsed Stmt, args []driver.NamedValue) (int64, error) {
	return s.execDirectCore(ctx, queryStr, preParsed, nil, false, args)
}

// ExecDirectParams executes a non-row-returning SQL statement using pre-typed
// []ParamValue parameters without driver.NamedValue boxing. When preParsed is
// nil and params is empty, general literal auto-parameterization is attempted.
func (s *DirectSession) ExecDirectParams(ctx context.Context, queryStr string, preParsed Stmt, params []ParamValue) (int64, error) {
	return s.execDirectCore(ctx, queryStr, preParsed, params, true, nil)
}

func startsWithInsertKeyword(s string) bool {
	i := 0
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		i++
	}
	if len(s)-i < 7 {
		return false
	}
	if (s[i]|0x20) != 'i' || (s[i+1]|0x20) != 'n' || (s[i+2]|0x20) != 's' ||
		(s[i+3]|0x20) != 'e' || (s[i+4]|0x20) != 'r' || (s[i+5]|0x20) != 't' {
		return false
	}
	c := s[i+6]
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func (s *DirectSession) execDirectCore(ctx context.Context, queryStr string, preParsed Stmt, params []ParamValue, useParams bool, args []driver.NamedValue) (int64, error) {
	if s == nil || s.closed || s.conn == nil {
		return 0, driver.ErrBadConn
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	c := s.conn
	if preParsed != nil {
		if c.txAbortedByDeadlock {
			return 0, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
		}
		undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
		var (
			res driver.Result
			err error
		)
		if useParams {
			res, err = c.execDMLASTParams(ctx, preParsed, params)
		} else {
			res, err = c.execDMLAST(ctx, preParsed, args)
		}
		c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
		return directResultRowsAffected(res, err)
	}

	if !isTriviallySingleStatement(queryStr) {
		var (
			res driver.Result
			err error
		)
		if useParams {
			res, err = c.execContextParams(ctx, strings.Clone(queryStr), params)
		} else {
			res, err = c.ExecContext(ctx, strings.Clone(queryStr), args)
		}
		return directResultRowsAffected(res, err)
	}

	rawArgs := args
	if useParams && len(params) > 0 {
		rawArgs = paramValuesToNamedValues(params)
	}

	if c.txAbortedByDeadlock {
		if kind, ok := matchSQLTxnControl(queryStr); ok {
			res, err := c.execSQLTxnControl(ctx, kind, rawArgs)
			return directResultRowsAffected(res, err)
		}
		if kind, spName, matched, err := matchSQLSavepointControl(queryStr); matched {
			if err != nil {
				return 0, err
			}
			res, err := c.execSQLSavepointControl(ctx, kind, strings.Clone(spName), rawArgs)
			return directResultRowsAffected(res, err)
		}
		return 0, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}

	if kind, ok := matchSQLTxnControl(queryStr); ok {
		res, err := c.execSQLTxnControl(ctx, kind, rawArgs)
		return directResultRowsAffected(res, err)
	}
	if kind, spName, matched, err := matchSQLSavepointControl(queryStr); matched {
		if err != nil {
			return 0, err
		}
		res, err := c.execSQLSavepointControl(ctx, kind, strings.Clone(spName), rawArgs)
		return directResultRowsAffected(res, err)
	}
	if sessCmd, matched, err := matchSQLSessionSet(queryStr); matched {
		if err != nil {
			return 0, err
		}
		res, err := c.execSessionSetting(sessCmd, rawArgs)
		return directResultRowsAffected(res, err)
	}
	if IsCopyFromFileStatement(queryStr) {
		res, err := c.execCopyFromFile(ctx, strings.Clone(queryStr), rawArgs)
		return directResultRowsAffected(res, err)
	}

	autoParamTooManyLiterals := false
	if (!useParams && len(args) == 0) || (useParams && len(params) == 0) {
		tplBuf, paramsBuf := s.leaseAutoParamScratch(len(queryStr))
		stmt, autoParams, autoOK, tooMany := parseAutoParameterizedWithCacheInfo(c.connector.cfg.parseCache, queryStr, tplBuf, paramsBuf)
		if autoOK {
			undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
			res, err := c.execDMLASTParams(ctx, stmt, autoParams)
			c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
			s.releaseAutoParamScratch(tplBuf, autoParams)
			return directResultRowsAffected(res, err)
		}
		autoParamTooManyLiterals = tooMany
		s.releaseAutoParamScratch(tplBuf, paramsBuf)
	}

	cache := c.connector.cfg.parseCache
	if cache == nil {
		cache = defaultParseCache
	}
	var (
		stmt Stmt
		err  error
	)
	if cached, ok := cache.Get(queryStr); ok {
		stmt = cached
	} else if len(queryStr) > maxAutoParamSQLLen || (autoParamTooManyLiterals && len(queryStr) >= ephemeralLargeLiteralSQLMinLen) {
		if startsWithInsertKeyword(queryStr) {
			arena := acquireParserLitArena()
			stmt, err = parseSQLWithLitArena(queryStr, true, arena)
			if err != nil {
				arena.release()
				return 0, err
			}
			if st, ok := stmt.(*InsertStmt); ok && st.OnConflict == nil && len(st.Returning) == 0 && st.Select == nil {
				// Plain INSERT ... VALUES (...) encodes all row values into owned
				// document bytes before execDirectCore returns and never retains
				// AST or literal slices into queryStr across statements.
				st.Table = strings.Clone(st.Table)
				for i := range st.Columns {
					st.Columns[i] = strings.Clone(st.Columns[i])
				}
				defer arena.release()
			} else {
				arena.release()
				cloned := strings.Clone(queryStr)
				arena2 := acquireParserLitArena()
				stmt, err = parseSQLWithLitArena(cloned, true, arena2)
				if err != nil {
					arena2.release()
					return 0, err
				}
				switch stmt.(type) {
				case *InsertStmt, *UpdateStmt, *DeleteStmt:
					defer arena2.release()
				default:
					// Non-DML statements (e.g. PREPARE, CREATE VIEW) may retain AST
					// nodes beyond this call, so leave the arena unpooled for GC.
				}
			}
		} else {
			cloned := strings.Clone(queryStr)
			arena := acquireParserLitArena()
			stmt, err = parseSQLWithLitArena(cloned, true, arena)
			if err != nil {
				arena.release()
				return 0, err
			}
			switch stmt.(type) {
			case *InsertStmt, *UpdateStmt, *DeleteStmt:
				// Single-use DML ASTs never escape execDMLAST / execDMLASTParams
				// or enter ParseCache; release on both success and error paths.
				defer arena.release()
			default:
				// Non-DML statements (e.g. PREPARE, CREATE VIEW) may retain AST
				// nodes beyond this call, so leave the arena unpooled for GC.
			}
		}
	} else {
		cloned := strings.Clone(queryStr)
		stmt, err = parseSQL(cloned, true)
		if err != nil {
			return 0, err
		}
		cache.putOwned(cloned, stmt)
	}
	undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
	var res driver.Result
	if useParams {
		res, err = c.execDMLASTParams(ctx, stmt, params)
	} else {
		res, err = c.execDMLAST(ctx, stmt, args)
	}
	c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
	return directResultRowsAffected(res, err)
}

func directResultRowsAffected(res driver.Result, err error) (int64, error) {
	if err != nil || res == nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

func isTriviallySingleStatement(s string) bool {
	idx := strings.IndexByte(s, ';')
	if idx < 0 {
		return true
	}
	for i := idx + 1; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t', '\n', '\r', '\f', '\v':
		default:
			return false
		}
	}
	return true
}

func (s *DirectSession) openDriverRows(ctx context.Context, queryStr string, preParsed Stmt, args []driver.NamedValue) (driver.Rows, error) {
	return s.openDriverRowsCore(ctx, queryStr, preParsed, nil, false, args)
}

func (s *DirectSession) openDriverRowsCore(ctx context.Context, queryStr string, preParsed Stmt, params []ParamValue, useParams bool, args []driver.NamedValue) (driver.Rows, error) {
	if s == nil || s.closed || s.conn == nil {
		return nil, driver.ErrBadConn
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c := s.conn
	if c.txAbortedByDeadlock {
		return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	stmt := preParsed
	if stmt == nil {
		if showKind, ok := matchSQLSessionShow(queryStr); ok {
			rawArgs := args
			if useParams && len(params) > 0 {
				rawArgs = paramValuesToNamedValues(params)
			}
			return c.querySessionShow(ctx, showKind, rawArgs)
		}
		autoParamTooManyLiterals := false
		if (!useParams && len(args) == 0) || (useParams && len(params) == 0) {
			tplBuf, paramsBuf := s.leaseAutoParamScratch(len(queryStr))
			autoStmt, autoParams, autoOK, tooMany := parseAutoParameterizedWithCacheInfo(c.connector.cfg.parseCache, queryStr, tplBuf, paramsBuf)
			if autoOK {
				undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
				prevPool := c.sessionSettingsCache.poolQueryRows
				c.sessionSettingsCache.poolQueryRows = true
				defer c.restorePoolQueryRows(prevPool)
				rows, err := c.execQueryASTParams(ctx, autoStmt, autoParams)
				c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
				s.releaseAutoParamScratch(tplBuf, autoParams)
				return rows, err
			}
			autoParamTooManyLiterals = tooMany
			s.releaseAutoParamScratch(tplBuf, paramsBuf)
		}
		cache := c.connector.cfg.parseCache
		if cache == nil {
			cache = defaultParseCache
		}
		var err error
		if cached, ok := cache.Get(queryStr); ok {
			stmt = cached
		} else if len(queryStr) > maxAutoParamSQLLen || (autoParamTooManyLiterals && len(queryStr) >= ephemeralLargeLiteralSQLMinLen) {
			cloned := strings.Clone(queryStr)
			arena := acquireParserLitArena()
			stmt, err = parseSQLWithLitArena(cloned, true, arena)
			if err != nil {
				arena.release()
				return nil, err
			}
			if sel, ok := stmt.(*SelectStmt); ok {
				// All driver.Rows implementations returned by execQueryAST /
				// execQueryASTParams materialize synchronously before
				// openDriverRowsCore returns. Clear sel.ephemeralArena before
				// releasing the arena because inferSelectOutputSQLTypes retains
				// sel in selectOutputTypesCacheTable.
				sel.ephemeralArena = arena
				defer func() {
					sel.ephemeralArena = nil
					arena.release()
				}()
			}
			// Non-SelectStmt statements (e.g. PREPARE, DML RETURNING) may
			// retain AST nodes beyond this call, so leave the arena unpooled
			// for GC.
		} else {
			cloned := strings.Clone(queryStr)
			stmt, err = parseSQL(cloned, true)
			if err != nil {
				return nil, err
			}
			cache.putOwned(cloned, stmt)
		}
	}
	undoActive, prevInStmt, undoStart := c.beginAutocommitSessionUndo(ctx)
	prevPool := c.sessionSettingsCache.poolQueryRows
	c.sessionSettingsCache.poolQueryRows = true
	defer c.restorePoolQueryRows(prevPool)
	var (
		rows driver.Rows
		err  error
	)
	if useParams {
		rows, err = c.execQueryASTParams(ctx, stmt, params)
	} else {
		rows, err = c.execQueryAST(ctx, stmt, args)
	}
	c.finishAutocommitSessionUndo(undoActive, prevInStmt, undoStart, err)
	return rows, err
}

// QueryDirect executes a row-returning SQL statement and streams each row as
// typed []query.Value directly into onRow without database/sql driver.Value
// boxing on hot row implementations (*queryRows, *memTableRows, *streamedRows).
// The cols slice passed to onCols is read-only and must not be mutated in place
// (it remains valid to read after QueryDirect returns).
// The slice passed to onRow (and any borrowed Bytes inside its values) is valid
// only for the duration of the callback and must not be mutated.
// The underlying driver.Rows is always closed before QueryDirect returns.
func (s *DirectSession) QueryDirect(
	ctx context.Context,
	queryStr string,
	preParsed Stmt,
	args []driver.NamedValue,
	onCols func(cols []string) error,
	onRow func(vals []query.Value) error,
) (count int64, retErr error) {
	rows, err := s.openDriverRowsCore(ctx, queryStr, preParsed, nil, false, args)
	if err != nil {
		return 0, err
	}
	return s.streamDirectRows(ctx, rows, onCols, onRow)
}

// QueryDirectParams executes a row-returning SQL statement using pre-typed
// []ParamValue parameters without driver.NamedValue boxing and streams rows
// into onRow. When preParsed is nil and params is empty, general literal
// auto-parameterization is attempted. The cols slice passed to onCols is
// read-only and must not be mutated in place (it remains valid to read after
// QueryDirectParams returns).
func (s *DirectSession) QueryDirectParams(
	ctx context.Context,
	queryStr string,
	preParsed Stmt,
	params []ParamValue,
	onCols func(cols []string) error,
	onRow func(vals []query.Value) error,
) (count int64, retErr error) {
	rows, err := s.openDriverRowsCore(ctx, queryStr, preParsed, params, true, nil)
	if err != nil {
		return 0, err
	}
	return s.streamDirectRows(ctx, rows, onCols, onRow)
}

func (s *DirectSession) streamDirectRows(
	ctx context.Context,
	rows driver.Rows,
	onCols func(cols []string) error,
	onRow func(vals []query.Value) error,
) (count int64, retErr error) {
	// Lease scratch slices into locals so a re-entrant QueryDirect invoked
	// inside onCols/onRow gets isolated scratch without clobbering the outer
	// iteration.
	rowScratch := s.rowScratch
	s.rowScratch = nil
	dvScratch := s.dvScratch
	s.dvScratch = nil
	defer func() {
		if cerr := rows.Close(); cerr != nil && retErr == nil {
			retErr = cerr
		}
		clear(rowScratch)
		if cap(rowScratch) <= 64 {
			s.rowScratch = rowScratch[:0]
		}
		if cap(dvScratch) > 0 {
			clear(dvScratch)
			if cap(dvScratch) <= 64 {
				s.dvScratch = dvScratch[:0]
			}
		}
	}()

	cols := rows.Columns()
	if onCols != nil {
		if err := onCols(cols); err != nil {
			return 0, err
		}
	}
	nCols := len(cols)
	if cap(rowScratch) < nCols {
		rowScratch = make([]query.Value, nCols)
	} else {
		rowScratch = rowScratch[:nCols]
	}

	switch r := rows.(type) {
	case *streamedRows:
		for {
			if err := ctx.Err(); err != nil {
				return count, err
			}
			ok, err := nextStreamedRowValues(r, rowScratch)
			if err != nil {
				return count, err
			}
			if !ok {
				return count, nil
			}
			if onRow != nil {
				if err := onRow(rowScratch); err != nil {
					return count, err
				}
			}
			count++
		}
	case *memTableRows:
		for {
			if err := ctx.Err(); err != nil {
				return count, err
			}
			ok, err := nextMemTableRowValues(r, rowScratch)
			if err != nil {
				return count, err
			}
			if !ok {
				return count, nil
			}
			if onRow != nil {
				if err := onRow(rowScratch); err != nil {
					return count, err
				}
			}
			count++
		}
	case *queryRows:
		for {
			if err := ctx.Err(); err != nil {
				return count, err
			}
			ok, err := nextQueryRowValues(r, rowScratch)
			if err != nil {
				return count, err
			}
			if !ok {
				return count, nil
			}
			if onRow != nil {
				if err := onRow(rowScratch); err != nil {
					return count, err
				}
			}
			count++
		}
	default:
		if cap(dvScratch) < nCols {
			dvScratch = make([]driver.Value, nCols)
		} else {
			dvScratch = dvScratch[:nCols]
		}
		for {
			if err := ctx.Err(); err != nil {
				return count, err
			}
			ok, err := nextFallbackDriverRowValues(rows, dvScratch, rowScratch)
			if err != nil {
				return count, err
			}
			if !ok {
				return count, nil
			}
			if onRow != nil {
				if err := onRow(rowScratch); err != nil {
					return count, err
				}
			}
			count++
		}
	}
}

// DirectRows is a cursor over a row-returning query executed via
// DirectSession.OpenDirectRows, supporting incremental fetching (such as PG
// Extended Query portal suspension with maxRows > 0) without driver.Value
// boxing on hot row types.
type DirectRows struct {
	ctx       context.Context
	rows      driver.Rows
	cols      []string
	dvScratch []driver.Value
	closed    bool
}

// OpenDirectRows executes a row-returning query and returns a *DirectRows
// cursor that the caller must close via Close().
func (s *DirectSession) OpenDirectRows(ctx context.Context, queryStr string, preParsed Stmt, args []driver.NamedValue) (*DirectRows, error) {
	rows, err := s.openDriverRows(ctx, queryStr, preParsed, args)
	if err != nil {
		return nil, err
	}
	return &DirectRows{
		ctx:  ctx,
		rows: rows,
		cols: rows.Columns(),
	}, nil
}

// Columns returns the result column names. The returned slice is read-only and
// must not be mutated in place.
func (r *DirectRows) Columns() []string {
	if r == nil {
		return nil
	}
	return r.cols
}

// NextValues reads the next row into dst (growing dst if needed) and returns
// (row, true, nil) on success, (nil, false, nil) on EOF, or (nil, false, err)
// on error. Any borrowed Bytes inside the returned values are read-only and
// valid only until the next NextValues call or Close.
func (r *DirectRows) NextValues(dst []query.Value) ([]query.Value, bool, error) {
	if r == nil || r.closed || r.rows == nil {
		return nil, false, nil
	}
	if r.ctx != nil {
		if err := r.ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	nCols := len(r.cols)
	if cap(dst) < nCols {
		dst = make([]query.Value, nCols)
	} else {
		dst = dst[:nCols]
	}
	switch src := r.rows.(type) {
	case *streamedRows:
		ok, err := nextStreamedRowValues(src, dst)
		if err != nil || !ok {
			return nil, false, err
		}
		return dst, true, nil
	case *memTableRows:
		ok, err := nextMemTableRowValues(src, dst)
		if err != nil || !ok {
			return nil, false, err
		}
		return dst, true, nil
	case *queryRows:
		ok, err := nextQueryRowValues(src, dst)
		if err != nil || !ok {
			return nil, false, err
		}
		return dst, true, nil
	default:
		if cap(r.dvScratch) < nCols {
			r.dvScratch = make([]driver.Value, nCols)
		} else {
			r.dvScratch = r.dvScratch[:nCols]
		}
		ok, err := nextFallbackDriverRowValues(r.rows, r.dvScratch, dst)
		if err != nil || !ok {
			return nil, false, err
		}
		return dst, true, nil
	}
}

// Close releases the underlying driver.Rows resources. It is idempotent.
func (r *DirectRows) Close() error {
	if r == nil || r.closed {
		return nil
	}
	r.closed = true
	var err error
	if r.rows != nil {
		err = r.rows.Close()
		r.rows = nil
	}
	clear(r.dvScratch)
	r.dvScratch = nil
	return err
}

// --- Session metadata & advisory lock helpers for protocol/pgwire ---

// PreparedStatementQuery returns the SQL-level PREPARE inner Stmt for name.
func (s *DirectSession) PreparedStatementQuery(name string) (Stmt, bool) {
	if s == nil || s.closed || s.conn == nil {
		return nil, false
	}
	if ps := s.conn.prepared[name]; ps != nil && ps.Query != nil {
		return ps.Query, true
	}
	return nil, false
}

// DescribePGPopulateRecord resolves column metadata for json[b]_populate_record*
// using this session's search_path and catalog context.
func (s *DirectSession) DescribePGPopulateRecord(tf *TableFunc, colAliases []string) []VirtualCatalogColumn {
	if tf == nil || !isPopulateRecordFunc(tf.Name) {
		return nil
	}
	schema := tf.populateSchema
	if schema == nil {
		var err error
		if s != nil && !s.closed && s.conn != nil && s.conn.connector != nil && s.conn.connector.mgr != nil {
			ctx := &catalogContext{Context: context.Background(), conn: s.conn}
			schema, err = resolvePopulateRecordSchema(ctx, s.conn.connector.mgr, tf, colAliases, s.conn.currentSearchPath())
		} else {
			return nil
		}
		if err != nil {
			return nil
		}
	}
	cols := make([]VirtualCatalogColumn, len(schema.output))
	for i, col := range schema.output {
		cols[i] = VirtualCatalogColumn{Name: col.name, OID: uint32(col.oid)}
	}
	return cols
}

// ResolveSessionRelation resolves an unqualified relation name against this
// session's active search_path.
func (s *DirectSession) ResolveSessionRelation(ctx context.Context, name string) (string, bool) {
	if s == nil || s.closed || s.conn == nil || s.conn.connector == nil || s.conn.connector.mgr == nil || name == "" || strings.Contains(name, ".") {
		return name, true
	}
	if s.conn.hasCustomSearchPath() {
		catCtx := &catalogContext{Context: ctx, conn: s.conn}
		return resolveExistingRelation(catCtx, s.conn.connector.mgr, s.conn.currentSearchPath(), name)
	}
	return name, true
}

// LookupSessionViewSelect looks up a view definition visible to this session.
func (s *DirectSession) LookupSessionViewSelect(ctx context.Context, name string) (*SelectStmt, bool, error) {
	if s == nil || s.closed || s.conn == nil || s.conn.connector == nil || s.conn.connector.mgr == nil {
		return nil, false, nil
	}
	catCtx := &catalogContext{Context: ctx, conn: s.conn}
	return LookupViewSelect(catCtx, s.conn.connector.mgr, name)
}

// HasXactAdvisoryLocks reports whether this session currently holds any
// transaction-scoped advisory locks.
func (s *DirectSession) HasXactAdvisoryLocks() bool {
	if s == nil || s.closed || s.conn == nil {
		return false
	}
	return s.conn.HasXactAdvisoryLocks()
}

// HasSessionAdvisoryLocks reports whether this session currently holds any
// session-scoped advisory locks.
func (s *DirectSession) HasSessionAdvisoryLocks() bool {
	if s == nil || s.closed || s.conn == nil {
		return false
	}
	return s.conn.HasSessionAdvisoryLocks()
}

// ReleaseXactAdvisoryLocks releases all transaction-scoped advisory locks.
func (s *DirectSession) ReleaseXactAdvisoryLocks() {
	if s == nil || s.closed || s.conn == nil {
		return
	}
	s.conn.ReleaseXactAdvisoryLocks()
}

// RollbackXactAdvisoryLocksToTopSavepoint rolls back transaction-scoped
// advisory locks to the top savepoint (or releases all if none).
func (s *DirectSession) RollbackXactAdvisoryLocksToTopSavepoint() {
	if s == nil || s.closed || s.conn == nil {
		return
	}
	s.conn.RollbackXactAdvisoryLocksToTopSavepoint()
}

// ReleaseSessionAdvisoryLocks releases all session-scoped advisory locks.
func (s *DirectSession) ReleaseSessionAdvisoryLocks() {
	if s == nil || s.closed || s.conn == nil {
		return
	}
	s.conn.ReleaseSessionAdvisoryLocks()
}

// EnterImplicitXact enters an implicit transaction advisory lock scope and
// returns a function to exit it.
func (s *DirectSession) EnterImplicitXact() func() {
	if s == nil || s.closed || s.conn == nil {
		return nil
	}
	return s.conn.EnterImplicitXact()
}

// --- Zero-boxing row readers ---

func unsafeStringBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

func nextStreamedRowValues(r *streamedRows, dst []query.Value) (bool, error) {
	if r.pos >= r.numRows {
		return false, nil
	}
	base := r.pos * r.numCols
	r.pos++
	for i := range dst {
		if i >= r.numCols {
			dst[i] = query.NullValue()
			continue
		}
		cell := r.cells[base+i]
		switch cell.kind {
		case query.KindBool:
			dst[i] = query.BoolValue(cell.i64 != 0)
		case query.KindInt64:
			dst[i] = query.Int64Value(cell.i64)
		case query.KindFloat64:
			dst[i] = query.Float64Value(math.Float64frombits(uint64(cell.i64)))
		case query.KindString:
			if cell.size == 0 {
				dst[i] = query.Value{Kind: query.KindString}
			} else {
				off := int(cell.i64)
				dst[i] = query.StringBytesValue(unsafeStringBytes(r.strSlab[off : off+cell.size]))
			}
		case query.KindBytes:
			if cell.size == 0 {
				dst[i] = query.BytesValue(nil)
			} else {
				off := int(cell.i64)
				end := off + cell.size
				dst[i] = query.BytesValue(r.byteBuf[off:end:end])
			}
		default:
			dst[i] = query.NullValue()
		}
	}
	return true, nil
}

func nextMemTableRowValues(r *memTableRows, dst []query.Value) (bool, error) {
	if r.pos >= len(r.rows) {
		return false, nil
	}
	row := r.rows[r.pos]
	r.pos++
	for i := range dst {
		if i >= len(row) {
			dst[i] = query.NullValue()
			continue
		}
		if i < len(r.asPGArrayCols) && r.asPGArrayCols[i] {
			qv, err := queryValueToPGArrayQueryValue(row[i])
			if err != nil {
				return false, err
			}
			dst[i] = qv
			continue
		}
		v := row[i]
		if v.IsNullOrMissing() {
			dst[i] = query.NullValue()
		} else {
			dst[i] = v
		}
	}
	return true, nil
}

func nextQueryRowValues(r *queryRows, dst []query.Value) (bool, error) {
	if r.postDistinct {
		for {
			if r.postLimit > 0 && r.postEmitted >= r.postLimit {
				return false, nil
			}
			ok, err := populateQueryRowValues(r, dst)
			if err != nil || !ok {
				return ok, err
			}
			key := formatDistinctQueryValuesKey(dst)
			if _, dup := r.seenDistinct[key]; dup {
				continue
			}
			r.seenDistinct[key] = struct{}{}
			if r.postSkipped < r.postOffset {
				r.postSkipped++
				continue
			}
			r.postEmitted++
			return true, nil
		}
	}
	return populateQueryRowValues(r, dst)
}

func populateQueryRowValues(r *queryRows, dst []query.Value) (bool, error) {
	if r.pos >= len(r.rows) {
		return false, nil
	}
	row := r.rows[r.pos]
	r.pos++

	if len(r.joinExtracts) > 0 {
		for i := range dst {
			dst[i] = query.NullValue()
		}
		for _, je := range r.joinExtracts {
			if je.OutColIdx >= len(dst) {
				continue
			}
			var v query.Value
			if je.SourceColIdx >= 0 && je.SourceColIdx < len(row.Values) {
				v = row.Values[je.SourceColIdx]
			}
			if je.Field != "" {
				v = lookupObjectPath(v, je.Field)
			}
			qv, err := convertQueryRowCell(r, je.OutColIdx, v)
			if err != nil {
				return false, err
			}
			dst[je.OutColIdx] = qv
		}
		return true, nil
	}

	for i := range dst {
		if i >= len(row.Values) {
			dst[i] = query.NullValue()
			continue
		}
		qv, err := convertQueryRowCell(r, i, row.Values[i])
		if err != nil {
			return false, err
		}
		dst[i] = qv
	}
	return true, nil
}

func convertQueryRowCell(r *queryRows, colIdx int, v query.Value) (query.Value, error) {
	if colIdx == r.docColIdx {
		dv, err := r.formatDocValue(v)
		if err != nil {
			return query.Value{}, err
		}
		return driverValueToQueryValue(dv), nil
	}
	if colIdx < len(r.asTextCols) && r.asTextCols[colIdx] {
		return queryValueToTextQueryValue(v)
	}
	if colIdx < len(r.asPGArrayCols) && r.asPGArrayCols[colIdx] {
		return queryValueToPGArrayQueryValue(v)
	}
	if v.IsNullOrMissing() {
		return query.NullValue(), nil
	}
	return v, nil
}

func queryValueToTextQueryValue(v query.Value) (query.Value, error) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return query.NullValue(), nil
	case query.KindBool:
		if v.Bool {
			return query.StringValue("true"), nil
		}
		return query.StringValue("false"), nil
	case query.KindInt64:
		return query.StringValue(strconv.FormatInt(v.I64, 10)), nil
	case query.KindUint64:
		return query.StringValue(strconv.FormatUint(v.U64, 10)), nil
	case query.KindFloat64:
		return query.StringValue(strconv.FormatFloat(v.F64, 'g', -1, 64)), nil
	case query.KindString:
		return v, nil
	case query.KindBytes:
		return query.StringBytesValue(v.Bytes), nil
	case query.KindArray:
		b, err := json.Marshal(queryValueToJSONAnyArray(v))
		if err != nil {
			return query.Value{}, err
		}
		return query.StringBytesValue(b), nil
	case query.KindObject:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return query.Value{}, err
		}
		return query.StringBytesValue(b), nil
	default:
		return query.NullValue(), nil
	}
}

func queryValueToPGArrayQueryValue(v query.Value) (query.Value, error) {
	if v.IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if v.Kind == query.KindArray {
		dims, err := validateSQLPGArrayShape(v.Elems)
		if err != nil {
			return query.Value{}, err
		}
		for _, d := range dims {
			if d == 0 {
				return query.StringValue("{}"), nil
			}
		}
		b, err := query.FormatValueString(v, nil)
		if err != nil {
			return query.Value{}, err
		}
		return query.StringBytesValue(b), nil
	}
	return v, nil
}

func formatDistinctQueryValuesKey(vals []query.Value) string {
	var b strings.Builder
	for i := range vals {
		if i > 0 {
			b.WriteByte(0)
		}
		v := vals[i]
		switch v.Kind {
		case query.KindMissing, query.KindNull:
			b.WriteString("N:")
		case query.KindBool:
			if v.Bool {
				b.WriteString("B:1")
			} else {
				b.WriteString("B:0")
			}
		case query.KindInt64:
			b.WriteString("I:")
			b.WriteString(strconv.FormatInt(v.I64, 10))
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				b.WriteString("I:")
				b.WriteString(strconv.FormatInt(int64(v.U64), 10))
			} else {
				s := strconv.FormatUint(v.U64, 10)
				b.WriteString("S:")
				b.WriteString(strconv.Itoa(len(s)))
				b.WriteByte(':')
				b.WriteString(s)
			}
		case query.KindFloat64:
			b.WriteString("F:")
			b.WriteString(strconv.FormatFloat(v.F64, 'g', -1, 64))
		case query.KindString:
			b.WriteString("S:")
			b.WriteString(strconv.Itoa(len(v.Bytes)))
			b.WriteByte(':')
			b.Write(v.Bytes)
		case query.KindBytes:
			b.WriteString("Y:")
			b.WriteString(strconv.Itoa(len(v.Bytes)))
			b.WriteByte(':')
			b.Write(v.Bytes)
		case query.KindArray:
			raw, _ := json.Marshal(queryValueToJSONAnyArray(v))
			b.WriteString("S:")
			b.WriteString(strconv.Itoa(len(raw)))
			b.WriteByte(':')
			b.Write(raw)
		case query.KindObject:
			raw, _ := json.Marshal(queryValueToJSONAny(v))
			b.WriteString("S:")
			b.WriteString(strconv.Itoa(len(raw)))
			b.WriteByte(':')
			b.Write(raw)
		default:
			b.WriteString("N:")
		}
	}
	return b.String()
}

func nextFallbackDriverRowValues(rows driver.Rows, dvScratch []driver.Value, dst []query.Value) (bool, error) {
	if err := rows.Next(dvScratch); err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	for i := range dst {
		if i < len(dvScratch) {
			dst[i] = directDriverValueToQueryValue(dvScratch[i])
		} else {
			dst[i] = query.NullValue()
		}
	}
	return true, nil
}

func directDriverValueToQueryValue(v driver.Value) query.Value {
	switch x := v.(type) {
	case int:
		return query.Int64Value(int64(x))
	case int32:
		return query.Int64Value(int64(x))
	case uint64:
		return query.Uint64Value(x)
	case float32:
		return query.Float64Value(float64(x))
	default:
		return driverValueToQueryValue(v)
	}
}
