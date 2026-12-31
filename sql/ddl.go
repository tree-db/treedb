package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

const (
	reservedViewsCollection               = "_treedb_sql_views"
	reservedRoleOIDsCollection            = "_treedb_sql_role_oids"
	reservedSequencesCollection           = "_treedb_sql_sequences"
	reservedCompressionProfilesCollection = "_treedb_sql_compression_profiles"
)

func isReservedInternalCollection(name string) bool {
	return name == reservedViewsCollection || name == reservedRoleOIDsCollection || name == reservedMatViewsCollection || name == reservedSequencesCollection || name == reservedCommentsCollection || name == reservedFunctionsCollection || name == reservedPartitionsCollection || name == reservedTypesCollection || name == reservedSchemasCollection || name == reservedTriggersCollection || name == reservedCompressionProfilesCollection
}

type tableCompressionProfileRecord struct {
	Table   string `json:"table"`
	Profile string `json:"profile"`
}

func parseSQLCompressionProfile(raw string) (collections.CompressionBalanceProfile, error) {
	p, err := collections.ParseCompressionBalanceProfile(raw)
	if err != nil {
		return collections.CompressionBalanceAuto, &SQLStateError{
			Code:    "22023",
			Message: fmt.Sprintf("invalid compression_profile %q", raw),
		}
	}
	return p, nil
}

func hasExplicitCompressionOption(opts []DDLOption) bool {
	for _, opt := range opts {
		if opt.Key == "compression_profile" || opt.Key == "compression_goal" {
			return true
		}
	}
	return false
}

func hasLikeIncludeStorage(stmt *CreateTableStmt) bool {
	if stmt == nil {
		return false
	}
	for _, lc := range stmt.Likes {
		if lc.IncludeStorage {
			return true
		}
	}
	return false
}

func extractCompressionProfileFromOptions(opts []DDLOption) (collections.CompressionBalanceProfile, bool, error) {
	var (
		profile  collections.CompressionBalanceProfile
		explicit bool
		prevKey  string
	)
	for _, opt := range opts {
		if opt.Key != "compression_profile" && opt.Key != "compression_goal" {
			continue
		}
		if opt.IsList {
			return collections.CompressionBalanceAuto, false, fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
		}
		parsed, err := parseSQLCompressionProfile(opt.Value)
		if err != nil {
			return collections.CompressionBalanceAuto, false, err
		}
		if explicit && parsed != profile {
			return collections.CompressionBalanceAuto, false, &SQLStateError{
				Code:    "22023",
				Message: fmt.Sprintf("conflicting %s (%s) and %s (%s)", prevKey, profile, opt.Key, parsed),
			}
		}
		profile = parsed
		explicit = true
		prevKey = opt.Key
	}
	return profile, explicit, nil
}

func metaCompressionBalanceProfile(meta collections.CollectionMeta) collections.CompressionBalanceProfile {
	if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.BalanceProfile != collections.CompressionBalanceAuto && meta.Options.ColumnStore.BalanceProfile.Valid() {
		return meta.Options.ColumnStore.BalanceProfile
	}
	if meta.Options.ColumnSidecars != nil && meta.Options.ColumnSidecars.BalanceProfile != collections.CompressionBalanceAuto && meta.Options.ColumnSidecars.BalanceProfile.Valid() {
		return meta.Options.ColumnSidecars.BalanceProfile
	}
	return collections.CompressionBalanceAuto
}

func typedColumnDeclaredTypesByName(meta collections.CollectionMeta) map[string]string {
	var out map[string]string
	add := func(name, path, decl string) {
		if decl == "" {
			return
		}
		if out == nil {
			out = make(map[string]string)
		}
		if name != "" {
			out[name] = decl
		}
		if path != "" {
			out[path] = decl
		}
	}
	if meta.Options.ColumnStore != nil {
		for _, c := range meta.Options.ColumnStore.Columns {
			add(c.Name, c.Path, c.DeclaredType)
		}
	}
	if meta.Options.ColumnSidecars != nil {
		for _, c := range meta.Options.ColumnSidecars.Columns {
			add(c.Name, c.Path, c.DeclaredType)
		}
	}
	return out
}

func lookupEffectiveTableCompressionProfile(mgr *collections.CollectionManager, meta collections.CollectionMeta) collections.CompressionBalanceProfile {
	if meta.Options.ColumnStore != nil || meta.Options.ColumnSidecars != nil {
		return metaCompressionBalanceProfile(meta)
	}
	if mgr != nil && meta.Name != "" && !isReservedInternalCollection(meta.Name) {
		if col, err := mgr.OpenCollection(reservedCompressionProfilesCollection); err == nil {
			if raw, gErr := col.Get([]byte(meta.Name)); gErr == nil && len(raw) > 0 {
				var rec tableCompressionProfileRecord
				if json.Unmarshal(raw, &rec) == nil {
					if parsed, pErr := collections.ParseCompressionBalanceProfile(rec.Profile); pErr == nil {
						return parsed
					}
				}
			}
		}
	}
	return collections.CompressionBalanceAuto
}

func recordTableCompressionProfile(ctx context.Context, mgr *collections.CollectionManager, table string, profile collections.CompressionBalanceProfile) error {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedCompressionProfilesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(reservedCompressionProfilesCollection)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		meta := collections.CollectionMeta{
			Name:    reservedCompressionProfilesCollection,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}
		if _, _, err = mgr.CreateCollectionWithStatus(meta); err != nil {
			return err
		}
		col, err = mgr.OpenCollection(reservedCompressionProfilesCollection)
	}
	if err != nil {
		return err
	}
	id := []byte(table)
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(tableCompressionProfileRecord{
		Table:   table,
		Profile: profile.String(),
	})
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace(id, payload)
		if err != nil || matched {
			return err
		}
	}
	_, err = col.InsertBatch([][]byte{id}, [][]byte{payload})
	return err
}

func deleteTableCompressionProfile(ctx context.Context, mgr *collections.CollectionManager, table string) error {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedCompressionProfilesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(reservedCompressionProfilesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	id := []byte(table)
	existing, err := col.Get(id)
	if err != nil || len(existing) == 0 {
		return err
	}
	return col.Delete(id)
}

func isCompressionOptionsOnlyAlter(stmt *AlterTableStmt) bool {
	if stmt == nil || len(stmt.Actions) == 0 {
		return false
	}
	for _, act := range stmt.Actions {
		if act.Kind != AlterActionSetOptions && act.Kind != AlterActionResetOptions {
			return false
		}
	}
	return true
}

func validateAlterCompressionOptions(actions []AlterTableAction) (collections.CompressionBalanceProfile, error) {
	profile := collections.CompressionBalanceAuto
	for _, act := range actions {
		switch act.Kind {
		case AlterActionSetOptions:
			for _, opt := range act.Options {
				if opt.Key != "compression_profile" && opt.Key != "compression_goal" {
					return collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: unsupported ALTER TABLE SET option %q", opt.Key)
				}
			}
			parsed, explicit, err := extractCompressionProfileFromOptions(act.Options)
			if err != nil {
				return collections.CompressionBalanceAuto, err
			}
			if explicit {
				profile = parsed
			}
		case AlterActionResetOptions:
			for _, key := range act.ResetKeys {
				if key != "compression_profile" && key != "compression_goal" {
					return collections.CompressionBalanceAuto, fmt.Errorf("treedb/sql: unsupported ALTER TABLE RESET option %q", key)
				}
			}
			profile = collections.CompressionBalanceAuto
		}
	}
	return profile, nil
}

func execAlterTableCompressionOptions(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTableStmt) error {
	targetProfile, err := validateAlterCompressionOptions(stmt.Actions)
	if err != nil {
		return err
	}
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	defer unlockBarrier()
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
	}
	meta := col.Meta()
	if meta.Options.ColumnStore != nil || meta.Options.ColumnSidecars != nil {
		if err := col.SetBalanceProfile(ctx, targetProfile); err != nil {
			return err
		}
		if err := deleteTableCompressionProfile(ctx, mgr, stmt.Table); err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
			return err
		}
		return nil
	}
	if targetProfile == collections.CompressionBalanceAuto {
		return deleteTableCompressionProfile(ctx, mgr, stmt.Table)
	}
	return recordTableCompressionProfile(ctx, mgr, stmt.Table, targetProfile)
}

var alterTempSeq atomic.Uint64

type tableLockKey struct {
	dbID  any
	table string
}

func makeTableLockKey(mgr *collections.CollectionManager, table string) tableLockKey {
	return tableLockKey{
		dbID:  mgr.BackendIdentity(),
		table: table,
	}
}

type ctxRWMutex struct {
	mu             sync.Mutex
	readers        int
	writer         bool
	waitingWriters int
	notify         chan struct{}
}

func (m *ctxRWMutex) ensureNotifyLocked() chan struct{} {
	if m.notify == nil {
		m.notify = make(chan struct{})
	}
	return m.notify
}

func (m *ctxRWMutex) broadcastLocked() {
	if m.notify != nil {
		close(m.notify)
		m.notify = nil
	}
}

func (m *ctxRWMutex) lock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if !m.writer && m.readers == 0 {
		if err := ctx.Err(); err != nil {
			m.mu.Unlock()
			return err
		}
		m.writer = true
		m.mu.Unlock()
		return nil
	}
	m.waitingWriters++
	for {
		if !m.writer && m.readers == 0 {
			if err := ctx.Err(); err != nil {
				m.waitingWriters--
				m.broadcastLocked()
				m.mu.Unlock()
				return err
			}
			m.waitingWriters--
			m.writer = true
			m.mu.Unlock()
			return nil
		}
		ch := m.ensureNotifyLocked()
		m.mu.Unlock()
		if err := collections.NotifyBeforeLockWait(ctx); err != nil {
			m.mu.Lock()
			m.waitingWriters--
			m.broadcastLocked()
			m.mu.Unlock()
			return err
		}
		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.waitingWriters--
			m.broadcastLocked()
			m.mu.Unlock()
			return ctx.Err()
		case <-ch:
			m.mu.Lock()
			if err := ctx.Err(); err != nil {
				m.waitingWriters--
				m.broadcastLocked()
				m.mu.Unlock()
				return err
			}
		}
	}
}

func (m *ctxRWMutex) rlock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	for {
		if !m.writer && m.waitingWriters == 0 {
			if err := ctx.Err(); err != nil {
				m.mu.Unlock()
				return err
			}
			m.readers++
			m.mu.Unlock()
			return nil
		}
		ch := m.ensureNotifyLocked()
		m.mu.Unlock()
		if err := collections.NotifyBeforeLockWait(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
			m.mu.Lock()
			if err := ctx.Err(); err != nil {
				m.mu.Unlock()
				return err
			}
		}
	}
}

func (m *ctxRWMutex) tryLock() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer || m.readers > 0 {
		return false
	}
	m.writer = true
	return true
}

func (m *ctxRWMutex) tryUpgradeLastReader() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writer || m.readers != 1 {
		return false
	}
	m.readers = 0
	m.writer = true
	return true
}

func (m *ctxRWMutex) unlock() {
	m.mu.Lock()
	m.writer = false
	m.broadcastLocked()
	m.mu.Unlock()
}

func (m *ctxRWMutex) runlock() {
	m.mu.Lock()
	m.readers--
	if m.readers == 0 {
		m.broadcastLocked()
	}
	m.mu.Unlock()
}

type tableLockEntry struct {
	mu              ctxRWMutex
	refs            int
	stagedCreates   int
	pendingSeqReset bool
	seqResetDone    chan struct{}
}

var (
	sqlTableLockMu sync.Mutex
	sqlTableLocks  = make(map[tableLockKey]*tableLockEntry)

	tempTableOwnerMu sync.Mutex
	tempTableOwners  = make(map[tableLockKey]uint64)
	nextTempOwnerSeq atomic.Uint64
)

func acquireTableStagedCreate(mgr *collections.CollectionManager, table string) {
	_ = acquireTableStagedCreateCtx(context.Background(), mgr, table)
}

func acquireTableStagedCreateCtx(ctx context.Context, mgr *collections.CollectionManager, table string) error {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	key := makeTableLockKey(mgr, table)
	sqlTableLockMu.Lock()
	for {
		entry := sqlTableLocks[key]
		if entry == nil {
			entry = &tableLockEntry{}
			sqlTableLocks[key] = entry
		}
		if ch := entry.seqResetDone; ch != nil {
			entry.refs++
			sqlTableLockMu.Unlock()
			select {
			case <-ch:
				sqlTableLockMu.Lock()
				entry.refs--
				if entry.refs == 0 {
					delete(sqlTableLocks, key)
				}
				continue
			case <-ctx.Done():
				sqlTableLockMu.Lock()
				entry.refs--
				if entry.refs == 0 {
					delete(sqlTableLocks, key)
				}
				sqlTableLockMu.Unlock()
				return ctx.Err()
			}
		}
		if err := ctx.Err(); err != nil {
			if entry.refs == 0 {
				delete(sqlTableLocks, key)
			}
			sqlTableLockMu.Unlock()
			return err
		}
		entry.refs++
		entry.stagedCreates++
		// Keep entry.pendingSeqReset intact so if this transaction rolls back
		// or drops the table before committing, the deferred reset still drains
		// once stagedCreates returns to 0 and no committed table exists.
		sqlTableLockMu.Unlock()
		return nil
	}
}

func releaseStagedCreateRefs(mgr *collections.CollectionManager, refs map[string]struct{}) {
	if mgr == nil || len(refs) == 0 {
		return
	}
	var needsReset []string
	sqlTableLockMu.Lock()
	for table := range refs {
		if table == "" || isReservedInternalCollection(table) {
			continue
		}
		key := makeTableLockKey(mgr, table)
		entry := sqlTableLocks[key]
		if entry == nil {
			continue
		}
		if entry.stagedCreates > 0 {
			entry.stagedCreates--
		}
		if entry.stagedCreates == 0 && entry.pendingSeqReset {
			entry.pendingSeqReset = false
			needsReset = append(needsReset, table)
		}
		entry.refs--
		if entry.refs == 0 {
			delete(sqlTableLocks, key)
		}
	}
	sqlTableLockMu.Unlock()
	for _, table := range needsReset {
		tryResetOrDeferAbortedTableSequence(mgr, table)
	}
}

func releaseTableLockEntry(key tableLockKey, entry *tableLockEntry, exclusive bool, mgr *collections.CollectionManager, table string) {
	sqlTableLockMu.Lock()
	if !exclusive {
		if entry.pendingSeqReset && entry.stagedCreates == 0 && entry.mu.tryUpgradeLastReader() {
			exclusive = true
		} else {
			entry.mu.runlock()
			entry.refs--
			if entry.refs == 0 {
				delete(sqlTableLocks, key)
			}
			sqlTableLockMu.Unlock()
			return
		}
	}
	for entry.pendingSeqReset {
		if entry.stagedCreates > 0 {
			break
		}
		entry.pendingSeqReset = false
		sqlTableLockMu.Unlock()
		resetAbortedTableSequenceLocked(mgr, table)
		sqlTableLockMu.Lock()
	}
	entry.mu.unlock()
	entry.refs--
	if entry.refs == 0 {
		delete(sqlTableLocks, key)
	}
	sqlTableLockMu.Unlock()
}

// tryResetOrDeferAbortedTableSequence performs resetAbortedTableSequenceLocked
// immediately if the table write lock is uncontested and no other live
// transaction has staged CREATE TABLE for this name. Otherwise it retains
// pendingSeqReset on the active tableLockEntry so the current lock holder (or
// last staged creator) drains it once safe. This avoids blocking canceled
// COMMITs, avoids leaking background goroutines, and ensures zero retained DB
// pointers once the lock entry's refcount hits 0.
func tryResetOrDeferAbortedTableSequence(mgr *collections.CollectionManager, table string) {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return
	}
	key := makeTableLockKey(mgr, table)
	sqlTableLockMu.Lock()
	entry := sqlTableLocks[key]
	if entry == nil {
		entry = &tableLockEntry{}
		sqlTableLocks[key] = entry
	}
	if entry.stagedCreates > 0 {
		entry.pendingSeqReset = true
		if entry.refs == 0 {
			delete(sqlTableLocks, key)
		}
		sqlTableLockMu.Unlock()
		return
	}
	entry.refs++
	if entry.mu.tryLock() {
		sqlTableLockMu.Unlock()
		resetAbortedTableSequenceLocked(mgr, table)
		releaseTableLockEntry(key, entry, true, mgr, table)
		return
	}
	entry.pendingSeqReset = true
	entry.refs--
	if entry.refs == 0 {
		delete(sqlTableLocks, key)
	}
	sqlTableLockMu.Unlock()
}

type tableLockGuard struct {
	key       tableLockKey
	entry     *tableLockEntry
	mgr       *collections.CollectionManager
	table     string
	exclusive bool
}

func (g *tableLockGuard) Release() {
	if g == nil || g.entry == nil {
		return
	}
	key := g.key
	entry := g.entry
	mgr := g.mgr
	table := g.table
	exclusive := g.exclusive
	*g = tableLockGuard{}
	releaseTableLockEntry(key, entry, exclusive, mgr, table)
}

var noopTableUnlock = func() {}

func acquireTableLockGuard(ctx context.Context, mgr *collections.CollectionManager, table string, exclusive bool) (tableLockGuard, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return tableLockGuard{}, err
		}
	}
	if mgr == nil || table == "" {
		return tableLockGuard{}, nil
	}
	key := makeTableLockKey(mgr, table)
	sqlTableLockMu.Lock()
	entry := sqlTableLocks[key]
	if entry == nil {
		entry = &tableLockEntry{}
		sqlTableLocks[key] = entry
	}
	entry.refs++
	sqlTableLockMu.Unlock()

	var lockErr error
	if exclusive {
		lockErr = entry.mu.lock(ctx)
	} else {
		lockErr = entry.mu.rlock(ctx)
	}
	if lockErr != nil {
		sqlTableLockMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(sqlTableLocks, key)
		}
		sqlTableLockMu.Unlock()
		return tableLockGuard{}, lockErr
	}
	return tableLockGuard{
		key:       key,
		entry:     entry,
		mgr:       mgr,
		table:     table,
		exclusive: exclusive,
	}, nil
}

func acquireTableReadLockGuard(ctx context.Context, mgr *collections.CollectionManager, table string) (tableLockGuard, error) {
	return acquireTableLockGuard(ctx, mgr, table, false)
}

func acquireTableWriteLockGuard(ctx context.Context, mgr *collections.CollectionManager, table string) (tableLockGuard, error) {
	return acquireTableLockGuard(ctx, mgr, table, true)
}

func acquireTableLock(ctx context.Context, mgr *collections.CollectionManager, table string, exclusive bool) (func(), error) {
	guard, err := acquireTableLockGuard(ctx, mgr, table, exclusive)
	if err != nil {
		return nil, err
	}
	if guard.entry == nil {
		return noopTableUnlock, nil
	}
	return guard.Release, nil
}

func acquireTableReadLock(ctx context.Context, mgr *collections.CollectionManager, table string) (func(), error) {
	return acquireTableLock(ctx, mgr, table, false)
}

func acquireTableWriteLock(ctx context.Context, mgr *collections.CollectionManager, table string) (func(), error) {
	return acquireTableLock(ctx, mgr, table, true)
}

// TableInfo describes one table returned by SHOW TABLES.
type TableInfo struct {
	Name              string
	Engine            collections.CollectionEngine
	PrimaryLayout     collections.PrimaryStorageLayout
	DocumentFormat    collections.DocumentFormat
	HasColumnSidecars bool
	IndexCount        int64
}

type mappedSQLColumnType struct {
	rowType       collections.RowColumnType
	colType       collections.ColumnStoreValueType
	isJSON        bool
	isVector      bool
	vectorDims    int
	arrayElemType string
}

func mapSQLColumnType(col ColumnDef) (mappedSQLColumnType, error) {
	if base, isArray := parseArrayColumnTypeName(col.TypeName); isArray {
		elemType, ok := normalizeArrayElementType(base)
		if !ok {
			return mappedSQLColumnType{}, fmt.Errorf("%w: unsupported array column type %q for column %q", ErrUnsupportedSQL, col.TypeName, col.Name)
		}
		return mappedSQLColumnType{
			rowType:       collections.RowColJSON,
			isJSON:        true,
			arrayElemType: elemType,
		}, nil
	}
	switch strings.ToUpper(strings.TrimSpace(col.TypeName)) {
	case "BIGINT", "INT8", "INT64", "INT", "INTEGER", "INT4", "SMALLINT", "INT2",
		"SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8", "OID":
		return mappedSQLColumnType{
			rowType: collections.RowColInt64,
			colType: collections.ColumnStoreValueInt64,
		}, nil
	case "UBIGINT", "UINT64", "UINT", "UINT32":
		return mappedSQLColumnType{
			rowType: collections.RowColUint64,
			colType: collections.ColumnStoreValueUint64,
		}, nil
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8", "FLOAT64", "FLOAT", "REAL", "FLOAT4",
		"NUMERIC", "DECIMAL":
		return mappedSQLColumnType{
			rowType: collections.RowColFloat64,
			colType: collections.ColumnStoreValueDouble,
		}, nil
	case "BOOL", "BOOLEAN":
		return mappedSQLColumnType{
			rowType: collections.RowColBool,
			colType: collections.ColumnStoreValueBool,
		}, nil
	case "TEXT", "STRING", "VARCHAR", "CHAR", "NAME", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "UUID",
		"INTERVAL", "INET", "CIDR", "MACADDR", "MACADDR8", "BIT", "VARBIT", "BIT VARYING", "TIMETZ", "MONEY", "REGCLASS", "REGTYPE", "REGPROC", "JSONPATH",
		"TSVECTOR", "TSQUERY", "REGCONFIG":
		return mappedSQLColumnType{
			rowType: collections.RowColString,
			colType: collections.ColumnStoreValueString,
		}, nil
	case "BYTEA", "BYTES", "BLOB", "BINARY", "VARBINARY":
		return mappedSQLColumnType{
			rowType: collections.RowColBytes,
			colType: collections.ColumnStoreValueBytes,
		}, nil
	case "JSON", "JSONB":
		return mappedSQLColumnType{
			rowType: collections.RowColJSON,
			isJSON:  true,
		}, nil
	case "VECTOR":
		return mappedSQLColumnType{
			rowType:    collections.RowColFloat32Vector,
			colType:    collections.ColumnStoreValueFloat32Vector,
			isVector:   true,
			vectorDims: col.VectorDims,
		}, nil
	default:
		return mappedSQLColumnType{}, fmt.Errorf("treedb/sql: unsupported column type %q for column %q", col.TypeName, col.Name)
	}
}

func parseDDLDocumentFormat(raw string) (collections.DocumentFormat, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "template-v1", "template_v1":
		return collections.DocumentFormatTemplateV1, nil
	case "json":
		return collections.DocumentFormatJSON, nil
	case "bson":
		return collections.DocumentFormatBSON, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported document_format %q (expected template-v1, json, or bson)", raw)
	}
}

func parseDDLRetainedPayload(raw string) (collections.ColumnRetainedPayloadPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "none":
		return collections.ColumnRetainedPayloadNone, nil
	case "non-column", "non_column":
		return collections.ColumnRetainedPayloadNonColumn, nil
	case "full":
		return collections.ColumnRetainedPayloadFull, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported retained_payload %q (expected none, non-column, or full)", raw)
	}
}

func parseDDLProfileSupport(raw string) (collections.ColumnStoreProfileSupport, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "durable-only", "durable_only":
		return collections.ColumnStoreProfileDurableOnly, nil
	case "benchmark-relaxed", "benchmark_relaxed":
		return collections.ColumnStoreProfileBenchmarkRelaxed, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported profile_support %q (expected durable-only or benchmark-relaxed)", raw)
	}
}

func parseDDLVectorMetric(raw string) (collections.VectorMetric, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "cosine":
		return collections.VectorMetricCosine, nil
	case "l2", "euclidean":
		return collections.VectorMetricL2, nil
	case "ip", "inner_product", "dot":
		return collections.VectorMetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("treedb/sql: unsupported vector metric %q (expected cosine, l2, dot, or inner_product)", raw)
	}
}

func parseDDLVectorRepresentation(raw string) (collections.VectorIndexRepresentation, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "legacy":
		return "", nil
	case string(collections.VectorIndexRepresentationCosineNormalizedF32V1):
		return collections.VectorIndexRepresentationCosineNormalizedF32V1, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported vector_representation %q (expected legacy or cosine_normalized_f32_v1)", raw)
	}
}

func parseDDLVectorQuantizationOption(opt DDLOption) ([]collections.QuantizedVectorIndexDefinition, error) {
	var rawTokens []string
	if opt.IsList {
		rawTokens = opt.List
	} else {
		rawTokens = strings.Split(opt.Value, ",")
	}
	var defs []collections.QuantizedVectorIndexDefinition
	seen := make(map[string]struct{}, len(rawTokens))
	for _, part := range rawTokens {
		tok := strings.ToLower(strings.TrimSpace(part))
		if tok == "" || tok == "none" {
			continue
		}
		var name, codec string
		switch tok {
		case "scalar_u8", "sq8":
			name = "scalar_u8"
			codec = collections.QuantizedVectorCodecScalarU8
		case "float16", "fp16":
			name = "float16"
			codec = collections.QuantizedVectorCodecFloat16
		case "bfloat16", "bf16":
			name = "bfloat16"
			codec = collections.QuantizedVectorCodecBFloat16
		case "rabitq_1bit", "rabitq":
			name = "rabitq_1bit"
			codec = "rabitq_1bit"
		case "brq_1bit":
			name = "brq_1bit"
			codec = "brq_1bit"
		case "fp8_e4m3", "fp8":
			name = "fp8_e4m3"
			codec = "fp8_e4m3"
		case "sq4":
			name = "sq4"
			codec = "sq4"
		case "rabitq_1bit_fastscan", "fastscan", "rabitq_fastscan":
			name = "rabitq_1bit_fastscan"
			codec = "rabitq_1bit_fastscan"
		default:
			return nil, fmt.Errorf("treedb/sql: unsupported vector quantization codec %q (expected none, scalar_u8, fp8_e4m3, sq4, float16, bfloat16, rabitq_1bit, rabitq_1bit_fastscan, or brq_1bit)", part)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		defs = append(defs, collections.QuantizedVectorIndexDefinition{
			Name:    name,
			Codec:   codec,
			Version: 1,
		})
	}
	return defs, nil
}

func parseDDLBool(key, raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "yes":
		return true, nil
	case "false", "0", "no":
		return false, nil
	default:
		return false, fmt.Errorf("treedb/sql: option %q requires a boolean value, got %q", key, raw)
	}
}

func parseDDLPositiveInt(key, raw string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("treedb/sql: option %q requires a positive integer, got %q", key, raw)
	}
	return n, nil
}

func parseDDLNonNegativeInt64(key, raw string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("treedb/sql: option %q requires a non-negative integer, got %q", key, raw)
	}
	return n, nil
}

func parseDDLSortKey(opt DDLOption) ([]collections.ColumnSortKey, error) {
	var out []collections.ColumnSortKey
	if opt.IsList {
		for i, item := range opt.List {
			col := strings.TrimSpace(item)
			if col == "" {
				return nil, fmt.Errorf("treedb/sql: sort_key entry cannot be empty")
			}
			dir := collections.ColumnSortAscending
			if i < len(opt.Dirs) && opt.Dirs[i] == DDLListDirDesc {
				dir = collections.ColumnSortDescending
			}
			out = append(out, collections.ColumnSortKey{Column: col, Direction: dir})
		}
		return out, nil
	}
	raw := strings.TrimSpace(opt.Value)
	if raw == "" {
		return nil, fmt.Errorf("treedb/sql: sort_key cannot be empty")
	}
	parts := strings.Split(raw, ",")
	for _, part := range parts {
		fields := strings.Fields(part)
		if len(fields) == 0 || len(fields) > 2 {
			return nil, fmt.Errorf("treedb/sql: invalid sort_key entry %q", strings.TrimSpace(part))
		}
		dir := collections.ColumnSortAscending
		if len(fields) == 2 {
			switch strings.ToUpper(fields[1]) {
			case "ASC":
				dir = collections.ColumnSortAscending
			case "DESC":
				dir = collections.ColumnSortDescending
			default:
				return nil, fmt.Errorf("treedb/sql: invalid sort_key direction %q", fields[1])
			}
		}
		out = append(out, collections.ColumnSortKey{Column: fields[0], Direction: dir})
	}
	return out, nil
}

func parseDDLColumnNameList(opt DDLOption) ([]string, error) {
	var items []string
	if opt.IsList {
		for i, item := range opt.List {
			if i < len(opt.Dirs) && opt.Dirs[i] != DDLListDirNone {
				return nil, fmt.Errorf("treedb/sql: option %q does not accept sort directions", opt.Key)
			}
			col := strings.TrimSpace(item)
			if col == "" {
				return nil, fmt.Errorf("treedb/sql: option %q contains empty column name", opt.Key)
			}
			items = append(items, col)
		}
	} else {
		raw := strings.TrimSpace(opt.Value)
		if raw == "" {
			return nil, fmt.Errorf("treedb/sql: option %q cannot be empty", opt.Key)
		}
		for _, part := range strings.Split(raw, ",") {
			col := strings.TrimSpace(part)
			if col == "" {
				return nil, fmt.Errorf("treedb/sql: option %q contains empty column name", opt.Key)
			}
			items = append(items, col)
		}
	}
	seen := make(map[string]struct{}, len(items))
	for _, col := range items {
		if _, dup := seen[col]; dup {
			return nil, fmt.Errorf("treedb/sql: option %q has duplicate column %q", opt.Key, col)
		}
		seen[col] = struct{}{}
	}
	return items, nil
}

func tableExists(mgr *collections.CollectionManager, name string) (bool, error) {
	return mgr.CollectionNameReserved(name)
}

// ExecCreateTable executes a parsed CREATE TABLE statement against mgr.
func ExecCreateTable(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) error {
	if stmt != nil && stmt.Temporary {
		return fmt.Errorf("%w: CREATE TEMP TABLE requires a session-backed database/sql connection rather than ExecCreateTable", ErrUnsupportedSQL)
	}
	if stmt != nil && stmt.AsSelect != nil {
		if stmt.NumParam > 0 {
			return fmt.Errorf("%w: CREATE TABLE ... AS SELECT with parameters requires ExecContext", ErrSyntax)
		}
		_, err := execCreateTableAsSelect(ctx, mgr, stmt, nil, collections.DocumentFormatJSON, query.QueryOptions{}, nil)
		return err
	}
	return execCreateTable(ctx, mgr, stmt, nil)
}

func execCreateTable(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, tempOwnerOut *uint64) error {
	return execCreateTableWithCreated(ctx, mgr, stmt, tempOwnerOut, nil)
}

func dropConstraintAction(
	act AlterTableAction,
	newChecks *[]collections.RowCheckConstraint,
	newFKs *[]collections.RowForeignKeyConstraint,
	indexes []collections.IndexDefinition,
	dropIdx map[string]bool,
) bool {
	// Pass 1: exact match across all constraint kinds.
	for ci, existing := range *newChecks {
		if existing.Name == act.ConstraintName {
			*newChecks = append((*newChecks)[:ci], (*newChecks)[ci+1:]...)
			return true
		}
	}
	for fi, existing := range *newFKs {
		if existing.Name == act.ConstraintName {
			*newFKs = append((*newFKs)[:fi], (*newFKs)[fi+1:]...)
			return true
		}
	}
	for _, existing := range indexes {
		if existing.Name == act.ConstraintName && existing.Constraint && !dropIdx[existing.Name] {
			dropIdx[existing.Name] = true
			return true
		}
	}
	return false
}

func execCreateTableWithCreated(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, tempOwnerOut *uint64, createdOut *bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE TABLE statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return err
	}
	if isReservedInternalCollection(stmt.Name) {
		return fmt.Errorf("treedb/sql: table name %q is reserved for internal SQL views", stmt.Name)
	}
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	defer unlockBarrier()
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()
	return execCreateTableWithCreatedLocked(ctx, mgr, stmt, tempOwnerOut, createdOut, false)
}

func isCreateCollectionExistsConflict(mgr *collections.CollectionManager, name string, err error) bool {
	if !errors.Is(err, collections.ErrCollectionSchemaIncompatible) {
		return false
	}
	exists, existsErr := tableExists(mgr, name)
	return existsErr == nil && exists
}

func createTableCollectionWithStatus(mgr *collections.CollectionManager, meta collections.CollectionMeta) (*collections.CollectionMeta, bool, error) {
	createdMeta, existed, err := mgr.CreateCollectionWithStatus(meta)
	if err != nil && meta.Name != reservedViewsCollection && isCreateCollectionExistsConflict(mgr, meta.Name, err) {
		return nil, true, nil
	}
	return createdMeta, existed, err
}

func execCreateTableWithCreatedLocked(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, tempOwnerOut *uint64, createdOut *bool, allowDocDeclaredID bool) error {
	// For CREATE TABLE IF NOT EXISTS, short-circuit before expanding LIKE
	// sources or validating constraint/index name collisions if the destination
	// table already exists.
	if stmt.IfNotExists {
		exists, err := tableExists(mgr, stmt.Name)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
	}

	meta, engine, compProfile, hasComp, err := buildCreateTableMetaWithProfile(ctx, mgr, nil, stmt, allowDocDeclaredID, nil)
	if err != nil {
		return err
	}
	opts := meta.Options

	exists, err := tableExists(mgr, stmt.Name)
	if err != nil {
		return err
	}
	if exists {
		if stmt.IfNotExists {
			return nil
		}
		return schemaErr("42P07", "relation %q already exists", stmt.Name)
	}

	createdMeta, existed, err := createTableCollectionWithStatus(mgr, meta)
	if err != nil {
		return err
	}
	if existed {
		if stmt.IfNotExists {
			return nil
		}
		return schemaErr("42P07", "relation %q already exists", stmt.Name)
	}

	// Fail closed if a typed-column or hybrid table was created on a DB without
	// Command WAL v1 + durable mode, rolling back the newly created catalog entry.
	needsTypedColumnWAL := opts.ColumnSidecars != nil
	if !needsTypedColumnWAL && createdMeta != nil {
		if layout, layoutErr := collections.ResolveTypedStorageLayout(*createdMeta); layoutErr == nil && layout.Enabled {
			needsTypedColumnWAL = true
		}
	}
	if needsTypedColumnWAL {
		col, preErr := mgr.OpenCollection(stmt.Name)
		if preErr == nil {
			preErr = col.PreflightCommandWALMutation(collections.ColumnPublishOperationInsert)
		}
		if preErr != nil {
			_, _ = mgr.DropCollection(stmt.Name)
			return fmt.Errorf("treedb/sql: CREATE TABLE %q ENGINE = %s requires Command WAL v1 on a durable backend: %w", stmt.Name, engine, preErr)
		}
	}

	if err := recordCreateTableUserTypes(ctx, mgr, stmt); err != nil {
		return err
	}
	if err := recordTableDefaultUserTypes(ctx, mgr, stmt.Name, defaultUserTypeSchemaFromMeta(meta)); err != nil {
		return err
	}
	if stmt.PartitionBy != nil || stmt.PartitionOf != nil {
		if err := persistCreateTablePartitionMeta(ctx, mgr, stmt); err != nil {
			_, _ = mgr.DropCollection(stmt.Name)
			return err
		}
	}
	if hasComp {
		metaHasProfile := (opts.ColumnStore != nil && opts.ColumnStore.BalanceProfile == compProfile) ||
			(opts.ColumnSidecars != nil && opts.ColumnSidecars.BalanceProfile == compProfile)
		if !metaHasProfile && compProfile != collections.CompressionBalanceAuto {
			if err := recordTableCompressionProfile(ctx, mgr, stmt.Name, compProfile); err != nil {
				_, _ = mgr.DropCollection(stmt.Name)
				return err
			}
		}
	} else if stmt.PartitionOf != nil && !hasExplicitCompressionOption(stmt.Options) {
		if parentCol, pErr := mgr.OpenCollection(stmt.PartitionOf.Parent); pErr == nil {
			parentProfile := lookupEffectiveTableCompressionProfile(mgr, parentCol.Meta())
			if parentProfile != collections.CompressionBalanceAuto {
				metaHasProfile := (opts.ColumnStore != nil && opts.ColumnStore.BalanceProfile == parentProfile) ||
					(opts.ColumnSidecars != nil && opts.ColumnSidecars.BalanceProfile == parentProfile)
				if !metaHasProfile {
					if err := recordTableCompressionProfile(ctx, mgr, stmt.Name, parentProfile); err != nil {
						_, _ = mgr.DropCollection(stmt.Name)
						return err
					}
				}
			}
		}
	}

	key := makeTableLockKey(mgr, stmt.Name)
	tempTableOwnerMu.Lock()
	if stmt.Temporary && tempOwnerOut != nil {
		token := nextTempOwnerSeq.Add(1)
		tempTableOwners[key] = token
		*tempOwnerOut = token
	} else {
		delete(tempTableOwners, key)
	}
	tempTableOwnerMu.Unlock()
	if createdOut != nil {
		*createdOut = true
	}
	return nil
}

func buildCreateTableMeta(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, allowDocDeclaredID bool) (collections.CollectionMeta, collections.CollectionEngine, error) {
	return buildCreateTableMetaWithTx(ctx, mgr, nil, stmt, allowDocDeclaredID)
}

func buildCreateTableMetaWithTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, stmt *CreateTableStmt, allowDocDeclaredID bool) (collections.CollectionMeta, collections.CollectionEngine, error) {
	return buildCreateTableMetaWithTxAndCatalog(ctx, mgr, tx, stmt, allowDocDeclaredID, nil)
}

func buildCreateTableMetaWithTxAndCatalog(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stmt *CreateTableStmt,
	allowDocDeclaredID bool,
	listCatalogMetas func() ([]collections.CollectionMeta, error),
) (collections.CollectionMeta, collections.CollectionEngine, error) {
	meta, eng, _, _, err := buildCreateTableMetaWithProfile(ctx, mgr, tx, stmt, allowDocDeclaredID, listCatalogMetas)
	return meta, eng, err
}

func buildCreateTableMetaWithProfile(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stmt *CreateTableStmt,
	allowDocDeclaredID bool,
	listCatalogMetas func() ([]collections.CollectionMeta, error),
) (collections.CollectionMeta, collections.CollectionEngine, collections.CompressionBalanceProfile, bool, error) {
	var (
		outMeta collections.CollectionMeta
		outEng  collections.CollectionEngine
		outProf collections.CompressionBalanceProfile
		outHasP bool
	)
	err := func() error {
		if _, isView, err := lookupView(ctx, mgr, stmt.Name); err != nil {
			return err
		} else if isView {
			return fmt.Errorf("treedb/sql: cannot create table %q: a view with the same name already exists", stmt.Name)
		}
		if tx != nil && (stmt.PartitionBy != nil || stmt.PartitionOf != nil) {
			return fmt.Errorf("%w: partitioned table DDL is not supported inside a transaction", ErrTransactionsUnsupported)
		}
		if stmt.PartitionOf != nil {
			effStmt, err := preparePartitionOfStmt(mgr, stmt)
			if err != nil {
				return err
			}
			stmt = effStmt
		}

		var (
			copiedIndexes       []copiedLikeIndex
			copiedTextIndexes   []collections.TextIndexDefinition
			copiedVectorIndexes []collections.VectorIndexDefinition
		)
		if len(stmt.Likes) > 0 {
			var err error
			stmt, copiedIndexes, copiedTextIndexes, copiedVectorIndexes, err = expandCreateTableLikes(ctx, mgr, tx, stmt, listCatalogMetas)
			if err != nil {
				return err
			}
		}

		// Resolve collection engine preset.
		var engine collections.CollectionEngine
		if stmt.HasEngine {
			parsed, err := parseSQLCreateTableEngine(stmt.Engine)
			if err != nil {
				return err
			}
			engine = parsed
		} else if len(stmt.Columns) > 0 {
			engine = collections.EngineRow
		} else {
			engine = collections.EngineDocument
		}

		// Parse and validate WITH (...) options fail-closed.
		var (
			cfg                     collections.EnginePresetConfig
			columnFilter            []string
			hasColumnFilter         bool
			vectorField             string
			hasVectorField          bool
			vectorDim               int
			hasVectorDim            bool
			vectorMetric            collections.VectorMetric
			hasVectorMetric         bool
			vectorQuantized         []collections.QuantizedVectorIndexDefinition
			hasVectorQuant          bool
			vectorM                 int
			hasVectorM              bool
			vectorEfConstruction    int
			hasVectorEfConstruction bool
			vectorEfSearch          int
			hasVectorEfSearch       bool
			vectorRepresentation    collections.VectorIndexRepresentation
			hasVectorRepresentation bool
			compressionProfile      collections.CompressionBalanceProfile
			hasCompressionProfile   bool
			compressionProfileKey   string
			forceDocConstraints     bool
			docConstraintCols       []string
			hasDocConstraintsOpt    bool
		)
		for _, opt := range stmt.Options {
			switch opt.Key {
			case "compression_profile", "compression_goal":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				parsed, err := parseSQLCompressionProfile(opt.Value)
				if err != nil {
					return err
				}
				if hasCompressionProfile && parsed != compressionProfile {
					return &SQLStateError{
						Code:    "22023",
						Message: fmt.Sprintf("conflicting %s (%s) and %s (%s)", compressionProfileKey, compressionProfile, opt.Key, parsed),
					}
				}
				compressionProfile = parsed
				hasCompressionProfile = true
				compressionProfileKey = opt.Key
			case "document_format":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				f, err := parseDDLDocumentFormat(opt.Value)
				if err != nil {
					return err
				}
				cfg.DocumentFormat = f
			case "document_constraints":
				if opt.IsList {
					if len(opt.List) == 0 {
						return fmt.Errorf("treedb/sql: option %q list cannot be empty", opt.Key)
					}
					seen := make(map[string]struct{}, len(opt.List))
					cols := make([]string, 0, len(opt.List))
					for _, rawCol := range opt.List {
						name := strings.TrimSpace(rawCol)
						if name == "" {
							return fmt.Errorf("treedb/sql: option %q contains empty column name", opt.Key)
						}
						if _, dup := seen[name]; dup {
							return fmt.Errorf("treedb/sql: option %q lists duplicate column %q", opt.Key, name)
						}
						seen[name] = struct{}{}
						cols = append(cols, name)
					}
					docConstraintCols = cols
					forceDocConstraints = false
				} else {
					switch strings.ToLower(strings.TrimSpace(opt.Value)) {
					case "strict", "true", "on", "1":
						forceDocConstraints = true
						docConstraintCols = nil
					case "auto", "false", "off", "0":
						forceDocConstraints = false
						docConstraintCols = nil
					default:
						return fmt.Errorf("treedb/sql: invalid document_constraints %q (expected 'strict', 'auto', or a column list)", opt.Value)
					}
				}
				hasDocConstraintsOpt = true
			case "sort_key":
				sk, err := parseDDLSortKey(opt)
				if err != nil {
					return err
				}
				cfg.SortKey = sk
			case "retained_payload":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				rp, err := parseDDLRetainedPayload(opt.Value)
				if err != nil {
					return err
				}
				cfg.RetainedPayload = rp
			case "columns":
				cols, err := parseDDLColumnNameList(opt)
				if err != nil {
					return err
				}
				columnFilter = cols
				hasColumnFilter = true
			case "profile_support":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				ps, err := parseDDLProfileSupport(opt.Value)
				if err != nil {
					return err
				}
				cfg.ProfileSupport = ps
			case "omit_primary_key_index":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineColumn {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = column", opt.Key)
				}
				switch strings.ToLower(strings.TrimSpace(opt.Value)) {
				case "true", "1", "yes", "on":
					cfg.OmitPrimaryKeyIndex = true
				case "false", "0", "no", "off":
					cfg.OmitPrimaryKeyIndex = false
				default:
					return fmt.Errorf("treedb/sql: option %q expects boolean true/false, got %q", opt.Key, opt.Value)
				}
			case "vector_field":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				vf := strings.TrimSpace(opt.Value)
				if vf == "" {
					return fmt.Errorf("treedb/sql: option %q cannot be empty", opt.Key)
				}
				vectorField = vf
				hasVectorField = true
			case "vector_dim":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				dim, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorDim = dim
				hasVectorDim = true
			case "metric":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				m, err := parseDDLVectorMetric(opt.Value)
				if err != nil {
					return err
				}
				vectorMetric = m
				hasVectorMetric = true
			case "quantization", "quantized", "vector_quant":
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				qDefs, err := parseDDLVectorQuantizationOption(opt)
				if err != nil {
					return err
				}
				vectorQuantized = qDefs
				hasVectorQuant = true
			case "m":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				mVal, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorM = mVal
				hasVectorM = true
			case "ef_construction":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				efVal, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorEfConstruction = efVal
				hasVectorEfConstruction = true
			case "ef_search":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				efVal, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorEfSearch = efVal
				hasVectorEfSearch = true
			case "vector_representation":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				rep, err := parseDDLVectorRepresentation(opt.Value)
				if err != nil {
					return err
				}
				vectorRepresentation = rep
				hasVectorRepresentation = true
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE TABLE option %q", opt.Key)
			}
		}

		// Validate declared columns & map SQL types fail-closed.
		allowsColumnJSONPath := (engine == collections.EngineColumn &&
			(cfg.DocumentFormat == "" || cfg.DocumentFormat == collections.DocumentFormatJSON || cfg.DocumentFormat == collections.DocumentFormatBSON)) ||
			(engine == collections.EngineHybrid &&
				(cfg.DocumentFormat == collections.DocumentFormatJSON || cfg.DocumentFormat == collections.DocumentFormatBSON))
		mappedCols := make([]mappedSQLColumnType, len(stmt.Columns))
		colIdxByName := make(map[string]int, len(stmt.Columns))
		var (
			hasPrimaryKey bool
			pkColName     string
		)
		for i, col := range stmt.Columns {
			if col.Name == "_doc" || col.Name == "_score" {
				return fmt.Errorf("treedb/sql: column name %q is reserved for a query virtual column", col.Name)
			}
			if col.Name == "" {
				return fmt.Errorf("treedb/sql: column name cannot be empty in CREATE TABLE %q", stmt.Name)
			}
			if strings.ContainsAny(col.Name, ".\\\x00") {
				return fmt.Errorf("treedb/sql: column name %q cannot contain '.', '\\', or NUL characters", col.Name)
			}
			if _, dup := colIdxByName[col.Name]; dup {
				return fmt.Errorf("treedb/sql: duplicate column %q in CREATE TABLE %q", col.Name, stmt.Name)
			}
			if col.JSONPath != "" {
				if !allowsColumnJSONPath {
					return fmt.Errorf("treedb/sql: column %q PATH clause is only supported on ENGINE = column or ENGINE = hybrid with document_format = 'json' or 'bson'", col.Name)
				}
				if col.Name == "_id" {
					return fmt.Errorf("treedb/sql: declared column %q cannot specify a PATH clause", col.Name)
				}
				if strings.ContainsRune(col.JSONPath, '\\') {
					return fmt.Errorf("treedb/sql: column %q PATH %q cannot contain '\\' characters", col.Name, col.JSONPath)
				}
				if err := collections.ValidateIndexPath(col.JSONPath); err != nil {
					return fmt.Errorf("treedb/sql: invalid PATH %q for column %q: %w", col.JSONPath, col.Name, err)
				}
				if col.JSONPath == "_id" || col.JSONPath == "_doc" || col.JSONPath == "_score" ||
					strings.HasPrefix(col.JSONPath, "_id.") || strings.HasPrefix(col.JSONPath, "_doc.") || strings.HasPrefix(col.JSONPath, "_score.") {
					return fmt.Errorf("treedb/sql: column %q PATH %q cannot reference reserved column or subtree", col.Name, col.JSONPath)
				}
			}
			colIdxByName[col.Name] = i
			mc, _, isUserType, err := resolveSQLColumnTypeWithMgr(mgr, col)
			if err != nil {
				return err
			}
			if col.JSONPath != "" && isUserType {
				return fmt.Errorf("treedb/sql: column %q with user-defined type %q cannot specify PATH %q", col.Name, col.TypeName, col.JSONPath)
			}
			if col.Name == "_id" && (mc.rowType != collections.RowColString || mc.isJSON || mc.isVector) {
				return fmt.Errorf("treedb/sql: declared column %q must have type TEXT (got %s)", col.Name, col.TypeName)
			}
			if isUUIDDeclaredType(col.TypeName) && engine != collections.EngineRow && engine != collections.EngineHybrid {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UUID column %q is not supported on ENGINE = %s", col.Name, engine),
				}
			}
			if col.PrimaryKey {
				if mc.isJSON || mc.isVector {
					return fmt.Errorf("treedb/sql: PRIMARY KEY is not supported on %s column %q", col.TypeName, col.Name)
				}
				if hasPrimaryKey {
					return fmt.Errorf("treedb/sql: multiple PRIMARY KEY columns (%q and %q) are not supported", pkColName, col.Name)
				}
				hasPrimaryKey = true
				pkColName = col.Name
			}
			mappedCols[i] = mc
		}

		if allowsColumnJSONPath && len(stmt.Columns) > 0 {
			effectivePathOwner := make(map[string]string, len(stmt.Columns))
			effectivePaths := make([]string, 0, len(stmt.Columns))
			for _, col := range stmt.Columns {
				effPath := col.Name
				if col.JSONPath != "" {
					effPath = col.JSONPath
				}
				if prevCol, dup := effectivePathOwner[effPath]; dup {
					return fmt.Errorf("treedb/sql: duplicate column JSON path %q between columns %q and %q in CREATE TABLE %q", effPath, prevCol, col.Name, stmt.Name)
				}
				for _, prevPath := range effectivePaths {
					if strings.HasPrefix(effPath, prevPath+".") || strings.HasPrefix(prevPath, effPath+".") {
						return fmt.Errorf("treedb/sql: conflicting ancestor/descendant column JSON paths %q and %q between columns %q and %q in CREATE TABLE %q",
							prevPath, effPath, effectivePathOwner[prevPath], col.Name, stmt.Name)
					}
				}
				effectivePathOwner[effPath] = col.Name
				effectivePaths = append(effectivePaths, effPath)
				if col.JSONPath != "" && col.JSONPath != col.Name {
					if _, collides := colIdxByName[col.JSONPath]; collides {
						return fmt.Errorf("treedb/sql: column %q PATH %q conflicts with declared column %q in CREATE TABLE %q", col.Name, col.JSONPath, col.JSONPath, stmt.Name)
					}
				}
			}
		}

		if _, hasDeclaredID := colIdxByName["_id"]; hasDeclaredID && hasPrimaryKey && pkColName != "_id" {
			return fmt.Errorf("treedb/sql: declared column \"_id\" cannot be combined with separate PRIMARY KEY column %q", pkColName)
		}
		if err := validatePartitionBySpec(stmt.PartitionBy, stmt.Columns, mappedCols, colIdxByName, hasPrimaryKey, pkColName); err != nil {
			return err
		}
		if err := validateCreateTableOrderBy(stmt, engine, colIdxByName, mappedCols); err != nil {
			return err
		}

		buildRowSchema := func() *collections.RowSchema {
			if len(stmt.Columns) == 0 {
				return nil
			}
			cols := make([]collections.RowColumnDef, len(stmt.Columns))
			for i, col := range stmt.Columns {
				cols[i] = collections.RowColumnDef{
					Name:             col.Name,
					Type:             mappedCols[i].rowType,
					DeclaredType:     declaredRowColumnType(col.TypeName, col.declaredType),
					FoldName:         col.foldName,
					Nullable:         col.Nullable,
					PrimaryKey:       col.PrimaryKey,
					AutoIncrement:    col.AutoIncrement,
					ArrayElementType: mappedCols[i].arrayElemType,

					GeneratedExpr: col.GeneratedExpr,
					DefaultExpr:   col.DefaultExpr,
				}
			}
			return &collections.RowSchema{
				Columns:              cols,
				OrderedPrimaryKeyIDs: hasPrimaryKey && pkColName != "_id",
			}
		}

		usedVectorDim := false
		buildTypedColumn := func(idx int) (collections.ColumnStoreColumn, error) {
			col := stmt.Columns[idx]
			mc := mappedCols[idx]
			if mc.isJSON {
				return collections.ColumnStoreColumn{}, fmt.Errorf("treedb/sql: column %q of type %s cannot be stored in typed column storage", col.Name, col.TypeName)
			}
			colPath := col.Name
			if col.JSONPath != "" {
				colPath = col.JSONPath
			}
			out := collections.ColumnStoreColumn{
				Name:         col.Name,
				Path:         colPath,
				ValueType:    mc.colType,
				DeclaredType: declaredRowColumnType(col.TypeName, col.declaredType),
				Nullable:     col.Nullable,
			}
			if mc.colType == collections.ColumnStoreValueString {
				out.Dictionary = true
			}
			if mc.colType == collections.ColumnStoreValueBytes || ((engine == collections.EngineColumn || engine == collections.EngineHybrid) && collections.ColumnarProjectedScanSupportsType(mc.colType) && !(col.Nullable && mc.colType == collections.ColumnStoreValueUint64)) {
				out.Owner = collections.TypedStorageOwnerColumnPart
			}
			if mc.isVector {
				dim := col.VectorDims
				if dim == 0 {
					dim = mc.vectorDims
				}
				if hasVectorDim {
					usedVectorDim = true
				}
				if dim > 0 && hasVectorDim && dim != vectorDim {
					return collections.ColumnStoreColumn{}, fmt.Errorf("treedb/sql: column %q dimension %d conflicts with WITH vector_dim=%d", col.Name, dim, vectorDim)
				}
				if dim == 0 {
					dim = vectorDim
				}
				if dim <= 0 {
					return collections.ColumnStoreColumn{}, fmt.Errorf("treedb/sql: VECTOR column %q requires positive dimension (e.g. VECTOR(128)) or WITH (vector_dim = N)", col.Name)
				}
				out.VectorDims = dim
				if !col.Nullable {
					out.Owner = collections.TypedStorageOwnerColumnPart
				}
			}
			return out, nil
		}

		if hasDocConstraintsOpt && engine != collections.EngineDocument {
			return fmt.Errorf("treedb/sql: CREATE TABLE option \"document_constraints\" is only supported for ENGINE = document")
		}
		if (forceDocConstraints || len(docConstraintCols) > 0) && len(stmt.Columns) == 0 {
			return errors.New("treedb/sql: document_constraints requires declared columns")
		}

		var initialVectorIndexes []collections.VectorIndexDefinition
		var docConstraints *collections.DocumentConstraints

		switch engine {
		case collections.EngineDocument:
			if hasColumnFilter {
				return fmt.Errorf("treedb/sql: CREATE TABLE option \"columns\" is not supported for ENGINE = document")
			}
			buildDocConstraintCol := func(idx int) (collections.DocumentColumnConstraint, error) {
				col := stmt.Columns[idx]
				if mappedCols[idx].arrayElemType != "" || strings.Contains(col.TypeName, "[]") {
					return collections.DocumentColumnConstraint{}, &SQLStateError{
						Code:    "0A000",
						Message: fmt.Sprintf("array column %q is not supported on ENGINE = document table with document_constraints", col.Name),
					}
				}
				return collections.DocumentColumnConstraint{
					Name:          col.Name,
					Type:          mappedCols[idx].rowType,
					DeclaredType:  declaredDocumentColumnType(col, mappedCols[idx]),
					FoldName:      col.foldName,
					NotNull:       !col.Nullable,
					PrimaryKey:    col.PrimaryKey,
					AutoIncrement: col.AutoIncrement,
					DefaultExpr:   col.DefaultExpr,
				}, nil
			}
			if len(docConstraintCols) > 0 {
				constrainedSet := make(map[string]struct{}, len(docConstraintCols))
				cols := make([]collections.DocumentColumnConstraint, 0, len(docConstraintCols))
				for _, name := range docConstraintCols {
					idx, ok := colIdxByName[name]
					if !ok {
						return fmt.Errorf("treedb/sql: document_constraints references undeclared column %q", name)
					}
					cc, err := buildDocConstraintCol(idx)
					if err != nil {
						return err
					}
					constrainedSet[name] = struct{}{}
					cols = append(cols, cc)
				}
				for _, col := range stmt.Columns {
					if col.PrimaryKey || !col.Nullable || col.AutoIncrement || col.DefaultExpr != "" {
						if _, ok := constrainedSet[col.Name]; !ok {
							return fmt.Errorf("treedb/sql: constrained column %q must be included in document_constraints list", col.Name)
						}
					}
				}
				docConstraints = &collections.DocumentConstraints{
					Columns:              cols,
					OrderedPrimaryKeyIDs: hasPrimaryKey && pkColName != "_id",
				}
				if err := collections.ValidateDocumentConstraints(docConstraints); err != nil {
					return err
				}
			} else {
				hasDocConstraint := hasPrimaryKey || forceDocConstraints
				for _, col := range stmt.Columns {
					if !col.Nullable || col.AutoIncrement || col.DefaultExpr != "" {
						hasDocConstraint = true
						break
					}
				}
				if hasDocConstraint && len(stmt.Columns) > 0 {
					cols := make([]collections.DocumentColumnConstraint, len(stmt.Columns))
					for i := range stmt.Columns {
						cc, err := buildDocConstraintCol(i)
						if err != nil {
							return err
						}
						cols[i] = cc
					}
					docConstraints = &collections.DocumentConstraints{
						Columns:              cols,
						OrderedPrimaryKeyIDs: hasPrimaryKey && pkColName != "_id",
					}
					if err := collections.ValidateDocumentConstraints(docConstraints); err != nil {
						return err
					}
				}
			}

		case collections.EngineRow:
			if hasColumnFilter {
				return fmt.Errorf("treedb/sql: CREATE TABLE option \"columns\" is not supported for ENGINE = row")
			}
			for i, col := range stmt.Columns {
				if mappedCols[i].isVector && col.VectorDims > 0 {
					return fmt.Errorf("%w: fixed-dimension VECTOR(%d) on column %q is not supported by ENGINE = row (use unbounded VECTOR, or ENGINE = hybrid/column/vector)", ErrUnsupportedSQL, col.VectorDims, col.Name)
				}
			}
			if len(stmt.Columns) > 0 {
				cfg.RowSchema = buildRowSchema()
			}

		case collections.EngineColumn:
			if hasPrimaryKey {
				return fmt.Errorf("treedb/sql: PRIMARY KEY column %q is not supported on ENGINE = column", pkColName)
			}
			for _, col := range stmt.Columns {
				if col.AutoIncrement {
					return fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = column (use ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
				}
			}
			if len(stmt.Columns) > 0 {
				var indices []int
				if hasColumnFilter {
					projected := make(map[string]struct{}, len(columnFilter))
					for _, name := range columnFilter {
						idx, ok := colIdxByName[name]
						if !ok {
							return fmt.Errorf("treedb/sql: WITH columns references undeclared column %q", name)
						}
						indices = append(indices, idx)
						projected[name] = struct{}{}
					}
					for i, col := range stmt.Columns {
						if mappedCols[i].isVector && col.VectorDims > 0 {
							if _, ok := projected[col.Name]; !ok {
								return fmt.Errorf("%w: fixed-dimension VECTOR(%d) column %q must be included in WITH (columns = ...) on ENGINE = column (or use unbounded VECTOR)", ErrUnsupportedSQL, col.VectorDims, col.Name)
							}
						}
					}
				} else {
					indices = make([]int, len(stmt.Columns))
					for i := range stmt.Columns {
						indices[i] = i
					}
				}
				cfg.Columns = make([]collections.ColumnStoreColumn, 0, len(indices))
				for _, idx := range indices {
					c, err := buildTypedColumn(idx)
					if err != nil {
						return err
					}
					cfg.Columns = append(cfg.Columns, c)
				}
			} else if hasColumnFilter {
				return fmt.Errorf("treedb/sql: WITH columns requires table column definitions")
			}

		case collections.EngineHybrid:
			if len(stmt.Columns) > 0 {
				if cfg.DocumentFormat == "" || cfg.DocumentFormat == collections.DocumentFormatTemplateV1 {
					cfg.RowSchema = buildRowSchema()
				} else {
					if hasPrimaryKey {
						return fmt.Errorf("treedb/sql: PRIMARY KEY column %q on ENGINE = hybrid requires document_format = 'template-v1' (got %q)", pkColName, cfg.DocumentFormat)
					}
					for _, col := range stmt.Columns {
						if col.AutoIncrement {
							return fmt.Errorf("treedb/sql: SERIAL/auto-increment column %q on ENGINE = hybrid requires document_format = 'template-v1' (got %q)", col.Name, cfg.DocumentFormat)
						}
						if isUUIDDeclaredType(col.TypeName) {
							return &SQLStateError{
								Code:    "0A000",
								Message: fmt.Sprintf("UUID column %q on ENGINE = hybrid requires document_format = 'template-v1' (got %q)", col.Name, cfg.DocumentFormat),
							}
						}
					}
				}
				var indices []int
				if hasColumnFilter {
					projected := make(map[string]struct{}, len(columnFilter))
					for _, name := range columnFilter {
						idx, ok := colIdxByName[name]
						if !ok {
							return fmt.Errorf("treedb/sql: WITH columns references undeclared column %q", name)
						}
						indices = append(indices, idx)
						projected[name] = struct{}{}
					}
					for i, col := range stmt.Columns {
						if mappedCols[i].isVector && col.VectorDims > 0 {
							if _, ok := projected[col.Name]; !ok {
								return fmt.Errorf("%w: fixed-dimension VECTOR(%d) column %q must be included in WITH (columns = ...) on ENGINE = hybrid (or use unbounded VECTOR)", ErrUnsupportedSQL, col.VectorDims, col.Name)
							}
						}
					}
				} else {
					for i := range stmt.Columns {
						if !mappedCols[i].isJSON {
							indices = append(indices, i)
						}
					}
				}
				cfg.Columns = make([]collections.ColumnStoreColumn, 0, len(indices))
				for _, idx := range indices {
					c, err := buildTypedColumn(idx)
					if err != nil {
						return err
					}
					cfg.Columns = append(cfg.Columns, c)
				}
			} else if hasColumnFilter {
				return fmt.Errorf("treedb/sql: WITH columns requires table column definitions")
			}

		case collections.EngineVector:
			if hasPrimaryKey {
				return fmt.Errorf("treedb/sql: PRIMARY KEY column %q is not supported on ENGINE = vector", pkColName)
			}
			for _, col := range stmt.Columns {
				if col.AutoIncrement {
					return fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = vector (use ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
				}
			}
			isNormalizedCosine := vectorRepresentation == collections.VectorIndexRepresentationCosineNormalizedF32V1
			if isNormalizedCosine {
				if cfg.DocumentFormat != "" && cfg.DocumentFormat != collections.DocumentFormatJSON {
					return fmt.Errorf("treedb/sql: vector_representation %q requires document_format = 'json' (got %q)", vectorRepresentation, cfg.DocumentFormat)
				}
				cfg.DocumentFormat = collections.DocumentFormatJSON
				if cfg.RetainedPayload != "" && cfg.RetainedPayload != collections.ColumnRetainedPayloadNonColumn {
					return fmt.Errorf("treedb/sql: vector_representation %q requires retained_payload = 'non_column' (got %q)", vectorRepresentation, cfg.RetainedPayload)
				}
				cfg.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
			}
			if len(stmt.Columns) > 0 {
				var indices []int
				if hasColumnFilter {
					projected := make(map[string]struct{}, len(columnFilter))
					for _, name := range columnFilter {
						idx, ok := colIdxByName[name]
						if !ok {
							return fmt.Errorf("treedb/sql: WITH columns references undeclared column %q", name)
						}
						if isNormalizedCosine {
							if name == "id" || name == "_id" {
								return fmt.Errorf("treedb/sql: vector_representation %q cannot project %q into typed columns (it stays in retained JSON)", vectorRepresentation, name)
							}
							mc := mappedCols[idx]
							if stmt.Columns[idx].Nullable || (mc.colType != collections.ColumnStoreValueString && mc.colType != collections.ColumnStoreValueFloat32Vector) {
								return fmt.Errorf("treedb/sql: vector_representation %q WITH columns only supports non-null TEXT and VECTOR columns (got %q)", vectorRepresentation, name)
							}
						}
						indices = append(indices, idx)
						projected[name] = struct{}{}
					}
					for i, col := range stmt.Columns {
						if mappedCols[i].isVector && col.VectorDims > 0 {
							if _, ok := projected[col.Name]; !ok {
								return fmt.Errorf("%w: fixed-dimension VECTOR(%d) column %q must be included in WITH (columns = ...) on ENGINE = vector (or use unbounded VECTOR)", ErrUnsupportedSQL, col.VectorDims, col.Name)
							}
						}
					}
				} else {
					for i := range stmt.Columns {
						if mappedCols[i].isJSON {
							continue
						}
						if isNormalizedCosine {
							col := stmt.Columns[i]
							mc := mappedCols[i]
							if col.Name == "id" || col.Name == "_id" {
								continue
							}
							if !col.Nullable && (mc.colType == collections.ColumnStoreValueString || mc.colType == collections.ColumnStoreValueFloat32Vector) {
								indices = append(indices, i)
							}
							continue
						}
						indices = append(indices, i)
					}
				}
				cfg.Columns = make([]collections.ColumnStoreColumn, 0, len(indices))
				for _, idx := range indices {
					c, err := buildTypedColumn(idx)
					if err != nil {
						return err
					}
					if isNormalizedCosine && c.ValueType == collections.ColumnStoreValueString {
						c.Owner = collections.TypedStorageOwnerRowAsset
					}
					cfg.Columns = append(cfg.Columns, c)
				}
			} else if hasColumnFilter {
				return fmt.Errorf("treedb/sql: WITH columns requires table column definitions")
			}
			if hasVectorMetric || hasVectorField || hasVectorQuant || hasVectorM || hasVectorEfConstruction || hasVectorEfSearch || hasVectorRepresentation {
				if hasVectorDim {
					usedVectorDim = true
				}
				fieldName := vectorField
				dim := vectorDim
				if fieldName == "" {
					vecIdx := -1
					for i := range stmt.Columns {
						if mappedCols[i].isVector {
							if vecIdx >= 0 {
								return fmt.Errorf("treedb/sql: ENGINE = vector WITH (metric = ...) is ambiguous with multiple VECTOR columns (specify vector_field)")
							}
							vecIdx = i
						}
					}
					if vecIdx < 0 {
						return fmt.Errorf("treedb/sql: ENGINE = vector WITH (metric = ...) requires a VECTOR column or vector_field option")
					}
					fieldName = stmt.Columns[vecIdx].Name
					if stmt.Columns[vecIdx].VectorDims > 0 {
						if dim > 0 && dim != stmt.Columns[vecIdx].VectorDims {
							return fmt.Errorf("treedb/sql: vector_dim=%d conflicts with column %q dimension %d", dim, fieldName, stmt.Columns[vecIdx].VectorDims)
						}
						dim = stmt.Columns[vecIdx].VectorDims
					}
				} else if idx, ok := colIdxByName[fieldName]; ok {
					if !mappedCols[idx].isVector {
						return fmt.Errorf("treedb/sql: vector_field %q references non-VECTOR column of type %s", fieldName, stmt.Columns[idx].TypeName)
					}
					if stmt.Columns[idx].VectorDims > 0 {
						if dim > 0 && dim != stmt.Columns[idx].VectorDims {
							return fmt.Errorf("treedb/sql: vector_dim=%d conflicts with column %q dimension %d", dim, fieldName, stmt.Columns[idx].VectorDims)
						}
						dim = stmt.Columns[idx].VectorDims
					}
				}
				if dim <= 0 {
					return fmt.Errorf("treedb/sql: ENGINE = vector index on %q requires positive dimension (VECTOR(N) or WITH vector_dim = N)", fieldName)
				}
				metric := collections.VectorMetricCosine
				if hasVectorMetric {
					metric = vectorMetric
				}
				if isNormalizedCosine {
					if metric != collections.VectorMetricCosine {
						return fmt.Errorf("treedb/sql: vector_representation %q requires metric = 'cosine'", vectorRepresentation)
					}
					if idx, ok := colIdxByName[fieldName]; ok && stmt.Columns[idx].Nullable {
						return fmt.Errorf("treedb/sql: vector_representation %q requires vector column %q to be NOT NULL", vectorRepresentation, fieldName)
					}
				}
				vecDef := collections.VectorIndexDefinition{
					Name:             "vec_" + fieldName,
					Field:            fieldName,
					Dimensions:       dim,
					Metric:           metric,
					M:                vectorM,
					EfConstruction:   vectorEfConstruction,
					EfSearch:         vectorEfSearch,
					Representation:   vectorRepresentation,
					QuantizedIndexes: vectorQuantized,
				}
				if len(vecDef.QuantizedIndexes) > 0 || isNormalizedCosine || cfg.RetainedPayload == collections.ColumnRetainedPayloadNonColumn {
					vecDef.Strategy = collections.VectorIndexStrategyColumnGraph
				}
				initialVectorIndexes = []collections.VectorIndexDefinition{vecDef}
			}
			if hasVectorDim && !usedVectorDim {
				return fmt.Errorf("treedb/sql: CREATE TABLE option \"vector_dim\" on ENGINE = vector requires a VECTOR column or WITH (vector_field = ...)")
			}
		}

		if (stmt.PartitionBy != nil || stmt.PartitionOf != nil) && cfg.RowSchema == nil {
			return fmt.Errorf("%w: partitioned table DDL requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
		}
		for _, col := range stmt.Columns {
			if col.GeneratedExpr != "" && cfg.RowSchema == nil {
				return fmt.Errorf("treedb/sql: GENERATED ALWAYS AS (...) STORED column %q is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
			}
			if col.DefaultExpr != "" && cfg.RowSchema == nil && docConstraints == nil {
				return fmt.Errorf("treedb/sql: DEFAULT expression on column %q is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
			}
		}
		if err := validateGeneratedColumnDefs(stmt.Name, stmt.Columns); err != nil {
			return err
		}
		if cfg.RowSchema != nil || docConstraints != nil {
			for i, col := range stmt.Columns {
				if col.DefaultExpr == "" {
					continue
				}
				var valCol collections.RowColumnDef
				if cfg.RowSchema != nil {
					valCol = cfg.RowSchema.Columns[i]
				} else {
					for _, cc := range docConstraints.Columns {
						if cc.Name == col.Name {
							valCol = cc.ToRowColumnDef()
							break
						}
					}
				}
				if ut, isUT, uErr := lookupUserTypeForColumnDef(mgr, col); uErr != nil {
					return uErr
				} else if isUT {
					valCol = resolveColumnDefaultDomainType(valCol, ut)
				}
				if err := validateColumnDefaultExpr(ctx, mgr, valCol, col.DefaultAST); err != nil {
					return err
				}
			}
		}
		if err := resolveCreateTableConstraints(mgr, tx, stmt, cfg.RowSchema); err != nil {
			return err
		}

		if _, hasDeclaredID := colIdxByName["_id"]; hasDeclaredID && cfg.RowSchema == nil && !allowDocDeclaredID {
			return fmt.Errorf("treedb/sql: declared column \"_id\" is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)")
		}
		if cfg.RowSchema == nil && engine != collections.EngineDocument && len(stmt.Columns) > 0 && vectorRepresentation != collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			projected := make(map[string]struct{}, len(cfg.Columns))
			for _, c := range cfg.Columns {
				projected[c.Name] = struct{}{}
				if c.Path != "" {
					projected[c.Path] = struct{}{}
				}
			}
			for _, col := range stmt.Columns {
				if _, ok := projected[col.Name]; !ok {
					return fmt.Errorf("treedb/sql: declared column %q on ENGINE = %s without a strict row schema must be projected into typed storage (include it in WITH columns or use ENGINE = row / template-v1 ENGINE = hybrid)", col.Name, engine)
				}
			}
		}

		if err := applyCreateTableOrderBySortKey(stmt.OrderBy, &cfg); err != nil {
			return err
		}
		if hasCompressionProfile && (engine == collections.EngineColumn || engine == collections.EngineHybrid || (engine == collections.EngineVector && len(cfg.Columns) > 0)) {
			cfg.BalanceProfile = compressionProfile
		}
		opts, err := collections.CollectionOptionsForEngine(engine, cfg)
		if err != nil {
			return err
		}
		if docConstraints != nil {
			if len(stmt.Columns) == 0 {
				return errors.New("treedb/sql: document_constraints requires declared columns")
			}
			opts.DocumentConstraints = docConstraints
		}
		applyCreateTableOrderByOptions(&opts, stmt.OrderBy)
		if (vectorRepresentation == collections.VectorIndexRepresentationCosineNormalizedF32V1 ||
			(engine == collections.EngineVector && cfg.RetainedPayload == collections.ColumnRetainedPayloadNonColumn)) && opts.ColumnStore != nil {
			opts.ColumnStore.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
			opts.ColumnStore.RetainedPayloadEncoding = collections.ColumnRetainedPayloadEncodingJSON
		}
		if len(stmt.Columns) > 0 {
			declared := make([]string, len(stmt.Columns))
			for i, col := range stmt.Columns {
				declared[i] = col.Name
			}
			opts.DeclaredColumns = &declared
			if engine == collections.EngineDocument {
				declTypes := make([]collections.DeclaredColumnType, len(stmt.Columns))
				for i, col := range stmt.Columns {
					declTypes[i] = collections.DeclaredColumnType{
						Name:     col.Name,
						Type:     canonicalDeclaredDocumentColumnSQLType(col, mappedCols[i]),
						FoldName: col.foldName,
					}
				}
				opts.DeclaredColumnTypes = &declTypes
			}
		} else if stmt.HasColumnList {
			declared := make([]string, 0)
			opts.DeclaredColumns = &declared
		}

		outMeta = collections.CollectionMeta{
			Name:          stmt.Name,
			Options:       opts,
			TextIndexes:   copiedTextIndexes,
			VectorIndexes: append(initialVectorIndexes, copiedVectorIndexes...),
		}
		for _, copied := range copiedIndexes {
			copiedIdx := copied.def
			cols := indexColumnSpecsFromDef(copiedIdx)
			if len(cols) == 0 {
				continue
			}
			var idxOpts []DDLOption
			if copied.explicitValueType && copiedIdx.ValueType != "" {
				idxOpts = append(idxOpts, DDLOption{Key: "value_type", Value: string(copiedIdx.ValueType)})
			}
			if copiedIdx.Sparse {
				idxOpts = append(idxOpts, DDLOption{Key: "sparse", Value: "true"})
			}
			if copiedIdx.MultiKey {
				idxOpts = append(idxOpts, DDLOption{Key: "multi_key", Value: "true"})
			}
			if copiedIdx.ExpireAfterSeconds != nil {
				idxOpts = append(idxOpts, DDLOption{Key: "expire_after_seconds", Value: strconv.FormatInt(*copiedIdx.ExpireAfterSeconds, 10)})
			}
			nextMeta, _, idxErr := stageCreateIndexOnMeta(outMeta, &CreateIndexStmt{
				Name:    copiedIdx.Name,
				Table:   stmt.Name,
				Kind:    IndexKindBTree,
				Unique:  copiedIdx.Unique,
				Columns: cols,
				Options: idxOpts,
			})
			if idxErr != nil {
				return idxErr
			}
			if len(nextMeta.Indexes) > 0 {
				rebuilt := &nextMeta.Indexes[len(nextMeta.Indexes)-1]
				rebuilt.Constraint = copiedIdx.Constraint
				if copiedIdx.PartialFilter != nil {
					rebuilt.PartialFilter = &collections.IndexPartialFilter{
						Conditions: slices.Clone(copiedIdx.PartialFilter.Conditions),
					}
				}
			}
			outMeta = nextMeta
		}

		// Materialize inline column-level and table-level UNIQUE constraints
		// as unique B-tree indexes using the existing CREATE UNIQUE INDEX helper.
		var uniqueConstraints []UniqueConstraintDef
		for _, col := range stmt.Columns {
			uniqueConstraints = append(uniqueConstraints, col.UniqueConstraints...)
		}
		uniqueConstraints = append(uniqueConstraints, stmt.UniqueConstraints...)
		hasCopiedUniqueConstraint := false
		for _, idx := range outMeta.Indexes {
			if idx.Constraint {
				hasCopiedUniqueConstraint = true
				break
			}
		}
		if stmt.PartitionBy != nil && (len(uniqueConstraints) > 0 || hasCopiedUniqueConstraint) {
			return &SQLStateError{
				Code:    "0A000",
				Message: fmt.Sprintf("UNIQUE constraints are not supported on partitioned table %q", stmt.Name),
			}
		}
		if outMeta.Options.RowSchema == nil && engine != collections.EngineDocument && (len(uniqueConstraints) > 0 || hasCopiedUniqueConstraint) {
			return &SQLStateError{
				Code:    "0A000",
				Message: fmt.Sprintf("UNIQUE constraints require a row schema on table %q", stmt.Name),
			}
		}
		rejectDocUnsupportedUniqueCol := func(colIdx int) error {
			if engine != collections.EngineDocument {
				return nil
			}
			col := stmt.Columns[colIdx]
			if mappedCols[colIdx].arrayElemType != "" || strings.Contains(col.TypeName, "[]") {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UNIQUE constraints on array column %q are not supported on ENGINE = document table %q", col.Name, stmt.Name),
				}
			}
			if mappedCols[colIdx].isVector {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UNIQUE constraints on VECTOR column %q are not supported on ENGINE = document table %q", col.Name, stmt.Name),
				}
			}
			if mappedCols[colIdx].isJSON {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UNIQUE constraints on JSON column %q are not supported on ENGINE = document table %q", col.Name, stmt.Name),
				}
			}
			if mappedCols[colIdx].rowType == collections.RowColBytes && outMeta.Options.DocumentFormat == collections.DocumentFormatBSON {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UNIQUE constraints on BYTEA column %q are not supported on BSON ENGINE = document table %q", col.Name, stmt.Name),
				}
			}
			return nil
		}
		if engine == collections.EngineDocument && hasCopiedUniqueConstraint {
			for _, idx := range outMeta.Indexes {
				if !idx.Constraint || !idx.Unique {
					continue
				}
				if len(idx.Components) > 0 {
					for _, comp := range idx.Components {
						if colIdx, ok := colIdxByName[comp.Field]; ok {
							if err := rejectDocUnsupportedUniqueCol(colIdx); err != nil {
								return err
							}
						}
					}
				} else if colIdx, ok := colIdxByName[idx.Field]; ok {
					if err := rejectDocUnsupportedUniqueCol(colIdx); err != nil {
						return err
					}
				}
			}
		}
		if len(uniqueConstraints) > 0 || stmt.Name != reservedViewsCollection {
			var (
				metas []collections.CollectionMeta
				lErr  error
			)
			if listCatalogMetas != nil {
				metas, lErr = listCatalogMetas()
			} else if mgr != nil {
				metas, lErr = mgr.ListCollections()
			}
			if lErr != nil {
				return lErr
			}
			targetSchema := relationSchemaQualifier(stmt.Name)
			targetBare := bareTableQualifier(stmt.Name)
			targetPKName := ""
			if hasPrimaryKey {
				targetPKName = targetBare + "_pkey"
			}
			for _, m := range metas {
				if isReservedInternalCollection(m.Name) || relationSchemaQualifier(m.Name) != targetSchema || m.Name == stmt.Name {
					continue
				}
				if targetPKName != "" && bareTableQualifier(m.Name) == targetPKName {
					return schemaErr("42P07", "relation %q already exists", targetPKName)
				}
				if pkName, ok := metaPrimaryKeyRelationName(m); ok {
					if pkName == targetBare {
						return schemaErr("42P07", "relation %q already exists", targetBare)
					}
					if targetPKName != "" && pkName == targetPKName {
						return schemaErr("42P07", "relation %q already exists", targetPKName)
					}
				}
				for _, idx := range m.Indexes {
					if idx.Constraint && idx.Name == targetBare {
						return schemaErr("42P07", "relation %q already exists", targetBare)
					}
					if targetPKName != "" && idx.Name == targetPKName {
						return schemaErr("42P07", "relation %q already exists", targetPKName)
					}
				}
				if targetPKName != "" {
					for _, idx := range m.TextIndexes {
						if idx.Name == targetPKName {
							return schemaErr("42P07", "relation %q already exists", targetPKName)
						}
					}
					for _, idx := range m.VectorIndexes {
						if idx.Name == targetPKName {
							return schemaErr("42P07", "relation %q already exists", targetPKName)
						}
					}
				}
			}
			if targetPKName != "" {
				if viewClash, vErr := viewExistsInSchema(ctx, mgr, tx, targetSchema, targetPKName); vErr != nil {
					return vErr
				} else if viewClash {
					return schemaErr("42P07", "relation %q already exists", targetPKName)
				}
			}
			if len(uniqueConstraints) > 0 {
				taken := make(map[string]struct{}, len(metas)*2+len(uniqueConstraints)+1)
				for _, m := range metas {
					if isReservedInternalCollection(m.Name) || relationSchemaQualifier(m.Name) != targetSchema {
						continue
					}
					addMetaConstraintRelationNames(taken, m)
				}
				addMetaConstraintRelationNames(taken, outMeta)
				constraintNames := make(map[string]struct{})
				if outMeta.Options.RowSchema != nil {
					for _, cc := range outMeta.Options.RowSchema.CheckConstraints {
						if cc.Name != "" {
							constraintNames[cc.Name] = struct{}{}
							taken[cc.Name] = struct{}{}
						}
					}
					for _, fk := range outMeta.Options.RowSchema.ForeignKeys {
						if fk.Name != "" {
							constraintNames[fk.Name] = struct{}{}
							taken[fk.Name] = struct{}{}
						}
					}
				}
				for _, cc := range stmt.Checks {
					if cc.Name != "" {
						constraintNames[cc.Name] = struct{}{}
						taken[cc.Name] = struct{}{}
					}
				}
				for _, fk := range stmt.ForeignKeys {
					if fk.Name != "" {
						constraintNames[fk.Name] = struct{}{}
						taken[fk.Name] = struct{}{}
					}
				}
				for _, col := range stmt.Columns {
					for _, cc := range col.Checks {
						if cc.Name != "" {
							constraintNames[cc.Name] = struct{}{}
							taken[cc.Name] = struct{}{}
						}
					}
					for _, fk := range col.ForeignKeys {
						if fk.Name != "" {
							constraintNames[fk.Name] = struct{}{}
							taken[fk.Name] = struct{}{}
						}
					}
				}
				var pkConstraintName string
				if hasPrimaryKey {
					pkConstraintName = bareTableQualifier(stmt.Name) + "_pkey"
					taken[pkConstraintName] = struct{}{}
				}
				// Pre-register all explicit UNIQUE constraint names before allocating
				// default names for unnamed constraints so an unnamed constraint never
				// steals a name explicitly requested by a later constraint.
				for _, uc := range uniqueConstraints {
					if uc.Name == "" {
						continue
					}
					if pkConstraintName != "" && uc.Name == pkConstraintName {
						return schemaErr("42P07", "relation %q already exists", uc.Name)
					}
					if _, dup := constraintNames[uc.Name]; dup {
						return schemaErr("42710", "constraint %q for relation %q already exists", uc.Name, stmt.Name)
					}
					if _, dup := taken[uc.Name]; dup {
						return schemaErr("42P07", "relation %q already exists", uc.Name)
					}
					taken[uc.Name] = struct{}{}
					constraintNames[uc.Name] = struct{}{}
				}
				colIdxByFold := make(map[string]int, len(stmt.Columns))
				for i, col := range stmt.Columns {
					if col.Name == strings.ToLower(col.Name) || col.foldName {
						folded := strings.ToLower(col.Name)
						if _, exists := colIdxByFold[folded]; !exists {
							colIdxByFold[folded] = i
						}
					}
				}
				for _, uc := range uniqueConstraints {
					if len(uc.Columns) == 0 {
						return fmt.Errorf("%w: UNIQUE constraint on table %q requires at least one column", ErrSyntax, stmt.Name)
					}
					idxCols := make([]IndexColumnSpec, len(uc.Columns))
					nameCols := make([]IndexColumnSpec, len(uc.Columns))
					hasNullableCol := false
					for i, colName := range uc.Columns {
						resolvedIdx := -1
						if i < len(uc.QuotedCols) && !uc.QuotedCols[i] {
							// Unquoted table-level column reference: fold first so
							// UNIQUE(A) targets unquoted `a`, not quoted `"A"`.
							if idx, ok := colIdxByFold[strings.ToLower(colName)]; ok {
								resolvedIdx = idx
							}
						} else if idx, ok := colIdxByName[colName]; ok {
							resolvedIdx = idx
						}
						if resolvedIdx < 0 {
							return &SQLStateError{
								Code:    "42703",
								Message: fmt.Sprintf("column %q named in key does not exist", colName),
							}
						}
						col := stmt.Columns[resolvedIdx]
						if err := rejectDocUnsupportedUniqueCol(resolvedIdx); err != nil {
							return err
						}
						if col.Nullable {
							hasNullableCol = true
						}
						idxCols[i] = IndexColumnSpec{Column: col.Name}
						nameCol := col.Name
						if col.foldName {
							nameCol = strings.ToLower(col.Name)
						}
						nameCols[i] = IndexColumnSpec{Column: nameCol}
					}
					idxName := uc.Name
					if idxName == "" {
						idxName = pgDefaultUniqueConstraintName(stmt.Name, nameCols, func(n string) bool {
							_, ok := taken[n]
							return ok
						})
						taken[idxName] = struct{}{}
						constraintNames[idxName] = struct{}{}
					}
					var idxOpts []DDLOption
					if hasNullableCol {
						// PostgreSQL UNIQUE defaults to NULLS DISTINCT; only mark
						// the index sparse when at least one key column is nullable
						// so all-NOT-NULL UNIQUE indexes stay eligible for planner
						// index lookups.
						idxOpts = []DDLOption{{Key: "sparse", Value: "true"}}
					}
					nextMeta, _, idxErr := stageCreateIndexOnMeta(outMeta, &CreateIndexStmt{
						Name:    idxName,
						Table:   stmt.Name,
						Kind:    IndexKindBTree,
						Unique:  true,
						Columns: idxCols,
						Options: idxOpts,
					})
					if idxErr != nil {
						return idxErr
					}
					if len(nextMeta.Indexes) > 0 {
						nextMeta.Indexes[len(nextMeta.Indexes)-1].Constraint = true
					}
					outMeta = nextMeta
				}
			}
		}

		outEng = engine
		outProf = compressionProfile
		outHasP = hasCompressionProfile
		return nil
	}()
	return outMeta, outEng, outProf, outHasP, err
}

type copiedLikeIndex struct {
	def               collections.IndexDefinition
	explicitValueType bool
}

func defaultSQLBTreeIndexValueType(meta collections.CollectionMeta, cols []IndexColumnSpec) collections.IndexValueType {
	valueType := collections.IndexValueBSONOrderedV2
	if len(cols) == 1 && !cols[0].Desc && meta.Options.RowSchema != nil {
		for _, rc := range meta.Options.RowSchema.Columns {
			if rc.Name == cols[0].Column {
				switch rc.Type {
				case collections.RowColInt64:
					valueType = collections.IndexValueInt64
				case collections.RowColFloat64:
					valueType = collections.IndexValueDouble
				case collections.RowColBool:
					valueType = collections.IndexValueBool
				case collections.RowColString:
					valueType = collections.IndexValueString
				}
				break
			}
		}
	}
	return valueType
}

func viewExistsInSchema(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, schema, bareName string) (bool, error) {
	if bareName == "" {
		return false, nil
	}
	candidates := []string{bareName}
	if schema != "" && schema != "public" {
		candidates = []string{schema + "." + bareName}
	} else {
		candidates = append(candidates, "public."+bareName)
	}
	for _, cand := range candidates {
		if tx != nil {
			exists, err := tx.CollectionExistsInTx(reservedViewsCollection)
			if err != nil {
				return false, err
			}
			if !exists {
				return false, nil
			}
			raw, err := tx.Get(reservedViewsCollection, []byte(cand))
			if err != nil {
				return false, err
			}
			if len(raw) > 0 {
				return true, nil
			}
		} else if mgr != nil {
			raw, err := readViewRecord(ctx, mgr, cand)
			if err != nil {
				return false, err
			}
			if len(raw) > 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

func expandCreateTableLikes(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stmt *CreateTableStmt,
	listCatalogMetas func() ([]collections.CollectionMeta, error),
) (*CreateTableStmt, []copiedLikeIndex, []collections.TextIndexDefinition, []collections.VectorIndexDefinition, error) {
	if len(stmt.Likes) == 0 {
		return stmt, nil, nil, nil, nil
	}

	var takenNames map[string]struct{}
	ensureTakenNames := func() error {
		if takenNames != nil {
			return nil
		}
		takenNames = make(map[string]struct{}, 16)
		takenNames[bareTableQualifier(stmt.Name)] = struct{}{}
		var (
			metas []collections.CollectionMeta
			err   error
		)
		if listCatalogMetas != nil {
			metas, err = listCatalogMetas()
		} else {
			metas, err = mgr.ListCollections()
		}
		if err != nil {
			return err
		}
		for _, m := range metas {
			if isReservedInternalCollection(m.Name) {
				continue
			}
			addMetaConstraintRelationNames(takenNames, m)
		}
		for _, cc := range stmt.Checks {
			if cc.Name != "" {
				takenNames[cc.Name] = struct{}{}
			}
		}
		for _, fk := range stmt.ForeignKeys {
			if fk.Name != "" {
				takenNames[fk.Name] = struct{}{}
			}
		}
		for _, uc := range stmt.UniqueConstraints {
			if uc.Name != "" {
				takenNames[uc.Name] = struct{}{}
			}
		}
		for _, col := range stmt.Columns {
			for _, cc := range col.Checks {
				if cc.Name != "" {
					takenNames[cc.Name] = struct{}{}
				}
			}
			for _, fk := range col.ForeignKeys {
				if fk.Name != "" {
					takenNames[fk.Name] = struct{}{}
				}
			}
			for _, uc := range col.UniqueConstraints {
				if uc.Name != "" {
					takenNames[uc.Name] = struct{}{}
				}
			}
		}
		for _, lc := range stmt.Likes {
			if !lc.IncludeConstraints {
				continue
			}
			srcMeta, err := lookupLikeSourceMeta(ctx, mgr, tx, lc.SourceTable)
			if err != nil {
				return err
			}
			if srcMeta.Options.RowSchema != nil {
				for _, cc := range srcMeta.Options.RowSchema.CheckConstraints {
					if cc.Name != "" {
						takenNames[cc.Name] = struct{}{}
					}
				}
			}
		}
		return nil
	}

	expanded := *stmt
	expanded.Columns = make([]ColumnDef, 0, len(stmt.Columns))
	expanded.Checks = append([]CheckConstraintDef(nil), stmt.Checks...)
	expanded.UniqueConstraints = append([]UniqueConstraintDef(nil), stmt.UniqueConstraints...)
	expanded.Likes = nil

	var (
		copiedIndexes        []copiedLikeIndex
		copiedTextIndexes    []collections.TextIndexDefinition
		copiedVectorIndexes  []collections.VectorIndexDefinition
		inheritedDCCols      []string
		hasDocConstraintLike bool
	)

	likeIdx := 0
	emitLikesAt := func(pos int) error {
		for likeIdx < len(stmt.Likes) && stmt.Likes[likeIdx].InsertAt == pos {
			lc := stmt.Likes[likeIdx]
			likeIdx++

			srcMeta, err := lookupLikeSourceMeta(ctx, mgr, tx, lc.SourceTable)
			if err != nil {
				return err
			}

			var srcUserTypes map[string]string
			if srcMeta.Options.RowSchema == nil && collections.InferCollectionEngine(srcMeta) == collections.EngineDocument {
				var utErr error
				srcUserTypes, utErr = loadTableColumnBindingsCtx(ctx, mgr, lc.SourceTable)
				if utErr != nil {
					return utErr
				}
			}
			srcCols, err := likeColumnsFromMeta(srcMeta, lc, srcUserTypes)
			if err != nil {
				return err
			}
			if srcMeta.Options.RowSchema == nil && collections.InferCollectionEngine(srcMeta) == collections.EngineDocument &&
				srcMeta.Options.DocumentConstraints != nil && len(srcMeta.Options.DocumentConstraints.Columns) > 0 {
				hasDocConstraintLike = true
				for _, cc := range srcMeta.Options.DocumentConstraints.Columns {
					inheritedDCCols = append(inheritedDCCols, cc.Name)
				}
			}
			expanded.Columns = append(expanded.Columns, srcCols...)

			if lc.IncludeStorage && !hasExplicitCompressionOption(expanded.Options) {
				if srcProfile := lookupEffectiveTableCompressionProfile(mgr, srcMeta); srcProfile != collections.CompressionBalanceAuto {
					opts := append([]DDLOption(nil), expanded.Options...)
					opts = append(opts, DDLOption{Key: "compression_profile", Value: srcProfile.String()})
					expanded.Options = opts
				}
			}

			if lc.IncludeConstraints && srcMeta.Options.RowSchema != nil {
				for _, cc := range srcMeta.Options.RowSchema.CheckConstraints {
					expanded.Checks = append(expanded.Checks, CheckConstraintDef{
						Name:    cc.Name,
						ExprSQL: rebindCheckExprSQL(cc.Expr, lc.SourceTable),
					})
				}
			}

			if lc.IncludeIndexes && (len(srcMeta.Indexes) > 0 || len(srcMeta.TextIndexes) > 0 || len(srcMeta.VectorIndexes) > 0) {
				if err := ensureTakenNames(); err != nil {
					return err
				}
				addMetaConstraintRelationNames(takenNames, srcMeta)
				for _, idx := range srcMeta.Indexes {
					cp := idx
					cols := indexColumnSpecsFromDef(idx)
					newName := pgDefaultIndexName(stmt.Name, cols, func(n string) bool {
						_, ok := takenNames[n]
						return ok
					})
					takenNames[newName] = struct{}{}
					cp.Name = newName
					explicitVT := idx.ValueType != "" && idx.ValueType != defaultSQLBTreeIndexValueType(srcMeta, cols)
					copiedIndexes = append(copiedIndexes, copiedLikeIndex{
						def:               cp,
						explicitValueType: explicitVT,
					})
				}
				for _, tidx := range srcMeta.TextIndexes {
					cp := tidx
					cols := make([]IndexColumnSpec, 0, len(tidx.Fields))
					for _, f := range tidx.Fields {
						cols = append(cols, IndexColumnSpec{Column: f.Field})
					}
					newName := pgDefaultIndexName(stmt.Name, cols, func(n string) bool {
						_, ok := takenNames[n]
						return ok
					})
					takenNames[newName] = struct{}{}
					cp.Name = newName
					copiedTextIndexes = append(copiedTextIndexes, cp)
				}
				for _, vidx := range srcMeta.VectorIndexes {
					cp := vidx
					newName := pgDefaultIndexName(stmt.Name, []IndexColumnSpec{{Column: vidx.Field}}, func(n string) bool {
						_, ok := takenNames[n]
						return ok
					})
					takenNames[newName] = struct{}{}
					cp.Name = newName
					copiedVectorIndexes = append(copiedVectorIndexes, cp)
				}
			}
		}
		return nil
	}

	for i, col := range stmt.Columns {
		if err := emitLikesAt(i); err != nil {
			return nil, nil, nil, nil, err
		}
		expanded.Columns = append(expanded.Columns, col)
	}
	if err := emitLikesAt(len(stmt.Columns)); err != nil {
		return nil, nil, nil, nil, err
	}

	if expanded.TablePrimaryKey != "" {
		found := false
		for i := range expanded.Columns {
			if expanded.Columns[i].Name == expanded.TablePrimaryKey {
				if expanded.Columns[i].PrimaryKey {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: multiple PRIMARY KEY columns (%q and %q) are not supported", expanded.TablePrimaryKey, expanded.TablePrimaryKey)
				}
				expanded.Columns[i].PrimaryKey = true
				expanded.Columns[i].Nullable = false
				found = true
				break
			}
		}
		if !found {
			return nil, nil, nil, nil, fmt.Errorf("%w: PRIMARY KEY column %q does not exist in table %q", ErrSyntax, expanded.TablePrimaryKey, expanded.Name)
		}
		expanded.TablePrimaryKey = ""
	}

	if hasDocConstraintLike && strings.EqualFold(strings.TrimSpace(expanded.Engine), "document") && !hasExplicitDocConstraintsOption(expanded.Options) {
		seenDC := make(map[string]struct{}, len(inheritedDCCols)+len(expanded.Columns))
		dcList := make([]string, 0, len(inheritedDCCols)+len(expanded.Columns))
		for _, name := range inheritedDCCols {
			if _, ok := seenDC[name]; !ok {
				seenDC[name] = struct{}{}
				dcList = append(dcList, name)
			}
		}
		for _, col := range expanded.Columns {
			if col.PrimaryKey || !col.Nullable || col.AutoIncrement || col.DefaultExpr != "" {
				if _, ok := seenDC[col.Name]; !ok {
					seenDC[col.Name] = struct{}{}
					dcList = append(dcList, col.Name)
				}
			}
		}
		if len(dcList) > 0 {
			opts := append([]DDLOption(nil), expanded.Options...)
			opts = append(opts, DDLOption{Key: "document_constraints", IsList: true, List: dcList})
			expanded.Options = opts
		}
	}

	return &expanded, copiedIndexes, copiedTextIndexes, copiedVectorIndexes, nil
}

func hasExplicitDocConstraintsOption(opts []DDLOption) bool {
	for _, opt := range opts {
		if strings.EqualFold(opt.Key, "document_constraints") {
			return true
		}
	}
	return false
}

func lookupLikeSourceMeta(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	srcName string,
) (collections.CollectionMeta, error) {
	if isReservedInternalCollection(srcName) {
		return collections.CollectionMeta{}, fmt.Errorf("%w: relation %q does not exist", collections.ErrCollectionNotFound, srcName)
	}
	var (
		meta collections.CollectionMeta
		err  error
	)
	if tx != nil {
		meta, err = tx.Meta(srcName)
	} else {
		var col *collections.Collection
		col, err = mgr.OpenCollection(srcName)
		if err == nil {
			meta = col.Meta()
		}
	}
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if _, isView, viewErr := lookupView(ctx, mgr, srcName); viewErr == nil && isView {
				return collections.CollectionMeta{}, fmt.Errorf("%w: CREATE TABLE ... LIKE view %q is not supported", ErrUnsupportedSQL, srcName)
			}
			return collections.CollectionMeta{}, fmt.Errorf("%w: relation %q does not exist", collections.ErrCollectionNotFound, srcName)
		}
		return collections.CollectionMeta{}, err
	}
	return meta, nil
}

func likeColumnDefFromDeclaredSQLType(colName, declType string) ColumnDef {
	raw := strings.TrimSpace(declType)
	if upper := strings.ToUpper(raw); strings.HasPrefix(upper, "VECTOR(") && strings.HasSuffix(upper, ")") {
		dimStr := strings.TrimSpace(upper[len("VECTOR(") : len(upper)-1])
		if dim, err := strconv.Atoi(dimStr); err == nil && dim > 0 {
			return ColumnDef{
				Name:         colName,
				TypeName:     "VECTOR",
				declaredType: fmt.Sprintf("VECTOR(%d)", dim),
				VectorDims:   dim,
				Nullable:     true,
			}
		}
	}
	if dims := countSQLArrayDims(raw); dims > 0 {
		base := raw
		for {
			upper := strings.ToUpper(strings.TrimSpace(base))
			switch {
			case strings.HasSuffix(upper, "[]"):
				base = strings.TrimSpace(base[:len(base)-2])
			case strings.HasSuffix(upper, " ARRAY"):
				base = strings.TrimSpace(base[:len(base)-len(" ARRAY")])
			default:
				goto haveLikeArrayBase
			}
		}
	haveLikeArrayBase:
		baseNoMod, _, _ := strings.Cut(base, "(")
		return ColumnDef{
			Name:         colName,
			TypeName:     strings.TrimSpace(baseNoMod) + strings.Repeat("[]", dims),
			declaredType: raw,
			Nullable:     true,
		}
	}
	typeName := raw
	if base, _, hasParen := strings.Cut(raw, "("); hasParen {
		typeName = strings.TrimSpace(base)
	}
	upperRaw := strings.ToUpper(strings.Join(strings.Fields(raw), " "))
	switch {
	case strings.HasPrefix(upperRaw, "TIMESTAMP") && strings.HasSuffix(upperRaw, " WITH TIME ZONE"):
		typeName = "TIMESTAMPTZ"
	case strings.HasPrefix(upperRaw, "TIMESTAMP") && strings.HasSuffix(upperRaw, " WITHOUT TIME ZONE"):
		typeName = "TIMESTAMP"
	case strings.HasPrefix(upperRaw, "TIME") && strings.HasSuffix(upperRaw, " WITH TIME ZONE"):
		typeName = "TIMETZ"
	}
	return ColumnDef{
		Name:         colName,
		TypeName:     typeName,
		declaredType: raw,
		Nullable:     true,
	}
}

func likeColumnsFromMeta(meta collections.CollectionMeta, lc CreateTableLikeClause, srcUserTypes map[string]string) ([]ColumnDef, error) {
	layout, layoutErr := collections.ResolveTypedStorageLayout(meta)
	if meta.Options.RowSchema == nil && collections.InferCollectionEngine(meta) == collections.EngineDocument {
		orderedCols := documentDeclaredAndConstrainedColumns(meta)
		if len(orderedCols) == 0 {
			return nil, nil
		}
		var dcByName map[string]collections.DocumentColumnConstraint
		if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
			dcByName = make(map[string]collections.DocumentColumnConstraint, len(meta.Options.DocumentConstraints.Columns))
			for _, cc := range meta.Options.DocumentConstraints.Columns {
				dcByName[cc.Name] = cc
			}
		}
		cols := make([]ColumnDef, 0, len(orderedCols))
		for _, colName := range orderedCols {
			if cc, ok := dcByName[colName]; ok {
				rc := cc.ToRowColumnDef()
				typeName, err := rowColumnTypeToSQLType(rc.Type)
				if err != nil {
					return nil, err
				}
				declaredType := rowDeclaredSQLType(rc)
				vecDims := 0
				if upper := strings.ToUpper(strings.TrimSpace(declaredType)); strings.HasPrefix(upper, "VECTOR(") && strings.HasSuffix(upper, ")") {
					if dim, convErr := strconv.Atoi(strings.TrimSpace(upper[len("VECTOR(") : len(upper)-1])); convErr == nil && dim > 0 {
						typeName = "VECTOR"
						vecDims = dim
					}
				} else if rc.ArrayElementType != "" {
					typeName = rc.ArrayElementType + "[]"
				} else if declaredType != "" {
					typeName, _, _ = strings.Cut(declaredType, "(")
				}
				if ut := srcUserTypes[colName]; ut != "" {
					typeName = ut
					declaredType = ""
				}
				var defaultExpr string
				if lc.IncludeDefaults {
					defaultExpr = rc.DefaultExpr
				}
				cols = append(cols, ColumnDef{
					Name:          rc.Name,
					TypeName:      typeName,
					declaredType:  declaredType,
					foldName:      rc.FoldName,
					VectorDims:    vecDims,
					Nullable:      rc.Nullable,
					PrimaryKey:    lc.IncludeIndexes && rc.PrimaryKey,
					AutoIncrement: lc.IncludeDefaults && rc.AutoIncrement,
					DefaultExpr:   defaultExpr,
				})
				continue
			}
			if ut := srcUserTypes[colName]; ut != "" {
				cols = append(cols, ColumnDef{
					Name:     colName,
					TypeName: ut,
					Nullable: true,
				})
				continue
			}
			if dt, ok := lookupDeclaredColumnTypeEntry(meta.Options.DeclaredColumnTypes, colName); ok && dt.Type != "" {
				colDef := likeColumnDefFromDeclaredSQLType(colName, dt.Type)
				colDef.foldName = dt.FoldName
				cols = append(cols, colDef)
				continue
			}
			return nil, fmt.Errorf("%w: CREATE TABLE ... LIKE document table %q with declared column %q is not supported (column SQL type is not persisted)", ErrUnsupportedSQL, meta.Name, colName)
		}
		return cols, nil
	}
	if rowSchema := docConstraintsAsTempRowSchema(meta); rowSchema != nil {
		vecDims := make(map[string]int)
		if meta.Options.ColumnSidecars != nil {
			for _, c := range meta.Options.ColumnSidecars.Columns {
				if c.VectorDims > 0 {
					vecDims[c.Name] = c.VectorDims
				}
			}
		}
		if layoutErr == nil && layout.Enabled {
			for _, f := range layout.Fields {
				if f.VectorDims > 0 && f.Name != "" {
					vecDims[f.Name] = f.VectorDims
				}
			}
		}
		cols := make([]ColumnDef, 0, len(rowSchema.Columns))
		for _, rc := range rowSchema.Columns {
			typeName, err := rowColumnTypeToSQLType(rc.Type)
			if err != nil {
				return nil, err
			}
			declaredType := rowDeclaredSQLType(rc)
			if rc.ArrayElementType != "" {
				typeName = rc.ArrayElementType + "[]"
			} else if declaredType != "" {
				typeName, _, _ = strings.Cut(declaredType, "(")
			}
			var genExpr string
			if lc.IncludeGenerated && rc.GeneratedExpr != "" {
				genExpr = rebindCheckExprSQL(rc.GeneratedExpr, lc.SourceTable)
			}
			var defaultExpr string
			if lc.IncludeDefaults {
				defaultExpr = rc.DefaultExpr
			}
			cols = append(cols, ColumnDef{
				Name:          rc.Name,
				TypeName:      typeName,
				declaredType:  declaredType,
				foldName:      rc.FoldName,
				VectorDims:    vecDims[rc.Name],
				Nullable:      rc.Nullable,
				PrimaryKey:    lc.IncludeIndexes && rc.PrimaryKey,
				AutoIncrement: lc.IncludeDefaults && rc.AutoIncrement,
				GeneratedExpr: genExpr,
				DefaultExpr:   defaultExpr,
			})
		}
		return cols, nil
	}
	if layoutErr == nil && layout.Enabled && len(layout.Fields) > 0 {
		declaredByCol := typedColumnDeclaredTypesByName(meta)
		byName := make(map[string]ColumnDef, len(layout.Fields))
		order := make([]string, 0, len(layout.Fields))
		for _, f := range layout.Fields {
			name := f.Name
			if name == "" {
				name = f.Path
			}
			typeName, err := typedFieldValueTypeToSQLType(string(f.ValueType))
			if err != nil {
				return nil, err
			}
			declaredType := declaredByCol[name]
			if declaredType == "" && f.Path != "" {
				declaredType = declaredByCol[f.Path]
			}
			if declaredType != "" {
				typeName, _, _ = strings.Cut(declaredType, "(")
			}
			if _, exists := byName[name]; !exists {
				order = append(order, name)
			}
			jsonPath := ""
			if f.Path != "" && f.Path != name {
				jsonPath = f.Path
			}
			byName[name] = ColumnDef{
				Name:         name,
				JSONPath:     jsonPath,
				TypeName:     typeName,
				declaredType: declaredType,
				VectorDims:   f.VectorDims,
				Nullable:     f.Nullable,
			}
		}
		return orderLikeTypedColumns(meta, byName, order)
	}
	if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.Columns) > 0 {
		byName := make(map[string]ColumnDef, len(meta.Options.ColumnSidecars.Columns))
		order := make([]string, 0, len(meta.Options.ColumnSidecars.Columns))
		for _, c := range meta.Options.ColumnSidecars.Columns {
			typeName, err := typedFieldValueTypeToSQLType(string(c.ValueType))
			if err != nil {
				return nil, err
			}
			declaredType := c.DeclaredType
			if declaredType != "" {
				typeName, _, _ = strings.Cut(declaredType, "(")
			}
			if _, exists := byName[c.Name]; !exists {
				order = append(order, c.Name)
			}
			jsonPath := ""
			if c.Path != "" && c.Path != c.Name {
				jsonPath = c.Path
			}
			byName[c.Name] = ColumnDef{
				Name:         c.Name,
				JSONPath:     jsonPath,
				TypeName:     typeName,
				declaredType: declaredType,
				VectorDims:   c.VectorDims,
				Nullable:     c.Nullable,
			}
		}
		return orderLikeTypedColumns(meta, byName, order)
	}
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		return nil, fmt.Errorf("%w: CREATE TABLE ... LIKE document table %q with declared columns is not supported (column types are not persisted on ENGINE = document)", ErrUnsupportedSQL, meta.Name)
	}
	return nil, nil
}

func orderLikeTypedColumns(meta collections.CollectionMeta, byName map[string]ColumnDef, fallbackOrder []string) ([]ColumnDef, error) {
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		declared := *meta.Options.DeclaredColumns
		cols := make([]ColumnDef, 0, len(declared))
		seen := make(map[string]struct{}, len(declared))
		for _, name := range declared {
			col, ok := byName[name]
			if !ok {
				return nil, fmt.Errorf("%w: CREATE TABLE ... LIKE table %q cannot recover column type for unprojected column %q", ErrUnsupportedSQL, meta.Name, name)
			}
			cols = append(cols, col)
			seen[name] = struct{}{}
		}
		for _, name := range fallbackOrder {
			if _, ok := seen[name]; !ok {
				cols = append(cols, byName[name])
			}
		}
		return cols, nil
	}
	cols := make([]ColumnDef, 0, len(fallbackOrder))
	for _, name := range fallbackOrder {
		cols = append(cols, byName[name])
	}
	return cols, nil
}

// rebindCheckExprSQL rewrites source-table-qualified column references
// (e.g. src.v or "src".v) in a copied CHECK expression to unqualified
// column references (v), leaving string literals and unrelated tokens intact.
func rebindCheckExprSQL(exprSQL, srcTable string) string {
	bareSrc := bareTableQualifier(srcTable)
	lex := NewLexer(exprSQL)
	var toks []Token
	for {
		t := lex.Next()
		if t.Kind == TokEOF {
			break
		}
		if t.Kind == TokError {
			return exprSQL
		}
		toks = append(toks, t)
	}
	if len(toks) < 3 {
		return exprSQL
	}
	matchesSrc := func(tok Token) bool {
		if tok.Kind == TokIdent {
			return strings.EqualFold(tok.Raw, srcTable) || strings.EqualFold(tok.Raw, bareSrc)
		}
		if tok.Kind == TokQuotedIdent {
			unq := unescapeSQLQuote(tok.Raw, '"')
			return unq == srcTable || unq == bareSrc
		}
		return false
	}
	var sb strings.Builder
	last := 0
	for i := 0; i < len(toks); i++ {
		if i+2 < len(toks) && toks[i+1].Kind == TokDot &&
			(toks[i+2].Kind == TokIdent || toks[i+2].Kind == TokQuotedIdent || isSoftIdentKeyword(toks[i+2].Kind)) &&
			matchesSrc(toks[i]) {
			if i > 0 && toks[i-1].Kind == TokDot {
				continue
			}
			sb.WriteString(exprSQL[last:toks[i].Pos])
			last = toks[i+2].Pos
			i++
		}
	}
	if last == 0 {
		return exprSQL
	}
	sb.WriteString(exprSQL[last:])
	return sb.String()
}

// declaredRowColumnType stores the SQL spelling only when the physical
// row type cannot recover the Postgres input type and output descriptor.
func declaredRowColumnType(typeName, declaredType string) string {
	if declaredType != "" {
		return declaredType
	}
	if base, array := parseArrayColumnTypeName(typeName); array {
		switch base {
		case "CHAR", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "VARCHAR", "JSONB", "OID", "BIT", "VARBIT":
			return typeName
		default:
			return ""
		}
	}
	switch t := strings.ToUpper(strings.TrimSpace(typeName)); t {
	case "SMALLINT", "INT2", "SMALLSERIAL", "SERIAL2":
		return "SMALLINT"
	case "INTEGER", "INT", "INT4", "SERIAL", "SERIAL4":
		return "INTEGER"
	case "REAL", "FLOAT4":
		return "REAL"
	case "JSON":
		return "JSON"
	case "OID", "CHAR", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "VARCHAR", "UUID", "NUMERIC", "DECIMAL", "BIT", "VARBIT":
		return t
	}
	return ""
}

// rowDeclaredSQLType reads the SQL declaration, including the earlier integer width metadata.
func rowDeclaredSQLType(col collections.RowColumnDef) string {
	if col.DeclaredType != "" {
		return col.DeclaredType
	}
	if col.Type == collections.RowColInt64 {
		switch col.SQLIntegerBits {
		case 16:
			return "SMALLINT"
		case 32:
			return "INTEGER"
		}
	}
	return ""
}

func rowColumnTypeToSQLType(t collections.RowColumnType) (string, error) {
	switch t {
	case collections.RowColInt64:
		return "BIGINT", nil
	case collections.RowColUint64:
		return "UBIGINT", nil
	case collections.RowColFloat64:
		return "DOUBLE PRECISION", nil
	case collections.RowColBool:
		return "BOOLEAN", nil
	case collections.RowColString:
		return "TEXT", nil
	case collections.RowColBytes:
		return "BYTEA", nil
	case collections.RowColJSON:
		return "JSONB", nil
	case collections.RowColFloat32Vector:
		return "VECTOR", nil
	default:
		return "", fmt.Errorf("%w: CREATE TABLE ... LIKE unsupported source column type %q", ErrUnsupportedSQL, t)
	}
}

func typedFieldValueTypeToSQLType(t string) (string, error) {
	switch t {
	case "bool":
		return "BOOLEAN", nil
	case "int8", "int16", "int32", "int64":
		return "BIGINT", nil
	case "uint8", "uint16", "uint32", "uint64":
		return "UBIGINT", nil
	case "float16", "bfloat16", "float32", "double":
		return "DOUBLE PRECISION", nil
	case "string":
		return "TEXT", nil
	case "bytes":
		return "BYTEA", nil
	case "float32_vector":
		return "VECTOR", nil
	default:
		return "", fmt.Errorf("%w: CREATE TABLE ... LIKE unsupported source typed-storage column type %q", ErrUnsupportedSQL, t)
	}
}

func indexColumnSpecsFromDef(idx collections.IndexDefinition) []IndexColumnSpec {
	if len(idx.Components) > 0 {
		cols := make([]IndexColumnSpec, 0, len(idx.Components))
		for _, c := range idx.Components {
			cols = append(cols, IndexColumnSpec{
				Column: c.Field,
				Desc:   c.Direction == collections.IndexDirectionDescending,
			})
		}
		return cols
	}
	if idx.Field != "" {
		return []IndexColumnSpec{{Column: idx.Field}}
	}
	return nil
}

func execCreateTableAsSelect(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *CreateTableStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
	qOpts query.QueryOptions,
	tempOwnerOut *uint64,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if mgr == nil {
		return 0, errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || stmt.AsSelect == nil {
		return 0, fmt.Errorf("%w: nil CREATE TABLE AS SELECT statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return 0, err
	}
	if isReservedInternalCollection(stmt.Name) {
		return 0, fmt.Errorf("treedb/sql: table name %q is reserved", stmt.Name)
	}
	if stmt.AsSelect.Explain {
		return 0, fmt.Errorf("%w: EXPLAIN is not allowed in CREATE TABLE ... AS SELECT", ErrUnsupportedSQL)
	}
	if _, isView, err := lookupView(ctx, mgr, stmt.Name); err != nil {
		return 0, err
	} else if isView {
		return 0, fmt.Errorf("treedb/sql: cannot create table %q: a view with the same name already exists", stmt.Name)
	}
	if stmt.IfNotExists {
		unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
		if err != nil {
			return 0, err
		}
		exists, err := tableExists(mgr, stmt.Name)
		unlock()
		if err != nil {
			return 0, err
		}
		if exists {
			return 0, nil
		}
	}

	var (
		cols      []string
		projTypes []string
		rows      [][]query.Value
	)
	if stmt.WithNoData {
		var err error
		cols, projTypes, err = inferCTASProjectionSchema(ctx, mgr, stmt.AsSelect, params, nil, nil)
		if err != nil {
			return 0, err
		}
		if err := validateSelectForWithNoData(ctx, mgr, stmt.AsSelect, params, qOpts); err != nil {
			return 0, err
		}
	} else {
		projCols, pTypes, projErr := inferCTASProjectionSchema(ctx, mgr, stmt.AsSelect, params, nil, nil)
		var err error
		cols, rows, err = materializeSelectWithCols(ctx, mgr, stmt.AsSelect, params, qOpts)
		if err != nil {
			return 0, err
		}
		if projErr == nil && len(projCols) == len(cols) {
			projTypes = pTypes
		}
	}
	colDefs, colNames, mixedTypes, err := inferCTASColumns(cols, projTypes, rows, stmt.Name)
	if err != nil {
		return 0, err
	}

	createStmt := *stmt
	createStmt.AsSelect = nil
	createStmt.WithNoData = false
	createStmt.Columns = colDefs
	hasBytes, needsBSON, hasLargeUint64 := ctasInspectBSONRequirements(colDefs, projTypes, rows, stmt.AsSelect)
	explicitDocFmt := ""
	for _, opt := range createStmt.Options {
		if opt.Key == "document_format" && !opt.IsList {
			explicitDocFmt = strings.ToLower(strings.TrimSpace(opt.Value))
		}
	}
	if !createStmt.HasEngine && (mixedTypes || needsBSON) {
		if hasBytes || needsBSON {
			if hasLargeUint64 || (explicitDocFmt != "" && explicitDocFmt != "bson") {
				return 0, fmt.Errorf("%w: CREATE TABLE %q AS SELECT cannot preserve native BSON/BYTEA values without BSON document storage", ErrUnsupportedSQL, stmt.Name)
			}
			if explicitDocFmt == "" {
				optsCopy := make([]DDLOption, len(createStmt.Options), len(createStmt.Options)+1)
				copy(optsCopy, createStmt.Options)
				optsCopy = append(optsCopy, DDLOption{Key: "document_format", Value: "bson"})
				createStmt.Options = optsCopy
			}
		}
		createStmt.Engine = "document"
		createStmt.HasEngine = true
	} else if createStmt.HasEngine && strings.EqualFold(strings.TrimSpace(createStmt.Engine), "document") {
		if hasBytes || needsBSON {
			if hasLargeUint64 || (explicitDocFmt != "" && explicitDocFmt != "bson") {
				return 0, fmt.Errorf("%w: CREATE TABLE %q AS SELECT with ENGINE = document cannot preserve BYTEA or native BSON values without document_format = 'bson'", ErrUnsupportedSQL, stmt.Name)
			}
			if explicitDocFmt == "" {
				optsCopy := make([]DDLOption, len(createStmt.Options), len(createStmt.Options)+1)
				copy(optsCopy, createStmt.Options)
				optsCopy = append(optsCopy, DDLOption{Key: "document_format", Value: "bson"})
				createStmt.Options = optsCopy
			}
		} else if explicitDocFmt == "" && defaultFormat != "" {
			optsCopy := make([]DDLOption, len(createStmt.Options), len(createStmt.Options)+1)
			copy(optsCopy, createStmt.Options)
			optsCopy = append(optsCopy, DDLOption{Key: "document_format", Value: string(defaultFormat)})
			createStmt.Options = optsCopy
		}
	} else if needsBSON {
		return 0, fmt.Errorf("%w: CREATE TABLE %q AS SELECT cannot preserve nested BYTEA or native BSON ObjectID/DateTime values without ENGINE = document WITH (document_format = 'bson')", ErrUnsupportedSQL, stmt.Name)
	}
	// Serialize destination creation, population, and failure rollback under the
	// DDL barrier + exclusive table lock so concurrent DDL cannot collide with
	// constraint-backed UNIQUE index names or drop/replace the table between
	// creation and rollback.
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return 0, err
	}
	defer unlockBarrier()
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return 0, err
	}
	defer unlock()

	var created bool
	if err := execCreateTableWithCreatedLocked(ctx, mgr, &createStmt, tempOwnerOut, &created, true); err != nil {
		return 0, err
	}
	if !created {
		return 0, nil
	}
	if stmt.WithNoData || len(rows) == 0 {
		return 0, nil
	}

	insStmt := &InsertStmt{
		Table:   stmt.Name,
		Columns: colNames,
		Rows:    valuesToLiteralExprRows(rows),
	}
	n, err := execInsertLocked(ctx, mgr, insStmt, -1, nil, defaultFormat, qOpts)
	if err != nil {
		if _, dropErr := mgr.DropCollection(stmt.Name); dropErr == nil {
			if tempOwnerOut != nil && *tempOwnerOut != 0 {
				key := makeTableLockKey(mgr, stmt.Name)
				tempTableOwnerMu.Lock()
				if tempTableOwners[key] == *tempOwnerOut {
					delete(tempTableOwners, key)
				}
				tempTableOwnerMu.Unlock()
				*tempOwnerOut = 0
			}
		}
		return 0, err
	}
	return n, nil
}

func ctasInspectBSONRequirements(colDefs []ColumnDef, projTypes []string, rows [][]query.Value, sel *SelectStmt) (hasBytes bool, needsBSON bool, hasLargeUint64 bool) {
	for _, c := range colDefs {
		if strings.EqualFold(c.TypeName, "BYTEA") {
			hasBytes = true
		}
	}
	for _, pt := range projTypes {
		if pt == ctasTypeByteaArray {
			hasBytes = true
			needsBSON = true
		}
	}
	if sel != nil {
		for _, item := range sel.Select {
			if !item.Star && exprHasNestedByteaProjection(item.Expr, false) {
				hasBytes = true
				needsBSON = true
			}
		}
	}
	var walk func(v query.Value, nested bool)
	walk = func(v query.Value, nested bool) {
		switch v.Kind {
		case query.KindBytes:
			hasBytes = true
			if nested || v.I64 != 0 {
				needsBSON = true
			}
		case query.KindObjectID, query.KindDateTime:
			needsBSON = true
		case query.KindUint64:
			if v.U64 > math.MaxInt64 {
				hasLargeUint64 = true
			}
		case query.KindArray:
			for _, e := range v.Elems {
				walk(e, true)
			}
		case query.KindObject:
			for i := 1; i < len(v.Elems); i += 2 {
				walk(v.Elems[i], true)
			}
		}
	}
	for _, row := range rows {
		for _, v := range row {
			walk(v, false)
		}
	}
	return hasBytes, needsBSON, hasLargeUint64
}

func exprHasNestedByteaProjection(e Expr, insideArray bool) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprHasNestedByteaProjection(elem, true) {
				return true
			}
		}
	case *CastExpr:
		norm, err := normalizeCastTargetType(n.TargetType)
		if err == nil {
			if strings.HasSuffix(norm, "[]") {
				base := norm
				for strings.HasSuffix(base, "[]") {
					base = strings.TrimSuffix(base, "[]")
				}
				return base == "BYTEA"
			}
			if norm == "BYTEA" {
				return insideArray
			}
			// Non-BYTEA casts (e.g. ::text, ::json, ::int) cannot produce native binary values.
			return false
		}
		return exprHasNestedByteaProjection(n.Expr, insideArray)
	case *LiteralExpr:
		if insideArray && n.Val.Kind == query.KindBytes {
			return true
		}
	}
	return false
}

func inferCTASColumns(cols []string, projTypes []string, rows [][]query.Value, tableName string) ([]ColumnDef, []string, bool, error) {
	if len(cols) == 0 {
		return nil, nil, false, fmt.Errorf("treedb/sql: CREATE TABLE %q AS SELECT produced zero columns", tableName)
	}
	defs := make([]ColumnDef, len(cols))
	names := make([]string, len(cols))
	seen := make(map[string]struct{}, len(cols))
	mixedTypes := false

	resolved := make([]string, len(cols))
	for i, raw := range cols {
		name := strings.TrimSpace(raw)
		if dot := strings.LastIndexByte(name, '.'); dot >= 0 && dot+1 < len(name) {
			name = strings.TrimSpace(name[dot+1:])
		}
		if name == "" || name == "_doc" || name == "_score" || strings.ContainsAny(name, ".\\\x00") {
			continue
		}
		if _, dup := seen[name]; dup {
			return nil, nil, false, fmt.Errorf("treedb/sql: duplicate column %q in CREATE TABLE %q", name, tableName)
		}
		seen[name] = struct{}{}
		resolved[i] = name
	}

	for i := range cols {
		name := resolved[i]
		if name == "" {
			for k := i + 1; ; k++ {
				cand := fmt.Sprintf("col%d", k)
				if _, dup := seen[cand]; !dup {
					name = cand
					seen[cand] = struct{}{}
					break
				}
			}
		}
		names[i] = name

		fallbackType := ""
		if i < len(projTypes) {
			fallbackType = projTypes[i]
		}
		typeName, colMixed := inferCTASColumnType(rows, i, name, fallbackType)
		if colMixed {
			mixedTypes = true
		}
		defs[i] = ColumnDef{
			Name:     name,
			TypeName: typeName,
			Nullable: true,
		}
	}
	return defs, names, mixedTypes, nil
}

const maxExactFloat64Int64 int64 = 1 << 53
const maxExactFloat64Uint64 uint64 = 1 << 53
const ctasTypeMixed = "__MIXED__"
const ctasTypeByteaArray = "__BYTEA_ARRAY__"
const ctasBSONSourceKey = "\x00bson_source"

func inferCTASColumnType(rows [][]query.Value, colIdx int, colName string, fallbackType string) (string, bool) {
	if colName == "_id" {
		return "TEXT", false
	}
	var (
		hasInt64        bool
		hasNegInt64     bool
		hasUint64       bool
		hasLargeUint64  bool
		hasFloat64      bool
		hasImpreciseInt bool
		otherType       string
		hasNonNull      bool
	)
	for _, row := range rows {
		if colIdx >= len(row) {
			continue
		}
		v := row[colIdx]
		if v.IsNullOrMissing() {
			continue
		}
		hasNonNull = true
		switch v.Kind {
		case query.KindInt64:
			hasInt64 = true
			if v.I64 < 0 {
				hasNegInt64 = true
			}
			if v.I64 > maxExactFloat64Int64 || v.I64 < -maxExactFloat64Int64 {
				hasImpreciseInt = true
			}
		case query.KindUint64:
			hasUint64 = true
			if v.U64 > math.MaxInt64 {
				hasLargeUint64 = true
			}
			if v.U64 > maxExactFloat64Uint64 {
				hasImpreciseInt = true
			}
		case query.KindFloat64:
			hasFloat64 = true
		case query.KindBool:
			if otherType != "" && otherType != "BOOL" {
				return "TEXT", true
			}
			otherType = "BOOL"
		case query.KindString, query.KindDateTime, query.KindObjectID:
			if otherType != "" && otherType != "TEXT" {
				return "TEXT", true
			}
			otherType = "TEXT"
		case query.KindBytes:
			if otherType != "" && otherType != "BYTEA" {
				return "TEXT", true
			}
			otherType = "BYTEA"
		case query.KindArray, query.KindObject:
			if otherType != "" && otherType != "JSON" {
				return "TEXT", true
			}
			otherType = "JSON"
		default:
			if otherType != "" && otherType != "TEXT" {
				return "TEXT", true
			}
			otherType = "TEXT"
		}
	}
	if !hasNonNull {
		if fallbackType == ctasTypeMixed {
			return "TEXT", true
		}
		if fallbackType == ctasTypeByteaArray {
			return "JSON", true
		}
		if fallbackType != "" {
			return fallbackType, false
		}
		return "TEXT", false
	}
	hasNumeric := hasInt64 || hasUint64 || hasFloat64
	if hasNumeric && otherType != "" {
		return "TEXT", true
	}
	if otherType != "" {
		if otherType == "JSON" {
			if _, isArr := parseArrayColumnTypeName(fallbackType); isArr {
				return fallbackType, false
			}
		}
		return otherType, false
	}
	if hasFloat64 {
		if (hasInt64 || hasUint64) && hasImpreciseInt {
			return "TEXT", true
		}
		return "DOUBLE", false
	}
	if hasInt64 && hasUint64 {
		if !hasLargeUint64 {
			return "BIGINT", false
		}
		if !hasNegInt64 {
			return "UBIGINT", false
		}
		return "TEXT", true
	}
	if hasUint64 {
		return "UBIGINT", false
	}
	return "BIGINT", false
}

type ctasSourceSchema struct {
	cols  []string
	types []string
}

func discoverSchemalessCollectionFields(ctx context.Context, col *collections.Collection) ([]string, error) {
	docFmt := col.StorageLayoutSummary().DocumentFormat
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte
	colSet := map[string]struct{}{"_id": {}}
	cols := []string{"_id"}
	_, err := col.ScanBorrowedDocumentsRangeFuncContext(ctx, collections.PrimaryKeyRangeScanOptions{}, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		raw := rec.Document
		if len(raw) == 0 {
			return true, nil
		}
		switch docFmt {
		case collections.DocumentFormatTemplateV1:
			if raw[0] != '{' && mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], raw)
				if mErr != nil {
					return false, mErr
				}
				raw = matBuf
			}
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) == nil {
				for k := range obj {
					if _, exists := colSet[k]; !exists {
						colSet[k] = struct{}{}
						cols = append(cols, k)
					}
				}
			}
		case collections.DocumentFormatBSON:
			var doc bson.D
			if bson.Unmarshal(raw, &doc) == nil {
				for _, elem := range doc {
					if _, exists := colSet[elem.Key]; !exists {
						colSet[elem.Key] = struct{}{}
						cols = append(cols, elem.Key)
					}
				}
			}
		default:
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) == nil {
				for k := range obj {
					if _, exists := colSet[k]; !exists {
						colSet[k] = struct{}{}
						cols = append(cols, k)
					}
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if len(cols) > 1 {
		slices.Sort(cols[1:])
	}
	return cols, nil
}

func pgOIDToCTASName(oid uint32) string {
	switch oid {
	case 16: // bool
		return "BOOL"
	case 17: // bytea
		return "BYTEA"
	case 20, 21, 23, 26: // int8, int2, int4, oid
		return "BIGINT"
	case 700, 701, 1700: // float4, float8, numeric
		return "DOUBLE"
	case 114, 3802, 1000, 1005, 1007, 1009, 1015, 1016, 1021, 1022, 1028: // json, jsonb, array OIDs
		return "JSON"
	default:
		return "TEXT"
	}
}

func rowColTypeToCTASName(t collections.RowColumnType) string {
	switch t {
	case collections.RowColInt64:
		return "BIGINT"
	case collections.RowColUint64:
		return "UBIGINT"
	case collections.RowColFloat64:
		return "DOUBLE"
	case collections.RowColBool:
		return "BOOL"
	case collections.RowColString:
		return "TEXT"
	case collections.RowColBytes:
		return "BYTEA"
	case collections.RowColJSON:
		return ctasTypeMixed
	case collections.RowColFloat32Vector:
		return "JSON"
	default:
		return ""
	}
}

func typedFieldTypeToCTASName(valType string) string {
	switch strings.ToLower(strings.TrimSpace(valType)) {
	case "int64":
		return "BIGINT"
	case "uint64":
		return "UBIGINT"
	case "double", "float64":
		return "DOUBLE"
	case "bool":
		return "BOOL"
	case "string":
		return "TEXT"
	case "bytes":
		return "BYTEA"
	case "float32_vector":
		return "JSON"
	default:
		return ""
	}
}

func validateSelectForWithNoData(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) error {
	if sel == nil {
		return nil
	}
	if !sel.HasExtended && sel.From.Name != "" && sel.From.Subquery == nil {
		if col, err := mgr.OpenCollection(sel.From.Name); err == nil {
			useExtended := false
			if sel.Join != nil {
				if _, jErr := mgr.OpenCollection(sel.Join.Table); errors.Is(jErr, collections.ErrCollectionNotFound) {
					if _, isView, vErr := lookupView(ctx, mgr, sel.Join.Table); (vErr == nil && isView) || isVirtualCatalogTable(sel.Join.Table) {
						useExtended = true
					}
				}
				if !useExtended && postJoinUnnestResolvesToJoin(mgr, sel, nil) {
					useExtended = true
				}
			}
			if !useExtended {
				_, cErr := compileSelectWithContext(ctx, col, mgr, sel, params, qOpts, DatabaseNameFromContext(ctx))
				return cErr
			}
		}
	}
	return validateSelectExprsStatic(ctx, mgr, sel, nil, nil)
}

func validateSelectExprsStatic(ctx context.Context, mgr *collections.CollectionManager, sel *SelectStmt, outerCTEs map[string]bool, seenViews map[string]bool) error {
	if sel == nil {
		return nil
	}
	localCTEs := make(map[string]bool, len(outerCTEs)+len(sel.With))
	for k, v := range outerCTEs {
		localCTEs[k] = v
	}
	for _, cte := range sel.With {
		if cte != nil {
			if err := validateSelectExprsStatic(ctx, mgr, cte.Query, localCTEs, seenViews); err != nil {
				return err
			}
			if cte.Name != "" {
				localCTEs[cte.Name] = true
			}
		}
	}
	checkRel := func(name string, sub *SelectStmt) error {
		if sub != nil {
			return validateSelectExprsStatic(ctx, mgr, sub, localCTEs, seenViews)
		}
		if name == "" || localCTEs[name] || isVirtualCatalogTable(name) {
			return nil
		}
		if _, err := mgr.OpenCollection(name); err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				if viewSQL, isView, vErr := lookupView(ctx, mgr, name); vErr == nil && isView {
					if seenViews[name] {
						return fmt.Errorf("%w: cyclic view reference %q", ErrUnsupportedSQL, name)
					}
					nextSeen := make(map[string]bool, len(seenViews)+1)
					for k, v := range seenViews {
						nextSeen[k] = v
					}
					nextSeen[name] = true
					vStmt, pErr := Parse(viewSQL)
					if pErr != nil {
						return pErr
					}
					if vSel, ok := vStmt.(*SelectStmt); ok {
						return validateSelectExprsStatic(ctx, mgr, vSel, nil, nextSeen)
					}
					return nil
				}
			}
			return err
		}
		return nil
	}
	checkTableFunc := func(tf *TableFunc, alias string, colAliases []string) error {
		if tf == nil {
			return nil
		}
		if tf.Name != "GENERATE_SERIES" {
			return fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
		}
		if len(tf.Args) < 2 || len(tf.Args) > 4 {
			return fmt.Errorf("%w: generate_series requires 2 to 4 arguments, got %d", ErrSyntax, len(tf.Args))
		}
		maxCols := 1
		if tf.WithOrdinality {
			maxCols = 2
		}
		if len(colAliases) > maxCols {
			name := alias
			if name == "" {
				name = "generate_series"
			}
			return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, maxCols, len(colAliases))
		}
		for _, arg := range tf.Args {
			if err := validateExprStatic(ctx, mgr, arg, localCTEs, seenViews); err != nil {
				return err
			}
		}
		return nil
	}
	if err := checkRel(sel.From.Name, sel.From.Subquery); err != nil {
		return err
	}
	if err := checkTableFunc(sel.From.TableFunc, sel.From.Alias, sel.From.ColumnAliases); err != nil {
		return err
	}
	if sel.Join != nil {
		if err := checkRel(sel.Join.Table, sel.Join.Subquery); err != nil {
			return err
		}
		if err := checkTableFunc(sel.Join.TableFunc, sel.Join.Alias, sel.Join.ColumnAliases); err != nil {
			return err
		}
	}
	for _, j := range sel.ExtraJoins {
		if j != nil {
			if err := checkRel(j.Table, j.Subquery); err != nil {
				return err
			}
			if err := checkTableFunc(j.TableFunc, j.Alias, j.ColumnAliases); err != nil {
				return err
			}
		}
	}
	for _, item := range sel.Select {
		if !item.Star {
			if err := validateExprStatic(ctx, mgr, item.Expr, localCTEs, seenViews); err != nil {
				return err
			}
		}
	}
	if err := validateExprStatic(ctx, mgr, sel.Where, localCTEs, seenViews); err != nil {
		return err
	}
	for _, g := range sel.GroupBy {
		if err := validateExprStatic(ctx, mgr, g, localCTEs, seenViews); err != nil {
			return err
		}
	}
	if err := validateExprStatic(ctx, mgr, sel.Having, localCTEs, seenViews); err != nil {
		return err
	}
	for _, ob := range sel.OrderBy {
		if err := validateExprStatic(ctx, mgr, ob.Expr, localCTEs, seenViews); err != nil {
			return err
		}
	}
	if err := validateExprStatic(ctx, mgr, sel.Limit, localCTEs, seenViews); err != nil {
		return err
	}
	if err := validateExprStatic(ctx, mgr, sel.Offset, localCTEs, seenViews); err != nil {
		return err
	}
	return nil
}

func validateExprStatic(ctx context.Context, mgr *collections.CollectionManager, e Expr, ctes map[string]bool, seenViews map[string]bool) error {
	if e == nil {
		return nil
	}
	switch n := e.(type) {
	case *BinaryExpr:
		if err := validateExprStatic(ctx, mgr, n.Left, ctes, seenViews); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.Right, ctes, seenViews)
	case *UnaryExpr:
		return validateExprStatic(ctx, mgr, n.Child, ctes, seenViews)
	case *InExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := validateExprStatic(ctx, mgr, item, ctes, seenViews); err != nil {
				return err
			}
		}
	case *BetweenExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		if err := validateExprStatic(ctx, mgr, n.Low, ctes, seenViews); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.High, ctes, seenViews)
	case *LikeExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.Pattern, ctes, seenViews)
	case *JSONPathExpr:
		return validateExprStatic(ctx, mgr, n.Target, ctes, seenViews)
	case *CastExpr:
		if _, err := normalizeCastTargetType(n.TargetType); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.Expr, ctes, seenViews)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if err := validateExprStatic(ctx, mgr, elem, ctes, seenViews); err != nil {
				return err
			}
		}
	case *SubscriptExpr:
		if err := validateExprStatic(ctx, mgr, n.Target, ctes, seenViews); err != nil {
			return err
		}
		if lit, ok := n.Index.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() && lit.Val.Kind != query.KindInt64 && lit.Val.Kind != query.KindUint64 {
			return fmt.Errorf("treedb/sql: array subscript must be an integer, got %v", lit.Val.Kind)
		}
		return validateExprStatic(ctx, mgr, n.Index, ctes, seenViews)
	case *CaseExpr:
		if err := validateExprStatic(ctx, mgr, n.Operand, ctes, seenViews); err != nil {
			return err
		}
		for _, w := range n.Whens {
			if err := validateExprStatic(ctx, mgr, w.Cond, ctes, seenViews); err != nil {
				return err
			}
			if err := validateExprStatic(ctx, mgr, w.Result, ctes, seenViews); err != nil {
				return err
			}
		}
		return validateExprStatic(ctx, mgr, n.Else, ctes, seenViews)
	case *SubqueryExpr:
		return validateSelectExprsStatic(ctx, mgr, n.Query, ctes, seenViews)
	case *InSubqueryExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		return validateSelectExprsStatic(ctx, mgr, n.Query, ctes, seenViews)
	case *ExistsExpr:
		return validateSelectExprsStatic(ctx, mgr, n.Query, ctes, seenViews)
	case *WindowExpr:
		if n.Func != nil {
			for _, a := range n.Func.Args {
				if err := validateExprStatic(ctx, mgr, a, ctes, seenViews); err != nil {
					return err
				}
			}
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if err := validateExprStatic(ctx, mgr, p, ctes, seenViews); err != nil {
					return err
				}
			}
			for _, o := range n.Over.OrderBy {
				if err := validateExprStatic(ctx, mgr, o.Expr, ctes, seenViews); err != nil {
					return err
				}
			}
		}
	case *FuncExpr:
		for _, a := range n.Args {
			if err := validateExprStatic(ctx, mgr, a, ctes, seenViews); err != nil {
				return err
			}
		}
		switch n.Name {
		case "VERSION", "CURRENT_DATABASE", "CURRENT_USER", "SESSION_USER", "CURRENT_SCHEMA":
			if len(n.Args) != 0 {
				return fmt.Errorf("%w: %s takes no arguments", ErrUnsupportedSQL, n.Name)
			}
			return nil
		case "COUNT", "SUM", "AVG", "MIN", "MAX",
			"MATCH", "BM25_SCORE", "VECTOR_DISTANCE",
			"ROW_NUMBER", "RANK", "DENSE_RANK", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE":
			return nil
		}
		dummyArgs := make([]*query.Expr, len(n.Args))
		for i := range dummyArgs {
			dummyArgs[i] = query.Field("_dummy")
		}
		if _, ok, err := lowerPGCatalogFunc(n, dummyArgs, nil, ctx, nil); ok {
			return err
		}
		_, err := query.CompileExpr(query.Call(n.Name, dummyArgs...), func(string) int { return 0 }, nil)
		return err
	}
	return nil
}

func inferCTASProjectionSchema(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	outerCTEs map[string]ctasSourceSchema,
	seenViews map[string]bool,
) ([]string, []string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if sel == nil {
		return nil, nil, fmt.Errorf("%w: nil SELECT statement", ErrSyntax)
	}
	cteSchemas := make(map[string]ctasSourceSchema, len(outerCTEs)+len(sel.With))
	for k, v := range outerCTEs {
		cteSchemas[k] = v
	}
	for _, cte := range sel.With {
		if cte == nil || cte.Query == nil {
			continue
		}
		cCols, cTypes, err := inferCTASProjectionSchema(ctx, mgr, cte.Query, params, cteSchemas, seenViews)
		if err != nil {
			return nil, nil, err
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(cCols) {
				return nil, nil, fmt.Errorf("%w: CTE %q column count mismatch", ErrSyntax, cte.Name)
			}
			cCols = append([]string(nil), cte.Columns...)
		}
		cteSchemas[cte.Name] = ctasSourceSchema{cols: cCols, types: cTypes}
	}

	var sources []ctasSourceSchema
	var sourceNames [][2]string // {alias, tableName} per source, for qualified stars
	sourceTypes := make(map[string]string)
	sourceQualTypes := make(map[recordColumn]string)
	addSource := func(alias, tableName string, sc ctasSourceSchema) {
		sources = append(sources, sc)
		sourceNames = append(sourceNames, [2]string{alias, tableName})
		for i, col := range sc.cols {
			t := ""
			if i < len(sc.types) {
				t = sc.types[i]
			}
			if t == "" {
				continue
			}
			if _, exists := sourceTypes[col]; !exists {
				sourceTypes[col] = t
			}
			if _, exists := sourceQualTypes[recordColumn{source: "", field: col}]; !exists {
				sourceQualTypes[recordColumn{source: "", field: col}] = t
			}
			if alias != "" {
				sourceTypes[alias+"."+col] = t
				sourceQualTypes[recordColumn{source: alias, field: col}] = t
			}
			if tableName != "" && tableName != alias {
				sourceTypes[tableName+"."+col] = t
				sourceQualTypes[recordColumn{source: tableName, field: col}] = t
			}
			if tableName != "" && !strings.Contains(tableName, ".") {
				sourceTypes["public."+tableName+"."+col] = t
				sourceQualTypes[recordColumn{source: "public." + tableName, field: col}] = t
			}
		}
		if alias != "" {
			if _, exists := sourceTypes[alias+"._id"]; !exists {
				sourceTypes[alias+"._id"] = "TEXT"
			}
		}
		if tableName != "" && tableName != alias {
			if _, exists := sourceTypes[tableName+"._id"]; !exists {
				sourceTypes[tableName+"._id"] = "TEXT"
			}
		}
		if tableName != "" && !strings.Contains(tableName, ".") {
			if _, exists := sourceTypes["public."+tableName+"._id"]; !exists {
				sourceTypes["public."+tableName+"._id"] = "TEXT"
			}
		}
	}

	hasStar := false
	for _, item := range sel.Select {
		if item.Star {
			hasStar = true
			break
		}
	}
	// Non-extended SELECT * against a real collection compiles via compileSelectWithDatabase,
	// which expands declared RowSchema columns when present (or 0 columns for explicit
	// zero-column tables), and projects (_id, _doc) for schemaless collections.
	nativeStar := false
	nativeZeroCols := false
	var nativeRowSchema *collections.RowSchema
	if hasStar && !sel.HasExtended && sel.From.Subquery == nil && sel.From.Name != "" && !isVirtualCatalogTable(sel.From.Name) {
		if _, isCTE := cteSchemas[sel.From.Name]; !isCTE {
			if _, isView, vErr := lookupView(ctx, mgr, sel.From.Name); vErr == nil && !isView {
				if col, cErr := mgr.OpenCollection(sel.From.Name); cErr == nil {
					meta := col.Meta()
					if isExplicitZeroColumnTable(meta) {
						nativeZeroCols = true
					} else if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
						nativeRowSchema = meta.Options.RowSchema
					} else if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
						nativeStar = false
					} else {
						nativeStar = true
					}
				} else {
					nativeStar = true
				}
			}
		}
	}

	resolveTableRef := func(name string, sub *SelectStmt, tf *TableFunc, alias string, colAliases []string) error {
		if tf != nil {
			if tf.Name != "GENERATE_SERIES" {
				return fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
			}
			if len(tf.Args) < 2 || len(tf.Args) > 4 {
				return fmt.Errorf("%w: generate_series requires 2 to 4 arguments, got %d", ErrSyntax, len(tf.Args))
			}
			gsCols := generateSeriesColumnNamesW7(tf, alias, colAliases)
			if len(colAliases) > len(gsCols) {
				tname := alias
				if tname == "" {
					tname = "generate_series"
				}
				return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, tname, len(gsCols), len(colAliases))
			}
			gsTypes := make([]string, len(gsCols))
			gsTypes[0] = inferGenerateSeriesCTASTypeW7(tf)
			for i := 1; i < len(gsTypes); i++ {
				gsTypes[i] = "BIGINT"
			}
			tableName := ""
			if alias == "" {
				tableName = strings.ToLower(tf.Name)
			}
			addSource(alias, tableName, ctasSourceSchema{
				cols:  gsCols,
				types: gsTypes,
			})
			return nil
		}
		if sub != nil {
			sCols, sTypes, err := inferCTASProjectionSchema(ctx, mgr, sub, params, cteSchemas, seenViews)
			if err != nil {
				return err
			}
			if len(colAliases) > 0 {
				if len(colAliases) > len(sCols) {
					tname := alias
					if tname == "" {
						tname = "subquery"
					}
					return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, tname, len(sCols), len(colAliases))
				}
				renamed := append([]string(nil), sCols...)
				copy(renamed, colAliases)
				sCols = renamed
			}
			addSource(alias, "", ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		if name == "" {
			return nil
		}
		if sc, ok := cteSchemas[name]; ok {
			addSource(alias, name, sc)
			return nil
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				if viewSQL, isView, vErr := lookupView(ctx, mgr, name); vErr == nil && isView {
					if seenViews[name] {
						return fmt.Errorf("%w: cyclic view reference %q", ErrUnsupportedSQL, name)
					}
					nextSeen := make(map[string]bool, len(seenViews)+1)
					for k, v := range seenViews {
						nextSeen[k] = v
					}
					nextSeen[name] = true
					vStmt, pErr := Parse(viewSQL)
					if pErr != nil {
						return pErr
					}
					vSel, ok := vStmt.(*SelectStmt)
					if !ok {
						return fmt.Errorf("treedb/sql: view %q does not contain a SELECT statement", name)
					}
					vCols, vTypes, vInferErr := inferCTASProjectionSchema(ctx, mgr, vSel, nil, nil, nextSeen)
					if vInferErr != nil {
						return vInferErr
					}
					addSource(alias, name, ctasSourceSchema{cols: vCols, types: vTypes})
					return nil
				}
				if catCols, ok := VirtualCatalogColumns(ctx, mgr, name); ok {
					sCols := make([]string, len(catCols))
					sTypes := make([]string, len(catCols))
					for i, cc := range catCols {
						sCols[i] = cc.Name
						sTypes[i] = pgOIDToCTASName(cc.OID)
					}
					addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
					return nil
				}
			}
			return err
		}
		meta := col.Meta()
		isBSONSource := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat) == collections.DocumentFormatBSON
		if isBSONSource {
			sourceTypes[ctasBSONSourceKey] = "1"
		}
		if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
			hasID := false
			for _, rc := range meta.Options.RowSchema.Columns {
				if rc.Name == "_id" {
					hasID = true
					break
				}
			}
			extra := 0
			if !hasID {
				extra = 1
			}
			sCols := make([]string, 0, len(meta.Options.RowSchema.Columns)+extra)
			sTypes := make([]string, 0, len(meta.Options.RowSchema.Columns)+extra)
			if !hasID {
				sCols = append(sCols, "_id")
				sTypes = append(sTypes, "TEXT")
			}
			for _, rc := range meta.Options.RowSchema.Columns {
				sCols = append(sCols, rc.Name)
				colTypeName := rowColTypeToCTASName(rc.Type)
				if rc.ArrayElementType != "" {
					colTypeName = rc.ArrayElementType + "[]"
				}
				sTypes = append(sTypes, colTypeName)
			}
			addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		typedByName := make(map[string]string)
		if dc := meta.Options.DocumentConstraints; dc != nil && len(dc.Columns) > 0 {
			for _, cc := range dc.Columns {
				colTypeName := rowColTypeToCTASName(cc.Type)
				if dt := strings.ToUpper(strings.TrimSpace(rowDeclaredSQLType(cc.ToRowColumnDef()))); dt != "" {
					switch dt {
					case "SMALLSERIAL":
						colTypeName = "SMALLINT"
					case "SERIAL":
						colTypeName = "INTEGER"
					case "BIGSERIAL":
						colTypeName = "BIGINT"
					default:
						colTypeName = dt
					}
				}
				if colTypeName != "" {
					typedByName[cc.Name] = colTypeName
				}
			}
		}
		if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil && layout.Enabled {
			for _, f := range layout.Fields {
				if t := typedFieldTypeToCTASName(string(f.ValueType)); t != "" {
					if f.Name != "" && typedByName[f.Name] == "" {
						typedByName[f.Name] = t
					}
					if f.Path != "" && typedByName[f.Path] == "" {
						typedByName[f.Path] = t
					}
				}
			}
		}
		if decl := DeclaredSchemaColumns(meta); len(decl) > 0 {
			hasID := false
			for _, d := range decl {
				if d == "_id" {
					hasID = true
					break
				}
			}
			isDocConstraints := meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0
			extra := 0
			if !hasID && !isDocConstraints {
				extra = 1
			}
			sCols := make([]string, 0, len(decl)+extra)
			sTypes := make([]string, 0, len(decl)+extra)
			if !hasID && !isDocConstraints {
				sCols = append(sCols, "_id")
				sTypes = append(sTypes, "TEXT")
			}
			for _, d := range decl {
				t := typedByName[d]
				if t == "" && isBSONSource && d != "_id" {
					t = ctasTypeByteaArray
				}
				sCols = append(sCols, d)
				sTypes = append(sTypes, t)
			}
			addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		if hasStar && !nativeStar {
			sCols, err := discoverSchemalessCollectionFields(ctx, col)
			if err != nil {
				return err
			}
			sTypes := make([]string, len(sCols))
			fieldType := ctasTypeMixed
			if isBSONSource {
				fieldType = ctasTypeByteaArray
			}
			for i, c := range sCols {
				if c == "_id" {
					sTypes[i] = "TEXT"
				} else {
					sTypes[i] = fieldType
				}
			}
			addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		addSource(alias, name, ctasSourceSchema{
			cols:  []string{"_id", "_doc"},
			types: []string{"TEXT", "TEXT"},
		})
		return nil
	}

	if err := resolveTableRef(sel.From.Name, sel.From.Subquery, sel.From.TableFunc, sel.From.Alias, sel.From.ColumnAliases); err != nil {
		return nil, nil, err
	}
	if sel.Join != nil {
		if err := resolveTableRef(sel.Join.Table, sel.Join.Subquery, sel.Join.TableFunc, sel.Join.Alias, sel.Join.ColumnAliases); err != nil {
			return nil, nil, err
		}
	}
	for _, j := range sel.ExtraJoins {
		if j == nil {
			continue
		}
		if err := resolveTableRef(j.Table, j.Subquery, j.TableFunc, j.Alias, j.ColumnAliases); err != nil {
			return nil, nil, err
		}
	}
	if sel.Unnest != nil {
		uCol := sel.Unnest.Alias
		if uCol == "" {
			uCol = sel.Unnest.Path
		}
		uType := ctasTypeMixed
		if sourceTypes[ctasBSONSourceKey] != "" {
			uType = ctasTypeByteaArray
		} else if sel.Unnest.PathIdent != nil && len(sel.Unnest.PathIdent.Parts) > 0 {
			parts := sel.Unnest.PathIdent.Parts
			if len(parts) == 1 {
				if pt, ok := sourceQualTypes[recordColumn{source: "", field: parts[0]}]; ok && pt == ctasTypeByteaArray {
					uType = ctasTypeByteaArray
				}
			} else {
				matched := false
				if len(parts) >= 3 {
					if pt, ok := sourceQualTypes[recordColumn{source: parts[0] + "." + parts[1], field: parts[2]}]; ok {
						matched = true
						if pt == ctasTypeByteaArray {
							uType = ctasTypeByteaArray
						}
					}
				}
				if !matched {
					if pt, ok := sourceQualTypes[recordColumn{source: parts[0], field: parts[1]}]; ok {
						matched = true
						if pt == ctasTypeByteaArray {
							uType = ctasTypeByteaArray
						}
					}
				}
				if !matched {
					if pt, ok := sourceQualTypes[recordColumn{source: "", field: parts[0]}]; ok && pt == ctasTypeByteaArray {
						uType = ctasTypeByteaArray
					}
				}
			}
		} else if pt, ok := lookupCTASSourceType(sourceTypes, sel.Unnest.Path); ok && pt == ctasTypeByteaArray {
			uType = ctasTypeByteaArray
		} else if sel.Unnest.Path != "" {
			parts := strings.Split(sel.Unnest.Path, ".")
			for i := 1; i < len(parts); i++ {
				if pt, ok := lookupCTASSourceType(sourceTypes, strings.Join(parts[:i], ".")); ok && pt == ctasTypeByteaArray {
					uType = ctasTypeByteaArray
					break
				}
			}
		}
		if uCol != "" {
			addSource("", "", ctasSourceSchema{cols: []string{uCol}, types: []string{uType}})
		}
	}

	var outCols []string
	var outTypes []string
	for i, item := range sel.Select {
		if q, isQual := starQualifier(item); isQual {
			matched := -1
			for si, names := range sourceNames {
				if sourceMatchesStarQualifier(q, names[0], names[1]) {
					if matched >= 0 {
						return nil, nil, fmt.Errorf("treedb/sql: table reference %q is ambiguous", q)
					}
					matched = si
				}
			}
			if matched < 0 {
				return nil, nil, missingFromClauseEntryError(q)
			}
			sc := sources[matched]
			for j, c := range sc.cols {
				outCols = append(outCols, c)
				if j < len(sc.types) {
					outTypes = append(outTypes, sc.types[j])
				} else {
					outTypes = append(outTypes, "")
				}
			}
			continue
		}
		if item.Star {
			if nativeZeroCols {
				continue
			}
			if nativeRowSchema != nil {
				for _, rc := range nativeRowSchema.Columns {
					outCols = append(outCols, rc.Name)
					colTypeName := rowColTypeToCTASName(rc.Type)
					if rc.ArrayElementType != "" {
						colTypeName = rc.ArrayElementType + "[]"
					}
					outTypes = append(outTypes, colTypeName)
				}
				continue
			}
			if nativeStar {
				outCols = append(outCols, "_id", "_doc")
				outTypes = append(outTypes, "TEXT", "TEXT")
				continue
			}
			for _, sc := range sources {
				for j, c := range sc.cols {
					outCols = append(outCols, c)
					if j < len(sc.types) {
						outTypes = append(outTypes, sc.types[j])
					} else {
						outTypes = append(outTypes, "")
					}
				}
			}
			continue
		}
		name := item.Alias
		if name == "" {
			name = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}
		var exprErr error
		t := inferCTASExprType(ctx, mgr, item.Expr, sourceTypes, params, cteSchemas, seenViews, &exprErr)
		if exprErr != nil {
			return nil, nil, exprErr
		}
		outCols = append(outCols, name)
		outTypes = append(outTypes, t)
	}
	return outCols, outTypes, nil
}

func lookupCTASSourceType(sourceTypes map[string]string, path string) (string, bool) {
	if t, ok := sourceTypes[path]; ok {
		return t, true
	}
	if len(path) > 7 && strings.EqualFold(path[:7], "public.") {
		if t, ok := sourceTypes["public."+path[7:]]; ok {
			return t, true
		}
	}
	return "", false
}

func inferCTASExprType(
	ctx context.Context,
	mgr *collections.CollectionManager,
	e Expr,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) string {
	if e == nil || (errOut != nil && *errOut != nil) {
		return ""
	}
	switch n := e.(type) {
	case *IdentExpr:
		p := n.Path()
		if t, ok := lookupCTASSourceType(sourceTypes, p); ok {
			if t == "" {
				if sourceTypes[ctasBSONSourceKey] != "" && p != "_id" {
					return ctasTypeByteaArray
				}
				return ctasTypeMixed
			}
			return t
		}
		if p == "_id" {
			return "TEXT"
		}
		// Check whether any containing prefix (e.g. "payload" or "x.payload"
		// for "payload.bin" / "x.payload.bin") carries a BSON requirement from
		// a derived table, CTE, or view.
		for i := 1; i < len(n.Parts); i++ {
			prefix := strings.Join(n.Parts[:i], ".")
			if pt, ok := lookupCTASSourceType(sourceTypes, prefix); ok && pt == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
		}
		// Untyped document fields and unresolved nested field paths (e.g. payload.n)
		// have dynamic runtime types; preserve BSON storage when sourced from a
		// BSON collection, or lossless document fallback otherwise.
		if sourceTypes[ctasBSONSourceKey] != "" {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindInt64:
			return "BIGINT"
		case query.KindUint64:
			return "UBIGINT"
		case query.KindFloat64:
			return "DOUBLE"
		case query.KindBool:
			return "BOOL"
		case query.KindString, query.KindDateTime, query.KindObjectID:
			return "TEXT"
		case query.KindBytes:
			return "BYTEA"
		case query.KindArray, query.KindObject:
			return "JSON"
		default:
			return ""
		}
	case *ParamExpr:
		if n.Index >= 0 && n.Index < len(params) {
			return inferCTASExprType(ctx, mgr, &LiteralExpr{Val: params[n.Index].Val}, sourceTypes, params, cteSchemas, seenViews, errOut)
		}
		return ""
	case *CastExpr:
		// Walk the operand first so view cycles or missing relations inside
		// wrapped subqueries are surfaced even though the cast fixes the type.
		_ = inferCTASExprType(ctx, mgr, n.Expr, sourceTypes, params, cteSchemas, seenViews, errOut)
		norm, err := normalizeCastTargetType(n.TargetType)
		if err != nil {
			return ""
		}
		if strings.HasSuffix(norm, "[]") {
			base := norm
			for strings.HasSuffix(base, "[]") {
				base = strings.TrimSuffix(base, "[]")
			}
			if base == "BYTEA" {
				return ctasTypeByteaArray
			}
			return "JSON"
		}
		switch {
		case norm == "INT2" || norm == "INT4" || norm == "INT64" || norm == "OID":
			return "BIGINT"
		case norm == "FLOAT4" || norm == "FLOAT64" || strings.HasPrefix(norm, "NUMERIC("):
			return "DOUBLE"
		case norm == "BOOL":
			return "BOOL"
		case norm == "BYTEA":
			return "BYTEA"
		default:
			return "TEXT"
		}
	case *ArrayExpr:
		for _, elem := range n.Elements {
			et := inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
			if et == "BYTEA" || et == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
		}
		return "JSON"
	case *SubscriptExpr:
		return inferCTASSubscriptType(ctx, mgr, n, sourceTypes, params, cteSchemas, seenViews, errOut)
	case *UnaryExpr:
		switch n.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull, query.OpExists:
			return "BOOL"
		case query.OpBitNot:
			t := inferCTASExprType(ctx, mgr, n.Child, sourceTypes, params, cteSchemas, seenViews, errOut)
			if t == "BIGINT" || t == "UBIGINT" {
				return t
			}
			return ctasTypeMixed
		case query.OpNeg:
			t := inferCTASExprType(ctx, mgr, n.Child, sourceTypes, params, cteSchemas, seenViews, errOut)
			if t == "BIGINT" || t == "UBIGINT" {
				return ctasTypeMixed
			}
			return t
		default:
			_ = inferCTASExprType(ctx, mgr, n.Child, sourceTypes, params, cteSchemas, seenViews, errOut)
			return ctasTypeMixed
		}
	case *BinaryExpr:
		switch n.Op {
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
			query.OpIsDistinctFrom, query.OpIsNotDistinctFrom,
			query.OpAnd, query.OpOr,
			query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
			query.OpTextSearchMatch,
			query.OpJSONBContains, query.OpJSONBContainedBy,
			query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
			return "BOOL"
		case query.OpJSONBDeletePath, query.OpJSONBConcat:
			return "JSON"
		case query.OpDiv, query.OpPow:
			_ = inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			_ = inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			return "DOUBLE"
		case query.OpBitShiftLeft, query.OpBitShiftRight:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			_ = inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == "BIGINT" || lt == "UBIGINT" {
				return lt
			}
			return ctasTypeMixed
		case query.OpBitAnd, query.OpBitOr, query.OpBitXor:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			rt := inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == "BIGINT" && rt == "BIGINT" {
				return "BIGINT"
			}
			if lt == "UBIGINT" && rt == "UBIGINT" {
				return "UBIGINT"
			}
			return ctasTypeMixed
		case query.OpConcat:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			rt := inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == ctasTypeByteaArray || rt == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
			if lt == "JSON" || rt == "JSON" || lt == ctasTypeMixed || rt == ctasTypeMixed {
				return ctasTypeMixed
			}
			return "TEXT"
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			rt := inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == ctasTypeMixed || rt == ctasTypeMixed || lt == ctasTypeByteaArray || rt == ctasTypeByteaArray {
				return ctasTypeMixed
			}
			if lt == "DOUBLE" || rt == "DOUBLE" {
				return "DOUBLE"
			}
			if (lt == "BIGINT" && rt == "UBIGINT") || (lt == "UBIGINT" && rt == "BIGINT") {
				return ctasTypeMixed
			}
			if (n.Op == query.OpAdd || n.Op == query.OpSub || n.Op == query.OpMul) && (lt == "UBIGINT" || rt == "UBIGINT") {
				return ctasTypeMixed
			}
			if lt == "UBIGINT" && rt == "UBIGINT" {
				return "UBIGINT"
			}
			if lt == "BIGINT" && rt == "BIGINT" {
				return "BIGINT"
			}
			if lt == "BIGINT" || rt == "BIGINT" || lt == "UBIGINT" || rt == "UBIGINT" {
				return ctasTypeMixed
			}
			return ctasTypeMixed
		default:
			_ = inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			_ = inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			return ctasTypeMixed
		}
	case *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr, *InSubqueryExpr:
		return "BOOL"
	case *FuncExpr:
		switch n.Name {
		case "COUNT", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "STRLEN", "OCTET_LENGTH", "BIT_LENGTH", "ARRAY_LENGTH", "STRPOS", "POSITION", "ASCII", "EXTRACT":
			return "BIGINT"
		case "JSON_EXTRACT":
			bsonRequired := sourceTypes[ctasBSONSourceKey] != ""
			for i, a := range n.Args {
				at := inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				if i == 0 && at == ctasTypeByteaArray {
					bsonRequired = true
				}
			}
			if bsonRequired {
				return ctasTypeByteaArray
			}
			return ctasTypeMixed
		case "MAKE_ARRAY":
			for _, a := range n.Args {
				et := inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				if et == "BYTEA" || et == ctasTypeByteaArray {
					return ctasTypeByteaArray
				}
			}
			return "JSON"
		case "MAKE_OBJECT":
			for i := 1; i < len(n.Args); i += 2 {
				et := inferCTASExprType(ctx, mgr, n.Args[i], sourceTypes, params, cteSchemas, seenViews, errOut)
				if et == "BYTEA" || et == ctasTypeByteaArray {
					return ctasTypeByteaArray
				}
			}
			return "JSON"
		case "COND":
			if len(n.Args) >= 3 {
				_ = inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				branchTypes := make([]string, 0, 2)
				if t := inferCTASExprType(ctx, mgr, n.Args[1], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
				if t := inferCTASExprType(ctx, mgr, n.Args[2], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
				return unifyCTASBranchTypes(branchTypes)
			}
			return ctasTypeMixed
		case "SIGN":
			if len(n.Args) > 0 {
				t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				if t == ctasTypeMixed {
					return ctasTypeMixed
				}
				if t == "DOUBLE" {
					return "DOUBLE"
				}
				if t == "BIGINT" || t == "UBIGINT" {
					return "BIGINT"
				}
			}
			return "DOUBLE"
		case "MOD", "DIV":
			if len(n.Args) == 2 {
				lt := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				rt := inferCTASExprType(ctx, mgr, n.Args[1], sourceTypes, params, cteSchemas, seenViews, errOut)
				if lt == ctasTypeByteaArray || rt == ctasTypeByteaArray {
					return ctasTypeByteaArray
				}
				if lt == ctasTypeMixed || rt == ctasTypeMixed {
					return ctasTypeMixed
				}
				if lt == "DOUBLE" || rt == "DOUBLE" {
					return "DOUBLE"
				}
				if (lt == "BIGINT" && rt == "UBIGINT") || (lt == "UBIGINT" && rt == "BIGINT") {
					return ctasTypeMixed
				}
				if lt == "UBIGINT" && rt == "UBIGINT" {
					return "UBIGINT"
				}
				if lt == "BIGINT" && rt == "BIGINT" {
					return "BIGINT"
				}
				if lt == "BIGINT" || rt == "BIGINT" || lt == "UBIGINT" || rt == "UBIGINT" {
					return ctasTypeMixed
				}
			}
			return ""
		case "AVG", "SQRT", "LN", "LOG", "EXP", "PI", "SIN", "COS", "TAN", "POWER", "POW", "DEGREES", "RADIANS":
			return "DOUBLE"
		case "CEIL", "CEILING", "FLOOR", "TRUNC":
			if len(n.Args) > 0 {
				if t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					return t
				}
			}
			return "DOUBLE"
		case "ROUND":
			if len(n.Args) > 0 {
				t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				if len(n.Args) >= 2 && (t == "BIGINT" || t == "UBIGINT") {
					if prec, ok := evalCTASConstInt(n.Args[1], params); ok && prec >= 0 {
						// Nonnegative precision preserves the original integer unchanged.
						return t
					}
					// Negative or dynamic precision ROUND can widen BIGINT->UBIGINT or UBIGINT->DOUBLE.
					return ctasTypeMixed
				}
				if t != "" {
					return t
				}
			}
			return "DOUBLE"
		case "LOWER", "UPPER", "CONCAT", "CONCAT_WS", "TRIM", "BTRIM", "LTRIM", "RTRIM", "RTRIM_SPACES", "SUBSTRING", "SUBSTR", "REPLACE", "REGEXP_REPLACE", "LEFT", "RIGHT", "REPEAT", "REVERSE", "LPAD", "RPAD", "SPLIT_PART", "INITCAP", "CHR", "MD5", "DATE_TRUNC", "JSON_TEXT", "CURRENT_DATABASE", "VERSION", "CURRENT_USER", "SESSION_USER", "CURRENT_SCHEMA", "PG_TYPEOF":
			return "TEXT"
		case "ABS":
			if len(n.Args) > 0 {
				t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				if t == "BIGINT" {
					return "UBIGINT"
				}
				return t
			}
			return ""
		case "SUM":
			if len(n.Args) > 0 {
				if inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut) == "DOUBLE" {
					return "DOUBLE"
				}
			}
			// SUM over integer inputs can widen to uint64 or float64 on overflow.
			return ctasTypeMixed
		case "MIN", "MAX", "NULLIF":
			if len(n.Args) > 0 {
				return inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ""
		case "ARRAY_SUBSCRIPT":
			if len(n.Args) >= 1 {
				for _, a := range n.Args[1:] {
					_ = inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				}
				return inferCTASArrayElemTypeAtDepth(ctx, mgr, n.Args[0], 1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ctasTypeMixed
		case "COALESCE", "GREATEST", "LEAST":
			branchTypes := make([]string, 0, len(n.Args))
			for _, a := range n.Args {
				if t := inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			return unifyCTASBranchTypes(branchTypes)
		default:
			hasBSON := false
			for _, a := range n.Args {
				if inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut) == ctasTypeByteaArray {
					hasBSON = true
				}
			}
			if hasBSON {
				return ctasTypeByteaArray
			}
			return ctasTypeMixed
		}
	case *WindowExpr:
		if n.Func == nil {
			return ""
		}
		switch n.Func.Name {
		case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT":
			return "BIGINT"
		case "PERCENT_RANK", "CUME_DIST", "AVG":
			return "DOUBLE"
		case "SUM":
			if len(n.Func.Args) > 0 {
				if inferCTASExprType(ctx, mgr, n.Func.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut) == "DOUBLE" {
					return "DOUBLE"
				}
			}
			// Window SUM over integer inputs can widen to uint64 or float64 on overflow.
			return ctasTypeMixed
		case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
			if len(n.Func.Args) > 0 {
				return inferCTASExprType(ctx, mgr, n.Func.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ""
		case "LAG", "LEAD":
			var branchTypes []string
			if len(n.Func.Args) > 0 {
				if t := inferCTASExprType(ctx, mgr, n.Func.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			if len(n.Func.Args) >= 3 {
				if t := inferCTASExprType(ctx, mgr, n.Func.Args[2], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			return unifyCTASBranchTypes(branchTypes)
		default:
			return inferCTASExprType(ctx, mgr, n.Func, sourceTypes, params, cteSchemas, seenViews, errOut)
		}
	case *CaseExpr:
		branchTypes := make([]string, 0, len(n.Whens)+1)
		for _, w := range n.Whens {
			if t := inferCTASExprType(ctx, mgr, w.Result, sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
				branchTypes = append(branchTypes, t)
			}
		}
		if t := inferCTASExprType(ctx, mgr, n.Else, sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
			branchTypes = append(branchTypes, t)
		}
		return unifyCTASBranchTypes(branchTypes)
	case *JSONPathExpr:
		targetType := inferCTASExprType(ctx, mgr, n.Target, sourceTypes, params, cteSchemas, seenViews, errOut)
		if n.AsText {
			return "TEXT"
		}
		if targetType == ctasTypeByteaArray || sourceTypes[ctasBSONSourceKey] != "" {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	case *SubqueryExpr:
		if n.Query != nil {
			_, sTypes, err := inferCTASProjectionSchema(ctx, mgr, n.Query, params, cteSchemas, seenViews)
			if err != nil {
				if errOut != nil && *errOut == nil {
					*errOut = err
				}
				return ""
			}
			if len(sTypes) > 0 {
				return sTypes[0]
			}
		}
		return ""
	default:
		return ""
	}
}

func unifyCTASBranchTypes(types []string) string {
	unified := ""
	hasMixed := false
	hasBytea := false
	for _, t := range types {
		if t == "" {
			continue
		}
		if t == ctasTypeByteaArray {
			return ctasTypeByteaArray
		}
		if t == "BYTEA" {
			hasBytea = true
		}
		if t == ctasTypeMixed {
			hasMixed = true
			continue
		}
		if unified == "" {
			unified = t
			continue
		}
		if unified != t {
			hasMixed = true
		}
	}
	if hasMixed {
		if hasBytea {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	}
	return unified
}

func normCastScalarToCTASName(norm string) string {
	if strings.HasSuffix(norm, "[]") {
		return "JSON"
	}
	switch {
	case norm == "INT2" || norm == "INT4" || norm == "INT64" || norm == "OID":
		return "BIGINT"
	case norm == "FLOAT4" || norm == "FLOAT64" || strings.HasPrefix(norm, "NUMERIC("):
		return "DOUBLE"
	case norm == "BOOL":
		return "BOOL"
	case norm == "BYTEA":
		return "BYTEA"
	default:
		return "TEXT"
	}
}

func sqlTypeKindToCTASName(k SQLTypeKind) string {
	switch k {
	case SQLTypeInt2, SQLTypeInt4, SQLTypeInt8, SQLTypeOID:
		return "BIGINT"
	case SQLTypeUint64:
		return "UINT64"
	case SQLTypeFloat4, SQLTypeFloat8, SQLTypeNumeric:
		return "DOUBLE"
	case SQLTypeBool:
		return "BOOL"
	case SQLTypeBytea:
		return "BYTEA"
	case SQLTypeText, SQLTypeVarchar, SQLTypeBPChar, SQLTypeName,
		SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestamptz, SQLTypeUUID:
		return "TEXT"
	default:
		return ""
	}
}

func inferCTASSubscriptType(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sub *SubscriptExpr,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) string {
	var indices []Expr
	var cur Expr = sub
	for {
		s, ok := cur.(*SubscriptExpr)
		if !ok {
			break
		}
		indices = append(indices, s.Index)
		cur = s.Target
	}
	for i := len(indices) - 1; i >= 0; i-- {
		idx, ok := evalCTASConstInt(indices[i], params)
		if !ok || idx < 1 {
			return inferCTASArrayElemTypeAtDepth(ctx, mgr, cur, i+1, sourceTypes, params, cteSchemas, seenViews, errOut)
		}
		switch arr := cur.(type) {
		case *ArrayExpr:
			if idx <= int64(len(arr.Elements)) {
				if _, isNested := arr.Elements[idx-1].(*ArrayExpr); isNested {
					cur = arr.Elements[idx-1]
					continue
				}
				if i == 0 {
					scope := ExprTypeScope{
						LookupIdent: func(id *IdentExpr) (SQLType, bool) {
							if t, ok := sourceTypes[id.Path()]; ok && t != "" {
								return ResolveCastTarget(t)
							}
							if len(id.Parts) > 0 {
								if t, ok := sourceTypes[id.Parts[len(id.Parts)-1]]; ok && t != "" {
									return ResolveCastTarget(t)
								}
							}
							return SQLType{}, false
						},
					}
					if arrType := inferArrayBranchType(arr, scope, params); arrType.Kind == SQLTypeArray && arrType.ElemKind != SQLTypeUnknown && arrType.ElemKind != SQLTypeNull {
						if ctas := sqlTypeKindToCTASName(arrType.ElemKind); ctas != "" {
							return ctas
						}
					}
				}
				cur = arr.Elements[idx-1]
				continue
			}
		case *FuncExpr:
			if arr.Name == "MAKE_ARRAY" && idx <= int64(len(arr.Args)) {
				cur = arr.Args[idx-1]
				continue
			}
		case *LiteralExpr:
			if arr.Val.Kind == query.KindArray && idx <= int64(len(arr.Val.Elems)) {
				cur = &LiteralExpr{Val: arr.Val.Elems[idx-1]}
				continue
			}
		}
		return inferCTASArrayElemTypeAtDepth(ctx, mgr, cur, i+1, sourceTypes, params, cteSchemas, seenViews, errOut)
	}
	return inferCTASExprType(ctx, mgr, cur, sourceTypes, params, cteSchemas, seenViews, errOut)
}

func inferCTASArrayElemTypeAtDepth(
	ctx context.Context,
	mgr *collections.CollectionManager,
	target Expr,
	depth int,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) string {
	if target == nil || depth <= 0 || (errOut != nil && *errOut != nil) {
		return ""
	}
	switch n := target.(type) {
	case *CastExpr:
		norm, err := normalizeCastTargetType(n.TargetType)
		if err != nil {
			return ""
		}
		if !strings.HasSuffix(norm, "[]") {
			return ""
		}
		base := norm
		for strings.HasSuffix(base, "[]") {
			base = strings.TrimSuffix(base, "[]")
		}
		scalarType := normCastScalarToCTASName(base)
		arrayType := "JSON"
		mixedType := ctasTypeMixed
		if scalarType == "BYTEA" {
			arrayType = ctasTypeByteaArray
			mixedType = ctasTypeByteaArray
		}
		// Runtime array casts strip all [] suffixes and preserve the input array's
		// dimensionality, so infer shape from the cast operand rather than suffix count.
		switch inner := n.Expr.(type) {
		case *ArrayExpr:
			_ = inferCTASArrayElemTypeAtDepth(ctx, mgr, inner, depth, sourceTypes, params, cteSchemas, seenViews, errOut)
			hasNested, hasScalar, hasUnknown := ctasArrayShapeAtDepth(ctx, mgr, inner, depth, sourceTypes, params, cteSchemas, seenViews, errOut)
			if hasUnknown || (hasNested && hasScalar) {
				return mixedType
			}
			if hasNested {
				return arrayType
			}
			return scalarType
		case *LiteralExpr:
			if inner.Val.Kind == query.KindArray {
				hasNested, hasScalar, hasUnknown := ctasArrayShapeAtDepth(ctx, mgr, inner, depth, sourceTypes, params, cteSchemas, seenViews, errOut)
				if hasUnknown || (hasNested && hasScalar) {
					return mixedType
				}
				if hasNested {
					return arrayType
				}
				return scalarType
			}
			if inner.Val.Kind == query.KindString {
				hasNested, hasScalar, hasUnknown := ctasPGArrayStringShapeAtDepth(inner.Val.AsString(), depth)
				if hasUnknown || (hasNested && hasScalar) {
					return mixedType
				}
				if hasNested {
					return arrayType
				}
				return scalarType
			}
			return mixedType
		default:
			_ = inferCTASExprType(ctx, mgr, n.Expr, sourceTypes, params, cteSchemas, seenViews, errOut)
			return mixedType
		}
	case *ArrayExpr:
		branchTypes := make([]string, 0, len(n.Elements))
		for _, elem := range n.Elements {
			var t string
			if depth == 1 {
				t = inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
			} else {
				t = inferCTASArrayElemTypeAtDepth(ctx, mgr, elem, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			if t != "" {
				branchTypes = append(branchTypes, t)
			}
		}
		return unifyCTASBranchTypes(branchTypes)
	case *LiteralExpr:
		if n.Val.Kind != query.KindArray {
			return ""
		}
		branchTypes := make([]string, 0, len(n.Val.Elems))
		for _, elem := range n.Val.Elems {
			if elem.IsNullOrMissing() {
				continue
			}
			var t string
			if depth == 1 {
				t = inferCTASExprType(ctx, mgr, &LiteralExpr{Val: elem}, sourceTypes, params, cteSchemas, seenViews, errOut)
			} else {
				t = inferCTASArrayElemTypeAtDepth(ctx, mgr, &LiteralExpr{Val: elem}, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			if t != "" {
				branchTypes = append(branchTypes, t)
			}
		}
		return unifyCTASBranchTypes(branchTypes)
	case *FuncExpr:
		switch n.Name {
		case "ARRAY_SUBSCRIPT":
			if len(n.Args) >= 1 {
				for _, a := range n.Args[1:] {
					_ = inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				}
				return inferCTASArrayElemTypeAtDepth(ctx, mgr, n.Args[0], depth+1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ctasTypeMixed
		case "MAKE_ARRAY":
			branchTypes := make([]string, 0, len(n.Args))
			for _, elem := range n.Args {
				var t string
				if depth == 1 {
					t = inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
				} else {
					t = inferCTASArrayElemTypeAtDepth(ctx, mgr, elem, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
				}
				if t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			return unifyCTASBranchTypes(branchTypes)
		default:
			if targetType := inferCTASExprType(ctx, mgr, target, sourceTypes, params, cteSchemas, seenViews, errOut); targetType == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
			return ctasTypeMixed
		}
	default:
		if targetType := inferCTASExprType(ctx, mgr, target, sourceTypes, params, cteSchemas, seenViews, errOut); targetType == ctasTypeByteaArray {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	}
}

func ctasPGArrayStringShapeAtDepth(s string, targetDepth int) (hasNested, hasScalar, hasUnknown bool) {
	if targetDepth <= 0 {
		return false, false, true
	}
	isSpace := func(b byte) bool {
		return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\v'
	}
	i := 0
	for i < len(s) && isSpace(s[i]) {
		i++
	}
	if i >= len(s) || s[i] != '{' {
		return false, false, true
	}
	curDepth := 0
	seenRoot := false
	for i < len(s) {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
		if i >= len(s) {
			break
		}
		switch s[i] {
		case '{':
			if seenRoot && curDepth == 0 {
				return false, false, true
			}
			if curDepth == targetDepth {
				hasNested = true
			}
			curDepth++
			seenRoot = true
			i++
		case '}':
			if curDepth <= 0 {
				return false, false, true
			}
			curDepth--
			i++
			if curDepth == 0 {
				for i < len(s) && isSpace(s[i]) {
					i++
				}
				if i < len(s) {
					return false, false, true
				}
				return hasNested, hasScalar, false
			}
		case ',':
			if curDepth <= 0 {
				return false, false, true
			}
			i++
		case '"':
			if curDepth <= 0 {
				return false, false, true
			}
			i++
			closed := false
			for i < len(s) {
				if s[i] == '\\' {
					i += 2
					if i > len(s) {
						return false, false, true
					}
					continue
				}
				if s[i] == '"' {
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return false, false, true
			}
			if curDepth == targetDepth {
				hasScalar = true
			}
		default:
			if curDepth <= 0 {
				return false, false, true
			}
			start := i
			hasEscape := false
			for i < len(s) && s[i] != ',' && s[i] != '}' && s[i] != '{' {
				if s[i] == '\\' {
					hasEscape = true
					i += 2
					if i > len(s) {
						return false, false, true
					}
					continue
				}
				i++
			}
			if i < len(s) && s[i] == '{' {
				return false, false, true
			}
			end := i
			for end > start && isSpace(s[end-1]) {
				end--
			}
			if curDepth == targetDepth && end > start {
				tok := s[start:end]
				if hasEscape || !strings.EqualFold(tok, "NULL") {
					hasScalar = true
				}
			}
		}
	}
	if curDepth != 0 || !seenRoot {
		return false, false, true
	}
	return hasNested, hasScalar, false
}

func evalCTASConstInt(expr Expr, params []ParamValue) (int64, bool) {
	switch n := expr.(type) {
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindInt64:
			return n.Val.I64, true
		case query.KindUint64:
			if n.Val.U64 <= math.MaxInt64 {
				return int64(n.Val.U64), true
			}
		}
	case *ParamExpr:
		if n.Index >= 0 && n.Index < len(params) {
			return evalCTASConstInt(&LiteralExpr{Val: params[n.Index].Val}, params)
		}
	case *UnaryExpr:
		if n.Op == query.OpNeg {
			if v, ok := evalCTASConstInt(n.Child, params); ok && v != math.MinInt64 {
				return -v, true
			}
		}
	}
	return 0, false
}

func ctasArrayShapeAtDepth(
	ctx context.Context,
	mgr *collections.CollectionManager,
	expr Expr,
	depth int,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) (hasNestedArray bool, hasScalar bool, hasUnknown bool) {
	if expr == nil || depth <= 0 {
		return false, false, false
	}
	switch n := expr.(type) {
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if depth == 1 {
				switch e := elem.(type) {
				case *ArrayExpr:
					hasNestedArray = true
				case *LiteralExpr:
					if e.Val.Kind == query.KindArray {
						hasNestedArray = true
					} else if !e.Val.IsNullOrMissing() {
						hasScalar = true
					}
				case *CastExpr:
					if norm, err := normalizeCastTargetType(e.TargetType); err == nil && strings.HasSuffix(norm, "[]") {
						hasNestedArray = true
					} else {
						hasScalar = true
					}
				default:
					et := inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
					switch et {
					case "BIGINT", "UBIGINT", "DOUBLE", "BOOL", "TEXT", "BYTEA":
						hasScalar = true
					default:
						hasUnknown = true
					}
				}
			} else {
				hn, hs, hu := ctasArrayShapeAtDepth(ctx, mgr, elem, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
				hasNestedArray = hasNestedArray || hn
				hasScalar = hasScalar || hs
				hasUnknown = hasUnknown || hu
			}
		}
	case *LiteralExpr:
		if n.Val.Kind != query.KindArray {
			return false, false, false
		}
		for _, elem := range n.Val.Elems {
			if elem.IsNullOrMissing() {
				continue
			}
			if depth == 1 {
				if elem.Kind == query.KindArray {
					hasNestedArray = true
				} else {
					hasScalar = true
				}
			} else {
				hn, hs, hu := ctasArrayShapeAtDepth(ctx, mgr, &LiteralExpr{Val: elem}, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
				hasNestedArray = hasNestedArray || hn
				hasScalar = hasScalar || hs
				hasUnknown = hasUnknown || hu
			}
		}
	default:
		hasUnknown = true
	}
	return hasNestedArray, hasScalar, hasUnknown
}

// ExecDropTable executes a parsed DROP TABLE [IF EXISTS] statement against mgr.
func ExecDropTable(ctx context.Context, mgr *collections.CollectionManager, stmt *DropTableStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Name) {
		return fmt.Errorf("treedb/sql: cannot drop reserved collection %q", stmt.Name)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkNoIncomingForeignKeysInTx(mgr, nil, stmt.Name, "drop"); err != nil {
		return err
	}
	dropped, err := mgr.DropCollection(stmt.Name)
	if err != nil {
		return err
	}
	if dropped {
		resetTableSerialSequences(mgr, stmt.Name)
		_ = deleteTableColumnUserTypes(ctx, mgr, stmt.Name)
		_ = deleteTableCompressionProfile(ctx, mgr, stmt.Name)
		cleanupDroppedTablePartitionMeta(ctx, mgr, stmt.Name)
		_ = dropTriggersForTable(ctx, mgr, stmt.Name)
		tempTableOwnerMu.Lock()
		delete(tempTableOwners, makeTableLockKey(mgr, stmt.Name))
		tempTableOwnerMu.Unlock()
	}
	if !dropped && !stmt.IfExists {
		return fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Name)
	}
	return nil
}

// execDropOwnedTempTable drops a temporary table only if the table lock confirms
// it is still owned by the exact creation token recorded when this connection
// created it. If another connection dropped and recreated the table (as either a
// permanent table or another connection's temporary table), it is left untouched.
func execDropOwnedTempTable(ctx context.Context, mgr *collections.CollectionManager, name string, ownerToken uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil || name == "" || ownerToken == 0 {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, name)
	if err != nil {
		return err
	}
	defer unlock()

	key := makeTableLockKey(mgr, name)
	tempTableOwnerMu.Lock()
	curToken, ok := tempTableOwners[key]
	if !ok || curToken != ownerToken {
		tempTableOwnerMu.Unlock()
		return nil
	}
	tempTableOwnerMu.Unlock()

	dropped, err := mgr.DropCollection(name)
	if err != nil {
		return err
	}
	if dropped {
		resetTableSerialSequences(mgr, name)
		_ = deleteTableColumnUserTypes(ctx, mgr, name)
		_ = deleteTableCompressionProfile(ctx, mgr, name)
		cleanupDroppedTablePartitionMeta(ctx, mgr, name)
	}
	tempTableOwnerMu.Lock()
	if tempTableOwners[key] == ownerToken {
		delete(tempTableOwners, key)
	}
	tempTableOwnerMu.Unlock()
	return nil
}

// ExecCreateIndex executes a parsed CREATE [UNIQUE|TEXT|VECTOR] INDEX statement against mgr.
func ExecCreateIndex(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateIndexStmt) error {
	return execCreateIndexWithBarrier(ctx, mgr, stmt, true)
}

func execCreateIndexWithBarrier(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateIndexStmt, acquireBarrier bool) error {
	return execCreateIndexWithBarrierAndCheck(ctx, mgr, stmt, acquireBarrier, true)
}

func resolveIndexFieldForMeta(meta collections.CollectionMeta, rawCol string) string {
	if meta.Options.RowSchema != nil || rawCol == "" {
		return rawCol
	}
	if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, rawCol); ok {
		return mappedPath
	}
	return rawCol
}

func execCreateIndexWithBarrierAndCheck(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateIndexStmt, acquireBarrier, checkConstraintNames bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot create index on reserved collection %q", stmt.Table)
	}
	if acquireBarrier {
		unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
		if err != nil {
			return err
		}
		defer unlockBarrier()
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	meta := col.Meta()
	if checkConstraintNames && stmt.Name != "" {
		if metas, lErr := mgr.ListCollections(); lErr != nil {
			return lErr
		} else if err := checkIndexNameNotConstraint(stmt, metas); err != nil {
			return err
		}
	}
	if stmt, err = withDefaultIndexName(mgr, stmt, meta); err != nil {
		return err
	}

	switch stmt.Kind {
	case IndexKindBTree:
		var (
			valueType  collections.IndexValueType
			hasValType bool
			sparse     bool
			multiKey   bool
			ttlSecs    *int64
		)
		for _, opt := range stmt.Options {
			if opt.IsList {
				return fmt.Errorf("treedb/sql: CREATE INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "value_type":
				switch strings.ToLower(strings.TrimSpace(opt.Value)) {
				case "string":
					valueType = collections.IndexValueString
				case "bool":
					valueType = collections.IndexValueBool
				case "int64":
					valueType = collections.IndexValueInt64
				case "double":
					valueType = collections.IndexValueDouble
				case "bson-ordered-v2", "bson_ordered_v2":
					valueType = collections.IndexValueBSONOrderedV2
				default:
					return fmt.Errorf("treedb/sql: unsupported index value_type %q", opt.Value)
				}
				hasValType = true
			case "sparse":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				sparse = v
			case "multi_key":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				multiKey = v
			case "expire_after_seconds":
				v, err := parseDDLNonNegativeInt64(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				ttlSecs = &v
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE INDEX option %q", opt.Key)
			}
		}

		components := make([]collections.IndexComponent, len(stmt.Columns))
		for i, c := range stmt.Columns {
			dir := collections.IndexDirectionAscending
			if c.Desc {
				dir = collections.IndexDirectionDescending
			}
			components[i] = collections.IndexComponent{
				Field:     resolveIndexFieldForMeta(meta, c.Column),
				Direction: dir,
			}
		}

		if !hasValType {
			valueType = collections.IndexValueBSONOrderedV2
			if len(components) == 1 && components[0].Direction == collections.IndexDirectionAscending && meta.Options.RowSchema != nil {
				for _, rc := range meta.Options.RowSchema.Columns {
					if rc.Name == components[0].Field {
						switch rc.Type {
						case collections.RowColInt64:
							valueType = collections.IndexValueInt64
						case collections.RowColFloat64:
							valueType = collections.IndexValueDouble
						case collections.RowColBool:
							valueType = collections.IndexValueBool
						case collections.RowColString:
							valueType = collections.IndexValueString
						}
						break
					}
				}
			}
		}

		def := collections.IndexDefinition{
			Name:               stmt.Name,
			Field:              components[0].Field,
			ValueType:          valueType,
			Unique:             stmt.Unique,
			MultiKey:           multiKey,
			Sparse:             sparse,
			ExpireAfterSeconds: ttlSecs,
		}
		if valueType == collections.IndexValueBSONOrderedV2 || len(components) > 1 || components[0].Direction == collections.IndexDirectionDescending {
			def.Components = components
		}
		if stmt.Where != nil {
			pf, err := compileSQLPartialIndexFilter(stmt.Where, stmt.Table, meta.Options.RowSchema, nil)
			if err != nil {
				return fmt.Errorf("treedb/sql: CREATE INDEX WHERE predicate: %w", err)
			}
			if pf != nil && meta.Options.RowSchema == nil {
				for i := range pf.Conditions {
					pf.Conditions[i].Field = resolveIndexFieldForMeta(meta, pf.Conditions[i].Field)
				}
			}
			def.PartialFilter = pf
		}
		if stmt.IfNotExists && metaHasIndexName(meta, stmt.Name) {
			return nil
		}
		if _, err := col.CreateIndex(def); err != nil {
			return mapDuplicateIndexError(def.Name, err)
		}
		return nil

	case IndexKindText:
		if stmt.Where != nil {
			return fmt.Errorf("%w: WHERE partial index predicate is only supported on B-tree indexes", ErrUnsupportedSQL)
		}
		if stmt.Unique {
			return fmt.Errorf("%w: TEXT index cannot be UNIQUE", ErrSyntax)
		}
		fields := make([]collections.TextIndexField, len(stmt.Columns))
		for i, c := range stmt.Columns {
			if c.Desc {
				return fmt.Errorf("%w: TEXT index column %q cannot specify DESC", ErrSyntax, c.Column)
			}
			fields[i] = collections.TextIndexField{Field: resolveIndexFieldForMeta(meta, c.Column), Weight: 1.0}
		}
		def := collections.TextIndexDefinition{
			Name:   stmt.Name,
			Fields: fields,
		}
		for _, opt := range stmt.Options {
			if opt.IsList {
				return fmt.Errorf("treedb/sql: CREATE TEXT INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "analyzer":
				def.Analyzer = collections.TextAnalyzer(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "store_positions":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.StorePositions = v
			case "store_offsets":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.StoreOffsets = v
			case "max_token_bytes":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				if def.AnalyzerOptions == nil {
					def.AnalyzerOptions = &collections.TextAnalyzerOptions{}
				}
				def.AnalyzerOptions.MaxTokenBytes = n
			case "version":
				def.Version = collections.TextIndexVersion(strings.ToLower(strings.TrimSpace(opt.Value)))
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE TEXT INDEX option %q", opt.Key)
			}
		}
		if stmt.IfNotExists && metaHasIndexName(meta, stmt.Name) {
			return nil
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			return mapDuplicateIndexError(def.Name, err)
		}
		return nil

	case IndexKindVector:
		if stmt.Where != nil {
			return fmt.Errorf("%w: WHERE partial index predicate is only supported on B-tree indexes", ErrUnsupportedSQL)
		}
		if stmt.Unique {
			return fmt.Errorf("%w: VECTOR index cannot be UNIQUE", ErrSyntax)
		}
		if len(stmt.Columns) != 1 {
			return fmt.Errorf("%w: VECTOR index requires exactly one column, got %d", ErrSyntax, len(stmt.Columns))
		}
		if stmt.Columns[0].Desc {
			return fmt.Errorf("%w: VECTOR index column %q cannot specify DESC", ErrSyntax, stmt.Columns[0].Column)
		}
		def := collections.VectorIndexDefinition{
			Name:   stmt.Name,
			Field:  resolveIndexFieldForMeta(meta, stmt.Columns[0].Column),
			Metric: collections.VectorMetricCosine,
		}
		hasDim := false
		for _, opt := range stmt.Options {
			if opt.Key == "quantization" || opt.Key == "quantized" {
				qDefs, err := parseDDLVectorQuantizationOption(opt)
				if err != nil {
					return err
				}
				def.QuantizedIndexes = qDefs
				continue
			}
			if opt.IsList {
				return fmt.Errorf("treedb/sql: CREATE VECTOR INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "dimensions", "dim", "vector_dim":
				if hasDim {
					return fmt.Errorf("treedb/sql: duplicate dimension option %q in CREATE VECTOR INDEX", opt.Key)
				}
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.Dimensions = n
				hasDim = true
			case "metric":
				m, err := parseDDLVectorMetric(opt.Value)
				if err != nil {
					return err
				}
				def.Metric = m
			case "strategy":
				def.Strategy = collections.VectorIndexStrategy(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "m":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.M = n
			case "ef_construction":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.EfConstruction = n
			case "ef_search":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.EfSearch = n
			case "online_delta_max_vectors":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.OnlineDeltaMaxVectors = n
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE VECTOR INDEX option %q", opt.Key)
			}
		}
		if len(def.QuantizedIndexes) > 0 && def.Strategy == "" {
			def.Strategy = collections.VectorIndexStrategyColumnGraph
		}
		if def.Dimensions <= 0 {
			if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil {
				for _, f := range layout.Fields {
					if (f.Name == def.Field || f.Path == def.Field) && f.VectorDims > 0 {
						def.Dimensions = f.VectorDims
						break
					}
				}
			}
			if def.Dimensions <= 0 && meta.Options.ColumnSidecars != nil {
				for _, c := range meta.Options.ColumnSidecars.Columns {
					if (c.Name == def.Field || c.Path == def.Field) && c.VectorDims > 0 {
						def.Dimensions = c.VectorDims
						break
					}
				}
			}
		}
		if len(def.QuantizedIndexes) > 0 && def.Strategy == "" {
			def.Strategy = collections.VectorIndexStrategyColumnGraph
		}
		if def.Dimensions <= 0 {
			return fmt.Errorf("treedb/sql: CREATE VECTOR INDEX %q requires WITH (dimensions = N)", stmt.Name)
		}
		if stmt.IfNotExists && metaHasIndexName(meta, stmt.Name) {
			return nil
		}
		if _, err := col.CreateVectorIndex(def); err != nil {
			return mapDuplicateIndexError(def.Name, err)
		}
		return nil

	default:
		return fmt.Errorf("%w: unsupported index kind", ErrUnsupportedSQL)
	}
}

// metaHasIndexName reports whether name is already used by any B-tree, text,
// vector, or synthesized primary-key index on meta (collections share a single
// index-name namespace).
func metaHasIndexName(meta collections.CollectionMeta, name string) bool {
	if pkName, ok := metaPrimaryKeyRelationName(meta); ok && pkName == name {
		return true
	}
	for _, existing := range meta.Indexes {
		if existing.Name == name {
			return true
		}
	}
	for _, existing := range meta.TextIndexes {
		if existing.Name == name {
			return true
		}
	}
	for _, existing := range meta.VectorIndexes {
		if existing.Name == name {
			return true
		}
	}
	return false
}

// mapDuplicateIndexError maps collections duplicate-index-name errors to
// PostgreSQL SQLSTATE 42P07 while leaving unique-value violations (23505) and
// unrelated errors untouched.
func mapDuplicateIndexError(indexName string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, collections.ErrUniqueIndexConflict) ||
		errors.Is(err, collections.ErrDocumentExists) ||
		errors.Is(err, collections.ErrDuplicateDocumentID) {
		return err
	}
	if strings.Contains(err.Error(), fmt.Sprintf("collections: duplicate index %q", indexName)) {
		return schemaErr("42P07", "relation %q already exists", indexName)
	}
	return err
}

// ListTables returns sorted metadata for all collections in mgr for SHOW TABLES.
func ListTables(ctx context.Context, mgr *collections.CollectionManager) ([]TableInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mgr == nil {
		return nil, errors.New("treedb/sql: nil CollectionManager")
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	slices.SortFunc(metas, func(a, b collections.CollectionMeta) int {
		return strings.Compare(a.Name, b.Name)
	})

	out := make([]TableInfo, 0, len(metas))
	for _, meta := range metas {
		if isReservedInternalCollection(meta.Name) || strings.HasPrefix(meta.Name, "__treedb_sql_alter_") {
			continue
		}
		var summary collections.StorageLayoutSummary
		if col, openErr := mgr.OpenCollection(meta.Name); openErr == nil {
			summary = col.StorageLayoutSummary()
		} else {
			summary = fallbackStorageLayoutSummary(meta)
		}
		out = append(out, TableInfo{
			Name:              meta.Name,
			Engine:            collections.InferCollectionEngine(meta),
			PrimaryLayout:     summary.PrimaryLayout,
			DocumentFormat:    summary.DocumentFormat,
			HasColumnSidecars: summary.HasColumnSidecars,
			IndexCount:        int64(len(meta.Indexes) + len(meta.TextIndexes) + len(meta.VectorIndexes)),
		})
	}
	return out, nil
}

func fallbackStorageLayoutSummary(meta collections.CollectionMeta) collections.StorageLayoutSummary {
	engine := collections.InferCollectionEngine(meta)
	docFmt := meta.Options.DocumentFormat
	if docFmt == collections.DocumentFormatDefault {
		switch engine {
		case collections.EngineDocument, collections.EngineRow, collections.EngineHybrid:
			if meta.Options.Engine != collections.EngineDefault {
				docFmt = collections.DocumentFormatTemplateV1
			} else {
				docFmt = collections.DocumentFormatJSON
			}
		default:
			docFmt = collections.DocumentFormatJSON
		}
	}
	summary := collections.StorageLayoutSummary{
		Engine:         engine,
		PrimaryLayout:  collections.PrimaryLayoutRow,
		DocumentFormat: docFmt,
	}
	if meta.Options.PrimaryLayout == collections.PrimaryLayoutColumnShredded {
		summary.PrimaryLayout = collections.PrimaryLayoutColumnShredded
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled {
		if layout.RetainedPayload == collections.ColumnRetainedPayloadFull {
			summary.PrimaryLayout = collections.PrimaryLayoutRow
			summary.HasColumnSidecars = true
		} else {
			summary.PrimaryLayout = collections.PrimaryLayoutColumnShredded
		}
	} else if meta.Options.ColumnSidecars != nil {
		summary.PrimaryLayout = collections.PrimaryLayoutRow
		summary.HasColumnSidecars = true
	}
	return summary
}

// ExecDropIndex executes a parsed DROP INDEX [IF EXISTS] idx ON tbl statement.
func ExecDropIndex(ctx context.Context, mgr *collections.CollectionManager, stmt *DropIndexStmt) error {
	if stmt != nil && (stmt.Table == "" || len(stmt.ExtraNames) > 0) {
		return fmt.Errorf("%w: DROP INDEX without ON table_name requires a database/sql connection rather than ExecDropIndex", ErrUnsupportedSQL)
	}
	return execDropIndexWithBarrier(ctx, mgr, stmt, true)
}

func execDropIndexWithBarrier(ctx context.Context, mgr *collections.CollectionManager, stmt *DropIndexStmt, acquireBarrier bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot drop index on reserved collection %q", stmt.Table)
	}
	if acquireBarrier {
		unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
		if err != nil {
			return err
		}
		defer unlockBarrier()
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		if stmt.IfExists && errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	meta := col.Meta()
	for _, idx := range meta.Indexes {
		if idx.Name == stmt.Name {
			if idx.Constraint {
				return &SQLStateError{
					Code:    "2BP01",
					Message: fmt.Sprintf("cannot drop index %q because constraint %q on table %q requires it", idx.Name, idx.Name, stmt.Table),
				}
			}
			_, err := col.DropIndex(stmt.Name)
			return err
		}
	}
	for _, idx := range meta.VectorIndexes {
		if idx.Name == stmt.Name {
			_, err := col.DropVectorIndex(stmt.Name)
			return err
		}
	}
	for _, idx := range meta.TextIndexes {
		if idx.Name == stmt.Name {
			_, err := col.DropTextIndex(stmt.Name)
			return err
		}
	}
	if stmt.IfExists {
		return nil
	}
	return fmt.Errorf("%w: index %q does not exist on table %q", collections.ErrIndexNotFound, stmt.Name, stmt.Table)
}

// ExecTruncateTable executes TRUNCATE [TABLE] tbl by deleting all rows in chunks
// while preserving the collection schema, options, and indexes.
func ExecTruncateTable(ctx context.Context, mgr *collections.CollectionManager, stmt *TruncateTableStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil TRUNCATE TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot truncate reserved collection %q", stmt.Table)
	}
	unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	if err := checkNoIncomingForeignKeysInTx(mgr, nil, stmt.Table, "truncate"); err != nil {
		return err
	}
	const chunkSize = 1024
	var ids [][]byte
	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: TRUNCATE TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
		cp, cErr := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: stmt.Table,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if cErr != nil {
			return cErr
		}
		res, eErr := cp.Execute(ctx)
		if eErr != nil {
			return eErr
		}
		ids = make([][]byte, len(res.Rows))
		for i, r := range res.Rows {
			ids[i] = []byte(r.Values[0].AsString())
		}
	} else {
		_, err = col.ScanDocumentIDsFunc(math.MaxInt, func(id []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			cp := make([]byte, len(id))
			copy(cp, id)
			ids = append(ids, cp)
			return true, nil
		})
		if err != nil {
			return err
		}
	}
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		if policy.Enabled {
			if _, err := col.DeleteBatchContext(ctx, ids[start:end]); err != nil {
				return err
			}
		} else {
			if _, err := col.DeleteBatch(ids[start:end]); err != nil {
				return err
			}
		}
	}
	resetTableSerialSequences(mgr, stmt.Table)
	return nil
}

// ExecAlterTableAddColumn executes ALTER TABLE tbl ADD [COLUMN] col type [NULL | NOT NULL].
func documentDeclaredAndConstrainedColumns(meta collections.CollectionMeta) []string {
	var declared []string
	if meta.Options.DeclaredColumns != nil {
		declared = *meta.Options.DeclaredColumns
	}
	var constrained []collections.DocumentColumnConstraint
	if meta.Options.DocumentConstraints != nil {
		constrained = meta.Options.DocumentConstraints.Columns
	}
	if len(declared) == 0 && len(constrained) == 0 {
		return nil
	}
	out := make([]string, 0, len(declared)+len(constrained))
	seen := make(map[string]struct{}, len(declared)+len(constrained))
	for _, name := range declared {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	for _, col := range constrained {
		if _, ok := seen[col.Name]; ok {
			continue
		}
		seen[col.Name] = struct{}{}
		out = append(out, col.Name)
	}
	return out
}

func documentColumnExistsInMeta(meta collections.CollectionMeta, colName string) bool {
	if meta.Options.DeclaredColumns != nil && slices.Contains(*meta.Options.DeclaredColumns, colName) {
		return true
	}
	if meta.Options.DocumentConstraints != nil {
		for _, col := range meta.Options.DocumentConstraints.Columns {
			if col.Name == colName {
				return true
			}
		}
	}
	return false
}

func ExecAlterTableAddColumn(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTableAddColumnStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if err := rejectAlterOnPartitionedTable(mgr, stmt.Table); err != nil {
		return err
	}
	colDef := stmt.Column
	if colDef.JSONPath != "" {
		return fmt.Errorf("%w: ALTER TABLE ... ADD COLUMN ... PATH is not supported", ErrUnsupportedSQL)
	}
	if colDef.DefaultExpr != "" {
		return fmt.Errorf("%w: ALTER TABLE ... ADD COLUMN ... DEFAULT is not supported", ErrUnsupportedSQL)
	}
	if colDef.Name == "" || colDef.Name == "_doc" || colDef.Name == "_score" {
		return fmt.Errorf("treedb/sql: invalid or reserved column name %q", colDef.Name)
	}
	if strings.ContainsAny(colDef.Name, ".\\\x00") {
		return fmt.Errorf("treedb/sql: column name %q cannot contain '.', '\\', or NUL characters", colDef.Name)
	}

	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	defer unlockBarrier()

	mc, err := mapSQLColumnTypeWithMgr(mgr, colDef)
	if err != nil {
		return err
	}
	if colDef.Name == "_id" && (mc.rowType != collections.RowColString || mc.isJSON || mc.isVector) {
		return fmt.Errorf("treedb/sql: declared column %q must have type TEXT (got %s)", colDef.Name, colDef.TypeName)
	}
	colUT, isUserType, uErr := lookupUserTypeForColumnDef(mgr, colDef)
	if uErr != nil {
		return uErr
	}
	resolvedUTName := ""
	if isUserType {
		resolvedUTName = colUT.Name
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()

	// Ensure reservedTypesCollection exists BEFORE opening the copy snapshot
	// transaction so CommitWithCollectionSwaps can stage the domain/user-type
	// binding atomically in the same transaction.
	if resolvedUTName != "" {
		if _, err := openOrCreateTypesCollection(mgr); err != nil {
			return err
		}
	}

	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}

	// Authorize RLS bypass BEFORE capturing freshness / opening the snapshot
	// transaction so unauthorized callers receive ErrRLSMissingPrincipal /
	// ErrRLSDenied immediately and authorized AllowBypass callers get full MVCC
	// snapshot isolation and atomic publication on RLS-enabled tables.
	if col.RLSEnabled() {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE ADD COLUMN on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
	}

	// Capture BOTH the target freshness token and source metadata from the exact
	// same catalog snapshot BEFORE opening/reading source rows so a concurrent
	// Collection.CreateIndex cannot commit between the metadata read and
	// freshness capture and be silently dropped at publication.
	targetFreshness, meta, err := mgr.CaptureCollectionFreshnessWithMeta(stmt.Table)
	if err != nil {
		return err
	}
	engine := collections.InferCollectionEngine(meta)

	// Open a snapshot transaction BEFORE reading source metadata/rows so the
	// autocommit swap validates freshness against the exact baseline copied and
	// publishes any user-type binding atomically in the same commit.
	snapTx, err := mgr.BeginTransaction()
	if err != nil {
		return err
	}
	defer func() { _ = snapTx.Abort() }()
	if err := snapTx.AuthorizeRLSBypassForCollection(ctx, stmt.Table); err != nil {
		return err
	}
	snapReadTx := snapTx
	if _, gErr := snapTx.Get(stmt.Table, []byte{0}); gErr != nil {
		if errors.Is(gErr, collections.ErrTxnUnsupportedSchema) {
			// Legacy template-v1 collections reject MVCC Get/Scan, but snapTx
			// remains active to publish the swap + reservedTypesCollection
			// atomically while validating targetFreshness under txnCommitMu.
			snapReadTx = nil
		} else {
			return gErr
		}
	}

	// Typed column tables (ENGINE = column/vector) and collections with typed-column
	// sidecars or vector indexes cannot be altered via RowSchema staging/RenameCollection,
	// so fail closed before treating RowSchema == nil as a schemaless no-op.
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return fmt.Errorf("%w: ALTER TABLE ADD COLUMN is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}

	// Document collections without a strict RowSchema still persist declared
	// column order in Options.DeclaredColumns so positional INSERT stays in sync.
	// Explicitly empty ENGINE = row tables (CREATE TABLE t () ENGINE = row)
	// promote to a strict RowSchema when their first column is added.
	rowSchema := meta.Options.RowSchema
	if rowSchema == nil {
		if isExplicitZeroColumnTable(meta) && engine == collections.EngineRow {
			rowSchema = &collections.RowSchema{}
		} else {
			if documentColumnExistsInMeta(meta, colDef.Name) {
				if stmt.IfNotExists {
					return nil
				}
				return fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
			}
			if colDef.Name == "_id" {
				return fmt.Errorf("treedb/sql: declared column \"_id\" is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)")
			}
			if colDef.PrimaryKey {
				return fmt.Errorf("treedb/sql: ALTER TABLE ADD COLUMN ... PRIMARY KEY on column %q is not supported on ENGINE = document", colDef.Name)
			}
			if isUUIDDeclaredType(colDef.TypeName) {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("UUID column %q is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name),
				}
			}
			if colDef.GeneratedExpr != "" {
				return fmt.Errorf("treedb/sql: GENERATED ALWAYS AS (...) STORED column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			existingDeclared := documentDeclaredAndConstrainedColumns(meta)
			hasDomainDefaultExpr := isUserType && colUT.Kind == UserTypeDomain && effectiveDomainDefaultExpr(colUT) != ""
			var existingUserTypes map[string]string
			if meta.Options.DocumentConstraints == nil && (!colDef.Nullable || colDef.AutoIncrement) && len(existingDeclared) > 0 {
				var bErr error
				existingUserTypes, bErr = loadTableColumnBindingsCtx(ctx, mgr, stmt.Table)
				if bErr != nil {
					return bErr
				}
			}
			nextDC, dcErr := appendDocumentConstraintForAlter(meta, existingDeclared, existingUserTypes, colDef, mc, hasDomainDefaultExpr)
			if dcErr != nil {
				return dcErr
			}
			var evalRowDefault func() (query.Value, error)
			if hasDomainDefaultExpr {
				evalRowDefault = func() (query.Value, error) {
					dv, dErr := evalDomainDefaultQueryValueAndValidateContext(ctx, colUT, mgr)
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
			return execAlterDocumentTableAddColumnWithDefaultAndUserType(ctx, mgr, snapTx, snapReadTx, &targetFreshness, col, meta, stmt.Table, colDef, mc, utPtr, resolvedUTName, nextDC, evalRowDefault)
		}
	}

	if engine == collections.EngineRow && mc.isVector && colDef.VectorDims > 0 {
		return fmt.Errorf("%w: fixed-dimension VECTOR(%d) on column %q is not supported by ENGINE = row", ErrUnsupportedSQL, colDef.VectorDims, colDef.Name)
	}
	for _, existing := range rowSchema.Columns {
		if existing.Name == colDef.Name {
			if stmt.IfNotExists {
				return nil
			}
			return fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
		}
		if colDef.Name == "_id" && existing.PrimaryKey && existing.Name != "_id" {
			return fmt.Errorf("treedb/sql: declared column \"_id\" cannot be combined with separate PRIMARY KEY column %q", existing.Name)
		}
	}

	// Check whether table has any existing rows (honoring RLS authorization).
	policy := col.RLSPolicy()
	nonEmpty := false
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE ADD COLUMN on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
		cp, cErr := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: stmt.Table,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
			Limit:          1,
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if cErr != nil {
			return cErr
		}
		res, eErr := cp.Execute(ctx)
		if eErr != nil {
			return eErr
		}
		nonEmpty = len(res.Rows) > 0
	} else {
		_, err = col.ScanDocumentIDsFunc(1, func(_ []byte) (bool, error) {
			nonEmpty = true
			return false, nil
		})
		if err != nil {
			return err
		}
	}
	hasDomainDefaultExpr := colDef.GeneratedExpr == "" && isUserType && colUT.Kind == UserTypeDomain && effectiveDomainDefaultExpr(colUT) != ""
	if !colDef.Nullable && !colDef.AutoIncrement && colDef.GeneratedExpr == "" && nonEmpty && !hasDomainDefaultExpr {
		return fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
	}

	// Build updated CollectionMeta with extended RowSchema.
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
	if nonEmpty && colDef.GeneratedExpr == "" && isUserType && colUT.Kind == UserTypeDomain && !hasDomainDefaultExpr {
		if _, dErr := evalDomainDefaultAndValidateContext(ctx, colUT, newCols[len(oldCols)], mgr); dErr != nil {
			return dErr
		}
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: rowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     slices.Clone(rowSchema.CheckConstraints),
		ForeignKeys:          slices.Clone(rowSchema.ForeignKeys),
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return err
	}
	if err := validateRowSchemaGeneratedCols(stmt.Table, newSchema); err != nil {
		return err
	}

	// If non-empty, read all existing rows before rebuilding the collection metadata.
	var savedIDs [][]byte
	var savedRows [][]collections.RowValue
	if nonEmpty {
		var (
			srcIDs  [][]byte
			srcRows [][]collections.RowValue
		)
		if snapReadTx != nil {
			var extErr error
			srcIDs, srcRows, extErr = extractRowSchemaValuesFromTx(ctx, col, snapReadTx, nil, stmt.Table, meta)
			if extErr != nil {
				return extErr
			}
		} else {
			postProj := make([]query.NamedExpr, 0, len(oldCols)+1)
			postProj = append(postProj, query.NamedExpr{Name: "_id", Expr: query.Field("_id")})
			for _, c := range oldCols {
				postProj = append(postProj, query.NamedExpr{Name: c.Name, Expr: query.Field(c.Name)})
			}
			cp, err := query.Compile(col, mgr, query.QueryPlan{
				CollectionName: stmt.Table,
				PostProject:    postProj,
			}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				return err
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				return err
			}
			srcIDs = make([][]byte, len(res.Rows))
			srcRows = make([][]collections.RowValue, len(res.Rows))
			for rIdx, r := range res.Rows {
				srcIDs[rIdx] = []byte(r.Values[0].AsString())
				oldVals := make([]collections.RowValue, len(oldCols))
				for cIdx, c := range oldCols {
					rv, convErr := queryValueToRowValueForCol(r.Values[cIdx+1], c)
					if convErr != nil {
						return convErr
					}
					oldVals[cIdx] = rv
				}
				srcRows[rIdx] = oldVals
			}
		}
		savedIDs = make([][]byte, len(srcIDs))
		savedRows = make([][]collections.RowValue, len(srcRows))
		var seenCanonicalIDs map[string]struct{}
		if colDef.Name == "_id" && isUUIDDeclaredType(newCols[len(oldCols)].DeclaredType) {
			seenCanonicalIDs = make(map[string]struct{}, len(srcIDs))
		}
		for rIdx, oldRow := range srcRows {
			idStr := string(srcIDs[rIdx])
			savedIDs[rIdx] = []byte(idStr)
			rowVals := make([]collections.RowValue, len(newCols))
			copy(rowVals, oldRow)
			if colDef.Name == "_id" {
				idVal := idStr
				if seenCanonicalIDs != nil {
					norm, ok := query.NormalizeUUID(idVal)
					if !ok {
						return &SQLStateError{
							Code:    sqlStateInvalidTextRepr,
							Message: fmt.Sprintf("invalid input syntax for type uuid: %q", idVal),
						}
					}
					if _, dup := seenCanonicalIDs[norm]; dup {
						return &SQLStateError{
							Code:    "23505",
							Message: fmt.Sprintf("duplicate key value violates unique constraint %q: canonical uuid %q", stmt.Table+"_pkey", norm),
						}
					}
					seenCanonicalIDs[norm] = struct{}{}
					idVal = norm
					savedIDs[rIdx] = []byte(idVal)
				}
				rowVals[len(oldCols)] = collections.RowString(idVal)
			} else if colDef.AutoIncrement {
				rowVals[len(oldCols)] = collections.RowInt64(int64(rIdx + 1))
			} else if colDef.GeneratedExpr != "" {
				gv, gErr := evalGeneratedColForBackfill(stmt.Table, newSchema, len(oldCols), rowVals)
				if gErr != nil {
					return gErr
				}
				if isUserType {
					var vErr error
					gv, vErr = validateGeneratedColUserTypeContext(ctx, colUT, newCols[len(oldCols)], gv)
					if vErr != nil {
						return vErr
					}
				}
				rowVals[len(oldCols)] = gv
			} else if hasDomainDefaultExpr {
				dv, dErr := evalDomainDefaultAndValidateContext(ctx, colUT, newCols[len(oldCols)], mgr)
				if dErr != nil {
					return dErr
				}
				if !colDef.Nullable && dv.IsNull {
					return fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
				}
				rowVals[len(oldCols)] = dv
			} else {
				rowVals[len(oldCols)] = collections.RowNull()
			}
			savedRows[rIdx] = rowVals
		}
	}

	// Stage the new schema in a private staging collection so external
	// collection-catalog callers never observe the partially populated copy
	// and crash recovery reclaims it if publication never completes.
	var (
		tempName  string
		tempCol   *collections.Collection
		tempInc   uint64
		tempLease *collections.PrivateStagingLease
	)
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta := meta
		tempMeta.Name = cand
		tempMeta.Options.RowSchema = newSchema
		if meta.Options.DeclaredColumns != nil {
			extended := append(append([]string(nil), (*meta.Options.DeclaredColumns)...), colDef.Name)
			tempMeta.Options.DeclaredColumns = &extended
		}
		sc, inc, existed, lease, cErr := mgr.CreatePrivateStagingCollection(tempMeta)
		if cErr != nil {
			return cErr
		}
		if !existed {
			tempName = cand
			tempCol = sc
			tempInc = inc
			tempLease = lease
			break
		}
	}
	if tempName == "" || tempCol == nil || tempLease == nil {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for ALTER TABLE %q", stmt.Table)
	}
	published := false
	defer func() {
		if !published && tempLease != nil {
			_, _ = tempLease.Drop()
			tempLease.Release()
		}
	}()

	if policy.Enabled {
		// Apply incarnation-scoped RLS policy to the staging collection BEFORE
		// inserting any rows so another connection cannot read protected tenant
		// data during migration.
		tempLease.BindTemporaryRLSPolicy(policy)
	}
	if len(savedIDs) > 0 {
		const chunkSize = 1024
		for start := 0; start < len(savedIDs); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := start + chunkSize
			if end > len(savedIDs) {
				end = len(savedIDs)
			}
			if _, err := tempCol.InsertRowBatchContext(ctx, savedIDs[start:end], savedRows[start:end]); err != nil {
				return err
			}
		}
	}
	if hook := testBeforeAutocommitAlterPublishHook.Load(); hook != nil && *hook != nil {
		if hErr := (*hook)(tempName); hErr != nil {
			if errors.Is(hErr, errTestSimulateAlterCrash) {
				// Simulate process crash before publication: skip deferred drop
				// and release the in-memory lease so startup reclamation on
				// reopen must discover and reclaim the persisted PrivateStaging copy.
				published = true
				tempLease.Release()
			}
			return hErr
		}
	}
	swapSpec := collections.CollectionSwapSpec{
		Target:                         stmt.Table,
		Replacement:                    tempName,
		ExpectedTargetFreshness:        &targetFreshness,
		ExpectedReplacementIncarnation: tempInc,
		ReplacementLease:               tempLease,
		ClearReplacementRLSIncarnation: tempInc,
	}
	if err := publishAutocommitAlterSwapWithUserType(ctx, mgr, snapTx, stmt.Table, resolvedUTName, &colDef, swapSpec); err != nil {
		return err
	}
	published = true
	if colDef.AutoIncrement {
		initColumnSerialSequence(mgr, stmt.Table, colDef.Name, int64(len(savedIDs)))
	}
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(stmt.Table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	return nil
}

func defaultUserTypeSchemaFromMeta(meta collections.CollectionMeta) *collections.RowSchema {
	if meta.Options.RowSchema != nil {
		return meta.Options.RowSchema
	}
	if meta.Options.DocumentConstraints == nil || len(meta.Options.DocumentConstraints.Columns) == 0 {
		return nil
	}
	cols := make([]collections.RowColumnDef, len(meta.Options.DocumentConstraints.Columns))
	for i, c := range meta.Options.DocumentConstraints.Columns {
		cols[i] = c.ToRowColumnDef()
	}
	return &collections.RowSchema{Columns: cols}
}

func declaredDocumentColumnType(colDef ColumnDef, mc mappedSQLColumnType) string {
	if mc.isVector && colDef.VectorDims > 0 {
		return fmt.Sprintf("VECTOR(%d)", colDef.VectorDims)
	}
	if decl := declaredRowColumnType(colDef.TypeName, colDef.declaredType); decl != "" {
		return decl
	}
	if preserved, ok := formatPreservedShowCreateDeclaredType(colDef.TypeName); ok {
		return preserved
	}
	return ""
}

func canonicalDeclaredDocumentColumnSQLType(colDef ColumnDef, mc mappedSQLColumnType) string {
	if mc.isVector && colDef.VectorDims > 0 {
		return fmt.Sprintf("VECTOR(%d)", colDef.VectorDims)
	}
	if mc.arrayElemType != "" || strings.Contains(colDef.TypeName, "[]") || strings.Contains(colDef.declaredType, "[]") {
		raw := strings.TrimSpace(colDef.declaredType)
		if raw == "" {
			raw = strings.TrimSpace(colDef.TypeName)
		}
		dims := countSQLArrayDims(raw)
		if dims <= 0 {
			dims = 1
		}
		base := raw
		for {
			upper := strings.ToUpper(strings.TrimSpace(base))
			switch {
			case strings.HasSuffix(upper, "[]"):
				base = strings.TrimSpace(base[:len(base)-2])
			case strings.HasSuffix(upper, " ARRAY"):
				base = strings.TrimSpace(base[:len(base)-len(" ARRAY")])
			default:
				goto haveArrayBase
			}
		}
	haveArrayBase:
		if preserved, ok := formatPreservedShowCreateDeclaredType(base); ok {
			return preserved + strings.Repeat("[]", dims)
		}
		if mc.arrayElemType != "" {
			return strings.ToUpper(mc.arrayElemType) + strings.Repeat("[]", dims)
		}
		if base != "" {
			return strings.ToUpper(base) + strings.Repeat("[]", dims)
		}
	}
	rowCol := collections.RowColumnDef{
		Name:             colDef.Name,
		Type:             mc.rowType,
		DeclaredType:     declaredDocumentColumnType(colDef, mc),
		FoldName:         colDef.foldName,
		Nullable:         true,
		AutoIncrement:    colDef.AutoIncrement,
		ArrayElementType: mc.arrayElemType,
	}
	return formatShowCreateRowColumnType(rowCol, nil, true)
}

func lookupDeclaredColumnTypeEntry(declTypes *[]collections.DeclaredColumnType, colName string) (collections.DeclaredColumnType, bool) {
	if declTypes == nil {
		return collections.DeclaredColumnType{}, false
	}
	for _, dt := range *declTypes {
		if dt.Name == colName {
			return dt, true
		}
	}
	return collections.DeclaredColumnType{}, false
}

func lookupDeclaredColumnType(declTypes *[]collections.DeclaredColumnType, colName string) string {
	dt, ok := lookupDeclaredColumnTypeEntry(declTypes, colName)
	if !ok {
		return ""
	}
	return dt.Type
}

func cloneAndSetDeclaredColumnType(existing *[]collections.DeclaredColumnType, colName, sqlType string, foldName ...bool) *[]collections.DeclaredColumnType {
	var src []collections.DeclaredColumnType
	if existing != nil {
		src = *existing
	}
	fold := len(foldName) > 0 && foldName[0]
	if sqlType == "" {
		if len(src) == 0 {
			return nil
		}
		cp := make([]collections.DeclaredColumnType, len(src))
		copy(cp, src)
		return &cp
	}
	cp := make([]collections.DeclaredColumnType, len(src), len(src)+1)
	copy(cp, src)
	for i := range cp {
		if cp[i].Name == colName {
			cp[i].Type = sqlType
			cp[i].FoldName = fold
			return &cp
		}
	}
	cp = append(cp, collections.DeclaredColumnType{Name: colName, Type: sqlType, FoldName: fold})
	return &cp
}

func appendDocumentConstraintForAlter(
	meta collections.CollectionMeta,
	existingDeclared []string,
	existingUserTypes map[string]string,
	colDef ColumnDef,
	mc mappedSQLColumnType,
	hasDomainDefault bool,
) (*collections.DocumentConstraints, error) {
	newCol := collections.DocumentColumnConstraint{
		Name:          colDef.Name,
		Type:          mc.rowType,
		DeclaredType:  declaredDocumentColumnType(colDef, mc),
		FoldName:      colDef.foldName,
		NotNull:       !colDef.Nullable,
		AutoIncrement: colDef.AutoIncrement,
	}
	isArray := mc.arrayElemType != "" || strings.Contains(colDef.TypeName, "[]")
	var nextDC *collections.DocumentConstraints
	if meta.Options.DocumentConstraints != nil {
		cols := make([]collections.DocumentColumnConstraint, len(meta.Options.DocumentConstraints.Columns)+1)
		copy(cols, meta.Options.DocumentConstraints.Columns)
		cols[len(meta.Options.DocumentConstraints.Columns)] = newCol
		nextDC = &collections.DocumentConstraints{
			Columns:              cols,
			OrderedPrimaryKeyIDs: meta.Options.DocumentConstraints.OrderedPrimaryKeyIDs,
		}
	} else if !colDef.Nullable || colDef.AutoIncrement {
		if len(existingDeclared) > 0 {
			if !hasDomainDefault || colDef.AutoIncrement {
				return nil, fmt.Errorf("treedb/sql: cannot add NOT NULL or SERIAL column %q to legacy ENGINE = document table without document_constraints metadata", colDef.Name)
			}
			for _, colName := range existingDeclared {
				declType := lookupDeclaredColumnType(meta.Options.DeclaredColumnTypes, colName)
				ut := ""
				if existingUserTypes != nil {
					ut = existingUserTypes[colName]
				}
				if declType == "" && ut == "" {
					return nil, &SQLStateError{
						Code:    "0A000",
						Message: fmt.Sprintf("cannot promote ENGINE = document table %q to document_constraints: existing column %q has no persisted SQL type metadata", meta.Name, colName),
					}
				}
			}
		}
		nextDC = &collections.DocumentConstraints{
			Columns: []collections.DocumentColumnConstraint{newCol},
		}
	}
	if nextDC != nil {
		if isArray {
			return nil, &SQLStateError{
				Code:    "0A000",
				Message: fmt.Sprintf("array column %q is not supported on ENGINE = document table with document_constraints", colDef.Name),
			}
		}
		if err := collections.ValidateDocumentConstraints(nextDC); err != nil {
			return nil, err
		}
	}
	return nextDC, nil
}

var (
	testBeforeAutocommitAlterPublishHook atomic.Pointer[func(tempName string) error]
	errTestSimulateAlterCrash            = errors.New("test: simulated crash before autocommit alter publication")
)

func execAlterDocumentTableAddColumn(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	_ collections.CollectionMeta,
	table string,
	colName string,
) error {
	targetFreshness, meta, err := mgr.CaptureCollectionFreshnessWithMeta(table)
	if err != nil {
		return err
	}
	snapTx, err := mgr.BeginTransaction()
	if err != nil {
		return err
	}
	defer func() { _ = snapTx.Abort() }()
	if err := snapTx.AuthorizeRLSBypassForCollection(ctx, table); err != nil {
		return err
	}
	snapReadTx := snapTx
	if _, gErr := snapTx.Get(table, []byte{0}); gErr != nil {
		if errors.Is(gErr, collections.ErrTxnUnsupportedSchema) {
			snapReadTx = nil
		} else {
			return gErr
		}
	}
	return execAlterDocumentTableAddColumnWithDefaultAndUserType(ctx, mgr, snapTx, snapReadTx, &targetFreshness, col, meta, table, ColumnDef{Name: colName, Nullable: true}, mappedSQLColumnType{}, nil, "", meta.Options.DocumentConstraints, nil)
}

// extractFirstJSONPathField decodes the unique occurrence along a dot-separated
// path in jsonBytes, rejecting ambiguous duplicate JSON members at any segment
// along the path so validation, SELECT, ordered lookup, RLS full scan, and
// backfill all agree on the exact same value. It returns both the decoded
// query.Value and the exact trimmed raw JSON bytes of the matched value.
func extractFirstJSONPathField(jsonBytes []byte, parts []string) (val query.Value, rawJSON []byte, exists bool, err error) {
	if len(parts) == 0 {
		return query.Value{}, nil, false, nil
	}
	cur := jsonBytes
	for depth, targetKey := range parts {
		dec := json.NewDecoder(bytes.NewReader(cur))
		tok, dErr := dec.Token()
		if dErr != nil {
			return query.Value{}, nil, false, dErr
		}
		if d, ok := tok.(json.Delim); !ok || d != '{' {
			return query.Value{}, nil, false, nil
		}
		var matched json.RawMessage
		matchCount := 0
		for dec.More() {
			keyTok, kErr := dec.Token()
			if kErr != nil {
				return query.Value{}, nil, false, kErr
			}
			k, ok := keyTok.(string)
			if !ok {
				return query.Value{}, nil, false, fmt.Errorf("treedb/sql: expected JSON object key")
			}
			var rawVal json.RawMessage
			if vErr := dec.Decode(&rawVal); vErr != nil {
				return query.Value{}, nil, false, vErr
			}
			if k == targetKey {
				matchCount++
				if matchCount > 1 {
					return query.Value{}, nil, false, fmt.Errorf("treedb/sql: ambiguous duplicate JSON key %q at altered column path", targetKey)
				}
				matched = rawVal
			}
		}
		if matchCount == 0 {
			return query.Value{}, nil, false, nil
		}
		trimmed := bytes.TrimSpace(matched)
		if depth == len(parts)-1 {
			valDec := json.NewDecoder(bytes.NewReader(trimmed))
			valDec.UseNumber()
			var decoded any
			if uErr := valDec.Decode(&decoded); uErr != nil {
				return query.Value{}, nil, false, uErr
			}
			return anyToQueryValue(decoded), trimmed, true, nil
		}
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return query.Value{}, nil, false, nil
		}
		cur = trimmed
	}
	return query.Value{}, nil, false, nil
}

// bsonRawValueToJSONDomainText serializes a BSON RawValue into JSON text for
// JSON/JSONB domain validation without rejecting finite Decimal128 values
// (including nested inside arrays and documents) and preserving string quotes.
func bsonRawValueToJSONDomainText(rv bson.RawValue) (query.Value, error) {
	if rv.Type == 0 || rv.Type == bson.TypeNull || rv.Type == bson.TypeUndefined {
		return query.NullValue(), nil
	}
	var buf bytes.Buffer
	if err := writeBSONRawValueAsJSONDomainText(&buf, rv, 0); err != nil {
		return query.Value{}, err
	}
	return query.StringValue(buf.String()), nil
}

func writeBSONRawValueAsJSONDomainText(buf *bytes.Buffer, rv bson.RawValue, depth int) error {
	if depth > 256 {
		return fmt.Errorf("treedb/sql: BSON JSON domain nesting depth exceeded")
	}
	switch rv.Type {
	case bson.TypeNull, bson.TypeUndefined:
		buf.WriteString("null")
		return nil
	case bson.TypeBoolean:
		b, ok := rv.BooleanOK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON boolean")
		}
		if b {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case bson.TypeInt32:
		n, ok := rv.Int32OK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON int32")
		}
		buf.WriteString(strconv.FormatInt(int64(n), 10))
		return nil
	case bson.TypeInt64:
		n, ok := rv.Int64OK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON int64")
		}
		buf.WriteString(strconv.FormatInt(n, 10))
		return nil
	case bson.TypeDouble:
		f, ok := rv.DoubleOK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON double")
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("treedb/sql: non-finite BSON double cannot be validated as JSON")
		}
		buf.WriteString(strconv.FormatFloat(f, 'g', -1, 64))
		return nil
	case bson.TypeDecimal128:
		d, ok := rv.Decimal128OK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON decimal128")
		}
		if d.IsNaN() || d.IsInf() != 0 {
			return fmt.Errorf("treedb/sql: non-finite BSON decimal128 cannot be validated as JSON")
		}
		buf.WriteString(d.String())
		return nil
	case bson.TypeString:
		s, ok := rv.StringValueOK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON string")
		}
		enc, err := json.Marshal(s)
		if err != nil {
			return err
		}
		buf.Write(enc)
		return nil
	case bson.TypeArray:
		arr, ok := rv.ArrayOK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON array")
		}
		vals, err := arr.Values()
		if err != nil {
			return err
		}
		buf.WriteByte('[')
		for i, el := range vals {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeBSONRawValueAsJSONDomainText(buf, el, depth+1); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case bson.TypeEmbeddedDocument:
		doc, ok := rv.DocumentOK()
		if !ok {
			return fmt.Errorf("treedb/sql: invalid BSON document")
		}
		elems, err := doc.Elements()
		if err != nil {
			return err
		}
		buf.WriteByte('{')
		for i, el := range elems {
			if i > 0 {
				buf.WriteByte(',')
			}
			kBytes, err := json.Marshal(el.Key())
			if err != nil {
				return err
			}
			buf.Write(kBytes)
			buf.WriteByte(':')
			if err := writeBSONRawValueAsJSONDomainText(buf, el.Value(), depth+1); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	default:
		// Fallback for non-JSON BSON types (ObjectID, DateTime, Binary, etc.):
		// wrap in a single-element doc and extract its Extended JSON value.
		wrapped, err := bson.Marshal(bson.D{{Key: "v", Value: rv}})
		if err != nil {
			return err
		}
		ext, err := bson.MarshalExtJSON(bson.Raw(wrapped), true, false)
		if err != nil {
			return err
		}
		_, rawVal, found, err := extractFirstJSONPathField(ext, []string{"v"})
		if err != nil || !found {
			return fmt.Errorf("treedb/sql: failed to convert BSON value to JSON: %v", err)
		}
		buf.Write(rawVal)
		return nil
	}
}

func extractExistingDocFieldForAlter(
	format collections.DocumentFormat,
	mat *collections.StoredDocumentJSONMaterializer,
	rawDoc []byte,
	colName string,
	preserveRawJSON bool,
) (val query.Value, exists bool, envDoc []byte, err error) {
	doc := rawDoc
	docFmt := format
	if format == collections.DocumentFormatTemplateV1 {
		if mat != nil {
			env, envErr := mat.StoredDocumentTemplateV1IngestEnvelope(rawDoc)
			if envErr != nil {
				return query.Value{}, false, nil, envErr
			}
			envDoc = env
			doc = env
		} else if !collections.IsStagedTemplateV1Envelope(rawDoc) {
			docFmt = collections.DocumentFormatJSON
		}
	}
	pathParts := strings.Split(colName, ".")
	if docFmt == collections.DocumentFormatJSON {
		v, rawJSON, found, jErr := extractFirstJSONPathField(doc, pathParts)
		if jErr != nil {
			return query.Value{}, false, envDoc, jErr
		}
		if !found {
			return query.Value{}, false, envDoc, nil
		}
		if preserveRawJSON {
			if bytes.Equal(rawJSON, []byte("null")) {
				return query.NullValue(), true, envDoc, nil
			}
			return query.StringValue(string(rawJSON)), true, envDoc, nil
		}
		return v, true, envDoc, nil
	}
	if docFmt == collections.DocumentFormatBSON && preserveRawJSON {
		rv, lErr := bson.Raw(doc).LookupErr(pathParts...)
		if lErr != nil {
			return query.Value{}, false, envDoc, nil
		}
		jv, jErr := bsonRawValueToJSONDomainText(rv)
		if jErr != nil {
			return query.Value{}, false, envDoc, jErr
		}
		return jv, true, envDoc, nil
	}
	if format == collections.DocumentFormatTemplateV1 && preserveRawJSON {
		if mat != nil || collections.IsStagedTemplateV1Envelope(rawDoc) {
			materialized, mErr := materializeTemplateV1DocJSON(rawDoc, nil, false, mat, nil, nil)
			if mErr != nil {
				return query.Value{}, false, envDoc, mErr
			}
			_, rawJSON, found, jErr := extractFirstJSONPathField(materialized, pathParts)
			if jErr != nil {
				return query.Value{}, false, envDoc, jErr
			}
			if !found {
				return query.Value{}, false, envDoc, nil
			}
			if bytes.Equal(rawJSON, []byte("null")) {
				return query.NullValue(), true, envDoc, nil
			}
			return query.StringValue(string(rawJSON)), true, envDoc, nil
		}
	}
	var out [1]query.Value
	if err := extractDocFieldsWithoutColForTx(docFmt, doc, []string{colName}, nil, out[:]); err != nil {
		return query.Value{}, false, envDoc, err
	}
	if out[0].Kind == query.KindMissing {
		return query.Value{}, false, envDoc, nil
	}
	return out[0], true, envDoc, nil
}

func alterDomainValuesIdentical(a, b query.Value) bool {
	if a.IsNullOrMissing() && b.IsNullOrMissing() {
		return true
	}
	if a.IsNullOrMissing() || b.IsNullOrMissing() {
		return false
	}
	if a.Kind != b.Kind {
		// Compare exact numeric equivalence across Int64/Uint64/Float64 without lossy coercion.
		if (a.Kind == query.KindInt64 || a.Kind == query.KindUint64 || a.Kind == query.KindFloat64) &&
			(b.Kind == query.KindInt64 || b.Kind == query.KindUint64 || b.Kind == query.KindFloat64) {
			return query.ValuesEqualForGroup(a, b, query.NullSemanticsSQL)
		}
		return false
	}
	switch a.Kind {
	case query.KindBool:
		return a.Bool == b.Bool
	case query.KindInt64, query.KindDateTime:
		return a.I64 == b.I64
	case query.KindUint64:
		return a.U64 == b.U64
	case query.KindFloat64:
		return a.F64 == b.F64
	case query.KindString, query.KindBytes, query.KindObjectID:
		return bytes.Equal(a.Bytes, b.Bytes)
	case query.KindArray:
		if len(a.Elems) != len(b.Elems) {
			return false
		}
		for i := range a.Elems {
			if !alterDomainValuesIdentical(a.Elems[i], b.Elems[i]) {
				return false
			}
		}
		return true
	case query.KindObject:
		if len(a.Elems) != len(b.Elems) {
			return false
		}
		for i := range a.Elems {
			if !alterDomainValuesIdentical(a.Elems[i], b.Elems[i]) {
				return false
			}
		}
		return true
	default:
		return query.ValuesEqualForGroup(a, b, query.NullSemanticsSQL)
	}
}

func validateExistingAlterDocFieldValue(
	ctx context.Context,
	colDef ColumnDef,
	mc mappedSQLColumnType,
	colUT *persistedUserType,
	val query.Value,
) (query.Value, bool, error) {
	if err := validateExistingAlterDocFieldValueBase(ctx, colDef, mc, colUT, val); err != nil {
		return query.Value{}, false, err
	}
	if !val.IsNullOrMissing() && colUT != nil && colUT.Kind == UserTypeDomain {
		domainInput := val
		// Existing BYTEA fields in JSON documents are stored as encoded text;
		// decode their storage representation before evaluating domain casts
		// and CHECK constraints so BYTEA domains inspect the decoded bytes.
		if mc.rowType == collections.RowColBytes && val.Kind == query.KindString {
			decoded, dErr := decodeSQLBytesString(colDef.Name, val.AsString())
			if dErr != nil {
				return query.Value{}, false, dErr
			}
			domainInput = query.BytesValue(decoded)
		}
		castVal, err := evalUserTypeCastValueContext(ctx, domainInput, colUT)
		if err != nil {
			return query.Value{}, false, err
		}
		// JSON/JSONB domains validate NOT NULL and CHECK constraints without
		// coercing existing document encodings (preserving exact JSON numbers
		// outside int64/uint64 and exact BSON Decimal128/uint64 values).
		if isJSONDomainUserType(colUT) {
			return query.Value{}, false, nil
		}
		if !alterDomainValuesIdentical(domainInput, castVal) {
			return castVal, true, nil
		}
	}
	return query.Value{}, false, nil
}

func validateExistingAlterDocFieldValueBase(
	ctx context.Context,
	colDef ColumnDef,
	mc mappedSQLColumnType,
	colUT *persistedUserType,
	val query.Value,
) error {
	if val.IsNullOrMissing() {
		if !colDef.Nullable {
			return &SQLStateError{
				Code:    "23502",
				Message: fmt.Sprintf("column %q contains null values", colDef.Name),
			}
		}
		if colUT != nil && colUT.Kind == UserTypeDomain {
			if _, err := evalUserTypeCastValueContext(ctx, query.NullValue(), colUT); err != nil {
				return err
			}
		}
		return nil
	}
	if colUT != nil && colUT.Kind != UserTypeDomain {
		if _, err := evalUserTypeCastValueContext(ctx, val, colUT); err != nil {
			return err
		}
	}
	if mc.rowType != "" {
		declaredType := declaredRowColumnType(colDef.TypeName, colDef.declaredType)
		if colUT != nil && colUT.Kind == UserTypeDomain {
			if colUT.StorageType != "" || colUT.BaseType != "" {
				declaredType = declaredRowColumnType(colUT.StorageType, colUT.BaseType)
			}
		}
		rowCol := collections.RowColumnDef{
			Name:             colDef.Name,
			Type:             mc.rowType,
			DeclaredType:     declaredType,
			FoldName:         colDef.foldName,
			Nullable:         colDef.Nullable,
			AutoIncrement:    colDef.AutoIncrement,
			ArrayElementType: mc.arrayElemType,
		}
		switch rowCol.Type {
		case collections.RowColInt64:
			switch val.Kind {
			case query.KindInt64:
				if err := checkDocIntWidthBounds(rowCol, val.I64); err != nil {
					return err
				}
			case query.KindUint64:
				if val.U64 > math.MaxInt64 {
					return schemaErr("22003", "treedb/sql: column %q int64 overflow", rowCol.Name)
				}
				if err := checkDocIntWidthBounds(rowCol, int64(val.U64)); err != nil {
					return err
				}
			default:
				return fmt.Errorf("treedb/sql: column %q requires %s (got %s)", rowCol.Name, rowCol.DeclaredType, val.Kind)
			}
		case collections.RowColUint64:
			switch val.Kind {
			case query.KindUint64:
			case query.KindInt64:
				if val.I64 < 0 {
					return schemaErr("22003", "ubigint out of range for column %q", rowCol.Name)
				}
			default:
				return fmt.Errorf("treedb/sql: column %q requires uint64 (got %s)", rowCol.Name, val.Kind)
			}
		case collections.RowColFloat64:
			switch val.Kind {
			case query.KindFloat64:
				if math.IsNaN(val.F64) || math.IsInf(val.F64, 0) {
					return fmt.Errorf("treedb/sql: column %q float64 must be finite", rowCol.Name)
				}
			case query.KindInt64, query.KindUint64:
			default:
				return fmt.Errorf("treedb/sql: column %q requires float64 (got %s)", rowCol.Name, val.Kind)
			}
		case collections.RowColBool:
			if val.Kind != query.KindBool {
				return fmt.Errorf("treedb/sql: column %q requires bool (got %s)", rowCol.Name, val.Kind)
			}
		case collections.RowColString:
			if val.Kind != query.KindString {
				return fmt.Errorf("treedb/sql: column %q requires string (got %s)", rowCol.Name, val.Kind)
			}
			if isUUIDDeclaredType(rowCol.DeclaredType) {
				if _, ok := query.NormalizeUUID(val.AsString()); !ok {
					return &SQLStateError{
						Code:    "22P02",
						Message: fmt.Sprintf("invalid input syntax for type uuid: %q", val.AsString()),
					}
				}
			}
		case collections.RowColBytes:
			switch val.Kind {
			case query.KindBytes:
			case query.KindString:
				if _, err := decodeSQLBytesString(rowCol.Name, val.AsString()); err != nil {
					return err
				}
			default:
				return fmt.Errorf("treedb/sql: column %q requires bytes (got %s)", rowCol.Name, val.Kind)
			}
		case collections.RowColJSON:
			if rowCol.ArrayElementType != "" {
				if _, err := evalArrayColRowValue(val, rowCol); err != nil {
					return err
				}
			} else if val.Kind == query.KindBytes {
				trimmed := bytes.TrimSpace(val.Bytes)
				if len(trimmed) == 0 || !json.Valid(trimmed) {
					return fmt.Errorf("treedb/sql: column %q requires valid JSON", rowCol.Name)
				}
			}
		case collections.RowColFloat32Vector:
			if val.Kind != query.KindArray {
				return fmt.Errorf("treedb/sql: column %q requires float32 vector (got %s)", rowCol.Name, val.Kind)
			}
			if _, err := queryValueToRowValue(val, rowCol.Type); err != nil {
				return err
			}
		default:
			rv, err := queryValueToRowValue(val, rowCol.Type)
			if err != nil {
				return err
			}
			if rv.IsNull {
				return fmt.Errorf("treedb/sql: column %q incompatible existing value of kind %s", rowCol.Name, val.Kind)
			}
		}
	}
	return nil
}

// convertJSONNumbersForBSONExact converts decoded json.Number values into exact
// BSON representations that round-trip through both autocommit and transactional
// SQL JSON domain reads (int64, exact uint64 Decimal128, and float64 values
// whose shortest JSON representation matches the original decimal exactly).
// Values that would silently lose precision are rejected explicitly.
func convertJSONNumbersForBSONExact(v any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			c, err := convertJSONNumbersForBSONExact(val)
			if err != nil {
				return nil, err
			}
			x[k] = c
		}
		return x, nil
	case []any:
		for i, elem := range x {
			c, err := convertJSONNumbersForBSONExact(elem)
			if err != nil {
				return nil, err
			}
			x[i] = c
		}
		return x, nil
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i, nil
			}
			if _, err := strconv.ParseUint(s, 10, 64); err == nil {
				d, dErr := bson.ParseDecimal128(s)
				if dErr != nil {
					return nil, fmt.Errorf("integer %q cannot be represented exactly in BSON: %w", s, dErr)
				}
				return d, nil
			}
			return nil, fmt.Errorf("integer %q cannot be represented exactly in BSON without precision loss", s)
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || len(s) > 128 {
			return nil, fmt.Errorf("number %q cannot be represented exactly in BSON without precision loss", s)
		}
		origRat, ok := new(big.Rat).SetString(s)
		if !ok {
			return nil, fmt.Errorf("number %q cannot be represented exactly in BSON without precision loss", s)
		}
		if origRat.IsInt() {
			num := origRat.Num()
			if num.IsInt64() {
				return num.Int64(), nil
			}
			if num.IsUint64() {
				d, dErr := bson.ParseDecimal128(num.String())
				if dErr != nil {
					return nil, fmt.Errorf("number %q cannot be represented exactly in BSON: %w", s, dErr)
				}
				return d, nil
			}
			return nil, fmt.Errorf("number %q cannot be represented exactly in BSON without precision loss", s)
		}
		formatted := strconv.FormatFloat(f, 'g', -1, 64)
		roundRat, ok := new(big.Rat).SetString(formatted)
		if !ok || origRat.Cmp(roundRat) != 0 {
			return nil, fmt.Errorf("number %q cannot be represented exactly in BSON without precision loss", s)
		}
		return f, nil
	default:
		return v, nil
	}
}

// patchAlterDocWithDefaultValue encodes a non-SQL-NULL defaultVal into rawDoc
// for ALTER TABLE ADD COLUMN backfill across JSON, BSON, and template-v1.
func patchAlterDocWithDefaultValue(
	format collections.DocumentFormat,
	mat *collections.StoredDocumentJSONMaterializer,
	colDef ColumnDef,
	mc mappedSQLColumnType,
	colUT *persistedUserType,
	defaultVal query.Value,
	rawDoc []byte,
	envDoc []byte,
) ([]byte, error) {
	colName := colDef.Name
	isDocJSON := (mc.rowType == collections.RowColJSON && mc.arrayElemType == "") || isJSONDomainUserType(colUT)
	nullable := colDef.Nullable && (colUT == nil || !colUT.NotNull)
	switch format {
	case collections.DocumentFormatBSON:
		var goDefault any
		if isDocJSON {
			_, gv, isJSONNull, cErr := convertDocJSONValue(colName, nullable, defaultVal)
			if cErr != nil {
				return nil, cErr
			}
			if !isJSONNull {
				conv, cErr := convertJSONNumbersForBSONExact(sanitizeForBSON(gv))
				if cErr != nil {
					return nil, cErr
				}
				goDefault = conv
			}
		} else {
			conv, cErr := convertJSONNumbersForBSON(sanitizeForBSON(queryValueToGo(defaultVal)))
			if cErr != nil {
				return nil, cErr
			}
			goDefault = conv
		}
		defDocBytes, bErr := bson.Marshal(bson.D{{Key: colName, Value: goDefault}})
		if bErr != nil {
			return nil, bErr
		}
		defElems, bErr := bson.Raw(defDocBytes).Elements()
		if bErr != nil || len(defElems) != 1 {
			if bErr == nil {
				bErr = fmt.Errorf("treedb/sql: failed to encode BSON default for column %q", colName)
			}
			return nil, bErr
		}
		dv := defElems[0].Value()
		defCoreVal := bsoncore.Value{Type: bsoncore.Type(dv.Type), Data: dv.Value}
		raw := bson.Raw(rawDoc)
		if vErr := raw.Validate(); vErr != nil {
			return nil, vErr
		}
		elems, eErr := raw.Elements()
		if eErr != nil {
			return nil, eErr
		}
		idx, out := bsoncore.AppendDocumentStart(make([]byte, 0, len(rawDoc)+len(colName)+len(defCoreVal.Data)+16))
		for _, el := range elems {
			k := el.Key()
			if k == colName {
				continue
			}
			rv := el.Value()
			out = bsoncore.AppendValueElement(out, k, bsoncore.Value{Type: bsoncore.Type(rv.Type), Data: rv.Value})
		}
		out = bsoncore.AppendValueElement(out, colName, defCoreVal)
		return bsoncore.AppendDocumentEnd(out, idx)
	case collections.DocumentFormatTemplateV1:
		var tplPatches []collections.TemplateV1FieldPatch
		if isDocJSON {
			rawJSON, _, isJSONNull, cErr := convertDocJSONValue(colName, nullable, defaultVal)
			if cErr != nil {
				return nil, cErr
			}
			if isJSONNull {
				tplPatches = []collections.TemplateV1FieldPatch{collections.PatchSetNull(colName)}
			} else {
				tplPatches = []collections.TemplateV1FieldPatch{collections.PatchSetRawJSON(colName, rawJSON)}
			}
		} else {
			var pErr error
			tplPatches, pErr = buildTemplateV1PatchesInto(nil, []compiledUpdateOp{{
				Kind: updateOpSet,
				Path: colName,
				Val:  defaultVal,
			}})
			if pErr != nil {
				return nil, pErr
			}
		}
		if mat != nil {
			patched, changed, pErr := mat.PatchTemplateV1DocumentInto(nil, rawDoc, tplPatches)
			if pErr != nil {
				return nil, pErr
			}
			if !changed {
				if len(envDoc) > 0 {
					return envDoc, nil
				}
				return mat.StoredDocumentTemplateV1IngestEnvelope(rawDoc)
			}
			return patched, nil
		}
		patched, _, pErr := collections.PatchStagedTemplateV1Document(rawDoc, tplPatches)
		if pErr != nil {
			return nil, pErr
		}
		return patched, nil
	default:
		var encodedJSONDefault []byte
		if isDocJSON {
			rawJSON, _, _, cErr := convertDocJSONValue(colName, nullable, defaultVal)
			if cErr != nil {
				return nil, cErr
			}
			encodedJSONDefault = rawJSON
		} else {
			var jErr error
			encodedJSONDefault, jErr = marshalJSONValueRaw(queryValueToGo(defaultVal))
			if jErr != nil {
				return nil, jErr
			}
		}
		return patchJSONDocumentSetField(rawDoc, colName, encodedJSONDefault)
	}
}

func execAlterDocumentTableAddColumnWithDefaultAndUserType(
	ctx context.Context,
	mgr *collections.CollectionManager,
	snapTx *collections.Transaction,
	snapReadTx *collections.Transaction,
	targetFreshness *collections.CollectionFreshnessToken,
	col *collections.Collection,
	meta collections.CollectionMeta,
	table string,
	colDef ColumnDef,
	mc mappedSQLColumnType,
	colUT *persistedUserType,
	resolvedUTName string,
	nextDC *collections.DocumentConstraints,
	evalDefault func() (query.Value, error),
) error {
	colName := colDef.Name
	if documentColumnExistsInMeta(meta, colName) {
		return fmt.Errorf("treedb/sql: duplicate column %q in table %q", colName, table)
	}
	existingDeclared := documentDeclaredAndConstrainedColumns(meta)

	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE ADD COLUMN on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, table)
		}
	}

	extended := make([]string, len(existingDeclared)+1)
	copy(extended, existingDeclared)
	extended[len(existingDeclared)] = colName

	var (
		tempName  string
		tempCol   *collections.Collection
		tempInc   uint64
		tempLease *collections.PrivateStagingLease
	)
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta := meta
		tempMeta.Name = cand
		tempMeta.Options.DeclaredColumns = &extended
		if colDef.TypeName != "" || mc.rowType != "" {
			tempMeta.Options.DeclaredColumnTypes = cloneAndSetDeclaredColumnType(meta.Options.DeclaredColumnTypes, colName, canonicalDeclaredDocumentColumnSQLType(colDef, mc), colDef.foldName)
		}
		tempMeta.Options.DocumentConstraints = nextDC
		sc, inc, existed, lease, cErr := mgr.CreatePrivateStagingCollection(tempMeta)
		if cErr != nil {
			return cErr
		}
		if !existed {
			tempName = cand
			tempCol = sc
			tempInc = inc
			tempLease = lease
			break
		}
	}
	if tempName == "" || tempCol == nil || tempLease == nil {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for ALTER TABLE %q", table)
	}
	published := false
	defer func() {
		if !published && tempLease != nil {
			_, _ = tempLease.Drop()
			tempLease.Release()
		}
	}()

	if policy.Enabled {
		tempLease.BindTemporaryRLSPolicy(policy)
	}

	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	var mat *collections.StoredDocumentJSONMaterializer
	if format == collections.DocumentFormatTemplateV1 {
		var mErr error
		mat, mErr = col.NewStoredDocumentJSONMaterializer()
		if mErr != nil {
			return mErr
		}
		defer func() { _ = mat.Close() }()
	}

	// Stream bounded pages from snapReadTx (when available) or the source
	// collection directly into the private staging collection so peak temporary
	// memory stays O(batchSize) rather than O(tableSize). If validation fails on
	// any batch, the deferred cleanup drops the staging collection before swap.
	const alterDocBatchSize = 1024
	needCheckExisting := evalDefault != nil || colUT != nil || !colDef.Nullable || colDef.AutoIncrement || nextDC != nil || mc.rowType != ""
	pageRecs := make([]collections.DocumentRecord, 0, alterDocBatchSize)
	batchIDs := make([][]byte, 0, alterDocBatchSize)
	batchDocs := make([][]byte, 0, alterDocBatchSize)
	var afterID []byte

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pageRecs = pageRecs[:0]
		var (
			truncated bool
			sErr      error
		)
		if snapReadTx != nil {
			truncated, sErr = snapReadTx.ScanAfter(table, afterID, alterDocBatchSize, func(rec collections.DocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				pageRecs = append(pageRecs, rec)
				return true, nil
			})
		} else {
			truncated, sErr = col.ScanDocumentsAfterFuncContext(ctx, afterID, alterDocBatchSize, func(rec collections.DocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				pageRecs = append(pageRecs, rec)
				return true, nil
			})
		}
		if sErr != nil {
			return sErr
		}
		if len(pageRecs) == 0 {
			break
		}
		afterID = append(afterID[:0], pageRecs[len(pageRecs)-1].ID...)

		batchIDs = batchIDs[:0]
		batchDocs = batchDocs[:0]
		for _, src := range pageRecs {
			idBytes := src.ID
			rawDoc := src.Document
			var (
				rowHasDefault bool
				rowDefaultVal query.Value
				existingFound bool
				envDoc        []byte
			)
			if needCheckExisting {
				exVal, exists, env, exErr := extractExistingDocFieldForAlter(format, mat, rawDoc, colName, isJSONDomainUserType(colUT))
				if exErr != nil {
					return exErr
				}
				existingFound = exists
				envDoc = env
				if exists {
					coercedVal, needsWrite, err := validateExistingAlterDocFieldValue(ctx, colDef, mc, colUT, exVal)
					if err != nil {
						return err
					}
					if needsWrite {
						rowHasDefault = true
						rowDefaultVal = coercedVal
						existingFound = false
					}
				} else if evalDefault != nil {
					dv, evalErr := evalDefault()
					if evalErr != nil {
						return evalErr
					}
					if !dv.IsNullOrMissing() {
						rowHasDefault = true
						rowDefaultVal = dv
					}
				} else {
					if colUT != nil && colUT.Kind == UserTypeDomain {
						if _, dErr := evalDomainDefaultQueryValueAndValidateContext(ctx, colUT, mgr); dErr != nil {
							return dErr
						}
					}
					if !colDef.Nullable {
						if colDef.AutoIncrement {
							return fmt.Errorf("treedb/sql: cannot add SERIAL/auto-increment column %q to non-empty ENGINE = document table %q", colDef.Name, table)
						}
						return fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, table)
					}
				}
			}
			if rowHasDefault && !existingFound {
				patched, pErr := patchAlterDocWithDefaultValue(format, mat, colDef, mc, colUT, rowDefaultVal, rawDoc, envDoc)
				if pErr != nil {
					return pErr
				}
				rawDoc = patched
			} else if mat != nil {
				if len(envDoc) > 0 {
					rawDoc = envDoc
				} else {
					var envErr error
					rawDoc, envErr = mat.StoredDocumentTemplateV1IngestEnvelope(rawDoc)
					if envErr != nil {
						return envErr
					}
				}
			}
			batchIDs = append(batchIDs, idBytes)
			batchDocs = append(batchDocs, rawDoc)
		}
		if _, err := tempCol.InsertBatchContext(ctx, batchIDs, batchDocs); err != nil {
			return err
		}
		clear(pageRecs)
		clear(batchIDs)
		clear(batchDocs)
		if !truncated {
			break
		}
	}
	if hook := testBeforeAutocommitAlterPublishHook.Load(); hook != nil && *hook != nil {
		if hErr := (*hook)(tempName); hErr != nil {
			if errors.Is(hErr, errTestSimulateAlterCrash) {
				published = true
				tempLease.Release()
			}
			return hErr
		}
	}
	swapSpec := collections.CollectionSwapSpec{
		Target:                         table,
		Replacement:                    tempName,
		ExpectedTargetFreshness:        targetFreshness,
		ExpectedReplacementIncarnation: tempInc,
		ReplacementLease:               tempLease,
		ClearReplacementRLSIncarnation: tempInc,
	}
	var bindCol *ColumnDef
	if colDef.TypeName != "" {
		bindCol = &colDef
	}
	if err := publishAutocommitAlterSwapWithUserType(ctx, mgr, snapTx, table, resolvedUTName, bindCol, swapSpec); err != nil {
		return err
	}
	published = true
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	return nil
}

// publishAutocommitAlterSwapWithUserType atomically publishes a private-staging
// ALTER TABLE collection swap validated against snapTx (when non-nil) together
// with any domain/user-type column binding resolved under the DDL barrier.
func publishAutocommitAlterSwapWithUserType(
	ctx context.Context,
	mgr *collections.CollectionManager,
	snapTx *collections.Transaction,
	table string,
	resolvedUTName string,
	colDef *ColumnDef,
	swapSpec collections.CollectionSwapSpec,
) error {
	if snapTx == nil {
		return fmt.Errorf("treedb/sql: missing atomic publication transaction for ALTER TABLE %q", table)
	}

	if resolvedUTName == "" {
		// Swap-only atomic commit validating snapTx's target freshness against
		// concurrent writes committed after the copy began.
		if _, swapErr := snapTx.CommitWithCollectionSwaps(ctx, []collections.CollectionSwapSpec{swapSpec}); swapErr != nil {
			if errors.Is(swapErr, collections.ErrRenameCollectionUnsupported) {
				return fmt.Errorf("%w: %v", ErrUnsupportedSQL, swapErr)
			}
			return swapErr
		}
		return nil
	}

	if colDef == nil {
		return fmt.Errorf("treedb/sql: missing column definition for user-defined type %q", resolvedUTName)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	key := []byte("col:" + table)
	rec := persistedTableTypeBindings{
		Table:   table,
		Columns: map[string]string{colDef.Name: resolvedUTName},
	}
	if raw, gErr := snapTx.Get(reservedTypesCollection, key); gErr != nil && !errors.Is(gErr, collections.ErrCollectionNotFound) {
		return gErr
	} else if len(raw) > 0 {
		var existing persistedTableTypeBindings
		if json.Unmarshal(raw, &existing) == nil && existing.Columns != nil {
			existing.Columns[colDef.Name] = resolvedUTName
			rec.Columns = existing.Columns
		}
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	replaced, err := snapTx.Replace(reservedTypesCollection, key, payload)
	if err != nil {
		return err
	}
	if !replaced {
		if _, err := snapTx.Insert(reservedTypesCollection, key, payload); err != nil {
			return err
		}
	}
	swapRes, swapErr := snapTx.CommitWithCollectionSwaps(ctx, []collections.CollectionSwapSpec{swapSpec})
	if swapErr == nil || swapRes.Published || swapRes.Ambiguous || backenddb.CommitPublicationAccepted(swapErr) || errors.Is(swapErr, collections.ErrCommitAmbiguous) {
		invalidateTypesCatalogCache()
	}
	if swapErr != nil {
		if errors.Is(swapErr, collections.ErrRenameCollectionUnsupported) {
			return fmt.Errorf("%w: %v", ErrUnsupportedSQL, swapErr)
		}
		return swapErr
	}
	return nil
}

func queryValueToRowValue(v query.Value, typ collections.RowColumnType) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	switch typ {
	case collections.RowColInt64:
		if v.Kind == query.KindInt64 {
			return collections.RowInt64(v.I64), nil
		}
		if v.Kind == query.KindFloat64 {
			return collections.RowInt64(int64(v.F64)), nil
		}
	case collections.RowColUint64:
		if v.Kind == query.KindUint64 {
			return collections.RowUint64(v.U64), nil
		}
		if v.Kind == query.KindInt64 && v.I64 >= 0 {
			return collections.RowUint64(uint64(v.I64)), nil
		}
	case collections.RowColFloat64:
		if f, ok := v.AsFloat64(); ok {
			return collections.RowFloat64(f), nil
		}
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			return collections.RowBool(v.Bool), nil
		}
	case collections.RowColString:
		return collections.RowString(v.AsString()), nil
	case collections.RowColBytes:
		return collections.RowBytes(append([]byte(nil), v.Bytes...)), nil
	case collections.RowColJSON:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return collections.RowValue{}, err
		}
		return collections.RowJSON(b), nil
	case collections.RowColFloat32Vector:
		if v.Kind == query.KindArray {
			vec := make([]float32, len(v.Elems))
			for i, e := range v.Elems {
				f, ok := e.AsFloat64()
				if !ok {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: invalid vector element in row")
				}
				vec[i] = float32(f)
			}
			return collections.RowFloat32Vector(vec), nil
		}
	}
	return collections.RowNull(), nil
}

type persistedViewRecord struct {
	BoundSource string   `json:"bound_source,omitempty"`
	OID         int64    `json:"oid,omitempty"`
	StarColumns []string `json:"star_columns,omitempty"`
	Name        string   `json:"name"`
	SQL         string   `json:"sql"`
	SearchPath  []string `json:"search_path,omitempty"`
}

func openOrCreateViewsCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedViewsCollection)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name: reservedViewsCollection,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedViewsCollection)
}

func lookupView(ctx context.Context, mgr *collections.CollectionManager, name string) (string, bool, error) {
	sqlText, _, ok, err := lookupViewWithSearchPath(ctx, mgr, name)
	return sqlText, ok, err
}

func lookupViewWithSearchPath(ctx context.Context, mgr *collections.CollectionManager, name string) (string, []string, bool, error) {
	rec, ok, err := loadViewRecord(ctx, mgr, name)
	return rec.SQL, rec.SearchPath, ok, err
}

func loadViewRecord(ctx context.Context, mgr *collections.CollectionManager, name string) (persistedViewRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return persistedViewRecord{}, false, err
	}
	if mgr == nil || name == "" || name == reservedViewsCollection {
		return persistedViewRecord{}, false, nil
	}
	raw, err := readViewRecord(ctx, mgr, name)
	if err != nil {
		return persistedViewRecord{}, false, err
	}
	if len(raw) == 0 {
		return persistedViewRecord{}, false, nil
	}
	var rec persistedViewRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return persistedViewRecord{}, false, fmt.Errorf("treedb/sql: corrupt view metadata for %q: %w", name, err)
	}
	return rec, true, nil
}

// LookupViewSelect looks up a persisted SQL view by name and returns its parsed
// SELECT statement if present.
func LookupViewSelect(ctx context.Context, mgr *collections.CollectionManager, name string) (*SelectStmt, bool, error) {
	return lookupBoundView(ctx, mgr, name, false)
}

// LookupSessionViewSelect describes an already resolved view name using the
// connection's catalog visibility, including views staged by its transaction.
func LookupSessionViewSelect(ctx context.Context, mgr *collections.CollectionManager, conn *stdsql.Conn, name string) (*SelectStmt, bool, error) {
	if conn == nil {
		return LookupViewSelect(ctx, mgr, name)
	}
	var sel *SelectStmt
	var found bool
	err := conn.Raw(func(dc any) error {
		if c, ok := dc.(*sqlConn); ok {
			ctx = &catalogContext{Context: ctx, conn: c}
		}
		var err error
		sel, found, err = LookupViewSelect(ctx, mgr, name)
		return err
	})
	return sel, found, err
}

// The extended executor and its catalog expose an implicit _id for a
// declared table star. Only declared columns belong in pg_get_viewdef.
func lookupBoundView(ctx context.Context, mgr *collections.CollectionManager, name string, definitionOnly bool) (*SelectStmt, bool, error) {
	rec, ok, err := loadViewRecord(ctx, mgr, name)
	viewSQL, viewSearchPath := rec.SQL, rec.SearchPath
	if err != nil || !ok {
		return nil, false, err
	}
	parsed, err := Parse(viewSQL)
	if err != nil {
		return nil, false, err
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok {
		return nil, false, fmt.Errorf("treedb/sql: view %q does not contain a SELECT statement", name)
	}
	if len(viewSearchPath) > 0 || selectUsesPGPopulateRecord(sel) {
		resolved, rerr := resolveSelectWithSearchPath(ctx, mgr, viewSearchPath, sel)
		if rerr != nil {
			return nil, false, rerr
		}
		sel = resolved
	}
	if rec.BoundSource != "" {
		bound := *sel
		bound.From.Name = rec.BoundSource
		sel = &bound
	}
	if err := validateViewStars(sel); err != nil {
		return nil, false, err
	}
	if len(rec.StarColumns) > 0 {
		var items []SelectItem
		for _, it := range sel.Select {
			if !it.Star {
				items = append(items, it)
				continue
			}
			if !definitionOnly && !slices.Contains(rec.StarColumns, "_id") {
				items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{"_id"}}})
			}
			for _, col := range rec.StarColumns {
				items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{col}}})
			}
		}
		// Parsed ASTs are shared across connections and catalogs.
		expanded := *sel
		expanded.Select = items
		sel = &expanded
	}
	return sel, true, nil
}

// ExecCreateView executes CREATE [OR REPLACE] VIEW name AS SELECT ...
func ExecCreateView(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateViewStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE VIEW statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return err
	}
	if isReservedInternalCollection(stmt.Name) {
		return fmt.Errorf("treedb/sql: view name %q is reserved", stmt.Name)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()
	existsTable, err := tableExists(mgr, stmt.Name)
	if err != nil {
		return err
	}
	if existsTable {
		return fmt.Errorf("treedb/sql: cannot create view %q: a table with the same name already exists", stmt.Name)
	}
	if metas, lErr := mgr.ListCollections(); lErr != nil {
		return lErr
	} else {
		viewSchema := relationSchemaQualifier(stmt.Name)
		viewBare := bareTableQualifier(stmt.Name)
		for _, m := range metas {
			if isReservedInternalCollection(m.Name) || relationSchemaQualifier(m.Name) != viewSchema {
				continue
			}
			if pkName, ok := metaPrimaryKeyRelationName(m); ok && pkName == viewBare {
				return schemaErr("42P07", "relation %q already exists", viewBare)
			}
			for _, idx := range m.Indexes {
				if idx.Constraint && idx.Name == viewBare {
					return schemaErr("42P07", "relation %q already exists", viewBare)
				}
			}
		}
	}

	col, err := openOrCreateViewsCollection(mgr)
	if err != nil {
		return err
	}
	existing, err := col.Get([]byte(stmt.Name))
	if err != nil {
		return err
	}
	if len(existing) > 0 && !stmt.OrReplace {
		return fmt.Errorf("treedb/sql: view %q already exists", stmt.Name)
	}
	payload, err := encodeViewRecord(ctx, mgr, stmt, existing)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace([]byte(stmt.Name), payload)
		if err != nil {
			return err
		}
		if matched {
			return nil
		}
	}
	_, err = col.InsertBatch([][]byte{[]byte(stmt.Name)}, [][]byte{payload})
	return err
}

// ExecDropView executes DROP VIEW [IF EXISTS] name.
func ExecDropView(ctx context.Context, mgr *collections.CollectionManager, stmt *DropViewStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP VIEW statement", ErrSyntax)
	}
	col, err := mgr.OpenCollection(reservedViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if stmt.IfExists {
				return nil
			}
			return fmt.Errorf("treedb/sql: view %q does not exist", stmt.Name)
		}
		return err
	}
	deleted, err := col.DeleteDocument([]byte(stmt.Name))
	if err != nil {
		return err
	}
	if !deleted && !stmt.IfExists {
		return fmt.Errorf("treedb/sql: view %q does not exist", stmt.Name)
	}
	return nil
}

func rebuildVectorIndexWithRetry(ctx context.Context, col *collections.Collection, indexName string) error {
	const maxRebuildAttempts = 3
	var rberr error
	for attempt := 0; attempt < maxRebuildAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := col.Flush(); err != nil {
			return err
		}
		_, rberr = col.RebuildVectorIndex(indexName)
		if rberr == nil {
			return nil
		}
		if !strings.Contains(rberr.Error(), "diff=manifest_progress") &&
			!errors.Is(rberr, collections.ErrConcurrentMutation) {
			return rberr
		}
	}
	return rberr
}

// ExecReindex executes REINDEX TABLE name or REINDEX INDEX name ON table.
// It flushes buffered writes/typed columns and rebuilds matching vector indexes
// (reclaiming stale column asset segments after rebuild).
func ExecReindex(ctx context.Context, mgr *collections.CollectionManager, stmt *ReindexStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil REINDEX statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Table); err != nil {
		return err
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: table name %q is reserved", stmt.Table)
	}
	kind := strings.ToUpper(strings.TrimSpace(stmt.Kind))
	if kind != "TABLE" && kind != "INDEX" {
		return fmt.Errorf("%w: unsupported REINDEX kind %q", ErrUnsupportedSQL, stmt.Kind)
	}
	if kind == "INDEX" && strings.TrimSpace(stmt.Name) == "" {
		return fmt.Errorf("%w: REINDEX INDEX requires an index name", ErrSyntax)
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	meta := col.Meta()

	if kind == "TABLE" {
		if err := col.Flush(); err != nil {
			return err
		}
		for _, vi := range meta.VectorIndexes {
			if err := rebuildVectorIndexWithRetry(ctx, col, vi.Name); err != nil {
				return fmt.Errorf("treedb/sql: REINDEX TABLE %q vector index %q: %w", stmt.Table, vi.Name, err)
			}
		}
		if len(meta.VectorIndexes) > 0 {
			_ = col.AdvanceColumnAssetDurableFallback(ctx)
			_, _ = col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{})
		}
		return nil
	}

	// kind == "INDEX"
	for _, vi := range meta.VectorIndexes {
		if vi.Name == stmt.Name {
			if err := rebuildVectorIndexWithRetry(ctx, col, vi.Name); err != nil {
				return fmt.Errorf("treedb/sql: REINDEX INDEX %q ON %q: %w", stmt.Name, stmt.Table, err)
			}
			_ = col.AdvanceColumnAssetDurableFallback(ctx)
			_, _ = col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{})
			return nil
		}
	}
	for _, idx := range meta.Indexes {
		if idx.Name == stmt.Name {
			return col.Flush()
		}
	}
	for _, ti := range meta.TextIndexes {
		if ti.Name == stmt.Name {
			return col.Flush()
		}
	}
	return fmt.Errorf("treedb/sql: index %q does not exist on table %q", stmt.Name, stmt.Table)
}

// alterColPlan tracks, per output column, where its value comes from while
// ALTER TABLE actions are applied in order.
type alterColPlan struct {
	def      collections.RowColumnDef
	src      int  // index into the original columns
	retyped  bool // value must be converted from the original type
	usingIdx int  // index into USING expressions, or -1
}

func alterFindColumn(plan []alterColPlan, name string) int {
	for i, c := range plan {
		if c.def.Name == name {
			return i
		}
	}
	for i, c := range plan {
		if strings.EqualFold(c.def.Name, name) {
			return i
		}
	}
	return -1
}

// ExecAlterTable executes comma-separated ALTER TABLE ... DROP COLUMN and
// ALTER COLUMN actions atomically by rebuilding the table via a staging collection.
func ExecAlterTable(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTableStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || len(stmt.Actions) == 0 {
		return fmt.Errorf("%w: empty ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if isPartitionAlterStmt(stmt) {
		return execAlterTablePartition(ctx, mgr, stmt)
	}
	if isCompressionOptionsOnlyAlter(stmt) {
		return execAlterTableCompressionOptions(ctx, mgr, stmt)
	}
	for _, act := range stmt.Actions {
		if act.Kind == AlterActionSetOptions || act.Kind == AlterActionResetOptions {
			return fmt.Errorf("%w: ALTER TABLE SET/RESET options cannot be combined with structural actions", ErrUnsupportedSQL)
		}
	}
	if err := rejectAlterOnPartitionedTable(mgr, stmt.Table); err != nil {
		return err
	}
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	defer unlockBarrier()
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	targetFreshness, meta, err := mgr.CaptureCollectionFreshnessWithMeta(stmt.Table)
	if err != nil {
		return err
	}
	engine := collections.InferCollectionEngine(meta)
	isDocDropConstraintOnly := meta.Options.RowSchema == nil && engine == collections.EngineDocument && len(stmt.Actions) > 0
	if isDocDropConstraintOnly {
		for _, act := range stmt.Actions {
			if act.Kind != AlterActionDropConstraint {
				isDocDropConstraintOnly = false
				break
			}
		}
	}
	if meta.Options.ColumnSidecars != nil || (!isDocDropConstraintOnly && len(meta.VectorIndexes) > 0) || engine == collections.EngineColumn || engine == collections.EngineVector {
		return fmt.Errorf("%w: ALTER TABLE is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}
	if meta.Options.RowSchema == nil {
		if engine == collections.EngineDocument {
			policy := col.RLSPolicy()
			if policy.Enabled {
				p, ok := collections.PrincipalFromContext(ctx)
				if !ok {
					return collections.ErrRLSMissingPrincipal
				}
				if !p.AllowBypass {
					return fmt.Errorf("%w: ALTER TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
				}
			}
			for _, act := range stmt.Actions {
				if act.Kind != AlterActionDropConstraint {
					return fmt.Errorf("%w: ALTER TABLE DROP/ALTER COLUMN requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
				}
			}
			var noChecks []collections.RowCheckConstraint
			var noFKs []collections.RowForeignKeyConstraint
			dropIdx := map[string]bool{}
			for _, act := range stmt.Actions {
				found := dropConstraintAction(act, &noChecks, &noFKs, meta.Indexes, dropIdx)
				if !found && !act.IfExists {
					return fmt.Errorf("treedb/sql: constraint %q of table %q does not exist", act.ConstraintName, stmt.Table)
				}
			}
			var expectedConstraints []collections.IndexDefinition
			for _, idx := range meta.Indexes {
				if idx.Constraint && dropIdx[idx.Name] {
					expectedConstraints = append(expectedConstraints, idx)
				}
			}
			if len(expectedConstraints) > 0 {
				if _, err := col.DropConstraintIndexes(expectedConstraints); err != nil {
					return err
				}
			}
			return nil
		}
		return fmt.Errorf("%w: ALTER TABLE DROP/ALTER COLUMN requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
	}
	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
	}

	oldCols := meta.Options.RowSchema.Columns
	plan := make([]alterColPlan, len(oldCols))
	for i, c := range oldCols {
		plan[i] = alterColPlan{def: c, src: i, usingIdx: -1}
	}
	newChecks := slices.Clone(meta.Options.RowSchema.CheckConstraints)
	newFKs := slices.Clone(meta.Options.RowSchema.ForeignKeys)
	var addedChecks []collections.RowCheckConstraint
	var addedFKs []collections.RowForeignKeyConstraint
	var usings []Expr
	dropIdx := map[string]bool{}
	var droppedSerial []string
	var droppedUserTypeCols []string
	retypedUserTypes := map[string]string{}
	targetEnumByCol := map[string]*persistedUserType{}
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
					return err
				}
			}
			if err := validateCheckExprAST(stmt.Table, colByName, expr); err != nil {
				return err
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
					return fmt.Errorf("treedb/sql: duplicate constraint name %q on table %q", cname, stmt.Table)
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
			rfk, err := resolveForeignKeyDef(mgr, nil, stmt.Table, selfSchema, colByName, usedNames, *act.ForeignKey)
			if err != nil {
				return err
			}
			newFKs = append(newFKs, rfk)
			addedFKs = append(addedFKs, rfk)
			continue
		case AlterActionDropConstraint:
			found := dropConstraintAction(act, &newChecks, &newFKs, meta.Indexes, dropIdx)
			if !found && !act.IfExists {
				return fmt.Errorf("treedb/sql: constraint %q of table %q does not exist", act.ConstraintName, stmt.Table)
			}
			continue
		}
		i := alterFindColumn(plan, act.Column)
		if i < 0 {
			if act.Kind == AlterActionDropColumn && act.IfExists {
				continue
			}
			return fmt.Errorf("treedb/sql: column %q of table %q does not exist", act.Column, stmt.Table)
		}
		c := &plan[i]
		switch act.Kind {
		case AlterActionDropColumn:
			if c.def.PrimaryKey || c.def.Name == "_id" {
				return fmt.Errorf("%w: cannot drop primary key column %q", ErrUnsupportedSQL, c.def.Name)
			}
			if err := checkAlterDropColumnGeneratedDeps(stmt.Table, plan, c.def.Name); err != nil {
				return err
			}
			if err := checkColumnNotReferencedByIncomingFKInTx(mgr, nil, stmt.Table, c.def.Name); err != nil {
				return err
			}
			if tix := alterTextIndexOnColumn(meta, c.def.Name); tix != "" {
				return fmt.Errorf("%w: cannot drop column %q used by text index %q", ErrUnsupportedSQL, c.def.Name, tix)
			}
			for _, ix := range alterIndexesOnColumn(meta, c.def.Name) {
				if dropIdx[ix] {
					continue
				}
				if !act.Cascade {
					return fmt.Errorf("treedb/sql: cannot drop column %q because index %q depends on it (use CASCADE)", c.def.Name, ix)
				}
				dropIdx[ix] = true
			}
			if c.def.AutoIncrement {
				droppedSerial = append(droppedSerial, c.def.Name)
			}
			droppedUserTypeCols = append(droppedUserTypeCols, c.def.Name)
			delete(retypedUserTypes, c.def.Name)
			delete(targetEnumByCol, c.def.Name)
			plan = append(plan[:i], plan[i+1:]...)
		case AlterActionSetDefault:
			if c.def.GeneratedExpr != "" {
				return errGeneratedAlterDefault(c.def.Name)
			}
			return fmt.Errorf("%w: ALTER COLUMN SET DEFAULT is not supported (column defaults are not persisted)", ErrUnsupportedSQL)
		case AlterActionDropDefault:
			if c.def.GeneratedExpr != "" {
				return errGeneratedAlterDefault(c.def.Name)
			}
			c.def.DefaultExpr = ""
		case AlterActionSetNotNull:
			c.def.Nullable = false
		case AlterActionDropNotNull:
			if c.def.PrimaryKey {
				return fmt.Errorf("treedb/sql: cannot drop NOT NULL on primary key column %q", c.def.Name)
			}
			c.def.Nullable = true
		case AlterActionSetType:
			if err := checkAlterColumnTypeGeneratedDeps(stmt.Table, plan, c.def.Name); err != nil {
				return err
			}
			if c.def.PrimaryKey || c.def.Name == "_id" {
				return fmt.Errorf("%w: cannot change the type of primary key column %q", ErrUnsupportedSQL, c.def.Name)
			}
			if tix := alterTextIndexOnColumn(meta, c.def.Name); tix != "" {
				return fmt.Errorf("%w: cannot change type of column %q used by text index %q", ErrUnsupportedSQL, c.def.Name, tix)
			}
			if c.retyped {
				return fmt.Errorf("%w: column %q type changed more than once in one ALTER TABLE", ErrUnsupportedSQL, c.def.Name)
			}
			for _, ix := range alterIndexesOnColumn(meta, c.def.Name) {
				if !dropIdx[ix] {
					return fmt.Errorf("%w: cannot change type of indexed column %q (drop the index first)", ErrUnsupportedSQL, c.def.Name)
				}
			}
			colDef := ColumnDef{Name: c.def.Name, TypeName: act.TypeName, VectorDims: act.VectorDims}
			mc, mErr := mapSQLColumnTypeWithMgr(mgr, colDef)
			if mErr != nil {
				return mErr
			}
			targetUT, isUserType, uErr := lookupUserTypeForColumnDef(mgr, colDef)
			if uErr != nil {
				return uErr
			}
			if isUserType {
				retypedUserTypes[c.def.Name] = targetUT.Name
				if targetUT.Kind == UserTypeEnum || targetUT.Kind == UserTypeDomain {
					targetEnumByCol[c.def.Name] = targetUT
				} else {
					delete(targetEnumByCol, c.def.Name)
				}
			} else {
				retypedUserTypes[c.def.Name] = ""
				delete(targetEnumByCol, c.def.Name)
			}
			if mc.isVector || c.def.Type == collections.RowColFloat32Vector {
				return fmt.Errorf("%w: ALTER COLUMN TYPE involving vector columns is not supported", ErrUnsupportedSQL)
			}
			if mc.arrayElemType != "" || c.def.ArrayElementType != "" {
				return fmt.Errorf("%w: ALTER COLUMN TYPE involving array columns is not supported", ErrUnsupportedSQL)
			}
			if c.def.AutoIncrement && mc.rowType != collections.RowColInt64 {
				return fmt.Errorf("%w: SERIAL column %q can only change to an integer type", ErrUnsupportedSQL, c.def.Name)
			}
			if act.Using == nil && mc.rowType != c.def.Type && !alterCanImplicitCast(c.def.Type, mc.rowType) {
				return fmt.Errorf("treedb/sql: column %q cannot be cast to type %s automatically; specify USING", c.def.Name, act.TypeName)
			}
			prevDeclared := c.def.DeclaredType
			c.def.DeclaredType = declaredRowColumnType(act.TypeName, act.declaredType)
			c.def.SQLIntegerBits = 0
			typeChangedCols[c.def.Name] = true
			if mc.rowType != c.def.Type || act.Using != nil || isUUIDDeclaredType(prevDeclared) != isUUIDDeclaredType(c.def.DeclaredType) {
				c.retyped = true
				c.def.Type = mc.rowType
				if act.Using != nil {
					c.usingIdx = len(usings)
					usings = append(usings, act.Using)
				}
			}
		}
	}
	for _, c := range plan {
		if c.def.DefaultExpr == "" || !typeChangedCols[c.def.Name] {
			continue
		}
		if err := validateAlterColumnDefault(ctx, c.def, mgr, targetEnumByCol[c.def.Name]); err != nil {
			return err
		}
	}
	origTypes := make(map[string]collections.RowColumnType, len(oldCols))
	for _, c := range oldCols {
		origTypes[c.Name] = c.Type
	}
	for _, u := range usings {
		if err := alterValidateUsing(u, stmt.Table, origTypes); err != nil {
			return err
		}
		if exprNeedsExtended(u) || containsAggregate(u) {
			return fmt.Errorf("%w: ALTER COLUMN TYPE USING supports only scalar expressions over the table's columns", ErrUnsupportedSQL)
		}
	}
	if len(plan) == 0 {
		return fmt.Errorf("treedb/sql: cannot drop all columns of table %q", stmt.Table)
	}

	newCols := make([]collections.RowColumnDef, len(plan))
	newColByName := make(map[string]int, len(plan))
	hasRetyped := false
	for i, c := range plan {
		newCols[i] = c.def
		newColByName[c.def.Name] = i
		if c.retyped {
			hasRetyped = true
		}
	}
	for _, cc := range newChecks {
		expr, err := parseCheckExprCached(cc.Expr)
		if err != nil {
			return err
		}
		if err := validateCheckExprAST(stmt.Table, newColByName, expr); err != nil {
			return err
		}
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     newChecks,
		ForeignKeys:          newFKs,
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return err
	}

	ids, rows, err := alterReadRows(ctx, mgr, col, stmt.Table, oldCols, usings)
	if err != nil {
		return err
	}
	newRows := make([][]collections.RowValue, len(rows))
	changedUUIDCols := map[string]bool{}
	for r, vals := range rows {
		out := make([]collections.RowValue, len(plan))
		for j, c := range plan {
			v := vals[1+c.src]
			var rv collections.RowValue
			var cErr error
			switch {
			case c.usingIdx >= 0:
				rv, cErr = alterStrictRowValue(vals[1+len(oldCols)+c.usingIdx], c.def.Type)
			case c.retyped:
				rv, cErr = alterImplicitCast(v, c.def.Type)
			default:
				rv, cErr = queryValueToRowValueForCol(v, c.def)
			}
			if cErr != nil {
				return fmt.Errorf("treedb/sql: column %q: %w", c.def.Name, cErr)
			}
			if c.def.Type == collections.RowColString && isUUIDDeclaredType(c.def.DeclaredType) {
				if !rv.IsNull {
					norm, ok := query.NormalizeUUID(rv.String)
					if !ok {
						return &SQLStateError{
							Code:    sqlStateInvalidTextRepr,
							Message: fmt.Sprintf("invalid input syntax for type uuid: %q", rv.String),
						}
					}
					rv.String = norm
					if typeChangedCols[c.def.Name] && (v.Kind != query.KindString || v.AsString() != rv.String) {
						changedUUIDCols[c.def.Name] = true
					}
				} else if typeChangedCols[c.def.Name] && !v.IsNullOrMissing() {
					changedUUIDCols[c.def.Name] = true
				}
			}
			if rv.IsNull && !c.def.Nullable {
				return fmt.Errorf("treedb/sql: column %q of table %q contains null values", c.def.Name, stmt.Table)
			}
			if ut, ok := targetEnumByCol[c.def.Name]; ok {
				if ut.Kind == UserTypeDomain {
					var dErr error
					rv, dErr = coerceRowValueForDomainContext(ctx, ut, c.def, rv)
					if dErr != nil {
						return dErr
					}
				} else if err := validateRowValueForEnumContext(ctx, ut, rv); err != nil {
					return err
				}
			}
			out[j] = rv
		}
		newRows[r] = out
	}
	if err := rejectAlterUUIDFKValueChange(mgr, nil, stmt.Table, newFKs, changedUUIDCols); err != nil {
		return err
	}

	checksToValidate := addedChecks
	if hasRetyped {
		checksToValidate = newChecks
	}
	if len(checksToValidate) > 0 {
		checkSchema := &collections.RowSchema{Columns: newCols, CheckConstraints: checksToValidate}
		for _, rv := range newRows {
			if err := validateCheckConstraintsOnRowValuesContext(ctx, stmt.Table, checkSchema, rv); err != nil {
				return err
			}
		}
	}
	if len(addedFKs) > 0 {
		// Validate existing rows against each newly added FOREIGN KEY constraint.
		for _, fk := range addedFKs {
			refCol, rErr := mgr.OpenCollection(fk.RefTable)
			if rErr != nil {
				return fmt.Errorf("treedb/sql: referenced table %q does not exist", fk.RefTable)
			}
			refMeta := refCol.Meta()
			refSchema := docConstraintsAsTempRowSchema(refMeta)
			if refSchema == nil {
				return fmt.Errorf("treedb/sql: referenced table %q does not have a row schema", fk.RefTable)
			}
			// Load referenced tuples.
			var refTuples [][]query.Value
			if fk.RefTable == stmt.Table {
				for _, rv := range newRows {
					refTuples = append(refTuples, rowValuesToQueryTuple(newSchema, rv))
				}
			} else {
				postProj := make([]query.NamedExpr, len(refSchema.Columns))
				for ci, rc := range refSchema.Columns {
					postProj[ci] = query.NamedExpr{Name: rc.Name, Expr: query.Field(rc.Name)}
				}
				cp, cpErr := query.Compile(refCol, mgr, query.QueryPlan{
					CollectionName: fk.RefTable,
					PostProject:    postProj,
				}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
				if cpErr != nil {
					return cpErr
				}
				res, resErr := cp.Execute(ctx)
				if resErr != nil {
					return resErr
				}
				for _, r := range res.Rows {
					refTuples = append(refTuples, r.Values)
				}
			}
			for _, rv := range newRows {
				tuple := rowValuesToQueryTuple(newSchema, rv)
				vals, hasNull := extractColsFromTuple(newSchema, tuple, fk.Columns)
				if hasNull {
					continue
				}
				matched := false
				for _, rt := range refTuples {
					rVals, rNull := extractColsFromTuple(refSchema, rt, fk.RefColumns)
					if !rNull && tuplesMatchOnCols(rVals, vals) {
						matched = true
						break
					}
				}
				if !matched {
					return fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, stmt.Table, fk.RefTable)
				}
			}
		}
	}

	tempMeta := meta
	tempMeta.Options.RowSchema = newSchema
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		declared := make([]string, 0, len(newCols))
		for _, c := range newCols {
			declared = append(declared, c.Name)
		}
		tempMeta.Options.DeclaredColumns = &declared
	}
	tempMeta.Indexes = nil
	for _, ix := range meta.Indexes {
		if !dropIdx[ix.Name] {
			if ix.Constraint && ix.Unique && !ix.Sparse && indexHasNullableColumn(ix, newCols) {
				ix.Sparse = true
			}
			tempMeta.Indexes = append(tempMeta.Indexes, ix)
		}
	}
	if err := alterSwapRowTableWithUserTypes(ctx, mgr, stmt.Table, &targetFreshness, tempMeta, policy, ids, newRows, droppedUserTypeCols, retypedUserTypes, newSchema); err != nil {
		return err
	}
	for _, name := range droppedSerial {
		initColumnSerialSequence(mgr, stmt.Table, name, 0)
	}
	return nil
}

func indexHasNullableColumn(idx collections.IndexDefinition, cols []collections.RowColumnDef) bool {
	nullable := make(map[string]bool, len(cols))
	for _, c := range cols {
		nullable[c.Name] = c.Nullable
	}
	if len(idx.Components) > 0 {
		for _, comp := range idx.Components {
			if nullable[comp.Field] {
				return true
			}
		}
		return false
	}
	return nullable[idx.Field]
}

// alterFieldMatches reports whether an index field is the column or a dotted subpath of it.
func alterFieldMatches(field, name string) bool {
	return field == name || strings.HasPrefix(field, name+".")
}

func alterTextIndexOnColumn(meta collections.CollectionMeta, name string) string {
	for _, tix := range meta.TextIndexes {
		for _, f := range tix.Fields {
			if alterFieldMatches(f.Field, name) {
				return tix.Name
			}
		}
	}
	return ""
}

func alterIndexesOnColumn(meta collections.CollectionMeta, name string) []string {
	var out []string
	for _, ix := range meta.Indexes {
		hit := alterFieldMatches(ix.Field, name)
		for _, comp := range ix.Components {
			hit = hit || alterFieldMatches(comp.Field, name)
		}
		if hit {
			out = append(out, ix.Name)
		}
	}
	return out
}

// alterReadRows returns each row as [_id, original columns..., USING results...].
func alterReadRows(ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection, table string, oldCols []collections.RowColumnDef, usings []Expr) ([][]byte, [][]query.Value, error) {
	var rows [][]query.Value
	if len(usings) == 0 {
		proj := []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}}
		for _, c := range oldCols {
			proj = append(proj, query.NamedExpr{Name: c.Name, Expr: query.Field(c.Name)})
		}
		cp, err := query.Compile(col, mgr, query.QueryPlan{CollectionName: table, PostProject: proj}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			return nil, nil, err
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			return nil, nil, err
		}
		for _, r := range res.Rows {
			rows = append(rows, r.Values)
		}
	} else {
		items := []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}}
		for _, c := range oldCols {
			items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{c.Name}}})
		}
		for _, u := range usings {
			items = append(items, SelectItem{Expr: u})
		}
		sel := &SelectStmt{Select: items, From: TableRef{Name: table}}
		_, got, err := materializeSelectWithCols(ctx, mgr, sel, nil, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			return nil, nil, err
		}
		rows = got
	}
	ids := make([][]byte, len(rows))
	for i, r := range rows {
		ids[i] = []byte(r[0].AsString())
	}
	return ids, rows, nil
}

// alterStrictRowValue converts a USING result to typ without the silent
// coercions of queryValueToRowValue: mismatched kinds and out-of-range values are errors.
func alterStrictRowValue(v query.Value, typ collections.RowColumnType) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	bad := func() (collections.RowValue, error) {
		return collections.RowNull(), fmt.Errorf("USING expression result cannot be converted to %s", typ)
	}
	switch typ {
	case collections.RowColString:
		if v.Kind == query.KindString {
			return collections.RowString(v.AsString()), nil
		}
	case collections.RowColBytes:
		if v.Kind == query.KindBytes {
			return collections.RowBytes(append([]byte(nil), v.Bytes...)), nil
		}
	case collections.RowColJSON:
		if v.Kind == query.KindString || v.Kind == query.KindBytes {
			raw := bytes.TrimSpace([]byte(v.AsString()))
			if v.Kind == query.KindBytes {
				raw = bytes.TrimSpace(v.Bytes)
			}
			if !json.Valid(raw) {
				return collections.RowNull(), errors.New("USING expression result is not valid JSON")
			}
			return collections.RowJSON(append([]byte(nil), raw...)), nil
		}
		return queryValueToRowValue(v, typ)
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return collections.RowInt64(v.I64), nil
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return collections.RowInt64(int64(v.U64)), nil
			}
		case query.KindFloat64:
			if !math.IsNaN(v.F64) && v.F64 >= -9223372036854775808.0 && v.F64 < 9223372036854775808.0 {
				return collections.RowInt64(int64(v.F64)), nil
			}
		}
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return collections.RowUint64(v.U64), nil
		case query.KindInt64:
			if v.I64 >= 0 {
				return collections.RowUint64(uint64(v.I64)), nil
			}
		}
	case collections.RowColFloat64:
		if v.Kind == query.KindFloat64 || v.Kind == query.KindInt64 || v.Kind == query.KindUint64 {
			f, _ := v.AsFloat64()
			return collections.RowFloat64(f), nil
		}
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			return collections.RowBool(v.Bool), nil
		}
	}
	return bad()
}

func rejectAlterUUIDFKValueChange(mgr *collections.CollectionManager, tx *collections.Transaction, table string, localFKs []collections.RowForeignKeyConstraint, changedUUIDCols map[string]bool) error {
	if len(changedUUIDCols) == 0 {
		return nil
	}
	for _, fk := range localFKs {
		for _, cn := range fk.Columns {
			if changedUUIDCols[cn] {
				return &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("cannot alter column %q of table %q to UUID because it participates in foreign key %q and existing values would change", cn, table, fk.Name),
				}
			}
		}
		if fk.RefTable == table {
			for _, cn := range fk.RefColumns {
				if changedUUIDCols[cn] {
					return &SQLStateError{
						Code:    "0A000",
						Message: fmt.Sprintf("cannot alter column %q of table %q to UUID because it is referenced by foreign key %q on table %q and existing values would change", cn, table, fk.Name, table),
					}
				}
			}
		}
	}
	if mgr == nil {
		return nil
	}
	var (
		metas []collections.CollectionMeta
		err   error
	)
	if tx != nil {
		metas, err = listAllVisibleMetasInTx(mgr, tx)
	} else {
		metas, err = mgr.ListCollections()
	}
	if err != nil {
		return err
	}
	for _, meta := range metas {
		if meta.Name == table || meta.Options.RowSchema == nil {
			continue
		}
		for _, fk := range meta.Options.RowSchema.ForeignKeys {
			if fk.RefTable != table {
				continue
			}
			for _, cn := range fk.RefColumns {
				if changedUUIDCols[cn] {
					return &SQLStateError{
						Code:    "0A000",
						Message: fmt.Sprintf("cannot alter column %q of table %q to UUID because it is referenced by foreign key %q on table %q and existing values would change", cn, table, fk.Name, meta.Name),
					}
				}
			}
		}
	}
	return nil
}

func alterIsNumericType(t collections.RowColumnType) bool {
	return t == collections.RowColInt64 || t == collections.RowColUint64 || t == collections.RowColFloat64
}

// alterCanImplicitCast reports whether ALTER COLUMN TYPE may convert from -> to without USING.
func alterCanImplicitCast(from, to collections.RowColumnType) bool {
	if to == collections.RowColString {
		return alterIsNumericType(from) || from == collections.RowColBool
	}
	return alterIsNumericType(from) && alterIsNumericType(to)
}

// alterImplicitCast converts v to type to for casts accepted by alterCanImplicitCast.
func alterImplicitCast(v query.Value, to collections.RowColumnType) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	if to == collections.RowColString {
		switch v.Kind {
		case query.KindString:
			return collections.RowString(v.AsString()), nil
		case query.KindInt64:
			return collections.RowString(strconv.FormatInt(v.I64, 10)), nil
		case query.KindUint64:
			return collections.RowString(strconv.FormatUint(v.U64, 10)), nil
		case query.KindFloat64:
			return collections.RowString(strconv.FormatFloat(v.F64, 'g', -1, 64)), nil
		case query.KindBool:
			return collections.RowString(strconv.FormatBool(v.Bool)), nil
		}
		return collections.RowNull(), fmt.Errorf("unexpected value kind for text cast; specify USING")
	}
	var f float64
	var i int64
	isInt := true
	switch v.Kind {
	case query.KindInt64:
		i, f = v.I64, float64(v.I64)
	case query.KindUint64:
		f = float64(v.U64)
		if v.U64 > math.MaxInt64 {
			isInt = false
		} else {
			i = int64(v.U64)
		}
	case query.KindFloat64:
		f, isInt = v.F64, false
	default:
		return collections.RowNull(), fmt.Errorf("unexpected value kind for numeric cast; specify USING")
	}
	switch to {
	case collections.RowColFloat64:
		return collections.RowFloat64(f), nil
	case collections.RowColInt64:
		if !isInt {
			if math.IsNaN(f) || f < -9.2e18 || f > 9.2e18 {
				return collections.RowNull(), fmt.Errorf("value %v out of range for bigint", f)
			}
			i = int64(math.Round(f))
		}
		return collections.RowInt64(i), nil
	case collections.RowColUint64:
		switch {
		case v.Kind == query.KindUint64:
			return collections.RowUint64(v.U64), nil
		case isInt && i >= 0:
			return collections.RowUint64(uint64(i)), nil
		case !isInt && !math.IsNaN(f) && f >= 0 && f < 1.8e19:
			return collections.RowUint64(uint64(math.Round(f))), nil
		}
		return collections.RowNull(), fmt.Errorf("negative or out-of-range value for unsigned type")
	}
	return collections.RowNull(), fmt.Errorf("cannot be cast to %s automatically; specify USING", to)
}

var testBeforeAutocommitRowAlterCommitHook atomic.Pointer[func(table string) error]

// alterSwapRowTableWithUserTypes stages rows into a private staging collection
// with tempMeta and atomically swaps it over table together with any user-type
// column binding and default-dependency catalog updates in one commit.
func alterSwapRowTableWithUserTypes(
	ctx context.Context,
	mgr *collections.CollectionManager,
	table string,
	targetFreshness *collections.CollectionFreshnessToken,
	tempMeta collections.CollectionMeta,
	policy collections.RLSPolicy,
	ids [][]byte,
	rows [][]collections.RowValue,
	droppedUserTypeCols []string,
	retypedUserTypes map[string]string,
	newSchema *collections.RowSchema,
) error {
	var (
		tempName  string
		tempCol   *collections.Collection
		tempInc   uint64
		tempLease *collections.PrivateStagingLease
	)
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta.Name = cand
		sc, inc, existed, lease, cErr := mgr.CreatePrivateStagingCollection(tempMeta)
		if cErr != nil {
			return cErr
		}
		if !existed {
			tempName = cand
			tempCol = sc
			tempInc = inc
			tempLease = lease
			break
		}
	}
	if tempName == "" || tempCol == nil || tempLease == nil {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for ALTER TABLE %q", table)
	}
	published := false
	defer func() {
		if !published && tempLease != nil {
			_, _ = tempLease.Drop()
			tempLease.Release()
		}
	}()
	if policy.Enabled {
		tempLease.BindTemporaryRLSPolicy(policy)
	}
	const chunkSize = 1024
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+chunkSize, len(ids))
		if _, err := tempCol.InsertRowBatchContext(ctx, ids[start:end], rows[start:end]); err != nil {
			return err
		}
	}

	defaultDeps, err := collectTableDefaultUserTypes(mgr, newSchema)
	if err != nil {
		return err
	}
	hasColBindingChanges := len(droppedUserTypeCols) > 0 || len(retypedUserTypes) > 0
	hasNewColBinding := false
	for _, tn := range retypedUserTypes {
		if tn != "" {
			hasNewColBinding = true
			break
		}
	}
	needTypesCollection := hasNewColBinding || len(defaultDeps) > 0

	var unlockTypes func()
	if hasColBindingChanges || len(defaultDeps) > 0 {
		u, uErr := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
		if uErr != nil {
			return uErr
		}
		unlockTypes = u
		defer unlockTypes()
	}

	typesExists := false
	if _, oErr := mgr.OpenCollection(reservedTypesCollection); oErr == nil {
		typesExists = true
	} else if !errors.Is(oErr, collections.ErrCollectionNotFound) {
		return oErr
	}
	if !typesExists && needTypesCollection {
		if _, cErr := openOrCreateTypesCollection(mgr); cErr != nil {
			return cErr
		}
		typesExists = true
	}

	swapTx, err := mgr.BeginTransaction()
	if err != nil {
		return err
	}
	defer func() { _ = swapTx.Abort() }()

	typesMutated := false
	if typesExists && hasColBindingChanges {
		id := []byte("col:" + table)
		raw, gErr := swapTx.Get(reservedTypesCollection, id)
		if gErr != nil && !errors.Is(gErr, collections.ErrCollectionNotFound) {
			return gErr
		}
		b := persistedTableTypeBindings{Table: table, Columns: make(map[string]string)}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &b); err != nil {
				return fmt.Errorf("treedb/sql: decode column type bindings for %q: %w", table, err)
			}
			if b.Columns == nil {
				b.Columns = make(map[string]string)
			}
		}
		for _, colName := range droppedUserTypeCols {
			delete(b.Columns, colName)
		}
		for colName, typeName := range retypedUserTypes {
			if typeName == "" {
				delete(b.Columns, colName)
			} else {
				b.Columns[colName] = typeName
			}
		}
		if len(b.Columns) == 0 {
			if len(raw) > 0 {
				if _, err := swapTx.Delete(reservedTypesCollection, id); err != nil {
					return err
				}
				typesMutated = true
			}
		} else {
			payload, mErr := json.Marshal(b)
			if mErr != nil {
				return mErr
			}
			replaced, rErr := swapTx.Replace(reservedTypesCollection, id, payload)
			if rErr != nil {
				return rErr
			}
			if !replaced {
				if _, iErr := swapTx.Insert(reservedTypesCollection, id, payload); iErr != nil {
					return iErr
				}
			}
			typesMutated = true
		}
	}
	if typesExists {
		depKey := []byte(typeDefaultDepsPrefix + table)
		if len(defaultDeps) == 0 {
			rawDep, gErr := swapTx.Get(reservedTypesCollection, depKey)
			if gErr != nil && !errors.Is(gErr, collections.ErrCollectionNotFound) {
				return gErr
			}
			if len(rawDep) > 0 {
				if unlockTypes == nil {
					u, uErr := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
					if uErr != nil {
						return uErr
					}
					unlockTypes = u
					defer unlockTypes()
				}
				if _, err := swapTx.Delete(reservedTypesCollection, depKey); err != nil {
					return err
				}
				typesMutated = true
			}
		} else {
			payload, mErr := json.Marshal(persistedTableDefaultTypeDeps{Table: table, Columns: defaultDeps})
			if mErr != nil {
				return mErr
			}
			replaced, rErr := swapTx.Replace(reservedTypesCollection, depKey, payload)
			if rErr != nil {
				return rErr
			}
			if !replaced {
				if _, iErr := swapTx.Insert(reservedTypesCollection, depKey, payload); iErr != nil {
					return iErr
				}
			}
			typesMutated = true
		}
	}

	if hook := testBeforeAutocommitRowAlterCommitHook.Load(); hook != nil && *hook != nil {
		if hErr := (*hook)(table); hErr != nil {
			return hErr
		}
	}

	swapSpec := collections.CollectionSwapSpec{
		Target:                         table,
		Replacement:                    tempName,
		ExpectedTargetFreshness:        targetFreshness,
		ExpectedReplacementIncarnation: tempInc,
		ReplacementLease:               tempLease,
		ClearReplacementRLSIncarnation: tempInc,
	}
	swapRes, swapErr := swapTx.CommitWithCollectionSwaps(ctx, []collections.CollectionSwapSpec{swapSpec})
	if typesMutated && (swapErr == nil || swapRes.Published || swapRes.Ambiguous || backenddb.CommitPublicationAccepted(swapErr) || errors.Is(swapErr, collections.ErrCommitAmbiguous)) {
		invalidateTypesCatalogCache()
	}
	if swapErr != nil {
		if errors.Is(swapErr, collections.ErrRenameCollectionUnsupported) {
			return fmt.Errorf("%w: %v", ErrUnsupportedSQL, swapErr)
		}
		return swapErr
	}
	published = true
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	return nil
}

// alterValidateUsing rejects USING expressions referencing unknown columns
// (the SELECT lowering would otherwise silently evaluate them to NULL).
func alterValidateUsing(e Expr, table string, cols map[string]collections.RowColumnType) error {
	var walk func(Expr) error
	walkAll := func(es ...Expr) error {
		for _, x := range es {
			if err := walk(x); err != nil {
				return err
			}
		}
		return nil
	}
	walk = func(e Expr) error {
		switch n := e.(type) {
		case nil, *LiteralExpr, *ParamExpr:
			return nil
		case *IdentExpr:
			parts := n.Parts
			if len(parts) >= 3 && strings.EqualFold(parts[0], "public") && parts[1] == table {
				parts = parts[2:]
			} else if len(parts) >= 2 && parts[0] == table {
				parts = parts[1:]
			}
			if len(parts) == 0 {
				return fmt.Errorf("treedb/sql: invalid column reference in USING expression")
			}
			if parts[0] == "_id" && len(parts) == 1 {
				return nil
			}
			typ, ok := cols[parts[0]]
			if !ok {
				return fmt.Errorf("treedb/sql: column %q referenced in USING expression does not exist", strings.Join(n.Parts, "."))
			}
			if len(parts) > 1 && typ != collections.RowColJSON {
				return fmt.Errorf("treedb/sql: cannot access subpath of non-JSON column %q in USING expression", parts[0])
			}
			return nil
		case *BinaryExpr:
			return walkAll(n.Left, n.Right)
		case *UnaryExpr:
			return walk(n.Child)
		case *InExpr:
			return walkAll(append([]Expr{n.Child}, n.List...)...)
		case *BetweenExpr:
			return walkAll(n.Child, n.Low, n.High)
		case *LikeExpr:
			return walkAll(n.Child, n.Pattern)
		case *JSONPathExpr:
			return walk(n.Target)
		case *FuncExpr:
			return walkAll(n.Args...)
		case *CastExpr:
			return walk(n.Expr)
		case *ArrayExpr:
			return walkAll(n.Elements...)
		case *SubscriptExpr:
			return walkAll(n.Target, n.Index)
		case *CaseExpr:
			if err := walkAll(n.Operand, n.Else); err != nil {
				return err
			}
			for _, w := range n.Whens {
				if err := walkAll(w.Cond, w.Result); err != nil {
					return err
				}
			}
			return nil
		}
		return fmt.Errorf("%w: ALTER COLUMN TYPE USING supports only scalar expressions over the table's columns", ErrUnsupportedSQL)
	}
	return walk(e)
}

func stageCreateIndexOnMeta(meta collections.CollectionMeta, stmt *CreateIndexStmt) (collections.CollectionMeta, bool, error) {
	if stmt == nil {
		return meta, false, fmt.Errorf("%w: nil CREATE INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return meta, false, fmt.Errorf("treedb/sql: cannot create index on reserved collection %q", stmt.Table)
	}
	switch stmt.Kind {
	case IndexKindBTree:
		var (
			valueType  collections.IndexValueType
			hasValType bool
			sparse     bool
			multiKey   bool
			ttlSecs    *int64
		)
		for _, opt := range stmt.Options {
			if opt.IsList {
				return meta, false, fmt.Errorf("treedb/sql: CREATE INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "value_type":
				switch strings.ToLower(strings.TrimSpace(opt.Value)) {
				case "string":
					valueType = collections.IndexValueString
				case "bool":
					valueType = collections.IndexValueBool
				case "int64":
					valueType = collections.IndexValueInt64
				case "double":
					valueType = collections.IndexValueDouble
				case "bson-ordered-v2", "bson_ordered_v2":
					valueType = collections.IndexValueBSONOrderedV2
				default:
					return meta, false, fmt.Errorf("treedb/sql: unsupported index value_type %q", opt.Value)
				}
				hasValType = true
			case "sparse":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				sparse = v
			case "multi_key":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				multiKey = v
			case "expire_after_seconds":
				v, err := parseDDLNonNegativeInt64(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				ttlSecs = &v
			default:
				return meta, false, fmt.Errorf("treedb/sql: unsupported CREATE INDEX option %q", opt.Key)
			}
		}
		components := make([]collections.IndexComponent, len(stmt.Columns))
		for i, c := range stmt.Columns {
			dir := collections.IndexDirectionAscending
			if c.Desc {
				dir = collections.IndexDirectionDescending
			}
			components[i] = collections.IndexComponent{
				Field:     resolveIndexFieldForMeta(meta, c.Column),
				Direction: dir,
			}
		}
		if !hasValType {
			valueType = collections.IndexValueBSONOrderedV2
			if len(components) == 1 && components[0].Direction == collections.IndexDirectionAscending && meta.Options.RowSchema != nil {
				for _, rc := range meta.Options.RowSchema.Columns {
					if rc.Name == components[0].Field {
						switch rc.Type {
						case collections.RowColInt64:
							valueType = collections.IndexValueInt64
						case collections.RowColFloat64:
							valueType = collections.IndexValueDouble
						case collections.RowColBool:
							valueType = collections.IndexValueBool
						case collections.RowColString:
							valueType = collections.IndexValueString
						}
						break
					}
				}
			}
		}
		def := collections.IndexDefinition{
			Name:               stmt.Name,
			Field:              components[0].Field,
			ValueType:          valueType,
			Unique:             stmt.Unique,
			MultiKey:           multiKey,
			Sparse:             sparse,
			ExpireAfterSeconds: ttlSecs,
		}
		if valueType == collections.IndexValueBSONOrderedV2 || len(components) > 1 || components[0].Direction == collections.IndexDirectionDescending {
			def.Components = components
		}
		if stmt.Where != nil {
			pf, err := compileSQLPartialIndexFilter(stmt.Where, stmt.Table, meta.Options.RowSchema, nil)
			if err != nil {
				return meta, false, fmt.Errorf("treedb/sql: CREATE INDEX WHERE predicate: %w", err)
			}
			if pf != nil && meta.Options.RowSchema == nil {
				for i := range pf.Conditions {
					pf.Conditions[i].Field = resolveIndexFieldForMeta(meta, pf.Conditions[i].Field)
				}
			}
			def.PartialFilter = pf
		}
		if metaHasIndexName(meta, stmt.Name) {
			if stmt.IfNotExists {
				return meta, true, nil
			}
			return meta, false, schemaErr("42P07", "relation %q already exists", stmt.Name)
		}
		meta.Indexes = append(append([]collections.IndexDefinition(nil), meta.Indexes...), def)
		return meta, false, nil

	case IndexKindText:
		if stmt.Unique {
			return meta, false, fmt.Errorf("%w: TEXT index cannot be UNIQUE", ErrSyntax)
		}
		fields := make([]collections.TextIndexField, len(stmt.Columns))
		for i, c := range stmt.Columns {
			if c.Desc {
				return meta, false, fmt.Errorf("%w: TEXT index column %q cannot specify DESC", ErrSyntax, c.Column)
			}
			fields[i] = collections.TextIndexField{Field: resolveIndexFieldForMeta(meta, c.Column), Weight: 1.0}
		}
		def := collections.TextIndexDefinition{
			Name:   stmt.Name,
			Fields: fields,
		}
		for _, opt := range stmt.Options {
			if opt.IsList {
				return meta, false, fmt.Errorf("treedb/sql: CREATE TEXT INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "analyzer":
				def.Analyzer = collections.TextAnalyzer(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "store_positions":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.StorePositions = v
			case "store_offsets":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.StoreOffsets = v
			case "max_token_bytes":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				if def.AnalyzerOptions == nil {
					def.AnalyzerOptions = &collections.TextAnalyzerOptions{}
				}
				def.AnalyzerOptions.MaxTokenBytes = n
			case "version":
				def.Version = collections.TextIndexVersion(strings.ToLower(strings.TrimSpace(opt.Value)))
			default:
				return meta, false, fmt.Errorf("treedb/sql: unsupported CREATE TEXT INDEX option %q", opt.Key)
			}
		}
		if metaHasIndexName(meta, stmt.Name) {
			if stmt.IfNotExists {
				return meta, true, nil
			}
			return meta, false, schemaErr("42P07", "relation %q already exists", stmt.Name)
		}
		meta.TextIndexes = append(append([]collections.TextIndexDefinition(nil), meta.TextIndexes...), def)
		return meta, false, nil

	case IndexKindVector:
		if stmt.Unique {
			return meta, false, fmt.Errorf("%w: VECTOR index cannot be UNIQUE", ErrSyntax)
		}
		if len(stmt.Columns) != 1 {
			return meta, false, fmt.Errorf("%w: VECTOR index requires exactly one column, got %d", ErrSyntax, len(stmt.Columns))
		}
		if stmt.Columns[0].Desc {
			return meta, false, fmt.Errorf("%w: VECTOR index column %q cannot specify DESC", ErrSyntax, stmt.Columns[0].Column)
		}
		def := collections.VectorIndexDefinition{
			Name:   stmt.Name,
			Field:  resolveIndexFieldForMeta(meta, stmt.Columns[0].Column),
			Metric: collections.VectorMetricCosine,
		}
		hasDim := false
		for _, opt := range stmt.Options {
			if opt.Key == "quantization" || opt.Key == "quantized" {
				qDefs, err := parseDDLVectorQuantizationOption(opt)
				if err != nil {
					return meta, false, err
				}
				def.QuantizedIndexes = qDefs
				continue
			}
			if opt.IsList {
				return meta, false, fmt.Errorf("treedb/sql: CREATE VECTOR INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "dimensions", "dim", "vector_dim":
				if hasDim {
					return meta, false, fmt.Errorf("treedb/sql: duplicate dimension option %q in CREATE VECTOR INDEX", opt.Key)
				}
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.Dimensions = n
				hasDim = true
			case "metric":
				m, err := parseDDLVectorMetric(opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.Metric = m
			case "strategy":
				def.Strategy = collections.VectorIndexStrategy(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "m":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.M = n
			case "ef_construction":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.EfConstruction = n
			case "ef_search":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.EfSearch = n
			case "online_delta_max_vectors":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.OnlineDeltaMaxVectors = n
			default:
				return meta, false, fmt.Errorf("treedb/sql: unsupported CREATE VECTOR INDEX option %q", opt.Key)
			}
		}
		if len(def.QuantizedIndexes) > 0 && def.Strategy == "" {
			def.Strategy = collections.VectorIndexStrategyColumnGraph
		}
		if def.Dimensions <= 0 {
			if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil {
				for _, f := range layout.Fields {
					if (f.Name == def.Field || f.Path == def.Field) && f.VectorDims > 0 {
						def.Dimensions = f.VectorDims
						break
					}
				}
			}
			if def.Dimensions <= 0 && meta.Options.ColumnSidecars != nil {
				for _, c := range meta.Options.ColumnSidecars.Columns {
					if (c.Name == def.Field || c.Path == def.Field) && c.VectorDims > 0 {
						def.Dimensions = c.VectorDims
						break
					}
				}
			}
		}
		if def.Dimensions <= 0 {
			return meta, false, fmt.Errorf("treedb/sql: CREATE VECTOR INDEX %q requires WITH (dimensions = N)", stmt.Name)
		}
		if metaHasIndexName(meta, stmt.Name) {
			if stmt.IfNotExists {
				return meta, true, nil
			}
			return meta, false, schemaErr("42P07", "relation %q already exists", stmt.Name)
		}
		meta.VectorIndexes = append(append([]collections.VectorIndexDefinition(nil), meta.VectorIndexes...), def)
		return meta, false, nil

	default:
		return meta, false, fmt.Errorf("%w: unsupported index kind", ErrUnsupportedSQL)
	}
}

func stageDropIndexOnMeta(meta collections.CollectionMeta, stmt *DropIndexStmt) (collections.CollectionMeta, bool, error) {
	if stmt == nil {
		return meta, false, fmt.Errorf("%w: nil DROP INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return meta, false, fmt.Errorf("treedb/sql: cannot drop index on reserved collection %q", stmt.Table)
	}
	for i, idx := range meta.Indexes {
		if idx.Name == stmt.Name {
			if idx.Constraint {
				return meta, false, &SQLStateError{
					Code:    "2BP01",
					Message: fmt.Sprintf("cannot drop index %q because constraint %q on table %q requires it", idx.Name, idx.Name, stmt.Table),
				}
			}
			next := make([]collections.IndexDefinition, 0, len(meta.Indexes)-1)
			next = append(next, meta.Indexes[:i]...)
			next = append(next, meta.Indexes[i+1:]...)
			meta.Indexes = next
			return meta, true, nil
		}
	}
	for i, idx := range meta.VectorIndexes {
		if idx.Name == stmt.Name {
			next := make([]collections.VectorIndexDefinition, 0, len(meta.VectorIndexes)-1)
			next = append(next, meta.VectorIndexes[:i]...)
			next = append(next, meta.VectorIndexes[i+1:]...)
			meta.VectorIndexes = next
			return meta, true, nil
		}
	}
	for i, idx := range meta.TextIndexes {
		if idx.Name == stmt.Name {
			next := make([]collections.TextIndexDefinition, 0, len(meta.TextIndexes)-1)
			next = append(next, meta.TextIndexes[:i]...)
			next = append(next, meta.TextIndexes[i+1:]...)
			meta.TextIndexes = next
			return meta, true, nil
		}
	}
	if stmt.IfExists {
		return meta, false, nil
	}
	return meta, false, fmt.Errorf("%w: index %q does not exist on table %q", collections.ErrIndexNotFound, stmt.Name, stmt.Table)
}
