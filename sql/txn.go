package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

var (
	// ErrNoActiveTransaction is returned when a savepoint control statement
	// (SAVEPOINT, ROLLBACK TO SAVEPOINT, RELEASE SAVEPOINT) is executed outside
	// an active transaction (PostgreSQL SQLSTATE 25P01).
	ErrNoActiveTransaction = errors.New("treedb/sql: no active transaction")

	// ErrSavepointNotFound is returned when ROLLBACK TO SAVEPOINT or RELEASE
	// SAVEPOINT references a savepoint name that does not exist (PostgreSQL
	// SQLSTATE 3B001).
	ErrSavepointNotFound = collections.ErrSavepointNotFound

	// txPKFilterElidedHits counts transactional SELECT statements whose exact
	// single-PK or PK-IN WHERE filter was elided because the point lookup
	// fast path already satisfies the predicate with exact schema equivalence.
	txPKFilterElidedHits atomic.Int64

	// txDirectPKPointFastPathHits counts transactional single-PK point SELECT
	// statements handled directly without selectCompiler.buildPlan or query.CompileExpr.
	txDirectPKPointFastPathHits atomic.Int64
)

type sqlTxnControlKind uint8

const (
	sqlTxnControlNone sqlTxnControlKind = iota
	sqlTxnControlBegin
	sqlTxnControlCommit
	sqlTxnControlRollback
	sqlTxnControlSavepoint
	sqlTxnControlRollbackToSavepoint
	sqlTxnControlReleaseSavepoint
)

// matchSQLTxnControl checks whether queryStr is a standalone SQL transaction
// control statement (BEGIN / COMMIT / ROLLBACK [TRANSACTION | WORK] [;]) with
// optional leading/trailing whitespace and SQL comments (-- or /* */).
// It performs zero heap allocations on both matching and non-matching inputs.
func matchSQLTxnControl(queryStr string) (sqlTxnControlKind, bool) {
	n := len(queryStr)
	i, ok := skipSQLSpaceAndComments(queryStr, 0)
	if !ok {
		return sqlTxnControlNone, false
	}
	if i >= n {
		return sqlTxnControlNone, false
	}

	// Fast reject on first byte before scanning word.
	switch queryStr[i] {
	case 'b', 'B', 'c', 'C', 'r', 'R':
	default:
		return sqlTxnControlNone, false
	}

	// Read first identifier word.
	w1Start := i
	for i < n && isASCIILetter(queryStr[i]) {
		i++
	}
	if i == w1Start {
		return sqlTxnControlNone, false
	}
	// If followed immediately by identifier-continuation char (e.g., digit or '_'), not a keyword.
	if i < n && (queryStr[i] == '_' || (queryStr[i] >= '0' && queryStr[i] <= '9')) {
		return sqlTxnControlNone, false
	}
	w1 := queryStr[w1Start:i]

	var kind sqlTxnControlKind
	switch {
	case strings.EqualFold(w1, "BEGIN"):
		kind = sqlTxnControlBegin
	case strings.EqualFold(w1, "COMMIT"):
		kind = sqlTxnControlCommit
	case strings.EqualFold(w1, "ROLLBACK"):
		kind = sqlTxnControlRollback
	default:
		return sqlTxnControlNone, false
	}

	i, ok = skipSQLSpaceAndComments(queryStr, i)
	if !ok {
		return sqlTxnControlNone, false
	}
	if i < n && isASCIILetter(queryStr[i]) {
		w2Start := i
		for i < n && isASCIILetter(queryStr[i]) {
			i++
		}
		if i < n && (queryStr[i] == '_' || (queryStr[i] >= '0' && queryStr[i] <= '9')) {
			return sqlTxnControlNone, false
		}
		w2 := queryStr[w2Start:i]
		if !strings.EqualFold(w2, "TRANSACTION") && !strings.EqualFold(w2, "WORK") {
			return sqlTxnControlNone, false
		}
		i, ok = skipSQLSpaceAndComments(queryStr, i)
		if !ok {
			return sqlTxnControlNone, false
		}
	}

	// Optional single trailing semicolon.
	if i < n && queryStr[i] == ';' {
		i++
		i, ok = skipSQLSpaceAndComments(queryStr, i)
		if !ok {
			return sqlTxnControlNone, false
		}
	}

	if i != n {
		return sqlTxnControlNone, false
	}
	return kind, true
}

func isASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func skipSQLSpaceAndComments(s string, i int) (int, bool) {
	n := len(s)
	for i < n {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' {
			i++
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			closed := false
			for i+1 < n {
				if s[i] == '*' && s[i+1] == '/' {
					i += 2
					closed = true
					break
				}
				i++
			}
			if !closed {
				return n, false
			}
			continue
		}
		break
	}
	return i, true
}

// sqlTx implements driver.Tx backed by a Wave D1 COW MVCC collections.Transaction.
type sqlTx struct {
	conn     *sqlConn
	tx       *collections.Transaction
	readOnly bool
	done     bool
}

const txDDLBarrierLockKey = "\x00tx_ddl_barrier"

func (c *sqlConn) acquireTxDDLReadLock(ctx context.Context) error {
	if c.txDDLUnlock != nil || c.connector == nil || c.connector.mgr == nil {
		return nil
	}
	guard, err := acquireTableReadLockGuard(ctx, c.connector.mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	if guard.entry == nil {
		return nil
	}
	cache := &c.sessionSettingsCache
	if cache.txDDLGuard.entry == nil {
		cache.txDDLGuard = guard
		if cache.txDDLUnlockBound == nil {
			cache.txDDLUnlockBound = cache.txDDLGuard.Release
		}
		c.txDDLUnlock = cache.txDDLUnlockBound
		return nil
	}
	// Fallback if a previously detached guard on this conn was not yet released.
	g := guard
	c.txDDLUnlock = g.Release
	return nil
}

func validateDomainIncOpsOnTxDoc(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	table string,
	id []byte,
	format collections.DocumentFormat,
	repl []byte,
	patchedJSON []byte,
	ops []compiledUpdateOp,
) error {
	return validateDomainIncOpsOnTxDocWithDC(ctx, mgr, col, schema, nil, table, id, format, repl, patchedJSON, ops)
}

func validateDomainIncOpsOnTxDocWithDC(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	dc *collections.DocumentConstraints,
	table string,
	id []byte,
	format collections.DocumentFormat,
	repl []byte,
	patchedJSON []byte,
	ops []compiledUpdateOp,
) error {
	if mgr == nil || (schema == nil && dc == nil) || len(ops) == 0 {
		return nil
	}
	hasInc := false
	for _, op := range ops {
		if op.Kind == updateOpInc {
			hasInc = true
			break
		}
	}
	if !hasInc {
		return nil
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, table)
	if err != nil || len(enumCols) == 0 {
		return err
	}
	type txDomainCheck struct {
		idx int
		ut  *persistedUserType
	}
	var (
		checks    []txDomainCheck
		effSchema = schema
	)
	if effSchema == nil {
		cols := make([]collections.RowColumnDef, len(dc.Columns))
		for i, c := range dc.Columns {
			cols[i] = c.ToRowColumnDef()
		}
		effSchema = &collections.RowSchema{Columns: cols}
	}
	for _, op := range ops {
		if op.Kind != updateOpInc {
			continue
		}
		ut, ok := enumCols[op.Path]
		if !ok || ut.Kind != UserTypeDomain {
			continue
		}
		for ci, sc := range effSchema.Columns {
			if sc.Name == op.Path {
				checks = append(checks, txDomainCheck{idx: ci, ut: ut})
				break
			}
		}
	}
	if len(checks) == 0 {
		return nil
	}
	nt, err := extractSchemaTupleFromTxDoc(col, format, repl, patchedJSON, len(patchedJSON) > 0, id, effSchema)
	if err != nil {
		return err
	}
	for _, ck := range checks {
		if ck.idx < len(nt) {
			if _, err := evalUserTypeCastValueContext(ctx, nt[ck.idx], ck.ut); err != nil {
				return err
			}
		}
	}
	return nil
}

const txRegistryShards = 64

func txRegistryShardIdx(tx *collections.Transaction) uint64 {
	u := uint64(uintptr(unsafe.Pointer(tx)))
	return ((u >> 6) ^ (u >> 12)) & (txRegistryShards - 1)
}

var (
	txMaterializerOpenCount atomic.Int64
	txMaterializerReuseHits atomic.Int64
	txMatReplaceCount       atomic.Uint64
)

type txMatBackendEpoch struct {
	valid       bool
	native      bool
	nativeCut   uintptr
	hasStateTok bool
	stateTok    backenddb.StateToken
}

func captureTxMatBackendEpoch(mgr *collections.CollectionManager) txMatBackendEpoch {
	if mgr == nil {
		return txMatBackendEpoch{}
	}
	db, ok := mgr.BackendIdentity().(*backenddb.DB)
	if !ok || db == nil {
		return txMatBackendEpoch{}
	}
	var ep txMatBackendEpoch
	if tok, tokOK := db.StateToken(); tokOK {
		ep.hasStateTok = true
		ep.stateTok = tok
	}
	if mgr.UsesNativeCommandWALApply() {
		cut, err := db.BorrowNativeSemanticCut()
		if err != nil || cut == nil {
			return txMatBackendEpoch{}
		}
		rv := reflect.ValueOf(cut)
		_ = cut.Release()
		if rv.Kind() != reflect.Pointer || rv.Pointer() == 0 {
			return txMatBackendEpoch{}
		}
		ep.valid = true
		ep.native = true
		ep.nativeCut = rv.Pointer()
		return ep
	}
	if ep.hasStateTok {
		ep.valid = true
	}
	return ep
}

type txMatRef struct {
	mat    *collections.StoredDocumentJSONMaterializer
	pooled collections.PooledBorrowedMaterializer
}

func releaseTxMatRef(mat *collections.StoredDocumentJSONMaterializer, pooled collections.PooledBorrowedMaterializer) {
	if pooled.Mat != nil {
		_ = pooled.Release()
		return
	}
	if mat != nil {
		_ = mat.Close()
	}
}

func (r *txMatRef) release() {
	releaseTxMatRef(r.mat, r.pooled)
	*r = txMatRef{}
}

type txMatEntry struct {
	col    *collections.Collection
	mat    *collections.StoredDocumentJSONMaterializer
	pooled collections.PooledBorrowedMaterializer
	epoch  txMatBackendEpoch
}

type txMatCache struct {
	mgr     *collections.CollectionManager
	inline  [2]txMatEntry
	n       int
	extra   []txMatEntry
	retired []txMatRef
}

func (c *txMatCache) hasRetired(mat *collections.StoredDocumentJSONMaterializer) bool {
	for i := range c.retired {
		if c.retired[i].mat == mat {
			return true
		}
	}
	return false
}

var txMatCachePool = sync.Pool{
	New: func() any {
		return &txMatCache{}
	},
}

type txMatRegistryShard struct {
	mu      sync.Mutex
	entries map[*collections.Transaction]*txMatCache
	_       [40]byte
}

var txMatRegistry [txRegistryShards]txMatRegistryShard

func (c *sqlConn) canCacheTxMaterializer(tx *collections.Transaction) bool {
	return c != nil && tx != nil && c.activeTx == tx && (c.txStartMicros != 0 || c.inAutocommitConstraintTx)
}

func (c *sqlConn) acquireTxMaterializer(tx *collections.Transaction, col *collections.Collection) (*collections.StoredDocumentJSONMaterializer, collections.PooledBorrowedMaterializer, bool, error) {
	if col == nil {
		return nil, collections.PooledBorrowedMaterializer{}, false, nil
	}
	if !c.canCacheTxMaterializer(tx) {
		var (
			mat *collections.StoredDocumentJSONMaterializer
			pm  collections.PooledBorrowedMaterializer
			err error
		)
		if tx != nil {
			pm, err = tx.NewPooledBorrowedMaterializer(col)
			mat = pm.Mat
		} else {
			mat, err = col.NewStoredDocumentJSONMaterializer()
		}
		if err != nil {
			return nil, collections.PooledBorrowedMaterializer{}, false, err
		}
		txMaterializerOpenCount.Add(1)
		return mat, pm, true, nil
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	if cache := sh.entries[tx]; cache != nil {
		for i := 0; i < cache.n; i++ {
			if cache.inline[i].col == col {
				mat := cache.inline[i].mat
				if mat != nil && !mat.IsClosed() {
					sh.mu.Unlock()
					txMaterializerReuseHits.Add(1)
					return mat, collections.PooledBorrowedMaterializer{}, false, nil
				}
				break
			}
		}
		for i := range cache.extra {
			if cache.extra[i].col == col {
				mat := cache.extra[i].mat
				if mat != nil && !mat.IsClosed() {
					sh.mu.Unlock()
					txMaterializerReuseHits.Add(1)
					return mat, collections.PooledBorrowedMaterializer{}, false, nil
				}
				break
			}
		}
	}
	sh.mu.Unlock()

	var mgr *collections.CollectionManager
	if c != nil && c.connector != nil {
		mgr = c.connector.mgr
	}
	// Capture backend epoch BEFORE opening the materializer so the materializer's
	// snapshot is guaranteed to be at least as fresh as ep.
	ep := captureTxMatBackendEpoch(mgr)
	pm, err := tx.NewPooledBorrowedMaterializer(col)
	if err != nil {
		return nil, collections.PooledBorrowedMaterializer{}, false, err
	}
	mat := pm.Mat
	txMaterializerOpenCount.Add(1)

	sh.mu.Lock()
	if sh.entries == nil {
		sh.entries = make(map[*collections.Transaction]*txMatCache)
	}
	cache := sh.entries[tx]
	if cache == nil {
		cache = txMatCachePool.Get().(*txMatCache)
		cache.mgr = mgr
		sh.entries[tx] = cache
	} else {
		if cache.mgr == nil {
			cache.mgr = mgr
		}
		for i := 0; i < cache.n; i++ {
			if cache.inline[i].col == col {
				existing := cache.inline[i].mat
				if existing != nil && !existing.IsClosed() {
					sh.mu.Unlock()
					_ = pm.Release()
					txMaterializerReuseHits.Add(1)
					return existing, collections.PooledBorrowedMaterializer{}, false, nil
				}
				// Existing cached entry was closed when tx refreshed its
				// borrowed snapshot; refresh the cached slot in place.
				if old := cache.inline[i]; old.pooled.Mat != nil {
					cache.retired = append(cache.retired, txMatRef{mat: old.mat, pooled: old.pooled})
				}
				cache.inline[i].mat = mat
				cache.inline[i].pooled = pm
				cache.inline[i].epoch = ep
				sh.mu.Unlock()
				txMaterializerReuseHits.Add(1)
				return mat, collections.PooledBorrowedMaterializer{}, false, nil
			}
		}
		for i := range cache.extra {
			if cache.extra[i].col == col {
				existing := cache.extra[i].mat
				if existing != nil && !existing.IsClosed() {
					sh.mu.Unlock()
					_ = pm.Release()
					txMaterializerReuseHits.Add(1)
					return existing, collections.PooledBorrowedMaterializer{}, false, nil
				}
				if old := cache.extra[i]; old.pooled.Mat != nil {
					cache.retired = append(cache.retired, txMatRef{mat: old.mat, pooled: old.pooled})
				}
				cache.extra[i].mat = mat
				cache.extra[i].pooled = pm
				cache.extra[i].epoch = ep
				sh.mu.Unlock()
				txMaterializerReuseHits.Add(1)
				return mat, collections.PooledBorrowedMaterializer{}, false, nil
			}
		}
	}
	if cache.n < len(cache.inline) {
		cache.inline[cache.n] = txMatEntry{col: col, mat: mat, pooled: pm, epoch: ep}
		cache.n++
	} else {
		cache.extra = append(cache.extra, txMatEntry{col: col, mat: mat, pooled: pm, epoch: ep})
	}
	sh.mu.Unlock()
	return mat, collections.PooledBorrowedMaterializer{}, false, nil
}

func lookupCachedTxMaterializer(tx *collections.Transaction, col *collections.Collection) *collections.StoredDocumentJSONMaterializer {
	if tx == nil || col == nil {
		return nil
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	cache := sh.entries[tx]
	if cache == nil {
		return nil
	}
	for i := 0; i < cache.n; i++ {
		if cache.inline[i].col == col {
			if mat := cache.inline[i].mat; mat != nil && !mat.IsClosed() {
				return mat
			}
			return nil
		}
	}
	for i := range cache.extra {
		if cache.extra[i].col == col {
			if mat := cache.extra[i].mat; mat != nil && !mat.IsClosed() {
				return mat
			}
			return nil
		}
	}
	return nil
}

// replaceOrReuseRegisteredTxMaterializer handles template-v1-not-found misses
// on a caller-supplied materializer. When staleMat belongs to txMatRegistry,
// it atomically replaces the cached entry with a fresh materializer (parking
// staleMat in cache.retired until statement/tx cleanup so in-flight callers on
// the current row never observe a closed handle) or reuses an already-installed
// replacement, returning cached=true. When staleMat is not registered in
// txMatRegistry, it opens an uncached one-shot materializer (cached=false).
func replaceOrReuseRegisteredTxMaterializer(
	col *collections.Collection,
	staleMat *collections.StoredDocumentJSONMaterializer,
) (*collections.StoredDocumentJSONMaterializer, bool, error) {
	if col == nil {
		return nil, false, nil
	}
	var (
		foundShard int = -1
		foundTx    *collections.Transaction
		foundMgr   *collections.CollectionManager
	)
	if staleMat != nil {
		for s := 0; s < txRegistryShards; s++ {
			sh := &txMatRegistry[s]
			sh.mu.Lock()
			if len(sh.entries) == 0 {
				sh.mu.Unlock()
				continue
			}
			var existingReplacement *collections.StoredDocumentJSONMaterializer
			for tx, cache := range sh.entries {
				if cache == nil {
					continue
				}
				for i := 0; i < cache.n; i++ {
					if cache.inline[i].col == col && cache.inline[i].mat == staleMat {
						foundShard = s
						foundTx = tx
						foundMgr = cache.mgr
						break
					}
				}
				if foundShard < 0 {
					for i := range cache.extra {
						if cache.extra[i].col == col && cache.extra[i].mat == staleMat {
							foundShard = s
							foundTx = tx
							foundMgr = cache.mgr
							break
						}
					}
				}
				if foundShard >= 0 {
					break
				}
				if cache.hasRetired(staleMat) {
					for i := 0; i < cache.n; i++ {
						if cache.inline[i].col == col && cache.inline[i].mat != nil && cache.inline[i].mat != staleMat && !cache.inline[i].mat.IsClosed() {
							existingReplacement = cache.inline[i].mat
							break
						}
					}
					if existingReplacement == nil {
						for i := range cache.extra {
							if cache.extra[i].col == col && cache.extra[i].mat != nil && cache.extra[i].mat != staleMat && !cache.extra[i].mat.IsClosed() {
								existingReplacement = cache.extra[i].mat
								break
							}
						}
					}
					if existingReplacement != nil {
						break
					}
					foundShard = s
					foundTx = tx
					foundMgr = cache.mgr
					break
				}
			}
			sh.mu.Unlock()
			if existingReplacement != nil {
				txMaterializerReuseHits.Add(1)
				return existingReplacement, true, nil
			}
			if foundShard >= 0 {
				break
			}
		}
	}

	if foundShard < 0 {
		freshMat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, false, err
		}
		return freshMat, false, nil
	}

	ep := captureTxMatBackendEpoch(foundMgr)
	freshMat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return nil, false, err
	}
	txMaterializerOpenCount.Add(1)

	sh := &txMatRegistry[foundShard]
	sh.mu.Lock()
	cache := sh.entries[foundTx]
	if cache == nil {
		sh.mu.Unlock()
		return freshMat, false, nil
	}
	for i := 0; i < cache.n; i++ {
		if cache.inline[i].col == col {
			if cache.inline[i].mat == staleMat {
				cache.retired = append(cache.retired, txMatRef{mat: cache.inline[i].mat, pooled: cache.inline[i].pooled})
				cache.inline[i].mat = freshMat
				cache.inline[i].pooled = collections.PooledBorrowedMaterializer{}
				cache.inline[i].epoch = ep
				txMatReplaceCount.Add(1)
				sh.mu.Unlock()
				return freshMat, true, nil
			}
			if existing := cache.inline[i].mat; existing != nil && !existing.IsClosed() {
				sh.mu.Unlock()
				_ = freshMat.Close()
				txMaterializerReuseHits.Add(1)
				return existing, true, nil
			}
			if old := cache.inline[i]; old.pooled.Mat != nil {
				cache.retired = append(cache.retired, txMatRef{mat: old.mat, pooled: old.pooled})
			}
			cache.inline[i].mat = freshMat
			cache.inline[i].pooled = collections.PooledBorrowedMaterializer{}
			cache.inline[i].epoch = ep
			txMatReplaceCount.Add(1)
			sh.mu.Unlock()
			return freshMat, true, nil
		}
	}
	for i := range cache.extra {
		if cache.extra[i].col == col {
			if cache.extra[i].mat == staleMat {
				cache.retired = append(cache.retired, txMatRef{mat: cache.extra[i].mat, pooled: cache.extra[i].pooled})
				cache.extra[i].mat = freshMat
				cache.extra[i].pooled = collections.PooledBorrowedMaterializer{}
				cache.extra[i].epoch = ep
				txMatReplaceCount.Add(1)
				sh.mu.Unlock()
				return freshMat, true, nil
			}
			if existing := cache.extra[i].mat; existing != nil && !existing.IsClosed() {
				sh.mu.Unlock()
				_ = freshMat.Close()
				txMaterializerReuseHits.Add(1)
				return existing, true, nil
			}
			if old := cache.extra[i]; old.pooled.Mat != nil {
				cache.retired = append(cache.retired, txMatRef{mat: old.mat, pooled: old.pooled})
			}
			cache.extra[i].mat = freshMat
			cache.extra[i].pooled = collections.PooledBorrowedMaterializer{}
			cache.extra[i].epoch = ep
			txMatReplaceCount.Add(1)
			sh.mu.Unlock()
			return freshMat, true, nil
		}
	}
	if cache.n < len(cache.inline) {
		cache.inline[cache.n] = txMatEntry{col: col, mat: freshMat, epoch: ep}
		cache.n++
	} else {
		cache.extra = append(cache.extra, txMatEntry{col: col, mat: freshMat, epoch: ep})
	}
	txMatReplaceCount.Add(1)
	sh.mu.Unlock()
	return freshMat, true, nil
}

func drainRetiredTxMaterializers(tx *collections.Transaction) {
	if tx == nil {
		return
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	var retired []txMatRef
	sh.mu.Lock()
	if cache := sh.entries[tx]; cache != nil && len(cache.retired) > 0 {
		retired = cache.retired
		cache.retired = nil
		if cache.n == 0 && len(cache.extra) == 0 {
			delete(sh.entries, tx)
			cache.mgr = nil
			cache.extra = nil
			txMatCachePool.Put(cache)
		}
	}
	sh.mu.Unlock()
	for i := range retired {
		retired[i].release()
	}
}

func hasTxMaterializers(tx *collections.Transaction) bool {
	if tx == nil {
		return false
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	ok := sh.entries[tx] != nil
	sh.mu.Unlock()
	return ok
}

func txMaterializersNeedRefresh(tx *collections.Transaction, curEpoch txMatBackendEpoch) bool {
	if tx == nil {
		return false
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	cache := sh.entries[tx]
	if cache == nil {
		return false
	}
	if !curEpoch.valid || len(cache.retired) > 0 {
		return true
	}
	for i := 0; i < cache.n; i++ {
		if !cache.inline[i].epoch.valid || cache.inline[i].epoch != curEpoch {
			return true
		}
	}
	for i := range cache.extra {
		if !cache.extra[i].epoch.valid || cache.extra[i].epoch != curEpoch {
			return true
		}
	}
	return false
}

func (c *sqlConn) invalidateTxMaterializer(tx *collections.Transaction, col *collections.Collection) {
	if tx == nil || col == nil {
		return
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	var toClose txMatRef
	sh.mu.Lock()
	if cache := sh.entries[tx]; cache != nil {
		for i := 0; i < cache.n; i++ {
			if cache.inline[i].col == col {
				toClose = txMatRef{mat: cache.inline[i].mat, pooled: cache.inline[i].pooled}
				last := cache.n - 1
				cache.inline[i] = cache.inline[last]
				cache.inline[last] = txMatEntry{}
				cache.n = last
				break
			}
		}
		if toClose.mat == nil && toClose.pooled.Mat == nil {
			for i := range cache.extra {
				if cache.extra[i].col == col {
					toClose = txMatRef{mat: cache.extra[i].mat, pooled: cache.extra[i].pooled}
					last := len(cache.extra) - 1
					cache.extra[i] = cache.extra[last]
					cache.extra[last] = txMatEntry{}
					cache.extra = cache.extra[:last]
					break
				}
			}
		}
		if cache.n == 0 && len(cache.extra) == 0 && len(cache.retired) == 0 {
			delete(sh.entries, tx)
			cache.mgr = nil
			cache.extra = nil
			txMatCachePool.Put(cache)
		}
	}
	sh.mu.Unlock()
	toClose.release()
}

func closeTxMaterializers(tx *collections.Transaction) {
	if tx == nil {
		return
	}
	sh := &txMatRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	cache := sh.entries[tx]
	if cache != nil {
		delete(sh.entries, tx)
	}
	sh.mu.Unlock()
	if cache == nil {
		return
	}
	for i := 0; i < cache.n; i++ {
		releaseTxMatRef(cache.inline[i].mat, cache.inline[i].pooled)
		cache.inline[i] = txMatEntry{}
	}
	cache.n = 0
	for i := range cache.extra {
		releaseTxMatRef(cache.extra[i].mat, cache.extra[i].pooled)
		cache.extra[i] = txMatEntry{}
	}
	cache.extra = nil
	for i := range cache.retired {
		cache.retired[i].release()
	}
	cache.retired = nil
	cache.mgr = nil
	txMatCachePool.Put(cache)
}

func txMatRegistryLen() int {
	total := 0
	for i := range txMatRegistry {
		txMatRegistry[i].mu.Lock()
		total += len(txMatRegistry[i].entries)
		txMatRegistry[i].mu.Unlock()
	}
	return total
}

const (
	txDeltaRebaseInitBytesCap      = 256
	txDeltaRebaseMaxPooledBytesCap = 4096
	txDeltaRebaseInitOpsCap        = 16
	txDeltaRebaseMaxPooledOpsCap   = 128
)

// txDeltaRebaseArena owns pointID byte copies and compiledUpdateOp slices for
// single-row RC delta rebase closures until the transaction finishes (Commit,
// Abort, or Rollback). It is never recycled on execUpdateInTx return or
// ROLLBACK TO SAVEPOINT, keeping deferred rebase closures isolated from pooled
// updScratch and from subsequent statements.
type txDeltaRebaseArena struct {
	bytesBuf []byte
	opsBuf   []compiledUpdateOp
	oldBytes [][]byte
	oldOps   [][]compiledUpdateOp
}

var txDeltaRebaseArenaPool = sync.Pool{
	New: func() any {
		return &txDeltaRebaseArena{
			bytesBuf: make([]byte, 0, txDeltaRebaseInitBytesCap),
			opsBuf:   make([]compiledUpdateOp, 0, txDeltaRebaseInitOpsCap),
		}
	},
}

func (a *txDeltaRebaseArena) cloneBytes(src []byte) []byte {
	n := len(src)
	if n == 0 {
		return nil
	}
	if a.bytesBuf == nil || cap(a.bytesBuf)-len(a.bytesBuf) < n {
		if len(a.bytesBuf) > 0 {
			a.oldBytes = append(a.oldBytes, a.bytesBuf)
		}
		allocCap := txDeltaRebaseInitBytesCap
		if a.bytesBuf != nil {
			allocCap = cap(a.bytesBuf) * 2
			if allocCap < txDeltaRebaseInitBytesCap {
				allocCap = txDeltaRebaseInitBytesCap
			}
			if allocCap > txDeltaRebaseMaxPooledBytesCap {
				allocCap = txDeltaRebaseMaxPooledBytesCap
			}
		}
		if allocCap < n {
			allocCap = n
		}
		a.bytesBuf = make([]byte, 0, allocCap)
	}
	start := len(a.bytesBuf)
	a.bytesBuf = append(a.bytesBuf, src...)
	return a.bytesBuf[start : start+n : start+n]
}

func (a *txDeltaRebaseArena) cloneOps(src []compiledUpdateOp) []compiledUpdateOp {
	n := len(src)
	if n == 0 {
		return nil
	}
	if a.opsBuf == nil || cap(a.opsBuf)-len(a.opsBuf) < n {
		if len(a.opsBuf) > 0 {
			a.oldOps = append(a.oldOps, a.opsBuf)
		}
		allocCap := txDeltaRebaseInitOpsCap
		if a.opsBuf != nil {
			allocCap = cap(a.opsBuf) * 2
			if allocCap < txDeltaRebaseInitOpsCap {
				allocCap = txDeltaRebaseInitOpsCap
			}
			if allocCap > txDeltaRebaseMaxPooledOpsCap {
				allocCap = txDeltaRebaseMaxPooledOpsCap
			}
		}
		if allocCap < n {
			allocCap = n
		}
		a.opsBuf = make([]compiledUpdateOp, 0, allocCap)
	}
	start := len(a.opsBuf)
	a.opsBuf = append(a.opsBuf, src...)
	return a.opsBuf[start : start+n : start+n]
}

func (a *txDeltaRebaseArena) release() {
	clear(a.opsBuf)
	for i := range a.oldOps {
		clear(a.oldOps[i])
		a.oldOps[i] = nil
	}
	a.oldOps = nil
	for i := range a.oldBytes {
		a.oldBytes[i] = nil
	}
	a.oldBytes = nil
	if cap(a.bytesBuf) > txDeltaRebaseMaxPooledBytesCap {
		a.bytesBuf = nil
	} else {
		a.bytesBuf = a.bytesBuf[:0]
	}
	if cap(a.opsBuf) > txDeltaRebaseMaxPooledOpsCap {
		a.opsBuf = nil
	} else {
		a.opsBuf = a.opsBuf[:0]
	}
	txDeltaRebaseArenaPool.Put(a)
}

const maxPooledSimpleIntGuardsCap = 4096

var simpleIntGuardSlicePool = sync.Pool{
	New: func() any {
		s := make([]sqlSimpleIntGuard, 0, 256)
		return &s
	},
}

func getPooledSimpleIntGuards(n int) ([]sqlSimpleIntGuard, *[]sqlSimpleIntGuard) {
	if n <= 0 || n > maxPooledSimpleIntGuardsCap {
		return make([]sqlSimpleIntGuard, n), nil
	}
	h := simpleIntGuardSlicePool.Get().(*[]sqlSimpleIntGuard)
	s := *h
	if cap(s) < n {
		c := 256
		for c < n {
			c *= 2
		}
		if c > maxPooledSimpleIntGuardsCap {
			c = maxPooledSimpleIntGuardsCap
		}
		s = make([]sqlSimpleIntGuard, n, c)
		*h = s
		return s, h
	}
	s = s[:n]
	*h = s
	return s, h
}

func putPooledSimpleIntGuards(h *[]sqlSimpleIntGuard) {
	if h == nil {
		return
	}
	s := *h
	if cap(s) > maxPooledSimpleIntGuardsCap {
		return
	}
	clear(s)
	*h = s[:0]
	simpleIntGuardSlicePool.Put(h)
}

type txUpdateOpsEntry struct {
	leases                    []updateOpsLease
	arena                     *txDeltaRebaseArena
	stagePatchSlabChunk0      *[]byte
	stagePatchSlabChunks      []*[]byte
	pooledMatchedIDs0         *[][]byte
	pooledMatchedIDsMore      []*[][]byte
	pooledIDChunk0            *[]byte
	pooledIDChunksMore        []*[]byte
	pooledSimpleIntGuards0    *[]sqlSimpleIntGuard
	pooledSimpleIntGuardsMore []*[]sqlSimpleIntGuard
}

type txUpdateOpsRegistryShard struct {
	mu      sync.Mutex
	entries map[*collections.Transaction]txUpdateOpsEntry
	_       [40]byte
}

var txUpdateOpsRegistry [txRegistryShards]txUpdateOpsRegistryShard

func canAttachTxUpdateOpsLease(conn *sqlConn, tx *collections.Transaction) bool {
	return conn != nil && tx != nil && conn.activeTx == tx && conn.txStartMicros != 0 && !conn.inAutocommitConstraintTx
}

func attachTxUpdateOpsLease(tx *collections.Transaction, lease updateOpsLease) {
	if tx == nil || lease.isEmpty() {
		return
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	if sh.entries == nil {
		sh.entries = make(map[*collections.Transaction]txUpdateOpsEntry)
	}
	entry := sh.entries[tx]
	entry.leases = append(entry.leases, lease)
	sh.entries[tx] = entry
	sh.mu.Unlock()
}

func cloneSingleDeltaRebaseInputs(conn *sqlConn, tx *collections.Transaction, pointID []byte, singleOps []compiledUpdateOp) ([]byte, []compiledUpdateOp) {
	if !canAttachTxUpdateOpsLease(conn, tx) {
		return slices.Clone(pointID), slices.Clone(singleOps)
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	if sh.entries == nil {
		sh.entries = make(map[*collections.Transaction]txUpdateOpsEntry)
	}
	entry := sh.entries[tx]
	if entry.arena == nil {
		entry.arena = txDeltaRebaseArenaPool.Get().(*txDeltaRebaseArena)
	}
	idCopy := entry.arena.cloneBytes(pointID)
	opsCopy := entry.arena.cloneOps(singleOps)
	sh.entries[tx] = entry
	sh.mu.Unlock()
	return idCopy, opsCopy
}

func hasTxUpdateOpsLeases(tx *collections.Transaction) bool {
	if tx == nil {
		return false
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	ok := len(sh.entries[tx].leases) > 0
	sh.mu.Unlock()
	return ok
}

func attachTxStagePatchSlabChunks(tx *collections.Transaction, s *sqlPatchDocSlab) {
	if s == nil {
		return
	}
	owned0 := s.owned0
	ownedMore := s.ownedMore
	s.owned0 = nil
	s.ownedMore = nil
	s.chunk = nil
	s.off = 0
	if tx == nil || (owned0 == nil && len(ownedMore) == 0) {
		return
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	if sh.entries == nil {
		sh.entries = make(map[*collections.Transaction]txUpdateOpsEntry)
	}
	entry := sh.entries[tx]
	if owned0 != nil {
		if entry.stagePatchSlabChunk0 == nil {
			entry.stagePatchSlabChunk0 = owned0
		} else {
			entry.stagePatchSlabChunks = append(entry.stagePatchSlabChunks, owned0)
		}
	}
	if len(ownedMore) > 0 {
		entry.stagePatchSlabChunks = append(entry.stagePatchSlabChunks, ownedMore...)
	}
	sh.entries[tx] = entry
	sh.mu.Unlock()
}

func attachTxSimpleIntGuards(tx *collections.Transaction, h *[]sqlSimpleIntGuard) {
	if tx == nil || h == nil {
		return
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	if sh.entries == nil {
		sh.entries = make(map[*collections.Transaction]txUpdateOpsEntry)
	}
	entry := sh.entries[tx]
	if entry.pooledSimpleIntGuards0 == nil {
		entry.pooledSimpleIntGuards0 = h
	} else {
		entry.pooledSimpleIntGuardsMore = append(entry.pooledSimpleIntGuardsMore, h)
	}
	sh.entries[tx] = entry
	sh.mu.Unlock()
}

// attachTxJoinResultBuffers transfers ownership of joinRes's pooledMatchedIDs,
// pooledMatchedRawDocs, and pooledIDChunks to the transaction's
// post-commit/post-abort cleanup list so they stay valid through commit-time
// RC delta-rebase execution and are returned to their pools strictly after
// tx.Commit() / tx.Abort() completes.
func attachTxJoinResultBuffers(tx *collections.Transaction, joinRes *multiDMLJoinResult) {
	if joinRes == nil {
		return
	}
	matchedH := joinRes.pooledMatchedIDs
	rawDocsH := joinRes.pooledMatchedRawDocs
	idChunks := joinRes.pooledIDChunks
	joinRes.pooledMatchedIDs = nil
	joinRes.pooledMatchedRawDocs = nil
	joinRes.pooledIDChunks = nil
	if tx == nil || (matchedH == nil && rawDocsH == nil && len(idChunks) == 0) {
		return
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	if sh.entries == nil {
		sh.entries = make(map[*collections.Transaction]txUpdateOpsEntry)
	}
	entry := sh.entries[tx]
	if matchedH != nil {
		if entry.pooledMatchedIDs0 == nil {
			entry.pooledMatchedIDs0 = matchedH
		} else {
			entry.pooledMatchedIDsMore = append(entry.pooledMatchedIDsMore, matchedH)
		}
	}
	if rawDocsH != nil {
		if entry.pooledMatchedIDs0 == nil {
			entry.pooledMatchedIDs0 = rawDocsH
		} else {
			entry.pooledMatchedIDsMore = append(entry.pooledMatchedIDsMore, rawDocsH)
		}
	}
	for _, c := range idChunks {
		if c == nil {
			continue
		}
		if entry.pooledIDChunk0 == nil {
			entry.pooledIDChunk0 = c
		} else {
			entry.pooledIDChunksMore = append(entry.pooledIDChunksMore, c)
		}
	}
	sh.entries[tx] = entry
	sh.mu.Unlock()
}

func releaseTxUpdateOpsLeases(tx *collections.Transaction) {
	if tx == nil {
		return
	}
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	entry, ok := sh.entries[tx]
	if ok {
		delete(sh.entries, tx)
	}
	sh.mu.Unlock()
	if !ok {
		return
	}
	for i := range entry.leases {
		entry.leases[i].release()
	}
	if entry.arena != nil {
		entry.arena.release()
	}
	if entry.stagePatchSlabChunk0 != nil {
		releaseSQLPatchDocSlabChunk(entry.stagePatchSlabChunk0)
	}
	for i, p := range entry.stagePatchSlabChunks {
		if p != nil {
			releaseSQLPatchDocSlabChunk(p)
			entry.stagePatchSlabChunks[i] = nil
		}
	}
	if entry.pooledMatchedIDs0 != nil {
		putPooledMatchedIDs(entry.pooledMatchedIDs0)
	}
	for i, h := range entry.pooledMatchedIDsMore {
		if h != nil {
			putPooledMatchedIDs(h)
			entry.pooledMatchedIDsMore[i] = nil
		}
	}
	if entry.pooledIDChunk0 != nil {
		putPooledIDChunk(entry.pooledIDChunk0)
	}
	if len(entry.pooledIDChunksMore) > 0 {
		putPooledIDChunks(entry.pooledIDChunksMore)
	}
	if entry.pooledSimpleIntGuards0 != nil {
		putPooledSimpleIntGuards(entry.pooledSimpleIntGuards0)
	}
	for i, h := range entry.pooledSimpleIntGuardsMore {
		if h != nil {
			putPooledSimpleIntGuards(h)
			entry.pooledSimpleIntGuardsMore[i] = nil
		}
	}
}

func txUpdateOpsRegistryLen() int {
	total := 0
	for i := range txUpdateOpsRegistry {
		txUpdateOpsRegistry[i].mu.Lock()
		total += len(txUpdateOpsRegistry[i].entries)
		txUpdateOpsRegistry[i].mu.Unlock()
	}
	return total
}

func (c *sqlConn) detachTxDDLUnlock() func() {
	if c == nil {
		return nil
	}
	u := c.txDDLUnlock
	c.txDDLUnlock = nil
	return u
}

func releaseTxDDLUnlock(u func()) {
	if u != nil {
		u()
	}
}

func (t *sqlTx) Commit() error {
	return t.CommitContext(context.Background())
}

func (t *sqlTx) CommitContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if t == nil || t.done || t.tx == nil {
		return fmt.Errorf("treedb/sql: transaction already closed")
	}
	t.done = true
	tx := t.tx
	t.tx = nil
	defer releaseTxUpdateOpsLeases(tx)
	if t.conn != nil {
		if t.conn.txAbortedByDeadlock {
			t.conn.txAbortedByDeadlock = false
			t.conn.txManagedByDriver = false
			return schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
		}
		return t.conn.commitActiveTx(ctx, tx)
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Abort()
		return err
	}
	return nil
}

func (t *sqlTx) Rollback() error {
	if t == nil || t.done || t.tx == nil {
		return fmt.Errorf("treedb/sql: transaction already closed")
	}
	t.done = true
	tx := t.tx
	t.tx = nil
	defer releaseTxUpdateOpsLeases(tx)
	if t.conn != nil {
		t.conn.txAbortedByDeadlock = false
		if t.conn.activeTx == tx && !(t.conn.txManagedByDriver && t.conn.advAutoXactDepth > 0) {
			defer t.conn.releaseAllXactAdvisoryLocks()
		}
		var mgr *collections.CollectionManager
		if t.conn.connector != nil {
			mgr = t.conn.connector.mgr
		}
		stagedRefs := t.conn.detachTxStagedCreateRefs(tx)
		unlock := t.conn.detachTxDDLUnlock()
		t.conn.clearActiveTx(tx)
		t.conn.txManagedByDriver = false
		releaseTxDDLUnlock(unlock)
		releaseStagedCreateRefs(mgr, stagedRefs)
		if mgr != nil {
			cleanupRolledBackSerialSequences(mgr, tx)
		}
	}
	return tx.Abort()
}

func cloneStringSet(src map[string]struct{}) map[string]struct{} {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]struct{}, len(src))
	for k := range src {
		dst[k] = struct{}{}
	}
	return dst
}

func (c *sqlConn) trackStagedCreateCtx(ctx context.Context, table string) (bool, error) {
	if c.connector == nil || table == "" || isReservedInternalCollection(table) {
		return false, nil
	}
	if c.txStagedCreateRefs == nil {
		c.txStagedCreateRefs = make(map[string]struct{})
	}
	if _, exists := c.txStagedCreateRefs[table]; exists {
		return false, nil
	}
	if err := acquireTableStagedCreateCtx(ctx, c.connector.mgr, table); err != nil {
		return false, err
	}
	c.txStagedCreateRefs[table] = struct{}{}
	return true, nil
}

func (c *sqlConn) savepointsRetainStagedCreate(table string) bool {
	for _, sp := range c.savepoints {
		if _, ok := sp.txStagedCreateRefs[table]; ok {
			return true
		}
	}
	return false
}

func (c *sqlConn) untrackStagedCreate(table string) {
	if c.txStagedCreateRefs == nil {
		return
	}
	if _, exists := c.txStagedCreateRefs[table]; !exists {
		return
	}
	delete(c.txStagedCreateRefs, table)
	if c.connector != nil {
		releaseStagedCreateRefs(c.connector.mgr, map[string]struct{}{table: {}})
	}
}

func (c *sqlConn) detachTxStagedCreateRefs(tx *collections.Transaction) map[string]struct{} {
	if c.activeTx != tx || len(c.txStagedCreateRefs) == 0 {
		return nil
	}
	refs := c.txStagedCreateRefs
	c.txStagedCreateRefs = nil
	return refs
}

func (c *sqlConn) clearActiveTx(tx *collections.Transaction) {
	closeTxMaterializers(tx)
	c.clearActiveTxState(tx)
}

func (c *sqlConn) clearActiveTxState(tx *collections.Transaction) {
	if c.activeTx == tx {
		c.activeTx = nil
		c.txStartMicros = 0
		c.inReadOnlyTx = false
		c.txManagedByDriver = false
		c.inAutocommitConstraintTx = false
		if (tx != nil && tx.HasStagedDDL()) || len(c.txDDLOps) > 0 {
			// commitActiveTxWithDDL detaches c.stagedTemplateJSON before calling
			// clearActiveTx(tx), so detach without clearing maps or reusing the
			// slab or recycling pooled 64 KiB chunks.
			c.stagedTemplateJSON = nil
			c.stagedTemplateJSONSlab = nil
			c.stagedTemplateJSONChunks = nil
			c.stagedTemplateJSONOversized = false
			c.stagedTemplateJSONTooLarge = false
		} else {
			c.resetStagedTemplateJSON()
		}
		c.savepoints = nil
		c.txDDLOps = nil
		c.txTempTables = nil
		c.txStagedCreateRefs = nil
		c.txStagedSerial = nil
		c.txTypeBindings = nil
		c.txTypeSnapshots = nil
		c.txCompressionProfilesTx = nil
		c.txCompressionProfiles = nil
		c.txConstraintMode = nil
		c.txConstraintAllDeferred = nil
		c.txDeferredFKChecks = nil
		c.restoreLocalSessionParams()
	}
}

func (c *sqlConn) abortActiveTx() error {
	return c.abortActiveTxWithContext(context.Background())
}

func (c *sqlConn) abortActiveTxWithContext(ctx context.Context) error {
	if !(c.inAutocommitConstraintTx && c.advAutoXactDepth > 0) {
		defer c.releaseAllXactAdvisoryLocks()
	}
	tx := c.activeTx
	defer releaseTxUpdateOpsLeases(tx)
	stagedRefs := c.detachTxStagedCreateRefs(tx)
	unlock := c.detachTxDDLUnlock()
	c.clearActiveTx(tx)
	releaseTxDDLUnlock(unlock)
	if c.connector != nil {
		releaseStagedCreateRefs(c.connector.mgr, stagedRefs)
	}
	if tx != nil && c.connector != nil {
		cleanupRolledBackSerialSequencesWithContext(ctx, c.connector.mgr, tx)
	}
	if tx == nil {
		return nil
	}
	return tx.Abort()
}

func cloneStagedTemplateJSON(src map[string]map[string][]byte) map[string]map[string][]byte {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string][]byte, len(src))
	for tbl, docs := range src {
		if len(docs) == 0 {
			continue
		}
		clonedDocs := make(map[string][]byte, len(docs))
		for k, v := range docs {
			kCopy := strings.Clone(k)
			var vCopy []byte
			if len(v) > 0 {
				vCopy = make([]byte, len(v))
				copy(vCopy, v)
			}
			clonedDocs[kCopy] = vCopy
		}
		dst[tbl] = clonedDocs
	}
	if len(dst) == 0 {
		return nil
	}
	return dst
}

// ParseSavepointName extracts and normalizes a SQL savepoint identifier token.
// Unquoted identifiers are case-folded to lowercase per PostgreSQL semantics;
// quoted identifiers preserve exact case with doubled quote escapes unescaped.
func ParseSavepointName(tok Token) (string, error) {
	switch tok.Kind {
	case TokQuotedIdent:
		name := tok.Raw
		if tok.Quote == '"' {
			name = strings.ReplaceAll(name, `""`, `"`)
		} else if tok.Quote == '`' {
			name = strings.ReplaceAll(name, "``", "`")
		}
		if name == "" {
			return "", fmt.Errorf("%w: zero-length delimited savepoint identifier", ErrSyntax)
		}
		return name, nil
	default:
		if tok.Kind == TokIdent || (len(tok.Raw) > 0 && (isASCIILetter(tok.Raw[0]) || tok.Raw[0] == '_')) {
			return strings.ToLower(tok.Raw), nil
		}
		return "", fmt.Errorf("%w: invalid savepoint name %q", ErrSyntax, tok.Raw)
	}
}

// matchSQLSavepointControl checks whether queryStr is a standalone
// SAVEPOINT <name>, ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] <name>, or
// RELEASE [SAVEPOINT] <name> statement. It performs zero heap allocations on
// non-matching inputs.
func matchSQLSavepointControl(queryStr string) (sqlTxnControlKind, string, bool, error) {
	n := len(queryStr)
	i, ok := skipSQLSpaceAndComments(queryStr, 0)
	if !ok || i >= n {
		return sqlTxnControlNone, "", false, nil
	}

	// Fast reject on first byte.
	switch queryStr[i] {
	case 's', 'S', 'r', 'R':
	default:
		return sqlTxnControlNone, "", false, nil
	}

	w1Start := i
	for i < n && isASCIILetter(queryStr[i]) {
		i++
	}
	if i == w1Start {
		return sqlTxnControlNone, "", false, nil
	}
	if i < n && (queryStr[i] == '_' || (queryStr[i] >= '0' && queryStr[i] <= '9')) {
		return sqlTxnControlNone, "", false, nil
	}
	w1 := queryStr[w1Start:i]
	if !strings.EqualFold(w1, "SAVEPOINT") && !strings.EqualFold(w1, "RELEASE") && !strings.EqualFold(w1, "ROLLBACK") {
		return sqlTxnControlNone, "", false, nil
	}

	lex := NewLexer(queryStr)
	var toks []Token
	for {
		tok := lex.Next()
		if tok.Kind == TokError {
			return sqlTxnControlNone, "", true, fmt.Errorf("%w: %s", ErrSyntax, tok.Raw)
		}
		if tok.Kind == TokEOF {
			break
		}
		if tok.Kind == TokSemicolon {
			next := lex.Next()
			if next.Kind != TokEOF {
				return sqlTxnControlNone, "", false, nil
			}
			break
		}
		toks = append(toks, tok)
	}
	if len(toks) == 0 {
		return sqlTxnControlNone, "", false, nil
	}

	cmd := strings.ToUpper(toks[0].Raw)
	switch cmd {
	case "SAVEPOINT":
		if len(toks) != 2 {
			return sqlTxnControlSavepoint, "", true, fmt.Errorf("%w: expected SAVEPOINT <name>", ErrSyntax)
		}
		name, err := ParseSavepointName(toks[1])
		if err != nil {
			return sqlTxnControlSavepoint, "", true, err
		}
		return sqlTxnControlSavepoint, name, true, nil

	case "RELEASE":
		idx := 1
		if idx < len(toks) && toks[idx].Kind != TokQuotedIdent && strings.EqualFold(toks[idx].Raw, "SAVEPOINT") {
			idx++
		}
		if idx >= len(toks) || idx+1 != len(toks) {
			return sqlTxnControlReleaseSavepoint, "", true, fmt.Errorf("%w: expected RELEASE [SAVEPOINT] <name>", ErrSyntax)
		}
		name, err := ParseSavepointName(toks[idx])
		if err != nil {
			return sqlTxnControlReleaseSavepoint, "", true, err
		}
		return sqlTxnControlReleaseSavepoint, name, true, nil

	case "ROLLBACK":
		idx := 1
		if idx < len(toks) && toks[idx].Kind != TokQuotedIdent && (strings.EqualFold(toks[idx].Raw, "WORK") || strings.EqualFold(toks[idx].Raw, "TRANSACTION")) {
			idx++
		}
		if idx >= len(toks) || toks[idx].Kind == TokQuotedIdent || !strings.EqualFold(toks[idx].Raw, "TO") {
			return sqlTxnControlNone, "", false, nil
		}
		idx++
		if idx < len(toks) && toks[idx].Kind != TokQuotedIdent && strings.EqualFold(toks[idx].Raw, "SAVEPOINT") {
			idx++
		}
		if idx >= len(toks) || idx+1 != len(toks) {
			return sqlTxnControlRollbackToSavepoint, "", true, fmt.Errorf("%w: expected ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] <name>", ErrSyntax)
		}
		name, err := ParseSavepointName(toks[idx])
		if err != nil {
			return sqlTxnControlRollbackToSavepoint, "", true, err
		}
		return sqlTxnControlRollbackToSavepoint, name, true, nil
	}
	return sqlTxnControlNone, "", false, nil
}

func (c *sqlConn) execSQLSavepointControl(ctx context.Context, kind sqlTxnControlKind, name string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: savepoint control statement takes no arguments, got %d", ErrSyntax, len(args))
	}
	if c.txAbortedByDeadlock {
		return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	if c.activeTx == nil {
		switch kind {
		case sqlTxnControlSavepoint:
			return nil, fmt.Errorf("%w: SAVEPOINT can only be used in transaction blocks", ErrNoActiveTransaction)
		case sqlTxnControlRollbackToSavepoint:
			return nil, fmt.Errorf("%w: ROLLBACK TO SAVEPOINT can only be used in transaction blocks", ErrNoActiveTransaction)
		case sqlTxnControlReleaseSavepoint:
			return nil, fmt.Errorf("%w: RELEASE SAVEPOINT can only be used in transaction blocks", ErrNoActiveTransaction)
		default:
			return nil, ErrNoActiveTransaction
		}
	}

	switch kind {
	case sqlTxnControlSavepoint:
		if err := c.activeTx.Savepoint(name); err != nil {
			return nil, err
		}
		c.savepoints = append(c.savepoints, sqlSavepoint{
			name:                    name,
			stagedTemplateJSON:      cloneStagedTemplateJSON(c.stagedTemplateJSON),
			txDDLOpsLen:             len(c.txDDLOps),
			txTempTables:            cloneStringBoolMap(c.txTempTables),
			txStagedCreateRefs:      cloneStringSet(c.txStagedCreateRefs),
			txStagedSerial:          cloneStagedSerialMap(c.txStagedSerial),
			txTypeBindings:          cloneTxTypeBindings(c.txTypeBindings),
			txTypeSnapshots:         cloneTxTypeSnapshots(c.txTypeSnapshots),
			txCompressionProfilesTx: c.txCompressionProfilesTx,
			txCompressionProfiles:   cloneCompressionProfiles(c.txCompressionProfiles),
			txConstraintMode:        cloneStringBoolMap(c.txConstraintMode),
			txConstraintAllDeferred: cloneBoolPtr(c.txConstraintAllDeferred),
			txDeferredFKChecksLen:   len(c.txDeferredFKChecks),
			txLocalSessionUndoLen:   len(c.txLocalSessionUndo),
			searchPath:              append([]string(nil), c.searchPath...),
			searchPathSet:           c.searchPathSet,
			xactAdvLocks:            c.snapshotXactAdvisoryLocks(),
		})
		return driver.RowsAffected(0), nil

	case sqlTxnControlRollbackToSavepoint:
		if err := c.activeTx.RollbackToSavepoint(name); err != nil {
			return nil, err
		}
		closeTxMaterializers(c.activeTx)
		var discardedRefs map[string]struct{}
		for i := len(c.savepoints) - 1; i >= 0; i-- {
			if c.savepoints[i].name == name {
				c.stagedTemplateJSON = cloneStagedTemplateJSON(c.savepoints[i].stagedTemplateJSON)
				if c.savepoints[i].txDDLOpsLen <= len(c.txDDLOps) {
					c.txDDLOps = c.txDDLOps[:c.savepoints[i].txDDLOpsLen]
				}
				c.txTempTables = cloneStringBoolMap(c.savepoints[i].txTempTables)
				restoredRefs := cloneStringSet(c.savepoints[i].txStagedCreateRefs)
				c.savepoints = c.savepoints[:i+1]
				for tbl := range c.txStagedCreateRefs {
					if _, keep := restoredRefs[tbl]; !keep {
						if c.savepointsRetainStagedCreate(tbl) {
							if restoredRefs == nil {
								restoredRefs = make(map[string]struct{})
							}
							restoredRefs[tbl] = struct{}{}
							continue
						}
						if discardedRefs == nil {
							discardedRefs = make(map[string]struct{})
						}
						discardedRefs[tbl] = struct{}{}
					}
				}
				if c.connector != nil {
					for tbl := range restoredRefs {
						if _, had := c.txStagedCreateRefs[tbl]; !had {
							acquireTableStagedCreate(c.connector.mgr, tbl)
						}
					}
				}
				c.txStagedCreateRefs = restoredRefs
				c.txStagedSerial = cloneStagedSerialMap(c.savepoints[i].txStagedSerial)
				c.txTypeBindings = cloneTxTypeBindings(c.savepoints[i].txTypeBindings)
				c.txTypeSnapshots = cloneTxTypeSnapshots(c.savepoints[i].txTypeSnapshots)
				c.txCompressionProfilesTx = c.savepoints[i].txCompressionProfilesTx
				c.txCompressionProfiles = cloneCompressionProfiles(c.savepoints[i].txCompressionProfiles)
				c.txConstraintMode = cloneStringBoolMap(c.savepoints[i].txConstraintMode)
				c.txConstraintAllDeferred = cloneBoolPtr(c.savepoints[i].txConstraintAllDeferred)
				if c.savepoints[i].txDeferredFKChecksLen <= len(c.txDeferredFKChecks) {
					c.txDeferredFKChecks = c.txDeferredFKChecks[:c.savepoints[i].txDeferredFKChecksLen]
				}
				c.searchPath = append([]string(nil), c.savepoints[i].searchPath...)
				c.searchPathSet = c.savepoints[i].searchPathSet
				c.rollbackLocalSessionParamsTo(c.savepoints[i].txLocalSessionUndoLen)
				c.rollbackXactAdvisoryLocksTo(c.savepoints[i].xactAdvLocks)
				break
			}
		}
		if c.connector != nil && len(discardedRefs) > 0 {
			releaseStagedCreateRefs(c.connector.mgr, discardedRefs)
			cleanupAbortedTableNamesWithContext(ctx, c.connector.mgr, discardedRefs)
		}
		return driver.RowsAffected(0), nil

	case sqlTxnControlReleaseSavepoint:
		if err := c.activeTx.ReleaseSavepoint(name); err != nil {
			return nil, err
		}
		for i := len(c.savepoints) - 1; i >= 0; i-- {
			if c.savepoints[i].name == name {
				c.savepoints = c.savepoints[:i]
				break
			}
		}
		for tbl := range c.txStagedCreateRefs {
			if c.savepointsRetainStagedCreate(tbl) {
				continue
			}
			exists, err := c.activeTx.CollectionExistsInTx(tbl)
			if err != nil {
				return nil, err
			}
			if !exists {
				c.untrackStagedCreate(tbl)
			}
		}
		return driver.RowsAffected(0), nil

	default:
		return nil, fmt.Errorf("%w: unknown savepoint control statement", ErrSyntax)
	}
}

func openCollectionSharedOptionalInTx(mgr *collections.CollectionManager, tx *collections.Transaction, name string) *collections.Collection {
	if mgr == nil || name == "" {
		return nil
	}
	if tx != nil && tx.IsStagedCreated(name) {
		return nil
	}
	col, err := mgr.OpenCollectionShared(name)
	if err != nil {
		return nil
	}
	return col
}

const (
	stagedTemplateJSONChunkMinBytes      = 4 << 10  // 4 KiB initial multi-row chunk
	stagedTemplateJSONChunkMaxBytes      = 64 << 10 // 64 KiB max chunk so surviving entries never pin > 64 KiB
	stagedTemplateJSONDirectMinBytes     = 32 << 10 // entries > 32 KiB get an exact independent copy
	stagedTemplateJSONChunkPoolMaxBytes  = 16 << 20 // 16 MiB global cap of GC-surviving 64 KiB chunks
	stagedTemplateJSONChunkPoolMaxChunks = stagedTemplateJSONChunkPoolMaxBytes / stagedTemplateJSONChunkMaxBytes
)

// stagedTemplateJSONChunkPool caches fixed 64 KiB pointer-free byte chunks
// used by (*sqlConn).setStagedTemplateJSONBatch. Up to 16 MiB (256 chunks) are
// retained in a strong freelist so steady-state transactions reuse chunks across
// GC cycles; overflow spills to sync.Pool.
type stagedTemplateJSONChunkPool struct {
	mu       sync.Mutex
	free     [][]byte
	overflow sync.Pool
}

var globalStagedTemplateJSONChunkPool stagedTemplateJSONChunkPool

func (p *stagedTemplateJSONChunkPool) get() []byte {
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		chunk := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return chunk[:stagedTemplateJSONChunkMaxBytes:stagedTemplateJSONChunkMaxBytes]
	}
	p.mu.Unlock()
	if v := p.overflow.Get(); v != nil {
		if b := v.(*[]byte); b != nil && cap(*b) == stagedTemplateJSONChunkMaxBytes {
			return (*b)[:stagedTemplateJSONChunkMaxBytes:stagedTemplateJSONChunkMaxBytes]
		}
	}
	return make([]byte, stagedTemplateJSONChunkMaxBytes)
}

func (p *stagedTemplateJSONChunkPool) putAll(chunks [][]byte) {
	if len(chunks) == 0 {
		return
	}
	i := 0
	p.mu.Lock()
	for ; i < len(chunks) && len(p.free) < stagedTemplateJSONChunkPoolMaxChunks; i++ {
		chunk := chunks[i]
		if cap(chunk) != stagedTemplateJSONChunkMaxBytes {
			continue
		}
		p.free = append(p.free, chunk[:stagedTemplateJSONChunkMaxBytes:stagedTemplateJSONChunkMaxBytes])
	}
	p.mu.Unlock()
	for ; i < len(chunks); i++ {
		chunk := chunks[i]
		if cap(chunk) != stagedTemplateJSONChunkMaxBytes {
			continue
		}
		b := chunk[:stagedTemplateJSONChunkMaxBytes:stagedTemplateJSONChunkMaxBytes]
		p.overflow.Put(&b)
	}
}

const (
	stagedTemplateJSONMapPoolMaxEntries = 8192
	stagedTemplateJSONMapPoolMaxMaps    = 16
)

// stagedTemplateJSONMapStrongPool caches cleared inner stagedTemplateJSON
// maps (64 < peak len <= 8192) across transactions and GC cycles. Up to 16
// maps are retained in a strong freelist protected by a leaf mutex; overflow
// is dropped to GC.
type stagedTemplateJSONMapStrongPool struct {
	mu   sync.Mutex
	free []map[string][]byte
}

var globalStagedTemplateJSONMapPool stagedTemplateJSONMapStrongPool

func (p *stagedTemplateJSONMapStrongPool) get() map[string][]byte {
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		m := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return m
	}
	p.mu.Unlock()
	return nil
}

func (p *stagedTemplateJSONMapStrongPool) put(m map[string][]byte) {
	if m == nil {
		return
	}
	if len(m) != 0 {
		clear(m)
	}
	p.mu.Lock()
	if len(p.free) < stagedTemplateJSONMapPoolMaxMaps {
		p.free = append(p.free, m)
	}
	p.mu.Unlock()
}

type stagedTemplateJSONSlab struct {
	singleOnly bool
	chunkCap   int
	buf        []byte
	off        int
}

func newStagedTemplateJSONSlab(expectedCount, exactBytesHint int) stagedTemplateJSONSlab {
	if expectedCount <= 1 {
		return stagedTemplateJSONSlab{singleOnly: true}
	}
	if exactBytesHint > 0 && exactBytesHint <= stagedTemplateJSONChunkMaxBytes {
		return stagedTemplateJSONSlab{chunkCap: exactBytesHint}
	}
	if exactBytesHint > stagedTemplateJSONChunkMaxBytes {
		return stagedTemplateJSONSlab{chunkCap: stagedTemplateJSONChunkMaxBytes}
	}
	return stagedTemplateJSONSlab{chunkCap: stagedTemplateJSONChunkMinBytes}
}

func (s *stagedTemplateJSONSlab) copyBytes(rawJSON []byte) []byte {
	if len(rawJSON) == 0 {
		return nil
	}
	if s.singleOnly || len(rawJSON) > stagedTemplateJSONDirectMinBytes {
		cp := make([]byte, len(rawJSON))
		copy(cp, rawJSON)
		return cp
	}
	if len(s.buf)-s.off < len(rawJSON) {
		nextCap := s.chunkCap
		if s.buf != nil {
			nextCap *= 4
			if nextCap < stagedTemplateJSONChunkMinBytes {
				nextCap = stagedTemplateJSONChunkMinBytes
			}
			if nextCap > stagedTemplateJSONChunkMaxBytes {
				nextCap = stagedTemplateJSONChunkMaxBytes
			}
		}
		if nextCap < len(rawJSON) {
			nextCap = len(rawJSON)
		}
		if nextCap > stagedTemplateJSONChunkMaxBytes {
			nextCap = stagedTemplateJSONChunkMaxBytes
		}
		s.chunkCap = nextCap
		s.buf = make([]byte, nextCap)
		s.off = 0
	}
	start := s.off
	end := start + len(rawJSON)
	s.off = end
	copy(s.buf[start:end], rawJSON)
	return s.buf[start:end:end]
}

func (s *stagedTemplateJSONSlab) set(m *map[string]map[string][]byte, table string, id, rawJSON []byte, mapSizeHint int) {
	if *m == nil {
		*m = make(map[string]map[string][]byte)
	}
	tbl := (*m)[table]
	if tbl == nil {
		if mapSizeHint > 1 {
			tbl = make(map[string][]byte, mapSizeHint)
		} else {
			tbl = make(map[string][]byte)
		}
		(*m)[table] = tbl
	}
	tbl[string(id)] = s.copyBytes(rawJSON)
}

const (
	connStagedJSONMaxRetainedTables   = 8
	connStagedJSONMaxRetainedTableLen = 64
	connStagedJSONInitSlabCap         = 2 << 10  // 2 KiB initial conn-reusable slab
	connStagedJSONMaxSlabCap          = 16 << 10 // 16 KiB max retained conn slab
	connStagedJSONDirectMinBytes      = 4 << 10  // >4 KiB entries get direct exact copy
)

// resetStagedTemplateJSON clears active transaction staged JSON state and
// retains the outer map, bounded inner maps (peak len <= 64), and small byte
// slab (cap <= 16 KiB) on sqlConn for zero-alloc reuse across subsequent
// noteStagedTemplateJSONLen updates oversized / too-large pool-eligibility flags
// after direct stagedSlab.set / setStagedTemplateJSON mutations on c.stagedTemplateJSON.
func (c *sqlConn) noteStagedTemplateJSONLen(table string, hint int) {
	if c == nil {
		return
	}
	if len(c.stagedTemplateJSON) > connStagedJSONMaxRetainedTables || hint > connStagedJSONMaxRetainedTableLen {
		c.stagedTemplateJSONOversized = true
	}
	if hint > stagedTemplateJSONMapPoolMaxEntries {
		c.stagedTemplateJSONTooLarge = true
	}
	if tbl := c.stagedTemplateJSON[table]; tbl != nil {
		if len(tbl) > connStagedJSONMaxRetainedTableLen {
			c.stagedTemplateJSONOversized = true
		}
		if len(tbl) > stagedTemplateJSONMapPoolMaxEntries {
			c.stagedTemplateJSONTooLarge = true
		}
	}
}

// transactions. Oversized inner maps (64 < len <= 8192, never peaked > 8192)
// are cleared and returned to globalStagedTemplateJSONMapPool strictly before
// pooled 64 KiB byte chunks are recycled.
func (c *sqlConn) resetStagedTemplateJSON() {
	if c == nil {
		return
	}
	m := c.stagedTemplateJSON
	chunks := c.stagedTemplateJSONChunks
	oversized := c.stagedTemplateJSONOversized
	tooLarge := c.stagedTemplateJSONTooLarge
	c.stagedTemplateJSON = nil
	c.stagedTemplateJSONChunks = nil
	c.stagedTemplateJSONOversized = false
	c.stagedTemplateJSONTooLarge = false
	if cap(c.stagedTemplateJSONSlab) > connStagedJSONMaxSlabCap {
		c.stagedTemplateJSONSlab = nil
	} else if len(c.stagedTemplateJSONSlab) > 0 {
		c.stagedTemplateJSONSlab = c.stagedTemplateJSONSlab[:0]
	}
	// Clear and recycle eligible inner maps strictly BEFORE returning pooled
	// 64 KiB byte chunks to globalStagedTemplateJSONChunkPool so no retained
	// or pooled map can ever hold dangling string/slice references into
	// recycled chunk memory.
	if oversized || (m != nil && len(m) > connStagedJSONMaxRetainedTables) {
		c.stagedTemplateJSONReuse = nil
		for _, inner := range m {
			if inner == nil {
				continue
			}
			n := len(inner)
			if !tooLarge && n > connStagedJSONMaxRetainedTableLen && n <= stagedTemplateJSONMapPoolMaxEntries {
				clear(inner)
				globalStagedTemplateJSONMapPool.put(inner)
			}
		}
	} else if m != nil {
		for tbl, inner := range m {
			if inner == nil {
				delete(m, tbl)
				continue
			}
			n := len(inner)
			if n > connStagedJSONMaxRetainedTableLen {
				delete(m, tbl)
				if !tooLarge && n <= stagedTemplateJSONMapPoolMaxEntries {
					clear(inner)
					globalStagedTemplateJSONMapPool.put(inner)
				}
				continue
			}
			clear(inner)
		}
		c.stagedTemplateJSONReuse = m
	}
	if len(chunks) > 0 {
		globalStagedTemplateJSONChunkPool.putAll(chunks)
		clear(chunks)
	}
}

func (c *sqlConn) allocStagedTemplateJSONBytes(n int) []byte {
	if n <= 0 {
		return nil
	}
	if n > connStagedJSONDirectMinBytes {
		return make([]byte, n)
	}
	if len(c.stagedTemplateJSONSlab)+n <= cap(c.stagedTemplateJSONSlab) {
		start := len(c.stagedTemplateJSONSlab)
		end := start + n
		c.stagedTemplateJSONSlab = c.stagedTemplateJSONSlab[:end]
		return c.stagedTemplateJSONSlab[start:end:end]
	}
	newCap := cap(c.stagedTemplateJSONSlab) * 2
	if newCap < connStagedJSONInitSlabCap {
		newCap = connStagedJSONInitSlabCap
	}
	if newCap < n {
		newCap = n
	}
	if newCap > connStagedJSONMaxSlabCap {
		newCap = connStagedJSONMaxSlabCap
	}
	c.stagedTemplateJSONSlab = make([]byte, n, newCap)
	return c.stagedTemplateJSONSlab[0:n:n]
}

func (c *sqlConn) setStagedTemplateJSON(table string, id, rawJSON []byte) {
	if c == nil {
		return
	}
	if c.stagedTemplateJSON == nil {
		if c.stagedTemplateJSONReuse != nil {
			c.stagedTemplateJSON = c.stagedTemplateJSONReuse
			c.stagedTemplateJSONReuse = nil
		} else {
			c.stagedTemplateJSON = make(map[string]map[string][]byte, 2)
		}
	}
	tbl := c.stagedTemplateJSON[table]
	if tbl == nil {
		tbl = make(map[string][]byte, 4)
		c.stagedTemplateJSON[table] = tbl
	}
	var key string
	if len(id) > 0 {
		if len(id) > connStagedJSONDirectMinBytes {
			key = string(id)
		} else {
			kbuf := c.allocStagedTemplateJSONBytes(len(id))
			copy(kbuf, id)
			key = unsafe.String(&kbuf[0], len(kbuf))
		}
	}
	if len(rawJSON) == 0 {
		tbl[key] = nil
	} else {
		vbuf := c.allocStagedTemplateJSONBytes(len(rawJSON))
		copy(vbuf, rawJSON)
		tbl[key] = vbuf
	}
	if len(c.stagedTemplateJSON) > connStagedJSONMaxRetainedTables || len(tbl) > connStagedJSONMaxRetainedTableLen {
		c.stagedTemplateJSONOversized = true
		if len(tbl) > stagedTemplateJSONMapPoolMaxEntries {
			c.stagedTemplateJSONTooLarge = true
		}
	}
}

func (c *sqlConn) setStagedTemplateJSONBatch(table string, ids, rawJSONs [][]byte) {
	n := len(ids)
	if len(rawJSONs) < n {
		n = len(rawJSONs)
	}
	if n == 0 {
		return
	}
	if c == nil {
		return
	}
	if n == 1 {
		c.setStagedTemplateJSON(table, ids[0], rawJSONs[0])
		return
	}
	if n <= connStagedJSONMaxRetainedTableLen {
		for i := 0; i < n; i++ {
			c.setStagedTemplateJSON(table, ids[i], rawJSONs[i])
		}
		return
	}
	c.stagedTemplateJSONOversized = true
	setStagedTemplateJSONBatchPooled(&c.stagedTemplateJSON, table, ids, rawJSONs, &c.stagedTemplateJSONChunks)
	if n > stagedTemplateJSONMapPoolMaxEntries || len(c.stagedTemplateJSON[table]) > stagedTemplateJSONMapPoolMaxEntries {
		c.stagedTemplateJSONTooLarge = true
	}
}

func setStagedTemplateJSON(m *map[string]map[string][]byte, table string, id, rawJSON []byte) {
	if *m == nil {
		*m = make(map[string]map[string][]byte)
	}
	tbl := (*m)[table]
	if tbl == nil {
		tbl = make(map[string][]byte)
		(*m)[table] = tbl
	}
	if len(rawJSON) == 0 {
		tbl[string(id)] = nil
		return
	}
	cp := make([]byte, len(rawJSON))
	copy(cp, rawJSON)
	tbl[string(id)] = cp
}

func setStagedTemplateJSONBatch(m *map[string]map[string][]byte, table string, ids, rawJSONs [][]byte) {
	setStagedTemplateJSONBatchPooled(m, table, ids, rawJSONs, nil)
}

func setStagedTemplateJSONBatchPooled(m *map[string]map[string][]byte, table string, ids, rawJSONs [][]byte, chunks *[][]byte) {
	n := len(ids)
	if len(rawJSONs) < n {
		n = len(rawJSONs)
	}
	if n == 0 {
		return
	}
	if n == 1 {
		setStagedTemplateJSON(m, table, ids[0], rawJSONs[0])
		return
	}
	if *m == nil {
		*m = make(map[string]map[string][]byte)
	}
	tbl := (*m)[table]
	if tbl == nil {
		if chunks != nil && n > connStagedJSONMaxRetainedTableLen && n <= stagedTemplateJSONMapPoolMaxEntries {
			tbl = globalStagedTemplateJSONMapPool.get()
		}
		if tbl == nil {
			tbl = make(map[string][]byte, n)
		}
		(*m)[table] = tbl
	}
	var (
		buf     []byte
		off     int
		keySlab []byte
		keyOff  int
	)
	internKey := func(idx int) string {
		id := ids[idx]
		if len(id) == 0 {
			return ""
		}
		if len(id) > stagedTemplateJSONDirectMinBytes {
			return string(id)
		}
		if len(keySlab)-keyOff < len(id) {
			if chunks != nil {
				keySlab = globalStagedTemplateJSONChunkPool.get()
				*chunks = append(*chunks, keySlab)
			} else {
				chunkBytes := 0
				for j := idx; j < n; j++ {
					sz := len(ids[j])
					if sz == 0 || sz > stagedTemplateJSONDirectMinBytes {
						continue
					}
					if chunkBytes+sz > stagedTemplateJSONChunkMaxBytes {
						break
					}
					chunkBytes += sz
				}
				if chunkBytes < len(id) {
					chunkBytes = len(id)
				}
				keySlab = make([]byte, chunkBytes)
			}
			keyOff = 0
		}
		start := keyOff
		end := start + len(id)
		keyOff = end
		copy(keySlab[start:end], id)
		return unsafe.String(&keySlab[start], len(id))
	}
	for i := 0; i < n; i++ {
		raw := rawJSONs[i]
		if len(raw) == 0 {
			tbl[internKey(i)] = nil
			continue
		}
		if len(raw) > stagedTemplateJSONDirectMinBytes {
			cp := make([]byte, len(raw))
			copy(cp, raw)
			tbl[internKey(i)] = cp
			continue
		}
		if len(buf)-off < len(raw) {
			if chunks != nil {
				buf = globalStagedTemplateJSONChunkPool.get()
				*chunks = append(*chunks, buf)
			} else {
				chunkBytes := 0
				for j := i; j < n; j++ {
					sz := len(rawJSONs[j])
					if sz == 0 || sz > stagedTemplateJSONDirectMinBytes {
						continue
					}
					if chunkBytes+sz > stagedTemplateJSONChunkMaxBytes {
						break
					}
					chunkBytes += sz
				}
				if chunkBytes < len(raw) {
					chunkBytes = len(raw)
				}
				buf = make([]byte, chunkBytes)
			}
			off = 0
		}
		start := off
		end := start + len(raw)
		off = end
		copy(buf[start:end], raw)
		tbl[internKey(i)] = buf[start:end:end]
	}
}

func deleteStagedTemplateJSON(m map[string]map[string][]byte, table string, id []byte) {
	if m == nil {
		return
	}
	if tbl := m[table]; tbl != nil {
		prevLen := len(tbl)
		delete(tbl, string(id))
		// If an oversized inner map (potentially grown via external mutators
		// like stagedSlab.set) shrinks back to the retention threshold, replace
		// its large bucket array with a compact copy so resetStagedTemplateJSON
		// never retains oversized Go map backing storage across transactions.
		if prevLen > connStagedJSONMaxRetainedTableLen && len(tbl) <= connStagedJSONMaxRetainedTableLen {
			compact := make(map[string][]byte, len(tbl))
			for k, v := range tbl {
				compact[k] = v
			}
			m[table] = compact
		}
	}
}

func lookupStagedTemplateJSON(m map[string]map[string][]byte, table string, id []byte) ([]byte, bool) {
	if m == nil {
		return nil, false
	}
	if tbl := m[table]; tbl != nil {
		raw, ok := tbl[string(id)]
		return raw, ok
	}
	return nil, false
}

func extractJSONFieldsForTx(rawJSON []byte, paths []string, rowSchema *collections.RowSchema, out []query.Value) error {
	for i := range out {
		out[i] = query.MissingValue()
	}
	if len(paths) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(rawJSON)))
	dec.UseNumber()
	root, err := decodeOrderedJSONValue(dec)
	if err != nil {
		return err
	}
	for i, path := range paths {
		parts, err := splitRowFieldProjectorPath(path)
		if err != nil {
			return err
		}
		v := lookupOrderedJSONPathParts(root, parts)
		if rowSchema != nil && len(parts) == 1 {
			v = coerceRowSchemaQueryValue(rowSchema, parts[0], v)
		}
		out[i] = v
	}
	return nil
}

func rowColumnNeedsQueryCoercion(col collections.RowColumnDef) bool {
	return col.Type == collections.RowColBytes ||
		col.Type == collections.RowColUint64 ||
		col.Type == collections.RowColFloat64 ||
		(col.Type == collections.RowColJSON && col.ArrayElementType != "")
}

func coerceRowSchemaQueryValue(schema *collections.RowSchema, path string, v query.Value) query.Value {
	if v.IsNullOrMissing() {
		return v
	}
	for _, col := range schema.Columns {
		if col.Name != path {
			continue
		}
		switch col.Type {
		case collections.RowColBytes:
			if v.Kind == query.KindString {
				if decoded, err := base64.StdEncoding.DecodeString(string(v.Bytes)); err == nil {
					return query.BytesValue(decoded)
				}
			}
		case collections.RowColUint64:
			if v.Kind == query.KindInt64 && v.I64 >= 0 {
				return query.Uint64Value(uint64(v.I64))
			}
		case collections.RowColJSON:
			if col.ArrayElementType != "" {
				return decodeStoredArrayLeaves(col.ArrayElementType, v)
			}
		case collections.RowColFloat64:
			switch v.Kind {
			case query.KindInt64:
				return query.Float64Value(float64(v.I64))
			case query.KindUint64:
				return query.Float64Value(float64(v.U64))
			}
		}
		break
	}
	return v
}

func decodeOrderedJSONValue(dec *json.Decoder) (query.Value, error) {
	tok, err := dec.Token()
	if err != nil {
		return query.Value{}, err
	}
	return decodeOrderedJSONToken(dec, tok)
}

func decodeOrderedJSONToken(dec *json.Decoder, tok json.Token) (query.Value, error) {
	switch x := tok.(type) {
	case nil:
		return query.NullValue(), nil
	case bool:
		return query.BoolValue(x), nil
	case string:
		return query.StringValue(x), nil
	case json.Number:
		if i64, err := x.Int64(); err == nil {
			return query.Int64Value(i64), nil
		}
		if u64, err := strconv.ParseUint(x.String(), 10, 64); err == nil {
			return query.Uint64Value(u64), nil
		}
		if f64, err := x.Float64(); err == nil {
			return query.Float64Value(f64), nil
		}
		return query.StringValue(x.String()), nil
	case float64:
		return query.Float64Value(x), nil
	case json.Delim:
		switch x {
		case '{':
			var pairs []query.Value
			for dec.More() {
				ktok, err := dec.Token()
				if err != nil {
					return query.Value{}, err
				}
				key, ok := ktok.(string)
				if !ok {
					return query.Value{}, fmt.Errorf("sql: expected JSON object key string, got %T", ktok)
				}
				val, err := decodeOrderedJSONValue(dec)
				if err != nil {
					return query.Value{}, err
				}
				pairs = append(pairs, query.StringValue(key), val)
			}
			endTok, err := dec.Token()
			if err != nil {
				return query.Value{}, err
			}
			if d, ok := endTok.(json.Delim); !ok || d != '}' {
				return query.Value{}, fmt.Errorf("sql: expected JSON object closing brace")
			}
			return query.ObjectValue(pairs), nil
		case '[':
			var elems []query.Value
			for dec.More() {
				elem, err := decodeOrderedJSONValue(dec)
				if err != nil {
					return query.Value{}, err
				}
				elems = append(elems, elem)
			}
			endTok, err := dec.Token()
			if err != nil {
				return query.Value{}, err
			}
			if d, ok := endTok.(json.Delim); !ok || d != ']' {
				return query.Value{}, fmt.Errorf("sql: expected JSON array closing bracket")
			}
			return query.ArrayValue(elems), nil
		default:
			return query.Value{}, fmt.Errorf("sql: unexpected JSON delimiter %q", x)
		}
	default:
		return anyToQueryValue(x), nil
	}
}

func splitRowFieldProjectorPath(rawPath string) ([]string, error) {
	if rawPath == "" {
		return nil, errors.New("sql: invalid empty field path")
	}
	if strings.IndexByte(rawPath, '\\') < 0 {
		segs := strings.Split(rawPath, ".")
		for _, seg := range segs {
			if seg == "" {
				return nil, fmt.Errorf("sql: invalid field path %q", rawPath)
			}
		}
		return segs, nil
	}
	var segs []string
	var buf strings.Builder
	buf.Grow(len(rawPath))
	for i := 0; i < len(rawPath); i++ {
		c := rawPath[i]
		switch c {
		case '.':
			if buf.Len() == 0 {
				return nil, fmt.Errorf("sql: invalid field path %q", rawPath)
			}
			segs = append(segs, buf.String())
			buf.Reset()
		case '\\':
			i++
			if i >= len(rawPath) {
				return nil, fmt.Errorf("sql: invalid field path %q: trailing escape", rawPath)
			}
			switch rawPath[i] {
			case '.', '\\':
				buf.WriteByte(rawPath[i])
			default:
				return nil, fmt.Errorf("sql: invalid field path %q: unknown escape \\%c", rawPath, rawPath[i])
			}
		default:
			buf.WriteByte(c)
		}
	}
	if buf.Len() == 0 {
		return nil, fmt.Errorf("sql: invalid field path %q", rawPath)
	}
	segs = append(segs, buf.String())
	return segs, nil
}

func lookupOrderedJSONPathParts(root query.Value, parts []string) query.Value {
	cur := root
	for _, p := range parts {
		if cur.Kind != query.KindObject {
			return query.MissingValue()
		}
		found := false
		var next query.Value
		for i := 0; i+1 < len(cur.Elems); i += 2 {
			if cur.Elems[i].AsString() == p {
				next = cur.Elems[i+1]
				found = true
			}
		}
		if !found {
			return query.MissingValue()
		}
		cur = next
	}
	return cur
}

func lookupOrderedJSONPathValue(root query.Value, path string) query.Value {
	return lookupOrderedJSONPathParts(root, strings.Split(path, "."))
}

func lookupOrderedJSONProjectorPathValue(root query.Value, path string) (query.Value, error) {
	parts, err := splitRowFieldProjectorPath(path)
	if err != nil {
		return query.Value{}, err
	}
	return lookupOrderedJSONPathParts(root, parts), nil
}

func anyToQueryValue(v any) query.Value {
	switch x := v.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(x)
	case json.Number:
		if i64, err := x.Int64(); err == nil {
			return query.Int64Value(i64)
		}
		if u64, err := strconv.ParseUint(x.String(), 10, 64); err == nil {
			return query.Uint64Value(u64)
		}
		if f64, err := x.Float64(); err == nil {
			return query.Float64Value(f64)
		}
		return query.StringValue(x.String())
	case float64:
		return query.Float64Value(x)
	case string:
		return query.StringValue(x)
	case []any:
		elems := make([]query.Value, len(x))
		for i, item := range x {
			elems[i] = anyToQueryValue(item)
		}
		return query.ArrayValue(elems)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			pairs = append(pairs, query.StringValue(k), anyToQueryValue(x[k]))
		}
		return query.ObjectValue(pairs)
	default:
		if raw, err := json.Marshal(x); err == nil {
			return query.StringValue(string(raw))
		}
		return query.NullValue()
	}
}

func fillTupleFromScalarsForTx(
	col *collections.Collection,
	docFmt collections.DocumentFormat,
	doc []byte,
	paths []string,
	scalars []collections.ProjectedScalar,
	tuple []query.Value,
) error {
	var hasOther bool
	for i, s := range scalars {
		if s.Kind == collections.ProjectedScalarOther {
			hasOther = true
		} else {
			tuple[i] = query.ValueFromProjectedScalar(s)
		}
	}
	if !hasOther {
		return nil
	}
	var rawJSON []byte
	switch docFmt {
	case collections.DocumentFormatTemplateV1:
		var mErr error
		rawJSON, mErr = materializeTemplateV1DocJSON(doc, nil, false, nil, col, nil)
		if mErr != nil {
			return mErr
		}
	case collections.DocumentFormatBSON:
		var docD bson.D
		if err := bson.Unmarshal(doc, &docD); err != nil {
			return err
		}
		for i, s := range scalars {
			if s.Kind == collections.ProjectedScalarOther {
				v, err := lookupBSONPathValue(docD, paths[i])
				if err != nil {
					return err
				}
				tuple[i] = v
			}
		}
		return nil
	default:
		rawJSON = doc
	}
	dec := json.NewDecoder(strings.NewReader(string(rawJSON)))
	dec.UseNumber()
	root, err := decodeOrderedJSONValue(dec)
	if err != nil {
		return err
	}
	for i, s := range scalars {
		if s.Kind == collections.ProjectedScalarOther {
			v, err := lookupOrderedJSONProjectorPathValue(root, paths[i])
			if err != nil {
				return err
			}
			tuple[i] = v
		}
	}
	return nil
}

func lookupBSONPathValue(root any, path string) (query.Value, error) {
	parts, err := splitRowFieldProjectorPath(path)
	if err != nil {
		return query.Value{}, err
	}
	var cur any = root
	for _, p := range parts {
		switch m := cur.(type) {
		case bson.M:
			next, exists := m[p]
			if !exists {
				return query.MissingValue(), nil
			}
			cur = next
		case bson.D:
			found := false
			for _, e := range m {
				if e.Key == p {
					cur = e.Value
					found = true
					break
				}
			}
			if !found {
				return query.MissingValue(), nil
			}
		default:
			return query.MissingValue(), nil
		}
	}
	return bsonAnyToQueryValue(cur)
}

func bsonAnyToQueryValue(v any) (query.Value, error) {
	switch x := v.(type) {
	case nil, bson.Undefined:
		return query.NullValue(), nil
	case bool:
		return query.BoolValue(x), nil
	case int32:
		return query.Int64Value(int64(x)), nil
	case int64:
		return query.Int64Value(x), nil
	case uint64:
		return query.Uint64Value(x), nil
	case float64:
		return query.Float64Value(x), nil
	case string:
		return query.StringValue(x), nil
	case bson.DateTime:
		return query.Int64Value(int64(x)), nil
	case bson.Binary:
		return query.BytesWithSubtypeValue(append([]byte(nil), x.Data...), x.Subtype), nil
	case bson.ObjectID:
		return query.ObjectIDValue([12]byte(x)), nil
	case bson.Decimal128:
		ds := x.String()
		if r, rok := new(big.Rat).SetString(ds); rok && r.IsInt() {
			if num := r.Num(); num.IsInt64() {
				return query.Int64Value(num.Int64()), nil
			}
			if num := r.Num(); num.IsUint64() {
				return query.Uint64Value(num.Uint64()), nil
			}
		}
		return query.Value{}, fmt.Errorf("%w: BSON Decimal128 %s is not an exact integer", query.ErrUnsupportedPlan, ds)
	case bson.A:
		elems := make([]query.Value, len(x))
		for i, item := range x {
			ev, err := bsonAnyToQueryValue(item)
			if err != nil {
				return query.Value{}, err
			}
			elems[i] = ev
		}
		return query.ArrayValue(elems), nil
	case bson.D:
		pairs := make([]query.Value, 0, len(x)*2)
		for _, e := range x {
			ev, err := bsonAnyToQueryValue(e.Value)
			if err != nil {
				return query.Value{}, err
			}
			pairs = append(pairs, query.StringValue(e.Key), ev)
		}
		return query.ObjectValue(pairs), nil
	case bson.M:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			ev, err := bsonAnyToQueryValue(x[k])
			if err != nil {
				return query.Value{}, err
			}
			pairs = append(pairs, query.StringValue(k), ev)
		}
		return query.ObjectValue(pairs), nil
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported BSON type %T", query.ErrUnsupportedPlan, x)
	}
}

func (c *sqlConn) beginMVCCInto(ctx context.Context, opts driver.TxOptions, dst *sqlTx) error {
	if c.txAbortedByDeadlock {
		return schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.activeTx != nil {
		return fmt.Errorf("%w: nested transactions are not supported", ErrTransactionsUnsupported)
	}
	var txOpts collections.TransactionOptions
	txOpts.ReadOnly = opts.ReadOnly
	switch stdsql.IsolationLevel(opts.Isolation) {
	case stdsql.LevelDefault, stdsql.LevelSnapshot, stdsql.LevelRepeatableRead:
		// Snapshot isolation (default MVCC semantics).
		txOpts.Isolation = collections.IsolationRepeatableRead
	case stdsql.LevelReadCommitted:
		txOpts.Isolation = collections.IsolationReadCommitted
	case stdsql.LevelSerializable:
		txOpts.Isolation = collections.IsolationSerializable
	default:
		// Reject unsupported isolation levels fail-closed.
		return fmt.Errorf("%w: isolation level %s is not supported", ErrTransactionsUnsupported, stdsql.IsolationLevel(opts.Isolation))
	}

	startedAt := time.Now().UnixMicro()
	tx, err := c.connector.mgr.BeginTransaction(txOpts)
	if err != nil {
		return err
	}
	c.activeTx = tx
	c.txStartMicros = startedAt
	c.inReadOnlyTx = opts.ReadOnly
	c.txManagedByDriver = true
	*dst = sqlTx{
		conn:     c,
		tx:       tx,
		readOnly: opts.ReadOnly,
	}
	return nil
}

func (c *sqlConn) beginMVCC(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx := &sqlTx{}
	if err := c.beginMVCCInto(ctx, opts, tx); err != nil {
		return nil, err
	}
	return tx, nil
}

func (c *sqlConn) execSQLTxnControl(ctx context.Context, kind sqlTxnControlKind, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: transaction control statement takes no arguments, got %d", ErrSyntax, len(args))
	}
	if c.txManagedByDriver {
		return nil, fmt.Errorf("%w: cannot execute SQL transaction control inside a driver-managed transaction", ErrTransactionsUnsupported)
	}

	switch kind {
	case sqlTxnControlBegin:
		if c.txAbortedByDeadlock {
			return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if c.activeTx != nil {
			return nil, fmt.Errorf("%w: nested transactions are not supported", ErrTransactionsUnsupported)
		}
		startedAt := time.Now().UnixMicro()
		tx, err := c.connector.mgr.BeginTransaction()
		if err != nil {
			return nil, err
		}
		c.activeTx = tx
		c.txStartMicros = startedAt
		c.inReadOnlyTx = false
		c.txManagedByDriver = false
		return driver.RowsAffected(0), nil

	case sqlTxnControlCommit:
		if c.txAbortedByDeadlock {
			c.txAbortedByDeadlock = false
			return nil, schemaErr("25P02", "current transaction is aborted due to deadlock, commands ignored until end of transaction block")
		}
		if c.activeTx == nil {
			return nil, fmt.Errorf("%w: COMMIT with no active transaction", ErrTransactionsUnsupported)
		}
		tx := c.activeTx
		defer releaseTxUpdateOpsLeases(tx)
		if err := c.commitActiveTx(ctx, tx); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case sqlTxnControlRollback:
		if c.txAbortedByDeadlock {
			c.txAbortedByDeadlock = false
			return driver.RowsAffected(0), nil
		}
		if c.activeTx == nil {
			return nil, fmt.Errorf("%w: ROLLBACK with no active transaction", ErrTransactionsUnsupported)
		}
		tx := c.activeTx
		defer releaseTxUpdateOpsLeases(tx)
		stagedRefs := c.detachTxStagedCreateRefs(tx)
		unlock := c.detachTxDDLUnlock()
		defer c.releaseAllXactAdvisoryLocks()
		c.clearActiveTx(tx)
		releaseTxDDLUnlock(unlock)
		if c.connector != nil {
			releaseStagedCreateRefs(c.connector.mgr, stagedRefs)
			cleanupRolledBackSerialSequencesWithContext(ctx, c.connector.mgr, tx)
		}
		if err := tx.Abort(); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	default:
		return nil, fmt.Errorf("%w: unknown transaction control statement", ErrSyntax)
	}
}

func (c *sqlConn) refreshReadCommittedSnapshot() error {
	if c.activeTx == nil || c.activeTx.Isolation() != collections.IsolationReadCommitted {
		return nil
	}
	if err := c.activeTx.RefreshSnapshot(); err != nil {
		return err
	}
	if hasTxMaterializers(c.activeTx) {
		var mgr *collections.CollectionManager
		if c.connector != nil {
			mgr = c.connector.mgr
		}
		if txMaterializersNeedRefresh(c.activeTx, captureTxMatBackendEpoch(mgr)) {
			closeTxMaterializers(c.activeTx)
		}
	}
	return nil
}

// --- Transactional DML ---

func (c *sqlConn) execDMLASTInTx(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Result, error) {
	return c.execDMLASTInTxCore(ctx, stmt, nil, false, args)
}

func (c *sqlConn) execDMLASTInTxParams(ctx context.Context, stmt Stmt, params []ParamValue) (driver.Result, error) {
	return c.execDMLASTInTxCore(ctx, stmt, params, true, nil)
}

func (c *sqlConn) execDMLASTInTxCore(ctx context.Context, stmt Stmt, params []ParamValue, useParams bool, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	switch stmt.(type) {
	case *TruncateTableStmt, *CreateMaterializedViewStmt, *RefreshMaterializedViewStmt, *DropMaterializedViewStmt, *CommentStmt, *CreateFunctionStmt, *DropFunctionStmt, *CreateTriggerStmt, *DropTriggerStmt, *CreateTypeStmt, *DropTypeStmt, *CreateDomainStmt, *DropDomainStmt, *AlterTypeAddValueStmt, *CreateSchemaStmt, *DropSchemaStmt:
		return nil, fmt.Errorf("%w: DDL statements are not permitted inside a transaction", ErrTransactionsUnsupported)
	}
	argCount := len(args)
	if useParams {
		argCount = len(params)
	}
	if expected := stmtNumParams(stmt); expected >= 0 && argCount != expected {
		return nil, fmt.Errorf("%w: expected %d statement arguments, got %d", ErrSyntax, expected, argCount)
	}
	var err error
	if !useParams {
		params, err = convertNamedValues(args)
		if err != nil {
			return nil, err
		}
	}
	if err := c.refreshReadCommittedSnapshot(); err != nil {
		return nil, err
	}

	switch s := stmt.(type) {
	case *CreateViewStmt:
		return c.writeViewInTx(ctx, s, nil)
	case *DropViewStmt:
		return c.writeViewInTx(ctx, nil, s)
	case *SetConstraintsStmt:
		return c.execSetConstraints(ctx, s)

	case *InsertStmt:
		s, err = rewriteInsertForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var res driver.Result
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			prevIns, prevUpd := c.lastOnConflictInserted, c.lastOnConflictUpdated
			defer func() {
				c.lastOnConflictInserted, c.lastOnConflictUpdated = prevIns, prevUpd
			}()
			if len(s.Returning) > 0 {
				insStmt, _, mErr := c.materializeInsertSelectForTriggersInTx(ctx, s, params)
				if mErr != nil {
					return mErr
				}
				if err := c.fireInsertBeforeTriggersInTx(ctx, insStmt, int64(len(insStmt.Rows))); err != nil {
					return err
				}
				rows, err := c.execInsertReturningInTx(ctx, insStmt, params)
				if err != nil {
					return err
				}
				n, err := countAndCloseReturningRows(rows)
				if err != nil {
					return err
				}
				if err := c.fireInsertAfterTriggersInTx(ctx, insStmt, n, c.lastOnConflictInserted, c.lastOnConflictUpdated); err != nil {
					return err
				}
				res = driver.RowsAffected(n)
				return nil
			}
			if isReservedInternalCollection(s.Table) {
				return fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", s.Table)
			}
			if err := c.acquireTxDDLReadLock(ctx); err != nil {
				return err
			}
			insStmt, selectColCount, sErr := c.materializeInsertSelectForTriggersInTx(ctx, s, params)
			if sErr != nil {
				return sErr
			}
			if err := c.fireInsertBeforeTriggersInTx(ctx, insStmt, int64(len(insStmt.Rows))); err != nil {
				return err
			}
			n, err := execInsertInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, insStmt, params, selectColCount)
			if err != nil {
				return err
			}
			if err := c.fireInsertAfterTriggersInTx(ctx, insStmt, n, c.lastOnConflictInserted, c.lastOnConflictUpdated); err != nil {
				return err
			}
			res = driver.RowsAffected(n)
			return nil
		})
		return res, err

	case *UpdateStmt:
		s, err = rewriteUpdateForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var updCols []string
		hasTrigs, trigErr := tableHasTriggersErr(c.connector.mgr, s.Table)
		if trigErr != nil {
			return nil, trigErr
		}
		if hasTrigs {
			updCols = updateAssignmentColumns(s.Assignments)
		}
		var res driver.Result
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			stmtCtx := ctx
			var capPF *preflightedChildUpdate
			var capPartMap map[string]*preflightedChildUpdate
			var capPartTotal int64
			partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table)
			if pErr == nil && isPart {
				if err := c.fireStmtOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols); err != nil {
					return err
				}
				var capErr error
				capPartMap, capPartTotal, capErr = capturePartitionedUpdateForParentBeforeTriggers(ctx, c, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, partMeta, s, updCols, params, c.connector.cfg.queryOpts, c.txTableLoader())
				if capErr != nil {
					return capErr
				}
			} else if pErr == nil {
				if err := c.fireStmtOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols); err != nil {
					return err
				}
				var capErr error
				capPF, capErr = captureChildUpdateForBeforeTriggers(ctx, c, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, s, updCols, params, c.connector.cfg.queryOpts, c.txTableLoader())
				if capErr != nil {
					return capErr
				}
			}
			if capPartMap != nil {
				stmtCtx = withPreflightedChildUpdateMap(ctx, s.Table, capPartMap)
				if err := c.fireRowOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols, capPartTotal); err != nil {
					return err
				}
			} else if capPF != nil {
				stmtCtx = withPreflightedChildUpdate(ctx, capPF)
				if err := c.fireRowOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols, int64(len(capPF.matchedIDs))); err != nil {
					return err
				}
			} else if err := c.fireBeforeRowOnlyMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventUpdate, updCols, s.From, s.FromJoins, s.Where, params, 0); err != nil {
				return err
			}
			if len(s.Returning) > 0 {
				rows, err := c.execUpdateReturningInTx(stmtCtx, s, params)
				if err != nil {
					return err
				}
				n, err := countAndCloseReturningRows(rows)
				if err != nil {
					return err
				}
				if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updCols, n); err != nil {
					return err
				}
				if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr == nil && isPart {
					if err := validatePartitionedUpdateBoundsAfterParentAfterTrigger(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, partMeta, s, updCols, params, c.effectiveQueryOptsWithCtx(ctx)); err != nil {
						return err
					}
				}
				res = driver.RowsAffected(n)
				return nil
			}
			if isReservedInternalCollection(s.Table) {
				return fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", s.Table)
			}
			if err := c.acquireTxDDLReadLock(ctx); err != nil {
				return err
			}
			n, err := execUpdateInTx(stmtCtx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, s, params, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return err
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updCols, n); err != nil {
				return err
			}
			if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr == nil && isPart {
				if err := validatePartitionedUpdateBoundsAfterParentAfterTrigger(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, partMeta, s, updCols, params, c.effectiveQueryOptsWithCtx(ctx)); err != nil {
					return err
				}
			}
			res = driver.RowsAffected(n)
			return nil
		})
		return res, err

	case *DeleteStmt:
		s, err = rewriteDeleteForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var res driver.Result
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			if err := c.fireBeforeMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventDelete, nil, s.Using, s.UsingJoins, s.Where, params, 0); err != nil {
				return err
			}
			if len(s.Returning) > 0 {
				rows, err := c.execDeleteReturningInTx(ctx, s, params)
				if err != nil {
					return err
				}
				n, err := countAndCloseReturningRows(rows)
				if err != nil {
					return err
				}
				if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventDelete, nil, n); err != nil {
					return err
				}
				res = driver.RowsAffected(n)
				return nil
			}
			if isReservedInternalCollection(s.Table) {
				return fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", s.Table)
			}
			if err := c.acquireTxDDLReadLock(ctx); err != nil {
				return err
			}
			n, err := execDeleteInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, s, params, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return err
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventDelete, nil, n); err != nil {
				return err
			}
			res = driver.RowsAffected(n)
			return nil
		})
		return res, err

	case *CreateTableStmt:
		return c.execCreateTableInTx(ctx, s, params)

	case *DropTableStmt:
		return c.execDropTableInTx(ctx, s)

	case *CreateIndexStmt:
		return c.execCreateIndexInTx(ctx, s)

	case *DropIndexStmt:
		return c.execDropIndexInTx(ctx, s)

	case *AlterTableAddColumnStmt:
		return c.execAlterTableAddColumnInTx(ctx, s)

	case *AlterTableStmt:
		return c.execAlterTableInTx(ctx, s)

	default:
		return nil, fmt.Errorf("%w: Exec requires INSERT, UPDATE, DELETE, CREATE, or DROP", ErrSyntax)
	}
}

func (c *sqlConn) materializeSelectForInsertInTx(
	ctx context.Context,
	sel *SelectStmt,
	params []ParamValue,
) (int, [][]query.Value, error) {
	nCols, rows, _, err := c.materializeSelectForInsertInTxWithJSONCols(ctx, sel, params)
	return nCols, rows, err
}

func (c *sqlConn) materializeSelectForInsertInTxWithJSONCols(
	ctx context.Context,
	sel *SelectStmt,
	params []ParamValue,
) (int, [][]query.Value, []bool, error) {
	if sel.Explain {
		return 0, nil, nil, fmt.Errorf("%w: EXPLAIN is not allowed in INSERT INTO ... SELECT", ErrUnsupportedSQL)
	}
	var rows driver.Rows
	var qErr error
	selIsPart, pErr := selectInvolvesPartitionedParent(c.connector.mgr, sel)
	if pErr != nil {
		return 0, nil, nil, pErr
	}
	if sel.HasExtended || selIsPart || sel.From.Name == "" || selectNeedsSession(sel) || selectHasSessionDomainCastCtx(ctx, sel) || sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil ||
		resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.From.Name) ||
		(sel.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.Join.Table)) {
		rows, qErr = c.execExtendedSelectInTx(ctx, sel, params)
	} else {
		if meta, metaErr := c.activeTx.MetaView(sel.From.Name); metaErr != nil {
			if errors.Is(metaErr, collections.ErrCollectionNotFound) {
				if _, isView, vErr := lookupView(ctx, c.connector.mgr, sel.From.Name); vErr == nil && isView {
					rows, qErr = c.execExtendedSelectInTx(ctx, sel, params)
				} else {
					return 0, nil, nil, metaErr
				}
			} else {
				return 0, nil, nil, metaErr
			}
		} else if selectHasMixedJSONWithLookup(sel, meta, func(name string) (collections.CollectionMeta, bool) {
			jm, jErr := c.activeTx.MetaView(name)
			if jErr != nil {
				return collections.CollectionMeta{}, false
			}
			return jm, true
		}) {
			rows, qErr = c.execExtendedSelectInTx(ctx, sel, params)
		} else {
			col := openCollectionSharedOptionalInTx(c.connector.mgr, c.activeTx, sel.From.Name)
			cs, res, releaseValues, err := executeSelectInTxWithPool(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, params, c.effectiveQueryOptsWithCtx(ctx), true)
			if err != nil {
				if releaseValues != nil {
					releaseValues()
				}
				return 0, nil, nil, err
			}
			rows = newQueryRowsPooled(cs, res, releaseValues)
		}
	}
	if qErr != nil {
		return 0, nil, nil, qErr
	}
	jsonCols := driverRowsJSONCols(rows)
	nCols, vals, err := drainDriverRowsToQueryValues(rows)
	if err != nil {
		return 0, nil, nil, err
	}
	return nCols, vals, jsonCols, nil
}

func (c *sqlConn) execInsertReturningInTx(
	ctx context.Context,
	stmt *InsertStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if stmt.OnConflict != nil {
		if isPartitionedParentTable(c.connector.mgr, stmt.Table) {
			return nil, fmt.Errorf("%w: INSERT ... ON CONFLICT on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
		}
		return c.execInsertOnConflictReturningInTx(ctx, stmt, params)
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	budget := newMemBudget(c.effectiveQueryOptsWithCtx(ctx))
	budget.needRawBSON = selectItemsNeedRawBSON(stmt.Returning)
	selectColCount := -1
	effectiveStmt := stmt
	if stmt.Select != nil {
		colCount, selRows, jsonCols, err := c.materializeSelectForInsertInTxWithJSONCols(ctx, stmt.Select, params)
		if err != nil {
			return nil, err
		}
		selectColCount = colCount
		copied := *stmt
		copied.Select = nil
		copied.Rows = valuesToLiteralExprRowsWithJSONCols(selRows, jsonCols)
		effectiveStmt = &copied
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, effectiveStmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return c.execPartitionedInsertReturningInTx(ctx, partMeta, effectiveStmt, selectColCount, params)
	}
	meta, err := c.activeTx.MetaView(effectiveStmt.Table)
	if err != nil {
		return nil, err
	}
	col := openCollectionSharedOptionalInTx(c.connector.mgr, c.activeTx, effectiveStmt.Table)
	format := docFormatForTx(col, meta)
	dbName := DatabaseNameFromContext(ctx)
	if err := prevalidateReturningProjection(meta, effectiveStmt.Table, dbName, effectiveStmt.Returning, params); err != nil {
		return nil, err
	}

	if len(effectiveStmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return nil, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", effectiveStmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", effectiveStmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range effectiveStmt.Rows {
			if len(row) > len(schemaCols) {
				return nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", effectiveStmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *effectiveStmt
		copied.Columns = schemaCols
		copied.ColumnsQuoted = allTrueSlice(len(schemaCols))
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(effectiveStmt.Columns) {
		return nil, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(effectiveStmt.Columns))
	}

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, effectiveStmt)
	if err != nil {
		return nil, err
	}
	if len(effectiveStmt.Rows) == 0 {
		emptyTbl := buildEmptyReturningMemTable(meta, effectiveStmt.Table, dbName)
		emptyTbl.sessionLookup = SessionParamLookupFromContext(ctx)
		emptyTbl.catalogCtx = ctx
		return projectReturningMemTable(emptyTbl, effectiveStmt.Returning, params, budget)
	}

	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return nil, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, effectiveStmt.Columns[docColIdx], effectiveStmt.Table)
		}
		ids, rowValues, rowLease, err := prepareInsertRowSchemaCore(c.withStagedSerialCtx(ctx, c.activeTx, effectiveStmt.Table), c.connector.mgr, col, meta.Options.RowSchema, effectiveStmt, params, idColIdx, true)
		if err != nil {
			return nil, err
		}
		defer rowLease.release()
		src, err := buildReturningMemTableFromRowSchema(effectiveStmt.Table, meta.Options.RowSchema, ids, rowValues, dbName, budget)
		if err != nil {
			return nil, err
		}
		src.sessionLookup = SessionParamLookupFromContext(ctx)
		src.catalogCtx = ctx
		rows, err := projectReturningMemTable(src, effectiveStmt.Returning, params, budget)
		if err != nil {
			return nil, err
		}
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(meta.Options.RowSchema, rowValues, format)
		if err != nil {
			return nil, err
		}
		if err := precheckTxInsertIDs(ctx, c.activeTx, effectiveStmt.Table, ids); err != nil {
			return nil, err
		}
		if len(meta.Options.RowSchema.CheckConstraints) > 0 {
			for _, rv := range rowValues {
				if err := validateCheckConstraintsOnRowValuesContext(ctx, effectiveStmt.Table, meta.Options.RowSchema, rv); err != nil {
					return nil, err
				}
			}
		}
		runInsert := func() error {
			if len(ids) > 8 {
				c.activeTx.ReserveStagedWrites(effectiveStmt.Table, len(ids))
			}
			var stagedSlab stagedTemplateJSONSlab
			if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > 0 {
				if len(ids) == 1 {
					if err := ctx.Err(); err != nil {
						return err
					}
					if _, err := c.activeTx.Insert(effectiveStmt.Table, ids[0], docs[0]); err != nil {
						return err
					}
					c.setStagedTemplateJSON(effectiveStmt.Table, ids[0], rawJSONs[0])
					if len(meta.Options.RowSchema.ForeignKeys) > 0 {
						tuple := rowValuesToQueryTuple(meta.Options.RowSchema, rowValues[0])
						if err := c.validateChildFKsOnTupleInTx(ctx, c.activeTx, effectiveStmt.Table, meta.Options.RowSchema, tuple); err != nil {
							return err
						}
					}
					return nil
				}
				if len(ids) > connStagedJSONMaxRetainedTableLen {
					c.stagedTemplateJSONOversized = true
				}
				stagedBytes := 0
				for i := 0; i < len(ids) && i < len(rawJSONs); i++ {
					if sz := len(rawJSONs[i]); sz > 0 && sz <= stagedTemplateJSONDirectMinBytes && stagedBytes <= stagedTemplateJSONChunkMaxBytes {
						stagedBytes += sz
					}
				}
				stagedSlab = newStagedTemplateJSONSlab(len(ids), stagedBytes)
			}
			for i := range ids {
				if err := ctx.Err(); err != nil {
					rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
					return err
				}
				if _, err := c.activeTx.Insert(effectiveStmt.Table, ids[i], docs[i]); err != nil {
					rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
					return err
				}
				if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > i {
					stagedSlab.set(&c.stagedTemplateJSON, effectiveStmt.Table, ids[i], rawJSONs[i], len(ids))
					c.noteStagedTemplateJSONLen(effectiveStmt.Table, len(ids))
				}
			}
			if len(meta.Options.RowSchema.ForeignKeys) > 0 {
				for _, rv := range rowValues {
					tuple := rowValuesToQueryTuple(meta.Options.RowSchema, rv)
					if err := c.validateChildFKsOnTupleInTx(ctx, c.activeTx, effectiveStmt.Table, meta.Options.RowSchema, tuple); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if len(meta.Options.RowSchema.ForeignKeys) > 0 {
			if err := c.withStmtSavepoint(runInsert); err != nil {
				return nil, err
			}
		} else if err := runInsert(); err != nil {
			return nil, err
		}
		if format == collections.DocumentFormatTemplateV1 && col != nil {
			c.invalidateTxMaterializer(c.activeTx, col)
		}
		return rows, nil
	}

	if err := docConstraintsRejectRawDoc(meta, effectiveStmt, docColIdx); err != nil {
		return nil, err
	}

	ids, docs, err := prepareInsertDocsWithMeta(c.withStagedSerialCtx(ctx, c.activeTx, effectiveStmt.Table), c.connector.mgr, col, meta, effectiveStmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return nil, err
	}
	for i := range ids {
		if len(ids[i]) == 0 {
			ids[i] = []byte(bson.NewObjectID().Hex())
		}
	}
	rawFmt := format
	if rawFmt == collections.DocumentFormatTemplateV1 {
		rawFmt = collections.DocumentFormatJSON
	}
	src, err := buildReturningMemTableFromRawDocs(meta, effectiveStmt.Table, ids, docs, rawFmt, dbName, budget)
	if err != nil {
		return nil, err
	}
	src.sessionLookup = SessionParamLookupFromContext(ctx)
	src.catalogCtx = ctx
	rows, err := projectReturningMemTable(src, effectiveStmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	var rawJSONs [][]byte
	if format == collections.DocumentFormatTemplateV1 {
		rawJSONs = make([][]byte, len(docs))
		for i, rawJSON := range docs {
			rawJSONs[i] = rawJSON
			var enc collections.TemplateV1Encoder
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return nil, err
			}
			docs[i] = b
		}
	}
	if err := precheckTxInsertIDs(ctx, c.activeTx, effectiveStmt.Table, ids); err != nil {
		return nil, err
	}
	if len(ids) > 8 {
		c.activeTx.ReserveStagedWrites(effectiveStmt.Table, len(ids))
	}
	var docStagedSlab stagedTemplateJSONSlab
	if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > 0 {
		if len(ids) > connStagedJSONMaxRetainedTableLen {
			c.stagedTemplateJSONOversized = true
		}
		stagedBytes := 0
		for i := 0; i < len(ids) && i < len(rawJSONs); i++ {
			if sz := len(rawJSONs[i]); sz > 0 && sz <= stagedTemplateJSONDirectMinBytes && stagedBytes <= stagedTemplateJSONChunkMaxBytes {
				stagedBytes += sz
			}
		}
		docStagedSlab = newStagedTemplateJSONSlab(len(ids), stagedBytes)
	}
	for i := range ids {
		if err := ctx.Err(); err != nil {
			rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
			return nil, err
		}
		if _, err := c.activeTx.Insert(effectiveStmt.Table, ids[i], docs[i]); err != nil {
			rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
			return nil, err
		}
		if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > i {
			docStagedSlab.set(&c.stagedTemplateJSON, effectiveStmt.Table, ids[i], rawJSONs[i], len(ids))
			c.noteStagedTemplateJSONLen(effectiveStmt.Table, len(ids))
		}
	}
	return rows, nil
}

func (c *sqlConn) execUpdateReturningInTx(
	ctx context.Context,
	stmt *UpdateStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, stmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return c.execPartitionedUpdateReturningInTx(ctx, partMeta, stmt, params)
	}
	meta, err := c.activeTx.MetaView(stmt.Table)
	if err != nil {
		return nil, err
	}
	ctx = c.withStagedSerialCtx(ctx, c.activeTx, stmt.Table)
	if meta.Options.RowSchema == nil {
		if err := docConstraintsRejectPKUpdate(meta.Options.DocumentConstraints, stmt.Table, stmt.Assignments); err != nil {
			return nil, err
		}
	}
	col := openCollectionSharedOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
	format := docFormatForTx(col, meta)
	qOpts := c.effectiveQueryOptsWithCtx(ctx)
	budget := newMemBudget(qOpts)
	budget.needRawBSON = dmlNeedsRawBSON(stmt.Assignments, stmt.Where, stmt.Returning)

	rcLock := shouldRCLockDML(ctx, c.activeTx, stmt.Table)
	var lockTracker *pooledStmtRowLockTracker
	if rcLock {
		lockTracker = acquirePooledStmtRowLockTracker(c.activeTx, stmt.Table)
		defer releasePooledStmtRowLockTracker(lockTracker)
	}

	var (
		ids        [][]byte
		singleOps  []compiledUpdateOp
		perRowOps  [][]compiledUpdateOp
		joinRes    *multiDMLJoinResult
		rowIndices []int
	)
	if stmt.From != nil {
		if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil {
			ctx = withoutPreflightedChildUpdate(ctx)
			if !rcLock {
				joinRes = pf.joinRes
				perRowOps = pf.perRowOps
				ids = pf.matchedIDs
			}
		}
		if joinRes == nil {
			// Under READ COMMITTED, never reuse preflighted joinRes/perRowOps
			// captured before row locks were acquired: re-run the locked join
			// and recompute SET ops and RETURNING FROM-row alignment from the
			// refreshed rows.
			var err error
			rlsEnabled := (col != nil && col.RLSPolicy().Enabled) || (col == nil && c.connector.mgr != nil && c.connector.mgr.CollectionRLSPolicy(stmt.Table).Enabled)
			joinCtx := ctx
			if !rlsEnabled && !dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Assignments, stmt.Where, stmt.Returning, tableHasTriggers(c.connector.mgr, stmt.Table)) {
				joinCtx = withMultiDMLTargetOmitDocOnly(ctx)
			}
			joinRes, budget, _, err = evalMultiDMLJoinWithRCLock(joinCtx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, rcLock, lockTracker.raw(), dmlNeedsRawBSON(stmt.Assignments, stmt.Where, stmt.Returning))
			if err != nil {
				return nil, err
			}
			perRowOps, err = evalMultiUpdateOpsWithMeta(joinRes, stmt.Assignments, params, meta.Options.RowSchema, meta)
			if err != nil {
				return nil, err
			}
			ids = joinRes.matchedIDs
		}
		for _, rowOps := range perRowOps {
			if err := validateUpdateOpsEnumColumns(ctx, c.connector.mgr, stmt.Table, rowOps); err != nil {
				return nil, err
			}
		}
	} else {
		if err := prevalidateReturningProjectionWithAlias(meta, stmt.Table, stmt.Alias, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
			return nil, err
		}
		if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil {
			ctx = withoutPreflightedChildUpdate(ctx)
			perRowOps = pf.perRowOps
			ids = pf.matchedIDs
			if rcLock && len(ids) > 0 {
				var keepIdx []int
				ids, keepIdx, err = lockAndReevalIDsInTx(ctx, col, c.activeTx, meta, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts, false, ids, lockTracker.raw())
				if err != nil {
					return nil, err
				}
				perRowOps = filterPerRowOpsByIndex(perRowOps, keepIdx)
			}
		} else {
			ctx = ensureColumnDefaultStatementCtx(ctx)
			var err error
			var singleOpsStack [4]compiledUpdateOp
			singleOps, err = compileUpdateOpsWithMetaInto(singleOpsStack[:0], ctx, stmt.Assignments, params, meta.Options.RowSchema, meta, c.connector.mgr, stmt.Table)
			if err != nil {
				return nil, err
			}
			ids, err = resolveAndLockDMLIDsInTx(ctx, col, c.connector.mgr, c.activeTx, meta, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts, rcLock, lockTracker.raw())
			if err != nil {
				return nil, err
			}
		}
	}

	type pendingTxUpdate struct {
		id          []byte
		newID       []byte
		original    []byte
		replacement []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		newRawJSON  []byte
		changed     bool
	}
	pending := make([]pendingTxUpdate, 0, len(ids))
	matchedIDs := make([][]byte, 0, len(ids))
	postDocs := make([][]byte, 0, len(ids))
	if joinRes != nil {
		rowIndices = make([]int, 0, len(ids))
	}
	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cur, found, err := c.activeTx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		rowOps := singleOps
		if perRowOps != nil {
			rowOps = perRowOps[i]
		}
		if format == collections.DocumentFormatTemplateV1 && col != nil && mat == nil {
			mat, err = col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
		}
		stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, id)
		repl, patchedJSON, changed, err := patchDocBytesWithGeneratedColsMat(ctx, c.connector.mgr, col, meta.Options.RowSchema, stmt.Table, id, format, cur, stagedRaw, hasStagedRaw, rowOps, mat)
		if err != nil {
			return nil, err
		}
		if changed {
			if err := validateDomainIncOpsOnTxDocWithDC(ctx, c.connector.mgr, col, meta.Options.RowSchema, meta.Options.DocumentConstraints, stmt.Table, id, format, repl, patchedJSON, rowOps); err != nil {
				return nil, err
			}
		}
		newID := id
		if updateAssignmentsTouchPrimaryKey(meta.Options.RowSchema, meta.Options.DocumentConstraints, stmt.Assignments) && changed && meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			nt, err := extractSchemaTupleFromTxDoc(col, format, repl, patchedJSON, len(patchedJSON) > 0, id, schema)
			if err != nil {
				return nil, err
			}
			pkCol, pkIdx, ok := rowSchemaPKColWithIndex(schema)
			if !ok {
				return nil, fmt.Errorf("%w: primary key column not found on %q", ErrUnsupportedSQL, stmt.Table)
			}
			if nt[pkIdx].IsNullOrMissing() {
				return nil, fmt.Errorf("treedb/sql: primary key column %q cannot be NULL", pkCol.Name)
			}
			rv, err := queryValueToRowValue(nt[pkIdx], pkCol.Type)
			if err != nil {
				return nil, err
			}
			newID, err = EncodeRowPrimaryKeyID(pkCol, rv)
			if err != nil {
				return nil, err
			}
		}
		retainedBytes := int64(len(id)) + int64(len(cur)) + int64(len(stagedRaw)) + int64(unsafe.Sizeof(pendingTxUpdate{})) + 24
		if changed {
			retainedBytes += int64(len(repl)) + int64(len(patchedJSON))
			if !bytes.Equal(id, newID) {
				retainedBytes += int64(len(newID))
			}
		}
		if err := budget.addBytes(retainedBytes); err != nil {
			return nil, err
		}
		postDoc := cur
		if changed {
			postDoc = repl
			if format == collections.DocumentFormatTemplateV1 && col == nil && len(patchedJSON) > 0 {
				postDoc = patchedJSON
			}
		} else if format == collections.DocumentFormatTemplateV1 && col == nil && hasStagedRaw && len(stagedRaw) > 0 {
			postDoc = stagedRaw
		}
		pending = append(pending, pendingTxUpdate{
			id:          id,
			newID:       newID,
			original:    cur,
			replacement: repl,
			prevRawJSON: stagedRaw,
			hadPrevRaw:  hasStagedRaw,
			newRawJSON:  patchedJSON,
			changed:     changed,
		})
		matchedIDs = append(matchedIDs, newID)
		postDocs = append(postDocs, postDoc)
		if joinRes != nil {
			rowIndices = append(rowIndices, i)
		}
	}

	// Build and project RETURNING rows BEFORE staging any tx mutations so
	// memory-budget, partition-bounds, or runtime expression errors leave zero
	// partial writes.
	src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, postDocs, format, budget)
	if err != nil {
		return nil, err
	}
	if guard := childPartitionBoundsGuardFromCtx(ctx, stmt.Table); guard != nil {
		if err := validateChildPartitionTableRowsBounds(guard.partMeta, guard.colTypes, guard.childName, src); err != nil {
			return nil, err
		}
	}
	if joinRes != nil {
		src = attachFromColsForReturning(src, stmt.Table, stmt.Alias, joinRes, rowIndices)
	} else {
		registerReturningTableAlias(src, stmt.Alias)
	}
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	rollbackUpdates := func(limit int) {
		restoreSlab := newStagedTemplateJSONSlab(limit, 0)
		for j := limit - 1; j >= 0; j-- {
			if pending[j].changed {
				_, _ = c.activeTx.Replace(stmt.Table, pending[j].id, pending[j].original)
				if format == collections.DocumentFormatTemplateV1 {
					if pending[j].hadPrevRaw {
						restoreSlab.set(&c.stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON, limit)
					} else {
						deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pending[j].id)
					}
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hasConstraints := c.tableHasConstraintsInTx(c.activeTx, stmt.Table, true)
	touchesPK := updateAssignmentsTouchPrimaryKey(meta.Options.RowSchema, meta.Options.DocumentConstraints, stmt.Assignments)
	var (
		oldTuples [][]query.Value
		newTuples [][]query.Value
	)
	constraintSchema := docConstraintsAsTempRowSchema(meta)
	if hasConstraints && constraintSchema != nil {
		oldTuples = make([][]query.Value, len(pending))
		newTuples = make([][]query.Value, len(pending))
		for i, pu := range pending {
			ot, err := extractSchemaTupleFromTxDoc(col, format, pu.original, pu.prevRawJSON, pu.hadPrevRaw, pu.id, constraintSchema)
			if err != nil {
				return nil, err
			}
			oldTuples[i] = ot
			if pu.changed {
				nt, err := extractSchemaTupleFromTxDoc(col, format, pu.replacement, pu.newRawJSON, len(pu.newRawJSON) > 0, pu.newID, constraintSchema)
				if err != nil {
					return nil, err
				}
				if err := validateCheckConstraintsOnTupleContext(ctx, stmt.Table, constraintSchema, nt); err != nil {
					return nil, err
				}
				newTuples[i] = nt
			} else {
				if err := validateCheckConstraintsOnTupleContext(ctx, stmt.Table, constraintSchema, ot); err != nil {
					return nil, err
				}
				newTuples[i] = ot
			}
		}
	}
	runUpdate := func() error {
		if len(pending) > 8 {
			c.activeTx.ReserveStagedWrites(stmt.Table, len(pending))
		}
		var stagedSlab stagedTemplateJSONSlab
		if format == collections.DocumentFormatTemplateV1 && len(pending) > 0 {
			stagedCount := 0
			stagedBytes := 0
			for _, pu := range pending {
				if pu.changed && len(pu.newRawJSON) > 0 {
					stagedCount++
					if len(pu.newRawJSON) <= stagedTemplateJSONDirectMinBytes && stagedBytes <= stagedTemplateJSONChunkMaxBytes {
						stagedBytes += len(pu.newRawJSON)
					}
				}
			}
			stagedSlab = newStagedTemplateJSONSlab(stagedCount, stagedBytes)
		}
		if touchesPK {
			for _, pu := range pending {
				if pu.changed && string(pu.newID) != string(pu.id) {
					if _, err := c.activeTx.Delete(stmt.Table, pu.id); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pu.id)
					}
				}
			}
		}
		for i, pu := range pending {
			if pu.changed {
				if touchesPK && string(pu.newID) != string(pu.id) {
					if _, err := c.activeTx.Insert(stmt.Table, pu.newID, pu.replacement); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						if len(pu.newRawJSON) > 0 {
							stagedSlab.set(&c.stagedTemplateJSON, stmt.Table, pu.newID, pu.newRawJSON, len(pending))
							c.noteStagedTemplateJSONLen(stmt.Table, len(pending))
						} else {
							deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pu.newID)
						}
					}
				} else {
					if _, err := c.activeTx.Replace(stmt.Table, pu.id, pu.replacement); err != nil {
						rollbackUpdates(i)
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						if len(pu.newRawJSON) > 0 {
							stagedSlab.set(&c.stagedTemplateJSON, stmt.Table, pu.id, pu.newRawJSON, len(pending))
							c.noteStagedTemplateJSONLen(stmt.Table, len(pending))
						} else {
							deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pu.id)
						}
					}
				}
			}
		}
		if hasConstraints && constraintSchema != nil {
			var parentChanges []parentRowChange
			for i := range pending {
				if err := c.validateChildFKsOnTupleInTx(ctx, c.activeTx, stmt.Table, constraintSchema, newTuples[i]); err != nil {
					return err
				}
				if pending[i].changed {
					parentChanges = append(parentChanges, parentRowChange{oldTuple: oldTuples[i], newTuple: newTuples[i]})
				}
			}
			if len(parentChanges) > 0 {
				if err := c.enforceParentUpdateFKsInTx(ctx, c.activeTx, stmt.Table, constraintSchema, parentChanges, nil); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if hasConstraints || touchesPK {
		if err := c.withStmtSavepoint(runUpdate); err != nil {
			return nil, err
		}
	} else if err := runUpdate(); err != nil {
		return nil, err
	}
	lockTracker.commit()
	return rows, nil
}

func (c *sqlConn) execDeleteReturningInTx(
	ctx context.Context,
	stmt *DeleteStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, stmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return c.execPartitionedDeleteReturningInTx(ctx, partMeta, stmt, params)
	}
	meta, err := c.activeTx.MetaView(stmt.Table)
	if err != nil {
		return nil, err
	}
	col := openCollectionSharedOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
	format := docFormatForTx(col, meta)
	qOpts := c.effectiveQueryOptsWithCtx(ctx)
	budget := newMemBudget(qOpts)
	budget.needRawBSON = dmlNeedsRawBSON(nil, stmt.Where, stmt.Returning)

	rcLock := shouldRCLockDML(ctx, c.activeTx, stmt.Table)
	var lockTracker *pooledStmtRowLockTracker
	if rcLock {
		lockTracker = acquirePooledStmtRowLockTracker(c.activeTx, stmt.Table)
		defer releasePooledStmtRowLockTracker(lockTracker)
	}

	var (
		ids        [][]byte
		joinRes    *multiDMLJoinResult
		rowIndices []int
	)
	if stmt.Using != nil {
		var err error
		rlsEnabled := (col != nil && col.RLSPolicy().Enabled) || (col == nil && c.connector.mgr != nil && c.connector.mgr.CollectionRLSPolicy(stmt.Table).Enabled)
		joinCtx := ctx
		if !rlsEnabled && !dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.Using, stmt.UsingJoins, nil, stmt.Where, stmt.Returning, tableHasTriggers(c.connector.mgr, stmt.Table)) {
			joinCtx = withMultiDMLTargetOmitDocOnly(ctx)
		}
		joinRes, budget, _, err = evalMultiDMLJoinWithRCLock(joinCtx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, rcLock, lockTracker.raw(), dmlNeedsRawBSON(nil, stmt.Where, stmt.Returning))
		if err != nil {
			return nil, err
		}
		ids = joinRes.matchedIDs
	} else {
		if err := prevalidateReturningProjectionWithAlias(meta, stmt.Table, stmt.Alias, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
			return nil, err
		}
		ids, err = resolveAndLockDMLIDsInTx(ctx, col, c.connector.mgr, c.activeTx, meta, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts, rcLock, lockTracker.raw())
		if err != nil {
			return nil, err
		}
	}

	type pendingTxDelete struct {
		id          []byte
		original    []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		deleted     bool
	}
	pending := make([]pendingTxDelete, 0, len(ids))
	matchedIDs := make([][]byte, 0, len(ids))
	origDocs := make([][]byte, 0, len(ids))
	if joinRes != nil {
		rowIndices = make([]int, 0, len(ids))
	}
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cur, found, err := c.activeTx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if err := budget.addBytes(int64(len(id)) + 24); err != nil {
			return nil, err
		}
		prevRaw, hadPrev := lookupStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, id)
		pending = append(pending, pendingTxDelete{
			id:          id,
			original:    cur,
			prevRawJSON: prevRaw,
			hadPrevRaw:  hadPrev,
		})
		matchedIDs = append(matchedIDs, id)
		origDocs = append(origDocs, cur)
		if joinRes != nil {
			rowIndices = append(rowIndices, i)
		}
	}

	// Build and project RETURNING rows BEFORE staging any deletes so
	// memory-budget or runtime expression errors leave zero partial deletes.
	src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, origDocs, format, budget)
	if err != nil {
		return nil, err
	}
	if joinRes != nil {
		src = attachFromColsForReturning(src, stmt.Table, stmt.Alias, joinRes, rowIndices)
	} else {
		registerReturningTableAlias(src, stmt.Alias)
	}
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	rollbackDeletes := func(limit int) {
		restoreSlab := newStagedTemplateJSONSlab(limit, 0)
		for j := limit - 1; j >= 0; j-- {
			if pending[j].deleted {
				_, _ = c.activeTx.Insert(stmt.Table, pending[j].id, pending[j].original)
				if pending[j].hadPrevRaw {
					restoreSlab.set(&c.stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON, limit)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hasConstraints := c.tableHasConstraintsInTx(c.activeTx, stmt.Table, true)
	var deletedTuples [][]query.Value
	delConstraintSchema := docConstraintsAsTempRowSchema(meta)
	if hasConstraints && delConstraintSchema != nil && len(pending) > 0 {
		deletedTuples = make([][]query.Value, 0, len(pending))
		for _, pd := range pending {
			dt, err := extractSchemaTupleFromTxDoc(col, format, pd.original, pd.prevRawJSON, pd.hadPrevRaw, pd.id, delConstraintSchema)
			if err != nil {
				return nil, err
			}
			deletedTuples = append(deletedTuples, dt)
		}
	}
	runDelete := func() error {
		if len(pending) > 8 {
			c.activeTx.ReserveStagedWrites(stmt.Table, len(pending))
		}
		var actualDeleted [][]query.Value
		for i := range pending {
			deleted, err := c.activeTx.Delete(stmt.Table, pending[i].id)
			if err != nil {
				rollbackDeletes(i)
				return err
			}
			if deleted {
				pending[i].deleted = true
				deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pending[i].id)
				if i < len(deletedTuples) {
					actualDeleted = append(actualDeleted, deletedTuples[i])
				}
			}
		}
		if hasConstraints && delConstraintSchema != nil && len(actualDeleted) > 0 {
			if err := c.enforceParentDeleteFKsInTx(ctx, c.activeTx, stmt.Table, delConstraintSchema, actualDeleted, nil); err != nil {
				return err
			}
		}
		return nil
	}
	if hasConstraints {
		if err := c.withStmtSavepoint(runDelete); err != nil {
			return nil, err
		}
	} else if err := runDelete(); err != nil {
		return nil, err
	}
	lockTracker.commit()
	return rows, nil
}

func execInsertInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedInsertInTx(ctx, conn, mgr, tx, stagedTemplateJSON, partMeta, stmt, params, selectColCount)
	}
	if stmt.OnConflict != nil {
		return execInsertOnConflictInTx(ctx, conn, mgr, tx, stagedTemplateJSON, stmt, params, selectColCount)
	}
	meta, err := tx.MetaView(stmt.Table)
	if err != nil {
		return 0, err
	}
	col := openCollectionSharedOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)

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
	stmt = effectiveStmt

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, stmt)
	if err != nil {
		return 0, err
	}
	if len(stmt.Rows) == 0 {
		return 0, nil
	}

	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return 0, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, stmt.Columns[docColIdx], stmt.Table)
		}
		ids, rowValues, rowLease, err := prepareInsertRowSchemaCore(conn.withStagedSerialCtx(ctx, tx, stmt.Table), mgr, col, meta.Options.RowSchema, stmt, params, idColIdx, true)
		if err != nil {
			return 0, err
		}
		defer rowLease.release()
		docs, rawJSONs, encodeLease, err := encodeRowSchemaValuesForTxPooled(meta.Options.RowSchema, rowValues, format)
		if err != nil {
			return 0, err
		}
		defer encodeLease.release()
		hasChecks := len(meta.Options.RowSchema.CheckConstraints) > 0
		hasFKs := conn != nil && len(meta.Options.RowSchema.ForeignKeys) > 0
		setAllStagedJSON := func() {
			if format == collections.DocumentFormatTemplateV1 && col != nil {
				conn.invalidateTxMaterializer(tx, col)
			}
			if format != collections.DocumentFormatTemplateV1 || len(rawJSONs) == 0 {
				return
			}
			if conn != nil && stagedTemplateJSON == &conn.stagedTemplateJSON {
				conn.setStagedTemplateJSONBatch(stmt.Table, ids, rawJSONs)
				return
			}
			setStagedTemplateJSONBatch(stagedTemplateJSON, stmt.Table, ids, rawJSONs)
		}
		if !hasChecks && !hasFKs {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if err := tx.InsertBatch(stmt.Table, ids, docs); err != nil {
				return 0, err
			}
			setAllStagedJSON()
			return int64(len(ids)), nil
		}
		if !hasFKs {
			// Without FKs, precheck PKs before CHECKs to preserve
			// PK-before-CHECK error precedence without taking a statement
			// savepoint (which clones st.writes/st.rebases/stagedTemplateJSON)
			// or leaving delete tombstones in st.writes on constraint failure.
			if err := precheckTxInsertIDs(ctx, tx, stmt.Table, ids); err != nil {
				return 0, err
			}
			if hasChecks {
				for _, rv := range rowValues {
					if err := validateCheckConstraintsOnRowValuesContext(ctx, stmt.Table, meta.Options.RowSchema, rv); err != nil {
						return 0, err
					}
				}
			}
			if err := tx.InsertBatch(stmt.Table, ids, docs); err != nil {
				return 0, err
			}
			setAllStagedJSON()
			return int64(len(ids)), nil
		}
		runInsert := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			// Stage via InsertBatch first so duplicate/existing-PK checks run
			// atomically before CHECK/FK validation (PK-before-CHECK precedence).
			if err := tx.InsertBatch(stmt.Table, ids, docs); err != nil {
				return err
			}
			setAllStagedJSON()
			if hasChecks {
				for _, rv := range rowValues {
					if err := validateCheckConstraintsOnRowValuesContext(ctx, stmt.Table, meta.Options.RowSchema, rv); err != nil {
						return err
					}
				}
			}
			if hasFKs {
				for _, rv := range rowValues {
					tuple := rowValuesToQueryTuple(meta.Options.RowSchema, rv)
					if err := conn.validateChildFKsOnTupleInTx(ctx, tx, stmt.Table, meta.Options.RowSchema, tuple); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if err := conn.withStmtSavepoint(runInsert); err != nil {
			return 0, err
		}
		return int64(len(ids)), nil
	}

	if err := docConstraintsRejectRawDoc(meta, stmt, docColIdx); err != nil {
		return 0, err
	}

	ids, docs, releaseInsertSlab, err := prepareInsertDocsWithMetaPooled(conn.withStagedSerialCtx(ctx, tx, stmt.Table), mgr, col, meta, stmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return 0, err
	}
	defer releaseInsertSlab()

	var rawJSONs [][]byte
	if format == collections.DocumentFormatTemplateV1 {
		rawJSONs = make([][]byte, len(docs))
		for i, rawJSON := range docs {
			rawJSONs[i] = rawJSON
			// Use a fresh encoder per staged document so every staged TD1I
			// carries its own template definition independently of later
			// in-transaction deletes/updates to earlier rows.
			var enc collections.TemplateV1Encoder
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return 0, err
			}
			docs[i] = b
		}
	}

	for i := range ids {
		if len(ids[i]) == 0 {
			ids[i] = []byte(bson.NewObjectID().Hex())
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := tx.InsertBatch(stmt.Table, ids, docs); err != nil {
		return 0, err
	}
	if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > 0 {
		if conn != nil && stagedTemplateJSON == &conn.stagedTemplateJSON {
			conn.setStagedTemplateJSONBatch(stmt.Table, ids, rawJSONs)
		} else {
			setStagedTemplateJSONBatch(stagedTemplateJSON, stmt.Table, ids, rawJSONs)
		}
	}
	return int64(len(ids)), nil
}

func precheckTxInsertIDs(ctx context.Context, tx *collections.Transaction, table string, ids [][]byte) error {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := string(id)
		if _, dup := seen[key]; dup {
			return collections.ErrDocumentExists
		}
		seen[key] = struct{}{}
		_, found, err := tx.GetInto(table, id, nil)
		if err != nil {
			return err
		}
		if found {
			return collections.ErrDocumentExists
		}
	}
	return nil
}

func rollbackStagedTxInserts(tx *collections.Transaction, stagedTemplateJSON map[string]map[string][]byte, table string, ids [][]byte) {
	for i := len(ids) - 1; i >= 0; i-- {
		_, _ = tx.Delete(table, ids[i])
		deleteStagedTemplateJSON(stagedTemplateJSON, table, ids[i])
	}
}

func encodeRowSchemaValuesForTx(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, error) {
	return encodeRowSchemaValuesFast(schema, rows, format)
}

func encodeRowSchemaValuesForTxPooled(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, *rowSchemaEncodeLease, error) {
	return encodeRowSchemaValuesFastPooled(schema, rows, format)
}

// sqlReadCommittedDeltaRebaseBatchHits counts multi-row READ COMMITTED UPDATE
// statements staged via Transaction.StageReadCommittedRebaseBatchIndexed.
var sqlReadCommittedDeltaRebaseBatchHits atomic.Int64

// sqlFilterGuardedJoinedFastPathHits counts filterGuardedCandidates calls
// resolved directly from joinRes.joinedTbl without calling tx.GetInto.
var sqlFilterGuardedJoinedFastPathHits atomic.Int64

// Test/diagnostic counters for commit-time RowFieldProjector and
// StoredDocumentJSONMaterializer reuse/refresh/cleanup in sqlRCRebaseBatchState.
var (
	sqlRCCommitRebaseProjectorOpens        atomic.Int64
	sqlRCCommitRebaseProjectorReuses       atomic.Int64
	sqlRCCommitRebaseProjectorRefreshes    atomic.Int64
	sqlRCCommitRebaseProjectorCloses       atomic.Int64
	sqlRCCommitRebaseMaterializerOpens     atomic.Int64
	sqlRCCommitRebaseMaterializerReuses    atomic.Int64
	sqlRCCommitRebaseMaterializerRefreshes atomic.Int64
	sqlRCCommitRebaseMaterializerCloses    atomic.Int64
)

type sqlSingleUpdateScratch struct {
	dst    []byte
	pkBuf  [16]byte
	opsBuf [4]compiledUpdateOp
}

var sqlSingleUpdateScratchPool = sync.Pool{
	New: func() any {
		return &sqlSingleUpdateScratch{
			dst: make([]byte, 0, 512),
		}
	},
}

func acquireSQLSingleUpdateScratch() *sqlSingleUpdateScratch {
	return sqlSingleUpdateScratchPool.Get().(*sqlSingleUpdateScratch)
}

func releaseSQLSingleUpdateScratch(s *sqlSingleUpdateScratch) {
	if s == nil {
		return
	}
	clear(s.opsBuf[:])
	if cap(s.dst) > sqlPatchDocSlabChunkBytes {
		s.dst = make([]byte, 0, 512)
	} else {
		s.dst = s.dst[:0]
	}
	sqlSingleUpdateScratchPool.Put(s)
}

var sqlSinglePatchDstPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

func acquireSQLSinglePatchDst() *[]byte {
	return sqlSinglePatchDstPool.Get().(*[]byte)
}

func releaseSQLSinglePatchDst(p *[]byte) {
	if p == nil {
		return
	}
	b := *p
	if cap(b) > sqlPatchDocSlabChunkBytes {
		return
	}
	*p = b[:0]
	sqlSinglePatchDstPool.Put(p)
}

var txPointPKBufPool = sync.Pool{
	New: func() any {
		return new([16]byte)
	},
}

const (
	sqlPatchDocSlabMinBytes           = 4 << 10  // 4 KiB initial multi-row slab chunk
	sqlPatchDocSlabChunkBytes         = 64 << 10 // 64 KiB max staging chunk
	sqlPatchDocSlabDirectMinBytes     = 8 << 10  // docs > 8 KiB allocate directly
	sqlUpdateCurBufMaxRetainBytes     = 1 << 20  // 1 MiB max retained GetInto scratch
	sqlPatchDocSlabStrongPoolMaxBytes = 16 << 20 // 16 MiB global GC-surviving cap across all 5 chunk classes
)

// sqlPatchDocSlabStrongPool caches pointer-free 4/8/16/32/64 KiB *[]byte slab
// chunks in a bounded GC-surviving freelist fronting sqlPatchDocSlabPools.
// Chunks returned once the 16 MiB global cap is full spill to sync.Pool.
type sqlPatchDocSlabStrongPool struct {
	mu         sync.Mutex
	totalBytes int
	buckets    [5][]*[]byte
}

var (
	sqlPatchDocSlabStrongPools sqlPatchDocSlabStrongPool
	sqlPatchDocSlabPools       [5]sync.Pool
)

func (p *sqlPatchDocSlabStrongPool) get(bucket, capBytes int) *[]byte {
	p.mu.Lock()
	b := p.buckets[bucket]
	if n := len(b); n > 0 {
		chunk := b[n-1]
		b[n-1] = nil
		p.buckets[bucket] = b[:n-1]
		p.totalBytes -= capBytes
		p.mu.Unlock()
		if chunk != nil && cap(*chunk) == capBytes {
			*chunk = (*chunk)[:capBytes:capBytes]
			return chunk
		}
		return nil
	}
	p.mu.Unlock()
	return nil
}

func (p *sqlPatchDocSlabStrongPool) put(bucket, capBytes int, chunk *[]byte) bool {
	if chunk == nil || bucket < 0 || bucket >= len(p.buckets) || capBytes <= 0 || cap(*chunk) != capBytes {
		return false
	}
	p.mu.Lock()
	if capBytes > sqlPatchDocSlabStrongPoolMaxBytes-p.totalBytes {
		p.mu.Unlock()
		return false
	}
	p.buckets[bucket] = append(p.buckets[bucket], chunk)
	p.totalBytes += capBytes
	p.mu.Unlock()
	return true
}

func sqlPatchDocSlabPoolBucket(size int) (bucket int, capBytes int) {
	switch {
	case size <= 4<<10:
		return 0, 4 << 10
	case size <= 8<<10:
		return 1, 8 << 10
	case size <= 16<<10:
		return 2, 16 << 10
	case size <= 32<<10:
		return 3, 32 << 10
	default:
		return 4, sqlPatchDocSlabChunkBytes
	}
}

func acquireSQLPatchDocSlabChunk(size int) *[]byte {
	bucket, capBytes := sqlPatchDocSlabPoolBucket(size)
	if p := sqlPatchDocSlabStrongPools.get(bucket, capBytes); p != nil {
		return p
	}
	if v := sqlPatchDocSlabPools[bucket].Get(); v != nil {
		if p := v.(*[]byte); p != nil && cap(*p) == capBytes {
			*p = (*p)[:capBytes:capBytes]
			return p
		}
	}
	b := make([]byte, capBytes)
	return &b
}

func releaseSQLPatchDocSlabChunk(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < sqlPatchDocSlabMinBytes || c > sqlPatchDocSlabChunkBytes || c&(c-1) != 0 {
		return
	}
	bucket, capBytes := sqlPatchDocSlabPoolBucket(c)
	if c != capBytes {
		return
	}
	*p = (*p)[:capBytes:capBytes]
	if sqlPatchDocSlabStrongPools.put(bucket, capBytes, p) {
		return
	}
	sqlPatchDocSlabPools[bucket].Put(p)
}

// sqlPatchDocSlab packs patched or original document bytes across multi-row
// DML statements into progressive 4 KiB..64 KiB chunks with 3-index slicing
// (chunk[start:end:end]) so downstream appends can never overwrite adjacent
// rows. Batches of <= 2 rows and documents larger than 8 KiB allocate directly
// without creating or disturbing slab chunks.
type sqlPatchDocSlab struct {
	singleOnly bool
	pooled     bool
	chunkCap   int
	chunk      []byte
	off        int
	owned0     *[]byte
	ownedMore  []*[]byte
}

func newSQLPatchDocSlab(expectedRows int) sqlPatchDocSlab {
	if expectedRows > 0 && expectedRows <= 2 {
		return sqlPatchDocSlab{singleOnly: true}
	}
	if expectedRows <= 0 {
		return sqlPatchDocSlab{}
	}
	capBytes := expectedRows * 256
	if capBytes < sqlPatchDocSlabMinBytes {
		capBytes = sqlPatchDocSlabMinBytes
	}
	if capBytes > sqlPatchDocSlabChunkBytes {
		capBytes = sqlPatchDocSlabChunkBytes
	}
	return sqlPatchDocSlab{chunkCap: capBytes}
}

func newPooledSQLPatchDocSlab(expectedRows int) sqlPatchDocSlab {
	s := newSQLPatchDocSlab(expectedRows)
	s.pooled = true
	return s
}

func (s *sqlPatchDocSlab) allocChunk(minNeed int) {
	want := s.nextChunkCap(minNeed)
	if s.pooled && want <= sqlPatchDocSlabChunkBytes {
		p := acquireSQLPatchDocSlabChunk(want)
		if s.owned0 == nil {
			s.owned0 = p
		} else {
			s.ownedMore = append(s.ownedMore, p)
		}
		s.chunk = *p
		s.off = 0
		return
	}
	s.chunk = make([]byte, want)
	s.off = 0
}

func (s *sqlPatchDocSlab) reset() {
	if s == nil {
		return
	}
	s.chunk = nil
	s.off = 0
}

func (s *sqlPatchDocSlab) release() {
	if s == nil {
		return
	}
	if s.owned0 != nil {
		releaseSQLPatchDocSlabChunk(s.owned0)
		s.owned0 = nil
	}
	for i, p := range s.ownedMore {
		if p != nil {
			releaseSQLPatchDocSlabChunk(p)
			s.ownedMore[i] = nil
		}
	}
	s.ownedMore = nil
	s.chunk = nil
	s.off = 0
}

func (s *sqlPatchDocSlab) nextChunkCap(minNeed int) int {
	nextCap := s.chunkCap
	if nextCap <= 0 {
		nextCap = sqlPatchDocSlabMinBytes
	} else if s.chunk != nil {
		nextCap *= 2
	}
	if nextCap < sqlPatchDocSlabMinBytes {
		nextCap = sqlPatchDocSlabMinBytes
	}
	for nextCap < minNeed && nextCap < sqlPatchDocSlabChunkBytes {
		nextCap *= 2
	}
	if nextCap > sqlPatchDocSlabChunkBytes {
		nextCap = sqlPatchDocSlabChunkBytes
	}
	s.chunkCap = nextCap
	return nextCap
}

func (s *sqlPatchDocSlab) reserveDst(currentLen int) []byte {
	if s == nil || s.singleOnly || currentLen > sqlPatchDocSlabDirectMinBytes {
		return nil
	}
	minNeed := currentLen
	if minNeed < 1 {
		minNeed = 1
	}
	if s.chunk == nil || len(s.chunk)-s.off < minNeed {
		s.allocChunk(minNeed)
	}
	return s.chunk[s.off:s.off:len(s.chunk)]
}

func (s *sqlPatchDocSlab) finish(dst, reencoded []byte) []byte {
	if len(reencoded) == 0 {
		return []byte{}
	}
	if s == nil || dst == nil {
		return reencoded
	}
	if s.chunk != nil && s.off < len(s.chunk) && len(reencoded) <= len(s.chunk)-s.off && &reencoded[0] == &s.chunk[s.off] {
		start := s.off
		end := start + len(reencoded)
		s.off = end
		return s.chunk[start:end:end]
	}
	// Roll to a fresh chunk (doubling chunkCap up to 64 KiB) only on true
	// chunk-tail overflow for slab-sized documents; keep the active chunk
	// intact when an independent non-slab allocation (e.g., generated-column
	// Pass 1 when Pass 2 is a no-op) or an oversized (> 8 KiB) patched
	// document returns an owned slice.
	if s.chunk != nil && len(reencoded) <= sqlPatchDocSlabDirectMinBytes && len(reencoded) > len(s.chunk)-s.off {
		nextCap := s.chunkCap * 2
		if nextCap < sqlPatchDocSlabMinBytes {
			nextCap = sqlPatchDocSlabMinBytes
		}
		if nextCap > sqlPatchDocSlabChunkBytes {
			nextCap = sqlPatchDocSlabChunkBytes
		}
		s.chunkCap = nextCap
		s.chunk = nil
		s.off = 0
	}
	return reencoded
}

func (s *sqlPatchDocSlab) copy(src []byte) []byte {
	if len(src) == 0 {
		if src == nil {
			return nil
		}
		return []byte{}
	}
	if s == nil || s.singleOnly || len(src) > sqlPatchDocSlabDirectMinBytes {
		cp := make([]byte, len(src))
		copy(cp, src)
		return cp
	}
	if s.chunk == nil || len(s.chunk)-s.off < len(src) {
		s.allocChunk(len(src))
	}
	start := s.off
	end := start + len(src)
	s.off = end
	copy(s.chunk[start:end], src)
	return s.chunk[start:end:end]
}

func docConstraintsEffectiveRowSchema(dc *collections.DocumentConstraints) *collections.RowSchema {
	if dc == nil {
		return nil
	}
	cols := make([]collections.RowColumnDef, len(dc.Columns))
	for i, c := range dc.Columns {
		cols[i] = c.ToRowColumnDef()
	}
	return &collections.RowSchema{
		Columns:              cols,
		OrderedPrimaryKeyIDs: dc.OrderedPrimaryKeyIDs,
	}
}

func isDocColCoveredByAnySecondaryIndex(meta collections.CollectionMeta, colName string) bool {
	for _, idx := range meta.Indexes {
		if indexFieldCoversColumn(idx.Field, colName) {
			return true
		}
		for _, comp := range idx.Components {
			if indexFieldCoversColumn(comp.Field, colName) {
				return true
			}
		}
		if idx.PartialFilter != nil {
			for _, cond := range idx.PartialFilter.Conditions {
				if indexFieldCoversColumn(cond.Field, colName) {
					return true
				}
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

func isDeltaRebaseOpsEligible(ops []compiledUpdateOp, assignmentCount int, meta collections.CollectionMeta) bool {
	if meta.Options.RowSchema != nil {
		return isCommutativeSignedIntDeltaOps(ops, assignmentCount, meta)
	}
	dc := meta.Options.DocumentConstraints
	if dc == nil || len(ops) == 0 || len(ops) != assignmentCount {
		return false
	}
	var seen map[string]struct{}
	for i, op := range ops {
		if op.Kind != updateOpInc || op.IsFloat || op.IsUint || op.DefaultCol != nil || op.RowCol == nil {
			return false
		}
		if op.RowCol.Nullable || op.RowCol.PrimaryKey || op.RowCol.GeneratedExpr != "" || op.Path != op.RowCol.Name {
			return false
		}
		if docConstraintsColumnIndexByName(dc, op.RowCol.Name) < 0 {
			return false
		}
		if !isSignedIntKind(TypeFromRowColumn(*op.RowCol).Kind) {
			return false
		}
		if isDocColCoveredByAnySecondaryIndex(meta, op.RowCol.Name) {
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

func rowOpsHaveNotNullInc(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind == updateOpInc && op.RowCol != nil && !op.RowCol.Nullable {
			return true
		}
	}
	return false
}

func checkDocConstraintsNotNullOnIncOps(ops []compiledUpdateOp, effSchema *collections.RowSchema, tuple []query.Value) error {
	if effSchema == nil || len(ops) == 0 || len(tuple) == 0 {
		return nil
	}
	for _, op := range ops {
		if op.Kind != updateOpInc || op.RowCol == nil || op.RowCol.Nullable {
			continue
		}
		idx := -1
		for ci, sc := range effSchema.Columns {
			if sc.Name == op.RowCol.Name {
				idx = ci
				break
			}
		}
		if idx >= 0 && idx < len(tuple) && tuple[idx].IsNullOrMissing() {
			return errDocNotNullViolation(op.RowCol.Name)
		}
	}
	return nil
}

const maxDeltaRebaseGuardConjuncts = 32

func flattenTopLevelAndConjuncts(where Expr, maxConjuncts int) ([]Expr, bool) {
	if where == nil || maxConjuncts <= 0 {
		return nil, false
	}
	stack := []Expr{where}
	out := make([]Expr, 0, 4)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if bin, ok := cur.(*BinaryExpr); ok && bin != nil && bin.Op == query.OpAnd {
			// Push right first so left is popped first, preserving order.
			stack = append(stack, bin.Right, bin.Left)
			if len(out)+len(stack) > maxConjuncts {
				return nil, false
			}
			continue
		}
		out = append(out, cur)
		if len(out) > maxConjuncts {
			return nil, false
		}
	}
	return out, len(out) > 0
}

func conjoinExprs(exprs []Expr) Expr {
	if len(exprs) == 0 {
		return nil
	}
	cur := exprs[0]
	for _, e := range exprs[1:] {
		cur = &BinaryExpr{Op: query.OpAnd, Left: cur, Right: e}
	}
	return cur
}

func isRankedSearchFuncName(name string) bool {
	upper := strings.TrimPrefix(strings.ToUpper(name), "PG_CATALOG.")
	switch upper {
	case "MATCH", "BM25", "BM25_SCORE", "TEXT_SEARCH", "FULLTEXT",
		"VECTOR_DISTANCE", "VECTOR_SEARCH", "HYBRID_SEARCH", "RRF_SCORE":
		return true
	default:
		return false
	}
}

func guardExprHasRankedSearch(expr Expr) bool {
	if expr == nil {
		return false
	}
	switch n := expr.(type) {
	case *LiteralExpr, *ParamExpr, *IdentExpr:
		return false
	case *BinaryExpr:
		return guardExprHasRankedSearch(n.Left) || guardExprHasRankedSearch(n.Right)
	case *UnaryExpr:
		return guardExprHasRankedSearch(n.Child)
	case *CastExpr:
		return guardExprHasRankedSearch(n.Expr)
	case *FuncExpr:
		if isRankedSearchFuncName(n.Name) {
			return true
		}
		for _, arg := range n.Args {
			if guardExprHasRankedSearch(arg) {
				return true
			}
		}
		return false
	case *CaseExpr:
		if guardExprHasRankedSearch(n.Operand) || guardExprHasRankedSearch(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if guardExprHasRankedSearch(w.Cond) || guardExprHasRankedSearch(w.Result) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return guardExprHasRankedSearch(n.Child) || guardExprHasRankedSearch(n.Low) || guardExprHasRankedSearch(n.High)
	case *InExpr:
		if guardExprHasRankedSearch(n.Child) {
			return true
		}
		for _, item := range n.List {
			if guardExprHasRankedSearch(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return guardExprHasRankedSearch(n.Child) || guardExprHasRankedSearch(n.Pattern)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if guardExprHasRankedSearch(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return guardExprHasRankedSearch(n.Target) || guardExprHasRankedSearch(n.Index)
	case *JSONPathExpr:
		return guardExprHasRankedSearch(n.Target)
	default:
		// Fail closed on unknown AST nodes.
		return true
	}
}

func exprReferencesUUIDTargetCol(expr Expr, targetQuals, targetColSet map[string]struct{}, meta collections.CollectionMeta) bool {
	if expr == nil {
		return false
	}
	var uuidCols map[string]struct{}
	addUUID := func(name, declared string) {
		if isUUIDDeclaredType(declared) {
			if uuidCols == nil {
				uuidCols = make(map[string]struct{}, 2)
			}
			uuidCols[name] = struct{}{}
		}
	}
	if schema := meta.Options.RowSchema; schema != nil {
		for _, c := range schema.Columns {
			addUUID(c.Name, c.DeclaredType)
		}
	} else if dc := meta.Options.DocumentConstraints; dc != nil {
		for _, c := range dc.Columns {
			addUUID(c.Name, c.DeclaredType)
		}
	}
	if len(uuidCols) == 0 {
		return false
	}
	found := false
	exprHasOnlyPureNodes(expr, func(id *IdentExpr) bool {
		if id == nil {
			return false
		}
		switch len(id.Parts) {
		case 2:
			if _, isT := targetQuals[id.Parts[0]]; isT {
				if _, isU := uuidCols[id.Parts[1]]; isU {
					found = true
				}
			}
		case 1:
			if _, isT := targetColSet[id.Parts[0]]; isT {
				if _, isU := uuidCols[id.Parts[0]]; isU {
					found = true
				}
			}
		}
		return true
	})
	return found
}

var valuesDupJoinSeenI64Pool = sync.Pool{
	New: func() any {
		return make(map[int64]struct{}, 256)
	},
}

func putValuesDupJoinSeenI64(m map[int64]struct{}) {
	if m != nil && len(m) <= 8192 {
		clear(m)
		valuesDupJoinSeenI64Pool.Put(m)
	}
}

func isPureRepeatableJoinKeyExpr(e Expr) bool {
	for {
		switch x := e.(type) {
		case *LiteralExpr:
			return x != nil
		case *ParamExpr:
			return x != nil
		case *UnaryExpr:
			if x == nil {
				return false
			}
			e = x.Child
		default:
			return false
		}
	}
}

func valuesHasDuplicateJoinKeys(
	fromRef *TableRef,
	pkJoinWhere Expr,
	targetTable string,
	targetAlias string,
	pkCol collections.RowColumnDef,
	targetCols []string,
	params []ParamValue,
	maxMem int64,
) (hasDup bool, ok bool) {
	if fromRef == nil || fromRef.Subquery == nil {
		return false, false
	}
	if len(fromRef.Subquery.Values) <= 1 {
		return false, true
	}
	if len(fromRef.ColumnAliases) == 0 {
		return false, false
	}
	conjuncts, okConj := flattenTopLevelAndConjuncts(pkJoinWhere, maxDeltaRebaseGuardConjuncts)
	if !okConj {
		return false, false
	}
	targetQuals := buildDMLTargetQuals(targetTable, targetAlias)
	targetColSet := make(map[string]struct{}, len(targetCols)+1)
	targetColSet["_id"] = struct{}{}
	for _, c := range targetCols {
		targetColSet[c] = struct{}{}
	}
	isTargetPKIdent := func(id *IdentExpr) bool {
		if id == nil {
			return false
		}
		switch len(id.Parts) {
		case 2:
			if _, isT := targetQuals[id.Parts[0]]; isT {
				return id.Parts[1] == pkCol.Name
			}
		case 1:
			return id.Parts[0] == pkCol.Name
		}
		return false
	}
	fromColName := ""
	for _, c := range conjuncts {
		bin, isBin := c.(*BinaryExpr)
		if !isBin || bin == nil || bin.Op != query.OpEq {
			continue
		}
		lid, lok := bin.Left.(*IdentExpr)
		rid, rok := bin.Right.(*IdentExpr)
		if !lok || !rok {
			continue
		}
		var fid *IdentExpr
		if isTargetPKIdent(lid) {
			fid = rid
		} else if isTargetPKIdent(rid) {
			fid = lid
		} else {
			continue
		}
		col := ""
		if len(fid.Parts) == 2 {
			if fromRef.Alias != "" && fid.Parts[0] != fromRef.Alias {
				return false, false
			}
			col = fid.Parts[1]
		} else if len(fid.Parts) == 1 {
			if _, isT := targetColSet[fid.Parts[0]]; isT {
				return false, false
			}
			col = fid.Parts[0]
		} else {
			return false, false
		}
		if fromColName != "" && fromColName != col {
			return false, false
		}
		fromColName = col
	}
	if fromColName == "" {
		return false, false
	}
	colIdx := -1
	for i, alias := range fromRef.ColumnAliases {
		if alias == fromColName || strings.EqualFold(alias, fromColName) {
			colIdx = i
			break
		}
	}
	if colIdx < 0 {
		return false, false
	}
	limit := maxMem
	if limit <= 0 {
		limit = query.DefaultMaxMemoryBytes
	}
	nRows := int64(len(fromRef.Subquery.Values))
	const mapEntryEstBytes int64 = 64
	if nRows > math.MaxInt64/mapEntryEstBytes {
		return false, false
	}
	used := nRows * mapEntryEstBytes
	if used > limit {
		return false, false
	}
	if pkCol.Type == collections.RowColInt64 {
		vals := fromRef.Subquery.Values
		canUseAscFast := true
		for _, row := range vals {
			if colIdx >= len(row) || row[colIdx] == nil {
				return false, false
			}
			if !isPureRepeatableJoinKeyExpr(row[colIdx]) {
				canUseAscFast = false
				break
			}
		}
		var (
			seenI64 map[int64]struct{}
			prev    int64
			hasPrev bool
			allI64  = true
		)
		if !canUseAscFast {
			seenI64 = valuesDupJoinSeenI64Pool.Get().(map[int64]struct{})
			defer putValuesDupJoinSeenI64(seenI64)
		}
		for ri, row := range vals {
			if colIdx >= len(row) || row[colIdx] == nil {
				return false, false
			}
			v, err := evalDMLExpr(row[colIdx], params)
			if err != nil {
				return false, false
			}
			if v.IsNullOrMissing() {
				continue
			}
			if v.Kind != query.KindInt64 {
				allI64 = false
				break
			}
			if seenI64 == nil {
				if !hasPrev {
					prev = v.I64
					hasPrev = true
					continue
				}
				if v.I64 > prev {
					prev = v.I64
					continue
				}
				if v.I64 == prev {
					return true, true
				}
				seenI64 = valuesDupJoinSeenI64Pool.Get().(map[int64]struct{})
				defer putValuesDupJoinSeenI64(seenI64)
				for bi := 0; bi < ri; bi++ {
					bv, berr := evalDMLExpr(vals[bi][colIdx], params)
					if berr != nil {
						return false, false
					}
					if bv.IsNullOrMissing() {
						continue
					}
					seenI64[bv.I64] = struct{}{}
				}
			}
			if _, dup := seenI64[v.I64]; dup {
				return true, true
			}
			seenI64[v.I64] = struct{}{}
		}
		if allI64 {
			return false, true
		}
	}
	seen := make(map[string]struct{}, len(fromRef.Subquery.Values))
	var pkBuf [16]byte
	for _, row := range fromRef.Subquery.Values {
		if colIdx >= len(row) || row[colIdx] == nil {
			return false, false
		}
		v, err := evalDMLExpr(row[colIdx], params)
		if err != nil {
			return false, false
		}
		if v.IsNullOrMissing() {
			continue
		}
		enc, encOK := encodePKQueryValueForPushdownInto(pkCol, v, &pkBuf)
		if !encOK {
			return false, false
		}
		if int64(len(enc)) > limit-used {
			return false, false
		}
		used += int64(len(enc))
		s := string(enc)
		if _, dup := seen[s]; dup {
			return true, true
		}
		seen[s] = struct{}{}
	}
	return false, true
}

func normalizeGuardDeclaredBaseType(decl string) string {
	s := strings.ToUpper(strings.TrimSpace(decl))
	if idx := strings.IndexByte(s, '('); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	return s
}

func isGuardNativeScalarColumn(col collections.RowColumnDef) bool {
	if col.ArrayElementType != "" {
		return false
	}
	base := normalizeGuardDeclaredBaseType(col.DeclaredType)
	if strings.HasSuffix(base, "[]") {
		return false
	}
	switch col.Type {
	case collections.RowColInt64, collections.RowColUint64:
		switch base {
		case "", "SMALLINT", "INT2", "INTEGER", "INT", "INT4", "BIGINT", "INT8":
			return true
		default:
			return false
		}
	case collections.RowColFloat64:
		switch base {
		case "", "REAL", "FLOAT4", "DOUBLE PRECISION", "FLOAT8", "FLOAT":
			return true
		default:
			return false
		}
	case collections.RowColBool:
		switch base {
		case "", "BOOLEAN", "BOOL":
			return true
		default:
			return false
		}
	case collections.RowColString:
		switch base {
		case "", "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER":
			return true
		default:
			return false
		}
	default:
		return false
	}
}

func guardRefsOnlyNativeScalarTargetCols(expr Expr, targetQuals, targetColSet map[string]struct{}, meta collections.CollectionMeta) bool {
	if expr == nil {
		return true
	}
	effSchema := meta.Options.RowSchema
	if effSchema == nil && meta.Options.DocumentConstraints != nil {
		effSchema = docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	}
	if effSchema == nil {
		return false
	}
	colByName := make(map[string]collections.RowColumnDef, len(effSchema.Columns))
	for _, c := range effSchema.Columns {
		colByName[c.Name] = c
	}
	return exprHasOnlyPureNodes(expr, func(id *IdentExpr) bool {
		if id == nil {
			return false
		}
		var colName string
		switch len(id.Parts) {
		case 1:
			if _, isTarget := targetColSet[id.Parts[0]]; !isTarget {
				return true
			}
			colName = id.Parts[0]
		case 2:
			if _, isTarget := targetQuals[id.Parts[0]]; !isTarget {
				return true
			}
			colName = id.Parts[1]
		default:
			return false
		}
		c, ok := colByName[colName]
		if !ok {
			return false
		}
		return isGuardNativeScalarColumn(c)
	})
}

func isPureRowLocalGuardExpr(expr Expr, tableName, tableAlias string, meta collections.CollectionMeta) bool {
	if expr == nil || guardExprHasRankedSearch(expr) {
		return false
	}
	targetQuals := buildDMLTargetQuals(tableName, tableAlias)
	targetCols := collectionDeclaredColumnNames(meta)
	targetColSet := make(map[string]struct{}, len(targetCols)+1)
	targetColSet["_id"] = struct{}{}
	for _, c := range targetCols {
		targetColSet[c] = struct{}{}
	}
	if !exprHasOnlyPureNodes(expr, func(id *IdentExpr) bool {
		if id == nil {
			return false
		}
		switch len(id.Parts) {
		case 1:
			_, ok := targetColSet[id.Parts[0]]
			return ok
		case 2:
			if _, isT := targetQuals[id.Parts[0]]; !isT {
				return false
			}
			_, ok := targetColSet[id.Parts[1]]
			return ok
		default:
			return false
		}
	}) {
		return false
	}
	return guardRefsOnlyNativeScalarTargetCols(expr, targetQuals, targetColSet, meta)
}

func splitPointIDAndRowLocalGuard(
	where Expr,
	params []ParamValue,
	meta collections.CollectionMeta,
	tableName string,
	tableAlias string,
	pkBuf *[16]byte,
) (pointID []byte, guard Expr, ok bool, err error) {
	if pid, matched, e := extractPointIDPredicateForMetaInto(where, params, meta, tableName, tableAlias, pkBuf); e != nil {
		return nil, nil, false, e
	} else if matched {
		return pid, nil, true, nil
	}
	conjuncts, okConj := flattenTopLevelAndConjuncts(where, maxDeltaRebaseGuardConjuncts)
	if !okConj || len(conjuncts) < 2 {
		return nil, nil, false, nil
	}
	pkIdx := -1
	for i, c := range conjuncts {
		pid, matched, e := extractPointIDPredicateForMetaInto(c, params, meta, tableName, tableAlias, pkBuf)
		if e != nil {
			return nil, nil, false, e
		}
		if matched {
			pointID = pid
			pkIdx = i
			break
		}
	}
	if pkIdx < 0 {
		return nil, nil, false, nil
	}
	rest := make([]Expr, 0, len(conjuncts)-1)
	for i, c := range conjuncts {
		if i != pkIdx {
			rest = append(rest, c)
		}
	}
	guard = conjoinExprs(rest)
	if !isPureRowLocalGuardExpr(guard, tableName, tableAlias, meta) {
		return nil, nil, false, nil
	}
	return pointID, guard, true, nil
}

func splitPureTargetPKJoinAndGuard(
	where Expr,
	targetTable string,
	targetAlias string,
	pkColName string,
	targetCols []string,
	fromCols map[string]struct{},
) (pkJoinWhere Expr, guardConjuncts []Expr, ok bool) {
	if where == nil || pkColName == "" {
		return nil, nil, false
	}
	conjuncts, okConj := flattenTopLevelAndConjuncts(where, maxDeltaRebaseGuardConjuncts)
	if !okConj || len(conjuncts) == 0 {
		return nil, nil, false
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
		if _, ok := fromCols[id.Parts[0]]; ok {
			return true
		}
		_, ok := fromCols[strings.ToLower(id.Parts[0])]
		return ok
	}
	resolveJoinIdent := func(id *IdentExpr) (isTargetPK, isTargetNonPK, isFrom bool) {
		if id == nil {
			return false, false, false
		}
		switch len(id.Parts) {
		case 2:
			if _, isTarget := targetQuals[id.Parts[0]]; isTarget {
				if id.Parts[1] == pkColName {
					return true, false, false
				}
				_, isDeclared := targetColSet[id.Parts[1]]
				return false, isDeclared, false
			}
			return false, false, fromHasIdent(id)
		case 1:
			col := id.Parts[0]
			_, isTargetCol := targetColSet[col]
			if fromCols != nil && isTargetCol && fromHasIdent(id) {
				// Ambiguous unqualified column present in both target and FROM;
				// fail closed so evalMultiDMLJoin reports the ambiguity error.
				return false, false, false
			}
			if isTargetCol {
				if col == pkColName {
					return true, false, false
				}
				return false, true, false
			}
			return false, false, fromHasIdent(id)
		default:
			return false, false, false
		}
	}
	hasPKJoin := false
	hasExtraFromPred := false
	pkConjuncts := make([]Expr, 0, len(conjuncts))
	guardConjuncts = make([]Expr, 0, 2)
	for _, c := range conjuncts {
		if bin, isBin := c.(*BinaryExpr); isBin && bin != nil && bin.Op == query.OpEq {
			lid, lok := bin.Left.(*IdentExpr)
			rid, rok := bin.Right.(*IdentExpr)
			if lok && rok {
				lPK, _, lFrom := resolveJoinIdent(lid)
				rPK, _, rFrom := resolveJoinIdent(rid)
				if (lPK && rFrom) || (rPK && lFrom) {
					hasPKJoin = true
					pkConjuncts = append(pkConjuncts, c)
					continue
				}
			}
		}
		refsNonPKTarget := false
		pure := exprHasOnlyPureNodes(c, func(id *IdentExpr) bool {
			isPK, isNonPK, isFrom := resolveJoinIdent(id)
			if isNonPK {
				refsNonPKTarget = true
				return true
			}
			return isPK || isFrom
		})
		if !pure || guardExprHasRankedSearch(c) {
			return nil, nil, false
		}
		if refsNonPKTarget {
			guardConjuncts = append(guardConjuncts, c)
		} else {
			hasExtraFromPred = true
			pkConjuncts = append(pkConjuncts, c)
		}
	}
	if !hasPKJoin {
		return nil, nil, false
	}
	// Do not reorder extra FROM-only conjuncts ahead of target guard conjuncts,
	// preserving error/short-circuit evaluation order in the normal join path.
	if hasExtraFromPred && len(guardConjuncts) > 0 {
		return nil, nil, false
	}
	return conjoinExprs(pkConjuncts), guardConjuncts, true
}

func exprReferencesFromIdent(expr Expr, targetQuals, targetColSet map[string]struct{}) bool {
	if expr == nil {
		return false
	}
	found := false
	exprHasOnlyPureNodes(expr, func(id *IdentExpr) bool {
		if id == nil {
			return false
		}
		switch len(id.Parts) {
		case 2:
			if _, isT := targetQuals[id.Parts[0]]; !isT {
				found = true
			}
		case 1:
			if _, isT := targetColSet[id.Parts[0]]; !isT {
				found = true
			}
		}
		return true
	})
	return found
}

func queryValueToLiteralExpr(v query.Value) (*LiteralExpr, bool) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return &LiteralExpr{Val: query.NullValue()}, true
	case query.KindBool:
		return &LiteralExpr{Val: query.BoolValue(v.Bool)}, true
	case query.KindInt64:
		return &LiteralExpr{Val: query.Int64Value(v.I64)}, true
	case query.KindUint64:
		return &LiteralExpr{Val: query.Uint64Value(v.U64)}, true
	case query.KindFloat64:
		return &LiteralExpr{Val: query.Float64Value(v.F64)}, true
	case query.KindString:
		return &LiteralExpr{Val: query.StringValue(string(v.Bytes))}, true
	default:
		return nil, false
	}
}

func cloneQueryValueOwned(v query.Value) query.Value {
	cp := v
	if len(v.Bytes) > 0 {
		b := make([]byte, len(v.Bytes))
		copy(b, v.Bytes)
		cp.Bytes = b
	}
	if len(v.Elems) > 0 {
		elems := make([]query.Value, len(v.Elems))
		for i, el := range v.Elems {
			elems[i] = cloneQueryValueOwned(el)
		}
		cp.Elems = elems
	}
	return cp
}

func cloneGuardExprOwned(expr Expr) (Expr, bool) {
	if expr == nil {
		return nil, true
	}
	switch n := expr.(type) {
	case *LiteralExpr:
		cp := *n
		cp.Val = cloneQueryValueOwned(n.Val)
		return &cp, true
	case *ParamExpr:
		cp := *n
		return &cp, true
	case *IdentExpr:
		parts := make([]string, len(n.Parts))
		for i, p := range n.Parts {
			parts[i] = strings.Clone(p)
		}
		var quoted []bool
		if len(n.quotedParts) > 0 {
			quoted = make([]bool, len(n.quotedParts))
			copy(quoted, n.quotedParts)
		}
		return &IdentExpr{Parts: parts, quotedParts: quoted}, true
	case *BinaryExpr:
		l, lok := cloneGuardExprOwned(n.Left)
		r, rok := cloneGuardExprOwned(n.Right)
		if !lok || !rok {
			return nil, false
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, true
	case *UnaryExpr:
		ch, ok := cloneGuardExprOwned(n.Child)
		if !ok {
			return nil, false
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, true
	case *InExpr:
		ch, ok := cloneGuardExprOwned(n.Child)
		if !ok {
			return nil, false
		}
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			c, cok := cloneGuardExprOwned(item)
			if !cok {
				return nil, false
			}
			list[i] = c
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}, true
	case *BetweenExpr:
		ch, ok1 := cloneGuardExprOwned(n.Child)
		lo, ok2 := cloneGuardExprOwned(n.Low)
		hi, ok3 := cloneGuardExprOwned(n.High)
		if !ok1 || !ok2 || !ok3 {
			return nil, false
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, true
	case *LikeExpr:
		ch, ok1 := cloneGuardExprOwned(n.Child)
		pat, ok2 := cloneGuardExprOwned(n.Pattern)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, true
	case *JSONPathExpr:
		tgt, ok := cloneGuardExprOwned(n.Target)
		if !ok {
			return nil, false
		}
		path := make([]string, len(n.Path))
		for i, p := range n.Path {
			path[i] = strings.Clone(p)
		}
		return &JSONPathExpr{Target: tgt, Path: path, AsText: n.AsText}, true
	case *FuncExpr:
		if len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
			return nil, false
		}
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			c, cok := cloneGuardExprOwned(a)
			if !cok {
				return nil, false
			}
			args[i] = c
		}
		return &FuncExpr{Name: strings.Clone(n.Name), Args: args, Distinct: n.Distinct, Star: n.Star}, true
	case *CastExpr:
		ch, ok := cloneGuardExprOwned(n.Expr)
		if !ok {
			return nil, false
		}
		return &CastExpr{Expr: ch, TargetType: strings.Clone(n.TargetType)}, true
	case *ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			c, cok := cloneGuardExprOwned(el)
			if !cok {
				return nil, false
			}
			elems[i] = c
		}
		return &ArrayExpr{Elements: elems}, true
	case *SubscriptExpr:
		tgt, ok1 := cloneGuardExprOwned(n.Target)
		idx, ok2 := cloneGuardExprOwned(n.Index)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &SubscriptExpr{Target: tgt, Index: idx}, true
	case *CaseExpr:
		opExpr, ok1 := cloneGuardExprOwned(n.Operand)
		elseExpr, ok2 := cloneGuardExprOwned(n.Else)
		if !ok1 || !ok2 {
			return nil, false
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c, cok := cloneGuardExprOwned(w.Cond)
			r, rok := cloneGuardExprOwned(w.Result)
			if !cok || !rok {
				return nil, false
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		return &CaseExpr{Operand: opExpr, Whens: whens, Else: elseExpr}, true
	default:
		return nil, false
	}
}

func countGuardExprNodes(expr Expr) (int64, bool) {
	if expr == nil {
		return 0, true
	}
	var count int64
	var walk func(e Expr) bool
	walk = func(e Expr) bool {
		if e == nil {
			return true
		}
		if count == math.MaxInt64 {
			return false
		}
		count++
		switch n := e.(type) {
		case *LiteralExpr, *ParamExpr, *IdentExpr:
			return true
		case *BinaryExpr:
			return walk(n.Left) && walk(n.Right)
		case *UnaryExpr:
			return walk(n.Child)
		case *InExpr:
			if !walk(n.Child) {
				return false
			}
			for _, item := range n.List {
				if !walk(item) {
					return false
				}
			}
			return true
		case *BetweenExpr:
			return walk(n.Child) && walk(n.Low) && walk(n.High)
		case *LikeExpr:
			return walk(n.Child) && walk(n.Pattern)
		case *JSONPathExpr:
			return walk(n.Target)
		case *FuncExpr:
			for _, a := range n.Args {
				if !walk(a) {
					return false
				}
			}
			return true
		case *CastExpr:
			return walk(n.Expr)
		case *ArrayExpr:
			for _, el := range n.Elements {
				if !walk(el) {
					return false
				}
			}
			return true
		case *SubscriptExpr:
			return walk(n.Target) && walk(n.Index)
		case *CaseExpr:
			if !walk(n.Operand) || !walk(n.Else) {
				return false
			}
			for _, w := range n.Whens {
				if !walk(w.Cond) || !walk(w.Result) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !walk(expr) {
		return 0, false
	}
	return count, true
}

func guardExprHasJSONPath(expr Expr) bool {
	if expr == nil {
		return false
	}
	switch n := expr.(type) {
	case *LiteralExpr, *ParamExpr, *IdentExpr:
		return false
	case *JSONPathExpr:
		return true
	case *BinaryExpr:
		return guardExprHasJSONPath(n.Left) || guardExprHasJSONPath(n.Right)
	case *UnaryExpr:
		return guardExprHasJSONPath(n.Child)
	case *CastExpr:
		return guardExprHasJSONPath(n.Expr)
	case *FuncExpr:
		for _, a := range n.Args {
			if guardExprHasJSONPath(a) {
				return true
			}
		}
		return false
	case *CaseExpr:
		if guardExprHasJSONPath(n.Operand) || guardExprHasJSONPath(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if guardExprHasJSONPath(w.Cond) || guardExprHasJSONPath(w.Result) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return guardExprHasJSONPath(n.Child) || guardExprHasJSONPath(n.Low) || guardExprHasJSONPath(n.High)
	case *InExpr:
		if guardExprHasJSONPath(n.Child) {
			return true
		}
		for _, item := range n.List {
			if guardExprHasJSONPath(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return guardExprHasJSONPath(n.Child) || guardExprHasJSONPath(n.Pattern)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if guardExprHasJSONPath(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return guardExprHasJSONPath(n.Target) || guardExprHasJSONPath(n.Index)
	default:
		return true
	}
}

func fromGuardHasUnsafeBindExpr(expr Expr, targetQuals, targetColSet map[string]struct{}) bool {
	if expr == nil {
		return false
	}
	switch n := expr.(type) {
	case *LiteralExpr, *ParamExpr, *IdentExpr:
		return false
	case *BinaryExpr:
		switch n.Op {
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
			query.OpAnd, query.OpAdd, query.OpSub, query.OpMul:
		default:
			if exprReferencesFromIdent(n, targetQuals, targetColSet) {
				return true
			}
		}
		return fromGuardHasUnsafeBindExpr(n.Left, targetQuals, targetColSet) ||
			fromGuardHasUnsafeBindExpr(n.Right, targetQuals, targetColSet)
	case *UnaryExpr:
		return fromGuardHasUnsafeBindExpr(n.Child, targetQuals, targetColSet)
	case *CastExpr:
		// Fail closed for any cast in a FROM-referencing guard (including
		// target casts like CAST(t.txt AS UUID) = v.txt) so literal binding
		// never changes comparison coercion.
		return true
	case *FuncExpr:
		if exprReferencesFromIdent(n, targetQuals, targetColSet) {
			return true
		}
		for _, arg := range n.Args {
			if fromGuardHasUnsafeBindExpr(arg, targetQuals, targetColSet) {
				return true
			}
		}
		return false
	case *CaseExpr:
		if fromGuardHasUnsafeBindExpr(n.Operand, targetQuals, targetColSet) ||
			fromGuardHasUnsafeBindExpr(n.Else, targetQuals, targetColSet) {
			return true
		}
		for _, w := range n.Whens {
			if fromGuardHasUnsafeBindExpr(w.Cond, targetQuals, targetColSet) ||
				fromGuardHasUnsafeBindExpr(w.Result, targetQuals, targetColSet) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return fromGuardHasUnsafeBindExpr(n.Child, targetQuals, targetColSet) ||
			fromGuardHasUnsafeBindExpr(n.Low, targetQuals, targetColSet) ||
			fromGuardHasUnsafeBindExpr(n.High, targetQuals, targetColSet)
	case *InExpr:
		if fromGuardHasUnsafeBindExpr(n.Child, targetQuals, targetColSet) {
			return true
		}
		for _, item := range n.List {
			if exprReferencesFromIdent(item, targetQuals, targetColSet) ||
				fromGuardHasUnsafeBindExpr(item, targetQuals, targetColSet) {
				return true
			}
		}
		return false
	case *LikeExpr:
		if fromGuardHasUnsafeBindExpr(n.Child, targetQuals, targetColSet) {
			return true
		}
		return exprReferencesFromIdent(n.Pattern, targetQuals, targetColSet) ||
			fromGuardHasUnsafeBindExpr(n.Pattern, targetQuals, targetColSet)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if fromGuardHasUnsafeBindExpr(el, targetQuals, targetColSet) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return fromGuardHasUnsafeBindExpr(n.Target, targetQuals, targetColSet) ||
			fromGuardHasUnsafeBindExpr(n.Index, targetQuals, targetColSet)
	case *JSONPathExpr:
		// Fail closed so FROM-alias JSON-path binding (e.g. v->>'gate') never
		// collides with a column named v after literal substitution.
		return true
	default:
		return true
	}
}

func perRowGuardExpansionFitsBudget(
	rawGuard Expr,
	targetQuals map[string]struct{},
	targetColSet map[string]struct{},
	joinedTbl *memTable,
	nTarget int,
	rows [][]query.Value,
	maxMem int64,
	joinUsedBytes int64,
) bool {
	limit := maxMem
	if limit <= 0 {
		limit = query.DefaultMaxMemoryBytes
	}
	if joinUsedBytes < 0 {
		joinUsedBytes = 0
	}
	if joinUsedBytes >= limit {
		return false
	}
	limit -= joinUsedBytes
	nodeCount, okCount := countGuardExprNodes(rawGuard)
	const guardNodeEstBytes int64 = 128
	if !okCount || nodeCount > math.MaxInt64/guardNodeEstBytes {
		return false
	}
	perRowBytes := nodeCount * guardNodeEstBytes
	nCand := int64(len(rows))
	if nCand > 0 && perRowBytes > math.MaxInt64/nCand {
		return false
	}
	total := nCand * perRowBytes
	if total > limit {
		return false
	}
	// Collect FROM column indices with multiplicity so repeated references
	// charge every copied string/bytes payload per candidate row.
	var fromColIdxs []int
	okRefs := true
	exprHasOnlyPureNodes(rawGuard, func(id *IdentExpr) bool {
		if id == nil {
			okRefs = false
			return false
		}
		isFrom := false
		if len(id.Parts) == 2 {
			_, isT := targetQuals[id.Parts[0]]
			isFrom = !isT
		} else if len(id.Parts) == 1 {
			_, isT := targetColSet[id.Parts[0]]
			isFrom = !isT
		}
		if !isFrom {
			return true
		}
		idx, ok := joinedTbl.colIndex[id.Path()]
		if !ok || idx < nTarget {
			okRefs = false
			return false
		}
		fromColIdxs = append(fromColIdxs, idx)
		return true
	})
	if !okRefs {
		return false
	}
	if len(fromColIdxs) > 0 {
		for _, row := range rows {
			for _, idx := range fromColIdxs {
				if idx < len(row) {
					add := int64(len(row[idx].Bytes))
					if add > limit-total {
						return false
					}
					total += add
				}
			}
		}
	}
	return true
}

func substFromColsWithRowLiterals(
	expr Expr,
	targetQuals map[string]struct{},
	targetColSet map[string]struct{},
	joinedTbl *memTable,
	nTarget int,
	row []query.Value,
) (Expr, bool) {
	if expr == nil {
		return nil, true
	}
	switch n := expr.(type) {
	case *LiteralExpr, *ParamExpr:
		return n, true
	case *IdentExpr:
		isFrom := false
		if len(n.Parts) == 2 {
			_, isT := targetQuals[n.Parts[0]]
			isFrom = !isT
		} else if len(n.Parts) == 1 {
			_, isT := targetColSet[n.Parts[0]]
			isFrom = !isT
		} else {
			return nil, false
		}
		if !isFrom {
			return n, true
		}
		idx, ok := joinedTbl.colIndex[n.Path()]
		if !ok || idx < nTarget || idx >= len(row) {
			return nil, false
		}
		lit, ok := queryValueToLiteralExpr(row[idx])
		if !ok {
			return nil, false
		}
		return lit, true
	case *BinaryExpr:
		l, lok := substFromColsWithRowLiterals(n.Left, targetQuals, targetColSet, joinedTbl, nTarget, row)
		r, rok := substFromColsWithRowLiterals(n.Right, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !lok || !rok {
			return nil, false
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, true
	case *UnaryExpr:
		ch, ok := substFromColsWithRowLiterals(n.Child, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok {
			return nil, false
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, true
	case *CastExpr:
		ch, ok := substFromColsWithRowLiterals(n.Expr, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok {
			return nil, false
		}
		cp := *n
		cp.Expr = ch
		return &cp, true
	case *FuncExpr:
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			sub, ok := substFromColsWithRowLiterals(a, targetQuals, targetColSet, joinedTbl, nTarget, row)
			if !ok {
				return nil, false
			}
			args[i] = sub
		}
		cp := *n
		cp.Args = args
		return &cp, true
	case *CaseExpr:
		var opExpr Expr
		if n.Operand != nil {
			var ok bool
			opExpr, ok = substFromColsWithRowLiterals(n.Operand, targetQuals, targetColSet, joinedTbl, nTarget, row)
			if !ok {
				return nil, false
			}
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c, cok := substFromColsWithRowLiterals(w.Cond, targetQuals, targetColSet, joinedTbl, nTarget, row)
			r, rok := substFromColsWithRowLiterals(w.Result, targetQuals, targetColSet, joinedTbl, nTarget, row)
			if !cok || !rok {
				return nil, false
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		var elseExpr Expr
		if n.Else != nil {
			var ok bool
			elseExpr, ok = substFromColsWithRowLiterals(n.Else, targetQuals, targetColSet, joinedTbl, nTarget, row)
			if !ok {
				return nil, false
			}
		}
		cp := *n
		cp.Operand = opExpr
		cp.Whens = whens
		cp.Else = elseExpr
		return &cp, true
	case *BetweenExpr:
		ch, ok1 := substFromColsWithRowLiterals(n.Child, targetQuals, targetColSet, joinedTbl, nTarget, row)
		lo, ok2 := substFromColsWithRowLiterals(n.Low, targetQuals, targetColSet, joinedTbl, nTarget, row)
		hi, ok3 := substFromColsWithRowLiterals(n.High, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok1 || !ok2 || !ok3 {
			return nil, false
		}
		cp := *n
		cp.Child = ch
		cp.Low = lo
		cp.High = hi
		return &cp, true
	case *InExpr:
		ch, ok := substFromColsWithRowLiterals(n.Child, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok {
			return nil, false
		}
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			sub, ok := substFromColsWithRowLiterals(item, targetQuals, targetColSet, joinedTbl, nTarget, row)
			if !ok {
				return nil, false
			}
			list[i] = sub
		}
		cp := *n
		cp.Child = ch
		cp.List = list
		return &cp, true
	case *LikeExpr:
		ch, ok1 := substFromColsWithRowLiterals(n.Child, targetQuals, targetColSet, joinedTbl, nTarget, row)
		pat, ok2 := substFromColsWithRowLiterals(n.Pattern, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok1 || !ok2 {
			return nil, false
		}
		cp := *n
		cp.Child = ch
		cp.Pattern = pat
		return &cp, true
	case *ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			sub, ok := substFromColsWithRowLiterals(el, targetQuals, targetColSet, joinedTbl, nTarget, row)
			if !ok {
				return nil, false
			}
			elems[i] = sub
		}
		cp := *n
		cp.Elements = elems
		return &cp, true
	case *SubscriptExpr:
		tgt, ok1 := substFromColsWithRowLiterals(n.Target, targetQuals, targetColSet, joinedTbl, nTarget, row)
		idx, ok2 := substFromColsWithRowLiterals(n.Index, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok1 || !ok2 {
			return nil, false
		}
		cp := *n
		cp.Target = tgt
		cp.Index = idx
		return &cp, true
	case *JSONPathExpr:
		tgt, ok := substFromColsWithRowLiterals(n.Target, targetQuals, targetColSet, joinedTbl, nTarget, row)
		if !ok {
			return nil, false
		}
		cp := *n
		cp.Target = tgt
		return &cp, true
	default:
		return nil, false
	}
}

func cloneGuardParams(params []ParamValue) []ParamValue {
	if len(params) == 0 {
		return nil
	}
	cp := make([]ParamValue, len(params))
	for i, p := range params {
		cp[i] = p
		cp[i].Val = cloneQueryValueOwned(p.Val)
		if len(p.Vec) > 0 {
			vec := make([]float32, len(p.Vec))
			copy(vec, p.Vec)
			cp[i].Vec = vec
		}
	}
	return cp
}

type sqlSimpleIntGuard struct {
	op     query.BinaryOp
	addend int64
	rhs    int64
}

func (sg sqlSimpleIntGuard) evalInt64(val int64) (matched bool, ok bool) {
	var lhs int64
	if sg.addend == 0 {
		lhs = val
	} else if sg.addend > 0 {
		if val > math.MaxInt64-sg.addend {
			return false, false
		}
		lhs = val + sg.addend
	} else {
		if val < math.MinInt64-sg.addend {
			return false, false
		}
		lhs = val + sg.addend
	}
	switch sg.op {
	case query.OpGte:
		return lhs >= sg.rhs, true
	case query.OpGt:
		return lhs > sg.rhs, true
	case query.OpLte:
		return lhs <= sg.rhs, true
	case query.OpLt:
		return lhs < sg.rhs, true
	case query.OpEq:
		return lhs == sg.rhs, true
	case query.OpNeq:
		return lhs != sg.rhs, true
	default:
		return false, false
	}
}

func isPlainSignedInt64Column(col collections.RowColumnDef) bool {
	if col.Type != collections.RowColInt64 || col.GeneratedExpr != "" || col.ArrayElementType != "" {
		return false
	}
	dt := strings.ToLower(strings.TrimSpace(col.DeclaredType))
	switch dt {
	case "", "bigint", "int8", "integer", "int", "int4", "smallint", "int2":
		return true
	default:
		return false
	}
}

func extractSimpleIntGuardConst(e Expr, params []ParamValue) (int64, bool) {
	switch n := e.(type) {
	case *LiteralExpr:
		if n.Val.Kind == query.KindInt64 {
			return n.Val.I64, true
		}
	case *UnaryExpr:
		if n.Op == query.OpNeg {
			if lit, ok := n.Child.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 && lit.Val.I64 != math.MinInt64 {
				return -lit.Val.I64, true
			}
		}
	case *ParamExpr:
		if n.Index >= 0 && n.Index < len(params) && !params[n.Index].IsVec && params[n.Index].Val.Kind == query.KindInt64 {
			return params[n.Index].Val.I64, true
		}
	}
	return 0, false
}

func matchSimpleIntGuardTargetCol(e Expr, targetQuals, targetColSet map[string]struct{}, effSchema *collections.RowSchema) (string, bool) {
	id, ok := e.(*IdentExpr)
	if !ok || id == nil || effSchema == nil {
		return "", false
	}
	var name string
	switch len(id.Parts) {
	case 1:
		name = id.Parts[0]
	case 2:
		if _, qok := targetQuals[id.Parts[0]]; !qok {
			return "", false
		}
		name = id.Parts[1]
	default:
		return "", false
	}
	if _, cok := targetColSet[name]; !cok || name == "_id" {
		return "", false
	}
	matched := false
	for _, c := range effSchema.Columns {
		if c.Name == name {
			if !isPlainSignedInt64Column(c) {
				return "", false
			}
			matched = true
			continue
		}
		if strings.EqualFold(c.Name, name) {
			return "", false
		}
	}
	if !matched {
		return "", false
	}
	return name, true
}

func extractSimpleIntGuardExpr(e Expr, targetQuals, targetColSet map[string]struct{}, effSchema *collections.RowSchema, params []ParamValue) (col string, sg sqlSimpleIntGuard, ok bool) {
	be, isBin := e.(*BinaryExpr)
	if !isBin || be == nil {
		return "", sqlSimpleIntGuard{}, false
	}
	switch be.Op {
	case query.OpGte, query.OpGt, query.OpLte, query.OpLt, query.OpEq, query.OpNeq:
	default:
		return "", sqlSimpleIntGuard{}, false
	}
	rhs, rok := extractSimpleIntGuardConst(be.Right, params)
	if !rok {
		return "", sqlSimpleIntGuard{}, false
	}
	if name, cok := matchSimpleIntGuardTargetCol(be.Left, targetQuals, targetColSet, effSchema); cok {
		return name, sqlSimpleIntGuard{op: be.Op, addend: 0, rhs: rhs}, true
	}
	lhsBin, lIsBin := be.Left.(*BinaryExpr)
	if !lIsBin || lhsBin == nil || (lhsBin.Op != query.OpAdd && lhsBin.Op != query.OpSub) {
		return "", sqlSimpleIntGuard{}, false
	}
	if name, cok := matchSimpleIntGuardTargetCol(lhsBin.Left, targetQuals, targetColSet, effSchema); cok {
		c, cOK := extractSimpleIntGuardConst(lhsBin.Right, params)
		if !cOK {
			return "", sqlSimpleIntGuard{}, false
		}
		if lhsBin.Op == query.OpSub {
			if c == math.MinInt64 {
				return "", sqlSimpleIntGuard{}, false
			}
			c = -c
		}
		return name, sqlSimpleIntGuard{op: be.Op, addend: c, rhs: rhs}, true
	}
	if lhsBin.Op == query.OpAdd {
		if name, cok := matchSimpleIntGuardTargetCol(lhsBin.Right, targetQuals, targetColSet, effSchema); cok {
			c, cOK := extractSimpleIntGuardConst(lhsBin.Left, params)
			if !cOK {
				return "", sqlSimpleIntGuard{}, false
			}
			return name, sqlSimpleIntGuard{op: be.Op, addend: c, rhs: rhs}, true
		}
	}
	return "", sqlSimpleIntGuard{}, false
}

func resolveGuardFromIntSlot(
	e Expr,
	targetQuals map[string]struct{},
	targetColSet map[string]struct{},
	joinedTbl *memTable,
	nTarget int,
) (int, bool) {
	id, ok := e.(*IdentExpr)
	if !ok || id == nil || joinedTbl == nil {
		return -1, false
	}
	var key string
	switch len(id.Parts) {
	case 1:
		if _, isT := targetColSet[id.Parts[0]]; isT {
			return -1, false
		}
		key = id.Parts[0]
	case 2:
		if _, isT := targetQuals[id.Parts[0]]; isT {
			return -1, false
		}
		key = id.Parts[0] + "." + id.Parts[1]
	default:
		return -1, false
	}
	idx, ok := joinedTbl.colIndex[key]
	if !ok || idx < nTarget {
		return -1, false
	}
	return idx, true
}

func compileSimpleIntGuardsDirect(
	rawGuard Expr,
	targetQuals map[string]struct{},
	targetColSet map[string]struct{},
	joinedTbl *memTable,
	nTarget int,
	meta collections.CollectionMeta,
	params []ParamValue,
	maxMem int64,
	joinUsedBytes int64,
) (string, string, []sqlSimpleIntGuard, bool) {
	p, c, g, _, ok := compileSimpleIntGuardsDirectCore(rawGuard, targetQuals, targetColSet, joinedTbl, nTarget, meta, params, maxMem, joinUsedBytes, false)
	return p, c, g, ok
}

func compileSimpleIntGuardsDirectCore(
	rawGuard Expr,
	targetQuals map[string]struct{},
	targetColSet map[string]struct{},
	joinedTbl *memTable,
	nTarget int,
	meta collections.CollectionMeta,
	params []ParamValue,
	maxMem int64,
	joinUsedBytes int64,
	usePool bool,
) (string, string, []sqlSimpleIntGuard, *[]sqlSimpleIntGuard, bool) {
	if rawGuard == nil || joinedTbl == nil || len(joinedTbl.rows) == 0 {
		return "", "", nil, nil, false
	}
	effSchema := meta.Options.RowSchema
	if effSchema == nil && meta.Options.DocumentConstraints != nil {
		effSchema = docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	}
	if effSchema == nil {
		return "", "", nil, nil, false
	}
	be, isBin := rawGuard.(*BinaryExpr)
	if !isBin || be == nil {
		return "", "", nil, nil, false
	}
	switch be.Op {
	case query.OpGte, query.OpGt, query.OpLte, query.OpLt, query.OpEq, query.OpNeq:
	default:
		return "", "", nil, nil, false
	}

	var rhsConst int64
	rhsSlot := -1
	if c, ok := extractSimpleIntGuardConst(be.Right, params); ok {
		rhsConst = c
	} else if s, ok := resolveGuardFromIntSlot(be.Right, targetQuals, targetColSet, joinedTbl, nTarget); ok {
		rhsSlot = s
	} else {
		return "", "", nil, nil, false
	}

	var colName string
	addSlot := -1
	var addConst int64
	subAddend := false

	if name, cok := matchSimpleIntGuardTargetCol(be.Left, targetQuals, targetColSet, effSchema); cok {
		colName = name
	} else {
		lhsBin, lIsBin := be.Left.(*BinaryExpr)
		if !lIsBin || lhsBin == nil || (lhsBin.Op != query.OpAdd && lhsBin.Op != query.OpSub) {
			return "", "", nil, nil, false
		}
		if name, cok := matchSimpleIntGuardTargetCol(lhsBin.Left, targetQuals, targetColSet, effSchema); cok {
			colName = name
			if c, ok := extractSimpleIntGuardConst(lhsBin.Right, params); ok {
				if lhsBin.Op == query.OpSub {
					if c == math.MinInt64 {
						return "", "", nil, nil, false
					}
					c = -c
				}
				addConst = c
			} else if s, ok := resolveGuardFromIntSlot(lhsBin.Right, targetQuals, targetColSet, joinedTbl, nTarget); ok {
				addSlot = s
				subAddend = lhsBin.Op == query.OpSub
			} else {
				return "", "", nil, nil, false
			}
		} else if lhsBin.Op == query.OpAdd {
			if name, cok := matchSimpleIntGuardTargetCol(lhsBin.Right, targetQuals, targetColSet, effSchema); cok {
				colName = name
				if c, ok := extractSimpleIntGuardConst(lhsBin.Left, params); ok {
					addConst = c
				} else if s, ok := resolveGuardFromIntSlot(lhsBin.Left, targetQuals, targetColSet, joinedTbl, nTarget); ok {
					addSlot = s
				} else {
					return "", "", nil, nil, false
				}
			} else {
				return "", "", nil, nil, false
			}
		} else {
			return "", "", nil, nil, false
		}
	}

	limit := maxMem
	if limit <= 0 {
		limit = query.DefaultMaxMemoryBytes
	}
	if joinUsedBytes < 0 {
		joinUsedBytes = 0
	}
	if joinUsedBytes >= limit {
		return "", "", nil, nil, false
	}
	const simpleIntGuardBytes int64 = 24
	if int64(len(joinedTbl.rows)) > (limit-joinUsedBytes)/simpleIntGuardBytes {
		return "", "", nil, nil, false
	}

	var (
		out      []sqlSimpleIntGuard
		outPoolH *[]sqlSimpleIntGuard
	)
	if usePool {
		out, outPoolH = getPooledSimpleIntGuards(len(joinedTbl.rows))
	} else {
		out = make([]sqlSimpleIntGuard, len(joinedTbl.rows))
	}
	for ri, row := range joinedTbl.rows {
		rhs := rhsConst
		if rhsSlot >= 0 {
			if rhsSlot >= len(row) || row[rhsSlot].Kind != query.KindInt64 {
				putPooledSimpleIntGuards(outPoolH)
				return "", "", nil, nil, false
			}
			rhs = row[rhsSlot].I64
		}
		add := addConst
		if addSlot >= 0 {
			if addSlot >= len(row) || row[addSlot].Kind != query.KindInt64 {
				putPooledSimpleIntGuards(outPoolH)
				return "", "", nil, nil, false
			}
			v := row[addSlot].I64
			if subAddend {
				if v == math.MinInt64 {
					putPooledSimpleIntGuards(outPoolH)
					return "", "", nil, nil, false
				}
				v = -v
			}
			add = v
		}
		out[ri] = sqlSimpleIntGuard{op: be.Op, addend: add, rhs: rhs}
	}
	return escapeRowFieldProjectorPath(colName), colName, out, outPoolH, true
}

func compileSimpleIntGuardsForRows(perRow []Expr, targetQuals, targetColSet map[string]struct{}, meta collections.CollectionMeta, params []ParamValue) (string, string, []sqlSimpleIntGuard) {
	if len(perRow) == 0 {
		return "", "", nil
	}
	effSchema := meta.Options.RowSchema
	if effSchema == nil && meta.Options.DocumentConstraints != nil {
		effSchema = docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	}
	if effSchema == nil {
		return "", "", nil
	}
	colName, g0, ok := extractSimpleIntGuardExpr(perRow[0], targetQuals, targetColSet, effSchema, params)
	if !ok {
		return "", "", nil
	}
	out := make([]sqlSimpleIntGuard, len(perRow))
	out[0] = g0
	for i := 1; i < len(perRow); i++ {
		ci, gi, iOK := extractSimpleIntGuardExpr(perRow[i], targetQuals, targetColSet, effSchema, params)
		if !iOK || ci != colName {
			return "", "", nil
		}
		out[i] = gi
	}
	return escapeRowFieldProjectorPath(colName), colName, out
}

type sqlRCGuardSpec struct {
	ctx              context.Context
	col              *collections.Collection
	meta             collections.CollectionMeta
	tableName        string
	alias            string
	params           []ParamValue
	qOpts            query.QueryOptions
	singleGuard      Expr
	perRowGuards     []Expr
	simpleIntCol     string
	simpleIntColName string
	simpleIntGuards  []sqlSimpleIntGuard
}

func (g *sqlRCGuardSpec) guardForRow(idx int) Expr {
	if g == nil {
		return nil
	}
	if g.singleGuard != nil {
		return g.singleGuard
	}
	if idx >= 0 && idx < len(g.perRowGuards) {
		return g.perRowGuards[idx]
	}
	if idx >= 0 && idx < len(g.simpleIntGuards) && g.simpleIntColName != "" {
		sg := g.simpleIntGuards[idx]
		targetAlias := dmlTargetAlias(g.tableName, g.alias)
		var lhs Expr
		if targetAlias != "" {
			lhs = &IdentExpr{Parts: []string{targetAlias, g.simpleIntColName}}
		} else {
			lhs = &IdentExpr{Parts: []string{g.simpleIntColName}}
		}
		if sg.addend != 0 {
			lhs = &BinaryExpr{Op: query.OpAdd, Left: lhs, Right: &LiteralExpr{Val: query.Int64Value(sg.addend)}}
		}
		return &BinaryExpr{Op: sg.op, Left: lhs, Right: &LiteralExpr{Val: query.Int64Value(sg.rhs)}}
	}
	return nil
}

func (g *sqlRCGuardSpec) newEvaluator(idx int, staged map[string]map[string][]byte) (*txWhereEvaluator, error) {
	expr := g.guardForRow(idx)
	if expr == nil {
		return nil, nil
	}
	return newTxWhereEvaluator(g.ctx, g.col, g.meta, staged, g.tableName, g.alias, expr, g.params, g.qOpts)
}

func isSpeculativeValuesJoinMemFallback(guardConjuncts []Expr, err error) bool {
	return len(guardConjuncts) > 0 && errors.Is(err, query.ErrMemoryLimitExceeded)
}

func evalValuesJoinNoLockInTx(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	targetTable string,
	targetAlias string,
	fromRef *TableRef,
	fromJoins []*JoinClause,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
) (*multiDMLJoinResult, bool, int64, error) {
	txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, b *memBudget) (*memTable, error) {
		return loadCollectionToMemTableInTx(loadCtx, loadCol, tx, stagedTemplateJSON, name, alias, qOpts, b)
	}
	pointLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, candIDs [][]byte, b *memBudget) (*memTable, error) {
		return loadCollectionRowsByIDs(loadCtx, loadCol, tx, stagedTemplateJSON, name, alias, candIDs, b)
	}
	budget := newMemBudget(qOpts)
	joinRes, err := evalMultiDMLJoin(withMultiDMLPointLoader(withMultiDMLSkipRCLock(ctx), pointLoader), mgr, targetTable, targetAlias, fromRef, fromJoins, where, params, qOpts, budget, txLoader)
	if err != nil {
		return nil, false, 0, err
	}
	return joinRes, joinRes.usedPKFastPath, budget.used, nil
}

func hasDuplicateTargetIDs(ids [][]byte) bool {
	if len(ids) <= 1 {
		return false
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		s := string(id)
		if _, dup := seen[s]; dup {
			return true
		}
		seen[s] = struct{}{}
	}
	return false
}

func evalSimpleIntGuardScalar(sg sqlSimpleIntGuard, sc collections.ProjectedScalar) (matched bool, handled bool) {
	switch sc.Kind {
	case collections.ProjectedScalarInt64:
		return sg.evalInt64(sc.Int64)
	case collections.ProjectedScalarMissing, collections.ProjectedScalarNull:
		return false, true
	default:
		return false, false
	}
}

func filterGuardedCandidates(
	ctx context.Context,
	tx *collections.Transaction,
	tableName string,
	stagedTemplateJSON map[string]map[string][]byte,
	candidateIDs [][]byte,
	rowOpsList [][]compiledUpdateOp,
	guardSpec *sqlRCGuardSpec,
	joinedTbl *memTable,
	nTarget int,
) (keptIDs [][]byte, keptOps [][]compiledUpdateOp, keptGuards []Expr, keptSimpleGuards []sqlSimpleIntGuard, err error) {
	keptIDs, _, keptOps, keptGuards, keptSimpleGuards, err = filterGuardedCandidatesWithDocs(ctx, tx, tableName, stagedTemplateJSON, candidateIDs, nil, rowOpsList, guardSpec, joinedTbl, nTarget)
	return keptIDs, keptOps, keptGuards, keptSimpleGuards, err
}

func filterGuardedCandidatesWithDocs(
	ctx context.Context,
	tx *collections.Transaction,
	tableName string,
	stagedTemplateJSON map[string]map[string][]byte,
	candidateIDs [][]byte,
	candidateRawDocs [][]byte,
	rowOpsList [][]compiledUpdateOp,
	guardSpec *sqlRCGuardSpec,
	joinedTbl *memTable,
	nTarget int,
) (keptIDs [][]byte, keptRawDocs [][]byte, keptOps [][]compiledUpdateOp, keptGuards []Expr, keptSimpleGuards []sqlSimpleIntGuard, err error) {
	var alignedRawDocs [][]byte
	if len(candidateRawDocs) == len(candidateIDs) && len(candidateIDs) > 0 {
		alignedRawDocs = candidateRawDocs
	}
	if guardSpec == nil || len(candidateIDs) == 0 {
		return candidateIDs, alignedRawDocs, rowOpsList, nil, nil, nil
	}
	if guardSpec.singleGuard == nil &&
		guardSpec.simpleIntColName != "" &&
		len(guardSpec.simpleIntGuards) == len(candidateIDs) &&
		joinedTbl != nil &&
		len(joinedTbl.rows) == len(candidateIDs) &&
		len(stagedTemplateJSON[tableName]) == 0 {
		col := guardSpec.simpleIntColName
		colSlot := -1
		if guardSpec.alias != "" {
			if idx, ok := joinedTbl.colIndex[guardSpec.alias+"."+col]; ok && idx >= 0 && idx < nTarget {
				colSlot = idx
			}
		}
		if colSlot < 0 && tableName != "" {
			if idx, ok := joinedTbl.colIndex[tableName+"."+col]; ok && idx >= 0 && idx < nTarget {
				colSlot = idx
			}
		}
		if colSlot < 0 && tableName != "" {
			if bare := bareTableQualifier(tableName); bare != "" {
				if idx, ok := joinedTbl.colIndex[bare+"."+col]; ok && idx >= 0 && idx < nTarget {
					colSlot = idx
				}
			}
		}
		if colSlot < 0 {
			if idx, ok := joinedTbl.colIndex[col]; ok && idx >= 0 && idx < nTarget {
				colSlot = idx
			}
		}
		if colSlot >= 0 && (colSlot >= len(joinedTbl.columns) || joinedTbl.columns[colSlot] == col) {
			allHandled := true
			allPassed := true
			var passedIdx []int
			for i, row := range joinedTbl.rows {
				if i&255 == 0 {
					if cErr := ctx.Err(); cErr != nil {
						return nil, nil, nil, nil, nil, cErr
					}
				}
				if colSlot >= len(row) {
					allHandled = false
					break
				}
				val := row[colSlot]
				var matched bool
				switch val.Kind {
				case query.KindMissing, query.KindNull:
					matched = false
				case query.KindInt64:
					var handled bool
					matched, handled = guardSpec.simpleIntGuards[i].evalInt64(val.I64)
					if !handled {
						allHandled = false
					}
				default:
					allHandled = false
				}
				if !allHandled {
					break
				}
				if matched {
					if !allPassed {
						passedIdx = append(passedIdx, i)
					}
				} else if allPassed {
					allPassed = false
					passedIdx = make([]int, i, len(joinedTbl.rows)-1)
					for j := 0; j < i; j++ {
						passedIdx[j] = j
					}
				}
			}
			if allHandled {
				sqlFilterGuardedJoinedFastPathHits.Add(1)
				if allPassed {
					return candidateIDs, alignedRawDocs, rowOpsList, guardSpec.perRowGuards, guardSpec.simpleIntGuards, nil
				}
				if len(passedIdx) == 0 {
					return nil, nil, nil, nil, nil, nil
				}
				idsOut := make([][]byte, len(passedIdx))
				if alignedRawDocs != nil {
					keptRawDocs = make([][]byte, len(passedIdx))
				}
				if rowOpsList != nil {
					keptOps = make([][]compiledUpdateOp, len(passedIdx))
				}
				if guardSpec.perRowGuards != nil {
					keptGuards = make([]Expr, len(passedIdx))
				}
				if guardSpec.simpleIntGuards != nil {
					keptSimpleGuards = make([]sqlSimpleIntGuard, len(passedIdx))
				}
				for k, idx := range passedIdx {
					idsOut[k] = candidateIDs[idx]
					if alignedRawDocs != nil {
						keptRawDocs[k] = alignedRawDocs[idx]
					}
					if rowOpsList != nil {
						keptOps[k] = rowOpsList[idx]
					}
					if guardSpec.perRowGuards != nil {
						keptGuards[k] = guardSpec.perRowGuards[idx]
					}
					if guardSpec.simpleIntGuards != nil {
						keptSimpleGuards[k] = guardSpec.simpleIntGuards[idx]
					}
				}
				return idsOut, keptRawDocs, keptOps, keptGuards, keptSimpleGuards, nil
			}
		}
	}
	var sharedEval *txWhereEvaluator
	defer func() {
		if sharedEval != nil {
			sharedEval.close()
		}
	}()
	var (
		sharedIntProj *collections.RowFieldProjector
		intScalars    [1]collections.ProjectedScalar
	)
	if guardSpec.simpleIntCol != "" && guardSpec.col != nil && len(guardSpec.simpleIntGuards) == len(candidateIDs) {
		p, pErr := guardSpec.col.NewRowFieldProjector([]string{guardSpec.simpleIntCol}, collections.RowFieldProjectorOptions{})
		if pErr == nil {
			sharedIntProj = p
			defer func() { _ = sharedIntProj.Close() }()
		}
	}
	evalRow := func(idx int, id, doc []byte) (bool, error) {
		if guardSpec.singleGuard != nil {
			return sharedEval.evalBool(id, doc)
		}
		if sharedIntProj != nil {
			if _, hasStaged := lookupStagedTemplateJSON(stagedTemplateJSON, tableName, id); !hasStaged {
				if _, pErr := sharedIntProj.Extract(doc, intScalars[:]); pErr == nil {
					if matched, handled := evalSimpleIntGuardScalar(guardSpec.simpleIntGuards[idx], intScalars[0]); handled {
						return matched, nil
					}
				}
			}
		}
		ev, eErr := guardSpec.newEvaluator(idx, stagedTemplateJSON)
		if eErr != nil {
			return false, eErr
		}
		defer ev.close()
		return ev.evalBool(id, doc)
	}
	// Compile and validate a shared guard BEFORE checking row existence so
	// compile/type errors (e.g. invalid UUID literal) surface even when the
	// target PK is absent.
	if guardSpec.singleGuard != nil {
		ev, eErr := guardSpec.newEvaluator(0, stagedTemplateJSON)
		if eErr != nil {
			return nil, nil, nil, nil, nil, eErr
		}
		sharedEval = ev
	}
	var curBuf []byte
	passedIdx := make([]int, 0, len(candidateIDs))
	for i, id := range candidateIDs {
		if cErr := ctx.Err(); cErr != nil {
			return nil, nil, nil, nil, nil, cErr
		}
		cur, found, gErr := tx.GetInto(tableName, id, curBuf[:0])
		if gErr != nil {
			return nil, nil, nil, nil, nil, gErr
		}
		if cap(cur) <= sqlUpdateCurBufMaxRetainBytes {
			curBuf = cur[:0]
		} else {
			curBuf = nil
		}
		if !found {
			continue
		}
		ok, eErr := evalRow(i, id, cur)
		if eErr != nil {
			return nil, nil, nil, nil, nil, eErr
		}
		if ok {
			passedIdx = append(passedIdx, i)
		}
	}
	if len(passedIdx) == len(candidateIDs) {
		return candidateIDs, alignedRawDocs, rowOpsList, guardSpec.perRowGuards, guardSpec.simpleIntGuards, nil
	}
	if len(passedIdx) == 0 {
		return nil, nil, nil, nil, nil, nil
	}
	idsOut := make([][]byte, len(passedIdx))
	if alignedRawDocs != nil {
		keptRawDocs = make([][]byte, len(passedIdx))
	}
	if rowOpsList != nil {
		keptOps = make([][]compiledUpdateOp, len(passedIdx))
	}
	if guardSpec.perRowGuards != nil {
		keptGuards = make([]Expr, len(passedIdx))
	}
	if guardSpec.simpleIntGuards != nil {
		keptSimpleGuards = make([]sqlSimpleIntGuard, len(passedIdx))
	}
	for k, idx := range passedIdx {
		idsOut[k] = candidateIDs[idx]
		if alignedRawDocs != nil {
			keptRawDocs[k] = alignedRawDocs[idx]
		}
		if rowOpsList != nil {
			keptOps[k] = rowOpsList[idx]
		}
		if guardSpec.perRowGuards != nil {
			keptGuards[k] = guardSpec.perRowGuards[idx]
		}
		if guardSpec.simpleIntGuards != nil {
			keptSimpleGuards[k] = guardSpec.simpleIntGuards[idx]
		}
	}
	return idsOut, keptRawDocs, keptOps, keptGuards, keptSimpleGuards, nil
}

type sqlRCRebaseBatchState struct {
	rebaseCtx       context.Context
	mgr             *collections.CollectionManager
	col             *collections.Collection
	schema          *collections.RowSchema
	dc              *collections.DocumentConstraints
	effSchema       *collections.RowSchema
	tx              *collections.Transaction
	tableName       string
	targetIDs       [][]byte
	single          []compiledUpdateOp
	perRow          [][]compiledUpdateOp
	format          collections.DocumentFormat
	ownStmtMat      bool
	hasDomainInc    bool
	hasNarrowIntInc bool
	hasChecks       bool
	hasNotNullInc   bool
	incPaths        []string
	guardSpec       *sqlRCGuardSpec

	stagePatchSlab     sqlPatchDocSlab
	commitMat          *collections.StoredDocumentJSONMaterializer
	commitProj         *collections.RowFieldProjector
	commitGuardEval    *txWhereEvaluator
	commitGuardProj    *collections.RowFieldProjector
	commitGuardScalars [1]collections.ProjectedScalar
	commitPatchSlab    sqlPatchDocSlab
}

func (s *sqlRCRebaseBatchState) apply(
	id []byte,
	rowOps []compiledUpdateOp,
	rowNarrow bool,
	docBytes []byte,
	activeMat *collections.StoredDocumentJSONMaterializer,
	activeProj *collections.RowFieldProjector,
	activeProjPaths []string,
) ([]byte, bool, error) {
	return s.applyInto(id, rowOps, rowNarrow, docBytes, activeMat, activeProj, activeProjPaths, nil)
}

func (s *sqlRCRebaseBatchState) acquireCommitMat() (*collections.StoredDocumentJSONMaterializer, error) {
	if s.commitMat == nil {
		m, err := s.col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		s.commitMat = m
		sqlRCCommitRebaseMaterializerOpens.Add(1)
		return m, nil
	}
	sqlRCCommitRebaseMaterializerReuses.Add(1)
	return s.commitMat, nil
}

func (s *sqlRCRebaseBatchState) applyInto(
	id []byte,
	rowOps []compiledUpdateOp,
	rowNarrow bool,
	docBytes []byte,
	activeMat *collections.StoredDocumentJSONMaterializer,
	activeProj *collections.RowFieldProjector,
	activeProjPaths []string,
	patchSlab *sqlPatchDocSlab,
) ([]byte, bool, error) {
	return s.applyIntoCore(id, rowOps, rowNarrow, docBytes, activeMat, activeProj, activeProjPaths, patchSlab, false, false)
}

func (s *sqlRCRebaseBatchState) applyIntoCore(
	id []byte,
	rowOps []compiledUpdateOp,
	rowNarrow bool,
	docBytes []byte,
	activeMat *collections.StoredDocumentJSONMaterializer,
	activeProj *collections.RowFieldProjector,
	activeProjPaths []string,
	patchSlab *sqlPatchDocSlab,
	useLazyCommitMat bool,
	propagateMatNotFound bool,
) ([]byte, bool, error) {
	var dst []byte
	if patchSlab != nil {
		if s.format == collections.DocumentFormatTemplateV1 && s.col != nil {
			dst = patchSlab.reserveDst(len(docBytes))
		} else if s.format == collections.DocumentFormatJSON {
			dst = patchSlab.reserveDst(len(docBytes) + 32)
		}
	}
	if s.format == collections.DocumentFormatJSON && !s.hasChecks && !s.hasNarrowIntInc && !s.hasDomainInc && !rowSchemaHasGeneratedCols(s.schema) && len(rowOps) == 1 {
		if repl, chg, handled, fErr := tryFastFlatJSONGuardAndSingleIntIncIntoCore(dst, docBytes, "", false, sqlSimpleIntGuard{}, rowOps[0], true); handled {
			if fErr != nil {
				return nil, false, fErr
			}
			if !chg {
				return nil, false, nil
			}
			if dst != nil {
				repl = patchSlab.finish(dst, repl)
			}
			return repl, true, nil
		}
	}
	var (
		repl               []byte
		patchedJSON        []byte
		chg                bool
		notNullIncVerified bool
		pErr               error
	)
	var lazyState *sqlRCRebaseBatchState
	if useLazyCommitMat {
		lazyState = s
	}
	if (useLazyCommitMat || propagateMatNotFound) && !rowSchemaHasGeneratedCols(s.schema) && len(rowOps) > 0 && !hasDeferredDefaultOps(rowOps) {
		repl, patchedJSON, chg, notNullIncVerified, pErr = patchDocBytesForTxWithMatProjIntoCore(dst, s.col, s.format, docBytes, nil, false, rowOps, activeMat, activeProj, activeProjPaths, lazyState, propagateMatNotFound)
	} else {
		repl, patchedJSON, chg, notNullIncVerified, pErr = patchDocBytesWithGeneratedColsMatProjIntoCore(dst, s.rebaseCtx, s.mgr, s.col, s.schema, s.tableName, id, s.format, docBytes, nil, false, rowOps, activeMat, activeProj, activeProjPaths, lazyState, propagateMatNotFound)
	}
	if pErr != nil {
		var se *SQLStateError
		if !errors.As(pErr, &se) && (errors.Is(pErr, collections.ErrBSONIncOverflow) || strings.Contains(strings.ToLower(pErr.Error()), "overflow")) {
			return nil, false, schemaErr("22003", "%s", pErr.Error())
		}
		return nil, false, pErr
	}
	rowHasNotNullInc := s.hasNotNullInc && (s.single != nil || rowOpsHaveNotNullInc(rowOps))
	needNotNullCheck := rowHasNotNullInc && !notNullIncVerified
	if !chg {
		if needNotNullCheck {
			nt, tErr := extractSchemaTupleFromTxDoc(s.col, s.format, docBytes, nil, false, id, s.effSchema)
			if tErr != nil {
				return nil, false, tErr
			}
			if nnErr := checkDocConstraintsNotNullOnIncOps(rowOps, s.effSchema, nt); nnErr != nil {
				return nil, false, nnErr
			}
		}
		return nil, false, nil
	}
	if dst != nil {
		repl = patchSlab.finish(dst, repl)
	}
	if s.hasDomainInc {
		if dErr := validateDomainIncOpsOnTxDocWithDC(s.rebaseCtx, s.mgr, s.col, s.schema, s.dc, s.tableName, id, s.format, repl, patchedJSON, rowOps); dErr != nil {
			return nil, false, dErr
		}
	}
	if rowNarrow || s.hasChecks || needNotNullCheck {
		effSchema := s.effSchema
		if effSchema == nil {
			effSchema = s.schema
		}
		nt, tErr := extractSchemaTupleFromTxDoc(s.col, s.format, repl, patchedJSON, len(patchedJSON) > 0, id, effSchema)
		if tErr != nil {
			return nil, false, tErr
		}
		if needNotNullCheck {
			if nnErr := checkDocConstraintsNotNullOnIncOps(rowOps, effSchema, nt); nnErr != nil {
				return nil, false, nnErr
			}
		}
		if rowNarrow {
			if wErr := checkSignedIntWidthBounds(rowOps, effSchema, nt); wErr != nil {
				return nil, false, wErr
			}
		}
		if s.hasChecks {
			if cErr := validateCheckConstraintsOnTupleContext(s.rebaseCtx, s.tableName, s.schema, nt); cErr != nil {
				return nil, false, cErr
			}
		}
	}
	return repl, true, nil
}

func (s *sqlRCRebaseBatchState) canConcurrentFlatJSONRebase() bool {
	if s == nil || s.format != collections.DocumentFormatJSON || s.hasChecks || s.hasNarrowIntInc || s.hasDomainInc || rowSchemaHasGeneratedCols(s.schema) {
		return false
	}
	if s.guardSpec != nil {
		if s.guardSpec.singleGuard != nil || s.guardSpec.simpleIntColName == "" || len(s.guardSpec.simpleIntGuards) != len(s.targetIDs) {
			return false
		}
	}
	if s.single != nil {
		return len(s.single) == 1 && s.single[0].Kind == updateOpInc && !s.single[0].IsFloat && !s.single[0].IsUint && s.single[0].DefaultCol == nil && s.single[0].RowCol != nil && s.single[0].RowCol.Type == collections.RowColInt64 && s.single[0].Path == s.single[0].RowCol.Name
	}
	if len(s.perRow) == 0 || len(s.perRow) != len(s.targetIDs) {
		return false
	}
	for i := range s.perRow {
		rowOps := s.perRow[i]
		if len(rowOps) != 1 {
			return false
		}
		op := rowOps[0]
		if op.Kind != updateOpInc || op.IsFloat || op.IsUint || op.DefaultCol != nil || op.RowCol == nil || op.RowCol.Type != collections.RowColInt64 || op.Path != op.RowCol.Name {
			return false
		}
	}
	return true
}

func (s *sqlRCRebaseBatchState) tryApplyCommitRebaseStateless(idx int, docBytes []byte) ([]byte, bool, bool, error) {
	return s.tryApplyCommitRebaseStatelessInto(idx, docBytes, nil)
}

func (s *sqlRCRebaseBatchState) tryApplyCommitRebaseStatelessInto(idx int, docBytes, dst []byte) ([]byte, bool, bool, error) {
	if s == nil || s.format != collections.DocumentFormatJSON || s.hasChecks || s.hasNarrowIntInc || s.hasDomainInc || rowSchemaHasGeneratedCols(s.schema) {
		return nil, false, false, nil
	}
	var (
		hasGuard bool
		guardCol string
		guard    sqlSimpleIntGuard
	)
	if s.guardSpec != nil {
		if s.guardSpec.singleGuard != nil || s.guardSpec.simpleIntColName == "" || idx < 0 || idx >= len(s.guardSpec.simpleIntGuards) {
			return nil, false, false, nil
		}
		hasGuard = true
		guardCol = s.guardSpec.simpleIntColName
		guard = s.guardSpec.simpleIntGuards[idx]
	}
	rowOps := s.single
	if s.perRow != nil {
		if idx < 0 || idx >= len(s.perRow) {
			return nil, false, false, nil
		}
		rowOps = s.perRow[idx]
	}
	if len(rowOps) != 1 {
		return nil, false, false, nil
	}
	return tryFastFlatJSONGuardAndSingleIntIncIntoCore(dst, docBytes, guardCol, hasGuard, guard, rowOps[0], true)
}

func (s *sqlRCRebaseBatchState) applyCommitRebase(idx int, docBytes []byte) ([]byte, bool, error) {
	if s != nil && s.format == collections.DocumentFormatJSON && !s.hasChecks && !s.hasNarrowIntInc && !s.hasDomainInc && !rowSchemaHasGeneratedCols(s.schema) {
		dst := s.commitPatchSlab.reserveDst(len(docBytes) + 32)
		if repl, chg, handled, err := s.tryApplyCommitRebaseStatelessInto(idx, docBytes, dst); handled {
			if err != nil {
				return nil, false, err
			}
			if !chg {
				return nil, false, nil
			}
			if dst != nil {
				repl = s.commitPatchSlab.finish(dst, repl)
			}
			return repl, true, nil
		}
	}
	id := s.targetIDs[idx]
	if s.guardSpec != nil {
		fastChecked := false
		if s.guardSpec.simpleIntCol != "" && s.guardSpec.col != nil && idx >= 0 && idx < len(s.guardSpec.simpleIntGuards) {
			if s.commitGuardProj == nil {
				if p, pErr := s.guardSpec.col.NewRowFieldProjector([]string{s.guardSpec.simpleIntCol}, collections.RowFieldProjectorOptions{}); pErr == nil {
					s.commitGuardProj = p
				}
			}
			if s.commitGuardProj != nil {
				_, pErr := s.commitGuardProj.Extract(docBytes, s.commitGuardScalars[:])
				if pErr != nil && isTemplateV1NotFoundError(pErr) {
					_ = s.commitGuardProj.Close()
					s.commitGuardProj = nil
					if p, reErr := s.guardSpec.col.NewRowFieldProjector([]string{s.guardSpec.simpleIntCol}, collections.RowFieldProjectorOptions{}); reErr == nil {
						s.commitGuardProj = p
						_, pErr = s.commitGuardProj.Extract(docBytes, s.commitGuardScalars[:])
					}
				}
				if pErr == nil {
					if matched, handled := evalSimpleIntGuardScalar(s.guardSpec.simpleIntGuards[idx], s.commitGuardScalars[0]); handled {
						if !matched {
							return nil, false, collections.ErrTxnConflict
						}
						fastChecked = true
					}
				}
			}
		}
		if !fastChecked {
			var (
				ev   *txWhereEvaluator
				gErr error
			)
			if s.guardSpec.singleGuard != nil {
				if s.commitGuardEval == nil {
					s.commitGuardEval, gErr = s.guardSpec.newEvaluator(0, nil)
					if gErr != nil {
						return nil, false, gErr
					}
				}
				ev = s.commitGuardEval
			} else {
				ev, gErr = s.guardSpec.newEvaluator(idx, nil)
				if gErr != nil {
					return nil, false, gErr
				}
				defer ev.close()
			}
			ok, eErr := ev.evalBool(id, docBytes)
			if eErr != nil && s.guardSpec.singleGuard != nil && isTemplateV1NotFoundError(eErr) {
				s.commitGuardEval.close()
				s.commitGuardEval = nil
				s.commitGuardEval, gErr = s.guardSpec.newEvaluator(0, nil)
				if gErr != nil {
					return nil, false, gErr
				}
				ok, eErr = s.commitGuardEval.evalBool(id, docBytes)
			}
			if eErr != nil {
				return nil, false, eErr
			}
			if !ok {
				return nil, false, collections.ErrTxnConflict
			}
		}
	}
	var activeMat *collections.StoredDocumentJSONMaterializer
	if !s.ownStmtMat && s.format == collections.DocumentFormatTemplateV1 {
		activeMat = lookupCachedTxMaterializer(s.tx, s.col)
		if activeMat != nil {
			txMaterializerReuseHits.Add(1)
		}
	}
	useLazyCommitMat := activeMat == nil && s.format == collections.DocumentFormatTemplateV1 && s.col != nil
	rowOps := s.single
	if s.perRow != nil {
		rowOps = s.perRow[idx]
	}
	rowNarrow := s.hasNarrowIntInc && (s.single != nil || opsHaveNarrowSignedIntInc(rowOps))

	var (
		activeProj      *collections.RowFieldProjector
		activeProjPaths []string
	)
	if s.format == collections.DocumentFormatTemplateV1 && s.col != nil && len(s.incPaths) > 0 && hasIncOp(rowOps) {
		if s.commitProj == nil {
			p, pErr := s.col.NewRowFieldProjector(s.incPaths, collections.RowFieldProjectorOptions{})
			if pErr != nil {
				return nil, false, pErr
			}
			s.commitProj = p
			sqlRCCommitRebaseProjectorOpens.Add(1)
		} else {
			sqlRCCommitRebaseProjectorReuses.Add(1)
		}
		activeProj = s.commitProj
		activeProjPaths = s.incPaths
	}

	repl, chg, err := s.applyIntoCore(id, rowOps, rowNarrow, docBytes, activeMat, activeProj, activeProjPaths, &s.commitPatchSlab, useLazyCommitMat, useLazyCommitMat)
	if err != nil && (activeProj != nil || (useLazyCommitMat && s.commitMat != nil)) && isTemplateV1NotFoundError(err) {
		if activeProj != nil {
			_ = s.commitProj.Close()
			s.commitProj = nil
			sqlRCCommitRebaseProjectorCloses.Add(1)
			p, pErr := s.col.NewRowFieldProjector(s.incPaths, collections.RowFieldProjectorOptions{})
			if pErr != nil {
				return nil, false, pErr
			}
			s.commitProj = p
			sqlRCCommitRebaseProjectorOpens.Add(1)
			sqlRCCommitRebaseProjectorRefreshes.Add(1)
			activeProj = s.commitProj
		}
		retryLazy := useLazyCommitMat
		if useLazyCommitMat && s.commitMat != nil {
			_ = s.commitMat.Close()
			s.commitMat = nil
			sqlRCCommitRebaseMaterializerCloses.Add(1)
			m, mErr := s.col.NewStoredDocumentJSONMaterializer()
			if mErr != nil {
				return nil, false, mErr
			}
			s.commitMat = m
			sqlRCCommitRebaseMaterializerOpens.Add(1)
			sqlRCCommitRebaseMaterializerRefreshes.Add(1)
			activeMat = s.commitMat
			retryLazy = false
		} else if !s.ownStmtMat {
			if refreshedMat := lookupCachedTxMaterializer(s.tx, s.col); refreshedMat != nil {
				activeMat = refreshedMat
				retryLazy = false
			}
		}
		return s.applyIntoCore(id, rowOps, rowNarrow, docBytes, activeMat, activeProj, activeProjPaths, &s.commitPatchSlab, retryLazy, false)
	}
	return repl, chg, err
}

func (s *sqlRCRebaseBatchState) releaseCommitReaders() {
	if s == nil {
		return
	}
	if s.commitGuardEval != nil {
		s.commitGuardEval.close()
		s.commitGuardEval = nil
	}
	if s.commitGuardProj != nil {
		_ = s.commitGuardProj.Close()
		s.commitGuardProj = nil
	}
	if s.commitMat != nil {
		_ = s.commitMat.Close()
		s.commitMat = nil
		sqlRCCommitRebaseMaterializerCloses.Add(1)
	}
	if s.commitProj != nil {
		_ = s.commitProj.Close()
		s.commitProj = nil
		sqlRCCommitRebaseProjectorCloses.Add(1)
	}
}

func (s *sqlRCRebaseBatchState) closeCommitResources() {
	if s == nil {
		return
	}
	s.releaseCommitReaders()
	// commitPatchSlab is only live during a single commit/validate attempt.
	// stagePatchSlab MUST NOT be released here because closeCommitResources is
	// a per-attempt callback (not a tx-close callback) and staged writes may
	// remain live across ordinary==true staging, tx.Validate, ROLLBACK TO
	// SAVEPOINT, and Commit() retries.
	s.commitPatchSlab.release()
}

func execUpdateInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedUpdateInTx(ctx, conn, mgr, tx, stagedTemplateJSON, partMeta, stmt, params, qOpts)
	}
	meta, err := tx.MetaView(stmt.Table)
	if err != nil {
		return 0, err
	}
	ctx = conn.withStagedSerialCtx(ctx, tx, stmt.Table)
	col := openCollectionSharedOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)
	hasChecks := meta.Options.RowSchema != nil && len(meta.Options.RowSchema.CheckConstraints) > 0
	hasFKs := conn != nil && conn.tableHasForeignKeysInTx(tx, stmt.Table)
	hasConstraints := conn != nil && (hasChecks || hasFKs)
	if meta.Options.RowSchema == nil {
		if err := docConstraintsRejectPKUpdate(meta.Options.DocumentConstraints, stmt.Table, stmt.Assignments); err != nil {
			return 0, err
		}
	}
	touchesPK := updateAssignmentsTouchPrimaryKey(meta.Options.RowSchema, meta.Options.DocumentConstraints, stmt.Assignments)
	partGuard := childPartitionBoundsGuardFromCtx(ctx, stmt.Table)
	hasStagedTableDDL := false
	if tx != nil && tx.HasStagedDDL() {
		for _, ddl := range tx.StagedDDLCollections() {
			if ddl.Name == stmt.Table && (ddl.StagedCreated || ddl.StagedDropped || ddl.SchemaAltered) {
				hasStagedTableDDL = true
				break
			}
		}
	}
	rlsEnabled := (col != nil && col.RLSPolicy().Enabled) || (col == nil && mgr != nil && mgr.CollectionRLSPolicy(stmt.Table).Enabled)
	deltaRebaseBaseEligible := tx != nil &&
		tx.Isolation() == collections.IsolationReadCommitted &&
		!hasStagedTableDDL &&
		col != nil &&
		(meta.Options.RowSchema != nil || meta.Options.DocumentConstraints != nil) &&
		len(stmt.Returning) == 0 &&
		!touchesPK &&
		partGuard == nil &&
		!tableHasTriggers(mgr, stmt.Table) &&
		!hasFKs &&
		!rlsEnabled

	rcLock := shouldRCLockDML(ctx, tx, stmt.Table)
	var lockTracker *pooledStmtRowLockTracker

	stageDeltaRebasesWithDocs := func(targetIDs [][]byte, preloadedDocs [][]byte, single []compiledUpdateOp, perRow [][]compiledUpdateOp, guardSpec *sqlRCGuardSpec) (int64, error) {
		schema := meta.Options.RowSchema
		dc := meta.Options.DocumentConstraints
		effSchema := schema
		if effSchema == nil && dc != nil {
			effSchema = docConstraintsEffectiveRowSchema(dc)
		}
		hasChecks := schema != nil && len(schema.CheckConstraints) > 0
		hasNotNullInc := schema == nil && dc != nil && func() bool {
			if single != nil {
				return rowOpsHaveNotNullInc(single)
			}
			for _, rOps := range perRow {
				if rowOpsHaveNotNullInc(rOps) {
					return true
				}
			}
			return false
		}()
		rebaseCtx := context.WithoutCancel(ctx)
		hasNarrowIntInc := false
		if single != nil {
			hasNarrowIntInc = opsHaveNarrowSignedIntInc(single)
		} else if len(perRow) > 0 {
			firstOps := perRow[0]
			if opsHaveNarrowSignedIntInc(firstOps) {
				hasNarrowIntInc = true
			} else {
				for _, rOps := range perRow[1:] {
					sameShape := len(rOps) == len(firstOps)
					if sameShape {
						for j := range firstOps {
							if rOps[j].Kind != firstOps[j].Kind ||
								rOps[j].IsFloat != firstOps[j].IsFloat ||
								rOps[j].IsUint != firstOps[j].IsUint ||
								rOps[j].RowCol != firstOps[j].RowCol {
								sameShape = false
								break
							}
						}
					}
					if !sameShape && opsHaveNarrowSignedIntInc(rOps) {
						hasNarrowIntInc = true
						break
					}
				}
			}
		}
		hasDomainInc := false
		if mgr != nil {
			enumCols, eErr := loadTableEnumColumnsCtx(rebaseCtx, mgr, stmt.Table)
			if eErr != nil {
				return 0, eErr
			}
			if len(enumCols) > 0 {
				opsHaveDomain := func(rOps []compiledUpdateOp) bool {
					for _, op := range rOps {
						if op.Kind == updateOpInc {
							if ut, ok := enumCols[op.Path]; ok && ut.Kind == UserTypeDomain {
								return true
							}
						}
					}
					return false
				}
				if single != nil {
					hasDomainInc = opsHaveDomain(single)
				} else {
					for _, rOps := range perRow {
						if opsHaveDomain(rOps) {
							hasDomainInc = true
							break
						}
					}
				}
			}
		}
		var (
			stmtMat    *collections.StoredDocumentJSONMaterializer
			stmtPooled collections.PooledBorrowedMaterializer
			ownStmtMat bool
			stmtProj   *collections.RowFieldProjector
			incPaths   []string
		)
		if format == collections.DocumentFormatTemplateV1 && col != nil && len(targetIDs) > 0 {
			appendIncPath := func(path string) {
				for _, existing := range incPaths {
					if existing == path {
						return
					}
				}
				incPaths = append(incPaths, path)
			}
			if single != nil {
				for _, op := range single {
					if op.Kind == updateOpInc {
						appendIncPath(op.Path)
					}
				}
			} else {
				for _, rOps := range perRow {
					for _, op := range rOps {
						if op.Kind == updateOpInc {
							appendIncPath(op.Path)
						}
					}
				}
			}
			var mErr error
			stmtMat, stmtPooled, ownStmtMat, mErr = conn.acquireTxMaterializer(tx, col)
			if mErr != nil {
				return 0, mErr
			}
			if ownStmtMat {
				defer releaseTxMatRef(stmtMat, stmtPooled)
			} else {
				defer drainRetiredTxMaterializers(tx)
			}
			if len(incPaths) > 0 {
				var pErr error
				stmtProj, pErr = col.NewRowFieldProjector(incPaths, collections.RowFieldProjectorOptions{})
				if pErr != nil {
					return 0, pErr
				}
				defer func() { _ = stmtProj.Close() }()
			}
		}
		// LIFO defer order: stagingActive flips false BEFORE stmtProj.Close(),
		// drainRetiredTxMaterializers(tx), and stmtMat.Close() (or Commit/Rollback
		// tx-materializer cleanup) run so later commit-time conflict rebases
		// never touch closed handles.
		var stagingActive atomic.Bool
		stagingActive.Store(true)
		defer stagingActive.Store(false)

		var affected int64
		run := func() error {
			if len(targetIDs) > 8 {
				tx.ReserveStagedWrites(stmt.Table, len(targetIDs))
			}
			seenMatReplace := txMatReplaceCount.Load()
			if len(targetIDs) > 1 {
				if err := ctx.Err(); err != nil {
					return err
				}
				poolStagePatchSlab := canAttachTxUpdateOpsLease(conn, tx)
				stagePatchSlab := newSQLPatchDocSlab(len(targetIDs))
				if poolStagePatchSlab {
					stagePatchSlab = newPooledSQLPatchDocSlab(len(targetIDs))
				}
				batchState := &sqlRCRebaseBatchState{
					rebaseCtx:       rebaseCtx,
					mgr:             mgr,
					col:             col,
					schema:          schema,
					dc:              dc,
					effSchema:       effSchema,
					tx:              tx,
					tableName:       stmt.Table,
					targetIDs:       targetIDs,
					single:          single,
					perRow:          perRow,
					format:          format,
					ownStmtMat:      ownStmtMat,
					hasDomainInc:    hasDomainInc,
					hasNarrowIntInc: hasNarrowIntInc,
					hasChecks:       hasChecks,
					hasNotNullInc:   hasNotNullInc,
					incPaths:        incPaths,
					guardSpec:       guardSpec,
					stagePatchSlab:  stagePatchSlab,
					commitPatchSlab: newPooledSQLPatchDocSlab(len(targetIDs)),
				}
				matched, sErr := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
					stmt.Table,
					targetIDs,
					preloadedDocs,
					func(i int, docBytes []byte) ([]byte, bool, error) {
						if err := ctx.Err(); err != nil {
							return nil, false, err
						}
						if !ownStmtMat && stmtMat != nil {
							if curReplace := txMatReplaceCount.Load(); curReplace != seenMatReplace {
								seenMatReplace = curReplace
								if refreshedMat := lookupCachedTxMaterializer(tx, col); refreshedMat != nil {
									stmtMat = refreshedMat
								}
							}
						}
						id := targetIDs[i]
						rowOps := single
						if perRow != nil {
							rowOps = perRow[i]
						}
						rowNarrow := hasNarrowIntInc && (single != nil || opsHaveNarrowSignedIntInc(rowOps))
						repl, chg, err := batchState.applyInto(id, rowOps, rowNarrow, docBytes, stmtMat, stmtProj, incPaths, &batchState.stagePatchSlab)
						if err != nil {
							return nil, false, err
						}
						if chg && format == collections.DocumentFormatTemplateV1 && *stagedTemplateJSON != nil {
							deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, id)
						}
						return repl, chg, nil
					},
					batchState.applyCommitRebase,
					batchState.releaseCommitReaders,
					batchState.closeCommitResources,
				)
				if poolStagePatchSlab {
					attachTxStagePatchSlabChunks(tx, &batchState.stagePatchSlab)
				} else {
					batchState.stagePatchSlab.reset()
				}
				if sErr != nil {
					return sErr
				}
				if matched > 0 && batchState.canConcurrentFlatJSONRebase() {
					tx.SetLastReadCommittedRebaseBatchConcurrentCommitFn(stmt.Table, batchState.tryApplyCommitRebaseStateless)
					tx.SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn(stmt.Table, batchState.tryApplyCommitRebaseStatelessInto)
				}
				affected = int64(matched)
				sqlReadCommittedDeltaRebaseBatchHits.Add(1)
				return nil
			}
			for i, rawID := range targetIDs {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !ownStmtMat && stmtMat != nil {
					if curReplace := txMatReplaceCount.Load(); curReplace != seenMatReplace {
						seenMatReplace = curReplace
						if refreshedMat := lookupCachedTxMaterializer(tx, col); refreshedMat != nil {
							stmtMat = refreshedMat
						}
					}
				}
				id := rawID
				rowOps := single
				if perRow != nil {
					rowOps = perRow[i]
				}
				rowNarrow := opsHaveNarrowSignedIntInc(rowOps)
				rowHasNotNullInc := hasNotNullInc && (single != nil || rowOpsHaveNotNullInc(rowOps))
				rowMat := stmtMat
				// Commit-time safe rebase closure: reuses statement-scoped
				// materializer/projector while stagingActive is true, and during
				// deferred commit-time conflict rebase reuses the still-live
				// tx-registered materializer (closed after tx.Commit returns;
				// stale template misses auto-refresh via replaceOrReuseRegisteredTxMaterializer).
				// Never mutates docBytes and always returns newly allocated repl.
				rebaseFn := func(docBytes []byte) ([]byte, bool, error) {
					if guardSpec != nil && !stagingActive.Load() {
						ev, gErr := guardSpec.newEvaluator(i, nil)
						if gErr != nil {
							return nil, false, gErr
						}
						defer ev.close()
						ok, eErr := ev.evalBool(id, docBytes)
						if eErr != nil {
							return nil, false, eErr
						}
						if !ok {
							return nil, false, collections.ErrTxnConflict
						}
					}
					var (
						activeMat       *collections.StoredDocumentJSONMaterializer
						activeProj      *collections.RowFieldProjector
						activeProjPaths []string
					)
					if stagingActive.Load() {
						activeMat = rowMat
						activeProj = stmtProj
						activeProjPaths = incPaths
					} else if !ownStmtMat && format == collections.DocumentFormatTemplateV1 {
						activeMat = lookupCachedTxMaterializer(tx, col)
						if activeMat != nil {
							txMaterializerReuseHits.Add(1)
						}
					}
					repl, patchedJSON, chg, notNullIncVerified, pErr := patchDocBytesWithGeneratedColsMatProjIntoCore(nil, rebaseCtx, mgr, col, schema, stmt.Table, id, format, docBytes, nil, false, rowOps, activeMat, activeProj, activeProjPaths, nil, false)
					if pErr != nil {
						var se *SQLStateError
						if !errors.As(pErr, &se) && (errors.Is(pErr, collections.ErrBSONIncOverflow) || strings.Contains(strings.ToLower(pErr.Error()), "overflow")) {
							return nil, false, schemaErr("22003", "%s", pErr.Error())
						}
						return nil, false, pErr
					}
					needNotNullCheck := rowHasNotNullInc && !notNullIncVerified
					if !chg {
						if needNotNullCheck {
							nt, tErr := extractSchemaTupleFromTxDoc(col, format, docBytes, nil, false, id, effSchema)
							if tErr != nil {
								return nil, false, tErr
							}
							if nnErr := checkDocConstraintsNotNullOnIncOps(rowOps, effSchema, nt); nnErr != nil {
								return nil, false, nnErr
							}
						}
						return nil, false, nil
					}
					if hasDomainInc {
						if dErr := validateDomainIncOpsOnTxDocWithDC(rebaseCtx, mgr, col, schema, dc, stmt.Table, id, format, repl, patchedJSON, rowOps); dErr != nil {
							return nil, false, dErr
						}
					}
					if rowNarrow || hasChecks || needNotNullCheck {
						nt, tErr := extractSchemaTupleFromTxDoc(col, format, repl, patchedJSON, len(patchedJSON) > 0, id, effSchema)
						if tErr != nil {
							return nil, false, tErr
						}
						if needNotNullCheck {
							if nnErr := checkDocConstraintsNotNullOnIncOps(rowOps, effSchema, nt); nnErr != nil {
								return nil, false, nnErr
							}
						}
						if rowNarrow {
							if wErr := checkSignedIntWidthBounds(rowOps, effSchema, nt); wErr != nil {
								return nil, false, wErr
							}
						}
						if hasChecks {
							if cErr := validateCheckConstraintsOnTupleContext(rebaseCtx, stmt.Table, schema, nt); cErr != nil {
								return nil, false, cErr
							}
						}
					}
					return repl, true, nil
				}
				matched, changed, sErr := tx.StageReadCommittedRebaseReadOnly(stmt.Table, id, rebaseFn)
				if sErr != nil {
					return sErr
				}
				if matched {
					if changed && format == collections.DocumentFormatTemplateV1 {
						deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, id)
					}
					affected++
				}
			}
			return nil
		}
		if conn != nil && (len(targetIDs) > 1 || hasChecks || hasNarrowIntInc || hasDomainInc || hasNotNullInc) {
			if err := conn.withStmtSavepoint(run); err != nil {
				return 0, err
			}
		} else if err := run(); err != nil {
			return 0, err
		}
		sqlReadCommittedDeltaRebaseHits.Add(1)
		return affected, nil
	}
	stageDeltaRebases := func(targetIDs [][]byte, single []compiledUpdateOp, perRow [][]compiledUpdateOp, guardSpec *sqlRCGuardSpec) (int64, error) {
		return stageDeltaRebasesWithDocs(targetIDs, nil, single, perRow, guardSpec)
	}

	isCheckViolation := func(e error) bool {
		if e == nil {
			return false
		}
		if errors.Is(e, ErrCheckViolation) {
			return true
		}
		var se *SQLStateError
		return errors.As(e, &se) && se.Code == "23514"
	}
	isNumericOverflow := func(e error) bool {
		if e == nil {
			return false
		}
		var se *SQLStateError
		return errors.As(e, &se) && se.Code == "22003"
	}

	var (
		ids        [][]byte
		singleOps  []compiledUpdateOp
		perRowOps  [][]compiledUpdateOp
		opsLease   updateOpsLease
		updScratch *sqlSingleUpdateScratch
	)
	defer opsLease.release()
	if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil && (stmt.From == nil || !rcLock) {
		ctx = withoutPreflightedChildUpdate(ctx)
		perRowOps = pf.perRowOps
		ids = pf.matchedIDs
		if rcLock && len(ids) > 0 {
			lockTracker = acquirePooledStmtRowLockTracker(tx, stmt.Table)
			defer releasePooledStmtRowLockTracker(lockTracker)
			var keepIdx []int
			ids, keepIdx, err = lockAndReevalIDsInTx(ctx, col, tx, meta, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts, false, ids, lockTracker.raw())
			if err != nil {
				return 0, err
			}
			perRowOps = filterPerRowOpsByIndex(perRowOps, keepIdx)
		}
		if err := validatePerRowUpdateOpsEnumColumns(ctx, mgr, stmt.Table, perRowOps); err != nil {
			return 0, err
		}
	} else if stmt.From != nil {
		// Under READ COMMITTED, drop any preflighted UPDATE ... FROM snapshot
		// captured before row locks were acquired and re-evaluate under lock.
		ctx = withoutPreflightedChildUpdate(ctx)
		includeDoc := rlsEnabled || len(stmt.FromJoins) > 0 || dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Assignments, stmt.Where, stmt.Returning, tableHasTriggers(mgr, stmt.Table))
		joinCtx := ctx
		if !includeDoc {
			joinCtx = withMultiDMLOmitDoc(ctx)
		}
		if deltaRebaseBaseEligible && len(stmt.FromJoins) == 0 && isPureValuesFromRef(stmt.From) {
			effSchema := meta.Options.RowSchema
			if effSchema == nil && meta.Options.DocumentConstraints != nil {
				effSchema = docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
			}
			pkCol, hasPK := orderedPrimaryKeyColumn(meta)
			if meta.Options.RowSchema != nil {
				pkCol, hasPK = rowSchemaPKCol(effSchema)
			}
			if hasPK {
				schemaColNames := collectionDeclaredColumnNames(meta)
				needsCustomValuesRebase := meta.Options.RowSchema == nil ||
					!isPureTargetPKJoinWhere(stmt.Where, stmt.Table, stmt.Alias, pkCol.Name, schemaColNames, nil)
				if needsCustomValuesRebase &&
					isMultiUpdateIntDeltaASTEligible(stmt.Assignments, stmt.Table, stmt.Alias, effSchema, meta) {
					if len((*stagedTemplateJSON)[stmt.Table]) == 0 {
						if directAff, directHandled, directErr := tryExecDirectValuesIntDeltaRebaseUpdate(
							ctx, conn, mgr, tx, col, meta, format, effSchema, pkCol, schemaColNames,
							stmt, params, qOpts, stageDeltaRebasesWithDocs,
						); directHandled {
							if directErr == nil {
								lockTracker.commit()
								return directAff, nil
							}
							if !isCheckViolation(directErr) && !isNumericOverflow(directErr) {
								return 0, directErr
							}
						}
					}
					pkJoinWhere, guardConjuncts, okSplit := splitPureTargetPKJoinAndGuard(stmt.Where, stmt.Table, stmt.Alias, pkCol.Name, schemaColNames, nil)
					knownUniqueValuesJoin := false
					if okSplit && len(guardConjuncts) > 0 {
						hasDup, dupOK := valuesHasDuplicateJoinKeys(stmt.From, pkJoinWhere, stmt.Table, stmt.Alias, pkCol, schemaColNames, params, qOpts.MaxMemoryBytes)
						if !dupOK || hasDup {
							okSplit = false
						} else {
							knownUniqueValuesJoin = true
						}
					}
					if okSplit {
						var docJoinCtx context.Context = joinCtx
						if len(guardConjuncts) > 0 {
							docJoinCtx = withMultiDMLOmitDoc(ctx)
						}
						joinRes, usedPKFast, joinUsedBytes, jErr := evalValuesJoinNoLockInTx(withMultiDMLCaptureRawDocs(docJoinCtx), mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, pkJoinWhere, params, qOpts)
						if jErr != nil && errors.Is(jErr, query.ErrMemoryLimitExceeded) {
							// Best-effort raw-doc capture must never turn a tight-memory query into an OOM.
							joinRes, usedPKFast, joinUsedBytes, jErr = evalValuesJoinNoLockInTx(docJoinCtx, mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, pkJoinWhere, params, qOpts)
						}
						if jErr != nil {
							if !isSpeculativeValuesJoinMemFallback(guardConjuncts, jErr) {
								return 0, jErr
							}
							joinRes = nil
							usedPKFast = false
						}
						defer func() {
							if joinRes != nil {
								joinRes.releaseIDChunks()
								joinRes.releaseMatchedIDs()
								joinRes.releaseJoinedSlab()
							}
						}()
						if usedPKFast && joinRes.fromTbl != nil {
							fromCols := make(map[string]struct{}, len(joinRes.fromTbl.colIndex))
							for k := range joinRes.fromTbl.colIndex {
								fromCols[k] = struct{}{}
							}
							if _, guardConjuncts, okWithFrom := splitPureTargetPKJoinAndGuard(stmt.Where, stmt.Table, stmt.Alias, pkCol.Name, schemaColNames, fromCols); okWithFrom && (knownUniqueValuesJoin || !hasDuplicateTargetIDs(joinRes.matchedIDs) || len(guardConjuncts) == 0) && (len(guardConjuncts) == 0 || len(joinRes.matchedIDs) > 0) {
								var (
									guardSpec           *sqlRCGuardSpec
									pooledSimpleGuardsH *[]sqlSimpleIntGuard
									keepSimpleGuardsH   bool
								)
								defer func() {
									if !keepSimpleGuardsH && pooledSimpleGuardsH != nil {
										putPooledSimpleIntGuards(pooledSimpleGuardsH)
									}
								}()
								guardOK := true
								if len(guardConjuncts) > 0 && len(joinRes.matchedIDs) > 0 {
									targetQuals := buildDMLTargetQuals(stmt.Table, stmt.Alias)
									targetColSet := make(map[string]struct{}, len(schemaColNames)+1)
									targetColSet["_id"] = struct{}{}
									for _, cn := range schemaColNames {
										targetColSet[cn] = struct{}{}
									}
									rawGuard := conjoinExprs(guardConjuncts)
									guardSpec = &sqlRCGuardSpec{
										ctx:       context.WithoutCancel(ctx),
										col:       col,
										meta:      meta,
										tableName: stmt.Table,
										alias:     stmt.Alias,
										params:    cloneGuardParams(params),
										qOpts:     qOpts,
									}
									if !guardRefsOnlyNativeScalarTargetCols(rawGuard, targetQuals, targetColSet, meta) || guardExprHasJSONPath(rawGuard) {
										// Fail closed outside native uncoerced scalar target columns
										// (e.g. BYTEA/INTERVAL/NUMERIC/JSON/arrays) and for any
										// JSONPathExpr in an UPDATE ... FROM guard so alias binding
										// and JSON-to-SQL coercion always match the normal join path.
										guardOK = false
									} else if !exprReferencesFromIdent(rawGuard, targetQuals, targetColSet) {
										ownedGuard, okClone := cloneGuardExprOwned(rawGuard)
										if !okClone {
											guardOK = false
										} else {
											guardSpec.singleGuard = ownedGuard
										}
									} else if exprReferencesUUIDTargetCol(rawGuard, targetQuals, targetColSet, meta) || fromGuardHasUnsafeBindExpr(rawGuard, targetQuals, targetColSet) {
										// Preserve field-to-field UUID comparison coercion and
										// short-circuit/cast/div/mod evaluation order on FROM-bound guards.
										guardOK = false
									} else if joinRes.joinedTbl != nil && len(joinRes.joinedTbl.rows) == len(joinRes.matchedIDs) {
										if sCol, sColName, sGuards, sGuardsH, directOK := compileSimpleIntGuardsDirectCore(rawGuard, targetQuals, targetColSet, joinRes.joinedTbl, joinRes.nTarget, meta, guardSpec.params, qOpts.MaxMemoryBytes, joinUsedBytes, canAttachTxUpdateOpsLease(conn, tx)); directOK {
											guardSpec.simpleIntCol = sCol
											guardSpec.simpleIntColName = sColName
											guardSpec.simpleIntGuards = sGuards
											pooledSimpleGuardsH = sGuardsH
										} else {
											ownedBase, okBase := cloneGuardExprOwned(rawGuard)
											if okBase && !perRowGuardExpansionFitsBudget(rawGuard, targetQuals, targetColSet, joinRes.joinedTbl, joinRes.nTarget, joinRes.joinedTbl.rows, qOpts.MaxMemoryBytes, joinUsedBytes) && len(joinRes.matchedRawDocs) > 0 {
												if retryRes, retryFast, retryUsed, rErr := evalValuesJoinNoLockInTx(docJoinCtx, mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, pkJoinWhere, params, qOpts); rErr == nil && retryFast && retryRes.fromTbl != nil && retryRes.joinedTbl != nil && len(retryRes.joinedTbl.rows) == len(retryRes.matchedIDs) && perRowGuardExpansionFitsBudget(rawGuard, targetQuals, targetColSet, retryRes.joinedTbl, retryRes.nTarget, retryRes.joinedTbl.rows, qOpts.MaxMemoryBytes, retryUsed) {
													joinRes.releaseJoinedSlab()
													joinRes.releaseMatchedIDs()
													joinRes.releaseIDChunks()
													joinRes, usedPKFast, joinUsedBytes = retryRes, retryFast, retryUsed
												} else if retryRes != nil {
													retryRes.releaseJoinedSlab()
													retryRes.releaseMatchedIDs()
													retryRes.releaseIDChunks()
												}
											}
											if !okBase || !perRowGuardExpansionFitsBudget(rawGuard, targetQuals, targetColSet, joinRes.joinedTbl, joinRes.nTarget, joinRes.joinedTbl.rows, qOpts.MaxMemoryBytes, joinUsedBytes) {
												guardOK = false
											} else {
												perRow := make([]Expr, len(joinRes.matchedIDs))
												for ri, row := range joinRes.joinedTbl.rows {
													sub, sOK := substFromColsWithRowLiterals(ownedBase, targetQuals, targetColSet, joinRes.joinedTbl, joinRes.nTarget, row)
													if !sOK {
														guardOK = false
														break
													}
													perRow[ri] = sub
												}
												if guardOK {
													guardSpec.perRowGuards = perRow
													guardSpec.simpleIntCol, guardSpec.simpleIntColName, guardSpec.simpleIntGuards = compileSimpleIntGuardsForRows(perRow, targetQuals, targetColSet, meta, guardSpec.params)
												}
											}
										}
									} else {
										guardOK = false
									}
								}
								if guardOK {
									poolDeltaOps := canAttachTxUpdateOpsLease(conn, tx)
									keepJoinedSlab := guardSpec != nil && guardSpec.singleGuard == nil && guardSpec.simpleIntColName != ""
									deltaOps, deltaLease, deltaOK, dErr := tryCompileMultiUpdateIntDeltaOpsCore(joinRes, stmt.Assignments, params, effSchema, poolDeltaOps, keepJoinedSlab)
									if dErr != nil {
										joinRes.releaseJoinedSlab()
										return 0, dErr
									}
									keepDeltaLease := false
									defer func() {
										if !keepDeltaLease {
											deltaLease.release()
										}
									}()
									if deltaOK {
										allCommutative := true
										if len(deltaOps) > 0 {
											firstOps := deltaOps[0]
											if !isDeltaRebaseOpsEligible(firstOps, len(stmt.Assignments), meta) {
												allCommutative = false
											} else {
												for _, rOps := range deltaOps[1:] {
													sameShape := len(rOps) == len(firstOps)
													if sameShape {
														for j := range firstOps {
															if rOps[j].Kind != firstOps[j].Kind ||
																rOps[j].RowCol != firstOps[j].RowCol ||
																rOps[j].Path != firstOps[j].Path ||
																rOps[j].IsFloat != firstOps[j].IsFloat ||
																rOps[j].IsUint != firstOps[j].IsUint ||
																rOps[j].DefaultCol != firstOps[j].DefaultCol {
																sameShape = false
																break
															}
														}
													}
													if !sameShape && !isDeltaRebaseOpsEligible(rOps, len(stmt.Assignments), meta) {
														allCommutative = false
														break
													}
												}
											}
										}
										anyExclLocked := false
										for _, mid := range joinRes.matchedIDs {
											if prevMode, hadLock := tx.RowLockInfo(stmt.Table, mid); hadLock && (prevMode == collections.RowLockModeUpdate || prevMode == collections.RowLockModeNoKeyUpdate) {
												anyExclLocked = true
												break
											}
										}
										if allCommutative && !anyExclLocked {
											if err := validatePerRowUpdateOpsEnumColumns(ctx, mgr, stmt.Table, deltaOps); err != nil {
												joinRes.releaseJoinedSlab()
												return 0, err
											}
											stageIDs := joinRes.matchedIDs
											stageRawDocs := joinRes.matchedRawDocs
											stageOps := deltaOps
											if guardSpec != nil && len(stageIDs) > 0 {
												var (
													keptGuards       []Expr
													keptSimpleGuards []sqlSimpleIntGuard
													fErr             error
												)
												// Keep UPDATE ... FROM rebases strictly within the initial
												// qualifying set (matching normal RC UPDATE ... FROM semantics).
												stageIDs, stageRawDocs, stageOps, keptGuards, keptSimpleGuards, fErr = filterGuardedCandidatesWithDocs(ctx, tx, stmt.Table, *stagedTemplateJSON, stageIDs, stageRawDocs, stageOps, guardSpec, joinRes.joinedTbl, joinRes.nTarget)
												joinRes.releaseJoinedSlab()
												if fErr != nil {
													return 0, fErr
												}
												if len(stageIDs) == 0 {
													// Leave deltaLease and joinRes pooled buffers statement-owned
													// so defers immediately recycle them when every guard rejects.
													return 0, nil
												}
												if guardSpec.perRowGuards != nil {
													guardSpec.perRowGuards = keptGuards
												}
												if guardSpec.simpleIntGuards != nil {
													guardSpec.simpleIntGuards = keptSimpleGuards
												}
											} else {
												joinRes.releaseJoinedSlab()
											}
											if poolDeltaOps {
												if !deltaLease.isEmpty() {
													attachTxUpdateOpsLease(tx, deltaLease)
													keepDeltaLease = true
												}
												if pooledSimpleGuardsH != nil {
													attachTxSimpleIntGuards(tx, pooledSimpleGuardsH)
													keepSimpleGuardsH = true
												}
												attachTxJoinResultBuffers(tx, joinRes)
											} else {
												joinRes.pooledMatchedIDs = nil
												joinRes.pooledMatchedRawDocs = nil
												joinRes.pooledIDChunks = nil
												keepSimpleGuardsH = true
											}
											affected, err := stageDeltaRebasesWithDocs(stageIDs, stageRawDocs, nil, stageOps, guardSpec)
											if err == nil {
												lockTracker.commit()
												return affected, nil
											}
											if !isCheckViolation(err) && !isNumericOverflow(err) {
												return 0, err
											}
										} else {
											joinRes.releaseJoinedSlab()
										}
									} else {
										joinRes.releaseJoinedSlab()
									}
									if !keepDeltaLease {
										deltaLease.release()
									}
								}
							}
						}
						if joinRes != nil {
							joinRes.releaseJoinedSlab()
							joinRes.releaseMatchedIDs()
							joinRes.releaseIDChunks()
						}
					}
				}
			}
		}
		if deltaRebaseBaseEligible && len(stmt.FromJoins) == 0 && isPureValuesFromRef(stmt.From) {
			if pkCol, hasPK := rowSchemaPKCol(meta.Options.RowSchema); hasPK {
				schemaColNames := collectionDeclaredColumnNames(meta)
				if isMultiUpdateIntDeltaASTEligible(stmt.Assignments, stmt.Table, stmt.Alias, meta.Options.RowSchema, meta) &&
					isPureTargetPKJoinWhere(stmt.Where, stmt.Table, stmt.Alias, pkCol.Name, schemaColNames, nil) {
					joinRes, _, usedPKFast, jErr := evalMultiDMLJoinWithRCLock(withMultiDMLSkipRCLock(joinCtx), mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, false, nil, dmlNeedsRawBSON(stmt.Assignments, stmt.Where, nil))
					if jErr != nil {
						return 0, jErr
					}
					defer joinRes.releaseIDChunks()
					defer joinRes.releaseMatchedIDs()
					defer joinRes.releaseJoinedSlab()
					if usedPKFast && joinRes.fromTbl != nil {
						fromCols := make(map[string]struct{}, len(joinRes.fromTbl.colIndex))
						for k := range joinRes.fromTbl.colIndex {
							fromCols[k] = struct{}{}
						}
						if isPureTargetPKJoinWhere(stmt.Where, stmt.Table, stmt.Alias, pkCol.Name, schemaColNames, fromCols) {
							poolDeltaOps := canAttachTxUpdateOpsLease(conn, tx)
							deltaOps, deltaLease, deltaOK, dErr := tryCompileMultiUpdateIntDeltaOpsCore(joinRes, stmt.Assignments, params, meta.Options.RowSchema, poolDeltaOps, false)
							if dErr != nil {
								return 0, dErr
							}
							keepDeltaLease := false
							defer func() {
								if !keepDeltaLease {
									deltaLease.release()
								}
							}()
							if deltaOK {
								allCommutative := true
								for _, rOps := range deltaOps {
									if !isCommutativeSignedIntDeltaOps(rOps, len(stmt.Assignments), meta) {
										allCommutative = false
										break
									}
								}
								anyExclLocked := false
								for _, mid := range joinRes.matchedIDs {
									if prevMode, hadLock := tx.RowLockInfo(stmt.Table, mid); hadLock && (prevMode == collections.RowLockModeUpdate || prevMode == collections.RowLockModeNoKeyUpdate) {
										anyExclLocked = true
										break
									}
								}
								if allCommutative && !anyExclLocked {
									if err := validatePerRowUpdateOpsEnumColumns(ctx, mgr, stmt.Table, deltaOps); err != nil {
										return 0, err
									}
									if poolDeltaOps {
										if !deltaLease.isEmpty() {
											// Attach pooled []compiledUpdateOp slabs to tx BEFORE
											// staging any rebase closures so they stay alive through
											// commit-time RC conflict rebases (as well as panics,
											// savepoint failures, or speculative fallbacks) and are
											// cleared+returned strictly after Commit/Abort returns.
											attachTxUpdateOpsLease(tx, deltaLease)
											keepDeltaLease = true
										}
										// Attach joinRes's pooledMatchedIDs and pooledIDChunks to
										// tx BEFORE calling stageDeltaRebases so batchState.targetIDs
										// and rebase closures keep valid backing memory until
										// Commit/Abort completes.
										attachTxJoinResultBuffers(tx, joinRes)
									} else {
										// Cannot attach to tx cleanup; detach without returning to
										// pool so the local defer never frees buffers owned by
										// batchState.targetIDs / rebaseFn.
										joinRes.pooledMatchedIDs = nil
										joinRes.pooledMatchedRawDocs = nil
										joinRes.pooledIDChunks = nil
									}
									affected, err := stageDeltaRebases(joinRes.matchedIDs, nil, deltaOps, nil)
									if err == nil {
										lockTracker.commit()
										return affected, nil
									}
									if !isCheckViolation(err) {
										return 0, err
									}
									// Speculative CHECK failed without holding row locks;
									// retry under the #1150 lock-and-refresh path before
									// reporting SQLSTATE 23514.
								}
							}
							if !keepDeltaLease {
								deltaLease.release()
							}
						}
					}
					// Speculative path did not commit; return joined slab and pooled ID
					// buffers before re-running evalMultiDMLJoinWithRCLock below.
					joinRes.releaseJoinedSlab()
					joinRes.releaseMatchedIDs()
					joinRes.releaseIDChunks()
				}
			}
		}
		var joinRes *multiDMLJoinResult
		// LIFO defer order: register joinRes ID/chunk cleanup BEFORE
		// releasePooledStmtRowLockTracker so lockTracker.restoreAll() reads
		// still-valid ID bytes on error paths before pooledIDChunks are recycled.
		defer func() {
			if joinRes != nil {
				joinRes.releaseMatchedIDs()
				joinRes.releaseIDChunks()
			}
		}()
		if rcLock {
			lockTracker = acquirePooledStmtRowLockTracker(tx, stmt.Table)
			defer releasePooledStmtRowLockTracker(lockTracker)
		}
		var err error
		joinRes, _, _, err = evalMultiDMLJoinWithRCLock(joinCtx, mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, rcLock, lockTracker.raw(), dmlNeedsRawBSON(stmt.Assignments, stmt.Where, nil))
		if err != nil {
			return 0, err
		}
		defer joinRes.releaseJoinedSlab()
		perRowOps, opsLease, err = evalMultiUpdateOpsWithMetaCore(joinRes, stmt.Assignments, params, meta.Options.RowSchema, meta, true)
		joinRes.releaseJoinedSlab()
		if err != nil {
			return 0, err
		}
		if err := validatePerRowUpdateOpsEnumColumns(ctx, mgr, stmt.Table, perRowOps); err != nil {
			return 0, err
		}
		ids = joinRes.matchedIDs
	} else {
		ctx = ensureColumnDefaultStatementCtx(ctx)
		updScratch = acquireSQLSingleUpdateScratch()
		defer releaseSQLSingleUpdateScratch(updScratch)
		var err error
		singleOps, err = compileUpdateOpsWithMetaInto(updScratch.opsBuf[:0], ctx, stmt.Assignments, params, meta.Options.RowSchema, meta, mgr, stmt.Table)
		if err != nil {
			return 0, err
		}

		// Fast path: WHERE _id = ? or WHERE <pk_col> = ? (with optional deterministic row-local guard)
		if (!hasConstraints || deltaRebaseBaseEligible) && !touchesPK {
			var (
				pointID   []byte
				guardExpr Expr
				ok        bool
				err       error
			)
			if deltaRebaseBaseEligible {
				pointID, guardExpr, ok, err = splitPointIDAndRowLocalGuard(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias), &updScratch.pkBuf)
			} else {
				pointID, ok, err = extractPointIDPredicateForMetaInto(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias), &updScratch.pkBuf)
			}
			if err != nil {
				return 0, err
			} else if ok {
				if len(pointID) == 0 {
					if guardExpr == nil {
						return 0, nil
					}
					// Validate the guard even for empty IDs so invalid literals
					// (e.g. WHERE _id = '' AND uuid_col = 'not-a-uuid') still error.
					ev, eErr := newTxWhereEvaluator(ctx, col, meta, *stagedTemplateJSON, stmt.Table, stmt.Alias, guardExpr, params, qOpts)
					if eErr != nil {
						return 0, eErr
					}
					if ev != nil {
						ev.close()
					}
					return 0, nil
				}
				if len(pointID) > 0 {
					prevMode, hadLock := tx.RowLockInfo(stmt.Table, pointID)
					if deltaRebaseBaseEligible && (!hadLock || (prevMode != collections.RowLockModeUpdate && prevMode != collections.RowLockModeNoKeyUpdate)) && isDeltaRebaseOpsEligible(singleOps, len(stmt.Assignments), meta) {
						var (
							guardSpec   *sqlRCGuardSpec
							singleIDBuf [1][]byte
						)
						stageIDs := singleIDBuf[:]
						singleIDBuf[0] = pointID
						guardCloneOK := true
						if guardExpr != nil {
							ownedGuard, okClone := cloneGuardExprOwned(guardExpr)
							if !okClone {
								guardCloneOK = false
							} else {
								guardSpec = &sqlRCGuardSpec{
									ctx:         context.WithoutCancel(ctx),
									col:         col,
									meta:        meta,
									tableName:   stmt.Table,
									alias:       stmt.Alias,
									params:      cloneGuardParams(params),
									qOpts:       qOpts,
									singleGuard: ownedGuard,
								}
								var fErr error
								// Keep guarded point updates within the initial qualifying set
								// (matching ordinary UPDATE ... RETURNING semantics) while keeping
								// commit-time guard re-evaluation (40001 on concurrent invalidation).
								stageIDs, _, _, _, fErr = filterGuardedCandidates(ctx, tx, stmt.Table, *stagedTemplateJSON, stageIDs, nil, guardSpec, nil, 0)
								if fErr != nil {
									return 0, fErr
								}
								if len(stageIDs) == 0 {
									return 0, nil
								}
							}
						}
						if guardCloneOK {
							// Copy into tx-scoped owned storage only after guards accept so
							// rejected point updates never allocate in the tx arena.
							idCopy, opsCopy := cloneSingleDeltaRebaseInputs(conn, tx, pointID, singleOps)
							singleIDBuf[0] = idCopy
							affected, err := stageDeltaRebases(singleIDBuf[:], opsCopy, nil, guardSpec)
							if err == nil {
								lockTracker.commit()
								return affected, nil
							}
							if !isCheckViolation(err) && !isNumericOverflow(err) {
								return 0, err
							}
						}
						// Speculative CHECK failed without holding the row lock;
						// retry under the #1150 lock-and-refresh path before
						// reporting SQLSTATE 23514.
					}
					if !hasConstraints && guardExpr == nil {
						if rcLock {
							lockTracker = acquirePooledStmtRowLockTracker(tx, stmt.Table)
							defer releasePooledStmtRowLockTracker(lockTracker)
							prevMode, hadLock := tx.RowLockInfo(stmt.Table, pointID)
							acquired, _, _, refreshed, lErr := tx.LockKeyForReadCommittedRefresh(ctx, stmt.Table, pointID, collections.RowLockModeUpdate, false, false)
							if lErr != nil {
								return 0, lErr
							}
							if !acquired {
								return 0, nil
							}
							if refreshed && format == collections.DocumentFormatTemplateV1 && col != nil {
								conn.invalidateTxMaterializer(tx, col)
							}
							lockTracker.recordKeyCopy(pointID, prevMode, hadLock)
						}
						var newRawJSON []byte
						stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pointID)
						if format == collections.DocumentFormatTemplateV1 && col != nil && conn.canCacheTxMaterializer(tx) {
							defer drainRetiredTxMaterializers(tx)
						}
						matched, changed, err := tx.UpdateBorrowed(stmt.Table, pointID, func(current []byte) ([]byte, bool, error) {
							var (
								txMat    *collections.StoredDocumentJSONMaterializer
								txPooled collections.PooledBorrowedMaterializer
								ownTxMat bool
							)
							if format == collections.DocumentFormatTemplateV1 && col != nil && conn.canCacheTxMaterializer(tx) {
								var mErr error
								txMat, txPooled, ownTxMat, mErr = conn.acquireTxMaterializer(tx, col)
								if mErr != nil {
									return nil, false, mErr
								}
								if ownTxMat {
									defer releaseTxMatRef(txMat, txPooled)
								}
							}
							var singleDst []byte
							if format == collections.DocumentFormatTemplateV1 && col != nil {
								singleDst = updScratch.dst[:0]
							}
							repl, patchedJSON, chg, pErr := patchDocBytesWithGeneratedColsMatProjInto(singleDst, ctx, mgr, col, meta.Options.RowSchema, stmt.Table, pointID, format, current, stagedRaw, hasStagedRaw, singleOps, txMat, nil, nil)
							if pErr != nil {
								return nil, false, pErr
							}
							if chg {
								if dErr := validateDomainIncOpsOnTxDocWithDC(ctx, mgr, col, meta.Options.RowSchema, meta.Options.DocumentConstraints, stmt.Table, pointID, format, repl, patchedJSON, singleOps); dErr != nil {
									return nil, false, dErr
								}
								if partGuard != nil {
									if bErr := validateChildPartitionDocsBounds(ctx, col, meta, partGuard, format, [][]byte{pointID}, [][]byte{repl}, qOpts); bErr != nil {
										return nil, false, bErr
									}
								}
								newRawJSON = patchedJSON
							}
							return repl, chg, nil
						})
						if err != nil {
							return 0, err
						}
						if matched && changed && format == collections.DocumentFormatTemplateV1 {
							if len(newRawJSON) > 0 {
								setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, pointID, newRawJSON)
								if conn != nil && stagedTemplateJSON == &conn.stagedTemplateJSON {
									conn.noteStagedTemplateJSONLen(stmt.Table, 1)
								}
							} else {
								deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pointID)
							}
						}
						if matched {
							lockTracker.commit()
							return 1, nil
						}
						return 0, nil
					}
				}
			}
		}

		// General WHERE: resolve matching _ids from the transaction's RYOW view.
		if rcLock {
			lockTracker = acquirePooledStmtRowLockTracker(tx, stmt.Table)
			defer releasePooledStmtRowLockTracker(lockTracker)
		}
		ids, err = resolveAndLockDMLIDsInTx(ctx, col, mgr, tx, meta, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts, rcLock, lockTracker.raw())
		if err != nil {
			return 0, err
		}
	}
	// Precompute all patched documents before staging any mutation so a
	// mid-statement error never leaves earlier rows partially updated.
	var (
		pendingPtr *[]pendingTxUpdate
		pending    []pendingTxUpdate
	)
	if len(ids) > 0 {
		pendingPtr, pending = acquirePendingTxUpdates(len(ids))
		defer func() {
			releasePendingTxUpdates(pendingPtr, pending)
		}()
	}
	needOriginal := hasConstraints || touchesPK || len(ids) > 1
	usePatchSlab := format == collections.DocumentFormatTemplateV1 && col != nil && len(ids) > 2
	origSlab := newPooledSQLPatchDocSlab(len(ids))
	patchSlab := newPooledSQLPatchDocSlab(len(ids))
	var singleRowPatchDstPtr *[]byte
	if format == collections.DocumentFormatTemplateV1 && col != nil && len(ids) == 1 {
		if updScratch != nil {
			singleRowPatchDstPtr = &updScratch.dst
		} else {
			singleRowPatchDstPtr = acquireSQLSinglePatchDst()
			defer releaseSQLSinglePatchDst(singleRowPatchDstPtr)
		}
	}
	var (
		curBuf         []byte
		mat            *collections.StoredDocumentJSONMaterializer
		pooledMat      collections.PooledBorrowedMaterializer
		ownMat         bool
		seenMatReplace uint64
		stmtProj       *collections.RowFieldProjector
		stmtIncPaths   []string
	)
	defer func() {
		origSlab.release()
		patchSlab.release()
		if stmtProj != nil {
			_ = stmtProj.Close()
		}
		if ownMat {
			releaseTxMatRef(mat, pooledMat)
		} else if tx != nil {
			drainRetiredTxMaterializers(tx)
		}
	}()
	if format == collections.DocumentFormatTemplateV1 && col != nil && len(ids) > 1 {
		appendIncPath := func(path string) {
			for _, existing := range stmtIncPaths {
				if existing == path {
					return
				}
			}
			stmtIncPaths = append(stmtIncPaths, path)
		}
		if perRowOps != nil {
			for _, rOps := range perRowOps {
				for _, op := range rOps {
					if op.Kind == updateOpInc {
						appendIncPath(op.Path)
					}
				}
			}
		} else {
			for _, op := range singleOps {
				if op.Kind == updateOpInc {
					appendIncPath(op.Path)
				}
			}
		}
		if len(stmtIncPaths) > 0 {
			stmtProj, err = col.NewRowFieldProjector(stmtIncPaths, collections.RowFieldProjectorOptions{})
			if err != nil {
				return 0, err
			}
		}
	}
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		cur, found, err := tx.GetInto(stmt.Table, id, curBuf[:0])
		if err != nil {
			return 0, err
		}
		if cap(cur) <= sqlUpdateCurBufMaxRetainBytes {
			curBuf = cur[:0]
		} else {
			curBuf = nil
		}
		if !found {
			continue
		}
		rowOps := singleOps
		if perRowOps != nil {
			rowOps = perRowOps[i]
		}
		if format == collections.DocumentFormatTemplateV1 && col != nil {
			if mat == nil {
				mat, pooledMat, ownMat, err = conn.acquireTxMaterializer(tx, col)
				if err != nil {
					return 0, err
				}
				seenMatReplace = txMatReplaceCount.Load()
			} else if !ownMat {
				if curReplace := txMatReplaceCount.Load(); curReplace != seenMatReplace {
					seenMatReplace = curReplace
					if refreshedMat := lookupCachedTxMaterializer(tx, col); refreshedMat != nil {
						mat = refreshedMat
					}
				}
			}
		}
		stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, id)
		var patchDst []byte
		if usePatchSlab {
			patchDst = patchSlab.reserveDst(len(cur))
		} else if singleRowPatchDstPtr != nil {
			patchDst = (*singleRowPatchDstPtr)[:0]
		}
		repl, patchedJSON, changed, err := patchDocBytesWithGeneratedColsMatProjInto(patchDst, ctx, mgr, col, meta.Options.RowSchema, stmt.Table, id, format, cur, stagedRaw, hasStagedRaw, rowOps, mat, stmtProj, stmtIncPaths)
		if err != nil {
			return 0, err
		}
		if changed && usePatchSlab && patchDst != nil {
			repl = patchSlab.finish(patchDst, repl)
		}
		if changed {
			if err := validateDomainIncOpsOnTxDocWithDC(ctx, mgr, col, meta.Options.RowSchema, meta.Options.DocumentConstraints, stmt.Table, id, format, repl, patchedJSON, rowOps); err != nil {
				return 0, err
			}
		}
		newID := id
		if touchesPK && changed && meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			nt, err := extractSchemaTupleFromTxDoc(col, format, repl, patchedJSON, len(patchedJSON) > 0, id, schema)
			if err != nil {
				return 0, err
			}
			pkCol, pkIdx, ok := rowSchemaPKColWithIndex(schema)
			if !ok {
				return 0, fmt.Errorf("%w: primary key column not found on %q", ErrUnsupportedSQL, stmt.Table)
			}
			if nt[pkIdx].IsNullOrMissing() {
				return 0, fmt.Errorf("treedb/sql: primary key column %q cannot be NULL", pkCol.Name)
			}
			rv, err := queryValueToRowValue(nt[pkIdx], pkCol.Type)
			if err != nil {
				return 0, err
			}
			newID, err = EncodeRowPrimaryKeyID(pkCol, rv)
			if err != nil {
				return 0, err
			}
		}
		var original []byte
		if needOriginal && (changed || hasConstraints) {
			original = origSlab.copy(cur)
		}
		pending = append(pending, pendingTxUpdate{
			id:          id,
			newID:       newID,
			original:    original,
			replacement: repl,
			prevRawJSON: stagedRaw,
			hadPrevRaw:  hasStagedRaw,
			newRawJSON:  patchedJSON,
			changed:     changed,
		})
	}
	rollbackUpdates := func(limit int) {
		restoreSlab := newStagedTemplateJSONSlab(limit, 0)
		for j := limit - 1; j >= 0; j-- {
			if pending[j].changed {
				_, _ = tx.Replace(stmt.Table, pending[j].id, pending[j].original)
				if format == collections.DocumentFormatTemplateV1 {
					if pending[j].hadPrevRaw {
						restoreSlab.set(stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON, limit)
					} else {
						deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pending[j].id)
					}
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partGuard != nil && len(pending) > 0 {
		var changedIDs, changedDocs [][]byte
		for _, pu := range pending {
			if pu.changed {
				changedIDs = append(changedIDs, pu.newID)
				changedDocs = append(changedDocs, pu.replacement)
			}
		}
		if len(changedIDs) > 0 {
			if err := validateChildPartitionDocsBounds(ctx, col, meta, partGuard, format, changedIDs, changedDocs, qOpts); err != nil {
				return 0, err
			}
		}
	}
	var (
		oldTuples [][]query.Value
		newTuples [][]query.Value
	)
	constraintSchema := docConstraintsAsTempRowSchema(meta)
	if hasConstraints && constraintSchema != nil {
		oldTuples = make([][]query.Value, len(pending))
		newTuples = make([][]query.Value, len(pending))
		for i, pu := range pending {
			ot, err := extractSchemaTupleFromTxDoc(col, format, pu.original, pu.prevRawJSON, pu.hadPrevRaw, pu.id, constraintSchema)
			if err != nil {
				return 0, err
			}
			oldTuples[i] = ot
			if pu.changed {
				nt, err := extractSchemaTupleFromTxDoc(col, format, pu.replacement, pu.newRawJSON, len(pu.newRawJSON) > 0, pu.newID, constraintSchema)
				if err != nil {
					return 0, err
				}
				if err := validateCheckConstraintsOnTupleContext(ctx, stmt.Table, constraintSchema, nt); err != nil {
					return 0, err
				}
				newTuples[i] = nt
			} else {
				if err := validateCheckConstraintsOnTupleContext(ctx, stmt.Table, constraintSchema, ot); err != nil {
					return 0, err
				}
				newTuples[i] = ot
			}
		}
	}
	var affected int64
	runUpdate := func() error {
		if len(pending) > 8 {
			tx.ReserveStagedWrites(stmt.Table, len(pending))
		}
		var stagedSlab stagedTemplateJSONSlab
		if format == collections.DocumentFormatTemplateV1 && len(pending) > 0 {
			stagedCount := 0
			stagedBytes := 0
			for _, pu := range pending {
				if pu.changed && len(pu.newRawJSON) > 0 {
					stagedCount++
					if len(pu.newRawJSON) <= stagedTemplateJSONDirectMinBytes && stagedBytes <= stagedTemplateJSONChunkMaxBytes {
						stagedBytes += len(pu.newRawJSON)
					}
				}
			}
			stagedSlab = newStagedTemplateJSONSlab(stagedCount, stagedBytes)
		}
		if touchesPK {
			for _, pu := range pending {
				if pu.changed && string(pu.newID) != string(pu.id) {
					if _, err := tx.Delete(stmt.Table, pu.id); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.id)
					}
				}
			}
		}
		if !touchesPK && len(pending) > 1 {
			var (
				idsBuf  [16][]byte
				docsBuf [16][]byte
				idsPtr  *[][]byte
				docsPtr *[][]byte
				ids     [][]byte
				docs    [][]byte
			)
			if len(pending) <= len(idsBuf) {
				ids = idsBuf[:0]
				docs = docsBuf[:0]
			} else {
				idsPtr, ids = acquireUpdateReplaceBatchSlice(len(pending))
				docsPtr, docs = acquireUpdateReplaceBatchSlice(len(pending))
			}
			for i := range pending {
				if pending[i].changed {
					ids = append(ids, pending[i].id)
					docs = append(docs, pending[i].replacement)
				}
			}
			if len(ids) > 0 {
				_, replaceErr := tx.ReplaceBatch(stmt.Table, ids, docs)
				releaseUpdateReplaceBatchSlice(idsPtr, ids)
				releaseUpdateReplaceBatchSlice(docsPtr, docs)
				idsPtr, docsPtr = nil, nil
				if replaceErr != nil {
					return replaceErr
				}
				if format == collections.DocumentFormatTemplateV1 {
					for i := range pending {
						pu := &pending[i]
						if !pu.changed {
							continue
						}
						if len(pu.newRawJSON) > 0 {
							stagedSlab.set(stagedTemplateJSON, stmt.Table, pu.id, pu.newRawJSON, len(pending))
							if conn != nil && stagedTemplateJSON == &conn.stagedTemplateJSON {
								conn.noteStagedTemplateJSONLen(stmt.Table, len(pending))
							}
						} else {
							deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.id)
						}
					}
				}
			} else {
				releaseUpdateReplaceBatchSlice(idsPtr, ids)
				releaseUpdateReplaceBatchSlice(docsPtr, docs)
			}
			affected += int64(len(pending))
		} else {
			for i, pu := range pending {
				if pu.changed {
					if touchesPK && string(pu.newID) != string(pu.id) {
						if _, err := tx.Insert(stmt.Table, pu.newID, pu.replacement); err != nil {
							return err
						}
						if format == collections.DocumentFormatTemplateV1 {
							if len(pu.newRawJSON) > 0 {
								stagedSlab.set(stagedTemplateJSON, stmt.Table, pu.newID, pu.newRawJSON, len(pending))
								if conn != nil && stagedTemplateJSON == &conn.stagedTemplateJSON {
									conn.noteStagedTemplateJSONLen(stmt.Table, len(pending))
								}
							} else {
								deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.newID)
							}
						}
					} else {
						if _, err := tx.Replace(stmt.Table, pu.id, pu.replacement); err != nil {
							rollbackUpdates(i)
							return err
						}
						if format == collections.DocumentFormatTemplateV1 {
							if len(pu.newRawJSON) > 0 {
								stagedSlab.set(stagedTemplateJSON, stmt.Table, pu.id, pu.newRawJSON, len(pending))
								if conn != nil && stagedTemplateJSON == &conn.stagedTemplateJSON {
									conn.noteStagedTemplateJSONLen(stmt.Table, len(pending))
								}
							} else {
								deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.id)
							}
						}
					}
				}
				affected++
			}
		}
		if hasConstraints && constraintSchema != nil {
			var parentChanges []parentRowChange
			for i := range pending {
				if err := conn.validateChildFKsOnTupleInTx(ctx, tx, stmt.Table, constraintSchema, newTuples[i]); err != nil {
					return err
				}
				if pending[i].changed {
					parentChanges = append(parentChanges, parentRowChange{oldTuple: oldTuples[i], newTuple: newTuples[i]})
				}
			}
			if len(parentChanges) > 0 {
				if err := conn.enforceParentUpdateFKsInTx(ctx, tx, stmt.Table, constraintSchema, parentChanges, nil); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if touchesPK && conn == nil {
		return 0, fmt.Errorf("%w: updating PRIMARY KEY column requires a transactional connection", ErrUnsupportedSQL)
	}
	if hasConstraints || touchesPK {
		if err := conn.withStmtSavepoint(runUpdate); err != nil {
			return 0, err
		}
	} else if err := runUpdate(); err != nil {
		return 0, err
	}
	lockTracker.commit()
	return affected, nil
}

func patchDocBytesForTx(
	col *collections.Collection,
	format collections.DocumentFormat,
	current []byte,
	stagedRawJSON []byte,
	hasStagedRawJSON bool,
	ops []compiledUpdateOp,
) ([]byte, []byte, bool, error) {
	return patchDocBytesForTxWithMat(col, format, current, stagedRawJSON, hasStagedRawJSON, ops, nil)
}

func patchDocBytesForTxWithMat(
	col *collections.Collection,
	format collections.DocumentFormat,
	current []byte,
	stagedRawJSON []byte,
	hasStagedRawJSON bool,
	ops []compiledUpdateOp,
	mat *collections.StoredDocumentJSONMaterializer,
) ([]byte, []byte, bool, error) {
	return patchDocBytesForTxWithMatProj(col, format, current, stagedRawJSON, hasStagedRawJSON, ops, mat, nil, nil)
}

type pendingTxUpdate struct {
	id          []byte
	newID       []byte
	original    []byte
	replacement []byte
	prevRawJSON []byte
	hadPrevRaw  bool
	newRawJSON  []byte
	changed     bool
}

const pendingTxUpdatePoolMaxCap = 4096

var pendingTxUpdatePool = sync.Pool{
	New: func() any {
		s := make([]pendingTxUpdate, 0, 8)
		return &s
	},
}

func acquirePendingTxUpdates(minCap int) (*[]pendingTxUpdate, []pendingTxUpdate) {
	if minCap > pendingTxUpdatePoolMaxCap {
		return nil, make([]pendingTxUpdate, 0, minCap)
	}
	sp := pendingTxUpdatePool.Get().(*[]pendingTxUpdate)
	s := *sp
	if cap(s) < minCap {
		s = make([]pendingTxUpdate, 0, minCap)
		*sp = s
	} else {
		s = s[:0]
		*sp = s
	}
	return sp, s
}

func releasePendingTxUpdates(sp *[]pendingTxUpdate, s []pendingTxUpdate) {
	clear(s)
	if sp == nil {
		return
	}
	if old := *sp; len(old) > 0 {
		clear(old)
	}
	if cap(s) <= pendingTxUpdatePoolMaxCap {
		*sp = s[:0]
		pendingTxUpdatePool.Put(sp)
		return
	}
	*sp = nil
}

var templateV1PatchSlicePool = sync.Pool{
	New: func() any {
		s := make([]collections.TemplateV1FieldPatch, 0, 4)
		return &s
	},
}

func patchDocBytesForTxWithMatProj(
	col *collections.Collection,
	format collections.DocumentFormat,
	current []byte,
	stagedRawJSON []byte,
	hasStagedRawJSON bool,
	ops []compiledUpdateOp,
	mat *collections.StoredDocumentJSONMaterializer,
	proj *collections.RowFieldProjector,
	projPaths []string,
) ([]byte, []byte, bool, error) {
	return patchDocBytesForTxWithMatProjInto(nil, col, format, current, stagedRawJSON, hasStagedRawJSON, ops, mat, proj, projPaths)
}

func patchDocBytesForTxWithMatProjInto(
	dst []byte,
	col *collections.Collection,
	format collections.DocumentFormat,
	current []byte,
	stagedRawJSON []byte,
	hasStagedRawJSON bool,
	ops []compiledUpdateOp,
	mat *collections.StoredDocumentJSONMaterializer,
	proj *collections.RowFieldProjector,
	projPaths []string,
) ([]byte, []byte, bool, error) {
	repl, patchedJSON, changed, _, err := patchDocBytesForTxWithMatProjIntoCore(dst, col, format, current, stagedRawJSON, hasStagedRawJSON, ops, mat, proj, projPaths, nil, false)
	return repl, patchedJSON, changed, err
}

func patchDocBytesForTxWithMatProjIntoCore(
	dst []byte,
	col *collections.Collection,
	format collections.DocumentFormat,
	current []byte,
	stagedRawJSON []byte,
	hasStagedRawJSON bool,
	ops []compiledUpdateOp,
	mat *collections.StoredDocumentJSONMaterializer,
	proj *collections.RowFieldProjector,
	projPaths []string,
	lazyCommitMat *sqlRCRebaseBatchState,
	propagateMatNotFound bool,
) ([]byte, []byte, bool, bool, error) {
	switch format {
	case collections.DocumentFormatBSON:
		b, chg, err := patchBSONDocument(current, ops)
		return b, nil, chg, false, err
	case collections.DocumentFormatTemplateV1:
		if col == nil && hasStagedRawJSON {
			patchedJSON, chg, err := patchJSONDocument(stagedRawJSON, ops)
			if err != nil || !chg {
				return nil, nil, false, false, err
			}
			var enc collections.TemplateV1Encoder
			reencoded, err := enc.EncodeDocumentJSON(patchedJSON)
			if err != nil {
				return nil, nil, false, false, err
			}
			return reencoded, patchedJSON, true, false, nil
		}
		activeOps := ops
		allIncVerified := false
		if hasIncOp(ops) {
			filtered, err := filterTemplateV1IncOpsForRawDocWithProj(col, current, ops, proj, projPaths)
			if err != nil {
				return nil, nil, false, false, err
			}
			if len(filtered) == 0 {
				return nil, nil, false, false, nil
			}
			allIncVerified = len(filtered) == len(ops)
			if allIncVerified {
				for _, op := range ops {
					if op.Kind == updateOpInc && op.RowCol != nil && !op.RowCol.Nullable && op.Path != op.RowCol.Name {
						allIncVerified = false
						break
					}
				}
			}
			activeOps = filtered
		}
		sp := templateV1PatchSlicePool.Get().(*[]collections.TemplateV1FieldPatch)
		patches, err := buildTemplateV1PatchesInto((*sp)[:0], activeOps)
		if err != nil {
			buf := *sp
			clear(buf[:cap(buf)])
			if cap(buf) <= 32 {
				*sp = buf[:0]
				templateV1PatchSlicePool.Put(sp)
			}
			return nil, nil, false, false, err
		}
		defer func() {
			clear(patches)
			if cap(patches) <= 32 {
				*sp = patches[:0]
				templateV1PatchSlicePool.Put(sp)
			}
		}()
		if mat == nil && col == nil && collections.IsStagedTemplateV1Envelope(current) {
			reencoded, changed, err := collections.PatchStagedTemplateV1Document(current, patches)
			if err != nil || !changed {
				return nil, nil, false, false, err
			}
			return reencoded, nil, true, false, nil
		}
		callerProvidedMat := mat != nil
		if mat == nil && lazyCommitMat != nil && col != nil {
			mat, err = lazyCommitMat.acquireCommitMat()
			if err != nil {
				return nil, nil, false, false, err
			}
			callerProvidedMat = true
		} else if mat == nil {
			mat, err = col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, nil, false, false, err
			}
			defer func() { _ = mat.Close() }()
		}
		reencoded, changed, err := mat.PatchTemplateV1DocumentInto(dst, current, patches)
		if err != nil && callerProvidedMat && !propagateMatNotFound && col != nil && isTemplateV1NotFoundError(err) {
			// A newly learned template ID (e.g. inserted or refreshed after the
			// cached tx materializer capture) is not visible in the older
			// snapshot: replace/reuse the cached tx materializer when registered
			// so subsequent rows in the statement/tx reuse the fresh capture, or
			// fall back to a one-shot materializer when mat is uncached.
			retryMat, cached, fErr := replaceOrReuseRegisteredTxMaterializer(col, mat)
			if fErr != nil {
				return nil, nil, false, false, fErr
			}
			if !cached {
				defer func() { _ = retryMat.Close() }()
			}
			reencoded, changed, err = retryMat.PatchTemplateV1DocumentInto(dst, current, patches)
			if err != nil && cached && isTemplateV1NotFoundError(err) {
				freshMat, freshCached, fErr2 := replaceOrReuseRegisteredTxMaterializer(col, retryMat)
				if fErr2 != nil {
					return nil, nil, false, false, fErr2
				}
				if !freshCached {
					defer func() { _ = freshMat.Close() }()
				}
				reencoded, changed, err = freshMat.PatchTemplateV1DocumentInto(dst, current, patches)
			}
		}
		if err != nil {
			return nil, nil, false, false, err
		}
		if !changed {
			return nil, nil, false, allIncVerified, nil
		}
		return reencoded, nil, true, allIncVerified, nil
	default:
		b, chg, notNullIncVerified, err := patchJSONDocumentVerifiedInto(dst, current, ops)
		return b, nil, chg, notNullIncVerified, err
	}
}

func isTemplateV1NotFoundError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "template-v1 template not found")
}

func execDeleteInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedDeleteInTx(ctx, conn, mgr, tx, stagedTemplateJSON, partMeta, stmt, params, qOpts)
	}
	meta, err := tx.MetaView(stmt.Table)
	if err != nil {
		return 0, err
	}
	col := openCollectionSharedOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)
	hasConstraints := conn != nil && conn.tableHasConstraintsInTx(tx, stmt.Table, true)

	rcLock := shouldRCLockDML(ctx, tx, stmt.Table)
	var joinRes *multiDMLJoinResult
	// LIFO defer order: register joinRes ID/chunk cleanup BEFORE
	// releasePooledStmtRowLockTracker so lockTracker.restoreAll() reads
	// still-valid ID bytes on error paths before pooledIDChunks are recycled.
	defer func() {
		if joinRes != nil {
			joinRes.releaseMatchedIDs()
			joinRes.releaseIDChunks()
		}
	}()
	var lockTracker *pooledStmtRowLockTracker
	if rcLock {
		lockTracker = acquirePooledStmtRowLockTracker(tx, stmt.Table)
		defer releasePooledStmtRowLockTracker(lockTracker)
	}

	var ids [][]byte
	if stmt.Using != nil {
		rlsEnabled := (col != nil && col.RLSPolicy().Enabled) || (col == nil && mgr != nil && mgr.CollectionRLSPolicy(stmt.Table).Enabled)
		includeDoc := rlsEnabled || len(stmt.UsingJoins) > 0 || dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.Using, stmt.UsingJoins, nil, stmt.Where, stmt.Returning, tableHasTriggers(mgr, stmt.Table))
		joinCtx := ctx
		if !includeDoc {
			joinCtx = withMultiDMLOmitDoc(ctx)
		}
		var err error
		joinRes, _, _, err = evalMultiDMLJoinWithRCLock(joinCtx, mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, rcLock, lockTracker.raw(), dmlNeedsRawBSON(nil, stmt.Where, nil))
		if err != nil {
			return 0, err
		}
		ids = joinRes.matchedIDs
		joinRes.releaseJoinedSlab()
	} else {
		// Fast path: WHERE _id = ? or WHERE <pk_col> = ?
		if !hasConstraints {
			pointPKBuf := txPointPKBufPool.Get().(*[16]byte)
			defer txPointPKBufPool.Put(pointPKBuf)
			if pointID, ok, err := extractPointIDPredicateForMetaInto(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias), pointPKBuf); err != nil {
				return 0, err
			} else if ok {
				if len(pointID) == 0 {
					return 0, nil
				}
				if rcLock {
					prevMode, hadLock := tx.RowLockInfo(stmt.Table, pointID)
					acquired, _, _, _, lErr := tx.LockKeyForReadCommittedRefresh(ctx, stmt.Table, pointID, collections.RowLockModeUpdate, false, false)
					if lErr != nil {
						return 0, lErr
					}
					if !acquired {
						return 0, nil
					}
					lockTracker.recordKeyCopy(pointID, prevMode, hadLock)
				}
				deleted, err := tx.Delete(stmt.Table, pointID)
				if err != nil {
					return 0, err
				}
				if deleted {
					deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pointID)
					lockTracker.commit()
					return 1, nil
				}
				return 0, nil
			}
		}

		ids, err = resolveAndLockDMLIDsInTx(ctx, col, mgr, tx, meta, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts, rcLock, lockTracker.raw())
		if err != nil {
			return 0, err
		}
	}
	// Snapshot pre-statement docs before deleting so mid-statement cancellation
	// or error restores every already-deleted row atomically.
	type pendingTxDelete struct {
		id          []byte
		original    []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		deleted     bool
	}
	pending := make([]pendingTxDelete, 0, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		cur, found, err := tx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return 0, err
		}
		if !found {
			continue
		}
		prevRaw, hadPrev := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, id)
		pending = append(pending, pendingTxDelete{
			id:          id,
			original:    cur,
			prevRawJSON: prevRaw,
			hadPrevRaw:  hadPrev,
		})
	}
	rollbackDeletes := func(limit int) {
		restoreSlab := newStagedTemplateJSONSlab(limit, 0)
		for j := limit - 1; j >= 0; j-- {
			if pending[j].deleted {
				_, _ = tx.Insert(stmt.Table, pending[j].id, pending[j].original)
				if pending[j].hadPrevRaw {
					restoreSlab.set(stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON, limit)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var deletedTuples [][]query.Value
	delConstraintSchema := docConstraintsAsTempRowSchema(meta)
	if hasConstraints && delConstraintSchema != nil && len(pending) > 0 {
		deletedTuples = make([][]query.Value, 0, len(pending))
		for _, pd := range pending {
			dt, err := extractSchemaTupleFromTxDoc(col, format, pd.original, pd.prevRawJSON, pd.hadPrevRaw, pd.id, delConstraintSchema)
			if err != nil {
				return 0, err
			}
			deletedTuples = append(deletedTuples, dt)
		}
	}
	var deletedCount int64
	runDelete := func() error {
		if len(pending) > 8 {
			tx.ReserveStagedWrites(stmt.Table, len(pending))
		}
		var actualDeleted [][]query.Value
		for i := range pending {
			deleted, err := tx.Delete(stmt.Table, pending[i].id)
			if err != nil {
				rollbackDeletes(i)
				return err
			}
			if deleted {
				pending[i].deleted = true
				deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pending[i].id)
				if i < len(deletedTuples) {
					actualDeleted = append(actualDeleted, deletedTuples[i])
				}
				deletedCount++
			}
		}
		if hasConstraints && delConstraintSchema != nil && len(actualDeleted) > 0 {
			if err := conn.enforceParentDeleteFKsInTx(ctx, tx, stmt.Table, delConstraintSchema, actualDeleted, nil); err != nil {
				return err
			}
		}
		return nil
	}
	if hasConstraints {
		if err := conn.withStmtSavepoint(runDelete); err != nil {
			return 0, err
		}
	} else if err := runDelete(); err != nil {
		return 0, err
	}
	lockTracker.commit()
	return deletedCount, nil
}

func filterPerRowOpsByIndex(perRowOps [][]compiledUpdateOp, keepIdx []int) [][]compiledUpdateOp {
	if keepIdx == nil {
		return perRowOps
	}
	filtered := make([][]compiledUpdateOp, len(keepIdx))
	for k, idx := range keepIdx {
		filtered[k] = perRowOps[idx]
	}
	return filtered
}

func resolveAndLockDMLIDsInTx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	meta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	table, alias string,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
	rcLock bool,
	lockTracker *stmtRowLockTracker,
) ([][]byte, error) {
	isPointPK := false
	var (
		ids [][]byte
		err error
	)
	if pointID, ok, pErr := extractPointIDPredicateForMeta(where, params, meta, table, dmlTargetAlias(table, alias)); pErr != nil {
		return nil, pErr
	} else if ok {
		if len(pointID) == 0 {
			return nil, nil
		}
		ids = [][]byte{pointID}
		isPointPK = true
	} else {
		ids, err = resolveMatchingIDsInTx(ctx, col, mgr, tx, stagedTemplateJSON, table, alias, where, params, qOpts)
		if err != nil {
			return nil, err
		}
	}
	if rcLock && len(ids) > 0 {
		ids, _, err = lockAndReevalIDsInTx(ctx, col, tx, meta, stagedTemplateJSON, table, alias, where, params, qOpts, isPointPK, ids, lockTracker)
		if err != nil {
			return nil, err
		}
	}
	return ids, nil
}

func filterMultiDMLJoinResult(joinRes *multiDMLJoinResult, allowed map[string]struct{}) {
	if joinRes == nil || allowed == nil || len(joinRes.matchedIDs) == 0 {
		return
	}
	keep := 0
	for i, id := range joinRes.matchedIDs {
		if _, ok := allowed[string(id)]; !ok {
			continue
		}
		joinRes.matchedIDs[keep] = id
		if joinRes.joinedTbl != nil && i < len(joinRes.joinedTbl.rows) {
			joinRes.joinedTbl.rows[keep] = joinRes.joinedTbl.rows[i]
		}
		keep++
	}
	joinRes.matchedIDs = joinRes.matchedIDs[:keep]
	if joinRes.joinedTbl != nil && keep <= len(joinRes.joinedTbl.rows) {
		joinRes.joinedTbl.rows = joinRes.joinedTbl.rows[:keep]
	}
}

// testBeforeMultiDMLRCLock is an optional package-internal test hook invoked
// in evalMultiDMLJoinWithRCLock immediately after the initial join snapshot is
// evaluated and right before lockTracker.lockIDsSorted acquires row locks.
var testBeforeMultiDMLRCLock atomic.Pointer[func()]

func evalMultiDMLJoinWithRCLock(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	targetTable string,
	targetAlias string,
	fromRef *TableRef,
	fromJoins []*JoinClause,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
	rcLock bool,
	lockTracker *stmtRowLockTracker,
	needRawBSON bool,
) (*multiDMLJoinResult, *memBudget, bool, error) {
	txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, b *memBudget) (*memTable, error) {
		return loadCollectionToMemTableInTx(loadCtx, loadCol, tx, stagedTemplateJSON, name, alias, qOpts, b)
	}
	var origCandSet map[string]struct{}
	var retainedIDChunks []*[]byte
	releaseRetainedChunks := func() {
		if len(retainedIDChunks) > 0 {
			putPooledIDChunks(retainedIDChunks)
			retainedIDChunks = nil
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			if len(retainedIDChunks) > 0 && lockTracker != nil && lockTracker.len() > 0 {
				lockTracker.restoreAll()
			}
			releaseRetainedChunks()
			return nil, nil, false, err
		}
		pointLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, candIDs [][]byte, b *memBudget) (*memTable, error) {
			loadIDs := candIDs
			if rcLock && origCandSet != nil && len(candIDs) > 0 {
				filtered := make([][]byte, 0, len(candIDs))
				for _, id := range candIDs {
					if _, ok := origCandSet[string(id)]; ok {
						filtered = append(filtered, id)
					}
				}
				loadIDs = filtered
			}
			return loadCollectionRowsByIDs(loadCtx, loadCol, tx, stagedTemplateJSON, name, alias, loadIDs, b)
		}
		// Always evaluate the join + full WHERE without acquiring row locks in
		// pointLoader first so a snapshot refresh while locking cannot admit a
		// target row that failed a residual predicate in the initial view.
		evalCtx := ctx
		if rcLock {
			evalCtx = withMultiDMLSkipRCLock(ctx)
		}
		budget := newMemBudget(qOpts)
		budget.needRawBSON = needRawBSON || exprNeedsRawBSON(where)
		joinRes, err := evalMultiDMLJoin(withMultiDMLPointLoader(evalCtx, pointLoader), mgr, targetTable, targetAlias, fromRef, fromJoins, where, params, qOpts, budget, txLoader)
		if err != nil {
			if len(retainedIDChunks) > 0 && lockTracker != nil && lockTracker.len() > 0 {
				lockTracker.restoreAll()
			}
			releaseRetainedChunks()
			return nil, nil, false, err
		}
		if !rcLock {
			return joinRes, budget, joinRes.usedPKFastPath, nil
		}
		if origCandSet == nil {
			if len(joinRes.matchedIDs) == 0 {
				return joinRes, budget, joinRes.usedPKFastPath, nil
			}
		} else {
			// Keep refreshed join retries restricted to the initial target set
			// so a concurrent commit cannot cause this statement to lock or
			// mutate rows that did not qualify in its initial view.
			filterMultiDMLJoinResult(joinRes, origCandSet)
		}
		allLocked := true
		for _, id := range joinRes.matchedIDs {
			if !lockTracker.hasLocked(id) {
				allLocked = false
				break
			}
		}
		if allLocked {
			lockTracker.restoreUnmatched(joinRes.matchedIDs)
			if len(retainedIDChunks) > 0 {
				joinRes.pooledIDChunks = append(joinRes.pooledIDChunks, retainedIDChunks...)
				retainedIDChunks = nil
			}
			return joinRes, budget, joinRes.usedPKFastPath, nil
		}
		// Deadlock-freedom rule: if any target ID in the original candidate set
		// is not yet locked by this statement (e.g. initial pass or reappeared
		// key), restore all locks newly acquired by this statement and restart
		// sorted bytes.Compare lock acquisition.
		if lockTracker.len() > 0 {
			lockTracker.restoreAll()
		}
		releaseRetainedChunks()
		if hook := testBeforeMultiDMLRCLock.Load(); hook != nil {
			(*hook)()
		}
		_, anyRefreshed, err := lockTracker.lockIDsSorted(ctx, joinRes.matchedIDs)
		if err != nil {
			if lockTracker.len() > 0 {
				lockTracker.restoreAll()
			}
			joinRes.releaseJoinedSlab()
			joinRes.releaseMatchedIDs()
			joinRes.releaseIDChunks()
			return nil, nil, false, err
		}
		if !anyRefreshed {
			missingAny := false
			for _, id := range joinRes.matchedIDs {
				if !lockTracker.hasLocked(id) {
					missingAny = true
					break
				}
			}
			if missingAny {
				keepSet := make(map[string]struct{}, len(joinRes.matchedIDs))
				for _, id := range joinRes.matchedIDs {
					if lockTracker.hasLocked(id) {
						keepSet[string(id)] = struct{}{}
					}
				}
				filterMultiDMLJoinResult(joinRes, keepSet)
			}
			lockTracker.restoreUnmatched(joinRes.matchedIDs)
			return joinRes, budget, joinRes.usedPKFastPath, nil
		}
		// Only materialize origCandSet when a snapshot refresh forces a retry
		// pass, avoiding O(N) map + string allocations on the common allLocked
		// or non-refreshed fast path.
		if origCandSet == nil {
			origCandSet = make(map[string]struct{}, len(joinRes.matchedIDs))
			for _, id := range joinRes.matchedIDs {
				origCandSet[string(id)] = struct{}{}
			}
		}
		joinRes.releaseJoinedSlab()
		joinRes.releaseMatchedIDs()
		// lockTracker.records retains ID byte slices pointing into
		// joinRes.pooledIDChunks while locks are held across the retry pass.
		// Keep those chunks alive until either lockTracker.restoreAll() clears
		// them or the final joinRes takes ownership on return.
		if lockTracker.len() > 0 && len(joinRes.pooledIDChunks) > 0 {
			retainedIDChunks = append(retainedIDChunks, joinRes.pooledIDChunks...)
			joinRes.pooledIDChunks = nil
		} else {
			joinRes.releaseIDChunks()
		}
	}
}

type txWhereEvaluator struct {
	col                *collections.Collection
	txMeta             collections.CollectionMeta
	stagedTemplateJSON map[string]map[string][]byte
	table              string
	docFmt             collections.DocumentFormat
	paths              []string
	compiledFilter     *query.CompiledExpr
	proj               *collections.RowFieldProjector
	mat                *collections.StoredDocumentJSONMaterializer
	arena              *query.ByteArena
	scalars            []collections.ProjectedScalar
	tuple              []query.Value
}

func newTxWhereEvaluator(
	ctx context.Context,
	col *collections.Collection,
	txMeta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	alias string,
	where Expr,
	params []ParamValue,
	opts query.QueryOptions,
) (*txWhereEvaluator, error) {
	if where == nil {
		return nil, nil
	}
	sel := &SelectStmt{
		Select: []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}},
		From:   TableRef{Name: table, Alias: dmlTargetAlias(table, alias)},
		Where:  where,
	}
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	sc := &selectCompiler{
		col:           col,
		databaseName:  DatabaseNameFromContext(ctx),
		sessionLookup: SessionParamLookupFromContext(ctx),
		meta:          txMeta,
		stmt:          sel,
		params:        params,
		primaryTable:  sel.From.Name,
		primaryAlias:  sel.From.Alias,
		aggIndex:      make(map[string]string),
		docColIdx:     -1,
	}
	if selectNeedsSession(sel) || selectHasSessionDomainCast(sc.sessionLookup, sel) {
		sc.catalogCtx = ctx
	}
	plan, err := sc.buildPlan()
	if err != nil {
		return nil, err
	}
	if plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		return nil, fmt.Errorf("%w: ranked search is not supported in transactional WHERE evaluation", ErrUnsupportedSQL)
	}
	if plan.Filter == nil {
		return nil, nil
	}
	pathToSlot := make(map[string]int)
	var paths []string
	needsDoc := false
	resolveDocSlot := func(path string) int {
		if path == "_id" {
			return -1
		}
		if path == "_doc" || path == query.PrimaryRawDocField || path == query.PrimaryRawBSONDocField {
			needsDoc = true
			return -1
		}
		if idx, ok := pathToSlot[path]; ok {
			return idx
		}
		idx := len(paths)
		pathToSlot[path] = idx
		paths = append(paths, path)
		return idx
	}
	compiledFilter, err := query.CompileExpr(plan.Filter, resolveDocSlot, qParams)
	if err != nil {
		return nil, err
	}
	docFmt := docFormatForTx(col, txMeta)
	var proj *collections.RowFieldProjector
	if len(paths) > 0 && col != nil {
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
	}
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 && needsDoc && col != nil {
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			if proj != nil {
				_ = proj.Close()
			}
			return nil, err
		}
	}
	maxMem := opts.MaxMemoryBytes
	if maxMem <= 0 {
		maxMem = query.DefaultMaxMemoryBytes
	}
	return &txWhereEvaluator{
		col:                col,
		txMeta:             txMeta,
		stagedTemplateJSON: stagedTemplateJSON,
		table:              table,
		docFmt:             docFmt,
		paths:              paths,
		compiledFilter:     compiledFilter,
		proj:               proj,
		mat:                mat,
		arena:              query.NewByteArena(maxMem),
		scalars:            make([]collections.ProjectedScalar, len(paths)),
		tuple:              make([]query.Value, len(paths)),
	}, nil
}

func (e *txWhereEvaluator) close() {
	if e == nil {
		return
	}
	if e.mat != nil {
		_ = e.mat.Close()
	}
	if e.proj != nil {
		_ = e.proj.Close()
	}
	if e.arena != nil {
		e.arena.Release()
	}
}

func (e *txWhereEvaluator) evalBool(id, doc []byte) (bool, error) {
	if e == nil || e.compiledFilter == nil {
		return true, nil
	}
	e.arena.Reset()
	rowDoc := doc
	rowFmt := e.docFmt
	rowMat := e.mat
	if e.docFmt == collections.DocumentFormatTemplateV1 {
		if stagedRaw, ok := lookupStagedTemplateJSON(e.stagedTemplateJSON, e.table, id); ok {
			rowDoc = stagedRaw
			rowFmt = collections.DocumentFormatJSON
			rowMat = nil
			if len(e.paths) > 0 {
				if err := extractJSONFieldsForTx(stagedRaw, e.paths, e.txMeta.Options.RowSchema, e.tuple); err != nil {
					return false, err
				}
			}
		} else if e.proj != nil {
			if _, err := e.proj.Extract(doc, e.scalars); err != nil {
				return false, err
			}
			if err := fillTupleFromScalarsForTx(e.col, e.docFmt, doc, e.paths, e.scalars, e.tuple); err != nil {
				return false, err
			}
		} else if len(e.paths) > 0 {
			if err := extractDocFieldsWithoutColForTx(e.docFmt, doc, e.paths, e.txMeta.Options.RowSchema, e.tuple); err != nil {
				return false, err
			}
		}
	} else if e.proj != nil {
		if _, err := e.proj.Extract(doc, e.scalars); err != nil {
			return false, err
		}
		if err := fillTupleFromScalarsForTx(e.col, e.docFmt, doc, e.paths, e.scalars, e.tuple); err != nil {
			return false, err
		}
	} else if len(e.paths) > 0 {
		if err := extractDocFieldsWithoutColForTx(e.docFmt, doc, e.paths, e.txMeta.Options.RowSchema, e.tuple); err != nil {
			return false, err
		}
	}
	meta := query.RowMeta{
		ID:        id,
		Document:  rowDoc,
		DocFormat: rowFmt,
		Mat:       rowMat,
	}
	return e.compiledFilter.EvalBool(e.tuple, meta, e.arena, query.NullSemanticsSQL)
}

func lockAndReevalIDsInTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	meta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	alias string,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
	isPointPK bool,
	ids [][]byte,
	lockTracker *stmtRowLockTracker,
) ([][]byte, []int, error) {
	if len(ids) == 0 {
		return nil, nil, nil
	}
	var whereEval *txWhereEvaluator
	defer func() {
		if whereEval != nil {
			whereEval.close()
		}
	}()
	evalDoc := func(id, doc []byte) (bool, error) {
		if isPointPK || where == nil {
			return true, nil
		}
		if whereEval == nil {
			var wErr error
			whereEval, wErr = newTxWhereEvaluator(ctx, col, meta, stagedTemplateJSON, table, alias, where, params, qOpts)
			if wErr != nil {
				return false, wErr
			}
			if whereEval == nil {
				return true, nil
			}
		}
		return whereEval.evalBool(id, doc)
	}

	var orderBuf [8]int
	var order []int
	if len(ids) <= len(orderBuf) {
		order = orderBuf[:len(ids)]
	} else {
		order = make([]int, len(ids))
	}
	for i := range order {
		order[i] = i
	}
	if len(order) > 1 {
		sort.Slice(order, func(i, j int) bool {
			return bytes.Compare(ids[order[i]], ids[order[j]]) < 0
		})
	}
	var survBuf [8]bool
	var survived []bool
	if len(ids) <= len(survBuf) {
		survived = survBuf[:len(ids)]
	} else {
		survived = make([]bool, len(ids))
	}
	allSurvived := true
	anyRefreshed := false
	firstRefreshPos := -1
	var prevID []byte
	var prevSurvived bool
	for pos, origIdx := range order {
		id := ids[origIdx]
		if len(id) == 0 {
			allSurvived = false
			continue
		}
		if prevID != nil && bytes.Equal(prevID, id) {
			survived[origIdx] = prevSurvived
			if !prevSurvived {
				allSurvived = false
			}
			continue
		}
		prevID = id
		prevMode, hadLock := tx.RowLockInfo(table, id)
		already := lockTracker.hasLocked(id)
		acquired, refreshedDoc, refreshedExists, refreshed, err := tx.LockKeyForReadCommittedRefresh(ctx, table, id, collections.RowLockModeUpdate, false, false)
		if err != nil {
			return nil, nil, err
		}
		if refreshed && !anyRefreshed {
			anyRefreshed = true
			firstRefreshPos = pos
		}
		if !acquired {
			prevSurvived = false
			allSurvived = false
			continue
		}
		if !already {
			lockTracker.record(id, prevMode, hadLock)
		}
		if anyRefreshed || isPointPK {
			docBytes, exists := refreshedDoc, refreshedExists
			if !refreshed {
				var rErr error
				docBytes, exists, rErr = tx.GetInto(table, id, nil)
				if rErr != nil {
					return nil, nil, rErr
				}
			}
			if !exists {
				if !already {
					lockTracker.restoreOne(id)
				}
				prevSurvived = false
				allSurvived = false
				continue
			}
			if anyRefreshed && !isPointPK && where != nil {
				stillMatched, wErr := evalDoc(id, docBytes)
				if wErr != nil {
					return nil, nil, wErr
				}
				if !stillMatched {
					if !already {
						lockTracker.restoreOne(id)
					}
					prevSurvived = false
					allSurvived = false
					continue
				}
			}
		}
		survived[origIdx] = true
		prevSurvived = true
	}

	if anyRefreshed && firstRefreshPos > 0 && !isPointPK && where != nil {
		prevID = nil
		for pos := 0; pos < firstRefreshPos; pos++ {
			origIdx := order[pos]
			if !survived[origIdx] {
				continue
			}
			id := ids[origIdx]
			if prevID != nil && bytes.Equal(prevID, id) {
				survived[origIdx] = prevSurvived
				if !prevSurvived {
					allSurvived = false
				}
				continue
			}
			prevID = id
			docBytes, exists, rErr := tx.GetInto(table, id, nil)
			if rErr != nil {
				return nil, nil, rErr
			}
			if !exists {
				lockTracker.restoreOne(id)
				survived[origIdx] = false
				prevSurvived = false
				allSurvived = false
				continue
			}
			stillMatched, wErr := evalDoc(id, docBytes)
			if wErr != nil {
				return nil, nil, wErr
			}
			if !stillMatched {
				lockTracker.restoreOne(id)
				survived[origIdx] = false
				prevSurvived = false
				allSurvived = false
				continue
			}
			prevSurvived = true
		}
	}

	if allSurvived {
		return ids, nil, nil
	}
	outIDs := make([][]byte, 0, len(ids))
	outIdx := make([]int, 0, len(ids))
	for i, ok := range survived {
		if ok {
			outIDs = append(outIDs, ids[i])
			outIdx = append(outIdx, i)
		}
	}
	return outIDs, outIdx, nil
}

func resolveMatchingIDsInTx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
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
	_, res, err := executeSelectInTx(ctx, col, mgr, tx, stagedTemplateJSON, sel, params, qOpts)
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

// --- Transactional SELECT (RYOW Point-Get & Scan) ---

func (c *sqlConn) execQueryASTInTx(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Rows, error) {
	return c.execQueryASTInTxCore(ctx, stmt, nil, false, args)
}

func (c *sqlConn) execQueryASTInTxParams(ctx context.Context, stmt Stmt, params []ParamValue) (driver.Rows, error) {
	return c.execQueryASTInTxCore(ctx, stmt, params, true, nil)
}

func (c *sqlConn) execQueryASTInTxCore(ctx context.Context, stmt Stmt, params []ParamValue, useParams bool, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	argCount := len(args)
	if useParams {
		argCount = len(params)
	}
	if s, ok := stmt.(*ShowCreateTableStmt); ok {
		if argCount != 0 {
			return nil, fmt.Errorf("%w: SHOW CREATE TABLE takes no arguments, got %d", ErrSyntax, argCount)
		}
		return execShowCreateTableInTxWithDefaultAndTypes(ctx, c.connector.mgr, c.activeTx, s.Table, c.connector.cfg.defaultCompressionProfile, c.txTypeBindings)
	}
	if _, ok := stmt.(*ShowTablesStmt); ok {
		if argCount != 0 {
			return nil, fmt.Errorf("%w: SHOW TABLES takes no arguments, got %d", ErrSyntax, argCount)
		}
		tables, err := listTablesInTx(ctx, c.connector.mgr, c.activeTx)
		if err != nil {
			return nil, err
		}
		return &showTablesRows{tables: tables}, nil
	}
	switch s := stmt.(type) {
	case *InsertStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		if argCount != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, argCount)
		}
		var err error
		if !useParams {
			params, err = convertNamedValues(args)
			if err != nil {
				return nil, err
			}
		}
		if err := c.refreshReadCommittedSnapshot(); err != nil {
			return nil, err
		}
		s, err = rewriteInsertForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var rows driver.Rows
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			prevIns, prevUpd := c.lastOnConflictInserted, c.lastOnConflictUpdated
			defer func() {
				c.lastOnConflictInserted, c.lastOnConflictUpdated = prevIns, prevUpd
			}()
			insStmt, _, mErr := c.materializeInsertSelectForTriggersInTx(ctx, s, params)
			if mErr != nil {
				return mErr
			}
			if err := c.fireInsertBeforeTriggersInTx(ctx, insStmt, int64(len(insStmt.Rows))); err != nil {
				return err
			}
			var rErr error
			rows, rErr = c.execInsertReturningInTx(ctx, insStmt, params)
			if rErr != nil {
				return rErr
			}
			if err := c.fireInsertAfterTriggersInTx(ctx, insStmt, returningRowCount(rows), c.lastOnConflictInserted, c.lastOnConflictUpdated); err != nil {
				_ = rows.Close()
				rows = nil
				return err
			}
			return nil
		})
		return rows, err
	case *UpdateStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		if argCount != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, argCount)
		}
		var err error
		if !useParams {
			params, err = convertNamedValues(args)
			if err != nil {
				return nil, err
			}
		}
		if err := c.refreshReadCommittedSnapshot(); err != nil {
			return nil, err
		}
		s, err = rewriteUpdateForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var updCols []string
		hasTrigs, trigErr := tableHasTriggersErr(c.connector.mgr, s.Table)
		if trigErr != nil {
			return nil, trigErr
		}
		if hasTrigs {
			updCols = updateAssignmentColumns(s.Assignments)
		}
		var rows driver.Rows
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			stmtCtx := ctx
			var capPF *preflightedChildUpdate
			var capPartMap map[string]*preflightedChildUpdate
			var capPartTotal int64
			partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table)
			if pErr == nil && isPart {
				if err := c.fireStmtOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols); err != nil {
					return err
				}
				var capErr error
				capPartMap, capPartTotal, capErr = capturePartitionedUpdateForParentBeforeTriggers(ctx, c, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, partMeta, s, updCols, params, c.connector.cfg.queryOpts, c.txTableLoader())
				if capErr != nil {
					return capErr
				}
			} else if pErr == nil {
				if err := c.fireStmtOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols); err != nil {
					return err
				}
				var capErr error
				capPF, capErr = captureChildUpdateForBeforeTriggers(ctx, c, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, s, updCols, params, c.connector.cfg.queryOpts, c.txTableLoader())
				if capErr != nil {
					return capErr
				}
			}
			if capPartMap != nil {
				stmtCtx = withPreflightedChildUpdateMap(ctx, s.Table, capPartMap)
				if err := c.fireRowOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols, capPartTotal); err != nil {
					return err
				}
			} else if capPF != nil {
				stmtCtx = withPreflightedChildUpdate(ctx, capPF)
				if err := c.fireRowOnlyTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updCols, int64(len(capPF.matchedIDs))); err != nil {
					return err
				}
			} else if err := c.fireBeforeRowOnlyMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventUpdate, updCols, s.From, s.FromJoins, s.Where, params, 0); err != nil {
				return err
			}
			var rErr error
			rows, rErr = c.execUpdateReturningInTx(stmtCtx, s, params)
			if rErr != nil {
				return rErr
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updCols, returningRowCount(rows)); err != nil {
				_ = rows.Close()
				rows = nil
				return err
			}
			if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, s.Table); pErr == nil && isPart {
				if err := validatePartitionedUpdateBoundsAfterParentAfterTrigger(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, partMeta, s, updCols, params, c.effectiveQueryOptsWithCtx(ctx)); err != nil {
					_ = rows.Close()
					rows = nil
					return err
				}
			}
			return nil
		})
		return rows, err
	case *DeleteStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		if argCount != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, argCount)
		}
		var err error
		if !useParams {
			params, err = convertNamedValues(args)
			if err != nil {
				return nil, err
			}
		}
		if err := c.refreshReadCommittedSnapshot(); err != nil {
			return nil, err
		}
		s, err = rewriteDeleteForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var rows driver.Rows
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			if err := c.fireBeforeMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventDelete, nil, s.Using, s.UsingJoins, s.Where, params, 0); err != nil {
				return err
			}
			var rErr error
			rows, rErr = c.execDeleteReturningInTx(ctx, s, params)
			if rErr != nil {
				return rErr
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventDelete, nil, returningRowCount(rows)); err != nil {
				_ = rows.Close()
				rows = nil
				return err
			}
			return nil
		})
		return rows, err
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
	}
	if sel.Locking != nil && sel.Locking.Mode != RowLockNone && c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if argCount != sel.NumParam {
		return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, sel.NumParam, argCount)
	}
	if !useParams {
		var err error
		params, err = convertNamedValues(args)
		if err != nil {
			return nil, err
		}
	}
	if err := c.refreshReadCommittedSnapshot(); err != nil {
		return nil, err
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(c.connector.mgr, sel)
	if pErr != nil {
		return nil, pErr
	}
	if selIsPart && sel.Locking != nil && sel.Locking.Mode != RowLockNone {
		return nil, fmt.Errorf("%w: SELECT ... FOR UPDATE/SHARE on partitioned table %q is not supported", ErrUnsupportedSQL, sel.From.Name)
	}
	if sel.HasExtended || selIsPart || sel.From.Name == "" || selectNeedsSession(sel) || selectHasSessionDomainCastCtx(ctx, sel) || sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil ||
		resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.From.Name) ||
		(sel.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.Join.Table)) {
		return c.execExtendedSelectInTx(ctx, sel, params)
	}
	if _, metaErr := c.activeTx.MetaView(sel.From.Name); metaErr != nil {
		if errors.Is(metaErr, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, c.connector.mgr, sel.From.Name); vErr == nil && isView {
				return c.execExtendedSelectInTx(ctx, sel, params)
			}
		}
		return nil, metaErr
	}
	col := openCollectionSharedOptionalInTx(c.connector.mgr, c.activeTx, sel.From.Name)
	if sel.Explain {
		if err := validateExplainOptions(sel.ExplainOpts); err != nil {
			return nil, err
		}
		cs, err := compileSelectWithContext(ctx, col, c.connector.mgr, sel, params, c.effectiveQueryOptsWithCtx(ctx), DatabaseNameFromContext(ctx))
		if err != nil {
			return nil, err
		}
		plan := cs.Plan.Explain()
		if sel.ExplainOpts != nil && sel.ExplainOpts.Analyze {
			start := time.Now()
			txCS, res, releaseValues, err := executeSelectInTxWithPool(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, params, c.effectiveQueryOptsWithCtx(ctx), true)
			if err != nil {
				if releaseValues != nil {
					releaseValues()
				}
				return nil, err
			}
			rowCount, err := countDriverRows(newQueryRowsPooled(txCS, res, releaseValues))
			if err != nil {
				return nil, err
			}
			plan = appendExplainAnalyzeNotes(plan, sel.ExplainOpts, rowCount, time.Since(start))
		}
		return newExplainRows(cs.Collection, plan), nil
	}
	poolQueryRows := c.sessionSettingsCache.poolQueryRows
	cs, res, releaseValues, err := executeSelectInTxWithPoolEx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, params, c.effectiveQueryOptsWithCtx(ctx), true, poolQueryRows)
	if err != nil {
		if releaseValues != nil {
			releaseValues()
		}
		return nil, err
	}
	return newQueryRowsWithSelectPooledEx(cs, sel, res, releaseValues, poolQueryRows), nil
}

// execExtendedSelectInTx executes extended SELECTs (JOINs, CTEs, subqueries,
// derived tables, window functions, views, UNNEST, and tableless queries)
// against the active MVCC transaction's RYOW snapshot view.
func (c *sqlConn) execExtendedSelectInTx(
	ctx context.Context,
	sel *SelectStmt,
	params []ParamValue,
) (driver.Rows, error) {
	// The materialized executor has no row-locking path. Never silently
	// discard locks when routing catalog expressions away from tx.Scan.
	if sel.Locking != nil && sel.Locking.Mode != RowLockNone && (!sel.Explain || (sel.ExplainOpts != nil && sel.ExplainOpts.Analyze)) {
		return nil, schemaErr("0A000", "row locking is unsupported for extended transactional SELECT")
	}
	if sel.Explain {
		if err := validateExplainOptions(sel.ExplainOpts); err != nil {
			return nil, err
		}
	}
	opts := c.effectiveQueryOptsWithCtx(ctx)
	return execExtendedSelectWithLoader(ctx, c.connector.mgr, sel, params, opts, func(
		loadCtx context.Context,
		col *collections.Collection,
		name, alias string,
		budget *memBudget,
	) (*memTable, error) {
		return loadCollectionToMemTableInTx(loadCtx, col, c.activeTx, c.stagedTemplateJSON, name, alias, opts, budget)
	})
}

func escapeRowFieldProjectorPath(name string) string {
	if strings.IndexByte(name, '\\') < 0 && strings.IndexByte(name, '.') < 0 {
		return name
	}
	var b strings.Builder
	b.Grow(len(name) + 4)
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '\\' || c == '.' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	return b.String()
}

func metaHasDeclaredColumn(meta collections.CollectionMeta, colName string) bool {
	if colName == "" {
		return false
	}
	if rs := meta.Options.RowSchema; rs != nil {
		for _, col := range rs.Columns {
			if col.Name == colName {
				return true
			}
		}
	}
	if dc := meta.Options.DocumentConstraints; dc != nil {
		for _, col := range dc.Columns {
			if col.Name == colName {
				return true
			}
		}
	}
	if meta.Options.DeclaredColumns != nil {
		for _, declared := range *meta.Options.DeclaredColumns {
			if declared == colName {
				return true
			}
		}
	}
	return false
}

func escapeRowFieldProjectorPathForMeta(meta collections.CollectionMeta, path string) string {
	if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(meta, path); ok {
		return mappedPath
	}
	if strings.IndexByte(path, '\\') < 0 && strings.IndexByte(path, '.') < 0 {
		return path
	}
	if metaHasDeclaredColumn(meta, path) {
		return escapeRowFieldProjectorPath(path)
	}
	return path
}

func encodeProjectorSegments(segs []string) string {
	if len(segs) == 0 {
		return ""
	}
	if len(segs) == 1 {
		return escapeRowFieldProjectorPath(segs[0])
	}
	var b strings.Builder
	for i, seg := range segs {
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(escapeRowFieldProjectorPath(seg))
	}
	return b.String()
}

func escapeLiteralProjectorPaths(paths []string) []string {
	var escaped []string
	for i, p := range paths {
		e := escapeRowFieldProjectorPath(p)
		if e == p {
			continue
		}
		if escaped == nil {
			escaped = append([]string(nil), paths...)
		}
		escaped[i] = e
	}
	if escaped != nil {
		return escaped
	}
	return paths
}

func loadCollectionToMemTableInTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	name, alias string,
	opts query.QueryOptions,
	budget *memBudget,
) (*memTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	meta, err := tx.MetaView(name)
	if err != nil {
		return nil, err
	}
	if tx != nil && tx.IsStagedCreated(name) {
		col = nil
	}

	docFmt := docFormatForTx(col, meta)
	omitDoc := multiDMLScanOmitDocFromCtx(ctx)

	var mat *collections.StoredDocumentJSONMaterializer
	if !omitDoc && docFmt == collections.DocumentFormatTemplateV1 && col != nil {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte

	scanLimit := math.MaxInt
	if opts.MaxScanDocs > 0 && opts.MaxScanDocs < int64(math.MaxInt) {
		scanLimit = int(opts.MaxScanDocs)
	}

	materializeDocVal := func(id, raw []byte, skipDocVal bool) ([]byte, query.Value, bool, error) {
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, name, id); ok {
				if skipDocVal || len(stagedRaw) == 0 {
					return stagedRaw, query.NullValue(), true, nil
				}
				return stagedRaw, query.BytesValue(append([]byte(nil), stagedRaw...)), true, nil
			}
			if skipDocVal {
				return raw, query.NullValue(), false, nil
			}
			if len(raw) > 0 && raw[0] != '{' {
				var mErr error
				raw, mErr = materializeTemplateV1DocJSON(raw, nil, false, mat, nil, &matBuf)
				if mErr != nil {
					return nil, query.Value{}, false, mErr
				}
			}
			if len(raw) > 0 {
				return raw, query.BytesValue(append([]byte(nil), raw...)), false, nil
			}
			return raw, query.NullValue(), false, nil
		}
		if skipDocVal {
			return raw, query.NullValue(), false, nil
		}
		if docFmt == collections.DocumentFormatBSON {
			if len(raw) > 0 {
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					return raw, query.BytesValue(extJSON), false, nil
				}
			}
			return raw, query.NullValue(), false, nil
		}
		if len(raw) > 0 {
			return raw, query.BytesValue(append([]byte(nil), raw...)), false, nil
		}
		return raw, query.NullValue(), false, nil
	}

	if isExplicitZeroColumnTable(meta) {
		tbl := newMemTable(nil)
		var scanned int64
		truncated, err := tx.Scan(name, scanLimit, func(rec collections.DocumentRecord) (bool, error) {
			scanned++
			if scanned&255 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			tbl.rows = append(tbl.rows, []query.Value{})
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if truncated && opts.MaxScanDocs > 0 {
			return nil, fmt.Errorf("treedb/sql: scan exceeded MaxScanDocs (%d) on table %q", opts.MaxScanDocs, name)
		}
		return tbl.cloneWithAlias(alias, name), nil
	}

	if schemaColNames := collectionDeclaredColumnNames(meta); len(schemaColNames) > 0 {
		hasID := false
		hasDoc := false
		for _, cn := range schemaColNames {
			if cn == "_id" {
				hasID = true
			} else if cn == "_doc" {
				hasDoc = true
			}
		}
		cols := make([]string, 0, len(schemaColNames)+2)
		if !hasID {
			cols = append(cols, "_id")
		}
		cols = append(cols, schemaColNames...)
		docColIdx := -1
		if !hasDoc {
			docColIdx = len(cols)
			cols = append(cols, "_doc")
		}
		bsonDocColIdx := -1
		if budget.wantsRawBSON() && docFmt == collections.DocumentFormatBSON && meta.Options.RowSchema == nil {
			bsonDocColIdx = len(cols)
			cols = append(cols, memTableRawBSONDocCol)
		}

		projPaths := make([]string, 0, len(cols))
		projectorPaths := make([]string, 0, len(cols))
		escapeLiteralNames := meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0
		colToProj := make([]int, len(cols))
		for i, cn := range cols {
			if cn == "_id" || cn == "_doc" || i == bsonDocColIdx {
				colToProj[i] = -1
				continue
			}
			colToProj[i] = len(projPaths)
			projPaths = append(projPaths, cn)
			projectorPaths = append(projectorPaths, escapeRowFieldProjectorPathForMeta(meta, cn))
		}

		var proj *collections.RowFieldProjector
		if len(projectorPaths) > 0 && col != nil {
			var err error
			proj, err = col.NewRowFieldProjector(projectorPaths, collections.RowFieldProjectorOptions{})
			if err != nil {
				return nil, err
			}
			defer func() { _ = proj.Close() }()
		}
		scalars := make([]collections.ProjectedScalar, len(projPaths))
		tuple := make([]query.Value, len(projPaths))

		tbl := newMemTable(cols)
		tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
		hideSyntheticID := !hasID && meta.Options.RowSchema == nil && escapeLiteralNames
		if docColIdx >= 0 || bsonDocColIdx >= 0 || hideSyntheticID {
			tbl.hidden = make([]bool, len(cols))
			if docColIdx >= 0 {
				tbl.hidden[docColIdx] = true
				tbl.markSyntheticDocSlot(docColIdx)
			}
			if bsonDocColIdx >= 0 {
				tbl.hidden[bsonDocColIdx] = true
				tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
			}
			if hideSyntheticID {
				tbl.hidden[0] = true
			}
		}
		markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
		applyCollectionMemTableTypes(tbl, meta)

		var scanned int64
		truncated, err := tx.Scan(name, scanLimit, func(rec collections.DocumentRecord) (bool, error) {
			scanned++
			if scanned&255 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			rawJSON, docVal, isStaged, mErr := materializeDocVal(rec.ID, rec.Document, omitDoc && !hasDoc)
			if mErr != nil {
				return false, mErr
			}
			if len(projPaths) > 0 {
				if isStaged {
					if err := extractJSONFieldsForTx(rawJSON, projectorPaths, meta.Options.RowSchema, tuple); err != nil {
						return false, err
					}
				} else if proj != nil {
					if _, err := proj.Extract(rec.Document, scalars); err != nil {
						return false, err
					}
					if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, projectorPaths, scalars, tuple); err != nil {
						return false, err
					}
					if meta.Options.RowSchema != nil {
						for pi, path := range projPaths {
							tuple[pi] = coerceRowSchemaQueryValue(meta.Options.RowSchema, path, tuple[pi])
						}
					}
				} else {
					if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, projectorPaths, meta.Options.RowSchema, tuple); err != nil {
						return false, err
					}
				}
			}
			row := make([]query.Value, len(cols))
			for i, cn := range cols {
				if cn == "_id" {
					row[i] = query.StringValue(string(rec.ID))
				} else if cn == "_doc" {
					row[i] = docVal
				} else if i == bsonDocColIdx {
					if len(rec.Document) > 0 {
						row[i] = rawBSONDocBytesValue(rec.Document)
					} else {
						row[i] = query.NullValue()
					}
				} else {
					v := tuple[colToProj[i]]
					if v.Kind == query.KindMissing {
						row[i] = query.NullValue()
					} else {
						row[i] = query.CloneValueOwned(v)
					}
				}
			}
			if err := budget.addValues(row); err != nil {
				return false, err
			}
			tbl.rows = append(tbl.rows, row)
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if truncated {
			return nil, fmt.Errorf("%w: scan exceeded limit of %d documents", query.ErrScanLimitExceeded, scanLimit)
		}
		return tbl.cloneWithAlias(alias, name), nil
	}

	// Schemaless collection: scan tx RYOW snapshot and materialize top-level fields.
	colSet := make(map[string]int)
	cols := []string{"_id"}
	colSet["_id"] = 0
	var docFields []map[string]query.Value
	var docIDs []string
	var docPayloads []query.Value
	var docBSONObjs []query.Value
	wantRawBSON := budget.wantsRawBSON() && docFmt == collections.DocumentFormatBSON
	if wantRawBSON {
		docBSONObjs = make([]query.Value, 0)
	}

	decodeJSONFields := func(raw []byte) map[string]query.Value {
		if len(raw) == 0 {
			return nil
		}
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.UseNumber()
		root, dErr := decodeOrderedJSONValue(dec)
		if dErr != nil || root.Kind != query.KindObject {
			return nil
		}
		fields := make(map[string]query.Value, len(root.Elems)/2)
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[root.Elems[i].AsString()] = root.Elems[i+1]
		}
		return fields
	}

	var scanned int64
	truncated, err := tx.Scan(name, scanLimit, func(rec collections.DocumentRecord) (bool, error) {
		scanned++
		if scanned&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		raw, docVal, _, mErr := materializeDocVal(rec.ID, rec.Document, false)
		if mErr != nil {
			return false, mErr
		}
		var fields map[string]query.Value
		switch docFmt {
		case collections.DocumentFormatBSON:
			var doc bson.D
			if len(raw) > 0 && bson.Unmarshal(raw, &doc) == nil && len(doc) > 0 {
				fields = make(map[string]query.Value, len(doc))
				for _, elem := range doc {
					if qv, qErr := bsonAnyToQueryValue(elem.Value); qErr == nil {
						fields[elem.Key] = qv
					} else {
						fields[elem.Key] = query.ValueFromAny(elem.Value)
					}
				}
			}
		default:
			fields = decodeJSONFields(raw)
		}
		docBytes := int64(56) + int64(len(rec.ID)) + estimateValueBytes(docVal)
		if wantRawBSON {
			docBytes += int64(len(raw)) + 24
		}
		for k, v := range fields {
			docBytes += 48 + int64(len(k)) + estimateValueBytes(v)
			if _, exists := colSet[k]; !exists {
				colSet[k] = len(cols)
				cols = append(cols, k)
			}
		}
		if err := budget.addBytes(docBytes); err != nil {
			return false, err
		}
		if wantRawBSON {
			if len(raw) > 0 {
				docBSONObjs = append(docBSONObjs, rawBSONDocBytesValue(raw))
			} else {
				docBSONObjs = append(docBSONObjs, query.NullValue())
			}
		}
		docIDs = append(docIDs, string(rec.ID))
		docFields = append(docFields, fields)
		docPayloads = append(docPayloads, docVal)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated {
		return nil, fmt.Errorf("%w: scan exceeded limit of %d documents", query.ErrScanLimitExceeded, scanLimit)
	}
	if len(cols) > 1 {
		sort.Strings(cols[1:])
	}

	docColIdx := len(cols)
	if _, hasDoc := colSet["_doc"]; !hasDoc {
		cols = append(cols, "_doc")
	} else {
		// Preserve the stored "_doc" field as a visible column and carry the
		// full raw document payload in a separate hidden synthetic slot.
		cols = append(cols, memTableRawDocCol)
	}
	bsonDocColIdx := -1
	if wantRawBSON {
		bsonDocColIdx = len(cols)
		cols = append(cols, memTableRawBSONDocCol)
	}
	tbl := newMemTable(cols)
	tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
	tbl.hidden = make([]bool, len(cols))
	tbl.hidden[docColIdx] = true
	tbl.markSyntheticDocSlot(docColIdx)
	if bsonDocColIdx >= 0 {
		tbl.hidden[bsonDocColIdx] = true
		tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
	}
	tbl.rows = make([][]query.Value, len(docFields))
	rowOverhead := int64(24) + int64(len(cols))*int64(unsafe.Sizeof(query.Value{}))
	for i, fields := range docFields {
		if err := budget.addBytes(rowOverhead); err != nil {
			return nil, err
		}
		row := make([]query.Value, len(cols))
		row[0] = query.StringValue(docIDs[i])
		for cIdx := 1; cIdx < len(cols); cIdx++ {
			if cIdx == docColIdx {
				row[cIdx] = docPayloads[i]
			} else if cIdx == bsonDocColIdx {
				row[cIdx] = docBSONObjs[i]
			} else if val, ok := fields[cols[cIdx]]; ok {
				row[cIdx] = val
			} else {
				row[cIdx] = query.NullValue()
			}
		}
		tbl.rows[i] = row
	}
	return tbl.cloneWithAlias(alias, name), nil
}

// canElideExactPKFilter reports whether executeSelectInTx can safely omit
// compiling and evaluating plan.Filter because the non-grouped single-PK or
// PK-IN point-lookup fast path already satisfies sel.Where with exact schema
// equivalence and zero residual or injected predicates. Fails closed on any
// grouped, joined, unnested, ranked, RLS-enabled, or non-exact predicate shape.
func canElideExactPKFilter(
	sel *SelectStmt,
	plan query.QueryPlan,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	schema *collections.RowSchema,
	hasPointID bool,
	hasPointIDs bool,
) bool {
	pkCol, hasPK := rowSchemaPrimaryKeyColumn(schema)
	return canElideExactPKFilterForPK(sel, plan, col, mgr, pkCol, hasPK, hasPointID, hasPointIDs)
}

func canElideExactPKFilterForMeta(
	sel *SelectStmt,
	plan query.QueryPlan,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	meta collections.CollectionMeta,
	hasPointID bool,
	hasPointIDs bool,
) bool {
	pkCol, hasPK := orderedPrimaryKeyColumn(meta)
	return canElideExactPKFilterForPK(sel, plan, col, mgr, pkCol, hasPK, hasPointID, hasPointIDs)
}

func canElideExactPKFilterForPK(
	sel *SelectStmt,
	plan query.QueryPlan,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	pkCol collections.RowColumnDef,
	hasPK bool,
	hasPointID bool,
	hasPointIDs bool,
) bool {
	if !hasPointID && !hasPointIDs {
		return false
	}
	if plan.GroupBy != nil || sel.Join != nil || sel.Unnest != nil || plan.Lookup != nil || plan.Unnest != nil {
		return false
	}
	if plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		return false
	}
	if (col != nil && col.RLSPolicy().Enabled) || (col == nil && mgr != nil && mgr.CollectionRLSPolicy(sel.From.Name).Enabled) {
		return false
	}
	if sel.Where == nil || plan.Filter == nil {
		return false
	}
	matchesExactField := func(field *query.Expr) bool {
		if field == nil || field.Kind != query.ExprFieldRef {
			return false
		}
		if field.Path == "_id" {
			return true
		}
		// Fail closed for RowColFloat64 PKs: encodePKQueryValueForSeek's
		// int64(float64(v)) round-trip check saturates +2^63 to math.MaxInt64
		// (and 2^64 to math.MaxUint64) on ARM64, so compiledFilter must still
		// verify exact cross-numeric equality.
		return hasPK && pkCol.Type != collections.RowColFloat64 && field.Path == pkCol.Name
	}
	if hasPointID {
		if plan.Filter.Kind != query.ExprBinary || plan.Filter.BinOp != query.OpEq || plan.Filter.MatchArrayElem || plan.Filter.MongoTypeBracket {
			return false
		}
		if matchesExactField(plan.Filter.Left) {
			return plan.Filter.Right != nil && (plan.Filter.Right.Kind == query.ExprLiteral || plan.Filter.Right.Kind == query.ExprParamRef)
		}
		if matchesExactField(plan.Filter.Right) {
			return plan.Filter.Left != nil && (plan.Filter.Left.Kind == query.ExprLiteral || plan.Filter.Left.Kind == query.ExprParamRef)
		}
		return false
	}
	if plan.Filter.Kind != query.ExprInList || plan.Filter.Negated || plan.Filter.MatchArrayElem || len(plan.Filter.List) == 0 {
		return false
	}
	return matchesExactField(plan.Filter.Child)
}

// cloneTxSelectValueOwned avoids deep-cloning strictly value-typed scalars
// while preserving query.CloneValueOwned for every pointer/slice-backed kind
// (strings, bytes, JSON, arrays, objects, etc.) so arena.Reset() never aliases
// returned row payloads.
const (
	txSelectValChunkStartRows = 16
	txSelectValChunkMaxRows   = 256
	txSelectValChunkMaxElems  = 4096 // cap total []query.Value elements per chunk (~128 KiB) for wide schemas
	txSelectIDChunkBytes      = 4096 // 4 KiB bounded chunk for owned ID bytes
	txSelectIDDirectMinBytes  = 2048 // IDs > 2 KiB get an exact single copy
)

const (
	txPointSelectMaxPooledCols  = 8
	txPointSelectMaxPooledIDLen = 64
)

const (
	pooledStmtRowLockKeyInlineCap = 64
	pooledStmtRowLockKeyMaxCap    = 4096
)

type pooledStmtRowLockTracker struct {
	tracker     stmtRowLockTracker
	commitLocks bool
	keyInline   [pooledStmtRowLockKeyInlineCap]byte
	keyBuf      []byte
}

var stmtRowLockTrackerPool = sync.Pool{
	New: func() any {
		return &pooledStmtRowLockTracker{}
	},
}

func acquirePooledStmtRowLockTracker(tx *collections.Transaction, table string) *pooledStmtRowLockTracker {
	p := stmtRowLockTrackerPool.Get().(*pooledStmtRowLockTracker)
	p.commitLocks = false
	p.tracker.init(tx, table)
	return p
}

func releasePooledStmtRowLockTracker(p *pooledStmtRowLockTracker) {
	if p == nil {
		return
	}
	if !p.commitLocks {
		p.tracker.restoreAll()
	}
	p.tracker.release()
	var keepKeyBuf []byte
	if cap(p.keyBuf) > pooledStmtRowLockKeyInlineCap && cap(p.keyBuf) <= pooledStmtRowLockKeyMaxCap {
		keepKeyBuf = p.keyBuf[:0]
	}
	*p = pooledStmtRowLockTracker{}
	p.keyBuf = keepKeyBuf
	stmtRowLockTrackerPool.Put(p)
}

func (p *pooledStmtRowLockTracker) copyKey(id []byte) []byte {
	n := len(id)
	if n == 0 {
		return nil
	}
	if n > pooledStmtRowLockKeyMaxCap {
		cp := make([]byte, n)
		copy(cp, id)
		return cp
	}
	if p.keyBuf == nil {
		p.keyBuf = p.keyInline[:0]
	}
	if cap(p.keyBuf)-len(p.keyBuf) < n {
		chunkCap := cap(p.keyBuf) * 2
		if chunkCap < 256 {
			chunkCap = 256
		}
		if chunkCap > pooledStmtRowLockKeyMaxCap {
			chunkCap = pooledStmtRowLockKeyMaxCap
		}
		if chunkCap < n {
			chunkCap = n
		}
		p.keyBuf = make([]byte, 0, chunkCap)
	}
	start := len(p.keyBuf)
	p.keyBuf = append(p.keyBuf, id...)
	return p.keyBuf[start : start+n : start+n]
}

func (p *pooledStmtRowLockTracker) recordKeyCopy(id []byte, prevMode collections.RowLockMode, hadLock bool) {
	if p.tracker.indexOf(id) >= 0 {
		return
	}
	p.tracker.record(p.copyKey(id), prevMode, hadLock)
}

func (p *pooledStmtRowLockTracker) raw() *stmtRowLockTracker {
	if p == nil {
		return nil
	}
	return &p.tracker
}

func (p *pooledStmtRowLockTracker) commit() {
	if p != nil {
		p.commitLocks = true
	}
}

type txPointSelectResult struct {
	cs        CompiledSelect
	res       query.QueryResult
	row       [1]query.Row
	vals      [txPointSelectMaxPooledCols]query.Value
	idBuf     [txPointSelectMaxPooledIDLen]byte
	released  atomic.Bool
	releaseFn func()
}

var txPointSelectResultPool sync.Pool

func getTxPointSelectResult() *txPointSelectResult {
	if v := txPointSelectResultPool.Get(); v != nil {
		r := v.(*txPointSelectResult)
		r.released.Store(false)
		return r
	}
	r := &txPointSelectResult{}
	r.releaseFn = r.release
	return r
}

func (r *txPointSelectResult) release() {
	if r.released.Swap(true) {
		return
	}
	r.cs = CompiledSelect{}
	r.res = query.QueryResult{}
	r.row[0] = query.Row{}
	clear(r.vals[:])
	txPointSelectResultPool.Put(r)
}

const (
	txSelectOutRowsPoolMaxCap     = 4096
	txSelectIDsPoolMaxCap         = 4096
	txSelectRawDocArenaPoolMaxCap = 256 << 10 // 256 KiB
)

var txSelectIDChunkPool = sync.Pool{
	New: func() any {
		return new([txSelectIDChunkBytes]byte)
	},
}

func getPooledTxSelectIDChunk() *[txSelectIDChunkBytes]byte {
	return txSelectIDChunkPool.Get().(*[txSelectIDChunkBytes]byte)
}

func putPooledTxSelectIDChunk(h *[txSelectIDChunkBytes]byte) {
	if h == nil {
		return
	}
	txSelectIDChunkPool.Put(h)
}

var txSelectOutRowsPool = sync.Pool{
	New: func() any {
		s := make([]query.Row, 0, 64)
		return &s
	},
}

func putPooledTxSelectOutRows(sp *[]query.Row) {
	if sp == nil {
		return
	}
	s := *sp
	if cap(s) == 0 || cap(s) > txSelectOutRowsPoolMaxCap {
		*sp = nil
		return
	}
	clear(s[:cap(s)])
	*sp = s[:0]
	txSelectOutRowsPool.Put(sp)
}

var txSelectIDsPool = sync.Pool{
	New: func() any {
		s := make([][]byte, 0, 64)
		return &s
	},
}

func acquireTxSelectIDs(n int) (*[][]byte, [][]byte) {
	if n > txSelectIDsPoolMaxCap {
		return nil, make([][]byte, n)
	}
	sp := txSelectIDsPool.Get().(*[][]byte)
	s := *sp
	if cap(s) < n {
		s = make([][]byte, n)
		*sp = s[:0]
	} else {
		s = s[:n]
	}
	return sp, s
}

func releaseTxSelectIDs(sp *[][]byte, s [][]byte) {
	if sp == nil {
		clear(s)
		return
	}
	clear(s[:cap(s)])
	if old := *sp; cap(old) > 0 && cap(old) <= txSelectIDsPoolMaxCap {
		clear(old[:cap(old)])
	}
	if cap(s) <= txSelectIDsPoolMaxCap {
		*sp = s[:0]
		txSelectIDsPool.Put(sp)
		return
	}
	*sp = nil
}

var txSelectRawDocArenaPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

func putTxSelectRawDocArena(bp *[]byte) {
	if bp == nil {
		return
	}
	b := *bp
	if cap(b) == 0 || cap(b) > txSelectRawDocArenaPoolMaxCap {
		*bp = nil
		return
	}
	*bp = b[:0]
	txSelectRawDocArenaPool.Put(bp)
}

type txSelectValueChunker struct {
	cols           int
	exactOnly      bool
	usePool        bool
	emitted        int
	chunkRows      int
	buf            []query.Value
	off            int
	slackBytes     int64  // unconsumed chunk bytes + permanent rounded pool-class slack owned by this chunker
	sharedSlack    *int64 // optional shared slack accumulator across valChunker + orderChunker
	inline         [4]*pooledValuesSlab
	handles        []*pooledValuesSlab
	idChunkInline  [4]*[txSelectIDChunkBytes]byte
	idChunkHandles []*[txSelectIDChunkBytes]byte
	outRowsHandle  *[]query.Row
	pointReleaseFn func()
}

func (c *txSelectValueChunker) addSlack(delta int64) {
	if delta == 0 {
		return
	}
	c.slackBytes += delta
	if c.slackBytes < 0 {
		c.slackBytes = 0
	}
	if c.sharedSlack != nil {
		*c.sharedSlack += delta
		if *c.sharedSlack < 0 {
			*c.sharedSlack = 0
		}
	}
}

func (c *txSelectValueChunker) clearSlack() {
	if c == nil {
		return
	}
	if c.sharedSlack != nil && c.slackBytes > 0 {
		*c.sharedSlack -= c.slackBytes
		if *c.sharedSlack < 0 {
			*c.sharedSlack = 0
		}
	}
	c.slackBytes = 0
}

func (c *txSelectValueChunker) activeSlack() int64 {
	if c == nil {
		return 0
	}
	if c.sharedSlack != nil {
		return *c.sharedSlack
	}
	return c.slackBytes
}

func (c *txSelectValueChunker) remainingBudget(maxMem, memUsed int64) int64 {
	rem := maxMem - memUsed
	if rem <= 0 {
		return 0
	}
	slack := c.activeSlack()
	if slack >= rem {
		return 0
	}
	return rem - slack
}

func (c *txSelectValueChunker) addHandle(h *pooledValuesSlab) {
	if h == nil {
		return
	}
	if c.handles == nil {
		c.handles = c.inline[:0]
	}
	c.handles = append(c.handles, h)
}

func (c *txSelectValueChunker) addIDChunk(h *[txSelectIDChunkBytes]byte) {
	if h == nil {
		return
	}
	if c.idChunkHandles == nil {
		c.idChunkHandles = c.idChunkInline[:0]
	}
	c.idChunkHandles = append(c.idChunkHandles, h)
}

func (c *txSelectValueChunker) allocOutRows(n int) []query.Row {
	if n <= 0 {
		return make([]query.Row, 0)
	}
	if c == nil || !c.usePool || n > txSelectOutRowsPoolMaxCap {
		return make([]query.Row, n)
	}
	sp := txSelectOutRowsPool.Get().(*[]query.Row)
	s := *sp
	if cap(s) < n {
		s = make([]query.Row, n)
		*sp = s[:0]
	} else {
		s = s[:n]
	}
	if c.outRowsHandle != nil {
		putPooledTxSelectOutRows(c.outRowsHandle)
	}
	c.outRowsHandle = sp
	return s
}

func (c *txSelectValueChunker) allocOutRowsCap(minCap int) []query.Row {
	if minCap <= 0 {
		return make([]query.Row, 0)
	}
	if c == nil || !c.usePool || minCap > txSelectOutRowsPoolMaxCap {
		return make([]query.Row, 0, minCap)
	}
	sp := txSelectOutRowsPool.Get().(*[]query.Row)
	s := *sp
	if cap(s) < minCap {
		s = make([]query.Row, 0, minCap)
		*sp = s
	} else {
		s = s[:0]
	}
	if c.outRowsHandle != nil {
		putPooledTxSelectOutRows(c.outRowsHandle)
	}
	c.outRowsHandle = sp
	return s
}

func (c *txSelectValueChunker) hasPooledHandles() bool {
	return c != nil && (len(c.handles) > 0 || len(c.idChunkHandles) > 0 || c.outRowsHandle != nil)
}

// release clears and returns all pooled []query.Value slabs, ID byte chunks,
// and []query.Row buffers borrowed by this chunker. It is safe and idempotent
// to call multiple times.
func (c *txSelectValueChunker) release() {
	if c == nil {
		return
	}
	c.clearSlack()
	for i, h := range c.handles {
		putPooledValuesSlab(h)
		c.handles[i] = nil
	}
	c.handles = nil
	c.inline = [4]*pooledValuesSlab{}
	for i, h := range c.idChunkHandles {
		putPooledTxSelectIDChunk(h)
		c.idChunkHandles[i] = nil
	}
	c.idChunkHandles = nil
	c.idChunkInline = [4]*[txSelectIDChunkBytes]byte{}
	if c.outRowsHandle != nil {
		putPooledTxSelectOutRows(c.outRowsHandle)
		c.outRowsHandle = nil
	}
	c.buf = nil
	c.off = 0
	if c.pointReleaseFn != nil {
		fn := c.pointReleaseFn
		c.pointReleaseFn = nil
		fn()
	}
}

// detachRelease transfers ownership of all borrowed pooled slabs, ID byte
// chunks, and []query.Row buffers into an idempotent cleanup closure (intended
// for Wave 7B #1386 queryRows.Close()). Returns nil when no pooled resources
// were borrowed.
func (c *txSelectValueChunker) detachRelease() func() {
	if c == nil {
		return nil
	}
	c.clearSlack()
	if len(c.handles) == 0 && len(c.idChunkHandles) == 0 && c.outRowsHandle == nil {
		c.buf = nil
		c.off = 0
		if c.pointReleaseFn != nil {
			fn := c.pointReleaseFn
			c.pointReleaseFn = nil
			return fn
		}
		return nil
	}
	var owned []*pooledValuesSlab
	if len(c.handles) > 0 {
		owned = make([]*pooledValuesSlab, len(c.handles))
		copy(owned, c.handles)
		c.handles = nil
		c.inline = [4]*pooledValuesSlab{}
	}
	var ownedIDChunks []*[txSelectIDChunkBytes]byte
	if len(c.idChunkHandles) > 0 {
		ownedIDChunks = make([]*[txSelectIDChunkBytes]byte, len(c.idChunkHandles))
		copy(ownedIDChunks, c.idChunkHandles)
		c.idChunkHandles = nil
		c.idChunkInline = [4]*[txSelectIDChunkBytes]byte{}
	}
	outRows := c.outRowsHandle
	c.outRowsHandle = nil
	c.buf = nil
	c.off = 0
	pointRelease := c.pointReleaseFn
	c.pointReleaseFn = nil
	return func() {
		for i, h := range owned {
			if h != nil {
				putPooledValuesSlab(h)
				owned[i] = nil
			}
		}
		owned = nil
		for i, h := range ownedIDChunks {
			if h != nil {
				putPooledTxSelectIDChunk(h)
				ownedIDChunks[i] = nil
			}
		}
		ownedIDChunks = nil
		if outRows != nil {
			putPooledTxSelectOutRows(outRows)
			outRows = nil
		}
		if pointRelease != nil {
			pointRelease()
			pointRelease = nil
		}
	}
}

func (c *txSelectValueChunker) alloc(maxMem, memUsed int64) []query.Value {
	n := c.cols
	if n == 0 {
		return make([]query.Value, 0)
	}
	if c.exactOnly || c.emitted == 0 {
		c.emitted++
		return make([]query.Value, n)
	}
	c.emitted++
	valBytes := int64(unsafe.Sizeof(query.Value{}))
	if len(c.buf)-c.off < n {
		rows := c.chunkRows
		if rows == 0 {
			rows = txSelectValChunkStartRows
		} else {
			rows *= 4
			if rows > txSelectValChunkMaxRows {
				rows = txSelectValChunkMaxRows
			}
		}
		if maxRowsByElems := txSelectValChunkMaxElems / n; maxRowsByElems < rows {
			rows = maxRowsByElems
		}
		if maxMem > 0 {
			rem := c.remainingBudget(maxMem, memUsed)
			rowBacking := int64(n) * valBytes
			if rem <= 0 || rowBacking <= 0 {
				rows = 1
			} else {
				budgetRows := int(rem / rowBacking)
				if budgetRows < rows {
					rows = budgetRows
				}
			}
		}
		if rows <= 1 {
			return make([]query.Value, n)
		}
		c.chunkRows = rows
		need := rows * n
		var allocElems int
		if c.usePool {
			_, classCap, ok := valuesSlabPoolClass(need)
			if ok && (maxMem <= 0 || int64(classCap)*valBytes <= c.remainingBudget(maxMem, memUsed)) {
				buf, h := getPooledValuesSlab(need)
				c.buf = buf
				c.addHandle(h)
				if h != nil {
					allocElems = cap(h.buf)
				} else {
					allocElems = len(buf)
				}
			} else {
				c.buf = make([]query.Value, need)
				allocElems = need
			}
		} else {
			c.buf = make([]query.Value, need)
			allocElems = need
		}
		c.off = 0
		c.addSlack(int64(allocElems) * valBytes)
	}
	s := c.off
	e := s + n
	c.off = e
	c.addSlack(-int64(n) * valBytes)
	return c.buf[s:e:e]
}

type txSelectByteChunker struct {
	exactOnly  bool
	emitted    int
	buf        []byte
	off        int
	valChunker *txSelectValueChunker
}

func (c *txSelectByteChunker) copyID(id []byte, maxMem, memUsed int64) []byte {
	if len(id) == 0 {
		return nil
	}
	if c.exactOnly || c.emitted == 0 || len(id) > txSelectIDDirectMinBytes {
		c.emitted++
		out := make([]byte, len(id))
		copy(out, id)
		return out
	}
	c.emitted++
	if len(c.buf)-c.off < len(id) {
		chunkCap := txSelectIDChunkBytes
		if maxMem > 0 {
			rem := maxMem - memUsed
			if rem < int64(len(id)*2) {
				out := make([]byte, len(id))
				copy(out, id)
				return out
			}
			if rem < int64(chunkCap) {
				chunkCap = int(rem)
			}
		}
		if chunkCap < len(id) {
			out := make([]byte, len(id))
			copy(out, id)
			return out
		}
		if chunkCap == txSelectIDChunkBytes && c.valChunker != nil && c.valChunker.usePool {
			h := getPooledTxSelectIDChunk()
			c.valChunker.addIDChunk(h)
			c.buf = h[:]
		} else {
			c.buf = make([]byte, chunkCap)
		}
		c.off = 0
	}
	s := c.off
	e := s + len(id)
	c.off = e
	copy(c.buf[s:e], id)
	return c.buf[s:e:e]
}

func cloneTxSelectValueOwned(v query.Value) query.Value {
	switch v.Kind {
	case query.KindNull, query.KindBool, query.KindInt64, query.KindUint64, query.KindFloat64:
		return v
	default:
		return query.CloneValueOwned(v)
	}
}

func executeSelectInTx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
) (*CompiledSelect, *query.QueryResult, error) {
	cs, res, _, err := executeSelectInTxWithPool(ctx, col, mgr, tx, stagedTemplateJSON, sel, params, opts, false)
	return cs, res, err
}

// executeSelectInTxWithPool executes a transactional SELECT and, when
// poolValues is true, borrows multi-row query.Value backing slabs from
// valuesSlabPools. Callers passing poolValues=true MUST call the returned
// releaseValues closure (when non-nil) once all returned QueryResult rows are
// closed (e.g. from queryRows.Close()). On error or empty results, borrowed
// slabs are released automatically and releaseValues is nil.
func executeSelectInTxWithPool(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	poolValues bool,
) (*CompiledSelect, *query.QueryResult, func(), error) {
	return executeSelectInTxWithPoolEx(ctx, col, mgr, tx, stagedTemplateJSON, sel, params, opts, poolValues, false)
}

// executeSelectInTxWithPoolEx is like executeSelectInTxWithPool, and when
// readOnlyOutCols is also true (strictly for verified read-only callers like
// DirectSession that never mutate Columns() in place), returns immutable cached
// shape.outCols directly without cloning (so saved column slices remain valid
// even after Close() and pool reuse).
func executeSelectInTxWithPoolEx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	poolValues bool,
	readOnlyOutCols bool,
) (*CompiledSelect, *query.QueryResult, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	txMeta, err := tx.MetaView(sel.From.Name)
	if err != nil {
		return nil, nil, nil, err
	}
	if cs, res, releaseFn, handled, derr := tryExecuteDirectPKPointSelectInTx(ctx, col, mgr, tx, txMeta, stagedTemplateJSON, sel, params, opts, poolValues, readOnlyOutCols); handled {
		if derr != nil || res == nil || len(res.Rows) == 0 {
			if releaseFn != nil {
				releaseFn()
			}
			return cs, res, nil, derr
		}
		return cs, res, releaseFn, nil
	}
	valChunker := txSelectValueChunker{usePool: poolValues}
	cs, res, err := executeSelectInTxCoreWithMeta(ctx, col, mgr, tx, txMeta, stagedTemplateJSON, sel, params, opts, &valChunker)
	if err != nil || res == nil || len(res.Rows) == 0 {
		valChunker.release()
		return cs, res, nil, err
	}
	return cs, res, valChunker.detachRelease(), nil
}

var txSelectCompilerPool = sync.Pool{
	New: func() any {
		return &selectCompiler{}
	},
}

func releaseTxSelectCompiler(sc *selectCompiler) {
	if sc == nil {
		return
	}
	*sc = selectCompiler{}
	txSelectCompilerPool.Put(sc)
}

func isDirectPKPointScalarCol(schema *collections.RowSchema, colName string) bool {
	sc, ok := rowSchemaColumnByName(schema, colName)
	if !ok {
		return false
	}
	if sc.ArrayElementType != "" || sc.GeneratedExpr != "" {
		return false
	}
	if strings.EqualFold(sc.DeclaredType, "JSON") || strings.EqualFold(sc.DeclaredType, "JSONB") {
		return false
	}
	switch sc.Type {
	case collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64,
		collections.RowColBool, collections.RowColString, collections.RowColBytes:
		return true
	default:
		return false
	}
}

func evalDirectPKIntClause(expr Expr, params []ParamValue) (int64, bool) {
	isParam, paramIdx, lit, ok := extractLitOrParamExpr(expr)
	if !ok {
		return 0, false
	}
	if isParam {
		if paramIdx < 0 || paramIdx >= len(params) || params[paramIdx].IsVec {
			return 0, false
		}
		lit = params[paramIdx].Val
	}
	if lit.Kind != query.KindInt64 || lit.I64 < 0 {
		return 0, false
	}
	return lit.I64, true
}

func releaseDirectPKPointSelectOnErr(
	pr *txPointSelectResult,
	refreshed bool,
	tx *collections.Transaction,
	table string,
	pointID []byte,
	prevMode collections.RowLockMode,
	hadLock bool,
) {
	if pr != nil {
		pr.releaseFn()
	}
	if refreshed {
		tx.RestoreRowLock(table, pointID, prevMode, hadLock)
	}
}

func exprHasCastExpr(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *CastExpr:
		return true
	case *FuncExpr:
		for _, a := range n.Args {
			if exprHasCastExpr(a) {
				return true
			}
		}
		return false
	case *BinaryExpr:
		return exprHasCastExpr(n.Left) || exprHasCastExpr(n.Right)
	case *UnaryExpr:
		return exprHasCastExpr(n.Child)
	case *BetweenExpr:
		return exprHasCastExpr(n.Child) || exprHasCastExpr(n.Low) || exprHasCastExpr(n.High)
	case *InExpr:
		if exprHasCastExpr(n.Child) {
			return true
		}
		for _, a := range n.List {
			if exprHasCastExpr(a) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprHasCastExpr(n.Child) || exprHasCastExpr(n.Pattern)
	case *JSONPathExpr:
		return exprHasCastExpr(n.Target)
	case *ArrayExpr:
		for _, a := range n.Elements {
			if exprHasCastExpr(a) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasCastExpr(n.Target) || exprHasCastExpr(n.Index)
	case *CaseExpr:
		if exprHasCastExpr(n.Operand) || exprHasCastExpr(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasCastExpr(w.Cond) || exprHasCastExpr(w.Result) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func selectHasAnyCastExpr(sel *SelectStmt) bool {
	if sel == nil {
		return false
	}
	for _, it := range sel.Select {
		if exprHasCastExpr(it.Expr) {
			return true
		}
	}
	if exprHasCastExpr(sel.Where) || exprHasCastExpr(sel.Having) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprHasCastExpr(g) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprHasCastExpr(o.Expr) {
			return true
		}
	}
	return false
}

func selectHasSessionDomainCastCtx(ctx context.Context, sel *SelectStmt) bool {
	if !selectHasAnyCastExpr(sel) {
		return false
	}
	return selectHasSessionDomainCast(SessionParamLookupFromContext(ctx), sel)
}

func exprMayUseSessionLookup(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr, *LiteralExpr, *ParamExpr:
		return false
	case *BinaryExpr:
		return exprMayUseSessionLookup(n.Left) || exprMayUseSessionLookup(n.Right)
	case *UnaryExpr:
		return exprMayUseSessionLookup(n.Child)
	case *BetweenExpr:
		return exprMayUseSessionLookup(n.Child) || exprMayUseSessionLookup(n.Low) || exprMayUseSessionLookup(n.High)
	case *InExpr:
		if exprMayUseSessionLookup(n.Child) {
			return true
		}
		for _, a := range n.List {
			if exprMayUseSessionLookup(a) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprMayUseSessionLookup(n.Child) || exprMayUseSessionLookup(n.Pattern)
	case *JSONPathExpr:
		return exprMayUseSessionLookup(n.Target)
	case *ArrayExpr:
		for _, a := range n.Elements {
			if exprMayUseSessionLookup(a) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprMayUseSessionLookup(n.Target) || exprMayUseSessionLookup(n.Index)
	case *CaseExpr:
		if exprMayUseSessionLookup(n.Operand) || exprMayUseSessionLookup(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprMayUseSessionLookup(w.Cond) || exprMayUseSessionLookup(w.Result) {
				return true
			}
		}
		return false
	default:
		// Conservatively treat CastExpr, FuncExpr, subqueries, windows, and
		// any future AST node as potentially needing sessionLookup.
		return true
	}
}

func selectMayUseSessionLookup(sel *SelectStmt) bool {
	if sel == nil {
		return false
	}
	for _, it := range sel.Select {
		if exprMayUseSessionLookup(it.Expr) {
			return true
		}
	}
	if exprMayUseSessionLookup(sel.Where) || exprMayUseSessionLookup(sel.Having) ||
		exprMayUseSessionLookup(sel.Limit) || exprMayUseSessionLookup(sel.Offset) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprMayUseSessionLookup(g) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprMayUseSessionLookup(o.Expr) {
			return true
		}
	}
	return false
}

type selectStagedRow struct {
	row       query.Row
	orderVals []query.Value
	rawStart  int
	rawEnd    int
	hasRawDoc bool
}

var testBeforeSelectForUpdateRCLock atomic.Pointer[func()]

const updateReplaceBatchSlicePoolMaxCap = 8192

var updateReplaceBatchSlicePool = sync.Pool{
	New: func() any {
		s := make([][]byte, 0, 64)
		return &s
	},
}

func acquireUpdateReplaceBatchSlice(minCap int) (*[][]byte, [][]byte) {
	if minCap > updateReplaceBatchSlicePoolMaxCap {
		return nil, make([][]byte, 0, minCap)
	}
	sp := updateReplaceBatchSlicePool.Get().(*[][]byte)
	s := *sp
	if cap(s) < minCap {
		s = make([][]byte, 0, minCap)
		*sp = s
	} else {
		s = s[:0]
		*sp = s
	}
	return sp, s
}

func releaseUpdateReplaceBatchSlice(sp *[][]byte, s [][]byte) {
	if sp == nil {
		return
	}
	if cap(s) <= updateReplaceBatchSlicePoolMaxCap {
		clear(s[:cap(s)])
		*sp = s[:0]
		updateReplaceBatchSlicePool.Put(sp)
		return
	}
	if old := *sp; cap(old) > 0 {
		clear(old[:cap(old)])
	}
	*sp = nil
}

const selectStagedRowPoolMaxCap = 4096

var selectStagedRowPool = sync.Pool{
	New: func() any {
		s := make([]selectStagedRow, 0, 16)
		return &s
	},
}

func acquireSelectStagedRows(minCap int) (*[]selectStagedRow, []selectStagedRow) {
	if minCap > selectStagedRowPoolMaxCap {
		return nil, make([]selectStagedRow, 0, minCap)
	}
	sp := selectStagedRowPool.Get().(*[]selectStagedRow)
	s := *sp
	if cap(s) < minCap {
		s = make([]selectStagedRow, 0, minCap)
		*sp = s
	} else {
		s = s[:0]
		*sp = s
	}
	return sp, s
}

func releaseSelectStagedRows(sp *[]selectStagedRow, s []selectStagedRow) {
	clear(s)
	if sp == nil {
		return
	}
	if old := *sp; len(old) > 0 {
		clear(old)
	}
	if cap(s) <= selectStagedRowPoolMaxCap {
		*sp = s[:0]
		selectStagedRowPool.Put(sp)
		return
	}
	*sp = nil
}

type txPointSelectScratch struct {
	doc   []byte
	pkBuf [16]byte
}

var txPointSelectScratchPool = sync.Pool{
	New: func() any {
		return &txPointSelectScratch{
			doc: make([]byte, 0, 512),
		}
	},
}

func acquireTxPointSelectScratch() *txPointSelectScratch {
	return txPointSelectScratchPool.Get().(*txPointSelectScratch)
}

func releaseTxPointSelectScratch(s *txPointSelectScratch) {
	if s == nil {
		return
	}
	if cap(s.doc) > 1<<20 {
		s.doc = make([]byte, 0, 512)
	} else {
		s.doc = s.doc[:0]
	}
	txPointSelectScratchPool.Put(s)
}

func materializeDirectPKOutCols(
	outColsRO []string,
	outColsOwned []string,
	outColsStack *[txPointSelectMaxPooledCols]string,
	outColsSecLen int,
	allowRO bool,
) []string {
	if outColsRO != nil {
		if allowRO {
			return outColsRO
		}
		return slices.Clone(outColsRO)
	}
	if outColsOwned != nil {
		return outColsOwned
	}
	cp := make([]string, outColsSecLen)
	copy(cp, outColsStack[:outColsSecLen])
	return cp
}

const docConstraintsTempRowSchemaCacheSlots = 64

type docConstraintsTempRowSchemaEntry struct {
	dc     collections.DocumentConstraints
	schema *collections.RowSchema
}

var docConstraintsTempRowSchemaCache [docConstraintsTempRowSchemaCacheSlots]atomic.Pointer[docConstraintsTempRowSchemaEntry]

func fnv64aAddByteSQL(h uint64, b byte) uint64 {
	h ^= uint64(b)
	return h * 1099511628211
}

func fnv64aAddStringSQL(h uint64, s string) uint64 {
	h = fnv64aAddByteSQL(h, 0xff)
	for i := 0; i < len(s); i++ {
		h = fnv64aAddByteSQL(h, s[i])
	}
	return fnv64aAddByteSQL(h, 0xfe)
}

func docConstraintsHashSQL(dc *collections.DocumentConstraints) uint64 {
	var h uint64 = 14695981039346656037
	if dc.OrderedPrimaryKeyIDs {
		h = fnv64aAddByteSQL(h, 1)
	} else {
		h = fnv64aAddByteSQL(h, 0)
	}
	for i := range dc.Columns {
		col := &dc.Columns[i]
		h = fnv64aAddStringSQL(h, col.Name)
		h = fnv64aAddStringSQL(h, string(col.Type))
		h = fnv64aAddStringSQL(h, col.DeclaredType)
		var flags byte
		if col.FoldName {
			flags |= 1 << 0
		}
		if col.NotNull {
			flags |= 1 << 1
		}
		if col.PrimaryKey {
			flags |= 1 << 2
		}
		if col.AutoIncrement {
			flags |= 1 << 3
		}
		h = fnv64aAddByteSQL(h, flags)
		if col.DefaultExpr != "" {
			h = fnv64aAddStringSQL(h, col.DefaultExpr)
		}
	}
	return h
}

func docConstraintsTempRowSchemaCached(dc *collections.DocumentConstraints) *collections.RowSchema {
	if dc == nil || !dc.OrderedPrimaryKeyIDs || len(dc.Columns) == 0 {
		return nil
	}
	slot := docConstraintsHashSQL(dc) & (docConstraintsTempRowSchemaCacheSlots - 1)
	if cached := docConstraintsTempRowSchemaCache[slot].Load(); cached != nil && equalDocumentConstraints(&cached.dc, dc) {
		return cached.schema
	}
	cols := make([]collections.RowColumnDef, len(dc.Columns))
	for i := range dc.Columns {
		cols[i] = dc.Columns[i].ToRowColumnDef()
	}
	schema := &collections.RowSchema{
		Columns:              cols,
		OrderedPrimaryKeyIDs: dc.OrderedPrimaryKeyIDs,
	}
	entry := &docConstraintsTempRowSchemaEntry{
		dc:     *cloneDocumentConstraints(dc),
		schema: schema,
	}
	docConstraintsTempRowSchemaCache[slot].Store(entry)
	return schema
}

// tryExecuteDirectPKPointSelectInTx handles simple single-table, single-PK
// (or _id) equality point lookups directly via tx.GetInto + RowSchemaFastProjection
// without running selectCompiler.buildPlan() or query.CompileExpr().
// Fails closed (handled=false, err=nil) for any unsupported/complex query shape.
func tryExecuteDirectPKPointSelectInTx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	txMeta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	poolValues bool,
	readOnlyOutCols bool,
) (*CompiledSelect, *query.QueryResult, func(), bool, error) {
	if sel == nil || sel.Explain || sel.HasExtended || sel.Distinct ||
		len(sel.With) > 0 || len(sel.Values) > 0 ||
		sel.From.Name == "" || sel.From.Subquery != nil || sel.From.TableFunc != nil ||
		sel.Unnest != nil || sel.Join != nil || len(sel.ExtraJoins) > 0 ||
		len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.OrderBy) > 1 ||
		len(sel.Select) == 0 || sel.Where == nil {
		return nil, nil, nil, false, nil
	}
	if col == nil {
		return nil, nil, nil, false, nil
	}
	if tx != nil && !tx.CanDirectProjectCollection(sel.From.Name, col) {
		return nil, nil, nil, false, nil
	}
	schema := txMeta.Options.RowSchema
	if schema == nil {
		schema = docConstraintsTempRowSchemaCached(txMeta.Options.DocumentConstraints)
		if schema == nil {
			return nil, nil, nil, false, nil
		}
	}
	docFmt := docFormatForTx(col, txMeta)
	if docFmt != collections.DocumentFormatTemplateV1 {
		return nil, nil, nil, false, nil
	}
	if col.RLSEnabled() || (mgr != nil && mgr.CollectionRLSPolicy(sel.From.Name).Enabled) {
		return nil, nil, nil, false, nil
	}

	lockMode := collections.RowLockModeNone
	lockNoWait := false
	lockSkipLocked := false
	if sel.Locking != nil && sel.Locking.Mode != RowLockNone {
		if len(sel.Locking.Tables) > 0 {
			for _, tbl := range sel.Locking.Tables {
				if !strings.EqualFold(tbl, sel.From.Name) && (sel.From.Alias == "" || !strings.EqualFold(tbl, sel.From.Alias)) {
					return nil, nil, nil, true, fmt.Errorf("%w: relation %q in FOR UPDATE/SHARE clause not found in FROM clause", ErrSyntax, tbl)
				}
			}
		}
		lockMode = sqlToCollectionsRowLockMode(sel.Locking.Mode)
		lockNoWait = sel.Locking.Wait == RowLockNoWait
		lockSkipLocked = sel.Locking.Wait == RowLockSkipLocked
	}

	var (
		hasLimit  bool
		limitVal  int64
		offsetVal int64
	)
	if sel.Limit != nil {
		v, ok := evalDirectPKIntClause(sel.Limit, params)
		if !ok {
			return nil, nil, nil, false, nil
		}
		hasLimit = true
		limitVal = v
	}
	if sel.Offset != nil {
		v, ok := evalDirectPKIntClause(sel.Offset, params)
		if !ok {
			return nil, nil, nil, false, nil
		}
		offsetVal = v
	}

	// Defer to selectCompiler when a bare ORDER BY identifier matches more than
	// one explicit SELECT alias so ambiguous ORDER BY alias errors are preserved.
	if len(sel.OrderBy) == 1 {
		if obID, ok := sel.OrderBy[0].Expr.(*IdentExpr); ok && len(obID.Parts) == 1 {
			aliasHits := 0
			for _, item := range sel.Select {
				if item.Alias != "" && strings.EqualFold(item.Alias, obID.Parts[0]) {
					aliasHits++
					if aliasHits > 1 {
						return nil, nil, nil, false, nil
					}
				}
			}
		}
	}

	var (
		fastProj       collections.RowSchemaFastProjection
		hasFastProj    bool
		slotStack      [16]int
		pointID        []byte
		outColsRO      []string
		outColsOwned   []string
		outColsStack   [txPointSelectMaxPooledCols]string
		outColsSecLen  int
		nonIDCols      []string
		nonIDColsStack [8]string
		outIsIDStack   [8]bool
		outIsID        []bool
		hasIDCol       bool
	)

	scratch := acquireTxPointSelectScratch()
	defer releaseTxPointSelectScratch(scratch)

	nSel := len(sel.Select)
	shape := sel.getPKFastShape()
	shapeHasQualifiedUnaliased := false
	if shape != nil && shape.eligible {
		for _, item := range sel.Select {
			if item.Alias == "" {
				if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 1 {
					shapeHasQualifiedUnaliased = true
					break
				}
			}
		}
	}
	if shape != nil && shape.eligible && !shapeHasQualifiedUnaliased && len(shape.preds) == 1 && shape.preds[0].op == query.OpEq {
		fp, pkCol, ok := col.BuildDirectPKFastProjectionWithPK(shape.colNames, slotStack[:0])
		if ok && fp.MatchesSchema(schema) && shape.whereColName == pkCol.Name && pkCol.Type != collections.RowColFloat64 {
			hasFastProj = true
			fastProj = fp
		} else {
			if ok && !fp.MatchesSchema(schema) {
				return nil, nil, nil, false, nil
			}
			if !schema.OrderedPrimaryKeyIDs {
				return nil, nil, nil, false, nil
			}
			var hasPK bool
			pkCol, hasPK = rowSchemaPrimaryKeyColumn(schema)
			if !hasPK || shape.whereColName != pkCol.Name || pkCol.Type == collections.RowColFloat64 {
				return nil, nil, nil, false, nil
			}
		}
		for _, cn := range shape.colNames {
			if !isDirectPKPointScalarCol(schema, cn) {
				return nil, nil, nil, false, nil
			}
		}
		p := &shape.preds[0]
		var pv query.Value
		if p.isParam {
			if p.paramIdx < 0 || p.paramIdx >= len(params) || params[p.paramIdx].IsVec {
				return nil, nil, nil, false, nil
			}
			pv = params[p.paramIdx].Val
		} else {
			pv = p.lit
		}
		enc, ok := encodePKQueryValueForSeekInto(pkCol, pv, &scratch.pkBuf)
		if !ok {
			return nil, nil, nil, false, nil
		}
		pointID = enc
		outColsRO = shape.outCols
		nonIDCols = shape.colNames
	} else {
		// Secondary direct branch: handles _id projections and/or WHERE _id = <lit|param>.
		bin, ok := sel.Where.(*BinaryExpr)
		if !ok || bin.Op != query.OpEq {
			return nil, nil, nil, false, nil
		}
		pkCol, hasPK := rowSchemaPrimaryKeyColumn(schema)
		var (
			valExpr      Expr
			whereIsPK    bool
			whereColName string
		)
		if id, ok := bin.Left.(*IdentExpr); ok {
			if identMatchesColumn(id, "_id", sel.From.Name, sel.From.Alias) {
				valExpr = bin.Right
				whereColName = "_id"
			} else if hasPK && pkCol.Type != collections.RowColFloat64 && identMatchesColumn(id, pkCol.Name, sel.From.Name, sel.From.Alias) {
				valExpr = bin.Right
				whereIsPK = true
				whereColName = pkCol.Name
			} else {
				return nil, nil, nil, false, nil
			}
		} else if id, ok := bin.Right.(*IdentExpr); ok {
			if identMatchesColumn(id, "_id", sel.From.Name, sel.From.Alias) {
				valExpr = bin.Left
				whereColName = "_id"
			} else if hasPK && pkCol.Type != collections.RowColFloat64 && identMatchesColumn(id, pkCol.Name, sel.From.Name, sel.From.Alias) {
				valExpr = bin.Left
				whereIsPK = true
				whereColName = pkCol.Name
			} else {
				return nil, nil, nil, false, nil
			}
		} else {
			return nil, nil, nil, false, nil
		}
		if len(sel.OrderBy) == 1 {
			ob := sel.OrderBy[0]
			if ob.HasNullsOrder {
				return nil, nil, nil, false, nil
			}
			obID, ok := ob.Expr.(*IdentExpr)
			if !ok || !identMatchesColumn(obID, whereColName, sel.From.Name, sel.From.Alias) {
				return nil, nil, nil, false, nil
			}
		}
		isParam, paramIdx, pv, ok := extractLitOrParamExpr(valExpr)
		if !ok {
			return nil, nil, nil, false, nil
		}
		if isParam {
			if paramIdx < 0 || paramIdx >= len(params) || params[paramIdx].IsVec {
				return nil, nil, nil, false, nil
			}
			pv = params[paramIdx].Val
		}
		if whereIsPK {
			enc, ok := encodePKQueryValueForSeekInto(pkCol, pv, &scratch.pkBuf)
			if !ok {
				return nil, nil, nil, false, nil
			}
			pointID = enc
		} else {
			if pv.Kind != query.KindString {
				return nil, nil, nil, false, nil
			}
			if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
				norm, ok := query.NormalizeUUID(pv.AsString())
				if !ok {
					// Fail closed so compiler/extractPointIDPredicate produces exact UUID error.
					return nil, nil, nil, false, nil
				}
				pointID = []byte(norm)
			} else {
				pointID = pv.Bytes
			}
		}

		if nSel <= len(nonIDColsStack) {
			nonIDCols = nonIDColsStack[:0]
			outIsID = outIsIDStack[:nSel]
		} else {
			nonIDCols = make([]string, 0, nSel)
			outIsID = make([]bool, nSel)
		}
		useOutColsStack := nSel <= len(outColsStack)
		if useOutColsStack {
			outColsSecLen = nSel
		} else {
			outColsOwned = make([]string, nSel)
		}
		for i, item := range sel.Select {
			if item.Star {
				return nil, nil, nil, false, nil
			}
			idExpr, ok := item.Expr.(*IdentExpr)
			if !ok || idExpr == nil {
				return nil, nil, nil, false, nil
			}
			var colName string
			switch len(idExpr.Parts) {
			case 1:
				colName = idExpr.Parts[0]
			case 2:
				qual := idExpr.Parts[0]
				if qual != sel.From.Name && (sel.From.Alias == "" || qual != sel.From.Alias) {
					return nil, nil, nil, false, nil
				}
				colName = idExpr.Parts[1]
			default:
				return nil, nil, nil, false, nil
			}
			if colName == "" || colName == "_doc" {
				return nil, nil, nil, false, nil
			}
			if colName == "_id" {
				outIsID[i] = true
				hasIDCol = true
			} else {
				if !isDirectPKPointScalarCol(schema, colName) {
					return nil, nil, nil, false, nil
				}
				nonIDCols = append(nonIDCols, colName)
			}
			outName := idExpr.Path()
			if item.Alias != "" {
				outName = item.Alias
			}
			if useOutColsStack {
				outColsStack[i] = outName
			} else {
				outColsOwned[i] = outName
			}
		}
		if len(nonIDCols) > 0 {
			fp, ok := col.BuildDirectPKFastProjection(nonIDCols, slotStack[:0])
			if ok {
				if !fp.MatchesSchema(schema) {
					return nil, nil, nil, false, nil
				}
				fastProj = fp
				hasFastProj = true
			}
		}
	}

	if txMeta.Options.RowSchema == nil && !hasFastProj {
		for _, cn := range nonIDCols {
			if colDef, ok := rowSchemaColumnByName(schema, cn); ok && rowColumnNeedsQueryCoercion(colDef) {
				return nil, nil, nil, false, nil
			}
		}
	}

	if hasLimit && limitVal == 0 {
		outCols := materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, false)
		return &CompiledSelect{
			LimitZero:  true,
			Columns:    outCols,
			DocColIdx:  -1,
			DocFormat:  docFmt,
			Collection: col,
		}, &query.QueryResult{Columns: outCols}, nil, true, nil
	}

	txPKFilterElidedHits.Add(1)
	txDirectPKPointFastPathHits.Add(1)

	maxMem := opts.MaxMemoryBytes
	if maxMem <= 0 {
		maxMem = query.DefaultMaxMemoryBytes
	}

	rawDoc, found, err := tx.GetInto(sel.From.Name, pointID, scratch.doc[:0])
	if cap(rawDoc) <= 1<<20 {
		scratch.doc = rawDoc[:0]
	}
	if err != nil {
		return nil, nil, nil, true, err
	}
	if !found || offsetVal >= 1 {
		outCols := materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, false)
		return &CompiledSelect{
			Columns:    outCols,
			DocColIdx:  -1,
			DocFormat:  docFmt,
			Collection: col,
		}, &query.QueryResult{Columns: outCols}, nil, true, nil
	}

	docToExtract := rawDoc
	recordPointLockedDoc := false
	var (
		prevMode  collections.RowLockMode
		hadLock   bool
		refreshed bool
	)
	if lockMode != collections.RowLockModeNone {
		if tx.Isolation() == collections.IsolationReadCommitted {
			prevMode, hadLock = tx.RowLockInfo(sel.From.Name, pointID)
			acquired, refreshedDoc, refreshedExists, wasRefreshed, lerr := tx.LockKeyForReadCommittedRefresh(ctx, sel.From.Name, pointID, lockMode, lockNoWait, lockSkipLocked)
			if lerr != nil {
				return nil, nil, nil, true, lerr
			}
			if !acquired {
				outCols := materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, false)
				return &CompiledSelect{
					Columns:    outCols,
					DocColIdx:  -1,
					DocFormat:  docFmt,
					Collection: col,
				}, &query.QueryResult{Columns: outCols}, nil, true, nil
			}
			refreshed = wasRefreshed
			if refreshed {
				if !refreshedExists {
					tx.RestoreRowLock(sel.From.Name, pointID, prevMode, hadLock)
					outCols := materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, false)
					return &CompiledSelect{
						Columns:    outCols,
						DocColIdx:  -1,
						DocFormat:  docFmt,
						Collection: col,
					}, &query.QueryResult{Columns: outCols}, nil, true, nil
				}
				docToExtract = refreshedDoc
			} else if lockMode == collections.RowLockModeUpdate {
				recordPointLockedDoc = true
			}
		} else {
			acquired, lerr := tx.LockKey(ctx, sel.From.Name, pointID, lockMode, lockNoWait, lockSkipLocked)
			if lerr != nil {
				return nil, nil, nil, true, lerr
			}
			if !acquired {
				outCols := materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, false)
				return &CompiledSelect{
					Columns:    outCols,
					DocColIdx:  -1,
					DocFormat:  docFmt,
					Collection: col,
				}, &query.QueryResult{Columns: outCols}, nil, true, nil
			}
		}
	}

	var (
		pr      *txPointSelectResult
		cs      *CompiledSelect
		res     *query.QueryResult
		outRows []query.Row
		outCols []string
		rowVals []query.Value
		idSlice []byte
	)
	usePooledResult := poolValues && nSel <= txPointSelectMaxPooledCols && len(pointID) <= txPointSelectMaxPooledIDLen
	if usePooledResult {
		pr = getTxPointSelectResult()
		idSlice = pr.idBuf[:len(pointID)]
		copy(idSlice, pointID)
		outCols = materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, readOnlyOutCols)
		rowVals = pr.vals[:nSel]
		cs = &pr.cs
		res = &pr.res
		outRows = pr.row[:1]
	} else {
		idSlice = make([]byte, len(pointID))
		copy(idSlice, pointID)
		outCols = materializeDirectPKOutCols(outColsRO, outColsOwned, &outColsStack, outColsSecLen, readOnlyOutCols)
		rowVals = make([]query.Value, nSel)
		cs = &CompiledSelect{}
		res = &query.QueryResult{}
		outRows = make([]query.Row, 1)
	}

	var ownedIDValBytes []byte
	if hasIDCol {
		if usePooledResult {
			ownedIDValBytes = make([]byte, len(pointID))
			copy(ownedIDValBytes, pointID)
		} else {
			ownedIDValBytes = idSlice
		}
	}

	if len(nonIDCols) > 0 {
		var nonIDValsStack [8]query.Value
		var nonIDVals []query.Value
		if !hasIDCol {
			nonIDVals = rowVals
		} else if len(nonIDCols) <= len(nonIDValsStack) {
			nonIDVals = nonIDValsStack[:len(nonIDCols)]
		} else {
			nonIDVals = make([]query.Value, len(nonIDCols))
		}

		var stagedRaw []byte
		var hasStaged bool
		if !refreshed {
			stagedRaw, hasStaged = lookupStagedTemplateJSON(stagedTemplateJSON, sel.From.Name, pointID)
		}
		if hasStaged {
			if err := extractJSONFieldsForTx(stagedRaw, escapeLiteralProjectorPaths(nonIDCols), txMeta.Options.RowSchema, nonIDVals); err != nil {
				releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
				return nil, nil, nil, true, err
			}
		} else {
			var scalarsStack [8]collections.ProjectedScalar
			var scalars []collections.ProjectedScalar
			if len(nonIDCols) <= len(scalarsStack) {
				scalars = scalarsStack[:len(nonIDCols)]
			} else {
				scalars = make([]collections.ProjectedScalar, len(nonIDCols))
			}
			matched := false
			if hasFastProj {
				var eerr error
				matched, eerr = fastProj.Extract(docToExtract, scalars)
				if eerr != nil {
					releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
					return nil, nil, nil, true, eerr
				}
			}
			if matched {
				for j := range scalars {
					nonIDVals[j] = query.ValueFromProjectedScalar(scalars[j])
				}
			} else {
				projCols := escapeLiteralProjectorPaths(nonIDCols)
				proj, perr := col.NewRowFieldProjector(projCols, collections.RowFieldProjectorOptions{})
				if perr != nil {
					releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
					return nil, nil, nil, true, perr
				}
				_, xerr := proj.Extract(docToExtract, scalars)
				_ = proj.Close()
				if xerr != nil {
					releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
					return nil, nil, nil, true, xerr
				}
				if ferr := fillTupleFromScalarsForTx(col, docFmt, docToExtract, projCols, scalars, nonIDVals); ferr != nil {
					releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
					return nil, nil, nil, true, ferr
				}
				if txMeta.Options.RowSchema != nil {
					for j, path := range nonIDCols {
						nonIDVals[j] = coerceRowSchemaQueryValue(txMeta.Options.RowSchema, path, nonIDVals[j])
					}
				}
			}
		}

		if !hasIDCol {
			for i := range rowVals {
				rowVals[i] = cloneTxSelectValueOwned(rowVals[i])
			}
		} else {
			nonIDIdx := 0
			for i := 0; i < nSel; i++ {
				if outIsID[i] {
					rowVals[i] = query.Value{Kind: query.KindString, Bytes: ownedIDValBytes}
				} else {
					rowVals[i] = cloneTxSelectValueOwned(nonIDVals[nonIDIdx])
					nonIDIdx++
				}
			}
		}
	} else {
		for i := 0; i < nSel; i++ {
			rowVals[i] = query.Value{Kind: query.KindString, Bytes: ownedIDValBytes}
		}
	}

	rowBytes := int64(len(idSlice)) + 64
	for _, v := range rowVals {
		rowBytes += query.ValueApproxBytes(v)
	}
	if maxMem > 0 && rowBytes > maxMem {
		releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
		return nil, nil, nil, true, query.ErrMemoryLimitExceeded
	}
	outRows[0] = query.Row{
		ID:     idSlice,
		Values: rowVals,
	}
	if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
		releaseDirectPKPointSelectOnErr(pr, refreshed, tx, sel.From.Name, pointID, prevMode, hadLock)
		return nil, nil, nil, true, err
	}
	if recordPointLockedDoc && (maxMem <= 0 || int64(len(rawDoc)) <= maxMem-rowBytes) {
		tx.RecordLockedReadDoc(sel.From.Name, idSlice, rawDoc)
	}

	*cs = CompiledSelect{
		Columns:    outCols,
		DocColIdx:  -1,
		DocFormat:  docFmt,
		Collection: col,
	}
	*res = query.QueryResult{
		Columns: outCols,
		Rows:    outRows,
	}
	var releaseFn func()
	if pr != nil {
		releaseFn = pr.releaseFn
	}
	return cs, res, releaseFn, true, nil
}

func executeSelectInTxCore(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	valChunker *txSelectValueChunker,
) (*CompiledSelect, *query.QueryResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	txMeta, err := tx.MetaView(sel.From.Name)
	if err != nil {
		return nil, nil, err
	}
	usePool := valChunker != nil && valChunker.usePool
	if cs, res, releaseFn, handled, derr := tryExecuteDirectPKPointSelectInTx(ctx, col, mgr, tx, txMeta, stagedTemplateJSON, sel, params, opts, usePool, false); handled {
		if releaseFn != nil && valChunker != nil {
			valChunker.pointReleaseFn = releaseFn
		}
		return cs, res, derr
	}
	return executeSelectInTxCoreWithMeta(ctx, col, mgr, tx, txMeta, stagedTemplateJSON, sel, params, opts, valChunker)
}

func executeSelectInTxCoreWithMeta(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	txMeta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	valChunker *txSelectValueChunker,
) (*CompiledSelect, *query.QueryResult, error) {

	var qParamsBuf [8]query.Value
	var qParams []query.Value
	if len(params) > 0 {
		if len(params) <= len(qParamsBuf) {
			qParams = qParamsBuf[:len(params)]
		} else {
			qParams = make([]query.Value, len(params))
		}
		for i, p := range params {
			if p.IsVec {
				qParams[i] = query.NullValue()
			} else {
				qParams[i] = p.Val
			}
		}
	}

	var sessionLookup func(string) (string, bool)
	needsSession := selectNeedsSession(sel)
	if needsSession || selectMayUseSessionLookup(sel) {
		sessionLookup = SessionParamLookupFromContext(ctx)
	}
	sc := txSelectCompilerPool.Get().(*selectCompiler)
	*sc = selectCompiler{
		col:           col,
		databaseName:  DatabaseNameFromContext(ctx),
		sessionLookup: sessionLookup,
		meta:          txMeta,
		stmt:          sel,
		params:        params,
		primaryTable:  sel.From.Name,
		primaryAlias:  sel.From.Alias,
		docColIdx:     -1,
	}
	// DML predicates use this executor directly. Only provide catalog
	// access when evaluation can occur outside the transaction scan lock.
	sessionEval := needsSession || selectHasSessionDomainCast(sc.sessionLookup, sel)
	if sessionEval {
		sc.catalogCtx = ctx
	}
	if sel.Unnest != nil {
		sc.unnestAlias = sel.Unnest.Alias
	}
	if sel.Join != nil {
		sc.joinTable = sel.Join.Table
		sc.joinAlias = sel.Join.Alias
	}

	plan, err := sc.buildPlan()
	if err != nil {
		releaseTxSelectCompiler(sc)
		return nil, nil, err
	}

	if plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		releaseTxSelectCompiler(sc)
		return nil, nil, fmt.Errorf("%w: ranked search (MATCH/VECTOR_DISTANCE) is not supported inside a transaction", ErrUnsupportedSQL)
	}
	if plan.Lookup != nil || plan.Unnest != nil {
		releaseTxSelectCompiler(sc)
		return nil, nil, fmt.Errorf("%w: JOIN and UNNEST are not supported inside a transaction", ErrUnsupportedSQL)
	}

	lockMode := collections.RowLockModeNone
	lockNoWait := false
	lockSkipLocked := false
	if sel.Locking != nil && sel.Locking.Mode != RowLockNone {
		if len(sel.Locking.Tables) > 0 {
			for _, tbl := range sel.Locking.Tables {
				if !strings.EqualFold(tbl, sel.From.Name) && (sel.From.Alias == "" || !strings.EqualFold(tbl, sel.From.Alias)) {
					releaseTxSelectCompiler(sc)
					return nil, nil, fmt.Errorf("%w: relation %q in FOR UPDATE/SHARE clause not found in FROM clause", ErrSyntax, tbl)
				}
			}
		}
		lockMode = sqlToCollectionsRowLockMode(sel.Locking.Mode)
		lockNoWait = sel.Locking.Wait == RowLockNoWait
		lockSkipLocked = sel.Locking.Wait == RowLockSkipLocked
	}

	docFmt := docFormatForTx(col, txMeta)
	cs := &CompiledSelect{
		Explain:       sel.Explain,
		LimitZero:     sc.limitZero,
		PostDistinct:  sc.postDistinct,
		PostLimit:     sc.postLimit,
		PostOffset:    sc.postOffset,
		Columns:       sc.outColumns,
		JoinExtracts:  sc.joinExtracts,
		AsTextCols:    sc.asTextCols,
		AsPGArrayCols: sc.asPGArrayCols,
		DocColIdx:     sc.docColIdx,
		DocFormat:     docFmt,
		Collection:    col,
	}
	releaseTxSelectCompiler(sc)
	sc = nil
	if cs.LimitZero {
		return cs, &query.QueryResult{Columns: cs.Columns}, nil
	}

	// Collect all referenced document field paths for RowFieldProjector.
	var inlinePaths [8]string
	paths := inlinePaths[:0]
	var pathToSlot map[string]int
	needsDoc := cs.DocColIdx >= 0
	resolveDocSlot := func(path string) int {
		if path == "_id" {
			return -1
		}
		if path == "_doc" || path == query.PrimaryRawDocField || path == query.PrimaryRawBSONDocField {
			needsDoc = true
			return -1
		}
		if pathToSlot != nil {
			if idx, ok := pathToSlot[path]; ok {
				return idx
			}
			idx := len(paths)
			pathToSlot[path] = idx
			paths = append(paths, path)
			return idx
		}
		for i, existing := range paths {
			if existing == path {
				return i
			}
		}
		idx := len(paths)
		if idx == len(inlinePaths) {
			pathToSlot = make(map[string]int, len(inlinePaths)*2)
			for i, existing := range paths {
				pathToSlot[existing] = i
			}
			pathToSlot[path] = idx
		}
		paths = append(paths, path)
		return idx
	}

	maxMem := opts.MaxMemoryBytes
	if maxMem <= 0 {
		maxMem = query.DefaultMaxMemoryBytes
	}

	// Grouped / Aggregate query path: executes via tx.Scan (never PK point fast
	// paths), so always compile plan.Filter when present.
	if plan.GroupBy != nil {
		if sessionEval {
			return nil, nil, schemaErr("0A000", "session functions in a grouped transaction scan require extended evaluation")
		}
		if lockMode != collections.RowLockModeNone {
			return nil, nil, fmt.Errorf("%w: FOR UPDATE/SHARE is not allowed with GROUP BY or aggregate functions", ErrUnsupportedSQL)
		}
		var groupedFilter *query.CompiledExpr
		if plan.Filter != nil {
			groupedFilter, err = query.CompileExpr(plan.Filter, resolveDocSlot, qParams)
			if err != nil {
				return nil, nil, err
			}
		}
		res, err := executeGroupedSelectInTx(ctx, col, tx, txMeta, stagedTemplateJSON, sel.From.Name, plan, qParams, resolveDocSlot, &paths, &needsDoc, groupedFilter, docFmt, opts, maxMem)
		if err != nil {
			return nil, nil, err
		}
		res.Columns = cs.Columns
		return cs, res, nil
	}
	if plan.Distinct && lockMode != collections.RowLockModeNone {
		return nil, nil, fmt.Errorf("%w: FOR UPDATE/SHARE is not allowed with DISTINCT", ErrUnsupportedSQL)
	}

	// Recognize exact single-PK / PK-IN point-lookup predicates before compiling
	// plan.Filter so exact PK predicates can skip filter compilation, PK slot
	// projection (when unprojected), and per-row filter evaluation.
	var (
		pointPKBuf  [16]byte
		pointID     []byte
		hasPointID  bool
		pointIDs    [][]byte
		hasPointIDs bool
	)
	if sel.Join == nil && sel.Unnest == nil && plan.Lookup == nil && plan.Unnest == nil {
		pointID, hasPointID, err = extractPointIDPredicateForMetaInto(sel.Where, params, txMeta, sel.From.Name, sel.From.Alias, &pointPKBuf)
		if err != nil {
			return nil, nil, err
		}
		if !hasPointID {
			if in, ok := sel.Where.(*InExpr); ok && !in.Negated && len(in.List) > 0 {
				pkSetScratch := acquirePointIDSetScratch()
				defer releasePointIDSetScratch(pkSetScratch)
				pointIDs, hasPointIDs, err = extractPointIDSetPredicateForMetaWithScratch(sel.Where, params, txMeta, sel.From.Name, sel.From.Alias, pkSetScratch)
				if err != nil {
					return nil, nil, err
				}
			}
		}
	}

	var compiledFilter *query.CompiledExpr
	if plan.Filter != nil {
		if canElideExactPKFilterForMeta(sel, plan, col, mgr, txMeta, hasPointID, hasPointIDs) {
			txPKFilterElidedHits.Add(1)
		} else {
			compiledFilter, err = query.CompileExpr(plan.Filter, resolveDocSlot, qParams)
			if err != nil {
				return nil, nil, err
			}
		}
	}

	// Non-grouped query path: compile PostProject and OrderBy against doc slots.
	var compiledProjBuf [8]*query.CompiledExpr
	var compiledProj []*query.CompiledExpr
	if len(plan.PostProject) <= len(compiledProjBuf) {
		compiledProj = compiledProjBuf[:len(plan.PostProject)]
	} else {
		compiledProj = make([]*query.CompiledExpr, len(plan.PostProject))
	}
	for i, ne := range plan.PostProject {
		compiledProj[i], err = query.CompileExpr(ne.Expr, resolveDocSlot, qParams)
		if err != nil {
			return nil, nil, err
		}
	}
	var compiledOrderBuf [8]*query.CompiledExpr
	var compiledOrder []*query.CompiledExpr
	if len(plan.OrderBy) > 0 {
		if len(plan.OrderBy) <= len(compiledOrderBuf) {
			compiledOrder = compiledOrderBuf[:len(plan.OrderBy)]
		} else {
			compiledOrder = make([]*query.CompiledExpr, len(plan.OrderBy))
		}
		for i, ob := range plan.OrderBy {
			expr := ob.Expr
			if expr == nil && ob.Field != "" {
				expr = query.Field(ob.Field)
			}
			compiledOrder[i], err = query.CompileExpr(expr, resolveDocSlot, qParams)
			if err != nil {
				return nil, nil, err
			}
		}
	}

	var proj *collections.RowFieldProjector
	if len(paths) > 0 && col != nil {
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = proj.Close() }()
	}

	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	if docFmt == collections.DocumentFormatTemplateV1 && needsDoc && col != nil {
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, nil, err
		}
	}

	arena := query.NewByteArena(maxMem)
	defer arena.Release()

	var scalarsBuf [8]collections.ProjectedScalar
	var tupleBuf [8]query.Value
	var scalars []collections.ProjectedScalar
	var tuple []query.Value
	if len(paths) > 0 {
		if len(paths) <= len(scalarsBuf) {
			scalars = scalarsBuf[:len(paths)]
			tuple = tupleBuf[:len(paths)]
		} else {
			scalars = make([]collections.ProjectedScalar, len(paths))
			tuple = make([]query.Value, len(paths))
		}
	}
	var memUsed int64
	var chunkerSlackBytes int64
	if valChunker == nil {
		valChunker = &txSelectValueChunker{}
	}
	valChunker.cols = len(compiledProj)
	valChunker.exactOnly = hasPointID
	valChunker.sharedSlack = &chunkerSlackBytes
	defer func() { valChunker.sharedSlack = nil }()
	var orderChunker *txSelectValueChunker
	if len(compiledOrder) > 0 {
		orderChunker = &txSelectValueChunker{
			cols:        len(compiledOrder),
			exactOnly:   hasPointID,
			usePool:     true,
			sharedSlack: &chunkerSlackBytes,
		}
		defer orderChunker.release()
	}
	idChunker := txSelectByteChunker{exactOnly: hasPointID, valChunker: valChunker}

	evalDoc := func(id, doc []byte) (query.Row, []query.Value, bool, error) {
		rowDoc := doc
		rowFmt := docFmt
		rowMat := mat
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, sel.From.Name, id); ok {
				rowDoc = stagedRaw
				rowFmt = collections.DocumentFormatJSON
				rowMat = nil
				if len(paths) > 0 {
					if err := extractJSONFieldsForTx(stagedRaw, paths, txMeta.Options.RowSchema, tuple); err != nil {
						return query.Row{}, nil, false, err
					}
				}
			} else if proj != nil {
				if _, err := proj.Extract(doc, scalars); err != nil {
					return query.Row{}, nil, false, err
				}
				if err := fillTupleFromScalarsForTx(col, docFmt, doc, paths, scalars, tuple); err != nil {
					return query.Row{}, nil, false, err
				}
			} else if len(paths) > 0 {
				if err := extractDocFieldsWithoutColForTx(docFmt, doc, paths, txMeta.Options.RowSchema, tuple); err != nil {
					return query.Row{}, nil, false, err
				}
			}
		} else if proj != nil {
			if _, err := proj.Extract(doc, scalars); err != nil {
				return query.Row{}, nil, false, err
			}
			if err := fillTupleFromScalarsForTx(col, docFmt, doc, paths, scalars, tuple); err != nil {
				return query.Row{}, nil, false, err
			}
		} else if len(paths) > 0 {
			if err := extractDocFieldsWithoutColForTx(docFmt, doc, paths, txMeta.Options.RowSchema, tuple); err != nil {
				return query.Row{}, nil, false, err
			}
		}
		meta := query.RowMeta{
			ID:        id,
			Document:  rowDoc,
			DocFormat: rowFmt,
			Mat:       rowMat,
		}
		if compiledFilter != nil {
			ok, err := compiledFilter.EvalBool(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return query.Row{}, nil, false, err
			}
			if !ok {
				return query.Row{}, nil, false, nil
			}
		}
		vals := valChunker.alloc(maxMem, memUsed)
		for i, ce := range compiledProj {
			v, err := ce.Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return query.Row{}, nil, false, err
			}
			vals[i] = cloneTxSelectValueOwned(v)
		}
		rowPendingMem := memUsed + int64(len(vals))*int64(unsafe.Sizeof(query.Value{}))
		var orderVals []query.Value
		if len(compiledOrder) > 0 {
			orderVals = orderChunker.alloc(maxMem, rowPendingMem)
			for i, ce := range compiledOrder {
				v, err := ce.Eval(tuple, meta, arena, query.NullSemanticsSQL)
				if err != nil {
					return query.Row{}, nil, false, err
				}
				orderVals[i] = cloneTxSelectValueOwned(v)
			}
			rowPendingMem += int64(len(orderVals)) * int64(unsafe.Sizeof(query.Value{}))
		}
		return query.Row{
			ID:     idChunker.copyID(id, maxMem, rowPendingMem+chunkerSlackBytes),
			Values: vals,
		}, orderVals, true, nil
	}

	const (
		lockedReadArenaMaxRows  = 8192
		lockedReadArenaMaxBytes = 16 << 20
	)
	captureRawForLockCache := lockMode == collections.RowLockModeUpdate && tx.Isolation() == collections.IsolationReadCommitted
	var rawDocArena []byte
	var rawDocArenaPtr *[]byte
	var rawDocArenaCap int64
	var rawDocCaptured int
	var rawDocArenaDropped bool
	releaseRawDocArena := func() {
		if rawDocArenaPtr != nil {
			putTxSelectRawDocArena(rawDocArenaPtr)
			rawDocArenaPtr = nil
		}
	}
	defer releaseRawDocArena()
	dropRawDocArena := func() {
		if rawDocArenaCap > 0 || captureRawForLockCache {
			rawDocArena = nil
			rawDocArenaCap = 0
			captureRawForLockCache = false
			rawDocArenaDropped = true
			releaseRawDocArena()
		}
	}
	dropRawDocArenaIfOverBudget := func() {
		if rawDocArenaCap > 0 && maxMem > 0 && memUsed+rawDocArenaCap > maxMem {
			dropRawDocArena()
		}
	}
	appendRawDocForLockCache := func(rawDoc []byte) (int, int, bool) {
		if !captureRawForLockCache || rawDoc == nil {
			return 0, 0, false
		}
		if rawDocCaptured >= lockedReadArenaMaxRows || len(rawDocArena)+len(rawDoc) > lockedReadArenaMaxBytes {
			return 0, 0, false
		}
		needLen := len(rawDocArena) + len(rawDoc)
		if needLen > cap(rawDocArena) {
			nextCap := cap(rawDocArena) * 2
			if nextCap < needLen {
				nextCap = needLen
			}
			if nextCap < 256 {
				nextCap = 256
			}
			if nextCap > lockedReadArenaMaxBytes {
				nextCap = lockedReadArenaMaxBytes
			}
			var avail int64
			if maxMem > 0 {
				avail = maxMem - memUsed
				if avail < int64(needLen) {
					captureRawForLockCache = false
					return 0, 0, false
				}
				if int64(nextCap) > avail {
					nextCap = int(avail)
				}
			}
			if nextCap < needLen {
				captureRawForLockCache = false
				return 0, 0, false
			}
			if rawDocArena == nil && rawDocArenaPtr == nil && nextCap <= txSelectRawDocArenaPoolMaxCap {
				bp := txSelectRawDocArenaPool.Get().(*[]byte)
				buf := *bp
				if cap(buf) < needLen {
					buf = make([]byte, 0, nextCap)
					*bp = buf
				}
				rawDocArenaPtr = bp
				if maxMem > 0 && int64(cap(buf)) > avail {
					rawDocArena = buf[:0:int(avail)]
				} else {
					rawDocArena = buf[:0]
				}
				rawDocArenaCap = int64(cap(rawDocArena))
			} else {
				grown := make([]byte, len(rawDocArena), nextCap)
				copy(grown, rawDocArena)
				if nextCap <= txSelectRawDocArenaPoolMaxCap {
					if rawDocArenaPtr != nil && cap(grown) > cap(*rawDocArenaPtr) {
						*rawDocArenaPtr = grown[:0:cap(grown)]
					}
				} else if rawDocArenaPtr != nil {
					releaseRawDocArena()
				}
				rawDocArena = grown
				rawDocArenaCap = int64(cap(rawDocArena))
			}
		}
		start := len(rawDocArena)
		rawDocArena = append(rawDocArena, rawDoc...)
		rawDocCaptured++
		return start, len(rawDocArena), true
	}
	recordStagedLockedReadDoc := func(sr selectStagedRow) {
		if rawDocArenaDropped || !sr.hasRawDoc || lockMode != collections.RowLockModeUpdate {
			return
		}
		var rawSlice []byte
		if sr.rawEnd > sr.rawStart {
			rawSlice = rawDocArena[sr.rawStart:sr.rawEnd]
		} else {
			rawSlice = []byte{}
		}
		tx.RecordLockedReadDoc(sel.From.Name, sr.row.ID, rawSlice)
	}

	// Point-lookup fast path: WHERE _id = ? or WHERE <pk_col> = ? (uses tx.GetInto directly, zero full scan).
	if hasPointID {
		bufPtr := pkPointDocPool.Get().(*[]byte)
		rawDoc, found, err := tx.GetInto(sel.From.Name, pointID, (*bufPtr)[:0])
		if cap(rawDoc) <= 1<<20 {
			*bufPtr = rawDoc[:0]
		}
		defer pkPointDocPool.Put(bufPtr)
		if err != nil {
			return nil, nil, err
		}
		if !found || plan.Offset >= 1 {
			return cs, &query.QueryResult{Columns: cs.Columns}, nil
		}
		row, _, matched, err := evalDoc(pointID, rawDoc)
		if err != nil {
			return nil, nil, err
		}
		if !matched {
			return cs, &query.QueryResult{Columns: cs.Columns}, nil
		}
		recordPointLockedDoc := false
		if lockMode != collections.RowLockModeNone {
			if tx.Isolation() == collections.IsolationReadCommitted {
				prevMode, hadLock := tx.RowLockInfo(sel.From.Name, row.ID)
				acquired, refreshedDoc, refreshedExists, refreshed, err := tx.LockKeyForReadCommittedRefresh(ctx, sel.From.Name, row.ID, lockMode, lockNoWait, lockSkipLocked)
				if err != nil {
					return nil, nil, err
				}
				if !acquired {
					return cs, &query.QueryResult{Columns: cs.Columns}, nil
				}
				if refreshed {
					if !refreshedExists {
						tx.RestoreRowLock(sel.From.Name, row.ID, prevMode, hadLock)
						return cs, &query.QueryResult{Columns: cs.Columns}, nil
					}
					arena.Reset()
					refreshedRow, _, stillMatched, err := evalDoc(row.ID, refreshedDoc)
					if err != nil {
						tx.RestoreRowLock(sel.From.Name, row.ID, prevMode, hadLock)
						return nil, nil, err
					}
					if !stillMatched {
						tx.RestoreRowLock(sel.From.Name, row.ID, prevMode, hadLock)
						return cs, &query.QueryResult{Columns: cs.Columns}, nil
					}
					row = refreshedRow
				} else if lockMode == collections.RowLockModeUpdate {
					recordPointLockedDoc = true
				}
			} else {
				acquired, err := tx.LockKey(ctx, sel.From.Name, row.ID, lockMode, lockNoWait, lockSkipLocked)
				if err != nil {
					return nil, nil, err
				}
				if !acquired {
					return cs, &query.QueryResult{Columns: cs.Columns}, nil
				}
			}
		}
		rowBytes := int64(len(row.ID)) + 64
		for _, v := range row.Values {
			rowBytes += query.ValueApproxBytes(v)
		}
		if maxMem > 0 && rowBytes > maxMem {
			return nil, nil, query.ErrMemoryLimitExceeded
		}
		outRows := []query.Row{row}
		if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
			return nil, nil, err
		}
		if recordPointLockedDoc && (maxMem <= 0 || int64(len(rawDoc)) <= maxMem-rowBytes) {
			tx.RecordLockedReadDoc(sel.From.Name, row.ID, rawDoc)
		}
		return cs, &query.QueryResult{
			Columns: cs.Columns,
			Rows:    outRows,
		}, nil
	}

	// Point-ID-set fast path: WHERE _id IN (...) or WHERE <pk_col> IN (...)
	// (O(|IN|) tx.GetInto lookups, zero full-table tx.Scan).
	var (
		stagedPtr *[]selectStagedRow
		staged    []selectStagedRow
	)
	var scanned int64
	maxScan := math.MaxInt
	if opts.MaxScanDocs > 0 && opts.MaxScanDocs < int64(maxScan) {
		maxScan = int(opts.MaxScanDocs)
	}
	stopAfter := 0
	stoppedEarly := false
	usedPKInFastPath := false
	var truncated bool
	var pkInBufPtr *[]byte
	defer func() {
		releaseSelectStagedRows(stagedPtr, staged)
		if pkInBufPtr != nil {
			pkPointDocPool.Put(pkInBufPtr)
		}
	}()

	if hasPointIDs {
		txPKInPointFastPathHits.Add(1)
		usedPKInFastPath = true
		if len(pointIDs) == 0 {
			return cs, &query.QueryResult{Columns: cs.Columns}, nil
		}
		if lockMode == collections.RowLockModeNone && !plan.Distinct && len(plan.OrderBy) == 0 && plan.Limit > 0 {
			off := plan.Offset
			if off < 0 {
				off = 0
			}
			if off > math.MaxInt-plan.Limit {
				stopAfter = math.MaxInt
			} else {
				stopAfter = off + plan.Limit
			}
		}
		stagedCap := len(pointIDs)
		if stopAfter > 0 && stopAfter < stagedCap {
			stagedCap = stopAfter
		}
		pkInBufPtr = pkPointDocPool.Get().(*[]byte)
		stagedPtr, staged = acquireSelectStagedRows(stagedCap)
		for i, id := range pointIDs {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, nil, err
				}
			}
			rawDoc, found, err := tx.GetInto(sel.From.Name, id, (*pkInBufPtr)[:0])
			if cap(rawDoc) <= 1<<20 {
				*pkInBufPtr = rawDoc[:0]
			}
			if err != nil {
				return nil, nil, err
			}
			if !found {
				continue
			}
			scanned++
			if opts.MaxScanDocs > 0 && scanned > opts.MaxScanDocs {
				return nil, nil, query.ErrScanLimitExceeded
			}
			arena.Reset()
			row, orderVals, matched, err := evalDoc(id, rawDoc)
			if err != nil {
				return nil, nil, err
			}
			if !matched {
				continue
			}
			rowBytes := int64(len(row.ID)) + 64
			for _, v := range row.Values {
				rowBytes += query.ValueApproxBytes(v)
			}
			for _, v := range orderVals {
				rowBytes += query.ValueApproxBytes(v)
			}
			memUsed += rowBytes
			if maxMem > 0 && memUsed > maxMem {
				return nil, nil, query.ErrMemoryLimitExceeded
			}
			dropRawDocArenaIfOverBudget()
			rawStart, rawEnd, hasRawDoc := appendRawDocForLockCache(rawDoc)
			staged = append(staged, selectStagedRow{row: row, orderVals: orderVals, rawStart: rawStart, rawEnd: rawEnd, hasRawDoc: hasRawDoc})
			if stopAfter > 0 && len(staged) >= stopAfter {
				stoppedEarly = true
				break
			}
		}
	} else {
		// General scan path via tx.Scan (snapshot + staged RYOW merge).
		stagedPtr, staged = acquireSelectStagedRows(0)
		if !plan.Distinct && len(plan.OrderBy) == 0 && plan.Limit > 0 && !lockSkipLocked {
			off := plan.Offset
			if off < 0 {
				off = 0
			}
			stopAfter = off + plan.Limit
		}
		visit := func(rec collections.DocumentRecord) (bool, error) {
			scanned++
			if scanned&255 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			arena.Reset()
			row, orderVals, matched, err := evalDoc(rec.ID, rec.Document)
			if err != nil {
				return false, err
			}
			if !matched {
				return true, nil
			}
			rowBytes := int64(len(row.ID)) + 64
			for _, v := range row.Values {
				rowBytes += query.ValueApproxBytes(v)
			}
			for _, v := range orderVals {
				rowBytes += query.ValueApproxBytes(v)
			}
			memUsed += rowBytes
			if maxMem > 0 && memUsed > maxMem {
				return false, query.ErrMemoryLimitExceeded
			}
			dropRawDocArenaIfOverBudget()
			rawStart, rawEnd, hasRawDoc := appendRawDocForLockCache(rec.Document)
			staged = append(staged, selectStagedRow{row: row, orderVals: orderVals, rawStart: rawStart, rawEnd: rawEnd, hasRawDoc: hasRawDoc})
			if stopAfter > 0 && len(staged) >= stopAfter {
				stoppedEarly = true
				return false, nil
			}
			return true, nil
		}
		if !sessionEval {
			truncated, err = tx.Scan(sel.From.Name, maxScan, visit)
		} else {
			// Catalog reads may reenter tx. Copy borrowed records under Scan,
			// then evaluate predicates with the mutex released. Charge the
			// buffered input and the matched output to the same memory limit.
			var records []collections.DocumentRecord
			truncated, err = tx.Scan(sel.From.Name, maxScan, func(rec collections.DocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				memUsed += int64(len(rec.ID)+len(rec.Document)) + 128
				if maxMem > 0 && memUsed > maxMem {
					return false, query.ErrMemoryLimitExceeded
				}
				records = append(records, collections.DocumentRecord{ID: append([]byte(nil), rec.ID...), Document: append([]byte(nil), rec.Document...)})
				return true, nil
			})
			if err == nil {
				for _, rec := range records {
					var more bool
					more, err = visit(rec)
					if err != nil || !more {
						break
					}
				}
			}
		}
		if err != nil {
			return nil, nil, err
		}
		if truncated && !stoppedEarly && opts.MaxScanDocs > 0 {
			return nil, nil, query.ErrScanLimitExceeded
		}
	}

	applyDistinct := func(rows []selectStagedRow) []selectStagedRow {
		if !plan.Distinct || len(rows) <= 1 {
			return rows
		}
		seen := make(map[uint64][]int, len(rows))
		deduped := rows[:0]
		for _, sr := range rows {
			h := query.HashValueTuple(sr.row.Values)
			dup := false
			for _, prevIdx := range seen[h] {
				if valueTuplesEqual(deduped[prevIdx].row.Values, sr.row.Values) {
					dup = true
					break
				}
			}
			if !dup {
				seen[h] = append(seen[h], len(deduped))
				deduped = append(deduped, sr)
			}
		}
		if len(deduped) < len(rows) {
			clear(rows[len(deduped):])
		}
		return deduped
	}

	applyOrderBy := func(rows []selectStagedRow) {
		if len(plan.OrderBy) == 0 || len(rows) <= 1 {
			return
		}
		sort.SliceStable(rows, func(i, j int) bool {
			for k, ob := range plan.OrderBy {
				cmp := query.CompareForSort(rows[i].orderVals[k], rows[j].orderVals[k], query.NullSemanticsSQL, ob.Desc, ob.NullsLast)
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
	}

	// For unbounded PK IN queries, lock in canonical bytes.Compare ascending
	// order before ORDER BY so concurrent IN (2, 1) and IN (1, 2) queries
	// never deadlock, and refresh sibling rows if any lock triggers RC refresh.
	if usedPKInFastPath && plan.Limit <= 0 && plan.Offset <= 0 {
		if lockMode != collections.RowLockModeNone {
			if tx.Isolation() == collections.IsolationReadCommitted {
				if len(staged) > 0 {
					var stackIDs [32][]byte
					var ids [][]byte
					if len(staged) <= len(stackIDs) {
						ids = stackIDs[:len(staged)]
					} else {
						var idsPtr *[][]byte
						idsPtr, ids = acquireTxSelectIDs(len(staged))
						defer releaseTxSelectIDs(idsPtr, ids)
					}
					for i := range staged {
						ids[i] = staged[i].row.ID
					}
					var (
						stackEntries [32]collections.RowLockBatchEntry
						entriesDst   []collections.RowLockBatchEntry
						entriesPtr   *[]collections.RowLockBatchEntry
					)
					if len(staged) <= len(stackEntries) {
						entriesDst = stackEntries[:0]
					} else {
						entriesPtr, entriesDst = acquireRowLockBatchEntries(len(staged))
					}
					var entries []collections.RowLockBatchEntry
					if entriesPtr != nil {
						defer func() {
							releaseRowLockBatchEntries(entriesPtr, entries)
						}()
					}
					var (
						anyRefreshed bool
						lockErr      error
					)
					entries, anyRefreshed, lockErr = tx.LockKeysForReadCommittedRefreshBatch(
						ctx,
						sel.From.Name,
						ids,
						lockMode,
						lockNoWait,
						lockSkipLocked,
						entriesDst,
					)
					if lockErr != nil {
						return nil, nil, lockErr
					}
					surviving := staged[:0]
					if !anyRefreshed {
						for i, sr := range staged {
							if !entries[i].Acquired {
								continue
							}
							recordStagedLockedReadDoc(sr)
							surviving = append(surviving, sr)
						}
					} else {
						dropRawDocArena()
						var stackRestore [16]collections.RowLockBatchEntry
						restoreEntries := stackRestore[:0]
						for i, sr := range staged {
							e := entries[i]
							if !e.Acquired {
								continue
							}
							docBytes, exists, readErr := tx.GetInto(sel.From.Name, sr.row.ID, (*pkInBufPtr)[:0])
							if cap(docBytes) <= 1<<20 {
								*pkInBufPtr = docBytes[:0]
							}
							if readErr != nil {
								tx.RestoreRowLockBatch(sel.From.Name, entries)
								return nil, nil, readErr
							}
							if !exists {
								restoreEntries = append(restoreEntries, e)
								continue
							}
							arena.Reset()
							refreshedRow, refreshedOrderVals, stillMatched, err := evalDoc(sr.row.ID, docBytes)
							if err != nil {
								tx.RestoreRowLockBatch(sel.From.Name, entries)
								return nil, nil, err
							}
							if !stillMatched {
								restoreEntries = append(restoreEntries, e)
								continue
							}
							rowBytes := int64(len(refreshedRow.ID)) + 64
							for _, v := range refreshedRow.Values {
								rowBytes += query.ValueApproxBytes(v)
							}
							for _, v := range refreshedOrderVals {
								rowBytes += query.ValueApproxBytes(v)
							}
							memUsed += rowBytes
							if maxMem > 0 && memUsed > maxMem {
								tx.RestoreRowLockBatch(sel.From.Name, entries)
								return nil, nil, query.ErrMemoryLimitExceeded
							}
							sr.row = refreshedRow
							sr.orderVals = refreshedOrderVals
							if lockMode == collections.RowLockModeUpdate && (maxMem <= 0 || int64(len(docBytes)) <= maxMem-memUsed) {
								tx.RecordLockedReadDoc(sel.From.Name, sr.row.ID, docBytes)
							}
							surviving = append(surviving, sr)
						}
						if len(restoreEntries) > 0 {
							tx.RestoreRowLockBatch(sel.From.Name, restoreEntries)
						}
					}
					clear(staged[len(surviving):])
					staged = surviving
				}
			} else {
				surviving := staged[:0]
				for _, sr := range staged {
					acquired, err := tx.LockKey(ctx, sel.From.Name, sr.row.ID, lockMode, lockNoWait, lockSkipLocked)
					if err != nil {
						return nil, nil, err
					}
					if !acquired {
						continue
					}
					surviving = append(surviving, sr)
				}
				clear(staged[len(surviving):])
				staged = surviving
			}
		}
		staged = applyDistinct(staged)
		applyOrderBy(staged)
		outRows := valChunker.allocOutRows(len(staged))
		for i, sr := range staged {
			outRows[i] = sr.row
		}
		if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
			return nil, nil, err
		}
		return cs, &query.QueryResult{
			Columns: cs.Columns,
			Rows:    outRows,
		}, nil
	}

	// DISTINCT
	staged = applyDistinct(staged)

	// ORDER BY
	applyOrderBy(staged)

	// OFFSET, LIMIT & Row Locking
	start := plan.Offset
	if start < 0 {
		start = 0
	}
	var outRows []query.Row
	if lockMode != collections.RowLockModeNone {
		if tx.Isolation() == collections.IsolationReadCommitted {
			type rowLockPrev struct {
				mode    collections.RowLockMode
				hadLock bool
			}
			survivingPtr, surviving := acquireSelectStagedRows(len(staged))
			defer func() {
				releaseSelectStagedRows(survivingPtr, surviving)
			}()
			lockMeta := make(map[string]rowLockPrev, len(staged))
			anyRefreshed := false
			lockBatch := func(candidates []selectStagedRow) error {
				for _, sr := range candidates {
					prevMode, hadLock := tx.RowLockInfo(sel.From.Name, sr.row.ID)
					acquired, refreshedDoc, refreshedExists, refreshed, err := tx.LockKeyForReadCommittedRefresh(ctx, sel.From.Name, sr.row.ID, lockMode, lockNoWait, lockSkipLocked)
					if err != nil {
						return err
					}
					if refreshed {
						// Record snapshot advancement before skipping a deleted
						// candidate (acquired=false, refreshed=true) so remaining
						// staged rows are re-read and re-evaluated.
						anyRefreshed = true
						dropRawDocArena()
					}
					if !acquired {
						continue
					}
					if refreshed || anyRefreshed {
						dropRawDocArena()
						// If this row conflicted (refreshed) or an earlier row in
						// this scan already advanced tx's snapshot (anyRefreshed),
						// re-evaluate against the latest committed row while
						// holding this row's lock so no sibling staged row keeps
						// stale values or a stale predicate result.
						docBytes, exists := refreshedDoc, refreshedExists
						if !refreshed {
							var readErr error
							docBytes, exists, readErr = tx.GetInto(sel.From.Name, sr.row.ID, nil)
							if readErr != nil {
								tx.RestoreRowLock(sel.From.Name, sr.row.ID, prevMode, hadLock)
								return readErr
							}
						}
						if !exists {
							tx.RestoreRowLock(sel.From.Name, sr.row.ID, prevMode, hadLock)
							anyRefreshed = true
							continue
						}
						arena.Reset()
						refreshedRow, refreshedOrderVals, stillMatched, err := evalDoc(sr.row.ID, docBytes)
						if err != nil {
							tx.RestoreRowLock(sel.From.Name, sr.row.ID, prevMode, hadLock)
							return err
						}
						if !stillMatched {
							tx.RestoreRowLock(sel.From.Name, sr.row.ID, prevMode, hadLock)
							anyRefreshed = true
							continue
						}
						rowBytes := int64(len(refreshedRow.ID)) + 64
						for _, v := range refreshedRow.Values {
							rowBytes += query.ValueApproxBytes(v)
						}
						for _, v := range refreshedOrderVals {
							rowBytes += query.ValueApproxBytes(v)
						}
						memUsed += rowBytes
						if maxMem > 0 && memUsed > maxMem {
							tx.RestoreRowLock(sel.From.Name, sr.row.ID, prevMode, hadLock)
							return query.ErrMemoryLimitExceeded
						}
						dropRawDocArenaIfOverBudget()
						sr.row = refreshedRow
						sr.orderVals = refreshedOrderVals
						anyRefreshed = true
						if !refreshed && lockMode == collections.RowLockModeUpdate && (maxMem <= 0 || int64(len(docBytes)) <= maxMem-memUsed) {
							tx.RecordLockedReadDoc(sel.From.Name, sr.row.ID, docBytes)
						}
					} else {
						recordStagedLockedReadDoc(sr)
					}
					lockMeta[string(sr.row.ID)] = rowLockPrev{mode: prevMode, hadLock: hadLock}
					surviving = append(surviving, sr)
					if (!anyRefreshed || len(plan.OrderBy) == 0) && !plan.Distinct && plan.Limit > 0 && len(surviving) >= start+plan.Limit {
						break
					}
				}
				return nil
			}

			if hook := testBeforeSelectForUpdateRCLock.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			if err := lockBatch(staged); err != nil {
				return nil, nil, err
			}

			// If stopAfter cut the initial scan short and refreshed candidates
			// were dropped, refill incrementally strictly after the last
			// candidate ID seen so uncontended LIMIT scans stay bounded while
			// contended scans still satisfy LIMIT when later rows match.
			if stopAfter > 0 && stoppedEarly && len(surviving) < start+plan.Limit {
				lastID := append([]byte(nil), staged[len(staged)-1].row.ID...)
				var (
					refillPtr *[]selectStagedRow
					refill    []selectStagedRow
				)
				defer func() {
					releaseSelectStagedRows(refillPtr, refill)
				}()
				for len(surviving) < start+plan.Limit {
					need := (start + plan.Limit) - len(surviving)
					if refillPtr == nil {
						refillPtr, refill = acquireSelectStagedRows(need)
					} else {
						clear(refill)
						refill = refill[:0]
					}
					refillStoppedEarly := false
					refillVisit := func(rec collections.DocumentRecord) (bool, error) {
						if bytes.Compare(rec.ID, lastID) <= 0 {
							return true, nil
						}
						scanned++
						if scanned&255 == 0 {
							if err := ctx.Err(); err != nil {
								return false, err
							}
						}
						arena.Reset()
						row, orderVals, matched, err := evalDoc(rec.ID, rec.Document)
						if err != nil {
							return false, err
						}
						if !matched {
							return true, nil
						}
						rowBytes := int64(len(row.ID)) + 64
						for _, v := range row.Values {
							rowBytes += query.ValueApproxBytes(v)
						}
						for _, v := range orderVals {
							rowBytes += query.ValueApproxBytes(v)
						}
						memUsed += rowBytes
						if maxMem > 0 && memUsed > maxMem {
							return false, query.ErrMemoryLimitExceeded
						}
						dropRawDocArenaIfOverBudget()
						rawStart, rawEnd, hasRawDoc := appendRawDocForLockCache(rec.Document)
						refill = append(refill, selectStagedRow{row: row, orderVals: orderVals, rawStart: rawStart, rawEnd: rawEnd, hasRawDoc: hasRawDoc})
						if len(refill) >= need {
							refillStoppedEarly = true
							return false, nil
						}
						return true, nil
					}
					var refillTrunc bool
					var refillErr error
					if !sessionEval {
						refillTrunc, refillErr = tx.Scan(sel.From.Name, maxScan, refillVisit)
					} else {
						var records []collections.DocumentRecord
						refillTrunc, refillErr = tx.Scan(sel.From.Name, maxScan, func(rec collections.DocumentRecord) (bool, error) {
							if err := ctx.Err(); err != nil {
								return false, err
							}
							if bytes.Compare(rec.ID, lastID) <= 0 {
								return true, nil
							}
							memUsed += int64(len(rec.ID)+len(rec.Document)) + 128
							if maxMem > 0 && memUsed > maxMem {
								return false, query.ErrMemoryLimitExceeded
							}
							records = append(records, collections.DocumentRecord{ID: append([]byte(nil), rec.ID...), Document: append([]byte(nil), rec.Document...)})
							return true, nil
						})
						if refillErr == nil {
							for _, rec := range records {
								more, vErr := refillVisit(rec)
								if vErr != nil || !more {
									refillErr = vErr
									break
								}
							}
						}
					}
					if refillErr != nil {
						return nil, nil, refillErr
					}
					if refillTrunc && !refillStoppedEarly && opts.MaxScanDocs > 0 {
						return nil, nil, query.ErrScanLimitExceeded
					}
					if len(refill) == 0 {
						break
					}
					lastID = append(lastID[:0], refill[len(refill)-1].row.ID...)
					if err := lockBatch(refill); err != nil {
						return nil, nil, err
					}
					if !refillStoppedEarly {
						break
					}
				}
			}

			if anyRefreshed {
				surviving = applyDistinct(surviving)
				applyOrderBy(surviving)
			}
			if start > len(surviving) {
				start = len(surviving)
			}
			keptRows := surviving
			if plan.Limit > 0 && len(keptRows) > start+plan.Limit {
				keptRows = keptRows[:start+plan.Limit]
			}
			outSlice := keptRows[start:]
			outRows = valChunker.allocOutRows(len(outSlice))
			for i, sr := range outSlice {
				outRows[i] = sr.row
			}
			// Release any newly acquired locks (and lock-only read tracking) on
			// candidates discarded by LIMIT or DISTINCT after refresh, while
			// keeping locks on qualifying rows consumed by OFFSET.
			if len(lockMeta) > len(keptRows) {
				kept := make(map[string]struct{}, len(keptRows))
				for _, sr := range keptRows {
					kept[string(sr.row.ID)] = struct{}{}
				}
				for idKey, pm := range lockMeta {
					if _, ok := kept[idKey]; !ok {
						tx.RestoreRowLock(sel.From.Name, []byte(idKey), pm.mode, pm.hadLock)
					}
				}
			}
		} else {
			outRows = valChunker.allocOutRowsCap(len(staged))
			skippedOffset := 0
			for _, sr := range staged {
				acquired, err := tx.LockKey(ctx, sel.From.Name, sr.row.ID, lockMode, lockNoWait, lockSkipLocked)
				if err != nil {
					return nil, nil, err
				}
				if !acquired {
					continue
				}
				if skippedOffset < start {
					skippedOffset++
					continue
				}
				outRows = append(outRows, sr.row)
				if plan.Limit > 0 && len(outRows) >= plan.Limit {
					break
				}
			}
		}
	} else {
		if start > len(staged) {
			start = len(staged)
		}
		outSlice := staged[start:]
		if plan.Limit > 0 && len(outSlice) > plan.Limit {
			outSlice = outSlice[:plan.Limit]
		}
		outRows = valChunker.allocOutRows(len(outSlice))
		for i, sr := range outSlice {
			outRows[i] = sr.row
		}
	}
	if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
		return nil, nil, err
	}

	return cs, &query.QueryResult{
		Columns: cs.Columns,
		Rows:    outRows,
	}, nil
}

func sqlToCollectionsRowLockMode(m RowLockMode) collections.RowLockMode {
	switch m {
	case RowLockUpdate:
		return collections.RowLockModeUpdate
	case RowLockNoKeyUpdate:
		return collections.RowLockModeNoKeyUpdate
	case RowLockShare:
		return collections.RowLockModeShare
	case RowLockKeyShare:
		return collections.RowLockModeKeyShare
	default:
		return collections.RowLockModeNone
	}
}

func checkTxResultSize(rows []query.Row, maxResultBytes int64) error {
	if maxResultBytes <= 0 {
		return nil
	}
	var resultBytes int64
	for _, r := range rows {
		resultBytes += int64(len(r.ID))
		for _, v := range r.Values {
			resultBytes += query.ValueApproxBytes(v)
		}
		if resultBytes > maxResultBytes {
			return query.ErrResultSizeExceeded
		}
	}
	return nil
}

type txAggAccum struct {
	op       query.AggOp
	count    int64
	sumInt   int64
	sumBig   *big.Int
	sumFloat float64
	hasFloat bool
	hasVal   bool
	best     query.Value
	distinct map[uint64][]query.Value
}

func (a *txAggAccum) add(v query.Value, memUsed *int64, maxMem int64) error {
	switch a.op {
	case query.AggCountStar:
		a.count++
	case query.AggCount:
		if !v.IsNullOrMissing() {
			a.count++
		}
	case query.AggCountDistinct:
		if v.IsNullOrMissing() {
			return nil
		}
		if a.distinct == nil {
			a.distinct = make(map[uint64][]query.Value, 8)
		}
		h := query.HashValue(v)
		for _, prev := range a.distinct[h] {
			if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
				return nil
			}
		}
		owned := query.CloneValueOwned(v)
		if memUsed != nil {
			*memUsed += query.ValueApproxBytes(owned) + 64
			if maxMem > 0 && *memUsed > maxMem {
				return query.ErrMemoryLimitExceeded
			}
		}
		a.distinct[h] = append(a.distinct[h], owned)
		a.count++
	case query.AggSum, query.AggAvg:
		if v.IsNullOrMissing() {
			return nil
		}
		switch v.Kind {
		case query.KindInt64, query.KindDateTime:
			a.count++
			a.hasVal = true
			if a.hasFloat {
				a.sumFloat += float64(v.I64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
			} else {
				sum, err := checkedAddInt64(a.sumInt, v.I64, "")
				if err != nil {
					a.sumBig = big.NewInt(a.sumInt)
					a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
				} else {
					a.sumInt = sum
				}
			}
		case query.KindUint64:
			a.count++
			a.hasVal = true
			if a.hasFloat {
				a.sumFloat += float64(v.U64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			} else if v.U64 <= math.MaxInt64 {
				sum, err := checkedAddInt64(a.sumInt, int64(v.U64), "")
				if err != nil {
					a.sumBig = big.NewInt(a.sumInt)
					a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
				} else {
					a.sumInt = sum
				}
			} else {
				a.sumBig = big.NewInt(a.sumInt)
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			}
		case query.KindFloat64:
			if math.IsNaN(v.F64) {
				return nil
			}
			a.count++
			a.hasVal = true
			if !a.hasFloat {
				a.hasFloat = true
				if a.sumBig != nil {
					f, _ := new(big.Float).SetInt(a.sumBig).Float64()
					a.sumFloat = f
					a.sumBig = nil
				} else {
					a.sumFloat = float64(a.sumInt)
				}
			}
			a.sumFloat += v.F64
		}
	case query.AggMin:
		if v.IsNullOrMissing() || (v.Kind == query.KindFloat64 && math.IsNaN(v.F64)) {
			return nil
		}
		if !a.hasVal {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.hasVal = true
			a.best = owned
			return nil
		}
		if cmp, ok := query.CompareValues(v, a.best, query.NullSemanticsSQL); ok && cmp < 0 {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned) - query.ValueApproxBytes(a.best)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.best = owned
		}
	case query.AggMax:
		if v.IsNullOrMissing() || (v.Kind == query.KindFloat64 && math.IsNaN(v.F64)) {
			return nil
		}
		if !a.hasVal {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.hasVal = true
			a.best = owned
			return nil
		}
		if cmp, ok := query.CompareValues(v, a.best, query.NullSemanticsSQL); ok && cmp > 0 {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned) - query.ValueApproxBytes(a.best)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.best = owned
		}
	case query.AggFirst:
		if a.hasVal || v.IsNullOrMissing() {
			return nil
		}
		if memUsed != nil {
			addBytes := query.ValueApproxBytes(v)
			if maxMem > 0 && *memUsed+addBytes > maxMem {
				return query.ErrMemoryLimitExceeded
			}
			*memUsed += addBytes
		}
		a.hasVal = true
		a.best = query.CloneValueOwned(v)
	}
	return nil
}

func (a *txAggAccum) result() query.Value {
	switch a.op {
	case query.AggCountStar, query.AggCount, query.AggCountDistinct:
		return query.Int64Value(a.count)
	case query.AggSum:
		if !a.hasVal {
			return query.NullValue()
		}
		if a.hasFloat {
			return query.Float64Value(a.sumFloat)
		}
		if a.sumBig != nil {
			if a.sumBig.IsInt64() {
				return query.Int64Value(a.sumBig.Int64())
			}
			if a.sumBig.IsUint64() {
				return query.Uint64Value(a.sumBig.Uint64())
			}
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f)
		}
		return query.Int64Value(a.sumInt)
	case query.AggAvg:
		if a.count == 0 {
			return query.NullValue()
		}
		if a.hasFloat {
			return query.Float64Value(a.sumFloat / float64(a.count))
		}
		if a.sumBig != nil {
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f / float64(a.count))
		}
		return query.Float64Value(float64(a.sumInt) / float64(a.count))
	case query.AggMin, query.AggMax, query.AggFirst:
		if !a.hasVal {
			return query.NullValue()
		}
		return a.best
	default:
		return query.NullValue()
	}
}

func executeGroupedSelectInTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	txMeta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	tableName string,
	plan query.QueryPlan,
	qParams []query.Value,
	resolveDocSlot func(string) int,
	pathsPtr *[]string,
	needsDocPtr *bool,
	compiledFilter *query.CompiledExpr,
	docFmt collections.DocumentFormat,
	opts query.QueryOptions,
	maxMem int64,
) (*query.QueryResult, error) {
	gb := plan.GroupBy
	compiledKeys := make([]*query.CompiledExpr, len(gb.Keys))
	for i, k := range gb.Keys {
		var err error
		compiledKeys[i], err = query.CompileExpr(k.Expr, resolveDocSlot, qParams)
		if err != nil {
			return nil, err
		}
	}
	compiledAggArgs := make([]*query.CompiledExpr, len(gb.Aggs))
	for i, ag := range gb.Aggs {
		if ag.Expr != nil {
			var err error
			compiledAggArgs[i], err = query.CompileExpr(ag.Expr, resolveDocSlot, qParams)
			if err != nil {
				return nil, err
			}
		}
	}

	// Build post-group slot map (keys followed by aggs).
	groupSlot := make(map[string]int, len(gb.Keys)+len(gb.Aggs))
	for i, k := range gb.Keys {
		groupSlot[k.Name] = i
	}
	for i, ag := range gb.Aggs {
		groupSlot[ag.Name] = len(gb.Keys) + i
	}
	resolveGroupSlot := func(name string) int {
		if idx, ok := groupSlot[name]; ok {
			return idx
		}
		return -1
	}

	var compiledHaving *query.CompiledExpr
	if plan.Having != nil {
		var err error
		compiledHaving, err = query.CompileExpr(plan.Having, resolveGroupSlot, qParams)
		if err != nil {
			return nil, err
		}
	}
	compiledProj := make([]*query.CompiledExpr, len(plan.PostProject))
	for i, ne := range plan.PostProject {
		var err error
		compiledProj[i], err = query.CompileExpr(ne.Expr, resolveGroupSlot, qParams)
		if err != nil {
			return nil, err
		}
	}
	compiledOrder := make([]*query.CompiledExpr, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		expr := ob.Expr
		if expr == nil && ob.Field != "" {
			expr = query.Field(ob.Field)
		}
		var err error
		compiledOrder[i], err = query.CompileExpr(expr, resolveGroupSlot, qParams)
		if err != nil {
			return nil, err
		}
	}

	paths := *pathsPtr
	var proj *collections.RowFieldProjector
	if len(paths) > 0 && col != nil {
		var err error
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer func() { _ = proj.Close() }()
	}

	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	if docFmt == collections.DocumentFormatTemplateV1 && needsDocPtr != nil && *needsDocPtr && col != nil {
		var matErr error
		mat, matErr = col.NewStoredDocumentJSONMaterializer()
		if matErr != nil {
			return nil, matErr
		}
	}

	arena := query.NewByteArena(maxMem)
	defer arena.Release()

	type groupState struct {
		keys []query.Value
		aggs []txAggAccum
	}
	var groups []*groupState
	buckets := make(map[uint64][]int)

	newGroup := func(keys []query.Value) *groupState {
		aggs := make([]txAggAccum, len(gb.Aggs))
		for i, ag := range gb.Aggs {
			aggs[i].op = ag.Op
		}
		ownedKeys := make([]query.Value, len(keys))
		for i, kv := range keys {
			ownedKeys[i] = query.CloneValueOwned(kv)
		}
		return &groupState{keys: ownedKeys, aggs: aggs}
	}

	scalars := make([]collections.ProjectedScalar, len(paths))
	tuple := make([]query.Value, len(paths))
	keyBuf := make([]query.Value, len(gb.Keys))

	maxScan := math.MaxInt
	if opts.MaxScanDocs > 0 && opts.MaxScanDocs < int64(maxScan) {
		maxScan = int(opts.MaxScanDocs)
	}

	var memUsed int64
	var scanned int64
	truncated, err := tx.Scan(tableName, maxScan, func(rec collections.DocumentRecord) (bool, error) {
		scanned++
		if scanned&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		arena.Reset()
		rowDoc := rec.Document
		rowFmt := docFmt
		rowMat := mat
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, tableName, rec.ID); ok {
				rowDoc = stagedRaw
				rowFmt = collections.DocumentFormatJSON
				rowMat = nil
				if len(paths) > 0 {
					if err := extractJSONFieldsForTx(stagedRaw, paths, txMeta.Options.RowSchema, tuple); err != nil {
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
			} else if len(paths) > 0 {
				if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, txMeta.Options.RowSchema, tuple); err != nil {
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
		} else if len(paths) > 0 {
			if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, txMeta.Options.RowSchema, tuple); err != nil {
				return false, err
			}
		}
		meta := query.RowMeta{
			ID:        rec.ID,
			Document:  rowDoc,
			DocFormat: rowFmt,
			Mat:       rowMat,
		}
		if compiledFilter != nil {
			ok, err := compiledFilter.EvalBool(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return false, err
			}
			if !ok {
				return true, nil
			}
		}
		for i, ke := range compiledKeys {
			kv, err := ke.Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return false, err
			}
			if kv.Kind == query.KindMissing {
				kv = query.NullValue()
			}
			keyBuf[i] = kv
		}

		h := query.HashValueTuple(keyBuf)
		var gs *groupState
		for _, idx := range buckets[h] {
			if valueTuplesEqual(groups[idx].keys, keyBuf) {
				gs = groups[idx]
				break
			}
		}
		if gs == nil {
			groupBytes := int64(128) + int64(len(gb.Keys))*32 + int64(len(gb.Aggs))*96
			for _, kv := range keyBuf {
				groupBytes += query.ValueApproxBytes(kv)
			}
			memUsed += groupBytes
			if maxMem > 0 && memUsed > maxMem {
				return false, query.ErrMemoryLimitExceeded
			}
			gs = newGroup(keyBuf)
			buckets[h] = append(buckets[h], len(groups))
			groups = append(groups, gs)
		}
		for i, ag := range gb.Aggs {
			if ag.Op == query.AggCountStar {
				if err := gs.aggs[i].add(query.NullValue(), &memUsed, maxMem); err != nil {
					return false, err
				}
				continue
			}
			av, err := compiledAggArgs[i].Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return false, err
			}
			if err := gs.aggs[i].add(av, &memUsed, maxMem); err != nil {
				return false, err
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated && opts.MaxScanDocs > 0 {
		return nil, query.ErrScanLimitExceeded
	}

	// Ungrouped aggregate on empty input produces 1 row (SQL semantics: COUNT(*)=0, SUM=NULL).
	if len(groups) == 0 && len(gb.Keys) == 0 {
		groups = append(groups, newGroup(nil))
	}

	type stagedRow struct {
		row       query.Row
		orderVals []query.Value
	}
	staged := make([]stagedRow, 0, len(groups))
	grpTuple := make([]query.Value, len(gb.Keys)+len(gb.Aggs))
	var emptyMeta query.RowMeta

	for _, gs := range groups {
		arena.Reset()
		copy(grpTuple, gs.keys)
		for i := range gs.aggs {
			grpTuple[len(gb.Keys)+i] = gs.aggs[i].result()
		}
		if compiledHaving != nil {
			ok, err := compiledHaving.EvalBool(grpTuple, emptyMeta, arena, query.NullSemanticsSQL)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		vals := make([]query.Value, len(compiledProj))
		for i, ce := range compiledProj {
			v, err := ce.Eval(grpTuple, emptyMeta, arena, query.NullSemanticsSQL)
			if err != nil {
				return nil, err
			}
			vals[i] = query.CloneValueOwned(v)
		}
		var orderVals []query.Value
		if len(compiledOrder) > 0 {
			orderVals = make([]query.Value, len(compiledOrder))
			for i, ce := range compiledOrder {
				v, err := ce.Eval(grpTuple, emptyMeta, arena, query.NullSemanticsSQL)
				if err != nil {
					return nil, err
				}
				orderVals[i] = query.CloneValueOwned(v)
			}
		}
		outBytes := int64(64)
		for _, v := range vals {
			outBytes += query.ValueApproxBytes(v)
		}
		for _, v := range orderVals {
			outBytes += query.ValueApproxBytes(v)
		}
		memUsed += outBytes
		if maxMem > 0 && memUsed > maxMem {
			return nil, query.ErrMemoryLimitExceeded
		}
		staged = append(staged, stagedRow{
			row:       query.Row{Values: vals},
			orderVals: orderVals,
		})
	}

	if plan.Distinct && len(staged) > 1 {
		seen := make(map[uint64][]int, len(staged))
		deduped := staged[:0]
		for _, sr := range staged {
			h := query.HashValueTuple(sr.row.Values)
			dup := false
			for _, prevIdx := range seen[h] {
				if valueTuplesEqual(deduped[prevIdx].row.Values, sr.row.Values) {
					dup = true
					break
				}
			}
			if !dup {
				seen[h] = append(seen[h], len(deduped))
				deduped = append(deduped, sr)
			}
		}
		staged = deduped
	}

	if len(plan.OrderBy) > 0 && len(staged) > 1 {
		sort.SliceStable(staged, func(i, j int) bool {
			for k, ob := range plan.OrderBy {
				cmp := query.CompareForSort(staged[i].orderVals[k], staged[j].orderVals[k], query.NullSemanticsSQL, ob.Desc, ob.NullsLast)
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
	}

	start := plan.Offset
	if start < 0 {
		start = 0
	}
	if start > len(staged) {
		start = len(staged)
	}
	staged = staged[start:]
	if plan.Limit > 0 && len(staged) > plan.Limit {
		staged = staged[:plan.Limit]
	}

	outRows := make([]query.Row, len(staged))
	for i, sr := range staged {
		outRows[i] = sr.row
	}
	if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
		return nil, err
	}
	return &query.QueryResult{Rows: outRows}, nil
}

func valueTuplesEqual(a, b []query.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !query.ValuesEqualForGroup(a[i], b[i], query.NullSemanticsSQL) {
			return false
		}
	}
	return true
}
