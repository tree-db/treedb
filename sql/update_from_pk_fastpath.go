package sql

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// multiDMLPointLoader loads only the target rows matching the given document IDs,
// preserving RYOW/MVCC visibility when called inside a transaction.
type multiDMLPointLoader func(
	ctx context.Context,
	col *collections.Collection,
	name, alias string,
	ids [][]byte,
	budget *memBudget,
) (*memTable, error)

type multiDMLPointLoaderCtxKey struct{}

// withMultiDMLPointLoader attaches an optional point-lookup target loader to ctx
// for evalMultiDMLJoin.
func withMultiDMLPointLoader(ctx context.Context, loader multiDMLPointLoader) context.Context {
	if loader == nil {
		return ctx
	}
	return context.WithValue(ctx, multiDMLPointLoaderCtxKey{}, loader)
}

func multiDMLPointLoaderFromCtx(ctx context.Context) multiDMLPointLoader {
	if ctx == nil {
		return nil
	}
	loader, _ := ctx.Value(multiDMLPointLoaderCtxKey{}).(multiDMLPointLoader)
	return loader
}

type multiDMLSkipRCLockCtxKey struct{}

// withMultiDMLSkipRCLock opts out of READ COMMITTED pessimistic row locking
// inside the multi-DML point loader (for example, when commutative delta rebase
// handles conflicts at commit time).
func withMultiDMLSkipRCLock(ctx context.Context) context.Context {
	return context.WithValue(ctx, multiDMLSkipRCLockCtxKey{}, true)
}

func multiDMLSkipRCLockFromCtx(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	skip, _ := ctx.Value(multiDMLSkipRCLockCtxKey{}).(bool)
	return skip
}

type multiDMLOmitDocCtxKey struct{}

// withMultiDMLOmitDoc marks ctx so multi-DML target loaders may omit
// materializing the hidden synthetic _doc JSON column when the statement is
// proven not to reference _doc.
func withMultiDMLOmitDoc(ctx context.Context) context.Context {
	return context.WithValue(ctx, multiDMLOmitDocCtxKey{}, true)
}

func multiDMLOmitDocFromCtx(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	omit, _ := ctx.Value(multiDMLOmitDocCtxKey{}).(bool)
	return omit
}

type multiDMLCaptureRawDocsCtxKey struct{}

// withMultiDMLCaptureRawDocs opts into best-effort raw document capture inside
// multi-DML point loaders so callers such as READ COMMITTED delta-rebase
// staging can reuse already-loaded view bytes without issuing a second
// tx.Get per row.
func withMultiDMLCaptureRawDocs(ctx context.Context) context.Context {
	return context.WithValue(ctx, multiDMLCaptureRawDocsCtxKey{}, true)
}

func multiDMLCaptureRawDocsFromCtx(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	capture, _ := ctx.Value(multiDMLCaptureRawDocsCtxKey{}).(bool)
	return capture
}

func shouldRCLockDML(ctx context.Context, tx *collections.Transaction, table string) bool {
	return tx != nil &&
		tx.Isolation() == collections.IsolationReadCommitted &&
		!tx.IsStagedCreated(table) &&
		!multiDMLSkipRCLockFromCtx(ctx)
}

const rowLockBatchEntriesPoolMaxCap = 8192

var rowLockBatchEntriesPool = sync.Pool{
	New: func() any {
		s := make([]collections.RowLockBatchEntry, 0, 64)
		return &s
	},
}

func acquireRowLockBatchEntries(minCap int) (*[]collections.RowLockBatchEntry, []collections.RowLockBatchEntry) {
	if minCap <= 0 {
		return nil, nil
	}
	if minCap > rowLockBatchEntriesPoolMaxCap {
		return nil, make([]collections.RowLockBatchEntry, 0, minCap)
	}
	ptr := rowLockBatchEntriesPool.Get().(*[]collections.RowLockBatchEntry)
	s := *ptr
	if cap(s) < minCap {
		allocCap := 64
		for allocCap < minCap {
			allocCap <<= 1
		}
		if allocCap > rowLockBatchEntriesPoolMaxCap {
			allocCap = rowLockBatchEntriesPoolMaxCap
		}
		s = make([]collections.RowLockBatchEntry, 0, allocCap)
		*ptr = s[:0]
	} else {
		s = s[:0]
	}
	return ptr, s
}

func releaseRowLockBatchEntries(ptr *[]collections.RowLockBatchEntry, s []collections.RowLockBatchEntry) {
	if ptr == nil {
		if cap(s) > 0 {
			clear(s[:cap(s)])
		}
		return
	}
	old := *ptr
	if cap(old) > 0 {
		clear(old[:cap(old)])
	}
	if cap(s) > 0 {
		clear(s[:cap(s)])
	}
	if cap(s) > 0 && cap(s) <= rowLockBatchEntriesPoolMaxCap {
		*ptr = s[:0]
		rowLockBatchEntriesPool.Put(ptr)
		return
	}
	if cap(old) > 0 && cap(old) <= rowLockBatchEntriesPoolMaxCap {
		*ptr = old[:0]
		rowLockBatchEntriesPool.Put(ptr)
		return
	}
	*ptr = nil
}

// stmtRowLockTracker records row locks newly touched by a single SQL DML
// statement under READ COMMITTED so mid-statement errors, predicate re-checks,
// and deadlock-free join restarts restore only locks acquired by this statement
// while preserving locks held from earlier statements in the same transaction.
type stmtRowLockTracker struct {
	tx             *collections.Transaction
	table          string
	records        []collections.RowLockBatchEntry
	recordsPoolPtr *[]collections.RowLockBatchEntry
	buf            [8]collections.RowLockBatchEntry
	seen           map[string]int
	sorted         bool
}

func (t *stmtRowLockTracker) init(tx *collections.Transaction, table string) {
	if t.recordsPoolPtr != nil {
		t.release()
	}
	t.tx = tx
	t.table = table
	t.records = t.buf[:0]
	t.recordsPoolPtr = nil
	t.seen = nil
	t.sorted = true
}

func (t *stmtRowLockTracker) releasePooledRecordsIfDetached() {
	if t.recordsPoolPtr == nil {
		return
	}
	old := *t.recordsPoolPtr
	if cap(t.records) != cap(old) {
		ptr := t.recordsPoolPtr
		t.recordsPoolPtr = nil
		releaseRowLockBatchEntries(ptr, old)
	}
}

func (t *stmtRowLockTracker) release() {
	if t == nil {
		return
	}
	if t.recordsPoolPtr != nil {
		ptr := t.recordsPoolPtr
		rec := t.records
		t.recordsPoolPtr = nil
		t.records = t.buf[:0]
		releaseRowLockBatchEntries(ptr, rec)
	} else if len(t.records) > 0 {
		clear(t.records)
		t.records = t.buf[:0]
	}
	t.seen = nil
	t.sorted = true
}

func (t *stmtRowLockTracker) len() int {
	return len(t.records)
}

func (t *stmtRowLockTracker) indexOf(id []byte) int {
	n := len(t.records)
	if n == 0 {
		return -1
	}
	if t.sorted || n == 1 {
		if bytes.Compare(t.records[n-1].ID, id) < 0 {
			return -1
		}
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			cmp := bytes.Compare(t.records[mid].ID, id)
			if cmp < 0 {
				lo = mid + 1
			} else if cmp > 0 {
				hi = mid
			} else {
				return mid
			}
		}
		return -1
	}
	if t.seen == nil && n > len(t.buf) {
		t.seen = make(map[string]int, n*2)
		for i := range t.records {
			t.seen[string(t.records[i].ID)] = i
		}
	}
	if t.seen != nil {
		if idx, ok := t.seen[string(id)]; ok {
			return idx
		}
		return -1
	}
	for i := range t.records {
		if bytes.Equal(t.records[i].ID, id) {
			return i
		}
	}
	return -1
}

func (t *stmtRowLockTracker) hasLocked(id []byte) bool {
	return t.indexOf(id) >= 0
}

func (t *stmtRowLockTracker) record(id []byte, prevMode collections.RowLockMode, hadLock bool) {
	n := len(t.records)
	if n == 0 {
		t.records = append(t.records, collections.RowLockBatchEntry{
			ID:       id,
			PrevMode: prevMode,
			HadLock:  hadLock,
			Acquired: true,
		})
		t.releasePooledRecordsIfDetached()
		t.sorted = true
		t.seen = nil
		return
	}
	if t.sorted {
		cmp := bytes.Compare(t.records[n-1].ID, id)
		if cmp < 0 {
			t.records = append(t.records, collections.RowLockBatchEntry{
				ID:       id,
				PrevMode: prevMode,
				HadLock:  hadLock,
				Acquired: true,
			})
			t.releasePooledRecordsIfDetached()
			return
		}
		if cmp == 0 || t.indexOf(id) >= 0 {
			return
		}
		t.records = append(t.records, collections.RowLockBatchEntry{
			ID:       id,
			PrevMode: prevMode,
			HadLock:  hadLock,
			Acquired: true,
		})
		t.releasePooledRecordsIfDetached()
		t.sorted = false
		return
	}
	if t.indexOf(id) >= 0 {
		return
	}
	idx := len(t.records)
	t.records = append(t.records, collections.RowLockBatchEntry{
		ID:       id,
		PrevMode: prevMode,
		HadLock:  hadLock,
		Acquired: true,
	})
	t.releasePooledRecordsIfDetached()
	if t.seen != nil {
		t.seen[string(id)] = idx
	}
}

func isStrictlySortedNonEmptyIDs(ids [][]byte) bool {
	if len(ids) == 0 || len(ids[0]) == 0 {
		return false
	}
	for i := 1; i < len(ids); i++ {
		if len(ids[i]) == 0 || bytes.Compare(ids[i-1], ids[i]) >= 0 {
			return false
		}
	}
	return true
}

func (t *stmtRowLockTracker) lockIDsSorted(ctx context.Context, ids [][]byte) (sortedLive [][]byte, anyRefreshed bool, err error) {
	if len(ids) == 0 {
		return nil, false, nil
	}
	var uniqueIDs [][]byte
	if isStrictlySortedNonEmptyIDs(ids) {
		uniqueIDs = ids
	} else {
		var stackIDs [8][]byte
		var buf [][]byte
		if len(ids) <= len(stackIDs) {
			buf = stackIDs[:0]
		} else {
			buf = make([][]byte, 0, len(ids))
		}
		for _, id := range ids {
			if len(id) > 0 {
				buf = append(buf, id)
			}
		}
		if len(buf) == 0 {
			return nil, false, nil
		}
		if len(buf) > 1 {
			slices.SortFunc(buf, bytes.Compare)
			w := 1
			for i := 1; i < len(buf); i++ {
				if !bytes.Equal(buf[w-1], buf[i]) {
					buf[w] = buf[i]
					w++
				}
			}
			buf = buf[:w]
		}
		if len(ids) <= len(stackIDs) {
			// Copy escaping return slice only when needed; uniqueIDs on stack is
			// fine for batch locking, and we allocate live below if returned.
			owned := make([][]byte, len(buf))
			copy(owned, buf)
			uniqueIDs = owned
		} else {
			uniqueIDs = buf
		}
	}

	if len(t.records) == 0 {
		dst := t.records[:0]
		var pooledPtr *[]collections.RowLockBatchEntry
		if cap(dst) < len(uniqueIDs) && len(uniqueIDs) > 32 {
			if t.recordsPoolPtr != nil {
				oldPtr := t.recordsPoolPtr
				oldRec := t.records
				t.recordsPoolPtr = nil
				t.records = t.buf[:0]
				releaseRowLockBatchEntries(oldPtr, oldRec)
			}
			pooledPtr, dst = acquireRowLockBatchEntries(len(uniqueIDs))
		}
		entries, refreshed, lErr := t.tx.LockKeysForReadCommittedRefreshBatch(
			ctx,
			t.table,
			uniqueIDs,
			collections.RowLockModeUpdate,
			false,
			false,
			dst,
		)
		if lErr != nil {
			if pooledPtr != nil {
				releaseRowLockBatchEntries(pooledPtr, entries)
			}
			return nil, false, lErr
		}
		if pooledPtr != nil {
			if cap(entries) == cap(*pooledPtr) {
				t.recordsPoolPtr = pooledPtr
			} else {
				releaseRowLockBatchEntries(pooledPtr, *pooledPtr)
			}
		} else if t.recordsPoolPtr != nil && cap(entries) != cap(*t.recordsPoolPtr) {
			oldPtr := t.recordsPoolPtr
			t.recordsPoolPtr = nil
			releaseRowLockBatchEntries(oldPtr, *oldPtr)
		}
		allAcquired := true
		acquiredCount := 0
		for i := range entries {
			if entries[i].Acquired {
				acquiredCount++
			} else {
				allAcquired = false
			}
		}
		if allAcquired {
			t.records = entries
			t.sorted = true
			t.seen = nil
			return uniqueIDs, refreshed, nil
		}
		if acquiredCount == 0 {
			clear(entries)
			t.records = entries[:0]
			t.sorted = true
			t.seen = nil
			return nil, refreshed, nil
		}
		live := make([][]byte, 0, acquiredCount)
		w := 0
		for i := range entries {
			if !entries[i].Acquired {
				continue
			}
			entries[w] = entries[i]
			w++
			live = append(live, entries[i].ID)
		}
		clear(entries[w:])
		t.records = entries[:w]
		t.sorted = true
		t.seen = nil
		return live, refreshed, nil
	}

	var (
		stackEntries [16]collections.RowLockBatchEntry
		entriesDst   []collections.RowLockBatchEntry
		entriesPtr   *[]collections.RowLockBatchEntry
	)
	if len(uniqueIDs) <= len(stackEntries) {
		entriesDst = stackEntries[:0]
	} else {
		entriesPtr, entriesDst = acquireRowLockBatchEntries(len(uniqueIDs))
	}
	var entries []collections.RowLockBatchEntry
	if entriesPtr != nil {
		defer func() {
			releaseRowLockBatchEntries(entriesPtr, entries)
		}()
	}
	var refreshed bool
	var lErr error
	entries, refreshed, lErr = t.tx.LockKeysForReadCommittedRefreshBatch(
		ctx,
		t.table,
		uniqueIDs,
		collections.RowLockModeUpdate,
		false,
		false,
		entriesDst,
	)
	if lErr != nil {
		return nil, false, lErr
	}

	allAcquired := true
	acquiredCount := 0
	for i := range entries {
		if entries[i].Acquired {
			acquiredCount++
		} else {
			allAcquired = false
		}
	}
	if acquiredCount == 0 {
		return nil, refreshed, nil
	}

	var live [][]byte
	if allAcquired {
		live = uniqueIDs
	} else {
		live = make([][]byte, 0, acquiredCount)
		for i := range entries {
			if entries[i].Acquired {
				live = append(live, entries[i].ID)
			}
		}
	}

	if !t.sorted {
		for i := range entries {
			if entries[i].Acquired {
				t.record(entries[i].ID, entries[i].PrevMode, entries[i].HadLock)
			}
		}
		return live, refreshed, nil
	}

	// Fast append when all newly locked IDs are strictly greater than t.records[last].
	oldLen := len(t.records)
	firstAcqIdx := 0
	for firstAcqIdx < len(entries) && !entries[firstAcqIdx].Acquired {
		firstAcqIdx++
	}
	if bytes.Compare(t.records[oldLen-1].ID, entries[firstAcqIdx].ID) < 0 {
		for i := firstAcqIdx; i < len(entries); i++ {
			if entries[i].Acquired {
				t.records = append(t.records, entries[i])
			}
		}
		t.releasePooledRecordsIfDetached()
		return live, refreshed, nil
	}

	// Two-pointer count + backwards in-place merge preserving existing PrevMode/HadLock
	// and maintaining t.sorted = true with zero string/map allocations.
	i, j := 0, firstAcqIdx
	newCount := 0
	for j < len(entries) {
		if !entries[j].Acquired {
			j++
			continue
		}
		for i < oldLen && bytes.Compare(t.records[i].ID, entries[j].ID) < 0 {
			i++
		}
		if i < oldLen && bytes.Equal(t.records[i].ID, entries[j].ID) {
			i++
			j++
			continue
		}
		newCount++
		j++
	}
	if newCount == 0 {
		return live, refreshed, nil
	}
	if cap(t.records)-oldLen >= newCount {
		t.records = t.records[:oldLen+newCount]
	} else {
		newCap := oldLen * 2
		if newCap < oldLen+newCount {
			newCap = oldLen + newCount
		}
		grown := make([]collections.RowLockBatchEntry, oldLen+newCount, newCap)
		copy(grown, t.records)
		if t.recordsPoolPtr != nil {
			oldPtr := t.recordsPoolPtr
			oldRec := t.records
			t.recordsPoolPtr = nil
			releaseRowLockBatchEntries(oldPtr, oldRec)
		}
		t.records = grown
	}
	i = oldLen - 1
	j = len(entries) - 1
	w := oldLen + newCount - 1
	for j >= 0 && w > i {
		if !entries[j].Acquired {
			j--
			continue
		}
		if i >= 0 {
			cmp := bytes.Compare(t.records[i].ID, entries[j].ID)
			if cmp > 0 {
				t.records[w] = t.records[i]
				w--
				i--
				continue
			}
			if cmp == 0 {
				t.records[w] = t.records[i]
				w--
				i--
				j--
				continue
			}
		}
		t.records[w] = entries[j]
		w--
		j--
	}
	return live, refreshed, nil
}

func (t *stmtRowLockTracker) restoreOne(id []byte) {
	idx := t.indexOf(id)
	if idx < 0 {
		return
	}
	rec := t.records[idx]
	t.tx.RestoreRowLock(t.table, rec.ID, rec.PrevMode, rec.HadLock)
	last := len(t.records) - 1
	if idx != last {
		t.records[idx] = t.records[last]
		t.sorted = false
		if t.seen != nil {
			t.seen[string(t.records[idx].ID)] = idx
		}
	}
	t.records[last] = collections.RowLockBatchEntry{}
	t.records = t.records[:last]
	if t.seen != nil {
		delete(t.seen, string(id))
	}
	if len(t.records) <= 1 {
		t.sorted = true
		t.seen = nil
	}
}

func (t *stmtRowLockTracker) restoreAll() {
	if len(t.records) > 0 {
		t.tx.RestoreRowLockBatch(t.table, t.records)
		clear(t.records)
	}
	if cap(t.records) > 0 && cap(t.records) <= rowLockBatchEntriesPoolMaxCap {
		t.records = t.records[:0]
	} else {
		if t.recordsPoolPtr != nil {
			oldPtr := t.recordsPoolPtr
			oldRec := t.records
			t.recordsPoolPtr = nil
			releaseRowLockBatchEntries(oldPtr, oldRec)
		}
		t.records = t.buf[:0]
	}
	t.seen = nil
	t.sorted = true
}

func isNonDecreasingIDs(ids [][]byte) bool {
	for i := 1; i < len(ids); i++ {
		if bytes.Compare(ids[i-1], ids[i]) > 0 {
			return false
		}
	}
	return true
}

func binarySearchByteSlice(sorted [][]byte, target []byte) bool {
	lo, hi := 0, len(sorted)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(sorted[mid], target)
		if cmp < 0 {
			lo = mid + 1
		} else if cmp > 0 {
			hi = mid
		} else {
			return true
		}
	}
	return false
}

func (t *stmtRowLockTracker) restoreUnmatched(keepIDs [][]byte) {
	if len(t.records) == 0 {
		return
	}
	if len(keepIDs) == 0 {
		t.restoreAll()
		return
	}

	var keepStack [64][]byte
	sortedKeep := keepIDs
	if !isNonDecreasingIDs(keepIDs) {
		var buf [][]byte
		if len(keepIDs) <= len(keepStack) {
			buf = keepStack[:len(keepIDs)]
		} else {
			buf = make([][]byte, len(keepIDs))
		}
		copy(buf, keepIDs)
		slices.SortFunc(buf, bytes.Compare)
		sortedKeep = buf
	}

	var unmatchedStack [128]collections.RowLockBatchEntry
	u := 0
	w := 0
	if t.sorted || len(t.records) == 1 {
		j := 0
		for i := 0; i < len(t.records); i++ {
			rec := t.records[i]
			for j < len(sortedKeep) && bytes.Compare(sortedKeep[j], rec.ID) < 0 {
				j++
			}
			if j < len(sortedKeep) && bytes.Equal(sortedKeep[j], rec.ID) {
				t.records[w] = rec
				w++
				continue
			}
			unmatchedStack[u] = rec
			u++
			if u == len(unmatchedStack) {
				t.tx.RestoreRowLockBatch(t.table, unmatchedStack[:u])
				u = 0
			}
		}
	} else {
		for i := 0; i < len(t.records); i++ {
			rec := t.records[i]
			if binarySearchByteSlice(sortedKeep, rec.ID) {
				t.records[w] = rec
				w++
				continue
			}
			unmatchedStack[u] = rec
			u++
			if u == len(unmatchedStack) {
				t.tx.RestoreRowLockBatch(t.table, unmatchedStack[:u])
				u = 0
			}
		}
		t.seen = nil
	}
	if u > 0 {
		t.tx.RestoreRowLockBatch(t.table, unmatchedStack[:u])
	}
	clear(t.records[w:])
	t.records = t.records[:w]
	if len(t.records) <= 1 {
		t.sorted = true
		t.seen = nil
		if len(t.records) == 0 && cap(t.records) > rowLockBatchEntriesPoolMaxCap {
			if t.recordsPoolPtr != nil {
				oldPtr := t.recordsPoolPtr
				oldRec := t.records
				t.recordsPoolPtr = nil
				releaseRowLockBatchEntries(oldPtr, oldRec)
			}
			t.records = t.buf[:0]
		}
	}
}

// multiDMLPointFastPathHits counts invocations of the evalMultiDMLJoin
// PK-point-lookup fast path (used by tests to assert no full table scan).
var multiDMLPointFastPathHits atomic.Int64

// extractMultiDMLPKJoinCol searches top-level conjunctive AND terms of where
// for an equality predicate linking targetTable.pkColName to a column in fromTbl.
// It resolves both operands using the exact same alias/column precedence as
// evalMultiDMLJoin (when targetAlias != "", the target base table name is
// hidden so FROM can bind to it) and returns ok=true only when one operand is
// the target PK and the other is a FROM column (no top-level OR).
func extractMultiDMLPKJoinCol(
	where Expr,
	targetTable string,
	targetAlias string,
	pkColName string,
	targetCols []string,
	fromTbl *memTable,
) (int, bool) {
	if where == nil || pkColName == "" || fromTbl == nil {
		return -1, false
	}
	targetQuals := make(map[string]struct{}, 2)
	if targetAlias != "" {
		targetQuals[targetAlias] = struct{}{}
	} else {
		targetQuals[targetTable] = struct{}{}
		if bare := bareTableQualifier(targetTable); bare != "" {
			targetQuals[bare] = struct{}{}
		}
	}
	targetColSet := make(map[string]struct{}, len(targetCols)+2)
	for _, c := range targetCols {
		targetColSet[c] = struct{}{}
	}
	targetColSet["_id"] = struct{}{}
	targetColSet["_doc"] = struct{}{}

	resolveOperand := func(id *IdentExpr) (isTargetPK bool, fromIdx int, ok bool) {
		if id == nil {
			return false, -1, false
		}
		switch len(id.Parts) {
		case 2:
			qual, col := id.Parts[0], id.Parts[1]
			if _, isTarget := targetQuals[qual]; isTarget {
				if col == pkColName {
					return true, -1, true
				}
				return false, -1, false
			}
			if strings.ContainsRune(qual, '.') || strings.ContainsRune(col, '.') {
				// Quoted identifiers containing '.' (e.g. v."x.balance" against target
				// alias "v.x") can collide with target-first entries in joinedTbl.colIndex.
				return false, -1, false
			}
			idx, found := fromTbl.colIndex[qual+"."+col]
			if found {
				return false, idx, true
			}
			return false, -1, false
		case 1:
			col := id.Parts[0]
			if strings.ContainsRune(col, '.') {
				// Quoted unqualified identifiers containing '.' (e.g. "t.balance")
				// can collide with qualified target entries in joinedTbl.colIndex.
				return false, -1, false
			}
			if _, isTargetCol := targetColSet[col]; isTargetCol {
				if col == pkColName {
					return true, -1, true
				}
				return false, -1, false
			}
			idx, found := fromTbl.colIndex[col]
			if found {
				return false, idx, true
			}
			return false, -1, false
		default:
			return false, -1, false
		}
	}

	var walk func(e Expr) (int, bool)
	walk = func(e Expr) (int, bool) {
		bin, ok := e.(*BinaryExpr)
		if !ok || bin == nil {
			return -1, false
		}
		if bin.Op == query.OpAnd {
			if idx, ok := walk(bin.Left); ok {
				return idx, true
			}
			return walk(bin.Right)
		}
		if bin.Op != query.OpEq {
			return -1, false
		}
		leftID, lok := bin.Left.(*IdentExpr)
		rightID, rok := bin.Right.(*IdentExpr)
		if !lok || !rok {
			return -1, false
		}
		lPK, lFrom, lOK := resolveOperand(leftID)
		rPK, rFrom, rOK := resolveOperand(rightID)
		if !lOK || !rOK {
			return -1, false
		}
		if lPK && rFrom >= 0 {
			return rFrom, true
		}
		if rPK && lFrom >= 0 {
			return lFrom, true
		}
		return -1, false
	}
	fromIdx, ok := walk(where)
	return fromIdx, ok
}

// isStandalonePKJoinWhere reports whether where is strictly a single equality
// binary expression (no AND/OR residual terms) linking target.pk = from.col.
func isStandalonePKJoinWhere(where Expr) bool {
	bin, ok := where.(*BinaryExpr)
	return ok && bin != nil && bin.Op == query.OpEq
}

func pkJoinValueExactType(pkCol collections.RowColumnDef, v query.Value) bool {
	switch pkCol.Type {
	case collections.RowColInt64:
		return v.Kind == query.KindInt64
	case collections.RowColString:
		return v.Kind == query.KindString && !isUUIDDeclaredType(pkCol.DeclaredType)
	case collections.RowColBytes:
		return v.Kind == query.KindBytes
	default:
		return false
	}
}

func isFixedHexNumericPKCol(col collections.RowColumnDef) bool {
	return col.Type == collections.RowColInt64 ||
		col.Type == collections.RowColUint64 ||
		col.Type == collections.RowColFloat64
}

func encodePKOrderedUint64(col collections.RowColumnDef, v query.Value) (uint64, bool) {
	if v.IsNullOrMissing() {
		return 0, false
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return uint64(v.I64) ^ (uint64(1) << 63), true
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return v.U64 ^ (uint64(1) << 63), true
			}
		}
		return 0, false
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return v.U64, true
		case query.KindInt64:
			if v.I64 >= 0 {
				return uint64(v.I64), true
			}
		}
		return 0, false
	case collections.RowColFloat64:
		var f float64
		switch v.Kind {
		case query.KindFloat64:
			if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
				return 0, false
			}
			f = v.F64
		case query.KindInt64:
			f = float64(v.I64)
			if f >= 0x1p63 || int64(f) != v.I64 {
				return 0, false
			}
		case query.KindUint64:
			f = float64(v.U64)
			if f >= 0x1p64 || uint64(f) != v.U64 {
				return 0, false
			}
		default:
			return 0, false
		}
		if f == 0 {
			f = 0 // canonicalize -0.0 to +0.0 so SQL-equal zeroes map to one ID
		}
		bits := math.Float64bits(f)
		if bits&(uint64(1)<<63) != 0 {
			bits = ^bits
		} else {
			bits ^= uint64(1) << 63
		}
		return bits, true
	default:
		return 0, false
	}
}

const (
	multiDMLPKPlanMinShift          = 6  // 64 rows
	multiDMLPKPlanMaxShift          = 13 // 8192 rows
	multiDMLPKPlanMaxPooledRows     = 1 << multiDMLPKPlanMaxShift
	multiDMLPKPlanPoolCount         = multiDMLPKPlanMaxShift - multiDMLPKPlanMinShift + 1
	multiDMLPKPlanStrongMaxBytes    = 8 << 20 // 8 MiB global strong freelist cap
	multiDMLPKPlanStrongMaxPerClass = 32
	multiDMLPKPlanSeenMapEstPerRow  = 32 // conservative bucket-overhead estimate per map entry
)

type multiDMLPointLookupPlan struct {
	targetTbl          *memTable
	fromColIdx         int
	pkCol              collections.RowColumnDef
	candIDs            [][]byte // unique candidate PK IDs in first-seen fromTbl order
	fromRowToUniqueIdx []int    // index into candIDs for each fromTbl row, or -1 if NULL/empty
	exactWhereOnly     bool     // true iff where is strictly target.pk = from.col with exact non-coerced types

	// Pooled transient backing buffers owned by this plan until release().
	idSlab        []byte
	seenCandU64   map[uint64]int
	classCap      int
	classIdx      uint8
	pooled        bool
	retainedBytes int64 // exact bytes accounted in multiDMLPKPlanPool.strong while parked
}

// multiDMLPKPlanStrongPools is a bounded, GC-surviving strong freelist fronting
// per-class sync.Pool overflow so transient multiDMLPointLookupPlan buffers
// survive GC cycles without unbounded memory retention.
//
// mu is a leaf mutex held only for a slice pop/push and byte-cap accounting
// (never held during clear or allocation).
type multiDMLPKPlanStrongPools struct {
	mu         sync.Mutex
	bins       [multiDMLPKPlanPoolCount][]*multiDMLPointLookupPlan
	totalBytes int64
	maxBytes   int64 // zero defaults to multiDMLPKPlanStrongMaxBytes
}

type multiDMLPKPlanPoolState struct {
	strong   multiDMLPKPlanStrongPools
	overflow [multiDMLPKPlanPoolCount]sync.Pool
}

var multiDMLPKPlanPool multiDMLPKPlanPoolState

func multiDMLPKPlanClass(n int) (classIdx int, classCap int, ok bool) {
	if n <= 0 || n > multiDMLPKPlanMaxPooledRows {
		return 0, 0, false
	}
	if n <= (1 << multiDMLPKPlanMinShift) {
		return 0, 1 << multiDMLPKPlanMinShift, true
	}
	shift := bits.Len(uint(n - 1))
	return shift - multiDMLPKPlanMinShift, 1 << shift, true
}

func (p *multiDMLPointLookupPlan) estimatedRetainedBytes() int64 {
	if p == nil {
		return 0
	}
	sz := int64(unsafe.Sizeof(multiDMLPointLookupPlan{}))
	sz += int64(cap(p.fromRowToUniqueIdx)) * int64(unsafe.Sizeof(int(0)))
	sz += int64(cap(p.candIDs)) * int64(unsafe.Sizeof([]byte(nil)))
	sz += int64(cap(p.idSlab))
	if p.seenCandU64 != nil {
		sz += int64(p.classCap) * multiDMLPKPlanSeenMapEstPerRow
	}
	return sz
}

func (s *multiDMLPKPlanStrongPools) maxCapBytes() int64 {
	if s.maxBytes > 0 {
		return s.maxBytes
	}
	return multiDMLPKPlanStrongMaxBytes
}

func (s *multiDMLPKPlanStrongPools) get(classIdx, classCap int) *multiDMLPointLookupPlan {
	if classIdx < 0 || classIdx >= len(s.bins) || classCap != 1<<(multiDMLPKPlanMinShift+classIdx) {
		return nil
	}
	s.mu.Lock()
	bin := s.bins[classIdx]
	n := len(bin)
	if n == 0 {
		s.mu.Unlock()
		return nil
	}
	p := bin[n-1]
	bin[n-1] = nil
	s.bins[classIdx] = bin[:n-1]
	if p != nil {
		s.totalBytes -= p.retainedBytes
		p.retainedBytes = 0
		if s.totalBytes < 0 {
			s.totalBytes = 0
		}
	}
	s.mu.Unlock()
	if p != nil && int(p.classIdx) == classIdx && p.classCap == classCap &&
		cap(p.fromRowToUniqueIdx) == classCap && cap(p.candIDs) == classCap &&
		(cap(p.idSlab) == 0 || cap(p.idSlab) == classCap*16) {
		return p
	}
	return nil
}

func (s *multiDMLPKPlanStrongPools) put(classIdx, classCap int, p *multiDMLPointLookupPlan) bool {
	if p == nil || classIdx < 0 || classIdx >= len(s.bins) || classCap != 1<<(multiDMLPKPlanMinShift+classIdx) {
		return false
	}
	if int(p.classIdx) != classIdx || p.classCap != classCap ||
		cap(p.fromRowToUniqueIdx) != classCap || cap(p.candIDs) != classCap ||
		(cap(p.idSlab) != 0 && cap(p.idSlab) != classCap*16) {
		return false
	}
	sz := p.estimatedRetainedBytes()
	maxBytes := s.maxCapBytes()
	if sz <= 0 || sz > maxBytes {
		return false
	}
	s.mu.Lock()
	bin := s.bins[classIdx]
	if len(bin) >= multiDMLPKPlanStrongMaxPerClass || sz > maxBytes-s.totalBytes {
		s.mu.Unlock()
		return false
	}
	p.retainedBytes = sz
	s.bins[classIdx] = append(bin, p)
	s.totalBytes += sz
	s.mu.Unlock()
	return true
}

func (pool *multiDMLPKPlanPoolState) acquire(nFromRows int) *multiDMLPointLookupPlan {
	classIdx, classCap, ok := multiDMLPKPlanClass(nFromRows)
	if !ok {
		return &multiDMLPointLookupPlan{
			fromRowToUniqueIdx: make([]int, nFromRows),
			candIDs:            make([][]byte, 0, nFromRows),
		}
	}
	if p := pool.strong.get(classIdx, classCap); p != nil {
		p.fromRowToUniqueIdx = p.fromRowToUniqueIdx[:nFromRows]
		p.candIDs = p.candIDs[:0]
		p.pooled = true
		return p
	}
	if v := pool.overflow[classIdx].Get(); v != nil {
		if p, valid := v.(*multiDMLPointLookupPlan); valid &&
			int(p.classIdx) == classIdx && p.classCap == classCap &&
			cap(p.fromRowToUniqueIdx) == classCap && cap(p.candIDs) == classCap &&
			(cap(p.idSlab) == 0 || cap(p.idSlab) == classCap*16) {
			p.fromRowToUniqueIdx = p.fromRowToUniqueIdx[:nFromRows]
			p.candIDs = p.candIDs[:0]
			p.pooled = true
			return p
		}
	}
	return &multiDMLPointLookupPlan{
		fromRowToUniqueIdx: make([]int, nFromRows, classCap),
		candIDs:            make([][]byte, 0, classCap),
		classCap:           classCap,
		classIdx:           uint8(classIdx),
		pooled:             true,
	}
}

func (pool *multiDMLPKPlanPoolState) release(p *multiDMLPointLookupPlan) {
	if p == nil || (p.classCap > 0 && !p.pooled) {
		return
	}
	wasPooled := p.pooled
	p.pooled = false
	p.targetTbl = nil
	p.pkCol = collections.RowColumnDef{}
	p.fromColIdx = 0
	p.exactWhereOnly = false
	if cap(p.candIDs) > 0 {
		full := p.candIDs[:cap(p.candIDs):cap(p.candIDs)]
		clear(full)
		p.candIDs = full[:0]
	} else {
		p.candIDs = nil
	}
	if p.seenCandU64 != nil {
		if !wasPooled || len(p.seenCandU64) > multiDMLPKPlanMaxPooledRows {
			p.seenCandU64 = nil
		} else {
			clear(p.seenCandU64)
		}
	}
	if !wasPooled {
		p.fromRowToUniqueIdx = nil
		p.idSlab = nil
		return
	}
	classIdx := int(p.classIdx)
	if classIdx < 0 || classIdx >= len(pool.overflow) {
		return
	}
	classCap := 1 << (multiDMLPKPlanMinShift + classIdx)
	if p.classCap != classCap || cap(p.fromRowToUniqueIdx) != classCap || cap(p.candIDs) != classCap {
		return
	}
	if cap(p.idSlab) != 0 && cap(p.idSlab) != classCap*16 {
		p.idSlab = nil
	} else if cap(p.idSlab) > 0 {
		p.idSlab = p.idSlab[:0]
	}
	p.fromRowToUniqueIdx = p.fromRowToUniqueIdx[:0]
	if pool.strong.put(classIdx, classCap, p) {
		return
	}
	pool.overflow[classIdx].Put(p)
}

func (p *multiDMLPointLookupPlan) release() {
	multiDMLPKPlanPool.release(p)
}

// tryLoadMultiDMLTargetByPK attempts to load only the target rows referenced by
// a top-level conjunctive PK equality predicate (target.pk = from.col).
// Returns ok=false when the query is outside the fast path and should fall back
// to the full target table scan + nested-loop join.
func (ec *extendedExecCtx) tryLoadMultiDMLTargetByPK(
	targetTable string,
	targetAlias string,
	effTargetAlias string,
	fromTbl *memTable,
	where Expr,
) (*multiDMLPointLookupPlan, bool, error) {
	if where == nil || fromTbl == nil || ec.mgr == nil {
		return nil, false, nil
	}
	// Active CTEs or virtual catalog views never hit the collection fast path.
	if _, isCTE := ec.ctes[targetTable]; isCTE {
		return nil, false, nil
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(ec.mgr, targetTable); pErr != nil || isPart || partMeta != nil {
		if pErr != nil {
			return nil, false, pErr
		}
		return nil, false, nil
	}

	pointLoader := multiDMLPointLoaderFromCtx(ec.ctx)
	col, err := ec.mgr.OpenCollection(targetTable)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) && pointLoader != nil {
			// Collection may be staged-created inside an uncommitted tx.
			col = nil
		} else {
			return nil, false, nil
		}
	}
	if col == nil && pointLoader == nil {
		return nil, false, nil
	}
	// If inside a transaction without a point loader, keep the full txLoader scan
	// so RYOW/MVCC visibility is always preserved.
	if ec.loadTable != nil && pointLoader == nil {
		return nil, false, nil
	}

	var meta collections.CollectionMeta
	if col != nil {
		if cm := col.CachedMeta(); cm != nil {
			meta = *cm
		} else {
			meta = col.MetaView()
		}
	} else {
		// Staged-created collection in tx: fall back unless meta is available via loader.
		return nil, false, nil
	}
	if isExplicitZeroColumnTable(meta) {
		return nil, false, nil
	}
	pkCol, hasPK := orderedPrimaryKeyColumn(meta)
	if !hasPK {
		return nil, false, nil
	}
	schemaColNames := collectionDeclaredColumnNames(meta)
	if len(schemaColNames) == 0 {
		return nil, false, nil
	}

	fromColIdx, ok := extractMultiDMLPKJoinCol(where, targetTable, targetAlias, pkCol.Name, schemaColNames, fromTbl)
	if !ok {
		return nil, false, nil
	}

	nFromRows := len(fromTbl.rows)
	exactWhereOnly := isStandalonePKJoinWhere(where)
	if nFromRows == 0 {
		var targetTbl *memTable
		if pointLoader != nil {
			targetTbl, err = pointLoader(ec.ctx, col, targetTable, effTargetAlias, nil, ec.budget)
		} else {
			targetTbl, err = loadCollectionRowsByIDsWithOptions(ec.ctx, col, nil, nil, targetTable, effTargetAlias, nil, ec.budget, !multiDMLShouldOmitTargetDoc(ec.ctx))
		}
		if err != nil {
			return nil, false, err
		}
		multiDMLPointFastPathHits.Add(1)
		return &multiDMLPointLookupPlan{
			targetTbl:      targetTbl,
			fromColIdx:     fromColIdx,
			pkCol:          pkCol,
			exactWhereOnly: exactWhereOnly,
		}, true, nil
	}

	plan := multiDMLPKPlanPool.acquire(nFromRows)
	keepPlan := false
	defer func() {
		if !keepPlan {
			plan.release()
		}
	}()
	fromRowToUniqueIdx := plan.fromRowToUniqueIdx
	for i := range fromRowToUniqueIdx {
		fromRowToUniqueIdx[i] = -1
	}
	candIDs := plan.candIDs

	if isFixedHexNumericPKCol(pkCol) {
		seenCandU64 := plan.seenCandU64
		if seenCandU64 == nil {
			mapCap := nFromRows
			if plan.pooled && plan.classCap > mapCap {
				mapCap = plan.classCap
			}
			seenCandU64 = make(map[uint64]int, mapCap)
			if plan.pooled {
				plan.seenCandU64 = seenCandU64
			}
		}
		var idSlab []byte
		if ec.budget.canPreallocBytes(nFromRows, 1, 16) {
			needBytes := nFromRows * 16
			if plan.pooled {
				slabCap := plan.classCap * 16
				if cap(plan.idSlab) >= slabCap {
					idSlab = plan.idSlab[:needBytes:needBytes]
				} else if ec.budget.canPreallocBytes(plan.classCap, 1, 16) {
					plan.idSlab = make([]byte, slabCap)
					idSlab = plan.idSlab[:needBytes:needBytes]
				} else {
					idSlab = make([]byte, needBytes)
				}
			} else {
				idSlab = make([]byte, needBytes)
			}
		}
		idSlabPos := 0
		for i, fRow := range fromTbl.rows {
			if fromColIdx >= len(fRow) {
				exactWhereOnly = false
				continue
			}
			v := fRow[fromColIdx]
			if v.Kind == query.KindNull || v.Kind == query.KindMissing {
				continue
			}
			if exactWhereOnly && !pkJoinValueExactType(pkCol, v) {
				exactWhereOnly = false
			}
			ord, encOK := encodePKOrderedUint64(pkCol, v)
			if !encOK {
				// Unencodable / mixed-type join key: fall back to general evaluator.
				return nil, false, nil
			}
			if uIdx, dup := seenCandU64[ord]; dup {
				fromRowToUniqueIdx[i] = uIdx
				continue
			}
			var encoded []byte
			if idSlab != nil && idSlabPos+16 <= len(idSlab) {
				encoded = idSlab[idSlabPos : idSlabPos+16 : idSlabPos+16]
				encodeOrderedUint64HexInto((*[16]byte)(encoded), ord)
				idSlabPos += 16
			} else {
				encoded = encodeOrderedUint64Hex(ord)
			}
			uIdx := len(candIDs)
			seenCandU64[ord] = uIdx
			candIDs = append(candIDs, encoded)
			fromRowToUniqueIdx[i] = uIdx
		}
	} else {
		seenCandStr := make(map[string]int, nFromRows)
		const (
			minCandChunkBytes = 4 << 10
			maxCandChunkBytes = 64 << 10
			maxChunkedCandLen = 16 << 10
		)
		var (
			candChunk        []byte
			nextCandChunkCap = minCandChunkBytes
			tmpBuf           [16]byte
		)
		isUUIDPK := pkCol.Type == collections.RowColString && isUUIDDeclaredType(pkCol.DeclaredType)
		for i, fRow := range fromTbl.rows {
			if fromColIdx >= len(fRow) {
				exactWhereOnly = false
				continue
			}
			v := fRow[fromColIdx]
			if v.Kind == query.KindNull || v.Kind == query.KindMissing {
				continue
			}
			if exactWhereOnly && !pkJoinValueExactType(pkCol, v) {
				exactWhereOnly = false
			}
			// Empty string/byte keys cannot match a stored document ID (preserve
			// fast-path eligibility rather than aborting to full-table scan).
			if (pkCol.Type == collections.RowColString && !isUUIDPK && v.Kind == query.KindString && len(v.Bytes) == 0) ||
				(pkCol.Type == collections.RowColBytes && v.Kind == query.KindBytes && len(v.Bytes) == 0) {
				continue
			}
			rawEnc, encOK := encodePKQueryValueForSeekInto(pkCol, v, &tmpBuf)
			if !encOK {
				// Unencodable / mixed-type join key: fall back to general evaluator.
				return nil, false, nil
			}
			if len(rawEnc) == 0 {
				continue
			}
			if uIdx, dup := seenCandStr[string(rawEnc)]; dup {
				fromRowToUniqueIdx[i] = uIdx
				continue
			}
			var encoded []byte
			if nFromRows <= 1 || len(rawEnc) > maxChunkedCandLen {
				encoded = append([]byte(nil), rawEnc...)
			} else {
				if len(candChunk)+len(rawEnc) > cap(candChunk) {
					chunkCap := nextCandChunkCap
					if chunkCap < len(rawEnc) {
						chunkCap = len(rawEnc)
					}
					candChunk = make([]byte, 0, chunkCap)
					if nextCandChunkCap < maxCandChunkBytes {
						nextCandChunkCap *= 4
						if nextCandChunkCap > maxCandChunkBytes {
							nextCandChunkCap = maxCandChunkBytes
						}
					}
				}
				start := len(candChunk)
				candChunk = append(candChunk, rawEnc...)
				encoded = candChunk[start:len(candChunk):len(candChunk)]
			}
			uIdx := len(candIDs)
			seenCandStr[unsafe.String(unsafe.SliceData(encoded), len(encoded))] = uIdx
			candIDs = append(candIDs, encoded)
			fromRowToUniqueIdx[i] = uIdx
		}
	}

	var targetTbl *memTable
	if pointLoader != nil {
		targetTbl, err = pointLoader(ec.ctx, col, targetTable, effTargetAlias, candIDs, ec.budget)
	} else {
		targetTbl, err = loadCollectionRowsByIDsWithOptions(ec.ctx, col, nil, nil, targetTable, effTargetAlias, candIDs, ec.budget, !multiDMLShouldOmitTargetDoc(ec.ctx))
	}
	if err != nil {
		return nil, false, err
	}
	multiDMLPointFastPathHits.Add(1)
	plan.targetTbl = targetTbl
	plan.fromColIdx = fromColIdx
	plan.pkCol = pkCol
	plan.candIDs = candIDs
	plan.fromRowToUniqueIdx = fromRowToUniqueIdx
	plan.exactWhereOnly = exactWhereOnly
	keepPlan = true
	return plan, true, nil
}

// loadCollectionRowsByIDs builds the exact same memTable layout as
// loadCollectionToMemTable / loadCollectionToMemTableInTx for only the given
// document IDs. When tx is non-nil, reads go through tx.Get for RYOW/MVCC
// visibility (including staged TemplateV1 JSON overlays).
func loadCollectionRowsByIDs(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	name, alias string,
	ids [][]byte,
	budget *memBudget,
) (*memTable, error) {
	return loadCollectionRowsByIDsWithOptions(ctx, col, tx, stagedTemplateJSON, name, alias, ids, budget, !multiDMLShouldOmitTargetDoc(ctx))
}

const maxPooledLoadRowsRawBufCap = 256 << 10 // 256 KiB

var (
	loadRowsRawBufPool         sync.Pool
	sortedBatchParallelBatches atomic.Int64
	sortedBatchParallelWorkers atomic.Int64
)

func sortIDsWithOptionalPerm(ids [][]byte) (sortedIDs [][]byte, perm []int) {
	if len(ids) <= 1 || isNonDecreasingIDs(ids) {
		return ids, nil
	}
	perm = make([]int, len(ids))
	for i := range perm {
		perm[i] = i
	}
	slices.SortFunc(perm, func(a, b int) int {
		if cmp := bytes.Compare(ids[a], ids[b]); cmp != 0 {
			return cmp
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})
	sortedIDs = make([][]byte, len(ids))
	for i, origIdx := range perm {
		sortedIDs[i] = ids[origIdx]
	}
	return sortedIDs, perm
}

func loadCollectionRowsByIDsWithOptions(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	name, alias string,
	ids [][]byte,
	budget *memBudget,
	includeDoc bool,
) (*memTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var (
		meta collections.CollectionMeta
		err  error
	)
	if tx != nil {
		meta, err = tx.MetaView(name)
		if err != nil {
			return nil, err
		}
		if tx.IsStagedCreated(name) {
			col = nil
		}
	} else if col != nil {
		if cm := col.CachedMeta(); cm != nil {
			meta = *cm
		} else {
			meta = col.MetaView()
		}
	}

	docFmt := docFormatForTx(col, meta)
	schemaColNames := collectionDeclaredColumnNames(meta)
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
	needDoc := includeDoc || hasDoc
	bsonDocColIdx := -1
	if needDoc && budget.wantsRawBSON() && docFmt == collections.DocumentFormatBSON && meta.Options.RowSchema == nil {
		bsonDocColIdx = len(cols)
		cols = append(cols, memTableRawBSONDocCol)
	}

	tbl := newAliasedMemTable(cols, alias, name)
	if docColIdx >= 0 || bsonDocColIdx >= 0 {
		tbl.hidden = make([]bool, len(cols))
		if docColIdx >= 0 {
			tbl.hidden[docColIdx] = true
			tbl.markSyntheticDocSlot(docColIdx)
		}
		if bsonDocColIdx >= 0 {
			tbl.hidden[bsonDocColIdx] = true
			tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
			if alias != "" {
				tbl.syntheticBSONDocSlots[alias] = bsonDocColIdx
			}
			if name != "" {
				if _, exists := tbl.syntheticBSONDocSlots[name]; !exists {
					tbl.syntheticBSONDocSlots[name] = bsonDocColIdx
				}
			}
		}
	}
	tempSchema := docConstraintsAsTempRowSchema(meta)
	markMemTablePGArrayCols(tbl, tempSchema)
	markMemTableJSONBCols(tbl, tempSchema)
	applyCollectionMemTableTypes(tbl, meta)
	if len(ids) == 0 {
		return tbl, nil
	}

	sortedIDs, perm := sortIDsWithOptionalPerm(ids)
	var mat *collections.StoredDocumentJSONMaterializer
	if needDoc && docFmt == collections.DocumentFormatTemplateV1 && col != nil {
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}

	projPaths := make([]string, 0, len(cols))
	projRawNames := make([]string, 0, len(cols))
	colToProj := make([]int, len(cols))
	idSlotIdx := -1
	for i, cn := range cols {
		if cn == "_id" {
			idSlotIdx = i
			colToProj[i] = -1
			continue
		}
		if cn == "_doc" || i == bsonDocColIdx {
			colToProj[i] = -1
			continue
		}
		colToProj[i] = len(projPaths)
		projPaths = append(projPaths, escapeRowFieldProjectorPath(cn))
		projRawNames = append(projRawNames, cn)
	}

	var proj *collections.RowFieldProjector
	if len(projPaths) > 0 && col != nil {
		proj, err = col.NewRowFieldProjector(projPaths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer func() { _ = proj.Close() }()
	}

	var readView *collections.CollectionReadView
	if tx == nil && col != nil {
		// Read all autocommit candidate keys from a single snapshot read view
		// with context-aware RLS enforcement.
		readView, err = col.OpenCollectionReadViewContext(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = readView.Close() }()
	}

	// Adaptive bounded parallel fan-out strictly for large sorted batches
	// (>= 1024 IDs when GOMAXPROCS >= 2 and global worker tokens are free).
	// Smaller batches (< 1024) always run strictly inline with 0 goroutine spawns.
	workers := 0
	if len(sortedIDs) >= collections.SortedBatchParallelMinIDs && col != nil {
		if tx != nil || !col.RLSEnabled() {
			workers = collections.AcquireSortedBatchWorkers(len(sortedIDs))
		}
	}
	if workers > 0 {
		defer collections.ReleaseSortedBatchWorkers(workers)
		sortedBatchParallelBatches.Add(1)
		sortedBatchParallelWorkers.Add(int64(workers))
		return loadCollectionRowsByIDsParallel(
			ctx,
			col,
			tx,
			readView,
			meta,
			docFmt,
			stagedTemplateJSON,
			name,
			sortedIDs,
			perm,
			cols,
			colToProj,
			projPaths,
			projRawNames,
			idSlotIdx,
			bsonDocColIdx,
			needDoc,
			mat,
			proj,
			budget,
			tbl,
			workers,
		)
	}

	var matBuf []byte
	scalars := make([]collections.ProjectedScalar, len(projPaths))
	tuple := make([]query.Value, len(projPaths))

	var (
		rawBuf       []byte
		rawBufHandle *[]byte
	)
	if v := loadRowsRawBufPool.Get(); v != nil {
		if h, ok := v.(*[]byte); ok {
			rawBufHandle = h
			rawBuf = (*h)[:0]
		}
	}
	if rawBuf == nil {
		rawBuf = make([]byte, 0, 512)
	}
	defer func() {
		if cap(rawBuf) == 0 || cap(rawBuf) > maxPooledLoadRowsRawBufCap {
			return
		}
		if rawBufHandle == nil {
			b := rawBuf[:0]
			rawBufHandle = &b
		} else {
			*rawBufHandle = rawBuf[:0]
		}
		loadRowsRawBufPool.Put(rawBufHandle)
	}()
	var docSlab []byte

	omitDoc := multiDMLOmitDocFromCtx(ctx)
	captureRawDocs := multiDMLCaptureRawDocsFromCtx(ctx)
	var (
		capturedRawBytes int64
		anyRawCaptured   bool
		dropRawDocs      bool
		rawChunk         []byte
		rawChunks        []*[]byte
		nextRawChunkCap  = 4 << 10
	)
	succeeded := false
	defer func() {
		if !succeeded {
			if len(rawChunks) > 0 {
				putPooledIDChunks(rawChunks)
				rawChunks = nil
			}
			tbl.releaseOwnedSlab()
			tbl.releaseOwnedIDChunks()
		}
	}()

	// Allocate owned byte storage on demand only after a lookup returns a visible
	// row: ALL byte copies for the first visible row (len(tbl.rows) == 0) and any
	// oversized slice (> 16 KiB) use exact-sized standalone copies so single-row
	// lookups never allocate or retain a 4 KiB chunk. Subsequent visible rows pack
	// into bounded chunks (4 KiB -> 16 KiB -> 64 KiB), pooled only when omitDoc
	// is true (non-escaping multi-DML paths that transfer and release pooledIDChunks).
	const (
		minIDChunkBytes = 4 << 10  // 4 KiB
		maxIDChunkBytes = 64 << 10 // 64 KiB
		maxChunkedIDLen = 16 << 10 // 16 KiB (larger copies use standalone slices)
	)
	var (
		idChunk        []byte
		nextIDChunkCap = minIDChunkBytes
		visibleCount   int
	)
	copyBytesOwned := func(src []byte) []byte {
		if visibleCount == 0 || len(src) > maxChunkedIDLen {
			return append([]byte(nil), src...)
		}
		if len(idChunk)+len(src) > cap(idChunk) {
			chunkCap := nextIDChunkCap
			if chunkCap < len(src) {
				chunkCap = len(src)
			}
			if omitDoc {
				var h *[]byte
				idChunk, h = getPooledIDChunk(chunkCap)
				if h != nil {
					tbl.pooledIDChunks = append(tbl.pooledIDChunks, h)
				}
			} else {
				idChunk = make([]byte, 0, chunkCap)
			}
			if nextIDChunkCap < maxIDChunkBytes {
				nextIDChunkCap *= 4
				if nextIDChunkCap > maxIDChunkBytes {
					nextIDChunkCap = maxIDChunkBytes
				}
			}
		}
		start := len(idChunk)
		idChunk = append(idChunk, src...)
		return idChunk[start:len(idChunk):len(idChunk)]
	}
	copyRawOwned := func(src []byte) []byte {
		if visibleCount == 0 || len(src) > maxChunkedIDLen {
			return append([]byte(nil), src...)
		}
		if len(rawChunk)+len(src) > cap(rawChunk) {
			chunkCap := nextRawChunkCap
			if chunkCap < len(src) {
				chunkCap = len(src)
			}
			if omitDoc {
				var h *[]byte
				rawChunk, h = getPooledIDChunk(chunkCap)
				if h != nil {
					rawChunks = append(rawChunks, h)
				}
			} else {
				rawChunk = make([]byte, 0, chunkCap)
			}
			if nextRawChunkCap < maxIDChunkBytes {
				nextRawChunkCap *= 4
				if nextRawChunkCap > maxIDChunkBytes {
					nextRawChunkCap = maxIDChunkBytes
				}
			}
		}
		start := len(rawChunk)
		rawChunk = append(rawChunk, src...)
		return rawChunk[start:len(rawChunk):len(rawChunk)]
	}
	copyIDOwned := func(id []byte) query.Value {
		if len(id) == 0 {
			return query.StringValue("")
		}
		return query.StringBytesValue(copyBytesOwned(id))
	}
	cloneValOwned := func(v query.Value) query.Value {
		switch v.Kind {
		case query.KindString, query.KindBytes, query.KindObjectID:
			if len(v.Bytes) == 0 {
				return query.Value{Kind: v.Kind, I64: v.I64}
			}
			return query.Value{Kind: v.Kind, I64: v.I64, Bytes: copyBytesOwned(v.Bytes)}
		case query.KindArray, query.KindObject:
			return query.CloneValueOwned(v)
		default:
			return v
		}
	}

	nCols := len(cols)
	valSize := int64(unsafe.Sizeof(query.Value{}))
	rowSlab, rowSlabHandle := acquireValuesSlabForBudget(budget, len(sortedIDs), nCols)
	var retainedSlabCharge int64
	if rowSlab != nil && budget != nil && budget.limit > 0 {
		// Account for all retained candidate slots in rowSlab upfront so sparse
		// lookups (many missing/invisible IDs + >=1 survivor) cannot bypass
		// MaxMemoryBytes via unused slots retained in the backing array.
		retainedSlabCharge = int64(len(rowSlab)) * valSize
		budget.used += retainedSlabCharge
	}
	defer func() {
		if retainedSlabCharge > 0 {
			budget.releaseBytes(retainedSlabCharge)
		}
		if rowSlabHandle != nil {
			putPooledValuesSlab(rowSlabHandle)
		}
	}()
	rowSlabPos := 0

	var orderedRows [][]query.Value
	var orderedRawDocs [][]byte
	if perm != nil {
		orderedRows = make([][]query.Value, len(sortedIDs))
		if captureRawDocs {
			orderedRawDocs = make([][]byte, len(sortedIDs))
		}
	}
	if omitDoc {
		tbl.rows, tbl.pooledRows = getPooledMemTableRows(len(sortedIDs))
	} else {
		tbl.rows = make([][]query.Value, 0, len(sortedIDs))
	}
	if captureRawDocs && perm == nil {
		if omitDoc {
			tbl.rawDocs, tbl.pooledRawDocs = getPooledMatchedIDs(len(sortedIDs))
		} else {
			tbl.rawDocs = make([][]byte, 0, len(sortedIDs))
		}
	}

	handleRow := func(i int, id, raw []byte, found bool) error {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if cap(raw) > cap(rawBuf) && cap(raw) <= maxPooledLoadRowsRawBufCap {
			rawBuf = raw[:0]
		}
		if !found || raw == nil {
			return nil
		}

		var (
			rawJSON    []byte
			docVal     query.Value
			bsonDocVal query.Value
			isStaged   bool
		)
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, name, id); ok {
				rawJSON = stagedRaw
				isStaged = true
				if needDoc && len(stagedRaw) > 0 {
					start := len(docSlab)
					docSlab = append(docSlab, stagedRaw...)
					docVal = query.BytesValue(docSlab[start:len(docSlab):len(docSlab)])
				} else {
					docVal = query.NullValue()
				}
			} else if needDoc {
				rawJSON, err = materializeTemplateV1DocJSON(raw, nil, false, mat, nil, &matBuf)
				if err != nil {
					return err
				}
				if len(rawJSON) > 0 {
					start := len(docSlab)
					docSlab = append(docSlab, rawJSON...)
					docVal = query.BytesValue(docSlab[start:len(docSlab):len(docSlab)])
				} else {
					docVal = query.NullValue()
				}
			} else {
				docVal = query.NullValue()
			}
		} else if !needDoc {
			docVal = query.NullValue()
		} else if docFmt == collections.DocumentFormatBSON {
			if len(raw) > 0 {
				if bsonDocColIdx >= 0 {
					bsonDocVal = rawBSONDocBytesValue(raw)
				}
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					docVal = query.BytesValue(extJSON)
				} else {
					docVal = query.NullValue()
				}
			} else {
				bsonDocVal = query.NullValue()
				docVal = query.NullValue()
			}
		} else {
			if len(raw) > 0 {
				start := len(docSlab)
				docSlab = append(docSlab, raw...)
				docVal = query.BytesValue(docSlab[start:len(docSlab):len(docSlab)])
			} else {
				docVal = query.NullValue()
			}
		}

		if len(projPaths) > 0 {
			if isStaged {
				if err := extractJSONFieldsForTx(rawJSON, projPaths, meta.Options.RowSchema, tuple); err != nil {
					return err
				}
			} else if proj != nil {
				if _, err := proj.Extract(raw, scalars); err != nil {
					return err
				}
				if err := fillTupleFromScalarsForTx(col, docFmt, raw, projPaths, scalars, tuple); err != nil {
					return err
				}
				if meta.Options.RowSchema != nil {
					for pi, rawName := range projRawNames {
						tuple[pi] = coerceRowSchemaQueryValue(meta.Options.RowSchema, rawName, tuple[pi])
					}
				}
			} else {
				if err := extractDocFieldsWithoutColForTx(docFmt, raw, projPaths, meta.Options.RowSchema, tuple); err != nil {
					return err
				}
			}
		}

		var (
			row      []query.Value
			fromSlab bool
		)
		if rowSlab != nil && rowSlabPos+nCols <= len(rowSlab) {
			row = rowSlab[rowSlabPos : rowSlabPos+nCols : rowSlabPos+nCols]
			rowSlabPos += nCols
			fromSlab = true
		} else {
			row = make([]query.Value, nCols)
		}
		for ci := 0; ci < nCols; ci++ {
			if pi := colToProj[ci]; pi >= 0 {
				v := tuple[pi]
				if v.Kind == query.KindMissing {
					row[ci] = query.NullValue()
				} else {
					row[ci] = cloneValOwned(v)
				}
			} else if ci == idSlotIdx {
				row[ci] = copyIDOwned(id)
			} else if ci == bsonDocColIdx {
				row[ci] = bsonDocVal
			} else {
				row[ci] = docVal
			}
		}
		if budget != nil {
			dropSerialRawDocs := func() {
				if len(rawChunks) > 0 {
					putPooledIDChunks(rawChunks)
					rawChunks = nil
				}
				rawChunk = nil
				nextRawChunkCap = minIDChunkBytes
				if capturedRawBytes > 0 {
					budget.releaseBytes(capturedRawBytes)
					capturedRawBytes = 0
				}
				anyRawCaptured = false
				dropRawDocs = true
				if perm != nil {
					clear(orderedRawDocs)
				} else {
					clear(tbl.rawDocs)
				}
			}
			if fromSlab && budget.limit > 0 {
				if err := budget.addBytes(estimateRowDynamicBytes(row)); err != nil {
					if captureRawDocs && capturedRawBytes > 0 && errors.Is(err, query.ErrMemoryLimitExceeded) && budget.used-capturedRawBytes <= budget.limit {
						dropSerialRawDocs()
					} else {
						if captureRawDocs && capturedRawBytes > 0 && errors.Is(err, query.ErrMemoryLimitExceeded) {
							dropSerialRawDocs()
						}
						unusedSlabBytes := int64(len(rowSlab)-rowSlabPos) * valSize
						var poolSlack int64
						if rowSlabHandle != nil {
							poolSlack = rowSlabHandle.slackBytes
						}
						if unusedSlabBytes+poolSlack > 0 && errors.Is(err, query.ErrMemoryLimitExceeded) && budget.used-(unusedSlabBytes+poolSlack) <= budget.limit {
							// Only unused candidate slots or pool rounding slack tipped
							// the budget over limit: compact populated rows into an
							// exact-size unpooled slice and refund the unused capacity.
							compact := make([]query.Value, rowSlabPos)
							copy(compact, rowSlab[:rowSlabPos])
							if perm != nil {
								idx := 0
								for sIdx := range sortedIDs {
									origIdx := perm[sIdx]
									if orderedRows[origIdx] != nil {
										base := idx * nCols
										orderedRows[origIdx] = compact[base : base+nCols : base+nCols]
										idx++
									}
								}
								base := idx * nCols
								row = compact[base : base+nCols : base+nCols]
							} else {
								for k := range tbl.rows {
									base := k * nCols
									tbl.rows[k] = compact[base : base+nCols : base+nCols]
								}
								base := len(tbl.rows) * nCols
								row = compact[base : base+nCols : base+nCols]
							}
							if unusedSlabBytes > 0 {
								budget.releaseBytes(unusedSlabBytes)
								retainedSlabCharge -= unusedSlabBytes
							}
							if rowSlabHandle != nil {
								putPooledValuesSlab(rowSlabHandle)
								rowSlabHandle = nil
							}
							rowSlab = nil
						} else {
							return err
						}
					}
				}
			} else {
				if err := budget.addValues(row); err != nil {
					if captureRawDocs && capturedRawBytes > 0 && errors.Is(err, query.ErrMemoryLimitExceeded) && budget.used-capturedRawBytes <= budget.limit {
						dropSerialRawDocs()
					} else {
						return err
					}
				}
			}
		}
		var capturedRaw []byte
		if captureRawDocs && !dropRawDocs && !isStaged && len(raw) > 0 {
			if budget == nil || budget.limit <= 0 {
				capturedRaw = copyRawOwned(raw)
				anyRawCaptured = true
			} else if need := int64(len(raw)); budget.used <= budget.limit && need <= budget.limit-budget.used {
				budget.used += need
				capturedRawBytes += need
				capturedRaw = copyRawOwned(raw)
				anyRawCaptured = true
			}
		}
		visibleCount++
		if perm != nil {
			orderedRows[perm[i]] = row
			if captureRawDocs {
				orderedRawDocs[perm[i]] = capturedRaw
			}
		} else {
			tbl.rows = append(tbl.rows, row)
			if captureRawDocs {
				tbl.rawDocs = append(tbl.rawDocs, capturedRaw)
			}
		}
		return nil
	}

	if tx != nil {
		err = tx.VisitSortedBatch(name, sortedIDs, rawBuf[:0], handleRow)
	} else if readView != nil {
		err = readView.VisitSortedBatch(sortedIDs, rawBuf[:0], func(i int, id, raw []byte, _ collections.DocumentFormat, found bool) error {
			return handleRow(i, id, raw, found)
		})
	}
	if err != nil {
		return nil, err
	}
	keepSerialRawDocs := captureRawDocs && !dropRawDocs && anyRawCaptured
	if perm != nil {
		if keepSerialRawDocs {
			tbl.rawDocs = make([][]byte, 0, visibleCount)
		}
		for idx, r := range orderedRows {
			if r != nil {
				tbl.rows = append(tbl.rows, r)
				if keepSerialRawDocs {
					tbl.rawDocs = append(tbl.rawDocs, orderedRawDocs[idx])
				}
			}
		}
	} else if !keepSerialRawDocs {
		tbl.rawDocs = nil
	}
	if keepSerialRawDocs && len(tbl.rows) > 0 {
		if len(rawChunks) > 0 {
			tbl.pooledIDChunks = append(tbl.pooledIDChunks, rawChunks...)
			rawChunks = nil
		}
	} else if len(rawChunks) > 0 {
		putPooledIDChunks(rawChunks)
		rawChunks = nil
	}
	if len(tbl.rows) > 0 && rowSlab != nil && rowSlabHandle == nil && rowSlabPos < len(rowSlab) {
		// Unpooled sparse lookup slab (e.g. exact-fallback or above-class slab
		// with missing/invisible candidate IDs): compact populated rows into an
		// exact-size backing slice and refund unused candidate slots so
		// downstream join stages never inherit dead candidate charges.
		compact := make([]query.Value, rowSlabPos)
		copy(compact, rowSlab[:rowSlabPos])
		if perm != nil {
			idx := 0
			for sIdx := range sortedIDs {
				origIdx := perm[sIdx]
				if orderedRows[origIdx] != nil {
					base := idx * nCols
					orderedRows[origIdx] = compact[base : base+nCols : base+nCols]
					idx++
				}
			}
			tbl.rows = tbl.rows[:0]
			for _, r := range orderedRows {
				if r != nil {
					tbl.rows = append(tbl.rows, r)
				}
			}
		} else {
			for k := range tbl.rows {
				base := k * nCols
				tbl.rows[k] = compact[base : base+nCols : base+nCols]
			}
		}
		if budget != nil && budget.limit > 0 {
			unusedSlabBytes := int64(len(rowSlab)-rowSlabPos) * valSize
			budget.releaseBytes(unusedSlabBytes)
			retainedSlabCharge -= unusedSlabBytes
		}
		rowSlab = nil
	}
	if len(tbl.rows) > 0 {
		// Surviving rows retain the allocated backing slice; keep retainedSlabCharge
		// charged on budget.used (do not refund in defer).
		retainedSlabCharge = 0
		if rowSlabHandle != nil {
			// Also refund any unused candidate slots when this pooled slab is
			// returned to the pool (e.g. by evalMultiDMLJoin's defer release).
			if budget != nil && budget.limit > 0 && rowSlab != nil && rowSlabPos < len(rowSlab) {
				unusedSlabBytes := int64(len(rowSlab)-rowSlabPos) * valSize
				rowSlabHandle.slackBytes += unusedSlabBytes
				rowSlabHandle.budget = budget
			}
			tbl.pooledSlab = rowSlabHandle
			rowSlabHandle = nil
		}
	} else {
		tbl.rawDocs = nil
		tbl.releaseOwnedSlab()
		tbl.releaseOwnedIDChunks()
	}
	succeeded = true
	return tbl, nil
}

// testParallelPKLoadSlabRetryHook is an optional unit-test seam invoked when
// loadCollectionRowsByIDsParallel hits ErrMemoryLimitExceeded on its first
// attempt with a candidate row slab and retries without the slab.
var testParallelPKLoadSlabRetryHook func(hadPooledSlab bool)

func loadCollectionRowsByIDsParallel(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	readView *collections.CollectionReadView,
	meta collections.CollectionMeta,
	docFmt collections.DocumentFormat,
	stagedTemplateJSON map[string]map[string][]byte,
	name string,
	sortedIDs [][]byte,
	perm []int,
	cols []string,
	colToProj []int,
	projPaths []string,
	projRawNames []string,
	idSlotIdx int,
	bsonDocColIdx int,
	needDoc bool,
	baseMat *collections.StoredDocumentJSONMaterializer,
	baseProj *collections.RowFieldProjector,
	budget *memBudget,
	tbl *memTable,
	workers int,
) (*memTable, error) {
	if workers > len(sortedIDs) {
		workers = len(sortedIDs)
	}
	mats := make([]*collections.StoredDocumentJSONMaterializer, workers)
	projs := make([]*collections.RowFieldProjector, workers)
	mats[0] = baseMat
	projs[0] = baseProj
	defer func() {
		for i := 1; i < workers; i++ {
			if mats[i] != nil {
				_ = mats[i].Close()
			}
			if projs[i] != nil {
				_ = projs[i].Close()
			}
		}
	}()
	for i := 1; i < workers; i++ {
		if baseMat != nil {
			m, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			mats[i] = m
		}
		if baseProj != nil {
			p, err := baseProj.Clone()
			if err != nil {
				return nil, err
			}
			projs[i] = p
		}
	}

	nCols := len(cols)
	valSize := int64(unsafe.Sizeof(query.Value{}))
	hasBudgetLimit := budget != nil && budget.limit > 0
	omitDoc := multiDMLOmitDocFromCtx(ctx)
	captureRawDocs := multiDMLCaptureRawDocsFromCtx(ctx)

	var (
		sharedRowSlab []query.Value
		rowSlabHandle *pooledValuesSlab
	)
	if len(sortedIDs) > 0 && nCols > 0 {
		sharedRowSlab, rowSlabHandle = acquireValuesSlabForBudget(budget, len(sortedIDs), nCols)
	}
	var retainedSlabCharge int64
	if sharedRowSlab != nil && hasBudgetLimit {
		// Account for all retained candidate slots in sharedRowSlab upfront so
		// sparse lookups cannot bypass MaxMemoryBytes via unused slots.
		retainedSlabCharge = int64(len(sharedRowSlab)) * valSize
		budget.used += retainedSlabCharge
	}

	var (
		parUsed     atomic.Int64
		parRawUsed  atomic.Int64
		dropRawDocs atomic.Bool
	)
	if hasBudgetLimit {
		parUsed.Store(budget.used)
	}

	if omitDoc {
		tbl.rows, tbl.pooledRows = getPooledMemTableRows(len(sortedIDs))
	} else {
		tbl.rows = make([][]query.Value, 0, len(sortedIDs))
	}

	partRows := make([][][]query.Value, workers)
	var (
		partRawDocs   [][][]byte
		partRawBytes  []int64
		partRawChunks [][]*[]byte
		partRawAny    []bool
	)
	if captureRawDocs {
		partRawDocs = make([][][]byte, workers)
		partRawBytes = make([]int64, workers)
		partRawChunks = make([][]*[]byte, workers)
		partRawAny = make([]bool, workers)
	}
	partPos := make([][]int, workers)
	partIDChunks := make([][]*[]byte, workers)
	partBytes := make([]int64, workers)
	partSlabUsed := make([]int, workers)

	succeeded := false
	defer func() {
		if retainedSlabCharge > 0 {
			budget.releaseBytes(retainedSlabCharge)
		}
		if rowSlabHandle != nil {
			putPooledValuesSlab(rowSlabHandle)
		}
		if !succeeded {
			for w := 0; w < workers; w++ {
				if len(partIDChunks[w]) > 0 {
					putPooledIDChunks(partIDChunks[w])
					partIDChunks[w] = nil
				}
				if captureRawDocs && len(partRawChunks[w]) > 0 {
					putPooledIDChunks(partRawChunks[w])
					partRawChunks[w] = nil
				}
			}
			tbl.releaseOwnedSlab()
			tbl.releaseOwnedIDChunks()
		}
	}()

	runWorker := func(workerID, start, end int, iterate func(dst []byte, emit func(localIdx int, id, raw []byte, found bool) error) error) error {
		subCount := end - start
		var (
			rawBuf              = make([]byte, 0, 512)
			matBuf              []byte
			docSlab             []byte
			idChunk             []byte
			localPooledIDChunks []*[]byte
			localRawChunk       []byte
			localRawChunks      []*[]byte
			localRawAny         bool
			scalars             []collections.ProjectedScalar
			tuple               []query.Value
		)
		var (
			localBytes    int64
			localRawBytes int64
			localRawDocs  [][]byte
		)
		defer func() {
			if len(localPooledIDChunks) > 0 {
				partIDChunks[workerID] = localPooledIDChunks
			}
			if captureRawDocs {
				if dropRawDocs.Load() {
					if len(localRawChunks) > 0 {
						putPooledIDChunks(localRawChunks)
						localRawChunks = nil
					}
					localRawChunk = nil
					localRawDocs = nil
					localRawAny = false
					localRawBytes = 0
				} else if len(localRawChunks) > 0 {
					partRawChunks[workerID] = localRawChunks
				}
			}
		}()
		if len(projPaths) > 0 {
			scalars = make([]collections.ProjectedScalar, len(projPaths))
			tuple = make([]query.Value, len(projPaths))
		}
		localMat := mats[workerID]
		localProj := projs[workerID]
		var localRows [][]query.Value
		if perm == nil && omitDoc {
			localRows = tbl.rows[start:start:end]
		} else {
			localRows = make([][]query.Value, 0, subCount)
		}
		var localPos []int
		if perm != nil {
			localPos = make([]int, 0, subCount)
		}
		if captureRawDocs {
			localRawDocs = make([][]byte, 0, subCount)
		}
		var workerSlab []query.Value
		if sharedRowSlab != nil && nCols > 0 && end*nCols <= len(sharedRowSlab) {
			workerSlab = sharedRowSlab[start*nCols : end*nCols : end*nCols]
		}
		rowSlabPos := 0

		const (
			minIDChunkBytes = 4 << 10
			maxIDChunkBytes = 64 << 10
			maxChunkedIDLen = 16 << 10
		)
		nextIDChunkCap := minIDChunkBytes
		nextRawChunkCap := minIDChunkBytes
		copyBytesOwned := func(src []byte) []byte {
			if len(src) > maxChunkedIDLen {
				return append([]byte(nil), src...)
			}
			if len(idChunk)+len(src) > cap(idChunk) {
				chunkCap := nextIDChunkCap
				if chunkCap < len(src) {
					chunkCap = len(src)
				}
				if omitDoc {
					var h *[]byte
					idChunk, h = getPooledIDChunk(chunkCap)
					if h != nil {
						localPooledIDChunks = append(localPooledIDChunks, h)
					}
				} else {
					idChunk = make([]byte, 0, chunkCap)
				}
				if nextIDChunkCap < maxIDChunkBytes {
					nextIDChunkCap *= 4
					if nextIDChunkCap > maxIDChunkBytes {
						nextIDChunkCap = maxIDChunkBytes
					}
				}
			}
			s := len(idChunk)
			idChunk = append(idChunk, src...)
			return idChunk[s:len(idChunk):len(idChunk)]
		}
		copyRawOwned := func(src []byte) []byte {
			if len(src) > maxChunkedIDLen {
				return append([]byte(nil), src...)
			}
			if len(localRawChunk)+len(src) > cap(localRawChunk) {
				chunkCap := nextRawChunkCap
				if chunkCap < len(src) {
					chunkCap = len(src)
				}
				if omitDoc {
					var h *[]byte
					localRawChunk, h = getPooledIDChunk(chunkCap)
					if h != nil {
						localRawChunks = append(localRawChunks, h)
					}
				} else {
					localRawChunk = make([]byte, 0, chunkCap)
				}
				if nextRawChunkCap < maxIDChunkBytes {
					nextRawChunkCap *= 4
					if nextRawChunkCap > maxIDChunkBytes {
						nextRawChunkCap = maxIDChunkBytes
					}
				}
			}
			s := len(localRawChunk)
			localRawChunk = append(localRawChunk, src...)
			return localRawChunk[s:len(localRawChunk):len(localRawChunk)]
		}
		discardLocalRawDocs := func() {
			if len(localRawChunks) > 0 {
				putPooledIDChunks(localRawChunks)
				localRawChunks = nil
			}
			localRawChunk = nil
			nextRawChunkCap = minIDChunkBytes
			if len(localRawDocs) > 0 {
				clear(localRawDocs)
				localRawDocs = nil
			}
			// Keep parRawUsed unchanged until join so peer workers'
			// newUsed - parRawUsed checks remain consistent with parUsed.
			localRawBytes = 0
			localRawAny = false
		}
		cloneValOwned := func(v query.Value) query.Value {
			switch v.Kind {
			case query.KindString, query.KindBytes, query.KindObjectID:
				if len(v.Bytes) == 0 {
					return query.Value{Kind: v.Kind, I64: v.I64}
				}
				return query.Value{Kind: v.Kind, I64: v.I64, Bytes: copyBytesOwned(v.Bytes)}
			case query.KindArray, query.KindObject:
				return query.CloneValueOwned(v)
			default:
				return v
			}
		}

		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		err := iterate(rawBuf[:0], func(localIdx int, id, raw []byte, found bool) error {
			if localIdx&255 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if !found || raw == nil {
				return nil
			}
			var (
				rawJSON    []byte
				docVal     query.Value
				bsonDocVal query.Value
				isStaged   bool
			)
			if docFmt == collections.DocumentFormatTemplateV1 {
				if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, name, id); ok {
					rawJSON = stagedRaw
					isStaged = true
					if needDoc && len(stagedRaw) > 0 {
						s := len(docSlab)
						docSlab = append(docSlab, stagedRaw...)
						docVal = query.BytesValue(docSlab[s:len(docSlab):len(docSlab)])
					} else {
						docVal = query.NullValue()
					}
				} else if needDoc {
					if len(raw) > 0 && raw[0] != '{' && localMat != nil {
						var mErr error
						matBuf, mErr = localMat.MaterializeJSONInto(matBuf[:0], raw)
						if mErr != nil {
							return mErr
						}
						rawJSON = matBuf
					} else {
						rawJSON = raw
					}
					if len(rawJSON) > 0 {
						s := len(docSlab)
						docSlab = append(docSlab, rawJSON...)
						docVal = query.BytesValue(docSlab[s:len(docSlab):len(docSlab)])
					} else {
						docVal = query.NullValue()
					}
				} else {
					docVal = query.NullValue()
				}
			} else if !needDoc {
				docVal = query.NullValue()
			} else if docFmt == collections.DocumentFormatBSON {
				if len(raw) > 0 {
					if bsonDocColIdx >= 0 {
						bsonDocVal = rawBSONDocBytesValue(raw)
					}
					if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
						docVal = query.BytesValue(extJSON)
					} else {
						docVal = query.NullValue()
					}
				} else {
					bsonDocVal = query.NullValue()
					docVal = query.NullValue()
				}
			} else {
				if len(raw) > 0 {
					s := len(docSlab)
					docSlab = append(docSlab, raw...)
					docVal = query.BytesValue(docSlab[s:len(docSlab):len(docSlab)])
				} else {
					docVal = query.NullValue()
				}
			}

			if len(projPaths) > 0 {
				if isStaged {
					if err := extractJSONFieldsForTx(rawJSON, projPaths, meta.Options.RowSchema, tuple); err != nil {
						return err
					}
				} else if localProj != nil {
					if _, err := localProj.Extract(raw, scalars); err != nil {
						return err
					}
					if err := fillTupleFromScalarsForTx(col, docFmt, raw, projPaths, scalars, tuple); err != nil {
						return err
					}
					if meta.Options.RowSchema != nil {
						for pi, rawName := range projRawNames {
							tuple[pi] = coerceRowSchemaQueryValue(meta.Options.RowSchema, rawName, tuple[pi])
						}
					}
				} else {
					if err := extractDocFieldsWithoutColForTx(docFmt, raw, projPaths, meta.Options.RowSchema, tuple); err != nil {
						return err
					}
				}
			}

			var (
				row      []query.Value
				fromSlab bool
			)
			if workerSlab != nil && rowSlabPos+nCols <= len(workerSlab) {
				row = workerSlab[rowSlabPos : rowSlabPos+nCols : rowSlabPos+nCols]
				rowSlabPos += nCols
				fromSlab = true
			} else {
				row = make([]query.Value, nCols)
			}
			for ci := 0; ci < nCols; ci++ {
				if pi := colToProj[ci]; pi >= 0 {
					v := tuple[pi]
					if v.Kind == query.KindMissing {
						row[ci] = query.NullValue()
					} else {
						row[ci] = cloneValOwned(v)
					}
				} else if ci == idSlotIdx {
					if len(id) == 0 {
						row[ci] = query.StringValue("")
					} else {
						row[ci] = query.StringBytesValue(copyBytesOwned(id))
					}
				} else if ci == bsonDocColIdx {
					row[ci] = bsonDocVal
				} else {
					row[ci] = docVal
				}
			}
			if budget != nil {
				var rowBytes int64
				if fromSlab && hasBudgetLimit {
					// sharedRowSlab slots were pre-charged in parUsed upfront.
					rowBytes = estimateRowDynamicBytes(row)
				} else {
					rowBytes = int64(nCols)*valSize + estimateRowDynamicBytes(row)
				}
				if hasBudgetLimit {
					newUsed := parUsed.Add(rowBytes)
					if newUsed > budget.limit {
						if captureRawDocs && newUsed-parRawUsed.Load() <= budget.limit {
							dropRawDocs.Store(true)
							discardLocalRawDocs()
						} else {
							return query.ErrMemoryLimitExceeded
						}
					}
				}
				localBytes += rowBytes
			}
			if captureRawDocs && dropRawDocs.Load() && (localRawAny || len(localRawChunks) > 0 || localRawDocs != nil) {
				discardLocalRawDocs()
			}
			var capturedRaw []byte
			if captureRawDocs && !dropRawDocs.Load() && !isStaged && len(raw) > 0 {
				if !hasBudgetLimit {
					capturedRaw = copyRawOwned(raw)
					localRawAny = true
				} else {
					need := int64(len(raw))
					parLimit := budget.limit
					// Increment parRawUsed before CAS on parUsed so concurrent
					// mandatory-row checks never falsely reject a batch that fits
					// without optional rawDocs.
					parRawUsed.Add(need)
					accepted := false
					for {
						cur := parUsed.Load()
						if dropRawDocs.Load() || cur > parLimit || need > parLimit-cur {
							break
						}
						if parUsed.CompareAndSwap(cur, cur+need) {
							accepted = true
							break
						}
					}
					if accepted {
						localRawBytes += need
						capturedRaw = copyRawOwned(raw)
						localRawAny = true
					} else {
						parRawUsed.Add(-need)
					}
				}
			}
			localRows = append(localRows, row)
			if captureRawDocs && !dropRawDocs.Load() {
				localRawDocs = append(localRawDocs, capturedRaw)
			}
			if perm != nil {
				localPos = append(localPos, perm[start+localIdx])
			}
			return nil
		})
		if err != nil {
			return err
		}
		partRows[workerID] = localRows
		if captureRawDocs && !dropRawDocs.Load() {
			partRawDocs[workerID] = localRawDocs
			partRawBytes[workerID] = localRawBytes
			partRawAny[workerID] = localRawAny
		} else if captureRawDocs {
			discardLocalRawDocs()
		}
		partPos[workerID] = localPos
		partBytes[workerID] = localBytes
		partSlabUsed[workerID] = rowSlabPos
		return nil
	}

	runBatch := func() error {
		if tx != nil {
			return tx.RunSortedBatchRanges(ctx, name, sortedIDs, workers, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, bool) error) error) error {
				return runWorker(workerID, start, end, readSub)
			})
		}
		return readView.RunSortedBatchRanges(ctx, sortedIDs, workers, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, collections.DocumentFormat, bool) error) error) error {
			return runWorker(workerID, start, end, func(dst []byte, emit func(int, []byte, []byte, bool) error) error {
				return readSub(dst, func(localIdx int, id, raw []byte, _ collections.DocumentFormat, found bool) error {
					return emit(localIdx, id, raw, found)
				})
			})
		})
	}
	err := runBatch()
	if err != nil && errors.Is(err, query.ErrMemoryLimitExceeded) && hasBudgetLimit && sharedRowSlab != nil {
		if fn := testParallelPKLoadSlabRetryHook; fn != nil {
			fn(rowSlabHandle != nil)
		}
		// Refund the upfront candidate slab charge, return the pooled slab,
		// reset all partial worker state/chunks, and retry once without
		// sharedRowSlab so sparse bounded queries with large surviving payloads
		// do not falsely abort with ErrMemoryLimitExceeded.
		if retainedSlabCharge > 0 {
			budget.releaseBytes(retainedSlabCharge)
			retainedSlabCharge = 0
		}
		if rowSlabHandle != nil {
			putPooledValuesSlab(rowSlabHandle)
			rowSlabHandle = nil
		}
		sharedRowSlab = nil
		parUsed.Store(budget.used)
		parRawUsed.Store(0)
		dropRawDocs.Store(false)
		for w := 0; w < workers; w++ {
			if len(partIDChunks[w]) > 0 {
				putPooledIDChunks(partIDChunks[w])
				partIDChunks[w] = nil
			}
			if captureRawDocs && len(partRawChunks[w]) > 0 {
				putPooledIDChunks(partRawChunks[w])
				partRawChunks[w] = nil
			}
			partRows[w] = nil
			if captureRawDocs {
				partRawDocs[w] = nil
				partRawBytes[w] = 0
				partRawAny[w] = false
			}
			partPos[w] = nil
			partBytes[w] = 0
			partSlabUsed[w] = 0
		}
		if perm == nil && omitDoc {
			clear(tbl.rows[:len(sortedIDs)])
		}
		err = runBatch()
	}
	if err != nil {
		return nil, err
	}

	totalChunks := 0
	totalRows := 0
	totalSlabUsed := 0
	var totalRowBytes int64
	var totalRawBytes int64
	anyRawCaptured := false
	for w := 0; w < workers; w++ {
		totalChunks += len(partIDChunks[w])
		totalRows += len(partRows[w])
		totalSlabUsed += partSlabUsed[w]
		totalRowBytes += partBytes[w]
		if captureRawDocs {
			totalRawBytes += partRawBytes[w]
			if partRawAny[w] {
				anyRawCaptured = true
			}
		}
	}
	dropRaw := captureRawDocs && (dropRawDocs.Load() || !anyRawCaptured)
	if hasBudgetLimit && !dropRaw && (budget.used > budget.limit || totalRowBytes > budget.limit-budget.used || totalRawBytes > budget.limit-budget.used-totalRowBytes) {
		dropRaw = true
	}
	if captureRawDocs && dropRaw {
		for w := 0; w < workers; w++ {
			if len(partRawChunks[w]) > 0 {
				putPooledIDChunks(partRawChunks[w])
				partRawChunks[w] = nil
			}
			partRawDocs[w] = nil
		}
	}
	totalRawChunks := 0
	if captureRawDocs && !dropRaw {
		for w := 0; w < workers; w++ {
			totalRawChunks += len(partRawChunks[w])
		}
	}
	if totalChunks+totalRawChunks > 0 {
		tbl.pooledIDChunks = make([]*[]byte, 0, totalChunks+totalRawChunks)
		for w := 0; w < workers; w++ {
			tbl.pooledIDChunks = append(tbl.pooledIDChunks, partIDChunks[w]...)
			partIDChunks[w] = nil
		}
		if captureRawDocs && !dropRaw {
			for w := 0; w < workers; w++ {
				tbl.pooledIDChunks = append(tbl.pooledIDChunks, partRawChunks[w]...)
				partRawChunks[w] = nil
			}
		}
	}
	totalBytes := totalRowBytes
	if !dropRaw {
		totalBytes += totalRawBytes
	}
	if budget != nil && totalBytes > 0 {
		if err := budget.addBytes(totalBytes); err != nil {
			return nil, err
		}
	}
	if totalRows > 0 && sharedRowSlab != nil && (rowSlabHandle == nil || hasBudgetLimit) && totalSlabUsed < len(sharedRowSlab) {
		// Compact sparse survivors into an exact-size unpooled slice and refund
		// unused candidate slots immediately (also returning rowSlabHandle if pooled).
		compact := make([]query.Value, totalSlabUsed)
		off := 0
		for w := 0; w < workers; w++ {
			used := partSlabUsed[w]
			if used == 0 {
				continue
			}
			start := (len(sortedIDs) * w) / workers
			copy(compact[off:off+used], sharedRowSlab[start*nCols:start*nCols+used])
			rows := partRows[w]
			for j := range rows {
				base := off + j*nCols
				rows[j] = compact[base : base+nCols : base+nCols]
			}
			off += used
		}
		if hasBudgetLimit {
			unusedSlabBytes := int64(len(sharedRowSlab)-totalSlabUsed) * valSize
			budget.releaseBytes(unusedSlabBytes)
			retainedSlabCharge -= unusedSlabBytes
		}
		if rowSlabHandle != nil {
			putPooledValuesSlab(rowSlabHandle)
			rowSlabHandle = nil
		}
		sharedRowSlab = nil
	}

	keepRawDocs := captureRawDocs && !dropRaw
	if perm != nil {
		ordered := make([][]query.Value, len(sortedIDs))
		var orderedRawDocs [][]byte
		if keepRawDocs {
			orderedRawDocs = make([][]byte, len(sortedIDs))
		}
		for w := 0; w < workers; w++ {
			pos := partPos[w]
			rows := partRows[w]
			var raws [][]byte
			if keepRawDocs {
				raws = partRawDocs[w]
			}
			for j, origIdx := range pos {
				ordered[origIdx] = rows[j]
				if keepRawDocs {
					orderedRawDocs[origIdx] = raws[j]
				}
			}
		}
		if keepRawDocs && totalRows > 0 {
			tbl.rawDocs = make([][]byte, 0, totalRows)
		}
		for idx, r := range ordered {
			if r != nil {
				tbl.rows = append(tbl.rows, r)
				if keepRawDocs {
					tbl.rawDocs = append(tbl.rawDocs, orderedRawDocs[idx])
				}
			}
		}
	} else if omitDoc {
		outLen := 0
		if keepRawDocs && totalRows > 0 {
			tbl.rawDocs = make([][]byte, 0, totalRows)
		}
		for w := 0; w < workers; w++ {
			seg := partRows[w]
			if len(seg) == 0 {
				continue
			}
			wStart := (len(sortedIDs) * w) / workers
			if outLen != wStart {
				copy(tbl.rows[outLen:outLen+len(seg)], seg)
			}
			outLen += len(seg)
			if keepRawDocs {
				tbl.rawDocs = append(tbl.rawDocs, partRawDocs[w]...)
			}
		}
		tbl.rows = tbl.rows[:outLen]
	} else {
		if keepRawDocs && totalRows > 0 {
			tbl.rawDocs = make([][]byte, 0, totalRows)
		}
		for w := 0; w < workers; w++ {
			tbl.rows = append(tbl.rows, partRows[w]...)
			if keepRawDocs {
				tbl.rawDocs = append(tbl.rawDocs, partRawDocs[w]...)
			}
		}
	}

	if totalRows > 0 {
		// Surviving rows retain the allocated backing slice; keep retainedSlabCharge
		// charged on budget.used (do not refund in defer).
		retainedSlabCharge = 0
		if rowSlabHandle != nil {
			tbl.pooledSlab = rowSlabHandle
			rowSlabHandle = nil
		}
	} else {
		tbl.rawDocs = nil
		tbl.releaseOwnedSlab()
		tbl.releaseOwnedIDChunks()
	}
	succeeded = true
	return tbl, nil
}
