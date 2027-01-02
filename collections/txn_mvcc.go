package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/mappedresource"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
)

var (
	// ErrTxnConflict is returned when an optimistic concurrency check detects a
	// concurrent modification to a conflicting document since the transaction's
	// snapshot was opened. No partial mutations are applied.
	ErrTxnConflict = errors.New("collections: transaction write conflict")

	// ErrTxnClosed is returned when operating on a transaction that has already
	// been committed or aborted.
	ErrTxnClosed = errors.New("collections: transaction already committed or aborted")

	// ErrTxnReadOnly is returned when attempting a write inside a read-only
	// transaction.
	ErrTxnReadOnly          = errors.New("collections: transaction is read-only")
	ErrTxnUnsupportedSchema = errors.New("collections: transaction unsupported on collection schema")

	// ErrSavepointNotFound is returned when ROLLBACK TO SAVEPOINT or RELEASE
	// SAVEPOINT references a savepoint name that does not exist on the
	// transaction's active savepoint stack.
	ErrSavepointNotFound = errors.New("collections: savepoint does not exist")

	// ErrLockNotAvailable is returned when a row lock cannot be acquired
	// immediately under NOWAIT semantics (PostgreSQL SQLSTATE 55P03).
	ErrLockNotAvailable = errors.New("collections: could not obtain lock on row in relation")

	// ErrTxnRebaseUnsupported is returned when StageReadCommittedRebase is called
	// on a transaction whose isolation level is not IsolationReadCommitted.
	ErrTxnRebaseUnsupported = errors.New("collections: commit-time rebase requires READ COMMITTED isolation")

	errTxnLiveDocBufGrew = errors.New("collections: live doc buffer grew beyond batch cap")
)

// TxnReadCommittedRebaseFunc computes a rebased replacement document from the
// latest committed liveDoc when an intervening transaction modified the target
// key after this transaction's snapshot baseline was captured.
//
// Returning changed=false means liveDoc needs no physical modification (net no-op),
// while still validating constraints. Returning a non-nil err aborts Commit
// pre-publication and surfaces err directly to the caller (e.g. CHECK violation
// or integer overflow). The callback MUST be pure and MUST NOT re-enter tx.
type TxnReadCommittedRebaseFunc func(liveDoc []byte) (newDoc []byte, changed bool, err error)

// TxnReadCommittedRebaseBatchFunc computes a rebased replacement document for
// the idx-th key in a StageReadCommittedRebaseBatchIndexed call without
// allocating per-row closures. Callers MUST guarantee that the callback is
// pure, never mutates docBytes, returns either a newly allocated owned slice
// or nil when unchanged, and never re-enters tx.
type TxnReadCommittedRebaseBatchFunc func(idx int, docBytes []byte) ([]byte, bool, error)

// TxnReadCommittedRebaseStats reports diagnostic counters for commit-time
// READ COMMITTED row rebasing on a CollectionManager.
//
// Staged increments once per StageReadCommittedRebase call (so chained rebases
// on the same key count multiple times), whereas FastPathUnchanged and
// RebasedAtCommit count once per resolved rebase key at commit time.
type TxnReadCommittedRebaseStats struct {
	Staged            uint64
	FastPathUnchanged uint64
	RebasedAtCommit   uint64
	RebaseRejected    uint64
}

type txnRebaseCounters struct {
	staged            atomic.Uint64
	fastPathUnchanged atomic.Uint64
	rebasedAtCommit   atomic.Uint64
	rebaseRejected    atomic.Uint64
}

var (
	txnManagerRebaseCounters sync.Map // *CollectionManager -> *txnRebaseCounters

	// Diagnostic counters for commitNativeLocked Step 3 live-read fast paths.
	txnCommitLiveReadsSkipped   atomic.Uint64
	txnCommitLiveReadsPerformed atomic.Uint64
)

func getTxnRebaseCounters(m *CollectionManager) *txnRebaseCounters {
	if m == nil {
		return nil
	}
	if v, ok := txnManagerRebaseCounters.Load(m); ok {
		return v.(*txnRebaseCounters)
	}
	if m.isClosing() {
		return nil
	}
	c := &txnRebaseCounters{}
	actual, _ := txnManagerRebaseCounters.LoadOrStore(m, c)
	if m.isClosing() {
		txnManagerRebaseCounters.Delete(m)
		return nil
	}
	return actual.(*txnRebaseCounters)
}

// ReadCommittedRebaseStats returns a snapshot of the commit-time READ COMMITTED
// row-rebase diagnostic counters for this CollectionManager.
func (m *CollectionManager) ReadCommittedRebaseStats() TxnReadCommittedRebaseStats {
	if m == nil {
		return TxnReadCommittedRebaseStats{}
	}
	v, ok := txnManagerRebaseCounters.Load(m)
	if !ok {
		return TxnReadCommittedRebaseStats{}
	}
	c := v.(*txnRebaseCounters)
	return TxnReadCommittedRebaseStats{
		Staged:            c.staged.Load(),
		FastPathUnchanged: c.fastPathUnchanged.Load(),
		RebasedAtCommit:   c.rebasedAtCommit.Load(),
		RebaseRejected:    c.rebaseRejected.Load(),
	}
}

// RowLockMode specifies the strength of a transaction row-level lock.
type RowLockMode uint8

const (
	RowLockModeNone RowLockMode = iota
	RowLockModeUpdate
	RowLockModeNoKeyUpdate
	RowLockModeShare
	RowLockModeKeyShare
	RowLockModeRebaseCommit
)

func (m RowLockMode) isExclusive() bool {
	return m == RowLockModeUpdate || m == RowLockModeNoKeyUpdate || m == RowLockModeRebaseCommit
}

func (m RowLockMode) isStrictExclusive() bool {
	return m == RowLockModeUpdate || m == RowLockModeNoKeyUpdate
}

func rowLockModeSatisfies(held, requested RowLockMode) bool {
	if !requested.isExclusive() {
		return true
	}
	if requested == RowLockModeRebaseCommit {
		return held.isExclusive()
	}
	return held.isStrictExclusive()
}

func rowLockModesConflict(held, requested RowLockMode) bool {
	if held == RowLockModeNone || requested == RowLockModeNone {
		return false
	}
	if held == RowLockModeRebaseCommit && requested == RowLockModeRebaseCommit {
		return false
	}
	return held.isExclusive() || requested.isExclusive()
}

type txnRowLockQueueNode struct {
	tx            *Transaction
	entry         *txnRowLockEntry
	mode          RowLockMode
	ch            chan struct{}
	woken         bool
	checkDeadlock bool
	prev          *txnRowLockQueueNode
	next          *txnRowLockQueueNode
}

var txnRowLockEntryPool = sync.Pool{
	New: func() any {
		return &txnRowLockEntry{}
	},
}

func getTxnRowLockEntry() *txnRowLockEntry {
	return txnRowLockEntryPool.Get().(*txnRowLockEntry)
}

func putTxnRowLockEntry(entry *txnRowLockEntry) {
	entry.owner = nil
	entry.ownerMode = RowLockModeNone
	entry.holders = nil
	entry.waitHead = nil
	entry.waitTail = nil
	txnRowLockEntryPool.Put(entry)
}

type txnRowLockEntry struct {
	owner     *Transaction
	ownerMode RowLockMode
	holders   map[*Transaction]RowLockMode // nil unless >= 2 concurrent shared holders exist
	waitHead  *txnRowLockQueueNode         // FIFO waiter queue head (nil when uncontended)
	waitTail  *txnRowLockQueueNode         // FIFO waiter queue tail (nil when uncontended)
}

type txnRowLockQueued struct {
	key      txnKeyID
	shardIdx uint64
	node     *txnRowLockQueueNode
}

const (
	txnRowLockShards                      = 64
	txnRowLockShardIdleResetPeakThreshold = 1024
)

type txnRowLockShard struct {
	mu          sync.Mutex
	retired     bool
	locks       map[txnKeyID]*txnRowLockEntry
	peakEntries int
	_           [64]byte // cache-line padding to prevent false sharing across shards
}

const txnRowLockWaiterInlineCap = 4

type txnRowLockWaiter struct {
	key             txnKeyID
	mode            RowLockMode
	holdersLen      uint8
	inlineHolders   [txnRowLockWaiterInlineCap]*Transaction
	holdersOverflow []*Transaction
}

// makeTxnRowLockWaiter copies holders into the inline array (<= 4) or into a
// freshly allocated overflow slice (> 4). Safe when the caller may reuse or
// mutate holders afterwards.
func makeTxnRowLockWaiter(key txnKeyID, mode RowLockMode, holders []*Transaction) txnRowLockWaiter {
	w := txnRowLockWaiter{key: key, mode: mode}
	n := len(holders)
	if n == 0 {
		return w
	}
	if n <= txnRowLockWaiterInlineCap {
		copy(w.inlineHolders[:n], holders)
		w.holdersLen = uint8(n)
		return w
	}
	ov := make([]*Transaction, n)
	copy(ov, holders)
	w.holdersOverflow = ov
	return w
}

// takeTxnRowLockWaiter copies holders into the inline array (<= 4) or takes
// direct ownership of holders as holdersOverflow (> 4) with zero second copy.
// Callers passing > 4 holders must not reuse or mutate holders afterwards.
func takeTxnRowLockWaiter(key txnKeyID, mode RowLockMode, holders []*Transaction) txnRowLockWaiter {
	w := txnRowLockWaiter{key: key, mode: mode}
	n := len(holders)
	if n == 0 {
		return w
	}
	if n <= txnRowLockWaiterInlineCap {
		copy(w.inlineHolders[:n], holders)
		w.holdersLen = uint8(n)
		return w
	}
	w.holdersOverflow = holders
	return w
}

func (w *txnRowLockWaiter) numHolders() int {
	if n := len(w.holdersOverflow); n > 0 {
		return n
	}
	return int(w.holdersLen)
}

func (w *txnRowLockWaiter) holderAt(i int) *Transaction {
	if len(w.holdersOverflow) > 0 {
		return w.holdersOverflow[i]
	}
	return w.inlineHolders[i]
}

// pruneHolder removes all occurrences of holder from w and clears trailing
// pointers so GC never retains dead *Transaction references.
func (w *txnRowLockWaiter) pruneHolder(holder *Transaction) (remaining int, changed bool) {
	if ov := w.holdersOverflow; len(ov) > 0 {
		n := 0
		for _, h := range ov {
			if h != holder {
				ov[n] = h
				n++
			}
		}
		if n == len(ov) {
			return n, false
		}
		if n == 0 {
			clear(ov)
			w.holdersOverflow = nil
			return 0, true
		}
		if n <= txnRowLockWaiterInlineCap {
			copy(w.inlineHolders[:n], ov[:n])
			w.holdersLen = uint8(n)
			clear(ov)
			w.holdersOverflow = nil
			return n, true
		}
		clear(ov[n:])
		w.holdersOverflow = ov[:n]
		return n, true
	}
	oldLen := int(w.holdersLen)
	n := 0
	for i := 0; i < oldLen; i++ {
		h := w.inlineHolders[i]
		if h != holder {
			w.inlineHolders[n] = h
			n++
		}
	}
	if n == oldLen {
		return n, false
	}
	clear(w.inlineHolders[n:oldLen])
	w.holdersLen = uint8(n)
	return n, true
}

const (
	txnKeyVerShards                     = 64
	txnKeyVerMaxEntries                 = 65536
	txnKeyVerHardMaxEntries             = 4 * 1024 * 1024
	txnKeyVerShardMaxEntries            = txnKeyVerMaxEntries / txnKeyVerShards
	txnKeyVerShardHardMaxEntries        = txnKeyVerHardMaxEntries / txnKeyVerShards
	txnKeyVerIncrementalPruneThreshold  = 4096
	txnKeyVerIncrementalPruneShards     = 2
	txnKeyVerIncrementalPruneMaxEntries = 128
	txnKeyVerIncrementalPruneMaxProbes  = 512
	txnCollectionVerPruneThreshold      = 1024
	txnKeyVerShardKeySlabInitBytes      = 512
	txnKeyVerShardKeySlabChunkBytes     = 4096
	txnKeyVerShardKeySlabMaxKeySize     = 256
)

var (
	txnShardHashSeed    = maphash.MakeSeed()
	txnShardDocHashSeed = maphash.MakeSeed()
)

const txnMaxFreeColMaps = 4

type txnKeyVerColEntry struct {
	name string
	m    map[string]uint32
}

type txnInFlightSlotEntry struct {
	tag      uint64 // (uint64(colID) << txnKeyVerColShift) | (h & txnKeyVerHashMask)
	slot     *txnInFlightSlot
	bigKey   string
	smallKey [24]byte
	docLen   uint16
}

func (sl *txnInFlightSlotEntry) matchesKey(docKey string) bool {
	if len(docKey) <= len(sl.smallKey) {
		return int(sl.docLen) == len(docKey) && unsafeStringFromBytes(sl.smallKey[:sl.docLen]) == docKey
	}
	return sl.docLen == 0xFFFF && sl.bigKey == docKey
}

func (sl *txnInFlightSlotEntry) matches(tag uint64, docKey string) bool {
	return sl.tag == tag && sl.matchesKey(docKey)
}

type txnInFlightTable struct {
	slots        []txnInFlightSlotEntry
	count        int
	colCache     [4]string
	colCount     int
	colExtra     []string
	colExtraMap  map[string]uint16
	colSaturated bool
	overflow     map[txnKeyID]*txnInFlightSlot
}

func (t *txnInFlightTable) lookupColID(colName string) uint16 {
	n := t.colCount
	if n > len(t.colCache) {
		n = len(t.colCache)
	}
	for i := 0; i < n; i++ {
		if t.colCache[i] == colName {
			return uint16(i + 1)
		}
	}
	if t.colExtraMap != nil {
		return t.colExtraMap[colName]
	}
	return 0
}

func (t *txnInFlightTable) colNameForID(id uint16) string {
	if id == 0 {
		return ""
	}
	idx := int(id) - 1
	if idx < len(t.colCache) {
		return t.colCache[idx]
	}
	extraIdx := idx - len(t.colCache)
	if extraIdx >= 0 && extraIdx < len(t.colExtra) {
		return t.colExtra[extraIdx]
	}
	return ""
}

func (t *txnInFlightTable) compactColIDs() {
	if t.colCount == 0 {
		return
	}
	remap := make([]uint16, t.colCount+1)
	var newCache [4]string
	var newExtra []string
	var newExtraMap map[string]uint16
	newCount := 0
	for i := range t.slots {
		if t.slots[i].slot == nil {
			continue
		}
		oldID := uint16(t.slots[i].tag >> txnKeyVerColShift)
		newID := remap[oldID]
		if newID == 0 {
			name := t.colNameForID(oldID)
			newCount++
			newID = uint16(newCount)
			remap[oldID] = newID
			if newCount <= len(newCache) {
				newCache[newCount-1] = name
			} else {
				newExtra = append(newExtra, name)
				if newExtraMap == nil {
					newExtraMap = make(map[string]uint16)
				}
				newExtraMap[name] = newID
			}
		}
		t.slots[i].tag = txnKeyVerTag(newID, t.slots[i].tag)
	}
	t.colCache = newCache
	t.colCount = newCount
	t.colExtra = newExtra
	t.colExtraMap = newExtraMap
}

func (t *txnInFlightTable) internColID(colName string) (uint16, bool) {
	if id := t.lookupColID(colName); id != 0 {
		return id, true
	}
	if t.colCount < len(t.colCache) {
		owned := strings.Clone(colName)
		t.colCache[t.colCount] = owned
		t.colCount++
		return uint16(t.colCount), true
	}
	if t.colCount >= 0xFFFF {
		if t.colSaturated {
			return 0, false
		}
		t.compactColIDs()
		if t.colCount >= 0xFFFF {
			t.colSaturated = true
			return 0, false
		}
		t.colSaturated = false
		if t.colCount < len(t.colCache) {
			owned := strings.Clone(colName)
			t.colCache[t.colCount] = owned
			t.colCount++
			return uint16(t.colCount), true
		}
	}
	owned := strings.Clone(colName)
	t.colExtra = append(t.colExtra, owned)
	t.colCount++
	id := uint16(t.colCount)
	if t.colExtraMap == nil {
		t.colExtraMap = make(map[string]uint16)
	}
	t.colExtraMap[owned] = id
	return id, true
}

func (t *txnInFlightTable) len() int {
	return t.count
}

func (t *txnInFlightTable) get(colName, docKey string) *txnInFlightSlot {
	if t.count == 0 {
		return nil
	}
	return t.getHash(txnRebaseInFlightHash(colName, docKey), colName, docKey)
}

func (t *txnInFlightTable) getHash(h uint64, colName, docKey string) *txnInFlightSlot {
	if t.count == 0 {
		return nil
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	if colID := t.lookupColID(colName); colID != 0 && len(t.slots) > 0 {
		tag := txnKeyVerTag(colID, h)
		mask := uint64(len(t.slots) - 1)
		pos := tag & mask
		for {
			sl := &t.slots[pos]
			if sl.slot == nil {
				break
			}
			if sl.matches(tag, docKey) {
				return sl.slot
			}
			pos = (pos + 1) & mask
		}
	}
	if len(t.overflow) > 0 {
		return t.overflow[txnKeyID{collection: colName, docID: docKey}]
	}
	return nil
}

func (t *txnInFlightTable) grow(minCap int) {
	newCap := len(t.slots) * 2
	if newCap < 64 {
		newCap = 64
	}
	for newCap < minCap {
		newCap *= 2
	}
	oldSlots := t.slots
	newSlots := make([]txnInFlightSlotEntry, newCap)
	mask := uint64(newCap - 1)
	for i := range oldSlots {
		if oldSlots[i].slot == nil {
			continue
		}
		pos := oldSlots[i].tag & mask
		for newSlots[pos].slot != nil {
			pos = (pos + 1) & mask
		}
		newSlots[pos] = oldSlots[i]
	}
	t.slots = newSlots
}

func (t *txnInFlightTable) set(colName, docKey string, slot *txnInFlightSlot) {
	t.setHash(txnRebaseInFlightHash(colName, docKey), colName, docKey, slot)
}

func (t *txnInFlightTable) setHash(h uint64, colName, docKey string, slot *txnInFlightSlot) {
	_ = t.setHashHint(h, colName, docKey, slot)
}

func (t *txnInFlightTable) setHashHint(h uint64, colName, docKey string, slot *txnInFlightSlot) uint32 {
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	if len(t.overflow) > 0 {
		k := txnKeyID{collection: colName, docID: docKey}
		if _, exists := t.overflow[k]; exists {
			t.overflow[k] = slot
			return 0
		}
	}
	colID, ok := t.internColID(colName)
	if !ok {
		if t.overflow == nil {
			t.overflow = make(map[txnKeyID]*txnInFlightSlot)
		}
		owned := txnKeyID{collection: strings.Clone(colName), docID: strings.Clone(docKey)}
		t.overflow[owned] = slot
		t.count++
		return 0
	}
	slotCount := t.count - len(t.overflow)
	if len(t.slots) == 0 || (slotCount+1)*10 >= len(t.slots)*6 {
		t.grow(slotCount*2 + 16)
	}
	tag := txnKeyVerTag(colID, h)
	mask := uint64(len(t.slots) - 1)
	pos := tag & mask
	for {
		sl := &t.slots[pos]
		if sl.slot == nil {
			sl.tag = tag
			if len(docKey) <= len(sl.smallKey) {
				sl.docLen = uint16(len(docKey))
				copy(sl.smallKey[:], docKey)
				sl.bigKey = ""
			} else {
				sl.docLen = 0xFFFF
				sl.bigKey = strings.Clone(docKey)
			}
			sl.slot = slot
			t.count++
			if pos < uint64(^uint32(0)) {
				return uint32(pos + 1)
			}
			return 0
		}
		if sl.matches(tag, docKey) {
			sl.slot = slot
			if pos < uint64(^uint32(0)) {
				return uint32(pos + 1)
			}
			return 0
		}
		pos = (pos + 1) & mask
	}
}

func (t *txnInFlightTable) delAt(pos, mask uint64) {
	t.count--
	t.colSaturated = false
	// Backward-shift deletion preserves probe chains with zero tombstones.
	hole := pos
	cur := (hole + 1) & mask
	for {
		csl := &t.slots[cur]
		if csl.slot == nil {
			t.slots[hole] = txnInFlightSlotEntry{}
			return
		}
		ideal := csl.tag & mask
		if ((hole - ideal) & mask) < ((cur - ideal) & mask) {
			t.slots[hole] = *csl
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}

func (t *txnInFlightTable) del(colName, docKey string) {
	if t.count == 0 {
		return
	}
	t.delHash(txnRebaseInFlightHash(colName, docKey), colName, docKey)
}

func (t *txnInFlightTable) delHashHint(h uint64, colName, docKey string, hint uint32) {
	if t.count == 0 {
		return
	}
	if hint != 0 && len(t.slots) > 0 {
		pos := uint64(hint - 1)
		if pos < uint64(len(t.slots)) {
			sl := &t.slots[pos]
			if sl.slot != nil && (h == 0 || (sl.tag&txnKeyVerHashMask) == (h&txnKeyVerHashMask)) {
				colID := uint16(sl.tag >> txnKeyVerColShift)
				if colID != 0 && t.colNameForID(colID) == colName && sl.matchesKey(docKey) {
					t.delAt(pos, uint64(len(t.slots)-1))
					return
				}
			}
		}
	}
	t.delHash(h, colName, docKey)
}

func (t *txnInFlightTable) delHash(h uint64, colName, docKey string) {
	if t.count == 0 {
		return
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	if colID := t.lookupColID(colName); colID != 0 && len(t.slots) > 0 {
		tag := txnKeyVerTag(colID, h)
		mask := uint64(len(t.slots) - 1)
		pos := tag & mask
		for {
			sl := &t.slots[pos]
			if sl.slot == nil {
				break
			}
			if sl.matches(tag, docKey) {
				t.delAt(pos, mask)
				return
			}
			pos = (pos + 1) & mask
		}
	}
	if len(t.overflow) > 0 {
		k := txnKeyID{collection: colName, docID: docKey}
		if _, exists := t.overflow[k]; exists {
			delete(t.overflow, k)
			t.count--
			if len(t.overflow) == 0 {
				t.overflow = nil
			}
		}
	}
}

func (t *txnInFlightTable) clearAll() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	clear(t.colCache[:])
	t.colCount = 0
	t.colExtra = nil
	t.colExtraMap = nil
	t.colSaturated = false
	t.overflow = nil
	t.count = 0
}

func (t *txnInFlightTable) resetEmpty(oversized bool) {
	if t.count != 0 {
		return
	}
	if oversized || len(t.slots) > 2048 {
		t.slots = nil
	} else if len(t.slots) > 0 {
		clear(t.slots)
	}
	clear(t.colCache[:])
	t.colCount = 0
	t.colExtra = nil
	t.colExtraMap = nil
	t.colSaturated = false
	t.overflow = nil
}

type txnRebaseInFlightSlot struct {
	tag      uint64 // (uint64(colID) << txnKeyVerColShift) | (h & txnKeyVerHashMask)
	entry    *txnRebaseInFlightEntry
	bigKey   string
	smallKey [24]byte
	docLen   uint16
}

func (sl *txnRebaseInFlightSlot) matchesKey(docKey string) bool {
	if len(docKey) <= len(sl.smallKey) {
		return int(sl.docLen) == len(docKey) && unsafeStringFromBytes(sl.smallKey[:sl.docLen]) == docKey
	}
	return sl.docLen == 0xFFFF && sl.bigKey == docKey
}

func (sl *txnRebaseInFlightSlot) matches(tag uint64, docKey string) bool {
	return sl.tag == tag && sl.matchesKey(docKey)
}

type txnRebaseInFlightTable struct {
	slots        []txnRebaseInFlightSlot
	count        int
	colCache     [4]string
	colCount     int
	colExtra     []string
	colExtraMap  map[string]uint16
	colSaturated bool
	overflow     map[txnKeyID]*txnRebaseInFlightEntry
}

func (t *txnRebaseInFlightTable) lookupColID(colName string) uint16 {
	n := t.colCount
	if n > len(t.colCache) {
		n = len(t.colCache)
	}
	for i := 0; i < n; i++ {
		if t.colCache[i] == colName {
			return uint16(i + 1)
		}
	}
	if t.colExtraMap != nil {
		return t.colExtraMap[colName]
	}
	return 0
}

func (t *txnRebaseInFlightTable) colNameForID(id uint16) string {
	if id == 0 {
		return ""
	}
	idx := int(id) - 1
	if idx < len(t.colCache) {
		return t.colCache[idx]
	}
	extraIdx := idx - len(t.colCache)
	if extraIdx >= 0 && extraIdx < len(t.colExtra) {
		return t.colExtra[extraIdx]
	}
	return ""
}

func (t *txnRebaseInFlightTable) compactColIDs() {
	if t.colCount == 0 {
		return
	}
	remap := make([]uint16, t.colCount+1)
	var newCache [4]string
	var newExtra []string
	var newExtraMap map[string]uint16
	newCount := 0
	for i := range t.slots {
		if t.slots[i].entry == nil {
			continue
		}
		oldID := uint16(t.slots[i].tag >> txnKeyVerColShift)
		newID := remap[oldID]
		if newID == 0 {
			name := t.colNameForID(oldID)
			newCount++
			newID = uint16(newCount)
			remap[oldID] = newID
			if newCount <= len(newCache) {
				newCache[newCount-1] = name
			} else {
				newExtra = append(newExtra, name)
				if newExtraMap == nil {
					newExtraMap = make(map[string]uint16)
				}
				newExtraMap[name] = newID
			}
		}
		t.slots[i].tag = txnKeyVerTag(newID, t.slots[i].tag)
	}
	t.colCache = newCache
	t.colCount = newCount
	t.colExtra = newExtra
	t.colExtraMap = newExtraMap
}

func (t *txnRebaseInFlightTable) internColID(colName string) (uint16, bool) {
	if id := t.lookupColID(colName); id != 0 {
		return id, true
	}
	if t.colCount < len(t.colCache) {
		owned := strings.Clone(colName)
		t.colCache[t.colCount] = owned
		t.colCount++
		return uint16(t.colCount), true
	}
	if t.colCount >= 0xFFFF {
		if t.colSaturated {
			return 0, false
		}
		t.compactColIDs()
		if t.colCount >= 0xFFFF {
			t.colSaturated = true
			return 0, false
		}
		t.colSaturated = false
		if t.colCount < len(t.colCache) {
			owned := strings.Clone(colName)
			t.colCache[t.colCount] = owned
			t.colCount++
			return uint16(t.colCount), true
		}
	}
	owned := strings.Clone(colName)
	t.colExtra = append(t.colExtra, owned)
	t.colCount++
	id := uint16(t.colCount)
	if t.colExtraMap == nil {
		t.colExtraMap = make(map[string]uint16)
	}
	t.colExtraMap[owned] = id
	return id, true
}

// txnKeyShardAndHash computes BOTH the shard index (identical to
// txnKeyShardIndex) and the splitmix64-avalanched in-flight table hash
// (identical to txnRebaseInFlightHash) from a precomputed colHash and a
// SINGLE maphash.String call on docKey, outside any shard mutex.
func txnKeyShardAndHash(colHash uint64, docKey string) (int, uint64) {
	h2 := maphash.String(txnShardDocHashSeed, docKey)
	shardIdx := int((colHash ^ h2) & (txnKeyVerShards - 1))
	h := colHash ^ (h2 * 0x9e3779b97f4a7c15)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	if h == 0 {
		h = 1
	}
	return shardIdx, h
}

func txnRebaseInFlightHash(colName, docKey string) uint64 {
	h1 := maphash.String(txnShardHashSeed, colName)
	_, h := txnKeyShardAndHash(h1, docKey)
	return h
}

func (t *txnRebaseInFlightTable) len() int {
	return t.count
}

func (t *txnRebaseInFlightTable) get(colName, docKey string) *txnRebaseInFlightEntry {
	if t.count == 0 {
		return nil
	}
	return t.getHash(txnRebaseInFlightHash(colName, docKey), colName, docKey)
}

func (t *txnRebaseInFlightTable) getHash(h uint64, colName, docKey string) *txnRebaseInFlightEntry {
	if t.count == 0 {
		return nil
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	if colID := t.lookupColID(colName); colID != 0 && len(t.slots) > 0 {
		tag := txnKeyVerTag(colID, h)
		mask := uint64(len(t.slots) - 1)
		pos := tag & mask
		for {
			sl := &t.slots[pos]
			if sl.entry == nil {
				break
			}
			if sl.matches(tag, docKey) {
				return sl.entry
			}
			pos = (pos + 1) & mask
		}
	}
	if len(t.overflow) > 0 {
		return t.overflow[txnKeyID{collection: colName, docID: docKey}]
	}
	return nil
}

func (t *txnRebaseInFlightTable) grow(minCap int) {
	newCap := len(t.slots) * 2
	if newCap < 64 {
		newCap = 64
	}
	for newCap < minCap {
		newCap *= 2
	}
	oldSlots := t.slots
	newSlots := make([]txnRebaseInFlightSlot, newCap)
	mask := uint64(newCap - 1)
	for i := range oldSlots {
		if oldSlots[i].entry == nil {
			continue
		}
		pos := oldSlots[i].tag & mask
		for newSlots[pos].entry != nil {
			pos = (pos + 1) & mask
		}
		newSlots[pos] = oldSlots[i]
	}
	t.slots = newSlots
}

func (t *txnRebaseInFlightTable) incOrInsert(colName, docKey string) (wasExisting bool) {
	return t.incOrInsertHash(txnRebaseInFlightHash(colName, docKey), colName, docKey)
}

func (t *txnRebaseInFlightTable) incOrInsertHash(h uint64, colName, docKey string) (wasExisting bool) {
	wasExisting, _ = t.incOrInsertHashHint(h, colName, docKey)
	return wasExisting
}

func (t *txnRebaseInFlightTable) incOrInsertHashHint(h uint64, colName, docKey string) (wasExisting bool, hint uint32) {
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	if len(t.overflow) > 0 {
		k := txnKeyID{collection: colName, docID: docKey}
		if entry, exists := t.overflow[k]; exists {
			entry.refs++
			return true, 0
		}
	}
	colID, ok := t.internColID(colName)
	if !ok {
		if t.overflow == nil {
			t.overflow = make(map[txnKeyID]*txnRebaseInFlightEntry)
		}
		owned := txnKeyID{collection: strings.Clone(colName), docID: strings.Clone(docKey)}
		t.overflow[owned] = acquireTxnRebaseInFlightEntry()
		t.count++
		return false, 0
	}
	slotCount := t.count - len(t.overflow)
	if len(t.slots) == 0 || (slotCount+1)*10 >= len(t.slots)*6 {
		t.grow(slotCount*2 + 16)
	}
	tag := txnKeyVerTag(colID, h)
	mask := uint64(len(t.slots) - 1)
	pos := tag & mask
	for {
		sl := &t.slots[pos]
		if sl.entry == nil {
			sl.tag = tag
			if len(docKey) <= len(sl.smallKey) {
				sl.docLen = uint16(len(docKey))
				copy(sl.smallKey[:], docKey)
				sl.bigKey = ""
			} else {
				sl.docLen = 0xFFFF
				sl.bigKey = strings.Clone(docKey)
			}
			sl.entry = acquireTxnRebaseInFlightEntry()
			t.count++
			if pos < uint64(^uint32(0)) {
				return false, uint32(pos + 1)
			}
			return false, 0
		}
		if sl.matches(tag, docKey) {
			sl.entry.refs++
			if pos < uint64(^uint32(0)) {
				return true, uint32(pos + 1)
			}
			return true, 0
		}
		pos = (pos + 1) & mask
	}
}

func (t *txnRebaseInFlightTable) decAt(pos, mask uint64) *txnRebaseInFlightEntry {
	entry := t.slots[pos].entry
	entry.refs--
	if entry.refs > 0 {
		return nil
	}
	entry.slot.close()
	t.count--
	t.colSaturated = false
	// Backward-shift deletion preserves probe chains with zero tombstones.
	hole := pos
	cur := (hole + 1) & mask
	for {
		csl := &t.slots[cur]
		if csl.entry == nil {
			t.slots[hole] = txnRebaseInFlightSlot{}
			return entry
		}
		ideal := csl.tag & mask
		if ((hole - ideal) & mask) < ((cur - ideal) & mask) {
			t.slots[hole] = *csl
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}

func (t *txnRebaseInFlightTable) decOrDelete(colName, docKey string) *txnRebaseInFlightEntry {
	if t.count == 0 {
		return nil
	}
	return t.decOrDeleteHash(txnRebaseInFlightHash(colName, docKey), colName, docKey)
}

func (t *txnRebaseInFlightTable) decOrDeleteHashHint(h uint64, colName, docKey string, hint uint32) *txnRebaseInFlightEntry {
	if t.count == 0 {
		return nil
	}
	if hint != 0 && len(t.slots) > 0 {
		pos := uint64(hint - 1)
		if pos < uint64(len(t.slots)) {
			sl := &t.slots[pos]
			if sl.entry != nil && (h == 0 || (sl.tag&txnKeyVerHashMask) == (h&txnKeyVerHashMask)) {
				colID := uint16(sl.tag >> txnKeyVerColShift)
				if colID != 0 && t.colNameForID(colID) == colName && sl.matchesKey(docKey) {
					return t.decAt(pos, uint64(len(t.slots)-1))
				}
			}
		}
	}
	return t.decOrDeleteHash(h, colName, docKey)
}

func (t *txnRebaseInFlightTable) decOrDeleteHash(h uint64, colName, docKey string) *txnRebaseInFlightEntry {
	if t.count == 0 {
		return nil
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	if colID := t.lookupColID(colName); colID != 0 && len(t.slots) > 0 {
		tag := txnKeyVerTag(colID, h)
		mask := uint64(len(t.slots) - 1)
		pos := tag & mask
		for {
			sl := &t.slots[pos]
			if sl.entry == nil {
				break
			}
			if sl.matches(tag, docKey) {
				return t.decAt(pos, mask)
			}
			pos = (pos + 1) & mask
		}
	}
	if len(t.overflow) > 0 {
		k := txnKeyID{collection: colName, docID: docKey}
		if entry, exists := t.overflow[k]; exists {
			entry.refs--
			if entry.refs > 0 {
				return nil
			}
			entry.slot.close()
			delete(t.overflow, k)
			t.count--
			if len(t.overflow) == 0 {
				t.overflow = nil
			}
			return entry
		}
	}
	return nil
}

func (t *txnRebaseInFlightTable) resetEmpty() {
	if t.count != 0 {
		return
	}
	if len(t.slots) > 2048 {
		t.slots = nil
	} else if len(t.slots) > 0 {
		clear(t.slots)
	}
	clear(t.colCache[:])
	t.colCount = 0
	t.colExtra = nil
	t.colExtraMap = nil
	t.colSaturated = false
	t.overflow = nil
}

const (
	txnKeyVerHashMask = uint64(0x0000ffffffffffff)
	txnKeyVerColShift = 48
)

type txnKeyVerSlot struct {
	tag    uint64 // (uint64(colID) << 48) | (h & txnKeyVerHashMask); 0 = empty (colID >= 1)
	docKey string
	seq    uint64
}

type txnKeyVerTable struct {
	slots        []txnKeyVerSlot
	count        int
	colCache     [4]string
	colCount     int
	colExtra     []string
	colExtraMap  map[string]uint16
	colSaturated bool
	gen          uint32
}

func (t *txnKeyVerTable) bumpGen() {
	t.gen++
	if t.gen == 0 {
		t.gen = 1
	}
}

func txnKeyVerTag(colID uint16, h uint64) uint64 {
	return (uint64(colID) << txnKeyVerColShift) | (h & txnKeyVerHashMask)
}

func (t *txnKeyVerTable) lookupColID(colName string) uint16 {
	if t.colCount > 0 && t.colCache[0] == colName {
		return 1
	}
	for i := 1; i < t.colCount; i++ {
		if t.colCache[i] == colName {
			return uint16(i + 1)
		}
	}
	if t.colExtraMap != nil {
		return t.colExtraMap[colName]
	}
	return 0
}

func (t *txnKeyVerTable) colNameForID(id uint16) string {
	if id == 0 {
		return ""
	}
	idx := int(id - 1)
	if idx < t.colCount {
		return t.colCache[idx]
	}
	extraIdx := idx - len(t.colCache)
	if extraIdx >= 0 && extraIdx < len(t.colExtra) {
		return t.colExtra[extraIdx]
	}
	return ""
}

func (t *txnKeyVerTable) slotColName(sl txnKeyVerSlot) string {
	if sl.tag == 0 {
		return ""
	}
	return t.colNameForID(uint16(sl.tag >> txnKeyVerColShift))
}

func (t *txnKeyVerTable) compactColIDs() {
	remap := make(map[uint16]uint16, t.colCount+len(t.colExtra))
	var newCache [4]string
	newCount := 0
	var newExtra []string
	var newExtraMap map[string]uint16
	for i := range t.slots {
		sl := &t.slots[i]
		if sl.tag == 0 {
			continue
		}
		oldID := uint16(sl.tag >> txnKeyVerColShift)
		newID, ok := remap[oldID]
		if !ok {
			name := t.colNameForID(oldID)
			if newCount < len(newCache) {
				newCache[newCount] = name
				newCount++
				newID = uint16(newCount)
			} else {
				if newExtraMap == nil {
					newExtraMap = make(map[string]uint16, 8)
				}
				newExtra = append(newExtra, name)
				newID = uint16(len(newCache) + len(newExtra))
				newExtraMap[name] = newID
			}
			remap[oldID] = newID
		}
		sl.tag = txnKeyVerTag(newID, sl.tag)
	}
	t.colCache = newCache
	t.colCount = newCount
	t.colExtra = newExtra
	t.colExtraMap = newExtraMap
	t.bumpGen()
}

func (t *txnKeyVerTable) internColID(colName string) (uint16, bool) {
	if id := t.lookupColID(colName); id != 0 {
		return id, true
	}
	if t.colCount+len(t.colExtra) >= 0xFFFF {
		if t.colSaturated {
			return 0, false
		}
		t.compactColIDs()
		if t.colCount+len(t.colExtra) >= 0xFFFF {
			t.colSaturated = true
			return 0, false
		}
		t.colSaturated = false
	}
	owned := strings.Clone(colName)
	if t.colCount < len(t.colCache) {
		t.colCache[t.colCount] = owned
		t.colCount++
		return uint16(t.colCount), true
	}
	if t.colExtraMap == nil {
		t.colExtraMap = make(map[string]uint16, 4)
	}
	t.colExtra = append(t.colExtra, owned)
	id := uint16(len(t.colCache) + len(t.colExtra))
	t.colExtraMap[owned] = id
	return id, true
}

func (t *txnKeyVerTable) grow() {
	newCap := len(t.slots) * 2
	if newCap < 256 {
		newCap = 256
	}
	newSlots := make([]txnKeyVerSlot, newCap)
	mask := uint64(newCap - 1)
	for i := range t.slots {
		sl := &t.slots[i]
		if sl.tag == 0 {
			continue
		}
		pos := sl.tag & mask
		for newSlots[pos].tag != 0 {
			pos = (pos + 1) & mask
		}
		newSlots[pos] = *sl
	}
	t.slots = newSlots
	t.bumpGen()
}

func (t *txnKeyVerTable) getHash(h uint64, colName, docKey string) (uint64, bool) {
	if t.count == 0 || len(t.slots) == 0 {
		return 0, false
	}
	colID := t.lookupColID(colName)
	if colID == 0 {
		return 0, false
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	tag := txnKeyVerTag(colID, h)
	mask := uint64(len(t.slots) - 1)
	pos := h & mask
	for {
		sl := &t.slots[pos]
		if sl.tag == 0 {
			return 0, false
		}
		if sl.tag == tag && sl.docKey == docKey {
			return sl.seq, true
		}
		pos = (pos + 1) & mask
	}
}

func (t *txnKeyVerTable) getHashHint(h uint64, colName, docKey string) (uint64, uint32, uint32, bool) {
	if t.count == 0 || len(t.slots) == 0 {
		return 0, 0, 0, false
	}
	colID := t.lookupColID(colName)
	if colID == 0 {
		return 0, 0, 0, false
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	tag := txnKeyVerTag(colID, h)
	mask := uint64(len(t.slots) - 1)
	pos := h & mask
	for {
		sl := &t.slots[pos]
		if sl.tag == 0 {
			return 0, 0, 0, false
		}
		if sl.tag == tag && sl.docKey == docKey {
			if t.gen == 0 {
				t.gen = 1
			}
			return sl.seq, uint32(pos + 1), t.gen, true
		}
		pos = (pos + 1) & mask
	}
}

func (t *txnKeyVerTable) updateExistingHashHint(newSeq uint64, hint, gen uint32) bool {
	if hint == 0 || gen == 0 || gen != t.gen || t.count == 0 {
		return false
	}
	idx := int(hint - 1)
	if idx >= len(t.slots) {
		return false
	}
	sl := &t.slots[idx]
	if sl.tag == 0 {
		return false
	}
	if newSeq > sl.seq {
		sl.seq = newSeq
	}
	return true
}

// updateExistingHashHintKey updates an existing entry using a cached slot hint.
// When gen matches t.gen, it takes the O(1) unchecked path (no delete, grow,
// compactColIDs, or reset occurred since getHashHint). When an unrelated
// deleteAtCounted (or any layout change) bumped t.gen, it verifies directly at
// hint-1 that the slot still holds the exact (colName, docKey) key via hash
// mask, docKey, and O(1) colNameForID before falling back to linear probing.
func (t *txnKeyVerTable) updateExistingHashHintKey(h uint64, colName, docKey string, newSeq uint64, hint, gen uint32) bool {
	if hint == 0 || t.count == 0 {
		return false
	}
	idx := int(hint - 1)
	if idx >= len(t.slots) {
		return false
	}
	sl := &t.slots[idx]
	if sl.tag == 0 {
		return false
	}
	if gen != 0 && gen == t.gen {
		if newSeq > sl.seq {
			sl.seq = newSeq
		}
		return true
	}
	if h != 0 && (sl.tag&txnKeyVerHashMask) != (h&txnKeyVerHashMask) {
		return false
	}
	colID := uint16(sl.tag >> txnKeyVerColShift)
	if colID == 0 || sl.docKey != docKey || t.colNameForID(colID) != colName {
		return false
	}
	if newSeq > sl.seq {
		sl.seq = newSeq
	}
	return true
}

func (t *txnKeyVerTable) updateExistingHash(h uint64, colName, docKey string, newSeq uint64) bool {
	if t.count == 0 || len(t.slots) == 0 {
		return false
	}
	colID := t.lookupColID(colName)
	if colID == 0 {
		return false
	}
	if h == 0 {
		h = txnRebaseInFlightHash(colName, docKey)
	}
	tag := txnKeyVerTag(colID, h)
	mask := uint64(len(t.slots) - 1)
	pos := h & mask
	for {
		sl := &t.slots[pos]
		if sl.tag == 0 {
			return false
		}
		if sl.tag == tag && sl.docKey == docKey {
			if newSeq > sl.seq {
				sl.seq = newSeq
			}
			return true
		}
		pos = (pos + 1) & mask
	}
}

func (t *txnKeyVerTable) insertOwnedHash(h uint64, colName, ownedDocKey string, newSeq uint64) bool {
	if h == 0 {
		h = txnRebaseInFlightHash(colName, ownedDocKey)
	}
	colID, ok := t.internColID(colName)
	if !ok {
		return false
	}
	if len(t.slots) == 0 || (t.count+1)*10 >= len(t.slots)*6 {
		t.grow()
	}
	tag := txnKeyVerTag(colID, h)
	mask := uint64(len(t.slots) - 1)
	pos := h & mask
	for {
		sl := &t.slots[pos]
		if sl.tag == 0 {
			if t.gen == 0 {
				t.gen = 1
			}
			*sl = txnKeyVerSlot{
				tag:    tag,
				docKey: ownedDocKey,
				seq:    newSeq,
			}
			t.count++
			return true
		}
		if sl.tag == tag && sl.docKey == ownedDocKey {
			if newSeq > sl.seq {
				sl.seq = newSeq
			}
			return true
		}
		pos = (pos + 1) & mask
	}
}

func (t *txnKeyVerTable) deleteAt(hole uint64) {
	_ = t.deleteAtCounted(hole)
}

func (t *txnKeyVerTable) deleteAtCounted(hole uint64) int {
	mask := uint64(len(t.slots) - 1)
	t.count--
	t.colSaturated = false
	t.bumpGen()
	steps := 1
	cur := (hole + 1) & mask
	for {
		csl := &t.slots[cur]
		if csl.tag == 0 {
			t.slots[hole] = txnKeyVerSlot{}
			return steps
		}
		steps++
		ideal := csl.tag & mask
		if ((hole - ideal) & mask) < ((cur - ideal) & mask) {
			t.slots[hole] = *csl
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}

func (t *txnKeyVerTable) pruneOlderThan(minSeq uint64) (deleted int, minRemaining uint64) {
	if t.count == 0 || len(t.slots) == 0 {
		return 0, 0
	}
	for pos := 0; pos < len(t.slots); {
		sl := &t.slots[pos]
		if sl.tag == 0 {
			pos++
			continue
		}
		if sl.seq <= minSeq {
			t.deleteAt(uint64(pos))
			deleted++
			continue
		}
		if minRemaining == 0 || sl.seq < minRemaining {
			minRemaining = sl.seq
		}
		pos++
	}
	return deleted, minRemaining
}

func (t *txnKeyVerTable) reset(dropBacking bool) {
	t.count = 0
	t.colSaturated = false
	for i := 0; i < t.colCount; i++ {
		t.colCache[i] = ""
	}
	t.colCount = 0
	t.colExtra = nil
	t.colExtraMap = nil
	if dropBacking || len(t.slots) > txnKeyVerShardMaxEntries*8 {
		t.slots = nil
	} else if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.bumpGen()
}

type txnKeyVerShard struct {
	mu                    sync.Mutex
	keyVersTbl            txnKeyVerTable
	entryCount            int
	keySlab               []byte
	keySlabOff            int
	inFlight              txnInFlightTable
	inFlightRebase        txnRebaseInFlightTable
	changeSeq             uint64
	changeSeqAtomic       atomic.Uint64
	pruneAt               int
	peakEntries           int
	inFlightPeak          int
	evictedSeq            uint64
	minVer                uint64
	minVerAtomic          atomic.Uint64
	pruneScannedSeq       uint64
	pruneScannedSeqAtomic atomic.Uint64
	pruneEmptyScans       uint8
	pruneScanStaleInsert  bool
	pruneScanPos          int
	pruneScanLen          int
	pruneScanMinSeq       uint64
	pruneScanMinRem       uint64
	pruneGrowSkipCap      int
	pruneGrowFreed        int
	_                     [16]byte // cache-line padding to prevent false sharing across shards
}

func (s *txnKeyVerShard) clearPruneGrowSkipLocked() {
	s.pruneGrowSkipCap = 0
	s.pruneGrowFreed = 0
}

func (s *txnKeyVerShard) recordPruneGrowFreedLocked(deleted int) {
	if deleted <= 0 || s.pruneGrowSkipCap == 0 {
		return
	}
	nSlots := len(s.keyVersTbl.slots)
	if nSlots != s.pruneGrowSkipCap {
		s.clearPruneGrowSkipLocked()
		return
	}
	s.pruneGrowFreed += deleted
	if s.pruneGrowFreed >= nSlots/8 {
		s.clearPruneGrowSkipLocked()
	}
}

func (s *txnKeyVerShard) resetPruneSweepLocked() {
	s.pruneScanPos = 0
	s.pruneScanLen = 0
	s.pruneScanMinSeq = 0
	s.pruneScanMinRem = 0
	s.pruneScanStaleInsert = false
}

func (s *txnKeyVerShard) recordInsertedSeqForPruneLocked(ver uint64) {
	if ver == 0 {
		return
	}
	if s.pruneScanLen != 0 {
		if ver <= s.pruneScanMinSeq {
			s.pruneScanStaleInsert = true
		}
		if s.pruneScanMinRem == 0 || ver < s.pruneScanMinRem {
			s.pruneScanMinRem = ver
		}
	}
	if s.pruneScannedSeq != 0 && ver <= s.pruneScannedSeq {
		s.setPruneScannedSeqLocked(0)
	}
}

func (s *txnKeyVerShard) bumpChangeSeqLocked() {
	s.changeSeq++
	s.changeSeqAtomic.Store(s.changeSeq)
}

func (s *txnKeyVerShard) getKeyVerLocked(k txnKeyID) (uint64, bool) {
	h := txnRebaseInFlightHash(k.collection, k.docID)
	return s.keyVersTbl.getHash(h, k.collection, k.docID)
}

func (s *txnKeyVerShard) setKeyVerLocked(k txnKeyID, ver uint64) {
	h := txnRebaseInFlightHash(k.collection, k.docID)
	if s.keyVersTbl.updateExistingHash(h, k.collection, k.docID, ver) {
		return
	}
	ownedDoc := s.internDocIDLocked(k.docID)
	prevCap := len(s.keyVersTbl.slots)
	inserted := s.keyVersTbl.insertOwnedHash(h, k.collection, ownedDoc, ver)
	if len(s.keyVersTbl.slots) != prevCap {
		s.clearPruneGrowSkipLocked()
	}
	if !inserted {
		if ver > s.evictedSeq {
			s.evictedSeq = ver
			s.bumpChangeSeqLocked()
		}
		return
	}
	s.entryCount = s.keyVersTbl.count
	s.recordInsertedSeqForPruneLocked(ver)
}

func (s *txnKeyVerShard) resetEmptyKeyVerBackingLocked() {
	s.entryCount = 0
	s.keyVersTbl.reset(len(s.keyVersTbl.slots) > txnKeyVerShardMaxEntries*8)
	if cap(s.keySlab) > txnKeyVerShardKeySlabChunkBytes {
		s.keySlab = nil
	}
	s.keySlabOff = 0
	s.clearPruneGrowSkipLocked()
	s.resetPruneSweepLocked()
}

func (s *txnKeyVerShard) internDocIDLocked(docID string) string {
	n := len(docID)
	if n == 0 {
		return ""
	}
	if n > txnKeyVerShardKeySlabMaxKeySize {
		return strings.Clone(docID)
	}
	if len(s.keySlab)-s.keySlabOff < n {
		nextCap := txnKeyVerShardKeySlabInitBytes
		if cur := len(s.keySlab); cur > 0 {
			nextCap = cur * 2
			if nextCap > txnKeyVerShardKeySlabChunkBytes {
				nextCap = txnKeyVerShardKeySlabChunkBytes
			}
		}
		if nextCap < n {
			nextCap = n
		}
		s.keySlab = make([]byte, nextCap)
		s.keySlabOff = 0
	}
	start := s.keySlabOff
	end := start + n
	copy(s.keySlab[start:end], docID)
	s.keySlabOff = end
	return unsafeStringFromBytes(s.keySlab[start:end])
}

func (s *txnKeyVerShard) setMinVerLocked(ver uint64) {
	s.minVer = ver
	s.minVerAtomic.Store(ver)
}

func (s *txnKeyVerShard) setPruneScannedSeqLocked(seq uint64) {
	s.pruneScannedSeq = seq
	s.pruneScannedSeqAtomic.Store(seq)
}

type txnCommitShardTable struct {
	shards                  [txnKeyVerShards]txnKeyVerShard
	dirtyMask               atomic.Uint64
	nativeSeqFence          sync.RWMutex
	nativeSeqFenceLockFn    func()
	nativeSeqFenceUnlockFn  func()
	colVerMu                sync.Mutex
	colVerDirty             atomic.Bool
	inFlightCols            map[string]int
	collectionVer           map[string]uint64
	colVerPruneAt           int
	inFlightCount           atomic.Int64
	commitSerialized        atomic.Bool
	evictedSeqMax           atomic.Uint64
	totalKeyVer             atomic.Int64
	reclaimShardScans       atomic.Uint64
	pruneCursor             atomic.Uint32
	incrementalPruneLocks   atomic.Uint64
	incrementalPruneEntries atomic.Uint64
	incrementalPruneProbes  atomic.Uint64
}

func txnKeyShardIndex(colName, docKey string) int {
	h1 := maphash.String(txnShardHashSeed, colName)
	h2 := maphash.String(txnShardDocHashSeed, docKey)
	return int((h1 ^ h2) & (txnKeyVerShards - 1))
}

func (cs *txnCommitShardTable) hasCommitInFlight() bool {
	return cs.inFlightCount.Load() > 0 || cs.commitSerialized.Load()
}

func (cs *txnCommitShardTable) recordEvictedSeq(seq uint64) {
	for {
		cur := cs.evictedSeqMax.Load()
		if seq <= cur || cs.evictedSeqMax.CompareAndSwap(cur, seq) {
			return
		}
	}
}

func (cs *txnCommitShardTable) lockShardMask(mask uint64) {
	for m := mask; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		cs.shards[idx].mu.Lock()
	}
}

func (cs *txnCommitShardTable) unlockShardMask(mask uint64) {
	for m := mask; m != 0; {
		idx := 63 - bits.LeadingZeros64(m)
		cs.shards[idx].mu.Unlock()
		m &^= uint64(1) << uint(idx)
	}
}

func (cs *txnCommitShardTable) markShardDirty(idx int) {
	bit := uint64(1) << uint(idx)
	if cs.dirtyMask.Load()&bit != 0 {
		return
	}
	cs.dirtyMask.Or(bit)
}

func (cs *txnCommitShardTable) tryReserveKeyVerSlot() bool {
	for {
		cur := cs.totalKeyVer.Load()
		if cur >= txnKeyVerHardMaxEntries {
			return false
		}
		if cs.totalKeyVer.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// tryReserveKeyVerSlots reserves up to maxWant global keyVer budget slots in a
// single CAS loop outside shard locks. To avoid starving existing-key updates
// or causing spurious hard evictions near the hard cap, batch reservations stop
// at 87.5% of txnKeyVerHardMaxEntries and fall back to per-key reservation.
func (cs *txnCommitShardTable) tryReserveKeyVerSlots(maxWant int) int {
	if maxWant <= 0 {
		return 0
	}
	const batchCap = int64(txnKeyVerHardMaxEntries - txnKeyVerHardMaxEntries/8)
	want64 := int64(maxWant)
	for {
		cur := cs.totalKeyVer.Load()
		if cur >= batchCap {
			return 0
		}
		headroom := batchCap - cur
		want := want64
		if want > headroom {
			want = headroom
		}
		if cs.totalKeyVer.CompareAndSwap(cur, cur+want) {
			return int(want)
		}
	}
}

func (cs *txnCommitShardTable) pruneStaleShardLocked(s *txnKeyVerShard, minSeq uint64) int {
	deleted, minRemaining := s.keyVersTbl.pruneOlderThan(minSeq)
	if deleted > 0 {
		s.entryCount = s.keyVersTbl.count
	}
	if s.entryCount == 0 {
		s.resetEmptyKeyVerBackingLocked()
	} else if deleted > 0 {
		s.recordPruneGrowFreedLocked(deleted)
	}
	s.setMinVerLocked(minRemaining)
	s.setPruneScannedSeqLocked(0)
	s.resetPruneSweepLocked()
	s.pruneEmptyScans = 0
	if deleted > 0 {
		cs.totalKeyVer.Add(-int64(deleted))
	}
	return deleted
}

// pruneStaleIncremental performs a bounded non-blocking TryLock sweep over up
// to txnKeyVerIncrementalPruneShards dirty non-held shards (capped at
// txnKeyVerIncrementalPruneMaxEntries occupied entries and
// txnKeyVerIncrementalPruneMaxProbes physical slot probes including empty slots
// and backward-shift deletion scans) when totalKeyVer is above
// txnKeyVerIncrementalPruneThreshold. Shards whose conservative lower bound
// minVerAtomic is 0 or > minSeq are skipped lock-free in O(1) without acquiring
// s.mu. It only deletes entries <= minSeq, never advances any eviction
// watermark, and only marks a shard scanned after completing a full slot sweep.
func (cs *txnCommitShardTable) pruneStaleIncremental(heldMask uint64, minSeq uint64) int {
	if cs.totalKeyVer.Load() < txnKeyVerIncrementalPruneThreshold {
		return 0
	}
	dirty := cs.dirtyMask.Load() &^ heldMask
	if dirty == 0 {
		return 0
	}
	start := int(cs.pruneCursor.Add(txnKeyVerIncrementalPruneShards)-txnKeyVerIncrementalPruneShards) & (txnKeyVerShards - 1)
	reclaimed := 0
	probed := 0
	entryBudget := txnKeyVerIncrementalPruneMaxEntries
	probeBudget := txnKeyVerIncrementalPruneMaxProbes
	for step := 0; step < txnKeyVerShards && probed < txnKeyVerIncrementalPruneShards && entryBudget > 0 && probeBudget > 0; step++ {
		idx := (start + step) & (txnKeyVerShards - 1)
		if dirty&(uint64(1)<<uint(idx)) == 0 {
			continue
		}
		s := &cs.shards[idx]
		// Lock-free O(1) skip when empty, when every retained entry has
		// ver > minSeq (e.g. an old snapshot pins minSeq below all versions),
		// or when a completed full sweep already confirmed no stale entries at minSeq.
		if minV := s.minVerAtomic.Load(); minV == 0 || minSeq < minV || minSeq <= s.pruneScannedSeqAtomic.Load() {
			continue
		}
		if !s.mu.TryLock() {
			continue
		}
		cs.incrementalPruneLocks.Add(1)
		probed++
		if s.entryCount > 0 && s.minVer != 0 && minSeq >= s.minVer && minSeq > s.pruneScannedSeq {
			deleted := 0
			examined := 0
			probes := 0
			completed := true
			slots := s.keyVersTbl.slots
			if nSlots := len(slots); nSlots > 0 {
				if s.pruneScanLen != nSlots || s.pruneScanMinSeq == 0 || minSeq < s.pruneScanMinSeq || s.pruneScanPos < 0 || s.pruneScanPos >= nSlots {
					s.pruneScanPos = 0
					s.pruneScanLen = nSlots
					s.pruneScanMinSeq = minSeq
					s.pruneScanMinRem = 0
					s.pruneScanStaleInsert = false
				}
				sweepMinSeq := s.pruneScanMinSeq
				pos := s.pruneScanPos
				for pos < nSlots && examined < entryBudget && probes < probeBudget {
					sl := &slots[pos]
					probes++
					if sl.tag == 0 {
						pos++
						continue
					}
					examined++
					if sl.seq <= sweepMinSeq {
						if probes >= probeBudget {
							examined--
							probes--
							break
						}
						shiftSteps := s.keyVersTbl.deleteAtCounted(uint64(pos))
						probes += shiftSteps
						deleted++
						continue
					}
					if s.pruneScanMinRem == 0 || sl.seq < s.pruneScanMinRem {
						s.pruneScanMinRem = sl.seq
					}
					pos++
				}
				if pos >= nSlots {
					completed = true
				} else {
					s.pruneScanPos = pos
					completed = false
				}
			}
			entryBudget -= examined
			probeBudget -= probes
			if examined > 0 {
				cs.incrementalPruneEntries.Add(uint64(examined))
			}
			if probes > 0 {
				cs.incrementalPruneProbes.Add(uint64(probes))
			}
			if deleted > 0 {
				s.entryCount = s.keyVersTbl.count
			}
			if completed {
				sweepMinSeq := s.pruneScanMinSeq
				minRemaining := s.pruneScanMinRem
				staleInsert := s.pruneScanStaleInsert
				s.resetPruneSweepLocked()
				s.pruneEmptyScans = 0
				if s.entryCount == 0 {
					s.setMinVerLocked(0)
					s.setPruneScannedSeqLocked(0)
				} else if !staleInsert {
					s.setMinVerLocked(minRemaining)
					s.setPruneScannedSeqLocked(sweepMinSeq)
				} else {
					s.setPruneScannedSeqLocked(0)
				}
			} else {
				// Partial sweeps must not advance pruneEmptyScans or pruneScannedSeq.
				s.pruneEmptyScans = 0
			}
			if deleted > 0 {
				cs.totalKeyVer.Add(-int64(deleted))
				reclaimed += deleted
				updateShardPruneAtLocked(s)
				if s.entryCount == 0 {
					s.resetEmptyKeyVerBackingLocked()
					if s.peakEntries > txnKeyVerShardMaxEntries {
						s.peakEntries = 0
					}
				} else {
					s.recordPruneGrowFreedLocked(deleted)
				}
			}
		} else if s.entryCount == 0 && (s.minVer != 0 || s.keySlabOff > 0 || s.keyVersTbl.count > 0 || len(s.keyVersTbl.slots) > txnKeyVerShardMaxEntries*8) {
			s.resetEmptyKeyVerBackingLocked()
			s.setMinVerLocked(0)
			s.setPruneScannedSeqLocked(0)
			s.pruneEmptyScans = 0
		}
		s.mu.Unlock()
	}
	return reclaimed
}

func (cs *txnCommitShardTable) reclaimStaleAcrossShards(heldMask uint64, curIdx int, minSeq uint64, scannedMask *uint64) int {
	// 1. Prune any other un-scanned shards already held by the caller in heldMask.
	otherHeld := heldMask &^ (uint64(1) << uint(curIdx)) &^ *scannedMask
	for m := otherHeld; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		*scannedMask |= uint64(1) << uint(idx)
		other := &cs.shards[idx]
		if other.entryCount == 0 {
			continue
		}
		cs.reclaimShardScans.Add(1)
		if deleted := cs.pruneStaleShardLocked(other, minSeq); deleted > 0 {
			updateShardPruneAtLocked(other)
			return deleted
		}
	}
	// 2. Opportunistically prune un-scanned dirty unlocked shards using
	// non-blocking TryLock() so lock order is never violated and deadlock is
	// impossible. Stop as soon as any shard frees >= 1 slot so we avoid
	// scanning remaining shards unnecessarily.
	candidates := cs.dirtyMask.Load() &^ heldMask &^ *scannedMask
	for m := candidates; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		other := &cs.shards[idx]
		if !other.mu.TryLock() {
			continue
		}
		*scannedMask |= uint64(1) << uint(idx)
		var deleted int
		if other.entryCount > 0 {
			cs.reclaimShardScans.Add(1)
			deleted = cs.pruneStaleShardLocked(other, minSeq)
			if deleted > 0 {
				updateShardPruneAtLocked(other)
			}
		}
		other.mu.Unlock()
		if deleted > 0 {
			return deleted
		}
	}
	return 0
}

func (cs *txnCommitShardTable) hardEvictShardLocked(s *txnKeyVerShard, idx int, newSeq uint64, retainOne bool) (int, bool) {
	cs.markShardDirty(idx)
	evictSeq := newSeq
	for i := range s.keyVersTbl.slots {
		if sl := &s.keyVersTbl.slots[i]; sl.tag != 0 && sl.seq > evictSeq {
			evictSeq = sl.seq
		}
	}
	freed := s.entryCount
	s.keyVersTbl.reset(true)
	s.entryCount = 0
	s.keySlab = nil
	s.keySlabOff = 0
	s.peakEntries = 0
	s.clearPruneGrowSkipLocked()
	s.resetPruneSweepLocked()
	s.setMinVerLocked(0)
	s.setPruneScannedSeqLocked(0)
	s.pruneEmptyScans = 0
	retained := false
	if freed > 0 {
		deduct := freed
		if retainOne {
			// Transfer 1 freed slot directly to the caller so concurrent
			// commits cannot steal it and retry loops are unnecessary.
			deduct = freed - 1
			retained = true
		}
		if deduct > 0 {
			cs.totalKeyVer.Add(-int64(deduct))
		}
	}
	if evictSeq > s.evictedSeq {
		s.evictedSeq = evictSeq
		s.bumpChangeSeqLocked()
	}
	cs.recordEvictedSeq(evictSeq)
	s.pruneAt = txnKeyVerShardMaxEntries
	return freed, retained
}

func (cs *txnCommitShardTable) hardEvictOtherShard(heldMask uint64, curIdx int, newSeq uint64, retainOne bool) (int, bool) {
	// 1. Prefer any nonempty shard already held by the caller in heldMask.
	otherHeld := heldMask &^ (uint64(1) << uint(curIdx))
	for m := otherHeld; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		other := &cs.shards[idx]
		if other.entryCount > 0 {
			return cs.hardEvictShardLocked(other, idx, newSeq, retainOne)
		}
	}
	// 2. Single bounded non-blocking TryLock() pass across dirty unlocked
	// shards (100% deadlock-free).
	candidates := cs.dirtyMask.Load() &^ heldMask
	for m := candidates; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		other := &cs.shards[idx]
		if !other.mu.TryLock() {
			continue
		}
		var (
			freed    int
			retained bool
		)
		if other.entryCount > 0 {
			freed, retained = cs.hardEvictShardLocked(other, idx, newSeq, retainOne)
		}
		other.mu.Unlock()
		if freed > 0 {
			return freed, retained
		}
	}
	return 0, false
}

func updateShardPruneAtLocked(s *txnKeyVerShard) {
	if s.entryCount >= txnKeyVerShardMaxEntries {
		next := s.entryCount * 2
		if next > txnKeyVerHardMaxEntries {
			next = txnKeyVerHardMaxEntries
		}
		s.pruneAt = next
	} else {
		s.pruneAt = txnKeyVerShardMaxEntries
	}
}

func (cs *txnCommitShardTable) reset() {
	mask := cs.dirtyMask.Swap(0)
	var stillDirty uint64
	for m := mask; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		s := &cs.shards[idx]
		s.mu.Lock()
		cleared := s.entryCount
		s.keyVersTbl.reset(cleared > txnKeyVerShardMaxEntries || s.peakEntries > txnKeyVerShardMaxEntries)
		s.entryCount = 0
		s.keySlab = nil
		s.keySlabOff = 0
		s.clearPruneGrowSkipLocked()
		s.resetPruneSweepLocked()
		if cleared > 0 {
			cs.totalKeyVer.Add(-int64(cleared))
		}
		if s.inFlight.len() == 0 && s.inFlightPeak > txnKeyVerShardMaxEntries {
			s.inFlight.resetEmpty(true)
			s.inFlightPeak = 0
		} else {
			s.inFlight.resetEmpty(false)
		}
		s.inFlightRebase.resetEmpty()
		s.bumpChangeSeqLocked()
		s.peakEntries = 0
		s.evictedSeq = 0
		s.pruneAt = 0
		s.setMinVerLocked(0)
		s.setPruneScannedSeqLocked(0)
		s.pruneEmptyScans = 0
		if s.inFlight.len() > 0 || s.inFlightRebase.len() > 0 || s.inFlightPeak > txnKeyVerShardMaxEntries {
			stillDirty |= uint64(1) << uint(idx)
		}
		s.mu.Unlock()
	}
	if stillDirty != 0 {
		cs.dirtyMask.Or(stillDirty)
	}
	if cs.colVerDirty.Swap(false) {
		cs.colVerMu.Lock()
		clear(cs.collectionVer)
		cs.colVerPruneAt = 0
		cs.colVerMu.Unlock()
	}
	if cs.evictedSeqMax.Load() != 0 {
		cs.evictedSeqMax.Store(0)
	}
	if mask != 0 || cs.totalKeyVer.Load() != 0 {
		cs.totalKeyVer.Store(0)
	}
}

const (
	txnRowLockDeadlockScratchMaxCap = 1024
	txnActiveShardCount             = 64
)

type txnActiveShard struct {
	mu         sync.Mutex
	seqs       map[*Transaction]uint64
	minSeq     atomic.Uint64
	pendingSeq atomic.Uint64
	_          [64]byte // cache-line padding to prevent false sharing across shards
}

type txnActiveShardTable struct {
	shards [txnActiveShardCount]txnActiveShard
}

func newTxnActiveShardTable() *txnActiveShardTable {
	tbl := &txnActiveShardTable{}
	for i := range tbl.shards {
		m := make(map[*Transaction]uint64, 4)
		// Force Go's SwissMap single-group backing storage allocation during
		// table init so first inserts into cold shards incur zero allocations.
		m[nil] = 0
		delete(m, nil)
		tbl.shards[i].seqs = m
		tbl.shards[i].minSeq.Store(math.MaxUint64)
		tbl.shards[i].pendingSeq.Store(math.MaxUint64)
	}
	return tbl
}

func getTxnActiveShards(m *CollectionManager) *txnActiveShardTable {
	if tbl := m.txnActiveShards.Load(); tbl != nil {
		return tbl
	}
	tbl := newTxnActiveShardTable()
	if m.txnActiveShards.CompareAndSwap(nil, tbl) {
		return tbl
	}
	if existing := m.txnActiveShards.Load(); existing != nil {
		return existing
	}
	return tbl
}

func txnActiveShardIndex(tx *Transaction) uint64 {
	p := uint64(uintptr(unsafe.Pointer(tx)))
	p ^= p >> 16
	p *= 0x9e3779b97f4a7c15
	return (p >> 58) & (txnActiveShardCount - 1)
}

type txnFastRebaseEntry struct {
	tx         *Transaction
	inline     [8]txnKeyID
	extra      []txnKeyID
	n          int
	ownedExtra bool
}

func (e *txnFastRebaseEntry) contains(key txnKeyID) bool {
	if len(e.extra) > 0 {
		for i := 0; i < len(e.extra); i++ {
			if e.extra[i] == key {
				return true
			}
		}
		return false
	}
	nInline := e.n
	if nInline > len(e.inline) {
		nInline = len(e.inline)
	}
	for i := 0; i < nInline; i++ {
		if e.inline[i] == key {
			return true
		}
	}
	return false
}

type txnFastRebaseStripe struct {
	count   atomic.Int64
	mu      sync.Mutex
	active  int
	entries []txnFastRebaseEntry
	_       [16]byte // cache-line padding (64B on amd64: 8 + 8 + 8 + 24 + 16)
}

type txnRowLockTable struct {
	shards              [txnRowLockShards]txnRowLockShard
	dirtyMask           atomic.Uint64
	rebaseCommitStripes [txnActiveShardCount]txnFastRebaseStripe
	nonRebaseHolders    atomic.Int64
	rebaseDrainWaiters  atomic.Int64
	closedFlag          atomic.Bool
	rebaseDrainMu       sync.Mutex
	rebaseDrainCh       chan struct{}
	waitMu              sync.Mutex
	waiting             map[*Transaction]txnRowLockWaiter
	waiterCount         atomic.Int64
	queued              map[*Transaction]txnRowLockQueued
	queuedCount         atomic.Int64
	deadlockVisited     map[*Transaction]struct{} // guarded by waitMu
	deadlockStack       []*Transaction            // guarded by waitMu
}

func (t *txnRowLockTable) tryEnterFastRebaseCommit(stripe uint8, tx *Transaction, keys []txnKeyID) bool {
	return t.tryEnterFastRebaseCommitOwned(stripe, tx, keys, nil)
}

func (t *txnRowLockTable) tryEnterFastRebaseCommitOwned(stripe uint8, tx *Transaction, keys []txnKeyID, ownedPooled []txnKeyID) bool {
	// Reject arrivals that already see the fence or close flag before touching
	// the stripe mutex or count so sustained rebase traffic cannot prolong a drain.
	if t.nonRebaseHolders.Load() != 0 || t.closedFlag.Load() {
		return false
	}
	s := &t.rebaseCommitStripes[stripe]
	s.mu.Lock()
	s.count.Add(1)
	if t.nonRebaseHolders.Load() != 0 || t.closedFlag.Load() {
		s.count.Add(-1)
		s.mu.Unlock()
		return false
	}
	if s.active == len(s.entries) {
		s.entries = append(s.entries, txnFastRebaseEntry{})
	}
	e := &s.entries[s.active]
	e.tx = tx
	if ownedPooled != nil {
		// O(1) pooled-slice ownership handoff: caller built ownedPooled outside
		// s.mu from tx's immutable staged keys, and leaveFastRebaseCommit returns
		// it to globalTxnKeyIDSlicePool outside s.mu.
		e.n = len(ownedPooled)
		e.extra = ownedPooled
		e.ownedExtra = true
	} else if len(keys) <= len(e.inline) {
		e.n = len(keys)
		copy(e.inline[:], keys)
		e.extra = e.extra[:0]
		e.ownedExtra = false
	} else {
		e.n = len(keys)
		e.extra = append(e.extra[:0], keys...)
		e.ownedExtra = false
	}
	s.active++
	s.mu.Unlock()
	return true
}

func (t *txnRowLockTable) leaveFastRebaseCommit(stripe uint8, tx *Transaction) {
	var releasePooled []txnKeyID
	s := &t.rebaseCommitStripes[stripe]
	s.mu.Lock()
	for i := 0; i < s.active; i++ {
		e := &s.entries[i]
		if e.tx == tx {
			if e.ownedExtra {
				releasePooled = e.extra
				e.extra = nil
				e.ownedExtra = false
			} else if len(e.extra) > 0 {
				clear(e.extra)
				if cap(e.extra) > 64 {
					e.extra = nil
				} else {
					e.extra = e.extra[:0]
				}
			} else {
				for k := 0; k < e.n && k < len(e.inline); k++ {
					e.inline[k] = txnKeyID{}
				}
			}
			e.tx = nil
			e.n = 0
			last := s.active - 1
			if i != last {
				s.entries[i], s.entries[last] = s.entries[last], s.entries[i]
			}
			s.active = last
			break
		}
	}
	s.count.Add(-1)
	s.mu.Unlock()
	if releasePooled != nil {
		globalTxnKeyIDSlicePool.put(releasePooled)
	}
	if t.rebaseDrainWaiters.Load() > 0 {
		t.signalRebaseDrain()
	}
}

func (t *txnRowLockTable) hasFastRebaseKeyConflict(key txnKeyID) bool {
	for i := range t.rebaseCommitStripes {
		s := &t.rebaseCommitStripes[i]
		if s.count.Load() == 0 {
			continue
		}
		s.mu.Lock()
		for j := 0; j < s.active; j++ {
			if s.entries[j].contains(key) {
				s.mu.Unlock()
				return true
			}
		}
		s.mu.Unlock()
	}
	return false
}

func (t *txnRowLockTable) anyFastRebaseCommitActive() bool {
	for i := range t.rebaseCommitStripes {
		if t.rebaseCommitStripes[i].count.Load() > 0 {
			return true
		}
	}
	return false
}

func (t *txnRowLockTable) signalRebaseDrain() {
	t.rebaseDrainMu.Lock()
	if t.rebaseDrainCh != nil {
		close(t.rebaseDrainCh)
		t.rebaseDrainCh = nil
	}
	t.rebaseDrainMu.Unlock()
}

func (t *txnRowLockTable) prepareRebaseDrainWaitForKey(key txnKeyID) (<-chan struct{}, bool) {
	t.rebaseDrainWaiters.Add(1)
	t.rebaseDrainMu.Lock()
	if t.closedFlag.Load() || !t.hasFastRebaseKeyConflict(key) {
		t.rebaseDrainMu.Unlock()
		t.rebaseDrainWaiters.Add(-1)
		return nil, false
	}
	if t.rebaseDrainCh == nil {
		t.rebaseDrainCh = make(chan struct{})
	}
	ch := t.rebaseDrainCh
	t.rebaseDrainMu.Unlock()
	return ch, true
}

func (t *txnRowLockTable) resetDeadlockScratchLocked(hint int) (map[*Transaction]struct{}, []*Transaction) {
	visited := t.deadlockVisited
	if visited == nil {
		initHint := hint
		if initHint < 8 {
			initHint = 8
		} else if initHint > txnRowLockDeadlockScratchMaxCap {
			initHint = txnRowLockDeadlockScratchMaxCap
		}
		visited = make(map[*Transaction]struct{}, initHint)
		t.deadlockVisited = visited
	} else {
		clear(visited)
	}
	stack := t.deadlockStack[:0]
	if cap(stack) < hint {
		stack = make([]*Transaction, 0, hint)
	}
	return visited, stack
}

func (t *txnRowLockTable) releaseDeadlockScratchLocked(visited map[*Transaction]struct{}, stack []*Transaction) {
	if len(visited) > txnRowLockDeadlockScratchMaxCap {
		t.deadlockVisited = nil
	} else {
		clear(visited)
		t.deadlockVisited = visited
	}
	if cap(stack) > txnRowLockDeadlockScratchMaxCap {
		t.deadlockStack = nil
	} else {
		clear(stack)
		t.deadlockStack = stack[:0]
	}
}

func (t *txnRowLockTable) markShardDirty(idx uint64) {
	bit := uint64(1) << idx
	if t.dirtyMask.Load()&bit != 0 {
		return
	}
	t.dirtyMask.Or(bit)
}

func (m *CollectionManager) closeTxnRowLocks() {
	if m == nil {
		return
	}
	if tbl := m.txnRowLocks.Swap(nil); tbl != nil {
		tbl.wakeAllAndClear()
	}
}

func newTxnCommitShardTable() *txnCommitShardTable {
	cs := &txnCommitShardTable{}
	cs.nativeSeqFenceLockFn = cs.nativeSeqFence.Lock
	cs.nativeSeqFenceUnlockFn = cs.nativeSeqFence.Unlock
	return cs
}

func getTxnCommitState(m *CollectionManager) *txnCommitShardTable {
	if m == nil {
		return newTxnCommitShardTable()
	}
	if cs := m.txnCommitShards.Load(); cs != nil {
		return cs
	}
	cs := newTxnCommitShardTable()
	if m.txnCommitShards.CompareAndSwap(nil, cs) {
		return cs
	}
	if existing := m.txnCommitShards.Load(); existing != nil {
		return existing
	}
	return cs
}

func (m *CollectionManager) currentELRTicket() uint64 {
	if m == nil {
		return 0
	}
	var db *backenddb.DB
	if m.nativeJSON != nil {
		db = m.nativeJSON.db
	} else {
		db = m.db
	}
	if db == nil {
		return 0
	}
	return db.CurrentCommandWALTicket()
}

func (m *CollectionManager) awaitELRTicket(ticket uint64) error {
	if ticket == 0 || m == nil {
		return nil
	}
	var db *backenddb.DB
	if m.nativeJSON != nil {
		db = m.nativeJSON.db
	} else {
		db = m.db
	}
	if db == nil {
		return nil
	}
	return db.AwaitCommandWALTicketDurable(ticket)
}

func (m *CollectionManager) awaitELRTicketContext(ctx context.Context, ticket uint64) (depErr error, canceled bool) {
	if ticket == 0 || m == nil {
		return nil, false
	}
	var db *backenddb.DB
	if m.nativeJSON != nil {
		db = m.nativeJSON.db
	} else {
		db = m.db
	}
	if db == nil {
		return nil, false
	}
	if ctx == nil || ctx.Done() == nil {
		return db.AwaitCommandWALTicketDurable(ticket), false
	}
	err := db.AwaitCommandWALTicketDurableContext(ctx, ticket)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
			return err, true
		}
	}
	return err, false
}

func resolveELRWaitError(commitErr, depErr error, canceled bool) error {
	if depErr == nil {
		return commitErr
	}
	if canceled {
		if errors.Is(commitErr, ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(commitErr) {
			return commitErr
		}
		return depErr
	}
	return errors.Join(commitErr, depErr)
}

func txnRowLockShardIndex(key txnKeyID) uint64 {
	h1 := maphash.String(txnShardHashSeed, key.collection)
	h2 := maphash.String(txnShardDocHashSeed, key.docID)
	return (h1 ^ h2) & (txnRowLockShards - 1)
}

func getRowLockTable(m *CollectionManager) *txnRowLockTable {
	if m == nil {
		tbl := &txnRowLockTable{}
		tbl.wakeAllAndClear()
		return tbl
	}
	if tbl := m.txnRowLocks.Load(); tbl != nil {
		if m.isClosing() {
			m.txnRowLocks.CompareAndSwap(tbl, nil)
			tbl.wakeAllAndClear()
		}
		return tbl
	}
	tbl := &txnRowLockTable{}
	if m.isClosing() {
		tbl.wakeAllAndClear()
		return tbl
	}
	if m.txnRowLocks.CompareAndSwap(nil, tbl) {
		if m.isClosing() {
			m.txnRowLocks.CompareAndSwap(tbl, nil)
			tbl.wakeAllAndClear()
		}
		return tbl
	}
	out := m.txnRowLocks.Load()
	if out == nil {
		tbl.wakeAllAndClear()
		return tbl
	}
	if m.isClosing() {
		m.txnRowLocks.CompareAndSwap(out, nil)
		out.wakeAllAndClear()
	}
	return out
}

func (t *txnRowLockTable) tryAcquire(key txnKeyID, tx *Transaction, mode RowLockMode) (acquired bool, waitCh <-chan struct{}) {
	acquired, waitCh, _, _ = t.tryAcquireCoreWithWait(key, tx, mode, false, true)
	return acquired, waitCh
}

func (t *txnRowLockTable) tryAcquireOrWait(key txnKeyID, tx *Transaction, mode RowLockMode) (acquired bool, waitCh <-chan struct{}, deadlock bool) {
	acquired, waitCh, deadlock, _ = t.tryAcquireCoreWithWait(key, tx, mode, true, true)
	return acquired, waitCh, deadlock
}

func (t *txnRowLockTable) tryAcquireCore(key txnKeyID, tx *Transaction, mode RowLockMode, checkDeadlock bool) (acquired bool, waitCh <-chan struct{}, deadlock bool, closed bool) {
	return t.tryAcquireCoreWithWait(key, tx, mode, checkDeadlock, true)
}

func (e *txnRowLockEntry) isUnheld() bool {
	return e.owner == nil && len(e.holders) == 0
}

func (e *txnRowLockEntry) findQueueNode(tx *Transaction) *txnRowLockQueueNode {
	for n := e.waitHead; n != nil; n = n.next {
		if n.tx == tx {
			return n
		}
	}
	return nil
}

func (e *txnRowLockEntry) enqueueTail(n *txnRowLockQueueNode) {
	n.entry = e
	n.prev = e.waitTail
	n.next = nil
	if e.waitTail != nil {
		e.waitTail.next = n
	} else {
		e.waitHead = n
	}
	e.waitTail = n
}

func (e *txnRowLockEntry) enqueueFront(n *txnRowLockQueueNode) {
	n.entry = e
	n.prev = nil
	n.next = e.waitHead
	if e.waitHead != nil {
		e.waitHead.prev = n
	} else {
		e.waitTail = n
	}
	e.waitHead = n
}

func (e *txnRowLockEntry) unlinkNode(n *txnRowLockQueueNode) {
	if n == nil || n.entry != e {
		return
	}
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		e.waitHead = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		e.waitTail = n.prev
	}
	n.prev = nil
	n.next = nil
	n.entry = nil
}

func (e *txnRowLockEntry) hasExclusiveHolder() bool {
	if e.holders == nil {
		return e.owner != nil && e.ownerMode.isExclusive()
	}
	for _, m := range e.holders {
		if m.isExclusive() {
			return true
		}
	}
	return false
}

func (e *txnRowLockEntry) canWaitHeadProceed() bool {
	head := e.waitHead
	if head == nil {
		return false
	}
	if e.holders == nil {
		if e.owner == nil || e.owner == head.tx {
			return true
		}
		return !rowLockModesConflict(e.ownerMode, head.mode)
	}
	for other, otherMode := range e.holders {
		if other == head.tx {
			continue
		}
		if rowLockModesConflict(otherMode, head.mode) {
			return false
		}
	}
	return true
}

func (e *txnRowLockEntry) hasStrictExclusiveHolder() bool {
	if e.holders == nil {
		return e.owner != nil && e.ownerMode.isStrictExclusive()
	}
	for _, m := range e.holders {
		if m.isStrictExclusive() {
			return true
		}
	}
	return false
}

func (e *txnRowLockEntry) hasOnlyRebaseCommitOrNoHolders() bool {
	if e.holders == nil {
		return e.owner == nil || e.ownerMode == RowLockModeRebaseCommit
	}
	for _, m := range e.holders {
		if m != RowLockModeRebaseCommit {
			return false
		}
	}
	return true
}

func (e *txnRowLockEntry) grantOwnershipLocked(tx *Transaction, mode RowLockMode) {
	if e.holders == nil {
		if e.owner == nil {
			e.owner = tx
			e.ownerMode = mode
			return
		}
		if e.owner == tx {
			if (mode.isExclusive() && !e.ownerMode.isExclusive()) ||
				(mode.isStrictExclusive() && !e.ownerMode.isStrictExclusive()) {
				e.ownerMode = mode
			}
			return
		}
		// Promote to multi-holder map only when >= 2 concurrent shared holders exist.
		e.holders = map[*Transaction]RowLockMode{
			e.owner: e.ownerMode,
			tx:      mode,
		}
		e.owner = nil
		e.ownerMode = RowLockModeNone
		return
	}
	if prev, ok := e.holders[tx]; !ok || (mode.isExclusive() && !prev.isExclusive()) || (mode.isStrictExclusive() && !prev.isStrictExclusive()) {
		e.holders[tx] = mode
	}
}

func wakeQueueNodeLocked(n *txnRowLockQueueNode) {
	if n == nil || n.woken {
		return
	}
	n.woken = true
	if n.ch != nil {
		close(n.ch)
	}
}

// wakeWaitHeadLocked wakes waitHead (and, when compatible with current holders,
// every immediately following shared or RowLockModeRebaseCommit waiter).
func (e *txnRowLockEntry) wakeWaitHeadLocked() {
	head := e.waitHead
	if head == nil {
		return
	}
	wakeQueueNodeLocked(head)
	if head.mode == RowLockModeRebaseCommit && e.hasOnlyRebaseCommitOrNoHolders() {
		for n := head.next; n != nil && n.mode == RowLockModeRebaseCommit; n = n.next {
			wakeQueueNodeLocked(n)
		}
		return
	}
	if !head.mode.isExclusive() && !e.hasExclusiveHolder() {
		for n := head.next; n != nil && !n.mode.isExclusive(); n = n.next {
			wakeQueueNodeLocked(n)
		}
	}
}

// wakeLeadingShareWaitersLocked wakes waitHead and consecutive leading shared
// waiters when no exclusive holder remains.
func (e *txnRowLockEntry) wakeLeadingShareWaitersLocked() {
	if e.waitHead == nil || e.hasExclusiveHolder() {
		return
	}
	for n := e.waitHead; n != nil && !n.mode.isExclusive(); n = n.next {
		wakeQueueNodeLocked(n)
	}
}

func (e *txnRowLockEntry) wakeLeadingRebaseWaitersLocked() {
	if e.waitHead == nil || !e.hasOnlyRebaseCommitOrNoHolders() {
		return
	}
	for n := e.waitHead; n != nil && n.mode == RowLockModeRebaseCommit; n = n.next {
		wakeQueueNodeLocked(n)
	}
}

func appendUniqueTxn(dst []*Transaction, tx *Transaction) []*Transaction {
	for _, existing := range dst {
		if existing == tx {
			return dst
		}
	}
	return append(dst, tx)
}

func appendTxnConflictSplit(inline *[txnRowLockWaiterInlineCap]*Transaction, inlineLen *int, overflow *[]*Transaction, tx *Transaction) {
	if ov := *overflow; ov != nil {
		*overflow = append(ov, tx)
		return
	}
	n := *inlineLen
	if n < txnRowLockWaiterInlineCap {
		inline[n] = tx
		*inlineLen = n + 1
		return
	}
	ov := make([]*Transaction, txnRowLockWaiterInlineCap+1, txnRowLockWaiterInlineCap*2)
	copy(ov, inline[:])
	ov[txnRowLockWaiterInlineCap] = tx
	*overflow = ov
	*inlineLen = 0
}

func appendUniqueTxnSplit(inline *[txnRowLockWaiterInlineCap]*Transaction, inlineLen *int, overflow *[]*Transaction, tx *Transaction) {
	if ov := *overflow; ov != nil {
		for _, existing := range ov {
			if existing == tx {
				return
			}
		}
		*overflow = append(ov, tx)
		return
	}
	n := *inlineLen
	for i := 0; i < n; i++ {
		if inline[i] == tx {
			return
		}
	}
	if n < txnRowLockWaiterInlineCap {
		inline[n] = tx
		*inlineLen = n + 1
		return
	}
	ov := make([]*Transaction, txnRowLockWaiterInlineCap+1, txnRowLockWaiterInlineCap*2)
	copy(ov, inline[:])
	ov[txnRowLockWaiterInlineCap] = tx
	*overflow = ov
	*inlineLen = 0
}

func (e *txnRowLockEntry) collectBlockersForNodeLocked(inline *[txnRowLockWaiterInlineCap]*Transaction, n *txnRowLockQueueNode, unheld bool) (inlineLen int, overflow []*Transaction) {
	return e.collectBlockersSplitLocked(inline, n.tx, n.mode, n, unheld)
}

// collectBlockersSplitLocked returns the minimal exact set of blocking
// transactions (queued predecessors and/or current holders) for a waiter
// (tx, mode) positioned at existing (or at the tail if existing == nil).
// Up to txnRowLockWaiterInlineCap blockers are written into inline without heap
// allocation; 5+ blockers spill into a single owned overflow slice so callers
// can hand ownership directly to takeTxnRowLockWaiter with no second copy.
//
// Walking backwards from the predecessor right before tx, any non-woken
// checkDeadlock exclusive predecessor is a transitive barrier that already
// depends on all earlier waiters and current holders, reducing exclusive queue
// wait-for edges from O(N^2) to O(1) per waiter.
func (e *txnRowLockEntry) collectBlockersSplitLocked(inline *[txnRowLockWaiterInlineCap]*Transaction, tx *Transaction, mode RowLockMode, existing *txnRowLockQueueNode, unheld bool) (inlineLen int, overflow []*Transaction) {
	var start *txnRowLockQueueNode
	if existing != nil {
		start = existing.prev
	} else {
		start = e.waitTail
	}

	hitExclusiveBarrier := false
	for p := start; p != nil; p = p.prev {
		if rowLockModesConflict(p.mode, mode) || (unheld && p == e.waitHead) {
			appendUniqueTxnSplit(inline, &inlineLen, &overflow, p.tx)
			if p.mode.isStrictExclusive() && p.checkDeadlock && !p.woken {
				hitExclusiveBarrier = true
				break
			}
		}
	}

	if !hitExclusiveBarrier {
		if e.holders == nil {
			if e.owner != nil && e.owner != tx && rowLockModesConflict(e.ownerMode, mode) {
				appendUniqueTxnSplit(inline, &inlineLen, &overflow, e.owner)
			}
		} else {
			for other, otherMode := range e.holders {
				if other != tx && rowLockModesConflict(otherMode, mode) {
					appendUniqueTxnSplit(inline, &inlineLen, &overflow, other)
				}
			}
		}
		if inlineLen == 0 && len(overflow) == 0 && e.waitHead != nil && e.waitHead != existing {
			appendUniqueTxnSplit(inline, &inlineLen, &overflow, e.waitHead.tx)
		}
	}

	return inlineLen, overflow
}

// collectBlockersLocked returns the minimal exact set of blocking transactions
// (queued predecessors and/or current holders) for a waiter (tx, mode) positioned
// at existing (or at the tail if existing == nil), appending into dst[:0].
// Callers passing a stack-backed [txnRowLockWaiterInlineCap]*Transaction slice
// avoid heap allocation whenever there are <= txnRowLockWaiterInlineCap blockers.
func (e *txnRowLockEntry) collectBlockersLocked(dst []*Transaction, tx *Transaction, mode RowLockMode, existing *txnRowLockQueueNode, unheld bool) []*Transaction {
	var inline [txnRowLockWaiterInlineCap]*Transaction
	inlineLen, overflow := e.collectBlockersSplitLocked(&inline, tx, mode, existing, unheld)
	if len(overflow) > 0 {
		return overflow
	}
	if inlineLen == 0 {
		return nil
	}
	return append(dst[:0], inline[:inlineLen]...)
}

func isDeadlockTarget(cand, self *Transaction, extraTargets *txnRowLockQueueNode) bool {
	if cand == self {
		return true
	}
	for n := extraTargets; n != nil; n = n.next {
		if n.tx == cand {
			return true
		}
	}
	return false
}

func (t *txnRowLockTable) detectDeadlockForTargetsLocked(self *Transaction, startHolders []*Transaction, extraTargets *txnRowLockQueueNode) bool {
	if len(t.waiting) == 0 || len(startHolders) == 0 {
		return false
	}
	visited, stack := t.resetDeadlockScratchLocked(len(startHolders))
	for _, h := range startHolders {
		if isDeadlockTarget(h, self, extraTargets) {
			t.releaseDeadlockScratchLocked(visited, stack)
			return true
		}
		if _, seen := visited[h]; !seen {
			visited[h] = struct{}{}
			stack = append(stack, h)
		}
	}
	for len(stack) > 0 {
		last := len(stack) - 1
		cur := stack[last]
		stack[last] = nil
		stack = stack[:last]
		w, ok := t.waiting[cur]
		if !ok {
			continue
		}
		if ov := w.holdersOverflow; len(ov) > 0 {
			for _, next := range ov {
				if isDeadlockTarget(next, self, extraTargets) {
					t.releaseDeadlockScratchLocked(visited, stack)
					return true
				}
				if _, seen := visited[next]; !seen {
					visited[next] = struct{}{}
					stack = append(stack, next)
				}
			}
		} else {
			for i := 0; i < int(w.holdersLen); i++ {
				next := w.inlineHolders[i]
				if isDeadlockTarget(next, self, extraTargets) {
					t.releaseDeadlockScratchLocked(visited, stack)
					return true
				}
				if _, seen := visited[next]; !seen {
					visited[next] = struct{}{}
					stack = append(stack, next)
				}
			}
		}
	}
	t.releaseDeadlockScratchLocked(visited, stack)
	return false
}

func (t *txnRowLockTable) enqueueWaiterAndUnlock(
	s *txnRowLockShard,
	shardIdx uint64,
	key txnKeyID,
	entry *txnRowLockEntry,
	tx *Transaction,
	mode RowLockMode,
	existing *txnRowLockQueueNode,
	isUpgrade bool,
	checkDeadlock bool,
	conflictsInline *[txnRowLockWaiterInlineCap]*Transaction,
	conflictsInlineLen int,
	conflictsOverflow []*Transaction,
) (acquired bool, waitCh <-chan struct{}, deadlock bool, closed bool) {
	if checkDeadlock {
		var conflicts []*Transaction
		if len(conflictsOverflow) > 0 {
			conflicts = conflictsOverflow
		} else if conflictsInline != nil && conflictsInlineLen > 0 {
			conflicts = conflictsInline[:conflictsInlineLen]
		}
		t.waitMu.Lock()
		var upgradeTargets *txnRowLockQueueNode
		if isUpgrade && existing == nil && entry.waitHead != nil {
			// Jumping ahead of queued waiters makes them depend on tx; if tx's
			// blockers already reach any queued waiter, inserting at front creates
			// an immediate cycle.
			upgradeTargets = entry.waitHead
		}
		var deadlocked bool
		if upgradeTargets != nil {
			deadlocked = t.detectDeadlockForTargetsLocked(tx, conflicts, upgradeTargets)
		} else {
			deadlocked = t.detectDeadlockLocked(tx, conflicts)
		}
		if deadlocked {
			if existing != nil {
				entry.unlinkNode(existing)
				t.unlinkAndRewireWhileWaitMuLocked(tx, existing, entry, key)
			} else if _, ok := t.waiting[tx]; ok {
				delete(t.waiting, tx)
				t.waiterCount.Add(-1)
			}
			t.waitMu.Unlock()
			if existing != nil {
				if entry.waitHead != nil {
					if entry.canWaitHeadProceed() {
						entry.wakeWaitHeadLocked()
					}
				} else if entry.isUnheld() {
					delete(s.locks, key)
					putTxnRowLockEntry(entry)
				}
			}
			s.mu.Unlock()
			return false, nil, true, false
		}
		node := existing
		insertedFront := false
		if node == nil {
			node = &txnRowLockQueueNode{
				tx:            tx,
				mode:          mode,
				ch:            make(chan struct{}),
				checkDeadlock: true,
			}
			if isUpgrade {
				entry.enqueueFront(node)
				insertedFront = node.next != nil
			} else {
				entry.enqueueTail(node)
			}
		} else {
			node.mode = mode
			node.checkDeadlock = true
			if node.woken || node.ch == nil {
				node.ch = make(chan struct{})
				node.woken = false
			}
		}
		waitCh = node.ch
		if t.waiting == nil {
			t.waiting = make(map[*Transaction]txnRowLockWaiter)
		}
		if _, exists := t.waiting[tx]; !exists {
			t.waiterCount.Add(1)
		}
		if len(conflictsOverflow) > 0 {
			t.waiting[tx] = takeTxnRowLockWaiter(key, mode, conflictsOverflow)
		} else if conflictsInline != nil && conflictsInlineLen > 0 {
			t.waiting[tx] = makeTxnRowLockWaiter(key, mode, conflictsInline[:conflictsInlineLen])
		} else {
			t.waiting[tx] = txnRowLockWaiter{key: key, mode: mode}
		}
		if t.queued == nil {
			t.queued = make(map[*Transaction]txnRowLockQueued)
		}
		if _, exists := t.queued[tx]; !exists {
			t.queuedCount.Add(1)
		}
		t.queued[tx] = txnRowLockQueued{key: key, shardIdx: shardIdx, node: node}
		if insertedFront {
			t.rewireAfterFrontInsertWhileWaitMuLocked(node, entry, key)
		}
		t.waitMu.Unlock()
		s.mu.Unlock()
		return false, waitCh, false, false
	}

	// checkDeadlock == false: still track in t.queued so clearWait(tx) can
	// unlink the node cleanly and never leave an orphaned entry pinned.
	node := existing
	insertedFront := false
	if node == nil {
		node = &txnRowLockQueueNode{
			tx:   tx,
			mode: mode,
			ch:   make(chan struct{}),
		}
		if isUpgrade {
			entry.enqueueFront(node)
			insertedFront = node.next != nil
		} else {
			entry.enqueueTail(node)
		}
	} else {
		node.mode = mode
		if node.woken || node.ch == nil {
			node.ch = make(chan struct{})
			node.woken = false
		}
	}
	waitCh = node.ch
	t.waitMu.Lock()
	if t.queued == nil {
		t.queued = make(map[*Transaction]txnRowLockQueued)
	}
	if _, exists := t.queued[tx]; !exists {
		t.queuedCount.Add(1)
	}
	t.queued[tx] = txnRowLockQueued{key: key, shardIdx: shardIdx, node: node}
	if insertedFront {
		t.rewireAfterFrontInsertWhileWaitMuLocked(node, entry, key)
	}
	t.waitMu.Unlock()
	s.mu.Unlock()
	return false, waitCh, false, false
}

func (t *txnRowLockTable) rewireAfterFrontInsertWhileWaitMuLocked(front *txnRowLockQueueNode, entry *txnRowLockEntry, key txnKeyID) {
	if front == nil || front.next == nil {
		return
	}
	unheld := entry.isUnheld()
	var buf [txnRowLockWaiterInlineCap]*Transaction
	for n := front.next; n != nil; n = n.next {
		if !n.checkDeadlock {
			continue
		}
		cur, ok := t.waiting[n.tx]
		if ok && cur.key != key {
			continue
		}
		inlineLen, overflow := entry.collectBlockersForNodeLocked(&buf, n, unheld)
		if len(overflow) > 0 {
			if t.waiting == nil {
				t.waiting = make(map[*Transaction]txnRowLockWaiter)
			}
			if !ok {
				t.waiterCount.Add(1)
			}
			t.waiting[n.tx] = takeTxnRowLockWaiter(key, n.mode, overflow)
		} else if inlineLen > 0 {
			if t.waiting == nil {
				t.waiting = make(map[*Transaction]txnRowLockWaiter)
			}
			if !ok {
				t.waiterCount.Add(1)
			}
			t.waiting[n.tx] = makeTxnRowLockWaiter(key, n.mode, buf[:inlineLen])
		}
		if n.mode.isStrictExclusive() && !n.woken {
			break
		}
	}
	clear(buf[:])
}

func (t *txnRowLockTable) finishQueuedNodeLocked(tx *Transaction, key txnKeyID, grantedMode RowLockMode, entry *txnRowLockEntry) {
	if t.waiterCount.Load() == 0 && t.queuedCount.Load() == 0 {
		return
	}
	t.waitMu.Lock()
	if _, ok := t.waiting[tx]; ok {
		delete(t.waiting, tx)
		t.waiterCount.Add(-1)
	}
	if _, ok := t.queued[tx]; ok {
		delete(t.queued, tx)
		t.queuedCount.Add(-1)
	}
	if entry != nil && entry.waitHead != nil && len(t.waiting) > 0 {
		t.pruneWaiterHolderWhileWaitMuLocked(tx, key, grantedMode, entry)
	}
	t.waitMu.Unlock()
}

func (t *txnRowLockTable) unlinkAndRewireWhileWaitMuLocked(tx *Transaction, node *txnRowLockQueueNode, entry *txnRowLockEntry, key txnKeyID) {
	if _, ok := t.waiting[tx]; ok {
		delete(t.waiting, tx)
		t.waiterCount.Add(-1)
	}
	if cur, ok := t.queued[tx]; ok && (node == nil || cur.node == node) {
		delete(t.queued, tx)
		t.queuedCount.Add(-1)
	}
	if entry != nil && entry.waitHead != nil && len(t.waiting) > 0 {
		t.pruneWaiterHolderWhileWaitMuLocked(tx, key, RowLockModeNone, entry)
	}
	if entry.waitHead != nil {
		unlinkedBarrier := node != nil && node.mode.isStrictExclusive() && node.checkDeadlock
		headCanProceed := entry.canWaitHeadProceed()
		unheld := entry.isUnheld()
		leadingShareOpen := headCanProceed && !entry.waitHead.mode.isExclusive() && !entry.hasExclusiveHolder()
		leadingRebaseOpen := headCanProceed && entry.waitHead.mode == RowLockModeRebaseCommit && entry.hasOnlyRebaseCommitOrNoHolders()
		var buf [txnRowLockWaiterInlineCap]*Transaction
		for n := entry.waitHead; n != nil; n = n.next {
			if n == entry.waitHead && headCanProceed {
				continue
			}
			if leadingShareOpen {
				if !n.mode.isExclusive() {
					continue
				}
				leadingShareOpen = false
			}
			if leadingRebaseOpen {
				if n.mode == RowLockModeRebaseCommit {
					continue
				}
				leadingRebaseOpen = false
			}
			if !n.checkDeadlock {
				continue
			}
			cur, ok := t.waiting[n.tx]
			if ok && (!unlinkedBarrier || cur.key != key) {
				continue
			}
			inlineLen, overflow := entry.collectBlockersForNodeLocked(&buf, n, unheld)
			if len(overflow) > 0 {
				if t.waiting == nil {
					t.waiting = make(map[*Transaction]txnRowLockWaiter)
				}
				if !ok {
					t.waiterCount.Add(1)
				}
				t.waiting[n.tx] = takeTxnRowLockWaiter(key, n.mode, overflow)
			} else if inlineLen > 0 {
				if t.waiting == nil {
					t.waiting = make(map[*Transaction]txnRowLockWaiter)
				}
				if !ok {
					t.waiterCount.Add(1)
				}
				t.waiting[n.tx] = makeTxnRowLockWaiter(key, n.mode, buf[:inlineLen])
			} else if ok {
				delete(t.waiting, n.tx)
				t.waiterCount.Add(-1)
			}
		}
		clear(buf[:])
	}
}

func (t *txnRowLockTable) unlinkAndRewireWaitGraphLocked(tx *Transaction, node *txnRowLockQueueNode, entry *txnRowLockEntry, key txnKeyID) {
	t.waitMu.Lock()
	t.unlinkAndRewireWhileWaitMuLocked(tx, node, entry, key)
	t.waitMu.Unlock()
}

func (t *txnRowLockTable) tryAcquireCoreWithWait(key txnKeyID, tx *Transaction, mode RowLockMode, checkDeadlock bool, needWaitCh bool) (acquired bool, waitCh <-chan struct{}, deadlock bool, closed bool) {
	shardIdx := txnRowLockShardIndex(key)
	s := &t.shards[shardIdx]
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return false, nil, false, true
	}
	if s.locks == nil {
		s.locks = make(map[txnKeyID]*txnRowLockEntry)
	}
	entry := s.locks[key]
	if entry == nil {
		entry = getTxnRowLockEntry()
		entry.owner = tx
		entry.ownerMode = mode
		s.locks[key] = entry
		if n := len(s.locks); n > s.peakEntries {
			s.peakEntries = n
		}
		t.markShardDirty(shardIdx)
		s.mu.Unlock()
		return true, nil, false, false
	}

	// Fast path when no waiters are queued on this entry.
	if entry.waitHead == nil {
		if entry.holders == nil {
			if entry.owner == tx {
				if (mode.isExclusive() && !entry.ownerMode.isExclusive()) ||
					(mode.isStrictExclusive() && !entry.ownerMode.isStrictExclusive()) {
					entry.ownerMode = mode
				}
				s.mu.Unlock()
				return true, nil, false, false
			}
			if !rowLockModesConflict(entry.ownerMode, mode) {
				entry.holders = map[*Transaction]RowLockMode{
					entry.owner: entry.ownerMode,
					tx:          mode,
				}
				entry.owner = nil
				entry.ownerMode = RowLockModeNone
				s.mu.Unlock()
				return true, nil, false, false
			}
			if !needWaitCh {
				s.mu.Unlock()
				return false, nil, false, false
			}
			var singleBuf [txnRowLockWaiterInlineCap]*Transaction
			singleBuf[0] = entry.owner
			return t.enqueueWaiterAndUnlock(s, shardIdx, key, entry, tx, mode, nil, false, checkDeadlock, &singleBuf, 1, nil)
		}
		var conflictsBuf [txnRowLockWaiterInlineCap]*Transaction
		var conflictsLen int
		var conflictsOverflow []*Transaction
		for other, otherMode := range entry.holders {
			if other == tx {
				continue
			}
			if rowLockModesConflict(otherMode, mode) {
				if !needWaitCh {
					s.mu.Unlock()
					return false, nil, false, false
				}
				if checkDeadlock {
					appendTxnConflictSplit(&conflictsBuf, &conflictsLen, &conflictsOverflow, other)
				} else {
					_, isUpgrade := entry.holders[tx]
					return t.enqueueWaiterAndUnlock(s, shardIdx, key, entry, tx, mode, nil, isUpgrade, false, nil, 0, nil)
				}
			}
		}
		if conflictsLen > 0 || len(conflictsOverflow) > 0 {
			_, isUpgrade := entry.holders[tx]
			return t.enqueueWaiterAndUnlock(s, shardIdx, key, entry, tx, mode, nil, isUpgrade, true, &conflictsBuf, conflictsLen, conflictsOverflow)
		}
		if prev, ok := entry.holders[tx]; !ok || (mode.isExclusive() && !prev.isExclusive()) || (mode.isStrictExclusive() && !prev.isStrictExclusive()) {
			entry.holders[tx] = mode
		}
		s.mu.Unlock()
		return true, nil, false, false
	}

	// Contended FIFO queue path: entry.waitHead != nil.
	existing := entry.findQueueNode(tx)

	// Check whether tx already holds a lock on entry (re-entrant or Share->Update upgrade).
	var txHeldMode RowLockMode
	var txAlreadyHolds bool
	if entry.holders == nil {
		if entry.owner == tx {
			txAlreadyHolds = true
			txHeldMode = entry.ownerMode
		}
	} else {
		txHeldMode, txAlreadyHolds = entry.holders[tx]
	}

	if txAlreadyHolds {
		if rowLockModeSatisfies(txHeldMode, mode) {
			if existing != nil {
				entry.unlinkNode(existing)
				t.finishQueuedNodeLocked(tx, key, txHeldMode, entry)
				if entry.canWaitHeadProceed() {
					entry.wakeWaitHeadLocked()
				}
			}
			s.mu.Unlock()
			return true, nil, false, false
		}
		// Upgrade: tx holds Share and requests an exclusive mode.
		var conflictsBuf [txnRowLockWaiterInlineCap]*Transaction
		var conflictsLen int
		var conflictsOverflow []*Transaction
		blockedByHolder := false
		if entry.holders != nil {
			for other, otherMode := range entry.holders {
				if other == tx {
					continue
				}
				if rowLockModesConflict(otherMode, mode) {
					blockedByHolder = true
					if checkDeadlock {
						appendTxnConflictSplit(&conflictsBuf, &conflictsLen, &conflictsOverflow, other)
					} else {
						break
					}
				}
			}
		}
		if !blockedByHolder {
			entry.grantOwnershipLocked(tx, mode)
			if existing != nil {
				entry.unlinkNode(existing)
				t.finishQueuedNodeLocked(tx, key, mode, entry)
			}
			s.mu.Unlock()
			return true, nil, false, false
		}
		if !needWaitCh {
			if existing != nil {
				entry.unlinkNode(existing)
				t.unlinkAndRewireWaitGraphLocked(tx, existing, entry, key)
				if entry.canWaitHeadProceed() {
					entry.wakeWaitHeadLocked()
				}
			}
			s.mu.Unlock()
			return false, nil, false, false
		}
		return t.enqueueWaiterAndUnlock(s, shardIdx, key, entry, tx, mode, existing, true, checkDeadlock, &conflictsBuf, conflictsLen, conflictsOverflow)
	}

	// Non-holder with entry.waitHead != nil.
	blockedByHolder := false
	if entry.holders == nil {
		if entry.owner != nil && rowLockModesConflict(entry.ownerMode, mode) {
			blockedByHolder = true
		}
	} else {
		for _, otherMode := range entry.holders {
			if rowLockModesConflict(otherMode, mode) {
				blockedByHolder = true
				break
			}
		}
	}

	queueEligible := false
	if existing != nil {
		if existing == entry.waitHead {
			queueEligible = true
		} else if !mode.isExclusive() {
			queueEligible = true
			for p := entry.waitHead; p != existing; p = p.next {
				if p.mode.isExclusive() {
					queueEligible = false
					break
				}
			}
		} else if mode == RowLockModeRebaseCommit {
			queueEligible = true
			for p := entry.waitHead; p != existing; p = p.next {
				if p.mode != RowLockModeRebaseCommit {
					queueEligible = false
					break
				}
			}
		}
	} else if !needWaitCh {
		// NOWAIT / SKIP LOCKED: cannot barge if unheld with queued waiters,
		// if blocked by holders, or if any exclusive waiter is ahead.
		if !blockedByHolder && !entry.isUnheld() && !mode.isExclusive() {
			hasExclWaiter := false
			for p := entry.waitHead; p != nil; p = p.next {
				if p.mode.isExclusive() {
					hasExclWaiter = true
					break
				}
			}
			if !hasExclWaiter {
				queueEligible = true
			}
		}
	}

	if !blockedByHolder && queueEligible {
		entry.grantOwnershipLocked(tx, mode)
		if existing != nil {
			entry.unlinkNode(existing)
			t.finishQueuedNodeLocked(tx, key, mode, entry)
		}
		if !mode.isExclusive() && entry.waitHead != nil {
			entry.wakeLeadingShareWaitersLocked()
		} else if mode == RowLockModeRebaseCommit && entry.waitHead != nil {
			entry.wakeLeadingRebaseWaitersLocked()
		}
		s.mu.Unlock()
		return true, nil, false, false
	}

	if !needWaitCh {
		if existing != nil {
			entry.unlinkNode(existing)
			t.unlinkAndRewireWaitGraphLocked(tx, existing, entry, key)
			if entry.waitHead != nil {
				if entry.canWaitHeadProceed() {
					entry.wakeWaitHeadLocked()
				}
			} else if entry.isUnheld() {
				delete(s.locks, key)
				putTxnRowLockEntry(entry)
			}
		}
		s.mu.Unlock()
		return false, nil, false, false
	}

	var conflictsBuf [txnRowLockWaiterInlineCap]*Transaction
	var conflictsLen int
	var conflictsOverflow []*Transaction
	if checkDeadlock {
		conflictsLen, conflictsOverflow = entry.collectBlockersSplitLocked(&conflictsBuf, tx, mode, existing, entry.isUnheld())
	}

	return t.enqueueWaiterAndUnlock(s, shardIdx, key, entry, tx, mode, existing, false, checkDeadlock, &conflictsBuf, conflictsLen, conflictsOverflow)
}

func (t *txnRowLockTable) detectDeadlockLocked(self *Transaction, startHolders []*Transaction) bool {
	if len(t.waiting) == 0 || len(startHolders) == 0 {
		return false
	}
	visited, stack := t.resetDeadlockScratchLocked(len(startHolders))
	for _, h := range startHolders {
		if h == self {
			t.releaseDeadlockScratchLocked(visited, stack)
			return true
		}
		if _, seen := visited[h]; !seen {
			visited[h] = struct{}{}
			stack = append(stack, h)
		}
	}
	for len(stack) > 0 {
		last := len(stack) - 1
		cur := stack[last]
		stack[last] = nil
		stack = stack[:last]
		w, ok := t.waiting[cur]
		if !ok {
			continue
		}
		if ov := w.holdersOverflow; len(ov) > 0 {
			for _, next := range ov {
				if next == self {
					t.releaseDeadlockScratchLocked(visited, stack)
					return true
				}
				if _, seen := visited[next]; !seen {
					visited[next] = struct{}{}
					stack = append(stack, next)
				}
			}
		} else {
			for i := 0; i < int(w.holdersLen); i++ {
				next := w.inlineHolders[i]
				if next == self {
					t.releaseDeadlockScratchLocked(visited, stack)
					return true
				}
				if _, seen := visited[next]; !seen {
					visited[next] = struct{}{}
					stack = append(stack, next)
				}
			}
		}
	}
	t.releaseDeadlockScratchLocked(visited, stack)
	return false
}

func (t *txnRowLockTable) clearWait(tx *Transaction) {
	if t.waiterCount.Load() == 0 && t.queuedCount.Load() == 0 {
		return
	}
	t.waitMu.Lock()
	q, hasQueued := t.queued[tx]
	if !hasQueued || q.node == nil {
		if hasQueued {
			delete(t.queued, tx)
			t.queuedCount.Add(-1)
		}
		if _, ok := t.waiting[tx]; ok {
			delete(t.waiting, tx)
			t.waiterCount.Add(-1)
		}
		t.waitMu.Unlock()
		return
	}
	// Keep t.waiting[tx] intact until s.mu -> t.waitMu is held so concurrent
	// deadlock detection never observes a disconnected wait-for path through tx
	// before downstream waiters are atomically rewired to tx's predecessors.
	t.waitMu.Unlock()

	s := &t.shards[q.shardIdx]
	s.mu.Lock()
	if s.retired || s.locks == nil {
		s.mu.Unlock()
		t.waitMu.Lock()
		if cur, ok := t.queued[tx]; ok && cur.node == q.node {
			delete(t.queued, tx)
			t.queuedCount.Add(-1)
			if w, ok := t.waiting[tx]; ok && w.key == q.key {
				delete(t.waiting, tx)
				t.waiterCount.Add(-1)
			}
		}
		t.waitMu.Unlock()
		return
	}
	entry := s.locks[q.key]
	if entry == nil || q.node.entry != entry {
		s.mu.Unlock()
		t.waitMu.Lock()
		if cur, ok := t.queued[tx]; ok && cur.node == q.node {
			delete(t.queued, tx)
			t.queuedCount.Add(-1)
			if w, ok := t.waiting[tx]; ok && w.key == q.key {
				delete(t.waiting, tx)
				t.waiterCount.Add(-1)
			}
		}
		t.waitMu.Unlock()
		return
	}
	entry.unlinkNode(q.node)
	t.unlinkAndRewireWaitGraphLocked(tx, q.node, entry, q.key)
	if entry.waitHead != nil {
		if entry.canWaitHeadProceed() {
			entry.wakeWaitHeadLocked()
		}
	} else if entry.isUnheld() {
		delete(s.locks, q.key)
		putTxnRowLockEntry(entry)
	}
	s.mu.Unlock()
}

func (t *txnRowLockTable) pruneWaiterHolderWhileWaitMuLocked(holder *Transaction, key txnKeyID, newMode RowLockMode, entry *txnRowLockEntry) {
	if entry == nil || entry.waitHead == nil || len(t.waiting) == 0 {
		return
	}
	for node := entry.waitHead; node != nil; node = node.next {
		w, ok := t.waiting[node.tx]
		if !ok || w.key != key || (newMode != RowLockModeNone && rowLockModesConflict(newMode, w.mode)) {
			continue
		}
		remaining, changed := w.pruneHolder(holder)
		if remaining == 0 {
			delete(t.waiting, node.tx)
			t.waiterCount.Add(-1)
		} else if changed {
			t.waiting[node.tx] = w
		}
	}
}

func (t *txnRowLockTable) pruneWaiterHolderLocked(holder *Transaction, key txnKeyID, newMode RowLockMode, entry *txnRowLockEntry) {
	if entry == nil || entry.waitHead == nil || t.waiterCount.Load() == 0 {
		return
	}
	t.waitMu.Lock()
	t.pruneWaiterHolderWhileWaitMuLocked(holder, key, newMode, entry)
	t.waitMu.Unlock()
}

func (t *txnRowLockTable) restoreMode(tx *Transaction, key txnKeyID, prev RowLockMode) {
	s := &t.shards[txnRowLockShardIndex(key)]
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.locks == nil {
		return
	}
	entry := s.locks[key]
	if entry == nil {
		return
	}
	if entry.holders == nil {
		if entry.owner == tx && entry.ownerMode != prev {
			entry.ownerMode = prev
			t.pruneWaiterHolderLocked(tx, key, prev, entry)
			if entry.waitHead != nil {
				entry.wakeWaitHeadLocked()
			}
		}
		return
	}
	if cur, ok := entry.holders[tx]; ok && cur != prev {
		entry.holders[tx] = prev
		t.pruneWaiterHolderLocked(tx, key, prev, entry)
		if entry.waitHead != nil {
			entry.wakeWaitHeadLocked()
		}
	}
}

func (t *txnRowLockTable) releaseOne(tx *Transaction, key txnKeyID) (retained bool) {
	s := &t.shards[txnRowLockShardIndex(key)]
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.locks == nil {
		return false
	}
	entry := s.locks[key]
	if entry == nil {
		return false
	}
	if entry.holders == nil {
		if entry.owner == tx {
			t.pruneWaiterHolderLocked(tx, key, RowLockModeNone, entry)
			if entry.waitHead == nil {
				delete(s.locks, key)
				putTxnRowLockEntry(entry)
				return false
			}
			entry.owner = nil
			entry.ownerMode = RowLockModeNone
			entry.wakeWaitHeadLocked()
			return true
		}
		return true
	}
	if _, ok := entry.holders[tx]; ok {
		delete(entry.holders, tx)
		if len(entry.holders) == 0 {
			entry.holders = nil
		}
		t.pruneWaiterHolderLocked(tx, key, RowLockModeNone, entry)
		if entry.waitHead != nil {
			entry.wakeWaitHeadLocked()
			return true
		}
		if entry.holders == nil {
			delete(s.locks, key)
			putTxnRowLockEntry(entry)
			return false
		}
		return true
	}
	return true
}

func (t *txnRowLockTable) resetIdleOversized() {
	mask := t.dirtyMask.Swap(0)
	if mask == 0 {
		return
	}
	var stillDirty uint64
	for m := mask; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros64(m)
		s := &t.shards[idx]
		s.mu.Lock()
		if len(s.locks) == 0 {
			if s.peakEntries > txnRowLockShardIdleResetPeakThreshold {
				s.locks = nil
				s.peakEntries = 0
			}
		} else {
			stillDirty |= uint64(1) << uint(idx)
		}
		s.mu.Unlock()
	}
	if stillDirty != 0 {
		t.dirtyMask.Or(stillDirty)
	}
}

func (t *txnRowLockTable) wakeAllAndClear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		s.retired = true
		for k, entry := range s.locks {
			if entry != nil {
				for n := entry.waitHead; n != nil; {
					next := n.next
					wakeQueueNodeLocked(n)
					n.prev = nil
					n.next = nil
					n.entry = nil
					n = next
				}
				entry.waitHead = nil
				entry.waitTail = nil
				putTxnRowLockEntry(entry)
			}
			delete(s.locks, k)
		}
		s.locks = nil
		s.peakEntries = 0
		s.mu.Unlock()
	}
	t.closedFlag.Store(true)
	t.signalRebaseDrain()
	t.dirtyMask.Store(0)
	t.waitMu.Lock()
	clear(t.waiting)
	t.waiterCount.Store(0)
	clear(t.queued)
	t.queuedCount.Store(0)
	clear(t.deadlockVisited)
	t.deadlockVisited = nil
	clear(t.deadlockStack[:cap(t.deadlockStack)])
	t.deadlockStack = nil
	t.waitMu.Unlock()
}

func (t *txnRowLockTable) releaseAll(tx *Transaction, keys map[txnKeyID]RowLockMode) (retained bool) {
	for key := range keys {
		if t.releaseOne(tx, key) {
			retained = true
		}
	}
	return retained
}

func (t *txnRowLockTable) totalLocks() int {
	total := 0
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		total += len(s.locks)
		s.mu.Unlock()
	}
	return total
}

// IsolationLevel controls the snapshot visibility semantics of a Transaction.
type IsolationLevel uint8

const (
	// IsolationRepeatableRead (default) pins a single database snapshot for the
	// entire lifetime of the transaction (Snapshot Isolation).
	IsolationRepeatableRead IsolationLevel = iota
	// IsolationReadCommitted allows RefreshSnapshot to advance the read view to
	// the latest committed state between statements while preserving staged
	// writes, savepoints, row locks, and write-conflict detection on modified
	// keys.
	IsolationReadCommitted
	// IsolationSerializable provides Serializable Snapshot Isolation (SSI)
	// with point-read and collection-level range/predicate conflict detection
	// so concurrent write skew (G2-item) and phantom (G2) cycles are rejected
	// with ErrTxnConflict.
	IsolationSerializable
)

// TransactionOptions configures a single-node COW MVCC multi-document
// transaction opened via CollectionManager.BeginTransaction.
type TransactionOptions struct {
	// ReadOnly rejects any write operations inside the transaction.
	ReadOnly bool
	// TrackReadSet records keys read by Get/GetInto and checks them for
	// concurrent modification at Commit time (serializable read-set validation).
	TrackReadSet bool
	// Isolation selects the transaction isolation level. Zero value defaults to
	// IsolationRepeatableRead (Snapshot Isolation).
	Isolation IsolationLevel
}

type txnKeyID struct {
	collection string
	docID      string
}

var txnClosedCh = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

type txnInFlightSlot struct {
	mu     sync.Mutex
	ch     chan struct{} // lazily allocated under mu only when a waiter blocks
	closed bool
}

func (s *txnInFlightSlot) waitCh() <-chan struct{} {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return txnClosedCh
	}
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	ch := s.ch
	s.mu.Unlock()
	return ch
}

func (s *txnInFlightSlot) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		if s.ch != nil {
			close(s.ch)
			s.ch = nil
		}
	}
	s.mu.Unlock()
}

func (s *txnInFlightSlot) hasWaitCh() bool {
	s.mu.Lock()
	ok := s.ch != nil
	s.mu.Unlock()
	return ok
}

type txnRebaseInFlightEntry struct {
	refs int
	slot txnInFlightSlot
}

var txnRebaseInFlightPool = sync.Pool{
	New: func() any {
		return &txnRebaseInFlightEntry{}
	},
}

func acquireTxnRebaseInFlightEntry() *txnRebaseInFlightEntry {
	e := txnRebaseInFlightPool.Get().(*txnRebaseInFlightEntry)
	e.refs = 1
	e.slot = txnInFlightSlot{}
	return e
}

func releaseTxnRebaseInFlightEntry(e *txnRebaseInFlightEntry) {
	e.refs = 0
	e.slot = txnInFlightSlot{}
	txnRebaseInFlightPool.Put(e)
}

type txnSnapBaseline struct {
	existed    bool
	preRefresh bool
	baseSeq    uint64
	doc        []byte
}

const (
	txnReserveStagedWritesMax       = 65536
	txnInsertBatchDocChunkBytes     = 64 << 10 // bounded 64 KiB chunk backing so 1 surviving row pins <= 64 KiB
	txnInsertBatchDocSlabMaxDocSize = 32 << 10 // docs > 32 KiB are cloned individually
	txnBatchDocChunkPoolMaxBytes    = 16 << 20 // 16 MiB global cap of GC-surviving 64 KiB chunks
	txnBatchDocChunkPoolMaxChunks   = txnBatchDocChunkPoolMaxBytes / txnInsertBatchDocChunkBytes
	txnBatchDocChunkMaxPerTx        = txnBatchDocChunkPoolMaxChunks // cap per-tx tracked pooled chunks at 16 MiB so superseded buffers remain GC-able
)

// txnBatchDocChunkPool caches fixed 64 KiB pointer-free byte chunks used by
// (*Transaction).InsertBatch, (*Transaction).ReplaceBatch,
// (*Transaction).LockKeysForReadCommittedRefreshBatch (baseline docs only), and
// (*Transaction).stageReadCommittedRebaseBatchIndexed. Up to 16 MiB
// (256 chunks) are retained in a strong freelist so steady-state transactions
// reuse chunks across GC cycles; overflow spills to sync.Pool outside p.mu.
type txnBatchDocChunkPool struct {
	mu       sync.Mutex
	free     [][]byte
	overflow sync.Pool
}

var globalTxnBatchDocChunkPool txnBatchDocChunkPool

func (p *txnBatchDocChunkPool) get() []byte {
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		chunk := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return chunk[:txnInsertBatchDocChunkBytes:txnInsertBatchDocChunkBytes]
	}
	p.mu.Unlock()
	if v := p.overflow.Get(); v != nil {
		if b := v.(*[]byte); b != nil && cap(*b) == txnInsertBatchDocChunkBytes {
			return (*b)[:txnInsertBatchDocChunkBytes:txnInsertBatchDocChunkBytes]
		}
	}
	return make([]byte, txnInsertBatchDocChunkBytes)
}

func (p *txnBatchDocChunkPool) putAll(chunks [][]byte) {
	if len(chunks) == 0 {
		return
	}
	i := 0
	p.mu.Lock()
	for ; i < len(chunks) && len(p.free) < txnBatchDocChunkPoolMaxChunks; i++ {
		chunk := chunks[i]
		if cap(chunk) != txnInsertBatchDocChunkBytes {
			continue
		}
		p.free = append(p.free, chunk[:txnInsertBatchDocChunkBytes:txnInsertBatchDocChunkBytes])
	}
	p.mu.Unlock()
	for ; i < len(chunks); i++ {
		chunk := chunks[i]
		if cap(chunk) != txnInsertBatchDocChunkBytes {
			continue
		}
		b := chunk[:txnInsertBatchDocChunkBytes:txnInsertBatchDocChunkBytes]
		p.overflow.Put(&b)
	}
}

const txnBatchScratchPoolMaxLen = 8192

var txnInsertBatchSeenPool sync.Pool

func getInsertBatchSeenMap(hint int) map[string]struct{} {
	if hint <= txnBatchScratchPoolMaxLen {
		if v := txnInsertBatchSeenPool.Get(); v != nil {
			return v.(map[string]struct{})
		}
	}
	return make(map[string]struct{}, hint)
}

func putInsertBatchSeenMap(m map[string]struct{}) {
	if m == nil || len(m) > txnBatchScratchPoolMaxLen {
		return
	}
	clear(m)
	txnInsertBatchSeenPool.Put(m)
}

type replaceBatchPlanItem struct {
	exists        bool
	needBaseline  bool
	baselineFound bool
	baselineDoc   []byte
	superseded    bool
}

type replaceBatchPlanBuf struct {
	items []replaceBatchPlanItem
}

var txnReplaceBatchPlanPool sync.Pool

func getReplaceBatchPlan(n int) (*replaceBatchPlanBuf, []replaceBatchPlanItem) {
	if v := txnReplaceBatchPlanPool.Get(); v != nil {
		buf := v.(*replaceBatchPlanBuf)
		if cap(buf.items) >= n {
			return buf, buf.items[:n]
		}
		if cap(buf.items) <= txnBatchScratchPoolMaxLen {
			buf.items = make([]replaceBatchPlanItem, n)
			return buf, buf.items
		}
	}
	items := make([]replaceBatchPlanItem, n)
	return &replaceBatchPlanBuf{items: items}, items
}

func putReplaceBatchPlan(buf *replaceBatchPlanBuf) {
	if buf == nil || cap(buf.items) > txnBatchScratchPoolMaxLen {
		return
	}
	full := buf.items[:cap(buf.items)]
	clear(full)
	buf.items = full[:0]
	txnReplaceBatchPlanPool.Put(buf)
}

var txnReplaceBatchSeenIdxPool sync.Pool

func getReplaceBatchSeenIdxMap(hint int) map[string]int {
	if hint <= txnBatchScratchPoolMaxLen {
		if v := txnReplaceBatchSeenIdxPool.Get(); v != nil {
			return v.(map[string]int)
		}
	}
	return make(map[string]int, hint)
}

func putReplaceBatchSeenIdxMap(m map[string]int) {
	if m == nil || len(m) > txnBatchScratchPoolMaxLen {
		return
	}
	clear(m)
	txnReplaceBatchSeenIdxPool.Put(m)
}

type txnStagedOp uint8

const (
	txnOpNone txnStagedOp = iota
	txnOpPut
	txnOpDelete
)

type TxnConcurrentRebaseBatchFunc func(idx int, current []byte) (replacement []byte, changed bool, handled bool, err error)

type TxnConcurrentRebaseBatchIntoFunc func(idx int, current, dst []byte) (replacement []byte, changed bool, handled bool, err error)

type txnRebaseBatchHandle struct {
	commitFn               TxnReadCommittedRebaseBatchFunc
	concurrentCommitFn     TxnConcurrentRebaseBatchFunc
	concurrentCommitIntoFn TxnConcurrentRebaseBatchIntoFunc
	onRebaseResolved       func()
	onCommitCleanup        func()
	needsCleanup           bool
	needsRelease           bool
}

func (h *txnRebaseBatchHandle) takeCleanup() func() {
	if h == nil {
		return nil
	}
	h.needsRelease = false
	if h.onCommitCleanup == nil || !h.needsCleanup {
		return nil
	}
	h.needsCleanup = false
	return h.onCommitCleanup
}

func runRebaseBatchCleanups(cleanups []func()) {
	for _, fn := range cleanups {
		if fn != nil {
			fn()
		}
	}
}

func runAndClearCleanups(cleanups *[]func()) {
	if cleanups == nil || len(*cleanups) == 0 {
		return
	}
	*cleanups = runAndClearCleanupsSlice(*cleanups)
}

func runAndClearCleanupsSlice(cleanups []func()) []func() {
	if len(cleanups) == 0 {
		return cleanups
	}
	var localBuf [4]func()
	var toRun []func()
	if len(cleanups) <= len(localBuf) {
		toRun = append(localBuf[:0], cleanups...)
	} else {
		toRun = slices.Clone(cleanups)
	}
	clear(cleanups)
	cleanups = cleanups[:0]
	for _, fn := range toRun {
		if fn != nil {
			fn()
		}
	}
	return cleanups
}

// runCleanupsFinal runs and clears *cleanups without writing the slice backing
// pointer back into *cleanups, keeping stack-backed cleanup buffers non-escaping.
func runCleanupsFinal(cleanups *[]func()) {
	if cleanups == nil || len(*cleanups) == 0 {
		return
	}
	var localBuf [4]func()
	var toRun []func()
	s := *cleanups
	if len(s) <= len(localBuf) {
		toRun = append(localBuf[:0], s...)
	} else {
		toRun = slices.Clone(s)
	}
	clear(s)
	*cleanups = nil
	for _, fn := range toRun {
		if fn != nil {
			fn()
		}
	}
}

type txnStagedChangeOp uint8

const (
	txnChangeOpNone txnStagedChangeOp = iota
	txnChangeOpInsert
	txnChangeOpUpdate
	txnChangeOpReplace
	txnChangeOpDelete
)

// txnStagedWrite MUST stay <= 128 bytes (Go map inline element threshold) so
// map[string]txnStagedWrite stores values inline with zero per-entry indirection.
type txnStagedWrite struct {
	docID            []byte
	document         []byte // owned non-nil copy for txnOpPut; nil for txnOpDelete
	priorDocument    []byte
	rebaseInput      []byte // first rebase callback's actual input bytes (preserved across RefreshSnapshot & chaining)
	rebaseBatch      *txnRebaseBatchHandle
	rebaseBatchIdx   int32
	op               txnStagedOp
	changeOp         txnStagedChangeOp
	noopRebase       bool // statement-time rebase net effect equals rebaseInput; retained for commit validation
	readOnlyCallback bool // rebase callback guarantees it never mutates input and returns an owned slice
}

func cloneTxnDocumentBytes(doc []byte) []byte {
	if len(doc) == 0 {
		return []byte{}
	}
	out := make([]byte, len(doc))
	copy(out, doc)
	return out
}

const (
	txnDocCloneSlabInlineBytes    = 2048
	txnDocCloneSlabMaxItem        = 4 << 10
	txnDocCloneSlabMaxChunk       = 64 << 10
	txnRowLockKeyInlineBytes      = 128
	txnRowLockKeySlabMaxItem      = 256
	txnRowLockKeySlabMaxChunk     = 4096
	txnRowLocksMapPoolMaxLen      = 256
	txnRowLocksLargeMapPoolMaxLen = 8192
	txnRowLocksLargeMapPoolMaxCap = 16
	txnRowLockCountsMapPoolMaxLen = 32

	txnRowLocksPoolTierSmall     uint8 = 0 // <= 256 (txnRowLocksMapPool)
	txnRowLocksPoolTierLarge     uint8 = 1 // 257..8192 (globalTxnRowLocksLargeMapPool)
	txnRowLocksPoolTierOversized uint8 = 2 // > 8192 (drop to GC)

	txnKeyIDSlicePoolMaxBytes        = 16 << 20 // 16 MiB global cap of GC-surviving []txnKeyID slices
	txnKeyIDSlicePoolMinCap          = 128
	txnKeyIDSlicePoolMaxCap          = 16384
	txnAcquiredUndoSlicePoolMaxBytes = 8 << 20 // 8 MiB global cap of GC-surviving []txnAcquiredUndo slices
	txnAcquiredUndoSlicePoolMinCap   = 128
	txnAcquiredUndoSlicePoolMaxCap   = 16384
	txnRebaseOutcomeMapPoolMaxCap    = 64
	txnRebaseOutcomeMapPoolMaxLen    = 8192
)

var txnRowLocksMapPool = sync.Pool{
	New: func() any {
		return make(map[txnKeyID]RowLockMode, 4)
	},
}

// txnRowLocksLargeMapPool is a bounded GC-surviving strong freelist for large
// per-transaction rowLocks maps (257..8192 entries) so medium/large locking
// transactions reuse map buckets across GC cycles without unbounded retention.
type txnRowLocksLargeMapPool struct {
	mu   sync.Mutex
	free []map[txnKeyID]RowLockMode
}

var globalTxnRowLocksLargeMapPool txnRowLocksLargeMapPool

func (p *txnRowLocksLargeMapPool) get(hint int) map[txnKeyID]RowLockMode {
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		m := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return m
	}
	p.mu.Unlock()
	return make(map[txnKeyID]RowLockMode, hint)
}

func (p *txnRowLocksLargeMapPool) put(m map[txnKeyID]RowLockMode) {
	if m == nil || len(m) > txnRowLocksLargeMapPoolMaxLen {
		return
	}
	clear(m)
	p.mu.Lock()
	if len(p.free) < txnRowLocksLargeMapPoolMaxCap {
		p.free = append(p.free, m)
	}
	p.mu.Unlock()
}

// txnKeyIDSliceStrongPool is a bounded GC-surviving strong freelist for
// []txnKeyID scratch slices used by commitNativeLocked (hookReservedKeys) and
// acquireRebaseLocksForCommitLocked (keys).
type txnKeyIDSliceStrongPool struct {
	mu    sync.Mutex
	free  [][]txnKeyID
	bytes int64
}

var globalTxnKeyIDSlicePool txnKeyIDSliceStrongPool

func (p *txnKeyIDSliceStrongPool) get(hint int) []txnKeyID {
	wantCap := hint
	if wantCap < txnKeyIDSlicePoolMinCap {
		wantCap = txnKeyIDSlicePoolMinCap
	}
	if wantCap > txnKeyIDSlicePoolMaxCap {
		return make([]txnKeyID, 0, wantCap)
	}
	p.mu.Lock()
	for i := len(p.free) - 1; i >= 0; i-- {
		s := p.free[i]
		if cap(s) >= wantCap {
			last := len(p.free) - 1
			p.free[i] = p.free[last]
			p.free[last] = nil
			p.free = p.free[:last]
			p.bytes -= int64(cap(s)) * int64(unsafe.Sizeof(txnKeyID{}))
			p.mu.Unlock()
			return s[:0]
		}
	}
	p.mu.Unlock()
	return make([]txnKeyID, 0, wantCap)
}

func (p *txnKeyIDSliceStrongPool) put(s []txnKeyID) {
	c := cap(s)
	if c < txnKeyIDSlicePoolMinCap || c > txnKeyIDSlicePoolMaxCap {
		return
	}
	clear(s[:c])
	s = s[:0]
	const elemSize = int64(unsafe.Sizeof(txnKeyID{}))
	sz := int64(c) * elemSize
	p.mu.Lock()
	if p.bytes+sz > txnKeyIDSlicePoolMaxBytes {
		shortfall := p.bytes + sz - txnKeyIDSlicePoolMaxBytes
		var evictable int64
		for _, e := range p.free {
			if cap(e) < c {
				evictable += int64(cap(e)) * elemSize
				if evictable >= shortfall {
					break
				}
			}
		}
		if evictable < shortfall {
			p.mu.Unlock()
			return
		}
		for p.bytes+sz > txnKeyIDSlicePoolMaxBytes {
			minIdx := -1
			minCap := c
			for i, e := range p.free {
				if ec := cap(e); ec < minCap {
					minCap = ec
					minIdx = i
				}
			}
			if minIdx < 0 {
				p.mu.Unlock()
				return
			}
			last := len(p.free) - 1
			p.free[minIdx] = p.free[last]
			p.free[last] = nil
			p.free = p.free[:last]
			p.bytes -= int64(minCap) * elemSize
		}
	}
	p.free = append(p.free, s)
	p.bytes += sz
	p.mu.Unlock()
}

type txnAcquiredUndo struct {
	key     txnKeyID
	prev    RowLockMode
	existed bool
}

// txnAcquiredUndoSliceStrongPool is a bounded GC-surviving strong freelist for
// []txnAcquiredUndo undo logs used by acquireRebaseLocksForCommitLocked.
type txnAcquiredUndoSliceStrongPool struct {
	mu    sync.Mutex
	free  [][]txnAcquiredUndo
	bytes int64
}

var globalTxnAcquiredUndoSlicePool txnAcquiredUndoSliceStrongPool

func (p *txnAcquiredUndoSliceStrongPool) get(hint int) []txnAcquiredUndo {
	wantCap := hint
	if wantCap < txnAcquiredUndoSlicePoolMinCap {
		wantCap = txnAcquiredUndoSlicePoolMinCap
	}
	if wantCap > txnAcquiredUndoSlicePoolMaxCap {
		return make([]txnAcquiredUndo, 0, wantCap)
	}
	p.mu.Lock()
	for i := len(p.free) - 1; i >= 0; i-- {
		s := p.free[i]
		if cap(s) >= wantCap {
			last := len(p.free) - 1
			p.free[i] = p.free[last]
			p.free[last] = nil
			p.free = p.free[:last]
			p.bytes -= int64(cap(s)) * int64(unsafe.Sizeof(txnAcquiredUndo{}))
			p.mu.Unlock()
			return s[:0]
		}
	}
	p.mu.Unlock()
	return make([]txnAcquiredUndo, 0, wantCap)
}

func (p *txnAcquiredUndoSliceStrongPool) put(s []txnAcquiredUndo) {
	c := cap(s)
	if c < txnAcquiredUndoSlicePoolMinCap || c > txnAcquiredUndoSlicePoolMaxCap {
		return
	}
	clear(s[:c])
	s = s[:0]
	const elemSize = int64(unsafe.Sizeof(txnAcquiredUndo{}))
	sz := int64(c) * elemSize
	p.mu.Lock()
	if p.bytes+sz > txnAcquiredUndoSlicePoolMaxBytes {
		shortfall := p.bytes + sz - txnAcquiredUndoSlicePoolMaxBytes
		var evictable int64
		for _, e := range p.free {
			if cap(e) < c {
				evictable += int64(cap(e)) * elemSize
				if evictable >= shortfall {
					break
				}
			}
		}
		if evictable < shortfall {
			p.mu.Unlock()
			return
		}
		for p.bytes+sz > txnAcquiredUndoSlicePoolMaxBytes {
			minIdx := -1
			minCap := c
			for i, e := range p.free {
				if ec := cap(e); ec < minCap {
					minCap = ec
					minIdx = i
				}
			}
			if minIdx < 0 {
				p.mu.Unlock()
				return
			}
			last := len(p.free) - 1
			p.free[minIdx] = p.free[last]
			p.free[last] = nil
			p.free = p.free[:last]
			p.bytes -= int64(minCap) * elemSize
		}
	}
	p.free = append(p.free, s)
	p.bytes += sz
	p.mu.Unlock()
}

// txnRebaseOutcomeMapPool is a bounded GC-surviving strong freelist for
// per-commit attemptRebaseUpdates maps in commitNativeLocked.
type txnRebaseOutcomeMapPool struct {
	mu   sync.Mutex
	free []map[txnKeyID]txnRebaseOutcome
}

var globalTxnRebaseOutcomeMapPool txnRebaseOutcomeMapPool

func (p *txnRebaseOutcomeMapPool) get(hint int) map[txnKeyID]txnRebaseOutcome {
	if hint > txnRebaseOutcomeMapPoolMaxLen {
		return make(map[txnKeyID]txnRebaseOutcome, hint)
	}
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		m := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return m
	}
	p.mu.Unlock()
	if hint < 16 {
		hint = 16
	}
	return make(map[txnKeyID]txnRebaseOutcome, hint)
}

func (p *txnRebaseOutcomeMapPool) put(m map[txnKeyID]txnRebaseOutcome) {
	if m == nil || len(m) > txnRebaseOutcomeMapPoolMaxLen {
		return
	}
	clear(m)
	p.mu.Lock()
	if len(p.free) < txnRebaseOutcomeMapPoolMaxCap {
		p.free = append(p.free, m)
	}
	p.mu.Unlock()
}

var txnRowLockCountsMapPool = sync.Pool{
	New: func() any {
		return make(map[string]int, 4)
	},
}

const (
	txnLockedReadCacheMaxEntries      = 8192
	txnLockedReadCacheMaxBytes        = 16 << 20
	txnLockedReadKeySlabChunkBytes    = 4096
	txnLockedReadKeySlabPoolMaxCap    = 16 << 10
	txnLockedReadKeySlabMaxKeySize    = 256
	txnCollectionStatePoolMaxMapLen   = 8192
	txnCollectionStatePoolMaxArenaCap = 64 << 10
)

type lockedReadSpan struct {
	start int
	end   int
}

type txnCollectionState struct {
	name                       string
	col                        *Collection
	view                       *CollectionReadView
	meta                       CollectionMeta
	origMeta                   CollectionMeta
	nativeIncarnation          uint64
	snapNativeIncarnation      uint64
	nativeDocGen               uint64
	snapNonTxnCleanToken       uint64
	snapNonTxnDocGen           uint64
	snapNonTxnDocGenSet        bool
	trackedReadNativeDocGen    uint64
	trackedReadNativeDocGenSet bool
	nativeSchemaHash           [32]byte
	nativeSchemaHashValid      bool
	legacyPrimaryRoot          uint64
	legacyCatalog              *collectionCatalog
	legacyCatalogBaseline      bool
	legacyCatalogHash          [32]byte
	legacyCatalogHashValid     bool
	snapLegacyIncarnation      uint64
	legacyDomain               *collectionWriteDomain
	staged                     txnStagedTable
	rebases                    map[string]TxnReadCommittedRebaseFunc
	indexedRebaseCount         int
	rebaseBatches              []*txnRebaseBatchHandle
	lastRebaseBatch            *txnRebaseBatchHandle
	reads                      map[string]struct{}
	scanned                    bool
	lockedReadCache            map[string]lockedReadSpan // spans into lockedReadArena for exclusively locked (RowLockModeUpdate) keys without staged writes
	lockedReadArena            []byte                    // contiguous backing arena for lockedReadCache entries (cap <= txnLockedReadCacheMaxBytes)
	lockedReadCacheBytes       int                       // live bytes appended into lockedReadArena since last clear
	lockedReadKeySlab          []byte                    // dedicated chunked key slab for lockedReadCache keys (never aliases lockedReadArena)
	lockedReadKeyOff           int
	hasWrites                  bool

	// Transactional DDL overlay state (staged in-memory until commit).
	lifecycleGen     uint64
	stagedCreated    bool
	stagedDropped    bool
	schemaAltered    bool
	indexAltered     bool
	existedInSnap    bool
	boundCreated     bool
	readOnlySnapOnly bool
	oversizedMaps    uint8

	// Cleared pooled maps/arena retained across transactions while keeping
	// active staging fields lazily nil until actually needed.
	pooledStagedEntries     []txnStagedEntry
	pooledStagedBuckets     []uint32
	pooledStagedKeyArena    []byte
	pooledRebases           map[string]TxnReadCommittedRebaseFunc
	pooledReads             map[string]struct{}
	pooledLockedReadCache   map[string]lockedReadSpan
	pooledLockedReadArena   []byte
	pooledLockedReadKeySlab []byte
}

func (st *txnCollectionState) recordTrackedRead(key string) {
	if !st.trackedReadNativeDocGenSet {
		st.trackedReadNativeDocGen = st.nativeDocGen
		st.trackedReadNativeDocGenSet = true
	}
	st.reads[key] = struct{}{}
}

func (st *txnCollectionState) hasAnyRebases() bool {
	return len(st.rebases) > 0 || st.indexedRebaseCount > 0
}

func (st *txnCollectionState) rebaseCount() int {
	return len(st.rebases) + st.indexedRebaseCount
}

func (st *txnCollectionState) isRebaseKey(docKey string) bool {
	if len(st.rebases) > 0 {
		if _, ok := st.rebases[docKey]; ok {
			return true
		}
	}
	if st.indexedRebaseCount > 0 && st.staged.writesLen() > 0 {
		if w, ok := st.staged.getWriteString(docKey); ok && w.rebaseBatch != nil {
			return true
		}
	}
	return false
}

func (st *txnCollectionState) drainRebaseBatchCleanupsLocked(dst []func()) []func() {
	for _, h := range st.rebaseBatches {
		if fn := h.takeCleanup(); fn != nil {
			dst = append(dst, fn)
		}
	}
	return dst
}

func (st *txnCollectionState) drainAndClearRebaseBatchesLocked(dst []func()) []func() {
	for i, h := range st.rebaseBatches {
		if fn := h.takeCleanup(); fn != nil {
			dst = append(dst, fn)
		}
		st.rebaseBatches[i] = nil
	}
	st.rebaseBatches = nil
	st.lastRebaseBatch = nil
	st.indexedRebaseCount = 0
	return dst
}

func (st *txnCollectionState) internLockedReadKeyLocked(id []byte) string {
	n := len(id)
	if n == 0 {
		return ""
	}
	if n > txnLockedReadKeySlabMaxKeySize {
		return string(id)
	}
	if st.lockedReadKeySlab == nil && st.pooledLockedReadKeySlab != nil {
		st.lockedReadKeySlab = st.pooledLockedReadKeySlab[:cap(st.pooledLockedReadKeySlab)]
		st.pooledLockedReadKeySlab = nil
		st.lockedReadKeyOff = 0
	}
	if len(st.lockedReadKeySlab)-st.lockedReadKeyOff < n {
		chunkCap := txnLockedReadKeySlabChunkBytes
		if cur := len(st.lockedReadKeySlab); cur > 0 {
			chunkCap = cur * 2
			if chunkCap > txnLockedReadKeySlabPoolMaxCap {
				chunkCap = txnLockedReadKeySlabPoolMaxCap
			}
		}
		if chunkCap < n {
			chunkCap = n
		}
		st.lockedReadKeySlab = make([]byte, chunkCap)
		st.lockedReadKeyOff = 0
	}
	start := st.lockedReadKeyOff
	end := start + n
	copy(st.lockedReadKeySlab[start:end], id)
	st.lockedReadKeyOff = end
	return unsafeStringFromBytes(st.lockedReadKeySlab[start:end])
}

const (
	txnStateOversizedStaged uint8 = 1 << iota
	txnStateOversizedRebases
	txnStateOversizedReads
	txnStateOversizedLockedReadCache
)

func (st *txnCollectionState) ensureStagedTable(initCap int) {
	if initCap > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	if st.staged.isAllocated() {
		return
	}
	oversized, usedEntries, usedBuckets, usedArena := st.staged.ensure(
		initCap,
		st.pooledStagedEntries,
		st.pooledStagedBuckets,
		st.pooledStagedKeyArena,
	)
	if oversized {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	if usedEntries || initCap > txnCollectionStatePoolMaxMapLen {
		st.pooledStagedEntries = nil
	}
	if usedBuckets || initCap > txnCollectionStatePoolMaxMapLen {
		st.pooledStagedBuckets = nil
	}
	if usedArena || initCap > txnCollectionStatePoolMaxMapLen {
		st.pooledStagedKeyArena = nil
	}
}

func (st *txnCollectionState) ensureRebasesMap(initCap int) {
	if initCap > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedRebases
	}
	if st.rebases != nil {
		return
	}
	if st.pooledRebases != nil && initCap <= txnCollectionStatePoolMaxMapLen {
		st.rebases = st.pooledRebases
		st.pooledRebases = nil
		return
	}
	st.pooledRebases = nil
	st.rebases = make(map[string]TxnReadCommittedRebaseFunc, initCap)
}

func (st *txnCollectionState) ensureReadsMap(initCap int) {
	if initCap > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedReads
	}
	if st.reads != nil {
		return
	}
	if st.pooledReads != nil && initCap <= txnCollectionStatePoolMaxMapLen {
		st.reads = st.pooledReads
		st.pooledReads = nil
		return
	}
	st.pooledReads = nil
	st.reads = make(map[string]struct{}, initCap)
}

func (st *txnCollectionState) ensureLockedReadCacheMap(initCap int) {
	if initCap > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedLockedReadCache
	}
	if st.lockedReadCache != nil {
		return
	}
	if st.pooledLockedReadCache != nil && initCap <= txnCollectionStatePoolMaxMapLen {
		st.lockedReadCache = st.pooledLockedReadCache
		st.pooledLockedReadCache = nil
		return
	}
	st.pooledLockedReadCache = nil
	st.lockedReadCache = make(map[string]lockedReadSpan, initCap)
}

var txnCollectionStatePool = sync.Pool{
	New: func() any {
		return &txnCollectionState{}
	},
}

func getTxnCollectionState() *txnCollectionState {
	return txnCollectionStatePool.Get().(*txnCollectionState)
}

func putTxnCollectionState(st *txnCollectionState) {
	if st == nil {
		return
	}
	pooledStagedEntries, pooledStagedBuckets, pooledStagedKeyArena := st.staged.resetForPool(
		st.oversizedMaps&txnStateOversizedStaged != 0,
		st.pooledStagedEntries,
		st.pooledStagedBuckets,
		st.pooledStagedKeyArena,
	)
	pooledRebases := st.pooledRebases
	if st.oversizedMaps&txnStateOversizedRebases != 0 {
		pooledRebases = nil
	} else if st.rebases != nil {
		if len(st.rebases) <= txnCollectionStatePoolMaxMapLen {
			clear(st.rebases)
			pooledRebases = st.rebases
		} else {
			pooledRebases = nil
		}
	}
	pooledReads := st.pooledReads
	if st.oversizedMaps&txnStateOversizedReads != 0 {
		pooledReads = nil
	} else if st.reads != nil {
		if len(st.reads) <= txnCollectionStatePoolMaxMapLen {
			clear(st.reads)
			pooledReads = st.reads
		} else {
			pooledReads = nil
		}
	}
	pooledLockedReadCache := st.pooledLockedReadCache
	if st.oversizedMaps&txnStateOversizedLockedReadCache != 0 {
		pooledLockedReadCache = nil
	} else if st.lockedReadCache != nil {
		if len(st.lockedReadCache) <= txnCollectionStatePoolMaxMapLen {
			clear(st.lockedReadCache)
			pooledLockedReadCache = st.lockedReadCache
		} else {
			pooledLockedReadCache = nil
		}
	}
	pooledLockedReadArena := st.pooledLockedReadArena
	if st.lockedReadArena != nil {
		if cap(st.lockedReadArena) <= txnCollectionStatePoolMaxArenaCap {
			pooledLockedReadArena = st.lockedReadArena[:0]
		} else {
			pooledLockedReadArena = nil
		}
	}
	pooledLockedReadKeySlab := st.pooledLockedReadKeySlab
	if st.lockedReadKeySlab != nil {
		if cap(st.lockedReadKeySlab) <= txnLockedReadKeySlabPoolMaxCap {
			pooledLockedReadKeySlab = st.lockedReadKeySlab[:0]
		} else {
			pooledLockedReadKeySlab = nil
		}
	}
	clear(st.rebaseBatches)
	*st = txnCollectionState{
		pooledStagedEntries:     pooledStagedEntries,
		pooledStagedBuckets:     pooledStagedBuckets,
		pooledStagedKeyArena:    pooledStagedKeyArena,
		pooledRebases:           pooledRebases,
		pooledReads:             pooledReads,
		pooledLockedReadCache:   pooledLockedReadCache,
		pooledLockedReadArena:   pooledLockedReadArena,
		pooledLockedReadKeySlab: pooledLockedReadKeySlab,
	}
	txnCollectionStatePool.Put(st)
}

func (tx *Transaction) setLockedReadCacheLocked(st *txnCollectionState, docKey string, rawDoc []byte) {
	tx.setLockedReadCacheCoreLocked(st, nil, docKey, true, rawDoc)
}

func (tx *Transaction) setLockedReadCacheBytesLocked(st *txnCollectionState, id []byte, lookupKey string, rawDoc []byte) {
	tx.setLockedReadCacheCoreLocked(st, id, lookupKey, false, rawDoc)
}

func (tx *Transaction) setLockedReadCacheCoreLocked(st *txnCollectionState, id []byte, lookupKey string, keyOwned bool, rawDoc []byte) {
	if st == nil || rawDoc == nil {
		return
	}
	exists := false
	if st.lockedReadCache != nil {
		var span lockedReadSpan
		if span, exists = st.lockedReadCache[lookupKey]; exists && bytes.Equal(st.lockedReadArena[span.start:span.end], rawDoc) {
			return
		}
	}
	if len(rawDoc) > txnLockedReadCacheMaxBytes {
		tx.deleteLockedReadCacheLocked(st, lookupKey)
		return
	}
	if !exists && len(st.lockedReadCache) >= txnLockedReadCacheMaxEntries {
		return
	}
	needLen := len(st.lockedReadArena) + len(rawDoc)
	if needLen > txnLockedReadCacheMaxBytes {
		tx.deleteLockedReadCacheLocked(st, lookupKey)
		return
	}
	st.ensureLockedReadCacheMap(16)
	insertKey := lookupKey
	if !keyOwned {
		// Always pass an owned key on map write: Go 1.26 SwissMap replaces the
		// stored key slot on m[k] = v even when k already exists.
		insertKey = st.internLockedReadKeyLocked(id)
	}
	if len(rawDoc) == 0 {
		st.lockedReadCache[insertKey] = lockedReadSpan{}
		return
	}
	if st.lockedReadArena == nil && st.pooledLockedReadArena != nil {
		st.lockedReadArena = st.pooledLockedReadArena[:0]
		st.pooledLockedReadArena = nil
	}
	if needLen > cap(st.lockedReadArena) {
		nextCap := cap(st.lockedReadArena) * 2
		if nextCap < needLen {
			nextCap = needLen
		}
		if nextCap < 256 {
			nextCap = 256
		}
		if nextCap > txnLockedReadCacheMaxBytes {
			nextCap = txnLockedReadCacheMaxBytes
		}
		grown := make([]byte, len(st.lockedReadArena), nextCap)
		copy(grown, st.lockedReadArena)
		st.lockedReadArena = grown
	}
	start := len(st.lockedReadArena)
	st.lockedReadArena = append(st.lockedReadArena, rawDoc...)
	end := len(st.lockedReadArena)
	st.lockedReadCacheBytes = end
	st.lockedReadCache[insertKey] = lockedReadSpan{start: start, end: end}
}

func (tx *Transaction) deleteLockedReadCacheLocked(st *txnCollectionState, docKey string) {
	if st == nil || len(st.lockedReadCache) == 0 {
		return
	}
	if _, ok := st.lockedReadCache[docKey]; ok {
		if len(st.lockedReadCache) > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedLockedReadCache
		}
		delete(st.lockedReadCache, docKey)
		if len(st.lockedReadCache) == 0 {
			if cap(st.lockedReadArena) <= txnCollectionStatePoolMaxArenaCap {
				st.lockedReadArena = st.lockedReadArena[:0]
			} else {
				st.lockedReadArena = nil
			}
			st.lockedReadCacheBytes = 0
			if cap(st.lockedReadKeySlab) <= txnLockedReadKeySlabPoolMaxCap {
				st.lockedReadKeyOff = 0
			} else {
				st.lockedReadKeySlab = nil
				st.lockedReadKeyOff = 0
			}
		}
	}
}

func (tx *Transaction) clearLockedReadCacheLocked(st *txnCollectionState) {
	if st == nil {
		return
	}
	if st.lockedReadCache != nil {
		if st.oversizedMaps&txnStateOversizedLockedReadCache == 0 && len(st.lockedReadCache) <= txnCollectionStatePoolMaxMapLen {
			clear(st.lockedReadCache)
			st.pooledLockedReadCache = st.lockedReadCache
		} else {
			st.pooledLockedReadCache = nil
		}
		st.lockedReadCache = nil
		st.oversizedMaps &^= txnStateOversizedLockedReadCache
	}
	if st.lockedReadArena != nil {
		if cap(st.lockedReadArena) <= txnCollectionStatePoolMaxArenaCap {
			st.pooledLockedReadArena = st.lockedReadArena[:0]
		} else {
			st.pooledLockedReadArena = nil
		}
		st.lockedReadArena = nil
	}
	st.lockedReadCacheBytes = 0
	if st.lockedReadKeySlab != nil {
		if cap(st.lockedReadKeySlab) <= txnLockedReadKeySlabPoolMaxCap {
			st.pooledLockedReadKeySlab = st.lockedReadKeySlab[:0]
		} else {
			st.pooledLockedReadKeySlab = nil
		}
		st.lockedReadKeySlab = nil
	}
	st.lockedReadKeyOff = 0
}

func nativeReadViewSameCollectionCut(prev, next *CollectionReadView, pinnedIncarnation uint64) bool {
	if prev == nil || next == nil || prev.nativeRead == nil || next.nativeRead == nil {
		return false
	}
	pc := prev.nativeRead.collection
	nc := next.nativeRead.collection
	if pc == nil || nc == nil {
		return false
	}
	if pinnedIncarnation != 0 && nc.incarnation != pinnedIncarnation {
		return false
	}
	if pc != nc || pc.incarnation != nc.incarnation || pc.documentGeneration != nc.documentGeneration || pc.schema != nc.schema {
		return false
	}
	pd := prev.nativeRead.domain.domain
	nd := next.nativeRead.domain.domain
	if pd == nil || nd == nil {
		return pd == nd
	}
	return pd == nd &&
		pd.baseRoot == nd.baseRoot &&
		pd.catalogRoot == nd.catalogRoot &&
		pd.interpretation == nd.interpretation &&
		pd.sourceGeneration == nd.sourceGeneration &&
		pd.pending == nd.pending &&
		pd.typed == nd.typed &&
		pd.captured == nd.captured
}

func viewMetaReadOnly(view *CollectionReadView, col *Collection) (CollectionMeta, error) {
	if view != nil {
		if view.nativeRead != nil {
			if view.closed {
				return CollectionMeta{}, backenddb.ErrClosed
			}
			return view.nativeRead.meta, nil
		}
		if err := view.validateOpen(); err != nil {
			return CollectionMeta{}, err
		}
		return view.catalog.meta, nil
	}
	if col == nil {
		return CollectionMeta{}, errCollectionNil
	}
	return col.currentMeta(), nil
}

func (st *txnCollectionState) hasStagedDDL() bool {
	return st.stagedCreated || st.stagedDropped || st.schemaAltered || st.indexAltered
}

type txnSavepointCollection struct {
	staged                     *txnStagedTable
	rebases                    map[string]TxnReadCommittedRebaseFunc
	indexedRebaseCount         int
	rebaseBatches              []*txnRebaseBatchHandle
	hasWrites                  bool
	meta                       CollectionMeta
	nativeIncarnation          uint64
	snapNativeIncarnation      uint64
	nativeDocGen               uint64
	snapNonTxnCleanToken       uint64
	snapNonTxnDocGen           uint64
	snapNonTxnDocGenSet        bool
	trackedReadNativeDocGen    uint64
	trackedReadNativeDocGenSet bool
	nativeSchemaHash           [32]byte
	nativeSchemaHashValid      bool
	legacyPrimaryRoot          uint64
	legacyCatalog              *collectionCatalog
	legacyCatalogBaseline      bool
	legacyCatalogHash          [32]byte
	legacyCatalogHashValid     bool
	snapLegacyIncarnation      uint64
	stagedCreated              bool
	stagedDropped              bool
	schemaAltered              bool
	indexAltered               bool
	existedInSnap              bool
}

// TxnStagedDDLState summarizes the staged DDL overlay state of a collection
// inside an active Transaction.
type TxnStagedDDLState struct {
	Name          string
	Meta          CollectionMeta
	OrigMeta      CollectionMeta
	StagedCreated bool
	StagedDropped bool
	SchemaAltered bool
	IndexAltered  bool
	ExistedInSnap bool
	HasWrites     bool
}

type txnSavepoint struct {
	name        string
	collections map[string]txnSavepointCollection
}

// nativeCutInPlaceRefresher is an optional interface implemented by
// NativeSemanticCapture implementations that support revertible 3-step
// in-place cut refreshes for READ COMMITTED RefreshSnapshot without allocating
// a new capture object.
type nativeCutInPlaceRefresher interface {
	BeginRefreshNativeCut() error
	CommitRefreshNativeCut()
	AbortRefreshNativeCut()
}

// txnColdState holds rare and test-only Transaction fields allocated lazily
// under tx.mu so common short-lived transactions avoid paying their struct size.
type txnColdState struct {
	savepoints                   []txnSavepoint
	noopRebaseKeys               map[txnKeyID]struct{}
	swapExcludeTargets           map[string]struct{}
	authorizedRLSBypass          map[string]struct{}
	authorizedDDLCommitRLSBypass map[string]struct{}
	scopedDataRLSBypass          map[string]int
	snapshotGen                  uint64
	nonRebaseFenceTable          *txnRowLockTable
	nonRebaseFenceWaiters        uint32
	holdsNonRebaseFence          bool
	nonRebaseFenceDrained        bool
	closeCh                      chan struct{}
	beforeNativeBegin            func()
	beforeNativeCommit           func()
	testBeforeNativeSeqBump      func()
	testWrapNativeCore           func(backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn
	testCommitWriteErr           error
	testBeforeELRWait            func()
	testOnStep1Stagger           func(stagger bool)
}

func (tx *Transaction) snapshotGenLocked() uint64 {
	if tx.cold == nil {
		return 0
	}
	return tx.cold.snapshotGen
}

func (tx *Transaction) isColSkippedForDMLCommitLocked(name string, st *txnCollectionState) bool {
	if st.stagedCreated || st.stagedDropped || st.schemaAltered {
		return true
	}
	if tx.cold != nil && len(tx.cold.swapExcludeTargets) > 0 {
		_, excluded := tx.cold.swapExcludeTargets[name]
		return excluded
	}
	return false
}

type txnSwapCommitState struct {
	swaps            []CollectionSwapSpec
	expectations     []txnCollectionFreshnessExpectation
	readExpectations []txnCollectionFreshnessExpectation
	result           SwapCollectionsResult
	retrySync        bool
}

// txnRowLockKeyScratch holds the small inline buffer backing short row-lock
// key strings interned by internRowLockKeyLocked. Kept separate from
// txnHotScratch so contended row-lock handoffs/waits only ever retain this
// small buffer rather than the 2 KiB+ docCloneInline / readBuf scratch.
type txnRowLockKeyScratch struct {
	inline [txnRowLockKeyInlineBytes]byte
	slab   []byte
}

var txnRowLockKeyScratchPool = sync.Pool{
	New: func() any { return new(txnRowLockKeyScratch) },
}

// txnHotScratch holds tx.mu-guarded scratch buffers pooled across transactions.
// It is lazily acquired on first use and safely zeroed and returned at the end
// of closeLockedWithCleanups strictly after all collection state maps, slabs,
// and row-lock references have been drained. Row-lock key interning lives in
// txnRowLockKeyScratch so contended row-lock waits/handoffs never pin this
// larger scratch buffer.
type txnHotScratch struct {
	docCloneInline [txnDocCloneSlabInlineBytes]byte
	readBuf        [512]byte
	docIDBuf       [64]byte
	batchDocChunks [][]byte
	batchDocCur    []byte
	batchDocCurOff int
}

var txnHotScratchPool = sync.Pool{
	New: func() any { return new(txnHotScratch) },
}

// Transaction is a single-node COW MVCC multi-document, multi-collection ACID
// transaction with snapshot isolation, read-your-own-writes, optimistic
// write-conflict detection, and atomic all-or-nothing commit.
type Transaction struct {
	mu                     sync.Mutex
	borrowedMatMu          sync.Mutex // leaf lock (lock order: tx.mu -> borrowedMatMu -> mat.mu -> nativeRead.mu)
	manager                *CollectionManager
	startSeq               uint64
	snapNonTxnCleanToken   uint64 // encodeSnapNonTxnCleanToken(begin, end, captured); 0 means unknown or dirty
	elrDepTicket           uint64
	rebaseSetSeq           uint64
	snap                   *backenddb.Snapshot             // shared DB snapshot for legacy mode
	nativeCapture          backenddb.NativeSemanticCapture // shared complete-cut capture for nativeJSON mode
	borrowedMatCapture     backenddb.NativeSemanticCapture
	colInline              [2]*txnCollectionState
	collections            map[string]*txnCollectionState
	stagedWriteHints       map[string]int
	rowLocks               map[txnKeyID]RowLockMode
	rowLockCounts          map[string]int
	borrowedMatInlineBuf   [2]*StoredDocumentJSONMaterializer
	borrowedMaterializers  []*StoredDocumentJSONMaterializer
	hotScratch             *txnHotScratch
	docCloneSlab           []byte
	rowLockKeyScratch      *txnRowLockKeyScratch
	docCloneSlabOff        uint32
	rowLockKeyOff          uint32
	cold                   *txnColdState
	rowLockTable           *txnRowLockTable
	commitState            *txnCommitShardTable
	inFlightSlot           txnInFlightSlot
	opts                   TransactionOptions
	colInlineCount         uint8
	fastRebaseCommitStripe uint8
	fastRebaseCommitLock   bool // backed by tx.rowLockTable
	hasRowLocks            bool
	publishedEarlyWrites   bool
	rowLocksPoolTier       uint8
	rowLockCountsOversized bool
	borrowedMatClosed      bool
	forceFullRefresh       bool
	commandWALReplay       bool
	closed                 bool
	rowLockKeyRetained     bool
}

// encodeSnapNonTxnCleanToken losslessly packs (begin, end, captured) into a
// single uint64 token. Non-zero means captured && begin == end && end < math.MaxUint64,
// storing end+1; zero means unknown or a non-transactional write overlapped capture.
func encodeSnapNonTxnCleanToken(begin, end uint64, captured bool) uint64 {
	if !captured || begin != end || end == math.MaxUint64 {
		return 0
	}
	return end + 1
}

// snapNonTxnTokenClean reports whether no non-transactional write started since
// token was captured.
func snapNonTxnTokenClean(tok, curNonTxnBegin uint64) bool {
	return tok != 0 && curNonTxnBegin == tok-1
}

func (tx *Transaction) ensureColdLocked() *txnColdState {
	if tx.cold == nil {
		tx.cold = &txnColdState{}
	}
	return tx.cold
}

func (tx *Transaction) ensureHotScratchLocked() *txnHotScratch {
	if tx.hotScratch == nil {
		tx.hotScratch = txnHotScratchPool.Get().(*txnHotScratch)
	}
	return tx.hotScratch
}

func (tx *Transaction) allocBatchDocBytesLocked(n int) []byte {
	hs := tx.ensureHotScratchLocked()
	if len(hs.batchDocCur)-hs.batchDocCurOff < n {
		if len(hs.batchDocChunks) < txnBatchDocChunkMaxPerTx {
			chunk := globalTxnBatchDocChunkPool.get()
			hs.batchDocChunks = append(hs.batchDocChunks, chunk)
			hs.batchDocCur = chunk
		} else {
			// Per-tx pooled chunk cap (16 MiB) reached: allocate an unpooled
			// 64 KiB chunk not tracked in hs.batchDocChunks so superseded
			// buffers remain GC-able while still bounding per-row retention
			// to <= 64 KiB.
			hs.batchDocCur = make([]byte, txnInsertBatchDocChunkBytes)
		}
		hs.batchDocCurOff = 0
	}
	off := hs.batchDocCurOff
	end := off + n
	hs.batchDocCurOff = end
	return hs.batchDocCur[off:end:end]
}

func (tx *Transaction) releaseOneRowLockLocked(tbl *txnRowLockTable, key txnKeyID) {
	if tbl.releaseOne(tx, key) {
		tx.rowLockKeyRetained = true
	}
}

func (tx *Transaction) colCountLocked() int {
	if tx.collections != nil {
		return len(tx.collections)
	}
	return int(tx.colInlineCount)
}

func (tx *Transaction) lookupColLocked(name string) *txnCollectionState {
	if tx.collections != nil {
		return tx.collections[name]
	}
	for i := uint8(0); i < tx.colInlineCount; i++ {
		if st := tx.colInline[i]; st != nil && st.name == name {
			return st
		}
	}
	return nil
}

func (tx *Transaction) setColLocked(name string, st *txnCollectionState) {
	if tx.collections != nil {
		tx.collections[name] = st
		return
	}
	for i := uint8(0); i < tx.colInlineCount; i++ {
		if tx.colInline[i] != nil && tx.colInline[i].name == name {
			tx.colInline[i] = st
			return
		}
	}
	if int(tx.colInlineCount) < len(tx.colInline) {
		tx.colInline[tx.colInlineCount] = st
		tx.colInlineCount++
		return
	}
	m := make(map[string]*txnCollectionState, 4)
	for i := uint8(0); i < tx.colInlineCount; i++ {
		if existing := tx.colInline[i]; existing != nil {
			m[existing.name] = existing
			tx.colInline[i] = nil
		}
	}
	tx.colInlineCount = 0
	m[name] = st
	tx.collections = m
}

func (tx *Transaction) deleteColLocked(name string) {
	if tx.collections != nil {
		delete(tx.collections, name)
		return
	}
	for i := uint8(0); i < tx.colInlineCount; i++ {
		if tx.colInline[i] != nil && tx.colInline[i].name == name {
			last := tx.colInlineCount - 1
			if i != last {
				tx.colInline[i] = tx.colInline[last]
			}
			tx.colInline[last] = nil
			tx.colInlineCount = last
			return
		}
	}
}

func (tx *Transaction) forEachColLocked(fn func(name string, st *txnCollectionState) bool) {
	if tx.collections != nil {
		for name, st := range tx.collections {
			if !fn(name, st) {
				return
			}
		}
		return
	}
	for i := uint8(0); i < tx.colInlineCount; i++ {
		if st := tx.colInline[i]; st != nil {
			if !fn(st.name, st) {
				return
			}
		}
	}
}

func (tx *Transaction) retainColsLocked(keep func(name string, st *txnCollectionState) bool) {
	if tx.collections != nil {
		for name, st := range tx.collections {
			if !keep(name, st) {
				delete(tx.collections, name)
			}
		}
		return
	}
	writeIdx := uint8(0)
	for i := uint8(0); i < tx.colInlineCount; i++ {
		st := tx.colInline[i]
		tx.colInline[i] = nil
		if st != nil && keep(st.name, st) {
			tx.colInline[writeIdx] = st
			writeIdx++
		}
	}
	tx.colInlineCount = writeIdx
}

func (tx *Transaction) clearColsAndDrainLocked(cleanups []func()) ([]func(), error) {
	var closeErr error
	if tx.collections != nil {
		for name, st := range tx.collections {
			cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
			if st.view != nil {
				closeErr = errors.Join(closeErr, st.view.releasePooled())
				st.view = nil
			}
			delete(tx.collections, name)
			putTxnCollectionState(st)
		}
		tx.collections = nil
		return cleanups, closeErr
	}
	for i := uint8(0); i < tx.colInlineCount; i++ {
		st := tx.colInline[i]
		tx.colInline[i] = nil
		if st == nil {
			continue
		}
		cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
		if st.view != nil {
			closeErr = errors.Join(closeErr, st.view.releasePooled())
			st.view = nil
		}
		putTxnCollectionState(st)
	}
	tx.colInlineCount = 0
	return cleanups, closeErr
}

// Internal test helpers for inspecting collection state and installing commit hooks.
func (tx *Transaction) collectionState(name string) *txnCollectionState {
	return tx.lookupColLocked(name)
}

func (tx *Transaction) setBeforeNativeBegin(fn func()) {
	tx.mu.Lock()
	tx.ensureColdLocked().beforeNativeBegin = fn
	tx.mu.Unlock()
}

func (tx *Transaction) setBeforeNativeCommit(fn func()) {
	tx.mu.Lock()
	tx.ensureColdLocked().beforeNativeCommit = fn
	tx.mu.Unlock()
}

func (tx *Transaction) setTestBeforeNativeSeqBump(fn func()) {
	tx.mu.Lock()
	tx.ensureColdLocked().testBeforeNativeSeqBump = fn
	tx.mu.Unlock()
}

func (tx *Transaction) setTestWrapNativeCore(fn func(backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn) {
	tx.mu.Lock()
	tx.ensureColdLocked().testWrapNativeCore = fn
	tx.mu.Unlock()
}

func (tx *Transaction) setTestCommitWriteErr(err error) {
	tx.mu.Lock()
	tx.ensureColdLocked().testCommitWriteErr = err
	tx.mu.Unlock()
}

func (tx *Transaction) setTestBeforeELRWait(fn func()) {
	tx.mu.Lock()
	tx.ensureColdLocked().testBeforeELRWait = fn
	tx.mu.Unlock()
}

func (tx *Transaction) isNoopRebaseKeyLocked(k txnKeyID) bool {
	if tx.cold == nil || len(tx.cold.noopRebaseKeys) == 0 {
		return false
	}
	_, skip := tx.cold.noopRebaseKeys[k]
	return skip
}

func (tx *Transaction) clearNoopRebaseKeysLocked() {
	if tx.cold != nil {
		tx.cold.noopRebaseKeys = nil
	}
}

func (tx *Transaction) markNoopRebaseKeyLocked(k txnKeyID) {
	cold := tx.ensureColdLocked()
	if cold.noopRebaseKeys == nil {
		cold.noopRebaseKeys = make(map[txnKeyID]struct{}, 4)
	}
	cold.noopRebaseKeys[k] = struct{}{}
}

func (tx *Transaction) ensureCloseChLocked() <-chan struct{} {
	cold := tx.ensureColdLocked()
	if cold.closeCh == nil {
		cold.closeCh = make(chan struct{})
	}
	return cold.closeCh
}

func (tx *Transaction) getRowLockTable() *txnRowLockTable {
	if tx.rowLockTable != nil {
		return tx.rowLockTable
	}
	tbl := getRowLockTable(tx.manager)
	tx.rowLockTable = tbl
	return tbl
}

func (tx *Transaction) cloneDocBytesLocked(doc []byte) []byte {
	n := len(doc)
	if n == 0 {
		return []byte{}
	}
	if tx == nil || n > txnDocCloneSlabMaxItem {
		return cloneTxnDocumentBytes(doc)
	}
	if tx.docCloneSlab == nil && n <= txnDocCloneSlabInlineBytes {
		tx.docCloneSlab = tx.ensureHotScratchLocked().docCloneInline[:]
		tx.docCloneSlabOff = 0
	}
	if len(tx.docCloneSlab)-int(tx.docCloneSlabOff) < n {
		nextCap := len(tx.docCloneSlab) * 2
		if nextCap < 1024 {
			nextCap = 1024
		}
		if nextCap > txnDocCloneSlabMaxChunk {
			nextCap = txnDocCloneSlabMaxChunk
		}
		if nextCap < n {
			nextCap = n
		}
		tx.docCloneSlab = make([]byte, nextCap)
		tx.docCloneSlabOff = 0
	}
	off := int(tx.docCloneSlabOff)
	end := off + n
	out := tx.docCloneSlab[off:end:end]
	copy(out, doc)
	tx.docCloneSlabOff = uint32(end)
	return out
}

func (tx *Transaction) internRowLockKeyLocked(id []byte) string {
	n := len(id)
	if n == 0 {
		return ""
	}
	if tx == nil || n > txnRowLockKeySlabMaxItem {
		return string(id)
	}
	ks := tx.rowLockKeyScratch
	if ks == nil {
		if n <= txnRowLockKeyInlineBytes {
			ks = txnRowLockKeyScratchPool.Get().(*txnRowLockKeyScratch)
			tx.rowLockKeyScratch = ks
			ks.slab = ks.inline[:]
			tx.rowLockKeyOff = 0
		} else {
			nextCap := 256
			if nextCap < n {
				nextCap = n
			}
			ks = &txnRowLockKeyScratch{slab: make([]byte, nextCap)}
			tx.rowLockKeyScratch = ks
			tx.rowLockKeyOff = 0
		}
	}
	if len(ks.slab)-int(tx.rowLockKeyOff) < n {
		nextCap := len(ks.slab) * 2
		if nextCap < 256 {
			nextCap = 256
		}
		if nextCap > txnRowLockKeySlabMaxChunk {
			nextCap = txnRowLockKeySlabMaxChunk
		}
		if nextCap < n {
			nextCap = n
		}
		ks.slab = make([]byte, nextCap)
		tx.rowLockKeyOff = 0
	}
	start := int(tx.rowLockKeyOff)
	end := start + n
	copy(ks.slab[start:end], id)
	tx.rowLockKeyOff = uint32(end)
	return unsafeStringFromBytes(ks.slab[start:end])
}

// internRowLockKeyIfInDocCloneInlineLocked ensures a docKey taken from
// st.rebases/st.writes (which may be backed by tx.hotScratch.docCloneInline or
// tx.hotScratch.batchDocChunks) is copied out into txnRowLockKeyScratch before
// it can ever be inserted into or retained by txnRowLockTable.
func (tx *Transaction) internRowLockKeyIfInDocCloneInlineLocked(docKey string) string {
	if tx == nil || tx.hotScratch == nil || len(docKey) == 0 {
		return docKey
	}
	if len(tx.hotScratch.batchDocChunks) > 0 {
		return tx.internRowLockKeyLocked(unsafe.Slice(unsafe.StringData(docKey), len(docKey)))
	}
	base := uintptr(unsafe.Pointer(&tx.hotScratch.docCloneInline[0]))
	ptr := uintptr(unsafe.Pointer(unsafe.StringData(docKey)))
	if ptr >= base && ptr < base+uintptr(len(tx.hotScratch.docCloneInline)) {
		return tx.internRowLockKeyLocked(unsafe.Slice(unsafe.StringData(docKey), len(docKey)))
	}
	return docKey
}

func (tx *Transaction) ensureRowLocksMapLocked(hint int) {
	if hint > txnRowLocksLargeMapPoolMaxLen {
		tx.rowLocksPoolTier = txnRowLocksPoolTierOversized
	} else if hint > txnRowLocksMapPoolMaxLen && tx.rowLocksPoolTier < txnRowLocksPoolTierLarge {
		tx.rowLocksPoolTier = txnRowLocksPoolTierLarge
	}
	if tx.rowLocks != nil {
		return
	}
	if hint <= txnRowLocksMapPoolMaxLen {
		tx.rowLocks = txnRowLocksMapPool.Get().(map[txnKeyID]RowLockMode)
		return
	}
	if hint <= txnRowLocksLargeMapPoolMaxLen {
		tx.rowLocks = globalTxnRowLocksLargeMapPool.get(hint)
		return
	}
	tx.rowLocks = make(map[txnKeyID]RowLockMode, hint)
}

func (tx *Transaction) setRowLockLocked(key txnKeyID, mode RowLockMode) {
	tx.rowLocks[key] = mode
	n := len(tx.rowLocks)
	if n > txnRowLocksLargeMapPoolMaxLen {
		tx.rowLocksPoolTier = txnRowLocksPoolTierOversized
	} else if n > txnRowLocksMapPoolMaxLen && tx.rowLocksPoolTier < txnRowLocksPoolTierLarge {
		tx.rowLocksPoolTier = txnRowLocksPoolTierLarge
	}
}

func (tx *Transaction) registerBorrowedMaterializerLocked(mat *StoredDocumentJSONMaterializer) {
	if mat == nil {
		return
	}
	if tx.borrowedMaterializers == nil {
		tx.borrowedMaterializers = tx.borrowedMatInlineBuf[:0]
	}
	tx.borrowedMaterializers = append(tx.borrowedMaterializers, mat)
}

func (tx *Transaction) unregisterBorrowedMaterializer(mat *StoredDocumentJSONMaterializer) {
	if tx == nil || mat == nil {
		return
	}
	removed := false
	tx.borrowedMatMu.Lock()
	n := len(tx.borrowedMaterializers)
	for i := 0; i < n; i++ {
		if tx.borrowedMaterializers[i] == mat {
			last := n - 1
			tx.borrowedMaterializers[i] = tx.borrowedMaterializers[last]
			tx.borrowedMaterializers[last] = nil
			tx.borrowedMaterializers = tx.borrowedMaterializers[:last]
			removed = true
			break
		}
	}
	releaseRef := removed && mat.internalPooled
	tx.borrowedMatMu.Unlock()
	if releaseRef {
		mat.releasePoolRef()
	}
}

func (tx *Transaction) closeBorrowedMaterializersAndDetachLocked(markClosed bool) error {
	var stackBuf [4]*StoredDocumentJSONMaterializer
	var toClose []*StoredDocumentJSONMaterializer
	tx.borrowedMatMu.Lock()
	tx.borrowedMatCapture = nil
	if markClosed {
		tx.borrowedMatClosed = true
	}
	if n := len(tx.borrowedMaterializers); n > 0 {
		if n <= len(stackBuf) {
			toClose = stackBuf[:n]
		} else {
			toClose = make([]*StoredDocumentJSONMaterializer, n)
		}
		copy(toClose, tx.borrowedMaterializers)
		clear(tx.borrowedMaterializers)
		tx.borrowedMaterializers = tx.borrowedMaterializers[:0]
	}
	tx.borrowedMatMu.Unlock()
	var closeErr error
	for i, mat := range toClose {
		toClose[i] = nil
		if mat != nil {
			releaseRef := mat.internalPooled
			closeErr = errors.Join(closeErr, mat.Close())
			if releaseRef {
				mat.releasePoolRef()
			}
		}
	}
	return closeErr
}

func (tx *Transaction) setBorrowedMaterializerCaptureLocked(capture backenddb.NativeSemanticCapture) {
	tx.borrowedMatMu.Lock()
	if !tx.borrowedMatClosed {
		tx.borrowedMatCapture = capture
	}
	tx.borrowedMatMu.Unlock()
}

// NewStoredDocumentJSONMaterializer prepares a reusable materializer for col
// that borrows tx's pinned NativeSemanticCapture whenever available, avoiding a
// redundant backend capture and pooling the derived NativeJSONRead.
//
// Borrowed materializers are automatically closed before tx.nativeCapture is
// released on Read Committed snapshot refresh or transaction close; callers may
// still invoke Close() safely because StoredDocumentJSONMaterializer.Close is
// idempotent. It is safe to call even from inside tx.Update / rebase callbacks
// (which already hold tx.mu) because borrowed materializer registration uses a
// dedicated leaf mutex (tx.borrowedMatMu) that never nests with mat.mu. When
// col.nativeJSON == nil, tx == nil, col belongs to a different database/manager,
// or tx has no active native capture, this falls back to
// col.NewStoredDocumentJSONMaterializer().
func (tx *Transaction) NewStoredDocumentJSONMaterializer(col *Collection) (*StoredDocumentJSONMaterializer, error) {
	mat, _, err := tx.acquireBorrowedMaterializer(col, false)
	return mat, err
}

// PooledBorrowedMaterializer wraps a single-owner pooled materializer
// acquired via Transaction.NewPooledBorrowedMaterializer. Callers MUST
// release via Release and MUST NOT call Mat.Close directly or access Mat
// (including IsClosed) after Release returns. Calling Mat.Close directly
// bypasses pool reference release and the generation guard.
type PooledBorrowedMaterializer struct {
	Mat *StoredDocumentJSONMaterializer
	gen uint64
}

// NewPooledBorrowedMaterializer acquires a single-owner borrowed materializer
// from borrowedMaterializerPool when tx holds an active TemplateV1 native
// capture, and otherwise falls back to an unpooled
// col.NewStoredDocumentJSONMaterializer(). Callers MUST release the returned
// wrapper via Release() and MUST NOT call Mat.Close() directly or access Mat
// (including Close or IsClosed) after Release() returns.
func (tx *Transaction) NewPooledBorrowedMaterializer(col *Collection) (PooledBorrowedMaterializer, error) {
	mat, gen, err := tx.acquireBorrowedMaterializer(col, true)
	if err != nil {
		return PooledBorrowedMaterializer{}, err
	}
	return PooledBorrowedMaterializer{Mat: mat, gen: gen}, nil
}

// Release closes resources held by Mat and releases the caller's pool reference
// when Mat is pooled. Release is idempotent and clears Mat and gen; a
// generation-guarded CAS ensures stale copies of a PooledBorrowedMaterializer
// value handle are safe no-ops and cannot close or drop poolRefs after the
// struct has been reused by another owner. Callers MUST NOT retain or access
// the previous Mat pointer (including Close or IsClosed) after Release returns.
func (p *PooledBorrowedMaterializer) Release() error {
	if p == nil {
		return nil
	}
	m := p.Mat
	gen := p.gen
	p.Mat = nil
	p.gen = 0
	if m == nil {
		return nil
	}
	if gen != 0 {
		return m.releasePooledGen(gen)
	}
	return m.Close()
}

// newBorrowedMaterializerPooled acquires a borrowed TemplateV1 materializer
// from borrowedMaterializerPool for strictly internal single-owner callers.
// Callers MUST release the returned materializer via releasePooled() exactly
// once and MUST NOT retain or access it (including Close or IsClosed) after
// releasePooled() returns. On Read Committed snapshot refresh or transaction
// close, tx closes the underlying resources while keeping the struct out of
// the pool until the exclusive owner calls releasePooled().
func (tx *Transaction) newBorrowedMaterializerPooled(col *Collection) (*StoredDocumentJSONMaterializer, error) {
	mat, _, err := tx.acquireBorrowedMaterializer(col, true)
	return mat, err
}

func (tx *Transaction) acquireBorrowedMaterializer(col *Collection, pooled bool) (*StoredDocumentJSONMaterializer, uint64, error) {
	if col == nil {
		return nil, 0, errCollectionNil
	}
	if tx == nil || col.nativeJSON == nil || tx.manager == nil || tx.manager.nativeJSON == nil ||
		col.nativeJSON != tx.manager.nativeJSON || col.nativeJSON.db != tx.manager.nativeJSON.db {
		mat, err := col.NewStoredDocumentJSONMaterializer()
		return mat, 0, err
	}
	tx.borrowedMatMu.Lock()
	capture := tx.borrowedMatCapture
	if tx.borrowedMatClosed || capture == nil {
		tx.borrowedMatMu.Unlock()
		mat, err := col.NewStoredDocumentJSONMaterializer()
		return mat, 0, err
	}
	read, err := col.nativeJSON.captureFromSharedCapturePooled(capture, col.name)
	if err != nil {
		tx.borrowedMatMu.Unlock()
		if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
			mat, fbErr := col.NewStoredDocumentJSONMaterializer()
			return mat, 0, fbErr
		}
		return nil, 0, err
	}
	if col.nativeIncarnation != 0 && (read.collection == nil || read.collection.incarnation != col.nativeIncarnation) {
		relErr := read.releasePooled()
		tx.borrowedMatMu.Unlock()
		return nil, 0, errors.Join(fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, col.name), relErr)
	}
	format := normalizedDocumentFormat(read.meta.Options.DocumentFormat)
	if format == DocumentFormatTemplateV1 {
		var (
			mat *StoredDocumentJSONMaterializer
			gen uint64
		)
		if pooled {
			mat = borrowedMaterializerPool.Get().(*StoredDocumentJSONMaterializer)
			gen = mat.poolGen.Add(1)
			mat.internalPooled = true
			mat.poolRefs.Store(2) // 1 for exclusive caller + 1 for tx borrowedMaterializers
			mat.documentFormat = format
			mat.nativeRead = read
			mat.ownsNativeRead = true
			mat.nativeReadPooled = true
			mat.borrowedTx = tx
			mat.closed.Store(false)
		} else {
			mat = &StoredDocumentJSONMaterializer{
				documentFormat:   format,
				nativeRead:       read,
				ownsNativeRead:   true,
				nativeReadPooled: true,
				borrowedTx:       tx,
			}
		}
		tx.registerBorrowedMaterializerLocked(mat)
		tx.borrowedMatMu.Unlock()
		return mat, gen, nil
	}
	relErr := read.releasePooled()
	tx.borrowedMatMu.Unlock()
	if relErr != nil {
		return nil, 0, relErr
	}
	if format != DocumentFormatJSON && format != DocumentFormatBSON {
		return nil, 0, backenddb.ErrNativeSemanticUnsupported
	}
	return &StoredDocumentJSONMaterializer{documentFormat: format}, 0, nil
}

func (tx *Transaction) getCommitState() *txnCommitShardTable {
	if tx.commitState != nil {
		return tx.commitState
	}
	return getTxnCommitState(tx.manager)
}

func (m *CollectionManager) lowerTxnMinActiveSeq(seq uint64) {
	for {
		cur := m.txnMinActiveSeq.Load()
		if seq >= cur {
			return
		}
		if m.txnMinActiveSeq.CompareAndSwap(cur, seq) {
			return
		}
	}
}

func (m *CollectionManager) recomputeGlobalMinActiveSeq(countRecompute bool) uint64 {
	tbl := m.txnActiveShards.Load()
	if tbl == nil {
		now := m.txnSeq.Load()
		m.txnMinActiveSeq.Store(now)
		return now
	}
	m.txnMinRecomputeMu.Lock()
	defer m.txnMinRecomputeMu.Unlock()
	for {
		base := m.txnSeq.Load()
		newMin := base
		winnerShard := -1
		for i := 0; i < txnActiveShardCount; i++ {
			// Load pendingSeq BEFORE minSeq so no concurrent BeginTransaction
			// can slip between minSeq publish and pendingSeq clear.
			pSeq := tbl.shards[i].pendingSeq.Load()
			sMin := tbl.shards[i].minSeq.Load()
			cand := pSeq
			if sMin < cand {
				cand = sMin
			}
			if cand < newMin {
				newMin = cand
				winnerShard = i
			}
		}
		m.txnMinActiveSeq.Store(newMin)
		if countRecompute {
			m.txnActiveRecomputes.Add(1)
		}
		if winnerShard < 0 {
			// If txnSeq advanced during the scan, a txn that was at == base
			// may have committed and unregistered via the fast path; re-scan
			// so m.txnMinActiveSeq cannot lag at a stale base watermark.
			if m.txnSeq.Load() == base {
				return newMin
			}
			continue
		}
		// Dekker re-check: if winnerShard's oldest txn unregistered concurrently
		// and took the fast path while m.txnMinActiveSeq was still older, both
		// pendingSeq and minSeq on winnerShard are now > newMin. Re-scan so
		// m.txnMinActiveSeq can never remain permanently pinned.
		pSeq := tbl.shards[winnerShard].pendingSeq.Load()
		sMin := tbl.shards[winnerShard].minSeq.Load()
		if pSeq <= newMin || sMin <= newMin {
			return newMin
		}
	}
}

func (m *CollectionManager) registerActiveTxn(tx *Transaction, startSeq uint64) {
	tbl := getTxnActiveShards(m)
	shard := &tbl.shards[txnActiveShardIndex(tx)]
	shard.mu.Lock()
	if shard.seqs == nil {
		shard.seqs = make(map[*Transaction]uint64, 4)
	}
	old, existed := shard.seqs[tx]
	shard.seqs[tx] = startSeq
	shardMin := shard.minSeq.Load()
	if startSeq < shardMin {
		shardMin = startSeq
		shard.minSeq.Store(shardMin)
	} else if existed && old <= shardMin && startSeq > old {
		shardMin = math.MaxUint64
		for _, s := range shard.seqs {
			if s < shardMin {
				shardMin = s
			}
		}
		shard.minSeq.Store(shardMin)
	}
	curMin := m.txnMinActiveSeq.Load()
	needRecompute := existed && old <= curMin && startSeq > old && (shardMin == math.MaxUint64 || shardMin > curMin)
	shard.mu.Unlock()
	if startSeq < curMin {
		m.lowerTxnMinActiveSeq(startSeq)
	} else if needRecompute {
		m.recomputeGlobalMinActiveSeq(true)
	} else if m.activeTxnCount.Load() <= 1 && m.txnMinActiveSeq.Load() < startSeq {
		m.recomputeGlobalMinActiveSeq(false)
	}
}

func (m *CollectionManager) updateActiveTxnSeq(tx *Transaction, seq uint64) (advanced bool, newMin uint64) {
	tbl := m.txnActiveShards.Load()
	if tbl == nil {
		return false, m.txnSeq.Load()
	}
	shard := &tbl.shards[txnActiveShardIndex(tx)]
	shard.mu.Lock()
	old, ok := shard.seqs[tx]
	if !ok {
		shard.mu.Unlock()
		return false, m.txnSeq.Load()
	}
	if seq == old {
		shard.mu.Unlock()
		return false, m.txnMinActiveSeq.Load()
	}
	shard.seqs[tx] = seq
	shardMin := shard.minSeq.Load()
	if seq < shardMin {
		shardMin = seq
		shard.minSeq.Store(shardMin)
	} else if old <= shardMin && seq > old {
		shardMin = math.MaxUint64
		for _, s := range shard.seqs {
			if s < shardMin {
				shardMin = s
			}
		}
		shard.minSeq.Store(shardMin)
	}
	// Dekker store-load ordering: shard.minSeq is stored BEFORE loading m.txnMinActiveSeq.
	curMin := m.txnMinActiveSeq.Load()
	if seq < curMin {
		shard.mu.Unlock()
		m.lowerTxnMinActiveSeq(seq)
		return false, seq
	}
	if old > curMin || seq <= old || (shardMin != math.MaxUint64 && shardMin <= curMin) {
		shard.mu.Unlock()
		return false, curMin
	}
	shard.mu.Unlock()
	newMin = m.recomputeGlobalMinActiveSeq(true)
	return newMin > curMin, newMin
}

func (m *CollectionManager) unregisterActiveTxn(tx *Transaction) (advanced bool, newMin uint64) {
	tbl := m.txnActiveShards.Load()
	if tbl == nil {
		return false, m.txnSeq.Load()
	}
	shard := &tbl.shards[txnActiveShardIndex(tx)]
	shard.mu.Lock()
	old, ok := shard.seqs[tx]
	if !ok {
		shard.mu.Unlock()
		if m.activeTxnCount.Load() <= 0 {
			return false, m.txnSeq.Load()
		}
		return false, m.txnMinActiveSeq.Load()
	}
	delete(shard.seqs, tx)
	shardMin := uint64(math.MaxUint64)
	if len(shard.seqs) == 0 {
		shard.minSeq.Store(math.MaxUint64)
	} else if old <= shard.minSeq.Load() {
		for _, s := range shard.seqs {
			if s < shardMin {
				shardMin = s
			}
		}
		shard.minSeq.Store(shardMin)
	} else {
		shardMin = shard.minSeq.Load()
	}
	// Dekker store-load ordering: shard.minSeq MUST be stored BEFORE reading
	// m.txnMinActiveSeq.Load().
	curMin := m.txnMinActiveSeq.Load()
	if (old > curMin && m.activeTxnCount.Load() > 1) || (shardMin != math.MaxUint64 && shardMin <= curMin) {
		shard.mu.Unlock()
		return false, curMin
	}
	shard.mu.Unlock()
	newMin = m.recomputeGlobalMinActiveSeq(true)
	return newMin > curMin, newMin
}

func (m *CollectionManager) minActiveTxnSeq(exclude *Transaction) uint64 {
	if m.activeTxnCount.Load() <= 0 {
		return m.txnSeq.Load()
	}
	tbl := m.txnActiveShards.Load()
	if tbl == nil {
		return m.txnSeq.Load()
	}
	curMin := m.txnMinActiveSeq.Load()
	if exclude == nil {
		return curMin
	}
	exIdx := txnActiveShardIndex(exclude)
	exShard := &tbl.shards[exIdx]
	exShard.mu.Lock()
	old, ok := exShard.seqs[exclude]
	if !ok || old > curMin {
		exShard.mu.Unlock()
		return curMin
	}
	// Load base txnSeq BEFORE scanning shards so concurrent BeginTransaction
	// calls with startSeq < base are guaranteed visible via pendingSeq/minSeq.
	minSeq := m.txnSeq.Load()
	for t, seq := range exShard.seqs {
		if t == exclude {
			continue
		}
		if seq < minSeq {
			minSeq = seq
		}
	}
	exShard.mu.Unlock()
	if minSeq <= curMin {
		return minSeq
	}
	for i := uint64(0); i < txnActiveShardCount; i++ {
		if i == exIdx {
			continue
		}
		pSeq := tbl.shards[i].pendingSeq.Load()
		sMin := tbl.shards[i].minSeq.Load()
		if pSeq < minSeq {
			minSeq = pSeq
		}
		if sMin < minSeq {
			minSeq = sMin
		}
	}
	return minSeq
}

// BeginTransaction starts a new snapshot-isolated multi-document,
// multi-collection ACID transaction on the CollectionManager.
func (m *CollectionManager) BeginTransaction(opts ...TransactionOptions) (*Transaction, error) {
	if m == nil {
		return nil, errCollectionManagerNil
	}
	if m.initializationError != nil {
		return nil, m.initializationError
	}
	if m.isClosing() {
		return nil, backenddb.ErrClosed
	}

	var opt TransactionOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	// Flush any pending write-domain buffers before pinning the snapshot so the
	// transaction observes all previously completed writes.
	if m.db != nil {
		if err := retryOrderedRootPublishConflict(m.FlushAll); err != nil {
			return nil, err
		}
	}

	m.txnCommitMu.RLock()
	if m.isClosing() {
		m.txnCommitMu.RUnlock()
		return nil, backenddb.ErrClosed
	}
	cs := getTxnCommitState(m)
	// Keep *Transaction unpooled: external callers retain tx after Commit/Abort
	// (e.g. concurrent defer Abort(), IsClosed/Wait), so recycling it risks
	// cross-transaction aborts or races.
	tx := &Transaction{
		manager:     m,
		opts:        opt,
		commitState: cs,
	}
	if m.nativeJSON != nil {
		// Fence native cut capture with concurrent writers' {installCut; txnSeq.Add(1)}
		// so startSeq is aligned with the captured cut (zero false conflicts, zero missed conflicts).
		cs.nativeSeqFence.RLock()
	}
	// Increment activeTxnCount and publish pendingSeq BEFORE loading startSeq
	// so concurrent RLock finishInFlight commits that advance txnSeq strictly
	// after startSeq always observe activeTxnCount >= 2 and
	// minActiveTxnSeq <= startSeq without acquiring a global mutex.
	activeTbl := getTxnActiveShards(m)
	activeShard := &activeTbl.shards[txnActiveShardIndex(tx)]
	activeShard.mu.Lock()
	prevActive := m.activeTxnCount.Add(1) - 1
	s0 := m.txnSeq.Load()
	activeShard.pendingSeq.Store(s0)
	startSeq := m.txnSeq.Load()
	tx.startSeq = startSeq
	if activeShard.seqs == nil {
		activeShard.seqs = make(map[*Transaction]uint64, 4)
	}
	activeShard.seqs[tx] = startSeq
	if startSeq < activeShard.minSeq.Load() {
		activeShard.minSeq.Store(startSeq)
	}
	activeShard.pendingSeq.Store(math.MaxUint64)
	activeShard.mu.Unlock()
	if startSeq < m.txnMinActiveSeq.Load() {
		m.lowerTxnMinActiveSeq(startSeq)
	} else if prevActive == 0 && m.txnMinActiveSeq.Load() < startSeq {
		m.recomputeGlobalMinActiveSeq(false)
	}

	rollbackBegin := func() {
		m.unregisterActiveTxn(tx)
		m.activeTxnCount.Add(-1)
		m.txnCommitMu.RUnlock()
	}

	var (
		snap            *backenddb.Snapshot
		nativeCapture   backenddb.NativeSemanticCapture
		snapNonTxnBegin uint64
		snapNonTxnEnd   uint64
		snapNonTxnCap   bool
	)
	if m.nativeJSON != nil {
		if m.nativeJSON.db == nil {
			cs.nativeSeqFence.RUnlock()
			rollbackBegin()
			return nil, backenddb.ErrClosed
		}
		var err error
		snapNonTxnEnd = m.nonTxnEndSeq.Load()
		nativeCapture, err = m.nativeJSON.db.CapturePooledNativeSemanticState()
		snapNonTxnBegin = m.nonTxnBeginSeq.Load()
		snapNonTxnCap = true
		cs.nativeSeqFence.RUnlock()
		if err != nil {
			rollbackBegin()
			return nil, err
		}
	} else if m.db != nil {
		snap = m.db.AcquireSnapshot()
		if snap == nil {
			rollbackBegin()
			return nil, backenddb.ErrClosed
		}
		snap.DetachForegroundRead()
	}
	tx.snap = snap
	tx.nativeCapture = nativeCapture
	tx.borrowedMatCapture = nativeCapture
	tx.snapNonTxnCleanToken = encodeSnapNonTxnCleanToken(snapNonTxnBegin, snapNonTxnEnd, snapNonTxnCap)
	tx.elrDepTicket = m.currentELRTicket()
	m.txnCommitMu.RUnlock()

	return tx, nil
}

// Isolation returns the configured isolation level of the transaction.
func (tx *Transaction) Isolation() IsolationLevel {
	if tx == nil {
		return IsolationRepeatableRead
	}
	return tx.opts.Isolation
}

// RefreshSnapshot advances a READ COMMITTED transaction's read snapshot to the
// latest committed database state while preserving all uncommitted staged
// writes, savepoints, held row locks, and per-key conflict baselines for
// already-modified or locked keys.
//
// For REPEATABLE READ (default) transactions, RefreshSnapshot is a no-op and
// returns nil (or ErrTxnClosed if the transaction is already closed).
func (tx *Transaction) RefreshSnapshot() error {
	if tx == nil {
		return ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	return tx.refreshSnapshotLocked()
}

func (tx *Transaction) refreshSnapshotLocked() error {
	if tx.opts.Isolation != IsolationReadCommitted {
		return nil
	}
	m := tx.manager
	if m == nil || m.isClosing() {
		return backenddb.ErrClosed
	}

	if m.db != nil {
		if err := retryOrderedRootPublishConflict(m.FlushAll); err != nil {
			return err
		}
	}

	// Hold txnCommitMu.RLock across txnSeq.Load() and snapshot capture so the
	// sequence number matches the captured state atomically against concurrent
	// writers recording committed keys while allowing concurrent refreshes and
	// BeginTransaction calls to run in parallel. On the native durable path
	// without an active change stream, txnCommitMu is released before the
	// durable WAL wait so RefreshSnapshot does not block on fsync.
	m.txnCommitMu.RLock()
	if m.isClosing() {
		m.txnCommitMu.RUnlock()
		return backenddb.ErrClosed
	}
	cs := tx.getCommitState()
	if m.nativeJSON != nil {
		cs.nativeSeqFence.RLock()
	}
	newSeq := m.txnSeq.Load()
	// Fast-path skip when the retained native COW cut itself is still live, no
	// transaction commit is in flight, and no newer ELR WAL ticket exists.
	// Comparing cut identity (not just semanticRootSet pointer) also catches
	// successor cuts created by prepareInlinePointLocked that inherit the old
	// semanticRootSet with a changed shard root.
	if !tx.forceFullRefresh && m.nativeJSON != nil && tx.nativeCapture != nil &&
		newSeq == tx.startSeq &&
		cs.inFlightCount.Load() == 0 && !cs.commitSerialized.Load() &&
		tx.elrDepTicket == m.currentELRTicket() {
		if m.nativeJSON.db == nil {
			cs.nativeSeqFence.RUnlock()
			m.txnCommitMu.RUnlock()
			return backenddb.ErrClosed
		}
		if checker, ok := tx.nativeCapture.(interface{ IsCurrentNativeCut() bool }); ok && checker.IsCurrentNativeCut() {
			cs.nativeSeqFence.RUnlock()
			m.txnCommitMu.RUnlock()
			return nil
		}
	}
	var (
		newSnap          *backenddb.Snapshot
		newNativeCapture backenddb.NativeSemanticCapture
		inPlaceRefresher nativeCutInPlaceRefresher
		inPlaceRefreshed bool
		newNonTxnBegin   uint64
		newNonTxnEnd     uint64
		newNonTxnCap     bool
	)
	if m.nativeJSON != nil {
		if m.nativeJSON.db == nil {
			cs.nativeSeqFence.RUnlock()
			m.txnCommitMu.RUnlock()
			return backenddb.ErrClosed
		}
		if tx.nativeCapture != nil {
			if r, ok := tx.nativeCapture.(nativeCutInPlaceRefresher); ok {
				tx.borrowedMatMu.Lock()
				if len(tx.borrowedMaterializers) == 0 {
					// Detach borrowedMatCapture while mutating tx.nativeCapture
					// in place so no concurrent NewStoredDocumentJSONMaterializer
					// call can observe a half-refreshed capture.
					tx.borrowedMatCapture = nil
					inPlaceRefresher = r
				}
				tx.borrowedMatMu.Unlock()
			}
		}
		if inPlaceRefresher != nil {
			newNonTxnEnd = m.nonTxnEndSeq.Load()
			if err := inPlaceRefresher.BeginRefreshNativeCut(); err != nil {
				cs.nativeSeqFence.RUnlock()
				m.txnCommitMu.RUnlock()
				tx.setBorrowedMaterializerCaptureLocked(tx.nativeCapture)
				return err
			}
			newNonTxnBegin = m.nonTxnBeginSeq.Load()
			newNonTxnCap = true
			newNativeCapture = tx.nativeCapture
			inPlaceRefreshed = true
			cs.nativeSeqFence.RUnlock()
		} else {
			var err error
			newNonTxnEnd = m.nonTxnEndSeq.Load()
			newNativeCapture, err = m.nativeJSON.db.CapturePooledNativeSemanticState()
			newNonTxnBegin = m.nonTxnBeginSeq.Load()
			newNonTxnCap = true
			cs.nativeSeqFence.RUnlock()
			if err != nil {
				m.txnCommitMu.RUnlock()
				return err
			}
		}
	} else if m.db != nil {
		newSnap = m.db.AcquireSnapshot()
		if newSnap == nil {
			m.txnCommitMu.RUnlock()
			return backenddb.ErrClosed
		}
		newSnap.DetachForegroundRead()
	}
	m.txnCommitMu.RUnlock()

	type refreshedView struct {
		name                   string
		st                     *txnCollectionState
		view                   *CollectionReadView
		meta                   CollectionMeta
		incarnation            uint64
		snapIncarnation        uint64
		docGen                 uint64
		schemaHash             [32]byte
		schemaHashValid        bool
		legacyPrimaryRoot      uint64
		legacyCatalog          *collectionCatalog
		legacyCatalogBaseline  bool
		legacyCatalogHash      [32]byte
		legacyCatalogHashValid bool
		snapLegacyIncarnation  uint64
		existedInSnap          bool
		markPreRefresh         bool
	}
	var rebuiltBuf [4]refreshedView
	var rebuilt []refreshedView
	if n := tx.colCountLocked(); n <= len(rebuiltBuf) {
		rebuilt = rebuiltBuf[:0]
	} else {
		rebuilt = make([]refreshedView, 0, n)
	}
	cleanupRebuilt := func() {
		for i := range rebuilt {
			if rebuilt[i].view != nil {
				_ = rebuilt[i].view.releasePooled()
				rebuilt[i].view = nil
			}
		}
		if inPlaceRefreshed {
			inPlaceRefresher.AbortRefreshNativeCut()
			tx.setBorrowedMaterializerCaptureLocked(tx.nativeCapture)
		} else if newNativeCapture != nil {
			_ = backenddb.ReleaseNativeSemanticCapture(newNativeCapture)
		}
		if newSnap != nil {
			_ = newSnap.Close()
		}
	}

	var rebuildErr error
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		// An uncommitted CREATE has no backing collection or snapshot view.
		// Its schema and data live entirely in the transaction overlay.
		if !st.existedInSnap && st.col == nil {
			return true
		}
		var (
			view                   *CollectionReadView
			meta                   CollectionMeta
			incarnation            = st.nativeIncarnation
			snapIncarnation        = st.snapNativeIncarnation
			docGen                 = st.nativeDocGen
			schemaHash             = st.nativeSchemaHash
			schemaHashValid        = st.nativeSchemaHashValid
			legacyPrimaryRoot      = st.legacyPrimaryRoot
			legacyCatalog          = st.legacyCatalog
			legacyCatalogBaseline  = st.legacyCatalogBaseline
			legacyCatalogHash      = st.legacyCatalogHash
			legacyCatalogHashValid = st.legacyCatalogHashValid
			snapLegacyIncarnation  = st.snapLegacyIncarnation
			existedInSnap          = st.existedInSnap
			markPreRefresh         = false
			err                    error
		)
		if m.nativeJSON != nil {
			view, err = st.col.openNativeReadViewFromCapturePooled(newNativeCapture)
			if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
				rebuildErr = err
				return false
			}
			if errors.Is(err, tree.ErrKeyNotFound) {
				view = nil
				if !st.hasWrites && !st.hasStagedDDL() && !tx.hasRowLockOnCollectionLocked(name) {
					existedInSnap = false
					snapIncarnation = 0
					schemaHash = [32]byte{}
					schemaHashValid = false
				}
			} else if view != nil && view.nativeRead != nil && view.nativeRead.collection != nil {
				// Keep staged DDL tied to its original identity and data baseline.
				// Otherwise a refresh could hide a concurrent schema change or an
				// unincorporated write from commit.
				if !st.hasWrites && !st.hasStagedDDL() && !tx.hasRowLockOnCollectionLocked(name) {
					existedInSnap = true
					snapIncarnation = view.nativeRead.collection.incarnation
					incarnation = snapIncarnation
					docGen = view.nativeRead.collection.documentGeneration
					if view.nativeRead.collection.schema != nil {
						var fpErr error
						schemaHash, fpErr = view.nativeRead.collection.schema.schemaFingerprint()
						if fpErr != nil {
							_ = view.releasePooled()
							rebuildErr = fpErr
							return false
						}
						schemaHashValid = true
					} else {
						schemaHash = [32]byte{}
						schemaHashValid = false
					}
				} else if !st.hasStagedDDL() &&
					view.nativeRead.collection.incarnation == st.snapNativeIncarnation &&
					view.nativeRead.collection.schema != nil &&
					st.nativeSchemaHashValid {
					// Prior writes or row locks on this collection keep original
					// incarnation, schema, and per-key baselines pinned, while
					// advancing the whole-collection data generation to match the
					// refreshed view when schema is unchanged so a subsequent ALTER
					// scans and validates against the same snapshot.
					newSchemaHash, fpErr := view.nativeRead.collection.schema.schemaFingerprint()
					if fpErr != nil {
						_ = view.releasePooled()
						rebuildErr = fpErr
						return false
					}
					if newSchemaHash == st.nativeSchemaHash {
						docGen = view.nativeRead.collection.documentGeneration
						markPreRefresh = true
					}
				}
			}
		} else {
			catalog, catErr := st.col.catalogForSnapshotRaw(newSnap)
			if catErr != nil {
				rebuildErr = catErr
				return false
			}
			if catalog != nil {
				allowed, privErr := st.col.allowsLegacyPrivateStagingCatalog(newSnap, catalog)
				if privErr != nil {
					rebuildErr = privErr
					return false
				}
				if !allowed {
					rebuildErr = ErrTxnConflict
					return false
				}
				view = newCollectionReadViewAtSnapshot(st.col, newSnap, catalog, false, mappedresource.ScopeCollectionReadView)
			}
			if !st.hasWrites && !st.hasStagedDDL() && !tx.hasRowLockOnCollectionLocked(name) {
				if catalog != nil {
					existedInSnap = true
					inc, incErr := loadLegacyCatalogIncarnation(newSnap, name)
					if incErr != nil {
						if view != nil {
							_ = view.releasePooled()
						}
						rebuildErr = incErr
						return false
					}
					snapLegacyIncarnation = inc
					legacyPrimaryRoot = catalog.rootID(catalog.primaryRootName)
					legacyCatalog = catalog
					legacyCatalogBaseline = true
					legacyCatalogHash = [32]byte{}
					legacyCatalogHashValid = false
				} else {
					existedInSnap = false
					snapLegacyIncarnation = 0
					legacyPrimaryRoot = 0
					legacyCatalog = nil
					legacyCatalogBaseline = false
					legacyCatalogHash = [32]byte{}
					legacyCatalogHashValid = false
				}
			} else if !st.hasStagedDDL() && catalog != nil && st.legacyCatalog != nil {
				inc, incErr := loadLegacyCatalogIncarnation(newSnap, name)
				if incErr != nil {
					if view != nil {
						_ = view.releasePooled()
					}
					rebuildErr = incErr
					return false
				}
				if inc == st.snapLegacyIncarnation {
					sameSchema, sErr := legacyCatalogSameSchema(st.legacyCatalog, catalog)
					if sErr != nil {
						if view != nil {
							_ = view.releasePooled()
						}
						rebuildErr = sErr
						return false
					}
					if sameSchema {
						legacyPrimaryRoot = catalog.rootID(catalog.primaryRootName)
						legacyCatalog = catalog
						legacyCatalogBaseline = true
						legacyCatalogHash = [32]byte{}
						legacyCatalogHashValid = false
						markPreRefresh = true
					}
				}
			}
		}
		meta, err = viewMetaReadOnly(view, st.col)
		if err != nil {
			if view != nil {
				_ = view.releasePooled()
			}
			rebuildErr = err
			return false
		}
		rebuilt = append(rebuilt, refreshedView{
			name:                   name,
			st:                     st,
			view:                   view,
			meta:                   meta,
			incarnation:            incarnation,
			snapIncarnation:        snapIncarnation,
			docGen:                 docGen,
			schemaHash:             schemaHash,
			schemaHashValid:        schemaHashValid,
			legacyPrimaryRoot:      legacyPrimaryRoot,
			legacyCatalog:          legacyCatalog,
			legacyCatalogBaseline:  legacyCatalogBaseline,
			legacyCatalogHash:      legacyCatalogHash,
			legacyCatalogHashValid: legacyCatalogHashValid,
			snapLegacyIncarnation:  snapLegacyIncarnation,
			existedInSnap:          existedInSnap,
			markPreRefresh:         markPreRefresh,
		})
		return true
	})
	if rebuildErr != nil {
		cleanupRebuilt()
		return rebuildErr
	}

	var closeErr error
	for i := range rebuilt {
		rv := &rebuilt[i]
		name := rv.name
		st := rv.st
		clearLockedCache := true
		if m.nativeJSON != nil {
			clearLockedCache = !nativeReadViewSameCollectionCut(st.view, rv.view, st.nativeIncarnation)
		}
		if st.view != nil {
			closeErr = errors.Join(closeErr, st.view.releasePooled())
		}
		st.view = rv.view
		if clearLockedCache {
			tx.clearLockedReadCacheLocked(st)
		}
		if !st.hasStagedDDL() {
			st.meta = rv.meta
		}
		st.nativeIncarnation = rv.incarnation
		st.snapNativeIncarnation = rv.snapIncarnation
		st.nativeDocGen = rv.docGen
		st.nativeSchemaHash = rv.schemaHash
		st.nativeSchemaHashValid = rv.schemaHashValid
		st.legacyPrimaryRoot = rv.legacyPrimaryRoot
		st.legacyCatalog = rv.legacyCatalog
		st.legacyCatalogBaseline = rv.legacyCatalogBaseline
		st.legacyCatalogHash = rv.legacyCatalogHash
		st.legacyCatalogHashValid = rv.legacyCatalogHashValid
		st.snapLegacyIncarnation = rv.snapLegacyIncarnation
		st.existedInSnap = rv.existedInSnap

		// Prune cached baselines for keys that are neither currently staged for
		// write nor protected by a row lock held by this transaction, so future
		// writes to those keys capture fresh baselines from the refreshed view.
		if st.staged.baselinesLen() > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedStaged
		}
		st.staged.pruneBaselines(func(docKey string) bool {
			if tx.rowLocks != nil {
				if _, locked := tx.rowLocks[txnKeyID{collection: name, docID: docKey}]; locked {
					return true
				}
			}
			if tx.opts.TrackReadSet && st.reads != nil {
				if _, tracked := st.reads[docKey]; tracked {
					return true
				}
			}
			return false
		})
		if rv.markPreRefresh {
			for i := range st.staged.entries {
				e := &st.staged.entries[i]
				if e.hasBaseline && !e.baseline.preRefresh {
					e.baseline.preRefresh = true
				}
			}
		}
		if newNonTxnCap && st.staged.baselinesLen() == 0 && !st.hasWrites && !st.hasStagedDDL() && !tx.hasRowLockOnCollectionLocked(name) {
			st.snapNonTxnCleanToken = encodeSnapNonTxnCleanToken(newNonTxnBegin, newNonTxnEnd, true)
			if rv.view != nil && rv.view.nativeRead != nil && rv.view.nativeRead.collection != nil {
				st.snapNonTxnDocGen = rv.docGen
				st.snapNonTxnDocGenSet = true
			} else {
				st.snapNonTxnDocGen = 0
				st.snapNonTxnDocGenSet = false
			}
		}
	}
	if inPlaceRefreshed {
		inPlaceRefresher.CommitRefreshNativeCut()
		tx.setBorrowedMaterializerCaptureLocked(tx.nativeCapture)
	} else {
		closeErr = errors.Join(closeErr, tx.closeBorrowedMaterializersAndDetachLocked(false))
		if tx.nativeCapture != nil {
			closeErr = errors.Join(closeErr, backenddb.ReleaseNativeSemanticCapture(tx.nativeCapture))
		}
		tx.nativeCapture = newNativeCapture
		tx.setBorrowedMaterializerCaptureLocked(newNativeCapture)
	}
	if tx.snap != nil {
		closeErr = errors.Join(closeErr, tx.snap.Close())
	}
	tx.snap = newSnap
	tx.startSeq = newSeq
	tx.ensureColdLocked().snapshotGen++
	if newNonTxnCap {
		tx.snapNonTxnCleanToken = encodeSnapNonTxnCleanToken(newNonTxnBegin, newNonTxnEnd, true)
	}
	tx.forceFullRefresh = false
	if ticket := m.currentELRTicket(); ticket > tx.elrDepTicket {
		tx.elrDepTicket = ticket
	}
	tx.recomputeActiveTxnSeqLocked()
	return closeErr
}

func (tx *Transaction) recomputeActiveTxnSeqLocked() {
	minTrackedSeq := tx.startSeq
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		st.staged.forEachBaseline(func(_ string, b txnSnapBaseline) bool {
			if b.baseSeq < minTrackedSeq {
				minTrackedSeq = b.baseSeq
			}
			return true
		})
		return true
	})
	if tx.cold != nil {
		for i := range tx.cold.savepoints {
			for _, sc := range tx.cold.savepoints[i].collections {
				if sc.staged != nil {
					sc.staged.forEachBaseline(func(_ string, b txnSnapBaseline) bool {
						if b.baseSeq < minTrackedSeq {
							minTrackedSeq = b.baseSeq
						}
						return true
					})
				}
			}
		}
	}
	tx.manager.updateActiveTxnSeq(tx, minTrackedSeq)
}

func (tx *Transaction) incRowLockCountLocked(colName string) {
	if tx.rowLockCounts == nil {
		tx.rowLockCounts = txnRowLockCountsMapPool.Get().(map[string]int)
	}
	tx.rowLockCounts[colName]++
	if len(tx.rowLockCounts) > txnRowLockCountsMapPoolMaxLen {
		tx.rowLockCountsOversized = true
	}
}

func (tx *Transaction) decRowLockCountLocked(colName string) bool {
	if tx.rowLockCounts == nil {
		return false
	}
	n := tx.rowLockCounts[colName]
	if n <= 1 {
		delete(tx.rowLockCounts, colName)
		return n == 1
	}
	tx.rowLockCounts[colName] = n - 1
	return false
}

func (tx *Transaction) hasRowLockOnCollectionLocked(colName string) bool {
	return tx.rowLockCounts[colName] > 0
}

// Meta returns a defensive copy of the captured CollectionMeta for
// collectionName within the transaction's snapshot.
func (tx *Transaction) Meta(collectionName string) (CollectionMeta, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return CollectionMeta{}, ErrTxnClosed
	}
	st, err := tx.ensureCollectionWithModeLocked(collectionName, true)
	if err != nil {
		return CollectionMeta{}, err
	}
	return *st.meta.copy(), nil
}

// MetaView returns a read-only view of the captured CollectionMeta for
// collectionName within the transaction's snapshot without cloning RowSchema,
// Indexes, or other nested slices/maps. Callers MUST NOT mutate the returned
// CollectionMeta or any slice, map, or pointer reachable from it; use Meta for
// mutable copies.
func (tx *Transaction) MetaView(collectionName string) (CollectionMeta, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return CollectionMeta{}, ErrTxnClosed
	}
	st, err := tx.ensureCollectionWithModeLocked(collectionName, true)
	if err != nil {
		return CollectionMeta{}, err
	}
	return st.meta, nil
}

// Get reads documentID from collectionName, observing the transaction's own
// staged writes layered over its pinned snapshot. Returns (nil, nil) if not found.
func (tx *Transaction) Get(collectionName string, documentID []byte) ([]byte, error) {
	out, found, err := tx.GetInto(collectionName, documentID, nil)
	if err != nil || !found {
		return nil, err
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	return out, nil
}

// GetInto reads documentID from collectionName into dst, observing the
// transaction's own staged writes layered over its pinned snapshot.
func (tx *Transaction) GetInto(collectionName string, documentID []byte, dst []byte) ([]byte, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return dst[:0], false, ErrTxnClosed
	}
	if len(documentID) == 0 {
		return dst[:0], false, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionWithModeLocked(collectionName, true)
	if err != nil {
		return dst[:0], false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, documentID)
	}
	if w, ok := st.staged.getWriteBytes(documentID); ok {
		if w.op == txnOpDelete {
			return dst[:0], false, nil
		}
		out := append(dst[:0], w.document...)
		if out == nil {
			out = []byte{}
		}
		return out, true, nil
	}
	return tx.readFromViewLocked(st, documentID, dst)
}

// Scan visits documents in collectionName in ascending document-ID order,
// merging the pinned snapshot with the transaction's own staged writes.
//
// The callback runs while holding the transaction lock and must not call other
// methods on the same Transaction.
// TransactionCollectionScan is a cursor for streaming bounded pages from a
// transaction-visible collection view while preserving preexisting staged puts
// and deletes without copying or sorting writes staged after cursor creation.
type TransactionCollectionScan struct {
	tx             *Transaction
	collectionName string
	colState       *txnCollectionState
	snapshotGen    uint64
	lifecycleGen   uint64
	staged         []txnStagedWrite
	stagedIdx      int
	afterID        []byte
	done           bool
}

// BeginCollectionScan opens a cursor over the collection's visible rows at the
// current transaction state (merging the pinned snapshot with preexisting
// staged writes sorted once up front). Subsequent StagePatchDocuments calls on
// completed pages do not force re-copying or re-sorting staged writes.
func (tx *Transaction) BeginCollectionScan(collectionName string) (*TransactionCollectionScan, error) {
	if tx == nil {
		return nil, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil, ErrTxnClosed
	}
	st, err := tx.ensureCollectionWithModeLocked(collectionName, true)
	if err != nil {
		return nil, err
	}
	st.scanned = true

	var staged []txnStagedWrite
	if nWrites := st.staged.writesLen(); nWrites > 0 {
		staged = make([]txnStagedWrite, 0, nWrites)
		for i := range st.staged.entries {
			e := &st.staged.entries[i]
			if e.hasWrite {
				staged = append(staged, e.write)
			}
		}
		if !st.staged.strictlySorted() && len(staged) > 1 {
			sort.Slice(staged, func(i, j int) bool {
				return bytes.Compare(staged[i].docID, staged[j].docID) < 0
			})
		}
	}
	return &TransactionCollectionScan{
		tx:             tx,
		collectionName: collectionName,
		colState:       st,
		snapshotGen:    tx.snapshotGenLocked(),
		lifecycleGen:   st.lifecycleGen,
		staged:         staged,
	}, nil
}

// NextPage emits up to maxDocuments visible rows strictly after the previous
// page's last emitted document ID and returns whether more rows remain.
func (s *TransactionCollectionScan) NextPage(maxDocuments int, fn func(DocumentRecord) (bool, error)) (bool, error) {
	if s == nil || s.tx == nil {
		return false, ErrTxnClosed
	}
	if s.done {
		return false, nil
	}
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	tx := s.tx
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if tx.manager != nil && tx.manager.CollectionRLSPolicy(s.collectionName).Enabled {
		if !tx.hasRLSBypassLocked(s.collectionName) {
			return false, ErrRLSMissingPrincipal
		}
	}
	if tx.snapshotGenLocked() != s.snapshotGen {
		return false, ErrTxnConflict
	}
	st := tx.lookupColLocked(s.collectionName)
	if st == nil || st != s.colState || st.lifecycleGen != s.lifecycleGen || st.stagedDropped {
		return false, ErrTxnConflict
	}
	if tx.manager != nil && !tx.hasRLSBypassLocked(s.collectionName) && (st.meta.RequiresRLS || tx.manager.collectionRequiresUnavailableRLS(st.meta)) {
		return false, ErrRLSMissingPrincipal
	}
	st.scanned = true

	// Advance cursor past any preexisting staged writes at or before s.afterID
	// in O(1) amortized time across pages.
	if len(s.afterID) > 0 {
		for s.stagedIdx < len(s.staged) && bytes.Compare(s.staged[s.stagedIdx].docID, s.afterID) <= 0 {
			s.stagedIdx++
		}
	}
	stagedIdx := s.stagedIdx
	emitted := 0
	hasMore := false
	stopRequested := false
	stopped := false

	emitRecord := func(id, doc []byte) (bool, error) {
		if stopRequested || emitted >= maxDocuments {
			hasMore = true
			stopped = true
			return false, nil
		}
		if tx.shouldTrackReadsLocked() {
			tx.recordReadLocked(st, id)
		}
		cont, cbErr := fn(DocumentRecord{
			ID:       append([]byte(nil), id...),
			Document: cloneTxnDocumentBytes(doc),
		})
		if cbErr != nil {
			stopped = true
			return false, cbErr
		}
		emitted++
		s.afterID = append(s.afterID[:0], id...)
		if !cont {
			stopRequested = true
		}
		return true, nil
	}

	visitSnapshot := func(rec DocumentRecord) (bool, error) {
		for stagedIdx < len(s.staged) && bytes.Compare(s.staged[stagedIdx].docID, rec.ID) < 0 {
			w := s.staged[stagedIdx]
			if w.op == txnOpPut {
				cont, cbErr := emitRecord(w.docID, w.document)
				if cbErr != nil || !cont {
					return false, cbErr
				}
			}
			stagedIdx++
		}
		if stagedIdx < len(s.staged) && bytes.Equal(s.staged[stagedIdx].docID, rec.ID) {
			w := s.staged[stagedIdx]
			if w.op == txnOpDelete {
				stagedIdx++
				return true, nil
			}
			cont, cbErr := emitRecord(w.docID, w.document)
			if cbErr != nil || !cont {
				return false, cbErr
			}
			stagedIdx++
			return true, nil
		}
		return emitRecord(rec.ID, rec.Document)
	}

	// Snapshot the page start cursor into an independent slice because
	// underlying iterators (e.g. primaryIterator) retain start by reference
	// across Next() while emitRecord mutates s.afterID in place.
	var pageAfterID []byte
	if len(s.afterID) > 0 {
		pageAfterID = append([]byte(nil), s.afterID...)
	}
	if err := tx.scanViewAfterLocked(st, pageAfterID, visitSnapshot); err != nil {
		return false, err
	}

	for !stopped && stagedIdx < len(s.staged) {
		w := s.staged[stagedIdx]
		if w.op == txnOpPut {
			cont, cbErr := emitRecord(w.docID, w.document)
			if cbErr != nil {
				return false, cbErr
			}
			if !cont {
				break
			}
		}
		stagedIdx++
	}

	if !hasMore {
		s.done = true
	}
	return hasMore, nil
}

func (tx *Transaction) Scan(collectionName string, maxDocuments int, fn func(DocumentRecord) (bool, error)) (bool, error) {
	return tx.ScanAfter(collectionName, nil, maxDocuments, fn)
}

// ScanAfter is the bounded cursor form of Scan. It visits visible documents
// whose IDs sort strictly after afterID (when len(afterID) > 0) in ascending
// document-ID order, merging snapshot entries with staged writes in this tx.
func (tx *Transaction) ScanAfter(collectionName string, afterID []byte, maxDocuments int, fn func(DocumentRecord) (bool, error)) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	st, err := tx.ensureCollectionWithModeLocked(collectionName, true)
	if err != nil {
		return false, err
	}
	st.scanned = true

	// Collect only sorted staged writes strictly after afterID (if any).
	var staged []txnStagedWrite
	if nWrites := st.staged.writesLen(); nWrites > 0 {
		staged = make([]txnStagedWrite, 0, nWrites)
		for i := range st.staged.entries {
			e := &st.staged.entries[i]
			if !e.hasWrite {
				continue
			}
			if len(afterID) > 0 && bytes.Compare(e.write.docID, afterID) <= 0 {
				continue
			}
			staged = append(staged, e.write)
		}
		if !st.staged.strictlySorted() && len(staged) > 1 {
			sort.Slice(staged, func(i, j int) bool {
				return bytes.Compare(staged[i].docID, staged[j].docID) < 0
			})
		}
	}

	emitted := 0
	truncated := false
	stopped := false
	stagedIdx := 0

	emitRecord := func(id, doc []byte) (bool, error) {
		if emitted >= maxDocuments {
			truncated = true
			stopped = true
			return false, nil
		}
		if tx.shouldTrackReadsLocked() {
			tx.recordReadLocked(st, id)
		}
		emitted++
		cont, cbErr := fn(DocumentRecord{
			ID:       append([]byte(nil), id...),
			Document: cloneTxnDocumentBytes(doc),
		})
		if cbErr != nil {
			stopped = true
			return false, cbErr
		}
		if !cont {
			stopped = true
			return false, nil
		}
		return true, nil
	}

	visitSnapshot := func(rec DocumentRecord) (bool, error) {
		// Emit any staged puts strictly smaller than rec.ID.
		for stagedIdx < len(staged) && bytes.Compare(staged[stagedIdx].docID, rec.ID) < 0 {
			w := staged[stagedIdx]
			stagedIdx++
			if w.op == txnOpPut {
				cont, cbErr := emitRecord(w.docID, w.document)
				if cbErr != nil || !cont {
					return false, cbErr
				}
			}
		}
		// Check if rec.ID is overridden or deleted by staged write.
		if stagedIdx < len(staged) && bytes.Equal(staged[stagedIdx].docID, rec.ID) {
			w := staged[stagedIdx]
			stagedIdx++
			if w.op == txnOpDelete {
				return true, nil
			}
			return emitRecord(w.docID, w.document)
		}
		return emitRecord(rec.ID, rec.Document)
	}

	if err := tx.scanViewAfterLocked(st, afterID, visitSnapshot); err != nil {
		return false, err
	}

	// Emit remaining staged puts after snapshot end.
	for !stopped && stagedIdx < len(staged) {
		w := staged[stagedIdx]
		stagedIdx++
		if w.op == txnOpPut {
			cont, cbErr := emitRecord(w.docID, w.document)
			if cbErr != nil {
				return false, cbErr
			}
			if !cont {
				break
			}
		}
	}

	return truncated, nil
}

// Insert stages a new document insert in collectionName. Returns
// ErrDocumentExists if the document already exists in the transaction view.
func (tx *Transaction) Insert(collectionName string, id, document []byte) ([]byte, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return nil, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return nil, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return nil, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	exists, err := tx.keyExistsLocked(st, id)
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, ErrDocumentExists
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return nil, err
	}
	ownedID := tx.cloneDocBytesLocked(id)
	ownedDoc := tx.cloneDocBytesLocked(document)
	if err := tx.stageWriteLocked(st, txnStagedWrite{
		op:       txnOpPut,
		changeOp: txnChangeOpInsert,
		docID:    ownedID,
		document: ownedDoc,
	}); err != nil {
		return nil, err
	}
	return append([]byte(nil), ownedID...), nil
}

// ReserveStagedWrites records a capacity hint for the transaction's internal
// staging maps (writes, rebases under READ COMMITTED, and snapshot baselines)
// for collectionName (clamped to a safe upper bound), avoiding repeated map
// growth and rehashing during large batch updates or commit-time READ COMMITTED
// rebases.
//
// ReserveStagedWrites does not open or register collectionName in the
// transaction's touched collection set; hints are applied lazily when a real
// write/rebase/insert allocates nil maps, and existing non-nil maps are never
// rebuilt or copied.
func (tx *Transaction) ReserveStagedWrites(collectionName string, n int) {
	if tx == nil || n <= 0 || collectionName == "" {
		return
	}
	if n > txnReserveStagedWritesMax {
		n = txnReserveStagedWritesMax
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed || tx.opts.ReadOnly {
		return
	}
	if tx.stagedWriteHints == nil {
		tx.stagedWriteHints = make(map[string]int, 2)
	}
	if n > tx.stagedWriteHints[collectionName] {
		tx.stagedWriteHints[collectionName] = n
	}
}

func (tx *Transaction) stagedWriteHintLocked(colName string, minCap int) int {
	n := minCap
	if tx.stagedWriteHints != nil {
		if h := tx.stagedWriteHints[colName]; h > n {
			n = h
		}
	}
	return n
}

// InsertBatch atomically validates and stages multiple new document inserts in
// collectionName under a single transaction lock acquisition. If any id is
// empty, duplicated within the batch, or already exists in the transaction
// view, InsertBatch returns an error without staging any mutations.
func (tx *Transaction) InsertBatch(collectionName string, ids, documents [][]byte) error {
	if tx == nil {
		return ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	if len(ids) != len(documents) {
		return errors.New("collections: ids and documents length mismatch")
	}
	if len(ids) == 0 {
		return nil
	}
	sortedUnique := true
	for i, id := range ids {
		if len(id) == 0 {
			return errors.New("collections: document id cannot be empty")
		}
		if sortedUnique && i > 0 {
			cmp := bytes.Compare(ids[i-1], id)
			if cmp == 0 {
				return ErrDocumentExists
			}
			if cmp > 0 {
				sortedUnique = false
			}
		}
	}
	if !sortedUnique {
		if len(ids) > 4 {
			var seen map[string]struct{}
			if len(ids) <= txnBatchScratchPoolMaxLen {
				seen = getInsertBatchSeenMap(len(ids))
				defer putInsertBatchSeenMap(seen)
			} else {
				seen = make(map[string]struct{}, len(ids))
			}
			for _, id := range ids {
				key := unsafeStringFromBytes(id)
				if _, dup := seen[key]; dup {
					return ErrDocumentExists
				}
				seen[key] = struct{}{}
			}
		} else {
			for i := 1; i < len(ids); i++ {
				id := ids[i]
				for j := 0; j < i; j++ {
					if bytes.Equal(ids[j], id) {
						return ErrDocumentExists
					}
				}
			}
		}
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	trackReads := tx.shouldTrackReadsLocked()
	allAbsentInRange := false
	if sortedUnique && len(ids) >= 2 && st.staged.writesLen() == 0 && !st.stagedCreated && !st.stagedDropped && !st.schemaAltered && len(st.lockedReadCache) == 0 && st.view != nil && st.view.nativeRead != nil {
		allAbsentInRange = st.view.nativeRead.rangeAbsent(ids[0], ids[len(ids)-1])
	}
	// Pre-validate every key before mutating st.staged so a duplicate or
	// existing-key failure leaves zero partial writes staged.
	if !allAbsentInRange {
		readDst := tx.ensureHotScratchLocked().readBuf[:0]
		for _, id := range ids {
			if w, ok := st.staged.getWriteBytes(id); ok {
				if w.op == txnOpPut {
					if trackReads {
						tx.recordReadLocked(st, id)
					}
					return ErrDocumentExists
				}
				// Staged delete: absent in transaction view; snapshot baseline
				// was already captured when the delete was staged.
				continue
			}
			_, found, err := tx.readFromViewLocked(st, id, readDst)
			if err != nil {
				return err
			}
			if found {
				if trackReads {
					tx.recordReadLocked(st, id)
				}
				return ErrDocumentExists
			}
		}
	}
	initCap := tx.stagedWriteHintLocked(st.name, len(ids))
	st.ensureStagedTable(initCap)
	captureBaseline := !st.stagedCreated && !st.stagedDropped
	if trackReads {
		st.ensureReadsMap(initCap)
	}
	// Pack owned IDs and non-empty documents into bounded 64 KiB 3-index
	// cap-clamped pooled chunks (reusing tx's active tail chunk across
	// statements) so multi-row batches reuse chunks across transactions while
	// bounding retained memory per surviving row to <= 64 KiB. For single-row
	// inserts, reuse tx's pooled docCloneSlab directly.
	useCloneSlab := len(ids) == 1
	for i, id := range ids {
		var ownedID []byte
		if useCloneSlab {
			ownedID = tx.cloneDocBytesLocked(id)
		} else if len(id) <= txnInsertBatchDocSlabMaxDocSize {
			ownedID = tx.allocBatchDocBytesLocked(len(id))
			copy(ownedID, id)
		} else {
			ownedID = append([]byte(nil), id...)
		}
		// ownedID is backed by our immutable transaction-owned chunk and
		// cap-clamped, so unsafeStringFromBytes avoids a per-row string copy.
		key := unsafeStringFromBytes(ownedID)

		var ownedDoc []byte
		srcDoc := documents[i]
		if len(srcDoc) == 0 {
			ownedDoc = []byte{}
		} else if useCloneSlab {
			ownedDoc = tx.cloneDocBytesLocked(srcDoc)
		} else if len(srcDoc) <= txnInsertBatchDocSlabMaxDocSize {
			ownedDoc = tx.allocBatchDocBytesLocked(len(srcDoc))
			copy(ownedDoc, srcDoc)
		} else {
			ownedDoc = tx.cloneDocBytesLocked(srcDoc)
		}

		if trackReads {
			st.recordTrackedRead(key)
		}
		if len(st.rebases) > 0 {
			if _, had := st.rebases[key]; had {
				if len(st.rebases) > txnCollectionStatePoolMaxMapLen {
					st.oversizedMaps |= txnStateOversizedRebases
				}
				delete(st.rebases, key)
				tx.rebaseSetSeq++
			}
		}
		prev, hadPrev, err := st.staged.setWriteAndBaselineBytes(ownedID, txnStagedWrite{
			op:       txnOpPut,
			changeOp: txnChangeOpInsert,
			docID:    ownedID,
			document: ownedDoc,
		}, txnSnapBaseline{
			existed: false,
			baseSeq: tx.startSeq,
		}, captureBaseline)
		if err != nil {
			return err
		}
		if hadPrev && prev.rebaseBatch != nil {
			st.indexedRebaseCount--
			tx.rebaseSetSeq++
		}
		st.hasWrites = true
		if len(st.lockedReadCache) > 0 {
			tx.deleteLockedReadCacheLocked(st, key)
		}
	}
	if len(st.reads) > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedReads
	}
	if st.staged.len() > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	return nil
}

// Replace stages a replacement of an existing document in collectionName.
// Returns (false, nil) if the document does not exist in the transaction view.
func (tx *Transaction) Replace(collectionName string, id, document []byte) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	exists, err := tx.keyExistsLocked(st, id)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return false, err
	}
	if err := tx.stageWriteLocked(st, txnStagedWrite{
		op:       txnOpPut,
		changeOp: txnChangeOpReplace,
		docID:    tx.cloneDocBytesLocked(id),
		document: tx.cloneDocBytesLocked(document),
	}); err != nil {
		return false, err
	}
	return true, nil
}

// ReplaceBatch validates and stages replacements of existing documents in
// collectionName under a single transaction lock acquisition, matching
// sequential Replace semantics. Rows that do not exist in the transaction view
// are skipped without error and do not increment the returned replaced count
// (while still recording read-set entries under read tracking). Empty
// replacement documents are permitted identically to Replace, and duplicate IDs
// within the batch follow last-write-wins semantics. If any pre-validation or
// view-read error occurs, ReplaceBatch returns without mutating st.writes,
// st.reads, or st.snapBaseline.
func (tx *Transaction) ReplaceBatch(collectionName string, ids, documents [][]byte) (int, error) {
	if tx == nil {
		return 0, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return 0, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return 0, ErrTxnReadOnly
	}
	if len(ids) != len(documents) {
		return 0, errors.New("collections: ids and documents length mismatch")
	}
	if len(ids) == 0 {
		return 0, nil
	}
	sortedUnique := true
	for i, id := range ids {
		if len(id) == 0 {
			return 0, errors.New("collections: document id cannot be empty")
		}
		if sortedUnique && i > 0 && bytes.Compare(ids[i-1], id) >= 0 {
			sortedUnique = false
		}
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return 0, err
	}

	trackReads := tx.shouldTrackReadsLocked()
	captureBaseline := !st.stagedCreated && !st.stagedDropped
	useLockedCache := !st.stagedCreated && !st.stagedDropped && st.view != nil && !st.schemaAltered && len(st.lockedReadCache) > 0 && tx.rowLocks != nil

	var planBuf [16]replaceBatchPlanItem
	var plan []replaceBatchPlanItem
	if len(ids) <= len(planBuf) {
		plan = planBuf[:len(ids)]
	} else if len(ids) <= txnBatchScratchPoolMaxLen {
		var planPoolBuf *replaceBatchPlanBuf
		planPoolBuf, plan = getReplaceBatchPlan(len(ids))
		defer putReplaceBatchPlan(planPoolBuf)
	} else {
		plan = make([]replaceBatchPlanItem, len(ids))
	}

	useCloneSlab := len(ids) == 1
	var (
		seenIdx     map[string]int
		readScratch []byte
	)
	if !sortedUnique {
		if len(ids) <= txnBatchScratchPoolMaxLen {
			seenIdx = getReplaceBatchSeenIdxMap(len(ids))
			defer putReplaceBatchSeenIdxMap(seenIdx)
		} else {
			seenIdx = make(map[string]int, len(ids))
		}
	}
	cloneBaselineDoc := func(src []byte) []byte {
		if len(src) == 0 {
			return []byte{}
		}
		if useCloneSlab {
			return tx.cloneDocBytesLocked(src)
		}
		if len(src) <= txnInsertBatchDocSlabMaxDocSize {
			owned := tx.allocBatchDocBytesLocked(len(src))
			copy(owned, src)
			return owned
		}
		return tx.cloneDocBytesLocked(src)
	}

	// Pre-validate every row and resolve view existence/baselines before
	// mutating st.staged or st.reads so any read error
	// leaves zero partial mutations staged.
	for i, id := range ids {
		key := unsafeStringFromBytes(id)
		if seenIdx != nil {
			if prevIdx, dup := seenIdx[key]; dup {
				// Replace never creates or deletes rows, so existence is
				// invariant across duplicates within the same batch.
				plan[i] = plan[prevIdx]
				plan[i].superseded = false
				plan[prevIdx].superseded = true
				plan[prevIdx].needBaseline = false
				plan[prevIdx].baselineDoc = nil
				seenIdx[key] = i
				continue
			}
			seenIdx[key] = i
		}
		inWrites := false
		hasBaseline := !captureBaseline
		if idx, ok := st.staged.lookupBytes(id); ok {
			e := &st.staged.entries[idx]
			if e.hasWrite {
				inWrites = true
				plan[i].exists = e.write.op == txnOpPut
			}
			if !hasBaseline && e.hasBaseline {
				hasBaseline = true
			}
		}
		if inWrites {
			if !hasBaseline && (plan[i].exists || trackReads) {
				doc, found, readErr := tx.readFromViewUncachedLocked(st, id, readScratch[:0])
				if readErr != nil {
					return 0, readErr
				}
				plan[i].needBaseline = true
				plan[i].baselineFound = found
				if found {
					plan[i].baselineDoc = cloneBaselineDoc(doc)
				}
				if cap(doc) <= txnInsertBatchDocChunkBytes {
					readScratch = doc[:0]
				}
			}
			continue
		}
		if useLockedCache {
			if span, ok := st.lockedReadCache[key]; ok && tx.rowLocks[txnKeyID{collection: st.name, docID: key}] == RowLockModeUpdate {
				plan[i].exists = true
				if !hasBaseline {
					plan[i].needBaseline = true
					plan[i].baselineFound = true
					plan[i].baselineDoc = cloneBaselineDoc(st.lockedReadArena[span.start:span.end])
				}
				continue
			}
		}
		doc, found, readErr := tx.readFromViewUncachedLocked(st, id, readScratch[:0])
		if readErr != nil {
			return 0, readErr
		}
		plan[i].exists = found
		if !hasBaseline && (found || trackReads) {
			plan[i].needBaseline = true
			plan[i].baselineFound = found
			if found {
				plan[i].baselineDoc = cloneBaselineDoc(doc)
			}
		}
		if cap(doc) <= txnInsertBatchDocChunkBytes {
			readScratch = doc[:0]
		}
	}

	writeCount := 0
	readCount := 0
	baselineCount := 0
	for i := range plan {
		p := &plan[i]
		if p.superseded {
			continue
		}
		if !p.exists && !trackReads {
			continue
		}
		if trackReads {
			readCount++
		}
		if p.needBaseline {
			baselineCount++
		}
		if p.exists {
			writeCount++
		}
	}
	if writeCount == 0 && readCount == 0 {
		return 0, nil
	}
	if writeCount > 0 {
		st.ensureStagedTable(tx.stagedWriteHintLocked(st.name, writeCount))
	} else if baselineCount > 0 {
		baseCap := baselineCount
		if baseCap < 4 {
			baseCap = 4
		}
		st.ensureStagedTable(baseCap)
	}
	if readCount > 0 {
		readCap := readCount
		if readCap < 4 {
			readCap = 4
		}
		st.ensureReadsMap(readCap)
	}

	replaced := 0
	for i := range plan {
		p := &plan[i]
		if p.exists {
			replaced++
		}
		if p.superseded {
			continue
		}
		if !p.exists && !trackReads {
			continue
		}
		id := ids[i]
		var ownedID []byte
		if useCloneSlab {
			ownedID = tx.cloneDocBytesLocked(id)
		} else if len(id) <= txnInsertBatchDocSlabMaxDocSize {
			ownedID = tx.allocBatchDocBytesLocked(len(id))
			copy(ownedID, id)
		} else {
			ownedID = append([]byte(nil), id...)
		}
		key := unsafeStringFromBytes(ownedID)

		if trackReads {
			st.recordTrackedRead(key)
		}
		if p.needBaseline {
			var bdoc []byte
			if p.baselineFound {
				bdoc = p.baselineDoc
			}
			if _, err := st.staged.captureBaselineBytes(ownedID, txnSnapBaseline{
				existed: p.baselineFound,
				baseSeq: tx.startSeq,
				doc:     bdoc,
			}); err != nil {
				return replaced, err
			}
		}
		if !p.exists {
			continue
		}

		var ownedDoc []byte
		srcDoc := documents[i]
		if len(srcDoc) == 0 {
			ownedDoc = []byte{}
		} else if useCloneSlab {
			ownedDoc = tx.cloneDocBytesLocked(srcDoc)
		} else if len(srcDoc) <= txnInsertBatchDocSlabMaxDocSize {
			ownedDoc = tx.allocBatchDocBytesLocked(len(srcDoc))
			copy(ownedDoc, srcDoc)
		} else {
			ownedDoc = tx.cloneDocBytesLocked(srcDoc)
		}

		if err := tx.stageWriteWithKeyLocked(st, key, txnStagedWrite{
			op:       txnOpPut,
			changeOp: txnChangeOpReplace,
			docID:    ownedID,
			document: ownedDoc,
		}); err != nil {
			return replaced, err
		}
	}
	if len(st.reads) > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedReads
	}
	if st.staged.len() > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	return replaced, nil
}

// Update reads the current document in the transaction view, invokes update,
// and stages the replacement if changed is true.
//
// The callback runs while holding the transaction lock and must not call other
// methods on the same Transaction.
func (tx *Transaction) Update(collectionName string, id []byte, update func(current []byte) (replacement []byte, changed bool, err error)) (bool, bool, error) {
	return tx.updateCore(collectionName, id, update, true)
}

// UpdateBorrowed behaves like Update, except current passed to update may
// alias transaction-owned scratch memory (for reads from storage) or the
// staged write slice (for uncommitted writes in tx).
//
// Callers MUST NOT mutate current in place and MUST NOT retain current past
// the return of update. Callers that need an isolated slice that may be
// retained or mutated must use Update instead.
//
// The callback runs while holding the transaction lock and must not call other
// methods on the same Transaction.
func (tx *Transaction) UpdateBorrowed(collectionName string, id []byte, update func(current []byte) (replacement []byte, changed bool, err error)) (bool, bool, error) {
	return tx.updateCore(collectionName, id, update, false)
}

func (tx *Transaction) updateCore(collectionName string, id []byte, update func(current []byte) (replacement []byte, changed bool, err error), isolateCallbackInput bool) (bool, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, false, errors.New("collections: document id cannot be empty")
	}
	if update == nil {
		return false, false, errors.New("collections: update callback is nil")
	}
	ownedID := tx.cloneDocBytesLocked(id)
	ownedKey := unsafeStringFromBytes(ownedID)
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadWithKeyLocked(st, ownedID, ownedKey)
	}
	var current []byte
	var priorDoc []byte
	var found bool
	var foundInWrites bool
	if w, ok := st.staged.getWriteBytes(ownedID); ok {
		if w.op == txnOpDelete {
			return false, false, nil
		}
		if len(w.document) == 0 {
			current = []byte{}
		} else if isolateCallbackInput {
			current = slices.Clone(w.document)
		} else {
			current = w.document
		}
		found = true
		foundInWrites = true
	}
	if !found {
		raw, ok, err := tx.readFromViewLocked(st, ownedID, tx.ensureHotScratchLocked().readBuf[:0])
		if err != nil {
			return false, false, err
		}
		if !ok {
			return false, false, nil
		}
		found = true
		priorDoc = tx.cloneDocBytesLocked(raw)
		if len(raw) == 0 {
			current = []byte{}
		} else if isolateCallbackInput {
			// Keep public Update callback input off recyclable hotScratch.
			current = slices.Clone(raw)
		} else {
			current = raw
		}
	}
	replacement, changed, err := update(current)
	if err != nil {
		return true, false, err
	}
	if !changed {
		return true, false, nil
	}
	if foundInWrites {
		if err := tx.captureSnapshotBaselineWithKeyCapLocked(st, ownedID, ownedKey, tx.stagedWriteHintLocked(st.name, 8)); err != nil {
			return true, false, err
		}
	} else {
		if err := tx.captureSnapshotBaselineWithDocLocked(st, ownedKey, true, priorDoc); err != nil {
			return true, false, err
		}
	}
	if err := tx.stageWriteWithKeyLocked(st, ownedKey, txnStagedWrite{
		op:            txnOpPut,
		changeOp:      txnChangeOpUpdate,
		docID:         ownedID,
		document:      tx.cloneDocBytesLocked(replacement),
		priorDocument: priorDoc,
	}); err != nil {
		return true, false, err
	}
	return true, true, nil
}

// StageReadCommittedRebase reads the current document for (collectionName, id)
// in tx's RYOW/snapshot view; if absent, it returns (false, false, nil) without
// staging a write. If present, it evaluates rebase(current) immediately to
// validate constraints/overflow at statement time and produce the optimistic
// replacement bytes for RYOW visibility inside tx, and registers rebase for
// commit-time conflict resolution if another transaction commits to id first.
func (tx *Transaction) StageReadCommittedRebase(
	collectionName string,
	id []byte,
	rebase TxnReadCommittedRebaseFunc,
) (matched bool, changed bool, err error) {
	return tx.stageReadCommittedRebase(collectionName, id, rebase, false)
}

// StageReadCommittedRebaseReadOnly behaves identically to
// StageReadCommittedRebase, except it relies on the stricter caller contract
// that rebase MUST NOT mutate liveDoc and MUST return either a newly allocated
// owned newDoc (not mutated or aliased by the caller afterwards) or nil when
// unchanged. This avoids redundant document byte cloning on the hot path.
func (tx *Transaction) StageReadCommittedRebaseReadOnly(
	collectionName string,
	id []byte,
	rebase TxnReadCommittedRebaseFunc,
) (matched bool, changed bool, err error) {
	return tx.stageReadCommittedRebase(collectionName, id, rebase, true)
}

func (tx *Transaction) stageReadCommittedRebase(
	collectionName string,
	id []byte,
	rebase TxnReadCommittedRebaseFunc,
	readOnlyCallback bool,
) (matched bool, changed bool, err error) {
	if tx == nil {
		return false, false, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, false, errors.New("collections: document id cannot be empty")
	}
	if rebase == nil {
		return false, false, errors.New("collections: update callback is nil")
	}
	if tx.opts.Isolation != IsolationReadCommitted {
		return false, false, ErrTxnRebaseUnsupported
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	var (
		priorDoc    []byte
		cbInput     []byte
		prevWrite   txnStagedWrite
		hasPrev     bool
		prevRebase  TxnReadCommittedRebaseFunc
		chainRebase bool
	)
	lookupKey := unsafeStringFromBytes(id)
	ordinary := st.stagedCreated || st.stagedDropped || st.schemaAltered
	if prevWrite, hasPrev = st.staged.getWriteBytes(id); hasPrev {
		if prevWrite.op == txnOpDelete {
			return false, false, nil
		}
		priorDoc = prevWrite.document
		if priorDoc == nil {
			priorDoc = []byte{}
		}
		if readOnlyCallback {
			cbInput = priorDoc
		} else {
			cbInput = tx.cloneDocBytesLocked(priorDoc)
		}
		if !ordinary {
			if prevWrite.rebaseBatch != nil {
				prevBatch := prevWrite.rebaseBatch
				prevIdx := int(prevWrite.rebaseBatchIdx)
				prevRebase = func(live []byte) ([]byte, bool, error) {
					prevBatch.needsCleanup = true
					if prevBatch.onRebaseResolved != nil {
						prevBatch.needsRelease = true
					}
					return prevBatch.commitFn(prevIdx, live)
				}
				chainRebase = true
			} else {
				prevRebase, chainRebase = st.rebases[lookupKey]
				if !chainRebase {
					ordinary = true
				}
			}
		}
	}
	if !hasPrev {
		var found bool
		priorDoc, found, err = tx.readFromViewLocked(st, id, nil)
		if err != nil || !found {
			return false, false, err
		}
		if readOnlyCallback {
			cbInput = priorDoc
		} else {
			cbInput = tx.cloneDocBytesLocked(priorDoc)
		}
	}
	newDoc, chg, cbErr := rebase(cbInput)
	if cbErr != nil {
		return true, false, cbErr
	}
	stageNewDoc := func() []byte {
		if !readOnlyCallback {
			return tx.cloneDocBytesLocked(newDoc)
		}
		if len(newDoc) == 0 {
			return []byte{}
		}
		if byteSlicesAlias(newDoc, priorDoc) || (hasPrev && byteSlicesAlias(newDoc, prevWrite.rebaseInput)) {
			return tx.cloneDocBytesLocked(newDoc)
		}
		return newDoc
	}
	var ownedID []byte
	if hasPrev && len(prevWrite.docID) > 0 {
		ownedID = prevWrite.docID
	} else {
		ownedID = tx.cloneDocBytesLocked(id)
	}
	docKey := unsafeStringFromBytes(ownedID)
	if ordinary {
		if !chg {
			return true, false, nil
		}
		if hasPrev {
			if err := tx.captureSnapshotBaselineLocked(st, ownedID); err != nil {
				return true, false, err
			}
		} else {
			if err := tx.captureSnapshotBaselineWithDocLocked(st, docKey, true, priorDoc); err != nil {
				return true, false, err
			}
		}
		if err := tx.stageWriteLocked(st, txnStagedWrite{
			op: txnOpPut, changeOp: txnChangeOpUpdate, docID: ownedID,
			document: stageNewDoc(), priorDocument: priorDoc,
		}); err != nil {
			return true, false, err
		}
		return true, true, nil
	}
	if !hasPrev {
		if err := tx.captureSnapshotBaselineWithDocLocked(st, docKey, true, priorDoc); err != nil {
			return true, false, err
		}
	}
	w := txnStagedWrite{
		op:               txnOpPut,
		changeOp:         txnChangeOpUpdate,
		docID:            ownedID,
		priorDocument:    priorDoc,
		rebaseInput:      priorDoc,
		readOnlyCallback: readOnlyCallback,
	}
	if chg {
		w.document = stageNewDoc()
	} else {
		w.document = priorDoc
	}
	nextRebase := rebase
	if chainRebase {
		w.readOnlyCallback = prevWrite.readOnlyCallback && readOnlyCallback
		if prevWrite.rebaseInput != nil {
			w.rebaseInput = prevWrite.rebaseInput
		}
		w.noopRebase = bytes.Equal(w.document, w.rebaseInput)
		if len(prevWrite.priorDocument) > 0 {
			w.priorDocument = prevWrite.priorDocument
		}
		nextRebase = func(live []byte) ([]byte, bool, error) {
			mid, chg1, err1 := prevRebase(live)
			if err1 != nil {
				return nil, false, err1
			}
			base := live
			if chg1 {
				base = mid
			}
			final, chg2, err2 := rebase(base)
			if err2 != nil {
				return nil, false, err2
			}
			if !chg1 && !chg2 {
				return nil, false, nil
			}
			if !chg2 {
				final = base
			}
			return final, !bytes.Equal(final, live), nil
		}
	} else {
		w.noopRebase = !chg
	}
	st.ensureStagedTable(tx.stagedWriteHintLocked(st.name, 8))
	st.ensureRebasesMap(tx.stagedWriteHintLocked(st.name, 8))
	if hasPrev && prevWrite.rebaseBatch != nil {
		st.indexedRebaseCount--
	}
	if _, _, err := st.staged.setWriteBytes(ownedID, w); err != nil {
		return true, false, err
	}
	st.rebases[docKey] = nextRebase
	if st.staged.len() > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	if len(st.rebases) > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedRebases
	}
	st.hasWrites = true
	tx.deleteLockedReadCacheLocked(st, docKey)
	tx.rebaseSetSeq++
	if c := getTxnRebaseCounters(tx.manager); c != nil {
		c.staged.Add(1)
	}
	return true, chg, nil
}

// StageReadCommittedRebaseBatchReadOnly validates and stages read-committed
// rebase operations for multiple document IDs in collectionName under a single
// transaction lock acquisition, matching sequential StageReadCommittedRebaseReadOnly
// semantics. Callers MUST guarantee that rebase and every callback returned by
// buildCommitRebase never mutate their input document bytes and return either a
// newly allocated owned document slice or nil when unchanged.
func (tx *Transaction) StageReadCommittedRebaseBatchReadOnly(
	collectionName string,
	ids [][]byte,
	rebase func(idx int, current []byte) ([]byte, bool, error),
	buildCommitRebase func(idx int) TxnReadCommittedRebaseFunc,
) (matched int, err error) {
	if tx == nil {
		return 0, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return 0, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return 0, ErrTxnReadOnly
	}
	if rebase == nil {
		return 0, errors.New("collections: update callback is nil")
	}
	if buildCommitRebase == nil {
		return 0, errors.New("collections: commit rebase callback builder is nil")
	}
	if tx.opts.Isolation != IsolationReadCommitted {
		return 0, ErrTxnRebaseUnsupported
	}
	if len(ids) == 0 {
		return 0, nil
	}
	remainingIDBytes := 0
	for _, id := range ids {
		if len(id) == 0 {
			return 0, errors.New("collections: document id cannot be empty")
		}
		if len(id) <= txnInsertBatchDocSlabMaxDocSize {
			remainingIDBytes += len(id)
		}
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return 0, err
	}
	trackReads := tx.shouldTrackReadsLocked()
	colOrdinary := st.stagedCreated || st.stagedDropped || st.schemaAltered

	var (
		readScratch  []byte
		idChunk      []byte
		idOff        int
		inputChunk   []byte
		inputOff     int
		mapsEnsured  bool
		stagedRebase uint64
	)
	defer func() {
		if st.staged.len() > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedStaged
		}
		if len(st.rebases) > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedRebases
		}
		if stagedRebase > 0 {
			tx.rebaseSetSeq++
			if c := getTxnRebaseCounters(tx.manager); c != nil {
				c.staged.Add(stagedRebase)
			}
		}
	}()

	allocOwnedID := func(id []byte) []byte {
		if len(id) <= txnInsertBatchDocSlabMaxDocSize {
			if len(idChunk)-idOff < len(id) {
				chunkSize := remainingIDBytes + len(id)
				if chunkSize > txnInsertBatchDocChunkBytes {
					chunkSize = txnInsertBatchDocChunkBytes
				}
				if chunkSize < len(id) {
					chunkSize = len(id)
				}
				idChunk = make([]byte, chunkSize)
				idOff = 0
			}
			end := idOff + len(id)
			copy(idChunk[idOff:end], id)
			owned := idChunk[idOff:end:end]
			idOff = end
			return owned
		}
		return append([]byte(nil), id...)
	}

	copyIntoInputSlab := func(src []byte, remainingRows int) []byte {
		if len(src) == 0 {
			return []byte{}
		}
		if len(src) <= txnInsertBatchDocSlabMaxDocSize {
			if len(inputChunk)-inputOff < len(src) {
				chunkSize := txnInsertBatchDocChunkBytes
				if remainingRows > 0 && remainingRows <= txnInsertBatchDocChunkBytes/len(src) {
					est := len(src) * remainingRows
					if est < chunkSize {
						chunkSize = est
					}
				}
				if chunkSize < len(src) {
					chunkSize = len(src)
				}
				inputChunk = make([]byte, chunkSize)
				inputOff = 0
			}
			end := inputOff + len(src)
			copy(inputChunk[inputOff:end], src)
			owned := inputChunk[inputOff:end:end]
			inputOff = end
			return owned
		}
		return tx.cloneDocBytesLocked(src)
	}

	for i, id := range ids {
		if len(id) <= txnInsertBatchDocSlabMaxDocSize {
			remainingIDBytes -= len(id)
		}
		if trackReads {
			tx.recordReadLocked(st, id)
		}
		var (
			current     []byte
			prevWrite   txnStagedWrite
			hasPrev     bool
			prevRebase  TxnReadCommittedRebaseFunc
			chainRebase bool
		)
		lookupKey := unsafeStringFromBytes(id)
		ordinary := colOrdinary
		if prevWrite, hasPrev = st.staged.getWriteBytes(id); hasPrev {
			if prevWrite.op == txnOpDelete {
				continue
			}
			current = prevWrite.document
			if current == nil {
				current = []byte{}
			}
			if !ordinary {
				if prevWrite.rebaseBatch != nil {
					prevBatch := prevWrite.rebaseBatch
					prevIdx := int(prevWrite.rebaseBatchIdx)
					prevRebase = func(live []byte) ([]byte, bool, error) {
						prevBatch.needsCleanup = prevBatch.onCommitCleanup != nil
						prevBatch.needsRelease = prevBatch.onRebaseResolved != nil
						return prevBatch.commitFn(prevIdx, live)
					}
					chainRebase = true
				} else {
					prevRebase, chainRebase = st.rebases[lookupKey]
					if !chainRebase {
						ordinary = true
					}
				}
			}
		}
		if !hasPrev {
			doc, found, readErr := tx.readFromViewLocked(st, id, readScratch[:0])
			if readErr != nil {
				return matched, readErr
			}
			if cap(doc) <= txnInsertBatchDocChunkBytes {
				readScratch = doc[:0]
			}
			if !found {
				continue
			}
			current = doc
		}
		newDoc, chg, cbErr := rebase(i, current)
		if cbErr != nil {
			return matched + 1, cbErr
		}
		matched++

		stageNewDoc := func() []byte {
			if len(newDoc) == 0 {
				return []byte{}
			}
			if byteSlicesAlias(newDoc, current) || (hasPrev && byteSlicesAlias(newDoc, prevWrite.rebaseInput)) {
				return tx.cloneDocBytesLocked(newDoc)
			}
			return newDoc
		}

		if ordinary {
			if !chg {
				continue
			}
			if !mapsEnsured {
				hint := tx.stagedWriteHintLocked(st.name, len(ids)-i)
				st.ensureStagedTable(hint)
				mapsEnsured = true
			}
			var ownedID []byte
			if hasPrev && len(prevWrite.docID) > 0 {
				ownedID = prevWrite.docID
			} else {
				ownedID = allocOwnedID(id)
			}
			docKey := unsafeStringFromBytes(ownedID)
			var priorDoc []byte
			if hasPrev {
				priorDoc = current
				if err := tx.captureSnapshotBaselineWithKeyCapLocked(st, ownedID, docKey, tx.stagedWriteHintLocked(st.name, len(ids)-i)); err != nil {
					return matched, err
				}
			} else {
				priorDoc = copyIntoInputSlab(current, len(ids)-i)
				if err := tx.captureSnapshotBaselineWithDocLocked(st, docKey, true, priorDoc); err != nil {
					return matched, err
				}
			}
			if err := tx.stageWriteWithKeyLocked(st, docKey, txnStagedWrite{
				op:            txnOpPut,
				changeOp:      txnChangeOpUpdate,
				docID:         ownedID,
				document:      stageNewDoc(),
				priorDocument: priorDoc,
			}); err != nil {
				return matched, err
			}
			continue
		}

		commitRebase := buildCommitRebase(i)
		if commitRebase == nil {
			return matched, errors.New("collections: update callback is nil")
		}
		if !mapsEnsured {
			hint := tx.stagedWriteHintLocked(st.name, len(ids)-i)
			st.ensureStagedTable(hint)
			st.ensureRebasesMap(hint)
			mapsEnsured = true
		}
		var ownedID []byte
		if hasPrev && len(prevWrite.docID) > 0 {
			ownedID = prevWrite.docID
		} else {
			ownedID = allocOwnedID(id)
		}
		docKey := unsafeStringFromBytes(ownedID)

		var priorDoc []byte
		if hasPrev {
			priorDoc = current
		} else {
			priorDoc = copyIntoInputSlab(current, len(ids)-i)
			if err := tx.captureSnapshotBaselineWithDocLocked(st, docKey, true, priorDoc); err != nil {
				return matched, err
			}
		}

		w := txnStagedWrite{
			op:               txnOpPut,
			changeOp:         txnChangeOpUpdate,
			docID:            ownedID,
			priorDocument:    priorDoc,
			rebaseInput:      priorDoc,
			readOnlyCallback: true,
		}
		if chg {
			w.document = stageNewDoc()
		} else {
			w.document = priorDoc
		}
		nextRebase := commitRebase
		if chainRebase {
			w.readOnlyCallback = prevWrite.readOnlyCallback
			if prevWrite.rebaseInput != nil {
				w.rebaseInput = prevWrite.rebaseInput
			}
			w.noopRebase = bytes.Equal(w.document, w.rebaseInput)
			if len(prevWrite.priorDocument) > 0 {
				w.priorDocument = prevWrite.priorDocument
			}
			prevFn := prevRebase
			curFn := commitRebase
			nextRebase = func(live []byte) ([]byte, bool, error) {
				mid, chg1, err1 := prevFn(live)
				if err1 != nil {
					return nil, false, err1
				}
				base := live
				if chg1 {
					base = mid
				}
				final, chg2, err2 := curFn(base)
				if err2 != nil {
					return nil, false, err2
				}
				if !chg1 && !chg2 {
					return nil, false, nil
				}
				if !chg2 {
					final = base
				}
				return final, !bytes.Equal(final, live), nil
			}
		} else {
			w.noopRebase = !chg
		}
		if hasPrev && prevWrite.rebaseBatch != nil {
			st.indexedRebaseCount--
		}
		if _, _, err := st.staged.setWriteBytes(ownedID, w); err != nil {
			return matched, err
		}
		st.rebases[docKey] = nextRebase
		st.hasWrites = true
		tx.deleteLockedReadCacheLocked(st, docKey)
		stagedRebase++
	}
	return matched, nil
}

// StageReadCommittedRebaseBatchIndexed validates and stages read-committed
// rebase operations for multiple document IDs in collectionName without
// allocating per-row closures. applyFn runs during staging and commitFn runs
// at commit time (only when a concurrent modification changed the row).
//
// If onCommitCleanup is non-nil, it is invoked once at the end of every
// commit-time rebase resolution attempt (both success and retryable conflict),
// as well as when a savepoint rollback evicts the batch, when staged DDL clears
// the collection's writes, or when the transaction aborts/closes. If zero
// rebase rows are staged or an error occurs before batch registration,
// onCommitCleanup is invoked before returning. Callers MUST guarantee that
// applyFn, commitFn, and onCommitCleanup never re-enter tx.
func (tx *Transaction) StageReadCommittedRebaseBatchIndexed(
	collectionName string,
	ids [][]byte,
	applyFn, commitFn TxnReadCommittedRebaseBatchFunc,
	onCommitCleanup func(),
) (matched int, err error) {
	return tx.stageReadCommittedRebaseBatchIndexed(collectionName, ids, nil, applyFn, commitFn, nil, onCommitCleanup)
}

// StageReadCommittedRebaseBatchIndexedWithAttemptRelease behaves like
// StageReadCommittedRebaseBatchIndexed and additionally invokes
// onRebaseResolved (when non-nil and at least one commitFn ran in the attempt)
// right after all commit-attempt rebase callbacks finish and before write
// replay and admission. Callers MUST guarantee that onRebaseResolved only
// releases read-side resources (keeping returned document bytes valid through
// write replay) and never re-enters tx or acquires manager/commit locks.
func (tx *Transaction) StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
	collectionName string,
	ids [][]byte,
	applyFn, commitFn TxnReadCommittedRebaseBatchFunc,
	onRebaseResolved, onCommitCleanup func(),
) (matched int, err error) {
	return tx.stageReadCommittedRebaseBatchIndexed(collectionName, ids, nil, applyFn, commitFn, onRebaseResolved, onCommitCleanup)
}

// StageReadCommittedRebaseBatchIndexedWithPreloadedDocs behaves like
// StageReadCommittedRebaseBatchIndexedWithAttemptRelease and additionally
// accepts optional preloaded view documents aligned with ids. For each row
// without a prior staged write, a non-empty preloadedDocs[i] is used directly
// as the current view document when len(preloadedDocs) == len(ids),
// st.view != nil, no staged DDL/schema alteration is active, and no FOR UPDATE
// locked-read cache exists for the collection; otherwise the row falls back to
// reading from the transaction view.
//
// Matching the RecordLockedReadDoc contract, callers MUST only supply bytes
// read from tx's current pinned view for (collectionName, ids[i]) (for example
// via VisitSortedBatch in the same transaction with no intervening write or DDL
// on that key). Callers that cannot guarantee provenance must pass nil or use
// StageReadCommittedRebaseBatchIndexedWithAttemptRelease. Input slices in
// preloadedDocs are never retained past return.
func (tx *Transaction) StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
	collectionName string,
	ids, preloadedDocs [][]byte,
	applyFn, commitFn TxnReadCommittedRebaseBatchFunc,
	onRebaseResolved, onCommitCleanup func(),
) (matched int, err error) {
	return tx.stageReadCommittedRebaseBatchIndexed(collectionName, ids, preloadedDocs, applyFn, commitFn, onRebaseResolved, onCommitCleanup)
}

// SetLastReadCommittedRebaseBatchConcurrentCommitFn attaches a stateless,
// goroutine-safe fast-path commit callback to the most recently registered
// indexed rebase batch on collectionName. When set, wave Step A may invoke it
// concurrently across distinct keys of the same transaction.
func (tx *Transaction) SetLastReadCommittedRebaseBatchConcurrentCommitFn(collectionName string, fn TxnConcurrentRebaseBatchFunc) {
	if tx == nil || fn == nil {
		return
	}
	tx.mu.Lock()
	if !tx.closed {
		if st := tx.lookupColLocked(collectionName); st != nil && st.lastRebaseBatch != nil {
			st.lastRebaseBatch.concurrentCommitFn = fn
		}
	}
	tx.mu.Unlock()
}

// SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn attaches a stateless,
// caller-buffer-reusing fast-path commit callback to the most recently
// registered indexed rebase batch on collectionName.
func (tx *Transaction) SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn(collectionName string, fn TxnConcurrentRebaseBatchIntoFunc) {
	if tx == nil || fn == nil {
		return
	}
	tx.mu.Lock()
	if !tx.closed {
		if st := tx.lookupColLocked(collectionName); st != nil && st.lastRebaseBatch != nil {
			st.lastRebaseBatch.concurrentCommitIntoFn = fn
		}
	}
	tx.mu.Unlock()
}

func (tx *Transaction) stageReadCommittedRebaseBatchIndexed(
	collectionName string,
	ids, preloadedDocs [][]byte,
	applyFn, commitFn TxnReadCommittedRebaseBatchFunc,
	onRebaseResolved, onCommitCleanup func(),
) (matched int, err error) {
	handleRegistered := false
	if onCommitCleanup != nil {
		defer func() {
			if !handleRegistered {
				onCommitCleanup()
			}
		}()
	}
	if tx == nil {
		return 0, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return 0, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return 0, ErrTxnReadOnly
	}
	if applyFn == nil {
		return 0, errors.New("collections: update callback is nil")
	}
	if commitFn == nil {
		return 0, errors.New("collections: commit rebase callback is nil")
	}
	if tx.opts.Isolation != IsolationReadCommitted {
		return 0, ErrTxnRebaseUnsupported
	}
	if len(ids) == 0 {
		return 0, nil
	}
	for _, id := range ids {
		if len(id) == 0 {
			return 0, errors.New("collections: document id cannot be empty")
		}
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return 0, err
	}
	trackReads := tx.shouldTrackReadsLocked()
	colOrdinary := st.stagedCreated || st.stagedDropped || st.schemaAltered
	allowPreloaded := len(preloadedDocs) == len(ids) && !colOrdinary && len(st.lockedReadCache) == 0 && st.view != nil

	var (
		readScratch  []byte
		mapsEnsured  bool
		stagedRebase uint64
		batchHandle  *txnRebaseBatchHandle
	)
	defer func() {
		if st.staged.len() > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedStaged
		}
		if len(st.rebases) > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedRebases
		}
		if stagedRebase > 0 {
			st.lastRebaseBatch = batchHandle
			if batchHandle != nil && (onCommitCleanup != nil || onRebaseResolved != nil) {
				st.rebaseBatches = append(st.rebaseBatches, batchHandle)
				handleRegistered = true
			}
			tx.rebaseSetSeq++
			if c := getTxnRebaseCounters(tx.manager); c != nil {
				c.staged.Add(stagedRebase)
			}
		} else {
			st.lastRebaseBatch = nil
		}
	}()

	allocOwnedID := func(id []byte) []byte {
		if len(id) <= txnInsertBatchDocSlabMaxDocSize {
			owned := tx.allocBatchDocBytesLocked(len(id))
			copy(owned, id)
			return owned
		}
		return append([]byte(nil), id...)
	}

	copyIntoInputSlab := func(src []byte) []byte {
		if len(src) == 0 {
			return []byte{}
		}
		if len(src) <= txnInsertBatchDocSlabMaxDocSize {
			owned := tx.allocBatchDocBytesLocked(len(src))
			copy(owned, src)
			return owned
		}
		return tx.cloneDocBytesLocked(src)
	}

	for i, id := range ids {
		if trackReads {
			tx.recordReadLocked(st, id)
		}
		var (
			current     []byte
			prevWrite   txnStagedWrite
			hasPrev     bool
			prevRebase  TxnReadCommittedRebaseFunc
			chainRebase bool
		)
		lookupKey := unsafeStringFromBytes(id)
		ordinary := colOrdinary
		if prevWrite, hasPrev = st.staged.getWriteBytes(id); hasPrev {
			if prevWrite.op == txnOpDelete {
				continue
			}
			current = prevWrite.document
			if current == nil {
				current = []byte{}
			}
			if !ordinary {
				if prevWrite.rebaseBatch != nil {
					prevBatch := prevWrite.rebaseBatch
					prevIdx := int(prevWrite.rebaseBatchIdx)
					prevRebase = func(live []byte) ([]byte, bool, error) {
						prevBatch.needsCleanup = prevBatch.onCommitCleanup != nil
						prevBatch.needsRelease = prevBatch.onRebaseResolved != nil
						return prevBatch.commitFn(prevIdx, live)
					}
					chainRebase = true
				} else {
					prevRebase, chainRebase = st.rebases[lookupKey]
					if !chainRebase {
						ordinary = true
					}
				}
			}
		}
		if !hasPrev {
			if allowPreloaded && len(preloadedDocs[i]) > 0 {
				current = preloadedDocs[i]
			} else {
				doc, found, readErr := tx.readFromViewLocked(st, id, readScratch[:0])
				if readErr != nil {
					return matched, readErr
				}
				if cap(doc) <= txnInsertBatchDocChunkBytes {
					readScratch = doc[:0]
				}
				if !found {
					continue
				}
				current = doc
			}
		}
		newDoc, chg, cbErr := applyFn(i, current)
		if cbErr != nil {
			return matched + 1, cbErr
		}
		matched++

		stageNewDoc := func() []byte {
			if len(newDoc) == 0 {
				return []byte{}
			}
			if byteSlicesAlias(newDoc, current) || (hasPrev && byteSlicesAlias(newDoc, prevWrite.rebaseInput)) {
				return tx.cloneDocBytesLocked(newDoc)
			}
			return newDoc
		}

		if ordinary {
			if !chg {
				continue
			}
			if !mapsEnsured {
				hint := tx.stagedWriteHintLocked(st.name, len(ids)-i)
				st.ensureStagedTable(hint)
				mapsEnsured = true
			}
			var ownedID []byte
			if hasPrev && len(prevWrite.docID) > 0 {
				ownedID = prevWrite.docID
			} else {
				ownedID = allocOwnedID(id)
			}
			docKey := unsafeStringFromBytes(ownedID)
			var priorDoc []byte
			if hasPrev {
				priorDoc = current
				if err := tx.captureSnapshotBaselineWithKeyCapLocked(st, ownedID, docKey, tx.stagedWriteHintLocked(st.name, len(ids)-i)); err != nil {
					return matched, err
				}
			} else {
				priorDoc = copyIntoInputSlab(current)
				if err := tx.captureSnapshotBaselineWithDocLocked(st, docKey, true, priorDoc); err != nil {
					return matched, err
				}
			}
			if err := tx.stageWriteWithKeyLocked(st, docKey, txnStagedWrite{
				op:            txnOpPut,
				changeOp:      txnChangeOpUpdate,
				docID:         ownedID,
				document:      stageNewDoc(),
				priorDocument: priorDoc,
			}); err != nil {
				return matched, err
			}
			continue
		}

		if batchHandle == nil {
			batchHandle = &txnRebaseBatchHandle{
				commitFn:         commitFn,
				onRebaseResolved: onRebaseResolved,
				onCommitCleanup:  onCommitCleanup,
				needsCleanup:     onCommitCleanup != nil,
			}
		}
		if !mapsEnsured {
			hint := tx.stagedWriteHintLocked(st.name, len(ids)-i)
			st.ensureStagedTable(hint)
			mapsEnsured = true
		}
		var ownedID []byte
		if hasPrev && len(prevWrite.docID) > 0 {
			ownedID = prevWrite.docID
		} else {
			ownedID = allocOwnedID(id)
		}
		docKey := unsafeStringFromBytes(ownedID)

		var priorDoc []byte
		if hasPrev {
			priorDoc = current
		} else {
			priorDoc = copyIntoInputSlab(current)
			if err := tx.captureSnapshotBaselineWithDocLocked(st, docKey, true, priorDoc); err != nil {
				return matched, err
			}
		}

		w := txnStagedWrite{
			op:               txnOpPut,
			changeOp:         txnChangeOpUpdate,
			docID:            ownedID,
			priorDocument:    priorDoc,
			rebaseInput:      priorDoc,
			readOnlyCallback: true,
		}
		if chg {
			w.document = stageNewDoc()
		} else {
			w.document = priorDoc
		}
		if chainRebase {
			w.readOnlyCallback = prevWrite.readOnlyCallback
			if prevWrite.rebaseInput != nil {
				w.rebaseInput = prevWrite.rebaseInput
			}
			w.noopRebase = bytes.Equal(w.document, w.rebaseInput)
			if len(prevWrite.priorDocument) > 0 {
				w.priorDocument = prevWrite.priorDocument
			}
			prevFn := prevRebase
			curHandle := batchHandle
			curIdx := i
			nextRebase := func(live []byte) ([]byte, bool, error) {
				mid, chg1, err1 := prevFn(live)
				if err1 != nil {
					return nil, false, err1
				}
				base := live
				if chg1 {
					base = mid
				}
				curHandle.needsCleanup = curHandle.onCommitCleanup != nil
				curHandle.needsRelease = curHandle.onRebaseResolved != nil
				final, chg2, err2 := curHandle.commitFn(curIdx, base)
				if err2 != nil {
					return nil, false, err2
				}
				if !chg1 && !chg2 {
					return nil, false, nil
				}
				if !chg2 {
					final = base
				}
				return final, !bytes.Equal(final, live), nil
			}
			st.ensureRebasesMap(tx.stagedWriteHintLocked(st.name, len(ids)-i))
			if hasPrev && prevWrite.rebaseBatch != nil {
				st.indexedRebaseCount--
			}
			if _, _, err := st.staged.setWriteBytes(ownedID, w); err != nil {
				return matched, err
			}
			st.rebases[docKey] = nextRebase
		} else {
			w.noopRebase = !chg
			w.rebaseBatch = batchHandle
			w.rebaseBatchIdx = int32(i)
			if _, _, err := st.staged.setWriteBytes(ownedID, w); err != nil {
				return matched, err
			}
			st.indexedRebaseCount++
		}
		st.hasWrites = true
		tx.deleteLockedReadCacheLocked(st, docKey)
		stagedRebase++
	}
	return matched, nil
}

// Delete stages a tombstone for document id in collectionName. Returns
// (false, nil) if the document does not exist in the transaction view.
func (tx *Transaction) Delete(collectionName string, id []byte) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	exists, err := tx.keyExistsLocked(st, id)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return false, err
	}
	if err := tx.stageWriteLocked(st, txnStagedWrite{
		op:    txnOpDelete,
		docID: tx.cloneDocBytesLocked(id),
	}); err != nil {
		return false, err
	}
	return true, nil
}

// LockKey acquires a row-level lock on (collectionName, id) for the duration of
// the transaction (released on Commit or Abort) and registers the key in the
// transaction's read set so concurrent modifications are detected.
//
// If noWait is true and another active transaction holds a conflicting lock,
// LockKey returns (false, ErrLockNotAvailable).
// If skipLocked is true and another active transaction holds a conflicting lock,
// LockKey returns (false, nil) so the caller can skip the row.
// Otherwise, LockKey waits until the conflicting holder commits or aborts (or
// ctx is canceled), then verifies the key was not modified since tx began.
func (tx *Transaction) LockKey(ctx context.Context, collectionName string, id []byte, mode RowLockMode, noWait bool, skipLocked bool) (bool, error) {
	if tx == nil {
		return false, ErrTxnClosed
	}
	if mode == RowLockModeNone {
		return true, nil
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		key         txnKeyID
		keyInterned bool
		waitTbl     *txnRowLockTable
	)

	for {
		if err := ctx.Err(); err != nil {
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			tx.mu.Lock()
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			return false, err
		}
		tx.mu.Lock()
		if tx.closed {
			tx.mu.Unlock()
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			return false, ErrTxnClosed
		}
		if tx.opts.ReadOnly {
			tx.mu.Unlock()
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			return false, ErrTxnReadOnly
		}
		if !keyInterned {
			key = txnKeyID{collection: collectionName, docID: tx.internRowLockKeyLocked(id)}
			keyInterned = true
		}
		st, err := tx.ensureCollectionLocked(collectionName)
		if err != nil {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			return false, err
		}
		tbl := tx.getRowLockTable()
		nonBlocking := noWait || skipLocked
		unlocked, fenceErr := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, key, nonBlocking)
		if fenceErr != nil {
			tx.mu.Unlock()
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			return false, fenceErr
		}
		if unlocked {
			if tx.opts.ReadOnly {
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				return false, ErrTxnReadOnly
			}
			st, err = tx.ensureCollectionLocked(collectionName)
			if err != nil {
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				return false, err
			}
		}
		if nonBlocking && !tx.nonRebaseFenceDrainedLocked() {
			if prevMode, hadLock := tx.rowLocks[key]; (!hadLock || prevMode == RowLockModeRebaseCommit) && tbl.hasFastRebaseKeyConflict(key) {
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				if noWait {
					return false, ErrLockNotAvailable
				}
				return false, nil
			}
		}
		var (
			acquired bool
			waitCh   <-chan struct{}
			deadlock bool
			closed   bool
		)
		if nonBlocking {
			acquired, waitCh, _, closed = tbl.tryAcquireCoreWithWait(key, tx, mode, false, false)
		} else {
			acquired, waitCh, deadlock, closed = tbl.tryAcquireCoreWithWait(key, tx, mode, true, true)
		}
		if closed {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			return false, backenddb.ErrClosed
		}
		if deadlock {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			return false, ErrTxnConflict
		}
		if acquired {
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			waitTbl = nil
			conflict, waitCh := tx.checkKeyVersionConflictOrWaitFast(collectionName, key.docID, st)
			if waitCh != nil {
				if prev, existed := tx.rowLocks[key]; !existed {
					tx.releaseOneRowLockLocked(tbl, key)
				} else {
					tbl.restoreMode(tx, key, prev)
				}
				if noWait || skipLocked {
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					if noWait {
						return false, ErrLockNotAvailable
					}
					return false, nil
				}
				tx.mu.Unlock()
				if err := NotifyBeforeLockWait(ctx); err != nil {
					tx.mu.Lock()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, err
				}
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					tx.mu.Lock()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, ctx.Err()
				}
			}
			if conflict {
				if prev, existed := tx.rowLocks[key]; !existed {
					tx.releaseOneRowLockLocked(tbl, key)
				} else {
					tbl.restoreMode(tx, key, prev)
				}
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				return false, ErrTxnConflict
			}
			tx.ensureRowLocksMapLocked(4)
			if prev, ok := tx.rowLocks[key]; !ok || (mode.isExclusive() && !prev.isExclusive()) {
				if !ok {
					tx.incRowLockCountLocked(collectionName)
				}
				tx.setRowLockLocked(key, mode)
			}
			tx.hasRowLocks = true
			tx.recordReadWithKeyLocked(st, id, key.docID)
			tx.mu.Unlock()
			return true, nil
		}
		if waitCh != nil {
			tx.rowLockKeyRetained = true
		}
		if noWait || skipLocked {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if noWait {
				return false, ErrLockNotAvailable
			}
			return false, nil
		}
		tx.mu.Unlock()

		waitTbl = tbl
		if err := NotifyBeforeLockWait(ctx); err != nil {
			waitTbl.clearWait(tx)
			tx.mu.Lock()
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			return false, err
		}
		select {
		case <-waitCh:
			// Preserve FIFO queue position across wakeup so releasing/incoming
			// goroutines cannot barge ahead before tx re-enters tryAcquireCoreWithWait.
		case <-ctx.Done():
			waitTbl.clearWait(tx)
			tx.mu.Lock()
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			return false, ctx.Err()
		}
	}
}

// LockKeyForReadCommittedRefresh acquires a row lock like LockKey. Under
// IsolationReadCommitted, when a write conflict is detected on the key (either
// after waiting for a conflicting holder or via a non-blocking race between
// read and tryAcquire) and the row has no staged write in tx, it refreshes the
// transaction snapshot in place while preserving held locks and baselines for
// all other rows, updates only this key's conflict baseline, and returns the
// refreshed document bytes and existence flag.
//
// If the refreshed row no longer exists, any newly acquired lock is released
// (or restored to its prior mode) and (false, nil, false, true, nil) is
// returned. Under REPEATABLE READ / SERIALIZABLE, behavior matches LockKey.
func (tx *Transaction) LockKeyForReadCommittedRefresh(
	ctx context.Context,
	collectionName string,
	id []byte,
	mode RowLockMode,
	noWait bool,
	skipLocked bool,
) (acquired bool, refreshedDoc []byte, refreshedExists bool, refreshed bool, err error) {
	if tx == nil {
		return false, nil, false, false, ErrTxnClosed
	}
	if mode == RowLockModeNone {
		return true, nil, false, false, nil
	}
	if len(id) == 0 {
		return false, nil, false, false, errors.New("collections: document id cannot be empty")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		key         txnKeyID
		keyInterned bool
		waitTbl     *txnRowLockTable
	)

	for {
		if err := ctx.Err(); err != nil {
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			tx.mu.Lock()
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			return false, nil, false, false, err
		}
		tx.mu.Lock()
		if tx.closed {
			tx.mu.Unlock()
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			return false, nil, false, false, ErrTxnClosed
		}
		if tx.opts.ReadOnly {
			tx.mu.Unlock()
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			return false, nil, false, false, ErrTxnReadOnly
		}
		if !keyInterned {
			key = txnKeyID{collection: collectionName, docID: tx.internRowLockKeyLocked(id)}
			keyInterned = true
		}
		st, err := tx.ensureCollectionLocked(collectionName)
		if err != nil {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if waitTbl != nil {
				waitTbl.clearWait(tx)
			}
			return false, nil, false, false, err
		}
		tbl := tx.getRowLockTable()
		nonBlocking := noWait || skipLocked
		unlocked, fenceErr := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, key, nonBlocking)
		if fenceErr != nil {
			tx.mu.Unlock()
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			return false, nil, false, false, fenceErr
		}
		if unlocked {
			if tx.opts.ReadOnly {
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				return false, nil, false, false, ErrTxnReadOnly
			}
			st, err = tx.ensureCollectionLocked(collectionName)
			if err != nil {
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				return false, nil, false, false, err
			}
		}
		if nonBlocking && !tx.nonRebaseFenceDrainedLocked() {
			if prevMode, hadLock := tx.rowLocks[key]; (!hadLock || prevMode == RowLockModeRebaseCommit) && tbl.hasFastRebaseKeyConflict(key) {
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				if noWait {
					return false, nil, false, false, ErrLockNotAvailable
				}
				return false, nil, false, false, nil
			}
		}
		var (
			got      bool
			waitCh   <-chan struct{}
			deadlock bool
			closed   bool
		)
		if nonBlocking {
			got, waitCh, _, closed = tbl.tryAcquireCoreWithWait(key, tx, mode, false, false)
		} else {
			got, waitCh, deadlock, closed = tbl.tryAcquireCoreWithWait(key, tx, mode, true, true)
		}
		if closed {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			return false, nil, false, false, backenddb.ErrClosed
		}
		if deadlock {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			return false, nil, false, false, ErrTxnConflict
		}
		if got {
			if waitTbl != nil && waitTbl != tbl {
				waitTbl.clearWait(tx)
			}
			waitTbl = nil
			conflict, waitCh := tx.checkKeyVersionConflictOrWaitFast(collectionName, key.docID, st)
			if waitCh != nil {
				if prev, existed := tx.rowLocks[key]; !existed {
					tx.releaseOneRowLockLocked(tbl, key)
				} else {
					tbl.restoreMode(tx, key, prev)
				}
				if noWait || skipLocked {
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					if noWait {
						return false, nil, false, false, ErrLockNotAvailable
					}
					return false, nil, false, false, nil
				}
				tx.mu.Unlock()
				if err := NotifyBeforeLockWait(ctx); err != nil {
					tx.mu.Lock()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, false, err
				}
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					tx.mu.Lock()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, false, ctx.Err()
				}
			}
			if conflict {
				hasStagedWrite := st.staged.hasWriteString(key.docID)
				if tx.opts.Isolation != IsolationReadCommitted || hasStagedWrite || st.stagedCreated || st.stagedDropped {
					if prev, existed := tx.rowLocks[key]; !existed {
						tx.releaseOneRowLockLocked(tbl, key)
					} else {
						tbl.restoreMode(tx, key, prev)
					}
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, false, ErrTxnConflict
				}
				// Under READ COMMITTED with no staged write on this key, keep
				// holding the row lock while advancing the snapshot (lock order:
				// tx.mu -> m.txnCommitMu, with m.FlushAll before txnCommitMu on
				// legacy m.db != nil). Other rows' locks and baselines remain
				// intact in refreshSnapshotLocked.
				if err := tx.refreshSnapshotLocked(); err != nil {
					if prev, existed := tx.rowLocks[key]; !existed {
						tx.releaseOneRowLockLocked(tbl, key)
					} else {
						tbl.restoreMode(tx, key, prev)
					}
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, false, err
				}
				doc, found, readErr := tx.readFromViewUncachedLocked(st, id, nil)
				if readErr != nil {
					if prev, existed := tx.rowLocks[key]; !existed {
						tx.releaseOneRowLockLocked(tbl, key)
					} else {
						tbl.restoreMode(tx, key, prev)
					}
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, false, readErr
				}
				// Do not spend a large ReserveStagedWrites hint on a row
				// lock acquisition that may never write.
				st.ensureStagedTable(4)
				var cachedDoc []byte
				if found {
					cachedDoc = tx.cloneDocBytesLocked(doc)
				}
				if err := st.staged.putBaselineString(key.docID, txnSnapBaseline{
					existed: found,
					baseSeq: tx.startSeq,
					doc:     cachedDoc,
				}); err != nil {
					if prev, existed := tx.rowLocks[key]; !existed {
						tx.releaseOneRowLockLocked(tbl, key)
					} else {
						tbl.restoreMode(tx, key, prev)
					}
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, false, err
				}
				if !found {
					tx.deleteLockedReadCacheLocked(st, key.docID)
					// Row was deleted before we acquired the lock; release any
					// newly acquired lock (preserving any prior lock held by tx).
					if prev, existed := tx.rowLocks[key]; !existed {
						tx.releaseOneRowLockLocked(tbl, key)
					} else {
						tbl.restoreMode(tx, key, prev)
					}
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return false, nil, false, true, nil
				}
				tx.ensureRowLocksMapLocked(4)
				if prev, ok := tx.rowLocks[key]; !ok || (mode.isExclusive() && !prev.isExclusive()) {
					if !ok {
						tx.incRowLockCountLocked(collectionName)
					}
					tx.setRowLockLocked(key, mode)
				}
				tx.hasRowLocks = true
				tx.recordReadWithKeyLocked(st, id, key.docID)
				if tx.rowLocks[key] == RowLockModeUpdate && !st.stagedCreated && !st.stagedDropped && !st.schemaAltered {
					tx.setLockedReadCacheLocked(st, key.docID, doc)
				}
				ownedDoc := cloneTxnDocumentBytes(doc)
				tx.mu.Unlock()
				return true, ownedDoc, true, true, nil
			}
			tx.ensureRowLocksMapLocked(4)
			if prev, ok := tx.rowLocks[key]; !ok || (mode.isExclusive() && !prev.isExclusive()) {
				if !ok {
					tx.incRowLockCountLocked(collectionName)
				}
				tx.setRowLockLocked(key, mode)
			}
			tx.hasRowLocks = true
			tx.recordReadWithKeyLocked(st, id, key.docID)
			tx.mu.Unlock()
			return true, nil, false, false, nil
		}
		if waitCh != nil {
			tx.rowLockKeyRetained = true
		}
		if noWait || skipLocked {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			if noWait {
				return false, nil, false, false, ErrLockNotAvailable
			}
			return false, nil, false, false, nil
		}
		tx.mu.Unlock()

		waitTbl = tbl
		if err := NotifyBeforeLockWait(ctx); err != nil {
			waitTbl.clearWait(tx)
			tx.mu.Lock()
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			return false, nil, false, false, err
		}
		select {
		case <-waitCh:
			// Preserve FIFO queue position across wakeup.
		case <-ctx.Done():
			waitTbl.clearWait(tx)
			tx.mu.Lock()
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			tx.mu.Unlock()
			return false, nil, false, false, ctx.Err()
		}
	}
}

// RecordLockedReadDoc caches a deep copy of rawDoc for (collectionName, id)
// inside the transaction's locked-row cache when tx currently holds
// RowLockModeUpdate on the key, has no staged write on the key, and has no
// staged schema/collection overlay. Callers must only invoke this after
// LockKeyForReadCommittedRefresh succeeds for the validated document bytes.
func (tx *Transaction) RecordLockedReadDoc(collectionName string, id []byte, rawDoc []byte) {
	if tx == nil || len(id) == 0 || rawDoc == nil {
		return
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed || tx.rowLocks == nil {
		return
	}
	st := tx.lookupColLocked(collectionName)
	if st == nil || st.stagedCreated || st.stagedDropped || st.schemaAltered {
		return
	}
	lookupKey := unsafeStringFromBytes(id)
	if tx.rowLocks[txnKeyID{collection: collectionName, docID: lookupKey}] != RowLockModeUpdate {
		return
	}
	if st.staged.hasWriteBytes(id) {
		return
	}
	tx.setLockedReadCacheBytesLocked(st, id, lookupKey, rawDoc)
}

// RowLockInfo reports whether tx currently holds a row lock on (collectionName, id)
// and its mode.
func (tx *Transaction) RowLockInfo(collectionName string, id []byte) (RowLockMode, bool) {
	if tx == nil || len(id) == 0 {
		return RowLockModeNone, false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.rowLocks == nil {
		return RowLockModeNone, false
	}
	mode, ok := tx.rowLocks[txnKeyID{collection: collectionName, docID: unsafeStringFromBytes(id)}]
	return mode, ok
}

// HasAnyExclusiveRowLock reports whether tx holds an exclusive row lock
// (RowLockModeUpdate or RowLockModeNoKeyUpdate) on any non-empty id in
// collectionName under a single tx.mu acquisition.
func (tx *Transaction) HasAnyExclusiveRowLock(collectionName string, ids [][]byte) bool {
	if tx == nil || len(ids) == 0 {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if len(tx.rowLocks) == 0 {
		return false
	}
	for _, id := range ids {
		if len(id) == 0 {
			continue
		}
		if mode, ok := tx.rowLocks[txnKeyID{collection: collectionName, docID: unsafeStringFromBytes(id)}]; ok && (mode == RowLockModeUpdate || mode == RowLockModeNoKeyUpdate) {
			return true
		}
	}
	return false
}

// RowLockBatchEntry records the prior lock state and acquisition outcome for a
// single key processed by LockKeysForReadCommittedRefreshBatch, and can be
// passed to RestoreRowLockBatch to restore or release locks in a batch.
type RowLockBatchEntry struct {
	ID       []byte
	PrevMode RowLockMode
	HadLock  bool
	Acquired bool
}

// LockKeysForReadCommittedRefreshBatch acquires row locks for sortedUniqueIDs
// under a single tx.mu acquisition across contiguous uncontended keys, matching
// LockKeyForReadCommittedRefresh semantics (including READ COMMITTED snapshot
// refresh, deleted-during-wait handling, deadlock detection, noWait, and
// skipLocked). On any non-nil error, locks newly acquired or upgraded earlier
// in this batch are rolled back before returning.
func (tx *Transaction) LockKeysForReadCommittedRefreshBatch(
	ctx context.Context,
	collectionName string,
	sortedUniqueIDs [][]byte,
	mode RowLockMode,
	noWait bool,
	skipLocked bool,
	dst []RowLockBatchEntry,
) (entries []RowLockBatchEntry, anyRefreshed bool, err error) {
	if tx == nil {
		return dst[:0], false, ErrTxnClosed
	}
	if len(sortedUniqueIDs) == 0 {
		return dst[:0], false, nil
	}
	if mode == RowLockModeNone {
		entries = dst[:0]
		if cap(entries) < len(sortedUniqueIDs) {
			entries = make([]RowLockBatchEntry, 0, len(sortedUniqueIDs))
		}
		tx.mu.Lock()
		if !tx.closed && len(tx.rowLocks) > 0 {
			for _, id := range sortedUniqueIDs {
				var (
					prevMode RowLockMode
					hadLock  bool
				)
				if len(id) > 0 {
					prevMode, hadLock = tx.rowLocks[txnKeyID{collection: collectionName, docID: unsafeStringFromBytes(id)}]
				}
				entries = append(entries, RowLockBatchEntry{
					ID:       id,
					PrevMode: prevMode,
					HadLock:  hadLock,
					Acquired: true,
				})
			}
		} else {
			for _, id := range sortedUniqueIDs {
				entries = append(entries, RowLockBatchEntry{
					ID:       id,
					Acquired: true,
				})
			}
		}
		tx.mu.Unlock()
		return entries, false, nil
	}
	for _, id := range sortedUniqueIDs {
		if len(id) == 0 {
			return dst[:0], false, errors.New("collections: document id cannot be empty")
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return dst[:0], false, err
	}

	entries = dst[:0]
	if cap(entries) < len(sortedUniqueIDs) {
		entries = make([]RowLockBatchEntry, 0, len(sortedUniqueIDs))
	}

	var readScratch []byte
	cloneBaselineDoc := func(src []byte) []byte {
		if len(src) == 0 {
			return []byte{}
		}
		if len(src) <= txnInsertBatchDocSlabMaxDocSize {
			owned := tx.allocBatchDocBytesLocked(len(src))
			copy(owned, src)
			return owned
		}
		return cloneTxnDocumentBytes(src)
	}

	checkDeadlock := !noWait && !skipLocked
	needWaitCh := !noWait && !skipLocked
	hasCtxDone := ctx.Done() != nil

	tx.mu.Lock()
	locked := true
	rollbackLocked := func() {
		if !tx.closed && len(entries) > 0 {
			tx.restoreRowLockBatchLocked(collectionName, entries, true)
		}
	}
	if tx.closed {
		tx.mu.Unlock()
		return dst[:0], false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		tx.mu.Unlock()
		return dst[:0], false, ErrTxnReadOnly
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		tx.mu.Unlock()
		return dst[:0], false, err
	}
	nonBlocking := noWait || skipLocked
	tbl := tx.getRowLockTable()
	if _, fenceErr := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, txnKeyID{}, true); fenceErr != nil {
		tx.mu.Unlock()
		return dst[:0], false, fenceErr
	}

	for i, id := range sortedUniqueIDs {
		docKey := tx.internRowLockKeyLocked(id)
		key := txnKeyID{collection: collectionName, docID: docKey}
		remaining := len(sortedUniqueIDs) - i
		var waitTbl *txnRowLockTable

		for {
			if hasCtxDone {
				if cerr := ctx.Err(); cerr != nil {
					if waitTbl != nil {
						waitTbl.clearWait(tx)
					}
					if !locked {
						tx.mu.Lock()
						locked = true
					}
					rollbackLocked()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return dst[:0], anyRefreshed, cerr
				}
			}
			if !locked {
				tx.mu.Lock()
				locked = true
				if tx.closed {
					tx.mu.Unlock()
					if waitTbl != nil {
						waitTbl.clearWait(tx)
					}
					return dst[:0], anyRefreshed, ErrTxnClosed
				}
				if tx.opts.ReadOnly {
					if waitTbl != nil {
						waitTbl.clearWait(tx)
					}
					rollbackLocked()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return dst[:0], anyRefreshed, ErrTxnReadOnly
				}
				st, err = tx.ensureCollectionLocked(collectionName)
				if err != nil {
					if waitTbl != nil {
						waitTbl.clearWait(tx)
					}
					rollbackLocked()
					tx.maybeReleaseNonRebaseRowLockFenceLocked()
					tx.mu.Unlock()
					return dst[:0], anyRefreshed, err
				}
				tbl = tx.getRowLockTable()
			}

			prevMode, hadLock := tx.rowLocks[key]
			if !tx.nonRebaseFenceDrainedLocked() {
				if nonBlocking {
					if (!hadLock || prevMode == RowLockModeRebaseCommit) && tbl.hasFastRebaseKeyConflict(key) {
						if noWait {
							rollbackLocked()
							tx.maybeReleaseNonRebaseRowLockFenceLocked()
							tx.mu.Unlock()
							return dst[:0], anyRefreshed, ErrLockNotAvailable
						}
						entries = append(entries, RowLockBatchEntry{
							ID:       id,
							PrevMode: prevMode,
							HadLock:  hadLock,
							Acquired: false,
						})
						break
					}
				} else if !hadLock || prevMode == RowLockModeRebaseCommit {
					unlocked, fenceErr := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, key, false)
					if fenceErr != nil {
						if waitTbl != nil && waitTbl != tbl {
							waitTbl.clearWait(tx)
						}
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, fenceErr
					}
					if unlocked {
						if tx.opts.ReadOnly {
							if waitTbl != nil && waitTbl != tbl {
								waitTbl.clearWait(tx)
							}
							rollbackLocked()
							tx.maybeReleaseNonRebaseRowLockFenceLocked()
							tx.mu.Unlock()
							return dst[:0], anyRefreshed, ErrTxnReadOnly
						}
						st, err = tx.ensureCollectionLocked(collectionName)
						if err != nil {
							if waitTbl != nil && waitTbl != tbl {
								waitTbl.clearWait(tx)
							}
							rollbackLocked()
							tx.maybeReleaseNonRebaseRowLockFenceLocked()
							tx.mu.Unlock()
							return dst[:0], anyRefreshed, err
						}
						prevMode, hadLock = tx.rowLocks[key]
					}
				}
			}
			got, waitCh, deadlock, closed := tbl.tryAcquireCoreWithWait(key, tx, mode, checkDeadlock, needWaitCh)
			if closed {
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				rollbackLocked()
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				return dst[:0], anyRefreshed, backenddb.ErrClosed
			}
			if deadlock {
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				rollbackLocked()
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				return dst[:0], anyRefreshed, ErrTxnConflict
			}
			if got {
				if waitTbl != nil && waitTbl != tbl {
					waitTbl.clearWait(tx)
				}
				waitTbl = nil
				conflict, conflictWaitCh := tx.checkKeyVersionConflictOrWaitFast(collectionName, docKey, st)
				if conflictWaitCh != nil {
					if !hadLock {
						tx.releaseOneRowLockLocked(tbl, key)
					} else {
						tbl.restoreMode(tx, key, prevMode)
					}
					if noWait {
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, ErrLockNotAvailable
					}
					if skipLocked {
						entries = append(entries, RowLockBatchEntry{
							ID:       id,
							PrevMode: prevMode,
							HadLock:  hadLock,
							Acquired: false,
						})
						break
					}
					tx.mu.Unlock()
					locked = false
					if err := NotifyBeforeLockWait(ctx); err != nil {
						tx.mu.Lock()
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, err
					}
					select {
					case <-conflictWaitCh:
						continue
					case <-ctx.Done():
						tx.mu.Lock()
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, ctx.Err()
					}
				}
				if conflict {
					hasStagedWrite := st.staged.hasWriteString(docKey)
					if tx.opts.Isolation != IsolationReadCommitted || hasStagedWrite || st.stagedCreated || st.stagedDropped {
						if !hadLock {
							tx.releaseOneRowLockLocked(tbl, key)
						} else {
							tbl.restoreMode(tx, key, prevMode)
						}
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, ErrTxnConflict
					}
					if rErr := tx.refreshSnapshotLocked(); rErr != nil {
						if !hadLock {
							tx.releaseOneRowLockLocked(tbl, key)
						} else {
							tbl.restoreMode(tx, key, prevMode)
						}
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, rErr
					}
					anyRefreshed = true
					doc, found, readErr := tx.readFromViewUncachedLocked(st, id, readScratch)
					if readErr != nil {
						if !hadLock {
							tx.releaseOneRowLockLocked(tbl, key)
						} else {
							tbl.restoreMode(tx, key, prevMode)
						}
						rollbackLocked()
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return dst[:0], anyRefreshed, readErr
					}
					if cap(doc) > cap(readScratch) {
						readScratch = doc
					}
					st.ensureStagedTable(remaining)
					var cachedDoc []byte
					if found {
						cachedDoc = cloneBaselineDoc(doc)
					}
					if err := st.staged.putBaselineString(docKey, txnSnapBaseline{
						existed: found,
						baseSeq: tx.startSeq,
						doc:     cachedDoc,
					}); err != nil {
						if !hadLock {
							tx.releaseOneRowLockLocked(tbl, key)
						} else {
							tbl.restoreMode(tx, key, prevMode)
						}
						tx.maybeReleaseNonRebaseRowLockFenceLocked()
						tx.mu.Unlock()
						return entries, anyRefreshed, err
					}
					if !found {
						tx.deleteLockedReadCacheLocked(st, docKey)
						if !hadLock {
							tx.releaseOneRowLockLocked(tbl, key)
						} else {
							tbl.restoreMode(tx, key, prevMode)
						}
						entries = append(entries, RowLockBatchEntry{
							ID:       id,
							PrevMode: prevMode,
							HadLock:  hadLock,
							Acquired: false,
						})
						break
					}
					tx.ensureRowLocksMapLocked(remaining)
					if !hadLock || (mode.isExclusive() && !prevMode.isExclusive()) {
						if !hadLock {
							tx.incRowLockCountLocked(collectionName)
						}
						tx.setRowLockLocked(key, mode)
					}
					tx.hasRowLocks = true
					st.ensureReadsMap(remaining)
					st.recordTrackedRead(docKey)
					if tx.rowLocks[key] == RowLockModeUpdate && !st.stagedCreated && !st.stagedDropped && !st.schemaAltered {
						tx.setLockedReadCacheLocked(st, docKey, doc)
					}
					entries = append(entries, RowLockBatchEntry{
						ID:       id,
						PrevMode: prevMode,
						HadLock:  hadLock,
						Acquired: true,
					})
					break
				}
				tx.ensureRowLocksMapLocked(remaining)
				if !hadLock || (mode.isExclusive() && !prevMode.isExclusive()) {
					if !hadLock {
						tx.incRowLockCountLocked(collectionName)
					}
					tx.setRowLockLocked(key, mode)
				}
				tx.hasRowLocks = true
				st.ensureReadsMap(remaining)
				if _, seenRead := st.reads[docKey]; !seenRead {
					st.recordTrackedRead(docKey)
					if !st.stagedCreated && !st.stagedDropped {
						st.ensureStagedTable(remaining)
						if !st.staged.hasBaselineBytes(id) {
							doc, found, readErr := tx.readFromViewLocked(st, id, readScratch)
							if readErr == nil {
								if cap(doc) > cap(readScratch) {
									readScratch = doc
								}
								var ownedDoc []byte
								if found {
									ownedDoc = cloneBaselineDoc(doc)
								}
								if _, err := st.staged.captureBaselineBytes(id, txnSnapBaseline{
									existed: found,
									baseSeq: tx.startSeq,
									doc:     ownedDoc,
								}); err != nil {
									if !hadLock {
										tx.releaseOneRowLockLocked(tbl, key)
										delete(tx.rowLocks, key)
										tx.decRowLockCountLocked(collectionName)
									} else {
										tbl.restoreMode(tx, key, prevMode)
										tx.setRowLockLocked(key, prevMode)
									}
									tx.hasRowLocks = len(tx.rowLocks) > 0
									tx.maybeReleaseNonRebaseRowLockFenceLocked()
									tx.mu.Unlock()
									return entries, anyRefreshed, err
								}
							}
						}
					}
				}
				entries = append(entries, RowLockBatchEntry{
					ID:       id,
					PrevMode: prevMode,
					HadLock:  hadLock,
					Acquired: true,
				})
				break
			}

			if noWait {
				rollbackLocked()
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				return dst[:0], anyRefreshed, ErrLockNotAvailable
			}
			if skipLocked {
				entries = append(entries, RowLockBatchEntry{
					ID:       id,
					PrevMode: prevMode,
					HadLock:  hadLock,
					Acquired: false,
				})
				break
			}
			if waitCh != nil {
				tx.rowLockKeyRetained = true
			}
			tx.mu.Unlock()
			locked = false
			waitTbl = tbl
			if err := NotifyBeforeLockWait(ctx); err != nil {
				waitTbl.clearWait(tx)
				tx.mu.Lock()
				rollbackLocked()
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				return dst[:0], anyRefreshed, err
			}
			select {
			case <-waitCh:
				// Preserve FIFO queue position across wakeup.
			case <-ctx.Done():
				waitTbl.clearWait(tx)
				tx.mu.Lock()
				rollbackLocked()
				tx.maybeReleaseNonRebaseRowLockFenceLocked()
				tx.mu.Unlock()
				return dst[:0], anyRefreshed, ctx.Err()
			}
		}
	}

	if locked {
		if st != nil {
			if len(st.reads) > txnCollectionStatePoolMaxMapLen {
				st.oversizedMaps |= txnStateOversizedReads
			}
			if st.staged.len() > txnCollectionStatePoolMaxMapLen {
				st.oversizedMaps |= txnStateOversizedStaged
			}
		}
		tx.maybeReleaseNonRebaseRowLockFenceLocked()
		tx.mu.Unlock()
	}
	return entries, anyRefreshed, nil
}

// RestoreRowLockBatch restores each acquired entry (e.Acquired == true) in
// entries to its prior lock state (PrevMode if HadLock is true, or releases
// the lock if HadLock is false) under a single tx.mu acquisition. Entries with
// Acquired == false (such as skipLocked rows or rows deleted during a READ
// COMMITTED refresh) are skipped so their refreshed baselines and existing
// locks remain untouched.
func (tx *Transaction) RestoreRowLockBatch(collectionName string, entries []RowLockBatchEntry) {
	if tx == nil || tx.manager == nil || len(entries) == 0 {
		return
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return
	}
	tx.restoreRowLockBatchLocked(collectionName, entries, true)
}

func (tx *Transaction) restoreRowLockBatchLocked(collectionName string, entries []RowLockBatchEntry, onlyAcquired bool) {
	if tx.manager == nil || len(entries) == 0 {
		return
	}
	tbl := tx.getRowLockTable()
	st := tx.lookupColLocked(collectionName)
	if st != nil {
		if len(st.reads) > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedReads
		}
		if st.staged.len() > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedStaged
		}
	}
	trackReads := tx.shouldTrackReadsLocked()
	needRecomputeSeq := false
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		if len(e.ID) == 0 {
			continue
		}
		if onlyAcquired && !e.Acquired {
			continue
		}
		lookupDocID := unsafeStringFromBytes(e.ID)
		lookupKey := txnKeyID{collection: collectionName, docID: lookupDocID}
		if !e.HadLock {
			_, wasLocked := tx.rowLocks[lookupKey]
			tx.releaseOneRowLockLocked(tbl, lookupKey)
			delete(tx.rowLocks, lookupKey)
			if st != nil {
				tx.deleteLockedReadCacheLocked(st, lookupDocID)
			}
			if wasLocked && tx.decRowLockCountLocked(collectionName) {
				tx.forceFullRefresh = true
			}
			if wasLocked && !trackReads && st != nil {
				if !st.staged.hasWriteBytes(e.ID) {
					if b, ok := st.staged.getBaselineBytes(e.ID); ok && b.baseSeq < tx.startSeq {
						tx.forceFullRefresh = true
						needRecomputeSeq = true
					}
					delete(st.reads, lookupDocID)
					st.staged.deleteBaselineBytes(e.ID)
				}
			}
			continue
		}
		tbl.restoreMode(tx, lookupKey, e.PrevMode)
		tx.ensureRowLocksMapLocked(4)
		if curMode, alreadyLocked := tx.rowLocks[lookupKey]; alreadyLocked {
			if curMode != e.PrevMode {
				tx.setRowLockLocked(txnKeyID{collection: collectionName, docID: string(e.ID)}, e.PrevMode)
			}
		} else {
			ownedKey := txnKeyID{collection: collectionName, docID: string(e.ID)}
			tx.incRowLockCountLocked(collectionName)
			tx.setRowLockLocked(ownedKey, e.PrevMode)
		}
		if e.PrevMode != RowLockModeUpdate && st != nil {
			tx.deleteLockedReadCacheLocked(st, lookupDocID)
		}
	}
	tx.hasRowLocks = len(tx.rowLocks) > 0
	tx.maybeReleaseNonRebaseRowLockFenceLocked()
	if needRecomputeSeq {
		tx.recomputeActiveTxnSeqLocked()
	}
}

// RestoreRowLock restores a row lock on (collectionName, id) to prevMode if
// existed is true, or releases it if existed is false.
func (tx *Transaction) RestoreRowLock(collectionName string, id []byte, prevMode RowLockMode, existed bool) {
	if tx == nil || len(id) == 0 || tx.manager == nil {
		return
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	key := txnKeyID{collection: collectionName, docID: string(id)}
	tbl := tx.getRowLockTable()
	if !existed {
		_, wasLocked := tx.rowLocks[key]
		tx.releaseOneRowLockLocked(tbl, key)
		delete(tx.rowLocks, key)
		tx.hasRowLocks = len(tx.rowLocks) > 0
		tx.maybeReleaseNonRebaseRowLockFenceLocked()
		if st := tx.lookupColLocked(collectionName); st != nil {
			tx.deleteLockedReadCacheLocked(st, key.docID)
		}
		if wasLocked && tx.decRowLockCountLocked(collectionName) {
			tx.forceFullRefresh = true
		}
		if !tx.shouldTrackReadsLocked() {
			if st := tx.lookupColLocked(collectionName); st != nil {
				if !st.staged.hasWriteString(key.docID) {
					if len(st.reads) > txnCollectionStatePoolMaxMapLen {
						st.oversizedMaps |= txnStateOversizedReads
					}
					if st.staged.len() > txnCollectionStatePoolMaxMapLen {
						st.oversizedMaps |= txnStateOversizedStaged
					}
					deletedOldBaseline := false
					if b, ok := st.staged.getBaselineString(key.docID); ok && b.baseSeq < tx.startSeq {
						deletedOldBaseline = true
					}
					delete(st.reads, key.docID)
					st.staged.deleteBaselineString(key.docID)
					if deletedOldBaseline {
						tx.forceFullRefresh = true
						tx.recomputeActiveTxnSeqLocked()
					}
				}
			}
		}
		return
	}
	tbl.restoreMode(tx, key, prevMode)
	tx.ensureRowLocksMapLocked(4)
	if _, alreadyLocked := tx.rowLocks[key]; !alreadyLocked {
		tx.incRowLockCountLocked(collectionName)
	}
	tx.setRowLockLocked(key, prevMode)
	tx.hasRowLocks = true
	if prevMode != RowLockModeUpdate {
		if st := tx.lookupColLocked(collectionName); st != nil {
			tx.deleteLockedReadCacheLocked(st, key.docID)
		}
	}
}

func (tx *Transaction) shouldTrackReadsLocked() bool {
	return tx.opts.TrackReadSet || tx.opts.Isolation == IsolationSerializable
}

func (tx *Transaction) shouldValidateReadsLocked() bool {
	return tx.opts.TrackReadSet || tx.opts.Isolation == IsolationSerializable || tx.hasRowLocks
}

// HasRowLocks reports whether this transaction currently holds any row-level locks.
func (tx *Transaction) HasRowLocks() bool {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.hasRowLocks
}

func (tx *Transaction) shouldValidateReadOnlyCommitLocked() bool {
	return tx.opts.TrackReadSet || tx.hasRowLocks || (tx.publishedEarlyWrites && tx.opts.Isolation == IsolationSerializable)
}

// Abort releases all pinned read views and staged buffers with zero side
// effects. Abort is idempotent.
func (tx *Transaction) putForReplay(collectionName string, id, document []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if len(id) == 0 {
		return errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return err
	}
	if err := tx.stageWriteLocked(st, txnStagedWrite{
		op:       txnOpPut,
		docID:    tx.cloneDocBytesLocked(id),
		document: tx.cloneDocBytesLocked(document),
	}); err != nil {
		return err
	}
	return nil
}

func (tx *Transaction) closeWithoutELRWait() error {
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil
	}
	var closeErr error
	cleanups, closeErr = tx.closeLockedWithCleanups(false, cleanups)
	return closeErr
}

func (tx *Transaction) Abort() error {
	if tx == nil {
		return nil
	}
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	tx.mu.Lock()
	if tx.closed {
		tx.mu.Unlock()
		return nil
	}
	depTicket := tx.elrDepTicket
	m := tx.manager
	var closeErr error
	cleanups, closeErr = tx.closeLockedWithCleanups(false, cleanups)
	tx.mu.Unlock()
	runAndClearCleanups(&cleanups)
	// Wait outside tx.mu, m.txnCommitMu, and row-lock shards so a rejected
	// reader (e.g. insufficient_funds) that observed an ELR-released write
	// never returns before that write's WAL frame is durably synced.
	if depTicket != 0 && m != nil {
		if waitErr := m.awaitELRTicket(depTicket); waitErr != nil {
			return errors.Join(waitErr, closeErr)
		}
	}
	return closeErr
}

// Commit validates optimistic concurrency constraints and atomically applies
// all staged mutations across all touched collections. On ErrTxnConflict or any
// error, zero partial mutations are applied and the transaction is closed.
func (tx *Transaction) Commit(ctx context.Context) error {
	return tx.commitWithCommandWALIntent(ctx, nil)
}

// CommitWithCollectionSwaps atomically validates tx's snapshot-captured
// freshness expectations for every swap Target alongside key-level MVCC
// conflict checks for all remaining buffered DML writes in tx, and publishes
// both the catalog swaps and all remaining DML mutations inside a single
// storage-level commit and a single CommandWAL frame. On ErrTxnConflict or any
// pre-publication error, zero catalog swaps or DML mutations are published and
// tx is closed.
func (tx *Transaction) CommitWithCollectionSwaps(ctx context.Context, swaps []CollectionSwapSpec) (SwapCollectionsResult, error) {
	return tx.commitWithCollectionSwapsAndCommandWALIntent(ctx, swaps, nil)
}

// Validate performs a side-effect-free dry-run of the transaction's conflict
// checks and secondary unique-index validations against live database state
// without publishing any mutations, writing to the WAL, or closing tx.
func (tx *Transaction) Validate(ctx context.Context) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	hasAnyWrites := false
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			return true
		}
		if st.hasWrites && st.staged.writesLen() > 0 {
			hasAnyWrites = true
			return false
		}
		return true
	})
	if !hasAnyWrites {
		if tx.shouldValidateReadOnlyCommitLocked() && tx.hasAnyReadsLocked() {
			m := tx.manager
			m.txnCommitMu.Lock()
			defer m.txnCommitMu.Unlock()
			return tx.validateReadOnlyConflictsLocked()
		}
		return nil
	}

	m := tx.manager
	if m.isClosing() {
		return backenddb.ErrClosed
	}

	m.txnCommitMu.Lock()
	commitMuLocked := true
	defer func() {
		if commitMuLocked {
			commitMuLocked = false
			m.txnCommitMu.Unlock()
		}
	}()
	if m.isClosing() {
		return backenddb.ErrClosed
	}

	// LIFO defer order on both normal return and panic:
	// 1) drain pending cleanups under tx.mu -> 2) unlock m.txnCommitMu ->
	// 3) unlock tx.mu -> 4) invoke cleanups strictly outside both locks.
	defer func() {
		cleanups = tx.drainPendingRebaseBatchCleanupsLocked(cleanups)
	}()
	var err error
	if m.nativeJSON != nil {
		_, err = tx.commitNativeLocked(ctx, true, false, nil, nil, nil, nil, nil, false, false, nil, nil, nil)
	} else {
		_, err = tx.commitLegacyLocked(ctx, nil, true, nil)
	}
	return err
}

func cloneTxnRebasesMap(src map[string]TxnReadCommittedRebaseFunc) map[string]TxnReadCommittedRebaseFunc {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]TxnReadCommittedRebaseFunc, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneTxnRebaseBatches(src []*txnRebaseBatchHandle) []*txnRebaseBatchHandle {
	if len(src) == 0 {
		return nil
	}
	dst := make([]*txnRebaseBatchHandle, len(src))
	copy(dst, src)
	return dst
}

func (tx *Transaction) drainPendingRebaseBatchCleanupsLocked(dst []func()) []func() {
	if tx.collections != nil {
		for _, st := range tx.collections {
			dst = st.drainRebaseBatchCleanupsLocked(dst)
		}
		return dst
	}
	for i := uint8(0); i < tx.colInlineCount; i++ {
		if st := tx.colInline[i]; st != nil {
			dst = st.drainRebaseBatchCleanupsLocked(dst)
		}
	}
	return dst
}

func (tx *Transaction) runRebaseAttemptReleasesLocked() {
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		for _, h := range st.rebaseBatches {
			if h != nil && h.needsRelease {
				h.needsRelease = false
				if h.onRebaseResolved != nil {
					h.onRebaseResolved()
				}
			}
		}
		return true
	})
}

func (tx *Transaction) hasRebasesLocked() bool {
	found := false
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if !st.stagedCreated && !st.stagedDropped && !st.schemaAltered && st.hasAnyRebases() {
			found = true
			return false
		}
		return true
	})
	return found
}

func (tx *Transaction) addRebaseCommitStats(fastPath, rebased uint64) {
	if fastPath == 0 && rebased == 0 {
		return
	}
	if c := getTxnRebaseCounters(tx.manager); c != nil {
		if fastPath > 0 {
			c.fastPathUnchanged.Add(fastPath)
		}
		if rebased > 0 {
			c.rebasedAtCommit.Add(rebased)
		}
	}
}

func (tx *Transaction) addRebaseRejected() {
	if c := getTxnRebaseCounters(tx.manager); c != nil {
		c.rebaseRejected.Add(1)
	}
}

type txnRebaseOutcome struct {
	doc         []byte
	oldDoc      []byte
	changed     bool
	countedFast bool
}

func (tx *Transaction) resolveRebaseAtCommitLocked(st *txnCollectionState, docKey string, liveDoc []byte, liveFound bool, rebaseFn TxnReadCommittedRebaseFunc, keepOldDoc, validateOnly bool) (out txnRebaseOutcome, fastPath bool, err error) {
	w, _ := st.staged.getWriteString(docKey)
	return tx.resolveRebaseWriteAtCommitLocked(st, &w, liveDoc, liveFound, rebaseFn, keepOldDoc, validateOnly)
}

func (tx *Transaction) resolveRebaseWriteAtCommitLocked(st *txnCollectionState, w *txnStagedWrite, liveDoc []byte, liveFound bool, rebaseFn TxnReadCommittedRebaseFunc, keepOldDoc, validateOnly bool) (out txnRebaseOutcome, fastPath bool, err error) {
	if !liveFound || liveDoc == nil {
		if !validateOnly {
			tx.addRebaseRejected()
		}
		return out, false, ErrTxnConflict
	}
	if w.rebaseInput != nil && bytes.Equal(w.rebaseInput, liveDoc) {
		out.doc = w.document
		out.changed = !w.noopRebase
		if keepOldDoc && (out.changed || !w.readOnlyCallback) {
			out.oldDoc = tx.cloneDocBytesLocked(liveDoc)
		}
		return out, true, nil
	}
	if w.readOnlyCallback {
		var (
			newDoc []byte
			chg    bool
			cbErr  error
		)
		if rebaseFn != nil {
			newDoc, chg, cbErr = rebaseFn(liveDoc)
		} else if w.rebaseBatch != nil {
			w.rebaseBatch.needsCleanup = w.rebaseBatch.onCommitCleanup != nil
			w.rebaseBatch.needsRelease = w.rebaseBatch.onRebaseResolved != nil
			newDoc, chg, cbErr = w.rebaseBatch.commitFn(int(w.rebaseBatchIdx), liveDoc)
		} else {
			cbErr = errors.New("collections: update callback is nil")
		}
		if cbErr != nil {
			if !validateOnly {
				tx.addRebaseRejected()
			}
			return out, false, cbErr
		}
		out.changed = chg
		if chg {
			if len(newDoc) == 0 {
				out.doc = []byte{}
			} else if byteSlicesAlias(newDoc, liveDoc) {
				out.doc = tx.cloneDocBytesLocked(newDoc)
			} else {
				out.doc = newDoc
			}
		}
		if keepOldDoc {
			out.oldDoc = tx.cloneDocBytesLocked(liveDoc)
		}
		return out, false, nil
	}
	newDoc, chg, cbErr := rebaseFn(tx.cloneDocBytesLocked(liveDoc))
	if cbErr != nil {
		if !validateOnly {
			tx.addRebaseRejected()
		}
		return out, false, cbErr
	}
	out.changed = chg
	if chg {
		out.doc = tx.cloneDocBytesLocked(newDoc)
	}
	if keepOldDoc {
		out.oldDoc = tx.cloneDocBytesLocked(liveDoc)
	}
	return out, false, nil
}

func (tx *Transaction) checkKeyConflictOrRebaseWaitShardLocked(s *txnKeyVerShard, colName, docKey string, baseSeq uint64, isRebase, allowRebaseShare bool, rebaseWaitCh *<-chan struct{}) (wait bool, hasInFlightRebase bool, err error) {
	return tx.checkKeyConflictOrRebaseWaitShardLockedHash(s, 0, colName, docKey, baseSeq, isRebase, allowRebaseShare, rebaseWaitCh)
}

func (tx *Transaction) checkKeyConflictOrRebaseWaitShardLockedHash(s *txnKeyVerShard, hash uint64, colName, docKey string, baseSeq uint64, isRebase, allowRebaseShare bool, rebaseWaitCh *<-chan struct{}) (wait bool, hasInFlightRebase bool, err error) {
	return tx.checkKeyConflictOrRebaseWaitShardLockedHashHint(s, hash, colName, docKey, baseSeq, isRebase, allowRebaseShare, rebaseWaitCh, nil, nil)
}

func (tx *Transaction) checkKeyConflictOrRebaseWaitShardLockedHashHint(s *txnKeyVerShard, hash uint64, colName, docKey string, baseSeq uint64, isRebase, allowRebaseShare bool, rebaseWaitCh *<-chan struct{}, hint, gen *uint32) (wait bool, hasInFlightRebase bool, err error) {
	if hash == 0 {
		hash = txnRebaseInFlightHash(colName, docKey)
	}
	if !isRebase && tx.checkKeyVersionConflictShardLockedHashHint(s, hash, colName, docKey, baseSeq, hint, gen) {
		return false, false, ErrTxnConflict
	}
	if s.inFlight.len() > 0 {
		if slot := s.inFlight.getHash(hash, colName, docKey); slot != nil {
			if !isRebase || rebaseWaitCh == nil {
				return false, false, ErrTxnConflict
			}
			*rebaseWaitCh = slot.waitCh()
			return true, false, nil
		}
	}
	if s.inFlightRebase.len() > 0 {
		if entry := s.inFlightRebase.getHash(hash, colName, docKey); entry != nil && entry.refs > 0 {
			if !isRebase {
				return false, true, ErrTxnConflict
			}
			if !allowRebaseShare {
				if rebaseWaitCh == nil {
					return false, true, ErrTxnConflict
				}
				*rebaseWaitCh = entry.slot.waitCh()
				return true, true, nil
			}
			return false, true, nil
		}
	}
	return false, false, nil
}

func (tx *Transaction) canUseRebaseCommitLockLocked(colName string, st *txnCollectionState) bool {
	if tx == nil || tx.manager == nil || st == nil {
		return false
	}
	m := tx.manager
	if tx.opts.Isolation != IsolationReadCommitted || m.nativeJSON == nil || m.nativeJSON.db == nil {
		return false
	}
	if m.changeStreamEnabled() || st.stagedCreated || st.stagedDropped || st.schemaAltered {
		return false
	}
	if tx.hasSerializableScanLocked() || tx.hasStagedDDLLocked() {
		return false
	}
	meta, ok := m.CachedMeta(colName)
	if !ok || !isPrimaryOnlyRebaseMeta(meta) {
		return false
	}
	// Check transaction-wide wave eligibility across all write collections:
	// total write collections <= nativeMultiPrimaryFastMax, every write
	// collection is primary-only combinable, and any collection carrying
	// rebase keys must not co-stage inserts or deletes on that same collection
	// (so it emits a single UpdateBatchByID member).
	numWriteCols := 0
	eligible := true
	tx.forEachColLocked(func(name string, cst *txnCollectionState) bool {
		if !cst.hasWrites || cst.staged.writesLen() == 0 {
			return true
		}
		numWriteCols++
		if numWriteCols > nativeMultiPrimaryFastMax || cst.stagedCreated || cst.stagedDropped || cst.schemaAltered {
			eligible = false
			return false
		}
		cmeta, ok := m.CachedMeta(name)
		if !ok || !isPrimaryOnlyRebaseMeta(cmeta) {
			eligible = false
			return false
		}
		if cst.hasAnyRebases() {
			cst.staged.forEachWriteWithBaseline(func(docKey string, w txnStagedWrite, b txnSnapBaseline, hasBaseline bool) bool {
				if w.op != txnOpPut || !hasBaseline || !b.existed {
					eligible = false
					return false
				}
				return true
			})
			if !eligible {
				return false
			}
		}
		return true
	})
	return eligible && numWriteCols > 0
}

func (tx *Transaction) holdsNonRebaseFenceLocked() bool {
	return tx.cold != nil && tx.cold.holdsNonRebaseFence
}

func (tx *Transaction) nonRebaseFenceDrainedLocked() bool {
	return tx.cold != nil && tx.cold.nonRebaseFenceDrained
}

func (tx *Transaction) releaseFastRebaseCommitLockLocked() {
	if !tx.fastRebaseCommitLock {
		return
	}
	tbl := tx.rowLockTable
	stripe := tx.fastRebaseCommitStripe
	tx.fastRebaseCommitLock = false
	// Invalidate commit-side protection so reconcileAfterTxUnlock /
	// acquireRebaseLocksForCommitLocked reacquire protection for all current
	// rebase keys if a concurrent same-tx LockKey dropped this epoch mid-wait.
	tx.rebaseSetSeq++
	if tbl != nil {
		tbl.leaveFastRebaseCommit(stripe, tx)
	}
}

func (tx *Transaction) releaseNonRebaseRowLockFenceLocked() {
	cold := tx.cold
	if cold == nil || !cold.holdsNonRebaseFence {
		return
	}
	tbl := cold.nonRebaseFenceTable
	cold.holdsNonRebaseFence = false
	cold.nonRebaseFenceDrained = false
	cold.nonRebaseFenceTable = nil
	if tbl != nil {
		tbl.nonRebaseHolders.Add(-1)
	}
}

func (tx *Transaction) maybeReleaseNonRebaseRowLockFenceLocked() {
	cold := tx.cold
	if cold == nil || !cold.holdsNonRebaseFence {
		return
	}
	if !tx.hasRowLocks && len(tx.rowLocks) == 0 && cold.nonRebaseFenceWaiters == 0 {
		tx.releaseNonRebaseRowLockFenceLocked()
	}
}

// ensureNonRebaseRowLockFenceLocked registers tx as a non-rebase row-lock
// holder and, when !nonBlocking, waits only for already-admitted fast-epoch
// commits that conflict with key to leave. It returns unlocked=true whenever
// tx.mu was released during the drain so callers revalidate collection state
// and transaction flags. When nonBlocking is true (NOWAIT / SKIP LOCKED), it
// registers the fence without blocking and marks cold.nonRebaseFenceDrained = true
// only when no fast-epoch commits are currently active; callers must check
// tbl.hasFastRebaseKeyConflict(key) per key while !tx.nonRebaseFenceDrainedLocked().
// Must be called with tx.mu held and returns with tx.mu held.
func (tx *Transaction) ensureNonRebaseRowLockFenceLocked(ctx context.Context, tbl *txnRowLockTable, key txnKeyID, nonBlocking bool) (unlocked bool, err error) {
	if tbl == nil {
		return false, nil
	}
	if tx.fastRebaseCommitLock {
		tx.releaseFastRebaseCommitLockLocked()
	}
	cold := tx.ensureColdLocked()
	if cold.holdsNonRebaseFence && cold.nonRebaseFenceTable == tbl {
		if cold.nonRebaseFenceDrained {
			return false, nil
		}
		if tbl.closedFlag.Load() || (tx.manager != nil && tx.manager.isClosing()) {
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
			return false, backenddb.ErrClosed
		}
		if !tbl.anyFastRebaseCommitActive() {
			cold.nonRebaseFenceDrained = true
			return false, nil
		}
		if nonBlocking {
			return false, nil
		}
	} else {
		if cold.holdsNonRebaseFence && !tx.hasRowLocks && len(tx.rowLocks) == 0 && cold.nonRebaseFenceWaiters == 0 {
			tx.releaseNonRebaseRowLockFenceLocked()
		}
		cold.holdsNonRebaseFence = true
		cold.nonRebaseFenceDrained = false
		cold.nonRebaseFenceTable = tbl
		tbl.nonRebaseHolders.Add(1)
	}
	if tbl.closedFlag.Load() || (tx.manager != nil && tx.manager.isClosing()) {
		tx.maybeReleaseNonRebaseRowLockFenceLocked()
		return false, backenddb.ErrClosed
	}
	if !tbl.anyFastRebaseCommitActive() {
		cold.nonRebaseFenceDrained = true
		return false, nil
	}
	if nonBlocking {
		return false, nil
	}
	cold.nonRebaseFenceWaiters++
	releaseWaiterAndMaybeFence := func() {
		cold.nonRebaseFenceWaiters--
		tx.maybeReleaseNonRebaseRowLockFenceLocked()
	}
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	for {
		if tbl.closedFlag.Load() || (tx.manager != nil && tx.manager.isClosing()) {
			releaseWaiterAndMaybeFence()
			return unlocked, backenddb.ErrClosed
		}
		ch, active := tbl.prepareRebaseDrainWaitForKey(key)
		if !active {
			if tbl.closedFlag.Load() || (tx.manager != nil && tx.manager.isClosing()) {
				releaseWaiterAndMaybeFence()
				return unlocked, backenddb.ErrClosed
			}
			if cold.holdsNonRebaseFence && cold.nonRebaseFenceTable == tbl && !tbl.anyFastRebaseCommitActive() {
				cold.nonRebaseFenceDrained = true
			}
			cold.nonRebaseFenceWaiters--
			return unlocked, nil
		}
		closeCh := tx.ensureCloseChLocked()
		unlocked = true
		tx.mu.Unlock()
		if err := NotifyBeforeLockWait(ctx); err != nil {
			tbl.rebaseDrainWaiters.Add(-1)
			tx.mu.Lock()
			releaseWaiterAndMaybeFence()
			return unlocked, err
		}
		var (
			ctxErr  error
			aborted bool
		)
		select {
		case <-ch:
		case <-closeCh:
			aborted = true
		case <-done:
			ctxErr = ctx.Err()
		}
		tbl.rebaseDrainWaiters.Add(-1)
		tx.mu.Lock()
		if tx.closed || aborted {
			releaseWaiterAndMaybeFence()
			return unlocked, ErrTxnClosed
		}
		if tbl.closedFlag.Load() || (tx.manager != nil && tx.manager.isClosing()) {
			releaseWaiterAndMaybeFence()
			return unlocked, backenddb.ErrClosed
		}
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				releaseWaiterAndMaybeFence()
				return unlocked, cerr
			}
		}
		if ctxErr != nil {
			releaseWaiterAndMaybeFence()
			return unlocked, ctxErr
		}
	}
}

func (tx *Transaction) releaseRebaseCommitLocksLocked() {
	tx.releaseFastRebaseCommitLockLocked()
	if !tx.hasRowLocks || len(tx.rowLocks) == 0 {
		return
	}
	tbl := tx.getRowLockTable()
	for k, mode := range tx.rowLocks {
		if mode == RowLockModeRebaseCommit {
			tx.releaseOneRowLockLocked(tbl, k)
			delete(tx.rowLocks, k)
			tx.decRowLockCountLocked(k.collection)
		}
	}
	tx.hasRowLocks = len(tx.rowLocks) > 0
}

// acquireRebaseLocksForCommitLocked acquires RowLockModeRebaseCommit (for
// eligible primary-only RC rebase keys when !forceExclusive) or
// RowLockModeUpdate locks for all staged rebase keys not already covered by tx
// in canonical sorted (colName, docID) order before m.txnCommitMu is acquired.
// Must be called with tx.mu held and returns with tx.mu held. On error, only
// locks newly acquired or upgraded by this call are rolled back.
func (tx *Transaction) estimateRebaseKeyCountLocked() int {
	estKeys := 0
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered || !st.hasAnyRebases() {
			return true
		}
		estKeys += st.rebaseCount()
		return true
	})
	return estKeys
}

func (tx *Transaction) acquireRebaseLocksForCommitLocked(ctx context.Context) error {
	return tx.acquireRebaseLocksForCommitLockedWithMode(ctx, false, false)
}

func (tx *Transaction) acquireRebaseLocksForCommitLockedMode(ctx context.Context, forceExclusive bool) error {
	return tx.acquireRebaseLocksForCommitLockedWithMode(ctx, forceExclusive, false)
}

func (tx *Transaction) acquireRebaseLocksForCommitLockedWithMode(ctx context.Context, forceExclusive bool, allowFastEpoch bool) error {
	tbl := tx.getRowLockTable()
	if (forceExclusive || !allowFastEpoch) && tx.fastRebaseCommitLock {
		tx.releaseFastRebaseCommitLockLocked()
	}
	if allowFastEpoch && !forceExclusive && !tx.hasRowLocks && !tx.holdsNonRebaseFenceLocked() {
		hasRebaseCol := false
		allRebaseCommit := true
		tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
			if st.stagedCreated || st.stagedDropped || st.schemaAltered || !st.hasAnyRebases() {
				return true
			}
			hasRebaseCol = true
			if !tx.canUseRebaseCommitLockLocked(colName, st) {
				allRebaseCommit = false
				return false
			}
			return true
		})
		if !hasRebaseCol {
			tx.releaseFastRebaseCommitLockLocked()
			return nil
		}
		if allRebaseCommit {
			if tx.fastRebaseCommitLock {
				return nil
			}
			if tx.manager.isClosing() {
				return backenddb.ErrClosed
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			var stackKeys [8]txnKeyID
			fastKeys := stackKeys[:0]
			var pooledFastKeys []txnKeyID
			tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
				if st.stagedCreated || st.stagedDropped || st.schemaAltered || !st.hasAnyRebases() {
					return true
				}
				for docKey := range st.rebases {
					k := txnKeyID{collection: colName, docID: docKey}
					if len(fastKeys) == cap(fastKeys) && pooledFastKeys == nil {
						pooledFastKeys = globalTxnKeyIDSlicePool.get(tx.estimateRebaseKeyCountLocked())
						pooledFastKeys = append(pooledFastKeys, fastKeys...)
						fastKeys = pooledFastKeys
					}
					fastKeys = append(fastKeys, k)
				}
				if st.indexedRebaseCount > 0 {
					st.staged.forEachWrite(func(docKey string, w txnStagedWrite) bool {
						if w.rebaseBatch == nil {
							return true
						}
						k := txnKeyID{collection: colName, docID: docKey}
						if len(fastKeys) == cap(fastKeys) && pooledFastKeys == nil {
							pooledFastKeys = globalTxnKeyIDSlicePool.get(tx.estimateRebaseKeyCountLocked())
							pooledFastKeys = append(pooledFastKeys, fastKeys...)
							fastKeys = pooledFastKeys
						}
						fastKeys = append(fastKeys, k)
						return true
					})
				}
				return true
			})
			stripe := uint8(txnActiveShardIndex(tx))
			var ownedPooled []txnKeyID
			if pooledFastKeys != nil {
				ownedPooled = fastKeys
			}
			entered := tbl.tryEnterFastRebaseCommitOwned(stripe, tx, fastKeys, ownedPooled)
			if entered {
				tx.fastRebaseCommitLock = true
				tx.fastRebaseCommitStripe = stripe
				return nil
			}
			if ownedPooled != nil {
				globalTxnKeyIDSlicePool.put(ownedPooled)
			}
		} else if tx.fastRebaseCommitLock {
			tx.releaseFastRebaseCommitLockLocked()
		}
	}
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	var (
		keys            []txnKeyID
		modes           []RowLockMode
		acquired        []txnAcquiredUndo
		heldFenceWaiter bool
	)
	defer func() {
		if heldFenceWaiter {
			if cold := tx.cold; cold != nil && cold.nonRebaseFenceWaiters > 0 {
				cold.nonRebaseFenceWaiters--
			}
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
		}
		if keys != nil {
			globalTxnKeyIDSlicePool.put(keys)
		}
		if acquired != nil {
			globalTxnAcquiredUndoSlicePool.put(acquired)
		}
	}()
	for {
		startRebaseSetSeq := tx.rebaseSetSeq
		if keys != nil {
			clear(keys)
			keys = keys[:0]
		}
		modes = modes[:0]
		tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
			if st.stagedCreated || st.stagedDropped || st.schemaAltered || !st.hasAnyRebases() {
				return true
			}
			lockMode := RowLockModeUpdate
			if !forceExclusive && tx.canUseRebaseCommitLockLocked(colName, st) {
				lockMode = RowLockModeRebaseCommit
			}
			for docKey := range st.rebases {
				k := txnKeyID{collection: colName, docID: docKey}
				if prev, ok := tx.rowLocks[k]; ok && rowLockModeSatisfies(prev, lockMode) {
					continue
				}
				if keys == nil {
					keys = globalTxnKeyIDSlicePool.get(tx.estimateRebaseKeyCountLocked())
				}
				if st.staged.keyInArena(docKey) {
					k.docID = strings.Clone(docKey)
				} else {
					k.docID = tx.internRowLockKeyIfInDocCloneInlineLocked(docKey)
				}
				keys = append(keys, k)
				modes = append(modes, lockMode)
			}
			if st.indexedRebaseCount > 0 {
				st.staged.forEachWrite(func(docKey string, w txnStagedWrite) bool {
					if w.rebaseBatch == nil {
						return true
					}
					k := txnKeyID{collection: colName, docID: docKey}
					if prev, ok := tx.rowLocks[k]; ok && rowLockModeSatisfies(prev, lockMode) {
						return true
					}
					if keys == nil {
						keys = globalTxnKeyIDSlicePool.get(tx.estimateRebaseKeyCountLocked())
					}
					if st.staged.keyInArena(docKey) {
						k.docID = strings.Clone(docKey)
					} else {
						k.docID = tx.internRowLockKeyIfInDocCloneInlineLocked(docKey)
					}
					keys = append(keys, k)
					modes = append(modes, lockMode)
					return true
				})
			}
			return true
		})
		if len(keys) == 0 {
			return nil
		}
		if len(keys) > 1 {
			order := make([]int, len(keys))
			for i := range order {
				order[i] = i
			}
			slices.SortFunc(order, func(ai, bi int) int {
				a, b := keys[ai], keys[bi]
				if a.collection != b.collection {
					if a.collection < b.collection {
						return -1
					}
					return 1
				}
				if a.docID < b.docID {
					return -1
				}
				if a.docID > b.docID {
					return 1
				}
				return 0
			})
			sortedKeys := make([]txnKeyID, len(keys))
			sortedModes := make([]RowLockMode, len(keys))
			for i, idx := range order {
				sortedKeys[i] = keys[idx]
				sortedModes[i] = modes[idx]
			}
			copy(keys, sortedKeys)
			modes = sortedModes
		}
		if acquired != nil {
			clear(acquired)
			acquired = acquired[:0]
		}
		if cap(acquired) < len(keys) {
			if acquired != nil {
				globalTxnAcquiredUndoSlicePool.put(acquired)
			}
			acquired = globalTxnAcquiredUndoSlicePool.get(len(keys))
		}
		rollbackAcquired := func() {
			for i := len(acquired) - 1; i >= 0; i-- {
				u := acquired[i]
				if !u.existed {
					tx.releaseOneRowLockLocked(tbl, u.key)
					delete(tx.rowLocks, u.key)
					tx.decRowLockCountLocked(u.key.collection)
					if st := tx.lookupColLocked(u.key.collection); st != nil {
						tx.deleteLockedReadCacheLocked(st, u.key.docID)
					}
				} else {
					tbl.restoreMode(tx, u.key, u.prev)
					tx.rowLocks[u.key] = u.prev
					if u.prev != RowLockModeUpdate {
						if st := tx.lookupColLocked(u.key.collection); st != nil {
							tx.deleteLockedReadCacheLocked(st, u.key.docID)
						}
					}
				}
			}
			tx.hasRowLocks = len(tx.rowLocks) > 0
			tx.maybeReleaseNonRebaseRowLockFenceLocked()
		}
		restart := false
		for ki, m := range modes {
			if m != RowLockModeRebaseCommit {
				cold := tx.ensureColdLocked()
				if !heldFenceWaiter {
					// Keep the non-rebase fence pinned across all per-key waits
					// in this acquisition so a concurrent RestoreRowLock on tx
					// cannot drop the fence mid-wait.
					cold.nonRebaseFenceWaiters++
					heldFenceWaiter = true
				}
				if !cold.nonRebaseFenceDrained {
					if _, fenceErr := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, keys[ki], false); fenceErr != nil {
						return fenceErr
					}
					if tx.rebaseSetSeq != startRebaseSetSeq {
						restart = true
						break
					}
				}
			}
		}
		if restart {
			continue
		}
		for ki, k := range keys {
			lockMode := modes[ki]
			waited := false
			for {
				if tx.manager.isClosing() {
					if waited {
						tbl.clearWait(tx)
					}
					rollbackAcquired()
					return backenddb.ErrClosed
				}
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						if waited {
							tbl.clearWait(tx)
						}
						rollbackAcquired()
						return err
					}
				}
				got, waitCh, deadlock, closed := tbl.tryAcquireCore(k, tx, lockMode, true)
				if closed {
					if waited {
						tbl.clearWait(tx)
					}
					rollbackAcquired()
					return backenddb.ErrClosed
				}
				if deadlock {
					rollbackAcquired()
					return ErrTxnConflict
				}
				if got {
					prev, existed := tx.rowLocks[k]
					acquired = append(acquired, txnAcquiredUndo{key: k, prev: prev, existed: existed})
					tx.ensureRowLocksMapLocked(len(keys))
					if !existed {
						tx.incRowLockCountLocked(k.collection)
					}
					tx.setRowLockLocked(k, lockMode)
					tx.hasRowLocks = true
					break
				}
				waited = true
				tx.rowLockKeyRetained = true
				closeCh := tx.ensureCloseChLocked()
				tx.mu.Unlock()
				var ctxErr error
				var aborted bool
				select {
				case <-waitCh:
				case <-closeCh:
					aborted = true
				case <-done:
					ctxErr = ctx.Err()
				}
				tx.mu.Lock()
				if tx.closed || aborted {
					tbl.clearWait(tx)
					return ErrTxnClosed
				}
				if tx.manager.isClosing() {
					tbl.clearWait(tx)
					rollbackAcquired()
					return backenddb.ErrClosed
				}
				if ctxErr != nil {
					tbl.clearWait(tx)
					rollbackAcquired()
					return ctxErr
				}
				if tx.rebaseSetSeq != startRebaseSetSeq {
					tbl.clearWait(tx)
					rollbackAcquired()
					restart = true
					break
				}
				if heldFenceWaiter && (tx.cold == nil || !tx.cold.holdsNonRebaseFence || tx.cold.nonRebaseFenceTable != tbl) {
					tbl.clearWait(tx)
					rollbackAcquired()
					restart = true
					break
				}
			}
			if restart {
				break
			}
		}
		if !restart {
			return nil
		}
	}
}

// Savepoint pushes a named savepoint onto the transaction's savepoint stack,
// capturing the current staged write-set across all touched collections.
// Duplicate savepoint names are permitted per SQL/PostgreSQL semantics; later
// RollbackToSavepoint or ReleaseSavepoint calls target the most recently
// defined savepoint with that name.
func (tx *Transaction) Savepoint(name string) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if name == "" {
		return fmt.Errorf("%w: empty savepoint name", ErrSavepointNotFound)
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	var spCols map[string]txnSavepointCollection
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		if !st.hasWrites && st.staged.writesLen() == 0 && !st.hasAnyRebases() && len(st.rebaseBatches) == 0 && !st.stagedCreated && !st.stagedDropped && !st.schemaAltered && !st.indexAltered {
			return true
		}
		if spCols == nil {
			spCols = make(map[string]txnSavepointCollection, tx.colCountLocked())
		}
		spCols[colName] = txnSavepointCollection{
			staged:                 st.staged.cloneWritesOnly(),
			rebases:                cloneTxnRebasesMap(st.rebases),
			indexedRebaseCount:     st.indexedRebaseCount,
			rebaseBatches:          cloneTxnRebaseBatches(st.rebaseBatches),
			hasWrites:              st.hasWrites,
			meta:                   st.meta,
			nativeIncarnation:      st.nativeIncarnation,
			snapNativeIncarnation:  st.snapNativeIncarnation,
			nativeDocGen:           st.nativeDocGen,
			snapNonTxnCleanToken:   st.snapNonTxnCleanToken,
			snapNonTxnDocGen:       st.snapNonTxnDocGen,
			snapNonTxnDocGenSet:    st.snapNonTxnDocGenSet,
			nativeSchemaHash:       st.nativeSchemaHash,
			nativeSchemaHashValid:  st.nativeSchemaHashValid,
			legacyPrimaryRoot:      st.legacyPrimaryRoot,
			legacyCatalog:          st.legacyCatalog,
			legacyCatalogBaseline:  st.legacyCatalogBaseline,
			legacyCatalogHash:      st.legacyCatalogHash,
			legacyCatalogHashValid: st.legacyCatalogHashValid,
			snapLegacyIncarnation:  st.snapLegacyIncarnation,
			stagedCreated:          st.stagedCreated,
			stagedDropped:          st.stagedDropped,
			schemaAltered:          st.schemaAltered,
			indexAltered:           st.indexAltered,
			existedInSnap:          st.existedInSnap,
		}
		return true
	})
	cold := tx.ensureColdLocked()
	cold.savepoints = append(cold.savepoints, txnSavepoint{
		name:        name,
		collections: spCols,
	})
	return nil
}

// RollbackToSavepoint reverts all staged writes performed after the most
// recently defined savepoint with the given name and discards any nested
// savepoints created after it, while keeping the target savepoint itself active
// on the stack (per SQL/PostgreSQL semantics).
func (tx *Transaction) RollbackToSavepoint(name string) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if name == "" {
		return fmt.Errorf("%w: empty savepoint name", ErrSavepointNotFound)
	}
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	if tx.cold == nil {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}
	savepoints := tx.cold.savepoints
	idx := -1
	for i := len(savepoints) - 1; i >= 0; i-- {
		if savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}

	sp := savepoints[idx]
	if tx.fastRebaseCommitLock {
		tx.releaseFastRebaseCommitLockLocked()
	}
	var restoreErr error
	tx.retainColsLocked(func(colName string, st *txnCollectionState) bool {
		tx.clearLockedReadCacheLocked(st)
		if saved, ok := sp.collections[colName]; ok {
			if len(st.rebaseBatches) > 0 {
				if len(saved.rebaseBatches) == 0 {
					for _, h := range st.rebaseBatches {
						if fn := h.takeCleanup(); fn != nil {
							cleanups = append(cleanups, fn)
						}
					}
				} else if len(saved.rebaseBatches) <= 4 && len(st.rebaseBatches) <= 4 {
					for _, h := range st.rebaseBatches {
						kept := false
						for _, sh := range saved.rebaseBatches {
							if h == sh {
								kept = true
								break
							}
						}
						if !kept {
							if fn := h.takeCleanup(); fn != nil {
								cleanups = append(cleanups, fn)
							}
						}
					}
				} else {
					savedSet := make(map[*txnRebaseBatchHandle]struct{}, len(saved.rebaseBatches))
					for _, sh := range saved.rebaseBatches {
						savedSet[sh] = struct{}{}
					}
					for _, h := range st.rebaseBatches {
						if _, kept := savedSet[h]; !kept {
							if fn := h.takeCleanup(); fn != nil {
								cleanups = append(cleanups, fn)
							}
						}
					}
				}
			}
			if err := st.staged.restoreFromSavepoint(saved.staged, func(docKey string) bool {
				if tx.rowLocks != nil {
					if _, locked := tx.rowLocks[txnKeyID{collection: colName, docID: docKey}]; locked {
						return true
					}
				}
				if tx.shouldTrackReadsLocked() && st.reads != nil {
					if _, tracked := st.reads[docKey]; tracked {
						return true
					}
				}
				return false
			}); err != nil {
				restoreErr = err
				return true
			}
			if st.staged.oversized || cap(st.staged.entries) > txnCollectionStatePoolMaxMapLen {
				st.oversizedMaps |= txnStateOversizedStaged
			} else {
				st.oversizedMaps &^= txnStateOversizedStaged
			}
			st.rebases = cloneTxnRebasesMap(saved.rebases)
			if len(st.rebases) > txnCollectionStatePoolMaxMapLen {
				st.oversizedMaps |= txnStateOversizedRebases
			} else {
				st.oversizedMaps &^= txnStateOversizedRebases
			}
			st.indexedRebaseCount = saved.indexedRebaseCount
			st.rebaseBatches = cloneTxnRebaseBatches(saved.rebaseBatches)
			st.lastRebaseBatch = nil
			st.hasWrites = saved.hasWrites
			st.meta = saved.meta
			st.snapNonTxnCleanToken = saved.snapNonTxnCleanToken
			st.snapNonTxnDocGen = saved.snapNonTxnDocGen
			st.snapNonTxnDocGenSet = saved.snapNonTxnDocGenSet
			if saved.existedInSnap {
				if saved.snapNativeIncarnation != 0 {
					st.snapNativeIncarnation = saved.snapNativeIncarnation
					st.nativeIncarnation = saved.nativeIncarnation
					st.nativeDocGen = saved.nativeDocGen
					st.nativeSchemaHash = saved.nativeSchemaHash
					st.nativeSchemaHashValid = saved.nativeSchemaHashValid
				}
				st.legacyPrimaryRoot = saved.legacyPrimaryRoot
				st.legacyCatalog = saved.legacyCatalog
				st.legacyCatalogBaseline = saved.legacyCatalogBaseline
				st.legacyCatalogHash = saved.legacyCatalogHash
				st.legacyCatalogHashValid = saved.legacyCatalogHashValid
				st.snapLegacyIncarnation = saved.snapLegacyIncarnation
			} else {
				st.snapNativeIncarnation = 0
				st.nativeSchemaHash = [32]byte{}
				st.nativeSchemaHashValid = false
				st.legacyPrimaryRoot = 0
				st.legacyCatalog = nil
				st.legacyCatalogBaseline = false
				st.legacyCatalogHash = [32]byte{}
				st.legacyCatalogHashValid = false
				st.snapLegacyIncarnation = 0
			}
			if st.stagedCreated != saved.stagedCreated || st.stagedDropped != saved.stagedDropped {
				st.lifecycleGen++
			}
			st.stagedCreated = saved.stagedCreated
			st.stagedDropped = saved.stagedDropped
			st.schemaAltered = saved.schemaAltered
			st.indexAltered = saved.indexAltered
			st.existedInSnap = saved.existedInSnap
			return true
		} else if !st.existedInSnap {
			cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
			if st.view != nil {
				_ = st.view.releasePooled()
				st.view = nil
			}
			putTxnCollectionState(st)
			return false
		} else {
			cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
			if st.view == nil && st.nativeIncarnation == 0 && st.legacyDomain == nil {
				putTxnCollectionState(st)
				return false
			}
			if err := st.staged.restoreFromSavepoint(nil, func(docKey string) bool {
				if tx.rowLocks != nil {
					if _, locked := tx.rowLocks[txnKeyID{collection: colName, docID: docKey}]; locked {
						return true
					}
				}
				if tx.shouldTrackReadsLocked() && st.reads != nil {
					if _, tracked := st.reads[docKey]; tracked {
						return true
					}
				}
				return false
			}); err != nil {
				restoreErr = err
				return true
			}
			st.rebases = nil
			st.oversizedMaps &^= txnStateOversizedRebases
			if !st.staged.oversized && cap(st.staged.entries) <= txnCollectionStatePoolMaxMapLen {
				st.oversizedMaps &^= txnStateOversizedStaged
			}
			st.hasWrites = false
			if st.stagedCreated || st.stagedDropped {
				st.lifecycleGen++
			}
			st.stagedCreated = false
			st.stagedDropped = false
			st.schemaAltered = false
			st.indexAltered = false
			st.meta = st.origMeta
			return true
		}
	})
	// Discard nested savepoints created after the target, keeping target active.
	tx.cold.savepoints = savepoints[:idx+1]
	// Force the next READ COMMITTED RefreshSnapshot to run a full refresh so
	// stale write baselines are pruned and st.meta is reconciled with the view.
	tx.forceFullRefresh = true
	tx.rebaseSetSeq++
	tx.recomputeActiveTxnSeqLocked()
	if restoreErr != nil {
		return restoreErr
	}
	return nil
}

// ReleaseSavepoint destroys the most recently defined savepoint with the given
// name and any nested savepoints created after it, while preserving all staged
// writes.
func (tx *Transaction) ReleaseSavepoint(name string) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if name == "" {
		return fmt.Errorf("%w: empty savepoint name", ErrSavepointNotFound)
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	if tx.cold == nil {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}
	savepoints := tx.cold.savepoints
	idx := -1
	for i := len(savepoints) - 1; i >= 0; i-- {
		if savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}

	tx.cold.savepoints = savepoints[:idx]
	tx.recomputeActiveTxnSeqLocked()
	return nil
}

// txnCommitGuards tracks commitWithCommandWALIntent lock and nativePrep
// ownership on the caller's stack without escaping closures. Paired with an
// outer `defer runCleanupsFinal(&pendingCleanups)`, teardown preserves the
// exact LIFO panic-safety release order:
// unlockCommitMu -> releaseNativePrep -> unlockTxMu -> runCleanupsFinal.
type txnCommitGuards struct {
	tx               *Transaction
	manager          *CollectionManager
	cs               *txnCommitShardTable
	nativePrep       *txnNativeCommitPrep
	prepRebaseSetSeq uint64
	txMuLocked       bool
	commitMuLocked   bool
	commitMuRead     bool
	hasRebases       bool
	staggerStep1     bool
}

func (g *txnCommitGuards) unlockTxMu() {
	if g.txMuLocked {
		g.txMuLocked = false
		g.tx.mu.Unlock()
	}
}

func (g *txnCommitGuards) unlockCommitMu() {
	if g.commitMuLocked {
		g.commitMuLocked = false
		if g.commitMuRead {
			g.commitMuRead = false
			g.manager.txnCommitMu.RUnlock()
		} else {
			g.cs.commitSerialized.Store(false)
			g.manager.txnCommitMu.Unlock()
		}
	}
}

func (g *txnCommitGuards) releaseNativePrep() {
	if g.nativePrep != nil {
		releaseNativeCommitPrep(g.nativePrep)
		g.nativePrep = nil
	}
}

func (g *txnCommitGuards) syncCommitMuFromPrep(prep *txnNativeCommitPrep) {
	if g != nil && prep != nil && prep.hookCommitMuUnlocked {
		g.commitMuLocked = false
		g.commitMuRead = false
	}
}

func (g *txnCommitGuards) teardown() {
	g.unlockCommitMu()
	g.releaseNativePrep()
	g.unlockTxMu()
}

func (g *txnCommitGuards) reconcileAfterTxUnlock(ctx context.Context, pendingCleanups []func()) ([]func(), error) {
	// tx.mu was released across wait/cleanup, so staged writes/savepoints
	// or snapshot baselines may have changed; unconditionally discard
	// nativePrep and re-acquire any newly staged rebase locks before retry.
	g.releaseNativePrep()
	if g.tx.rebaseSetSeq != g.prepRebaseSetSeq {
		g.hasRebases = g.tx.hasRebasesLocked()
		if g.hasRebases {
			if acqErr := g.tx.acquireRebaseLocksForCommitLocked(ctx); acqErr != nil {
				depTicket := g.tx.elrDepTicket
				pendingCleanups, _ = g.tx.closeLockedWithCleanups(false, pendingCleanups)
				if errors.Is(acqErr, ErrTxnConflict) && depTicket != 0 {
					g.unlockTxMu()
					pendingCleanups = runAndClearCleanupsSlice(pendingCleanups)
					if depErr, canceled := g.manager.awaitELRTicketContext(ctx, depTicket); depErr != nil {
						return pendingCleanups, resolveELRWaitError(acqErr, depErr, canceled)
					}
				}
				return pendingCleanups, acqErr
			}
			if g.manager.isClosing() {
				pendingCleanups, _ = g.tx.closeLockedWithCleanups(false, pendingCleanups)
				return pendingCleanups, backenddb.ErrClosed
			}
		} else {
			g.tx.releaseFastRebaseCommitLockLocked()
		}
		g.prepRebaseSetSeq = g.tx.rebaseSetSeq
	}
	return pendingCleanups, nil
}

func (tx *Transaction) commitWithCommandWALIntent(ctx context.Context, replayIntent *backenddb.CommandWALIntent) error {
	_, err := tx.commitWithCollectionSwapsAndCommandWALIntent(ctx, nil, replayIntent)
	return err
}

func (tx *Transaction) commitWithCollectionSwapsAndCommandWALIntent(ctx context.Context, swaps []CollectionSwapSpec, replayIntent *backenddb.CommandWALIntent) (SwapCollectionsResult, error) {
	if tx == nil {
		return SwapCollectionsResult{}, ErrTxnClosed
	}
	if len(swaps) > 0 {
		if err := validateCollectionSwapSpecs(swaps); err != nil {
			_ = tx.closeWithoutELRWait()
			return SwapCollectionsResult{}, err
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			_ = tx.closeWithoutELRWait()
			return SwapCollectionsResult{}, err
		}
	}

	var pendingCleanupBuf [4]func()
	pendingCleanups := pendingCleanupBuf[:0]
	defer runCleanupsFinal(&pendingCleanups)

	guards := txnCommitGuards{
		tx: tx,
	}
	defer guards.teardown()

	tx.mu.Lock()
	guards.txMuLocked = true
	if tx.closed {
		return SwapCollectionsResult{}, ErrTxnClosed
	}

	var (
		swapTargetSet map[string]struct{}
		swapState     *txnSwapCommitState
	)
	if len(swaps) > 0 {
		if tx.opts.ReadOnly {
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, ErrTxnReadOnly
		}
		if tx.manager == nil || tx.manager.backingDB() == nil {
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, fmt.Errorf("collections: nil manager")
		}
		if tx.manager.isClosing() {
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, backenddb.ErrClosed
		}
		swapTargetSet = make(map[string]struct{}, len(swaps))
		swapTargetAllowDiscard := make(map[string]bool, len(swaps))
		swapNonTargetSet := make(map[string]struct{}, 2*len(swaps))
		for _, spec := range swaps {
			swapTargetSet[spec.Target] = struct{}{}
			if spec.TargetWritesIncorporated {
				swapTargetAllowDiscard[spec.Target] = true
			}
			swapNonTargetSet[spec.Replacement] = struct{}{}
			if spec.Backup != "" {
				swapNonTargetSet[spec.Backup] = struct{}{}
			}
		}
		var swapOverlapErr error
		tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
			if st == nil || st.stagedDropped {
				return true
			}
			hasBufferedWrites := (st.hasWrites && st.staged.writesLen() > 0) || st.hasAnyRebases()
			if _, isTarget := swapTargetSet[name]; isTarget {
				if !swapTargetAllowDiscard[name] && hasBufferedWrites {
					swapOverlapErr = fmt.Errorf("%w: buffered DML on swap target %q not marked incorporated into replacement", ErrTxnConflict, name)
					return false
				}
				return true
			}
			if (st.stagedCreated || st.schemaAltered) && hasBufferedWrites {
				swapOverlapErr = fmt.Errorf("%w: buffered DML on staged DDL collection %q cannot commit alongside swap batch", ErrTxnConflict, name)
				return false
			}
			if _, clash := swapNonTargetSet[name]; clash && hasBufferedWrites {
				swapOverlapErr = fmt.Errorf("%w: buffered DML on swap collection %q overlaps swap batch", ErrTxnConflict, name)
				return false
			}
			return true
		})
		if swapOverlapErr != nil {
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, swapOverlapErr
		}
		var expectations []txnCollectionFreshnessExpectation
		if replayIntent == nil {
			expectations = make([]txnCollectionFreshnessExpectation, len(swaps))
			for i, spec := range swaps {
				exp, _, expErr := tx.captureFreshnessExpectationLocked(tx.manager, spec.Target, spec.AllowTargetIdentityOnly)
				if expErr != nil {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, expErr
				}
				if !exp.active && (spec.ExpectedTargetFreshness == nil || !spec.ExpectedTargetFreshness.active) {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, ErrTxnConflict
				}
				expectations[i] = exp
			}
		}
		tx.ensureColdLocked().swapExcludeTargets = swapTargetSet
		defer func() {
			if tx.cold != nil {
				tx.cold.swapExcludeTargets = nil
			}
		}()
		var readExpectations []txnCollectionFreshnessExpectation
		if replayIntent == nil {
			var reErr error
			readExpectations, reErr = tx.captureReadDependencyFreshnessExpectationsLocked(tx.manager, swapTargetSet)
			if reErr != nil {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, reErr
			}
		}
		swapState = &txnSwapCommitState{
			swaps:            swaps,
			expectations:     expectations,
			readExpectations: readExpectations,
		}
	}

	if replayIntent == nil && tx.manager != nil {
		rlsMissing := false
		tx.forEachColLocked(func(name string, _ *txnCollectionState) bool {
			if _, isSwapTarget := swapTargetSet[name]; isSwapTarget {
				return true
			}
			if tx.cold != nil {
				if _, bypassed := tx.cold.authorizedRLSBypass[name]; bypassed {
					return true
				}
				if _, bypassed := tx.cold.authorizedDDLCommitRLSBypass[name]; bypassed {
					return true
				}
			}
			if tx.manager.CollectionRLSPolicy(name).Enabled {
				rlsMissing = true
				return false
			}
			return true
		})
		if rlsMissing {
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, ErrRLSMissingPrincipal
		}
	}

	hasAnyWrites := false
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(name, st) {
			return true
		}
		if st.hasWrites && st.staged.writesLen() > 0 {
			hasAnyWrites = true
			return false
		}
		return true
	})

	// Swap-only commit (no remaining non-swapped DML writes): validate any
	// read dependencies and publish the swaps under txnCommitMu.
	if !hasAnyWrites && swapState != nil {
		m := tx.manager
		readExpectations := swapState.readExpectations
		m.txnCommitMu.Lock()
		guards.manager = m
		guards.cs = tx.getCommitState()
		guards.cs.commitSerialized.Store(true)
		guards.commitMuLocked = true
		guards.commitMuRead = false
		if m.isClosing() {
			guards.unlockCommitMu()
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, backenddb.ErrClosed
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				guards.unlockCommitMu()
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, err
			}
		}
		swapRes, swapErr := m.swapCollectionsWithCommandWALIntentAndExpectations(swaps, replayIntent, swapState.expectations, nil, readExpectations)
		if swapErr == nil || swapRes.Published || swapRes.Ambiguous {
			newSeq := m.txnSeq.Add(1)
			tx.recordCommittedKeysLocked(newSeq)
		}
		depTicket := tx.elrDepTicket
		if errors.Is(swapErr, ErrTxnConflict) {
			if cur := m.currentELRTicket(); cur > depTicket {
				depTicket = cur
			}
		}
		guards.unlockCommitMu()
		var closeErr error
		pendingCleanups, closeErr = tx.closeLockedWithCleanups(false, pendingCleanups)
		guards.unlockTxMu()
		pendingCleanups = runAndClearCleanupsSlice(pendingCleanups)
		if depTicket != 0 && m != nil {
			if depErr, canceled := m.awaitELRTicketContext(ctx, depTicket); depErr != nil {
				if swapErr != nil {
					return swapRes, resolveELRWaitError(swapErr, depErr, canceled)
				}
				if canceled {
					return swapRes, depErr
				}
				return swapRes, errors.Join(closeErr, depErr)
			}
		}
		if swapErr != nil {
			return swapRes, swapErr
		}
		if closeErr != nil {
			return swapRes, &txnCommittedCleanupError{err: closeErr}
		}
		return swapRes, nil
	}

	// Read-only or no-write transaction: check read-set if TrackReadSet, then
	// close and wait for any observed ELR commit-dependency ticket outside all
	// locks (tx.mu, m.txnCommitMu, row-lock shards, and group.mu).
	if !hasAnyWrites {
		if replayIntent != nil && tx.manager != nil && tx.manager.db != nil {
			if err := tx.manager.withCommandWALPublishCoordinatorForIntent(replayIntent, func() error {
				return tx.manager.db.PublishStagedCommandWALNoop(replayIntent, false)
			}); err != nil {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, err
			}
			var closeErr error
			pendingCleanups, closeErr = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, closeErr
		}
		var err error
		depTicket := tx.elrDepTicket
		if tx.shouldValidateReadOnlyCommitLocked() && tx.hasAnyReadsLocked() {
			m := tx.manager
			m.txnCommitMu.Lock()
			err = tx.validateReadOnlyConflictsLocked()
			if errors.Is(err, ErrTxnConflict) {
				if cur := m.currentELRTicket(); cur > depTicket {
					depTicket = cur
				}
			}
			m.txnCommitMu.Unlock()
		}
		m := tx.manager
		var closeErr error
		pendingCleanups, closeErr = tx.closeLockedWithCleanups(false, pendingCleanups)
		guards.unlockTxMu()
		pendingCleanups = runAndClearCleanupsSlice(pendingCleanups)
		if depTicket != 0 && m != nil {
			if depErr, canceled := m.awaitELRTicketContext(ctx, depTicket); depErr != nil {
				if canceled {
					return SwapCollectionsResult{}, depErr
				}
				return SwapCollectionsResult{}, errors.Join(err, depErr)
			}
		}
		if err != nil {
			return SwapCollectionsResult{}, err
		}
		return SwapCollectionsResult{}, closeErr
	}

	m := tx.manager
	guards.manager = m
	if m.isClosing() {
		pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
		return SwapCollectionsResult{}, backenddb.ErrClosed
	}

	guards.hasRebases = tx.hasRebasesLocked()
	if guards.hasRebases {
		if err := tx.acquireRebaseLocksForCommitLockedWithMode(ctx, false, true); err != nil {
			depTicket := tx.elrDepTicket
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			if errors.Is(err, ErrTxnConflict) && depTicket != 0 {
				guards.unlockTxMu()
				pendingCleanups = runAndClearCleanupsSlice(pendingCleanups)
				if depErr, canceled := m.awaitELRTicketContext(ctx, depTicket); depErr != nil {
					return SwapCollectionsResult{}, resolveELRWaitError(err, depErr, canceled)
				}
			}
			return SwapCollectionsResult{}, err
		}
		if m.isClosing() {
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, backenddb.ErrClosed
		}
	}

	guards.prepRebaseSetSeq = tx.rebaseSetSeq
	if m.nativeJSON != nil && replayIntent == nil {
		if swapState != nil {
			if err := m.nativeJSON.db.SyncNativeSemanticPrefix(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, err
			}
		}
		guards.nativePrep = tx.prepareNativeCommitLocked()
	}

	cs := tx.getCommitState()
	guards.cs = cs

	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	recorded := false
	published := true
	forceKeepOldDoc := false
	swapSyncAttempts := 0
	forceLiveRebaseRead := false
	rebaseConflictRetries := 0
	const maxRebaseCommitRetries = 32
	const rebaseExclusiveUpgradeAttempt = 16
	var err error
	step1Tried := false
	for attempt := 0; ; attempt++ {
		var testCommitWriteErr error
		if tx.cold != nil {
			testCommitWriteErr = tx.cold.testCommitWriteErr
		}
		if swapState != nil {
			swapState.retrySync = false
		}
		concurrentNative := false
		if swapState == nil && testCommitWriteErr == nil && m.nativeJSON != nil && m.nativeJSON.db != nil && replayIntent == nil && !forceKeepOldDoc && !m.changeStreamEnabled() {
			if guards.nativePrep == nil {
				guards.nativePrep = tx.prepareNativeCommitLocked()
			}
			if len(guards.nativePrep.batches) > 0 && !tx.hasSerializableScanLocked() && !tx.hasStagedDDLLocked() {
				concurrentNative = true
			}
		}
		if concurrentNative {
			m.txnCommitMu.RLock()
			guards.commitMuLocked = true
			guards.commitMuRead = true
		} else {
			m.txnCommitMu.Lock()
			cs.commitSerialized.Store(true)
			guards.commitMuLocked = true
			guards.commitMuRead = false
		}

		if m.isClosing() {
			guards.unlockCommitMu()
			pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
			return SwapCollectionsResult{}, backenddb.ErrClosed
		}

		recorded = false
		published = true
		var refusal *nativeInsertProjectedRefusal
		var rebaseWaitCh <-chan struct{}
		var retryForOldDoc bool
		var retryPrePubRebase bool
		if testCommitWriteErr != nil {
			published, err = false, testCommitWriteErr
		} else if m.nativeJSON != nil {
			if replayIntent != nil {
				err = backenddb.ErrNativeSemanticUnsupported
			} else {
				guards.staggerStep1 = !step1Tried
				step1Tried = true
				published, err = tx.commitNativeLocked(ctx, false, concurrentNative, guards.nativePrep, &guards, &recorded, &refusal, &rebaseWaitCh, forceKeepOldDoc, forceLiveRebaseRead, &retryForOldDoc, &retryPrePubRebase, swapState)
			}
		} else {
			published, err = tx.commitLegacyLocked(ctx, replayIntent, false, swapState)
		}
		if swapState != nil && swapState.retrySync && swapSyncAttempts < 8 && !backenddb.CommitPublicationAccepted(err) && !errors.Is(err, ErrCommitAmbiguous) {
			swapSyncAttempts++
			var attemptCleanupBuf [4]func()
			attemptCleanups := tx.drainPendingRebaseBatchCleanupsLocked(attemptCleanupBuf[:0])
			guards.unlockCommitMu()
			if len(attemptCleanups) > 0 {
				guards.unlockTxMu()
				attemptCleanups = runAndClearCleanupsSlice(attemptCleanups)
				tx.mu.Lock()
				guards.txMuLocked = true
				if tx.closed {
					return SwapCollectionsResult{}, ErrTxnClosed
				}
				if m.isClosing() {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, backenddb.ErrClosed
				}
				var recErr error
				if pendingCleanups, recErr = guards.reconcileAfterTxUnlock(ctx, pendingCleanups); recErr != nil {
					return SwapCollectionsResult{}, recErr
				}
			}
			if m.isClosing() {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, backenddb.ErrClosed
			}
			if syncErr := m.nativeJSON.db.SyncNativeSemanticPrefix(); syncErr != nil && !errors.Is(syncErr, backenddb.ErrNativeSemanticUnsupported) {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, syncErr
			}
			attempt--
			continue
		}
		if retryPrePubRebase && rebaseConflictRetries < maxRebaseCommitRetries && !backenddb.CommitPublicationAccepted(err) && !errors.Is(err, ErrCommitAmbiguous) {
			rebaseConflictRetries++
			var attemptCleanupBuf [4]func()
			attemptCleanups := tx.drainPendingRebaseBatchCleanupsLocked(attemptCleanupBuf[:0])
			guards.unlockCommitMu()
			if len(attemptCleanups) > 0 {
				guards.unlockTxMu()
				attemptCleanups = runAndClearCleanupsSlice(attemptCleanups)
				tx.mu.Lock()
				guards.txMuLocked = true
				if tx.closed {
					return SwapCollectionsResult{}, ErrTxnClosed
				}
				if m.isClosing() {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, backenddb.ErrClosed
				}
				var recErr error
				if pendingCleanups, recErr = guards.reconcileAfterTxUnlock(ctx, pendingCleanups); recErr != nil {
					return SwapCollectionsResult{}, recErr
				}
			}
			if m.isClosing() {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, backenddb.ErrClosed
			}
			if rebaseConflictRetries == rebaseExclusiveUpgradeAttempt {
				// Release shared rebase commit locks first to avoid upgrade deadlock,
				// then acquire exclusive RowLockModeUpdate for guaranteed progress.
				tx.releaseRebaseCommitLocksLocked()
				if acqErr := tx.acquireRebaseLocksForCommitLockedMode(ctx, true); acqErr != nil {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, acqErr
				}
				if m.isClosing() {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, backenddb.ErrClosed
				}
			}
			forceLiveRebaseRead = true
			attempt--
			continue
		}
		if retryForOldDoc {
			var attemptCleanupBuf [4]func()
			attemptCleanups := tx.drainPendingRebaseBatchCleanupsLocked(attemptCleanupBuf[:0])
			guards.unlockCommitMu()
			if len(attemptCleanups) > 0 {
				guards.unlockTxMu()
				attemptCleanups = runAndClearCleanupsSlice(attemptCleanups)
				tx.mu.Lock()
				guards.txMuLocked = true
				if tx.closed {
					return SwapCollectionsResult{}, ErrTxnClosed
				}
				if m.isClosing() {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, backenddb.ErrClosed
				}
				var recErr error
				if pendingCleanups, recErr = guards.reconcileAfterTxUnlock(ctx, pendingCleanups); recErr != nil {
					return SwapCollectionsResult{}, recErr
				}
			}
			if m.isClosing() {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, backenddb.ErrClosed
			}
			forceKeepOldDoc = true
			attempt--
			continue
		}
		if rebaseWaitCh != nil {
			var attemptCleanupBuf [4]func()
			attemptCleanups := tx.drainPendingRebaseBatchCleanupsLocked(attemptCleanupBuf[:0])
			closeCh := tx.ensureCloseChLocked()
			guards.unlockCommitMu()
			guards.unlockTxMu()
			attemptCleanups = runAndClearCleanupsSlice(attemptCleanups)
			var (
				aborted bool
				ctxErr  error
			)
			select {
			case <-rebaseWaitCh:
			case <-closeCh:
				aborted = true
			case <-done:
				ctxErr = ctx.Err()
			}
			tx.mu.Lock()
			guards.txMuLocked = true
			if tx.closed || aborted {
				return SwapCollectionsResult{}, ErrTxnClosed
			}
			if ctxErr != nil {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, ctxErr
			}
			if m.isClosing() {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, backenddb.ErrClosed
			}
			var recErr error
			if pendingCleanups, recErr = guards.reconcileAfterTxUnlock(ctx, pendingCleanups); recErr != nil {
				return SwapCollectionsResult{}, recErr
			}
			attempt--
			continue
		}
		if refusal != nil && attempt+1 < nativeInsertAttempts && !backenddb.CommitPublicationAccepted(err) && !errors.Is(err, ErrCommitAmbiguous) {
			var attemptCleanupBuf [4]func()
			attemptCleanups := tx.drainPendingRebaseBatchCleanupsLocked(attemptCleanupBuf[:0])
			guards.unlockCommitMu()
			if len(attemptCleanups) > 0 {
				guards.unlockTxMu()
				attemptCleanups = runAndClearCleanupsSlice(attemptCleanups)
				tx.mu.Lock()
				guards.txMuLocked = true
				if tx.closed {
					return SwapCollectionsResult{}, ErrTxnClosed
				}
				if m.isClosing() {
					pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
					return SwapCollectionsResult{}, backenddb.ErrClosed
				}
				var recErr error
				if pendingCleanups, recErr = guards.reconcileAfterTxUnlock(ctx, pendingCleanups); recErr != nil {
					return SwapCollectionsResult{}, recErr
				}
			}
			if m.isClosing() {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, backenddb.ErrClosed
			}
			if reliefErr := m.nativeJSON.db.PrepareNativeProjectedGeneration(refusal.pressure); reliefErr != nil {
				pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
				return SwapCollectionsResult{}, joinErrors(err, reliefErr)
			}
			continue
		}
		break
	}

	var swapRes SwapCollectionsResult
	if swapState != nil {
		swapRes = swapState.result
	}

	if err != nil {
		depTicket := tx.elrDepTicket
		if errors.Is(err, ErrTxnConflict) || guards.hasRebases {
			if cur := m.currentELRTicket(); cur > depTicket {
				depTicket = cur
				tx.elrDepTicket = depTicket
			}
		}
		var beforeELRWait func()
		if tx.cold != nil {
			beforeELRWait = tx.cold.testBeforeELRWait
		}
		guards.unlockCommitMu()
		pendingCleanups, _ = tx.closeLockedWithCleanups(false, pendingCleanups)
		guards.unlockTxMu()
		pendingCleanups = runAndClearCleanupsSlice(pendingCleanups)
		if depTicket != 0 {
			if beforeELRWait != nil {
				beforeELRWait()
			}
			if depErr, canceled := m.awaitELRTicketContext(ctx, depTicket); depErr != nil {
				return swapRes, resolveELRWaitError(err, depErr, canceled)
			}
		}
		return swapRes, err
	}

	if !published {
		depTicket := tx.elrDepTicket
		if guards.hasRebases {
			if cur := m.currentELRTicket(); cur > depTicket {
				depTicket = cur
				tx.elrDepTicket = depTicket
			}
		}
		guards.unlockCommitMu()
		var closeErr error
		pendingCleanups, closeErr = tx.closeLockedWithCleanups(false, pendingCleanups)
		guards.unlockTxMu()
		pendingCleanups = runAndClearCleanupsSlice(pendingCleanups)
		if depTicket != 0 {
			if depErr, _ := m.awaitELRTicketContext(ctx, depTicket); depErr != nil {
				return swapRes, depErr
			}
		}
		return swapRes, closeErr
	}

	if !recorded {
		newSeq := m.txnSeq.Add(1)
		tx.recordCommittedKeysLocked(newSeq)
	}
	guards.unlockCommitMu()
	var closeErr error
	pendingCleanups, closeErr = tx.closeLockedWithCleanups(false, pendingCleanups)
	guards.unlockTxMu()
	if closeErr != nil {
		return swapRes, &txnCommittedCleanupError{err: closeErr}
	}
	return swapRes, nil
}

type txnCommittedCleanupError struct {
	err error
}

func (e *txnCommittedCleanupError) Error() string {
	return fmt.Sprintf("collections: transaction committed but cleanup failed: %v", e.err)
}

func (e *txnCommittedCleanupError) Unwrap() error {
	return e.err
}

func (e *txnCommittedCleanupError) CommitPublicationAccepted() bool {
	return true
}

func (tx *Transaction) closeLocked(commitMuHeld bool) error {
	cleanups, err := tx.closeLockedWithCleanups(commitMuHeld, nil)
	runRebaseBatchCleanups(cleanups)
	return err
}

func (tx *Transaction) closeLockedWithCleanups(commitMuHeld bool, cleanups []func()) ([]func(), error) {
	if tx.closed {
		return cleanups, nil
	}
	tx.closed = true
	if tx.cold != nil && tx.cold.closeCh != nil {
		close(tx.cold.closeCh)
		tx.cold.closeCh = nil
	}
	var closeErr error
	// Release any fast-rebase commit entry BEFORE clearColsAndDrainLocked
	// returns collection states and their reusable key arenas to pools, since
	// fast-rebase entries may borrow staged-key arena bytes directly.
	tx.releaseFastRebaseCommitLockLocked()
	// Drain and clear ALL collection states (inline + map), savepoints,
	// borrowed materializers, and row locks BEFORE zeroing and returning
	// tx.hotScratch to txnHotScratchPool.
	cleanups, closeErr = tx.clearColsAndDrainLocked(cleanups)
	tx.stagedWriteHints = nil
	if tx.cold != nil {
		tx.cold.savepoints = nil
		tx.cold.noopRebaseKeys = nil
	}
	closeErr = errors.Join(closeErr, tx.closeBorrowedMaterializersAndDetachLocked(true))
	if tx.nativeCapture != nil {
		closeErr = errors.Join(closeErr, backenddb.ReleaseNativeSemanticCapture(tx.nativeCapture))
		tx.nativeCapture = nil
	}
	if tx.snap != nil {
		closeErr = errors.Join(closeErr, tx.snap.Close())
		tx.snap = nil
	}
	if tx.manager != nil {
		tx.releaseRowLocksLocked()
		advanced, newMin := tx.manager.unregisterActiveTxn(tx)
		remaining := tx.manager.activeTxnCount.Add(-1)
		if remaining == 0 {
			if commitMuHeld {
				tx.manager.resetTxnVersionTrackingLocked()
			} else if tx.manager.txnCommitMu.TryLock() {
				if tx.manager.activeTxnCount.Load() == 0 {
					tx.manager.resetTxnVersionTrackingLocked()
				}
				tx.manager.txnCommitMu.Unlock()
			}
		} else if advanced {
			cs := tx.commitState
			if cs == nil {
				cs = tx.manager.txnCommitShards.Load()
			}
			if cs != nil && cs.totalKeyVer.Load() >= txnKeyVerIncrementalPruneThreshold {
				cs.pruneStaleIncremental(0, newMin)
			}
		}
	} else {
		tx.releaseRowLocksLocked()
	}
	tx.rowLockTable = nil
	tx.commitState = nil
	tx.docCloneSlab = nil
	tx.docCloneSlabOff = 0
	tx.rowLockKeyOff = 0
	retainedRowLockKey := tx.rowLockKeyRetained
	tx.rowLockKeyRetained = false
	if ks := tx.rowLockKeyScratch; ks != nil {
		tx.rowLockKeyScratch = nil
		if !retainedRowLockKey {
			*ks = txnRowLockKeyScratch{}
			txnRowLockKeyScratchPool.Put(ks)
		}
	}
	if hs := tx.hotScratch; hs != nil {
		tx.hotScratch = nil
		if chunks := hs.batchDocChunks; len(chunks) > 0 {
			// Safe even when retainedRowLockKey is true: every tryAcquireCore
			// caller interns row-lock keys via internRowLockKeyLocked or
			// internRowLockKeyIfInDocCloneInlineLocked (which copies out of
			// batchDocChunks into rowLockKeyScratch), so txnRowLockTable never
			// aliases batchDocChunks.
			globalTxnBatchDocChunkPool.putAll(chunks)
			clear(chunks)
		}
		hs.batchDocCur = nil
		hs.batchDocCurOff = 0
		*hs = txnHotScratch{}
		txnHotScratchPool.Put(hs)
	}
	return cleanups, closeErr
}

func (tx *Transaction) returnRowLocksMapLocked() {
	if tx.rowLocks != nil {
		m := tx.rowLocks
		tier := tx.rowLocksPoolTier
		tx.rowLocks = nil
		tx.rowLocksPoolTier = txnRowLocksPoolTierSmall
		switch tier {
		case txnRowLocksPoolTierSmall:
			if len(m) <= txnRowLocksMapPoolMaxLen {
				clear(m)
				txnRowLocksMapPool.Put(m)
			}
		case txnRowLocksPoolTierLarge:
			if len(m) <= txnRowLocksLargeMapPoolMaxLen {
				globalTxnRowLocksLargeMapPool.put(m)
			}
		}
		return
	}
	tx.rowLocksPoolTier = txnRowLocksPoolTierSmall
}

func (tx *Transaction) releaseRowLocksLocked() {
	tx.releaseFastRebaseCommitLockLocked()
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		tx.clearLockedReadCacheLocked(st)
		return true
	})
	if tx.manager == nil {
		tx.returnRowLocksMapLocked()
		if tx.rowLockCounts != nil {
			m := tx.rowLockCounts
			tx.rowLockCounts = nil
			if !tx.rowLockCountsOversized && len(m) <= txnRowLockCountsMapPoolMaxLen {
				clear(m)
				txnRowLockCountsMapPool.Put(m)
			}
		}
		tx.rowLockCountsOversized = false
		tx.hasRowLocks = false
		tx.releaseNonRebaseRowLockFenceLocked()
		return
	}
	if len(tx.rowLocks) > 0 {
		tbl := tx.rowLockTable
		if tbl == nil {
			tbl = tx.manager.txnRowLocks.Load()
		}
		if tbl != nil {
			tbl.clearWait(tx)
			if tbl.releaseAll(tx, tx.rowLocks) {
				tx.rowLockKeyRetained = true
			}
		}
	} else {
		tbl := tx.rowLockTable
		if tbl == nil {
			tbl = tx.manager.txnRowLocks.Load()
		}
		if tbl != nil {
			tbl.clearWait(tx)
		}
	}
	tx.releaseNonRebaseRowLockFenceLocked()
	tx.returnRowLocksMapLocked()
	if tx.rowLockCounts != nil {
		m := tx.rowLockCounts
		tx.rowLockCounts = nil
		if !tx.rowLockCountsOversized && len(m) <= txnRowLockCountsMapPoolMaxLen {
			clear(m)
			txnRowLockCountsMapPool.Put(m)
		}
	}
	tx.rowLockCountsOversized = false
	tx.hasRowLocks = false
}

// AuthorizeRLSBypassForCollection authorizes internal DDL metadata, snapshot,
// and staging operations on table for this transaction ONLY when ctx carries a
// verified AllowBypass principal. Ordinary transactions without an explicit
// authorized DDL call continue to reject RLS collections with ErrRLSMissingPrincipal.
func (tx *Transaction) AuthorizeRLSBypassForCollection(ctx context.Context, table string) error {
	if tx == nil || tx.manager == nil || table == "" {
		return nil
	}
	if !tx.manager.CollectionRLSPolicy(table).Enabled {
		return nil
	}
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return ErrRLSMissingPrincipal
	}
	if !p.AllowBypass {
		return fmt.Errorf("%w: DDL on RLS-enabled table %q requires an AllowBypass principal", ErrRLSDenied, table)
	}
	tx.mu.Lock()
	cold := tx.ensureColdLocked()
	if cold.authorizedRLSBypass == nil {
		cold.authorizedRLSBypass = make(map[string]struct{}, 1)
	}
	cold.authorizedRLSBypass[table] = struct{}{}
	tx.mu.Unlock()
	return nil
}

// AuthorizeScopedRLSBypassForCollection authorizes internal DDL operations on
// an RLS-enabled collection for the duration of the returned release callback,
// without granting unrestricted data-access bypass to later statements in the
// same transaction. Callers must defer the returned release callback and may
// call RetainDDLCommitRLSBypassForCollection once the DDL stages cleanly so
// internal commit processing retains commit-time authorization.
func (tx *Transaction) AuthorizeScopedRLSBypassForCollection(ctx context.Context, table string) (func(), error) {
	if tx == nil || tx.manager == nil || table == "" {
		return func() {}, nil
	}
	if !tx.manager.CollectionRLSPolicy(table).Enabled {
		return func() {}, nil
	}
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return func() {}, ErrRLSMissingPrincipal
	}
	if !p.AllowBypass {
		return func() {}, fmt.Errorf("%w: DDL on RLS-enabled table %q requires an AllowBypass principal", ErrRLSDenied, table)
	}
	tx.mu.Lock()
	cold := tx.ensureColdLocked()
	if cold.scopedDataRLSBypass == nil {
		cold.scopedDataRLSBypass = make(map[string]int, 1)
	}
	cold.scopedDataRLSBypass[table]++
	tx.mu.Unlock()
	var released bool
	return func() {
		tx.mu.Lock()
		if !released {
			released = true
			if tx.cold != nil {
				if n := tx.cold.scopedDataRLSBypass[table]; n <= 1 {
					delete(tx.cold.scopedDataRLSBypass, table)
				} else {
					tx.cold.scopedDataRLSBypass[table] = n - 1
				}
			}
		}
		tx.mu.Unlock()
	}, nil
}

// RetainDDLCommitRLSBypassForCollection records commit-time DDL authorization
// for table after a DDL statement has been authorized and staged. It does NOT
// authorize later user data statements in the same transaction.
func (tx *Transaction) RetainDDLCommitRLSBypassForCollection(ctx context.Context, table string) {
	if tx == nil || tx.manager == nil || table == "" || !tx.manager.CollectionRLSPolicy(table).Enabled {
		return
	}
	p, ok := PrincipalFromContext(ctx)
	if !ok || !p.AllowBypass {
		return
	}
	tx.mu.Lock()
	cold := tx.ensureColdLocked()
	if cold.authorizedDDLCommitRLSBypass == nil {
		cold.authorizedDDLCommitRLSBypass = make(map[string]struct{}, 1)
	}
	cold.authorizedDDLCommitRLSBypass[table] = struct{}{}
	tx.mu.Unlock()
}

// EnterAuthorizedDDLCommitRLSBypass temporarily activates scoped data-access
// bypass for tables already authorized for DDL commit processing, strictly for
// the duration of internal commit-time DDL staging.
func (tx *Transaction) EnterAuthorizedDDLCommitRLSBypass() func() {
	if tx == nil {
		return func() {}
	}
	tx.mu.Lock()
	if tx.cold == nil || len(tx.cold.authorizedDDLCommitRLSBypass) == 0 {
		tx.mu.Unlock()
		return func() {}
	}
	cold := tx.cold
	tables := make([]string, 0, len(cold.authorizedDDLCommitRLSBypass))
	if cold.scopedDataRLSBypass == nil {
		cold.scopedDataRLSBypass = make(map[string]int, len(cold.authorizedDDLCommitRLSBypass))
	}
	for tbl := range cold.authorizedDDLCommitRLSBypass {
		tables = append(tables, tbl)
		cold.scopedDataRLSBypass[tbl]++
	}
	tx.mu.Unlock()
	var released bool
	return func() {
		tx.mu.Lock()
		if !released {
			released = true
			if tx.cold != nil {
				for _, tbl := range tables {
					if n := tx.cold.scopedDataRLSBypass[tbl]; n <= 1 {
						delete(tx.cold.scopedDataRLSBypass, tbl)
					} else {
						tx.cold.scopedDataRLSBypass[tbl] = n - 1
					}
				}
			}
		}
		tx.mu.Unlock()
	}
}

func (tx *Transaction) ensureCollectionLocked(name string) (*txnCollectionState, error) {
	return tx.ensureCollectionWithModeLocked(name, false)
}

func (tx *Transaction) hasRLSBypassLocked(name string) bool {
	if tx.commandWALReplay {
		return true
	}
	if tx.cold == nil {
		return false
	}
	if _, ok := tx.cold.authorizedRLSBypass[name]; ok {
		return true
	}
	if tx.cold.scopedDataRLSBypass[name] > 0 {
		return true
	}
	return false
}

func (tx *Transaction) ensureCollectionWithModeLocked(name string, forRead bool) (*txnCollectionState, error) {
	if tx.manager != nil && tx.manager.CollectionRLSPolicy(name).Enabled {
		if !tx.hasRLSBypassLocked(name) {
			return nil, ErrRLSMissingPrincipal
		}
	}
	if st := tx.lookupColLocked(name); st != nil {
		if st.stagedDropped {
			return nil, ErrCollectionNotFound
		}
		if tx.manager != nil && !tx.hasRLSBypassLocked(name) && (st.meta.RequiresRLS || tx.manager.collectionRequiresUnavailableRLS(st.meta)) {
			return nil, ErrRLSMissingPrincipal
		}
		if !forRead && st.readOnlySnapOnly {
			var (
				col *Collection
				err error
			)
			if tx.commandWALReplay {
				col, err = tx.manager.openCollectionWithCommandWALIntentAndPrivacy(name, nil, true)
				if err == nil && col != nil {
					col.commandWALReplay = true
				}
			} else {
				col, err = tx.manager.OpenCollectionShared(name)
			}
			if err != nil {
				return nil, err
			}
			if tx.manager.nativeJSON != nil {
				liveRead, liveErr := tx.manager.nativeJSON.captureWithPrivateLease(name, nil)
				if liveErr != nil {
					if errors.Is(liveErr, ErrCollectionNotFound) || errors.Is(liveErr, tree.ErrKeyNotFound) {
						return nil, ErrTxnConflict
					}
					return nil, liveErr
				}
				liveInc := uint64(0)
				if liveRead != nil {
					if liveRead.collection != nil {
						liveInc = liveRead.collection.incarnation
					}
					_ = liveRead.Close()
				}
				if liveInc == 0 || st.snapNativeIncarnation == 0 || liveInc != st.snapNativeIncarnation {
					return nil, ErrTxnConflict
				}
				st.nativeIncarnation = liveInc
			} else {
				if col.writeDomain == nil || col.writeDomain.dropped.Load() || st.snapLegacyIncarnation == 0 {
					return nil, ErrTxnConflict
				}
				liveSnap := tx.manager.backingDB().AcquireSnapshot()
				if liveSnap == nil {
					return nil, backenddb.ErrClosed
				}
				liveInc, incErr := loadLegacyCatalogIncarnation(liveSnap, name)
				_ = liveSnap.Close()
				if incErr != nil || liveInc == 0 || liveInc != st.snapLegacyIncarnation {
					return nil, ErrTxnConflict
				}
				st.legacyDomain = col.writeDomain
			}
			st.col = col
			st.readOnlySnapOnly = false
		}
		return st, nil
	}
	var (
		col              *Collection
		err              error
		readOnlySnapOnly bool
	)
	if tx.commandWALReplay {
		col, err = tx.manager.openCollectionWithCommandWALIntentAndPrivacy(name, nil, true)
		if err == nil && col != nil {
			col.commandWALReplay = true
		}
	} else {
		col, err = tx.manager.OpenCollectionShared(name)
	}
	if err != nil {
		if !forRead || tx.commandWALReplay || tx.opts.Isolation == IsolationReadCommitted ||
			(!errors.Is(err, ErrCollectionNotFound) && !errors.Is(err, tree.ErrKeyNotFound)) {
			return nil, err
		}
		readOnlySnapOnly = true
		err = nil
	}
	var (
		view                   *CollectionReadView
		nativeIncarnation      uint64
		snapNativeIncarnation  uint64
		nativeDocGen           uint64
		nativeSchemaHash       [32]byte
		nativeSchemaHashValid  bool
		legacyPrimaryRoot      uint64
		legacyCatalog          *collectionCatalog
		legacyCatalogBaseline  bool
		legacyCatalogHash      [32]byte
		legacyCatalogHashValid bool
		snapLegacyIncarnation  uint64
		legacyDomain           *collectionWriteDomain
		existedInSnap          bool
	)
	if tx.manager.nativeJSON != nil {
		if readOnlySnapOnly {
			if tx.nativeCapture == nil {
				return nil, ErrCollectionNotFound
			}
			v, rErr := tx.manager.nativeJSON.openNativeReadViewFromCapturePooled(tx.nativeCapture, name)
			if rErr != nil {
				if errors.Is(rErr, tree.ErrKeyNotFound) || errors.Is(rErr, ErrCollectionNotFound) {
					return nil, ErrCollectionNotFound
				}
				return nil, rErr
			}
			view = v
			if view != nil && view.nativeRead != nil && tx.manager.collectionRequiresUnavailableRLS(view.nativeRead.meta) {
				_ = view.releasePooled()
				return nil, ErrCollectionNotFound
			}
		} else {
			view, err = col.openNativeReadViewFromCapturePooled(tx.nativeCapture)
			if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
				return nil, err
			}
			if errors.Is(err, tree.ErrKeyNotFound) {
				view = nil
			}
			if view != nil && view.nativeRead != nil && !tx.hasRLSBypassLocked(name) &&
				(view.nativeRead.meta.RequiresRLS || tx.manager.collectionRequiresUnavailableRLS(view.nativeRead.meta)) {
				_ = view.releasePooled()
				return nil, ErrRLSMissingPrincipal
			}
		}
		if view != nil && view.nativeRead != nil && view.nativeRead.collection != nil {
			existedInSnap = true
			snapNativeIncarnation = view.nativeRead.collection.incarnation
			nativeIncarnation = snapNativeIncarnation
			nativeDocGen = view.nativeRead.collection.documentGeneration
			if view.nativeRead.collection.schema != nil {
				nativeSchemaHash, err = view.nativeRead.collection.schema.schemaFingerprint()
				if err != nil {
					_ = view.releasePooled()
					return nil, err
				}
				nativeSchemaHashValid = true
			}
		}
		if !readOnlySnapOnly && nativeIncarnation == 0 {
			// Bind live handle identity ONLY for DML commit routing. Do NOT
			// set existedInSnap or snapNativeIncarnation from the live catalog.
			liveRead, liveErr := tx.manager.nativeJSON.captureWithPrivateLeaseAndRLS(name, nil, tx.hasRLSBypassLocked(name))
			if liveErr != nil {
				if view != nil {
					_ = view.releasePooled()
				}
				if errors.Is(liveErr, ErrCollectionNotFound) || errors.Is(liveErr, tree.ErrKeyNotFound) {
					return nil, ErrTxnConflict
				}
				return nil, liveErr
			}
			if liveRead != nil {
				if liveRead.collection != nil {
					nativeIncarnation = liveRead.collection.incarnation
				}
				_ = liveRead.Close()
			}
			if nativeIncarnation == 0 {
				if view != nil {
					_ = view.releasePooled()
				}
				return nil, ErrTxnConflict
			}
		}
	} else if readOnlySnapOnly {
		if tx.snap == nil {
			return nil, ErrCollectionNotFound
		}
		catalog, catErr := loadCollectionCatalog(tx.snap, name)
		if catErr != nil {
			return nil, catErr
		}
		if catalog == nil {
			return nil, ErrCollectionNotFound
		}
		snapLegacyIncarnation, err = loadLegacyCatalogIncarnation(tx.snap, name)
		if err != nil {
			return nil, err
		}
		if catalog.meta.PrivateStaging || isPrivateStagingIncarnationOnDB(tx.manager.backingDB(), name, snapLegacyIncarnation) || tx.manager.collectionRequiresUnavailableRLS(catalog.meta) {
			return nil, ErrCollectionNotFound
		}
		existedInSnap = true
		legacyPrimaryRoot = catalog.rootID(catalog.primaryRootName)
		legacyCatalog = catalog
		legacyCatalogBaseline = true
		view = newCollectionReadViewAtSnapshot(&Collection{db: tx.manager.backingDB(), name: name, manager: tx.manager}, tx.snap, catalog, false, mappedresource.ScopeCollectionReadView)
	} else {
		legacyDomain = col.writeDomain
		if legacyDomain == nil || legacyDomain.dropped.Load() {
			return nil, ErrTxnConflict
		}
		catalog, err := col.catalogForSnapshotRaw(tx.snap)
		if err != nil {
			return nil, err
		}
		if catalog != nil {
			allowed, privErr := col.allowsLegacyPrivateStagingCatalog(tx.snap, catalog)
			if privErr != nil {
				return nil, privErr
			}
			if !allowed {
				return nil, ErrTxnConflict
			}
			if !tx.hasRLSBypassLocked(name) && (catalog.meta.RequiresRLS || tx.manager.collectionRequiresUnavailableRLS(catalog.meta)) {
				return nil, ErrRLSMissingPrincipal
			}
			existedInSnap = true
			snapLegacyIncarnation, err = loadLegacyCatalogIncarnation(tx.snap, name)
			if err != nil {
				return nil, err
			}
			legacyPrimaryRoot = catalog.rootID(catalog.primaryRootName)
			legacyCatalog = catalog
			legacyCatalogBaseline = true
			view = newCollectionReadViewAtSnapshot(col, tx.snap, catalog, false, mappedresource.ScopeCollectionReadView)
		}
	}
	meta, err := viewMetaReadOnly(view, col)
	if err != nil {
		if view != nil {
			_ = view.releasePooled()
		}
		return nil, err
	}
	if tx.manager.nativeJSON == nil && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		if view != nil {
			_ = view.releasePooled()
		}
		return nil, fmt.Errorf("%w: collection %q uses template-v1 document format not supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	if tx.manager.nativeJSON == nil && (columnStoreWriteEnabled(meta) || meta.Options.ColumnSidecars != nil) {
		if view != nil {
			_ = view.releasePooled()
		}
		return nil, fmt.Errorf("%w: collection %q uses typed storage not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	if columnStoreCanReconstructDocument(meta) || nativeColumnNeedsReconstruct(&meta) {
		if view != nil {
			_ = view.releasePooled()
		}
		return nil, fmt.Errorf("%w: collection %q uses retained columnar storage not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	if (view != nil && view.catalog != nil && len(view.catalog.rootOverlays) > 0) || collectionMetaUsesIndexedOverlayRoots(meta) {
		if view != nil {
			_ = view.releasePooled()
		}
		return nil, fmt.Errorf("%w: collection %q uses buffered indexed overlay roots not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	st := getTxnCollectionState()
	st.name = name
	st.col = col
	st.view = view
	st.meta = meta
	st.origMeta = meta
	st.nativeIncarnation = nativeIncarnation
	st.snapNativeIncarnation = snapNativeIncarnation
	st.nativeDocGen = nativeDocGen
	st.nativeSchemaHash = nativeSchemaHash
	st.nativeSchemaHashValid = nativeSchemaHashValid
	st.legacyPrimaryRoot = legacyPrimaryRoot
	st.legacyCatalog = legacyCatalog
	st.legacyCatalogBaseline = legacyCatalogBaseline
	st.legacyCatalogHash = legacyCatalogHash
	st.legacyCatalogHashValid = legacyCatalogHashValid
	st.snapLegacyIncarnation = snapLegacyIncarnation
	st.snapNonTxnCleanToken = tx.snapNonTxnCleanToken
	if view != nil && view.nativeRead != nil && view.nativeRead.collection != nil {
		st.snapNonTxnDocGen = nativeDocGen
		st.snapNonTxnDocGenSet = true
	}
	st.legacyDomain = legacyDomain
	st.existedInSnap = existedInSnap
	st.readOnlySnapOnly = readOnlySnapOnly
	tx.setColLocked(name, st)
	return st, nil
}

func (tx *Transaction) readFromViewLocked(st *txnCollectionState, id, dst []byte) ([]byte, bool, error) {
	if st.stagedCreated || st.stagedDropped || st.view == nil {
		return dst[:0], false, nil
	}
	if !st.schemaAltered && len(st.lockedReadCache) > 0 && tx.rowLocks != nil {
		docKey := unsafeStringFromBytes(id)
		if span, ok := st.lockedReadCache[docKey]; ok {
			if tx.rowLocks[txnKeyID{collection: st.name, docID: docKey}] == RowLockModeUpdate {
				if st.staged.writesLen() == 0 || !st.staged.hasWriteBytes(id) {
					out := append(dst[:0], st.lockedReadArena[span.start:span.end]...)
					if out == nil {
						out = []byte{}
					}
					return out, true, nil
				}
			}
		}
	}
	return tx.readFromViewUncachedLocked(st, id, dst)
}

func (tx *Transaction) readFromViewUncachedLocked(st *txnCollectionState, id, dst []byte) ([]byte, bool, error) {
	if st.stagedCreated || st.stagedDropped || st.view == nil {
		return dst[:0], false, nil
	}
	if st.view.nativeRead != nil {
		out, _, found, err := st.view.nativeRead.getIntoWithFormat(id, dst)
		if err != nil || !found {
			return dst[:0], false, err
		}
		if out == nil {
			out = []byte{}
		}
		return out, true, nil
	}
	val, found, err := collectionGetAppendAtCatalogRoot(st.view.snapshot, st.view.catalog, st.view.catalog.primaryRootName, id, dst)
	if err != nil || !found {
		return dst[:0], false, err
	}
	if val == nil {
		val = []byte{}
	}
	return val, true, nil
}

func (tx *Transaction) scanViewLocked(st *txnCollectionState, visit func(DocumentRecord) (bool, error)) error {
	return tx.scanViewAfterLocked(st, nil, visit)
}

func (tx *Transaction) scanViewAfterLocked(st *txnCollectionState, afterID []byte, visit func(DocumentRecord) (bool, error)) error {
	if st.stagedCreated || st.stagedDropped || st.view == nil {
		return nil
	}
	if st.view.nativeRead != nil {
		_, err := st.view.nativeRead.scanDocuments(afterID, int(^uint(0)>>1), true, visit)
		return err
	}
	it, err := collectionIteratorAtCatalogRoot(st.view.snapshot, st.view.catalog, st.view.catalog.primaryRootName, afterID, nil, false)
	if err != nil {
		return err
	}
	if it == nil {
		return nil
	}
	defer func() { _ = it.Close() }()
	if len(afterID) > 0 && it.Valid() && bytes.Equal(it.Key(), afterID) {
		it.Next()
	}
	for it.Valid() {
		id := it.Key()
		doc := it.Value()
		cont, cbErr := visit(DocumentRecord{ID: id, Document: doc})
		if cbErr != nil {
			return cbErr
		}
		if !cont {
			return nil
		}
		it.Next()
	}
	return it.Error()
}

func (tx *Transaction) keyExistsLocked(st *txnCollectionState, id []byte) (bool, error) {
	if w, ok := st.staged.getWriteBytes(id); ok {
		return w.op == txnOpPut, nil
	}
	_, found, err := tx.readFromViewLocked(st, id, tx.ensureHotScratchLocked().readBuf[:0])
	return found, err
}

func (tx *Transaction) captureSnapshotBaselineWithDocCapLocked(st *txnCollectionState, key string, found bool, ownedDoc []byte, initCap int) error {
	if st.stagedCreated || st.stagedDropped {
		return nil
	}
	if !st.staged.isAllocated() {
		st.ensureStagedTable(initCap)
	} else if st.staged.hasBaselineString(key) {
		return nil
	}
	var doc []byte
	if found {
		doc = ownedDoc
	}
	if _, err := st.staged.captureBaselineString(key, txnSnapBaseline{
		existed: found,
		baseSeq: tx.startSeq,
		doc:     doc,
	}); err != nil {
		return err
	}
	if st.staged.len() > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	return nil
}

func (tx *Transaction) captureSnapshotBaselineWithDocLocked(st *txnCollectionState, key string, found bool, ownedDoc []byte) error {
	return tx.captureSnapshotBaselineWithDocCapLocked(st, key, found, ownedDoc, tx.stagedWriteHintLocked(st.name, 8))
}

func (tx *Transaction) captureSnapshotBaselineWithKeyCapLocked(st *txnCollectionState, id []byte, key string, initCap int) error {
	if st.stagedCreated || st.stagedDropped {
		return nil
	}
	if st.staged.hasBaselineBytes(id) {
		return nil
	}
	raw, found, err := tx.readFromViewLocked(st, id, tx.ensureHotScratchLocked().readBuf[:0])
	if err != nil {
		return err
	}
	var doc []byte
	if found {
		doc = tx.cloneDocBytesLocked(raw)
	}
	return tx.captureSnapshotBaselineWithDocCapLocked(st, key, found, doc, initCap)
}

func (tx *Transaction) captureSnapshotBaselineCapLocked(st *txnCollectionState, id []byte, initCap int) error {
	if st.stagedCreated || st.stagedDropped {
		return nil
	}
	return tx.captureSnapshotBaselineWithKeyCapLocked(st, id, string(id), initCap)
}

func (tx *Transaction) captureSnapshotBaselineLocked(st *txnCollectionState, id []byte) error {
	return tx.captureSnapshotBaselineCapLocked(st, id, tx.stagedWriteHintLocked(st.name, 8))
}

func (tx *Transaction) recordReadWithKeyLocked(st *txnCollectionState, id []byte, key string) {
	st.ensureReadsMap(4)
	if _, ok := st.reads[key]; !ok {
		st.recordTrackedRead(key)
		if len(st.reads) > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedReads
		}
		// Do not spend a ReserveStagedWrites write-capacity hint on a tracked
		// read; use a small default map capacity instead.
		_ = tx.captureSnapshotBaselineWithKeyCapLocked(st, id, key, 4)
	}
}

func (tx *Transaction) recordReadLocked(st *txnCollectionState, id []byte) {
	tx.recordReadWithKeyLocked(st, id, string(id))
}

func (tx *Transaction) stageWriteLocked(st *txnCollectionState, w txnStagedWrite) error {
	return tx.stageWriteWithKeyLocked(st, unsafeStringFromBytes(w.docID), w)
}

func (tx *Transaction) stageWriteWithKeyLocked(st *txnCollectionState, key string, w txnStagedWrite) error {
	st.ensureStagedTable(tx.stagedWriteHintLocked(st.name, 4))
	if len(st.rebases) > 0 {
		if _, had := st.rebases[key]; had {
			if len(st.rebases) > txnCollectionStatePoolMaxMapLen {
				st.oversizedMaps |= txnStateOversizedRebases
			}
			delete(st.rebases, key)
			tx.rebaseSetSeq++
		}
	}
	idx, _, err := st.staged.upsertEntryString(key)
	if err != nil {
		return err
	}
	e := &st.staged.entries[idx]
	if e.hasWrite {
		prev := e.write
		if prev.rebaseBatch != nil {
			st.indexedRebaseCount--
			tx.rebaseSetSeq++
		}
		if w.op == txnOpPut && w.changeOp == txnChangeOpUpdate {
			if len(prev.priorDocument) > 0 {
				w.priorDocument = prev.priorDocument
			} else if prev.op == txnOpPut && prev.changeOp == txnChangeOpReplace {
				w.changeOp = txnChangeOpReplace
				w.priorDocument = nil
			}
		}
	} else {
		e.hasWrite = true
		st.staged.writeCount++
	}
	e.write = w
	if st.staged.len() > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	}
	st.hasWrites = true
	tx.deleteLockedReadCacheLocked(st, key)
	return nil
}

func (tx *Transaction) hasSerializableScanLocked() bool {
	if tx.opts.Isolation != IsolationSerializable {
		return false
	}
	found := false
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if !st.stagedCreated && !st.stagedDropped && !st.schemaAltered && st.scanned {
			found = true
			return false
		}
		return true
	})
	return found
}

func (tx *Transaction) hasStagedDDLLocked() bool {
	found := false
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered || st.indexAltered {
			found = true
			return false
		}
		return true
	})
	return found
}

func (tx *Transaction) hasAnyReadsLocked() bool {
	found := false
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if len(st.reads) > 0 || (tx.opts.Isolation == IsolationSerializable && st.scanned) {
			found = true
			return false
		}
		return true
	})
	return found
}

func (tx *Transaction) checkCollectionVersionConflictLocked(colName string) bool {
	cs := tx.getCommitState()
	if cs.evictedSeqMax.Load() > tx.startSeq {
		return true
	}
	cs.colVerMu.Lock()
	var conflict bool
	if cs.collectionVer != nil {
		if ver, ok := cs.collectionVer[colName]; ok && ver > tx.startSeq {
			conflict = true
		}
	}
	cs.colVerMu.Unlock()
	return conflict
}

func (tx *Transaction) keyBaseSeqLocked(st *txnCollectionState, docKey string) uint64 {
	if st != nil && st.staged.baselinesLen() > 0 {
		if b, ok := st.staged.getBaselineString(docKey); ok {
			return b.baseSeq
		}
	}
	return tx.startSeq
}

func (tx *Transaction) checkKeyVersionConflictOrWaitFast(colName, docKey string, st *txnCollectionState) (conflict bool, waitCh <-chan struct{}) {
	baseSeq := tx.keyBaseSeqLocked(st, docKey)
	cs := tx.getCommitState()
	// Check inFlightCount / commitSerialized before txnSeq so a writer that has
	// already installed its changes (or reserved the key in-flight, or holds
	// serialized txnCommitMu) forces synchronization instead of taking the
	// lock-free fast path.
	if !cs.hasCommitInFlight() && tx.manager.txnSeq.Load() == baseSeq {
		return false, nil
	}
	tx.manager.txnCommitMu.RLock()
	s := &cs.shards[txnKeyShardIndex(colName, docKey)]
	s.mu.Lock()
	conflict = tx.checkKeyVersionConflictShardLocked(s, colName, docKey, baseSeq)
	if s.inFlight.len() > 0 {
		if slot := s.inFlight.get(colName, docKey); slot != nil {
			waitCh = slot.waitCh()
		}
	}
	if waitCh == nil && s.inFlightRebase.len() > 0 {
		if entry := s.inFlightRebase.get(colName, docKey); entry != nil && entry.refs > 0 {
			waitCh = entry.slot.waitCh()
		}
	}
	s.mu.Unlock()
	tx.manager.txnCommitMu.RUnlock()
	return conflict, waitCh
}

func (tx *Transaction) checkKeyVersionConflictShardLocked(s *txnKeyVerShard, colName, docKey string, baseSeq uint64) bool {
	return tx.checkKeyVersionConflictShardLockedHash(s, txnRebaseInFlightHash(colName, docKey), colName, docKey, baseSeq)
}

func (tx *Transaction) checkKeyVersionConflictShardLockedHash(s *txnKeyVerShard, keyHash uint64, colName, docKey string, baseSeq uint64) bool {
	if s.evictedSeq > baseSeq {
		return true
	}
	if ver, ok := s.keyVersTbl.getHash(keyHash, colName, docKey); ok && ver > baseSeq {
		return true
	}
	return false
}

func (tx *Transaction) checkKeyVersionConflictShardLockedHashHint(s *txnKeyVerShard, keyHash uint64, colName, docKey string, baseSeq uint64, hint *uint32, gen *uint32) bool {
	if hint != nil && gen != nil {
		*hint = 0
		*gen = 0
	}
	if s.evictedSeq > baseSeq {
		return true
	}
	if ver, h, g, ok := s.keyVersTbl.getHashHint(keyHash, colName, docKey); ok {
		if hint != nil && gen != nil {
			*hint = h
			*gen = g
		}
		return ver > baseSeq
	}
	return false
}

func (tx *Transaction) checkKeyVersionConflictLocked(colName, docKey string) bool {
	cs := tx.getCommitState()
	baseSeq := tx.keyBaseSeqLocked(tx.lookupColLocked(colName), docKey)
	s := &cs.shards[txnKeyShardIndex(colName, docKey)]
	s.mu.Lock()
	conflict := tx.checkKeyVersionConflictShardLocked(s, colName, docKey, baseSeq)
	s.mu.Unlock()
	return conflict
}

func (m *CollectionManager) resetTxnVersionTrackingLocked() {
	if cs := m.txnCommitShards.Load(); cs != nil {
		cs.reset()
	}
	if tbl := m.txnRowLocks.Load(); tbl != nil {
		tbl.resetIdleOversized()
		if m.isClosing() && m.txnRowLocks.CompareAndSwap(tbl, nil) {
			tbl.wakeAllAndClear()
		}
	}
}

func (tx *Transaction) pruneOrEvictTxnKeyVerLocked(newSeq uint64) {
	cs := tx.getCommitState()
	minSeq := tx.manager.minActiveTxnSeq(tx)
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		cs.pruneStaleShardLocked(s, minSeq)
		if cs.totalKeyVer.Load() >= txnKeyVerHardMaxEntries && s.entryCount > 0 {
			cs.hardEvictShardLocked(s, i, newSeq, false)
		} else {
			updateShardPruneAtLocked(s)
		}
		cs.markShardDirty(i)
		s.mu.Unlock()
	}
	cs.colVerMu.Lock()
	for col, ver := range cs.collectionVer {
		if ver <= minSeq {
			delete(cs.collectionVer, col)
		}
	}
	if len(cs.collectionVer) >= txnCollectionVerPruneThreshold {
		cs.colVerPruneAt = len(cs.collectionVer) * 2
	} else {
		cs.colVerPruneAt = txnCollectionVerPruneThreshold
	}
	cs.colVerDirty.Store(true)
	cs.colVerMu.Unlock()
}

func (tx *Transaction) recordCommittedKeyInLockedShard(cs *txnCommitShardTable, s *txnKeyVerShard, shardIdx int, heldShardMask uint64, colName, docKey string, newSeq uint64, minSeq *uint64, crossScannedMask *uint64) {
	tx.recordCommittedKeyInLockedShardHash(cs, s, shardIdx, heldShardMask, txnRebaseInFlightHash(colName, docKey), colName, docKey, newSeq, minSeq, crossScannedMask, nil)
}

func (tx *Transaction) recordCommittedKeyInLockedShardHash(
	cs *txnCommitShardTable,
	s *txnKeyVerShard,
	shardIdx int,
	heldShardMask uint64,
	keyHash uint64,
	colName, docKey string,
	newSeq uint64,
	minSeq *uint64,
	crossScannedMask *uint64,
	preReserved *int,
) {
	tx.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, heldShardMask, keyHash, colName, docKey, newSeq, minSeq, crossScannedMask, preReserved, 0, 0)
}

func (tx *Transaction) recordCommittedKeyInLockedShardHashHint(
	cs *txnCommitShardTable,
	s *txnKeyVerShard,
	shardIdx int,
	heldShardMask uint64,
	keyHash uint64,
	colName, docKey string,
	newSeq uint64,
	minSeq *uint64,
	crossScannedMask *uint64,
	preReserved *int,
	keyVerHint uint32,
	keyVerGen uint32,
) {
	if tx.cold != nil && len(tx.cold.noopRebaseKeys) > 0 {
		if tx.isNoopRebaseKeyLocked(txnKeyID{collection: colName, docID: docKey}) {
			return
		}
	}
	if s.keyVersTbl.updateExistingHashHintKey(keyHash, colName, docKey, newSeq, keyVerHint, keyVerGen) {
		return
	}
	if keyHash == 0 {
		keyHash = txnRebaseInFlightHash(colName, docKey)
	}
	if s.keyVersTbl.updateExistingHash(keyHash, colName, docKey, newSeq) {
		return
	}
	cs.markShardDirty(shardIdx)
	shardBit := uint64(1) << uint(shardIdx)
	if s.pruneAt == 0 {
		s.pruneAt = txnKeyVerShardMaxEntries
	}
	if s.entryCount >= s.pruneAt {
		*minSeq = tx.manager.minActiveTxnSeq(tx)
		*crossScannedMask |= shardBit
		cs.pruneStaleShardLocked(s, *minSeq)
		updateShardPruneAtLocked(s)
	}
	var reserved bool
	if preReserved != nil && *preReserved > 0 {
		*preReserved--
		reserved = true
	} else {
		reserved = cs.tryReserveKeyVerSlot()
	}
	if !reserved {
		*minSeq = tx.manager.minActiveTxnSeq(tx)
		if *crossScannedMask&shardBit == 0 {
			*crossScannedMask |= shardBit
			deleted := cs.pruneStaleShardLocked(s, *minSeq)
			if deleted > 0 {
				updateShardPruneAtLocked(s)
				reserved = cs.tryReserveKeyVerSlot()
			}
		}
		for !reserved {
			if cs.reclaimStaleAcrossShards(heldShardMask, shardIdx, *minSeq, crossScannedMask) == 0 {
				break
			}
			reserved = cs.tryReserveKeyVerSlot()
		}
	}
	if !reserved {
		if s.entryCount > 0 {
			_, reserved = cs.hardEvictShardLocked(s, shardIdx, newSeq, true)
		} else {
			_, reserved = cs.hardEvictOtherShard(heldShardMask, shardIdx, newSeq, true)
			if !reserved {
				cs.hardEvictShardLocked(s, shardIdx, newSeq, false)
			}
		}
	}
	if !reserved {
		return
	}
	if tx.manager != nil {
		if nSlots := len(s.keyVersTbl.slots); nSlots >= txnKeyVerShardMaxEntries*2 &&
			(s.keyVersTbl.count+1)*10 >= nSlots*6 &&
			*crossScannedMask&shardBit == 0 &&
			s.pruneGrowSkipCap != nSlots {
			*minSeq = tx.manager.minActiveTxnSeq(tx)
			if s.minVer == 0 || *minSeq >= s.minVer {
				*crossScannedMask |= shardBit
				deleted := cs.pruneStaleShardLocked(s, *minSeq)
				updateShardPruneAtLocked(s)
				// Require meaningful headroom reclaimed (>= 12.5% of table
				// capacity) before allowing another prune-before-grow scan at
				// this same table size; otherwise consecutive single-key
				// commits near 60% repeatedly full-scan all slots.
				if s.entryCount > 0 && deleted < nSlots/8 {
					s.pruneGrowSkipCap = nSlots
					s.pruneGrowFreed = deleted
				} else {
					s.clearPruneGrowSkipLocked()
				}
			}
		}
	}
	ownedDocID := s.internDocIDLocked(docKey)
	prevCap := len(s.keyVersTbl.slots)
	inserted := s.keyVersTbl.insertOwnedHash(keyHash, colName, ownedDocID, newSeq)
	if len(s.keyVersTbl.slots) != prevCap {
		s.clearPruneGrowSkipLocked()
	}
	if !inserted {
		cs.totalKeyVer.Add(-1)
		if newSeq > s.evictedSeq {
			s.evictedSeq = newSeq
			s.bumpChangeSeqLocked()
		}
		cs.recordEvictedSeq(newSeq)
		return
	}
	s.entryCount = s.keyVersTbl.count
	if newSeq > 0 && (s.minVer == 0 || newSeq < s.minVer) {
		s.setMinVerLocked(newSeq)
	}
	s.recordInsertedSeqForPruneLocked(newSeq)
	if s.entryCount > s.peakEntries {
		s.peakEntries = s.entryCount
	}
}

func (tx *Transaction) recordCommittedKeysIntoLockedShards(cs *txnCommitShardTable, heldShardMask uint64, newSeq uint64) {
	// If every other active transaction already has minTrackedSeq >= newSeq
	// (and newSeq was already bumped in m.txnSeq before minActiveTxnSeq
	// scanned the sharded active-txn pendingSeq/minSeq state, so every future
	// BeginTransaction will read startSeq >= newSeq), no active or future
	// transaction can ever observe ver > baseSeq for newSeq.
	minSeq := tx.manager.minActiveTxnSeq(tx)
	if minSeq >= newSeq {
		return
	}
	// Track shards already scanned for stale entries during this recording pass
	// so multi-key commits at a live-pinned global cap scan each shard at most
	// once rather than O(keys * shards).
	var crossScannedMask uint64
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(colName, st) {
			return true
		}
		if !st.hasWrites || st.staged.writesLen() == 0 {
			return true
		}
		st.staged.forEachWrite(func(docKey string, _ txnStagedWrite) bool {
			shardIdx := txnKeyShardIndex(colName, docKey)
			s := &cs.shards[shardIdx]
			tx.recordCommittedKeyInLockedShard(cs, s, shardIdx, heldShardMask, colName, docKey, newSeq, &minSeq, &crossScannedMask)
			return true
		})
		return true
	})
	for m := heldShardMask; m != 0; m &= m - 1 {
		cs.shards[bits.TrailingZeros64(m)].bumpChangeSeqLocked()
	}
}

func (tx *Transaction) recordCommittedCollectionsLocked(cs *txnCommitShardTable, newSeq uint64) {
	if cs.collectionVer == nil {
		cs.collectionVer = make(map[string]uint64, 16)
	}
	if cs.colVerPruneAt == 0 {
		cs.colVerPruneAt = txnCollectionVerPruneThreshold
	}
	if len(cs.collectionVer) >= cs.colVerPruneAt {
		minSeq := tx.manager.minActiveTxnSeq(tx)
		for col, ver := range cs.collectionVer {
			if ver <= minSeq {
				delete(cs.collectionVer, col)
			}
		}
		if len(cs.collectionVer) >= txnCollectionVerPruneThreshold {
			cs.colVerPruneAt = len(cs.collectionVer) * 2
		} else {
			cs.colVerPruneAt = txnCollectionVerPruneThreshold
		}
	}
	wroteCol := false
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(colName, st) {
			if newSeq > cs.collectionVer[colName] {
				cs.collectionVer[colName] = newSeq
			}
			wroteCol = true
			return true
		}
		if st.hasWrites && st.staged.writesLen() > 0 {
			wroteAny := false
			st.staged.forEachWrite(func(docKey string, _ txnStagedWrite) bool {
				if tx.isNoopRebaseKeyLocked(txnKeyID{collection: colName, docID: docKey}) {
					return true
				}
				wroteAny = true
				return false
			})
			if wroteAny {
				if newSeq > cs.collectionVer[colName] {
					cs.collectionVer[colName] = newSeq
				}
				wroteCol = true
			}
		}
		return true
	})
	if wroteCol {
		cs.colVerDirty.Store(true)
	}
}

func (tx *Transaction) recordCommittedKeysLocked(newSeq uint64) {
	m := tx.manager
	// If no other transaction is active, no transaction can observe an older
	// startSeq, so we do not need to retain key versions.
	if m.activeTxnCount.Load() <= 1 {
		return
	}
	cs := tx.getCommitState()
	var writeShardMask uint64
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(colName, st) {
			return true
		}
		if !st.hasWrites || st.staged.writesLen() == 0 {
			return true
		}
		st.staged.forEachWrite(func(docKey string, _ txnStagedWrite) bool {
			if tx.isNoopRebaseKeyLocked(txnKeyID{collection: colName, docID: docKey}) {
				return true
			}
			writeShardMask |= uint64(1) << uint(txnKeyShardIndex(colName, docKey))
			return true
		})
		return true
	})
	if writeShardMask != 0 {
		cs.lockShardMask(writeShardMask)
		tx.recordCommittedKeysIntoLockedShards(cs, writeShardMask, newSeq)
		cs.unlockShardMask(writeShardMask)
	}
	cs.colVerMu.Lock()
	tx.recordCommittedCollectionsLocked(cs, newSeq)
	cs.colVerMu.Unlock()
	if cs.totalKeyVer.Load() >= txnKeyVerIncrementalPruneThreshold {
		cs.pruneStaleIncremental(0, m.minActiveTxnSeq(tx))
	}
}

func (tx *Transaction) validateReadOnlyConflictsLocked() error {
	m := tx.manager
	if m.isClosing() {
		return backenddb.ErrClosed
	}
	colNames := make([]string, 0, tx.colCountLocked())
	var conflictErr error
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		checkScan := tx.opts.Isolation == IsolationSerializable && st.scanned
		if len(st.reads) == 0 && !checkScan {
			return true
		}
		colNames = append(colNames, colName)
		if checkScan && tx.checkCollectionVersionConflictLocked(colName) {
			conflictErr = ErrTxnConflict
			return false
		}
		for docKey := range st.reads {
			if tx.checkKeyVersionConflictLocked(colName, docKey) {
				conflictErr = ErrTxnConflict
				return false
			}
		}
		return true
	})
	if conflictErr != nil {
		return conflictErr
	}
	if len(colNames) == 0 {
		return nil
	}
	sort.Strings(colNames)

	if m.nativeJSON != nil {
		// Internal read-only conflict validation on already-authorized
		// transaction collections admits RequiresRLS while keeping public
		// NativeJSONManager.Begin fail-closed.
		ntx, err := m.nativeJSON.begin(colNames[0], colNames[1:], false, false, nil, false, true)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
				return ErrTxnConflict
			}
			return err
		}
		defer func() { _ = ntx.Close() }()

		for i := range ntx.bindings {
			b := &ntx.bindings[i]
			st := tx.lookupColLocked(b.name)
			if st == nil || st.nativeIncarnation == 0 || b.incarnation != st.nativeIncarnation {
				return ErrTxnConflict
			}
			if tx.opts.Isolation == IsolationSerializable && st.scanned {
				if b.probe.collection == nil || b.probe.collection.documentGeneration != st.nativeDocGen {
					return ErrTxnConflict
				}
			}
		}
		hs := tx.ensureHotScratchLocked()
		liveDocBuf := hs.readBuf[:0]
		docIDBuf := hs.docIDBuf[:0]
		for _, colName := range colNames {
			st := tx.lookupColLocked(colName)
			for docKey := range st.reads {
				docIDBuf = append(docIDBuf[:0], docKey...)
				liveDoc, err := ntx.GetFromInto(colName, docIDBuf, liveDocBuf[:0])
				if err != nil {
					if errors.Is(err, tree.ErrKeyNotFound) {
						liveDoc = nil
					} else {
						return err
					}
				} else if cap(liveDoc) > cap(liveDocBuf) {
					liveDocBuf = liveDoc
				}
				b, _ := st.staged.getBaselineString(docKey)
				if b.existed != (liveDoc != nil) || (b.existed && !bytes.Equal(b.doc, liveDoc)) {
					return ErrTxnConflict
				}
			}
		}
		return nil
	}

	for _, colName := range colNames {
		st := tx.lookupColLocked(colName)
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(colName) != domain {
			return ErrTxnConflict
		}
		if err := retryOrderedRootPublishConflict(st.col.flushBufferedWrites); err != nil {
			if domain.dropped.Load() || m.existingWriteDomainForCollection(colName) != domain {
				return ErrTxnConflict
			}
			return err
		}
	}
	liveSnap := m.db.AcquireSnapshot()
	if liveSnap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = liveSnap.Close() }()

	for _, colName := range colNames {
		st := tx.lookupColLocked(colName)
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(colName) != domain {
			return ErrTxnConflict
		}
		cat, err := st.col.catalogForSnapshot(liveSnap)
		if err != nil {
			return err
		}
		if cat == nil {
			return ErrTxnConflict
		}
		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			var snapPrimaryRoot uint64
			if st.view != nil && st.view.catalog != nil {
				snapPrimaryRoot = st.view.catalog.rootID(st.view.catalog.primaryRootName)
			}
			if cat.rootID(cat.primaryRootName) != snapPrimaryRoot {
				return ErrTxnConflict
			}
		}
		for docKey := range st.reads {
			var (
				liveDoc   []byte
				liveFound bool
			)
			if cat != nil {
				liveDoc, liveFound, err = collectionGetAppendAtCatalogRoot(liveSnap, cat, cat.primaryRootName, []byte(docKey), nil)
				if err != nil {
					return err
				}
			}
			b, _ := st.staged.getBaselineString(docKey)
			if b.existed != liveFound || (b.existed && !bytes.Equal(b.doc, liveDoc)) {
				return ErrTxnConflict
			}
		}
	}
	return nil
}

type txnNativeColBatch struct {
	colName         string
	insertIDs       [][]byte
	insertDocs      [][]byte
	replaceIDs      [][]byte
	replaceDocs     [][]byte
	rebaseKeys      []string
	rebaseEntryIdxs []int32
	deleteIDs       [][]byte
}

const (
	txnNativeCommitPrepLinearBoundLimit = 8
	txnNativeCommitPrepPoolMaxCap       = 16384
	txnNativeCommitPrepPoolMaxCols      = 64
)

type txnShardKeyOp struct {
	colName          string
	docKey           string
	baseSeq          uint64
	hash             uint64
	keyVerHint       uint32
	keyVerGen        uint32
	shardIdx         uint8
	isWrite          bool
	isRebase         bool
	allowRebaseShare bool
	inFlightHint     uint32
}

type txnNativeCommitPrep struct {
	writeColNames       []string
	boundColNames       []string
	boundCols           map[string]struct{} // nil when len(boundColNames) <= txnNativeCommitPrepLinearBoundLimit
	pooledBoundCols     map[string]struct{}
	batches             []txnNativeColBatch
	sortedItems         []txnStagedSortItem
	lastSortComparisons int

	// Transient per-attempt commitNativeLocked hook/cleanup state. Always reset
	// on attempt entry/exit and before pool return so no references leak.
	hookTx               *Transaction
	hookManager          *CollectionManager
	hookCS               *txnCommitShardTable
	hookInFlightSlot     *txnInFlightSlot
	hookShardOpsRaw      []txnShardKeyOp
	hookShardOps         []txnShardKeyOp
	hookMergedIDs        [][]byte
	hookMergedDocs       [][]byte
	hookWaveRebase       []nativeWaveRebaseEntry
	hookWaveWasFast      []bool
	hookWaveFastFlags    []uint32
	hookWaveBatchWraps   []txnWaveRebaseBatchWrap
	hookDirtyRebaseKeys  map[txnKeyID]struct{}
	hookShardStart       [txnKeyVerShards]int
	hookShardEnd         [txnKeyVerShards]int
	hookShardChangeSeq   [txnKeyVerShards]uint64
	hookSeenInStep1Mask  uint64
	hookReservedKeys     []txnKeyID // retained for collections/w20_txn_commit_pools_test.go; unused by commitNativeLocked
	hookRebaseKeys       []txnKeyID // retained alongside hookReservedKeys; unused by commitNativeLocked
	hookReservedCols     []string
	hookReservedKeysBuf  [4]txnKeyID
	hookRebaseKeysBuf    [4]txnKeyID
	hookReservedColsBuf  [2]string
	hookWriteShardMask   uint64
	hookRebaseShardMask  uint64
	hookRecorded         bool
	hookCommitMuHeld     bool
	hookCommitMuUnlocked bool
	hookConcurrentNative bool
	hookInFlightActive   bool
	hookInFlightReleased bool
	hookCSActive         bool
	hookCSCaptured       bool
	hookCSExclusive      bool
	hookCSExited         bool
	hookSeqFenceLocked   bool
	hookAssignedSeq      uint64
	hookLogicalInstalled bool
	hookELREarlyRelease  bool
	hookWantBeforeDur    bool

	// Cached bound method values (initialized once per pooled struct, never cleared).
	beforeLogicalInstallFn func()
	afterLogicalInstallFn  func(bool)

	// Pooled commit-time batched live-read scratch (reused across commits).
	pendingLiveItems []txnPendingLiveReadItem
	pendingLiveIDs   [][]byte
}

type txnWaveRebaseBatchWrap struct {
	orig          *txnRebaseBatchHandle
	wrap          txnRebaseBatchHandle
	fastFlagByIdx map[int]*uint32
}

type txnPendingLiveReadItem struct {
	docKey   string
	docID    []byte
	w        txnStagedWrite
	b        txnSnapBaseline
	rebaseFn TxnReadCommittedRebaseFunc
	isRebase bool
}

func (p *txnNativeCommitPrep) resetHookState() {
	if p == nil {
		return
	}
	if p.hookReservedKeys != nil {
		rk := p.hookReservedKeys
		p.hookReservedKeys = nil
		if cap(rk) >= txnKeyIDSlicePoolMinCap && cap(rk) <= txnKeyIDSlicePoolMaxCap {
			globalTxnKeyIDSlicePool.put(rk)
		}
	}
	if p.hookRebaseKeys != nil {
		rk := p.hookRebaseKeys
		p.hookRebaseKeys = nil
		if cap(rk) >= txnKeyIDSlicePoolMinCap && cap(rk) <= txnKeyIDSlicePoolMaxCap {
			globalTxnKeyIDSlicePool.put(rk)
		}
	}
	if len(p.hookReservedCols) > 0 {
		clear(p.hookReservedCols)
	}
	p.hookReservedCols = nil
	if cap(p.hookShardOpsRaw) > txnNativeCommitPrepPoolMaxCap {
		p.hookShardOpsRaw = nil
	} else {
		if len(p.hookShardOpsRaw) > 0 {
			clear(p.hookShardOpsRaw)
		}
		p.hookShardOpsRaw = p.hookShardOpsRaw[:0]
	}
	if cap(p.hookShardOps) > txnNativeCommitPrepPoolMaxCap {
		p.hookShardOps = nil
	} else {
		if len(p.hookShardOps) > 0 {
			clear(p.hookShardOps)
		}
		p.hookShardOps = p.hookShardOps[:0]
	}
	p.hookMergedIDs = resetPooledByteSlices(p.hookMergedIDs, txnNativeCommitPrepPoolMaxCap)
	p.hookMergedDocs = resetPooledByteSlices(p.hookMergedDocs, txnNativeCommitPrepPoolMaxCap)
	if p.pendingLiveItems != nil {
		if cap(p.pendingLiveItems) > txnNativeCommitPrepPoolMaxCap {
			p.pendingLiveItems = nil
		} else {
			if len(p.pendingLiveItems) > 0 {
				clear(p.pendingLiveItems)
			}
			p.pendingLiveItems = p.pendingLiveItems[:0]
		}
	}
	p.pendingLiveIDs = resetPooledByteSlices(p.pendingLiveIDs, txnNativeCommitPrepPoolMaxCap)
	if p.hookWaveRebase != nil {
		if cap(p.hookWaveRebase) > txnNativeCommitPrepPoolMaxCap {
			p.hookWaveRebase = nil
		} else {
			if len(p.hookWaveRebase) > 0 {
				clear(p.hookWaveRebase)
			}
			p.hookWaveRebase = p.hookWaveRebase[:0]
		}
	}
	if p.hookWaveWasFast != nil {
		if cap(p.hookWaveWasFast) > txnNativeCommitPrepPoolMaxCap {
			p.hookWaveWasFast = nil
		} else {
			p.hookWaveWasFast = p.hookWaveWasFast[:0]
		}
	}
	if p.hookWaveFastFlags != nil {
		if cap(p.hookWaveFastFlags) > txnNativeCommitPrepPoolMaxCap {
			p.hookWaveFastFlags = nil
		} else {
			p.hookWaveFastFlags = p.hookWaveFastFlags[:0]
		}
	}
	if p.hookWaveBatchWraps != nil {
		for i := range p.hookWaveBatchWraps {
			w := &p.hookWaveBatchWraps[i]
			w.orig = nil
			w.wrap = txnRebaseBatchHandle{}
			if w.fastFlagByIdx != nil {
				if len(w.fastFlagByIdx) > txnNativeCommitPrepPoolMaxCap {
					w.fastFlagByIdx = nil
				} else {
					clear(w.fastFlagByIdx)
				}
			}
		}
		if cap(p.hookWaveBatchWraps) > txnNativeCommitPrepPoolMaxCap {
			p.hookWaveBatchWraps = nil
		} else {
			p.hookWaveBatchWraps = p.hookWaveBatchWraps[:0]
		}
	}
	if p.hookDirtyRebaseKeys != nil {
		if len(p.hookDirtyRebaseKeys) > txnNativeCommitPrepPoolMaxCap {
			p.hookDirtyRebaseKeys = nil
		} else {
			clear(p.hookDirtyRebaseKeys)
		}
	}
	clear(p.hookShardStart[:])
	clear(p.hookShardEnd[:])
	clear(p.hookShardChangeSeq[:])
	p.hookSeenInStep1Mask = 0
	clear(p.hookReservedKeysBuf[:])
	clear(p.hookRebaseKeysBuf[:])
	clear(p.hookReservedColsBuf[:])
	p.hookTx = nil
	p.hookManager = nil
	p.hookCS = nil
	p.hookInFlightSlot = nil
	p.hookWriteShardMask = 0
	p.hookRebaseShardMask = 0
	p.hookRecorded = false
	p.hookCommitMuHeld = false
	p.hookCommitMuUnlocked = false
	p.hookConcurrentNative = false
	p.hookInFlightActive = false
	p.hookInFlightReleased = false
	p.hookCSActive = false
	p.hookCSCaptured = false
	p.hookCSExclusive = false
	p.hookCSExited = false
	p.hookSeqFenceLocked = false
	p.hookAssignedSeq = 0
	p.hookLogicalInstalled = false
	p.hookELREarlyRelease = false
	p.hookWantBeforeDur = false
}

func (p *txnNativeCommitPrep) unlockSeqFence() {
	if p.hookSeqFenceLocked {
		p.hookSeqFenceLocked = false
		p.hookCS.nativeSeqFence.Unlock()
	}
}

func (p *txnNativeCommitPrep) exitCS() {
	if p.hookCSActive && !p.hookCSExited {
		p.hookCSExited = true
		p.hookManager.exitChangeStreamCommit(p.hookCSExclusive)
	}
}

func (p *txnNativeCommitPrep) finishInFlight(shouldRecord bool, preAssignedSeq uint64) {
	if !p.hookInFlightActive || p.hookInFlightReleased {
		return
	}
	p.hookInFlightReleased = true
	m := p.hookManager
	cs := p.hookCS
	tx := p.hookTx
	writeShardMask := p.hookWriteShardMask
	rebaseShardMask := p.hookRebaseShardMask
	combinedMask := writeShardMask | rebaseShardMask
	m.txnCommitMu.RLock()
	var (
		recordedNow bool
		newSeq      uint64
	)
	if combinedMask != 0 {
		if shouldRecord && !p.hookRecorded {
			p.hookRecorded = true
			recordedNow = true
			if preAssignedSeq != 0 {
				newSeq = preAssignedSeq
			} else {
				newSeq = m.txnSeq.Add(1)
			}
		}
		recordKeys := recordedNow && m.activeTxnCount.Load() > 1
		var minSeq uint64
		if recordKeys {
			minSeq = m.minActiveTxnSeq(tx)
			if minSeq >= newSeq {
				recordKeys = false
			}
		}
		var (
			crossScannedMask uint64
			toReleaseBuf     [32]*txnRebaseInFlightEntry
			toReleaseRebase  = toReleaseBuf[:0]
			preReserved      int
		)
		if recordKeys && len(p.hookShardOps) > 0 {
			preReserved = cs.tryReserveKeyVerSlots(len(p.hookShardOps))
			if preReserved > 0 {
				defer func() {
					if preReserved > 0 {
						cs.totalKeyVer.Add(-int64(preReserved))
					}
				}()
			}
		}
		// Lock 1 shard at a time (staggered starting shard to avoid 64-shard
		// lockstep convoys) instead of holding all touched shards
		// simultaneously — keeps keyVer publish + inFlight removal atomic per
		// shard.
		startShard := int(txnActiveShardIndex(tx))
		for rot := bits.RotateLeft64(combinedMask, -startShard); rot != 0; rot &= rot - 1 {
			idx := (startShard + bits.TrailingZeros64(rot)) & (txnKeyVerShards - 1)
			s := &cs.shards[idx]
			ops := p.hookShardOps[p.hookShardStart[idx]:p.hookShardEnd[idx]]
			s.mu.Lock()
			for i := range ops {
				op := &ops[i]
				if !op.isWrite {
					continue
				}
				if recordKeys {
					tx.recordCommittedKeyInLockedShardHashHint(cs, s, idx, uint64(1)<<uint(idx), op.hash, op.colName, op.docKey, newSeq, &minSeq, &crossScannedMask, &preReserved, op.keyVerHint, op.keyVerGen)
				}
				if op.allowRebaseShare {
					if entry := s.inFlightRebase.decOrDeleteHashHint(op.hash, op.colName, op.docKey, op.inFlightHint); entry != nil {
						toReleaseRebase = append(toReleaseRebase, entry)
					}
				} else {
					s.inFlight.delHashHint(op.hash, op.colName, op.docKey, op.inFlightHint)
				}
			}
			if recordKeys {
				s.bumpChangeSeqLocked()
			}
			s.mu.Unlock()
		}
		if preReserved > 0 {
			cs.totalKeyVer.Add(-int64(preReserved))
			preReserved = 0
		}
		for _, entry := range toReleaseRebase {
			releaseTxnRebaseInFlightEntry(entry)
		}
	} else if shouldRecord && !p.hookRecorded {
		p.hookRecorded = true
		recordedNow = true
		if preAssignedSeq != 0 {
			newSeq = preAssignedSeq
		} else {
			newSeq = m.txnSeq.Add(1)
		}
	}
	cs.colVerMu.Lock()
	if recordedNow && m.activeTxnCount.Load() > 1 {
		tx.recordCommittedCollectionsLocked(cs, newSeq)
	}
	for _, colName := range p.hookReservedCols {
		if n := cs.inFlightCols[colName]; n <= 1 {
			delete(cs.inFlightCols, colName)
		} else {
			cs.inFlightCols[colName] = n - 1
		}
	}
	cs.colVerMu.Unlock()
	cs.inFlightCount.Add(-1)
	if p.hookInFlightSlot != nil {
		p.hookInFlightSlot.close()
	}
	m.txnCommitMu.RUnlock()
	if recordedNow && cs.totalKeyVer.Load() >= txnKeyVerIncrementalPruneThreshold {
		cs.pruneStaleIncremental(0, m.minActiveTxnSeq(tx))
	}
}

func (p *txnNativeCommitPrep) beforeLogicalInstallHook() {
	p.hookCS.nativeSeqFence.Lock()
	p.hookSeqFenceLocked = true
}

func (p *txnNativeCommitPrep) afterLogicalInstallHook(installed bool) {
	if installed {
		p.hookLogicalInstalled = true
		if p.hookTx.cold != nil && p.hookTx.cold.testBeforeNativeSeqBump != nil {
			p.hookTx.cold.testBeforeNativeSeqBump()
		}
		if p.hookAssignedSeq == 0 {
			p.hookAssignedSeq = p.hookManager.txnSeq.Add(1)
		}
	}
	p.unlockSeqFence()
}

func (p *txnNativeCommitPrep) wantsBeforeDurableWait() bool {
	return p.hookWantBeforeDur
}

func (p *txnNativeCommitPrep) afterCommitNativeFallbackHook(installed bool) {
	if !p.hookConcurrentNative {
		if installed {
			p.hookLogicalInstalled = true
		}
		return
	}
	if installed {
		p.hookLogicalInstalled = true
		if p.hookAssignedSeq == 0 {
			if !p.hookSeqFenceLocked {
				p.hookCS.nativeSeqFence.Lock()
				p.hookSeqFenceLocked = true
			}
			if p.hookTx.cold != nil && p.hookTx.cold.testBeforeNativeSeqBump != nil {
				p.hookTx.cold.testBeforeNativeSeqBump()
			}
			p.hookAssignedSeq = p.hookManager.txnSeq.Add(1)
		}
	}
	p.unlockSeqFence()
}

func (p *txnNativeCommitPrep) beforeDurableWaitHook(installed bool) {
	if !installed {
		return
	}
	if p.hookConcurrentNative {
		p.hookLogicalInstalled = true
		if p.hookAssignedSeq == 0 {
			if p.hookTx.cold != nil && p.hookTx.cold.testBeforeNativeSeqBump != nil {
				p.hookTx.cold.testBeforeNativeSeqBump()
			}
			p.hookAssignedSeq = p.hookManager.txnSeq.Add(1)
		}
		p.unlockSeqFence()
		// When change streams were inactive at commit entry (!csCaptured),
		// logical cut installation is already visible to any future Watch
		// baseline, so release changeStreamCommitMu.RLock() BEFORE
		// finishInFlight reacquires m.txnCommitMu.RLock() (and before WAL
		// durability wait). This preserves strict global lock order
		// (txnCommitMu -> changeStreamCommitMu -> writeMu -> writerMu ->
		// nativeSeqFence -> cutMu) and prevents a 3-way deadlock with Watch
		// (changeStreamCommitMu.Lock) and serialized/mixed-DDL commits
		// (txnCommitMu.Lock -> changeStreamCommitMu.RLock).
		if !p.hookCSCaptured {
			p.exitCS()
		}
		if p.hookELREarlyRelease {
			// General MVCC Early Lock Release (ELR): once tx1's WAL frame is
			// appended (ticket1 assigned) and its COW cut is logically installed,
			// publish committed key versions and clear in-flight reservations
			// under m.txnCommitMu via finishInFlight, and ONLY AFTER
			// m.txnCommitMu is released, release tx.rowLocks so lock order never
			// nests m.txnCommitMu and txnRowLockShard.mu.
			p.finishInFlight(true, p.hookAssignedSeq)
			p.hookTx.releaseRowLocksLocked()
		}
		return
	}
	p.hookLogicalInstalled = true
	if !p.hookRecorded {
		p.hookRecorded = true
		newSeq := p.hookManager.txnSeq.Add(1)
		p.hookTx.recordCommittedKeysLocked(newSeq)
	}
	p.exitCS()
	if p.hookCommitMuHeld && !p.hookCommitMuUnlocked {
		p.hookCommitMuUnlocked = true
		p.hookCS.commitSerialized.Store(false)
		p.hookManager.txnCommitMu.Unlock()
	}
}

func (p *txnNativeCommitPrep) hasBoundCol(name string) bool {
	if p == nil {
		return false
	}
	if p.boundCols != nil {
		_, ok := p.boundCols[name]
		return ok
	}
	for _, c := range p.boundColNames {
		if c == name {
			return true
		}
	}
	return false
}

var txnNativeCommitPrepPool = sync.Pool{
	New: func() any {
		return &txnNativeCommitPrep{}
	},
}

func getNativeCommitPrep() *txnNativeCommitPrep {
	return txnNativeCommitPrepPool.Get().(*txnNativeCommitPrep)
}

func resetPooledByteSlices(s [][]byte, maxCap int) [][]byte {
	if s == nil {
		return nil
	}
	clear(s)
	if cap(s) > maxCap {
		return nil
	}
	return s[:0]
}

func resetPooledStrings(s []string, maxCap int) []string {
	if s == nil {
		return nil
	}
	clear(s)
	if cap(s) > maxCap {
		return nil
	}
	return s[:0]
}

func releaseNativeCommitPrep(prep *txnNativeCommitPrep) {
	if prep == nil {
		return
	}
	prep.resetHookState()
	prep.writeColNames = resetPooledStrings(prep.writeColNames, txnNativeCommitPrepPoolMaxCols)
	prep.boundColNames = resetPooledStrings(prep.boundColNames, txnNativeCommitPrepPoolMaxCols)
	if prep.sortedItems != nil {
		if cap(prep.sortedItems) > txnNativeCommitPrepPoolMaxCap {
			prep.sortedItems = nil
		} else {
			prep.sortedItems = prep.sortedItems[:0]
		}
	}
	prep.lastSortComparisons = 0
	if prep.boundCols != nil {
		if len(prep.boundCols) <= txnNativeCommitPrepPoolMaxCols {
			clear(prep.boundCols)
			prep.pooledBoundCols = prep.boundCols
		} else {
			prep.pooledBoundCols = nil
		}
		prep.boundCols = nil
	}
	for i := range prep.batches {
		b := &prep.batches[i]
		b.colName = ""
		b.insertIDs = resetPooledByteSlices(b.insertIDs, txnNativeCommitPrepPoolMaxCap)
		b.insertDocs = resetPooledByteSlices(b.insertDocs, txnNativeCommitPrepPoolMaxCap)
		b.replaceIDs = resetPooledByteSlices(b.replaceIDs, txnNativeCommitPrepPoolMaxCap)
		b.replaceDocs = resetPooledByteSlices(b.replaceDocs, txnNativeCommitPrepPoolMaxCap)
		b.rebaseKeys = resetPooledStrings(b.rebaseKeys, txnNativeCommitPrepPoolMaxCap)
		if cap(b.rebaseEntryIdxs) > txnNativeCommitPrepPoolMaxCap {
			b.rebaseEntryIdxs = nil
		} else {
			b.rebaseEntryIdxs = b.rebaseEntryIdxs[:0]
		}
		b.deleteIDs = resetPooledByteSlices(b.deleteIDs, txnNativeCommitPrepPoolMaxCap)
	}
	if cap(prep.batches) > txnNativeCommitPrepPoolMaxCols {
		prep.batches = nil
	} else {
		prep.batches = prep.batches[:0]
	}
	txnNativeCommitPrepPool.Put(prep)
}

func (tx *Transaction) prepareNativeCommitLocked() *txnNativeCommitPrep {
	prep := getNativeCommitPrep()
	nCols := tx.colCountLocked()
	if cap(prep.writeColNames) < nCols {
		prep.writeColNames = make([]string, 0, nCols)
	} else {
		prep.writeColNames = prep.writeColNames[:0]
	}
	if cap(prep.boundColNames) < nCols {
		prep.boundColNames = make([]string, 0, nCols)
	} else {
		prep.boundColNames = prep.boundColNames[:0]
	}
	prep.boundCols = nil

	validateReads := tx.shouldValidateReadsLocked()
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(name, st) {
			return true
		}
		hasWrites := st.hasWrites && st.staged.writesLen() > 0
		if hasWrites {
			prep.writeColNames = append(prep.writeColNames, name)
		}
		if hasWrites || (validateReads && (len(st.reads) > 0 || (tx.opts.Isolation == IsolationSerializable && st.scanned))) {
			prep.boundColNames = append(prep.boundColNames, name)
		}
		return true
	})
	if len(prep.writeColNames) > 1 {
		slices.Sort(prep.writeColNames)
	}
	if len(prep.boundColNames) > 1 {
		slices.Sort(prep.boundColNames)
	}
	if len(prep.boundColNames) > txnNativeCommitPrepLinearBoundLimit {
		if prep.pooledBoundCols != nil {
			prep.boundCols = prep.pooledBoundCols
			prep.pooledBoundCols = nil
		} else {
			prep.boundCols = make(map[string]struct{}, len(prep.boundColNames))
		}
		for _, name := range prep.boundColNames {
			prep.boundCols[name] = struct{}{}
		}
	}

	if cap(prep.batches) < len(prep.writeColNames) {
		next := make([]txnNativeColBatch, 0, len(prep.writeColNames))
		next = append(next, prep.batches[:cap(prep.batches)]...)
		prep.batches = next[:0]
	} else {
		prep.batches = prep.batches[:0]
	}

	prep.lastSortComparisons = 0
	for _, colName := range prep.writeColNames {
		st := tx.lookupColLocked(colName)
		var nInserts, nReplaces, nRebases, nDeletes int
		hasClosureRebases := len(st.rebases) > 0
		isSorted := st.staged.strictlySorted()
		if !isSorted {
			prep.sortedItems = prep.sortedItems[:0]
			var comps int
			prep.sortedItems, comps = st.staged.appendSortedWriteItems(prep.sortedItems)
			prep.lastSortComparisons += comps
			for _, it := range prep.sortedItems {
				ei := int(it.idx)
				e := &st.staged.entries[ei]
				w := e.write
				switch w.op {
				case txnOpPut:
					if w.rebaseBatch != nil {
						nRebases++
					} else if hasClosureRebases {
						if _, isRebase := st.rebases[st.staged.keyString(ei)]; isRebase {
							nRebases++
						} else if !e.baseline.existed {
							nInserts++
						} else {
							nReplaces++
						}
					} else if !e.baseline.existed {
						nInserts++
					} else {
						nReplaces++
					}
				case txnOpDelete:
					if e.baseline.existed {
						nDeletes++
					}
				}
			}
		} else {
			for i := range st.staged.entries {
				e := &st.staged.entries[i]
				if !e.hasWrite {
					continue
				}
				w := e.write
				switch w.op {
				case txnOpPut:
					if w.rebaseBatch != nil {
						nRebases++
					} else if hasClosureRebases {
						if _, isRebase := st.rebases[st.staged.keyString(i)]; isRebase {
							nRebases++
						} else if !e.baseline.existed {
							nInserts++
						} else {
							nReplaces++
						}
					} else if !e.baseline.existed {
						nInserts++
					} else {
						nReplaces++
					}
				case txnOpDelete:
					if e.baseline.existed {
						nDeletes++
					}
				}
			}
		}
		if nInserts == 0 && nReplaces == 0 && nRebases == 0 && nDeletes == 0 {
			continue
		}

		batchIdx := len(prep.batches)
		prep.batches = prep.batches[:batchIdx+1]
		b := &prep.batches[batchIdx]
		b.colName = colName
		if nInserts > 0 {
			if cap(b.insertIDs) < nInserts {
				b.insertIDs = make([][]byte, 0, nInserts)
			} else {
				b.insertIDs = b.insertIDs[:0]
			}
			if cap(b.insertDocs) < nInserts {
				b.insertDocs = make([][]byte, 0, nInserts)
			} else {
				b.insertDocs = b.insertDocs[:0]
			}
		} else {
			b.insertIDs = b.insertIDs[:0]
			b.insertDocs = b.insertDocs[:0]
		}
		if nReplaces > 0 {
			if cap(b.replaceIDs) < nReplaces {
				b.replaceIDs = make([][]byte, 0, nReplaces)
			} else {
				b.replaceIDs = b.replaceIDs[:0]
			}
			if cap(b.replaceDocs) < nReplaces {
				b.replaceDocs = make([][]byte, 0, nReplaces)
			} else {
				b.replaceDocs = b.replaceDocs[:0]
			}
		} else {
			b.replaceIDs = b.replaceIDs[:0]
			b.replaceDocs = b.replaceDocs[:0]
		}
		if nRebases > 0 {
			if cap(b.rebaseKeys) < nRebases {
				b.rebaseKeys = make([]string, 0, nRebases)
			} else {
				b.rebaseKeys = b.rebaseKeys[:0]
			}
			if cap(b.rebaseEntryIdxs) < nRebases {
				b.rebaseEntryIdxs = make([]int32, 0, nRebases)
			} else {
				b.rebaseEntryIdxs = b.rebaseEntryIdxs[:0]
			}
		} else {
			b.rebaseKeys = b.rebaseKeys[:0]
			b.rebaseEntryIdxs = b.rebaseEntryIdxs[:0]
		}
		if nDeletes > 0 {
			if cap(b.deleteIDs) < nDeletes {
				b.deleteIDs = make([][]byte, 0, nDeletes)
			} else {
				b.deleteIDs = b.deleteIDs[:0]
			}
		} else {
			b.deleteIDs = b.deleteIDs[:0]
		}

		partitionEntry := func(i int) {
			e := &st.staged.entries[i]
			w := e.write
			snapExists := e.baseline.existed
			switch w.op {
			case txnOpPut:
				isRebase := w.rebaseBatch != nil
				var docKey string
				if isRebase || hasClosureRebases {
					docKey = st.staged.keyString(i)
				}
				if !isRebase && hasClosureRebases {
					_, isRebase = st.rebases[docKey]
				}
				if isRebase {
					b.rebaseKeys = append(b.rebaseKeys, docKey)
					b.rebaseEntryIdxs = append(b.rebaseEntryIdxs, int32(i))
				} else if !snapExists {
					b.insertIDs = append(b.insertIDs, w.docID)
					b.insertDocs = append(b.insertDocs, w.document)
				} else {
					b.replaceIDs = append(b.replaceIDs, w.docID)
					b.replaceDocs = append(b.replaceDocs, w.document)
				}
			case txnOpDelete:
				if snapExists {
					b.deleteIDs = append(b.deleteIDs, w.docID)
				}
			}
		}
		if isSorted {
			for i := range st.staged.entries {
				if st.staged.entries[i].hasWrite {
					partitionEntry(i)
				}
			}
		} else {
			for _, it := range prep.sortedItems {
				partitionEntry(int(it.idx))
			}
		}
	}
	prep.sortedItems = prep.sortedItems[:0]
	return prep
}

const (
	// Mirrors internal/commitlog/command_composite_mutation.go header sizes.
	txnCompositeMutationHeaderBytes = 4  // compositeMutationHeaderBytesV1 (2+2)
	txnCompositeMutationMemberBytes = 16 // compositeMutationMemberBytesV1 (2+2+8+4)
)

// rawReplaceBatchFitsComposite reports whether encoding prep.batches[batchIdx]'s
// replacement batch as an uncompressed raw v1 member leaves enough room inside
// commitlog.MaxCompositeMutationPayloadBytesV1 for already-staged members plus
// conservative raw upper bounds for all remaining operations in prep.batches.
func rawReplaceBatchFitsComposite(
	ntx *NativeJSONTxn,
	prep *txnNativeCommitPrep,
	batchIdx int,
	replaceIDs, replaceDocs [][]byte,
	attemptRebaseUpdates map[txnKeyID]txnRebaseOutcome,
) bool {
	const limit = uint64(commitlog.MaxCompositeMutationPayloadBytesV1)
	if ntx == nil || prep == nil || len(replaceIDs) != len(replaceDocs) {
		return false
	}
	used := uint64(txnCompositeMutationHeaderBytes)
	addChecked := func(delta uint64) bool {
		if delta > limit-used {
			return false
		}
		used += delta
		return true
	}
	addMemberKV := func(colName string, ids, docs [][]byte) bool {
		if len(ids) == 0 {
			return true
		}
		if !addChecked(uint64(txnCompositeMutationMemberBytes) + 10 + uint64(len(colName))) {
			return false
		}
		for i := range ids {
			if !addChecked(8 + uint64(len(ids[i])) + uint64(len(docs[i]))) {
				return false
			}
		}
		return true
	}
	addMemberIDs := func(colName string, ids [][]byte) bool {
		if len(ids) == 0 {
			return true
		}
		if !addChecked(uint64(txnCompositeMutationMemberBytes) + 10 + uint64(len(colName))) {
			return false
		}
		for i := range ids {
			if !addChecked(8 + uint64(len(ids[i]))) {
				return false
			}
		}
		return true
	}
	for i := range ntx.members {
		if !addChecked(uint64(txnCompositeMutationMemberBytes) + uint64(len(ntx.members[i].Payload))) {
			return false
		}
	}
	cur := &prep.batches[batchIdx]
	if !addMemberKV(cur.colName, replaceIDs, replaceDocs) {
		return false
	}
	if !addMemberIDs(cur.colName, cur.deleteIDs) {
		return false
	}
	for j := batchIdx + 1; j < len(prep.batches); j++ {
		b := &prep.batches[j]
		if !addMemberKV(b.colName, b.insertIDs, b.insertDocs) {
			return false
		}
		if !addMemberKV(b.colName, b.replaceIDs, b.replaceDocs) {
			return false
		}
		if len(b.rebaseKeys) > 0 {
			if len(b.replaceIDs) == 0 {
				if !addChecked(uint64(txnCompositeMutationMemberBytes) + 10 + uint64(len(b.colName))) {
					return false
				}
			}
			for _, rk := range b.rebaseKeys {
				out := attemptRebaseUpdates[txnKeyID{collection: b.colName, docID: rk}]
				if !out.changed {
					continue
				}
				if !addChecked(8 + uint64(len(rk)) + uint64(len(out.doc))) {
					return false
				}
			}
		}
		if !addMemberIDs(b.colName, b.deleteIDs) {
			return false
		}
	}
	return true
}

func (tx *Transaction) commitNativeLocked(ctx context.Context, validateOnly bool, concurrentNative bool, prep *txnNativeCommitPrep, guards *txnCommitGuards, recorded *bool, projected **nativeInsertProjectedRefusal, rebaseWaitCh *<-chan struct{}, forceKeepOldDoc, forceLiveRebaseRead bool, retryForOldDoc, retryPrePubRebase *bool, swapState *txnSwapCommitState) (bool, error) {
	if prep == nil {
		prep = tx.prepareNativeCommitLocked()
		defer releaseNativeCommitPrep(prep)
	}
	prep.resetHookState()
	defer prep.resetHookState()
	defer guards.syncCommitMuFromPrep(prep)
	boundColNames := prep.boundColNames

	// 1. Version-based conflict check (catches ABA, point-read, and serializable scan conflicts),
	// plus in-flight key/collection conflicts against concurrent native commits.
	m := tx.manager
	cs := tx.getCommitState()
	prep.hookTx = tx
	prep.hookManager = m
	prep.hookCS = cs
	prep.hookCommitMuHeld = !concurrentNative && guards != nil && guards.commitMuLocked && !guards.commitMuRead
	prep.hookConcurrentNative = concurrentNative
	validateReads := tx.shouldValidateReadsLocked()

	var dirtyRebaseKeys map[txnKeyID]struct{}
	ensureDirtyRebaseKeys := func() map[txnKeyID]struct{} {
		if dirtyRebaseKeys == nil {
			if prep.hookDirtyRebaseKeys != nil {
				dirtyRebaseKeys = prep.hookDirtyRebaseKeys
			} else {
				dirtyRebaseKeys = make(map[txnKeyID]struct{}, 4)
				prep.hookDirtyRebaseKeys = dirtyRebaseKeys
			}
		}
		return dirtyRebaseKeys
	}
	var rebaseEligibleCols map[string]bool
	isColRebaseShareEligible := func(colName string, st *txnCollectionState) bool {
		if !concurrentNative || forceKeepOldDoc || m.changeStreamEnabled() || validateOnly {
			return false
		}
		if el, ok := rebaseEligibleCols[colName]; ok {
			return el
		}
		el := tx.canUseRebaseCommitLockLocked(colName, st)
		if rebaseEligibleCols == nil {
			rebaseEligibleCols = make(map[string]bool, 2)
		}
		rebaseEligibleCols[colName] = el
		return el
	}

	// Pass 0 (unlocked): hash each key ONCE and bucket by shard (0..63) via
	// counting sort so Step 1 and finishInFlight never hold >1 shard mutex at
	// a time and never re-hash keys.
	var (
		shardMask   uint64
		shardCounts [txnKeyVerShards]int
	)
	rawOps := prep.hookShardOpsRaw[:0]
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(colName, st) {
			return true
		}
		colRebaseShare := isColRebaseShareEligible(colName, st)
		colHash := maphash.String(txnShardHashSeed, colName)
		st.staged.forEachWriteWithBaseline(func(docKey string, w txnStagedWrite, b txnSnapBaseline, hasBaseline bool) bool {
			idx, keyHash := txnKeyShardAndHash(colHash, docKey)
			isRebase := w.rebaseBatch != nil
			if !isRebase && len(st.rebases) > 0 {
				_, isRebase = st.rebases[docKey]
			}
			allowRebaseShare := isRebase && colRebaseShare && (tx.fastRebaseCommitLock || tx.rowLocks[txnKeyID{collection: colName, docID: docKey}] == RowLockModeRebaseCommit)
			baseSeq := tx.startSeq
			if hasBaseline {
				baseSeq = b.baseSeq
			}
			rawOps = append(rawOps, txnShardKeyOp{
				colName:          colName,
				docKey:           docKey,
				baseSeq:          baseSeq,
				hash:             keyHash,
				shardIdx:         uint8(idx),
				isWrite:          true,
				isRebase:         isRebase,
				allowRebaseShare: allowRebaseShare,
			})
			shardCounts[idx]++
			shardMask |= uint64(1) << uint(idx)
			return true
		})
		if validateReads {
			for docKey := range st.reads {
				if st.staged.hasWriteString(docKey) {
					continue
				}
				idx, keyHash := txnKeyShardAndHash(colHash, docKey)
				isRebase := st.isRebaseKey(docKey)
				allowRebaseShare := isRebase && colRebaseShare && (tx.fastRebaseCommitLock || tx.rowLocks[txnKeyID{collection: colName, docID: docKey}] == RowLockModeRebaseCommit)
				rawOps = append(rawOps, txnShardKeyOp{
					colName:          colName,
					docKey:           docKey,
					baseSeq:          tx.keyBaseSeqLocked(st, docKey),
					hash:             keyHash,
					shardIdx:         uint8(idx),
					isWrite:          false,
					isRebase:         isRebase,
					allowRebaseShare: allowRebaseShare,
				})
				shardCounts[idx]++
				shardMask |= uint64(1) << uint(idx)
			}
		}
		return true
	})
	prep.hookShardOpsRaw = rawOps

	if shardMask != 0 {
		totalOps := len(rawOps)
		if cap(prep.hookShardOps) < totalOps {
			prep.hookShardOps = make([]txnShardKeyOp, totalOps)
		} else {
			prep.hookShardOps = prep.hookShardOps[:totalOps]
		}
		var cursors [txnKeyVerShards]int
		off := 0
		for mask := shardMask; mask != 0; mask &= mask - 1 {
			idx := bits.TrailingZeros64(mask)
			prep.hookShardStart[idx] = off
			cursors[idx] = off
			off += shardCounts[idx]
			prep.hookShardEnd[idx] = off
		}
		allWritesShareable := true
		for i := range rawOps {
			if rawOps[i].isWrite && !rawOps[i].allowRebaseShare {
				allWritesShareable = false
			}
			idx := rawOps[i].shardIdx
			pos := cursors[idx]
			prep.hookShardOps[pos] = rawOps[i]
			cursors[idx] = pos + 1
		}

		var (
			writeShardMask  uint64
			rebaseShardMask uint64
		)
		if concurrentNative {
			tx.inFlightSlot = txnInFlightSlot{}
			prep.hookInFlightSlot = &tx.inFlightSlot
			cs.inFlightCount.Add(1)
		}

		// Lock 1 shard at a time: on the initial attempt (staggerStep1) for
		// shareable write sets, fan out across all 64 shards by transaction
		// shard index to avoid 32-session lockstep convoys behind shard 0;
		// for non-shareable ordinary writes or any retry (staggerStep1=false),
		// traverse in strict ascending order (0..63) to avoid mutual
		// ErrTxnConflict rejections and guarantee livelock freedom.
		var (
			waitFlag     bool
			conflictErr  error
			reservedMask uint64
		)
		startShard := 0
		stagger := guards != nil && guards.staggerStep1 && allWritesShareable
		if tx.cold != nil && tx.cold.testOnStep1Stagger != nil {
			tx.cold.testOnStep1Stagger(stagger)
		}
		if stagger {
			startShard = int(txnActiveShardIndex(tx))
		}
		for rot := bits.RotateLeft64(shardMask, -startShard); rot != 0; rot &= rot - 1 {
			idx := (startShard + bits.TrailingZeros64(rot)) & (txnKeyVerShards - 1)
			s := &cs.shards[idx]
			ops := prep.hookShardOps[prep.hookShardStart[idx]:prep.hookShardEnd[idx]]
			s.mu.Lock()
			for i := range ops {
				op := &ops[i]
				var hintPtr, genPtr *uint32
				if op.isWrite {
					hintPtr, genPtr = &op.keyVerHint, &op.keyVerGen
				}
				wait, hasInFlightRebase, err := tx.checkKeyConflictOrRebaseWaitShardLockedHashHint(s, op.hash, op.colName, op.docKey, op.baseSeq, op.isRebase, op.allowRebaseShare, rebaseWaitCh, hintPtr, genPtr)
				if wait || err != nil {
					waitFlag = wait
					conflictErr = err
					break
				}
				if op.isRebase && ((op.isWrite && hasInFlightRebase) || tx.checkKeyVersionConflictShardLockedHashHint(s, op.hash, op.colName, op.docKey, op.baseSeq, &op.keyVerHint, &op.keyVerGen)) {
					ensureDirtyRebaseKeys()[txnKeyID{collection: op.colName, docID: op.docKey}] = struct{}{}
				}
			}
			if waitFlag || conflictErr != nil {
				s.mu.Unlock()
				break
			}
			if concurrentNative {
				bit := uint64(1) << uint(idx)
				bumpedExistingRebase := false
				for i := range ops {
					op := &ops[i]
					if !op.isWrite {
						continue
					}
					if op.allowRebaseShare {
						rebaseShardMask |= bit
						reservedMask |= bit
						wasExisting, hint := s.inFlightRebase.incOrInsertHashHint(op.hash, op.colName, op.docKey)
						op.inFlightHint = hint
						if wasExisting {
							bumpedExistingRebase = true
						}
						cs.markShardDirty(idx)
					} else {
						writeShardMask |= bit
						reservedMask |= bit
						op.inFlightHint = s.inFlight.setHashHint(op.hash, op.colName, op.docKey, prep.hookInFlightSlot)
						if n := s.inFlight.len(); n > s.inFlightPeak {
							s.inFlightPeak = n
						}
						cs.markShardDirty(idx)
					}
				}
				if bumpedExistingRebase {
					s.bumpChangeSeqLocked()
				}
			}
			prep.hookShardChangeSeq[idx] = s.changeSeq
			prep.hookSeenInStep1Mask |= uint64(1) << uint(idx)
			s.mu.Unlock()
		}

		if waitFlag || conflictErr != nil {
			if concurrentNative {
				var toReleaseBuf [32]*txnRebaseInFlightEntry
				toReleaseRebase := toReleaseBuf[:0]
				for um := reservedMask; um != 0; um &= um - 1 {
					uidx := bits.TrailingZeros64(um)
					us := &cs.shards[uidx]
					uops := prep.hookShardOps[prep.hookShardStart[uidx]:prep.hookShardEnd[uidx]]
					us.mu.Lock()
					for i := range uops {
						op := &uops[i]
						if !op.isWrite {
							continue
						}
						if op.allowRebaseShare {
							if entry := us.inFlightRebase.decOrDeleteHashHint(op.hash, op.colName, op.docKey, op.inFlightHint); entry != nil {
								toReleaseRebase = append(toReleaseRebase, entry)
							}
						} else {
							us.inFlight.delHashHint(op.hash, op.colName, op.docKey, op.inFlightHint)
						}
					}
					us.mu.Unlock()
				}
				cs.inFlightCount.Add(-1)
				if prep.hookInFlightSlot != nil {
					prep.hookInFlightSlot.close()
				}
				for _, entry := range toReleaseRebase {
					releaseTxnRebaseInFlightEntry(entry)
				}
			}
			return false, conflictErr
		}

		if concurrentNative {
			reservedCols := prep.hookReservedColsBuf[:0]
			for _, colName := range prep.writeColNames {
				st := tx.lookupColLocked(colName)
				if st == nil || !st.hasWrites || st.staged.writesLen() == 0 {
					continue
				}
				reservedCols = append(reservedCols, colName)
			}
			prep.hookReservedCols = reservedCols
			prep.hookWriteShardMask = writeShardMask
			prep.hookRebaseShardMask = rebaseShardMask
		}
	} else if concurrentNative {
		cs.inFlightCount.Add(1)
	}

	if concurrentNative {
		cs.colVerMu.Lock()
		if cs.inFlightCols == nil {
			cs.inFlightCols = make(map[string]int, 8)
		}
		for _, colName := range prep.hookReservedCols {
			cs.inFlightCols[colName]++
		}
		cs.colVerMu.Unlock()

		prep.hookInFlightActive = true
		defer prep.finishInFlight(false, 0)
		if guards != nil {
			guards.unlockCommitMu()
		}
	} else if tx.opts.Isolation == IsolationSerializable {
		var scanConflict error
		tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
			if tx.isColSkippedForDMLCommitLocked(colName, st) || !st.scanned {
				return true
			}
			if tx.checkCollectionVersionConflictLocked(colName) {
				scanConflict = ErrTxnConflict
				return false
			}
			cs.colVerMu.Lock()
			busy := cs.inFlightCols != nil && cs.inFlightCols[colName] > 0
			cs.colVerMu.Unlock()
			if busy {
				scanConflict = ErrTxnConflict
				return false
			}
			return true
		})
		if scanConflict != nil {
			return false, scanConflict
		}
	}

	// 2. Open atomic NativeJSONTxn across all written and read-tracked collections
	// and verify every bound collection still has the exact same incarnation
	// (and documentGeneration for serializable scanned collections).
	if len(boundColNames) == 0 {
		return false, nil
	}
	if tx.cold != nil && tx.cold.beforeNativeBegin != nil {
		tx.cold.beforeNativeBegin()
	}
	ntx, err := tx.manager.nativeJSON.beginPooled(boundColNames[0], boundColNames[1:]...)
	if err != nil {
		if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
			return false, ErrTxnConflict
		}
		return false, err
	}
	ntx.fromMVCCManager = m
	if tx.cold != nil && tx.cold.testWrapNativeCore != nil {
		ntx.core = tx.cold.testWrapNativeCore(ntx.core)
	}
	defer ntx.releasePooled()

	// Close the ABA window between releasing txnCommitMu and nativeJSON.Begin:
	// write keys are reserved in per-shard inFlight maps and serializable scans
	// stay serialized above, so only unreserved read-only tracked keys need
	// revalidation once the native dependency basis has been captured.
	if concurrentNative && validateReads {
		var recheckMask uint64
		tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
			if tx.isColSkippedForDMLCommitLocked(colName, st) {
				return true
			}
			for docKey := range st.reads {
				if st.staged.hasWriteString(docKey) {
					continue
				}
				if st.isRebaseKey(docKey) {
					continue
				}
				recheckMask |= uint64(1) << uint(txnKeyShardIndex(colName, docKey))
			}
			return true
		})
		if recheckMask != 0 {
			m.txnCommitMu.RLock()
			cs.lockShardMask(recheckMask)
			var recheckErr error
			tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
				if tx.isColSkippedForDMLCommitLocked(colName, st) {
					return true
				}
				for docKey := range st.reads {
					if st.staged.hasWriteString(docKey) {
						continue
					}
					if st.isRebaseKey(docKey) {
						continue
					}
					s := &cs.shards[txnKeyShardIndex(colName, docKey)]
					baseSeq := tx.keyBaseSeqLocked(st, docKey)
					if tx.checkKeyVersionConflictShardLocked(s, colName, docKey, baseSeq) {
						recheckErr = ErrTxnConflict
						return false
					}
					if s.inFlight.len() > 0 {
						if s.inFlight.get(colName, docKey) != nil {
							recheckErr = ErrTxnConflict
							return false
						}
					}
					if s.inFlightRebase.len() > 0 {
						if entry := s.inFlightRebase.get(colName, docKey); entry != nil && entry.refs > 0 {
							recheckErr = ErrTxnConflict
							return false
						}
					}
				}
				return true
			})
			cs.unlockShardMask(recheckMask)
			m.txnCommitMu.RUnlock()
			if recheckErr != nil {
				return false, recheckErr
			}
		}
	}

	for i := range ntx.bindings {
		b := &ntx.bindings[i]
		st := tx.lookupColLocked(b.name)
		if st == nil || st.nativeIncarnation == 0 || b.incarnation != st.nativeIncarnation {
			return false, ErrTxnConflict
		}
		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			if b.probe.collection == nil || b.probe.collection.documentGeneration != st.nativeDocGen {
				return false, ErrTxnConflict
			}
		}
	}

	// 3. Live-vs-snapshot conflict check (catches concurrent non-transactional writes
	// and drop/recreate of read-only touched collections). Read-only tracked collections
	// are bound in ntx and read via ntx.GetFrom so their read keys and catalog incarnations
	// become dependencies validated atomically by ntx.Commit().
	hs := tx.ensureHotScratchLocked()
	var (
		attemptRebaseUpdates          map[txnKeyID]txnRebaseOutcome
		attemptRebaseUpdatesOversized bool
		fastPathCount                 uint64
		rebasedCount                  uint64
		anyChangedRebaseWithoutOldDoc bool
		liveDocBuf                    = hs.readBuf[:0]
		docIDBuf                      = hs.docIDBuf[:0]
	)
	defer func() {
		if attemptRebaseUpdates != nil && !attemptRebaseUpdatesOversized {
			globalTxnRebaseOutcomeMapPool.put(attemptRebaseUpdates)
		}
	}()
	tx.clearNoopRebaseKeysLocked()
	curNonTxnBegin := m.nonTxnBeginSeq.Load()
	csEvictedMax := cs.evictedSeqMax.Load()
	var (
		skippedLiveReads   uint64
		performedLiveReads uint64
	)
	defer func() {
		if skippedLiveReads > 0 {
			txnCommitLiveReadsSkipped.Add(skippedLiveReads)
		}
		if performedLiveReads > 0 {
			txnCommitLiveReadsPerformed.Add(performedLiveReads)
		}
	}()
	var liveCheckErr error
	tx.forEachColLocked(func(colName string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(colName, st) {
			return true
		}
		bound := prep.hasBoundCol(colName)
		var (
			roLiveRead    *NativeJSONRead
			liveDocGen    uint64
			liveDocGenSet bool
		)
		if bound {
			for i := range ntx.bindings {
				if ntx.bindings[i].name == colName {
					if ntx.bindings[i].probe.collection != nil {
						liveDocGen = ntx.bindings[i].probe.collection.documentGeneration
						liveDocGenSet = true
					}
					break
				}
			}
		} else {
			liveRead, capErr := tx.manager.nativeJSON.Capture(colName)
			if capErr != nil {
				if errors.Is(capErr, ErrCollectionNotFound) || errors.Is(capErr, tree.ErrKeyNotFound) {
					liveCheckErr = ErrTxnConflict
				} else {
					liveCheckErr = capErr
				}
				return false
			}
			if liveRead == nil || liveRead.collection == nil || st.nativeIncarnation == 0 || liveRead.collection.incarnation != st.nativeIncarnation {
				if liveRead != nil {
					_ = liveRead.Close()
				}
				liveCheckErr = ErrTxnConflict
				return false
			}
			roLiveRead = liveRead
			liveDocGen = liveRead.collection.documentGeneration
			liveDocGenSet = true
		}
		nonTxnClean := snapNonTxnTokenClean(st.snapNonTxnCleanToken, curNonTxnBegin)
		colClean := nonTxnClean && st.snapNonTxnDocGenSet && liveDocGenSet && liveDocGen == st.snapNonTxnDocGen
		if !colClean && nonTxnClean && !forceLiveRebaseRead && prep.hookRebaseShardMask != 0 && isColRebaseShareEligible(colName, st) && st.rebaseCount() > 0 {
			// Batch the !colClean && !dirty rebase recheck per collection so we
			// acquire txnCommitMu.RLock() once and lock each needed shard at
			// most once per batch instead of once per rebase key.
			var recheckMask uint64
			for mask := prep.hookRebaseShardMask; mask != 0; mask &= mask - 1 {
				idx := bits.TrailingZeros64(mask)
				if (prep.hookSeenInStep1Mask&(uint64(1)<<uint(idx))) != 0 &&
					cs.shards[idx].changeSeqAtomic.Load() == prep.hookShardChangeSeq[idx] {
					continue
				}
				ops := prep.hookShardOps[prep.hookShardStart[idx]:prep.hookShardEnd[idx]]
				for i := range ops {
					op := &ops[i]
					if !op.isWrite || op.colName != colName || !op.allowRebaseShare || csEvictedMax > op.baseSeq {
						continue
					}
					if _, dirty := dirtyRebaseKeys[txnKeyID{collection: colName, docID: op.docKey}]; dirty {
						continue
					}
					recheckMask |= uint64(1) << uint(idx)
					break
				}
			}
			if recheckMask != 0 {
				m.txnCommitMu.RLock()
				startShard := int(txnActiveShardIndex(tx))
				for rot := bits.RotateLeft64(recheckMask, -startShard); rot != 0; rot &= rot - 1 {
					idx := (startShard + bits.TrailingZeros64(rot)) & (txnKeyVerShards - 1)
					s := &cs.shards[idx]
					ops := prep.hookShardOps[prep.hookShardStart[idx]:prep.hookShardEnd[idx]]
					s.mu.Lock()
					for i := range ops {
						op := &ops[i]
						if !op.isWrite || op.colName != colName || !op.allowRebaseShare || csEvictedMax > op.baseSeq {
							continue
						}
						rk := txnKeyID{collection: colName, docID: op.docKey}
						if _, dirty := dirtyRebaseKeys[rk]; dirty {
							continue
						}
						conflict := tx.checkKeyVersionConflictShardLockedHashHint(s, op.hash, colName, op.docKey, op.baseSeq, &op.keyVerHint, &op.keyVerGen)
						if !conflict && s.inFlightRebase.len() > 0 {
							if entry := s.inFlightRebase.getHash(op.hash, colName, op.docKey); entry != nil && entry.refs > 1 {
								conflict = true
							}
						}
						if conflict {
							ensureDirtyRebaseKeys()[rk] = struct{}{}
						}
					}
					s.mu.Unlock()
				}
				m.txnCommitMu.RUnlock()
			}
		}
		var (
			pendingLiveItems  = prep.pendingLiveItems[:0]
			pendingLiveSorted = true
			deferLiveReads    = bound && !colClean && st.rebaseCount() > 0
		)
		resolveLive := func(docKey string, isRebase bool, w txnStagedWrite, b txnSnapBaseline, rebaseFn TxnReadCommittedRebaseFunc, liveDoc []byte) error {
			snapExists := b.existed
			snapDoc := b.doc
			if isRebase {
				keepOldDoc := forceKeepOldDoc || m.changeStreamEnabled()
				out, fast, rbErr := tx.resolveRebaseWriteAtCommitLocked(st, &w, liveDoc, liveDoc != nil, rebaseFn, keepOldDoc, validateOnly)
				if rbErr != nil {
					return rbErr
				}
				if out.changed && !keepOldDoc {
					anyChangedRebaseWithoutOldDoc = true
				}
				if fast {
					fastPathCount++
				} else {
					rebasedCount++
				}
				out.countedFast = fast
				if attemptRebaseUpdates == nil {
					hint := st.rebaseCount()
					if hint > txnRebaseOutcomeMapPoolMaxLen {
						attemptRebaseUpdatesOversized = true
						attemptRebaseUpdates = make(map[txnKeyID]txnRebaseOutcome, hint)
					} else {
						attemptRebaseUpdates = globalTxnRebaseOutcomeMapPool.get(hint)
					}
				}
				rk := txnKeyID{collection: colName, docID: docKey}
				attemptRebaseUpdates[rk] = out
				if !out.changed && !validateOnly {
					tx.markNoopRebaseKeyLocked(rk)
				}
				return nil
			}
			if snapExists != (liveDoc != nil) || (snapExists && !bytes.Equal(snapDoc, liveDoc)) {
				return ErrTxnConflict
			}
			return nil
		}
		checkKey := func(docKey string, docID []byte, allowRebase bool, w txnStagedWrite, b txnSnapBaseline, hasBaseline bool, fromWrite bool) error {
			if len(docID) == 0 {
				docIDBuf = append(docIDBuf[:0], docKey...)
				docID = docIDBuf
			}
			var rebaseFn TxnReadCommittedRebaseFunc
			isRebase := false
			if allowRebase {
				isRebase = w.rebaseBatch != nil
				if !isRebase && len(st.rebases) > 0 {
					rebaseFn, isRebase = st.rebases[docKey]
				}
			}
			baseSeq := tx.startSeq
			if hasBaseline {
				baseSeq = b.baseSeq
			}
			canSkip := colClean
			if isRebase && forceLiveRebaseRead {
				canSkip = false
			} else if !canSkip && nonTxnClean && csEvictedMax <= baseSeq {
				if isRebase {
					_, dirty := dirtyRebaseKeys[txnKeyID{collection: colName, docID: docKey}]
					canSkip = !dirty
				} else {
					canSkip = true
				}
			}
			if canSkip {
				if isRebase {
					if !b.existed {
						if !validateOnly {
							tx.addRebaseRejected()
						}
						return ErrTxnConflict
					}
					keepOldDoc := forceKeepOldDoc || m.changeStreamEnabled()
					out := txnRebaseOutcome{
						doc:         w.document,
						changed:     !w.noopRebase,
						countedFast: true,
					}
					resolvedFast := w.rebaseInput != nil
					if resolvedFast && keepOldDoc && (out.changed || !w.readOnlyCallback) {
						out.oldDoc = tx.cloneDocBytesLocked(w.rebaseInput)
					}
					if resolvedFast {
						if out.changed && !keepOldDoc {
							anyChangedRebaseWithoutOldDoc = true
						}
						fastPathCount++
						if attemptRebaseUpdates == nil {
							hint := st.rebaseCount()
							if hint > txnRebaseOutcomeMapPoolMaxLen {
								attemptRebaseUpdatesOversized = true
								attemptRebaseUpdates = make(map[txnKeyID]txnRebaseOutcome, hint)
							} else {
								attemptRebaseUpdates = globalTxnRebaseOutcomeMapPool.get(hint)
							}
						}
						rk := txnKeyID{collection: colName, docID: docKey}
						attemptRebaseUpdates[rk] = out
						if !out.changed {
							if !validateOnly {
								tx.markNoopRebaseKeyLocked(rk)
							}
							if bound {
								if depErr := ntx.TrackReadKeyDependency(colName, docID); depErr != nil {
									return depErr
								}
							}
						}
						skippedLiveReads++
						return nil
					}
				} else if fromWrite {
					if w.op == txnOpDelete && !b.existed && bound {
						if depErr := ntx.TrackReadKeyDependency(colName, docID); depErr != nil {
							return depErr
						}
					}
					skippedLiveReads++
					return nil
				} else {
					if bound {
						if depErr := ntx.TrackReadKeyDependency(colName, docID); depErr != nil {
							return depErr
						}
					}
					skippedLiveReads++
					return nil
				}
			}
			if deferLiveReads && fromWrite && len(w.docID) > 0 {
				if pendingLiveSorted && len(pendingLiveItems) > 0 && bytes.Compare(pendingLiveItems[len(pendingLiveItems)-1].docID, w.docID) > 0 {
					pendingLiveSorted = false
				}
				pendingLiveItems = append(pendingLiveItems, txnPendingLiveReadItem{
					docKey:   docKey,
					docID:    w.docID,
					w:        w,
					b:        b,
					rebaseFn: rebaseFn,
					isRebase: isRebase,
				})
				return nil
			}
			performedLiveReads++
			var liveDoc []byte
			var liveErr error
			if bound {
				liveDoc, liveErr = ntx.GetFromInto(colName, docID, liveDocBuf[:0])
			} else {
				var found bool
				liveDoc, _, found, liveErr = roLiveRead.getIntoWithFormat(docID, liveDocBuf[:0])
				if liveErr == nil {
					if !found {
						liveDoc = nil
					} else if liveDoc == nil {
						liveDoc = []byte{}
					}
				}
			}
			if liveErr != nil {
				if errors.Is(liveErr, tree.ErrKeyNotFound) {
					liveDoc = nil
				} else {
					return liveErr
				}
			} else if cap(liveDoc) > cap(liveDocBuf) {
				liveDocBuf = liveDoc
			}
			return resolveLive(docKey, isRebase, w, b, rebaseFn, liveDoc)
		}
		var checkErr error
		st.staged.forEachWriteWithBaseline(func(docKey string, w txnStagedWrite, b txnSnapBaseline, hasBaseline bool) bool {
			if checkErr = checkKey(docKey, w.docID, true, w, b, hasBaseline, true); checkErr != nil {
				return false
			}
			return true
		})
		if len(pendingLiveItems) > 0 {
			// Retain slice header on prep before calling into storage so panic
			// unwind via prep.resetHookState() clears every pooled reference.
			prep.pendingLiveItems = pendingLiveItems
		}
		if checkErr == nil && len(pendingLiveItems) > 0 {
			performedLiveReads += uint64(len(pendingLiveItems))
			if len(pendingLiveItems) == 1 {
				it := &pendingLiveItems[0]
				liveDoc, liveErr := ntx.GetFromInto(colName, it.docID, liveDocBuf[:0])
				if liveErr != nil {
					if errors.Is(liveErr, tree.ErrKeyNotFound) {
						liveDoc = nil
					} else {
						checkErr = liveErr
					}
				} else if cap(liveDoc) > cap(liveDocBuf) {
					liveDocBuf = liveDoc
				}
				if checkErr == nil {
					checkErr = resolveLive(it.docKey, it.isRebase, it.w, it.b, it.rebaseFn, liveDoc)
				}
			} else {
				// Sort pendingLiveItems by docID (if not already ascending) and
				// run a single batched COWSortedBatchCursor + batch dependency-
				// tracking pass under ONE ntx.mu.Lock() instead of N GetFromInto calls.
				if !pendingLiveSorted {
					if len(pendingLiveItems) <= 24 {
						for i := 1; i < len(pendingLiveItems); i++ {
							v := pendingLiveItems[i]
							j := i - 1
							for j >= 0 && bytes.Compare(v.docID, pendingLiveItems[j].docID) < 0 {
								pendingLiveItems[j+1] = pendingLiveItems[j]
								j--
							}
							pendingLiveItems[j+1] = v
						}
					} else {
						slices.SortFunc(pendingLiveItems, func(a, b txnPendingLiveReadItem) int {
							return bytes.Compare(a.docID, b.docID)
						})
					}
				}
				sortedIDs := prep.pendingLiveIDs[:0]
				if cap(sortedIDs) < len(pendingLiveItems) {
					sortedIDs = make([][]byte, 0, len(pendingLiveItems))
				}
				for i := range pendingLiveItems {
					sortedIDs = append(sortedIDs, pendingLiveItems[i].docID)
				}
				prep.pendingLiveIDs = sortedIDs
				var resumeIdx int
				checkErr = ntx.VisitSortedBatchAndTrackReads(colName, sortedIDs, liveDocBuf[:0], func(idx int, _ []byte, doc []byte, found bool) error {
					it := &pendingLiveItems[idx]
					var liveDoc []byte
					grewLarge := false
					if found {
						liveDoc = doc
						if liveDoc == nil {
							liveDoc = []byte{}
						}
						if cap(doc) > cap(liveDocBuf) {
							if cap(doc) > maxSortedBatchReusedDstCap {
								grewLarge = true
							}
							liveDocBuf = doc
						}
					}
					if err := resolveLive(it.docKey, it.isRebase, it.w, it.b, it.rebaseFn, liveDoc); err != nil {
						return err
					}
					if grewLarge && idx+1 < len(pendingLiveItems) {
						resumeIdx = idx + 1
						return errTxnLiveDocBufGrew
					}
					return nil
				})
				if errors.Is(checkErr, errTxnLiveDocBufGrew) {
					checkErr = nil
					resumeFastPath := func() bool {
						ntx.mu.Lock()
						defer ntx.mu.Unlock()
						if ntx.core == nil {
							checkErr = backenddb.ErrClosed
							return false
						}
						if ntx.failure != nil {
							checkErr = ntx.failure
							return false
						}
						g := ntx.binding(colName)
						if g == nil {
							checkErr = backenddb.ErrNativeSemanticUnsupported
							return false
						}
						if g.typed != nil || len(g.rows.rows) > 0 {
							return true
						}
						// VisitSortedBatchAndTrackReads already tracked every
						// key in sortedIDs upfront on the fast path; resume
						// directly on g.probe with the enlarged liveDocBuf
						// without duplicating dependencies.
						for start := resumeIdx; start < len(pendingLiveItems); {
							var nextStart int
							checkErr = g.probe.visitSortedBatchOnChild(sortedIDs[start:], liveDocBuf[:0], nil, true, func(relIdx int, _ []byte, doc []byte, _ DocumentFormat, found bool) error {
								idx := start + relIdx
								it := &pendingLiveItems[idx]
								var liveDoc []byte
								grewLarge := false
								if found {
									liveDoc = doc
									if liveDoc == nil {
										liveDoc = []byte{}
									}
									if cap(doc) > cap(liveDocBuf) {
										if cap(doc) > maxSortedBatchReusedDstCap {
											grewLarge = true
										}
										liveDocBuf = doc
									}
								}
								if err := resolveLive(it.docKey, it.isRebase, it.w, it.b, it.rebaseFn, liveDoc); err != nil {
									return err
								}
								if grewLarge && idx+1 < len(pendingLiveItems) {
									nextStart = idx + 1
									return errTxnLiveDocBufGrew
								}
								return nil
							})
							if errors.Is(checkErr, errTxnLiveDocBufGrew) {
								checkErr = nil
								start = nextStart
								continue
							}
							break
						}
						return false
					}
					if resumeFastPath() {
						for i := resumeIdx; i < len(pendingLiveItems); i++ {
							it := &pendingLiveItems[i]
							liveDoc, liveErr := ntx.GetFromInto(colName, it.docID, liveDocBuf[:0])
							if liveErr != nil {
								if errors.Is(liveErr, tree.ErrKeyNotFound) {
									liveDoc = nil
								} else {
									checkErr = liveErr
									break
								}
							} else if cap(liveDoc) > cap(liveDocBuf) {
								liveDocBuf = liveDoc
							}
							if checkErr = resolveLive(it.docKey, it.isRebase, it.w, it.b, it.rebaseFn, liveDoc); checkErr != nil {
								break
							}
						}
					}
				}
			}
		}
		if len(pendingLiveItems) > 0 {
			clear(pendingLiveItems)
			prep.pendingLiveItems = pendingLiveItems[:0]
		}
		if checkErr == nil && tx.shouldValidateReadsLocked() {
			for docKey := range st.reads {
				if st.staged.hasWriteString(docKey) {
					continue
				}
				if st.isRebaseKey(docKey) {
					continue
				}
				b, hasBaseline := st.staged.getBaselineString(docKey)
				if checkErr = checkKey(docKey, nil, false, txnStagedWrite{}, b, hasBaseline, false); checkErr != nil {
					break
				}
			}
		}
		if roLiveRead != nil {
			_ = roLiveRead.Close()
		}
		if checkErr != nil {
			liveCheckErr = checkErr
			return false
		}
		return true
	})
	if liveCheckErr != nil {
		return false, liveCheckErr
	}
	if rebasedCount > 0 {
		tx.runRebaseAttemptReleasesLocked()
	}

	// 4. Replay pre-sorted net staged writes into NativeJSONTxn without mutating
	// prep.batches or st.writes across projectedRefusal retries.
	anyPhysicalMutation := false
	var swapTxnBatches []commitlog.CollectionTxnBatch
	mergedIDs := prep.hookMergedIDs[:0]
	mergedDocs := prep.hookMergedDocs[:0]
	waveRebaseEntries := prep.hookWaveRebase[:0]
	waveRebaseWasFast := prep.hookWaveWasFast[:0]
	allowWaveRebasePlan := concurrentNative && swapState == nil && !forceKeepOldDoc && !m.changeStreamEnabled() && !validateOnly && prep.hookRebaseShardMask != 0
	for i := range prep.batches {
		b := &prep.batches[i]
		waveRebaseStart := len(waveRebaseEntries)
		if len(b.insertIDs) > 0 {
			anyPhysicalMutation = true
			if err := ntx.InsertBatchInto(b.colName, b.insertIDs, b.insertDocs); err != nil {
				return false, err
			}
		}
		replaceIDs := b.replaceIDs
		replaceDocs := b.replaceDocs
		if len(b.rebaseKeys) > 0 {
			st := tx.lookupColLocked(b.colName)
			colRebaseShare := allowWaveRebasePlan && isColRebaseShareEligible(b.colName, st)
			var bindingInc uint64
			if colRebaseShare {
				if bg := ntx.binding(b.colName); bg != nil {
					bindingInc = bg.incarnation
				}
			}
			changedRebases := 0
			for _, rk := range b.rebaseKeys {
				if attemptRebaseUpdates[txnKeyID{collection: b.colName, docID: rk}].changed {
					changedRebases++
				}
			}
			if changedRebases > 0 {
				total := len(b.replaceIDs) + changedRebases
				mergedStart := len(mergedIDs)
				mergedIDs = slices.Grow(mergedIDs, total)
				mergedDocs = slices.Grow(mergedDocs, total)
				ri := 0
				for rIdx, rk := range b.rebaseKeys {
					keyID := txnKeyID{collection: b.colName, docID: rk}
					out := attemptRebaseUpdates[keyID]
					if !out.changed {
						continue
					}
					var rw txnStagedWrite
					if rIdx < len(b.rebaseEntryIdxs) {
						if eIdx := int(b.rebaseEntryIdxs[rIdx]); eIdx >= 0 && eIdx < len(st.staged.entries) && st.staged.entries[eIdx].hasWrite && st.staged.keyString(eIdx) == rk {
							rw = st.staged.entries[eIdx].write
						} else {
							rw, _ = st.staged.getWriteString(rk)
						}
					} else {
						rw, _ = st.staged.getWriteString(rk)
					}
					docID := rw.docID
					for ri < len(b.replaceIDs) && bytes.Compare(b.replaceIDs[ri], docID) < 0 {
						mergedIDs = append(mergedIDs, b.replaceIDs[ri])
						mergedDocs = append(mergedDocs, b.replaceDocs[ri])
						ri++
					}
					mergedIDs = append(mergedIDs, docID)
					mergedDocs = append(mergedDocs, out.doc)
					if colRebaseShare && bindingInc != 0 && (tx.fastRebaseCommitLock || tx.rowLocks[keyID] == RowLockModeRebaseCommit) {
						var rbFn TxnReadCommittedRebaseFunc
						if len(st.rebases) > 0 {
							rbFn = st.rebases[rk]
						}
						if rbFn != nil || rw.rebaseBatch != nil {
							waveRebaseEntries = append(waveRebaseEntries, nativeWaveRebaseEntry{
								incarnation: bindingInc,
								key:         docID,
								stagedDoc:   out.doc,
								rebaseFn:    rbFn,
								batch:       rw.rebaseBatch,
								batchIdx:    rw.rebaseBatchIdx,
								readOnly:    rw.readOnlyCallback,
							})
							waveRebaseWasFast = append(waveRebaseWasFast, out.countedFast)
						}
					}
				}
				for ri < len(b.replaceIDs) {
					mergedIDs = append(mergedIDs, b.replaceIDs[ri])
					mergedDocs = append(mergedDocs, b.replaceDocs[ri])
					ri++
				}
				prep.hookMergedIDs = mergedIDs
				prep.hookMergedDocs = mergedDocs
				prep.hookWaveRebase = waveRebaseEntries
				prep.hookWaveWasFast = waveRebaseWasFast
				replaceIDs = mergedIDs[mergedStart:]
				replaceDocs = mergedDocs[mergedStart:]
			}
		}
		if len(replaceIDs) > 0 {
			anyPhysicalMutation = true
			var replaceErr error
			if swapState == nil && !forceKeepOldDoc && !validateOnly && !m.changeStreamEnabled() {
				if allowWaveRebasePlan &&
					len(waveRebaseEntries) > waveRebaseStart &&
					len(waveRebaseEntries) <= nativeWaveRebaseMaxGroupEntries &&
					ntx.count <= nativeMultiPrimaryFastMax &&
					m.activeTxnCount.Load() > 1 &&
					rawReplaceBatchFitsComposite(ntx, prep, i, replaceIDs, replaceDocs, attemptRebaseUpdates) {
					replaceErr = ntx.replaceExistingPrimaryBatchNoResultSkipWALCompress(b.colName, replaceIDs, replaceDocs)
				} else {
					replaceErr = ntx.replaceExistingPrimaryBatchNoResult(b.colName, replaceIDs, replaceDocs)
				}
			} else {
				replaceErr = ntx.replaceBatchIntoNoResult(b.colName, replaceIDs, replaceDocs)
			}
			if replaceErr != nil {
				return false, replaceErr
			}
		}
		if len(b.deleteIDs) > 0 {
			anyPhysicalMutation = true
			if _, err := ntx.DeleteBatchFrom(b.colName, b.deleteIDs); err != nil {
				return false, err
			}
		}
		if swapState != nil && (len(b.insertIDs) > 0 || len(replaceIDs) > 0 || len(b.deleteIDs) > 0) {
			puts := make([]commitlog.CollectionDocument, 0, len(b.insertIDs)+len(replaceIDs))
			for j := range b.insertIDs {
				puts = append(puts, commitlog.CollectionDocument{ID: b.insertIDs[j], Document: b.insertDocs[j]})
			}
			for j := range replaceIDs {
				puts = append(puts, commitlog.CollectionDocument{ID: replaceIDs[j], Document: replaceDocs[j]})
			}
			if len(puts) > 1 {
				sort.Slice(puts, func(a, c int) bool { return bytes.Compare(puts[a].ID, puts[c].ID) < 0 })
			}
			swapTxnBatches = append(swapTxnBatches, commitlog.CollectionTxnBatch{
				Collection: b.colName,
				Puts:       puts,
				Deletes:    b.deleteIDs,
			})
		}
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if !anyPhysicalMutation {
		if swapState != nil {
			swapRes, swapErr := tx.manager.swapCollectionsWithCommandWALIntentAndExpectations(swapState.swaps, nil, swapState.expectations, nil, swapState.readExpectations)
			swapState.result = swapRes
			if swapErr == nil || swapRes.Published || swapRes.Ambiguous {
				tx.addRebaseCommitStats(fastPathCount, rebasedCount)
				if guards != nil && recorded != nil && !prep.hookRecorded {
					prep.hookRecorded = true
					newSeq := tx.manager.txnSeq.Add(1)
					tx.recordCommittedKeysLocked(newSeq)
					*recorded = true
				}
			}
			return swapErr == nil, swapErr
		}
		if !validateOnly {
			tx.addRebaseCommitStats(fastPathCount, rebasedCount)
		}
		return false, nil
	}
	if validateOnly {
		if err := ntx.finalizeNativeRows(false); err != nil {
			if errors.Is(err, backenddb.ErrTxnTooOld) || errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) || errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) || errors.Is(err, ErrCollectionNotFound) {
				return false, ErrTxnConflict
			}
			return false, err
		}
		return false, nil
	}
	if tx.cold != nil && tx.cold.beforeNativeCommit != nil {
		tx.cold.beforeNativeCommit()
	}

	// Acquire changeStreamCommitMu BEFORE nativeCreateMu -> m.nativeJSON.mu to
	// match DropCollection / RenameCollection lock ordering and avoid ABBA deadlocks.
	csCaptured, csExclusive := tx.manager.enterChangeStreamCommit()
	prep.hookCSActive = true
	prep.hookCSCaptured = csCaptured
	prep.hookCSExclusive = csExclusive
	defer prep.exitCS()
	if csCaptured && anyChangedRebaseWithoutOldDoc && retryForOldDoc != nil {
		// A change-stream watcher registered after rebase resolution skipped
		// out.oldDoc and before enterChangeStreamCommit() acquired
		// changeStreamCommitMu. Abort this attempt cleanly before any WAL
		// append or COW mutation and retry with forceKeepOldDoc=true so
		// emitChangeStreamEventsLocked receives the exact live pre-image.
		*retryForOldDoc = true
		return false, nil
	}

	var (
		nativeSwapCoord   *collectionDBSchemaCoordinators
		nativeSwapLocked  bool
		swapInstalled     []CollectionSwapInstalledState
		swapInputs        []nativeCatalogSwapInput
		swapPubResult     backenddb.NativePublicationResult
		rollbackBackupRLS func()
	)
	unlockNativeSwap := func() {
		if nativeSwapLocked {
			nativeSwapLocked = false
			m.nativeJSON.mu.Unlock()
			nativeSwapCoord.nativeCreateMu.Unlock()
		}
	}
	defer unlockNativeSwap()
	if swapState != nil {
		nativeSwapCoord = collectionDBSchemaCoordinatorForDB(m.nativeJSON.db)
		if nativeSwapCoord == nil {
			return false, backenddb.ErrClosed
		}
		nativeSwapCoord.nativeCreateMu.Lock()
		m.nativeJSON.mu.Lock()
		nativeSwapLocked = true
	}
	defer prep.unlockSeqFence()
	if swapState != nil {
		prep.hookWantBeforeDur = false
		ntx.commitHooks = prep
		var readOnlyExps []txnCollectionFreshnessExpectation
		if len(swapState.readExpectations) > 0 {
			writtenSet := make(map[string]struct{}, len(swapTxnBatches))
			for _, b := range swapTxnBatches {
				writtenSet[b.Collection] = struct{}{}
			}
			for _, re := range swapState.readExpectations {
				if _, written := writtenSet[re.name]; !written || !re.identityOnly {
					readOnlyExps = append(readOnlyExps, re)
				}
			}
		}
		if !tx.commandWALReplay {
			var rlsErr error
			swapState.swaps, rlsErr = prepareSwapSpecsForReplacementRLS(tx.manager, swapState.swaps)
			if rlsErr != nil {
				return false, rlsErr
			}
		}
		ntx.swapPlan = &nativeCatalogSwapPlan{
			swaps:             swapState.swaps,
			expectations:      swapState.expectations,
			readExpectations:  readOnlyExps,
			txnBatches:        swapTxnBatches,
			owner:             tx.manager,
			backupRLSPolicies: captureSwapBackupRLSPolicies(tx.manager, swapState.swaps),
			rollbackBackupRLS: &rollbackBackupRLS,
			installed:         &swapInstalled,
			inputs:            &swapInputs,
			pubResult:         &swapPubResult,
		}
	} else if concurrentNative {
		if prep.beforeLogicalInstallFn == nil {
			prep.beforeLogicalInstallFn = prep.beforeLogicalInstallHook
			prep.afterLogicalInstallFn = prep.afterLogicalInstallHook
		}
		prep.hookELREarlyRelease = !validateOnly && !csCaptured && guards != nil && recorded != nil && ntx.db != nil && ntx.db.NativeCommandWALGroupCommitActive()
		prep.hookWantBeforeDur = true
		// Acquire nativeSeqFence ONLY inside BeforeLogicalInstall immediately
		// before publishing the logical COW cut (after checkpoint admission
		// waits, rollover/pressure retries, canonical preparation, and command-
		// WAL append complete) and release it immediately in AfterLogicalInstall
		// after bumping m.txnSeq.Add(1), BEFORE writerMu.Unlock(), any
		// checkpoint/WAL durability wait, or finishInFlight.
		ntx.beforeLogicalInstall = prep.beforeLogicalInstallFn
		ntx.afterLogicalInstall = prep.afterLogicalInstallFn
		ntx.logicalInstallFenceKey = uintptr(unsafe.Pointer(cs))
		ntx.acquireLogicalInstallFence = cs.nativeSeqFenceLockFn
		ntx.releaseLogicalInstallFence = cs.nativeSeqFenceUnlockFn
		ntx.bumpLogicalInstallSeq = prep.afterLogicalInstallFn
		ntx.commitHooks = prep
	} else {
		prep.hookWantBeforeDur = !validateOnly && !csCaptured && guards != nil && recorded != nil && ntx.db != nil && ntx.db.NativeCommandWALGroupCommitActive()
		ntx.commitHooks = prep
	}
	var projectedRefusal *nativeInsertProjectedRefusal
	var observeProjection **nativeInsertProjectedRefusal
	if projected != nil {
		*projected = nil
		observeProjection = &projectedRefusal
	}
	var waveFastFlags []uint32
	var waveBatchWrapCount int
	if len(waveRebaseEntries) > 0 && !csCaptured && !forceKeepOldDoc {
		hasFastWave := false
		for i := range waveRebaseWasFast {
			if waveRebaseWasFast[i] {
				hasFastWave = true
				break
			}
		}
		if hasFastWave {
			n := len(waveRebaseEntries)
			if cap(prep.hookWaveFastFlags) < n {
				waveFastFlags = make([]uint32, n)
			} else {
				waveFastFlags = prep.hookWaveFastFlags[:n]
				clear(waveFastFlags)
			}
			prep.hookWaveFastFlags = waveFastFlags

			// Count distinct batch handles with at least one fast-path wave entry
			// up front so prep.hookWaveBatchWraps never reallocates after taking
			// &wrap.wrap pointers. Use a map when there are multiple candidates so
			// grouping stays O(N).
			wraps := prep.hookWaveBatchWraps[:0]
			var wrapIdxByOrig map[*txnRebaseBatchHandle]int
			distinctBatches := 0
			var firstBatch *txnRebaseBatchHandle
			for i := range waveRebaseEntries {
				if !waveRebaseWasFast[i] || waveRebaseEntries[i].rebaseFn != nil || waveRebaseEntries[i].batch == nil {
					continue
				}
				orig := waveRebaseEntries[i].batch
				if distinctBatches == 0 {
					firstBatch = orig
					distinctBatches = 1
					continue
				}
				if orig == firstBatch {
					continue
				}
				if wrapIdxByOrig == nil {
					wrapIdxByOrig = make(map[*txnRebaseBatchHandle]int, 4)
					wrapIdxByOrig[firstBatch] = -1
				}
				if _, seen := wrapIdxByOrig[orig]; !seen {
					wrapIdxByOrig[orig] = -1
					distinctBatches++
				}
			}
			if distinctBatches > 0 {
				if cap(wraps) < distinctBatches {
					wraps = make([]txnWaveRebaseBatchWrap, distinctBatches)
				} else {
					wraps = wraps[:distinctBatches]
				}
				prep.hookWaveBatchWraps = wraps
				nextWrap := 0
				for i := range waveRebaseEntries {
					if !waveRebaseWasFast[i] {
						continue
					}
					e := &waveRebaseEntries[i]
					flagPtr := &waveFastFlags[i]
					if e.rebaseFn != nil {
						origFn := e.rebaseFn
						e.rebaseFn = func(liveDoc []byte) ([]byte, bool, error) {
							newDoc, changed, rErr := origFn(liveDoc)
							if rErr == nil && changed && len(newDoc) > 0 {
								atomic.StoreUint32(flagPtr, 1)
							}
							return newDoc, changed, rErr
						}
						continue
					}
					if e.batch == nil {
						continue
					}
					orig := e.batch
					wi := -1
					if wrapIdxByOrig != nil {
						wi = wrapIdxByOrig[orig]
					} else if nextWrap > 0 && wraps[0].orig == orig {
						wi = 0
					}
					if wi < 0 {
						wi = nextWrap
						nextWrap++
						if wrapIdxByOrig != nil {
							wrapIdxByOrig[orig] = wi
						}
						w := &wraps[wi]
						w.orig = orig
						w.wrap = *orig
						if w.fastFlagByIdx == nil {
							w.fastFlagByIdx = make(map[int]*uint32, 4)
						} else {
							clear(w.fastFlagByIdx)
						}
						flagMap := w.fastFlagByIdx
						if orig.commitFn != nil {
							origCommit := orig.commitFn
							w.wrap.commitFn = func(idx int, docBytes []byte) ([]byte, bool, error) {
								newDoc, changed, rErr := origCommit(idx, docBytes)
								if rErr == nil && changed && len(newDoc) > 0 {
									if fp := flagMap[idx]; fp != nil {
										atomic.StoreUint32(fp, 1)
									}
								}
								return newDoc, changed, rErr
							}
						}
						if orig.concurrentCommitFn != nil {
							origConc := orig.concurrentCommitFn
							w.wrap.concurrentCommitFn = func(idx int, current []byte) ([]byte, bool, bool, error) {
								newDoc, changed, handled, rErr := origConc(idx, current)
								if rErr == nil && handled && changed && len(newDoc) > 0 {
									if fp := flagMap[idx]; fp != nil {
										atomic.StoreUint32(fp, 1)
									}
								}
								return newDoc, changed, handled, rErr
							}
						}
						if orig.concurrentCommitIntoFn != nil {
							origConcInto := orig.concurrentCommitIntoFn
							w.wrap.concurrentCommitIntoFn = func(idx int, current, dst []byte) ([]byte, bool, bool, error) {
								newDoc, changed, handled, rErr := origConcInto(idx, current, dst)
								if rErr == nil && handled && changed && len(newDoc) > 0 {
									if fp := flagMap[idx]; fp != nil {
										atomic.StoreUint32(fp, 1)
									}
								}
								return newDoc, changed, handled, rErr
							}
						}
					}
					wraps[wi].fastFlagByIdx[int(e.batchIdx)] = flagPtr
					e.batch = &wraps[wi].wrap
				}
				waveBatchWrapCount = nextWrap
			} else {
				for i := range waveRebaseEntries {
					if !waveRebaseWasFast[i] || waveRebaseEntries[i].rebaseFn == nil {
						continue
					}
					e := &waveRebaseEntries[i]
					flagPtr := &waveFastFlags[i]
					origFn := e.rebaseFn
					e.rebaseFn = func(liveDoc []byte) ([]byte, bool, error) {
						newDoc, changed, rErr := origFn(liveDoc)
						if rErr == nil && changed && len(newDoc) > 0 {
							atomic.StoreUint32(flagPtr, 1)
						}
						return newDoc, changed, rErr
					}
				}
			}
		}
		ntx.waveRebaseEntries = waveRebaseEntries
	}
	err = ntx.commitNativePlanObserved(false, nil, false, nil, nil, nil, observeProjection)
	ntx.waveRebaseEntries = nil
	if waveBatchWrapCount > 0 {
		for i := 0; i < waveBatchWrapCount; i++ {
			w := &prep.hookWaveBatchWraps[i]
			if w.orig != nil {
				if w.wrap.needsCleanup {
					w.orig.needsCleanup = true
				}
				if w.wrap.needsRelease {
					w.orig.needsRelease = true
				}
			}
		}
	}
	if len(waveRebaseEntries) > 0 {
		// Release any rebaseBatch per-attempt scratch marked inside
		// RebaseWavePoint even when Step 3 took the rebasedCount == 0 fast path.
		tx.runRebaseAttemptReleasesLocked()
	}
	prep.unlockSeqFence()
	guards.syncCommitMuFromPrep(prep)
	if swapState != nil {
		outcome := classifyNativeSwapWriteOutcome(swapPubResult, err)
		if err == nil {
			if hookRes, hookErr, fired := runTestSwapAfterPublishErrHook(true, swapState.swaps); fired && hookErr != nil {
				outcome = hookRes
				err = hookErr
			}
		}
		if err == nil || outcome.Published || outcome.Ambiguous || backenddb.CommitPublicationAccepted(err) {
			m.attachSwapBackupPrivateStagingLeases(swapState.swaps, swapInstalled)
		}
		outcome.Installed = swapInstalled
		swapState.result = outcome
		allSwapNames := swapCollectionAllNames(swapState.swaps)
		needDetachFence := err == nil || outcome.Published || outcome.Ambiguous
		if !needDetachFence && rollbackBackupRLS != nil {
			rollbackBackupRLS()
		}
		if err == nil || outcome.Published || backenddb.CommitPublicationAccepted(err) {
			for i, spec := range swapState.swaps {
				clearInc := spec.ClearReplacementRLSIncarnation
				if clearInc == 0 && i < len(swapInstalled) {
					clearInc = swapInstalled[i].installedIncarnation()
				}
				if clearInc != 0 {
					invalidateHistory := spec.ReplacementLease == nil
					m.restoreSwapBackupRLSPolicyByIncarnationWithHistory(spec.Replacement, clearInc, invalidateHistory)
					restoreSwapBackupRLSPolicyForDBIncarnationWithHistory(m.rawBackendDB(), spec.Replacement, clearInc, invalidateHistory)
				}
				if spec.ReplacementLease != nil {
					spec.ReplacementLease.consumeOnSwapPublication()
				}
			}
		}
		mustRecord := err == nil || outcome.Published || outcome.Ambiguous || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) || prep.hookLogicalInstalled || prep.hookAssignedSeq != 0
		if mustRecord {
			tx.addRebaseCommitStats(fastPathCount, rebasedCount)
			if csCaptured && (err == nil || outcome.Published) {
				tx.emitSwapAndDocChangeStreamEventsLocked(swapState.swaps, swapInstalled, attemptRebaseUpdates)
			}
		}
		if needDetachFence {
			m.nativeJSON.invalidateNativeSwapCaches(swapInputs, allSwapNames)
		}
		// Release m.nativeJSON.mu -> nativeCreateMu -> changeStreamCommitMu
		// BEFORE detachSwapBackgroundCompactionWithSchemaFence takes schemaMu.
		unlockNativeSwap()
		prep.exitCS()
		var detachedWorkers []*BackgroundColumnCompactionController
		if needDetachFence {
			detachedWorkers = detachSwapBackgroundCompactionWithSchemaFence(m.nativeJSON.db, allSwapNames)
		}
		for _, w := range detachedWorkers {
			w.Stop()
		}
		if guards != nil && recorded != nil {
			if mustRecord && !prep.hookRecorded {
				prep.hookRecorded = true
				newSeq := tx.manager.txnSeq.Add(1)
				tx.recordCommittedKeysLocked(newSeq)
			}
			if err == nil {
				guards.unlockCommitMu()
			}
		}
		if recorded != nil && prep.hookRecorded {
			*recorded = true
		}
		if err != nil {
			if outcome.Published || outcome.Ambiguous || errors.Is(err, ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(err) || prep.hookLogicalInstalled {
				return false, err
			}
			if !swapPubResult.Assigned && !swapPubResult.LogicalInstalled && !swapPubResult.Uncertain && errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) {
				swapState.retrySync = true
				return false, err
			}
			if errors.Is(err, backenddb.ErrTxnTooOld) || errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) || errors.Is(err, ErrCollectionNotFound) {
				return false, ErrTxnConflict
			}
			if projected != nil && projectedRefusal != nil {
				*projected = projectedRefusal
			}
			return false, err
		}
		return true, nil
	}
	mustRecord := err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) || prep.hookLogicalInstalled || prep.hookAssignedSeq != 0
	if mustRecord {
		if len(waveFastFlags) > 0 && fastPathCount > 0 {
			var wb uint64
			for i := range waveFastFlags {
				if atomic.LoadUint32(&waveFastFlags[i]) != 0 {
					wb++
				}
			}
			if wb > fastPathCount {
				wb = fastPathCount
			}
			fastPathCount -= wb
			rebasedCount += wb
		}
		tx.addRebaseCommitStats(fastPathCount, rebasedCount)
		if csCaptured {
			tx.emitChangeStreamEventsLocked(attemptRebaseUpdates)
		}
	}
	prep.exitCS()
	if concurrentNative {
		prep.finishInFlight(mustRecord, prep.hookAssignedSeq)
	}
	if !concurrentNative && guards != nil && recorded != nil {
		if mustRecord && !prep.hookRecorded {
			prep.hookRecorded = true
			newSeq := tx.manager.txnSeq.Add(1)
			tx.recordCommittedKeysLocked(newSeq)
		}
		if err == nil {
			guards.unlockCommitMu()
		}
	}
	if recorded != nil && prep.hookRecorded {
		*recorded = true
	}
	if err != nil {
		if errors.Is(err, ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(err) || prep.hookLogicalInstalled {
			return false, err
		}
		if errors.Is(err, backenddb.ErrTxnTooOld) || errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) || errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) || errors.Is(err, ErrCollectionNotFound) {
			if retryPrePubRebase != nil && prep.hookRebaseShardMask != 0 && !prep.hookLogicalInstalled && prep.hookAssignedSeq == 0 && !errors.Is(err, ErrCollectionNotFound) {
				*retryPrePubRebase = true
			}
			return false, ErrTxnConflict
		}
		if projected != nil && projectedRefusal != nil {
			*projected = projectedRefusal
		}
		return false, err
	}
	return true, nil
}

type txnLegacyCollectionCommit struct {
	col           *Collection
	meta          CollectionMeta
	catalog       *collectionCatalog
	plan          *directBufferedInsertPlan
	docCountDelta int64
	startIndex    int
	endIndex      int
}

func (tx *Transaction) commitLegacyLocked(ctx context.Context, replayIntent *backenddb.CommandWALIntent, validateOnly bool, swapState *txnSwapCommitState) (bool, error) {
	tx.clearNoopRebaseKeysLocked()
	var published bool
	err := tx.commitLegacyInnerLocked(ctx, replayIntent, validateOnly, &published, swapState)
	return published, err
}

func (tx *Transaction) commitLegacyInnerLocked(ctx context.Context, replayIntent *backenddb.CommandWALIntent, validateOnly bool, legacyPublished *bool, swapState *txnSwapCommitState) error {
	m := tx.manager
	var (
		swapAllNames        []string
		swapAllSet          map[string]struct{}
		swapCoordsByName    map[string]*collectionSchemaCoordinator
		swapDomainsByName   map[string][]*collectionWriteDomain
		swapDetachedBufs    []legacyDetachedSwapBuf
		swapDetachedWorkers []*BackgroundColumnCompactionController
		swapRetirePending   bool
	)
	if swapState != nil {
		swapAllNames = swapCollectionAllNames(swapState.swaps)
		swapAllSet = make(map[string]struct{}, len(swapAllNames))
		for _, name := range swapAllNames {
			swapAllSet[name] = struct{}{}
		}
		swapCoordsByName = make(map[string]*collectionSchemaCoordinator, len(swapAllNames))
		swapDomainsByName = make(map[string][]*collectionWriteDomain, len(swapAllNames))
	}

	// Collect touched collections in deterministic sorted order.
	// Read-only swap participants (e.g., a replacement that was only read in tx)
	// are excluded from the separate DML lock/commit list because their read
	// expectations are validated under the swap locks; buffered writes to any
	// non-excluded swap participant remain rejected with ErrTxnConflict.
	allNames := make([]string, 0, tx.colCountLocked())
	var swapWriteClash bool
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		if tx.isColSkippedForDMLCommitLocked(name, st) {
			return true
		}
		if swapState != nil {
			if _, clash := swapAllSet[name]; clash {
				if st != nil && st.hasWrites {
					swapWriteClash = true
					return false
				}
				return true
			}
		}
		allNames = append(allNames, name)
		return true
	})
	if swapWriteClash {
		return ErrTxnConflict
	}
	sort.Strings(allNames)
	// Deferred BEFORE schemaUnlocks/mutationUnlocks/unlockDomains so LIFO
	// executes finishRetireLegacySwappedCollections strictly AFTER every lock
	// is released.
	defer func() {
		if swapRetirePending {
			m.finishRetireLegacySwappedCollections(swapAllNames, swapDomainsByName, swapDetachedBufs, swapDetachedWorkers)
		}
	}()

	// Acquire per-collection schema locks in deterministic sorted order across
	// both swap names (exclusive Lock) and DML-only collections (shared RLock),
	// matching createIndexOnce's schemaMu -> mutationMu -> domain.mu hierarchy.
	schemaUnlocks := make([]func(), 0, len(allNames)+len(swapAllNames))
	defer func() {
		for i := len(schemaUnlocks) - 1; i >= 0; i-- {
			schemaUnlocks[i]()
		}
	}()
	if swapState == nil {
		for _, name := range allNames {
			st := tx.lookupColLocked(name)
			domain := st.legacyDomain
			if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			schemaUnlocks = append(schemaUnlocks, st.col.lockCollectionSchemaRead())
		}
	} else {
		lockNames := make([]string, 0, len(allNames)+len(swapAllNames))
		lockNames = append(lockNames, allNames...)
		lockNames = append(lockNames, swapAllNames...)
		sort.Strings(lockNames)
		seenWriteCoords := make(map[*collectionSchemaCoordinator]struct{}, len(swapAllNames))
		for _, name := range lockNames {
			if _, isSwap := swapAllSet[name]; isSwap {
				coord := collectionSchemaCoordinatorForDBCollection(m.db, name)
				swapCoordsByName[name] = coord
				if replayIntent == nil && coord != nil {
					if _, dup := seenWriteCoords[coord]; !dup {
						seenWriteCoords[coord] = struct{}{}
						c := coord
						c.schemaMu.Lock()
						schemaUnlocks = append(schemaUnlocks, func() { c.schemaMu.Unlock() })
					}
				}
				continue
			}
			st := tx.lookupColLocked(name)
			domain := st.legacyDomain
			if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			schemaUnlocks = append(schemaUnlocks, st.col.lockCollectionSchemaRead())
		}
		// Pre-flight swap freshness & catalog validation before flushing domains.
		for i, spec := range swapState.swaps {
			if i < len(swapState.expectations) && swapState.expectations[i].active {
				if err := swapState.expectations[i].checkLegacyDomain(m, spec.Target); err != nil {
					return err
				}
				if err := swapState.expectations[i].checkColVerConflict(); err != nil {
					return err
				}
			}
		}
		preSnap := m.db.AcquireSnapshot()
		if preSnap == nil {
			return backenddb.ErrClosed
		}
		for i, spec := range swapState.swaps {
			preTarget, err := loadCollectionCatalog(preSnap, spec.Target)
			if err != nil {
				_ = preSnap.Close()
				return err
			}
			preRepl, err := loadCollectionCatalog(preSnap, spec.Replacement)
			if err != nil {
				_ = preSnap.Close()
				return err
			}
			var preBak *collectionCatalog
			if spec.Backup != "" {
				preBak, err = loadCollectionCatalog(preSnap, spec.Backup)
				if err != nil {
					_ = preSnap.Close()
					return err
				}
			}
			if preTarget == nil || preRepl == nil {
				_ = preSnap.Close()
				if replayIntent != nil {
					if err := m.withCommandWALPublishCoordinatorForIntent(replayIntent, func() error {
						return m.db.PublishStagedCommandWALNoop(replayIntent, false)
					}); err != nil {
						return err
					}
					swapState.result = SwapCollectionsResult{Published: true}
					*legacyPublished = true
					return nil
				}
				if preTarget == nil && i < len(swapState.expectations) && swapState.expectations[i].active {
					return ErrTxnConflict
				}
				return ErrCollectionNotFound
			}
			if i < len(swapState.expectations) && swapState.expectations[i].active {
				if err := swapState.expectations[i].checkLegacyIncarnation(preSnap, spec.Target); err != nil {
					_ = preSnap.Close()
					return err
				}
			}
			if err := validateRenameCollectionMeta(spec.Target, preTarget.meta); err != nil {
				_ = preSnap.Close()
				return err
			}
			if err := validateRenameCollectionMeta(spec.Replacement, preRepl.meta); err != nil {
				_ = preSnap.Close()
				return err
			}
			if preBak != nil {
				_ = preSnap.Close()
				return ErrCollectionExists
			}
		}
		_ = preSnap.Close()

		if replayIntent == nil {
			for _, name := range swapAllNames {
				domains := collectRetiringDomainsForCollection(m, swapCoordsByName[name], name)
				swapDomainsByName[name] = domains
				for _, domain := range domains {
					if err := flushCollectionWriteDomain(m.db, domain); err != nil {
						return err
					}
				}
			}
		}
	}

	mutationUnlocks := make([]collectionMutationUnlock, 0, len(allNames))
	defer func() {
		for i := len(mutationUnlocks) - 1; i >= 0; i-- {
			mutationUnlocks[i].Unlock()
		}
	}()
	for _, name := range allNames {
		st := tx.lookupColLocked(name)
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
			return ErrTxnConflict
		}
		mutationUnlocks = append(mutationUnlocks, st.col.lockMutation())
	}

	// Verify every touched collection still has the same write-domain identity
	// (not dropped or replaced) before pre-flushing.
	for _, name := range allNames {
		st := tx.lookupColLocked(name)
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
			return ErrTxnConflict
		}
		if err := retryOrderedRootPublishConflict(st.col.flushBufferedWrites); err != nil {
			if domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			return err
		}
	}

	// Acquire writeDomain.mu for all touched collections in deterministic sorted
	// order so no concurrent non-transactional write can interleave between
	// flush, liveSnap conflict check, atomic publish, and domain cache update.
	lockedDomains := make([]*collectionWriteDomain, 0, len(allNames))
	unlockDomains := func() {
		for i := len(lockedDomains) - 1; i >= 0; i-- {
			lockedDomains[i].mu.Unlock()
		}
		lockedDomains = lockedDomains[:0]
	}
	defer func() { unlockDomains() }()

	for {
		var asyncCol *Collection
		for _, name := range allNames {
			st := tx.lookupColLocked(name)
			domain := st.legacyDomain
			if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			domain.mu.Lock()
			lockedDomains = append(lockedDomains, domain)
			if domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			if domain.indexedAsyncFlushRunning() {
				asyncCol = st.col
				break
			}
		}
		if asyncCol != nil {
			unlockDomains()
			if err := retryOrderedRootPublishConflict(asyncCol.flushBufferedWrites); err != nil {
				return err
			}
			continue
		}
		break
	}

	// Re-flush any non-transactional writes that arrived before domain.mu.Lock().
	for _, name := range allNames {
		col := tx.lookupColLocked(name).col
		if domain := col.writeDomain; domain != nil {
			if err := retryOrderedRootPublishConflict(func() error {
				return col.flushBufferedWritesLocked(domain)
			}); err != nil {
				return err
			}
		}
	}

	liveSnap := m.db.AcquireSnapshot()
	if liveSnap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = liveSnap.Close() }()

	// 1. Conflict check across all written (and optionally read) keys.
	var (
		legacyRebaseOutcomes map[txnKeyID]txnRebaseOutcome
		fastPathCount        uint64
		rebasedCount         uint64
	)
	liveCatalogs := make(map[string]*collectionCatalog, len(allNames))
	for _, colName := range allNames {
		st := tx.lookupColLocked(colName)
		cat, err := st.col.catalogForSnapshotWithWriteDomainLocked(liveSnap)
		if err != nil {
			return err
		}
		if cat == nil {
			return ErrTxnConflict
		}
		if normalizedDocumentFormat(cat.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			return fmt.Errorf("%w: collection %q uses template-v1 document format not supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		if columnStoreWriteEnabled(cat.meta) || cat.meta.Options.ColumnSidecars != nil {
			return fmt.Errorf("%w: collection %q uses typed storage not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		if len(cat.rootOverlays) > 0 || collectionMetaUsesIndexedOverlayRoots(cat.meta) {
			return fmt.Errorf("%w: collection %q uses buffered indexed overlay roots not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		liveCatalogs[colName] = cat

		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			if tx.checkCollectionVersionConflictLocked(colName) {
				return ErrTxnConflict
			}
			var snapPrimaryRoot uint64
			if st.view != nil && st.view.catalog != nil {
				snapPrimaryRoot = st.view.catalog.rootID(st.view.catalog.primaryRootName)
			}
			if cat.rootID(cat.primaryRootName) != snapPrimaryRoot {
				return ErrTxnConflict
			}
		}

		checkKey := func(docKey string, allowRebase bool) error {
			if allowRebase {
				w, _ := st.staged.getWriteString(docKey)
				var rebaseFn TxnReadCommittedRebaseFunc
				isRebase := w.rebaseBatch != nil
				if !isRebase && len(st.rebases) > 0 {
					rebaseFn, isRebase = st.rebases[docKey]
				}
				if isRebase {
					liveDoc, liveFound, err := collectionGetAppendAtCatalogRoot(liveSnap, cat, cat.primaryRootName, []byte(docKey), nil)
					if err != nil {
						return err
					}
					out, fast, rbErr := tx.resolveRebaseWriteAtCommitLocked(st, &w, liveDoc, liveFound, rebaseFn, true, validateOnly)
					if rbErr != nil {
						return rbErr
					}
					if fast {
						fastPathCount++
					} else {
						rebasedCount++
					}
					if legacyRebaseOutcomes == nil {
						legacyRebaseOutcomes = make(map[txnKeyID]txnRebaseOutcome, st.rebaseCount())
					}
					rk := txnKeyID{collection: colName, docID: docKey}
					legacyRebaseOutcomes[rk] = out
					if !out.changed && !validateOnly {
						tx.markNoopRebaseKeyLocked(rk)
					}
					return nil
				}
			}
			if tx.checkKeyVersionConflictLocked(colName, docKey) {
				return ErrTxnConflict
			}
			liveDoc, liveFound, err := collectionGetAppendAtCatalogRoot(liveSnap, cat, cat.primaryRootName, []byte(docKey), nil)
			if err != nil {
				return err
			}
			b, _ := st.staged.getBaselineString(docKey)
			if b.existed != liveFound || (b.existed && !bytes.Equal(b.doc, liveDoc)) {
				return ErrTxnConflict
			}
			return nil
		}

		var checkErr error
		st.staged.forEachWrite(func(docKey string, _ txnStagedWrite) bool {
			if err := checkKey(docKey, true); err != nil {
				checkErr = err
				return false
			}
			return true
		})
		if checkErr != nil {
			return checkErr
		}
		if tx.shouldValidateReadsLocked() {
			for docKey := range st.reads {
				if st.staged.hasWriteString(docKey) {
					continue
				}
				if st.isRebaseKey(docKey) {
					continue
				}
				if err := checkKey(docKey, false); err != nil {
					return err
				}
			}
		}
	}
	if rebasedCount > 0 {
		tx.runRebaseAttemptReleasesLocked()
	}

	// 2. Build sorted root deltas for each written collection.
	var (
		allOrdered     []backenddb.OrderedRootDeltaBatchPublishInput
		allRootNames   []string
		commits        []txnLegacyCollectionCommit
		batchesToClose []*batch.Batch
		planReleases   []func()
		txnBatches     []commitlog.CollectionTxnBatch
	)
	defer func() {
		for _, fn := range planReleases {
			fn()
		}
	}()
	defer func() {
		for _, b := range batchesToClose {
			_ = b.Close()
		}
	}()

	for _, colName := range allNames {
		st := tx.lookupColLocked(colName)
		if !st.hasWrites || st.staged.writesLen() == 0 {
			continue
		}
		cat := liveCatalogs[colName]
		meta := cat.meta
		planner, err := nativeJSONInsertPlanner(meta)
		if err != nil {
			return err
		}
		runtimes, err := planner.indexRuntimes()
		if err != nil {
			return err
		}

		sortedItems, _ := st.staged.appendSortedWriteItems(nil)

		changed := make([]preparedBatchUpdate, 0, len(sortedItems))
		replacedIDs := make(map[string]struct{}, len(sortedItems))
		var docCountDelta int64

		for idx, it := range sortedItems {
			ei := int(it.idx)
			e := &st.staged.entries[ei]
			k := st.staged.keyString(ei)
			w := e.write
			b := e.baseline
			snapExists := b.existed
			snapDoc := b.doc
			targetDoc := w.document
			isRebase := w.rebaseBatch != nil
			if !isRebase && len(st.rebases) > 0 {
				_, isRebase = st.rebases[k]
			}
			if isRebase {
				out := legacyRebaseOutcomes[txnKeyID{collection: colName, docID: k}]
				if !out.changed {
					continue
				}
				snapExists = true
				snapDoc = out.oldDoc
				targetDoc = out.doc
			}

			if w.op == txnOpDelete && !snapExists {
				// Inserted then deleted within the same transaction -> net no-op.
				continue
			}

			var item preparedBatchUpdate
			item.itemIndex = idx
			item.documentID = w.docID
			if snapExists {
				replacedIDs[k] = struct{}{}
				item.oldPrimaryValue = snapDoc
				if len(runtimes) > 0 {
					oldState, err := orderedIndexStateForDocument(snapDoc, runtimes, planner.options)
					if err != nil {
						return err
					}
					item.oldState = oldState
				}
			}

			if w.op == txnOpPut {
				if !snapExists {
					docCountDelta++
				}
				doc := tx.cloneDocBytesLocked(targetDoc)
				item.document = doc
				item.primaryDocument = doc
				item.hasPrimaryDocument = true
				if len(runtimes) > 0 {
					newState, err := orderedIndexStateForDocument(targetDoc, runtimes, planner.options)
					if err != nil {
						return err
					}
					item.newState = newState
				}
			} else if snapExists {
				docCountDelta--
			}

			if len(runtimes) > 0 {
				item.indexStateChanged = !orderedDocumentIndexStatesEqual(item.oldState, item.newState)
				for rIdx := range runtimes {
					if orderedDocumentIndexRuntimeChanged(item.oldState, item.newState, rIdx) {
						if rIdx < 64 {
							item.changedIndexes |= uint64(1) << uint(rIdx)
						}
					}
				}
			}

			changed = append(changed, item)
		}

		if len(changed) == 0 {
			continue
		}
		if !validateOnly && m.db.CommandWALEnabled() && replayIntent == nil {
			var (
				puts    []commitlog.CollectionDocument
				deletes [][]byte
			)
			for i := range changed {
				if changed[i].hasPrimaryDocument {
					puts = append(puts, commitlog.CollectionDocument{
						ID:       changed[i].documentID,
						Document: changed[i].primaryDocument,
					})
				} else {
					deletes = append(deletes, changed[i].documentID)
				}
			}
			txnBatches = append(txnBatches, commitlog.CollectionTxnBatch{
				Collection: colName,
				Puts:       puts,
				Deletes:    deletes,
			})
		}

		// Validate unique secondary index constraints against both intra-txn
		// writes and existing persisted secondary index roots.
		if len(cat.meta.TextIndexes) > 0 {
			return fmt.Errorf("%w: collection %q has text indexes not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		if err := validateTxnUniqueIndexes(liveSnap, cat, colName, runtimes, changed, replacedIDs); err != nil {
			return err
		}
		if validateOnly {
			continue
		}

		plan, releasePlan, err := buildNativeCRUDFinalPlanPooled(colName, planner.options, runtimes, changed, len(changed), 2+len(runtimes))
		if err != nil {
			return err
		}
		planReleases = append(planReleases, releasePlan)

		startIdx := len(allOrdered)

		// Primary root delta batch.
		primaryBatch, err := directEntriesToBatch(plan.primaryEntries)
		if err != nil {
			return err
		}
		batchesToClose = append(batchesToClose, primaryBatch)
		allOrdered = append(allOrdered, backenddb.OrderedRootDeltaBatchPublishInput{
			BaseRoot:             cat.rootID(plan.primaryRootName),
			Delta:                primaryBatch,
			StoragePolicy:        planner.options.dataStoragePolicy,
			CheckInlineThreshold: true,
		})
		allRootNames = append(allRootNames, plan.primaryRootName)

		// Index state root delta batch (if any).
		if len(plan.indexStateEntries) > 0 {
			stateBatch, err := directEntriesToBatch(plan.indexStateEntries)
			if err != nil {
				return err
			}
			batchesToClose = append(batchesToClose, stateBatch)
			allOrdered = append(allOrdered, backenddb.OrderedRootDeltaBatchPublishInput{
				BaseRoot:             cat.rootID(plan.indexStateRootName),
				Delta:                stateBatch,
				StoragePolicy:        planner.options.indexStateStoragePolicy,
				CheckInlineThreshold: true,
			})
			allRootNames = append(allRootNames, plan.indexStateRootName)
		}

		// Secondary index root delta batches.
		for i := range plan.secondaryRootPlans {
			sec := &plan.secondaryRootPlans[i]
			secBatch, err := secondaryEntriesToBatch(sec.entries)
			if err != nil {
				return err
			}
			batchesToClose = append(batchesToClose, secBatch)
			allOrdered = append(allOrdered, backenddb.OrderedRootDeltaBatchPublishInput{
				BaseRoot:             cat.rootID(sec.rootName),
				Delta:                secBatch,
				StoragePolicy:        runtimes[sec.runtimeIdx].def.storagePolicy,
				CheckInlineThreshold: true,
			})
			allRootNames = append(allRootNames, sec.rootName)
		}

		commits = append(commits, txnLegacyCollectionCommit{
			col:           st.col,
			meta:          meta,
			catalog:       cat,
			plan:          plan,
			docCountDelta: docCountDelta,
			startIndex:    startIdx,
			endIndex:      len(allOrdered),
		})
	}

	if validateOnly {
		return nil
	}

	var (
		swapEntryMap           map[string]systemTargetEntry
		swapLoaded             []legacySwapLoaded
		swapInstalled          []CollectionSwapInstalledState
		capturedBackupPolicies []RLSPolicy
		rollbackBackupRLS      = func() {}
	)
	if swapState != nil {
		var readOnlyExps []txnCollectionFreshnessExpectation
		if len(swapState.readExpectations) > 0 {
			writtenSet := make(map[string]struct{}, len(commits))
			for _, c := range commits {
				writtenSet[c.col.name] = struct{}{}
			}
			for _, re := range swapState.readExpectations {
				if _, written := writtenSet[re.name]; !written || !re.identityOnly {
					readOnlyExps = append(readOnlyExps, re)
				}
			}
		}
		if replayIntent == nil {
			var rlsErr error
			swapState.swaps, rlsErr = prepareSwapSpecsForReplacementRLS(m, swapState.swaps)
			if rlsErr != nil {
				return rlsErr
			}
			capturedBackupPolicies = captureSwapBackupRLSPolicies(m, swapState.swaps)
		}
		var swapNoop bool
		var swapErr error
		swapEntryMap, swapLoaded, swapInstalled, swapNoop, swapErr = loadAndBuildLegacySwapEntries(
			m,
			liveSnap,
			swapState.swaps,
			swapState.expectations,
			nil,
			readOnlyExps,
			capturedBackupPolicies,
			replayIntent != nil,
		)
		if swapErr != nil {
			return swapErr
		}
		if swapNoop {
			if err := m.withCommandWALPublishCoordinatorForIntent(replayIntent, func() error {
				return m.db.PublishStagedCommandWALNoop(replayIntent, false)
			}); err != nil {
				return err
			}
			swapState.result = SwapCollectionsResult{Published: true}
			*legacyPublished = true
			return nil
		}
		if replayIntent == nil {
			defer func() {
				if !swapState.result.Published && !swapState.result.Ambiguous {
					rollbackBackupRLS()
				}
			}()
		}
	}

	if len(allOrdered) == 0 && swapState == nil {
		*legacyPublished = false
		tx.addRebaseCommitStats(fastPathCount, rebasedCount)
		if replayIntent != nil {
			return m.withCommandWALPublishCoordinatorForIntent(replayIntent, func() error {
				return m.db.PublishStagedCommandWALNoop(replayIntent, false)
			})
		}
		return nil
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	// 3. Single atomic COW B+Tree + system catalog commit across ALL collections.
	countCoords := make([]*collectionSchemaCoordinator, len(commits))
	for i := range commits {
		if commits[i].docCountDelta == 0 {
			continue
		}
		if coord := commits[i].col.collectionSchemaCoordinator(); coord != nil {
			coord.liveDocCount.beginMutation()
			countCoords[i] = coord
		}
	}
	var (
		newSystemRoot uint64
		newRootIDs    []uint64
		publishErr    error
		published     bool
		swapOutcome   SwapCollectionsResult
	)
	defer func() {
		for i, coord := range countCoords {
			if coord == nil {
				continue
			}
			if published {
				coord.liveDocCount.endMutation(commits[i].docCountDelta)
			} else if publishErr != nil && (backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous)) {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}
	}()
	var intent *backenddb.CommandWALIntent
	var preCommitSeq uint64
	buildSystemDelta := func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		preCommitSeq = 0
		if len(rootIDs) != len(allRootNames) {
			return nil, fmt.Errorf("collections: txn root count mismatch: got %d want %d", len(rootIDs), len(allRootNames))
		}
		updates := make(map[string][]byte, len(allRootNames)+len(commits))
		for i, rootName := range allRootNames {
			updates[systemCollectionRootKey(rootName)] = encodeRootID(rootIDs[i])
		}
		for _, c := range commits {
			cRootNames := allRootNames[c.startIndex:c.endIndex]
			if err := c.col.addDocumentMutationGenerationUpdate(updates, c.meta, cRootNames); err != nil {
				return nil, err
			}
		}
		// Only serialized Command-WAL publishes hold writeMu + commitMu
		// exclusively from buildSystemDelta through commit finalization.
		// Non-WAL optimistic publishes may rebase CommitSeq concurrently.
		if intent != nil && m.db != nil {
			if state, ok := m.db.StateToken(); ok && state.CommitSeq != 0 {
				preCommitSeq = state.CommitSeq
			}
		}
		if swapState == nil {
			return buildSystemDeltaIterator(updates)
		}
		finalSwapMap, incErr := finalizeLegacySwapBackupIncarnations(m.db, swapEntryMap, swapLoaded, swapInstalled)
		if incErr != nil {
			return nil, incErr
		}
		if replayIntent == nil {
			rollbackBackupRLS()
			rollbackBackupRLS = bindSwapBackupRLSPoliciesWithCaptured(m, swapState.swaps, swapInstalled, capturedBackupPolicies)
		}
		merged := make(map[string]systemTargetEntry, len(finalSwapMap)+len(updates))
		for k, entry := range finalSwapMap {
			merged[k] = entry
		}
		for k, v := range updates {
			merged[k] = systemTargetEntry{
				key:   []byte(k),
				value: v,
				flags: node.FlagInline,
			}
		}
		entries := make([]systemTargetEntry, 0, len(merged))
		for _, entry := range merged {
			entries = append(entries, entry)
		}
		sort.Slice(entries, func(i, j int) bool {
			return bytes.Compare(entries[i].key, entries[j].key) < 0
		})
		return &systemTargetIterator{entries: entries}, nil
	}
	if m.db.CommandWALEnabled() || replayIntent != nil {
		intent = replayIntent
		if intent == nil {
			if swapState != nil {
				payload, err := commitlog.EncodeCatalogSwapCollectionsWithTxnPayload(
					swapSpecsToCommandWALEntriesWithPolicies(swapState.swaps, capturedBackupPolicies),
					txnBatches,
				)
				if err != nil {
					return err
				}
				intent, err = m.db.NewTrustedCommandWALIntent(
					commitlog.CommandKindCatalogSwapCollections,
					commitlog.CommandScopeCatalog,
					commitlog.PayloadFormatCatalogSwapCollectionsV1,
					payload,
				)
				if err != nil {
					return err
				}
			} else {
				payload, err := commitlog.EncodeCollectionTxnBatchPayload(txnBatches)
				if err != nil {
					return err
				}
				intent, err = m.db.NewTrustedCommandWALIntent(
					commitlog.CommandKindCollectionTxnBatch,
					commitlog.CommandScopeCollection,
					commitlog.PayloadFormatCollectionTxnBatchV1,
					payload,
				)
				if err != nil {
					return err
				}
			}
		}
	}
	func() {
		var csCaptured bool
		if replayIntent == nil {
			var csExclusive bool
			csCaptured, csExclusive = m.enterChangeStreamCommit()
			defer m.exitChangeStreamCommit(csExclusive)
		}
		if len(allOrdered) == 0 && swapState != nil {
			if intent != nil {
				publishErr = retryOrderedRootPublishConflict(func() error {
					return m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
						var pubErr error
						newSystemRoot, newRootIDs, pubErr = m.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(
							nil,
							nil,
							intent,
							func(_ backenddb.CommandWALPublishContext, rIDs []uint64) (iterator.UnsafeIterator, error) {
								return buildSystemDelta(rIDs)
							},
						)
						return pubErr
					})
				})
			} else {
				publishErr = retryOrderedRootPublishConflict(func() error {
					var pubErr error
					newSystemRoot, newRootIDs, pubErr = m.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(
						nil,
						buildSystemDelta,
					)
					return pubErr
				})
			}
		} else if intent != nil {
			publishErr = retryOrderedRootPublishConflict(func() error {
				return m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
					var pubErr error
					newSystemRoot, newRootIDs, pubErr = m.db.PublishStagedOrderedRootDeltaBatchGroupWithCommandWALAndSystemDeltaBuilder(
						allOrdered,
						intent,
						buildSystemDelta,
					)
					return pubErr
				})
			})
		} else {
			publishErr = retryOrderedRootPublishConflict(func() error {
				var pubErr error
				newSystemRoot, newRootIDs, pubErr = m.db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
					allOrdered,
					buildSystemDelta,
				)
				return pubErr
			})
		}
		if swapState != nil {
			if publishErr == nil {
				swapOutcome.Published = true
				if replayIntent == nil {
					if hookRes, hookErr, fired := runTestSwapAfterPublishErrHook(false, swapState.swaps); fired && hookErr != nil {
						swapOutcome = hookRes
						publishErr = hookErr
					}
				}
			} else if backenddb.CommitPublicationAccepted(publishErr) {
				swapOutcome.Published = true
			} else if errors.Is(publishErr, ErrCommitAmbiguous) {
				swapOutcome.Ambiguous = true
			}
			if replayIntent == nil && (publishErr == nil || swapOutcome.Published || swapOutcome.Ambiguous) {
				m.attachSwapBackupPrivateStagingLeases(swapState.swaps, swapInstalled)
			}
			swapOutcome.Installed = swapInstalled
			swapState.result = swapOutcome
			if replayIntent == nil && (publishErr == nil || swapOutcome.Published) {
				for i, spec := range swapState.swaps {
					clearInc := spec.ClearReplacementRLSIncarnation
					if clearInc == 0 && i < len(swapInstalled) {
						clearInc = swapInstalled[i].installedIncarnation()
					}
					if clearInc != 0 {
						invalidateHistory := spec.ReplacementLease == nil
						m.restoreSwapBackupRLSPolicyByIncarnationWithHistory(spec.Replacement, clearInc, invalidateHistory)
						restoreSwapBackupRLSPolicyForDBIncarnationWithHistory(m.rawBackendDB(), spec.Replacement, clearInc, invalidateHistory)
					}
					if spec.ReplacementLease != nil {
						spec.ReplacementLease.consumeOnSwapPublication()
					}
				}
			}
			if replayIntent == nil && (publishErr == nil || swapOutcome.Published) && csCaptured {
				tx.emitSwapAndDocChangeStreamEventsLocked(swapState.swaps, swapInstalled, legacyRebaseOutcomes)
			}
		} else if replayIntent == nil && (publishErr == nil || backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous)) && csCaptured {
			tx.emitChangeStreamEventsLocked(legacyRebaseOutcomes)
		}
	}()
	if swapState != nil && (publishErr == nil || swapOutcome.Published || swapOutcome.Ambiguous) {
		swapDetachedBufs, swapDetachedWorkers = m.retireLegacySwappedCollectionsLocked(swapAllNames, swapLoaded, swapCoordsByName, swapDomainsByName)
		swapRetirePending = true
	}
	if publishErr != nil {
		if backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous) {
			tx.addRebaseCommitStats(fastPathCount, rebasedCount)
			tx.recordCommittedKeysLocked(m.txnSeq.Add(1))
		}
		return publishErr
	}
	published = true
	*legacyPublished = true
	tx.addRebaseCommitStats(fastPathCount, rebasedCount)

	// 4. Refresh cached catalogs on all touched collections.
	var publishedCommitSeq uint64
	if intent != nil {
		publishedCommitSeq = publishedCommitSeqFromPreCommit(preCommitSeq)
	}
	var resolvedCommitSeq uint64
	if len(commits) > 0 {
		resolvedCommitSeq = commits[0].col.commitSeqForPublishedSystemRoot(newSystemRoot, publishedCommitSeq)
	}
	for _, c := range commits {
		cRootNames := allRootNames[c.startIndex:c.endIndex]
		cRootIDs := newRootIDs[c.startIndex:c.endIndex]
		nextCatalog := cloneCatalogWithRootUpdates(c.catalog, c.meta, cRootNames, cRootIDs)
		c.col.rememberCatalogAtSystemRootWithCommitSeq(newSystemRoot, resolvedCommitSeq, nextCatalog)
		if domain := c.col.writeDomain; domain != nil {
			domain.loaded = true
			domain.meta = c.meta
			domain.catalog = nextCatalog
			domain.baseCommitSeq = resolvedCommitSeq
			domain.baseSystemRoot = newSystemRoot
			domain.primaryRoot = nextCatalog.rootID(collectionPrimaryRootName(c.meta.Name))
			domain.publishCatalogCacheLocked()
		}
	}

	return nil
}

func directEntriesToBatch(entries []directBufferedRootEntry) (*batch.Batch, error) {
	b := batch.New(nil, int(^uint(0)>>1))
	for i := range entries {
		e := &entries[i]
		if e.flags&node.FlagTombstone != 0 {
			if err := b.Delete(e.key); err != nil {
				_ = b.Close()
				return nil, err
			}
		} else {
			if err := b.Set(e.key, e.value); err != nil {
				_ = b.Close()
				return nil, err
			}
		}
	}
	return b, nil
}

func secondaryEntriesToBatch(entries []directBufferedSecondaryRootEntry) (*batch.Batch, error) {
	b := batch.New(nil, int(^uint(0)>>1))
	for i := range entries {
		e := &entries[i]
		if e.tombstone {
			if err := b.Delete(e.key); err != nil {
				_ = b.Close()
				return nil, err
			}
		} else {
			if err := b.Set(e.key, nil); err != nil {
				_ = b.Close()
				return nil, err
			}
		}
	}
	return b, nil
}

func validateTxnUniqueIndexes(
	snap *backenddb.Snapshot,
	cat *collectionCatalog,
	colName string,
	runtimes []indexRuntime,
	changed []preparedBatchUpdate,
	replacedIDs map[string]struct{},
) error {
	for rIdx, r := range runtimes {
		if !r.def.unique {
			continue
		}
		seen := make(map[string]struct{}, len(changed))
		rootName := collectionSecondaryRootName(colName, r.def.name)
		rootID := cat.rootID(rootName)
		for i := range changed {
			item := &changed[i]
			if item.document == nil {
				continue
			}
			vals := item.newState.valuesAt(rIdx)
			for _, encodedVal := range vals {
				k := string(encodedVal)
				if _, dup := seen[k]; dup {
					return ErrUniqueIndexConflict
				}
				seen[k] = struct{}{}
				if rootID == 0 {
					continue
				}
				// Probe persisted unique index using the canonical secondary index key prefix.
				_, prefix, err := appendIndexValuePrefixSlice(make([]byte, 0, 2+len(encodedVal)), encodedVal)
				if err != nil {
					return err
				}
				it, err := collectionIteratorAtCatalogRoot(snap, cat, rootName, prefix, prefixEnd(prefix), true)
				if err != nil {
					return err
				}
				if it != nil {
					for it.Valid() {
						key := it.Key()
						if !bytes.HasPrefix(key, prefix) {
							break
						}
						ownerID, idErr := indexKeyDocumentID(r.def.valueType, key)
						if idErr != nil {
							_ = it.Close()
							return idErr
						}
						if !it.IsDeleted() {
							if _, willBeReplaced := replacedIDs[string(ownerID)]; !willBeReplaced {
								_ = it.Close()
								return ErrUniqueIndexConflict
							}
						}
						it.Next()
					}
					iterErr := it.Error()
					_ = it.Close()
					if iterErr != nil {
						return iterErr
					}
				}
			}
		}
	}
	return nil
}

func retryOrderedRootPublishConflict(fn func() error) error {
	const maxAttempts = 16
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = fn()
		if err == nil || !isRetriableOrderedRootPublishConflict(err) {
			return err
		}
	}
	return err
}

func (tx *Transaction) buildChangeStreamDraftsLocked(colName string, rebaseOutcomes map[txnKeyID]txnRebaseOutcome) []changeEventDraft {
	st := tx.lookupColLocked(colName)
	if st == nil || !st.hasWrites || st.staged.writesLen() == 0 || st.meta.PrivateStaging || st.col.isPrivateStagingHandle() {
		return nil
	}
	sortedItems, _ := st.staged.appendSortedWriteItems(nil)
	format := st.meta.Options.DocumentFormat
	if format == "" {
		format = DocumentFormatJSON
	}
	reqRLS := st.meta.RequiresRLS || (st.col != nil && st.col.currentMeta().RequiresRLS)
	drafts := make([]changeEventDraft, 0, len(sortedItems))
	for _, it := range sortedItems {
		ei := int(it.idx)
		e := &st.staged.entries[ei]
		k := st.staged.keyString(ei)
		w := e.write
		existed := e.baseline.existed
		if out, hasOutcome := rebaseOutcomes[txnKeyID{collection: colName, docID: k}]; hasOutcome {
			if !out.changed {
				continue
			}
			w.document = out.doc
			if len(out.oldDoc) > 0 {
				w.priorDocument = out.oldDoc
			}
			existed = true
		} else if w.noopRebase {
			continue
		}
		switch w.op {
		case txnOpPut:
			op := ChangeOpInsert
			var priorDoc []byte
			if existed {
				if w.changeOp == txnChangeOpUpdate {
					op = ChangeOpUpdate
					priorDoc = w.priorDocument
				} else {
					op = ChangeOpReplace
				}
			}
			drafts = append(drafts, changeEventDraft{
				op:             op,
				collection:     colName,
				docID:          w.docID,
				fullDocument:   w.document,
				priorDocument:  priorDoc,
				documentFormat: format,
				requiresRLS:    reqRLS,
			})
		case txnOpDelete:
			if existed {
				priorDoc := w.priorDocument
				if len(priorDoc) == 0 {
					priorDoc = e.baseline.doc
				}
				drafts = append(drafts, changeEventDraft{
					op:             ChangeOpDelete,
					collection:     colName,
					docID:          w.docID,
					priorDocument:  priorDoc,
					documentFormat: format,
					requiresRLS:    reqRLS,
				})
			}
		}
	}
	return drafts
}

func (tx *Transaction) collectChangeStreamDraftsLocked(rebaseOutcomes map[txnKeyID]txnRebaseOutcome) []changeEventDraft {
	if tx == nil || tx.colCountLocked() == 0 {
		return nil
	}
	colNames := make([]string, 0, tx.colCountLocked())
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		if st != nil && !tx.isColSkippedForDMLCommitLocked(name, st) && st.hasWrites && st.staged.writesLen() > 0 {
			colNames = append(colNames, name)
		}
		return true
	})
	if len(colNames) == 0 {
		return nil
	}
	sort.Strings(colNames)
	var drafts []changeEventDraft
	for _, colName := range colNames {
		drafts = append(drafts, tx.buildChangeStreamDraftsLocked(colName, rebaseOutcomes)...)
	}
	return drafts
}

func (tx *Transaction) emitChangeStreamEventsLocked(rebaseOutcomes map[txnKeyID]txnRebaseOutcome) {
	if tx == nil || tx.manager == nil || !tx.manager.changeStreamEnabled() {
		return
	}
	if drafts := tx.collectChangeStreamDraftsLocked(rebaseOutcomes); len(drafts) > 0 {
		tx.manager.emitChangeEvents(drafts)
	}
}

func (tx *Transaction) emitSwapAndDocChangeStreamEventsLocked(swaps []CollectionSwapSpec, installed []CollectionSwapInstalledState, rebaseOutcomes map[txnKeyID]txnRebaseOutcome) {
	if tx == nil || tx.manager == nil || !tx.manager.changeStreamEnabled() {
		return
	}
	drafts := buildSwapCollectionChangeEventDrafts(swaps, installed)
	drafts = append(drafts, tx.collectChangeStreamDraftsLocked(rebaseOutcomes)...)
	if len(drafts) > 0 {
		tx.manager.emitChangeEvents(drafts)
	}
}

func (tx *Transaction) collectionExistsInSnapshotLocked(collectionName string) (bool, error) {
	if tx.manager == nil || tx.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	if tx.manager.nativeJSON != nil {
		if tx.nativeCapture == nil {
			return false, nil
		}
		read, err := tx.manager.nativeJSON.captureFromSharedCapturePooled(tx.nativeCapture, collectionName)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
				return false, nil
			}
			return false, err
		}
		exists := read != nil && read.collection != nil
		_ = read.releasePooled()
		return exists, nil
	}
	if tx.snap == nil {
		return false, nil
	}
	cat, err := loadCollectionCatalog(tx.snap, collectionName)
	if err != nil {
		return false, err
	}
	return cat != nil && !cat.meta.PrivateStaging, nil
}

// CollectionExistsInTx reports whether collectionName currently exists within
// this transaction's snapshot+overlay view (accounting for staged CREATE/DROP
// TABLE DDL). Collections created concurrently after the transaction's snapshot
// are not reported as existing.
func (tx *Transaction) CollectionExistsInTx(collectionName string) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if st := tx.lookupColLocked(collectionName); st != nil {
		if st.stagedDropped {
			return false, nil
		}
		return st.stagedCreated || st.existedInSnap, nil
	}
	return tx.collectionExistsInSnapshotLocked(collectionName)
}

// StageCreateCollection stages a new collection in the transaction's overlay
// catalog without mutating CollectionManager until commit.
func (tx *Transaction) StageCreateCollection(meta CollectionMeta) error {
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	if err := ValidateCollectionName(meta.Name); err != nil {
		return err
	}
	if tx.manager.nativeJSON == nil && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		return fmt.Errorf("%w: collection %q uses template-v1 document format not supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}
	if tx.manager.nativeJSON == nil && (columnStoreWriteEnabled(meta) || meta.Options.ColumnSidecars != nil) {
		return fmt.Errorf("%w: collection %q uses typed storage not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}
	if columnStoreCanReconstructDocument(meta) || nativeColumnNeedsReconstruct(&meta) {
		return fmt.Errorf("%w: collection %q uses retained columnar storage not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}
	if collectionMetaUsesIndexedOverlayRoots(meta) {
		return fmt.Errorf("%w: collection %q uses buffered indexed overlay roots not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}

	if st := tx.lookupColLocked(meta.Name); st != nil {
		if !st.stagedDropped {
			return fmt.Errorf("%w: collections: collection %q already exists", ErrCollectionAlreadyExists, meta.Name)
		}
		st.lifecycleGen++
		st.stagedDropped = false
		st.stagedCreated = true
		st.schemaAltered = false
		st.indexAltered = false
		st.meta = *meta.copy()
		st.staged.clearAllWrites()
		if st.hasAnyRebases() {
			tx.rebaseSetSeq++
		}
		st.rebases = nil
		cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
		st.oversizedMaps &^= txnStateOversizedRebases
		if !st.staged.oversized && cap(st.staged.entries) <= txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps &^= txnStateOversizedStaged
		}
		st.hasWrites = false
		tx.clearLockedReadCacheLocked(st)
		return nil
	}
	if _, err := tx.manager.OpenCollection(meta.Name); err == nil {
		return fmt.Errorf("%w: collections: collection %q already exists", ErrCollectionAlreadyExists, meta.Name)
	} else if !errors.Is(err, ErrCollectionNotFound) {
		return err
	}
	copiedMeta := *meta.copy()
	st := getTxnCollectionState()
	st.name = meta.Name
	st.meta = copiedMeta
	st.origMeta = copiedMeta
	st.stagedCreated = true
	st.existedInSnap = false
	tx.setColLocked(meta.Name, st)
	return nil
}

// StageDropCollection stages a collection drop in the transaction's overlay
// catalog without mutating CollectionManager until commit.
func (tx *Transaction) StageDropCollection(name string) error {
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	if st := tx.lookupColLocked(name); st != nil {
		if st.stagedDropped {
			return ErrCollectionNotFound
		}
		if !st.stagedCreated && !st.existedInSnap {
			return ErrTxnConflict
		}
		st.lifecycleGen++
		st.stagedDropped = true
		st.stagedCreated = false
		st.schemaAltered = false
		st.indexAltered = false
		st.staged.clearAllWrites()
		if st.hasAnyRebases() {
			tx.rebaseSetSeq++
		}
		st.rebases = nil
		cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
		st.oversizedMaps &^= txnStateOversizedRebases
		if !st.staged.oversized && cap(st.staged.entries) <= txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps &^= txnStateOversizedStaged
		}
		st.hasWrites = false
		tx.clearLockedReadCacheLocked(st)
		return nil
	}
	st, err := tx.ensureCollectionLocked(name)
	if err != nil {
		if errors.Is(err, ErrTxnUnsupportedSchema) {
			col, oErr := tx.manager.OpenCollection(name)
			if oErr != nil {
				return oErr
			}
			var (
				snapInc                uint64
				nativeDocGen           uint64
				nativeSchemaHash       [32]byte
				nativeSchemaHashValid  bool
				legacyDomain           *collectionWriteDomain
				legacyPrimaryRoot      uint64
				legacyCatalog          *collectionCatalog
				legacyCatalogBaseline  bool
				legacyCatalogHash      [32]byte
				legacyCatalogHashValid bool
				snapLegacyInc          uint64
			)
			if tx.manager.nativeJSON != nil {
				if tx.nativeCapture == nil {
					return ErrTxnConflict
				}
				read, rErr := tx.manager.nativeJSON.captureFromSharedCapturePooled(tx.nativeCapture, name)
				if rErr != nil {
					if errors.Is(rErr, ErrCollectionNotFound) || errors.Is(rErr, tree.ErrKeyNotFound) {
						return ErrTxnConflict
					}
					return rErr
				}
				if read == nil || read.collection == nil {
					if read != nil {
						_ = read.releasePooled()
					}
					return ErrTxnConflict
				}
				snapInc = read.collection.incarnation
				nativeDocGen = read.collection.documentGeneration
				if read.collection.schema != nil {
					var fpErr error
					nativeSchemaHash, fpErr = read.collection.schema.schemaFingerprint()
					if fpErr != nil {
						_ = read.releasePooled()
						return fpErr
					}
					nativeSchemaHashValid = true
				}
				_ = read.releasePooled()
				if snapInc == 0 {
					return ErrTxnConflict
				}
			} else {
				if tx.snap == nil {
					return ErrTxnConflict
				}
				legacyDomain = col.writeDomain
				if legacyDomain == nil || legacyDomain.dropped.Load() {
					return ErrTxnConflict
				}
				cat, cErr := col.catalogForSnapshot(tx.snap)
				if cErr != nil {
					return cErr
				}
				if cat == nil {
					return ErrTxnConflict
				}
				var incErr error
				snapLegacyInc, incErr = loadLegacyCatalogIncarnation(tx.snap, name)
				if incErr != nil {
					return incErr
				}
				legacyPrimaryRoot = cat.rootID(cat.primaryRootName)
				legacyCatalog = cat
				legacyCatalogBaseline = true
			}
			meta := col.Meta()
			st := getTxnCollectionState()
			st.name = name
			st.col = col
			st.meta = meta
			st.origMeta = meta
			st.nativeIncarnation = snapInc
			st.snapNativeIncarnation = snapInc
			st.nativeDocGen = nativeDocGen
			st.nativeSchemaHash = nativeSchemaHash
			st.nativeSchemaHashValid = nativeSchemaHashValid
			st.legacyDomain = legacyDomain
			st.legacyPrimaryRoot = legacyPrimaryRoot
			st.legacyCatalog = legacyCatalog
			st.legacyCatalogBaseline = legacyCatalogBaseline
			st.legacyCatalogHash = legacyCatalogHash
			st.legacyCatalogHashValid = legacyCatalogHashValid
			st.snapLegacyIncarnation = snapLegacyInc
			st.existedInSnap = true
			st.stagedDropped = true
			tx.setColLocked(name, st)
			return nil
		}
		return err
	}
	if !st.existedInSnap {
		if st.view != nil {
			_ = st.view.releasePooled()
			st.view = nil
		}
		tx.deleteColLocked(name)
		putTxnCollectionState(st)
		return ErrTxnConflict
	}
	st.lifecycleGen++
	st.stagedDropped = true
	st.stagedCreated = false
	st.schemaAltered = false
	st.indexAltered = false
	st.staged.clearAllWrites()
	if st.hasAnyRebases() {
		tx.rebaseSetSeq++
	}
	st.rebases = nil
	cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
	st.oversizedMaps &^= txnStateOversizedRebases
	if !st.staged.oversized && cap(st.staged.entries) <= txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps &^= txnStateOversizedStaged
	}
	st.hasWrites = false
	tx.clearLockedReadCacheLocked(st)
	return nil
}

// StageIndexMeta updates the staged index definitions on CollectionMeta for
// collectionName without marking the table's row schema as rewritten.
func (tx *Transaction) StageIndexMeta(collectionName string, newMeta CollectionMeta) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	hadPrev := tx.lookupColLocked(collectionName) != nil
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	if !st.stagedCreated && !st.existedInSnap {
		if !hadPrev {
			if st.view != nil {
				_ = st.view.releasePooled()
				st.view = nil
			}
			tx.deleteColLocked(collectionName)
			putTxnCollectionState(st)
		}
		return ErrTxnConflict
	}
	st.meta = *newMeta.copy()
	st.indexAltered = true
	return nil
}

// StageAlterMeta updates the staged CollectionMeta for collectionName within
// this transaction without mutating CollectionManager until commit.
func (tx *Transaction) StageAlterMeta(collectionName string, newMeta CollectionMeta) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	hadPrev := tx.lookupColLocked(collectionName) != nil
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	if !st.stagedCreated && !st.existedInSnap {
		if !hadPrev {
			if st.view != nil {
				_ = st.view.releasePooled()
				st.view = nil
			}
			tx.deleteColLocked(collectionName)
			putTxnCollectionState(st)
		}
		return ErrTxnConflict
	}
	st.meta = *newMeta.copy()
	st.schemaAltered = true
	tx.clearLockedReadCacheLocked(st)
	if st.hasAnyRebases() {
		tx.rebaseSetSeq++
	}
	return nil
}

// StageReplaceAllDocuments replaces the transaction's visible document set for
// collectionName with docs (used when ALTER TABLE rewrites existing rows).
func (tx *Transaction) StageReplaceAllDocuments(collectionName string, docs []DocumentRecord) error {
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	tx.clearLockedReadCacheLocked(st)
	var snapIDs [][]byte
	if err := tx.scanViewLocked(st, func(rec DocumentRecord) (bool, error) {
		snapIDs = append(snapIDs, append([]byte(nil), rec.ID...))
		return true, nil
	}); err != nil {
		return err
	}
	initWritesCap := len(docs) + len(snapIDs)
	st.staged.clearAllWrites()
	st.ensureStagedTable(initWritesCap)
	if initWritesCap > txnCollectionStatePoolMaxMapLen || st.staged.oversized || cap(st.staged.entries) > txnCollectionStatePoolMaxMapLen {
		st.oversizedMaps |= txnStateOversizedStaged
	} else {
		st.oversizedMaps &^= txnStateOversizedStaged
	}
	if st.hasAnyRebases() {
		tx.rebaseSetSeq++
	}
	st.rebases = nil
	cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
	st.oversizedMaps &^= txnStateOversizedRebases
	st.hasWrites = false
	tx.forceFullRefresh = true
	for _, id := range snapIDs {
		if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
			return err
		}
		if err := tx.stageWriteLocked(st, txnStagedWrite{
			op:       txnOpDelete,
			changeOp: txnChangeOpDelete,
			docID:    id,
		}); err != nil {
			return err
		}
	}
	for _, rec := range docs {
		if err := tx.captureSnapshotBaselineLocked(st, rec.ID); err != nil {
			return err
		}
		if err := tx.stageWriteLocked(st, txnStagedWrite{
			op:       txnOpPut,
			changeOp: txnChangeOpReplace,
			docID:    tx.cloneDocBytesLocked(rec.ID),
			document: tx.cloneDocBytesLocked(rec.Document),
		}); err != nil {
			return err
		}
	}
	return nil
}

// StagePatchDocuments stages replacement documents for only the specified IDs
// in collectionName without disturbing untouched rows (used when ALTER TABLE
// backfills a subset of existing rows).
func (tx *Transaction) StagePatchDocuments(collectionName string, docs []DocumentRecord) error {
	if len(docs) == 0 {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	tx.forceFullRefresh = true
	for _, rec := range docs {
		if err := tx.captureSnapshotBaselineLocked(st, rec.ID); err != nil {
			return err
		}
		tx.stageWriteLocked(st, txnStagedWrite{
			op:       txnOpPut,
			changeOp: txnChangeOpReplace,
			docID:    tx.cloneDocBytesLocked(rec.ID),
			document: tx.cloneDocBytesLocked(rec.Document),
		})
	}
	return nil
}

// HasStagedDDL reports whether this transaction has any staged DDL changes
// (created, dropped, or schema-altered collections).
func (tx *Transaction) HasStagedDDL() bool {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.hasStagedDDLLocked()
}

// IsStagedCreated reports whether name was created (or dropped and recreated)
// within this transaction's uncommitted DDL overlay.
func (tx *Transaction) IsStagedCreated(name string) bool {
	if tx == nil || name == "" {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false
	}
	st := tx.lookupColLocked(name)
	return st != nil && st.stagedCreated
}

// CanDirectProjectCollection reports whether col matches the transaction's
// pinned snapshot incarnation for name with no staged creation, drop, or schema
// alteration. It inspects only name's entry without copying or sorting staged
// DDL metadata.
func (tx *Transaction) CanDirectProjectCollection(name string, col *Collection) bool {
	if tx == nil || col == nil || name == "" {
		return false
	}
	tx.mu.Lock()
	if tx.closed {
		tx.mu.Unlock()
		return false
	}
	st := tx.lookupColLocked(name)
	if st == nil || st.stagedCreated || st.stagedDropped || st.schemaAltered {
		tx.mu.Unlock()
		return false
	}
	stCol := st.col
	stInc := st.nativeIncarnation
	tx.mu.Unlock()

	if stInc != 0 || col.nativeIncarnation != 0 {
		if stInc == 0 || col.nativeIncarnation == 0 || stInc != col.nativeIncarnation {
			return false
		}
	}
	if stCol != nil && stCol != col && !stCol.SameCachedCatalog(col) {
		return false
	}
	return true
}

// StagedDDLCollections returns a deterministic sorted snapshot of all
// collections with staged DDL state in this transaction.
func (tx *Transaction) StagedDDLCollections() []TxnStagedDDLState {
	if tx == nil {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	var out []TxnStagedDDLState
	tx.forEachColLocked(func(_ string, st *txnCollectionState) bool {
		if !st.hasStagedDDL() {
			return true
		}
		out = append(out, TxnStagedDDLState{
			Name:          st.name,
			Meta:          *st.meta.copy(),
			OrigMeta:      *st.origMeta.copy(),
			StagedCreated: st.stagedCreated,
			StagedDropped: st.stagedDropped,
			SchemaAltered: st.schemaAltered,
			IndexAltered:  st.indexAltered,
			ExistedInSnap: st.existedInSnap,
			HasWrites:     st.hasWrites && st.staged.writesLen() > 0,
		})
		return true
	})
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// BindCreatedCollection binds a newly created live collection in CollectionManager
// to its staged txnCollectionState during transactional DDL commit so subsequent
// Transaction.Commit can atomically publish all staged writes into it.
func (tx *Transaction) BindCreatedCollection(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	st := tx.lookupColLocked(name)
	if st == nil {
		return ErrCollectionNotFound
	}
	col, err := tx.manager.OpenCollection(name)
	if err != nil {
		return err
	}
	if tx.manager.nativeJSON != nil {
		liveRead, liveErr := tx.manager.nativeJSON.Capture(name)
		if liveErr != nil {
			return liveErr
		}
		if liveRead != nil {
			if liveRead.collection != nil {
				st.nativeIncarnation = liveRead.collection.incarnation
				st.snapNativeIncarnation = liveRead.collection.incarnation
				st.nativeDocGen = liveRead.collection.documentGeneration
				if liveRead.collection.schema != nil {
					if fp, fpErr := liveRead.collection.schema.schemaFingerprint(); fpErr == nil {
						st.nativeSchemaHash = fp
						st.nativeSchemaHashValid = true
					}
				}
			}
			_ = liveRead.Close()
		}
		if st.nativeIncarnation == 0 {
			return ErrTxnConflict
		}
	} else {
		domain := col.writeDomain
		if domain == nil || domain.dropped.Load() {
			return ErrTxnConflict
		}
		st.legacyDomain = domain
		if liveSnap := tx.manager.db.AcquireSnapshot(); liveSnap != nil {
			if inc, incErr := loadLegacyCatalogIncarnation(liveSnap, name); incErr == nil && inc != 0 {
				st.snapLegacyIncarnation = inc
			}
			if liveCat, catErr := loadCollectionCatalog(liveSnap, name); catErr == nil && liveCat != nil {
				st.legacyPrimaryRoot = liveCat.rootID(liveCat.primaryRootName)
				st.legacyCatalog = liveCat
				st.legacyCatalogBaseline = true
				st.legacyCatalogHash = [32]byte{}
				st.legacyCatalogHashValid = false
			}
			_ = liveSnap.Close()
		}
	}
	st.col = col
	if st.view != nil {
		_ = st.view.releasePooled()
		st.view = nil
	}
	tx.clearLockedReadCacheLocked(st)
	st.stagedCreated = false
	st.schemaAltered = false
	st.existedInSnap = false
	st.boundCreated = true
	if st.staged.writesLen() > 0 {
		for i := range st.staged.entries {
			e := &st.staged.entries[i]
			if !e.hasWrite {
				continue
			}
			if !e.hasBaseline {
				e.hasBaseline = true
				st.staged.baselineCount++
			}
			e.baseline = txnSnapBaseline{
				existed: false,
				baseSeq: tx.startSeq,
			}
		}
		if st.staged.len() > txnCollectionStatePoolMaxMapLen {
			st.oversizedMaps |= txnStateOversizedStaged
		}
	}
	return nil
}

// PendingWriteCollections returns the sorted names of collections that still
// have buffered DML writes pending in tx (excluding staged-dropped collections).
func (tx *Transaction) PendingWriteCollections() []string {
	if tx == nil {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil
	}
	var names []string
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		if st != nil && st.hasWrites && !st.stagedDropped {
			names = append(names, name)
		}
		return true
	})
	sort.Strings(names)
	return names
}

// ClearCollectionForCommit removes collectionName from the transaction's commit
// set after its staged DDL/DML publication has already been applied atomically.
func (tx *Transaction) ClearCollectionForCommit(name string) {
	var cleanupBuf [4]func()
	cleanups := cleanupBuf[:0]
	defer func() {
		runAndClearCleanups(&cleanups)
	}()
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if st := tx.lookupColLocked(name); st != nil {
		if st.hasWrites || st.stagedCreated || st.stagedDropped || st.schemaAltered {
			tx.publishedEarlyWrites = true
		}
		if st.view != nil {
			_ = st.view.releasePooled()
			st.view = nil
		}
		if st.hasAnyRebases() {
			tx.rebaseSetSeq++
		}
		cleanups = st.drainAndClearRebaseBatchesLocked(cleanups)
		tx.deleteColLocked(name)
		putTxnCollectionState(st)
	}
}

// CheckCollectionUnchanged verifies that an existing collection touched by
// staged DDL still has the same live identity/incarnation it had when captured.
func (tx *Transaction) CheckCollectionUnchanged(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	st := tx.lookupColLocked(name)
	if st == nil || !st.existedInSnap {
		return nil
	}
	if tx.manager.nativeJSON != nil {
		// Use internal catalog capture (allowRequiresRLS=true) for freshness
		// checks so authorized transactional ALTER on a RequiresRLS collection
		// compares live incarnation/generation/schema rather than failing closed
		// with ErrTxnConflict while still preserving private-staging guards.
		liveRead, err := tx.manager.nativeJSON.captureWithPrivateLease(name, nil)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
				return ErrTxnConflict
			}
			return err
		}
		var liveInc uint64
		if liveRead != nil {
			if liveRead.collection != nil {
				liveInc = liveRead.collection.incarnation
			}
			_ = liveRead.Close()
		}
		if st.snapNativeIncarnation == 0 || liveInc != st.snapNativeIncarnation {
			return ErrTxnConflict
		}
		return nil
	}
	if st.legacyDomain == nil || (st.snapLegacyIncarnation == 0 && !st.legacyCatalogBaseline) || st.legacyDomain.dropped.Load() || tx.manager.existingWriteDomainForCollection(name) != st.legacyDomain {
		return ErrTxnConflict
	}
	liveSnap := tx.manager.db.AcquireSnapshot()
	if liveSnap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = liveSnap.Close() }()
	liveInc, err := loadLegacyCatalogIncarnation(liveSnap, name)
	if err != nil {
		return err
	}
	if st.snapLegacyIncarnation == 0 {
		if !st.legacyCatalogBaseline || liveInc != 0 {
			return ErrTxnConflict
		}
		return nil
	}
	if liveInc == 0 || liveInc != st.snapLegacyIncarnation {
		return ErrTxnConflict
	}
	return nil
}

func loadLegacyCatalogIncarnation(snap *backenddb.Snapshot, name string) (uint64, error) {
	if snap == nil || name == "" {
		return 0, nil
	}
	raw, ok, err := getSystemValue(snap, nativeCatalogIncarnationPrefix+name)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	return nativeCatalogIdentityValue(raw, false)
}

type txnPointReadExpectation struct {
	docKey  string
	baseSeq uint64
	existed bool
	doc     []byte
}

type txnCollectionFreshnessExpectation struct {
	active                    bool
	name                      string
	startSeq                  uint64
	commitState               *txnCommitShardTable
	nativeIncarnation         uint64
	nativeDocGen              uint64
	trackedReadNativeDocGen   uint64
	nativeSchemaHash          [32]byte
	nativeSchemaHashValid     bool
	viewNativeSchemaHash      [32]byte
	viewNativeSchemaHashValid bool
	legacyDomain              *collectionWriteDomain
	legacyManager             *CollectionManager
	skipLegacyDomainCheck     bool
	legacyIncarnation         uint64
	legacyPrimaryRoot         uint64
	legacyCatalogBaseline     bool
	legacyCatalogHash         [32]byte
	legacyCatalogHashValid    bool
	identityOnly              bool
	pointReads                []txnPointReadExpectation
}

func collectionMetaSchemaFingerprint(meta CollectionMeta) ([32]byte, error) {
	var zero [32]byte
	normalized, err := normalizeCollectionMeta(meta)
	if err != nil {
		return zero, err
	}
	rawMeta, err := json.Marshal(collectionMetaDisk{
		Version:        encodedCollectionMetaVersion(normalized),
		Name:           normalized.Name,
		Options:        normalized.Options,
		Indexes:        normalized.Indexes,
		VectorIndexes:  normalized.VectorIndexes,
		TextIndexes:    normalized.TextIndexes,
		PrivateStaging: normalized.PrivateStaging,
		RequiresRLS:    normalized.RequiresRLS,
	})
	if err != nil {
		return zero, err
	}
	return sha256.Sum256(rawMeta), nil
}

func legacyCatalogSchemaFingerprint(cat *collectionCatalog) ([32]byte, error) {
	var zero [32]byte
	if cat == nil {
		return zero, nil
	}
	normalized, err := normalizeCollectionMeta(cat.meta)
	if err != nil {
		return zero, err
	}
	rawMeta, err := json.Marshal(collectionMetaDisk{
		Version:        encodedCollectionMetaVersion(normalized),
		Name:           normalized.Name,
		Options:        normalized.Options,
		Indexes:        normalized.Indexes,
		VectorIndexes:  normalized.VectorIndexes,
		TextIndexes:    normalized.TextIndexes,
		PrivateStaging: normalized.PrivateStaging,
		RequiresRLS:    normalized.RequiresRLS,
	})
	if err != nil {
		return zero, err
	}
	h := sha256.New()
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(rawMeta)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(rawMeta)
	if len(cat.roots) > 0 {
		names := make([]string, 0, len(cat.roots))
		for k := range cat.roots {
			names = append(names, k)
		}
		sort.Strings(names)
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(names)))
		_, _ = h.Write(lenBuf[:])
		for _, k := range names {
			binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(k)))
			_, _ = h.Write(lenBuf[:])
			_, _ = h.Write([]byte(k))
		}
	} else {
		binary.LittleEndian.PutUint64(lenBuf[:], 0)
		_, _ = h.Write(lenBuf[:])
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

func legacyCatalogSameSchema(a, b *collectionCatalog) (bool, error) {
	if a == nil || b == nil {
		return false, nil
	}
	fa, err := legacyCatalogSchemaFingerprint(a)
	if err != nil {
		return false, err
	}
	fb, err := legacyCatalogSchemaFingerprint(b)
	if err != nil {
		return false, err
	}
	return fa == fb, nil
}

func legacyCatalogFingerprint(cat *collectionCatalog) ([32]byte, error) {
	var zero [32]byte
	if cat == nil {
		return zero, nil
	}
	normalized, err := normalizeCollectionMeta(cat.meta)
	if err != nil {
		return zero, err
	}
	rawMeta, err := json.Marshal(collectionMetaDisk{
		Version:        encodedCollectionMetaVersion(normalized),
		Name:           normalized.Name,
		Options:        normalized.Options,
		Indexes:        normalized.Indexes,
		VectorIndexes:  normalized.VectorIndexes,
		TextIndexes:    normalized.TextIndexes,
		PrivateStaging: normalized.PrivateStaging,
		RequiresRLS:    normalized.RequiresRLS,
	})
	if err != nil {
		return zero, err
	}
	h := sha256.New()
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(rawMeta)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(rawMeta)

	if len(cat.roots) > 0 {
		names := make([]string, 0, len(cat.roots))
		for k := range cat.roots {
			names = append(names, k)
		}
		sort.Strings(names)
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(names)))
		_, _ = h.Write(lenBuf[:])
		for _, k := range names {
			binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(k)))
			_, _ = h.Write(lenBuf[:])
			_, _ = h.Write([]byte(k))
			binary.LittleEndian.PutUint64(lenBuf[:], cat.roots[k])
			_, _ = h.Write(lenBuf[:])
		}
	} else {
		binary.LittleEndian.PutUint64(lenBuf[:], 0)
		_, _ = h.Write(lenBuf[:])
	}

	if len(cat.rootOverlays) > 0 {
		names := make([]string, 0, len(cat.rootOverlays))
		for k := range cat.rootOverlays {
			names = append(names, k)
		}
		sort.Strings(names)
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(names)))
		_, _ = h.Write(lenBuf[:])
		for _, k := range names {
			binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(k)))
			_, _ = h.Write(lenBuf[:])
			_, _ = h.Write([]byte(k))
			ov := cat.rootOverlays[k]
			binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(ov)))
			_, _ = h.Write(lenBuf[:])
			for _, id := range ov {
				binary.LittleEndian.PutUint64(lenBuf[:], id)
				_, _ = h.Write(lenBuf[:])
			}
		}
	} else {
		binary.LittleEndian.PutUint64(lenBuf[:], 0)
		_, _ = h.Write(lenBuf[:])
	}

	var sum [32]byte
	h.Sum(sum[:0])
	return sum, nil
}

func (tx *Transaction) captureFreshnessExpectation(name string, identityOnly bool) (txnCollectionFreshnessExpectation, *Collection, error) {
	return tx.captureFreshnessExpectationForManager(nil, name, identityOnly)
}

func (tx *Transaction) captureFreshnessExpectationForManager(expectedMgr *CollectionManager, name string, identityOnly bool) (txnCollectionFreshnessExpectation, *Collection, error) {
	if tx == nil {
		return txnCollectionFreshnessExpectation{}, nil, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.captureFreshnessExpectationLocked(expectedMgr, name, identityOnly)
}

func (tx *Transaction) captureReadDependencyFreshnessExpectationsForManager(expectedMgr *CollectionManager, excludeTargets map[string]struct{}) ([]txnCollectionFreshnessExpectation, error) {
	if tx == nil {
		return nil, ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.captureReadDependencyFreshnessExpectationsLocked(expectedMgr, excludeTargets)
}

func (tx *Transaction) captureReadDependencyFreshnessExpectationsLocked(expectedMgr *CollectionManager, excludeTargets map[string]struct{}) ([]txnCollectionFreshnessExpectation, error) {
	if tx.closed {
		return nil, ErrTxnClosed
	}
	if tx.manager == nil || tx.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if expectedMgr != nil && !expectedMgr.sameBackingDB(tx.manager) {
		return nil, fmt.Errorf("%w: transaction belongs to a different database", ErrTxnConflict)
	}
	if !tx.shouldValidateReadsLocked() {
		return nil, nil
	}
	var names []string
	tx.forEachColLocked(func(name string, st *txnCollectionState) bool {
		if st == nil || st.stagedCreated || st.stagedDropped {
			return true
		}
		if _, excluded := excludeTargets[name]; excluded {
			return true
		}
		if len(st.reads) > 0 || (tx.opts.Isolation == IsolationSerializable && st.scanned) {
			names = append(names, name)
		}
		return true
	})
	if len(names) == 0 {
		return nil, nil
	}
	sort.Strings(names)
	out := make([]txnCollectionFreshnessExpectation, 0, len(names))
	for _, name := range names {
		st := tx.lookupColLocked(name)
		// Validate serializable scans with whole-collection freshness, but use
		// key-baseline point-read validation for non-scan TrackReadSet reads so
		// retained read baselines remain enforced across READ COMMITTED snapshot
		// refreshes and unrelated key writes do not cause false conflicts.
		identityOnly := !(tx.opts.Isolation == IsolationSerializable && st != nil && st.scanned)
		exp, _, err := tx.captureFreshnessExpectationLocked(expectedMgr, name, identityOnly)
		if err != nil {
			return nil, err
		}
		if !exp.active {
			return nil, ErrTxnConflict
		}
		out = append(out, exp)
	}
	return out, nil
}

func (tx *Transaction) captureFreshnessExpectationLocked(expectedMgr *CollectionManager, name string, identityOnly bool) (txnCollectionFreshnessExpectation, *Collection, error) {
	if tx.closed {
		return txnCollectionFreshnessExpectation{}, nil, ErrTxnClosed
	}
	if tx.manager == nil || tx.manager.isClosing() {
		return txnCollectionFreshnessExpectation{}, nil, backenddb.ErrClosed
	}
	if expectedMgr != nil && !expectedMgr.sameBackingDB(tx.manager) {
		return txnCollectionFreshnessExpectation{}, nil, fmt.Errorf("%w: transaction belongs to a different database", ErrTxnConflict)
	}
	st := tx.lookupColLocked(name)
	if st == nil || (!st.existedInSnap && !st.boundCreated) {
		return txnCollectionFreshnessExpectation{}, nil, nil
	}
	if tx.manager.nativeJSON != nil {
		if st.snapNativeIncarnation == 0 {
			return txnCollectionFreshnessExpectation{}, nil, nil
		}
	} else {
		if st.legacyDomain == nil || (st.snapLegacyIncarnation == 0 && !st.legacyCatalogBaseline) {
			return txnCollectionFreshnessExpectation{}, nil, nil
		}
	}
	var (
		viewSchemaHash      [32]byte
		viewSchemaHashValid bool
	)
	if st.view != nil && st.view.nativeRead != nil && st.view.nativeRead.collection != nil && st.view.nativeRead.collection.schema != nil {
		var err error
		viewSchemaHash, err = st.view.nativeRead.collection.schema.schemaFingerprint()
		if err != nil {
			return txnCollectionFreshnessExpectation{}, nil, err
		}
		viewSchemaHashValid = true
	}
	var pointReads []txnPointReadExpectation
	var keys []string
	var seen map[string]struct{}
	addKey := func(docKey string) {
		if seen == nil {
			seen = make(map[string]struct{})
		}
		if _, dup := seen[docKey]; dup {
			return
		}
		seen[docKey] = struct{}{}
		keys = append(keys, docKey)
	}
	if tx.shouldValidateReadsLocked() {
		if identityOnly && tx.opts.Isolation == IsolationSerializable && st.scanned {
			// A serializable scan over the swap target requires whole-collection
			// freshness even when AllowTargetIdentityOnly is set.
			identityOnly = false
		}
		// Always capture retained TrackReadSet / row-lock baselines even when
		// Whole-target freshness (!identityOnly) is set: a READ COMMITTED refresh
		// can advance whole-collection freshness while retaining older
		// TrackReadSet key baselines that must still be validated at swap time.
		for docKey := range st.reads {
			addKey(docKey)
		}
		for lk := range tx.rowLocks {
			if lk.collection == name {
				addKey(lk.docID)
			}
		}
	}
	if !identityOnly && st.staged.baselinesLen() > 0 {
		// Preserve per-key conflict detection for writes/row-locks captured
		// before a READ COMMITTED refresh advanced whole-collection data
		// freshness for a subsequent ALTER.
		st.staged.forEachBaseline(func(docKey string, b txnSnapBaseline) bool {
			if b.preRefresh {
				addKey(docKey)
			}
			return true
		})
	}
	if len(keys) > 0 {
		sort.Strings(keys)
		pointReads = make([]txnPointReadExpectation, 0, len(keys))
		for _, docKey := range keys {
			b, _ := st.staged.getBaselineString(docKey)
			var docCopy []byte
			if b.existed {
				docCopy = append([]byte(nil), b.doc...)
			}
			pointReads = append(pointReads, txnPointReadExpectation{
				docKey:  docKey,
				baseSeq: tx.keyBaseSeqLocked(st, docKey),
				existed: b.existed,
				doc:     docCopy,
			})
		}
	}
	trackedReadDocGen := st.nativeDocGen
	if st.trackedReadNativeDocGenSet {
		trackedReadDocGen = st.trackedReadNativeDocGen
	}
	legacyCatalogHash := st.legacyCatalogHash
	legacyCatalogHashValid := st.legacyCatalogHashValid
	if tx.manager.nativeJSON == nil && !identityOnly && !legacyCatalogHashValid && st.legacyCatalog != nil {
		var fpErr error
		legacyCatalogHash, fpErr = legacyCatalogFingerprint(st.legacyCatalog)
		if fpErr != nil {
			return txnCollectionFreshnessExpectation{}, nil, fpErr
		}
		legacyCatalogHashValid = true
		st.legacyCatalogHash = legacyCatalogHash
		st.legacyCatalogHashValid = true
	}
	return txnCollectionFreshnessExpectation{
		active:                    true,
		name:                      name,
		startSeq:                  tx.startSeq,
		commitState:               tx.getCommitState(),
		nativeIncarnation:         st.snapNativeIncarnation,
		nativeDocGen:              st.nativeDocGen,
		trackedReadNativeDocGen:   trackedReadDocGen,
		nativeSchemaHash:          st.nativeSchemaHash,
		nativeSchemaHashValid:     st.nativeSchemaHashValid,
		viewNativeSchemaHash:      viewSchemaHash,
		viewNativeSchemaHashValid: viewSchemaHashValid,
		legacyDomain:              st.legacyDomain,
		legacyManager:             tx.manager,
		legacyIncarnation:         st.snapLegacyIncarnation,
		legacyPrimaryRoot:         st.legacyPrimaryRoot,
		legacyCatalogBaseline:     st.legacyCatalogBaseline,
		legacyCatalogHash:         legacyCatalogHash,
		legacyCatalogHashValid:    legacyCatalogHashValid,
		identityOnly:              identityOnly,
		pointReads:                pointReads,
	}, st.col, nil
}

func (e txnCollectionFreshnessExpectation) checkPointReadKeyVerConflicts() error {
	if !e.active || len(e.pointReads) == 0 || e.commitState == nil {
		return nil
	}
	cs := e.commitState
	for _, pr := range e.pointReads {
		s := &cs.shards[txnKeyShardIndex(e.name, pr.docKey)]
		s.mu.Lock()
		conflict := s.evictedSeq > pr.baseSeq
		if !conflict {
			if ver, ok := s.keyVersTbl.getHash(txnRebaseInFlightHash(e.name, pr.docKey), e.name, pr.docKey); ok && ver > pr.baseSeq {
				conflict = true
			}
		}
		s.mu.Unlock()
		if conflict {
			return ErrTxnConflict
		}
	}
	return nil
}

func (e txnCollectionFreshnessExpectation) checkNativePointReads(
	live *nativeCollectionState,
	snap *backenddb.Snapshot,
	valReader backenddb.NativePhysicalValueReader,
) (bool, error) {
	if !e.active || len(e.pointReads) == 0 {
		return false, nil
	}
	if err := e.checkPointReadKeyVerConflicts(); err != nil {
		return false, err
	}
	if live == nil {
		return false, ErrTxnConflict
	}
	if live.pending != nil && live.pending.Len() > 0 {
		return true, backenddb.ErrRootPublicationBasisMismatch
	}
	if live.schema == nil || live.schema.meta == nil {
		return false, ErrTxnConflict
	}
	if nativeColumnNeedsReconstruct(live.schema.meta) || nativeTypedMeta(*live.schema.meta) {
		if live.documentGeneration != e.trackedReadNativeDocGen {
			return false, ErrTxnConflict
		}
		return false, nil
	}
	d, hasPrimary := live.domains.Get("primary")
	if !hasPrimary || d == nil {
		for _, pr := range e.pointReads {
			if pr.existed {
				return false, ErrTxnConflict
			}
		}
		return false, nil
	}
	if snap == nil {
		return false, ErrTxnConflict
	}
	domRead, err := newNativeDomainRead(d, snap)
	if err != nil {
		return false, err
	}
	var docBuf []byte
	for _, pr := range e.pointReads {
		keyBytes := []byte(pr.docKey)
		var (
			liveDoc   []byte
			liveFound bool
		)
		entry, resolved, memErr := domRead.memoryEntry(keyBytes)
		if resolved {
			if memErr != nil {
				if !errors.Is(memErr, tree.ErrKeyNotFound) {
					return false, memErr
				}
			} else if entry.Flags&node.FlagTombstone == 0 {
				if entry.Flags&node.FlagPointer != 0 {
					if valReader == nil {
						return false, ErrTxnConflict
					}
					val, vErr := valReader.NativeValueAtPointer(entry.ValuePtr, nil)
					if vErr != nil {
						return false, vErr
					}
					liveDoc = val
					liveFound = true
				} else {
					liveDoc = entry.Value
					liveFound = true
				}
			}
		} else if d.baseRoot != 0 {
			out, gErr := snap.GetAppendAtRoot(d.baseRoot, keyBytes, docBuf[:0])
			if gErr != nil {
				if !errors.Is(gErr, tree.ErrKeyNotFound) {
					return false, gErr
				}
			} else {
				docBuf = out
				liveDoc = out
				liveFound = true
			}
		}
		if pr.existed != liveFound || (pr.existed && !bytes.Equal(pr.doc, liveDoc)) {
			return false, ErrTxnConflict
		}
	}
	return false, nil
}

func (e txnCollectionFreshnessExpectation) checkColVerConflict() error {
	if !e.active || e.identityOnly || e.commitState == nil {
		return nil
	}
	cs := e.commitState
	cs.colVerMu.Lock()
	var conflict bool
	if cs.collectionVer != nil {
		if ver, ok := cs.collectionVer[e.name]; ok && ver > e.startSeq {
			conflict = true
		}
	}
	cs.colVerMu.Unlock()
	if conflict {
		return ErrTxnConflict
	}
	return nil
}

func (e txnCollectionFreshnessExpectation) checkNativeCollection(live *nativeCollectionState) error {
	if !e.active {
		return nil
	}
	if live == nil {
		return ErrTxnConflict
	}
	if e.nativeIncarnation == 0 || live.incarnation != e.nativeIncarnation {
		return ErrTxnConflict
	}
	if e.identityOnly {
		return nil
	}
	if err := e.checkColVerConflict(); err != nil {
		return err
	}
	if live.documentGeneration != e.nativeDocGen {
		return ErrTxnConflict
	}
	if live.schema == nil {
		return ErrTxnConflict
	}
	liveHash, err := live.schema.schemaFingerprint()
	if err != nil {
		return err
	}
	if !e.nativeSchemaHashValid || liveHash != e.nativeSchemaHash {
		return ErrTxnConflict
	}
	if e.viewNativeSchemaHashValid && liveHash != e.viewNativeSchemaHash {
		return ErrTxnConflict
	}
	return nil
}

func (e txnCollectionFreshnessExpectation) checkLegacyDomain(m *CollectionManager, name string) error {
	if !e.active || e.skipLegacyDomainCheck {
		return nil
	}
	if e.legacyDomain == nil || (e.legacyIncarnation == 0 && !e.legacyCatalogBaseline) {
		return ErrTxnConflict
	}
	owner := e.legacyManager
	if owner == nil {
		owner = m
	}
	if e.legacyDomain.dropped.Load() || owner.existingWriteDomainForCollection(name) != e.legacyDomain {
		return ErrTxnConflict
	}
	return nil
}

func (e txnCollectionFreshnessExpectation) checkLegacyIncarnation(snap *backenddb.Snapshot, name string) error {
	if !e.active {
		return nil
	}
	liveInc, err := loadLegacyCatalogIncarnation(snap, name)
	if err != nil {
		return err
	}
	if e.legacyIncarnation == 0 {
		if !e.legacyCatalogBaseline || liveInc != 0 {
			return ErrTxnConflict
		}
		return nil
	}
	if liveInc == 0 || liveInc != e.legacyIncarnation {
		return ErrTxnConflict
	}
	return nil
}

func (e txnCollectionFreshnessExpectation) checkLegacyCatalog(m *CollectionManager, name string, snap *backenddb.Snapshot, cat *collectionCatalog) error {
	if !e.active {
		return nil
	}
	if err := e.checkLegacyDomain(m, name); err != nil {
		return err
	}
	if err := e.checkLegacyIncarnation(snap, name); err != nil {
		return err
	}
	if len(e.pointReads) > 0 {
		if err := e.checkPointReadKeyVerConflicts(); err != nil {
			return err
		}
		if cat == nil {
			return ErrTxnConflict
		}
		var docBuf []byte
		for _, pr := range e.pointReads {
			liveDoc, liveFound, err := collectionGetAppendAtCatalogRoot(snap, cat, cat.primaryRootName, []byte(pr.docKey), docBuf[:0])
			if err != nil {
				return err
			}
			if liveFound {
				docBuf = liveDoc
			}
			if pr.existed != liveFound || (pr.existed && !bytes.Equal(pr.doc, liveDoc)) {
				return ErrTxnConflict
			}
		}
	}
	if e.identityOnly {
		return nil
	}
	if err := e.checkColVerConflict(); err != nil {
		return err
	}
	if cat == nil {
		return ErrTxnConflict
	}
	if cat.rootID(cat.primaryRootName) != e.legacyPrimaryRoot {
		return ErrTxnConflict
	}
	if !e.legacyCatalogHashValid {
		return ErrTxnConflict
	}
	liveHash, err := legacyCatalogFingerprint(cat)
	if err != nil {
		return err
	}
	if liveHash != e.legacyCatalogHash {
		return ErrTxnConflict
	}
	return nil
}

// CheckCollectionSnapshotFresh verifies that an existing collection touched by
// staged DDL still has both the same live identity/incarnation and the same
// committed document/schema state it had when captured into tx's snapshot. Any
// concurrent committed write or schema/index change (transactional or direct)
// returns ErrTxnConflict.
func (tx *Transaction) CheckCollectionSnapshotFresh(name string) error {
	exp, col, err := tx.captureFreshnessExpectation(name, false)
	if err != nil || !exp.active {
		return err
	}
	if err := exp.checkColVerConflict(); err != nil {
		return err
	}

	if tx.manager.nativeJSON != nil {
		// Use internal catalog capture (allowRequiresRLS=true) for freshness
		// checks so authorized transactional ALTER on a RequiresRLS collection
		// compares live incarnation/generation/schema rather than failing closed
		// with ErrTxnConflict while still preserving private-staging guards.
		liveRead, err := tx.manager.nativeJSON.captureWithPrivateLease(name, nil)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
				return ErrTxnConflict
			}
			return err
		}
		if liveRead == nil {
			return ErrTxnConflict
		}
		defer func() { _ = liveRead.Close() }()
		if err := exp.checkNativeCollection(liveRead.collection); err != nil {
			return err
		}
		if len(exp.pointReads) > 0 {
			if err := exp.checkPointReadKeyVerConflicts(); err != nil {
				return err
			}
			var docBuf []byte
			for _, pr := range exp.pointReads {
				liveDoc, _, liveFound, gErr := liveRead.getIntoWithFormat([]byte(pr.docKey), docBuf[:0])
				if gErr != nil {
					return gErr
				}
				if liveFound {
					docBuf = liveDoc
				}
				if pr.existed != liveFound || (pr.existed && !bytes.Equal(pr.doc, liveDoc)) {
					return ErrTxnConflict
				}
			}
		}
		return nil
	}

	if err := exp.checkLegacyDomain(tx.manager, name); err != nil {
		return err
	}
	if col == nil {
		return ErrTxnConflict
	}
	if err := retryOrderedRootPublishConflict(col.flushBufferedWrites); err != nil {
		if exp.checkLegacyDomain(tx.manager, name) != nil {
			return ErrTxnConflict
		}
		return err
	}
	liveSnap := tx.manager.db.AcquireSnapshot()
	if liveSnap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = liveSnap.Close() }()
	if err := exp.checkLegacyDomain(tx.manager, name); err != nil {
		return err
	}
	cat, err := col.catalogForSnapshot(liveSnap)
	if err != nil {
		return err
	}
	return exp.checkLegacyCatalog(tx.manager, name, liveSnap, cat)
}
