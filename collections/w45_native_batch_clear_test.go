package collections

import (
	"fmt"
	"testing"

	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func assertNativeJSONRowZero(t *testing.T, label string, s []nativeJSONRow) {
	t.Helper()
	var zero nativeJSONRow
	for i := range s {
		if s[i].id != nil || s[i].opening != nil || s[i].current != nil ||
			s[i].currentState != nil || s[i].currentExclusive || s[i].modified {
			t.Fatalf("%s[%d] not zeroed: got %+v, want %+v", label, i, s[i], zero)
		}
	}
}

func assertPreparedBatchUpdateZero(t *testing.T, label string, s []preparedBatchUpdate) {
	t.Helper()
	for i := range s {
		u := s[i]
		if u.itemIndex != 0 || u.documentID != nil || u.document != nil ||
			u.primaryDocument != nil || u.oldPrimaryValue != nil || u.hasPrimaryDocument ||
			u.oldState != nil || u.newState != nil || u.changedIndexes != 0 ||
			u.indexStateChanged || u.knownAffectedIndexes || u.affectedIndexRuntimeMask != 0 {
			t.Fatalf("%s[%d] not zeroed: got %+v", label, i, u)
		}
	}
}

func dirtyNativeJSONRows(s []nativeJSONRow, marker []byte) {
	for i := range s {
		s[i] = nativeJSONRow{
			id:               marker,
			opening:          marker,
			current:          marker,
			currentState:     orderedDocumentIndexState{{marker}},
			currentExclusive: true,
			modified:         true,
		}
	}
}

func dirtyPreparedBatchUpdates(s []preparedBatchUpdate, marker []byte) {
	for i := range s {
		s[i] = preparedBatchUpdate{
			itemIndex:                i + 1,
			documentID:               marker,
			document:                 marker,
			primaryDocument:          marker,
			oldPrimaryValue:          marker,
			hasPrimaryDocument:       true,
			oldState:                 orderedDocumentIndexState{{marker}},
			newState:                 orderedDocumentIndexState{{marker}},
			changedIndexes:           0xaa,
			indexStateChanged:        true,
			knownAffectedIndexes:     true,
			affectedIndexRuntimeMask: 0x55,
		}
	}
}

func TestW45_4_BatchSlicesZeroedAcrossReuseAndOverflow(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	const baseN = 128
	const tailN = 32
	const overflowN = 160
	marker := []byte("w45-dirty")

	// 1. Returned slices are 3-index capped (len == cap) so callers cannot mutate
	// past *used or len(ov).
	tx := NativeJSONTxn{pooled: true}
	rBase := tx.allocBatchRows(baseN)
	cBase := tx.allocBatchChanged(baseN)
	if len(rBase) != baseN || cap(rBase) != baseN {
		t.Fatalf("rBase=(%d,%d), want (%d,%d)", len(rBase), cap(rBase), baseN, baseN)
	}
	if len(cBase) != baseN || cap(cBase) != baseN {
		t.Fatalf("cBase=(%d,%d), want (%d,%d)", len(cBase), cap(cBase), baseN, baseN)
	}
	dirtyNativeJSONRows(rBase, marker)
	dirtyPreparedBatchUpdates(cBase, marker)

	// Force overflow slices whose backing capacity exceeds len (cumulative demand).
	rOv := tx.allocBatchRows(overflowN)
	cOv := tx.allocBatchChanged(overflowN)
	if len(rOv) != overflowN || cap(rOv) != overflowN {
		t.Fatalf("rOv=(%d,%d), want (%d,%d)", len(rOv), cap(rOv), overflowN, overflowN)
	}
	if len(cOv) != overflowN || cap(cOv) != overflowN {
		t.Fatalf("cOv=(%d,%d), want (%d,%d)", len(cOv), cap(cOv), overflowN, overflowN)
	}
	if len(tx.batchRowsOverflow) != 1 || cap(tx.batchRowsOverflow[0]) <= overflowN {
		t.Fatalf("expected oversized overflow backing for rows, got len=%d cap=%d", len(tx.batchRowsOverflow), cap(tx.batchRowsOverflow[0]))
	}
	if len(tx.batchChangedOverflow) != 1 || cap(tx.batchChangedOverflow[0]) <= overflowN {
		t.Fatalf("expected oversized overflow backing for changed, got len=%d cap=%d", len(tx.batchChangedOverflow), cap(tx.batchChangedOverflow[0]))
	}
	dirtyNativeJSONRows(rOv, marker)
	dirtyPreparedBatchUpdates(cOv, marker)

	ovRowsPtr := &rOv[0]
	ovChangedPtr := &cOv[0]
	tx.clearAndPromoteBatchBuffersLocked()

	// Promoted overflow slice must be adopted as *buf and completely zeroed.
	if &tx.batchRows[:1][0] != ovRowsPtr {
		t.Fatalf("expected promoted overflow slice to become tx.batchRows backing")
	}
	if &tx.batchChanged[:1][0] != ovChangedPtr {
		t.Fatalf("expected promoted overflow slice to become tx.batchChanged backing")
	}
	assertNativeJSONRowZero(t, "promoted batchRows", tx.batchRows[:cap(tx.batchRows)])
	assertPreparedBatchUpdateZero(t, "promoted batchChanged", tx.batchChanged[:cap(tx.batchChanged)])

	// Reallocate head (curUsed==0) and tail (curUsed>0) within promoted backing.
	rHead := tx.allocBatchRows(baseN)
	rTail := tx.allocBatchRows(tailN)
	cHead := tx.allocBatchChanged(baseN)
	cTail := tx.allocBatchChanged(tailN)
	if &rHead[0] != ovRowsPtr || &cHead[0] != ovChangedPtr {
		t.Fatalf("expected head alloc to reuse promoted backing")
	}
	if cap(rTail) != tailN || cap(cTail) != tailN {
		t.Fatalf("expected tail slices 3-index capped to %d, got rows=%d changed=%d", tailN, cap(rTail), cap(cTail))
	}
	assertNativeJSONRowZero(t, "reused rHead", rHead)
	assertNativeJSONRowZero(t, "reused rTail", rTail)
	assertPreparedBatchUpdateZero(t, "reused cHead", cHead)
	assertPreparedBatchUpdateZero(t, "reused cTail", cTail)

	// Dirty both head and tail, release via closeLocked, verify strong-pool reuse is strictly zeroed.
	dirtyNativeJSONRows(rHead, marker)
	dirtyNativeJSONRows(rTail, marker)
	dirtyPreparedBatchUpdates(cHead, marker)
	dirtyPreparedBatchUpdates(cTail, marker)

	tx.clearAndPromoteBatchBuffersLocked()
	rowsBack, chgBack := tx.batchRows, tx.batchChanged
	tx.batchRows, tx.batchChanged = nil, nil
	if !nativeJSONTxnBatchRowsStrongPool.put(rowsBack) || !nativeJSONTxnBatchChangedStrongPool.put(chgBack) {
		t.Fatalf("expected cleared promoted slices accepted into strong pools")
	}

	tx2 := NativeJSONTxn{pooled: true}
	rPool := tx2.allocBatchRows(baseN + tailN)
	cPool := tx2.allocBatchChanged(baseN + tailN)
	if &rPool[0] != ovRowsPtr || &cPool[0] != ovChangedPtr {
		t.Fatalf("expected tx2 to reuse slices from strong pools")
	}
	assertNativeJSONRowZero(t, "strong-pooled batchRows", rPool)
	assertPreparedBatchUpdateZero(t, "strong-pooled batchChanged", cPool)
}

func TestW45_4_BatchSlicesZeroedOnCommitRollbackAndPanicUnwind(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w45_lifecycle")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	marker := []byte("w45-marker")

	const n = 128
	const ovN = 160

	verifyFreshZero := func(stage string, wantRowsPtr *nativeJSONRow, wantChangedPtr *preparedBatchUpdate) (*nativeJSONRow, *preparedBatchUpdate) {
		t.Helper()
		tx, err := mgr.nativeJSON.beginPooled("w45_lifecycle")
		if err != nil {
			t.Fatalf("%s: beginPooled: %v", stage, err)
		}
		defer func() {
			if err := tx.releasePooled(); err != nil {
				t.Fatalf("%s: releasePooled: %v", stage, err)
			}
		}()
		r := tx.allocBatchRows(n)
		c := tx.allocBatchChanged(n)
		if wantRowsPtr != nil && &r[0] != wantRowsPtr {
			t.Fatalf("%s: expected batchRows backing reuse", stage)
		}
		if wantChangedPtr != nil && &c[0] != wantChangedPtr {
			t.Fatalf("%s: expected batchChanged backing reuse", stage)
		}
		assertNativeJSONRowZero(t, stage+" batchRows", r)
		assertPreparedBatchUpdateZero(t, stage+" batchChanged", c)
		return &r[0], &c[0]
	}

	// 1. Normal commit path (uses releaseStageBuffersBeforeDurableWait + Close + releasePooled).
	txCommit, err := mgr.nativeJSON.beginPooled("w45_lifecycle")
	if err != nil {
		t.Fatalf("commit beginPooled: %v", err)
	}
	rCommit := txCommit.allocBatchRows(n)
	cCommit := txCommit.allocBatchChanged(n)
	dirtyNativeJSONRows(rCommit, marker)
	dirtyPreparedBatchUpdates(cCommit, marker)
	// Also force an overflow slice that gets promoted or returned to strongPool.
	rCommitOv := txCommit.allocBatchRows(ovN)
	cCommitOv := txCommit.allocBatchChanged(ovN)
	dirtyNativeJSONRows(rCommitOv, marker)
	dirtyPreparedBatchUpdates(cCommitOv, marker)
	// Simulate durable wait buffer release before inserting/committing a real doc.
	txCommit.releaseStageBuffersBeforeDurableWait()
	assertNativeJSONRowZero(t, "post-durable-wait batchRows", txCommit.batchRows[:cap(txCommit.batchRows)])
	assertPreparedBatchUpdateZero(t, "post-durable-wait batchChanged", txCommit.batchChanged[:cap(txCommit.batchChanged)])
	if txCommit.batchRowsOverflow != nil || txCommit.batchChangedOverflow != nil {
		t.Fatalf("expected overflow slices cleared after releaseStageBuffersBeforeDurableWait")
	}
	if err := txCommit.releasePooled(); err != nil {
		t.Fatalf("commit releasePooled: %v", err)
	}
	// Run a real committed batch transaction through beginPooled + InsertBatch + Commit + releasePooled
	// with >= 128 rows so batchRows/batchChanged enter the strong pools.
	txReal, err := mgr.nativeJSON.beginPooled("w45_lifecycle")
	if err != nil {
		t.Fatalf("real beginPooled: %v", err)
	}
	ids := make([][]byte, ovN)
	docs := make([][]byte, ovN)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("w45-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"_id":"w45-%04d","v":%d}`, i, i))
	}
	if err := txReal.InsertBatch(ids, docs); err != nil {
		_ = txReal.releasePooled()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := txReal.Commit(); err != nil {
		_ = txReal.releasePooled()
		t.Fatalf("Commit: %v", err)
	}
	if err := txReal.releasePooled(); err != nil {
		t.Fatalf("real releasePooled: %v", err)
	}
	// Confirm every slice currently in rows/changed strong pools after the real commit is strictly zeroed.
	for _, s := range nativeJSONTxnBatchRowsStrongPool.drain() {
		assertNativeJSONRowZero(t, "post-commit pooled rows", s[:cap(s)])
	}
	for _, s := range nativeJSONTxnBatchChangedStrongPool.drain() {
		assertPreparedBatchUpdateZero(t, "post-commit pooled changed", s[:cap(s)])
	}
	verifyFreshZero("after real commit", nil, nil)

	// 2. Rollback / Close without commit.
	// Drain strong pools first so we can verify the exact primary and overflow
	// buffers returned by releasePooled without reading through stale aliases.
	w18DrainBatchStrongPools()
	txRollback, err := mgr.nativeJSON.beginPooled("w45_lifecycle")
	if err != nil {
		t.Fatalf("rollback beginPooled: %v", err)
	}
	rRB := txRollback.allocBatchRows(ovN)
	cRB := txRollback.allocBatchChanged(ovN)
	rRBOv := txRollback.allocBatchRows(ovN)
	cRBOv := txRollback.allocBatchChanged(ovN)
	if len(rRB) != ovN || len(cRB) != ovN || len(rRBOv) != ovN || len(cRBOv) != ovN {
		_ = txRollback.releasePooled()
		t.Fatalf("unexpected rollback slice lengths: rows=(%d,%d) changed=(%d,%d), want all %d", len(rRB), len(rRBOv), len(cRB), len(cRBOv), ovN)
	}
	if len(txRollback.batchRowsOverflow) != 1 || cap(txRollback.batchRowsOverflow[0]) <= ovN {
		_ = txRollback.releasePooled()
		t.Fatalf("expected rollback rows overflow buffer, got count=%d", len(txRollback.batchRowsOverflow))
	}
	if len(txRollback.batchChangedOverflow) != 1 || cap(txRollback.batchChangedOverflow[0]) <= ovN {
		_ = txRollback.releasePooled()
		t.Fatalf("expected rollback changed overflow buffer, got count=%d", len(txRollback.batchChangedOverflow))
	}
	dirtyNativeJSONRows(rRB, marker)
	dirtyPreparedBatchUpdates(cRB, marker)
	dirtyNativeJSONRows(rRBOv, marker)
	dirtyPreparedBatchUpdates(cRBOv, marker)
	rbRowsPrimaryPtr, rbRowsPrimaryLen := &rRB[0], len(rRB)
	rbRowsOvPtr, rbRowsOvLen := &rRBOv[0], len(rRBOv)
	rbChgPrimaryPtr, rbChgPrimaryLen := &cRB[0], len(cRB)
	rbChgOvPtr, rbChgOvLen := &cRBOv[0], len(cRBOv)
	if rbRowsPrimaryPtr == rbRowsOvPtr || rbChgPrimaryPtr == rbChgOvPtr {
		_ = txRollback.releasePooled()
		t.Fatalf("expected distinct primary and overflow buffers on rollback")
	}
	// Drop slice aliases before ownership returns to the pools.
	rRB, rRBOv, cRB, cRBOv = nil, nil, nil, nil
	if err := txRollback.releasePooled(); err != nil {
		t.Fatalf("rollback releasePooled: %v", err)
	}
	drainedRBRows := nativeJSONTxnBatchRowsStrongPool.drain()
	drainedRBChg := nativeJSONTxnBatchChangedStrongPool.drain()
	var seenRBRowsPrimary, seenRBRowsOv, seenRBChgPrimary, seenRBChgOv bool
	for _, s := range drainedRBRows {
		if cap(s) == 0 {
			continue
		}
		ptr := &s[:1][0]
		switch ptr {
		case rbRowsPrimaryPtr:
			if cap(s) < rbRowsPrimaryLen {
				t.Fatalf("reclaimed rollback primary rows cap=%d < dirtiedLen=%d", cap(s), rbRowsPrimaryLen)
			}
			assertNativeJSONRowZero(t, "rollback primary rows", s[:rbRowsPrimaryLen])
			assertNativeJSONRowZero(t, "rollback primary rows full cap", s[:cap(s)])
			seenRBRowsPrimary = true
		case rbRowsOvPtr:
			if cap(s) < rbRowsOvLen {
				t.Fatalf("reclaimed rollback overflow rows cap=%d < dirtiedLen=%d", cap(s), rbRowsOvLen)
			}
			assertNativeJSONRowZero(t, "rollback overflow rows", s[:rbRowsOvLen])
			assertNativeJSONRowZero(t, "rollback overflow rows full cap", s[:cap(s)])
			seenRBRowsOv = true
		}
	}
	for _, s := range drainedRBChg {
		if cap(s) == 0 {
			continue
		}
		ptr := &s[:1][0]
		switch ptr {
		case rbChgPrimaryPtr:
			if cap(s) < rbChgPrimaryLen {
				t.Fatalf("reclaimed rollback primary changed cap=%d < dirtiedLen=%d", cap(s), rbChgPrimaryLen)
			}
			assertPreparedBatchUpdateZero(t, "rollback primary changed", s[:rbChgPrimaryLen])
			assertPreparedBatchUpdateZero(t, "rollback primary changed full cap", s[:cap(s)])
			seenRBChgPrimary = true
		case rbChgOvPtr:
			if cap(s) < rbChgOvLen {
				t.Fatalf("reclaimed rollback overflow changed cap=%d < dirtiedLen=%d", cap(s), rbChgOvLen)
			}
			assertPreparedBatchUpdateZero(t, "rollback overflow changed", s[:rbChgOvLen])
			assertPreparedBatchUpdateZero(t, "rollback overflow changed full cap", s[:cap(s)])
			seenRBChgOv = true
		}
	}
	if !seenRBRowsPrimary || !seenRBRowsOv {
		t.Fatalf("did not reclaim exact rollback rows buffers from strong pool: primary=%v overflow=%v drained=%d", seenRBRowsPrimary, seenRBRowsOv, len(drainedRBRows))
	}
	if !seenRBChgPrimary || !seenRBChgOv {
		t.Fatalf("did not reclaim exact rollback changed buffers from strong pool: primary=%v overflow=%v drained=%d", seenRBChgPrimary, seenRBChgOv, len(drainedRBChg))
	}

	// 3. Panic unwind path with deferred releasePooled.
	var panicRowsPtr *nativeJSONRow
	var panicChangedPtr *preparedBatchUpdate
	func() {
		txPanic, err := mgr.nativeJSON.beginPooled("w45_lifecycle")
		if err != nil {
			t.Fatalf("panic beginPooled: %v", err)
		}
		defer func() {
			r := recover()
			if r == nil {
				t.Fatalf("expected panic")
			}
			if got := fmt.Sprint(r); got != "w45-boom" {
				t.Fatalf("unexpected panic value: %q", got)
			}
		}()
		defer func() {
			if err := txPanic.releasePooled(); err != nil {
				t.Fatalf("panic releasePooled: %v", err)
			}
		}()
		// Allocate exact strong-pool-eligible power-of-2 capacity so we can verify reuse.
		rows := txPanic.allocBatchRows(256)
		chg := txPanic.allocBatchChanged(256)
		rowsOv := txPanic.allocBatchRows(512)
		chgOv := txPanic.allocBatchChanged(512)
		dirtyNativeJSONRows(rows, marker)
		dirtyPreparedBatchUpdates(chg, marker)
		dirtyNativeJSONRows(rowsOv, marker)
		dirtyPreparedBatchUpdates(chgOv, marker)
		panicRowsPtr = &rowsOv[0]
		panicChangedPtr = &chgOv[0]
		panic("w45-boom")
	}()

	// Reacquire directly from strong pools and confirm both promoted slices and
	// displaced slices are strictly zeroed.
	gotRows := nativeJSONTxnBatchRowsStrongPool.get(512)
	gotChg := nativeJSONTxnBatchChangedStrongPool.get(512)
	if gotRows == nil || &gotRows[:1][0] != panicRowsPtr {
		t.Fatalf("expected promoted panic rows slice in strong pool")
	}
	if gotChg == nil || &gotChg[:1][0] != panicChangedPtr {
		t.Fatalf("expected promoted panic changed slice in strong pool")
	}
	assertNativeJSONRowZero(t, "panic promoted rows", gotRows[:cap(gotRows)])
	assertPreparedBatchUpdateZero(t, "panic promoted changed", gotChg[:cap(gotChg)])

	for {
		s := nativeJSONTxnBatchRowsStrongPool.get(128)
		if s == nil {
			break
		}
		assertNativeJSONRowZero(t, "panic pooled rows", s[:cap(s)])
	}
	for {
		s := nativeJSONTxnBatchChangedStrongPool.get(128)
		if s == nil {
			break
		}
		assertPreparedBatchUpdateZero(t, "panic pooled changed", s[:cap(s)])
	}

	// Ensure mutations/effects pools remain balanced and cleared too.
	for _, m := range nativeJSONTxnBatchMutStrongPool.drain() {
		var zero memtable.COWMutation
		for i := range m[:cap(m)] {
			if m[:cap(m)][i].Key != nil || m[:cap(m)][i].Value != nil {
				t.Fatalf("mut[%d] not zeroed: got %+v, want %+v", i, m[:cap(m)][i], zero)
			}
		}
	}
	for _, e := range nativeJSONTxnBatchEffStrongPool.drain() {
		var zero txnhistory.Effect
		for i := range e[:cap(e)] {
			if e[:cap(e)][i].Key != nil || e[:cap(e)][i].End != nil {
				t.Fatalf("eff[%d] not zeroed: got %+v, want %+v", i, e[:cap(e)][i], zero)
			}
		}
	}
}
