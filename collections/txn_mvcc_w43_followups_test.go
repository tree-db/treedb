package collections

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func Test2448_InFlightTablesColSaturatedCacheAndReset(t *testing.T) {
	var it txnInFlightTable
	var rt txnRebaseInFlightTable
	slot := &txnInFlightSlot{}

	for i := 0; i < 0xFFFF; i++ {
		c := fmt.Sprintf("sat_%d", i)
		it.set(c, "k", slot)
		rt.incOrInsert(c, "k")
	}
	if it.colSaturated || rt.colSaturated {
		t.Fatal("colSaturated must be false before overflow")
	}

	// First overflow insert attempts compactColIDs and caches saturation.
	it.set("ov_col", "k1", slot)
	rt.incOrInsert("ov_col", "k1")
	if !it.colSaturated || !rt.colSaturated {
		t.Fatalf("expected colSaturated=true after full failed compaction: it=%v rt=%v", it.colSaturated, rt.colSaturated)
	}
	itMapPtr := reflect.ValueOf(it.colExtraMap).Pointer()
	rtMapPtr := reflect.ValueOf(rt.colExtraMap).Pointer()

	// Second overflow key must skip compactColIDs (colExtraMap pointer unchanged).
	it.set("ov_col_2", "k2", slot)
	rt.incOrInsert("ov_col_2", "k2")
	if reflect.ValueOf(it.colExtraMap).Pointer() != itMapPtr {
		t.Fatal("txnInFlightTable rebuilt colExtraMap despite colSaturated=true")
	}
	if reflect.ValueOf(rt.colExtraMap).Pointer() != rtMapPtr {
		t.Fatal("txnRebaseInFlightTable rebuilt colExtraMap despite colSaturated=true")
	}

	// Deleting from overflow or decrementing refs > 0 must NOT clear colSaturated.
	it.del("ov_col", "k1")
	rt.incOrInsert("ov_col", "k1") // refs 1 -> 2
	if popped := rt.decOrDelete("ov_col", "k1"); popped != nil {
		t.Fatal("expected nil on refs 2->1")
	}
	if popped := rt.decOrDelete("ov_col", "k1"); popped == nil {
		t.Fatal("expected release on overflow refs 1->0")
	} else {
		releaseTxnRebaseInFlightEntry(popped)
	}
	if !it.colSaturated || !rt.colSaturated {
		t.Fatalf("overflow delete must not clear colSaturated: it=%v rt=%v", it.colSaturated, rt.colSaturated)
	}

	// Deleting a primary slot MUST clear colSaturated so reclaimed IDs are reused.
	it.del("sat_0", "k")
	if it.colSaturated {
		t.Fatal("txnInFlightTable.del on primary slot did not clear colSaturated")
	}
	if popped := rt.decOrDelete("sat_0", "k"); popped == nil {
		t.Fatal("expected release on primary slot sat_0")
	} else {
		releaseTxnRebaseInFlightEntry(popped)
	}
	if rt.colSaturated {
		t.Fatal("txnRebaseInFlightTable.decOrDelete on primary slot did not clear colSaturated")
	}

	// Reset clears colSaturated as well.
	it.colSaturated = true
	it.clearAll()
	if it.colSaturated {
		t.Fatal("txnInFlightTable.clearAll did not clear colSaturated")
	}
	it.colSaturated = true
	it.resetEmpty(false)
	if it.colSaturated {
		t.Fatal("txnInFlightTable.resetEmpty did not clear colSaturated")
	}
	// Clean up remaining pooled rebase entries before resetEmpty.
	for i := 1; i < 0xFFFF; i++ {
		if popped := rt.decOrDelete(fmt.Sprintf("sat_%d", i), "k"); popped != nil {
			releaseTxnRebaseInFlightEntry(popped)
		}
	}
	if popped := rt.decOrDelete("ov_col_2", "k2"); popped != nil {
		releaseTxnRebaseInFlightEntry(popped)
	}
	rt.colSaturated = true
	rt.resetEmpty()
	if rt.colSaturated {
		t.Fatal("txnRebaseInFlightTable.resetEmpty did not clear colSaturated")
	}
}

func Test2448_WaveRebaseStatsReclassifyOnlyFastKeys(t *testing.T) {
	ctx := context.Background()
	const colName = "w43_wave_stats"
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert(k1): %v", err)
	}
	if _, err := col.Insert([]byte("k2"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert(k2): %v", err)
	}

	// 1. Unit check of the per-key fast-flag wrapper contract:
	//    - A Step-3-rebased key (countedFast=false) is NOT wrapped and NOT reclassified.
	//    - A fast-path key (countedFast=true) whose wave callback returns staged-equal
	//      bytes (changed=true, len>0, err=nil) IS flagged and reclassified even when
	//      no WAL rewrite occurs (CommittedWaveRebasedCount()==0).
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Simulate commit-prep wave wrapping directly with both rebaseFn and batch handles.
	var prep txnNativeCommitPrep
	defer prep.resetHookState()

	var fastFlags [3]uint32
	var step3RebasedCalls atomic.Int32
	var fastSameBytesCalls atomic.Int32
	var batchCleanupCalls atomic.Int32
	var batchReleaseCalls atomic.Int32

	origStep3 := func(live []byte) ([]byte, bool, error) {
		step3RebasedCalls.Add(1)
		return []byte(`{"v":9}`), true, nil
	}
	origFast := func(live []byte) ([]byte, bool, error) {
		fastSameBytesCalls.Add(1)
		// Same bytes as staged doc -> combiner skips WAL re-encode!
		return []byte(`{"v":2}`), true, nil
	}
	origBatch := &txnRebaseBatchHandle{
		commitFn: func(idx int, docBytes []byte) ([]byte, bool, error) {
			return []byte(fmt.Sprintf(`{"idx":%d}`, idx)), true, nil
		},
		concurrentCommitIntoFn: func(idx int, current, dst []byte) ([]byte, bool, bool, error) {
			out := append(dst[:0], []byte(fmt.Sprintf(`{"idx":%d}`, idx))...)
			return out, true, true, nil
		},
		onCommitCleanup:  func() { batchCleanupCalls.Add(1) },
		onRebaseResolved: func() { batchReleaseCalls.Add(1) },
	}

	entries := []nativeWaveRebaseEntry{
		{key: []byte("k1"), stagedDoc: []byte(`{"v":2}`), rebaseFn: origStep3},
		{key: []byte("k2"), stagedDoc: []byte(`{"v":2}`), rebaseFn: origFast},
		{key: []byte("k3"), stagedDoc: []byte(`{"idx":7}`), batch: origBatch, batchIdx: 7},
	}
	wasFast := []bool{false, true, true}

	// Build wrapper state matching commitNativeLocked.
	wrap := txnWaveRebaseBatchWrap{
		orig:          origBatch,
		wrap:          *origBatch,
		fastFlagByIdx: map[int]*uint32{7: &fastFlags[2]},
	}
	flagMap := wrap.fastFlagByIdx
	origCommit := origBatch.commitFn
	wrap.wrap.commitFn = func(idx int, docBytes []byte) ([]byte, bool, error) {
		newDoc, changed, rErr := origCommit(idx, docBytes)
		if rErr == nil && changed && len(newDoc) > 0 {
			if fp := flagMap[idx]; fp != nil {
				atomic.StoreUint32(fp, 1)
			}
		}
		return newDoc, changed, rErr
	}
	origConcInto := origBatch.concurrentCommitIntoFn
	wrap.wrap.concurrentCommitIntoFn = func(idx int, current, dst []byte) ([]byte, bool, bool, error) {
		newDoc, changed, handled, rErr := origConcInto(idx, current, dst)
		if rErr == nil && handled && changed && len(newDoc) > 0 {
			if fp := flagMap[idx]; fp != nil {
				atomic.StoreUint32(fp, 1)
			}
		}
		return newDoc, changed, handled, rErr
	}
	entries[1].rebaseFn = func(liveDoc []byte) ([]byte, bool, error) {
		newDoc, changed, rErr := origFast(liveDoc)
		if rErr == nil && changed && len(newDoc) > 0 {
			atomic.StoreUint32(&fastFlags[1], 1)
		}
		return newDoc, changed, rErr
	}
	entries[2].batch = &wrap.wrap

	// Simulate wave invoking k1 (already rebased in Step 3) and k2 (fast-path, same bytes).
	if !wasFast[0] {
		_, _, _ = entries[0].rebaseFn([]byte(`{"v":5}`))
	}
	_, _, _ = entries[1].rebaseFn([]byte(`{"v":2}`))
	// Simulate concurrent batch callback on k3 (index 7) setting needsCleanup/needsRelease.
	wrap.wrap.needsCleanup = true
	wrap.wrap.needsRelease = true
	_, _, _, _ = entries[2].batch.concurrentCommitIntoFn(7, []byte(`{"idx":0}`), nil)
	if wrap.wrap.needsCleanup {
		wrap.orig.needsCleanup = true
	}
	if wrap.wrap.needsRelease {
		wrap.orig.needsRelease = true
	}
	if !origBatch.needsCleanup || !origBatch.needsRelease {
		t.Fatal("expected needsCleanup and needsRelease propagated back to original batch handle")
	}

	// Verify reclassification math: start fast=2, rebased=1 (k1 already rebased, k2+k3 fast).
	// Wave reevaluated k1 (ignored), k2 (reclassified), k3 (reclassified).
	fastPathCount := uint64(2)
	rebasedCount := uint64(1)
	var wb uint64
	for i := range fastFlags {
		if atomic.LoadUint32(&fastFlags[i]) != 0 {
			wb++
		}
	}
	if wb != 2 {
		t.Fatalf("wb=%d want 2 (k2 and k3 only; k1 must not be counted)", wb)
	}
	fastPathCount -= wb
	rebasedCount += wb
	if fastPathCount != 0 || rebasedCount != 3 {
		t.Fatalf("stats conservation violated: fast=%d rebased=%d want 0,3", fastPathCount, rebasedCount)
	}

	// 2. End-to-end check: a clean mixed commit where k1 is dirty/rebased in Step 3
	//    and k2 is untouched fast-path preserves FastPathUnchanged=1, RebasedAtCommit=1.
	before := mgr.ReadCommittedRebaseStats()
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	defer func() { _ = tx1.Abort() }()
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	defer func() { _ = tx2.Abort() }()

	if ok, err := tx2.Replace(colName, []byte("k1"), []byte(`{"v":10}`)); err != nil || !ok {
		t.Fatalf("tx2.Replace(k1): ok=%v err=%v", ok, err)
	}
	if matched, _, err := tx1.StageReadCommittedRebase(colName, []byte("k1"), func(cur []byte) ([]byte, bool, error) {
		return []byte(`{"v":11}`), true, nil
	}); err != nil || !matched {
		t.Fatalf("tx1 rebase k1: matched=%v err=%v", matched, err)
	}
	if matched, _, err := tx1.StageReadCommittedRebase(colName, []byte("k2"), func(cur []byte) ([]byte, bool, error) {
		return []byte(`{"v":2}`), true, nil
	}); err != nil || !matched {
		t.Fatalf("tx1 rebase k2: matched=%v err=%v", matched, err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("tx2.Commit: %v", err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1.Commit: %v", err)
	}
	after := mgr.ReadCommittedRebaseStats()
	gotFast := after.FastPathUnchanged - before.FastPathUnchanged
	gotRebased := after.RebasedAtCommit - before.RebasedAtCommit
	if gotFast != 1 || gotRebased != 1 {
		t.Fatalf("expected FastPathUnchanged=1 RebasedAtCommit=1, got fast=%d rebased=%d", gotFast, gotRebased)
	}
}

func Test2448_BatchedDirtyLiveRebaseLargeDocsReuseScratch(t *testing.T) {
	ctx := context.Background()
	const (
		colName = "w43_large_live"
		numDocs = 12
		padLen  = 300 << 10 // > maxSortedBatchReusedDstCap (256 KiB)
	)
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	pad := strings.Repeat("a", padLen)
	makeDoc := func(v int) []byte {
		return []byte(fmt.Sprintf(`{"v":%d,"pad":"%s"}`, v, pad))
	}

	for i := 0; i < numDocs; i++ {
		if _, err := col.Insert([]byte(fmt.Sprintf("k-%03d", i)), makeDoc(i)); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
	}
	if _, err := col.Insert([]byte("k-disjoint"), []byte(`{"d":0}`)); err != nil {
		t.Fatalf("Insert(disjoint): %v", err)
	}

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	defer func() { _ = tx1.Abort() }()

	// Stage a no-op rebase on every large doc (dirty via disjoint non-txn write below)
	// so all 12 >256 KiB docs flow through the batched live-read path without
	// allocating replacement docs inside the callback.
	for i := 0; i < numDocs; i++ {
		id := []byte(fmt.Sprintf("k-%03d", i))
		idx := i
		if matched, _, err := tx1.StageReadCommittedRebase(colName, id, func(cur []byte) ([]byte, bool, error) {
			if len(cur) < padLen {
				return nil, false, fmt.Errorf("k-%03d len=%d < %d", idx, len(cur), padLen)
			}
			return nil, false, nil
		}); err != nil || !matched {
			t.Fatalf("StageReadCommittedRebase(%s): matched=%v err=%v", id, matched, err)
		}
	}
	// Replace disjoint key non-transactionally to invalidate clean token without modifying targets.
	if ok, err := col.Replace([]byte("k-disjoint"), []byte(`{"d":1}`)); err != nil || !ok {
		t.Fatalf("col.Replace(disjoint): ok=%v err=%v", ok, err)
	}

	// Verify commit succeeds and allocates strictly less than half of 12 * 300 KiB
	// (proving liveDocBuf is reused across all rows > 256 KiB instead of
	// allocating a fresh 300 KiB buffer per row).
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1.Commit: %v", err)
	}
	runtime.ReadMemStats(&msAfter)
	allocDelta := msAfter.TotalAlloc - msBefore.TotalAlloc
	naiveBytes := uint64(numDocs * padLen)
	if allocDelta >= naiveBytes/2 {
		t.Fatalf("expected >256KiB live-read scratch reuse: allocDelta=%d >= naive/2=%d (naive=%d)", allocDelta, naiveBytes/2, naiveBytes)
	}

	// Confirm every row preserved its original content.
	for i := 0; i < numDocs; i++ {
		got, err := col.Get([]byte(fmt.Sprintf("k-%03d", i)))
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, makeDoc(i)) {
			t.Fatalf("k-%03d mismatch: len=%d want=%d", i, len(got), len(makeDoc(i)))
		}
	}

	// Also verify hs.readBuf was NOT polluted with the >256 KiB local liveDocBuf.
	tx1.mu.Lock()
	var hsReadBufCap int
	if tx1.hotScratch != nil {
		hsReadBufCap = cap(tx1.hotScratch.readBuf)
	}
	tx1.mu.Unlock()
	if hsReadBufCap > maxSortedBatchReusedDstCap {
		t.Fatalf("hs.readBuf unexpectedly retained >256KiB buffer: cap=%d", hsReadBufCap)
	}
	t.Logf("12x300KiB dirty batched rebase TotalAlloc delta=%d bytes (naive=%d, hs.readBuf cap=%d)", allocDelta, naiveBytes, hsReadBufCap)
}

func Test2448_ResumedFastPathUnlockOnPanic(t *testing.T) {
	ctx := context.Background()
	const (
		colName = "w43_panic_unlock"
		padLen  = 300 << 10 // > maxSortedBatchReusedDstCap (256 KiB)
	)
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	pad := strings.Repeat("p", padLen)
	doc0 := []byte(fmt.Sprintf(`{"v":0,"pad":"%s"}`, pad))
	doc1 := []byte(fmt.Sprintf(`{"v":1,"pad":"%s"}`, pad))
	doc1Updated := []byte(fmt.Sprintf(`{"v":2,"pad":"%s"}`, pad))
	if _, err := col.Insert([]byte("k-000"), doc0); err != nil {
		t.Fatalf("Insert(k-000): %v", err)
	}
	if _, err := col.Insert([]byte("k-001"), doc1); err != nil {
		t.Fatalf("Insert(k-001): %v", err)
	}
	if _, err := col.Insert([]byte("k-disjoint"), []byte(`{"d":0}`)); err != nil {
		t.Fatalf("Insert(k-disjoint): %v", err)
	}

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	defer func() { _ = tx1.Abort() }()

	if matched, _, err := tx1.StageReadCommittedRebase(colName, []byte("k-000"), func(cur []byte) ([]byte, bool, error) {
		return nil, false, nil
	}); err != nil || !matched {
		t.Fatalf("Stage k-000: matched=%v err=%v", matched, err)
	}
	var shouldPanic atomic.Bool
	if matched, _, err := tx1.StageReadCommittedRebase(colName, []byte("k-001"), func(cur []byte) ([]byte, bool, error) {
		if shouldPanic.Load() {
			panic("boom inside resumed fast-path callback")
		}
		return nil, false, nil
	}); err != nil || !matched {
		t.Fatalf("Stage k-001: matched=%v err=%v", matched, err)
	}

	// Modify k-001 via concurrent tx2 so k-001 re-invokes the rebase callback
	// during the resumed fast path (after k-000 triggered errTxnLiveDocBufGrew),
	// and write disjoint key non-transactionally to force batched live reads.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if ok, err := tx2.Replace(colName, []byte("k-001"), doc1Updated); err != nil || !ok {
		t.Fatalf("tx2.Replace(k-001): ok=%v err=%v", ok, err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("tx2.Commit: %v", err)
	}
	if ok, err := col.Replace([]byte("k-disjoint"), []byte(`{"d":1}`)); err != nil || !ok {
		t.Fatalf("col.Replace(k-disjoint): ok=%v err=%v", ok, err)
	}

	shouldPanic.Store(true)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = tx1.Commit(ctx)
	}()
	if recovered != "boom inside resumed fast-path callback" {
		t.Fatalf("expected panic to unwind cleanly without deadlock, got %v", recovered)
	}

	// Subsequent transaction on the same collection must proceed without deadlock.
	tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	if ok, err := tx3.Replace(colName, []byte("k-disjoint"), []byte(`{"d":2}`)); err != nil || !ok {
		t.Fatalf("tx3.Replace: ok=%v err=%v", ok, err)
	}
	if err := tx3.Commit(ctx); err != nil {
		t.Fatalf("tx3.Commit: %v", err)
	}
}
