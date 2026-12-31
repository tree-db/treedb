package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func w7_1384_makeIDs(prefix string, n int) [][]byte {
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%s%012x", prefix, uint64(i)+1))
	}
	return ids
}

func w7_1384_runTwoCollectionBatch4096Cycle(tb testing.TB, mgr *CollectionManager, accIDs, txfIDs, ownedDst [][]byte) *NativeJSONTxn {
	tb.Helper()
	const batchN = 4096
	tx, err := mgr.nativeJSON.beginPooled("accounts", "transfers")
	if err != nil {
		tb.Fatalf("beginPooled: %v", err)
	}
	ns0 := tx.bindings[0].namespace()
	ns1 := tx.bindings[1].namespace()
	if err := tx.trackPointDependenciesBatchInto(ns0, txnhistory.PointEffect, batchN, func(i int) []byte { return accIDs[i] }, ownedDst); err != nil {
		_ = tx.releasePooled()
		tb.Fatalf("trackPointDependenciesBatchInto(accounts): %v", err)
	}
	r0 := tx.allocBatchRows(batchN)
	c0 := tx.allocBatchChanged(batchN)
	m0 := tx.allocBatchMutations(batchN)
	e0 := tx.allocBatchEffects(batchN)
	r0[0].id = accIDs[0]
	c0[0].documentID = accIDs[0]
	m0[0].Key = accIDs[0]
	e0[0].Key = accIDs[0]

	if err := tx.trackPointDependenciesBatchInto(ns1, txnhistory.PointEffect, batchN, func(i int) []byte { return txfIDs[i] }, ownedDst); err != nil {
		_ = tx.releasePooled()
		tb.Fatalf("trackPointDependenciesBatchInto(transfers): %v", err)
	}
	r1 := tx.allocBatchRows(batchN)
	c1 := tx.allocBatchChanged(batchN)
	m1 := tx.allocBatchMutations(batchN)
	e1 := tx.allocBatchEffects(batchN)
	r1[0].id = txfIDs[0]
	c1[0].documentID = txfIDs[0]
	m1[0].Key = txfIDs[0]
	e1[0].Key = txfIDs[0]

	eMerged := tx.allocBatchEffects(2 * batchN)
	eMerged[0].Key = accIDs[0]
	eMerged[batchN].Key = txfIDs[0]

	return tx
}

func TestW7_1384_PerBufferPoolCapsByteBoundedAndOversizedDrop(t *testing.T) {
	const maxBytes = 2 << 20
	checks := []struct {
		name     string
		maxCap   uintptr
		elemSize uintptr
	}{
		{name: "pooledDeps", maxCap: nativeJSONTxnDepsPoolMaxCap, elemSize: unsafe.Sizeof(txnhistory.Dependency{})},
		{name: "batchRows", maxCap: nativeJSONTxnBatchRowsPoolMaxCap, elemSize: unsafe.Sizeof(nativeJSONRow{})},
		{name: "batchChanged", maxCap: nativeJSONTxnBatchChangedPoolMaxCap, elemSize: unsafe.Sizeof(preparedBatchUpdate{})},
		{name: "batchMutations", maxCap: nativeJSONTxnBatchMutPoolMaxCap, elemSize: unsafe.Sizeof(memtable.COWMutation{})},
		{name: "batchEffects", maxCap: nativeJSONTxnBatchEffPoolMaxCap, elemSize: unsafe.Sizeof(txnhistory.Effect{})},
	}
	for _, tc := range checks {
		totalBytes := tc.maxCap * tc.elemSize
		if totalBytes > maxBytes {
			t.Fatalf("%s cap=%d * sizeof=%d = %d bytes > %d (2 MiB)", tc.name, tc.maxCap, tc.elemSize, totalBytes, maxBytes)
		}
		if tc.maxCap < 8192 {
			t.Fatalf("%s cap=%d < 8192 (must fit 4096+4096 two-statement batches)", tc.name, tc.maxCap)
		}
	}

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "cap_drop")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. Oversized (maxCap + 1) allocations via allocators must never be promoted or retained.
	tx, err := mgr.nativeJSON.beginPooled("cap_drop")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.pooledDeps = nil
	tx.batchRows = nil
	tx.batchChanged = nil
	tx.batchMutations = nil
	tx.batchEffects = nil

	tx.growDependencies(nativeJSONTxnDepsPoolMaxCap + 1)
	overRows := tx.allocBatchRows(nativeJSONTxnBatchRowsPoolMaxCap + 1)
	overChanged := tx.allocBatchChanged(nativeJSONTxnBatchChangedPoolMaxCap + 1)
	overMuts := tx.allocBatchMutations(nativeJSONTxnBatchMutPoolMaxCap + 1)
	overEffs := tx.allocBatchEffects(nativeJSONTxnBatchEffPoolMaxCap + 1)
	overRows[0].id = []byte("ov-row")
	overChanged[0].documentID = []byte("ov-chg")
	overMuts[0].Key = []byte("ov-mut")
	overEffs[0].Key = []byte("ov-eff")

	tx.releaseStageBuffersBeforeDurableWait()
	if tx.batchRowsOverflow != nil || tx.batchChangedOverflow != nil || tx.batchMutationsOverflow != nil || tx.batchEffectsOverflow != nil {
		_ = tx.releasePooled()
		t.Fatalf("oversized overflow slices were not dropped before durable wait")
	}
	if overRows[0].id == nil || overChanged[0].documentID == nil || overMuts[0].Key == nil || overEffs[0].Key == nil {
		_ = tx.releasePooled()
		t.Fatalf("expected dropped oversized overflow slices to skip redundant clear (W41-5)")
	}
	if cap(tx.pooledDeps) > nativeJSONTxnDepsPoolMaxCap ||
		cap(tx.batchRows) > nativeJSONTxnBatchRowsPoolMaxCap ||
		cap(tx.batchChanged) > nativeJSONTxnBatchChangedPoolMaxCap ||
		cap(tx.batchMutations) > nativeJSONTxnBatchMutPoolMaxCap ||
		cap(tx.batchEffects) > nativeJSONTxnBatchEffPoolMaxCap {
		_ = tx.releasePooled()
		t.Fatalf("oversized slice was promoted: deps=%d rows=%d changed=%d muts=%d effs=%d",
			cap(tx.pooledDeps), cap(tx.batchRows), cap(tx.batchChanged), cap(tx.batchMutations), cap(tx.batchEffects))
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled(1): %v", err)
	}

	// 2. Direct pre-populated oversized slices (maxCap + 1) must be dropped on releasePooled.
	tx2, err := mgr.nativeJSON.beginPooled("cap_drop")
	if err != nil {
		t.Fatalf("beginPooled(2): %v", err)
	}
	tx2.pooledDeps = make([]txnhistory.Dependency, 0, nativeJSONTxnDepsPoolMaxCap+1)
	tx2.batchRows = make([]nativeJSONRow, 0, nativeJSONTxnBatchRowsPoolMaxCap+1)
	tx2.batchChanged = make([]preparedBatchUpdate, 0, nativeJSONTxnBatchChangedPoolMaxCap+1)
	tx2.batchMutations = make([]memtable.COWMutation, 0, nativeJSONTxnBatchMutPoolMaxCap+1)
	tx2.batchEffects = make([]txnhistory.Effect, 0, nativeJSONTxnBatchEffPoolMaxCap+1)
	if err := tx2.releasePooled(); err != nil {
		t.Fatalf("releasePooled(2): %v", err)
	}
	if tx2.pooledDeps != nil || tx2.batchRows != nil || tx2.batchChanged != nil || tx2.batchMutations != nil || tx2.batchEffects != nil {
		t.Fatalf("releasePooled failed to drop oversized buffers: deps=%d rows=%d changed=%d muts=%d effs=%d",
			cap(tx2.pooledDeps), cap(tx2.batchRows), cap(tx2.batchChanged), cap(tx2.batchMutations), cap(tx2.batchEffects))
	}
}

func TestW7_1384_ReleaseStageBuffersBeforeDurableWaitClearsOverflowAndPromotes(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "ovf_clear_a", "ovf_clear_b")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	tx, err := mgr.nativeJSON.beginPooled("ovf_clear_a", "ovf_clear_b")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	// Start from clean empty pool buffers so warm-up overflow is deterministically exercised.
	tx.batchRows = nil
	tx.batchChanged = nil
	tx.batchMutations = nil
	tx.batchEffects = nil

	const n = 4096
	r0 := tx.allocBatchRows(n)
	r0[0].id = []byte("r0-first")
	r0[n-1].current = []byte("r0-last")
	r1 := tx.allocBatchRows(n)
	r1[0].id = []byte("r1-first")
	r1[n-1].current = []byte("r1-last")

	c0 := tx.allocBatchChanged(n)
	c0[0].documentID = []byte("c0-first")
	c0[n-1].document = []byte("c0-last")
	c1 := tx.allocBatchChanged(n)
	c1[0].documentID = []byte("c1-first")
	c1[n-1].document = []byte("c1-last")

	m0 := tx.allocBatchMutations(n)
	m0[0].Key = []byte("m0-first")
	m0[n-1].Value = []byte("m0-last")
	m1 := tx.allocBatchMutations(n)
	m1[0].Key = []byte("m1-first")
	m1[n-1].Value = []byte("m1-last")

	e0 := tx.allocBatchEffects(n)
	e0[0].Key = []byte("e0-first")
	e1 := tx.allocBatchEffects(n)
	e1[0].Key = []byte("e1-first")
	e2 := tx.allocBatchEffects(2 * n)
	e2[0].Key = []byte("e2-first")
	e2[2*n-1].Key = []byte("e2-last")

	// Before releaseStageBuffersBeforeDurableWait: original batch slices MUST NOT be overwritten!
	if cap(tx.batchRows) != n || string(r0[0].id) != "r0-first" || string(r1[0].id) != "r1-first" {
		_ = tx.releasePooled()
		t.Fatalf("batchRows mutated early during overflow: cap=%d r0[0]=%q r1[0]=%q", cap(tx.batchRows), r0[0].id, r1[0].id)
	}
	if cap(tx.batchChanged) != n || string(c0[0].documentID) != "c0-first" || string(c1[0].documentID) != "c1-first" {
		_ = tx.releasePooled()
		t.Fatalf("batchChanged mutated early during overflow: cap=%d", cap(tx.batchChanged))
	}
	if cap(tx.batchMutations) != n || string(m0[0].Key) != "m0-first" || string(m1[0].Key) != "m1-first" {
		_ = tx.releasePooled()
		t.Fatalf("batchMutations mutated early during overflow: cap=%d", cap(tx.batchMutations))
	}
	if cap(tx.batchEffects) != n || string(e0[0].Key) != "e0-first" || string(e1[0].Key) != "e1-first" || string(e2[0].Key) != "e2-first" {
		_ = tx.releasePooled()
		t.Fatalf("batchEffects mutated early during overflow: cap=%d", cap(tx.batchEffects))
	}

	// releaseStageBuffersBeforeDurableWait must zero BOTH primary AND overflow slices BEFORE stage leases close.
	tx.releaseStageBuffersBeforeDurableWait()

	if r0[0].id != nil || r0[n-1].current != nil || r1[0].id != nil || r1[n-1].current != nil {
		_ = tx.releasePooled()
		t.Fatalf("batchRows primary/overflow not cleared before durable wait")
	}
	if c0[0].documentID != nil || c0[n-1].document != nil || c1[0].documentID != nil || c1[n-1].document != nil {
		_ = tx.releasePooled()
		t.Fatalf("batchChanged primary/overflow not cleared before durable wait")
	}
	if m0[0].Key != nil || m0[n-1].Value != nil || m1[0].Key != nil || m1[n-1].Value != nil {
		_ = tx.releasePooled()
		t.Fatalf("batchMutations primary/overflow not cleared before durable wait")
	}
	if e0[0].Key != nil || e1[0].Key != nil || e2[0].Key != nil || e2[2*n-1].Key != nil {
		_ = tx.releasePooled()
		t.Fatalf("batchEffects primary/overflow not cleared before durable wait")
	}
	if tx.batchRowsOverflow != nil || tx.batchChangedOverflow != nil || tx.batchMutationsOverflow != nil || tx.batchEffectsOverflow != nil {
		_ = tx.releasePooled()
		t.Fatalf("overflow slice trackers not cleared before durable wait")
	}
	if cap(tx.batchRows) != 2*n || len(tx.batchRows) != 0 || tx.batchRowsUsed != 0 {
		_ = tx.releasePooled()
		t.Fatalf("batchRows not promoted cleanly: len=%d cap=%d used=%d", len(tx.batchRows), cap(tx.batchRows), tx.batchRowsUsed)
	}
	if cap(tx.batchChanged) != 2*n || len(tx.batchChanged) != 0 || tx.batchChangedUsed != 0 {
		_ = tx.releasePooled()
		t.Fatalf("batchChanged not promoted cleanly: len=%d cap=%d used=%d", len(tx.batchChanged), cap(tx.batchChanged), tx.batchChangedUsed)
	}
	if cap(tx.batchMutations) != 2*n || len(tx.batchMutations) != 0 || tx.batchMutationsUsed != 0 {
		_ = tx.releasePooled()
		t.Fatalf("batchMutations not promoted cleanly: len=%d cap=%d used=%d", len(tx.batchMutations), cap(tx.batchMutations), tx.batchMutationsUsed)
	}
	if cap(tx.batchEffects) != 4*n || len(tx.batchEffects) != 0 || tx.batchEffectsUsed != 0 {
		_ = tx.releasePooled()
		t.Fatalf("batchEffects not promoted cleanly: len=%d cap=%d used=%d", len(tx.batchEffects), cap(tx.batchEffects), tx.batchEffectsUsed)
	}

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
}

func TestW7_1384_TwoStatementBatch4096PooledZeroExtraSliceAllocs(t *testing.T) {
	w18DrainBatchStrongPools()
	w19DrainStrongPools()
	defer func() {
		w18DrainBatchStrongPools()
		w19DrainStrongPools()
	}()

	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "accounts", "transfers")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	w6c3DrainCOWBudget(t, mgr, budget)
	beforeStats := budget.Stats()

	const batchN = 4096
	accIDs := w7_1384_makeIDs("acc_", batchN)
	txfIDs := w7_1384_makeIDs("txf_", batchN)
	ownedDst := make([][]byte, batchN)

	// Pin GC and OS thread across the sync.Pool Put -> Get handoff so background
	// GC or P migration cannot evict the warmed entry. Under -race, Go's stdlib
	// sync.Pool.Put intentionally drops ~25% of puts under -race, and earlier
	// collections tests may leave smaller recycled NativeJSONTxn instances in
	// the process-wide pool. Retry the warm-up -> beginPooled handoff until
	// beginPooled returns the exact warmed txWarm instance (which still fails
	// deterministically on unpatched code at the cap checks below).
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	var (
		tx         *NativeJSONTxn
		depsPtr    *txnhistory.Dependency
		rowsPtr    *nativeJSONRow
		changedPtr *preparedBatchUpdate
		mutsPtr    *memtable.COWMutation
		effsPtr    *txnhistory.Effect
	)
	for attempt := 0; attempt < 64; attempt++ {
		txWarm := w7_1384_runTwoCollectionBatch4096Cycle(t, mgr, accIDs, txfIDs, ownedDst)
		txWarm.releaseStageBuffersBeforeDurableWait()
		if cap(txWarm.pooledDeps) < 2*batchN+2 {
			_ = txWarm.releasePooled()
			t.Fatalf("warmup pooledDeps cap=%d, want >= %d", cap(txWarm.pooledDeps), 2*batchN+2)
		}
		if cap(txWarm.batchRows) < 2*batchN {
			_ = txWarm.releasePooled()
			t.Fatalf("warmup batchRows cap=%d, want >= %d", cap(txWarm.batchRows), 2*batchN)
		}
		if cap(txWarm.batchChanged) < 2*batchN {
			_ = txWarm.releasePooled()
			t.Fatalf("warmup batchChanged cap=%d, want >= %d", cap(txWarm.batchChanged), 2*batchN)
		}
		if cap(txWarm.batchMutations) < 2*batchN {
			_ = txWarm.releasePooled()
			t.Fatalf("warmup batchMutations cap=%d, want >= %d", cap(txWarm.batchMutations), 2*batchN)
		}
		if cap(txWarm.batchEffects) < 4*batchN {
			_ = txWarm.releasePooled()
			t.Fatalf("warmup batchEffects cap=%d, want >= %d", cap(txWarm.batchEffects), 4*batchN)
		}
		candDepsPtr := &txWarm.pooledDeps[:1][0]
		candRowsPtr := &txWarm.batchRows[:1][0]
		candChangedPtr := &txWarm.batchChanged[:1][0]
		candMutsPtr := &txWarm.batchMutations[:1][0]
		candEffsPtr := &txWarm.batchEffects[:1][0]
		if err := txWarm.releasePooled(); err != nil {
			t.Fatalf("warmup releasePooled: %v", err)
		}
		cand, err := mgr.nativeJSON.beginPooled("accounts", "transfers")
		if err != nil {
			t.Fatalf("steady beginPooled: %v", err)
		}
		if cand == txWarm {
			tx = cand
			depsPtr = candDepsPtr
			rowsPtr = candRowsPtr
			changedPtr = candChangedPtr
			mutsPtr = candMutsPtr
			effsPtr = candEffsPtr
			break
		}
		if err := cand.releasePooled(); err != nil {
			t.Fatalf("drop-retry releasePooled: %v", err)
		}
	}
	if tx == nil {
		t.Fatalf("failed to observe recycled NativeJSONTxn from sync.Pool after 64 attempts")
	}
	// W18-1/W19-1 detach pure-data batch slices and pooledDeps into the GC-surviving
	// strong pools on releasePooled and pop them lazily on allocBatch*/growDependencies
	// so *tx never aliases a strong-pooled slice.
	if tx.pooledDeps != nil || tx.batchRows != nil || tx.batchChanged != nil || tx.batchMutations != nil || tx.batchEffects != nil {
		_ = tx.releasePooled()
		t.Fatalf("expected detached pooled slices after releasePooled: deps=%v rows=%v changed=%v muts=%v effs=%v",
			tx.pooledDeps != nil, tx.batchRows != nil, tx.batchChanged != nil, tx.batchMutations != nil, tx.batchEffects != nil)
	}

	ns0 := tx.bindings[0].namespace()
	ns1 := tx.bindings[1].namespace()
	if err := tx.trackPointDependenciesBatchInto(ns0, txnhistory.PointEffect, batchN, func(i int) []byte { return accIDs[i] }, ownedDst); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("steady track(0): %v", err)
	}
	r0 := tx.allocBatchRows(batchN)
	c0 := tx.allocBatchChanged(batchN)
	m0 := tx.allocBatchMutations(batchN)
	e0 := tx.allocBatchEffects(batchN)

	if err := tx.trackPointDependenciesBatchInto(ns1, txnhistory.PointEffect, batchN, func(i int) []byte { return txfIDs[i] }, ownedDst); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("steady track(1): %v", err)
	}
	r1 := tx.allocBatchRows(batchN)
	c1 := tx.allocBatchChanged(batchN)
	m1 := tx.allocBatchMutations(batchN)
	e1 := tx.allocBatchEffects(batchN)
	eMerged := tx.allocBatchEffects(2 * batchN)

	if &tx.dependencies[0] != depsPtr {
		_ = tx.releasePooled()
		t.Fatalf("steady dependencies missed pooledDeps backing")
	}
	if &r0[0] != rowsPtr || &r1[0] != &tx.batchRows[batchN] {
		_ = tx.releasePooled()
		t.Fatalf("steady batchRows missed pooled backing")
	}
	if &c0[0] != changedPtr || &c1[0] != &tx.batchChanged[batchN] {
		_ = tx.releasePooled()
		t.Fatalf("steady batchChanged missed pooled backing")
	}
	if &m0[0] != mutsPtr || &m1[0] != &tx.batchMutations[batchN] {
		_ = tx.releasePooled()
		t.Fatalf("steady batchMutations missed pooled backing")
	}
	if &e0[0] != effsPtr || &e1[0] != &tx.batchEffects[batchN] || &eMerged[0] != &tx.batchEffects[2*batchN] {
		_ = tx.releasePooled()
		t.Fatalf("steady batchEffects missed pooled backing")
	}
	if cap(tx.batchRows) < 2*batchN || cap(tx.batchChanged) < 2*batchN || cap(tx.batchMutations) < 2*batchN || cap(tx.batchEffects) < 4*batchN {
		_ = tx.releasePooled()
		t.Fatalf("steady lazily-popped batch caps too small: rows=%d changed=%d muts=%d effs=%d",
			cap(tx.batchRows), cap(tx.batchChanged), cap(tx.batchMutations), cap(tx.batchEffects))
	}
	if len(tx.batchRowsOverflow) != 0 || len(tx.batchChangedOverflow) != 0 || len(tx.batchMutationsOverflow) != 0 || len(tx.batchEffectsOverflow) != 0 {
		_ = tx.releasePooled()
		t.Fatalf("steady transaction allocated unexpected overflow slices")
	}

	tx.releaseStageBuffersBeforeDurableWait()
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("steady releasePooled: %v", err)
	}

	// Strict 0-alloc check specifically on the 5 pooled buffer operations themselves.
	// Under W18-1/W19-1, releasePooled detaches all 5 buffers into the GC-surviving
	// strong pools, so any pooled txn lazily pops them back cleanly.
	txDirect, err := mgr.nativeJSON.beginPooled("accounts", "transfers")
	if err != nil {
		t.Fatalf("direct beginPooled: %v", err)
	}
	// Trigger one lazy pop from the strong pools before checking capacities and steady 0-alloc reuse.
	txDirect.dependencies = txDirect.inlineDeps[:2]
	txDirect.growDependencies(batchN + 2)
	txDirect.clearPooledDepsLocked()
	txDirect.dependencies = nil
	_ = txDirect.allocBatchRows(batchN)
	_ = txDirect.allocBatchChanged(batchN)
	_ = txDirect.allocBatchMutations(batchN)
	_ = txDirect.allocBatchEffects(batchN)
	txDirect.clearAndPromoteBatchBuffersLocked()
	if cap(txDirect.pooledDeps) < 2*batchN+2 || cap(txDirect.batchRows) < 2*batchN || cap(txDirect.batchChanged) < 2*batchN || cap(txDirect.batchMutations) < 2*batchN || cap(txDirect.batchEffects) < 4*batchN {
		_ = txDirect.releasePooled()
		t.Fatalf("direct lazy pop missed strong-pooled buffers: deps=%d rows=%d changed=%d muts=%d effs=%d",
			cap(txDirect.pooledDeps), cap(txDirect.batchRows), cap(txDirect.batchChanged), cap(txDirect.batchMutations), cap(txDirect.batchEffects))
	}
	bufAllocs := testing.AllocsPerRun(10, func() {
		txDirect.dependencies = txDirect.inlineDeps[:2]
		txDirect.growDependencies(batchN + 2)
		txDirect.dependencies = txDirect.dependencies[:batchN+2]
		txDirect.growDependencies(2*batchN + 4)
		_ = txDirect.allocBatchRows(batchN)
		_ = txDirect.allocBatchRows(batchN)
		_ = txDirect.allocBatchChanged(batchN)
		_ = txDirect.allocBatchChanged(batchN)
		_ = txDirect.allocBatchMutations(batchN)
		_ = txDirect.allocBatchMutations(batchN)
		_ = txDirect.allocBatchEffects(batchN)
		_ = txDirect.allocBatchEffects(batchN)
		_ = txDirect.allocBatchEffects(2 * batchN)
		txDirect.clearPooledDepsLocked()
		txDirect.dependencies = nil
		txDirect.clearAndPromoteBatchBuffersLocked()
	})
	if bufAllocs != 0 {
		t.Fatalf("steady 5-buffer grow/alloc cycle allocated %.1f allocs/op, want 0", bufAllocs)
	}
	if err := txDirect.releasePooled(); err != nil {
		t.Fatalf("direct releasePooled: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	afterStats := budget.Stats()
	if afterStats.ReservedBytes != beforeStats.ReservedBytes || afterStats.ExternalLeases != beforeStats.ExternalLeases {
		t.Fatalf("COW budget leak: before=%+v after=%+v", beforeStats, afterStats)
	}
}

func TestW7_1384_TwoCollectionBatch4096_EndToEndCommitAndRace(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "e2e_accounts", "e2e_transfers")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// Add a scalar index on both collections so Commit runs resolveNativeJSONFinalRowsWithSchemaAndTxn
	// (allocBatchChanged) in addition to prefetchNativeBatchRows (allocBatchRows) and growDependencies.
	accCol, err := mgr.OpenCollection("e2e_accounts")
	if err != nil {
		t.Fatalf("OpenCollection(e2e_accounts): %v", err)
	}
	if _, err := accCol.CreateIndex(IndexDefinition{Name: "idx_bal", Field: "bal", ValueType: IndexValueInt64}); err != nil {
		t.Fatalf("CreateIndex(e2e_accounts): %v", err)
	}
	txfCol, err := mgr.OpenCollection("e2e_transfers")
	if err != nil {
		t.Fatalf("OpenCollection(e2e_transfers): %v", err)
	}
	if _, err := txfCol.CreateIndex(IndexDefinition{Name: "idx_amt", Field: "amt", ValueType: IndexValueInt64}); err != nil {
		t.Fatalf("CreateIndex(e2e_transfers): %v", err)
	}

	const batchN = 4096
	accIDs := w7_1384_makeIDs("acc_", batchN)
	seedDocs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		seedDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"bal":1000}`, i))
	}
	seedTx, err := mgr.nativeJSON.Begin("e2e_accounts")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seedTx.InsertBatch(accIDs, seedDocs); err != nil {
		_ = seedTx.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seedTx.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	// Pre-build both rounds' inputs so GC cannot evict nativeJSONTxnPool between round 1 and round 2.
	type roundInput struct {
		txfIDs   [][]byte
		txfDocs  [][]byte
		updItems []UpdateBatchItem
	}
	rounds := make([]roundInput, 2)
	for r := range rounds {
		round := r + 1
		txfIDs := w7_1384_makeIDs(fmt.Sprintf("r%02d_", round), batchN)
		txfDocs := make([][]byte, batchN)
		updItems := make([]UpdateBatchItem, batchN)
		for i := 0; i < batchN; i++ {
			rowIdx := i
			bal := 1000 + round*10
			txfDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"amt":%d}`, rowIdx, round*10))
			updDoc := []byte(fmt.Sprintf(`{"id":%d,"bal":%d}`, rowIdx, bal))
			updItems[i] = UpdateBatchItem{
				DocumentID: accIDs[i],
				Update: func([]byte) ([]byte, bool, error) {
					return updDoc, true, nil
				},
			}
		}
		rounds[r] = roundInput{txfIDs: txfIDs, txfDocs: txfDocs, updItems: updItems}
	}

	w6c3DrainCOWBudget(t, mgr, budget)

	func() {
		prevGC := debug.SetGCPercent(-1)
		defer debug.SetGCPercent(prevGC)

		var txNext *NativeJSONTxn
		var round1Tx *NativeJSONTxn
		for r, in := range rounds {
			round := r + 1
			var tx *NativeJSONTxn
			var err error
			if txNext != nil {
				tx = txNext
				txNext = nil
			} else {
				tx, err = mgr.nativeJSON.beginPooled("e2e_accounts", "e2e_transfers")
				if err != nil {
					t.Fatalf("round %d beginPooled: %v", round, err)
				}
			}
			if round == 2 && tx == round1Tx {
				// Under -race, Go's sync.Pool.Put drops ~25% of entries and Get() can
				// return a different unwarmed *NativeJSONTxn left in the package-global
				// nativeJSONTxnPool by an earlier test (which also has admitStage0 != nil
				// yet zero-cap batch slices). Pointer identity checks whether sync.Pool
				// actually returned round 1's promoted txn. Under W18-1/W19-1, batch*
				// slices and pooledDeps are detached to the GC-surviving strong pools on
				// releasePooled and popped lazily during round 2.
				if tx.pooledDeps != nil || tx.batchRows != nil || tx.batchChanged != nil || tx.batchMutations != nil || tx.batchEffects != nil {
					_ = tx.releasePooled()
					t.Fatalf("round 2 recycled pool entry retained strong-pooled slices: deps=%v rows=%v changed=%v muts=%v effs=%v",
						tx.pooledDeps != nil, tx.batchRows != nil, tx.batchChanged != nil, tx.batchMutations != nil, tx.batchEffects != nil)
				}
			}
			if _, err := tx.UpdateBatchInto("e2e_accounts", in.updItems); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("round %d UpdateBatchInto: %v", round, err)
			}
			if err := tx.InsertBatchInto("e2e_transfers", in.txfIDs, in.txfDocs); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("round %d InsertBatchInto: %v", round, err)
			}
			if err := tx.Commit(); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("round %d Commit: %v", round, err)
			}
			if round == 2 {
				if cap(tx.pooledDeps) < 2*batchN+2 || cap(tx.batchRows) < batchN || cap(tx.batchChanged) < 2*batchN || cap(tx.batchMutations) < 2*batchN {
					_ = tx.releasePooled()
					t.Fatalf("round 2 Commit did not reuse/promote pool buffers: deps=%d rows=%d changed=%d muts=%d effs=%d",
						cap(tx.pooledDeps), cap(tx.batchRows), cap(tx.batchChanged), cap(tx.batchMutations), cap(tx.batchEffects))
				}
			}
			if round == 1 {
				// Verify promotion happened on Commit/Close and pin the OS thread across
				// Put -> Get so round 2 deterministically receives the warmed pool entry.
				if cap(tx.pooledDeps) < 2*batchN+2 || cap(tx.batchRows) < batchN || cap(tx.batchChanged) < 2*batchN || cap(tx.batchMutations) < 2*batchN {
					_ = tx.releasePooled()
					t.Fatalf("round 1 Commit did not promote pool buffers: deps=%d rows=%d changed=%d muts=%d effs=%d",
						cap(tx.pooledDeps), cap(tx.batchRows), cap(tx.batchChanged), cap(tx.batchMutations), cap(tx.batchEffects))
				}
				round1Tx = tx
				runtime.LockOSThread()
				relErr := tx.releasePooled()
				if relErr == nil {
					txNext, err = mgr.nativeJSON.beginPooled("e2e_accounts", "e2e_transfers")
				}
				runtime.UnlockOSThread()
				if relErr != nil {
					t.Fatalf("round 1 releasePooled: %v", relErr)
				}
				if err != nil {
					t.Fatalf("round 2 beginPooled: %v", err)
				}
			} else {
				if err := tx.releasePooled(); err != nil {
					t.Fatalf("round %d releasePooled: %v", round, err)
				}
			}
		}
	}()

	// Verify committed data in both collections.
	for _, idx := range []int{0, 2048, batchN - 1} {
		gotAcc, err := accCol.Get(accIDs[idx])
		wantAcc := []byte(fmt.Sprintf(`{"id":%d,"bal":1020}`, idx))
		if err != nil || !bytes.Equal(gotAcc, wantAcc) {
			t.Fatalf("e2e_accounts[%d] = (%q, %v), want %q", idx, gotAcc, err, wantAcc)
		}
		txfID := []byte(fmt.Sprintf("r02_%012x", uint64(idx)+1))
		gotTxf, err := txfCol.Get(txfID)
		wantTxf := []byte(fmt.Sprintf(`{"id":%d,"amt":20}`, idx))
		if err != nil || !bytes.Equal(gotTxf, wantTxf) {
			t.Fatalf("e2e_transfers[%d] = (%q, %v), want %q", idx, gotTxf, err, wantTxf)
		}
	}

	// Concurrent -race stress over pooled multi-collection overflow + promotion + releasePooled.
	const workers = 6
	const perWorkerN = 128
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 6; iter++ {
				idA := w7_1384_makeIDs(fmt.Sprintf("a%d%d_", worker, iter), perWorkerN)
				idB := w7_1384_makeIDs(fmt.Sprintf("b%d%d_", worker, iter), perWorkerN)
				docA := make([][]byte, perWorkerN)
				docB := make([][]byte, perWorkerN)
				baseVal := worker*100000 + iter*1000
				for i := 0; i < perWorkerN; i++ {
					docA[i] = []byte(fmt.Sprintf(`{"w":%d,"i":%d,"bal":%d}`, worker, i, baseVal+i))
					docB[i] = []byte(fmt.Sprintf(`{"w":%d,"i":%d,"amt":%d}`, worker, i, baseVal+i))
				}
				for attempt := 0; attempt < 32; attempt++ {
					tx, bErr := mgr.nativeJSON.beginPooled("e2e_accounts", "e2e_transfers")
					if bErr != nil {
						errCh <- bErr
						return
					}
					if iErr := tx.InsertBatchInto("e2e_accounts", idA, docA); iErr != nil {
						_ = tx.releasePooled()
						errCh <- iErr
						return
					}
					if iErr := tx.InsertBatchInto("e2e_transfers", idB, docB); iErr != nil {
						_ = tx.releasePooled()
						errCh <- iErr
						return
					}
					cErr := tx.Commit()
					rErr := tx.releasePooled()
					if rErr != nil {
						errCh <- rErr
						return
					}
					if cErr == nil {
						break
					}
					if errors.Is(cErr, backenddb.ErrConcurrentModification) || errors.Is(cErr, backenddb.ErrTxnTooOld) {
						continue
					}
					errCh <- cErr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
}

func BenchmarkNativeJSONTxn_TwoCollectionBatch4096_Pooled(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "accounts", "transfers")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()

	const batchN = 4096
	accIDs := w7_1384_makeIDs("acc_", batchN)
	txfIDs := w7_1384_makeIDs("txf_", batchN)
	ownedDst := make([][]byte, batchN)

	// 1 warm-up transaction.
	txWarm := w7_1384_runTwoCollectionBatch4096Cycle(b, mgr, accIDs, txfIDs, ownedDst)
	txWarm.releaseStageBuffersBeforeDurableWait()
	if err := txWarm.releasePooled(); err != nil {
		b.Fatalf("warmup releasePooled: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx := w7_1384_runTwoCollectionBatch4096Cycle(b, mgr, accIDs, txfIDs, ownedDst)
		tx.releaseStageBuffersBeforeDurableWait()
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}
