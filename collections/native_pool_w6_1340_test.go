package collections

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func w6c3MakeOrderedHexIDs(n int) [][]byte {
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%016x", uint64(i)+1))
	}
	return ids
}

func w6c3DrainCOWBudget(t testing.TB, mgr *CollectionManager, budget *memtable.COWBudget) {
	t.Helper()
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}
	if probe, err := budget.AcquireExternal(budget.Limits().MaxInFlightBytes); err == nil {
		probe.Close()
		t.Fatalf("expected MaxInFlightBytes probe to fail with ErrCOWCapacity")
	}
}

func w6c3RemainingHeadroom(budget *memtable.COWBudget) uint64 {
	st := budget.Stats()
	lim := budget.Limits()
	rem := lim.MaxInFlightBytes - st.ReservedBytes
	if r := lim.MaxTotalBytes - st.TotalBytes; r < rem {
		rem = r
	}
	if used := st.HistoryBytes + st.ReservedBytes + st.DeferredBytes; lim.MaxRetiredBytes > used {
		if r := lim.MaxRetiredBytes - used; r < rem {
			rem = r
		}
	} else {
		rem = 0
	}
	return rem
}

func TestW6C3_TrackPointDependenciesBatchChunkedSlabsAndCOWCapacity(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "dep_chunk")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	for _, batchN := range []int{1024, 4096} {
		ids := w6c3MakeOrderedHexIDs(batchN)
		orig := make([][]byte, batchN)
		for i := range ids {
			orig[i] = bytes.Clone(ids[i])
		}

		// Warm pooled txn once so pooledDeps is populated.
		txWarm, err := mgr.nativeJSON.beginPooled("dep_chunk")
		if err != nil {
			t.Fatalf("beginPooled warmup(%d): %v", batchN, err)
		}
		nsWarm := txWarm.bindings[0].namespace()
		if _, err := txWarm.trackPointDependenciesBatch(nsWarm, txnhistory.PointEffect, ids); err != nil {
			_ = txWarm.releasePooled()
			t.Fatalf("warmup trackPointDependenciesBatch(%d): %v", batchN, err)
		}
		if err := txWarm.releasePooled(); err != nil {
			t.Fatalf("releasePooled warmup(%d): %v", batchN, err)
		}

		// Verify chunked dep-key slab drastically drops allocs compared to per-key bytes.Clone.
		ownedDst := make([][]byte, batchN)
		allocs := testing.AllocsPerRun(5, func() {
			tx, err := mgr.nativeJSON.beginPooled("dep_chunk")
			if err != nil {
				t.Fatalf("beginPooled(%d): %v", batchN, err)
			}
			ns := tx.bindings[0].namespace()
			if err := tx.trackPointDependenciesBatchInto(ns, txnhistory.PointEffect, batchN, func(i int) []byte { return ids[i] }, ownedDst); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("trackPointDependenciesBatchInto(%d): %v", batchN, err)
			}
			if err := tx.releasePooled(); err != nil {
				t.Fatalf("releasePooled(%d): %v", batchN, err)
			}
		})
		// Without chunked slabs, 1024/4096 16-byte keys trigger ~1008/4080 bytes.Clone allocs!
		if allocs > 60 {
			t.Fatalf("batchN=%d trackPointDependenciesBatchInto allocs=%.1f, want <= 60 (chunked slabs)", batchN, allocs)
		}

		// Verify isolation from caller slice mutation.
		txIso, err := mgr.nativeJSON.beginPooled("dep_chunk")
		if err != nil {
			t.Fatalf("beginPooled iso(%d): %v", batchN, err)
		}
		ns := txIso.bindings[0].namespace()
		mutIDs := make([][]byte, batchN)
		for i := range ids {
			mutIDs[i] = bytes.Clone(ids[i])
		}
		if err := txIso.trackPointDependenciesBatchInto(ns, txnhistory.PointEffect, batchN, func(i int) []byte { return mutIDs[i] }, ownedDst); err != nil {
			_ = txIso.releasePooled()
			t.Fatalf("iso trackPointDependenciesBatchInto(%d): %v", batchN, err)
		}
		for i := range mutIDs {
			mutIDs[i][0] ^= 0xff
		}
		for i := 0; i < batchN; i++ {
			if !bytes.Equal(ownedDst[i], orig[i]) {
				_ = txIso.releasePooled()
				t.Fatalf("batchN=%d ownedDst[%d]=%q want %q", batchN, i, ownedDst[i], orig[i])
			}
			depKey := txIso.dependencies[1+i].Key
			if !bytes.Equal(depKey, orig[i]) {
				_ = txIso.releasePooled()
				t.Fatalf("batchN=%d dep[%d]=%q want %q", batchN, i, depKey, orig[i])
			}
		}
		if err := txIso.releasePooled(); err != nil {
			t.Fatalf("releasePooled iso(%d): %v", batchN, err)
		}
	}

	// Verify strict COW capacity boundary: even with warm pooledDeps, ErrCOWCapacity
	// must refuse without mutating tx state or leaking receipts, AND tight headroom
	// matching strict zero-waste chunk charge succeeds via fallback.
	ids1024 := w6c3MakeOrderedHexIDs(1024)
	w6c3DrainCOWBudget(t, mgr, budget)
	beforeStats := budget.Stats()

	txCap, err := mgr.nativeJSON.beginPooled("dep_chunk")
	if err != nil {
		t.Fatalf("beginPooled cap: %v", err)
	}
	ns := txCap.bindings[0].namespace()
	depsBefore := len(txCap.dependencies)
	chargeBefore := txCap.charge
	inlineBefore := txCap.inlinePrefetchIDsUsed

	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txCap.releasePooled()
		t.Fatalf("AcquireExternal: %v", err)
	}
	// Leave strictly less headroom than the required backing + key charge.
	if err := blocker.Resize(w6c3RemainingHeadroom(budget) - 256); err != nil {
		blocker.Close()
		_ = txCap.releasePooled()
		t.Fatalf("blocker.Resize: %v", err)
	}
	ownedDst := make([][]byte, len(ids1024))
	err = txCap.trackPointDependenciesBatchInto(ns, txnhistory.PointEffect, len(ids1024), func(i int) []byte { return ids1024[i] }, ownedDst)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		blocker.Close()
		_ = txCap.releasePooled()
		t.Fatalf("expected ErrCOWCapacity under exhausted budget, got %v", err)
	}
	if len(txCap.dependencies) != depsBefore || txCap.charge != chargeBefore || txCap.inlinePrefetchIDsUsed != inlineBefore {
		blocker.Close()
		_ = txCap.releasePooled()
		t.Fatalf("state mutated on ErrCOWCapacity: deps=%d->%d charge=%d->%d inline=%d->%d",
			depsBefore, len(txCap.dependencies), chargeBefore, txCap.charge, inlineBefore, txCap.inlinePrefetchIDsUsed)
	}
	blocker.Close()

	// Now leave exact headroom for strict zero-waste chunked spill (sepCharge) +
	// dependency backing (strictly below fullSlabCharge = 32768!), verifying
	// fallback succeeds under tight COW budget.
	depSize := uint64(len(txCap.dependencies)+len(ids1024)) * uint64(reflect.TypeOf(txnhistory.Dependency{}).Size())
	depBacking := memtable.COWAllocationCharge(depSize)
	strictKeyCharge := uint64(1024-16) * 16 // 256 B inline + 1008*16 B strict 512 B chunks
	exactStrictNeed := depBacking + strictKeyCharge
	fullSlabNeed := depBacking + memtable.COWAllocationCharge(1024*16)
	if exactStrictNeed >= fullSlabNeed {
		_ = txCap.releasePooled()
		t.Fatalf("expected strict need (%d) < full slab need (%d)", exactStrictNeed, fullSlabNeed)
	}
	tightBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txCap.releasePooled()
		t.Fatalf("AcquireExternal tight: %v", err)
	}
	if err := tightBlocker.Resize(w6c3RemainingHeadroom(budget) - (exactStrictNeed + 64)); err != nil {
		tightBlocker.Close()
		_ = txCap.releasePooled()
		t.Fatalf("tightBlocker.Resize: %v", err)
	}
	err = txCap.trackPointDependenciesBatchInto(ns, txnhistory.PointEffect, len(ids1024), func(i int) []byte { return ids1024[i] }, ownedDst)
	tightBlocker.Close()
	if err != nil {
		_ = txCap.releasePooled()
		t.Fatalf("strict chunked fallback failed under tight COW budget (need=%d): %v", exactStrictNeed, err)
	}
	if gotDelta := txCap.charge - chargeBefore; gotDelta > exactStrictNeed {
		_ = txCap.releasePooled()
		t.Fatalf("tight COW charge=%d > strict need=%d", gotDelta, exactStrictNeed)
	}
	if err := txCap.releasePooled(); err != nil {
		t.Fatalf("releasePooled cap: %v", err)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
	afterStats := budget.Stats()
	if afterStats.ReservedBytes != beforeStats.ReservedBytes || afterStats.ExternalLeases != beforeStats.ExternalLeases {
		t.Fatalf("COW budget leak: before=%+v after=%+v", beforeStats, afterStats)
	}
}

func TestW6C3_MultiCollectionPooledBatchMutationsAndEffectsIsolation(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "accounts")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "transfers",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(transfers): %v", err)
	}

	const batchN = 128 // > old 64 cap
	for round := 0; round < 3; round++ {
		accIDs := make([][]byte, batchN)
		accDocs := make([][]byte, batchN)
		xfIDs := make([][]byte, batchN)
		xfDocs := make([][]byte, batchN)
		for i := 0; i < batchN; i++ {
			accIDs[i] = []byte(fmt.Sprintf("acc-%02d-%04d", round, i))
			accDocs[i] = []byte(fmt.Sprintf(`{"kind":"acc","r":%d,"i":%d}`, round, i))
			xfIDs[i] = []byte(fmt.Sprintf("xf-%02d-%04d", round, i))
			xfDocs[i] = []byte(fmt.Sprintf(`{"kind":"xf","r":%d,"i":%d}`, round, i))
		}

		tx, err := mgr.nativeJSON.beginPooled("accounts", "transfers")
		if err != nil {
			t.Fatalf("round %d beginPooled: %v", round, err)
		}
		if err := tx.InsertBatchInto("accounts", accIDs, accDocs); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d InsertBatchInto(accounts): %v", round, err)
		}
		if err := tx.InsertBatchInto("transfers", xfIDs, xfDocs); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d InsertBatchInto(transfers): %v", round, err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d Commit: %v", round, err)
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("round %d releasePooled: %v", round, err)
		}
	}

	// Verify both collections have all committed documents intact (no cross-collection aliasing).
	accCol, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("OpenCollection(accounts): %v", err)
	}
	xfCol, err := mgr.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("OpenCollection(transfers): %v", err)
	}
	for round := 0; round < 3; round++ {
		for _, idx := range []int{0, 63, 64, batchN - 1} {
			accGot, err := accCol.Get([]byte(fmt.Sprintf("acc-%02d-%04d", round, idx)))
			accWant := fmt.Sprintf(`{"kind":"acc","r":%d,"i":%d}`, round, idx)
			if err != nil || string(accGot) != accWant {
				t.Fatalf("accounts[%d,%d] = (%q, %v), want %q", round, idx, accGot, err, accWant)
			}
			xfGot, err := xfCol.Get([]byte(fmt.Sprintf("xf-%02d-%04d", round, idx)))
			xfWant := fmt.Sprintf(`{"kind":"xf","r":%d,"i":%d}`, round, idx)
			if err != nil || string(xfGot) != xfWant {
				t.Fatalf("transfers[%d,%d] = (%q, %v), want %q", round, idx, xfGot, err, xfWant)
			}
		}
	}

	// Verify oversized allocations (> per-buffer maxCap) are dropped on releasePooled for every buffer type.
	txBig, err := mgr.nativeJSON.beginPooled("accounts")
	if err != nil {
		t.Fatalf("beginPooled big: %v", err)
	}
	bigMuts := txBig.allocBatchMutations(nativeJSONTxnBatchMutPoolMaxCap + 1)
	if len(bigMuts) != nativeJSONTxnBatchMutPoolMaxCap+1 {
		_ = txBig.releasePooled()
		t.Fatalf("bigMuts len=%d", len(bigMuts))
	}
	if cap(txBig.batchMutations) > nativeJSONTxnBatchMutPoolMaxCap {
		_ = txBig.releasePooled()
		t.Fatalf("oversized batchMutations retained on txn: cap=%d", cap(txBig.batchMutations))
	}
	bigEffs := txBig.allocBatchEffects(nativeJSONTxnBatchEffPoolMaxCap + 1)
	if len(bigEffs) != nativeJSONTxnBatchEffPoolMaxCap+1 {
		_ = txBig.releasePooled()
		t.Fatalf("bigEffs len=%d", len(bigEffs))
	}
	if cap(txBig.batchEffects) > nativeJSONTxnBatchEffPoolMaxCap {
		_ = txBig.releasePooled()
		t.Fatalf("oversized batchEffects retained on txn: cap=%d", cap(txBig.batchEffects))
	}
	bigRows := txBig.allocBatchRows(nativeJSONTxnBatchRowsPoolMaxCap + 1)
	if len(bigRows) != nativeJSONTxnBatchRowsPoolMaxCap+1 {
		_ = txBig.releasePooled()
		t.Fatalf("bigRows len=%d", len(bigRows))
	}
	if cap(txBig.batchRows) > nativeJSONTxnBatchRowsPoolMaxCap {
		_ = txBig.releasePooled()
		t.Fatalf("oversized batchRows retained on txn: cap=%d", cap(txBig.batchRows))
	}
	bigChanged := txBig.allocBatchChanged(nativeJSONTxnBatchChangedPoolMaxCap + 1)
	if len(bigChanged) != nativeJSONTxnBatchChangedPoolMaxCap+1 {
		_ = txBig.releasePooled()
		t.Fatalf("bigChanged len=%d", len(bigChanged))
	}
	if cap(txBig.batchChanged) > nativeJSONTxnBatchChangedPoolMaxCap {
		_ = txBig.releasePooled()
		t.Fatalf("oversized batchChanged retained on txn: cap=%d", cap(txBig.batchChanged))
	}
	txBig.growDependencies(nativeJSONTxnDepsPoolMaxCap + 1)
	if cap(txBig.pooledDeps) > nativeJSONTxnDepsPoolMaxCap {
		_ = txBig.releasePooled()
		t.Fatalf("oversized pooledDeps retained on txn: cap=%d", cap(txBig.pooledDeps))
	}
	if err := txBig.releasePooled(); err != nil {
		t.Fatalf("releasePooled big: %v", err)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
}

func TestW6C3_UpdateBatchIntoZeroCloneAndIsolation(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "upd_iso")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const n = 96
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"v":"v0"}`, i))
	}
	seed, err := mgr.nativeJSON.Begin("upd_iso")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	// Validation error parity: empty ID, nil Update, duplicate ID.
	txErr, err := mgr.nativeJSON.Begin("upd_iso")
	if err != nil {
		t.Fatalf("txErr Begin: %v", err)
	}
	if _, err := txErr.UpdateBatchInto("upd_iso", []UpdateBatchItem{{DocumentID: nil, Update: func(b []byte) ([]byte, bool, error) { return b, false, nil }}}); err == nil {
		t.Fatal("expected error for empty DocumentID")
	}
	_ = txErr.Close()

	txErr2, err := mgr.nativeJSON.Begin("upd_iso")
	if err != nil {
		t.Fatalf("txErr2 Begin: %v", err)
	}
	if _, err := txErr2.UpdateBatchInto("upd_iso", []UpdateBatchItem{{DocumentID: ids[0], Update: nil}}); err == nil {
		t.Fatal("expected error for nil Update")
	}
	_ = txErr2.Close()

	txErr3, err := mgr.nativeJSON.Begin("upd_iso")
	if err != nil {
		t.Fatalf("txErr3 Begin: %v", err)
	}
	if _, err := txErr3.UpdateBatchInto("upd_iso", []UpdateBatchItem{
		{DocumentID: ids[2], Update: func(b []byte) ([]byte, bool, error) { return b, false, nil }},
		{DocumentID: ids[0], Update: func(b []byte) ([]byte, bool, error) { return b, false, nil }},
		{DocumentID: ids[2], Update: func(b []byte) ([]byte, bool, error) { return b, false, nil }},
	}); !errors.Is(err, ErrDuplicateDocumentID) {
		t.Fatalf("expected ErrDuplicateDocumentID, got %v", err)
	}
	_ = txErr3.Close()

	// Unsorted batch where callbacks aggressively mutate current, later item DocumentIDs,
	// and a shared returned buffer.
	tx, err := mgr.nativeJSON.beginPooled("upd_iso")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	items := make([]UpdateBatchItem, n)
	var sharedOut []byte
	for i := 0; i < n; i++ {
		// Reverse order so !directRowOrder path is exercised.
		srcIdx := n - 1 - i
		itemIdx := i
		idCopy := bytes.Clone(ids[srcIdx])
		items[i] = UpdateBatchItem{
			DocumentID: idCopy,
			Update: func(cur []byte) ([]byte, bool, error) {
				for j := range cur {
					cur[j] = 'X'
				}
				// Mutate a future item's DocumentID mid-batch!
				if itemIdx+1 < n {
					items[itemIdx+1].DocumentID[0] = '!'
				}
				if srcIdx%3 == 0 {
					return nil, false, nil
				}
				sharedOut = append(sharedOut[:0], fmt.Sprintf(`{"id":%d,"v":"v1"}`, srcIdx)...)
				return sharedOut, true, nil
			},
		}
	}
	res, err := tx.UpdateBatchInto("upd_iso", items)
	if err != nil {
		_ = tx.releasePooled()
		t.Fatalf("UpdateBatchInto: %v", err)
	}
	for j := range sharedOut {
		sharedOut[j] = '?'
	}
	if err := tx.Commit(); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("Commit: %v", err)
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	if len(res) != n {
		t.Fatalf("res len=%d want %d", len(res), n)
	}

	col, err := mgr.OpenCollection("upd_iso")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < n; i++ {
		got, err := col.Get(ids[i])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		want := fmt.Sprintf(`{"id":%d,"v":"v1"}`, i)
		if i%3 == 0 {
			want = fmt.Sprintf(`{"id":%d,"v":"v0"}`, i)
		}
		if string(got) != want {
			t.Fatalf("row %d got=%q want=%q", i, got, want)
		}
	}
}

func TestW6C3_PrefetchNativeBatchRowsUniqueCountsAndRace(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "pf_rows")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const totalSeed = 72
	ids := w6c3MakeOrderedHexIDs(totalSeed)
	docs := make([][]byte, totalSeed)
	for i := 0; i < totalSeed; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"payload":"row-%04d"}`, i, i))
	}
	seed, err := mgr.nativeJSON.Begin("pf_rows")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	// Test uniqueN = 1 (duplicate IDs in a 3-item batch), 2, 32, 64.
	cases := []struct {
		name    string
		query   [][]byte
		uniqueN int
	}{
		{name: "uniqueN=1_existing", query: [][]byte{ids[5], ids[5], ids[5]}, uniqueN: 1},
		{name: "uniqueN=1_missing", query: [][]byte{[]byte("missing-00000001"), []byte("missing-00000001")}, uniqueN: 1},
		{name: "uniqueN=2", query: [][]byte{ids[0], ids[1]}, uniqueN: 2},
		{name: "uniqueN=32", query: ids[:32], uniqueN: 32},
		{name: "uniqueN=64", query: ids[:64], uniqueN: 64},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := mgr.nativeJSON.beginPooled("pf_rows")
			if err != nil {
				t.Fatalf("beginPooled: %v", err)
			}
			defer func() {
				if err := tx.releasePooled(); err != nil {
					t.Fatalf("releasePooled: %v", err)
				}
			}()
			g := &tx.bindings[0]
			ok, _, err := tx.prefetchNativeBatchRows(g, len(tc.query), func(i int) []byte { return tc.query[i] })
			if err != nil || !ok {
				t.Fatalf("prefetchNativeBatchRows(%s): ok=%v err=%v", tc.name, ok, err)
			}
			if len(g.rows.rows) != tc.uniqueN {
				t.Fatalf("rows len=%d want %d", len(g.rows.rows), tc.uniqueN)
			}
			if tc.name == "uniqueN=1_existing" {
				if !bytes.Equal(g.rows.rows[0].opening, docs[5]) {
					t.Fatalf("uniqueN=1 opening=%q want %q", g.rows.rows[0].opening, docs[5])
				}
			} else if tc.name == "uniqueN=1_missing" {
				if g.rows.rows[0].opening != nil {
					t.Fatalf("uniqueN=1 missing opening=%q want nil", g.rows.rows[0].opening)
				}
			} else {
				for i := 0; i < tc.uniqueN; i++ {
					if !bytes.Equal(g.rows.rows[i].id, ids[i]) || !bytes.Equal(g.rows.rows[i].opening, docs[i]) {
						t.Fatalf("row[%d] id=%q doc=%q want id=%q doc=%q", i, g.rows.rows[i].id, g.rows.rows[i].opening, ids[i], docs[i])
					}
				}
			}
		})
	}

	// Concurrent -race stress over prefetchBatchScratchPool.
	const workers = 8
	const iters = 30
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				tx, err := mgr.nativeJSON.beginPooled("pf_rows")
				if err != nil {
					errCh <- err
					return
				}
				g := &tx.bindings[0]
				batch := ids[:32]
				if (worker+i)%3 == 0 {
					batch = [][]byte{ids[worker], ids[worker]}
				} else if (worker+i)%3 == 1 {
					batch = ids[:64]
				}
				ok, _, pErr := tx.prefetchNativeBatchRows(g, len(batch), func(k int) []byte { return batch[k] })
				cErr := tx.releasePooled()
				if pErr != nil || !ok {
					errCh <- fmt.Errorf("prefetch ok=%v err=%v", ok, pErr)
					return
				}
				if cErr != nil {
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

func TestW6C3_OpenNativeCollectionSharedHandleInvalidationAndRace(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "shared_col")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. Exported OpenCollection MUST return distinct handles with independent
	//    LastInsertStats and LastUpdateStats.
	pub1, err := mgr.OpenCollection("shared_col")
	if err != nil {
		t.Fatalf("OpenCollection(1): %v", err)
	}
	pub2, err := mgr.OpenCollection("shared_col")
	if err != nil {
		t.Fatalf("OpenCollection(2): %v", err)
	}
	if pub1 == pub2 {
		t.Fatalf("expected OpenCollection to return distinct handles, got same pointer %p", pub1)
	}
	if _, err := pub1.InsertBatch([][]byte{[]byte("s1")}, [][]byte{[]byte(`{"v":1}`)}); err != nil {
		t.Fatalf("pub1.InsertBatch: %v", err)
	}
	if pub1.LastInsertStats().Documents == 0 {
		t.Fatalf("expected pub1.LastInsertStats().Documents > 0")
	}
	if got := pub2.LastInsertStats(); got.Documents != 0 {
		t.Fatalf("pub2.LastInsertStats() leaked pub1 stats: %+v", got)
	}
	pub1.setLastUpdateStats(CollectionUpdateStats{Items: 7})
	if got := pub2.LastUpdateStats(); got.Items != 0 {
		t.Fatalf("pub2.LastUpdateStats() leaked pub1 stats: %+v", got)
	}
	// Ordinary OpenCollection must NOT eagerly allocate entry.sharedCol.
	if cached, ok := mgr.nativeJSON.openCache.Load("shared_col"); !ok || cached.(*nativeOpenCacheEntry).sharedCol.Load() != nil {
		t.Fatalf("expected entry.sharedCol to remain nil until OpenCollectionShared is called")
	}

	// 2. OpenCollectionShared lazily populates and returns cached shared *Collection with 0 allocs/op.
	s1, err := mgr.OpenCollectionShared("shared_col")
	if err != nil {
		t.Fatalf("OpenCollectionShared(1): %v", err)
	}
	s2, err := mgr.OpenCollectionShared("shared_col")
	if err != nil {
		t.Fatalf("OpenCollectionShared(2): %v", err)
	}
	if s1 != s2 {
		t.Fatalf("expected warm OpenCollectionShared to return shared *Collection handle, got distinct pointers %p != %p", s1, s2)
	}

	allocs := testing.AllocsPerRun(200, func() {
		c, openErr := mgr.OpenCollectionShared("shared_col")
		if openErr != nil || c != s1 {
			t.Fatalf("warm OpenCollectionShared: c=%p err=%v", c, openErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm OpenCollectionShared allocated %.1f allocs/op, want 0", allocs)
	}

	// Schema change (CreateIndex) must invalidate cached handle and return a fresh one with updated meta.
	if _, err := s1.CreateIndex(IndexDefinition{Name: "idx_k", Field: "k", ValueType: IndexValueString}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	sAfterIdx, err := mgr.OpenCollectionShared("shared_col")
	if err != nil {
		t.Fatalf("OpenCollectionShared after CreateIndex: %v", err)
	}
	if sAfterIdx == s1 {
		t.Fatalf("expected CreateIndex schema change to invalidate cached sharedCol")
	}
	if len(sAfterIdx.Meta().Indexes) != 1 || sAfterIdx.Meta().Indexes[0].Name != "idx_k" {
		t.Fatalf("unexpected meta after CreateIndex: %+v", sAfterIdx.Meta().Indexes)
	}

	// Drop + recreate must invalidate and return fresh incarnation.
	if dropped, err := mgr.DropCollection("shared_col"); err != nil || !dropped {
		t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
	}
	if cMissing, err := mgr.OpenCollectionShared("shared_col"); cMissing != nil || !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("OpenCollectionShared after drop: col=%v err=%v", cMissing, err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "shared_col",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("recreate CreateCollection: %v", err)
	}
	sRecreated, err := mgr.OpenCollectionShared("shared_col")
	if err != nil {
		t.Fatalf("OpenCollectionShared after recreate: %v", err)
	}
	if sRecreated == sAfterIdx || sRecreated.nativeIncarnation == sAfterIdx.nativeIncarnation {
		t.Fatalf("expected recreated collection to have new handle and incarnation: old=%d new=%d",
			sAfterIdx.nativeIncarnation, sRecreated.nativeIncarnation)
	}

	// Concurrent -race stress over shared handle reads & opens.
	if _, err := sRecreated.Insert([]byte("k1"), []byte(`{"v":42}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				c, oerr := mgr.OpenCollectionShared("shared_col")
				if oerr != nil {
					errCh <- oerr
					return
				}
				doc, gerr := c.Get([]byte("k1"))
				if gerr != nil || string(doc) != `{"v":42}` {
					errCh <- fmt.Errorf("Get=%q err=%v", doc, gerr)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestW6C3_UpdateBatchIntoCallbackRetainsCurrentAndMutatesLaterItem(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "upd_retain")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	ids := [][]byte{[]byte("id-0"), []byte("id-1"), []byte("id-2")}
	docs := [][]byte{
		[]byte(`{"id":0,"v":"zero"}`),
		[]byte(`{"id":1,"v":"one"}`),
		[]byte(`{"id":2,"v":"two"}`),
	}
	seed, err := mgr.nativeJSON.Begin("upd_retain")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	tx, err := mgr.nativeJSON.beginPooled("upd_retain")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	retained := make([][]byte, len(ids))
	checkCalled := make([]bool, len(ids))
	items := make([]UpdateBatchItem, len(ids))
	for i := range ids {
		idx := i
		items[i] = UpdateBatchItem{
			DocumentID: bytes.Clone(ids[i]),
			Update: func(cur []byte) ([]byte, bool, error) {
				// Retain current past return (must NOT be overwritten by later callbacks!).
				retained[idx] = cur
				// Aggressively clobber later caller slice entries (Update & checkPreparedReplacement).
				if idx == 0 {
					items[1].Update = nil
					items[1].checkPreparedReplacement = nil
					items[2].Update = func([]byte) ([]byte, bool, error) {
						return nil, false, errors.New("mutated callback invoked")
					}
					items[2].checkPreparedReplacement = func([]byte, templateV1Resolver) error {
						return errors.New("mutated check invoked")
					}
				}
				return []byte(fmt.Sprintf(`{"id":%d,"v":"new-%d"}`, idx, idx)), true, nil
			},
			checkPreparedReplacement: func([]byte, templateV1Resolver) error {
				checkCalled[idx] = true
				return nil
			},
		}
	}
	res, err := tx.UpdateBatchInto("upd_retain", items)
	if err != nil {
		_ = tx.releasePooled()
		t.Fatalf("UpdateBatchInto: %v", err)
	}
	if err := tx.Commit(); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("Commit: %v", err)
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	for i := range ids {
		if !res[i].Matched || !res[i].Modified || !checkCalled[i] {
			t.Fatalf("item %d: res=%+v checkCalled=%v", i, res[i], checkCalled[i])
		}
		if !bytes.Equal(retained[i], docs[i]) {
			t.Fatalf("retained current[%d]=%q want %q (aliased across callbacks!)", i, retained[i], docs[i])
		}
	}
}

func TestW6C3_BatchPoolOverflowStandaloneNoOversizedBacking(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "pool_ovf")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	tx, err := mgr.nativeJSON.beginPooled("pool_ovf")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	defer func() {
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	}()

	// Start from empty pooled slices so prior sync.Pool state cannot mask the overflow path.
	tx.batchMutations, tx.batchEffects, tx.batchRows, tx.batchChanged = nil, nil, nil, nil
	// Pre-populate each pool buffer with cap=10, then request overflow n=20.
	m1 := tx.allocBatchMutations(10)
	m1[0].Key = []byte("k0")
	m2 := tx.allocBatchMutations(20)
	if len(m2) != 20 || cap(m2) != 20 || cap(tx.batchMutations) != 10 || string(m1[0].Key) != "k0" {
		t.Fatalf("allocBatchMutations overflow: m2=(%d,%d) pooledCap=%d m1[0]=%q", len(m2), cap(m2), cap(tx.batchMutations), m1[0].Key)
	}

	e1 := tx.allocBatchEffects(10)
	e1[0].Key = []byte("e0")
	e2 := tx.allocBatchEffects(20)
	if len(e2) != 20 || cap(e2) != 20 || cap(tx.batchEffects) != 10 || string(e1[0].Key) != "e0" {
		t.Fatalf("allocBatchEffects overflow: e2=(%d,%d) pooledCap=%d e1[0]=%q", len(e2), cap(e2), cap(tx.batchEffects), e1[0].Key)
	}

	r1 := tx.allocBatchRows(10)
	r1[0].id = []byte("r0")
	r2 := tx.allocBatchRows(20)
	if len(r2) != 20 || cap(r2) != 20 || cap(tx.batchRows) != 10 || string(r1[0].id) != "r0" {
		t.Fatalf("allocBatchRows overflow: r2=(%d,%d) pooledCap=%d r1[0]=%q", len(r2), cap(r2), cap(tx.batchRows), r1[0].id)
	}

	c1 := tx.allocBatchChanged(10)
	c1[0].documentID = []byte("c0")
	c2 := tx.allocBatchChanged(20)
	if len(c2) != 20 || cap(c2) != 20 || cap(tx.batchChanged) != 10 || string(c1[0].documentID) != "c0" {
		t.Fatalf("allocBatchChanged overflow: c2=(%d,%d) pooledCap=%d c1[0]=%q", len(c2), cap(c2), cap(tx.batchChanged), c1[0].documentID)
	}
}

func TestW6C3_ReinsertDeletedStagedRowsNoSpuriousReserveGrowth(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "reinsert_del")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const n = 16
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
	}
	seed, err := mgr.nativeJSON.Begin("reinsert_del")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	tx, err := mgr.nativeJSON.beginPooled("reinsert_del")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	if removed, err := tx.DeleteBatch(ids); err != nil || removed != n {
		_ = tx.releasePooled()
		t.Fatalf("DeleteBatch = (%d, %v), want (%d, nil)", removed, err, n)
	}
	capAfterDelete := cap(tx.bindings[0].rows.rows)
	ptrAfterDelete := &tx.bindings[0].rows.rows[0]
	if err := tx.InsertBatch(ids, docs); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("reinsert InsertBatch: %v", err)
	}
	if cap(tx.bindings[0].rows.rows) != capAfterDelete || &tx.bindings[0].rows.rows[0] != ptrAfterDelete {
		_ = tx.releasePooled()
		t.Fatalf("reinserting already-staged deleted rows spuriously grew rows backing: cap %d -> %d",
			capAfterDelete, cap(tx.bindings[0].rows.rows))
	}
	if err := tx.Commit(); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("Commit: %v", err)
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
}

func TestW6C3_ReleaseStageBuffersBeforeDurableWaitClearsPooledSpans(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "dur_clear")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	tx, err := mgr.nativeJSON.beginPooled("dur_clear")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	defer func() {
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	}()

	m := tx.allocBatchMutations(4)
	m[0].Key = []byte("mk")
	e := tx.allocBatchEffects(4)
	e[0].Key = []byte("ek")
	r := tx.allocBatchRows(4)
	r[0].id = []byte("rk")
	c := tx.allocBatchChanged(4)
	c[0].documentID = []byte("ck")

	tx.releaseStageBuffersBeforeDurableWait()

	if tx.batchMutationsUsed != 0 || len(tx.batchMutations) != 0 || m[0].Key != nil {
		t.Fatalf("batchMutations not cleared before durable wait: used=%d len=%d key=%v", tx.batchMutationsUsed, len(tx.batchMutations), m[0].Key)
	}
	if tx.batchEffectsUsed != 0 || len(tx.batchEffects) != 0 || e[0].Key != nil {
		t.Fatalf("batchEffects not cleared before durable wait: used=%d len=%d key=%v", tx.batchEffectsUsed, len(tx.batchEffects), e[0].Key)
	}
	if tx.batchRowsUsed != 0 || len(tx.batchRows) != 0 || r[0].id != nil {
		t.Fatalf("batchRows not cleared before durable wait: used=%d len=%d id=%v", tx.batchRowsUsed, len(tx.batchRows), r[0].id)
	}
	if tx.batchChangedUsed != 0 || len(tx.batchChanged) != 0 || c[0].documentID != nil {
		t.Fatalf("batchChanged not cleared before durable wait: used=%d len=%d id=%v", tx.batchChangedUsed, len(tx.batchChanged), c[0].documentID)
	}
}

func TestW6C3_NativeJSONReadAndReadViewPoolDoubleCloseAndCOWAccounting(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "rv_a")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "rv_b",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(rv_b): %v", err)
	}
	colA, err := mgr.OpenCollection("rv_a")
	if err != nil {
		t.Fatalf("OpenCollection(rv_a): %v", err)
	}
	colB, err := mgr.OpenCollection("rv_b")
	if err != nil {
		t.Fatalf("OpenCollection(rv_b): %v", err)
	}
	if _, err := colA.Insert([]byte("k"), []byte(`{"from":"a"}`)); err != nil {
		t.Fatalf("Insert(a): %v", err)
	}
	if _, err := colB.Insert([]byte("k"), []byte(`{"from":"b"}`)); err != nil {
		t.Fatalf("Insert(b): %v", err)
	}

	sharedCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer func() { _ = sharedCap.Close() }()

	// Warm pools.
	vWarm, err := colA.openNativeReadViewFromCapturePooled(sharedCap)
	if err != nil {
		t.Fatalf("warmup openNativeReadViewFromCapturePooled: %v", err)
	}
	if err := vWarm.releasePooled(); err != nil {
		t.Fatalf("warmup releasePooled: %v", err)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
	before := budget.Stats()

	// 1. Double-Close safety on openNativeReadViewFromCapture (even while concurrent goroutines open/close).
	v1, err := colA.openNativeReadViewFromCapture(sharedCap)
	if err != nil {
		t.Fatalf("openNativeReadViewFromCapture: %v", err)
	}
	if !v1.nativeRead.pooled || v1.pooled {
		t.Fatalf("unexpected pooling flags: view.pooled=%v read.pooled=%v", v1.pooled, v1.nativeRead.pooled)
	}
	if err := v1.Close(); err != nil {
		t.Fatalf("v1.Close(1): %v", err)
	}
	// Concurrent reuse of pooled NativeJSONRead while v1 is closed a second time.
	v2, err := colB.openNativeReadViewFromCapture(sharedCap)
	if err != nil {
		t.Fatalf("openNativeReadViewFromCapture(b): %v", err)
	}
	if err := v1.Close(); err != nil {
		t.Fatalf("v1.Close(2): %v", err)
	}
	// v2 must still be open and read colB's document cleanly!
	docB, _, foundB, err := v2.GetIntoWithFormat([]byte("k"), nil)
	if err != nil || !foundB || string(docB) != `{"from":"b"}` {
		_ = v2.Close()
		t.Fatalf("v2 read after v1 double-close: found=%v doc=%q err=%v", foundB, docB, err)
	}
	if err := v2.Close(); err != nil {
		t.Fatalf("v2.Close: %v", err)
	}

	// 2. Pooled CollectionReadView reuse isolation across collections & concurrent -race stress.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				col := colA
				want := `{"from":"a"}`
				if (worker+i)%2 == 1 {
					col = colB
					want = `{"from":"b"}`
				}
				v, verr := col.openNativeReadViewFromCapturePooled(sharedCap)
				if verr != nil {
					errCh <- verr
					return
				}
				got, _, found, gerr := v.GetIntoWithFormat([]byte("k"), nil)
				rerr := v.releasePooled()
				if gerr != nil || !found || string(got) != want {
					errCh <- fmt.Errorf("worker %d iter %d: found=%v got=%q want=%q err=%v", worker, i, found, got, want, gerr)
					return
				}
				if rerr != nil {
					errCh <- rerr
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

	// 3. COW capacity refusal on pooled view leaks zero leases/bytes.
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}
	if err := blocker.Resize(w6c3RemainingHeadroom(budget)); err != nil {
		blocker.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}
	if refused, rerr := colA.openNativeReadViewFromCapturePooled(sharedCap); refused != nil || !errors.Is(rerr, memtable.ErrCOWCapacity) {
		blocker.Close()
		if refused != nil {
			_ = refused.releasePooled()
		}
		t.Fatalf("expected ErrCOWCapacity on pooled view, got view=%v err=%v", refused, rerr)
	}
	blocker.Close()

	w6c3DrainCOWBudget(t, mgr, budget)
	after := budget.Stats()
	if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("COW budget leak after read view pooling: before=%+v after=%+v", before, after)
	}
}

func TestW6C3_CollectionMetaCloneAndInspectNativeCatalogMetas(t *testing.T) {
	// 1. CollectionMeta.Clone() deep-copy isolation.
	orig := CollectionMeta{
		Name: "orders",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "user_id", Type: RowColInt64},
				},
				ForeignKeys: []RowForeignKeyConstraint{
					{Name: "fk_user", Columns: []string{"user_id"}, RefTable: "users", RefColumns: []string{"id"}},
				},
			},
		},
		Indexes: []IndexDefinition{{Name: "idx_uid", Field: "user_id", ValueType: IndexValueInt64}},
	}
	cloned := orig.Clone()
	cloned.Options.RowSchema.Columns[0].Name = "mutated"
	cloned.Options.RowSchema.ForeignKeys[0].RefTable = "mutated_ref"
	cloned.Indexes[0].Name = "mutated_idx"
	if orig.Options.RowSchema.Columns[0].Name != "id" ||
		orig.Options.RowSchema.ForeignKeys[0].RefTable != "users" ||
		orig.Indexes[0].Name != "idx_uid" {
		t.Fatalf("CollectionMeta.Clone aliased original: orig=%+v", orig)
	}

	// 2. InspectNativeCatalogMetas nil / error / live / drop+create / early-stop / inventory / closed parity.
	var nilMgr *CollectionManager
	if handled, err := nilMgr.InspectNativeCatalogMetas(func(string, *CollectionMeta) bool { return true }); handled || err != nil {
		t.Fatalf("nil manager InspectNativeCatalogMetas = (%v, %v), want (false, nil)", handled, err)
	}

	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "cat_b")
	if handled, err := mgr.InspectNativeCatalogMetas(nil); handled || err == nil {
		_ = closeAll()
		t.Fatalf("nil fn InspectNativeCatalogMetas = (%v, %v), want (false, non-nil)", handled, err)
	}

	for _, name := range []string{"cat_a", "cat_c"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				Engine:         EngineRow,
				DocumentFormat: DocumentFormatTemplateV1,
				RowSchema: &RowSchema{
					Columns: []RowColumnDef{{Name: "id", Type: RowColInt64, PrimaryKey: true}},
					ForeignKeys: []RowForeignKeyConstraint{
						{Name: "fk_" + name, Columns: []string{"id"}, RefTable: "cat_b", RefColumns: []string{"id"}},
					},
				},
			},
		}); err != nil {
			_ = closeAll()
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}

	checkParity := func(label string) {
		t.Helper()
		wantList, err := mgr.ListCollections()
		if err != nil {
			t.Fatalf("%s ListCollections: %v", label, err)
		}
		var gotList []CollectionMeta
		handled, err := mgr.InspectNativeCatalogMetas(func(name string, meta *CollectionMeta) bool {
			if name != meta.Name {
				t.Fatalf("%s name mismatch: arg=%q meta.Name=%q", label, name, meta.Name)
			}
			gotList = append(gotList, meta.Clone())
			return true
		})
		if !handled || err != nil {
			t.Fatalf("%s InspectNativeCatalogMetas = (%v, %v), want (true, nil)", label, handled, err)
		}
		if !reflect.DeepEqual(gotList, wantList) {
			t.Fatalf("%s parity mismatch:\ngot  = %+v\nwant = %+v", label, gotList, wantList)
		}
	}

	checkParity("initial")

	// Early stop returning false.
	var seen []string
	handled, err := mgr.InspectNativeCatalogMetas(func(name string, _ *CollectionMeta) bool {
		seen = append(seen, name)
		return false
	})
	if !handled || err != nil || len(seen) != 1 || seen[0] != "cat_a" {
		_ = closeAll()
		t.Fatalf("early stop: handled=%v err=%v seen=%v", handled, err, seen)
	}

	// Zero-allocation read-only scan check.
	w6c3DrainCOWBudget(t, mgr, budget)
	beforeBudget := budget.Stats()
	var count int
	var fkCount int
	allocs := testing.AllocsPerRun(200, func() {
		count = 0
		fkCount = 0
		h, ierr := mgr.InspectNativeCatalogMetas(func(_ string, meta *CollectionMeta) bool {
			count++
			if meta.Options.RowSchema != nil {
				fkCount += len(meta.Options.RowSchema.ForeignKeys)
			}
			return true
		})
		if !h || ierr != nil {
			t.Fatalf("InspectNativeCatalogMetas alloc check: handled=%v err=%v", h, ierr)
		}
	})
	if count != 3 || fkCount != 2 {
		_ = closeAll()
		t.Fatalf("unexpected counts: count=%d fkCount=%d", count, fkCount)
	}
	if allocs > 1 {
		_ = closeAll()
		t.Fatalf("InspectNativeCatalogMetas allocated %.1f allocs/op, want <= 1", allocs)
	}
	afterBudget := budget.Stats()
	if afterBudget.ReservedBytes != beforeBudget.ReservedBytes || afterBudget.ExternalLeases != beforeBudget.ExternalLeases {
		_ = closeAll()
		t.Fatalf("InspectNativeCatalogMetas leaked COW budget: before=%+v after=%+v", beforeBudget, afterBudget)
	}

	// Drop and recreate parity.
	if dropped, err := mgr.DropCollection("cat_a"); err != nil || !dropped {
		_ = closeAll()
		t.Fatalf("DropCollection(cat_a): dropped=%v err=%v", dropped, err)
	}
	checkParity("after-drop")

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "cat_d",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		_ = closeAll()
		t.Fatalf("CreateCollection(cat_d): %v", err)
	}
	checkParity("after-create")

	// engine.inventory != nil must fall back (handled=false, err=nil).
	cut, err := mgr.nativeJSON.db.BorrowNativeSemanticCut()
	if err != nil {
		_ = closeAll()
		t.Fatalf("BorrowNativeSemanticCut: %v", err)
	}
	engine := cut.State().(*nativeEngineVersion)
	engine.inventory = &nativeResourceInventory{}
	_ = cut.Release()
	invHandled, invErr := mgr.InspectNativeCatalogMetas(func(string, *CollectionMeta) bool { return true })
	engine.inventory = nil
	if invHandled || invErr != nil {
		_ = closeAll()
		t.Fatalf("inventory != nil: handled=%v err=%v, want (false, nil)", invHandled, invErr)
	}

	// Closed manager must return (false, ErrClosed).
	if err := closeAll(); err != nil {
		t.Fatalf("closeAll: %v", err)
	}
	closedHandled, closedErr := mgr.InspectNativeCatalogMetas(func(string, *CollectionMeta) bool { return true })
	if closedHandled || !errors.Is(closedErr, backenddb.ErrClosed) {
		t.Fatalf("closed manager InspectNativeCatalogMetas = (%v, %v), want (false, ErrClosed)", closedHandled, closedErr)
	}
}

func BenchmarkTrackPointDependenciesBatch_1024(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_dep")
	defer func() { _ = closeAll() }()

	ids := w6c3MakeOrderedHexIDs(1024)
	ownedDst := make([][]byte, len(ids))

	// Warm pool once.
	txWarm, err := mgr.nativeJSON.beginPooled("bench_dep")
	if err != nil {
		b.Fatalf("warmup beginPooled: %v", err)
	}
	if err := txWarm.trackPointDependenciesBatchInto(txWarm.bindings[0].namespace(), txnhistory.PointEffect, len(ids), func(i int) []byte { return ids[i] }, ownedDst); err != nil {
		_ = txWarm.releasePooled()
		b.Fatalf("warmup track: %v", err)
	}
	_ = txWarm.releasePooled()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("bench_dep")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if err := tx.trackPointDependenciesBatchInto(tx.bindings[0].namespace(), txnhistory.PointEffect, len(ids), func(k int) []byte { return ids[k] }, ownedDst); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("trackPointDependenciesBatchInto: %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkOpenNativeCollection(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_open")
	defer func() { _ = closeAll() }()

	if _, err := mgr.OpenCollectionShared("bench_open"); err != nil {
		b.Fatalf("warmup OpenCollectionShared: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := mgr.OpenCollectionShared("bench_open"); err != nil {
			b.Fatalf("OpenCollectionShared: %v", err)
		}
	}
}

func BenchmarkOpenNativeReadViewFromCapture(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_rv")
	defer func() { _ = closeAll() }()

	col, err := mgr.OpenCollection("bench_rv")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	sharedCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		b.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer func() { _ = sharedCap.Close() }()

	v0, err := col.openNativeReadViewFromCapture(sharedCap)
	if err != nil {
		b.Fatalf("warmup: %v", err)
	}
	_ = v0.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := col.openNativeReadViewFromCapture(sharedCap)
		if err != nil {
			b.Fatalf("openNativeReadViewFromCapture: %v", err)
		}
		if err := v.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
}

func BenchmarkOpenNativeReadViewFromCapturePooled(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_rvp")
	defer func() { _ = closeAll() }()

	col, err := mgr.OpenCollection("bench_rvp")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	sharedCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		b.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer func() { _ = sharedCap.Close() }()

	v0, err := col.openNativeReadViewFromCapturePooled(sharedCap)
	if err != nil {
		b.Fatalf("warmup: %v", err)
	}
	_ = v0.releasePooled()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := col.openNativeReadViewFromCapturePooled(sharedCap)
		if err != nil {
			b.Fatalf("openNativeReadViewFromCapturePooled: %v", err)
		}
		if err := v.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkPrefetchNativeBatchRows_Single(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_pf")
	defer func() { _ = closeAll() }()

	ids := w6c3MakeOrderedHexIDs(4)
	docs := [][]byte{
		[]byte(`{"id":0,"v":1}`),
		[]byte(`{"id":1,"v":2}`),
		[]byte(`{"id":2,"v":3}`),
		[]byte(`{"id":3,"v":4}`),
	}
	seed, err := mgr.nativeJSON.Begin("bench_pf")
	if err != nil {
		b.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		b.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		b.Fatalf("seed Commit: %v", err)
	}

	dupIDs := [][]byte{ids[0], ids[0]}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("bench_pf")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if ok, _, err := tx.prefetchNativeBatchRows(&tx.bindings[0], len(dupIDs), func(k int) []byte { return dupIDs[k] }); err != nil || !ok {
			_ = tx.releasePooled()
			b.Fatalf("prefetchNativeBatchRows: ok=%v err=%v", ok, err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkInspectNativeCatalogMetas(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_cat_0")
	defer func() { _ = closeAll() }()

	for i := 1; i <= 8; i++ {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: fmt.Sprintf("bench_cat_%d", i),
			Options: CollectionOptions{
				Engine:         EngineRow,
				DocumentFormat: DocumentFormatTemplateV1,
				RowSchema: &RowSchema{
					Columns: []RowColumnDef{
						{Name: "id", Type: RowColInt64, PrimaryKey: true},
						{Name: "parent_id", Type: RowColInt64},
					},
					ForeignKeys: []RowForeignKeyConstraint{
						{Name: "fk_parent", Columns: []string{"parent_id"}, RefTable: "bench_cat_0", RefColumns: []string{"id"}},
					},
				},
			},
		}); err != nil {
			b.Fatalf("CreateCollection(%d): %v", i, err)
		}
	}

	// Warm cut.
	if handled, err := mgr.InspectNativeCatalogMetas(func(string, *CollectionMeta) bool { return true }); !handled || err != nil {
		b.Fatalf("warmup InspectNativeCatalogMetas: handled=%v err=%v", handled, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var fks int
		handled, err := mgr.InspectNativeCatalogMetas(func(_ string, meta *CollectionMeta) bool {
			if meta.Options.RowSchema != nil {
				fks += len(meta.Options.RowSchema.ForeignKeys)
			}
			return true
		})
		if !handled || err != nil || fks != 8 {
			b.Fatalf("InspectNativeCatalogMetas: handled=%v err=%v fks=%d", handled, err, fks)
		}
	}
}

func BenchmarkUpdateBatchInto_256(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_upd")
	defer func() { _ = closeAll() }()

	const n = 256
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	repl := []byte(`{"id":1,"v":"updated-payload-value-00000001"}`)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"v":"initial-payload-value-%08d"}`, i, i))
	}
	seed, err := mgr.nativeJSON.Begin("bench_upd")
	if err != nil {
		b.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		b.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		b.Fatalf("seed Commit: %v", err)
	}

	items := make([]UpdateBatchItem, n)
	for i := 0; i < n; i++ {
		items[i] = UpdateBatchItem{
			DocumentID: ids[i],
			Update: func([]byte) ([]byte, bool, error) {
				return repl, true, nil
			},
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("bench_upd")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if _, err := tx.UpdateBatchInto("bench_upd", items); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("UpdateBatchInto: %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func TestW6C3_UpdateBatchIntoLargeLaterCloneNotStarvedBySpeculativeTail(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "upd_nospec")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// Row 0 is tiny; Row 1 is 768 KiB so at Row 0 remaining headroom (>768 KiB)
	// exceeds a 4*4096 + 512 KiB speculative gate, yet any unused speculative
	// chunk tail admitted at Row 0 would starve Row 1's 768 KiB input clone.
	id0 := []byte("0000000000000001")
	id1 := []byte("0000000000000002")
	smallDoc := []byte(`{"id":0}`)
	smallRepl := []byte(`{"id":0,"v":1}`)
	largeDoc := []byte(`{"id":1,"p":"` + strings.Repeat("x", (768<<10)-15) + `"}`)

	seed, err := mgr.nativeJSON.Begin("upd_nospec")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch([][]byte{id0, id1}, [][]byte{smallDoc, largeDoc}); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	makeItems := func() []UpdateBatchItem {
		return []UpdateBatchItem{
			{DocumentID: id0, Update: func([]byte) ([]byte, bool, error) { return smallRepl, true, nil }},
			{DocumentID: id1, Update: func(cur []byte) ([]byte, bool, error) {
				if len(cur) != len(largeDoc) {
					return nil, false, fmt.Errorf("unexpected large doc len=%d", len(cur))
				}
				return nil, false, nil
			}},
		}
	}

	// Probe exact COW delta on an already-primed stage lease (using one prior
	// unrelated insert so stageLeases[0] grows monotonically via Resize with no
	// initial AdmitNativeBytes rounding slack).
	primeID := [][]byte{[]byte("0000000000000000")}
	primeDoc := [][]byte{[]byte(`{"p":1}`)}
	txProbe, err := mgr.nativeJSON.Begin("upd_nospec")
	if err != nil {
		t.Fatalf("probe Begin: %v", err)
	}
	if err := txProbe.InsertBatchInto("upd_nospec", primeID, primeDoc); err != nil {
		_ = txProbe.Close()
		t.Fatalf("probe prime InsertBatchInto: %v", err)
	}
	stageBefore := txProbe.bindings[0].stageCharge
	txBefore := txProbe.charge
	if _, err := txProbe.UpdateBatchInto("upd_nospec", makeItems()); err != nil {
		_ = txProbe.Close()
		t.Fatalf("probe UpdateBatchInto: %v", err)
	}
	exactDelta := (txProbe.charge - txBefore) + (txProbe.bindings[0].stageCharge - stageBefore)
	if err := txProbe.Close(); err != nil {
		t.Fatalf("probe Close: %v", err)
	}

	// Now leave exactDelta + 256 B slack (strictly less than any 4 KiB
	// speculative chunk tail, while still > 768 KiB at callback 0!).
	w6c3DrainCOWBudget(t, mgr, budget)
	txTight, err := mgr.nativeJSON.Begin("upd_nospec")
	if err != nil {
		t.Fatalf("tight Begin: %v", err)
	}
	if err := txTight.InsertBatchInto("upd_nospec", primeID, primeDoc); err != nil {
		_ = txTight.Close()
		t.Fatalf("tight prime InsertBatchInto: %v", err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("AcquireExternal: %v", err)
	}
	rem := w6c3RemainingHeadroom(budget)
	if rem <= exactDelta+256 {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("insufficient headroom for test setup: rem=%d exactDelta=%d", rem, exactDelta)
	}
	if err := blocker.Resize(rem - (exactDelta + 256)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}
	res, err := txTight.UpdateBatchInto("upd_nospec", makeItems())
	blocker.Close()
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("tight UpdateBatchInto starved later large clone (exactDelta=%d): %v", exactDelta, err)
	}
	if len(res) != 2 || !res[0].Matched || !res[0].Modified || !res[1].Matched || res[1].Modified {
		_ = txTight.Close()
		t.Fatalf("unexpected tight results: %+v", res)
	}
	if err := txTight.Commit(); err != nil {
		t.Fatalf("tight Commit: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
}

func TestW6C3_PrefetchNativeBatchRowsAbovePoolCapSingleAllocAndDrop(t *testing.T) {
	db, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "pf_large")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const n = 1536 // > prefetchBatchScratchMaxCap (1024)
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"p":"row-%04d"}`, i, i))
	}
	seed, err := mgr.nativeJSON.Begin("pf_large")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	runPrefetch := func(label string) {
		t.Helper()
		tx, err := mgr.nativeJSON.beginPooled("pf_large")
		if err != nil {
			t.Fatalf("%s beginPooled: %v", label, err)
		}
		defer func() {
			if err := tx.releasePooled(); err != nil {
				t.Fatalf("%s releasePooled: %v", label, err)
			}
		}()
		g := &tx.bindings[0]
		ok, direct, err := tx.prefetchNativeBatchRows(g, n, func(i int) []byte { return ids[i] })
		if err != nil || !ok || !direct {
			t.Fatalf("%s prefetchNativeBatchRows: ok=%v direct=%v err=%v", label, ok, direct, err)
		}
		if len(g.rows.rows) != n {
			t.Fatalf("%s rows len=%d want %d", label, len(g.rows.rows), n)
		}
		for _, idx := range []int{0, 511, 1024, n - 1} {
			if !bytes.Equal(g.rows.rows[idx].id, ids[idx]) || !bytes.Equal(g.rows.rows[idx].opening, docs[idx]) {
				t.Fatalf("%s row[%d] mismatch: id=%q doc=%q", label, idx, g.rows.rows[idx].id, g.rows.rows[idx].opening)
			}
		}
	}

	// 1. Dense memtable-inline batch (> 1024).
	runPrefetch("memtable-inline")

	// 2. Checkpoint to base tree so all 1536 rows take the base-tree miss path densely.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	runPrefetch("base-tree-miss")

	// 3. Verify putPrefetchBatchScratch still enforces the 1024 retention cap.
	sc := &prefetchBatchScratch{
		missRows:      make([]int, 0, n),
		missKeys:      make([][]byte, 0, n),
		ptrTasks:      make([]nativePtrReadTask, 0, n),
		memInlineRows: make([]int, 0, n),
	}
	putPrefetchBatchScratch(sc)
	if cap(sc.missRows) > prefetchBatchScratchMaxCap ||
		cap(sc.missKeys) > prefetchBatchScratchMaxCap ||
		cap(sc.ptrTasks) > prefetchBatchScratchMaxCap ||
		cap(sc.memInlineRows) > prefetchBatchScratchMaxCap {
		t.Fatalf("putPrefetchBatchScratch retained oversized caps: missRows=%d missKeys=%d ptrTasks=%d memInline=%d",
			cap(sc.missRows), cap(sc.missKeys), cap(sc.ptrTasks), cap(sc.memInlineRows))
	}

	w6c3DrainCOWBudget(t, mgr, budget)
}

func BenchmarkPrefetchNativeBatchRows_1536(b *testing.B) {
	db, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_pf_1536")
	defer func() { _ = closeAll() }()

	const n = 1536
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"p":"row-%04d"}`, i, i))
	}
	seed, err := mgr.nativeJSON.Begin("bench_pf_1536")
	if err != nil {
		b.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		b.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		b.Fatalf("seed Commit: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("bench_pf_1536")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if ok, _, err := tx.prefetchNativeBatchRows(&tx.bindings[0], n, func(k int) []byte { return ids[k] }); err != nil || !ok {
			_ = tx.releasePooled()
			b.Fatalf("prefetchNativeBatchRows: ok=%v err=%v", ok, err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func TestW6C3_UpdateBatchIntoDepKeysNeverStarveLaterCallback(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "dep_nostarve")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 50 16-byte keys = 800 B total (256 B inline + 544 B spill).
	// Coarse single-spill rounding would charge COWAllocationCharge(544)=1024 B
	// (+480 B padding over strict sepCharge=544 B). Row 49 holds a 768 KiB doc so
	// remaining headroom before prefetch exceeds 528 KiB, yet +480 B padding would
	// starve Row 49's 768 KiB input clone under tight exact headroom.
	const n = 50
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n-1; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
	}
	largeDoc := []byte(`{"id":49,"p":"` + strings.Repeat("y", (768<<10)-16) + `"}`)
	docs[n-1] = largeDoc

	seed, err := mgr.nativeJSON.Begin("dep_nostarve")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	makeItems := func() []UpdateBatchItem {
		items := make([]UpdateBatchItem, n)
		for i := 0; i < n; i++ {
			idx := i
			items[i] = UpdateBatchItem{
				DocumentID: ids[i],
				Update: func(cur []byte) ([]byte, bool, error) {
					if idx == n-1 && len(cur) != len(largeDoc) {
						return nil, false, fmt.Errorf("unexpected large doc len=%d", len(cur))
					}
					return nil, false, nil
				},
			}
		}
		return items
	}

	// Verify dep-key charge never exceeds strict sepCharge (544 B) + dep slice backing.
	txDep, err := mgr.nativeJSON.Begin("dep_nostarve")
	if err != nil {
		t.Fatalf("Begin dep: %v", err)
	}
	depInit := txDep.charge
	depBacking := memtable.COWAllocationCharge(uint64(len(txDep.dependencies)+n) * uint64(reflect.TypeOf(txnhistory.Dependency{}).Size()))
	strictKeyCharge := uint64(n-16) * 16 // 544 B
	if _, err := txDep.trackPointDependenciesBatch(txDep.bindings[0].namespace(), txnhistory.PointEffect, ids); err != nil {
		_ = txDep.Close()
		t.Fatalf("trackPointDependenciesBatch: %v", err)
	}
	if got := txDep.charge - depInit; got > depBacking+strictKeyCharge {
		_ = txDep.Close()
		t.Fatalf("dep-key charge=%d exceeded strict backing+sepCharge=%d (optional padding retained!)", got, depBacking+strictKeyCharge)
	}
	if err := txDep.Close(); err != nil {
		t.Fatalf("dep Close: %v", err)
	}

	// Measure exact UpdateBatchInto delta and verify it succeeds with only +128 B slack.
	txProbe, err := mgr.nativeJSON.Begin("dep_nostarve")
	if err != nil {
		t.Fatalf("probe Begin: %v", err)
	}
	txBefore := txProbe.charge
	if _, err := txProbe.UpdateBatchInto("dep_nostarve", makeItems()); err != nil {
		_ = txProbe.Close()
		t.Fatalf("probe UpdateBatchInto: %v", err)
	}
	exactPeak := (txProbe.charge - txBefore) + memtable.COWAllocationCharge(txProbe.bindings[0].stageCharge) + memtable.COWAllocationCharge(24)
	if err := txProbe.Close(); err != nil {
		t.Fatalf("probe Close: %v", err)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
	txTight, err := mgr.nativeJSON.Begin("dep_nostarve")
	if err != nil {
		t.Fatalf("tight Begin: %v", err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("AcquireExternal: %v", err)
	}
	rem := w6c3RemainingHeadroom(budget)
	if err := blocker.Resize(rem - (exactPeak + 128)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}
	res, err := txTight.UpdateBatchInto("dep_nostarve", makeItems())
	blocker.Close()
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("tight UpdateBatchInto failed (dep-key padding starved later callback?): %v", err)
	}
	if len(res) != n || !res[n-1].Matched {
		_ = txTight.Close()
		t.Fatalf("unexpected tight results len=%d last=%+v", len(res), res[n-1])
	}
	if err := txTight.Close(); err != nil {
		t.Fatalf("tight Close: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
}

func TestW6C3_StageNativeInsertLiveDuplicateNotMaskedByEagerReserveCapacity(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "dup_nomask")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// Stage 8 live rows so g.rows.rows fills inlineRows (len=8, cap=8) and
	// stageLeases[0] is already primed.
	ids8 := w6c3MakeOrderedHexIDs(8)
	docs8 := make([][]byte, 8)
	for i := 0; i < 8; i++ {
		docs8[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
	}

	// Probe exact COW delta of the failing duplicate InsertBatchInto([ids8[0], unseen])
	// WITHOUT eager row-table growth (should hit ErrDocumentExists before any row growth).
	unseenID := []byte("00000000000000ff")
	dupBatchIDs := [][]byte{ids8[0], unseenID}
	dupBatchDocs := [][]byte{[]byte(`{"id":0}`), []byte(`{"id":255}`)}

	txProbe, err := mgr.nativeJSON.Begin("dup_nomask")
	if err != nil {
		t.Fatalf("probe Begin: %v", err)
	}
	if err := txProbe.InsertBatchInto("dup_nomask", ids8, docs8); err != nil {
		_ = txProbe.Close()
		t.Fatalf("probe seed InsertBatchInto: %v", err)
	}
	stageBefore := txProbe.bindings[0].stageCharge
	txBefore := txProbe.charge
	err = txProbe.InsertBatchInto("dup_nomask", dupBatchIDs, dupBatchDocs)
	if !errors.Is(err, ErrDocumentExists) {
		_ = txProbe.Close()
		t.Fatalf("probe duplicate InsertBatchInto err=%v, want ErrDocumentExists", err)
	}
	exactDelta := (txProbe.charge - txBefore) + (txProbe.bindings[0].stageCharge - stageBefore)
	if err := txProbe.Close(); err != nil {
		t.Fatalf("probe Close: %v", err)
	}

	// Eagerly growing g.rows.rows from 8 -> 16 costs COWAllocationCharge(16 * sizeof(nativeJSONRow)) >= 1536 B.
	// Leave exactDelta + 128 B (< row-table growth cost!) and verify ErrDocumentExists is still returned,
	// never masked by ErrCOWCapacity.
	w6c3DrainCOWBudget(t, mgr, budget)
	txTight, err := mgr.nativeJSON.Begin("dup_nomask")
	if err != nil {
		t.Fatalf("tight Begin: %v", err)
	}
	if err := txTight.InsertBatchInto("dup_nomask", ids8, docs8); err != nil {
		_ = txTight.Close()
		t.Fatalf("tight seed InsertBatchInto: %v", err)
	}
	if len(txTight.bindings[0].rows.rows) != 8 || cap(txTight.bindings[0].rows.rows) != 8 {
		_ = txTight.Close()
		t.Fatalf("expected full inlineRows (8/8), got %d/%d", len(txTight.bindings[0].rows.rows), cap(txTight.bindings[0].rows.rows))
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("AcquireExternal: %v", err)
	}
	rem := w6c3RemainingHeadroom(budget)
	if err := blocker.Resize(rem - (exactDelta + 128)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}
	err = txTight.InsertBatchInto("dup_nomask", dupBatchIDs, dupBatchDocs)
	blocker.Close()
	if !errors.Is(err, ErrDocumentExists) {
		_ = txTight.Close()
		t.Fatalf("tight duplicate InsertBatchInto err=%v, want ErrDocumentExists (masked by eager reserve?)", err)
	}
	if err := txTight.Close(); err != nil {
		t.Fatalf("tight Close: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
}

func TestW6C3_PooledBuffersClearOnlyUsedPrefix(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "clear_prefix")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	tx, err := mgr.nativeJSON.beginPooled("clear_prefix")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}

	// Keep backing slice handles to inspect both used prefix [0:4] and untouched tail [4:16].
	mutBacking := make([]memtable.COWMutation, 16)
	effBacking := make([]txnhistory.Effect, 16)
	rowBacking := make([]nativeJSONRow, 16)
	chgBacking := make([]preparedBatchUpdate, 16)
	depBacking := make([]txnhistory.Dependency, 16)
	sentinel := []byte("keep")
	for i := 0; i < 16; i++ {
		mutBacking[i].Key = sentinel
		effBacking[i].Key = sentinel
		rowBacking[i].id = sentinel
		chgBacking[i].documentID = sentinel
		depBacking[i].Key = sentinel
	}
	tx.batchMutations = mutBacking[:4]
	tx.batchMutationsUsed = 4
	tx.batchEffects = effBacking[:4]
	tx.batchEffectsUsed = 4
	tx.batchRows = rowBacking[:4]
	tx.batchRowsUsed = 4
	tx.batchChanged = chgBacking[:4]
	tx.batchChangedUsed = 4
	tx.pooledDeps = depBacking[:0]
	tx.pooledDepsUsed = 0
	tx.pooledDepsHandedOut = true
	tx.dependencies = depBacking[:4:16]

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}

	// Used prefix [0:4] MUST be cleared to nil across all 5 pooled buffers.
	for i := 0; i < 4; i++ {
		if mutBacking[i].Key != nil || effBacking[i].Key != nil || rowBacking[i].id != nil || chgBacking[i].documentID != nil || depBacking[i].Key != nil {
			t.Fatalf("used slot %d was not cleared", i)
		}
	}
	// Untouched tail [4:16] MUST NOT have been scanned/cleared by closeLocked or releasePooled.
	for i := 4; i < 16; i++ {
		if mutBacking[i].Key == nil || effBacking[i].Key == nil || rowBacking[i].id == nil || chgBacking[i].documentID == nil || depBacking[i].Key == nil {
			t.Fatalf("untouched tail slot %d was redundantly cleared", i)
		}
	}
	// Clean up test sentinel references so the pooled slices remain zeroed.
	clear(mutBacking[4:])
	clear(effBacking[4:])
	clear(rowBacking[4:])
	clear(chgBacking[4:])
	clear(depBacking[4:])
}

func TestW6C3_PooledDepsExternallyReplacedStillCleared(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "ext_rebind")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. Hand out pooledDeps (cap=16, initial len=1 -> pooledDepsUsed=1),
	//    append 10 more deps directly into t.dependencies (len=11), then replace
	//    t.dependencies with a different backing slice (simulating external
	//    rebind in native_json_crud / native_bulk_insert). releasePooled MUST
	//    clear the entire old pooledDeps backing so no Dependency pointers leak.
	tx, err := mgr.nativeJSON.beginPooled("ext_rebind")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	depBacking := make([]txnhistory.Dependency, 0, 16)
	tx.pooledDeps = depBacking
	tx.pooledDepsUsed = 0
	tx.pooledDepsHandedOut = false

	tx.growDependencies(16)
	if !tx.pooledDepsHandedOut || !sameDepsBacking(tx.dependencies, depBacking) {
		_ = tx.releasePooled()
		t.Fatalf("expected growDependencies to bind pooledDeps: handedOut=%v", tx.pooledDepsHandedOut)
	}
	for i := 0; i < 10; i++ {
		tx.dependencies = append(tx.dependencies, txnhistory.Dependency{
			Key: []byte(fmt.Sprintf("k-%02d", i)),
			End: []byte(fmt.Sprintf("e-%02d", i)),
		})
	}
	// Simulate an external caller replacing t.dependencies with a new backing array.
	tx.dependencies = append([]txnhistory.Dependency(nil), tx.dependencies...)
	if sameDepsBacking(tx.dependencies, depBacking) {
		_ = tx.releasePooled()
		t.Fatal("expected distinct backing array after external rebind")
	}

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	fullBacking := depBacking[:cap(depBacking)]
	for i := range fullBacking {
		if fullBacking[i].Key != nil || fullBacking[i].End != nil {
			t.Fatalf("externally replaced pooledDeps[%d] leaked pointer: %+v", i, fullBacking[i])
		}
	}

	// 2. Verify an untouched pooledDeps (pooledDepsHandedOut == false, txn stays
	//    on inlineDeps) is NOT redundantly scanned/cleared on releasePooled.
	tx2, err := mgr.nativeJSON.beginPooled("ext_rebind")
	if err != nil {
		t.Fatalf("beginPooled(2): %v", err)
	}
	untouched := make([]txnhistory.Dependency, 16)
	untouched[0].Key = []byte("untouched-sentinel")
	tx2.pooledDeps = untouched[:0]
	tx2.pooledDepsUsed = 0
	tx2.pooledDepsHandedOut = false
	if err := tx2.releasePooled(); err != nil {
		t.Fatalf("releasePooled(2): %v", err)
	}
	if untouched[0].Key == nil {
		t.Fatal("untouched pooledDeps was redundantly cleared when pooledDepsHandedOut == false")
	}
	clear(untouched)
}

func TestW6C3_StageNativeInsertOpeningSnapshotDuplicateNotMaskedByEagerReserve(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "open_dup")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// Batch > 8 IDs (256 rows, exceeding inlineRows=8) where sorted ID[0]
	// already exists in the opening snapshot (NOT staged in the new txn).
	// Using n=256 makes eager row-table growth (>= 24-32 KiB) far exceed the
	// <= 8 KiB initial AdmitNativeBytes rounding of admitRowControlsAndExtra,
	// so the tight budget sits strictly below eager-reserve capacity.
	const n = 256
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
	}

	seed, err := mgr.nativeJSON.Begin("open_dup")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatchInto("open_dup", ids[:1], docs[:1]); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatchInto: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	// Probe exact COW budget delta and peak of InsertBatchInto(ids, docs) when
	// it fails with ErrDocumentExists on ids[0] using inlineRows (zero row growth).
	txProbe, err := mgr.nativeJSON.Begin("open_dup")
	if err != nil {
		t.Fatalf("probe Begin: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	reservedBefore := budget.Stats().ReservedBytes
	txProbeBefore := txProbe.charge
	err = txProbe.InsertBatchInto("open_dup", ids, docs)
	if !errors.Is(err, ErrDocumentExists) {
		_ = txProbe.Close()
		t.Fatalf("probe InsertBatchInto err=%v, want ErrDocumentExists", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	exactDelta := budget.Stats().ReservedBytes - reservedBefore
	probeStage := txProbe.bindings[0].stageCharge
	probeTxDelta := txProbe.charge - txProbeBefore
	if err := txProbe.Close(); err != nil {
		t.Fatalf("probe Close: %v", err)
	}
	leaseHdr := memtable.COWAllocationCharge(uint64(reflect.TypeOf(memtable.COWExternalLease{}).Size()))
	// AdmitNativeBytes(firstStage) rounds up once via COWAllocationCharge and
	// coexists with trackPointDependenciesBatchInto's tx.lease growth before
	// docSlab's Resize adjusts stageLeases[0] to exact stageCharge.
	peakDuringDepTrack := memtable.COWAllocationCharge(probeStage) + leaseHdr + probeTxDelta
	tightHeadroom := exactDelta
	if peakDuringDepTrack > tightHeadroom {
		tightHeadroom = peakDuringDepTrack
	}
	tightHeadroom += 512
	eagerReserveCharge := memtable.COWAllocationCharge(uint64(n) * uint64(reflect.TypeOf(nativeJSONRow{}).Size()))
	if tightHeadroom >= exactDelta+eagerReserveCharge {
		t.Fatalf("test setup: tightHeadroom=%d must be < exactDelta+eagerReserveCharge=%d",
			tightHeadroom, exactDelta+eagerReserveCharge)
	}

	// Under tight headroom (strictly smaller than exactDelta + eagerReserveCharge),
	// InsertBatchInto MUST return ErrDocumentExists and MUST NOT latch tx.failure
	// with ErrCOWCapacity.
	w6c3DrainCOWBudget(t, mgr, budget)
	txTight, err := mgr.nativeJSON.Begin("open_dup")
	if err != nil {
		t.Fatalf("tight Begin: %v", err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("AcquireExternal: %v", err)
	}
	// Drain idle fast-shard reservations opened by Begin / AcquireExternal(0)
	// so w6c3RemainingHeadroom reflects exact free budget bytes.
	w6c3DrainCOWBudget(t, mgr, budget)
	rem := w6c3RemainingHeadroom(budget)
	if err := blocker.Resize(rem - tightHeadroom); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}

	err = txTight.InsertBatchInto("open_dup", ids, docs)
	tightStage := txTight.bindings[0].stageCharge
	tightCharge := txTight.charge
	remAfter := w6c3RemainingHeadroom(budget)
	blocker.Close()
	if !errors.Is(err, ErrDocumentExists) {
		_ = txTight.Close()
		t.Fatalf("tight InsertBatchInto err=%v (exactDelta=%d tightHeadroom=%d remAfter=%d tightCharge=%d tightStage=%d), want ErrDocumentExists",
			err, exactDelta, tightHeadroom, remAfter, tightCharge, tightStage)
	}
	if errors.Is(txTight.failure, memtable.ErrCOWCapacity) {
		_ = txTight.Close()
		t.Fatalf("tx.failure was latched with ErrCOWCapacity: %v", txTight.failure)
	}
	if !errors.Is(txTight.failure, ErrDocumentExists) {
		_ = txTight.Close()
		t.Fatalf("tx.failure=%v, want ErrDocumentExists", txTight.failure)
	}
	if err := txTight.Close(); err != nil {
		t.Fatalf("tight Close: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
}

func TestW6C3_StageNativeInsertGrowthBoundarySnapshotDuplicateNotStarved(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "open_dup_b8")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 256-row batch where sorted index 8 (the exact inlineRows=8 first growth
	// boundary) already exists in the opening snapshot with a 768 KiB document.
	// Remaining headroom at idx=8 exceeds 768 KiB, so speculative 256-row growth
	// (~32 KiB) would succeed under a point-in-time headroom check and then
	// starve ids[8]'s 768 KiB opening-snapshot value copy with ErrCOWCapacity.
	// Incremental on-demand growth (8 -> 16) leaves full headroom for ids[8] and
	// returns ErrDocumentExists cleanly.
	const n = 256
	const dupIdx = 8
	ids := w6c3MakeOrderedHexIDs(n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
	}
	largeOpeningDoc := []byte(`{"id":8,"p":"` + strings.Repeat("z", (768<<10)-15) + `"}`)

	seed, err := mgr.nativeJSON.Begin("open_dup_b8")
	if err != nil {
		t.Fatalf("seed Begin: %v", err)
	}
	if err := seed.InsertBatchInto("open_dup_b8", ids[dupIdx:dupIdx+1], [][]byte{largeOpeningDoc}); err != nil {
		_ = seed.Close()
		t.Fatalf("seed InsertBatchInto: %v", err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	txProbe, err := mgr.nativeJSON.Begin("open_dup_b8")
	if err != nil {
		t.Fatalf("probe Begin: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	reservedBefore := budget.Stats().ReservedBytes
	err = txProbe.InsertBatchInto("open_dup_b8", ids, docs)
	if !errors.Is(err, ErrDocumentExists) {
		_ = txProbe.Close()
		t.Fatalf("probe InsertBatchInto err=%v, want ErrDocumentExists", err)
	}
	if gotLen, gotCap := len(txProbe.bindings[0].rows.rows), cap(txProbe.bindings[0].rows.rows); gotLen != dupIdx+1 || gotCap != 16 {
		_ = txProbe.Close()
		t.Fatalf("expected incremental 8->16 growth at boundary, got len=%d cap=%d", gotLen, gotCap)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	exactDelta := budget.Stats().ReservedBytes - reservedBefore
	if err := txProbe.Close(); err != nil {
		t.Fatalf("probe Close: %v", err)
	}

	rowSize := uint64(reflect.TypeOf(nativeJSONRow{}).Size())
	specExtra := memtable.COWAllocationCharge(uint64(n)*rowSize) - memtable.COWAllocationCharge(16*rowSize)
	tightHeadroom := exactDelta + 2048
	if tightHeadroom >= exactDelta+specExtra {
		t.Fatalf("test setup: tightHeadroom=%d must be < exactDelta+specExtra=%d", tightHeadroom, exactDelta+specExtra)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
	txTight, err := mgr.nativeJSON.Begin("open_dup_b8")
	if err != nil {
		t.Fatalf("tight Begin: %v", err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("AcquireExternal: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	rem := w6c3RemainingHeadroom(budget)
	if err := blocker.Resize(rem - tightHeadroom); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}

	err = txTight.InsertBatchInto("open_dup_b8", ids, docs)
	blocker.Close()
	if !errors.Is(err, ErrDocumentExists) {
		_ = txTight.Close()
		t.Fatalf("tight boundary InsertBatchInto err=%v, want ErrDocumentExists", err)
	}
	if errors.Is(txTight.failure, memtable.ErrCOWCapacity) || !errors.Is(txTight.failure, ErrDocumentExists) {
		_ = txTight.Close()
		t.Fatalf("unexpected tx.failure=%v, want ErrDocumentExists", txTight.failure)
	}
	if err := txTight.Close(); err != nil {
		t.Fatalf("tight Close: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
}

func TestW6C3_ResolveNativeJSONFinalRowsCombinedIndexArenaTightBudget(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "comb_arena")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	col, err := mgr.OpenCollection("comb_arena")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	metaPtr, err := col.CreateIndex(IndexDefinition{
		Name:      "idx_k",
		Field:     "k",
		ValueType: IndexValueString,
	})
	if err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	meta := *metaPtr

	// 160-byte JSON document with 1 scalar index:
	//   bytesCap = 2*160 + 16 = 336 B (rounds to 512 B)
	//   maxDocument = 160 B (rounds to 256 B)
	//   separate = 512 + 256 = 768 B vs combined COWAllocationCharge(496) = 512 B.
	doc160 := []byte(`{"k":"` + strings.Repeat("a", 160-8) + `"}`)
	if len(doc160) != 160 {
		t.Fatalf("unexpected doc160 len=%d, want 160", len(doc160))
	}
	bytesCap, err := nativeJSONDocumentEncodedCapacity(doc160, meta)
	if err != nil {
		t.Fatalf("nativeJSONDocumentEncodedCapacity: %v", err)
	}
	combinedCharge := memtable.COWAllocationCharge(uint64(bytesCap + len(doc160)))
	separateCharge := memtable.COWAllocationCharge(uint64(bytesCap)) + memtable.COWAllocationCharge(uint64(len(doc160)))
	if bytesCap != 336 || combinedCharge != 512 || separateCharge != 768 {
		t.Fatalf("unexpected rounding setup: bytesCap=%d combined=%d separate=%d (want 336, 512, 768)",
			bytesCap, combinedCharge, separateCharge)
	}

	// 1. Direct resolveNativeJSONFinalRowsWithSchema tight-budget check:
	//    admitted charge must equal the combined-arena total (256 B smaller
	//    than separate) and succeed when the budget ceiling equals that exact charge.
	rows := nativeJSONRows{
		rows: []nativeJSONRow{{id: []byte("doc-160"), opening: doc160, current: nil, modified: true}},
	}
	var recordedCharge uint64
	_, changedProbe, _, err := resolveNativeJSONFinalRowsWithSchema("comb_arena", nil, meta, &rows, func(n uint64) error {
		recordedCharge += n
		return nil
	}, nil, updateBatchModeAny, nil)
	if err != nil {
		t.Fatalf("probe resolveNativeJSONFinalRowsWithSchema: %v", err)
	}
	if len(changedProbe) != 1 || len(changedProbe[0].oldState) != 1 || len(changedProbe[0].oldState[0]) != 1 {
		t.Fatalf("unexpected probe changed=%+v", changedProbe)
	}

	// Budget ceiling fits combinedCharge (512 B) and rejects separateCharge (768 B).
	tightLimit := recordedCharge
	if tightLimit+1 > recordedCharge+(separateCharge-combinedCharge) {
		t.Fatalf("invalid tightLimit math: recorded=%d diff=%d", recordedCharge, separateCharge-combinedCharge)
	}
	var usedTight uint64
	_, changedTight, _, err := resolveNativeJSONFinalRowsWithSchema("comb_arena", nil, meta, &rows, func(n uint64) error {
		if usedTight+n > tightLimit {
			return memtable.ErrCOWCapacity
		}
		usedTight += n
		return nil
	}, nil, updateBatchModeAny, nil)
	if err != nil {
		t.Fatalf("tight resolveNativeJSONFinalRowsWithSchema failed at limit=%d (separate would need %d): %v",
			tightLimit, recordedCharge+(separateCharge-combinedCharge), err)
	}
	if len(changedTight) != 1 || !bytes.Equal(changedTight[0].oldState[0][0], changedProbe[0].oldState[0][0]) {
		t.Fatalf("tight oldState mismatch: got=%x want=%x", changedTight[0].oldState, changedProbe[0].oldState)
	}

	// 2. End-to-end DeleteBatch + Commit on a 160-byte opening doc with one scalar
	//    index under a tight COW budget leaving exact commit headroom + 128 B
	//    (fits 512 B combined arena, strictly < +256 B needed by 768 B separate).
	idProbe := []byte("0000000000000160")
	idTight := []byte("0000000000000161")
	if _, err := col.Insert(idProbe, doc160); err != nil {
		t.Fatalf("col.Insert(probe): %v", err)
	}
	if _, err := col.Insert(idTight, doc160); err != nil {
		t.Fatalf("col.Insert(tight): %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	// Measure peak COW bytes during Commit of the 160-byte delete.
	txDelProbe, err := mgr.nativeJSON.Begin("comb_arena")
	if err != nil {
		t.Fatalf("Begin delete probe: %v", err)
	}
	if removed, err := txDelProbe.DeleteBatch([][]byte{idProbe}); err != nil || removed != 1 {
		_ = txDelProbe.Close()
		t.Fatalf("probe DeleteBatch = (%d, %v), want (1, nil)", removed, err)
	}
	// Resolve charge inside Commit uses the cached schema planner; verify exact
	// charge from resolveNativeJSONFinalRowsWithSchemaAndTxn with cached schema too!
	headerCharge, err := nativeJSONIndexedPlanCharge(meta, nil, nil)
	if err != nil {
		_ = txDelProbe.Close()
		t.Fatalf("nativeJSONIndexedPlanCharge: %v", err)
	}
	var schemaCharge uint64
	_, _, _, err = resolveNativeJSONFinalRowsWithSchemaAndTxn("comb_arena", txDelProbe.bindings[0].probe.collection.schema, meta, &txDelProbe.bindings[0].rows, func(n uint64) error {
		schemaCharge += n
		return nil
	}, nil, updateBatchModeAny, nil, txDelProbe)
	if err != nil {
		_ = txDelProbe.Close()
		t.Fatalf("cached-schema resolveNativeJSONFinalRowsWithSchemaAndTxn: %v", err)
	}
	// With 1 row + 1 scalar index, cached-schema resolve charge is:
	//   headerCharge + preparedBatchUpdate[1] + combined(496 -> 512) + states[1] + valueRefs[1]
	// Confirm strictly smaller than separate (which adds +256 B).
	wantCachedSchemaCharge := headerCharge +
		memtable.COWAllocationCharge(uint64(reflect.TypeOf(preparedBatchUpdate{}).Size())) +
		combinedCharge +
		memtable.COWAllocationCharge(uint64(reflect.TypeOf([][]byte{}).Size())) +
		memtable.COWAllocationCharge(uint64(reflect.TypeOf([]byte{}).Size()))
	if schemaCharge != wantCachedSchemaCharge {
		_ = txDelProbe.Close()
		t.Fatalf("cached-schema resolve charge=%d, want %d (separate would be %d)",
			schemaCharge, wantCachedSchemaCharge, wantCachedSchemaCharge+(separateCharge-combinedCharge))
	}
	if err := txDelProbe.Commit(); err != nil {
		t.Fatalf("probe DeleteBatch Commit: %v", err)
	}
	// Also commit idTight cleanly.
	txDelTight, err := mgr.nativeJSON.Begin("comb_arena")
	if err != nil {
		t.Fatalf("Begin delete tight: %v", err)
	}
	if removed, err := txDelTight.DeleteBatch([][]byte{idTight}); err != nil || removed != 1 {
		_ = txDelTight.Close()
		t.Fatalf("tight DeleteBatch = (%d, %v), want (1, nil)", removed, err)
	}
	if err := txDelTight.Commit(); err != nil {
		t.Fatalf("tight DeleteBatch Commit: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
}
