package collections

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"unsafe"

	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

func TestW5CowTxnNativeJSONTxnCallerMutationIsolation(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "iso")

	// 1. InsertBatchInto (both unsorted >32 batch and small sorted batch): mutating
	// caller ids[i] and documents[i] immediately after InsertBatchInto MUST NOT
	// corrupt staged rows, committed rows, or txnhistory.Dependency keys.
	const n = 48
	origIDs := make([][]byte, n)
	origDocs := make([][]byte, n)
	callIDs := make([][]byte, n)
	callDocs := make([][]byte, n)
	for i := 0; i < n; i++ {
		// Reverse order to exercise unsorted order path as well.
		k := n - 1 - i
		origIDs[i] = []byte(fmt.Sprintf("doc-%04d", k))
		origDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"v":"init-%04d"}`, k, k))
		callIDs[i] = bytes.Clone(origIDs[i])
		callDocs[i] = bytes.Clone(origDocs[i])
	}

	tx, err := mgr.nativeJSON.Begin("iso")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.InsertBatchInto("iso", callIDs, callDocs); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	// Clobber every caller slice immediately after InsertBatchInto!
	for i := range callIDs {
		for j := range callIDs[i] {
			callIDs[i][j] = 'X'
		}
		for j := range callDocs[i] {
			callDocs[i][j] = 'Y'
		}
	}

	// Verify dependency keys were isolated from caller mutations.
	depSeen := make(map[string]bool, n)
	for _, dep := range tx.dependencies {
		if dep.Namespace.Kind == txnhistory.CollectionNamespace {
			depSeen[string(dep.Key)] = true
		}
	}
	for i := 0; i < n; i++ {
		if !depSeen[string(origIDs[i])] {
			_ = tx.Close()
			t.Fatalf("dependency missing or corrupted for %q", origIDs[i])
		}
		got, err := tx.Get(origIDs[i])
		if err != nil {
			_ = tx.Close()
			t.Fatalf("staged Get(%q): %v", origIDs[i], err)
		}
		if !bytes.Equal(got, origDocs[i]) {
			_ = tx.Close()
			t.Fatalf("staged Get(%q)=%q, want %q", origIDs[i], got, origDocs[i])
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// 2. UpdateBatchInto:
	//    (a) Mutating `current` inside UpdateBatchItem.Update callback when returning
	//        modified=false MUST NOT corrupt staged row.current or committed data!
	//    (b) Mutating `current` AND mutating the returned replacement slice in a later
	//        callback (or immediately after UpdateBatchInto) MUST NOT corrupt staged rows!
	//    (c) Mutating caller UpdateBatchItem.DocumentID immediately after UpdateBatchInto
	//        MUST NOT corrupt staged rows or dependencies!
	tx2, err := mgr.nativeJSON.Begin("iso")
	if err != nil {
		t.Fatal(err)
	}
	updateItems := make([]UpdateBatchItem, n)
	var sharedReturnedBuf []byte
	wantAfterUpdate := make(map[string][]byte, n)
	for i := 0; i < n; i++ {
		id := []byte(fmt.Sprintf("doc-%04d", i))
		idx := i
		if i%2 == 0 {
			wantAfterUpdate[string(id)] = []byte(fmt.Sprintf(`{"id":%d,"v":"init-%04d"}`, idx, idx))
		} else {
			wantAfterUpdate[string(id)] = []byte(fmt.Sprintf(`{"id":%d,"v":"upd-%04d"}`, idx, idx))
		}
		updateItems[i] = UpdateBatchItem{
			DocumentID: id,
			Update: func(current []byte) ([]byte, bool, error) {
				// Aggressively mutate input current buffer on every callback!
				for j := range current {
					current[j] = 'Z'
				}
				if idx%2 == 0 {
					return nil, false, nil
				}
				// Reuse a single mutable buffer across callbacks to verify
				// updateBatchInto copies callback-owned bytes before the next callback!
				next := fmt.Sprintf(`{"id":%d,"v":"upd-%04d"}`, idx, idx)
				sharedReturnedBuf = append(sharedReturnedBuf[:0], next...)
				return sharedReturnedBuf, true, nil
			},
		}
	}
	res, err := tx2.UpdateBatchInto("iso", updateItems)
	if err != nil {
		_ = tx2.Close()
		t.Fatal(err)
	}
	// Clobber caller IDs and sharedReturnedBuf immediately after UpdateBatchInto!
	for i := range updateItems {
		for j := range updateItems[i].DocumentID {
			updateItems[i].DocumentID[j] = 'Q'
		}
	}
	for j := range sharedReturnedBuf {
		sharedReturnedBuf[j] = 'W'
	}
	if len(res) != n {
		_ = tx2.Close()
		t.Fatalf("UpdateBatchInto len=%d, want %d", len(res), n)
	}
	for i := 0; i < n; i++ {
		if !res[i].Matched || res[i].Modified != (i%2 == 1) {
			_ = tx2.Close()
			t.Fatalf("result[%d]=%+v, want Matched=true Modified=%v", i, res[i], i%2 == 1)
		}
		id := []byte(fmt.Sprintf("doc-%04d", i))
		got, err := tx2.Get(id)
		if err != nil {
			_ = tx2.Close()
			t.Fatalf("staged Get(%q) after update: %v", id, err)
		}
		if !bytes.Equal(got, wantAfterUpdate[string(id)]) {
			_ = tx2.Close()
			t.Fatalf("staged Get(%q)=%q, want %q (callback mutation leaked!)", id, got, wantAfterUpdate[string(id)])
		}
	}
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}

	// Verify committed data via fresh read transaction.
	tx3, err := mgr.nativeJSON.Begin("iso")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		id := []byte(fmt.Sprintf("doc-%04d", i))
		got, err := tx3.Get(id)
		if err != nil {
			_ = tx3.Close()
			t.Fatalf("committed Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, wantAfterUpdate[string(id)]) {
			_ = tx3.Close()
			t.Fatalf("committed Get(%q)=%q, want %q", id, got, wantAfterUpdate[string(id)])
		}
	}
	if err := tx3.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnTrackDependencySlabAndCOW(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "deps")

	tx, err := mgr.nativeJSON.Begin("deps")
	if err != nil {
		t.Fatal(err)
	}
	ns := tx.bindings[0].namespace()
	initDeps := len(tx.dependencies)
	initCharge := tx.charge

	// 1. Nil vs empty slice parity & inline zero-extra-COW path.
	k1 := []byte("alpha")
	e1 := []byte("omega")
	if err := tx.trackDependency(ns, txnhistory.RangeEffect, k1, e1); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	k1[0] = 'X'
	e1[0] = 'Y'
	if err := tx.trackDependency(ns, txnhistory.PointEffect, []byte{}, nil); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if err := tx.trackDependency(ns, txnhistory.BarrierEffect, nil, []byte{}); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if tx.charge != initCharge {
		_ = tx.Close()
		t.Fatalf("inline trackDependency unexpectedly increased charge: %d -> %d", initCharge, tx.charge)
	}
	d0 := tx.dependencies[initDeps]
	if string(d0.Key) != "alpha" || string(d0.End) != "omega" {
		_ = tx.Close()
		t.Fatalf("d0 mutated by caller: key=%q end=%q", d0.Key, d0.End)
	}
	d1 := tx.dependencies[initDeps+1]
	if d1.Key == nil || len(d1.Key) != 0 || d1.End != nil {
		_ = tx.Close()
		t.Fatalf("d1 nil/empty mismatch: key=%#v end=%#v", d1.Key, d1.End)
	}
	d2 := tx.dependencies[initDeps+2]
	if d2.Key != nil || d2.End == nil || len(d2.End) != 0 {
		_ = tx.Close()
		t.Fatalf("d2 nil/empty mismatch: key=%#v end=%#v", d2.Key, d2.End)
	}

	// 2. Spill past inlinePrefetchIDs (256 B) into depKeySlab and verify isolation +
	//    clean ErrCOWCapacity rollback when saturated.
	for i := 0; i < 40; i++ {
		k := []byte(fmt.Sprintf("spill-key-%04d-padding", i))
		if err := tx.trackDependency(ns, txnhistory.PointEffect, k, nil); err != nil {
			_ = tx.Close()
			t.Fatalf("spill trackDependency(%d): %v", i, err)
		}
		k[0] = '!'
	}
	for i := 0; i < 40; i++ {
		got := tx.dependencies[initDeps+3+i].Key
		want := fmt.Sprintf("spill-key-%04d-padding", i)
		if string(got) != want {
			_ = tx.Close()
			t.Fatalf("spill dep[%d]=%q, want %q", i, got, want)
		}
	}

	// Saturate budget and verify trackDependency exceeding slab returns ErrCOWCapacity
	// without mutating dependencies or charge.
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		_ = tx.Close()
		t.Fatal(err)
	}
	depsBefore := len(tx.dependencies)
	chargeBefore := tx.charge
	bigKey := bytes.Repeat([]byte{'k'}, 4096)
	if err := tx.trackDependency(ns, txnhistory.PointEffect, bigKey, nil); !errors.Is(err, memtable.ErrCOWCapacity) {
		blocker.Close()
		_ = tx.Close()
		t.Fatalf("expected ErrCOWCapacity on saturated trackDependency, got %v", err)
	}
	if len(tx.dependencies) != depsBefore || tx.charge != chargeBefore {
		blocker.Close()
		_ = tx.Close()
		t.Fatalf("trackDependency mutated state on ErrCOWCapacity: deps=%d->%d charge=%d->%d",
			depsBefore, len(tx.dependencies), chargeBefore, tx.charge)
	}
	blocker.Close()
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. DeleteBatch batched dependency + error parity.
	txIns, err := mgr.nativeJSON.Begin("deps")
	if err != nil {
		t.Fatal(err)
	}
	if err := txIns.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
		[][]byte{[]byte(`{"n":1}`), []byte(`{"n":2}`), []byte(`{"n":3}`)},
	); err != nil {
		_ = txIns.Close()
		t.Fatal(err)
	}
	if err := txIns.Commit(); err != nil {
		t.Fatal(err)
	}

	txDup, err := mgr.nativeJSON.Begin("deps")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := txDup.DeleteBatch([][]byte{[]byte("d1"), []byte("d1")}); !errors.Is(err, ErrDuplicateDocumentID) {
		_ = txDup.Close()
		t.Fatalf("duplicate DeleteBatch err=%v, want ErrDuplicateDocumentID", err)
	}
	_ = txDup.Close()

	txDel, err := mgr.nativeJSON.Begin("deps")
	if err != nil {
		t.Fatal(err)
	}
	delIDs := [][]byte{[]byte("d1"), []byte("d3")}
	removed, err := txDel.DeleteBatch(delIDs)
	if err != nil {
		_ = txDel.Close()
		t.Fatal(err)
	}
	delIDs[0][0] = 'X'
	delIDs[1][0] = 'Y'
	if removed != 2 {
		_ = txDel.Close()
		t.Fatalf("DeleteBatch removed=%d, want 2", removed)
	}
	if err := txDel.Commit(); err != nil {
		t.Fatal(err)
	}

	// Verify post-commit key absence for deleted keys and survival for untouched key.
	txVerify, err := mgr.nativeJSON.Begin("deps")
	if err != nil {
		t.Fatal(err)
	}
	for _, deleted := range [][]byte{[]byte("d1"), []byte("d3")} {
		if got, err := txVerify.Get(deleted); !errors.Is(err, tree.ErrKeyNotFound) {
			_ = txVerify.Close()
			t.Fatalf("Get(%q) after DeleteBatch = (%q, %v), want ErrKeyNotFound", deleted, got, err)
		}
	}
	if got, err := txVerify.Get([]byte("d2")); err != nil || string(got) != `{"n":2}` {
		_ = txVerify.Close()
		t.Fatalf("Get(d2) after DeleteBatch = (%q, %v), want {\"n\":2}", got, err)
	}
	if err := txVerify.Close(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnUpdateBatchDuplicateIDAndTightBudget(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "tight_upd")

	// Seed 64 rows.
	const n = 64
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("u-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"p":"init"}`, i))
	}
	seed, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.InsertBatch(ids, docs); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	// 1. Duplicate DocumentID in UpdateBatchInto must fail cleanly with ErrDuplicateDocumentID.
	txDup, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := txDup.UpdateBatchInto("tight_upd", []UpdateBatchItem{
		{DocumentID: ids[0], Update: func(cur []byte) ([]byte, bool, error) { return cur, true, nil }},
		{DocumentID: ids[0], Update: func(cur []byte) ([]byte, bool, error) { return cur, true, nil }},
	}); !errors.Is(err, ErrDuplicateDocumentID) {
		_ = txDup.Close()
		t.Fatalf("duplicate UpdateBatchInto err=%v, want ErrDuplicateDocumentID", err)
	}
	if err := txDup.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Tight-budget UpdateBatchInto with 1 changed row (~1 KiB) + 63 no-op callbacks:
	//    Speculative 64 KiB ownedDocSlab MUST NOT reserve unused tail capacity that
	//    starves mandatory downstream member-payload admission!
	repl := []byte(`{"id":0,"p":"` + strings.Repeat("a", 1024) + `"}`)
	items := make([]UpdateBatchItem, n)
	for i := 0; i < n; i++ {
		idx := i
		items[i] = UpdateBatchItem{
			DocumentID: ids[i],
			Update: func([]byte) ([]byte, bool, error) {
				if idx == 0 {
					return repl, true, nil
				}
				return nil, false, nil
			},
		}
	}

	// Measure exact COW bytes required under tight headroom (below the speculative
	// headroom margin so exact sizing is used), then re-run leaving only +8 KiB
	// slack — far less than the 64 KiB speculative slab that would starve
	// downstream admitMemberPayload.
	txProbe, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	probeBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txProbe.Close()
		t.Fatal(err)
	}
	if err := probeBlocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes - (300 << 10)); err != nil {
		probeBlocker.Close()
		_ = txProbe.Close()
		t.Fatal(err)
	}
	initProbeCharge := txProbe.charge
	if _, err := txProbe.UpdateBatchInto("tight_upd", items); err != nil {
		probeBlocker.Close()
		_ = txProbe.Close()
		t.Fatal(err)
	}
	exactNeed := (txProbe.charge - initProbeCharge) + txProbe.bindings[0].stageCharge + txProbe.bindings[0].validationCharge
	probeBlocker.Close()
	if err := txProbe.Close(); err != nil {
		t.Fatal(err)
	}

	txTight, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	leaveHeadroom := exactNeed + (8 << 10)
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	used := budget.Stats().ReservedBytes
	limit := budget.Limits().MaxInFlightBytes
	if limit <= used+leaveHeadroom {
		blocker.Close()
		_ = txTight.Close()
		t.Fatalf("unexpectedly small budget headroom: limit=%d used=%d leave=%d", limit, used, leaveHeadroom)
	}
	if err := blocker.Resize(limit - used - leaveHeadroom); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatal(err)
	}
	res, err := txTight.UpdateBatchInto("tight_upd", items)
	blocker.Close()
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("tight-budget UpdateBatchInto with 1 modified + 63 no-ops failed (leave=%d): %v", leaveHeadroom, err)
	}
	if len(res) != n || !res[0].Modified || res[1].Modified {
		_ = txTight.Close()
		t.Fatalf("unexpected tight-budget UpdateBatchInto results: r0=%+v r1=%+v", res[0], res[1])
	}
	if err := txTight.Commit(); err != nil {
		t.Fatalf("tight-budget UpdateBatchInto Commit failed: %v", err)
	}

	txCheck, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	got0, err := txCheck.Get(ids[0])
	if err != nil {
		_ = txCheck.Close()
		t.Fatal(err)
	}
	if !bytes.Equal(got0, repl) {
		_ = txCheck.Close()
		t.Fatalf("committed doc 0 mismatch: len=%d want=%d", len(got0), len(repl))
	}
	if err := txCheck.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Per-callback clone admission ordering: with 2 prefetched rows where row 0
	//    replaces a 4 KiB document and row 1 returns a sentinel error, row 1's clone
	//    charge MUST NOT be pre-reserved before row 0's callback & replacement run,
	//    so under a tight budget row 0's replacement succeeds and row 1 returns its
	//    sentinel error (not ErrCOWCapacity on row 0).
	bigInit := []byte(`{"id":900,"p":"` + strings.Repeat("m", 4096-19) + `"}`)
	bigRepl := []byte(`{"id":900,"p":"` + strings.Repeat("r", 4096-19) + `"}`)
	seedBig, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	bigIDs := [][]byte{[]byte("cb-ord-0"), []byte("cb-ord-1")}
	if err := seedBig.InsertBatch(bigIDs, [][]byte{bigInit, bigInit}); err != nil {
		_ = seedBig.Close()
		t.Fatal(err)
	}
	if err := seedBig.Commit(); err != nil {
		t.Fatal(err)
	}
	errSentinel := errors.New("callback-1-sentinel")
	cbItems := []UpdateBatchItem{
		{DocumentID: bigIDs[0], Update: func([]byte) ([]byte, bool, error) { return bigRepl, true, nil }},
		{DocumentID: bigIDs[1], Update: func([]byte) ([]byte, bool, error) { return nil, false, errSentinel }},
	}
	// Measure exact charge reached when row 0 finishes replacement + row 1 clone
	// runs and returns errSentinel, then verify tight budget still surfaces errSentinel
	// even if a 3rd large row (cb-ord-2) is also in the batch (whose clone must NOT
	// be pre-reserved before cb-ord-1 runs!).
	seedThird, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	bigID2 := []byte("cb-ord-2")
	bigDoc2 := []byte(`{"id":902,"p":"` + strings.Repeat("z", 16384-19) + `"}`)
	if err := seedThird.InsertBatch([][]byte{bigID2}, [][]byte{bigDoc2}); err != nil {
		_ = seedThird.Close()
		t.Fatal(err)
	}
	if err := seedThird.Commit(); err != nil {
		t.Fatal(err)
	}
	cbItems3 := append(cbItems, UpdateBatchItem{
		DocumentID: bigID2,
		Update:     func([]byte) ([]byte, bool, error) { return nil, false, nil },
	})
	txOrdProbe, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	initOrdTx := txOrdProbe.charge
	if _, err := txOrdProbe.UpdateBatchInto("tight_upd", cbItems3); !errors.Is(err, errSentinel) {
		_ = txOrdProbe.Close()
		t.Fatalf("probe 3-item callback ordering err=%v, want %v", err, errSentinel)
	}
	ordStageCharge := txOrdProbe.bindings[0].stageCharge
	ordTxDelta := txOrdProbe.charge - initOrdTx
	if err := txOrdProbe.Close(); err != nil {
		t.Fatal(err)
	}
	// Leave headroom for ordStageCharge (rounded for AdmitNativeBytes) + 1 KiB —
	// strictly LESS than ordStageCharge + 16 KiB (what pre-reserving cb-ord-2's
	// 16 KiB clone up front would require!).
	ordNeed := ordTxDelta + memtable.COWAllocationCharge(ordStageCharge) + memtable.COWAllocationCharge(24) + (1 << 10)
	txOrdTight, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	ordBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txOrdTight.Close()
		t.Fatal(err)
	}
	stOrd := budget.Stats()
	limOrd := budget.Limits()
	remOrd := limOrd.MaxInFlightBytes - stOrd.ReservedBytes
	if r := limOrd.MaxTotalBytes - stOrd.TotalBytes; r < remOrd {
		remOrd = r
	}
	if usedOrd := stOrd.HistoryBytes + stOrd.ReservedBytes + stOrd.DeferredBytes; limOrd.MaxRetiredBytes > usedOrd {
		if r := limOrd.MaxRetiredBytes - usedOrd; r < remOrd {
			remOrd = r
		}
	}
	if err := ordBlocker.Resize(remOrd - ordNeed); err != nil {
		ordBlocker.Close()
		_ = txOrdTight.Close()
		t.Fatal(err)
	}
	_, err = txOrdTight.UpdateBatchInto("tight_upd", cbItems3)
	ordBlocker.Close()
	if errClose := txOrdTight.Close(); errClose != nil {
		t.Fatal(errClose)
	}
	if !errors.Is(err, errSentinel) {
		t.Fatalf("tight-budget callback ordering err=%v, want %v (later row clone starved earlier callback!)", err, errSentinel)
	}

	// 4. Non-prefetched UpdateBatchInto (prior overlay row already touched so
	//    prefetched == false) must NOT double-charge item IDs before user
	//    callbacks (all item IDs were already admitted up front via docIDCharge
	//    in admitRowControlsAndExtra). Verify both exact stageCharge delta and
	//    tight-budget success with 512 B IDs.
	npID0 := []byte("np0-" + strings.Repeat("a", 508))
	npID1 := []byte("np1-" + strings.Repeat("b", 508))
	npDoc := []byte(`{"n":1}`)
	seedNP, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	if err := seedNP.InsertBatch([][]byte{npID0, npID1}, [][]byte{npDoc, npDoc}); err != nil {
		_ = seedNP.Close()
		t.Fatal(err)
	}
	if err := seedNP.Commit(); err != nil {
		t.Fatal(err)
	}
	var cb0Stage, cb1Stage uint64
	var txNPProbe *NativeJSONTxn
	npItemsProbe := []UpdateBatchItem{
		{DocumentID: npID0, Update: func([]byte) ([]byte, bool, error) {
			cb0Stage = txNPProbe.bindings[0].stageCharge
			return nil, false, nil
		}},
		{DocumentID: npID1, Update: func([]byte) ([]byte, bool, error) {
			cb1Stage = txNPProbe.bindings[0].stageCharge
			return nil, false, nil
		}},
	}
	txNPProbe, err = mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	// Stage an unrelated row first so len(g.rows.rows) > 0 (prefetched == false)
	// and stageLeases[0] is already primed for exact Resize accounting.
	primeNPID := [][]byte{[]byte("np-prime")}
	primeNPDoc := [][]byte{[]byte(`{"p":1}`)}
	if err := txNPProbe.InsertBatchInto("tight_upd", primeNPID, primeNPDoc); err != nil {
		_ = txNPProbe.Close()
		t.Fatal(err)
	}
	stageBeforeNP := txNPProbe.bindings[0].stageCharge
	txBeforeNP := txNPProbe.charge
	if _, err := txNPProbe.UpdateBatchInto("tight_upd", npItemsProbe); err != nil {
		_ = txNPProbe.Close()
		t.Fatal(err)
	}
	npStageDelta := txNPProbe.bindings[0].stageCharge - stageBeforeNP
	npTxDelta := txNPProbe.charge - txBeforeNP
	if err := txNPProbe.Close(); err != nil {
		t.Fatal(err)
	}
	// Between no-op callback 0 and callback 1, only item 1's opening copy and
	// pre-callback clone are admitted (2*COWAllocationCharge(len(npDoc)), zero
	// redundant 2*COWAllocationCharge(512) ID charge).
	wantBetweenCallbacks := 2 * memtable.COWAllocationCharge(uint64(len(npDoc)))
	if gotBetween := cb1Stage - cb0Stage; gotBetween != wantBetweenCallbacks {
		t.Fatalf("non-prefetched stageCharge delta between callbacks=%d, want %d (double-charged ID?)",
			gotBetween, wantBetweenCallbacks)
	}
	// Each 512 B ID has 2*COWAllocationCharge(512) = 1024 B. Double-charging
	// both IDs before the callbacks would add 2048 B extra to stageCharge.
	idDoubleCharge := 4 * memtable.COWAllocationCharge(512)
	npItems := []UpdateBatchItem{
		{DocumentID: npID0, Update: func([]byte) ([]byte, bool, error) { return nil, false, nil }},
		{DocumentID: npID1, Update: func([]byte) ([]byte, bool, error) { return nil, false, nil }},
	}
	txNPTight, err := mgr.nativeJSON.Begin("tight_upd")
	if err != nil {
		t.Fatal(err)
	}
	if err := txNPTight.InsertBatchInto("tight_upd", primeNPID, primeNPDoc); err != nil {
		_ = txNPTight.Close()
		t.Fatal(err)
	}
	npNeed := npTxDelta + npStageDelta + 256
	if idDoubleCharge <= 512 {
		_ = txNPTight.Close()
		t.Fatalf("unexpected idDoubleCharge=%d", idDoubleCharge)
	}
	npBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txNPTight.Close()
		t.Fatal(err)
	}
	stNP := budget.Stats()
	limNP := budget.Limits()
	remNP := limNP.MaxInFlightBytes - stNP.ReservedBytes
	if r := limNP.MaxTotalBytes - stNP.TotalBytes; r < remNP {
		remNP = r
	}
	if usedNP := stNP.HistoryBytes + stNP.ReservedBytes + stNP.DeferredBytes; limNP.MaxRetiredBytes > usedNP {
		if r := limNP.MaxRetiredBytes - usedNP; r < remNP {
			remNP = r
		}
	}
	if err := npBlocker.Resize(remNP - npNeed); err != nil {
		npBlocker.Close()
		_ = txNPTight.Close()
		t.Fatal(err)
	}
	resNP, err := txNPTight.UpdateBatchInto("tight_upd", npItems)
	npBlocker.Close()
	if err != nil {
		_ = txNPTight.Close()
		t.Fatalf("tight-budget non-prefetched UpdateBatchInto failed (need=%d doubleID=%d): %v", npNeed, idDoubleCharge, err)
	}
	if len(resNP) != 2 || !resNP[0].Matched || !resNP[1].Matched {
		_ = txNPTight.Close()
		t.Fatalf("unexpected non-prefetched UpdateBatchInto results: %+v", resNP)
	}
	if err := txNPTight.Close(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnInsertGeometricGrowthAndDocSlabCharge(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "geom_slab")

	// 1. Repeated small ascending InsertBatchInto calls in one txn must grow
	//    g.rows.rows geometrically rather than linearly copying on every batch.
	tx, err := mgr.nativeJSON.Begin("geom_slab")
	if err != nil {
		t.Fatal(err)
	}
	for b := 0; b < 5; b++ {
		ids := [][]byte{
			[]byte(fmt.Sprintf("g-%02d-a", b)),
			[]byte(fmt.Sprintf("g-%02d-b", b)),
			[]byte(fmt.Sprintf("g-%02d-c", b)),
		}
		docs := [][]byte{[]byte(`{"b":1}`), []byte(`{"b":2}`), []byte(`{"b":3}`)}
		if err := tx.InsertBatchInto("geom_slab", ids, docs); err != nil {
			_ = tx.Close()
			t.Fatalf("batch %d InsertBatchInto: %v", b, err)
		}
	}
	// After 5 batches of 3 rows (15 rows total, crossing inlineRows=8 at batch 2),
	// geometric growth from cap=8 -> 16 leaves cap >= 16 rather than exact 15.
	if gotLen, gotCap := len(tx.bindings[0].rows.rows), cap(tx.bindings[0].rows.rows); gotLen != 15 || gotCap < 16 {
		_ = tx.Close()
		t.Fatalf("expected geometric row growth: len=%d cap=%d (want len=15 cap>=16)", gotLen, gotCap)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// 1b. Empty overlay starting directly with 9 rows (> inlineRows=8) must use
	//     inlineRows as the geometric baseline (cap >= 16) so a 10th row fits
	//     with zero reallocation or copy.
	tx9, err := mgr.nativeJSON.Begin("geom_slab")
	if err != nil {
		t.Fatal(err)
	}
	nineIDs := make([][]byte, 9)
	nineDocs := make([][]byte, 9)
	for i := 0; i < 9; i++ {
		nineIDs[i] = []byte(fmt.Sprintf("n9-%02d", i))
		nineDocs[i] = []byte(`{"n":1}`)
	}
	if err := tx9.InsertBatchInto("geom_slab", nineIDs, nineDocs); err != nil {
		_ = tx9.Close()
		t.Fatalf("9-row InsertBatchInto: %v", err)
	}
	if gotLen, gotCap := len(tx9.bindings[0].rows.rows), cap(tx9.bindings[0].rows.rows); gotLen != 9 || gotCap < 16 {
		_ = tx9.Close()
		t.Fatalf("9-row first heap alloc len=%d cap=%d, want len=9 cap>=16", gotLen, gotCap)
	}
	ptrBefore10 := &tx9.bindings[0].rows.rows[0]
	capBefore10 := cap(tx9.bindings[0].rows.rows)
	if err := tx9.InsertBatchInto("geom_slab", [][]byte{[]byte("n9-09")}, [][]byte{[]byte(`{"n":2}`)}); err != nil {
		_ = tx9.Close()
		t.Fatalf("10th-row InsertBatchInto: %v", err)
	}
	if len(tx9.bindings[0].rows.rows) != 10 || cap(tx9.bindings[0].rows.rows) != capBefore10 || &tx9.bindings[0].rows.rows[0] != ptrBefore10 {
		_ = tx9.Close()
		t.Fatalf("10th row reallocated backing unexpectedly: len=%d cap=%d (was %d)",
			len(tx9.bindings[0].rows.rows), cap(tx9.bindings[0].rows.rows), capBefore10)
	}
	if err := tx9.Commit(); err != nil {
		t.Fatal(err)
	}

	// 2. Large-object docSlab rounding admission: 32,768 B + 2 B = 32,770 B slab
	//    rounds up to 40,960 B under COWAllocationCharge (exceeding individual sum
	//    32,768 + 16 = 32,784 B). Verify stageCharge accounts for the actual slab
	//    charge (>= COWAllocationCharge(32770)) and commits cleanly.
	txSlab, err := mgr.nativeJSON.Begin("geom_slab")
	if err != nil {
		t.Fatal(err)
	}
	bigDoc := []byte(`{"p":"` + strings.Repeat("a", 32768-8) + `"}`)
	if len(bigDoc) != 32768 {
		_ = txSlab.Close()
		t.Fatalf("unexpected bigDoc len=%d", len(bigDoc))
	}
	tinyDoc := []byte(`{}`)
	if len(tinyDoc) != 2 {
		_ = txSlab.Close()
		t.Fatalf("unexpected tinyDoc len=%d", len(tinyDoc))
	}
	if err := txSlab.InsertBatchInto("geom_slab", [][]byte{[]byte("slab-0"), []byte("slab-1")}, [][]byte{bigDoc, tinyDoc}); err != nil {
		_ = txSlab.Close()
		t.Fatalf("slab rounding InsertBatchInto failed: %v", err)
	}
	wantSlabCharge := memtable.COWAllocationCharge(uint64(len(bigDoc) + len(tinyDoc)))
	if got := txSlab.bindings[0].stageCharge; got < wantSlabCharge {
		_ = txSlab.Close()
		t.Fatalf("stageCharge=%d < actual rounded docSlab charge %d", got, wantSlabCharge)
	}
	if err := txSlab.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnDelete8Reinsert8NoOverlayGrowth(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "del_reins")

	const n = 8
	ids := make([][]byte, n)
	initDocs := make([][]byte, n)
	reinsDocs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%02d", i))
		initDocs[i] = []byte(fmt.Sprintf(`{"v":"old-%02d"}`, i))
		reinsDocs[i] = []byte(fmt.Sprintf(`{"v":"new-%02d"}`, i))
	}

	seed, err := mgr.nativeJSON.Begin("del_reins")
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.InsertBatch(ids, initDocs); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	// Delete all 8 rows (filling inlineRows=8) and reinsert the exact same 8 IDs
	// in reverse order inside one transaction. Overlay row capacity must stay 8
	// (zero growth to 16 and zero backing-array charge).
	revIDs := make([][]byte, n)
	revDocs := make([][]byte, n)
	for i := 0; i < n; i++ {
		revIDs[i] = ids[n-1-i]
		revDocs[i] = reinsDocs[n-1-i]
	}

	tx, err := mgr.nativeJSON.Begin("del_reins")
	if err != nil {
		t.Fatal(err)
	}
	removed, err := tx.DeleteBatch(ids)
	if err != nil || removed != n {
		_ = tx.Close()
		t.Fatalf("DeleteBatch = (%d, %v), want (%d, nil)", removed, err, n)
	}
	if gotLen, gotCap := len(tx.bindings[0].rows.rows), cap(tx.bindings[0].rows.rows); gotLen != n || gotCap != n {
		_ = tx.Close()
		t.Fatalf("after DeleteBatch len=%d cap=%d, want %d/%d", gotLen, gotCap, n, n)
	}
	if err := tx.InsertBatchInto("del_reins", revIDs, revDocs); err != nil {
		_ = tx.Close()
		t.Fatalf("reinsert InsertBatchInto failed: %v", err)
	}
	if gotLen, gotCap := len(tx.bindings[0].rows.rows), cap(tx.bindings[0].rows.rows); gotLen != n || gotCap != n {
		_ = tx.Close()
		t.Fatalf("reinsert unexpectedly grew overlay: len=%d cap=%d, want %d/%d", gotLen, gotCap, n, n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	verify, err := mgr.nativeJSON.Begin("del_reins")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		got, err := verify.Get(ids[i])
		if err != nil || !bytes.Equal(got, reinsDocs[i]) {
			_ = verify.Close()
			t.Fatalf("Get(%q)=(%q, %v), want %q", ids[i], got, err, reinsDocs[i])
		}
	}
	if err := verify.Close(); err != nil {
		t.Fatal(err)
	}

	// Also exercise the binary-search branch (len(trackedIDs)*8 < len(existing)):
	// fill a 16-row overlay, delete its last entry, and reinsert that single ID.
	const fullN = 16
	fullIDs := make([][]byte, fullN)
	fullDocs := make([][]byte, fullN)
	for i := 0; i < fullN; i++ {
		fullIDs[i] = []byte(fmt.Sprintf("f-%02d", i))
		fullDocs[i] = []byte(fmt.Sprintf(`{"f":%d}`, i))
	}
	seedFull, err := mgr.nativeJSON.Begin("del_reins")
	if err != nil {
		t.Fatal(err)
	}
	if err := seedFull.InsertBatch(fullIDs, fullDocs); err != nil {
		_ = seedFull.Close()
		t.Fatal(err)
	}
	if err := seedFull.Commit(); err != nil {
		t.Fatal(err)
	}
	txBin, err := mgr.nativeJSON.Begin("del_reins")
	if err != nil {
		t.Fatal(err)
	}
	if removed, err := txBin.DeleteBatch(fullIDs); err != nil || removed != fullN {
		_ = txBin.Close()
		t.Fatalf("DeleteBatch(16) = (%d, %v)", removed, err)
	}
	capBefore := cap(txBin.bindings[0].rows.rows)
	ptrBefore := &txBin.bindings[0].rows.rows[0]
	if err := txBin.InsertBatchInto("del_reins", [][]byte{fullIDs[fullN-1]}, [][]byte{[]byte(`{"f":99}`)}); err != nil {
		_ = txBin.Close()
		t.Fatalf("single reinsert into full 16-row overlay failed: %v", err)
	}
	if cap(txBin.bindings[0].rows.rows) != capBefore || &txBin.bindings[0].rows.rows[0] != ptrBefore {
		_ = txBin.Close()
		t.Fatalf("single reinsert unexpectedly grew 16-row overlay: cap=%d (was %d)", cap(txBin.bindings[0].rows.rows), capBefore)
	}
	if err := txBin.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnSlabVsSeparateCopyTightCOW(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "slab_sep")

	// Verify 512 B separate copies are cheaper than one 1024 B slab under COW
	// allocator rounding (2*512=1024 vs 2048 on 64-bit) and helper chooses separate.
	sepSum := 2 * memtable.COWAllocationCharge(512)
	slabCost := memtable.COWAllocationCharge(1024)
	if sepSum >= slabCost {
		t.Skipf("platform COWAllocationCharge does not charge slab more for 2x512B (sep=%d slab=%d)", sepSum, slabCost)
	}
	gotCharge, useSlab := nativeByteSlabVsSeparateCharge(1024, sepSum, false)
	if useSlab || gotCharge != sepSum {
		t.Fatalf("nativeByteSlabVsSeparateCharge(1024, %d) = (%d, %v), want (%d, false)", sepSum, gotCharge, useSlab, sepSum)
	}
	slabPenalty := slabCost - sepSum

	doc0 := []byte(`{"id":0,"p":"` + strings.Repeat("a", 512-15) + `"}`)
	doc1 := []byte(`{"id":1,"p":"` + strings.Repeat("b", 512-15) + `"}`)
	if len(doc0) != 512 || len(doc1) != 512 {
		t.Fatalf("unexpected doc lengths: %d, %d", len(doc0), len(doc1))
	}
	ids := [][]byte{[]byte("s-0"), []byte("s-1")}
	docs := [][]byte{doc0, doc1}

	// 1. InsertBatchInto with two 512 B documents under a tight COW budget leaving
	//    strictly less extra headroom than slabPenalty: prime stageLeases[0] with
	//    one tiny prior insert in the same transaction so the second InsertBatchInto
	//    grows stageLeases[0] monotonically via Resize (no initial AdmitNativeBytes
	//    power-of-2 rounding slack). Separate copies (1024 B) fit, whereas a single
	//    1024 B slab (2048 B) would fail with ErrCOWCapacity!
	primeID := [][]byte{[]byte("prime")}
	primeDoc := [][]byte{[]byte(`{"p":1}`)}
	txInsProbe, err := mgr.nativeJSON.Begin("slab_sep")
	if err != nil {
		t.Fatal(err)
	}
	if err := txInsProbe.InsertBatchInto("slab_sep", primeID, primeDoc); err != nil {
		_ = txInsProbe.Close()
		t.Fatal(err)
	}
	stageBeforeIns := txInsProbe.bindings[0].stageCharge
	txBeforeIns := txInsProbe.charge
	if err := txInsProbe.InsertBatchInto("slab_sep", ids, docs); err != nil {
		_ = txInsProbe.Close()
		t.Fatal(err)
	}
	exactInsDelta := (txInsProbe.charge - txBeforeIns) + (txInsProbe.bindings[0].stageCharge - stageBeforeIns)
	if err := txInsProbe.Close(); err != nil {
		t.Fatal(err)
	}

	remainingHeadroom := func() uint64 {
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

	txInsTight, err := mgr.nativeJSON.Begin("slab_sep")
	if err != nil {
		t.Fatal(err)
	}
	if err := txInsTight.InsertBatchInto("slab_sep", primeID, primeDoc); err != nil {
		_ = txInsTight.Close()
		t.Fatal(err)
	}
	// Leave exactInsDelta + insSlack where insSlack < slabPenalty (strictly below
	// the extra bytes a single 1024 B slab would require).
	insSlack := slabPenalty / 2
	if insSlack > 256 {
		insSlack = 256
	}
	insBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txInsTight.Close()
		t.Fatal(err)
	}
	if err := insBlocker.Resize(remainingHeadroom() - (exactInsDelta + insSlack)); err != nil {
		insBlocker.Close()
		_ = txInsTight.Close()
		t.Fatal(err)
	}
	err = txInsTight.InsertBatchInto("slab_sep", ids, docs)
	insBlocker.Close()
	if err != nil {
		_ = txInsTight.Close()
		t.Fatalf("tight-budget 2x512B InsertBatchInto failed (exactDelta=%d slack=%d penalty=%d): %v", exactInsDelta, insSlack, slabPenalty, err)
	}
	if err := txInsTight.Commit(); err != nil {
		t.Fatalf("tight-budget 2x512B InsertBatchInto Commit failed: %v", err)
	}

	// 2. UpdateBatchInto prefetch of the same two 512 B memtable-inline documents:
	//    verify prefetchNativeBatchRows admits separate copies (sepSum) rather than
	//    slabCost, and succeeds under tight COW budget.
	noopItems := []UpdateBatchItem{
		{DocumentID: ids[0], Update: func([]byte) ([]byte, bool, error) { return nil, false, nil }},
		{DocumentID: ids[1], Update: func([]byte) ([]byte, bool, error) { return nil, false, nil }},
	}
	txUpdProbe, err := mgr.nativeJSON.Begin("slab_sep")
	if err != nil {
		t.Fatal(err)
	}
	initUpdCharge := txUpdProbe.charge
	if _, err := txUpdProbe.UpdateBatchInto("slab_sep", noopItems); err != nil {
		_ = txUpdProbe.Close()
		t.Fatal(err)
	}
	updStageCharge := txUpdProbe.bindings[0].stageCharge
	updTxDelta := txUpdProbe.charge - initUpdCharge
	// Verify two 512 B separate copies were NOT aliased into one shared slab.
	row0, row1 := txUpdProbe.bindings[0].rows.find(ids[0]), txUpdProbe.bindings[0].rows.find(ids[1])
	if row0 == nil || row1 == nil || len(row0.opening) != 512 || len(row1.opening) != 512 {
		_ = txUpdProbe.Close()
		t.Fatalf("unexpected prefetched rows: row0=%v row1=%v", row0, row1)
	}
	if err := txUpdProbe.Close(); err != nil {
		t.Fatal(err)
	}

	// Account for AdmitNativeBytes's initial COWAllocationCharge rounding on the
	// first stageLeases[0] acquisition while keeping slack strictly tight.
	exactUpdPeak := updTxDelta + memtable.COWAllocationCharge(updStageCharge) + memtable.COWAllocationCharge(24)
	txUpdTight, err := mgr.nativeJSON.Begin("slab_sep")
	if err != nil {
		t.Fatal(err)
	}
	updBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txUpdTight.Close()
		t.Fatal(err)
	}
	if err := updBlocker.Resize(remainingHeadroom() - (exactUpdPeak + insSlack)); err != nil {
		updBlocker.Close()
		_ = txUpdTight.Close()
		t.Fatal(err)
	}
	res, err := txUpdTight.UpdateBatchInto("slab_sep", noopItems)
	updBlocker.Close()
	if err != nil {
		_ = txUpdTight.Close()
		t.Fatalf("tight-budget 2x512B UpdateBatchInto prefetch failed (peak=%d slack=%d penalty=%d): %v", exactUpdPeak, insSlack, slabPenalty, err)
	}
	if len(res) != 2 || !res[0].Matched || !res[1].Matched {
		_ = txUpdTight.Close()
		t.Fatalf("unexpected prefetch results: %+v", res)
	}
	if got := txUpdTight.bindings[0].stageCharge; got != updStageCharge {
		_ = txUpdTight.Close()
		t.Fatalf("stageCharge mismatch: got=%d want=%d", got, updStageCharge)
	}
	if err := txUpdTight.Close(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnDeleteBatchUneven256And512KeysTightCOW(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "del_uneven")

	id256 := []byte(strings.Repeat("a", 256))
	id512 := []byte(strings.Repeat("b", 512))
	seed, err := mgr.nativeJSON.Begin("del_uneven")
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.InsertBatch([][]byte{id256, id512}, [][]byte{[]byte(`{"n":1}`), []byte(`{"n":2}`)}); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	// Verify trackPointDependenciesBatchInto charges ONLY 512 B (256 B inline +
	// 512 B separate copy) rather than COWAllocationCharge(768) = 1024 B!
	txDep, err := mgr.nativeJSON.Begin("del_uneven")
	if err != nil {
		t.Fatal(err)
	}
	ns := txDep.bindings[0].namespace()
	initDepCharge := txDep.charge
	callIDs := [][]byte{bytes.Clone(id256), bytes.Clone(id512)}
	owned, err := txDep.trackPointDependenciesBatch(ns, txnhistory.PointEffect, callIDs)
	if err != nil {
		_ = txDep.Close()
		t.Fatal(err)
	}
	depDelta := txDep.charge - initDepCharge
	wantMaxDepDelta := memtable.COWAllocationCharge(512)
	if depDelta > wantMaxDepDelta {
		_ = txDep.Close()
		t.Fatalf("uneven 256+512 dep charge=%d > inline+separate %d (slab charge=%d)",
			depDelta, wantMaxDepDelta, memtable.COWAllocationCharge(768))
	}
	// Mutate caller IDs to verify isolation for both the inline 256 B and heap 512 B keys.
	callIDs[0][0] ^= 0xff
	callIDs[1][0] ^= 0xff
	if !bytes.Equal(owned[0], id256) || !bytes.Equal(owned[1], id512) {
		_ = txDep.Close()
		t.Fatalf("hybrid inline+separate dependency keys aliased caller slices")
	}
	if err := txDep.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify DeleteBatchFrom with the uneven 256 B + 512 B keys succeeds under
	// tight headroom where a 1024 B slab charge (extra +512 B) would fail.
	txProbe, err := mgr.nativeJSON.Begin("del_uneven")
	if err != nil {
		t.Fatal(err)
	}
	initProbeTx := txProbe.charge
	if removed, err := txProbe.DeleteBatch([][]byte{id256, id512}); err != nil || removed != 2 {
		_ = txProbe.Close()
		t.Fatalf("probe DeleteBatch = (%d, %v), want (2, nil)", removed, err)
	}
	probeTxDelta := txProbe.charge - initProbeTx
	probeStageCharge := txProbe.bindings[0].stageCharge
	if probeTxDelta > wantMaxDepDelta {
		_ = txProbe.Close()
		t.Fatalf("DeleteBatch tx.charge delta=%d > %d (did not use inline+separate)", probeTxDelta, wantMaxDepDelta)
	}
	if err := txProbe.Close(); err != nil {
		t.Fatal(err)
	}

	remainingHeadroom := func() uint64 {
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

	txTight, err := mgr.nativeJSON.Begin("del_uneven")
	if err != nil {
		t.Fatal(err)
	}
	// Prime stageLeases[0] with one tiny row touch? Not needed if we reserve
	// exact probeTxDelta + COWAllocationCharge(probeStageCharge) + 64 (< +512 slab penalty).
	slabPenalty := memtable.COWAllocationCharge(768) - memtable.COWAllocationCharge(512)
	slack := slabPenalty / 2
	if slack > 128 {
		slack = 128
	}
	exactNeed := probeTxDelta + memtable.COWAllocationCharge(probeStageCharge) + memtable.COWAllocationCharge(24)
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(remainingHeadroom() - (exactNeed + slack)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatal(err)
	}
	removed, err := txTight.DeleteBatch([][]byte{id256, id512})
	blocker.Close()
	if err != nil || removed != 2 {
		_ = txTight.Close()
		t.Fatalf("tight-budget uneven 256+512 DeleteBatch = (%d, %v), want (2, nil)", removed, err)
	}
	if err := txTight.Commit(); err != nil {
		t.Fatalf("tight-budget uneven 256+512 DeleteBatch Commit failed: %v", err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnSpillOnlyDepSlabTightCOW(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "dep_spill")

	// Exact scenario: 256 B inline free, two 128 B IDs (fit inline = 0 B) followed
	// by twelve 33 B IDs (396 B spill).
	// - Full heap slab (652 B): COWAllocationCharge(652) = 1024 B (on 64-bit)
	// - Inline + separate 12x33 B copies: 12 * COWAllocationCharge(33) = 768 B
	// - Inline + spill-only slab (396 B): COWAllocationCharge(396) = 512 B!
	ids := make([][]byte, 14)
	ids[0] = []byte("a" + strings.Repeat("0", 127))
	ids[1] = []byte("b" + strings.Repeat("1", 127))
	for i := 0; i < 12; i++ {
		ids[2+i] = []byte(fmt.Sprintf("s%02d-%s", i, strings.Repeat("k", 29)))
		if len(ids[2+i]) != 33 {
			t.Fatalf("unexpected spill id len=%d", len(ids[2+i]))
		}
	}

	fullSlabCost := memtable.COWAllocationCharge(2*128 + 12*33)
	separateSpillCost := 12 * memtable.COWAllocationCharge(33)
	spillSlabCost := memtable.COWAllocationCharge(12 * 33)
	if spillSlabCost >= fullSlabCost || spillSlabCost >= separateSpillCost {
		t.Skipf("platform rounding does not make spill-only slab cheapest (full=%d sep=%d spill=%d)",
			fullSlabCost, separateSpillCost, spillSlabCost)
	}

	// Probe exact total tx.charge delta (dep backing + spill-only slab).
	txProbe, err := mgr.nativeJSON.Begin("dep_spill")
	if err != nil {
		t.Fatal(err)
	}
	ns := txProbe.bindings[0].namespace()
	initCharge := txProbe.charge
	callIDs := make([][]byte, len(ids))
	for i := range ids {
		callIDs[i] = bytes.Clone(ids[i])
	}
	owned, err := txProbe.trackPointDependenciesBatch(ns, txnhistory.PointEffect, callIDs)
	if err != nil {
		_ = txProbe.Close()
		t.Fatal(err)
	}
	gotDelta := txProbe.charge - initCharge
	// Mutate caller IDs immediately to verify isolation across inline + spill slab.
	for i := range callIDs {
		callIDs[i][0] ^= 0xff
		if !bytes.Equal(owned[i], ids[i]) {
			_ = txProbe.Close()
			t.Fatalf("owned[%d] aliased caller slice", i)
		}
	}
	if err := txProbe.Close(); err != nil {
		t.Fatal(err)
	}

	// Independently derive expected dependency-array backing charge from a fresh
	// transaction's initial len/cap (do NOT derive depBacking from gotDelta!).
	txCheckCap, err := mgr.nativeJSON.Begin("dep_spill")
	if err != nil {
		t.Fatal(err)
	}
	initDepLen := len(txCheckCap.dependencies)
	initDepCap := cap(txCheckCap.dependencies)
	if err := txCheckCap.Close(); err != nil {
		t.Fatal(err)
	}
	needDepLen := initDepLen + len(ids)
	wantDepBacking := uint64(0)
	if needDepLen > initDepCap {
		newDepCap := initDepCap
		if newDepCap > 0 && newDepCap*2 > needDepLen {
			newDepCap *= 2
		} else {
			newDepCap = needDepLen
		}
		wantDepBacking = memtable.COWAllocationCharge(uint64(newDepCap) * uint64(unsafe.Sizeof(txnhistory.Dependency{})))
	}
	wantSpillTotal := wantDepBacking + spillSlabCost
	if gotDelta != wantSpillTotal {
		t.Fatalf("observed dep charge delta=%d, want exact wantDepBacking(%d)+spillSlab(%d)=%d (sep=%d full=%d)",
			gotDelta, wantDepBacking, spillSlabCost, wantSpillTotal,
			wantDepBacking+separateSpillCost, wantDepBacking+fullSlabCost)
	}

	// Tight COW budget derived strictly from wantSpillTotal (< wantDepBacking +
	// separateSpillCost AND < wantDepBacking + fullSlabCost): spill-only slab
	// MUST succeed while any regression to separate copies or full slab fails!
	remainingHeadroom := func() uint64 {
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

	slack := (separateSpillCost - spillSlabCost) / 2
	if slack > 64 {
		slack = 64
	}
	txTight, err := mgr.nativeJSON.Begin("dep_spill")
	if err != nil {
		t.Fatal(err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(remainingHeadroom() - (wantSpillTotal + slack)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatal(err)
	}
	ownedTight, err := txTight.trackPointDependenciesBatch(txTight.bindings[0].namespace(), txnhistory.PointEffect, ids)
	blocker.Close()
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("tight-budget spill-only dep slab failed (wantSpillTotal=%d slack=%d spill=%d sep=%d full=%d): %v",
			wantSpillTotal, slack, spillSlabCost, separateSpillCost, fullSlabCost, err)
	}
	if len(ownedTight) != len(ids) {
		_ = txTight.Close()
		t.Fatalf("ownedTight len=%d want=%d", len(ownedTight), len(ids))
	}
	if err := txTight.Close(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnTrackDependencyLargeKeyStandalone(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "dep_large")

	tx, err := mgr.nativeJSON.Begin("dep_large")
	if err != nil {
		t.Fatal(err)
	}
	ns := tx.bindings[0].namespace()

	// Fill inlinePrefetchIDs (256 B) and open an active 1024 B depKeySlab with a
	// small 64 B key so 960 B of active slab tail remains.
	if err := tx.trackDependency(ns, txnhistory.PointEffect, bytes.Repeat([]byte{'i'}, 256), nil); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if err := tx.trackDependency(ns, txnhistory.PointEffect, bytes.Repeat([]byte{'s'}, 64), nil); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if len(tx.depKeySlab) != 64 || cap(tx.depKeySlab) != 1024 {
		_ = tx.Close()
		t.Fatalf("unexpected active slab state: len=%d cap=%d", len(tx.depKeySlab), cap(tx.depKeySlab))
	}
	slabPtr := &tx.depKeySlab[0]

	// Repeated 700 B keys (> 1024/2 = 512 B): each fits neither inline nor (after
	// the first if slab were used) should allocate an oversized 1024 B slab, AND
	// once a 700 B key doesn't fit in remaining slab tail (first push remaining tail
	// below 700 B with a 300 B key so 660 B remains), the 700 B key MUST use exact
	// standalone storage (COWAllocationCharge(700) == 1024 B, NOT 2048 B) AND leave
	// the active depKeySlab tail intact for subsequent small keys!
	if err := tx.trackDependency(ns, txnhistory.PointEffect, bytes.Repeat([]byte{'m'}, 300), nil); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	// Now active slab has len=364, cap=1024 (660 B free < 700 B).
	beforeLarge := tx.charge
	key700 := bytes.Repeat([]byte{'L'}, 700)
	if err := tx.trackDependency(ns, txnhistory.PointEffect, key700, nil); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	gotLargeCharge := tx.charge - beforeLarge
	wantExact700 := memtable.COWAllocationCharge(700)
	if gotLargeCharge != wantExact700 {
		_ = tx.Close()
		t.Fatalf("700 B trackDependency charge=%d, want exact %d (slab charge=%d)",
			gotLargeCharge, wantExact700, memtable.COWAllocationCharge(1024))
	}
	// Active depKeySlab tail must be preserved (pointer unchanged) so a subsequent
	// small 64 B key uses it with zero extra COW charge!
	if &tx.depKeySlab[0] != slabPtr {
		_ = tx.Close()
		t.Fatal("700 B standalone dependency clobbered active depKeySlab tail")
	}
	beforeSmall := tx.charge
	if err := tx.trackDependency(ns, txnhistory.PointEffect, bytes.Repeat([]byte{'t'}, 64), nil); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if tx.charge != beforeSmall {
		_ = tx.Close()
		t.Fatalf("small key after standalone 700 B key did not reuse preserved slab tail: charge %d -> %d", beforeSmall, tx.charge)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnInsertRowGrowthExactUnderTightHeadroom(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "row_tight")

	// Find the exact max row count fitting in the 32 KiB COW bucket (314 on
	// amd64) so batch 1 fills its bucket exactly (len=baseN, cap=baseN), and
	// batch 2 (baseN+1) crosses into the 8 KiB-stepped large-object range where
	// BOTH sameChargeCap > baseN+1 (393 > 315) AND doubledRowCharge > exactRowCharge
	// (65,536 > 40,960, penalty = 24,576 B)!
	rowSize := uint64(unsafe.Sizeof(nativeJSONRow{}))
	baseN := int((32 << 10) / rowSize)
	for baseN > 16 && memtable.COWAllocationCharge(uint64(baseN)*rowSize) > 32<<10 {
		baseN--
	}
	needN := baseN + 1
	doubleN := 2 * baseN
	exactRowCharge := memtable.COWAllocationCharge(uint64(needN) * rowSize)
	doubledRowCharge := memtable.COWAllocationCharge(uint64(doubleN) * rowSize)
	if doubledRowCharge <= exactRowCharge {
		t.Skipf("platform rounding makes %d and %d rows equal charge (%d vs %d)", needN, doubleN, exactRowCharge, doubledRowCharge)
	}
	doublingPenalty := doubledRowCharge - exactRowCharge
	wantSameChargeCap := exactRowCharge / rowSize
	for wantSameChargeCap > uint64(needN) && memtable.COWAllocationCharge(wantSameChargeCap*rowSize) > exactRowCharge {
		wantSameChargeCap--
	}

	// Batch 1 primes baseN rows (len=baseN, cap=baseN) and primes stageLeases[0].
	primeIDs := make([][]byte, baseN)
	primeDocs := make([][]byte, baseN)
	for i := 0; i < baseN; i++ {
		primeIDs[i] = []byte(fmt.Sprintf("p-%04d", i))
		primeDocs[i] = []byte(`{"v":1}`)
	}
	// Batch 2 adds row baseN+1 with a 16 KiB document so exact row growth +
	// document copy + WAL payload (~82 KiB) > doubledRowCharge (65,536 B), meaning
	// doubling alone would fit and starve the downstream document copy / WAL payload!
	idNext := []byte("z-next")
	docNext := []byte(`{"v":17,"p":"` + strings.Repeat("x", (16<<10)-15) + `"}`)
	if len(docNext) != 16<<10 {
		t.Fatalf("unexpected docNext len=%d", len(docNext))
	}

	remainingHeadroom := func() uint64 {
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

	// 1. Ample headroom: batch 2 doubles cap baseN -> 2*baseN.
	txFull, err := mgr.nativeJSON.Begin("row_tight")
	if err != nil {
		t.Fatal(err)
	}
	if err := txFull.InsertBatchInto("row_tight", primeIDs, primeDocs); err != nil {
		_ = txFull.Close()
		t.Fatal(err)
	}
	if len(txFull.bindings[0].rows.rows) != baseN || cap(txFull.bindings[0].rows.rows) != baseN {
		_ = txFull.Close()
		t.Fatalf("unexpected primed rows len=%d cap=%d (want %d/%d)",
			len(txFull.bindings[0].rows.rows), cap(txFull.bindings[0].rows.rows), baseN, baseN)
	}
	fullStageBefore := txFull.bindings[0].stageCharge
	fullTxBefore := txFull.charge
	if err := txFull.InsertBatchInto("row_tight", [][]byte{idNext}, [][]byte{docNext}); err != nil {
		_ = txFull.Close()
		t.Fatal(err)
	}
	if gotCap := cap(txFull.bindings[0].rows.rows); gotCap != doubleN {
		_ = txFull.Close()
		t.Fatalf("ample-headroom batch 2 cap=%d, want %d", gotCap, doubleN)
	}
	fullStageDelta := txFull.bindings[0].stageCharge - fullStageBefore
	fullTxDelta := txFull.charge - fullTxBefore
	if err := txFull.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Independently derive the exact-row budget from fullStageDelta - doublingPenalty
	//    so any regression that attempts doubled cap under tight headroom MUST fail!
	exactStageNeed := fullStageDelta - doublingPenalty
	exactNeed := fullTxDelta + exactStageNeed
	if doubledRowCharge >= exactNeed {
		t.Fatalf("test setup invariant: doubledRowCharge(%d) must be < exactNeed(%d) so doubling alone would fit",
			doubledRowCharge, exactNeed)
	}
	slack := doublingPenalty / 4
	if slack > 1024 {
		slack = 1024
	}

	txTight, err := mgr.nativeJSON.Begin("row_tight")
	if err != nil {
		t.Fatal(err)
	}
	if err := txTight.InsertBatchInto("row_tight", primeIDs, primeDocs); err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(remainingHeadroom() - (exactNeed + slack)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatal(err)
	}
	tightStageBefore := txTight.bindings[0].stageCharge
	err = txTight.InsertBatchInto("row_tight", [][]byte{idNext}, [][]byte{docNext})
	blocker.Close()
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("tight-budget exact row growth InsertBatchInto failed (exactNeed=%d slack=%d penalty=%d): %v",
			exactNeed, slack, doublingPenalty, err)
	}
	if gotLen, gotCap := len(txTight.bindings[0].rows.rows), cap(txTight.bindings[0].rows.rows); gotLen != needN || gotCap != int(wantSameChargeCap) {
		_ = txTight.Close()
		t.Fatalf("tight-budget row backing len=%d cap=%d, want %d/%d", gotLen, gotCap, needN, wantSameChargeCap)
	}
	if gotStageDelta := txTight.bindings[0].stageCharge - tightStageBefore; gotStageDelta != exactStageNeed {
		_ = txTight.Close()
		t.Fatalf("tight-budget stageDelta=%d, want exact %d (doubled=%d)", gotStageDelta, exactStageNeed, fullStageDelta)
	}
	if err := txTight.Commit(); err != nil {
		t.Fatalf("tight-budget exact row growth Commit failed: %v", err)
	}

	verify, err := mgr.nativeJSON.Begin("row_tight")
	if err != nil {
		t.Fatal(err)
	}
	gotNext, err := verify.Get(idNext)
	if err != nil || !bytes.Equal(gotNext, docNext) {
		_ = verify.Close()
		t.Fatalf("Get(%q) = (%q, %v), want %q", idNext, gotNext, err, docNext)
	}
	if err := verify.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Intermediate headroom (< 512 KiB, where a 4x+512 KiB multiplier would
	//    reject doubling, yet doubledCharge + downstream fits): MUST double to
	//    cap == doubleN!
	txMid, err := mgr.nativeJSON.Begin("row_tight")
	if err != nil {
		t.Fatal(err)
	}
	midPrimeIDs := make([][]byte, baseN)
	for i := 0; i < baseN; i++ {
		midPrimeIDs[i] = []byte(fmt.Sprintf("m-%04d", i))
	}
	if err := txMid.InsertBatchInto("row_tight", midPrimeIDs, primeDocs); err != nil {
		_ = txMid.Close()
		t.Fatal(err)
	}
	midBlocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txMid.Close()
		t.Fatal(err)
	}
	// Leave 200 KiB (< 512 KiB safety margin, > fullNeed = exactNeed + doublingPenalty).
	if err := midBlocker.Resize(remainingHeadroom() - (200 << 10)); err != nil {
		midBlocker.Close()
		_ = txMid.Close()
		t.Fatal(err)
	}
	err = txMid.InsertBatchInto("row_tight", [][]byte{[]byte("m-next")}, [][]byte{docNext})
	midBlocker.Close()
	if err != nil {
		_ = txMid.Close()
		t.Fatalf("intermediate-headroom (200 KiB) InsertBatchInto failed: %v", err)
	}
	if gotLen, gotCap := len(txMid.bindings[0].rows.rows), cap(txMid.bindings[0].rows.rows); gotLen != needN || gotCap != doubleN {
		_ = txMid.Close()
		t.Fatalf("intermediate-headroom (200 KiB) row backing len=%d cap=%d, want %d/%d", gotLen, gotCap, needN, doubleN)
	}
	if err := txMid.Commit(); err != nil {
		t.Fatalf("intermediate-headroom Commit failed: %v", err)
	}

	// 4. Repeated single-row inserts under sustained COW pressure (below
	//    doubledCharge + downstream): verify the same-charge spare capacity
	//    (wantSameChargeCap > needN) is reused across subsequent single-row
	//    inserts with zero reallocation!
	if wantSameChargeCap > uint64(needN) {
		txReuse, err := mgr.nativeJSON.Begin("row_tight")
		if err != nil {
			t.Fatal(err)
		}
		reusePrimeIDs := make([][]byte, baseN)
		for i := 0; i < baseN; i++ {
			reusePrimeIDs[i] = []byte(fmt.Sprintf("r-%04d", i))
		}
		if err := txReuse.InsertBatchInto("row_tight", reusePrimeIDs, primeDocs); err != nil {
			_ = txReuse.Close()
			t.Fatal(err)
		}
		pressureBlocker, err := budget.AcquireExternal(0)
		if err != nil {
			_ = txReuse.Close()
			t.Fatal(err)
		}
		if err := pressureBlocker.Resize(remainingHeadroom() - (exactNeed + slack)); err != nil {
			pressureBlocker.Close()
			_ = txReuse.Close()
			t.Fatal(err)
		}
		if err := txReuse.InsertBatchInto("row_tight", [][]byte{[]byte("r-next-00")}, [][]byte{docNext}); err != nil {
			pressureBlocker.Close()
			_ = txReuse.Close()
			t.Fatalf("row %d single-row insert under pressure failed: %v", needN, err)
		}
		ptrNext := &txReuse.bindings[0].rows.rows[0]
		capNext := cap(txReuse.bindings[0].rows.rows)
		if capNext != int(wantSameChargeCap) {
			pressureBlocker.Close()
			_ = txReuse.Close()
			t.Fatalf("row %d under pressure cap=%d, want %d", needN, capNext, wantSameChargeCap)
		}
		reuseCount := capNext - needN
		if reuseCount > 8 {
			reuseCount = 8
		}
		for k := 0; k < reuseCount; k++ {
			if err := pressureBlocker.Resize(0); err != nil {
				pressureBlocker.Close()
				_ = txReuse.Close()
				t.Fatal(err)
			}
			if err := pressureBlocker.Resize(remainingHeadroom() - (exactNeed + slack)); err != nil {
				pressureBlocker.Close()
				_ = txReuse.Close()
				t.Fatal(err)
			}
			id := []byte(fmt.Sprintf("r-next-%02d", k+1))
			doc := []byte(fmt.Sprintf(`{"v":%d}`, k+1))
			if err := txReuse.InsertBatchInto("row_tight", [][]byte{id}, [][]byte{doc}); err != nil {
				pressureBlocker.Close()
				_ = txReuse.Close()
				t.Fatalf("extra row %d under pressure failed: %v", k+1, err)
			}
			if cap(txReuse.bindings[0].rows.rows) != capNext || &txReuse.bindings[0].rows.rows[0] != ptrNext {
				pressureBlocker.Close()
				_ = txReuse.Close()
				t.Fatalf("extra row %d unexpectedly reallocated same-charge spare backing: cap=%d (was %d)",
					k+1, cap(txReuse.bindings[0].rows.rows), capNext)
			}
		}
		pressureBlocker.Close()
		if err := txReuse.Commit(); err != nil {
			t.Fatalf("repeated single-row inserts under pressure Commit failed: %v", err)
		}
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnInsertLargeFirstBatchReusesSameChargeBucket(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "large_first")

	const firstN = 32
	rowSize := uint64(unsafe.Sizeof(nativeJSONRow{}))
	exactCharge := memtable.COWAllocationCharge(firstN * rowSize)
	wantCap := exactCharge / rowSize
	for wantCap > firstN && memtable.COWAllocationCharge(wantCap*rowSize) > exactCharge {
		wantCap--
	}
	if wantCap <= firstN {
		t.Skipf("platform rounding leaves no spare same-charge capacity for %d rows", firstN)
	}

	ids := make([][]byte, firstN)
	docs := make([][]byte, firstN)
	for i := 0; i < firstN; i++ {
		ids[i] = []byte(fmt.Sprintf("b-%03d", i))
		docs[i] = []byte(`{"v":1}`)
	}

	tx, err := mgr.nativeJSON.Begin("large_first")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.InsertBatchInto("large_first", ids, docs); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if gotLen, gotCap := len(tx.bindings[0].rows.rows), cap(tx.bindings[0].rows.rows); gotLen != firstN || gotCap != int(wantCap) {
		_ = tx.Close()
		t.Fatalf("first %d-row batch len=%d cap=%d, want %d/%d", firstN, gotLen, gotCap, firstN, wantCap)
	}
	ptrBefore := &tx.bindings[0].rows.rows[0]
	capBefore := cap(tx.bindings[0].rows.rows)
	stageBefore33 := tx.bindings[0].stageCharge
	if err := tx.InsertBatchInto("large_first", [][]byte{[]byte("b-032")}, [][]byte{[]byte(`{"v":2}`)}); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	stageDelta33 := tx.bindings[0].stageCharge - stageBefore33
	if len(tx.bindings[0].rows.rows) != firstN+1 || cap(tx.bindings[0].rows.rows) != capBefore || &tx.bindings[0].rows.rows[0] != ptrBefore {
		_ = tx.Close()
		t.Fatalf("33rd row replaced same-charge backing: len=%d cap=%d (was %d)",
			len(tx.bindings[0].rows.rows), cap(tx.bindings[0].rows.rows), capBefore)
	}
	// Compare 33rd row stageDelta with a 34th row (also within capBefore) to
	// prove zero row-backing allocation charge was added on row 33.
	if wantCap >= firstN+2 {
		stageBefore34 := tx.bindings[0].stageCharge
		if err := tx.InsertBatchInto("large_first", [][]byte{[]byte("b-033")}, [][]byte{[]byte(`{"v":3}`)}); err != nil {
			_ = tx.Close()
			t.Fatal(err)
		}
		stageDelta34 := tx.bindings[0].stageCharge - stageBefore34
		if stageDelta33 != stageDelta34 {
			_ = tx.Close()
			t.Fatalf("33rd row incurred extra stageCharge=%d vs 34th row=%d", stageDelta33, stageDelta34)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnIndexedInsertTightBudgetValidationGrowth(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "base_idx_tight")
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "idx_row_tight",
		Indexes: []IndexDefinition{
			{Name: "idx_s", Field: "s", ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatal(err)
	}

	rowSize := uint64(unsafe.Sizeof(nativeJSONRow{}))
	exact9Charge := memtable.COWAllocationCharge(9 * rowSize)
	doubled16Charge := memtable.COWAllocationCharge(16 * rowSize)
	if doubled16Charge <= exact9Charge {
		t.Skipf("platform rounding makes 9 and 16 rows equal charge (%d vs %d)", exact9Charge, doubled16Charge)
	}
	doublingPenalty := doubled16Charge - exact9Charge
	wantSame9Cap := exact9Charge / rowSize
	for wantSame9Cap > 9 && memtable.COWAllocationCharge(wantSame9Cap*rowSize) > exact9Charge {
		wantSame9Cap--
	}

	// Prime 8 inline rows (len=8, cap=8) with tiny indexed values so validation
	// scratch is small and stageLeases[0] is already primed.
	primeIDs := make([][]byte, 8)
	primeDocs := make([][]byte, 8)
	for i := 0; i < 8; i++ {
		primeIDs[i] = []byte(fmt.Sprintf("i-%02d", i))
		primeDocs[i] = []byte(`{"s":"a"}`)
	}
	// 9th row crosses inlineRows=8 -> heap AND carries a much larger 2 KiB
	// indexed string, forcing prepareValidation to grow g.validationCharge and
	// retainNativeJSONScalarState to allocate new retained scalar state.
	id9 := []byte("i-08")
	doc9 := []byte(`{"s":"` + strings.Repeat("v", 2048) + `"}`)

	remainingHeadroom := func() uint64 {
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

	// Probe exact bytes required for batch 2 (which MUST use wantSame9Cap rather
	// than spending +doublingPenalty on cap=16 before unbounded validation growth).
	txProbe, err := mgr.nativeJSON.Begin("idx_row_tight")
	if err != nil {
		t.Fatal(err)
	}
	if err := txProbe.InsertBatchInto("idx_row_tight", primeIDs, primeDocs); err != nil {
		_ = txProbe.Close()
		t.Fatal(err)
	}
	valBefore := txProbe.bindings[0].validationCharge
	stageBefore := txProbe.bindings[0].stageCharge
	txBefore := txProbe.charge
	if err := txProbe.InsertBatchInto("idx_row_tight", [][]byte{id9}, [][]byte{doc9}); err != nil {
		_ = txProbe.Close()
		t.Fatal(err)
	}
	if gotCap := cap(txProbe.bindings[0].rows.rows); gotCap != int(wantSame9Cap) {
		_ = txProbe.Close()
		t.Fatalf("indexed 9th row cap=%d, want same-charge %d (must not spend extra on doubling)", gotCap, wantSame9Cap)
	}
	valDelta := txProbe.bindings[0].validationCharge - valBefore
	if valDelta == 0 {
		_ = txProbe.Close()
		t.Fatal("test setup invariant: 2 KiB indexed 9th row must grow validationCharge")
	}
	exactTotal := (txProbe.charge - txBefore) + (txProbe.bindings[0].stageCharge - stageBefore) + valDelta
	if err := txProbe.Close(); err != nil {
		t.Fatal(err)
	}

	// Tight COW budget leaving exactTotal + slack (strictly < exactTotal +
	// doublingPenalty): doubling to 16 would have fit before validation ran and
	// starved prepareValidation / retainNativeJSONScalarState!
	slack := doublingPenalty / 4
	if slack > 256 {
		slack = 256
	}
	txTight, err := mgr.nativeJSON.Begin("idx_row_tight")
	if err != nil {
		t.Fatal(err)
	}
	if err := txTight.InsertBatchInto("idx_row_tight", primeIDs, primeDocs); err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txTight.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(remainingHeadroom() - (exactTotal + slack)); err != nil {
		blocker.Close()
		_ = txTight.Close()
		t.Fatal(err)
	}
	err = txTight.InsertBatchInto("idx_row_tight", [][]byte{id9}, [][]byte{doc9})
	blocker.Close()
	if err != nil {
		_ = txTight.Close()
		t.Fatalf("tight-budget indexed InsertBatchInto failed (exactTotal=%d slack=%d penalty=%d valDelta=%d): %v",
			exactTotal, slack, doublingPenalty, valDelta, err)
	}
	if gotLen, gotCap := len(txTight.bindings[0].rows.rows), cap(txTight.bindings[0].rows.rows); gotLen != 9 || gotCap != int(wantSame9Cap) {
		_ = txTight.Close()
		t.Fatalf("tight-budget indexed row backing len=%d cap=%d, want 9/%d", gotLen, gotCap, wantSame9Cap)
	}
	if err := txTight.Commit(); err != nil {
		t.Fatalf("tight-budget indexed Commit failed: %v", err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}

func TestW5CowTxnNativeJSONTxnDeleteBatchLargeDuplicateAndPrecedence(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "del_large")

	const n = 48
	seedIDs := make([][]byte, 2*n)
	seedDocs := make([][]byte, 2*n)
	for i := 0; i < 2*n; i++ {
		seedIDs[i] = []byte(fmt.Sprintf("k-%03d", i))
		seedDocs[i] = []byte(fmt.Sprintf(`{"i":%d}`, i))
	}
	seed, err := mgr.nativeJSON.Begin("del_large")
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.InsertBatch(seedIDs, seedDocs); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	// 1. Late duplicate in >16 unsorted batch returns ErrDuplicateDocumentID.
	dupBatch := make([][]byte, n)
	for i := 0; i < n; i++ {
		dupBatch[i] = seedIDs[n-1-i]
	}
	dupBatch[n-1] = seedIDs[n-1-3] // duplicates index 3
	txDup, err := mgr.nativeJSON.Begin("del_large")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := txDup.DeleteBatch(dupBatch); !errors.Is(err, ErrDuplicateDocumentID) {
		_ = txDup.Close()
		t.Fatalf("late duplicate DeleteBatch err=%v, want %v", err, ErrDuplicateDocumentID)
	}
	if err := txDup.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Empty ID before duplicate returns empty-ID error (not ErrDuplicateDocumentID).
	emptyFirst := make([][]byte, n)
	for i := 0; i < n; i++ {
		emptyFirst[i] = seedIDs[n-1-i]
	}
	emptyFirst[20] = nil
	emptyFirst[35] = emptyFirst[2]
	txEmptyFirst, err := mgr.nativeJSON.Begin("del_large")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := txEmptyFirst.DeleteBatch(emptyFirst); err == nil || errors.Is(err, ErrDuplicateDocumentID) {
		_ = txEmptyFirst.Close()
		t.Fatalf("empty-before-dup DeleteBatch err=%v, want non-nil empty-id error", err)
	}
	if err := txEmptyFirst.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Duplicate before empty ID returns ErrDuplicateDocumentID (not empty-ID error).
	dupFirst := make([][]byte, n)
	for i := 0; i < n; i++ {
		dupFirst[i] = seedIDs[n-1-i]
	}
	dupFirst[20] = dupFirst[2]
	dupFirst[35] = nil
	txDupFirst, err := mgr.nativeJSON.Begin("del_large")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := txDupFirst.DeleteBatch(dupFirst); !errors.Is(err, ErrDuplicateDocumentID) {
		_ = txDupFirst.Close()
		t.Fatalf("dup-before-empty DeleteBatch err=%v, want %v", err, ErrDuplicateDocumentID)
	}
	if err := txDupFirst.Close(); err != nil {
		t.Fatal(err)
	}

	// 4. Distinct >16 unsorted batch (0..n-1 reversed) + distinct >16 ascending
	//    batch (n..2n-1) both delete cleanly and persist after commit.
	revIDs := make([][]byte, n)
	for i := 0; i < n; i++ {
		revIDs[i] = seedIDs[n-1-i]
	}
	txDel, err := mgr.nativeJSON.Begin("del_large")
	if err != nil {
		t.Fatal(err)
	}
	if removed, err := txDel.DeleteBatch(revIDs); err != nil || removed != n {
		_ = txDel.Close()
		t.Fatalf("unsorted DeleteBatch(48) = (%d, %v), want (%d, nil)", removed, err, n)
	}
	if removed, err := txDel.DeleteBatch(seedIDs[n : 2*n]); err != nil || removed != n {
		_ = txDel.Close()
		t.Fatalf("ascending DeleteBatch(48) = (%d, %v), want (%d, nil)", removed, err, n)
	}
	if err := txDel.Commit(); err != nil {
		t.Fatal(err)
	}

	verify, err := mgr.nativeJSON.Begin("del_large")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range seedIDs {
		if _, err := verify.Get(id); !errors.Is(err, tree.ErrKeyNotFound) {
			_ = verify.Close()
			t.Fatalf("deleted key %q Get err=%v, want %v", id, err, tree.ErrKeyNotFound)
		}
	}
	if err := verify.Close(); err != nil {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}
