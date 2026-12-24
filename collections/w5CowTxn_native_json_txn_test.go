package collections

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"treedb.dev/internal/memtable"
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

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("leaked COW stats after close: %+v", st)
	}
}
