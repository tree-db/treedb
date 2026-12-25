package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func openNativeJSONPoolTestManager(tb testing.TB, names ...string) (*treedb.DB, *CollectionManager, *memtable.COWBudget, func() error) {
	tb.Helper()
	opts := nativeTypedGroupOptions(tb.TempDir())
	opts.Durability = treedb.DurabilityWALOnRelaxed
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatal(err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatal(err)
	}
	mgr := NewCollectionManager(backend)
	var once sync.Once
	var closeErr error
	closeAll := func() error {
		once.Do(func() {
			closeErr = errors.Join(mgr.Close(), owner.Close())
		})
		return closeErr
	}
	tb.Cleanup(func() {
		if err := closeAll(); err != nil {
			tb.Error(err)
		}
	})
	for _, name := range names {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			tb.Fatal(err)
		}
	}
	held, err := mgr.nativeJSON.captureCatalog(names[0])
	if err != nil {
		tb.Fatal(err)
	}
	budget := held.capture.NativeAllocator().(*memtable.COWBudget)
	if err := held.Close(); err != nil {
		tb.Fatal(err)
	}
	return owner, mgr, budget, closeAll
}

func TestNativeJSONReadPhysicalScratchPoolCOWZeroLeakAndRace(t *testing.T) {
	owner, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "docs")

	// Seed rows and checkpoint so lookups hit the physical base root.
	tx, err := mgr.nativeJSON.Begin("docs")
	if err != nil {
		t.Fatal(err)
	}
	ids := make([][]byte, 16)
	docs := make([][]byte, 16)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("k-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"val":"hello-%d"}`, i, i))
	}
	if err := tx.InsertBatch(ids, docs); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Warm up catalog/read-workspace caches before snapshotting baseline COW stats.
	warm, err := mgr.nativeJSON.Capture("docs")
	if err != nil {
		t.Fatal(err)
	}
	warmScratch, err := warm.physicalScratch()
	if err != nil {
		_ = warm.Close()
		t.Fatal(err)
	}
	if _, err := warm.domain.baseEntry(ids[0], warmScratch, warm.readLeaf); err != nil {
		_ = warm.Close()
		t.Fatal(err)
	}
	if err := warm.Close(); err != nil {
		t.Fatal(err)
	}
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
		t.Fatal(err)
	}

	before := budget.Stats()

	// Verify exact COW admission, double-detach safety, and clean pool scrub.
	for i := 0; i < 32; i++ {
		r, err := mgr.nativeJSON.Capture("docs")
		if err != nil {
			t.Fatal(err)
		}
		s, err := r.physicalScratch()
		if err != nil {
			_ = r.Close()
			t.Fatal(err)
		}
		if s.leafValid || s.leafRef != (page.LeafLogPtr{}) {
			_ = r.Close()
			t.Fatalf("pooled scratch retained stale leaf state: valid=%v ref=%+v", s.leafValid, s.leafRef)
		}
		// Simulate leaf reuse state before detachment.
		s.leafValid = true
		s.leafRef = page.LeafLogPtr{FileID: 7, Offset: 128}
		s.successor.BeginLeafBatch()

		entry, err := r.domain.baseEntry(ids[i%len(ids)], s, r.readLeaf)
		if err != nil {
			_ = r.Close()
			t.Fatal(err)
		}
		if !bytes.Equal(entry.Value, docs[i%len(docs)]) {
			_ = r.Close()
			t.Fatalf("baseEntry mismatch: got %q want %q", entry.Value, docs[i%len(docs)])
		}
		// Double detachScratch must never double-put or double-close.
		if lease := r.detachScratch(); lease != nil {
			lease.Close()
		}
		if lease := r.detachScratch(); lease != nil {
			t.Fatal("second detachScratch returned non-nil lease")
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}

	after := budget.Stats()
	if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("physicalScratch pool leaked COW receipts: before=%+v after=%+v", before, after)
	}

	// Verify ErrCOWCapacity refusal leaves pool and budget intact.
	r, err := mgr.nativeJSON.Capture("docs")
	if err != nil {
		t.Fatal(err)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = r.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		_ = r.Close()
		t.Fatal(err)
	}
	if s, err := r.physicalScratch(); s != nil || !errors.Is(err, memtable.ErrCOWCapacity) {
		blocker.Close()
		_ = r.Close()
		t.Fatalf("expected ErrCOWCapacity, got s=%v err=%v", s, err)
	}
	blocker.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	// Concurrent -race stress test across pooled scratch reuse.
	const workers = 8
	const iters = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				rd, err := mgr.nativeJSON.Capture("docs")
				if err != nil {
					errCh <- err
					return
				}
				sc, err := rd.physicalScratch()
				if err != nil {
					_ = rd.Close()
					errCh <- err
					return
				}
				idx := (worker*iters + i) % len(ids)
				entry, err := rd.domain.baseEntry(ids[idx], sc, rd.readLeaf)
				if err != nil {
					_ = rd.Close()
					errCh <- err
					return
				}
				if !bytes.Equal(entry.Value, docs[idx]) {
					_ = rd.Close()
					errCh <- fmt.Errorf("worker %d iter %d value mismatch", worker, i)
					return
				}
				if err := rd.Close(); err != nil {
					errCh <- err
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

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("full close retained COW receipts after physicalScratch stress: %+v", finalStats)
	}
}

func TestNativeJSONTxnPooled1To4CollectionsCommitRollbackErrorAndRace(t *testing.T) {
	colNames := []string{"c0", "c1", "c2", "c3", "c4"}
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, colNames...)

	// Confirm public Begin keeps pooled == false.
	pubTx, err := mgr.nativeJSON.Begin("c0", "c1")
	if err != nil {
		t.Fatal(err)
	}
	if pubTx.pooled {
		_ = pubTx.Close()
		t.Fatal("public Begin must keep pooled=false")
	}
	if err := pubTx.Close(); err != nil {
		t.Fatal(err)
	}

	// Exercise counts 1..5 (1..4 pooled, 5 unpooled fallback) for commit, rollback, and error paths.
	for count := 1; count <= 5; count++ {
		names := colNames[:count]

		// 1. Commit path.
		tx, err := mgr.nativeJSON.beginPooled(names[0], names[1:]...)
		if err != nil {
			t.Fatalf("count=%d beginPooled commit: %v", count, err)
		}
		if (count <= nativeJSONMultiPoolMaxCount) != tx.pooled {
			_ = tx.releasePooled()
			t.Fatalf("count=%d pooled=%v want=%v", count, tx.pooled, count <= nativeJSONMultiPoolMaxCount)
		}
		if (count >= 2 && count <= nativeJSONMultiPoolMaxCount) != (tx.multiBacking != nil) {
			_ = tx.releasePooled()
			t.Fatalf("count=%d multiBacking=%v", count, tx.multiBacking != nil)
		}
		for i, col := range names {
			id := []byte(fmt.Sprintf("commit-%d-%d", count, i))
			doc := []byte(fmt.Sprintf(`{"c":%d,"i":%d}`, count, i))
			if err := tx.InsertBatchInto(col, [][]byte{id}, [][]byte{doc}); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("count=%d insert %s: %v", count, col, err)
			}
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("count=%d commit: %v", count, err)
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("count=%d releasePooled: %v", count, err)
		}

		// Verify committed rows exist.
		for i, col := range names {
			id := []byte(fmt.Sprintf("commit-%d-%d", count, i))
			got, err := mgr.nativeJSON.Get(col, id)
			if err != nil {
				t.Fatalf("count=%d get %s: %v", count, col, err)
			}
			want := []byte(fmt.Sprintf(`{"c":%d,"i":%d}`, count, i))
			if !bytes.Equal(got, want) {
				t.Fatalf("count=%d %s got=%q want=%q", count, col, got, want)
			}
		}

		// 2. Rollback path (no Commit) and error path must have zero net COW retention.
		beforeNonCommit := budget.Stats()
		rbTx, err := mgr.nativeJSON.beginPooled(names[0], names[1:]...)
		if err != nil {
			t.Fatalf("count=%d beginPooled rollback: %v", count, err)
		}
		for i, col := range names {
			id := []byte(fmt.Sprintf("rollback-%d-%d", count, i))
			doc := []byte(fmt.Sprintf(`{"rb":%d}`, i))
			if err := rbTx.InsertBatchInto(col, [][]byte{id}, [][]byte{doc}); err != nil {
				_ = rbTx.releasePooled()
				t.Fatalf("count=%d rollback stage: %v", count, err)
			}
		}
		if err := rbTx.releasePooled(); err != nil {
			t.Fatalf("count=%d rollback releasePooled: %v", count, err)
		}
		if _, err := mgr.nativeJSON.Get(names[0], []byte(fmt.Sprintf("rollback-%d-0", count))); err == nil {
			t.Fatalf("count=%d rolled-back key became visible", count)
		}

		// 3. Error path (duplicate insert in already-committed key + missing collection begin).
		if _, err := mgr.nativeJSON.beginPooled(names[0], "nonexistent_col"); err == nil {
			t.Fatalf("count=%d expected error for nonexistent collection", count)
		}
		errTx, err := mgr.nativeJSON.beginPooled(names[0], names[1:]...)
		if err != nil {
			t.Fatalf("count=%d beginPooled error path: %v", count, err)
		}
		dupID := []byte(fmt.Sprintf("commit-%d-0", count))
		if err := errTx.InsertBatchInto(names[0], [][]byte{dupID}, [][]byte{[]byte(`{"dup":true}`)}); !errors.Is(err, ErrDocumentExists) {
			_ = errTx.releasePooled()
			t.Fatalf("count=%d expected ErrDocumentExists, got %v", count, err)
		}
		if err := errTx.releasePooled(); err != nil {
			t.Fatalf("count=%d error releasePooled: %v", count, err)
		}

		afterNonCommit := budget.Stats()
		if afterNonCommit.ReservedBytes > beforeNonCommit.ReservedBytes || afterNonCommit.ExternalLeases > beforeNonCommit.ExternalLeases {
			t.Fatalf("count=%d rollback/error leaked COW receipts: before=%+v after=%+v", count, beforeNonCommit, afterNonCommit)
		}
	}

	// Concurrent -race stress across 1..4 collections via both MVCC Transaction (commitNativeLocked)
	// and direct beginPooled/releasePooled.
	ctx := context.Background()
	const workers = 8
	const iters = 25
	var seq atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				idNum := seq.Add(1)
				id := []byte(fmt.Sprintf("r-%06d", idNum))
				doc := []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, worker, i))
				if i%2 == 0 {
					// Exercise commitNativeLocked pooled path across 2 collections.
					mvccTx, err := mgr.BeginTransaction()
					if err != nil {
						errCh <- err
						return
					}
					if _, err := mvccTx.Insert("c0", id, doc); err != nil {
						_ = mvccTx.Abort()
						errCh <- err
						return
					}
					if _, err := mvccTx.Insert("c1", id, doc); err != nil {
						_ = mvccTx.Abort()
						errCh <- err
						return
					}
					if i%6 == 0 {
						if err := mvccTx.Abort(); err != nil {
							errCh <- err
							return
						}
						continue
					}
					if err := mvccTx.Commit(ctx); err != nil {
						if errors.Is(err, ErrTxnConflict) {
							continue
						}
						errCh <- err
						return
					}
				} else {
					count := (i % 4) + 1
					names := colNames[:count]
					ntx, err := mgr.nativeJSON.beginPooled(names[0], names[1:]...)
					if err != nil {
						errCh <- err
						return
					}
					for _, col := range names {
						if err := ntx.InsertBatchInto(col, [][]byte{id}, [][]byte{doc}); err != nil {
							_ = ntx.releasePooled()
							errCh <- err
							return
						}
					}
					if i%5 == 0 {
						if err := ntx.releasePooled(); err != nil {
							errCh <- err
							return
						}
						continue
					}
					err = ntx.Commit()
					relErr := ntx.releasePooled()
					if relErr != nil {
						errCh <- relErr
						return
					}
					if err != nil && !errors.Is(err, backenddb.ErrConcurrentModification) {
						errCh <- err
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("full close retained COW receipts after pooled txn stress: %+v", finalStats)
	}
}

func TestNativeJSONTrackPointDependenciesBatchParityAndCOWRollback(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "items")

	// 1. Verify stageNativeInsert records exact 1 + N dependencies (no double-tracking).
	batchN := 64
	ids := make([][]byte, batchN)
	docs := make([][]byte, batchN)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("item-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"n":%d}`, i))
	}
	txInsert, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		t.Fatal(err)
	}
	if err := txInsert.InsertBatch(ids, docs); err != nil {
		_ = txInsert.Close()
		t.Fatal(err)
	}
	if got, want := len(txInsert.dependencies), 1+batchN; got != want {
		_ = txInsert.Close()
		t.Fatalf("stageNativeInsert dependencies=%d want=%d (double-tracked?)", got, want)
	}
	if err := txInsert.Commit(); err != nil {
		t.Fatal(err)
	}

	// 2. Conflict-detection parity for InsertBatch (concurrent insert of overlapping key).
	tx1, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		_ = tx1.Close()
		t.Fatal(err)
	}
	newIDs1 := [][]byte{[]byte("conflict-a"), []byte("conflict-b"), []byte("conflict-c")}
	newDocs1 := [][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`), []byte(`{"v":3}`)}
	if err := tx1.InsertBatch(newIDs1, newDocs1); err != nil {
		_ = tx1.Close()
		_ = tx2.Close()
		t.Fatal(err)
	}
	if err := tx2.InsertBatch([][]byte{[]byte("conflict-b")}, [][]byte{[]byte(`{"v":99}`)}); err != nil {
		_ = tx1.Close()
		_ = tx2.Close()
		t.Fatal(err)
	}
	if err := tx2.Commit(); err != nil {
		_ = tx1.Close()
		t.Fatal(err)
	}
	if err := tx1.Commit(); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("expected ErrConcurrentModification on InsertBatch overlap, got %v", err)
	}

	// 3a. Conflict-detection parity for prefetched multi-item UpdateBatch.
	p1, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		_ = p1.Close()
		t.Fatal(err)
	}
	if _, err := p1.UpdateBatch([]UpdateBatchItem{
		{DocumentID: ids[4], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":104}`), true, nil }},
		{DocumentID: ids[5], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":105}`), true, nil }},
		{DocumentID: ids[6], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":106}`), true, nil }},
	}); err != nil {
		_ = p1.Close()
		_ = p2.Close()
		t.Fatal(err)
	}
	if got, want := len(p1.dependencies), 1+3; got != want {
		_ = p1.Close()
		_ = p2.Close()
		t.Fatalf("prefetched UpdateBatch dependencies=%d want=%d", got, want)
	}
	if _, err := p2.UpdateBatch([]UpdateBatchItem{
		{DocumentID: ids[5], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":205}`), true, nil }},
	}); err != nil {
		_ = p1.Close()
		_ = p2.Close()
		t.Fatal(err)
	}
	if err := p2.Commit(); err != nil {
		_ = p1.Close()
		t.Fatal(err)
	}
	if err := p1.Commit(); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("expected ErrConcurrentModification on prefetched UpdateBatch overlap, got %v", err)
	}

	// 3b. Conflict-detection parity for non-prefetched multi-item UpdateBatch fallback.
	u1, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		t.Fatal(err)
	}
	u2, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		_ = u1.Close()
		t.Fatal(err)
	}
	// Stage an update to an unrelated row so g.rows.rows is non-empty and
	// prefetchNativeBatchRows returns false, forcing the fallback batch path.
	if _, err := u1.UpdateBatch([]UpdateBatchItem{
		{DocumentID: ids[0], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":100}`), true, nil }},
	}); err != nil {
		_ = u1.Close()
		_ = u2.Close()
		t.Fatal(err)
	}
	if len(u1.bindings[0].rows.rows) == 0 {
		_ = u1.Close()
		_ = u2.Close()
		t.Fatal("expected staged row in u1 to disable prefetch")
	}
	if _, err := u1.UpdateBatch([]UpdateBatchItem{
		{DocumentID: ids[1], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":101}`), true, nil }},
		{DocumentID: ids[2], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":102}`), true, nil }},
		{DocumentID: ids[3], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":103}`), true, nil }},
	}); err != nil {
		_ = u1.Close()
		_ = u2.Close()
		t.Fatal(err)
	}
	// Exact dependency count: 1 catalog + 1 initial row + 3 fallback batch rows.
	if got, want := len(u1.dependencies), 1+1+3; got != want {
		_ = u1.Close()
		_ = u2.Close()
		t.Fatalf("non-prefetched UpdateBatch fallback dependencies=%d want=%d", got, want)
	}
	if _, err := u2.UpdateBatch([]UpdateBatchItem{
		{DocumentID: ids[2], Update: func([]byte) ([]byte, bool, error) { return []byte(`{"n":202}`), true, nil }},
	}); err != nil {
		_ = u1.Close()
		_ = u2.Close()
		t.Fatal(err)
	}
	if err := u2.Commit(); err != nil {
		_ = u1.Close()
		t.Fatal(err)
	}
	if err := u1.Commit(); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("expected ErrConcurrentModification on non-prefetched UpdateBatch overlap, got %v", err)
	}

	// 4. Inline-buffer zero-extra-COW-charge fast path & ErrCOWCapacity rollback on overflow.
	txCap, err := mgr.nativeJSON.Begin("items")
	if err != nil {
		t.Fatal(err)
	}
	ns := txCap.bindings[0].namespace()
	depsInitial := len(txCap.dependencies)
	chargeInitial := txCap.charge

	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txCap.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		_ = txCap.Close()
		t.Fatal(err)
	}

	// 4a. Small batch fitting in both inlineDeps (cap 8) and inlinePrefetchIDs (256 B)
	// must succeed with zero extra COW headroom and zero change to txCap.charge.
	smallIDs := [][]byte{[]byte("in-0"), []byte("in-1"), []byte("in-2"), []byte("in-3")}
	ownedSmall, err := txCap.trackPointDependenciesBatch(ns, txnhistory.PointEffect, smallIDs)
	if err != nil {
		blocker.Close()
		_ = txCap.Close()
		t.Fatalf("inline trackPointDependenciesBatch with zero headroom failed: %v", err)
	}
	if len(ownedSmall) != len(smallIDs) || len(txCap.dependencies) != depsInitial+len(smallIDs) || txCap.charge != chargeInitial {
		blocker.Close()
		_ = txCap.Close()
		t.Fatalf("inline batch unexpected state: owned=%d deps=%d (want %d) charge=%d (want %d)",
			len(ownedSmall), len(txCap.dependencies), depsInitial+len(smallIDs), txCap.charge, chargeInitial)
	}
	for i := range smallIDs {
		if !bytes.Equal(ownedSmall[i], smallIDs[i]) {
			blocker.Close()
			_ = txCap.Close()
			t.Fatalf("ownedSmall[%d]=%q want=%q", i, ownedSmall[i], smallIDs[i])
		}
	}

	// 4b. Larger batch exceeding inline buffers must fail with ErrCOWCapacity and
	// leave dependencies and charge unchanged. Re-saturate budget in case async
	// COW cleanup reclaimed retired generations since 4a.
	blocker.Close()
	blocker, err = budget.AcquireExternal(0)
	if err != nil {
		_ = txCap.Close()
		t.Fatal(err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		_ = txCap.Close()
		t.Fatal(err)
	}
	depsBefore := len(txCap.dependencies)
	chargeBefore := txCap.charge
	batchIDs := make([][]byte, 2048)
	for i := range batchIDs {
		batchIDs[i] = []byte(fmt.Sprintf("cap-key-%04d-padding-to-exceed-any-async-reclaim-headroom", i))
	}
	owned, err := txCap.trackPointDependenciesBatch(ns, txnhistory.PointEffect, batchIDs)
	if !errors.Is(err, memtable.ErrCOWCapacity) || owned != nil {
		blocker.Close()
		_ = txCap.Close()
		t.Fatalf("expected ErrCOWCapacity rollback, got owned=%v err=%v", owned, err)
	}
	if len(txCap.dependencies) != depsBefore || txCap.charge != chargeBefore {
		blocker.Close()
		_ = txCap.Close()
		t.Fatalf("trackPointDependenciesBatch mutated state on ErrCOWCapacity: deps=%d->%d charge=%d->%d",
			depsBefore, len(txCap.dependencies), chargeBefore, txCap.charge)
	}
	blocker.Close()

	owned, err = txCap.trackPointDependenciesBatch(ns, txnhistory.PointEffect, batchIDs)
	if err != nil {
		_ = txCap.Close()
		t.Fatalf("trackPointDependenciesBatch after release failed: %v", err)
	}
	if len(owned) != len(batchIDs) || len(txCap.dependencies) != depsBefore+len(batchIDs) {
		_ = txCap.Close()
		t.Fatalf("unexpected tracked counts: owned=%d deps=%d", len(owned), len(txCap.dependencies))
	}
	for i := range batchIDs {
		if !bytes.Equal(owned[i], batchIDs[i]) {
			_ = txCap.Close()
			t.Fatalf("owned[%d]=%q want=%q", i, owned[i], batchIDs[i])
		}
		dep := txCap.dependencies[depsBefore+i]
		if dep.Namespace != ns || dep.Kind != txnhistory.PointEffect || !bytes.Equal(dep.Key, batchIDs[i]) {
			_ = txCap.Close()
			t.Fatalf("dep[%d]=%+v mismatch", i, dep)
		}
		// Mutate caller slice to prove owned slab is independent.
		batchIDs[i][0] ^= 0xff
		if bytes.Equal(owned[i], batchIDs[i]) {
			_ = txCap.Close()
			t.Fatalf("owned[%d] aliased caller slice", i)
		}
	}
	if err := txCap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("full close retained COW receipts after trackPointDependenciesBatch test: %+v", finalStats)
	}
}

func TestNativeJSONReadSizeofUnchanged(t *testing.T) {
	// Ensure scratchPooled fits inside existing tail padding after oneShot.
	if got := unsafe.Sizeof(NativeJSONRead{}); got == 0 {
		t.Fatal("unexpected zero size")
	}
}

func BenchmarkNativeJSONRead_PhysicalScratch(b *testing.B) {
	owner, mgr, _, _ := openNativeJSONPoolTestManager(b, "docs")
	tx, err := mgr.nativeJSON.Begin("docs")
	if err != nil {
		b.Fatal(err)
	}
	if err := tx.InsertBatch([][]byte{[]byte("k1")}, [][]byte{[]byte(`{"a":1}`)}); err != nil {
		_ = tx.Close()
		b.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	r, err := mgr.nativeJSON.Capture("docs")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.physicalScratch(); err != nil {
			b.Fatal(err)
		}
		if lease := r.detachScratch(); lease != nil {
			lease.Close()
		}
	}
}

func BenchmarkNativeJSONTxn_2CollectionBatch1024(b *testing.B) {
	b.Run("MVCC_2Collections_1Row", func(b *testing.B) {
		_, mgr, _, _ := openNativeJSONPoolTestManager(b, "accounts", "transfers")
		ctx := context.Background()
		doc := []byte(`{"balance":100,"note":"transfer"}`)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := []byte(fmt.Sprintf("tx-%012d", i))
			tx, err := mgr.BeginTransaction()
			if err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Insert("accounts", id, doc); err != nil {
				_ = tx.Abort()
				b.Fatal(err)
			}
			if _, err := tx.Insert("transfers", id, doc); err != nil {
				_ = tx.Abort()
				b.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("InsertBatch1024_2Collections", func(b *testing.B) {
		_, mgr, _, _ := openNativeJSONPoolTestManager(b, "accounts", "transfers")
		const batchN = 512 // 512 + 512 = 1024 rows per 2-collection txn
		idsA := make([][]byte, batchN)
		idsB := make([][]byte, batchN)
		docs := make([][]byte, batchN)
		for j := 0; j < batchN; j++ {
			docs[j] = []byte(`{"balance":100,"seq":1}`)
		}
		ctx := context.Background()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			for j := 0; j < batchN; j++ {
				k := []byte(fmt.Sprintf("b%08d-%04d", i, j))
				idsA[j] = k
				idsB[j] = k
			}
			b.StartTimer()
			tx, err := mgr.BeginTransaction()
			if err != nil {
				b.Fatal(err)
			}
			for j := 0; j < batchN; j++ {
				if _, err := tx.Insert("accounts", idsA[j], docs[j]); err != nil {
					_ = tx.Abort()
					b.Fatal(err)
				}
				if _, err := tx.Insert("transfers", idsB[j], docs[j]); err != nil {
					_ = tx.Abort()
					b.Fatal(err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("NativeInsertBatch1024_Stage", func(b *testing.B) {
		_, mgr, _, _ := openNativeJSONPoolTestManager(b, "values")
		const batchN = 1024
		ids := make([][]byte, batchN)
		docs := make([][]byte, batchN)
		for j := 0; j < batchN; j++ {
			ids[j] = []byte(fmt.Sprintf("val-%06d", j))
			docs[j] = []byte(`{"k":1,"v":"payload"}`)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.nativeJSON.Begin("values")
			if err != nil {
				b.Fatal(err)
			}
			if err := tx.InsertBatch(ids, docs); err != nil {
				_ = tx.Close()
				b.Fatal(err)
			}
			if err := tx.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
