package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
)

func w8_1411_openNativeManager(t testing.TB, colName string, meta *CollectionMeta) (*treedb.DB, *CollectionManager, *Collection, *memtable.COWBudget) {
	t.Helper()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("open semantic db: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	t.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close mgr: %v", err)
		}
	})
	if meta == nil {
		meta = &CollectionMeta{
			Name: colName,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
			},
		}
	} else if meta.Name == "" {
		meta.Name = colName
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", meta.Name, err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", meta.Name, err)
	}
	var budget *memtable.COWBudget
	if mgr.nativeJSON != nil {
		if scope, capErr := mgr.nativeJSON.captureCatalog(meta.Name); capErr == nil {
			if b, ok := scope.capture.NativeAllocator().(*memtable.COWBudget); ok {
				budget = b
			}
			_ = scope.Close()
		}
	}
	return pubDB, mgr, col, budget
}

func w8_1411_openLegacyManager(t testing.TB, colName string) (*backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close legacy db: %v", err)
		}
	})
	mgr := NewCollectionManager(db)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close legacy mgr: %v", err)
		}
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection legacy(%s): %v", colName, err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection legacy(%s): %v", colName, err)
	}
	return db, mgr, col
}

func w8_1411_makeJSONDoc(id string, val int64) []byte {
	return []byte(fmt.Sprintf(`{"_id":%q,"balance":%d}`, id, val))
}

func w8_1411_makeBSONDoc(t testing.TB, id string, val int64) []byte {
	t.Helper()
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "val", Value: val},
	})
	if err != nil {
		t.Fatalf("marshal bson: %v", err)
	}
	return raw
}

func w8_1411_seedJSONRows(t testing.TB, col *Collection, count int, baseVal int64) ([][]byte, [][]byte) {
	t.Helper()
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("k%06d", i)
		ids[i] = []byte(id)
		docs[i] = w8_1411_makeJSONDoc(id, baseVal+int64(i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch seed(%d): %v", count, err)
	}
	return ids, docs
}

func w8_1411_rebaseDelta(delta int64) TxnReadCommittedRebaseFunc {
	return func(liveDoc []byte) ([]byte, bool, error) {
		var rec struct {
			ID      string `json:"_id"`
			Balance int64  `json:"balance"`
		}
		if err := json.Unmarshal(liveDoc, &rec); err != nil {
			return nil, false, err
		}
		if delta == 0 {
			return nil, false, nil
		}
		rec.Balance += delta
		out, err := json.Marshal(rec)
		if err != nil {
			return nil, false, err
		}
		return out, true, nil
	}
}

func w8_1411_decodeBalance(t testing.TB, raw []byte) int64 {
	t.Helper()
	var rec struct {
		Balance int64 `json:"balance"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("unmarshal %q: %v", string(raw), err)
	}
	return rec.Balance
}

func TestW8_TxnNativeCommitReplaceZeroClosureAndRebaseRetry(t *testing.T) {
	ctx := context.Background()

	t.Run("InterleavedReplaceAndRebaseMerge", func(t *testing.T) {
		_, mgr, col, budget := w8_1411_openNativeManager(t, "accounts", nil)
		ids, _ := w8_1411_seedJSONRows(t, col, 12, 100)

		// Start RC txn, stage interleaved regular replaces (even keys) and
		// rebases (odd keys: some changed, some no-op), plus a concurrent
		// writer on one of the rebased keys to exercise live rebase + two-pointer merge.
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}

		var replaceIDs [][]byte
		var replaceDocs [][]byte
		for i := 0; i < len(ids); i += 2 {
			replaceIDs = append(replaceIDs, ids[i])
			replaceDocs = append(replaceDocs, w8_1411_makeJSONDoc(string(ids[i]), 500+int64(i)))
		}
		replaced, err := tx.ReplaceBatch("accounts", replaceIDs, replaceDocs)
		if err != nil || replaced != len(replaceIDs) {
			t.Fatalf("ReplaceBatch: replaced=%d want=%d err=%v", replaced, len(replaceIDs), err)
		}

		for i := 1; i < len(ids); i += 2 {
			delta := int64(25)
			if i == 3 || i == 7 {
				delta = 0 // no-op rebase
			}
			matched, changed, rErr := tx.StageReadCommittedRebase("accounts", ids[i], w8_1411_rebaseDelta(delta))
			if rErr != nil || !matched || changed != (delta != 0) {
				t.Fatalf("StageReadCommittedRebase(%s): matched=%v changed=%v err=%v", ids[i], matched, changed, rErr)
			}
		}

		// Verify prepareNativeCommitLocked populates direct replaceIDs/replaceDocs
		// and sorted rebaseKeys without closures.
		tx.mu.Lock()
		prep := tx.prepareNativeCommitLocked()
		tx.mu.Unlock()
		if len(prep.batches) != 1 {
			t.Fatalf("expected 1 native batch, got %d", len(prep.batches))
		}
		b := prep.batches[0]
		if len(b.replaceIDs) != len(replaceIDs) || len(b.replaceDocs) != len(replaceIDs) {
			t.Fatalf("expected %d direct replaces, got ids=%d docs=%d", len(replaceIDs), len(b.replaceIDs), len(b.replaceDocs))
		}
		if len(b.rebaseKeys) != 6 {
			t.Fatalf("expected 6 rebase keys, got %d", len(b.rebaseKeys))
		}
		for i := 1; i < len(b.replaceIDs); i++ {
			if bytes.Compare(b.replaceIDs[i-1], b.replaceIDs[i]) >= 0 {
				t.Fatalf("replaceIDs not strictly sorted at %d", i)
			}
		}

		// Concurrent commit bumps k000001 and k000005 by +1000 so tx must rebase live.
		other, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction other: %v", err)
		}
		for _, idx := range []int{1, 5} {
			if ok, err := other.Replace("accounts", ids[idx], w8_1411_makeJSONDoc(string(ids[idx]), 100+int64(idx)+1000)); err != nil || !ok {
				t.Fatalf("other.Replace(%s): ok=%v err=%v", ids[idx], ok, err)
			}
		}
		if err := other.Commit(ctx); err != nil {
			t.Fatalf("other.Commit: %v", err)
		}

		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("tx.Commit: %v", err)
		}

		for i, id := range ids {
			got, err := col.Get(id)
			if err != nil {
				t.Fatalf("col.Get(%s): %v", id, err)
			}
			bal := w8_1411_decodeBalance(t, got)
			var want int64
			switch {
			case i%2 == 0:
				want = 500 + int64(i)
			case i == 3 || i == 7:
				want = 100 + int64(i) // no-op rebase
			case i == 1 || i == 5:
				want = 100 + int64(i) + 1000 + 25 // rebased over concurrent commit
			default:
				want = 100 + int64(i) + 25
			}
			if bal != want {
				t.Fatalf("key %s balance=%d want=%d", id, bal, want)
			}
		}

		if budget != nil {
			// Verify repeated read-only transaction open/refresh/abort after commits
			// leaks zero CollectionReadView / NativeJSONRead external leases.
			leaseBefore := budget.Stats()
			for i := 0; i < 8; i++ {
				rtx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					t.Fatalf("BeginTransaction read check: %v", err)
				}
				if _, err := rtx.Get("accounts", ids[0]); err != nil {
					_ = rtx.Abort()
					t.Fatalf("rtx.Get: %v", err)
				}
				if err := rtx.RefreshSnapshot(); err != nil {
					_ = rtx.Abort()
					t.Fatalf("rtx.RefreshSnapshot: %v", err)
				}
				if err := rtx.Abort(); err != nil {
					t.Fatalf("rtx.Abort: %v", err)
				}
			}
			leaseAfter := budget.Stats()
			if leaseAfter.ExternalLeases > leaseBefore.ExternalLeases || leaseAfter.ReservedBytes > leaseBefore.ReservedBytes {
				t.Fatalf("ExternalLeases leaked: before=%+v after=%+v", leaseBefore, leaseAfter)
			}
		}
	})

	t.Run("ProjectedRefusalRetryPreservesPrepBatches", func(t *testing.T) {
		opts := treedb.OptionsForBenchmark(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.COWMemtableLimits.MaxGenerationBytes = 8 << 20
		opts.IndexOuterLeavesInValueLog = true
		opts.IndexInternalBaseDelta = false
		opts.BackgroundIndexVacuumInterval = -1

		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "accounts"}); err != nil {
			t.Fatalf("CreateCollection accounts: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
			t.Fatalf("CreateCollection transfers: %v", err)
		}
		colAcct, err := mgr.OpenCollection("accounts")
		if err != nil {
			t.Fatalf("OpenCollection accounts: %v", err)
		}
		acctIDs, _ := w8_1411_seedJSONRows(t, colAcct, 32, 1000)

		payload := strings.Repeat("x", 2048)
		const (
			numBatches = 48
			batchRows  = 64
		)
		for b := 0; b < numBatches; b++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("batch %d begin: %v", b, err)
			}
			// Mix ReplaceBatch + StageReadCommittedRebase + InsertBatch so every
			// projected-generation rollover retry replays replaceBatchInto cleanly.
			idx1 := (b * 2) % len(acctIDs)
			idx2 := (b*2 + 1) % len(acctIDs)
			idxRebase := (b*2 + 2) % len(acctIDs)
			rIDs := [][]byte{acctIDs[idx1], acctIDs[idx2]}
			rDocs := [][]byte{
				w8_1411_makeJSONDoc(string(acctIDs[idx1]), int64(2000+b)),
				w8_1411_makeJSONDoc(string(acctIDs[idx2]), int64(3000+b)),
			}
			if n, err := tx.ReplaceBatch("accounts", rIDs, rDocs); err != nil || n != 2 {
				t.Fatalf("batch %d ReplaceBatch: n=%d err=%v", b, n, err)
			}
			if matched, changed, err := tx.StageReadCommittedRebase("accounts", acctIDs[idxRebase], w8_1411_rebaseDelta(1)); err != nil || !matched || !changed {
				t.Fatalf("batch %d rebase: matched=%v changed=%v err=%v", b, matched, changed, err)
			}

			tIDs := make([][]byte, batchRows)
			tDocs := make([][]byte, batchRows)
			for r := 0; r < batchRows; r++ {
				id := b*batchRows + r
				tIDs[r] = []byte(fmt.Sprintf("t%08d", id))
				tDocs[r] = []byte(fmt.Sprintf(`{"_id":"t%08d","pad":"%s"}`, id, payload))
			}
			if err := tx.InsertBatch("transfers", tIDs, tDocs); err != nil {
				t.Fatalf("batch %d InsertBatch: %v", b, err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("batch %d Commit failed: %v", b, err)
			}
		}

		stats := owner.Stats()
		if stats["treedb.cache.cow.rollovers_total"] == "" || stats["treedb.cache.cow.rollovers_total"] == "0" {
			t.Fatalf("expected COW rollover during projected retry test, got rollovers_total=%q", stats["treedb.cache.cow.rollovers_total"])
		}
	})

	t.Run("EmptyReplacementDocCommitParity", func(t *testing.T) {
		_, mgr, col, _ := w8_1411_openNativeManager(t, "items", nil)
		ids, _ := w8_1411_seedJSONRows(t, col, 2, 10)

		// Staging empty doc via ReplaceBatch succeeds, and overwriting with a
		// valid doc before Commit succeeds.
		txOK, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		if n, err := txOK.ReplaceBatch("items", [][]byte{ids[0]}, [][]byte{{}}); err != nil || n != 1 {
			t.Fatalf("ReplaceBatch empty doc: n=%d err=%v", n, err)
		}
		gotStaged, err := txOK.Get("items", ids[0])
		if err != nil || len(gotStaged) != 0 {
			t.Fatalf("RYOW empty doc: got=%q err=%v", gotStaged, err)
		}
		if n, err := txOK.ReplaceBatch("items", [][]byte{ids[0]}, [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 99)}); err != nil || n != 1 {
			t.Fatalf("ReplaceBatch overwrite: n=%d err=%v", n, err)
		}
		if err := txOK.Commit(ctx); err != nil {
			t.Fatalf("txOK.Commit: %v", err)
		}

		// Committing an empty replacement doc on native backend rejects cleanly
		// matching UpdateBatchInto.
		txEmpty, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction empty: %v", err)
		}
		if n, err := txEmpty.ReplaceBatch("items", [][]byte{ids[1]}, [][]byte{{}}); err != nil || n != 1 {
			t.Fatalf("ReplaceBatch empty stage: n=%d err=%v", n, err)
		}
		if err := txEmpty.Commit(ctx); err == nil || !strings.Contains(err.Error(), "changed replacement document cannot be empty") {
			t.Fatalf("expected empty replacement doc commit error, got %v", err)
		}
	})
}

func TestW8_TxnPooledReadViewLifecycleAndRace(t *testing.T) {
	ctx := context.Background()

	t.Run("NativeLifecycleAndLeaseAccounting", func(t *testing.T) {
		_, mgr, col, budget := w8_1411_openNativeManager(t, "c1", nil)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "c2"}); err != nil {
			t.Fatalf("CreateCollection c2: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "c_drop"}); err != nil {
			t.Fatalf("CreateCollection c_drop: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "c_overlay",
			Options: CollectionOptions{
				DocumentFormat:                   DocumentFormatJSON,
				BufferedIndexedWrites:            true,
				BufferedIndexedOverlayRoots:      true,
				BufferedIndexedWriteMaxDocuments: 1,
				BufferedIndexedWriteMaxRootRuns:  1,
				DisableBufferedIndexedAsyncFlush: true,
			},
			Indexes: []IndexDefinition{
				{Name: "tag_idx", Field: "tag", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection c_overlay: %v", err)
		}
		ids, _ := w8_1411_seedJSONRows(t, col, 8, 100)

		// Snapshot baseline before non-committing pooled-view lifecycle paths
		// (ensureCollectionLocked, RefreshSnapshot, Savepoint/RollbackToSavepoint,
		// StageDropCollection, ClearCollectionForCommit, ensureCollectionLocked error).
		var beforeStats struct {
			leases   int
			reserved uint64
		}
		if budget != nil {
			s := budget.Stats()
			beforeStats.leases = s.ExternalLeases
			beforeStats.reserved = s.ReservedBytes
		}

		// 1. Ensure pooled view on ensureCollectionLocked + RefreshSnapshot (same cut) + Abort.
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		if _, err := tx.Get("c1", ids[0]); err != nil {
			t.Fatalf("tx.Get c1: %v", err)
		}
		if _, err := tx.Get("c2", []byte("missing")); err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
			t.Fatalf("tx.Get c2: %v", err)
		}
		tx.mu.Lock()
		if !tx.collectionState("c1").view.pooled || !tx.collectionState("c2").view.pooled {
			tx.mu.Unlock()
			t.Fatalf("expected pooled CollectionReadView in native transaction")
		}
		tx.mu.Unlock()
		if err := tx.RefreshSnapshot(); err != nil {
			t.Fatalf("RefreshSnapshot same cut: %v", err)
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("tx.Abort: %v", err)
		}

		// 2. Savepoint + uncommitted StageCreateCollection + RollbackToSavepoint + StageDropCollection + ClearCollectionForCommit + Abort.
		txSP, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction txSP: %v", err)
		}
		if _, err := txSP.Get("c1", ids[1]); err != nil {
			t.Fatalf("txSP.Get: %v", err)
		}
		if err := txSP.Savepoint("sp1"); err != nil {
			t.Fatalf("Savepoint: %v", err)
		}
		if err := txSP.StageCreateCollection(CollectionMeta{Name: "c_ephemeral"}); err != nil {
			t.Fatalf("txSP.StageCreateCollection: %v", err)
		}
		if err := txSP.StageDropCollection("c2"); err != nil {
			t.Fatalf("txSP.StageDropCollection: %v", err)
		}
		if err := txSP.RollbackToSavepoint("sp1"); err != nil {
			t.Fatalf("RollbackToSavepoint: %v", err)
		}
		txSP.ClearCollectionForCommit("c1")
		if err := txSP.Abort(); err != nil {
			t.Fatalf("txSP.Abort: %v", err)
		}

		// 3. ensureCollectionLocked error path (unsupported buffered indexed overlay roots).
		txErr, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction txErr: %v", err)
		}
		if _, err := txErr.Get("c_overlay", []byte("x")); !errors.Is(err, ErrTxnUnsupportedSchema) {
			t.Fatalf("expected ErrTxnUnsupportedSchema, got %v", err)
		}
		if err := txErr.Abort(); err != nil {
			t.Fatalf("txErr.Abort: %v", err)
		}

		if budget != nil {
			after := budget.Stats()
			if after.ExternalLeases > beforeStats.leases || after.ReservedBytes > beforeStats.reserved {
				t.Fatalf("pooled view leaked leases across non-committing lifecycle paths: before={leases:%d reserved:%d} after={leases:%d reserved:%d}",
					beforeStats.leases, beforeStats.reserved, after.ExternalLeases, after.ReservedBytes)
			}
		}

		// 4. RefreshSnapshot across a live write (new cut) + Commit.
		txCommit, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction txCommit: %v", err)
		}
		if _, err := txCommit.Get("c1", ids[0]); err != nil {
			t.Fatalf("txCommit.Get: %v", err)
		}
		if _, err := col.Replace(ids[0], w8_1411_makeJSONDoc(string(ids[0]), 999)); err != nil {
			t.Fatalf("col.Replace: %v", err)
		}
		if err := txCommit.RefreshSnapshot(); err != nil {
			t.Fatalf("RefreshSnapshot new cut: %v", err)
		}
		txCommit.mu.Lock()
		if !txCommit.collectionState("c1").view.pooled {
			txCommit.mu.Unlock()
			t.Fatalf("expected pooled CollectionReadView after RefreshSnapshot")
		}
		txCommit.mu.Unlock()
		got, err := txCommit.Get("c1", ids[0])
		if err != nil || w8_1411_decodeBalance(t, got) != 999 {
			t.Fatalf("post-refresh Get: got=%q err=%v", got, err)
		}
		if err := txCommit.Commit(ctx); err != nil {
			t.Fatalf("txCommit.Commit: %v", err)
		}

		// 5. RefreshSnapshot when a touched collection was concurrently dropped
		// (exercises view == nil path in refreshSnapshotLocked) + Abort.
		txDrop, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction txDrop: %v", err)
		}
		if _, err := txDrop.Get("c_drop", []byte("k")); err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
			t.Fatalf("txDrop.Get: %v", err)
		}
		if _, err := mgr.DropCollection("c_drop"); err != nil {
			t.Fatalf("DropCollection c_drop: %v", err)
		}
		if err := txDrop.RefreshSnapshot(); err != nil {
			t.Fatalf("txDrop.RefreshSnapshot after drop: %v", err)
		}
		if err := txDrop.Abort(); err != nil {
			t.Fatalf("txDrop.Abort: %v", err)
		}
	})

	t.Run("LegacyUnpooledViewClosesCleanly", func(t *testing.T) {
		_, mgr, col := w8_1411_openLegacyManager(t, "legacy_items")
		ids, _ := w8_1411_seedJSONRows(t, col, 4, 10)

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction legacy: %v", err)
		}
		if _, err := tx.Get("legacy_items", ids[0]); err != nil {
			t.Fatalf("legacy tx.Get: %v", err)
		}
		tx.mu.Lock()
		if tx.collectionState("legacy_items").view.pooled {
			tx.mu.Unlock()
			t.Fatalf("expected legacy view.pooled == false")
		}
		tx.mu.Unlock()
		if err := tx.RefreshSnapshot(); err != nil {
			t.Fatalf("legacy RefreshSnapshot: %v", err)
		}
		if n, err := tx.ReplaceBatch("legacy_items", ids[:2], [][]byte{
			w8_1411_makeJSONDoc(string(ids[0]), 42),
			w8_1411_makeJSONDoc(string(ids[1]), 43),
		}); err != nil || n != 2 {
			t.Fatalf("legacy ReplaceBatch: n=%d err=%v", n, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("legacy Commit: %v", err)
		}
		got, err := col.Get(ids[0])
		if err != nil || w8_1411_decodeBalance(t, got) != 42 {
			t.Fatalf("legacy post-commit Get: got=%q err=%v", got, err)
		}
	})

	t.Run("ConcurrentTransactionsRaceAndLeases", func(t *testing.T) {
		_, mgr, col, budget := w8_1411_openNativeManager(t, "race_items", nil)
		const numWorkers = 12
		const keysPerWorker = 4
		ids, _ := w8_1411_seedJSONRows(t, col, numWorkers*keysPerWorker, 1)
		// Phase 1: pure concurrent pooled-view open/refresh/abort stress (zero
		// writes) must return ExternalLeases and ReservedBytes to exact baseline.
		var beforeReadLeases int
		var beforeReadReserved uint64
		if budget != nil {
			s := budget.Stats()
			beforeReadLeases = s.ExternalLeases
			beforeReadReserved = s.ReservedBytes
		}
		var readWG sync.WaitGroup
		readErrCh := make(chan error, numWorkers)
		for w := 0; w < numWorkers; w++ {
			readWG.Add(1)
			go func(worker int) {
				defer readWG.Done()
				myID := ids[worker*keysPerWorker]
				for iter := 0; iter < 20; iter++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						readErrCh <- err
						return
					}
					if _, err := tx.Get("race_items", myID); err != nil {
						_ = tx.Abort()
						readErrCh <- err
						return
					}
					if err := tx.RefreshSnapshot(); err != nil {
						_ = tx.Abort()
						readErrCh <- err
						return
					}
					if err := tx.Abort(); err != nil {
						readErrCh <- err
						return
					}
				}
			}(w)
		}
		readWG.Wait()
		close(readErrCh)
		for err := range readErrCh {
			t.Fatalf("concurrent read worker error: %v", err)
		}
		if budget != nil {
			after := budget.Stats()
			if after.ExternalLeases > beforeReadLeases || after.ReservedBytes > beforeReadReserved {
				t.Fatalf("pooled view leaked leases under concurrent read/refresh/abort: before={leases:%d reserved:%d} after={leases:%d reserved:%d}",
					beforeReadLeases, beforeReadReserved, after.ExternalLeases, after.ReservedBytes)
			}
		}

		// Phase 2: concurrent read/refresh/ReplaceBatch/Commit+Abort stress under -race.
		var wg sync.WaitGroup
		errCh := make(chan error, numWorkers)
		for w := 0; w < numWorkers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				myIDs := ids[worker*keysPerWorker : (worker+1)*keysPerWorker]
				for iter := 0; iter < 15; iter++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						errCh <- err
						return
					}
					if _, err := tx.Get("race_items", myIDs[0]); err != nil {
						_ = tx.Abort()
						errCh <- err
						return
					}
					if err := tx.RefreshSnapshot(); err != nil {
						_ = tx.Abort()
						errCh <- err
						return
					}
					docs := make([][]byte, len(myIDs))
					for j, id := range myIDs {
						docs[j] = w8_1411_makeJSONDoc(string(id), int64(worker*1000+iter*10+j))
					}
					n, err := tx.ReplaceBatch("race_items", myIDs, docs)
					if err != nil || n != len(myIDs) {
						_ = tx.Abort()
						errCh <- fmt.Errorf("worker %d iter %d ReplaceBatch n=%d err=%v", worker, iter, n, err)
						return
					}
					if iter%3 == 0 {
						if err := tx.Abort(); err != nil {
							errCh <- err
							return
						}
					} else if err := tx.Commit(ctx); err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent worker error: %v", err)
		}
	})
}

func TestW8_TxnReplaceBatchParityAndRollback(t *testing.T) {
	ctx := context.Background()

	t.Run("ParityMissingEmptyDuplicateAndReadTracking", func(t *testing.T) {
		_, mgrBatch, colBatch, _ := w8_1411_openNativeManager(t, "items", nil)
		_, mgrLoop, colLoop, _ := w8_1411_openNativeManager(t, "items", nil)
		ids, _ := w8_1411_seedJSONRows(t, colBatch, 6, 100)
		_, _ = w8_1411_seedJSONRows(t, colLoop, 6, 100)

		// Unsorted mix: existing, missing, duplicate existing (last write wins),
		// duplicate missing, and empty doc overwritten later by valid doc + empty doc left staged.
		batchIDs := [][]byte{
			ids[4],
			[]byte("missing_a"),
			ids[1],
			ids[4], // duplicate existing -> last write wins
			[]byte("missing_a"),
			ids[2],
			ids[0],
			ids[2], // duplicate existing -> last write wins (overwrites empty doc)
		}
		batchDocs := [][]byte{
			w8_1411_makeJSONDoc(string(ids[4]), 401),
			w8_1411_makeJSONDoc("missing_a", 999),
			[]byte{}, // empty doc allowed identically to Replace
			w8_1411_makeJSONDoc(string(ids[4]), 402),
			w8_1411_makeJSONDoc("missing_a", 998),
			nil, // nil treated as empty doc identically to Replace
			w8_1411_makeJSONDoc(string(ids[0]), 1001),
			w8_1411_makeJSONDoc(string(ids[2]), 2002),
		}

		txB, err := mgrBatch.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
		if err != nil {
			t.Fatalf("BeginTransaction batch: %v", err)
		}
		defer func() { _ = txB.Abort() }()
		txL, err := mgrLoop.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
		if err != nil {
			t.Fatalf("BeginTransaction loop: %v", err)
		}
		defer func() { _ = txL.Abort() }()

		gotBatchCount, err := txB.ReplaceBatch("items", batchIDs, batchDocs)
		if err != nil {
			t.Fatalf("ReplaceBatch: %v", err)
		}
		gotLoopCount := 0
		for i := range batchIDs {
			ok, rErr := txL.Replace("items", batchIDs[i], batchDocs[i])
			if rErr != nil {
				t.Fatalf("Replace[%d]: %v", i, rErr)
			}
			if ok {
				gotLoopCount++
			}
		}
		if gotBatchCount != gotLoopCount {
			t.Fatalf("replacedCount mismatch: batch=%d loop=%d", gotBatchCount, gotLoopCount)
		}

		// Compare reads, writes, and snapBaseline maps identically!
		txB.mu.Lock()
		txL.mu.Lock()
		stB := txB.collectionState("items")
		stL := txL.collectionState("items")
		if len(stB.reads) != len(stL.reads) {
			t.Fatalf("reads len mismatch: batch=%d loop=%d", len(stB.reads), len(stL.reads))
		}
		for k := range stL.reads {
			if _, ok := stB.reads[k]; !ok {
				t.Fatalf("missing read-set key %q in ReplaceBatch", k)
			}
		}
		if _, ok := stB.reads["missing_a"]; !ok {
			t.Fatalf("expected missing key to be recorded in st.reads under Serializable")
		}
		if stB.staged.writesLen() != stL.staged.writesLen() {
			t.Fatalf("writes len mismatch: batch=%d loop=%d", stB.staged.writesLen(), stL.staged.writesLen())
		}
		stL.staged.forEachWrite(func(k string, wL txnStagedWrite) bool {
			wB, ok := stB.staged.getWriteString(k)
			if !ok {
				t.Fatalf("missing staged write %q in ReplaceBatch", k)
			}
			if wB.op != wL.op || wB.changeOp != wL.changeOp || !bytes.Equal(wB.docID, wL.docID) || !bytes.Equal(wB.document, wL.document) {
				t.Fatalf("staged write mismatch for %q: batch=%+v loop=%+v", k, wB, wL)
			}
			if wB.document == nil {
				t.Fatalf("expected non-nil empty slice for %q", k)
			}
			return true
		})
		if stB.staged.baselinesLen() != stL.staged.baselinesLen() {
			t.Fatalf("snapBaseline len mismatch: batch=%d loop=%d", stB.staged.baselinesLen(), stL.staged.baselinesLen())
		}
		stL.staged.forEachBaseline(func(k string, bL txnSnapBaseline) bool {
			bB, ok := stB.staged.getBaselineString(k)
			if !ok {
				t.Fatalf("missing snapBaseline %q in ReplaceBatch", k)
			}
			if bB.existed != bL.existed || !bytes.Equal(bB.doc, bL.doc) {
				t.Fatalf("snapBaseline mismatch for %q: batch=%+v loop=%+v", k, bB, bL)
			}
			return true
		})
		txL.mu.Unlock()
		txB.mu.Unlock()
	})

	t.Run("StagedOpsRebaseOverwriteLockedCacheAndSavepoint", func(t *testing.T) {
		_, mgr, col, _ := w8_1411_openNativeManager(t, "items", nil)
		ids, _ := w8_1411_seedJSONRows(t, col, 20, 100)

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}

		// 1. Start tx BEFORE a concurrent commit updates lockIDs so
		// LockKeysForReadCommittedRefreshBatch triggers the RC refresh path
		// (exercising tightened docChunk allocation AND lockedReadCache population).
		lockIDs := ids[:16]
		concurrentTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction concurrent: %v", err)
		}
		updatedDocs := make([][]byte, len(lockIDs))
		for i, id := range lockIDs {
			updatedDocs[i] = w8_1411_makeJSONDoc(string(id), 200+int64(i))
		}
		if n, err := concurrentTx.ReplaceBatch("items", lockIDs, updatedDocs); err != nil || n != len(lockIDs) {
			t.Fatalf("concurrentTx.ReplaceBatch: n=%d err=%v", n, err)
		}
		if err := concurrentTx.Commit(ctx); err != nil {
			t.Fatalf("concurrentTx.Commit: %v", err)
		}

		entries, anyRefreshed, err := tx.LockKeysForReadCommittedRefreshBatch(ctx, "items", lockIDs, RowLockModeUpdate, false, false, nil)
		if err != nil || len(entries) != 16 || !anyRefreshed {
			t.Fatalf("LockKeysForReadCommittedRefreshBatch: len=%d anyRefreshed=%v err=%v", len(entries), anyRefreshed, err)
		}
		tx.mu.Lock()
		st := tx.collectionState("items")
		if len(st.lockedReadCache) < 1 {
			tx.mu.Unlock()
			t.Fatalf("expected at least 1 lockedReadCache entry from RC refresh, got %d", len(st.lockedReadCache))
		}
		if b, _ := st.staged.getBaselineBytes(lockIDs[0]); cap(b.doc) >= txnInsertBatchDocChunkBytes {
			tx.mu.Unlock()
			t.Fatalf("expected tightened docChunk cap < %d for 16 small docs, got cap=%d", txnInsertBatchDocChunkBytes, cap(b.doc))
		}
		tx.mu.Unlock()
		// Populate lockedReadCache for remaining locked rows (matching SQL SELECT ... FOR UPDATE).
		for i := 1; i < len(lockIDs); i++ {
			tx.RecordLockedReadDoc("items", lockIDs[i], updatedDocs[i])
		}
		tx.mu.Lock()
		if len(st.lockedReadCache) != 16 {
			tx.mu.Unlock()
			t.Fatalf("expected 16 lockedReadCache entries after RecordLockedReadDoc, got %d", len(st.lockedReadCache))
		}
		tx.mu.Unlock()

		// 2. Stage an Insert, a Delete, and a Rebase before ReplaceBatch.
		newID := []byte("k_new_staged")
		if _, err := tx.Insert("items", newID, w8_1411_makeJSONDoc("k_new_staged", 1)); err != nil {
			t.Fatalf("tx.Insert: %v", err)
		}
		if _, err := tx.Delete("items", ids[16]); err != nil {
			t.Fatalf("tx.Delete: %v", err)
		}
		if matched, changed, err := tx.StageReadCommittedRebase("items", ids[17], w8_1411_rebaseDelta(50)); err != nil || !matched || !changed {
			t.Fatalf("StageReadCommittedRebase: matched=%v changed=%v err=%v", matched, changed, err)
		}

		tx.mu.Lock()
		seqBefore := tx.rebaseSetSeq
		tx.mu.Unlock()

		if err := tx.Savepoint("before_replace_batch"); err != nil {
			t.Fatalf("Savepoint: %v", err)
		}

		// ReplaceBatch across: locked rows (ids[0..3]), staged Insert (newID),
		// staged Delete (ids[16] -> skipped), staged Rebase (ids[17] -> cleared),
		// and untouched row (ids[18]).
		rbIDs := [][]byte{ids[0], ids[1], ids[2], ids[3], newID, ids[16], ids[17], ids[18]}
		rbDocs := [][]byte{
			w8_1411_makeJSONDoc(string(ids[0]), 700),
			w8_1411_makeJSONDoc(string(ids[1]), 701),
			w8_1411_makeJSONDoc(string(ids[2]), 702),
			w8_1411_makeJSONDoc(string(ids[3]), 703),
			w8_1411_makeJSONDoc(string(newID), 704),
			w8_1411_makeJSONDoc(string(ids[16]), 999), // should be skipped (deleted)
			w8_1411_makeJSONDoc(string(ids[17]), 705), // overwrites rebase
			w8_1411_makeJSONDoc(string(ids[18]), 706),
		}
		replaced, err := tx.ReplaceBatch("items", rbIDs, rbDocs)
		if err != nil {
			t.Fatalf("ReplaceBatch: %v", err)
		}
		if replaced != 7 {
			t.Fatalf("expected replaced=7 (1 deleted skipped), got %d", replaced)
		}

		tx.mu.Lock()
		if tx.rebaseSetSeq <= seqBefore {
			tx.mu.Unlock()
			t.Fatalf("expected tx.rebaseSetSeq to increment when overwriting staged rebase")
		}
		if _, stillRebase := st.rebases[string(ids[17])]; stillRebase {
			tx.mu.Unlock()
			t.Fatalf("expected st.rebases[%s] to be cleared by ReplaceBatch", ids[17])
		}
		for _, id := range ids[:4] {
			if _, stillCached := st.lockedReadCache[string(id)]; stillCached {
				tx.mu.Unlock()
				t.Fatalf("expected lockedReadCache[%s] invalidated after ReplaceBatch", id)
			}
		}
		tx.mu.Unlock()

		// Savepoint rollback restores pre-ReplaceBatch state (including rebase on ids[17]).
		if err := tx.RollbackToSavepoint("before_replace_batch"); err != nil {
			t.Fatalf("RollbackToSavepoint: %v", err)
		}
		got0, err := tx.Get("items", ids[0])
		if err != nil || w8_1411_decodeBalance(t, got0) != 200 {
			t.Fatalf("after savepoint rollback ids[0]=%q err=%v", got0, err)
		}
		tx.mu.Lock()
		if _, restoredRebase := st.rebases[string(ids[17])]; !restoredRebase {
			tx.mu.Unlock()
			t.Fatalf("expected savepoint rollback to restore rebase on %s", ids[17])
		}
		tx.mu.Unlock()

		// Re-apply ReplaceBatch and commit.
		replaced, err = tx.ReplaceBatch("items", rbIDs, rbDocs)
		if err != nil || replaced != 7 {
			t.Fatalf("second ReplaceBatch: replaced=%d err=%v", replaced, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("tx.Commit: %v", err)
		}

		// Verify final committed state.
		for _, tc := range []struct {
			id   []byte
			want int64
		}{
			{ids[0], 700},
			{ids[3], 703},
			{newID, 704},
			{ids[17], 705}, // explicit ReplaceBatch won over overwritten rebase
			{ids[18], 706},
		} {
			got, err := col.Get(tc.id)
			if err != nil || w8_1411_decodeBalance(t, got) != tc.want {
				t.Fatalf("committed %s: got=%q want=%d err=%v", tc.id, got, tc.want, err)
			}
		}
		if got, err := col.Get(ids[16]); err != nil || got != nil {
			t.Fatalf("expected deleted key %s to remain absent, got=%q err=%v", ids[16], got, err)
		}
	})

	t.Run("ValidationAtomicityOwnershipAndConflict", func(t *testing.T) {
		_, mgr, col, _ := w8_1411_openNativeManager(t, "items", nil)
		ids, _ := w8_1411_seedJSONRows(t, col, 4, 10)

		// Nil txn.
		var nilTx *Transaction
		if n, err := nilTx.ReplaceBatch("items", ids[:1], [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 1)}); !errors.Is(err, ErrTxnClosed) || n != 0 {
			t.Fatalf("nil tx: n=%d err=%v", n, err)
		}

		// Read-only txn.
		roTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTransaction ro: %v", err)
		}
		if n, err := roTx.ReplaceBatch("items", ids[:1], [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 1)}); !errors.Is(err, ErrTxnReadOnly) || n != 0 {
			t.Fatalf("ro tx: n=%d err=%v", n, err)
		}
		_ = roTx.Abort()

		// Pre-validation errors must NOT mutate st.writes / st.reads / st.snapBaseline.
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		if n, err := tx.ReplaceBatch("items", ids[:2], [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 1)}); err == nil || n != 0 {
			t.Fatalf("expected length mismatch error, got n=%d err=%v", n, err)
		}
		if n, err := tx.ReplaceBatch("items", [][]byte{ids[0], {}}, [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 1), w8_1411_makeJSONDoc("x", 2)}); err == nil || n != 0 {
			t.Fatalf("expected empty id error, got n=%d err=%v", n, err)
		}
		if n, err := tx.ReplaceBatch("no_such_col", ids[:1], [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 1)}); !errors.Is(err, ErrCollectionNotFound) || n != 0 {
			t.Fatalf("expected ErrCollectionNotFound, got n=%d err=%v", n, err)
		}
		tx.mu.Lock()
		if st := tx.collectionState("items"); st != nil && (st.staged.writesLen() != 0 || len(st.reads) != 0 || st.staged.baselinesLen() != 0) {
			tx.mu.Unlock()
			t.Fatalf("validation failure mutated state: writes=%d reads=%d base=%d", st.staged.writesLen(), len(st.reads), st.staged.baselinesLen())
		}
		tx.mu.Unlock()

		// Ownership across multi-chunk slabs (> 64 KiB) + large doc (> 32 KiB):
		// mutating caller buffers after ReplaceBatch must not alter staged bytes.
		smallPad := strings.Repeat("a", 20000)
		largePad := strings.Repeat("b", 40000)
		inIDs := [][]byte{
			append([]byte(nil), ids[0]...),
			append([]byte(nil), ids[1]...),
			append([]byte(nil), ids[2]...),
			append([]byte(nil), ids[3]...),
		}
		inDocs := [][]byte{
			[]byte(fmt.Sprintf(`{"_id":%q,"p":%q}`, ids[0], smallPad)),
			[]byte(fmt.Sprintf(`{"_id":%q,"p":%q}`, ids[1], smallPad)),
			[]byte(fmt.Sprintf(`{"_id":%q,"p":%q}`, ids[2], smallPad)),
			[]byte(fmt.Sprintf(`{"_id":%q,"p":%q}`, ids[3], largePad)),
		}
		expectedCopies := make([][]byte, len(inDocs))
		for i := range inDocs {
			expectedCopies[i] = append([]byte(nil), inDocs[i]...)
		}
		if n, err := tx.ReplaceBatch("items", inIDs, inDocs); err != nil || n != 4 {
			t.Fatalf("ReplaceBatch multi-chunk: n=%d err=%v", n, err)
		}
		// Scribble over caller's input buffers.
		for i := range inIDs {
			for j := range inIDs[i] {
				inIDs[i][j] = 'Z'
			}
			for j := range inDocs[i] {
				inDocs[i][j] = 'X'
			}
		}
		// Verify RYOW reads still match original expected copies.
		for i, id := range ids {
			got, err := tx.Get("items", id)
			if err != nil || !bytes.Equal(got, expectedCopies[i]) {
				t.Fatalf("slab ownership broken for %s: err=%v len=%d wantLen=%d", id, err, len(got), len(expectedCopies[i]))
			}
		}

		// Conflict check: concurrent modification to ids[0] causes ErrTxnConflict.
		if _, err := col.Replace(ids[0], w8_1411_makeJSONDoc(string(ids[0]), 555)); err != nil {
			t.Fatalf("concurrent col.Replace: %v", err)
		}
		if err := tx.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("expected ErrTxnConflict, got %v", err)
		}
		// Closed txn after failed commit.
		if n, err := tx.ReplaceBatch("items", ids[:1], [][]byte{w8_1411_makeJSONDoc(string(ids[0]), 1)}); !errors.Is(err, ErrTxnClosed) || n != 0 {
			t.Fatalf("closed tx: n=%d err=%v", n, err)
		}
	})
}

func BenchmarkW8_TxnCommitNativeReplace(b *testing.B) {
	ctx := context.Background()
	_, mgr, col, _ := w8_1411_openNativeManager(b, "bench_commit_replace", &CollectionMeta{
		Name: "bench_commit_replace",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	})
	const batchN = 32
	ids := make([][]byte, batchN)
	initDocs := make([][]byte, batchN)
	docsA := make([][]byte, batchN)
	docsB := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		id := fmt.Sprintf("k%08d", i)
		ids[i] = []byte(id)
		initDocs[i] = w8_1411_makeBSONDoc(b, id, int64(i))
		docsA[i] = w8_1411_makeBSONDoc(b, id, int64(1000+i))
		docsB[i] = w8_1411_makeBSONDoc(b, id, int64(2000+i))
	}
	if _, err := col.InsertBatch(ids, initDocs); err != nil {
		b.Fatalf("seed InsertBatch: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		docs := docsA
		if i&1 == 1 {
			docs = docsB
		}
		if n, err := tx.ReplaceBatch("bench_commit_replace", ids, docs); err != nil || n != batchN {
			b.Fatalf("ReplaceBatch: n=%d err=%v", n, err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkW8_TxnPooledViewLifecycle(b *testing.B) {
	_, mgr, col, _ := w8_1411_openNativeManager(b, "bench_pooled_view", &CollectionMeta{
		Name: "bench_pooled_view",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	})
	id := []byte("k00000001")
	if _, err := col.Insert(id, w8_1411_makeBSONDoc(b, string(id), 1)); err != nil {
		b.Fatalf("seed Insert: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		if _, err := tx.Get("bench_pooled_view", id); err != nil {
			b.Fatalf("Get: %v", err)
		}
		if err := tx.RefreshSnapshot(); err != nil {
			b.Fatalf("RefreshSnapshot: %v", err)
		}
		if err := tx.Abort(); err != nil {
			b.Fatalf("Abort: %v", err)
		}
	}
}

func BenchmarkW8_TxnReplaceBatch(b *testing.B) {
	ctx := context.Background()
	const batchN = 64
	_, mgr, col, _ := w8_1411_openNativeManager(b, "bench_replace_batch", &CollectionMeta{
		Name: "bench_replace_batch",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	})
	ids := make([][]byte, batchN)
	initDocs := make([][]byte, batchN)
	newDocs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		id := fmt.Sprintf("k%08d", i)
		ids[i] = []byte(id)
		initDocs[i] = w8_1411_makeBSONDoc(b, id, int64(i))
		newDocs[i] = w8_1411_makeBSONDoc(b, id, int64(10000+i))
	}
	if _, err := col.InsertBatch(ids, initDocs); err != nil {
		b.Fatalf("seed InsertBatch: %v", err)
	}

	b.Run("Loop", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			for j := range ids {
				if ok, err := tx.Replace("bench_replace_batch", ids[j], newDocs[j]); err != nil || !ok {
					b.Fatalf("Replace[%d]: ok=%v err=%v", j, ok, err)
				}
			}
			_ = tx.Abort()
		}
	})

	b.Run("Batch", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			if n, err := tx.ReplaceBatch("bench_replace_batch", ids, newDocs); err != nil || n != batchN {
				b.Fatalf("ReplaceBatch: n=%d err=%v", n, err)
			}
			_ = tx.Abort()
		}
	})

	b.Run("LockedRC_Loop", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			if _, _, err := tx.LockKeysForReadCommittedRefreshBatch(ctx, "bench_replace_batch", ids, RowLockModeUpdate, false, false, nil); err != nil {
				b.Fatalf("LockKeysForReadCommittedRefreshBatch: %v", err)
			}
			for j := range ids {
				if ok, err := tx.Replace("bench_replace_batch", ids[j], newDocs[j]); err != nil || !ok {
					b.Fatalf("Replace[%d]: ok=%v err=%v", j, ok, err)
				}
			}
			_ = tx.Abort()
		}
	})

	b.Run("LockedRC_Batch", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			if _, _, err := tx.LockKeysForReadCommittedRefreshBatch(ctx, "bench_replace_batch", ids, RowLockModeUpdate, false, false, nil); err != nil {
				b.Fatalf("LockKeysForReadCommittedRefreshBatch: %v", err)
			}
			if n, err := tx.ReplaceBatch("bench_replace_batch", ids, newDocs); err != nil || n != batchN {
				b.Fatalf("ReplaceBatch: n=%d err=%v", n, err)
			}
			_ = tx.Abort()
		}
	})
}
