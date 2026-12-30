package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func w13_3_openNativeManager(t testing.TB, format DocumentFormat, names ...string) (*CollectionManager, []*Collection) {
	t.Helper()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileFast, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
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
	t.Cleanup(func() { _ = mgr.Close() })
	cols := make([]*Collection, 0, len(names))
	for _, name := range names {
		meta := &CollectionMeta{Name: name}
		if format != "" {
			meta.Options.DocumentFormat = format
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection(%q): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%q): %v", name, err)
		}
		cols = append(cols, col)
	}
	return mgr, cols
}

func w13_3_makeDoc(id string, v int) []byte {
	return []byte(fmt.Sprintf(`{"_id":%q,"v":%d,"tag":"payload-%04d"}`, id, v, v))
}

func w13_3_makeTemplateDoc(t testing.TB, id string, v int) []byte {
	t.Helper()
	enc, err := EncodeTemplateV1DocumentJSON(w13_3_makeDoc(id, v))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	return enc
}

func TestW13_3_TransactionSizeAndConcurrentRollbackRace(t *testing.T) {
	size := unsafe.Sizeof(Transaction{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", size)
	if size > 400 {
		t.Fatalf("Transaction struct too large: got %d bytes, want <= 400", size)
	}

	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "accounts")
	col := cols[0]
	if _, err := col.Insert([]byte("k1"), w13_3_makeTemplateDoc(t, "k1", 1)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	// Verify defer tx.Abort() after tx.Commit() and concurrent Abort() calls are
	// 100% race-free (Transaction itself is never pooled).
	for round := 0; round < 32; round++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("round %d BeginTransaction: %v", round, err)
		}
		matched, changed, err := tx.Update("accounts", []byte("k1"), func(cur []byte) ([]byte, bool, error) {
			return w13_3_makeDoc("k1", round+2), true, nil
		})
		if err != nil || !matched || !changed {
			_ = tx.Abort()
			t.Fatalf("round %d Update: matched=%v changed=%v err=%v", round, matched, changed, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("round %d Commit: %v", round, err)
		}
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = tx.Abort()
			}()
		}
		wg.Wait()
	}

	// Verify contended/shared row locks safely retain hotScratch without
	// corrupting txnRowLockTable map keys when holder 1 closes before holder 2.
	for round := 0; round < 20; round++ {
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("round %d begin tx1: %v", round, err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("round %d begin tx2: %v", round, err)
		}
		k := []byte(fmt.Sprintf("shared-key-%02d", round))
		acq1, err := tx1.LockKey(ctx, "accounts", k, RowLockModeShare, false, false)
		if err != nil || !acq1 {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("round %d tx1 LockKey share: acq=%v err=%v", round, acq1, err)
		}
		acq2, err := tx2.LockKey(ctx, "accounts", k, RowLockModeShare, false, false)
		if err != nil || !acq2 {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("round %d tx2 LockKey share: acq=%v err=%v", round, acq2, err)
		}
		// Close tx1 while tx2 still shares the lock entry in txnRowLockTable.
		if err := tx1.Abort(); err != nil {
			_ = tx2.Abort()
			t.Fatalf("round %d tx1 Abort: %v", round, err)
		}
		// Immediately run another tx that reuses txnHotScratchPool aggressively.
		tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx2.Abort()
			t.Fatalf("round %d begin tx3: %v", round, err)
		}
		if _, err := tx3.LockKey(ctx, "accounts", []byte("other-key-zzzz"), RowLockModeUpdate, false, false); err != nil {
			_ = tx3.Abort()
			_ = tx2.Abort()
			t.Fatalf("round %d tx3 LockKey: %v", round, err)
		}
		_ = tx3.Abort()
		// Now tx2 releases its share lock; table must have 0 leaked locks.
		if err := tx2.Abort(); err != nil {
			t.Fatalf("round %d tx2 Abort: %v", round, err)
		}
		if got := getRowLockTable(mgr).totalLocks(); got != 0 {
			t.Fatalf("round %d leaked row locks = %d, want 0", round, got)
		}
	}
}

func TestW13_3_ColInlineSpilloverSavepointsAndDDL(t *testing.T) {
	ctx := context.Background()
	mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "c0", "c1", "c2", "c3", "c4")

	// 0 collections: clean commit & abort.
	tx0, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx0: %v", err)
	}
	if tx0.collections != nil || tx0.colInlineCount != 0 {
		t.Fatalf("tx0 initial state: mapNil=%v inlineCount=%d", tx0.collections == nil, tx0.colInlineCount)
	}
	if err := tx0.RefreshSnapshot(); err != nil {
		t.Fatalf("tx0 RefreshSnapshot: %v", err)
	}
	if err := tx0.Commit(ctx); err != nil {
		t.Fatalf("tx0 Commit: %v", err)
	}

	// 1, 2, 3, 5 collections: verify inline storage for <=2, map spill on 3rd,
	// savepoints, MetaView, RefreshSnapshot, and Commit.
	for _, nCols := range []int{1, 2, 3, 5} {
		t.Run(fmt.Sprintf("cols_%d", nCols), func(t *testing.T) {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			for i := 0; i < nCols; i++ {
				colName := fmt.Sprintf("c%d", i)
				id := []byte(fmt.Sprintf("k-%d-%d", nCols, i))
				if _, err := tx.Insert(colName, id, w13_3_makeDoc(string(id), i)); err != nil {
					_ = tx.Abort()
					t.Fatalf("Insert %s: %v", colName, err)
				}
				tx.mu.Lock()
				if i < 2 {
					if tx.collections != nil || int(tx.colInlineCount) != i+1 {
						tx.mu.Unlock()
						_ = tx.Abort()
						t.Fatalf("after %d cols: expected inline mode (mapNil=true count=%d), got mapNil=%v count=%d", i+1, i+1, tx.collections == nil, tx.colInlineCount)
					}
				} else {
					if tx.collections == nil || tx.colInlineCount != 0 || len(tx.collections) != i+1 {
						tx.mu.Unlock()
						_ = tx.Abort()
						t.Fatalf("after %d cols: expected map spill (mapLen=%d inlineCount=0), got mapNil=%v mapLen=%d inlineCount=%d", i+1, i+1, tx.collections == nil, len(tx.collections), tx.colInlineCount)
					}
				}
				tx.mu.Unlock()
			}
			if err := tx.Savepoint("sp1"); err != nil {
				_ = tx.Abort()
				t.Fatalf("Savepoint: %v", err)
			}
			// Stage a temporary collection creation and roll it back.
			tmpName := fmt.Sprintf("tmp_ddl_%d", nCols)
			if err := tx.StageCreateCollection(CollectionMeta{Name: tmpName}); err != nil {
				_ = tx.Abort()
				t.Fatalf("StageCreateCollection: %v", err)
			}
			if !tx.IsStagedCreated(tmpName) || !tx.HasStagedDDL() {
				_ = tx.Abort()
				t.Fatalf("expected staged create visible for %s", tmpName)
			}
			if exists, err := tx.CollectionExistsInTx(tmpName); err != nil || !exists {
				_ = tx.Abort()
				t.Fatalf("CollectionExistsInTx(%s) = %v, %v; want true, nil", tmpName, exists, err)
			}
			if err := tx.RollbackToSavepoint("sp1"); err != nil {
				_ = tx.Abort()
				t.Fatalf("RollbackToSavepoint: %v", err)
			}
			if tx.IsStagedCreated(tmpName) || tx.HasStagedDDL() {
				_ = tx.Abort()
				t.Fatalf("staged create %s survived RollbackToSavepoint", tmpName)
			}
			if err := tx.ReleaseSavepoint("sp1"); err != nil {
				_ = tx.Abort()
				t.Fatalf("ReleaseSavepoint: %v", err)
			}
			if err := tx.RefreshSnapshot(); err != nil {
				_ = tx.Abort()
				t.Fatalf("RefreshSnapshot: %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			for i := 0; i < nCols; i++ {
				colName := fmt.Sprintf("c%d", i)
				id := []byte(fmt.Sprintf("k-%d-%d", nCols, i))
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection(%s): %v", colName, err)
				}
				got, err := col.Get(id)
				if err != nil || got == nil {
					t.Fatalf("verify %s/%s: got=%q err=%v", colName, id, got, err)
				}
			}
		})
	}

	// Specifically test RollbackToSavepoint removing slot 0 while retaining slot 1
	// in inline mode (2-slot compacting).
	txInlineDel, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin txInlineDel: %v", err)
	}
	if err := txInlineDel.Savepoint("before_both"); err != nil {
		_ = txInlineDel.Abort()
		t.Fatalf("Savepoint: %v", err)
	}
	// Slot 0: staged created collection (will be deleted on rollback to sp_mid).
	if err := txInlineDel.StageCreateCollection(CollectionMeta{Name: "inline_slot0_tmp"}); err != nil {
		_ = txInlineDel.Abort()
		t.Fatalf("StageCreateCollection slot0: %v", err)
	}
	// Slot 1: existing collection c0 (existedInSnap=true; preserved on rollback).
	if _, err := txInlineDel.Insert("c0", []byte("slot1-k"), w13_3_makeDoc("slot1-k", 77)); err != nil {
		_ = txInlineDel.Abort()
		t.Fatalf("Insert c0: %v", err)
	}
	if err := txInlineDel.RollbackToSavepoint("before_both"); err != nil {
		_ = txInlineDel.Abort()
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	txInlineDel.mu.Lock()
	if txInlineDel.collections != nil || txInlineDel.colInlineCount != 1 || txInlineDel.lookupColLocked("c0") == nil || txInlineDel.lookupColLocked("inline_slot0_tmp") != nil {
		txInlineDel.mu.Unlock()
		_ = txInlineDel.Abort()
		t.Fatalf("inline rollback compaction failed: mapNil=%v inlineCount=%d c0=%v tmp=%v",
			txInlineDel.collections == nil, txInlineDel.colInlineCount,
			txInlineDel.lookupColLocked("c0") != nil, txInlineDel.lookupColLocked("inline_slot0_tmp") != nil)
	}
	txInlineDel.mu.Unlock()
	if err := txInlineDel.Abort(); err != nil {
		t.Fatalf("txInlineDel Abort: %v", err)
	}
}

func TestW13_3_InsertBatchDuplicateDetectionAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "batch_col")
	col := cols[0]

	if _, err := col.Insert([]byte("existing"), w13_3_makeDoc("existing", 1)); err != nil {
		t.Fatalf("seed existing: %v", err)
	}

	// 1-row existing key returns ErrDocumentExists.
	{
		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		err = tx.InsertBatch("batch_col", [][]byte{[]byte("existing")}, [][]byte{w13_3_makeDoc("existing", 2)})
		if !errors.Is(err, ErrDocumentExists) {
			_ = tx.Abort()
			t.Fatalf("1-row existing err = %v, want ErrDocumentExists", err)
		}
		_ = tx.Abort()
	}

	// Intra-batch duplicates for 2, 3, 4 (linear path) and 5 (map path) rows.
	for _, n := range []int{2, 3, 4, 5} {
		t.Run(fmt.Sprintf("dup_n_%d", n), func(t *testing.T) {
			tx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("k-%d-%d", n, i)
				ids[i] = []byte(id)
				docs[i] = w13_3_makeDoc(id, i)
			}
			// Make last ID duplicate the first ID.
			ids[n-1] = append([]byte(nil), ids[0]...)
			err = tx.InsertBatch("batch_col", ids, docs)
			if !errors.Is(err, ErrDocumentExists) {
				_ = tx.Abort()
				t.Fatalf("n=%d duplicate err = %v, want ErrDocumentExists", n, err)
			}
			// Verify zero partial writes staged.
			tx.mu.Lock()
			st := tx.collectionState("batch_col")
			if st != nil && st.staged.writesLen() != 0 {
				tx.mu.Unlock()
				_ = tx.Abort()
				t.Fatalf("n=%d staged %d partial writes on duplicate error", n, st.staged.writesLen())
			}
			tx.mu.Unlock()
			_ = tx.Abort()
		})
	}

	// Happy path for 1, 2, 3, 4, 5 distinct rows.
	for _, n := range []int{1, 2, 3, 4, 5} {
		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction n=%d: %v", n, err)
		}
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("ok-%d-%d", n, i)
			ids[i] = []byte(id)
			docs[i] = w13_3_makeDoc(id, i)
		}
		if err := tx.InsertBatch("batch_col", ids, docs); err != nil {
			_ = tx.Abort()
			t.Fatalf("InsertBatch n=%d: %v", n, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit n=%d: %v", n, err)
		}
	}

	// Verify warm 1-row InsertBatch stages with 0 allocations once collection &
	// maps are initialized (no seen map, no idChunk/docChunk allocs).
	txWarm, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin txWarm: %v", err)
	}
	defer func() { _ = txWarm.Abort() }()
	// Pre-populate collection state & writes/baseline maps.
	warmID := [][]byte{[]byte("warm-0")}
	warmDoc := [][]byte{w13_3_makeDoc("warm-0", 0)}
	if err := txWarm.InsertBatch("batch_col", warmID, warmDoc); err != nil {
		t.Fatalf("warm InsertBatch: %v", err)
	}
	probeID := [][]byte{[]byte("warm-probe")}
	probeDoc := [][]byte{w13_3_makeDoc("warm-probe", 1)}
	allocs := testing.AllocsPerRun(50, func() {
		txWarm.mu.Lock()
		st := txWarm.collectionState("batch_col")
		st.staged.clearKeepCap()
		txWarm.docCloneSlabOff = 0
		txWarm.mu.Unlock()
		if err := txWarm.InsertBatch("batch_col", probeID, probeDoc); err != nil {
			t.Fatalf("InsertBatch alloc probe: %v", err)
		}
	})
	if allocs > 1 {
		t.Fatalf("warm 1-row InsertBatch allocs/run = %.2f, want <= 1", allocs)
	}
}

func TestW13_3_UpdateCallbackMutationSafetyAndHotScratchIsolation(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "upd_col")
	col := cols[0]

	origDoc := w13_3_makeDoc("u1", 10)
	if _, err := col.Insert([]byte("u1"), origDoc); err != nil {
		t.Fatalf("seed u1: %v", err)
	}

	// 1. Mutating current in-place inside Update callback MUST NOT corrupt
	//    priorDoc, snapBaseline, or conflict detection.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("begin tx2: %v", err)
	}

	matched, changed, err := tx1.Update("upd_col", []byte("u1"), func(cur []byte) ([]byte, bool, error) {
		if !bytes.Equal(cur, origDoc) {
			t.Errorf("tx1 callback got %q, want %q", cur, origDoc)
		}
		// Corrupt cur in-place and attempt append!
		for i := range cur {
			cur[i] = 'Z'
		}
		_ = append(cur, []byte("TRAILING-OVERWRITE")...)
		return w13_3_makeDoc("u1", 20), true, nil
	})
	if err != nil || !matched || !changed {
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("tx1 Update: matched=%v changed=%v err=%v", matched, changed, err)
	}
	tx1.mu.Lock()
	st1 := tx1.collectionState("upd_col")
	if b, _ := st1.staged.getBaselineString("u1"); !bytes.Equal(b.doc, origDoc) {
		tx1.mu.Unlock()
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("snapBaseline corrupted by callback mutation: got %q want %q", b.doc, origDoc)
	}
	if w, _ := st1.staged.getWriteString("u1"); !bytes.Equal(w.priorDocument, origDoc) {
		tx1.mu.Unlock()
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("priorDocument corrupted by callback mutation: got %q want %q", w.priorDocument, origDoc)
	}
	tx1.mu.Unlock()

	// Second Update on same key (hits foundInWrites) also mutates cur in-place.
	matched, changed, err = tx1.Update("upd_col", []byte("u1"), func(cur []byte) ([]byte, bool, error) {
		want := w13_3_makeDoc("u1", 20)
		if !bytes.Equal(cur, want) {
			t.Errorf("second Update callback got %q, want %q", cur, want)
		}
		for i := range cur {
			cur[i] = 'Q'
		}
		return w13_3_makeDoc("u1", 30), true, nil
	})
	if err != nil || !matched || !changed {
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("tx1 second Update: matched=%v changed=%v err=%v", matched, changed, err)
	}
	if err := tx1.Commit(ctx); err != nil {
		_ = tx2.Abort()
		t.Fatalf("tx1 Commit: %v", err)
	}

	// tx2 started before tx1 committed; its Update + Commit must detect conflict.
	if _, _, err := tx2.Update("upd_col", []byte("u1"), func(cur []byte) ([]byte, bool, error) {
		return w13_3_makeDoc("u1", 99), true, nil
	}); err != nil {
		_ = tx2.Abort()
		t.Fatalf("tx2 Update: %v", err)
	}
	if err := tx2.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx2 Commit = %v, want ErrTxnConflict", err)
	}

	// 2. Back-to-back transactions reusing pooled hotScratch must never alias or
	//    corrupt committed values.
	for i := 0; i < 64; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("iter %d BeginTransaction: %v", i, err)
		}
		wantPrev := 30 + i
		wantNext := 30 + i + 1
		m, chg, err := tx.Update("upd_col", []byte("u1"), func(cur []byte) ([]byte, bool, error) {
			var obj map[string]any
			if uErr := json.Unmarshal(cur, &obj); uErr != nil {
				return nil, false, fmt.Errorf("iter %d unmarshal %q: %w", i, cur, uErr)
			}
			if int(obj["v"].(float64)) != wantPrev {
				return nil, false, fmt.Errorf("iter %d v=%v want %d", i, obj["v"], wantPrev)
			}
			return w13_3_makeDoc("u1", wantNext), true, nil
		})
		if err != nil || !m || !chg {
			_ = tx.Abort()
			t.Fatalf("iter %d Update: m=%v chg=%v err=%v", i, m, chg, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("iter %d Commit: %v", i, err)
		}
	}

	// 3. Verify NativeJSONRead.getIntoWithFormat reuses dst with 0 allocs.
	read, err := mgr.nativeJSON.Capture("upd_col")
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	defer func() { _ = read.Close() }()
	dst := make([]byte, 0, 256)
	id := []byte("u1")
	if out, _, found, err := read.getIntoWithFormat(id, dst); err != nil || !found || len(out) == 0 {
		t.Fatalf("warm getIntoWithFormat: found=%v len=%d err=%v", found, len(out), err)
	}
	getAllocs := testing.AllocsPerRun(50, func() {
		out, _, found, err := read.getIntoWithFormat(id, dst)
		if err != nil || !found || len(out) == 0 {
			t.Fatalf("getIntoWithFormat: found=%v len=%d err=%v", found, len(out), err)
		}
	})
	if getAllocs != 0 {
		t.Fatalf("NativeJSONRead.getIntoWithFormat with pre-sized dst allocs = %.2f, want 0", getAllocs)
	}
}

type w13_3_mockInPlaceRefresherCapture struct {
	backenddb.NativeSemanticCapture
	db              *backenddb.DB
	pending         backenddb.NativeSemanticCapture
	beginErr        error
	failNextLookup  atomic.Bool
	beginCalls      atomic.Int32
	commitCalls     atomic.Int32
	abortCalls      atomic.Int32
	closeCalls      atomic.Int32
	oldViewReleased func() bool
	commitSawOldRel bool
}

func (m *w13_3_mockInPlaceRefresherCapture) IsCurrentNativeCut() bool {
	return false
}

func (m *w13_3_mockInPlaceRefresherCapture) BeginRefreshNativeCut() error {
	m.beginCalls.Add(1)
	if m.beginErr != nil {
		return m.beginErr
	}
	next, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return err
	}
	m.pending = m.NativeSemanticCapture
	m.NativeSemanticCapture = next
	return nil
}

func (m *w13_3_mockInPlaceRefresherCapture) CommitRefreshNativeCut() {
	m.commitCalls.Add(1)
	if m.oldViewReleased != nil {
		m.commitSawOldRel = m.oldViewReleased()
	}
	if m.pending != nil {
		_ = m.pending.Close()
		m.pending = nil
	}
}

func (m *w13_3_mockInPlaceRefresherCapture) AbortRefreshNativeCut() {
	m.abortCalls.Add(1)
	if m.pending != nil {
		_ = m.NativeSemanticCapture.Close()
		m.NativeSemanticCapture = m.pending
		m.pending = nil
	}
}

func (m *w13_3_mockInPlaceRefresherCapture) Close() error {
	m.closeCalls.Add(1)
	var err error
	if m.pending != nil {
		err = errors.Join(err, m.pending.Close())
		m.pending = nil
	}
	if m.NativeSemanticCapture != nil {
		err = errors.Join(err, m.NativeSemanticCapture.Close())
	}
	return err
}

type w13_3_failAllocator struct {
	backenddb.NativeSemanticAllocator
}

func (f w13_3_failAllocator) AdmitNativeBytes(uint64) (*memtable.COWExternalLease, error) {
	return nil, memtable.ErrCOWCapacity
}

func (m *w13_3_mockInPlaceRefresherCapture) NativeAllocator() backenddb.NativeSemanticAllocator {
	alloc := m.NativeSemanticCapture.NativeAllocator()
	if m.failNextLookup.Swap(false) {
		return w13_3_failAllocator{NativeSemanticAllocator: alloc}
	}
	return alloc
}

func TestW13_3_RefreshSnapshotInPlaceCutRefresher(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "rc_items")
	col := cols[0]

	if _, err := col.Insert([]byte("k1"), w13_3_makeTemplateDoc(t, "k1", 1)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	// (a) Success path: Begin -> rebuild -> old view released -> Commit.
	t.Run("success_in_place", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		mock := &w13_3_mockInPlaceRefresherCapture{
			NativeSemanticCapture: tx.nativeCapture,
			db:                    mgr.nativeJSON.db,
		}
		tx.mu.Lock()
		tx.nativeCapture = mock
		tx.setBorrowedMaterializerCaptureLocked(mock)
		tx.elrDepTicket = 123456 // verify monotonic guard preserves higher ticket
		tx.mu.Unlock()

		// Touch collection so tx holds an open st.view.
		doc1, err := tx.Get("rc_items", []byte("k1"))
		if err != nil || doc1 == nil {
			t.Fatalf("initial Get: doc=%q err=%v", doc1, err)
		}
		tx.mu.Lock()
		oldView := tx.collectionState("rc_items").view
		mock.oldViewReleased = func() bool {
			return oldView.nativeRead == nil
		}
		tx.mu.Unlock()

		// Commit a concurrent update so refresh sees v=2.
		wtx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("begin wtx: %v", err)
		}
		if _, err := wtx.Replace("rc_items", []byte("k1"), w13_3_makeTemplateDoc(t, "k1", 2)); err != nil {
			_ = wtx.Abort()
			t.Fatalf("wtx Replace: %v", err)
		}
		if err := wtx.Commit(ctx); err != nil {
			t.Fatalf("wtx Commit: %v", err)
		}

		if err := tx.RefreshSnapshot(); err != nil {
			t.Fatalf("RefreshSnapshot: %v", err)
		}
		if mock.beginCalls.Load() != 1 || mock.commitCalls.Load() != 1 || mock.abortCalls.Load() != 0 || mock.closeCalls.Load() != 0 {
			t.Fatalf("mock counts begin=%d commit=%d abort=%d close=%d, want 1/1/0/0",
				mock.beginCalls.Load(), mock.commitCalls.Load(), mock.abortCalls.Load(), mock.closeCalls.Load())
		}
		if !mock.commitSawOldRel {
			t.Fatalf("CommitRefreshNativeCut ran BEFORE old st.view was released")
		}
		tx.mu.Lock()
		if tx.nativeCapture != mock {
			tx.mu.Unlock()
			t.Fatalf("expected tx.nativeCapture preserved in place")
		}
		if tx.elrDepTicket < 123456 {
			tx.mu.Unlock()
			t.Fatalf("elrDepTicket regressed to %d, want >= 123456", tx.elrDepTicket)
		}
		tx.borrowedMatMu.Lock()
		reattached := tx.borrowedMatCapture == mock
		tx.borrowedMatMu.Unlock()
		tx.mu.Unlock()
		if !reattached {
			t.Fatalf("borrowedMatCapture was not re-attached after in-place refresh")
		}
		// Verify tx observes the refreshed v=2 document.
		doc2, err := tx.Get("rc_items", []byte("k1"))
		if err != nil || doc2 == nil || bytes.Equal(doc2, doc1) {
			t.Fatalf("refreshed Get = %x (err=%v), expected updated v=2 doc distinct from v=1", doc2, err)
		}
		mat, err := tx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		jsonDoc2, err := mat.StoredDocumentJSON(doc2)
		_ = mat.Close()
		if err != nil || !bytes.Contains(jsonDoc2, []byte(`"v":2`)) {
			t.Fatalf("refreshed materialized doc = %q (err=%v), want v:2", jsonDoc2, err)
		}
	})

	// (b) BeginRefreshNativeCut error: old views & borrowedMatCapture stay intact.
	t.Run("begin_error_keeps_old_views", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		wantErr := errors.New("injected begin refresh failure")
		mock := &w13_3_mockInPlaceRefresherCapture{
			NativeSemanticCapture: tx.nativeCapture,
			db:                    mgr.nativeJSON.db,
			beginErr:              wantErr,
		}
		tx.mu.Lock()
		tx.nativeCapture = mock
		tx.setBorrowedMaterializerCaptureLocked(mock)
		tx.mu.Unlock()

		if _, err := tx.Get("rc_items", []byte("k1")); err != nil {
			t.Fatalf("initial Get: %v", err)
		}
		tx.mu.Lock()
		oldView := tx.collectionState("rc_items").view
		tx.mu.Unlock()

		if err := tx.RefreshSnapshot(); !errors.Is(err, wantErr) {
			t.Fatalf("RefreshSnapshot err = %v, want %v", err, wantErr)
		}
		if mock.beginCalls.Load() != 1 || mock.commitCalls.Load() != 0 || mock.abortCalls.Load() != 0 {
			t.Fatalf("counts begin=%d commit=%d abort=%d, want 1/0/0",
				mock.beginCalls.Load(), mock.commitCalls.Load(), mock.abortCalls.Load())
		}
		tx.mu.Lock()
		sameView := tx.collectionState("rc_items").view == oldView
		tx.borrowedMatMu.Lock()
		reattached := tx.borrowedMatCapture == mock
		tx.borrowedMatMu.Unlock()
		tx.mu.Unlock()
		if !sameView || !reattached {
			t.Fatalf("expected old view and borrowedMatCapture intact: sameView=%v reattached=%v", sameView, reattached)
		}
		// Reading through old view still works.
		if doc, err := tx.Get("rc_items", []byte("k1")); err != nil || doc == nil {
			t.Fatalf("post-error Get failed: doc=%q err=%v", doc, err)
		}
	})

	// (c) View-rebuild failure triggers AbortRefreshNativeCut and leaves old view intact.
	t.Run("rebuild_failure_aborts_cleanly", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		mock := &w13_3_mockInPlaceRefresherCapture{
			NativeSemanticCapture: tx.nativeCapture,
			db:                    mgr.nativeJSON.db,
		}
		tx.mu.Lock()
		tx.nativeCapture = mock
		tx.setBorrowedMaterializerCaptureLocked(mock)
		tx.mu.Unlock()

		origDoc, err := tx.Get("rc_items", []byte("k1"))
		if err != nil || origDoc == nil {
			t.Fatalf("initial Get: doc=%q err=%v", origDoc, err)
		}
		tx.mu.Lock()
		oldView := tx.collectionState("rc_items").view
		tx.mu.Unlock()

		// Inject failure when refreshSnapshotLocked opens rebuilt view from capture.
		mock.failNextLookup.Store(true)
		err = tx.RefreshSnapshot()
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			t.Fatalf("RefreshSnapshot err = %v, want ErrCOWCapacity", err)
		}
		if mock.beginCalls.Load() != 1 || mock.commitCalls.Load() != 0 || mock.abortCalls.Load() != 1 {
			t.Fatalf("counts begin=%d commit=%d abort=%d, want 1/0/1",
				mock.beginCalls.Load(), mock.commitCalls.Load(), mock.abortCalls.Load())
		}
		tx.mu.Lock()
		sameView := tx.collectionState("rc_items").view == oldView
		tx.borrowedMatMu.Lock()
		reattached := tx.borrowedMatCapture == mock
		tx.borrowedMatMu.Unlock()
		tx.mu.Unlock()
		if !sameView || !reattached {
			t.Fatalf("expected old view and borrowedMatCapture intact after abort: sameView=%v reattached=%v", sameView, reattached)
		}
		// Original view & cut remain completely readable.
		afterDoc, err := tx.Get("rc_items", []byte("k1"))
		if err != nil || !bytes.Equal(afterDoc, origDoc) {
			t.Fatalf("post-abort Get = %q (err=%v), want %q", afterDoc, err, origDoc)
		}
	})

	// (d) Active borrowed materializer forces fallback to CaptureNativeSemanticState.
	t.Run("borrowed_materializer_falls_back", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		mock := &w13_3_mockInPlaceRefresherCapture{
			NativeSemanticCapture: tx.nativeCapture,
			db:                    mgr.nativeJSON.db,
		}
		tx.mu.Lock()
		tx.nativeCapture = mock
		tx.setBorrowedMaterializerCaptureLocked(mock)
		tx.mu.Unlock()

		mat, err := tx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		defer func() { _ = mat.Close() }()

		if err := tx.RefreshSnapshot(); err != nil {
			t.Fatalf("RefreshSnapshot with borrowed mat: %v", err)
		}
		if mock.beginCalls.Load() != 0 || mock.commitCalls.Load() != 0 || mock.abortCalls.Load() != 0 || mock.closeCalls.Load() != 1 {
			t.Fatalf("counts begin=%d commit=%d abort=%d close=%d, want 0/0/0/1",
				mock.beginCalls.Load(), mock.commitCalls.Load(), mock.abortCalls.Load(), mock.closeCalls.Load())
		}
		if !mat.IsClosed() {
			t.Fatalf("expected borrowed materializer closed during fallback RefreshSnapshot")
		}
	})
}

func TestW13_3_TemplateOptionsInlineResolverAndCOWBudget(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "tpl_items")
	col := cols[0]

	if _, err := col.Insert([]byte("t1"), w13_3_makeTemplateDoc(t, "t1", 1)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	// Verify templateOptions embeds resolver inside nativeJSONTxnBinding without
	// separate heap allocation, preserves exact COWAllocationCharge accounting,
	// and zeros templateResolverStorage on pool release.
	ntx, err := mgr.nativeJSON.beginPooled("tpl_items")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	g := &ntx.bindings[0]
	beforeCharge := g.stageCharge
	opts, err := ntx.templateOptions(g, collectionOptions{documentFormat: DocumentFormatTemplateV1})
	if err != nil {
		ntx.releasePooled()
		t.Fatalf("templateOptions: %v", err)
	}
	wantEnv := uint64(unsafe.Sizeof(struct {
		entry    uintptr
		resolver *nativeTemplateResolver
	}{}))
	wantDelta := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeTemplateResolver{}))) + memtable.COWAllocationCharge(wantEnv)
	if gotDelta := g.stageCharge - beforeCharge; gotDelta != wantDelta {
		ntx.releasePooled()
		t.Fatalf("templateOptions stageCharge delta = %d, want %d", gotDelta, wantDelta)
	}
	resPtr, ok := opts.templateResolver.(*nativeTemplateResolver)
	if !ok || resPtr != &g.templateResolverStorage {
		ntx.releasePooled()
		t.Fatalf("expected templateResolver == &g.templateResolverStorage, got %T (%p vs %p)", opts.templateResolver, resPtr, &g.templateResolverStorage)
	}
	if g.templateResolverStorage.txn != ntx || g.templateResolverStorage.binding != g {
		ntx.releasePooled()
		t.Fatalf("unexpected templateResolverStorage pointers: txn=%p binding=%p", g.templateResolverStorage.txn, g.templateResolverStorage.binding)
	}
	// Release back to pool and verify storage was zeroed cleanly.
	ntx.releasePooled()
	if g.templateResolverStorage.txn != nil || g.templateResolverStorage.binding != nil || g.templates != nil {
		t.Fatalf("templateResolverStorage not zeroed on releasePooled: txn=%p binding=%p templates=%v",
			g.templateResolverStorage.txn, g.templateResolverStorage.binding, g.templates)
	}

	// Verify COWBudget refusal triggers cleanly on templateOptions when stage
	// charge cannot be admitted, leaving g2.templates nil and zero leaked leases.
	ntx2, err := mgr.nativeJSON.beginPooled("tpl_items")
	if err != nil {
		t.Fatalf("beginPooled 2: %v", err)
	}
	g2 := &ntx2.bindings[0]
	g2.stageCharge = ^uint64(0) - 8
	if _, err := ntx2.templateOptions(g2, collectionOptions{documentFormat: DocumentFormatTemplateV1}); !errors.Is(err, memtable.ErrCOWCapacity) {
		g2.stageCharge = 0
		ntx2.releasePooled()
		t.Fatalf("expected ErrCOWCapacity on tight stageCharge, got %v", err)
	}
	if g2.templates != nil {
		g2.stageCharge = 0
		ntx2.releasePooled()
		t.Fatalf("expected g2.templates == nil after COWBudget refusal")
	}
	g2.stageCharge = 0
	ntx2.releasePooled()
}

func BenchmarkW13_3_BeginUpdateCommit(b *testing.B) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatJSON, "bench_upd")
	col := cols[0]
	id := []byte("acct-0001")
	if _, err := col.Insert(id, w13_3_makeTemplateDoc(b, "acct-0001", 1)); err != nil {
		b.Fatalf("seed: %v", err)
	}
	replacement := w13_3_makeTemplateDoc(b, "acct-0001", 2)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		m, chg, err := tx.Update("bench_upd", id, func(cur []byte) ([]byte, bool, error) {
			return replacement, true, nil
		})
		if err != nil || !m || !chg {
			_ = tx.Abort()
			b.Fatalf("Update: m=%v chg=%v err=%v", m, chg, err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkW13_3_BeginInsertBatch1Commit(b *testing.B) {
	ctx := context.Background()
	mgr, _ := w13_3_openNativeManager(b, DocumentFormatJSON, "bench_ins1")
	ids := make([][]byte, 1)
	docs := make([][]byte, 1)
	var idBuf [32]byte
	var docBuf = w13_3_makeDoc("ins-00000000", 1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Appendf(idBuf[:0], "ins-%08d", i)
		ids[0] = id
		docs[0] = docBuf
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		if err := tx.InsertBatch("bench_ins1", ids, docs); err != nil {
			_ = tx.Abort()
			b.Fatalf("InsertBatch: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkW13_3_BeginTemplateV1UpdateCommit(b *testing.B) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatTemplateV1, "bench_tpl_upd")
	col := cols[0]
	id := []byte("acct-0001")
	if _, err := col.Insert(id, w13_3_makeTemplateDoc(b, "acct-0001", 1)); err != nil {
		b.Fatalf("seed: %v", err)
	}
	replacement := w13_3_makeTemplateDoc(b, "acct-0001", 2)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		m, chg, err := tx.Update("bench_tpl_upd", id, func(cur []byte) ([]byte, bool, error) {
			return replacement, true, nil
		})
		if err != nil || !m || !chg {
			_ = tx.Abort()
			b.Fatalf("Update: m=%v chg=%v err=%v", m, chg, err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}
