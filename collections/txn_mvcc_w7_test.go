package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func w7_1383_openNativeManager(t testing.TB, colName string, meta *CollectionMeta) (*treedb.DB, *CollectionManager, *Collection) {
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
				DocumentFormat: DocumentFormatBSON,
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
	return pubDB, mgr, col
}

func w7_1383_openLegacyManager(t testing.TB, colName string) (*backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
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
			DocumentFormat: DocumentFormatBSON,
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

func w7_1383_makeSortedIDs(n int) [][]byte {
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("k%08d", i))
	}
	return ids
}

func w7_1383_makeBSONDoc(t testing.TB, id string, val int64) []byte {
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

func w7_1383_seedRows(t testing.TB, col *Collection, ids [][]byte, baseVal int64) {
	t.Helper()
	docs := make([][]byte, len(ids))
	for i, id := range ids {
		docs[i] = w7_1383_makeBSONDoc(t, string(id), baseVal+int64(i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch seed(%d): %v", len(ids), err)
	}
}

func TestW7_1383_LockKeysForReadCommittedRefreshBatch_ParityAndAllocs(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := w7_1383_openNativeManager(t, "items", nil)
	const n = 1000
	ids := w7_1383_makeSortedIDs(n)
	w7_1383_seedRows(t, col, ids, 100)

	// 1. Parity between single-key loop and batch on 1000 uncontended keys.
	txSingle, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction single: %v", err)
	}
	for _, id := range ids {
		acq, _, _, refreshed, lErr := txSingle.LockKeyForReadCommittedRefresh(ctx, "items", id, RowLockModeUpdate, false, false)
		if lErr != nil || !acq || refreshed {
			t.Fatalf("single lock %q: acq=%v refreshed=%v err=%v", id, acq, refreshed, lErr)
		}
	}
	if !txSingle.HasRowLocks() {
		t.Fatalf("expected txSingle.HasRowLocks() == true")
	}
	txSingle.mu.Lock()
	singleReadsLen := len(txSingle.collectionState("items").reads)
	singleBaseLen := txSingle.collectionState("items").staged.baselinesLen()
	txSingle.mu.Unlock()
	if err := txSingle.Abort(); err != nil {
		t.Fatalf("txSingle.Abort: %v", err)
	}

	txBatch, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction batch: %v", err)
	}
	entries, anyRefreshed, err := txBatch.LockKeysForReadCommittedRefreshBatch(ctx, "items", ids, RowLockModeUpdate, false, false, nil)
	if err != nil {
		t.Fatalf("LockKeysForReadCommittedRefreshBatch: %v", err)
	}
	if anyRefreshed {
		t.Fatalf("expected anyRefreshed=false on uncontended batch")
	}
	if len(entries) != n {
		t.Fatalf("len(entries)=%d want %d", len(entries), n)
	}
	for i, e := range entries {
		if !bytes.Equal(e.ID, ids[i]) || e.HadLock || e.PrevMode != RowLockModeNone || !e.Acquired {
			t.Fatalf("entry[%d]=%+v unexpected", i, e)
		}
		mode, ok := txBatch.RowLockInfo("items", ids[i])
		if !ok || mode != RowLockModeUpdate {
			t.Fatalf("RowLockInfo(%q)=(%v,%v) want (Update,true)", ids[i], mode, ok)
		}
	}
	txBatch.mu.Lock()
	batchReadsLen := len(txBatch.collectionState("items").reads)
	batchBaseLen := txBatch.collectionState("items").staged.baselinesLen()
	txBatch.mu.Unlock()
	if batchReadsLen != singleReadsLen || batchBaseLen != singleBaseLen {
		t.Fatalf("reads/baseline parity mismatch: batch=(%d,%d) single=(%d,%d)", batchReadsLen, batchBaseLen, singleReadsLen, singleBaseLen)
	}

	// Verify RestoreRowLockBatch releases all locks cleanly.
	txBatch.RestoreRowLockBatch("items", entries)
	if txBatch.HasRowLocks() {
		t.Fatalf("expected HasRowLocks()==false after RestoreRowLockBatch")
	}
	if err := txBatch.Abort(); err != nil {
		t.Fatalf("txBatch.Abort: %v", err)
	}

	// 2. Prior lock upgrade (Share -> Update) + RestoreRowLockBatch restores prior Share and releases new locks.
	txUpg, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction upgrade: %v", err)
	}
	defer func() { _ = txUpg.Abort() }()
	subIDs := ids[:5]
	if ok, _, _, _, lErr := txUpg.LockKeyForReadCommittedRefresh(ctx, "items", subIDs[1], RowLockModeShare, false, false); lErr != nil || !ok {
		t.Fatalf("pre-lock share: ok=%v err=%v", ok, lErr)
	}
	upgEntries, _, err := txUpg.LockKeysForReadCommittedRefreshBatch(ctx, "items", subIDs, RowLockModeUpdate, false, false, nil)
	if err != nil {
		t.Fatalf("upgrade batch: %v", err)
	}
	for i, e := range upgEntries {
		wantHad := i == 1
		wantPrev := RowLockModeNone
		if wantHad {
			wantPrev = RowLockModeShare
		}
		if e.HadLock != wantHad || e.PrevMode != wantPrev || !e.Acquired {
			t.Fatalf("upgEntries[%d]=%+v want HadLock=%v PrevMode=%v Acquired=true", i, e, wantHad, wantPrev)
		}
	}
	txUpg.RestoreRowLockBatch("items", upgEntries)
	for i, id := range subIDs {
		mode, ok := txUpg.RowLockInfo("items", id)
		if i == 1 {
			if !ok || mode != RowLockModeShare {
				t.Fatalf("expected key 1 restored to Share, got (%v,%v)", mode, ok)
			}
		} else if ok {
			t.Fatalf("expected key %d released, still holds %v", i, mode)
		}
	}
	if err := txUpg.Abort(); err != nil {
		t.Fatalf("txUpg.Abort: %v", err)
	}

	// 3. Steady-state allocation budget on uncontended 1000-key batch: <= 1.2 allocs/key.
	txAlloc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction alloc: %v", err)
	}
	defer func() { _ = txAlloc.Abort() }()
	buf := make([]RowLockBatchEntry, 0, n)
	// Warm row-lock table pools and collection state once.
	buf, _, err = txAlloc.LockKeysForReadCommittedRefreshBatch(ctx, "items", ids, RowLockModeUpdate, false, false, buf)
	if err != nil {
		t.Fatalf("warmup batch: %v", err)
	}
	txAlloc.RestoreRowLockBatch("items", buf)

	allocs := testing.AllocsPerRun(5, func() {
		var lErr error
		buf, _, lErr = txAlloc.LockKeysForReadCommittedRefreshBatch(ctx, "items", ids, RowLockModeUpdate, false, false, buf)
		if lErr != nil {
			t.Fatalf("alloc batch: %v", lErr)
		}
		txAlloc.RestoreRowLockBatch("items", buf)
	})
	allocsPerKey := allocs / float64(n)
	if allocsPerKey > 1.2 {
		t.Fatalf("uncontended 1000-key batch allocated %.3f allocs/key (total %.1f), want <= 1.2", allocsPerKey, allocs)
	}
}

func TestW7_1383_LockKeysForReadCommittedRefreshBatch_ContentionNoWaitSkipLockedDeadlock(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := w7_1383_openNativeManager(t, "items", nil)
	ids := w7_1383_makeSortedIDs(6)
	w7_1383_seedRows(t, col, ids, 10)

	// 1. noWait mid-batch failure rolls back earlier locks acquired in the same batch.
	holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction holder: %v", err)
	}
	if ok, _, _, _, lErr := holder.LockKeyForReadCommittedRefresh(ctx, "items", ids[2], RowLockModeUpdate, false, false); lErr != nil || !ok {
		t.Fatalf("holder lock: ok=%v err=%v", ok, lErr)
	}

	txNoWait, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction noWait: %v", err)
	}
	// Pre-hold ids[0] in Share so we verify rollback restores prior locks rather than dropping them.
	if ok, _, _, _, lErr := txNoWait.LockKeyForReadCommittedRefresh(ctx, "items", ids[0], RowLockModeShare, false, false); lErr != nil || !ok {
		t.Fatalf("txNoWait pre-lock ids[0]: ok=%v err=%v", ok, lErr)
	}
	_, _, err = txNoWait.LockKeysForReadCommittedRefreshBatch(ctx, "items", ids[:4], RowLockModeUpdate, true, false, nil)
	if !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("noWait err=%v want ErrLockNotAvailable", err)
	}
	if mode, ok := txNoWait.RowLockInfo("items", ids[0]); !ok || mode != RowLockModeShare {
		t.Fatalf("expected ids[0] restored to Share after mid-batch noWait failure, got (%v,%v)", mode, ok)
	}
	if _, ok := txNoWait.RowLockInfo("items", ids[1]); ok {
		t.Fatalf("expected ids[1] rolled back after mid-batch noWait failure")
	}

	// 2. skipLocked skips contended ids[2] while acquiring ids[0], ids[1], ids[3].
	entries, _, err := txNoWait.LockKeysForReadCommittedRefreshBatch(ctx, "items", ids[:4], RowLockModeUpdate, false, true, nil)
	if err != nil {
		t.Fatalf("skipLocked batch: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("skipLocked len(entries)=%d want 4", len(entries))
	}
	for i, e := range entries {
		wantAcq := i != 2
		if e.Acquired != wantAcq {
			t.Fatalf("skipLocked entry[%d].Acquired=%v want %v", i, e.Acquired, wantAcq)
		}
	}
	if err := txNoWait.Abort(); err != nil {
		t.Fatalf("txNoWait.Abort: %v", err)
	}
	if err := holder.Abort(); err != nil {
		t.Fatalf("holder.Abort: %v", err)
	}

	// 3a. Concurrent contention + RC snapshot refresh (row updated during wait).
	writer, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction writer: %v", err)
	}
	if ok, _, _, _, lErr := writer.LockKeyForReadCommittedRefresh(ctx, "items", ids[1], RowLockModeUpdate, false, false); lErr != nil || !ok {
		t.Fatalf("writer lock ids[1]: ok=%v err=%v", ok, lErr)
	}
	updatedDoc := w7_1383_makeBSONDoc(t, string(ids[1]), 999)
	if _, _, err := writer.Update("items", ids[1], func([]byte) ([]byte, bool, error) {
		return updatedDoc, true, nil
	}); err != nil {
		t.Fatalf("writer.Update ids[1]: %v", err)
	}

	reader, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction reader: %v", err)
	}
	// Open view before writer commits so reader's snapshot is older than writer's commit.
	if _, found, err := reader.GetInto("items", ids[0], nil); err != nil || !found {
		t.Fatalf("reader pre-read ids[0]: found=%v err=%v", found, err)
	}

	doneCh := make(chan struct{})
	var (
		rcEntries   []RowLockBatchEntry
		rcRefreshed bool
		rcErr       error
	)
	go func() {
		defer close(doneCh)
		rcEntries, rcRefreshed, rcErr = reader.LockKeysForReadCommittedRefreshBatch(ctx, "items", ids[:3], RowLockModeUpdate, false, false, nil)
	}()

	time.Sleep(20 * time.Millisecond)
	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("writer.Commit: %v", err)
	}
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for reader LockKeysForReadCommittedRefreshBatch (update)")
	}
	if rcErr != nil {
		t.Fatalf("reader RC batch update err=%v", rcErr)
	}
	if !rcRefreshed {
		t.Fatalf("expected anyRefreshed=true after concurrent update commit")
	}
	if len(rcEntries) != 3 || !rcEntries[0].Acquired || !rcEntries[1].Acquired || !rcEntries[2].Acquired {
		t.Fatalf("unexpected RC update entries: %+v", rcEntries)
	}
	gotDoc, found, err := reader.GetInto("items", ids[1], nil)
	if err != nil || !found || !bytes.Equal(gotDoc, updatedDoc) {
		t.Fatalf("reader refreshed doc mismatch: found=%v err=%v", found, err)
	}
	if err := reader.Abort(); err != nil {
		t.Fatalf("reader.Abort: %v", err)
	}

	// 3b. Concurrent contention + RC snapshot refresh (row deleted during wait).
	deleter, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction deleter: %v", err)
	}
	if ok, _, _, _, lErr := deleter.LockKeyForReadCommittedRefresh(ctx, "items", ids[3], RowLockModeUpdate, false, false); lErr != nil || !ok {
		t.Fatalf("deleter lock ids[3]: ok=%v err=%v", ok, lErr)
	}
	if _, err := deleter.Delete("items", ids[3]); err != nil {
		t.Fatalf("deleter.Delete ids[3]: %v", err)
	}

	readerDel, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction readerDel: %v", err)
	}
	if _, found, err := readerDel.GetInto("items", ids[0], nil); err != nil || !found {
		t.Fatalf("readerDel pre-read ids[0]: found=%v err=%v", found, err)
	}

	doneDelCh := make(chan struct{})
	var (
		delEntries   []RowLockBatchEntry
		delRefreshed bool
		delErr       error
	)
	go func() {
		defer close(doneDelCh)
		delEntries, delRefreshed, delErr = readerDel.LockKeysForReadCommittedRefreshBatch(ctx, "items", [][]byte{ids[2], ids[3]}, RowLockModeUpdate, false, false, nil)
	}()

	time.Sleep(20 * time.Millisecond)
	if err := deleter.Commit(ctx); err != nil {
		t.Fatalf("deleter.Commit: %v", err)
	}
	select {
	case <-doneDelCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for readerDel LockKeysForReadCommittedRefreshBatch (delete)")
	}
	if delErr != nil {
		t.Fatalf("readerDel RC batch err=%v", delErr)
	}
	if !delRefreshed {
		t.Fatalf("expected anyRefreshed=true after concurrent delete commit")
	}
	if len(delEntries) != 2 || !delEntries[0].Acquired || delEntries[1].Acquired {
		t.Fatalf("unexpected RC delete acquired flags: %+v", delEntries)
	}
	if _, ok := readerDel.RowLockInfo("items", ids[3]); ok {
		t.Fatalf("deleted row ids[3] must not remain locked")
	}
	if mode, ok := readerDel.RowLockInfo("items", ids[2]); !ok || mode != RowLockModeUpdate {
		t.Fatalf("earlier row ids[2] must remain locked, got (%v,%v)", mode, ok)
	}
	// RestoreRowLockBatch must skip !e.Acquired entries (ids[3] deleted during wait)
	// so the refreshed non-existence snapBaseline for ids[3] remains intact.
	readerDel.RestoreRowLockBatch("items", delEntries)
	if _, ok := readerDel.RowLockInfo("items", ids[2]); ok {
		t.Fatalf("expected ids[2] released by RestoreRowLockBatch")
	}
	readerDel.mu.Lock()
	delBase, delBaseOK := readerDel.collectionState("items").staged.getBaselineBytes(ids[3])
	readerDel.mu.Unlock()
	if !delBaseOK || delBase.existed {
		t.Fatalf("expected refreshed non-existence snapBaseline for deleted ids[3] to remain intact after RestoreRowLockBatch, got ok=%v base=%+v", delBaseOK, delBase)
	}
	if err := readerDel.Abort(); err != nil {
		t.Fatalf("readerDel.Abort: %v", err)
	}

	// 3c. RowLockModeNone must preserve real PrevMode/HadLock so passing returned
	// entries to RestoreRowLockBatch never releases a pre-existing row lock.
	txNone, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txNone: %v", err)
	}
	defer func() { _ = txNone.Abort() }()
	if ok, _, _, _, lErr := txNone.LockKeyForReadCommittedRefresh(ctx, "items", ids[0], RowLockModeUpdate, false, false); lErr != nil || !ok {
		t.Fatalf("txNone pre-lock ids[0]: ok=%v err=%v", ok, lErr)
	}
	noneEntries, noneRefreshed, err := txNone.LockKeysForReadCommittedRefreshBatch(ctx, "items", [][]byte{ids[0], ids[2]}, RowLockModeNone, false, false, nil)
	if err != nil || noneRefreshed {
		t.Fatalf("RowLockModeNone batch: refreshed=%v err=%v", noneRefreshed, err)
	}
	if len(noneEntries) != 2 {
		t.Fatalf("RowLockModeNone len=%d want 2", len(noneEntries))
	}
	if !noneEntries[0].HadLock || noneEntries[0].PrevMode != RowLockModeUpdate || !noneEntries[0].Acquired {
		t.Fatalf("RowLockModeNone entry[0]=%+v want HadLock=true PrevMode=Update Acquired=true", noneEntries[0])
	}
	if noneEntries[1].HadLock || noneEntries[1].PrevMode != RowLockModeNone || !noneEntries[1].Acquired {
		t.Fatalf("RowLockModeNone entry[1]=%+v want HadLock=false PrevMode=None Acquired=true", noneEntries[1])
	}
	txNone.RestoreRowLockBatch("items", noneEntries)
	if mode, ok := txNone.RowLockInfo("items", ids[0]); !ok || mode != RowLockModeUpdate {
		t.Fatalf("expected pre-existing Update lock on ids[0] preserved after RowLockModeNone+RestoreRowLockBatch, got (%v,%v)", mode, ok)
	}
	if _, ok := txNone.RowLockInfo("items", ids[2]); ok {
		t.Fatalf("expected unlocked ids[2] to remain unlocked after RowLockModeNone+RestoreRowLockBatch")
	}
	if err := txNone.Abort(); err != nil {
		t.Fatalf("txNone.Abort: %v", err)
	}

	// 4. Deadlock detection across two concurrent batch lockers.
	txA, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txA: %v", err)
	}
	txB, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txB: %v", err)
	}
	if _, _, err := txA.LockKeysForReadCommittedRefreshBatch(ctx, "items", [][]byte{ids[4]}, RowLockModeUpdate, false, false, nil); err != nil {
		t.Fatalf("txA lock ids[4]: %v", err)
	}
	if _, _, err := txB.LockKeysForReadCommittedRefreshBatch(ctx, "items", [][]byte{ids[5]}, RowLockModeUpdate, false, false, nil); err != nil {
		t.Fatalf("txB lock ids[5]: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _, lErr := txA.LockKeysForReadCommittedRefreshBatch(ctx, "items", [][]byte{ids[5]}, RowLockModeUpdate, false, false, nil)
		errs <- lErr
		_ = txA.Abort()
	}()
	go func() {
		defer wg.Done()
		time.Sleep(15 * time.Millisecond)
		_, _, lErr := txB.LockKeysForReadCommittedRefreshBatch(ctx, "items", [][]byte{ids[4]}, RowLockModeUpdate, false, false, nil)
		errs <- lErr
		_ = txB.Abort()
	}()
	wg.Wait()
	close(errs)
	var sawDeadlock bool
	for e := range errs {
		if errors.Is(e, ErrTxnConflict) {
			sawDeadlock = true
		} else if e != nil {
			t.Fatalf("unexpected deadlock test error: %v", e)
		}
	}
	if !sawDeadlock {
		t.Fatalf("expected one transaction to observe ErrTxnConflict on deadlock")
	}
}

func TestW7_1383_TxnCollectionStatePool_IsolationAndOversizedDrop(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := w7_1383_openNativeManager(t, "accounts", nil)
	ids := w7_1383_makeSortedIDs(16)
	w7_1383_seedRows(t, col, ids, 1000)

	// Verify ensureCollectionLocked uses OpenCollectionShared on native collections.
	sharedCol, err := mgr.OpenCollectionShared("accounts")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	txShared, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction shared: %v", err)
	}
	if _, _, err := txShared.GetInto("accounts", ids[0], nil); err != nil {
		t.Fatalf("txShared.GetInto: %v", err)
	}
	txShared.mu.Lock()
	gotCol := txShared.collectionState("accounts").col
	txShared.mu.Unlock()
	if gotCol != sharedCol {
		t.Fatalf("expected ensureCollectionLocked to use OpenCollectionShared handle (%p), got %p", sharedCol, gotCol)
	}
	if err := txShared.Abort(); err != nil {
		t.Fatalf("txShared.Abort: %v", err)
	}

	// Direct unit verification of putTxnCollectionState field reset and oversized map/arena drop.
	st := getTxnCollectionState()
	st.name = "dirty"
	st.col = sharedCol
	st.meta = CollectionMeta{Name: "dirty_meta"}
	st.origMeta = CollectionMeta{Name: "dirty_orig"}
	st.nativeIncarnation = 42
	st.nativeDocGen = 99
	st.scanned = true
	st.lockedReadCacheBytes = 1234
	st.hasWrites = true
	st.stagedCreated = true
	st.stagedDropped = true
	st.schemaAltered = true
	st.indexAltered = true
	st.existedInSnap = true
	st.ensureStagedTable(16)
	st.staged.setWriteString("k1", txnStagedWrite{op: txnOpPut})
	st.rebases = make(map[string]TxnReadCommittedRebaseFunc, 16)
	st.rebases["k1"] = func(doc []byte) ([]byte, bool, error) { return doc, false, nil }
	st.reads = make(map[string]struct{}, 16)
	st.reads["k1"] = struct{}{}
	st.staged.captureBaselineString("k1", txnSnapBaseline{existed: true, baseSeq: 7})
	st.lockedReadCache = make(map[string]lockedReadSpan, 16)
	st.lockedReadCache["k1"] = lockedReadSpan{start: 0, end: 4}
	st.lockedReadArena = make([]byte, 4, 1024)

	putTxnCollectionState(st)
	// Verify every active field is zeroed/nilled and bounded buffers/maps/arena are cleared & stashed in pooled*.
	if st.name != "" || st.col != nil || st.view != nil || st.meta.Name != "" || st.origMeta.Name != "" ||
		st.nativeIncarnation != 0 || st.nativeDocGen != 0 || st.legacyDomain != nil ||
		st.scanned || st.lockedReadCacheBytes != 0 || st.hasWrites ||
		st.stagedCreated || st.stagedDropped || st.schemaAltered || st.indexAltered || st.existedInSnap ||
		st.staged.isAllocated() || st.staged.buckets != nil || st.staged.keyArena != nil ||
		st.rebases != nil || st.reads != nil ||
		st.lockedReadCache != nil || st.lockedReadArena != nil {
		t.Fatalf("expected all active fields reset after putTxnCollectionState, got %+v", st)
	}
	if st.pooledStagedEntries == nil || len(st.pooledStagedEntries) != 0 ||
		st.pooledStagedBuckets == nil || len(st.pooledStagedBuckets) != 0 || cap(st.pooledStagedBuckets) == 0 ||
		st.pooledStagedKeyArena == nil || len(st.pooledStagedKeyArena) != 0 ||
		st.pooledRebases == nil || len(st.pooledRebases) != 0 ||
		st.pooledReads == nil || len(st.pooledReads) != 0 ||
		st.pooledLockedReadCache == nil || len(st.pooledLockedReadCache) != 0 ||
		st.pooledLockedReadArena == nil || len(st.pooledLockedReadArena) != 0 {
		t.Fatalf("expected all bounded staged buffers, maps, and arena cleared and stashed in pooled* fields")
	}

	// Oversized staged table (>8192), oversized maps (>8192), and oversized arena (>64 KiB) MUST be dropped (nilled) in both active and pooled* slots.
	big := &txnCollectionState{
		rebases:         make(map[string]TxnReadCommittedRebaseFunc, txnCollectionStatePoolMaxMapLen+2),
		reads:           make(map[string]struct{}, txnCollectionStatePoolMaxMapLen+2),
		lockedReadCache: make(map[string]lockedReadSpan, txnCollectionStatePoolMaxMapLen+2),
		lockedReadArena: make([]byte, 0, txnCollectionStatePoolMaxArenaCap+1),
	}
	big.ensureStagedTable(txnCollectionStatePoolMaxMapLen + 2)
	for i := 0; i <= txnCollectionStatePoolMaxMapLen; i++ {
		k := fmt.Sprintf("k%d", i)
		big.staged.setWriteString(k, txnStagedWrite{op: txnOpPut})
		big.rebases[k] = func(doc []byte) ([]byte, bool, error) { return doc, false, nil }
		big.reads[k] = struct{}{}
		big.staged.captureBaselineString(k, txnSnapBaseline{existed: true})
		big.lockedReadCache[k] = lockedReadSpan{}
	}
	putTxnCollectionState(big)
	if big.staged.isAllocated() || big.staged.buckets != nil || big.staged.keyArena != nil ||
		big.rebases != nil || big.reads != nil ||
		big.lockedReadCache != nil || big.lockedReadArena != nil ||
		big.pooledStagedEntries != nil || big.pooledStagedBuckets != nil || big.pooledStagedKeyArena != nil ||
		big.pooledRebases != nil || big.pooledReads != nil ||
		big.pooledLockedReadCache != nil || big.pooledLockedReadArena != nil {
		t.Fatalf("expected oversized staged table/maps (>%d) and arena (>%d) to be nilled on pool put",
			txnCollectionStatePoolMaxMapLen, txnCollectionStatePoolMaxArenaCap)
	}

	// Maps/tables pre-sized above 8192 (e.g. via ReserveStagedWrites) or grown above
	// 8192 and subsequently shrunk via delete before close MUST also be dropped
	// rather than pooled with large retained bucket arrays.
	shrunk := &txnCollectionState{}
	shrunk.ensureStagedTable(txnCollectionStatePoolMaxMapLen + 100)
	shrunk.staged.setWriteString("k0", txnStagedWrite{op: txnOpPut})
	shrunk.staged.captureBaselineString("k0", txnSnapBaseline{existed: true})
	shrunk.ensureRebasesMap(4)
	shrunk.ensureReadsMap(4)
	for i := 0; i <= txnCollectionStatePoolMaxMapLen; i++ {
		k := fmt.Sprintf("k%d", i)
		shrunk.rebases[k] = func(doc []byte) ([]byte, bool, error) { return doc, false, nil }
		shrunk.reads[k] = struct{}{}
	}
	shrunk.oversizedMaps |= txnStateOversizedRebases | txnStateOversizedReads
	for i := 1; i <= txnCollectionStatePoolMaxMapLen; i++ {
		k := fmt.Sprintf("k%d", i)
		delete(shrunk.rebases, k)
		delete(shrunk.reads, k)
	}
	if shrunk.staged.writesLen() != 1 || len(shrunk.rebases) != 1 || len(shrunk.reads) != 1 || shrunk.staged.baselinesLen() != 1 {
		t.Fatalf("unexpected pre-put shrunk lengths")
	}
	putTxnCollectionState(shrunk)
	if shrunk.pooledStagedEntries != nil || shrunk.pooledStagedBuckets != nil || shrunk.pooledRebases != nil || shrunk.pooledReads != nil || shrunk.oversizedMaps != 0 {
		t.Fatalf("expected tables/maps that ever exceeded %d entries to be dropped on pool put even after shrinking, got %+v",
			txnCollectionStatePoolMaxMapLen, shrunk)
	}

	txBigHint, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txBigHint: %v", err)
	}
	txBigHint.ReserveStagedWrites("accounts", txnCollectionStatePoolMaxMapLen+1024)
	if _, err := txBigHint.Insert("accounts", []byte("hint_only_one"), w7_1383_makeBSONDoc(t, "hint_only_one", 1)); err != nil {
		t.Fatalf("txBigHint.Insert: %v", err)
	}
	txBigHint.mu.Lock()
	stBigHint := txBigHint.collectionState("accounts")
	if stBigHint.oversizedMaps&txnStateOversizedStaged == 0 {
		txBigHint.mu.Unlock()
		t.Fatalf("expected ReserveStagedWrites > %d to mark txnStateOversizedStaged", txnCollectionStatePoolMaxMapLen)
	}
	txBigHint.mu.Unlock()
	if err := txBigHint.Abort(); err != nil {
		t.Fatalf("txBigHint.Abort: %v", err)
	}

	// End-to-end back-to-back commit + rollback + DDL + RC rebase + serializable scan isolation.
	for iter := 0; iter < 12; iter++ {
		// 1. Serializable scan + staged DDL + rollback.
		txDDL, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
		if err != nil {
			t.Fatalf("iter %d BeginTransaction DDL: %v", iter, err)
		}
		if _, err := txDDL.Scan("accounts", 1, func(rec DocumentRecord) (bool, error) { return false, nil }); err != nil {
			t.Fatalf("iter %d Scan: %v", iter, err)
		}
		if err := txDDL.StageCreateCollection(CollectionMeta{Name: fmt.Sprintf("tmp_ddl_%d", iter)}); err != nil {
			t.Fatalf("iter %d StageCreateCollection: %v", iter, err)
		}
		mv, err := txDDL.MetaView("accounts")
		if err != nil {
			t.Fatalf("iter %d MetaView: %v", iter, err)
		}
		if err := txDDL.StageAlterMeta("accounts", mv); err != nil {
			t.Fatalf("iter %d StageAlterMeta: %v", iter, err)
		}
		if err := txDDL.Abort(); err != nil {
			t.Fatalf("iter %d txDDL.Abort: %v", iter, err)
		}

		// 2. RC transaction with row lock + lockedReadCache + StageReadCommittedRebase + commit.
		txRC, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("iter %d BeginTransaction RC: %v", iter, err)
		}
		targetID := ids[iter%len(ids)]
		if _, _, err := txRC.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", [][]byte{targetID}, RowLockModeUpdate, false, false, nil); err != nil {
			t.Fatalf("iter %d lock: %v", iter, err)
		}
		raw, found, err := txRC.GetInto("accounts", targetID, nil)
		if err != nil || !found {
			t.Fatalf("iter %d GetInto: found=%v err=%v", iter, found, err)
		}
		txRC.RecordLockedReadDoc("accounts", targetID, raw)
		txRC.mu.Lock()
		stRC := txRC.collectionState("accounts")
		if stRC.scanned || stRC.stagedCreated || stRC.stagedDropped || stRC.schemaAltered || stRC.indexAltered || !stRC.existedInSnap {
			txRC.mu.Unlock()
			t.Fatalf("iter %d cross-tx flag bleed on pooled state: %+v", iter, stRC)
		}
		txRC.mu.Unlock()

		nextDoc := w7_1383_makeBSONDoc(t, string(targetID), int64(2000+iter))
		if matched, changed, err := txRC.StageReadCommittedRebase("accounts", targetID, func([]byte) ([]byte, bool, error) {
			return nextDoc, true, nil
		}); err != nil || !matched || !changed {
			t.Fatalf("iter %d StageReadCommittedRebase: matched=%v changed=%v err=%v", iter, matched, changed, err)
		}
		if err := txRC.Commit(ctx); err != nil {
			t.Fatalf("iter %d Commit: %v", iter, err)
		}
	}
}

func TestW7_1383_CachedMeta_DDLInvalidationCOWRetirementAndZeroAlloc(t *testing.T) {
	initialSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
		},
	}
	initialOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: initialSchema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine initial: %v", err)
	}
	_, mgr, col := w7_1383_openNativeManager(t, "users", &CollectionMeta{
		Name:    "users",
		Options: initialOpts,
	})

	// 1. Steady-state pointer identity and 0 allocs/op on native Collection & CollectionManager.
	m1 := col.CachedMeta()
	if m1 == nil || m1.Name != "users" || m1.Options.RowSchema == nil || len(m1.Options.RowSchema.Columns) != 2 {
		t.Fatalf("unexpected initial col.CachedMeta(): %+v", m1)
	}
	m2 := col.CachedMeta()
	if m1 != m2 {
		t.Fatalf("expected steady-state col.CachedMeta() to return identical pointer (%p != %p)", m1, m2)
	}
	mgrMeta, ok := mgr.CachedMeta("users")
	if !ok || mgrMeta != m1 {
		t.Fatalf("expected mgr.CachedMeta(\"users\") to return exact same pointer (%p, ok=%v, want %p)", mgrMeta, ok, m1)
	}
	if missing, ok := mgr.CachedMeta("nonexistent_w7_1383"); ok || missing != nil {
		t.Fatalf("expected nonexistent CachedMeta=(nil,false), got (%p,%v)", missing, ok)
	}

	var sink *CollectionMeta
	colAllocs := testing.AllocsPerRun(200, func() {
		sink = col.CachedMeta()
	})
	if colAllocs != 0 {
		t.Fatalf("col.CachedMeta() allocated %.2f allocs/op, want 0", colAllocs)
	}
	mgrAllocs := testing.AllocsPerRun(200, func() {
		sink, _ = mgr.CachedMeta("users")
	})
	if mgrAllocs != 0 {
		t.Fatalf("mgr.CachedMeta() allocated %.2f allocs/op, want 0", mgrAllocs)
	}
	missAllocs := testing.AllocsPerRun(200, func() {
		sink, _ = mgr.CachedMeta("nonexistent_w7_1383")
	})
	if missAllocs != 0 {
		t.Fatalf("mgr.CachedMeta(missing) allocated %.2f allocs/op, want 0", missAllocs)
	}
	if sink != nil {
		// Keep sink referenced.
	}

	// 2. DDL invalidation (CreateIndex creates a new nativeSchemaState -> immediate new pointer).
	if _, err := col.CreateIndex(IndexDefinition{Name: "idx_name", Field: "name"}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	mAfterIdx := col.CachedMeta()
	if mAfterIdx == nil || mAfterIdx == m1 {
		t.Fatalf("expected new CachedMeta pointer after CreateIndex (old=%p new=%p)", m1, mAfterIdx)
	}
	if len(mAfterIdx.Indexes) != 1 || mAfterIdx.Indexes[0].Name != "idx_name" {
		t.Fatalf("expected idx_name in CachedMeta after CreateIndex, got %+v", mAfterIdx.Indexes)
	}
	mgrAfterIdx, ok := mgr.CachedMeta("users")
	if !ok || mgrAfterIdx != mAfterIdx {
		t.Fatalf("expected mgr.CachedMeta to reflect CreateIndex immediately (got %p ok=%v want %p)", mgrAfterIdx, ok, mAfterIdx)
	}

	// 3. DropIndex + COW generation retirement + GC: old m1 & mAfterIdx snapshots remain intact on Go heap.
	if _, err := col.DropIndex("idx_name"); err != nil {
		t.Fatalf("DropIndex: %v", err)
	}
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}
	runtime.GC()
	runtime.GC()

	mAfterDrop := col.CachedMeta()
	if mAfterDrop == nil || mAfterDrop == mAfterIdx || len(mAfterDrop.Indexes) != 0 {
		t.Fatalf("expected new empty-index CachedMeta after DropIndex, got %p (%+v)", mAfterDrop, mAfterDrop.Indexes)
	}
	// Verify previously captured immutable snapshots survived COW retirement & GC intact.
	if m1.Name != "users" || len(m1.Indexes) != 0 || m1.Options.RowSchema == nil || len(m1.Options.RowSchema.Columns) != 2 || m1.Options.RowSchema.Columns[1].Name != "name" {
		t.Fatalf("m1 corrupted after COW retirement/GC: %+v", m1)
	}
	if len(mAfterIdx.Indexes) != 1 || mAfterIdx.Indexes[0].Name != "idx_name" || mAfterIdx.Indexes[0].Field != "name" {
		t.Fatalf("mAfterIdx corrupted after COW retirement/GC: %+v", mAfterIdx)
	}

	// 4. DropCollection + recreate with altered RowSchema -> immediate reflection.
	if _, err := mgr.DropCollection("users"); err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	if _, ok := mgr.CachedMeta("users"); ok {
		t.Fatalf("expected mgr.CachedMeta(\"users\")==false after DropCollection")
	}
	alteredSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
			{Name: "email", Type: RowColString},
		},
	}
	alteredOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: alteredSchema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine altered: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "users",
		Options: alteredOpts,
	}); err != nil {
		t.Fatalf("recreate users: %v", err)
	}
	mRebuilt, ok := mgr.CachedMeta("users")
	if !ok || mRebuilt == nil || mRebuilt.Options.RowSchema == nil || len(mRebuilt.Options.RowSchema.Columns) != 3 {
		t.Fatalf("expected altered 3-column schema in CachedMeta, got ok=%v meta=%+v", ok, mRebuilt)
	}

	// 5. Legacy manager/collection CachedMeta fallback parity.
	_, legacyMgr, legacyCol := w7_1383_openLegacyManager(t, "legacy_users")
	lmCol := legacyCol.CachedMeta()
	if lmCol == nil || lmCol.Name != "legacy_users" {
		t.Fatalf("legacy col.CachedMeta()=%+v", lmCol)
	}
	lmMgr, ok := legacyMgr.CachedMeta("legacy_users")
	if !ok || lmMgr == nil || lmMgr.Name != "legacy_users" {
		t.Fatalf("legacy mgr.CachedMeta()=(%+v,%v)", lmMgr, ok)
	}
}

func BenchmarkLockKeysForReadCommittedRefreshBatch_1024(b *testing.B) {
	ctx := context.Background()
	_, mgr, col := w7_1383_openNativeManager(b, "bench_lock", nil)
	const n = 1024
	ids := w7_1383_makeSortedIDs(n)
	w7_1383_seedRows(b, col, ids, 1)

	b.Run("PerKeyLoop", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = tx.Abort() }()
		type rec struct {
			id       []byte
			prevMode RowLockMode
			hadLock  bool
		}
		recs := make([]rec, 0, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			recs = recs[:0]
			for _, id := range ids {
				prevMode, hadLock := tx.RowLockInfo("bench_lock", id)
				acq, _, _, _, lErr := tx.LockKeyForReadCommittedRefresh(ctx, "bench_lock", id, RowLockModeUpdate, false, false)
				if lErr != nil || !acq {
					b.Fatalf("lock failed: acq=%v err=%v", acq, lErr)
				}
				recs = append(recs, rec{id: id, prevMode: prevMode, hadLock: hadLock})
			}
			for j := len(recs) - 1; j >= 0; j-- {
				tx.RestoreRowLock("bench_lock", recs[j].id, recs[j].prevMode, recs[j].hadLock)
			}
		}
	})

	b.Run("Batch", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = tx.Abort() }()
		entries := make([]RowLockBatchEntry, 0, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var lErr error
			entries, _, lErr = tx.LockKeysForReadCommittedRefreshBatch(ctx, "bench_lock", ids, RowLockModeUpdate, false, false, entries)
			if lErr != nil {
				b.Fatalf("batch lock failed: %v", lErr)
			}
			tx.RestoreRowLockBatch("bench_lock", entries)
		}
	})
}

func BenchmarkCachedMeta_Native(b *testing.B) {
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
		RowSchema: &RowSchema{
			Columns: []RowColumnDef{
				{Name: "id", Type: RowColInt64, PrimaryKey: true},
				{Name: "a", Type: RowColInt64},
				{Name: "b", Type: RowColString},
				{Name: "c", Type: RowColFloat64},
			},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	_, mgr, col := w7_1383_openNativeManager(b, "bench_meta", &CollectionMeta{
		Name:    "bench_meta",
		Options: opts,
	})
	if _, err := col.CreateIndex(IndexDefinition{Name: "idx_a", Field: "a"}); err != nil {
		b.Fatal(err)
	}
	// Warm lazy cachedMeta once.
	_ = col.CachedMeta()

	b.Run("CollectionMeta", func(b *testing.B) {
		b.ReportAllocs()
		var n int
		for i := 0; i < b.N; i++ {
			m := col.Meta()
			n += len(m.Indexes)
		}
		if n == -1 {
			b.Fatal(n)
		}
	})

	b.Run("CollectionCachedMeta", func(b *testing.B) {
		b.ReportAllocs()
		var n int
		for i := 0; i < b.N; i++ {
			m := col.CachedMeta()
			n += len(m.Indexes)
		}
		if n == -1 {
			b.Fatal(n)
		}
	})

	b.Run("ManagerCachedMeta", func(b *testing.B) {
		b.ReportAllocs()
		var n int
		for i := 0; i < b.N; i++ {
			m, ok := mgr.CachedMeta("bench_meta")
			if !ok {
				b.Fatal("missing")
			}
			n += len(m.Indexes)
		}
		if n == -1 {
			b.Fatal(n)
		}
	})
}

func BenchmarkTxnInsertBatchAndRebase_PooledState(b *testing.B) {
	ctx := context.Background()
	_, mgr, col := w7_1383_openNativeManager(b, "bench_pool", nil)
	const batchN = 64
	rebaseIDs := w7_1383_makeSortedIDs(batchN)
	w7_1383_seedRows(b, col, rebaseIDs, 1)

	updatedDocs := make([][]byte, batchN)
	for i, id := range rebaseIDs {
		updatedDocs[i] = w7_1383_makeBSONDoc(b, string(id), int64(1000+i))
	}

	insIDs := make([][]byte, batchN)
	insDocs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		id := fmt.Sprintf("ins_%08d", i)
		insIDs[i] = []byte(id)
		insDocs[i] = w7_1383_makeBSONDoc(b, id, int64(i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		if err := tx.InsertBatch("bench_pool", insIDs, insDocs); err != nil {
			_ = tx.Abort()
			b.Fatal(err)
		}
		for j, id := range rebaseIDs {
			doc := updatedDocs[j]
			if _, _, err := tx.StageReadCommittedRebase("bench_pool", id, func([]byte) ([]byte, bool, error) {
				return doc, true, nil
			}); err != nil {
				_ = tx.Abort()
				b.Fatal(err)
			}
		}
		if err := tx.Abort(); err != nil {
			b.Fatal(err)
		}
	}
	_ = ctx
}
