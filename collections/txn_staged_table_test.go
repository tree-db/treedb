package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

func testStagedFromMap(m map[string]txnStagedWrite) txnStagedTable {
	var t txnStagedTable
	if len(m) == 0 {
		return t
	}
	t.ensure(len(m), nil, nil, nil)
	for k, w := range m {
		t.setWriteString(k, w)
	}
	return t
}

func TestTxnStagedTable_SortedUnsortedOverwriteAndPoolReset(t *testing.T) {
	// 1. <= 4 distinct keys stay in linear-scan mode (zero hash table allocation).
	var tbl txnStagedTable
	tbl.ensure(4, nil, nil, nil)
	for i := 0; i < 4; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		tbl.captureBaselineBytes(k, txnSnapBaseline{existed: i%2 == 1, baseSeq: uint64(i + 1)})
		tbl.setWriteBytes(k, txnStagedWrite{
			op:       txnOpPut,
			changeOp: txnChangeOpInsert,
			docID:    append([]byte(nil), k...),
			document: []byte(fmt.Sprintf(`{"i":%d}`, i)),
		})
	}
	if tbl.buckets != nil {
		t.Fatalf("expected buckets == nil for <= %d keys, got len=%d", txnStagedLinearThreshold, len(tbl.buckets))
	}
	if !tbl.strictlySorted() {
		t.Fatalf("expected strictlySorted == true for ascending inserts")
	}
	if tbl.writesLen() != 4 || tbl.baselinesLen() != 4 || tbl.len() != 4 {
		t.Fatalf("counts mismatch: writes=%d baselines=%d len=%d", tbl.writesLen(), tbl.baselinesLen(), tbl.len())
	}

	// Overwriting an existing key MUST update in place, preserve its original
	// baseline, keep strictlySorted == true, and NOT allocate buckets.
	tbl.captureBaselineBytes([]byte("k-0001"), txnSnapBaseline{existed: false, baseSeq: 999})
	prev, hadPrev, err := tbl.setWriteBytes([]byte("k-0001"), txnStagedWrite{
		op:       txnOpPut,
		changeOp: txnChangeOpUpdate,
		docID:    []byte("k-0001"),
		document: []byte(`{"i":101}`),
	})
	if err != nil {
		t.Fatalf("setWriteBytes overwrite: %v", err)
	}
	if !hadPrev || string(prev.document) != `{"i":1}` {
		t.Fatalf("overwrite prev mismatch: hadPrev=%v prev=%q", hadPrev, prev.document)
	}
	if b, ok := tbl.getBaselineBytes([]byte("k-0001")); !ok || !b.existed || b.baseSeq != 2 {
		t.Fatalf("overwrite clobbered baseline: ok=%v b=%+v", ok, b)
	}
	if !tbl.strictlySorted() || tbl.buckets != nil || tbl.len() != 4 {
		t.Fatalf("overwrite perturbed invariants: sorted=%v buckets=%v len=%d", tbl.strictlySorted(), tbl.buckets != nil, tbl.len())
	}

	// 2. 5th distinct key promotes to open-addressed uint32 index (load <= 0.5).
	k4 := []byte("k-0004")
	tbl.setWriteBytes(k4, txnStagedWrite{op: txnOpDelete, docID: append([]byte(nil), k4...)})
	tbl.captureBaselineBytes(k4, txnSnapBaseline{existed: true, baseSeq: 5})
	if tbl.buckets == nil || len(tbl.buckets) < tbl.len()*2 {
		t.Fatalf("expected power-of-two buckets with load <= 0.5 after 5th key, got len=%d buckets=%d", tbl.len(), len(tbl.buckets))
	}
	if !tbl.strictlySorted() {
		t.Fatalf("expected strictlySorted == true after ascending 5th key")
	}

	// 3. Strictly sorted prepareNativeCommitLocked takes 0-comparison fast path.
	rbHandle := &txnRebaseBatchHandle{}
	k5 := []byte("k-0005")
	tbl.setWriteBytes(k5, txnStagedWrite{op: txnOpPut, docID: append([]byte(nil), k5...), document: []byte(`{"rb":1}`), rebaseBatch: rbHandle})
	tbl.captureBaselineBytes(k5, txnSnapBaseline{existed: true, baseSeq: 6})

	stSorted := &txnCollectionState{
		name:      "sorted_col",
		hasWrites: true,
		staged:    tbl,
	}
	txSorted := &Transaction{
		collections: map[string]*txnCollectionState{"sorted_col": stSorted},
	}
	prepSorted := txSorted.prepareNativeCommitLocked()
	if prepSorted.lastSortComparisons != 0 {
		releaseNativeCommitPrep(prepSorted)
		t.Fatalf("expected 0 sort comparisons on strictly sorted table, got %d", prepSorted.lastSortComparisons)
	}
	if len(prepSorted.batches) != 1 {
		releaseNativeCommitPrep(prepSorted)
		t.Fatalf("expected 1 batch, got %d", len(prepSorted.batches))
	}
	b := prepSorted.batches[0]
	if len(b.insertIDs) != 2 || string(b.insertIDs[0]) != "k-0000" || string(b.insertIDs[1]) != "k-0002" {
		releaseNativeCommitPrep(prepSorted)
		t.Fatalf("unexpected insertIDs: %q", b.insertIDs)
	}
	if len(b.replaceIDs) != 2 || string(b.replaceIDs[0]) != "k-0001" || string(b.replaceIDs[1]) != "k-0003" {
		releaseNativeCommitPrep(prepSorted)
		t.Fatalf("unexpected replaceIDs: %q", b.replaceIDs)
	}
	if len(b.deleteIDs) != 1 || string(b.deleteIDs[0]) != "k-0004" {
		releaseNativeCommitPrep(prepSorted)
		t.Fatalf("unexpected deleteIDs: %q", b.deleteIDs)
	}
	if len(b.rebaseKeys) != 1 || b.rebaseKeys[0] != "k-0005" {
		releaseNativeCommitPrep(prepSorted)
		t.Fatalf("unexpected rebaseKeys: %q", b.rebaseKeys)
	}
	releaseNativeCommitPrep(prepSorted)

	// 4. Out-of-order write clears strictlySorted; prepareNativeCommitLocked sorts accurately.
	stSorted.staged.setWriteBytes([]byte("a-0000"), txnStagedWrite{op: txnOpPut, docID: []byte("a-0000"), document: []byte(`{"a":0}`)})
	stSorted.staged.captureBaselineBytes([]byte("a-0000"), txnSnapBaseline{existed: false, baseSeq: 7})
	if stSorted.staged.strictlySorted() {
		t.Fatalf("expected strictlySorted == false after out-of-order insert")
	}
	prepUnsorted := txSorted.prepareNativeCommitLocked()
	if prepUnsorted.lastSortComparisons == 0 {
		releaseNativeCommitPrep(prepUnsorted)
		t.Fatalf("expected > 0 sort comparisons on unsorted table")
	}
	bu := prepUnsorted.batches[0]
	if len(bu.insertIDs) != 3 || string(bu.insertIDs[0]) != "a-0000" || string(bu.insertIDs[1]) != "k-0000" || string(bu.insertIDs[2]) != "k-0002" {
		releaseNativeCommitPrep(prepUnsorted)
		t.Fatalf("unsorted insertIDs not sorted: %q", bu.insertIDs)
	}
	releaseNativeCommitPrep(prepUnsorted)

	// 5. End-to-end RYOW point Get & Scan visibility
	//    across mixed out-of-order Insert/Update/Delete/rebase transitions.
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "ryow_col")
	col := cols[0]
	for _, id := range []string{"m-01", "m-03", "m-05", "m-07"} {
		if _, err := col.Insert([]byte(id), []byte(fmt.Sprintf(`{"balance":10,"id":%q}`, id))); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	// Out-of-order mutations:
	if _, err := tx.Insert("ryow_col", []byte("m-08"), []byte(`{"balance":80,"id":"m-08"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Insert("ryow_col", []byte("m-02"), []byte(`{"balance":20,"id":"m-02"}`)); err != nil {
		t.Fatal(err)
	}
	if ok, err := tx.Delete("ryow_col", []byte("m-05")); err != nil || !ok {
		t.Fatalf("Delete m-05: ok=%v err=%v", ok, err)
	}
	if ok, chg, err := tx.Update("ryow_col", []byte("m-03"), func(cur []byte) ([]byte, bool, error) {
		return []byte(`{"balance":33,"id":"m-03"}`), true, nil
	}); err != nil || !ok || !chg {
		t.Fatalf("Update m-03: ok=%v chg=%v err=%v", ok, chg, err)
	}
	if ok, chg, err := tx.StageReadCommittedRebase("ryow_col", []byte("m-07"), rebaseAddDelta(7, 0, nil)); err != nil || !ok || !chg {
		t.Fatalf("StageReadCommittedRebase m-07: ok=%v chg=%v err=%v", ok, chg, err)
	}
	if ok, err := tx.Delete("ryow_col", []byte("m-02")); err != nil || !ok {
		t.Fatalf("Delete staged insert m-02: ok=%v err=%v", ok, err)
	}
	if _, err := tx.Insert("ryow_col", []byte("m-02"), []byte(`{"balance":22,"id":"m-02"}`)); err != nil {
		t.Fatal(err)
	}

	got02, err := tx.Get("ryow_col", []byte("m-02"))
	if err != nil || string(got02) != `{"balance":22,"id":"m-02"}` {
		t.Fatalf("Get m-02 = %q err=%v", got02, err)
	}
	if got05, err := tx.Get("ryow_col", []byte("m-05")); err != nil || got05 != nil {
		t.Fatalf("Get deleted m-05 = %q err=%v", got05, err)
	}

	var scanned []string
	if _, err := tx.Scan("ryow_col", 32, func(rec DocumentRecord) (bool, error) {
		scanned = append(scanned, string(rec.ID))
		return true, nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	wantScan := []string{"m-01", "m-02", "m-03", "m-07", "m-08"}
	if fmt.Sprint(scanned) != fmt.Sprint(wantScan) {
		t.Fatalf("Scan IDs = %v, want %v", scanned, wantScan)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 6. Pool reset hygiene: zero retained GC pointers + oversized entries & arena drop.
	stPool := &txnCollectionState{}
	stPool.ensureStagedTable(8)
	stPool.staged.setWriteBytes([]byte("p1"), txnStagedWrite{
		op:            txnOpPut,
		docID:         []byte("p1"),
		document:      []byte(`{"v":1}`),
		priorDocument: []byte(`{"v":0}`),
		rebaseInput:   []byte(`{"v":0}`),
		rebaseBatch:   &txnRebaseBatchHandle{},
	})
	stPool.staged.captureBaselineBytes([]byte("p1"), txnSnapBaseline{existed: true, baseSeq: 3, doc: []byte(`{"v":0}`)})
	putTxnCollectionState(stPool)
	for i, e := range stPool.pooledStagedEntries[:cap(stPool.pooledStagedEntries)] {
		if e.hasWrite || e.hasBaseline || e.write.docID != nil || e.write.document != nil ||
			e.write.priorDocument != nil || e.write.rebaseInput != nil || e.write.rebaseBatch != nil || e.baseline.doc != nil {
			t.Fatalf("pooled entry[%d] retained non-zero reference: %+v", i, e)
		}
	}

	// Oversized keyArena (> 64 KiB) with bounded entry count must drop keyArena while resetting active fields.
	stBigArena := &txnCollectionState{}
	stBigArena.ensureStagedTable(8)
	bigKey := bytes.Repeat([]byte("a"), txnCollectionStatePoolMaxArenaCap+128)
	stBigArena.staged.setWriteBytes(bigKey, txnStagedWrite{op: txnOpPut, docID: bigKey, document: []byte(`{}`)})
	if cap(stBigArena.staged.keyArena) <= txnCollectionStatePoolMaxArenaCap {
		t.Fatalf("expected keyArena cap > %d, got %d", txnCollectionStatePoolMaxArenaCap, cap(stBigArena.staged.keyArena))
	}
	putTxnCollectionState(stBigArena)
	if stBigArena.pooledStagedKeyArena != nil {
		t.Fatalf("expected oversized keyArena dropped on pool reset, got cap=%d", cap(stBigArena.pooledStagedKeyArena))
	}
	if stBigArena.pooledStagedEntries == nil {
		t.Fatalf("expected bounded entries slice retained when only keyArena exceeded cap")
	}

	// Oversized entries (> 8192) must drop both entries and buckets.
	stBigEntries := &txnCollectionState{}
	stBigEntries.ensureStagedTable(txnCollectionStatePoolMaxMapLen + 1)
	stBigEntries.staged.setWriteBytes([]byte("only"), txnStagedWrite{op: txnOpPut, docID: []byte("only")})
	putTxnCollectionState(stBigEntries)
	if stBigEntries.pooledStagedEntries != nil || stBigEntries.pooledStagedBuckets != nil {
		t.Fatalf("expected oversized entries and buckets dropped on pool reset")
	}
}

func TestTxnStagedTable_SavepointRollbackParity(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "acct", true)
	elrMustSeedBalance(t, mgr, "acct", "r1", 100)
	elrMustSeedBalance(t, mgr, "acct", "r2", 200)
	elrMustSeedBalance(t, mgr, "acct", "ro", 300)

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Abort() }()

	// Seed a baseline-only entry (not written) and verify B1's snapNonTxn* capture.
	if _, err := tx.Get("acct", []byte("ro")); err != nil {
		t.Fatal(err)
	}
	tx.mu.Lock()
	st := tx.collectionState("acct")
	st.ensureStagedTable(4)
	st.staged.captureBaselineBytes([]byte("ro"), txnSnapBaseline{existed: true, baseSeq: tx.startSeq, doc: []byte(`{"balance":300}`)})
	wantToken := encodeSnapNonTxnCleanToken(11, 11, true)
	st.snapNonTxnCleanToken = wantToken
	st.snapNonTxnDocGen = 77
	st.snapNonTxnDocGenSet = true
	tx.mu.Unlock()

	if err := tx.Savepoint("sp0"); err != nil {
		t.Fatal(err)
	}

	// Insert -> Update -> Delete across nested savepoints.
	if _, err := tx.Insert("acct", []byte("ins1"), []byte(`{"balance":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatal(err)
	}
	// Mutate B1's snapNonTxn* fields after sp1 (when 'acct' IS in sp.collections)
	// to verify RollbackToSavepoint unconditionally restores all 3 fields.
	tx.mu.Lock()
	st.snapNonTxnCleanToken = encodeSnapNonTxnCleanToken(99, 100, false)
	st.snapNonTxnDocGen = 88
	st.snapNonTxnDocGenSet = false
	tx.mu.Unlock()
	if ok, chg, err := tx.Update("acct", []byte("ins1"), func(cur []byte) ([]byte, bool, error) {
		return []byte(`{"balance":2}`), true, nil
	}); err != nil || !ok || !chg {
		t.Fatalf("Update ins1: ok=%v chg=%v err=%v", ok, chg, err)
	}
	if err := tx.Savepoint("sp2"); err != nil {
		t.Fatal(err)
	}
	if ok, err := tx.Delete("acct", []byte("ins1")); err != nil || !ok {
		t.Fatalf("Delete ins1: ok=%v err=%v", ok, err)
	}

	// StageRebase -> StageRebase -> Delete on r1 inside sp2.
	if ok, chg, err := tx.StageReadCommittedRebase("acct", []byte("r1"), rebaseAddDelta(10, 0, nil)); err != nil || !ok || !chg {
		t.Fatalf("rebase1 r1: ok=%v chg=%v err=%v", ok, chg, err)
	}
	if err := tx.Savepoint("sp3"); err != nil {
		t.Fatal(err)
	}
	if ok, chg, err := tx.StageReadCommittedRebase("acct", []byte("r1"), rebaseAddDelta(25, 0, nil)); err != nil || !ok || !chg {
		t.Fatalf("rebase2 r1: ok=%v chg=%v err=%v", ok, chg, err)
	}
	if ok, err := tx.Delete("acct", []byte("r1")); err != nil || !ok {
		t.Fatalf("Delete r1: ok=%v err=%v", ok, err)
	}

	// Rollback to sp3: r1 should be back at 110 (single rebase), ins1 still deleted.
	if err := tx.RollbackToSavepoint("sp3"); err != nil {
		t.Fatal(err)
	}
	if got, err := tx.Get("acct", []byte("r1")); err != nil || decodeRebaseBalance(t, got) != 110 {
		t.Fatalf("after sp3 rollback r1 = %q err=%v, want 110", got, err)
	}
	if got, err := tx.Get("acct", []byte("ins1")); err != nil || got != nil {
		t.Fatalf("after sp3 rollback ins1 = %q err=%v, want nil", got, err)
	}

	// Rollback to sp2: ins1 back at balance=2, r1 back at 100 (and no ghost write/baseline for r1).
	if err := tx.RollbackToSavepoint("sp2"); err != nil {
		t.Fatal(err)
	}
	if got, err := tx.Get("acct", []byte("ins1")); err != nil || string(got) != `{"balance":2}` {
		t.Fatalf("after sp2 rollback ins1 = %q err=%v, want balance=2", got, err)
	}
	if got, err := tx.Get("acct", []byte("r1")); err != nil || decodeRebaseBalance(t, got) != 100 {
		t.Fatalf("after sp2 rollback r1 = %q err=%v, want 100", got, err)
	}
	tx.mu.Lock()
	if st.staged.hasWriteBytes([]byte("r1")) || st.staged.hasBaselineBytes([]byte("r1")) {
		tx.mu.Unlock()
		t.Fatalf("expected rolled-back r1 removed cleanly (no write/baseline ghost)")
	}
	if b, ok := st.staged.getBaselineBytes([]byte("ro")); !ok || !b.existed {
		tx.mu.Unlock()
		t.Fatalf("expected baseline-only entry 'ro' preserved across sp2 rollback")
	}
	tx.mu.Unlock()

	// Rollback to sp1: ins1 back at balance=1 and all 5 B1 snapNonTxn* fields restored unconditionally!
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatal(err)
	}
	if got, err := tx.Get("acct", []byte("ins1")); err != nil || string(got) != `{"balance":1}` {
		t.Fatalf("after sp1 rollback ins1 = %q err=%v, want balance=1", got, err)
	}
	tx.mu.Lock()
	if st.snapNonTxnCleanToken != wantToken || st.snapNonTxnDocGen != 77 || !st.snapNonTxnDocGenSet {
		tx.mu.Unlock()
		t.Fatalf("B1 snapNonTxn* not restored unconditionally on sp1 rollback: token=%d want=%d docGen=%d set=%v",
			st.snapNonTxnCleanToken, wantToken, st.snapNonTxnDocGen, st.snapNonTxnDocGenSet)
	}
	tx.mu.Unlock()

	// Rollback to sp0: ins1 & r1 completely removed (zero ghost entries),
	// baseline-only 'ro' preserved.
	if err := tx.RollbackToSavepoint("sp0"); err != nil {
		t.Fatal(err)
	}
	tx.mu.Lock()
	if st.staged.writesLen() != 0 {
		tx.mu.Unlock()
		t.Fatalf("expected 0 writes after sp0 rollback, got %d", st.staged.writesLen())
	}
	if st.staged.hasBaselineBytes([]byte("ins1")) || st.staged.hasBaselineBytes([]byte("r1")) {
		tx.mu.Unlock()
		t.Fatalf("expected rolled-back baselines dropped cleanly after sp0 rollback")
	}
	if st.staged.baselinesLen() != 1 || !st.staged.hasBaselineBytes([]byte("ro")) {
		tx.mu.Unlock()
		t.Fatalf("expected exactly baseline-only 'ro' after sp0 rollback, got baselines=%d", st.staged.baselinesLen())
	}
	if !st.staged.strictlySorted() {
		tx.mu.Unlock()
		t.Fatalf("expected strictlySorted == true after sp0 rollback")
	}
	tx.mu.Unlock()

	// Note: Test sp0 collection state where collection had zero writes at sp0
	// (saved into sp.collections? No, Savepoint skips untouched collections — verify
	// direct Savepoint with a write on 'acct' already exercised the full path).
	// Now do a fresh write, commit, and verify DB state matches.
	if _, err := tx.Insert("acct", []byte("final"), []byte(`{"balance":999}`)); err != nil {
		t.Fatalf("Insert final: err=%v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := mustGetRebaseBalance(t, col, "final"); got != 999 {
		t.Fatalf("final balance = %d, want 999", got)
	}
}

func TestTxnStagedTable_StageReplaceAllPreservesBaseline(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "acct", true)
	elrMustSeedBalance(t, mgr, "acct", "k1", 100)
	elrMustSeedBalance(t, mgr, "acct", "k2", 200)

	// tx1 reads k1 at E0 with TrackReadSet enabled (capturing baseline at E0).
	tx1, err := mgr.BeginTransaction(TransactionOptions{
		Isolation:    IsolationReadCommitted,
		TrackReadSet: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1.Abort() }()

	if _, err := tx1.Get("acct", []byte("k1")); err != nil {
		t.Fatalf("tx1.Get k1: %v", err)
	}
	// Read a missing key as well to verify its negative baseline survives too.
	if doc, err := tx1.Get("acct", []byte("k_missing")); err != nil || doc != nil {
		t.Fatalf("tx1.Get k_missing: doc=%q err=%v", doc, err)
	}

	// Concurrent commit updates k1 to 200 after E0.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Replace("acct", []byte("k1"), []byte(`{"balance":200}`)); err != nil {
		_ = tx2.Abort()
		t.Fatal(err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// RefreshSnapshot retains baselines for tracked reads (k1 and k_missing).
	if err := tx1.RefreshSnapshot(); err != nil {
		t.Fatalf("tx1.RefreshSnapshot: %v", err)
	}

	// StageReplaceAllDocuments must call clearAllWrites() (NOT clearKeepCap()),
	// preserving E0 baselines on k1 and k_missing.
	if err := tx1.StageReplaceAllDocuments("acct", []DocumentRecord{
		{ID: []byte("k1"), Document: []byte(`{"balance":101}`)},
		{ID: []byte("k2"), Document: []byte(`{"balance":201}`)},
	}); err != nil {
		t.Fatalf("StageReplaceAllDocuments: %v", err)
	}

	tx1.mu.Lock()
	st1 := tx1.collectionState("acct")
	b1, ok1 := st1.staged.getBaselineBytes([]byte("k1"))
	bMiss, okMiss := st1.staged.getBaselineBytes([]byte("k_missing"))
	tx1.mu.Unlock()
	if !ok1 || !b1.existed || string(b1.doc) != `{"balance":100}` {
		t.Fatalf("expected E0 baseline for k1 preserved, got ok=%v b=%+v doc=%q", ok1, b1, b1.doc)
	}
	if !okMiss || bMiss.existed {
		t.Fatalf("expected negative baseline for k_missing preserved, got ok=%v b=%+v", okMiss, bMiss)
	}

	// Commit MUST catch the E0 conflict on k1.
	if err := tx1.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict from preserved E0 baseline, got %v", err)
	}
	if got := mustGetRebaseBalance(t, col, "k1"); got != 200 {
		t.Fatalf("expected concurrent k1=200 preserved after conflict, got %d", got)
	}
}

func TestTxnStagedTable_BucketRetentionAndArenaKeyIsolation(t *testing.T) {
	// Verify bucket backing slice is retained across removeDeadEntry/compact/restoreFromSavepoint
	// and recovered by resetForPool instead of dropped to nil.
	st := &txnCollectionState{}
	st.ensureStagedTable(16)
	origBucketCap := cap(st.staged.buckets)
	if origBucketCap == 0 {
		t.Fatalf("expected non-zero initial bucket cap for initCap=16")
	}
	for i := 0; i < 10; i++ {
		k := []byte(fmt.Sprintf("bk-%02d", i))
		st.staged.setWriteBytes(k, txnStagedWrite{op: txnOpPut, docID: append([]byte(nil), k...)})
	}
	for i := 0; i < 10; i++ {
		k := []byte(fmt.Sprintf("bk-%02d", i))
		st.staged.deleteWriteBytes(k)
	}
	if len(st.staged.buckets) != 0 || cap(st.staged.buckets) < origBucketCap {
		t.Fatalf("expected linear len==0 with retained cap>=%d after delete-all, got len=%d cap=%d",
			origBucketCap, len(st.staged.buckets), cap(st.staged.buckets))
	}
	// Restore empty savepoint keeps cap intact.
	st.staged.restoreFromSavepoint(nil, nil)
	if len(st.staged.buckets) != 0 || cap(st.staged.buckets) < origBucketCap {
		t.Fatalf("expected retained bucket cap after restoreFromSavepoint(nil), got len=%d cap=%d",
			len(st.staged.buckets), cap(st.staged.buckets))
	}
	putTxnCollectionState(st)
	if st.pooledStagedBuckets == nil || cap(st.pooledStagedBuckets) < origBucketCap || len(st.pooledStagedBuckets) != 0 {
		t.Fatalf("expected resetForPool to recover pooledStagedBuckets cap>=%d len==0, got len=%d cap=%d",
			origBucketCap, len(st.pooledStagedBuckets), cap(st.pooledStagedBuckets))
	}

	// Verify keyInArena detects arena-backed strings and rejects external strings.
	var tbl txnStagedTable
	tbl.ensure(4, nil, nil, nil)
	tbl.captureBaselineBytes([]byte("arena-key"), txnSnapBaseline{existed: true})
	arenaStr := tbl.keyString(0)
	if !tbl.keyInArena(arenaStr) {
		t.Fatalf("expected keyInArena(arenaStr) == true")
	}
	if tbl.keyInArena("external-key") {
		t.Fatalf("expected keyInArena(external) == false")
	}

	// Verify prefix sort produces exact ordering including shared 8-byte prefixes and short keys.
	var sortTbl txnStagedTable
	sortTbl.ensure(16, nil, nil, nil)
	keys := []string{"doc-00009999", "doc-00000002", "doc-00000001", "doc-00000001a", "doc-00000000", "doc-00001234"}
	for _, k := range keys {
		sortTbl.setWriteString(k, txnStagedWrite{op: txnOpPut, docID: []byte(k)})
	}
	items, comps := sortTbl.appendSortedWriteItems(nil)
	if comps == 0 {
		t.Fatalf("expected > 0 comparisons for unsorted keys")
	}
	wantOrder := []string{"doc-00000000", "doc-00000001", "doc-00000001a", "doc-00000002", "doc-00001234", "doc-00009999"}
	for i, it := range items {
		got := string(sortTbl.keyBytes(int(it.idx)))
		if got != wantOrder[i] {
			t.Fatalf("sorted[%d] = %q, want %q", i, got, wantOrder[i])
		}
	}
}

func TestTxnStagedTable_PooledBucketsResliceClearsStale(t *testing.T) {
	var tbl txnStagedTable
	tbl.ensure(32, nil, nil, nil)
	if len(tbl.buckets) < 64 {
		t.Fatalf("expected buckets len >= 64, got %d", len(tbl.buckets))
	}
	// Populate enough entries to scatter non-zero tagged entries throughout buckets[0:64].
	for i := 0; i < 24; i++ {
		k := []byte(fmt.Sprintf("stale-bucket-%03d", i))
		if _, _, err := tbl.setWriteBytes(k, txnStagedWrite{op: txnOpPut, docID: append([]byte(nil), k...)}); err != nil {
			t.Fatalf("setWriteBytes(%s): %v", k, err)
		}
	}
	// Delete down to 6 live entries and compact so rehash shrinks len(buckets)
	// (e.g. to 16) without shrinking cap(buckets) (64), leaving stale values in [len:cap].
	for i := 6; i < 24; i++ {
		tbl.deleteWriteBytes([]byte(fmt.Sprintf("stale-bucket-%03d", i)))
	}
	tbl.compact()
	if cap(tbl.buckets) < 64 || len(tbl.buckets) >= cap(tbl.buckets) {
		t.Fatalf("expected shrunk len < cap >= 64 after compact, got len=%d cap=%d", len(tbl.buckets), cap(tbl.buckets))
	}
	// Return to pool (resetForPool only clears [:len(buckets)]) and reuse with a
	// larger initCap so ensure reslices pooledBuckets[:needBuckets] past old len.
	pe, pb, pa := tbl.resetForPool(false, nil, nil, nil)
	if cap(pb) < 64 {
		t.Fatalf("expected pooled buckets cap >= 64, got %d", cap(pb))
	}
	var reused txnStagedTable
	_, _, usedBuckets, _ := reused.ensure(32, pe, pb, pa)
	if !usedBuckets {
		t.Fatalf("expected ensure to reuse pooled buckets")
	}
	for i, slot := range reused.buckets {
		if slot != txnStagedBucketEmpty {
			t.Fatalf("reused buckets[%d] = %#x, want empty", i, slot)
		}
	}
	// Probing keys that previously lived in the table must cleanly miss without panicking.
	for i := 0; i < 24; i++ {
		k := []byte(fmt.Sprintf("stale-bucket-%03d", i))
		if reused.hasWriteBytes(k) {
			t.Fatalf("stale hit for %q in reused table", k)
		}
	}
}

func TestTxnSerializableSavepointRollbackKeepsReadBaseline(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "ser_sp")
	col := cols[0]
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}

	// IsolationSerializable with TrackReadSet: false MUST still keep baselines
	// for read keys across savepoint rollback.
	tx, err := mgr.BeginTransaction(TransactionOptions{
		Isolation:    IsolationSerializable,
		TrackReadSet: false,
	})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if got, err := tx.Get("ser_sp", []byte("k1")); err != nil || string(got) != `{"v":1}` {
		t.Fatalf("Get k1 = %q err=%v", got, err)
	}
	if ok, err := tx.Replace("ser_sp", []byte("k1"), []byte(`{"v":10}`)); err != nil || !ok {
		t.Fatalf("Replace k1 ok=%v err=%v", ok, err)
	}
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	tx.mu.Lock()
	st := tx.lookupColLocked("ser_sp")
	hasBase := st != nil && st.staged.hasBaselineString("k1")
	hasWrite := st != nil && st.staged.hasWriteString("k1")
	tx.mu.Unlock()
	if !hasBase {
		t.Fatalf("expected k1 baseline retained after SERIALIZABLE savepoint rollback")
	}
	if hasWrite {
		t.Fatalf("expected k1 write discarded after savepoint rollback")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("clean SERIALIZABLE Commit after rollback failed: %v", err)
	}

	// Same scenario with a concurrent writer updating k1 MUST detect ErrTxnConflict.
	tx2, err := mgr.BeginTransaction(TransactionOptions{
		Isolation:    IsolationSerializable,
		TrackReadSet: false,
	})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if err := tx2.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint tx2: %v", err)
	}
	if _, err := tx2.Get("ser_sp", []byte("k1")); err != nil {
		t.Fatalf("Get k1 tx2: %v", err)
	}
	if ok, err := tx2.Replace("ser_sp", []byte("k1"), []byte(`{"v":20}`)); err != nil || !ok {
		t.Fatalf("Replace k1 tx2 ok=%v err=%v", ok, err)
	}
	if err := tx2.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint tx2: %v", err)
	}
	// Write a different key (k2) so tx2 is a read-then-write SERIALIZABLE txn;
	// the retained read baseline on k1 MUST catch the concurrent update to k1.
	if ok, err := tx2.Replace("ser_sp", []byte("k2"), []byte(`{"v":22}`)); err != nil || !ok {
		t.Fatalf("Replace k2 tx2 ok=%v err=%v", ok, err)
	}
	if ok, err := col.Replace([]byte("k1"), []byte(`{"v":99}`)); err != nil || !ok {
		t.Fatalf("concurrent Replace k1 ok=%v err=%v", ok, err)
	}
	if err := tx2.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict after concurrent write to read key rolled back in SERIALIZABLE, got %v", err)
	}
}

func TestTxnStagedTable_CompactRepacksKeyArenaWithSurvivingBaseline(t *testing.T) {
	var tbl txnStagedTable
	tbl.ensure(16, nil, nil, nil)
	// Keep one surviving baseline entry so dst > 0 during every compaction.
	if _, err := tbl.captureBaselineBytes([]byte("keep"), txnSnapBaseline{existed: true, baseSeq: 42, doc: []byte(`{"k":1}`)}); err != nil {
		t.Fatalf("captureBaselineBytes(keep): %v", err)
	}
	var maxLen, maxCap int
	for round := 0; round < 200; round++ {
		for j := 0; j < 16; j++ {
			k := []byte(fmt.Sprintf("ephemeral-round-%04d-item-%02d-padding", round, j))
			if _, _, err := tbl.setWriteBytes(k, txnStagedWrite{op: txnOpPut, docID: append([]byte(nil), k...)}); err != nil {
				t.Fatalf("setWriteBytes: %v", err)
			}
		}
		tbl.clearAllWrites()
		if len(tbl.keyArena) > maxLen {
			maxLen = len(tbl.keyArena)
		}
		if cap(tbl.keyArena) > maxCap {
			maxCap = cap(tbl.keyArena)
		}
		if b, ok := tbl.getBaselineBytes([]byte("keep")); !ok || !b.existed || b.baseSeq != 42 {
			t.Fatalf("round %d: surviving baseline corrupted: ok=%v b=%+v", round, ok, b)
		}
	}
	if tbl.len() != 1 || len(tbl.keyArena) != len("keep") {
		t.Fatalf("expected compacted arena with only 'keep', got live=%d len(keyArena)=%d", tbl.len(), len(tbl.keyArena))
	}
	// Without repacking, 200 rounds * 16 * ~35B = ~112 KiB. With repacking it stays ~1 KiB.
	if maxLen > 2048 || maxCap > 4096 {
		t.Fatalf("keyArena grew unbounded across rollback rounds: maxLen=%d maxCap=%d", maxLen, maxCap)
	}
	// Also test hash-table mode (> txnStagedLinearThreshold surviving baselines)
	// verifies bucket offsets are rebuilt cleanly after keyArena repack.
	for i := 0; i < 6; i++ {
		k := []byte(fmt.Sprintf("keep-%02d", i))
		if _, err := tbl.captureBaselineBytes(k, txnSnapBaseline{existed: true, baseSeq: uint64(100 + i)}); err != nil {
			t.Fatalf("captureBaselineBytes(%s): %v", k, err)
		}
	}
	for round := 0; round < 50; round++ {
		for j := 0; j < 16; j++ {
			k := []byte(fmt.Sprintf("tmp-hash-%04d-%02d-0123456789abcdef", round, j))
			if _, _, err := tbl.setWriteBytes(k, txnStagedWrite{op: txnOpPut, docID: append([]byte(nil), k...)}); err != nil {
				t.Fatalf("setWriteBytes: %v", err)
			}
		}
		tbl.clearAllWrites()
	}
	for i := 0; i < 6; i++ {
		k := []byte(fmt.Sprintf("keep-%02d", i))
		if b, ok := tbl.getBaselineBytes(k); !ok || b.baseSeq != uint64(100+i) {
			t.Fatalf("hash-mode baseline %q lost after repack: ok=%v b=%+v", k, ok, b)
		}
	}
}

func TestTxnStagedTable_EntryLimitReturnsErrorWithoutMutation(t *testing.T) {
	prevLimit := txnStagedMaxEntries
	txnStagedMaxEntries = 6
	defer func() { txnStagedMaxEntries = prevLimit }()

	var tbl txnStagedTable
	tbl.ensure(8, nil, nil, nil)
	for i := 0; i < 6; i++ {
		k := []byte(fmt.Sprintf("lim-%02d", i))
		if _, _, err := tbl.setWriteBytes(k, txnStagedWrite{op: txnOpPut, docID: append([]byte(nil), k...), document: []byte(`{"v":1}`)}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	// Snapshot internal state before overflow attempts.
	entriesBefore := len(tbl.entries)
	arenaBefore := len(tbl.keyArena)
	writesBefore := tbl.writesLen()
	baselinesBefore := tbl.baselinesLen()

	newKey := []byte("lim-overflow")
	if _, _, err := tbl.setWriteBytes(newKey, txnStagedWrite{op: txnOpPut, docID: newKey}); !errors.Is(err, errTxnStagedEntryLimit) {
		t.Fatalf("setWriteBytes overflow err = %v, want %v", err, errTxnStagedEntryLimit)
	}
	if _, _, err := tbl.setWriteAndBaselineBytes(newKey, txnStagedWrite{op: txnOpPut, docID: newKey}, txnSnapBaseline{existed: true}, true); !errors.Is(err, errTxnStagedEntryLimit) {
		t.Fatalf("setWriteAndBaselineBytes overflow err = %v, want %v", err, errTxnStagedEntryLimit)
	}
	if _, err := tbl.captureBaselineBytes(newKey, txnSnapBaseline{existed: true}); !errors.Is(err, errTxnStagedEntryLimit) {
		t.Fatalf("captureBaselineBytes overflow err = %v, want %v", err, errTxnStagedEntryLimit)
	}
	if err := tbl.putBaselineBytes(newKey, txnSnapBaseline{existed: true}); !errors.Is(err, errTxnStagedEntryLimit) {
		t.Fatalf("putBaselineBytes overflow err = %v, want %v", err, errTxnStagedEntryLimit)
	}
	if len(tbl.entries) != entriesBefore || len(tbl.keyArena) != arenaBefore || tbl.writesLen() != writesBefore || tbl.baselinesLen() != baselinesBefore {
		t.Fatalf("overflow mutated table: entries=%d/%d arena=%d/%d writes=%d/%d baselines=%d/%d",
			len(tbl.entries), entriesBefore, len(tbl.keyArena), arenaBefore,
			tbl.writesLen(), writesBefore, tbl.baselinesLen(), baselinesBefore)
	}
	if tbl.hasWriteBytes(newKey) || tbl.hasBaselineBytes(newKey) {
		t.Fatalf("overflow key leaked into staged table")
	}

	// Updating an existing key at the limit MUST still succeed.
	if _, hadPrev, err := tbl.setWriteBytes([]byte("lim-00"), txnStagedWrite{op: txnOpPut, docID: []byte("lim-00"), document: []byte(`{"v":2}`)}); err != nil || !hadPrev {
		t.Fatalf("updating existing key at limit failed: hadPrev=%v err=%v", hadPrev, err)
	}
}

func BenchmarkTxnStageAndPrepareBatches(b *testing.B) {
	for _, n := range []int{4, 256, 4096} {
		for _, order := range []string{"sorted", "random"} {
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%08d", i))
				docs[i] = []byte(fmt.Sprintf(`{"n":%d,"pad":"0123456789abcdef"}`, i))
			}
			if order == "random" {
				rng := rand.New(rand.NewSource(42))
				rng.Shuffle(len(ids), func(i, j int) {
					ids[i], ids[j] = ids[j], ids[i]
					docs[i], docs[j] = docs[j], docs[i]
				})
			}
			b.Run(fmt.Sprintf("n=%d/%s", n, order), func(b *testing.B) {
				b.ReportAllocs()
				st := getTxnCollectionState()
				defer putTxnCollectionState(st)
				tx := &Transaction{
					collections: map[string]*txnCollectionState{"bench": st},
				}
				b.ResetTimer()
				for iter := 0; iter < b.N; iter++ {
					st.name = "bench"
					st.hasWrites = true
					st.ensureStagedTable(n)
					for i := 0; i < n; i++ {
						st.staged.setWriteAndBaselineBytes(ids[i], txnStagedWrite{
							op:       txnOpPut,
							changeOp: txnChangeOpInsert,
							docID:    ids[i],
							document: docs[i],
						}, txnSnapBaseline{existed: i%2 == 1, baseSeq: 1}, true)
					}
					prep := tx.prepareNativeCommitLocked()
					releaseNativeCommitPrep(prep)
					st.staged.clearKeepCap()
					st.hasWrites = false
				}
			})
		}
	}
}
