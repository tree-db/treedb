package collections

import (
	"bytes"
	"context"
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
	prev, hadPrev := tbl.setWriteBytes([]byte("k-0001"), txnStagedWrite{
		op:       txnOpPut,
		changeOp: txnChangeOpUpdate,
		docID:    []byte("k-0001"),
		document: []byte(`{"i":101}`),
	})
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

	// 5. End-to-end RYOW point Get & Scan / BeginCollectionScan / ScanAfter visibility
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

	cur, err := tx.BeginCollectionScan("ryow_col")
	if err != nil {
		t.Fatalf("BeginCollectionScan: %v", err)
	}
	var curIDs []string
	for {
		more, err := cur.NextPage(2, func(rec DocumentRecord) (bool, error) {
			curIDs = append(curIDs, string(rec.ID))
			return true, nil
		})
		if err != nil {
			t.Fatalf("NextPage: %v", err)
		}
		if !more {
			break
		}
	}
	if fmt.Sprint(curIDs) != fmt.Sprint(wantScan) {
		t.Fatalf("BeginCollectionScan IDs = %v, want %v", curIDs, wantScan)
	}

	var afterIDs []string
	if _, err := tx.ScanAfter("ryow_col", []byte("m-02"), 32, func(rec DocumentRecord) (bool, error) {
		afterIDs = append(afterIDs, string(rec.ID))
		return true, nil
	}); err != nil {
		t.Fatalf("ScanAfter: %v", err)
	}
	wantAfter := []string{"m-03", "m-07", "m-08"}
	if fmt.Sprint(afterIDs) != fmt.Sprint(wantAfter) {
		t.Fatalf("ScanAfter IDs = %v, want %v", afterIDs, wantAfter)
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
	st.snapNonTxnBegin = 11
	st.snapNonTxnEnd = 11
	st.snapNonTxnDocGen = 77
	st.snapNonTxnCaptured = true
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
	// to verify RollbackToSavepoint unconditionally restores all 5 fields.
	tx.mu.Lock()
	st.snapNonTxnBegin = 99
	st.snapNonTxnEnd = 100
	st.snapNonTxnDocGen = 88
	st.snapNonTxnCaptured = false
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
	if st.snapNonTxnBegin != 11 || st.snapNonTxnEnd != 11 || st.snapNonTxnDocGen != 77 || !st.snapNonTxnCaptured || !st.snapNonTxnDocGenSet {
		tx.mu.Unlock()
		t.Fatalf("B1 snapNonTxn* not restored unconditionally on sp1 rollback: begin=%d end=%d docGen=%d cap=%v set=%v",
			st.snapNonTxnBegin, st.snapNonTxnEnd, st.snapNonTxnDocGen, st.snapNonTxnCaptured, st.snapNonTxnDocGenSet)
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
						st.staged.captureBaselineBytes(ids[i], txnSnapBaseline{existed: i%2 == 1, baseSeq: 1})
						st.staged.setWriteBytes(ids[i], txnStagedWrite{
							op:       txnOpPut,
							changeOp: txnChangeOpInsert,
							docID:    ids[i],
							document: docs[i],
						})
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
