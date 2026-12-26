package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func w12_3_openTemplateFixture(tb testing.TB, withSecondaryIndex bool) (*backenddb.DB, *CollectionManager, *Collection, *Collection) {
	tb.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.Durability = treedb.DurabilityWALOnRelaxed
	pubDB, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("open semantic db: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	tb.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			tb.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(d)
	tb.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			tb.Errorf("close mgr: %v", err)
		}
	})

	recMeta := &CollectionMeta{
		Name: "w12_3_records",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "qty", Type: RowColInt64},
					{Name: "tag", Type: RowColString},
					{Name: "active", Type: RowColBool},
				},
			},
		},
	}
	if withSecondaryIndex {
		recMeta.Indexes = []IndexDefinition{
			{Name: "idx_tag", Field: "tag", ValueType: IndexValueString},
		}
	}
	if _, err := mgr.CreateCollection(recMeta); err != nil {
		tb.Fatalf("CreateCollection(records): %v", err)
	}
	recCol, err := mgr.OpenCollection(recMeta.Name)
	if err != nil {
		tb.Fatalf("OpenCollection(records): %v", err)
	}

	evMeta := &CollectionMeta{
		Name: "w12_3_events",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "src", Type: RowColInt64},
					{Name: "dst", Type: RowColInt64},
					{Name: "delta", Type: RowColInt64},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(evMeta); err != nil {
		tb.Fatalf("CreateCollection(events): %v", err)
	}
	evCol, err := mgr.OpenCollection(evMeta.Name)
	if err != nil {
		tb.Fatalf("OpenCollection(events): %v", err)
	}
	return d, mgr, recCol, evCol
}

func w12_3_encodeKey(id int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(id)^uint64(1<<63))
	return buf[:]
}

func w12_3_makeRecordDoc(tb testing.TB, id, qty int64, tag string, active bool) []byte {
	tb.Helper()
	raw := []byte(fmt.Sprintf(`{"id":%d,"qty":%d,"tag":%q,"active":%t}`, id, qty, tag, active))
	enc, err := EncodeTemplateV1DocumentJSON(raw)
	if err != nil {
		tb.Fatalf("EncodeTemplateV1DocumentJSON(record): %v", err)
	}
	return enc
}

func w12_3_makeEventDoc(tb testing.TB, id, src, dst, delta int64) []byte {
	tb.Helper()
	raw := []byte(fmt.Sprintf(`{"id":%d,"src":%d,"dst":%d,"delta":%d}`, id, src, dst, delta))
	enc, err := EncodeTemplateV1DocumentJSON(raw)
	if err != nil {
		tb.Fatalf("EncodeTemplateV1DocumentJSON(event): %v", err)
	}
	return enc
}

func w12_3_getJSON(tb testing.TB, col *Collection, id []byte) []byte {
	tb.Helper()
	raw, err := col.Get(id)
	if err != nil {
		tb.Fatalf("col.Get(%s): %v", col.name, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		tb.Fatalf("NewStoredDocumentJSONMaterializer(%s): %v", col.name, err)
	}
	defer func() { _ = mat.Close() }()
	js, err := mat.StoredDocumentJSON(raw)
	if err != nil {
		tb.Fatalf("StoredDocumentJSON(%s): %v", col.name, err)
	}
	return js
}

type w12_3_panicCommitCore struct {
	backenddb.NativeConditionalTxn
	panicAfterBeforeLogical bool
}

func (c *w12_3_panicCommitCore) CommitNative(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (backenddb.NativePublicationResult, error) {
	if c.panicAfterBeforeLogical && native != nil && native.BeforeLogicalInstall != nil {
		native.BeforeLogicalInstall()
	}
	panic("w12_3 injected commit panic")
}

func TestW12_3_CommitNativeHooksAndMultiReplaceNoAliasing(t *testing.T) {
	ctx := context.Background()
	_, mgr, recCol, evCol := w12_3_openTemplateFixture(t, true)

	// Seed 8 records.
	for i := int64(1); i <= 8; i++ {
		if _, err := recCol.Insert(w12_3_encodeKey(i), w12_3_makeRecordDoc(t, i, 1000, fmt.Sprintf("tag_%d", i), true)); err != nil {
			t.Fatalf("seed record %d: %v", i, err)
		}
	}

	// 1. Multi-update + insert in a single MVCC transaction across multiple rounds
	//    verifying pooled NativeJSONTxn / templateScratch / smallDocSlab / inline CRUD plans
	//    never alias across statements or across commits.
	for round := int64(1); round <= 20; round++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("round %d BeginTransaction: %v", round, err)
		}
		idA := w12_3_encodeKey(1)
		idB := w12_3_encodeKey(2)
		idC := w12_3_encodeKey(3)
		docA := w12_3_makeRecordDoc(t, 1, 1000+round*10, fmt.Sprintf("tag_a_%d", round), true)
		docB := w12_3_makeRecordDoc(t, 2, 2000+round*20, fmt.Sprintf("tag_b_%d", round), false)
		docC := w12_3_makeRecordDoc(t, 3, 3000+round*30, fmt.Sprintf("tag_c_%d", round), true)
		evID := w12_3_encodeKey(round)
		evDoc := w12_3_makeEventDoc(t, round, 1, 2, round*5)

		if ok, err := tx.Replace(recCol.name, idA, docA); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("round %d Replace A: ok=%v err=%v", round, ok, err)
		}
		if ok, err := tx.Replace(recCol.name, idB, docB); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("round %d Replace B: ok=%v err=%v", round, ok, err)
		}
		if ok, err := tx.Replace(recCol.name, idC, docC); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("round %d Replace C: ok=%v err=%v", round, ok, err)
		}
		if _, err := tx.Insert(evCol.name, evID, evDoc); err != nil {
			_ = tx.Abort()
			t.Fatalf("round %d Insert event: %v", round, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("round %d Commit: %v", round, err)
		}

		// Verify exact distinct decoded JSON values for all 4 rows.
		gotA := w12_3_getJSON(t, recCol, idA)
		gotB := w12_3_getJSON(t, recCol, idB)
		gotC := w12_3_getJSON(t, recCol, idC)
		gotEv := w12_3_getJSON(t, evCol, evID)
		if !bytes.Contains(gotA, []byte(fmt.Sprintf(`"qty":%d`, 1000+round*10))) || !bytes.Contains(gotA, []byte(fmt.Sprintf(`"tag":"tag_a_%d"`, round))) {
			t.Fatalf("round %d A aliased/corrupt: %s", round, gotA)
		}
		if !bytes.Contains(gotB, []byte(fmt.Sprintf(`"qty":%d`, 2000+round*20))) || !bytes.Contains(gotB, []byte(fmt.Sprintf(`"tag":"tag_b_%d"`, round))) {
			t.Fatalf("round %d B aliased/corrupt: %s", round, gotB)
		}
		if !bytes.Contains(gotC, []byte(fmt.Sprintf(`"qty":%d`, 3000+round*30))) || !bytes.Contains(gotC, []byte(fmt.Sprintf(`"tag":"tag_c_%d"`, round))) {
			t.Fatalf("round %d C aliased/corrupt: %s", round, gotC)
		}
		if !bytes.Contains(gotEv, []byte(fmt.Sprintf(`"delta":%d`, round*5))) {
			t.Fatalf("round %d event aliased/corrupt: %s", round, gotEv)
		}
	}

	// 2. Multiple replaceBatchInto + InsertBatchInto statements inside a single pooled NativeJSONTxn
	//    verify zero aliasing on smallDocSlab & templateArena across statements.
	ntx, err := mgr.nativeJSON.beginPooled(recCol.name, evCol.name)
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	if err := ntx.replaceBatchIntoNoResult(recCol.name, [][]byte{w12_3_encodeKey(4)}, [][]byte{w12_3_makeRecordDoc(t, 4, 4444, "stmt1_tag", true)}); err != nil {
		_ = ntx.releasePooled()
		t.Fatalf("stmt1 replaceBatchIntoNoResult: %v", err)
	}
	if err := ntx.replaceBatchIntoNoResult(recCol.name, [][]byte{w12_3_encodeKey(5)}, [][]byte{w12_3_makeRecordDoc(t, 5, 5555, "stmt2_tag", false)}); err != nil {
		_ = ntx.releasePooled()
		t.Fatalf("stmt2 replaceBatchIntoNoResult: %v", err)
	}
	if err := ntx.InsertBatchInto(evCol.name, [][]byte{w12_3_encodeKey(1001)}, [][]byte{w12_3_makeEventDoc(t, 1001, 4, 5, 99)}); err != nil {
		_ = ntx.releasePooled()
		t.Fatalf("stmt3 InsertBatchInto: %v", err)
	}
	if err := ntx.Commit(); err != nil {
		_ = ntx.releasePooled()
		t.Fatalf("multi-stmt ntx Commit: %v", err)
	}
	if err := ntx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	got4 := w12_3_getJSON(t, recCol, w12_3_encodeKey(4))
	if !bytes.Contains(got4, []byte(`"qty":4444`)) || !bytes.Contains(got4, []byte(`"tag":"stmt1_tag"`)) {
		t.Fatalf("multi-stmt rec4=%q", got4)
	}
	got5 := w12_3_getJSON(t, recCol, w12_3_encodeKey(5))
	if !bytes.Contains(got5, []byte(`"qty":5555`)) || !bytes.Contains(got5, []byte(`"tag":"stmt2_tag"`)) {
		t.Fatalf("multi-stmt rec5=%q", got5)
	}

	// 3. Panic inside CommitNative while holding nativeSeqFence + changeStreamCommitMu + inFlight
	//    must unwind cleanly in LIFO order so subsequent transactions never deadlock.
	panicTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("panicTx BeginTransaction: %v", err)
	}
	if ok, err := panicTx.Replace(recCol.name, w12_3_encodeKey(6), w12_3_makeRecordDoc(t, 6, 6666, "panic_tag", true)); err != nil || !ok {
		_ = panicTx.Abort()
		t.Fatalf("panicTx Replace: ok=%v err=%v", ok, err)
	}
	panicTx.testWrapNativeCore = func(inner backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn {
		return &w12_3_panicCommitCore{NativeConditionalTxn: inner, panicAfterBeforeLogical: true}
	}
	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		_ = panicTx.Commit(ctx)
	}()
	if recovered == nil {
		t.Fatalf("expected injected panic during Commit")
	}
	_ = panicTx.Abort()

	// Verify commit state has zero leaked in-flight reservations and next commit succeeds without deadlock.
	cs := getTxnCommitState(mgr)
	if got := cs.inFlightCount.Load(); got != 0 {
		t.Fatalf("inFlightCount after panic unwind = %d, want 0", got)
	}
	afterPanicTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("afterPanicTx BeginTransaction: %v", err)
	}
	if ok, err := afterPanicTx.Replace(recCol.name, w12_3_encodeKey(6), w12_3_makeRecordDoc(t, 6, 6001, "after_panic", true)); err != nil || !ok {
		_ = afterPanicTx.Abort()
		t.Fatalf("afterPanicTx Replace: ok=%v err=%v", ok, err)
	}
	if err := afterPanicTx.Commit(ctx); err != nil {
		t.Fatalf("afterPanicTx Commit: %v", err)
	}
	got6 := w12_3_getJSON(t, recCol, w12_3_encodeKey(6))
	if !bytes.Contains(got6, []byte(`"qty":6001`)) {
		t.Fatalf("after-panic rec6=%q", got6)
	}

	// 4. Concurrent -race stress across disjoint keys + event inserts.
	const workers = 4
	const iters = 15
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			recID := int64(worker + 1)
			for i := 0; i < iters; i++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				doc := w12_3_makeRecordDoc(t, recID, int64(worker*1000+i), fmt.Sprintf("w%d_%d", worker, i), i%2 == 0)
				if ok, err := tx.Replace(recCol.name, w12_3_encodeKey(recID), doc); err != nil || !ok {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d iter %d Replace: ok=%v err=%v", worker, i, ok, err)
					return
				}
				evID := int64(10000 + worker*1000 + i)
				if _, err := tx.Insert(evCol.name, w12_3_encodeKey(evID), w12_3_makeEventDoc(t, evID, recID, recID, int64(i))); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d iter %d Insert: %v", worker, i, err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d Commit: %v", worker, i, err)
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
}

func TestW12_3_StageNativeInsertSlabFirstTightBudgetFallback(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "w12_3_slab_insert")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// Construct 256 small 64-byte JSON documents where:
	// - totalDocBytes = 256 * 64 = 16384
	// - separateDocCharge = 256 * COWAllocationCharge(64) = 256 * 64 = 16384
	// - slabCharge = COWAllocationCharge(16384) = 32768 > separateDocCharge
	// This exact shape previously forced 256 separate bytes.Clone allocations.
	const batchN = 256
	const docLen = 64
	ids := make([][]byte, batchN)
	docs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%06d", i))
		// Exact 64 bytes per document.
		doc := fmt.Sprintf(`{"id":%06d,"payload":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, i)
		if len(doc) != docLen {
			t.Fatalf("expected %d-byte doc, got %d: %s", docLen, len(doc), doc)
		}
		docs[i] = []byte(doc)
	}
	totalDocBytes := uint64(batchN * docLen)
	slabCharge := memtable.COWAllocationCharge(totalDocBytes)
	separateCharge := uint64(batchN) * memtable.COWAllocationCharge(docLen)
	if !(slabCharge > separateCharge) {
		t.Fatalf("test invariant violated: expected slabCharge(%d) > separateCharge(%d)", slabCharge, separateCharge)
	}

	// 1. Under abundant COW headroom, stageNativeInsert must admit slabCharge
	//    first and pack all 256 row.current slices contiguously into one slab.
	txSlab, err := mgr.nativeJSON.beginPooled("w12_3_slab_insert")
	if err != nil {
		t.Fatalf("beginPooled(slab): %v", err)
	}
	if err := txSlab.InsertBatchInto("w12_3_slab_insert", ids, docs); err != nil {
		_ = txSlab.releasePooled()
		t.Fatalf("InsertBatchInto(slab): %v", err)
	}
	rows := txSlab.bindings[0].rows.rows
	if len(rows) != batchN {
		_ = txSlab.releasePooled()
		t.Fatalf("staged rows = %d, want %d", len(rows), batchN)
	}
	basePtr := uintptr(unsafe.Pointer(&rows[0].current[0]))
	for i := 0; i < batchN; i++ {
		if !bytes.Equal(rows[i].current, docs[i]) {
			_ = txSlab.releasePooled()
			t.Fatalf("slab row[%d] mismatch", i)
		}
		gotPtr := uintptr(unsafe.Pointer(&rows[i].current[0]))
		wantPtr := basePtr + uintptr(i*docLen)
		if gotPtr != wantPtr {
			_ = txSlab.releasePooled()
			t.Fatalf("row[%d] not contiguous in single doc slab: gotPtr=%x wantPtr=%x", i, gotPtr, wantPtr)
		}
	}
	if err := txSlab.releasePooled(); err != nil {
		t.Fatalf("releasePooled(slab): %v", err)
	}

	// 2. Under tight COW headroom where separateDocCharge fits but slabCharge does NOT:
	//    Use 4 x 512-byte docs (fits in inlineRows[8], zero post-docSlab row growth):
	//    - totalDocBytes = 4 * 512 = 2048
	//    - separateDocCharge = 4 * COWAllocationCharge(512) = 4 * 512 = 2048
	//    - slabCharge = COWAllocationCharge(2048) = 4096 > separateDocCharge (delta = 2048)
	const tightN = 4
	const tightDocLen = 512
	tightIDs := make([][]byte, tightN)
	tightDocs := make([][]byte, tightN)
	pad := bytes.Repeat([]byte("a"), tightDocLen-len(`{"id":000,"payload":""}`))
	for i := 0; i < tightN; i++ {
		tightIDs[i] = []byte(fmt.Sprintf("t-%06d", i))
		doc := fmt.Sprintf(`{"id":%03d,"payload":"%s"}`, i, pad)
		if len(doc) != tightDocLen {
			t.Fatalf("expected %d-byte tight doc, got %d", tightDocLen, len(doc))
		}
		tightDocs[i] = []byte(doc)
	}
	tightSlabCharge := memtable.COWAllocationCharge(uint64(tightN * tightDocLen))
	tightSepCharge := uint64(tightN) * memtable.COWAllocationCharge(tightDocLen)
	deltaSlabOverSep := tightSlabCharge - tightSepCharge
	if !(tightSlabCharge > tightSepCharge) {
		t.Fatalf("expected tightSlabCharge(%d) > tightSepCharge(%d)", tightSlabCharge, tightSepCharge)
	}

	w6c3DrainCOWBudget(t, mgr, budget)
	beforeTight := budget.Stats()

	// Measure total budget delta consumed by a full slab-based InsertBatchInto.
	txMeasure, err := mgr.nativeJSON.Begin("w12_3_slab_insert")
	if err != nil {
		t.Fatalf("Begin(measure): %v", err)
	}
	beforeMeasure := budget.Stats()
	if err := txMeasure.InsertBatchInto("w12_3_slab_insert", tightIDs, tightDocs); err != nil {
		_ = txMeasure.Close()
		t.Fatalf("InsertBatchInto(measure): %v", err)
	}
	peakMeasure := budget.Stats()
	slabTotalNeeded := peakMeasure.ReservedBytes - beforeMeasure.ReservedBytes
	tightSlabStageCharge := txMeasure.bindings[0].stageCharge
	if err := txMeasure.Close(); err != nil {
		t.Fatalf("Close(measure): %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	if tightSlabStageCharge < tightSlabCharge || slabTotalNeeded < deltaSlabOverSep {
		t.Fatalf("unexpected slab charges: stageCharge=%d totalNeeded=%d delta=%d", tightSlabStageCharge, slabTotalNeeded, deltaSlabOverSep)
	}

	inFlightHeadroom := func() uint64 {
		st := budget.Stats()
		lim := budget.Limits()
		rem := lim.MaxInFlightBytes - st.ReservedBytes
		if r := lim.MaxTotalBytes - st.TotalBytes; r < rem {
			rem = r
		}
		return rem
	}

	// Block budget so remaining in-flight headroom is strictly below slabTotalNeeded
	// (forcing slabCharge to return ErrCOWCapacity) yet >= slabTotalNeeded - deltaSlabOverSep
	// (allowing the separateDocCharge + bytes.Clone fallback to succeed).
	txFallback, err := mgr.nativeJSON.Begin("w12_3_slab_insert")
	if err != nil {
		t.Fatalf("Begin(fallback): %v", err)
	}
	remBeforeBlock := inFlightHeadroom()
	targetHeadroom := slabTotalNeeded - (deltaSlabOverSep / 2)
	if remBeforeBlock <= targetHeadroom {
		_ = txFallback.Close()
		t.Fatalf("unexpectedly small headroom %d <= %d", remBeforeBlock, targetHeadroom)
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txFallback.Close()
		t.Fatalf("AcquireExternal(blocker): %v", err)
	}
	if err := blocker.Resize(inFlightHeadroom() - targetHeadroom); err != nil {
		blocker.Close()
		_ = txFallback.Close()
		t.Fatalf("Resize(blocker): %v", err)
	}
	remAfterBlock := inFlightHeadroom()
	if remAfterBlock >= slabTotalNeeded || remAfterBlock < slabTotalNeeded-deltaSlabOverSep {
		blocker.Close()
		_ = txFallback.Close()
		t.Fatalf("blocker headroom=%d not in [%d, %d)", remAfterBlock, slabTotalNeeded-deltaSlabOverSep, slabTotalNeeded)
	}
	if err := txFallback.InsertBatchInto("w12_3_slab_insert", tightIDs, tightDocs); err != nil {
		stNow := budget.Stats()
		txCharge := txFallback.charge
		txStage := txFallback.bindings[0].stageCharge
		blocker.Close()
		_ = txFallback.Close()
		t.Fatalf("InsertBatchInto tight fallback failed (want success via separateDocCharge): %v (slabTotalNeeded=%d remAfterBlock=%d delta=%d txCharge=%d txStage=%d stats=%+v)",
			err, slabTotalNeeded, remAfterBlock, deltaSlabOverSep, txCharge, txStage, stNow)
	}
	fbRows := txFallback.bindings[0].rows.rows
	if len(fbRows) != tightN {
		blocker.Close()
		_ = txFallback.Close()
		t.Fatalf("fallback rows=%d, want %d", len(fbRows), tightN)
	}
	for i := 0; i < tightN; i++ {
		if !bytes.Equal(fbRows[i].current, tightDocs[i]) {
			blocker.Close()
			_ = txFallback.Close()
			t.Fatalf("fallback row[%d] content mismatch", i)
		}
	}
	if got := txFallback.bindings[0].stageCharge; got != tightSlabStageCharge-deltaSlabOverSep {
		blocker.Close()
		_ = txFallback.Close()
		t.Fatalf("expected fallback stageCharge=%d (slabStageCharge=%d - delta=%d), got %d",
			tightSlabStageCharge-deltaSlabOverSep, tightSlabStageCharge, deltaSlabOverSep, got)
	}
	blocker.Close()
	if err := txFallback.Close(); err != nil {
		t.Fatalf("Close(fallback): %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)

	// 3. When headroom is strictly below even separateDocCharge, InsertBatchInto
	//    must fail closed with ErrCOWCapacity and zero lease leak.
	txFail, err := mgr.nativeJSON.Begin("w12_3_slab_insert")
	if err != nil {
		t.Fatalf("Begin(fail): %v", err)
	}
	blockerFail, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txFail.Close()
		t.Fatalf("AcquireExternal(blockerFail): %v", err)
	}
	tooTightHeadroom := slabTotalNeeded - deltaSlabOverSep - 1024
	if err := blockerFail.Resize(inFlightHeadroom() - tooTightHeadroom); err != nil {
		blockerFail.Close()
		_ = txFail.Close()
		t.Fatalf("Resize(blockerFail): %v", err)
	}
	err = txFail.InsertBatchInto("w12_3_slab_insert", tightIDs, tightDocs)
	blockerFail.Close()
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		_ = txFail.Close()
		t.Fatalf("expected ErrCOWCapacity under too-tight headroom, got %v", err)
	}
	if err := txFail.Close(); err != nil {
		t.Fatalf("Close(fail): %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	afterTight := budget.Stats()
	if afterTight.ReservedBytes != beforeTight.ReservedBytes || afterTight.ExternalLeases != beforeTight.ExternalLeases {
		t.Fatalf("COW lease leak after tight fallback/refusal: before=%+v after=%+v", beforeTight, afterTight)
	}
}

func TestW12_3_TrackPointDepSlabReuseNoAliasing(t *testing.T) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w12_3_dep_a", "w12_3_dep_b")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const batchN = 1024
	idsA := make([][]byte, batchN)
	idsB := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		idsA[i] = []byte(fmt.Sprintf("a-%014x", uint64(i)+1))
		idsB[i] = []byte(fmt.Sprintf("b-%014x", uint64(i)+1))
	}

	// Two calls in the SAME pooled transaction must use distinct chunks with zero aliasing.
	ownedA := make([][]byte, batchN)
	ownedB := make([][]byte, batchN)
	for round := 0; round < 4; round++ {
		tx, err := mgr.nativeJSON.beginPooled("w12_3_dep_a", "w12_3_dep_b")
		if err != nil {
			t.Fatalf("round %d beginPooled: %v", round, err)
		}
		nsA := tx.bindings[0].namespace()
		nsB := tx.bindings[1].namespace()
		if err := tx.trackPointDependenciesBatchInto(nsA, txnhistory.PointEffect, batchN, func(i int) []byte { return idsA[i] }, ownedA); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d trackA: %v", round, err)
		}
		if err := tx.trackPointDependenciesBatchInto(nsB, txnhistory.PointEffect, batchN, func(i int) []byte { return idsB[i] }, ownedB); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d trackB: %v", round, err)
		}
		for i := 0; i < batchN; i++ {
			if !bytes.Equal(ownedA[i], idsA[i]) {
				_ = tx.releasePooled()
				t.Fatalf("round %d ownedA[%d]=%q want %q", round, i, ownedA[i], idsA[i])
			}
			if !bytes.Equal(ownedB[i], idsB[i]) {
				_ = tx.releasePooled()
				t.Fatalf("round %d ownedB[%d]=%q want %q", round, i, ownedB[i], idsB[i])
			}
		}
		if cap(tx.depKeyChunkSlab) == 0 || cap(tx.depKeyChunkSlab) > nativeJSONTxnDepKeyChunkSlabMaxCap {
			_ = tx.releasePooled()
			t.Fatalf("round %d unexpected depKeyChunkSlab cap=%d", round, cap(tx.depKeyChunkSlab))
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("round %d releasePooled: %v", round, err)
		}
	}

	// Verify warm steady-state pooled dep-key batch has very low allocs (zero chunk slab allocs).
	if !collectionsRaceEnabled {
		txWarm, err := mgr.nativeJSON.beginPooled("w12_3_dep_a")
		if err != nil {
			t.Fatalf("warm beginPooled: %v", err)
		}
		if err := txWarm.trackPointDependenciesBatchInto(txWarm.bindings[0].namespace(), txnhistory.PointEffect, batchN, func(i int) []byte { return idsA[i] }, ownedA); err != nil {
			_ = txWarm.releasePooled()
			t.Fatalf("warm trackA: %v", err)
		}
		_ = txWarm.releasePooled()

		baseAllocs := testing.AllocsPerRun(10, func() {
			tx, err := mgr.nativeJSON.beginPooled("w12_3_dep_a")
			if err != nil {
				t.Fatalf("beginPooled(base): %v", err)
			}
			if err := tx.releasePooled(); err != nil {
				t.Fatalf("releasePooled(base): %v", err)
			}
		})
		allocs := testing.AllocsPerRun(10, func() {
			tx, err := mgr.nativeJSON.beginPooled("w12_3_dep_a")
			if err != nil {
				t.Fatalf("beginPooled: %v", err)
			}
			if err := tx.trackPointDependenciesBatchInto(tx.bindings[0].namespace(), txnhistory.PointEffect, batchN, func(i int) []byte { return idsA[i] }, ownedA); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("trackPointDependenciesBatchInto: %v", err)
			}
			if err := tx.releasePooled(); err != nil {
				t.Fatalf("releasePooled: %v", err)
			}
		})
		if delta := allocs - baseAllocs; delta > 2 {
			t.Fatalf("warm trackPointDependenciesBatchInto(1024) delta allocs = %.1f (total=%.1f base=%.1f), want <= 2 (chunked slabs reused)", delta, allocs, baseAllocs)
		}
	}
}

func TestW12_3_TemplateScratchClearsAllPreparedSlotsOnReuse(t *testing.T) {
	_, mgr, recCol, _ := w12_3_openTemplateFixture(t, false)

	// Run a pooled tx with 1 document so templateScratch.templatePrepared is
	// initialized (cap >= 4) and truncated to len 0 on releasePooled.
	tx1, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("tx1 beginPooled: %v", err)
	}
	if err := tx1.InsertBatchInto(recCol.name, [][]byte{w12_3_encodeKey(1)}, [][]byte{w12_3_makeRecordDoc(t, 1, 10, "one", true)}); err != nil {
		_ = tx1.releasePooled()
		t.Fatalf("tx1 InsertBatchInto: %v", err)
	}
	sc1 := tx1.templateScratch
	if sc1 == nil {
		_ = tx1.releasePooled()
		t.Fatalf("expected tx1.templateScratch to be initialized")
	}
	if err := tx1.Commit(); err != nil {
		_ = tx1.releasePooled()
		t.Fatalf("tx1 Commit: %v", err)
	}
	if err := tx1.releasePooled(); err != nil {
		t.Fatalf("tx1 releasePooled: %v", err)
	}
	if len(sc1.templatePrepared) != 0 {
		t.Fatalf("after tx1 release: len(templatePrepared)=%d, want 0", len(sc1.templatePrepared))
	}
	for i, s := range sc1.templatePrepared[:cap(sc1.templatePrepared)] {
		if s != nil {
			t.Fatalf("after tx1 release: templatePrepared[%d] not cleared (len=%d)", i, len(s))
		}
	}

	// Reuse a pooled tx (seeding sc1 directly if sync.Pool dropped under -race)
	// with 4 documents including a large (> 64 KiB) document so conversion arena
	// exceeds nativeJSONTxnTemplateArenaMaxCap, then verify every slot in
	// sc.templatePrepared[:cap] is nil after releasePooled.
	tx2, err := mgr.nativeJSON.beginPooled(recCol.name)
	if err != nil {
		t.Fatalf("tx2 beginPooled: %v", err)
	}
	if tx2.templateScratch == nil {
		tx2.templateScratch = sc1
	}
	sc2 := tx2.templateScratch
	largeTag := string(bytes.Repeat([]byte("L"), nativeJSONTxnTemplateArenaMaxCap+4096))
	ids4 := [][]byte{
		w12_3_encodeKey(2),
		w12_3_encodeKey(3),
		w12_3_encodeKey(4),
		w12_3_encodeKey(5),
	}
	docs4 := [][]byte{
		w12_3_makeRecordDoc(t, 2, 20, "two", true),
		w12_3_makeRecordDoc(t, 3, 30, "three", false),
		w12_3_makeRecordDoc(t, 4, 40, "four", true),
		w12_3_makeRecordDoc(t, 5, 50, largeTag, true),
	}
	if err := tx2.InsertBatchInto(recCol.name, ids4, docs4); err != nil {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 InsertBatchInto(4 docs): %v", err)
	}
	if err := tx2.Commit(); err != nil {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 Commit: %v", err)
	}
	if err := tx2.Close(); err != nil {
		_ = tx2.releasePooled()
		t.Fatalf("tx2 Close: %v", err)
	}
	if len(sc2.templatePrepared) != 0 {
		_ = tx2.releasePooled()
		t.Fatalf("after tx2 Close: len(templatePrepared)=%d, want 0", len(sc2.templatePrepared))
	}
	if cap(sc2.templatePrepared) < 4 {
		_ = tx2.releasePooled()
		t.Fatalf("after tx2 Close: cap(templatePrepared)=%d, want >= 4", cap(sc2.templatePrepared))
	}
	for i, s := range sc2.templatePrepared[:cap(sc2.templatePrepared)] {
		if s != nil {
			_ = tx2.releasePooled()
			t.Fatalf("after tx2 Close: templatePrepared[%d] retained []byte reference (len=%d)!", i, len(s))
		}
	}
	if sc2.templateConversionArena != nil {
		_ = tx2.releasePooled()
		t.Fatalf("after tx2 Close: templateConversionArena not detached")
	}
	if cap(tx2.templateArena) > nativeJSONTxnTemplateArenaMaxCap {
		_ = tx2.releasePooled()
		t.Fatalf("after tx2 Close: oversized templateArena retained (cap=%d > %d)", cap(tx2.templateArena), nativeJSONTxnTemplateArenaMaxCap)
	}
	if err := tx2.releasePooled(); err != nil {
		t.Fatalf("tx2 releasePooled: %v", err)
	}
}

func BenchmarkW12_3_SmallNativeTxUpdateInsertCommit(b *testing.B) {
	ctx := context.Background()
	_, mgr, recCol, evCol := w12_3_openTemplateFixture(b, true)
	id1 := w12_3_encodeKey(1)
	id2 := w12_3_encodeKey(2)
	if _, err := recCol.Insert(id1, w12_3_makeRecordDoc(b, 1, 10000, "tag_a", true)); err != nil {
		b.Fatalf("Insert id1: %v", err)
	}
	if _, err := recCol.Insert(id2, w12_3_makeRecordDoc(b, 2, 10000, "tag_b", true)); err != nil {
		b.Fatalf("Insert id2: %v", err)
	}
	doc1 := w12_3_makeRecordDoc(b, 1, 9999, "tag_a", true)
	doc2 := w12_3_makeRecordDoc(b, 2, 10001, "tag_b", true)
	evDoc := w12_3_makeEventDoc(b, 1, 1, 2, 1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		if ok, err := tx.Replace(recCol.name, id1, doc1); err != nil || !ok {
			_ = tx.Abort()
			b.Fatalf("Replace1: ok=%v err=%v", ok, err)
		}
		if ok, err := tx.Replace(recCol.name, id2, doc2); err != nil || !ok {
			_ = tx.Abort()
			b.Fatalf("Replace2: ok=%v err=%v", ok, err)
		}
		evID := w12_3_encodeKey(int64(i + 1))
		if _, err := tx.Insert(evCol.name, evID, evDoc); err != nil {
			_ = tx.Abort()
			b.Fatalf("Insert event: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkW12_3_StageNativeInsert256SmallDocs(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "w12_3_bench_stage256")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()
	const batchN = 256
	ids := make([][]byte, batchN)
	docs := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":%06d,"payload":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("w12_3_bench_stage256")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if err := tx.InsertBatchInto("w12_3_bench_stage256", ids, docs); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("InsertBatchInto: %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkW12_3_TrackPointDepsBatch1024(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "w12_3_bench_deps1024")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()
	const batchN = 1024
	ids := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		ids[i] = []byte(fmt.Sprintf("%016x", uint64(i)+1))
	}
	ownedDst := make([][]byte, batchN)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.nativeJSON.beginPooled("w12_3_bench_deps1024")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		ns := tx.bindings[0].namespace()
		if err := tx.trackPointDependenciesBatchInto(ns, txnhistory.PointEffect, batchN, func(j int) []byte { return ids[j] }, ownedDst); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("trackPointDependenciesBatchInto: %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}
