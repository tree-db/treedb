package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
)

func TestW22_4_NativeStageSlicePoolBoundsAndClear(t *testing.T) {
	if nativeStageSlicePoolMaxCap != 8192 {
		t.Fatalf("nativeStageSlicePoolMaxCap=%d, want 8192", nativeStageSlicePoolMaxCap)
	}

	t.Run("ByteSlicesClearAndBounds", func(t *testing.T) {
		p := nativeStageSlicePool[[]byte]{maxCap: nativeStageSlicePoolMaxCap, clearOnPut: true}

		if h, s := p.getLen(0); h != nil || s != nil {
			t.Fatalf("getLen(0) = (%v, %v), want (nil, nil)", h, s)
		}
		if h, s := p.getCap(0); h != nil || s != nil {
			t.Fatalf("getCap(0) = (%v, %v), want (nil, nil)", h, s)
		}
		p.put(nil) // must not panic

		// Oversized (> maxCap) must bypass pool and return nil holder.
		overH, overS := p.getLen(nativeStageSlicePoolMaxCap + 1)
		if overH != nil || len(overS) != nativeStageSlicePoolMaxCap+1 {
			t.Fatalf("getLen(maxCap+1) = (holder=%v, len=%d), want (nil, %d)", overH != nil, len(overS), nativeStageSlicePoolMaxCap+1)
		}
		overCapH, overCapS := p.getCap(nativeStageSlicePoolMaxCap + 1)
		if overCapH != nil || len(overCapS) != 0 || cap(overCapS) < nativeStageSlicePoolMaxCap+1 {
			t.Fatalf("getCap(maxCap+1) = (holder=%v, len=%d, cap=%d)", overCapH != nil, len(overCapS), cap(overCapS))
		}

		// Populate full capacity and verify put clears EVERY element in [:cap].
		h, s := p.getLen(64)
		if h == nil || len(s) != 64 || cap(s) < 64 {
			t.Fatalf("getLen(64) = (holder=%v, len=%d, cap=%d)", h != nil, len(s), cap(s))
		}
		fullView := s[:cap(s)]
		for i := range fullView {
			fullView[i] = []byte("retained-key")
		}
		p.put(h)
		for i, b := range fullView {
			if b != nil {
				t.Fatalf("byte slice slot %d not cleared on put (len=%d)", i, len(b))
			}
		}

		// Direct put of oversized holder must drop it cleanly.
		big := make([][]byte, 0, nativeStageSlicePoolMaxCap+16)
		bigH := &big
		p.put(bigH)
		if *bigH != nil {
			t.Fatalf("oversized holder was not cleared on rejected put")
		}
	})

	t.Run("DocsClearAndGrow", func(t *testing.T) {
		p := nativeStageSlicePool[commitlog.CollectionDocument]{maxCap: nativeStageSlicePoolMaxCap, clearOnPut: true}

		h, s := p.getCap(32)
		if h == nil || len(s) != 0 || cap(s) < 32 {
			t.Fatalf("getCap(32) = (holder=%v, len=%d, cap=%d)", h != nil, len(s), cap(s))
		}
		fullView := s[:cap(s)]
		for i := range fullView {
			fullView[i] = commitlog.CollectionDocument{
				ID:       []byte("doc-id"),
				Document: []byte(`{"k":"v"}`),
			}
		}
		p.put(h)
		for i, d := range fullView {
			if d.ID != nil || d.Document != nil {
				t.Fatalf("doc slot %d not cleared on put: %+v", i, d)
			}
		}

		// Grow within maxCap must work and return valid capacity.
		h2, s2 := p.getCap(256)
		if h2 == nil || len(s2) != 0 || cap(s2) < 256 {
			t.Fatalf("getCap(256) = (holder=%v, len=%d, cap=%d)", h2 != nil, len(s2), cap(s2))
		}
		p.put(h2)
	})

	t.Run("BoolClearGuaranteesAllFalse", func(t *testing.T) {
		p := nativeStageSlicePool[bool]{maxCap: nativeStageSlicePoolMaxCap, clearOnPut: true}

		h, s := p.getLen(64)
		if h == nil || len(s) != 64 {
			t.Fatalf("getLen(64) = (holder=%v, len=%d)", h != nil, len(s))
		}
		fullView := s[:cap(s)]
		for i := range fullView {
			fullView[i] = true
		}
		p.put(h)
		for i, v := range fullView {
			if v {
				t.Fatalf("bool slot %d still true after put", i)
			}
		}

		h2, s2 := p.getLen(64)
		defer p.put(h2)
		for i, v := range s2 {
			if v {
				t.Fatalf("reused bool slot %d is true, want false", i)
			}
		}
	})

	t.Run("IntPoolGetLenAndGetCap", func(t *testing.T) {
		p := nativeStageSlicePool[int]{maxCap: nativeStageSlicePoolMaxCap, clearOnPut: false}
		h, s := p.getLen(64)
		if h == nil || len(s) != 64 {
			t.Fatalf("getLen(64) = (holder=%v, len=%d)", h != nil, len(s))
		}
		backingPtr := unsafe.SliceData(s)
		p.put(h)

		h2, s2 := p.getCap(32)
		if h2 == nil || len(s2) != 0 || cap(s2) < 32 {
			t.Fatalf("getCap(32) = (holder=%v, len=%d, cap=%d)", h2 != nil, len(s2), cap(s2))
		}
		// Note: sync.Pool may drop across GC, so only assert non-nil & valid cap.
		_ = backingPtr
		p.put(h2)
	})
}

func TestW22_4_StageInsertAndReplaceBatchJSONAndTemplateV1(t *testing.T) {
	t.Run("JSON_SortedUnsortedPartialMatchAndErrors", func(t *testing.T) {
		_, mgr, _, _ := openNativeJSONPoolTestManager(t, "w22_json")
		const n = 64

		// 1. Sorted InsertBatchInto (exercises trackedIDs + docs pools).
		sortedIDs := make([][]byte, n)
		sortedDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			sortedIDs[i] = []byte(fmt.Sprintf("a_%04d", i))
			sortedDocs[i] = []byte(fmt.Sprintf(`{"_id":"a_%04d","v":%d,"tag":"init"}`, i, i))
		}
		tx, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(sorted insert): %v", err)
		}
		if err := tx.InsertBatchInto("w22_json", sortedIDs, sortedDocs); err != nil {
			_ = tx.Close()
			t.Fatalf("InsertBatchInto(sorted): %v", err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.Close()
			t.Fatalf("Commit(sorted): %v", err)
		}
		if err := tx.Close(); err != nil {
			t.Fatalf("Close(sorted): %v", err)
		}

		// 2. Unsorted InsertBatchInto (exercises order + trackedIDs + docs pools).
		unsortedIDs := make([][]byte, n)
		unsortedDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			idx := n - 1 - i
			unsortedIDs[i] = []byte(fmt.Sprintf("b_%04d", idx))
			unsortedDocs[i] = []byte(fmt.Sprintf(`{"_id":"b_%04d","v":%d,"tag":"unsorted"}`, idx, idx))
		}
		tx2, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(unsorted insert): %v", err)
		}
		if err := tx2.InsertBatchInto("w22_json", unsortedIDs, unsortedDocs); err != nil {
			_ = tx2.Close()
			t.Fatalf("InsertBatchInto(unsorted): %v", err)
		}
		if err := tx2.Commit(); err != nil {
			_ = tx2.Close()
			t.Fatalf("Commit(unsorted): %v", err)
		}
		if err := tx2.Close(); err != nil {
			t.Fatalf("Close(unsorted): %v", err)
		}

		// 3. Partial-match replaceBatchIntoNoResult (needResult=false -> exercises matched pool)
		//    Run two back-to-back partial batches with opposite matched positions to prove
		//    matched []bool is always cleared to all-false between calls.
		repIDs1 := make([][]byte, n)
		repDocs1 := make([][]byte, n)
		for i := 0; i < n; i++ {
			if i%2 == 0 {
				repIDs1[i] = []byte(fmt.Sprintf("a_%04d", i))
				repDocs1[i] = []byte(fmt.Sprintf(`{"_id":"a_%04d","v":%d,"tag":"rep1"}`, i, i+1000))
			} else {
				repIDs1[i] = []byte(fmt.Sprintf("missing1_%04d", i))
				repDocs1[i] = []byte(fmt.Sprintf(`{"_id":"missing1_%04d","v":%d}`, i, i))
			}
		}
		txRep1, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(rep1): %v", err)
		}
		if err := txRep1.replaceBatchIntoNoResult("w22_json", repIDs1, repDocs1); err != nil {
			_ = txRep1.Close()
			t.Fatalf("replaceBatchIntoNoResult(rep1): %v", err)
		}
		if err := txRep1.Commit(); err != nil {
			_ = txRep1.Close()
			t.Fatalf("Commit(rep1): %v", err)
		}
		_ = txRep1.Close()

		repIDs2 := make([][]byte, n)
		repDocs2 := make([][]byte, n)
		for i := 0; i < n; i++ {
			if i%2 == 1 {
				repIDs2[i] = []byte(fmt.Sprintf("a_%04d", i))
				repDocs2[i] = []byte(fmt.Sprintf(`{"_id":"a_%04d","v":%d,"tag":"rep2"}`, i, i+2000))
			} else {
				repIDs2[i] = []byte(fmt.Sprintf("missing2_%04d", i))
				repDocs2[i] = []byte(fmt.Sprintf(`{"_id":"missing2_%04d","v":%d}`, i, i))
			}
		}
		txRep2, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(rep2): %v", err)
		}
		if err := txRep2.replaceBatchIntoNoResult("w22_json", repIDs2, repDocs2); err != nil {
			_ = txRep2.Close()
			t.Fatalf("replaceBatchIntoNoResult(rep2): %v", err)
		}
		if err := txRep2.Commit(); err != nil {
			_ = txRep2.Close()
			t.Fatalf("Commit(rep2): %v", err)
		}
		_ = txRep2.Close()

		// 4. replaceBatchInto (needResult=true) with partial matches.
		repResIDs := make([][]byte, n)
		repResDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			if i < n/2 {
				repResIDs[i] = []byte(fmt.Sprintf("b_%04d", i))
				repResDocs[i] = []byte(fmt.Sprintf(`{"_id":"b_%04d","v":%d,"tag":"rep_res"}`, i, i+3000))
			} else {
				repResIDs[i] = []byte(fmt.Sprintf("missing3_%04d", i))
				repResDocs[i] = []byte(fmt.Sprintf(`{"_id":"missing3_%04d","v":%d}`, i, i))
			}
		}
		txRep3, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(rep3): %v", err)
		}
		res, err := txRep3.replaceBatchInto("w22_json", repResIDs, repResDocs)
		if err != nil {
			_ = txRep3.Close()
			t.Fatalf("replaceBatchInto(rep3): %v", err)
		}
		if len(res) != n {
			_ = txRep3.Close()
			t.Fatalf("len(res)=%d, want %d", len(res), n)
		}
		for i := 0; i < n; i++ {
			want := i < n/2
			if res[i].Matched != want || res[i].Modified != want {
				_ = txRep3.Close()
				t.Fatalf("res[%d]=%+v, want matched=%v modified=%v", i, res[i], want, want)
			}
		}
		if err := txRep3.Commit(); err != nil {
			_ = txRep3.Close()
			t.Fatalf("Commit(rep3): %v", err)
		}
		_ = txRep3.Close()

		// 5. Verify committed values for a_* and b_*.
		txVerify, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(verify): %v", err)
		}
		defer func() { _ = txVerify.Close() }()
		for i := 0; i < n; i++ {
			got, err := txVerify.GetFrom("w22_json", []byte(fmt.Sprintf("a_%04d", i)))
			if err != nil {
				t.Fatalf("GetFrom(a_%04d): %v", i, err)
			}
			var want []byte
			if i%2 == 0 {
				want = repDocs1[i]
			} else {
				want = repDocs2[i]
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("a_%04d = %s, want %s", i, got, want)
			}
		}

		// 6. Error & rollback paths: duplicate ID, existing ID, rollback without commit.
		dupIDs := make([][]byte, n)
		dupDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			dupIDs[i] = []byte(fmt.Sprintf("dup_%04d", i))
			dupDocs[i] = []byte(fmt.Sprintf(`{"_id":"dup_%04d","v":%d}`, i, i))
		}
		dupIDs[n-1] = dupIDs[0]
		txDup, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(dup): %v", err)
		}
		if err := txDup.InsertBatchInto("w22_json", dupIDs, dupDocs); !errors.Is(err, ErrDuplicateDocumentID) {
			_ = txDup.Close()
			t.Fatalf("InsertBatchInto(dup) err=%v, want ErrDuplicateDocumentID", err)
		}
		_ = txDup.Close()

		txExist, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(exists): %v", err)
		}
		if err := txExist.InsertBatchInto("w22_json", sortedIDs, sortedDocs); !errors.Is(err, ErrDocumentExists) {
			_ = txExist.Close()
			t.Fatalf("InsertBatchInto(exists) err=%v, want ErrDocumentExists", err)
		}
		_ = txExist.Close()

		// Rollback path: stage valid batch and Close() without Commit().
		rbIDs := make([][]byte, n)
		rbDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			rbIDs[i] = []byte(fmt.Sprintf("rb_%04d", i))
			rbDocs[i] = []byte(fmt.Sprintf(`{"_id":"rb_%04d","v":%d}`, i, i))
		}
		txRB, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(rb): %v", err)
		}
		if err := txRB.InsertBatchInto("w22_json", rbIDs, rbDocs); err != nil {
			_ = txRB.Close()
			t.Fatalf("InsertBatchInto(rb): %v", err)
		}
		if err := txRB.Close(); err != nil {
			t.Fatalf("Close(rb): %v", err)
		}
		// Re-inserting rbIDs must succeed because previous txn rolled back.
		txRB2, err := mgr.nativeJSON.Begin("w22_json")
		if err != nil {
			t.Fatalf("Begin(rb2): %v", err)
		}
		if err := txRB2.InsertBatchInto("w22_json", rbIDs, rbDocs); err != nil {
			_ = txRB2.Close()
			t.Fatalf("InsertBatchInto(rb2): %v", err)
		}
		if err := txRB2.Commit(); err != nil {
			_ = txRB2.Close()
			t.Fatalf("Commit(rb2): %v", err)
		}
		_ = txRB2.Close()
	})

	t.Run("TemplateV1_SortedUnsortedReplaceAndErrors", func(t *testing.T) {
		_, mgr, recCol, _ := w12_3_openTemplateFixture(t, false)
		const n = 64

		// 1. Unsorted InsertBatchInto on TemplateV1.
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			id := int64(1000 + (n - 1 - i))
			ids[i] = w12_3_encodeKey(id)
			docs[i] = w12_3_makeRecordDoc(t, id, id*10, fmt.Sprintf("t_init_%04d", id), i%2 == 0)
		}
		tx, err := mgr.nativeJSON.beginPooled(recCol.name)
		if err != nil {
			t.Fatalf("beginPooled(insert): %v", err)
		}
		if err := tx.InsertBatchInto(recCol.name, ids, docs); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("InsertBatchInto(template): %v", err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("Commit(template): %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled(template): %v", err)
		}

		// 2. Partial-match replaceBatchIntoNoResult on TemplateV1
		//    (exercises matched, docs, changedIndices, trackedIDs, inputs pools together).
		repIDs := make([][]byte, n)
		repDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			var id int64
			if i%2 == 0 {
				id = int64(1000 + i)
			} else {
				id = int64(90000 + i) // missing
			}
			repIDs[i] = w12_3_encodeKey(id)
			repDocs[i] = w12_3_makeRecordDoc(t, id, id*20, fmt.Sprintf("t_rep1_%04d", id), true)
		}
		txRep1, err := mgr.nativeJSON.beginPooled(recCol.name)
		if err != nil {
			t.Fatalf("beginPooled(rep1): %v", err)
		}
		if err := txRep1.replaceBatchIntoNoResult(recCol.name, repIDs, repDocs); err != nil {
			_ = txRep1.releasePooled()
			t.Fatalf("replaceBatchIntoNoResult(template rep1): %v", err)
		}
		if err := txRep1.Commit(); err != nil {
			_ = txRep1.releasePooled()
			t.Fatalf("Commit(template rep1): %v", err)
		}
		_ = txRep1.releasePooled()

		// 3. replaceBatchInto (needResult=true) with opposite half matching.
		repIDs2 := make([][]byte, n)
		repDocs2 := make([][]byte, n)
		for i := 0; i < n; i++ {
			var id int64
			if i%2 == 1 {
				id = int64(1000 + i)
			} else {
				id = int64(95000 + i) // missing
			}
			repIDs2[i] = w12_3_encodeKey(id)
			repDocs2[i] = w12_3_makeRecordDoc(t, id, id*30, fmt.Sprintf("t_rep2_%04d", id), false)
		}
		txRep2, err := mgr.nativeJSON.beginPooled(recCol.name)
		if err != nil {
			t.Fatalf("beginPooled(rep2): %v", err)
		}
		res, err := txRep2.replaceBatchInto(recCol.name, repIDs2, repDocs2)
		if err != nil {
			_ = txRep2.releasePooled()
			t.Fatalf("replaceBatchInto(template rep2): %v", err)
		}
		for i := 0; i < n; i++ {
			want := i%2 == 1
			if res[i].Matched != want || res[i].Modified != want {
				_ = txRep2.releasePooled()
				t.Fatalf("template res[%d]=%+v, want matched=%v modified=%v", i, res[i], want, want)
			}
		}
		if err := txRep2.Commit(); err != nil {
			_ = txRep2.releasePooled()
			t.Fatalf("Commit(template rep2): %v", err)
		}
		_ = txRep2.releasePooled()

		// 4. Error path: existing IDs on InsertBatchInto must return ErrDocumentExists.
		txErr, err := mgr.nativeJSON.beginPooled(recCol.name)
		if err != nil {
			t.Fatalf("beginPooled(exists): %v", err)
		}
		if err := txErr.InsertBatchInto(recCol.name, ids, docs); !errors.Is(err, ErrDocumentExists) {
			_ = txErr.releasePooled()
			t.Fatalf("InsertBatchInto(template exists) err=%v, want ErrDocumentExists", err)
		}
		_ = txErr.releasePooled()
	})
}

func TestW22_4_COWCapacityAdmissionParity(t *testing.T) {
	_, mgr, budget, _ := openNativeJSONPoolTestManager(t, "w22_cow_json")
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "w22_cow_tpl",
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
	}); err != nil {
		t.Fatalf("CreateCollection(w22_cow_tpl): %v", err)
	}

	const n = 64
	jsonIDs := make([][]byte, n)
	jsonDocs := make([][]byte, n)
	for i := 0; i < n; i++ {
		jsonIDs[i] = []byte(fmt.Sprintf("k_%04d", i))
		jsonDocs[i] = []byte(fmt.Sprintf(`{"_id":"k_%04d","v":%d,"pad":"0123456789abcdef0123456789abcdef"}`, i, i))
	}
	tplIDs := make([][]byte, n)
	tplDocs := make([][]byte, n)
	for i := 0; i < n; i++ {
		id := int64(i + 1)
		tplIDs[i] = w12_3_encodeKey(id)
		tplDocs[i] = w12_3_makeRecordDoc(t, id, id*10, fmt.Sprintf("cow_%04d", id), i%2 == 0)
	}

	// Seed both collections so ReplaceBatch hits existing rows.
	seed := func(col string, ids, docs [][]byte) {
		tx, err := mgr.nativeJSON.Begin(col)
		if err != nil {
			t.Fatalf("Begin(seed %s): %v", col, err)
		}
		if err := tx.InsertBatchInto(col, ids, docs); err != nil {
			_ = tx.Close()
			t.Fatalf("InsertBatchInto(seed %s): %v", col, err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.Close()
			t.Fatalf("Commit(seed %s): %v", col, err)
		}
		if err := tx.Close(); err != nil {
			t.Fatalf("Close(seed %s): %v", col, err)
		}
	}
	seed("w22_cow_json", jsonIDs, jsonDocs)
	seed("w22_cow_tpl", tplIDs, tplDocs)

	inFlightHeadroom := func() uint64 {
		st := budget.Stats()
		lim := budget.Limits()
		rem := lim.MaxInFlightBytes - st.ReservedBytes
		if r := lim.MaxTotalBytes - st.TotalBytes; r < rem {
			rem = r
		}
		return rem
	}

	assertTightRefusal := func(label, col string, op func(tx *NativeJSONTxn) error) {
		t.Helper()
		w6c3DrainCOWBudget(t, mgr, budget)
		before := budget.Stats()

		tx, err := mgr.nativeJSON.Begin(col)
		if err != nil {
			t.Fatalf("%s Begin: %v", label, err)
		}
		blocker, err := budget.AcquireExternal(0)
		if err != nil {
			_ = tx.Close()
			t.Fatalf("%s AcquireExternal: %v", label, err)
		}
		headroom := inFlightHeadroom()
		if headroom > 256 {
			if err := blocker.Resize(headroom - 256); err != nil {
				blocker.Close()
				_ = tx.Close()
				t.Fatalf("%s Resize: %v", label, err)
			}
		}
		err = op(tx)
		blocker.Close()
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			_ = tx.Close()
			t.Fatalf("%s err=%v, want memtable.ErrCOWCapacity", label, err)
		}
		if err := tx.Close(); err != nil {
			t.Fatalf("%s Close: %v", label, err)
		}
		w6c3DrainCOWBudget(t, mgr, budget)
		after := budget.Stats()
		if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
			t.Fatalf("%s COW lease leak: before=%+v after=%+v", label, before, after)
		}
	}

	// 1. InsertBatchInto (JSON) under tight COW budget.
	freshIDs := make([][]byte, n)
	for i := 0; i < n; i++ {
		freshIDs[i] = []byte(fmt.Sprintf("new_%04d", i))
	}
	assertTightRefusal("InsertBatchInto(JSON)", "w22_cow_json", func(tx *NativeJSONTxn) error {
		return tx.InsertBatchInto("w22_cow_json", freshIDs, jsonDocs)
	})

	// 2. replaceBatchIntoNoResult (JSON) under tight COW budget.
	assertTightRefusal("replaceBatchIntoNoResult(JSON)", "w22_cow_json", func(tx *NativeJSONTxn) error {
		return tx.replaceBatchIntoNoResult("w22_cow_json", jsonIDs, jsonDocs)
	})

	// 3. replaceBatchIntoNoResult (TemplateV1) under tight COW budget.
	assertTightRefusal("replaceBatchIntoNoResult(TemplateV1)", "w22_cow_tpl", func(tx *NativeJSONTxn) error {
		return tx.replaceBatchIntoNoResult("w22_cow_tpl", tplIDs, tplDocs)
	})
}

func TestW22_4_ConcurrentRaceStress(t *testing.T) {
	_, mgr, _, _ := openNativeJSONPoolTestManager(t, "w22_race_json")
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "w22_race_tpl",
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
	}); err != nil {
		t.Fatalf("CreateCollection(w22_race_tpl): %v", err)
	}

	const (
		workers = 8
		batchN  = 48
		rounds  = 3
	)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				// JSON worker batch (unsorted IDs to exercise order pool too).
				jIDs := make([][]byte, batchN)
				jDocs := make([][]byte, batchN)
				jRepDocs := make([][]byte, batchN)
				for i := 0; i < batchN; i++ {
					idx := batchN - 1 - i
					k := fmt.Sprintf("w%02d_r%02d_%04d", worker, r, idx)
					jIDs[i] = []byte(k)
					jDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"w":%d,"r":%d,"v":%d}`, k, worker, r, idx))
					jRepDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"w":%d,"r":%d,"v":%d,"rep":true}`, k, worker, r, idx+1000))
				}

				for attempt := 0; ; attempt++ {
					tx, err := mgr.nativeJSON.Begin("w22_race_json")
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d Begin(json insert): %w", worker, r, err)
						return
					}
					if err := tx.InsertBatchInto("w22_race_json", jIDs, jDocs); err != nil {
						_ = tx.Close()
						errCh <- fmt.Errorf("w%d r%d InsertBatchInto(json): %w", worker, r, err)
						return
					}
					err = tx.Commit()
					_ = tx.Close()
					if err == nil {
						break
					}
					if errors.Is(err, backenddb.ErrConcurrentModification) && attempt < 32 {
						continue
					}
					errCh <- fmt.Errorf("w%d r%d Commit(json insert): %w", worker, r, err)
					return
				}

				for attempt := 0; ; attempt++ {
					txRep, err := mgr.nativeJSON.Begin("w22_race_json")
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d Begin(json rep): %w", worker, r, err)
						return
					}
					if r%2 == 0 {
						err = txRep.replaceBatchIntoNoResult("w22_race_json", jIDs, jRepDocs)
					} else {
						_, err = txRep.replaceBatchInto("w22_race_json", jIDs, jRepDocs)
					}
					if err != nil {
						_ = txRep.Close()
						errCh <- fmt.Errorf("w%d r%d replace(json): %w", worker, r, err)
						return
					}
					err = txRep.Commit()
					_ = txRep.Close()
					if err == nil {
						break
					}
					if errors.Is(err, backenddb.ErrConcurrentModification) && attempt < 32 {
						continue
					}
					errCh <- fmt.Errorf("w%d r%d Commit(json rep): %w", worker, r, err)
					return
				}

				// TemplateV1 worker batch.
				tIDs := make([][]byte, batchN)
				tDocs := make([][]byte, batchN)
				tRepDocs := make([][]byte, batchN)
				base := int64((worker*rounds + r + 1) * 1000)
				for i := 0; i < batchN; i++ {
					id := base + int64(batchN-1-i)
					tIDs[i] = w12_3_encodeKey(id)
					tDocs[i] = w12_3_makeRecordDoc(t, id, id, fmt.Sprintf("w%d_r%d_init", worker, r), true)
					tRepDocs[i] = w12_3_makeRecordDoc(t, id, id+1, fmt.Sprintf("w%d_r%d_rep", worker, r), false)
				}
				for attempt := 0; ; attempt++ {
					txT, err := mgr.nativeJSON.beginPooled("w22_race_tpl")
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d beginPooled(tpl insert): %w", worker, r, err)
						return
					}
					if err := txT.InsertBatchInto("w22_race_tpl", tIDs, tDocs); err != nil {
						_ = txT.releasePooled()
						errCh <- fmt.Errorf("w%d r%d InsertBatchInto(tpl): %w", worker, r, err)
						return
					}
					err = txT.Commit()
					_ = txT.releasePooled()
					if err == nil {
						break
					}
					if errors.Is(err, backenddb.ErrConcurrentModification) && attempt < 32 {
						continue
					}
					errCh <- fmt.Errorf("w%d r%d Commit(tpl insert): %w", worker, r, err)
					return
				}

				for attempt := 0; ; attempt++ {
					txTRep, err := mgr.nativeJSON.beginPooled("w22_race_tpl")
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d beginPooled(tpl rep): %w", worker, r, err)
						return
					}
					if r%2 == 0 {
						err = txTRep.replaceBatchIntoNoResult("w22_race_tpl", tIDs, tRepDocs)
					} else {
						_, err = txTRep.replaceBatchInto("w22_race_tpl", tIDs, tRepDocs)
					}
					if err != nil {
						_ = txTRep.releasePooled()
						errCh <- fmt.Errorf("w%d r%d replace(tpl): %w", worker, r, err)
						return
					}
					err = txTRep.Commit()
					_ = txTRep.releasePooled()
					if err == nil {
						break
					}
					if errors.Is(err, backenddb.ErrConcurrentModification) && attempt < 32 {
						continue
					}
					errCh <- fmt.Errorf("w%d r%d Commit(tpl rep): %w", worker, r, err)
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

func BenchmarkW22_4_StageNativeInsert(b *testing.B) {
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("JSON/N=%d", n), func(b *testing.B) {
			_, mgr, _, _ := openNativeJSONPoolTestManager(b, "w22_bench_ins_json")
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("k_%06d", i))
				docs[i] = []byte(fmt.Sprintf(`{"_id":"k_%06d","v":%d,"tag":"bench_insert"}`, i, i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.nativeJSON.beginPooled("w22_bench_ins_json")
				if err != nil {
					b.Fatal(err)
				}
				if err := tx.InsertBatchInto("w22_bench_ins_json", ids, docs); err != nil {
					_ = tx.releasePooled()
					b.Fatal(err)
				}
				if err := tx.releasePooled(); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("TemplateV1/N=%d", n), func(b *testing.B) {
			_, mgr, recCol, _ := w12_3_openTemplateFixture(b, false)
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				id := int64(i + 1)
				ids[i] = w12_3_encodeKey(id)
				docs[i] = w12_3_makeRecordDoc(b, id, id*10, "bench_insert", i%2 == 0)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.nativeJSON.beginPooled(recCol.name)
				if err != nil {
					b.Fatal(err)
				}
				if err := tx.InsertBatchInto(recCol.name, ids, docs); err != nil {
					_ = tx.releasePooled()
					b.Fatal(err)
				}
				if err := tx.releasePooled(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkW22_4_ReplaceBatchIntoCore(b *testing.B) {
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("JSON_NoResult/N=%d", n), func(b *testing.B) {
			_, mgr, _, _ := openNativeJSONPoolTestManager(b, "w22_bench_rep_json")
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			repDocs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("k_%06d", i))
				docs[i] = []byte(fmt.Sprintf(`{"_id":"k_%06d","v":%d,"tag":"init"}`, i, i))
				repDocs[i] = []byte(fmt.Sprintf(`{"_id":"k_%06d","v":%d,"tag":"rep"}`, i, i+1))
			}
			seedTx, err := mgr.nativeJSON.beginPooled("w22_bench_rep_json")
			if err != nil {
				b.Fatal(err)
			}
			if err := seedTx.InsertBatchInto("w22_bench_rep_json", ids, docs); err != nil {
				_ = seedTx.releasePooled()
				b.Fatal(err)
			}
			if err := seedTx.Commit(); err != nil {
				_ = seedTx.releasePooled()
				b.Fatal(err)
			}
			_ = seedTx.releasePooled()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.nativeJSON.beginPooled("w22_bench_rep_json")
				if err != nil {
					b.Fatal(err)
				}
				if err := tx.replaceBatchIntoNoResult("w22_bench_rep_json", ids, repDocs); err != nil {
					_ = tx.releasePooled()
					b.Fatal(err)
				}
				if err := tx.releasePooled(); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("TemplateV1_NoResult/N=%d", n), func(b *testing.B) {
			_, mgr, recCol, _ := w12_3_openTemplateFixture(b, false)
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			repDocs := make([][]byte, n)
			for i := 0; i < n; i++ {
				id := int64(i + 1)
				ids[i] = w12_3_encodeKey(id)
				docs[i] = w12_3_makeRecordDoc(b, id, id*10, "init", i%2 == 0)
				repDocs[i] = w12_3_makeRecordDoc(b, id, id*20, "rep", i%2 == 1)
			}
			seedTx, err := mgr.nativeJSON.beginPooled(recCol.name)
			if err != nil {
				b.Fatal(err)
			}
			if err := seedTx.InsertBatchInto(recCol.name, ids, docs); err != nil {
				_ = seedTx.releasePooled()
				b.Fatal(err)
			}
			if err := seedTx.Commit(); err != nil {
				_ = seedTx.releasePooled()
				b.Fatal(err)
			}
			_ = seedTx.releasePooled()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.nativeJSON.beginPooled(recCol.name)
				if err != nil {
					b.Fatal(err)
				}
				if err := tx.replaceBatchIntoNoResult(recCol.name, ids, repDocs); err != nil {
					_ = tx.releasePooled()
					b.Fatal(err)
				}
				if err := tx.releasePooled(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
