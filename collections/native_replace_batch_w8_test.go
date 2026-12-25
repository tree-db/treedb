package collections

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func w8_1409_openManager(tb testing.TB, metas ...*CollectionMeta) (*treedb.DB, *CollectionManager, *memtable.COWBudget, func() error) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	db, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	handle, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(handle)
	for _, meta := range metas {
		if _, err := mgr.CreateCollection(meta); err != nil {
			_ = mgr.Close()
			_ = db.Close()
			tb.Fatalf("CreateCollection(%s): %v", meta.Name, err)
		}
	}
	held, err := mgr.nativeJSON.captureCatalog(metas[0].Name)
	if err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("captureCatalog: %v", err)
	}
	budget, ok := held.capture.NativeAllocator().(*memtable.COWBudget)
	if err := held.Close(); err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("close capture: %v", err)
	}
	if !ok || budget == nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("expected *memtable.COWBudget native allocator")
	}
	closeAll := func() error {
		err1 := mgr.Close()
		err2 := db.Close()
		if err1 != nil {
			return err1
		}
		return err2
	}
	return db, mgr, budget, closeAll
}

func w8_1409_makeFixedSizeJSONDoc(id int, targetLen int, tag string) []byte {
	prefix := fmt.Sprintf(`{"id":%d,"tag":"%s","p":"`, id, tag)
	suffix := `"}`
	padLen := targetLen - len(prefix) - len(suffix)
	if padLen < 0 {
		panic(fmt.Sprintf("targetLen=%d too small for prefix+suffix=%d", targetLen, len(prefix)+len(suffix)))
	}
	var b strings.Builder
	b.Grow(targetLen)
	b.WriteString(prefix)
	for i := 0; i < padLen; i++ {
		b.WriteByte('a' + byte((id+i)%26))
	}
	b.WriteString(suffix)
	out := []byte(b.String())
	if len(out) != targetLen {
		panic(fmt.Sprintf("len(out)=%d != targetLen=%d", len(out), targetLen))
	}
	return out
}

func w8_1409_makeClosureItems(ids, docs [][]byte) []UpdateBatchItem {
	items := make([]UpdateBatchItem, len(ids))
	for i := range ids {
		doc := docs[i]
		items[i] = UpdateBatchItem{
			DocumentID: ids[i],
			Update: func([]byte) ([]byte, bool, error) {
				return doc, true, nil
			},
		}
	}
	return items
}

func TestW8_NativeReplaceBatchInto_ParityWithUpdateBatchInto(t *testing.T) {
	t.Run("JSON_SortedUnsortedMissingSingleNonPrefetchedAndIsolation", func(t *testing.T) {
		meta := &CollectionMeta{
			Name: "docs",
			Indexes: []IndexDefinition{
				{Name: "idx_k", Field: "k", ValueType: IndexValueInt64},
			},
		}
		_, mgrA, _, closeA := w8_1409_openManager(t, meta)
		defer func() { _ = closeA() }()
		_, mgrB, _, closeB := w8_1409_openManager(t, meta)
		defer func() { _ = closeB() }()

		const n = 20
		seedIDs := make([][]byte, n)
		seedDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			seedIDs[i] = []byte(fmt.Sprintf("k-%04d", i))
			seedDocs[i] = []byte(fmt.Sprintf(`{"id":%d,"k":%d,"v":"init-%d"}`, i, i, i))
		}
		for _, mgr := range []*CollectionManager{mgrA, mgrB} {
			tx, err := mgr.nativeJSON.Begin("docs")
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.InsertBatch(seedIDs, seedDocs); err != nil {
				_ = tx.Close()
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}

		// 1. Sorted batch with missing row in the middle.
		sortedIDs := [][]byte{
			[]byte("k-0001"),
			[]byte("k-0003"),
			[]byte("k-missing-1"),
			[]byte("k-0005"),
		}
		sortedDocs := [][]byte{
			[]byte(`{"id":1,"k":101,"v":"sorted-1"}`),
			[]byte(`{"id":3,"k":103,"v":"sorted-3"}`),
			[]byte(`{"id":999,"k":999,"v":"missing"}`),
			[]byte(`{"id":5,"k":105,"v":"sorted-5"}`),
		}
		// Copy caller slices to mutate immediately after replaceBatchInto returns.
		mutIDs := make([][]byte, len(sortedIDs))
		mutDocs := make([][]byte, len(sortedDocs))
		for i := range sortedIDs {
			mutIDs[i] = bytes.Clone(sortedIDs[i])
			mutDocs[i] = bytes.Clone(sortedDocs[i])
		}

		txA, err := mgrA.nativeJSON.Begin("docs")
		if err != nil {
			t.Fatal(err)
		}
		resA, err := txA.UpdateBatchInto("docs", w8_1409_makeClosureItems(sortedIDs, sortedDocs))
		if err != nil {
			_ = txA.Close()
			t.Fatalf("UpdateBatchInto sorted: %v", err)
		}
		if err := txA.Commit(); err != nil {
			t.Fatalf("UpdateBatchInto sorted Commit: %v", err)
		}

		txB, err := mgrB.nativeJSON.Begin("docs")
		if err != nil {
			t.Fatal(err)
		}
		resB, err := txB.replaceBatchInto("docs", mutIDs, mutDocs)
		if err != nil {
			_ = txB.Close()
			t.Fatalf("replaceBatchInto sorted: %v", err)
		}
		// Clobber caller-owned slices before Commit to prove zero aliasing.
		for i := range mutIDs {
			for j := range mutIDs[i] {
				mutIDs[i][j] = 'Z'
			}
			for j := range mutDocs[i] {
				mutDocs[i][j] = 'X'
			}
		}
		if err := txB.Commit(); err != nil {
			t.Fatalf("replaceBatchInto sorted Commit: %v", err)
		}
		if fmt.Sprintf("%+v", resA) != fmt.Sprintf("%+v", resB) {
			t.Fatalf("sorted results mismatch: UpdateBatchInto=%+v replaceBatchInto=%+v", resA, resB)
		}

		// 2. Unsorted batch + second call in the same txn (exercises !prefetched path)
		//    + single-row batch.
		unsortedIDs := [][]byte{[]byte("k-0010"), []byte("k-0002"), []byte("k-missing-2"), []byte("k-0008")}
		unsortedDocs := [][]byte{
			[]byte(`{"id":10,"k":210,"v":"unsorted-10"}`),
			[]byte(`{"id":2,"k":202,"v":"unsorted-2"}`),
			[]byte(`{"id":998,"k":998,"v":"missing-2"}`),
			[]byte(`{"id":8,"k":208,"v":"unsorted-8"}`),
		}
		secondIDs := [][]byte{[]byte("k-0002"), []byte("k-0012")}
		secondDocs := [][]byte{
			[]byte(`{"id":2,"k":302,"v":"second-2"}`),
			[]byte(`{"id":12,"k":312,"v":"second-12"}`),
		}
		singleID := [][]byte{[]byte("k-0015")}
		singleDoc := [][]byte{[]byte(`{"id":15,"k":415,"v":"single-15"}`)}

		for tcIdx, mgr := range []*CollectionManager{mgrA, mgrB} {
			tx, err := mgr.nativeJSON.Begin("docs")
			if err != nil {
				t.Fatal(err)
			}
			var r1, r2, r3 []UpdateBatchResult
			if tcIdx == 0 {
				r1, err = tx.UpdateBatchInto("docs", w8_1409_makeClosureItems(unsortedIDs, unsortedDocs))
				if err == nil {
					r2, err = tx.UpdateBatchInto("docs", w8_1409_makeClosureItems(secondIDs, secondDocs))
				}
				if err == nil {
					r3, err = tx.UpdateBatchInto("docs", w8_1409_makeClosureItems(singleID, singleDoc))
				}
			} else {
				r1, err = tx.replaceBatchInto("docs", unsortedIDs, unsortedDocs)
				if err == nil {
					r2, err = tx.replaceBatchInto("docs", secondIDs, secondDocs)
				}
				if err == nil {
					r3, err = tx.replaceBatchInto("docs", singleID, singleDoc)
				}
			}
			if err != nil {
				_ = tx.Close()
				t.Fatalf("mgr[%d] batch err: %v", tcIdx, err)
			}
			if len(r1) != 4 || !r1[0].Modified || !r1[1].Modified || r1[2].Matched || !r1[3].Modified {
				_ = tx.Close()
				t.Fatalf("mgr[%d] unexpected r1=%+v", tcIdx, r1)
			}
			if len(r2) != 2 || !r2[0].Modified || !r2[1].Modified {
				_ = tx.Close()
				t.Fatalf("mgr[%d] unexpected r2=%+v", tcIdx, r2)
			}
			if len(r3) != 1 || !r3[0].Modified {
				_ = tx.Close()
				t.Fatalf("mgr[%d] unexpected r3=%+v", tcIdx, r3)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("mgr[%d] commit: %v", tcIdx, err)
			}
		}

		// Verify 100% document and secondary-index parity across all seeded keys.
		colA, err := mgrA.OpenCollection("docs")
		if err != nil {
			t.Fatal(err)
		}
		colB, err := mgrB.OpenCollection("docs")
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range seedIDs {
			gotA, errA := mgrA.nativeJSON.Get("docs", id)
			gotB, errB := mgrB.nativeJSON.Get("docs", id)
			if errA != nil || errB != nil || !bytes.Equal(gotA, gotB) {
				t.Fatalf("doc %q mismatch: A=(%q,%v) B=(%q,%v)", id, gotA, errA, gotB, errB)
			}
		}
		for _, targetK := range []int64{101, 302, 208, 312, 415} {
			qA, err := colA.FindByIndexValue("idx_k", targetK)
			if err != nil {
				t.Fatalf("colA FindByIndexValue(%d): %v", targetK, err)
			}
			qB, err := colB.FindByIndexValue("idx_k", targetK)
			if err != nil {
				t.Fatalf("colB FindByIndexValue(%d): %v", targetK, err)
			}
			if len(qA) != 1 || len(qB) != 1 || !bytes.Equal(qA[0], qB[0]) {
				t.Fatalf("index k=%d mismatch: A=%q B=%q", targetK, qA, qB)
			}
		}
	})

	t.Run("BSON_ValidAndIDMismatchParity", func(t *testing.T) {
		meta := &CollectionMeta{
			Name: "bson_docs",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatBSON,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_age", Field: "age", ValueType: IndexValueBSONOrderedV2},
			},
		}
		_, mgr, _, closeAll := w8_1409_openManager(t, meta)
		defer func() { _ = closeAll() }()

		mkBSON := func(id string, age int64, note string) []byte {
			raw, err := bson.Marshal(bson.D{
				{Key: "_id", Value: id},
				{Key: "age", Value: age},
				{Key: "note", Value: note},
			})
			if err != nil {
				t.Fatalf("bson.Marshal: %v", err)
			}
			return raw
		}

		seedIDs := [][]byte{[]byte("b1"), []byte("b2"), []byte("b3")}
		seedDocs := [][]byte{
			mkBSON("b1", 10, "init"),
			mkBSON("b2", 20, "init"),
			mkBSON("b3", 30, "init"),
		}
		txSeed, err := mgr.nativeJSON.Begin("bson_docs")
		if err != nil {
			t.Fatal(err)
		}
		if err := txSeed.InsertBatch(seedIDs, seedDocs); err != nil {
			_ = txSeed.Close()
			t.Fatal(err)
		}
		if err := txSeed.Commit(); err != nil {
			t.Fatal(err)
		}

		// Valid BSON replacement.
		txOK, err := mgr.nativeJSON.Begin("bson_docs")
		if err != nil {
			t.Fatal(err)
		}
		res, err := txOK.replaceBatchInto("bson_docs",
			[][]byte{[]byte("b1"), []byte("b3"), []byte("b_missing")},
			[][]byte{mkBSON("b1", 110, "upd1"), mkBSON("b3", 130, "upd3"), mkBSON("b_missing", 0, "miss")},
		)
		if err != nil {
			_ = txOK.Close()
			t.Fatalf("replaceBatchInto BSON: %v", err)
		}
		if len(res) != 3 || !res[0].Modified || !res[1].Modified || res[2].Matched {
			_ = txOK.Close()
			t.Fatalf("unexpected BSON results: %+v", res)
		}
		if err := txOK.Commit(); err != nil {
			t.Fatalf("Commit BSON: %v", err)
		}

		col, err := mgr.OpenCollection("bson_docs")
		if err != nil {
			t.Fatal(err)
		}
		gotIdx, err := col.FindByIndexValue("idx_age", int64(130))
		if err != nil || len(gotIdx) != 1 || !bytes.Equal(gotIdx[0], []byte("b3")) {
			t.Fatalf("FindByIndexValue(130) = %q, err=%v; want [b3]", gotIdx, err)
		}

		// BSON _id mismatch must fail identically to UpdateBatchInto and set t.failure.
		badDocs := [][]byte{mkBSON("b1", 210, "ok"), mkBSON("WRONG_ID", 220, "bad")}
		txBadUpd, err := mgr.nativeJSON.Begin("bson_docs")
		if err != nil {
			t.Fatal(err)
		}
		_, errUpd := txBadUpd.UpdateBatchInto("bson_docs", w8_1409_makeClosureItems([][]byte{[]byte("b1"), []byte("b2")}, badDocs))
		_ = txBadUpd.Close()

		txBadRep, err := mgr.nativeJSON.Begin("bson_docs")
		if err != nil {
			t.Fatal(err)
		}
		_, errRep := txBadRep.replaceBatchInto("bson_docs", [][]byte{[]byte("b1"), []byte("b2")}, badDocs)
		if errUpd == nil || errRep == nil || errUpd.Error() != errRep.Error() {
			_ = txBadRep.Close()
			t.Fatalf("BSON _id mismatch error parity failed: UpdateBatchInto=%v replaceBatchInto=%v", errUpd, errRep)
		}
		// Sticky t.failure must reject subsequent operations on the same txn.
		if _, stickyErr := txBadRep.replaceBatchInto("bson_docs", [][]byte{[]byte("b1")}, [][]byte{mkBSON("b1", 1, "x")}); stickyErr != errRep {
			_ = txBadRep.Close()
			t.Fatalf("expected sticky t.failure=%v, got %v", errRep, stickyErr)
		}
		if err := txBadRep.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("TemplateV1_TD1HBeforeTD1IAndStoredTemplate", func(t *testing.T) {
		meta := &CollectionMeta{
			Name: "tmpl_docs",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatTemplateV1,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_val", Field: "val", ValueType: IndexValueString},
			},
		}
		_, mgr, _, closeAll := w8_1409_openManager(t, meta)
		defer func() { _ = closeAll() }()

		var storedEnc TemplateV1Encoder
		seed1, err := storedEnc.EncodeDocumentJSON([]byte(`{"id":"d1","val":"v0"}`))
		if err != nil {
			t.Fatal(err)
		}
		seed2, err := storedEnc.EncodeDocumentJSON([]byte(`{"id":"d2","val":"v0"}`))
		if err != nil {
			t.Fatal(err)
		}
		txSeed, err := mgr.nativeJSON.Begin("tmpl_docs")
		if err != nil {
			t.Fatal(err)
		}
		if err := txSeed.InsertBatch([][]byte{[]byte("d1"), []byte("d2")}, [][]byte{seed1, seed2}); err != nil {
			_ = txSeed.Close()
			t.Fatal(err)
		}
		if err := txSeed.Commit(); err != nil {
			t.Fatal(err)
		}

		// Case 1: TD1H referencing stored template.
		storedTD1H, err := storedEnc.EncodeDocumentJSON([]byte(`{"id":"d1","val":"stored-td1h"}`))
		if err != nil {
			t.Fatal(err)
		}
		if !hasTemplateV1Magic(storedTD1H, templateV1InsertDocumentMagic) {
			t.Fatalf("expected TD1H magic")
		}
		tx1, err := mgr.nativeJSON.Begin("tmpl_docs")
		if err != nil {
			t.Fatal(err)
		}
		res1, err := tx1.replaceBatchInto("tmpl_docs", [][]byte{[]byte("d1")}, [][]byte{storedTD1H})
		if err != nil {
			_ = tx1.Close()
			t.Fatalf("replaceBatchInto(stored TD1H): %v", err)
		}
		if len(res1) != 1 || !res1[0].Matched || !res1[0].Modified {
			_ = tx1.Close()
			t.Fatalf("unexpected res1=%+v", res1)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("Commit stored TD1H: %v", err)
		}

		// Case 2: TD1H preceding its defining TD1I in the same batch!
		var batchEnc TemplateV1Encoder
		batchTD1I, err := batchEnc.EncodeDocumentJSON([]byte(`{"id":"d2","extra_w8":"def-i","val":"batch-i"}`))
		if err != nil {
			t.Fatal(err)
		}
		batchTD1H, err := batchEnc.EncodeDocumentJSON([]byte(`{"id":"d1","extra_w8":"ref-h","val":"batch-h"}`))
		if err != nil {
			t.Fatal(err)
		}
		if !hasTemplateV1Magic(batchTD1I, templateV1InputMagic) || !hasTemplateV1Magic(batchTD1H, templateV1InsertDocumentMagic) {
			t.Fatalf("expected TD1I + TD1H pair")
		}
		tx2, err := mgr.nativeJSON.Begin("tmpl_docs")
		if err != nil {
			t.Fatal(err)
		}
		res2, err := tx2.replaceBatchInto("tmpl_docs",
			[][]byte{[]byte("d1"), []byte("d2")},
			[][]byte{batchTD1H, batchTD1I},
		)
		if err != nil {
			_ = tx2.Close()
			t.Fatalf("replaceBatchInto(TD1H before TD1I): %v", err)
		}
		if len(res2) != 2 || !res2[0].Modified || !res2[1].Modified {
			_ = tx2.Close()
			t.Fatalf("unexpected res2=%+v", res2)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("Commit TD1H+TD1I: %v", err)
		}

		col, err := mgr.OpenCollection("tmpl_docs")
		if err != nil {
			t.Fatal(err)
		}
		if ids, err := col.FindByIndex("idx_val", "batch-h"); err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("d1")) {
			t.Fatalf("FindByIndex(batch-h) = %q, err=%v; want [d1]", ids, err)
		}
		if ids, err := col.FindByIndex("idx_val", "batch-i"); err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("d2")) {
			t.Fatalf("FindByIndex(batch-i) = %q, err=%v; want [d2]", ids, err)
		}
	})

	t.Run("UniqueIndexSwapAndConflict", func(t *testing.T) {
		meta := &CollectionMeta{
			Name: "uniq_docs",
			Indexes: []IndexDefinition{
				{Name: "idx_email", Field: "email", ValueType: IndexValueString, Unique: true},
			},
		}
		_, mgr, _, closeAll := w8_1409_openManager(t, meta)
		defer func() { _ = closeAll() }()

		txSeed, err := mgr.nativeJSON.Begin("uniq_docs")
		if err != nil {
			t.Fatal(err)
		}
		if err := txSeed.InsertBatch(
			[][]byte{[]byte("u1"), []byte("u2")},
			[][]byte{[]byte(`{"email":"a@example.com"}`), []byte(`{"email":"b@example.com"}`)},
		); err != nil {
			_ = txSeed.Close()
			t.Fatal(err)
		}
		if err := txSeed.Commit(); err != nil {
			t.Fatal(err)
		}

		// Atomic unique value swap across u1 and u2 must succeed.
		txSwap, err := mgr.nativeJSON.Begin("uniq_docs")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := txSwap.replaceBatchInto("uniq_docs",
			[][]byte{[]byte("u1"), []byte("u2")},
			[][]byte{[]byte(`{"email":"b@example.com"}`), []byte(`{"email":"a@example.com"}`)},
		); err != nil {
			_ = txSwap.Close()
			t.Fatalf("replaceBatchInto unique swap: %v", err)
		}
		if err := txSwap.Commit(); err != nil {
			t.Fatalf("Commit unique swap: %v", err)
		}

		// Duplicate unique value across u1 and u2 must fail on Commit.
		txConflict, err := mgr.nativeJSON.Begin("uniq_docs")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := txConflict.replaceBatchInto("uniq_docs",
			[][]byte{[]byte("u1"), []byte("u2")},
			[][]byte{[]byte(`{"email":"dup@example.com"}`), []byte(`{"email":"dup@example.com"}`)},
		); err != nil {
			_ = txConflict.Close()
			t.Fatalf("stage duplicate unique: %v", err)
		}
		if err := txConflict.Commit(); !errors.Is(err, ErrUniqueIndexConflict) {
			t.Fatalf("Commit duplicate unique err=%v, want ErrUniqueIndexConflict", err)
		}
	})

	t.Run("ValidationAndErrorCases", func(t *testing.T) {
		meta := &CollectionMeta{Name: "val_docs"}
		_, mgr, _, closeAll := w8_1409_openManager(t, meta)
		defer func() { _ = closeAll() }()

		// Nil receiver -> ErrClosed.
		var nilTxn *NativeJSONTxn
		if _, err := nilTxn.replaceBatchInto("val_docs", nil, nil); !errors.Is(err, backenddb.ErrClosed) {
			t.Fatalf("nil txn err=%v, want ErrClosed", err)
		}

		// Empty inputs -> (nil, nil).
		tx, err := mgr.nativeJSON.Begin("val_docs")
		if err != nil {
			t.Fatal(err)
		}
		if res, err := tx.replaceBatchInto("val_docs", nil, nil); err != nil || res != nil {
			_ = tx.Close()
			t.Fatalf("empty replaceBatchInto = (%v, %v), want (nil, nil)", res, err)
		}
		// Closed txn -> ErrClosed.
		if err := tx.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.replaceBatchInto("val_docs", [][]byte{[]byte("a")}, [][]byte{[]byte(`{}`)}); !errors.Is(err, backenddb.ErrClosed) {
			t.Fatalf("closed txn err=%v, want ErrClosed", err)
		}

		cases := []struct {
			name    string
			ids     [][]byte
			docs    [][]byte
			wantErr func(error) bool
		}{
			{
				name:    "mismatched_lengths",
				ids:     [][]byte{[]byte("a"), []byte("b")},
				docs:    [][]byte{[]byte(`{}`)},
				wantErr: func(err error) bool { return errors.Is(err, backenddb.ErrNativeSemanticUnsupported) },
			},
			{
				name:    "empty_id_single",
				ids:     [][]byte{{}},
				docs:    [][]byte{[]byte(`{}`)},
				wantErr: func(err error) bool { return err != nil && strings.Contains(err.Error(), "cannot be empty") },
			},
			{
				name:    "empty_doc_single",
				ids:     [][]byte{[]byte("a")},
				docs:    [][]byte{{}},
				wantErr: func(err error) bool { return err != nil && strings.Contains(err.Error(), "cannot be empty") },
			},
			{
				name:    "duplicate_sorted_adjacent",
				ids:     [][]byte{[]byte("a"), []byte("a")},
				docs:    [][]byte{[]byte(`{}`), []byte(`{}`)},
				wantErr: func(err error) bool { return errors.Is(err, ErrDuplicateDocumentID) },
			},
			{
				name:    "duplicate_unsorted_nonadjacent",
				ids:     [][]byte{[]byte("c"), []byte("a"), []byte("c")},
				docs:    [][]byte{[]byte(`{}`), []byte(`{}`), []byte(`{}`)},
				wantErr: func(err error) bool { return errors.Is(err, ErrDuplicateDocumentID) },
			},
			{
				name:    "empty_doc_at_index_1",
				ids:     [][]byte{[]byte("a"), []byte("b")},
				docs:    [][]byte{[]byte(`{}`), {}},
				wantErr: func(err error) bool { return err != nil && strings.Contains(err.Error(), "index 1") },
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				txC, err := mgr.nativeJSON.Begin("val_docs")
				if err != nil {
					t.Fatal(err)
				}
				_, err = txC.replaceBatchInto("val_docs", tc.ids, tc.docs)
				if !tc.wantErr(err) {
					_ = txC.Close()
					t.Fatalf("%s: unexpected err=%v", tc.name, err)
				}
				if err := txC.Close(); err != nil {
					t.Fatal(err)
				}
			})
		}
	})

	t.Run("TightCOWBudget_LowerChargeAndCleanUnwind", func(t *testing.T) {
		meta := &CollectionMeta{Name: "tight_rep"}
		_, mgr, budget, closeAll := w8_1409_openManager(t, meta)
		defer func() {
			if err := closeAll(); err != nil {
				t.Fatal(err)
			}
		}()

		// 513 rows x 128 B = 65,664 B straddles the 64 KiB boundary so both
		// prefetch inline copy AND replaceBatchInto exercise chunked slab packing!
		const n = 513
		ids := make([][]byte, n)
		seedDocs := make([][]byte, n)
		replDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("r-%04d", i))
			seedDocs[i] = w8_1409_makeFixedSizeJSONDoc(i, 128, "seed")
			replDocs[i] = w8_1409_makeFixedSizeJSONDoc(i, 128, "repl")
		}
		txSeed, err := mgr.nativeJSON.Begin("tight_rep")
		if err != nil {
			t.Fatal(err)
		}
		if err := txSeed.InsertBatch(ids, seedDocs); err != nil {
			_ = txSeed.Close()
			t.Fatal(err)
		}
		if err := txSeed.Commit(); err != nil {
			t.Fatal(err)
		}

		// Measure stage charge for UpdateBatchInto vs replaceBatchInto.
		txUpd, err := mgr.nativeJSON.Begin("tight_rep")
		if err != nil {
			t.Fatal(err)
		}
		updInit := txUpd.charge
		if _, err := txUpd.UpdateBatchInto("tight_rep", w8_1409_makeClosureItems(ids, replDocs)); err != nil {
			_ = txUpd.Close()
			t.Fatalf("UpdateBatchInto probe: %v", err)
		}
		updNeed := (txUpd.charge - updInit) + txUpd.bindings[0].stageCharge + txUpd.bindings[0].validationCharge
		if err := txUpd.Close(); err != nil {
			t.Fatal(err)
		}

		txRep, err := mgr.nativeJSON.Begin("tight_rep")
		if err != nil {
			t.Fatal(err)
		}
		repInit := txRep.charge
		if _, err := txRep.replaceBatchInto("tight_rep", ids, replDocs); err != nil {
			_ = txRep.Close()
			t.Fatalf("replaceBatchInto probe: %v", err)
		}
		repNeed := (txRep.charge - repInit) + txRep.bindings[0].stageCharge + txRep.bindings[0].validationCharge
		if err := txRep.Close(); err != nil {
			t.Fatal(err)
		}
		if repNeed >= updNeed {
			t.Fatalf("expected replaceBatchInto COW charge (%d) < UpdateBatchInto (%d)", repNeed, updNeed)
		}

		// 1. Budget strictly below repNeed must fail with ErrCOWCapacity and leak zero bytes on Close.
		if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
			t.Fatal(err)
		}
		beforeFail := budget.Stats()
		txFail, err := mgr.nativeJSON.Begin("tight_rep")
		if err != nil {
			t.Fatal(err)
		}
		blocker, err := budget.AcquireExternal(0)
		if err != nil {
			_ = txFail.Close()
			t.Fatal(err)
		}
		used := budget.Stats().ReservedBytes
		limit := budget.Limits().MaxInFlightBytes
		tooSmall := repNeed / 2
		if err := blocker.Resize(limit - used - tooSmall); err != nil {
			blocker.Close()
			_ = txFail.Close()
			t.Fatal(err)
		}
		_, capErr := txFail.replaceBatchInto("tight_rep", ids, replDocs)
		blocker.Close()
		if !errors.Is(capErr, memtable.ErrCOWCapacity) {
			_ = txFail.Close()
			t.Fatalf("tight replaceBatchInto err=%v, want ErrCOWCapacity", capErr)
		}
		if !errors.Is(txFail.failure, memtable.ErrCOWCapacity) {
			_ = txFail.Close()
			t.Fatalf("txFail.failure=%v, want ErrCOWCapacity", txFail.failure)
		}
		if err := txFail.Close(); err != nil {
			t.Fatal(err)
		}
		if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
			t.Fatal(err)
		}
		if st := budget.Stats(); st.ExternalBytes != beforeFail.ExternalBytes || st.ExternalLeases != beforeFail.ExternalLeases || st.HistoryBytes != beforeFail.HistoryBytes {
			t.Fatalf("leaked COW stats after ErrCOWCapacity close: before=%+v after=%+v", beforeFail, st)
		}

		// 2. Tight budget with exact repNeed + small slack must succeed & commit cleanly.
		txFit, err := mgr.nativeJSON.Begin("tight_rep")
		if err != nil {
			t.Fatal(err)
		}
		blocker2, err := budget.AcquireExternal(0)
		if err != nil {
			_ = txFit.Close()
			t.Fatal(err)
		}
		used = budget.Stats().ReservedBytes
		leave := repNeed + (4 << 10)
		if err := blocker2.Resize(limit - used - leave); err != nil {
			blocker2.Close()
			_ = txFit.Close()
			t.Fatal(err)
		}
		resFit, err := txFit.replaceBatchInto("tight_rep", ids, replDocs)
		blocker2.Close()
		if err != nil {
			_ = txFit.Close()
			t.Fatalf("tight-fit replaceBatchInto failed (leave=%d, repNeed=%d): %v", leave, repNeed, err)
		}
		if len(resFit) != n || !resFit[0].Modified || !resFit[n-1].Modified {
			_ = txFit.Close()
			t.Fatalf("unexpected resFit summary: len=%d first=%+v last=%+v", len(resFit), resFit[0], resFit[n-1])
		}
		if err := txFit.Commit(); err != nil {
			t.Fatalf("Commit tight-fit replaceBatchInto: %v", err)
		}
		gotLast, err := mgr.nativeJSON.Get("tight_rep", ids[n-1])
		if err != nil || !bytes.Equal(gotLast, replDocs[n-1]) {
			t.Fatalf("post-commit Get(%q) = (%q, %v), want %q", ids[n-1], gotLast, err, replDocs[n-1])
		}
	})

	t.Run("TypedColumnStoreFallback", func(t *testing.T) {
		meta := &CollectionMeta{
			Name: "typed_events",
			Options: CollectionOptions{
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
						{Name: "vec", Path: "vec", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, Owner: TypedStorageOwnerColumnPart},
					},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				},
			},
		}
		_, mgr, _, closeAll := w8_1409_openManager(t, meta)
		defer func() { _ = closeAll() }()

		col, err := mgr.OpenCollection("typed_events")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := col.Insert([]byte("e1"), []byte(`{"label":"old1","vec":[1,2,3,4],"note":"a"}`)); err != nil {
			t.Fatalf("Insert e1: %v", err)
		}
		if _, err := col.Insert([]byte("e2"), []byte(`{"label":"old2","vec":[5,6,7,8],"note":"b"}`)); err != nil {
			t.Fatalf("Insert e2: %v", err)
		}

		tx, err := mgr.nativeJSON.Begin("typed_events")
		if err != nil {
			t.Fatal(err)
		}
		res, err := tx.replaceBatchInto("typed_events",
			[][]byte{[]byte("e1"), []byte("e_missing"), []byte("e2")},
			[][]byte{
				[]byte(`{"label":"new1","vec":[9,10,11,12],"note":"a2"}`),
				[]byte(`{"label":"miss","vec":[0,0,0,0],"note":"m"}`),
				[]byte(`{"label":"new2","vec":[13,14,15,16],"note":"b2"}`),
			},
		)
		if err != nil {
			_ = tx.Close()
			t.Fatalf("typed replaceBatchInto: %v", err)
		}
		if len(res) != 3 || !res[0].Modified || res[1].Matched || !res[2].Modified {
			_ = tx.Close()
			t.Fatalf("unexpected typed results: %+v", res)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("typed Commit: %v", err)
		}
		got1, err := col.Get([]byte("e1"))
		if err != nil || !strings.Contains(string(got1), `"new1"`) {
			t.Fatalf("Get(e1) = (%q, %v), want label=new1", got1, err)
		}
		got2, err := col.Get([]byte("e2"))
		if err != nil || !strings.Contains(string(got2), `"new2"`) {
			t.Fatalf("Get(e2) = (%q, %v), want label=new2", got2, err)
		}
	})
}

func TestW8_PrefetchInlineChunkedSlab_BudgetAndAllocs(t *testing.T) {
	// 1. Unit invariant tests for planNativeByteSlabChunks across boundary-straddling patterns.
	patterns := []struct {
		name      string
		lens      []int
		maxChunks int
	}{
		{
			name: "513x128B_straddles_64KiB",
			lens: func() []int {
				s := make([]int, 513)
				for i := range s {
					s[i] = 128
				}
				return s
			}(),
			maxChunks: 2,
		},
		{
			name: "1000x128B_128000B",
			lens: func() []int {
				s := make([]int, 1000)
				for i := range s {
					s[i] = 128
				}
				return s
			}(),
			maxChunks: 12,
		},
		{
			name: "1025x64B_straddles_64KiB",
			lens: func() []int {
				s := make([]int, 1025)
				for i := range s {
					s[i] = 64
				}
				return s
			}(),
			maxChunks: 2,
		},
		{
			name:      "2x512B_exact_separate",
			lens:      []int{512, 512},
			maxChunks: 2,
		},
		{
			name: "100x1000B_saves_charge",
			lens: func() []int {
				s := make([]int, 100)
				for i := range s {
					s[i] = 1000
				}
				return s
			}(),
			maxChunks: 4,
		},
		{
			name:      "oversized_middle_row",
			lens:      []int{128, 100000, 128},
			maxChunks: 3,
		},
	}
	for _, tc := range patterns {
		t.Run(tc.name, func(t *testing.T) {
			var sepSum uint64
			for _, n := range tc.lens {
				sepSum += memtable.COWAllocationCharge(uint64(n))
			}
			chunks, totalCharge, ok := planNativeByteSlabChunks(len(tc.lens), func(i int) int { return tc.lens[i] }, nil)
			if !ok {
				t.Fatalf("planNativeByteSlabChunks returned ok=false")
			}
			if totalCharge > sepSum {
				t.Fatalf("totalCharge=%d > separateSum=%d", totalCharge, sepSum)
			}
			if len(chunks) > tc.maxChunks {
				t.Fatalf("len(chunks)=%d > maxChunks=%d (chunks=%+v)", len(chunks), tc.maxChunks, chunks)
			}
			// Verify every chunk covers contiguous items and satisfies per-chunk COW bound.
			start := 0
			var checkCharge uint64
			for _, ch := range chunks {
				if ch.end <= start || ch.end > len(tc.lens) {
					t.Fatalf("invalid chunk range [%d,%d)", start, ch.end)
				}
				var bytesSum int
				var chunkSep uint64
				for i := start; i < ch.end; i++ {
					bytesSum += tc.lens[i]
					chunkSep += memtable.COWAllocationCharge(uint64(tc.lens[i]))
				}
				if ch.bytes != bytesSum {
					t.Fatalf("chunk [%d,%d) bytes=%d, want %d", start, ch.end, ch.bytes, bytesSum)
				}
				c := memtable.COWAllocationCharge(uint64(ch.bytes))
				if c > chunkSep {
					t.Fatalf("chunk [%d,%d) charge=%d > chunkSep=%d", start, ch.end, c, chunkSep)
				}
				checkCharge += c
				start = ch.end
			}
			if start != len(tc.lens) {
				t.Fatalf("chunks covered %d items, want %d", start, len(tc.lens))
			}
			if checkCharge != totalCharge {
				t.Fatalf("checkCharge=%d != totalCharge=%d", checkCharge, totalCharge)
			}
		})
	}

	// 2. End-to-end memtable-inline prefetch test on 513 rows x 128 B = 65,664 B.
	//    Single slab rounds to 73,728 > separate sum 65,664, so nativeByteSlabVsSeparateCharge
	//    returns useSlab=false and chunked slab packing MUST take over!
	const n = 513
	const docSize = 128
	totalBytes := uint64(n * docSize)
	separateSum := uint64(n) * memtable.COWAllocationCharge(docSize)
	if _, useSlab := nativeByteSlabVsSeparateCharge(totalBytes, separateSum, false); useSlab {
		t.Fatalf("test setup invariant violated: expected useSlab=false for %d x %d B", n, docSize)
	}

	meta := &CollectionMeta{Name: "inline_chunk"}
	_, mgr, budget, closeAll := w8_1409_openManager(t, meta)
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatal(err)
		}
	}()

	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("p-%04d", i))
		docs[i] = w8_1409_makeFixedSizeJSONDoc(i, docSize, "inln")
	}
	txSeed, err := mgr.nativeJSON.Begin("inline_chunk")
	if err != nil {
		t.Fatal(err)
	}
	if err := txSeed.InsertBatch(ids, docs); err != nil {
		_ = txSeed.Close()
		t.Fatal(err)
	}
	if err := txSeed.Commit(); err != nil {
		t.Fatal(err)
	}

	// Verify exact row content, currentExclusive=true, 3-index cap==len, and COW charge bound.
	tx, err := mgr.nativeJSON.beginPooled("inline_chunk")
	if err != nil {
		t.Fatal(err)
	}
	g := tx.binding("inline_chunk")
	chargeBefore := g.stageCharge
	prefetched, direct, _, err := tx.prefetchNativeBatchRowsWithOwnedIDs(g, n, func(i int) []byte { return ids[i] }, true)
	if err != nil {
		_ = tx.releasePooled()
		t.Fatalf("prefetchNativeBatchRowsWithOwnedIDs: %v", err)
	}
	if !prefetched || !direct || len(g.rows.rows) != n {
		_ = tx.releasePooled()
		t.Fatalf("unexpected prefetch state: prefetched=%v direct=%v rows=%d", prefetched, direct, len(g.rows.rows))
	}
	chargeDelta := g.stageCharge - chargeBefore
	// Check every row is exact, exclusive, and tightly capped (cap == len).
	for i := 0; i < n; i++ {
		row := &g.rows.rows[i]
		if !bytes.Equal(row.current, docs[i]) || !bytes.Equal(row.opening, docs[i]) {
			_ = tx.releasePooled()
			t.Fatalf("row[%d] content mismatch", i)
		}
		if !row.currentExclusive {
			_ = tx.releasePooled()
			t.Fatalf("row[%d] currentExclusive=false, want true", i)
		}
		if cap(row.current) != len(row.current) {
			_ = tx.releasePooled()
			t.Fatalf("row[%d] cap=%d != len=%d (missing 3-index slice cap)", i, cap(row.current), len(row.current))
		}
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatal(err)
	}

	// Verify chunked prefetch cuts allocations from O(N) (>513) down to O(chunks)!
	// Warm pools first.
	for w := 0; w < 3; w++ {
		txW, err := mgr.nativeJSON.beginPooled("inline_chunk")
		if err != nil {
			t.Fatal(err)
		}
		gW := txW.binding("inline_chunk")
		if _, _, _, err := txW.prefetchNativeBatchRowsWithOwnedIDs(gW, n, func(i int) []byte { return ids[i] }, true); err != nil {
			_ = txW.releasePooled()
			t.Fatal(err)
		}
		if err := txW.releasePooled(); err != nil {
			t.Fatal(err)
		}
	}
	allocs := testing.AllocsPerRun(10, func() {
		txA, err := mgr.nativeJSON.beginPooled("inline_chunk")
		if err != nil {
			t.Fatalf("beginPooled: %v", err)
		}
		gA := txA.binding("inline_chunk")
		if _, _, _, err := txA.prefetchNativeBatchRowsWithOwnedIDs(gA, n, func(i int) []byte { return ids[i] }, true); err != nil {
			_ = txA.releasePooled()
			t.Fatalf("prefetch: %v", err)
		}
		if err := txA.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	})
	// Prior fallback allocated 513 bytes.Clone objects on every call; chunked slab
	// packs 512 rows into one 64 KiB slab + 1 single clone (total run allocs << 100).
	if allocs >= 100 {
		t.Fatalf("expected O(chunks) allocations (<100) for 513x128B inline prefetch, got %.1f allocs/run", allocs)
	}
	t.Logf("513x128B inline prefetch: stageChargeDelta=%d separateSum=%d allocs/run=%.1f", chargeDelta, separateSum, allocs)

	// 3. Tight COW budget failure during chunked inline prefetch must unwind g.rows.rows cleanly
	//    with zero leaked external bytes/leases after Close.
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
		t.Fatal(err)
	}
	beforeCap := budget.Stats()
	txCap, err := mgr.nativeJSON.Begin("inline_chunk")
	if err != nil {
		t.Fatal(err)
	}
	gCap := txCap.binding("inline_chunk")
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		_ = txCap.Close()
		t.Fatal(err)
	}
	used := budget.Stats().ReservedBytes
	limit := budget.Limits().MaxInFlightBytes
	// Leave enough for IDs + row slice, but strictly less than separateSum for inline copy.
	leave := chargeDelta - (16 << 10)
	if leave > limit-used {
		leave = 0
	}
	if err := blocker.Resize(limit - used - leave); err != nil {
		blocker.Close()
		_ = txCap.Close()
		t.Fatal(err)
	}
	_, _, _, capErr := txCap.prefetchNativeBatchRowsWithOwnedIDs(gCap, n, func(i int) []byte { return ids[i] }, true)
	blocker.Close()
	if !errors.Is(capErr, memtable.ErrCOWCapacity) {
		_ = txCap.Close()
		t.Fatalf("tight inline prefetch err=%v, want ErrCOWCapacity", capErr)
	}
	if len(gCap.rows.rows) != 0 {
		_ = txCap.Close()
		t.Fatalf("expected gCap.rows.rows unwound to 0 on ErrCOWCapacity, got %d", len(gCap.rows.rows))
	}
	if err := txCap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.ExternalBytes != beforeCap.ExternalBytes || st.ExternalLeases != beforeCap.ExternalLeases || st.HistoryBytes != beforeCap.HistoryBytes {
		t.Fatalf("leaked COW stats after tight inline prefetch unwind: before=%+v after=%+v", beforeCap, st)
	}
}

func BenchmarkW8_NativeReplaceBatchInto(b *testing.B) {
	for _, n := range []int{1, 64, 1024} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			meta := &CollectionMeta{Name: "bench_rep"}
			_, mgr, _, closeAll := w8_1409_openManager(b, meta)
			defer func() { _ = closeAll() }()

			ids := make([][]byte, n)
			seedDocs := make([][]byte, n)
			replDocs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("%016x", i))
				seedDocs[i] = w8_1409_makeFixedSizeJSONDoc(i, 128, "seed")
				replDocs[i] = w8_1409_makeFixedSizeJSONDoc(i, 128, "repl")
			}
			txSeed, err := mgr.nativeJSON.Begin("bench_rep")
			if err != nil {
				b.Fatalf("seed Begin: %v", err)
			}
			if err := txSeed.InsertBatch(ids, seedDocs); err != nil {
				_ = txSeed.Close()
				b.Fatalf("seed InsertBatch: %v", err)
			}
			if err := txSeed.Commit(); err != nil {
				b.Fatalf("seed Commit: %v", err)
			}

			items := w8_1409_makeClosureItems(ids, replDocs)

			b.Run("UpdateBatchInto_Closure", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					tx, err := mgr.nativeJSON.beginPooled("bench_rep")
					if err != nil {
						b.Fatalf("beginPooled: %v", err)
					}
					if _, err := tx.UpdateBatchInto("bench_rep", items); err != nil {
						_ = tx.releasePooled()
						b.Fatalf("UpdateBatchInto: %v", err)
					}
					if err := tx.releasePooled(); err != nil {
						b.Fatalf("releasePooled: %v", err)
					}
				}
			})

			b.Run("replaceBatchInto", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					tx, err := mgr.nativeJSON.beginPooled("bench_rep")
					if err != nil {
						b.Fatalf("beginPooled: %v", err)
					}
					if _, err := tx.replaceBatchInto("bench_rep", ids, replDocs); err != nil {
						_ = tx.releasePooled()
						b.Fatalf("replaceBatchInto: %v", err)
					}
					if err := tx.releasePooled(); err != nil {
						b.Fatalf("releasePooled: %v", err)
					}
				}
			})
		})
	}
}

func BenchmarkW8_PrefetchInlineChunkedSlab(b *testing.B) {
	for _, tc := range []struct {
		name    string
		rows    int
		docSize int
	}{
		{name: "513x128B", rows: 513, docSize: 128},
		{name: "1000x128B", rows: 1000, docSize: 128},
	} {
		b.Run(tc.name, func(b *testing.B) {
			meta := &CollectionMeta{Name: "bench_prefetch"}
			_, mgr, _, closeAll := w8_1409_openManager(b, meta)
			defer func() { _ = closeAll() }()

			ids := make([][]byte, tc.rows)
			docs := make([][]byte, tc.rows)
			for i := 0; i < tc.rows; i++ {
				ids[i] = []byte(fmt.Sprintf("%016x", i))
				docs[i] = w8_1409_makeFixedSizeJSONDoc(i, tc.docSize, "pfch")
			}
			txSeed, err := mgr.nativeJSON.Begin("bench_prefetch")
			if err != nil {
				b.Fatalf("seed Begin: %v", err)
			}
			if err := txSeed.InsertBatch(ids, docs); err != nil {
				_ = txSeed.Close()
				b.Fatalf("seed InsertBatch: %v", err)
			}
			if err := txSeed.Commit(); err != nil {
				b.Fatalf("seed Commit: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.nativeJSON.beginPooled("bench_prefetch")
				if err != nil {
					b.Fatalf("beginPooled: %v", err)
				}
				g := tx.binding("bench_prefetch")
				if _, _, _, err := tx.prefetchNativeBatchRowsWithOwnedIDs(g, tc.rows, func(j int) []byte { return ids[j] }, true); err != nil {
					_ = tx.releasePooled()
					b.Fatalf("prefetch: %v", err)
				}
				if err := tx.releasePooled(); err != nil {
					b.Fatalf("releasePooled: %v", err)
				}
			}
		})
	}
}
