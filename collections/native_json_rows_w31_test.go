package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/internal/memtable"
)

func w31EncodeInt64Key(v int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v))
	return buf[:]
}

func w31MakeIDsAndDocs(start, end int64, tag string) ([][]byte, [][]byte) {
	n := int(end - start + 1)
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		id := start + int64(i)
		ids[i] = w31EncodeInt64Key(id)
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":%q}`, id, tag))
	}
	return ids, docs
}

func w31InsertBatch(t *testing.T, mgr *CollectionManager, col string, ids, docs [][]byte) error {
	t.Helper()
	tx, err := mgr.nativeJSON.Begin(col)
	if err != nil {
		return err
	}
	if err := tx.InsertBatchInto(col, ids, docs); err != nil {
		_ = tx.Close()
		return err
	}
	if err := tx.Commit(); err != nil {
		_ = tx.Close()
		return err
	}
	return tx.Close()
}

func w31AssertDocs(t *testing.T, mgr *CollectionManager, col string, start, end int64, wantTag string) {
	t.Helper()
	c, err := mgr.OpenCollection(col)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", col, err)
	}
	for id := start; id <= end; id++ {
		got, err := c.Get(w31EncodeInt64Key(id))
		if err != nil {
			t.Fatalf("Get(%s, %d): %v", col, id, err)
		}
		want := []byte(fmt.Sprintf(`{"id":%d,"tag":%q}`, id, wantTag))
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s, %d) = %s, want %s", col, id, got, want)
		}
	}
}

func TestStageNativeInsert_SeekGERangeGap_OutOfOrderAndConflict(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint bool
	}{
		{name: "MemoryOnly", checkpoint: false},
		{name: "WithBaseRoot", checkpoint: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner, mgr, _, _ := openNativeJSONPoolTestManager(t, "w31_gap")
			c, err := mgr.OpenCollection("w31_gap")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Out-of-order range inserts: [100..110], [200..210], then gap [150..160].
			ids100, docs100 := w31MakeIDsAndDocs(100, 110, "lo")
			if err := w31InsertBatch(t, mgr, "w31_gap", ids100, docs100); err != nil {
				t.Fatalf("insert [100..110]: %v", err)
			}
			ids200, docs200 := w31MakeIDsAndDocs(200, 210, "hi")
			if err := w31InsertBatch(t, mgr, "w31_gap", ids200, docs200); err != nil {
				t.Fatalf("insert [200..210]: %v", err)
			}
			if tc.checkpoint {
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint(1): %v", err)
				}
			}

			ids150, docs150 := w31MakeIDsAndDocs(150, 160, "gap")
			if err := w31InsertBatch(t, mgr, "w31_gap", ids150, docs150); err != nil {
				t.Fatalf("insert [150..160]: %v", err)
			}
			w31AssertDocs(t, mgr, "w31_gap", 100, 110, "lo")
			w31AssertDocs(t, mgr, "w31_gap", 150, 160, "gap")
			w31AssertDocs(t, mgr, "w31_gap", 200, 210, "hi")

			// Overlapping insert [145..155] must fail closed with ErrDocumentExists.
			idsOverlap, docsOverlap := w31MakeIDsAndDocs(145, 155, "overlap")
			if err := w31InsertBatch(t, mgr, "w31_gap", idsOverlap, docsOverlap); !errors.Is(err, ErrDocumentExists) {
				t.Fatalf("insert [145..155] err=%v, want ErrDocumentExists", err)
			}
			// Verify no partial writes escaped from the failed overlap insert.
			for id := int64(145); id <= 149; id++ {
				if got, err := c.Get(w31EncodeInt64Key(id)); err != nil || got != nil {
					t.Fatalf("Get(%d) after conflict = (%q, %v), want (nil, nil)", id, got, err)
				}
			}

			// Tombstone in range: insert 175, delete 175 (tombstone), then insert [172..178].
			// seekGE(172) must hit the tombstone at 175 <= 178, fail closed to
			// touchNativeInsertRowTracked, ignore the tombstone, and succeed.
			id175 := w31EncodeInt64Key(175)
			if _, err := c.Insert(id175, []byte(`{"id":175,"tag":"pre_del"}`)); err != nil {
				t.Fatalf("Insert(175): %v", err)
			}
			if tc.checkpoint {
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint(2): %v", err)
				}
			}
			if err := c.Delete(id175); err != nil {
				t.Fatalf("Delete(175): %v", err)
			}
			ids172, docs172 := w31MakeIDsAndDocs(172, 178, "reinsert")
			if err := w31InsertBatch(t, mgr, "w31_gap", ids172, docs172); err != nil {
				t.Fatalf("insert [172..178] over tombstone at 175: %v", err)
			}
			w31AssertDocs(t, mgr, "w31_gap", 172, 178, "reinsert")

			// Verify unsorted input batch also works cleanly with seekGE range-gap fast path.
			ids300, docs300 := w31MakeIDsAndDocs(300, 305, "unsorted")
			revIDs := make([][]byte, len(ids300))
			revDocs := make([][]byte, len(docs300))
			for i := range ids300 {
				revIDs[i] = ids300[len(ids300)-1-i]
				revDocs[i] = docs300[len(docs300)-1-i]
			}
			if err := w31InsertBatch(t, mgr, "w31_gap", revIDs, revDocs); err != nil {
				t.Fatalf("insert unsorted [305..300]: %v", err)
			}
			w31AssertDocs(t, mgr, "w31_gap", 300, 305, "unsorted")
		})
	}

	t.Run("TightCOWBudget_NeverStarves", func(t *testing.T) {
		owner, mgr, budget, _ := openNativeJSONPoolTestManager(t, "w31_cow")
		ids100, docs100 := w31MakeIDsAndDocs(100, 110, "lo")
		ids200, docs200 := w31MakeIDsAndDocs(200, 210, "hi")
		if err := w31InsertBatch(t, mgr, "w31_cow", ids100, docs100); err != nil {
			t.Fatalf("seed lo: %v", err)
		}
		if err := w31InsertBatch(t, mgr, "w31_cow", ids200, docs200); err != nil {
			t.Fatalf("seed hi: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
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
		scratchCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainReadScratch{})))

		// Measure the exact steady-state reservation of a 3-row gap insert so our
		// tight-budget assertions provably detect scratch starvation/leakage.
		w6c3DrainCOWBudget(t, mgr, budget)
		probeBefore := budget.Stats()
		txMeasure, err := mgr.nativeJSON.Begin("w31_cow")
		if err != nil {
			t.Fatalf("Begin(measure): %v", err)
		}
		idsMeasure, docsMeasure := w31MakeIDsAndDocs(140, 142, "measure")
		if err := txMeasure.InsertBatchInto("w31_cow", idsMeasure, docsMeasure); err != nil {
			_ = txMeasure.Close()
			t.Fatalf("InsertBatchInto(measure): %v", err)
		}
		afterMeasure := budget.Stats()
		measureReserved := afterMeasure.ReservedBytes - probeBefore.ReservedBytes
		_ = txMeasure.Close()

		// 1. Headroom strictly below scratchCharge: physicalScratch() fails closed
		//    and the small gap insert still succeeds via NativeEntryAtRoot fallback.
		w6c3DrainCOWBudget(t, mgr, budget)
		tx1, err := mgr.nativeJSON.Begin("w31_cow")
		if err != nil {
			t.Fatalf("Begin(1): %v", err)
		}
		blocker1, err := budget.AcquireExternal(0)
		if err != nil {
			_ = tx1.Close()
			t.Fatalf("AcquireExternal(1): %v", err)
		}
		wantRem1 := scratchCharge - 1
		if measureReserved > wantRem1 {
			wantRem1 = measureReserved
		}
		if rem := inFlightHeadroom(); rem > wantRem1 {
			if err := blocker1.Resize(rem - wantRem1); err != nil {
				blocker1.Close()
				_ = tx1.Close()
				t.Fatalf("Resize(1): %v", err)
			}
		}
		idsGap1, docsGap1 := w31MakeIDsAndDocs(150, 152, "tight1")
		insertErr1 := tx1.InsertBatchInto("w31_cow", idsGap1, docsGap1)
		blocker1.Close()
		if insertErr1 != nil {
			_ = tx1.Close()
			t.Fatalf("InsertBatchInto with headroom=%d (scratchCharge=%d, measureReserved=%d) failed: %v", wantRem1, scratchCharge, measureReserved, insertErr1)
		}
		if g := tx1.binding("w31_cow"); g != nil && (g.probe.scratch != nil || g.probe.scratchLease != nil) {
			_ = tx1.Close()
			t.Fatalf("tight insert 1 left physicalScratch pinned on g.probe")
		}
		if err := tx1.Commit(); err != nil {
			_ = tx1.Close()
			t.Fatalf("Commit(1): %v", err)
		}
		if err := tx1.Close(); err != nil {
			t.Fatalf("Close(1): %v", err)
		}
		w31AssertDocs(t, mgr, "w31_cow", 150, 152, "tight1")

		// 2. Headroom = measureReserved + 4096 B (< measureReserved + scratchCharge):
		//    if seekGE kept scratch pinned on g.probe, admitMemberPayload/admitStage
		//    would starve with ErrCOWCapacity. Immediate detach+Close guarantees success.
		w6c3DrainCOWBudget(t, mgr, budget)
		tx2, err := mgr.nativeJSON.Begin("w31_cow")
		if err != nil {
			t.Fatalf("Begin(2): %v", err)
		}
		blocker2, err := budget.AcquireExternal(0)
		if err != nil {
			_ = tx2.Close()
			t.Fatalf("AcquireExternal(2): %v", err)
		}
		wantRem2 := measureReserved + 4096
		if rem := inFlightHeadroom(); rem > wantRem2 {
			if err := blocker2.Resize(rem - wantRem2); err != nil {
				blocker2.Close()
				_ = tx2.Close()
				t.Fatalf("Resize(2): %v", err)
			}
		}
		idsGap2, docsGap2 := w31MakeIDsAndDocs(160, 162, "tight2")
		insertErr2 := tx2.InsertBatchInto("w31_cow", idsGap2, docsGap2)
		blocker2.Close()
		if insertErr2 != nil {
			_ = tx2.Close()
			t.Fatalf("InsertBatchInto with headroom=%d (scratchCharge=%d, measureReserved=%d) failed: %v", wantRem2, scratchCharge, measureReserved, insertErr2)
		}
		if g := tx2.binding("w31_cow"); g != nil && (g.probe.scratch != nil || g.probe.scratchLease != nil) {
			_ = tx2.Close()
			t.Fatalf("tight insert 2 left physicalScratch pinned on g.probe")
		}
		if err := tx2.Commit(); err != nil {
			_ = tx2.Close()
			t.Fatalf("Commit(2): %v", err)
		}
		if err := tx2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
		w31AssertDocs(t, mgr, "w31_cow", 160, 162, "tight2")

		// 3. Headroom genuinely too small (256 B): fails cleanly with ErrCOWCapacity and zero leak.
		w6c3DrainCOWBudget(t, mgr, budget)
		before := budget.Stats()
		tx3, err := mgr.nativeJSON.Begin("w31_cow")
		if err != nil {
			t.Fatalf("Begin(3): %v", err)
		}
		blocker3, err := budget.AcquireExternal(0)
		if err != nil {
			_ = tx3.Close()
			t.Fatalf("AcquireExternal(3): %v", err)
		}
		if rem := inFlightHeadroom(); rem > 256 {
			if err := blocker3.Resize(rem - 256); err != nil {
				blocker3.Close()
				_ = tx3.Close()
				t.Fatalf("Resize(3): %v", err)
			}
		}
		idsGap3, docsGap3 := w31MakeIDsAndDocs(170, 178, "tight3")
		insertErr3 := tx3.InsertBatchInto("w31_cow", idsGap3, docsGap3)
		blocker3.Close()
		if !errors.Is(insertErr3, memtable.ErrCOWCapacity) {
			_ = tx3.Close()
			t.Fatalf("InsertBatchInto with 256B headroom err=%v, want ErrCOWCapacity", insertErr3)
		}
		if err := tx3.Close(); err != nil {
			t.Fatalf("Close(3): %v", err)
		}
		w6c3DrainCOWBudget(t, mgr, budget)
		if after := budget.Stats(); after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
			t.Fatalf("COW lease leak after tight insert 3: before=%+v after=%+v", before, after)
		}
	})
}

func TestReplaceExistingPrimaryBatchNoResult_FastPathAndFallbacks(t *testing.T) {
	t.Run("nativeIDsStrictlyAscending", func(t *testing.T) {
		cases := []struct {
			name string
			ids  [][]byte
			want bool
		}{
			{name: "empty", ids: nil, want: true},
			{name: "single", ids: [][]byte{[]byte("a")}, want: true},
			{name: "ascending", ids: [][]byte{[]byte("a"), []byte("b"), []byte("c")}, want: true},
			{name: "duplicate", ids: [][]byte{[]byte("a"), []byte("b"), []byte("b")}, want: false},
			{name: "descending", ids: [][]byte{[]byte("b"), []byte("a")}, want: false},
			{name: "non_monotonic", ids: [][]byte{[]byte("a"), []byte("c"), []byte("b")}, want: false},
		}
		for _, tc := range cases {
			if got := nativeIDsStrictlyAscending(tc.ids); got != tc.want {
				t.Errorf("%s: nativeIDsStrictlyAscending = %v, want %v", tc.name, got, tc.want)
			}
		}
	})

	t.Run("PrimaryOnlyJSON_MVCCCommitAndReopen", func(t *testing.T) {
		dir := t.TempDir()
		openMgr := func() (*treedb.DB, *CollectionManager) {
			opts := nativeTypedGroupOptions(dir)
			opts.Durability = treedb.DurabilityDurable
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			return owner, NewCollectionManager(backend)
		}

		owner, mgr := openMgr()
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "items",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		const n = 64
		ids, docsV1 := w31MakeIDsAndDocs(1, n, "v1")
		_, docsV2 := w31MakeIDsAndDocs(1, n, "v2")

		// Seed via MVCC txn.
		seedTx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction(seed): %v", err)
		}
		if err := seedTx.InsertBatch("items", ids, docsV1); err != nil {
			_ = seedTx.Abort()
			t.Fatalf("seed InsertBatch: %v", err)
		}
		if err := seedTx.Commit(context.Background()); err != nil {
			t.Fatalf("seed Commit: %v", err)
		}

		// Replace all 64 existing rows via MVCC txn (exercises commitNativeLocked Step 4
		// -> replaceExistingPrimaryBatchNoResult -> skipPrefetchExisting).
		repTx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction(replace): %v", err)
		}
		if matched, err := repTx.ReplaceBatch("items", ids, docsV2); err != nil || matched != n {
			_ = repTx.Abort()
			t.Fatalf("replace ReplaceBatch = (%d, %v), want (%d, nil)", matched, err, n)
		}
		if err := repTx.Commit(context.Background()); err != nil {
			t.Fatalf("replace Commit: %v", err)
		}
		w31AssertDocs(t, mgr, "items", 1, n, "v2")

		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close: %v", err)
		}

		// Reopen and verify all replaced rows survived.
		owner2, mgr2 := openMgr()
		defer func() {
			if err := mgr2.Close(); err != nil {
				t.Error(err)
			}
			if err := owner2.Close(); err != nil {
				t.Error(err)
			}
		}()
		w31AssertDocs(t, mgr2, "items", 1, n, "v2")
	})

	t.Run("UnsortedDuplicateAndPriorRows_FailClosed", func(t *testing.T) {
		_, mgr, _, _ := openNativeJSONPoolTestManager(t, "w31_rep")
		ids, docsV1 := w31MakeIDsAndDocs(1, 5, "v1")
		if err := w31InsertBatch(t, mgr, "w31_rep", ids, docsV1); err != nil {
			t.Fatalf("seed: %v", err)
		}

		// 1. Direct sorted fast path: verify g.rows.rows is pre-sized and uses nonNilEmptyOpeningSentinel.
		tx1, err := mgr.nativeJSON.Begin("w31_rep")
		if err != nil {
			t.Fatalf("Begin(1): %v", err)
		}
		_, docsSorted := w31MakeIDsAndDocs(1, 5, "sorted")
		if err := tx1.replaceExistingPrimaryBatchNoResult("w31_rep", ids, docsSorted); err != nil {
			_ = tx1.Close()
			t.Fatalf("replaceExistingPrimaryBatchNoResult(sorted): %v", err)
		}
		g1 := tx1.binding("w31_rep")
		if len(g1.rows.rows) != len(ids) {
			_ = tx1.Close()
			t.Fatalf("g1.rows.rows len=%d, want %d", len(g1.rows.rows), len(ids))
		}
		for i := range ids {
			if !bytes.Equal(g1.rows.rows[i].id, ids[i]) {
				_ = tx1.Close()
				t.Fatalf("g1.rows.rows[%d].id = %x, want %x", i, g1.rows.rows[i].id, ids[i])
			}
			if g1.rows.rows[i].opening == nil || len(g1.rows.rows[i].opening) != 0 {
				_ = tx1.Close()
				t.Fatalf("g1.rows.rows[%d].opening len=%d nil=%v, want non-nil empty sentinel", i, len(g1.rows.rows[i].opening), g1.rows.rows[i].opening == nil)
			}
		}
		if err := tx1.Commit(); err != nil {
			_ = tx1.Close()
			t.Fatalf("Commit(1): %v", err)
		}
		_ = tx1.Close()
		w31AssertDocs(t, mgr, "w31_rep", 1, 5, "sorted")

		// 2. Unsorted IDs fail closed to normal prefetch path.
		tx2, err := mgr.nativeJSON.Begin("w31_rep")
		if err != nil {
			t.Fatalf("Begin(2): %v", err)
		}
		unsortedIDs := [][]byte{ids[2], ids[0], ids[4], ids[1], ids[3]}
		unsortedDocs := [][]byte{
			[]byte(`{"id":3,"tag":"unsorted"}`),
			[]byte(`{"id":1,"tag":"unsorted"}`),
			[]byte(`{"id":5,"tag":"unsorted"}`),
			[]byte(`{"id":2,"tag":"unsorted"}`),
			[]byte(`{"id":4,"tag":"unsorted"}`),
		}
		if err := tx2.replaceExistingPrimaryBatchNoResult("w31_rep", unsortedIDs, unsortedDocs); err != nil {
			_ = tx2.Close()
			t.Fatalf("replaceExistingPrimaryBatchNoResult(unsorted): %v", err)
		}
		g2 := tx2.binding("w31_rep")
		for i := 1; i < len(g2.rows.rows); i++ {
			if bytes.Compare(g2.rows.rows[i-1].id, g2.rows.rows[i].id) >= 0 {
				_ = tx2.Close()
				t.Fatalf("g2.rows.rows not strictly sorted at %d", i)
			}
		}
		if len(g2.rows.rows[0].opening) == 0 {
			_ = tx2.Close()
			t.Fatalf("unsorted fallback should have prefetched real opening bytes")
		}
		if err := tx2.Commit(); err != nil {
			_ = tx2.Close()
			t.Fatalf("Commit(2): %v", err)
		}
		_ = tx2.Close()
		w31AssertDocs(t, mgr, "w31_rep", 1, 5, "unsorted")

		// 3. Duplicate IDs fail closed cleanly without panicking or misordering g.rows.rows.
		tx3, err := mgr.nativeJSON.Begin("w31_rep")
		if err != nil {
			t.Fatalf("Begin(3): %v", err)
		}
		dupIDs := [][]byte{ids[0], ids[0], ids[1]}
		dupDocs := [][]byte{
			[]byte(`{"id":1,"tag":"dup_first"}`),
			[]byte(`{"id":1,"tag":"dup_last"}`),
			[]byte(`{"id":2,"tag":"dup_two"}`),
		}
		dupErr := tx3.replaceExistingPrimaryBatchNoResult("w31_rep", dupIDs, dupDocs)
		_ = tx3.Close()
		if dupErr == nil || !strings.Contains(dupErr.Error(), "duplicate document id") {
			t.Fatalf("replaceExistingPrimaryBatchNoResult(dup) err=%v, want duplicate document id error", dupErr)
		}

		// 4. Non-empty g.rows.rows (prior insert in same txn) fails closed cleanly.
		tx4, err := mgr.nativeJSON.Begin("w31_rep")
		if err != nil {
			t.Fatalf("Begin(4): %v", err)
		}
		if err := tx4.InsertBatchInto("w31_rep", [][]byte{w31EncodeInt64Key(10)}, [][]byte{[]byte(`{"id":10,"tag":"new"}`)}); err != nil {
			_ = tx4.Close()
			t.Fatalf("InsertBatchInto(4): %v", err)
		}
		_, docsAfter := w31MakeIDsAndDocs(1, 3, "after_insert")
		if err := tx4.replaceExistingPrimaryBatchNoResult("w31_rep", ids[:3], docsAfter); err != nil {
			_ = tx4.Close()
			t.Fatalf("replaceExistingPrimaryBatchNoResult(prior rows): %v", err)
		}
		if err := tx4.Commit(); err != nil {
			_ = tx4.Close()
			t.Fatalf("Commit(4): %v", err)
		}
		_ = tx4.Close()
		w31AssertDocs(t, mgr, "w31_rep", 1, 3, "after_insert")
		w31AssertDocs(t, mgr, "w31_rep", 10, 10, "new")
	})

	t.Run("SecondaryIndex_Sidecars_BSON_ChangeStream_Fallbacks", func(t *testing.T) {
		_, mgr, _, _ := openNativeJSONPoolTestManager(t, "w31_base")

		// 1. Secondary index collection: old index entries must be removed and new ones indexed.
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "w31_idx",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{{Name: "idx_tag", Field: "tag"}},
		}); err != nil {
			t.Fatalf("CreateCollection(w31_idx): %v", err)
		}
		idxIDs, idxV1 := w31MakeIDsAndDocs(1, 4, "old_tag")
		_, idxV2 := w31MakeIDsAndDocs(1, 4, "new_tag")
		if err := w31InsertBatch(t, mgr, "w31_idx", idxIDs, idxV1); err != nil {
			t.Fatalf("seed w31_idx: %v", err)
		}
		txIdx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction(idx): %v", err)
		}
		if matched, err := txIdx.ReplaceBatch("w31_idx", idxIDs, idxV2); err != nil || matched != len(idxIDs) {
			_ = txIdx.Abort()
			t.Fatalf("ReplaceBatch(idx) = (%d, %v), want (%d, nil)", matched, err, len(idxIDs))
		}
		if err := txIdx.Commit(context.Background()); err != nil {
			t.Fatalf("Commit(idx): %v", err)
		}
		idxCol, err := mgr.OpenCollection("w31_idx")
		if err != nil {
			t.Fatalf("OpenCollection(w31_idx): %v", err)
		}
		oldMatches, err := idxCol.FindByIndex("idx_tag", "old_tag")
		if err != nil || len(oldMatches) != 0 {
			t.Fatalf("FindByIndex(old_tag) = (%d, %v), want (0, nil)", len(oldMatches), err)
		}
		newMatches, err := idxCol.FindByIndex("idx_tag", "new_tag")
		if err != nil || len(newMatches) != 4 {
			t.Fatalf("FindByIndex(new_tag) = (%d, %v), want (4, nil)", len(newMatches), err)
		}

		// 2. ColumnSidecars != nil collection.
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "w31_sidecar",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutRow,
				ColumnSidecars: &ProjectedColumnSidecarsConfig{
					Columns: []ColumnStoreColumn{
						{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection(w31_sidecar): %v", err)
		}
		scIDs, scV1 := w31MakeIDsAndDocs(1, 4, "sc_v1")
		_, scV2 := w31MakeIDsAndDocs(1, 4, "sc_v2")
		if err := w31InsertBatch(t, mgr, "w31_sidecar", scIDs, scV1); err != nil {
			t.Fatalf("seed w31_sidecar: %v", err)
		}
		txSC, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction(sidecar): %v", err)
		}
		if matched, err := txSC.ReplaceBatch("w31_sidecar", scIDs, scV2); err != nil || matched != len(scIDs) {
			_ = txSC.Abort()
			t.Fatalf("ReplaceBatch(sidecar) = (%d, %v), want (%d, nil)", matched, err, len(scIDs))
		}
		if err := txSC.Commit(context.Background()); err != nil {
			t.Fatalf("Commit(sidecar): %v", err)
		}
		w31AssertDocs(t, mgr, "w31_sidecar", 1, 4, "sc_v2")

		// 3. DocumentFormatBSON collection.
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "w31_bson",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection(w31_bson): %v", err)
		}
		bsonIDs := make([][]byte, 4)
		bsonV1 := make([][]byte, 4)
		bsonV2 := make([][]byte, 4)
		for i := 0; i < 4; i++ {
			id := int64(i + 1)
			bsonIDs[i] = w31EncodeInt64Key(id)
			var err error
			bsonV1[i], err = bson.Marshal(bson.D{{Key: "id", Value: id}, {Key: "tag", Value: "bson_v1"}})
			if err != nil {
				t.Fatalf("bson.Marshal v1: %v", err)
			}
			bsonV2[i], err = bson.Marshal(bson.D{{Key: "id", Value: id}, {Key: "tag", Value: "bson_v2"}})
			if err != nil {
				t.Fatalf("bson.Marshal v2: %v", err)
			}
		}
		if err := w31InsertBatch(t, mgr, "w31_bson", bsonIDs, bsonV1); err != nil {
			t.Fatalf("seed w31_bson: %v", err)
		}
		txBSON, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction(bson): %v", err)
		}
		if matched, err := txBSON.ReplaceBatch("w31_bson", bsonIDs, bsonV2); err != nil || matched != len(bsonIDs) {
			_ = txBSON.Abort()
			t.Fatalf("ReplaceBatch(bson) = (%d, %v), want (%d, nil)", matched, err, len(bsonIDs))
		}
		if err := txBSON.Commit(context.Background()); err != nil {
			t.Fatalf("Commit(bson): %v", err)
		}
		bsonCol, err := mgr.OpenCollection("w31_bson")
		if err != nil {
			t.Fatalf("OpenCollection(w31_bson): %v", err)
		}
		for i := range bsonIDs {
			got, err := bsonCol.Get(bsonIDs[i])
			if err != nil || !bytes.Equal(got, bsonV2[i]) {
				t.Fatalf("Get(w31_bson, %d) mismatch err=%v", i+1, err)
			}
		}

		// 4. Change stream enabled: commitNativeLocked must preserve real PriorDocument pre-images.
		if err := mgr.EnableChangeStreamHistory(64); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}
		csIDs, csV1 := w31MakeIDsAndDocs(1, 3, "cs_v1")
		_, csV2 := w31MakeIDsAndDocs(1, 3, "cs_v2")
		if err := w31InsertBatch(t, mgr, "w31_base", csIDs, csV1); err != nil {
			t.Fatalf("seed w31_base: %v", err)
		}
		watcher, err := mgr.Watch(context.Background(), WatchOptions{Collection: "w31_base"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = watcher.Close() }()

		txCS, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction(cs): %v", err)
		}
		if matched, err := txCS.ReplaceBatch("w31_base", csIDs, csV2); err != nil || matched != len(csIDs) {
			_ = txCS.Abort()
			t.Fatalf("ReplaceBatch(cs) = (%d, %v), want (%d, nil)", matched, err, len(csIDs))
		}
		if err := txCS.Commit(context.Background()); err != nil {
			t.Fatalf("Commit(cs): %v", err)
		}
		w31AssertDocs(t, mgr, "w31_base", 1, 3, "cs_v2")
		for i := range csIDs {
			ev := nextChangeEventWithTimeout(t, watcher, 2*time.Second)
			if ev.OperationType != ChangeOpReplace {
				t.Fatalf("event %d OperationType=%s, want %s", i, ev.OperationType, ChangeOpReplace)
			}
			var gotDoc map[string]any
			if err := json.Unmarshal(ev.FullDocument, &gotDoc); err != nil {
				t.Fatalf("event %d (op=%s) Unmarshal FullDocument (%q): %v", i, ev.OperationType, ev.FullDocument, err)
			}
			if gotDoc["tag"] != "cs_v2" {
				t.Fatalf("event %d doc=%v, want tag=cs_v2", i, gotDoc)
			}
		}
	})
}
