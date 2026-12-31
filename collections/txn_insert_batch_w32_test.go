package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func w32_3_openReopenableNative(t *testing.T, name string) (open func() (*CollectionManager, *Collection), closeCurrent func() error) {
	t.Helper()
	dir := t.TempDir()
	var (
		owner *treedb.DB
		mgr   *CollectionManager
	)
	closeCurrent = func() error {
		var err error
		if mgr != nil {
			err = joinErrors(err, mgr.Close())
			mgr = nil
		}
		if owner != nil {
			err = joinErrors(err, owner.Close())
			owner = nil
		}
		return err
	}
	t.Cleanup(func() {
		if err := closeCurrent(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Errorf("close db/mgr: %v", err)
		}
	})
	open = func() (*CollectionManager, *Collection) {
		var err error
		owner, err = treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
		if err != nil {
			t.Fatalf("open semantic db: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr = NewCollectionManager(backend)
		col, err := mgr.OpenCollection(name)
		if errors.Is(err, ErrCollectionNotFound) {
			if _, cErr := mgr.CreateCollection(&CollectionMeta{
				Name: name,
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
				},
			}); cErr != nil {
				t.Fatalf("CreateCollection(%s): %v", name, cErr)
			}
			col, err = mgr.OpenCollection(name)
		}
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		return mgr, col
	}
	return open, closeCurrent
}

func TestNativeJSONRead_RangeAbsent_BoundaryAndTombstoneParity(t *testing.T) {
	// Nil receiver always fails closed.
	var nilRead *NativeJSONRead
	if nilRead.rangeAbsent([]byte("a"), []byte("z")) {
		t.Fatal("nil NativeJSONRead must return false")
	}

	open, closeCurrent := w32_3_openReopenableNative(t, "w32_range_absent")
	_, col := open()

	// Empty newly created collection has no primary domain yet (r.domain.domain == nil),
	// so rangeAbsent must fail closed (return false).
	rEmpty, err := col.nativeJSON.Capture("w32_range_absent")
	if err != nil {
		t.Fatalf("capture empty: %v", err)
	}
	if rEmpty.domain.hasBase || rEmpty.domain.domain != nil {
		_ = rEmpty.Close()
		t.Fatal("expected memory-only capture with nil primary domain before first write")
	}
	if rEmpty.rangeAbsent([]byte("doc-0010"), []byte("doc-0020")) {
		_ = rEmpty.Close()
		t.Fatal("expected rangeAbsent=false (fail-closed) when domain is nil")
	}
	if rEmpty.rangeAbsent(nil, []byte("doc-0020")) {
		_ = rEmpty.Close()
		t.Fatal("expected rangeAbsent=false for empty minID")
	}
	if rEmpty.rangeAbsent([]byte("doc-0030"), []byte("doc-0010")) {
		_ = rEmpty.Close()
		t.Fatal("expected rangeAbsent=false for minID > maxID")
	}
	_ = rEmpty.Close()

	// Closed read fails closed.
	if rEmpty.rangeAbsent([]byte("doc-0010"), []byte("doc-0020")) {
		t.Fatal("closed NativeJSONRead must return false")
	}

	checkBounds := func(t *testing.T, label string, r *NativeJSONRead, tombstonePresent bool) {
		t.Helper()
		cases := []struct {
			name string
			min  string
			max  string
			want bool
		}{
			{"empty_min", "", "doc-0020", false},
			{"reversed", "doc-0030", "doc-0010", false},
			{"before_all", "doc-0001", "doc-0009", true},
			{"gap_middle_1", "doc-0011", "doc-0019", true},
			{"gap_middle_2", "doc-0021", "doc-0029", true},
			{"tail_gap", "doc-0031", "doc-0099", true},
			{"hit_min_boundary", "doc-0005", "doc-0010", false},
			{"hit_max_boundary", "doc-0030", "doc-0040", false},
			{"hit_exact_single", "doc-0010", "doc-0010", false},
			{"hit_middle_or_tombstone", "doc-0015", "doc-0025", false},
			{"hit_exact_tombstone", "doc-0020", "doc-0020", !tombstonePresent},
			{"span_all", "doc-0005", "doc-0035", false},
		}
		for _, tc := range cases {
			got := r.rangeAbsent([]byte(tc.min), []byte(tc.max))
			if got != tc.want {
				t.Errorf("%s/%s [%s..%s]: got %v, want %v", label, tc.name, tc.min, tc.max, got, tc.want)
			}
		}
	}

	// Memory-only (!hasBase) with live keys.
	seedIDs := [][]byte{[]byte("doc-0010"), []byte("doc-0020"), []byte("doc-0030")}
	seedDocs := [][]byte{
		w10_3_makeBalanceDoc(1, "a"),
		w10_3_makeBalanceDoc(2, "b"),
		w10_3_makeBalanceDoc(3, "c"),
	}
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("InsertBatch seed: %v", err)
	}
	rMem, err := col.nativeJSON.Capture("w32_range_absent")
	if err != nil {
		t.Fatalf("capture mem: %v", err)
	}
	if rMem.domain.hasBase {
		_ = rMem.Close()
		t.Fatal("expected !hasBase before checkpoint/reopen")
	}
	checkBounds(t, "mem_live", rMem, true)
	if err := rMem.Close(); err != nil {
		t.Fatalf("close rMem: %v", err)
	}

	// Memory-only (!hasBase) with tombstone at doc-0020: must stay fail-closed.
	if err := col.Delete([]byte("doc-0020")); err != nil {
		t.Fatalf("Delete doc-0020: %v", err)
	}
	rMemTomb, err := col.nativeJSON.Capture("w32_range_absent")
	if err != nil {
		t.Fatalf("capture mem tombstone: %v", err)
	}
	if rMemTomb.domain.hasBase {
		_ = rMemTomb.Close()
		t.Fatal("expected !hasBase for mem tombstone")
	}
	checkBounds(t, "mem_tombstone", rMemTomb, true)
	if err := rMemTomb.Close(); err != nil {
		t.Fatalf("close rMemTomb: %v", err)
	}

	// Re-insert doc-0020, persist via close/reopen to get hasBase == true.
	if _, err := col.Insert([]byte("doc-0020"), w10_3_makeBalanceDoc(20, "re")); err != nil {
		t.Fatalf("re-insert doc-0020: %v", err)
	}
	// Add extra rows so physical root has realistic content.
	var extraIDs, extraDocs [][]byte
	for i := 40; i <= 120; i++ {
		extraIDs = append(extraIDs, []byte(fmt.Sprintf("doc-%04d", i)))
		extraDocs = append(extraDocs, w10_3_makeBalanceDoc(int64(i), "extra"))
	}
	if _, err := col.InsertBatch(extraIDs, extraDocs); err != nil {
		t.Fatalf("InsertBatch extra: %v", err)
	}
	if err := closeCurrent(); err != nil {
		t.Fatalf("closeCurrent for reopen: %v", err)
	}
	_, col = open()

	rBase, err := col.nativeJSON.Capture("w32_range_absent")
	if err != nil {
		t.Fatalf("capture persisted: %v", err)
	}
	defer func() {
		if err := rBase.Close(); err != nil {
			t.Errorf("close rBase: %v", err)
		}
	}()
	if !rBase.domain.hasBase || rBase.domain.domain.baseRoot == 0 {
		t.Fatal("expected persisted capture (hasBase && baseRoot != 0)")
	}
	// Verify zero scratch-lease leak across rangeAbsent when r.scratch == nil.
	rBase.mu.Lock()
	if rBase.scratch != nil || rBase.scratchLease != nil {
		rBase.mu.Unlock()
		t.Fatal("expected nil scratch before rangeAbsent")
	}
	rBase.mu.Unlock()

	if !rBase.rangeAbsent([]byte("doc-0011"), []byte("doc-0019")) {
		t.Fatal("persisted middle gap expected true")
	}
	if !rBase.rangeAbsent([]byte("doc-0121"), []byte("doc-0200")) {
		t.Fatal("persisted tail gap expected true")
	}
	if rBase.rangeAbsent([]byte("doc-0005"), []byte("doc-0010")) {
		t.Fatal("persisted min boundary hit expected false")
	}
	if rBase.rangeAbsent([]byte("doc-0015"), []byte("doc-0025")) {
		t.Fatal("persisted middle hit expected false")
	}
	if rBase.rangeAbsent([]byte("doc-0120"), []byte("doc-0150")) {
		t.Fatal("persisted max boundary hit expected false")
	}
	if rBase.rangeAbsent([]byte("doc-0020"), []byte("doc-0020")) {
		t.Fatal("persisted exact single hit expected false")
	}

	rBase.mu.Lock()
	leaked := rBase.scratch != nil || rBase.scratchLease != nil
	rBase.mu.Unlock()
	if leaked {
		t.Fatal("rangeAbsent leaked scratch or scratchLease")
	}

	// Delete a persisted key (pending tombstone over hasBase) and verify fail-closed.
	if err := col.Delete([]byte("doc-0020")); err != nil {
		t.Fatalf("delete persisted doc-0020: %v", err)
	}
	rBaseTomb, err := col.nativeJSON.Capture("w32_range_absent")
	if err != nil {
		t.Fatalf("capture persisted tombstone: %v", err)
	}
	defer func() {
		if err := rBaseTomb.Close(); err != nil {
			t.Errorf("close rBaseTomb: %v", err)
		}
	}()
	if !rBaseTomb.domain.hasBase {
		t.Fatal("expected hasBase on rBaseTomb")
	}
	if rBaseTomb.rangeAbsent([]byte("doc-0015"), []byte("doc-0025")) {
		t.Fatal("pending tombstone over persisted base must return false")
	}
	if rBaseTomb.rangeAbsent([]byte("doc-0020"), []byte("doc-0020")) {
		t.Fatal("exact pending tombstone over persisted base must return false")
	}
	if !rBaseTomb.rangeAbsent([]byte("doc-0011"), []byte("doc-0019")) {
		t.Fatal("gap adjacent to pending tombstone must return true")
	}

	// Calling rangeAbsent when caller already holds scratch must preserve it.
	rBaseTomb.mu.Lock()
	existingScratch, sErr := rBaseTomb.physicalScratch()
	rBaseTomb.mu.Unlock()
	if sErr != nil || existingScratch == nil {
		t.Fatalf("physicalScratch: scratch=%v err=%v", existingScratch, sErr)
	}
	if !rBaseTomb.rangeAbsent([]byte("doc-0121"), []byte("doc-0200")) {
		t.Fatal("persisted tail gap with existing scratch expected true")
	}
	rBaseTomb.mu.Lock()
	preserved := rBaseTomb.scratch == existingScratch
	rBaseTomb.mu.Unlock()
	if !preserved {
		t.Fatal("rangeAbsent detached caller-owned scratch")
	}
}

func TestTransactionInsertBatch_RangeAbsentFastPath_AndFallbackParity(t *testing.T) {
	open, closeCurrent := w32_3_openReopenableNative(t, "w32_ins_batch")
	mgr, col := open()

	seedIDs := [][]byte{[]byte("k-0010"), []byte("k-0030"), []byte("k-0050")}
	seedDocs := [][]byte{
		w10_3_makeBalanceDoc(10, "s"),
		w10_3_makeBalanceDoc(30, "s"),
		w10_3_makeBalanceDoc(50, "s"),
	}
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := closeCurrent(); err != nil {
		t.Fatalf("closeCurrent: %v", err)
	}
	mgr, col = open()

	// Helper to confirm docs exist after commit.
	assertDoc := func(t *testing.T, id string, wantBal int64) {
		t.Helper()
		doc, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%s): %v", id, err)
		}
		if got := w10_3_decodeBalance(t, doc); got != wantBal {
			t.Fatalf("Get(%s) balance=%d, want %d", id, got, wantBal)
		}
	}

	// 1. Tail gap (rangeAbsent fast path).
	t.Run("tail_gap", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		ids := [][]byte{[]byte("k-0060"), []byte("k-0070"), []byte("k-0080")}
		docs := [][]byte{
			w10_3_makeBalanceDoc(60, "tail"),
			w10_3_makeBalanceDoc(70, "tail"),
			w10_3_makeBalanceDoc(80, "tail"),
		}
		if err := tx.InsertBatch("w32_ins_batch", ids, docs); err != nil {
			_ = tx.Abort()
			t.Fatalf("InsertBatch tail gap: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("commit: %v", err)
		}
		assertDoc(t, "k-0060", 60)
		assertDoc(t, "k-0070", 70)
		assertDoc(t, "k-0080", 80)
	})

	// 2. Middle gap (rangeAbsent fast path).
	t.Run("middle_gap", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		ids := [][]byte{[]byte("k-0015"), []byte("k-0020"), []byte("k-0025")}
		docs := [][]byte{
			w10_3_makeBalanceDoc(15, "mid"),
			w10_3_makeBalanceDoc(20, "mid"),
			w10_3_makeBalanceDoc(25, "mid"),
		}
		if err := tx.InsertBatch("w32_ins_batch", ids, docs); err != nil {
			_ = tx.Abort()
			t.Fatalf("InsertBatch middle gap: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("commit: %v", err)
		}
		assertDoc(t, "k-0015", 15)
		assertDoc(t, "k-0025", 25)
	})

	// 3. Conflicts at first, middle, and last key leave zero partial writes.
	for _, tc := range []struct {
		name string
		ids  [][]byte
	}{
		{"conflict_first", [][]byte{[]byte("k-0030"), []byte("k-0031"), []byte("k-0032")}},
		{"conflict_middle", [][]byte{[]byte("k-0028"), []byte("k-0030"), []byte("k-0033")}},
		{"conflict_last", [][]byte{[]byte("k-0026"), []byte("k-0027"), []byte("k-0030")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Abort() }()
			docs := [][]byte{
				w10_3_makeBalanceDoc(1, "c"),
				w10_3_makeBalanceDoc(2, "c"),
				w10_3_makeBalanceDoc(3, "c"),
			}
			err = tx.InsertBatch("w32_ins_batch", tc.ids, docs)
			if !errors.Is(err, ErrDocumentExists) {
				t.Fatalf("got err=%v, want ErrDocumentExists", err)
			}
			tx.mu.Lock()
			st := tx.collectionState("w32_ins_batch")
			staged := 0
			if st != nil {
				staged = st.staged.writesLen()
			}
			tx.mu.Unlock()
			if staged != 0 {
				t.Fatalf("expected 0 staged writes after conflict, got %d", staged)
			}
		})
	}

	// 4. Staged put conflict & staged delete override (writesLen() > 0 bypasses fast path).
	t.Run("staged_put_and_delete", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if _, err := tx.Insert("w32_ins_batch", []byte("k-0900"), w10_3_makeBalanceDoc(900, "staged")); err != nil {
			t.Fatalf("staged insert: %v", err)
		}
		err = tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0899"), []byte("k-0900")},
			[][]byte{w10_3_makeBalanceDoc(899, "x"), w10_3_makeBalanceDoc(900, "dup")},
		)
		if !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("staged put conflict: got %v, want ErrDocumentExists", err)
		}

		// Delete persisted k-0050 in this tx; re-insert in batch must succeed.
		if _, err := tx.Delete("w32_ins_batch", []byte("k-0050")); err != nil {
			t.Fatalf("staged delete: %v", err)
		}
		if err := tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0050"), []byte("k-0051")},
			[][]byte{w10_3_makeBalanceDoc(5050, "reinsert"), w10_3_makeBalanceDoc(51, "new")},
		); err != nil {
			t.Fatalf("InsertBatch after staged delete: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("commit: %v", err)
		}
		assertDoc(t, "k-0050", 5050)
		assertDoc(t, "k-0051", 51)
		assertDoc(t, "k-0900", 900)
	})

	// 5. lockedReadCache non-empty bypasses fast path.
	t.Run("locked_read_cache_fallback", func(t *testing.T) {
		ctx := context.Background()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if acq, lErr := tx.LockKey(ctx, "w32_ins_batch", []byte("k-0010"), RowLockModeUpdate, false, false); lErr != nil || !acq {
			t.Fatalf("LockKey: acq=%v err=%v", acq, lErr)
		}
		tx.RecordLockedReadDoc("w32_ins_batch", []byte("k-0010"), w10_3_makeBalanceDoc(10, "locked"))
		// Also lock a synthetic absent key via lockedReadCache so fallback MUST catch it.
		if acq, lErr := tx.LockKey(ctx, "w32_ins_batch", []byte("k-0950"), RowLockModeUpdate, false, false); lErr != nil || !acq {
			t.Fatalf("LockKey k-0950: acq=%v err=%v", acq, lErr)
		}
		tx.RecordLockedReadDoc("w32_ins_batch", []byte("k-0950"), w10_3_makeBalanceDoc(950, "locked-only"))

		err = tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0949"), []byte("k-0950")},
			[][]byte{w10_3_makeBalanceDoc(949, "a"), w10_3_makeBalanceDoc(950, "b")},
		)
		if !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("lockedReadCache conflict: got %v, want ErrDocumentExists", err)
		}
		// Absent keys with lockedReadCache populated still succeed.
		if err := tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0960"), []byte("k-0961")},
			[][]byte{w10_3_makeBalanceDoc(960, "a"), w10_3_makeBalanceDoc(961, "b")},
		); err != nil {
			t.Fatalf("absent batch with lockedReadCache: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("commit: %v", err)
		}
		assertDoc(t, "k-0960", 960)
	})

	// 6. Unsorted and duplicate IDs.
	t.Run("unsorted_and_duplicate", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if err := tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0980"), []byte("k-0970"), []byte("k-0970")},
			[][]byte{w10_3_makeBalanceDoc(1, "a"), w10_3_makeBalanceDoc(2, "b"), w10_3_makeBalanceDoc(3, "c")},
		); !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("duplicate unsorted: got %v, want ErrDocumentExists", err)
		}
		if err := tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0980"), []byte("k-0010"), []byte("k-0970")},
			[][]byte{w10_3_makeBalanceDoc(1, "a"), w10_3_makeBalanceDoc(2, "b"), w10_3_makeBalanceDoc(3, "c")},
		); !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("unsorted conflict: got %v, want ErrDocumentExists", err)
		}
		if err := tx.InsertBatch("w32_ins_batch",
			[][]byte{[]byte("k-0980"), []byte("k-0970")},
			[][]byte{w10_3_makeBalanceDoc(980, "u"), w10_3_makeBalanceDoc(970, "u")},
		); err != nil {
			t.Fatalf("unsorted absent: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("commit: %v", err)
		}
		assertDoc(t, "k-0970", 970)
		assertDoc(t, "k-0980", 980)
	})
}

func TestStageReadCommittedRebaseBatchIndexedWithPreloadedDocs_ParityAndPrecedence(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w10_3_openNativeManager(t, "w32_preload")
	col := cols[0]

	ids := [][]byte{[]byte("p-00"), []byte("p-01"), []byte("p-02"), []byte("p-03")}
	baseDocs := [][]byte{
		w10_3_makeBalanceDoc(100, "base0"),
		w10_3_makeBalanceDoc(200, "base1"),
		w10_3_makeBalanceDoc(300, "base2"),
		w10_3_makeBalanceDoc(400, "base3"),
	}
	if _, err := col.InsertBatch(ids, baseDocs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// 1. Full preloaded docs read from tx's own pinned view: verify zero aliasing/retention
	// after caller mutates its buffers immediately after staging.
	t.Run("full_preloaded_and_zero_aliasing", func(t *testing.T) {
		defer func() {
			for i := range ids {
				if _, err := col.Replace(ids[i], baseDocs[i]); err != nil {
					t.Errorf("restore %s: %v", ids[i], err)
				}
			}
		}()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		// Load the real document bytes from tx's own pinned view into caller-owned mutable buffers.
		preloaded := make([][]byte, len(ids))
		for i := range ids {
			doc, gErr := tx.Get("w32_preload", ids[i])
			if gErr != nil {
				_ = tx.Abort()
				t.Fatalf("tx.Get(%s): %v", ids[i], gErr)
			}
			preloaded[i] = append([]byte(nil), doc...)
		}
		seen := make([]string, len(ids))
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			seen[idx] = string(doc)
			if idx == 0 {
				// Return a sub-slice aliasing preloaded[0] to verify stageNewDoc clones it.
				return doc[:len(doc)], true, nil
			}
			if idx == 1 {
				// Unchanged (chg=false): priorDoc/document must still be copied into input slab.
				return doc, false, nil
			}
			out, chg, err := w10_3_addBalance(doc, int64(idx+1))
			return out, chg, err
		}
		commitFn := func(idx int, doc []byte) ([]byte, bool, error) {
			return w10_3_addBalance(doc, int64(idx+1))
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", ids, preloaded, applyFn, commitFn, nil, nil,
		)
		if err != nil || matched != len(ids) {
			_ = tx.Abort()
			t.Fatalf("stage: matched=%d err=%v", matched, err)
		}
		// Immediately clobber every caller preloaded buffer.
		for i := range preloaded {
			for j := range preloaded[i] {
				preloaded[i][j] = 'X'
			}
		}
		// Verify staged priorDocument/rebaseInput/document are independent copies (even for chg=false).
		tx.mu.Lock()
		st := tx.collectionState("w32_preload")
		for i := range ids {
			want := baseDocs[i]
			w, ok := st.staged.getWriteBytes(ids[i])
			if !ok {
				tx.mu.Unlock()
				_ = tx.Abort()
				t.Fatalf("missing staged write for %s", ids[i])
			}
			if !bytes.Equal(w.priorDocument, want) || !bytes.Equal(w.rebaseInput, want) {
				tx.mu.Unlock()
				_ = tx.Abort()
				t.Fatalf("staged baseline aliased caller buffer for %s: prior=%q input=%q want=%q", ids[i], w.priorDocument, w.rebaseInput, want)
			}
			if i <= 1 && !bytes.Equal(w.document, want) {
				tx.mu.Unlock()
				_ = tx.Abort()
				t.Fatalf("staged document aliased caller buffer for %s: doc=%q want=%q", ids[i], w.document, want)
			}
		}
		tx.mu.Unlock()
		for i := range ids {
			want := string(baseDocs[i])
			if seen[i] != want {
				_ = tx.Abort()
				t.Fatalf("applyFn[%d] saw %q, want %q", i, seen[i], want)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
		// Verify zero corruption from clobbering preloaded buffers.
		// idx 0 (aliased slice, chg=true) and idx 1 (chg=false noopRebase) remain baseDocs;
		// idx 2 and idx 3 persist baseDocs + delta.
		for i, wantDoc := range [][]byte{
			baseDocs[0],
			baseDocs[1],
			w10_3_makeBalanceDoc(303, "base2"),
			w10_3_makeBalanceDoc(404, "base3"),
		} {
			got, err := col.Get(ids[i])
			if err != nil {
				t.Fatalf("Get(%s): %v", ids[i], err)
			}
			if !bytes.Equal(got, wantDoc) {
				t.Fatalf("Get(%s) = %q, want %q", ids[i], got, wantDoc)
			}
		}
	})

	// 2. Partial nil entries and missing row fall back to view.
	t.Run("partial_nil_and_missing", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		queryIDs := [][]byte{ids[0], ids[1], []byte("p-missing")}
		real0, gErr := tx.Get("w32_preload", ids[0])
		if gErr != nil {
			t.Fatalf("tx.Get(%s): %v", ids[0], gErr)
		}
		preloaded := [][]byte{
			append([]byte(nil), real0...),
			nil,
			nil,
		}
		seen := make(map[int]string)
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			seen[idx] = string(doc)
			return doc, false, nil
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", queryIDs, preloaded, applyFn, applyFn, nil, nil,
		)
		if err != nil || matched != 2 {
			t.Fatalf("matched=%d err=%v, want 2/nil", matched, err)
		}
		if seen[0] != string(baseDocs[0]) {
			t.Fatalf("idx 0 saw %q, want %q", seen[0], baseDocs[0])
		}
		if seen[1] != string(baseDocs[1]) {
			t.Fatalf("idx 1 saw %q, want view doc %q", seen[1], baseDocs[1])
		}
	})

	// 3. Mismatched length falls back to view for all rows.
	t.Run("mismatched_length", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		preloaded := [][]byte{w10_3_makeBalanceDoc(999, "wrong")}
		seen := make([]string, len(ids))
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			seen[idx] = string(doc)
			return doc, false, nil
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", ids, preloaded, applyFn, applyFn, nil, nil,
		)
		if err != nil || matched != len(ids) {
			t.Fatalf("matched=%d err=%v", matched, err)
		}
		for i := range ids {
			if seen[i] != string(baseDocs[i]) {
				t.Fatalf("idx %d saw %q, want base %q", i, seen[i], baseDocs[i])
			}
		}
	})

	// 4. Staged write precedence (put overrides preload, delete skips preload).
	t.Run("staged_write_precedence", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		stagedPut := w10_3_makeBalanceDoc(777, "staged-put")
		if _, err := tx.Replace("w32_preload", ids[0], stagedPut); err != nil {
			t.Fatalf("staged replace: %v", err)
		}
		if _, err := tx.Delete("w32_preload", ids[1]); err != nil {
			t.Fatalf("staged delete: %v", err)
		}
		real2, gErr := tx.Get("w32_preload", ids[2])
		if gErr != nil {
			t.Fatalf("tx.Get(%s): %v", ids[2], gErr)
		}
		preloaded := [][]byte{
			w10_3_makeBalanceDoc(111, "stale-pre0"),
			w10_3_makeBalanceDoc(222, "stale-pre1"),
			append([]byte(nil), real2...),
		}
		seen := make(map[int]string)
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			seen[idx] = string(doc)
			return doc, false, nil
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", ids[:3], preloaded, applyFn, applyFn, nil, nil,
		)
		if err != nil || matched != 2 {
			t.Fatalf("matched=%d err=%v, want 2/nil", matched, err)
		}
		if seen[0] != string(stagedPut) {
			t.Fatalf("idx 0 saw %q, want staged put %q", seen[0], stagedPut)
		}
		if _, ok := seen[1]; ok {
			t.Fatalf("idx 1 (staged delete) must not match")
		}
		if seen[2] != string(baseDocs[2]) {
			t.Fatalf("idx 2 saw %q, want view doc %q", seen[2], baseDocs[2])
		}
	})

	// 5. lockedReadCache FOR UPDATE precedence disables preloadedDocs.
	t.Run("locked_read_cache_precedence", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if acq, lErr := tx.LockKey(ctx, "w32_preload", ids[0], RowLockModeUpdate, false, false); lErr != nil || !acq {
			t.Fatalf("LockKey: acq=%v err=%v", acq, lErr)
		}
		lockedDoc := w10_3_makeBalanceDoc(555, "for-update")
		tx.RecordLockedReadDoc("w32_preload", ids[0], lockedDoc)
		preloaded := [][]byte{
			w10_3_makeBalanceDoc(111, "stale-pre0"),
			w10_3_makeBalanceDoc(222, "stale-pre1"),
		}
		seen := make([]string, 2)
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			seen[idx] = string(doc)
			return doc, false, nil
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", ids[:2], preloaded, applyFn, applyFn, nil, nil,
		)
		if err != nil || matched != 2 {
			t.Fatalf("matched=%d err=%v", matched, err)
		}
		if seen[0] != string(lockedDoc) {
			t.Fatalf("idx 0 saw %q, want lockedReadCache %q", seen[0], lockedDoc)
		}
		if seen[1] != string(baseDocs[1]) {
			t.Fatalf("idx 1 saw %q, want view doc %q (preloaded disabled when lockedReadCache non-empty)", seen[1], baseDocs[1])
		}
	})

	// 6. schemaAltered disables preloadedDocs.
	t.Run("schema_altered_precedence", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		tx.mu.Lock()
		st, sErr := tx.ensureCollectionLocked("w32_preload")
		if sErr != nil {
			tx.mu.Unlock()
			t.Fatalf("ensureCollectionLocked: %v", sErr)
		}
		st.schemaAltered = true
		tx.mu.Unlock()

		preloaded := [][]byte{
			w10_3_makeBalanceDoc(111, "stale-pre0"),
			w10_3_makeBalanceDoc(222, "stale-pre1"),
		}
		seen := make([]string, 2)
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			seen[idx] = string(doc)
			return doc, false, nil
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", ids[:2], preloaded, applyFn, applyFn, nil, nil,
		)
		if err != nil || matched != 2 {
			t.Fatalf("matched=%d err=%v", matched, err)
		}
		for i := 0; i < 2; i++ {
			if seen[i] != string(baseDocs[i]) {
				t.Fatalf("idx %d saw %q, want view doc %q", i, seen[i], baseDocs[i])
			}
		}
	})

	// 7. Nil transaction view disables preloadedDocs and falls back to readFromViewLocked.
	t.Run("nil_view_disables_preloaded", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		tx.mu.Lock()
		st, sErr := tx.ensureCollectionLocked("w32_preload")
		if sErr != nil {
			tx.mu.Unlock()
			t.Fatalf("ensureCollectionLocked: %v", sErr)
		}
		savedView := st.view
		st.view = nil
		tx.mu.Unlock()
		defer func() {
			tx.mu.Lock()
			st.view = savedView
			tx.mu.Unlock()
		}()

		preloaded := [][]byte{
			w10_3_makeBalanceDoc(111, "sentinel-pre0"),
			w10_3_makeBalanceDoc(222, "sentinel-pre1"),
		}
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			t.Fatalf("unexpected match at idx %d with nil view: doc=%q", idx, doc)
			return doc, false, nil
		}
		matched, err := tx.StageReadCommittedRebaseBatchIndexedWithPreloadedDocs(
			"w32_preload", ids[:2], preloaded, applyFn, applyFn, nil, nil,
		)
		if err != nil || matched != 0 {
			t.Fatalf("matched=%d err=%v, want 0/nil", matched, err)
		}
	})
}
