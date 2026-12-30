package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
)

func w9_1435_openNativeManager(t testing.TB, colName string, meta *CollectionMeta) (*treedb.DB, *CollectionManager, *Collection, *memtable.COWBudget) {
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

func w9_1435_makeBalanceDoc(balance int64, pad string) []byte {
	if pad == "" {
		return []byte(fmt.Sprintf(`{"balance":%d}`, balance))
	}
	return []byte(fmt.Sprintf(`{"balance":%d,"note":%q}`, balance, pad))
}

func w9_1435_addBalanceDelta(delta int64) TxnReadCommittedRebaseFunc {
	return func(liveDoc []byte) ([]byte, bool, error) {
		var doc struct {
			Balance int64  `json:"balance"`
			Note    string `json:"note,omitempty"`
		}
		if err := json.Unmarshal(liveDoc, &doc); err != nil {
			return nil, false, err
		}
		if delta == 0 {
			return nil, false, nil
		}
		doc.Balance += delta
		out, err := json.Marshal(doc)
		if err != nil {
			return nil, false, err
		}
		return out, true, nil
	}
}

func TestW9_1435_NativeJSONTxnGetFromInto(t *testing.T) {
	_, mgr, col, _ := w9_1435_openNativeManager(t, "accounts", nil)
	if mgr.nativeJSON == nil {
		t.Fatal("expected nativeJSON manager")
	}

	// Seed rows of varying sizes.
	ids := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3")}
	docs := [][]byte{
		w9_1435_makeBalanceDoc(100, "alpha"),
		w9_1435_makeBalanceDoc(200, "beta-longer-payload-for-growth-test-0123456789"),
		w9_1435_makeBalanceDoc(300, ""),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}

	ntx, err := mgr.nativeJSON.Begin("accounts")
	if err != nil {
		t.Fatalf("nativeJSON.Begin: %v", err)
	}
	defer func() { _ = ntx.Close() }()

	// 1. Read committed rows reusing dst across keys.
	buf := make([]byte, 0, 256)
	basePtr := &buf[:1][0]
	for i, id := range ids {
		got, err := ntx.GetFromInto("accounts", id, buf[:0])
		if err != nil {
			t.Fatalf("GetFromInto(%s): %v", id, err)
		}
		if !bytes.Equal(got, docs[i]) {
			t.Fatalf("GetFromInto(%s) = %q, want %q", id, got, docs[i])
		}
		if len(got) > 0 && &got[0] != basePtr {
			t.Fatalf("GetFromInto(%s) did not reuse dst backing array", id)
		}
		buf = got
	}

	// 2. Missing key returns (nil, tree.ErrKeyNotFound).
	got, err := ntx.GetFromInto("accounts", []byte("missing"), buf[:0])
	if !errors.Is(err, tree.ErrKeyNotFound) || got != nil {
		t.Fatalf("GetFromInto(missing) = (%v, %v), want (nil, ErrKeyNotFound)", got, err)
	}

	// 3. Staged insert read copies into dst and mutating returned slice does not corrupt row.current.
	stagedDoc := w9_1435_makeBalanceDoc(400, "staged")
	if err := ntx.InsertBatchInto("accounts", [][]byte{[]byte("k4")}, [][]byte{stagedDoc}); err != nil {
		t.Fatalf("InsertBatchInto(k4): %v", err)
	}
	got4, err := ntx.GetFromInto("accounts", []byte("k4"), buf[:0])
	if err != nil {
		t.Fatalf("GetFromInto(k4): %v", err)
	}
	if !bytes.Equal(got4, stagedDoc) {
		t.Fatalf("GetFromInto(k4) = %q, want %q", got4, stagedDoc)
	}
	// Mutate returned buffer; verify staged row.current is unaffected.
	for i := range got4 {
		got4[i] = 'X'
	}
	got4Again, err := ntx.GetFrom("accounts", []byte("k4"))
	if err != nil {
		t.Fatalf("GetFrom(k4): %v", err)
	}
	if !bytes.Equal(got4Again, stagedDoc) {
		t.Fatalf("staged row.current corrupted by caller mutation: got %q, want %q", got4Again, stagedDoc)
	}

	// 4. Staged delete returns ErrKeyNotFound.
	if _, err := ntx.DeleteBatchFrom("accounts", [][]byte{[]byte("k1")}); err != nil {
		t.Fatalf("DeleteBatchFrom(k1): %v", err)
	}
	if gotDel, err := ntx.GetFromInto("accounts", []byte("k1"), buf[:0]); !errors.Is(err, tree.ErrKeyNotFound) || gotDel != nil {
		t.Fatalf("GetFromInto(deleted k1) = (%v, %v), want (nil, ErrKeyNotFound)", gotDel, err)
	}

	// 5. Unknown binding returns ErrNativeSemanticUnsupported.
	if _, err := ntx.GetFromInto("other", []byte("k2"), buf[:0]); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("GetFromInto(other) err = %v, want ErrNativeSemanticUnsupported", err)
	}

	// 6. Nil / closed receiver returns ErrClosed.
	var nilTxn *NativeJSONTxn
	if _, err := nilTxn.GetFromInto("accounts", []byte("k2"), nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("nil.GetFromInto err = %v, want ErrClosed", err)
	}
	if err := ntx.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := ntx.GetFromInto("accounts", []byte("k2"), buf[:0]); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed.GetFromInto err = %v, want ErrClosed", err)
	}
}

func TestW9_1435_StageReadCommittedRebaseBatchReadOnly_Parity(t *testing.T) {
	runScenario := func(t *testing.T, useBatch bool) map[string]int64 {
		t.Helper()
		_, mgr, col, _ := w9_1435_openNativeManager(t, "accounts", nil)
		const n = 24
		seedIDs := make([][]byte, n)
		seedDocs := make([][]byte, n)
		for i := 0; i < n; i++ {
			seedIDs[i] = []byte(fmt.Sprintf("acct-%03d", i))
			seedDocs[i] = w9_1435_makeBalanceDoc(int64(100+i*10), fmt.Sprintf("init-%d", i))
		}
		if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
			t.Fatalf("seed: %v", err)
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		// Pre-stage an ordinary Insert on acct-new, ordinary Replace on acct-000,
		// Delete on acct-001, and non-readOnly rebase on acct-002.
		if _, err := tx.Insert("accounts", []byte("acct-new"), w9_1435_makeBalanceDoc(50, "new")); err != nil {
			t.Fatalf("Insert acct-new: %v", err)
		}
		if _, err := tx.Replace("accounts", []byte("acct-000"), w9_1435_makeBalanceDoc(500, "rep")); err != nil {
			t.Fatalf("Replace acct-000: %v", err)
		}
		if _, err := tx.Delete("accounts", []byte("acct-001")); err != nil {
			t.Fatalf("Delete acct-001: %v", err)
		}
		if m, chg, err := tx.StageReadCommittedRebase("accounts", []byte("acct-002"), w9_1435_addBalanceDelta(7)); err != nil || !m || !chg {
			t.Fatalf("StageReadCommittedRebase(acct-002) = (%v,%v,%v)", m, chg, err)
		}

		// Target batch includes:
		// - acct-000 (ordinary prev write -> update)
		// - acct-001 (prev delete -> missing)
		// - acct-002 (prev non-readOnly rebase -> chained, readOnlyCallback must stay false)
		// - acct-003 (no-op delta 0)
		// - acct-004 (fresh +15)
		// - acct-004 (duplicate in same batch -> chained +25, total +40)
		// - acct-005 (fresh +10) then acct-005 (-10 -> net noop!)
		// - acct-missing (not found)
		// - acct-new (ordinary prev insert -> update)
		// - acct-006..acct-023 (fresh +i)
		type op struct {
			id    []byte
			delta int64
		}
		ops := []op{
			{[]byte("acct-000"), 11},
			{[]byte("acct-001"), 99},
			{[]byte("acct-002"), 13},
			{[]byte("acct-003"), 0},
			{[]byte("acct-004"), 15},
			{[]byte("acct-004"), 25},
			{[]byte("acct-005"), 10},
			{[]byte("acct-005"), -10},
			{[]byte("acct-missing"), 42},
			{[]byte("acct-new"), 5},
		}
		for i := 6; i < n; i++ {
			ops = append(ops, op{[]byte(fmt.Sprintf("acct-%03d", i)), int64(i)})
		}

		if useBatch {
			ids := make([][]byte, len(ops))
			for i, o := range ops {
				ids[i] = o.id
			}
			matched, err := tx.StageReadCommittedRebaseBatchReadOnly(
				"accounts",
				ids,
				func(idx int, current []byte) ([]byte, bool, error) {
					return w9_1435_addBalanceDelta(ops[idx].delta)(current)
				},
				func(idx int) TxnReadCommittedRebaseFunc {
					return w9_1435_addBalanceDelta(ops[idx].delta)
				},
			)
			if err != nil {
				t.Fatalf("StageReadCommittedRebaseBatchReadOnly: %v", err)
			}
			wantMatched := len(ops) - 2 // acct-001 (deleted) and acct-missing
			if matched != wantMatched {
				t.Fatalf("matched = %d, want %d", matched, wantMatched)
			}
			// Verify acct-002 chained with non-readOnly retained readOnlyCallback == false,
			// while acct-004 chained with readOnly has readOnlyCallback == true.
			tx.mu.Lock()
			st := tx.collectionState("accounts")
			w2, _ := st.staged.getWriteString("acct-002")
			if w2.readOnlyCallback {
				tx.mu.Unlock()
				t.Fatal("acct-002 chained with non-readOnly must have readOnlyCallback == false")
			}
			w4, _ := st.staged.getWriteString("acct-004")
			if !w4.readOnlyCallback {
				tx.mu.Unlock()
				t.Fatal("acct-004 chained with readOnly must have readOnlyCallback == true")
			}
			w5, _ := st.staged.getWriteString("acct-005")
			if !w5.noopRebase {
				tx.mu.Unlock()
				t.Fatal("acct-005 net +10/-10 must have noopRebase == true")
			}
			w3, _ := st.staged.getWriteString("acct-003")
			if !w3.noopRebase {
				tx.mu.Unlock()
				t.Fatal("acct-003 delta 0 must have noopRebase == true")
			}
			tx.mu.Unlock()
		} else {
			matched := 0
			for _, o := range ops {
				m, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", o.id, w9_1435_addBalanceDelta(o.delta))
				if err != nil {
					t.Fatalf("StageReadCommittedRebaseReadOnly(%s): %v", o.id, err)
				}
				if m {
					matched++
				}
			}
			wantMatched := len(ops) - 2
			if matched != wantMatched {
				t.Fatalf("per-row matched = %d, want %d", matched, wantMatched)
			}
		}

		// Concurrently update acct-002, acct-004, acct-005, acct-007 before commit
		// to exercise commit-time rebase resolution for both chained and single rebases.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx tx2: %v", err)
		}
		for _, k := range []string{"acct-002", "acct-004", "acct-005", "acct-007"} {
			if _, _, err := tx2.StageReadCommittedRebaseReadOnly("accounts", []byte(k), w9_1435_addBalanceDelta(1000)); err != nil {
				t.Fatalf("tx2 stage %s: %v", k, err)
			}
		}
		if err := tx2.Commit(context.Background()); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("tx Commit: %v", err)
		}

		out := make(map[string]int64, n+1)
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("acct-%03d", i)
			raw, err := col.Get([]byte(k))
			if err != nil {
				if errors.Is(err, tree.ErrKeyNotFound) {
					out[k] = -1
					continue
				}
				t.Fatalf("Get(%s): %v", k, err)
			}
			if raw == nil {
				out[k] = -1
				continue
			}
			out[k] = decodeRebaseBalance(t, raw)
		}
		rawNew, err := col.Get([]byte("acct-new"))
		if err != nil {
			t.Fatalf("Get(acct-new): %v", err)
		}
		out["acct-new"] = decodeRebaseBalance(t, rawNew)
		return out
	}

	gotPerRow := runScenario(t, false)
	gotBatch := runScenario(t, true)
	if len(gotPerRow) != len(gotBatch) {
		t.Fatalf("len mismatch: perRow=%d batch=%d", len(gotPerRow), len(gotBatch))
	}
	for k, want := range gotPerRow {
		if got := gotBatch[k]; got != want {
			t.Fatalf("parity mismatch for %s: batch=%d, perRow=%d", k, got, want)
		}
	}
	// Spot-check key expected final balances.
	if gotBatch["acct-000"] != 511 {
		t.Fatalf("acct-000 = %d, want 511", gotBatch["acct-000"])
	}
	if gotBatch["acct-001"] != -1 {
		t.Fatalf("acct-001 = %d, want deleted (-1)", gotBatch["acct-001"])
	}
	if gotBatch["acct-002"] != 1140 { // 120 + 1000 (tx2) + 7 + 13
		t.Fatalf("acct-002 = %d, want 1140", gotBatch["acct-002"])
	}
	if gotBatch["acct-004"] != 1180 { // 140 + 1000 (tx2) + 15 + 25
		t.Fatalf("acct-004 = %d, want 1180", gotBatch["acct-004"])
	}
	if gotBatch["acct-005"] != 1150 { // 150 + 1000 (tx2) + 10 - 10
		t.Fatalf("acct-005 = %d, want 1150", gotBatch["acct-005"])
	}
	if gotBatch["acct-new"] != 55 {
		t.Fatalf("acct-new = %d, want 55", gotBatch["acct-new"])
	}
}

func TestW9_1435_StageReadCommittedRebaseBatchReadOnly_Errors(t *testing.T) {
	_, mgr, col, _ := w9_1435_openNativeManager(t, "accounts", nil)
	if _, err := col.InsertBatch([][]byte{[]byte("k1"), []byte("k2")}, [][]byte{
		w9_1435_makeBalanceDoc(10, ""),
		w9_1435_makeBalanceDoc(20, ""),
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	var nilTx *Transaction
	if _, err := nilTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1")},
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil },
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("nil tx err = %v, want ErrTxnClosed", err)
	}

	roTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx ro: %v", err)
	}
	if _, err := roTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1")},
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil },
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); !errors.Is(err, ErrTxnReadOnly) {
		t.Fatalf("ro tx err = %v, want ErrTxnReadOnly", err)
	}
	_ = roTx.Abort()

	siTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
	if err != nil {
		t.Fatalf("BeginTx snapshot: %v", err)
	}
	if _, err := siTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1")},
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil },
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); !errors.Is(err, ErrTxnRebaseUnsupported) {
		t.Fatalf("snapshot tx err = %v, want ErrTxnRebaseUnsupported", err)
	}
	_ = siTx.Abort()

	rcTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx rc: %v", err)
	}
	if _, err := rcTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1")}, nil,
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); err == nil {
		t.Fatal("expected error for nil rebase callback")
	}
	if _, err := rcTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1")},
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil }, nil,
	); err == nil {
		t.Fatal("expected error for nil buildCommitRebase")
	}
	if _, err := rcTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1"), {}},
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil },
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); err == nil {
		t.Fatal("expected error for empty document id")
	}
	// Empty ids slice succeeds with 0 matched.
	if m, err := rcTx.StageReadCommittedRebaseBatchReadOnly("accounts", nil,
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil },
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); err != nil || m != 0 {
		t.Fatalf("empty ids = (%d, %v), want (0, nil)", m, err)
	}
	// Mid-batch callback error returns error cleanly.
	boom := errors.New("boom")
	if _, err := rcTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1"), []byte("k2")},
		func(idx int, cur []byte) ([]byte, bool, error) {
			if idx == 1 {
				return nil, false, boom
			}
			return w9_1435_addBalanceDelta(5)(cur)
		},
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(5) },
	); !errors.Is(err, boom) {
		t.Fatalf("mid-batch err = %v, want boom", err)
	}
	_ = rcTx.Abort()
	if _, err := rcTx.StageReadCommittedRebaseBatchReadOnly("accounts", [][]byte{[]byte("k1")},
		func(int, []byte) ([]byte, bool, error) { return nil, false, nil },
		func(int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(1) },
	); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("closed tx err = %v, want ErrTxnClosed", err)
	}
}

func TestW9_1435_StageReadCommittedRebaseBatchReadOnly_NonAliasingSlabs(t *testing.T) {
	_, mgr, col, _ := w9_1435_openNativeManager(t, "accounts", nil)

	// 128 distinct rows + 1 oversized (>32 KiB) row to exercise chunk boundaries,
	// slab packing, and individual-clone fallback simultaneously.
	const n = 128
	ids := make([][]byte, n+1)
	origDocs := make([][]byte, n+1)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("row-%04d", i))
		origDocs[i] = w9_1435_makeBalanceDoc(int64(i*100), fmt.Sprintf("unique-payload-%04d-%s", i, bytes.Repeat([]byte{byte('a' + (i % 26))}, 600)))
	}
	ids[n] = []byte("row-oversized")
	origDocs[n] = w9_1435_makeBalanceDoc(999999, string(bytes.Repeat([]byte("Z"), txnInsertBatchDocSlabMaxDocSize+1024)))
	if _, err := col.InsertBatch(ids, origDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Even rows return a slice aliasing current (exercises stage-time byteSlicesAlias safety!),
	// odd rows return a fresh doc, and every 5th row is a no-op.
	matched, err := tx.StageReadCommittedRebaseBatchReadOnly(
		"accounts",
		ids,
		func(idx int, current []byte) ([]byte, bool, error) {
			if idx%5 == 0 {
				return nil, false, nil
			}
			if idx%2 == 0 {
				// Deliberately return the input slice itself (aliasing readScratch!) with chg=true.
				return current, true, nil
			}
			return w9_1435_addBalanceDelta(1)(current)
		},
		func(idx int) TxnReadCommittedRebaseFunc {
			if idx%5 == 0 {
				return w9_1435_addBalanceDelta(0)
			}
			if idx%2 == 0 {
				return func(live []byte) ([]byte, bool, error) { return live, true, nil }
			}
			return w9_1435_addBalanceDelta(1)
		},
	)
	if err != nil {
		t.Fatalf("StageReadCommittedRebaseBatchReadOnly: %v", err)
	}
	if matched != len(ids) {
		t.Fatalf("matched = %d, want %d", matched, len(ids))
	}

	// Verify EVERY row's rebaseInput, priorDocument, snapBaseline.doc, and document
	// were NEVER corrupted by subsequent rows overwriting readScratch!
	tx.mu.Lock()
	st := tx.collectionState("accounts")
	for i, id := range ids {
		k := string(id)
		w, ok := st.staged.getWriteString(k)
		if !ok {
			tx.mu.Unlock()
			t.Fatalf("missing staged write for %s", k)
		}
		if !bytes.Equal(w.rebaseInput, origDocs[i]) {
			tx.mu.Unlock()
			t.Fatalf("row %d (%s) rebaseInput corrupted: len=%d want len=%d", i, k, len(w.rebaseInput), len(origDocs[i]))
		}
		if !bytes.Equal(w.priorDocument, origDocs[i]) {
			tx.mu.Unlock()
			t.Fatalf("row %d (%s) priorDocument corrupted", i, k)
		}
		sb, _ := st.staged.getBaselineString(k)
		if !bytes.Equal(sb.doc, origDocs[i]) {
			tx.mu.Unlock()
			t.Fatalf("row %d (%s) snapBaseline.doc corrupted", i, k)
		}
		if cap(w.rebaseInput) != len(w.rebaseInput) {
			tx.mu.Unlock()
			t.Fatalf("row %d (%s) rebaseInput cap=%d != len=%d (expected 3-index slab subslice)", i, k, cap(w.rebaseInput), len(w.rebaseInput))
		}
		if i%5 == 0 || i%2 == 0 {
			if !bytes.Equal(w.document, origDocs[i]) {
				tx.mu.Unlock()
				t.Fatalf("row %d (%s) document corrupted (aliasing readScratch!)", i, k)
			}
		} else {
			if got := decodeRebaseBalance(t, w.document); got != int64(i*100)+1 {
				tx.mu.Unlock()
				t.Fatalf("row %d (%s) document balance=%d, want %d", i, k, got, int64(i*100)+1)
			}
		}
		// Ensure row i and row i+1 rebaseInput slices do not overlap.
		if i > 0 {
			prevW, _ := st.staged.getWriteBytes(ids[i-1])
			if byteSlicesAlias(w.rebaseInput, prevW.rebaseInput) {
				tx.mu.Unlock()
				t.Fatalf("row %d rebaseInput aliases row %d rebaseInput", i, i-1)
			}
		}
	}
	tx.mu.Unlock()
}

func TestW9_1435_ResolveRebaseAtCommitLocked_LiveDocBufAndZeroClone(t *testing.T) {
	_, mgr, col, _ := w9_1435_openNativeManager(t, "accounts", nil)

	const n = 32
	ids := make([][]byte, n)
	seedDocs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%03d", i))
		seedDocs[i] = w9_1435_makeBalanceDoc(int64(1000+i), fmt.Sprintf("seed-%03d", i))
	}
	if _, err := col.InsertBatch(ids, seedDocs); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// 1. Direct unit test of resolveRebaseAtCommitLocked with a single reused liveDocBuf.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.StageReadCommittedRebaseBatchReadOnly(
		"accounts",
		ids[:4],
		func(idx int, cur []byte) ([]byte, bool, error) {
			if idx == 2 {
				return nil, false, nil // noop
			}
			return w9_1435_addBalanceDelta(10)(cur)
		},
		func(idx int) TxnReadCommittedRebaseFunc {
			switch idx {
			case 0:
				// Normal readOnly rebase returning fresh slice.
				return w9_1435_addBalanceDelta(10)
			case 1:
				// Aliasing callback returning liveDoc itself (must be cloned!).
				return func(live []byte) ([]byte, bool, error) {
					return live, true, nil
				}
			case 2:
				// No-op callback.
				return func(live []byte) ([]byte, bool, error) {
					return nil, false, nil
				}
			default:
				// Returns empty changed doc.
				return func(live []byte) ([]byte, bool, error) {
					return nil, true, nil
				}
			}
		},
	)
	if err != nil {
		t.Fatalf("StageReadCommittedRebaseBatchReadOnly: %v", err)
	}

	tx.mu.Lock()
	st := tx.collectionState("accounts")
	liveDocBuf := make([]byte, 0, 256)
	outcomes := make([]txnRebaseOutcome, 4)
	wantLive := make([][]byte, 4)
	for i := 0; i < 4; i++ {
		k := string(ids[i])
		// Simulate concurrent update by putting a different doc into the SAME liveDocBuf.
		cur := w9_1435_makeBalanceDoc(int64(5000+i), fmt.Sprintf("live-%03d", i))
		wantLive[i] = append([]byte(nil), cur...)
		liveDocBuf = append(liveDocBuf[:0], cur...)

		out, fast, rbErr := tx.resolveRebaseAtCommitLocked(st, k, liveDocBuf, true, st.rebases[k], i%2 == 0, false)
		if rbErr != nil {
			tx.mu.Unlock()
			t.Fatalf("resolveRebaseAtCommitLocked(%s): %v", k, rbErr)
		}
		if fast {
			tx.mu.Unlock()
			t.Fatalf("expected slow-path rebase for %s", k)
		}
		outcomes[i] = out
		// Immediately clobber liveDocBuf before next iteration!
		for j := range liveDocBuf {
			liveDocBuf[j] = '!'
		}
	}
	tx.mu.Unlock()

	// Assert NONE of out.doc or out.oldDoc aliased liveDocBuf (which is now all '!'),
	// and keepOldDoc=false (i=1, i=3) skips cloning oldDoc!
	// Inspect outcomes while tx is still open because out.oldDoc is backed by
	// tx's pooled docCloneInline scratch (which is zeroed on tx.Abort).
	if !outcomes[0].changed || decodeRebaseBalance(t, outcomes[0].doc) != 5010 || !bytes.Equal(outcomes[0].oldDoc, wantLive[0]) {
		_ = tx.Abort()
		t.Fatalf("outcome[0] corrupted: changed=%v doc=%q oldDoc=%q", outcomes[0].changed, outcomes[0].doc, outcomes[0].oldDoc)
	}
	if !outcomes[1].changed || !bytes.Equal(outcomes[1].doc, wantLive[1]) || outcomes[1].oldDoc != nil {
		_ = tx.Abort()
		t.Fatalf("outcome[1] (keepOldDoc=false) corrupted or cloned oldDoc: doc=%q oldDoc=%q want=%q", outcomes[1].doc, outcomes[1].oldDoc, wantLive[1])
	}
	if outcomes[2].changed || outcomes[2].doc != nil || !bytes.Equal(outcomes[2].oldDoc, wantLive[2]) {
		_ = tx.Abort()
		t.Fatalf("outcome[2] (keepOldDoc=true, noop): changed=%v doc=%q oldDoc=%q", outcomes[2].changed, outcomes[2].doc, outcomes[2].oldDoc)
	}
	if !outcomes[3].changed || outcomes[3].doc == nil || len(outcomes[3].doc) != 0 || outcomes[3].oldDoc != nil {
		_ = tx.Abort()
		t.Fatalf("outcome[3] (keepOldDoc=false, empty changed doc): changed=%v doc=%#v oldDoc=%q", outcomes[3].changed, outcomes[3].doc, outcomes[3].oldDoc)
	}
	_ = tx.Abort()

	// 2. End-to-end concurrent commit conflict resolution with GetFromInto + liveDocBuf reuse
	//    AND ChangeStream enabled (so out.oldDoc and out.doc are both retained across all 32 keys!).
	ctx := context.Background()
	cs, err := mgr.Watch(ctx, WatchOptions{Collection: "accounts", FullDocument: "updateLookup"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	defer func() { _ = tx1.Abort() }()
	if m, err := tx1.StageReadCommittedRebaseBatchReadOnly(
		"accounts",
		ids,
		func(idx int, cur []byte) ([]byte, bool, error) {
			return w9_1435_addBalanceDelta(int64(idx + 1))(cur)
		},
		func(idx int) TxnReadCommittedRebaseFunc {
			return w9_1435_addBalanceDelta(int64(idx + 1))
		},
	); err != nil || m != n {
		t.Fatalf("tx1 stage batch: matched=%d err=%v", m, err)
	}

	// Concurrent tx2 modifies ALL 32 keys so tx1 MUST take the commit-time rebase slow path on every key!
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if _, err := tx2.StageReadCommittedRebaseBatchReadOnly(
		"accounts",
		ids,
		func(idx int, cur []byte) ([]byte, bool, error) {
			return w9_1435_addBalanceDelta(10000)(cur)
		},
		func(idx int) TxnReadCommittedRebaseFunc {
			return w9_1435_addBalanceDelta(10000)
		},
	); err != nil {
		t.Fatalf("tx2 stage batch: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}
	// Drain tx2's 32 change stream events.
	for i := 0; i < n; i++ {
		_ = nextChangeEventWithTimeout(t, cs, 2*time.Second)
	}

	// Commit tx1: resolves all 32 rebases via GetFromInto + liveDocBuf reuse.
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}

	// Verify all 32 final documents AND all 32 change stream events (priorDocument & fullDocument).
	seenEvents := make(map[string]ChangeEvent, n)
	for i := 0; i < n; i++ {
		ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
		seenEvents[string(ev.DocumentID)] = ev
	}
	for i, id := range ids {
		k := string(id)
		wantPrior := int64(1000 + i + 10000)
		wantFinal := wantPrior + int64(i+1)
		if got := mustGetRebaseBalance(t, col, k); got != wantFinal {
			t.Fatalf("final %s = %d, want %d", k, got, wantFinal)
		}
		ev, ok := seenEvents[k]
		if !ok {
			t.Fatalf("missing change stream event for %s", k)
		}
		if gotPrior := decodeRebaseBalance(t, ev.PriorDocument); gotPrior != wantPrior {
			t.Fatalf("change stream %s priorDocument = %d, want %d (liveDocBuf aliasing!)", k, gotPrior, wantPrior)
		}
		if gotFull := decodeRebaseBalance(t, ev.FullDocument); gotFull != wantFinal {
			t.Fatalf("change stream %s fullDocument = %d, want %d", k, gotFull, wantFinal)
		}
	}
}

func TestW9_1435_StageReadCommittedRebaseBatchReadOnly_SavepointRollback(t *testing.T) {
	_, mgr, col, _ := w9_1435_openNativeManager(t, "accounts", nil)
	ids := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	docs := [][]byte{
		w9_1435_makeBalanceDoc(100, ""),
		w9_1435_makeBalanceDoc(200, ""),
		w9_1435_makeBalanceDoc(300, ""),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.StageReadCommittedRebaseBatchReadOnly(
		"accounts",
		ids[:2],
		func(idx int, cur []byte) ([]byte, bool, error) { return w9_1435_addBalanceDelta(10)(cur) },
		func(idx int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(10) },
	); err != nil {
		t.Fatalf("batch 1: %v", err)
	}
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if _, err := tx.StageReadCommittedRebaseBatchReadOnly(
		"accounts",
		ids[1:], // chains on "b", stages new on "c"
		func(idx int, cur []byte) ([]byte, bool, error) { return w9_1435_addBalanceDelta(50)(cur) },
		func(idx int) TxnReadCommittedRebaseFunc { return w9_1435_addBalanceDelta(50) },
	); err != nil {
		t.Fatalf("batch 2: %v", err)
	}
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	if err := tx.ReleaseSavepoint("sp1"); err != nil {
		t.Fatalf("ReleaseSavepoint: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if got := mustGetRebaseBalance(t, col, "a"); got != 110 {
		t.Fatalf("a = %d, want 110", got)
	}
	if got := mustGetRebaseBalance(t, col, "b"); got != 210 {
		t.Fatalf("b = %d, want 210", got)
	}
	if got := mustGetRebaseBalance(t, col, "c"); got != 300 {
		t.Fatalf("c = %d, want 300 (rolled back)", got)
	}
}

func TestW9_1435_StageNativeInsert_SmallBatchesAndCOWBudget(t *testing.T) {
	_, mgr, col, budget := w9_1435_openNativeManager(t, "items", nil)
	if mgr.nativeJSON == nil {
		t.Fatal("expected nativeJSON manager")
	}

	// Test small batches of sizes 1, 2, 3, 4 (sorted and out-of-order) on pooled NativeJSONTxn.
	seq := 0
	for _, batchSize := range []int{1, 2, 3, 4, 5} {
		for _, reverse := range []bool{false, true} {
			if batchSize == 1 && reverse {
				continue
			}
			ids := make([][]byte, batchSize)
			docs := make([][]byte, batchSize)
			for i := 0; i < batchSize; i++ {
				seq++
				idx := i
				if reverse {
					idx = batchSize - 1 - i
				}
				ids[idx] = []byte(fmt.Sprintf("item-%06d", seq))
				docs[idx] = w9_1435_makeBalanceDoc(int64(seq), fmt.Sprintf("sz-%d-rev-%v", batchSize, reverse))
			}
			ntx, err := mgr.nativeJSON.beginPooled("items")
			if err != nil {
				t.Fatalf("beginPooled: %v", err)
			}
			if err := ntx.InsertBatchInto("items", ids, docs); err != nil {
				_ = ntx.releasePooled()
				t.Fatalf("InsertBatchInto(size=%d, rev=%v): %v", batchSize, reverse, err)
			}
			if err := ntx.Commit(); err != nil {
				_ = ntx.releasePooled()
				t.Fatalf("Commit(size=%d, rev=%v): %v", batchSize, reverse, err)
			}
			if err := ntx.releasePooled(); err != nil {
				t.Fatalf("releasePooled: %v", err)
			}
			for i := range ids {
				got, err := col.Get(ids[i])
				if err != nil {
					t.Fatalf("Get(%s): %v", ids[i], err)
				}
				if !bytes.Equal(got, docs[i]) {
					t.Fatalf("Get(%s) = %q, want %q", ids[i], got, docs[i])
				}
			}
		}
	}

	// Verify duplicate ID rejection for small batches.
	ntxDup, err := mgr.nativeJSON.beginPooled("items")
	if err != nil {
		t.Fatalf("beginPooled dup: %v", err)
	}
	dupErr := ntxDup.InsertBatchInto("items", [][]byte{[]byte("dup-1"), []byte("dup-1")}, [][]byte{
		w9_1435_makeBalanceDoc(1, ""),
		w9_1435_makeBalanceDoc(2, ""),
	})
	_ = ntxDup.releasePooled()
	if !errors.Is(dupErr, ErrDuplicateDocumentID) {
		t.Fatalf("duplicate InsertBatchInto err = %v, want ErrDuplicateDocumentID", dupErr)
	}

	// Verify multi-member pooled txn (InsertBatchInto followed by replaceBatchInto + DeleteBatchFrom)
	// preserves member[0] payload when updatePayloadBuf is reused on member 0.
	ntxMulti, err := mgr.nativeJSON.beginPooled("items")
	if err != nil {
		t.Fatalf("beginPooled multi: %v", err)
	}
	if err := ntxMulti.InsertBatchInto("items", [][]byte{[]byte("multi-ins")}, [][]byte{w9_1435_makeBalanceDoc(777, "multi")}); err != nil {
		_ = ntxMulti.releasePooled()
		t.Fatalf("multi InsertBatchInto: %v", err)
	}
	if _, err := ntxMulti.replaceBatchInto("items", [][]byte{[]byte("item-000001")}, [][]byte{w9_1435_makeBalanceDoc(888, "replaced")}); err != nil {
		_ = ntxMulti.releasePooled()
		t.Fatalf("multi replaceBatchInto: %v", err)
	}
	if err := ntxMulti.Commit(); err != nil {
		_ = ntxMulti.releasePooled()
		t.Fatalf("multi Commit: %v", err)
	}
	if err := ntxMulti.releasePooled(); err != nil {
		t.Fatalf("multi releasePooled: %v", err)
	}
	if got := mustGetRebaseBalance(t, col, "multi-ins"); got != 777 {
		t.Fatalf("multi-ins = %d, want 777", got)
	}
	if got := mustGetRebaseBalance(t, col, "item-000001"); got != 888 {
		t.Fatalf("item-000001 = %d, want 888", got)
	}

	// Verify COWBudget has no leaked in-flight stage leases or reserved bytes
	// across repeated small-batch stage + abort cycles.
	if budget != nil {
		before := budget.Stats()
		for i := 0; i < 8; i++ {
			ntx, err := mgr.nativeJSON.beginPooled("items")
			if err != nil {
				t.Fatalf("beginPooled leak check: %v", err)
			}
			if err := ntx.InsertBatchInto("items", [][]byte{[]byte("leak-1"), []byte("leak-2")}, [][]byte{
				w9_1435_makeBalanceDoc(1, "a"),
				w9_1435_makeBalanceDoc(2, "b"),
			}); err != nil {
				_ = ntx.releasePooled()
				t.Fatalf("InsertBatchInto leak check: %v", err)
			}
			if err := ntx.releasePooled(); err != nil {
				t.Fatalf("releasePooled leak check: %v", err)
			}
		}
		after := budget.Stats()
		if after.ExternalLeases > before.ExternalLeases || after.ReservedBytes > before.ReservedBytes {
			t.Fatalf("COWBudget leaked across stageNativeInsert cycles: before=%+v after=%+v", before, after)
		}
	}
}

func BenchmarkW9_5_StageRCRebaseBatch1024(b *testing.B) {
	_, mgr, col, _ := w9_1435_openNativeManager(b, "accounts", nil)
	const n = 1024
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte("acct-" + strconv.Itoa(100000+i))
		docs[i] = w9_1435_makeBalanceDoc(int64(i), "benchmark-payload-padding")
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("seed: %v", err)
	}
	updatedDoc := w9_1435_makeBalanceDoc(9999, "benchmark-payload-padding")
	commitFn := func(live []byte) ([]byte, bool, error) {
		out := make([]byte, len(updatedDoc))
		copy(out, updatedDoc)
		return out, true, nil
	}

	b.Run("PerRow", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			for j := 0; j < n; j++ {
				if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", ids[j], commitFn); err != nil {
					b.Fatalf("stage: %v", err)
				}
			}
			_ = tx.Abort()
		}
	})

	b.Run("BatchReadOnly", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			_, err = tx.StageReadCommittedRebaseBatchReadOnly(
				"accounts",
				ids,
				func(idx int, cur []byte) ([]byte, bool, error) {
					out := make([]byte, len(updatedDoc))
					copy(out, updatedDoc)
					return out, true, nil
				},
				func(idx int) TxnReadCommittedRebaseFunc { return commitFn },
			)
			if err != nil {
				b.Fatalf("stage batch: %v", err)
			}
			_ = tx.Abort()
		}
	})
}

func BenchmarkW9_5_ResolveRebaseAtCommitReadOnly(b *testing.B) {
	_, mgr, col, _ := w9_1435_openNativeManager(b, "accounts", nil)
	id := []byte("acct-hot")
	origDoc := w9_1435_makeBalanceDoc(100, "benchmark-payload-padding-0123456789")
	liveDoc := w9_1435_makeBalanceDoc(200, "benchmark-payload-padding-0123456789")
	newDoc := w9_1435_makeBalanceDoc(201, "benchmark-payload-padding-0123456789")
	if _, err := col.InsertBatch([][]byte{id}, [][]byte{origDoc}); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.Run("Changed", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		rebaseFn := func(live []byte) ([]byte, bool, error) {
			return newDoc, true, nil
		}
		if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", id, rebaseFn); err != nil {
			b.Fatalf("stage: %v", err)
		}
		tx.mu.Lock()
		defer tx.mu.Unlock()
		st := tx.collectionState("accounts")
		k := string(id)
		fn := st.rebases[k]

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, err := tx.resolveRebaseAtCommitLocked(st, k, liveDoc, true, fn, false, false)
			if err != nil || !out.changed {
				b.Fatalf("resolve: out=%+v err=%v", out, err)
			}
		}
	})

	b.Run("Noop", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		rebaseFn := func(live []byte) ([]byte, bool, error) {
			return nil, false, nil
		}
		if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", id, rebaseFn); err != nil {
			b.Fatalf("stage: %v", err)
		}
		tx.mu.Lock()
		defer tx.mu.Unlock()
		st := tx.collectionState("accounts")
		k := string(id)
		fn := st.rebases[k]

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, err := tx.resolveRebaseAtCommitLocked(st, k, liveDoc, true, fn, false, false)
			if err != nil || out.changed {
				b.Fatalf("resolve noop: out=%+v err=%v", out, err)
			}
		}
	})
}

func BenchmarkW9_5_GetFromInto(b *testing.B) {
	_, mgr, col, _ := w9_1435_openNativeManager(b, "accounts", nil)
	const n = 256
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte("acct-" + strconv.Itoa(100000+i))
		docs[i] = w9_1435_makeBalanceDoc(int64(i), "benchmark-payload-padding-0123456789")
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.Run("GetFrom", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ntx, err := mgr.nativeJSON.beginPooled("accounts")
			if err != nil {
				b.Fatalf("beginPooled: %v", err)
			}
			for j := 0; j < n; j++ {
				doc, err := ntx.GetFrom("accounts", ids[j])
				if err != nil || len(doc) == 0 {
					_ = ntx.releasePooled()
					b.Fatalf("GetFrom: len=%d err=%v", len(doc), err)
				}
			}
			if err := ntx.releasePooled(); err != nil {
				b.Fatalf("releasePooled: %v", err)
			}
		}
	})

	b.Run("GetFromInto", func(b *testing.B) {
		var buf []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ntx, err := mgr.nativeJSON.beginPooled("accounts")
			if err != nil {
				b.Fatalf("beginPooled: %v", err)
			}
			for j := 0; j < n; j++ {
				doc, err := ntx.GetFromInto("accounts", ids[j], buf[:0])
				if err != nil || len(doc) == 0 {
					_ = ntx.releasePooled()
					b.Fatalf("GetFromInto: len=%d err=%v", len(doc), err)
				}
				buf = doc
			}
			if err := ntx.releasePooled(); err != nil {
				b.Fatalf("releasePooled: %v", err)
			}
		}
	})
}

func BenchmarkW9_5_StageNativeInsert1Row(b *testing.B) {
	_, mgr, _, _ := w9_1435_openNativeManager(b, "items", nil)
	id := []byte("item-00000001")
	doc := w9_1435_makeBalanceDoc(42, "benchmark-insert-payload-0123456789")
	ids := [][]byte{id}
	docs := [][]byte{doc}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ntx, err := mgr.nativeJSON.beginPooled("items")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if err := ntx.InsertBatchInto("items", ids, docs); err != nil {
			_ = ntx.releasePooled()
			b.Fatalf("InsertBatchInto: %v", err)
		}
		if err := ntx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}
