package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

// Compile-time guard: txnStagedWrite MUST stay <= 128 bytes so Go's map
// stores values inline rather than heap-allocating every map element.
const _ = uint(128 - unsafe.Sizeof(txnStagedWrite{}))

func w10_3_openNativeManager(t testing.TB, cols ...string) (*CollectionManager, []*Collection) {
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
	out := make([]*Collection, 0, len(cols))
	for _, name := range cols {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		out = append(out, col)
	}
	return mgr, out
}

func w10_3_makeBalanceDoc(bal int64, note string) []byte {
	return []byte(`{"balance":` + strconv.FormatInt(bal, 10) + `,"note":"` + note + `"}`)
}

func w10_3_decodeBalance(t testing.TB, doc []byte) int64 {
	t.Helper()
	var m struct {
		Balance int64 `json:"balance"`
	}
	if err := json.Unmarshal(doc, &m); err != nil {
		t.Fatalf("unmarshal %q: %v", doc, err)
	}
	return m.Balance
}

func w10_3_addBalance(doc []byte, delta int64) ([]byte, bool, error) {
	if delta == 0 {
		return nil, false, nil
	}
	var m struct {
		Balance int64  `json:"balance"`
		Note    string `json:"note"`
	}
	if err := json.Unmarshal(doc, &m); err != nil {
		return nil, false, err
	}
	return w10_3_makeBalanceDoc(m.Balance+delta, m.Note), true, nil
}

func TestW10_3_KeyVerUint64SlabNoPinAndConcurrentConflictRace(t *testing.T) {
	ctx := context.Background()
	mgr, _ := w10_3_openNativeManager(t, "slab_w10_3")

	// 1. Verify minActiveTxnSeq >= newSeq skips recording new keyVer entries
	//    even when another active transaction exists at >= newSeq.
	{
		txWriter, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("begin txWriter: %v", err)
		}
		if _, err := txWriter.Insert("slab_w10_3", []byte("skip-k1"), w10_3_makeBalanceDoc(1, "skip")); err != nil {
			_ = txWriter.Abort()
			t.Fatalf("insert skip-k1: %v", err)
		}
		cs := getTxnCommitState(mgr)
		// Artificially open a peer registered at startSeq = currentSeq + 10.
		futureSeq := mgr.txnSeq.Load() + 10
		peer := &Transaction{
			manager:     mgr,
			startSeq:    futureSeq,
			commitState: cs,
			collections: map[string]*txnCollectionState{"slab_w10_3": {name: "slab_w10_3"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(peer, futureSeq)

		newSeq := mgr.txnSeq.Add(1) // newSeq <= futureSeq == minActiveTxnSeq(txWriter)
		txWriter.recordCommittedKeysLocked(newSeq)
		if got := cs.totalKeyVer.Load(); got != 0 {
			mgr.unregisterActiveTxn(peer)
			mgr.activeTxnCount.Add(-1)
			_ = txWriter.Abort()
			t.Fatalf("expected minActiveTxnSeq>=newSeq skip to record 0 entries, got %d", got)
		}
		mgr.unregisterActiveTxn(peer)
		mgr.activeTxnCount.Add(-1)
		_ = txWriter.Abort()
	}

	// 2. Verify shard key slab (<= 256 B) and direct clone (> 256 B) never pin
	//    InsertBatch idSlab, and slab is dropped on prune/evict.
	observer, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin observer: %v", err)
	}
	const nRows = 512
	ids := make([][]byte, nRows+2)
	docs := make([][]byte, nRows+2)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("w10-3-row-%06d", i))
		docs[i] = w10_3_makeBalanceDoc(int64(i), "init")
	}
	ids[nRows] = []byte("long-key-" + strings.Repeat("x", 300))
	docs[nRows] = w10_3_makeBalanceDoc(999, "long1")
	ids[nRows+1] = []byte("long-key-" + strings.Repeat("y", 300))
	docs[nRows+1] = w10_3_makeBalanceDoc(1000, "long2")

	writer, err := mgr.BeginTransaction()
	if err != nil {
		_ = observer.Abort()
		t.Fatalf("begin writer: %v", err)
	}
	if err := writer.InsertBatch("slab_w10_3", ids, docs); err != nil {
		_ = writer.Abort()
		_ = observer.Abort()
		t.Fatalf("InsertBatch: %v", err)
	}
	var slabStart, slabEnd uintptr
	writer.mu.Lock()
	writer.collectionState("slab_w10_3").staged.forEachWrite(func(_ string, w txnStagedWrite) bool {
		ptr := uintptr(unsafe.Pointer(unsafe.SliceData(w.docID)))
		end := ptr + uintptr(len(w.docID))
		if slabStart == 0 || ptr < slabStart {
			slabStart = ptr
		}
		if end > slabEnd {
			slabEnd = end
		}
		return true
	})
	writer.mu.Unlock()
	if err := writer.Commit(ctx); err != nil {
		_ = observer.Abort()
		t.Fatalf("Commit: %v", err)
	}

	cs := getTxnCommitState(mgr)
	seen := 0
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		for _, sl := range s.keyVersTbl.slots {
			if sl.tag == 0 || s.keyVersTbl.slotColName(sl) != "slab_w10_3" {
				continue
			}
			if sl.seq == 0 {
				s.mu.Unlock()
				_ = observer.Abort()
				t.Fatalf("zero ver recorded for %q", sl.docKey)
			}
			seen++
			ptr := uintptr(unsafe.Pointer(unsafe.StringData(sl.docKey)))
			if ptr >= slabStart && ptr < slabEnd {
				s.mu.Unlock()
				_ = observer.Abort()
				t.Fatalf("keyVer key %q points inside InsertBatch idSlab [%#x,%#x): ptr=%#x", sl.docKey, slabStart, slabEnd, ptr)
			}
		}
		s.mu.Unlock()
	}
	if seen != len(ids) {
		_ = observer.Abort()
		t.Fatalf("retained keyVer count = %d, want %d", seen, len(ids))
	}

	// Prune everything after observer closes and verify keySlab is released.
	if err := observer.Abort(); err != nil {
		t.Fatalf("abort observer: %v", err)
	}
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		if s.entryCount != 0 || s.keyVersTbl.count != 0 || s.keySlab != nil || s.keySlabOff != 0 {
			s.mu.Unlock()
			t.Fatalf("shard %d not clean after idle reset: entryCount=%d tblCount=%d slabNil=%v off=%d", i, s.entryCount, s.keyVersTbl.count, s.keySlab == nil, s.keySlabOff)
		}
		s.mu.Unlock()
	}

	// 3. Concurrent BeginTransaction + overlapping updates under -race:
	//    every committed increment must be accounted for with zero missed conflicts!
	const hotKeys = 8
	seedTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin seedTx: %v", err)
	}
	for i := 0; i < hotKeys; i++ {
		if _, err := seedTx.Insert("slab_w10_3", []byte(fmt.Sprintf("hot-%d", i)), w10_3_makeBalanceDoc(0, "hot")); err != nil {
			_ = seedTx.Abort()
			t.Fatalf("seed hot-%d: %v", i, err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("commit seedTx: %v", err)
	}

	const workers = 6
	const opsPerWorker = 25
	var committed [hotKeys]atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(wid int) {
			defer wg.Done()
			for op := 0; op < opsPerWorker; op++ {
				kIdx := (wid + op) % hotKeys
				id := []byte(fmt.Sprintf("hot-%d", kIdx))
				for {
					tx, bErr := mgr.BeginTransaction()
					if bErr != nil {
						t.Errorf("BeginTransaction: %v", bErr)
						return
					}
					doc, gErr := tx.Get("slab_w10_3", id)
					if gErr != nil || doc == nil {
						_ = tx.Abort()
						t.Errorf("Get hot-%d: docNil=%v err=%v", kIdx, doc == nil, gErr)
						return
					}
					cur := w10_3_decodeBalance(t, doc)
					if _, rErr := tx.Replace("slab_w10_3", id, w10_3_makeBalanceDoc(cur+1, "hot")); rErr != nil {
						_ = tx.Abort()
						t.Errorf("Replace hot-%d: %v", kIdx, rErr)
						return
					}
					cErr := tx.Commit(ctx)
					if cErr == nil {
						committed[kIdx].Add(1)
						break
					}
					if errors.Is(cErr, ErrTxnConflict) {
						continue
					}
					t.Errorf("Commit hot-%d unexpected err: %v", kIdx, cErr)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	verifyTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("verify begin: %v", err)
	}
	defer func() { _ = verifyTx.Abort() }()
	for i := 0; i < hotKeys; i++ {
		doc, gErr := verifyTx.Get("slab_w10_3", []byte(fmt.Sprintf("hot-%d", i)))
		if gErr != nil || doc == nil {
			t.Fatalf("verify hot-%d: docNil=%v err=%v", i, doc == nil, gErr)
		}
		got := w10_3_decodeBalance(t, doc)
		want := committed[i].Load()
		if got != want {
			t.Fatalf("missed conflict on hot-%d: balance=%d want=%d", i, got, want)
		}
	}
}

func TestW10_3_RecordLockedReadDocZeroAllocAndIsolation(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w10_3_openNativeManager(t, "lrc_w10_3")
	col := cols[0]

	const nRows = 320 // > 4 KiB of ~16 B keys to force slab chunk growth/rollover
	ids := make([][]byte, nRows+1)
	docs := make([][]byte, nRows+1)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("lrc-key-%08d", i))
		docs[i] = w10_3_makeBalanceDoc(int64(i), "orig")
	}
	// Also cover > 256 B key fallback.
	ids[nRows] = []byte("lrc-long-" + strings.Repeat("z", 300))
	docs[nRows] = w10_3_makeBalanceDoc(9999, "long")
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Lock all keys with RowLockModeUpdate.
	for i := range ids {
		acq, lErr := tx.LockKey(ctx, "lrc_w10_3", ids[i], RowLockModeUpdate, false, false)
		if lErr != nil || !acq {
			t.Fatalf("LockKey %d: acq=%v err=%v", i, acq, lErr)
		}
	}

	// Mutate reusable caller idBuf and docBuf immediately after EVERY call to
	// RecordLockedReadDoc to prove zero aliasing against caller buffers!
	idBuf := make([]byte, 0, 350)
	docBuf := make([]byte, 0, 128)
	for i := range ids {
		idBuf = append(idBuf[:0], ids[i]...)
		docBuf = append(docBuf[:0], docs[i]...)
		tx.RecordLockedReadDoc("lrc_w10_3", idBuf, docBuf)
		for j := range idBuf {
			idBuf[j] = '!'
		}
		for j := range docBuf {
			docBuf[j] = '?'
		}
	}

	// Verify every cached key & doc is intact (including across chunk rollover & long key).
	tx.mu.Lock()
	st := tx.collectionState("lrc_w10_3")
	if len(st.lockedReadCache) != len(ids) {
		tx.mu.Unlock()
		t.Fatalf("lockedReadCache len = %d, want %d", len(st.lockedReadCache), len(ids))
	}
	for i := range ids {
		span, ok := st.lockedReadCache[string(ids[i])]
		if !ok {
			tx.mu.Unlock()
			t.Fatalf("missing key %d (%q) in lockedReadCache", i, ids[i])
		}
		if got := st.lockedReadArena[span.start:span.end]; !bytes.Equal(got, docs[i]) {
			tx.mu.Unlock()
			t.Fatalf("cached doc %d corrupted: got %q want %q", i, got, docs[i])
		}
	}
	tx.mu.Unlock()

	// Overwrite an existing key with mutated caller idBuf & new docBuf, then clobber idBuf.
	updatedDoc := w10_3_makeBalanceDoc(7777, "updated")
	idBuf = append(idBuf[:0], ids[0]...)
	docBuf = append(docBuf[:0], updatedDoc...)
	tx.RecordLockedReadDoc("lrc_w10_3", idBuf, docBuf)
	for j := range idBuf {
		idBuf[j] = '#'
	}
	tx.mu.Lock()
	span0, ok0 := st.lockedReadCache[string(ids[0])]
	got0 := append([]byte(nil), st.lockedReadArena[span0.start:span0.end]...)
	tx.mu.Unlock()
	if !ok0 || !bytes.Equal(got0, updatedDoc) {
		t.Fatalf("overwrite existing lockedReadCache key failed: ok=%v got=%q want=%q", ok0, got0, updatedDoc)
	}

	// Verify 0 allocs/op on warm pooled slab (both hit and fresh-insert after clear)!
	// Clear once so lockedReadCache + lockedReadArena + lockedReadKeySlab move to pooled fields.
	tx.mu.Lock()
	tx.clearLockedReadCacheLocked(st)
	tx.mu.Unlock()
	// Warm the slab to 8 KiB so 320 * 16 B = 5120 B fits in a single pooled slab.
	for i := 0; i < nRows; i++ {
		tx.RecordLockedReadDoc("lrc_w10_3", ids[i], docs[i])
	}
	// Verify repeat-hit path is 0 allocs/op.
	hitAllocs := testing.AllocsPerRun(50, func() {
		for i := 0; i < nRows; i++ {
			tx.RecordLockedReadDoc("lrc_w10_3", ids[i], docs[i])
		}
	})
	if hitAllocs != 0 {
		t.Fatalf("RecordLockedReadDoc warm hit allocs = %.1f, want 0", hitAllocs)
	}
	// Verify fresh-insert path after clearLockedReadCacheLocked is ALSO 0 allocs/op!
	insertAllocs := testing.AllocsPerRun(20, func() {
		tx.mu.Lock()
		tx.clearLockedReadCacheLocked(st)
		tx.mu.Unlock()
		for i := 0; i < nRows; i++ {
			tx.RecordLockedReadDoc("lrc_w10_3", ids[i], docs[i])
		}
	})
	if insertAllocs != 0 {
		t.Fatalf("RecordLockedReadDoc warm pooled insert allocs = %.1f, want 0", insertAllocs)
	}
}

func TestW10_3_StageReadCommittedRebaseBatchIndexedSemantics(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w10_3_openNativeManager(t, "rb_w10_3")
	col := cols[0]

	const nRows = 16
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("acct-%03d", i))
		docs[i] = w10_3_makeBalanceDoc(100, "base")
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// 1. Fast path + slow path commit rebase + noop rebase + onCommitCleanup called EXACTLY once.
	t.Run("commit_rebase_noop_and_cleanup_once", func(t *testing.T) {
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		var cleanups atomic.Int32
		deltas := make([]int64, nRows)
		for i := 0; i < nRows; i++ {
			if i%4 == 0 {
				deltas[i] = 0 // noop rebase
			} else {
				deltas[i] = int64(i + 1)
			}
		}
		fn := func(idx int, doc []byte) ([]byte, bool, error) {
			return w10_3_addBalance(doc, deltas[idx])
		}
		matched, err := tx1.StageReadCommittedRebaseBatchIndexed("rb_w10_3", ids, fn, fn, func() {
			cleanups.Add(1)
		})
		if err != nil || matched != nRows {
			_ = tx1.Abort()
			t.Fatalf("stage tx1: matched=%d err=%v", matched, err)
		}
		// Verify zero entries in st.rebases map (all stored inline on txnStagedWrite).
		tx1.mu.Lock()
		st1 := tx1.collectionState("rb_w10_3")
		if len(st1.rebases) != 0 || st1.indexedRebaseCount != nRows {
			tx1.mu.Unlock()
			_ = tx1.Abort()
			t.Fatalf("expected inline indexed rebases: len(rebases)=%d indexedCount=%d", len(st1.rebases), st1.indexedRebaseCount)
		}
		tx1.mu.Unlock()

		// Concurrent tx2 updates even rows so half take slow path and half take fast path.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("begin tx2: %v", err)
		}
		for i := 0; i < nRows; i += 2 {
			if _, err := tx2.Replace("rb_w10_3", ids[i], w10_3_makeBalanceDoc(150, "tx2")); err != nil {
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("tx2 replace %d: %v", i, err)
			}
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx2 commit: %v", err)
		}

		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 commit: %v", err)
		}
		if got := cleanups.Load(); got != 1 {
			t.Fatalf("onCommitCleanup calls after Commit = %d, want 1", got)
		}
		// Verify final balances.
		rtx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("begin rtx: %v", err)
		}
		defer func() { _ = rtx.Abort() }()
		for i := 0; i < nRows; i++ {
			doc, gErr := rtx.Get("rb_w10_3", ids[i])
			if gErr != nil || doc == nil {
				t.Fatalf("get %d: docNil=%v err=%v", i, doc == nil, gErr)
			}
			want := int64(100) + deltas[i]
			if i%2 == 0 {
				want = int64(150) + deltas[i]
			}
			if got := w10_3_decodeBalance(t, doc); got != want {
				t.Fatalf("row %d balance = %d, want %d", i, got, want)
			}
		}
	})

	// 2. Overwrite by subsequent Put/Delete, chaining, savepoint rollback, Abort idempotency.
	t.Run("overwrite_chaining_savepoint_and_abort_cleanup", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		var clean1, clean2, cleanEmpty atomic.Int32
		fn1 := func(idx int, doc []byte) ([]byte, bool, error) {
			return w10_3_addBalance(doc, 10)
		}
		fn2 := func(idx int, doc []byte) ([]byte, bool, error) {
			return w10_3_addBalance(doc, 20)
		}
		// Empty match invokes cleanup immediately.
		m0, err := tx.StageReadCommittedRebaseBatchIndexed("rb_w10_3", [][]byte{[]byte("does-not-exist")}, fn1, fn1, func() {
			cleanEmpty.Add(1)
		})
		if err != nil || m0 != 0 {
			_ = tx.Abort()
			t.Fatalf("empty stage: m0=%d err=%v", m0, err)
		}
		if got := cleanEmpty.Load(); got != 1 {
			_ = tx.Abort()
			t.Fatalf("empty stage cleanup calls = %d, want 1", got)
		}

		// Batch 1 before savepoint.
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("rb_w10_3", ids[:4], fn1, fn1, func() {
			clean1.Add(1)
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage batch 1: %v", err)
		}
		// Overwrite ids[0] with Replace and ids[1] with Delete.
		if _, err := tx.Replace("rb_w10_3", ids[0], w10_3_makeBalanceDoc(999, "overwrite")); err != nil {
			_ = tx.Abort()
			t.Fatalf("Replace overwrite: %v", err)
		}
		if _, err := tx.Delete("rb_w10_3", ids[1]); err != nil {
			_ = tx.Abort()
			t.Fatalf("Delete overwrite: %v", err)
		}
		tx.mu.Lock()
		if got := tx.collectionState("rb_w10_3").indexedRebaseCount; got != 2 {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("indexedRebaseCount after overwrite = %d, want 2", got)
		}
		tx.mu.Unlock()

		if err := tx.Savepoint("sp1"); err != nil {
			_ = tx.Abort()
			t.Fatalf("Savepoint: %v", err)
		}

		// Batch 2 after savepoint: chains onto ids[2] and adds ids[4].
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("rb_w10_3", [][]byte{ids[2], ids[4]}, fn2, fn2, func() {
			clean2.Add(1)
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage batch 2: %v", err)
		}

		// RollbackToSavepoint evicts batch 2 -> clean2 called ONCE, clean1 NOT yet called!
		if err := tx.RollbackToSavepoint("sp1"); err != nil {
			_ = tx.Abort()
			t.Fatalf("RollbackToSavepoint: %v", err)
		}
		if clean2.Load() != 1 || clean1.Load() != 0 {
			_ = tx.Abort()
			t.Fatalf("after RollbackToSavepoint: clean1=%d clean2=%d want (0, 1)", clean1.Load(), clean2.Load())
		}

		// Abort twice -> clean1 called EXACTLY ONCE, clean2 still 1!
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort 1: %v", err)
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort 2: %v", err)
		}
		if clean1.Load() != 1 || clean2.Load() != 1 {
			t.Fatalf("after Abort x2: clean1=%d clean2=%d want (1, 1)", clean1.Load(), clean2.Load())
		}
	})

	// 3. Chained indexed + indexed rebase resolves both deltas on concurrent commit conflict.
	t.Run("chained_indexed_commit_conflict", func(t *testing.T) {
		targetID := ids[5]
		rtx0, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("begin rtx0: %v", err)
		}
		baseDoc, _ := rtx0.Get("rb_w10_3", targetID)
		baseBal := w10_3_decodeBalance(t, baseDoc)
		_ = rtx0.Abort()

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		var c1, c2 atomic.Int32
		fn1 := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 7) }
		fn2 := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 13) }
		if _, err := tx1.StageReadCommittedRebaseBatchIndexed("rb_w10_3", [][]byte{targetID}, fn1, fn1, func() { c1.Add(1) }); err != nil {
			_ = tx1.Abort()
			t.Fatalf("stage 1: %v", err)
		}
		if _, err := tx1.StageReadCommittedRebaseBatchIndexed("rb_w10_3", [][]byte{targetID}, fn2, fn2, func() { c2.Add(1) }); err != nil {
			_ = tx1.Abort()
			t.Fatalf("stage 2: %v", err)
		}

		// Concurrent tx2 adds +100.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("begin tx2: %v", err)
		}
		if _, err := tx2.Replace("rb_w10_3", targetID, w10_3_makeBalanceDoc(baseBal+100, "tx2")); err != nil {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("tx2 replace: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx2 commit: %v", err)
		}

		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 commit: %v", err)
		}
		if c1.Load() != 1 || c2.Load() != 1 {
			t.Fatalf("chained cleanups = (%d, %d), want (1, 1)", c1.Load(), c2.Load())
		}
		rtx1, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("begin rtx1: %v", err)
		}
		defer func() { _ = rtx1.Abort() }()
		gotDoc, _ := rtx1.Get("rb_w10_3", targetID)
		if got := w10_3_decodeBalance(t, gotDoc); got != baseBal+100+7+13 {
			t.Fatalf("chained balance = %d, want %d", got, baseBal+120)
		}
	})

	// 4. Retryable commit conflict (in-flight rebaseWaitCh) invokes onCommitCleanup
	//    before waiting/retrying, and again after commitFn runs on the retry attempt.
	t.Run("retryable_conflict_cleanup_before_wait_and_after_retry", func(t *testing.T) {
		targetID := ids[6]
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		var cleanups atomic.Int32
		var commitCalls atomic.Int32
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
			return w10_3_addBalance(doc, 5)
		}
		commitFn := func(idx int, doc []byte) ([]byte, bool, error) {
			commitCalls.Add(1)
			return w10_3_addBalance(doc, 5)
		}
		if _, err := tx1.StageReadCommittedRebaseBatchIndexed("rb_w10_3", [][]byte{targetID}, applyFn, commitFn, func() {
			cleanups.Add(1)
		}); err != nil {
			_ = tx1.Abort()
			t.Fatalf("stage tx1: %v", err)
		}

		// Concurrent tx2 modifies targetID so tx1's retry must take slow-path commitFn.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("begin tx2: %v", err)
		}
		curDoc, _ := tx2.Get("rb_w10_3", targetID)
		curBal := w10_3_decodeBalance(t, curDoc)
		if _, err := tx2.Replace("rb_w10_3", targetID, w10_3_makeBalanceDoc(curBal+50, "tx2-retry")); err != nil {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("tx2 replace: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx2 commit: %v", err)
		}

		// Inject a synthetic in-flight slot on targetID so attempt 1 hits rebaseWaitCh != nil.
		cs := getTxnCommitState(mgr)
		k := txnKeyID{collection: "rb_w10_3", docID: string(targetID)}
		s := &cs.shards[txnKeyShardIndex(k.collection, k.docID)]
		slot := &txnInFlightSlot{}
		s.mu.Lock()
		s.inFlight.set(k.collection, k.docID, slot)
		s.mu.Unlock()

		commitErrCh := make(chan error, 1)
		go func() {
			commitErrCh <- tx1.Commit(ctx)
		}()

		// Wait until attempt 1 has triggered cleanup before waiting on slot.
		for cleanups.Load() == 0 {
			// Spin-yield briefly while commit enters wait.
			select {
			case err := <-commitErrCh:
				t.Fatalf("tx1 finished before slot released: %v", err)
			default:
			}
		}
		// Release the in-flight slot so attempt 2 proceeds and invokes commitFn.
		s.mu.Lock()
		s.inFlight.del(k.collection, k.docID)
		s.mu.Unlock()
		slot.close()

		if err := <-commitErrCh; err != nil {
			t.Fatalf("tx1 commit after retry: %v", err)
		}
		if got := commitCalls.Load(); got != 1 {
			t.Fatalf("commitFn calls = %d, want 1", got)
		}
		if got := cleanups.Load(); got != 2 {
			t.Fatalf("onCommitCleanup calls across retry+commit = %d, want 2", got)
		}
		rtx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("begin verify: %v", err)
		}
		defer func() { _ = rtx.Abort() }()
		gotDoc, _ := rtx.Get("rb_w10_3", targetID)
		if got := w10_3_decodeBalance(t, gotDoc); got != curBal+55 {
			t.Fatalf("balance after retry = %d, want %d", got, curBal+55)
		}
	})

	// 5. Concurrent RC contention parity across multiple workers using indexed rebase.
	t.Run("concurrent_rc_contention_parity", func(t *testing.T) {
		hotIDs := ids[8:12]
		initTx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("begin initTx: %v", err)
		}
		for _, id := range hotIDs {
			if _, err := initTx.Replace("rb_w10_3", id, w10_3_makeBalanceDoc(0, "rc")); err != nil {
				_ = initTx.Abort()
				t.Fatalf("reset hot: %v", err)
			}
		}
		if err := initTx.Commit(ctx); err != nil {
			t.Fatalf("commit initTx: %v", err)
		}

		const workers = 6
		const rounds = 20
		var totalCleanups atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for r := 0; r < rounds; r++ {
					tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if bErr != nil {
						t.Errorf("begin: %v", bErr)
						return
					}
					fn := func(idx int, doc []byte) ([]byte, bool, error) {
						return w10_3_addBalance(doc, 1)
					}
					if _, sErr := tx.StageReadCommittedRebaseBatchIndexed("rb_w10_3", hotIDs, fn, fn, func() {
						totalCleanups.Add(1)
					}); sErr != nil {
						_ = tx.Abort()
						t.Errorf("stage: %v", sErr)
						return
					}
					if cErr := tx.Commit(ctx); cErr != nil {
						t.Errorf("commit: %v", cErr)
						return
					}
				}
			}()
		}
		wg.Wait()

		if totalCleanups.Load() < workers*rounds {
			t.Fatalf("cleanups = %d, want >= %d", totalCleanups.Load(), workers*rounds)
		}
		rtx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("begin verify: %v", err)
		}
		defer func() { _ = rtx.Abort() }()
		for i, id := range hotIDs {
			doc, gErr := rtx.Get("rb_w10_3", id)
			if gErr != nil || doc == nil {
				t.Fatalf("get hot %d: docNil=%v err=%v", i, doc == nil, gErr)
			}
			if got := w10_3_decodeBalance(t, doc); got != workers*rounds {
				t.Fatalf("hot %d balance = %d, want %d", i, got, workers*rounds)
			}
		}
	})
}

func TestW10_3_OnCommitCleanupRunsOutsideLocksNoDeadlock(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w10_3_openNativeManager(t, "cleanup_main", "cleanup_side")
	mainCol := cols[0]

	ids := [][]byte{[]byte("row-0"), []byte("row-1"), []byte("row-2"), []byte("row-3")}
	docs := [][]byte{
		w10_3_makeBalanceDoc(100, "r0"),
		w10_3_makeBalanceDoc(100, "r1"),
		w10_3_makeBalanceDoc(100, "r2"),
		w10_3_makeBalanceDoc(100, "r3"),
	}
	if _, err := mainCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("seed mainCol: %v", err)
	}

	var markerSeq atomic.Int64
	runNestedTx := func(tag string) {
		n := markerSeq.Add(1)
		sideTx, err := mgr.BeginTransaction()
		if err != nil {
			t.Errorf("nested BeginTransaction(%s): %v", tag, err)
			return
		}
		markerID := []byte(fmt.Sprintf("%s-%d", tag, n))
		if _, err := sideTx.Insert("cleanup_side", markerID, w10_3_makeBalanceDoc(n, tag)); err != nil {
			_ = sideTx.Abort()
			t.Errorf("nested Insert(%s): %v", tag, err)
			return
		}
		// Validate acquires m.txnCommitMu exclusively; Commit also acquires m.txnCommitMu.
		if err := sideTx.Validate(ctx); err != nil {
			_ = sideTx.Abort()
			t.Errorf("nested Validate(%s): %v", tag, err)
			return
		}
		if err := sideTx.Commit(ctx); err != nil {
			t.Errorf("nested Commit(%s): %v", tag, err)
		}
	}

	// 1. Normal commit
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin normal: %v", err)
		}
		fn := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 1) }
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[:1], fn, fn, func() {
			runNestedTx("normal-commit")
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage normal: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit normal: %v", err)
		}
	}

	// 2. No-mutation commit (noop rebase -> !published path)
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin noop: %v", err)
		}
		fn := func(idx int, doc []byte) ([]byte, bool, error) { return nil, false, nil }
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[1:2], fn, fn, func() {
			runNestedTx("noop-commit")
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage noop: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit noop: %v", err)
		}
	}

	// 3. Commit error path (slow-path commitFn returns error)
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin err: %v", err)
		}
		sentinelErr := errors.New("w10_3_cleanup_commit_err")
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 2) }
		commitFn := func(idx int, doc []byte) ([]byte, bool, error) { return nil, false, sentinelErr }
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[2:3], applyFn, commitFn, func() {
			runNestedTx("err-commit")
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage err: %v", err)
		}
		// Trigger slow path via concurrent update on ids[2].
		tx2, err := mgr.BeginTransaction()
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("begin tx2: %v", err)
		}
		if _, err := tx2.Replace("cleanup_main", ids[2], w10_3_makeBalanceDoc(200, "r2-conc")); err != nil {
			_ = tx2.Abort()
			_ = tx.Abort()
			t.Fatalf("replace tx2: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx.Abort()
			t.Fatalf("commit tx2: %v", err)
		}
		if err := tx.Commit(ctx); !errors.Is(err, sentinelErr) {
			t.Fatalf("commit err = %v, want %v", err, sentinelErr)
		}
	}

	// 4. Validate() path (holds m.txnCommitMu exclusively during validation)
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin validate: %v", err)
		}
		fn := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 3) }
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[3:4], fn, fn, func() {
			runNestedTx("validate")
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage validate: %v", err)
		}
		if err := tx.Validate(ctx); err != nil {
			_ = tx.Abort()
			t.Fatalf("Validate: %v", err)
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort after Validate: %v", err)
		}
	}

	// 5. RollbackToSavepoint with > 4 saved & > 4 evicted batches (O(N+M) map path) + Abort
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin sp: %v", err)
		}
		fn := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 1) }
		var evictedOrder []int
		var savedCleaned atomic.Int32
		for i := 0; i < 6; i++ {
			if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[:1], fn, fn, func() {
				savedCleaned.Add(1)
				runNestedTx("sp-saved-abort")
			}); err != nil {
				_ = tx.Abort()
				t.Fatalf("stage saved %d: %v", i, err)
			}
		}
		if err := tx.Savepoint("sp_many"); err != nil {
			_ = tx.Abort()
			t.Fatalf("Savepoint: %v", err)
		}
		for i := 0; i < 6; i++ {
			evIdx := i
			if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[1:2], fn, fn, func() {
				evictedOrder = append(evictedOrder, evIdx)
				runNestedTx("sp-evicted")
			}); err != nil {
				_ = tx.Abort()
				t.Fatalf("stage evicted %d: %v", i, err)
			}
		}
		if err := tx.RollbackToSavepoint("sp_many"); err != nil {
			_ = tx.Abort()
			t.Fatalf("RollbackToSavepoint: %v", err)
		}
		if savedCleaned.Load() != 0 {
			_ = tx.Abort()
			t.Fatalf("saved batches cleaned prematurely on savepoint rollback: %d", savedCleaned.Load())
		}
		if len(evictedOrder) != 6 {
			_ = tx.Abort()
			t.Fatalf("evicted count = %d, want 6", len(evictedOrder))
		}
		for i, got := range evictedOrder {
			if got != i {
				_ = tx.Abort()
				t.Fatalf("eviction order[%d] = %d, want %d (full=%v)", i, got, i, evictedOrder)
			}
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort sp tx: %v", err)
		}
		if savedCleaned.Load() != 6 {
			t.Fatalf("saved batches cleaned on Abort = %d, want 6", savedCleaned.Load())
		}
	}

	// Verify all nested side-commits succeeded (4 + 6 + 6 = 16 markers).
	if got := markerSeq.Load(); got != 16 {
		t.Fatalf("nested side commits = %d, want 16", got)
	}

	// 6. Panic inside Validate() rebase callback must unlock m.txnCommitMu and tx.mu
	//    and run onCommitCleanup outside locks so subsequent transactions never deadlock.
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin panic-validate: %v", err)
		}
		applyFn := func(idx int, doc []byte) ([]byte, bool, error) { return w10_3_addBalance(doc, 1) }
		panicCommitFn := func(idx int, doc []byte) ([]byte, bool, error) {
			panic("w10_3_validate_rebase_panic")
		}
		var panicCleanupRan atomic.Int32
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[:1], applyFn, panicCommitFn, func() {
			panicCleanupRan.Add(1)
			runNestedTx("validate-panic-cleanup")
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage panic-validate: %v", err)
		}
		// Trigger slow path on ids[0].
		txConc, err := mgr.BeginTransaction()
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("begin txConc: %v", err)
		}
		if _, err := txConc.Replace("cleanup_main", ids[0], w10_3_makeBalanceDoc(333, "r0-panic")); err != nil {
			_ = txConc.Abort()
			_ = tx.Abort()
			t.Fatalf("replace txConc: %v", err)
		}
		if err := txConc.Commit(ctx); err != nil {
			_ = tx.Abort()
			t.Fatalf("commit txConc: %v", err)
		}

		var caught any
		func() {
			defer func() {
				caught = recover()
			}()
			_ = tx.Validate(ctx)
		}()
		if caught != "w10_3_validate_rebase_panic" {
			_ = tx.Abort()
			t.Fatalf("expected panic from Validate, got %v", caught)
		}
		if panicCleanupRan.Load() != 1 {
			_ = tx.Abort()
			t.Fatalf("expected onCommitCleanup to run once after Validate panic, got %d", panicCleanupRan.Load())
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort after Validate panic: %v", err)
		}
		// Prove m.txnCommitMu is completely unlocked by committing a follow-up tx.
		runNestedTx("post-validate-panic")
	}

	// 7. Panicking cleanup callback must NOT cause an enclosing defer to re-execute
	//    earlier callbacks that already ran.
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin panic-cleanup: %v", err)
		}
		fn := func(idx int, doc []byte) ([]byte, bool, error) { return nil, false, nil }
		var firstRuns, secondRuns atomic.Int32
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[:1], fn, fn, func() {
			firstRuns.Add(1)
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage first: %v", err)
		}
		if _, err := tx.StageReadCommittedRebaseBatchIndexed("cleanup_main", ids[1:2], fn, fn, func() {
			secondRuns.Add(1)
			panic("w10_3_cleanup_panic")
		}); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage second: %v", err)
		}
		var caught any
		func() {
			defer func() {
				caught = recover()
			}()
			_ = tx.Commit(ctx)
		}()
		if caught != "w10_3_cleanup_panic" {
			t.Fatalf("expected cleanup panic, got %v", caught)
		}
		if firstRuns.Load() != 1 || secondRuns.Load() != 1 {
			t.Fatalf("panicking cleanup re-ran callbacks: first=%d second=%d want (1, 1)", firstRuns.Load(), secondRuns.Load())
		}
	}
}

func TestW10_3_RebaseWatchStartedBeforeChangeStreamLockPreservesLivePreImage(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w10_3_openNativeManager(t, "cs_race_w10_3")
	col := cols[0]

	id := []byte("acct-race")
	if _, err := col.InsertBatch([][]byte{id}, [][]byte{w10_3_makeBalanceDoc(100, "orig")}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	fn := func(idx int, doc []byte) ([]byte, bool, error) {
		return w10_3_addBalance(doc, 5)
	}
	var cleanups atomic.Int32
	if _, err := tx1.StageReadCommittedRebaseBatchIndexed("cs_race_w10_3", [][]byte{id}, fn, fn, func() {
		cleanups.Add(1)
	}); err != nil {
		_ = tx1.Abort()
		t.Fatalf("stage tx1: %v", err)
	}

	// Concurrent tx2 modifies the key so tx1 must rebase at commit time against liveDoc={250, "concurrent"}.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("begin tx2: %v", err)
	}
	livePreImage := w10_3_makeBalanceDoc(250, "concurrent")
	if _, err := tx2.Replace("cs_race_w10_3", id, livePreImage); err != nil {
		_ = tx2.Abort()
		_ = tx1.Abort()
		t.Fatalf("tx2 replace: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx2 commit: %v", err)
	}

	// Register a Watch() INSIDE beforeNativeCommit (strictly after rebase resolution
	// skipped out.oldDoc because !changeStreamEnabled, and before enterChangeStreamCommit).
	var (
		watchStream *ChangeStream
		watchErr    error
		hookCalls   atomic.Int32
	)
	tx1.setBeforeNativeCommit(func() {
		if hookCalls.Add(1) == 1 {
			watchStream, watchErr = mgr.Watch(ctx, WatchOptions{
				Collection:   "cs_race_w10_3",
				FullDocument: "updateLookup",
			})
		}
	})

	if err := tx1.Commit(ctx); err != nil {
		if watchStream != nil {
			_ = watchStream.Close()
		}
		t.Fatalf("tx1 commit: %v", err)
	}
	if watchErr != nil || watchStream == nil {
		t.Fatalf("Watch inside beforeNativeCommit failed: stream=%v err=%v", watchStream, watchErr)
	}
	defer func() { _ = watchStream.Close() }()

	if got := hookCalls.Load(); got != 2 {
		t.Fatalf("expected 2 commit attempts (retry to capture live pre-image), got %d", got)
	}
	if got := cleanups.Load(); got != 2 {
		t.Fatalf("expected 2 onCommitCleanup calls across retry+commit, got %d", got)
	}

	ev, err := watchStream.Next(ctx)
	if err != nil {
		t.Fatalf("watchStream.Next: %v", err)
	}
	if ev.OperationType != ChangeOpUpdate {
		t.Fatalf("event op = %q, want %q", ev.OperationType, ChangeOpUpdate)
	}
	if !bytes.Equal(ev.PriorDocument, livePreImage) {
		t.Fatalf("change event PriorDocument = %q, want live rebased pre-image %q (stale baseline leaked!)", ev.PriorDocument, livePreImage)
	}
	wantFull := w10_3_makeBalanceDoc(255, "concurrent")
	if !bytes.Equal(ev.FullDocument, wantFull) {
		t.Fatalf("change event FullDocument = %q, want %q", ev.FullDocument, wantFull)
	}

	// 2. Verify an ordinary Replace staged while tx.mu is unlocked during retryForOldDoc
	//    cleanup is NOT dropped by a stale cached nativePrep.
	extraID := []byte("acct-extra")
	if _, err := col.InsertBatch([][]byte{extraID}, [][]byte{w10_3_makeBalanceDoc(10, "extra-orig")}); err != nil {
		t.Fatalf("seed extra: %v", err)
	}
	// Stop the first watcher so attempt 1 of tx3 runs with !changeStreamEnabled.
	if err := watchStream.Close(); err != nil {
		t.Fatalf("close watchStream: %v", err)
	}

	tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	extraUpdated := w10_3_makeBalanceDoc(777, "extra-updated-during-cleanup")
	var tx3Cleanups atomic.Int32
	if _, err := tx3.StageReadCommittedRebaseBatchIndexed("cs_race_w10_3", [][]byte{id}, fn, fn, func() {
		if tx3Cleanups.Add(1) == 1 {
			// tx.mu is unlocked during retryForOldDoc cleanup; stage an ordinary Replace on tx3!
			if ok, rErr := tx3.Replace("cs_race_w10_3", extraID, extraUpdated); rErr != nil || !ok {
				t.Errorf("tx3.Replace during unlocked cleanup failed: ok=%v err=%v", ok, rErr)
			}
		}
	}); err != nil {
		_ = tx3.Abort()
		t.Fatalf("stage tx3: %v", err)
	}
	// Concurrent tx4 modifies id so tx3 takes slow path and retries on Watch().
	tx4, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx3.Abort()
		t.Fatalf("begin tx4: %v", err)
	}
	if _, err := tx4.Replace("cs_race_w10_3", id, w10_3_makeBalanceDoc(300, "tx4")); err != nil {
		_ = tx4.Abort()
		_ = tx3.Abort()
		t.Fatalf("tx4 replace: %v", err)
	}
	if err := tx4.Commit(ctx); err != nil {
		_ = tx3.Abort()
		t.Fatalf("tx4 commit: %v", err)
	}

	var (
		watchStream2 *ChangeStream
		watchErr2    error
		hookCalls2   atomic.Int32
	)
	tx3.setBeforeNativeCommit(func() {
		if hookCalls2.Add(1) == 1 {
			watchStream2, watchErr2 = mgr.Watch(ctx, WatchOptions{
				Collection:   "cs_race_w10_3",
				FullDocument: "updateLookup",
			})
		}
	})

	if err := tx3.Commit(ctx); err != nil {
		if watchStream2 != nil {
			_ = watchStream2.Close()
		}
		t.Fatalf("tx3 commit: %v", err)
	}
	if watchErr2 != nil || watchStream2 == nil {
		t.Fatalf("Watch2 failed: stream=%v err=%v", watchStream2, watchErr2)
	}
	defer func() { _ = watchStream2.Close() }()

	if hookCalls2.Load() != 2 {
		t.Fatalf("tx3 expected 2 commit attempts, got %d", hookCalls2.Load())
	}
	rtx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin verify tx3: %v", err)
	}
	defer func() { _ = rtx.Abort() }()
	gotRace, gErr := rtx.Get("cs_race_w10_3", id)
	if gErr != nil || w10_3_decodeBalance(t, gotRace) != 305 {
		t.Fatalf("tx3 rebased doc = %q (err=%v), want balance 305", gotRace, gErr)
	}
	gotExtra, gErr := rtx.Get("cs_race_w10_3", extraID)
	if gErr != nil || !bytes.Equal(gotExtra, extraUpdated) {
		t.Fatalf("ordinary Replace staged during unlocked cleanup was lost: got %q (err=%v) want %q", gotExtra, gErr, extraUpdated)
	}
}

func TestW10_3_PrepareNativeCommitPrepPoolZeroLeak(t *testing.T) {
	// 1. Multi-col linear bound scan (<= 8 cols), zero stale slice bleed across
	//    pooled cycles, and oversized slice (> 4096) drop.
	c1 := &txnCollectionState{name: "c1", hasWrites: true}
	c1.staged.setWriteString("k2", txnStagedWrite{op: txnOpPut, docID: []byte("k2"), document: []byte(`{"a":2}`)})
	c1.staged.setWriteString("k1", txnStagedWrite{op: txnOpPut, docID: []byte("k1"), document: []byte(`{"a":1}`)})
	c1.staged.captureBaselineString("k1", txnSnapBaseline{existed: false})
	c1.staged.captureBaselineString("k2", txnSnapBaseline{existed: true})
	c2 := &txnCollectionState{name: "c2", hasWrites: true}
	c2.staged.setWriteString("d1", txnStagedWrite{op: txnOpDelete, docID: []byte("d1")})
	c2.staged.captureBaselineString("d1", txnSnapBaseline{existed: true})
	txA := &Transaction{
		collections: map[string]*txnCollectionState{
			"c1": c1,
			"c2": c2,
		},
	}

	prepA := txA.prepareNativeCommitLocked()
	if prepA.boundCols != nil {
		t.Fatalf("expected linear scan (boundCols==nil) for 2 collections, got non-nil map")
	}
	if !prepA.hasBoundCol("c1") || !prepA.hasBoundCol("c2") || prepA.hasBoundCol("c3") {
		t.Fatalf("hasBoundCol mismatch on linear path")
	}
	if len(prepA.batches) != 2 || len(prepA.batches[0].insertIDs) != 1 || len(prepA.batches[0].replaceIDs) != 1 || len(prepA.batches[1].deleteIDs) != 1 {
		t.Fatalf("unexpected batches for txA: %+v", prepA.batches)
	}
	releaseNativeCommitPrep(prepA)

	// Reuse pooled prep for a smaller 1-collection transaction and confirm zero bleed.
	onlyCol := &txnCollectionState{name: "only", hasWrites: true}
	onlyCol.staged.setWriteString("x", txnStagedWrite{op: txnOpPut, docID: []byte("x"), document: []byte(`{"x":1}`)})
	onlyCol.staged.captureBaselineString("x", txnSnapBaseline{existed: false})
	txB := &Transaction{
		collections: map[string]*txnCollectionState{
			"only": onlyCol,
		},
	}
	prepB := txB.prepareNativeCommitLocked()
	if len(prepB.batches) != 1 || prepB.batches[0].colName != "only" || len(prepB.batches[0].insertIDs) != 1 || len(prepB.batches[0].replaceIDs) != 0 || len(prepB.batches[0].deleteIDs) != 0 {
		t.Fatalf("stale bleed in pooled prepB: %+v", prepB.batches)
	}
	releaseNativeCommitPrep(prepB)

	// 2. > 8 collections uses map lookup cleanly.
	txMany := &Transaction{collections: make(map[string]*txnCollectionState, 10)}
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("col-%02d", i)
		sc := &txnCollectionState{name: name, hasWrites: true}
		sc.staged.setWriteString("k", txnStagedWrite{op: txnOpPut, docID: []byte("k"), document: []byte(`{}`)})
		sc.staged.captureBaselineString("k", txnSnapBaseline{existed: false})
		txMany.collections[name] = sc
	}
	prepMany := txMany.prepareNativeCommitLocked()
	if prepMany.boundCols == nil || len(prepMany.boundCols) != 10 {
		t.Fatalf("expected map boundCols for 10 collections, got %v", prepMany.boundCols)
	}
	if !prepMany.hasBoundCol("col-09") || prepMany.hasBoundCol("col-99") {
		t.Fatalf("hasBoundCol mismatch on map path")
	}
	releaseNativeCommitPrep(prepMany)

	// 3. Oversized slices (> txnNativeCommitPrepPoolMaxCap) are dropped on release.
	bigPrep := getNativeCommitPrep()
	oversizedCap := txnNativeCommitPrepPoolMaxCap + 100
	bigPrep.sortedItems = make([]txnStagedSortItem, oversizedCap)
	bigPrep.pendingLiveItems = make([]txnPendingLiveReadItem, oversizedCap)
	bigPrep.pendingLiveIDs = make([][]byte, oversizedCap)
	bigPrep.pendingLiveIDs[0] = []byte("leak-check")
	bigPrep.batches = []txnNativeColBatch{
		{
			colName:    "big",
			insertIDs:  make([][]byte, oversizedCap),
			insertDocs: make([][]byte, oversizedCap),
		},
	}
	releaseNativeCommitPrep(bigPrep)
	if bigPrep.sortedItems != nil {
		t.Fatalf("expected oversized sortedItems to be dropped on release, got cap=%d", cap(bigPrep.sortedItems))
	}
	if bigPrep.pendingLiveItems != nil || bigPrep.pendingLiveIDs != nil {
		t.Fatalf("expected oversized pendingLive slices dropped on release, got caps=(%d,%d)", cap(bigPrep.pendingLiveItems), cap(bigPrep.pendingLiveIDs))
	}
	// Also verify normal-sized pendingLive slices are zeroed and truncated on resetHookState().
	normPrep := getNativeCommitPrep()
	normPrep.pendingLiveItems = append(normPrep.pendingLiveItems[:0], txnPendingLiveReadItem{docKey: "k", docID: []byte("k")})
	normPrep.pendingLiveIDs = append(normPrep.pendingLiveIDs[:0], []byte("k"))
	normPrep.resetHookState()
	if len(normPrep.pendingLiveItems) != 0 || len(normPrep.pendingLiveIDs) != 0 {
		t.Fatalf("expected pendingLive slices truncated to 0, got (%d,%d)", len(normPrep.pendingLiveItems), len(normPrep.pendingLiveIDs))
	}
	if cap(normPrep.pendingLiveItems) > 0 && normPrep.pendingLiveItems[:1][0].docKey != "" {
		t.Fatalf("expected pendingLiveItems backing slot cleared")
	}
	if cap(normPrep.pendingLiveIDs) > 0 && normPrep.pendingLiveIDs[:1][0] != nil {
		t.Fatalf("expected pendingLiveIDs backing slot cleared")
	}
	releaseNativeCommitPrep(normPrep)
	if cap(bigPrep.batches) > 0 {
		b0 := bigPrep.batches[:1][0]
		if b0.insertIDs != nil || b0.insertDocs != nil {
			t.Fatalf("expected oversized batch slices to be dropped on release, got caps=(%d,%d)", cap(b0.insertIDs), cap(b0.insertDocs))
		}
	}

	// 3b. Multi-collection descending write counts (col1=64 keys, col2=4 keys):
	//     verify prep.sortedItems is reset cleanly (and strictly sorted fast-path
	//     avoids even allocating sortedItems with 0 sort comparisons).
	{
		largeSt := &txnCollectionState{name: "a_large", hasWrites: true}
		for i := 0; i < 64; i++ {
			k := fmt.Sprintf("large-key-%03d", i)
			largeSt.staged.setWriteString(k, txnStagedWrite{op: txnOpPut, docID: []byte(k), document: []byte(`{"n":1}`)})
			largeSt.staged.captureBaselineString(k, txnSnapBaseline{existed: false})
		}
		smallSt := &txnCollectionState{name: "b_small", hasWrites: true}
		for i := 0; i < 4; i++ {
			k := fmt.Sprintf("small-key-%03d", i)
			smallSt.staged.setWriteString(k, txnStagedWrite{op: txnOpPut, docID: []byte(k), document: []byte(`{"n":2}`)})
			smallSt.staged.captureBaselineString(k, txnSnapBaseline{existed: false})
		}
		txDesc := &Transaction{
			collections: map[string]*txnCollectionState{
				"a_large": largeSt,
				"b_small": smallSt,
			},
		}
		prepDesc := txDesc.prepareNativeCommitLocked()
		if len(prepDesc.batches) != 2 || len(prepDesc.batches[0].insertIDs) != 64 || len(prepDesc.batches[1].insertIDs) != 4 {
			releaseNativeCommitPrep(prepDesc)
			t.Fatalf("unexpected descending batches: %+v", prepDesc.batches)
		}
		if prepDesc.lastSortComparisons != 0 {
			releaseNativeCommitPrep(prepDesc)
			t.Fatalf("expected 0 sort comparisons for strictly sorted keys, got %d", prepDesc.lastSortComparisons)
		}
		releaseNativeCommitPrep(prepDesc)
		if len(prepDesc.sortedItems) != 0 {
			t.Fatalf("expected sortedItems len 0 after releaseNativeCommitPrep, got %d", len(prepDesc.sortedItems))
		}
	}

	// 4. Warm pooled prepareNativeCommitLocked + releaseNativeCommitPrep is 0 allocs/op
	//    (skip strict AllocsPerRun gate under -race because sync.Pool drops ~25% of items).
	if !collectionsRaceEnabled {
		pWarm := txA.prepareNativeCommitLocked()
		releaseNativeCommitPrep(pWarm)
		allocs := testing.AllocsPerRun(100, func() {
			p := txA.prepareNativeCommitLocked()
			releaseNativeCommitPrep(p)
		})
		if allocs != 0 {
			t.Fatalf("warm prepareNativeCommitLocked+release allocs = %.1f, want 0", allocs)
		}
	}
}

func BenchmarkW10_3_RecordCommittedKeysBatch1024(b *testing.B) {
	const nKeys = 1024
	var stagedBench txnStagedTable
	stagedBench.ensure(nKeys, nil, nil, nil)
	for i := 0; i < nKeys; i++ {
		k := fmt.Sprintf("bench-key-%06d", i)
		stagedBench.setWriteString(k, txnStagedWrite{op: txnOpPut, docID: []byte(k)})
	}

	b.Run("WithOlderActiveTxn", func(b *testing.B) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		cs := getTxnCommitState(mgr)
		oldTx := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{"bench": {name: "bench"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(oldTx)
			mgr.activeTxnCount.Add(-1)
		}()

		writer := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{
				"bench": {name: "bench", hasWrites: true, staged: stagedBench},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(writer, writer.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(writer)
			mgr.activeTxnCount.Add(-1)
		}()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			cs.reset()
			seq := mgr.txnSeq.Add(1)
			b.StartTimer()
			writer.recordCommittedKeysLocked(seq)
		}
	})

	b.Run("NoOlderActiveTxn", func(b *testing.B) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		cs := getTxnCommitState(mgr)
		peer := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{"bench": {name: "bench"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(peer, 1<<60)
		defer func() {
			mgr.unregisterActiveTxn(peer)
			mgr.activeTxnCount.Add(-1)
		}()

		writer := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{
				"bench": {name: "bench", hasWrites: true, staged: stagedBench},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(writer, writer.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(writer)
			mgr.activeTxnCount.Add(-1)
		}()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			seq := mgr.txnSeq.Add(1)
			writer.recordCommittedKeysLocked(seq)
		}
	})
}

func BenchmarkW10_3_RecordLockedReadDocBatch1024(b *testing.B) {
	const nKeys = 1024
	ids := make([][]byte, nKeys)
	docs := make([][]byte, nKeys)
	rowLocks := make(map[txnKeyID]RowLockMode, nKeys)
	for i := 0; i < nKeys; i++ {
		k := fmt.Sprintf("lrc-%08d", i)
		ids[i] = []byte(k)
		docs[i] = w10_3_makeBalanceDoc(int64(i), "payload-0123456789")
		rowLocks[txnKeyID{collection: "bench", docID: k}] = RowLockModeUpdate
	}
	st := &txnCollectionState{name: "bench"}
	tx := &Transaction{
		collections: map[string]*txnCollectionState{"bench": st},
		rowLocks:    rowLocks,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx.mu.Lock()
		tx.clearLockedReadCacheLocked(st)
		tx.mu.Unlock()
		for j := 0; j < nKeys; j++ {
			tx.RecordLockedReadDoc("bench", ids[j], docs[j])
		}
	}
}

func BenchmarkW10_3_PrepareNativeCommitLocked2Col3Keys(b *testing.B) {
	ordSt := &txnCollectionState{name: "orders", hasWrites: true}
	ordSt.staged.setWriteString("ord-100", txnStagedWrite{op: txnOpPut, docID: []byte("ord-100"), document: []byte(`{"id":100}`)})
	ordSt.staged.setWriteString("ord-101", txnStagedWrite{op: txnOpPut, docID: []byte("ord-101"), document: []byte(`{"id":101}`)})
	ordSt.staged.captureBaselineString("ord-100", txnSnapBaseline{existed: false})
	ordSt.staged.captureBaselineString("ord-101", txnSnapBaseline{existed: true})
	acctSt := &txnCollectionState{name: "accounts", hasWrites: true}
	acctSt.staged.setWriteString("acct-042", txnStagedWrite{op: txnOpPut, docID: []byte("acct-042"), document: []byte(`{"bal":50}`)})
	acctSt.staged.captureBaselineString("acct-042", txnSnapBaseline{existed: true})
	tx := &Transaction{
		collections: map[string]*txnCollectionState{
			"orders":   ordSt,
			"accounts": acctSt,
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prep := tx.prepareNativeCommitLocked()
		releaseNativeCommitPrep(prep)
	}
}

func BenchmarkW10_3_StageReadCommittedRebaseBatchReadOnly1024(b *testing.B) {
	mgr, cols := w10_3_openNativeManager(b, "rb_ro_bench")
	col := cols[0]
	const nKeys = 1024
	ids := make([][]byte, nKeys)
	docs := make([][]byte, nKeys)
	newDocs := make([][]byte, nKeys)
	for i := 0; i < nKeys; i++ {
		ids[i] = []byte(fmt.Sprintf("rb-%06d", i))
		docs[i] = w10_3_makeBalanceDoc(int64(i), "payload-0123456789")
		newDocs[i] = w10_3_makeBalanceDoc(int64(i+1), "payload-0123456789")
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		b.StartTimer()
		matched, err := tx.StageReadCommittedRebaseBatchReadOnly(
			"rb_ro_bench",
			ids,
			func(idx int, cur []byte) ([]byte, bool, error) {
				return newDocs[idx], true, nil
			},
			func(idx int) TxnReadCommittedRebaseFunc {
				target := newDocs[idx]
				return func(live []byte) ([]byte, bool, error) {
					return target, true, nil
				}
			},
		)
		b.StopTimer()
		_ = tx.Abort()
		if err != nil || matched != nKeys {
			b.Fatalf("stage: matched=%d err=%v", matched, err)
		}
	}
}

func BenchmarkW10_3_StageReadCommittedRebaseBatchIndexed1024(b *testing.B) {
	mgr, cols := w10_3_openNativeManager(b, "rb_idx_bench")
	col := cols[0]
	const nKeys = 1024
	ids := make([][]byte, nKeys)
	docs := make([][]byte, nKeys)
	newDocs := make([][]byte, nKeys)
	for i := 0; i < nKeys; i++ {
		ids[i] = []byte(fmt.Sprintf("rb-%06d", i))
		docs[i] = w10_3_makeBalanceDoc(int64(i), "payload-0123456789")
		newDocs[i] = w10_3_makeBalanceDoc(int64(i+1), "payload-0123456789")
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("seed: %v", err)
	}
	fn := func(idx int, cur []byte) ([]byte, bool, error) {
		return newDocs[idx], true, nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		b.StartTimer()
		matched, err := tx.StageReadCommittedRebaseBatchIndexed("rb_idx_bench", ids, fn, fn, nil)
		b.StopTimer()
		_ = tx.Abort()
		if err != nil || matched != nKeys {
			b.Fatalf("stage: matched=%d err=%v", matched, err)
		}
	}
}
