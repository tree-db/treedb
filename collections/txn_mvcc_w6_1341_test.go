package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
)

func w6c4TxnKeyVerLen(m *CollectionManager) int {
	cs := getTxnCommitState(m)
	total := 0
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		total += s.entryCount
		s.mu.Unlock()
	}
	return total
}

func w6c4TxnKeyVerHas(m *CollectionManager, k txnKeyID) bool {
	cs := getTxnCommitState(m)
	s := &cs.shards[txnKeyShardIndex(k.collection, k.docID)]
	s.mu.Lock()
	_, ok := s.getKeyVerLocked(k)
	s.mu.Unlock()
	return ok
}

func w6c4TxnCollectionVer(m *CollectionManager, colName string) uint64 {
	cs := getTxnCommitState(m)
	cs.colVerMu.Lock()
	v := cs.collectionVer[colName]
	cs.colVerMu.Unlock()
	return v
}

func w6c4TxnEvictedSeq(m *CollectionManager) uint64 {
	return getTxnCommitState(m).evictedSeqMax.Load()
}

func w6c4TxnKeyVerPruneAtSum(m *CollectionManager) int {
	cs := getTxnCommitState(m)
	total := 0
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		total += s.pruneAt
		s.mu.Unlock()
	}
	return total
}

func w6c4TxnHasCommitInFlight(m *CollectionManager) bool {
	return getTxnCommitState(m).hasCommitInFlight()
}

func w6c4TxnInjectInFlightSlot(m *CollectionManager, k txnKeyID, slot *txnInFlightSlot) {
	cs := getTxnCommitState(m)
	idx := txnKeyShardIndex(k.collection, k.docID)
	s := &cs.shards[idx]
	s.mu.Lock()
	s.inFlight.set(k.collection, k.docID, slot)
	if n := s.inFlight.len(); n > s.inFlightPeak {
		s.inFlightPeak = n
	}
	cs.markShardDirty(idx)
	s.mu.Unlock()
	cs.inFlightCount.Add(1)
}

func w6c4TxnRemoveInFlightSlot(m *CollectionManager, k txnKeyID, slot *txnInFlightSlot) {
	cs := getTxnCommitState(m)
	s := &cs.shards[txnKeyShardIndex(k.collection, k.docID)]
	removed := false
	s.mu.Lock()
	if cur := s.inFlight.get(k.collection, k.docID); cur != nil && cur == slot {
		s.inFlight.del(k.collection, k.docID)
		removed = true
	}
	s.mu.Unlock()
	if removed {
		cs.inFlightCount.Add(-1)
		slot.close()
	}
}

func w6c4OpenFastNativeDB(tb testing.TB, colNames ...string) (*treedb.DB, *CollectionManager) {
	tb.Helper()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileNoWALFast, tb.TempDir()))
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
		tb.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	tb.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			tb.Errorf("close manager: %v", err)
		}
	})
	for _, name := range colNames {
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
			tb.Fatalf("create collection %q: %v", name, err)
		}
	}
	return pubDB, mgr
}

func TestTxnRowLockTableW6C4_SingleHolderAndMultiHolderTransitions(t *testing.T) {
	tbl := &txnRowLockTable{}
	key := txnKeyID{collection: "items", docID: "k1"}
	tx1 := &Transaction{}
	tx2 := &Transaction{}
	tx3 := &Transaction{}

	// 1. First acquire uses inline single-holder fast path (holders == nil, waitCh == nil).
	acq, waitCh, deadlock, closed := tbl.tryAcquireCore(key, tx1, RowLockModeShare, true)
	if !acq || waitCh != nil || deadlock || closed {
		t.Fatalf("first acquire = (%v, %v, %v, %v), want (true, nil, false, false)", acq, waitCh, deadlock, closed)
	}
	s := &tbl.shards[txnRowLockShardIndex(key)]
	s.mu.Lock()
	e := s.locks[key]
	if e == nil || e.owner != tx1 || e.ownerMode != RowLockModeShare || e.holders != nil || e.waitHead != nil || e.waitTail != nil {
		s.mu.Unlock()
		t.Fatalf("unexpected inline entry state: %+v", e)
	}
	s.mu.Unlock()

	// 2. Same tx upgrading Share -> Update remains inline (holders == nil, waitCh == nil).
	acq, waitCh, deadlock, closed = tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true)
	if !acq || waitCh != nil || deadlock || closed {
		t.Fatalf("upgrade acquire = (%v, %v, %v, %v), want (true, nil, false, false)", acq, waitCh, deadlock, closed)
	}
	s.mu.Lock()
	e = s.locks[key]
	if e == nil || e.owner != tx1 || e.ownerMode != RowLockModeUpdate || e.holders != nil || e.waitHead != nil || e.waitTail != nil {
		s.mu.Unlock()
		t.Fatalf("unexpected upgraded entry state: %+v", e)
	}
	s.mu.Unlock()

	// 3. Conflicting waiter allocates waitCh lazily under s.mu.
	acq, waitCh, deadlock, closed = tbl.tryAcquireCore(key, tx2, RowLockModeShare, true)
	if acq || waitCh == nil || deadlock || closed {
		t.Fatalf("conflicting share acquire = (%v, %v, %v, %v), want (false, non-nil, false, false)", acq, waitCh, deadlock, closed)
	}

	// 4. Downgrading tx1 via restoreMode wakes blocked Share waiter without allocating new waitCh.
	tbl.restoreMode(tx1, key, RowLockModeShare)
	select {
	case <-waitCh:
	default:
		t.Fatalf("expected restoreMode downgrade to close waitCh")
	}
	tbl.clearWait(tx2)

	// 5. Second concurrent Share holder promotes entry to holders map.
	acq, waitCh, deadlock, closed = tbl.tryAcquireCore(key, tx2, RowLockModeShare, true)
	if !acq || waitCh != nil || deadlock || closed {
		t.Fatalf("second share acquire = (%v, %v, %v, %v), want (true, nil, false, false)", acq, waitCh, deadlock, closed)
	}
	s.mu.Lock()
	e = s.locks[key]
	if e == nil || e.owner != nil || len(e.holders) != 2 || e.waitHead != nil || e.waitTail != nil {
		s.mu.Unlock()
		t.Fatalf("unexpected promoted multi-holder entry: owner=%v holders=%v waitHead=%v waitTail=%v", e.owner, e.holders, e.waitHead, e.waitTail)
	}
	s.mu.Unlock()

	// 6. Third tx requesting Update blocks on both shared holders and wakes when tx1 releases.
	acq, waitCh, deadlock, closed = tbl.tryAcquireCore(key, tx3, RowLockModeUpdate, true)
	if acq || waitCh == nil || deadlock || closed {
		t.Fatalf("tx3 exclusive acquire = (%v, %v, %v, %v), want (false, non-nil, false, false)", acq, waitCh, deadlock, closed)
	}
	tbl.releaseOne(tx1, key)
	select {
	case <-waitCh:
	default:
		t.Fatalf("expected tx1 release to wake tx3")
	}
	tbl.clearWait(tx3)

	// Still blocked by tx2.
	acq, waitCh, deadlock, closed = tbl.tryAcquireCore(key, tx3, RowLockModeUpdate, true)
	if acq || waitCh == nil || deadlock || closed {
		t.Fatalf("tx3 retry while tx2 holds = (%v, %v, %v, %v), want (false, non-nil, false, false)", acq, waitCh, deadlock, closed)
	}
	tbl.releaseOne(tx2, key)
	select {
	case <-waitCh:
	default:
		t.Fatalf("expected tx2 release to wake tx3")
	}
	tbl.clearWait(tx3)

	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("totalLocks after all released = %d, want 0", got)
	}

	// 7. Re-acquire after recycling from sync.Pool uses clean inline entry.
	acq, waitCh, deadlock, closed = tbl.tryAcquireCore(key, tx3, RowLockModeUpdate, true)
	if !acq || waitCh != nil || deadlock || closed {
		t.Fatalf("tx3 acquire after release = (%v, %v, %v, %v), want (true, nil, false, false)", acq, waitCh, deadlock, closed)
	}
	acq2, waitCh2, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true)
	if acq2 || waitCh2 == nil {
		t.Fatalf("tx1 blocked acquire = (%v, %v), want (false, non-nil)", acq2, waitCh2)
	}
	tbl.wakeAllAndClear()
	select {
	case <-waitCh2:
	default:
		t.Fatalf("expected wakeAllAndClear to close waitCh2")
	}
	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("totalLocks after wakeAllAndClear = %d, want 0", got)
	}
}

func TestTxnRowLockTableW6C4_Concurrent64Stress(t *testing.T) {
	const (
		workers = 64
		iters   = 80
		numKeys = 16
	)
	tbl := &txnRowLockTable{}
	keys := make([]txnKeyID, numKeys)
	for i := range keys {
		keys[i] = txnKeyID{collection: "stress", docID: fmt.Sprintf("k-%d", i)}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var (
		wg        sync.WaitGroup
		deadlocks atomic.Int64
		acquires  atomic.Int64
	)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tx := &Transaction{}
			for it := 0; it < iters; it++ {
				k1 := keys[(id+it)%numKeys]
				k2 := keys[(id*3+it+1)%numKeys]
				if k1 == k2 {
					k2 = keys[(id+it+2)%numKeys]
				}
				held := make([]txnKeyID, 0, 2)
				releaseHeld := func() {
					for i := len(held) - 1; i >= 0; i-- {
						tbl.releaseOne(tx, held[i])
					}
					tbl.clearWait(tx)
					held = held[:0]
				}
				acquire := func(k txnKeyID, mode RowLockMode) bool {
					for {
						acq, waitCh, deadlock, closed := tbl.tryAcquireCore(k, tx, mode, true)
						if closed {
							return false
						}
						if deadlock {
							deadlocks.Add(1)
							return false
						}
						if acq {
							tbl.clearWait(tx)
							acquires.Add(1)
							return true
						}
						select {
						case <-waitCh:
							// Preserve FIFO queue position across wakeup.
						case <-ctx.Done():
							tbl.clearWait(tx)
							return false
						}
					}
				}

				mode1 := RowLockModeShare
				if (id+it)%3 == 0 {
					mode1 = RowLockModeUpdate
				}
				if !acquire(k1, mode1) {
					releaseHeld()
					continue
				}
				held = append(held, k1)
				if mode1 == RowLockModeShare && (id+it)%5 == 0 {
					// Exercise Share -> Update upgrade and restoreMode downgrade.
					if acquire(k1, RowLockModeUpdate) {
						tbl.restoreMode(tx, k1, RowLockModeShare)
					} else {
						releaseHeld()
						continue
					}
				}
				// Acquire a second key in non-canonical order to trigger and verify deadlock detection.
				mode2 := RowLockModeUpdate
				if (id+it)%4 == 0 {
					mode2 = RowLockModeShare
				}
				if acquire(k2, mode2) {
					held = append(held, k2)
				}
				releaseHeld()
			}
		}(g)
	}
	wg.Wait()

	if ctx.Err() != nil {
		t.Fatalf("row lock stress timed out (possible missed wakeup or deadlock): %v", ctx.Err())
	}
	if acquires.Load() == 0 {
		t.Fatalf("expected non-zero lock acquisitions")
	}
	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("leaked locks after 64-goroutine stress: %d", got)
	}

	// Concurrent wakeAllAndClear while waiters are actively retrying.
	tblClose := &txnRowLockTable{}
	hotKey := txnKeyID{collection: "close_stress", docID: "hot"}
	holder := &Transaction{}
	if acq, _ := tblClose.tryAcquire(hotKey, holder, RowLockModeUpdate); !acq {
		t.Fatalf("holder failed to acquire hotKey")
	}
	var closeWG sync.WaitGroup
	for g := 0; g < 32; g++ {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			wtx := &Transaction{}
			for {
				acq, waitCh, _, closed := tblClose.tryAcquireCore(hotKey, wtx, RowLockModeUpdate, true)
				if closed || acq {
					tblClose.clearWait(wtx)
					if acq {
						tblClose.releaseOne(wtx, hotKey)
					}
					return
				}
				select {
				case <-waitCh:
				case <-time.After(5 * time.Second):
					t.Errorf("waiter not woken by wakeAllAndClear")
					return
				}
			}
		}()
	}
	time.Sleep(5 * time.Millisecond)
	tblClose.wakeAllAndClear()
	closeWG.Wait()
	if got := tblClose.totalLocks(); got != 0 {
		t.Fatalf("tblClose leaked locks: %d", got)
	}
}

func TestTxnInsertBatchAndReserveStagedWritesW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "items", "accounts")

	// 1. ReserveStagedWrites safety on edge cases (nil, non-positive, huge cap, ReadOnly, closed).
	var nilTx *Transaction
	nilTx.ReserveStagedWrites("items", 100)

	roTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin roTx: %v", err)
	}
	roTx.ReserveStagedWrites("items", 1024)
	_ = roTx.Abort()
	roTx.ReserveStagedWrites("items", 1024) // closed no-op

	// 2. InsertBatch contiguous cap-clamped slabs + oversized doc + empty doc + input mutation isolation.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	tx.ReserveStagedWrites("items", math.MaxInt) // must clamp safely without OOM
	tx.ReserveStagedWrites("items", 0)
	tx.ReserveStagedWrites("items", -5)

	const nRows = 128
	ids := make([][]byte, nRows+2)
	docs := make([][]byte, nRows+2)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("row-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"idx":%d,"tag":"v1"}`, i))
	}
	// Empty doc and oversized (> txnInsertBatchDocSlabMaxDocSize) doc.
	ids[nRows] = []byte("row-empty")
	docs[nRows] = nil
	ids[nRows+1] = []byte("row-huge")
	hugePayload := bytes.Repeat([]byte("a"), txnInsertBatchDocSlabMaxDocSize+1024)
	docs[nRows+1] = append([]byte(`{"pad":"`), append(hugePayload, []byte(`"}`)...)...)

	if err := tx.InsertBatch("items", ids, docs); err != nil {
		_ = tx.Abort()
		t.Fatalf("InsertBatch: %v", err)
	}

	// Mutate caller input buffers to verify deep copy into slabs.
	for i := range ids {
		for j := range ids[i] {
			ids[i][j] = 'X'
		}
		for j := range docs[i] {
			docs[i][j] = 'Y'
		}
	}

	// Verify 3-index cap clamping on staged slices so appending to one never corrupts neighbors.
	tx.mu.Lock()
	st := tx.collectionState("items")
	for i := 0; i < nRows; i++ {
		k := fmt.Sprintf("row-%04d", i)
		w, ok := st.staged.getWriteString(k)
		if !ok {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("missing staged write for %q", k)
		}
		if cap(w.docID) != len(w.docID) {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("docID %q not cap-clamped: len=%d cap=%d", k, len(w.docID), cap(w.docID))
		}
		if cap(w.document) != len(w.document) {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("document %q not cap-clamped: len=%d cap=%d", k, len(w.document), cap(w.document))
		}
		// Append to a copy of slice header and confirm next entry is untouched.
		_ = append(w.document, '!')
		b, hasBase := st.staged.getBaselineString(k)
		if !hasBase || b.existed || b.baseSeq != tx.startSeq {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("unexpected snapBaseline[%q] = %+v", k, b)
		}
	}
	tx.mu.Unlock()

	// Duplicate-within-batch and already-staged key rejection must leave zero partial writes.
	if err := tx.InsertBatch("items", [][]byte{[]byte("dup"), []byte("dup")}, [][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)}); !errors.Is(err, ErrDocumentExists) {
		_ = tx.Abort()
		t.Fatalf("dup batch err = %v, want ErrDocumentExists", err)
	}
	if err := tx.InsertBatch("items", [][]byte{[]byte("new-not-staged"), []byte("row-0001")}, [][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)}); !errors.Is(err, ErrDocumentExists) {
		_ = tx.Abort()
		t.Fatalf("existing key batch err = %v, want ErrDocumentExists", err)
	}
	if got, err := tx.Get("items", []byte("new-not-staged")); err != nil || got != nil {
		_ = tx.Abort()
		t.Fatalf("partial write leaked on failed InsertBatch: (%q, %v)", got, err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit InsertBatch tx: %v", err)
	}

	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection items: %v", err)
	}
	for i := 0; i < nRows; i++ {
		got, err := col.Get([]byte(fmt.Sprintf("row-%04d", i)))
		want := fmt.Sprintf(`{"idx":%d,"tag":"v1"}`, i)
		if err != nil || string(got) != want {
			t.Fatalf("row-%04d = (%q, %v), want %q", i, got, err, want)
		}
	}
	if got, err := col.Get([]byte("row-empty")); err != nil || len(got) != 0 {
		t.Fatalf("row-empty = (%q, %v), want empty", got, err)
	}
	if got, err := col.Get([]byte("row-huge")); err != nil || len(got) != len(hugePayload)+len(`{"pad":""}`) {
		t.Fatalf("row-huge len = (%d, %v), want %d", len(got), err, len(hugePayload)+len(`{"pad":""}`))
	}

	// 3. ReserveStagedWrites + StageReadCommittedRebase + Savepoint + RefreshSnapshot with merged snapBaseline.
	seedTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin seedTx: %v", err)
	}
	seedIDs := make([][]byte, 32)
	seedDocs := make([][]byte, 32)
	for i := range seedIDs {
		seedIDs[i] = []byte(fmt.Sprintf("acct-%02d", i))
		seedDocs[i] = []byte(`{"balance":100}`)
	}
	if err := seedTx.InsertBatch("accounts", seedIDs, seedDocs); err != nil {
		_ = seedTx.Abort()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	rcTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rcTx: %v", err)
	}
	rcTx.ReserveStagedWrites("accounts", 32)
	// Repeated ReserveStagedWrites with same/smaller n must be a no-op; larger n grows cleanly.
	rcTx.ReserveStagedWrites("accounts", 16)
	rcTx.ReserveStagedWrites("accounts", 64)

	addBalance := func(delta int) TxnReadCommittedRebaseFunc {
		return func(liveDoc []byte) ([]byte, bool, error) {
			var doc struct {
				Balance int `json:"balance"`
			}
			if err := json.Unmarshal(liveDoc, &doc); err != nil {
				return nil, false, err
			}
			doc.Balance += delta
			out, err := json.Marshal(doc)
			return out, true, err
		}
	}

	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("acct-%02d", i))
		matched, changed, err := rcTx.StageReadCommittedRebase("accounts", id, addBalance(10))
		if err != nil || !matched || !changed {
			_ = rcTx.Abort()
			t.Fatalf("StageReadCommittedRebase %d: (%v, %v, %v)", i, matched, changed, err)
		}
	}
	if err := rcTx.Savepoint("sp1"); err != nil {
		_ = rcTx.Abort()
		t.Fatalf("Savepoint: %v", err)
	}
	for i := 16; i < 32; i++ {
		id := []byte(fmt.Sprintf("acct-%02d", i))
		if _, _, err := rcTx.StageReadCommittedRebase("accounts", id, addBalance(20)); err != nil {
			_ = rcTx.Abort()
			t.Fatalf("StageReadCommittedRebase %d: %v", i, err)
		}
	}
	if err := rcTx.RollbackToSavepoint("sp1"); err != nil {
		_ = rcTx.Abort()
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	// Concurrent writer updates acct-00 (+5) before rcTx commits.
	otherTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = rcTx.Abort()
		t.Fatalf("begin otherTx: %v", err)
	}
	if _, _, err := otherTx.StageReadCommittedRebase("accounts", []byte("acct-00"), addBalance(5)); err != nil {
		_ = otherTx.Abort()
		_ = rcTx.Abort()
		t.Fatalf("otherTx rebase: %v", err)
	}
	if err := otherTx.Commit(ctx); err != nil {
		_ = rcTx.Abort()
		t.Fatalf("otherTx commit: %v", err)
	}
	if err := rcTx.RefreshSnapshot(); err != nil {
		_ = rcTx.Abort()
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	if err := rcTx.Commit(ctx); err != nil {
		t.Fatalf("rcTx commit: %v", err)
	}

	acctCol, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("OpenCollection accounts: %v", err)
	}
	raw0, err := acctCol.Get([]byte("acct-00"))
	if err != nil {
		t.Fatalf("get acct-00: %v", err)
	}
	if string(raw0) != `{"balance":115}` {
		t.Fatalf("acct-00 = %s, want {\"balance\":115}", raw0)
	}
	raw16, err := acctCol.Get([]byte("acct-16"))
	if err != nil {
		t.Fatalf("get acct-16: %v", err)
	}
	if string(raw16) != `{"balance":100}` {
		t.Fatalf("acct-16 (rolled back) = %s, want {\"balance\":100}", raw16)
	}
}

func TestTxnConcurrentNativeCommit64StressW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "rc_accts", "rr_rows", "ssi_rows")

	const (
		numAccounts = 32
		initBalance = 1000
	)
	seedTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin seedTx: %v", err)
	}
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("a-%02d", i))
		doc := []byte(fmt.Sprintf(`{"balance":%d}`, initBalance))
		if _, err := seedTx.Insert("rc_accts", id, doc); err != nil {
			_ = seedTx.Abort()
			t.Fatalf("seed rc_accts: %v", err)
		}
		if _, err := seedTx.Insert("rr_rows", id, []byte(`{"v":0}`)); err != nil {
			_ = seedTx.Abort()
			t.Fatalf("seed rr_rows: %v", err)
		}
		if _, err := seedTx.Insert("ssi_rows", id, []byte(`{"v":0}`)); err != nil {
			_ = seedTx.Abort()
			t.Fatalf("seed ssi_rows: %v", err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// Explicit ABA regression check under RLock concurrent native commits:
	// txSlow captures k="a-00" with v=0; txA updates v=0->1 and commits;
	// txB updates v=1->0 and commits; txSlow must still get ErrTxnConflict!
	txSlow, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
	if err != nil {
		t.Fatalf("begin txSlow: %v", err)
	}
	if _, err := txSlow.Get("rr_rows", []byte("a-00")); err != nil {
		_ = txSlow.Abort()
		t.Fatalf("txSlow get: %v", err)
	}
	txA, err := mgr.BeginTransaction()
	if err != nil {
		_ = txSlow.Abort()
		t.Fatalf("begin txA: %v", err)
	}
	if _, err := txA.Replace("rr_rows", []byte("a-00"), []byte(`{"v":1}`)); err != nil {
		_ = txA.Abort()
		_ = txSlow.Abort()
		t.Fatalf("txA replace: %v", err)
	}
	if err := txA.Commit(ctx); err != nil {
		_ = txSlow.Abort()
		t.Fatalf("txA commit: %v", err)
	}
	txB, err := mgr.BeginTransaction()
	if err != nil {
		_ = txSlow.Abort()
		t.Fatalf("begin txB: %v", err)
	}
	if _, err := txB.Replace("rr_rows", []byte("a-00"), []byte(`{"v":0}`)); err != nil {
		_ = txB.Abort()
		_ = txSlow.Abort()
		t.Fatalf("txB replace: %v", err)
	}
	if err := txB.Commit(ctx); err != nil {
		_ = txSlow.Abort()
		t.Fatalf("txB commit: %v", err)
	}
	if _, err := txSlow.Replace("rr_rows", []byte("a-01"), []byte(`{"v":99}`)); err != nil {
		_ = txSlow.Abort()
		t.Fatalf("txSlow replace: %v", err)
	}
	if err := txSlow.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("txSlow ABA commit = %v, want ErrTxnConflict", err)
	}

	// 64-goroutine mixed workload:
	// - 32 READ COMMITTED transfer workers (rebase + RefreshSnapshot) conserving total balance
	// - 16 REPEATABLE READ read+write workers (verifying zero unexpected errors)
	// - 12 SERIALIZABLE scan+write workers (verifying serialized isolation vs concurrent RLock commits)
	// - 4 periodic DDL workers creating/dropping auxiliary collections
	const (
		rcWorkers  = 32
		rrWorkers  = 16
		ssiWorkers = 12
		ddlWorkers = 4
		rounds     = 12
	)

	addDelta := func(delta int) TxnReadCommittedRebaseFunc {
		return func(liveDoc []byte) ([]byte, bool, error) {
			var doc struct {
				Balance int `json:"balance"`
			}
			if err := json.Unmarshal(liveDoc, &doc); err != nil {
				return nil, false, err
			}
			doc.Balance += delta
			out, err := json.Marshal(doc)
			return out, true, err
		}
	}

	var (
		wg         sync.WaitGroup
		errCh      = make(chan error, 128)
		rcCommits  atomic.Int64
		rrCommits  atomic.Int64
		ssiCommits atomic.Int64
		ddlCommits atomic.Int64
		conflicts  atomic.Int64
	)
	reportErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	for g := 0; g < rcWorkers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				src := fmt.Sprintf("a-%02d", (id+r)%numAccounts)
				dst := fmt.Sprintf("a-%02d", (id+r+1)%numAccounts)
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					reportErr(fmt.Errorf("rc begin: %w", err))
					return
				}
				tx.ReserveStagedWrites("rc_accts", 2)
				if _, _, err := tx.StageReadCommittedRebase("rc_accts", []byte(src), addDelta(-1)); err != nil {
					_ = tx.Abort()
					reportErr(fmt.Errorf("rc rebase src: %w", err))
					return
				}
				if r%3 == 0 {
					if err := tx.RefreshSnapshot(); err != nil {
						_ = tx.Abort()
						reportErr(fmt.Errorf("rc refresh: %w", err))
						return
					}
				}
				if _, _, err := tx.StageReadCommittedRebase("rc_accts", []byte(dst), addDelta(+1)); err != nil {
					_ = tx.Abort()
					reportErr(fmt.Errorf("rc rebase dst: %w", err))
					return
				}
				if err := tx.Commit(ctx); err != nil {
					if errors.Is(err, ErrTxnConflict) {
						conflicts.Add(1)
						continue
					}
					reportErr(fmt.Errorf("rc commit: %w", err))
					return
				}
				rcCommits.Add(1)
			}
		}(g)
	}

	for g := 0; g < rrWorkers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				readKey := []byte(fmt.Sprintf("a-%02d", (id+r)%numAccounts))
				writeKey := []byte(fmt.Sprintf("a-%02d", (id*2+r)%numAccounts))
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
				if err != nil {
					reportErr(fmt.Errorf("rr begin: %w", err))
					return
				}
				if _, err := tx.Get("rr_rows", readKey); err != nil {
					_ = tx.Abort()
					reportErr(fmt.Errorf("rr get: %w", err))
					return
				}
				if _, err := tx.Replace("rr_rows", writeKey, []byte(fmt.Sprintf(`{"v":%d}`, id*100+r))); err != nil {
					_ = tx.Abort()
					reportErr(fmt.Errorf("rr replace: %w", err))
					return
				}
				if err := tx.Commit(ctx); err != nil {
					if errors.Is(err, ErrTxnConflict) {
						conflicts.Add(1)
						continue
					}
					reportErr(fmt.Errorf("rr commit: %w", err))
					return
				}
				rrCommits.Add(1)
			}
		}(g)
	}

	for g := 0; g < ssiWorkers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
				if err != nil {
					reportErr(fmt.Errorf("ssi begin: %w", err))
					return
				}
				if _, err := tx.Scan("ssi_rows", 8, func(rec DocumentRecord) (bool, error) {
					return true, nil
				}); err != nil {
					_ = tx.Abort()
					reportErr(fmt.Errorf("ssi scan: %w", err))
					return
				}
				key := []byte(fmt.Sprintf("a-%02d", (id+r)%numAccounts))
				if _, err := tx.Replace("ssi_rows", key, []byte(fmt.Sprintf(`{"v":%d}`, id*100+r))); err != nil {
					_ = tx.Abort()
					reportErr(fmt.Errorf("ssi replace: %w", err))
					return
				}
				if err := tx.Commit(ctx); err != nil {
					if errors.Is(err, ErrTxnConflict) {
						conflicts.Add(1)
						continue
					}
					reportErr(fmt.Errorf("ssi commit: %w", err))
					return
				}
				ssiCommits.Add(1)
			}
		}(g)
	}

	for g := 0; g < ddlWorkers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for r := 0; r < 6; r++ {
				aux := fmt.Sprintf("aux_ddl_%d_%d", id, r)
				if _, err := mgr.CreateCollection(&CollectionMeta{Name: aux}); err != nil {
					reportErr(fmt.Errorf("ddl create %s: %w", aux, err))
					return
				}
				if _, err := mgr.DropCollection(aux); err != nil {
					reportErr(fmt.Errorf("ddl drop %s: %w", aux, err))
					return
				}
				ddlCommits.Add(1)
			}
		}(g)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent 64-way stress error: %v", err)
	}
	if rcCommits.Load() == 0 || rrCommits.Load() == 0 || ssiCommits.Load() == 0 || ddlCommits.Load() == 0 {
		t.Fatalf("expected progress across all lanes: rc=%d rr=%d ssi=%d ddl=%d conflicts=%d",
			rcCommits.Load(), rrCommits.Load(), ssiCommits.Load(), ddlCommits.Load(), conflicts.Load())
	}

	// Verify exact balance conservation across all rc_accts accounts.
	rcCol, err := mgr.OpenCollection("rc_accts")
	if err != nil {
		t.Fatalf("open rc_accts: %v", err)
	}
	totalBalance := 0
	for i := 0; i < numAccounts; i++ {
		raw, err := rcCol.Get([]byte(fmt.Sprintf("a-%02d", i)))
		if err != nil {
			t.Fatalf("get a-%02d: %v", i, err)
		}
		var doc struct {
			Balance int `json:"balance"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal a-%02d: %v", i, err)
		}
		totalBalance += doc.Balance
	}
	if want := numAccounts * initBalance; totalBalance != want {
		t.Fatalf("total balance = %d, want %d (conservation violated)", totalBalance, want)
	}

	// Verify zero leaked in-flight reservations or row locks.
	tbl := getRowLockTable(mgr)
	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("leaked row locks: %d", got)
	}
	cs := getTxnCommitState(mgr)
	if got := cs.inFlightCount.Load(); got != 0 {
		t.Fatalf("leaked inFlightCount: %d", got)
	}
	if cs.commitSerialized.Load() {
		t.Fatalf("commitSerialized stayed true")
	}
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		n := s.inFlight.len()
		s.mu.Unlock()
		if n != 0 {
			t.Fatalf("shard %d leaked %d inFlight entries", i, n)
		}
	}
	cs.colVerMu.Lock()
	nCols := len(cs.inFlightCols)
	cs.colVerMu.Unlock()
	if nCols != 0 {
		t.Fatalf("leaked %d inFlightCols entries", nCols)
	}
}

func TestTxnInsertBatchRepeatedSmallCallsNoQuadraticCopyW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "small_batches")

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	const nBatches = 500
	for i := 0; i < nBatches; i++ {
		id := []byte(fmt.Sprintf("k-%04d", i))
		doc := []byte(fmt.Sprintf(`{"i":%d}`, i))
		if err := tx.InsertBatch("small_batches", [][]byte{id}, [][]byte{doc}); err != nil {
			_ = tx.Abort()
			t.Fatalf("InsertBatch %d: %v", i, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	col, err := mgr.OpenCollection("small_batches")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < nBatches; i++ {
		got, err := col.Get([]byte(fmt.Sprintf("k-%04d", i)))
		want := fmt.Sprintf(`{"i":%d}`, i)
		if err != nil || string(got) != want {
			t.Fatalf("k-%04d = (%q, %v), want %q", i, got, err, want)
		}
	}

	// Verify repeated small InsertBatch calls after pre-sizing do not rebuild/copy existing maps.
	tx2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	tx2.ReserveStagedWrites("small_batches", 1024)
	if err := tx2.InsertBatch("small_batches", [][]byte{[]byte("p-0")}, [][]byte{[]byte(`{"p":0}`)}); err != nil {
		_ = tx2.Abort()
		t.Fatalf("InsertBatch p-0: %v", err)
	}
	// Each subsequent 1-row InsertBatch should allocate O(1) objects (not proportional to len(st.writes)).
	var seq int
	allocs := testing.AllocsPerRun(50, func() {
		seq++
		id := []byte(fmt.Sprintf("p-%06d", seq))
		doc := []byte(`{"p":1}`)
		if err := tx2.InsertBatch("small_batches", [][]byte{id}, [][]byte{doc}); err != nil {
			t.Fatalf("InsertBatch %d: %v", seq, err)
		}
	})
	_ = tx2.Abort()
	if allocs > 15 {
		t.Fatalf("repeated 1-row InsertBatch allocs/op = %.1f, want <= 15 (no map rebuild/copy)", allocs)
	}
}

func TestTxnReserveStagedWritesUntouchedCollectionDropRecreateW6C4(t *testing.T) {
	run := func(t *testing.T, mgr *CollectionManager) {
		ctx := context.Background()
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "col_a"}); err != nil {
			t.Fatalf("create col_a: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "col_b"}); err != nil {
			t.Fatalf("create col_b: %v", err)
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		// Reserve capacity hint on col_a without actually reading or writing col_a.
		tx.ReserveStagedWrites("col_a", 1024)

		tx.mu.Lock()
		colATouched := tx.collectionState("col_a") != nil
		tx.mu.Unlock()
		if colATouched {
			_ = tx.Abort()
			t.Fatalf("ReserveStagedWrites must not add untouched col_a to tx.collections")
		}

		if _, err := tx.Insert("col_b", []byte("b1"), []byte(`{"ok":true}`)); err != nil {
			_ = tx.Abort()
			t.Fatalf("Insert col_b: %v", err)
		}

		// Concurrently drop and recreate untouched col_a before tx commits.
		if _, err := mgr.DropCollection("col_a"); err != nil {
			_ = tx.Abort()
			t.Fatalf("DropCollection col_a: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "col_a"}); err != nil {
			_ = tx.Abort()
			t.Fatalf("recreate col_a: %v", err)
		}

		// Commit must succeed without spurious ErrTxnConflict from untouched col_a.
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit failed after untouched reserved collection was dropped/recreated: %v", err)
		}

		colB, err := mgr.OpenCollection("col_b")
		if err != nil {
			t.Fatalf("OpenCollection col_b: %v", err)
		}
		got, err := colB.Get([]byte("b1"))
		if err != nil || string(got) != `{"ok":true}` {
			t.Fatalf("col_b/b1 = (%q, %v), want {\"ok\":true}", got, err)
		}
	}

	t.Run("native", func(t *testing.T) {
		_, mgr := w6c4OpenFastNativeDB(t)
		run(t, mgr)
	})

	t.Run("legacy", func(t *testing.T) {
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open legacy db: %v", err)
		}
		mgr := NewCollectionManager(db)
		t.Cleanup(func() {
			_ = mgr.Close()
			_ = db.Close()
		})
		run(t, mgr)
	})
}

func TestTxnCollectionVerAmortizedPruneW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{manager: mgr, startSeq: 1}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Record > txnCollectionVerPruneThreshold distinct collections while oldTx is open.
	const totalCols = txnCollectionVerPruneThreshold + 64
	writer1 := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: make(map[string]*txnCollectionState, totalCols),
	}
	for i := 0; i < totalCols; i++ {
		name := fmt.Sprintf("col-%04d", i)
		writer1.collections[name] = &txnCollectionState{
			name:          name,
			stagedCreated: true,
		}
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer1, writer1.startSeq)

	seq1 := mgr.txnSeq.Add(1)
	writer1.recordCommittedKeysLocked(seq1)
	mgr.unregisterActiveTxn(writer1)
	mgr.activeTxnCount.Add(-1)

	cs := getTxnCommitState(mgr)
	cs.colVerMu.Lock()
	countBefore := len(cs.collectionVer)
	cs.colVerMu.Unlock()
	if countBefore != totalCols {
		t.Fatalf("collectionVer len while oldTx open = %d, want %d", countBefore, totalCols)
	}

	// Close oldTx and open newTx at seq1 so all seq1 entries become stale (ver <= newTx.startSeq).
	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)

	newTx := &Transaction{manager: mgr, startSeq: mgr.txnSeq.Load()}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(newTx, newTx.startSeq)

	// One more collection commit above colVerPruneAt triggers amortized pruning in recordCommittedCollectionsLocked.
	writer2 := &Transaction{
		manager:  mgr,
		startSeq: mgr.txnSeq.Load(),
		collections: map[string]*txnCollectionState{
			"live-col": {name: "live-col", stagedCreated: true},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer2, writer2.startSeq)

	seq2 := mgr.txnSeq.Add(1)
	writer2.recordCommittedKeysLocked(seq2)
	mgr.unregisterActiveTxn(writer2)
	mgr.activeTxnCount.Add(-1)

	cs.colVerMu.Lock()
	countAfter := len(cs.collectionVer)
	liveVer := cs.collectionVer["live-col"]
	_, oldPresent := cs.collectionVer["col-0000"]
	cs.colVerMu.Unlock()
	if countAfter != 1 || liveVer != seq2 || oldPresent {
		t.Fatalf("post-prune collectionVer: len=%d liveVer=%d (want %d) oldPresent=%v", countAfter, liveVer, seq2, oldPresent)
	}
	if !newTx.checkCollectionVersionConflictLocked("live-col") {
		t.Fatalf("expected conflict on live-col committed after newTx")
	}
	if newTx.checkCollectionVersionConflictLocked("col-0000") {
		t.Fatalf("unexpected conflict on pruned stale col-0000")
	}

	mgr.unregisterActiveTxn(newTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnKeyVerSkewedHotShardNoPrematureEvictionW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{"skew": {name: "skew"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Collect txnKeyVerShardHardMaxEntries + 64 keys that ALL hash to shard 0,
	// plus 1 unrelated key in shard 0.
	const targetHotKeys = txnKeyVerShardHardMaxEntries + 64
	hotWrites := make(map[string]txnStagedWrite, targetHotKeys)
	var firstHotKey, unrelatedHotKey string
	for i := 0; len(hotWrites) < targetHotKeys || unrelatedHotKey == ""; i++ {
		k := fmt.Sprintf("sk-%d", i)
		if txnKeyShardIndex("skew", k) != 0 {
			continue
		}
		if len(hotWrites) < targetHotKeys {
			if firstHotKey == "" {
				firstHotKey = k
			}
			hotWrites[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
		} else {
			unrelatedHotKey = k
		}
	}

	writer := &Transaction{
		manager:  mgr,
		startSeq: 1,
		collections: map[string]*txnCollectionState{
			"skew": {name: "skew", hasWrites: true, staged: testStagedFromMap(hotWrites)},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer, writer.startSeq)

	seq := mgr.txnSeq.Add(1)
	writer.recordCommittedKeysLocked(seq)
	mgr.unregisterActiveTxn(writer)
	mgr.activeTxnCount.Add(-1)

	cs := getTxnCommitState(mgr)
	cs.shards[0].mu.Lock()
	shard0Len := cs.shards[0].entryCount
	shard0Evicted := cs.shards[0].evictedSeq
	cs.shards[0].mu.Unlock()

	if shard0Len != targetHotKeys {
		t.Fatalf("shard 0 len = %d, want %d", shard0Len, targetHotKeys)
	}
	if got := cs.totalKeyVer.Load(); got != int64(targetHotKeys) {
		t.Fatalf("totalKeyVer = %d, want %d", got, targetHotKeys)
	}
	if shard0Evicted != 0 || cs.evictedSeqMax.Load() != 0 {
		t.Fatalf("premature eviction on skewed hot shard below global cap: shard0Evicted=%d globalEvicted=%d", shard0Evicted, cs.evictedSeqMax.Load())
	}
	if oldTx.checkKeyVersionConflictLocked("skew", unrelatedHotKey) {
		t.Fatalf("false-positive conflict on unrelated key %q in skewed hot shard 0", unrelatedHotKey)
	}
	if !oldTx.checkKeyVersionConflictLocked("skew", firstHotKey) {
		t.Fatalf("expected true conflict on modified key %q in shard 0", firstHotKey)
	}

	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnKeyVerUpdateExistingAtHardCapDoesNotEvictW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{"cap": {name: "cap"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Find 3 distinct keys that all map to the same shard.
	var k0, k1, kNew string
	targetShard := txnKeyShardIndex("cap", "seed-0")
	k0 = "seed-0"
	for i := 1; k1 == "" || kNew == ""; i++ {
		cand := fmt.Sprintf("seed-%d", i)
		if txnKeyShardIndex("cap", cand) != targetShard {
			continue
		}
		if k1 == "" {
			k1 = cand
		} else {
			kNew = cand
		}
	}

	cs := getTxnCommitState(mgr)
	s := &cs.shards[targetShard]
	s.mu.Lock()
	s.setKeyVerLocked(txnKeyID{collection: "cap", docID: k0}, 2)
	s.setKeyVerLocked(txnKeyID{collection: "cap", docID: k1}, 2)
	s.pruneAt = 2 // shard is at prune threshold
	cs.markShardDirty(targetShard)
	s.mu.Unlock()
	cs.totalKeyVer.Store(txnKeyVerHardMaxEntries) // aggregate is at hard cap
	mgr.txnSeq.Store(2)

	// Updating existing key k0 must overwrite in place without clearing shard or advancing evictedSeq.
	updater := &Transaction{
		manager:  mgr,
		startSeq: 2,
		collections: map[string]*txnCollectionState{
			"cap": {
				name:      "cap",
				hasWrites: true,
				staged: testStagedFromMap(map[string]txnStagedWrite{
					k0: {op: txnOpPut, docID: []byte(k0)},
				}),
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(updater, updater.startSeq)

	seq3 := mgr.txnSeq.Add(1)
	updater.recordCommittedKeysLocked(seq3)
	mgr.unregisterActiveTxn(updater)
	mgr.activeTxnCount.Add(-1)

	s.mu.Lock()
	vK0, hasK0 := s.getKeyVerLocked(txnKeyID{collection: "cap", docID: k0})
	vK1, hasK1 := s.getKeyVerLocked(txnKeyID{collection: "cap", docID: k1})
	evictedAfterUpdate := s.evictedSeq
	s.mu.Unlock()

	if !hasK0 || vK0 != seq3 {
		t.Fatalf("updated key k0 entry = (%d, %v), want ver=%d", vK0, hasK0, seq3)
	}
	if !hasK1 || vK1 != 2 {
		t.Fatalf("existing sibling key k1 was evicted on in-place update: hasK1=%v ver=%d", hasK1, vK1)
	}
	if evictedAfterUpdate != 0 || cs.evictedSeqMax.Load() != 0 {
		t.Fatalf("updating existing key at hard cap advanced evictedSeq: shard=%d global=%d", evictedAfterUpdate, cs.evictedSeqMax.Load())
	}
	if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries {
		t.Fatalf("totalKeyVer changed on existing key update: got %d want %d", got, txnKeyVerHardMaxEntries)
	}

	// Inserting a genuinely NEW key at the hard cap must trigger eviction cleanly.
	inserter := &Transaction{
		manager:  mgr,
		startSeq: seq3,
		collections: map[string]*txnCollectionState{
			"cap": {
				name:      "cap",
				hasWrites: true,
				staged: testStagedFromMap(map[string]txnStagedWrite{
					kNew: {op: txnOpPut, docID: []byte(kNew)},
				}),
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(inserter, inserter.startSeq)

	seq4 := mgr.txnSeq.Add(1)
	inserter.recordCommittedKeysLocked(seq4)
	mgr.unregisterActiveTxn(inserter)
	mgr.activeTxnCount.Add(-1)

	s.mu.Lock()
	evictedAfterNew := s.evictedSeq
	vKNew, hasKNew := s.getKeyVerLocked(txnKeyID{collection: "cap", docID: kNew})
	s.mu.Unlock()
	if evictedAfterNew != seq4 || cs.evictedSeqMax.Load() != seq4 {
		t.Fatalf("new key at hard cap did not advance evictedSeq to %d: shard=%d global=%d", seq4, evictedAfterNew, cs.evictedSeqMax.Load())
	}
	if !hasKNew || vKNew != seq4 {
		t.Fatalf("kNew entry = (%d, %v), want ver=%d", vKNew, hasKNew, seq4)
	}

	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnKeyVerBelowThresholdShardAtGlobalCapW6C4(t *testing.T) {
	t.Run("empty_below_threshold_shard_advances_evictedSeq_without_overrun", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		oldTx := &Transaction{
			manager:     mgr,
			startSeq:    1,
			collections: map[string]*txnCollectionState{"col": {name: "col"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)

		cs := getTxnCommitState(mgr)
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries) // global cap completely full

		key := "k-empty-shard"
		shardIdx := txnKeyShardIndex("col", key)
		writer := &Transaction{
			manager:  mgr,
			startSeq: 1,
			collections: map[string]*txnCollectionState{
				"col": {
					name:      "col",
					hasWrites: true,
					staged: testStagedFromMap(map[string]txnStagedWrite{
						key: {op: txnOpPut, docID: []byte(key)},
					}),
				},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(writer, writer.startSeq)

		seq2 := mgr.txnSeq.Add(1)
		writer.recordCommittedKeysLocked(seq2)
		mgr.unregisterActiveTxn(writer)
		mgr.activeTxnCount.Add(-1)

		if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries {
			t.Fatalf("totalKeyVer = %d, want exactly %d (no unbudgeted insert)", got, txnKeyVerHardMaxEntries)
		}
		s := &cs.shards[shardIdx]
		s.mu.Lock()
		shardLen := s.entryCount
		shardEvicted := s.evictedSeq
		s.mu.Unlock()
		if shardLen != 0 {
			t.Fatalf("empty shard inserted unbudgeted key: len=%d", shardLen)
		}
		if shardEvicted != seq2 || cs.evictedSeqMax.Load() != seq2 {
			t.Fatalf("evictedSeq not advanced: shard=%d global=%d want=%d", shardEvicted, cs.evictedSeqMax.Load(), seq2)
		}
		if !oldTx.checkKeyVersionConflictLocked("col", key) {
			t.Fatalf("expected conservative conflict on key after shard evictedSeq advanced")
		}

		mgr.unregisterActiveTxn(oldTx)
		mgr.activeTxnCount.Add(-1)
	})

	t.Run("populated_below_threshold_shard_hard_evicts_and_stays_within_cap", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		oldTx := &Transaction{
			manager:     mgr,
			startSeq:    1,
			collections: map[string]*txnCollectionState{"col": {name: "col"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)

		// Find 3 keys in the same shard.
		targetShard := txnKeyShardIndex("col", "b-0")
		var k0, k1, k2 string
		k0 = "b-0"
		for i := 1; k1 == "" || k2 == ""; i++ {
			cand := fmt.Sprintf("b-%d", i)
			if txnKeyShardIndex("col", cand) != targetShard {
				continue
			}
			if k1 == "" {
				k1 = cand
			} else {
				k2 = cand
			}
		}

		cs := getTxnCommitState(mgr)
		s := &cs.shards[targetShard]
		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "col", docID: k0}, 2)
		s.setKeyVerLocked(txnKeyID{collection: "col", docID: k1}, 2)
		s.pruneAt = txnKeyVerShardMaxEntries // 1024 >> s.entryCount=2 (below threshold!)
		s.peakEntries = 2
		cs.markShardDirty(targetShard)
		s.mu.Unlock()
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)
		mgr.txnSeq.Store(2)

		writer := &Transaction{
			manager:  mgr,
			startSeq: 2,
			collections: map[string]*txnCollectionState{
				"col": {
					name:      "col",
					hasWrites: true,
					staged: testStagedFromMap(map[string]txnStagedWrite{
						k2: {op: txnOpPut, docID: []byte(k2)},
					}),
				},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(writer, writer.startSeq)

		seq3 := mgr.txnSeq.Add(1)
		writer.recordCommittedKeysLocked(seq3)
		mgr.unregisterActiveTxn(writer)
		mgr.activeTxnCount.Add(-1)

		if got := cs.totalKeyVer.Load(); got > txnKeyVerHardMaxEntries {
			t.Fatalf("totalKeyVer exceeded hard cap: got %d > %d", got, txnKeyVerHardMaxEntries)
		}
		s.mu.Lock()
		shardLen := s.entryCount
		shardEvicted := s.evictedSeq
		vK2, hasK2 := s.getKeyVerLocked(txnKeyID{collection: "col", docID: k2})
		s.mu.Unlock()
		if shardEvicted != seq3 || cs.evictedSeqMax.Load() != seq3 {
			t.Fatalf("expected hard eviction on below-threshold shard at global cap: shard=%d global=%d want=%d", shardEvicted, cs.evictedSeqMax.Load(), seq3)
		}
		if shardLen != 1 || !hasK2 || vK2 != seq3 {
			t.Fatalf("expected fresh shard with k2@%d: len=%d k2=(%d,%v)", seq3, shardLen, vK2, hasK2)
		}

		mgr.unregisterActiveTxn(oldTx)
		mgr.activeTxnCount.Add(-1)
	})
}

func TestTxnKeyVerConcurrentDisjointShardsCapEnforcedW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{"conc": {name: "conc"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Precompute 4 distinct keys per shard for 32 disjoint shards (0..31).
	const (
		numShards   = 32
		keysPerTx   = 4
		freeHeadway = 12
	)
	shardKeys := make([][]string, numShards)
	remaining := numShards * keysPerTx
	for i := 0; remaining > 0; i++ {
		k := fmt.Sprintf("ck-%d", i)
		idx := txnKeyShardIndex("conc", k)
		if idx < numShards && len(shardKeys[idx]) < keysPerTx {
			shardKeys[idx] = append(shardKeys[idx], k)
			remaining--
		}
	}

	cs := getTxnCommitState(mgr)
	cs.totalKeyVer.Store(txnKeyVerHardMaxEntries - freeHeadway)

	var (
		wg        sync.WaitGroup
		overCap   atomic.Bool
		maxSeen   atomic.Int64
		startGate = make(chan struct{})
	)
	// Concurrent observer continuously asserts totalKeyVer never exceeds hard cap.
	doneObs := make(chan struct{})
	var obsWG sync.WaitGroup
	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		for {
			cur := cs.totalKeyVer.Load()
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur > txnKeyVerHardMaxEntries {
				overCap.Store(true)
			}
			select {
			case <-doneObs:
				return
			default:
				runtime.Gosched()
			}
		}
	}()

	for sIdx := 0; sIdx < numShards; sIdx++ {
		wg.Add(1)
		go func(shard int) {
			defer wg.Done()
			writes := make(map[string]txnStagedWrite, keysPerTx)
			for _, k := range shardKeys[shard] {
				writes[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
			}
			tx := &Transaction{
				manager:  mgr,
				startSeq: 1,
				collections: map[string]*txnCollectionState{
					"conc": {name: "conc", hasWrites: true, staged: testStagedFromMap(writes)},
				},
			}
			mgr.activeTxnCount.Add(1)
			mgr.registerActiveTxn(tx, tx.startSeq)
			<-startGate
			seq := mgr.txnSeq.Add(1)
			tx.recordCommittedKeysLocked(seq)
			if cur := cs.totalKeyVer.Load(); cur > txnKeyVerHardMaxEntries {
				overCap.Store(true)
			}
			mgr.unregisterActiveTxn(tx)
			mgr.activeTxnCount.Add(-1)
		}(sIdx)
	}
	close(startGate)
	wg.Wait()
	close(doneObs)
	obsWG.Wait()

	if overCap.Load() || cs.totalKeyVer.Load() > txnKeyVerHardMaxEntries {
		t.Fatalf("totalKeyVer exceeded hard cap %d: maxSeen=%d final=%d", txnKeyVerHardMaxEntries, maxSeen.Load(), cs.totalKeyVer.Load())
	}
	// Every committed key must still cause a conflict for oldTx (via keyVer or evictedSeq).
	for sIdx := 0; sIdx < numShards; sIdx++ {
		for _, k := range shardKeys[sIdx] {
			if !oldTx.checkKeyVersionConflictLocked("conc", k) {
				t.Fatalf("lost conflict tracking for committed key %q on shard %d", k, sIdx)
			}
		}
	}

	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnKeyVerPeakEntriesResetAndCloseClearsRefsW6C4(t *testing.T) {
	// 1. Verify cs.reset() discards oversized map backing based on peakEntries even when current len <= threshold.
	cs := &txnCommitShardTable{}
	s := &cs.shards[0]
	s.setKeyVerLocked(txnKeyID{collection: "c", docID: "only-one"}, 5)
	s.peakEntries = txnKeyVerShardMaxEntries + 500
	cs.markShardDirty(0)
	cs.totalKeyVer.Store(1)
	cs.reset()
	if s.keyVersTbl.slots != nil || s.keyVersTbl.count != 0 || s.entryCount != 0 {
		t.Fatalf("expected oversized-peak shard table to be replaced with nil on reset")
	}
	if s.peakEntries != 0 || cs.totalKeyVer.Load() != 0 {
		t.Fatalf("expected peakEntries=0 totalKeyVer=0 after reset, got peak=%d total=%d", s.peakEntries, cs.totalKeyVer.Load())
	}

	// 2. Verify closeLocked clears tx.rowLockTable and tx.commitState after Abort and Commit.
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "refs")

	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if err := tx1.Abort(); err != nil {
		t.Fatalf("abort tx1: %v", err)
	}
	tx1.mu.Lock()
	if tx1.rowLockTable != nil || tx1.commitState != nil {
		tx1.mu.Unlock()
		t.Fatalf("expected nil rowLockTable/commitState after Abort, got (%v, %v)", tx1.rowLockTable, tx1.commitState)
	}
	tx1.mu.Unlock()

	tx2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.Insert("refs", []byte("r1"), []byte(`{"v":1}`)); err != nil {
		_ = tx2.Abort()
		t.Fatalf("insert tx2: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}
	tx2.mu.Lock()
	if tx2.rowLockTable != nil || tx2.commitState != nil {
		tx2.mu.Unlock()
		t.Fatalf("expected nil rowLockTable/commitState after Commit, got (%v, %v)", tx2.rowLockTable, tx2.commitState)
	}
	tx2.mu.Unlock()
}

func TestTxnKeyVerInsertBatchDoesNotPinIDSlabW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "slab_pin")

	// Keep an observer open so committed keys are retained in s.keyVerByCol.
	observer, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin observer: %v", err)
	}
	defer func() { _ = observer.Abort() }()

	writer, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	const nRows = 1024
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("slab-row-%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"i":%d}`, i))
	}
	if err := writer.InsertBatch("slab_pin", ids, docs); err != nil {
		_ = writer.Abort()
		t.Fatalf("InsertBatch: %v", err)
	}

	// Capture the contiguous [slabStart, slabEnd) address span of InsertBatch's idSlab.
	var slabStart, slabEnd uintptr
	writer.mu.Lock()
	st := writer.collectionState("slab_pin")
	st.staged.forEachWrite(func(_ string, w txnStagedWrite) bool {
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
	if slabStart == 0 || slabEnd <= slabStart {
		_ = writer.Abort()
		t.Fatalf("failed to capture idSlab range: [%#x, %#x)", slabStart, slabEnd)
	}

	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	cs := getTxnCommitState(mgr)
	seen := 0
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		for _, sl := range s.keyVersTbl.slots {
			if sl.tag == 0 || s.keyVersTbl.slotColName(sl) != "slab_pin" {
				continue
			}
			seen++
			ptr := uintptr(unsafe.Pointer(unsafe.StringData(sl.docKey)))
			if ptr >= slabStart && ptr < slabEnd {
				s.mu.Unlock()
				t.Fatalf("retained keyVer docID %q points inside InsertBatch idSlab [%#x, %#x): ptr=%#x", sl.docKey, slabStart, slabEnd, ptr)
			}
		}
		s.mu.Unlock()
	}
	if seen != nRows {
		t.Fatalf("retained keyVer count for slab_pin = %d, want %d", seen, nRows)
	}

	// Now update EXISTING keys in s.keyVerByCol via a second InsertBatch (delete then
	// InsertBatch re-inserting the same IDs so the staged keys live in a brand-new
	// idSlab and hit the exists == true branch in recordCommittedKeysIntoLockedShards).
	delTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin delTx: %v", err)
	}
	for i := 0; i < nRows; i++ {
		if _, err := delTx.Delete("slab_pin", ids[i]); err != nil {
			_ = delTx.Abort()
			t.Fatalf("Delete %d: %v", i, err)
		}
	}
	if err := delTx.Commit(ctx); err != nil {
		t.Fatalf("delTx Commit: %v", err)
	}

	writer2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer2: %v", err)
	}
	if err := writer2.InsertBatch("slab_pin", ids, docs); err != nil {
		_ = writer2.Abort()
		t.Fatalf("writer2 InsertBatch: %v", err)
	}
	var slab2Start, slab2End uintptr
	writer2.mu.Lock()
	st2 := writer2.collectionState("slab_pin")
	st2.staged.forEachWrite(func(_ string, w txnStagedWrite) bool {
		ptr := uintptr(unsafe.Pointer(unsafe.SliceData(w.docID)))
		end := ptr + uintptr(len(w.docID))
		if slab2Start == 0 || ptr < slab2Start {
			slab2Start = ptr
		}
		if end > slab2End {
			slab2End = end
		}
		return true
	})
	writer2.mu.Unlock()
	if err := writer2.Commit(ctx); err != nil {
		t.Fatalf("writer2 Commit: %v", err)
	}

	seen2 := 0
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		for _, sl := range s.keyVersTbl.slots {
			if sl.tag == 0 || s.keyVersTbl.slotColName(sl) != "slab_pin" {
				continue
			}
			seen2++
			ptr := uintptr(unsafe.Pointer(unsafe.StringData(sl.docKey)))
			if (ptr >= slabStart && ptr < slabEnd) || (ptr >= slab2Start && ptr < slab2End) {
				s.mu.Unlock()
				t.Fatalf("existing-key update replaced keyVer docID %q with slab pointer %#x", sl.docKey, ptr)
			}
		}
		s.mu.Unlock()
	}
	if seen2 != nRows {
		t.Fatalf("retained keyVer count after existing-key InsertBatch = %d, want %d", seen2, nRows)
	}
}

func TestTxnRowLockShardIdleResetReleasesOversizedMapW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "rl_reset")

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}

	// Acquire >1024 row locks that hash to shard 0, plus 1 lock that hashes to shard 1.
	const targetHot = txnRowLockShardIdleResetPeakThreshold + 16
	hotCount := 0
	smallDone := false
	for i := 0; hotCount < targetHot || !smallDone; i++ {
		id := []byte(fmt.Sprintf("rl-%d", i))
		shard := txnRowLockShardIndex(txnKeyID{collection: "rl_reset", docID: string(id)})
		if shard == 0 && hotCount < targetHot {
			if acq, err := tx.LockKey(ctx, "rl_reset", id, RowLockModeUpdate, false, false); err != nil || !acq {
				_ = tx.Abort()
				t.Fatalf("LockKey shard0 #%d: acq=%v err=%v", hotCount, acq, err)
			}
			hotCount++
		} else if shard == 1 && !smallDone {
			if acq, err := tx.LockKey(ctx, "rl_reset", id, RowLockModeUpdate, false, false); err != nil || !acq {
				_ = tx.Abort()
				t.Fatalf("LockKey shard1: acq=%v err=%v", acq, err)
			}
			smallDone = true
		}
	}

	tbl := getRowLockTable(mgr)
	tbl.shards[0].mu.Lock()
	peak0Before := tbl.shards[0].peakEntries
	tbl.shards[0].mu.Unlock()
	if peak0Before != targetHot {
		_ = tx.Abort()
		t.Fatalf("shard 0 peakEntries before close = %d, want %d", peak0Before, targetHot)
	}

	// Closing the sole active transaction triggers resetTxnVersionTrackingLocked -> resetIdleOversized.
	if err := tx.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}

	tbl.shards[0].mu.Lock()
	locks0Nil := tbl.shards[0].locks == nil
	peak0After := tbl.shards[0].peakEntries
	tbl.shards[0].mu.Unlock()
	if !locks0Nil || peak0After != 0 {
		t.Fatalf("oversized shard 0 not released on idle reset: locksNil=%v peak=%d", locks0Nil, peak0After)
	}

	tbl.shards[1].mu.Lock()
	locks1NonNil := tbl.shards[1].locks != nil
	tbl.shards[1].mu.Unlock()
	if !locks1NonNil {
		t.Fatalf("small shard 1 map unexpectedly discarded on idle reset")
	}
}

func TestTxnInFlightShardIdleResetReleasesOversizedMapW6C4(t *testing.T) {
	cs := &txnCommitShardTable{}
	slot := &txnInFlightSlot{}

	// Populate shard 0 above 1024 peak and drain to empty.
	s0 := &cs.shards[0]
	s0.mu.Lock()
	for i := 0; i < txnKeyVerShardMaxEntries+16; i++ {
		s0.inFlight.set("if_reset", fmt.Sprintf("k-%d", i), slot)
		if n := s0.inFlight.len(); n > s0.inFlightPeak {
			s0.inFlightPeak = n
		}
	}
	s0.inFlight.clearAll()
	cs.markShardDirty(0)
	s0.mu.Unlock()

	// Populate shard 1 with small peak (1) and drain to empty.
	s1 := &cs.shards[1]
	s1.mu.Lock()
	s1.inFlight.set("if_reset", "small", slot)
	s1.inFlightPeak = 1
	s1.inFlight.clearAll()
	cs.markShardDirty(1)
	s1.mu.Unlock()

	cs.reset()

	s0.mu.Lock()
	inFlight0Nil := s0.inFlight.slots == nil
	peak0 := s0.inFlightPeak
	s0.mu.Unlock()
	if !inFlight0Nil || peak0 != 0 {
		t.Fatalf("oversized inFlight shard 0 not released on idle reset: nil=%v peak=%d", inFlight0Nil, peak0)
	}

	s1.mu.Lock()
	inFlight1NonNil := s1.inFlight.slots != nil
	s1.mu.Unlock()
	if !inFlight1NonNil {
		t.Fatalf("small inFlight shard 1 map unexpectedly discarded on idle reset")
	}
}

func TestTxnKeyVerCrossShardStaleReclaimAtGlobalCapW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(10)
	defer mgr.resetTxnVersionTrackingLocked()

	// Active transaction starts at seq 10, so entries with ver <= 10 on other
	// shards are stale and reclaimable, while entries with ver > 10 are live.
	activeTx := &Transaction{
		manager:     mgr,
		startSeq:    10,
		collections: map[string]*txnCollectionState{"col": {name: "col"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(activeTx, activeTx.startSeq)

	// Pick destination key on shard dstShard and stale keys on a different shard staleShard.
	dstKey := "dst-live-key"
	dstShard := txnKeyShardIndex("col", dstKey)
	var liveKeyOnDst, staleKeyOnOther string
	staleShard := (dstShard + 1) & (txnKeyVerShards - 1)
	for i := 0; liveKeyOnDst == "" || staleKeyOnOther == ""; i++ {
		cand := fmt.Sprintf("probe-%d", i)
		idx := txnKeyShardIndex("col", cand)
		if idx == dstShard && cand != dstKey && liveKeyOnDst == "" {
			liveKeyOnDst = cand
		} else if idx == staleShard && staleKeyOnOther == "" {
			staleKeyOnOther = cand
		}
	}

	cs := getTxnCommitState(mgr)
	// Destination shard holds ONLY a live entry (ver 11 > 10) — cannot reclaim locally.
	cs.shards[dstShard].mu.Lock()
	cs.shards[dstShard].setKeyVerLocked(txnKeyID{collection: "col", docID: liveKeyOnDst}, 11)
	cs.shards[dstShard].pruneAt = txnKeyVerShardMaxEntries
	cs.markShardDirty(dstShard)
	cs.shards[dstShard].mu.Unlock()

	// Other shard holds stale entries (ver 5 <= 10) — reclaimable via cross-shard TryLock pass.
	cs.shards[staleShard].mu.Lock()
	cs.shards[staleShard].setKeyVerLocked(txnKeyID{collection: "col", docID: staleKeyOnOther}, 5)
	cs.shards[staleShard].pruneAt = txnKeyVerShardMaxEntries
	cs.markShardDirty(staleShard)
	cs.shards[staleShard].mu.Unlock()

	cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)
	mgr.txnSeq.Store(11)

	writer := &Transaction{
		manager:  mgr,
		startSeq: 11,
		collections: map[string]*txnCollectionState{
			"col": {
				name:      "col",
				hasWrites: true,
				staged: testStagedFromMap(map[string]txnStagedWrite{
					dstKey: {op: txnOpPut, docID: []byte(dstKey)},
				}),
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer, writer.startSeq)

	seq12 := mgr.txnSeq.Add(1)
	writer.recordCommittedKeysLocked(seq12)
	mgr.unregisterActiveTxn(writer)
	mgr.activeTxnCount.Add(-1)

	// Stale entry on staleShard must have been reclaimed and NO eviction watermark advanced.
	if got := cs.evictedSeqMax.Load(); got != 0 {
		t.Fatalf("premature global eviction despite reclaimable stale shard: evictedSeqMax=%d", got)
	}
	cs.shards[dstShard].mu.Lock()
	dstEvicted := cs.shards[dstShard].evictedSeq
	vDst, hasDst := cs.shards[dstShard].getKeyVerLocked(txnKeyID{collection: "col", docID: dstKey})
	vLive, hasLive := cs.shards[dstShard].getKeyVerLocked(txnKeyID{collection: "col", docID: liveKeyOnDst})
	cs.shards[dstShard].mu.Unlock()
	if dstEvicted != 0 {
		t.Fatalf("premature destination shard eviction: dstEvicted=%d", dstEvicted)
	}
	if !hasDst || vDst != seq12 {
		t.Fatalf("dstKey not recorded after cross-shard reclaim: (%d, %v)", vDst, hasDst)
	}
	if !hasLive || vLive != 11 {
		t.Fatalf("live entry on destination shard was unexpectedly evicted: (%d, %v)", vLive, hasLive)
	}

	cs.shards[staleShard].mu.Lock()
	staleRemaining := cs.shards[staleShard].entryCount
	cs.shards[staleShard].mu.Unlock()
	if staleRemaining != 0 {
		t.Fatalf("stale shard entries not reclaimed: remaining=%d", staleRemaining)
	}
	if got := cs.totalKeyVer.Load(); got > txnKeyVerHardMaxEntries {
		t.Fatalf("totalKeyVer exceeded cap: %d > %d", got, txnKeyVerHardMaxEntries)
	}

	mgr.unregisterActiveTxn(activeTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnIdleResetSkipsCleanShardsW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "idle_dirty")
	tbl := getRowLockTable(mgr)
	cs := getTxnCommitState(mgr)

	// 1. Lone read-only transaction close must touch 0 shards on both tables.
	// Hold locks on clean shards 7 (row locks) and 11 (commit keyVer); if reset
	// swept all 64 shards it would block here.
	roTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin roTx: %v", err)
	}
	tbl.shards[7].mu.Lock()
	cs.shards[11].mu.Lock()
	done := make(chan error, 1)
	go func() {
		done <- roTx.Abort()
	}()
	select {
	case err := <-done:
		cs.shards[11].mu.Unlock()
		tbl.shards[7].mu.Unlock()
		if err != nil {
			t.Fatalf("roTx.Abort: %v", err)
		}
	case <-time.After(2 * time.Second):
		cs.shards[11].mu.Unlock()
		tbl.shards[7].mu.Unlock()
		t.Fatalf("lone read-only transaction close blocked on clean shard mutex (full 64-shard sweep occurred)")
	}

	// 2. Dirty shards (watermarks, keyVer, oversized inFlight, oversized row-lock maps)
	// must still be completely cleaned up when the last transaction closes.
	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	// Dirty commit shard 3 with keyVer + evictedSeq + oversized empty inFlight.
	cs.shards[3].mu.Lock()
	cs.shards[3].setKeyVerLocked(txnKeyID{collection: "idle_dirty", docID: "d1"}, 9)
	cs.shards[3].peakEntries = txnKeyVerShardMaxEntries + 10
	cs.shards[3].evictedSeq = 9
	cs.shards[3].inFlight.set("idle_dirty", "d1", &txnInFlightSlot{})
	cs.shards[3].inFlight.clearAll()
	cs.shards[3].inFlightPeak = txnKeyVerShardMaxEntries + 10
	cs.markShardDirty(3)
	cs.shards[3].mu.Unlock()
	cs.recordEvictedSeq(9)
	cs.totalKeyVer.Add(1)

	// Dirty row-lock shard 5 with oversized peak (> 1024) via real lock + release on abort.
	const targetLocks = txnRowLockShardIdleResetPeakThreshold + 5
	for i, n := 0, 0; n < targetLocks; i++ {
		id := []byte(fmt.Sprintf("d5-%d", i))
		if txnRowLockShardIndex(txnKeyID{collection: "idle_dirty", docID: string(id)}) != 5 {
			continue
		}
		if acq, err := tx.LockKey(ctx, "idle_dirty", id, RowLockModeUpdate, false, false); err != nil || !acq {
			_ = tx.Abort()
			t.Fatalf("LockKey d5 #%d: acq=%v err=%v", n, acq, err)
		}
		n++
	}

	// Closing tx drops activeTxnCount to 0 -> triggers resetTxnVersionTrackingLocked().
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx.Abort: %v", err)
	}

	cs.shards[3].mu.Lock()
	kv3Nil := cs.shards[3].keyVersTbl.count == 0 && cs.shards[3].entryCount == 0
	if3Nil := cs.shards[3].inFlight.slots == nil
	ev3 := cs.shards[3].evictedSeq
	peak3 := cs.shards[3].peakEntries
	ifPeak3 := cs.shards[3].inFlightPeak
	cs.shards[3].mu.Unlock()
	if !kv3Nil || !if3Nil || ev3 != 0 || peak3 != 0 || ifPeak3 != 0 {
		t.Fatalf("dirty commit shard 3 not cleaned: kvNil=%v ifNil=%v ev=%d peak=%d ifPeak=%d", kv3Nil, if3Nil, ev3, peak3, ifPeak3)
	}
	if cs.evictedSeqMax.Load() != 0 || cs.totalKeyVer.Load() != 0 || cs.dirtyMask.Load() != 0 {
		t.Fatalf("commit table not clean after reset: evictedMax=%d total=%d dirtyMask=%#x", cs.evictedSeqMax.Load(), cs.totalKeyVer.Load(), cs.dirtyMask.Load())
	}

	tbl.shards[5].mu.Lock()
	locks5Nil := tbl.shards[5].locks == nil
	peak5 := tbl.shards[5].peakEntries
	tbl.shards[5].mu.Unlock()
	if !locks5Nil || peak5 != 0 || tbl.dirtyMask.Load() != 0 {
		t.Fatalf("dirty row-lock shard 5 not cleaned: locksNil=%v peak=%d dirtyMask=%#x", locks5Nil, peak5, tbl.dirtyMask.Load())
	}
}

func TestTxnCollectionVerMonotonicOutOfOrderRLockW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(10)
	defer mgr.resetTxnVersionTrackingLocked()

	ssiTx := &Transaction{
		manager:  mgr,
		opts:     TransactionOptions{Isolation: IsolationSerializable},
		startSeq: 10,
		collections: map[string]*txnCollectionState{
			"orders": {name: "orders", scanned: true},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(ssiTx, ssiTx.startSeq)

	txHigh := &Transaction{
		manager:  mgr,
		startSeq: 9,
		collections: map[string]*txnCollectionState{
			"orders": {
				name:      "orders",
				hasWrites: true,
				staged:    testStagedFromMap(map[string]txnStagedWrite{"k2": {op: txnOpPut, docID: []byte("k2")}}),
			},
		},
	}
	txLow := &Transaction{
		manager:  mgr,
		startSeq: 9,
		collections: map[string]*txnCollectionState{
			"orders": {
				name:      "orders",
				hasWrites: true,
				staged:    testStagedFromMap(map[string]txnStagedWrite{"k1": {op: txnOpPut, docID: []byte("k1")}}),
			},
		},
	}

	cs := getTxnCommitState(mgr)
	// Out-of-order RLock finishInFlight arrival: higher seq=11 enters colVerMu first,
	// then lower seq=10 enters second and must NOT regress collectionVer["orders"].
	cs.colVerMu.Lock()
	txHigh.recordCommittedCollectionsLocked(cs, 11)
	txLow.recordCommittedCollectionsLocked(cs, 10)
	gotColVer := cs.collectionVer["orders"]
	cs.colVerMu.Unlock()

	if gotColVer != 11 {
		t.Fatalf("collectionVer[orders] regressed on out-of-order lower seq: got %d want 11", gotColVer)
	}
	if !ssiTx.checkCollectionVersionConflictLocked("orders") {
		t.Fatalf("IsolationSerializable tx at startSeq=10 missed seq=11 commit after out-of-order seq=10 update")
	}

	// Out-of-order lower seq on an existing keyVer entry must also not regress e.ver.
	mgr.activeTxnCount.Add(1)
	txHigh.recordCommittedKeysLocked(11)
	txHigh.recordCommittedKeysLocked(9)
	idx := txnKeyShardIndex("orders", "k2")
	cs.shards[idx].mu.Lock()
	ver, hasK2 := cs.shards[idx].getKeyVerLocked(txnKeyID{collection: "orders", docID: "k2"})
	cs.shards[idx].mu.Unlock()
	if !hasK2 || ver != 11 {
		t.Fatalf("keyVer[orders/k2] regressed on out-of-order lower seq: (%d, %v) want ver=11", ver, hasK2)
	}

	mgr.activeTxnCount.Add(-1)
	mgr.unregisterActiveTxn(ssiTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnKeyVerBoundedCrossShardReclaimLivePinnedW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(2)
	defer mgr.resetTxnVersionTrackingLocked()

	// Long-lived transaction pins all ver=2 entries as live across all 64 shards.
	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{"pin": {name: "pin"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	cs := getTxnCommitState(mgr)
	// Seed 1 live entry in every shard (0..63) and set totalKeyVer to hard cap.
	seeded := 0
	for i := 0; seeded < txnKeyVerShards; i++ {
		k := fmt.Sprintf("live-%d", i)
		idx := txnKeyShardIndex("pin", k)
		cs.shards[idx].mu.Lock()
		if cs.shards[idx].entryCount == 0 {
			cs.shards[idx].setKeyVerLocked(txnKeyID{collection: "pin", docID: k}, 2)
			cs.shards[idx].pruneAt = txnKeyVerShardMaxEntries
			cs.markShardDirty(idx)
			seeded++
		}
		cs.shards[idx].mu.Unlock()
	}
	cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)
	cs.reclaimShardScans.Store(0)

	// Build a 256-key multi-shard commit (4 new keys per shard across all 64 shards).
	const keysPerShard = 4
	writes := make(map[string]txnStagedWrite, txnKeyVerShards*keysPerShard)
	counts := [txnKeyVerShards]int{}
	rem := txnKeyVerShards * keysPerShard
	for i := 0; rem > 0; i++ {
		k := fmt.Sprintf("new-%d", i)
		idx := txnKeyShardIndex("pin", k)
		if counts[idx] < keysPerShard {
			counts[idx]++
			writes[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
			rem--
		}
	}

	writer := &Transaction{
		manager:  mgr,
		startSeq: 2,
		collections: map[string]*txnCollectionState{
			"pin": {name: "pin", hasWrites: true, staged: testStagedFromMap(writes)},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer, writer.startSeq)

	seq3 := mgr.txnSeq.Add(1)
	writer.recordCommittedKeysLocked(seq3)
	mgr.unregisterActiveTxn(writer)
	mgr.activeTxnCount.Add(-1)

	scans := cs.reclaimShardScans.Load()
	if scans > txnKeyVerShards {
		t.Fatalf("cross-shard reclaim scans not bounded per commit pass: scans=%d > %d", scans, txnKeyVerShards)
	}
	if got := cs.totalKeyVer.Load(); got > txnKeyVerHardMaxEntries {
		t.Fatalf("totalKeyVer exceeded hard cap: got %d > %d", got, txnKeyVerHardMaxEntries)
	}

	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnHooklessManagerNoGlobalRegistryAndCloseWakesWaitersW6C4(t *testing.T) {
	// 1. A hookless manager dropped without Close() stores its tables strictly
	// on its own atomic.Pointer fields with zero global registry involvement.
	hookless := &CollectionManager{}
	cs := getTxnCommitState(hookless)
	if hookless.txnCommitShards.Load() != cs {
		t.Fatalf("hookless manager did not store commit shard table on m.txnCommitShards")
	}
	// Post-close/hookless getRowLockTable returns a retired table without storing.
	retiredTbl := getRowLockTable(hookless)
	if hookless.txnRowLocks.Load() != nil {
		t.Fatalf("hookless manager unexpectedly stored txnRowLocks while closing/db==nil")
	}
	if _, _, _, closed := retiredTbl.tryAcquireCore(txnKeyID{collection: "c", docID: "1"}, &Transaction{}, RowLockModeUpdate, true); !closed {
		t.Fatalf("expected retired row-lock table for hookless nil-db manager")
	}

	// 2. Real open manager wakes blocked row-lock waiters on Close() and detaches m.txnRowLocks.
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileNoWALFast, t.TempDir()))
	if err != nil {
		t.Fatalf("open semantic db: %v", err)
	}
	t.Cleanup(func() { _ = pubDB.Close() })
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wake_close"}); err != nil {
		t.Fatalf("create collection: %v", err)
	}

	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	tx2, err := mgr.BeginTransaction()
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("begin tx2: %v", err)
	}
	ctx := context.Background()
	if acq, err := tx1.LockKey(ctx, "wake_close", []byte("k1"), RowLockModeUpdate, false, false); err != nil || !acq {
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("tx1 LockKey: acq=%v err=%v", acq, err)
	}

	waitDone := make(chan error, 1)
	go func() {
		_, lockErr := tx2.LockKey(ctx, "wake_close", []byte("k1"), RowLockModeUpdate, false, false)
		waitDone <- lockErr
	}()
	// Wait until tx2 is actively waiting in the row-lock table.
	tbl := mgr.txnRowLocks.Load()
	if tbl == nil {
		t.Fatalf("expected mgr.txnRowLocks to be populated while lock is held")
	}
	deadline := time.Now().Add(2 * time.Second)
	for tbl.waiterCount.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for tx2 to block on row lock")
		}
		time.Sleep(time.Millisecond)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	select {
	case err := <-waitDone:
		if !errors.Is(err, backenddb.ErrClosed) {
			t.Fatalf("waiter after mgr.Close returned %v, want ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("row-lock waiter not woken by mgr.Close()")
	}
	if mgr.txnRowLocks.Load() != nil {
		t.Fatalf("expected mgr.txnRowLocks == nil after mgr.Close()")
	}
	_ = tx1.Abort()
	_ = tx2.Abort()
}

func TestTxnKeyVerEmptyDstShardRecoversFromPopulatedShardAtCapW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(2)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{"rec": {name: "rec"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Pick two keys on distinct shards A and B, plus an unrelated key on shard B.
	kA := "key-shard-a"
	shardA := txnKeyShardIndex("rec", kA)
	shardB := (shardA + 1) & (txnKeyVerShards - 1)
	var kB, kBUnrelated string
	for i := 0; kB == "" || kBUnrelated == ""; i++ {
		cand := fmt.Sprintf("key-b-%d", i)
		if txnKeyShardIndex("rec", cand) != shardB {
			continue
		}
		if kB == "" {
			kB = cand
		} else {
			kBUnrelated = cand
		}
	}

	cs := getTxnCommitState(mgr)
	// All capacity pinned on shard A (live ver=2 > oldTx.startSeq=1); shard B is empty.
	cs.shards[shardA].mu.Lock()
	cs.shards[shardA].setKeyVerLocked(txnKeyID{collection: "rec", docID: kA}, 2)
	cs.shards[shardA].pruneAt = txnKeyVerShardMaxEntries
	cs.markShardDirty(shardA)
	cs.shards[shardA].mu.Unlock()
	cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)

	writer := &Transaction{
		manager:  mgr,
		startSeq: 2,
		collections: map[string]*txnCollectionState{
			"rec": {
				name:      "rec",
				hasWrites: true,
				staged: testStagedFromMap(map[string]txnStagedWrite{
					kB: {op: txnOpPut, docID: []byte(kB)},
				}),
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer, writer.startSeq)

	seq3 := mgr.txnSeq.Add(1)
	writer.recordCommittedKeysLocked(seq3)
	mgr.unregisterActiveTxn(writer)
	mgr.activeTxnCount.Add(-1)

	// Shard A should have been evicted to recover capacity, while shard B recorded
	// kB cleanly WITHOUT bumping shard B's eviction watermark.
	cs.shards[shardA].mu.Lock()
	aLen := cs.shards[shardA].entryCount
	aEvicted := cs.shards[shardA].evictedSeq
	cs.shards[shardA].mu.Unlock()
	if aLen != 0 || aEvicted != seq3 {
		t.Fatalf("expected shard A to be hard-evicted: len=%d evictedSeq=%d want (0, %d)", aLen, aEvicted, seq3)
	}

	cs.shards[shardB].mu.Lock()
	bEvicted := cs.shards[shardB].evictedSeq
	vB, hasB := cs.shards[shardB].getKeyVerLocked(txnKeyID{collection: "rec", docID: kB})
	cs.shards[shardB].mu.Unlock()
	if bEvicted != 0 {
		t.Fatalf("empty shard B unexpectedly bumped its eviction watermark: got %d want 0", bEvicted)
	}
	if !hasB || vB != seq3 {
		t.Fatalf("shard B failed to record exact key version for kB: (%d, %v) want ver=%d", vB, hasB, seq3)
	}
	if oldTx.checkKeyVersionConflictLocked("rec", kBUnrelated) {
		t.Fatalf("false conflict on unrelated key %q in shard B", kBUnrelated)
	}
	if !oldTx.checkKeyVersionConflictLocked("rec", kB) {
		t.Fatalf("expected true conflict on modified key %q in shard B", kB)
	}
	if !oldTx.checkKeyVersionConflictLocked("rec", kA) {
		t.Fatalf("expected conflict on evicted key %q in shard A", kA)
	}
	if got := cs.totalKeyVer.Load(); got > txnKeyVerHardMaxEntries {
		t.Fatalf("totalKeyVer exceeded hard cap: %d > %d", got, txnKeyVerHardMaxEntries)
	}

	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)
}

func TestTxnInsertBatchDocChunksBounded64KiBW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "chunked_docs")

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}

	// Stage 256 docs of ~1 KiB each (> 256 KiB total) so InsertBatch must split
	// documents across >= 4 independent <= 64 KiB chunks.
	const nRows = 256
	pad := bytes.Repeat([]byte("x"), 1000)
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("chunk-row-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"i":%04d,"p":"%s"}`, i, pad))
	}
	if err := tx.InsertBatch("chunked_docs", ids, docs); err != nil {
		_ = tx.Abort()
		t.Fatalf("InsertBatch: %v", err)
	}

	// Group staged documents into contiguous backing-array intervals and verify
	// every chunk span is <= txnInsertBatchDocChunkBytes (64 KiB) and multiple
	// independent chunks were allocated.
	type span struct {
		start uintptr
		end   uintptr
	}
	spans := make([]span, 0, nRows)
	tx.mu.Lock()
	st := tx.collectionState("chunked_docs")
	for i := 0; i < nRows; i++ {
		k := string(ids[i])
		w, ok := st.staged.getWriteBytes(ids[i])
		if !ok {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("missing staged write %q", k)
		}
		if cap(w.document) != len(w.document) {
			tx.mu.Unlock()
			_ = tx.Abort()
			t.Fatalf("doc %q not cap-clamped: len=%d cap=%d", k, len(w.document), cap(w.document))
		}
		p := uintptr(unsafe.Pointer(unsafe.SliceData(w.document)))
		spans = append(spans, span{start: p, end: p + uintptr(len(w.document))})
	}
	tx.mu.Unlock()

	// Sort spans by start address and merge strictly contiguous slices belonging
	// to the same backing chunk.
	for i := 1; i < len(spans); i++ {
		for j := i; j > 0 && spans[j].start < spans[j-1].start; j-- {
			spans[j], spans[j-1] = spans[j-1], spans[j]
		}
	}
	chunks := make([]span, 0, 8)
	for _, sp := range spans {
		if len(chunks) > 0 && sp.start == chunks[len(chunks)-1].end {
			chunks[len(chunks)-1].end = sp.end
		} else {
			chunks = append(chunks, sp)
		}
	}
	if len(chunks) < 4 {
		_ = tx.Abort()
		t.Fatalf("expected >= 4 independent <= 64 KiB doc chunks for >256 KiB batch, got %d", len(chunks))
	}
	for idx, c := range chunks {
		size := c.end - c.start
		if size > txnInsertBatchDocChunkBytes {
			_ = tx.Abort()
			t.Fatalf("chunk %d exceeded %d bytes: got %d", idx, txnInsertBatchDocChunkBytes, size)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	col, err := mgr.OpenCollection("chunked_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < nRows; i++ {
		got, err := col.Get(ids[i])
		if err != nil || !bytes.Equal(got, docs[i]) {
			t.Fatalf("row %d mismatch: err=%v len=%d wantLen=%d", i, err, len(got), len(docs[i]))
		}
	}
}

func TestTxnNativeCutAlignedWithMVCCSeqW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "seq_align")

	seed, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("seed begin: %v", err)
	}
	if _, err := seed.Insert("seq_align", []byte("k1"), []byte(`{"v":1}`)); err != nil {
		_ = seed.Abort()
		t.Fatalf("seed insert: %v", err)
	}
	if err := seed.Commit(ctx); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// txBefore opens strictly before writer commits (sees v=1); must later get ErrTxnConflict.
	txBefore, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("begin txBefore: %v", err)
	}
	if doc, err := txBefore.Get("seq_align", []byte("k1")); err != nil || string(doc) != `{"v":1}` {
		_ = txBefore.Abort()
		t.Fatalf("txBefore Get = (%q, %v), want v=1", doc, err)
	}

	// rcTx opens before writer and will call RefreshSnapshot while writer is
	// paused between native cut install and txnSeq.Add(1).
	rcTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = txBefore.Abort()
		t.Fatalf("begin rcTx: %v", err)
	}
	if doc, err := rcTx.Get("seq_align", []byte("k1")); err != nil || string(doc) != `{"v":1}` {
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("rcTx initial Get = (%q, %v), want v=1", doc, err)
	}

	writer, err := mgr.BeginTransaction()
	if err != nil {
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := writer.Replace("seq_align", []byte("k1"), []byte(`{"v":2}`)); err != nil {
		_ = writer.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("writer replace: %v", err)
	}

	installed := make(chan struct{})
	release := make(chan struct{})
	writer.setTestBeforeNativeSeqBump(func() {
		close(installed)
		<-release
	})

	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.Commit(ctx) }()

	// Wait until writer has logically installed the v=2 cut and is paused right
	// before txnSeq.Add(1) while holding nativeSeqFence.Lock().
	<-installed
	seqBeforeBump := mgr.txnSeq.Load()

	type beginRes struct {
		tx  *Transaction
		err error
	}
	beginDone := make(chan beginRes, 1)
	go func() {
		tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
		beginDone <- beginRes{tx: tx, err: bErr}
	}()
	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- rcTx.RefreshSnapshot()
	}()

	// Neither reader should slip through with old seqBeforeBump while v=2 cut is installed.
	select {
	case r := <-beginDone:
		close(release)
		if r.tx != nil {
			_ = r.tx.Abort()
		}
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("BeginTransaction bypassed nativeSeqFence before txnSeq bump (seq=%d)", seqBeforeBump)
	case err := <-refreshDone:
		close(release)
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("RefreshSnapshot bypassed nativeSeqFence before txnSeq bump (err=%v)", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(release)
	if err := <-writerDone; err != nil {
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("writer commit: %v", err)
	}
	writerSeq := mgr.txnSeq.Load()
	if writerSeq <= seqBeforeBump {
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("expected txnSeq to advance past %d, got %d", seqBeforeBump, writerSeq)
	}

	br := <-beginDone
	if br.err != nil {
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("reader BeginTransaction: %v", br.err)
	}
	if err := <-refreshDone; err != nil {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("rcTx RefreshSnapshot: %v", err)
	}

	// Invariant 1 (no false ErrTxnConflict): both readers observed v=2 AND got
	// startSeq >= writerSeq, so subsequent writes to k1 succeed without false conflict.
	if doc, err := br.tx.Get("seq_align", []byte("k1")); err != nil || string(doc) != `{"v":2}` {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("br.tx Get = (%q, %v), want v=2", doc, err)
	}
	if br.tx.startSeq < writerSeq {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("br.tx startSeq=%d < writerSeq=%d", br.tx.startSeq, writerSeq)
	}
	if doc, err := rcTx.Get("seq_align", []byte("k1")); err != nil || string(doc) != `{"v":2}` {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("rcTx Get after refresh = (%q, %v), want v=2", doc, err)
	}
	if rcTx.startSeq < writerSeq {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("rcTx startSeq=%d < writerSeq=%d", rcTx.startSeq, writerSeq)
	}

	if _, err := br.tx.Replace("seq_align", []byte("k1"), []byte(`{"v":3}`)); err != nil {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("br.tx replace: %v", err)
	}
	if err := br.tx.Commit(ctx); err != nil {
		_ = txBefore.Abort()
		_ = rcTx.Abort()
		t.Fatalf("br.tx commit (false ErrTxnConflict check): %v", err)
	}
	_ = rcTx.Abort()

	// Invariant 2 (no missed snapshot-isolation conflict): txBefore saw v=1 at
	// startSeq < writerSeq and MUST fail with ErrTxnConflict when replacing k1.
	if _, err := txBefore.Replace("seq_align", []byte("k1"), []byte(`{"v":99}`)); err != nil {
		_ = txBefore.Abort()
		t.Fatalf("txBefore replace: %v", err)
	}
	if err := txBefore.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("txBefore commit = %v, want ErrTxnConflict", err)
	}
}

type w6c4SkipBeforeDurableWaitCore struct {
	backenddb.NativeConditionalTxn
	injectErr error
}

func (w *w6c4SkipBeforeDurableWaitCore) CommitNative(pub *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (backenddb.NativePublicationResult, error) {
	// Skip native.BeforeDurableWait to exercise the post-CommitNative fallback
	// path when LogicalInstalled == true and CommitNative returns an error.
	if pub != nil {
		pub.BeforeDurableWait = nil
	}
	res, err := w.NativeConditionalTxn.CommitNative(pub, intent, sync)
	if err != nil {
		return res, err
	}
	res.LogicalInstalled = true
	return res, w.injectErr
}

func TestTxnNativeSeqFencePrivatePrepRunsOutsideFenceW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "fence_prep_seed")
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "fence_prep",
		Indexes: []IndexDefinition{
			{Name: "email", Field: "email", ValueType: IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("create unique collection: %v", err)
	}
	col, err := mgr.OpenCollection("fence_prep")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"email":"dup@example.com"}`)); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Insert("fence_prep", []byte("k2"), []byte(`{"email":"dup@example.com"}`)); err != nil {
		_ = tx.Abort()
		t.Fatalf("stage duplicate k2: %v", err)
	}

	// Hold nativeSeqFence exclusively (simulating a concurrent writer inside
	// CommitNative). Because nativeSeqFence is acquired ONLY inside
	// beforeCommitNative right before t.core.CommitNative, private row
	// finalization + unique index check must complete and return the duplicate
	// error without ever blocking on nativeSeqFence.
	cs := getTxnCommitState(mgr)
	cs.nativeSeqFence.Lock()
	done := make(chan error, 1)
	go func() {
		done <- tx.Commit(ctx)
	}()
	select {
	case commitErr := <-done:
		cs.nativeSeqFence.Unlock()
		if commitErr == nil {
			t.Fatalf("expected unique constraint error, got nil")
		}
	case <-time.After(2 * time.Second):
		cs.nativeSeqFence.Unlock()
		<-done
		t.Fatalf("private row finalization blocked on nativeSeqFence")
	}

	// Verify normal commits still work after releasing the fence.
	okTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin okTx: %v", err)
	}
	if _, err := okTx.Insert("fence_prep", []byte("k3"), []byte(`{"email":"ok@example.com"}`)); err != nil {
		_ = okTx.Abort()
		t.Fatalf("insert k3: %v", err)
	}
	if err := okTx.Commit(ctx); err != nil {
		t.Fatalf("okTx commit: %v", err)
	}
}

func TestTxnNativeCommitFallbackLogicalInstalledFenceAndAmbiguousErrorW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "fence_fallback")

	seedTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("seed begin: %v", err)
	}
	if _, err := seedTx.Insert("fence_fallback", []byte("k1"), []byte(`{"v":1}`)); err != nil {
		_ = seedTx.Abort()
		t.Fatalf("seed insert: %v", err)
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	txBefore, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("txBefore begin: %v", err)
	}
	if doc, err := txBefore.Get("fence_fallback", []byte("k1")); err != nil || string(doc) != `{"v":1}` {
		_ = txBefore.Abort()
		t.Fatalf("txBefore get = (%q, %v), want v=1", doc, err)
	}

	writer, err := mgr.BeginTransaction()
	if err != nil {
		_ = txBefore.Abort()
		t.Fatalf("writer begin: %v", err)
	}
	if _, err := writer.Replace("fence_fallback", []byte("k1"), []byte(`{"v":2}`)); err != nil {
		_ = writer.Abort()
		_ = txBefore.Abort()
		t.Fatalf("writer replace: %v", err)
	}

	seqBefore := mgr.txnSeq.Load()
	atFallback := make(chan struct{})
	releaseFallback := make(chan struct{})
	injectedCause := fmt.Errorf("wal completion after logical install: %w", backenddb.ErrConcurrentModification)
	writer.setTestWrapNativeCore(func(inner backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn {
		return &w6c4SkipBeforeDurableWaitCore{
			NativeConditionalTxn: inner,
			injectErr:            injectedCause,
		}
	})
	writer.setTestBeforeNativeSeqBump(func() {
		close(atFallback)
		<-releaseFallback
	})

	writerDone := make(chan error, 1)
	go func() {
		writerDone <- writer.Commit(ctx)
	}()

	select {
	case <-atFallback:
	case err := <-writerDone:
		_ = txBefore.Abort()
		t.Fatalf("writer finished before fallback fence hook: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseFallback)
		_ = txBefore.Abort()
		t.Fatalf("timed out waiting for fallback fence hook")
	}

	// While writer holds nativeSeqFence inside afterCommitNativeFallback(true),
	// a concurrent BeginTransaction MUST block instead of capturing the already-
	// installed v=2 cut with the old seqBefore.
	type beginRes struct {
		tx  *Transaction
		err error
	}
	beginDone := make(chan beginRes, 1)
	go func() {
		rtx, rerr := mgr.BeginTransaction()
		beginDone <- beginRes{tx: rtx, err: rerr}
	}()
	select {
	case res := <-beginDone:
		close(releaseFallback)
		<-writerDone
		if res.tx != nil {
			_ = res.tx.Abort()
		}
		_ = txBefore.Abort()
		t.Fatalf("BeginTransaction bypassed nativeSeqFence during fallback LogicalInstalled handling (err=%v)", res.err)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseFallback)
	commitErr := <-writerDone
	if commitErr == nil {
		_ = txBefore.Abort()
		t.Fatalf("expected ErrCommitAmbiguous from post-install WAL error, got nil")
	}
	if !errors.Is(commitErr, ErrCommitAmbiguous) {
		_ = txBefore.Abort()
		t.Fatalf("expected errors.Is(err, ErrCommitAmbiguous), got: %v", commitErr)
	}
	if !errors.Is(commitErr, backenddb.ErrConcurrentModification) {
		_ = txBefore.Abort()
		t.Fatalf("expected wrapped ErrConcurrentModification to be preserved, got: %v", commitErr)
	}
	if errors.Is(commitErr, ErrTxnConflict) {
		_ = txBefore.Abort()
		t.Fatalf("post-install ambiguous error must NOT be downgraded to ErrTxnConflict: %v", commitErr)
	}

	writerSeq := mgr.txnSeq.Load()
	if writerSeq <= seqBefore {
		_ = txBefore.Abort()
		t.Fatalf("expected txnSeq > %d after LogicalInstalled fallback, got %d", seqBefore, writerSeq)
	}

	br := <-beginDone
	if br.err != nil {
		_ = txBefore.Abort()
		t.Fatalf("reader BeginTransaction: %v", br.err)
	}
	if doc, err := br.tx.Get("fence_fallback", []byte("k1")); err != nil || string(doc) != `{"v":2}` {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		t.Fatalf("reader Get = (%q, %v), want v=2", doc, err)
	}
	if br.tx.startSeq < writerSeq {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		t.Fatalf("reader startSeq=%d < writerSeq=%d", br.tx.startSeq, writerSeq)
	}
	// Reader that saw v=2 must NOT hit a false ErrTxnConflict when replacing k1.
	if _, err := br.tx.Replace("fence_fallback", []byte("k1"), []byte(`{"v":3}`)); err != nil {
		_ = br.tx.Abort()
		_ = txBefore.Abort()
		t.Fatalf("reader replace: %v", err)
	}
	if err := br.tx.Commit(ctx); err != nil {
		_ = txBefore.Abort()
		t.Fatalf("reader commit (false conflict check): %v", err)
	}

	// txBefore (at seqBefore < writerSeq) MUST still conflict on k1.
	if _, err := txBefore.Replace("fence_fallback", []byte("k1"), []byte(`{"v":99}`)); err != nil {
		_ = txBefore.Abort()
		t.Fatalf("txBefore replace: %v", err)
	}
	if err := txBefore.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("txBefore commit = %v, want ErrTxnConflict", err)
	}
}

func TestTxnKeyVerIncrementalStaleReclaimBelowHardCapW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	cs := getTxnCommitState(mgr)

	// Pin an initial reader so committed keys are recorded across cold shards.
	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{"cold": {name: "cold"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Populate 6,400 keys spread across all 64 shards (~100/shard, far below
	// both txnKeyVerShardMaxEntries=1024 and txnKeyVerHardMaxEntries=4M, but
	// above txnKeyVerIncrementalPruneThreshold=4096).
	const staleKeys = 6400
	writes := make(map[string]txnStagedWrite, staleKeys)
	for i := 0; i < staleKeys; i++ {
		k := fmt.Sprintf("cold-key-%05d", i)
		writes[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
	}
	seedWriter := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{
			"cold": {name: "cold", hasWrites: true, staged: testStagedFromMap(writes)},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(seedWriter, seedWriter.startSeq)
	seqSeed := mgr.txnSeq.Add(1)
	seedWriter.recordCommittedKeysLocked(seqSeed)
	mgr.unregisterActiveTxn(seedWriter)
	mgr.activeTxnCount.Add(-1)

	if got := cs.totalKeyVer.Load(); got != staleKeys {
		t.Fatalf("expected %d recorded keys before minSeq advance, got %d", staleKeys, got)
	}

	// Open a newer overlapping transaction BEFORE closing oldTx so activeTxnCount
	// NEVER drops to 0 (no idle reset).
	newerSeq := mgr.txnSeq.Load()
	newTx := &Transaction{
		manager:     mgr,
		startSeq:    newerSeq,
		commitState: cs,
		collections: map[string]*txnCollectionState{"cold": {name: "cold"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(newTx, newTx.startSeq)

	// Close oldTx: activeTxnCount stays > 0 (newTx still open), minActiveTxnSeq
	// advances to newerSeq >= seqSeed, making all 6,400 cold-shard keys stale.
	if err := oldTx.closeLocked(false); err != nil {
		t.Fatalf("close oldTx: %v", err)
	}
	if mgr.activeTxnCount.Load() != 1 {
		t.Fatalf("expected activeTxnCount=1 while newTx remains open, got %d", mgr.activeTxnCount.Load())
	}

	// Perform small hot-key commits while newTx remains open; incremental
	// TryLock pruning must reclaim stale cold-shard entries below the threshold
	// without advancing any eviction watermark.
	for step := 0; step < 32; step++ {
		hotKey := fmt.Sprintf("hot-%d", step%4)
		w := &Transaction{
			manager:     mgr,
			startSeq:    newerSeq,
			commitState: cs,
			collections: map[string]*txnCollectionState{
				"cold": {
					name:      "cold",
					hasWrites: true,
					staged: testStagedFromMap(map[string]txnStagedWrite{
						hotKey: {op: txnOpPut, docID: []byte(hotKey)},
					}),
				},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(w, w.startSeq)
		seq := mgr.txnSeq.Add(1)
		w.recordCommittedKeysLocked(seq)
		if err := w.closeLocked(false); err != nil {
			t.Fatalf("close hot writer %d: %v", step, err)
		}
	}

	if got := cs.totalKeyVer.Load(); got >= txnKeyVerIncrementalPruneThreshold {
		t.Fatalf("expected incremental stale reclaim to drop totalKeyVer below %d while activeTxnCount>0, got %d", txnKeyVerIncrementalPruneThreshold, got)
	}
	if evicted := cs.evictedSeqMax.Load(); evicted != 0 {
		t.Fatalf("expected zero eviction watermarks during incremental stale reclaim, got evictedSeqMax=%d", evicted)
	}
	if newTx.checkKeyVersionConflictLocked("cold", "unrelated-key") {
		t.Fatalf("unexpected false conflict on unrelated key after incremental stale reclaim")
	}
	if !newTx.checkKeyVersionConflictLocked("cold", "hot-0") {
		t.Fatalf("expected live conflict to remain tracked for hot-0 committed after newTx.startSeq")
	}

	if err := newTx.closeLocked(false); err != nil {
		t.Fatalf("close newTx: %v", err)
	}
}

func TestTxnKeyVerIncrementalPrunePinnedSkipAndBoundedBudgetW6C4(t *testing.T) {
	t.Run("pinned_old_snapshot_skips_lock_free_with_zero_scans", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		cs := getTxnCommitState(mgr)
		oldTx := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{"pinned": {name: "pinned"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)

		const totalKeys = 5000
		writes := make(map[string]txnStagedWrite, totalKeys)
		for i := 0; i < totalKeys; i++ {
			k := fmt.Sprintf("pin-key-%05d", i)
			writes[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
		}
		w := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{
				"pinned": {name: "pinned", hasWrites: true, staged: testStagedFromMap(writes)},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(w, w.startSeq)
		seq := mgr.txnSeq.Add(1) // seq=2 > oldTx.startSeq=1
		w.recordCommittedKeysLocked(seq)
		if err := w.closeLocked(false); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		if got := cs.totalKeyVer.Load(); got < txnKeyVerIncrementalPruneThreshold {
			t.Fatalf("expected totalKeyVer >= %d, got %d", txnKeyVerIncrementalPruneThreshold, got)
		}

		// Reset observability counters and run repeated incremental sweeps +
		// commits while oldTx pins minSeq=1 below every retained version (>= 2).
		cs.incrementalPruneLocks.Store(0)
		cs.incrementalPruneEntries.Store(0)
		for i := 0; i < 64; i++ {
			if freed := cs.pruneStaleIncremental(0, 1); freed != 0 {
				t.Fatalf("sweep %d unexpectedly freed %d live-pinned entries", i, freed)
			}
		}
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("pin-extra-%d", i)
			w2 := &Transaction{
				manager:     mgr,
				startSeq:    1,
				commitState: cs,
				collections: map[string]*txnCollectionState{
					"pinned": {
						name:      "pinned",
						hasWrites: true,
						staged:    testStagedFromMap(map[string]txnStagedWrite{k: {op: txnOpPut, docID: []byte(k)}}),
					},
				},
			}
			mgr.activeTxnCount.Add(1)
			mgr.registerActiveTxn(w2, w2.startSeq)
			seq2 := mgr.txnSeq.Add(1)
			w2.recordCommittedKeysLocked(seq2)
			if err := w2.closeLocked(false); err != nil {
				t.Fatalf("close extra writer %d: %v", i, err)
			}
		}

		if locks := cs.incrementalPruneLocks.Load(); locks != 0 {
			t.Fatalf("expected 0 shard locks when old snapshot pins minSeq below all versions, got %d", locks)
		}
		if entries := cs.incrementalPruneEntries.Load(); entries != 0 {
			t.Fatalf("expected 0 scanned entries when old snapshot pins minSeq below all versions, got %d", entries)
		}
		if err := oldTx.closeLocked(false); err != nil {
			t.Fatalf("close oldTx: %v", err)
		}
	})

	t.Run("large_stale_shard_bounded_budget_and_minVer_advance", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		cs := getTxnCommitState(mgr)
		oldTx := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{"budget": {name: "budget"}},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)

		// Collect 500 stale keys on target shard 0, plus 20 live keys on shard 0,
		// plus 4200 live keys on other shards so totalKeyVer stays >= 4096.
		const (
			targetShard = 0
			staleCount  = 500
			liveOnZero  = 20
			otherLive   = 4200
		)
		staleWrites := make(map[string]txnStagedWrite, staleCount)
		liveWrites := make(map[string]txnStagedWrite, liveOnZero+otherLive)
		for i := 0; len(staleWrites) < staleCount; i++ {
			k := fmt.Sprintf("stale-s0-%d", i)
			if txnKeyShardIndex("budget", k) == targetShard {
				staleWrites[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
			}
		}
		liveZeroCount := 0
		otherCount := 0
		for i := 0; liveZeroCount < liveOnZero || otherCount < otherLive; i++ {
			k := fmt.Sprintf("live-k-%d", i)
			idx := txnKeyShardIndex("budget", k)
			if idx == targetShard {
				if liveZeroCount < liveOnZero {
					liveWrites[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
					liveZeroCount++
				}
			} else if otherCount < otherLive {
				liveWrites[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
				otherCount++
			}
		}

		// Record 500 stale entries at ver=2 on shard 0.
		wStale := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{
				"budget": {name: "budget", hasWrites: true, staged: testStagedFromMap(staleWrites)},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(wStale, wStale.startSeq)
		wStale.recordCommittedKeysLocked(2)
		mgr.unregisterActiveTxn(wStale)
		mgr.activeTxnCount.Add(-1)

		// Record live entries at ver=50 (20 on shard 0, 4200 on shards 1..63).
		mgr.txnSeq.Store(50)
		wLive := &Transaction{
			manager:     mgr,
			startSeq:    1,
			commitState: cs,
			collections: map[string]*txnCollectionState{
				"budget": {name: "budget", hasWrites: true, staged: testStagedFromMap(liveWrites)},
			},
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(wLive, wLive.startSeq)
		wLive.recordCommittedKeysLocked(50)
		mgr.unregisterActiveTxn(wLive)
		mgr.activeTxnCount.Add(-1)

		s0 := &cs.shards[targetShard]
		if got := s0.minVerAtomic.Load(); got != 2 {
			t.Fatalf("expected shard 0 minVerAtomic=2 before pruning, got %d", got)
		}

		// Sweep with minSeq=10: every individual call must examine at most
		// txnKeyVerIncrementalPruneMaxEntries (128) entries, and bounded
		// successive calls must reclaim all 500 stale entries and advance
		// shard 0 minVerAtomic to 50.
		totalFreed := 0
		calls := 0
		for calls = 0; calls < 32 && s0.minVerAtomic.Load() <= 10; calls++ {
			beforeEntries := cs.incrementalPruneEntries.Load()
			freed := cs.pruneStaleIncremental(0, 10)
			examined := cs.incrementalPruneEntries.Load() - beforeEntries
			if examined > txnKeyVerIncrementalPruneMaxEntries {
				t.Fatalf("call %d examined %d entries > budget %d", calls, examined, txnKeyVerIncrementalPruneMaxEntries)
			}
			totalFreed += freed
		}
		if totalFreed != staleCount {
			t.Fatalf("expected totalFreed=%d across bounded sweeps, got %d (calls=%d)", staleCount, totalFreed, calls)
		}
		if calls < 4 {
			t.Fatalf("expected >= 4 bounded calls to reclaim %d stale entries at budget %d, got %d", staleCount, txnKeyVerIncrementalPruneMaxEntries, calls)
		}
		if got := s0.minVerAtomic.Load(); got != 50 {
			t.Fatalf("expected shard 0 minVerAtomic to advance to 50 after completing prune, got %d", got)
		}
		s0.mu.Lock()
		rem := s0.entryCount
		s0.mu.Unlock()
		if rem != liveOnZero {
			t.Fatalf("expected %d live entries remaining on shard 0, got %d", liveOnZero, rem)
		}

		// Once minVerAtomic advanced to 50 > minSeq (10), subsequent calls must
		// skip lock-free with 0 locks and 0 entries examined.
		locksBefore := cs.incrementalPruneLocks.Load()
		entriesBefore := cs.incrementalPruneEntries.Load()
		if freed := cs.pruneStaleIncremental(0, 10); freed != 0 {
			t.Fatalf("unexpected freed=%d after minVer advanced above minSeq", freed)
		}
		if cs.incrementalPruneLocks.Load() != locksBefore || cs.incrementalPruneEntries.Load() != entriesBefore {
			t.Fatalf("expected lock-free skip after minVer advanced to 50: locks delta=%d entries delta=%d",
				cs.incrementalPruneLocks.Load()-locksBefore, cs.incrementalPruneEntries.Load()-entriesBefore)
		}

		if err := oldTx.closeLocked(false); err != nil {
			t.Fatalf("close oldTx: %v", err)
		}
	})
}

func TestTxnMixedDDLWatchConcurrentDMLNoDeadlockW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "dml_col", true)

	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	// Goroutine 1: concurrent native DML commit with group commit ELR active
	// and change streams inactive. Pause inside beforeDurableWait right before
	// unlockSeqFence -> exitCS -> finishInFlight.
	txDML, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin txDML: %v", err)
	}
	if _, err := txDML.Replace("dml_col", []byte("k1"), []byte(`{"v":2}`)); err != nil {
		_ = txDML.Abort()
		t.Fatalf("stage txDML replace: %v", err)
	}

	// Goroutine 3 (prepared before pause): mixed DDL + DML transaction taking
	// the serialized txnCommitMu.Lock() path before entering changeStreamMu.
	txMixed, err := mgr.BeginTransaction()
	if err != nil {
		_ = txDML.Abort()
		t.Fatalf("begin txMixed: %v", err)
	}
	if err := txMixed.StageCreateCollection(CollectionMeta{Name: "ddl_new_col"}); err != nil {
		_ = txMixed.Abort()
		_ = txDML.Abort()
		t.Fatalf("stage create collection: %v", err)
	}
	if _, err := txMixed.Insert("dml_col", []byte("k2"), []byte(`{"v":10}`)); err != nil {
		_ = txMixed.Abort()
		_ = txDML.Abort()
		t.Fatalf("stage txMixed insert: %v", err)
	}

	atBeforeDurableWait := make(chan struct{})
	releaseBeforeDurableWait := make(chan struct{})
	txDML.setTestBeforeNativeSeqBump(func() {
		close(atBeforeDurableWait)
		<-releaseBeforeDurableWait
	})

	dmlDone := make(chan error, 1)
	go func() {
		dmlDone <- txDML.Commit(ctx)
	}()

	select {
	case <-atBeforeDurableWait:
	case err := <-dmlDone:
		_ = txMixed.Abort()
		t.Fatalf("txDML exited before beforeDurableWait hook: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseBeforeDurableWait)
		_ = txMixed.Abort()
		t.Fatalf("timed out waiting for txDML beforeDurableWait")
	}

	// Goroutine 2: Watch queues on changeStreamCommitMu.Lock() while txDML
	// still holds changeStreamCommitMu.RLock().
	type watchRes struct {
		stream *ChangeStream
		err    error
	}
	watchDone := make(chan watchRes, 1)
	go func() {
		s, werr := mgr.Watch(ctx, WatchOptions{})
		watchDone <- watchRes{stream: s, err: werr}
	}()

	// Wait deterministically until Watch has queued for changeStreamCommitMu.Lock()
	// (Go's sync.RWMutex causes TryRLock to return false as soon as a writer queues).
	csCommitMu := mgr.changeStreamCommitLock()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !csCommitMu.TryRLock() {
			break
		}
		csCommitMu.RUnlock()
		if time.Now().After(deadline) {
			close(releaseBeforeDurableWait)
			_ = txMixed.Abort()
			t.Fatalf("timed out waiting for Watch to queue on changeStreamCommitMu.Lock()")
		}
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}

	// Goroutine 3: mixed DDL/DML commit acquires txnCommitMu.Lock() and then
	// queues on changeStreamCommitMu.RLock() behind Watch.
	mixedDone := make(chan error, 1)
	go func() {
		mixedDone <- txMixed.Commit(ctx)
	}()

	// Wait deterministically until txMixed holds mgr.txnCommitMu.Lock().
	deadline = time.Now().Add(5 * time.Second)
	for {
		if !mgr.txnCommitMu.TryRLock() {
			break
		}
		mgr.txnCommitMu.RUnlock()
		if time.Now().After(deadline) {
			close(releaseBeforeDurableWait)
			t.Fatalf("timed out waiting for txMixed to acquire txnCommitMu.Lock()")
		}
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}

	// Release txDML: it must release changeStreamCommitMu.RLock() BEFORE
	// finishInFlight reacquires txnCommitMu.RLock(), allowing Watch, txMixed,
	// and txDML to all complete with zero deadlock.
	close(releaseBeforeDurableWait)

	var (
		dmlErr   error
		mixedErr error
		wRes     watchRes
	)
	timeout := time.After(5 * time.Second)
	for got := 0; got < 3; got++ {
		select {
		case dmlErr = <-dmlDone:
		case mixedErr = <-mixedDone:
		case wRes = <-watchDone:
		case <-timeout:
			t.Fatalf("deadlock detected waiting for txDML + Watch + txMixed to complete")
		}
	}
	if wRes.stream != nil {
		defer func() { _ = wRes.stream.Close() }()
	}
	if dmlErr != nil {
		t.Fatalf("txDML commit failed: %v", dmlErr)
	}
	if wRes.err != nil {
		t.Fatalf("Watch failed: %v", wRes.err)
	}
	if mixedErr != nil {
		t.Fatalf("txMixed commit failed: %v", mixedErr)
	}

	// Verify both mutations are visible (the staged DDL forced txMixed onto the
	// serialized txnCommitMu.Lock() path before entering changeStreamCommitMu).
	if got, err := col.Get([]byte("k1")); err != nil || string(got) != `{"v":2}` {
		t.Fatalf("col.Get(k1) = (%q, %v), want v=2", got, err)
	}
	if got, err := col.Get([]byte("k2")); err != nil || string(got) != `{"v":10}` {
		t.Fatalf("col.Get(k2) = (%q, %v), want v=10", got, err)
	}
}

func TestTxnKeyVerHardEvictDirectSlotTransferSingleAttemptW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	cs := getTxnCommitState(mgr)
	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{"evict": {name: "evict"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Find keys mapping to two distinct shards (shardA and shardB).
	var keyA, keyB, keyB2 string
	shardA, shardB := -1, -1
	for i := 0; keyA == "" || keyB == "" || keyB2 == ""; i++ {
		k := fmt.Sprintf("he-%d", i)
		idx := txnKeyShardIndex("evict", k)
		if keyA == "" {
			keyA = k
			shardA = idx
		} else if idx != shardA {
			if keyB == "" {
				keyB = k
				shardB = idx
			} else if idx == shardB && keyB2 == "" {
				keyB2 = k
			}
		}
	}

	// Populate 1 live entry on shardA and fill global budget to hard cap.
	sA := &cs.shards[shardA]
	sA.mu.Lock()
	sA.setKeyVerLocked(txnKeyID{collection: "evict", docID: keyA}, 2)
	sA.setMinVerLocked(2)
	sA.mu.Unlock()
	cs.markShardDirty(shardA)
	cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)

	// Subcase 1: shardB is empty at global cap; single bounded hardEvictOtherShard
	// evicts shardA and transfers its 1 slot directly to shardB (totalKeyVer
	// stays at hard cap, shardB records keyB without bumping shardB.evictedSeq).
	w1 := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{
			"evict": {
				name:      "evict",
				hasWrites: true,
				staged:    testStagedFromMap(map[string]txnStagedWrite{keyB: {op: txnOpPut, docID: []byte(keyB)}}),
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(w1, w1.startSeq)
	seq3 := mgr.txnSeq.Add(1)
	w1.recordCommittedKeysLocked(seq3)
	mgr.unregisterActiveTxn(w1)
	mgr.activeTxnCount.Add(-1)

	if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries {
		t.Fatalf("expected direct 1-slot transfer to preserve totalKeyVer=%d, got %d", txnKeyVerHardMaxEntries, got)
	}
	sB := &cs.shards[shardB]
	sB.mu.Lock()
	vB, hasB := sB.getKeyVerLocked(txnKeyID{collection: "evict", docID: keyB})
	evB := sB.evictedSeq
	sB.mu.Unlock()
	if !hasB || vB != seq3 {
		t.Fatalf("expected shardB to record keyB@%d via direct slot transfer, got (%d, %v)", seq3, vB, hasB)
	}
	if evB != 0 {
		t.Fatalf("expected shardB.evictedSeq=0 after direct slot transfer from shardA, got %d", evB)
	}

	// Subcase 2: All other nonempty shards are locked (TryLock fails) and
	// destination shardA is empty at hard cap -> single bounded attempt falls
	// back immediately to advancing shardA.evictedSeq without looping.
	sB.mu.Lock()
	w2 := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{
			"evict": {
				name:      "evict",
				hasWrites: true,
				staged:    testStagedFromMap(map[string]txnStagedWrite{keyA: {op: txnOpPut, docID: []byte(keyA)}}),
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(w2, w2.startSeq)
	seq4 := mgr.txnSeq.Add(1)
	w2.recordCommittedKeysLocked(seq4)
	mgr.unregisterActiveTxn(w2)
	mgr.activeTxnCount.Add(-1)
	sB.mu.Unlock()

	if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries {
		t.Fatalf("expected totalKeyVer=%d unchanged on fallback, got %d", txnKeyVerHardMaxEntries, got)
	}
	sA.mu.Lock()
	evA := sA.evictedSeq
	lenA := sA.entryCount
	sA.mu.Unlock()
	if evA != seq4 || lenA != 0 {
		t.Fatalf("expected fallback watermark seq=%d and empty shardA, got evA=%d lenA=%d", seq4, evA, lenA)
	}

	if err := oldTx.closeLocked(false); err != nil {
		t.Fatalf("close oldTx: %v", err)
	}
}

func TestTxnReserveStagedWritesLazyAfterReadW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(t, "lazy_col")

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}

	// Perform a metadata/document read so lazy_col is registered in tx.collections
	// with nil staging maps.
	if got, err := tx.Get("lazy_col", []byte("missing-key")); err != nil || got != nil {
		_ = tx.Abort()
		t.Fatalf("Get missing-key = (%q, %v), want (nil, nil)", got, err)
	}

	// ReserveStagedWrites must only record the capacity hint without eagerly
	// allocating writes, rebases, or snapBaseline maps.
	tx.ReserveStagedWrites("lazy_col", 4096)
	tx.ReserveStagedWrites("lazy_col", 128)  // smaller hint must not shrink
	tx.ReserveStagedWrites("lazy_col", 8192) // larger hint updates max

	tx.mu.Lock()
	st := tx.collectionState("lazy_col")
	hint := tx.stagedWriteHints["lazy_col"]
	writesNil := st != nil && !st.staged.isAllocated()
	rebasesNil := st != nil && st.rebases == nil
	baselineNil := st != nil && !st.staged.isAllocated()
	tx.mu.Unlock()

	if st == nil {
		_ = tx.Abort()
		t.Fatalf("expected lazy_col registered after Get")
	}
	if hint != 8192 {
		_ = tx.Abort()
		t.Fatalf("stagedWriteHints[lazy_col] = %d, want 8192", hint)
	}
	if !writesNil || !rebasesNil || !baselineNil {
		_ = tx.Abort()
		t.Fatalf("expected lazy nil staging maps after read+ReserveStagedWrites, got writesNil=%v rebasesNil=%v baselineNil=%v", writesNil, rebasesNil, baselineNil)
	}

	// First real write allocates st.writes and st.snapBaseline lazily using the hint.
	if _, err := tx.Insert("lazy_col", []byte("k1"), []byte(`{"ok":true}`)); err != nil {
		_ = tx.Abort()
		t.Fatalf("Insert: %v", err)
	}
	tx.mu.Lock()
	writesAllocated := st.staged.isAllocated()
	baselineAllocated := st.staged.isAllocated()
	rebasesStillNil := st.rebases == nil
	tx.mu.Unlock()
	if !writesAllocated || !baselineAllocated || !rebasesStillNil {
		_ = tx.Abort()
		t.Fatalf("expected writes+snapBaseline allocated on first Insert and rebases still nil, got writes=%v baseline=%v rebasesNil=%v", writesAllocated, baselineAllocated, rebasesStillNil)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestTxnNativeSeqFenceNotHeldDuringCheckpointAdmissionW6C4(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "ckpt_fence", true)
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	atAdmission := make(chan struct{})
	releaseAdmission := make(chan struct{})
	var pauseOnce sync.Once
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Point == durabilitycut.BeforeCOWAdmission {
			pauseOnce.Do(func() {
				close(atAdmission)
				<-releaseAdmission
			})
		}
		return nil
	})
	defer undo()

	writer, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := writer.Replace("ckpt_fence", []byte("k1"), []byte(`{"v":2}`)); err != nil {
		_ = writer.Abort()
		t.Fatalf("stage replace: %v", err)
	}

	writerDone := make(chan error, 1)
	go func() {
		writerDone <- writer.Commit(ctx)
	}()

	select {
	case <-atAdmission:
	case err := <-writerDone:
		t.Fatalf("writer finished before COW/checkpoint admission pause: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseAdmission)
		t.Fatalf("timed out waiting for BeforeCOWAdmission pause")
	}

	// While writer is blocked in CommitNative before checkpoint admission /
	// logical install, BeginTransaction and RefreshSnapshot MUST NOT block on
	// nativeSeqFence.
	readerDone := make(chan error, 1)
	go func() {
		rtx, rerr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if rerr != nil {
			readerDone <- rerr
			return
		}
		defer func() { _ = rtx.Abort() }()
		if doc, gerr := rtx.Get("ckpt_fence", []byte("k1")); gerr != nil || string(doc) != `{"v":1}` {
			readerDone <- fmt.Errorf("unexpected Get during admission pause: (%q, %v)", doc, gerr)
			return
		}
		if rerr := rtx.RefreshSnapshot(); rerr != nil {
			readerDone <- rerr
			return
		}
		readerDone <- nil
	}()

	select {
	case rerr := <-readerDone:
		if rerr != nil {
			close(releaseAdmission)
			<-writerDone
			t.Fatalf("reader failed while writer paused in admission: %v", rerr)
		}
	case <-time.After(2 * time.Second):
		close(releaseAdmission)
		<-writerDone
		t.Fatalf("BeginTransaction/RefreshSnapshot blocked on nativeSeqFence during checkpoint/COW admission")
	}

	close(releaseAdmission)
	if err := <-writerDone; err != nil {
		t.Fatalf("writer commit: %v", err)
	}
	if got, err := col.Get([]byte("k1")); err != nil || string(got) != `{"v":2}` {
		t.Fatalf("col.Get(k1) = (%q, %v), want v=2", got, err)
	}
}

func TestTxnCloseO1MinActiveSeqNoScanWhenPinnedW6C4(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	cs := getTxnCommitState(mgr)
	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{"pin_close": {name: "pin_close"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Populate 5,000 keys at seq=2 (> oldTx.startSeq=1) so totalKeyVer >= 4096.
	const totalKeys = 5000
	writes := make(map[string]txnStagedWrite, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("pc-%05d", i)
		writes[k] = txnStagedWrite{op: txnOpPut, docID: []byte(k)}
	}
	seedW := &Transaction{
		manager:     mgr,
		startSeq:    1,
		commitState: cs,
		collections: map[string]*txnCollectionState{
			"pin_close": {name: "pin_close", hasWrites: true, staged: testStagedFromMap(writes)},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(seedW, seedW.startSeq)
	seq2 := mgr.txnSeq.Add(1) // seq=2
	seedW.recordCommittedKeysLocked(seq2)
	mgr.unregisterActiveTxn(seedW)
	mgr.activeTxnCount.Add(-1)

	// Open a newer overlapping reader at seq=2 so closing oldTx leaves activeTxnCount > 0.
	newerTx := &Transaction{
		manager:     mgr,
		startSeq:    seq2,
		commitState: cs,
		collections: map[string]*txnCollectionState{"pin_close": {name: "pin_close"}},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(newerTx, newerTx.startSeq)

	// Reset counters and open/close 200 newer transactions while oldTx pins minSeq=1.
	mgr.txnActiveRecomputes.Store(0)
	cs.incrementalPruneLocks.Store(0)
	cs.incrementalPruneEntries.Store(0)

	for i := 0; i < 200; i++ {
		nt := &Transaction{
			manager:     mgr,
			startSeq:    seq2,
			commitState: cs,
		}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(nt, nt.startSeq)
		if err := nt.closeLocked(false); err != nil {
			t.Fatalf("close newer tx %d: %v", i, err)
		}
	}

	if scans := mgr.txnActiveRecomputes.Load(); scans != 0 {
		t.Fatalf("expected 0 txnActiveSeqs recompute scans when closing newer txns under pinning snapshot, got %d", scans)
	}
	if locks := cs.incrementalPruneLocks.Load(); locks != 0 {
		t.Fatalf("expected 0 prune locks when minActiveSeq did not advance, got %d", locks)
	}
	if entries := cs.incrementalPruneEntries.Load(); entries != 0 {
		t.Fatalf("expected 0 prune entries scanned when minActiveSeq did not advance, got %d", entries)
	}

	// Closing the pinning oldTx MUST advance txnMinActiveSeq to seq2 in 1
	// recompute and immediately trigger incremental stale reclamation.
	if err := oldTx.closeLocked(false); err != nil {
		t.Fatalf("close oldTx: %v", err)
	}
	if got := mgr.txnActiveRecomputes.Load(); got != 1 {
		t.Fatalf("expected exactly 1 recompute when closing pinning oldTx, got %d", got)
	}
	if got := mgr.txnMinActiveSeq.Load(); got != seq2 {
		t.Fatalf("expected txnMinActiveSeq=%d after closing oldTx, got %d", seq2, got)
	}
	if locks := cs.incrementalPruneLocks.Load(); locks == 0 {
		t.Fatalf("expected closing pinning oldTx to trigger incremental stale prune")
	}
	if got := cs.totalKeyVer.Load(); got >= totalKeys {
		t.Fatalf("expected stale entries reclaimed when oldTx closed, totalKeyVer=%d (was %d)", got, totalKeys)
	}

	if err := newerTx.closeLocked(false); err != nil {
		t.Fatalf("close newerTx: %v", err)
	}
}

func TestTxnReserveStagedWritesTrackedReadDoesNotSpendHintW6C4(t *testing.T) {
	_, mgr := w6c4OpenFastNativeDB(t, "read_hint")
	col, err := mgr.OpenCollection("read_hint")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{
		Isolation:    IsolationRepeatableRead,
		TrackReadSet: true,
	})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Reserve a large write hint (32,768 entries -> >2 MiB if eagerly
	// allocated on snapBaseline) and perform only a single tracked read.
	tx.ReserveStagedWrites("read_hint", 32768)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, found, err := tx.GetInto("read_hint", []byte("k1"), make([]byte, 0, 64))
	runtime.ReadMemStats(&after)
	if err != nil || !found || string(got) != `{"v":1}` {
		t.Fatalf("GetInto = (%q, %v, %v), want (v=1, true, nil)", got, found, err)
	}
	// A 32,768-entry map[string]txnSnapBaseline allocates > 2 MiB; a cap=4 map
	// plus view setup stays well under 256 KiB even under -race.
	allocBytes := after.TotalAlloc - before.TotalAlloc
	if allocBytes >= 256<<10 {
		t.Fatalf("tracked GetInto allocated %d bytes after ReserveStagedWrites(32768), expected < 256 KiB (write hint must not pre-size snapBaseline on reads)", allocBytes)
	}

	tx.mu.Lock()
	st := tx.collectionState("read_hint")
	writesNil := st != nil && st.staged.writesLen() == 0
	b, hasB := st.staged.getBaselineString("k1")
	baselineOK := st != nil && hasB && b.existed
	tx.mu.Unlock()
	if !writesNil || !baselineOK {
		t.Fatalf("expected writes==nil and baseline captured for k1, got writesNil=%v baselineOK=%v", writesNil, baselineOK)
	}
}

func BenchmarkTxnRowLockUncontended(b *testing.B) {
	tbl := &txnRowLockTable{}
	tx := &Transaction{}
	key := txnKeyID{collection: "bench", docID: "row-1"}
	// Warm shard map and sync.Pool once so the steady-state uncontended path is measured.
	if acq, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate); !acq {
		b.Fatal("warmup acquire failed")
	}
	tbl.releaseOne(tx, key)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if acq, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate); !acq {
			b.Fatal("acquire failed")
		}
		tbl.releaseOne(tx, key)
	}
}

func BenchmarkTxnInsertBatch_1024(b *testing.B) {
	_, mgr := w6c4OpenFastNativeDB(b, "bench_insert")
	const batchSize = 1024
	ids := make([][]byte, batchSize)
	docs := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"name":"item-%06d","balance":1000}`, i, i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction()
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		if err := tx.InsertBatch("bench_insert", ids, docs); err != nil {
			_ = tx.Abort()
			b.Fatalf("InsertBatch: %v", err)
		}
		if err := tx.Abort(); err != nil {
			b.Fatalf("Abort: %v", err)
		}
	}
}

func BenchmarkTxnConcurrentNativeCommit_64(b *testing.B) {
	ctx := context.Background()
	_, mgr := w6c4OpenFastNativeDB(b, "bench_commit")

	procs := runtime.GOMAXPROCS(0)
	if procs < 1 {
		procs = 1
	}
	par := (64 + procs - 1) / procs
	if par < 1 {
		par = 1
	}
	numSlots := par * procs

	seedTx, err := mgr.BeginTransaction()
	if err != nil {
		b.Fatalf("seed begin: %v", err)
	}
	for i := 0; i < numSlots; i++ {
		if _, err := seedTx.Insert("bench_commit", []byte(fmt.Sprintf("slot-%04d", i)), []byte(`{"v":0}`)); err != nil {
			_ = seedTx.Abort()
			b.Fatalf("seed insert: %v", err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		b.Fatalf("seed commit: %v", err)
	}

	// Keep one passive read-only transaction open so recordCommittedKeys /
	// sharded keyVer + inFlight paths are fully exercised (matching active multi-session workloads).
	observer, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		b.Fatalf("observer begin: %v", err)
	}
	b.Cleanup(func() { _ = observer.Abort() })

	var nextWorker atomic.Int64
	b.SetParallelism(par)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		workerID := nextWorker.Add(1) - 1
		key := []byte(fmt.Sprintf("slot-%04d", workerID%int64(numSlots)))
		seq := 0
		for pb.Next() {
			seq++
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			doc := []byte(fmt.Sprintf(`{"v":%d}`, seq))
			if _, err := tx.Replace("bench_commit", key, doc); err != nil {
				_ = tx.Abort()
				b.Fatalf("Replace: %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})
}
