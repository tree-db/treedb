package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestTxnKeyVer_PruneAndNoFalseConflictBeyond65536(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)

	oldTx := &Transaction{
		manager:  mgr,
		startSeq: 1,
		collections: map[string]*txnCollectionState{
			"orders": {
				name: "orders",
			},
		},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)

	// Simulate committing 70,000 distinct keys while oldTx remains open.
	const totalKeys = txnKeyVerMaxEntries + 4464
	writerTx := &Transaction{
		manager:  mgr,
		startSeq: 1,
		collections: map[string]*txnCollectionState{
			"orders": {
				name:      "orders",
				hasWrites: true,
			},
		},
	}
	writerTx.collections["orders"].ensureStagedTable(totalKeys)
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writerTx, writerTx.startSeq)

	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("k-%d", i)
		writerTx.collections["orders"].staged.setWriteString(k, txnStagedWrite{
			op:    txnOpPut,
			docID: []byte(k),
		})
	}

	newSeq := mgr.txnSeq.Add(1)
	writerTx.recordCommittedKeysLocked(newSeq)
	mgr.unregisterActiveTxn(writerTx)
	mgr.activeTxnCount.Add(-1)

	if evicted := w6c4TxnEvictedSeq(mgr); evicted != 0 {
		t.Fatalf("expected txnEvictedSeq == 0 while oldTx is open with %d keys, got %d", totalKeys, evicted)
	}
	if oldTx.checkKeyVersionConflictLocked("orders", "unrelated-key") {
		t.Fatalf("false-positive conflict on unrelated key after %d committed keys", totalKeys)
	}
	if !oldTx.checkKeyVersionConflictLocked("orders", "k-42") {
		t.Fatalf("expected true conflict on modified key k-42")
	}

	// Close oldTx and open newTx at the current seq; subsequent prune must drop
	// all entries with ver <= newTx.startSeq.
	mgr.unregisterActiveTxn(oldTx)
	mgr.activeTxnCount.Add(-1)

	newTx := &Transaction{
		manager:  mgr,
		startSeq: mgr.txnSeq.Load(),
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(newTx, newTx.startSeq)

	writer2 := &Transaction{
		manager:  mgr,
		startSeq: mgr.txnSeq.Load(),
		collections: map[string]*txnCollectionState{
			"orders": {
				name:      "orders",
				hasWrites: true,
			},
		},
	}
	writer2.collections["orders"].staged.setWriteString("after-prune", txnStagedWrite{op: txnOpPut, docID: []byte("after-prune")})
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(writer2, writer2.startSeq)

	nextSeq := mgr.txnSeq.Add(1)
	writer2.pruneOrEvictTxnKeyVerLocked(nextSeq)
	writer2.recordCommittedKeysLocked(nextSeq)
	mgr.unregisterActiveTxn(writer2)
	mgr.activeTxnCount.Add(-1)

	if got := w6c4TxnKeyVerLen(mgr); got != 1 {
		t.Fatalf("expected stale entries <= newTx.startSeq to be pruned leaving 1 entry, got %d", got)
	}
	if evicted := w6c4TxnEvictedSeq(mgr); evicted != 0 {
		t.Fatalf("expected txnEvictedSeq == 0 after prune, got %d", evicted)
	}
	if pruneSum := w6c4TxnKeyVerPruneAtSum(mgr); pruneSum != txnKeyVerMaxEntries {
		t.Fatalf("expected txnKeyVerPruneAt reset to %d, got %d", txnKeyVerMaxEntries, pruneSum)
	}
	if !newTx.checkKeyVersionConflictLocked("orders", "after-prune") {
		t.Fatalf("expected true conflict on after-prune key")
	}
	if newTx.checkKeyVersionConflictLocked("orders", "k-42") {
		t.Fatalf("unexpected conflict on old key k-42 committed before newTx started")
	}

	mgr.unregisterActiveTxn(newTx)
	mgr.activeTxnCount.Add(-1)
	mgr.resetTxnVersionTrackingLocked()
}

func TestTxnKeyVer_EndToEndNoFalseConflictBeyond65536(t *testing.T) {
	_, mgr, _ := openTxnGroupCommitTestDB(t, "evict_rows")
	ctx := context.Background()

	// Start an older transaction that writes a single unrelated key.
	oldTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("oldTx BeginTransaction: %v", err)
	}
	if _, err := oldTx.Insert("evict_rows", []byte("unrelated"), []byte(`{"_id":"unrelated","v":1}`)); err != nil {
		_ = oldTx.Abort()
		t.Fatalf("oldTx Insert: %v", err)
	}

	// Commit 70,000 distinct keys across 70 transactions while oldTx is open.
	const batches = 70
	const perBatch = 1000
	for b := 0; b < batches; b++ {
		tx, err := mgr.BeginTransaction()
		if err != nil {
			_ = oldTx.Abort()
			t.Fatalf("batch %d BeginTransaction: %v", b, err)
		}
		for i := 0; i < perBatch; i++ {
			id := []byte(fmt.Sprintf("b%02d-k%04d", b, i))
			doc := []byte(fmt.Sprintf(`{"_id":%q,"b":%d,"i":%d}`, string(id), b, i))
			if _, err := tx.Insert("evict_rows", id, doc); err != nil {
				_ = tx.Abort()
				_ = oldTx.Abort()
				t.Fatalf("batch %d insert %d: %v", b, i, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			_ = oldTx.Abort()
			t.Fatalf("batch %d Commit: %v", b, err)
		}
	}

	if err := oldTx.Commit(ctx); err != nil {
		t.Fatalf("oldTx Commit failed with false conflict after %d committed keys: %v", batches*perBatch, err)
	}
}

func TestTxnRowLockTable_StripedConcurrentAcquireRelease(t *testing.T) {
	mgr := &CollectionManager{}
	tbl := &txnRowLockTable{}

	const goroutines = 32
	const keysPerG = 8
	const iters = 200

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			tx := &Transaction{manager: mgr}
			keys := make(map[txnKeyID]RowLockMode, keysPerG)
			for i := 0; i < iters; i++ {
				clear(keys)
				for k := 0; k < keysPerG; k++ {
					key := txnKeyID{
						collection: "items",
						docID:      fmt.Sprintf("g%d-k%d", g, k),
					}
					ok, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate)
					if !ok {
						t.Errorf("expected uncontended acquire for %+v", key)
						return
					}
					keys[key] = RowLockModeUpdate
				}
				tbl.releaseAll(tx, keys)
			}
		}()
	}
	wg.Wait()

	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("expected 0 retained locks after concurrent releaseAll, got %d", got)
	}
}

func TestTxnLockKeyReadCommittedRefresh_AtomicFastPath(t *testing.T) {
	_, mgr, _ := openTxnGroupCommitTestDB(t, "rc_fast_rows")
	ctx := context.Background()

	seed, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("seed begin: %v", err)
	}
	if _, err := seed.Insert("rc_fast_rows", []byte("r1"), []byte(`{"_id":"r1","v":1}`)); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := seed.Commit(ctx); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// Case 1: txnSeq.Load() == tx.startSeq takes lock-free fast path.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx begin: %v", err)
	}
	acquired, _, _, refreshed, err := tx.LockKeyForReadCommittedRefresh(ctx, "rc_fast_rows", []byte("r1"), RowLockModeUpdate, false, false)
	if err != nil || !acquired || refreshed {
		_ = tx.Abort()
		t.Fatalf("fast-path LockKeyForReadCommittedRefresh = (acquired=%v, refreshed=%v, err=%v), want (true, false, nil)", acquired, refreshed, err)
	}
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx abort: %v", err)
	}

	// Case 2: concurrent commit advances txnSeq != tx.startSeq, falling back to locked check + RC refresh.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx2 begin: %v", err)
	}
	defer func() { _ = tx2.Abort() }()
	if _, err := tx2.Get("rc_fast_rows", []byte("r1")); err != nil {
		t.Fatalf("tx2 get: %v", err)
	}

	writer, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("writer begin: %v", err)
	}
	if _, err := writer.Replace("rc_fast_rows", []byte("r1"), []byte(`{"_id":"r1","v":2}`)); err != nil {
		t.Fatalf("writer replace: %v", err)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	acquired, doc, exists, refreshed, err := tx2.LockKeyForReadCommittedRefresh(ctx, "rc_fast_rows", []byte("r1"), RowLockModeUpdate, false, false)
	if err != nil || !acquired || !exists || !refreshed {
		t.Fatalf("refresh-path LockKeyForReadCommittedRefresh = (acquired=%v, exists=%v, refreshed=%v, err=%v), want (true, true, true, nil)", acquired, exists, refreshed, err)
	}
	if string(doc) != `{"_id":"r1","v":2}` {
		t.Fatalf("refreshed doc = %q, want v:2", string(doc))
	}
}

func TestTxnLockKeyFastPath_SynchronizesWithInFlightCommit(t *testing.T) {
	cases := []struct {
		name string
		rc   bool
	}{
		{name: "read_committed_refresh", rc: true},
		{name: "repeatable_read_lock_key", rc: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr, _ := openTxnGroupCommitTestDB(t, "inflight_sync_rows")
			ctx := context.Background()

			seed, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("seed begin: %v", err)
			}
			if _, err := seed.Insert("inflight_sync_rows", []byte("r1"), []byte(`{"_id":"r1","v":1}`)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}
			if err := seed.Commit(ctx); err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			opts := TransactionOptions{Isolation: IsolationRepeatableRead}
			if tc.rc {
				opts.Isolation = IsolationReadCommitted
			}
			reader, err := mgr.BeginTransaction(opts)
			if err != nil {
				t.Fatalf("reader begin: %v", err)
			}
			defer func() { _ = reader.Abort() }()
			if _, err := reader.Get("inflight_sync_rows", []byte("r1")); err != nil {
				t.Fatalf("reader get: %v", err)
			}

			// Writer does not acquire a row lock; pause it inside txnCommitMu
			// before txnSeq is incremented.
			writer, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("writer begin: %v", err)
			}
			if _, err := writer.Replace("inflight_sync_rows", []byte("r1"), []byte(`{"_id":"r1","v":2}`)); err != nil {
				_ = writer.Abort()
				t.Fatalf("writer replace: %v", err)
			}

			entered := make(chan struct{})
			release := make(chan struct{})
			writer.setBeforeNativeCommit(func() {
				close(entered)
				<-release
			})

			writerDone := make(chan error, 1)
			go func() {
				writerDone <- writer.Commit(ctx)
			}()

			<-entered
			if !w6c4TxnHasCommitInFlight(mgr) {
				close(release)
				t.Fatalf("expected txnCommitInFlight == true while writer holds txnCommitMu")
			}
			if mgr.txnSeq.Load() != reader.startSeq {
				close(release)
				t.Fatalf("expected txnSeq unchanged before writer commits: got %d want %d", mgr.txnSeq.Load(), reader.startSeq)
			}

			type lockResult struct {
				acquired  bool
				doc       []byte
				exists    bool
				refreshed bool
				err       error
			}
			lockDone := make(chan lockResult, 1)
			go func() {
				if tc.rc {
					acq, doc, exists, ref, lErr := reader.LockKeyForReadCommittedRefresh(ctx, "inflight_sync_rows", []byte("r1"), RowLockModeUpdate, false, false)
					lockDone <- lockResult{acquired: acq, doc: doc, exists: exists, refreshed: ref, err: lErr}
					return
				}
				acq, lErr := reader.LockKey(ctx, "inflight_sync_rows", []byte("r1"), RowLockModeUpdate, false, false)
				lockDone <- lockResult{acquired: acq, err: lErr}
			}()

			// Must wait for the in-flight commit instead of returning on the fast path.
			select {
			case res := <-lockDone:
				close(release)
				<-writerDone
				t.Fatalf("lock bypassed in-flight commit and returned early: %+v", res)
			case <-time.After(50 * time.Millisecond):
			}

			close(release)
			if err := <-writerDone; err != nil {
				t.Fatalf("writer commit: %v", err)
			}

			res := <-lockDone
			if tc.rc {
				if res.err != nil || !res.acquired || !res.exists || !res.refreshed {
					t.Fatalf("RC lock = %+v, want acquired=true exists=true refreshed=true err=nil", res)
				}
				if string(res.doc) != `{"_id":"r1","v":2}` {
					t.Fatalf("RC refreshed doc = %q, want v:2", string(res.doc))
				}
			} else {
				if !errors.Is(res.err, ErrTxnConflict) {
					t.Fatalf("RR LockKey = %+v, want ErrTxnConflict", res)
				}
			}
		})
	}
}

func BenchmarkTxnRowLockTableStriped(b *testing.B) {
	tbl := &txnRowLockTable{}

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		tx := &Transaction{}
		key := txnKeyID{collection: "items", docID: fmt.Sprintf("k-%p", tx)}
		if acq, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate); !acq {
			b.Fatalf("warmup tryAcquire failed")
		}
		tbl.releaseOne(tx, key)
		for pb.Next() {
			if acq, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate); !acq {
				b.Fatalf("tryAcquire failed")
			}
			tbl.releaseOne(tx, key)
		}
	})
}
