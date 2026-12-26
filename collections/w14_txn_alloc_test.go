package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
)

const w14InjectedCommitPanic = "w14 injected commit panic"

type w14PanicCommitCore struct {
	backenddb.NativeConditionalTxn
	mgr                         *CollectionManager
	callBeforeLogical           bool
	callAfterLogical            bool
	callBeforeDurableFirst      bool
	panicInCommit               bool
	beforeDurableCalled         bool
	commitMuUnlockedBeforePanic bool
}

func (c *w14PanicCommitCore) CommitNative(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (backenddb.NativePublicationResult, error) {
	if c.callBeforeLogical && native != nil && native.BeforeLogicalInstall != nil {
		native.BeforeLogicalInstall()
	}
	if c.callAfterLogical && native != nil && native.AfterLogicalInstall != nil {
		native.AfterLogicalInstall(true)
	}
	if c.callBeforeDurableFirst && native != nil && native.BeforeDurableWait != nil {
		c.beforeDurableCalled = true
		native.BeforeDurableWait()
		if c.mgr != nil && c.mgr.txnCommitMu.TryLock() {
			c.commitMuUnlockedBeforePanic = true
			c.mgr.txnCommitMu.Unlock()
		}
	}
	if c.panicInCommit {
		panic(w14InjectedCommitPanic)
	}
	return c.NativeConditionalTxn.CommitNative(native, intent, sync)
}

func w14MakePaddedDoc(id string, v int, padLen int) []byte {
	pad := bytes.Repeat([]byte("a"), padLen)
	return []byte(fmt.Sprintf(`{"_id":%q,"v":%d,"pad":%q}`, id, v, pad))
}

func TestW14_3_TransactionSizeAndDocCloneInline2048ZeroAlloc(t *testing.T) {
	size := unsafe.Sizeof(Transaction{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", size)
	if size > 312 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 312", size)
	}
	if txnDocCloneSlabInlineBytes != 2048 {
		t.Fatalf("txnDocCloneSlabInlineBytes = %d, want 2048", txnDocCloneSlabInlineBytes)
	}

	// Prepare 4 documents of 500 bytes each (2000 B total <= 2048 B inline slab).
	docs := make([][]byte, 4)
	for i := range docs {
		docs[i] = bytes.Repeat([]byte{byte('A' + i)}, 500)
	}
	overflowDoc := bytes.Repeat([]byte("Z"), 256)

	// Verify correctness and non-aliasing across inline and overflow boundary.
	var tx Transaction
	cloned := make([][]byte, len(docs))
	for i, d := range docs {
		cloned[i] = tx.cloneDocBytesLocked(d)
		if !bytes.Equal(cloned[i], d) {
			t.Fatalf("clone %d mismatch", i)
		}
	}
	// Overflow past 2048 B must allocate a new slab chunk without corrupting earlier clones.
	over := tx.cloneDocBytesLocked(overflowDoc)
	if !bytes.Equal(over, overflowDoc) {
		t.Fatalf("overflow clone mismatch")
	}
	for i, d := range docs {
		if !bytes.Equal(cloned[i], d) {
			t.Fatalf("earlier clone %d corrupted after overflow", i)
		}
	}
	// Clean return of pooled hotScratch.
	tx.mu.Lock()
	cleanups, err := tx.closeLockedWithCleanups(false, nil)
	tx.mu.Unlock()
	runAndClearCleanups(&cleanups)
	if err != nil {
		t.Fatalf("closeLockedWithCleanups: %v", err)
	}

	// Warm txnHotScratchPool and assert 0 heap allocations for cloning 2000 B aggregate.
	warm := new(txnHotScratch)
	txnHotScratchPool.Put(warm)

	var reuseTx Transaction
	allocs := testing.AllocsPerRun(200, func() {
		reuseTx = Transaction{}
		for _, d := range docs {
			out := reuseTx.cloneDocBytesLocked(d)
			if len(out) != len(d) {
				panic("unexpected clone length")
			}
		}
		reuseTx.docCloneSlab = nil
		reuseTx.docCloneSlabOff = 0
		if hs := reuseTx.hotScratch; hs != nil {
			reuseTx.hotScratch = nil
			*hs = txnHotScratch{}
			txnHotScratchPool.Put(hs)
		}
	})
	if allocs != 0 {
		t.Fatalf("cloneDocBytesLocked(2000 B aggregate) allocated %.2f allocs/op, want 0", allocs)
	}

	// Also verify exact 2048 B single-document clone allocates 0.
	doc2048 := bytes.Repeat([]byte("Q"), 2048)
	allocs2048 := testing.AllocsPerRun(200, func() {
		reuseTx = Transaction{}
		out := reuseTx.cloneDocBytesLocked(doc2048)
		if len(out) != 2048 {
			panic("unexpected 2048 clone length")
		}
		reuseTx.docCloneSlab = nil
		reuseTx.docCloneSlabOff = 0
		if hs := reuseTx.hotScratch; hs != nil {
			reuseTx.hotScratch = nil
			*hs = txnHotScratch{}
			txnHotScratchPool.Put(hs)
		}
	})
	if allocs2048 != 0 {
		t.Fatalf("cloneDocBytesLocked(2048 B single doc) allocated %.2f allocs/op, want 0", allocs2048)
	}
}

func TestW14_3_CommitPanicSafetyUnwindsAllGuards(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "panic_col")
	col := cols[0]

	if _, err := col.Insert([]byte("k1"), w13_3_makeDoc("k1", 1)); err != nil {
		t.Fatalf("seed k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), w13_3_makeDoc("k2", 1)); err != nil {
		t.Fatalf("seed k2: %v", err)
	}

	// Case 1: Panic via testBeforeNativeSeqBump on concurrent native path with
	// a rebase cleanup registered. Verify tx.mu, m.txnCommitMu, nativePrep,
	// inFlight reservations, and cleanups unwind without deadlock.
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		var cleanupCalls atomic.Int32
		matched, err := tx.StageReadCommittedRebaseBatchIndexed(
			"panic_col",
			[][]byte{[]byte("k1")},
			func(_ int, _ []byte) ([]byte, bool, error) {
				return w13_3_makeDoc("k1", 10), true, nil
			},
			func(_ int, _ []byte) ([]byte, bool, error) {
				return w13_3_makeDoc("k1", 10), true, nil
			},
			func() {
				cleanupCalls.Add(1)
			},
		)
		if err != nil || matched != 1 {
			_ = tx.Abort()
			t.Fatalf("StageReadCommittedRebaseBatchIndexed: matched=%d err=%v", matched, err)
		}
		tx.setTestWrapNativeCore(func(inner backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn {
			return &w14PanicCommitCore{
				NativeConditionalTxn: inner,
				callBeforeLogical:    true,
				callAfterLogical:     true,
			}
		})
		tx.setTestBeforeNativeSeqBump(func() {
			panic("w14 injected testBeforeNativeSeqBump panic")
		})
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = tx.Commit(ctx)
		}()
		if recovered == nil {
			t.Fatalf("expected panic from testBeforeNativeSeqBump")
		}
		// tx.mu must be unlocked so Abort() succeeds without deadlock and runs cleanup.
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort after panic: %v", err)
		}
		if got := cleanupCalls.Load(); got != 1 {
			t.Fatalf("rebase cleanup calls after panic+Abort = %d, want 1", got)
		}
		// m.txnCommitMu must be unlocked.
		if !mgr.txnCommitMu.TryLock() {
			t.Fatalf("m.txnCommitMu still locked after concurrent panic unwind")
		}
		mgr.txnCommitMu.Unlock()

		cs := getTxnCommitState(mgr)
		if got := cs.inFlightCount.Load(); got != 0 {
			t.Fatalf("inFlightCount = %d after panic, want 0", got)
		}
		if cs.commitSerialized.Load() {
			t.Fatalf("commitSerialized still true after concurrent panic")
		}
	}

	// Case 2: Panic via testWrapNativeCore on serialized native path (IsolationSerializable
	// with scanned collection so concurrentNative=false and m.txnCommitMu is write-locked!).
	{
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
		if err != nil {
			t.Fatalf("begin tx2: %v", err)
		}
		// Force serialized commit path by marking collection scanned via Scan.
		if _, err := tx.Scan("panic_col", 10, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
			_ = tx.Abort()
			t.Fatalf("Scan: %v", err)
		}
		if ok, err := tx.Replace("panic_col", []byte("k2"), w13_3_makeDoc("k2", 20)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("Replace k2: ok=%v err=%v", ok, err)
		}
		tx.setTestWrapNativeCore(func(inner backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn {
			return &w14PanicCommitCore{NativeConditionalTxn: inner, panicInCommit: true}
		})
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = tx.Commit(ctx)
		}()
		if recovered == nil {
			t.Fatalf("expected panic from testWrapNativeCore")
		}
		// m.txnCommitMu and cs.commitSerialized must BOTH be released by guards.teardown().
		if !mgr.txnCommitMu.TryLock() {
			t.Fatalf("m.txnCommitMu still write-locked after serialized panic unwind")
		}
		mgr.txnCommitMu.Unlock()
		cs := getTxnCommitState(mgr)
		if cs.commitSerialized.Load() {
			t.Fatalf("commitSerialized still true after serialized panic unwind")
		}
		// tx.mu must be unlocked so Abort() completes cleanly.
		if err := tx.Abort(); err != nil {
			t.Fatalf("tx2 Abort after panic: %v", err)
		}
	}

	// Case 3: Serialized native commit with CommandWAL group commit active where
	// BeforeDurableWait(true) releases m.txnCommitMu early and then a panic occurs
	// before CommitNative returns. syncCommitMuFromPrep must mark commitMu unlocked
	// so guards.teardown() never double-unlocks m.txnCommitMu.
	{
		_, walMgr, walCol := w11_4_openTemplateNativeFixture(t, false)
		id1 := w11_4_encodeRowKey(1)
		if _, err := walCol.Insert(id1, w11_4_makeRowDoc(t, 1, 100, "a", true)); err != nil {
			t.Fatalf("wal seed: %v", err)
		}
		tx, err := walMgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
		if err != nil {
			t.Fatalf("begin wal tx: %v", err)
		}
		if _, err := tx.Scan(walCol.name, 10, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
			_ = tx.Abort()
			t.Fatalf("wal Scan: %v", err)
		}
		if ok, err := tx.Replace(walCol.name, id1, w11_4_makeRowDoc(t, 1, 200, "b", true)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("wal Replace: ok=%v err=%v", ok, err)
		}
		var panicCore *w14PanicCommitCore
		tx.setTestWrapNativeCore(func(inner backenddb.NativeConditionalTxn) backenddb.NativeConditionalTxn {
			panicCore = &w14PanicCommitCore{
				NativeConditionalTxn:   inner,
				mgr:                    walMgr,
				callBeforeDurableFirst: true,
				panicInCommit:          true,
			}
			return panicCore
		})
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = tx.Commit(ctx)
		}()
		if recovered != w14InjectedCommitPanic {
			t.Fatalf("recovered panic = %v, want %q", recovered, w14InjectedCommitPanic)
		}
		if panicCore == nil || !panicCore.beforeDurableCalled {
			t.Fatalf("expected BeforeDurableWait callback to fire before injected panic")
		}
		if !panicCore.commitMuUnlockedBeforePanic {
			t.Fatalf("expected walMgr.txnCommitMu to be released by BeforeDurableWait before injected panic")
		}
		if !walMgr.txnCommitMu.TryLock() {
			t.Fatalf("walMgr.txnCommitMu still locked after BeforeDurableWait+panic")
		}
		walMgr.txnCommitMu.Unlock()
		if getTxnCommitState(walMgr).commitSerialized.Load() {
			t.Fatalf("walMgr commitSerialized still true after BeforeDurableWait+panic")
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("wal tx Abort: %v", err)
		}
	}

	// Verify subsequent transaction commits cleanly with zero deadlocks.
	tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	if ok, err := tx3.Replace("panic_col", []byte("k2"), w13_3_makeDoc("k2", 99)); err != nil || !ok {
		_ = tx3.Abort()
		t.Fatalf("tx3 Replace: ok=%v err=%v", ok, err)
	}
	if err := tx3.Commit(ctx); err != nil {
		t.Fatalf("tx3 Commit: %v", err)
	}
	got, err := col.Get([]byte("k2"))
	if err != nil || !bytes.Contains(got, []byte(`"v":99`)) {
		t.Fatalf("k2 after recovery = %q err=%v", got, err)
	}
}

func TestW14_3_ContendedRebaseRetryReconcileAfterTxUnlock(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "rebase_col")
	col := cols[0]

	if _, err := col.Insert([]byte("counter"), []byte(`{"_id":"counter","v":0}`)); err != nil {
		t.Fatalf("seed counter: %v", err)
	}

	incDoc := func(cur []byte, delta int) ([]byte, bool, error) {
		var m map[string]any
		if err := json.Unmarshal(cur, &m); err != nil {
			return nil, false, err
		}
		v := int(m["v"].(float64))
		return []byte(fmt.Sprintf(`{"_id":"counter","v":%d}`, v+delta)), true, nil
	}

	// First: deterministic rebaseWaitCh exercise where tx1 holds inFlight on
	// "counter" while tx2 enters Commit(), triggers rebaseWaitCh -> unlocks
	// commitMu & tx.mu -> runs attemptCleanups -> wakes -> reconcileAfterTxUnlock -> commits.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("begin tx2: %v", err)
	}

	if ok, err := tx1.Replace("rebase_col", []byte("counter"), []byte(`{"_id":"counter","v":10}`)); err != nil || !ok {
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("tx1 Replace: ok=%v err=%v", ok, err)
	}
	var tx2Cleanups atomic.Int32
	matched, err := tx2.StageReadCommittedRebaseBatchIndexed(
		"rebase_col",
		[][]byte{[]byte("counter")},
		func(_ int, cur []byte) ([]byte, bool, error) { return incDoc(cur, 5) },
		func(_ int, cur []byte) ([]byte, bool, error) { return incDoc(cur, 5) },
		func() { tx2Cleanups.Add(1) },
	)
	if err != nil || matched != 1 {
		_ = tx1.Abort()
		_ = tx2.Abort()
		t.Fatalf("tx2 StageReadCommittedRebaseBatchIndexed: matched=%d err=%v", matched, err)
	}

	inFlightEntered := make(chan struct{})
	releaseTx1 := make(chan struct{})
	var releaseOnce sync.Once
	releaseTx1Now := func() {
		releaseOnce.Do(func() { close(releaseTx1) })
	}
	defer releaseTx1Now()

	tx1.setBeforeNativeBegin(func() {
		close(inFlightEntered)
		<-releaseTx1
	})

	var wg sync.WaitGroup
	var err1, err2 error
	wg.Add(1)
	go func() {
		defer wg.Done()
		err1 = tx1.Commit(ctx)
	}()

	<-inFlightEntered

	wg.Add(1)
	go func() {
		defer wg.Done()
		err2 = tx2.Commit(ctx)
	}()

	// Wait deterministically until tx2 registers on tx1's inFlightSlot.waitCh().
	waitDeadline := time.Now().Add(2 * time.Second)
	waited := false
	for time.Now().Before(waitDeadline) {
		if tx1.inFlightSlot.hasWaitCh() {
			waited = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	releaseTx1Now()
	wg.Wait()

	if !waited {
		t.Fatalf("timed out waiting for tx2 to block on tx1.inFlightSlot.waitCh()")
	}
	if err1 != nil {
		t.Fatalf("tx1 Commit: %v", err1)
	}
	if err2 != nil {
		t.Fatalf("tx2 Commit: %v", err2)
	}
	if got := tx2Cleanups.Load(); got < 2 {
		t.Fatalf("tx2 cleanup count = %d, want >= 2 (attempt cleanup + final cleanup)", got)
	}
	t.Logf("tx2 cleanup count = %d (confirmed rebaseWaitCh attempt cleanup + post-rebase final cleanup)", tx2Cleanups.Load())
	gotDoc, err := col.Get([]byte("counter"))
	if err != nil || !bytes.Contains(gotDoc, []byte(`"v":15`)) {
		t.Fatalf("counter after contended rebase retry = %q err=%v, want v=15", gotDoc, err)
	}

	// Second: multi-goroutine contended rebase stress under -race.
	const workers = 6
	const iters = 12
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				var cleaned atomic.Int32
				m, err := tx.StageReadCommittedRebaseBatchIndexed(
					"rebase_col",
					[][]byte{[]byte("counter")},
					func(_ int, cur []byte) ([]byte, bool, error) { return incDoc(cur, 1) },
					func(_ int, cur []byte) ([]byte, bool, error) { return incDoc(cur, 1) },
					func() { cleaned.Add(1) },
				)
				if err != nil || m != 1 {
					_ = tx.Abort()
					errCh <- fmt.Errorf("stage rebase: m=%d err=%v", m, err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("commit rebase: %w", err)
					return
				}
				if cleaned.Load() < 1 {
					errCh <- fmt.Errorf("cleanup count = %d, want >= 1", cleaned.Load())
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	finalDoc, err := col.Get([]byte("counter"))
	if err != nil {
		t.Fatalf("final Get: %v", err)
	}
	wantV := 15 + workers*iters
	if !bytes.Contains(finalDoc, []byte(fmt.Sprintf(`"v":%d`, wantV))) {
		t.Fatalf("final counter = %q, want v=%d", finalDoc, wantV)
	}
}

func BenchmarkW14_CloneDocBytesLocked_1800B(b *testing.B) {
	docs := [][]byte{
		bytes.Repeat([]byte("a"), 600),
		bytes.Repeat([]byte("b"), 600),
		bytes.Repeat([]byte("c"), 600),
	}
	warm := new(txnHotScratch)
	txnHotScratchPool.Put(warm)

	var tx Transaction
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx = Transaction{}
		for _, d := range docs {
			_ = tx.cloneDocBytesLocked(d)
		}
		tx.docCloneSlab = nil
		tx.docCloneSlabOff = 0
		if hs := tx.hotScratch; hs != nil {
			tx.hotScratch = nil
			*hs = txnHotScratch{}
			txnHotScratchPool.Put(hs)
		}
	}
}

func BenchmarkW14_CommitWithCommandWALIntent(b *testing.B) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatJSON, "bench_col")
	col := cols[0]

	id1 := []byte("doc-0001")
	id2 := []byte("doc-0002")
	doc1A := w14MakePaddedDoc("doc-0001", 1, 320)
	doc2A := w14MakePaddedDoc("doc-0002", 1, 320)
	doc1B := w14MakePaddedDoc("doc-0001", 2, 320)
	doc2B := w14MakePaddedDoc("doc-0002", 2, 320)

	if _, err := col.Insert(id1, doc1A); err != nil {
		b.Fatalf("seed id1: %v", err)
	}
	if _, err := col.Insert(id2, doc2A); err != nil {
		b.Fatalf("seed id2: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		d1, d2 := doc1A, doc2A
		if i&1 == 0 {
			d1, d2 = doc1B, doc2B
		}
		if ok, err := tx.Replace("bench_col", id1, d1); err != nil || !ok {
			_ = tx.Abort()
			b.Fatalf("Replace id1: ok=%v err=%v", ok, err)
		}
		if ok, err := tx.Replace("bench_col", id2, d2); err != nil || !ok {
			_ = tx.Abort()
			b.Fatalf("Replace id2: ok=%v err=%v", ok, err)
		}
		if err := tx.Commit(ctx); err != nil {
			_ = tx.Abort()
			b.Fatalf("Commit: %v", err)
		}
	}
}

func TestW14_3_UpdateCallbackInputSurvivesCloseAndPoolReuse(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "upd_cb_col")
	col := cols[0]

	// 1-byte ID + ~768-byte doc: previously overflowed the 512 B slab to heap,
	// now fits inside the 2048 B pooled docCloneInline scratch unless cloned independently.
	id := []byte("u")
	seedDoc := w14MakePaddedDoc("u", 1, 740)
	if _, err := col.Insert(id, seedDoc); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Path 1: read from storage view, retain slice across Commit() and pool reuse.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	var savedFromStorage []byte
	var expectedFromStorage []byte
	found, changed, err := tx1.Update("upd_cb_col", id, func(cur []byte) ([]byte, bool, error) {
		savedFromStorage = cur
		expectedFromStorage = slices.Clone(cur)
		return nil, false, nil
	})
	if err != nil || !found || changed {
		_ = tx1.Abort()
		t.Fatalf("tx1 Update: found=%v changed=%v err=%v", found, changed, err)
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}

	// Force hotScratch pool reuse and overwrite inline slab with different bytes.
	txOverwrite, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin txOverwrite: %v", err)
	}
	if ok, err := txOverwrite.Replace("upd_cb_col", id, w14MakePaddedDoc("u", 99, 740)); err != nil || !ok {
		_ = txOverwrite.Abort()
		t.Fatalf("txOverwrite Replace: ok=%v err=%v", ok, err)
	}
	if err := txOverwrite.Abort(); err != nil {
		t.Fatalf("txOverwrite Abort: %v", err)
	}
	if !bytes.Equal(savedFromStorage, expectedFromStorage) {
		t.Fatalf("storage-read Update callback slice mutated after Commit + pool reuse")
	}

	// Path 2: foundInWrites branch (staged write in same tx), retain slice across Abort() and pool reuse.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	stagedDoc := w14MakePaddedDoc("u", 42, 740)
	if ok, err := tx2.Replace("upd_cb_col", id, stagedDoc); err != nil || !ok {
		_ = tx2.Abort()
		t.Fatalf("tx2 Replace: ok=%v err=%v", ok, err)
	}
	var savedFromWrites []byte
	var expectedFromWrites []byte
	found, changed, err = tx2.Update("upd_cb_col", id, func(cur []byte) ([]byte, bool, error) {
		savedFromWrites = cur
		expectedFromWrites = slices.Clone(cur)
		return nil, false, nil
	})
	if err != nil || !found || changed {
		_ = tx2.Abort()
		t.Fatalf("tx2 Update: found=%v changed=%v err=%v", found, changed, err)
	}
	if err := tx2.Abort(); err != nil {
		t.Fatalf("tx2 Abort: %v", err)
	}

	txOverwrite2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin txOverwrite2: %v", err)
	}
	if ok, err := txOverwrite2.Replace("upd_cb_col", id, w14MakePaddedDoc("u", 123, 740)); err != nil || !ok {
		_ = txOverwrite2.Abort()
		t.Fatalf("txOverwrite2 Replace: ok=%v err=%v", ok, err)
	}
	if err := txOverwrite2.Abort(); err != nil {
		t.Fatalf("txOverwrite2 Abort: %v", err)
	}
	if !bytes.Equal(savedFromWrites, expectedFromWrites) {
		t.Fatalf("foundInWrites Update callback slice mutated after Abort + pool reuse")
	}
}
