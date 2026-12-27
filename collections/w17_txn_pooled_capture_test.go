package collections

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type w17SpyCapture struct {
	backenddb.NativeSemanticCapture
	releaseCalls atomic.Int32
	closeCalls   atomic.Int32
	onRelease    func()
}

func (s *w17SpyCapture) Release() error {
	s.releaseCalls.Add(1)
	if s.onRelease != nil {
		s.onRelease()
	}
	return backenddb.ReleaseNativeSemanticCapture(s.NativeSemanticCapture)
}

func (s *w17SpyCapture) Close() error {
	s.closeCalls.Add(1)
	return s.NativeSemanticCapture.Close()
}

func TestW17_RestoreRowLockBatchHadLockNoAliasing(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "w17_rowlock")
	col := cols[0]
	idAlpha := []byte("row-alpha")
	idBravo := []byte("row-bravo")
	idCharlie := []byte("row-charlie")
	for _, id := range [][]byte{idAlpha, idBravo, idCharlie} {
		if _, err := col.Insert(id, w13_3_makeDoc(string(id), 1)); err != nil {
			t.Fatalf("insert %q: %v", id, err)
		}
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Seed existing row locks: alpha=Share, bravo=Update.
	tx.mu.Lock()
	tx.ensureRowLocksMapLocked(4)
	tx.incRowLockCountLocked("w17_rowlock")
	tx.setRowLockLocked(txnKeyID{collection: "w17_rowlock", docID: string(idAlpha)}, RowLockModeShare)
	tx.incRowLockCountLocked("w17_rowlock")
	tx.setRowLockLocked(txnKeyID{collection: "w17_rowlock", docID: string(idBravo)}, RowLockModeUpdate)
	tx.hasRowLocks = true
	tx.mu.Unlock()

	// Case 1: HadLock=true with curMode == PrevMode (zero allocs, no key aliasing).
	alphaBuf := append([]byte(nil), idAlpha...)
	entriesSame := []RowLockBatchEntry{{
		ID:       alphaBuf,
		PrevMode: RowLockModeShare,
		HadLock:  true,
		Acquired: true,
	}}
	allocs := testing.AllocsPerRun(50, func() {
		tx.RestoreRowLockBatch("w17_rowlock", entriesSame)
	})
	if allocs != 0 {
		t.Fatalf("RestoreRowLockBatch(curMode == PrevMode) allocs = %.2f, want 0", allocs)
	}
	copy(alphaBuf, "XXXXXXXXX")
	if mode, ok := tx.RowLockInfo("w17_rowlock", idAlpha); !ok || mode != RowLockModeShare {
		t.Fatalf("RowLockInfo(alpha) after mutating entry ID = (%v, %v), want (Share, true)", mode, ok)
	}
	if _, ok := tx.RowLockInfo("w17_rowlock", alphaBuf); ok {
		t.Fatalf("RowLockInfo unexpectedly matched overwritten buffer %q", alphaBuf)
	}

	// Case 2: HadLock=true with curMode != PrevMode (owned key copy, no aliasing).
	bravoBuf := append([]byte(nil), idBravo...)
	tx.RestoreRowLockBatch("w17_rowlock", []RowLockBatchEntry{{
		ID:       bravoBuf,
		PrevMode: RowLockModeShare,
		HadLock:  true,
		Acquired: true,
	}})
	copy(bravoBuf, "YYYYYYYYY")
	if mode, ok := tx.RowLockInfo("w17_rowlock", idBravo); !ok || mode != RowLockModeShare {
		t.Fatalf("RowLockInfo(bravo) after mutating entry ID = (%v, %v), want (Share, true)", mode, ok)
	}
	if _, ok := tx.RowLockInfo("w17_rowlock", bravoBuf); ok {
		t.Fatalf("RowLockInfo unexpectedly matched overwritten buffer %q", bravoBuf)
	}

	// Case 3: HadLock=true when not alreadyLocked (inserts owned key copy).
	charlieBuf := append([]byte(nil), idCharlie...)
	tx.RestoreRowLockBatch("w17_rowlock", []RowLockBatchEntry{{
		ID:       charlieBuf,
		PrevMode: RowLockModeShare,
		HadLock:  true,
		Acquired: true,
	}})
	copy(charlieBuf, "ZZZZZZZZZZZ")
	if mode, ok := tx.RowLockInfo("w17_rowlock", idCharlie); !ok || mode != RowLockModeShare {
		t.Fatalf("RowLockInfo(charlie) after mutating entry ID = (%v, %v), want (Share, true)", mode, ok)
	}
	if _, ok := tx.RowLockInfo("w17_rowlock", charlieBuf); ok {
		t.Fatalf("RowLockInfo unexpectedly matched overwritten buffer %q", charlieBuf)
	}

	// Confirm the map keys themselves remain intact under lock release.
	if err := tx.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	defer func() { _ = tx2.Abort() }()
	if acquired, _, _, _, err := tx2.LockKeyForReadCommittedRefresh(context.Background(), "w17_rowlock", idBravo, RowLockModeUpdate, true, false); err != nil || !acquired {
		t.Fatalf("tx2 lock bravo after tx1 abort: acquired=%v err=%v", acquired, err)
	}
}

func TestW17_TxnPooledNativeCaptureRefreshAndClose(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "w17_cap")
	col := cols[0]
	if _, err := col.Insert([]byte("d1"), w13_3_makeTemplateDoc(t, "d1", 1)); err != nil {
		t.Fatalf("seed insert d1: %v", err)
	}

	// 1. Verify full refresh closes borrowed materializer strictly BEFORE Release().
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if tx.nativeCapture == nil {
		_ = tx.Abort()
		t.Fatalf("expected non-nil tx.nativeCapture")
	}
	p, err := tx.NewPooledBorrowedMaterializer(col)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("NewPooledBorrowedMaterializer: %v", err)
	}
	var sawMatClosedOnRelease bool
	spy1 := &w17SpyCapture{
		NativeSemanticCapture: tx.nativeCapture,
		onRelease: func() {
			sawMatClosedOnRelease = p.Mat.IsClosed()
		},
	}
	tx.mu.Lock()
	tx.nativeCapture = spy1
	tx.forceFullRefresh = true
	tx.mu.Unlock()

	if _, err := col.Insert([]byte("d2"), w13_3_makeTemplateDoc(t, "d2", 2)); err != nil {
		_ = p.Release()
		_ = tx.Abort()
		t.Fatalf("insert d2: %v", err)
	}
	if err := tx.RefreshSnapshot(); err != nil {
		_ = p.Release()
		_ = tx.Abort()
		t.Fatalf("RefreshSnapshot (full): %v", err)
	}
	if spy1.releaseCalls.Load() != 1 || spy1.closeCalls.Load() != 0 {
		_ = p.Release()
		_ = tx.Abort()
		t.Fatalf("full refresh spy1 release=%d close=%d, want 1/0", spy1.releaseCalls.Load(), spy1.closeCalls.Load())
	}
	if !sawMatClosedOnRelease {
		_ = p.Release()
		_ = tx.Abort()
		t.Fatalf("borrowed materializer was NOT closed before ReleaseNativeSemanticCapture")
	}
	if err := p.Release(); err != nil {
		_ = tx.Abort()
		t.Fatalf("p.Release after full refresh: %v", err)
	}

	// 2. Verify closeLockedWithCleanups closes borrowed materializer strictly BEFORE Release() and clears tx.nativeCapture.
	p2, err := tx.NewPooledBorrowedMaterializer(col)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("NewPooledBorrowedMaterializer p2: %v", err)
	}
	var sawMatClosedOnAbort bool
	spy2 := &w17SpyCapture{
		NativeSemanticCapture: tx.nativeCapture,
		onRelease: func() {
			sawMatClosedOnAbort = p2.Mat.IsClosed()
		},
	}
	tx.mu.Lock()
	tx.nativeCapture = spy2
	tx.mu.Unlock()
	if err := tx.Abort(); err != nil {
		_ = p2.Release()
		t.Fatalf("Abort: %v", err)
	}
	if spy2.releaseCalls.Load() != 1 || spy2.closeCalls.Load() != 0 {
		_ = p2.Release()
		t.Fatalf("abort spy2 release=%d close=%d, want 1/0", spy2.releaseCalls.Load(), spy2.closeCalls.Load())
	}
	if !sawMatClosedOnAbort {
		_ = p2.Release()
		t.Fatalf("borrowed materializer p2 was NOT closed before ReleaseNativeSemanticCapture on Abort")
	}
	if tx.nativeCapture != nil {
		_ = p2.Release()
		t.Fatalf("tx.nativeCapture not cleared to nil on Abort")
	}
	if err := p2.Release(); err != nil {
		t.Fatalf("p2.Release after Abort: %v", err)
	}

	// 3. Verify in-place refresh does NOT release tx.nativeCapture.
	tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	origCap := tx3.nativeCapture
	// Ensure tx3 sees a newer cut so RefreshSnapshot takes the in-place refresher path.
	if _, err := col.Insert([]byte("d3"), w13_3_makeTemplateDoc(t, "d3", 3)); err != nil {
		_ = tx3.Abort()
		t.Fatalf("insert d3: %v", err)
	}
	if err := tx3.RefreshSnapshot(); err != nil {
		_ = tx3.Abort()
		t.Fatalf("RefreshSnapshot (in-place): %v", err)
	}
	if tx3.nativeCapture != origCap {
		_ = tx3.Abort()
		t.Fatalf("in-place RefreshSnapshot unexpectedly replaced/released tx.nativeCapture")
	}
	if err := tx3.Abort(); err != nil {
		t.Fatalf("tx3.Abort: %v", err)
	}

	// 4. Verify cleanupRebuilt on rebuild error does NOT release tx.nativeCapture when inPlaceRefreshed == true.
	tx4, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx4: %v", err)
	}
	defer func() { _ = tx4.Abort() }()
	// Touch collection so RefreshSnapshot rebuilds st.view and hits cleanupRebuilt on failure.
	if _, err := tx4.Get("w17_cap", []byte("d1")); err != nil {
		t.Fatalf("tx4 initial Get: %v", err)
	}
	mockRef := &w13_3_mockInPlaceRefresherCapture{
		NativeSemanticCapture: tx4.nativeCapture,
		db:                    mgr.nativeJSON.db,
	}
	mockRef.failNextLookup.Store(true)
	tx4.mu.Lock()
	tx4.nativeCapture = mockRef
	tx4.setBorrowedMaterializerCaptureLocked(mockRef)
	tx4.mu.Unlock()
	if err := tx4.RefreshSnapshot(); err == nil {
		t.Fatalf("expected RefreshSnapshot error from mockRef.failNextLookup")
	}
	if mockRef.abortCalls.Load() != 1 || mockRef.closeCalls.Load() != 0 {
		t.Fatalf("in-place refresher counts on rebuild error: abort=%d close=%d, want 1/0", mockRef.abortCalls.Load(), mockRef.closeCalls.Load())
	}

	// 5. Concurrent -race stress: Begin + NewPooledBorrowedMaterializer + RefreshSnapshot + Release + Abort.
	concDocs := make([][]byte, 40)
	for i := range concDocs {
		concDocs[i] = w13_3_makeTemplateDoc(t, fmt.Sprintf("conc-%d", i), i)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				txw, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("w%d i%d begin: %w", id, i, err)
					return
				}
				pm, err := txw.NewPooledBorrowedMaterializer(col)
				if err != nil {
					_ = txw.Abort()
					errCh <- fmt.Errorf("w%d i%d new mat: %w", id, i, err)
					return
				}
				if i%2 == 0 {
					if err := txw.RefreshSnapshot(); err != nil {
						_ = pm.Release()
						_ = txw.Abort()
						errCh <- fmt.Errorf("w%d i%d refresh: %w", id, i, err)
						return
					}
				}
				if err := pm.Release(); err != nil {
					_ = txw.Abort()
					errCh <- fmt.Errorf("w%d i%d release: %w", id, i, err)
					return
				}
				if err := txw.Abort(); err != nil {
					errCh <- fmt.Errorf("w%d i%d abort: %w", id, i, err)
					return
				}
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			id := []byte(fmt.Sprintf("conc-%d", i))
			if _, err := col.Insert(id, concDocs[i]); err != nil {
				errCh <- fmt.Errorf("writer insert %d: %w", i, err)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent stress error: %v", err)
	}
}

func TestW17_PooledBorrowedMaterializerLifecycleAndFallback(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "w17_pmat")
	col := cols[0]
	docID := []byte("p1")
	if _, err := col.Insert(docID, w13_3_makeTemplateDoc(t, "p1", 7)); err != nil {
		t.Fatalf("insert p1: %v", err)
	}
	stored, err := col.Get(docID)
	if err != nil {
		t.Fatalf("get p1: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Pooled TemplateV1 path.
	pm, err := tx.NewPooledBorrowedMaterializer(col)
	if err != nil {
		t.Fatalf("NewPooledBorrowedMaterializer: %v", err)
	}
	if pm.Mat == nil || !pm.Mat.internalPooled {
		t.Fatalf("expected non-nil pooled materializer, got %+v", pm.Mat)
	}
	js, err := pm.Mat.StoredDocumentJSON(stored)
	if err != nil || !bytes.Contains(js, []byte(`"v":7`)) {
		t.Fatalf("StoredDocumentJSON = %q err=%v", js, err)
	}
	// Release clears Mat and is idempotent.
	if err := pm.Release(); err != nil {
		t.Fatalf("pm.Release: %v", err)
	}
	if pm.Mat != nil {
		t.Fatalf("pm.Mat not cleared after Release")
	}
	if err := pm.Release(); err != nil {
		t.Fatalf("pm double Release: %v", err)
	}
	var nilWrapper *PooledBorrowedMaterializer
	if err := nilWrapper.Release(); err != nil {
		t.Fatalf("nil wrapper Release: %v", err)
	}

	// nil collection returns error.
	if _, err := tx.NewPooledBorrowedMaterializer(nil); err == nil {
		t.Fatalf("expected error on nil collection")
	}

	// Public NewStoredDocumentJSONMaterializer remains unpooled.
	pub, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	if pub.internalPooled {
		t.Fatalf("public materializer unexpectedly marked internalPooled")
	}
	if err := pub.Close(); err != nil {
		t.Fatalf("pub.Close: %v", err)
	}

	// nil transaction fallback path is unpooled.
	var nilTx *Transaction
	fbNil, err := nilTx.NewPooledBorrowedMaterializer(col)
	if err != nil {
		t.Fatalf("nilTx NewPooledBorrowedMaterializer: %v", err)
	}
	if fbNil.Mat == nil || fbNil.Mat.internalPooled {
		t.Fatalf("nilTx fallback unexpectedly pooled")
	}
	if err := fbNil.Release(); err != nil {
		t.Fatalf("fbNil.Release: %v", err)
	}

	// Non-TemplateV1 fallback path is unpooled.
	mgrJSON, colsJSON := w13_3_openNativeManager(t, DocumentFormatJSON, "w17_pmat_json")
	txJSON, err := mgrJSON.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction JSON: %v", err)
	}
	defer func() { _ = txJSON.Abort() }()
	fbJSON, err := txJSON.NewPooledBorrowedMaterializer(colsJSON[0])
	if err != nil {
		t.Fatalf("JSON NewPooledBorrowedMaterializer: %v", err)
	}
	if fbJSON.Mat == nil || fbJSON.Mat.internalPooled || fbJSON.gen != 0 {
		t.Fatalf("JSON fallback unexpectedly pooled: gen=%d", fbJSON.gen)
	}
	if err := fbJSON.Release(); err != nil {
		t.Fatalf("fbJSON.Release: %v", err)
	}
}

func TestW17_PooledBorrowedMaterializerStaleCopySafeAfterReuse(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "w17_pmat_gen")
	col := cols[0]
	docID := []byte("g1")
	if _, err := col.Insert(docID, w13_3_makeTemplateDoc(t, "g1", 42)); err != nil {
		t.Fatalf("insert g1: %v", err)
	}
	stored, err := col.Get(docID)
	if err != nil {
		t.Fatalf("get g1: %v", err)
	}

	// Acquire p1, copy value handle, release p1, and abort tx1 so the struct returns to pool.
	// Loop briefly in case a background P drops the sync.Pool entry between Get/Put.
	var (
		reused   bool
		copyOfP1 PooledBorrowedMaterializer
		p2       PooledBorrowedMaterializer
		tx2      *Transaction
	)
	for attempt := 0; attempt < 64; attempt++ {
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		p1, err := tx1.NewPooledBorrowedMaterializer(col)
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("NewPooledBorrowedMaterializer p1: %v", err)
		}
		if p1.gen == 0 {
			_ = p1.Release()
			_ = tx1.Abort()
			t.Fatalf("expected non-zero checkout generation for pooled materializer")
		}
		origPtr := p1.Mat
		copyOfP1 = p1
		if err := p1.Release(); err != nil {
			_ = tx1.Abort()
			t.Fatalf("p1.Release: %v", err)
		}
		if err := tx1.Abort(); err != nil {
			t.Fatalf("tx1.Abort: %v", err)
		}

		tx2, err = mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		p2, err = tx2.NewPooledBorrowedMaterializer(col)
		if err != nil {
			_ = tx2.Abort()
			t.Fatalf("NewPooledBorrowedMaterializer p2: %v", err)
		}
		if p2.Mat == origPtr {
			reused = true
			if p2.gen <= copyOfP1.gen {
				_ = p2.Release()
				_ = tx2.Abort()
				t.Fatalf("expected p2.gen (%d) > copyOfP1.gen (%d)", p2.gen, copyOfP1.gen)
			}
			break
		}
		_ = p2.Release()
		_ = tx2.Abort()
	}
	if !reused {
		t.Fatalf("failed to observe sync.Pool reuse of PooledBorrowedMaterializer within 64 attempts")
	}
	defer func() { _ = tx2.Abort() }()

	refsBefore := p2.Mat.poolRefs.Load()
	// Calling Release on the stale value copy MUST be a no-op and MUST NOT close p2 or drop poolRefs.
	if err := copyOfP1.Release(); err != nil {
		_ = p2.Release()
		t.Fatalf("copyOfP1.Release: %v", err)
	}
	if p2.Mat.IsClosed() {
		_ = p2.Release()
		t.Fatalf("stale copyOfP1.Release closed reused p2.Mat")
	}
	if refsAfter := p2.Mat.poolRefs.Load(); refsAfter != refsBefore {
		_ = p2.Release()
		t.Fatalf("stale copyOfP1.Release changed p2.Mat.poolRefs from %d to %d", refsBefore, refsAfter)
	}
	js, err := p2.Mat.StoredDocumentJSON(stored)
	if err != nil || !bytes.Contains(js, []byte(`"v":42`)) {
		_ = p2.Release()
		t.Fatalf("reused p2.Mat.StoredDocumentJSON after stale release = %q err=%v", js, err)
	}
	if err := p2.Release(); err != nil {
		t.Fatalf("p2.Release: %v", err)
	}

	// Concurrent double-release on value copies under -race.
	for i := 0; i < 64; i++ {
		txc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("race iter %d begin: %v", i, err)
		}
		pc, err := txc.NewPooledBorrowedMaterializer(col)
		if err != nil {
			_ = txc.Abort()
			t.Fatalf("race iter %d acquire: %v", i, err)
		}
		pcCopy := pc
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := pc.Release(); err != nil {
				t.Errorf("race iter %d pc.Release: %v", i, err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := pcCopy.Release(); err != nil {
				t.Errorf("race iter %d pcCopy.Release: %v", i, err)
			}
		}()
		wg.Wait()
		if err := txc.Abort(); err != nil {
			t.Fatalf("race iter %d abort: %v", i, err)
		}
	}
}

func BenchmarkW17_BeginClosePooledCapture(b *testing.B) {
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatTemplateV1, "w17_bench_cap")
	if _, err := cols[0].Insert([]byte("b1"), w13_3_makeTemplateDoc(b, "b1", 1)); err != nil {
		b.Fatalf("seed insert: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		if err := tx.Abort(); err != nil {
			b.Fatalf("Abort: %v", err)
		}
	}
}

func BenchmarkW17_BorrowedMaterializer(b *testing.B) {
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatTemplateV1, "w17_bench_mat")
	col := cols[0]
	if _, err := col.Insert([]byte("b1"), w13_3_makeTemplateDoc(b, "b1", 1)); err != nil {
		b.Fatalf("seed insert: %v", err)
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	b.Run("Pooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pm, err := tx.NewPooledBorrowedMaterializer(col)
			if err != nil {
				b.Fatalf("NewPooledBorrowedMaterializer: %v", err)
			}
			if err := pm.Release(); err != nil {
				b.Fatalf("Release: %v", err)
			}
		}
	})
	b.Run("Unpooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m, err := tx.NewStoredDocumentJSONMaterializer(col)
			if err != nil {
				b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			if err := m.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})
}
