package collections

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"unsafe"
)

func TestW16_TransactionAndMaterializerSizes(t *testing.T) {
	txSize := unsafe.Sizeof(Transaction{})
	matSize := unsafe.Sizeof(StoredDocumentJSONMaterializer{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", txSize)
	t.Logf("unsafe.Sizeof(StoredDocumentJSONMaterializer{}) = %d bytes", matSize)
	if txSize > 312 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 312", txSize)
	}
}

func TestW16_MaterializerDoubleCloseAndRCRefreshIsClosed(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "w16_mat_rc")
	col := cols[0]

	if _, err := col.Insert([]byte("d1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"id":"d1","name":"alpha","n":1}`)); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	m1, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer m1: %v", err)
	}
	if m1.IsClosed() {
		t.Fatalf("m1 unexpectedly closed immediately after acquire")
	}

	// Simulate Read Committed snapshot refresh teardown (markClosed=false).
	tx.mu.Lock()
	rcErr := tx.closeBorrowedMaterializersAndDetachLocked(false)
	tx.setBorrowedMaterializerCaptureLocked(tx.nativeCapture)
	tx.mu.Unlock()
	if rcErr != nil {
		t.Fatalf("closeBorrowedMaterializersAndDetachLocked(false): %v", rcErr)
	}
	if !m1.IsClosed() {
		t.Fatalf("m1.IsClosed() = false after RC refresh teardown, want true")
	}

	// Second materializer on the same tx after RC refresh must never alias m1.
	m2, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer m2: %v", err)
	}
	if m2 == m1 {
		t.Fatalf("m2 aliased closed m1 pointer %p", m1)
	}
	if !m1.IsClosed() {
		t.Fatalf("m1.IsClosed() flipped back to false after acquiring m2")
	}
	if m2.IsClosed() {
		t.Fatalf("m2 unexpectedly closed immediately after acquire")
	}

	// Double-Close on m1 must stay idempotent and must not affect live m2.
	if err := m1.Close(); err != nil {
		t.Fatalf("m1 double Close: %v", err)
	}
	if m2.IsClosed() {
		t.Fatalf("m1 double Close closed live m2")
	}
	if err := m2.Close(); err != nil {
		t.Fatalf("m2 Close: %v", err)
	}
	if err := m2.Close(); err != nil {
		t.Fatalf("m2 double Close: %v", err)
	}
	if !m2.IsClosed() {
		t.Fatalf("m2.IsClosed() = false after Close")
	}

	// Non-TemplateV1 path remains safe and independent.
	mgrJSON, colsJSON := w13_3_openNativeManager(t, DocumentFormatJSON, "w16_mat_json")
	txJSON, err := mgrJSON.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction JSON: %v", err)
	}
	defer func() { _ = txJSON.Abort() }()
	mj1, err := txJSON.NewStoredDocumentJSONMaterializer(colsJSON[0])
	if err != nil {
		t.Fatalf("JSON materializer 1: %v", err)
	}
	mj2, err := txJSON.NewStoredDocumentJSONMaterializer(colsJSON[0])
	if err != nil {
		t.Fatalf("JSON materializer 2: %v", err)
	}
	if mj1 == mj2 {
		t.Fatalf("JSON materializers aliased pointer %p", mj1)
	}
	if err := mj1.Close(); err != nil {
		t.Fatalf("mj1 Close: %v", err)
	}
	if !mj1.IsClosed() || mj2.IsClosed() {
		t.Fatalf("unexpected closed state mj1=%v mj2=%v", mj1.IsClosed(), mj2.IsClosed())
	}
	if err := mj2.Close(); err != nil {
		t.Fatalf("mj2 Close: %v", err)
	}
}

func TestW16_MaterializerConcurrentMultiAllocNoAliasing(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "w16_mat_conc")
	col := cols[0]

	if _, err := col.Insert([]byte("c1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"id":"c1","v":1}`)); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	const goroutines = 8
	const perGoroutine = 8
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		seen = make(map[*StoredDocumentJSONMaterializer]struct{}, goroutines*perGoroutine)
	)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			mats := make([]*StoredDocumentJSONMaterializer, 0, perGoroutine)
			for i := 0; i < perGoroutine; i++ {
				m, err := tx.NewStoredDocumentJSONMaterializer(col)
				if err != nil {
					t.Errorf("NewStoredDocumentJSONMaterializer: %v", err)
					return
				}
				mats = append(mats, m)
				mu.Lock()
				if _, dup := seen[m]; dup {
					mu.Unlock()
					t.Errorf("duplicate materializer pointer %p across concurrent acquires", m)
					return
				}
				seen[m] = struct{}{}
				mu.Unlock()
			}
			for _, m := range mats {
				if m.IsClosed() {
					t.Errorf("live materializer %p unexpectedly closed", m)
				}
				if err := m.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
				if err := m.Close(); err != nil {
					t.Errorf("double Close: %v", err)
				}
				if !m.IsClosed() {
					t.Errorf("closed materializer %p reported IsClosed=false", m)
				}
			}
		}()
	}
	wg.Wait()
}

func TestW16_MaterializerInternalPoolLifecycle(t *testing.T) {
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatTemplateV1, "w16_mat_pool")
	col := cols[0]

	if _, err := col.Insert([]byte("p1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"id":"p1","msg":"hello"}`)); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Case 1: Normal acquire + releasePooled lifecycle.
	for i := 0; i < 4; i++ {
		m, err := tx.newBorrowedMaterializerPooled(col)
		if err != nil {
			t.Fatalf("iter %d newBorrowedMaterializerPooled: %v", i, err)
		}
		if m.IsClosed() {
			t.Fatalf("iter %d pooled materializer closed on acquire", i)
		}
		if !m.internalPooled {
			t.Fatalf("iter %d expected internalPooled=true", i)
		}
		if err := m.releasePooled(); err != nil {
			t.Fatalf("iter %d releasePooled: %v", i, err)
		}
	}

	// Case 2: RC refresh closes resources while keeping m out of pool until releasePooled.
	m, err := tx.newBorrowedMaterializerPooled(col)
	if err != nil {
		t.Fatalf("newBorrowedMaterializerPooled before RC refresh: %v", err)
	}
	tx.mu.Lock()
	rcErr := tx.closeBorrowedMaterializersAndDetachLocked(false)
	tx.setBorrowedMaterializerCaptureLocked(tx.nativeCapture)
	tx.mu.Unlock()
	if rcErr != nil {
		t.Fatalf("closeBorrowedMaterializersAndDetachLocked(false): %v", rcErr)
	}
	if !m.IsClosed() {
		t.Fatalf("pooled m.IsClosed() = false after RC refresh")
	}
	if got := m.poolRefs.Load(); got != 1 {
		t.Fatalf("pooled m.poolRefs = %d after RC refresh, want 1", got)
	}
	if err := m.releasePooled(); err != nil {
		t.Fatalf("releasePooled after RC refresh: %v", err)
	}

	// Case 3: Concurrent RC refresh teardown racing with releasePooled.
	for i := 0; i < 64; i++ {
		mc, err := tx.newBorrowedMaterializerPooled(col)
		if err != nil {
			t.Fatalf("race iter %d newBorrowedMaterializerPooled: %v", i, err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := mc.releasePooled(); err != nil {
				t.Errorf("race iter %d releasePooled: %v", i, err)
			}
		}()
		go func() {
			defer wg.Done()
			tx.mu.Lock()
			err := tx.closeBorrowedMaterializersAndDetachLocked(false)
			tx.setBorrowedMaterializerCaptureLocked(tx.nativeCapture)
			tx.mu.Unlock()
			if err != nil {
				t.Errorf("race iter %d RC refresh: %v", i, err)
			}
		}()
		wg.Wait()
	}

	// Case 4: releasePooled on a public non-pooled materializer closes safely without pooling.
	pub, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		t.Fatalf("public NewStoredDocumentJSONMaterializer: %v", err)
	}
	if pub.internalPooled {
		t.Fatalf("public materializer unexpectedly marked internalPooled")
	}
	if err := pub.releasePooled(); err != nil {
		t.Fatalf("public releasePooled: %v", err)
	}
	if !pub.IsClosed() {
		t.Fatalf("public materializer not closed after releasePooled")
	}
	if err := pub.Close(); err != nil {
		t.Fatalf("public double Close after releasePooled: %v", err)
	}
}

func TestW16_UpdateBorrowedAvoidsCloneAndKeepsUpdateIsolated(t *testing.T) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "w16_upd_col")
	col := cols[0]

	id := []byte("u1")
	seedDoc := w14MakePaddedDoc("u1", 1, 740)
	if _, err := col.Insert(id, seedDoc); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Missing doc and nil callback checks.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, _, err := tx.UpdateBorrowed("w16_upd_col", id, nil); err == nil {
		t.Fatalf("expected error on nil callback")
	}
	found, changed, err := tx.UpdateBorrowed("w16_upd_col", []byte("missing"), func(cur []byte) ([]byte, bool, error) {
		t.Fatalf("callback should not run for missing document")
		return nil, false, nil
	})
	if err != nil || found || changed {
		t.Fatalf("missing UpdateBorrowed: found=%v changed=%v err=%v", found, changed, err)
	}

	// Storage-read path: changed=false then error propagation then changed=true.
	sentinelErr := errors.New("boom")
	found, changed, err = tx.UpdateBorrowed("w16_upd_col", id, func(cur []byte) ([]byte, bool, error) {
		if !bytes.Equal(cur, seedDoc) {
			t.Errorf("storage-read mismatch")
		}
		return nil, false, nil
	})
	if err != nil || !found || changed {
		t.Fatalf("noop storage UpdateBorrowed: found=%v changed=%v err=%v", found, changed, err)
	}
	found, changed, err = tx.UpdateBorrowed("w16_upd_col", id, func(cur []byte) ([]byte, bool, error) {
		return nil, true, sentinelErr
	})
	if !errors.Is(err, sentinelErr) || !found || changed {
		t.Fatalf("err storage UpdateBorrowed: found=%v changed=%v err=%v", found, changed, err)
	}

	docV2 := w14MakePaddedDoc("u1", 2, 740)
	found, changed, err = tx.UpdateBorrowed("w16_upd_col", id, func(cur []byte) ([]byte, bool, error) {
		if !bytes.Equal(cur, seedDoc) {
			t.Errorf("storage-read mismatch before replace")
		}
		return docV2, true, nil
	})
	if err != nil || !found || !changed {
		t.Fatalf("mutate storage UpdateBorrowed: found=%v changed=%v err=%v", found, changed, err)
	}

	// foundInWrites path: current matches staged docV2 with zero extra clone.
	docV3 := w14MakePaddedDoc("u1", 3, 740)
	found, changed, err = tx.UpdateBorrowed("w16_upd_col", id, func(cur []byte) ([]byte, bool, error) {
		if !bytes.Equal(cur, docV2) {
			t.Errorf("foundInWrites mismatch")
		}
		return docV3, true, nil
	})
	if err != nil || !found || !changed {
		t.Fatalf("foundInWrites UpdateBorrowed: found=%v changed=%v err=%v", found, changed, err)
	}

	// Public Update still returns an isolated slice unaffected by subsequent staged writes.
	var saved []byte
	var expected []byte
	found, changed, err = tx.Update("w16_upd_col", id, func(cur []byte) ([]byte, bool, error) {
		saved = cur
		expected = slices.Clone(cur)
		return nil, false, nil
	})
	if err != nil || !found || changed {
		t.Fatalf("public Update: found=%v changed=%v err=%v", found, changed, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if !bytes.Equal(saved, expected) {
		t.Fatalf("public Update slice corrupted after Commit")
	}

	// Persisted value is docV3.
	got, err := col.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, docV3) {
		t.Fatalf("persisted doc mismatch: got %q want %q", got, docV3)
	}
}

func BenchmarkW16_NewStoredDocumentJSONMaterializer(b *testing.B) {
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatTemplateV1, "w16_bench_mat")
	col := cols[0]
	if _, err := col.Insert([]byte("b1"), encodeTestDocForFormat(b, DocumentFormatTemplateV1, `{"id":"b1","name":"alpha","n":1}`)); err != nil {
		b.Fatalf("seed insert: %v", err)
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mat, err := tx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		if err := mat.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
}

func BenchmarkW16_NewBorrowedMaterializerPooled(b *testing.B) {
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatTemplateV1, "w16_bench_mat_pool")
	col := cols[0]
	if _, err := col.Insert([]byte("b1"), encodeTestDocForFormat(b, DocumentFormatTemplateV1, `{"id":"b1","name":"alpha","n":1}`)); err != nil {
		b.Fatalf("seed insert: %v", err)
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mat, err := tx.newBorrowedMaterializerPooled(col)
		if err != nil {
			b.Fatalf("newBorrowedMaterializerPooled: %v", err)
		}
		if err := mat.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkW16_Update_vs_UpdateBorrowed(b *testing.B) {
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatJSON, "w16_bench_upd")
	col := cols[0]
	id := []byte("u1")
	doc := w14MakePaddedDoc("u1", 1, 740)
	if _, err := col.Insert(id, doc); err != nil {
		b.Fatalf("seed insert: %v", err)
	}

	b.Run("StorageRead/Update", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := tx.Update("w16_bench_upd", id, func(cur []byte) ([]byte, bool, error) {
				_ = cur[0]
				return nil, false, nil
			}); err != nil {
				b.Fatalf("Update: %v", err)
			}
		}
	})

	b.Run("StorageRead/UpdateBorrowed", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := tx.UpdateBorrowed("w16_bench_upd", id, func(cur []byte) ([]byte, bool, error) {
				_ = cur[0]
				return nil, false, nil
			}); err != nil {
				b.Fatalf("UpdateBorrowed: %v", err)
			}
		}
	})

	b.Run("FoundInWrites/Update", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if ok, err := tx.Replace("w16_bench_upd", id, doc); err != nil || !ok {
			b.Fatalf("Replace: ok=%v err=%v", ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := tx.Update("w16_bench_upd", id, func(cur []byte) ([]byte, bool, error) {
				_ = cur[0]
				return nil, false, nil
			}); err != nil {
				b.Fatalf("Update: %v", err)
			}
		}
	})

	b.Run("FoundInWrites/UpdateBorrowed", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if ok, err := tx.Replace("w16_bench_upd", id, doc); err != nil || !ok {
			b.Fatalf("Replace: ok=%v err=%v", ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := tx.UpdateBorrowed("w16_bench_upd", id, func(cur []byte) ([]byte, bool, error) {
				_ = cur[0]
				return nil, false, nil
			}); err != nil {
				b.Fatalf("UpdateBorrowed: %v", err)
			}
		}
	})
}
