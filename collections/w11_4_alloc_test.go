package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

func w11_4_openTemplateNativeFixture(t testing.TB, withSecondaryIndex bool) (*backenddb.DB, *CollectionManager, *Collection) {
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
	meta := &CollectionMeta{
		Name: "items_w11_4",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "balance", Type: RowColInt64},
					{Name: "tag", Type: RowColString},
					{Name: "active", Type: RowColBool},
					{Name: "meta", Type: RowColJSON, Nullable: true},
				},
			},
		},
	}
	if withSecondaryIndex {
		meta.Indexes = []IndexDefinition{
			{Name: "idx_tag", Field: "tag", ValueType: IndexValueString},
		}
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return d, mgr, col
}

func w11_4_encodeRowKey(id int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(id)^uint64(1<<63))
	return buf[:]
}

func w11_4_makeRowDoc(t testing.TB, id, bal int64, tag string, active bool) []byte {
	t.Helper()
	raw := []byte(fmt.Sprintf(`{"id":%d,"balance":%d,"tag":%q,"active":%t,"meta":null}`, id, bal, tag, active))
	enc, err := EncodeTemplateV1DocumentJSON(raw)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	return enc
}

func w11_4_encodeJSON(t testing.TB, raw []byte) []byte {
	t.Helper()
	enc, err := EncodeTemplateV1DocumentJSON(raw)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	return enc
}

func w11_4_cowStatUint64(t testing.TB, db *backenddb.DB, key string) uint64 {
	t.Helper()
	stats := db.Stats()
	raw, ok := stats[key]
	if !ok {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %s=%q: %v", key, raw, err)
	}
	return v
}

func TestW11_4_RowFieldProjectorFastPlanZeroMapAllocs(t *testing.T) {
	_, _, col := w11_4_openTemplateNativeFixture(t, false)

	// Insert a canonical row-schema document so the collection learns rowTemplateID.
	id1 := w11_4_encodeRowKey(1)
	if _, err := col.Insert(id1, w11_4_makeRowDoc(t, 1, 500, "alpha", true)); err != nil {
		t.Fatalf("Insert id1: %v", err)
	}
	stored1, err := col.Get(id1)
	if err != nil {
		t.Fatalf("Get id1: %v", err)
	}

	// Prime rowTemplateID by running one projector extraction if not yet learned.
	if col.rowTemplateID.Load() == 0 {
		warm, err := col.NewRowFieldProjector([]string{"balance", "tag"}, RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("warm NewRowFieldProjector: %v", err)
		}
		var out [2]ProjectedScalar
		if _, err := warm.Extract(stored1, out[:]); err != nil {
			_ = warm.Close()
			t.Fatalf("warm Extract: %v", err)
		}
		if err := warm.Close(); err != nil {
			t.Fatalf("warm Close: %v", err)
		}
	}
	if col.rowTemplateID.Load() == 0 {
		t.Fatalf("expected rowTemplateID to be learned after initial extraction")
	}

	// Create a new projector: fast plan must be active and BOTH slow-path maps must stay nil!
	proj, err := col.NewRowFieldProjector([]string{"balance", "tag"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() {
		if err := proj.Close(); err != nil {
			t.Errorf("proj.Close: %v", err)
		}
	}()
	if proj.rowSchemaFastID == 0 || proj.rowSchemaFastPlan == nil {
		t.Fatalf("expected active rowSchemaFastPlan, got id=%d plan=%v", proj.rowSchemaFastID, proj.rowSchemaFastPlan)
	}
	if proj.templateByID != nil || proj.templatePlans != nil {
		t.Fatalf("expected lazy nil maps on fast-plan creation, got templateByID=%v templatePlans=%v", proj.templateByID, proj.templatePlans)
	}

	var out [2]ProjectedScalar
	ok, err := proj.Extract(stored1, out[:])
	if err != nil || !ok {
		t.Fatalf("fast-plan Extract: ok=%v err=%v", ok, err)
	}
	if out[0].Kind != ProjectedScalarInt64 || out[0].Int64 != 500 {
		t.Fatalf("out[0]=%+v, want int64(500)", out[0])
	}
	if out[1].Kind != ProjectedScalarString || string(out[1].Bytes) != "alpha" {
		t.Fatalf("out[1]=%+v, want string(alpha)", out[1])
	}
	if proj.templateByID != nil || proj.templatePlans != nil {
		t.Fatalf("fast-plan Extract must leave slow-path maps nil, got templateByID=%v templatePlans=%v", proj.templateByID, proj.templatePlans)
	}

	// Clone must also keep slow-path maps lazily nil on the fast path.
	clone, err := proj.Clone()
	if err != nil {
		t.Fatalf("Clone: %v", err)
	}
	defer func() {
		if err := clone.Close(); err != nil {
			t.Errorf("clone.Close: %v", err)
		}
	}()
	if clone.templateByID != nil || clone.templatePlans != nil {
		t.Fatalf("Clone must keep slow-path maps nil, got templateByID=%v templatePlans=%v", clone.templateByID, clone.templatePlans)
	}
	var cloneOut [2]ProjectedScalar
	if ok, err := clone.Extract(stored1, cloneOut[:]); err != nil || !ok || cloneOut[0].Int64 != 500 || string(cloneOut[1].Bytes) != "alpha" {
		t.Fatalf("clone fast-plan Extract mismatch: ok=%v err=%v out=%+v", ok, err, cloneOut)
	}
	if clone.templateByID != nil || clone.templatePlans != nil {
		t.Fatalf("clone fast-plan Extract must leave slow-path maps nil")
	}

	// Insert a document omitting the nullable meta field (different root template ID -> slow path fallback!).
	id2 := w11_4_encodeRowKey(2)
	if _, err := col.Insert(id2, w11_4_encodeJSON(t, []byte(`{"id":2,"balance":777,"tag":"beta","active":false}`))); err != nil {
		t.Fatalf("Insert id2: %v", err)
	}
	stored2, err := col.Get(id2)
	if err != nil {
		t.Fatalf("Get id2: %v", err)
	}
	// Open a fresh projector that observes stored2 so lazy templateState sees the new template.
	proj2, err := col.NewRowFieldProjector([]string{"balance", "tag"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector proj2: %v", err)
	}
	defer func() {
		if err := proj2.Close(); err != nil {
			t.Errorf("proj2.Close: %v", err)
		}
	}()
	if proj2.templateByID != nil || proj2.templatePlans != nil {
		t.Fatalf("expected lazy nil maps on proj2 creation")
	}
	var out2 [2]ProjectedScalar
	ok, err = proj2.Extract(stored2, out2[:])
	if err != nil || !ok {
		t.Fatalf("slow-path Extract: ok=%v err=%v", ok, err)
	}
	if out2[0].Kind != ProjectedScalarInt64 || out2[0].Int64 != 777 ||
		out2[1].Kind != ProjectedScalarString || string(out2[1].Bytes) != "beta" {
		t.Fatalf("slow-path Extract mismatch: %+v", out2)
	}
	if len(proj2.templateByID) == 0 || len(proj2.templatePlans) == 0 {
		t.Fatalf("expected slow-path maps lazily populated, got len(templateByID)=%d len(templatePlans)=%d", len(proj2.templateByID), len(proj2.templatePlans))
	}
}

func TestW11_4_TxBorrowedMaterializerRefreshRetiredAndCloseSafety(t *testing.T) {
	db, mgr, col := w11_4_openTemplateNativeFixture(t, false)

	id1 := w11_4_encodeRowKey(1)
	if _, err := col.Insert(id1, w11_4_makeRowDoc(t, 1, 100, "init", true)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}
	stored1, err := col.Get(id1)
	if err != nil {
		t.Fatalf("Get id1: %v", err)
	}

	// Nil tx falls back cleanly to standalone collection materializer.
	var nilTx *Transaction
	standaloneMat, err := nilTx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		t.Fatalf("nilTx.NewStoredDocumentJSONMaterializer: %v", err)
	}
	if _, err := standaloneMat.StoredDocumentJSON(stored1); err != nil {
		_ = standaloneMat.Close()
		t.Fatalf("standaloneMat.StoredDocumentJSON: %v", err)
	}
	if err := standaloneMat.Close(); err != nil {
		t.Fatalf("standaloneMat.Close: %v", err)
	}
	if err := standaloneMat.Close(); err != nil {
		t.Fatalf("standaloneMat double Close: %v", err)
	}

	// Part 1: Borrowed materializer + retired stale materializer + RefreshSnapshot + double Close.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	mat1, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("tx.NewStoredDocumentJSONMaterializer(1): %v", err)
	}
	if mat1.nativeRead == nil || !mat1.nativeRead.borrowedCapture || !mat1.nativeReadPooled {
		_ = tx.Abort()
		t.Fatalf("expected borrowed pooled nativeRead on mat1")
	}
	// Simulate a second materializer (e.g. parked retired mat1 + active mat2).
	mat2, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("tx.NewStoredDocumentJSONMaterializer(2): %v", err)
	}
	js, err := mat1.StoredDocumentJSON(stored1)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("mat1.StoredDocumentJSON: %v", err)
	}
	if !bytes.Contains(js, []byte(`"balance":100`)) {
		_ = tx.Abort()
		t.Fatalf("unexpected materialized JSON: %s", js)
	}
	patched, changed, err := mat2.PatchTemplateV1DocumentInto(nil, stored1, []TemplateV1FieldPatch{
		PatchSetInt64("balance", 250),
	})
	if err != nil || !changed {
		_ = tx.Abort()
		t.Fatalf("mat2.PatchTemplateV1DocumentInto: changed=%v err=%v", changed, err)
	}
	patchedJSON, err := mat2.StoredDocumentJSON(patched)
	if err != nil || !bytes.Contains(patchedJSON, []byte(`"balance":250`)) {
		_ = tx.Abort()
		t.Fatalf("unexpected patched JSON: %s err=%v", patchedJSON, err)
	}

	// Concurrent external commit introducing a brand-new nested template.
	id2 := w11_4_encodeRowKey(2)
	if _, err := col.Insert(id2, w11_4_encodeJSON(t, []byte(`{"id":2,"balance":999,"tag":"new","active":true,"meta":{"brand_new_w11_4":42}}`))); err != nil {
		_ = tx.Abort()
		t.Fatalf("external Insert new template: %v", err)
	}
	stored2, err := col.Get(id2)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("Get id2: %v", err)
	}

	// RefreshSnapshot MUST detach and close mat1 and mat2 BEFORE closing old tx.nativeCapture.
	if err := tx.RefreshSnapshot(); err != nil {
		_ = tx.Abort()
		t.Fatalf("RefreshSnapshot: %v", err)
	}
	if !mat1.IsClosed() || !mat2.IsClosed() {
		_ = tx.Abort()
		t.Fatalf("expected mat1 and mat2 closed after RefreshSnapshot, got mat1=%v mat2=%v", mat1.IsClosed(), mat2.IsClosed())
	}
	// Calling Close() twice on already-detached/retired materializers must be an idempotent no-op!
	if err := mat1.Close(); err != nil {
		_ = tx.Abort()
		t.Fatalf("mat1.Close after refresh: %v", err)
	}
	if err := mat1.Close(); err != nil {
		_ = tx.Abort()
		t.Fatalf("mat1 second Close: %v", err)
	}
	if err := mat2.Close(); err != nil {
		_ = tx.Abort()
		t.Fatalf("mat2.Close after refresh: %v", err)
	}
	// Using a closed borrowed materializer must never panic or dereference closed capture.
	if _, err := mat1.StoredDocumentJSON(stored1); err == nil {
		_ = tx.Abort()
		t.Fatalf("expected error reading from closed borrowed materializer")
	}

	// New materializer opened after RefreshSnapshot borrows the refreshed nativeCapture and sees stored2's template.
	mat3, err := tx.NewStoredDocumentJSONMaterializer(col)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("tx.NewStoredDocumentJSONMaterializer(3): %v", err)
	}
	js2, err := mat3.StoredDocumentJSON(stored2)
	if err != nil || !bytes.Contains(js2, []byte(`"brand_new_w11_4":42`)) {
		_ = tx.Abort()
		t.Fatalf("mat3.StoredDocumentJSON after refresh: %s err=%v", js2, err)
	}
	// Abort closes mat3 BEFORE closing tx.nativeCapture.
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx.Abort: %v", err)
	}
	if !mat3.IsClosed() {
		t.Fatalf("expected mat3 closed after tx.Abort")
	}
	if err := mat3.Close(); err != nil {
		t.Fatalf("mat3.Close after tx.Abort: %v", err)
	}

	// Part 2: Commit path + concurrent race stress across workers.
	const workers = 4
	const iters = 25
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				wtx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("w%d i%d begin: %w", workerID, i, err)
					return
				}
				m, err := wtx.NewStoredDocumentJSONMaterializer(col)
				if err != nil {
					_ = wtx.Abort()
					errCh <- fmt.Errorf("w%d i%d mat: %w", workerID, i, err)
					return
				}
				raw, found, err := wtx.GetInto(col.name, id1, nil)
				if err != nil || !found {
					_ = wtx.Abort()
					_ = m.Close()
					errCh <- fmt.Errorf("w%d i%d get: found=%v err=%w", workerID, i, found, err)
					return
				}
				if _, err := m.StoredDocumentJSON(raw); err != nil {
					_ = wtx.Abort()
					_ = m.Close()
					errCh <- fmt.Errorf("w%d i%d materialize: %w", workerID, i, err)
					return
				}
				if i%3 == 0 {
					if err := wtx.RefreshSnapshot(); err != nil {
						_ = wtx.Abort()
						_ = m.Close()
						errCh <- fmt.Errorf("w%d i%d refresh: %w", workerID, i, err)
						return
					}
				}
				if i%2 == 0 {
					if err := wtx.Commit(context.Background()); err != nil {
						_ = m.Close()
						errCh <- fmt.Errorf("w%d i%d commit: %w", workerID, i, err)
						return
					}
				} else {
					if err := wtx.Abort(); err != nil {
						_ = m.Close()
						errCh <- fmt.Errorf("w%d i%d abort: %w", workerID, i, err)
						return
					}
				}
				// Idempotent close after Commit/Abort already closed m.
				if err := m.Close(); err != nil {
					errCh <- fmt.Errorf("w%d i%d post-close: %w", workerID, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify re-entrant acquisition inside tx.Update callback (tx.mu already held) does not deadlock.
	reTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction reentrant: %v", err)
	}
	var reMat *StoredDocumentJSONMaterializer
	matched, chg, err := reTx.Update(col.name, id1, func(current []byte) ([]byte, bool, error) {
		var merr error
		reMat, merr = reTx.NewStoredDocumentJSONMaterializer(col)
		if merr != nil {
			return nil, false, merr
		}
		return reMat.PatchTemplateV1DocumentInto(nil, current, []TemplateV1FieldPatch{
			PatchSetInt64("balance", 333),
		})
	})
	if err != nil || !matched || !chg {
		_ = reTx.Abort()
		t.Fatalf("reentrant Update: matched=%v chg=%v err=%v", matched, chg, err)
	}
	if err := reTx.Commit(context.Background()); err != nil {
		t.Fatalf("reentrant Commit: %v", err)
	}
	if !reMat.IsClosed() {
		t.Fatalf("expected reentrant borrowed materializer closed on Commit")
	}
	if err := reMat.Close(); err != nil {
		t.Fatalf("reentrant mat post-commit Close: %v", err)
	}

	// Part 3: Concurrent -race stress exercising StoredDocumentJSON and
	// MaterializeJSONInto racing directly against mat.Close() and
	// tx.RefreshSnapshot() while other goroutines recycle pooled NativeJSONRead
	// handles from nativeJSONReadPool (regression test for PR #1500 P1).
	const raceRounds = 64
	for r := 0; r < raceRounds; r++ {
		rtx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("race round %d BeginTransaction: %v", r, err)
		}
		rmat, err := rtx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			_ = rtx.Abort()
			t.Fatalf("race round %d NewStoredDocumentJSONMaterializer: %v", r, err)
		}
		startCh := make(chan struct{})
		var rwg sync.WaitGroup
		rwg.Add(3)
		go func() {
			defer rwg.Done()
			<-startCh
			var dst [256]byte
			for k := 0; k < 8; k++ {
				if k%2 == 0 {
					_, _ = rmat.StoredDocumentJSON(stored1)
				} else {
					_, _ = rmat.MaterializeJSONInto(dst[:0], stored1)
				}
			}
		}()
		go func() {
			defer rwg.Done()
			<-startCh
			if r%2 == 0 {
				_ = rmat.Close()
			} else {
				_ = rtx.RefreshSnapshot()
				_ = rmat.Close()
			}
		}()
		go func() {
			defer rwg.Done()
			<-startCh
			// Concurrently open & close another borrowed materializer to
			// aggressively recycle NativeJSONRead handles in nativeJSONReadPool.
			if otherTx, berr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted}); berr == nil {
				if om, merr := otherTx.NewStoredDocumentJSONMaterializer(col); merr == nil {
					_, _ = om.StoredDocumentJSON(stored1)
					_ = om.Close()
				}
				_ = otherTx.Abort()
			}
		}()
		close(startCh)
		rwg.Wait()
		if err := rmat.Close(); err != nil {
			_ = rtx.Abort()
			t.Fatalf("race round %d final mat.Close: %v", r, err)
		}
		if err := rtx.Abort(); err != nil {
			t.Fatalf("race round %d rtx.Abort: %v", r, err)
		}
	}

	// Part 4a: Repeated explicit open/close cycles on one pinned tx unregister
	// closed materializers so tx.borrowedMaterializers stays O(1) (zero growth).
	loopTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction loopTx: %v", err)
	}
	for i := 0; i < 64; i++ {
		lm, err := loopTx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			_ = loopTx.Abort()
			t.Fatalf("loopTx open %d: %v", i, err)
		}
		if err := lm.Close(); err != nil {
			_ = loopTx.Abort()
			t.Fatalf("loopTx close %d: %v", i, err)
		}
	}
	loopTx.borrowedMatMu.Lock()
	remainingTracked := len(loopTx.borrowedMaterializers)
	capTracked := cap(loopTx.borrowedMaterializers)
	loopTx.borrowedMatMu.Unlock()
	if remainingTracked != 0 || capTracked > len(loopTx.borrowedMatInlineBuf) {
		_ = loopTx.Abort()
		t.Fatalf("expected O(1) borrowedMaterializers after open/close loop, got len=%d cap=%d", remainingTracked, capTracked)
	}
	if err := loopTx.Abort(); err != nil {
		t.Fatalf("loopTx.Abort: %v", err)
	}

	// Part 4b: Foreign-DB collection falls back to standalone materializer
	// without borrowing tx.nativeCapture.
	_, _, foreignCol := w11_4_openTemplateNativeFixture(t, false)
	if _, err := foreignCol.Insert(id1, w11_4_makeRowDoc(t, 1, 4242, "foreign", true)); err != nil {
		t.Fatalf("foreignCol Insert: %v", err)
	}
	foreignStored, err := foreignCol.Get(id1)
	if err != nil {
		t.Fatalf("foreignCol Get: %v", err)
	}
	ftx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction ftx: %v", err)
	}
	foreignMat, err := ftx.NewStoredDocumentJSONMaterializer(foreignCol)
	if err != nil {
		_ = ftx.Abort()
		t.Fatalf("ftx.NewStoredDocumentJSONMaterializer(foreignCol): %v", err)
	}
	if foreignMat.nativeRead != nil && foreignMat.nativeRead.borrowedCapture {
		_ = foreignMat.Close()
		_ = ftx.Abort()
		t.Fatalf("foreign collection must NOT borrow ftx.nativeCapture")
	}
	foreignJSON, err := foreignMat.StoredDocumentJSON(foreignStored)
	if err != nil || !bytes.Contains(foreignJSON, []byte(`"balance":4242`)) {
		_ = foreignMat.Close()
		_ = ftx.Abort()
		t.Fatalf("foreignMat.StoredDocumentJSON: %s err=%v", foreignJSON, err)
	}
	if err := foreignMat.Close(); err != nil {
		_ = ftx.Abort()
		t.Fatalf("foreignMat.Close: %v", err)
	}
	if err := ftx.Abort(); err != nil {
		t.Fatalf("ftx.Abort: %v", err)
	}

	// Part 4c: Drop + recreate collection incarnation mismatch rejects borrowing
	// with ErrCollectionNotFound and releases the pooled read cleanly.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "inc_w11_4",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "balance", Type: RowColInt64},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection inc_w11_4: %v", err)
	}
	oldCol, err := mgr.OpenCollection("inc_w11_4")
	if err != nil {
		t.Fatalf("OpenCollection oldCol: %v", err)
	}
	if _, err := mgr.DropCollection("inc_w11_4"); err != nil {
		t.Fatalf("DropCollection inc_w11_4: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "inc_w11_4",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "balance", Type: RowColInt64},
				},
			},
		},
	}); err != nil {
		t.Fatalf("recreate inc_w11_4: %v", err)
	}
	incTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction incTx: %v", err)
	}
	if badMat, err := incTx.NewStoredDocumentJSONMaterializer(oldCol); !errors.Is(err, ErrCollectionNotFound) {
		if badMat != nil {
			_ = badMat.Close()
		}
		_ = incTx.Abort()
		t.Fatalf("expected ErrCollectionNotFound on stale incarnation, got mat=%v err=%v", badMat, err)
	}
	if err := incTx.Abort(); err != nil {
		t.Fatalf("incTx.Abort: %v", err)
	}

	// Part 4d: Collection created AFTER BeginTransaction is absent from
	// tx.nativeCapture; NewStoredDocumentJSONMaterializer falls back cleanly
	// to standalone col.NewStoredDocumentJSONMaterializer().
	lateTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction lateTx: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "late_w11_4",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "balance", Type: RowColInt64},
				},
			},
		},
	}); err != nil {
		_ = lateTx.Abort()
		t.Fatalf("CreateCollection late_w11_4: %v", err)
	}
	lateCol, err := mgr.OpenCollection("late_w11_4")
	if err != nil {
		_ = lateTx.Abort()
		t.Fatalf("OpenCollection late_w11_4: %v", err)
	}
	if _, err := lateCol.Insert(id1, w11_4_encodeJSON(t, []byte(`{"id":1,"balance":888}`))); err != nil {
		_ = lateTx.Abort()
		t.Fatalf("lateCol.Insert: %v", err)
	}
	lateStored, err := lateCol.Get(id1)
	if err != nil {
		_ = lateTx.Abort()
		t.Fatalf("lateCol.Get: %v", err)
	}
	lateMat, err := lateTx.NewStoredDocumentJSONMaterializer(lateCol)
	if err != nil {
		_ = lateTx.Abort()
		t.Fatalf("lateTx.NewStoredDocumentJSONMaterializer(lateCol): %v", err)
	}
	if lateMat.nativeRead != nil && lateMat.nativeRead.borrowedCapture {
		_ = lateMat.Close()
		_ = lateTx.Abort()
		t.Fatalf("late-created collection should fall back to standalone materializer")
	}
	lateJSON, err := lateMat.StoredDocumentJSON(lateStored)
	if err != nil || !bytes.Contains(lateJSON, []byte(`"balance":888`)) {
		_ = lateMat.Close()
		_ = lateTx.Abort()
		t.Fatalf("lateMat.StoredDocumentJSON: %s err=%v", lateJSON, err)
	}
	if err := lateMat.Close(); err != nil {
		_ = lateTx.Abort()
		t.Fatalf("lateMat.Close: %v", err)
	}
	if err := lateTx.Abort(); err != nil {
		t.Fatalf("lateTx.Abort: %v", err)
	}

	// Verify zero COW view / capture leaks after all transactions completed.
	if views := w11_4_cowStatUint64(t, db, "treedb.cache.cow.views"); views != 0 {
		t.Fatalf("leaked cow views after test: %d", views)
	}
}

func TestW11_4_CommitNativePlanSmallPlanReuseAndCloneSlabNoAliasing(t *testing.T) {
	ctx := context.Background()

	// Part 1: Verify tx.cloneDocBytesLocked 3-index slicing prevents append/mutation aliasing.
	txSlab := &Transaction{}
	s1 := txSlab.cloneDocBytesLocked([]byte("first-document-payload"))
	s2 := txSlab.cloneDocBytesLocked([]byte("second-document-payload"))
	s3 := txSlab.cloneDocBytesLocked(bytes.Repeat([]byte("L"), txnDocCloneSlabMaxItem+128))
	if cap(s1) != len(s1) || cap(s2) != len(s2) {
		t.Fatalf("expected 3-index cap == len for slab slices, got s1=%d/%d s2=%d/%d", len(s1), cap(s1), len(s2), cap(s2))
	}
	// Appending to s1 MUST allocate a new array and NEVER overwrite s2!
	_ = append(s1, []byte("-OVERWRITE-ATTEMPT")...)
	if string(s2) != "second-document-payload" {
		t.Fatalf("s2 corrupted by append(s1): got %q", s2)
	}
	s1[0] = 'X'
	if string(s2) != "second-document-payload" {
		t.Fatalf("s2 corrupted by mutating s1: got %q", s2)
	}
	if len(s3) != txnDocCloneSlabMaxItem+128 {
		t.Fatalf("oversized clone length=%d", len(s3))
	}

	// Part 2: Verify directBufferedInsertPlan.reset() clears ALL backing slice elements before pool return.
	plan := getDirectBufferedInsertPlan()
	plan.templateEntries = append(plan.templateEntries, directBufferedRootEntry{key: []byte("t"), value: []byte("tv")})
	plan.primaryEntries = append(plan.primaryEntries, directBufferedRootEntry{key: []byte("p"), value: []byte("pv")})
	plan.indexStateEntries = append(plan.indexStateEntries, directBufferedRootEntry{key: []byte("s"), value: []byte("sv")})
	plan.secondaryRootPlans = append(plan.secondaryRootPlans, directBufferedSecondaryRootPlan{rootName: "sec", indexName: "idx"})
	plan.uniqueValueRootPlans = append(plan.uniqueValueRootPlans, directBufferedUniqueValueRootPlan{indexName: "uniq"})
	plan.rootNames = append(plan.rootNames, "primary")
	plan.policies = append(plan.policies, 1)
	plan.pointerizedPtrs = append(plan.pointerizedPtrs, page.ValuePtr{Offset: 42})
	plan.primaryRootName = "primary"
	plan.stagedBytes = 1234
	// Capture backing arrays before reset.
	primBacking := plan.primaryEntries[:cap(plan.primaryEntries)]
	stateBacking := plan.indexStateEntries[:cap(plan.indexStateEntries)]
	secBacking := plan.secondaryRootPlans[:cap(plan.secondaryRootPlans)]
	namesBacking := plan.rootNames[:cap(plan.rootNames)]
	ptrBacking := plan.pointerizedPtrs[:cap(plan.pointerizedPtrs)]
	plan.reset()
	if primBacking[0].key != nil || primBacking[0].value != nil {
		t.Fatalf("primaryEntries backing not cleared by reset()")
	}
	if stateBacking[0].key != nil || stateBacking[0].value != nil {
		t.Fatalf("indexStateEntries backing not cleared by reset()")
	}
	if secBacking[0].rootName != "" || secBacking[0].indexName != "" {
		t.Fatalf("secondaryRootPlans backing not cleared by reset()")
	}
	if namesBacking[0] != "" {
		t.Fatalf("rootNames backing not cleared by reset()")
	}
	if ptrBacking[0] != (page.ValuePtr{}) {
		t.Fatalf("pointerizedPtrs backing not cleared by reset()")
	}
	if plan.primaryRootName != "" || plan.stagedBytes != 0 {
		t.Fatalf("scalar fields not cleared by reset()")
	}
	putDirectBufferedInsertPlan(plan)

	// Part 3: Sequential multi-index native MVCC commits (inserts, updates, deletes/tombstones)
	// verifying zero byte aliasing across commits and exact secondary index parity.
	_, mgr, col := w11_4_openTemplateNativeFixture(t, true)
	const rounds = 20
	for r := 0; r < rounds; r++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("round %d begin: %v", r, err)
		}
		idA := w11_4_encodeRowKey(int64(r*2 + 1))
		idB := w11_4_encodeRowKey(int64(r*2 + 2))
		tagA := fmt.Sprintf("tag_%02d_a", r)
		tagB := fmt.Sprintf("tag_%02d_b", r)
		if _, err := tx.Insert(col.name, idA, w11_4_makeRowDoc(t, int64(r*2+1), int64(r*10+1), tagA, true)); err != nil {
			_ = tx.Abort()
			t.Fatalf("round %d insert A: %v", r, err)
		}
		if _, err := tx.Insert(col.name, idB, w11_4_makeRowDoc(t, int64(r*2+2), int64(r*10+2), tagB, false)); err != nil {
			_ = tx.Abort()
			t.Fatalf("round %d insert B: %v", r, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("round %d commit insert: %v", r, err)
		}

		// Update idA's tag and delete idB in a follow-up transaction (tests tombstones + secondary updates).
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("round %d begin2: %v", r, err)
		}
		acquired, _, _, _, err := tx2.LockKeyForReadCommittedRefresh(ctx, col.name, idA, RowLockModeUpdate, false, false)
		if err != nil || !acquired {
			_ = tx2.Abort()
			t.Fatalf("round %d lock idA: acq=%v err=%v", r, acquired, err)
		}
		newTagA := fmt.Sprintf("tag_%02d_updated", r)
		ok, err := tx2.Replace(col.name, idA, w11_4_makeRowDoc(t, int64(r*2+1), int64(r*10+100), newTagA, true))
		if err != nil || !ok {
			_ = tx2.Abort()
			t.Fatalf("round %d replace A: ok=%v err=%v", r, ok, err)
		}
		deleted, err := tx2.Delete(col.name, idB)
		if err != nil || !deleted {
			_ = tx2.Abort()
			t.Fatalf("round %d delete B: deleted=%v err=%v", r, deleted, err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("round %d commit update/delete: %v", r, err)
		}
	}

	// Verify every surviving row and every tombstone + secondary index lookup.
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	for r := 0; r < rounds; r++ {
		idA := w11_4_encodeRowKey(int64(r*2 + 1))
		idB := w11_4_encodeRowKey(int64(r*2 + 2))
		rawA, err := col.Get(idA)
		if err != nil {
			t.Fatalf("verify Get A round %d: %v", r, err)
		}
		jsA, err := mat.StoredDocumentJSON(rawA)
		if err != nil {
			t.Fatalf("verify JSON A round %d: %v", r, err)
		}
		var doc struct {
			ID      int64  `json:"id"`
			Balance int64  `json:"balance"`
			Tag     string `json:"tag"`
		}
		if err := json.Unmarshal(jsA, &doc); err != nil {
			t.Fatalf("unmarshal A round %d (%s): %v", r, jsA, err)
		}
		wantTag := fmt.Sprintf("tag_%02d_updated", r)
		if doc.ID != int64(r*2+1) || doc.Balance != int64(r*10+100) || doc.Tag != wantTag {
			t.Fatalf("round %d doc mismatch: got %+v want id=%d bal=%d tag=%q", r, doc, r*2+1, r*10+100, wantTag)
		}
		if rawB, err := col.Get(idB); err != nil || rawB != nil {
			t.Fatalf("round %d deleted idB expected (nil, nil), got rawB=%q err=%v", r, rawB, err)
		}
	}
}

func TestW11_4_LockKeyForReadCommittedRefreshAllocBudget(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := w11_4_openTemplateNativeFixture(t, false)
	id1 := w11_4_encodeRowKey(1)
	if _, err := col.Insert(id1, w11_4_makeRowDoc(t, 1, 100, "lock_alloc", true)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	// Warm pools (tx.rowLocks, tx.rowLockCounts, txnCollectionState, txnRowLockEntry).
	for i := 0; i < 4; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("warm begin: %v", err)
		}
		if _, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, col.name, id1, RowLockModeUpdate, false, false); err != nil {
			_ = tx.Abort()
			t.Fatalf("warm lock: %v", err)
		}
		_ = tx.Abort()
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	// Touch collection once so ensureCollectionLocked is already populated.
	if _, _, err := tx.GetInto(col.name, id1, nil); err != nil {
		t.Fatalf("warm get: %v", err)
	}

	// Measure LockKeyForReadCommittedRefresh on a pre-warmed tx with pooled rowLocks/rowLockCounts + inline key slab.
	allocs := testing.AllocsPerRun(50, func() {
		acq, _, _, _, lerr := tx.LockKeyForReadCommittedRefresh(ctx, col.name, id1, RowLockModeUpdate, false, false)
		if lerr != nil || !acq {
			t.Fatalf("LockKeyForReadCommittedRefresh: acq=%v err=%v", acq, lerr)
		}
		tx.mu.Lock()
		tx.releaseRowLocksLocked()
		tx.rowLockKeyOff = 0
		tx.mu.Unlock()
	})
	// Under -race, runtime race instrumentation can add small overhead; check budget generously for -race vs normal.
	if allocs > 2 {
		t.Fatalf("LockKeyForReadCommittedRefresh allocs/run = %.2f, want <= 2 (inline key slab + pooled rowLocks/rowLockCounts)", allocs)
	}
}

func BenchmarkW11_4_RowFieldProjectorCreateAndProject(b *testing.B) {
	_, _, col := w11_4_openTemplateNativeFixture(b, false)
	id1 := w11_4_encodeRowKey(1)
	if _, err := col.Insert(id1, w11_4_makeRowDoc(b, 1, 500, "bench_tag", true)); err != nil {
		b.Fatalf("Insert: %v", err)
	}
	stored, err := col.Get(id1)
	if err != nil {
		b.Fatalf("Get: %v", err)
	}
	// Warm rowTemplateID.
	warm, err := col.NewRowFieldProjector([]string{"balance", "tag"}, RowFieldProjectorOptions{})
	if err != nil {
		b.Fatalf("warm projector: %v", err)
	}
	var out [2]ProjectedScalar
	if _, err := warm.Extract(stored, out[:]); err != nil {
		b.Fatalf("warm extract: %v", err)
	}
	_ = warm.Close()

	paths := []string{"balance", "tag"}
	b.Run("FastPlan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if err != nil {
				b.Fatalf("NewRowFieldProjector: %v", err)
			}
			ok, err := proj.Extract(stored, out[:])
			if err != nil || !ok {
				b.Fatalf("Extract: ok=%v err=%v", ok, err)
			}
			if err := proj.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})
	b.Run("WithJSONColEmptyAndSingle", func(b *testing.B) {
		jsonPaths := []string{"balance", "tag", "meta"}
		var out3 [3]ProjectedScalar
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			proj, err := col.NewRowFieldProjector(jsonPaths, RowFieldProjectorOptions{})
			if err != nil {
				b.Fatalf("NewRowFieldProjector: %v", err)
			}
			if i%2 == 0 {
				ok, err := proj.Extract(stored, out3[:])
				if err != nil || !ok {
					b.Fatalf("Extract: ok=%v err=%v", ok, err)
				}
			}
			if err := proj.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})
}

func BenchmarkW11_4_TxMaterializerAcquireAndPatch(b *testing.B) {
	_, mgr, col := w11_4_openTemplateNativeFixture(b, false)
	id1 := w11_4_encodeRowKey(1)
	if _, err := col.Insert(id1, w11_4_makeRowDoc(b, 1, 500, "bench_mat", true)); err != nil {
		b.Fatalf("Insert: %v", err)
	}
	stored, err := col.Get(id1)
	if err != nil {
		b.Fatalf("Get: %v", err)
	}
	patches := []TemplateV1FieldPatch{
		PatchSetInt64("balance", 501),
	}
	var dst []byte

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		mat, err := tx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			_ = tx.Abort()
			b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		out, changed, err := mat.PatchTemplateV1DocumentInto(dst[:0], stored, patches)
		if err != nil || !changed {
			_ = mat.Close()
			_ = tx.Abort()
			b.Fatalf("Patch: changed=%v err=%v", changed, err)
		}
		dst = out
		if err := mat.Close(); err != nil {
			_ = tx.Abort()
			b.Fatalf("mat.Close: %v", err)
		}
		if err := tx.Abort(); err != nil {
			b.Fatalf("tx.Abort: %v", err)
		}
	}
}

func BenchmarkW11_4_SmallNativeTxUpdateCommit(b *testing.B) {
	ctx := context.Background()
	_, mgr, col := w11_4_openTemplateNativeFixture(b, true)
	id1 := w11_4_encodeRowKey(1)
	id2 := w11_4_encodeRowKey(2)
	if _, err := col.Insert(id1, w11_4_makeRowDoc(b, 1, 10000, "acct_a", true)); err != nil {
		b.Fatalf("Insert id1: %v", err)
	}
	if _, err := col.Insert(id2, w11_4_makeRowDoc(b, 2, 10000, "acct_b", true)); err != nil {
		b.Fatalf("Insert id2: %v", err)
	}
	var readBuf [512]byte
	var patchDst1, patchDst2 []byte

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		acq1, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, col.name, id1, RowLockModeUpdate, false, false)
		if err != nil || !acq1 {
			_ = tx.Abort()
			b.Fatalf("LockKey1: acq=%v err=%v", acq1, err)
		}
		acq2, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, col.name, id2, RowLockModeUpdate, false, false)
		if err != nil || !acq2 {
			_ = tx.Abort()
			b.Fatalf("LockKey2: acq=%v err=%v", acq2, err)
		}
		mat, err := tx.NewStoredDocumentJSONMaterializer(col)
		if err != nil {
			_ = tx.Abort()
			b.Fatalf("mat: %v", err)
		}
		doc1, found1, err := tx.GetInto(col.name, id1, readBuf[:0])
		if err != nil || !found1 {
			_ = tx.Abort()
			b.Fatalf("GetInto1: found=%v err=%v", found1, err)
		}
		p1, chg1, err := mat.PatchTemplateV1DocumentInto(patchDst1[:0], doc1, []TemplateV1FieldPatch{
			PatchSetInt64("balance", int64(10000-(i+1))),
		})
		if err != nil || !chg1 {
			_ = tx.Abort()
			b.Fatalf("Patch1: chg=%v err=%v", chg1, err)
		}
		patchDst1 = p1
		doc2, found2, err := tx.GetInto(col.name, id2, readBuf[:0])
		if err != nil || !found2 {
			_ = tx.Abort()
			b.Fatalf("GetInto2: found=%v err=%v", found2, err)
		}
		p2, chg2, err := mat.PatchTemplateV1DocumentInto(patchDst2[:0], doc2, []TemplateV1FieldPatch{
			PatchSetInt64("balance", int64(10000+(i+1))),
		})
		if err != nil || !chg2 {
			_ = tx.Abort()
			b.Fatalf("Patch2: chg=%v err=%v", chg2, err)
		}
		patchDst2 = p2
		if ok, err := tx.Replace(col.name, id1, p1); err != nil || !ok {
			_ = tx.Abort()
			b.Fatalf("Replace1: ok=%v err=%v", ok, err)
		}
		if ok, err := tx.Replace(col.name, id2, p2); err != nil || !ok {
			_ = tx.Abort()
			b.Fatalf("Replace2: ok=%v err=%v", ok, err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
		if err := mat.Close(); err != nil {
			b.Fatalf("mat.Close: %v", err)
		}
	}
}
