package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

type sortedBatchCaptureSpy struct {
	backenddb.NativeSemanticCapture
	pointCalls atomic.Int64
	leafCalls  atomic.Int64
	valueCalls atomic.Int64
}

func (s *sortedBatchCaptureSpy) NativeEntryAtRoot(root uint64, key []byte, copyValue bool) (node.LeafEntry, error) {
	s.pointCalls.Add(1)
	return s.NativeSemanticCapture.(backenddb.NativePhysicalReader).NativeEntryAtRoot(root, key, copyValue)
}

func (s *sortedBatchCaptureSpy) NativeEntryAtRootInto(root uint64, key, dst []byte) (node.LeafEntry, error) {
	s.pointCalls.Add(1)
	if into, ok := s.NativeSemanticCapture.(nativePhysicalEntryIntoReader); ok {
		return into.NativeEntryAtRootInto(root, key, dst)
	}
	return s.NativeSemanticCapture.(backenddb.NativePhysicalReader).NativeEntryAtRoot(root, key, true)
}

func (s *sortedBatchCaptureSpy) NativeLeafPage(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	s.leafCalls.Add(1)
	return s.NativeSemanticCapture.(backenddb.NativePhysicalLeafReader).NativeLeafPage(ptr, dst)
}

func (s *sortedBatchCaptureSpy) NativeValueAtPointer(ptr page.ValuePtr, admitOutput func(uint64) error) ([]byte, error) {
	s.valueCalls.Add(1)
	return s.NativeSemanticCapture.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, admitOutput)
}

func (s *sortedBatchCaptureSpy) NativeValueAtPointerInto(ptr page.ValuePtr, dst []byte, admitOutput func(uint64) error) ([]byte, error) {
	s.valueCalls.Add(1)
	if into, ok := s.NativeSemanticCapture.(nativePhysicalValueIntoReader); ok {
		return into.NativeValueAtPointerInto(ptr, dst, admitOutput)
	}
	val, err := s.NativeSemanticCapture.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, admitOutput)
	if err != nil {
		return nil, err
	}
	return append(dst[:0], val...), nil
}

func openSortedBatchFixture(t testing.TB, docFmt DocumentFormat, totalDocs int, withOverlay bool, pointerThresh int) (*treedb.DB, *CollectionManager, *Collection, [][]byte, map[string][]byte) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.LeafPageReadCacheEntries = 256
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	if pointerThresh > 0 {
		opts.ValueLog.PointerThreshold = pointerThresh
	}
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatal(err)
	}
	mgr := NewCollectionManager(backend)
	var closed bool
	t.Cleanup(func() {
		if closed {
			return
		}
		closed = true
		if err := mgr.Close(); err != nil {
			t.Error(err)
		}
		if err := owner.Close(); err != nil {
			t.Error(err)
		}
	})

	const colName = "sorted_batch_w28"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat:        docFmt,
			DataRootStoragePolicy: RootStorageCompressed,
		},
	}); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatal(err)
	}

	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	want := make(map[string][]byte, totalDocs)
	largePad := string(bytes.Repeat([]byte("L"), 1024))
	var tplEnc TemplateV1Encoder
	for i := 0; i < totalDocs; i++ {
		id := make([]byte, 8)
		binary.BigEndian.PutUint64(id, uint64(i*2)) // leave odd gaps for miss testing
		ids[i] = id
		if docFmt == DocumentFormatTemplateV1 {
			doc, err := tplEnc.EncodeDocument([]string{"id", "name", "v"}, []any{int64(i * 2), fmt.Sprintf("row_%05d", i), int64(i * 10)})
			if err != nil {
				t.Fatal(err)
			}
			docs[i] = doc
		} else if pointerThresh > 0 && i == 100 {
			docs[i] = []byte(fmt.Sprintf(`{"id":%d,"pad":"%s"}`, i*2, largePad))
		} else {
			docs[i] = []byte(fmt.Sprintf(`{"id":%d,"name":"row_%05d","v":%d}`, i*2, i, i*10))
		}
		want[string(id)] = docs[i]
	}
	if docFmt == DocumentFormatTemplateV1 {
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &tplEnc); err != nil {
			t.Fatal(err)
		}
	} else {
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Reopen so primary baseRoot holds checkpointed outer leaves on disk.
	closed = true
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err = treedb.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	backend, err = owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatal(err)
	}
	mgr = NewCollectionManager(backend)
	closed = false
	col, err = mgr.OpenCollection(colName)
	if err != nil || col.nativeJSON == nil {
		t.Fatalf("reopen native collection: %v", err)
	}

	if withOverlay {
		ctx := context.Background()
		encodeDoc := func(idVal int64, name string, v int64) []byte {
			if docFmt == DocumentFormatTemplateV1 {
				var fresh TemplateV1Encoder
				doc, err := fresh.EncodeDocument([]string{"id", "name", "v"}, []any{idVal, name, v})
				if err != nil {
					t.Fatal(err)
				}
				return doc
			}
			return []byte(fmt.Sprintf(`{"id":%d,"name":"%s","v":%d}`, idVal, name, v))
		}
		// Build cowBulkRuns + L0 overwrites and tombstones over baseRoot.
		for run := 0; run < 6; run++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			for j := 0; j < 64; j++ {
				idx := (run*17 + j*37) % totalDocs
				id := ids[idx]
				doc := encodeDoc(int64(idx*2), fmt.Sprintf("run%d_%05d", run, idx), int64(run*1000+j))
				if _, err := tx.Replace(colName, id, doc); err != nil {
					_ = tx.Abort()
					t.Fatal(err)
				}
				want[string(id)] = doc
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
		// Delete a spread of keys (must shadow baseRoot with FlagTombstone!).
		delTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		for k := 0; k < totalDocs; k += 29 {
			if _, err := delTx.Delete(colName, ids[k]); err != nil {
				_ = delTx.Abort()
				t.Fatal(err)
			}
			delete(want, string(ids[k]))
		}
		if err := delTx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		// Put an L0 overwrite on top of deleted/existing keys.
		updTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		for k := 0; k < totalDocs; k += 97 {
			doc := encodeDoc(int64(k*2), fmt.Sprintf("l0_%05d", k), 999999)
			replaced, err := updTx.Replace(colName, ids[k], doc)
			if err != nil {
				_ = updTx.Abort()
				t.Fatal(err)
			}
			if !replaced {
				if _, err := updTx.Insert(colName, ids[k], doc); err != nil {
					_ = updTx.Abort()
					t.Fatal(err)
				}
			}
			want[string(ids[k])] = doc
		}
		if err := updTx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return owner, mgr, col, ids, want
}

func TestNativeJSONRead_SortedBatchTombstoneShadowingAndLeafReuse(t *testing.T) {
	t.Run("json_overlay_leaf_pinning_and_admission", func(t *testing.T) {
		_, _, col, ids, _ := openSortedBatchFixture(t, DocumentFormatJSON, 4096, true, 512)
		r, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatal(err)
		}
		origCap := r.capture
		spy := &sortedBatchCaptureSpy{NativeSemanticCapture: origCap}
		r.capture = spy
		defer func() {
			r.capture = origCap
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		}()

		// Build a dense sorted probe list containing existing keys, tombstoned keys,
		// pointer-stored doc (idx 100), L0 overwrites, and odd missing gap keys.
		probeIDs := make([][]byte, 0, len(ids)+len(ids)/8)
		for i, id := range ids {
			probeIDs = append(probeIDs, id)
			if i%8 == 0 {
				gap := make([]byte, 8)
				binary.BigEndian.PutUint64(gap, uint64(i*2+1))
				probeIDs = append(probeIDs, gap)
			}
		}

		// Reference: individual getIntoWithFormat calls.
		type res struct {
			doc    []byte
			format DocumentFormat
			found  bool
		}
		ref := make([]res, len(probeIDs))
		var refBuf []byte
		for i, id := range probeIDs {
			got, f, found, gErr := r.getIntoWithFormat(id, refBuf[:0])
			if gErr != nil {
				t.Fatalf("getIntoWithFormat(%d): %v", i, gErr)
			}
			var cp []byte
			if found {
				cp = bytes.Clone(got)
			}
			ref[i] = res{doc: cp, format: f, found: found}
		}
		if spy.valueCalls.Load() == 0 {
			t.Fatalf("expected ValuePtr fixture doc to exercise NativeValueAtPointer")
		}

		// Verify VisitSortedBatch matches bit-for-bit, bypasses NativeEntryAtRoot,
		// and reduces NativeLeafPage calls by > 10x on dense sorted PKs.
		spy.pointCalls.Store(0)
		spy.leafCalls.Store(0)
		spy.valueCalls.Store(0)
		var batchBuf []byte
		seen := 0
		if err := r.VisitSortedBatch(probeIDs, batchBuf[:0], nil, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			seen++
			if !bytes.Equal(id, probeIDs[idx]) {
				return fmt.Errorf("idx %d id mismatch: got %x want %x", idx, id, probeIDs[idx])
			}
			if found != ref[idx].found || format != ref[idx].format || !bytes.Equal(doc, ref[idx].doc) {
				return fmt.Errorf("idx %d mismatch: got (found=%v fmt=%q doc=%q) want (found=%v fmt=%q doc=%q)",
					idx, found, format, doc, ref[idx].found, ref[idx].format, ref[idx].doc)
			}
			return nil
		}); err != nil {
			t.Fatalf("VisitSortedBatch: %v", err)
		}
		if seen != len(probeIDs) {
			t.Fatalf("seen=%d want %d", seen, len(probeIDs))
		}
		if got := spy.pointCalls.Load(); got != 0 {
			t.Fatalf("VisitSortedBatch must bypass stateless NativeEntryAtRoot, got %d calls", got)
		}
		// Count how many keys actually missed memory layers (baseRoot lookups).
		baseLookups := 0
		for _, id := range probeIDs {
			if _, resolved, _ := r.domain.memoryEntry(id); !resolved {
				baseLookups++
			}
		}
		leafCalls := spy.leafCalls.Load()
		if baseLookups == 0 || leafCalls == 0 {
			t.Fatalf("expected physical base leaf reads: baseLookups=%d leafCalls=%d", baseLookups, leafCalls)
		}
		if ratio := float64(baseLookups) / float64(leafCalls); ratio <= 10.0 {
			t.Fatalf("outer-leaf reuse ratio %.2fx too low (baseLookups=%d leafCalls=%d, want >10x)", ratio, baseLookups, leafCalls)
		}
		t.Logf("sorted batch outer-leaf reuse: baseLookups=%d leafCalls=%d ratio=%.2fx valueCalls=%d",
			baseLookups, leafCalls, float64(baseLookups)/float64(leafCalls), spy.valueCalls.Load())

		// Out-of-order input must still produce identical results (fail-safe cursor reset).
		revIDs := make([][]byte, len(probeIDs))
		for i := range probeIDs {
			revIDs[i] = probeIDs[len(probeIDs)-1-i]
		}
		if err := r.VisitSortedBatch(revIDs, nil, nil, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			orig := len(probeIDs) - 1 - idx
			if found != ref[orig].found || format != ref[orig].format || !bytes.Equal(doc, ref[orig].doc) {
				return fmt.Errorf("out-of-order idx %d mismatch", idx)
			}
			return nil
		}); err != nil {
			t.Fatalf("out-of-order VisitSortedBatch: %v", err)
		}

		// Admission limit error must propagate cleanly without leaking leases.
		admitCalls := 0
		err = r.VisitSortedBatch(probeIDs[:64], nil, func(uint64) error {
			admitCalls++
			return memtable.ErrCOWCapacity
		}, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			return nil
		})
		if !errors.Is(err, memtable.ErrCOWCapacity) || admitCalls == 0 {
			t.Fatalf("expected ErrCOWCapacity from admitOutput, got err=%v admitCalls=%d", err, admitCalls)
		}
	})

	t.Run("template_v1_materialization_parity", func(t *testing.T) {
		_, _, col, ids, _ := openSortedBatchFixture(t, DocumentFormatTemplateV1, 1024, true, 0)
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = mat.Close() }()

		r, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()

		var refBuf, matRef, matBatch []byte
		if err := r.VisitSortedBatch(ids, nil, nil, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			refDoc, refFmt, refFound, gErr := r.getIntoWithFormat(id, refBuf[:0])
			if gErr != nil {
				return gErr
			}
			if found != refFound || format != refFmt || !bytes.Equal(doc, refDoc) {
				return fmt.Errorf("template-v1 raw mismatch idx=%d found=%v/%v", idx, found, refFound)
			}
			if !found {
				return nil
			}
			matRef, gErr = mat.MaterializeJSONInto(matRef[:0], refDoc)
			if gErr != nil {
				return gErr
			}
			matBatch, gErr = mat.MaterializeJSONInto(matBatch[:0], doc)
			if gErr != nil {
				return gErr
			}
			if !bytes.Equal(matRef, matBatch) {
				return fmt.Errorf("template-v1 JSON mismatch idx=%d: %q vs %q", idx, matBatch, matRef)
			}
			return nil
		}); err != nil {
			t.Fatalf("TemplateV1 VisitSortedBatch: %v", err)
		}
	})
}

func TestSortedBatch_ReviewFixes(t *testing.T) {
	t.Run("capture_pinned_against_concurrent_close_and_refresh", func(t *testing.T) {
		_, mgr, col, ids, expected := openSortedBatchFixture(t, DocumentFormatJSON, 1024, false, 0)
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}

		// Commit a newer write outside tx before the batch finishes.
		updated := []byte(`{"id":0,"name":"updated","v":9999}`)
		if _, err := col.Replace(ids[0], updated); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce sync.Once
		batchErrCh := make(chan error, 1)
		seen := make([][]byte, len(ids))

		go func() {
			batchErrCh <- tx.RunSortedBatchRanges(context.Background(), col.name, ids, 2, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, bool) error) error) error {
				return readSub(nil, func(localIdx int, id, doc []byte, found bool) error {
					if workerID == 0 && localIdx == 0 {
						enteredOnce.Do(func() { close(entered) })
						<-release
					}
					if found {
						seen[start+localIdx] = bytes.Clone(doc)
					}
					return nil
				})
			})
		}()

		<-entered

		refreshDone := make(chan error, 1)
		go func() {
			refreshDone <- tx.RefreshSnapshot()
		}()
		select {
		case err := <-refreshDone:
			close(release)
			t.Fatalf("RefreshSnapshot finished while sorted batch held transaction cut (err=%v)", err)
		case <-time.After(25 * time.Millisecond):
		}

		close(release)
		if err := <-batchErrCh; err != nil {
			t.Fatalf("RunSortedBatchRanges: %v", err)
		}
		if err := <-refreshDone; err != nil {
			t.Fatalf("RefreshSnapshot after batch: %v", err)
		}
		if !bytes.Equal(seen[0], expected[string(ids[0])]) {
			t.Fatalf("batch saw mutated snapshot: got %q want %q", seen[0], expected[string(ids[0])])
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort: %v", err)
		}

		// Also verify concurrent Abort waits until an in-flight batch exits.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		entered2 := make(chan struct{})
		release2 := make(chan struct{})
		var entered2Once sync.Once
		batchErrCh2 := make(chan error, 1)
		go func() {
			batchErrCh2 <- tx2.RunSortedBatchRanges(context.Background(), col.name, ids, 2, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, bool) error) error) error {
				return readSub(nil, func(localIdx int, id, doc []byte, found bool) error {
					if workerID == 0 && localIdx == 0 {
						entered2Once.Do(func() { close(entered2) })
						<-release2
					}
					return nil
				})
			})
		}()
		<-entered2
		abortDone := make(chan error, 1)
		go func() {
			abortDone <- tx2.Abort()
		}()
		select {
		case err := <-abortDone:
			close(release2)
			t.Fatalf("Abort finished while sorted batch was active (err=%v)", err)
		case <-time.After(25 * time.Millisecond):
		}
		close(release2)
		if err := <-batchErrCh2; err != nil {
			t.Fatalf("RunSortedBatchRanges (tx2): %v", err)
		}
		if err := <-abortDone; err != nil {
			t.Fatalf("Abort (tx2): %v", err)
		}
	})

	t.Run("overlay_bytes_detached_from_source_mutation", func(t *testing.T) {
		stagedBuf := []byte(`{"v":"staged-original"}`)
		arenaBuf := []byte(`{"v":"cached-original"}`)
		tx := &Transaction{
			rowLocks: map[txnKeyID]RowLockMode{
				{collection: "c", docID: "k2"}: RowLockModeUpdate,
			},
		}
		st := &txnCollectionState{
			name: "c",
			lockedReadCache: map[string]lockedReadSpan{
				"k2": {start: 0, end: len(arenaBuf)},
			},
			lockedReadArena: arenaBuf,
		}
		if _, _, err := st.staged.setWriteBytes([]byte("k1"), txnStagedWrite{op: txnOpPut, document: stagedBuf}); err != nil {
			t.Fatalf("setWriteBytes: %v", err)
		}
		ids := [][]byte{[]byte("k1"), []byte("k2")}
		overlay := tx.snapshotSortedBatchOverlayLocked(st, ids)
		if len(overlay) != 2 {
			t.Fatalf("overlay len=%d want 2", len(overlay))
		}
		// Simulate pool zeroing / arena overwrite after lock release.
		clear(stagedBuf)
		clear(arenaBuf)
		if string(overlay[0].doc) != `{"v":"staged-original"}` {
			t.Fatalf("staged overlay was not detached: got %q", overlay[0].doc)
		}
		if string(overlay[1].doc) != `{"v":"cached-original"}` {
			t.Fatalf("lockedReadCache overlay was not detached: got %q", overlay[1].doc)
		}
	})

	t.Run("worker_error_not_masked_by_cancel", func(t *testing.T) {
		sentinel := memtable.ErrCOWCapacity
		ids := make([][]byte, 16)
		for i := range ids {
			ids[i] = []byte{byte(i)}
		}
		for iter := 0; iter < 20; iter++ {
			err := runDisjointSortedBatchWorkers(context.Background(), ids, 2, func(pctx context.Context, workerID, start, end int) error {
				if workerID == 0 {
					<-pctx.Done()
					return pctx.Err()
				}
				return sentinel
			})
			if !errors.Is(err, sentinel) {
				t.Fatalf("iter %d: expected %v, got %v", iter, sentinel, err)
			}
		}
	})

	t.Run("worker0_panic_joins_siblings_before_unwind", func(t *testing.T) {
		ids := make([][]byte, 16)
		for i := range ids {
			ids[i] = []byte{byte(i)}
		}
		siblingStarted := make(chan struct{})
		siblingExited := atomic.Bool{}
		var recovered any
		var siblingExitedAtDefer bool
		func() {
			defer func() {
				siblingExitedAtDefer = siblingExited.Load()
				recovered = recover()
			}()
			_ = runDisjointSortedBatchWorkers(context.Background(), ids, 2, func(pctx context.Context, workerID, start, end int) error {
				if workerID == 1 {
					close(siblingStarted)
					<-pctx.Done()
					time.Sleep(15 * time.Millisecond)
					siblingExited.Store(true)
					return pctx.Err()
				}
				<-siblingStarted
				panic("worker0-boom")
			})
		}()
		if recovered != "worker0-boom" {
			t.Fatalf("recovered=%v want worker0-boom", recovered)
		}
		if !siblingExitedAtDefer {
			t.Fatalf("caller defer ran before sibling worker exited on worker 0 panic")
		}
	})

	t.Run("native_visit_sorted_batch_panic_releases_visits", func(t *testing.T) {
		_, _, col, ids, _ := openSortedBatchFixture(t, DocumentFormatJSON, 128, false, 0)
		r, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatal(err)
		}
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = r.VisitSortedBatch(ids[:8], nil, nil, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
				panic("visitor-boom")
			})
		}()
		if recovered != "visitor-boom" {
			t.Fatalf("recovered=%v want visitor-boom", recovered)
		}
		r.mu.Lock()
		visits := r.visits
		r.mu.Unlock()
		if visits != 0 {
			t.Fatalf("parent.visits leaked after visitor panic: got %d want 0", visits)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close after recovered panic: %v", err)
		}
		r.mu.Lock()
		capNil := r.capture == nil
		r.mu.Unlock()
		if !capNil {
			t.Fatalf("Close deferred capture disposal due to leaked visits")
		}
	})

	t.Run("reconstruct_invalidates_leaf_batch_state", func(t *testing.T) {
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.LeafPageReadCacheEntries = 256
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.MaxWALBytes = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			if err := mgr.Close(); err != nil {
				t.Error(err)
			}
			if err := owner.Close(); err != nil {
				t.Error(err)
			}
		})
		cfg := &ColumnStoreConfig{
			Enabled: true,
			Columns: []ColumnStoreColumn{
				{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events_r2", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("events_r2")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Seed binary big-endian IDs overlapping retained-stream block keys (0, 1, ...)
		// and checkpoint so both primary and retained-stream domains use leaf-log roots.
		const total = 128
		ids := make([][]byte, total)
		for batchIdx := 0; batchIdx < 4; batchIdx++ {
			bIDs := make([][]byte, 32)
			bDocs := make([][]byte, 32)
			for i := 0; i < 32; i++ {
				n := uint64(batchIdx*32 + i)
				id := make([]byte, 8)
				binary.BigEndian.PutUint64(id, n)
				doc := []byte(fmt.Sprintf(`{"row_id":%d,"kind":"k%d","extra":"v%d"}`, n, n%4, n))
				bIDs[i] = id
				bDocs[i] = doc
				ids[n] = id
			}
			if _, err := col.InsertBatch(bIDs, bDocs); err != nil {
				t.Fatalf("InsertBatch batch %d: %v", batchIdx, err)
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint batch %d: %v", batchIdx, err)
			}
		}

		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()
		if view.nativeRead == nil {
			t.Fatalf("expected nativeRead on cow_btree semantic-stream-v1 collection")
		}
		if !nativeColumnNeedsReconstruct(&view.nativeRead.meta) {
			t.Fatalf("expected nativeColumnNeedsReconstruct=true for semantic-stream-v1 test")
		}

		var refBuf []byte
		saw := 0
		if err := view.VisitSortedBatch(ids, nil, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			refDoc, _, refFound, gErr := view.nativeRead.getIntoWithFormat(id, refBuf[:0])
			if gErr != nil {
				return fmt.Errorf("idx=%d getIntoWithFormat: %w", idx, gErr)
			}
			if found != refFound || !bytes.Equal(doc, refDoc) {
				return fmt.Errorf("idx=%d mismatch: found=%v/%v doc=%q want=%q", idx, found, refFound, doc, refDoc)
			}
			if found {
				saw++
			}
			return nil
		}); err != nil {
			t.Fatalf("VisitSortedBatch semantic-stream reconstruction: %v", err)
		}
		if saw != total {
			t.Fatalf("saw=%d want %d", saw, total)
		}
	})

	t.Run("rls_denied_and_error_leave_caller_dst_untouched", func(t *testing.T) {
		_, _, col, ids, expected := openSortedBatchFixture(t, DocumentFormatJSON, 16, false, 0)
		sentinelErr := errors.New("rls predicate boom")
		var failRLS atomic.Bool
		col.SetRLSPolicy(RLSPolicy{
			Enabled: true,
			ReadPredicate: func(_ context.Context, p Principal, doc []byte) (bool, error) {
				if failRLS.Load() {
					return false, sentinelErr
				}
				return p.TenantID == "allow" && bytes.Contains(doc, []byte(`"id":0,`)), nil
			},
		})
		sentinel := bytes.Repeat([]byte{0xA5}, 256)

		// Denied reads must not write document bytes into caller-owned dst.
		denyCtx := WithPrincipal(context.Background(), Principal{TenantID: "deny"})
		denyView, err := col.OpenCollectionReadViewContext(denyCtx)
		if err != nil {
			t.Fatalf("OpenCollectionReadViewContext(deny): %v", err)
		}
		defer func() { _ = denyView.Close() }()
		denyDst := append([]byte(nil), sentinel...)
		if err := denyView.VisitSortedBatch(ids[:4], denyDst[:0], func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			if found || len(doc) != 0 {
				return fmt.Errorf("denied row %d leaked: found=%v doc=%q", idx, found, doc)
			}
			return nil
		}); err != nil {
			t.Fatalf("VisitSortedBatch(deny): %v", err)
		}
		if !bytes.Equal(denyDst, sentinel) {
			t.Fatalf("denied VisitSortedBatch mutated caller dst backing array: got=%x", denyDst[:32])
		}

		// RLS errors must also leave caller-owned dst untouched.
		failRLS.Store(true)
		errDst := append([]byte(nil), sentinel...)
		err = denyView.VisitSortedBatch(ids[:4], errDst[:0], func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			return fmt.Errorf("unexpected visit on RLS error: idx=%d", idx)
		})
		if !errors.Is(err, sentinelErr) {
			t.Fatalf("expected %v on RLS error, got %v", sentinelErr, err)
		}
		if !bytes.Equal(errDst, sentinel) {
			t.Fatalf("errored VisitSortedBatch mutated caller dst backing array: got=%x", errDst[:32])
		}
		failRLS.Store(false)

		// Allowed read copies only the allowed document into caller dst.
		allowCtx := WithPrincipal(context.Background(), Principal{TenantID: "allow"})
		allowView, err := col.OpenCollectionReadViewContext(allowCtx)
		if err != nil {
			t.Fatalf("OpenCollectionReadViewContext(allow): %v", err)
		}
		defer func() { _ = allowView.Close() }()
		allowDst := append([]byte(nil), sentinel...)
		var allowedCount int
		if err := allowView.VisitSortedBatch(ids[:4], allowDst[:0], func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			if idx == 0 {
				if !found || !bytes.Equal(doc, expected[string(ids[0])]) {
					return fmt.Errorf("allowed row 0 mismatch: found=%v doc=%q", found, doc)
				}
				allowedCount++
			} else if found || len(doc) != 0 {
				return fmt.Errorf("non-matching row %d leaked: found=%v doc=%q", idx, found, doc)
			}
			return nil
		}); err != nil {
			t.Fatalf("VisitSortedBatch(allow): %v", err)
		}
		if allowedCount != 1 {
			t.Fatalf("allowedCount=%d want 1", allowedCount)
		}
	})

	t.Run("reconstruct_inline_value_detached_from_scratch_leaf", func(t *testing.T) {
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.LeafPageReadCacheEntries = 256
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.ValueLog.PointerThreshold = 64 << 10 // keep values inline in outer leaves
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			if err := mgr.Close(); err != nil {
				t.Error(err)
			}
			if err := owner.Close(); err != nil {
				t.Error(err)
			}
		})
		cfg := &ColumnStoreConfig{
			Enabled: true,
			Columns: []ColumnStoreColumn{
				{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "inline_recon_r2", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("inline_recon_r2")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		const total = 64
		ids := make([][]byte, total)
		docs := make([][]byte, total)
		for i := 0; i < total; i++ {
			id := make([]byte, 8)
			binary.BigEndian.PutUint64(id, uint64(i))
			ids[i] = id
			docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"extra":"inline_%d"}`, i, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()
		if view.nativeRead == nil || !nativeColumnNeedsReconstruct(&view.nativeRead.meta) {
			t.Fatalf("expected nativeRead with nativeColumnNeedsReconstruct=true")
		}

		var sub nativeSortedBatchSubReader
		if err := view.nativeRead.initSortedBatchSubReader(&sub); err != nil {
			t.Fatalf("initSortedBatchSubReader: %v", err)
		}
		defer func() { _ = sub.release() }()

		var refBuf []byte
		saw := 0
		if err := sub.child.visitSortedBatchOnChild(ids, nil, nil, true, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
			if !found {
				return fmt.Errorf("idx=%d unexpectedly missing", idx)
			}
			// Verify returned slice does not alias the child's fixed leaf scratch.
			if sc := sub.child.scratch; sc != nil && len(doc) > 0 && len(sc.leaf) > 0 {
				docAddr := uintptr(unsafe.Pointer(&doc[0]))
				leafStart := uintptr(unsafe.Pointer(&sc.leaf[0]))
				leafEnd := uintptr(unsafe.Pointer(&sc.leaf[len(sc.leaf)-1]))
				if docAddr >= leafStart && docAddr <= leafEnd {
					return fmt.Errorf("idx=%d reconstructed doc aliases scratch.leaf", idx)
				}
			}
			refDoc, _, refFound, gErr := view.nativeRead.getIntoWithFormat(id, refBuf[:0])
			if gErr != nil {
				return fmt.Errorf("idx=%d getIntoWithFormat: %w", idx, gErr)
			}
			if !refFound || !bytes.Equal(doc, refDoc) {
				return fmt.Errorf("idx=%d mismatch: got=%q want=%q", idx, doc, refDoc)
			}
			saw++
			return nil
		}); err != nil {
			t.Fatalf("visitSortedBatchOnChild: %v", err)
		}
		if saw != total {
			t.Fatalf("saw=%d want %d", saw, total)
		}
	})

	t.Run("precanceled_ctx_on_inline_paths", func(t *testing.T) {
		_, mgr, col, ids, _ := openSortedBatchFixture(t, DocumentFormatJSON, 300, false, 0)
		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		// CollectionReadView inline path with pre-canceled ctx must not invoke workerFn.
		called := false
		err = view.RunSortedBatchRanges(canceledCtx, ids[:16], 1, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, DocumentFormat, bool) error) error) error {
			called = true
			return nil
		})
		if !errors.Is(err, context.Canceled) || called {
			t.Fatalf("readView pre-canceled inline: err=%v called=%v, want context.Canceled and called=false", err, called)
		}

		// Transaction inline path (staged-created collection) with pre-canceled ctx.
		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		if err := tx.StageCreateCollection(CollectionMeta{Name: "staged_inline_cancel"}); err != nil {
			t.Fatalf("StageCreateCollection(staged): %v", err)
		}
		called = false
		err = tx.RunSortedBatchRanges(canceledCtx, "staged_inline_cancel", ids[:16], 1, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, bool) error) error) error {
			called = true
			return nil
		})
		if !errors.Is(err, context.Canceled) || called {
			t.Fatalf("tx pre-canceled inline: err=%v called=%v, want context.Canceled and called=false", err, called)
		}

		// Mid-batch cancellation on CollectionReadView inline path polls ctx.Err().
		midCtx, midCancel := context.WithCancel(context.Background())
		visited := 0
		err = view.RunSortedBatchRanges(midCtx, ids[:300], 1, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, DocumentFormat, bool) error) error) error {
			return readSub(nil, func(localIdx int, id, doc []byte, format DocumentFormat, found bool) error {
				visited++
				if localIdx == 0 {
					midCancel()
				}
				return nil
			})
		})
		if !errors.Is(err, context.Canceled) || visited >= 300 {
			t.Fatalf("readView mid-batch cancel: err=%v visited=%d, want context.Canceled and visited<300", err, visited)
		}
	})
}

func BenchmarkSortedBatchRead(b *testing.B) {
	for _, overlay := range []bool{false, true} {
		modeName := "CheckpointedOuterLeaves"
		if overlay {
			modeName = "MultiRunOverlay"
		}
		for _, n := range []int{254, 4096} {
			b.Run(fmt.Sprintf("%s/N=%d", modeName, n), func(b *testing.B) {
				_, _, col, allIDs, _ := openSortedBatchFixture(b, DocumentFormatJSON, 8192, overlay, 0)
				ids := allIDs[:n]
				r, err := col.nativeJSON.Capture(col.name)
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = r.Close() }()

				b.Run("PointLoop", func(b *testing.B) {
					buf := make([]byte, 0, 256)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						for _, id := range ids {
							var found bool
							buf, _, found, err = r.getIntoWithFormat(id, buf[:0])
							if err != nil {
								b.Fatal(err)
							}
							_ = found
						}
					}
				})

				b.Run("SortedBatch_Cursor", func(b *testing.B) {
					buf := make([]byte, 0, 256)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						var sub nativeSortedBatchSubReader
						if err := r.initSortedBatchSubReader(&sub); err != nil {
							b.Fatal(err)
						}
						err = sub.child.visitSortedBatchOnChild(ids, buf[:0], nil, true, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
							return nil
						})
						if err != nil {
							_ = sub.release()
							b.Fatal(err)
						}
						if err := sub.release(); err != nil {
							b.Fatal(err)
						}
					}
				})

				b.Run("SortedBatch_NoPendingCursor", func(b *testing.B) {
					buf := make([]byte, 0, 256)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						var sub nativeSortedBatchSubReader
						if err := r.initSortedBatchSubReader(&sub); err != nil {
							b.Fatal(err)
						}
						err = sub.child.visitSortedBatchOnChild(ids, buf[:0], nil, false, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
							return nil
						})
						if err != nil {
							_ = sub.release()
							b.Fatal(err)
						}
						if err := sub.release(); err != nil {
							b.Fatal(err)
						}
					}
				})
			})
		}
	}
}
