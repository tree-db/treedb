package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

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
