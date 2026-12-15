package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
)

func openBorrowedScanW10Fixture(tb testing.TB, dir string, cacheEntries int, blockCodec treedb.ValueLogBlockCodec) (*treedb.DB, *CollectionManager, *Collection) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = blockCodec
	if cacheEntries <= 0 {
		opts.ValueLog.GroupedFrameCacheEntries = -1
	} else {
		opts.ValueLog.GroupedFrameCacheEntries = cacheEntries
	}
	db, err := treedb.Open(opts)
	if err != nil {
		tb.Fatal(err)
	}
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	mgr := NewCollectionManager(backend)
	col, err := mgr.OpenCollection("docs_w10")
	if err != nil {
		if _, createErr := mgr.CreateCollection(&CollectionMeta{
			Name: "docs_w10",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
			},
		}); createErr != nil {
			_ = mgr.Close()
			_ = db.Close()
			tb.Fatal(createErr)
		}
		col, err = mgr.OpenCollection("docs_w10")
		if err != nil {
			_ = mgr.Close()
			_ = db.Close()
			tb.Fatal(err)
		}
	}
	return db, mgr, col
}

func TestScanBorrowedDocuments_W10_CursorGroupedFrameEdgeCasesAndReopen(t *testing.T) {
	dir := t.TempDir()
	db, mgr, col := openBorrowedScanW10Fixture(t, dir, 128, treedb.ValueLogBlockMinLZ)

	const nDocs = 512
	pad := string(bytes.Repeat([]byte("z"), 512))
	ids := make([][]byte, 0, 128)
	docs := make([][]byte, 0, 128)
	for i := 0; i < nDocs; i++ {
		ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
		// Mix small inline docs (every 17th) with large grouped pointer docs.
		if i%17 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(`{"id":%d,"k":"in"}`, i)))
		} else {
			docs = append(docs, makeBorrowedScan7444Doc(i, pad))
		}
		if len(ids) == 128 || i == nDocs-1 {
			if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	verifyAllScans := func(stage string, c *Collection) {
		t.Helper()
		// 1. Full sequential borrowed scan.
		seqDocs := make(map[string][]byte, nDocs)
		truncated, err := c.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
			if len(rec.ID) == 0 || len(rec.Document) < 10 || rec.Document[0] != '{' || rec.Document[len(rec.Document)-1] != '}' {
				return false, fmt.Errorf("%s: corrupt borrowed doc id=%q len=%d", stage, rec.ID, len(rec.Document))
			}
			seqDocs[string(rec.ID)] = bytes.Clone(rec.Document)
			return true, nil
		})
		if err != nil || truncated || len(seqDocs) != nDocs {
			t.Fatalf("%s full scan: count=%d truncated=%v err=%v", stage, len(seqDocs), truncated, err)
		}

		// 2. Early stop mid-frame (next=false) must release cursor pin cleanly.
		earlyCount := 0
		truncated, err = c.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
			earlyCount++
			return earlyCount < 37, nil
		})
		if err != nil || truncated || earlyCount != 37 {
			t.Fatalf("%s early stop: count=%d truncated=%v err=%v", stage, earlyCount, truncated, err)
		}

		// 3. Error stop mid-frame must propagate error and release cursor pin cleanly.
		sentinelErr := errors.New("stop-mid-frame")
		errCount := 0
		_, err = c.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
			errCount++
			if errCount == 25 {
				return false, sentinelErr
			}
			return true, nil
		})
		if !errors.Is(err, sentinelErr) {
			t.Fatalf("%s error stop: err=%v want %v", stage, err, sentinelErr)
		}

		// 4. Primary-key range scan (forward & reverse) must match sequential scan.
		rangeCount := 0
		_, err = c.ScanBorrowedDocumentsRangeFunc(PrimaryKeyRangeScanOptions{
			Start:          []byte("doc-000050"),
			HasStart:       true,
			StartInclusive: true,
			End:            []byte("doc-000250"),
			HasEnd:         true,
		}, nDocs, func(rec BorrowedDocumentRecord) (bool, error) {
			want := seqDocs[string(rec.ID)]
			if !bytes.Equal(rec.Document, want) {
				return false, fmt.Errorf("%s range doc mismatch id=%q", stage, rec.ID)
			}
			rangeCount++
			return true, nil
		})
		if err != nil || rangeCount != 200 {
			t.Fatalf("%s range scan: count=%d err=%v want 200", stage, rangeCount, err)
		}

		// 5. Parallel partition scan parity (exercising nativeParRunPartitions cursor).
		var parMu sync.Mutex
		parDocs := make(map[string][]byte, nDocs)
		err = c.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
			Workers:       4,
			MinPartitions: 8,
		}, func(_ int, _ int, next func() (BorrowedDocumentRecord, bool, error)) error {
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
				parMu.Lock()
				parDocs[string(rec.ID)] = bytes.Clone(rec.Document)
				parMu.Unlock()
			}
		})
		if err != nil || len(parDocs) != nDocs {
			t.Fatalf("%s parallel partition scan: count=%d err=%v", stage, len(parDocs), err)
		}
		for id, want := range seqDocs {
			if !bytes.Equal(parDocs[id], want) {
				t.Fatalf("%s parallel partition doc mismatch id=%q", stage, id)
			}
		}
	}

	verifyAllScans("before_reopen", col)

	// Close and reopen: verifies reopened segments + cold cache cursor pin path.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db, mgr, col = openBorrowedScanW10Fixture(t, dir, 128, treedb.ValueLogBlockMinLZ)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	verifyAllScans("after_reopen", col)

	// Concurrent parallel + sequential borrowed scans under -race with Checkpoint + CompactStorage.
	var stop atomic.Bool
	errCh := make(chan error, 8)
	var wg sync.WaitGroup
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for !stop.Load() {
				if id%2 == 0 {
					cnt := 0
					_, err := col.ScanBorrowedDocumentsFunc(nDocs+64, func(rec BorrowedDocumentRecord) (bool, error) {
						if len(rec.Document) < 10 || rec.Document[0] != '{' {
							return false, fmt.Errorf("corrupt seq doc %q", rec.ID)
						}
						cnt++
						return true, nil
					})
					if err != nil || cnt < nDocs {
						errCh <- fmt.Errorf("seq race scan cnt=%d err=%v", cnt, err)
						return
					}
				} else {
					var cnt atomic.Int64
					err := col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
						Workers:       2,
						MinPartitions: 4,
					}, func(_ int, _ int, next func() (BorrowedDocumentRecord, bool, error)) error {
						for {
							rec, ok, err := next()
							if err != nil {
								return err
							}
							if !ok {
								return nil
							}
							if len(rec.Document) < 10 || rec.Document[0] != '{' {
								return fmt.Errorf("corrupt par doc %q", rec.ID)
							}
							cnt.Add(1)
						}
					})
					if err != nil || cnt.Load() < nDocs {
						errCh <- fmt.Errorf("par race scan cnt=%d err=%v", cnt.Load(), err)
						return
					}
				}
			}
		}(g)
	}
	for iter := 0; iter < 3; iter++ {
		if _, err := col.Insert([]byte(fmt.Sprintf("doc-race-%03d", iter)), makeBorrowedScan7444Doc(nDocs+iter, pad)); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Insert race %d: %v", iter, err)
		}
		if err := db.Checkpoint(); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Checkpoint race %d: %v", iter, err)
		}
		if _, err := db.CompactStorage(context.Background(), treedb.CompactStorageOptions{}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("CompactStorage race %d: %v", iter, err)
		}
	}
	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestScanBorrowedDocuments_W10_CacheDisabledDetachedPin(t *testing.T) {
	// With GroupedFrameCacheEntries=0, cursor-local detached pinning still serves
	// all records cleanly across multiple grouped frames.
	db, mgr, col := openBorrowedScanW10Fixture(t, t.TempDir(), 0, treedb.ValueLogBlockMinLZ)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	const nDocs = 384
	pad := string(bytes.Repeat([]byte("q"), 512))
	ids := make([][]byte, 0, 128)
	docs := make([][]byte, 0, 128)
	for i := 0; i < nDocs; i++ {
		ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
		docs = append(docs, makeBorrowedScan7444Doc(i, pad))
		if len(ids) == 128 || i == nDocs-1 {
			if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	count := 0
	_, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
		if len(rec.Document) < 64 || rec.Document[0] != '{' || rec.Document[len(rec.Document)-1] != '}' {
			return false, fmt.Errorf("corrupt doc %q", rec.ID)
		}
		count++
		return true, nil
	})
	if err != nil || count != nDocs {
		t.Fatalf("detached pin scan: count=%d err=%v want %d", count, err, nDocs)
	}
}

func BenchmarkScanBorrowedDocuments_W10_GroupedFrameCursor(b *testing.B) {
	const nDocs = 4096
	pad := string(bytes.Repeat([]byte("p"), 1024))
	needle := []byte(`"tag":"target_1pct"`)

	cases := []struct {
		name         string
		cacheEntries int
		parallel     bool
	}{
		{name: "seq_warm_cache", cacheEntries: 256, parallel: false},
		{name: "seq_cold_cache_disabled", cacheEntries: 0, parallel: false},
		{name: "parallel_4w_warm_cache", cacheEntries: 256, parallel: true},
		{name: "parallel_4w_cold_cache_disabled", cacheEntries: 0, parallel: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			db, mgr, col := openBorrowedScanW10Fixture(b, b.TempDir(), tc.cacheEntries, treedb.ValueLogBlockMinLZ)
			defer func() {
				_ = mgr.Close()
				_ = db.Close()
			}()
			ids := make([][]byte, 0, 128)
			docs := make([][]byte, 0, 128)
			for i := 0; i < nDocs; i++ {
				ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
				docs = append(docs, makeBorrowedScan7444Doc(i, pad))
				if len(ids) == 128 || i == nDocs-1 {
					if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
						b.Fatalf("InsertBatch: %v", err)
					}
					ids = ids[:0]
					docs = docs[:0]
				}
			}
			if err := db.Checkpoint(); err != nil {
				b.Fatalf("Checkpoint: %v", err)
			}

			// Warm once when cache is enabled.
			if tc.cacheEntries > 0 {
				_, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
					_ = bytes.Contains(rec.Document, needle)
					return true, nil
				})
				if err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !tc.parallel {
					matches := 0
					if _, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
						if bytes.Contains(rec.Document, needle) {
							matches++
						}
						return true, nil
					}); err != nil {
						b.Fatal(err)
					}
					if matches == 0 {
						b.Fatal("expected matches > 0")
					}
				} else {
					var matches atomic.Int64
					if err := col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
						Workers:       4,
						MinPartitions: 8,
					}, func(_ int, _ int, next func() (BorrowedDocumentRecord, bool, error)) error {
						local := int64(0)
						for {
							rec, ok, err := next()
							if err != nil {
								return err
							}
							if !ok {
								matches.Add(local)
								return nil
							}
							if bytes.Contains(rec.Document, needle) {
								local++
							}
						}
					}); err != nil {
						b.Fatal(err)
					}
					if matches.Load() == 0 {
						b.Fatal("expected parallel matches > 0")
					}
				}
			}
		})
	}
}
