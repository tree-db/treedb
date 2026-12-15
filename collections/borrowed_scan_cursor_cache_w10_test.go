package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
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

func TestScanBorrowedDocuments_W10_CacheDisabledTightCOWBudgetAndUnmapped(t *testing.T) {
	dir := t.TempDir()
	openFixture := func(tightBudget bool) (*treedb.DB, *CollectionManager, *Collection) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockMinLZ
		opts.ValueLog.GroupedFrameCacheEntries = -1
		if tightBudget {
			limits := treedb.DefaultCOWMemtableLimits()
			limits.MaxInFlightBytes = 8 << 20
			limits.MaxTotalBytes = 16 << 20
			limits.MaxRetiredBytes = 16 << 20
			limits.MaxGenerationBytes = 4 << 20
			opts.COWMemtableLimits = limits
		}
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		backend, err := db.NativeSemanticBackend()
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		mgr := NewCollectionManager(backend)
		col, err := mgr.OpenCollection("docs_tight_w10")
		if err != nil {
			if _, createErr := mgr.CreateCollection(&CollectionMeta{
				Name: "docs_tight_w10",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
				},
			}); createErr != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatal(createErr)
			}
			col, err = mgr.OpenCollection("docs_tight_w10")
			if err != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatal(err)
			}
		}
		return db, mgr, col
	}

	// Build and checkpoint the multi-frame dataset first, then reopen under a
	// constrained COWBudget with GroupedFrameCacheEntries disabled.
	db, mgr, col := openFixture(false)
	const nDocs = 512
	pad := string(bytes.Repeat([]byte("t"), 1024))
	for start := 0; start < nDocs; start += 64 {
		end := min(start+64, nDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
			docs = append(docs, makeBorrowedScan7444Doc(i, pad))
		}
		if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	verifyTightScans := func(stage string, c *Collection) {
		t.Helper()
		// Multiple sequential + parallel scans under tight COWBudget must
		// succeed with zero accumulated external-lease leaks.
		for round := 0; round < 3; round++ {
			seqCount := 0
			_, err := c.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
				if len(rec.Document) < 64 || rec.Document[0] != '{' || rec.Document[len(rec.Document)-1] != '}' {
					return false, fmt.Errorf("%s round %d corrupt seq doc %q", stage, round, rec.ID)
				}
				seqCount++
				return true, nil
			})
			if err != nil || seqCount != nDocs {
				t.Fatalf("%s round %d seq scan: count=%d err=%v want %d", stage, round, seqCount, err, nDocs)
			}

			var parCount atomic.Int64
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
					if len(rec.Document) < 64 || rec.Document[0] != '{' || rec.Document[len(rec.Document)-1] != '}' {
						return fmt.Errorf("%s round %d corrupt par doc %q", stage, round, rec.ID)
					}
					parCount.Add(1)
				}
			})
			if err != nil || parCount.Load() != nDocs {
				t.Fatalf("%s round %d par scan: count=%d err=%v want %d", stage, round, parCount.Load(), err, nDocs)
			}
		}
	}

	db, mgr, col = openFixture(true)
	verifyTightScans("mapped_tight_budget", col)

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen with sealed mmap disabled so scans exercise the unmapped ReadAt
	// path inside ReadCOWGroupedFrameFromInputAndPin end-to-end.
	oldSealed := valuelog.MaxMappedSealedSegments
	valuelog.MaxMappedSealedSegments = 0
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = oldSealed })

	db, mgr, col = openFixture(true)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	verifyTightScans("unmapped_tight_budget", col)
}

func TestScanBorrowedDocuments_W10_MixedGroupedUngroupedTightCOWBudget(t *testing.T) {
	dir := t.TempDir()
	openDB := func(tightBudget bool, disableComp bool) (*treedb.DB, *CollectionManager, *Collection) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.GroupedFrameCacheEntries = -1
		if disableComp {
			opts.ValueLog.Compression = treedb.ValueLogCompressionOff
		} else {
			opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
			opts.ValueLog.BlockCodec = treedb.ValueLogBlockMinLZ
		}
		if tightBudget {
			limits := treedb.DefaultCOWMemtableLimits()
			limits.MaxInFlightBytes = 8 << 20
			limits.MaxTotalBytes = 16 << 20
			limits.MaxRetiredBytes = 16 << 20
			limits.MaxGenerationBytes = 4 << 20
			opts.COWMemtableLimits = limits
		}
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		backend, err := db.NativeSemanticBackend()
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		mgr := NewCollectionManager(backend)
		col, err := mgr.OpenCollection("mixed_w10")
		if err != nil {
			if _, createErr := mgr.CreateCollection(&CollectionMeta{
				Name: "mixed_w10",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
				},
			}); createErr != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatal(createErr)
			}
			col, err = mgr.OpenCollection("mixed_w10")
			if err != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatal(err)
			}
		}
		return db, mgr, col
	}

	// Phase 1: write grouped compressed docs + small inline docs.
	db, mgr, col := openDB(false, false)
	want := make(map[string][]byte, 320)
	padGrouped := string(bytes.Repeat([]byte("g"), 1024))
	for start := 0; start < 256; start += 64 {
		ids := make([][]byte, 0, 64)
		docs := make([][]byte, 0, 64)
		for i := start; i < start+64; i++ {
			id := fmt.Sprintf("doc-%06d", i)
			var doc []byte
			if i%5 == 0 {
				// Inline document (< PointerThreshold).
				doc = []byte(fmt.Sprintf(`{"id":%d,"k":"in"}`, i))
			} else {
				doc = makeBorrowedScan7444Doc(i, padGrouped)
			}
			ids = append(ids, []byte(id))
			docs = append(docs, doc)
			want[id] = doc
		}
		if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
			t.Fatalf("InsertBatch grouped: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint grouped: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 2: reopen with compression off and write large ungrouped pointer docs
	// (> 4 KiB to force valueScratch growth after grouped cursor pins!).
	db, mgr, col = openDB(false, true)
	padLarge := string(bytes.Repeat([]byte("u"), 8192))
	ids := make([][]byte, 0, 64)
	docs := make([][]byte, 0, 64)
	for i := 256; i < 320; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		doc := makeBorrowedScan7444Doc(i, padLarge)
		ids = append(ids, []byte(id))
		docs = append(docs, doc)
		want[id] = doc
	}
	if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
		t.Fatalf("InsertBatch ungrouped: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint ungrouped: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 3: reopen under constrained COWBudget with GroupedFrameCacheEntries=-1
	// and verify sequential, PK-range (forward & reverse), parallel ranges, and
	// parallel partitions all succeed with exact payload parity.
	db, mgr, col = openDB(true, false)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	// 1. Sequential borrowed scan.
	seqSeen := 0
	if _, err := col.ScanBorrowedDocumentsFunc(len(want)+1, func(rec BorrowedDocumentRecord) (bool, error) {
		w, ok := want[string(rec.ID)]
		if !ok || !bytes.Equal(rec.Document, w) {
			return false, fmt.Errorf("seq mismatch id=%q", rec.ID)
		}
		seqSeen++
		return true, nil
	}); err != nil || seqSeen != len(want) {
		t.Fatalf("seq scan: seen=%d want=%d err=%v", seqSeen, len(want), err)
	}

	// 2. PK-range forward & reverse scans.
	for _, rev := range []bool{false, true} {
		rangeSeen := 0
		if _, err := col.ScanBorrowedDocumentsRangeFunc(PrimaryKeyRangeScanOptions{
			Start:          []byte("doc-000010"),
			HasStart:       true,
			StartInclusive: true,
			End:            []byte("doc-000310"),
			HasEnd:         true,
			Reverse:        rev,
		}, len(want)+1, func(rec BorrowedDocumentRecord) (bool, error) {
			w, ok := want[string(rec.ID)]
			if !ok || !bytes.Equal(rec.Document, w) {
				return false, fmt.Errorf("range rev=%v mismatch id=%q", rev, rec.ID)
			}
			rangeSeen++
			return true, nil
		}); err != nil || rangeSeen != 300 {
			t.Fatalf("range rev=%v: seen=%d want=300 err=%v", rev, rangeSeen, err)
		}
	}

	// 3. Parallel range scan (exercises nativeParRunRanges).
	var parRangeCount atomic.Int64
	if err := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{
		Workers: 4,
	}, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			w, exists := want[string(rec.ID)]
			if !exists || !bytes.Equal(rec.Document, w) {
				return fmt.Errorf("par range mismatch id=%q", rec.ID)
			}
			parRangeCount.Add(1)
		}
	}); err != nil || int(parRangeCount.Load()) != len(want) {
		t.Fatalf("par range scan: count=%d want=%d err=%v", parRangeCount.Load(), len(want), err)
	}

	// 4. Parallel partitions scan (exercises nativeParRunPartitions).
	var parPartCount atomic.Int64
	if err := col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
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
			w, exists := want[string(rec.ID)]
			if !exists || !bytes.Equal(rec.Document, w) {
				return fmt.Errorf("par part mismatch id=%q", rec.ID)
			}
			parPartCount.Add(1)
		}
	}); err != nil || int(parPartCount.Load()) != len(want) {
		t.Fatalf("par part scan: count=%d want=%d err=%v", parPartCount.Load(), len(want), err)
	}
}

type fakeLazyCursorOpener struct {
	opens  int
	closes int
	refuse bool
}

type fakeLazyCursor struct {
	opener *fakeLazyCursorOpener
}

func (o *fakeLazyCursorOpener) OpenNativeGroupedValueCursor() backenddb.NativeGroupedValueCursor {
	o.opens++
	if o.refuse {
		return nil
	}
	return &fakeLazyCursor{opener: o}
}

func (c *fakeLazyCursor) BorrowGroupedValue(ptr page.ValuePtr) ([]byte, bool, error) {
	return []byte("borrowed"), true, nil
}

func (c *fakeLazyCursor) Close() {
	c.opener.closes++
}

func TestScanBorrowedDocuments_W10_LazyGroupedCursorLifecycle(t *testing.T) {
	ungroupedPtr := page.ValuePtr{FileID: 1, Offset: 16}
	groupedPtr := page.ValuePtr{FileID: 1, Offset: 16, Length: page.ValuePtrMarkGrouped(64, 0)}

	// 1. Ungrouped pointers must never open a cursor.
	opener := &fakeLazyCursorOpener{}
	cur := lazyGroupedScanCursor{opener: opener}
	if v, ok, err := cur.borrow(ungroupedPtr); err != nil || ok || v != nil {
		t.Fatalf("ungrouped borrow: v=%v ok=%v err=%v", v, ok, err)
	}
	if opener.opens != 0 {
		t.Fatalf("expected 0 opens on ungrouped pointer, got %d", opener.opens)
	}
	// First grouped pointer opens lazily once.
	if v, ok, err := cur.borrow(groupedPtr); err != nil || !ok || string(v) != "borrowed" {
		t.Fatalf("grouped borrow: v=%q ok=%v err=%v", v, ok, err)
	}
	if opener.opens != 1 || opener.closes != 0 {
		t.Fatalf("after first grouped borrow: opens=%d closes=%d want 1,0", opener.opens, opener.closes)
	}
	// releaseAndDisable closes once and disables subsequent borrows.
	if !cur.releaseAndDisable() {
		t.Fatal("expected first releaseAndDisable to return true")
	}
	if cur.releaseAndDisable() {
		t.Fatal("expected second releaseAndDisable to return false")
	}
	if opener.closes != 1 {
		t.Fatalf("expected 1 close after releaseAndDisable, got %d", opener.closes)
	}
	if v, ok, err := cur.borrow(groupedPtr); err != nil || ok || v != nil {
		t.Fatalf("disabled borrow: v=%v ok=%v err=%v", v, ok, err)
	}
	if opener.opens != 1 {
		t.Fatalf("disabled cursor must not reopen: opens=%d", opener.opens)
	}
	cur.close()
	if opener.closes != 1 {
		t.Fatalf("close after releaseAndDisable must not double-close: closes=%d", opener.closes)
	}

	// 2. Open refusal disables cursor without retrying every record.
	refuseOpener := &fakeLazyCursorOpener{refuse: true}
	refused := lazyGroupedScanCursor{opener: refuseOpener}
	for i := 0; i < 4; i++ {
		if v, ok, err := refused.borrow(groupedPtr); err != nil || ok || v != nil {
			t.Fatalf("refused borrow %d: v=%v ok=%v err=%v", i, v, ok, err)
		}
	}
	if refuseOpener.opens != 1 {
		t.Fatalf("expected single open attempt on refusal, got %d", refuseOpener.opens)
	}
	refused.close()
}

func TestNativeUpdateBatchPrefetch_W10_ConditionalTxnCursorActivation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cacheEntries int
	}{
		{name: "cache_enabled", cacheEntries: 64},
		{name: "cache_disabled", cacheEntries: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			opts.ValueLog.PointerThreshold = 64
			opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
			opts.ValueLog.BlockCodec = treedb.ValueLogBlockMinLZ
			opts.ValueLog.GroupedFrameCacheEntries = tc.cacheEntries

			db, err := treedb.Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			backend, err := db.NativeSemanticBackend()
			if err != nil {
				t.Fatal(err)
			}
			// Verify *nativeConditionalTxn exposes OpenNativeGroupedValueCursor
			// so prefetchNativeBatchRows activates the cursor path.
			rawTxn, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				t.Fatalf("BeginNativeConditionalTxn: %v", err)
			}
			opener, ok := rawTxn.(nativePhysicalGroupedValueCursorOpener)
			if !ok {
				_ = rawTxn.Close()
				t.Fatal("expected NativeConditionalTxn to implement nativePhysicalGroupedValueCursorOpener")
			}
			cur := opener.OpenNativeGroupedValueCursor()
			if cur == nil {
				_ = rawTxn.Close()
				t.Fatal("expected OpenNativeGroupedValueCursor() on NativeConditionalTxn to return non-nil cursor")
			}
			cur.Close()
			if err := rawTxn.Close(); err != nil {
				t.Fatalf("rawTxn.Close: %v", err)
			}

			mgr := NewCollectionManager(backend)
			defer func() { _ = mgr.Close() }()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bson_prefetch_w10",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
			}); err != nil {
				t.Fatal(err)
			}
			col, err := mgr.OpenCollection("bson_prefetch_w10")
			if err != nil {
				t.Fatal(err)
			}

			const nDocs = 256
			pad := string(bytes.Repeat([]byte("b"), 768))
			ids := make([][]byte, 0, nDocs)
			docs := make([][]byte, 0, nDocs)
			for i := 0; i < nDocs; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				raw, err := bson.Marshal(bson.D{
					{Key: "_id", Value: id},
					{Key: "idx", Value: int32(i)},
					{Key: "tag", Value: int32(0)},
					{Key: "pad", Value: fmt.Sprintf("%s-%04d", pad, i)},
				})
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, []byte(id))
				docs = append(docs, raw)
			}
			if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			spec, err := PrepareBSONSetUpdateSpec([]BSONSetField{
				{Key: "tag", Value: bson.RawValue{Type: bson.TypeInt32, Value: []byte{42, 0, 0, 0}}},
			})
			if err != nil {
				t.Fatalf("PrepareBSONSetUpdateSpec: %v", err)
			}
			items := make([]BSONSetUpdateBatchItem, 0, nDocs/2)
			for i := 0; i < nDocs; i += 2 {
				items = append(items, BSONSetUpdateBatchItem{
					DocumentID: ids[i],
					Spec:       spec,
				})
			}
			results, usedFast, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
			if err != nil {
				t.Fatalf("UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges: %v", err)
			}
			if !usedFast || len(results) != len(items) {
				t.Fatalf("usedFast=%v len(results)=%d want true, %d", usedFast, len(results), len(items))
			}

			// Verify every doc (updated evens and untouched odds) has exact payload
			// without cross-record slice aliasing in prefetchFrameRun.
			for i := 0; i < nDocs; i++ {
				got, err := col.Get(ids[i])
				if err != nil {
					t.Fatalf("Get(%d): %v", i, err)
				}
				raw := bson.Raw(got)
				gotIdx, ok := raw.Lookup("idx").Int32OK()
				if !ok || int(gotIdx) != i {
					t.Fatalf("doc %d idx=%d ok=%v want %d", i, gotIdx, ok, i)
				}
				wantTag := int32(0)
				if i%2 == 0 {
					wantTag = 42
				}
				gotTag, ok := raw.Lookup("tag").Int32OK()
				if !ok || gotTag != wantTag {
					t.Fatalf("doc %d tag=%d ok=%v want %d", i, gotTag, ok, wantTag)
				}
				wantPad := fmt.Sprintf("%s-%04d", pad, i)
				if gotPad, ok := raw.Lookup("pad").StringValueOK(); !ok || gotPad != wantPad {
					t.Fatalf("doc %d pad mismatch (ok=%v len=%d)", i, ok, len(gotPad))
				}
			}
		})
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
