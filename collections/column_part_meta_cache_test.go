package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func buildWidePartImageForMetaCacheTest(tb testing.TB, numCols int, rows int, partID uint64) (typedColumnAdapterOptions, typedcolumn.ColumnPartImage) {
	tb.Helper()
	fields := make([]TypedStorageField, 0, numCols)
	fields = append(fields,
		TypedStorageField{Name: "CounterID", Path: "CounterID", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64, Nullable: true},
		TypedStorageField{Name: "EventDate", Path: "EventDate", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueString, Dictionary: true},
		TypedStorageField{Name: "URL", Path: "URL", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueString, Dictionary: true},
	)
	for c := len(fields); c < numCols; c++ {
		if c%4 == 0 {
			fields = append(fields, TypedStorageField{
				Name:       fmt.Sprintf("str_%03d", c),
				Path:       fmt.Sprintf("str_%03d", c),
				Owner:      TypedStorageOwnerColumnPart,
				ValueType:  ColumnStoreValueString,
				Dictionary: true,
			})
		} else {
			fields = append(fields, TypedStorageField{
				Name:      fmt.Sprintf("col_%03d", c),
				Path:      fmt.Sprintf("col_%03d", c),
				Owner:     TypedStorageOwnerColumnPart,
				ValueType: ColumnStoreValueInt64,
			})
		}
	}

	opts := typedColumnAdapterOptions{
		PartID:        partID,
		SchemaVersion: 42,
		Fields:        fields,
	}
	partRows := make([]typedColumnAdapterRow, rows)
	for r := 0; r < rows; r++ {
		vals := make(map[string]columnDeclaredValue, numCols)
		vals["CounterID"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64(50 + (r/8192)*10)}
		vals["EventDate"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("2013-07-%02d", 1+(r%31))}
		vals["URL"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://example.org/p/%d", r%128)}
		for c := 3; c < numCols; c++ {
			f := fields[c]
			if f.ValueType == ColumnStoreValueString {
				vals[f.Path] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("v%d_%d", c, r%16)}
			} else {
				vals[f.Path] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64(r + c)}
			}
		}
		partRows[r] = typedColumnAdapterRow{
			PrimaryID: int64(r + 1),
			Values:    vals,
		}
	}
	adapterPart, err := buildTypedColumnAdapterPart(opts, partRows)
	if err != nil {
		tb.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := adapterPart.buildImage()
	if err != nil {
		tb.Fatalf("buildImage: %v", err)
	}
	return opts, img
}

func TestColumnPartMetaCache_HitMissEvictionAndInvalidation(t *testing.T) {
	opts, img := buildWidePartImageForMetaCacheTest(t, 24, 16384, 1)
	raw := img.Bytes

	// 1. Dedicated bounded cache: verify miss -> hit, detached payloads, and byte-budget eviction.
	cache := newColumnPartHeaderCacheWithPartMetaBudget(16, 4<<20)
	ref1 := ColumnAssetRef{Namespace: "ns", FileID: 1, Offset: 0, Length: int64(len(raw)), Checksum: 0x1111}
	ref2 := ColumnAssetRef{Namespace: "ns", FileID: 2, Offset: 0, Length: int64(len(raw)), Checksum: 0x2222}

	_, meta1, hit1, err := lookupOrParseColumnPartMetaInCache(cache, "/tmp/meta-test", ref1, raw)
	if err != nil {
		t.Fatalf("cold lookupOrParseColumnPartMetaInCache: %v", err)
	}
	if hit1 || meta1 == nil || meta1.part == nil {
		t.Fatalf("expected cold miss with non-nil meta, got hit=%v meta=%v", hit1, meta1)
	}
	// Verify every cached block payload is detached (nil) so raw/mmap bytes are never retained.
	for colName, col := range meta1.part.Columns {
		for bi, blk := range col.Blocks {
			if blk.Granule.Payload != nil {
				t.Fatalf("column %q block %d retained non-nil Payload in cached partMeta", colName, bi)
			}
		}
	}
	if len(meta1.blockDataOffsets) == 0 {
		t.Fatalf("expected blockDataOffsets populated for detached partMeta")
	}

	_, meta1Again, hit2, err := lookupOrParseColumnPartMetaInCache(cache, "/tmp/meta-test", ref1, raw)
	if err != nil {
		t.Fatalf("warm lookupOrParseColumnPartMetaInCache: %v", err)
	}
	if !hit2 || meta1Again != meta1 {
		t.Fatalf("expected warm hit returning same canonical meta pointer, hit=%v same=%v", hit2, meta1Again == meta1)
	}
	st := cache.stats()
	if st.PartMetaHits != 1 || st.PartMetaMisses != 1 || st.PartMetaEntries != 1 || st.PartMetaBytes != meta1.approxBytes {
		t.Fatalf("unexpected cache stats after hit: %+v (meta1.approxBytes=%d)", st, meta1.approxBytes)
	}

	// 2. Byte-budget eviction: budget holds exactly 1 partMeta; inserting ref2 evicts ref1's partMeta
	//    while preserving ref1's lightweight imageHeader entry.
	tightBudget := meta1.approxBytes + meta1.approxBytes/2
	tightCache := newColumnPartHeaderCacheWithPartMetaBudget(16, tightBudget)
	if _, _, _, err := lookupOrParseColumnPartMetaInCache(tightCache, "/tmp/meta-test", ref1, raw); err != nil {
		t.Fatalf("tight ref1: %v", err)
	}
	if _, _, _, err := lookupOrParseColumnPartMetaInCache(tightCache, "/tmp/meta-test", ref2, raw); err != nil {
		t.Fatalf("tight ref2: %v", err)
	}
	tst := tightCache.stats()
	if tst.PartMetaEvictions != 1 || tst.PartMetaEntries != 1 || tst.PartMetaBytes > tightBudget {
		t.Fatalf("expected 1 partMeta eviction within budget=%d, got stats=%+v", tightBudget, tst)
	}
	if tst.ActiveEntries != 2 {
		t.Fatalf("expected lightweight header entries preserved (ActiveEntries=2), got %+v", tst)
	}

	// 3. Invalidation resets partMetaBytes and drops entries cleanly.
	cache.invalidateSegment("/tmp/meta-test", "ns", 1)
	stAfterInv := cache.stats()
	if stAfterInv.PartMetaEntries != 0 || stAfterInv.PartMetaBytes != 0 || stAfterInv.ActiveEntries != 0 {
		t.Fatalf("expected clean segment invalidation, got %+v", stAfterInv)
	}

	// 4. Schema validation cache rejects mismatched SchemaVersion / altered field definitions.
	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()

	schemaCtx, err := newTypedColumnAdapterProjectedSchemaContext(opts)
	if err != nil {
		t.Fatalf("newTypedColumnAdapterProjectedSchemaContext: %v", err)
	}
	var reuse typedColumnAdapterPart
	p1, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(opts, schemaCtx, "/tmp/meta-test", ref1, raw, false, true, &reuse)
	if err != nil {
		t.Fatalf("warm parse with schemaCtx: %v", err)
	}
	if p1.part == nil || !p1.part.columnsShared || !p1.part.detachedPayloads {
		t.Fatalf("expected shared columns and detached payloads on cached parse")
	}

	badVersionOpts := opts
	badVersionOpts.SchemaVersion = opts.SchemaVersion + 1
	if _, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(badVersionOpts, nil, "/tmp/meta-test", ref1, raw, false, true, nil); err == nil {
		t.Fatalf("expected schema version mismatch error, got nil")
	}

	badFieldOpts := opts
	badFieldOpts.Fields = append([]TypedStorageField(nil), opts.Fields...)
	badFieldOpts.Fields[0].ValueType = ColumnStoreValueString
	if _, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(badFieldOpts, nil, "/tmp/meta-test", ref1, raw, false, true, nil); err == nil {
		t.Fatalf("expected schema field type mismatch error, got nil")
	}
}

func TestColumnPartMetaCache_ConcurrentReadAndDetachedPayloadDecode(t *testing.T) {
	col, cleanup := openZeroCopyTestCollection(t, "part_meta_concurrent", 4, 20000, false)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()

	cache := newColumnBlockCache(64 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	cols := []string{"day", "amount", "opt_num", "score", "flag", "url", "tag"}
	baseRows, baseStats, _ := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	})
	if len(baseRows) != 80000 || baseStats.PartsScanned != 4 {
		t.Fatalf("baseline rows=%d stats=%+v", len(baseRows), baseStats)
	}

	// Exercise concurrent readers with both cached hits, cache misses (evicted block cache),
	// and disabled block cache fallback (ensureAttachedColumnPart) under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			opts := ColumnarBatchScanOptions{
				Workers:                       2,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				ZeroCopyGranules:              id%2 == 0,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpGte, IntVal: 0},
					{Column: "url", Op: ColumnZoneOpNeq, IsString: true, StrVal: "never-matches"},
				},
			}
			var count atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				count.Add(int64(batch.Rows))
				return nil
			})
			if err != nil {
				errCh <- err
				return
			}
			if count.Load() != 80000 {
				errCh <- fmt.Errorf("goroutine %d got rows=%d want 80000", id, count.Load())
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent scan error: %v", err)
	}

	// Verify PartMetaHits actually increased on warm reads.
	st := globalColumnPartHeaderCache.stats()
	if st.PartMetaHits == 0 {
		t.Fatalf("expected PartMetaHits > 0 across concurrent scans, got %+v", st)
	}

	// Verify block-cache-disabled fallback transparently attaches payloads via ensureAttachedColumnPart.
	restoreDisabled := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
	disabledRows, disabledStats, _ := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	})
	restoreDisabled()
	if disabledStats.RowsScanned != 80000 || len(disabledRows) != len(baseRows) {
		t.Fatalf("disabled block cache fallback mismatch: rows=%d stats=%+v", len(disabledRows), disabledStats)
	}
	for i := range baseRows {
		if baseRows[i] != disabledRows[i] {
			t.Fatalf("row %d mismatch: got %+v want %+v", i, disabledRows[i], baseRows[i])
		}
	}
}

func TestScanProjectedColumnsParallel_NullableIntGranulePruningAndPreDictSkip(t *testing.T) {
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := NewCollectionManager(d)

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "q36_shape", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q36_shape")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const rowsPerPart = 24576 // 3 granules of 8192 rows per part
	// Part 0 (gap part): granule 0 has CounterID in [1..40], granule 1 is all NULL,
	// granule 2 has CounterID in [80..120]. Part [min, max] = [1, 120] covers 62,
	// so part-level zone map passes, but granule-level pruning eliminates ALL 3 granules
	// BEFORE decoding string dictionaries!
	// Part 1 (match part): granule 0 has CounterID=10, granule 1 has CounterID=62 (with
	// EventDate="2013-07-15"), granule 2 is all NULL. Only granule 1 survives!
	for p := 0; p < 2; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			g := i / 8192
			ids[i] = []byte(fmt.Sprintf("p%d-r%05d", p, i))
			url := fmt.Sprintf("https://host.example/p%d/g%d/%d", p, g, i%64)
			if p == 0 {
				switch g {
				case 0:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":"2013-07-10","URL":%q}`, 1+(i%40), url))
				case 1:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":null,"EventDate":"2013-07-12","URL":%q}`, url))
				default:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":"2013-07-14","URL":%q}`, 80+(i%41), url))
				}
			} else {
				switch g {
				case 0:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":10,"EventDate":"2013-07-05","URL":%q}`, url))
				case 1:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":62,"EventDate":"2013-07-15","URL":%q}`, url))
				default:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":null,"EventDate":"2013-07-20","URL":%q}`, url))
				}
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(32 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	dictDecodesBefore := typedColumnAdapterDictSectionDecodeCalls.Load()
	var matchedRows atomic.Int64
	stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"CounterID", "EventDate", "URL"}, ColumnarBatchScanOptions{
		Workers:                       1,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
			{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
			{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c := &batch.Columns[0]
		for r := 0; r < batch.Rows; r++ {
			if c.Valid == nil || c.Valid[r] {
				if c.Int64s[r] == 62 {
					matchedRows.Add(1)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel Q36 shape: %v", err)
	}
	dictDecodesAfter := typedColumnAdapterDictSectionDecodeCalls.Load()

	if matchedRows.Load() != 8192 {
		t.Fatalf("matched CounterID=62 rows=%d want 8192", matchedRows.Load())
	}
	if stats.PartsPruned != 1 || stats.PartsScanned != 1 || stats.GranulesScanned != 1 || stats.GranulesPruned != 5 {
		t.Fatalf("expected 1 part pruned (gap part) and 5/6 granules pruned, got %+v", stats)
	}
	// Only Part 1 should have decoded dictionaries: with canDeferEarlyDicts,
	// Part 1 decodes EventDate early for string zone pruning and URL lazily
	// after surviving (2 per-column calls total; decoding the pruned gap part
	// would produce >= 3 calls).
	if got := dictDecodesAfter - dictDecodesBefore; got != 2 {
		t.Fatalf("expected 2 per-column dictionary decodes on the 1 scanned part (gap part skipped pre-dict), got %d", got)
	}
	// Verify via the block cache itself that neither EventDate nor URL dict was
	// cached for the pruned gap part (Part 0), while both were cached for Part 1.
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
	}
	if len(view.TypedColumnPartRefs) != 2 {
		closeView()
		t.Fatalf("expected 2 typed column part refs, got %d", len(view.TypedColumnPartRefs))
	}
	gapRef := view.TypedColumnPartRefs[0].Ref
	matchRef := view.TypedColumnPartRefs[1].Ref
	rootDir := view.ColumnAssetRootDir
	closeView()
	gapKey, ok := columnBlockPartKeyForCleanRoot(rootDir, gapRef)
	if !ok {
		t.Fatalf("expected cacheable gap part key for %+v", gapRef)
	}
	matchKey, ok := columnBlockPartKeyForCleanRoot(rootDir, matchRef)
	if !ok {
		t.Fatalf("expected cacheable match part key for %+v", matchRef)
	}
	for _, colName := range []string{"EventDate", "URL"} {
		if _, hit := cache.getDict(gapKey, colName, columnBlockDictModeValuesByCode); hit {
			t.Fatalf("expected pruned gap part (Part 0) dict %q NOT cached", colName)
		}
		if _, hit := cache.getDict(matchKey, colName, columnBlockDictModeValuesByCode); !hit {
			t.Fatalf("expected matching part (Part 1) dict %q to be cached", colName)
		}
	}

	// Verify nullable NEQ / negated predicates stay conservative (never drop NULL granules!).
	var nullCount atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"CounterID"}, ColumnarBatchScanOptions{
		Workers: 1,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "CounterID", Op: ColumnZoneOpNeq, IntVal: 62},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c := &batch.Columns[0]
		for r := 0; r < batch.Rows; r++ {
			if c.Valid != nil && !c.Valid[r] {
				nullCount.Add(1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("nullable NEQ scan: %v", err)
	}
	if nullCount.Load() != 16384 {
		t.Fatalf("nullable NEQ dropped NULL rows: got %d want 16384", nullCount.Load())
	}
}

func TestScanProjectedColumnsParallel_PreFilterContiguousCompactionAndGranuleZeroCopy(t *testing.T) {
	// 1. Unit test compactProjectedColumnSlice contiguous multi-granule zero-copy sub-slicing.
	srcInts := []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	src := ProjectedColumnSlice{Name: "x", Kind: ProjectedColumnInt64, Int64s: srcInts}
	offs := []int{0, 3, 6, 9, 12}

	// Contiguous middle run [1, 2] -> rows [3, 9) must sub-slice srcInts directly (zero copy).
	var scratch typedColumnProjectedColumnScratch
	contig := compactProjectedColumnSlice(src, offs, []bool{false, true, true, false}, 2, 6, &scratch)
	if len(contig.Int64s) != 6 || &contig.Int64s[0] != &srcInts[3] {
		t.Fatalf("expected zero-copy contiguous sub-slice, got len=%d ptrEqual=%v", len(contig.Int64s), len(contig.Int64s) > 0 && &contig.Int64s[0] == &srcInts[3])
	}
	if scratch.int64s != nil {
		t.Fatalf("expected scratch untouched on contiguous run")
	}

	// Non-contiguous run [0, 2] -> rows [0..3) + [6..9) must copy into scratch.
	nonContig := compactProjectedColumnSlice(src, offs, []bool{true, false, true, false}, 2, 6, &scratch)
	wantNonContig := []int64{0, 1, 2, 6, 7, 8}
	if len(nonContig.Int64s) != len(wantNonContig) {
		t.Fatalf("non-contiguous len=%d want %d", len(nonContig.Int64s), len(wantNonContig))
	}
	for i, w := range wantNonContig {
		if nonContig.Int64s[i] != w {
			t.Fatalf("non-contiguous[%d]=%d want %d", i, nonContig.Int64s[i], w)
		}
	}

	// 2. End-to-end PreFilterGranule zero-copy, lazy payload dict decode, parity, mutations, and fallbacks.
	col, cleanup := openZeroCopyTestCollection(t, "prewhere_zc_granule", 4, 24576, false)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(64 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	// Select only rows in part 2's granule 1: day in [208192, 216384).
	const loDay, hiDay = int64(208192), int64(216384)
	cols := []string{"day", "amount", "opt_num", "url", "tag"}

	// Cold PreFilterGranule run: verify lazy payload dictionary decode skips non-matching parts (parts 0, 1, 3).
	dictDecodesBefore := typedColumnAdapterDictSectionDecodeCalls.Load()
	var zcSum atomic.Int64
	var zcRows atomic.Int64
	var zcCallbacks atomic.Int64
	var preCallbacks atomic.Int64
	zcStats, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PreFilterColumns:              []string{"day"},
		PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
			preCallbacks.Add(1)
			days := pre.Columns[0].Int64s
			for _, d := range days {
				if d >= loDay && d < hiDay {
					return true, nil
				}
			}
			return false, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		zcCallbacks.Add(1)
		days := batch.Columns[0].Int64s
		amounts := batch.Columns[1].Int64s
		for r := 0; r < batch.Rows; r++ {
			if days[r] >= loDay && days[r] < hiDay {
				zcRows.Add(1)
				zcSum.Add(amounts[r])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PreFilterGranule scan: %v", err)
	}
	dictDecodesAfter := typedColumnAdapterDictSectionDecodeCalls.Load()
	if zcRows.Load() != 8192 || zcCallbacks.Load() != 1 || preCallbacks.Load() != 12 {
		t.Fatalf("PreFilterGranule counts mismatch: rows=%d fnCalls=%d preCalls=%d stats=%+v", zcRows.Load(), zcCallbacks.Load(), preCallbacks.Load(), zcStats)
	}
	if zcStats.PreFilterPartsPruned != 3 || zcStats.PreFilterGranulesPruned != 11 || zcStats.GranulesScanned != 1 {
		t.Fatalf("unexpected PreFilterGranule stats: %+v", zcStats)
	}
	if got := dictDecodesAfter - dictDecodesBefore; got != 1 {
		t.Fatalf("expected 1 lazy payload dict decode (only part 2), got %d", got)
	}

	// Compact amounts in the original fixture are widened into worker scratch.
	// Verify borrowing with values the cache must retain as int64s.
	const wideAmountBase = int64(1 << 33)
	const granuleRows = 8192
	wideCol, cleanupWide := openZeroCopyTestCollectionWithAmountBase(t, "prewhere_zc_wide", 1, 2*granuleRows, false, wideAmountBase)
	defer cleanupWide()

	runWideScan := func() uintptr {
		t.Helper()
		var ptr uintptr
		stats, err := wideCol.ScanProjectedColumnsParallel(context.Background(), []string{"day", "amount"}, ColumnarBatchScanOptions{
			Workers:          1,
			PreFilterColumns: []string{"day"},
			PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
				days := pre.Columns[0].Int64s
				return len(days) > 0 && days[0] == granuleRows, nil
			},
		}, func(_ int, batch *ProjectedColumnBatch) error {
			amounts := batch.Columns[1].Int64s
			if ptr != 0 || len(amounts) != granuleRows {
				return fmt.Errorf("expected one wide payload granule of %d amounts, got %d", granuleRows, len(amounts))
			}
			for row, got := range amounts {
				want := wideAmountBase + 1000 + int64((granuleRows+row)%131)*7
				if got != want {
					return fmt.Errorf("wide amount[%d]=%d want %d", row, got, want)
				}
			}
			ptr = uintptr(unsafe.Pointer(unsafe.SliceData(amounts)))
			return nil
		})
		if err != nil || ptr == 0 || stats.GranulesScanned != 1 || stats.PreFilterGranulesPruned != 1 {
			t.Fatalf("wide PreFilterGranule scan: stats=%+v ptr=%#x err=%v", stats, ptr, err)
		}
		return ptr
	}
	runWideScan()
	beforeWarm := cache.Stats()
	ptr1, ptr2 := runWideScan(), runWideScan()
	afterWarm := cache.Stats()
	if ptr1 != ptr2 {
		t.Fatalf("expected identical cached int64 backing pointer across warm PreFilterGranule runs: ptr1=%#x ptr2=%#x", ptr1, ptr2)
	}
	if afterWarm.GranuleHits <= beforeWarm.GranuleHits || afterWarm.GranuleMisses != beforeWarm.GranuleMisses {
		t.Fatalf("expected warm PreFilterGranule scans to hit the cache: before=%+v after=%+v", beforeWarm, afterWarm)
	}

	// Parity against standard PreFilter + disabled block cache fallback + IncludeDocIDs fallback.
	var refSum atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PreFilterColumns:              []string{"day"},
		PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
			days := pre.Columns[0].Int64s
			offs := pre.GranuleRowOffsets
			if len(keepGranules) == 0 {
				return false, fmt.Errorf("expected sub-part keepGranules populated even with nullable payload dict column")
			}
			any := false
			for g := range keepGranules {
				keepGranules[g] = false
				for r := offs[g]; r < offs[g+1]; r++ {
					if days[r] >= loDay && days[r] < hiDay {
						keepGranules[g] = true
						any = true
						break
					}
				}
			}
			return any, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		days := batch.Columns[0].Int64s
		amounts := batch.Columns[1].Int64s
		for r := 0; r < batch.Rows; r++ {
			if days[r] >= loDay && days[r] < hiDay {
				refSum.Add(amounts[r])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reference PreFilter scan: %v", err)
	}
	if zcSum.Load() != refSum.Load() {
		t.Fatalf("PreFilterGranule sum=%d want %d", zcSum.Load(), refSum.Load())
	}

	// Disabled block cache fallback parity.
	restoreOff := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
	var offSum atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PreFilterColumns:              []string{"day"},
		PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
			for _, d := range pre.Columns[0].Int64s {
				if d >= loDay && d < hiDay {
					return true, nil
				}
			}
			return false, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		days := batch.Columns[0].Int64s
		amounts := batch.Columns[1].Int64s
		for r := 0; r < batch.Rows; r++ {
			if days[r] >= loDay && days[r] < hiDay {
				offSum.Add(amounts[r])
			}
		}
		return nil
	})
	restoreOff()
	if err != nil || offSum.Load() != refSum.Load() {
		t.Fatalf("disabled-cache PreFilterGranule fallback: err=%v sum=%d want %d", err, offSum.Load(), refSum.Load())
	}

	// Mutual exclusion check: specifying both PreFilter and PreFilterGranule fails closed.
	_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		PreFilterColumns: []string{"day"},
		PreFilter:        func(_ int, _ *ProjectedColumnBatch, _ []bool) (bool, error) { return true, nil },
		PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err == nil {
		t.Fatalf("expected error when both PreFilter and PreFilterGranule are set")
	}

	// Error propagation check in PreFilterGranule.
	sentinel := errors.New("prefilter granule boom")
	_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		Workers:          1,
		PreFilterColumns: []string{"day"},
		PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) { return false, sentinel },
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}

	// Mutated collection parity (delete half of surviving granule).
	deleteIDs := make([][]byte, 0, granuleRows/2)
	for i := granuleRows; i < granuleRows+granuleRows/2; i++ {
		deleteIDs = append(deleteIDs, []byte(fmt.Sprintf("p02-r%06d", i)))
	}
	if deleted, err := col.DeleteBatch(deleteIDs); err != nil || deleted != len(deleteIDs) {
		t.Fatalf("DeleteBatch deleted %d IDs, want %d: %v", deleted, len(deleteIDs), err)
	}
	var mutZCRows, mutRefRows []int64
	var mu sync.Mutex
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"day", "amount"}, ColumnarBatchScanOptions{
		Workers:          2,
		PreFilterColumns: []string{"day"},
		PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
			days := pre.Columns[0].Int64s
			for r, d := range days {
				if (pre.Visible == nil || pre.Visible[r]) && d >= loDay && d < hiDay {
					return true, nil
				}
			}
			return false, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		days := batch.Columns[0].Int64s
		var local []int64
		for r, d := range days {
			if (batch.Visible == nil || batch.Visible[r]) && d >= loDay && d < hiDay {
				local = append(local, d)
			}
		}
		mu.Lock()
		mutZCRows = append(mutZCRows, local...)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("mutated PreFilterGranule scan: %v", err)
	}
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"day", "amount"}, ColumnarBatchScanOptions{
		Workers: 2,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		days := batch.Columns[0].Int64s
		var local []int64
		for r, d := range days {
			if (batch.Visible == nil || batch.Visible[r]) && d >= loDay && d < hiDay {
				local = append(local, d)
			}
		}
		mu.Lock()
		mutRefRows = append(mutRefRows, local...)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("mutated ref scan: %v", err)
	}
	sort.Slice(mutZCRows, func(i, j int) bool { return mutZCRows[i] < mutZCRows[j] })
	sort.Slice(mutRefRows, func(i, j int) bool { return mutRefRows[i] < mutRefRows[j] })
	if len(mutZCRows) != 4096 || len(mutZCRows) != len(mutRefRows) {
		t.Fatalf("mutated parity len mismatch: zc=%d ref=%d want 4096", len(mutZCRows), len(mutRefRows))
	}
	for i := range mutRefRows {
		want := loDay + granuleRows/2 + int64(i)
		if mutZCRows[i] != want || mutRefRows[i] != want {
			t.Fatalf("mutated parity mismatch at %d: zc=%d ref=%d want=%d", i, mutZCRows[i], mutRefRows[i], want)
		}
	}
}

func BenchmarkPartMetaCache_Wide105Col_AB(b *testing.B) {
	// 105-column, 8-granule (65,536-row) part matching ClickBench width.
	opts, img := buildWidePartImageForMetaCacheTest(b, 105, 65536, 1)
	raw := img.Bytes
	ref := ColumnAssetRef{Namespace: "bench", FileID: 1, Offset: 0, Length: int64(len(raw)), Checksum: 0xbeef}
	schemaCtx, err := newTypedColumnAdapterProjectedSchemaContext(opts)
	if err != nil {
		b.Fatalf("newTypedColumnAdapterProjectedSchemaContext: %v", err)
	}

	b.Run("OldPath_HeaderCachedOnly", func(b *testing.B) {
		globalColumnPartHeaderCache.clear()
		defer globalColumnPartHeaderCache.clear()
		if _, _, err := lookupOrParseColumnPartImageCached("/tmp/bench-meta", ref, raw); err != nil {
			b.Fatalf("warm image header: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			image, _, err := lookupOrParseColumnPartImageCached("/tmp/bench-meta", ref, raw)
			if err != nil {
				b.Fatalf("lookupOrParseColumnPartImageCached: %v", err)
			}
			cp, err := typedcolumn.ColumnPartFromImageWithOptions(image, typedcolumn.ColumnPartImageReadOptions{
				IncludeRowLocators:       false,
				ValidateRowLocators:      false,
				IncludeAggregateMetadata: false,
			})
			if err != nil {
				b.Fatalf("ColumnPartFromImageWithOptions: %v", err)
			}
			columns, err := typedColumnAdapterColumnsForFieldsWithOptions(opts.Fields, opts)
			if err != nil {
				b.Fatalf("ColumnsForFields: %v", err)
			}
			if err := validateTypedColumnAdapterImageSchema(cp, columns, opts.SchemaVersion); err != nil {
				b.Fatalf("validateImageSchema: %v", err)
			}
			applyTypedColumnAdapterStoredDefinitions(columns, cp)
			if cp.Descriptor.RowCount != 65536 {
				b.Fatalf("rows=%d", cp.Descriptor.RowCount)
			}
		}
	})

	b.Run("Cached_PartMetaAndSchema", func(b *testing.B) {
		globalColumnPartHeaderCache.clear()
		defer globalColumnPartHeaderCache.clear()
		var reuse typedColumnAdapterPart
		if _, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(opts, schemaCtx, "/tmp/bench-meta", ref, raw, false, true, &reuse); err != nil {
			b.Fatalf("warm partMeta: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(opts, schemaCtx, "/tmp/bench-meta", ref, raw, false, true, &reuse)
			if err != nil || parsed.rowCount != 65536 {
				b.Fatalf("cached parse: err=%v rows=%d", err, parsed.rowCount)
			}
		}
	})
}

func BenchmarkScanProjectedColumnsParallel_PreFilterGranule_AB(b *testing.B) {
	col, cleanup := openZeroCopyTestCollection(b, "bench_prewhere_zc", 8, 65536, false)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(256 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	cols := []string{"day", "amount", "opt_num", "score", "url"}
	// Warm block cache for all columns.
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       4,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	// Selective filter matching ~1 granule out of 64 (1.5% selectivity).
	const loDay, hiDay = int64(308192), int64(316384)

	b.Run("PreFilter_PartBatch", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sum atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
				Workers:                       4,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PreFilterColumns:              []string{"day"},
				PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
					days := pre.Columns[0].Int64s
					offs := pre.GranuleRowOffsets
					any := false
					for g := range keepGranules {
						keepGranules[g] = false
						for r := offs[g]; r < offs[g+1]; r++ {
							if days[r] >= loDay && days[r] < hiDay {
								keepGranules[g] = true
								any = true
								break
							}
						}
					}
					return any, nil
				},
			}, func(_ int, batch *ProjectedColumnBatch) error {
				days := batch.Columns[0].Int64s
				amounts := batch.Columns[1].Int64s
				var local int64
				for r := 0; r < batch.Rows; r++ {
					if days[r] >= loDay && days[r] < hiDay {
						local += amounts[r]
					}
				}
				sum.Add(local)
				return nil
			})
			if err != nil {
				b.Fatalf("PreFilter_PartBatch: %v", err)
			}
		}
	})

	b.Run("PreFilterGranule_ZeroCopy", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sum atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
				Workers:                       4,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PreFilterColumns:              []string{"day"},
				PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
					for _, d := range pre.Columns[0].Int64s {
						if d >= loDay && d < hiDay {
							return true, nil
						}
					}
					return false, nil
				},
			}, func(_ int, batch *ProjectedColumnBatch) error {
				days := batch.Columns[0].Int64s
				amounts := batch.Columns[1].Int64s
				var local int64
				for r := 0; r < batch.Rows; r++ {
					if days[r] >= loDay && days[r] < hiDay {
						local += amounts[r]
					}
				}
				sum.Add(local)
				return nil
			})
			if err != nil {
				b.Fatalf("PreFilterGranule_ZeroCopy: %v", err)
			}
		}
	})
}

func BenchmarkScanProjectedColumnsParallel_SelectiveWide105Col(b *testing.B) {
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := NewCollectionManager(d)

	var colDefs []string
	colDefs = append(colDefs,
		`{"name":"CounterID","path":"CounterID","value_type":"int64","nullable":true,"owner":"typed_column_part"}`,
		`{"name":"EventDate","path":"EventDate","value_type":"string","dictionary":true,"owner":"typed_column_part"}`,
		`{"name":"URL","path":"URL","value_type":"string","dictionary":true,"owner":"typed_column_part"}`,
	)
	for c := 3; c < 105; c++ {
		if c%4 == 0 {
			colDefs = append(colDefs, fmt.Sprintf(`{"name":"str_%03d","path":"str_%03d","value_type":"string","dictionary":true,"owner":"typed_column_part"}`, c, c))
		} else {
			colDefs = append(colDefs, fmt.Sprintf(`{"name":"col_%03d","path":"col_%03d","value_type":"int64","owner":"typed_column_part"}`, c, c))
		}
	}
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [%s]
		}
	}`, strings.Join(colDefs, ","))), &colOpts); err != nil {
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wide105_q36", Options: colOpts}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide105_q36")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 16
	const rowsPerPart = 16384
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%05d", p, i))
			cid := int64(100 + p*10 + (i / 8192))
			if p == 7 && i >= 8192 {
				cid = 62
			}
			var sb strings.Builder
			fmt.Fprintf(&sb, `{"CounterID":%d,"EventDate":"2013-07-%02d","URL":"https://ex.org/%d"`, cid, 1+(i%31), i%64)
			for c := 3; c < 105; c++ {
				if c%4 == 0 {
					fmt.Fprintf(&sb, `,"str_%03d":"v%d"`, c, i%8)
				} else {
					fmt.Fprintf(&sb, `,"col_%03d":%d`, c, i+c)
				}
			}
			sb.WriteByte('}')
			docs[i] = []byte(sb.String())
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	cache := newColumnBlockCache(256 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	zonePreds := []ColumnZonePredicate{
		{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
		{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
		{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
	}

	// Warm caches before measuring steady-state selective query.
	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"CounterID", "EventDate", "URL"}, ColumnarBatchScanOptions{
		Workers:                       4,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZonePredicates:                zonePreds,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.Run("Warm_CachedPartMeta_16Partsx105Cols", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			st, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"CounterID", "EventDate", "URL"}, ColumnarBatchScanOptions{
				Workers:                       4,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				ZonePredicates:                zonePreds,
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
			if err != nil || st.PartsPruned != 15 || st.GranulesScanned != 1 {
				b.Fatalf("unexpected selective scan result: err=%v stats=%+v", err, st)
			}
		}
	})
}
