package collections

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/typedcolumn"
)

func deferShapeBuildLowCardImage(
	t *testing.T,
	encoding typedcolumn.Encoding,
	rows int,
) (typedcolumn.ColumnPartImage, []int64) {
	t.Helper()
	ids := make([]int64, rows)
	adv := make([]int64, rows)
	codes := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		adv[i] = int64((i % 7) + 1)
		codes[i] = int64(i % 2)
	}
	builder, err := typedcolumn.NewColumnPartBuilder(typedcolumn.Options{
		SchemaVersion: 1,
		SchemaMode:    typedcolumn.ColumnSchemaFixed,
		Columns: []typedcolumn.ColumnDefinition{
			{Name: typedColumnAdapterPrimaryIDColumn, Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone},
			{Name: "adv_engine_id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone},
			{Name: "tag", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: encoding, Compression: typedcolumn.CompressionNone, Cardinality: 2},
		},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{typedColumnAdapterPrimaryIDColumn}},
		SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: typedColumnAdapterPrimaryIDColumn}}},
		PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: rows / 2, DefaultCodecBlockRows: rows / 2},
	})
	if err != nil {
		t.Fatalf("NewColumnPartBuilder(%s): %v", encoding, err)
	}
	part, err := builder.Build(1, typedcolumn.Batch{
		Rows: rows,
		Columns: map[string][]int64{
			typedColumnAdapterPrimaryIDColumn: ids,
			"adv_engine_id":                   adv,
			"tag":                             codes,
		},
	})
	if err != nil {
		t.Fatalf("builder.Build(%s): %v", encoding, err)
	}
	tagColDef := typedcolumn.ColumnDefinition{Name: "tag", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: encoding, Compression: typedcolumn.CompressionNone, Cardinality: 2}
	advColDef := typedcolumn.ColumnDefinition{Name: "adv_engine_id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone}
	adapterCols := []typedColumnAdapterColumn{
		{
			Field:      TypedStorageField{Name: "adv_engine_id", Path: "adv_engine_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			Definition: advColDef,
		},
		{
			Field:      TypedStorageField{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			Definition: tagColDef,
			Dictionary: map[string]int64{"alpha": 0, "beta": 1},
		},
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries: typedColumnAdapterDictionaries(adapterCols),
		LayoutLogicalTypes: map[string]string{
			typedColumnAdapterPrimaryIDColumn: "int64",
			"adv_engine_id":                   "int64",
			"tag":                             "string",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(%s): %v", encoding, err)
	}
	return img, adv
}

func deferShapeInflateTagHeaderCardinality(t *testing.T, img typedcolumn.ColumnPartImage, encoding typedcolumn.Encoding, inflated uint32) typedcolumn.ColumnPartImage {
	t.Helper()
	raw := append([]byte(nil), img.Bytes...)
	sec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "tag")
	if !ok {
		t.Fatalf("image missing ColumnData section for tag")
	}
	switch encoding {
	case typedcolumn.EncodingLowCardinalityUint32:
		if inflated >= 128 {
			t.Fatalf("expected 1-byte uvarint inflated cardinality < 128, got %d", inflated)
		}
		// Header layout: [width:1][uvarint(cardinality):1][codes...]
		if sec.Length < 2 {
			t.Fatalf("tag section too short: %d", sec.Length)
		}
		raw[sec.Offset+1] = byte(inflated)
	case typedcolumn.EncodingUint32PFOR:
		// Header layout: [version:1][cardinality:4 LE]...
		if sec.Length < 5 {
			t.Fatalf("tag PFOR section too short: %d", sec.Length)
		}
		binary.LittleEndian.PutUint32(raw[sec.Offset+1:sec.Offset+5], inflated)
	default:
		t.Fatalf("unsupported encoding %s", encoding)
	}
	parsed, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(tampered): %v", err)
	}
	return parsed
}

func deferShapeOpenUncompressedCollection(t *testing.T, numParts, rowsPerPart int) (*Collection, *backenddb.DB, func()) {
	t.Helper()
	dir := t.TempDir()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	cleanup := func() {
		if d != nil {
			_ = globalColumnAssetMmapPool.InvalidateRoot(d.ColumnAssetRootDir())
			if bc := activeColumnBlockCache(); bc != nil {
				bc.InvalidateRoot(d.ColumnAssetRootDir())
			}
		}
		_ = cleanupErr()
	}
	mgr := NewCollectionManager(d)
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat: DocumentFormatJSON,
		Columns: []ColumnStoreColumn{
			{Name: "counter_id", Path: "counter_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "metric", Path: "metric", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		},
		RetainedPayload:     ColumnRetainedPayloadNonColumn,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		cleanup()
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	colOpts.ColumnStore.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
	colOpts.ColumnStore.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionNone
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "defer_shape_col", Options: colOpts}); err != nil {
		cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("defer_shape_col")
	if err != nil {
		cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}

	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			ids[r] = []byte(fmt.Sprintf("p%02d-r%04d", p, r))
			counter := int64((p+1)*100 + (r % 50))
			metric := int64(p*1000 + r)
			tag := fmt.Sprintf("part_%02d_a", p)
			if r%2 == 1 {
				tag = fmt.Sprintf("part_%02d_b", p)
			}
			docs[r] = []byte(fmt.Sprintf(`{"counter_id":%d,"metric":%d,"tag":%q}`, counter, metric, tag))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, d, cleanup
}

func TestDeferPayloadShapeValidation_DirectAndMetaCacheFailClosed(t *testing.T) {
	const rows = 256
	const inflatedCard = uint32(99)

	encodings := []typedcolumn.Encoding{
		typedcolumn.EncodingLowCardinalityUint32,
		typedcolumn.EncodingUint32PFOR,
	}

	for _, enc := range encodings {
		t.Run(enc.String(), func(t *testing.T) {
			validImg, wantAdv := deferShapeBuildLowCardImage(t, enc, rows)
			tamperedImg := deferShapeInflateTagHeaderCardinality(t, validImg, enc, inflatedCard)

			// 1. Default strict ColumnPartFromImage (DeferPayloadShapeValidation: false) MUST fail closed.
			if _, err := typedcolumn.ColumnPartFromImage(tamperedImg); err == nil || !strings.Contains(err.Error(), "exceeds column cardinality") {
				t.Fatalf("ColumnPartFromImage(tampered) err=%v want 'exceeds column cardinality'", err)
			}

			// 2. ColumnPartFromImageWithOptions with DeferPayloadShapeValidation: true MUST succeed
			// without touching unprojected granule payload headers.
			deferredPart, err := typedcolumn.ColumnPartFromImageWithOptions(tamperedImg, typedcolumn.ColumnPartImageReadOptions{
				DeferPayloadShapeValidation: true,
			})
			if err != nil {
				t.Fatalf("ColumnPartFromImageWithOptions(DeferPayloadShapeValidation=true): %v", err)
			}

			// 3. GranuleReader.DecodeLowCardinalityCodesInto MUST fail closed on the tampered granule.
			var gr typedcolumn.GranuleReader
			tagCol := deferredPart.Columns["tag"]
			if _, err := gr.DecodeLowCardinalityCodesInto(nil, tagCol.Definition, tagCol.Blocks[0].Granule); err == nil || !strings.Contains(err.Error(), "exceeds column cardinality") {
				t.Fatalf("DecodeLowCardinalityCodesInto err=%v want 'exceeds column cardinality'", err)
			}

			// 4. lookupOrParseColumnPartMetaInCache MUST succeed on the tampered image.
			hdrCache := newColumnPartHeaderCache(16)
			ref := ColumnAssetRef{
				Kind:       ColumnAssetKindTCS1TypedColumnPart,
				Namespace:  "defer_shape_ns",
				Generation: 1,
				PartID:     1,
				FileID:     1,
				Offset:     0,
				Length:     int64(len(tamperedImg.Bytes)),
				Checksum:   0xdeadbeef,
			}
			_, meta, hit, err := lookupOrParseColumnPartMetaInCache(hdrCache, "/tmp/defer-shape-test", ref, tamperedImg.Bytes)
			if err != nil || hit || meta == nil || meta.part == nil {
				t.Fatalf("lookupOrParseColumnPartMetaInCache: meta=%v hit=%v err=%v", meta, hit, err)
			}

			// 5. Adapter projected scan using cached meta:
			//    - projecting ONLY adv_engine_id succeeds with exact values
			//    - projecting tag via both cached granule/part-col decode and uncached fallback FAILS CLOSED!
			fields := []TypedStorageField{
				{Name: "adv_engine_id", Path: "adv_engine_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			}
			adapterOpts := typedColumnAdapterOptions{
				Fields:        fields,
				SchemaVersion: 1,
				DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
					"tag": {ValuesByCode: true},
				},
			}
			rootDir := t.TempDir()
			defer globalColumnPartHeaderCache.invalidateRoot(rootDir)

			parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
				adapterOpts, nil, rootDir, ref, tamperedImg.Bytes, false, true, nil,
			)
			if err != nil {
				t.Fatalf("typedColumnAdapterParseProjectedPartMetadataCachedWithSchema: %v", err)
			}

			blockCache := newColumnBlockCache(16 << 20)
			partKey, okPartKey := columnBlockPartKeyForCleanRoot(rootDir, ref)
			if !okPartKey {
				t.Fatalf("columnBlockPartKeyForCleanRoot returned false")
			}
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, blockCache, partKey, true); err != nil {
				t.Fatalf("decode dicts: %v", err)
			}

			// 5a. Projecting unrelated int64 column adv_engine_id succeeds!
			var advScratch typedColumnProjectedBatchScratch
			advBatch := ProjectedColumnBatch{Rows: rows, Columns: make([]ProjectedColumnSlice, 1)}
			var advScanNames []string
			if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
				parsed.part,
				[]string{"adv_engine_id"},
				[]TypedStorageField{fields[0]},
				nil,
				make(map[string][]int64),
				&advScanNames,
				nil,
				&advBatch,
				blockCache,
				partKey,
				true,
				&advScratch,
			); err != nil {
				t.Fatalf("projected scan of unrelated adv_engine_id failed: %v", err)
			}
			if len(advBatch.Columns[0].Int64s) != rows {
				t.Fatalf("adv_engine_id rows=%d want %d", len(advBatch.Columns[0].Int64s), rows)
			}
			for i, want := range wantAdv {
				if advBatch.Columns[0].Int64s[i] != want {
					t.Fatalf("adv_engine_id[%d]=%d want %d", i, advBatch.Columns[0].Int64s[i], want)
				}
			}

			// 5b. Projecting corrupted tag via ZeroCopyGranules (single-block slice -> typedColumnAdapterDecodeGranuleMiss) MUST fail closed!
			var zcScratch typedColumnProjectedBatchScratch
			zcBatch := ProjectedColumnBatch{Rows: rows, Columns: make([]ProjectedColumnSlice, 1)}
			baseBatch := ProjectedColumnBatch{Rows: rows, Columns: make([]ProjectedColumnSlice, 1)}
			var cancelFlag atomic.Bool
			_, zcErr := typedColumnAdapterScanZeroCopyGranulesWithCacheRange(
				parsed.part,
				[]string{"tag"},
				[]TypedStorageField{fields[1]},
				nil, nil, nil, []bool{true, false},
				rows, nil, baseBatch, &zcBatch,
				blockCache, partKey, true, &zcScratch, &cancelFlag, 0, 0, 2,
				func(_ int, _ *ProjectedColumnBatch) error { return nil },
			)
			if zcErr == nil || !strings.Contains(zcErr.Error(), "exceeds column cardinality") {
				t.Fatalf("ZeroCopyGranules decode of tampered tag err=%v want 'exceeds column cardinality'", zcErr)
			}

			// 5c. Projecting corrupted tag via DecodeProjectedBatchWithCacheAndSkip (multi-block -> typedColumnAdapterDecodePartColumnMiss) MUST fail closed!
			var tagScratch typedColumnProjectedBatchScratch
			tagBatch := ProjectedColumnBatch{Rows: rows, Columns: make([]ProjectedColumnSlice, 1)}
			var tagScanNames []string
			_, _, cacheErr := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
				parsed.part,
				[]string{"tag"},
				[]TypedStorageField{fields[1]},
				nil,
				make(map[string][]int64),
				&tagScanNames,
				nil,
				&tagBatch,
				blockCache,
				partKey,
				true,
				&tagScratch,
			)
			if cacheErr == nil || !strings.Contains(cacheErr.Error(), "exceeds column cardinality") {
				t.Fatalf("DecodeProjectedBatchWithCacheAndSkip(cacheable=true) err=%v want 'exceeds column cardinality'", cacheErr)
			}

			// 5d. Projecting corrupted tag via uncached fallback (cacheable=false -> ensureAttachedColumnPart) MUST fail closed!
			_, _, uncachedErr := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
				parsed.part,
				[]string{"tag"},
				[]TypedStorageField{fields[1]},
				nil,
				make(map[string][]int64),
				&tagScanNames,
				nil,
				&tagBatch,
				nil,
				partKey,
				false,
				&tagScratch,
			)
			if uncachedErr == nil || !strings.Contains(uncachedErr.Error(), "exceeds column cardinality") {
				t.Fatalf("DecodeProjectedBatchWithCacheAndSkip(cacheable=false) err=%v want 'exceeds column cardinality'", uncachedErr)
			}
		})
	}
}

func TestDeferPayloadShapeValidation_ColdProjectedScanIgnoresUnprojectedCorruptStringHeader(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	const rowsPerPart = 128

	col, d, cleanup := deferShapeOpenUncompressedCollection(t, 1, rowsPerPart)
	defer cleanup()

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	if len(view.TypedColumnPartRefs) != 1 {
		closeView()
		t.Fatalf("typed parts=%d want 1", len(view.TypedColumnPartRefs))
	}
	ref := view.TypedColumnPartRefs[0].Ref
	closeView()

	raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read part: %v", err)
	}
	img, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	tagSec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "tag")
	if !ok {
		t.Fatalf("missing ColumnData section for tag")
	}
	if tagSec.Compression != typedcolumn.CompressionNone {
		t.Fatalf("expected uncompressed tag section for test fixture, got %s", tagSec.Compression)
	}

	// Mutate tag's uncompressed granule header cardinality byte in-place on disk
	// (from 2 to 99 > def.Cardinality(2)) while keeping the rest of the file valid.
	assetPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), ref)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	f, err := os.OpenFile(assetPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	var cardByte [1]byte
	switch tagSec.Encoding {
	case typedcolumn.EncodingLowCardinalityUint32:
		cardByte[0] = 99
		if _, err := f.WriteAt(cardByte[:], ref.Offset+int64(tagSec.Offset)+1); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt tag header cardinality: %v", err)
		}
	case typedcolumn.EncodingUint32PFOR:
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], 99)
		if _, err := f.WriteAt(buf[:], ref.Offset+int64(tagSec.Offset)+1); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt tag PFOR header cardinality: %v", err)
		}
	default:
		_ = f.Close()
		t.Fatalf("unexpected tag encoding %s", tagSec.Encoding)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	future := time.Now().Add(2 * time.Hour).Round(0)
	if err := os.Chtimes(assetPath, future, future); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

	// 1. Cold CachedVerify projected scan of ONLY counter_id MUST succeed without
	// touching or failing on unprojected tag's corrupted granule header!
	fullBefore := columnAssetFullChecksumBytes.Load()
	var sumMetric atomic.Int64
	var gotRows atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"counter_id", "metric"}, ColumnarBatchScanOptions{
		Workers:          1,
		ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
		ZeroCopyGranules: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		gotRows.Add(int64(batch.Rows))
		for _, v := range batch.Columns[1].Int64s {
			sumMetric.Add(v)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("cold projected scan of unrelated int64 columns failed on unprojected corrupt string header: %v", err)
	}
	if gotRows.Load() != rowsPerPart {
		t.Fatalf("rows=%d want %d", gotRows.Load(), rowsPerPart)
	}
	wantSum := int64(rowsPerPart * (rowsPerPart - 1) / 2)
	if sumMetric.Load() != wantSum {
		t.Fatalf("sumMetric=%d want %d", sumMetric.Load(), wantSum)
	}
	if fullDelta := columnAssetFullChecksumBytes.Load() - fullBefore; fullDelta != 0 {
		t.Fatalf("expected 0 full-part CRC bytes, got %d", fullDelta)
	}

	// 2. Querying the corrupted tag column under CachedVerify MUST fail closed.
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"tag"}, ColumnarBatchScanOptions{
		Workers:          1,
		ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
		ZeroCopyGranules: true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err == nil {
		t.Fatalf("CachedVerify scan of corrupted tag column unexpectedly succeeded")
	}

	// 3. Querying the corrupted tag column under SkipChecksums (bypassing CRC so the
	// low-cardinality decoder itself is exercised) MUST ALSO fail closed!
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"tag"}, ColumnarBatchScanOptions{
		Workers:          1,
		ReadIntegrity:    ColumnAssetReadIntegritySkipChecksums,
		ZeroCopyGranules: true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "exceeds column cardinality") {
		t.Fatalf("SkipChecksums scan of corrupted tag err=%v want 'exceeds column cardinality'", err)
	}
}

func TestDeferPayloadShapeValidation_PackedUintPaddingHandoff(t *testing.T) {
	cases := []struct {
		name               string
		colType            typedcolumn.ColumnType
		encoding           typedcolumn.Encoding
		fixedWidthElements int
		bitsPerElement     int
	}{
		{
			name:               "packed_bit_10_elems",
			colType:            typedcolumn.ColumnTypePackedBitVector,
			encoding:           typedcolumn.EncodingRawPackedBitVector,
			fixedWidthElements: 10, // 10 bits -> 2 bytes/row, 6 unused high padding bits in byte 1
			bitsPerElement:     1,
		},
		{
			name:               "packed_uint2_5_elems",
			colType:            typedcolumn.ColumnTypePackedUint2Vector,
			encoding:           typedcolumn.EncodingRawPackedUint2Vector,
			fixedWidthElements: 5, // 10 bits -> 2 bytes/row, 6 unused high padding bits in byte 1
			bitsPerElement:     2,
		},
		{
			name:               "packed_uint4_3_elems",
			colType:            typedcolumn.ColumnTypePackedUint4Vector,
			encoding:           typedcolumn.EncodingRawPackedUint4Vector,
			fixedWidthElements: 3, // 12 bits -> 2 bytes/row, 4 unused high padding bits in byte 1
			bitsPerElement:     4,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const rows = 4
			unpacked := make([]uint8, rows*tc.fixedWidthElements)
			maxVal := uint8((1 << tc.bitsPerElement) - 1)
			for i := range unpacked {
				unpacked[i] = uint8(i) & maxVal
			}
			encoded, err := typedcolumn.EncodePackedUintRows(nil, rows, tc.fixedWidthElements, tc.bitsPerElement, unpacked)
			if err != nil {
				t.Fatalf("EncodePackedUintRows: %v", err)
			}
			packedRows, err := typedcolumn.NewPackedUintRows(rows, tc.fixedWidthElements, tc.bitsPerElement, encoded)
			if err != nil {
				t.Fatalf("NewPackedUintRows: %v", err)
			}

			part, err := typedcolumn.BuildColumnPart(1930, typedcolumn.Options{
				SchemaMode: typedcolumn.ColumnSchemaFixed,
				Columns: []typedcolumn.ColumnDefinition{
					{Name: "id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone, CompressionSet: true},
					{
						Name:               "packed",
						Type:               tc.colType,
						FixedWidthElements: tc.fixedWidthElements,
						BitsPerElement:     tc.bitsPerElement,
						Encoding:           tc.encoding,
						Compression:        typedcolumn.CompressionNone,
						CompressionSet:     true,
					},
				},
				LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: "id"}}},
				PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: rows},
				Compression:       typedcolumn.ColumnCompressionPolicy{Default: typedcolumn.CompressionNone},
			}, typedcolumn.Batch{
				Rows:              rows,
				Columns:           map[string][]int64{"id": {1, 2, 3, 4}},
				PackedUintColumns: map[string]typedcolumn.PackedUintRows{"packed": packedRows},
			})
			if err != nil {
				t.Fatalf("BuildColumnPart: %v", err)
			}
			img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
				LayoutLogicalTypes: map[string]string{
					"id":     "int64",
					"packed": string(tc.colType),
				},
			})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}

			sec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "packed")
			if !ok {
				t.Fatalf("image missing ColumnData section for packed")
			}
			rowBytes, err := typedcolumn.PackedUintRowBytes(tc.fixedWidthElements, tc.bitsPerElement)
			if err != nil {
				t.Fatalf("PackedUintRowBytes: %v", err)
			}
			if sec.Length != rows*rowBytes {
				t.Fatalf("packed section len=%d want %d", sec.Length, rows*rowBytes)
			}

			// Flip an unused high padding bit in row 0's final byte without changing payload length.
			tamperedRaw := append([]byte(nil), img.Bytes...)
			tamperedRaw[sec.Offset+rowBytes-1] |= 0x80
			tamperedImg, err := typedcolumn.ParseColumnPartImage(tamperedRaw)
			if err != nil {
				t.Fatalf("ParseColumnPartImage(tampered): %v", err)
			}

			// 1. Strict attach (DeferPayloadShapeValidation: false) MUST fail closed on non-zero padding bits.
			if _, err := typedcolumn.ColumnPartFromImage(tamperedImg); err == nil || !strings.Contains(err.Error(), "padding") {
				t.Fatalf("ColumnPartFromImage(strict) err=%v want padding error", err)
			}

			// 2. Deferred attach (DeferPayloadShapeValidation: true) MUST accept the length-valid payload without scanning padding bits.
			deferredPart, err := typedcolumn.ColumnPartFromImageWithOptions(tamperedImg, typedcolumn.ColumnPartImageReadOptions{
				DeferPayloadShapeValidation: true,
			})
			if err != nil {
				t.Fatalf("ColumnPartFromImageWithOptions(DeferPayloadShapeValidation=true): %v", err)
			}

			// 3. Decoding the deferred granule via GranuleReader.DecodePackedUintInto MUST fail closed on non-zero padding bits!
			packedCol := deferredPart.Columns["packed"]
			if len(packedCol.Blocks) != 1 {
				t.Fatalf("packed blocks=%d want 1", len(packedCol.Blocks))
			}
			var gr typedcolumn.GranuleReader
			if _, err := gr.DecodePackedUintInto(nil, packedCol.Blocks[0].Granule, tc.fixedWidthElements, tc.bitsPerElement); err == nil || !strings.Contains(err.Error(), "padding") {
				t.Fatalf("DecodePackedUintInto(deferred) err=%v want padding error", err)
			}
			if _, err := deferredPart.PackedUintColumn("packed", nil); err == nil || !strings.Contains(err.Error(), "padding") {
				t.Fatalf("PackedUintColumn(deferred) err=%v want padding error", err)
			}
		})
	}
}

func TestScanPrimitiveScalarColumnValues_DetachedMultiBlockFallback(t *testing.T) {
	col, d, cleanup := buildColdRangeIOWideCollection(t, 1, 16384, 2)
	defer cleanup()
	ctx := context.Background()

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	defer closeView()
	if len(view.TypedColumnPartRefs) != 1 {
		t.Fatalf("typed parts=%d want 1", len(view.TypedColumnPartRefs))
	}
	ref := view.TypedColumnPartRefs[0].Ref
	raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read part: %v", err)
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:        columnStoreTypedColumnPartFields(view.FullConfig),
		SchemaVersion: uint32(view.FullConfig.SchemaHash),
	}
	// Build a ground-truth attached baseline for adv_engine_id.
	basePart, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(adapterOpts, nil, d.ColumnAssetRootDir(), ref, raw, false, false, nil)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	colDef, ok := basePart.part.columnByName("adv_engine_id")
	if !ok {
		t.Fatalf("missing adv_engine_id column")
	}
	wantVals, err := basePart.part.scanPrimitiveScalarColumnValues(colDef)
	if err != nil {
		t.Fatalf("baseline scanPrimitiveScalarColumnValues: %v", err)
	}

	for _, tc := range []struct {
		name           string
		clearMeta      bool
		dropOffsetOnly bool
	}{
		{name: "nil_cached_meta", clearMeta: true},
		{name: "missing_block_offsets", dropOffsetOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
			parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(adapterOpts, nil, d.ColumnAssetRootDir(), ref, raw, false, true, nil)
			if err != nil {
				t.Fatalf("parse detached: %v", err)
			}
			if !parsed.part.detachedPayloads {
				t.Fatalf("expected detachedPayloads=true")
			}
			pc := parsed.part.Part.Columns[colDef.Definition.Name]
			if len(pc.Blocks) < 2 {
				t.Fatalf("expected multi-block part for fallback regression, got %d blocks", len(pc.Blocks))
			}
			// Mutate a local copy so the shared global header cache is untouched.
			partCopy := *parsed.part
			if tc.clearMeta {
				partCopy.cachedMeta = nil
			} else if tc.dropOffsetOnly && partCopy.cachedMeta != nil {
				partCopy.cachedMeta = &cachedColumnPartMeta{
					part:             partCopy.cachedMeta.part,
					hasNonRawColumns: partCopy.cachedMeta.hasNonRawColumns,
					approxBytes:      partCopy.cachedMeta.approxBytes,
				}
			}
			gotVals, err := partCopy.scanColumnValues("adv_engine_id")
			if err != nil {
				t.Fatalf("scanColumnValues fallback: %v", err)
			}
			if len(gotVals) != len(wantVals) {
				t.Fatalf("len=%d want %d", len(gotVals), len(wantVals))
			}
			for i := range wantVals {
				if gotVals[i].Int16 != wantVals[i].Int16 || gotVals[i].Present != wantVals[i].Present {
					t.Fatalf("row %d: got=%+v want=%+v", i, gotVals[i], wantVals[i])
				}
			}
			if partCopy.detachedPayloads {
				t.Fatalf("expected fallback to attach part and clear detachedPayloads")
			}
		})
	}
}
