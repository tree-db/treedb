package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func buildWidePCODictRowFetchCollection(
	tb testing.TB,
	numParts int,
	rowsPerPart int,
	extraIntCols int,
	extraDictCols int,
	highCardDictEntries int,
) (*Collection, []ColumnarPartRowRequest, []string, func()) {
	tb.Helper()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	cleanup := func() { _ = cleanupErr() }
	mgr := NewCollectionManager(d)

	cols := []ColumnStoreColumn{
		{Name: "event_ts", Path: "event_ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "title", Path: "title", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_int", Path: "opt_int", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_flt", Path: "opt_flt", ValueType: ColumnStoreValueDouble, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_bool", Path: "opt_bool", ValueType: ColumnStoreValueBool, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "f32_val", Path: "f32_val", ValueType: ColumnStoreValueFloat32, Owner: TypedStorageOwnerColumnPart},
		{Name: "u64_id", Path: "u64_id", ValueType: ColumnStoreValueUint64, Owner: TypedStorageOwnerColumnPart},
		{Name: "i32_val", Path: "i32_val", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
		{Name: "u16_val", Path: "u16_val", ValueType: ColumnStoreValueUint16, Owner: TypedStorageOwnerColumnPart},
		{Name: "i8_val", Path: "i8_val", ValueType: ColumnStoreValueInt8, Owner: TypedStorageOwnerColumnPart},
		{Name: "u8_val", Path: "u8_val", ValueType: ColumnStoreValueUint8, Owner: TypedStorageOwnerColumnPart},
	}
	colNames := make([]string, 0, len(cols)+extraIntCols+extraDictCols)
	for _, c := range cols {
		colNames = append(colNames, c.Name)
	}
	for i := 0; i < extraIntCols; i++ {
		name := fmt.Sprintf("int_c%03d", i)
		colNames = append(colNames, name)
		cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart})
	}
	for i := 0; i < extraDictCols; i++ {
		name := fmt.Sprintf("str_c%03d", i)
		colNames = append(colNames, name)
		cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart})
	}

	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     ColumnRetainedPayloadNonColumn,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		cleanup()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	// Enable AutoCodec so integer columns (int64/uint64/int32) and float columns
	// naturally select EncodingPCO and string dictionaries select per-column
	// front-coded / dense / ZSTD / MinLZ blocks just like ClickBench production.
	colOpts.ColumnStore.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
	colOpts.ColumnStore.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionAuto
	colOpts.ColumnStore.AutoCodecProfile = "balanced"

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wide_pco_fetch", Options: colOpts}); err != nil {
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide_pco_fetch")
	if err != nil {
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}

	if highCardDictEntries <= 0 {
		highCardDictEntries = rowsPerPart
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			row := make(map[string]any, len(cols))
			// Smooth / pseudo-random integer distributions that trigger PCO.
			row["event_ts"] = int64(1700000000 + p*100000 + r*3 + (r%7)*11)
			urlIdx := r % highCardDictEntries
			row["url"] = fmt.Sprintf("https://news.example.org/2026/05/section-%02d/article-%06d?ref=google&page=%d", p, urlIdx, r%19)
			row["title"] = fmt.Sprintf("Headline %06d part %02d about database performance and columnar analytics", urlIdx, p)
			if r%5 == 0 {
				row["opt_int"] = nil
			} else if r%7 != 0 {
				row["opt_int"] = int64(r*13 - 500)
			}
			if r%6 == 0 {
				row["opt_str"] = nil
			} else if r%11 != 0 {
				row["opt_str"] = fmt.Sprintf("opt_p%02d_%04d", p, r%256)
			}
			if r%4 == 0 {
				row["opt_flt"] = nil
			} else if r%9 != 0 {
				row["opt_flt"] = float64(r) * 0.125
			}
			if r%8 == 0 {
				row["opt_bool"] = nil
			} else if r%13 != 0 {
				row["opt_bool"] = r%2 == 0
			}
			row["flag"] = r%3 == 0
			row["score"] = float64(p*1000+r)*0.375 + 1.5
			row["f32_val"] = float32(r%997) * 0.25
			row["u64_id"] = uint64(p*1000000 + r*97 + 123456789)
			row["i32_val"] = int32(r*17 - 10000)
			row["u16_val"] = uint16((r * 29) % 60000)
			row["i8_val"] = int8((r % 200) - 100)
			row["u8_val"] = uint8(r % 251)

			for i := 0; i < extraIntCols; i++ {
				name := fmt.Sprintf("int_c%03d", i)
				// Realistic ClickBench-like heavy-tailed / multi-modal 64-bit
				// integer distribution (breaks FORBitpack to 50+ bits while
				// EncodingPCO compresses into tight bins, activating PCO).
				h := uint64(r)*2654435761 + uint64(i)*2246822519 + uint64(p)*3266489917
				h ^= h >> 13
				var v int64
				switch h % 100 {
				case 0:
					v = int64(1<<50) + int64(h&0xffff)
				case 1, 2, 3, 4, 5, 6, 7, 8, 9:
					v = int64(1000000) + int64(h&0xfff)
				default:
					v = int64(1000) + int64(h&0x7ff)
				}
				row[name] = v
			}
			for i := 0; i < extraDictCols; i++ {
				name := fmt.Sprintf("str_c%03d", i)
				card := 128
				if i%4 == 0 {
					card = highCardDictEntries
				}
				row[name] = fmt.Sprintf("https://cdn%02d.example.net/p%02d/k/%06d", i, p, r%card)
			}

			raw, err := json.Marshal(row)
			if err != nil {
				cleanup()
				tb.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("p%02d_r%06d", p, r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		cleanup()
		tb.Fatalf("prepare view: %v", err)
	}
	reqs := make([]ColumnarPartRowRequest, 0, len(view.TypedColumnPartRefs))
	for i, ref := range view.TypedColumnPartRefs {
		rows := []int{0, rowsPerPart / 2, rowsPerPart - 1}
		if i%2 == 1 {
			rows = []int{rowsPerPart - 1, 1, rowsPerPart / 2, 1}
		}
		reqs = append(reqs, ColumnarPartRowRequest{
			Generation: ref.Ref.Generation,
			PartID:     ref.Ref.PartID,
			Rows:       rows,
		})
	}
	// Verify AutoCodec actually selected EncodingPCO for the heavy-tailed
	// integer columns (proving the benchmark/test genuinely exercises PCO!).
	if extraIntCols >= 10 && len(view.TypedColumnPartRefs) > 0 {
		segPath, segErr := columnAssetSegmentPath(view.ColumnAssetRootDir, view.TypedColumnPartRefs[0].Ref)
		if segErr == nil {
			if segBytes, rErr := os.ReadFile(segPath); rErr == nil {
				ref0 := view.TypedColumnPartRefs[0].Ref
				if img0, pErr := typedcolumn.ParseColumnPartImage(segBytes[ref0.Offset : ref0.Offset+ref0.Length]); pErr == nil {
					pcoCols := 0
					for _, sec := range img0.Sections {
						if sec.Kind == typedcolumn.ColumnPartImageSectionColumnData && sec.Encoding == typedcolumn.EncodingPCO {
							pcoCols++
						}
					}
					if pcoCols < extraIntCols/2 {
						closeView()
						cleanup()
						tb.Fatalf("expected >= %d EncodingPCO columns under AutoCodec, got %d", extraIntCols/2, pcoCols)
					}
				}
			}
		}
	}
	closeView()
	return col, reqs, colNames, cleanup
}

func TestFetchProjectedColumnRows_PCOBlockCacheAndMixedEncodingsParity(t *testing.T) {
	// Build a multi-block typed_column_part directly with explicit EncodingPCO
	// int64/uint64/int32/float64/float32 columns AND a mixed-encoding column
	// (block 0 EncodingDeltaVarint, block 1 EncodingPCO, block 2 EncodingRawInt64)
	// plus nullable int64 & string dictionary columns.
	const totalRows = 300
	fields := []TypedStorageField{
		{Name: "pco_i64", Path: "pco_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "pco_u64", Path: "pco_u64", ValueType: ColumnStoreValueUint64, Owner: TypedStorageOwnerColumnPart},
		{Name: "pco_i32", Path: "pco_i32", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
		{Name: "pco_f64", Path: "pco_f64", ValueType: ColumnStoreValueDouble, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian, Owner: TypedStorageOwnerColumnPart},
		{Name: "pco_f32", Path: "pco_f32", ValueType: ColumnStoreValueFloat32, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian, Owner: TypedStorageOwnerColumnPart},
		{Name: "null_i64", Path: "null_i64", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "dict_str", Path: "dict_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "plain_str", Path: "plain_str", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "null_str", Path: "null_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "plain_null_str", Path: "plain_null_str", ValueType: ColumnStoreValueString, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "mixed_i64", Path: "mixed_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}

	dictVals := make([]string, 10)
	dictFwd := make(map[string]int64, 10)
	for i := 0; i < 10; i++ {
		s := fmt.Sprintf("https://pco.example.org/item/%02d", i)
		dictVals[i] = s
		dictFwd[s] = int64(i)
	}

	wantI64 := make([]int64, totalRows)
	wantU64 := make([]uint64, totalRows)
	wantI32 := make([]int32, totalRows)
	wantF64 := make([]float64, totalRows)
	wantF32 := make([]float32, totalRows)
	wantMixed := make([]int64, totalRows)
	codes := make([]int64, totalRows)
	nullI64Vals := make([]int64, totalRows)
	nullI64Nulls := make([]bool, totalRows)
	nullI64Defs := make([]bool, totalRows)
	nullStrVals := make([]int64, totalRows)
	nullStrNulls := make([]bool, totalRows)
	nullStrDefs := make([]bool, totalRows)
	ids := make([]int64, totalRows)

	for r := 0; r < totalRows; r++ {
		ids[r] = int64(r)
		wantI64[r] = int64(r*997 - 50000)
		wantU64[r] = uint64(r*131 + 1000000)
		wantI32[r] = int32(r*19 - 2000)
		wantF64[r] = float64(r)*0.5 + 1.25
		wantF32[r] = float32(r) * 0.25
		wantMixed[r] = int64(r*7 + 42)
		codes[r] = int64(r % 10)
		if r%5 == 0 {
			nullI64Nulls[r] = true
		} else if r%7 == 0 {
			nullI64Defs[r] = true
		} else {
			nullI64Vals[r] = int64(r * 11)
		}
		if r%4 == 0 {
			nullStrNulls[r] = true
		} else if r%9 == 0 {
			nullStrDefs[r] = true
		} else {
			nullStrVals[r] = int64(r % 10)
		}
	}

	cp, err := typedcolumn.BuildColumnPart(9101, typedcolumn.Options{
		SchemaVersion:     1,
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{typedColumnAdapterPrimaryIDColumn}},
		PartPolicy: typedcolumn.ColumnPartPolicy{
			RowsPerGranule:        100,
			DefaultCodecBlockRows: 100,
		},
		Columns: []typedcolumn.ColumnDefinition{
			{Name: typedColumnAdapterPrimaryIDColumn, Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingDeltaVarint},
			{Name: "pco_i64", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingPCO},
			{Name: "pco_u64", Type: typedcolumn.ColumnTypeUint64, Encoding: typedcolumn.EncodingPCO},
			{Name: "pco_i32", Type: typedcolumn.ColumnTypeInt32, Encoding: typedcolumn.EncodingPCO},
			{Name: "pco_f64", Type: typedcolumn.ColumnTypeFloat64, Encoding: typedcolumn.EncodingPCO},
			{Name: "pco_f32", Type: typedcolumn.ColumnTypeFloat32, Encoding: typedcolumn.EncodingPCO},
			{Name: "null_i64", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingNullableInt64},
			{Name: "dict_str", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32, Cardinality: 10},
			{Name: "plain_str", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32, Cardinality: 10},
			{Name: "null_str", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingNullableInt64, Cardinality: 10},
			{Name: "plain_null_str", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingNullableInt64, Cardinality: 10},
			{Name: "mixed_i64", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingDeltaVarint},
		},
	}, typedcolumn.Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			typedColumnAdapterPrimaryIDColumn: ids,
			"pco_i64":                         wantI64,
			"mixed_i64":                       wantMixed,
			"dict_str":                        codes,
			"plain_str":                       codes,
			"null_i64":                        nullI64Vals,
			"null_str":                        nullStrVals,
			"plain_null_str":                  nullStrVals,
		},
		Nulls: map[string][]bool{
			"null_i64":       nullI64Nulls,
			"null_str":       nullStrNulls,
			"plain_null_str": nullStrNulls,
		},
		Defaults: map[string][]bool{
			"null_i64":       nullI64Defs,
			"null_str":       nullStrDefs,
			"plain_null_str": nullStrDefs,
		},
		Uint64Columns: map[string][]uint64{
			"pco_u64": wantU64,
		},
		Int32Columns: map[string][]int32{
			"pco_i32": wantI32,
		},
		Float64Columns: map[string][]float64{
			"pco_f64": wantF64,
		},
		Float32Columns: map[string][]float32{
			"pco_f32": wantF32,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	// Mutate block 1 of mixed_i64 to EncodingPCO and block 2 to EncodingRawInt64
	// to verify mixed per-block encodings are block-cacheable and round-trip cleanly.
	mixedCol := cp.Columns["mixed_i64"]
	if len(mixedCol.Blocks) != 3 {
		t.Fatalf("expected 3 blocks for mixed_i64, got %d", len(mixedCol.Blocks))
	}
	for bi, enc := range []typedcolumn.Encoding{typedcolumn.EncodingDeltaVarint, typedcolumn.EncodingPCO, typedcolumn.EncodingRawInt64} {
		if bi == 0 {
			continue
		}
		gb := typedcolumn.NewGranuleBuilder(typedcolumn.Config{Encoding: enc})
		first := mixedCol.Blocks[bi].Descriptor.FirstRow
		count := mixedCol.Blocks[bi].Descriptor.RowCount
		g, gErr := gb.BuildInt64(wantMixed[first : first+count])
		if gErr != nil {
			t.Fatalf("BuildInt64(%s): %v", enc, gErr)
		}
		g.Payload = append([]byte(nil), g.Payload...)
		mixedCol.Blocks[bi].Descriptor.Encoding = enc
		mixedCol.Blocks[bi].Descriptor.Compression = g.Compression
		mixedCol.Blocks[bi].Descriptor.RawBytes = g.RawBytes
		mixedCol.Blocks[bi].Descriptor.StoredBytes = g.StoredBytes
		mixedCol.Blocks[bi].Granule = g
	}
	cp.Columns["mixed_i64"] = mixedCol
	for ci := range cp.Descriptor.Columns {
		if cp.Descriptor.Columns[ci].Name == "mixed_i64" {
			for bi := range mixedCol.Blocks {
				cp.Descriptor.Columns[ci].Blocks[bi] = mixedCol.Blocks[bi].Descriptor
			}
			break
		}
	}

	metaDict := make(map[string]int64)
	metaCode := int64(1)
	for _, f := range fields {
		metaDict[f.Name+"\x00"+typedColumnAdapterMetadataValueTypeMark+"\x00"+string(f.ValueType)] = metaCode
		metaCode++
		if f.ValueType == ColumnStoreValueString {
			metaDict[f.Name+"\x00"+typedColumnAdapterMetadataDictionaryIdentityMark+"\x00"+typedColumnAdapterStringDictionaryIdentity] = metaCode
			metaCode++
			metaDict[f.Name+"\x00"+typedColumnAdapterMetadataDictionaryOrderMark+"\x00"+typedColumnAdapterStringDictionaryOrder] = metaCode
			metaCode++
			metaDict[f.Name+"\x00"+typedColumnAdapterMetadataDictionaryCollationMark+"\x00"+typedColumnAdapterStringDictionaryCollation] = metaCode
			metaCode++
		}
	}
	img, err := typedcolumn.BuildColumnPartImage(cp, typedcolumn.ColumnPartImageOptions{
		PerColumnDictionaryBlocks: true,
		Dictionaries: map[string]map[string]int64{
			typedColumnAdapterMetadataDictionary: metaDict,
			"dict_str":                           dictFwd,
			"plain_str":                          dictFwd,
			"null_str":                           dictFwd,
			"plain_null_str":                     dictFwd,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	adapterOpts := typedColumnAdapterOptions{
		SchemaVersion: 1,
		AutoCodec:     true,
		Fields:        fields,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"dict_str": {ValuesByCode: true},
			"null_str": {ValuesByCode: true},
		},
	}
	parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
		adapterOpts, nil, "/tmp/test_pco_row_fetch", ColumnAssetRef{
			Namespace: "ns", FileID: 1, Offset: 0, Length: int64(len(img.Bytes)), Checksum: 12345,
		}, img.Bytes, false, true, nil,
	)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	part := parsed.part

	// All 9 columns (including PCO int64/uint64/int32/float64/float32 and mixed_i64)
	// MUST be block-cacheable!
	var dummyResolver rowFetchDictResolver
	for _, f := range fields {
		if !isBlockCacheableRowFetchColumnWithResolver(part, f.Name, f, &dummyResolver) {
			t.Fatalf("isBlockCacheableRowFetchColumnWithResolver(%q) = false, want true", f.Name)
		}
	}

	// Verify decodeSelectedColumnFromBlockCacheWithResolver caches every PCO & mixed
	// granule on miss and serves 100% cache hits on the second pass with zero attach.
	cache := newColumnBlockCache(32 << 20)
	defer cache.Close()
	partKey := columnBlockPartKey{
		rootDir: "/tmp/test_pco_row_fetch", namespace: "ns", fileID: 1, offset: 0, length: int64(len(img.Bytes)), verifiedChecksum: 12345,
	}
	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = f.Name
	}
	sortedRows := []int{0, 17, 99, 100, 155, 200, 299}

	var dictResolver rowFetchDictResolver
	if err := dictResolver.initForPart(part, parsed.image, img.Bytes, names, fields, sortedRows, cache, partKey, true, false, nil, ColumnAssetRef{}, columnPhysicalAssetProjectedView{}, nil); err != nil {
		t.Fatalf("dictResolver.initForPart: %v", err)
	}

	var cancelFlag atomic.Bool
	noopMem := func(int64) error { return nil }

	colsCold, _, err := decodeTypedColumnSelectedRowsParallel(
		context.Background(), part, names, fields, sortedRows, nil, cache, partKey, true, 4, &dictResolver, &cancelFlag, noopMem,
	)
	if err != nil {
		t.Fatalf("cold parallel decode: %v", err)
	}
	if !part.detachedPayloads {
		t.Fatalf("expected part.detachedPayloads=true (zero ensureAttachedColumnPart for PCO/mixed columns)")
	}

	// Second pass: warm cache must produce identical output and 100% granule hits.
	beforeHits := cache.Stats().GranuleHits
	beforeMisses := cache.Stats().GranuleMisses
	var dictResolverWarm rowFetchDictResolver
	if err := dictResolverWarm.initForPart(part, parsed.image, img.Bytes, names, fields, sortedRows, cache, partKey, true, false, nil, ColumnAssetRef{}, columnPhysicalAssetProjectedView{}, nil); err != nil {
		t.Fatalf("dictResolverWarm.initForPart: %v", err)
	}
	colsWarm, _, err := decodeTypedColumnSelectedRowsParallel(
		context.Background(), part, names, fields, sortedRows, nil, cache, partKey, true, 4, &dictResolverWarm, &cancelFlag, noopMem,
	)
	if err != nil {
		t.Fatalf("warm parallel decode: %v", err)
	}
	afterHits := cache.Stats().GranuleHits
	afterMisses := cache.Stats().GranuleMisses
	if afterMisses != beforeMisses {
		t.Fatalf("warm PCO row fetch incurred %d granule cache misses (want 0)", afterMisses-beforeMisses)
	}
	if afterHits <= beforeHits {
		t.Fatalf("warm PCO row fetch recorded %d granule cache hits (want > 0)", afterHits-beforeHits)
	}
	if !reflect.DeepEqual(colsCold, colsWarm) {
		t.Fatalf("warm vs cold parity mismatch:\ncold=%+v\nwarm=%+v", colsCold, colsWarm)
	}

	// Spot-check exact values across all 9 columns.
	for k, r := range sortedRows {
		if colsWarm[0].Int64s[k] != wantI64[r] {
			t.Fatalf("row %d pco_i64=%d want %d", r, colsWarm[0].Int64s[k], wantI64[r])
		}
		if colsWarm[1].Int64s[k] != int64(wantU64[r]) {
			t.Fatalf("row %d pco_u64=%d want %d", r, colsWarm[1].Int64s[k], wantU64[r])
		}
		if colsWarm[2].Int64s[k] != int64(wantI32[r]) {
			t.Fatalf("row %d pco_i32=%d want %d", r, colsWarm[2].Int64s[k], wantI32[r])
		}
		if colsWarm[3].Float64s[k] != wantF64[r] {
			t.Fatalf("row %d pco_f64=%v want %v", r, colsWarm[3].Float64s[k], wantF64[r])
		}
		if colsWarm[4].Float64s[k] != float64(wantF32[r]) {
			t.Fatalf("row %d pco_f32=%v want %v", r, colsWarm[4].Float64s[k], wantF32[r])
		}
		if colsWarm[6].Strings[k] != dictVals[codes[r]] {
			t.Fatalf("row %d dict_str=%q want %q", r, colsWarm[6].Strings[k], dictVals[codes[r]])
		}
		if colsWarm[7].Strings[k] != dictVals[codes[r]] {
			t.Fatalf("row %d plain_str=%q want %q", r, colsWarm[7].Strings[k], dictVals[codes[r]])
		}
		if colsWarm[10].Int64s[k] != wantMixed[r] {
			t.Fatalf("row %d mixed_i64=%d want %d", r, colsWarm[10].Int64s[k], wantMixed[r])
		}
	}
}

func TestFetchProjectedColumnRows_Uint64OverflowSelectedVsUnselectedRow(t *testing.T) {
	// Ensure a uint64 value > math.MaxInt64 in an UNSELECTED row does NOT fail
	// a fetch of valid in-range rows, while selecting the overflowing row DOES
	// return ErrColumnQueryPlanUnsupported.
	fields := []TypedStorageField{
		{Name: "u64", Path: "u64", ValueType: ColumnStoreValueUint64, Owner: TypedStorageOwnerColumnPart},
	}
	vals := []uint64{10, 20, uint64(math.MaxInt64) + 5, 40}
	cp, err := typedcolumn.BuildColumnPart(9102, typedcolumn.Options{
		SchemaVersion:     1,
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{typedColumnAdapterPrimaryIDColumn}},
		Columns: []typedcolumn.ColumnDefinition{
			{Name: typedColumnAdapterPrimaryIDColumn, Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingDeltaVarint},
			{Name: "u64", Type: typedcolumn.ColumnTypeUint64, Encoding: typedcolumn.EncodingPCO},
		},
	}, typedcolumn.Batch{
		Rows:          4,
		Columns:       map[string][]int64{typedColumnAdapterPrimaryIDColumn: {0, 1, 2, 3}},
		Uint64Columns: map[string][]uint64{"u64": vals},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(cp, typedcolumn.ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			typedColumnAdapterMetadataDictionary: {
				"u64\x00" + typedColumnAdapterMetadataValueTypeMark + "\x00" + string(ColumnStoreValueUint64): 1,
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
		typedColumnAdapterOptions{SchemaVersion: 1, Fields: fields}, nil, "/tmp/test_u64_ovf",
		ColumnAssetRef{Namespace: "ns", FileID: 2, Offset: 0, Length: int64(len(img.Bytes)), Checksum: 222},
		img.Bytes, false, true, nil,
	)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	cache := newColumnBlockCache(8 << 20)
	defer cache.Close()
	partKey := columnBlockPartKey{rootDir: "/tmp/test_u64_ovf", namespace: "ns", fileID: 2, offset: 0, length: int64(len(img.Bytes)), verifiedChecksum: 222}
	var cancelFlag atomic.Bool
	noopMem := func(int64) error { return nil }

	// Valid rows [0, 1, 3] must succeed even though row 2 overflows int64.
	cols, _, err := decodeTypedColumnSelectedRowsParallel(
		context.Background(), parsed.part, []string{"u64"}, fields, []int{0, 1, 3}, nil, cache, partKey, true, 1, nil, &cancelFlag, noopMem,
	)
	if err != nil {
		t.Fatalf("valid rows fetch failed: %v", err)
	}
	want := []int64{10, 20, 40}
	if !reflect.DeepEqual(cols[0].Int64s, want) {
		t.Fatalf("got=%v want=%v", cols[0].Int64s, want)
	}

	// Selecting row 2 must fail with ErrColumnQueryPlanUnsupported.
	_, _, err = decodeTypedColumnSelectedRowsParallel(
		context.Background(), parsed.part, []string{"u64"}, fields, []int{1, 2}, nil, cache, partKey, true, 1, nil, &cancelFlag, noopMem,
	)
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("expected ErrColumnQueryPlanUnsupported for overflowing uint64 row, got %v", err)
	}
}

func TestFetchProjectedColumnRows_ColdSectionScopedMmapAndPointDictAndCorruption(t *testing.T) {
	// Build a wide multi-part collection with high-cardinality string
	// dictionaries (> 2048 unique entries) so cold row fetch exercises:
	// 1. Section-scoped lazy mmap (no full-part CRC32 scan on cold fetch),
	// 2. Point-lookup dictionary decode on high-cardinality uncached dicts (zero
	//    full dict section decode calls for high-card columns),
	// 3. Exact parity against serial Verify mode,
	// 4. Fail-closed CRC32 corruption on both data blocks and dictionary blocks,
	// 5. Concurrent -race safety.
	col, reqs, colNames, cleanup := buildWidePCODictRowFetchCollection(t, 2, 3072, 24, 6, 2500)
	defer cleanup()

	ctx := context.Background()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	rootDir := view.ColumnAssetRootDir
	firstRef := view.TypedColumnPartRefs[0].Ref
	closeView()

	// Baseline: serial Verify mode.
	baseBatches, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityVerify,
		Workers:       1,
	})
	if err != nil {
		t.Fatalf("baseline Verify: %v", err)
	}

	// Reset all cold caches so CachedVerify starts genuinely cold.
	resetAllColdColumnCachesForRoot(rootDir)
	if bc := activeColumnBlockCache(); bc != nil {
		bc.Clear()
	}

	// Cold CachedVerify fetch with Workers=8 must use section-scoped lazy mmap
	// (NOT full-part CRC32 caching!) and point-lookup high-cardinality dicts.
	coldBatches, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       8,
	})
	if err != nil {
		t.Fatalf("cold CachedVerify: %v", err)
	}
	if !reflect.DeepEqual(coldBatches, baseBatches) {
		t.Fatalf("cold CachedVerify mismatch vs Verify baseline")
	}

	// Verify Verify mode (!cacheable) uses point lookup on small row sets with
	// zero full dictionary section decodes.
	verifyDictBefore := typedColumnAdapterDictSectionDecodeCalls.Load()
	verifyBatches, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityVerify,
		Workers:       4,
	})
	if err != nil {
		t.Fatalf("Verify point-lookup fetch: %v", err)
	}
	if !reflect.DeepEqual(verifyBatches, baseBatches) {
		t.Fatalf("Verify point-lookup mismatch vs baseline")
	}
	if delta := typedColumnAdapterDictSectionDecodeCalls.Load() - verifyDictBefore; delta != 0 {
		t.Fatalf("Verify mode with <=4 distinct rows triggered %d full dict decodes (want 0 via point lookup)", delta)
	}

	// Warm CachedVerify fetch must hit blockCache with zero full dict decodes
	// and zero granule misses (proving PCO + dict block-cache reuse!).
	warmDictBefore := typedColumnAdapterDictSectionDecodeCalls.Load()
	var warmMissBefore uint64
	if bc := activeColumnBlockCache(); bc != nil {
		warmMissBefore = bc.Stats().GranuleMisses
	}
	warmBatches, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       8,
	})
	if err != nil {
		t.Fatalf("warm CachedVerify: %v", err)
	}
	if !reflect.DeepEqual(warmBatches, baseBatches) {
		t.Fatalf("warm CachedVerify mismatch vs baseline")
	}
	if delta := typedColumnAdapterDictSectionDecodeCalls.Load() - warmDictBefore; delta != 0 {
		t.Fatalf("warm CachedVerify triggered %d full dict decodes (want 0)", delta)
	}
	if bc := activeColumnBlockCache(); bc != nil {
		if mDelta := bc.Stats().GranuleMisses - warmMissBefore; mDelta != 0 {
			t.Fatalf("warm CachedVerify triggered %d granule cache misses (want 0 for PCO + scalar columns)", mDelta)
		}
	}

	// Verify the full-part checksum cache was NOT populated by cold CachedVerify
	// on mmap-capable platforms (proving section-scoped lazy mmap was used
	// instead of full-part rc.read!). On platforms without mmap support (e.g.
	// Windows), acquireProjectedMappedView cleanly falls back to full reads.
	rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, firstRef.Namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache: %v", err)
	}
	rc.returnViews = true
	pview, usedLazy, err := rc.acquireProjectedMappedView(firstRef)
	_ = rc.close()
	if err != nil {
		t.Fatalf("acquireProjectedMappedView: %v", err)
	}
	if i2MmapPoolPlatformSupportsMmap() {
		if !usedLazy || !pview.sectionScoped || pview.fullVerified {
			t.Fatalf("expected sectionScoped=true fullVerified=false after cold FetchProjectedColumnRows, got usedLazy=%v sectionScoped=%v fullVerified=%v",
				usedLazy, pview.sectionScoped, pview.fullVerified)
		}
	} else {
		if usedLazy || pview.sectionScoped {
			t.Fatalf("expected non-mmap fallback (usedLazy=false sectionScoped=false), got usedLazy=%v sectionScoped=%v fullVerified=%v",
				usedLazy, pview.sectionScoped, pview.fullVerified)
		}
	}

	// Concurrent -race stress across cold/warm/verify fetches.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			integrity := ColumnAssetReadIntegrityCachedVerify
			if id%3 == 0 {
				integrity = ColumnAssetReadIntegrityVerify
			}
			got, _, fErr := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
				ReadIntegrity: integrity,
				Workers:       4,
			})
			if fErr != nil {
				errCh <- fErr
				return
			}
			if !reflect.DeepEqual(got, baseBatches) {
				errCh <- fmt.Errorf("goroutine %d parity mismatch", id)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent race fetch error: %v", e)
	}

	// Fail-closed CRC32 corruption test on a data block and a dictionary block
	// under cold section-scoped CachedVerify.
	segPath, err := columnAssetSegmentPath(rootDir, firstRef)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	origBytes, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	partBytes := origBytes[firstRef.Offset : firstRef.Offset+firstRef.Length]
	img, err := typedcolumn.ParseColumnPartImage(partBytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}

	corruptAndExpectError := func(label string, flipRelOffset int) {
		t.Helper()
		resetAllColdColumnCachesForRoot(rootDir)
		if bc := activeColumnBlockCache(); bc != nil {
			bc.Clear()
		}
		corrupt := append([]byte(nil), origBytes...)
		absOff := int(firstRef.Offset) + flipRelOffset
		corrupt[absOff] ^= 0xff
		if err := os.WriteFile(segPath, corrupt, 0o644); err != nil {
			t.Fatalf("WriteFile(%s): %v", label, err)
		}
		defer func() {
			resetAllColdColumnCachesForRoot(rootDir)
			if bc := activeColumnBlockCache(); bc != nil {
				bc.Clear()
			}
			_ = os.WriteFile(segPath, origBytes, 0o644)
			resetAllColdColumnCachesForRoot(rootDir)
			if bc := activeColumnBlockCache(); bc != nil {
				bc.Clear()
			}
		}()

		resetAllColdColumnCachesForRoot(rootDir)
		if bc := activeColumnBlockCache(); bc != nil {
			bc.Clear()
		}
		_, _, ferr := col.FetchProjectedColumnRows(ctx, colNames, reqs[:1], ColumnarRowFetchOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
			Workers:       4,
		})
		if ferr == nil {
			t.Fatalf("expected fail-closed corruption error for %s, got nil", label)
		}
		if !strings.Contains(strings.ToLower(ferr.Error()), "checksum") && !strings.Contains(strings.ToLower(ferr.Error()), "corrupt") {
			t.Fatalf("expected checksum/corrupt error for %s, got %v", label, ferr)
		}
	}

	// Corrupt first integer column's data block (covering row 0).
	dataSec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "int_c000")
	if !ok || dataSec.Length <= 0 {
		t.Fatalf("missing data section for int_c000")
	}
	corruptAndExpectError("data_block_int_c000", dataSec.Offset+dataSec.Length/2)

	// Corrupt dictionary section (last byte of dictionary payload) on cold read.
	dictSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
	if !ok || dictSec.Length <= 0 {
		t.Fatalf("missing dictionary section")
	}
	corruptAndExpectError("dict_section_payload_cold", dictSec.Offset+dictSec.Length-1)

	// Warm-cache dictionary corruption test (Unix section-scoped mmap path):
	// warm blockCache, replace backing segment file with a corrupted dictionary
	// byte (new inode / fileIdentity) WITHOUT clearing activeColumnBlockCache(),
	// and verify section-scoped CachedVerify still fails closed instead of
	// serving stale cached strings.
	if i2MmapPoolPlatformSupportsMmap() {
		if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs[:1], ColumnarRowFetchOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
			Workers:       4,
		}); err != nil {
			t.Fatalf("warm before dict file replace: %v", err)
		}
		corrupt := append([]byte(nil), origBytes...)
		corrupt[int(firstRef.Offset)+dictSec.Offset+dictSec.Length-1] ^= 0xff
		tmpSeg := segPath + ".corrupt.tmp"
		if err := os.WriteFile(tmpSeg, corrupt, 0o644); err != nil {
			t.Fatalf("WriteFile(tmpSeg): %v", err)
		}
		_ = globalColumnAssetMmapPool.InvalidateSegment(segPath)
		if err := os.Rename(tmpSeg, segPath); err != nil {
			t.Fatalf("Rename(tmpSeg, segPath): %v", err)
		}
		defer func() {
			_ = globalColumnAssetMmapPool.InvalidateSegment(segPath)
			_ = os.WriteFile(segPath, origBytes, 0o644)
			resetAllColdColumnCachesForRoot(rootDir)
			if bc := activeColumnBlockCache(); bc != nil {
				bc.Clear()
			}
		}()
		_, _, ferr := col.FetchProjectedColumnRows(ctx, colNames, reqs[:1], ColumnarRowFetchOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
			Workers:       4,
		})
		if ferr == nil {
			t.Fatalf("expected fail-closed corruption error on warm cached dictionary after backing file replacement, got nil")
		}
		if !strings.Contains(strings.ToLower(ferr.Error()), "checksum") && !strings.Contains(strings.ToLower(ferr.Error()), "corrupt") {
			t.Fatalf("expected checksum/corrupt error on warm dict replace, got %v", ferr)
		}
	}
}

func BenchmarkFetchProjectedColumnRows_Q24WidePCO_AB(b *testing.B) {
	// Representative ClickBench Q24 Phase-2 shape: 105 columns (~65 PCO integers
	// + ~25 dictionary strings including high-cardinality URL/Title/Params +
	// nullable/float/bool/scalar columns), fetching ~12 rows across 4 parts.
	col, reqs, colNames, cleanup := buildWidePCODictRowFetchCollection(b, 4, 8192, 65, 25, 3000)
	defer cleanup()
	ctx := context.Background()

	// Warm block cache once for hot benchmark.
	if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       8,
	}); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.Run("Hot_CachedVerify_P8", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
				ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
				Workers:       8,
			}); err != nil {
				b.Fatalf("hot fetch: %v", err)
			}
		}
	})

	b.Run("Hot_CachedVerify_P1", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
				ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
				Workers:       1,
			}); err != nil {
				b.Fatalf("hot fetch P1: %v", err)
			}
		}
	})

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		b.Fatalf("prepare view: %v", err)
	}
	rootDir := view.ColumnAssetRootDir
	closeView()

	b.Run("Cold_CachedVerify_P8", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesForRoot(rootDir)
			if bc := activeColumnBlockCache(); bc != nil {
				bc.Clear()
			}
			b.StartTimer()
			if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
				ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
				Workers:       8,
			}); err != nil {
				b.Fatalf("cold fetch: %v", err)
			}
		}
	})
}
