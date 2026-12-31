package collections

import (
	"fmt"
	"math"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func TestNewColumnBlockCachedInt64GranuleFromScratch_NoAliasingAndCompactParity(t *testing.T) {
	type tc struct {
		name      string
		values    []int64
		compact32 bool
		wantKind  string
	}
	cases := []tc{
		{name: "empty", values: nil, compact32: true, wantKind: "empty"},
		{name: "int8_compact", values: []int64{math.MinInt8, -5, 0, 42, math.MaxInt8}, compact32: true, wantKind: "int8"},
		{name: "int16_compact", values: []int64{math.MinInt16, -500, 0, 500, math.MaxInt16}, compact32: true, wantKind: "int16"},
		{name: "int32_compact", values: []int64{math.MinInt32, -100000, 0, 100000, math.MaxInt32}, compact32: true, wantKind: "int32"},
		{name: "uint32_compact", values: []int64{0, 1, math.MaxInt32 + 1, math.MaxUint32}, compact32: true, wantKind: "uint32"},
		{name: "int32_no_compact32_stays_int64", values: []int64{math.MinInt32, 0, math.MaxInt32}, compact32: false, wantKind: "int64"},
		{name: "uint32_no_compact32_stays_int64", values: []int64{0, math.MaxUint32}, compact32: false, wantKind: "int64"},
		{name: "wide_int64", values: []int64{math.MinInt64, -1, 0, 1, math.MaxInt64}, compact32: true, wantKind: "int64"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scratch := make([]int64, len(c.values), len(c.values)+64)
			copy(scratch, c.values)

			g := newColumnBlockCachedInt64GranuleFromScratch(scratch, nil, nil, c.compact32)
			assertSingleIntSlice(t, g, c.wantKind)

			// Immediately clobber scratch to verify ZERO aliasing across every width,
			// especially the wide int64 fallback.
			for i := range scratch {
				scratch[i] = ^scratch[i] ^ 0x55aa55aa
			}

			refIn := append([]int64(nil), c.values...)
			ref := newColumnBlockCachedInt64GranuleWithPolicy(refIn, nil, nil, c.compact32)

			if g.rows != len(c.values) || g.int64Len() != len(c.values) {
				t.Fatalf("rows=%d int64Len=%d want %d", g.rows, g.int64Len(), len(c.values))
			}
			got, _, _ := g.sliceOrWidenInt64(nil, 0, len(c.values))
			want, _, _ := ref.sliceOrWidenInt64(nil, 0, len(c.values))
			for i := range c.values {
				if got[i] != c.values[i] || got[i] != want[i] {
					t.Fatalf("idx=%d got=%d want=%d ref=%d", i, got[i], c.values[i], want[i])
				}
			}
			if c.wantKind == "int64" && len(c.values) > 0 {
				if &g.int64s[0] == &scratch[0] {
					t.Fatalf("wide int64 FromScratch aliased caller scratch backing array")
				}
				if cap(g.int64s) != len(c.values) {
					t.Fatalf("wide int64 FromScratch cap=%d want exact %d", cap(g.int64s), len(c.values))
				}
			}
		})
	}
}

func TestNewColumnBlockCachedDictCodesGranuleFromScratch_NoAliasingAndParity(t *testing.T) {
	cases := []struct {
		name     string
		values   []int64
		wantKind string
	}{
		{name: "empty", values: nil, wantKind: "empty"},
		{name: "u32_codes", values: []int64{0, 1, 7, 1024, math.MaxUint32}, wantKind: "uint32"},
		{name: "neg_sentinel_int64", values: []int64{0, -1, 5}, wantKind: "int64"},
		{name: "overflow_u32_int64", values: []int64{0, math.MaxUint32 + 1, 9}, wantKind: "int64"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scratch := make([]int64, len(c.values), len(c.values)+32)
			copy(scratch, c.values)

			g := newColumnBlockCachedDictCodesGranuleFromScratch(scratch, nil, nil)
			assertSingleIntSlice(t, g, c.wantKind)

			for i := range scratch {
				scratch[i] = 0x123456789abcdef
			}

			got, _, _ := g.sliceOrWidenInt64(nil, 0, len(c.values))
			for i := range c.values {
				if got[i] != c.values[i] {
					t.Fatalf("idx=%d got=%d want=%d", i, got[i], c.values[i])
				}
			}
			if c.wantKind == "int64" && len(c.values) > 0 && &g.int64s[0] == &scratch[0] {
				t.Fatalf("int64 dict codes fallback aliased caller scratch")
			}
		})
	}
}

func TestTypedColumnAdapterDecodeGranuleMiss_Int64AndNullableAllocAndNoAliasing(t *testing.T) {
	const (
		granuleRows = 8192
		numGranules = 3
		totalRows   = granuleRows * numGranules
	)
	fields := []TypedStorageField{
		{Name: "i8_col", Path: "i8_col", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "i16_col", Path: "i16_col", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "i64_col", Path: "i64_col", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "null_i64", Path: "null_i64", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "null_str", Path: "null_str", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = f.Name
	}

	adapterOpts := typedColumnAdapterOptions{
		Collection:     "alloc_cleanup_granule_miss",
		Namespace:      "ns",
		SchemaVersion:  1,
		PartID:         1,
		RowsPerGranule: granuleRows,
		Fields:         fields,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"null_str": {ValuesByCode: true},
		},
	}

	rows := make([]typedColumnAdapterRow, totalRows)
	for r := 0; r < totalRows; r++ {
		var nullI64, nullStr columnDeclaredValue
		switch {
		case r >= granuleRows && r < 2*granuleRows:
			// Clean middle granule (all valid, no nulls, no missing) exercises allValid=true fast path.
			nullI64 = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64((r % 100) - 50)}
			nullStr = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("tag-%02d", r%32)}
		case r%5 == 0:
			// Missing
			nullI64 = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: false, Null: true}
			nullStr = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
		case r%5 == 1:
			// Explicit null
			nullI64 = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
			nullStr = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
		default:
			nullI64 = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64((r % 100) - 50)}
			nullStr = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("tag-%02d", r%32)}
		}
		rows[r] = typedColumnAdapterRow{
			PrimaryID: int64(r + 1),
			Values: map[string]columnDeclaredValue{
				"i8_col":   {Type: ColumnStoreValueInt64, Present: true, Int64: int64((r % 200) - 100)},
				"i16_col":  {Type: ColumnStoreValueInt64, Present: true, Int64: int64((r % 40000) - 20000)},
				"i64_col":  {Type: ColumnStoreValueInt64, Present: true, Int64: (int64(1) << 50) + int64(r)*1315423911},
				"null_i64": nullI64,
				"null_str": nullStr,
			},
		}
	}

	built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := built.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(built.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	// Uncached reference decode.
	parsedRef, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parseRef: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedRef, adapterOpts, nil, columnBlockPartKey{}, false); err != nil {
		t.Fatalf("dictsRef: %v", err)
	}
	refBatch := ProjectedColumnBatch{
		Rows:     parsedRef.rowCount,
		Granules: parsedRef.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsedRef.part, names, fields, make(map[string][]int64), new([]string), nil, &refBatch, nil, columnBlockPartKey{}, false, nil,
	); err != nil {
		t.Fatalf("uncached ref decode: %v", err)
	}

	// Decode every granule across all 5 columns via typedColumnAdapterDecodeGranuleMiss
	// reusing a single scratch, then verify every cached granule matches refBatch
	// (proving scratch.i64Scratch reuse never aliases or corrupts earlier granules).
	cache := newColumnBlockCache(32 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/alloc_cleanup_granule_miss", "ns", 1, 0)
	compactPart := cache.internPartKey(pk)

	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		t.Fatalf("dicts: %v", err)
	}

	var scratch typedColumnProjectedBatchScratch
	decodedEntries := make([][]*columnBlockCachedGranule, len(fields))
	for ci, f := range fields {
		col := parsed.part.columnPtrByName(f.Name)
		partCol, ok := parsed.part.Part.Columns[col.Definition.Name]
		if !ok {
			t.Fatalf("missing part column %s", col.Definition.Name)
		}
		colID := cache.internCol(col.Definition.Name)
		decodedEntries[ci] = make([]*columnBlockCachedGranule, len(partCol.Blocks))
		for bi := range partCol.Blocks {
			gk := columnBlockCompactKey{
				part:       compactPart,
				colID:      colID,
				granuleIdx: int32(bi),
				kind:       columnBlockCacheKindGranule,
			}
			entry, derr := typedColumnAdapterDecodeGranuleMiss(parsed.part, cache, gk, col, &partCol, bi, &partCol.Blocks[bi], &scratch)
			if derr != nil {
				t.Fatalf("decode miss col=%s block=%d: %v", f.Name, bi, derr)
			}
			if entry == nil {
				t.Fatalf("decode miss col=%s block=%d returned nil", f.Name, bi)
			}
			decodedEntries[ci][bi] = entry
		}
	}

	// Verify all 3 granules of all 5 columns AFTER all decodes finished.
	for ci, f := range fields {
		rc := refBatch.Columns[ci]
		for bi := 0; bi < numGranules; bi++ {
			entry := decodedEntries[ci][bi]
			vals, _, _ := entry.sliceOrWidenInt64(nil, 0, entry.rows)
			base := bi * granuleRows
			for r := 0; r < granuleRows; r++ {
				srcIdx := base + r
				gotValid := entry.valid == nil || entry.valid[r]
				refValid := rc.Valid == nil || rc.Valid[srcIdx]
				if gotValid != refValid {
					t.Fatalf("col=%s block=%d row=%d valid got=%v want=%v", f.Name, bi, r, gotValid, refValid)
				}
				gotMiss := entry.missing != nil && entry.missing[r]
				refMiss := rc.Missing != nil && rc.Missing[srcIdx]
				if gotMiss != refMiss {
					t.Fatalf("col=%s block=%d row=%d missing got=%v want=%v", f.Name, bi, r, gotMiss, refMiss)
				}
				if f.ValueType == ColumnStoreValueInt64 {
					if vals[r] != rc.Int64s[srcIdx] {
						t.Fatalf("col=%s block=%d row=%d val got=%d want=%d", f.Name, bi, r, vals[r], rc.Int64s[srcIdx])
					}
					if !gotValid && vals[r] != 0 {
						t.Fatalf("col=%s block=%d row=%d invalid slot must be 0, got=%d", f.Name, bi, r, vals[r])
					}
				} else {
					if vals[r] != rc.DictCodes[srcIdx] {
						t.Fatalf("col=%s block=%d row=%d code got=%d want=%d", f.Name, bi, r, vals[r], rc.DictCodes[srcIdx])
					}
				}
			}
		}
	}

	// Allocation regression test: repeated typedColumnAdapterDecodeGranuleMiss
	// on an 8192-row int8-range non-nullable column and nullable int64 column
	// must NOT allocate a wasted 64 KiB []int64 intermediate slice.
	checkAllocBound := func(colName string, blockIdx int, maxBytesPerOp int64) {
		t.Helper()
		col := parsed.part.columnPtrByName(colName)
		partCol := parsed.part.Part.Columns[col.Definition.Name]
		colID := cache.internCol(col.Definition.Name)
		gk := columnBlockCompactKey{
			part:       compactPart,
			colID:      colID,
			granuleIdx: int32(blockIdx),
			kind:       columnBlockCacheKindGranule,
		}
		// Warm scratch once.
		if _, derr := typedColumnAdapterDecodeGranuleMiss(parsed.part, cache, gk, col, &partCol, blockIdx, &partCol.Blocks[blockIdx], &scratch); derr != nil {
			t.Fatalf("warm %s: %v", colName, derr)
		}
		res := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				e, derr := typedColumnAdapterDecodeGranuleMiss(parsed.part, cache, gk, col, &partCol, blockIdx, &partCol.Blocks[blockIdx], &scratch)
				if derr != nil || e == nil {
					b.Fatalf("decode %s: e=%v err=%v", colName, e, derr)
				}
			}
		})
		t.Logf("typedColumnAdapterDecodeGranuleMiss(%s, block=%d): %d B/op, %d allocs/op",
			colName, blockIdx, res.AllocedBytesPerOp(), res.AllocsPerOp())
		if res.AllocedBytesPerOp() > maxBytesPerOp {
			t.Fatalf("typedColumnAdapterDecodeGranuleMiss(%s) allocated %d B/op > %d B/op (wasted 64 KiB []int64)",
				colName, res.AllocedBytesPerOp(), maxBytesPerOp)
		}
	}

	// Non-nullable i8_col: ~8 KiB ([]int8) + struct overhead (was ~74 KiB/op).
	checkAllocBound("i8_col", 0, 16<<10)
	// Nullable null_i64 clean block 1 (allValid=true): ~8 KiB ([]int8) + struct overhead (was ~74 KiB/op).
	checkAllocBound("null_i64", 1, 16<<10)
	// Nullable null_i64 mixed block 0 (null+missing): ~8 KiB ([]int8) + 8 KiB (valid) + 8 KiB (missing) ≈ 25 KiB (was ~90 KiB/op).
	checkAllocBound("null_i64", 0, 32<<10)
	// Nullable null_str clean block 1: ~32 KiB ([]uint32) + struct overhead (was ~98 KiB/op).
	checkAllocBound("null_str", 1, 44<<10)
}

func TestTypedColumnAdapterDecodeGranuleMiss_WideInt64OwnershipTransfer(t *testing.T) {
	const granuleRows = 8192
	fields := []TypedStorageField{
		{Name: "wide_i64", Path: "wide_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Collection:     "wide_i64_ownership_transfer",
		Namespace:      "ns",
		SchemaVersion:  1,
		PartID:         1,
		RowsPerGranule: granuleRows,
		Fields:         fields,
	}
	rows := make([]typedColumnAdapterRow, granuleRows*2)
	for r := range rows {
		rows[r] = typedColumnAdapterRow{
			PrimaryID: int64(r + 1),
			Values: map[string]columnDeclaredValue{
				"wide_i64": {Type: ColumnStoreValueInt64, Present: true, Int64: (int64(1) << 52) + int64(r)*2654435761},
			},
		}
	}
	built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(built.Part, built.imageOptions())
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/wide_i64_ownership", "ns", 1, 0)
	compactPart := cache.internPartKey(pk)

	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	col := parsed.part.columnPtrByName("wide_i64")
	partCol := parsed.part.Part.Columns[col.Definition.Name]
	colID := cache.internCol(col.Definition.Name)

	// Tightly sized scratch should transfer ownership directly and clear scratch.i64Scratch.
	tightBuf := make([]int64, 0, granuleRows)
	tightPtr := &tightBuf[:granuleRows][0]
	scratch := typedColumnProjectedBatchScratch{i64Scratch: tightBuf}
	gk0 := columnBlockCompactKey{part: compactPart, colID: colID, granuleIdx: 0, kind: columnBlockCacheKindGranule}
	e0, err := typedColumnAdapterDecodeGranuleMiss(parsed.part, cache, gk0, col, &partCol, 0, &partCol.Blocks[0], &scratch)
	if err != nil {
		t.Fatalf("decode block 0: %v", err)
	}
	if scratch.i64Scratch != nil {
		t.Fatalf("expected ownership transfer to clear scratch.i64Scratch")
	}
	if len(e0.int64s) != granuleRows || &e0.int64s[0] != tightPtr {
		t.Fatalf("expected e0.int64s to take ownership of tightBuf backing array")
	}

	// Decoding block 1 afterwards must allocate a separate buffer and never alias block 0.
	gk1 := columnBlockCompactKey{part: compactPart, colID: colID, granuleIdx: 1, kind: columnBlockCacheKindGranule}
	e1, err := typedColumnAdapterDecodeGranuleMiss(parsed.part, cache, gk1, col, &partCol, 1, &partCol.Blocks[1], &scratch)
	if err != nil {
		t.Fatalf("decode block 1: %v", err)
	}
	if &e1.int64s[0] == &e0.int64s[0] {
		t.Fatalf("block 1 aliased block 0 backing array")
	}
	for r := 0; r < granuleRows; r++ {
		want0 := (int64(1) << 52) + int64(r)*2654435761
		want1 := (int64(1) << 52) + int64(r+granuleRows)*2654435761
		if e0.int64s[r] != want0 || e1.int64s[r] != want1 {
			t.Fatalf("row %d mismatch e0=%d (want %d) e1=%d (want %d)", r, e0.int64s[r], want0, e1.int64s[r], want1)
		}
	}

	// Oversized scratch (> n + n/4) must copy instead of pinning excess capacity.
	overBuf := make([]int64, 0, granuleRows*2)
	overPtr := &overBuf[:granuleRows][0]
	scratchOver := typedColumnProjectedBatchScratch{i64Scratch: overBuf}
	eOver, err := typedColumnAdapterDecodeGranuleMiss(parsed.part, cache, gk0, col, &partCol, 0, &partCol.Blocks[0], &scratchOver)
	if err != nil {
		t.Fatalf("decode oversized scratch: %v", err)
	}
	if scratchOver.i64Scratch == nil {
		t.Fatalf("oversized scratch should be retained for reuse, not transferred")
	}
	if &eOver.int64s[0] == overPtr {
		t.Fatalf("oversized scratch must not be pinned inside cached granule")
	}
}
