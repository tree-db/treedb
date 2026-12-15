package collections

import (
	"fmt"
	"math"
	"testing"
	"unsafe"

	"treedb.dev/internal/typedcolumn"
)

func assertSingleIntSlice(t *testing.T, g *columnBlockCachedGranule, wantKind string) {
	t.Helper()
	nonNil := 0
	if g.int64s != nil {
		nonNil++
	}
	if g.int8s != nil {
		nonNil++
	}
	if g.int16s != nil {
		nonNil++
	}
	if g.int32s != nil {
		nonNil++
	}
	if g.uint32s != nil {
		nonNil++
	}
	if wantKind == "empty" {
		if nonNil != 0 {
			t.Fatalf("empty granule has %d non-nil int slices, want 0", nonNil)
		}
		return
	}
	if nonNil != 1 {
		t.Fatalf("expected exactly 1 non-nil int slice (want %s), got %d", wantKind, nonNil)
	}
	switch wantKind {
	case "int8":
		if g.int8s == nil {
			t.Fatalf("expected int8s to be non-nil")
		}
	case "int16":
		if g.int16s == nil {
			t.Fatalf("expected int16s to be non-nil")
		}
	case "int32":
		if g.int32s == nil {
			t.Fatalf("expected int32s to be non-nil")
		}
	case "uint32":
		if g.uint32s == nil {
			t.Fatalf("expected uint32s to be non-nil")
		}
	case "int64":
		if g.int64s == nil {
			t.Fatalf("expected int64s to be non-nil")
		}
	default:
		t.Fatalf("unknown wantKind %q", wantKind)
	}
}

func TestW16_CompactInt64GranuleBoundariesAndTails(t *testing.T) {
	type boundaryCase struct {
		name      string
		values    []int64
		wantKind  string
		wantWidth int64
	}
	cases := []boundaryCase{
		{name: "empty", values: nil, wantKind: "empty", wantWidth: 0},
		{name: "int8_exact", values: []int64{math.MinInt8, -1, 0, 1, math.MaxInt8}, wantKind: "int8", wantWidth: 1},
		{name: "int16_lo_overflow", values: []int64{math.MinInt8 - 1, 0, math.MaxInt8}, wantKind: "int16", wantWidth: 2},
		{name: "int16_hi_overflow", values: []int64{math.MinInt8, 0, math.MaxInt8 + 1}, wantKind: "int16", wantWidth: 2},
		{name: "int16_exact", values: []int64{math.MinInt16, -200, 0, 200, math.MaxInt16}, wantKind: "int16", wantWidth: 2},
		{name: "int32_lo_overflow", values: []int64{math.MinInt16 - 1, 0, math.MaxInt16}, wantKind: "int32", wantWidth: 4},
		{name: "int32_hi_overflow", values: []int64{math.MinInt16, 0, math.MaxInt16 + 1}, wantKind: "int32", wantWidth: 4},
		{name: "int32_exact", values: []int64{math.MinInt32, -100000, 0, 100000, math.MaxInt32}, wantKind: "int32", wantWidth: 4},
		{name: "uint32_exact", values: []int64{0, 1, math.MaxInt32 + 1, math.MaxUint32}, wantKind: "uint32", wantWidth: 4},
		{name: "neg_plus_uint32_stays_int64", values: []int64{-1, 0, math.MaxInt32 + 1}, wantKind: "int64", wantWidth: 8},
		{name: "uint32_hi_overflow_stays_int64", values: []int64{0, math.MaxUint32 + 1}, wantKind: "int64", wantWidth: 8},
		{name: "int64_extremes", values: []int64{math.MinInt64, -1, 0, 1, math.MaxInt64}, wantKind: "int64", wantWidth: 8},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := append([]int64(nil), tc.values...)
			g := newColumnBlockCachedInt64Granule(in, nil, nil)
			assertSingleIntSlice(t, g, tc.wantKind)
			if g.rows != len(tc.values) || g.int64Len() != len(tc.values) {
				t.Fatalf("rows=%d int64Len=%d want %d", g.rows, g.int64Len(), len(tc.values))
			}
			wantBytes := columnBlockCacheGranuleOverheadBytes + int64(len(tc.values))*tc.wantWidth
			if tc.wantKind == "int64" && len(in) > 0 {
				wantBytes = columnBlockCacheGranuleOverheadBytes + int64(cap(in))*8
			}
			if g.approxBytes != wantBytes {
				t.Fatalf("approxBytes=%d want %d", g.approxBytes, wantBytes)
			}

			// Verify int64At, copyInt64Range, and sliceOrWidenInt64.
			var scratch []int64
			vals, nextScratch, borrowed := g.sliceOrWidenInt64(scratch, 0, len(tc.values))
			wantBorrowed := tc.wantKind == "int64" && len(tc.values) > 0
			if borrowed != wantBorrowed {
				t.Fatalf("borrowed=%v want %v", borrowed, wantBorrowed)
			}
			if len(vals) != len(tc.values) {
				t.Fatalf("len(vals)=%d want %d", len(vals), len(tc.values))
			}
			for i, want := range tc.values {
				if vals[i] != want {
					t.Fatalf("sliceOrWiden[%d]=%d want %d", i, vals[i], want)
				}
				if got := g.int64At(i); got != want {
					t.Fatalf("int64At(%d)=%d want %d", i, got, want)
				}
			}
			// Re-run with nextScratch to verify zero-copy / scratch reuse.
			vals2, nextScratch2, _ := g.sliceOrWidenInt64(nextScratch, 0, len(tc.values))
			if len(tc.values) > 0 && &vals2[0] != &vals[0] {
				t.Fatalf("expected identical backing slice on second sliceOrWidenInt64")
			}
			if !borrowed && len(tc.values) > 0 && &nextScratch2[0] != &nextScratch[0] {
				t.Fatalf("expected scratch buffer reuse on compact sliceOrWidenInt64")
			}
		})
	}

	// Exhaustive 1..17 tail lengths across all 5 widths + sub-ranges [start, end).
	type widthSeed struct {
		name     string
		wantKind string
		gen      func(i int) int64
	}
	seeds := []widthSeed{
		{name: "int8", wantKind: "int8", gen: func(i int) int64 { return int64(i*7 - 60) }},
		{name: "int16", wantKind: "int16", gen: func(i int) int64 { return int64(i*1500 - 10000) }},
		{name: "int32", wantKind: "int32", gen: func(i int) int64 { return int64(i*100000 - 500000) }},
		{name: "uint32", wantKind: "uint32", gen: func(i int) int64 { return int64(math.MaxInt32) + 1 + int64(i*13) }},
		{name: "int64", wantKind: "int64", gen: func(i int) int64 { return (int64(1) << 45) + int64(i*97) - int64(i%2)*1000000000000 }},
	}
	for _, s := range seeds {
		for n := 1; n <= 17; n++ {
			vals := make([]int64, n)
			for i := 0; i < n; i++ {
				vals[i] = s.gen(i)
			}
			g := newColumnBlockCachedInt64Granule(append([]int64(nil), vals...), nil, nil)
			assertSingleIntSlice(t, g, s.wantKind)
			dst := make([]int64, n)
			g.copyInt64Range(dst, 0, n)
			for i := 0; i < n; i++ {
				if dst[i] != vals[i] {
					t.Fatalf("%s n=%d copyInt64Range[%d]=%d want %d", s.name, n, i, dst[i], vals[i])
				}
			}
			// Test non-zero start/end subranges.
			for start := 0; start < n; start++ {
				for end := start; end <= n; end++ {
					sub, _, _ := g.sliceOrWidenInt64(nil, start, end)
					if len(sub) != end-start {
						t.Fatalf("%s n=%d [%d:%d] len=%d", s.name, n, start, end, len(sub))
					}
					for j := range sub {
						if sub[j] != vals[start+j] {
							t.Fatalf("%s n=%d [%d:%d][%d]=%d want %d", s.name, n, start, end, j, sub[j], vals[start+j])
						}
					}
				}
			}
		}
	}
}

func TestW16_CompactUint32GranuleBoundariesAndOwnership(t *testing.T) {
	cases := []struct {
		name      string
		codes     []uint32
		wantKind  string
		wantWidth int64
	}{
		{name: "empty", codes: nil, wantKind: "empty", wantWidth: 0},
		{name: "int8", codes: []uint32{0, 1, 42, math.MaxInt8}, wantKind: "int8", wantWidth: 1},
		{name: "int16", codes: []uint32{0, math.MaxInt8 + 1, math.MaxInt16}, wantKind: "int16", wantWidth: 2},
		{name: "int32", codes: []uint32{0, math.MaxInt16 + 1, math.MaxInt32}, wantKind: "int32", wantWidth: 4},
		{name: "uint32", codes: []uint32{0, math.MaxInt32 + 1, math.MaxUint32}, wantKind: "uint32", wantWidth: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := append([]uint32(nil), tc.codes...)
			g := newColumnBlockCachedUint32Granule(in, nil, nil)
			assertSingleIntSlice(t, g, tc.wantKind)
			wantBytes := columnBlockCacheGranuleOverheadBytes + int64(len(tc.codes))*tc.wantWidth
			if g.approxBytes != wantBytes {
				t.Fatalf("approxBytes=%d want %d", g.approxBytes, wantBytes)
			}
			// Mutate caller's slice to verify the cached granule owns its backing memory.
			for i := range in {
				in[i] ^= 0x55555555
			}
			for i, want := range tc.codes {
				if got := g.int64At(i); got != int64(want) {
					t.Fatalf("int64At(%d)=%d want %d after caller mutation", i, got, want)
				}
			}
		})
	}
}

func TestW16_CompactBlockCacheMemoryReductionAndEvictionElimination(t *testing.T) {
	const (
		numGranules = 64
		rowsPerGran = 8192
	)
	// Exact payload reduction check for 8x / 4x / 2x vs 8B int64.
	makeVals := func(gen func(int) int64) []int64 {
		v := make([]int64, rowsPerGran)
		for i := range v {
			v[i] = gen(i)
		}
		return v
	}
	g8 := newColumnBlockCachedInt64Granule(makeVals(func(i int) int64 { return int64(i % 100) }), nil, nil)
	g16 := newColumnBlockCachedInt64Granule(makeVals(func(i int) int64 { return int64(i % 20000) }), nil, nil)
	g32 := newColumnBlockCachedInt64Granule(makeVals(func(i int) int64 { return int64(i*100 - 100000) }), nil, nil)
	gu32 := newColumnBlockCachedInt64Granule(makeVals(func(i int) int64 { return int64(math.MaxInt32) + 1 + int64(i) }), nil, nil)
	g64 := newColumnBlockCachedInt64Granule(makeVals(func(i int) int64 { return (int64(1) << 45) + int64(i) }), nil, nil)

	if got, want := g8.approxBytes-columnBlockCacheGranuleOverheadBytes, int64(rowsPerGran); got != want {
		t.Fatalf("int8 payload bytes=%d want %d (8x reduction)", got, want)
	}
	if got, want := g16.approxBytes-columnBlockCacheGranuleOverheadBytes, int64(rowsPerGran)*2; got != want {
		t.Fatalf("int16 payload bytes=%d want %d (4x reduction)", got, want)
	}
	if got, want := g32.approxBytes-columnBlockCacheGranuleOverheadBytes, int64(rowsPerGran)*4; got != want {
		t.Fatalf("int32 payload bytes=%d want %d (2x reduction)", got, want)
	}
	if got, want := gu32.approxBytes-columnBlockCacheGranuleOverheadBytes, int64(rowsPerGran)*4; got != want {
		t.Fatalf("uint32 payload bytes=%d want %d (2x reduction)", got, want)
	}
	if got, want := g64.approxBytes-columnBlockCacheGranuleOverheadBytes, int64(rowsPerGran)*8; got != want {
		t.Fatalf("int64 payload bytes=%d want %d", got, want)
	}

	// Bounded cache budget test: 64 granules * 8192 int8 rows = 512 KiB compact
	// vs 4 MiB uncompressed. Under a 1 MiB budget, compact entries fit 100%
	// with 0 evictions, while wide int64 entries must evict heavily.
	const budget int64 = 1 << 20
	pk := i5BlockCachePartKey("/tmp/w16_budget", "ns", 1, 0)

	compactCache := newColumnBlockCache(budget)
	defer compactCache.Close()
	for gi := int32(0); gi < numGranules; gi++ {
		vals := makeVals(func(i int) int64 { return int64((i + int(gi)) % 120) })
		if !compactCache.putGranule(pk, "narrow", gi, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("compact putGranule(%d) failed", gi)
		}
	}
	cStats := compactCache.Stats()
	if cStats.Evictions != 0 {
		t.Fatalf("compact cache unexpectedly evicted %d entries (used=%d budget=%d)", cStats.Evictions, cStats.UsedBytes, budget)
	}
	if cStats.ActiveEntries != numGranules {
		t.Fatalf("compact active=%d want %d", cStats.ActiveEntries, numGranules)
	}
	for gi := int32(0); gi < numGranules; gi++ {
		if _, ok := compactCache.getGranule(pk, "narrow", gi); !ok {
			t.Fatalf("compact granule %d missed", gi)
		}
	}

	wideCache := newColumnBlockCache(budget)
	defer wideCache.Close()
	for gi := int32(0); gi < numGranules; gi++ {
		vals := makeVals(func(i int) int64 { return (int64(1) << 45) + int64(gi)*10000 + int64(i) })
		if !wideCache.putGranule(pk, "wide", gi, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("wide putGranule(%d) failed", gi)
		}
	}
	if wStats := wideCache.Stats(); wStats.Evictions == 0 {
		t.Fatalf("expected wide cache to evict under 1 MiB budget for 4 MiB working set")
	}
}

func TestW16_CompactPartColAndGranuleScansWithNullsAndPruning(t *testing.T) {
	const (
		granuleRows = 64
		numGranules = 4
		totalRows   = granuleRows * numGranules
	)
	fields := []TypedStorageField{
		{Name: "i8", Path: "i8", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "i16", Path: "i16", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "i32", Path: "i32", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "u32", Path: "u32", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "i64", Path: "i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_i8", Path: "opt_i8", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "str_small", Path: "str_small", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "str_med", Path: "str_med", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = f.Name
	}

	adapterOpts := typedColumnAdapterOptions{
		Collection:     "w16_compact_scan",
		Namespace:      "ns",
		SchemaVersion:  1,
		PartID:         1,
		RowsPerGranule: granuleRows,
		Fields:         fields,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"str_small": {ValuesByCode: true},
			"str_med":   {ValuesByCode: true},
		},
	}

	rows := make([]typedColumnAdapterRow, totalRows)
	for i := 0; i < totalRows; i++ {
		opt := columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64((i % 200) - 100)}
		// Keep block 1 clean (all valid, no missing), put NULLs in block 0, Missing in block 2.
		if i < granuleRows && i%5 == 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
		} else if i >= 2*granuleRows && i < 3*granuleRows && i%7 == 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: false, Null: true}
		}
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i + 1),
			Values: map[string]columnDeclaredValue{
				"i8":        {Type: ColumnStoreValueInt64, Present: true, Int64: int64((i % 200) - 100)},
				"i16":       {Type: ColumnStoreValueInt64, Present: true, Int64: int64((i%500)*100 - 25000)},
				"i32":       {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i*50000 - 500000)},
				"u32":       {Type: ColumnStoreValueInt64, Present: true, Int64: int64(math.MaxInt32) + 1 + int64(i*17)},
				"i64":       {Type: ColumnStoreValueInt64, Present: true, Int64: (int64(1) << 44) + int64(i*31)},
				"opt_i8":    opt,
				"str_small": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("s-%02d", i%10)},
				"str_med":   {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("m-%03d", i%200)},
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

	// Cached decode via PartCol + compact verification.
	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/w16_partcol_scan", "ns", 1, 0)

	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		t.Fatalf("dicts: %v", err)
	}

	var scratch typedColumnProjectedBatchScratch
	scratch.skipStringDict = true
	scratch.skipDictBytes = true
	batch := ProjectedColumnBatch{
		Rows:     parsed.rowCount,
		Granules: parsed.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &batch, cache, pk, true, &scratch,
	); err != nil {
		t.Fatalf("cached full PartCol decode: %v", err)
	}
	if !scratch.batchHasBorrowedSlices {
		t.Fatalf("expected batchHasBorrowedSlices=true after PartCol decode")
	}

	// Verify exact storage representation for every PartCol entry.
	// With a 16 MiB cache (<65% full), shouldCompact32Bit() is false so int8/int16
	// compact while int32/uint32 stay zero-copy int64s.
	compactPart := cache.internPartKey(pk)
	partHash := hashColumnBlockPartPrefix(compactPart)
	wantRepr := map[string]string{
		"i8":        "int8",
		"i16":       "int16",
		"i32":       "int64",
		"u32":       "int64",
		"i64":       "int64",
		"opt_i8":    "int8",
		"str_small": "uint32",
		"str_med":   "uint32",
	}
	for _, f := range fields {
		col := parsed.part.columnPtrByName(f.Name)
		colID := cache.internCol(col.Definition.Name)
		pe, ok := cache.peekPartColCompactWithPartHash(partHash, columnBlockCompactKey{
			part:  compactPart,
			colID: colID,
			kind:  columnBlockCacheKindPartCol,
		})
		if !ok || pe == nil {
			t.Fatalf("expected PartCol entry for %s", f.Name)
		}
		assertSingleIntSlice(t, pe, wantRepr[f.Name])
	}

	compareBatches := func(label string, got *ProjectedColumnBatch, keepBlocks []bool) {
		t.Helper()
		var keptRowIndices []int
		for bi := 0; bi < numGranules; bi++ {
			if keepBlocks == nil || keepBlocks[bi] {
				for r := bi * granuleRows; r < (bi+1)*granuleRows; r++ {
					keptRowIndices = append(keptRowIndices, r)
				}
			}
		}
		if got.Rows != len(keptRowIndices) {
			t.Fatalf("%s: rows=%d want %d", label, got.Rows, len(keptRowIndices))
		}
		for ci, f := range fields {
			gc := got.Columns[ci]
			rc := refBatch.Columns[ci]
			for outIdx, srcIdx := range keptRowIndices {
				if f.ValueType == ColumnStoreValueInt64 {
					if gc.Int64s[outIdx] != rc.Int64s[srcIdx] {
						t.Fatalf("%s col=%s row=%d got=%d want=%d", label, f.Name, outIdx, gc.Int64s[outIdx], rc.Int64s[srcIdx])
					}
				} else {
					if gc.DictCodes[outIdx] != rc.DictCodes[srcIdx] {
						t.Fatalf("%s col=%s row=%d code got=%d want=%d", label, f.Name, outIdx, gc.DictCodes[outIdx], rc.DictCodes[srcIdx])
					}
				}
				gotValid := gc.Valid == nil || gc.Valid[outIdx]
				refValid := rc.Valid == nil || rc.Valid[srcIdx]
				if gotValid != refValid {
					t.Fatalf("%s col=%s row=%d valid got=%v want=%v", label, f.Name, outIdx, gotValid, refValid)
				}
				gotMiss := gc.Missing != nil && gc.Missing[outIdx]
				refMiss := rc.Missing != nil && rc.Missing[srcIdx]
				if gotMiss != refMiss {
					t.Fatalf("%s col=%s row=%d missing got=%v want=%v", label, f.Name, outIdx, gotMiss, refMiss)
				}
			}
		}
	}

	compareBatches("full_partcol", &batch, nil)

	// Contiguous pruned PartCol scan ([false, true, true, false]).
	keepContig := []bool{false, true, true, false}
	batchContig := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), keepContig, &batchContig, cache, pk, true, &scratch,
	); err != nil || !pruned {
		t.Fatalf("contiguous pruned PartCol: pruned=%v err=%v", pruned, err)
	}
	compareBatches("contig_pruned_partcol", &batchContig, keepContig)

	// Non-contiguous pruned PartCol scan ([true, false, true, false]).
	keepNonContig := []bool{true, false, true, false}
	batchNonContig := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), keepNonContig, &batchNonContig, cache, pk, true, &scratch,
	); err != nil || !pruned {
		t.Fatalf("non-contiguous pruned PartCol: pruned=%v err=%v", pruned, err)
	}
	compareBatches("noncontig_pruned_partcol", &batchNonContig, keepNonContig)

	// Single-block pruned PartCol scan ([false, true, false, false] — clean block 1 has Valid==nil, Missing==nil).
	keepSingle := []bool{false, true, false, false}
	batchSingle := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), keepSingle, &batchSingle, cache, pk, true, &scratch,
	); err != nil || !pruned {
		t.Fatalf("single-block pruned PartCol: pruned=%v err=%v", pruned, err)
	}
	compareBatches("single_block_pruned_partcol", &batchSingle, keepSingle)
	if batchSingle.Columns[5].Valid != nil || batchSingle.Columns[5].Missing != nil {
		t.Fatalf("expected clean block 1 opt_i8 to have nil Valid/Missing, got valid=%v missing=%v",
			batchSingle.Columns[5].Valid != nil, batchSingle.Columns[5].Missing != nil)
	}

	// Zero-copy granule scan hitting resident PartCol.
	var zcBatch ProjectedColumnBatch
	zcRowsSeen := 0
	res, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
		ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
		&zcBatch, cache, pk, true, &scratch, nil, 0,
		func(_ int, b *ProjectedColumnBatch) error {
			for r := 0; r < b.Rows; r++ {
				srcIdx := zcRowsSeen + r
				for ci, f := range fields {
					if f.ValueType == ColumnStoreValueInt64 {
						if b.Columns[ci].Int64s[r] != refBatch.Columns[ci].Int64s[srcIdx] {
							return fmt.Errorf("zc PartCol col=%s row=%d got=%d want=%d", f.Name, srcIdx, b.Columns[ci].Int64s[r], refBatch.Columns[ci].Int64s[srcIdx])
						}
					} else {
						if b.Columns[ci].DictCodes[r] != refBatch.Columns[ci].DictCodes[srcIdx] {
							return fmt.Errorf("zc PartCol col=%s row=%d code got=%d want=%d", f.Name, srcIdx, b.Columns[ci].DictCodes[r], refBatch.Columns[ci].DictCodes[srcIdx])
						}
					}
				}
			}
			zcRowsSeen += b.Rows
			return nil
		},
	)
	if err != nil || !res.used || zcRowsSeen != totalRows {
		t.Fatalf("ZeroCopyGranules PartCol: used=%v rows=%d err=%v", res.used, zcRowsSeen, err)
	}

	// Fresh cache with per-granule entries only (via ZeroCopyGranules without PartCol).
	granCache := newColumnBlockCache(16 << 20)
	defer granCache.Close()
	zcRowsSeen = 0
	res, err = typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
		ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
		&zcBatch, granCache, pk, true, &scratch, nil, 0,
		func(_ int, b *ProjectedColumnBatch) error {
			for r := 0; r < b.Rows; r++ {
				srcIdx := zcRowsSeen + r
				for ci, f := range fields {
					if f.ValueType == ColumnStoreValueInt64 {
						if b.Columns[ci].Int64s[r] != refBatch.Columns[ci].Int64s[srcIdx] {
							return fmt.Errorf("zc granule col=%s row=%d got=%d want=%d", f.Name, srcIdx, b.Columns[ci].Int64s[r], refBatch.Columns[ci].Int64s[srcIdx])
						}
					} else {
						if b.Columns[ci].DictCodes[r] != refBatch.Columns[ci].DictCodes[srcIdx] {
							return fmt.Errorf("zc granule col=%s row=%d code got=%d want=%d", f.Name, srcIdx, b.Columns[ci].DictCodes[r], refBatch.Columns[ci].DictCodes[srcIdx])
						}
					}
				}
			}
			zcRowsSeen += b.Rows
			return nil
		},
	)
	if err != nil || !res.used || zcRowsSeen != totalRows {
		t.Fatalf("ZeroCopyGranules granule-only: used=%v rows=%d err=%v", res.used, zcRowsSeen, err)
	}

	// Verify typed_column_row_fetch.go works cleanly against compact cached granules.
	targetRows := []int{0, 5, 65, 130, 140, 255}
	noopCharge := func(int64) error { return nil }
	for _, ci := range []int{0, 1, 2, 3, 4, 5, 6, 7} {
		f := fields[ci]
		if f.ValueType == ColumnStoreValueString {
			f.Dictionary = true
		}
		gotSlice, _, ok, err := decodeSelectedColumnFromBlockCache(
			parsed.part, granCache, pk, f.Name, f, targetRows, &scratch, noopCharge,
		)
		if err != nil || !ok {
			t.Fatalf("row fetch col=%s ok=%v err=%v", f.Name, ok, err)
		}
		for k, srcIdx := range targetRows {
			if f.ValueType == ColumnStoreValueInt64 {
				refValid := refBatch.Columns[ci].Valid == nil || refBatch.Columns[ci].Valid[srcIdx]
				gotValid := gotSlice.Valid == nil || gotSlice.Valid[k]
				if gotValid != refValid {
					t.Fatalf("row fetch col=%s row=%d valid got=%v want=%v", f.Name, srcIdx, gotValid, refValid)
				}
				if refValid && gotSlice.Int64s[k] != refBatch.Columns[ci].Int64s[srcIdx] {
					t.Fatalf("row fetch col=%s row=%d got=%d want=%d", f.Name, srcIdx, gotSlice.Int64s[k], refBatch.Columns[ci].Int64s[srcIdx])
				}
			}
		}
	}

	// Verify tight-cache PartCol admission: under a 1600-byte cache (maxBytes/2 = 800B),
	// an 8B/elem estimate for 256 rows (2048B + 288B = 2336B) would be rejected,
	// but narrow int64 columns (256 * 1B + 288B = 544B <= 800B) MUST be admitted
	// even when cachedBaseZoneMap is nil (production full-scan path). String dict
	// codes always store as 4B/row uint32s (256 * 4B + 288B = 1312B) for zero-copy
	// borrowing, so verify string PartCol admission under a 3200B cache (maxBytes/2 = 1600B).
	parsed.part.cachedBaseZoneMap = nil
	tightCache := newColumnBlockCache(1600)
	defer tightCache.Close()
	tightNames := []string{"i8"}
	tightFields := []TypedStorageField{fields[0]}
	var tightScratch typedColumnProjectedBatchScratch
	tightBatch := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(tightNames))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, tightNames, tightFields, make(map[string][]int64), new([]string), nil, &tightBatch, tightCache, pk, true, &tightScratch,
	); err != nil {
		t.Fatalf("tight cache decode i8: %v", err)
	}
	tightPart := tightCache.internPartKey(pk)
	tightHash := hashColumnBlockPartPrefix(tightPart)
	tightColID := tightCache.internCol(parsed.part.columnPtrByName("i8").Definition.Name)
	if pe, ok := tightCache.peekPartColCompactWithPartHash(tightHash, columnBlockCompactKey{
		part:  tightPart,
		colID: tightColID,
		kind:  columnBlockCacheKindPartCol,
	}); !ok || pe == nil {
		t.Fatalf("expected compact i8 PartCol to be admitted under tight 1600B cache with cachedBaseZoneMap=nil")
	} else {
		assertSingleIntSlice(t, pe, "int8")
	}
	strTightCache := newColumnBlockCache(3200)
	defer strTightCache.Close()
	strNames := []string{"str_small"}
	strFields := []TypedStorageField{fields[6]}
	var strScratch typedColumnProjectedBatchScratch
	strScratch.skipStringDict = true
	strScratch.skipDictBytes = true
	strBatch := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(strNames))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, strNames, strFields, make(map[string][]int64), new([]string), nil, &strBatch, strTightCache, pk, true, &strScratch,
	); err != nil {
		t.Fatalf("tight cache decode str_small: %v", err)
	}
	strPart := strTightCache.internPartKey(pk)
	strHash := hashColumnBlockPartPrefix(strPart)
	strColID := strTightCache.internCol(parsed.part.columnPtrByName("str_small").Definition.Name)
	if pe, ok := strTightCache.peekPartColCompactWithPartHash(strHash, columnBlockCompactKey{
		part:  strPart,
		colID: strColID,
		kind:  columnBlockCacheKindPartCol,
	}); !ok || pe == nil {
		t.Fatalf("expected uint32 str_small PartCol to be admitted under 3200B cache")
	} else {
		assertSingleIntSlice(t, pe, "uint32")
	}
}

func TestW16_GranuleOverheadCoversStructSize(t *testing.T) {
	structBytes := int64(unsafe.Sizeof(columnBlockCachedGranule{}))
	if columnBlockCacheGranuleOverheadBytes < structBytes {
		t.Fatalf("columnBlockCacheGranuleOverheadBytes=%d < unsafe.Sizeof(columnBlockCachedGranule{})=%d",
			columnBlockCacheGranuleOverheadBytes, structBytes)
	}
	entries := []struct {
		name         string
		g            *columnBlockCachedGranule
		payloadBytes int64
	}{
		{"empty_int", newColumnBlockCachedInt64Granule(nil, nil, nil), 0},
		{"small_int8", newColumnBlockCachedInt64Granule([]int64{1, 2, 3, 4}, nil, nil), 4},
		{"small_int16", newColumnBlockCachedInt64Granule([]int64{1000, 2000, 3000, 4000}, nil, nil), 8},
		{"small_int32", newColumnBlockCachedInt64Granule([]int64{100000, -100000}, nil, nil), 8},
		{"small_uint32", newColumnBlockCachedInt64Granule([]int64{0, math.MaxUint32}, nil, nil), 8},
		{"small_int64", newColumnBlockCachedInt64Granule([]int64{math.MinInt64, math.MaxInt64}, nil, nil), 16},
		{"small_u32_codes", newColumnBlockCachedUint32Granule([]uint32{1, 2, 3, 4}, nil, nil), 4},
		{"small_float64", newColumnBlockCachedFloat64Granule([]float64{1.5, 2.5}, nil, nil), 16},
		{"small_bool", newColumnBlockCachedBoolGranule([]bool{true, false, true}, nil, nil), 3},
	}
	for _, tc := range entries {
		wantMin := structBytes + tc.payloadBytes
		if tc.g.approxBytes < wantMin {
			t.Fatalf("%s: approxBytes=%d < structBytes(%d)+payload(%d)=%d",
				tc.name, tc.g.approxBytes, structBytes, tc.payloadBytes, wantMin)
		}
	}
	// Verify small-granule cache budget strictly reflects struct overhead.
	const budget int64 = 1024
	cache := newColumnBlockCache(budget)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/w16_small_overhead", "ns", 1, 0)
	for i := int32(0); i < 16; i++ {
		if !cache.putGranule(pk, "c", i, newColumnBlockCachedInt64Granule([]int64{int64(i)}, nil, nil)) {
			t.Fatalf("putGranule(%d) failed", i)
		}
	}
	st := cache.Stats()
	if st.UsedBytes > budget {
		t.Fatalf("UsedBytes=%d exceeded budget=%d", st.UsedBytes, budget)
	}
	if maxFit := budget / (structBytes + 1); st.ActiveEntries > int(maxFit) {
		t.Fatalf("ActiveEntries=%d exceeds budget/(struct+1)=%d", st.ActiveEntries, maxFit)
	}
}

func TestW16_AdaptiveCompact32BitPolicy(t *testing.T) {
	// 1. Direct constructor policy: compact32=false compacts int8/int16 and
	// preserves zero-copy int64s for int32/uint32; compact32=true compacts all 4.
	i8Vals := []int64{math.MinInt8, 0, math.MaxInt8}
	i16Vals := []int64{math.MinInt16, 0, math.MaxInt16}
	i32Vals := []int64{math.MinInt32, 0, math.MaxInt32}
	u32Vals := []int64{0, math.MaxInt32 + 1, math.MaxUint32}
	i64Vals := []int64{math.MinInt64, 0, math.MaxInt64}

	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i8Vals...), nil, nil, false), "int8")
	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i16Vals...), nil, nil, false), "int16")
	g32Off := newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i32Vals...), nil, nil, false)
	assertSingleIntSlice(t, g32Off, "int64")
	if _, _, borrowed := g32Off.sliceOrWidenInt64(nil, 0, len(i32Vals)); !borrowed {
		t.Fatalf("expected int32 with compact32=false to stay zero-copy int64s")
	}
	gu32Off := newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), u32Vals...), nil, nil, false)
	assertSingleIntSlice(t, gu32Off, "int64")
	if _, _, borrowed := gu32Off.sliceOrWidenInt64(nil, 0, len(u32Vals)); !borrowed {
		t.Fatalf("expected uint32 with compact32=false to stay zero-copy int64s")
	}
	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i64Vals...), nil, nil, false), "int64")

	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i8Vals...), nil, nil, true), "int8")
	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i16Vals...), nil, nil, true), "int16")
	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i32Vals...), nil, nil, true), "int32")
	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), u32Vals...), nil, nil, true), "uint32")
	assertSingleIntSlice(t, newColumnBlockCachedInt64GranuleWithPolicy(append([]int64(nil), i64Vals...), nil, nil, true), "int64")

	// Uint32 dict-code constructor policy.
	u32Codes8 := []uint32{0, 1, math.MaxInt8}
	u32Codes16 := []uint32{0, math.MaxInt8 + 1, math.MaxInt16}
	u32Codes32 := []uint32{0, math.MaxInt16 + 1, math.MaxInt32}
	u32CodesHi := []uint32{0, math.MaxInt32 + 1, math.MaxUint32}
	assertSingleIntSlice(t, newColumnBlockCachedUint32GranuleWithPolicy(u32Codes8, nil, nil, false), "int8")
	assertSingleIntSlice(t, newColumnBlockCachedUint32GranuleWithPolicy(u32Codes16, nil, nil, false), "int16")
	assertSingleIntSlice(t, newColumnBlockCachedUint32GranuleWithPolicy(u32Codes32, nil, nil, false), "int64")
	assertSingleIntSlice(t, newColumnBlockCachedUint32GranuleWithPolicy(u32CodesHi, nil, nil, false), "int64")
	assertSingleIntSlice(t, newColumnBlockCachedUint32GranuleWithPolicy(u32Codes32, nil, nil, true), "int32")
	assertSingleIntSlice(t, newColumnBlockCachedUint32GranuleWithPolicy(u32CodesHi, nil, nil, true), "uint32")

	// 2. shouldCompact32Bit() threshold transition (<65% vs >=65%).
	var nilCache *columnBlockCache
	if nilCache.shouldCompact32Bit() {
		t.Fatalf("nil cache should not compact 32-bit")
	}
	disabled := newColumnBlockCache(0)
	if disabled.shouldCompact32Bit() {
		t.Fatalf("disabled cache should not compact 32-bit")
	}

	const maxBytes int64 = 100 << 10 // 100 KiB; 65% threshold = 65 KiB
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()
	if cache.shouldCompact32Bit() {
		t.Fatalf("empty cache should not compact 32-bit")
	}
	pk := i5BlockCachePartKey("/tmp/w16_thresh", "ns", 1, 0)
	// Insert 60 KiB (< 65 KiB): shouldCompact32Bit must remain false.
	for gi := int32(0); gi < 6; gi++ {
		vals := make([]int64, (10<<10)/8)
		vals[0] = int64(1) << 40
		if !cache.putGranule(pk, "pad", gi, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("put pad %d failed", gi)
		}
	}
	if cache.shouldCompact32Bit() {
		t.Fatalf("cache at %d/%d (<65%%) should not compact 32-bit", cache.Stats().UsedBytes, maxBytes)
	}
	// Push past 65 KiB (~70 KiB): shouldCompact32Bit must flip to true.
	vals := make([]int64, (10<<10)/8)
	vals[0] = int64(1) << 40
	if !cache.putGranule(pk, "pad", 6, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
		t.Fatalf("put pad 6 failed")
	}
	if !cache.shouldCompact32Bit() {
		t.Fatalf("cache at %d/%d (>=65%%) should compact 32-bit", cache.Stats().UsedBytes, maxBytes)
	}
}

func BenchmarkW16_CompactBlockCache(b *testing.B) {
	const granuleRows = 8192

	makeGranule := func(gen func(int) int64) *columnBlockCachedGranule {
		vals := make([]int64, granuleRows)
		for i := range vals {
			vals[i] = gen(i)
		}
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	cases := []struct {
		name string
		g    *columnBlockCachedGranule
	}{
		{name: "Int8_1B", g: makeGranule(func(i int) int64 { return int64((i % 200) - 100) })},
		{name: "Int16_2B", g: makeGranule(func(i int) int64 { return int64((i % 40000) - 20000) })},
		{name: "Int32_4B", g: makeGranule(func(i int) int64 { return int64(i*1000 - 1000000) })},
		{name: "Uint32_4B", g: makeGranule(func(i int) int64 { return int64(math.MaxInt32) + 1 + int64(i) })},
		{name: "Int64_8B", g: makeGranule(func(i int) int64 { return (int64(1) << 45) + int64(i) })},
	}

	for _, tc := range cases {
		b.Run("SliceOrWiden/"+tc.name, func(b *testing.B) {
			scratch := make([]int64, granuleRows)
			b.SetBytes(granuleRows * 8)
			b.ReportAllocs()
			b.ResetTimer()
			var sink int64
			for i := 0; i < b.N; i++ {
				vals, next, _ := tc.g.sliceOrWidenInt64(scratch, 0, granuleRows)
				scratch = next
				sink += vals[i&(granuleRows-1)]
			}
			_ = sink
		})
	}

	for _, tc := range cases {
		b.Run("CopyRange/"+tc.name, func(b *testing.B) {
			dst := make([]int64, granuleRows)
			b.SetBytes(granuleRows * 8)
			b.ReportAllocs()
			b.ResetTimer()
			var sink int64
			for i := 0; i < b.N; i++ {
				tc.g.copyInt64Range(dst, 0, granuleRows)
				sink += dst[i&(granuleRows-1)]
			}
			_ = sink
		})
	}

	// Bounded cache working-set benchmark: 256 granules * 8192 rows
	// (2 MiB as int8 vs 16 MiB as int64) under a 4 MiB cache budget.
	const (
		wsGranules = 256
		wsBudget   = 4 << 20
	)
	pk := i5BlockCachePartKey("/tmp/w16_bench", "ns", 1, 0)
	for _, mode := range []string{"Compact_Int8_FitsCache", "Wide_Int64_EvictsCache"} {
		b.Run("WorkingSet4MiB/"+mode, func(b *testing.B) {
			cache := newColumnBlockCache(wsBudget)
			defer cache.Close()
			raw := make([][]int64, wsGranules)
			for gi := 0; gi < wsGranules; gi++ {
				v := make([]int64, granuleRows)
				if mode == "Compact_Int8_FitsCache" {
					for j := range v {
						v[j] = int64((j + gi) % 100)
					}
				} else {
					for j := range v {
						v[j] = (int64(1) << 45) + int64(gi*granuleRows+j)
					}
				}
				raw[gi] = v
				cache.putGranule(pk, "c", int32(gi), newColumnBlockCachedInt64Granule(append([]int64(nil), v...), nil, nil))
			}
			scratch := make([]int64, granuleRows)
			b.SetBytes(wsGranules * granuleRows * 8)
			b.ReportAllocs()
			b.ResetTimer()
			var sink int64
			for i := 0; i < b.N; i++ {
				for gi := 0; gi < wsGranules; gi++ {
					g, ok := cache.getGranule(pk, "c", int32(gi))
					if !ok {
						g = newColumnBlockCachedInt64Granule(append([]int64(nil), raw[gi]...), nil, nil)
						cache.putGranule(pk, "c", int32(gi), g)
					}
					vals, next, _ := g.sliceOrWidenInt64(scratch, 0, granuleRows)
					scratch = next
					sink += vals[0]
				}
			}
			b.StopTimer()
			st := cache.Stats()
			b.ReportMetric(float64(st.UsedBytes)/1024, "used_KiB")
			b.ReportMetric(float64(st.Evictions), "evictions")
			_ = sink
		})
	}
}
