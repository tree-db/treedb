package collections

import (
	"fmt"
	"math"
	"testing"
	"unsafe"

	"treedb.dev/internal/typedcolumn"
)

func TestW16B_DictCodesGranuleAlwaysUint32AndNegativeFallback(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		g := newColumnBlockCachedDictCodesGranule(nil, nil, nil)
		assertSingleIntSlice(t, g, "empty")
		if g.rows != 0 || g.approxBytes != columnBlockCacheGranuleOverheadBytes {
			t.Fatalf("empty granule rows=%d approxBytes=%d", g.rows, g.approxBytes)
		}
		if vals, _, borrowed := g.sliceOrCopyUint32(nil, 0, 0); vals != nil || borrowed {
			t.Fatalf("empty sliceOrCopyUint32 got vals=%v borrowed=%v", vals, borrowed)
		}
	})

	t.Run("small_codes_always_uint32", func(t *testing.T) {
		// Values fit in int8 ([0..7]), yet DictCodes MUST store directly as uint32s
		// so AcceptDictCodesU32 scans can borrow []uint32 zero-copy without widening.
		in := []int64{0, 1, 2, 3, 4, 5, 6, 7, 0}
		g := newColumnBlockCachedDictCodesGranule(in, nil, nil)
		assertSingleIntSlice(t, g, "uint32")
		wantBytes := columnBlockCacheGranuleOverheadBytes + int64(len(in))*4
		if g.approxBytes != wantBytes {
			t.Fatalf("approxBytes=%d want %d", g.approxBytes, wantBytes)
		}
		vals, _, borrowed := g.sliceOrCopyUint32(nil, 2, 7)
		if !borrowed || len(vals) != 5 {
			t.Fatalf("sliceOrCopyUint32 borrowed=%v len=%d", borrowed, len(vals))
		}
		if &vals[0] != &g.uint32s[2] {
			t.Fatalf("expected zero-copy pointer identity: got %p want %p", &vals[0], &g.uint32s[2])
		}
		for i, v := range vals {
			if int64(v) != in[2+i] {
				t.Fatalf("vals[%d]=%d want %d", i, v, in[2+i])
			}
		}
	})

	t.Run("max_uint32_boundary", func(t *testing.T) {
		in := []int64{0, math.MaxInt16 + 1, math.MaxInt32 + 1, math.MaxUint32}
		g := newColumnBlockCachedDictCodesGranule(in, nil, nil)
		assertSingleIntSlice(t, g, "uint32")
		vals, _, borrowed := g.sliceOrCopyUint32(nil, 0, len(in))
		if !borrowed || len(vals) != len(in) || &vals[0] != &g.uint32s[0] {
			t.Fatalf("expected zero-copy uint32 borrow for MaxUint32 boundary")
		}
		if vals[3] != math.MaxUint32 {
			t.Fatalf("vals[3]=%d want %d", vals[3], uint32(math.MaxUint32))
		}
	})

	t.Run("negative_sentinel_falls_back_to_int64", func(t *testing.T) {
		in := []int64{0, 1, -1, 2}
		g := newColumnBlockCachedDictCodesGranule(in, nil, nil)
		assertSingleIntSlice(t, g, "int64")
		wantBytes := columnBlockCacheGranuleOverheadBytes + int64(cap(in))*8
		if g.approxBytes != wantBytes {
			t.Fatalf("approxBytes=%d want %d", g.approxBytes, wantBytes)
		}
		if vals, _, borrowed := g.sliceOrCopyUint32(nil, 0, len(in)); vals != nil || borrowed {
			t.Fatalf("expected nil/false from sliceOrCopyUint32 on int64 fallback, got vals=%v borrowed=%v", vals, borrowed)
		}
		wVals, _, wBorrowed := g.sliceOrWidenInt64(nil, 0, len(in))
		if !wBorrowed || len(wVals) != len(in) || wVals[2] != -1 {
			t.Fatalf("sliceOrWidenInt64 failed on negative sentinel fallback: borrowed=%v vals=%v", wBorrowed, wVals)
		}
	})

	t.Run("overflow_uint32_falls_back_to_int64", func(t *testing.T) {
		in := []int64{0, math.MaxUint32 + 1}
		g := newColumnBlockCachedDictCodesGranule(in, nil, nil)
		assertSingleIntSlice(t, g, "int64")
		if vals, _, borrowed := g.sliceOrCopyUint32(nil, 0, len(in)); vals != nil || borrowed {
			t.Fatalf("expected nil/false for >MaxUint32 fallback")
		}
	})

	t.Run("from_uint32_ownership_and_copy", func(t *testing.T) {
		src := []uint32{0, 1, 2, 3, 4}
		gCopy := newColumnBlockCachedDictCodesFromUint32Granule(src, nil, nil, false)
		assertSingleIntSlice(t, gCopy, "uint32")
		if &gCopy.uint32s[0] == &src[0] {
			t.Fatalf("takeOwnership=false must copy source slice")
		}
		src[0] = 99
		if gCopy.uint32s[0] != 0 {
			t.Fatalf("copied granule mutated when caller modified scratch")
		}

		owned := []uint32{10, 20, 30}
		origPtr := unsafe.SliceData(owned)
		gOwned := newColumnBlockCachedDictCodesFromUint32Granule(owned, nil, nil, true)
		assertSingleIntSlice(t, gOwned, "uint32")
		if unsafe.SliceData(gOwned.uint32s) != origPtr {
			t.Fatalf("takeOwnership=true must reuse owned backing array")
		}
	})
}

func TestW16B_ZeroCopyDictCodesU32PartColAndGranulePaths(t *testing.T) {
	const (
		granuleRows = 64
		numGranules = 4
		totalRows   = granuleRows * numGranules
	)
	fields := []TypedStorageField{
		{Name: "str_small", Path: "str_small", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "str_med", Path: "str_med", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	names := []string{"str_small", "str_med", "opt_str"}

	adapterOpts := typedColumnAdapterOptions{
		Collection:     "w16b_u32_scan",
		Namespace:      "ns",
		SchemaVersion:  1,
		PartID:         7,
		RowsPerGranule: granuleRows,
		Fields:         fields,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"str_small": {ValuesByCode: true},
			"str_med":   {ValuesByCode: true},
			"opt_str":   {ValuesByCode: true},
		},
	}

	rows := make([]typedColumnAdapterRow, totalRows)
	for i := 0; i < totalRows; i++ {
		opt := columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("o-%02d", i%15)}
		if i < granuleRows && i%5 == 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
		} else if i >= 2*granuleRows && i < 3*granuleRows && i%7 == 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
		}
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i + 1),
			Values: map[string]columnDeclaredValue{
				"str_small": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("s-%02d", i%10)},
				"str_med":   {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("m-%03d", i%200)},
				"opt_str":   opt,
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

	// Reference decode with AcceptDictCodesU32 == false (int64 DictCodes).
	parsedRef, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parseRef: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedRef, adapterOpts, nil, columnBlockPartKey{}, false); err != nil {
		t.Fatalf("decodeRefDicts: %v", err)
	}
	refBatch := ProjectedColumnBatch{Rows: parsedRef.rowCount, Granules: parsedRef.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsedRef.part, names, fields, make(map[string][]int64), new([]string), nil, &refBatch, nil, columnBlockPartKey{}, false, nil,
	); err != nil {
		t.Fatalf("decodeRef: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := columnBlockPartKey{rootDir: "/tmp/w16b", namespace: "ns", fileID: 1, offset: 0, length: int64(len(img.Bytes)), verifiedChecksum: 0x16b2}
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		t.Fatalf("decodeDicts: %v", err)
	}

	assertMatchesRef := func(t *testing.T, label string, got *ProjectedColumnBatch, keepBlocks []bool, expectU32 bool) {
		t.Helper()
		var kept []int
		for bi := 0; bi < numGranules; bi++ {
			if keepBlocks == nil || keepBlocks[bi] {
				for r := bi * granuleRows; r < (bi+1)*granuleRows; r++ {
					kept = append(kept, r)
				}
			}
		}
		if got.Rows != len(kept) {
			t.Fatalf("%s: rows=%d want %d", label, got.Rows, len(kept))
		}
		for ci, f := range fields {
			gc := &got.Columns[ci]
			rc := &refBatch.Columns[ci]
			if expectU32 {
				if len(gc.DictCodesU32) != got.Rows || gc.DictCodes != nil {
					t.Fatalf("%s col=%s: expected DictCodesU32 len=%d and DictCodes==nil, got u32=%d i64=%d", label, f.Name, got.Rows, len(gc.DictCodesU32), len(gc.DictCodes))
				}
			} else {
				if len(gc.DictCodes) != got.Rows || gc.DictCodesU32 != nil {
					t.Fatalf("%s col=%s: expected DictCodes len=%d and DictCodesU32==nil, got i64=%d u32=%d", label, f.Name, got.Rows, len(gc.DictCodes), len(gc.DictCodesU32))
				}
			}
			for outIdx, srcIdx := range kept {
				refValid := rc.Valid == nil || rc.Valid[srcIdx]
				gotValid := gc.Valid == nil || gc.Valid[outIdx]
				if gotValid != refValid {
					t.Fatalf("%s col=%s row=%d valid got=%v want=%v", label, f.Name, srcIdx, gotValid, refValid)
				}
				refMissing := rc.Missing != nil && rc.Missing[srcIdx]
				gotMissing := gc.Missing != nil && gc.Missing[outIdx]
				if gotMissing != refMissing {
					t.Fatalf("%s col=%s row=%d missing got=%v want=%v", label, f.Name, srcIdx, gotMissing, refMissing)
				}
				if !refValid {
					continue
				}
				var gotCode int64
				if expectU32 {
					gotCode = int64(gc.DictCodesU32[outIdx])
				} else {
					gotCode = gc.DictCodes[outIdx]
				}
				if gotCode != rc.DictCodes[srcIdx] {
					t.Fatalf("%s col=%s row=%d code got=%d want=%d", label, f.Name, srcIdx, gotCode, rc.DictCodes[srcIdx])
				}
			}
		}
	}

	// 1. Unpruned PartCol hit with acceptDictCodesU32=true -> 100% zero-copy pointer identity.
	var scratchU32 typedColumnProjectedBatchScratch
	scratchU32.skipStringDict = true
	scratchU32.skipDictBytes = true
	scratchU32.acceptDictCodesU32 = true
	batch := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &batch, cache, pk, true, &scratchU32,
	); err != nil {
		t.Fatalf("unpruned u32 decode: %v", err)
	}
	assertMatchesRef(t, "unpruned_partcol_u32", &batch, nil, true)
	if !scratchU32.batchHasBorrowedSlices {
		t.Fatalf("expected batchHasBorrowedSlices=true on zero-copy PartCol u32 hit")
	}

	compactPart := cache.internPartKey(pk)
	partHash := hashColumnBlockPartPrefix(compactPart)
	partColEntries := make([]*columnBlockCachedGranule, len(fields))
	for ci, f := range fields {
		colID := cache.internCol(parsed.part.columnPtrByName(f.Name).Definition.Name)
		pe, ok := cache.peekPartColCompactWithPartHash(partHash, columnBlockCompactKey{
			part:  compactPart,
			colID: colID,
			kind:  columnBlockCacheKindPartCol,
		})
		if !ok || pe == nil {
			t.Fatalf("expected PartCol entry for %s", f.Name)
		}
		assertSingleIntSlice(t, pe, "uint32")
		partColEntries[ci] = pe
		if &batch.Columns[ci].DictCodesU32[0] != &pe.uint32s[0] {
			t.Fatalf("col=%s: expected zero-copy pointer identity with PartCol uint32s: got %p want %p",
				f.Name, &batch.Columns[ci].DictCodesU32[0], &pe.uint32s[0])
		}
	}

	// 2. Contiguous pruned PartCol hit -> zero-copy subslice pointer identity.
	keepContig := []bool{false, true, true, false}
	batchContig := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), keepContig, &batchContig, cache, pk, true, &scratchU32,
	); err != nil || !pruned {
		t.Fatalf("contiguous pruned u32 decode: pruned=%v err=%v", pruned, err)
	}
	assertMatchesRef(t, "contig_partcol_u32", &batchContig, keepContig, true)
	for ci, f := range fields {
		if &batchContig.Columns[ci].DictCodesU32[0] != &partColEntries[ci].uint32s[granuleRows] {
			t.Fatalf("contig col=%s: expected zero-copy subslice at offset %d", f.Name, granuleRows)
		}
	}

	// 3. Non-contiguous pruned PartCol hit -> assembled into worker-reusable uint32s scratch.
	keepNonContig := []bool{true, false, true, false}
	batchNonContig := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), keepNonContig, &batchNonContig, cache, pk, true, &scratchU32,
	); err != nil || !pruned {
		t.Fatalf("non-contiguous pruned u32 decode: pruned=%v err=%v", pruned, err)
	}
	assertMatchesRef(t, "noncontig_partcol_u32", &batchNonContig, keepNonContig, true)

	// 4. Backward compatibility when acceptDictCodesU32=false -> DictCodes populated, DictCodesU32 nil.
	var scratchI64 typedColumnProjectedBatchScratch
	scratchI64.skipStringDict = true
	scratchI64.skipDictBytes = true
	scratchI64.acceptDictCodesU32 = false
	batchI64 := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
		parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &batchI64, cache, pk, true, &scratchI64,
	); err != nil {
		t.Fatalf("backward-compat i64 decode: %v", err)
	}
	assertMatchesRef(t, "backward_compat_i64", &batchI64, nil, false)

	// 5. Per-granule ZeroCopyGranules path (fresh cache without PartCol) -> zero-copy uint32s.
	granCache := newColumnBlockCache(16 << 20)
	defer granCache.Close()
	parsedGran, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parseGran: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedGran, adapterOpts, granCache, pk, true); err != nil {
		t.Fatalf("decodeGranDicts: %v", err)
	}
	var zcScratch typedColumnProjectedBatchScratch
	zcScratch.skipStringDict = true
	zcScratch.skipDictBytes = true
	zcScratch.acceptDictCodesU32 = true
	zcBatch := ProjectedColumnBatch{Columns: make([]ProjectedColumnSlice, len(names))}
	zcRows := 0
	res, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsedGran.part, names, fields, nil, nil, nil, nil, totalRows, nil,
		ProjectedColumnBatch{Rows: totalRows, Granules: numGranules},
		&zcBatch, granCache, pk, true, &zcScratch, nil, 0,
		func(_ int, b *ProjectedColumnBatch) error {
			for ci, f := range fields {
				if len(b.Columns[ci].DictCodesU32) != b.Rows || b.Columns[ci].DictCodes != nil {
					return fmt.Errorf("zc granule col=%s: want DictCodesU32 len=%d and DictCodes==nil", f.Name, b.Rows)
				}
				for r := 0; r < b.Rows; r++ {
					srcIdx := zcRows + r
					rc := &refBatch.Columns[ci]
					if rc.Valid != nil && !rc.Valid[srcIdx] {
						continue
					}
					if int64(b.Columns[ci].DictCodesU32[r]) != rc.DictCodes[srcIdx] {
						return fmt.Errorf("zc granule col=%s row=%d code got=%d want=%d", f.Name, srcIdx, b.Columns[ci].DictCodesU32[r], rc.DictCodes[srcIdx])
					}
				}
			}
			zcRows += b.Rows
			return nil
		},
	)
	if err != nil || !res.used || zcRows != totalRows {
		t.Fatalf("ZeroCopyGranules u32: used=%v rows=%d err=%v", res.used, zcRows, err)
	}

	// 6. sliceProjectedColumnRange and compactProjectedColumnSlice preserve DictCodesU32.
	sliced := sliceProjectedColumnRange(batch.Columns[0], 10, 30)
	if len(sliced.DictCodesU32) != 20 || &sliced.DictCodesU32[0] != &batch.Columns[0].DictCodesU32[10] {
		t.Fatalf("sliceProjectedColumnRange did not zero-copy slice DictCodesU32")
	}
	var cs typedColumnProjectedColumnScratch
	compacted := compactProjectedColumnSlice(batch.Columns[0], []int{0, 64, 128, 192, 256}, []bool{true, false, true, false}, 2, 128, &cs)
	if len(compacted.DictCodesU32) != 128 || compacted.DictCodes != nil {
		t.Fatalf("compactProjectedColumnSlice DictCodesU32 len=%d DictCodes=%v", len(compacted.DictCodesU32), compacted.DictCodes)
	}
	for r := 0; r < 64; r++ {
		if compacted.DictCodesU32[r] != batch.Columns[0].DictCodesU32[r] || compacted.DictCodesU32[64+r] != batch.Columns[0].DictCodesU32[128+r] {
			t.Fatalf("compactProjectedColumnSlice mismatch at r=%d", r)
		}
	}
}
