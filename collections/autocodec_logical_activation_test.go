package collections

import (
	"fmt"
	"testing"

	"treedb.dev/internal/columnsemantics"
	"treedb.dev/internal/typedcolumn"
)

func TestAutoCodecLogicalActivation(t *testing.T) {
	const totalRows = 8192

	fields := []TypedStorageField{
		{
			Name:      "run_i64",
			Path:      "run_i64",
			Owner:     TypedStorageOwnerColumnPart,
			ValueType: ColumnStoreValueInt64,
		},
		{
			Name:               "dec_f32",
			Path:               "dec_f32",
			Owner:              TypedStorageOwnerColumnPart,
			ValueType:          ColumnStoreValueFloat32,
			FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian,
		},
		{
			Name:               "dec_f64",
			Path:               "dec_f64",
			Owner:              TypedStorageOwnerColumnPart,
			ValueType:          ColumnStoreValueDouble,
			FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian,
		},
		{
			Name:       "skew_str",
			Path:       "skew_str",
			Owner:      TypedStorageOwnerColumnPart,
			ValueType:  ColumnStoreValueString,
			Dictionary: true,
		},
		{
			Name:      "null_i64",
			Path:      "null_i64",
			Owner:     TypedStorageOwnerColumnPart,
			ValueType: ColumnStoreValueInt64,
			Nullable:  true,
		},
		{
			Name:       "null_str",
			Path:       "null_str",
			Owner:      TypedStorageOwnerColumnPart,
			ValueType:  ColumnStoreValueString,
			Dictionary: true,
			Nullable:   true,
		},
		{
			Name:               "fixed_i64",
			Path:               "fixed_i64",
			Owner:              TypedStorageOwnerColumnPart,
			ValueType:          ColumnStoreValueInt64,
			FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian,
		},
	}

	rows := make([]typedColumnAdapterRow, totalRows)
	wantRunI64 := make([]int64, totalRows)
	wantDecF32 := make([]float32, totalRows)
	wantDecF64 := make([]float64, totalRows)
	wantSkewStr := make([]string, totalRows)
	wantNullI64 := make([]columnDeclaredValue, totalRows)
	wantNullStr := make([]columnDeclaredValue, totalRows)
	wantFixedI64 := make([]int64, totalRows)

	var hotStrings [16]string
	for k := range hotStrings {
		hotStrings[k] = fmt.Sprintf("00_hot_%02d", k)
	}
	rngState := uint64(0x9e3779b97f4a7c15)
	nextRand := func() uint64 {
		rngState ^= rngState << 13
		rngState ^= rngState >> 7
		rngState ^= rngState << 17
		return rngState
	}
	rareSeq := 0
	for i := 0; i < totalRows; i++ {
		// 98%+ repeated runs (run length 256).
		runVal := int64((i / 256) * 1000)
		// 2-decimal-place float32 & float64 values ideal for ALP inside EncodingPCO.
		f32Val := float32(1000+(i*7)%400) / 100.0
		f64Val := float64(10000+(i*13)%800) / 100.0
		// Skewed low-cardinality strings: 95% pseudo-random hot codes (0..15) and ~5% distinct rare strings (>256 cardinality -> 2-byte baseline).
		var sVal string
		r := nextRand()
		if r%100 < 95 {
			sVal = hotStrings[(r>>8)%uint64(len(hotStrings))]
		} else {
			sVal = fmt.Sprintf("zz_rare_%04d", rareSeq)
			rareSeq++
		}
		var nI64 columnDeclaredValue
		if i%5 == 0 {
			nI64 = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
		} else {
			nI64 = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 3)}
		}
		var nStr columnDeclaredValue
		if i%7 == 0 {
			nStr = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
		} else {
			nStr = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: hotStrings[i%len(hotStrings)]}
		}
		fixedVal := int64(i * 11)

		wantRunI64[i] = runVal
		wantDecF32[i] = f32Val
		wantDecF64[i] = f64Val
		wantSkewStr[i] = sVal
		wantNullI64[i] = nI64
		wantNullStr[i] = nStr
		wantFixedI64[i] = fixedVal

		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"run_i64":   {Type: ColumnStoreValueInt64, Present: true, Int64: runVal},
				"dec_f32":   {Type: ColumnStoreValueFloat32, Present: true, Float32: f32Val},
				"dec_f64":   {Type: ColumnStoreValueDouble, Present: true, Double: f64Val},
				"skew_str":  {Type: ColumnStoreValueString, Present: true, String: sVal},
				"null_i64":  nI64,
				"null_str":  nStr,
				"fixed_i64": {Type: ColumnStoreValueInt64, Present: true, Int64: fixedVal},
			},
		}
	}

	opts := typedColumnAdapterOptions{
		PartID:         1,
		SchemaVersion:  1,
		RowsPerGranule: 2048,
		Fields:         fields,
		AutoCodec:      true,
	}
	part, err := buildTypedColumnAdapterPart(opts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}

	// Assert winning logical encodings on eligible columns and non-override on ineligible columns.
	wantEncodings := map[string]typedcolumn.Encoding{
		"run_i64":   typedcolumn.EncodingInt64RLE,
		"dec_f32":   typedcolumn.EncodingPCO,
		"dec_f64":   typedcolumn.EncodingPCO,
		"skew_str":  typedcolumn.EncodingUint32PFOR,
		"null_i64":  typedcolumn.EncodingNullableInt64,
		"null_str":  typedcolumn.EncodingNullableInt64,
		"fixed_i64": typedcolumn.EncodingRawInt64,
	}
	for name, wantEnc := range wantEncodings {
		partCol, ok := part.Part.Columns[name]
		if !ok {
			t.Fatalf("missing column %q in built part", name)
		}
		if partCol.Definition.Encoding != wantEnc {
			t.Fatalf("part column %q encoding=%s want %s", name, partCol.Definition.Encoding, wantEnc)
		}
		adapterCol, ok := part.columnByName(name)
		if !ok {
			t.Fatalf("missing adapter column %q", name)
		}
		if adapterCol.Definition.Encoding != wantEnc {
			t.Fatalf("adapter column %q synced encoding=%s want %s", name, adapterCol.Definition.Encoding, wantEnc)
		}
	}

	// 1. Scan round-trip verification.
	t.Run("scan", func(t *testing.T) {
		gotRunI64, err := part.scanColumnValues("run_i64")
		if err != nil {
			t.Fatalf("scanColumnValues(run_i64): %v", err)
		}
		gotDecF32, err := part.scanColumnValues("dec_f32")
		if err != nil {
			t.Fatalf("scanColumnValues(dec_f32): %v", err)
		}
		gotDecF64, err := part.scanColumnValues("dec_f64")
		if err != nil {
			t.Fatalf("scanColumnValues(dec_f64): %v", err)
		}
		gotSkewStr, err := part.scanColumnValues("skew_str")
		if err != nil {
			t.Fatalf("scanColumnValues(skew_str): %v", err)
		}
		gotNullI64, err := part.scanColumnValues("null_i64")
		if err != nil {
			t.Fatalf("scanColumnValues(null_i64): %v", err)
		}
		gotNullStr, err := part.scanColumnValues("null_str")
		if err != nil {
			t.Fatalf("scanColumnValues(null_str): %v", err)
		}
		gotFixedI64, err := part.scanColumnValues("fixed_i64")
		if err != nil {
			t.Fatalf("scanColumnValues(fixed_i64): %v", err)
		}
		for i := 0; i < totalRows; i++ {
			if gotRunI64[i].Int64 != wantRunI64[i] {
				t.Fatalf("row %d run_i64=%d want %d", i, gotRunI64[i].Int64, wantRunI64[i])
			}
			if gotDecF32[i].Float32 != wantDecF32[i] {
				t.Fatalf("row %d dec_f32=%v want %v", i, gotDecF32[i].Float32, wantDecF32[i])
			}
			if gotDecF64[i].Double != wantDecF64[i] {
				t.Fatalf("row %d dec_f64=%v want %v", i, gotDecF64[i].Double, wantDecF64[i])
			}
			if gotSkewStr[i].String != wantSkewStr[i] {
				t.Fatalf("row %d skew_str=%q want %q", i, gotSkewStr[i].String, wantSkewStr[i])
			}
			if gotNullI64[i].Null != wantNullI64[i].Null || (!wantNullI64[i].Null && gotNullI64[i].Int64 != wantNullI64[i].Int64) {
				t.Fatalf("row %d null_i64=%+v want %+v", i, gotNullI64[i], wantNullI64[i])
			}
			if gotNullStr[i].Null != wantNullStr[i].Null || (!wantNullStr[i].Null && gotNullStr[i].String != wantNullStr[i].String) {
				t.Fatalf("row %d null_str=%+v want %+v", i, gotNullStr[i], wantNullStr[i])
			}
			if gotFixedI64[i].Int64 != wantFixedI64[i] {
				t.Fatalf("row %d fixed_i64=%d want %d", i, gotFixedI64[i].Int64, wantFixedI64[i])
			}
		}
	})

	projNames := []string{"run_i64", "dec_f32", "dec_f64", "skew_str", "null_i64", "null_str", "fixed_i64"}

	// 2. Projected decode round-trip verification.
	t.Run("projected_decode", func(t *testing.T) {
		batch := &ProjectedColumnBatch{
			Rows:    totalRows,
			Columns: make([]ProjectedColumnSlice, len(projNames)),
		}
		scanDst := make(map[string][]int64, len(projNames))
		var scanColNames []string
		_, _, err := typedColumnAdapterDecodeProjectedBatchWithMaskOptionsAndSkip(
			part, projNames, fields, nil, scanDst, &scanColNames, nil, batch, false, false, false, false,
		)
		if err != nil {
			t.Fatalf("typedColumnAdapterDecodeProjectedBatchWithMaskOptionsAndSkip: %v", err)
		}
		for i := 0; i < totalRows; i++ {
			if batch.Columns[0].Int64s[i] != wantRunI64[i] {
				t.Fatalf("row %d projected run_i64=%d want %d", i, batch.Columns[0].Int64s[i], wantRunI64[i])
			}
			if batch.Columns[1].Float64s[i] != float64(wantDecF32[i]) {
				t.Fatalf("row %d projected dec_f32=%v want %v", i, batch.Columns[1].Float64s[i], float64(wantDecF32[i]))
			}
			if batch.Columns[2].Float64s[i] != wantDecF64[i] {
				t.Fatalf("row %d projected dec_f64=%v want %v", i, batch.Columns[2].Float64s[i], wantDecF64[i])
			}
			gotCode := batch.Columns[3].DictCodes[i]
			gotStr := batch.Columns[3].Dict[gotCode]
			if gotStr != wantSkewStr[i] {
				t.Fatalf("row %d projected skew_str=%q want %q", i, gotStr, wantSkewStr[i])
			}
			if batch.Columns[6].Int64s[i] != wantFixedI64[i] {
				t.Fatalf("row %d projected fixed_i64=%d want %d", i, batch.Columns[6].Int64s[i], wantFixedI64[i])
			}
		}
	})

	// 3. Row fetch round-trip & cacheability verification across multiple blocks.
	t.Run("row_fetch", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			field TypedStorageField
		}{
			{name: "dec_f32", field: fields[1]},
			{name: "dec_f64", field: fields[2]},
		} {
			if !isBlockCacheableRowFetchColumn(part, tc.name, tc.field) {
				t.Fatalf("isBlockCacheableRowFetchColumn(%q) = false, want true for native EncodingPCO float", tc.name)
			}
		}
		sortedRows := []int{0, 1, 15, 16, 255, 256, 2047, 2048, 4096, 6144, totalRows - 1}
		scanDst := make(map[string][]int64, len(projNames))
		var scanColNames []string
		cols, _, err := decodeTypedColumnSelectedRows(
			part, projNames, fields, sortedRows, scanDst, &scanColNames, func(int64) error { return nil },
		)
		if err != nil {
			t.Fatalf("decodeTypedColumnSelectedRows: %v", err)
		}
		for k, r := range sortedRows {
			if cols[0].Int64s[k] != wantRunI64[r] {
				t.Fatalf("row %d fetch run_i64=%d want %d", r, cols[0].Int64s[k], wantRunI64[r])
			}
			if cols[1].Float64s[k] != float64(wantDecF32[r]) {
				t.Fatalf("row %d fetch dec_f32=%v want %v", r, cols[1].Float64s[k], float64(wantDecF32[r]))
			}
			if cols[2].Float64s[k] != wantDecF64[r] {
				t.Fatalf("row %d fetch dec_f64=%v want %v", r, cols[2].Float64s[k], wantDecF64[r])
			}
			if cols[3].Strings[k] != wantSkewStr[r] {
				t.Fatalf("row %d fetch skew_str=%q want %q", r, cols[3].Strings[k], wantSkewStr[r])
			}
			if cols[6].Int64s[k] != wantFixedI64[r] {
				t.Fatalf("row %d fetch fixed_i64=%d want %d", r, cols[6].Int64s[k], wantFixedI64[r])
			}
		}
	})

	// 4. Granule cache & part-column cache round-trip verification for native EncodingPCO floats.
	t.Run("granule_cache", func(t *testing.T) {
		cache := newColumnBlockCache(32 << 20)
		var scratch typedColumnProjectedBatchScratch
		partKey := columnBlockPartKey{rootDir: "/tmp", namespace: "ns", fileID: 1, offset: 0, length: 1, verifiedChecksum: 1}
		compactPart := cache.internPartKey(partKey)
		partHash := hashColumnBlockPartPrefix(compactPart)

		for _, tc := range []struct {
			name  string
			field TypedStorageField
		}{
			{name: "dec_f32", field: fields[1]},
			{name: "dec_f64", field: fields[2]},
		} {
			col, ok := part.columnByName(tc.name)
			if !ok {
				t.Fatalf("missing column %q", tc.name)
			}
			partCol := part.Part.Columns[tc.name]
			if !typedColumnAdapterCanCacheColumnGranules(tc.field, &col, partCol) {
				t.Fatalf("typedColumnAdapterCanCacheColumnGranules(%q) = false, want true", tc.name)
			}
			keepBlock := make([]bool, len(partCol.Blocks))
			for bi := range keepBlock {
				keepBlock[bi] = true
			}
			pruned, _, _, _ := typedColumnAdapterCanPruneBlocksForProjectedScanWithSkip(
				part, []string{tc.name}, []TypedStorageField{tc.field}, nil, keepBlock, true, false,
			)
			if !pruned {
				t.Fatalf("typedColumnAdapterCanPruneBlocksForProjectedScanWithSkip(%q) = false, want true", tc.name)
			}

			colID := cache.internCol(tc.name)
			for bi := range partCol.Blocks {
				blk := &partCol.Blocks[bi]
				gKey := columnBlockCompactKey{
					part:       compactPart,
					colID:      colID,
					granuleIdx: int32(bi),
					kind:       columnBlockCacheKindGranule,
				}
				entry, err := typedColumnAdapterDecodeGranuleMiss(part, cache, gKey, &col, &partCol, bi, blk, &scratch)
				if err != nil {
					t.Fatalf("typedColumnAdapterDecodeGranuleMiss(%q, block %d): %v", tc.name, bi, err)
				}
				if entry == nil || entry.rows != blk.Descriptor.RowCount {
					t.Fatalf("typedColumnAdapterDecodeGranuleMiss(%q, block %d) entry=%v", tc.name, bi, entry)
				}
				for j := 0; j < blk.Descriptor.RowCount; j++ {
					row := blk.Descriptor.FirstRow + j
					want := wantDecF64[row]
					if tc.name == "dec_f32" {
						want = float64(wantDecF32[row])
					}
					if entry.float64s[j] != want {
						t.Fatalf("granule cache %q row %d = %v want %v", tc.name, row, entry.float64s[j], want)
					}
				}
			}

			partEntry, err := typedColumnAdapterDecodePartColMiss(part, cache, partHash, compactPart, colID, &col, &partCol, totalRows, &scratch)
			if err != nil {
				t.Fatalf("typedColumnAdapterDecodePartColMiss(%q): %v", tc.name, err)
			}
			if partEntry == nil || partEntry.rows != totalRows {
				t.Fatalf("typedColumnAdapterDecodePartColMiss(%q) entry=%v", tc.name, partEntry)
			}
			for r := 0; r < totalRows; r++ {
				want := wantDecF64[r]
				if tc.name == "dec_f32" {
					want = float64(wantDecF32[r])
				}
				if partEntry.float64s[r] != want {
					t.Fatalf("part-col cache %q row %d = %v want %v", tc.name, r, partEntry.float64s[r], want)
				}
			}
		}
	})

	// 5. Compaction merge decoder round-trip verification.
	t.Run("compaction_merge_decode", func(t *testing.T) {
		var buf globalSortTypedPartBuffer
		if err := buf.decodeFromPart(part); err != nil {
			t.Fatalf("globalSortTypedPartBuffer.decodeFromPart: %v", err)
		}
		var val columnDeclaredValue
		for i := 0; i < totalRows; i++ {
			if err := buf.writeValueAt(0, i, &val); err != nil {
				t.Fatalf("buf.writeValueAt(run_i64, %d): %v", i, err)
			}
			if val.Int64 != wantRunI64[i] {
				t.Fatalf("merge row %d run_i64=%d want %d", i, val.Int64, wantRunI64[i])
			}
			if err := buf.writeValueAt(1, i, &val); err != nil {
				t.Fatalf("buf.writeValueAt(dec_f32, %d): %v", i, err)
			}
			if val.Float32 != wantDecF32[i] {
				t.Fatalf("merge row %d dec_f32=%v want %v", i, val.Float32, wantDecF32[i])
			}
			if err := buf.writeValueAt(2, i, &val); err != nil {
				t.Fatalf("buf.writeValueAt(dec_f64, %d): %v", i, err)
			}
			if val.Double != wantDecF64[i] {
				t.Fatalf("merge row %d dec_f64=%v want %v", i, val.Double, wantDecF64[i])
			}
			if err := buf.writeValueAt(3, i, &val); err != nil {
				t.Fatalf("buf.writeValueAt(skew_str, %d): %v", i, err)
			}
			if val.String != wantSkewStr[i] {
				t.Fatalf("merge row %d skew_str=%q want %q", i, val.String, wantSkewStr[i])
			}
		}
	})

	// 6. Explicit Int64EncodingSet must NOT be overridden by AutoCodec.
	t.Run("explicit_int64_encoding_set", func(t *testing.T) {
		explicitOpts := typedColumnAdapterOptions{
			PartID:           2,
			SchemaVersion:    1,
			RowsPerGranule:   2048,
			Fields:           []TypedStorageField{{Name: "run_i64", Path: "run_i64", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64}},
			AutoCodec:        true,
			Int64Encoding:    typedcolumn.EncodingDeltaVarint,
			Int64EncodingSet: true,
		}
		explicitRows := make([]typedColumnAdapterRow, totalRows)
		for i := 0; i < totalRows; i++ {
			explicitRows[i] = typedColumnAdapterRow{
				PrimaryID: int64(i),
				Values:    map[string]columnDeclaredValue{"run_i64": {Type: ColumnStoreValueInt64, Present: true, Int64: wantRunI64[i]}},
			}
		}
		explicitPart, err := buildTypedColumnAdapterPart(explicitOpts, explicitRows)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart(explicit): %v", err)
		}
		gotEnc := explicitPart.Part.Columns["run_i64"].Definition.Encoding
		if gotEnc != typedcolumn.EncodingDeltaVarint {
			t.Fatalf("explicit Int64EncodingSet column encoding=%s want %s", gotEnc, typedcolumn.EncodingDeltaVarint)
		}
	})
}

func TestAutoCodecHeterogeneousInt64ImageRoundTrip(t *testing.T) {
	const blockRows = 2048
	const totalRows = blockRows * 2
	fields := []TypedStorageField{
		{Name: "mixed_i64", Path: "mixed_i64", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64},
	}

	for _, reverseOrder := range []bool{false, true} {
		name := "rle_then_random"
		if reverseOrder {
			name = "random_then_rle"
		}
		t.Run(name, func(t *testing.T) {
			want := make([]int64, totalRows)
			rows := make([]typedColumnAdapterRow, totalRows)
			rng := uint64(0x9e3779b97f4a7c15)
			for i := 0; i < totalRows; i++ {
				inRunBlock := i < blockRows
				if reverseOrder {
					inRunBlock = i >= blockRows
				}
				var v int64
				if inRunBlock {
					v = int64(((i % blockRows) / 512) * 100)
				} else {
					rng ^= rng << 13
					rng ^= rng >> 7
					rng ^= rng << 17
					v = int64(rng)
				}
				want[i] = v
				rows[i] = typedColumnAdapterRow{
					PrimaryID: int64(i),
					Values:    map[string]columnDeclaredValue{"mixed_i64": {Type: ColumnStoreValueInt64, Present: true, Int64: v}},
				}
			}
			opts := typedColumnAdapterOptions{
				PartID:         3,
				SchemaVersion:  1,
				RowsPerGranule: blockRows,
				Fields:         fields,
				AutoCodec:      true,
			}
			part, err := buildTypedColumnAdapterPart(opts, rows)
			if err != nil {
				t.Fatalf("buildTypedColumnAdapterPart: %v", err)
			}
			col := part.Part.Columns["mixed_i64"]
			if len(col.Blocks) != 2 {
				t.Fatalf("expected 2 blocks, got %d", len(col.Blocks))
			}
			rleIdx, randIdx := 0, 1
			if reverseOrder {
				rleIdx, randIdx = 1, 0
			}
			if col.Blocks[rleIdx].Descriptor.Encoding != typedcolumn.EncodingInt64RLE {
				t.Fatalf("block %d encoding=%s want %s", rleIdx, col.Blocks[rleIdx].Descriptor.Encoding, typedcolumn.EncodingInt64RLE)
			}
			if col.Blocks[randIdx].Descriptor.Encoding == typedcolumn.EncodingInt64RLE {
				t.Fatalf("expected heterogeneous block %d encoding, got %s for both blocks", randIdx, col.Blocks[randIdx].Descriptor.Encoding)
			}

			// Round-trip through persisted image serialization, layout certification,
			// prepared aggregate validation, and scan decode.
			img, err := part.buildImage()
			if err != nil {
				t.Fatalf("part.buildImage: %v", err)
			}
			parsedImage, err := typedcolumn.ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			cert, err := typedcolumn.CertifyColumnPartLayoutContractFromImage(parsedImage)
			if err != nil {
				t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
			}
			certCol, ok := cert.Column("mixed_i64")
			if !ok {
				t.Fatalf("missing certified column mixed_i64")
			}
			if certCol.DirectViewCertified {
				t.Fatalf("expected DirectViewCertified=false on heterogeneous blocks")
			}
			if !certCol.StreamingCertified {
				t.Fatalf("expected StreamingCertified=true on heterogeneous int64 blocks (block0=%s block1=%s)", col.Blocks[0].Descriptor.Encoding, col.Blocks[1].Descriptor.Encoding)
			}

			decoded, err := typedColumnAdapterPartFromBytes(opts, img.Bytes)
			if err != nil {
				t.Fatalf("typedColumnAdapterPartFromBytes: %v", err)
			}
			adapterCol, ok := decoded.columnByName("mixed_i64")
			if !ok {
				t.Fatalf("missing adapter column mixed_i64")
			}
			readRange := func(offset int, length int, _ bool) ([]byte, error) {
				if offset < 0 || length < 0 || offset+length > len(img.Bytes) {
					return nil, fmt.Errorf("out of range read offset=%d length=%d total=%d", offset, length, len(img.Bytes))
				}
				return img.Bytes[offset : offset+length], nil
			}
			blockSelection := func(_ typedcolumn.EncodedGranule, rows int) (typedcolumn.RowSelection, bool, error) {
				sel, err := typedcolumn.NewAllRowSelection(rows)
				return sel, false, err
			}
			ref := ColumnAssetRef{Generation: 1, PartID: 3, Length: int64(len(img.Bytes))}
			requests := []typedColumnPreparedColumnRequest{{
				Field:     fields[0],
				Operation: columnsemantics.OpSum,
			}}
			prepState, partDiag, err := typedColumnPreparePartStateFromRangesWithOptions(
				ref, ref, totalRows, totalRows, fields, 1, requests, readRange, blockSelection, typedColumnPreparePartStateOptions{},
			)
			if err != nil {
				t.Fatalf("typedColumnPreparePartStateFromRangesWithOptions: %v", err)
			}
			if partDiag.Fallback {
				t.Fatalf("unexpected prepared-state fallback: %s", partDiag.FallbackReason)
			}
			if err := validateTypedColumnPreparedInt64AggregatePart(prepState, adapterCol); err != nil {
				t.Fatalf("validateTypedColumnPreparedInt64AggregatePart: %v", err)
			}

			got, err := decoded.scanColumnValues("mixed_i64")
			if err != nil {
				t.Fatalf("decoded.scanColumnValues: %v", err)
			}
			if len(got) != totalRows {
				t.Fatalf("decoded rows=%d want %d", len(got), totalRows)
			}
			for i := 0; i < totalRows; i++ {
				if got[i].Int64 != want[i] {
					t.Fatalf("row %d mixed_i64=%d want %d", i, got[i].Int64, want[i])
				}
			}
		})
	}
}
