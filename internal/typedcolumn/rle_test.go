package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestInt64RLEEnumAndMaxBytes(t *testing.T) {
	if EncodingInt64RLE <= EncodingRowLocatorCompact {
		t.Fatalf("EncodingInt64RLE=%d must be appended after EncodingRowLocatorCompact=%d", EncodingInt64RLE, EncodingRowLocatorCompact)
	}
	if got := EncodingInt64RLE.String(); got != "int64_rle" {
		t.Fatalf("EncodingInt64RLE.String()=%q want %q", got, "int64_rle")
	}
	for _, rows := range []int{0, 1, 17, 8192, maxGranuleDecodeRows} {
		want := 1 + 10 + rows*10 + rows*5
		got, err := maxInt64RLERawBytesChecked(rows)
		if err != nil {
			t.Fatalf("maxInt64RLERawBytesChecked(%d): %v", rows, err)
		}
		if got != want {
			t.Fatalf("maxInt64RLERawBytesChecked(%d)=%d want %d", rows, got, want)
		}
		if g := maxGranuleRawPayloadBytes(EncodingInt64RLE, rows); g != want {
			t.Fatalf("maxGranuleRawPayloadBytes(%d)=%d want %d", rows, g, want)
		}
	}
	if _, err := maxInt64RLERawBytesChecked(-1); err == nil {
		t.Fatal("expected error for negative rows")
	}
	if _, err := maxInt64RLERawBytesChecked(maxGranuleDecodeRows + 1); err == nil {
		t.Fatal("expected error for rows > maxGranuleDecodeRows")
	}
	if g := maxGranuleRawPayloadBytes(EncodingInt64RLE, maxGranuleDecodeRows+1); g != -1 {
		t.Fatalf("maxGranuleRawPayloadBytes(over cap)=%d want -1", g)
	}
	if g := maxGranuleRawPayloadBytes(EncodingInt64RLE, -5); g != -1 {
		t.Fatalf("maxGranuleRawPayloadBytes(negative)=%d want -1", g)
	}
	if _, err := maxDecodedBlockRawBytes(ColumnTypeInt64, 0, 0, 0, EncodingInt64RLE, maxGranuleDecodeRows+1); err == nil {
		t.Fatal("expected maxDecodedBlockRawBytes error for rows > maxGranuleDecodeRows")
	}
	// Overflow-safe check for huge rows.
	if _, err := maxDecodedBlockRawBytes(ColumnTypeInt64, 0, 0, 0, EncodingInt64RLE, math.MaxInt); err == nil {
		t.Fatal("expected maxDecodedBlockRawBytes error for math.MaxInt rows")
	}
}

func TestInt64RLERoundTripAndCompressions(t *testing.T) {
	// Direct 0-row payload round-trip.
	emptyRaw := encodeInt64RLE(nil, nil)
	if !slices.Equal(emptyRaw, []byte{int64RLEVersion, 0}) {
		t.Fatalf("0-row wire bytes=%v want [1 0]", emptyRaw)
	}
	emptyDecoded, err := decodeInt64RLE(nil, emptyRaw, 0)
	if err != nil || len(emptyDecoded) != 0 {
		t.Fatalf("decodeInt64RLE(0)=(len=%d,err=%v) want (0,nil)", len(emptyDecoded), err)
	}
	if cnt, sum, err := countSumInt64RLE(emptyRaw, 0); err != nil || cnt != 0 || sum != 0 {
		t.Fatalf("countSumInt64RLE(0)=(%d,%d,%v) want (0,0,nil)", cnt, sum, err)
	}
	if mask, cnt, err := filterRangeInt64RLE([]byte{0xff}, emptyRaw, 0, -10, 10); err != nil || cnt != 0 || len(mask) != 0 {
		t.Fatalf("filterRangeInt64RLE(0)=(len=%d,cnt=%d,err=%v) want (0,0,nil)", len(mask), cnt, err)
	}
	if _, err := decodeInt64RLEAt(emptyRaw, 0, 0); err == nil {
		t.Fatal("expected decodeInt64RLEAt error for 0-row granule")
	}
	// GranuleBuilder rejects empty granule consistently with other encodings.
	emptyBuilder := NewGranuleBuilder(Config{Encoding: EncodingInt64RLE, Compression: CompressionNone})
	if _, err := emptyBuilder.BuildInt64(nil); err == nil {
		t.Fatal("expected BuildInt64 error for empty granule")
	}

	cases := []struct {
		name   string
		values []int64
	}{
		{name: "single_zero", values: []int64{0}},
		{name: "single_min", values: []int64{math.MinInt64}},
		{name: "single_max", values: []int64{math.MaxInt64}},
		{
			name: "constant_run",
			values: func() []int64 {
				v := make([]int64, 8192)
				for i := range v {
					v[i] = 42_000
				}
				return v
			}(),
		},
		{
			name: "alternating_runs",
			values: func() []int64 {
				v := make([]int64, 257)
				for i := range v {
					if i%2 == 0 {
						v[i] = -7
					} else {
						v[i] = 19
					}
				}
				return v
			}(),
		},
		{
			name: "mixed_run_lengths_and_extremes",
			values: func() []int64 {
				var v []int64
				specs := []struct {
					val int64
					n   int
				}{
					{math.MinInt64, 1},
					{math.MaxInt64, 3},
					{0, 17},
					{-1, 1},
					{1, 128},
					{213, 511},
					{-987654321012345, 7},
					{math.MinInt64 + 1, 2},
					{math.MaxInt64 - 1, 9},
				}
				for _, s := range specs {
					for i := 0; i < s.n; i++ {
						v = append(v, s.val)
					}
				}
				return v
			}(),
		},
		{
			name: "all_distinct",
			values: func() []int64 {
				v := make([]int64, 300)
				for i := range v {
					v[i] = int64(i*3 - 150)
				}
				return v
			}(),
		},
	}

	compressions := []Compression{
		CompressionNone,
		CompressionSnappy,
		CompressionLZ4,
		CompressionZSTD,
		CompressionMinLZ,
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, comp := range compressions {
				t.Run(comp.String(), func(t *testing.T) {
					builder := NewGranuleBuilder(Config{Encoding: EncodingInt64RLE, Compression: comp})
					g, err := builder.BuildInt64(tc.values)
					if err != nil {
						t.Fatalf("BuildInt64: %v", err)
					}
					if g.Encoding != EncodingInt64RLE {
						t.Fatalf("encoding=%s want %s", g.Encoding, EncodingInt64RLE)
					}
					if g.RawBytes > maxGranuleRawPayloadBytes(EncodingInt64RLE, len(tc.values)) {
						t.Fatalf("RawBytes=%d exceeds max=%d", g.RawBytes, maxGranuleRawPayloadBytes(EncodingInt64RLE, len(tc.values)))
					}
					var reader GranuleReader
					got, err := reader.DecodeInt64(g)
					if err != nil {
						t.Fatalf("DecodeInt64: %v", err)
					}
					if !slices.Equal(got, tc.values) {
						t.Fatalf("DecodeInt64 mismatch")
					}
					cur, err := reader.Int64Cursor(g)
					if err != nil {
						t.Fatalf("Int64Cursor: %v", err)
					}
					for i, want := range tc.values {
						v, err := cur.Next()
						if err != nil {
							t.Fatalf("cursor.Next(%d): %v", i, err)
						}
						if v != want {
							t.Fatalf("cursor.Next(%d)=%d want %d", i, v, want)
						}
					}
					if err := cur.Finish(); err != nil {
						t.Fatalf("cursor.Finish: %v", err)
					}
					// Point decode parity at every index.
					for i, want := range tc.values {
						v, err := reader.DecodeInt64At(g, i)
						if err != nil {
							t.Fatalf("DecodeInt64At(%d): %v", i, err)
						}
						if v != want {
							t.Fatalf("DecodeInt64At(%d)=%d want %d", i, v, want)
						}
					}
					if _, err := reader.DecodeInt64At(g, -1); err == nil {
						t.Fatal("expected error for row=-1")
					}
					if _, err := reader.DecodeInt64At(g, len(tc.values)); err == nil {
						t.Fatal("expected error for row=rows")
					}
				})
			}
		})
	}
}

func TestInt64RLEFailClosedCorruptInputs(t *testing.T) {
	makePayload := func(runCount uint64, vals []int64, lens []uint64) []byte {
		var b []byte
		b = append(b, int64RLEVersion)
		b = binary.AppendUvarint(b, runCount)
		for _, v := range vals {
			b = appendZigzagVarint(b, v)
		}
		for _, l := range lens {
			b = binary.AppendUvarint(b, l)
		}
		return b
	}

	valid := makePayload(3, []int64{10, -20, 30}, []uint64{2, 3, 1})
	badCases := []struct {
		name string
		raw  []byte
		rows int
	}{
		{name: "empty_payload_nonzero_rows", raw: nil, rows: 1},
		{name: "empty_payload_zero_rows", raw: nil, rows: 0},
		{name: "bad_version_0", raw: []byte{0, 0}, rows: 0},
		{name: "bad_version_3", raw: append([]byte{3}, valid[1:]...), rows: 6},
		{name: "truncated_run_count", raw: []byte{1, 0x80}, rows: 1},
		{name: "overflow_run_count", raw: []byte{1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, rows: 1},
		{name: "run_count_zero_with_rows_gt_0", raw: []byte{1, 0}, rows: 4},
		{name: "run_count_nonzero_with_rows_0", raw: makePayload(1, []int64{1}, []uint64{0}), rows: 0},
		{name: "trailing_bytes_rows_0", raw: []byte{1, 0, 0xff}, rows: 0},
		{name: "run_count_exceeds_rows", raw: makePayload(4, []int64{1, 2, 3, 4}, []uint64{1, 1, 1, 1}), rows: 3},
		{name: "zero_length_first_run", raw: makePayload(2, []int64{1, 2}, []uint64{0, 5}), rows: 5},
		{name: "zero_length_middle_run", raw: makePayload(3, []int64{1, 2, 3}, []uint64{2, 0, 3}), rows: 5},
		{name: "zero_length_last_run", raw: makePayload(2, []int64{1, 2}, []uint64{5, 0}), rows: 5},
		{name: "sum_overflow_uint64", raw: makePayload(2, []int64{1, 2}, []uint64{math.MaxUint64, 2}), rows: 10},
		{name: "sum_exceeds_rows", raw: makePayload(2, []int64{1, 2}, []uint64{3, 4}), rows: 6},
		{name: "sum_less_than_rows", raw: makePayload(2, []int64{1, 2}, []uint64{2, 3}), rows: 6},
		{name: "truncated_value_varint", raw: []byte{1, 2, 0x80, 0x01, 0x01}, rows: 2},
		{name: "truncated_length_varint", raw: []byte{1, 1, 0x02, 0x80}, rows: 2},
		{name: "overflow_length_varint", raw: []byte{1, 1, 0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, rows: 2},
		{name: "trailing_bytes_rows_gt_0", raw: append(slices.Clone(valid), 0x00), rows: 6},
		{name: "rows_negative", raw: valid, rows: -1},
		{name: "rows_over_cap", raw: valid, rows: maxGranuleDecodeRows + 1},
		{name: "missing_lengths_section", raw: []byte{1, 2, 0, 2}, rows: 2},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeInt64RLE(nil, tc.raw, tc.rows); err == nil {
				t.Fatalf("decodeInt64RLE accepted invalid input")
			}
			if _, _, err := countSumInt64RLE(tc.raw, tc.rows); err == nil {
				t.Fatalf("countSumInt64RLE accepted invalid input")
			}
			if _, err := countRangeInt64RLE(tc.raw, tc.rows, math.MinInt64, math.MaxInt64); err == nil {
				t.Fatalf("countRangeInt64RLE accepted invalid input")
			}
			if _, _, err := filterRangeInt64RLE(nil, tc.raw, tc.rows, math.MinInt64, math.MaxInt64); err == nil {
				t.Fatalf("filterRangeInt64RLE accepted invalid input")
			}
			// Also ensure empty range still fails closed on corrupt input.
			if _, _, err := filterRangeInt64RLE(nil, tc.raw, tc.rows, 10, 5); err == nil {
				t.Fatalf("filterRangeInt64RLE (empty range) accepted invalid input")
			}
			if tc.rows > 0 {
				if _, err := decodeInt64RLEAt(tc.raw, tc.rows, 0); err == nil {
					t.Fatalf("decodeInt64RLEAt(0) accepted invalid input")
				}
			}
			// Cursor path must also reject every invalid payload.
			var reader GranuleReader
			g := EncodedGranule{
				Rows:        tc.rows,
				Encoding:    EncodingInt64RLE,
				Compression: CompressionNone,
				RawBytes:    len(tc.raw),
				StoredBytes: len(tc.raw),
				PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(tc.raw)},
				Payload:     tc.raw,
			}
			cur, err := reader.Int64Cursor(g)
			if err == nil {
				for i := 0; i < tc.rows; i++ {
					if _, err = cur.Next(); err != nil {
						break
					}
				}
				if err == nil {
					err = cur.Finish()
				}
			}
			if err == nil {
				t.Fatalf("Int64Cursor accepted invalid input")
			}
		})
	}
}

func TestInt64RLECountSumAndOverflowParity(t *testing.T) {
	cases := []struct {
		name      string
		values    []int64
		wantErr   bool
		wantValue int64
	}{
		{
			name:      "mixed_runs",
			values:    []int64{10, 10, 10, -5, -5, 0, 0, 0, 0, 77},
			wantValue: 97,
		},
		{
			name:      "single_min_int64",
			values:    []int64{math.MinInt64},
			wantValue: math.MinInt64,
		},
		{
			name:      "single_max_int64",
			values:    []int64{math.MaxInt64},
			wantValue: math.MaxInt64,
		},
		{
			name:      "max_plus_min",
			values:    []int64{math.MaxInt64, math.MinInt64},
			wantValue: -1,
		},
		{
			name:      "min_plus_max_twice",
			values:    []int64{math.MinInt64, math.MaxInt64, math.MaxInt64},
			wantValue: math.MaxInt64 - 1,
		},
		{
			name:    "max_twice_overflow",
			values:  []int64{math.MaxInt64, math.MaxInt64},
			wantErr: true,
		},
		{
			name:    "min_twice_overflow",
			values:  []int64{math.MinInt64, math.MinInt64},
			wantErr: true,
		},
		{
			name:    "max_plus_min_twice_overflow",
			values:  []int64{math.MaxInt64, math.MinInt64, math.MinInt64},
			wantErr: true,
		},
		{
			name:    "intermediate_overflow_then_negative",
			values:  []int64{5_000_000_000_000_000_000, 5_000_000_000_000_000_000, -5_000_000_000_000_000_000},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := encodeInt64RLE(nil, tc.values)
			// Compare against scalar checked oracle.
			var oracleSum int64
			var oracleErr error
			for _, v := range tc.values {
				if err := addCountSumInt64(&oracleSum, v); err != nil {
					oracleErr = err
					break
				}
			}
			if (oracleErr != nil) != tc.wantErr {
				t.Fatalf("oracle err=%v wantErr=%v", oracleErr, tc.wantErr)
			}

			cnt, sum, err := countSumInt64RLE(raw, len(tc.values))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected overflow error, got cnt=%d sum=%d", cnt, sum)
				}
			} else {
				if err != nil {
					t.Fatalf("countSumInt64RLE: %v", err)
				}
				if cnt != len(tc.values) || sum != tc.wantValue || sum != oracleSum {
					t.Fatalf("countSumInt64RLE=(%d,%d) want (%d,%d)", cnt, sum, len(tc.values), tc.wantValue)
				}
			}

			// Verify GranuleReader.CountSumInt64 matches too (both uncompressed and ZSTD).
			for _, comp := range []Compression{CompressionNone, CompressionZSTD} {
				b := NewGranuleBuilder(Config{Encoding: EncodingInt64RLE, Compression: comp})
				g, err := b.BuildInt64(tc.values)
				if err != nil {
					t.Fatalf("BuildInt64(%s): %v", comp, err)
				}
				var r GranuleReader
				gc, gs, gerr := r.CountSumInt64(g)
				if tc.wantErr {
					if gerr == nil {
						t.Fatalf("CountSumInt64(%s) expected overflow error", comp)
					}
				} else if gerr != nil || gc != len(tc.values) || gs != tc.wantValue {
					t.Fatalf("CountSumInt64(%s)=(%d,%d,%v) want (%d,%d,nil)", comp, gc, gs, gerr, len(tc.values), tc.wantValue)
				}
			}
		})
	}
}

func TestInt64RLEFilterRangeParityAndTailZeroing(t *testing.T) {
	// Use non-multiple-of-8 row count (131) spanning multiple partial & full bytes.
	var values []int64
	specs := []struct {
		val int64
		n   int
	}{
		{math.MinInt64, 1},
		{-5, 2},
		{0, 6},
		{10, 1},
		{100, 19},
		{200, 3},
		{50, 7},
		{math.MaxInt64, 2},
		{10, 33},
		{-5, 57},
	}
	for _, s := range specs {
		for i := 0; i < s.n; i++ {
			values = append(values, s.val)
		}
	}
	if len(values)%8 == 0 {
		t.Fatalf("test requires non-multiple-of-8 rows, got %d", len(values))
	}
	raw := encodeInt64RLE(nil, values)
	builder := NewGranuleBuilder(Config{Encoding: EncodingInt64RLE, Compression: CompressionZSTD})
	g, err := builder.BuildInt64(values)
	if err != nil {
		t.Fatalf("BuildInt64: %v", err)
	}
	var reader GranuleReader

	ranges := [][2]int64{
		{10, 5}, // empty range (lo > hi)
		{math.MinInt64, math.MinInt64},
		{math.MaxInt64, math.MaxInt64},
		{math.MinInt64, math.MaxInt64},
		{10, 10},
		{-5, 10},
		{11, 99},
		{100, 200},
		{1000, 2000},
	}
	wantBytes := (len(values) + 7) / 8
	for _, rg := range ranges {
		lo, hi := rg[0], rg[1]
		// Pre-fill dst with 0xff to prove unused tail bits and non-matching bits are cleared.
		dst := make([]byte, wantBytes)
		for i := range dst {
			dst[i] = 0xff
		}
		mask, gotCount, err := filterRangeInt64RLE(dst, raw, len(values), lo, hi)
		if err != nil {
			t.Fatalf("filterRangeInt64RLE([%d,%d]): %v", lo, hi, err)
		}
		if len(mask) != wantBytes {
			t.Fatalf("mask len=%d want %d", len(mask), wantBytes)
		}
		wantCount := 0
		for i, v := range values {
			wantBit := lo <= hi && v >= lo && v <= hi
			if wantBit {
				wantCount++
			}
			gotBit := (mask[i>>3] & (1 << uint(i&7))) != 0
			if gotBit != wantBit {
				t.Fatalf("range [%d,%d] row %d (val=%d): got=%v want=%v", lo, hi, i, v, gotBit, wantBit)
			}
		}
		// Check unused tail bits are strictly zero.
		if rem := uint(len(values) & 7); rem != 0 {
			tailMask := ^byte((1 << rem) - 1)
			if mask[wantBytes-1]&tailMask != 0 {
				t.Fatalf("range [%d,%d] non-zero tail bits: 0x%02x", lo, hi, mask[wantBytes-1])
			}
		}
		if gotCount != wantCount {
			t.Fatalf("filterRangeInt64RLE([%d,%d]) count=%d want %d", lo, hi, gotCount, wantCount)
		}
		rc, err := countRangeInt64RLE(raw, len(values), lo, hi)
		if err != nil || rc != wantCount {
			t.Fatalf("countRangeInt64RLE([%d,%d])=(%d,%v) want (%d,nil)", lo, hi, rc, err, wantCount)
		}
		gc, err := reader.RangeScanCountInt64(g, lo, hi)
		if err != nil || gc != wantCount {
			t.Fatalf("RangeScanCountInt64([%d,%d])=(%d,%v) want (%d,nil)", lo, hi, gc, err, wantCount)
		}
	}
}

func TestInt64RLELayoutContractAndPartRoundTrip(t *testing.T) {
	layout := physicalColumnLayoutForContract("int64", ColumnDefinition{
		Name:        "region_id",
		Type:        ColumnTypeInt64,
		Encoding:    EncodingInt64RLE,
		Compression: CompressionNone,
	})
	if layout.direct {
		t.Fatal("DirectViewCertified must be false for EncodingInt64RLE")
	}
	if !layout.streaming || !layout.stats || !layout.pruning {
		t.Fatalf("unexpected layout certification: %+v", layout)
	}

	enc, err := decodeStatsEncoding(uint16(EncodingInt64RLE))
	if err != nil || enc != EncodingInt64RLE {
		t.Fatalf("decodeStatsEncoding(EncodingInt64RLE)=(%v,%v)", enc, err)
	}

	values := make([]int64, 512)
	for i := range values {
		values[i] = int64(i / 64)
	}
	ids := make([]int64, len(values))
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	part, err := BuildColumnPart(1, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
			{
				Name:        "region_id",
				Type:        ColumnTypeInt64,
				Encoding:    EncodingInt64RLE,
				Compression: CompressionNone,
			},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 128},
	}, Batch{
		Rows: len(values),
		Columns: map[string][]int64{
			"id":        ids,
			"region_id": values,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if part.Descriptor.RowCount != len(values) {
		t.Fatalf("part.Descriptor.RowCount=%d want %d", part.Descriptor.RowCount, len(values))
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{
			"id":        "int64",
			"region_id": "int64",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	encoded, _, err := EncodeTCS1ColumnPartImage(image)
	if err != nil {
		t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
	}
	reopenedImage, _, err := DecodeTCS1ColumnPartImage(encoded)
	if err != nil {
		t.Fatalf("DecodeTCS1ColumnPartImage: %v", err)
	}
	decoded, err := ColumnPartFromImage(reopenedImage)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	col, ok := decoded.Columns["region_id"]
	if !ok {
		t.Fatal("missing region_id column in decoded part")
	}
	if col.Definition.Encoding != EncodingInt64RLE {
		t.Fatalf("decoded encoding=%s want %s", col.Definition.Encoding, EncodingInt64RLE)
	}
	var reader GranuleReader
	var gotVals []int64
	for _, blk := range col.Blocks {
		vals, err := reader.DecodeInt64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64 block: %v", err)
		}
		gotVals = append(gotVals, vals...)
	}
	if !slices.Equal(gotVals, values) {
		t.Fatal("round-tripped part values mismatch")
	}
}

// buildRunHeavyClickBenchLikeGranules generates 64 x 8,192 = 524,288 rows with
// ~98% step=0 runs mimicking ClickBench RegionID/ResolutionWidth/OS columns.
func buildRunHeavyClickBenchLikeGranules() [][]int64 {
	const numGranules = 64
	const rowsPerGranule = 8192
	granules := make([][]int64, numGranules)
	x := uint64(0x9e3779b97f4a7c15)
	nextU64 := func() uint64 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		return x
	}
	valPool := []int64{229, 213, 1920, 1366, 1440, 1280, 1080, 768, 2, 1, 0, 54, 159}
	for gi := range granules {
		vals := make([]int64, rowsPerGranule)
		cur := valPool[nextU64()%uint64(len(valPool))]
		for i := range vals {
			if i > 0 && nextU64()%100 < 2 { // ~98% step=0
				cur = valPool[nextU64()%uint64(len(valPool))]
			}
			vals[i] = cur
		}
		granules[gi] = vals
	}
	return granules
}

func TestInt64RLESizeWinVsPCO(t *testing.T) {
	granules := buildRunHeavyClickBenchLikeGranules()
	rleBuilder := NewGranuleBuilder(Config{Encoding: EncodingInt64RLE, Compression: CompressionNone})
	pcoBuilder := NewGranuleBuilder(Config{Encoding: EncodingPCO, Compression: CompressionNone})
	var rleBytes, pcoBytes, totalRows int
	for gi, vals := range granules {
		rg, err := rleBuilder.BuildInt64(vals)
		if err != nil {
			t.Fatalf("RLE BuildInt64[%d]: %v", gi, err)
		}
		pg, err := pcoBuilder.BuildInt64(vals)
		if err != nil {
			t.Fatalf("PCO BuildInt64[%d]: %v", gi, err)
		}
		rleBytes += rg.StoredBytes
		pcoBytes += pg.StoredBytes
		totalRows += len(vals)
	}
	ratio := float64(pcoBytes) / float64(rleBytes)
	t.Logf("rows=%d rle=%d B (%.3f B/row) pco=%d B (%.3f B/row) win=%.2fx",
		totalRows, rleBytes, float64(rleBytes)/float64(totalRows),
		pcoBytes, float64(pcoBytes)/float64(totalRows), ratio)
	if ratio < 3.0 {
		t.Fatalf("expected >= 3.0x size win vs PCO on run-heavy granules, got %.2fx", ratio)
	}
}

func BenchmarkInt64RLEVsPCO(b *testing.B) {
	granules := buildRunHeavyClickBenchLikeGranules()
	totalRows := len(granules) * len(granules[0])

	buildAll := func(enc Encoding, comp Compression) ([]EncodedGranule, int) {
		builder := NewGranuleBuilder(Config{Encoding: enc, Compression: comp})
		out := make([]EncodedGranule, len(granules))
		bytes := 0
		for i, vals := range granules {
			g, err := builder.BuildInt64(vals)
			if err != nil {
				b.Fatalf("BuildInt64(%s): %v", enc, err)
			}
			g.Payload = slices.Clone(g.Payload)
			out[i] = g
			bytes += g.StoredBytes
		}
		return out, bytes
	}

	rleNone, rleNoneBytes := buildAll(EncodingInt64RLE, CompressionNone)
	rleZstd, rleZstdBytes := buildAll(EncodingInt64RLE, CompressionZSTD)
	pcoNone, pcoNoneBytes := buildAll(EncodingPCO, CompressionNone)
	dbpNone, dbpNoneBytes := buildAll(EncodingDeltaBitpack, CompressionNone)

	b.Run("SizeOnly", func(b *testing.B) {
		b.ReportMetric(float64(rleNoneBytes)/float64(totalRows), "rle_B/row")
		b.ReportMetric(float64(rleZstdBytes)/float64(totalRows), "rle_zstd_B/row")
		b.ReportMetric(float64(pcoNoneBytes)/float64(totalRows), "pco_B/row")
		b.ReportMetric(float64(dbpNoneBytes)/float64(totalRows), "dbp_B/row")
		b.ReportMetric(float64(pcoNoneBytes)/float64(rleNoneBytes), "pco_over_rle_x")
		b.ReportMetric(float64(dbpNoneBytes)/float64(rleNoneBytes), "dbp_over_rle_x")
		for i := 0; i < b.N; i++ {
			_ = rleNoneBytes
		}
	})

	for _, tc := range []struct {
		name     string
		granules []EncodedGranule
		bytes    int
	}{
		{"RLE_None", rleNone, rleNoneBytes},
		{"RLE_ZSTD", rleZstd, rleZstdBytes},
		{"PCO_None", pcoNone, pcoNoneBytes},
		{"DBP_None", dbpNone, dbpNoneBytes},
	} {
		b.Run(fmt.Sprintf("CountSum_%s", tc.name), func(b *testing.B) {
			b.ReportMetric(float64(tc.bytes)/float64(totalRows), "B/row")
			var reader GranuleReader
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var sum int64
				for _, g := range tc.granules {
					_, s, err := reader.CountSumInt64(g)
					if err != nil {
						b.Fatal(err)
					}
					sum += s
				}
				if sum == math.MinInt64 {
					b.Fatal("unreachable")
				}
			}
		})
		b.Run(fmt.Sprintf("RangeCount_%s", tc.name), func(b *testing.B) {
			b.ReportMetric(float64(tc.bytes)/float64(totalRows), "B/row")
			var reader GranuleReader
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				total := 0
				for _, g := range tc.granules {
					c, err := reader.RangeScanCountInt64(g, 100, 1400)
					if err != nil {
						b.Fatal(err)
					}
					total += c
				}
				if total < 0 {
					b.Fatal("unreachable")
				}
			}
		})
	}

	b.Run("FilterRangeBitmap_RLE_None", func(b *testing.B) {
		b.ReportMetric(float64(rleNoneBytes)/float64(totalRows), "B/row")
		mask := make([]byte, (len(granules[0])+7)/8)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			total := 0
			for _, g := range rleNone {
				var cnt int
				var err error
				mask, cnt, err = filterRangeInt64RLE(mask, g.Payload, g.Rows, 100, 1400)
				if err != nil {
					b.Fatal(err)
				}
				total += cnt
			}
			if total < 0 {
				b.Fatal("unreachable")
			}
		}
	})
}
