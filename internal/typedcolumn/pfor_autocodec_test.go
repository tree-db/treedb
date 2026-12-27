package typedcolumn

import (
	"slices"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

// makeSkewedLowCardCodes generates n deterministic low-cardinality codes in
// [0, card) where 95% of rows fall in [0, 15] and the remaining 5% are
// exceptions spread across [16, card).
func makeSkewedLowCardCodes(n int, card uint32) []int64 {
	vals := make([]int64, n)
	state := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := range vals {
		r := next()
		if r%100 < 95 {
			vals[i] = int64((r >> 8) % 16)
		} else if card > 16 {
			vals[i] = int64(16 + (r>>8)%uint64(card-16))
		} else {
			vals[i] = int64((r >> 8) % uint64(card))
		}
	}
	return vals
}

// makeUniformLowCardCodes generates n deterministic uniformly distributed
// low-cardinality codes across [0, card).
func makeUniformLowCardCodes(n int, card uint32) []int64 {
	vals := make([]int64, n)
	state := uint64(0xd1b54a32d192ed03)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := range vals {
		vals[i] = int64(next() % uint64(card))
	}
	return vals
}

func columnStoredBytes(col ColumnPartColumn) int {
	total := 0
	for _, blk := range col.Blocks {
		total += blk.Descriptor.StoredBytes
	}
	return total
}

func TestPFORAutoCodecCandidateOrderingAndNullableGuard(t *testing.T) {
	want := []Encoding{EncodingLowCardinalityUint32, EncodingUint32PFOR}

	gotDefault := autoLogicalEncodingsForColumnType(ColumnDefinition{
		Type: ColumnTypeLowCardinalityCode,
	})
	if !slices.Equal(gotDefault, want) {
		t.Fatalf("autoLogicalEncodingsForColumnType(default low-card)=%v want %v", gotDefault, want)
	}

	gotExplicit := autoLogicalEncodingsForColumnType(ColumnDefinition{
		Type:     ColumnTypeLowCardinalityCode,
		Encoding: EncodingLowCardinalityUint32,
	})
	if !slices.Equal(gotExplicit, want) {
		t.Fatalf("autoLogicalEncodingsForColumnType(explicit low-card)=%v want %v", gotExplicit, want)
	}

	gotNullable := autoLogicalEncodingsForColumnType(ColumnDefinition{
		Type:     ColumnTypeLowCardinalityCode,
		Encoding: EncodingNullableInt64,
	})
	if gotNullable != nil {
		t.Fatalf("autoLogicalEncodingsForColumnType(nullable low-card)=%v want nil", gotNullable)
	}

	if !isCompactLogicalEncoding(EncodingUint32PFOR) {
		t.Fatalf("isCompactLogicalEncoding(EncodingUint32PFOR)=false want true")
	}

	widthCases := []struct {
		card uint32
		want int
	}{
		{0, 4},
		{1, 1},
		{256, 1},
		{257, 2},
		{16384, 2},
		{65536, 2},
		{65537, 4},
	}
	for _, tc := range widthCases {
		if got := lowCardinalityCodeByteWidth(tc.card); got != tc.want {
			t.Fatalf("lowCardinalityCodeByteWidth(%d)=%d want %d", tc.card, got, tc.want)
		}
	}
}

func TestPFORAutoCodecPreservesNullableInt64Encoding(t *testing.T) {
	const totalRows = 1024
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	codes := makeSkewedLowCardCodes(totalRows, 16384)
	nulls := make([]bool, totalRows)
	for i := 0; i < totalRows; i += 17 {
		nulls[i] = true
		codes[i] = 0
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "code", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Cardinality: 16384},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
		},
	}
	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":   ids,
			"code": codes,
		},
		Nulls: map[string][]bool{
			"code": nulls,
		},
	}
	part, err := BuildColumnPart(201, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart(nullable): %v", err)
	}
	col := part.Columns["code"]
	if col.Definition.Encoding != EncodingNullableInt64 {
		t.Fatalf("nullable column encoding=%s want %s", col.Definition.Encoding, EncodingNullableInt64)
	}
	for bi, blk := range col.Blocks {
		if blk.Descriptor.Encoding != EncodingNullableInt64 {
			t.Fatalf("block %d encoding=%s want %s", bi, blk.Descriptor.Encoding, EncodingNullableInt64)
		}
	}
}

func TestPFORAutoCodecSelectsPFOROnSkewedCodesAndRoundTrips(t *testing.T) {
	const (
		totalRows   = 8192
		cardinality = 16384
	)
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	codes := makeSkewedLowCardCodes(totalRows, cardinality)
	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":   ids,
			"code": codes,
		},
	}

	baselineOpts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{
				Name:           "code",
				Type:           ColumnTypeLowCardinalityCode,
				Encoding:       EncodingLowCardinalityUint32,
				Cardinality:    cardinality,
				Compression:    CompressionNone,
				CompressionSet: true,
			},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
	}
	baselinePart, err := BuildColumnPart(300, baselineOpts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart(baseline): %v", err)
	}
	baselineStored := columnStoredBytes(baselinePart.Columns["code"])
	if baselineStored <= 0 {
		t.Fatalf("baseline stored bytes=%d want > 0", baselineStored)
	}

	goals := []struct {
		name string
		opts AutoCodecOptions
	}{
		{name: "default", opts: AutoCodecOptions{}},
		{name: "balanced", opts: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true}},
		{name: "write_speed", opts: AutoCodecOptions{Profile: AutoCodecSpeed, Goal: compresspolicy.GoalWriteSpeed, HasGoal: true}},
		{name: "read_latency", opts: AutoCodecOptions{Profile: AutoCodecSpeed, Goal: compresspolicy.GoalReadLatency, HasGoal: true}},
		{name: "storage_dense", opts: AutoCodecOptions{Profile: AutoCodecDensity, Goal: compresspolicy.GoalStorageDense, HasGoal: true}},
	}

	for _, tc := range goals {
		t.Run(tc.name, func(t *testing.T) {
			autoOpts := Options{
				SchemaVersion: 1,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "code", Type: ColumnTypeLowCardinalityCode, Cardinality: cardinality}, // Encoding == 0 enables auto-encoding
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
				Compression: ColumnCompressionPolicy{
					AutoCodec:        true,
					AutoCodecOptions: tc.opts,
				},
			}
			part, err := BuildColumnPart(301, autoOpts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(%s): %v", tc.name, err)
			}
			col, ok := part.Columns["code"]
			if !ok {
				t.Fatal("missing code column in built part")
			}
			if len(col.Blocks) == 0 {
				t.Fatal("code column has zero blocks")
			}
			if col.Definition.Encoding != EncodingUint32PFOR {
				t.Fatalf("goal=%s column encoding=%s want %s", tc.name, col.Definition.Encoding, EncodingUint32PFOR)
			}
			for bi, blk := range col.Blocks {
				if blk.Descriptor.Encoding != EncodingUint32PFOR {
					t.Fatalf("goal=%s block %d encoding=%s want %s", tc.name, bi, blk.Descriptor.Encoding, EncodingUint32PFOR)
				}
			}

			autoStored := columnStoredBytes(col)
			ratio := float64(baselineStored) / float64(autoStored)
			if ratio < 2.5 {
				t.Fatalf("goal=%s density ratio=%.2fx (baseline=%dB, auto=%dB) want >= 2.50x", tc.name, ratio, baselineStored, autoStored)
			}

			// Bit-exact round-trip via ColumnPartScanner.
			scanRes, err := part.NewScanner().ScanProjected([]string{"code"})
			if err != nil {
				t.Fatalf("ScanProjected(%s): %v", tc.name, err)
			}
			gotScan := scanRes.Columns["code"]
			if len(gotScan) != len(codes) {
				t.Fatalf("ScanProjected rows=%d want %d", len(gotScan), len(codes))
			}
			for i := range codes {
				if gotScan[i] != codes[i] {
					t.Fatalf("ScanProjected row %d=%d want %d", i, gotScan[i], codes[i])
				}
			}

			// Bit-exact round-trip via GranuleReader.DecodeUint32CodesInto.
			var reader GranuleReader
			var scratch []uint32
			rowIdx := 0
			for bi, blk := range col.Blocks {
				decoded, err := reader.DecodeUint32CodesInto(scratch[:0], blk.Granule)
				if err != nil {
					t.Fatalf("DecodeUint32CodesInto(block %d): %v", bi, err)
				}
				scratch = decoded
				for _, v := range decoded {
					if int64(v) != codes[rowIdx] {
						t.Fatalf("DecodeUint32CodesInto row %d=%d want %d", rowIdx, v, codes[rowIdx])
					}
					rowIdx++
				}
			}
			if rowIdx != len(codes) {
				t.Fatalf("DecodeUint32CodesInto total rows=%d want %d", rowIdx, len(codes))
			}
		})
	}
}

func TestPFORAutoCodecKeepsByteAlignedOnUniformHighCardinalityCodes(t *testing.T) {
	const (
		totalRows   = 8192
		cardinality = 65536
	)
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	codes := makeUniformLowCardCodes(totalRows, cardinality)
	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":   ids,
			"code": codes,
		},
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "code", Type: ColumnTypeLowCardinalityCode, Cardinality: cardinality}, // Encoding == 0 enables auto-encoding
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
		},
	}

	part, err := BuildColumnPart(401, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart(uniform): %v", err)
	}
	col := part.Columns["code"]
	if col.Definition.Encoding != EncodingLowCardinalityUint32 {
		t.Fatalf("uniform column encoding=%s want %s", col.Definition.Encoding, EncodingLowCardinalityUint32)
	}
	for bi, blk := range col.Blocks {
		if blk.Descriptor.Encoding != EncodingLowCardinalityUint32 {
			t.Fatalf("uniform block %d encoding=%s want %s", bi, blk.Descriptor.Encoding, EncodingLowCardinalityUint32)
		}
	}

	scanRes, err := part.NewScanner().ScanProjected([]string{"code"})
	if err != nil {
		t.Fatalf("ScanProjected(uniform): %v", err)
	}
	gotScan := scanRes.Columns["code"]
	if len(gotScan) != len(codes) {
		t.Fatalf("ScanProjected rows=%d want %d", len(gotScan), len(codes))
	}
	for i := range codes {
		if gotScan[i] != codes[i] {
			t.Fatalf("ScanProjected row %d=%d want %d", i, gotScan[i], codes[i])
		}
	}

	var reader GranuleReader
	var scratch []uint32
	rowIdx := 0
	for bi, blk := range col.Blocks {
		decoded, err := reader.DecodeUint32CodesInto(scratch[:0], blk.Granule)
		if err != nil {
			t.Fatalf("DecodeUint32CodesInto(block %d): %v", bi, err)
		}
		scratch = decoded
		for _, v := range decoded {
			if int64(v) != codes[rowIdx] {
				t.Fatalf("DecodeUint32CodesInto row %d=%d want %d", rowIdx, v, codes[rowIdx])
			}
			rowIdx++
		}
	}
	if rowIdx != len(codes) {
		t.Fatalf("DecodeUint32CodesInto total rows=%d want %d", rowIdx, len(codes))
	}
}

func BenchmarkPFORAutoCodecSelection(b *testing.B) {
	const totalRows = 8192
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}

	skewedBatch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":   ids,
			"code": makeSkewedLowCardCodes(totalRows, 16384),
		},
	}
	uniformBatch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":   ids,
			"code": makeUniformLowCardCodes(totalRows, 65536),
		},
	}

	runBench := func(b *testing.B, opts Options, batch Batch) {
		b.Helper()
		builder, err := NewColumnPartBuilder(opts)
		if err != nil {
			b.Fatal(err)
		}
		var stored int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			part, err := builder.Build(uint64(i+1), batch)
			if err != nil {
				b.Fatal(err)
			}
			stored = columnStoredBytes(part.Columns["code"])
		}
		b.ReportMetric(float64(stored)/float64(totalRows), "bytes/row")
	}

	b.Run("Skewed_AutoCodec", func(b *testing.B) {
		opts := Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "code", Type: ColumnTypeLowCardinalityCode, Cardinality: 16384},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
			Compression: ColumnCompressionPolicy{
				AutoCodec: true,
			},
		}
		runBench(b, opts, skewedBatch)
	})

	b.Run("Skewed_ExplicitByteAligned_None", func(b *testing.B) {
		opts := Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{
					Name:           "code",
					Type:           ColumnTypeLowCardinalityCode,
					Encoding:       EncodingLowCardinalityUint32,
					Cardinality:    16384,
					Compression:    CompressionNone,
					CompressionSet: true,
				},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
		}
		runBench(b, opts, skewedBatch)
	})

	b.Run("Uniform_AutoCodec", func(b *testing.B) {
		opts := Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "code", Type: ColumnTypeLowCardinalityCode, Cardinality: 65536},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
			Compression: ColumnCompressionPolicy{
				AutoCodec: true,
			},
		}
		runBench(b, opts, uniformBatch)
	})

	b.Run("Uniform_ExplicitByteAligned_None", func(b *testing.B) {
		opts := Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{
					Name:           "code",
					Type:           ColumnTypeLowCardinalityCode,
					Encoding:       EncodingLowCardinalityUint32,
					Cardinality:    65536,
					Compression:    CompressionNone,
					CompressionSet: true,
				},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
		}
		runBench(b, opts, uniformBatch)
	})
}
