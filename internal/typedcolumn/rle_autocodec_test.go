package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

// makeRunHeavyInt64 builds an n-row int64 slice with ~98% repeated runs
// (varied run lengths averaging ~55 over small non-periodic status codes) for
// deterministic RLE auto-selection and early-exit tests.
func makeRunHeavyInt64(n int) []int64 {
	vals := make([]int64, n)
	state := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := 0; i < n; {
		val := int64(next() % 32)
		runLen := 35 + int(next()%45) // 35..79, avg ~57 (~98.2% repeated)
		for k := 0; k < runLen && i < n; k++ {
			vals[i] = val
			i++
		}
	}
	return vals
}

func int64SliceToRawLE(vals []int64) []byte {
	out := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(out[i*8:(i+1)*8], uint64(v))
	}
	return out
}

func TestRLEAutoCodecCandidateOrdering(t *testing.T) {
	cands := autoLogicalEncodingsForColumnType(ColumnDefinition{Type: ColumnTypeInt64})
	if len(cands) < 3 {
		t.Fatalf("autoLogicalEncodingsForColumnType(int64) returned %d candidates, want >= 3", len(cands))
	}
	if cands[0] != EncodingRawInt64 {
		t.Fatalf("candidates[0]=%s want %s (raw tie-break invariant)", cands[0], EncodingRawInt64)
	}
	rleIdx, pcoIdx := -1, -1
	for i, c := range cands {
		if c == EncodingInt64RLE {
			rleIdx = i
		}
		if c == EncodingPCO {
			pcoIdx = i
		}
	}
	if rleIdx < 0 {
		t.Fatalf("EncodingInt64RLE missing from int64 auto logical candidates: %v", cands)
	}
	if pcoIdx >= 0 && rleIdx >= pcoIdx {
		t.Fatalf("EncodingInt64RLE (idx=%d) must appear before EncodingPCO (idx=%d) for best_so_far early-exit", rleIdx, pcoIdx)
	}
}

func TestRLEAutoCodecSelectsRLEOnRunHeavyInt64AndRoundTrips(t *testing.T) {
	const totalRows = 8192
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	runHeavy := makeRunHeavyInt64(totalRows)

	goals := []struct {
		name string
		opts AutoCodecOptions
	}{
		{name: "balanced", opts: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true}},
		{name: "write_speed", opts: AutoCodecOptions{Profile: AutoCodecSpeed, Goal: compresspolicy.GoalWriteSpeed, HasGoal: true}},
		{name: "read_latency", opts: AutoCodecOptions{Profile: AutoCodecSpeed, Goal: compresspolicy.GoalReadLatency, HasGoal: true}},
		{name: "storage_dense", opts: AutoCodecOptions{Profile: AutoCodecDensity, Goal: compresspolicy.GoalStorageDense, HasGoal: true}},
		{name: "net_bytes_cold", opts: AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBestCompressionBoundedSlow}},
	}

	for _, tc := range goals {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "run_col", Type: ColumnTypeInt64}, // Encoding == 0 enables auto-encoding
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
				Compression: ColumnCompressionPolicy{
					AutoCodec:        true,
					AutoCodecOptions: tc.opts,
				},
			}
			batch := Batch{
				Rows: totalRows,
				Columns: map[string][]int64{
					"id":      ids,
					"run_col": runHeavy,
				},
			}

			part, err := BuildColumnPart(101, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(%s): %v", tc.name, err)
			}
			col, ok := part.Columns["run_col"]
			if !ok {
				t.Fatal("missing run_col in built part")
			}
			if len(col.Blocks) == 0 {
				t.Fatal("run_col has zero blocks")
			}
			for bi, blk := range col.Blocks {
				if blk.Descriptor.Encoding != EncodingInt64RLE {
					t.Fatalf("goal=%s block %d encoding=%s want %s", tc.name, bi, blk.Descriptor.Encoding, EncodingInt64RLE)
				}
			}

			// Bit-exact round-trip verification via GranuleReader.
			var reader GranuleReader
			got := make([]int64, 0, totalRows)
			for _, blk := range col.Blocks {
				vals, err := reader.DecodeInt64(blk.Granule)
				if err != nil {
					t.Fatalf("DecodeInt64(%s): %v", tc.name, err)
				}
				got = append(got, vals...)
			}
			if len(got) != len(runHeavy) {
				t.Fatalf("decoded rows=%d want %d", len(got), len(runHeavy))
			}
			for i := range runHeavy {
				if got[i] != runHeavy[i] {
					t.Fatalf("row %d mismatch: got %d want %d", i, got[i], runHeavy[i])
				}
			}
		})
	}
}

func TestRLEAutoCodecEarlyExitSkipsZSTDUnderNonDenseGoals(t *testing.T) {
	sizes := []struct {
		name string
		rows int
	}{
		{name: "le_16KiB", rows: 1024}, // 8 KiB raw (direct ZSTD trial path)
		{name: "gt_16KiB", rows: 8192}, // 64 KiB raw (16 KiB ZSTD micro-probe path)
	}

	for _, sz := range sizes {
		raw := int64SliceToRawLE(makeRunHeavyInt64(sz.rows))
		t.Run(sz.name, func(t *testing.T) {
			nonDenseCases := []struct {
				name string
				opts AutoCodecOptions
			}{
				{
					name: "GoalBalanced",
					opts: AutoCodecOptions{
						Profile: AutoCodecBalanced,
						Goal:    compresspolicy.GoalBalanced,
						HasGoal: true,
					},
				},
				{
					name: "GoalWriteSpeed",
					opts: AutoCodecOptions{
						Profile: AutoCodecSpeed,
						Goal:    compresspolicy.GoalWriteSpeed,
						HasGoal: true,
					},
				},
				{
					name: "GoalReadLatency",
					opts: AutoCodecOptions{
						Profile: AutoCodecSpeed,
						Goal:    compresspolicy.GoalReadLatency,
						HasGoal: true,
					},
				},
			}
			for _, tc := range nonDenseCases {
				t.Run(tc.name, func(t *testing.T) {
					var st autoCodecEncodeStats
					codec, encoded, _, _, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(
						nil, raw, tc.opts, compresspolicy.ColumnarBlockInteger, 0, sz.rows, &st,
					)
					if err != nil {
						t.Fatalf("encode failed: %v", err)
					}
					if st.zstdTrials != 0 || st.zstdProbes != 0 {
						t.Fatalf("%s (%s): expected ZSTD early-exit (zstdTrials=0, zstdProbes=0), got %+v", sz.name, tc.name, st)
					}
					if codec == CompressionZSTD {
						t.Fatalf("%s (%s): unexpected ZSTD winner when skipped", sz.name, tc.name)
					}
					decoded, err := DecodeAutoBlock(nil, codec, len(raw), encoded, 0)
					if err != nil {
						t.Fatalf("DecodeAutoBlock: %v", err)
					}
					if !bytes.Equal(decoded, raw) {
						t.Fatalf("round-trip mismatch for %s/%s", sz.name, tc.name)
					}
				})
			}

			denseCases := []struct {
				name string
				opts AutoCodecOptions
			}{
				{
					name: "GoalStorageDense",
					opts: AutoCodecOptions{
						Profile: AutoCodecDensity,
						Goal:    compresspolicy.GoalStorageDense,
						HasGoal: true,
					},
				},
				{
					name: "ObjectiveNetBytesCold",
					opts: AutoCodecOptions{
						Profile:        AutoCodecBalanced,
						BalanceProfile: compresspolicy.BalanceBestCompressionBoundedSlow,
					},
				},
			}
			for _, tc := range denseCases {
				t.Run(tc.name, func(t *testing.T) {
					var st autoCodecEncodeStats
					codec, encoded, _, _, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(
						nil, raw, tc.opts, compresspolicy.ColumnarBlockInteger, 0, sz.rows, &st,
					)
					if err != nil {
						t.Fatalf("encode failed: %v", err)
					}
					if st.zstdTrials == 0 && st.zstdProbes == 0 {
						t.Fatalf("%s (%s): expected ZSTD evaluation to run under dense goal/objective, got %+v", sz.name, tc.name, st)
					}
					decoded, err := DecodeAutoBlock(nil, codec, len(raw), encoded, 0)
					if err != nil {
						t.Fatalf("DecodeAutoBlock: %v", err)
					}
					if !bytes.Equal(decoded, raw) {
						t.Fatalf("round-trip mismatch for %s/%s", sz.name, tc.name)
					}
				})
			}

			t.Run("ZSTDExtraSavingsRatio_Override", func(t *testing.T) {
				var st autoCodecEncodeStats
				opts := AutoCodecOptions{
					Profile:               AutoCodecBalanced,
					Goal:                  compresspolicy.GoalBalanced,
					HasGoal:               true,
					ZSTDExtraSavingsRatio: 0.12,
				}
				codec, encoded, _, _, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(
					nil, raw, opts, compresspolicy.ColumnarBlockInteger, 0, sz.rows, &st,
				)
				if err != nil {
					t.Fatalf("encode failed: %v", err)
				}
				if st.zstdTrials == 0 && st.zstdProbes == 0 {
					t.Fatalf("%s: expected ZSTD to run when ZSTDExtraSavingsRatio > 0 override is set, got %+v", sz.name, st)
				}
				decoded, err := DecodeAutoBlock(nil, codec, len(raw), encoded, 0)
				if err != nil {
					t.Fatalf("DecodeAutoBlock: %v", err)
				}
				if !bytes.Equal(decoded, raw) {
					t.Fatalf("round-trip mismatch for override")
				}
			})

			t.Run("RowCountZero_FailOpen", func(t *testing.T) {
				var st autoCodecEncodeStats
				opts := AutoCodecOptions{
					Profile: AutoCodecBalanced,
					Goal:    compresspolicy.GoalBalanced,
					HasGoal: true,
				}
				_, _, _, _, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(
					nil, raw, opts, compresspolicy.ColumnarBlockInteger, 0, 0, &st,
				)
				if err != nil {
					t.Fatalf("encode failed: %v", err)
				}
				if st.zstdTrials == 0 && st.zstdProbes == 0 {
					t.Fatalf("%s: expected rowCount=0 to fail-open and evaluate ZSTD, got %+v", sz.name, st)
				}
			})
		})
	}
}

func BenchmarkAutoCodecEarlyExitAndRLE(b *testing.B) {
	const rows = 8192
	vals := makeRunHeavyInt64(rows)
	raw := int64SliceToRawLE(vals)
	balancedOpts := AutoCodecOptions{
		Profile: AutoCodecBalanced,
		Goal:    compresspolicy.GoalBalanced,
		HasGoal: true,
	}

	b.Run("Autocodec_Baseline_NoRowCount_64KiB", func(b *testing.B) {
		var dst []byte
		var stored int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, out, _, _, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(
				dst[:0], raw, balancedOpts, compresspolicy.ColumnarBlockInteger, 0, 0, nil,
			)
			if err != nil {
				b.Fatal(err)
			}
			dst = out
			stored = len(out)
		}
		b.ReportMetric(float64(stored)/float64(rows), "bytes/row")
	})

	b.Run("Autocodec_EarlyExit_64KiB", func(b *testing.B) {
		var dst []byte
		var stored int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, out, _, _, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(
				dst[:0], raw, balancedOpts, compresspolicy.ColumnarBlockInteger, 0, rows, nil,
			)
			if err != nil {
				b.Fatal(err)
			}
			dst = out
			stored = len(out)
		}
		b.ReportMetric(float64(stored)/float64(rows), "bytes/row")
	})

	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i)
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":      ids,
			"run_col": vals,
		},
	}

	b.Run("Part_ExplicitRawInt64_Baseline", func(b *testing.B) {
		opts := Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "run_col", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows},
			Compression: ColumnCompressionPolicy{
				AutoCodec:        true,
				AutoCodecOptions: balancedOpts,
			},
		}
		var stored int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			part, err := BuildColumnPart(uint64(i+1), opts, batch)
			if err != nil {
				b.Fatal(err)
			}
			stored = part.Columns["run_col"].Blocks[0].Descriptor.StoredBytes
		}
		b.ReportMetric(float64(stored)/float64(rows), "bytes/row")
	})

	b.Run("Part_AutoEncoding_RLE_EarlyExit", func(b *testing.B) {
		opts := Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "run_col", Type: ColumnTypeInt64}, // auto-encoding
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows},
			Compression: ColumnCompressionPolicy{
				AutoCodec:        true,
				AutoCodecOptions: balancedOpts,
			},
		}
		var stored int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			part, err := BuildColumnPart(uint64(i+1), opts, batch)
			if err != nil {
				b.Fatal(err)
			}
			stored = part.Columns["run_col"].Blocks[0].Descriptor.StoredBytes
		}
		b.ReportMetric(float64(stored)/float64(rows), "bytes/row")
	})
}
