package typedcolumn

import (
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func TestUint32PFORv2ModesAndCompressionWins(t *testing.T) {
	t.Run("const_nonzero_chunk_shrinks_dramatically", func(t *testing.T) {
		const n = 8192
		const card = uint32(200000)
		codes := make([]uint32, n)
		for i := range codes {
			codes[i] = 112345
		}
		raw, err := EncodeUint32PFOR(codes, card)
		if err != nil {
			t.Fatalf("EncodeUint32PFOR: %v", err)
		}
		if raw[0] != uint32PFORVersionV2 {
			t.Fatalf("version=%d want %d", raw[0], uint32PFORVersionV2)
		}
		// 8 chunks * (1B mode + 3B uvarint(112345)) + 5B header = 37 bytes vs 17,429 bytes in v1!
		if len(raw) > 64 {
			t.Fatalf("const chunk encoded len=%d want <= 64", len(raw))
		}
		got, gotCard, err := DecodeUint32PFOR(raw, n)
		if err != nil || gotCard != card || !slices.Equal(got, codes) {
			t.Fatalf("round-trip failed card=%d err=%v", gotCard, err)
		}
		if parsedCard, err := parseUint32PFORCardinality(raw, n); err != nil || parsedCard != card {
			t.Fatalf("parseUint32PFORCardinality=(%d,%v) want (%d,nil)", parsedCard, err, card)
		}
	})

	t.Run("for_pfor_clustered_band_shrinks_vs_v1", func(t *testing.T) {
		const n = 8192
		const card = uint32(200000)
		rng := rand.New(rand.NewSource(17))
		codes := make([]uint32, n)
		for i := range codes {
			// Lexicographically clustered band [110000 .. 110511] (9 bits vs 17 bits in v1).
			codes[i] = 110000 + uint32(rng.Intn(512))
		}
		raw, err := EncodeUint32PFOR(codes, card)
		if err != nil {
			t.Fatalf("EncodeUint32PFOR: %v", err)
		}
		if raw[0] != uint32PFORVersionV2 {
			t.Fatalf("version=%d want %d", raw[0], uint32PFORVersionV2)
		}
		// v1 needs 17 bits/elem = 17408 B; FOR-PFOR needs 9 bits/elem = ~9260 B.
		if len(raw) > 10000 {
			t.Fatalf("clustered band encoded len=%d want <= 10000", len(raw))
		}
		got, gotCard, err := DecodeUint32PFOR(raw, n)
		if err != nil || gotCard != card || !slices.Equal(got, codes) {
			t.Fatalf("round-trip failed card=%d err=%v", gotCard, err)
		}
		if parsedCard, err := parseUint32PFORCardinality(raw, n); err != nil || parsedCard != card {
			t.Fatalf("parseUint32PFORCardinality=(%d,%v) want (%d,nil)", parsedCard, err, card)
		}
	})

	t.Run("for_pfor_minority_zero_clustered_band", func(t *testing.T) {
		const n = 8192
		const card = uint32(200000)
		rng := rand.New(rand.NewSource(29))
		codes := make([]uint32, n)
		for i := range codes {
			if rng.Intn(100) < 5 {
				codes[i] = 0 // 5% empty string
			} else {
				codes[i] = 120000 + uint32(rng.Intn(256)) // 95% in 8-bit band
			}
		}
		raw, err := EncodeUint32PFOR(codes, card)
		if err != nil {
			t.Fatalf("EncodeUint32PFOR: %v", err)
		}
		if raw[0] != uint32PFORVersionV2 {
			t.Fatalf("version=%d want %d", raw[0], uint32PFORVersionV2)
		}
		// v1 needs 17 bits/elem (~17408 B); minority-zero FOR-PFOR needs ~8 bits + 5% patches (~10.5 KiB).
		if len(raw) > 12000 {
			t.Fatalf("minority-zero band encoded len=%d want <= 12000", len(raw))
		}
		got, gotCard, err := DecodeUint32PFOR(raw, n)
		if err != nil || gotCard != card || !slices.Equal(got, codes) {
			t.Fatalf("round-trip failed card=%d err=%v", gotCard, err)
		}
		if parsedCard, err := parseUint32PFORCardinality(raw, n); err != nil || parsedCard != card {
			t.Fatalf("parseUint32PFORCardinality=(%d,%v) want (%d,nil)", parsedCard, err, card)
		}
	})

	t.Run("rle_run_heavy_codes", func(t *testing.T) {
		const n = 8192
		const card = uint32(200000)
		rng := rand.New(rand.NewSource(43))
		codes := make([]uint32, n)
		for i := 0; i < n; {
			runLen := 10 + rng.Intn(40)
			if i+runLen > n {
				runLen = n - i
			}
			var val uint32
			if rng.Intn(10) < 8 {
				val = 0
			} else {
				val = 10000 + uint32(rng.Intn(150000))
			}
			for j := 0; j < runLen; j++ {
				codes[i+j] = val
			}
			i += runLen
		}
		raw, err := EncodeUint32PFOR(codes, card)
		if err != nil {
			t.Fatalf("EncodeUint32PFOR: %v", err)
		}
		if raw[0] != uint32PFORVersionV2 {
			t.Fatalf("version=%d want %d", raw[0], uint32PFORVersionV2)
		}
		if len(raw) > 1500 {
			t.Fatalf("rle run-heavy len=%d want <= 1500", len(raw))
		}
		got, gotCard, err := DecodeUint32PFOR(raw, n)
		if err != nil || gotCard != card || !slices.Equal(got, codes) {
			t.Fatalf("round-trip failed card=%d err=%v", gotCard, err)
		}
		if parsedCard, err := parseUint32PFORCardinality(raw, n); err != nil || parsedCard != card {
			t.Fatalf("parseUint32PFORCardinality=(%d,%v) want (%d,nil)", parsedCard, err, card)
		}
	})

	t.Run("mixed_chunks_all_modes_and_reader_parity", func(t *testing.T) {
		const n = 4500 // 5 chunks (4 full + 1 tail of 404)
		const card = uint32(150000)
		codes := make([]uint32, n)
		// Chunk 0: constant
		for i := 0; i < 1024; i++ {
			codes[i] = 77777
		}
		// Chunk 1: clustered band [90000..90127]
		for i := 1024; i < 2048; i++ {
			codes[i] = 90000 + uint32(i%128)
		}
		// Chunk 2: RLE runs
		for i := 2048; i < 3072; i++ {
			codes[i] = uint32(((i - 2048) / 32) * 1000)
		}
		// Chunk 3: base=0 skewed
		for i := 3072; i < 4096; i++ {
			if i%50 == 0 {
				codes[i] = card - 1
			} else {
				codes[i] = uint32(i % 8)
			}
		}
		// Chunk 4 (tail): minority-zero clustered band
		for i := 4096; i < n; i++ {
			if i%20 == 0 {
				codes[i] = 0
			} else {
				codes[i] = 50000 + uint32(i%64)
			}
		}

		b := NewGranuleBuilder(Config{Encoding: EncodingUint32PFOR, Compression: CompressionNone})
		g, err := b.BuildUint32Codes(codes, card)
		if err != nil {
			t.Fatalf("BuildUint32Codes: %v", err)
		}
		var r GranuleReader
		got, err := r.DecodeUint32Codes(g)
		if err != nil || !slices.Equal(got, codes) {
			t.Fatalf("DecodeUint32Codes mismatch err=%v", err)
		}
		allSel, err := NewAllRowSelection(n)
		if err != nil {
			t.Fatalf("NewAllRowSelection: %v", err)
		}
		var scratch Uint32CodeSelectionScratch
		for _, target := range []uint32{0, 77777, 90005, card - 1, card + 10} {
			wantCnt := 0
			for _, c := range codes {
				if c == target {
					wantCnt++
				}
			}
			gotCnt, err := r.CountUint32Code(g, allSel, target)
			if err != nil || gotCnt != wantCnt {
				t.Fatalf("CountUint32Code(%d)=(%d,%v) want (%d,nil)", target, gotCnt, err, wantCnt)
			}
			sel, err := r.SelectUint32Code(g, allSel, target, &scratch)
			if err != nil || sel.Count() != wantCnt {
				t.Fatalf("SelectUint32Code(%d)=(%d,%v) want (%d,nil)", target, sel.Count(), err, wantCnt)
			}
		}
		rangeCnt, err := r.CountUint32CodeRange(g, allSel, 90000, 90127)
		if err != nil || rangeCnt != 1024 {
			t.Fatalf("CountUint32CodeRange=(%d,%v) want (1024,nil)", rangeCnt, err)
		}
		// Verify AutoCodec selects Uint32PFOR on clustered high-cardinality codes.
		ids := make([]int64, n)
		vals64 := make([]int64, n)
		for i := range codes {
			ids[i] = int64(i)
			vals64[i] = int64(codes[i])
		}
		part, err := BuildColumnPart(901, Options{
			SchemaVersion: 1,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "url", Type: ColumnTypeLowCardinalityCode, Cardinality: card},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: n},
			Compression: ColumnCompressionPolicy{
				AutoCodec:        true,
				AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true},
			},
		}, Batch{Rows: n, Columns: map[string][]int64{"id": ids, "url": vals64}})
		if err != nil {
			t.Fatalf("BuildColumnPart: %v", err)
		}
		if gotEnc := part.Columns["url"].Definition.Encoding; gotEnc != EncodingUint32PFOR {
			t.Fatalf("AutoCodec url encoding=%s want %s", gotEnc, EncodingUint32PFOR)
		}
	})
}

func TestUint32PFORv2FailClosedCorruptInputs(t *testing.T) {
	makeV2Header := func(card uint32) []byte {
		b := make([]byte, 5)
		b[0] = uint32PFORVersionV2
		binary.LittleEndian.PutUint32(b[1:5], card)
		return b
	}

	cases := []struct {
		name string
		raw  []byte
		rows int
	}{
		{name: "v2_truncated_mode", raw: makeV2Header(16), rows: 4},
		{name: "v2_invalid_mode_4", raw: append(makeV2Header(16), 4), rows: 4},
		{name: "v2_rle_packed_zero_rc", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 0, 0), rows: 4},
		{name: "v2_rle_packed_rc_gt_chunk", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 5, 0), rows: 4},
		{name: "v2_rle_packed_lenbw_gt_10", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 2, 11, 0, 0, 0), rows: 4},
		{name: "v2_rle_packed_base_ge_card", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 2, 1, 0, 0, 16, 0), rows: 4},
		{name: "v2_rle_packed_short_sum", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 2, 0, 1, 1, 0, 0x02), rows: 4},
		{name: "v2_rle_packed_long_sum", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 2, 2, 1, 1, 0, 0x02, 0x0f), rows: 4},
		{name: "v2_rle_packed_nonzero_len_pad", raw: append(makeV2Header(16), uint32PFORv2ModeRLEPacked, 2, 1, 1, 1, 0, 0x02, 0xff), rows: 4},
		{name: "v2_const_truncated_val", raw: append(makeV2Header(16), uint32PFORv2ModeConst), rows: 4},
		{name: "v2_const_malformed_val", raw: append(makeV2Header(16), uint32PFORv2ModeConst, 0x80), rows: 4},
		{name: "v2_const_val_ge_card", raw: append(makeV2Header(16), uint32PFORv2ModeConst, 16), rows: 4},
		{name: "v2_const_trailing", raw: append(makeV2Header(16), uint32PFORv2ModeConst, 5, 0x00), rows: 4},
		{name: "v2_for_truncated_bw", raw: append(makeV2Header(16), uint32PFORv2ModeFORPFOR, 2), rows: 4},
		{name: "v2_for_bad_bw", raw: append(makeV2Header(16), uint32PFORv2ModeFORPFOR, 5, 4, 0), rows: 4},
		{name: "v2_for_truncated_base", raw: append(makeV2Header(16), uint32PFORv2ModeFORPFOR, 2, 2), rows: 4},
		{name: "v2_for_base_ge_card", raw: append(makeV2Header(16), uint32PFORv2ModeFORPFOR, 0, 0, 16), rows: 4},
		{name: "v2_for_sum_exceeds_card", raw: append(makeV2Header(16), uint32PFORv2ModeFORPFOR, 2, 2, 14, 0xff), rows: 4},
		{name: "v2_rle_truncated_base", raw: append(makeV2Header(16), uint32PFORv2ModeRLE), rows: 4},
		{name: "v2_rle_base_ge_card", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 16, 1, 0, 4), rows: 4},
		{name: "v2_rle_zero_run_count", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 0, 0), rows: 4},
		{name: "v2_rle_run_count_gt_chunk", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 0, 5, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1), rows: 4},
		{name: "v2_rle_delta_overflow_card", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 10, 1, 6, 4), rows: 4},
		{name: "v2_rle_zero_run_len", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 0, 2, 1, 2, 0, 4), rows: 4},
		{name: "v2_rle_short_run_sum", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 0, 2, 1, 2, 1, 2), rows: 4},
		{name: "v2_rle_long_run_sum", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 0, 2, 1, 2, 2, 3), rows: 4},
		{name: "v2_rle_trailing_bytes", raw: append(makeV2Header(16), uint32PFORv2ModeRLE, 0, 1, 1, 4, 0x00), rows: 4},
		{name: "v2_zero_rows_trailing", raw: append(makeV2Header(16), 0x00), rows: 0},
		{name: "v2_for_base_u32_overflow", raw: append(makeV2Header(maxCodeCardinality), uint32PFORv2ModeFORPFOR, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x1f), rows: 1},
		{name: "v2_const_u64_max", raw: append(makeV2Header(maxCodeCardinality), uint32PFORv2ModeConst, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01), rows: 1},
		{name: "v2_rle_delta_u64_wrap", raw: func() []byte {
			b := append(makeV2Header(16), uint32PFORv2ModeRLE, 5, 1)
			b = binary.AppendUvarint(b, math.MaxUint64-4)
			b = append(b, 4)
			return b
		}(), rows: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := DecodeUint32PFOR(tc.raw, tc.rows); err == nil {
				t.Fatalf("DecodeUint32PFOR accepted corrupt input %s", tc.name)
			}
			if _, err := parseUint32PFORCardinality(tc.raw, tc.rows); err == nil {
				t.Fatalf("parseUint32PFORCardinality accepted corrupt input %s", tc.name)
			}
		})
	}
}
