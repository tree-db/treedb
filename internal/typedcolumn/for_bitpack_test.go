package typedcolumn

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func makeFORBitpackValues(bw uint8, n int, seed uint64) []int64 {
	vals := make([]int64, n)
	if n == 0 {
		return vals
	}
	state := seed
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	if bw == 0 {
		base := int64(next())
		for i := range vals {
			vals[i] = base
		}
		return vals
	}
	if bw == 64 {
		vals[0] = math.MinInt64
		if n > 1 {
			vals[1] = math.MaxInt64
		}
		for i := 2; i < n; i++ {
			vals[i] = int64(next())
		}
		return vals
	}
	spanMask := (uint64(1) << bw) - 1
	// Pick a negative base when seed&1 == 1 so signed negative ranges are exercised.
	var base int64
	if seed&1 == 1 {
		base = -int64((next() & 0x0000ffffffffffff) + 1)
		if bw == 63 {
			base = math.MinInt64 / 2
		}
	} else {
		base = int64(next() & 0x0000ffffffffffff)
		if bw == 63 {
			base = 0
		}
	}
	vals[0] = base
	if n > 1 {
		vals[1] = int64(uint64(base) + spanMask)
	}
	for i := 2; i < n; i++ {
		vals[i] = int64(uint64(base) + (next() & spanMask))
	}
	return vals
}

func TestFORBitpackEnumAndBounds(t *testing.T) {
	if EncodingFORBitpack <= EncodingUint32PFOR {
		t.Fatalf("EncodingFORBitpack=%d must append after EncodingUint32PFOR=%d", EncodingFORBitpack, EncodingUint32PFOR)
	}
	if got := EncodingFORBitpack.String(); got != "for_bitpack" {
		t.Fatalf("EncodingFORBitpack.String()=%q want %q", got, "for_bitpack")
	}
	if maxFORBitpackRawBytes(0) != 0 {
		t.Fatalf("maxFORBitpackRawBytes(0)=%d want 0", maxFORBitpackRawBytes(0))
	}
	if got := maxFORBitpackRawBytes(8192); got != forBitpackHeaderBytes+8192*8 {
		t.Fatalf("maxFORBitpackRawBytes(8192)=%d want %d", got, forBitpackHeaderBytes+8192*8)
	}
	checked, err := maxFORBitpackRawBytesChecked(8192)
	if err != nil || checked != maxFORBitpackRawBytes(8192) {
		t.Fatalf("maxFORBitpackRawBytesChecked(8192)=(%d,%v) want (%d,nil)", checked, err, maxFORBitpackRawBytes(8192))
	}
	if got := forBitpackEncodedBytes(math.MinInt64, math.MaxInt64, 100); got != forBitpackHeaderBytes+100*8 {
		t.Fatalf("forBitpackEncodedBytes(MinInt64, MaxInt64, 100)=%d want %d", got, forBitpackHeaderBytes+100*8)
	}
	if got := forBitpackEncodedBytes(42, 42, 100); got != forBitpackHeaderBytes {
		t.Fatalf("forBitpackEncodedBytes(42, 42, 100)=%d want %d", got, forBitpackHeaderBytes)
	}
}

func TestFORBitpackRoundTripCursorPointFindAndSum(t *testing.T) {
	bitWidths := []uint8{0, 1, 7, 8, 12, 16, 24, 32, 48, 63, 64}
	rowCounts := []int{1, 7, 8, 9, 63, 128, 257, 8192}
	compressions := []Compression{CompressionNone, CompressionLZ4, CompressionZSTD, CompressionMinLZ}

	var reader GranuleReader
	for _, bw := range bitWidths {
		for _, n := range rowCounts {
			values := makeFORBitpackValues(bw, n, 0x9e3779b97f4a7c15^uint64(bw)*131^uint64(n)*17)
			if n >= 2 && bw > 0 {
				minV, maxV := minMax(values)
				gotBW := uint8(bits.Len64(uint64(maxV) - uint64(minV)))
				if gotBW != bw {
					t.Fatalf("fixture bw=%d n=%d produced span bitWidth=%d", bw, n, gotBW)
				}
			}

			compList := compressions[:1]
			if n == 257 || n == 8192 {
				compList = compressions
			}
			for _, comp := range compList {
				builder := NewGranuleBuilder(Config{Encoding: EncodingFORBitpack, Compression: comp})
				g, err := builder.BuildInt64(values)
				if err != nil {
					t.Fatalf("BuildInt64(bw=%d, n=%d, comp=%s): %v", bw, n, comp, err)
				}
				if g.Encoding != EncodingFORBitpack {
					t.Fatalf("BuildInt64 encoding=%s want %s", g.Encoding, EncodingFORBitpack)
				}
				wantRawBytes := forBitpackEncodedBytes(g.Min, g.Max, n)
				if g.RawBytes != wantRawBytes {
					t.Fatalf("bw=%d n=%d rawBytes=%d want %d", bw, n, g.RawBytes, wantRawBytes)
				}

				// 1. Full decode round-trip.
				decoded, err := reader.DecodeInt64(g)
				if err != nil {
					t.Fatalf("DecodeInt64(bw=%d, n=%d, comp=%s): %v", bw, n, comp, err)
				}
				if !slices.Equal(decoded, values) {
					t.Fatalf("DecodeInt64(bw=%d, n=%d, comp=%s) mismatch", bw, n, comp)
				}

				// 2. Streaming Int64Cursor round-trip.
				cur, err := reader.Int64Cursor(g)
				if err != nil {
					t.Fatalf("Int64Cursor(bw=%d, n=%d, comp=%s): %v", bw, n, comp, err)
				}
				for i, want := range values {
					got, err := cur.Next()
					if err != nil {
						t.Fatalf("Int64Cursor.Next(bw=%d, n=%d, row=%d): %v", bw, n, i, err)
					}
					if got != want {
						t.Fatalf("Int64Cursor.Next(bw=%d, n=%d, row=%d)=%d want %d", bw, n, i, got, want)
					}
				}
				if err := cur.Finish(); err != nil {
					t.Fatalf("Int64Cursor.Finish(bw=%d, n=%d): %v", bw, n, err)
				}

				// 3. O(1) DecodeInt64At spot checks (first, middle, last, odd indices).
				probeRows := []int{0, n / 2, n - 1}
				if n > 13 {
					probeRows = append(probeRows, 1, 7, 8, 9, 13)
				}
				for _, row := range probeRows {
					got, err := reader.DecodeInt64At(g, row)
					if err != nil {
						t.Fatalf("DecodeInt64At(bw=%d, n=%d, row=%d): %v", bw, n, row, err)
					}
					if got != values[row] {
						t.Fatalf("DecodeInt64At(bw=%d, n=%d, row=%d)=%d want %d", bw, n, row, got, values[row])
					}
				}

				// 4. FindInt64Row parity (present, duplicate, and absent targets).
				if comp == CompressionNone {
					targets := []int64{values[0], values[n-1]}
					if n > 3 {
						targets = append(targets, values[n/2])
					}
					if g.Min > math.MinInt64 {
						targets = append(targets, g.Min-1)
					}
					if g.Max < math.MaxInt64 {
						targets = append(targets, g.Max+1)
					}
					for _, target := range targets {
						wantIdx := -1
						wantDup := false
						for i, v := range values {
							if v == target {
								if wantIdx >= 0 {
									wantDup = true
									break
								}
								wantIdx = i
							}
						}
						gotIdx, gotDup, err := reader.FindInt64Row(g, target)
						if err != nil {
							t.Fatalf("FindInt64Row(bw=%d, n=%d, target=%d): %v", bw, n, target, err)
						}
						if gotIdx != wantIdx || gotDup != wantDup {
							t.Fatalf("FindInt64Row(bw=%d, n=%d, target=%d)=(%d,%v) want (%d,%v)", bw, n, target, gotIdx, gotDup, wantIdx, wantDup)
						}
					}
				}

				// 5. CountSumInt64 parity (exact sum OR exact overflow error).
				var wantSum int64
				wantOverflow := false
				for _, v := range values {
					if err := addCountSumInt64(&wantSum, v); err != nil {
						wantOverflow = true
						break
					}
				}
				gotCnt, gotSum, sumErr := reader.CountSumInt64(g)
				if wantOverflow {
					if sumErr == nil {
						t.Fatalf("CountSumInt64(bw=%d, n=%d): expected overflow error, got (%d,%d)", bw, n, gotCnt, gotSum)
					}
				} else {
					if sumErr != nil {
						t.Fatalf("CountSumInt64(bw=%d, n=%d): unexpected err: %v", bw, n, sumErr)
					}
					if gotCnt != n || gotSum != wantSum {
						t.Fatalf("CountSumInt64(bw=%d, n=%d)=(%d,%d) want (%d,%d)", bw, n, gotCnt, gotSum, n, wantSum)
					}
				}
			}
		}
	}
}

func TestFORBitpackEdgeCasesAndCountSumOverflow(t *testing.T) {
	// Zero rows decode/count/find cleanly.
	if enc := encodeFORBitpack(nil, nil); len(enc) != 0 {
		t.Fatalf("encodeFORBitpack(nil) len=%d want 0", len(enc))
	}
	if out, err := decodeFORBitpack(nil, nil, 0); err != nil || len(out) != 0 {
		t.Fatalf("decodeFORBitpack(rows=0)=(%v,%v) want empty,nil", out, err)
	}
	if _, err := decodeFORBitpack(nil, []byte{1}, 0); err == nil {
		t.Fatalf("decodeFORBitpack(rows=0, trailing) expected error")
	}
	if cnt, sum, err := countSumFORBitpack(nil, 0); err != nil || cnt != 0 || sum != 0 {
		t.Fatalf("countSumFORBitpack(rows=0)=(%d,%d,%v) want 0,0,nil", cnt, sum, err)
	}
	if idx, dup, err := findFORBitpackRow(nil, 0, 0); err != nil || idx != -1 || dup {
		t.Fatalf("findFORBitpackRow(rows=0)=(%d,%v,%v) want -1,false,nil", idx, dup, err)
	}

	// Extreme signed span: MinInt64 + MaxInt64 + negative values.
	extreme := []int64{math.MinInt64, math.MaxInt64, -1, 0, 1, math.MinInt64 + 1, math.MaxInt64 - 1}
	builder := NewGranuleBuilder(Config{Encoding: EncodingFORBitpack, Compression: CompressionNone})
	g, err := builder.BuildInt64(extreme)
	if err != nil {
		t.Fatalf("BuildInt64(extreme): %v", err)
	}
	var reader GranuleReader
	got, err := reader.DecodeInt64(g)
	if err != nil || !slices.Equal(got, extreme) {
		t.Fatalf("DecodeInt64(extreme)=(%v,%v) want %v", got, err, extreme)
	}
	cnt, sum, err := reader.CountSumInt64(g)
	if err != nil || cnt != len(extreme) || sum != -2 {
		t.Fatalf("CountSumInt64(extreme)=(%d,%d,%v) want (%d,-2,nil)", cnt, sum, err, len(extreme))
	}

	// Constant-block CountSumInt64 exact boundary and overflow tests.
	cases := []struct {
		name         string
		vals         []int64
		wantSum      int64
		wantOverflow bool
	}{
		{name: "const_min_half_exact", vals: []int64{math.MinInt64 / 2, math.MinInt64 / 2}, wantSum: math.MinInt64},
		{name: "const_min_half_overflow", vals: []int64{math.MinInt64/2 - 1, math.MinInt64/2 - 1}, wantOverflow: true},
		{name: "const_minint64_single", vals: []int64{math.MinInt64}, wantSum: math.MinInt64},
		{name: "const_minint64_two", vals: []int64{math.MinInt64, math.MinInt64}, wantOverflow: true},
		{name: "const_maxint64_two", vals: []int64{math.MaxInt64, math.MaxInt64}, wantOverflow: true},
		{name: "const_zero", vals: []int64{0, 0, 0, 0}, wantSum: 0},
		{name: "neg_narrow_range", vals: []int64{-500, -499, -495, -500, -492}, wantSum: -2486},
		{name: "bw8_overflow_near_max", vals: []int64{math.MaxInt64 - 10, math.MaxInt64 - 5, math.MaxInt64 - 2}, wantOverflow: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gr, err := builder.BuildInt64(tc.vals)
			if err != nil {
				t.Fatalf("BuildInt64: %v", err)
			}
			c, s, err := reader.CountSumInt64(gr)
			if tc.wantOverflow {
				if err == nil {
					t.Fatalf("expected overflow, got (%d,%d)", c, s)
				}
				return
			}
			if err != nil || c != len(tc.vals) || s != tc.wantSum {
				t.Fatalf("CountSumInt64=(%d,%d,%v) want (%d,%d,nil)", c, s, err, len(tc.vals), tc.wantSum)
			}
		})
	}
}

func TestFORBitpackCorruptAndTruncatedFailClosed(t *testing.T) {
	// 5 rows with 3-bit values -> 15 payload bits = 2 bytes, 1 unused high bit in byte 1.
	values := []int64{100, 107, 102, 105, 101}
	builder := NewGranuleBuilder(Config{Encoding: EncodingFORBitpack, Compression: CompressionNone})
	base, err := builder.BuildInt64(values)
	if err != nil {
		t.Fatalf("BuildInt64: %v", err)
	}
	orig := append([]byte(nil), base.Payload...)

	corruptCases := []struct {
		name    string
		mutate  func(raw []byte) []byte
		badRows int
	}{
		{name: "truncated_header", mutate: func(raw []byte) []byte { return append([]byte(nil), raw[:forBitpackHeaderBytes-1]...) }},
		{name: "invalid_version_0", mutate: func(raw []byte) []byte { c := append([]byte(nil), raw...); c[0] = 0; return c }},
		{name: "invalid_version_2", mutate: func(raw []byte) []byte { c := append([]byte(nil), raw...); c[0] = 2; return c }},
		{name: "invalid_bitwidth_65", mutate: func(raw []byte) []byte { c := append([]byte(nil), raw...); c[1] = 65; return c }},
		{name: "truncated_payload", mutate: func(raw []byte) []byte { return append([]byte(nil), raw[:len(raw)-1]...) }},
		{name: "trailing_byte", mutate: func(raw []byte) []byte { return append(append([]byte(nil), raw...), 0x00) }},
		{name: "nonzero_padding_bit", mutate: func(raw []byte) []byte { c := append([]byte(nil), raw...); c[len(c)-1] |= 0x80; return c }},
		{name: "bw0_with_extra_byte", mutate: func(raw []byte) []byte {
			c := make([]byte, forBitpackHeaderBytes+1)
			c[0] = forBitpackVersion
			c[1] = 0
			binary.LittleEndian.PutUint64(c[2:10], 42)
			return c
		}},
	}

	var reader GranuleReader
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			badPayload := tc.mutate(orig)
			rows := len(values)
			if tc.badRows > 0 {
				rows = tc.badRows
			}
			bad := EncodedGranule{
				Rows:        rows,
				HasMinMax:   false, // force payload decode instead of constant min==max shortcut
				Encoding:    EncodingFORBitpack,
				Compression: CompressionNone,
				RawBytes:    len(badPayload),
				StoredBytes: len(badPayload),
				PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(badPayload)},
				Payload:     badPayload,
			}
			if _, err := reader.DecodeInt64(bad); err == nil {
				t.Fatalf("DecodeInt64 succeeded on %s", tc.name)
			}
			if cur, err := reader.Int64Cursor(bad); err == nil {
				var curErr error
				for i := 0; i < rows; i++ {
					if _, e := cur.Next(); e != nil {
						curErr = e
						break
					}
				}
				if curErr == nil {
					curErr = cur.Finish()
				}
				if curErr == nil {
					t.Fatalf("Int64Cursor succeeded on %s", tc.name)
				}
			}
			if _, err := reader.DecodeInt64At(bad, 0); err == nil {
				t.Fatalf("DecodeInt64At succeeded on %s", tc.name)
			}
			if _, _, err := reader.FindInt64Row(bad, values[0]); err == nil {
				t.Fatalf("FindInt64Row succeeded on %s", tc.name)
			}
			if _, _, err := reader.CountSumInt64(bad); err == nil {
				t.Fatalf("CountSumInt64 succeeded on %s", tc.name)
			}
		})
	}
}

func TestFORBitpackPartImageRoundTripAndLayoutContract(t *testing.T) {
	const rows = 4096
	ids := make([]int64, rows)
	u32Vals := makeFORBitpackValues(32, rows, 0x1122334455667788)
	mixed := make([]int64, rows)
	rng := uint64(0xdeadbeefcafebabe)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		if i < 2048 {
			mixed[i] = int64(i * 3) // sorted block 0 -> delta_varint
		} else {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			mixed[i] = int64(rng & 0xffff) // unsorted 16-bit block 1 -> FORBitpack
		}
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "explicit_for", Type: ColumnTypeInt64, Encoding: EncodingFORBitpack},
			{Name: "auto_mixed", Type: ColumnTypeInt64}, // Encoding == 0 -> non-expansion guard
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 2048},
		Compression:       ColumnCompressionPolicy{Default: CompressionZSTD},
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":           ids,
			"explicit_for": u32Vals,
			"auto_mixed":   mixed,
		},
	}
	part, err := BuildColumnPart(901, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{
			"id":           "int64",
			"explicit_for": "int64",
			"auto_mixed":   "int64",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsedImg, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	cert, err := CertifyColumnPartLayoutContractFromImage(parsedImg)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	for _, colName := range []string{"explicit_for", "auto_mixed"} {
		c, ok := cert.Column(colName)
		if !ok {
			t.Fatalf("missing certified column %q", colName)
		}
		if !c.StreamingCertified || !c.StatsCertified || !c.PruningCertified {
			t.Fatalf("column %q contract=%+v want streaming+stats+pruning certified", colName, c)
		}
	}
	reopened, err := ColumnPartFromImage(parsedImg)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	var reader GranuleReader
	for colName, want := range map[string][]int64{"explicit_for": u32Vals, "auto_mixed": mixed} {
		col := reopened.Columns[colName]
		var got []int64
		for _, blk := range col.Blocks {
			vals, err := reader.DecodeInt64(blk.Granule)
			if err != nil {
				t.Fatalf("DecodeInt64(%s): %v", colName, err)
			}
			got = append(got, vals...)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("reopened %s mismatch", colName)
		}
	}
}

func TestInt64UniversalNonExpansionAndNarrowBitpacking(t *testing.T) {
	const blockRows = 4096
	const totalRows = blockRows * 2

	ids := make([]int64, totalRows)
	rand63 := make([]int64, totalRows)
	rand64 := make([]int64, totalRows)
	unsorted31 := make([]int64, totalRows)
	unsorted15 := make([]int64, totalRows)
	unsortedSigned32 := make([]int64, totalRows)
	unsortedSigned16 := make([]int64, totalRows)
	regimeShift := make([]int64, totalRows)
	midBlockShift := make([]int64, totalRows)

	state := uint64(0x6a09e667f3bcc908)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i)
		rand63[i] = int64(next() & ((1 << 63) - 1))
		rand64[i] = int64(next())
		unsorted31[i] = int64(next() & ((1 << 31) - 1))
		unsorted15[i] = int64(next() & ((1 << 15) - 1))
		unsortedSigned32[i] = int64(int32(next()))
		unsortedSigned16[i] = int64(int16(next()))
		if i < blockRows {
			// Block 0: sorted sequence (triggers delta_varint/RLE memo)
			regimeShift[i] = int64(i)
		} else {
			// Block 1: 63-bit random (must re-probe / non-expand immediately)
			regimeShift[i] = int64(next() & ((1 << 63) - 1))
		}
		// Mid-block shift: first 2048 rows of each block are constant, remainder 63-bit random.
		if i%blockRows < autoCodecJointSampleMaxRows {
			midBlockShift[i] = 7
		} else {
			midBlockShift[i] = int64(next() & ((1 << 63) - 1))
		}
	}

	modes := []struct {
		name        string
		compression ColumnCompressionPolicy
	}{
		{name: "concrete_none", compression: ColumnCompressionPolicy{Default: CompressionNone}},
		{name: "concrete_zstd", compression: ColumnCompressionPolicy{Default: CompressionZSTD}},
		{name: "autocodec_balanced", compression: ColumnCompressionPolicy{AutoCodec: true, AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true}}},
		{name: "autocodec_speed", compression: ColumnCompressionPolicy{AutoCodec: true, AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecSpeed, Goal: compresspolicy.GoalWriteSpeed, HasGoal: true}}},
		{name: "autocodec_density", compression: ColumnCompressionPolicy{AutoCodec: true, AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecDensity, Goal: compresspolicy.GoalStorageDense, HasGoal: true}}},
	}

	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":          ids,
			"rand63":      rand63,
			"rand64":      rand64,
			"u31":         unsorted31,
			"u15":         unsorted15,
			"s32":         unsortedSigned32,
			"s16":         unsortedSigned16,
			"shift":       regimeShift,
			"mid_shift":   midBlockShift,
			"pinned_dvar": rand63,
		},
	}

	var reader GranuleReader
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "rand63", Type: ColumnTypeInt64},
					{Name: "rand64", Type: ColumnTypeInt64},
					{Name: "u31", Type: ColumnTypeInt64},
					{Name: "u15", Type: ColumnTypeInt64},
					{Name: "s32", Type: ColumnTypeInt64},
					{Name: "s16", Type: ColumnTypeInt64},
					{Name: "shift", Type: ColumnTypeInt64},
					{Name: "mid_shift", Type: ColumnTypeInt64},
					{Name: "pinned_dvar", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows},
				Compression:       mode.compression,
			}
			part, err := BuildColumnPart(1001, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(%s): %v", mode.name, err)
			}

			// 1. Explicit pinned EncodingDeltaVarint must NOT be overridden.
			for bi, blk := range part.Columns["pinned_dvar"].Blocks {
				if blk.Descriptor.Encoding != EncodingDeltaVarint {
					t.Fatalf("pinned_dvar block %d encoding=%s want %s", bi, blk.Descriptor.Encoding, EncodingDeltaVarint)
				}
			}

			// 2. 63-bit, 64-bit, regime-shift, and mid-block-shift blocks NEVER exceed 8 * rows.
			for _, colName := range []string{"rand63", "rand64", "shift", "mid_shift"} {
				col := part.Columns[colName]
				for bi, blk := range col.Blocks {
					maxAllowed := blk.Descriptor.RowCount * 8
					if blk.Descriptor.StoredBytes > maxAllowed {
						t.Fatalf("%s block %d enc=%s comp=%s stored=%d exceeds 8*rows=%d",
							colName, bi, blk.Descriptor.Encoding, blk.Descriptor.Compression, blk.Descriptor.StoredBytes, maxAllowed)
					}
				}
			}

			// 3. Unsorted narrow 31-bit / 15-bit int64 blocks pack to <= 4*rows / <= 2*rows bytes.
			for bi, blk := range part.Columns["u31"].Blocks {
				if blk.Descriptor.StoredBytes > blk.Descriptor.RowCount*4 {
					t.Fatalf("u31 block %d enc=%s comp=%s stored=%d exceeds 4*rows=%d",
						bi, blk.Descriptor.Encoding, blk.Descriptor.Compression, blk.Descriptor.StoredBytes, blk.Descriptor.RowCount*4)
				}
			}
			for bi, blk := range part.Columns["u15"].Blocks {
				if blk.Descriptor.StoredBytes > blk.Descriptor.RowCount*2 {
					t.Fatalf("u15 block %d enc=%s comp=%s stored=%d exceeds 2*rows=%d",
						bi, blk.Descriptor.Encoding, blk.Descriptor.Compression, blk.Descriptor.StoredBytes, blk.Descriptor.RowCount*2)
				}
			}
			// Full-span signed 32-bit / 16-bit pack to <= 4*rows + 10 / <= 2*rows + 10.
			for bi, blk := range part.Columns["s32"].Blocks {
				if blk.Descriptor.StoredBytes > blk.Descriptor.RowCount*4+forBitpackHeaderBytes {
					t.Fatalf("s32 block %d enc=%s comp=%s stored=%d exceeds 4*rows+10=%d",
						bi, blk.Descriptor.Encoding, blk.Descriptor.Compression, blk.Descriptor.StoredBytes, blk.Descriptor.RowCount*4+forBitpackHeaderBytes)
				}
			}
			for bi, blk := range part.Columns["s16"].Blocks {
				if blk.Descriptor.StoredBytes > blk.Descriptor.RowCount*2+forBitpackHeaderBytes {
					t.Fatalf("s16 block %d enc=%s comp=%s stored=%d exceeds 2*rows+10=%d",
						bi, blk.Descriptor.Encoding, blk.Descriptor.Compression, blk.Descriptor.StoredBytes, blk.Descriptor.RowCount*2+forBitpackHeaderBytes)
				}
			}

			// 4. Full part image round-trip + exact value parity across every column.
			logicalTypes := make(map[string]string, len(batch.Columns))
			for colName := range batch.Columns {
				logicalTypes[colName] = "int64"
			}
			img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				LayoutLogicalTypes: logicalTypes,
			})
			if err != nil {
				t.Fatalf("BuildColumnPartImage(%s): %v", mode.name, err)
			}
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage(%s): %v", mode.name, err)
			}
			reopened, err := ColumnPartFromImage(parsed)
			if err != nil {
				t.Fatalf("ColumnPartFromImage(%s): %v", mode.name, err)
			}
			for colName, want := range batch.Columns {
				var got []int64
				for _, blk := range reopened.Columns[colName].Blocks {
					vals, err := reader.DecodeInt64(blk.Granule)
					if err != nil {
						t.Fatalf("DecodeInt64(%s.%s): %v", mode.name, colName, err)
					}
					got = append(got, vals...)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("value mismatch for %s.%s", mode.name, colName)
				}
			}
		})
	}
}

func TestFORBitpackOffsetWrapFailClosedAndFull64BitRange(t *testing.T) {
	var reader GranuleReader

	// (a) Corrupt FOR payloads whose offset wraps past MaxInt64 (minVal=MaxInt64, offset=1)
	// must fail closed across bulk decode, point decode, cursor, lookup, and CountSumInt64.
	wrapCases := []struct {
		name     string
		bitWidth uint8
		rows     int
		payload  []byte
	}{
		{
			name:     "bw1_min_maxint64_offset1",
			bitWidth: 1,
			rows:     2,
			// row0=0 (MaxInt64), row1=1 (wraps to MinInt64) -> 0b10 = 0x02
			payload: []byte{0x02},
		},
		{
			name:     "bw8_min_maxint64_offset1",
			bitWidth: 8,
			rows:     2,
			payload:  []byte{0x00, 0x01},
		},
		{
			name:     "bw64_min_maxint64_offset1",
			bitWidth: 64,
			rows:     2,
			payload:  []byte{0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0},
		},
	}

	for _, tc := range wrapCases {
		t.Run(tc.name, func(t *testing.T) {
			raw := make([]byte, forBitpackHeaderBytes+len(tc.payload))
			raw[0] = forBitpackVersion
			raw[1] = tc.bitWidth
			binary.LittleEndian.PutUint64(raw[2:10], uint64(math.MaxInt64))
			copy(raw[forBitpackHeaderBytes:], tc.payload)

			bad := EncodedGranule{
				Rows:        tc.rows,
				HasMinMax:   false,
				Encoding:    EncodingFORBitpack,
				Compression: CompressionNone,
				RawBytes:    len(raw),
				StoredBytes: len(raw),
				PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(raw)},
				Payload:     raw,
			}

			if _, err := reader.DecodeInt64(bad); err == nil {
				t.Fatalf("DecodeInt64 accepted wrapped offset")
			}
			if _, err := reader.DecodeInt64At(bad, 1); err == nil {
				t.Fatalf("DecodeInt64At(row=1) accepted wrapped offset")
			}
			if _, _, err := reader.FindInt64Row(bad, math.MinInt64); err == nil {
				t.Fatalf("FindInt64Row(MinInt64) accepted wrapped offset")
			}
			if _, _, err := reader.FindInt64Row(bad, math.MaxInt64); err == nil {
				t.Fatalf("FindInt64Row(MaxInt64) accepted wrapped offset")
			}
			cur, err := reader.Int64Cursor(bad)
			if err == nil {
				var curErr error
				for i := 0; i < tc.rows; i++ {
					if _, e := cur.Next(); e != nil {
						curErr = e
						break
					}
				}
				if curErr == nil {
					t.Fatalf("Int64Cursor accepted wrapped offset")
				}
			}
			if _, _, err := reader.CountSumInt64(bad); err == nil {
				t.Fatalf("CountSumInt64 accepted wrapped offset")
			}
		})
	}

	// (b) A valid 64-bit frame spanning the full [math.MinInt64, math.MaxInt64]
	// range has minVal=math.MinInt64 so every uint64 offset is valid and decodes cleanly.
	fullSpan := []int64{math.MinInt64, math.MaxInt64, 0, -1, 1, math.MinInt64 + 7, math.MaxInt64 - 7}
	builder := NewGranuleBuilder(Config{Encoding: EncodingFORBitpack, Compression: CompressionNone})
	g, err := builder.BuildInt64(fullSpan)
	if err != nil {
		t.Fatalf("BuildInt64(fullSpan): %v", err)
	}
	if got, err := reader.DecodeInt64(g); err != nil || !slices.Equal(got, fullSpan) {
		t.Fatalf("DecodeInt64(fullSpan)=(%v,%v) want %v", got, err, fullSpan)
	}
	for i, want := range fullSpan {
		got, err := reader.DecodeInt64At(g, i)
		if err != nil || got != want {
			t.Fatalf("DecodeInt64At(fullSpan, %d)=(%d,%v) want (%d,nil)", i, got, err, want)
		}
		idx, dup, err := reader.FindInt64Row(g, want)
		if err != nil || idx != i || dup {
			t.Fatalf("FindInt64Row(fullSpan, %d)=(%d,%v,%v) want (%d,false,nil)", want, idx, dup, err, i)
		}
	}
	cur, err := reader.Int64Cursor(g)
	if err != nil {
		t.Fatalf("Int64Cursor(fullSpan): %v", err)
	}
	for i, want := range fullSpan {
		got, err := cur.Next()
		if err != nil || got != want {
			t.Fatalf("Int64Cursor.Next(fullSpan, %d)=(%d,%v) want (%d,nil)", i, got, err, want)
		}
	}
	if err := cur.Finish(); err != nil {
		t.Fatalf("Int64Cursor.Finish(fullSpan): %v", err)
	}
	if cnt, sum, err := reader.CountSumInt64(g); err != nil || cnt != len(fullSpan) || sum != -2 {
		t.Fatalf("CountSumInt64(fullSpan)=(%d,%d,%v) want (%d,-2,nil)", cnt, sum, err, len(fullSpan))
	}
}

func TestFORBitpackConstantPointDecodeValidatesMalformedHeader(t *testing.T) {
	var reader GranuleReader
	badPayload := make([]byte, forBitpackHeaderBytes)
	badPayload[0] = 0xFF // invalid FOR version
	badPayload[1] = 0
	binary.LittleEndian.PutUint64(badPayload[2:10], 42)

	bad := EncodedGranule{
		Rows:         16,
		HasMinMax:    true,
		Min:          42,
		Max:          42,
		NullCount:    0,
		DefaultCount: 0,
		Encoding:     EncodingFORBitpack,
		Compression:  CompressionNone,
		RawBytes:     len(badPayload),
		StoredBytes:  len(badPayload),
		PayloadRef:   PayloadRef{Kind: PayloadRefInline, Length: len(badPayload)},
		Payload:      badPayload,
	}
	if v, err := reader.DecodeInt64At(bad, 0); err == nil {
		t.Fatalf("DecodeInt64At returned (%d, nil) on constant FOR granule with malformed header; want error", v)
	}
}

func TestFORBitpackFullBlockWidthCapEnforced(t *testing.T) {
	const blockRows = 4096
	const totalRows = blockRows * 2

	ids := make([]int64, totalRows)
	// Block 0: first 2048 rows narrow 16-bit (so FOR wins the 2048-row sample),
	// remaining 2048 rows wide 63-bit random (widens full block to 63 bits > 56).
	// Block 1: pure wide 63-bit random (tests memoized path too).
	sampleShift := make([]int64, totalRows)
	// Memo shift: Block 0 is pure narrow 16-bit (FOR memoized), Block 1 widens to 63-bit.
	memoShift := make([]int64, totalRows)

	state := uint64(0x13579bdf2468ace0)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i)
		if i < autoCodecJointSampleMaxRows {
			sampleShift[i] = int64(next() & 0xffff)
		} else {
			sampleShift[i] = int64(next() & ((1 << 63) - 1))
		}
		if i < blockRows {
			memoShift[i] = int64(next() & 0xffff)
		} else {
			memoShift[i] = int64(next() & ((1 << 63) - 1))
		}
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "sample_shift", Type: ColumnTypeInt64},
			{Name: "memo_shift", Type: ColumnTypeInt64},
			{Name: "explicit_for", Type: ColumnTypeInt64, Encoding: EncodingFORBitpack},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true},
		},
	}
	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":           ids,
			"sample_shift": sampleShift,
			"memo_shift":   memoShift,
			"explicit_for": sampleShift,
		},
	}
	part, err := BuildColumnPart(208101, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	for bi, blk := range part.Columns["sample_shift"].Blocks {
		if blk.Descriptor.Encoding == EncodingFORBitpack {
			t.Fatalf("sample_shift block %d retained EncodingFORBitpack despite 63-bit full-block width", bi)
		}
	}
	if got := part.Columns["memo_shift"].Blocks[0].Descriptor.Encoding; got != EncodingFORBitpack {
		t.Fatalf("memo_shift block 0 encoding=%s want %s", got, EncodingFORBitpack)
	}
	if got := part.Columns["memo_shift"].Blocks[1].Descriptor.Encoding; got == EncodingFORBitpack {
		t.Fatalf("memo_shift block 1 retained EncodingFORBitpack despite 63-bit full-block width")
	}
	for bi, blk := range part.Columns["explicit_for"].Blocks {
		if blk.Descriptor.Encoding != EncodingFORBitpack {
			t.Fatalf("explicit_for block %d encoding=%s want %s", bi, blk.Descriptor.Encoding, EncodingFORBitpack)
		}
	}

	var reader GranuleReader
	for colName, want := range batch.Columns {
		var got []int64
		for _, blk := range part.Columns[colName].Blocks {
			vals, err := reader.DecodeInt64(blk.Granule)
			if err != nil {
				t.Fatalf("DecodeInt64(%s): %v", colName, err)
			}
			got = append(got, vals...)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("round-trip mismatch for %s", colName)
		}
	}
}

func TestFORBitpackReprobesRawHoldoffOnNarrowBlock(t *testing.T) {
	const blockRows = 4096
	const totalRows = blockRows * 3

	ids := make([]int64, totalRows)
	vals := make([]int64, totalRows)
	state := uint64(0x243f6a8885a308d3)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i)
		if i < blockRows*2 {
			// Blocks 0 and 1: two incompressible 63-bit random blocks so AutoCodec
			// enters EncodingRawInt64 holdoff (incompressibleStreak == 2).
			vals[i] = int64(next() & ((1 << 63) - 1))
		} else {
			// Block 2: immediately becomes unsorted narrow 16-bit integers during holdoff.
			vals[i] = int64(next() & 0xffff)
		}
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "v", Type: ColumnTypeInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true},
		},
	}
	part, err := BuildColumnPart(208102, opts, Batch{
		Rows:    totalRows,
		Columns: map[string][]int64{"id": ids, "v": vals},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	col := part.Columns["v"]
	if len(col.Blocks) != 3 {
		t.Fatalf("expected 3 blocks, got %d", len(col.Blocks))
	}
	for bi := 0; bi < 2; bi++ {
		if got := col.Blocks[bi].Descriptor.Encoding; got != EncodingRawInt64 {
			t.Fatalf("wide block %d encoding=%s want %s", bi, got, EncodingRawInt64)
		}
	}
	narrow := col.Blocks[2].Descriptor
	if narrow.Encoding != EncodingFORBitpack {
		t.Fatalf("narrow block 2 during raw holdoff encoding=%s want %s (stored=%d)", narrow.Encoding, EncodingFORBitpack, narrow.StoredBytes)
	}
	if narrow.StoredBytes > blockRows*2+forBitpackHeaderBytes {
		t.Fatalf("narrow block 2 stored=%d exceeds 2*rows+10=%d", narrow.StoredBytes, blockRows*2+forBitpackHeaderBytes)
	}

	var reader GranuleReader
	var got []int64
	for _, blk := range col.Blocks {
		decoded, err := reader.DecodeInt64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64: %v", err)
		}
		got = append(got, decoded...)
	}
	if !slices.Equal(got, vals) {
		t.Fatalf("round-trip mismatch on wide-wide-narrow blocks")
	}
}

func BenchmarkFORBitpackVsDeltaVarintDecode(b *testing.B) {
	const rows = DefaultRowsPerGranule // 8192
	datasets := []struct {
		name     string
		values   []int64
		benchSum bool
	}{
		{name: "rand32", values: makeFORBitpackValues(32, rows, 0x123456789abcdef0), benchSum: true},
		{name: "rand16", values: makeFORBitpackValues(16, rows, 0xfedcba9876543210), benchSum: true},
		{name: "rand63", values: makeFORBitpackValues(63, rows, 0x55555555aaaaaaa0), benchSum: false},
	}
	encodings := []Encoding{EncodingFORBitpack, EncodingDeltaVarint, EncodingRawInt64}

	for _, ds := range datasets {
		for _, enc := range encodings {
			builder := NewGranuleBuilder(Config{Encoding: enc, Compression: CompressionNone})
			g, err := builder.BuildInt64(ds.values)
			if err != nil {
				b.Fatalf("BuildInt64(%s/%s): %v", ds.name, enc, err)
			}
			g.Payload = append([]byte(nil), g.Payload...)

			b.Run(ds.name+"/"+enc.String()+"/decode", func(b *testing.B) {
				var reader GranuleReader
				dst := make([]int64, rows)
				b.SetBytes(int64(rows * 8))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := reader.DecodeInt64Into(dst[:0], g)
					if err != nil || len(out) != rows {
						b.Fatalf("DecodeInt64Into: len=%d err=%v", len(out), err)
					}
					dst = out
				}
				b.ReportMetric(float64(g.StoredBytes)/float64(rows), "B/row")
			})

			if ds.benchSum {
				b.Run(ds.name+"/"+enc.String()+"/sum", func(b *testing.B) {
					var reader GranuleReader
					b.SetBytes(int64(rows * 8))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						cnt, _, err := reader.CountSumInt64(g)
						if err != nil || cnt != rows {
							b.Fatalf("CountSumInt64: cnt=%d err=%v", cnt, err)
						}
					}
					b.ReportMetric(float64(g.StoredBytes)/float64(rows), "B/row")
				})
			}
		}
	}
}

func TestFORBitpackLateOutlierReconsidersCompactEncodings(t *testing.T) {
	const blockRows = 4096
	ids := make([]int64, blockRows)
	vals := make([]int64, blockRows)
	// First 2,048 rows: narrow 16-bit unsorted-ish values so FORBitpack wins the
	// sample probe (small span, modest runs).
	// Remaining 2,048 rows: long constant runs plus a single >56-bit outlier past
	// row 2,048 that disqualifies FORBitpack on the full block while RLE/Delta/PCO
	// compresses far smaller than RawInt64.
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; i < blockRows; i++ {
		ids[i] = int64(i)
		if i < 2048 {
			state ^= state << 13
			state ^= state >> 7
			state ^= state << 17
			// Small 2-element bursts of 8-bit values: FORBitpack (1 byte/row) beats RLE on the sample.
			vals[i] = int64(state & 0xff)
		} else {
			vals[i] = 42
		}
	}
	vals[3500] = int64(1) << 60

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "v", Type: ColumnTypeInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced, Goal: compresspolicy.GoalBalanced, HasGoal: true},
		},
	}
	// 1. Confirm the sampled prefix (2,048 rows) actually selects FORBitpack so
	//    the full-block test proves the late-outlier retry path is exercised.
	sampleOpts := opts
	sampleOpts.PartPolicy = ColumnPartPolicy{RowsPerGranule: autoCodecJointSampleMaxRows}
	samplePart, err := BuildColumnPart(208500, sampleOpts, Batch{
		Rows:    autoCodecJointSampleMaxRows,
		Columns: map[string][]int64{"id": ids[:autoCodecJointSampleMaxRows], "v": vals[:autoCodecJointSampleMaxRows]},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart(sample): %v", err)
	}
	if got := samplePart.Columns["v"].Blocks[0].Descriptor.Encoding; got != EncodingFORBitpack {
		t.Fatalf("sample prefix encoding=%s want %s", got, EncodingFORBitpack)
	}

	// 2. Compare against the old fallback: RawInt64 with physical AutoCodec.
	rawOpts := opts
	rawOpts.Columns = []ColumnDefinition{
		{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
		{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
	}
	rawPart, err := BuildColumnPart(208502, rawOpts, Batch{
		Rows:    blockRows,
		Columns: map[string][]int64{"id": ids, "v": vals},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart(raw): %v", err)
	}
	rawDesc := rawPart.Columns["v"].Blocks[0].Descriptor

	part, err := BuildColumnPart(208501, opts, Batch{
		Rows:    blockRows,
		Columns: map[string][]int64{"id": ids, "v": vals},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	blk := part.Columns["v"].Blocks[0]
	desc := blk.Descriptor
	if desc.Encoding == EncodingFORBitpack {
		t.Fatalf("expected FORBitpack disqualified on >56-bit late outlier")
	}
	if desc.Encoding == EncodingRawInt64 {
		t.Fatalf("expected compact non-FOR logical encoding instead of RawInt64 (enc=%s comp=%s stored=%d rawAutoStored=%d)",
			desc.Encoding, desc.Compression, desc.StoredBytes, rawDesc.StoredBytes)
	}
	if desc.StoredBytes >= rawDesc.StoredBytes {
		t.Fatalf("expected reconsidered encoding (%s/%s, %d B) strictly smaller than auto-compressed RawInt64 (%s, %d B)",
			desc.Encoding, desc.Compression, desc.StoredBytes, rawDesc.Compression, rawDesc.StoredBytes)
	}
	var reader GranuleReader
	got, err := reader.DecodeInt64(blk.Granule)
	if err != nil || len(got) != blockRows {
		t.Fatalf("DecodeInt64: len=%d err=%v", len(got), err)
	}
	for i := range vals {
		if got[i] != vals[i] {
			t.Fatalf("row %d: got=%d want=%d", i, got[i], vals[i])
		}
	}
}
