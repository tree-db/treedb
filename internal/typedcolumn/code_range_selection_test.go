package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"
)

func expectedCodeRangeRows(codes []uint32, selection RowSelection, lowCode, highCode uint32) []int {
	if lowCode > highCode {
		return nil
	}
	rows := selection.AppendRows(nil)
	out := rows[:0]
	for _, row := range rows {
		c := codes[row]
		if c >= lowCode && c <= highCode {
			out = append(out, row)
		}
	}
	return out
}

func makeCodeRangeSelections(n int) []struct {
	name string
	sel  RowSelection
} {
	if n == 0 {
		return []struct {
			name string
			sel  RowSelection
		}{
			{name: "empty", sel: mustCodeSelection(NewEmptyRowSelection(0))},
			{name: "all", sel: mustCodeSelection(NewAllRowSelection(0))},
		}
	}
	var out []struct {
		name string
		sel  RowSelection
	}
	out = append(out,
		struct {
			name string
			sel  RowSelection
		}{name: "empty", sel: mustCodeSelection(NewEmptyRowSelection(n))},
		struct {
			name string
			sel  RowSelection
		}{name: "all", sel: mustCodeSelection(NewAllRowSelection(n))},
	)
	// Aligned range start (start % 64 == 0).
	if n > 64 {
		out = append(out, struct {
			name string
			sel  RowSelection
		}{name: "range_aligned", sel: mustCodeSelection(NewRangeRowSelection(n, 64, min(n, 64+min(n-64, 193))))})
	} else {
		out = append(out, struct {
			name string
			sel  RowSelection
		}{name: "range_aligned", sel: mustCodeSelection(NewRangeRowSelection(n, 0, n))})
	}
	// Unaligned range start (start % 64 != 0).
	if n >= 3 {
		start := min(7, n-1)
		end := max(start+1, n-1)
		out = append(out, struct {
			name string
			sel  RowSelection
		}{name: "range_unaligned", sel: mustCodeSelection(NewRangeRowSelection(n, start, end))})
	}
	// Multiple ranges mixing aligned and unaligned starts, including within-word and cross-word spans.
	if n >= 10 {
		var ranges []RowRange
		ranges = append(ranges, RowRange{Start: 1, End: min(5, n)})
		if n > 12 {
			ranges = append(ranges, RowRange{Start: 7, End: min(12, n)})
		}
		if n > 64 {
			ranges = append(ranges, RowRange{Start: 64, End: min(97, n)})
		}
		if n > 130 {
			ranges = append(ranges, RowRange{Start: 101, End: min(130, n)})
		}
		if n > 8200 {
			ranges = append(ranges, RowRange{Start: 8189, End: min(8257, n)})
		}
		out = append(out, struct {
			name string
			sel  RowSelection
		}{name: "ranges", sel: mustCodeSelection(NewRangesRowSelection(n, ranges))})
	}
	// Sparse selection.
	var sparse []int
	step := max(1, n/17)
	for i := 0; i < n; i += step {
		sparse = append(sparse, i)
	}
	if len(sparse) > 0 && sparse[len(sparse)-1] != n-1 {
		sparse = append(sparse, n-1)
	}
	out = append(out, struct {
		name string
		sel  RowSelection
	}{name: "sparse", sel: mustCodeSelection(NewSparseRowSelection(n, sparse))})

	// Bitmap selection.
	bm := make([]uint64, rowSelectionBitmapWords(n))
	for i := 0; i < n; i++ {
		if (i%3 == 0) || (i%17 == 1) || i == n-1 {
			bm[i/64] |= uint64(1) << uint(i%64)
		}
	}
	out = append(out, struct {
		name string
		sel  RowSelection
	}{name: "bitmap", sel: mustCodeSelection(NewBitmapRowSelection(n, bm))})

	return out
}

func makeDeterministicCodes(n int, cardinality uint32, maxVal uint32) []uint32 {
	codes := make([]uint32, n)
	if n == 0 || maxVal == 0 {
		return codes
	}
	limit := min(cardinality, maxVal)
	x := uint32(0x9e3779b9)
	for i := range codes {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		codes[i] = x % limit
	}
	// Ensure boundary values 0 and limit-1 appear when n >= 2.
	if n >= 1 {
		codes[0] = 0
	}
	if n >= 2 {
		codes[n-1] = limit - 1
	}
	return codes
}

func TestCodeRangeSelectionParityWidthsAndPFOR(t *testing.T) {
	type codecSpec struct {
		name        string
		encoding    Encoding
		cardinality uint32
		maxVal      uint32
		wantWidth   byte // 0 for PFOR
		queries     [][2]uint32
	}
	specs := []codecSpec{
		{
			name:        "w1_card16",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 16,
			maxVal:      16,
			wantWidth:   1,
			queries: [][2]uint32{
				{0, 0},
				{0, 15},
				{0, 100},
				{3, 11},
				{15, 15},
				{15, 255},
				{16, 20},
				{10, 5},
				{0, math.MaxUint32},
			},
		},
		{
			name:        "w1_card255",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 255,
			maxVal:      255,
			wantWidth:   1,
			queries: [][2]uint32{
				{0, 0},
				{0, 254},
				{0, 255},
				{50, 200},
				{254, 254},
				{255, 255},
				{200, 100},
			},
		},
		{
			name:        "w1_card256",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 256,
			maxVal:      256,
			wantWidth:   1,
			queries: [][2]uint32{
				{0, 0},
				{0, 255},
				{0, 300},
				{64, 191},
				{255, 255},
				{256, 300},
				{128, 64},
			},
		},
		{
			name:        "w1_card300_narrow_stored",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 300,
			maxVal:      256, // keeps stored width == 1 while cardinality > 256
			wantWidth:   1,
			queries: [][2]uint32{
				{0, 299},
				{100, 299},
				{255, 299},
				{256, 299},
				{260, 290},
				{300, 400},
			},
		},
		{
			name:        "w2_card300",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 300,
			maxVal:      300,
			wantWidth:   2,
			queries: [][2]uint32{
				{0, 0},
				{0, 299},
				{0, 1000},
				{120, 260},
				{299, 299},
				{300, 500},
				{200, 100},
			},
		},
		{
			name:        "w2_card65535",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 65535,
			maxVal:      65535,
			wantWidth:   2,
			queries: [][2]uint32{
				{0, 0},
				{0, 65534},
				{0, 65535},
				{10000, 50000},
				{65534, 65534},
				{65535, 65535},
				{50000, 10000},
			},
		},
		{
			name:        "w2_card65536",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 65536,
			maxVal:      65536,
			wantWidth:   2,
			queries: [][2]uint32{
				{0, 0},
				{0, 65535},
				{0, 70000},
				{1024, 65000},
				{65535, 65535},
				{65536, 70000},
				{40000, 10000},
			},
		},
		{
			name:        "w2_card70000_narrow_stored",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 70000,
			maxVal:      65536, // keeps stored width == 2 while cardinality > 65536
			wantWidth:   2,
			queries: [][2]uint32{
				{0, 69999},
				{30000, 69999},
				{65535, 69999},
				{65536, 69999},
				{70000, 80000},
			},
		},
		{
			name:        "w4_card70000",
			encoding:    EncodingLowCardinalityUint32,
			cardinality: 70000,
			maxVal:      70000,
			wantWidth:   4,
			queries: [][2]uint32{
				{0, 0},
				{0, 69999},
				{0, math.MaxUint32},
				{1000, 66000},
				{65536, 69999},
				{69999, 69999},
				{70000, 80000},
				{66000, 1000},
			},
		},
		{
			name:        "pfor_card300",
			encoding:    EncodingUint32PFOR,
			cardinality: 300,
			maxVal:      300,
			wantWidth:   0,
			queries: [][2]uint32{
				{0, 0},
				{0, 299},
				{0, 1000},
				{42, 211},
				{299, 299},
				{300, 400},
				{211, 42},
			},
		},
	}

	rowCounts := []int{1, 2, 7, 31, 63, 64, 65, 127, 128, 129, 200, 8192, 8257}

	var reader GranuleReader
	var scratch Uint32CodeSelectionScratch

	for _, spec := range specs {
		t.Run(spec.name, func(t *testing.T) {
			builder := NewGranuleBuilder(Config{Encoding: spec.encoding, Compression: CompressionNone})
			for _, n := range rowCounts {
				codes := makeDeterministicCodes(n, spec.cardinality, spec.maxVal)
				granule, err := builder.BuildUint32Codes(codes, spec.cardinality)
				if err != nil {
					t.Fatalf("n=%d BuildUint32Codes: %v", n, err)
				}
				if spec.wantWidth != 0 && n >= 2 && granule.Payload[0] != spec.wantWidth {
					t.Fatalf("n=%d width=%d want %d", n, granule.Payload[0], spec.wantWidth)
				}
				selections := makeCodeRangeSelections(n)
				for _, s := range selections {
					for _, q := range spec.queries {
						low, high := q[0], q[1]
						wantRows := expectedCodeRangeRows(codes, s.sel, low, high)

						gotCount, err := reader.CountUint32CodeRange(granule, s.sel, low, high)
						if err != nil {
							t.Fatalf("n=%d sel=%s [%d,%d] CountUint32CodeRange: %v", n, s.name, low, high, err)
						}
						if gotCount != len(wantRows) {
							t.Fatalf("n=%d sel=%s [%d,%d] CountUint32CodeRange=%d want %d", n, s.name, low, high, gotCount, len(wantRows))
						}

						gotSel, err := reader.SelectUint32CodeRange(granule, s.sel, low, high, &scratch)
						if err != nil {
							t.Fatalf("n=%d sel=%s [%d,%d] SelectUint32CodeRange: %v", n, s.name, low, high, err)
						}
						if gotRows := gotSel.AppendRows(nil); !equalCodeRows(gotRows, wantRows) {
							t.Fatalf("n=%d sel=%s [%d,%d] SelectUint32CodeRange len=%d want %d shape=%+v", n, s.name, low, high, len(gotRows), len(wantRows), gotSel.Shape())
						}
					}
				}
			}
		})
	}
}

func TestCodeRangeSelectionEveryLength0To200(t *testing.T) {
	builder := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
	var reader GranuleReader
	var scratch Uint32CodeSelectionScratch

	for _, tc := range []struct {
		name  string
		width byte
		card  uint32
	}{
		{name: "w1_card255", width: 1, card: 255},
		{name: "w1_card256", width: 1, card: 256},
		{name: "w2_card65535", width: 2, card: 65535},
		{name: "w2_card65536", width: 2, card: 65536},
	} {
		t.Run(tc.name, func(t *testing.T) {
			low := tc.card / 4
			high := (tc.card * 3) / 4
			// Verify n = 0 with an empty raw granule.
			g0 := makeRawCodeGranule(tc.width, tc.card, nil)
			emptySel0 := mustCodeSelection(NewEmptyRowSelection(0))
			if c, err := reader.CountUint32CodeRange(g0, emptySel0, low, high); err != nil || c != 0 {
				t.Fatalf("n=0 CountUint32CodeRange=(%d, %v) want (0, nil)", c, err)
			}
			if sel0, err := reader.SelectUint32CodeRange(g0, emptySel0, low, high, &scratch); err != nil || !sel0.IsEmpty() {
				t.Fatalf("n=0 SelectUint32CodeRange=(empty=%v, %v) want (true, nil)", sel0.IsEmpty(), err)
			}
			for n := 1; n <= 200; n++ {
				codes := makeDeterministicCodes(n, tc.card, tc.card)
				g, err := builder.BuildUint32Codes(codes, tc.card)
				if err != nil {
					t.Fatalf("n=%d BuildUint32Codes: %v", n, err)
				}
				allSel := mustCodeSelection(NewAllRowSelection(n))
				wantRows := expectedCodeRangeRows(codes, allSel, low, high)
				gotCount, err := reader.CountUint32CodeRange(g, allSel, low, high)
				if err != nil {
					t.Fatalf("n=%d CountUint32CodeRange: %v", n, err)
				}
				if gotCount != len(wantRows) {
					t.Fatalf("n=%d CountUint32CodeRange=%d want %d", n, gotCount, len(wantRows))
				}
				gotSel, err := reader.SelectUint32CodeRange(g, allSel, low, high, &scratch)
				if err != nil {
					t.Fatalf("n=%d SelectUint32CodeRange: %v", n, err)
				}
				if gotRows := gotSel.AppendRows(nil); !equalCodeRows(gotRows, wantRows) {
					t.Fatalf("n=%d SelectUint32CodeRange mismatch: got %v want %v", n, gotRows, wantRows)
				}

				if n >= 5 {
					start := n % 3
					if start == 0 {
						start = 1
					}
					end := n - 1
					if end > start {
						rngSel := mustCodeSelection(NewRangeRowSelection(n, start, end))
						wantRng := expectedCodeRangeRows(codes, rngSel, low, high)
						gotRngCount, err := reader.CountUint32CodeRange(g, rngSel, low, high)
						if err != nil {
							t.Fatalf("n=%d range CountUint32CodeRange: %v", n, err)
						}
						if gotRngCount != len(wantRng) {
							t.Fatalf("n=%d range CountUint32CodeRange=%d want %d", n, gotRngCount, len(wantRng))
						}
						gotRngSel, err := reader.SelectUint32CodeRange(g, rngSel, low, high, &scratch)
						if err != nil {
							t.Fatalf("n=%d range SelectUint32CodeRange: %v", n, err)
						}
						if gotRows := gotRngSel.AppendRows(nil); !equalCodeRows(gotRows, wantRng) {
							t.Fatalf("n=%d range SelectUint32CodeRange mismatch: got %v want %v", n, gotRows, wantRng)
						}
					}
				}
			}
		})
	}
}

func makeRawCodeGranule(width byte, cardinality uint32, codes []uint32) EncodedGranule {
	var varint [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(varint[:], uint64(cardinality))
	raw := make([]byte, 1+n+len(codes)*int(width))
	raw[0] = width
	copy(raw[1:], varint[:n])
	data := raw[1+n:]
	for i, c := range codes {
		switch width {
		case 1:
			data[i] = byte(c)
		case 2:
			binary.LittleEndian.PutUint16(data[i*2:], uint16(c))
		case 4:
			binary.LittleEndian.PutUint32(data[i*4:], c)
		}
	}
	return EncodedGranule{
		Encoding:    EncodingLowCardinalityUint32,
		Compression: CompressionNone,
		Rows:        len(codes),
		RawBytes:    len(raw),
		StoredBytes: len(raw),
		PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(raw)},
		Payload:     raw,
	}
}

func TestCodeRangeSelectionFailClosedCorruption(t *testing.T) {
	var reader GranuleReader
	var scratch Uint32CodeSelectionScratch

	cases := []struct {
		name        string
		width       byte
		cardinality uint32
		badCode     uint32
	}{
		{name: "w1_card16", width: 1, cardinality: 16, badCode: 16},
		{name: "w1_card255", width: 1, cardinality: 255, badCode: 255},
		{name: "w2_card300", width: 2, cardinality: 300, badCode: 300},
		{name: "w2_card65535", width: 2, cardinality: 65535, badCode: 65535},
		{name: "w4_card70000", width: 4, cardinality: 70000, badCode: 70000},
	}

	const n = 200
	const badRow = 137

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codes := makeDeterministicCodes(n, tc.cardinality, tc.cardinality)
			codes[badRow] = tc.badCode
			g := makeRawCodeGranule(tc.width, tc.cardinality, codes)

			// All, Range (aligned & unaligned), Ranges, Sparse including badRow must fail closed.
			failSelections := map[string]RowSelection{
				"all":             mustCodeSelection(NewAllRowSelection(n)),
				"range_aligned":   mustCodeSelection(NewRangeRowSelection(n, 128, n)),
				"range_unaligned": mustCodeSelection(NewRangeRowSelection(n, 130, 150)),
				"ranges":          mustCodeSelection(NewRangesRowSelection(n, []RowRange{{Start: 1, End: 5}, {Start: 135, End: 140}})),
				"sparse":          mustCodeSelection(NewSparseRowSelection(n, []int{0, badRow, n - 1})),
			}
			bmWithBad := make([]uint64, rowSelectionBitmapWords(n))
			bmWithBad[0] |= 1
			bmWithBad[badRow/64] |= uint64(1) << uint(badRow%64)
			failSelections["bitmap_selected_bad"] = mustCodeSelection(NewBitmapRowSelection(n, bmWithBad))

			for sname, sel := range failSelections {
				if _, err := reader.CountUint32CodeRange(g, sel, 0, tc.cardinality-1); err == nil || !strings.Contains(err.Error(), "outside cardinality") {
					t.Fatalf("CountUint32CodeRange(%s) err=%v want outside cardinality", sname, err)
				}
				if _, err := reader.SelectUint32CodeRange(g, sel, 0, tc.cardinality-1, &scratch); err == nil || !strings.Contains(err.Error(), "outside cardinality") {
					t.Fatalf("SelectUint32CodeRange(%s) err=%v want outside cardinality", sname, err)
				}
			}

			// RowSelectionBitmap with badRow UNSELECTED must succeed and ignore the unselected corrupt row.
			bmWithoutBad := make([]uint64, rowSelectionBitmapWords(n))
			for i := 0; i < n; i++ {
				if i != badRow && (i%2 == 0 || i == badRow-1 || i == badRow+1) {
					bmWithoutBad[i/64] |= uint64(1) << uint(i%64)
				}
			}
			selWithoutBad := mustCodeSelection(NewBitmapRowSelection(n, bmWithoutBad))
			wantRows := expectedCodeRangeRows(codes, selWithoutBad, 0, tc.cardinality/2)

			gotCount, err := reader.CountUint32CodeRange(g, selWithoutBad, 0, tc.cardinality/2)
			if err != nil {
				t.Fatalf("CountUint32CodeRange(bitmap_unselected_bad): %v", err)
			}
			if gotCount != len(wantRows) {
				t.Fatalf("CountUint32CodeRange(bitmap_unselected_bad)=%d want %d", gotCount, len(wantRows))
			}
			gotSel, err := reader.SelectUint32CodeRange(g, selWithoutBad, 0, tc.cardinality/2, &scratch)
			if err != nil {
				t.Fatalf("SelectUint32CodeRange(bitmap_unselected_bad): %v", err)
			}
			if gotRows := gotSel.AppendRows(nil); !equalCodeRows(gotRows, wantRows) {
				t.Fatalf("SelectUint32CodeRange(bitmap_unselected_bad) rows mismatch")
			}
		})
	}
}

func TestCodeRangeSelectionFailClosedPFORAndCorruptHeaders(t *testing.T) {
	var reader GranuleReader
	var scratch Uint32CodeSelectionScratch

	// Corrupt PFOR payload (code >= cardinality by lowering encoded cardinality in header).
	codes := []uint32{0, 1, 5, 2, 3, 1, 0, 4}
	pforBuilder := NewGranuleBuilder(Config{Encoding: EncodingUint32PFOR, Compression: CompressionNone})
	pforG, err := pforBuilder.BuildUint32Codes(codes, 8)
	if err != nil {
		t.Fatalf("BuildUint32Codes PFOR: %v", err)
	}
	corruptPFOR := pforG
	corruptPFOR.Payload = append([]byte(nil), pforG.Payload...)
	// Corrupt header bytes so decodeUint32PFORCodes fails closed even for low > high.
	corruptPFOR.Payload[0] ^= 0xFF
	allSel := mustCodeSelection(NewAllRowSelection(len(codes)))
	if _, err := reader.CountUint32CodeRange(corruptPFOR, allSel, 5, 2); err == nil {
		t.Fatal("expected corrupt PFOR header to fail closed even when low > high")
	}
	if _, err := reader.SelectUint32CodeRange(corruptPFOR, allSel, 5, 2, &scratch); err == nil {
		t.Fatal("expected corrupt PFOR header to fail closed even when low > high")
	}

	// Corrupt LowCardinalityUint32 header must fail closed even when low > high or low >= cardinality.
	corruptLC := EncodedGranule{
		Encoding:    EncodingLowCardinalityUint32,
		Compression: CompressionNone,
		Rows:        4,
		RawBytes:    6,
		StoredBytes: 6,
		PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: 6},
		Payload:     []byte{99, 4, 0, 1, 2, 3}, // invalid width 99
	}
	sel4 := mustCodeSelection(NewAllRowSelection(4))
	if _, err := reader.CountUint32CodeRange(corruptLC, sel4, 10, 5); err == nil || !strings.Contains(err.Error(), "unsupported code width") {
		t.Fatalf("expected corrupt LC header to fail closed when low > high, got err=%v", err)
	}
	if _, err := reader.SelectUint32CodeRange(corruptLC, sel4, 10, 5, &scratch); err == nil || !strings.Contains(err.Error(), "unsupported code width") {
		t.Fatalf("expected corrupt LC header to fail closed when low > high, got err=%v", err)
	}

	// Unsupported selection shape fails closed.
	lcBuilder := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
	validG, err := lcBuilder.BuildUint32Codes([]uint32{0, 1, 2, 1}, 4)
	if err != nil {
		t.Fatalf("BuildUint32Codes: %v", err)
	}
	badSel := RowSelection{rows: 4, kind: RowSelectionKind(99), count: 1}
	if _, err := reader.CountUint32CodeRange(validG, badSel, 0, 3); err == nil || !strings.Contains(err.Error(), "unsupported code row selection shape") {
		t.Fatalf("CountUint32CodeRange bad shape err=%v want unsupported shape", err)
	}
	if _, err := reader.SelectUint32CodeRange(validG, badSel, 0, 3, &scratch); err == nil || !strings.Contains(err.Error(), "unsupported code row selection shape") {
		t.Fatalf("SelectUint32CodeRange bad shape err=%v want unsupported shape", err)
	}

	// Nil scratch works cleanly.
	gotSel, err := reader.SelectUint32CodeRange(validG, sel4, 1, 2, nil)
	if err != nil {
		t.Fatalf("SelectUint32CodeRange(nil scratch): %v", err)
	}
	if gotRows := gotSel.AppendRows(nil); !equalCodeRows(gotRows, []int{1, 2, 3}) {
		t.Fatalf("SelectUint32CodeRange(nil scratch) rows=%v want [1 2 3]", gotRows)
	}
}

func TestCodeRangeSelectionZeroAllocs(t *testing.T) {
	const n = 8192
	builderW8 := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
	codesW8 := makeDeterministicCodes(n, 256, 256)
	gW8, err := builderW8.BuildUint32Codes(codesW8, 256)
	if err != nil {
		t.Fatalf("BuildUint32Codes W8: %v", err)
	}
	builderW16 := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
	codesW16 := makeDeterministicCodes(n, 65536, 65536)
	gW16, err := builderW16.BuildUint32Codes(codesW16, 65536)
	if err != nil {
		t.Fatalf("BuildUint32Codes W16: %v", err)
	}

	allSel := mustCodeSelection(NewAllRowSelection(n))
	rngSel := mustCodeSelection(NewRangeRowSelection(n, 7, n-13))
	var reader GranuleReader
	var scratch Uint32CodeSelectionScratch

	// Warm up scratch.
	if _, err := reader.SelectUint32CodeRange(gW8, allSel, 32, 192, &scratch); err != nil {
		t.Fatalf("warmup: %v", err)
	}

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{
			name: "count_w8_all",
			fn: func() {
				if _, err := reader.CountUint32CodeRange(gW8, allSel, 32, 192); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "select_w8_all",
			fn: func() {
				if _, err := reader.SelectUint32CodeRange(gW8, allSel, 32, 192, &scratch); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "select_w8_unaligned_range",
			fn: func() {
				if _, err := reader.SelectUint32CodeRange(gW8, rngSel, 32, 192, &scratch); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "count_w16_all",
			fn: func() {
				if _, err := reader.CountUint32CodeRange(gW16, allSel, 8192, 49152); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "select_w16_all",
			fn: func() {
				if _, err := reader.SelectUint32CodeRange(gW16, allSel, 8192, 49152, &scratch); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(50, tc.fn)
			if allocs != 0 {
				t.Fatalf("%s allocs/op = %.1f, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkCodeRangeSelectionW8W16(b *testing.B) {
	const n = 8192
	allSel := mustCodeSelection(NewAllRowSelection(n))

	type benchCase struct {
		name      string
		card      uint32
		low, high uint32
		bytesPer  int64
	}
	cases := []benchCase{
		{name: "W8_card256", card: 256, low: 64, high: 191, bytesPer: 1},
		{name: "W8_card200", card: 200, low: 40, high: 160, bytesPer: 1},
		{name: "W16_card65536", card: 65536, low: 16384, high: 49151, bytesPer: 2},
		{name: "W16_card50000", card: 50000, low: 10000, high: 40000, bytesPer: 2},
	}

	for _, tc := range cases {
		bldr := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
		codes := makeDeterministicCodes(n, tc.card, tc.card)
		g, err := bldr.BuildUint32Codes(codes, tc.card)
		if err != nil {
			b.Fatalf("BuildUint32Codes(%s): %v", tc.name, err)
		}

		b.Run(fmt.Sprintf("%s/Count_Fused", tc.name), func(b *testing.B) {
			var reader GranuleReader
			b.SetBytes(n * tc.bytesPer)
			b.ReportAllocs()
			b.ResetTimer()
			total := 0
			for i := 0; i < b.N; i++ {
				c, err := reader.CountUint32CodeRange(g, allSel, tc.low, tc.high)
				if err != nil {
					b.Fatal(err)
				}
				total += c
			}
			if total == -1 {
				b.Fatal(total)
			}
		})

		b.Run(fmt.Sprintf("%s/Count_UnpackScan", tc.name), func(b *testing.B) {
			var reader GranuleReader
			buf := make([]uint32, n)
			b.SetBytes(n * tc.bytesPer)
			b.ReportAllocs()
			b.ResetTimer()
			total := 0
			for i := 0; i < b.N; i++ {
				decoded, err := reader.DecodeUint32CodesInto(buf[:0], g)
				if err != nil {
					b.Fatal(err)
				}
				c := 0
				for _, v := range decoded {
					if v >= tc.low && v <= tc.high {
						c++
					}
				}
				total += c
			}
			if total == -1 {
				b.Fatal(total)
			}
		})

		b.Run(fmt.Sprintf("%s/Select_Fused", tc.name), func(b *testing.B) {
			var reader GranuleReader
			var scratch Uint32CodeSelectionScratch
			if _, err := reader.SelectUint32CodeRange(g, allSel, tc.low, tc.high, &scratch); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(n * tc.bytesPer)
			b.ReportAllocs()
			b.ResetTimer()
			total := 0
			for i := 0; i < b.N; i++ {
				sel, err := reader.SelectUint32CodeRange(g, allSel, tc.low, tc.high, &scratch)
				if err != nil {
					b.Fatal(err)
				}
				total += sel.Count()
			}
			if total == -1 {
				b.Fatal(total)
			}
		})

		b.Run(fmt.Sprintf("%s/Select_UnpackScan", tc.name), func(b *testing.B) {
			var reader GranuleReader
			buf := make([]uint32, n)
			out := make([]uint64, rowSelectionBitmapWords(n))
			b.SetBytes(n * tc.bytesPer)
			b.ReportAllocs()
			b.ResetTimer()
			total := 0
			for i := 0; i < b.N; i++ {
				decoded, err := reader.DecodeUint32CodesInto(buf[:0], g)
				if err != nil {
					b.Fatal(err)
				}
				clear(out)
				for row, v := range decoded {
					if v >= tc.low && v <= tc.high {
						out[row/64] |= uint64(1) << uint(row%64)
					}
				}
				sel, err := NewBitmapRowSelectionNoCopy(n, out)
				if err != nil {
					b.Fatal(err)
				}
				total += sel.Count()
			}
			if total == -1 {
				b.Fatal(total)
			}
		})
	}
}
