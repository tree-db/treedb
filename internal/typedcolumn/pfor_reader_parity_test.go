package typedcolumn

import (
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

func buildCodeGranuleForTest(t *testing.T, enc Encoding, comp Compression, codes []uint32, cardinality uint32) EncodedGranule {
	t.Helper()
	gb := NewGranuleBuilder(Config{Encoding: enc, Compression: comp})
	g, err := gb.BuildUint32Codes(codes, cardinality)
	if err != nil {
		t.Fatalf("BuildUint32Codes(enc=%s, comp=%s): %v", enc, comp, err)
	}
	g.Payload = slices.Clone(g.Payload)
	return g
}

func buildInt64GranuleForTest(t *testing.T, enc Encoding, comp Compression, vals []int64) EncodedGranule {
	t.Helper()
	gb := NewGranuleBuilder(Config{Encoding: enc, Compression: comp})
	g, err := gb.BuildInt64(vals)
	if err != nil {
		t.Fatalf("BuildInt64(enc=%s, comp=%s): %v", enc, comp, err)
	}
	g.Payload = slices.Clone(g.Payload)
	return g
}

func selectionRowsForTest(sel RowSelection) []int {
	var out []int
	for row := 0; row < sel.Rows(); row++ {
		if sel.Contains(row) {
			out = append(out, row)
		}
	}
	return out
}

func makeAllRowSelectionShapes(t *testing.T, rows int) []struct {
	name string
	sel  RowSelection
} {
	t.Helper()
	emptySel, err := NewEmptyRowSelection(rows)
	if err != nil {
		t.Fatalf("NewEmptyRowSelection: %v", err)
	}
	allSel, err := NewAllRowSelection(rows)
	if err != nil {
		t.Fatalf("NewAllRowSelection: %v", err)
	}
	rangeSel, err := NewRangeRowSelection(rows, 1, max(2, rows/2))
	if err != nil {
		t.Fatalf("NewRangeRowSelection: %v", err)
	}
	rangesSel, err := NewRangesRowSelection(rows, []RowRange{
		{Start: 0, End: min(5, rows)},
		{Start: min(17, rows-1), End: min(35, rows)},
		{Start: max(0, rows-9), End: rows},
	})
	if err != nil {
		t.Fatalf("NewRangesRowSelection: %v", err)
	}
	words := make([]uint64, rowSelectionBitmapWords(rows))
	for row := 0; row < rows; row += 3 {
		words[row/64] |= uint64(1) << uint(row%64)
	}
	bitmapSel, err := NewBitmapRowSelection(rows, words)
	if err != nil {
		t.Fatalf("NewBitmapRowSelection: %v", err)
	}
	var sparse []int
	for row := 0; row < rows; row += 7 {
		sparse = append(sparse, row)
	}
	sparseSel, err := NewSparseRowSelection(rows, sparse)
	if err != nil {
		t.Fatalf("NewSparseRowSelection: %v", err)
	}
	return []struct {
		name string
		sel  RowSelection
	}{
		{"empty", emptySel},
		{"all", allSel},
		{"range", rangeSel},
		{"ranges", rangesSel},
		{"bitmap", bitmapSel},
		{"sparse", sparseSel},
	}
}

func TestPFORReaderParity_AllReadersSelectionsAndAggregates(t *testing.T) {
	// Exercise single-chunk, multi-chunk (>1024), non-multiple-of-64 tail,
	// constant granule, and multiple cardinalities/compressions.
	cases := []struct {
		name string
		rows int
		card uint32
		comp Compression
		gen  func(rows int, card uint32) []uint32
	}{
		{
			name: "skewed_137_card64_none",
			rows: 137,
			card: 64,
			comp: CompressionNone,
			gen:  func(rows int, card uint32) []uint32 { return makeSkewedDictCodes(rows, card, 11) },
		},
		{
			name: "skewed_2053_card4096_zstd",
			rows: 2053,
			card: 4096,
			comp: CompressionZSTD,
			gen:  func(rows int, card uint32) []uint32 { return makeSkewedDictCodes(rows, card, 29) },
		},
		{
			name: "constant_69_card32_none",
			rows: 69,
			card: 32,
			comp: CompressionNone,
			gen: func(rows int, _ uint32) []uint32 {
				out := make([]uint32, rows)
				for i := range out {
					out[i] = 7
				}
				return out
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codes := tc.gen(tc.rows, tc.card)
			lowG := buildCodeGranuleForTest(t, EncodingLowCardinalityUint32, tc.comp, codes, tc.card)
			pforG := buildCodeGranuleForTest(t, EncodingUint32PFOR, tc.comp, codes, tc.card)

			var rLow, rPFOR GranuleReader

			// 1. CountUint32Codes parity
			cLow, err := rLow.CountUint32Codes(lowG, nil)
			if err != nil {
				t.Fatalf("CountUint32Codes(low): %v", err)
			}
			cPFOR, err := rPFOR.CountUint32Codes(pforG, nil)
			if err != nil {
				t.Fatalf("CountUint32Codes(pfor): %v", err)
			}
			if !slices.Equal(cLow, cPFOR) {
				t.Fatalf("CountUint32Codes mismatch")
			}

			// 2. DecodeInt64At parity (both with HasMinMax and with HasMinMax disabled)
			pforNoMinMax := pforG
			pforNoMinMax.HasMinMax = false
			for _, row := range []int{0, 1, tc.rows / 3, tc.rows / 2, tc.rows - 1} {
				vLow, err := rLow.DecodeInt64At(lowG, row)
				if err != nil {
					t.Fatalf("DecodeInt64At(low, %d): %v", row, err)
				}
				vPFOR, err := rPFOR.DecodeInt64At(pforG, row)
				if err != nil {
					t.Fatalf("DecodeInt64At(pfor, %d): %v", row, err)
				}
				vPFORNoMM, err := rPFOR.DecodeInt64At(pforNoMinMax, row)
				if err != nil {
					t.Fatalf("DecodeInt64At(pforNoMM, %d): %v", row, err)
				}
				if vLow != vPFOR || vLow != vPFORNoMM || vPFOR != int64(codes[row]) {
					t.Fatalf("DecodeInt64At(row=%d): low=%d pfor=%d pforNoMM=%d want=%d", row, vLow, vPFOR, vPFORNoMM, codes[row])
				}
			}

			// 3. code_selection.go parity across all RowSelection shapes
			shapes := makeAllRowSelectionShapes(t, tc.rows)
			queryCodes := []uint32{codes[0], codes[tc.rows/2], tc.card - 1, tc.card + 5}
			queryCodeSets := [][]uint32{
				{},
				{codes[0]},
				{codes[0], codes[tc.rows/2], tc.card - 1, tc.card + 9},
				{tc.card, tc.card + 1},
			}
			var sLow, sPFOR Uint32CodeSelectionScratch
			for _, shape := range shapes {
				for _, q := range queryCodes {
					cntLow, err := rLow.CountUint32Code(lowG, shape.sel, q)
					if err != nil {
						t.Fatalf("CountUint32Code(low, %s, %d): %v", shape.name, q, err)
					}
					cntPFOR, err := rPFOR.CountUint32Code(pforG, shape.sel, q)
					if err != nil {
						t.Fatalf("CountUint32Code(pfor, %s, %d): %v", shape.name, q, err)
					}
					if cntLow != cntPFOR {
						t.Fatalf("CountUint32Code(%s, %d): low=%d pfor=%d", shape.name, q, cntLow, cntPFOR)
					}

					selLow, err := rLow.SelectUint32Code(lowG, shape.sel, q, &sLow)
					if err != nil {
						t.Fatalf("SelectUint32Code(low, %s, %d): %v", shape.name, q, err)
					}
					selPFOR, err := rPFOR.SelectUint32Code(pforG, shape.sel, q, &sPFOR)
					if err != nil {
						t.Fatalf("SelectUint32Code(pfor, %s, %d): %v", shape.name, q, err)
					}
					if !slices.Equal(selectionRowsForTest(selLow), selectionRowsForTest(selPFOR)) {
						t.Fatalf("SelectUint32Code(%s, %d) rows mismatch", shape.name, q)
					}
				}
				for _, qSet := range queryCodeSets {
					cntLow, err := rLow.CountUint32CodesIn(lowG, shape.sel, qSet, &sLow)
					if err != nil {
						t.Fatalf("CountUint32CodesIn(low, %s): %v", shape.name, err)
					}
					cntPFOR, err := rPFOR.CountUint32CodesIn(pforG, shape.sel, qSet, &sPFOR)
					if err != nil {
						t.Fatalf("CountUint32CodesIn(pfor, %s): %v", shape.name, err)
					}
					if cntLow != cntPFOR {
						t.Fatalf("CountUint32CodesIn(%s): low=%d pfor=%d", shape.name, cntLow, cntPFOR)
					}

					selLow, err := rLow.SelectUint32CodesIn(lowG, shape.sel, qSet, &sLow)
					if err != nil {
						t.Fatalf("SelectUint32CodesIn(low, %s): %v", shape.name, err)
					}
					selPFOR, err := rPFOR.SelectUint32CodesIn(pforG, shape.sel, qSet, &sPFOR)
					if err != nil {
						t.Fatalf("SelectUint32CodesIn(pfor, %s): %v", shape.name, err)
					}
					if !slices.Equal(selectionRowsForTest(selLow), selectionRowsForTest(selPFOR)) {
						t.Fatalf("SelectUint32CodesIn(%s) rows mismatch", shape.name)
					}
				}
			}

			// 4. Aggregate parity: GroupedCountCodes, GroupedCountCodesSelected,
			//    ExactDistinctCodes, ExactDistinctCodesSelected
			var aLow, aPFOR AggregateArena
			for _, cardArg := range []uint32{tc.card, 0} {
				gLow, err := aLow.GroupedCountCodes([]EncodedGranule{lowG, lowG}, cardArg)
				if err != nil {
					t.Fatalf("GroupedCountCodes(low, card=%d): %v", cardArg, err)
				}
				gPFOR, err := aPFOR.GroupedCountCodes([]EncodedGranule{pforG, pforG}, cardArg)
				if err != nil {
					t.Fatalf("GroupedCountCodes(pfor, card=%d): %v", cardArg, err)
				}
				if !slices.Equal(gLow, gPFOR) {
					t.Fatalf("GroupedCountCodes(card=%d) mismatch", cardArg)
				}
				// Mixed granule slice (low + pfor)
				gMixed, err := aPFOR.GroupedCountCodes([]EncodedGranule{lowG, pforG}, cardArg)
				if err != nil {
					t.Fatalf("GroupedCountCodes(mixed, card=%d): %v", cardArg, err)
				}
				if !slices.Equal(gLow, gMixed) {
					t.Fatalf("GroupedCountCodes(mixed, card=%d) mismatch", cardArg)
				}

				dLow, err := aLow.ExactDistinctCodes([]EncodedGranule{lowG}, cardArg)
				if err != nil {
					t.Fatalf("ExactDistinctCodes(low, card=%d): %v", cardArg, err)
				}
				dPFOR, err := aPFOR.ExactDistinctCodes([]EncodedGranule{pforG}, cardArg)
				if err != nil {
					t.Fatalf("ExactDistinctCodes(pfor, card=%d): %v", cardArg, err)
				}
				if dLow != dPFOR {
					t.Fatalf("ExactDistinctCodes(card=%d): low=%d pfor=%d", cardArg, dLow, dPFOR)
				}

				for _, shape := range shapes {
					gsLow, err := aLow.GroupedCountCodesSelected([]EncodedGranule{lowG}, []RowSelection{shape.sel}, cardArg)
					if err != nil {
						t.Fatalf("GroupedCountCodesSelected(low, %s, card=%d): %v", shape.name, cardArg, err)
					}
					gsPFOR, err := aPFOR.GroupedCountCodesSelected([]EncodedGranule{pforG}, []RowSelection{shape.sel}, cardArg)
					if err != nil {
						t.Fatalf("GroupedCountCodesSelected(pfor, %s, card=%d): %v", shape.name, cardArg, err)
					}
					if !slices.Equal(gsLow, gsPFOR) {
						t.Fatalf("GroupedCountCodesSelected(%s, card=%d) mismatch", shape.name, cardArg)
					}

					dsLow, err := aLow.ExactDistinctCodesSelected([]EncodedGranule{lowG}, []RowSelection{shape.sel}, cardArg)
					if err != nil {
						t.Fatalf("ExactDistinctCodesSelected(low, %s, card=%d): %v", shape.name, cardArg, err)
					}
					dsPFOR, err := aPFOR.ExactDistinctCodesSelected([]EncodedGranule{pforG}, []RowSelection{shape.sel}, cardArg)
					if err != nil {
						t.Fatalf("ExactDistinctCodesSelected(pfor, %s, card=%d): %v", shape.name, cardArg, err)
					}
					if dsLow != dsPFOR {
						t.Fatalf("ExactDistinctCodesSelected(%s, card=%d): low=%d pfor=%d", shape.name, cardArg, dsLow, dsPFOR)
					}
				}
			}

			// 5. FilteredGroupedCountCodes parity (Raw vs RLE filter, LowCard vs PFOR codes)
			// Build 3 granules: one skipped by MinMax, one with 0 matches inside MinMax range,
			// one with partial run matches including tail bits.
			fValsSkip := make([]int64, tc.rows)
			fValsZero := make([]int64, tc.rows)
			fValsMix := make([]int64, tc.rows)
			for r := 0; r < tc.rows; r++ {
				fValsSkip[r] = 1000
				if r < tc.rows/2 {
					fValsZero[r] = 10
				} else {
					fValsZero[r] = 90
				}
				switch (r / 19) % 4 {
				case 0:
					fValsMix[r] = 20
				case 1:
					fValsMix[r] = 50
				case 2:
					fValsMix[r] = 55
				default:
					fValsMix[r] = 80
				}
			}
			filterRawGranules := []EncodedGranule{
				buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, fValsSkip),
				buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, fValsZero),
				buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, fValsMix),
			}
			filterRLEGranules := []EncodedGranule{
				buildInt64GranuleForTest(t, EncodingInt64RLE, CompressionNone, fValsSkip),
				buildInt64GranuleForTest(t, EncodingInt64RLE, CompressionNone, fValsZero),
				buildInt64GranuleForTest(t, EncodingInt64RLE, CompressionNone, fValsMix),
			}
			lowGranules := []EncodedGranule{lowG, lowG, lowG}
			pforGranules := []EncodedGranule{pforG, pforG, pforG}

			predicates := []Int64RangePredicate{
				{Low: 40, High: 60},  // partial match + zero-match + minmax-skip
				{Low: 0, High: 1000}, // all match
				{Low: 60, High: 40},  // empty predicate
			}
			for _, pred := range predicates {
				baseCounts, baseDiag, err := aLow.FilteredGroupedCountCodes(lowGranules, filterRawGranules, pred, 0)
				if err != nil {
					t.Fatalf("FilteredGroupedCountCodes(low+raw, %+v): %v", pred, err)
				}
				baseCopy := slices.Clone(baseCounts)

				combos := []struct {
					name    string
					codes   []EncodedGranule
					filters []EncodedGranule
				}{
					{"low+rle", lowGranules, filterRLEGranules},
					{"pfor+raw", pforGranules, filterRawGranules},
					{"pfor+rle", pforGranules, filterRLEGranules},
				}
				for _, combo := range combos {
					gotCounts, gotDiag, err := aPFOR.FilteredGroupedCountCodes(combo.codes, combo.filters, pred, 0)
					if err != nil {
						t.Fatalf("FilteredGroupedCountCodes(%s, %+v): %v", combo.name, pred, err)
					}
					if !slices.Equal(baseCopy, gotCounts) {
						t.Fatalf("FilteredGroupedCountCodes(%s, %+v) counts mismatch", combo.name, pred)
					}
					if gotDiag != baseDiag {
						t.Fatalf("FilteredGroupedCountCodes(%s, %+v) diag=%+v want %+v", combo.name, pred, gotDiag, baseDiag)
					}
				}
			}

			// 6. TimeBucketedCountCodes parity
			tsVals := make([]int64, tc.rows)
			for r := 0; r < tc.rows; r++ {
				tsVals[r] = int64(r*37 - 500)
			}
			tsG := buildInt64GranuleForTest(t, EncodingDeltaVarint, CompressionNone, tsVals)
			for _, cardArg := range []uint32{tc.card, 0} {
				tbLow, err := aLow.TimeBucketedCountCodes([]EncodedGranule{lowG}, []EncodedGranule{tsG}, 1000, cardArg)
				if err != nil {
					t.Fatalf("TimeBucketedCountCodes(low, card=%d): %v", cardArg, err)
				}
				tbLowCounts := slices.Clone(tbLow.Counts)
				tbPFOR, err := aPFOR.TimeBucketedCountCodes([]EncodedGranule{pforG}, []EncodedGranule{tsG}, 1000, cardArg)
				if err != nil {
					t.Fatalf("TimeBucketedCountCodes(pfor, card=%d): %v", cardArg, err)
				}
				if tbLow.Buckets != tbPFOR.Buckets || tbLow.MinBucket != tbPFOR.MinBucket || tbLow.Cardinality != tbPFOR.Cardinality || !slices.Equal(tbLowCounts, tbPFOR.Counts) {
					t.Fatalf("TimeBucketedCountCodes(card=%d) mismatch", cardArg)
				}
			}
		})
	}
}

func TestPFORReaderParity_FailClosedCorruptInputs(t *testing.T) {
	codes := []uint32{0, 1, 2, 3, 4, 5, 6, 7}
	validPFOR := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionNone, codes, 16)
	validPFOR.HasMinMax = false // force decode path in DecodeInt64At

	// Corrupt cases:
	// 1) truncated PFOR header (update PayloadRef.Length so validateGranule
	//    doesn't short-circuit before the PFOR header guard)
	truncHdr := validPFOR
	truncHdr.Payload = []byte{uint32PFORVersion, 1, 2}
	truncHdr.RawBytes = len(truncHdr.Payload)
	truncHdr.StoredBytes = len(truncHdr.Payload)
	truncHdr.PayloadRef.Length = len(truncHdr.Payload)

	// 1b) valid 5-byte PFOR header with missing chunk payload
	truncChunk := validPFOR
	truncChunk.Payload = slices.Clone(validPFOR.Payload[:uint32PFORHeaderBytes])
	truncChunk.RawBytes = len(truncChunk.Payload)
	truncChunk.StoredBytes = len(truncChunk.Payload)
	truncChunk.PayloadRef.Length = len(truncChunk.Payload)

	// 2) bad PFOR version
	badVer := validPFOR
	badVer.Payload = slices.Clone(validPFOR.Payload)
	badVer.Payload[0] = 99

	// 3) zero cardinality in header
	zeroCard := validPFOR
	zeroCard.Payload = slices.Clone(validPFOR.Payload)
	binary.LittleEndian.PutUint32(zeroCard.Payload[1:5], 0)

	// 4) header cardinality > maxCodeCardinality
	hugeCard := validPFOR
	hugeCard.Payload = slices.Clone(validPFOR.Payload)
	binary.LittleEndian.PutUint32(hugeCard.Payload[1:5], maxCodeCardinality+1)

	// 5) code >= header cardinality (header card=4, max code=7)
	codeOOB := validPFOR
	codeOOB.Payload = slices.Clone(validPFOR.Payload)
	binary.LittleEndian.PutUint32(codeOOB.Payload[1:5], 4)

	// 6) unknown encoding
	unknownEnc := validPFOR
	unknownEnc.Encoding = Encoding(255)

	corruptGranules := []struct {
		name      string
		g         EncodedGranule
		errSubstr string
	}{
		{"truncated_header", truncHdr, "truncated header"},
		{"truncated_chunk", truncChunk, "truncated payload"},
		{"bad_version", badVer, "invalid version"},
		{"zero_cardinality", zeroCard, "invalid cardinality"},
		{"huge_cardinality", hugeCard, "invalid cardinality"},
		{"code_oob_header", codeOOB, "outside cardinality"},
		{"unknown_encoding", unknownEnc, ""},
	}

	allSel, err := NewAllRowSelection(len(codes))
	if err != nil {
		t.Fatalf("NewAllRowSelection: %v", err)
	}
	rleFilterMatch := buildInt64GranuleForTest(t, EncodingInt64RLE, CompressionNone, []int64{5, 5, 5, 5, 5, 5, 5, 5})
	rleFilterNoMatch := buildInt64GranuleForTest(t, EncodingInt64RLE, CompressionNone, []int64{1, 1, 1, 1, 9, 9, 9, 9})
	rawFilterMatch := buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, []int64{5, 5, 5, 5, 5, 5, 5, 5})
	tsGranule := buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, []int64{10, 20, 30, 40, 50, 60, 70, 80})

	var gr GranuleReader
	var scratch Uint32CodeSelectionScratch
	var arena AggregateArena

	for _, tc := range corruptGranules {
		t.Run(tc.name, func(t *testing.T) {
			checkErr := func(op string, err error) {
				t.Helper()
				if err == nil {
					t.Fatalf("%s succeeded on corrupt granule", op)
				}
				if tc.errSubstr != "" && !strings.Contains(err.Error(), tc.errSubstr) {
					t.Fatalf("%s error=%q does not contain %q", op, err.Error(), tc.errSubstr)
				}
			}
			_, err := gr.CountUint32Codes(tc.g, nil)
			checkErr("CountUint32Codes", err)
			_, err = gr.DecodeInt64At(tc.g, 0)
			checkErr("DecodeInt64At", err)
			_, err = gr.CountUint32Code(tc.g, allSel, 1)
			checkErr("CountUint32Code", err)
			_, err = gr.CountUint32CodesIn(tc.g, allSel, []uint32{1, 2}, &scratch)
			checkErr("CountUint32CodesIn", err)
			_, err = gr.SelectUint32Code(tc.g, allSel, 1, &scratch)
			checkErr("SelectUint32Code", err)
			_, err = gr.SelectUint32CodesIn(tc.g, allSel, []uint32{1, 2}, &scratch)
			checkErr("SelectUint32CodesIn", err)
			_, err = arena.GroupedCountCodes([]EncodedGranule{tc.g}, 16)
			checkErr("GroupedCountCodes(card=16)", err)
			if _, err := arena.GroupedCountCodes([]EncodedGranule{tc.g}, 0); err == nil {
				t.Fatal("GroupedCountCodes(card=0) succeeded on corrupt granule")
			}
			_, err = arena.GroupedCountCodesSelected([]EncodedGranule{tc.g}, []RowSelection{allSel}, 16)
			checkErr("GroupedCountCodesSelected", err)
			_, err = arena.ExactDistinctCodes([]EncodedGranule{tc.g}, 16)
			checkErr("ExactDistinctCodes", err)
			_, err = arena.ExactDistinctCodesSelected([]EncodedGranule{tc.g}, []RowSelection{allSel}, 16)
			checkErr("ExactDistinctCodesSelected", err)
			_, _, err = arena.FilteredGroupedCountCodes([]EncodedGranule{tc.g}, []EncodedGranule{rawFilterMatch}, Int64RangePredicate{Low: 4, High: 6}, 16)
			checkErr("FilteredGroupedCountCodes(raw)", err)
			_, _, err = arena.FilteredGroupedCountCodes([]EncodedGranule{tc.g}, []EncodedGranule{rleFilterMatch}, Int64RangePredicate{Low: 4, High: 6}, 16)
			checkErr("FilteredGroupedCountCodes(rle match)", err)
			// Corrupt PFOR payload (header, missing chunk, or OOB code) must fail closed even when RLE filter matches 0 rows.
			_, _, err = arena.FilteredGroupedCountCodes([]EncodedGranule{tc.g}, []EncodedGranule{rleFilterNoMatch}, Int64RangePredicate{Low: 4, High: 6}, 16)
			checkErr("FilteredGroupedCountCodes(rle 0-match)", err)
			_, err = arena.TimeBucketedCountCodes([]EncodedGranule{tc.g}, []EncodedGranule{tsGranule}, 10, 16)
			checkErr("TimeBucketedCountCodes", err)
		})
	}

	// Constant PFOR granule with HasMinMax metadata + truncated/corrupt payload must fail closed in DecodeInt64At.
	t.Run("constant_pfor_corrupt_decode_int64_at", func(t *testing.T) {
		constPFOR := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionNone, []uint32{7, 7, 7, 7, 7, 7, 7, 7}, 16)
		if !constPFOR.HasMinMax || constPFOR.Min != 7 || constPFOR.Max != 7 {
			t.Fatalf("expected constant HasMinMax metadata on PFOR granule, got %+v", constPFOR)
		}
		got, err := gr.DecodeInt64At(constPFOR, 3)
		if err != nil || got != 7 {
			t.Fatalf("DecodeInt64At(valid constant PFOR)=(%d, %v) want (7, nil)", got, err)
		}
		corruptConst := constPFOR
		corruptConst.Payload = slices.Clone(constPFOR.Payload[:uint32PFORHeaderBytes])
		corruptConst.RawBytes = len(corruptConst.Payload)
		corruptConst.StoredBytes = len(corruptConst.Payload)
		corruptConst.PayloadRef.Length = len(corruptConst.Payload)
		if _, err := gr.DecodeInt64At(corruptConst, 0); err == nil {
			t.Fatal("DecodeInt64At succeeded on constant PFOR granule with truncated chunk payload")
		}
		badCardConst := constPFOR
		badCardConst.Payload = slices.Clone(constPFOR.Payload)
		binary.LittleEndian.PutUint32(badCardConst.Payload[1:5], 4) // card=4 < code 7
		if _, err := gr.DecodeInt64At(badCardConst, 0); err == nil {
			t.Fatal("DecodeInt64At succeeded on constant PFOR granule with code >= header cardinality")
		}
	})

	// Valid PFOR granule with caller-supplied cardinality too small (card=4 < code 7):
	// also verify RLE filter path returns identical partial diagnostics as raw filter on per-row error.
	t.Run("code_ge_caller_cardinality", func(t *testing.T) {
		if _, err := arena.GroupedCountCodes([]EncodedGranule{validPFOR}, 4); err == nil {
			t.Fatal("GroupedCountCodes(card=4) succeeded when code >= 4")
		}
		if _, err := arena.GroupedCountCodesSelected([]EncodedGranule{validPFOR}, []RowSelection{allSel}, 4); err == nil {
			t.Fatal("GroupedCountCodesSelected(card=4) succeeded when code >= 4")
		}
		if _, err := arena.ExactDistinctCodes([]EncodedGranule{validPFOR}, 4); err == nil {
			t.Fatal("ExactDistinctCodes(card=4) succeeded when code >= 4")
		}
		if _, err := arena.ExactDistinctCodesSelected([]EncodedGranule{validPFOR}, []RowSelection{allSel}, 4); err == nil {
			t.Fatal("ExactDistinctCodesSelected(card=4) succeeded when code >= 4")
		}
		_, rawDiag, rawErr := arena.FilteredGroupedCountCodes([]EncodedGranule{validPFOR}, []EncodedGranule{rawFilterMatch}, Int64RangePredicate{Low: 4, High: 6}, 4)
		if rawErr == nil {
			t.Fatal("FilteredGroupedCountCodes(raw, card=4) succeeded when code >= 4")
		}
		_, rleDiag, rleErr := arena.FilteredGroupedCountCodes([]EncodedGranule{validPFOR}, []EncodedGranule{rleFilterMatch}, Int64RangePredicate{Low: 4, High: 6}, 4)
		if rleErr == nil {
			t.Fatal("FilteredGroupedCountCodes(rle, card=4) succeeded when code >= 4")
		}
		if rleDiag != rawDiag {
			t.Fatalf("FilteredGroupedCountCodes partial diagnostics on error: rle=%+v want raw=%+v", rleDiag, rawDiag)
		}
		if _, err := arena.TimeBucketedCountCodes([]EncodedGranule{validPFOR}, []EncodedGranule{tsGranule}, 10, 4); err == nil {
			t.Fatal("TimeBucketedCountCodes(card=4) succeeded when code >= 4")
		}
	})
}

func BenchmarkFilteredGroupedCount_RLEFilter(b *testing.B) {
	const (
		granules = 16
		rowsPerG = 8192
		card     = 1024
	)
	filterVals := make([]int64, rowsPerG)
	for i := 0; i < rowsPerG; i++ {
		// Long runs (~512 rows each) with ~12.5% selectivity for [10, 10].
		switch (i / 512) % 8 {
		case 3:
			filterVals[i] = 10
		default:
			filterVals[i] = int64((i / 512) % 8)
		}
	}
	codes := makeSkewedDictCodes(rowsPerG, card, 2026)

	buildSlice := func(enc Encoding, buildFn func(*GranuleBuilder) (EncodedGranule, error)) []EncodedGranule {
		gb := NewGranuleBuilder(Config{Encoding: enc, Compression: CompressionNone})
		g, err := buildFn(gb)
		if err != nil {
			b.Fatal(err)
		}
		g.Payload = slices.Clone(g.Payload)
		out := make([]EncodedGranule, granules)
		for i := range out {
			out[i] = g
		}
		return out
	}

	rawFilters := buildSlice(EncodingRawInt64, func(gb *GranuleBuilder) (EncodedGranule, error) { return gb.BuildInt64(filterVals) })
	rleFilters := buildSlice(EncodingInt64RLE, func(gb *GranuleBuilder) (EncodedGranule, error) { return gb.BuildInt64(filterVals) })
	lowCodes := buildSlice(EncodingLowCardinalityUint32, func(gb *GranuleBuilder) (EncodedGranule, error) { return gb.BuildUint32Codes(codes, card) })
	pforCodes := buildSlice(EncodingUint32PFOR, func(gb *GranuleBuilder) (EncodedGranule, error) { return gb.BuildUint32Codes(codes, card) })

	pred := Int64RangePredicate{Low: 10, High: 10}
	totalRows := int64(granules * rowsPerG)

	cases := []struct {
		name    string
		codes   []EncodedGranule
		filters []EncodedGranule
	}{
		{"FullDecodeBaseline_LowCard", lowCodes, rawFilters},
		{"RLEPushdown_LowCard", lowCodes, rleFilters},
		{"FullDecodeBaseline_PFOR", pforCodes, rawFilters},
		{"RLEPushdown_PFOR", pforCodes, rleFilters},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var arena AggregateArena
			// Warm arena scratch
			if _, _, err := arena.FilteredGroupedCountCodes(tc.codes, tc.filters, pred, card); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(totalRows)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, err := arena.FilteredGroupedCountCodes(tc.codes, tc.filters, pred, card); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestPFORCardinalityInferenceRejectsMalformedFraming(t *testing.T) {
	makeGranule := func(rows int, payload []byte) EncodedGranule {
		p := slices.Clone(payload)
		return EncodedGranule{
			Encoding:    EncodingUint32PFOR,
			Compression: CompressionNone,
			Rows:        rows,
			RawBytes:    len(p),
			StoredBytes: len(p),
			PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(p)},
			Payload:     p,
		}
	}
	makeHeader := func(card uint32) []byte {
		b := make([]byte, uint32PFORHeaderBytes)
		b[0] = uint32PFORVersion
		binary.LittleEndian.PutUint32(b[1:5], card)
		return b
	}
	// Valid patched 3-row granule (b=3, maxBW=6, 2 patches).
	buildValidPatched3 := func() []byte {
		raw := makeHeader(64)
		raw = append(raw, 3, 6)
		raw = binary.LittleEndian.AppendUint16(raw, 2)
		raw = append(raw, 0xD1, 0x00) // low 3-bit values [1,2,3], 7 zero pad bits
		raw = binary.LittleEndian.AppendUint16(raw, 0)
		raw = append(raw, 2)
		raw = binary.LittleEndian.AppendUint16(raw, 2)
		raw = append(raw, 5)
		return raw
	}

	// Valid multi-chunk granule (rows=1030 => 2 chunks: 1024 + 6).
	multiCodes := makeSkewedDictCodes(1030, 512, 1903)
	multiValidRaw, err := EncodeUint32PFOR(multiCodes, 512)
	if err != nil {
		t.Fatalf("EncodeUint32PFOR multi: %v", err)
	}

	// Positive sanity: valid payloads parse exact cardinality (including rows=0 directly).
	if got, err := parseUint32PFORCardinality(makeHeader(16), 0); err != nil || got != 16 {
		t.Fatalf("parseUint32PFORCardinality(rows=0)=(%d,%v) want (16,nil)", got, err)
	}
	if _, err := parseUint32PFORCardinality(append(makeHeader(16), 0x00), 0); err == nil || !strings.Contains(err.Error(), "trailing bytes") {
		t.Fatalf("parseUint32PFORCardinality(rows=0, trailing) err=%v want trailing bytes", err)
	}
	for _, valid := range []struct {
		name     string
		g        EncodedGranule
		wantCard uint32
	}{
		{"patched_3_rows", makeGranule(3, buildValidPatched3()), 64},
		{"multi_chunk_1030_rows", makeGranule(1030, multiValidRaw), 512},
	} {
		got, err := inferCodeCardinality([]EncodedGranule{valid.g}, 0)
		if err != nil || got != valid.wantCard {
			t.Fatalf("inferCodeCardinality(%s)=(%d,%v) want (%d,nil)", valid.name, got, err, valid.wantCard)
		}
	}

	// Malformed PFOR framing cases: every one must fail deterministically in
	// inferCodeCardinality AND in FilteredGroupedCountCodes(card=0) even when
	// the filter granule is pruned by min/max metadata.
	badCases := []struct {
		name      string
		g         EncodedGranule
		errSubstr string
	}{
		{
			name:      "header_only_missing_chunks",
			g:         makeGranule(8, makeHeader(16)),
			errSubstr: "truncated payload",
		},
		{
			name:      "truncated_chunk_header",
			g:         makeGranule(8, append(makeHeader(16), 3)),
			errSubstr: "truncated payload",
		},
		{
			name:      "truncated_packed_body",
			g:         makeGranule(8, append(makeHeader(16), 4, 4, 0x00, 0x00)), // needs 4 packed bytes
			errSubstr: "truncated payload",
		},
		{
			name:      "truncated_second_chunk",
			g:         makeGranule(1030, multiValidRaw[:len(multiValidRaw)-1]),
			errSubstr: "truncated payload",
		},
		{
			name:      "invalid_bitwidth_b_gt_maxBW",
			g:         makeGranule(4, append(makeHeader(16), 5, 4, 0, 0, 0)),
			errSubstr: "invalid bit widths",
		},
		{
			name:      "invalid_bitwidth_gt_32",
			g:         makeGranule(4, append(makeHeader(16), 33, 33)),
			errSubstr: "invalid bit widths",
		},
		{
			name:      "invalid_patch_count_zero",
			g:         makeGranule(4, append(makeHeader(64), 2, 6, 0, 0, 0)),
			errSubstr: "invalid patch count",
		},
		{
			name:      "invalid_patch_count_gt_chunkLen",
			g:         makeGranule(3, append(makeHeader(64), 2, 6, 4, 0, 0)),
			errSubstr: "invalid patch count",
		},
		{
			name: "patch_index_out_of_order",
			g: func() EncodedGranule {
				raw := buildValidPatched3()
				// Swap patch indices so patch 0 has idx=2 and patch 1 has idx=0.
				binary.LittleEndian.PutUint16(raw[11:13], 2)
				binary.LittleEndian.PutUint16(raw[14:16], 0)
				return makeGranule(3, raw)
			}(),
			errSubstr: "invalid patch index",
		},
		{
			name: "patch_index_out_of_bounds",
			g: func() EncodedGranule {
				raw := buildValidPatched3()
				binary.LittleEndian.PutUint16(raw[14:16], 3) // chunkLen=3
				return makeGranule(3, raw)
			}(),
			errSubstr: "invalid patch index",
		},
		{
			name: "zero_patch_residual",
			g: func() EncodedGranule {
				raw := buildValidPatched3()
				raw[13] = 0
				return makeGranule(3, raw)
			}(),
			errSubstr: "zero patch residual",
		},
		{
			name: "nonzero_packed_padding",
			g: func() EncodedGranule {
				raw := buildValidPatched3()
				raw[10] |= 0x80 // top padding bit in 9-bit packed stream
				return makeGranule(3, raw)
			}(),
			errSubstr: "non-zero padding",
		},
		{
			name: "residual_exceeds_resBits",
			g: func() EncodedGranule {
				raw := buildValidPatched3()
				raw[13] = 8 // resBits=3 => max residual is 7
				return makeGranule(3, raw)
			}(),
			errSubstr: "non-zero padding",
		},
		{
			name: "patch_residual_exceeds_cardinality",
			g: func() EncodedGranule {
				raw := buildValidPatched3()
				// Shrink cardinality to 20 while patch 1 has res=5, b=3 => 5<<3 = 40 >= 20.
				binary.LittleEndian.PutUint32(raw[1:5], 20)
				return makeGranule(3, raw)
			}(),
			errSubstr: "outside cardinality",
		},
		{
			name:      "trailing_bytes_nonempty",
			g:         makeGranule(3, append(buildValidPatched3(), 0x00)),
			errSubstr: "trailing bytes",
		},
	}

	var arena AggregateArena
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := inferCodeCardinality([]EncodedGranule{tc.g}, 0); err == nil || !strings.Contains(err.Error(), tc.errSubstr) {
				t.Fatalf("inferCodeCardinality(%s) err=%v want substring %q", tc.name, err, tc.errSubstr)
			}
			// Also test FilteredGroupedCountCodes with cardinality=0 and a
			// filter granule pruned by min/max metadata (all 100s vs [1,2]).
			filterVals := make([]int64, tc.g.Rows)
			for i := range filterVals {
				filterVals[i] = 100
			}
			filterG := buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, filterVals)
			if _, _, err := arena.FilteredGroupedCountCodes([]EncodedGranule{tc.g}, []EncodedGranule{filterG}, Int64RangePredicate{Low: 1, High: 2}, 0); err == nil || !strings.Contains(err.Error(), tc.errSubstr) {
				t.Fatalf("FilteredGroupedCountCodes(pruned, card=0, %s) err=%v want substring %q", tc.name, err, tc.errSubstr)
			}
		})
	}
}

func TestPFORCodeSelectionPreservesAliasingReaderScratch(t *testing.T) {
	queryGranuleLow := buildCodeGranuleForTest(t, EncodingLowCardinalityUint32, CompressionNone, []uint32{1, 1, 3, 1}, 8)
	queryGranulePFOR := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionNone, []uint32{1, 1, 3, 1}, 8)

	targetNone := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionNone, []uint32{2, 2, 0, 2}, 8)
	targetPartial := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionNone, []uint32{1, 2, 0, 3}, 8)
	targetZSTD := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionZSTD, []uint32{1, 2, 0, 3}, 8)

	allSel, err := NewAllRowSelection(4)
	if err != nil {
		t.Fatalf("NewAllRowSelection: %v", err)
	}

	cases := []struct {
		name      string
		queryG    EncodedGranule
		targetG   EncodedGranule
		wantCount int
		wantRows  []int
	}{
		{"low_query_vs_disjoint_pfor", queryGranuleLow, targetNone, 0, nil},
		{"pfor_query_vs_disjoint_pfor", queryGranulePFOR, targetNone, 0, nil},
		{"low_query_vs_partial_pfor", queryGranuleLow, targetPartial, 2, []int{0, 3}},
		{"pfor_query_vs_partial_pfor", queryGranulePFOR, targetPartial, 2, []int{0, 3}},
		{"pfor_query_vs_compressed_pfor", queryGranulePFOR, targetZSTD, 2, []int{0, 3}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gr GranuleReader
			var scratch Uint32CodeSelectionScratch

			// CountUint32CodesIn with codes aliasing gr.codes.
			queryCodes, err := gr.DecodeUint32Codes(tc.queryG)
			if err != nil {
				t.Fatalf("DecodeUint32Codes: %v", err)
			}
			gotCount, err := gr.CountUint32CodesIn(tc.targetG, allSel, queryCodes, &scratch)
			if err != nil {
				t.Fatalf("CountUint32CodesIn: %v", err)
			}
			if gotCount != tc.wantCount {
				t.Fatalf("CountUint32CodesIn(aliasing)=%d want %d", gotCount, tc.wantCount)
			}

			// SelectUint32CodesIn with codes aliasing gr.codes.
			queryCodes, err = gr.DecodeUint32Codes(tc.queryG)
			if err != nil {
				t.Fatalf("DecodeUint32Codes: %v", err)
			}
			gotSel, err := gr.SelectUint32CodesIn(tc.targetG, allSel, queryCodes, &scratch)
			if err != nil {
				t.Fatalf("SelectUint32CodesIn: %v", err)
			}
			var gotRows []int
			for row := 0; row < 4; row++ {
				if gotSel.Contains(row) {
					gotRows = append(gotRows, row)
				}
			}
			if !slices.Equal(gotRows, tc.wantRows) {
				t.Fatalf("SelectUint32CodesIn(aliasing) rows=%v want %v", gotRows, tc.wantRows)
			}
		})
	}

	// Verify 0 heap allocations on the warmed non-aliasing hot path for both IN predicates.
	t.Run("zero_allocs_non_aliasing_hot_path", func(t *testing.T) {
		pforCodes := makeSkewedDictCodes(1024, 64, 42)
		pforG := buildCodeGranuleForTest(t, EncodingUint32PFOR, CompressionNone, pforCodes, 64)
		selAll, err := NewAllRowSelection(len(pforCodes))
		if err != nil {
			t.Fatalf("NewAllRowSelection: %v", err)
		}
		query := []uint32{1, 3, 7, 15}
		var gr GranuleReader
		var scratch Uint32CodeSelectionScratch
		if _, err := gr.CountUint32CodesIn(pforG, selAll, query, &scratch); err != nil {
			t.Fatalf("warm CountUint32CodesIn: %v", err)
		}
		if _, err := gr.SelectUint32CodesIn(pforG, selAll, query, &scratch); err != nil {
			t.Fatalf("warm SelectUint32CodesIn: %v", err)
		}
		if allocs := testing.AllocsPerRun(100, func() {
			if _, err := gr.CountUint32CodesIn(pforG, selAll, query, &scratch); err != nil {
				t.Fatalf("CountUint32CodesIn: %v", err)
			}
		}); allocs != 0 {
			t.Fatalf("CountUint32CodesIn allocs/run=%v want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(100, func() {
			if _, err := gr.SelectUint32CodesIn(pforG, selAll, query, &scratch); err != nil {
				t.Fatalf("SelectUint32CodesIn: %v", err)
			}
		}); allocs != 0 {
			t.Fatalf("SelectUint32CodesIn allocs/run=%v want 0", allocs)
		}
	})
}

func TestPFORCardinalityInferenceRejectsOutOfRangeCodesWhenGranulePruned(t *testing.T) {
	// Filter granule whose MinMax [100, 100] is pruned by predicate [1, 10],
	// ensuring FilteredGroupedCountCodes relies on cardinality inference to
	// fail closed on corrupt PFOR codes.
	prunedFilter := buildInt64GranuleForTest(t, EncodingRawInt64, CompressionNone, []int64{100, 100, 100, 100})
	prunedPred := Int64RangePredicate{Low: 1, High: 10}

	makePFORGranule := func(payload []byte) EncodedGranule {
		return EncodedGranule{
			Encoding:    EncodingUint32PFOR,
			Compression: CompressionNone,
			Rows:        4,
			RawBytes:    len(payload),
			StoredBytes: len(payload),
			Payload:     payload,
		}
	}

	// Case 1: unpatched chunk (b=3, maxBW=3, cardinality=6) with row 1 = 6 >= cardinality.
	unpatched := make([]byte, 0, 16)
	unpatched = append(unpatched, uint32PFORVersion)
	unpatched = binary.LittleEndian.AppendUint32(unpatched, 6)
	unpatched = append(unpatched, 3, 3) // b=3, maxBW=3
	unpatched = packUint32Bits(unpatched, []uint32{0, 6, 1, 2}, 3)

	// Case 2: patched chunk (b=2, maxBW=3, cardinality=6) where row 2 has lowBits=2
	// and patch residual=1: shifted (1<<2=4) < 6, but reconstructed (2 | 4 = 6) >= 6.
	patched := make([]byte, 0, 16)
	patched = append(patched, uint32PFORVersion)
	patched = binary.LittleEndian.AppendUint32(patched, 6)
	patched = append(patched, 2, 3)       // b=2, maxBW=3
	patched = append(patched, 1, 0)       // patchCount=1
	patched = packUint32Bits(patched, []uint32{0, 1, 2, 3}, 2)
	patched = append(patched, 2, 0, 1)    // idx=2, residual=1 (resBytes=1)

	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"unpatched_code_out_of_range", unpatched},
		{"patched_reconstructed_code_out_of_range", patched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseUint32PFORCardinality(tc.payload, 4); err == nil {
				t.Fatalf("parseUint32PFORCardinality(%s) = nil, want out-of-range error", tc.name)
			}
			var arena AggregateArena
			g := makePFORGranule(tc.payload)
			if _, _, err := arena.FilteredGroupedCountCodes([]EncodedGranule{g}, []EncodedGranule{prunedFilter}, prunedPred, 0); err == nil {
				t.Fatalf("FilteredGroupedCountCodes(%s, pruned) = nil, want out-of-range error", tc.name)
			}
		})
	}

	// Sanity: valid patched chunk with reconstructed code 5 < cardinality 6 passes with 0 allocs.
	validPatched := make([]byte, 0, 16)
	validPatched = append(validPatched, uint32PFORVersion)
	validPatched = binary.LittleEndian.AppendUint32(validPatched, 6)
	validPatched = append(validPatched, 2, 3)
	validPatched = append(validPatched, 1, 0)
	validPatched = packUint32Bits(validPatched, []uint32{0, 1, 1, 3}, 2) // idx=2 has low=1, res=1 => 5 < 6
	validPatched = append(validPatched, 2, 0, 1)
	if card, err := parseUint32PFORCardinality(validPatched, 4); err != nil || card != 6 {
		t.Fatalf("parseUint32PFORCardinality(valid) = (%d, %v), want (6, nil)", card, err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := parseUint32PFORCardinality(validPatched, 4); err != nil {
			t.Fatalf("parseUint32PFORCardinality(valid): %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("parseUint32PFORCardinality allocs/run=%v want 0", allocs)
	}
}
