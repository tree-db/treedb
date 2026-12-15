package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func buildSuboptimalFrontCodedBlock(entries []string, sharedLens []int) []byte {
	var totalBytes uint64
	for _, s := range entries {
		totalBytes += uint64(len(s))
	}
	var buf []byte
	buf = binary.LittleEndian.AppendUint64(buf, totalBytes)
	var tmp [binary.MaxVarintLen64]byte
	for i, s := range entries {
		shared := sharedLens[i]
		suffix := s[shared:]
		n := binary.PutUvarint(tmp[:], uint64(shared))
		buf = append(buf, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], uint64(len(suffix)))
		buf = append(buf, tmp[:n]...)
		buf = append(buf, suffix...)
	}
	return buf
}

func TestW16C_FrontCodedFlatDictionaryStrictlyAscending(t *testing.T) {
	urlVals := append([]string{""}, makeW16SortedURLDictValues(128)...)

	type testCase struct {
		name      string
		entries   []string
		shared    []int // optional manual shared lengths; nil uses maximal LCP encoder
		wantAsc   bool
		skipFwdOK bool // duplicates fail Forward mode, so skip Forward check
	}
	cases := []testCase{
		{
			name:    "empty",
			entries: nil,
			wantAsc: true,
		},
		{
			name:    "single_entry",
			entries: []string{"https://example.com/only"},
			wantAsc: true,
		},
		{
			name:    "prefix_extensions_and_jumps",
			entries: []string{"", "a", "ab", "abc", "abd", "b", "ba", "z", "z0"},
			wantAsc: true,
		},
		{
			name:    "sorted_urls_129",
			entries: urlVals,
			wantAsc: true,
		},
		{
			name:    "suboptimal_shared_prefix_still_strictly_ascending",
			entries: []string{"abcdef", "abcdeg", "abcdegh", "abce"},
			shared:  []int{0, 0, 2, 1},
			wantAsc: true,
		},
		{
			name:      "duplicate_maximal_lcp",
			entries:   []string{"alpha", "beta", "beta", "gamma"},
			wantAsc:   false,
			skipFwdOK: true,
		},
		{
			name:      "duplicate_suboptimal_shared_zero",
			entries:   []string{"alpha", "beta", "beta"},
			shared:    []int{0, 0, 0},
			wantAsc:   false,
			skipFwdOK: true,
		},
		{
			name:    "decreasing_strict_prefix",
			entries: []string{"abcdef", "abc"},
			shared:  []int{0, 3},
			wantAsc: false,
		},
		{
			name:    "decreasing_single_byte_maximal_lcp",
			entries: []string{"abc", "abe", "abd"},
			wantAsc: false,
		},
		{
			name:    "decreasing_suboptimal_shared_zero",
			entries: []string{"abd", "abc"},
			shared:  []int{0, 0},
			wantAsc: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var block []byte
			if tc.shared != nil {
				block = buildSuboptimalFrontCodedBlock(tc.entries, tc.shared)
			} else if len(tc.entries) == 0 {
				block = binary.LittleEndian.AppendUint64(nil, 0)
			} else {
				var totalBytes uint64
				for _, s := range tc.entries {
					totalBytes += uint64(len(s))
				}
				var ok bool
				block, ok = encodeFrontCodedDictionaryBlock(nil, tc.entries, totalBytes, 0)
				if !ok {
					t.Fatalf("encodeFrontCodedDictionaryBlock failed")
				}
			}

			// 1. Flat-only fast path (SkipUTF8Validation=true and false).
			for _, skipUTF8 := range []bool{false, true} {
				outFlat := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
				mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: skipUTF8}
				if err := decodeIndexedFrontCodedColumnBlockForMode("col", block, len(tc.entries), mode, &outFlat); err != nil {
					t.Fatalf("flat-only decode(skipUTF8=%v) err=%v", skipUTF8, err)
				}
				flat := outFlat.FlatValuesByCode["col"]
				if flat.StrictlyAscending != tc.wantAsc {
					t.Fatalf("flat-only(skipUTF8=%v) StrictlyAscending=%v want %v", skipUTF8, flat.StrictlyAscending, tc.wantAsc)
				}
				if flat.Len() != len(tc.entries) {
					t.Fatalf("flat.Len()=%d want %d", flat.Len(), len(tc.entries))
				}
			}

			// 2. General path (ValuesByCode + FlatValuesByCode, plus Forward if unique).
			outGen := DecodedDictionaries{
				Forward:          make(map[string]map[string]int64, 1),
				ValuesByCode:     make(map[string][]string, 1),
				FlatValuesByCode: make(map[string]FlatDictionary, 1),
			}
			genMode := DictionaryDecodeMode{
				Forward:          !tc.skipFwdOK,
				ValuesByCode:     true,
				FlatValuesByCode: true,
			}
			if err := decodeIndexedFrontCodedColumnBlockForMode("col", block, len(tc.entries), genMode, &outGen); err != nil {
				t.Fatalf("general decode err=%v", err)
			}
			flat := outGen.FlatValuesByCode["col"]
			if flat.StrictlyAscending != tc.wantAsc {
				t.Fatalf("general StrictlyAscending=%v want %v", flat.StrictlyAscending, tc.wantAsc)
			}
		})
	}
}

func buildWideW16CTestPartImage(t testing.TB, numIntCols, numStrCols, dictCard, numRows int) (ColumnPartImage, *ColumnPart, []string) {
	t.Helper()
	defs := make([]ColumnDefinition, 0, 1+numIntCols+numStrCols)
	defs = append(defs, ColumnDefinition{
		Name:     "id",
		Type:     ColumnTypeInt64,
		Encoding: EncodingDeltaVarint,
	})
	for i := 0; i < numIntCols; i++ {
		defs = append(defs, ColumnDefinition{
			Name:     fmt.Sprintf("i_%03d", i),
			Type:     ColumnTypeInt64,
			Encoding: EncodingDeltaVarint,
		})
	}
	strNames := make([]string, numStrCols)
	dicts := make(map[string]map[string]int64, numStrCols)
	urlVals := makeW16SortedURLDictValues(dictCard)
	for i := 0; i < numStrCols; i++ {
		name := fmt.Sprintf("s_%02d", i)
		strNames[i] = name
		defs = append(defs, ColumnDefinition{
			Name:        name,
			Type:        ColumnTypeLowCardinalityCode,
			Cardinality: uint32(dictCard),
		})
		d := make(map[string]int64, dictCard)
		for code, v := range urlVals {
			d[fmt.Sprintf("c%02d/%s", i, v)] = int64(code)
		}
		dicts[name] = d
	}

	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           defs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:        256,
			DefaultCodecBlockRows: 256,
		},
	}
	intCols := make(map[string][]int64, 1+numIntCols+numStrCols)
	ids := make([]int64, numRows)
	for r := 0; r < numRows; r++ {
		ids[r] = int64(r + 1)
	}
	intCols["id"] = ids
	for i := 0; i < numIntCols; i++ {
		vals := make([]int64, numRows)
		for r := 0; r < numRows; r++ {
			vals[r] = int64(r*17 + i)
		}
		intCols[fmt.Sprintf("i_%03d", i)] = vals
	}
	for i, name := range strNames {
		codes := make([]int64, numRows)
		for r := 0; r < numRows; r++ {
			codes[r] = int64((r + i) % dictCard)
		}
		intCols[name] = codes
	}

	part, err := BuildColumnPart(1, opts, Batch{Rows: numRows, Columns: intCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsedImg, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	parsedPart, err := ColumnPartFromImageWithOptions(parsedImg, ColumnPartImageReadOptions{})
	if err != nil {
		t.Fatalf("ColumnPartFromImageWithOptions: %v", err)
	}
	return parsedImg, parsedPart, strNames
}

func TestW16C_DictionariesForModesWithCardinalities_ZeroDescriptorReparse(t *testing.T) {
	img, part, strNames := buildWideW16CTestPartImage(t, 84, 20, 64, 512)
	lowCard, err := LowCardinalityColumnCardinalities(part.Columns)
	if err != nil {
		t.Fatalf("LowCardinalityColumnCardinalities: %v", err)
	}
	if len(lowCard) != len(strNames) {
		t.Fatalf("len(lowCard)=%d want %d", len(lowCard), len(strNames))
	}

	modes := map[string]DictionaryDecodeMode{
		strNames[0]: {FlatValuesByCode: true, SkipUTF8Validation: true},
		strNames[5]: {Forward: true, FlatValuesByCode: true},
	}

	beforeLegacy := DescriptorSectionDecodeForDictionariesCalls()
	wantDecoded, err := img.DictionariesForModes(modes)
	if err != nil {
		t.Fatalf("DictionariesForModes: %v", err)
	}
	if gotDelta := DescriptorSectionDecodeForDictionariesCalls() - beforeLegacy; gotDelta != 1 {
		t.Fatalf("DictionariesForModes descriptor parses=%d want 1", gotDelta)
	}

	beforeFast := DescriptorSectionDecodeForDictionariesCalls()
	gotDecoded, err := img.DictionariesForModesWithCardinalities(modes, lowCard)
	if err != nil {
		t.Fatalf("DictionariesForModesWithCardinalities: %v", err)
	}
	if gotDelta := DescriptorSectionDecodeForDictionariesCalls() - beforeFast; gotDelta != 0 {
		t.Fatalf("DictionariesForModesWithCardinalities descriptor parses=%d want 0", gotDelta)
	}

	for _, name := range []string{strNames[0], strNames[5]} {
		wf := wantDecoded.FlatValuesByCode[name]
		gf := gotDecoded.FlatValuesByCode[name]
		if !gf.StrictlyAscending {
			t.Fatalf("column %s: expected StrictlyAscending=true on front-coded flat dict", name)
		}
		if string(wf.Arena) != string(gf.Arena) || len(wf.Offsets) != len(gf.Offsets) {
			t.Fatalf("column %s flat dict mismatch", name)
		}
	}

	// Point-value lookup also avoids descriptor re-parsing.
	codes := map[string]int64{strNames[0]: 7, strNames[5]: 19}
	wantVals, err := img.DictionaryValuesAtCodes(codes)
	if err != nil {
		t.Fatalf("DictionaryValuesAtCodes: %v", err)
	}
	beforePoint := DescriptorSectionDecodeForDictionariesCalls()
	gotVals, err := img.DictionaryValuesAtCodesWithCardinalities(codes, lowCard)
	if err != nil {
		t.Fatalf("DictionaryValuesAtCodesWithCardinalities: %v", err)
	}
	if gotDelta := DescriptorSectionDecodeForDictionariesCalls() - beforePoint; gotDelta != 0 {
		t.Fatalf("DictionaryValuesAtCodesWithCardinalities descriptor parses=%d want 0", gotDelta)
	}
	for k, wv := range wantVals {
		if gotVals[k] != wv {
			t.Fatalf("code lookup %s=%q want %q", k, gotVals[k], wv)
		}
	}

	// Corrupt cardinality mismatch is still caught identically.
	badCard := make(map[string]uint32, len(lowCard))
	for k, v := range lowCard {
		badCard[k] = v
	}
	badCard[strNames[0]] = 999
	if _, err := img.DictionariesForModesWithCardinalities(modes, badCard); err == nil || !strings.Contains(err.Error(), "does not match cardinality") {
		t.Fatalf("expected cardinality mismatch error, got %v", err)
	}
}

func BenchmarkW16C_DictionariesForModes_DescriptorParseVsPreparsed(b *testing.B) {
	img, part, strNames := buildWideW16CTestPartImage(b, 84, 20, 64, 512)
	lowCard, err := LowCardinalityColumnCardinalities(part.Columns)
	if err != nil {
		b.Fatalf("LowCardinalityColumnCardinalities: %v", err)
	}
	modes := map[string]DictionaryDecodeMode{
		strNames[0]: {FlatValuesByCode: true, SkipUTF8Validation: true},
	}

	b.Run("LegacyReparseDescriptor", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := img.DictionariesForModes(modes); err != nil {
				b.Fatalf("DictionariesForModes: %v", err)
			}
		}
	})

	b.Run("PreparsedCardinalities", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := img.DictionariesForModesWithCardinalities(modes, lowCard); err != nil {
				b.Fatalf("DictionariesForModesWithCardinalities: %v", err)
			}
		}
	})
}
