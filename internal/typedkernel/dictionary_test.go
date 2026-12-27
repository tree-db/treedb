package typedkernel_test

import (
	"strings"
	"testing"

	"treedb.dev/internal/columnlayout"
	"treedb.dev/internal/columnsemantics"
	"treedb.dev/internal/typedcolumn"
	"treedb.dev/internal/typedkernel"
)

func TestDictionaryCodePredicateHelpersSelectionParity(t *testing.T) {
	codes := []uint32{0, 2, 1, 2, 3, 1, 4, 2, 0, 3, 2, 1, 4, 4, 2, 0}
	builder := typedcolumn.NewGranuleBuilder(typedcolumn.Config{Encoding: typedcolumn.EncodingLowCardinalityUint32, Compression: typedcolumn.CompressionNone})
	granule, err := builder.BuildUint32Codes(codes, 5)
	if err != nil {
		t.Fatalf("BuildUint32Codes: %v", err)
	}
	selections := map[string]typedcolumn.RowSelection{
		"all":    mustSelection(typedcolumn.NewAllRowSelection(len(codes))),
		"empty":  mustSelection(typedcolumn.NewEmptyRowSelection(len(codes))),
		"range":  mustSelection(typedcolumn.NewRangeRowSelection(len(codes), 2, 13)),
		"ranges": mustSelection(typedcolumn.NewRangesRowSelection(len(codes), []typedcolumn.RowRange{{Start: 0, End: 3}, {Start: 7, End: 12}})),
		"bitmap": mustSelection(typedcolumn.NewBitmapRowSelection(len(codes), []uint64{(1 << 0) | (1 << 2) | (1 << 7) | (1 << 14)})),
		"sparse": mustSelection(typedcolumn.NewSparseRowSelection(len(codes), []int{1, 4, 5, 9, 15})),
	}
	var scratch typedkernel.Scratch
	var reader typedcolumn.GranuleReader
	for shape, selection := range selections {
		t.Run(shape+"/eq", func(t *testing.T) {
			req := typedkernel.DictionaryPredicateRequest{Rows: len(codes), Selection: selection, Granule: granule, HasGranule: true, Reader: &reader, Code: 2}
			wantRows := expectedDictionaryRows(codes, selection, map[uint32]struct{}{2: {}})
			gotCount, err := typedkernel.CountDictionaryCode(req)
			if err != nil {
				t.Fatalf("CountDictionaryCode: %v", err)
			}
			if gotCount != len(wantRows) {
				t.Fatalf("CountDictionaryCode=%d want %d", gotCount, len(wantRows))
			}
			gotSelection, err := typedkernel.SelectDictionaryCode(req, &scratch)
			if err != nil {
				t.Fatalf("SelectDictionaryCode: %v", err)
			}
			if gotRows := gotSelection.AppendRows(nil); !equalCodeRowsKernel(gotRows, wantRows) {
				t.Fatalf("SelectDictionaryCode rows=%v want %v", gotRows, wantRows)
			}
		})
		t.Run(shape+"/in", func(t *testing.T) {
			req := typedkernel.DictionaryPredicateRequest{Rows: len(codes), Selection: selection, Granule: granule, HasGranule: true, Reader: &reader, Codes: []uint32{1, 4, 99}}
			wantRows := expectedDictionaryRows(codes, selection, map[uint32]struct{}{1: {}, 4: {}, 99: {}})
			gotCount, err := typedkernel.CountDictionaryCodesIn(req, &scratch)
			if err != nil {
				t.Fatalf("CountDictionaryCodesIn: %v", err)
			}
			if gotCount != len(wantRows) {
				t.Fatalf("CountDictionaryCodesIn=%d want %d", gotCount, len(wantRows))
			}
			gotSelection, err := typedkernel.SelectDictionaryCodesIn(req, &scratch)
			if err != nil {
				t.Fatalf("SelectDictionaryCodesIn: %v", err)
			}
			if gotRows := gotSelection.AppendRows(nil); !equalCodeRowsKernel(gotRows, wantRows) {
				t.Fatalf("SelectDictionaryCodesIn rows=%v want %v", gotRows, wantRows)
			}
		})
	}
}

func TestDictionaryCodeRangePredicateParity(t *testing.T) {
	const numRows = 135
	type encodingCase struct {
		name        string
		encoding    typedcolumn.Encoding
		cardinality uint32
		codes       []uint32
		ranges      []struct {
			name     string
			lowCode  uint32
			highCode uint32
		}
	}
	makeCodes := func(cardinality uint32) []uint32 {
		out := make([]uint32, numRows)
		for i := range out {
			switch i % 7 {
			case 0:
				out[i] = 0
			case 1:
				out[i] = 1
			case 2:
				out[i] = 2
			case 3:
				out[i] = 3
			case 4:
				out[i] = cardinality / 2
			case 5:
				out[i] = cardinality - 2
			default:
				out[i] = cardinality - 1
			}
		}
		return out
	}

	cases := []encodingCase{
		{
			name:        "lowcard_width1",
			encoding:    typedcolumn.EncodingLowCardinalityUint32,
			cardinality: 16,
			codes:       makeCodes(16),
			ranges: []struct {
				name     string
				lowCode  uint32
				highCode uint32
			}{
				{name: "interior", lowCode: 1, highCode: 8},
				{name: "single", lowCode: 2, highCode: 2},
				{name: "full", lowCode: 0, highCode: 15},
				{name: "inverted", lowCode: 5, highCode: 2},
				{name: "high_oob", lowCode: 8, highCode: 99},
				{name: "both_oob", lowCode: 20, highCode: 99},
			},
		},
		{
			name:        "lowcard_width2",
			encoding:    typedcolumn.EncodingLowCardinalityUint32,
			cardinality: 300,
			codes:       makeCodes(300),
			ranges: []struct {
				name     string
				lowCode  uint32
				highCode uint32
			}{
				{name: "interior", lowCode: 1, highCode: 150},
				{name: "single", lowCode: 150, highCode: 150},
				{name: "full", lowCode: 0, highCode: 299},
				{name: "inverted", lowCode: 200, highCode: 100},
				{name: "high_oob", lowCode: 150, highCode: 500},
				{name: "both_oob", lowCode: 300, highCode: 500},
			},
		},
		{
			name:        "lowcard_width4",
			encoding:    typedcolumn.EncodingLowCardinalityUint32,
			cardinality: 70000,
			codes:       makeCodes(70000),
			ranges: []struct {
				name     string
				lowCode  uint32
				highCode uint32
			}{
				{name: "interior", lowCode: 2, highCode: 35000},
				{name: "single", lowCode: 35000, highCode: 35000},
				{name: "full", lowCode: 0, highCode: 69999},
				{name: "inverted", lowCode: 40000, highCode: 10},
				{name: "high_oob", lowCode: 35000, highCode: 90000},
				{name: "both_oob", lowCode: 70000, highCode: 90000},
			},
		},
		{
			name:        "uint32_pfor",
			encoding:    typedcolumn.EncodingUint32PFOR,
			cardinality: 300,
			codes:       makeCodes(300),
			ranges: []struct {
				name     string
				lowCode  uint32
				highCode uint32
			}{
				{name: "interior", lowCode: 1, highCode: 150},
				{name: "single", lowCode: 150, highCode: 150},
				{name: "full", lowCode: 0, highCode: 299},
				{name: "inverted", lowCode: 200, highCode: 100},
				{name: "high_oob", lowCode: 150, highCode: 500},
				{name: "both_oob", lowCode: 300, highCode: 500},
			},
		},
	}

	bitmapWords := make([]uint64, (numRows+63)/64)
	for _, r := range []int{0, 2, 7, 14, 31, 63, 64, 65, 97, 127, 128, 134} {
		bitmapWords[r/64] |= uint64(1) << (r % 64)
	}
	selections := map[string]typedcolumn.RowSelection{
		"all":    mustSelection(typedcolumn.NewAllRowSelection(numRows)),
		"empty":  mustSelection(typedcolumn.NewEmptyRowSelection(numRows)),
		"range":  mustSelection(typedcolumn.NewRangeRowSelection(numRows, 5, 130)),
		"ranges": mustSelection(typedcolumn.NewRangesRowSelection(numRows, []typedcolumn.RowRange{{Start: 0, End: 19}, {Start: 60, End: 75}, {Start: 120, End: 135}})),
		"bitmap": mustSelection(typedcolumn.NewBitmapRowSelection(numRows, bitmapWords)),
		"sparse": mustSelection(typedcolumn.NewSparseRowSelection(numRows, []int{1, 4, 5, 9, 15, 64, 99, 134})),
	}

	var scratch typedkernel.Scratch
	var reader typedcolumn.GranuleReader
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder := typedcolumn.NewGranuleBuilder(typedcolumn.Config{Encoding: tc.encoding, Compression: typedcolumn.CompressionNone})
			granule, err := builder.BuildUint32Codes(tc.codes, tc.cardinality)
			if err != nil {
				t.Fatalf("BuildUint32Codes(%s): %v", tc.name, err)
			}
			for shape, selection := range selections {
				for _, rg := range tc.ranges {
					t.Run(shape+"/"+rg.name, func(t *testing.T) {
						wantRows := expectedDictionaryRangeRows(tc.codes, selection, rg.lowCode, rg.highCode)
						req := typedkernel.DictionaryPredicateRequest{
							Rows:       numRows,
							Selection:  selection,
							Granule:    granule,
							HasGranule: true,
							Reader:     &reader,
							LowCode:    rg.lowCode,
							HighCode:   rg.highCode,
						}
						gotCount, err := typedkernel.CountDictionaryCodeRange(req)
						if err != nil {
							t.Fatalf("CountDictionaryCodeRange: %v", err)
						}
						if gotCount != len(wantRows) {
							t.Fatalf("CountDictionaryCodeRange=%d want %d", gotCount, len(wantRows))
						}
						gotSelection, err := typedkernel.SelectDictionaryCodeRange(req, &scratch)
						if err != nil {
							t.Fatalf("SelectDictionaryCodeRange: %v", err)
						}
						if gotRows := gotSelection.AppendRows(nil); !equalCodeRowsKernel(gotRows, wantRows) {
							t.Fatalf("SelectDictionaryCodeRange rows=%v want %v", gotRows, wantRows)
						}
						// Verify nil Reader and nil Scratch also succeed with identical results.
						req.Reader = nil
						gotCountNil, err := typedkernel.CountDictionaryCodeRange(req)
						if err != nil || gotCountNil != len(wantRows) {
							t.Fatalf("CountDictionaryCodeRange(nil reader)=%d err=%v want %d", gotCountNil, err, len(wantRows))
						}
						gotSelectionNil, err := typedkernel.SelectDictionaryCodeRange(req, nil)
						if err != nil {
							t.Fatalf("SelectDictionaryCodeRange(nil scratch): %v", err)
						}
						if gotRows := gotSelectionNil.AppendRows(nil); !equalCodeRowsKernel(gotRows, wantRows) {
							t.Fatalf("SelectDictionaryCodeRange(nil scratch) rows=%v want %v", gotRows, wantRows)
						}
					})
				}
			}
		})
	}
}

func TestDictionaryCodeRangePredicateFailClosed(t *testing.T) {
	codes := []uint32{0, 1, 2, 3}
	builder := typedcolumn.NewGranuleBuilder(typedcolumn.Config{Encoding: typedcolumn.EncodingLowCardinalityUint32, Compression: typedcolumn.CompressionNone})
	granule, err := builder.BuildUint32Codes(codes, 4)
	if err != nil {
		t.Fatalf("BuildUint32Codes: %v", err)
	}
	intBuilder := typedcolumn.NewGranuleBuilder(typedcolumn.Config{Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone})
	intGranule, err := intBuilder.BuildInt64([]int64{1, 2, 3, 4})
	if err != nil {
		t.Fatalf("BuildInt64: %v", err)
	}
	allSel := mustSelection(typedcolumn.NewAllRowSelection(len(codes)))
	wrongSel := mustSelection(typedcolumn.NewAllRowSelection(len(codes) + 1))

	errCases := []struct {
		name string
		req  typedkernel.DictionaryPredicateRequest
	}{
		{
			name: "missing_granule",
			req:  typedkernel.DictionaryPredicateRequest{Rows: len(codes), Selection: allSel, Granule: granule, HasGranule: false, LowCode: 0, HighCode: 2},
		},
		{
			name: "negative_rows",
			req:  typedkernel.DictionaryPredicateRequest{Rows: -1, Selection: allSel, Granule: granule, HasGranule: true, LowCode: 0, HighCode: 2},
		},
		{
			name: "selection_rows_mismatch",
			req:  typedkernel.DictionaryPredicateRequest{Rows: len(codes), Selection: wrongSel, Granule: granule, HasGranule: true, LowCode: 0, HighCode: 2},
		},
		{
			name: "granule_rows_mismatch",
			req:  typedkernel.DictionaryPredicateRequest{Rows: len(codes) + 1, Selection: wrongSel, Granule: granule, HasGranule: true, LowCode: 0, HighCode: 2},
		},
		{
			name: "wrong_encoding",
			req:  typedkernel.DictionaryPredicateRequest{Rows: len(codes), Selection: allSel, Granule: intGranule, HasGranule: true, LowCode: 0, HighCode: 2},
		},
	}

	var scratch typedkernel.Scratch
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := typedkernel.CountDictionaryCodeRange(tc.req); err == nil {
				t.Fatalf("CountDictionaryCodeRange(%s) err=nil want error", tc.name)
			}
			if _, err := typedkernel.SelectDictionaryCodeRange(tc.req, &scratch); err == nil {
				t.Fatalf("SelectDictionaryCodeRange(%s) err=nil want error", tc.name)
			}
		})
	}
}

func expectedDictionaryRangeRows(codes []uint32, selection typedcolumn.RowSelection, lowCode, highCode uint32) []int {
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

func TestDictionaryRegistryFallbackStance(t *testing.T) {
	reg := typedkernel.DefaultRegistry()
	sem := dictionarySemantic(false, "")
	layout := dictionaryLayout(false, "")
	for _, op := range []typedkernel.AggregateOp{typedkernel.OpDictionaryGroupBy, typedkernel.OpDictionaryCount, typedkernel.OpDictionaryCountDistinct} {
		t.Run(string(op), func(t *testing.T) {
			_, err := reg.Dispatch(typedkernel.DispatchRequest{Operation: op, Semantic: sem, Layout: layout})
			if err == nil || !strings.Contains(err.Error(), "no kernel registered") {
				t.Fatalf("dictionary dispatch err=%v want explicit no-kernel fallback", err)
			}
		})
	}
	_, err := reg.Dispatch(typedkernel.DispatchRequest{Operation: typedkernel.AggregateOp(columnsemantics.OpStringPrefix), Semantic: sem, Layout: layout})
	if err == nil || !strings.Contains(err.Error(), "unsupported aggregate operation") {
		t.Fatalf("string prefix dispatch err=%v want unsupported aggregate operation", err)
	}
	_, err = reg.Dispatch(typedkernel.DispatchRequest{Operation: typedkernel.AggregateOp(columnsemantics.OpStringLexicalRange), Semantic: sem, Layout: layout})
	if err == nil || !strings.Contains(err.Error(), "unsupported aggregate operation") {
		t.Fatalf("string lexical range dispatch err=%v want unsupported aggregate operation", err)
	}
}

func dictionarySemantic(ordered bool, collation string) columnsemantics.Descriptor {
	return columnsemantics.Descriptor{Logical: columnsemantics.LogicalString, Physical: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32, DictionaryOrder: ordered, DictionaryCollation: collation}
}

func dictionaryLayout(ordered bool, collation string) columnlayout.Capabilities {
	return columnlayout.CapabilitiesFor(columnlayout.Descriptor{Logical: columnsemantics.LogicalString, Physical: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32, Compression: typedcolumn.CompressionNone, Dictionary: true, DictionaryOrder: ordered, DictionaryCollation: collation})
}

func expectedDictionaryRows(codes []uint32, selection typedcolumn.RowSelection, want map[uint32]struct{}) []int {
	rows := selection.AppendRows(nil)
	out := rows[:0]
	for _, row := range rows {
		if _, ok := want[codes[row]]; ok {
			out = append(out, row)
		}
	}
	return out
}

func equalCodeRowsKernel(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}
