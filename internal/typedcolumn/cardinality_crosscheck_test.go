package typedcolumn

import (
	"encoding/binary"
	"strings"
	"testing"
)

func buildLowCardinalityCrossCheckFixture(
	t *testing.T,
	encoding Encoding,
	compression Compression,
	colCardinality uint32,
	granuleCardinality uint32,
	codes []uint32,
	mutateGranule func(g *EncodedGranule),
	buildImage bool,
) (*ColumnPart, ColumnPartImage) {
	t.Helper()

	rows := len(codes)
	ids := make([]int64, rows)
	placeholder := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
		placeholder[i] = int64(i % int(colCardinality))
	}

	builder, err := NewColumnPartBuilder(Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
			{
				Name:          "code",
				Type:          ColumnTypeLowCardinalityCode,
				Encoding:      encoding,
				Compression:   compression,
				Cardinality:   colCardinality,
				StatsDisabled: true,
			},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows},
	})
	if err != nil {
		t.Fatalf("NewColumnPartBuilder: %v", err)
	}
	part, err := builder.Build(1, Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":   ids,
			"code": placeholder,
		},
	})
	if err != nil {
		t.Fatalf("builder.Build: %v", err)
	}

	gb := NewGranuleBuilder(Config{
		Encoding:    encoding,
		Compression: compression,
	})
	tampered, err := gb.BuildUint32Codes(codes, granuleCardinality)
	if err != nil {
		t.Fatalf("BuildUint32Codes(encoding=%s, comp=%s, card=%d): %v", encoding, compression, granuleCardinality, err)
	}
	if compression == CompressionZSTD && tampered.Compression != CompressionZSTD {
		t.Fatalf("expected ZSTD compression to be kept for fixture (encoding=%s), got %s (raw=%d stored=%d)",
			encoding, tampered.Compression, tampered.RawBytes, tampered.StoredBytes)
	}
	if mutateGranule != nil {
		mutateGranule(&tampered)
	}

	col := part.Columns["code"]
	if len(col.Blocks) != 1 {
		t.Fatalf("expected 1 block, got %d", len(col.Blocks))
	}
	col.Blocks[0].Granule = tampered
	col.Blocks[0].Descriptor.Encoding = tampered.Encoding
	col.Blocks[0].Descriptor.Compression = tampered.Compression
	col.Blocks[0].Descriptor.RawBytes = tampered.RawBytes
	col.Blocks[0].Descriptor.StoredBytes = tampered.StoredBytes
	part.Columns["code"] = col

	for i := range part.Descriptor.Columns {
		if part.Descriptor.Columns[i].Name == "code" {
			part.Descriptor.Columns[i].Blocks[0] = col.Blocks[0].Descriptor
		}
	}

	if !buildImage {
		return part, ColumnPartImage{}
	}

	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{
			"id":   "int64",
			"code": "string",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	return part, image
}

func tamperColumnDescriptorInImage(
	t *testing.T,
	image ColumnPartImage,
	column string,
	cardinality uint32,
	overrideMinMax bool,
	hasMinMax bool,
	minVal int64,
	maxVal int64,
) ColumnPartImage {
	t.Helper()
	corrupt := cloneColumnPartImageBytes(image)
	section := mustValidationSection(t, corrupt, ColumnPartImageSectionDescriptor)
	dec := columnPartImageDecoder{data: corrupt.sectionBytes(section)}
	mustValidationSkipU16(t, &dec)
	mustValidationSkipU64(t, &dec)
	mustValidationReadU32(t, &dec)
	mustValidationSkipI64(t, &dec)
	mustValidationSkipI64(t, &dec)
	if _, err := dec.stringSlice(); err != nil {
		t.Fatalf("decode logical primary key: %v", err)
	}
	granuleCount := mustValidationReadU32(t, &dec)
	granuleBytes := int(granuleCount) * 64
	if err := dec.require(granuleBytes); err != nil {
		t.Fatalf("skip descriptor granules: %v", err)
	}
	dec.offset += granuleBytes
	columnCount := mustValidationReadU32(t, &dec)
	found := false
	for i := 0; i < int(columnCount); i++ {
		name, err := dec.str()
		if err != nil {
			t.Fatalf("decode descriptor column name: %v", err)
		}
		mustValidationSkipU16(t, &dec)
		cardOffset := section.Offset + dec.offset
		mustValidationReadU32(t, &dec) // cardinality
		mustValidationReadU32(t, &dec) // fixed_width_elements
		mustValidationReadU32(t, &dec) // bits_per_element
		blockCount := mustValidationReadU32(t, &dec)
		if name == column {
			if blockCount == 0 {
				t.Fatalf("descriptor column %q has no blocks", column)
			}
			binary.LittleEndian.PutUint32(corrupt.Bytes[cardOffset:cardOffset+4], cardinality)
			if overrideMinMax {
				block0Offset := section.Offset + dec.offset
				if hasMinMax {
					binary.LittleEndian.PutUint16(corrupt.Bytes[block0Offset+76:block0Offset+78], 1)
				} else {
					binary.LittleEndian.PutUint16(corrupt.Bytes[block0Offset+76:block0Offset+78], 0)
				}
				binary.LittleEndian.PutUint64(corrupt.Bytes[block0Offset+78:block0Offset+86], uint64(minVal))
				binary.LittleEndian.PutUint64(corrupt.Bytes[block0Offset+86:block0Offset+94], uint64(maxVal))
			}
			found = true
			break
		}
		for b := 0; b < int(blockCount); b++ {
			if _, _, err := decodeColumnBlockDescriptorAndGranule(&dec); err != nil {
				t.Fatalf("skip descriptor block %d for %q: %v", b, name, err)
			}
		}
	}
	if !found {
		t.Fatalf("descriptor missing column %q", column)
	}
	parsed, err := ParseColumnPartImage(corrupt.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	return parsed
}

func makeCrossCheckCodes(rows int, maxVal uint32, injectOutOfRange bool, outOfRangeCode uint32) []uint32 {
	codes := make([]uint32, rows)
	for i := range codes {
		// Low-entropy periodic pattern so ZSTD reliably compresses both
		// EncodingLowCardinalityUint32 and EncodingUint32PFOR fixtures.
		codes[i] = uint32((i / 8) % int(maxVal))
	}
	if injectOutOfRange {
		codes[rows/2] = outOfRangeCode
	}
	return codes
}

func assertScannerFailsClosed(t *testing.T, part *ColumnPart, wantSubstr string) {
	t.Helper()
	scanner := part.NewScanner()

	if _, err := scanner.ScanProjected([]string{"code"}); err == nil {
		t.Fatalf("ScanProjected unexpectedly succeeded; want error containing %q", wantSubstr)
	} else if !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("ScanProjected err=%q want substring %q", err.Error(), wantSubstr)
	}

	if _, err := scanner.ScanProjectedRows([]string{"code"}, []int{0, part.Descriptor.RowCount / 2}); err == nil {
		t.Fatalf("ScanProjectedRows unexpectedly succeeded; want error containing %q", wantSubstr)
	} else if !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("ScanProjectedRows err=%q want substring %q", err.Error(), wantSubstr)
	}

	if _, err := scanner.ValueAt(RowLocator{PartID: part.Descriptor.PartID, PartRow: part.Descriptor.RowCount / 2}, "code"); err == nil {
		t.Fatalf("ValueAt unexpectedly succeeded; want error containing %q", wantSubstr)
	} else if !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("ValueAt err=%q want substring %q", err.Error(), wantSubstr)
	}
}

func TestCardinalityCrossCheckValidParts(t *testing.T) {
	const rows = 1024
	const colCard = uint32(16)

	encodings := []Encoding{EncodingLowCardinalityUint32, EncodingUint32PFOR}
	compressions := []Compression{CompressionNone, CompressionZSTD}
	granuleCards := []struct {
		name string
		card uint32
	}{
		{name: "exact_cardinality", card: colCard},
		{name: "subset_cardinality", card: 8},
	}

	for _, enc := range encodings {
		for _, comp := range compressions {
			for _, gc := range granuleCards {
				t.Run(enc.String()+"_"+comp.String()+"_"+gc.name, func(t *testing.T) {
					codes := makeCrossCheckCodes(rows, gc.card, false, 0)
					part, image := buildLowCardinalityCrossCheckFixture(t, enc, comp, colCard, gc.card, codes, nil, true)

					reopened, err := ColumnPartFromImage(image)
					if err != nil {
						t.Fatalf("ColumnPartFromImage valid part: %v", err)
					}

					for _, target := range []*ColumnPart{part, reopened} {
						scanner := target.NewScanner()
						res, err := scanner.ScanProjected([]string{"code"})
						if err != nil {
							t.Fatalf("ScanProjected valid part: %v", err)
						}
						got := res.Columns["code"]
						if len(got) != rows {
							t.Fatalf("ScanProjected rows=%d want %d", len(got), rows)
						}
						for i, want := range codes {
							if got[i] != int64(want) {
								t.Fatalf("row %d got=%d want=%d", i, got[i], want)
							}
						}

						rowRes, err := scanner.ScanProjectedRows([]string{"code"}, []int{0, rows / 2, rows - 1})
						if err != nil {
							t.Fatalf("ScanProjectedRows valid part: %v", err)
						}
						if rowRes.Columns["code"][1] != int64(codes[rows/2]) {
							t.Fatalf("ScanProjectedRows mid got=%d want=%d", rowRes.Columns["code"][1], codes[rows/2])
						}

						val, err := scanner.ValueAt(RowLocator{PartID: target.Descriptor.PartID, PartRow: rows / 2}, "code")
						if err != nil {
							t.Fatalf("ValueAt valid part: %v", err)
						}
						if val != int64(codes[rows/2]) {
							t.Fatalf("ValueAt got=%d want=%d", val, codes[rows/2])
						}
					}
				})
			}
		}
	}
}

func TestCardinalityCrossCheckTamperedInflatedHeaderAndCodes(t *testing.T) {
	const rows = 1024
	const colCard = uint32(16)
	const inflatedCard = uint32(1000)

	encodings := []Encoding{EncodingLowCardinalityUint32, EncodingUint32PFOR}
	compressions := []Compression{CompressionNone, CompressionZSTD}

	type tamperCase struct {
		name             string
		injectOutOfRange bool
		mutateGranule    func(g *EncodedGranule)
		expectImageFail  func(comp Compression) bool
		wantImageErr     string
		wantScannerErr   string
	}

	cases := []tamperCase{
		{
			name:             "inflated_header_out_of_range_code_with_tampered_minmax",
			injectOutOfRange: true,
			// BuildUint32Codes sets HasMinMax=true with Max=500 >= colCard(16).
			mutateGranule: nil,
			expectImageFail: func(Compression) bool {
				return true
			},
			wantImageErr:   "outside cardinality",
			wantScannerErr: "outside cardinality",
		},
		{
			name:             "inflated_header_out_of_range_code_with_clamped_minmax",
			injectOutOfRange: true,
			mutateGranule: func(g *EncodedGranule) {
				g.HasMinMax = true
				g.Min = 0
				g.Max = int64(colCard - 1)
			},
			expectImageFail: func(comp Compression) bool {
				return comp == CompressionNone
			},
			wantImageErr:   "exceeds column cardinality",
			wantScannerErr: "exceeds column cardinality",
		},
		{
			name:             "inflated_header_out_of_range_code_without_minmax",
			injectOutOfRange: true,
			mutateGranule: func(g *EncodedGranule) {
				g.HasMinMax = false
				g.Min = 0
				g.Max = 0
			},
			expectImageFail: func(comp Compression) bool {
				return comp == CompressionNone
			},
			wantImageErr:   "exceeds column cardinality",
			wantScannerErr: "exceeds column cardinality",
		},
		{
			name:             "inflated_header_in_range_codes_with_valid_minmax",
			injectOutOfRange: false,
			mutateGranule:    nil,
			expectImageFail: func(comp Compression) bool {
				return comp == CompressionNone
			},
			wantImageErr:   "exceeds column cardinality",
			wantScannerErr: "exceeds column cardinality",
		},
		{
			name:             "inflated_header_in_range_codes_without_minmax",
			injectOutOfRange: false,
			mutateGranule: func(g *EncodedGranule) {
				g.HasMinMax = false
				g.Min = 0
				g.Max = 0
			},
			expectImageFail: func(comp Compression) bool {
				return comp == CompressionNone
			},
			wantImageErr:   "exceeds column cardinality",
			wantScannerErr: "exceeds column cardinality",
		},
	}

	for _, enc := range encodings {
		for _, comp := range compressions {
			for _, tc := range cases {
				t.Run(enc.String()+"_"+comp.String()+"_"+tc.name, func(t *testing.T) {
					codes := makeCrossCheckCodes(rows, colCard, tc.injectOutOfRange, 500)
					part, image := buildLowCardinalityCrossCheckFixture(t, enc, comp, colCard, inflatedCard, codes, tc.mutateGranule, true)
					// Restore the tampered column descriptor cardinality back to colCard (16)
					// because BuildColumnPartImage auto-upgrades descriptor cardinality from Max+1.
					tamperedImage := tamperColumnDescriptorInImage(t, image, "code", colCard, false, false, 0, 0)

					// Direct ColumnPartScanner must always fail closed.
					assertScannerFailsClosed(t, part, tc.wantScannerErr)

					// ColumnPartFromImage must fail closed for uncompressed inflated headers
					// and for any block with invalid HasMinMax (compressed or uncompressed).
					reopened, err := ColumnPartFromImage(tamperedImage)
					if tc.expectImageFail(comp) {
						if err == nil {
							t.Fatalf("ColumnPartFromImage unexpectedly succeeded; want error containing %q", tc.wantImageErr)
						}
						if !strings.Contains(err.Error(), tc.wantImageErr) {
							t.Fatalf("ColumnPartFromImage err=%q want substring %q", err.Error(), tc.wantImageErr)
						}
						return
					}
					if err != nil {
						t.Fatalf("ColumnPartFromImage compressed block without tampered minmax unexpectedly failed: %v", err)
					}
					// Compressed blocks deferred from image attach must fail closed on scanner decode.
					assertScannerFailsClosed(t, reopened, tc.wantScannerErr)
				})
			}
		}
	}
}

func TestCardinalityCrossCheckTamperedMinMaxBounds(t *testing.T) {
	const rows = 1024
	const colCard = uint32(16)

	encodings := []Encoding{EncodingLowCardinalityUint32, EncodingUint32PFOR}
	compressions := []Compression{CompressionNone, CompressionZSTD}

	badMinMaxCases := []struct {
		name         string
		min          int64
		max          int64
		wantImageErr string
	}{
		{name: "negative_min", min: -1, max: 5, wantImageErr: "outside cardinality"},
		{name: "negative_max", min: -5, max: -1, wantImageErr: "outside cardinality"},
		{name: "min_greater_than_max", min: 8, max: 3, wantImageErr: "exceeds max"},
		{name: "max_equals_cardinality", min: 0, max: int64(colCard), wantImageErr: "outside cardinality"},
		{name: "max_exceeds_cardinality", min: 0, max: int64(colCard + 100), wantImageErr: "outside cardinality"},
	}

	for _, enc := range encodings {
		for _, comp := range compressions {
			for _, tc := range badMinMaxCases {
				t.Run(enc.String()+"_"+comp.String()+"_"+tc.name, func(t *testing.T) {
					codes := makeCrossCheckCodes(rows, colCard, false, 0)
					// 1. Direct ColumnPart with tampered granule Min/Max must fail closed in ColumnPartScanner.
					tamperedPart, _ := buildLowCardinalityCrossCheckFixture(t, enc, comp, colCard, colCard, codes, func(g *EncodedGranule) {
						g.HasMinMax = true
						g.Min = tc.min
						g.Max = tc.max
					}, false)
					assertScannerFailsClosed(t, tamperedPart, "outside cardinality")

					// 2. Tampered ColumnPartImage with corrupted block Min/Max must fail closed in ColumnPartFromImage.
					_, validImage := buildLowCardinalityCrossCheckFixture(t, enc, comp, colCard, colCard, codes, nil, true)
					tamperedImage := tamperColumnDescriptorInImage(t, validImage, "code", colCard, true, true, tc.min, tc.max)
					if _, err := ColumnPartFromImage(tamperedImage); err == nil {
						t.Fatalf("ColumnPartFromImage unexpectedly succeeded for tampered minmax [%d,%d]", tc.min, tc.max)
					} else if !strings.Contains(err.Error(), tc.wantImageErr) {
						t.Fatalf("ColumnPartFromImage err=%q want substring %q", err.Error(), tc.wantImageErr)
					}
				})
			}
		}
	}
}
