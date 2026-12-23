package typedcolumn

import (
	"fmt"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func makeWidePruningBenchPart(tb testing.TB, rows, intCols, dictCols int) (*ColumnPart, ColumnPartImageOptions) {
	tb.Helper()
	defs := make([]ColumnDefinition, 0, intCols+1)
	cols := make(map[string][]int64, intCols+1)
	logicalTypes := make(map[string]string, intCols+1)

	ids := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
	}
	defs = append(defs, ColumnDefinition{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64})
	cols["id"] = ids
	logicalTypes["id"] = "int64"

	for c := 0; c < intCols; c++ {
		name := fmt.Sprintf("col_%02d", c)
		defs = append(defs, ColumnDefinition{
			Name:        name,
			Type:        ColumnTypeInt64,
			Encoding:    EncodingDeltaVarint,
			Compression: CompressionNone,
		})
		vals := make([]int64, rows)
		mod := int64((c%8)*2 + 3)
		for r := 0; r < rows; r++ {
			vals[r] = int64(r) % mod
		}
		cols[name] = vals
		logicalTypes[name] = "int64"
	}

	part, err := BuildColumnPart(1, Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           defs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:        1024,
			DefaultCodecBlockRows: 1024,
		},
	}, Batch{Rows: rows, Columns: cols})
	if err != nil {
		tb.Fatalf("BuildColumnPart: %v", err)
	}
	dicts := make(map[string]map[string]int64, dictCols)
	for c := 0; c < dictCols; c++ {
		name := fmt.Sprintf("dict_%02d", c)
		d := make(map[string]int64, 512)
		for j := 0; j < 512; j++ {
			d[fmt.Sprintf("https://example.invalid/path/segment/%02d/item/%05d", c, j)] = int64(j)
		}
		dicts[name] = d
	}
	imgOpts := ColumnPartImageOptions{
		Dictionaries:              dicts,
		LayoutLogicalTypes:        logicalTypes,
		PerColumnDictionaryBlocks: true,
		SectionCompression:        CompressionZSTD,
	}
	return part, imgOpts
}

func BenchmarkBuildInt64ValueRowIndex(b *testing.B) {
	part, _ := makeWidePruningBenchPart(b, 8192, 4, 0)
	colDesc := part.Descriptor.Columns[1]
	col := part.Columns[colDesc.Name]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx, ok, err := buildInt64ValueRowIndex(part.Descriptor, colDesc, col, 64)
		if err != nil || !ok {
			b.Fatalf("buildInt64ValueRowIndex ok=%v err=%v", ok, err)
		}
		if len(idx.Entries) != part.Descriptor.RowCount {
			b.Fatalf("entries=%d want=%d", len(idx.Entries), part.Descriptor.RowCount)
		}
	}
}

func BenchmarkEncodeColumnPartPruningSection(b *testing.B) {
	part, _ := makeWidePruningBenchPart(b, 8192, 16, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data, offsets, err := encodeColumnPartPruningSectionWithPartIDOffsets(part.PruningMetadata, 0)
		if err != nil {
			b.Fatalf("encodeColumnPartPruningSectionWithPartIDOffsets: %v", err)
		}
		if len(data) == 0 || len(offsets) == 0 {
			b.Fatalf("unexpected empty pruning output")
		}
	}
}

func BenchmarkPrepareColumnPartImage(b *testing.B) {
	part, imgOpts := makeWidePruningBenchPart(b, 8192, 16, 8)
	b.Run("zstd_default", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			prep, err := PrepareColumnPartImage(part, imgOpts)
			if err != nil {
				b.Fatalf("PrepareColumnPartImage: %v", err)
			}
			if prep.EstimatedBytes() == 0 {
				b.Fatalf("empty prepared image")
			}
		}
	})
	b.Run("zstd_fastest", func(b *testing.B) {
		fastOpts := imgOpts
		fastOpts.SectionZSTDLevel = compresspolicy.ZSTDLevelFastest
		fastOpts.SectionZSTDLevelSet = true
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			prep, err := PrepareColumnPartImage(part, fastOpts)
			if err != nil {
				b.Fatalf("PrepareColumnPartImage: %v", err)
			}
			if prep.EstimatedBytes() == 0 {
				b.Fatalf("empty prepared image")
			}
		}
	})
}

func TestPruningSectionEncodeExactCapacity(t *testing.T) {
	part, _ := makeWidePruningBenchPart(t, 4096, 8, 0)
	data, offsets, err := encodeColumnPartPruningSectionWithPartIDOffsets(part.PruningMetadata, 0)
	if err != nil {
		t.Fatalf("encodeColumnPartPruningSectionWithPartIDOffsets: %v", err)
	}
	if len(data) == 0 || len(offsets) == 0 {
		t.Fatalf("unexpected empty pruning section")
	}
	if cap(data) != len(data) {
		t.Fatalf("pruning section cap=%d want exact len=%d", cap(data), len(data))
	}
	decoded, err := DecodeColumnPartPruningSection(data)
	if err != nil {
		t.Fatalf("DecodeColumnPartPruningSection: %v", err)
	}
	if err := ValidateColumnPartPruning(decoded, part.Descriptor, part.Columns); err != nil {
		t.Fatalf("ValidateColumnPartPruning: %v", err)
	}
}

func TestSectionZSTDLevelFastestRoundTrip(t *testing.T) {
	part, imgOpts := makeWidePruningBenchPart(t, 4096, 4, 4)
	imgOpts.SectionZSTDLevel = compresspolicy.ZSTDLevelFastest
	imgOpts.SectionZSTDLevelSet = true
	prep, err := PrepareColumnPartImage(part, imgOpts)
	if err != nil {
		t.Fatalf("PrepareColumnPartImage: %v", err)
	}
	img, err := prep.Finalize(1)
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	parsed, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	pruningSec, ok, err := parsed.PruningMetadataSection()
	if err != nil || !ok {
		t.Fatalf("PruningMetadataSection ok=%v err=%v", ok, err)
	}
	if pruningSec.Compression != CompressionZSTD {
		t.Fatalf("pruning section compression=%s want zstd", pruningSec.Compression)
	}
	decoded, err := DecodeColumnPartPruningImageSection(pruningSec, parsed.sectionBytes(pruningSec))
	if err != nil {
		t.Fatalf("DecodeColumnPartPruningImageSection: %v", err)
	}
	if err := ValidateColumnPartPruning(decoded, part.Descriptor, part.Columns); err != nil {
		t.Fatalf("ValidateColumnPartPruning: %v", err)
	}
	dicts, err := parsed.Dictionaries()
	if err != nil {
		t.Fatalf("Dictionaries: %v", err)
	}
	if len(dicts) != len(imgOpts.Dictionaries) {
		t.Fatalf("dicts len=%d want %d", len(dicts), len(imgOpts.Dictionaries))
	}
}

func TestSectionZSTDLevelUnsetPreservesDefault(t *testing.T) {
	part, unsetOpts := makeWidePruningBenchPart(t, 4096, 4, 4)
	defaultOpts := unsetOpts
	defaultOpts.SectionZSTDLevel = compresspolicy.ZSTDLevelDefault
	defaultOpts.SectionZSTDLevelSet = true
	fastestOpts := unsetOpts
	fastestOpts.SectionZSTDLevel = compresspolicy.ZSTDLevelFastest
	fastestOpts.SectionZSTDLevelSet = true

	buildBytes := func(opts ColumnPartImageOptions) []byte {
		t.Helper()
		prep, err := PrepareColumnPartImage(part, opts)
		if err != nil {
			t.Fatalf("PrepareColumnPartImage: %v", err)
		}
		img, err := prep.Finalize(1)
		if err != nil {
			t.Fatalf("Finalize: %v", err)
		}
		return img.Bytes
	}

	unsetBytes := buildBytes(unsetOpts)
	defaultBytes := buildBytes(defaultOpts)
	fastestBytes := buildBytes(fastestOpts)

	if string(unsetBytes) != string(defaultBytes) {
		t.Fatalf("omitted SectionZSTDLevel produced different bytes (%dB) than explicit ZSTDLevelDefault (%dB)", len(unsetBytes), len(defaultBytes))
	}
	if string(unsetBytes) == string(fastestBytes) {
		t.Fatalf("omitted SectionZSTDLevel unexpectedly matched explicit ZSTDLevelFastest (%dB)", len(fastestBytes))
	}
}
