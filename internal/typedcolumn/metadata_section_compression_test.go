package typedcolumn

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func buildWideMetadataTestPart(t *testing.T, numCols int, rows int, rowsPerGranule int) (*ColumnPart, map[string]map[string]int64) {
	t.Helper()
	cols := make([]ColumnDefinition, 0, numCols+2)
	cols = append(cols,
		ColumnDefinition{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		ColumnDefinition{Name: "url", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: 64},
	)
	batchCols := make(map[string][]int64, numCols+2)
	ids := make([]int64, rows)
	urls := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
		urls[r] = int64(r % 64)
	}
	batchCols["id"] = ids
	batchCols["url"] = urls
	for c := 0; c < numCols; c++ {
		name := fmt.Sprintf("metric_%03d", c)
		cols = append(cols, ColumnDefinition{
			Name:     name,
			Type:     ColumnTypeInt64,
			Encoding: EncodingDeltaVarint,
		})
		vals := make([]int64, rows)
		for r := 0; r < rows; r++ {
			vals[r] = int64((r+c)%1000) + int64(c*17)
		}
		batchCols[name] = vals
	}
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           cols,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule: rowsPerGranule,
		},
	}
	part, err := BuildColumnPart(1001, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	urlDict := make(map[string]int64, 64)
	for i := 0; i < 64; i++ {
		urlDict[fmt.Sprintf("https://example.com/path/segment/%04d/page.html?q=%d", i, i*31)] = int64(i)
	}
	return part, map[string]map[string]int64{"url": urlDict}
}

func TestCompressedAndColocatedMetadataSections(t *testing.T) {
	part, dicts := buildWideMetadataTestPart(t, 64, 4096, 128)

	uncompressedImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries: dicts,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(uncompressed): %v", err)
	}
	assertLayoutBeforeDictionaries(t, uncompressedImg)

	uncompMetaBytes := sumMetadataSectionBytes(uncompressedImg)
	if uncompMetaBytes <= 0 {
		t.Fatalf("expected positive uncompressed metadata bytes, got %d", uncompMetaBytes)
	}

	cases := []struct {
		name string
		opts ColumnPartImageOptions
	}{
		{
			name: "zstd",
			opts: ColumnPartImageOptions{
				Dictionaries:       dicts,
				SectionCompression: CompressionZSTD,
			},
		},
		{
			name: "minlz",
			opts: ColumnPartImageOptions{
				Dictionaries:       dicts,
				SectionCompression: CompressionMinLZ,
			},
		},
		{
			name: "lz4",
			opts: ColumnPartImageOptions{
				Dictionaries:       dicts,
				SectionCompression: CompressionLZ4,
			},
		},
		{
			name: "snappy",
			opts: ColumnPartImageOptions{
				Dictionaries:       dicts,
				SectionCompression: CompressionSnappy,
			},
		},
		{
			name: "autocodec_balanced",
			opts: ColumnPartImageOptions{
				Dictionaries:            dicts,
				SectionAutoCodec:        true,
				SectionAutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			subPart, subDicts := buildWideMetadataTestPart(t, 64, 4096, 128)
			subOpts := tc.opts
			subOpts.Dictionaries = subDicts
			img, err := BuildColumnPartImage(subPart, subOpts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage(%s): %v", tc.name, err)
			}
			assertLayoutBeforeDictionaries(t, img)

			compMetaBytes := sumMetadataSectionBytes(img)
			ratio := float64(uncompMetaBytes) / float64(compMetaBytes)
			t.Logf("%s: metadata raw=%d compressed=%d (%.2fx)", tc.name, uncompMetaBytes, compMetaBytes, ratio)
			if compMetaBytes >= uncompMetaBytes/3 {
				t.Fatalf("%s: expected >=3x metadata compression, raw=%d compressed=%d (%.2fx)", tc.name, uncompMetaBytes, compMetaBytes, ratio)
			}

			for _, kind := range []ColumnPartImageSectionKind{
				ColumnPartImageSectionDescriptor,
				ColumnPartImageSectionColumnStats,
				ColumnPartImageSectionLayoutContract,
				ColumnPartImageSectionSortKeyMarks,
			} {
				sec := mustValidationSection(t, img, kind)
				if sec.Compression == CompressionNone {
					t.Fatalf("%s: expected section %s to be compressed, got CompressionNone (len=%d raw=%d)", tc.name, kind, sec.Length, sec.RawBytes)
				}
				if sec.RawBytes <= sec.Length {
					t.Fatalf("%s: expected section %s RawBytes(%d) > Length(%d)", tc.name, kind, sec.RawBytes, sec.Length)
				}
				t.Logf("  %s: comp=%s raw=%d stored=%d (%.1fx) off=%d", kind, sec.Compression, sec.RawBytes, sec.Length, float64(sec.RawBytes)/float64(sec.Length), sec.Offset)
			}

			// Full parse + layout contract certification + decode parity.
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			if _, err := CertifyColumnPartLayoutContractFromImage(parsed); err != nil {
				t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
			}
			decoded, err := ColumnPartFromImage(parsed)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}
			if decoded.Descriptor.RowCount != subPart.Descriptor.RowCount || len(decoded.Descriptor.Columns) != len(subPart.Descriptor.Columns) {
				t.Fatalf("decoded descriptor mismatch rows=(%d,%d) cols=(%d,%d)", decoded.Descriptor.RowCount, subPart.Descriptor.RowCount, len(decoded.Descriptor.Columns), len(subPart.Descriptor.Columns))
			}
			if len(decoded.Marks) != len(subPart.Marks) {
				t.Fatalf("decoded marks=%d want %d", len(decoded.Marks), len(subPart.Marks))
			}
			if len(decoded.ColumnStats.Int64) != len(subPart.ColumnStats.Int64) {
				t.Fatalf("decoded column stats=%d want %d", len(decoded.ColumnStats.Int64), len(subPart.ColumnStats.Int64))
			}

			// Prepare + Finalize with a new PartID must re-compress cleanly and certify.
			prep, err := PrepareColumnPartImage(subPart, subOpts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage: %v", err)
			}
			finalImg, err := prep.Finalize(2002)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage.Finalize: %v", err)
			}
			assertLayoutBeforeDictionaries(t, finalImg)
			if finalImg.PartID != 2002 {
				t.Fatalf("finalized PartID=%d want 2002", finalImg.PartID)
			}
			if _, err := CertifyColumnPartLayoutContractFromImage(finalImg); err != nil {
				t.Fatalf("CertifyColumnPartLayoutContractFromImage(finalized): %v", err)
			}
			finalDecoded, err := ColumnPartFromImage(finalImg)
			if err != nil {
				t.Fatalf("ColumnPartFromImage(finalized): %v", err)
			}
			if finalDecoded.Descriptor.PartID != 2002 || finalDecoded.ColumnStats.PartID != 2002 {
				t.Fatalf("finalized decoded part_id=(%d,%d) want 2002", finalDecoded.Descriptor.PartID, finalDecoded.ColumnStats.PartID)
			}
		})
	}

	// Tampering with compressed descriptor or layout contract must fail closed.
	zstdImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:       dicts,
		SectionCompression: CompressionZSTD,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(zstd tamper): %v", err)
	}
	for _, kind := range []ColumnPartImageSectionKind{
		ColumnPartImageSectionDescriptor,
		ColumnPartImageSectionLayoutContract,
	} {
		corrupt := cloneColumnPartImageBytes(zstdImg)
		sec := mustValidationSection(t, corrupt, kind)
		corrupt.Bytes[sec.Offset+sec.Length/2] ^= 0xff
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil {
			t.Fatalf("expected CertifyColumnPartLayoutContractFromImage to fail closed on tampered %s", kind)
		}
	}
}

func assertLayoutBeforeDictionaries(t *testing.T, img ColumnPartImage) {
	t.Helper()
	lc := mustValidationSection(t, img, ColumnPartImageSectionLayoutContract)
	dict := mustValidationSection(t, img, ColumnPartImageSectionDictionaries)
	if lc.Offset >= dict.Offset {
		t.Fatalf("expected writer_layout_contract (off=%d) before part_dictionaries (off=%d)", lc.Offset, dict.Offset)
	}
}

func sumMetadataSectionBytes(img ColumnPartImage) int {
	total := 0
	for _, sec := range img.Sections {
		switch sec.Kind {
		case ColumnPartImageSectionDescriptor,
			ColumnPartImageSectionColumnStats,
			ColumnPartImageSectionLayoutContract,
			ColumnPartImageSectionSortKeyMarks:
			total += sec.Length
		}
	}
	return total
}

func TestQueryReadyStreamingEmitCompressedMetadataAndBudget(t *testing.T) {
	part, dicts := buildWideMetadataTestPart(t, 64, 4096, 128)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:       dicts,
		SectionCompression: CompressionZSTD,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(zstd): %v", err)
	}
	descSec := mustValidationSection(t, img, ColumnPartImageSectionDescriptor)
	if descSec.Compression != CompressionZSTD {
		t.Fatalf("expected compressed descriptor, got %s", descSec.Compression)
	}
	metaDecomp, err := EstimateQueryReadyMetadataDecompressionBytes(img)
	if err != nil {
		t.Fatalf("EstimateQueryReadyMetadataDecompressionBytes: %v", err)
	}
	if metaDecomp < int64(descSec.RawBytes) {
		t.Fatalf("EstimateQueryReadyMetadataDecompressionBytes=%d want >= descriptor RawBytes=%d", metaDecomp, descSec.RawBytes)
	}

	input := QueryReadyBasePartInput{SourceGeneration: 1, Image: img}
	id := QueryReadyBaseIdentity{Generation: 1, SchemaHash: sha256.Sum256([]byte("compressed-meta-streaming"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, 1)
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	if err := planner.Add(input); err != nil {
		t.Fatalf("planner.Add: %v", err)
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("planner.Finish: %v", err)
	}

	peak, err := plan.EstimatedStreamingFilePeakBytes()
	if err != nil {
		t.Fatalf("EstimatedStreamingFilePeakBytes: %v", err)
	}
	if peak < metaDecomp {
		t.Fatalf("EstimatedStreamingFilePeakBytes=%d must include metadata decompression bound=%d", peak, metaDecomp)
	}

	tmpPath := filepath.Join(t.TempDir(), "compressed_meta.qrbg")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	load := func(i int) (QueryReadyBasePartInput, error) { return input, nil }
	if _, err := plan.EmitToReadWriterAt(f, load); err != nil {
		_ = f.Close()
		t.Fatalf("EmitToReadWriterAt with compressed descriptor: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close temp file: %v", err)
	}
	if QueryReadyGenerationFileOpenSupported() {
		opened, err := OpenQueryReadyBaseGenerationFile(tmpPath, id)
		if err != nil {
			t.Fatalf("OpenQueryReadyBaseGenerationFile: %v", err)
		}
		defer func() { _ = opened.Close() }()
		if len(opened.Parts) != 1 || opened.Parts[0].Image.Rows != part.Descriptor.RowCount {
			t.Fatalf("reopened parts=%d rows=%d want 1/%d", len(opened.Parts), opened.Parts[0].Image.Rows, part.Descriptor.RowCount)
		}
	}
}

func TestQueryReadyMetadataDecompressionBudgetExcludesStatsAndPruning(t *testing.T) {
	// Build a part with compressed Descriptor, SortKeyMarks, LayoutContract,
	// ColumnStats, and PruningMetadata (low-cardinality int64 columns produce
	// substantial pruning metadata).
	const (
		numCols        = 24
		rows           = 4096
		rowsPerGranule = 128
	)
	cols := make([]ColumnDefinition, 0, numCols+1)
	cols = append(cols, ColumnDefinition{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64})
	batchCols := make(map[string][]int64, numCols+1)
	ids := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
	}
	batchCols["id"] = ids
	for c := 0; c < numCols; c++ {
		name := fmt.Sprintf("low_%02d", c)
		cols = append(cols, ColumnDefinition{Name: name, Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint})
		vals := make([]int64, rows)
		for r := 0; r < rows; r++ {
			vals[r] = int64((r + c) % 8)
		}
		batchCols[name] = vals
	}
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           cols,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule: rowsPerGranule,
		},
	}
	part, err := BuildColumnPart(2002, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if part.PruningMetadata.Empty() {
		t.Fatalf("expected non-empty PruningMetadata for low-cardinality int64 columns")
	}

	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		SectionCompression:                   CompressionZSTD,
		PruningMetadataSectionCompression:    CompressionZSTD,
		PruningMetadataSectionCompressionSet: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	descSec := mustValidationSection(t, img, ColumnPartImageSectionDescriptor)
	marksSec := mustValidationSection(t, img, ColumnPartImageSectionSortKeyMarks)
	layoutSec := mustValidationSection(t, img, ColumnPartImageSectionLayoutContract)
	statsSec := mustValidationSection(t, img, ColumnPartImageSectionColumnStats)
	pruningSec, ok, err := img.PruningMetadataSection()
	if err != nil || !ok {
		t.Fatalf("PruningMetadataSection ok=%v err=%v", ok, err)
	}
	if statsSec.Compression != CompressionZSTD || statsSec.RawBytes <= 0 {
		t.Fatalf("expected zstd-compressed column stats, got comp=%s raw=%d", statsSec.Compression, statsSec.RawBytes)
	}
	if pruningSec.Compression != CompressionZSTD || pruningSec.RawBytes <= 0 {
		t.Fatalf("expected zstd-compressed pruning metadata, got comp=%s raw=%d", pruningSec.Compression, pruningSec.RawBytes)
	}

	var wantUsed int64
	for _, sec := range []ColumnPartImageSection{descSec, marksSec, layoutSec} {
		if sec.Compression != CompressionNone {
			wantUsed += int64(sec.RawBytes)
		}
	}
	gotDecomp, err := EstimateQueryReadyMetadataDecompressionBytes(img)
	if err != nil {
		t.Fatalf("EstimateQueryReadyMetadataDecompressionBytes: %v", err)
	}
	if gotDecomp != wantUsed {
		t.Fatalf("EstimateQueryReadyMetadataDecompressionBytes=%d want %d (must exclude stats=%d and pruning=%d)",
			gotDecomp, wantUsed, statsSec.RawBytes, pruningSec.RawBytes)
	}

	input := QueryReadyBasePartInput{SourceGeneration: 1, Image: img}
	id := QueryReadyBaseIdentity{Generation: 1, SchemaHash: sha256.Sum256([]byte("tight-budget-exclude-stats-pruning"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, 1)
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	if err := planner.Add(input); err != nil {
		t.Fatalf("planner.Add: %v", err)
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("planner.Finish: %v", err)
	}
	peak, err := plan.EstimatedStreamingFilePeakBytes()
	if err != nil {
		t.Fatalf("EstimatedStreamingFilePeakBytes: %v", err)
	}
	// A tight budget set at the exact estimated peak would have been exceeded if
	// unused stats/pruning decompression buffers were erroneously added.
	tightBudget := peak
	if inflated := peak + int64(statsSec.RawBytes) + int64(pruningSec.RawBytes); inflated <= tightBudget {
		t.Fatalf("expected unused stats+pruning raw bytes (%d+%d) to exceed tight budget %d", statsSec.RawBytes, pruningSec.RawBytes, tightBudget)
	}
	if peak > tightBudget {
		t.Fatalf("EstimatedStreamingFilePeakBytes=%d exceeded tight budget %d", peak, tightBudget)
	}

	tmpPath := filepath.Join(t.TempDir(), "tight_budget.qrbg")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	load := func(i int) (QueryReadyBasePartInput, error) { return input, nil }
	if _, err := plan.EmitToReadWriterAt(f, load); err != nil {
		_ = f.Close()
		t.Fatalf("EmitToReadWriterAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close temp file: %v", err)
	}
}

func TestPrepareColumnPartImageRepeatedFinalizeMatchesDirectBuild(t *testing.T) {
	for _, comp := range []Compression{CompressionZSTD, CompressionLZ4} {
		t.Run(comp.String(), func(t *testing.T) {
			part, dicts := buildWideMetadataTestPart(t, 32, 2048, 128)
			opts := ColumnPartImageOptions{
				Dictionaries:       dicts,
				SectionCompression: comp,
			}
			prep, err := PrepareColumnPartImage(part, opts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage: %v", err)
			}
			for _, id := range []uint64{1001, 1001, 2002, 2002, 3003} {
				got, err := prep.Finalize(id)
				if err != nil {
					t.Fatalf("Finalize(%d): %v", id, err)
				}
				freshPart, freshDicts := buildWideMetadataTestPart(t, 32, 2048, 128)
				freshPart.Descriptor.PartID = id
				if !freshPart.ColumnStats.Empty() {
					freshPart.ColumnStats.PartID = id
					for k, st := range freshPart.ColumnStats.Int64 {
						st.Envelope.PartID = id
						freshPart.ColumnStats.Int64[k] = st
					}
				}
				if !freshPart.PruningMetadata.Empty() {
					freshPart.PruningMetadata.PartID = id
					for k, pr := range freshPart.PruningMetadata.Int64 {
						pr.Envelope.PartID = id
						freshPart.PruningMetadata.Int64[k] = pr
					}
				}
				if freshPart.Locators != nil {
					for k, loc := range freshPart.Locators {
						loc.PartID = id
						freshPart.Locators[k] = loc
					}
				}
				freshOpts := ColumnPartImageOptions{
					Dictionaries:       freshDicts,
					SectionCompression: comp,
				}
				want, err := BuildColumnPartImage(freshPart, freshOpts)
				if err != nil {
					t.Fatalf("BuildColumnPartImage(%d): %v", id, err)
				}
				if !bytes.Equal(got.Bytes, want.Bytes) {
					t.Fatalf("Finalize(%d) len=%d differs from fresh direct build len=%d", id, len(got.Bytes), len(want.Bytes))
				}
			}
		})
	}
}
