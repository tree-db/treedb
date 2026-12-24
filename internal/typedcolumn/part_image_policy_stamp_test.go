package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/tree-db/compress/s2"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

func TestColumnPartImage_PolicyStampRoundTripAndReservedReject(t *testing.T) {
	// Verify all 32 profile codes x 8 tier codes round-trip in headerFlags uint16.
	legacyProfiles := []struct {
		name string
		flag uint16
	}{
		{"", columnPartImageFlagAutoCodecProfileNone},
		{"speed", columnPartImageFlagAutoCodecProfileSpeed},
		{"balanced", columnPartImageFlagAutoCodecProfileBalanced},
		{"density", columnPartImageFlagAutoCodecProfileDensity},
	}

	for profile := uint8(0); profile <= 31; profile++ {
		for tier := uint8(0); tier <= 7; tier++ {
			leg := legacyProfiles[int(profile+tier)%len(legacyProfiles)]
			stamp := ColumnPartImagePolicyStamp{
				Present:     true,
				ProfileCode: profile,
				TierCode:    tier,
			}
			flags, err := EncodeColumnPartImagePolicyStampFlags(stamp, leg.name)
			if err != nil {
				t.Fatalf("encode profile=%d tier=%d legacy=%q: %v", profile, tier, leg.name, err)
			}
			if flags&0x8000 == 0 {
				t.Fatalf("encode profile=%d tier=%d missing bit 15: 0x%04x", profile, tier, flags)
			}
			if flags&0x7C00 != 0 {
				t.Fatalf("encode profile=%d tier=%d leaked reserved bits: 0x%04x", profile, tier, flags)
			}
			if flags&0x0003 != leg.flag {
				t.Fatalf("encode profile=%d tier=%d legacy bits=%d want %d", profile, tier, flags&0x0003, leg.flag)
			}
			got, gotLegacy, err := DecodeColumnPartImagePolicyStampFlags(flags)
			if err != nil {
				t.Fatalf("decode profile=%d tier=%d flags=0x%04x: %v", profile, tier, flags, err)
			}
			if !got.Present || got.ProfileCode != profile || got.TierCode != tier {
				t.Fatalf("decode flags=0x%04x got=%+v want=%+v", flags, got, stamp)
			}
			if gotLegacy != leg.name {
				t.Fatalf("decode flags=0x%04x legacy=%q want %q", flags, gotLegacy, leg.name)
			}
		}
	}

	// Out-of-range profile/tier must fail closed.
	if _, err := EncodeColumnPartImagePolicyStampFlags(ColumnPartImagePolicyStamp{Present: true, ProfileCode: 32, TierCode: 0}, "balanced"); err == nil {
		t.Fatal("expected error for ProfileCode=32")
	}
	if _, err := EncodeColumnPartImagePolicyStampFlags(ColumnPartImagePolicyStamp{Present: true, ProfileCode: 0, TierCode: 8}, "balanced"); err == nil {
		t.Fatal("expected error for TierCode=8")
	}

	// Reserved bits 11..14 (0x7800) with bit 15 == 1 must fail closed.
	// Bit 10 (0x0400) is allocated to columnPartImageFlagStringList.
	for bit := uint(11); bit <= 14; bit++ {
		badFlags := uint16(0x8000) | (1 << bit) | columnPartImageFlagAutoCodecProfileBalanced
		_, _, err := DecodeColumnPartImagePolicyStampFlags(badFlags)
		if err == nil || !strings.Contains(err.Error(), "unsupported TCIM policy stamp flags") {
			t.Fatalf("bit %d (0x%04x): got err=%v, want unsupported TCIM policy stamp flags", bit, badFlags, err)
		}
	}

	// Legacy images (bit 15 == 0) must decode Present==false and preserve AutoCodecProfile.
	for _, leg := range legacyProfiles {
		got, gotLegacy, err := DecodeColumnPartImagePolicyStampFlags(leg.flag)
		if err != nil {
			t.Fatalf("legacy flags=0x%04x unexpected err: %v", leg.flag, err)
		}
		if got.Present {
			t.Fatalf("legacy flags=0x%04x decoded Present=true", leg.flag)
		}
		if gotLegacy != leg.name {
			t.Fatalf("legacy flags=0x%04x got=%q want=%q", leg.flag, gotLegacy, leg.name)
		}
	}

	// End-to-end TCIM v4 image round-trip with PolicyStamp + fail-closed corruption check.
	rows := 64
	vals := make([]int64, rows)
	for i := range vals {
		vals[i] = int64(i * 10)
	}
	part, err := BuildColumnPart(77, Options{
		Columns:           []ColumnDefinition{{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone}},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"v"}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:        rows,
			DefaultCodecBlockRows: rows,
		},
	}, Batch{Rows: rows, Columns: map[string][]int64{"v": vals}})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	wantStamp := ColumnPartImagePolicyStamp{Present: true, ProfileCode: 19, TierCode: 5}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{"v": "int64"},
		PolicyStamp:        wantStamp,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	if img.PolicyStamp != wantStamp {
		t.Fatalf("built image PolicyStamp=%+v want %+v", img.PolicyStamp, wantStamp)
	}
	parsed, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	if parsed.PolicyStamp != wantStamp {
		t.Fatalf("parsed image PolicyStamp=%+v want %+v", parsed.PolicyStamp, wantStamp)
	}

	// Mutate reserved bit 11 in headerFlags [6:8] and verify ParseColumnPartImage fails closed.
	corrupt := append([]byte(nil), img.Bytes...)
	hdrFlags := binary.LittleEndian.Uint16(corrupt[6:8])
	binary.LittleEndian.PutUint16(corrupt[6:8], hdrFlags|0x0800)
	if _, err := ParseColumnPartImage(corrupt); err == nil || !strings.Contains(err.Error(), "unsupported TCIM policy stamp flags") {
		t.Fatalf("corrupt reserved bit: got err=%v, want unsupported TCIM policy stamp flags", err)
	}
}

func TestColumnPartImage_HeterogeneousBlocksCertifyAndDecode(t *testing.T) {
	// Construct a 3-block int64 column starting with (RawInt64+None), followed by
	// (DeltaVarint+MinLZ) and (PCO+ZSTD).
	const blockRows = 1024
	const totalRows = 3 * blockRows
	makeVals := func(base int64) []int64 {
		out := make([]int64, blockRows)
		for i := range out {
			out[i] = base + int64(i%16)*1000 + int64(i%7)*3
		}
		return out
	}

	specs := []struct {
		enc  Encoding
		comp Compression
		base int64
	}{
		{EncodingRawInt64, CompressionNone, 100},
		{EncodingDeltaVarint, CompressionMinLZ, 1000},
		{EncodingPCO, CompressionZSTD, 10000},
	}

	blocks := make([]ColumnBlock, 0, len(specs))
	blockDescs := make([]ColumnBlockDescriptor, 0, len(specs))
	granules := make([]GranuleDescriptor, 0, len(specs))
	for i, sp := range specs {
		b := NewGranuleBuilder(Config{Encoding: sp.enc, Compression: sp.comp})
		g, err := b.BuildInt64(makeVals(sp.base))
		if err != nil {
			t.Fatalf("block %d BuildInt64: %v", i, err)
		}
		if g.Encoding != sp.enc || g.Compression != sp.comp {
			t.Logf("block %d built (%s,%s), requested (%s,%s)", i, g.Encoding, g.Compression, sp.enc, sp.comp)
			if g.Encoding != sp.enc {
				t.Fatalf("block %d got encoding %s, want %s", i, g.Encoding, sp.enc)
			}
		}
		firstRow := i * blockRows
		bd := ColumnBlockDescriptor{
			FirstRow:     firstRow,
			RowCount:     blockRows,
			FirstGranule: i,
			LastGranule:  i,
			Encoding:     g.Encoding,
			Compression:  g.Compression,
			RawBytes:     g.RawBytes,
			StoredBytes:  g.StoredBytes,
		}
		blocks = append(blocks, ColumnBlock{Descriptor: bd, Granule: g})
		blockDescs = append(blockDescs, bd)
		granules = append(granules, GranuleDescriptor{
			Ordinal:     i,
			FirstRow:    firstRow,
			RowCount:    blockRows,
			VisibleRows: blockRows,
			MarkOrdinal: i,
		})
	}

	locators := make(map[int64]RowLocator, totalRows)
	for i := 0; i < totalRows; i++ {
		locators[int64(i)] = RowLocator{
			PrimaryID:      int64(i),
			PartID:         99,
			PartRow:        i,
			GranuleOrdinal: i / blockRows,
			RowInGranule:   i % blockRows,
		}
	}

	marks := make([]SortKeyMark, len(specs))
	for i := range specs {
		marks[i] = SortKeyMark{
			Rows:    blockRows,
			Columns: []string{"v"},
			Prefixes: []SortKeyPrefixSummary{{
				Columns:        []string{"v"},
				Lower:          SortKeyBound{Values: []int64{int64(i * blockRows)}},
				UpperExclusive: SortKeyBound{Exclusive: true, Values: []int64{int64((i + 1) * blockRows)}},
			}},
		}
	}

	part := &ColumnPart{
		Locators: locators,
		Marks:    marks,
		Options: Options{
			SchemaVersion: 1,
			SchemaMode:    ColumnSchemaFixed,
			Columns: []ColumnDefinition{
				{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"v"}},
			SortKey: SortKey{
				Columns: []SortKeyColumn{{Column: "v", Direction: SortKeyAsc, Nulls: SortKeyNullsLast}},
			},
			PartPolicy: ColumnPartPolicy{
				RowsPerGranule:        blockRows,
				DefaultCodecBlockRows: blockRows,
			},
		},
		Descriptor: ColumnPartDescriptor{
			Version:           columnPartDescriptorVersion,
			PartID:            99,
			SchemaVersion:     1,
			RowCount:          totalRows,
			VisibleRowCount:   totalRows,
			LogicalPrimaryKey: []string{"v"},
			SortKey:           []SortKeyColumn{{Column: "v", Direction: SortKeyAsc, Nulls: SortKeyNullsLast}},
			Granules:          granules,
			Columns: []ColumnPartColumnDescriptor{
				{
					Name:   "v",
					Type:   ColumnTypeInt64,
					Blocks: blockDescs,
				},
			},
		},
		Columns: map[string]ColumnPartColumn{
			"v": {
				Definition: ColumnDefinition{
					Name:        "v",
					Type:        ColumnTypeInt64,
					Encoding:    EncodingRawInt64,
					Compression: CompressionNone,
				},
				Blocks: blocks,
			},
		},
	}

	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{"v": "int64"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage heterogeneous: %v", err)
	}

	parsed, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage heterogeneous: %v", err)
	}

	cert, err := CertifyColumnPartLayoutContractFromImage(parsed)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage heterogeneous: %v", err)
	}
	colContract, ok := cert.Column("v")
	if !ok {
		t.Fatal("missing column v in layout contract")
	}
	if colContract.DirectViewCertified {
		t.Fatal("expected DirectViewCertified=false for heterogeneous 3-block column")
	}
	if !colContract.StatsCertified || !colContract.PruningCertified {
		t.Fatalf("expected StatsCertified=true and PruningCertified=true for int64 heterogeneous blocks, got stats=%v pruning=%v", colContract.StatsCertified, colContract.PruningCertified)
	}
	if colContract.Encoding != EncodingRawInt64 || colContract.Compression != CompressionNone {
		t.Fatalf("expected Block 0 header summary (RawInt64,None), got (%s,%s)", colContract.Encoding, colContract.Compression)
	}

	descSec, err := parsed.singleSection(ColumnPartImageSectionDescriptor)
	if err != nil {
		t.Fatalf("singleSection descriptor: %v", err)
	}
	_, cols, err := decodeColumnPartDescriptorSection(parsed.sectionBytes(descSec))
	if err != nil {
		t.Fatalf("decodeColumnPartDescriptorSection: %v", err)
	}
	if err := restoreColumnDefinitionCompressionFromImageSections(parsed, cols); err != nil {
		t.Fatalf("restoreColumnDefinitionCompressionFromImageSections heterogeneous: %v", err)
	}

	// Verify full round-trip decode of all 3 heterogeneous blocks.
	decodedPart, err := ColumnPartFromImageWithOptions(parsed, ColumnPartImageReadOptions{})
	if err != nil {
		t.Fatalf("ColumnPartFromImageWithOptions heterogeneous: %v", err)
	}
	col := decodedPart.Columns["v"]
	if len(col.Blocks) != 3 {
		t.Fatalf("decoded blocks=%d want 3", len(col.Blocks))
	}
	var reader GranuleReader
	for i, sp := range specs {
		gotVals, err := reader.DecodeInt64(col.Blocks[i].Granule)
		if err != nil {
			t.Fatalf("block %d DecodeInt64: %v", i, err)
		}
		wantVals := makeVals(sp.base)
		if len(gotVals) != len(wantVals) {
			t.Fatalf("block %d len=%d want %d", i, len(gotVals), len(wantVals))
		}
		for j := range wantVals {
			if gotVals[j] != wantVals[j] {
				t.Fatalf("block %d row %d got=%d want=%d", i, j, gotVals[j], wantVals[j])
			}
		}
	}

	// Corrupt block 1 encoding to an incompatible type (EncodingRawFloat32 on int64) and verify fail-closed.
	badCols := map[string]ColumnPartColumn{
		"v": {
			Definition: cols["v"].Definition,
			Blocks:     append([]ColumnBlock(nil), cols["v"].Blocks...),
		},
	}
	badCols["v"].Blocks[1].Descriptor.Encoding = EncodingRawFloat32
	if err := restoreColumnDefinitionCompressionFromImageSections(parsed, badCols); err == nil {
		t.Fatal("expected restoreColumnDefinitionCompressionFromImageSections to reject incompatible block encoding")
	}
}

func TestColumnPartImage_RawInt64CompressionFallbackKeepsStreaming(t *testing.T) {
	// Legacy compressed raw_int64 sections where a block fell back to
	// CompressionNone must keep StreamingCertified=true and DirectViewCertified=false.
	const blockRows = 1024
	const totalRows = 2 * blockRows
	compVals := make([]int64, blockRows)
	for i := range compVals {
		compVals[i] = 1000 + int64(i%8)*100
	}
	rawVals := make([]int64, blockRows)
	for i := range rawVals {
		rawVals[i] = int64(i)
	}
	g0, err := NewGranuleBuilder(Config{Encoding: EncodingRawInt64, Compression: CompressionZSTD}).BuildInt64(compVals)
	if err != nil {
		t.Fatalf("block 0 BuildInt64: %v", err)
	}
	if g0.Compression != CompressionZSTD {
		t.Fatalf("block 0 compression=%s want zstd", g0.Compression)
	}
	g1, err := NewGranuleBuilder(Config{Encoding: EncodingRawInt64, Compression: CompressionNone}).BuildInt64(rawVals)
	if err != nil {
		t.Fatalf("block 1 BuildInt64: %v", err)
	}
	bd0 := ColumnBlockDescriptor{FirstRow: 0, RowCount: blockRows, FirstGranule: 0, LastGranule: 0, Encoding: g0.Encoding, Compression: g0.Compression, RawBytes: g0.RawBytes, StoredBytes: g0.StoredBytes}
	bd1 := ColumnBlockDescriptor{FirstRow: blockRows, RowCount: blockRows, FirstGranule: 1, LastGranule: 1, Encoding: g1.Encoding, Compression: g1.Compression, RawBytes: g1.RawBytes, StoredBytes: g1.StoredBytes}
	locators := make(map[int64]RowLocator, totalRows)
	for i := 0; i < totalRows; i++ {
		locators[int64(i)] = RowLocator{PrimaryID: int64(i), PartID: 101, PartRow: i, GranuleOrdinal: i / blockRows, RowInGranule: i % blockRows}
	}
	marks := []SortKeyMark{
		{Rows: blockRows, Columns: []string{"v"}, Prefixes: []SortKeyPrefixSummary{{Columns: []string{"v"}, Lower: SortKeyBound{Values: []int64{0}}, UpperExclusive: SortKeyBound{Exclusive: true, Values: []int64{blockRows}}}}},
		{Rows: blockRows, Columns: []string{"v"}, Prefixes: []SortKeyPrefixSummary{{Columns: []string{"v"}, Lower: SortKeyBound{Values: []int64{blockRows}}, UpperExclusive: SortKeyBound{Exclusive: true, Values: []int64{totalRows}}}}},
	}
	part := &ColumnPart{
		Locators: locators,
		Marks:    marks,
		Options: Options{
			SchemaVersion:     1,
			SchemaMode:        ColumnSchemaFixed,
			Columns:           []ColumnDefinition{{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionZSTD}},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"v"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "v", Direction: SortKeyAsc, Nulls: SortKeyNullsLast}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows, DefaultCodecBlockRows: blockRows},
		},
		Descriptor: ColumnPartDescriptor{
			Version:           columnPartDescriptorVersion,
			PartID:            101,
			SchemaVersion:     1,
			RowCount:          totalRows,
			VisibleRowCount:   totalRows,
			LogicalPrimaryKey: []string{"v"},
			SortKey:           []SortKeyColumn{{Column: "v", Direction: SortKeyAsc, Nulls: SortKeyNullsLast}},
			Granules: []GranuleDescriptor{
				{Ordinal: 0, FirstRow: 0, RowCount: blockRows, VisibleRows: blockRows, MarkOrdinal: 0},
				{Ordinal: 1, FirstRow: blockRows, RowCount: blockRows, VisibleRows: blockRows, MarkOrdinal: 1},
			},
			Columns: []ColumnPartColumnDescriptor{{Name: "v", Type: ColumnTypeInt64, Blocks: []ColumnBlockDescriptor{bd0, bd1}}},
		},
		Columns: map[string]ColumnPartColumn{
			"v": {
				Definition: ColumnDefinition{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionZSTD},
				Blocks:     []ColumnBlock{{Descriptor: bd0, Granule: g0}, {Descriptor: bd1, Granule: g1}},
			},
		},
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{LayoutLogicalTypes: map[string]string{"v": "int64"}})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	cert, err := CertifyColumnPartLayoutContractFromImage(img)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	colContract, ok := cert.Column("v")
	if !ok {
		t.Fatal("missing column v")
	}
	if colContract.DirectViewCertified {
		t.Fatal("expected DirectViewCertified=false for raw_int64 section with compression fallback")
	}
	if !colContract.StreamingCertified || !colContract.StatsCertified || !colContract.PruningCertified {
		t.Fatalf("expected streaming/stats/pruning=true, got streaming=%v stats=%v pruning=%v", colContract.StreamingCertified, colContract.StatsCertified, colContract.PruningCertified)
	}
}

func TestRawOrdinalColumnPartImage_ReturnsPolicyStamp(t *testing.T) {
	rows := 32
	vals := make([]int64, rows)
	for i := range vals {
		vals[i] = int64(i * 5)
	}
	wantStamp := ColumnPartImagePolicyStamp{Present: true, ProfileCode: 11, TierCode: 3}
	res, err := BuildRawOrdinalColumnPartImage(123, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
			{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
	}, RawOrdinalColumnValues{
		Rows:  rows,
		Int64: vals,
	}, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{"id": "int64", "v": "int64"},
		PolicyStamp:        wantStamp,
	})
	if err != nil {
		t.Fatalf("BuildRawOrdinalColumnPartImage: %v", err)
	}
	if res.Image.PolicyStamp != wantStamp {
		t.Fatalf("returned Image.PolicyStamp=%+v want %+v", res.Image.PolicyStamp, wantStamp)
	}
	parsed, err := ParseColumnPartImage(res.Image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	if parsed.PolicyStamp != wantStamp {
		t.Fatalf("parsed PolicyStamp=%+v want %+v", parsed.PolicyStamp, wantStamp)
	}
}

func TestByteSplitFloat32Vector_MinLZRoundTrip(t *testing.T) {
	if err := validateByteSplitVectorCompression(CompressionMinLZ); err != nil {
		t.Fatalf("validateByteSplitVectorCompression(MinLZ) unexpected error: %v", err)
	}
	const rows = 64
	const dim = 16
	vals := make([]float32, rows*dim)
	for i := range vals {
		vals[i] = float32(i%17) * 0.25
	}
	var bc BuildCodec
	defer bc.Close()
	b := NewGranuleBuilder(Config{
		Encoding:    EncodingByteSplitFloat32Vector,
		Compression: CompressionMinLZ,
		BuildCodec:  &bc,
	})
	g, err := b.BuildFloat32Vector(vals, rows, dim)
	if err != nil {
		t.Fatalf("BuildFloat32Vector: %v", err)
	}
	if g.Encoding != EncodingByteSplitFloat32Vector || g.Compression != CompressionMinLZ {
		t.Fatalf("got (%s,%s) want (byte_split_float32_vector,minlz)", g.Encoding, g.Compression)
	}
	var reader GranuleReader
	got, err := reader.DecodeFloat32VectorInto(nil, g, dim)
	if err != nil {
		t.Fatalf("DecodeFloat32VectorInto: %v", err)
	}
	if len(got) != len(vals) {
		t.Fatalf("len=%d want %d", len(got), len(vals))
	}
	for i := range vals {
		if got[i] != vals[i] {
			t.Fatalf("elem %d got=%v want=%v", i, got[i], vals[i])
		}
	}
}

func TestBuildCodec_LevelAwareAndBounded(t *testing.T) {
	// Repetitive structured payload where Default/Better clearly beats Fastest.
	raw := make([]byte, 0, 64<<10)
	for i := 0; i < 2048; i++ {
		raw = append(raw, []byte(fmt.Sprintf("tenant=%02d;region=us-east-1;service=api;status=200;msg=ok;\n", i%13))...)
	}
	var bc BuildCodec
	defer func() {
		if err := bc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	fastSel, err := admitCompressionIntoWithCodecAndZSTDLevel(nil, raw, EncodingRawBytesOffsets, CompressionZSTD, &bc, compresspolicy.ZSTDLevelFastest)
	if err != nil {
		t.Fatalf("fastest: %v", err)
	}
	fastPayload := append([]byte(nil), fastSel.Payload...)

	defSel, err := admitCompressionIntoWithCodecAndZSTDLevel(nil, raw, EncodingRawBytesOffsets, CompressionZSTD, &bc, compresspolicy.ZSTDLevelDefault)
	if err != nil {
		t.Fatalf("default: %v", err)
	}
	if bc.level != compresspolicy.ZSTDLevelDefault {
		t.Fatalf("bc.level=%v want %v", bc.level, compresspolicy.ZSTDLevelDefault)
	}
	defPayload := append([]byte(nil), defSel.Payload...)

	betterSel, err := admitCompressionIntoWithCodecAndZSTDLevel(nil, raw, EncodingRawBytesOffsets, CompressionZSTD, &bc, compresspolicy.ZSTDLevelBetter)
	if err != nil {
		t.Fatalf("better: %v", err)
	}
	if bc.level != compresspolicy.ZSTDLevelBetter {
		t.Fatalf("bc.level=%v want %v", bc.level, compresspolicy.ZSTDLevelBetter)
	}
	betterPayload := append([]byte(nil), betterSel.Payload...)

	// All three outputs must decode identically to raw.
	for name, pl := range map[string][]byte{"fastest": fastPayload, "default": defPayload, "better": betterPayload} {
		out, err := DecompressSectionPayloadInto(nil, CompressionZSTD, len(raw), pl, len(raw))
		if err != nil {
			t.Fatalf("decompress %s: %v", name, err)
		}
		if !bytes.Equal(out, raw) {
			t.Fatalf("decompress %s mismatch", name)
		}
	}

	// Better should be no larger than Default and strictly smaller than Fastest.
	if len(betterPayload) > len(defPayload) {
		t.Fatalf("expected better (%d) <= default (%d)", len(betterPayload), len(defPayload))
	}
	if len(betterPayload) >= len(fastPayload) {
		t.Fatalf("expected better (%d) < fastest (%d)", len(betterPayload), len(fastPayload))
	}

	// Ensure BuildCodecCapacity() stays non-zero and bounded.
	if capBytes := BuildCodecCapacity(); capBytes == 0 || capBytes > 32<<20 {
		t.Fatalf("unexpected BuildCodecCapacity()=%d", capBytes)
	}
}

func TestDecompressSectionPayloadInto_AllCodecsAndBounds(t *testing.T) {
	raw := bytes.Repeat([]byte("treedb-section-decompress-test-payload-0123456789\n"), 200)

	snappyPayload := s2.EncodeSnappy(nil, raw)
	lz4Buf := make([]byte, lz4.CompressBlockBound(len(raw)))
	lz4N, err := lz4.CompressBlock(raw, lz4Buf, nil)
	if err != nil {
		t.Fatalf("lz4 compress: %v", err)
	}
	lz4Payload := lz4Buf[:lz4N]

	zenc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	zstdPayload := zenc.EncodeAll(raw, nil)
	_ = zenc.Close()

	minlzPayload, err := minlz.Encode(nil, raw, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz encode: %v", err)
	}

	cases := []struct {
		codec   Compression
		payload []byte
	}{
		{CompressionNone, raw},
		{CompressionSnappy, snappyPayload},
		{CompressionLZ4, lz4Payload},
		{CompressionZSTD, zstdPayload},
		{CompressionMinLZ, minlzPayload},
	}

	for _, tc := range cases {
		// Fresh destination
		got, err := DecompressSectionPayloadInto(nil, tc.codec, len(raw), tc.payload, len(raw))
		if err != nil {
			t.Fatalf("codec %s fresh: %v", tc.codec, err)
		}
		if !bytes.Equal(got, raw) {
			t.Fatalf("codec %s fresh mismatch", tc.codec)
		}
		// Overlapping destination buffer must not corrupt payload.
		overlap := append([]byte(nil), tc.payload...)
		gotOverlap, err := DecompressSectionPayloadInto(overlap[:0], tc.codec, len(raw), overlap, len(raw))
		if err != nil {
			t.Fatalf("codec %s overlap: %v", tc.codec, err)
		}
		if !bytes.Equal(gotOverlap, raw) {
			t.Fatalf("codec %s overlap mismatch", tc.codec)
		}
		// Exceeding maxDecodeBytes must fail closed.
		if _, err := DecompressSectionPayloadInto(nil, tc.codec, len(raw), tc.payload, len(raw)-1); err == nil {
			t.Fatalf("codec %s expected maxDecodeBytes rejection", tc.codec)
		}
	}

	if _, err := DecompressSectionPayloadInto(nil, Compression(99), len(raw), raw, len(raw)); err == nil {
		t.Fatal("expected unsupported codec error")
	}
}
