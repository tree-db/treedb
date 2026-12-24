package typedcolumn

import (
	"encoding/binary"
	"strings"
	"testing"
)

func TestStringListColumnPartImageRoundTripAndFeatureFlag(t *testing.T) {
	opts := Options{
		SchemaVersion: 7,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "acl_groups", Type: ColumnTypeStringList, Encoding: EncodingRawUint32OffsetsList, Compression: CompressionNone, CompressionSet: true, Cardinality: 3},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:        2,
			DefaultCodecBlockRows: 2,
		},
	}
	batch := Batch{
		Rows: 4,
		Columns: map[string][]int64{
			"id": {0, 1, 2, 3},
		},
		Uint32OffsetsLists: map[string]RawUint32OffsetsList{
			"acl_groups": {
				Rows:    4,
				Offsets: []uint64{0, 2, 2, 3, 5},
				Values:  []uint32{0, 2, 1, 0, 1},
			},
		},
	}
	part, err := BuildColumnPart(99, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart string_list: %v", err)
	}
	dict := map[string]map[string]int64{
		"acl_groups": {"admin": 0, "eng": 1, "sec": 2},
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dict,
		PerColumnDictionaryBlocks: true,
		LayoutLogicalTypes:        map[string]string{"id": "int64", "acl_groups": "string_list"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage string_list: %v", err)
	}
	if !image.HasStringList {
		t.Fatal("expected image.HasStringList=true")
	}

	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	if !parsed.HasStringList {
		t.Fatal("expected parsed.HasStringList=true")
	}
	if _, err := CertifyColumnPartLayoutContractFromImage(parsed); err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	decodedPart, err := ColumnPartFromImage(parsed)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	gotList, err := decodedPart.StringListColumn("acl_groups", nil, nil)
	if err != nil {
		t.Fatalf("StringListColumn: %v", err)
	}
	if gotList.Rows != 4 || len(gotList.Offsets) != 5 || len(gotList.Values) != 5 {
		t.Fatalf("unexpected decoded string_list: %+v", gotList)
	}

	// Verify StringListMaskAllowedCodes with allowed code 1 ("eng"): rows 2 and 3 match.
	vis := []bool{true, true, true, true}
	allowed := []uint64{1 << 1}
	kept, err := StringListMaskAllowedCodes(parsed, "acl_groups", 4, 3, allowed, vis)
	if err != nil {
		t.Fatalf("StringListMaskAllowedCodes: %v", err)
	}
	if kept != 2 || vis[0] || vis[1] || !vis[2] || !vis[3] {
		t.Fatalf("mask got kept=%d vis=%v, want kept=2 [false false true true]", kept, vis)
	}

	// Prove zero heap allocations in StringListMaskAllowedCodes.
	allocs := testing.AllocsPerRun(50, func() {
		vis[0], vis[1], vis[2], vis[3] = true, true, true, true
		k, err := StringListMaskAllowedCodes(parsed, "acl_groups", 4, 3, allowed, vis)
		if err != nil || k != 2 {
			t.Fatalf("unexpected result k=%d err=%v", k, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("StringListMaskAllowedCodes allocs=%.2f, want 0", allocs)
	}

	// Clearing bit 10 (feature flag) must fail closed on ColumnPartFromImage.
	corrupted := append([]byte(nil), image.Bytes...)
	flags := binary.LittleEndian.Uint16(corrupted[6:8])
	if flags&columnPartImageFlagStringList == 0 {
		t.Fatalf("expected headerFlags bit 10 set, got 0x%04x", flags)
	}
	binary.LittleEndian.PutUint16(corrupted[6:8], flags&^columnPartImageFlagStringList)
	parsedCorrupt, err := ParseColumnPartImage(corrupted)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(corrupt): %v", err)
	}
	if _, err := ColumnPartFromImage(parsedCorrupt); err == nil || !strings.Contains(err.Error(), "feature flag") {
		t.Fatalf("expected feature flag fail-closed error, got %v", err)
	}
}

func TestStringListColumnPartImage_AllEmptyCardinalityZero(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "acl_groups", Type: ColumnTypeStringList, Encoding: EncodingRawUint32OffsetsList, Compression: CompressionNone, CompressionSet: true, Cardinality: 0},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4, DefaultCodecBlockRows: 4},
	}
	batch := Batch{
		Rows:    3,
		Columns: map[string][]int64{"id": {0, 1, 2}},
		Uint32OffsetsLists: map[string]RawUint32OffsetsList{
			"acl_groups": {Rows: 3, Offsets: []uint64{0, 0, 0, 0}, Values: nil},
		},
	}
	part, err := BuildColumnPart(100, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart empty string_list: %v", err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{"id": "int64", "acl_groups": "string_list"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage empty string_list: %v", err)
	}
	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	if !parsed.HasStringList {
		t.Fatal("expected HasStringList=true even when cardinality=0")
	}
	if _, err := CertifyColumnPartLayoutContractFromImage(parsed); err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	decoded, err := ColumnPartFromImage(parsed)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	list, err := decoded.StringListColumn("acl_groups", nil, nil)
	if err != nil {
		t.Fatalf("StringListColumn: %v", err)
	}
	if list.Rows != 3 || len(list.Values) != 0 {
		t.Fatalf("unexpected empty string_list: %+v", list)
	}
	vis := []bool{true, true, true}
	kept, err := StringListMaskAllowedCodes(parsed, "acl_groups", 3, 0, []uint64{1}, vis)
	if err != nil {
		t.Fatalf("StringListMaskAllowedCodes: %v", err)
	}
	if kept != 0 || vis[0] || vis[1] || vis[2] {
		t.Fatalf("expected 0 visible for empty string_list, got kept=%d vis=%v", kept, vis)
	}
}
