package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/internal/crc"
)

func TestColumnPartImageSectionDataChunkedPayloadHelpers(t *testing.T) {
	chunks := [][]byte{
		[]byte("alpha"),
		[]byte(""),
		[]byte("beta"),
		[]byte("gamma"),
	}
	section := columnPartImageSectionData{chunks: chunks}
	if got, want := section.payloadLen(), len("alphabetagamma"); got != want {
		t.Fatalf("payloadLen=%d want %d", got, want)
	}
	got := section.appendPayloadTo([]byte("prefix:"))
	want := []byte("prefix:alphabetagamma")
	if string(got) != string(want) {
		t.Fatalf("appendPayloadTo=%q want %q", got, want)
	}
	if got, want := section.payloadChecksum(), crc.Checksum([]byte("alphabetagamma")); got != want {
		t.Fatalf("payloadChecksum=%08x want %08x", got, want)
	}
}

func TestColumnPartLayoutContractCertifiesAlignedFixedWidthSections(t *testing.T) {
	image := mustLayoutContractFixedWidthImage(t)
	cert, err := CertifyColumnPartLayoutContractFromImage(image)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	for _, tc := range []struct {
		name               string
		logicalType        string
		columnType         ColumnType
		encoding           Encoding
		elementSize        int
		alignment          int
		lengthMultiple     int
		fixedWidthElements int
		sectionLength      int
		blockLengths       []int
	}{
		{name: "id", logicalType: "int64", columnType: ColumnTypeInt64, encoding: EncodingRawInt64, elementSize: 8, alignment: 8, lengthMultiple: 8, sectionLength: 24, blockLengths: []int{16, 8}},
		{name: "value", logicalType: "int64", columnType: ColumnTypeInt64, encoding: EncodingRawInt64, elementSize: 8, alignment: 8, lengthMultiple: 8, sectionLength: 24, blockLengths: []int{16, 8}},
		{name: "score32", logicalType: "float32", columnType: ColumnTypeFloat32, encoding: EncodingRawFloat32, elementSize: 4, alignment: 4, lengthMultiple: 4, sectionLength: 12, blockLengths: []int{8, 4}},
		{name: "score64", logicalType: "double", columnType: ColumnTypeFloat64, encoding: EncodingRawFloat64, elementSize: 8, alignment: 8, lengthMultiple: 8, sectionLength: 24, blockLengths: []int{16, 8}},
		{name: "embedding", logicalType: "float32_vector", columnType: ColumnTypeFloat32Vector, encoding: EncodingRawFloat32Vector, elementSize: 4, alignment: 4, lengthMultiple: 4, fixedWidthElements: 3, sectionLength: 36, blockLengths: []int{24, 12}},
	} {
		assertLayoutContractDirectColumn(t, image, cert, tc.name, tc.logicalType, tc.columnType, tc.encoding, tc.elementSize, tc.alignment, tc.lengthMultiple, tc.fixedWidthElements, tc.sectionLength, tc.blockLengths)
	}
	neighbors, ok := cert.Column("neighbors")
	if !ok {
		t.Fatalf("missing neighbors column")
	}
	if neighbors.DirectViewCertified || neighbors.Endian != ColumnPartLayoutEndianLittle || neighbors.ElementSize != 4 || neighbors.Alignment != 4 {
		t.Fatalf("neighbors contract=%+v want little-endian payload metadata but no direct-view certification", neighbors)
	}
	if cert.DirectViewCertified != 5 {
		t.Fatalf("direct-view certified=%d want exactly 5 active fixed-width columns", cert.DirectViewCertified)
	}
}

func assertLayoutContractDirectColumn(t *testing.T, image ColumnPartImage, cert ColumnPartLayoutCertification, name string, logicalType string, columnType ColumnType, encoding Encoding, elementSize int, alignment int, lengthMultiple int, fixedWidthElements int, sectionLength int, blockLengths []int) {
	t.Helper()
	column, ok := cert.Column(name)
	if !ok {
		t.Fatalf("missing certified column %q", name)
	}
	if !column.DirectViewCertified {
		t.Fatalf("column %q contract=%+v want direct-view certified", name, column)
	}
	if column.LogicalType != logicalType || column.Type != columnType || column.Encoding != encoding || column.Compression != CompressionNone {
		t.Fatalf("column %q identity=(%q,%s,%s,%s) want (%q,%s,%s,%s)", name, column.LogicalType, column.Type, column.Encoding, column.Compression, logicalType, columnType, encoding, CompressionNone)
	}
	if column.Rows != image.Rows || column.FixedWidthElements != fixedWidthElements || column.ElementSize != elementSize || column.Alignment != alignment || column.Endian != ColumnPartLayoutEndianLittle || column.LengthMultiple != lengthMultiple {
		t.Fatalf("column %q layout rows/fixed/elem/align/endian/multiple=(%d,%d,%d,%d,%s,%d) want (%d,%d,%d,%d,%s,%d)", name, column.Rows, column.FixedWidthElements, column.ElementSize, column.Alignment, column.Endian, column.LengthMultiple, image.Rows, fixedWidthElements, elementSize, alignment, ColumnPartLayoutEndianLittle, lengthMultiple)
	}
	if column.NullMaskPresent || column.DefaultMaskPresent || column.NullCount != 0 || column.DefaultCount != 0 {
		t.Fatalf("column %q null/default contract=%+v want non-null/non-default direct view", name, column)
	}
	section, ok := image.columnDataSection(name)
	if !ok {
		t.Fatalf("missing image section for column %q", name)
	}
	if section.Offset%alignment != 0 || column.Section.Offset != section.Offset || column.Section.Length != section.Length || column.Section.Length != sectionLength || section.Rows != image.Rows || section.Encoding != encoding || section.Compression != CompressionNone {
		t.Fatalf("column %q section contract=(%d,%d) image=(%d,%d rows=%d enc=%s comp=%s) want length=%d align=%d", name, column.Section.Offset, column.Section.Length, section.Offset, section.Length, section.Rows, section.Encoding, section.Compression, sectionLength, alignment)
	}
	if len(column.Blocks) != len(blockLengths) {
		t.Fatalf("column %q blocks=%d want %d", name, len(column.Blocks), len(blockLengths))
	}
	offset := section.Offset
	firstRow := 0
	for i, wantLength := range blockLengths {
		block := column.Blocks[i]
		wantRows := wantLength / elementSize
		if fixedWidthElements > 0 {
			wantRows /= fixedWidthElements
		}
		if block.FirstRow != firstRow || block.RowCount != wantRows || block.Encoding != encoding || block.Compression != CompressionNone || block.RawBytes != wantLength || block.StoredBytes != wantLength || block.PayloadOffset != offset || block.PayloadLength != wantLength || block.NullCount != 0 || block.DefaultCount != 0 {
			t.Fatalf("column %q block %d=%+v want first_row=%d rows=%d encoding=%s payload=(%d,%d) bytes=%d", name, i, block, firstRow, wantRows, encoding, offset, wantLength, wantLength)
		}
		if block.PayloadOffset%alignment != 0 || block.PayloadLength%lengthMultiple != 0 {
			t.Fatalf("column %q block %d payload offset/length=(%d,%d) alignment=%d multiple=%d", name, i, block.PayloadOffset, block.PayloadLength, alignment, lengthMultiple)
		}
		offset += wantLength
		firstRow += wantRows
	}
	if offset != section.Offset+section.Length || firstRow != image.Rows {
		t.Fatalf("column %q consumed offset=%d rows=%d want offset=%d rows=%d", name, offset, firstRow, section.Offset+section.Length, image.Rows)
	}
}

func TestColumnPartLayoutContractMissingLogicalTypeDoesNotCertifyFastPath(t *testing.T) {
	image, err := BuildColumnPartImage(mustLayoutContractFixedWidthPart(t), ColumnPartImageOptions{})
	if err != nil {
		t.Fatalf("BuildColumnPartImage without logical types: %v", err)
	}
	cert, err := CertifyColumnPartLayoutContractFromImage(image)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	value, ok := cert.Column("value")
	if !ok {
		t.Fatalf("missing value column")
	}
	if value.DirectViewCertified || cert.DirectViewCertified != 0 {
		t.Fatalf("missing logical type certified direct view: column=%+v total=%d", value, cert.DirectViewCertified)
	}
}

func TestColumnPartLayoutContractCorruptionFailsClosed(t *testing.T) {
	image := mustLayoutContractFixedWidthImage(t)
	cases := []struct {
		name string
		edit func(*ColumnPartLayoutContract)
		want string
	}{
		{
			name: "row_count",
			edit: func(c *ColumnPartLayoutContract) { c.Rows++ },
			want: "rows",
		},
		{
			name: "descriptor_checksum",
			edit: func(c *ColumnPartLayoutContract) { c.Descriptor.Checksum ^= 0xfeedface },
			want: "checksum",
		},
		{
			name: "section_length",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "value")
				column.Section.Length--
			},
			want: "section offset/length",
		},
		{
			name: "payload_offset",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "value")
				column.Blocks[0].PayloadOffset++
			},
			want: "payload offset/length",
		},
		{
			name: "direct_flag",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "score32")
				column.DirectViewCertified = false
			},
			want: "capability flags",
		},
		{
			name: "encoding",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "value")
				column.Encoding = EncodingDeltaVarint
			},
			want: "encoding",
		},
		{
			name: "compression",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "value")
				column.Compression = CompressionSnappy
			},
			want: "compression",
		},
		{
			name: "endian",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "value")
				column.Endian = ColumnPartLayoutEndianCodecDefined
			},
			want: "endian",
		},
		{
			name: "element_size",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "score32")
				column.ElementSize = 8
			},
			want: "element/alignment/endian/length",
		},
		{
			name: "length_multiple",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "score32")
				column.LengthMultiple = 8
			},
			want: "element/alignment/endian/length",
		},
		{
			name: "alignment",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "value")
				column.Alignment = 4
			},
			want: "alignment",
		},
		{
			name: "block_row_count",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "score64")
				column.Blocks[0].RowCount++
			},
			want: "row span",
		},
		{
			name: "null_mask_flag",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "score64")
				column.NullMaskPresent = true
			},
			want: "null/default mask flags",
		},
		{
			name: "fixed_width_elements",
			edit: func(c *ColumnPartLayoutContract) {
				column := mustLayoutContractColumnPtr(t, c, "embedding")
				column.FixedWidthElements++
			},
			want: "fixed_width_elements",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := cloneColumnPartImageBytes(image)
			contract := mustLayoutContractFromImage(t, corrupt)
			tc.edit(&contract)
			replaceLayoutContract(t, &corrupt, contract)
			_, err := CertifyColumnPartLayoutContractFromImage(corrupt)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("certify err=%v want substring %q", err, tc.want)
			}
		})
	}
}

func TestPhysicalColumnLayoutForContractOverflowFailsClosed1931(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	for _, tc := range []struct {
		name        string
		logicalType string
		def         ColumnDefinition
	}{
		{
			name:        "dense_vector_bytes_per_row",
			logicalType: string(ColumnTypeUint64Vector),
			def: ColumnDefinition{
				Name:               "codes64",
				Type:               ColumnTypeUint64Vector,
				Encoding:           EncodingRawUint64Vector,
				Compression:        CompressionNone,
				FixedWidthElements: maxInt/8 + 1,
			},
		},
		{
			name:        "fixed_bytes_logical_bits",
			logicalType: "byte_vector",
			def: ColumnDefinition{
				Name:               "codes",
				Type:               ColumnTypeFixedBytes,
				Encoding:           EncodingRawFixedBytes,
				Compression:        CompressionNone,
				FixedWidthElements: maxInt/8 + 1,
			},
		},
		{
			name:        "packed_logical_bits",
			logicalType: string(ColumnTypePackedUint4Vector),
			def: ColumnDefinition{
				Name:               "codes4",
				Type:               ColumnTypePackedUint4Vector,
				Encoding:           EncodingRawPackedUint4Vector,
				Compression:        CompressionNone,
				FixedWidthElements: maxInt/4 + 1,
				BitsPerElement:     4,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := physicalColumnLayoutForContract(tc.logicalType, tc.def)
			if layout.endian != ColumnPartLayoutEndianNone || layout.direct || layout.bytesPerRow != 0 || layout.logicalBitsPerRow != 0 {
				t.Fatalf("overflow layout=%+v want fail-closed empty layout", layout)
			}
		})
	}
}

func TestColumnPartLayoutContractOldAssetMissingContractFailsClosed(t *testing.T) {
	image := mustLayoutContractFixedWidthImage(t)
	descriptor := mustValidationSection(t, image, ColumnPartImageSectionDescriptor)
	desc, columns, err := DecodeColumnPartDescriptorSection(image.sectionBytes(descriptor))
	if err != nil {
		t.Fatalf("DecodeColumnPartDescriptorSection: %v", err)
	}
	old := image
	old.Sections = append([]ColumnPartImageSection(nil), image.Sections...)
	for i, section := range old.Sections {
		if section.Kind == ColumnPartImageSectionLayoutContract {
			old.Sections = append(old.Sections[:i], old.Sections[i+1:]...)
			break
		}
	}
	_, err = CertifyColumnPartLayoutContract(old, desc, columns, image.sectionBytes(descriptor), nil)
	if err == nil || !strings.Contains(err.Error(), "pre-alpha typed-column assets must be rebuilt") {
		t.Fatalf("missing contract err=%v want clear pre-alpha rebuild error", err)
	}
}

func TestColumnPartLayoutContractRequiresDescriptorBytes(t *testing.T) {
	image := mustLayoutContractFixedWidthImage(t)
	descriptor := mustValidationSection(t, image, ColumnPartImageSectionDescriptor)
	desc, columns, err := DecodeColumnPartDescriptorSection(image.sectionBytes(descriptor))
	if err != nil {
		t.Fatalf("DecodeColumnPartDescriptorSection: %v", err)
	}
	contract := mustValidationSection(t, image, ColumnPartImageSectionLayoutContract)
	_, err = CertifyColumnPartLayoutContract(image, desc, columns, nil, image.sectionBytes(contract))
	if err == nil || !strings.Contains(err.Error(), "descriptor bytes") {
		t.Fatalf("nil descriptor bytes err=%v want descriptor bytes error", err)
	}
}

func TestColumnPartLayoutContractDictionaryAndNullableMismatchesFailClosed(t *testing.T) {
	t.Run("dictionary_identity_order", func(t *testing.T) {
		part := mustTransplantPart(t, 185001, transplantTestOptions([]SortKeyColumn{{Column: "id"}}), transplantTestBatch())
		image := mustTransplantImage(t, part)
		cert, err := CertifyColumnPartLayoutContractFromImage(image)
		if err != nil {
			t.Fatalf("certify dictionary image: %v", err)
		}
		kind, ok := cert.Column("kind_code")
		if !ok || !kind.Dictionary || kind.DictionaryOrdered || kind.DictionaryCollation != "" || kind.DictionarySection.Length == 0 {
			t.Fatalf("kind_code contract=%+v want unordered dictionary identity", kind)
		}

		corrupt := cloneColumnPartImageBytes(image)
		contract := mustLayoutContractFromImage(t, corrupt)
		column := mustLayoutContractColumnPtr(t, &contract, "kind_code")
		column.DictionaryOrdered = true
		replaceLayoutContract(t, &corrupt, contract)
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "dictionary order requires collation") {
			t.Fatalf("ordered dictionary without collation err=%v", err)
		}

		corrupt = cloneColumnPartImageBytes(image)
		contract = mustLayoutContractFromImage(t, corrupt)
		column = mustLayoutContractColumnPtr(t, &contract, "kind_code")
		column.DictionarySection.Length--
		replaceLayoutContract(t, &corrupt, contract)
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "dictionary section offset/length") {
			t.Fatalf("dictionary section mismatch err=%v", err)
		}
	})

	t.Run("nullable_mask_counts", func(t *testing.T) {
		part := mustLayoutContractNullablePart(t)
		image := mustTransplantImage(t, part)
		cert, err := CertifyColumnPartLayoutContractFromImage(image)
		if err != nil {
			t.Fatalf("certify nullable image: %v", err)
		}
		maybe, ok := cert.Column("maybe")
		if !ok || maybe.DirectViewCertified || maybe.StreamingCertified || !maybe.NullMaskPresent || !maybe.DefaultMaskPresent || maybe.NullCount != 1 || maybe.DefaultCount != 1 {
			t.Fatalf("nullable contract=%+v want masks and no value fast path", maybe)
		}
		corrupt := cloneColumnPartImageBytes(image)
		contract := mustLayoutContractFromImage(t, corrupt)
		column := mustLayoutContractColumnPtr(t, &contract, "maybe")
		column.NullCount++
		replaceLayoutContract(t, &corrupt, contract)
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "null/default counts") {
			t.Fatalf("nullable count mismatch err=%v", err)
		}
	})
}

func mustLayoutContractFixedWidthPart(t *testing.T) *ColumnPart {
	t.Helper()
	part, err := BuildColumnPart(185000, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "value", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "score32", Type: ColumnTypeFloat32, Encoding: EncodingRawFloat32, Compression: CompressionNone, CompressionSet: true},
			{Name: "score64", Type: ColumnTypeFloat64, Encoding: EncodingRawFloat64, Compression: CompressionNone, CompressionSet: true},
			{Name: "embedding", Type: ColumnTypeFloat32Vector, Encoding: EncodingRawFloat32Vector, Compression: CompressionNone, CompressionSet: true, FixedWidthElements: 3},
			{Name: "neighbors", Type: ColumnTypeAdjacencyList, Encoding: EncodingRawUint32Dense, Compression: CompressionNone, CompressionSet: true, FixedWidthElements: 2},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 2},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, Batch{
		Rows:           3,
		Columns:        map[string][]int64{"id": {3, 1, 2}, "value": {30, 10, 20}},
		Float32Columns: map[string][]float32{"score32": {3.25, 1.25, 2.25}},
		Float64Columns: map[string][]float64{"score64": {30.5, 10.5, 20.5}},
		Float32Vectors: map[string][]float32{"embedding": {3, 0, 0, 1, 0, 0, 2, 0, 0}},
		Uint32Vectors:  map[string][]uint32{"neighbors": {30, 31, 10, 11, 20, 21}},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart fixed-width: %v", err)
	}
	return part
}

func mustLayoutContractFixedWidthImage(t *testing.T) ColumnPartImage {
	t.Helper()
	image, err := BuildColumnPartImage(mustLayoutContractFixedWidthPart(t), ColumnPartImageOptions{LayoutLogicalTypes: map[string]string{
		"id":        "int64",
		"value":     "int64",
		"score32":   "float32",
		"score64":   "double",
		"embedding": "float32_vector",
		"neighbors": "adjacency_list",
	}})
	if err != nil {
		t.Fatalf("BuildColumnPartImage fixed-width layout contract: %v", err)
	}
	return image
}

func mustLayoutContractNullablePart(t *testing.T) *ColumnPart {
	t.Helper()
	part, err := BuildColumnPart(185002, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "maybe", Type: ColumnTypeInt64, Encoding: EncodingNullableInt64, Compression: CompressionNone, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, Batch{
		Rows:     4,
		Columns:  map[string][]int64{"id": {1, 2, 3, 4}, "maybe": {10, 0, 30, 0}},
		Nulls:    map[string][]bool{"maybe": {false, true, false, false}},
		Defaults: map[string][]bool{"maybe": {false, false, false, true}},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart nullable: %v", err)
	}
	return part
}

func mustLayoutContractFromImage(t *testing.T, image ColumnPartImage) ColumnPartLayoutContract {
	t.Helper()
	section, err := image.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	contract, err := DecodeColumnPartLayoutContract(image.sectionBytes(section))
	if err != nil {
		t.Fatalf("DecodeColumnPartLayoutContract: %v", err)
	}
	return contract
}

func mustLayoutContractColumnPtr(t *testing.T, contract *ColumnPartLayoutContract, name string) *ColumnPartLayoutContractColumn {
	t.Helper()
	for i := range contract.Columns {
		if contract.Columns[i].Name == name {
			return &contract.Columns[i]
		}
	}
	t.Fatalf("missing contract column %q", name)
	return nil
}

func replaceLayoutContract(t *testing.T, image *ColumnPartImage, contract ColumnPartLayoutContract) {
	t.Helper()
	section, err := image.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	encoded := encodeLayoutContractForTest(t, contract)
	if len(encoded) != section.Length {
		t.Fatalf("encoded contract bytes=%d want existing section length=%d", len(encoded), section.Length)
	}
	copy(image.Bytes[section.Offset:section.Offset+section.Length], encoded)
}

func mustLayoutContractDescriptorStoredBytesOffset(t *testing.T, image ColumnPartImage, column string) int {
	t.Helper()
	section := mustValidationSection(t, image, ColumnPartImageSectionDescriptor)
	dec := columnPartImageDecoder{data: image.sectionBytes(section)}
	mustValidationSkipU16(t, &dec)
	mustValidationSkipU64(t, &dec)
	mustValidationReadU32(t, &dec)
	mustValidationSkipI64(t, &dec)
	mustValidationSkipI64(t, &dec)
	if _, err := dec.stringSlice(); err != nil {
		t.Fatalf("decode logical primary key: %v", err)
	}
	granuleCount := mustValidationReadU32(t, &dec)
	dec.offset += int(granuleCount) * 64
	columnCount := mustValidationReadU32(t, &dec)
	for i := 0; i < int(columnCount); i++ {
		name, err := dec.str()
		if err != nil {
			t.Fatalf("decode descriptor column name: %v", err)
		}
		mustValidationSkipU16(t, &dec)
		mustValidationReadU32(t, &dec)
		mustValidationReadU32(t, &dec)
		mustValidationReadU32(t, &dec) // bits_per_element
		blockCount := mustValidationReadU32(t, &dec)
		for block := 0; block < int(blockCount); block++ {
			if name == column {
				dec.offset += 32 + 2 + 2 + 8
				return section.Offset + dec.offset
			}
			dec.offset += 94
		}
	}
	t.Fatalf("descriptor column %q not found", column)
	return 0
}

func encodeLayoutContractForTest(t *testing.T, contract ColumnPartLayoutContract) []byte {
	t.Helper()
	var enc columnPartImageEncoder
	enc.u16(contract.Version)
	enc.u16(0)
	enc.u64(contract.PartID)
	enc.i64(int64(contract.Rows))
	enc.u16(contract.ImageVersion)
	enc.u16(0)
	enc.i64(int64(contract.ManifestBytes))
	encodeColumnPartLayoutContractSection(&enc, contract.Descriptor)
	if contract.Version >= ColumnPartLayoutContractVersion {
		encodeColumnPartLayoutContractSection(&enc, contract.DictionaryIndexHeader)
		enc.u32(uint32(len(contract.AuxDictionaries)))
		for _, aux := range contract.AuxDictionaries {
			enc.str(aux.Name)
			encodeColumnPartLayoutContractSection(&enc, aux.Section)
		}
	}
	if contract.Version >= ColumnPartLayoutContractVersionV4 {
		encodeColumnPartLayoutContractSection(&enc, contract.ColumnStats)
		encodeColumnPartLayoutContractSection(&enc, contract.DictLengths)
		encodeColumnPartLayoutContractSection(&enc, contract.DictLengthsIndex)
	}
	enc.u32(uint32(len(contract.Columns)))
	for _, column := range contract.Columns {
		if err := encodeColumnPartLayoutContractColumnWithVersion(&enc, column, contract.Version); err != nil {
			t.Fatalf("encode layout contract column: %v", err)
		}
	}
	return enc.bytes()
}

func dictContractV3RewriteLayoutContractInImage(t *testing.T, image *ColumnPartImage, contract ColumnPartLayoutContract) {
	t.Helper()
	section, err := image.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	encoded := encodeLayoutContractForTest(t, contract)
	if len(encoded) > section.Length {
		t.Fatalf("encoded contract bytes=%d exceed existing section length=%d", len(encoded), section.Length)
	}
	copy(image.Bytes[section.Offset:section.Offset+len(encoded)], encoded)
	clear(image.Bytes[section.Offset+len(encoded) : section.Offset+section.Length])
	if len(encoded) == section.Length {
		return
	}
	// Update layout_contract length and rawBytes in the manifest and in-memory sections.
	secCount := binary.LittleEndian.Uint32(image.Bytes[28:32])
	off := 32
	updated := false
	for i := uint32(0); i < secCount; i++ {
		entryStart := off
		off += 56
		nameLen := int(binary.LittleEndian.Uint32(image.Bytes[off : off+4]))
		off += 4
		name := string(image.Bytes[off : off+nameLen])
		off += nameLen
		colLen := int(binary.LittleEndian.Uint32(image.Bytes[off : off+4]))
		off += 4 + colLen
		if name == "writer_layout_contract" {
			binary.LittleEndian.PutUint64(image.Bytes[entryStart+12:entryStart+20], uint64(len(encoded)))
			binary.LittleEndian.PutUint64(image.Bytes[entryStart+48:entryStart+56], uint64(len(encoded)))
			updated = true
			break
		}
	}
	if !updated {
		t.Fatalf("manifest missing writer_layout_contract section")
	}
	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage after rewrite: %v", err)
	}
	*image = parsed
}

func mustLayoutContractBlockStoredBytesOffset(t *testing.T, contractRaw []byte, columnName string, blockIndex int) int {
	t.Helper()
	dec := columnPartImageDecoder{data: contractRaw}
	version, err := dec.u16() // version
	if err != nil {
		t.Fatalf("decode layout contract version: %v", err)
	}
	mustValidationSkipU16(t, &dec) // reserved
	mustValidationSkipU64(t, &dec) // part_id
	mustValidationSkipI64(t, &dec) // rows
	mustValidationSkipU16(t, &dec) // image version
	mustValidationSkipU16(t, &dec) // reserved
	mustValidationSkipI64(t, &dec) // manifest bytes
	mustValidationSkipI64(t, &dec) // descriptor offset
	mustValidationSkipI64(t, &dec) // descriptor length
	mustValidationReadU32(t, &dec) // descriptor checksum
	if version >= ColumnPartLayoutContractVersion {
		mustValidationSkipI64(t, &dec) // dict index header offset
		mustValidationSkipI64(t, &dec) // dict index header length
		mustValidationReadU32(t, &dec) // dict index header checksum
		auxCount := mustValidationReadU32(t, &dec)
		for i := uint32(0); i < auxCount; i++ {
			if _, err := dec.str(); err != nil {
				t.Fatalf("decode layout contract aux dict name: %v", err)
			}
			mustValidationSkipI64(t, &dec) // aux offset
			mustValidationSkipI64(t, &dec) // aux length
			mustValidationReadU32(t, &dec) // aux checksum
		}
	}
	if version >= ColumnPartLayoutContractVersionV4 {
		mustValidationSkipI64(t, &dec) // column stats offset
		mustValidationSkipI64(t, &dec) // column stats length
		mustValidationReadU32(t, &dec) // column stats checksum
		mustValidationSkipI64(t, &dec) // dict lengths offset
		mustValidationSkipI64(t, &dec) // dict lengths length
		mustValidationReadU32(t, &dec) // dict lengths checksum
		mustValidationSkipI64(t, &dec) // dict lengths index offset
		mustValidationSkipI64(t, &dec) // dict lengths index length
		mustValidationReadU32(t, &dec) // dict lengths index checksum
	}
	columnCount := mustValidationReadU32(t, &dec)
	for columnIndex := 0; columnIndex < int(columnCount); columnIndex++ {
		name, err := dec.str()
		if err != nil {
			t.Fatalf("decode layout contract column name: %v", err)
		}
		if _, err := dec.str(); err != nil { // logical type
			t.Fatalf("decode layout contract logical type: %v", err)
		}
		mustValidationSkipU16(t, &dec)       // column type
		mustValidationSkipU16(t, &dec)       // encoding
		mustValidationSkipU16(t, &dec)       // compression
		mustValidationSkipU16(t, &dec)       // reserved
		mustValidationReadU32(t, &dec)       // flags
		mustValidationSkipI64(t, &dec)       // rows
		mustValidationSkipI64(t, &dec)       // section offset
		mustValidationSkipI64(t, &dec)       // section length
		mustValidationReadU32(t, &dec)       // section checksum
		mustValidationSkipI64(t, &dec)       // fixed-width elements
		mustValidationSkipI64(t, &dec)       // bits per element
		mustValidationSkipI64(t, &dec)       // bytes per row
		mustValidationSkipI64(t, &dec)       // logical bits per row
		mustValidationSkipI64(t, &dec)       // element size
		mustValidationSkipI64(t, &dec)       // alignment
		mustValidationSkipU16(t, &dec)       // endian
		mustValidationSkipU16(t, &dec)       // reserved
		mustValidationSkipI64(t, &dec)       // length multiple
		mustValidationSkipI64(t, &dec)       // null count
		mustValidationSkipI64(t, &dec)       // default count
		mustValidationSkipI64(t, &dec)       // dictionary offset
		mustValidationSkipI64(t, &dec)       // dictionary length
		mustValidationReadU32(t, &dec)       // dictionary checksum
		if _, err := dec.str(); err != nil { // dictionary collation
			t.Fatalf("decode layout contract dictionary collation: %v", err)
		}
		blockCount := mustValidationReadU32(t, &dec)
		for block := 0; block < int(blockCount); block++ {
			mustValidationSkipI64(t, &dec) // first row
			mustValidationSkipI64(t, &dec) // row count
			mustValidationSkipI64(t, &dec) // first granule
			mustValidationSkipI64(t, &dec) // last granule
			mustValidationSkipU16(t, &dec) // encoding
			mustValidationSkipU16(t, &dec) // compression
			mustValidationReadU32(t, &dec) // reserved
			mustValidationSkipI64(t, &dec) // raw bytes
			storedBytesOffset := dec.offset
			mustValidationSkipI64(t, &dec) // stored bytes
			if name == columnName && block == blockIndex {
				return storedBytesOffset
			}
			mustValidationSkipI64(t, &dec) // payload offset
			mustValidationSkipI64(t, &dec) // payload length
			mustValidationSkipI64(t, &dec) // null count
			mustValidationSkipI64(t, &dec) // default count
		}
	}
	t.Fatalf("layout contract column %q block %d not found", columnName, blockIndex)
	return 0
}

func TestColumnPartLayoutContractDescriptorStoredBytesFailsClosed(t *testing.T) {
	image := mustLayoutContractFixedWidthImage(t)
	corrupt := cloneColumnPartImageBytes(image)
	storedBytesOffset := mustLayoutContractDescriptorStoredBytesOffset(t, corrupt, "value")
	storedBytes := int64(binary.LittleEndian.Uint64(corrupt.Bytes[storedBytesOffset : storedBytesOffset+8]))
	binary.LittleEndian.PutUint64(corrupt.Bytes[storedBytesOffset:storedBytesOffset+8], uint64(storedBytes-1))
	_, err := CertifyColumnPartLayoutContractFromImage(corrupt)
	if err == nil || !(strings.Contains(err.Error(), "stored bytes") || strings.Contains(err.Error(), "descriptor")) {
		t.Fatalf("descriptor stored bytes corruption err=%v want fail closed", err)
	}
}

func TestColumnPartLayoutContractStoredBytesFieldFailsClosed(t *testing.T) {
	image := mustLayoutContractFixedWidthImage(t)
	corrupt := append([]byte(nil), image.Bytes...)
	section := mustValidationSection(t, image, ColumnPartImageSectionLayoutContract)
	contract := mustLayoutContractFromImage(t, image)
	value := mustLayoutContractColumnPtr(t, &contract, "value")
	// Corrupt the serialized stored_bytes for the first value block in-place to
	// prove the stored contract bytes, not only decoded helper structs, fail.
	idx := mustLayoutContractBlockStoredBytesOffset(t, image.sectionBytes(section), "value", 0)
	binary.LittleEndian.PutUint64(corrupt[section.Offset+idx:section.Offset+idx+8], uint64(value.Blocks[0].StoredBytes-1))
	corruptImage := image
	corruptImage.Bytes = corrupt
	_, err := CertifyColumnPartLayoutContractFromImage(corruptImage)
	if err == nil || !strings.Contains(err.Error(), "raw/stored") {
		t.Fatalf("stored bytes corruption err=%v want raw/stored mismatch", err)
	}
}

func mustLayoutContractMixedInt64Image(t *testing.T, specs []struct {
	enc  Encoding
	comp Compression
	base int64
}) ColumnPartImage {
	t.Helper()
	const blockRows = 1024
	totalRows := len(specs) * blockRows
	blocks := make([]ColumnBlock, 0, len(specs))
	blockDescs := make([]ColumnBlockDescriptor, 0, len(specs))
	granules := make([]GranuleDescriptor, 0, len(specs))
	marks := make([]SortKeyMark, 0, len(specs))

	for i, sp := range specs {
		vals := make([]int64, blockRows)
		for j := range vals {
			if sp.enc == EncodingInt64RLE {
				vals[j] = sp.base + int64(j/256)*100
			} else {
				vals[j] = sp.base + int64(j)*7
			}
		}
		g, err := NewGranuleBuilder(Config{Encoding: sp.enc, Compression: sp.comp}).BuildInt64(vals)
		if err != nil {
			t.Fatalf("block %d BuildInt64(%s,%s): %v", i, sp.enc, sp.comp, err)
		}
		if g.Encoding != sp.enc || g.Compression != sp.comp {
			t.Fatalf("block %d got (%s,%s) want (%s,%s)", i, g.Encoding, g.Compression, sp.enc, sp.comp)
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
		marks = append(marks, SortKeyMark{
			Rows:    blockRows,
			Columns: []string{"v"},
			Prefixes: []SortKeyPrefixSummary{{
				Columns:        []string{"v"},
				Lower:          SortKeyBound{Values: []int64{int64(firstRow)}},
				UpperExclusive: SortKeyBound{Exclusive: true, Values: []int64{int64(firstRow + blockRows)}},
			}},
		})
	}

	locators := make(map[int64]RowLocator, totalRows)
	for i := 0; i < totalRows; i++ {
		locators[int64(i)] = RowLocator{
			PrimaryID:      int64(i),
			PartID:         190301,
			PartRow:        i,
			GranuleOrdinal: i / blockRows,
			RowInGranule:   i % blockRows,
		}
	}

	firstDef := ColumnDefinition{
		Name:        "v",
		Type:        ColumnTypeInt64,
		Encoding:    specs[0].enc,
		Compression: specs[0].comp,
	}
	part := &ColumnPart{
		Locators: locators,
		Marks:    marks,
		Options: Options{
			SchemaVersion:     1,
			SchemaMode:        ColumnSchemaFixed,
			Columns:           []ColumnDefinition{firstDef},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"v"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "v", Direction: SortKeyAsc, Nulls: SortKeyNullsLast}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows, DefaultCodecBlockRows: blockRows},
		},
		Descriptor: ColumnPartDescriptor{
			Version:           columnPartDescriptorVersion,
			PartID:            190301,
			SchemaVersion:     1,
			RowCount:          totalRows,
			VisibleRowCount:   totalRows,
			LogicalPrimaryKey: []string{"v"},
			SortKey:           []SortKeyColumn{{Column: "v", Direction: SortKeyAsc, Nulls: SortKeyNullsLast}},
			Granules:          granules,
			Columns: []ColumnPartColumnDescriptor{{
				Name:   "v",
				Type:   ColumnTypeInt64,
				Blocks: blockDescs,
			}},
		},
		Columns: map[string]ColumnPartColumn{
			"v": {
				Definition: firstDef,
				Blocks:     blocks,
			},
		},
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{"v": "int64"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage mixed int64: %v", err)
	}
	return img
}

func TestColumnPartLayoutContractLegacyV2MixedScalarInt64StreamingNormalized(t *testing.T) {
	type blockSpec = struct {
		enc  Encoding
		comp Compression
		base int64
	}

	// 1. Legacy v2 mixed scalar Int64 layouts where pre-#1746 writers persisted
	// StreamingCertified=false must reopen cleanly and normalize effective
	// StreamingCertified=true in cert.Contract.Columns and certification tallies.
	legacyCases := []struct {
		name  string
		specs []blockSpec
	}{
		{
			name: "raw_first_with_delta_and_pco",
			specs: []blockSpec{
				{enc: EncodingRawInt64, comp: CompressionNone, base: 0},
				{enc: EncodingDeltaVarint, comp: CompressionNone, base: 10000},
				{enc: EncodingPCO, comp: CompressionNone, base: 20000},
			},
		},
		{
			name: "raw_first_with_rle",
			specs: []blockSpec{
				{enc: EncodingRawInt64, comp: CompressionNone, base: 0},
				{enc: EncodingInt64RLE, comp: CompressionNone, base: 10000},
			},
		},
		{
			name: "raw_first_with_compressed_raw",
			specs: []blockSpec{
				{enc: EncodingRawInt64, comp: CompressionNone, base: 0},
				{enc: EncodingRawInt64, comp: CompressionZSTD, base: 10000},
			},
		},
		{
			name: "rle_first_with_uncompressed_raw",
			specs: []blockSpec{
				{enc: EncodingInt64RLE, comp: CompressionNone, base: 0},
				{enc: EncodingRawInt64, comp: CompressionNone, base: 10000},
			},
		},
		{
			name: "delta_first_with_uncompressed_raw",
			specs: []blockSpec{
				{enc: EncodingDeltaVarint, comp: CompressionNone, base: 0},
				{enc: EncodingRawInt64, comp: CompressionNone, base: 10000},
			},
		},
	}

	for _, tc := range legacyCases {
		t.Run("accept_"+tc.name, func(t *testing.T) {
			image := mustLayoutContractMixedInt64Image(t, tc.specs)
			legacy := cloneColumnPartImageBytes(image)
			contract := mustLayoutContractFromImage(t, legacy)
			if contract.Version != ColumnPartLayoutContractVersionV4 {
				t.Fatalf("contract version=%d want %d", contract.Version, ColumnPartLayoutContractVersionV4)
			}
			col := mustLayoutContractColumnPtr(t, &contract, "v")
			if col.DirectViewCertified || !col.StreamingCertified {
				t.Fatalf("new writer flags direct=%v streaming=%v want (false,true)", col.DirectViewCertified, col.StreamingCertified)
			}
			// A v3 contract with StreamingCertified=false MUST still fail closed.
			v3Bad := cloneColumnPartImageBytes(image)
			v3Contract := mustLayoutContractFromImage(t, v3Bad)
			mustLayoutContractColumnPtr(t, &v3Contract, "v").StreamingCertified = false
			replaceLayoutContract(t, &v3Bad, v3Contract)
			if _, err := CertifyColumnPartLayoutContractFromImage(v3Bad); err == nil || !strings.Contains(err.Error(), "capability flags") {
				t.Fatalf("v3 StreamingCertified=false err=%v want capability flags error", err)
			}

			// Downgrade to legacy v2 contract with StreamingCertified=false.
			contract.Version = legacyLayoutContractVersion
			contract.DictionaryIndexHeader = ColumnPartLayoutContractSection{}
			contract.AuxDictionaries = nil
			contract.ColumnStats = ColumnPartLayoutContractSection{}
			contract.DictLengths = ColumnPartLayoutContractSection{}
			contract.DictLengthsIndex = ColumnPartLayoutContractSection{}
			col.StreamingCertified = false
			dictContractV3RewriteLayoutContractInImage(t, &legacy, contract)

			// Verify persisted bytes actually carry Version=2 and StreamingCertified=false.
			decodedBefore := mustLayoutContractFromImage(t, legacy)
			if decodedBefore.Version != legacyLayoutContractVersion {
				t.Fatalf("expected persisted legacy v2 contract version=%d want %d", decodedBefore.Version, legacyLayoutContractVersion)
			}
			rawCol, ok := decodedBefore.Column("v")
			if !ok || rawCol.StreamingCertified {
				t.Fatalf("expected persisted legacy v2 contract StreamingCertified=false, got ok=%v streaming=%v", ok, rawCol.StreamingCertified)
			}

			cert, err := CertifyColumnPartLayoutContractFromImage(legacy)
			if err != nil {
				t.Fatalf("CertifyColumnPartLayoutContractFromImage(legacy v2 %s): %v", tc.name, err)
			}
			certCol, ok := cert.Column("v")
			if !ok {
				t.Fatalf("missing certified column v")
			}
			if certCol.DirectViewCertified {
				t.Fatalf("expected DirectViewCertified=false")
			}
			if !certCol.StreamingCertified {
				t.Fatalf("expected normalized StreamingCertified=true in cert.Contract.Columns")
			}
			if cert.StreamingCertified != 1 {
				t.Fatalf("cert.StreamingCertified=%d want 1", cert.StreamingCertified)
			}
			if len(cert.CertificationFallback) != 0 {
				t.Fatalf("cert.CertificationFallback=%v want empty", cert.CertificationFallback)
			}

			// Tampered other capability flags on the exact same legacy layout MUST still fail.
			for _, bad := range []struct {
				name string
				edit func(*ColumnPartLayoutContractColumn)
			}{
				{"direct_true", func(c *ColumnPartLayoutContractColumn) { c.DirectViewCertified = true }},
				{"stats_false", func(c *ColumnPartLayoutContractColumn) { c.StatsCertified = false }},
				{"pruning_false", func(c *ColumnPartLayoutContractColumn) { c.PruningCertified = false }},
			} {
				corrupt := cloneColumnPartImageBytes(legacy)
				c := mustLayoutContractFromImage(t, corrupt)
				bad.edit(mustLayoutContractColumnPtr(t, &c, "v"))
				replaceLayoutContract(t, &corrupt, c)
				if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "capability flags") {
					t.Fatalf("%s tamper err=%v want capability flags error", bad.name, err)
				}
			}
		})
	}

	// 2. Non-legacy layouts where pre-#1746 writers ALREADY stored StreamingCertified=true
	// MUST continue to reject StreamingCertified=false fail-closed.
	rejectCases := []struct {
		name  string
		specs []blockSpec
	}{
		{
			name: "compressed_raw_first_with_uncompressed_raw",
			specs: []blockSpec{
				{enc: EncodingRawInt64, comp: CompressionZSTD, base: 0},
				{enc: EncodingRawInt64, comp: CompressionNone, base: 10000},
			},
		},
		{
			name: "homogeneous_delta_and_pco_no_raw_block",
			specs: []blockSpec{
				{enc: EncodingDeltaVarint, comp: CompressionNone, base: 0},
				{enc: EncodingPCO, comp: CompressionNone, base: 10000},
			},
		},
		{
			name: "all_rle_blocks",
			specs: []blockSpec{
				{enc: EncodingInt64RLE, comp: CompressionNone, base: 0},
				{enc: EncodingInt64RLE, comp: CompressionNone, base: 10000},
			},
		},
	}

	for _, tc := range rejectCases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			image := mustLayoutContractMixedInt64Image(t, tc.specs)
			corrupt := cloneColumnPartImageBytes(image)
			contract := mustLayoutContractFromImage(t, corrupt)
			col := mustLayoutContractColumnPtr(t, &contract, "v")
			col.StreamingCertified = false
			replaceLayoutContract(t, &corrupt, contract)
			if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "capability flags") {
				t.Fatalf("reject %s err=%v want capability flags error", tc.name, err)
			}
		})
	}
}

func dictContractV3BuildIndexedMultiDictImage(t *testing.T, perColumn bool, includeAbsentDictCol bool) ColumnPartImage {
	t.Helper()
	const rows = 128
	ids := make([]int64, rows)
	smallCodes := make([]int64, rows)
	largeCodes := make([]int64, rows)
	emptyCodes := make([]int64, rows)
	emptyNulls := make([]bool, rows)
	absentCodes := make([]int64, rows)
	absentNulls := make([]bool, rows)
	tagOffsets := make([]uint64, rows+1)
	tagValues := make([]uint32, 0, rows*2)

	smallDict := make(map[string]int64, 4)
	for i := 0; i < 4; i++ {
		smallDict[fmt.Sprintf("s_%02d", i)] = int64(i)
	}
	largeDict := make(map[string]int64, rows)
	for i := 0; i < rows; i++ {
		largeDict[fmt.Sprintf("https://example.invalid/large_dict_entry_%04d/%s", i, strings.Repeat("payload_", 8))] = int64(i)
	}
	tagDict := map[string]int64{"alpha": 0, "beta": 1, "gamma": 2}
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
		smallCodes[r] = int64(r % 4)
		largeCodes[r] = int64(r)
		emptyNulls[r] = true
		absentNulls[r] = true
		tagOffsets[r] = uint64(len(tagValues))
		tagValues = append(tagValues, uint32(r%3), uint32((r+1)%3))
	}
	tagOffsets[rows] = uint64(len(tagValues))

	cols := []ColumnDefinition{
		{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
		{Name: "small_s", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, CompressionSet: true, Cardinality: uint32(len(smallDict))},
		{Name: "large_s", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, CompressionSet: true, Cardinality: uint32(len(largeDict))},
		{Name: "empty_s", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, CompressionSet: true, Cardinality: 0},
		{Name: "tags", Type: ColumnTypeStringList, Encoding: EncodingRawUint32OffsetsList, Compression: CompressionNone, CompressionSet: true, Cardinality: uint32(len(tagDict))},
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":      ids,
			"small_s": smallCodes,
			"large_s": largeCodes,
			"empty_s": emptyCodes,
		},
		Nulls: map[string][]bool{
			"empty_s": emptyNulls,
		},
		Uint32OffsetsLists: map[string]RawUint32OffsetsList{
			"tags": {Rows: rows, Offsets: tagOffsets, Values: tagValues},
		},
	}
	dicts := map[string]map[string]int64{
		"small_s":                   smallDict,
		"large_s":                   largeDict,
		"empty_s":                   {},
		"tags":                      tagDict,
		"__treedb_adapter_metadata": {"value_type:small_s=string": 0, "value_type:large_s=string": 1},
	}
	logicalTypes := map[string]string{
		"id":      "int64",
		"small_s": "string",
		"large_s": "string",
		"empty_s": "string",
		"tags":    "string_list",
	}
	if includeAbsentDictCol {
		cols = append(cols, ColumnDefinition{
			Name:           "absent_s",
			Type:           ColumnTypeLowCardinalityCode,
			Encoding:       EncodingNullableInt64,
			Compression:    CompressionNone,
			CompressionSet: true,
			Cardinality:    0,
		})
		batch.Columns["absent_s"] = absentCodes
		batch.Nulls["absent_s"] = absentNulls
		logicalTypes["absent_s"] = "string"
	}

	part, err := BuildColumnPart(192901, Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           cols,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes:        logicalTypes,
		Dictionaries:              dicts,
		PerColumnDictionaryBlocks: perColumn,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(perColumn=%v): %v", perColumn, err)
	}
	return img
}

func TestLayoutContractV3PerColumnDictionaryBlocksEncodeDecodeAndCertify(t *testing.T) {
	image := dictContractV3BuildIndexedMultiDictImage(t, true, true)
	cert, err := CertifyColumnPartLayoutContractFromImage(image)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	contract := cert.Contract
	if contract.Version != ColumnPartLayoutContractVersionV4 {
		t.Fatalf("contract version=%d want %d", contract.Version, ColumnPartLayoutContractVersionV4)
	}
	dictSec, err := image.singleSection(ColumnPartImageSectionDictionaries)
	if err != nil {
		t.Fatalf("singleSection(dictionaries): %v", err)
	}
	dictRaw := image.sectionBytes(dictSec)
	info, err := inspectIndexedDictionaryV2(dictSec, dictRaw)
	if err != nil || !info.isIndexedV2 {
		t.Fatalf("inspectIndexedDictionaryV2: isIndexedV2=%v err=%v", info.isIndexedV2, err)
	}
	if contract.DictionaryIndexHeader.Offset != dictSec.Offset ||
		contract.DictionaryIndexHeader.Length != info.tableEnd ||
		contract.DictionaryIndexHeader.Checksum != crc.Checksum(dictRaw[:info.tableEnd]) {
		t.Fatalf("DictionaryIndexHeader=%+v want offset=%d len=%d crc=%08x",
			contract.DictionaryIndexHeader, dictSec.Offset, info.tableEnd, crc.Checksum(dictRaw[:info.tableEnd]))
	}

	// Verify per-column dictionary sub-ranges for small_s, large_s, empty_s, tags, and absent_s.
	for _, colName := range []string{"small_s", "large_s", "empty_s", "tags"} {
		colContract, ok := contract.Column(colName)
		if !ok || !colContract.Dictionary {
			t.Fatalf("column %q missing or not dictionary: %+v", colName, colContract)
		}
		entry, ok := info.entries[colName]
		if !ok {
			t.Fatalf("v2 dict table missing %q", colName)
		}
		wantOff := dictSec.Offset + entry.offset
		wantLen := entry.compressedLen
		var blockBytes []byte
		if wantLen > 0 {
			blockBytes = dictRaw[entry.offset : entry.offset+wantLen]
		}
		wantCRC := crc.Checksum(blockBytes)
		if colContract.DictionarySection.Offset != wantOff || colContract.DictionarySection.Length != wantLen || colContract.DictionarySection.Checksum != wantCRC {
			t.Fatalf("col %q DictionarySection=%+v want (%d,%d,%08x)", colName, colContract.DictionarySection, wantOff, wantLen, wantCRC)
		}
		if colContract.DictionarySection.Length >= dictSec.Length {
			t.Fatalf("col %q DictionarySection len=%d should be strictly smaller than full dictSec len=%d", colName, colContract.DictionarySection.Length, dictSec.Length)
		}
	}
	emptyCol, _ := contract.Column("empty_s")
	if emptyCol.DictionarySection.Length != 0 || emptyCol.DictionarySection.Offset <= dictSec.Offset || emptyCol.DictionarySection.Checksum != crc.Checksum(nil) {
		t.Fatalf("empty_s DictionarySection=%+v want zero-length non-zero offset with empty CRC", emptyCol.DictionarySection)
	}
	absentCol, ok := contract.Column("absent_s")
	if !ok || !absentCol.Dictionary || absentCol.DictionarySection != (ColumnPartLayoutContractSection{}) || absentCol.StreamingCertified || absentCol.StatsCertified || absentCol.PruningCertified {
		t.Fatalf("absent_s=%+v want zero DictionarySection and uncertified streaming/stats/pruning", absentCol)
	}
	// Verify auxiliary __treedb_adapter_metadata dictionary is persisted and CRC-covered.
	metaAux, ok := contract.AuxDictionary("__treedb_adapter_metadata")
	if !ok {
		t.Fatalf("missing __treedb_adapter_metadata in AuxDictionaries=%+v", contract.AuxDictionaries)
	}
	metaEntry, ok := info.entries["__treedb_adapter_metadata"]
	if !ok {
		t.Fatalf("v2 dict table missing __treedb_adapter_metadata")
	}
	if metaAux.Section.Offset != dictSec.Offset+metaEntry.offset ||
		metaAux.Section.Length != metaEntry.compressedLen ||
		metaAux.Section.Checksum != crc.Checksum(dictRaw[metaEntry.offset:metaEntry.offset+metaEntry.compressedLen]) {
		t.Fatalf("metaAux=%+v want offset=%d len=%d", metaAux, dictSec.Offset+metaEntry.offset, metaEntry.compressedLen)
	}

	// Manifest-only (partial image.Bytes) certification succeeds and checks bounds.
	descSec := mustValidationSection(t, image, ColumnPartImageSectionDescriptor)
	contractSec := mustValidationSection(t, image, ColumnPartImageSectionLayoutContract)
	descRaw := image.sectionBytes(descSec)
	contractRaw := image.sectionBytes(contractSec)
	desc, decodedCols, err := DecodeColumnPartDescriptorSection(descRaw)
	if err != nil {
		t.Fatalf("DecodeColumnPartDescriptorSection: %v", err)
	}
	manifestOnlyImg := image
	manifestOnlyImg.Bytes = image.Bytes[:image.ManifestBytes]
	if _, err := CertifyColumnPartLayoutContract(manifestOnlyImg, desc, decodedCols, descRaw, contractRaw); err != nil {
		t.Fatalf("manifest-only CertifyColumnPartLayoutContract: %v", err)
	}

	// Manifest-only certification fails closed if column DictionarySection or AuxDictionary falls inside index header.
	badContract := contract
	badContract.Columns = append([]ColumnPartLayoutContractColumn(nil), contract.Columns...)
	mustLayoutContractColumnPtr(t, &badContract, "small_s").DictionarySection.Offset = dictSec.Offset
	if _, err := CertifyColumnPartLayoutContract(manifestOnlyImg, desc, decodedCols, descRaw, encodeLayoutContractForTest(t, badContract)); err == nil || !strings.Contains(err.Error(), "outside indexed dictionaries payload") {
		t.Fatalf("manifest-only out-of-payload dict err=%v want outside indexed dictionaries payload", err)
	}
	badAuxContract := contract
	badAuxContract.AuxDictionaries = append([]ColumnPartLayoutContractAuxDictionary(nil), contract.AuxDictionaries...)
	badAuxContract.AuxDictionaries[0].Section.Offset = dictSec.Offset
	if _, err := CertifyColumnPartLayoutContract(manifestOnlyImg, desc, decodedCols, descRaw, encodeLayoutContractForTest(t, badAuxContract)); err == nil || !strings.Contains(err.Error(), "outside indexed dictionaries payload") {
		t.Fatalf("manifest-only out-of-payload aux dict err=%v want outside indexed dictionaries payload", err)
	}

	// Corrupting the auxiliary __treedb_adapter_metadata dictionary block fails closed with checksum.
	corruptMetaAux := cloneColumnPartImageBytes(image)
	corruptMetaAux.Bytes[metaAux.Section.Offset+metaAux.Section.Length/2] ^= 0x55
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptMetaAux); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt aux __treedb_adapter_metadata block err=%v want checksum failure", err)
	}

	// Dropping AuxDictionaries from a v3 contract fails closed.
	droppedAux := cloneColumnPartImageBytes(image)
	cDrop := mustLayoutContractFromImage(t, droppedAux)
	cDrop.AuxDictionaries = nil
	dictContractV3RewriteLayoutContractInImage(t, &droppedAux, cDrop)
	if _, err := CertifyColumnPartLayoutContractFromImage(droppedAux); err == nil || !strings.Contains(err.Error(), "aux dictionaries") {
		t.Fatalf("dropped aux dictionaries err=%v want aux dictionaries mismatch", err)
	}

	// Corrupting the v2 index header payload fails closed with checksum.
	corruptHeader := cloneColumnPartImageBytes(image)
	corruptHeader.Bytes[dictSec.Offset+4] ^= 0xff
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptHeader); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt dict index header payload err=%v want checksum failure", err)
	}

	// Corrupting DictionaryIndexHeader.Length in the contract fails closed.
	corruptHdrLen := cloneColumnPartImageBytes(image)
	c := mustLayoutContractFromImage(t, corruptHdrLen)
	c.DictionaryIndexHeader.Length--
	replaceLayoutContract(t, &corruptHdrLen, c)
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptHdrLen); err == nil || !(strings.Contains(err.Error(), "checksum") || strings.Contains(err.Error(), "offset/length")) {
		t.Fatalf("corrupt dict index header length err=%v", err)
	}

	// Zeroing DictionaryIndexHeader on a v2 indexed section fails closed.
	zeroHdr := cloneColumnPartImageBytes(image)
	c = mustLayoutContractFromImage(t, zeroHdr)
	c.DictionaryIndexHeader = ColumnPartLayoutContractSection{}
	replaceLayoutContract(t, &zeroHdr, c)
	if _, err := CertifyColumnPartLayoutContractFromImage(zeroHdr); err == nil || !strings.Contains(err.Error(), "offset/length") {
		t.Fatalf("zero dict index header on v2 dict err=%v want offset/length error", err)
	}

	// Corrupting small_s, large_s, or string_list tags dict blocks fails closed with checksum.
	for _, colName := range []string{"small_s", "large_s", "tags"} {
		corruptBlock := cloneColumnPartImageBytes(image)
		colC, _ := contract.Column(colName)
		corruptBlock.Bytes[colC.DictionarySection.Offset+colC.DictionarySection.Length/2] ^= 0x55
		if _, err := CertifyColumnPartLayoutContractFromImage(corruptBlock); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt %s dict block err=%v want checksum failure", colName, err)
		}
	}
}

func TestLayoutContractV3MonolithicV1DictionaryAndLegacyV2Compat(t *testing.T) {
	t.Run("v3_monolithic_v1_dict", func(t *testing.T) {
		image := dictContractV3BuildIndexedMultiDictImage(t, false, false)
		cert, err := CertifyColumnPartLayoutContractFromImage(image)
		if err != nil {
			t.Fatalf("CertifyColumnPartLayoutContractFromImage(v1 dict): %v", err)
		}
		if cert.Contract.Version != ColumnPartLayoutContractVersionV4 {
			t.Fatalf("version=%d want %d", cert.Contract.Version, ColumnPartLayoutContractVersionV4)
		}
		if cert.Contract.DictionaryIndexHeader != (ColumnPartLayoutContractSection{}) {
			t.Fatalf("expected zero DictionaryIndexHeader for v1 monolithic dict, got %+v", cert.Contract.DictionaryIndexHeader)
		}
		dictSec, err := image.singleSection(ColumnPartImageSectionDictionaries)
		if err != nil {
			t.Fatalf("singleSection(dictionaries): %v", err)
		}
		for _, colName := range []string{"small_s", "large_s", "tags"} {
			colC, ok := cert.Column(colName)
			if !ok || colC.DictionarySection.Offset != dictSec.Offset || colC.DictionarySection.Length != dictSec.Length {
				t.Fatalf("v1 monolithic col %q DictionarySection=%+v want full (%d,%d)", colName, colC.DictionarySection, dictSec.Offset, dictSec.Length)
			}
		}
		// Setting non-zero DictionaryIndexHeader on v1 monolithic dict fails closed.
		corrupt := cloneColumnPartImageBytes(image)
		c := mustLayoutContractFromImage(t, corrupt)
		c.DictionaryIndexHeader = ColumnPartLayoutContractSection{Offset: dictSec.Offset, Length: 12, Checksum: crc.Checksum(image.sectionBytes(dictSec)[:12])}
		replaceLayoutContract(t, &corrupt, c)
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "non-indexed dictionaries section") {
			t.Fatalf("non-zero DictionaryIndexHeader on v1 dict err=%v want non-indexed error", err)
		}
	})

	t.Run("legacy_v2_with_v2_indexed_dict", func(t *testing.T) {
		image := dictContractV3BuildIndexedMultiDictImage(t, true, false)
		legacy := cloneColumnPartImageBytes(image)
		dictSec, err := legacy.singleSection(ColumnPartImageSectionDictionaries)
		if err != nil {
			t.Fatalf("singleSection(dictionaries): %v", err)
		}
		fullDictContract := ColumnPartLayoutContractSection{
			Offset:   dictSec.Offset,
			Length:   dictSec.Length,
			Checksum: crc.Checksum(legacy.sectionBytes(dictSec)),
		}
		c := mustLayoutContractFromImage(t, legacy)
		c.Version = legacyLayoutContractVersion
		c.DictionaryIndexHeader = ColumnPartLayoutContractSection{}
		c.AuxDictionaries = nil
		c.ColumnStats = ColumnPartLayoutContractSection{}
		c.DictLengths = ColumnPartLayoutContractSection{}
		c.DictLengthsIndex = ColumnPartLayoutContractSection{}
		for i := range c.Columns {
			if c.Columns[i].Dictionary {
				c.Columns[i].DictionarySection = fullDictContract
			}
		}
		dictContractV3RewriteLayoutContractInImage(t, &legacy, c)

		decoded := mustLayoutContractFromImage(t, legacy)
		if decoded.Version != legacyLayoutContractVersion || decoded.DictionaryIndexHeader != (ColumnPartLayoutContractSection{}) {
			t.Fatalf("decoded legacy v2 contract=%+v", decoded)
		}
		if _, err := CertifyColumnPartLayoutContractFromImage(legacy); err != nil {
			t.Fatalf("CertifyColumnPartLayoutContractFromImage(legacy v2): %v", err)
		}
		corrupt := cloneColumnPartImageBytes(legacy)
		corrupt.Bytes[dictSec.Offset+dictSec.Length-1] ^= 0xff
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt legacy v2 dict err=%v want checksum failure", err)
		}
	})

	t.Run("v3_empty_aux_dictionary_name_round_trip", func(t *testing.T) {
		opts := Options{
			SchemaVersion: 1,
			SchemaMode:    ColumnSchemaFixed,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
				{Name: "tag", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, CompressionSet: true, Cardinality: 2},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id", Direction: SortKeyAsc}}},
		}
		part, err := BuildColumnPart(909, opts, Batch{
			Rows: 4,
			Columns: map[string][]int64{
				"id":  {1, 2, 3, 4},
				"tag": {0, 1, 0, 1},
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart: %v", err)
		}
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			SectionAlignment:          64,
			PerColumnDictionaryBlocks: true,
			Dictionaries: map[string]map[string]int64{
				"tag": {"alpha": 0, "beta": 1},
				"":    {"empty_aux_entry_0": 0, "empty_aux_entry_1": 1},
			},
			LayoutLogicalTypes: map[string]string{
				"id":  "int64",
				"tag": "string",
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage with empty aux dict name: %v", err)
		}
		contract := mustLayoutContractFromImage(t, image)
		aux, ok := contract.AuxDictionary("")
		if !ok || aux.Section.Length <= 0 {
			t.Fatalf("expected non-empty aux dictionary entry for empty name, got ok=%v aux=%+v", ok, aux)
		}
		if _, err := CertifyColumnPartLayoutContractFromImage(image); err != nil {
			t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
		}
		// Corrupting the empty-named auxiliary dictionary payload must fail closed.
		corrupt := cloneColumnPartImageBytes(image)
		corrupt.Bytes[aux.Section.Offset] ^= 0xff
		if _, err := CertifyColumnPartLayoutContractFromImage(corrupt); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt empty-named aux dict err=%v want checksum failure", err)
		}
		// Duplicate empty-named aux dictionary entries must still fail closed on decode.
		dupContract := contract
		dupContract.AuxDictionaries = append(append([]ColumnPartLayoutContractAuxDictionary(nil), contract.AuxDictionaries...), aux)
		if _, err := DecodeColumnPartLayoutContract(encodeLayoutContractForTest(t, dupContract)); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("duplicate empty aux dict decode err=%v want duplicate error", err)
		}
	})
}
