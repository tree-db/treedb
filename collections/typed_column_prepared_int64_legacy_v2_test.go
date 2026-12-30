package collections

import (
	"encoding/binary"
	"fmt"
	"testing"

	"treedb.dev/internal/columnsemantics"
	"treedb.dev/internal/typedcolumn"
	"treedb.dev/internal/typeddecode"
)

// clearLayoutContractStreamingFlagInImageBytes clears only the StreamingCertified
// flag bit (bit 1) for targetColumn inside the persisted ColumnPartImage
// layout_contract section, simulating an image written by a pre-#1746 v2 writer
// for mixed scalar Int64 blocks.
func clearLayoutContractStreamingFlagInImageBytes(t *testing.T, imageBytes []byte, targetColumn string) []byte {
	t.Helper()
	out := append([]byte(nil), imageBytes...)
	parsed, err := typedcolumn.ParseColumnPartImage(out)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	section, err := parsed.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	buf := out[section.Offset : section.Offset+section.Length]

	off := 0
	readU16 := func() uint16 {
		if off+2 > len(buf) {
			t.Fatalf("layout contract truncated at u16 offset=%d", off)
		}
		v := binary.LittleEndian.Uint16(buf[off : off+2])
		off += 2
		return v
	}
	readU32 := func() uint32 {
		if off+4 > len(buf) {
			t.Fatalf("layout contract truncated at u32 offset=%d", off)
		}
		v := binary.LittleEndian.Uint32(buf[off : off+4])
		off += 4
		return v
	}
	skip := func(n int) {
		if off+n > len(buf) {
			t.Fatalf("layout contract truncated skipping %d at offset=%d", n, off)
		}
		off += n
	}
	readStr := func() string {
		n := int(readU32())
		if off+n > len(buf) {
			t.Fatalf("layout contract truncated reading string len=%d at offset=%d", n, off)
		}
		s := string(buf[off : off+n])
		off += n
		return s
	}

	version := readU16()
	if version != typedcolumn.ColumnPartLayoutContractVersion && version != typedcolumn.ColumnPartLayoutContractVersionV4 {
		t.Fatalf("layout contract version=%d want %d or %d", version, typedcolumn.ColumnPartLayoutContractVersion, typedcolumn.ColumnPartLayoutContractVersionV4)
	}
	skip(2)  // reserved
	skip(8)  // part_id
	skip(8)  // rows
	skip(2)  // image_version
	skip(2)  // reserved
	skip(8)  // manifest_bytes
	skip(20) // descriptor section (offset i64 + length i64 + checksum u32)
	headerEndV2 := off
	skip(20) // v3 dictionary_index_header section (stripped when downgrading to legacy v2)
	auxCount := int(readU32())
	for i := 0; i < auxCount; i++ {
		_ = readStr()
		skip(20)
	}
	if version >= typedcolumn.ColumnPartLayoutContractVersionV4 {
		skip(60) // v4 ColumnStats(20) + DictLengths(20) + DictLengthsIndex(20)
	}
	bodyStartV3 := off
	colCount := int(readU32())
	found := false
	for i := 0; i < colCount; i++ {
		name := readStr()
		_ = readStr() // logical_type
		_ = readU16() // column_type
		enc := typedcolumn.Encoding(readU16())
		_ = readU16() // compression
		_ = readU16() // reserved
		flagsOff := off
		flags := readU32()
		if name == targetColumn {
			const streamingFlagBit uint32 = 1 << 1
			if flags&streamingFlagBit == 0 {
				t.Fatalf("column %q streaming flag already clear (flags=0x%x)", targetColumn, flags)
			}
			binary.LittleEndian.PutUint32(buf[flagsOff:flagsOff+4], flags&^streamingFlagBit)
			found = true
		}
		skip(8)  // rows
		skip(20) // section
		if enc == typedcolumn.EncodingRawUint32OffsetsList || enc == typedcolumn.EncodingRawBytesOffsets {
			skip(20) // offsets section
			skip(20) // values section
			skip(8)  // offsets bytes
			skip(8)  // values bytes
		}
		skip(8 * 6) // fixed_width, bits_per_element, bytes_per_row, logical_bits_per_row, element_size, alignment
		skip(4)     // endian u16 + reserved u16
		skip(8 * 3) // length_multiple, null_count, default_count
		skip(20)    // dictionary section
		_ = readStr()
		blockCount := int(readU32())
		if version >= typedcolumn.ColumnPartLayoutContractVersionV4 {
			// Legacy v2 requires each block's reserved u32 slot [36:40]
			// (repurposed as PayloadCRC32 in v4) to be zero.
			for b := 0; b < blockCount; b++ {
				bOff := off + b*88
				binary.LittleEndian.PutUint32(buf[bOff+36:bOff+40], 0)
			}
		}
		skip(blockCount * 88)
	}
	if !found {
		t.Fatalf("layout contract column %q not found", targetColumn)
	}
	// Downgrade the persisted layout_contract section from v3 to authentic legacy v2:
	// set version=2, strip the 20-byte DictionaryIndexHeader, and update manifest section Length/RawBytes.
	binary.LittleEndian.PutUint16(buf[0:2], 2)
	v2Len := len(buf) - (bodyStartV3 - headerEndV2)
	copy(buf[headerEndV2:v2Len], buf[bodyStartV3:])
	clear(buf[v2Len:])
	secCount := binary.LittleEndian.Uint32(out[28:32])
	mOff := 32
	updatedManifest := false
	for i := uint32(0); i < secCount; i++ {
		entryStart := mOff
		mOff += 56
		nameLen := int(binary.LittleEndian.Uint32(out[mOff : mOff+4]))
		mOff += 4
		secName := string(out[mOff : mOff+nameLen])
		mOff += nameLen
		colLen := int(binary.LittleEndian.Uint32(out[mOff : mOff+4]))
		mOff += 4 + colLen
		if secName == "writer_layout_contract" {
			binary.LittleEndian.PutUint64(out[entryStart+12:entryStart+20], uint64(v2Len))
			binary.LittleEndian.PutUint64(out[entryStart+48:entryStart+56], uint64(v2Len))
			updatedManifest = true
			break
		}
	}
	if !updatedManifest {
		t.Fatalf("manifest missing writer_layout_contract section")
	}
	return out
}

func TestTypedColumnPreparedInt64AggregateLegacyV2MixedStreamingCert(t *testing.T) {
	const blockRows = 2048
	const totalRows = blockRows * 2
	fields := []TypedStorageField{
		{Name: "mixed_i64", Path: "mixed_i64", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64},
	}

	for _, reverseOrder := range []bool{false, true} {
		name := "rle_then_raw"
		if reverseOrder {
			name = "raw_then_rle"
		}
		t.Run(name, func(t *testing.T) {
			want := make([]int64, totalRows)
			rows := make([]typedColumnAdapterRow, totalRows)
			var wantAllSum int64
			var wantRangeCount int64
			var wantRangeSum int64
			const rangeLow, rangeHigh int64 = 0, 500
			rng := uint64(0x9e3779b97f4a7c15)
			for i := 0; i < totalRows; i++ {
				inRunBlock := i < blockRows
				if reverseOrder {
					inRunBlock = i >= blockRows
				}
				var v int64
				if inRunBlock {
					v = int64(((i % blockRows) / 512) * 100)
				} else {
					rng ^= rng << 13
					rng ^= rng >> 7
					rng ^= rng << 17
					// Independent 62-bit random magnitudes steered opposite the running
					// sum: incompressible so AutoCodec selects uncompressed RawInt64,
					// while keeping every partial sum strictly within int64 bounds.
					mag := int64(rng & ((1 << 62) - 1))
					if wantAllSum >= 0 {
						v = -mag
					} else {
						v = mag
					}
				}
				want[i] = v
				wantAllSum += v
				if v >= rangeLow && v <= rangeHigh {
					wantRangeCount++
					wantRangeSum += v
				}
				rows[i] = typedColumnAdapterRow{
					PrimaryID: int64(i),
					Values:    map[string]columnDeclaredValue{"mixed_i64": {Type: ColumnStoreValueInt64, Present: true, Int64: v}},
				}
			}

			opts := typedColumnAdapterOptions{
				PartID:         1903,
				SchemaVersion:  1,
				RowsPerGranule: blockRows,
				Fields:         fields,
				AutoCodec:      true,
			}
			part, err := buildTypedColumnAdapterPart(opts, rows)
			if err != nil {
				t.Fatalf("buildTypedColumnAdapterPart: %v", err)
			}
			col := part.Part.Columns["mixed_i64"]
			if len(col.Blocks) != 2 {
				t.Fatalf("expected 2 blocks, got %d", len(col.Blocks))
			}
			rawIdx, rleIdx := 1, 0
			if reverseOrder {
				rawIdx, rleIdx = 0, 1
			}
			if col.Blocks[rleIdx].Descriptor.Encoding != typedcolumn.EncodingInt64RLE {
				t.Fatalf("block %d encoding=%s want %s", rleIdx, col.Blocks[rleIdx].Descriptor.Encoding, typedcolumn.EncodingInt64RLE)
			}
			if col.Blocks[rawIdx].Descriptor.Encoding != typedcolumn.EncodingRawInt64 || col.Blocks[rawIdx].Descriptor.Compression != typedcolumn.CompressionNone {
				t.Fatalf("block %d got (%s,%s) want (%s,%s)", rawIdx, col.Blocks[rawIdx].Descriptor.Encoding, col.Blocks[rawIdx].Descriptor.Compression, typedcolumn.EncodingRawInt64, typedcolumn.CompressionNone)
			}

			img, err := part.buildImage()
			if err != nil {
				t.Fatalf("part.buildImage: %v", err)
			}
			legacyBytes := clearLayoutContractStreamingFlagInImageBytes(t, img.Bytes, "mixed_i64")

			// Verify raw decoded on-disk contract has Version=2 and StreamingCertified=false.
			parsedLegacy, err := typedcolumn.ParseColumnPartImage(legacyBytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage(legacy): %v", err)
			}
			contractSec, err := parsedLegacy.LayoutContractSection()
			if err != nil {
				t.Fatalf("LayoutContractSection(legacy): %v", err)
			}
			contractBytes, err := parsedLegacy.SectionBytes(contractSec)
			if err != nil {
				t.Fatalf("SectionBytes(layout_contract): %v", err)
			}
			decodedContract, err := typedcolumn.DecodeColumnPartLayoutContract(contractBytes)
			if err != nil {
				t.Fatalf("DecodeColumnPartLayoutContract: %v", err)
			}
			if decodedContract.Version != 2 {
				t.Fatalf("legacy contract version=%d want 2", decodedContract.Version)
			}
			rawCol, ok := decodedContract.Column("mixed_i64")
			if !ok || rawCol.StreamingCertified || rawCol.DirectViewCertified {
				t.Fatalf("legacy on-disk column flags ok=%v direct=%v streaming=%v want (true,false,false)", ok, rawCol.DirectViewCertified, rawCol.StreamingCertified)
			}

			// Reopen through prepared-state builder, prepared int64 aggregate validator,
			// typeddecode.Int64ReducerPlan, and streaming execution.
			decoded, err := typedColumnAdapterPartFromBytes(opts, legacyBytes)
			if err != nil {
				t.Fatalf("typedColumnAdapterPartFromBytes(legacy): %v", err)
			}
			adapterCol, ok := decoded.columnByName("mixed_i64")
			if !ok {
				t.Fatalf("missing adapter column mixed_i64")
			}
			readRange := func(offset int, length int, _ bool) ([]byte, error) {
				if offset < 0 || length < 0 || offset+length > len(legacyBytes) {
					return nil, fmt.Errorf("out of range read offset=%d length=%d total=%d", offset, length, len(legacyBytes))
				}
				return legacyBytes[offset : offset+length], nil
			}
			blockSelection := func(_ typedcolumn.EncodedGranule, rows int) (typedcolumn.RowSelection, bool, error) {
				sel, err := typedcolumn.NewAllRowSelection(rows)
				return sel, false, err
			}
			ref := ColumnAssetRef{Generation: 1, PartID: 1903, Length: int64(len(legacyBytes))}
			requests := []typedColumnPreparedColumnRequest{{
				Field:     fields[0],
				Operation: columnsemantics.OpSum,
			}}
			prepState, partDiag, err := typedColumnPreparePartStateFromRangesWithOptions(
				ref, ref, totalRows, totalRows, fields, 1, requests, readRange, blockSelection, typedColumnPreparePartStateOptions{},
			)
			if err != nil {
				t.Fatalf("typedColumnPreparePartStateFromRangesWithOptions(legacy v2): %v", err)
			}
			if partDiag.Fallback {
				t.Fatalf("unexpected prepared-state fallback on legacy v2 image: %s", partDiag.FallbackReason)
			}
			if partDiag.CertificationFailures != 0 || partDiag.StreamingCertified == 0 {
				t.Fatalf("partDiag=%+v want StreamingCertified>0 and CertificationFailures=0", partDiag)
			}
			if err := validateTypedColumnPreparedInt64AggregatePart(prepState, adapterCol); err != nil {
				t.Fatalf("validateTypedColumnPreparedInt64AggregatePart(legacy v2): %v", err)
			}

			preparedCol := prepState.Columns["mixed_i64"]
			if !preparedCol.Certification.StreamingCertified || preparedCol.Certification.DirectViewCertified {
				t.Fatalf("prepared column certification direct=%v streaming=%v want (false,true)", preparedCol.Certification.DirectViewCertified, preparedCol.Certification.StreamingCertified)
			}
			if !preparedCol.Plan.Layout.Reducers.Int64Streaming || preparedCol.Plan.Layout.Reducers.Int64FixedWidthRaw {
				t.Fatalf("prepared reducers=%+v want Int64Streaming=true Int64FixedWidthRaw=false", preparedCol.Plan.Layout.Reducers)
			}
			plan := typeddecode.Int64ReducerPlan(preparedCol.Plan.Layout, preparedCol.Certification)
			if plan.Path != typeddecode.PathStreaming {
				t.Fatalf("Int64ReducerPlan=%+v want PathStreaming", plan)
			}

			// Execute streaming aggregate across all blocks for All and Range predicates.
			physCol := decoded.Part.Columns["mixed_i64"]
			var allResult TypedColumnInt64PredicateAggregateResult
			var scratch typedColumnInt64PredicateAggregateScanScratch
			for bi := range preparedCol.BlockPlans {
				bp := preparedCol.BlockPlans[bi]
				if err := addTypedColumnInt64AggregateStreamingValues(
					&allResult,
					TypedColumnInt64PredicateScanRequest{Column: "mixed_i64", Kind: TypedColumnInt64PredicateAll},
					TypedColumnInt64AggregateIdentity,
					physCol.Blocks[bi].Granule,
					bp,
					preparedCol.AggregateReducer,
					nil,
					&scratch,
				); err != nil {
					t.Fatalf("streaming aggregate all block %d: %v", bi, err)
				}
			}
			if allResult.Count != int64(totalRows) || allResult.Sum != wantAllSum {
				t.Fatalf("all aggregate=(count=%d,sum=%d) want (count=%d,sum=%d)", allResult.Count, allResult.Sum, totalRows, wantAllSum)
			}

			var rangeResult TypedColumnInt64PredicateAggregateResult
			rangeReq := TypedColumnInt64PredicateScanRequest{
				Column: "mixed_i64",
				Kind:   TypedColumnInt64PredicateRange,
				Low:    rangeLow,
				High:   rangeHigh,
			}
			for bi := range preparedCol.BlockPlans {
				bp := preparedCol.BlockPlans[bi]
				bp.NeedsPredicate = true
				if err := addTypedColumnInt64AggregateStreamingValues(
					&rangeResult,
					rangeReq,
					TypedColumnInt64AggregateIdentity,
					physCol.Blocks[bi].Granule,
					bp,
					preparedCol.AggregateReducer,
					nil,
					&scratch,
				); err != nil {
					t.Fatalf("streaming aggregate range block %d: %v", bi, err)
				}
			}
			if rangeResult.Count != wantRangeCount || rangeResult.Sum != wantRangeSum {
				t.Fatalf("range aggregate=(count=%d,sum=%d) want (count=%d,sum=%d)", rangeResult.Count, rangeResult.Sum, wantRangeCount, wantRangeSum)
			}
		})
	}
}
