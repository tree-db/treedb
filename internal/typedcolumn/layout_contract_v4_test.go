package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"treedb.dev/internal/crc"
)

func TestInt64StatsZeroCountRoundTripAndValidation(t *testing.T) {
	cases := []struct {
		name      string
		values    []int64
		encoding  Encoding
		wantZeros uint64
	}{
		{
			name:      "all_zero_raw",
			values:    make([]int64, 300),
			encoding:  EncodingRawInt64,
			wantZeros: 300,
		},
		{
			name:      "no_zero_delta",
			values:    []int64{-50, -25, -1, 1, 2, 3, 100, 1000},
			encoding:  EncodingDeltaVarint,
			wantZeros: 0,
		},
		{
			name:      "mixed_signed_rle",
			values:    []int64{0, 0, 0, -5, -5, 0, 7, 7, 7, 0, 0, 42},
			encoding:  EncodingInt64RLE,
			wantZeros: 6,
		},
		{
			name: "mixed_multi_block_pco",
			values: func() []int64 {
				out := make([]int64, 320)
				for i := range out {
					switch i % 5 {
					case 0, 3:
						out[i] = 0
					case 1:
						out[i] = -int64(i)
					default:
						out[i] = int64(i * 3)
					}
				}
				return out
			}(),
			encoding:  EncodingPCO,
			wantZeros: 128,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				SchemaMode:    ColumnSchemaFixed,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
					{Name: "v", Type: ColumnTypeInt64, Encoding: tc.encoding},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
			}
			ids := make([]int64, len(tc.values))
			for i := range ids {
				ids[i] = int64(i + 1)
			}
			part, err := BuildColumnPart(100, opts, Batch{
				Rows:    len(tc.values),
				Columns: map[string][]int64{"id": ids, "v": tc.values},
			})
			if err != nil {
				t.Fatalf("BuildColumnPart: %v", err)
			}
			img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				LayoutLogicalTypes:     map[string]string{"id": "int64", "v": "int64"},
				EnableLayoutContractV4: true,
			})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			decoded, err := ColumnPartFromImage(img)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}
			st, ok := decoded.ColumnStats.Int64Column("v")
			if !ok {
				t.Fatalf("missing stats for v")
			}
			if !st.HasZeroCount || st.ZeroCount != tc.wantZeros {
				t.Fatalf("ZeroCount=(has=%v, count=%d) want (true, %d)", st.HasZeroCount, st.ZeroCount, tc.wantZeros)
			}
			var blockSum uint64
			for bi, blk := range st.Blocks {
				if !blk.HasZeroCount {
					t.Fatalf("block %d missing HasZeroCount", bi)
				}
				var wantBlk uint32
				for r := blk.FirstRow; r < blk.FirstRow+blk.RowCount; r++ {
					if tc.values[r] == 0 {
						wantBlk++
					}
				}
				if blk.ZeroCount != wantBlk {
					t.Fatalf("block %d ZeroCount=%d want %d", bi, blk.ZeroCount, wantBlk)
				}
				blockSum += uint64(blk.ZeroCount)
			}
			if blockSum != st.ZeroCount {
				t.Fatalf("sum(block.ZeroCount)=%d != st.ZeroCount=%d", blockSum, st.ZeroCount)
			}
			if err := ValidateInt64ColumnStatsBlockTotals(st); err != nil {
				t.Fatalf("ValidateInt64ColumnStatsBlockTotals: %v", err)
			}
		})
	}
}

func TestInt64StatsZeroCountNarrowIntegerTypes(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: "u16", Type: ColumnTypeUint16, Encoding: EncodingRawUint16},
			{Name: "i32", Type: ColumnTypeInt32, Encoding: EncodingRawInt32},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4},
	}
	part, err := BuildColumnPart(101, opts, Batch{
		Rows:          6,
		Columns:       map[string][]int64{"id": {1, 2, 3, 4, 5, 6}},
		Uint16Columns: map[string][]uint16{"u16": {0, 1, 0, 2, 0, 0}},
		Int32Columns:  map[string][]int32{"i32": {-1, 0, 1, -2, 2, 0}},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	u16St, ok := part.ColumnStats.Int64Column("u16")
	if !ok || !u16St.HasZeroCount || u16St.ZeroCount != 4 {
		t.Fatalf("u16 stats=%+v want HasZeroCount=true ZeroCount=4", u16St)
	}
	i32St, ok := part.ColumnStats.Int64Column("i32")
	if !ok || !i32St.HasZeroCount || i32St.ZeroCount != 2 {
		t.Fatalf("i32 stats=%+v want HasZeroCount=true ZeroCount=2", i32St)
	}
}

func TestInt64StatsZeroCountCorruptAndLegacyCompat(t *testing.T) {
	base := Int64ColumnStats{
		Envelope: ColumnStatsEnvelope{
			Version:     ColumnStatsEnvelopeVersion,
			PartID:      7,
			ColumnName:  "x",
			ColumnType:  ColumnTypeInt64,
			Encoding:    EncodingRawInt64,
			Compression: CompressionNone,
			Rows:        10,
			Blocks:      2,
			NullCount:   4,
			VisibleCount: 10,
			ValueCount:  6,
			PayloadKind: ColumnStatsPayloadInt64V1,
		},
		Count:        10,
		NullCount:    4,
		VisibleCount: 10,
		ValueCount:   6,
		Sum:          5,
		SumValid:     true,
		HasSum128:    true,
		Sum128Lo:     5,
		HasMinMax:    true,
		Min:          0,
		Max:          5,
		HasZeroCount: true,
		ZeroCount:    4,
		Blocks: []Int64BlockStats{
			{Index: 0, FirstRow: 0, RowCount: 5, NullCount: 2, VisibleCount: 5, ValueCount: 3, Sum: 0, SumValid: true, HasSum128: true, HasMinMax: true, Min: 0, Max: 0, HasZeroCount: true, ZeroCount: 3},
			{Index: 1, FirstRow: 5, RowCount: 5, NullCount: 2, VisibleCount: 5, ValueCount: 3, Sum: 5, SumValid: true, HasSum128: true, Sum128Lo: 5, HasMinMax: true, Min: 0, Max: 5, HasZeroCount: true, ZeroCount: 1},
		},
	}

	// Valid roundtrip (nullable-style counts: 4 nulls + 4 zeros + 2 non-zero).
	raw, err := encodeInt64StatsPayload(base)
	if err != nil {
		t.Fatalf("encodeInt64StatsPayload: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(raw[0:2]); ver != Int64StatsPayloadVersionV3 {
		t.Fatalf("payload version=%d want %d", ver, Int64StatsPayloadVersionV3)
	}
	got, err := decodeInt64StatsPayload(base.Envelope, raw)
	if err != nil {
		t.Fatalf("decodeInt64StatsPayload: %v", err)
	}
	if !got.HasZeroCount || got.ZeroCount != 4 || got.Blocks[0].ZeroCount != 3 || got.Blocks[1].ZeroCount != 1 {
		t.Fatalf("decoded=%+v", got)
	}
	if err := ValidateInt64ColumnStatsBlockTotals(got); err != nil {
		t.Fatalf("ValidateInt64ColumnStatsBlockTotals(valid): %v", err)
	}

	// Legacy v2 payload (HasZeroCount=false) decodes cleanly with HasZeroCount=false.
	v2Stats := cloneInt64ColumnStats(base)
	v2Stats.HasZeroCount = false
	v2Stats.ZeroCount = 0
	for i := range v2Stats.Blocks {
		v2Stats.Blocks[i].HasZeroCount = false
		v2Stats.Blocks[i].ZeroCount = 0
	}
	v2Raw, err := encodeInt64StatsPayload(v2Stats)
	if err != nil {
		t.Fatalf("encode v2: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(v2Raw[0:2]); ver != Int64StatsPayloadVersionV2 {
		t.Fatalf("v2 payload version=%d want %d", ver, Int64StatsPayloadVersionV2)
	}
	v2Decoded, err := decodeInt64StatsPayload(v2Stats.Envelope, v2Raw)
	if err != nil {
		t.Fatalf("decode v2: %v", err)
	}
	if v2Decoded.HasZeroCount || v2Decoded.ZeroCount != 0 {
		t.Fatalf("v2 decoded HasZeroCount=%v ZeroCount=%d want false/0", v2Decoded.HasZeroCount, v2Decoded.ZeroCount)
	}
	if err := ValidateInt64ColumnStatsBlockTotals(v2Decoded); err != nil {
		t.Fatalf("ValidateInt64ColumnStatsBlockTotals(v2): %v", err)
	}

	// Fail-closed: ZeroCount > NonNullCount (nulls must NOT be counted as zeros).
	badNonNull := cloneInt64ColumnStats(base)
	badNonNull.ZeroCount = 7 // non-null is 6!
	badNonNull.Blocks[0].ZeroCount = 4
	badNonNull.Blocks[1].ZeroCount = 3
	if err := ValidateInt64ColumnStatsBlockTotals(badNonNull); err == nil {
		t.Fatalf("expected error when ZeroCount > NonNullCount")
	}
	badNonNullRaw, err := encodeInt64StatsPayload(badNonNull)
	if err != nil {
		t.Fatalf("encode badNonNull: %v", err)
	}
	if _, err := decodeInt64StatsPayload(badNonNull.Envelope, badNonNullRaw); err == nil {
		t.Fatalf("expected decode error when ZeroCount > NonNullCount")
	}

	// Fail-closed: block sum mismatch.
	badSum := cloneInt64ColumnStats(base)
	badSum.ZeroCount = 5 // blocks sum to 4
	if err := ValidateInt64ColumnStatsBlockTotals(badSum); err == nil {
		t.Fatalf("expected error when ZeroCount != sum(block.ZeroCount)")
	}

	// Fail-closed: ZeroCount > 0 when Min > 0.
	badMinMax := cloneInt64ColumnStats(base)
	badMinMax.Min = 1
	badMinMax.Blocks[0].Min = 1
	badMinMax.Blocks[0].Max = 5
	badMinMax.Blocks[1].Min = 1
	if err := ValidateInt64ColumnStatsBlockTotals(badMinMax); err == nil {
		t.Fatalf("expected error when ZeroCount > 0 with Min > 0")
	}

	// Fail-closed: HasZeroCount=false with non-zero ZeroCount.
	badFlag := cloneInt64ColumnStats(base)
	badFlag.HasZeroCount = false
	badFlag.ZeroCount = 1
	if err := ValidateInt64ColumnStatsBlockTotals(badFlag); err == nil {
		t.Fatalf("expected error when HasZeroCount=false with ZeroCount > 0")
	}

	// Fail-closed extrema bounds (both block and column levels):
	makeSingleBlock := func(nonNull int, minVal, maxVal int64, zeros uint32) Int64ColumnStats {
		return Int64ColumnStats{
			Envelope:     ColumnStatsEnvelope{ColumnName: "ext"},
			Count:        nonNull,
			VisibleCount: nonNull,
			ValueCount:   nonNull,
			Sum:          minVal + maxVal,
			SumValid:     true,
			HasMinMax:    true,
			Min:          minVal,
			Max:          maxVal,
			HasZeroCount: true,
			ZeroCount:    uint64(zeros),
			Blocks: []Int64BlockStats{{
				Index: 0, FirstRow: 0, RowCount: nonNull, VisibleCount: nonNull, ValueCount: nonNull,
				Sum: minVal + maxVal, SumValid: true, HasMinMax: true, Min: minVal, Max: maxVal,
				HasZeroCount: true, ZeroCount: zeros,
			}},
		}
	}
	// (min=0, max=7, zeroCount=0) -> rejected (must have >=1 zero).
	if err := ValidateInt64ColumnStatsBlockTotals(makeSingleBlock(5, 0, 7, 0)); err == nil {
		t.Fatalf("expected error for min=0 max=7 zeroCount=0")
	}
	// (min=0, max=7, zeroCount=nonNull) -> rejected (no room for observed max=7).
	if err := ValidateInt64ColumnStatsBlockTotals(makeSingleBlock(5, 0, 7, 5)); err == nil {
		t.Fatalf("expected error for min=0 max=7 zeroCount=nonNull")
	}
	// (min=-7, max=0, zeroCount=0) -> rejected.
	if err := ValidateInt64ColumnStatsBlockTotals(makeSingleBlock(5, -7, 0, 0)); err == nil {
		t.Fatalf("expected error for min=-7 max=0 zeroCount=0")
	}
	// (min=-7, max=0, zeroCount=nonNull) -> rejected.
	if err := ValidateInt64ColumnStatsBlockTotals(makeSingleBlock(5, -7, 0, 5)); err == nil {
		t.Fatalf("expected error for min=-7 max=0 zeroCount=nonNull")
	}
	// (min=-3, max=7, zeroCount=nonNull-1) -> rejected (must leave room for both -3 and +7).
	if err := ValidateInt64ColumnStatsBlockTotals(makeSingleBlock(5, -3, 7, 4)); err == nil {
		t.Fatalf("expected error for min=-3 max=7 zeroCount=nonNull-1")
	}
	// (min=-3, max=7, zeroCount=nonNull-2) -> valid!
	if err := ValidateInt64ColumnStatsBlockTotals(makeSingleBlock(5, -3, 7, 3)); err != nil {
		t.Fatalf("expected valid for min=-3 max=7 zeroCount=nonNull-2, got err=%v", err)
	}
	// Column-level check independently catches contradiction even if blocks are omitted/synthetic.
	colOnly := makeSingleBlock(5, 0, 7, 0)
	colOnly.Blocks = nil
	if err := validateInt64StatsZeroCounts(colOnly); err == nil {
		t.Fatalf("expected column-level error for min=0 max=7 zeroCount=0")
	}
	// Block-level check catches contradiction inside block 1 even when column min/max/zeros are valid.
	twoBlk := Int64ColumnStats{
		Envelope:     ColumnStatsEnvelope{ColumnName: "ext2"},
		Count:        10,
		VisibleCount: 10,
		ValueCount:   10,
		Sum:          7,
		SumValid:     true,
		HasMinMax:    true,
		Min:          0,
		Max:          7,
		HasZeroCount: true,
		ZeroCount:    5,
		Blocks: []Int64BlockStats{
			{Index: 0, FirstRow: 0, RowCount: 5, VisibleCount: 5, ValueCount: 5, Sum: 0, SumValid: true, HasMinMax: true, Min: 0, Max: 0, HasZeroCount: true, ZeroCount: 5},
			// Block 1 claims min=0, max=7, zeroCount=0 -> impossible!
			{Index: 1, FirstRow: 5, RowCount: 5, VisibleCount: 5, ValueCount: 5, Sum: 7, SumValid: true, HasMinMax: true, Min: 0, Max: 7, HasZeroCount: true, ZeroCount: 0},
		},
	}
	if err := ValidateInt64ColumnStatsBlockTotals(twoBlk); err == nil {
		t.Fatalf("expected block-level error when block 1 has min=0 max=7 zeroCount=0")
	}
}

func TestLayoutContractV4RoundTripFastParseAndBlockCRC32(t *testing.T) {
	// Verify ColumnPartLayoutContractBlock wire size is unchanged at 88 bytes (0 bytes disk growth).
	var blkEnc columnPartImageEncoder
	encodeColumnPartLayoutContractBlock(&blkEnc, ColumnPartLayoutContractBlock{
		FirstRow: 0, RowCount: 128, FirstGranule: 0, LastGranule: 0,
		Encoding: EncodingRawInt64, Compression: CompressionNone, PayloadCRC32: 0xdeadbeef,
		RawBytes: 1024, StoredBytes: 1024, PayloadOffset: 512, PayloadLength: 1024,
	}, ColumnPartLayoutContractVersionV4)
	if len(blkEnc.bytes()) != columnPartLayoutContractBlockBytes {
		t.Fatalf("encoded ColumnPartLayoutContractBlock len=%d want %d (0 bytes growth)", len(blkEnc.bytes()), columnPartLayoutContractBlockBytes)
	}

	part, dicts := buildWideMetadataTestPart(t, 8, 512, 64)
	for _, tc := range []struct {
		name string
		opts ColumnPartImageOptions
	}{
		{
			name: "v4_uncompressed",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				EnableLayoutContractV4:    true,
			},
		},
		{
			name: "v4_zstd",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionCompression:        CompressionZSTD,
				EnableLayoutContractV4:    true,
			},
		},
		{
			name: "v4_autocodec",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionAutoCodec:          true,
				SectionAutoCodecOptions:   AutoCodecOptions{Profile: AutoCodecBalanced},
				EnableLayoutContractV4:    true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			img, err := BuildColumnPartImage(part, tc.opts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}

			// Prepare + Finalize bit-exact parity (both same PartID and reassigned PartID).
			prep, err := PrepareColumnPartImage(part, tc.opts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage: %v", err)
			}
			sameFinal, err := prep.Finalize(part.Descriptor.PartID)
			if err != nil {
				t.Fatalf("Finalize(same): %v", err)
			}
			if !bytes.Equal(img.Bytes, sameFinal.Bytes) {
				t.Fatalf("Finalize(same) differs from BuildColumnPartImage")
			}

			// Reassign PartID in Prepare+Finalize and verify against direct Build with that PartID.
			rePart, reDicts := buildWideMetadataTestPart(t, 8, 512, 64)
			reOpts := tc.opts
			reOpts.Dictionaries = reDicts
			rePrep, err := PrepareColumnPartImage(rePart, reOpts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage(re): %v", err)
			}
			reFinal, err := rePrep.Finalize(9999)
			if err != nil {
				t.Fatalf("Finalize(9999): %v", err)
			}
			if _, err := CertifyColumnPartLayoutContractFromImage(reFinal); err != nil {
				t.Fatalf("CertifyColumnPartLayoutContractFromImage(9999): %v", err)
			}
			if reFinal.PartID != 9999 {
				t.Fatalf("reFinal.PartID=%d want 9999", reFinal.PartID)
			}

			// Full certification & decode.
			cert, err := CertifyColumnPartLayoutContractFromImage(img)
			if err != nil {
				t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
			}
			contract := cert.Contract
			if contract.Version != ColumnPartLayoutContractVersionV4 {
				t.Fatalf("contract.Version=%d want %d", contract.Version, ColumnPartLayoutContractVersionV4)
			}
			if !contract.HasColumnStats() || !contract.HasDictLengths() {
				t.Fatalf("expected HasColumnStats=true and HasDictLengths=true")
			}

			// Verify ColumnStats section matches image bytes & CRC32C.
			statsSec, ok, err := img.ColumnStatsSection()
			if err != nil || !ok {
				t.Fatalf("ColumnStatsSection ok=%v err=%v", ok, err)
			}
			wantStatsCRC := crc.Checksum(img.sectionBytes(statsSec))
			if contract.ColumnStats.Offset != statsSec.Offset || contract.ColumnStats.Length != statsSec.Length || contract.ColumnStats.Checksum != wantStatsCRC {
				t.Fatalf("ColumnStats contract=%+v want off=%d len=%d crc=%08x", contract.ColumnStats, statsSec.Offset, statsSec.Length, wantStatsCRC)
			}

			// Verify DictLengths + DictLengthsIndex match image bytes & CRC32C.
			dlenSec, ok, err := img.DictLengthsSection()
			if err != nil || !ok {
				t.Fatalf("DictLengthsSection ok=%v err=%v", ok, err)
			}
			dlenRaw := img.sectionBytes(dlenSec)
			dlenIdx, err := ParseDictLengthsIndex(dlenRaw)
			if err != nil {
				t.Fatalf("ParseDictLengthsIndex: %v", err)
			}
			if contract.DictLengths.Offset != dlenSec.Offset || contract.DictLengths.Length != dlenSec.Length || contract.DictLengths.Checksum != crc.Checksum(dlenRaw) {
				t.Fatalf("DictLengths mismatch: contract=%+v", contract.DictLengths)
			}
			if contract.DictLengthsIndex.Offset != dlenSec.Offset || contract.DictLengthsIndex.Length != int(dlenIdx.TableBytes) || contract.DictLengthsIndex.Checksum != crc.Checksum(dlenRaw[:dlenIdx.TableBytes]) {
				t.Fatalf("DictLengthsIndex mismatch: contract=%+v tableBytes=%d", contract.DictLengthsIndex, dlenIdx.TableBytes)
			}

			// Verify ParseColumnPartLayoutContractFast parity with DecodeColumnPartLayoutContract.
			lcSec, err := img.LayoutContractSection()
			if err != nil {
				t.Fatalf("LayoutContractSection: %v", err)
			}
			lcRaw, err := DecompressColumnPartLayoutContractSection(lcSec, img.sectionBytes(lcSec))
			if err != nil {
				t.Fatalf("DecompressColumnPartLayoutContractSection: %v", err)
			}
			fast, err := ParseColumnPartLayoutContractFast(lcRaw)
			if err != nil {
				t.Fatalf("ParseColumnPartLayoutContractFast: %v", err)
			}
			if fast.Version != contract.Version ||
				fast.PartID != contract.PartID ||
				fast.Rows != contract.Rows ||
				fast.ImageVersion != contract.ImageVersion ||
				fast.ManifestBytes != contract.ManifestBytes ||
				fast.Descriptor != contract.Descriptor ||
				fast.DictionaryIndexHeader != contract.DictionaryIndexHeader ||
				!fast.HasColumnStats || fast.ColumnStats != contract.ColumnStats ||
				!fast.HasDictLengths || fast.DictLengths != contract.DictLengths ||
				fast.DictLengthsIndex != contract.DictLengthsIndex ||
				len(fast.Columns) != len(contract.Columns) {
				t.Fatalf("fast parity mismatch: fast=%+v", fast)
			}

			// Verify every column's per-block (Offset, Length, PayloadCRC32) in BOTH full and fast parse!
			for _, col := range contract.Columns {
				fastCol, ok := fast.Columns[col.Name]
				if !ok {
					t.Fatalf("fast missing column %s", col.Name)
				}
				if !fastCol.HasBlockCRC32() || fastCol.BlockCount != len(col.Blocks) {
					t.Fatalf("fast col %s hasBlockCRC32=%v blocks=%d want %d", col.Name, fastCol.HasBlockCRC32(), fastCol.BlockCount, len(col.Blocks))
				}
				fastBlocks, ok := fast.ColumnBlocks(col.Name)
				if !ok || len(fastBlocks) != len(col.Blocks) {
					t.Fatalf("ColumnBlocks(%s) len=%d want %d", col.Name, len(fastBlocks), len(col.Blocks))
				}
				for bi, blk := range col.Blocks {
					wantCRC := crc.Checksum(img.Bytes[blk.PayloadOffset : blk.PayloadOffset+blk.PayloadLength])
					if blk.PayloadCRC32 != wantCRC {
						t.Fatalf("col %s block %d PayloadCRC32=%08x want %08x", col.Name, bi, blk.PayloadCRC32, wantCRC)
					}
					br, ok := fast.ColumnBlockRange(col.Name, bi)
					if !ok {
						t.Fatalf("ColumnBlockRange(%s, %d) not found", col.Name, bi)
					}
					if br.Offset != uint64(blk.PayloadOffset) || br.Length != uint32(blk.PayloadLength) || br.PayloadCRC32 != wantCRC || br != fastBlocks[bi] {
						t.Fatalf("fast block range %s[%d]=%+v want off=%d len=%d crc=%08x", col.Name, bi, br, blk.PayloadOffset, blk.PayloadLength, wantCRC)
					}
				}
			}
		})
	}
}

func TestLayoutContractV4CorruptionFailsClosed(t *testing.T) {
	part, dicts := buildWideMetadataTestPart(t, 4, 256, 64)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		PerColumnDictionaryBlocks: true,
		EnableLayoutContractV4:    true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	// 1. Tamper column_stats byte -> fails ColumnStats CRC32 check.
	statsSec, ok, err := img.ColumnStatsSection()
	if err != nil || !ok {
		t.Fatalf("ColumnStatsSection: %v", err)
	}
	corruptStats := cloneColumnPartImageBytes(img)
	corruptStats.Bytes[statsSec.Offset+statsSec.Length/2] ^= 0xff
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptStats); err == nil || !strings.Contains(err.Error(), "column_stats") {
		t.Fatalf("corrupt column_stats err=%v want column_stats checksum failure", err)
	}

	// 2. Tamper part_dict_lengths index header byte -> fails DictLengths / DictLengthsIndex check.
	dlenSec, ok, err := img.DictLengthsSection()
	if err != nil || !ok {
		t.Fatalf("DictLengthsSection: %v", err)
	}
	corruptDlenIdx := cloneColumnPartImageBytes(img)
	corruptDlenIdx.Bytes[dlenSec.Offset+dictLengthsHeaderBytes+4] ^= 0x01
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptDlenIdx); err == nil || !strings.Contains(err.Error(), "dict_lengths") {
		t.Fatalf("corrupt dict_lengths index err=%v want dict_lengths failure", err)
	}

	// 3. Tamper part_dict_lengths payload byte -> fails DictLengths CRC32 check.
	corruptDlenPayload := cloneColumnPartImageBytes(img)
	corruptDlenPayload.Bytes[dlenSec.Offset+dlenSec.Length-1] ^= 0xff
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptDlenPayload); err == nil || !strings.Contains(err.Error(), "dict_lengths") {
		t.Fatalf("corrupt dict_lengths payload err=%v want dict_lengths failure", err)
	}

	// 4. Tamper per-block PayloadCRC32 in layout contract while leaving section checksum intact!
	corruptBlockCRC := cloneColumnPartImageBytes(img)
	lcSec, err := corruptBlockCRC.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	// Flip 1 bit of the last block's PayloadCRC32 slot (offset 36 inside the last 88-byte block).
	lastBlockStart := lcSec.Offset + lcSec.Length - columnPartLayoutContractBlockBytes
	corruptBlockCRC.Bytes[lastBlockStart+36] ^= 0x01
	if _, err := CertifyColumnPartLayoutContractFromImage(corruptBlockCRC); err == nil || !strings.Contains(err.Error(), "payload checksum") {
		t.Fatalf("corrupt block PayloadCRC32 err=%v want payload checksum failure", err)
	}

	// 5. Verify v3 contract with non-zero reserved u32 in block STILL fails closed in both Decode and Fast parse!
	v3Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		PerColumnDictionaryBlocks: true,
		EnableLayoutContractV4:    false,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v3): %v", err)
	}
	v3LCSec, err := v3Img.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection(v3): %v", err)
	}
	v3Raw := append([]byte(nil), v3Img.sectionBytes(v3LCSec)...)
	if fastV3, err := ParseColumnPartLayoutContractFast(v3Raw); err != nil {
		t.Fatalf("ParseColumnPartLayoutContractFast(v3): %v", err)
	} else if fastV3.Version != ColumnPartLayoutContractVersion || fastV3.HasColumnStats || fastV3.HasDictLengths {
		t.Fatalf("unexpected v3 fast result: %+v", fastV3)
	}
	v3BadBlock := append([]byte(nil), v3Raw...)
	v3BadBlock[len(v3BadBlock)-columnPartLayoutContractBlockBytes+36] = 1
	if _, err := DecodeColumnPartLayoutContract(v3BadBlock); err == nil {
		t.Fatalf("expected DecodeColumnPartLayoutContract to reject non-zero v3 block reserved")
	}
	if _, err := ParseColumnPartLayoutContractFast(v3BadBlock); err == nil {
		t.Fatalf("expected ParseColumnPartLayoutContractFast to reject non-zero v3 block reserved")
	}
}

func TestLayoutContractV4NoStatsNoDictsAndOffsetsList(t *testing.T) {
	// Part with StatsDisabled + bytes column (offsets-list) + no dictionaries.
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
			{Name: "payload", Type: ColumnTypeBytes, Encoding: EncodingRawBytesOffsets},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 8},
	}
	part, err := BuildColumnPart(55, opts, Batch{
		Rows:    4,
		Columns: map[string][]int64{"id": {1, 2, 3, 4}},
		BytesColumns: map[string]RawBytesOffsets{
			"payload": {Rows: 4, Offsets: []uint64{0, 1, 3, 3, 6}, Values: []byte("abbccc")},
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes:     map[string]string{"id": "int64", "payload": "bytes"},
		EnableLayoutContractV4: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	cert, err := CertifyColumnPartLayoutContractFromImage(img)
	if err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
	}
	if cert.Contract.HasColumnStats() || cert.Contract.HasDictLengths() {
		t.Fatalf("expected no stats/dict_lengths, got stats=%v dlen=%v", cert.Contract.HasColumnStats(), cert.Contract.HasDictLengths())
	}
	payloadCol, ok := cert.Contract.Column("payload")
	if !ok {
		t.Fatalf("missing payload column")
	}
	for i, blk := range payloadCol.Blocks {
		if blk.PayloadCRC32 != 0 {
			t.Fatalf("offsets-list block %d expected PayloadCRC32=0 got %08x", i, blk.PayloadCRC32)
		}
	}
	lcSec, err := img.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	fast, err := ParseColumnPartLayoutContractFast(img.sectionBytes(lcSec))
	if err != nil {
		t.Fatalf("ParseColumnPartLayoutContractFast: %v", err)
	}
	if fast.Columns["payload"].HasBlockCRC32() {
		t.Fatalf("offsets-list fast column should report HasBlockCRC32=false")
	}
	if !fast.Columns["id"].HasBlockCRC32() {
		t.Fatalf("scalar id fast column should report HasBlockCRC32=true")
	}
}

func TestLayoutContractV4RejectsTruncatedTableOnlyDLEN(t *testing.T) {
	part, dicts := buildWideMetadataTestPart(t, 2, 128, 64)
	opts := ColumnPartImageOptions{
		Dictionaries:              dicts,
		PerColumnDictionaryBlocks: true,
		EnableLayoutContractV4:    true,
	}
	img, err := BuildColumnPartImage(part, opts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	dlenSec, ok, err := img.DictLengthsSection()
	if err != nil || !ok {
		t.Fatalf("DictLengthsSection ok=%v err=%v", ok, err)
	}
	dlenRaw := img.sectionBytes(dlenSec)
	idx, err := ParseDictLengthsIndexFull(dlenRaw)
	if err != nil {
		t.Fatalf("ParseDictLengthsIndexFull: %v", err)
	}
	if int(idx.TableBytes) >= len(dlenRaw) {
		t.Fatalf("test fixture expected non-empty DLEN payload, got table=%d total=%d", idx.TableBytes, len(dlenRaw))
	}
	tableOnly := append([]byte(nil), dlenRaw[:idx.TableBytes]...)

	// 1. Contract encoding MUST reject a truncated table-only DLEN section with declared payloads.
	builder := columnPartImageBuilder{part: part, opts: opts, sectionAlignment: columnPartImageSectionAlignment}
	if err := builder.encodeSections(); err != nil {
		t.Fatalf("encodeSections: %v", err)
	}
	replaced := false
	for i := range builder.sections {
		if builder.sections[i].section.Kind == ColumnPartImageSectionDictLengths {
			builder.sections[i].data = tableOnly
			builder.sections[i].section.Length = len(tableOnly)
			builder.sections[i].section.RawBytes = len(tableOnly)
			replaced = true
			break
		}
	}
	if !replaced {
		t.Fatalf("builder missing part_dict_lengths section")
	}
	if _, err := encodeColumnPartLayoutContract(part, opts, builder.sections, img.ManifestBytes); err == nil {
		t.Fatalf("expected encodeColumnPartLayoutContract to reject truncated table-only DLEN")
	}

	// 2. Certification MUST reject an image whose part_dict_lengths section is truncated to tableOnly
	// even if the layout contract's DictLengths/DictLengthsIndex lengths and CRCs match tableOnly!
	lcSec, err := img.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	contract, err := DecodeColumnPartLayoutContractImageSection(lcSec, img.sectionBytes(lcSec))
	if err != nil {
		t.Fatalf("DecodeColumnPartLayoutContractImageSection: %v", err)
	}
	contract.DictLengths.Length = len(tableOnly)
	contract.DictLengths.Checksum = crc.Checksum(tableOnly)
	contract.DictLengthsIndex.Length = len(tableOnly)
	contract.DictLengthsIndex.Checksum = crc.Checksum(tableOnly)

	// Re-encode contract with tampered tableOnly DictLengths metadata.
	var enc columnPartImageEncoder
	enc.u16(contract.Version)
	enc.u16(0)
	enc.u64(contract.PartID)
	enc.i64(int64(contract.Rows))
	enc.u16(contract.ImageVersion)
	enc.u16(0)
	enc.i64(int64(contract.ManifestBytes))
	encodeColumnPartLayoutContractSection(&enc, contract.Descriptor)
	encodeColumnPartLayoutContractSection(&enc, contract.DictionaryIndexHeader)
	enc.u32(uint32(len(contract.AuxDictionaries)))
	for _, aux := range contract.AuxDictionaries {
		enc.str(aux.Name)
		encodeColumnPartLayoutContractSection(&enc, aux.Section)
	}
	encodeColumnPartLayoutContractSection(&enc, contract.ColumnStats)
	encodeColumnPartLayoutContractSection(&enc, contract.DictLengths)
	encodeColumnPartLayoutContractSection(&enc, contract.DictLengthsIndex)
	enc.u32(uint32(len(contract.Columns)))
	for _, col := range contract.Columns {
		if err := encodeColumnPartLayoutContractColumnWithVersion(&enc, col, contract.Version); err != nil {
			t.Fatalf("encode column %s: %v", col.Name, err)
		}
	}
	rewrittenContract := enc.bytes()

	badImg := cloneColumnPartImageBytes(img)
	for i := range badImg.Sections {
		if badImg.Sections[i].Kind == ColumnPartImageSectionDictLengths {
			badImg.Sections[i].Length = len(tableOnly)
			badImg.Sections[i].RawBytes = len(tableOnly)
		}
		if badImg.Sections[i].Kind == ColumnPartImageSectionLayoutContract {
			badImg.Sections[i].Length = len(rewrittenContract)
			badImg.Sections[i].RawBytes = len(rewrittenContract)
		}
	}
	descSec, err := badImg.singleSection(ColumnPartImageSectionDescriptor)
	if err != nil {
		t.Fatalf("descriptor section: %v", err)
	}
	descRaw := badImg.sectionBytes(descSec)
	desc, cols, err := DecodeColumnPartDescriptorImageSection(descSec, descRaw)
	if err != nil {
		t.Fatalf("DecodeColumnPartDescriptorImageSection: %v", err)
	}
	if _, err := CertifyColumnPartLayoutContract(badImg, desc, cols, descRaw, rewrittenContract); err == nil {
		t.Fatalf("expected CertifyColumnPartLayoutContract to reject truncated table-only DLEN")
	}
}
