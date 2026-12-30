package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"unicode/utf8"

	"treedb.dev/internal/crc"
)

func buildDictLengthsTestPart(t *testing.T, colNames []string, rows int) *ColumnPart {
	t.Helper()
	cols := make([]ColumnDefinition, 0, len(colNames)+1)
	cols = append(cols, ColumnDefinition{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64})
	batchCols := make(map[string][]int64, len(colNames)+1)
	ids := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
	}
	batchCols["id"] = ids
	for _, name := range colNames {
		cols = append(cols, ColumnDefinition{
			Name:     name,
			Type:     ColumnTypeLowCardinalityCode,
			Encoding: EncodingLowCardinalityUint32,
		})
		vals := make([]int64, rows)
		batchCols[name] = vals
	}
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           cols,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 128},
	}
	part, err := BuildColumnPart(42, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	return part
}

func denseDictFromSlice(vals []string) map[string]int64 {
	m := make(map[string]int64, len(vals))
	for i, s := range vals {
		m[s] = int64(i)
	}
	return m
}

func TestDictLengthsV1RoundTripAllVariants(t *testing.T) {
	asciiWithEmpty := []string{"", "a", "https://example.com/index.html", "hello-world", strings.Repeat("x", 300)}
	asciiNoEmpty := []string{"alpha", "beta", "gamma", "delta"}
	utf8Multi := []string{
		"",
		"ascii-only",
		"привет мир",            // Cyrillic (2 bytes/rune)
		"東京タワー",                 // CJK (3 bytes/rune)
		"🚀🔥✨",                   // Emoji (4 bytes/rune)
		"mix-café-日本語-🎉",        // Mixed 1/2/3/4 bytes/rune
		strings.Repeat("é", 400), // >255 runes, >255 bytes
	}
	constRuneVarByte := []string{"aa", "éé", "漢漢", "🚀a"} // all 2 runes, byte lengths 2, 4, 6, 5
	constBoth := []string{"abc", "def", "ghi", "jkl"}
	singleEmpty := []string{""}
	singleNonEmpty := []string{"solo"}
	emptyDict := []string{}
	invalidUTF8 := []string{
		"",
		"valid-ascii",
		"café",
		"\xff",
		"\xfe\x80\x81",
		"prefix\x80\xffsuffix",
	}
	// Large dictionary (>10k entries) exercising compression and U16/U32 widths.
	largeVals := make([]string, 12000)
	largeVals[0] = ""
	for i := 1; i < len(largeVals)-1; i++ {
		if i%17 == 0 {
			largeVals[i] = fmt.Sprintf("https://example.org/путь/%05d?k=%s", i, strings.Repeat("a", i%40))
		} else {
			largeVals[i] = fmt.Sprintf("https://example.com/path/%05d/%s", i, strings.Repeat("z", i%60))
		}
	}
	// One very long string to force U32 rune width (>65535).
	largeVals[len(largeVals)-1] = strings.Repeat("L", 70000)

	allDicts := map[string][]string{
		"ascii_empty":       asciiWithEmpty,
		"ascii_no_empty":    asciiNoEmpty,
		"utf8_multi":        utf8Multi,
		"const_rune_vbyte":  constRuneVarByte,
		"const_both":        constBoth,
		"single_empty":      singleEmpty,
		"single_non_empty":  singleNonEmpty,
		"empty_dict":        emptyDict,
		"invalid_utf8":      invalidUTF8,
		"large_u32_mixed":   largeVals,
	}

	colNames := make([]string, 0, len(allDicts))
	dicts := make(map[string]map[string]int64, len(allDicts))
	for name, vals := range allDicts {
		colNames = append(colNames, name)
		dicts[name] = denseDictFromSlice(vals)
	}

	estBytes, err := EstimateDictLengthsSectionBytes(dicts)
	if err != nil {
		t.Fatalf("EstimateDictLengthsSectionBytes: %v", err)
	}
	if estBytes <= 0 {
		t.Fatalf("EstimateDictLengthsSectionBytes=%d want > 0", estBytes)
	}

	optionCases := []struct {
		name string
		opts ColumnPartImageOptions
	}{
		{
			name: "none",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
			},
		},
		{
			name: "zstd",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionCompression:        CompressionZSTD,
			},
		},
		{
			name: "minlz",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionCompression:        CompressionMinLZ,
			},
		},
		{
			name: "lz4",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionCompression:        CompressionLZ4,
			},
		},
		{
			name: "snappy",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionCompression:        CompressionSnappy,
			},
		},
		{
			name: "autocodec",
			opts: ColumnPartImageOptions{
				Dictionaries:              dicts,
				PerColumnDictionaryBlocks: true,
				SectionAutoCodec:          true,
				SectionAutoCodecOptions:   AutoCodecOptions{Profile: AutoCodecBalanced},
			},
		},
	}

	for _, tc := range optionCases {
		t.Run(tc.name, func(t *testing.T) {
			part := buildDictLengthsTestPart(t, colNames, 128)
			img, err := BuildColumnPartImage(part, tc.opts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}

			// Verify PrepareColumnPartImage + Finalize bit-exact parity.
			prep, err := PrepareColumnPartImage(part, tc.opts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage: %v", err)
			}
			finalImg, err := prep.Finalize(part.Descriptor.PartID)
			if err != nil {
				t.Fatalf("Finalize: %v", err)
			}
			if !bytes.Equal(img.Bytes, finalImg.Bytes) {
				t.Fatalf("Prepare+Finalize bytes differ from BuildColumnPartImage (len %d vs %d)", len(finalImg.Bytes), len(img.Bytes))
			}

			// Verify section placement: LayoutContract < DictLengths < Dictionaries.
			lcSec, err := img.LayoutContractSection()
			if err != nil {
				t.Fatalf("LayoutContractSection: %v", err)
			}
			dlenSec, ok, err := img.DictLengthsSection()
			if err != nil || !ok {
				t.Fatalf("DictLengthsSection ok=%v err=%v", ok, err)
			}
			dictSec := mustValidationSection(t, img, ColumnPartImageSectionDictionaries)
			if lcSec.Offset >= dlenSec.Offset || dlenSec.Offset >= dictSec.Offset {
				t.Fatalf("expected layout_contract(%d) < part_dict_lengths(%d) < part_dictionaries(%d)", lcSec.Offset, dlenSec.Offset, dictSec.Offset)
			}
			if dlenSec.Compression != CompressionNone {
				t.Fatalf("outer part_dict_lengths compression=%s want none", dlenSec.Compression)
			}
			if tc.name == "none" && int64(dlenSec.Length) > estBytes {
				t.Fatalf("uncompressed DLEN len=%d exceeds EstimateDictLengthsSectionBytes=%d", dlenSec.Length, estBytes)
			}

			dlenRaw := img.sectionBytes(dlenSec)
			idx, err := ParseDictLengthsIndex(dlenRaw)
			if err != nil {
				t.Fatalf("ParseDictLengthsIndex(full): %v", err)
			}
			// Cold range-read: parse ONLY the index header prefix (TableBytes).
			idxOnly, err := ParseDictLengthsIndex(dlenRaw[:idx.TableBytes])
			if err != nil {
				t.Fatalf("ParseDictLengthsIndex(prefix): %v", err)
			}
			if len(idxOnly.Columns) != len(allDicts) {
				t.Fatalf("index columns=%d want %d", len(idxOnly.Columns), len(allDicts))
			}

			// Verify large_u32_mixed compressed when compression is enabled.
			if tc.name != "none" {
				largeMeta, found := idx.Column("large_u32_mixed")
				if !found {
					t.Fatalf("missing large_u32_mixed in DLEN index")
				}
				if largeMeta.Codec == CompressionNone || largeMeta.PayloadLen >= largeMeta.RawBytes {
					t.Fatalf("expected large_u32_mixed compressed, got codec=%s stored=%d raw=%d", largeMeta.Codec, largeMeta.PayloadLen, largeMeta.RawBytes)
				}
			}

			// Verify constant columns store 0 payload bytes.
			for _, constCol := range []string{"const_both", "single_empty", "single_non_empty", "empty_dict"} {
				m, found := idx.Column(constCol)
				if !found {
					t.Fatalf("missing %s in DLEN index", constCol)
				}
				if m.PayloadLen != 0 || m.RawBytes != 0 || m.PayloadCRC32 != 0 {
					t.Fatalf("constant column %s expected 0 payload bytes, got len=%d raw=%d crc=%08x", constCol, m.PayloadLen, m.RawBytes, m.PayloadCRC32)
				}
			}

			// Verify every column via BOTH full DecodeDictLengthsColumn and cold range-read DecodeDictLengthsColumnPayload.
			for name, wantVals := range allDicts {
				got, err := DecodeDictLengthsColumn(dlenRaw, name)
				if err != nil {
					t.Fatalf("DecodeDictLengthsColumn(%s): %v", name, err)
				}
				meta, ok := idxOnly.Column(name)
				if !ok {
					t.Fatalf("idxOnly missing %s", name)
				}
				start := meta.SectionPayloadOffset(idxOnly.TableBytes)
				var slice []byte
				if meta.PayloadLen > 0 {
					slice = dlenRaw[start : start+uint64(meta.PayloadLen)]
				}
				gotRange, err := DecodeDictLengthsColumnPayload(meta, slice)
				if err != nil {
					t.Fatalf("DecodeDictLengthsColumnPayload(%s): %v", name, err)
				}

				// Compare exact rune/byte lengths against ground truth.
				wantEmpty := int32(-1)
				wantAllASCII := true
				wantValidUTF8 := true
				for code, s := range wantVals {
					if s == "" {
						wantEmpty = int32(code)
					}
					for j := 0; j < len(s); j++ {
						if s[j] >= utf8.RuneSelf {
							wantAllASCII = false
							break
						}
					}
					if !utf8.ValidString(s) {
						wantValidUTF8 = false
					}
					wantR := uint32(utf8.RuneCountInString(s))
					wantB := uint32(len(s))
					if got.RuneLens[code] != wantR || got.ByteLens[code] != wantB {
						t.Fatalf("%s code=%d got (rune=%d,byte=%d) want (%d,%d)", name, code, got.RuneLens[code], got.ByteLens[code], wantR, wantB)
					}
					if gotRange.RuneLens[code] != wantR || gotRange.ByteLens[code] != wantB {
						t.Fatalf("%s (range) code=%d got (rune=%d,byte=%d) want (%d,%d)", name, code, gotRange.RuneLens[code], gotRange.ByteLens[code], wantR, wantB)
					}
				}
				if got.EmptyCode != wantEmpty || gotRange.EmptyCode != wantEmpty {
					t.Fatalf("%s emptyCode=(%d,%d) want %d", name, got.EmptyCode, gotRange.EmptyCode, wantEmpty)
				}
				if got.AllASCII != wantAllASCII || got.ValidUTF8 != wantValidUTF8 {
					t.Fatalf("%s flags=(ascii=%v,utf8=%v) want (%v,%v)", name, got.AllASCII, got.ValidUTF8, wantAllASCII, wantValidUTF8)
				}
				// AllASCII must alias ByteLens directly to RuneLens (0 extra allocation).
				if got.AllASCII && len(got.RuneLens) > 0 && &got.RuneLens[0] != &got.ByteLens[0] {
					t.Fatalf("%s AllASCII expected ByteLens to alias RuneLens", name)
				}
			}

			// Missing column returns ErrDictLengthsColumnNotFound.
			if _, err := DecodeDictLengthsColumn(dlenRaw, "does_not_exist"); !errors.Is(err, ErrDictLengthsColumnNotFound) {
				t.Fatalf("missing column err=%v want ErrDictLengthsColumnNotFound", err)
			}
		})
	}
}

func TestDictLengthsV1CorruptionFailsClosed(t *testing.T) {
	dicts := map[string]map[string]int64{
		"a_ascii": denseDictFromSlice([]string{"", "one", "three", "seven77"}),
		"b_utf8":  denseDictFromSlice([]string{"", "ascii", "привет", "🎉🚀"}),
		"c_bin":   denseDictFromSlice([]string{"\xff", "ab\xfe", "xyz"}),
	}
	part := buildDictLengthsTestPart(t, []string{"a_ascii", "b_utf8", "c_bin"}, 64)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:       dicts,
		SectionCompression: CompressionZSTD,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	dlenSec, ok, err := img.DictLengthsSection()
	if err != nil || !ok {
		t.Fatalf("DictLengthsSection ok=%v err=%v", ok, err)
	}
	valid := append([]byte(nil), img.sectionBytes(dlenSec)...)
	idx, err := ParseDictLengthsIndex(valid)
	if err != nil {
		t.Fatalf("ParseDictLengthsIndex: %v", err)
	}

	// 1. Truncated header.
	if _, err := ParseDictLengthsIndex(valid[:dictLengthsHeaderBytes-1]); err == nil {
		t.Fatalf("expected error on truncated header")
	}
	// 2. Bad magic.
	badMagic := append([]byte(nil), valid...)
	badMagic[0] ^= 0xff
	if _, err := ParseDictLengthsIndex(badMagic); err == nil {
		t.Fatalf("expected error on bad magic")
	}
	// 3. Unsupported version.
	badVer := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint16(badVer[4:6], 2)
	if _, err := ParseDictLengthsIndex(badVer); err == nil {
		t.Fatalf("expected error on bad version")
	}
	// 4. Non-zero header flags.
	badFlags := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint16(badFlags[6:8], 1)
	if _, err := ParseDictLengthsIndex(badFlags); err == nil {
		t.Fatalf("expected error on non-zero flags")
	}
	// 5. Out-of-bounds tableBytes.
	badTable := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(badTable[12:16], uint32(len(valid)+10))
	if _, err := ParseDictLengthsIndex(badTable); err == nil {
		t.Fatalf("expected error on out-of-bounds tableBytes")
	}
	// 6. Corrupted per-column payload byte -> CRC32 mismatch!
	for _, col := range []string{"a_ascii", "b_utf8", "c_bin"} {
		m, _ := idx.Column(col)
		corrupt := append([]byte(nil), valid...)
		pOff := int(m.SectionPayloadOffset(idx.TableBytes))
		corrupt[pOff] ^= 0x01
		if _, err := DecodeDictLengthsColumn(corrupt, col); err == nil || !strings.Contains(err.Error(), "crc32") {
			t.Fatalf("column %s corrupted payload err=%v want crc32 mismatch", col, err)
		}
	}
	// 7. Corrupted payload with recomputed CRC32 (trailing byte / corrupt diff / bounds mismatch).
	bMeta, _ := idx.Column("b_utf8")
	bStart := int(bMeta.SectionPayloadOffset(idx.TableBytes))
	bPayload := append([]byte(nil), valid[bStart:bStart+int(bMeta.PayloadLen)]...)
	if bMeta.Codec == CompressionNone {
		bPayloadWithTrail := append(append([]byte(nil), bPayload...), 0)
		badMeta := bMeta
		badMeta.PayloadLen = uint32(len(bPayloadWithTrail))
		badMeta.RawBytes = badMeta.PayloadLen
		badMeta.PayloadCRC32 = crc.Checksum(bPayloadWithTrail)
		if _, err := DecodeDictLengthsColumnPayload(badMeta, bPayloadWithTrail); err == nil {
			t.Fatalf("expected error on trailing payload bytes")
		}
	}
	// 8. Oversized compressed RawBytes fails closed before allocation.
	hugeMeta := bMeta
	hugeMeta.Codec = CompressionZSTD
	hugeMeta.RawBytes = uint32(maxCompressedImageSectionRawBytes + 1)
	if _, err := DecodeDictLengthsColumnPayload(hugeMeta, bPayload); err == nil {
		t.Fatalf("expected error on oversized compressed raw_bytes")
	}
	// 9. Unsorted column names rejected.
	badOrder := append([]byte(nil), valid...)
	// Swap first character of "a_ascii" -> "z_ascii" so order is "z_ascii", "b_utf8".
	nameOff := dictLengthsHeaderBytes + 2
	badOrder[nameOff] = 'z'
	if _, err := ParseDictLengthsIndex(badOrder); err == nil {
		t.Fatalf("expected error on unsorted column names")
	}
	// 10. Outer compressed part_dict_lengths rejected by validateImageSectionCompression.
	badSec := dlenSec
	badSec.Compression = CompressionZSTD
	if err := validateImageSectionCompression(badSec); err == nil {
		t.Fatalf("expected error on compressed outer part_dict_lengths section")
	}
}

func TestDictLengthsV1DecodedMemoryBudgetFailsClosed(t *testing.T) {
	// 1. Constant-length ASCII (1 array, 4 bytes/entry): 1 entry above 256 MiB budget must fail closed.
	hugeASCII := DictLengthsColumnMeta{
		ColumnName: "huge_ascii",
		EntryCount: uint32(maxDictLengthsDecodedBytes/4 + 1),
		Flags:      DictLengthsFlagAllASCII | DictLengthsFlagValidUTF8 | DictLengthsFlagConstantRuneLen | DictLengthsFlagConstantByteLen,
		Codec:      CompressionNone,
		EmptyCode:  -1,
		MinRuneLen: 5,
		MaxRuneLen: 5,
		MinByteLen: 5,
		MaxByteLen: 5,
	}
	if _, err := DecodeDictLengthsColumnPayload(hugeASCII, nil); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatalf("huge constant ASCII err=%v want decoded budget rejection", err)
	}

	// 2. Constant-length non-ASCII (2 arrays, 8 bytes/entry): above 256 MiB/8 must fail closed.
	hugeUTF8Const := DictLengthsColumnMeta{
		ColumnName: "huge_utf8_const",
		EntryCount: uint32(maxDictLengthsDecodedBytes/8 + 1),
		Flags:      DictLengthsFlagValidUTF8 | DictLengthsFlagConstantRuneLen | DictLengthsFlagConstantByteLen,
		Codec:      CompressionNone,
		EmptyCode:  -1,
		MinRuneLen: 2,
		MaxRuneLen: 2,
		MinByteLen: 4,
		MaxByteLen: 4,
	}
	if _, err := DecodeDictLengthsColumnPayload(hugeUTF8Const, nil); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatalf("huge constant UTF-8 err=%v want decoded budget rejection", err)
	}

	// 3. Variable-length UTF-8 (2 arrays, 8 bytes/entry): above 256 MiB/8 must fail closed before decompression/allocation.
	hugeUTF8Var := DictLengthsColumnMeta{
		ColumnName:   "huge_utf8_var",
		EntryCount:   uint32(maxDictLengthsDecodedBytes/8 + 1),
		Flags:        DictLengthsFlagValidUTF8 | DictLengthsFlagHasByteDiff,
		Codec:        CompressionZSTD,
		EmptyCode:    -1,
		MinRuneLen:   1,
		MaxRuneLen:   10,
		MinByteLen:   1,
		MaxByteLen:   20,
		PayloadLen:   16,
		RawBytes:     64,
		PayloadCRC32: 0x12345678,
	}
	if _, err := DecodeDictLengthsColumnPayload(hugeUTF8Var, make([]byte, 16)); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatalf("huge variable UTF-8 err=%v want decoded budget rejection", err)
	}
}

func TestDictLengthsV1EmptyCodeConsistencyFailsClosed(t *testing.T) {
	// 1. EmptyCode == -1 with MinByteLen == 0 & MinRuneLen == 0 must fail closed.
	badNoEmptyCode := DictLengthsColumnMeta{
		ColumnName: "bad_no_empty",
		EntryCount: 3,
		Flags:      DictLengthsFlagAllASCII | DictLengthsFlagValidUTF8,
		Codec:      CompressionNone,
		EmptyCode:  -1,
		MinRuneLen: 0,
		MaxRuneLen: 5,
		MinByteLen: 0,
		MaxByteLen: 5,
		PayloadLen: 4,
		RawBytes:   4,
	}
	if err := validateDictLengthsColumnMeta(badNoEmptyCode); err == nil || !strings.Contains(err.Error(), "empty_code") {
		t.Fatalf("EmptyCode=-1 with min=0 err=%v want empty_code rejection", err)
	}

	// 2. Constant-zero length with EntryCount > 1 must fail closed (at most one "" per dictionary).
	badMultiZero := DictLengthsColumnMeta{
		ColumnName: "bad_multi_zero",
		EntryCount: 2,
		Flags:      DictLengthsFlagAllASCII | DictLengthsFlagValidUTF8 | DictLengthsFlagConstantRuneLen | DictLengthsFlagConstantByteLen,
		Codec:      CompressionNone,
		EmptyCode:  0,
		MinRuneLen: 0,
		MaxRuneLen: 0,
		MinByteLen: 0,
		MaxByteLen: 0,
	}
	if err := validateDictLengthsColumnMeta(badMultiZero); err == nil || !strings.Contains(err.Error(), "entry_count=1") {
		t.Fatalf("constant-zero with EntryCount=2 err=%v want entry_count=1 rejection", err)
	}

	// 3. Single constant-zero entry with EmptyCode == 0 is valid.
	validSingleZero := badMultiZero
	validSingleZero.EntryCount = 1
	if err := validateDictLengthsColumnMeta(validSingleZero); err != nil {
		t.Fatalf("valid single constant-zero err=%v", err)
	}
	if _, err := DecodeDictLengthsColumnPayload(validSingleZero, nil); err != nil {
		t.Fatalf("decode valid single constant-zero err=%v", err)
	}

	// 4. Mismatched zero minima (MinRuneLen=1, MinByteLen=0) fails closed.
	badHalfZero := DictLengthsColumnMeta{
		ColumnName: "bad_half_zero",
		EntryCount: 2,
		Flags:      DictLengthsFlagValidUTF8 | DictLengthsFlagHasByteDiff,
		Codec:      CompressionNone,
		EmptyCode:  0,
		MinRuneLen: 1,
		MaxRuneLen: 2,
		MinByteLen: 0,
		MaxByteLen: 4,
		PayloadLen: 4,
		RawBytes:   4,
	}
	if err := validateDictLengthsColumnMeta(badHalfZero); err == nil {
		t.Fatalf("expected error on mismatched MinRuneLen=1 MinByteLen=0")
	}
}

func TestDictLengthsV1FullSectionRejectsTruncatedTableOnly(t *testing.T) {
	dicts := map[string]map[string]int64{
		"a_var": denseDictFromSlice([]string{"", "one", "three"}),
	}
	part := buildDictLengthsTestPart(t, []string{"a_var"}, 16)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{Dictionaries: dicts})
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
		t.Fatalf("ParseDictLengthsIndexFull(full): %v", err)
	}
	tableOnly := dlenRaw[:idx.TableBytes]
	// Index-only prefix parsing succeeds for cold range readers.
	if _, err := ParseDictLengthsIndex(tableOnly); err != nil {
		t.Fatalf("ParseDictLengthsIndex(tableOnly): %v", err)
	}
	// Full-section parsing and DecodeDictLengthsColumn MUST reject truncated table-only input.
	if _, err := ParseDictLengthsIndexFull(tableOnly); err == nil {
		t.Fatalf("expected ParseDictLengthsIndexFull to reject truncated table-only DLEN")
	}
	if _, err := DecodeDictLengthsColumn(tableOnly, "a_var"); err == nil {
		t.Fatalf("expected DecodeDictLengthsColumn to reject truncated table-only DLEN")
	}

	// Constant-only DLEN (0 declared payload bytes) passes ParseDictLengthsIndexFull cleanly.
	constDicts := map[string]map[string]int64{
		"c_only": denseDictFromSlice([]string{"aaa", "bbb"}),
	}
	cPart := buildDictLengthsTestPart(t, []string{"c_only"}, 16)
	cImg, err := BuildColumnPartImage(cPart, ColumnPartImageOptions{Dictionaries: constDicts})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(const): %v", err)
	}
	cSec, ok, err := cImg.DictLengthsSection()
	if err != nil || !ok {
		t.Fatalf("DictLengthsSection(const) ok=%v err=%v", ok, err)
	}
	if _, err := ParseDictLengthsIndexFull(cImg.sectionBytes(cSec)); err != nil {
		t.Fatalf("ParseDictLengthsIndexFull(const): %v", err)
	}
}

func TestDictLengthsV1SkipsOver64KiBNameAndEstimatorZeroAlloc(t *testing.T) {
	longName := strings.Repeat("k", math.MaxUint16+1)
	dicts := map[string]map[string]int64{
		"ok_col": denseDictFromSlice([]string{"", "alpha", "beta"}),
		longName: denseDictFromSlice([]string{"x", "yy"}),
	}
	est, err := EstimateDictLengthsSectionBytes(dicts)
	if err != nil {
		t.Fatalf("EstimateDictLengthsSectionBytes: %v", err)
	}
	const rows = 16
	ids := make([]int64, rows)
	codes := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
		codes[r] = int64(r % 3)
	}
	part, err := BuildColumnPart(42, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: "ok_col", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 128},
	}, Batch{Rows: rows, Columns: map[string][]int64{"id": ids, "ok_col": codes}})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{Dictionaries: dicts})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	// DICT retains both columns including the >65,535-byte name.
	decodedDicts, err := img.Dictionaries()
	if err != nil {
		t.Fatalf("img.Dictionaries: %v", err)
	}
	if len(decodedDicts[longName]) != 2 || len(decodedDicts["ok_col"]) != 3 {
		t.Fatalf("expected DICT to retain longName(2) and ok_col(3), got long=%d ok=%d",
			len(decodedDicts[longName]), len(decodedDicts["ok_col"]))
	}
	// DLEN skips longName while keeping ok_col intact and bounded by estimate.
	dlenSec, ok, err := img.DictLengthsSection()
	if err != nil || !ok {
		t.Fatalf("DictLengthsSection ok=%v err=%v", ok, err)
	}
	dlenRaw := img.sectionBytes(dlenSec)
	if int64(len(dlenRaw)) > est {
		t.Fatalf("actual DLEN len=%d exceeds estimate=%d", len(dlenRaw), est)
	}
	idx, err := ParseDictLengthsIndexFull(dlenRaw)
	if err != nil {
		t.Fatalf("ParseDictLengthsIndexFull: %v", err)
	}
	if _, found := idx.Column(longName); found {
		t.Fatalf("expected >65,535-byte name skipped from DLEN")
	}
	if got, err := DecodeDictLengthsColumn(dlenRaw, "ok_col"); err != nil || got.EntryCount != 3 || got.EmptyCode != 0 {
		t.Fatalf("DecodeDictLengthsColumn(ok_col) got=%+v err=%v", got, err)
	}
	// Only >65,535-byte names -> DLEN omitted and estimate is 0.
	onlyLong := map[string]map[string]int64{longName: denseDictFromSlice([]string{"a", "b"})}
	if estOnlyLong, err := EstimateDictLengthsSectionBytes(onlyLong); err != nil || estOnlyLong != 0 {
		t.Fatalf("EstimateDictLengthsSectionBytes(onlyLong) = (%d, %v), want (0, nil)", estOnlyLong, err)
	}
	// Estimator must perform zero heap allocations.
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := EstimateDictLengthsSectionBytes(dicts); err != nil {
			t.Fatalf("EstimateDictLengthsSectionBytes: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("EstimateDictLengthsSectionBytes allocs/run=%v want 0", allocs)
	}
}
