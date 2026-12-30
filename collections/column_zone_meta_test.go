package collections

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func buildTestStringDictPartImage(
	t *testing.T,
	dicts map[string]map[string]int64,
	comp typedcolumn.Compression,
) typedcolumn.ColumnPartImage {
	t.Helper()
	const rows = 8
	defs := make([]typedcolumn.ColumnDefinition, 0, len(dicts)+1)
	defs = append(defs, typedcolumn.ColumnDefinition{
		Name: "id",
		Type: typedcolumn.ColumnTypeInt64,
	})
	rowCols := make(map[string][]int64, len(dicts)+1)
	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	rowCols["id"] = ids
	for name, d := range dicts {
		defs = append(defs, typedcolumn.ColumnDefinition{
			Name:     name,
			Type:     typedcolumn.ColumnTypeLowCardinalityCode,
			Encoding: typedcolumn.EncodingLowCardinalityUint32,
		})
		vals := make([]int64, rows)
		var firstCode int64
		for _, c := range d {
			firstCode = c
			break
		}
		for i := range vals {
			vals[i] = firstCode
		}
		rowCols[name] = vals
	}
	part, err := typedcolumn.BuildColumnPart(1, typedcolumn.Options{
		Columns:           defs,
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
	}, typedcolumn.Batch{
		Columns: rowCols,
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries:                    dicts,
		DictionarySectionCompression:    comp,
		DictionarySectionCompressionSet: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(%s): %v", comp, err)
	}
	return img
}

func TestExtractColumnPartStringDictMinMax_CodecsEncodingsAndEdgeCases(t *testing.T) {
	// Build a wide multi-column dictionary where EventDate is early alphabetically
	// and URL / Title have thousands of long entries after it, plus UTF-8,
	// empty-string, and >32 KiB string entries.
	longVal := strings.Repeat("z", 40<<10)
	denseDicts := map[string]map[string]int64{
		"BrowserCountry": {"ru": 0, "us": 1, "de": 2},
		"EventDate": {
			"2013-07-15": 0,
			"2013-07-01": 1,
			"2013-07-31": 2,
			"2013-07-09": 3,
		},
		"EmptyAndUTF8": {
			"β-beta":   0,
			"":         1,
			"α-alpha":  2,
			"🚀-rocket": 3,
			"ASCII":    4,
		},
		"HugeStr": {
			"a-small": 0,
			longVal:   1,
			"m-mid":   2,
		},
		"URL": func() map[string]int64 {
			m := make(map[string]int64, 512)
			for i := 0; i < 512; i++ {
				m[fmt.Sprintf("https://example.com/path/%05d/%s", i, strings.Repeat("x", 80))] = int64(i)
			}
			return m
		}(),
	}
	// Sparse codes (gaps in code IDs) force raw dictionary encoding (Encoding == 0).
	sparseDicts := map[string]map[string]int64{
		"EventDate": {
			"2013-07-15": 10,
			"2013-07-02": 20,
			"2013-07-29": 30,
		},
		"EmptyOnly": {
			"": 5,
		},
		"URL": func() map[string]int64 {
			m := make(map[string]int64, 128)
			for i := 0; i < 128; i++ {
				m[fmt.Sprintf("https://sparse.example/%04d/%s", i, strings.Repeat("s", 64))] = int64(i*2 + 1)
			}
			return m
		}(),
	}

	codecs := []typedcolumn.Compression{
		typedcolumn.CompressionNone,
		typedcolumn.CompressionZSTD,
		typedcolumn.CompressionMinLZ,
		typedcolumn.CompressionSnappy,
		typedcolumn.CompressionLZ4,
	}

	for _, tc := range []struct {
		name      string
		dicts     map[string]map[string]int64
		wantCols  []string
		wantFound []bool
		wantMin   []string
		wantMax   []string
	}{
		{
			name:      "dense_early_stop_eventdate",
			dicts:     denseDicts,
			wantCols:  []string{"EventDate"},
			wantFound: []bool{true},
			wantMin:   []string{"2013-07-01"},
			wantMax:   []string{"2013-07-31"},
		},
		{
			name:      "dense_multi_utf8_empty_huge_and_missing",
			dicts:     denseDicts,
			wantCols:  []string{"EventDate", "EmptyAndUTF8", "HugeStr", "MissingNullable"},
			wantFound: []bool{true, true, true, false},
			wantMin:   []string{"2013-07-01", "", "a-small", ""},
			wantMax:   []string{"2013-07-31", "🚀-rocket", longVal, ""},
		},
		{
			name:      "sparse_raw_encoding",
			dicts:     sparseDicts,
			wantCols:  []string{"EventDate", "EmptyOnly", "MissingNullable"},
			wantFound: []bool{true, true, false},
			wantMin:   []string{"2013-07-02", "", ""},
			wantMax:   []string{"2013-07-29", "", ""},
		},
	} {
		for _, comp := range codecs {
			t.Run(fmt.Sprintf("%s/%s", tc.name, comp), func(t *testing.T) {
				img := buildTestStringDictPartImage(t, tc.dicts, comp)
				parsed, err := typedcolumn.ParseColumnPartImage(img.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage: %v", err)
				}
				wantIdx := make(map[string]int, len(tc.wantCols))
				for i, col := range tc.wantCols {
					wantIdx[col] = i
				}
				out := make([]columnMetaStringMinMax, len(tc.wantCols))
				var ws columnMetaWorkerScratch
				defer ws.close()
				if err := extractColumnPartStringDictMinMax(parsed, img.Bytes, wantIdx, out, &ws); err != nil {
					t.Fatalf("extractColumnPartStringDictMinMax: %v", err)
				}
				for i, col := range tc.wantCols {
					if out[i].found != tc.wantFound[i] {
						t.Fatalf("col %q found=%v want %v", col, out[i].found, tc.wantFound[i])
					}
					if out[i].hasValue != tc.wantFound[i] {
						t.Fatalf("col %q hasValue=%v want %v", col, out[i].hasValue, tc.wantFound[i])
					}
					if tc.wantFound[i] {
						if out[i].minStr != tc.wantMin[i] || out[i].maxStr != tc.wantMax[i] {
							t.Fatalf("col %q got (%q, %q) want (%q, %q)", col, out[i].minStr, out[i].maxStr, tc.wantMin[i], tc.wantMax[i])
						}
					}
				}
			})
		}
	}
}

func TestExtractColumnPartStringDictMinMax_CorruptFailsClosed(t *testing.T) {
	img := buildTestStringDictPartImage(t, map[string]map[string]int64{
		"EventDate": {"2013-07-01": 0, "2013-07-31": 1},
		"URL":       {"https://a.test": 0, "https://b.test": 1},
	}, typedcolumn.CompressionZSTD)
	parsed, err := typedcolumn.ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	var dictIdx int = -1
	for i, s := range parsed.Sections {
		if s.Kind == typedcolumn.ColumnPartImageSectionDictionaries {
			dictIdx = i
			break
		}
	}
	if dictIdx < 0 {
		t.Fatalf("expected dictionary section")
	}

	// 1. Corrupt compressed payload bytes.
	corruptRaw := append([]byte(nil), img.Bytes...)
	sec := parsed.Sections[dictIdx]
	for i := 0; i < sec.Length && i < 16; i++ {
		corruptRaw[sec.Offset+i] ^= 0xff
	}
	var ws columnMetaWorkerScratch
	defer ws.close()
	out := make([]columnMetaStringMinMax, 1)
	if err := extractColumnPartStringDictMinMax(parsed, corruptRaw, map[string]int{"EventDate": 0}, out, &ws); err == nil {
		t.Fatalf("expected error on corrupt dictionary section payload")
	}

	// 2. Duplicate dictionary section fails closed.
	dupImg := parsed
	dupImg.Sections = append(append([]typedcolumn.ColumnPartImageSection(nil), parsed.Sections...), parsed.Sections[dictIdx])
	if err := extractColumnPartStringDictMinMax(dupImg, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil {
		t.Fatalf("expected error on duplicate dictionary sections")
	}

	// 3. Out-of-bounds section offset fails closed.
	oobImg := parsed
	oobImg.Sections = append([]typedcolumn.ColumnPartImageSection(nil), parsed.Sections...)
	oobImg.Sections[dictIdx].Length = len(img.Bytes) + 100
	if err := extractColumnPartStringDictMinMax(oobImg, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil {
		t.Fatalf("expected error on out-of-bounds dictionary section")
	}
}

func makeIncompressibleDictEntries(prefix string, count int, valueLen int) map[string]int64 {
	m := make(map[string]int64, count)
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
	buf := make([]byte, valueLen)
	for i := 0; i < count; i++ {
		h := uint64(i+1)*0x9e3779b97f4a7c15 ^ uint64(len(prefix))*0xbf58476d1ce4e5b9
		for j := range buf {
			h ^= h >> 12
			h ^= h << 25
			h ^= h >> 27
			buf[j] = alphabet[(h*0x2545f4914f6cdd1d)%uint64(len(alphabet))]
		}
		m[fmt.Sprintf("%s_%04d_%s", prefix, i, string(buf))] = int64(i)
	}
	return m
}

func maxCompressedV2ColumnRawLen(t *testing.T, payload []byte) int {
	t.Helper()
	if len(payload) < 12 ||
		binary.LittleEndian.Uint32(payload[0:4]) != columnMetaDictDenseMagic ||
		binary.LittleEndian.Uint16(payload[4:6]) != columnMetaDictIndexedVersion {
		t.Fatalf("expected indexed v2 dictionary payload")
	}
	count := binary.LittleEndian.Uint32(payload[8:12])
	off := 12
	maxRaw := 0
	for i := uint32(0); i < count; i++ {
		nameLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4 + nameLen
		codec := typedcolumn.Compression(binary.LittleEndian.Uint16(payload[off+6 : off+8]))
		rawLen := int(binary.LittleEndian.Uint64(payload[off+24 : off+32]))
		off += 32
		if codec != typedcolumn.CompressionNone && rawLen > maxRaw {
			maxRaw = rawLen
		}
	}
	return maxRaw
}

func TestExtractColumnPartStringDictMinMax_IndexedV2ContainerExceedsMaxRawBytes(t *testing.T) {
	defer columnMetaMaxDictSectionRawBytesOverride.Store(0)

	dicts := map[string]map[string]int64{
		"EventDate": {
			"2013-07-15": 0,
			"2013-07-01": 1,
			"2013-07-31": 2,
		},
	}
	bigWantMin := make(map[string]string, 6)
	bigWantMax := make(map[string]string, 6)
	for i := 0; i < 6; i++ {
		col := fmt.Sprintf("Big%d", i)
		entries := makeIncompressibleDictEntries(col, 64, 64)
		dicts[col] = entries
		first := true
		for v := range entries {
			if first {
				bigWantMin[col], bigWantMax[col], first = v, v, false
			} else if v < bigWantMin[col] {
				bigWantMin[col] = v
			} else if v > bigWantMax[col] {
				bigWantMax[col] = v
			}
		}
	}

	var ws columnMetaWorkerScratch
	defer ws.close()

	t.Run("indexed_v2_uncompressed_container_and_column_over_cap", func(t *testing.T) {
		img := i4bDictV2BuildPartImage(t, dicts, typedcolumn.CompressionNone, true)
		parsed, err := typedcolumn.ParseColumnPartImage(img.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		sec := i4bDictV2FindSection(t, parsed)
		if sec.Length <= 4096 {
			t.Fatalf("expected multi-column indexed v2 section > 4096 bytes, got %d", sec.Length)
		}
		// Set cap strictly below BOTH the combined section length and a single Big0 column.
		columnMetaMaxDictSectionRawBytesOverride.Store(2048)

		// 1. Small requested column (EventDate) succeeds with sec.RawBytes == sec.Length.
		out := make([]columnMetaStringMinMax, 1)
		if err := extractColumnPartStringDictMinMax(parsed, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err != nil {
			t.Fatalf("indexed v2 EventDate over container cap failed: %v", err)
		}
		if !out[0].found || !out[0].hasValue || out[0].minStr != "2013-07-01" || out[0].maxStr != "2013-07-31" {
			t.Fatalf("unexpected EventDate min/max: %+v", out[0])
		}

		// 2. Also succeeds when sec.RawBytes == 0 (uncompressed container default).
		zeroRawImg := parsed
		zeroRawImg.Sections = append([]typedcolumn.ColumnPartImageSection(nil), parsed.Sections...)
		for i := range zeroRawImg.Sections {
			if zeroRawImg.Sections[i].Kind == typedcolumn.ColumnPartImageSectionDictionaries {
				zeroRawImg.Sections[i].RawBytes = 0
			}
		}
		if err := extractColumnPartStringDictMinMax(zeroRawImg, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err != nil {
			t.Fatalf("indexed v2 with RawBytes=0 failed: %v", err)
		}
		if !out[0].found || !out[0].hasValue || out[0].minStr != "2013-07-01" || out[0].maxStr != "2013-07-31" {
			t.Fatalf("unexpected EventDate min/max (RawBytes=0): %+v", out[0])
		}

		// 3. Requesting an uncompressed Big0 column (> cap) ALSO succeeds zero-copy.
		if err := extractColumnPartStringDictMinMax(parsed, img.Bytes, map[string]int{"Big0": 0}, out, &ws); err != nil {
			t.Fatalf("indexed v2 uncompressed Big0 over cap failed: %v", err)
		}
		if !out[0].found || !out[0].hasValue || out[0].minStr != bigWantMin["Big0"] || out[0].maxStr != bigWantMax["Big0"] {
			t.Fatalf("unexpected Big0 min/max: got (%q, %q) want (%q, %q)", out[0].minStr, out[0].maxStr, bigWantMin["Big0"], bigWantMax["Big0"])
		}

		// 4. Mismatched sec.RawBytes fails closed.
		badRawImg := parsed
		badRawImg.Sections = append([]typedcolumn.ColumnPartImageSection(nil), parsed.Sections...)
		for i := range badRawImg.Sections {
			if badRawImg.Sections[i].Kind == typedcolumn.ColumnPartImageSectionDictionaries {
				badRawImg.Sections[i].RawBytes = sec.Length - 1
			}
		}
		if err := extractColumnPartStringDictMinMax(badRawImg, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil {
			t.Fatalf("expected error on indexed v2 sec.RawBytes != sec.Length")
		}

		// 5. Non-zero reserved header bytes fail closed.
		badResRaw := append([]byte(nil), img.Bytes...)
		binary.LittleEndian.PutUint16(badResRaw[sec.Offset+6:sec.Offset+8], 1)
		if err := extractColumnPartStringDictMinMax(parsed, badResRaw, map[string]int{"EventDate": 0}, out, &ws); err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("expected reserved header error, got %v", err)
		}
	})

	t.Run("indexed_v2_per_col_compressed_container_over_cap_and_col_cap_enforced", func(t *testing.T) {
		img := i4bDictV2BuildPartImage(t, dicts, typedcolumn.CompressionZSTD, true)
		parsed, err := typedcolumn.ParseColumnPartImage(img.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		sec := i4bDictV2FindSection(t, parsed)
		maxColRaw := maxCompressedV2ColumnRawLen(t, img.Bytes[sec.Offset:sec.Offset+sec.Length])
		if maxColRaw <= 0 || maxColRaw >= sec.Length {
			t.Fatalf("test setup requires 0 < maxColRaw(%d) < sec.Length(%d)", maxColRaw, sec.Length)
		}
		// Cap is strictly above every individual compressed column's rawLen, but
		// strictly below the combined v2 container sec.Length.
		capBetween := maxColRaw + (sec.Length-maxColRaw)/2
		if capBetween >= sec.Length {
			capBetween = sec.Length - 1
		}
		columnMetaMaxDictSectionRawBytesOverride.Store(int64(capBetween))

		out := make([]columnMetaStringMinMax, 2)
		if err := extractColumnPartStringDictMinMax(parsed, img.Bytes, map[string]int{"EventDate": 0, "Big0": 1}, out, &ws); err != nil {
			t.Fatalf("indexed v2 per-col compressed over container cap failed (cap=%d maxColRaw=%d secLen=%d): %v", capBetween, maxColRaw, sec.Length, err)
		}
		if !out[0].hasValue || out[0].minStr != "2013-07-01" || out[0].maxStr != "2013-07-31" {
			t.Fatalf("unexpected EventDate min/max: %+v", out[0])
		}
		if !out[1].hasValue || out[1].minStr != bigWantMin["Big0"] || out[1].maxStr != bigWantMax["Big0"] {
			t.Fatalf("unexpected Big0 min/max: got (%q, %q)", out[1].minStr, out[1].maxStr)
		}

		// Lower cap below maxColRaw: per-column compressed rawLen check MUST fail closed.
		columnMetaMaxDictSectionRawBytesOverride.Store(int64(maxColRaw - 1))
		if err := extractColumnPartStringDictMinMax(parsed, img.Bytes, map[string]int{"EventDate": 0}, out[:1], &ws); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("expected per-column compressed rawLen cap failure, got %v", err)
		}
	})

	t.Run("legacy_v1_v0_and_outer_compressed_still_fail_closed_over_cap", func(t *testing.T) {
		columnMetaMaxDictSectionRawBytesOverride.Store(4096)

		// 1. Legacy v1 dense uncompressed > cap fails closed.
		v1Img := i4bDictV2BuildPartImage(t, dicts, typedcolumn.CompressionNone, false)
		v1Parsed, err := typedcolumn.ParseColumnPartImage(v1Img.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(v1): %v", err)
		}
		if v1Sec := i4bDictV2FindSection(t, v1Parsed); v1Sec.Length <= 4096 {
			t.Fatalf("expected v1 section > 4096 bytes, got %d", v1Sec.Length)
		}
		out := make([]columnMetaStringMinMax, 1)
		if err := extractColumnPartStringDictMinMax(v1Parsed, v1Img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("expected legacy v1 over cap to fail closed, got %v", err)
		}

		// 2. Legacy v0 raw (sparse codes) uncompressed > cap fails closed.
		sparseDicts := map[string]map[string]int64{
			"EventDate": {"2013-07-01": 10, "2013-07-31": 20},
			"BigSparse": func() map[string]int64 {
				m := make(map[string]int64, 128)
				for i := 0; i < 128; i++ {
					m[fmt.Sprintf("https://sparse.test/%04d/%s", i, strings.Repeat("a", 48))] = int64(i*2 + 1)
				}
				return m
			}(),
		}
		v0Img := i4bDictV2BuildPartImage(t, sparseDicts, typedcolumn.CompressionNone, false)
		v0Parsed, err := typedcolumn.ParseColumnPartImage(v0Img.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(v0): %v", err)
		}
		if v0Sec := i4bDictV2FindSection(t, v0Parsed); v0Sec.Length <= 4096 {
			t.Fatalf("expected v0 section > 4096 bytes, got %d", v0Sec.Length)
		}
		if err := extractColumnPartStringDictMinMax(v0Parsed, v0Img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("expected legacy v0 over cap to fail closed, got %v", err)
		}

		// 3. Outer-compressed dictionary sections (ZSTD & MinLZ) > cap fail closed.
		for _, comp := range []typedcolumn.Compression{typedcolumn.CompressionZSTD, typedcolumn.CompressionMinLZ} {
			compImg := i4bDictV2BuildPartImage(t, dicts, comp, false)
			compParsed, err := typedcolumn.ParseColumnPartImage(compImg.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage(%s): %v", comp, err)
			}
			if compSec := i4bDictV2FindSection(t, compParsed); compSec.RawBytes <= 4096 {
				t.Fatalf("expected outer-%s raw bytes > 4096, got %d", comp, compSec.RawBytes)
			}
			if err := extractColumnPartStringDictMinMax(compParsed, compImg.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil || !strings.Contains(err.Error(), "exceeds max") {
				t.Fatalf("expected outer-%s over cap to fail closed, got %v", comp, err)
			}
		}
	})
}

func TestQueryColumnMetadataAggregates_ColdV4IndexedV2StringDict_PerColumnVerificationAndOverCap(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("platform does not support mmap-backed cold section-scoped verification")
	}
	defer columnMetaMaxDictSectionRawBytesOverride.Store(0)

	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	const numBigCols = 6
	for i := 0; i < numBigCols; i++ {
		name := fmt.Sprintf("BigStr%d", i)
		cols = append(cols, ColumnStoreColumn{
			Name:       name,
			Path:       name,
			ValueType:  ColumnStoreValueString,
			Dictionary: true,
			Owner:      TypedStorageOwnerColumnPart,
		})
	}
	col, d, cleanup := openColdV4TestCollection(
		t,
		"cold_v4_dict_minmax_overcap",
		cols,
		[]ColumnSortKey{{Column: "CounterID"}},
		ColumnRetainedPayloadNone,
	)
	defer cleanup()

	const numParts = 2
	const rowsPerPart = 320
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", p, i))
			dt := fmt.Sprintf("2013-07-%02d", 1+((p*11+i)%31))
			row := map[string]any{
				"CounterID": int64(p*1000 + i),
				"EventDate": dt,
			}
			for b := 0; b < numBigCols; b++ {
				h := uint64(p*10000+i*37+b*997+1) * 0x9e3779b97f4a7c15
				var buf [64]byte
				const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
				for j := range buf {
					h ^= h >> 12
					h ^= h << 25
					h ^= h >> 27
					buf[j] = alphabet[(h*0x2545f4914f6cdd1d)%uint64(len(alphabet))]
				}
				row[fmt.Sprintf("BigStr%d", b)] = fmt.Sprintf("p%d_c%d_%04d_%s", p, b, i, string(buf[:]))
			}
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	rootDir := d.ColumnAssetRootDir()
	ref0, img0, lc0 := inspectPartLayoutChecksumsAt(t, col, d, 0)
	ref1, img1, lc1 := inspectPartLayoutChecksumsAt(t, col, d, 1)
	if lc0.Version != typedcolumn.ColumnPartLayoutContractVersionV4 || !lc0.HasDictIndexHeader {
		t.Fatalf("expected v4 layout contract with HasDictIndexHeader=true, got ver=%d hasDictIdx=%v", lc0.Version, lc0.HasDictIndexHeader)
	}
	if lc1.Version != typedcolumn.ColumnPartLayoutContractVersionV4 || !lc1.HasDictIndexHeader {
		t.Fatalf("expected v4 layout contract on part 1, got ver=%d hasDictIdx=%v", lc1.Version, lc1.HasDictIndexHeader)
	}

	dictSec0 := i4bDictV2FindSection(t, img0)
	dictSec1 := i4bDictV2FindSection(t, img1)
	maxColRaw := maxCompressedV2ColumnRawLen(t, img0.Bytes[dictSec0.Offset:dictSec0.Offset+dictSec0.Length])
	if r1 := maxCompressedV2ColumnRawLen(t, img1.Bytes[dictSec1.Offset:dictSec1.Offset+dictSec1.Length]); r1 > maxColRaw {
		maxColRaw = r1
	}
	minSecLen := dictSec0.Length
	if dictSec1.Length < minSecLen {
		minSecLen = dictSec1.Length
	}
	if maxColRaw >= minSecLen {
		t.Fatalf("test setup requires maxColRaw(%d) < minSecLen(%d)", maxColRaw, minSecLen)
	}
	capBetween := maxColRaw + (minSecLen-maxColRaw)/2
	if capBetween >= minSecLen {
		capBetween = minSecLen - 1
	}
	columnMetaMaxDictSectionRawBytesOverride.Store(int64(capBetween))

	q6Specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
	}

	// 1. Cold v4 string MIN/MAX succeeds even when combined part_dictionaries
	// exceeds the cap, and checksums ONLY dictionaries_index + EventDate dict!
	resetAllColdColumnCachesForRoot(rootDir)
	fullBefore := columnAssetFullChecksumBytes.Load()
	secBefore := columnAssetSectionChecksumBytes.Load()

	res, err := col.QueryColumnMetadataAggregates(ctx, q6Specs)
	if err != nil {
		t.Fatalf("cold QueryColumnMetadataAggregates(MIN/MAX EventDate): %v", err)
	}
	fullDelta := columnAssetFullChecksumBytes.Load() - fullBefore
	secDelta := columnAssetSectionChecksumBytes.Load() - secBefore
	if fullDelta != 0 {
		t.Fatalf("expected 0 full-part CRC bytes on cold v4 string dict metadata agg, got %d", fullDelta)
	}
	if !res.Values[0].HasValue || !res.Values[0].IsString || res.Values[0].String != "2013-07-01" {
		t.Fatalf("unexpected MIN(EventDate): %+v", res.Values[0])
	}
	if !res.Values[1].HasValue || !res.Values[1].IsString || res.Values[1].String != "2013-07-31" {
		t.Fatalf("unexpected MAX(EventDate): %+v", res.Values[1])
	}

	wantVerifiedBytes := int64(
		lc0.DictionaryIndexHeader.Length + lc0.Columns["EventDate"].Dictionary.Length +
			lc1.DictionaryIndexHeader.Length + lc1.Columns["EventDate"].Dictionary.Length,
	)
	if secDelta != wantVerifiedBytes {
		t.Fatalf("cold v4 string MIN/MAX checksummed %d bytes, want exact dictionaries_index+EventDate sum %d (total part_dictionaries=%d+%d must NOT be hashed)",
			secDelta, wantVerifiedBytes, dictSec0.Length, dictSec1.Length)
	}
	if !sectionCacheStateForRef(t, col, rootDir, ref0, lc0.DictionaryIndexHeader) ||
		!sectionCacheStateForRef(t, col, rootDir, ref0, lc0.Columns["EventDate"].Dictionary) ||
		!sectionCacheStateForRef(t, col, rootDir, ref1, lc1.DictionaryIndexHeader) ||
		!sectionCacheStateForRef(t, col, rootDir, ref1, lc1.Columns["EventDate"].Dictionary) {
		t.Fatalf("expected dictionaries_index and EventDate dictionary to be verified and cached on both parts")
	}
	if sectionCacheStateForRef(t, col, rootDir, ref0, lc0.Descriptor) ||
		sectionCacheStateForRef(t, col, rootDir, ref0, lc0.ColumnStats) ||
		sectionCacheStateForRef(t, col, rootDir, ref1, lc1.Descriptor) ||
		sectionCacheStateForRef(t, col, rootDir, ref1, lc1.ColumnStats) {
		t.Fatalf("part_descriptor and column_stats must NOT be verified for string-only v4 metadata agg")
	}
	for i := 0; i < numBigCols; i++ {
		bigName := fmt.Sprintf("BigStr%d", i)
		if sectionCacheStateForRef(t, col, rootDir, ref0, lc0.Columns[bigName].Dictionary) ||
			sectionCacheStateForRef(t, col, rootDir, ref1, lc1.Columns[bigName].Dictionary) {
			t.Fatalf("unrelated dictionary column %q must NOT be verified during MIN/MAX(EventDate)", bigName)
		}
	}

	// 2. Corrupting an unrelated BigStr0 dictionary block MUST NOT affect MIN/MAX(EventDate).
	big0Sec := lc0.Columns["BigStr0"].Dictionary
	restoreBig0 := flipSegmentByteAt(t, rootDir, ref0, big0Sec.Offset+big0Sec.Length/2)
	resetAllColdColumnCachesForRoot(rootDir)
	res2, err := col.QueryColumnMetadataAggregates(ctx, q6Specs)
	restoreBig0()
	if err != nil {
		t.Fatalf("corrupt unrelated BigStr0 should not affect MIN/MAX(EventDate), got %v", err)
	}
	if res2.Values[0].String != "2013-07-01" || res2.Values[1].String != "2013-07-31" {
		t.Fatalf("unexpected MIN/MAX(EventDate) with corrupt unrelated column: %+v", res2.Values)
	}

	// 3. Corrupting EventDate's dictionary block MUST fail closed with a checksum error.
	edSec := lc0.Columns["EventDate"].Dictionary
	restoreED := flipSegmentByteAt(t, rootDir, ref0, edSec.Offset+edSec.Length/2)
	resetAllColdColumnCachesForRoot(rootDir)
	_, err = col.QueryColumnMetadataAggregates(ctx, q6Specs)
	restoreED()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt EventDate dictionary err=%v want checksum failure", err)
	}
}

func openColumnZoneMetaTestManager(tb testing.TB) (*CollectionManager, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	return NewCollectionManager(d), func() {
		_ = d.Close()
		_ = cleanup()
	}
}

func TestQueryColumnMetadataAggregates_ParallelCacheParityAndRace(t *testing.T) {
	ctx := context.Background()
	mgr, closeDB := openColumnZoneMetaTestManager(t)
	defer closeDB()

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "OptDate", "path": "OptDate", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "EmptyCol", "path": "EmptyCol", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "UTF8Col", "path": "UTF8Col", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "meta_q6", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("meta_q6")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 10
	const rowsPerPart = 64
	var wantSum int64
	wantMinDate := "2013-07-01"
	wantMaxDate := "2013-07-31"
	wantMinOpt := "2013-07-05"
	wantMaxOpt := "2013-07-25"
	rowSeq := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			cid := int64(p*100 + i)
			wantSum += cid
			day := 2 + ((p*rowsPerPart + i) % 28)
			dt := fmt.Sprintf("2013-07-%02d", day)
			if p == 0 && i == 0 {
				dt = wantMinDate
			}
			if p == numParts-1 && i == rowsPerPart-1 {
				dt = wantMaxDate
			}
			emptyVal := "nonempty"
			if p == 3 && i == 7 {
				emptyVal = ""
			}
			utf8Val := "middle"
			if p == 1 && i == 0 {
				utf8Val = "ASCII-low"
			}
			if p == numParts-2 && i == 5 {
				utf8Val = "🚀-high"
			}
			url := fmt.Sprintf("https://example.org/p%02d/r%04d/%s", p, i, strings.Repeat("a", 64))
			ids[i] = []byte(fmt.Sprintf("id-%06d", rowSeq))
			rowSeq++
			if p%3 == 0 {
				// All-null OptDate part.
				docs[i] = []byte(fmt.Sprintf(
					`{"CounterID":%d,"EventDate":%q,"OptDate":null,"EmptyCol":%q,"UTF8Col":%q,"URL":%q}`,
					cid, dt, emptyVal, utf8Val, url,
				))
			} else {
				opt := "2013-07-12"
				if p == 1 && i == 2 {
					opt = wantMinOpt
				}
				if p == numParts-2 && i == 3 {
					opt = wantMaxOpt
				}
				docs[i] = []byte(fmt.Sprintf(
					`{"CounterID":%d,"EventDate":%q,"OptDate":%q,"EmptyCol":%q,"UTF8Col":%q,"URL":%q}`,
					cid, dt, opt, emptyVal, utf8Val, url,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
		{Op: ColumnMetadataAggMin, Column: "OptDate"},
		{Op: ColumnMetadataAggMax, Column: "OptDate"},
		{Op: ColumnMetadataAggMin, Column: "EmptyCol"},
		{Op: ColumnMetadataAggMax, Column: "EmptyCol"},
		{Op: ColumnMetadataAggMin, Column: "UTF8Col"},
		{Op: ColumnMetadataAggMax, Column: "UTF8Col"},
		{Op: ColumnMetadataAggSum, Column: "CounterID"},
		{Op: ColumnMetadataAggCountStar},
	}

	assertResult := func(label string, res ColumnMetadataAggResult) {
		t.Helper()
		if res.RowsExamined != int64(numParts*rowsPerPart) || res.PartsScanned != numParts {
			t.Fatalf("%s: rows=%d parts=%d want %d/%d", label, res.RowsExamined, res.PartsScanned, numParts*rowsPerPart, numParts)
		}
		if !res.Values[0].HasValue || res.Values[0].String != wantMinDate ||
			!res.Values[1].HasValue || res.Values[1].String != wantMaxDate {
			t.Fatalf("%s: EventDate got (%+v, %+v) want (%q, %q)", label, res.Values[0], res.Values[1], wantMinDate, wantMaxDate)
		}
		if !res.Values[2].HasValue || res.Values[2].String != wantMinOpt ||
			!res.Values[3].HasValue || res.Values[3].String != wantMaxOpt {
			t.Fatalf("%s: OptDate got (%+v, %+v) want (%q, %q)", label, res.Values[2], res.Values[3], wantMinOpt, wantMaxOpt)
		}
		if !res.Values[4].HasValue || res.Values[4].String != "" ||
			!res.Values[5].HasValue || res.Values[5].String != "nonempty" {
			t.Fatalf("%s: EmptyCol got (%+v, %+v) want (\"\", \"nonempty\")", label, res.Values[4], res.Values[5])
		}
		if !res.Values[6].HasValue || res.Values[6].String != "ASCII-low" ||
			!res.Values[7].HasValue || res.Values[7].String != "🚀-high" {
			t.Fatalf("%s: UTF8Col got (%+v, %+v) want (\"ASCII-low\", \"🚀-high\")", label, res.Values[6], res.Values[7])
		}
		if !res.Values[8].HasValue || res.Values[8].Int64 != wantSum {
			t.Fatalf("%s: SUM(CounterID) got %+v want %d", label, res.Values[8], wantSum)
		}
		if !res.Values[9].HasValue || res.Values[9].Int64 != int64(numParts*rowsPerPart) {
			t.Fatalf("%s: COUNT(*) got %+v want %d", label, res.Values[9], numParts*rowsPerPart)
		}
	}

	// Cold call (cache empty).
	globalColumnMetaStringMinMaxCache.reset()
	resCold, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(cold): %v", err)
	}
	assertResult("cold", resCold)

	// Warm call (cache populated).
	resWarm, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(warm): %v", err)
	}
	assertResult("warm", resWarm)

	// Concurrent -race stress (mixing cold resets, single-column Q6, and mixed specs).
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				if id == 0 && iter%2 == 0 {
					globalColumnMetaStringMinMaxCache.reset()
				}
				res, err := col.QueryColumnMetadataAggregates(ctx, specs)
				if err != nil {
					errCh <- err
					return
				}
				if res.Values[0].String != wantMinDate || res.Values[1].String != wantMaxDate || res.Values[8].Int64 != wantSum {
					errCh <- fmt.Errorf("goroutine %d mismatch: %+v", id, res.Values)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent QueryColumnMetadataAggregates: %v", err)
	}

	// Non-dictionary / unsupported column still fails closed.
	_, err = col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "NonExistent"},
	})
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("expected ErrColumnQueryPlanUnsupported, got %v", err)
	}
}

func BenchmarkQueryColumnMetadataAggregates_Q6WideDict(b *testing.B) {
	ctx := context.Background()
	mgr, closeDB := openColumnZoneMetaTestManager(b)
	defer closeDB()

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "hits_bench_q6", Options: colOpts}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hits_bench_q6")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 16
	const rowsPerPart = 2048
	rowSeq := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, rowSeq))
			rowSeq++
			dt := fmt.Sprintf("2013-07-%02d", 1+((p+i)%31))
			ts := fmt.Sprintf("%s %02d:%02d:%02d", dt, i%24, (i/24)%60, (i/1440)%60)
			url := fmt.Sprintf("https://news.example.com/article/%02d/%05d?ref=%s", p, i, strings.Repeat("q", 72))
			ref := fmt.Sprintf("https://search.example.net/q?k=%02d_%05d_%s", p, i, strings.Repeat("r", 48))
			title := fmt.Sprintf("Page Title %02d-%05d %s", p, i, strings.Repeat("t", 40))
			phrase := fmt.Sprintf("query phrase %02d %04d", p, i%512)
			docs[i] = []byte(fmt.Sprintf(
				`{"CounterID":%d,"EventDate":%q,"EventTime":%q,"Referer":%q,"SearchPhrase":%q,"Title":%q,"URL":%q}`,
				p*10+i%7, dt, ts, ref, phrase, title, url,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	q6Specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
	}

	b.Run("Cold_StreamingEarlyStop_Parallel", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			globalColumnMetaStringMinMaxCache.reset()
			res, err := col.QueryColumnMetadataAggregates(ctx, q6Specs)
			if err != nil {
				b.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
			if res.Values[0].String != "2013-07-01" || res.Values[1].String != "2013-07-31" {
				b.Fatalf("unexpected Q6 result: %+v", res.Values)
			}
		}
	})

	b.Run("Warm_Cached", func(b *testing.B) {
		if _, err := col.QueryColumnMetadataAggregates(ctx, q6Specs); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := col.QueryColumnMetadataAggregates(ctx, q6Specs)
			if err != nil {
				b.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
			if res.Values[0].String != "2013-07-01" || res.Values[1].String != "2013-07-31" {
				b.Fatalf("unexpected Q6 result: %+v", res.Values)
			}
		}
	})

	b.Run("Legacy_DictionariesForModes_Serial", func(b *testing.B) {
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if closeView != nil {
			defer closeView()
		}
		if err != nil {
			b.Fatalf("snapshot view: %v", err)
		}
		refsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
		if err != nil {
			b.Fatalf("refsByGen: %v", err)
		}
		rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			b.Fatalf("read cache: %v", err)
		}
		rc.returnViews = true
		defer func() { _ = rc.close() }()

		rawParts := make([][]byte, 0, len(view.AssetRefs))
		for _, phys := range view.AssetRefs {
			if phys.Reason == ColumnPublishOperationDelete {
				continue
			}
			raw, err := rc.read(refsByGen[phys.Ref.Generation].Ref, nil)
			if err != nil {
				b.Fatalf("rc.read: %v", err)
			}
			rawParts = append(rawParts, append([]byte(nil), raw...))
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var minS, maxS string
			hasVal := false
			for _, raw := range rawParts {
				ms, err := typedColumnAdapterParseMetadataSummary(raw, false, []string{"EventDate"})
				if err != nil {
					b.Fatalf("typedColumnAdapterParseMetadataSummary: %v", err)
				}
				for _, s := range ms.StringDicts["EventDate"] {
					if !hasVal {
						minS, maxS, hasVal = s, s, true
					} else if s < minS {
						minS = s
					} else if s > maxS {
						maxS = s
					}
				}
			}
			if minS != "2013-07-01" || maxS != "2013-07-31" {
				b.Fatalf("unexpected legacy Q6 result: %q %q", minS, maxS)
			}
		}
	})
}
