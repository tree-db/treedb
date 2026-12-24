package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func buildDenseDictBlockForTest(entries []string) []byte {
	total := len(entries) * 4
	for _, s := range entries {
		total += len(s)
	}
	buf := make([]byte, 0, total)
	var lenBuf [4]byte
	for _, s := range entries {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(s)))
		buf = append(buf, lenBuf[:]...)
		buf = append(buf, s...)
	}
	return buf
}

func TestDecodeIndexedDenseColumnBlockForMode_FlatAndForwardParity(t *testing.T) {
	entries := []string{
		"",
		"alpha",
		"beta-001",
		"gamma/with/path/segment",
		"utf8-日本語-🚀",
		"zeta",
	}
	block := buildDenseDictBlockForTest(entries)

	// FlatValuesByCode only
	outFlat := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	if err := decodeIndexedDenseColumnBlockForMode("col", block, len(entries), DictionaryDecodeMode{FlatValuesByCode: true}, &outFlat); err != nil {
		t.Fatalf("decode flat: %v", err)
	}
	flat := outFlat.FlatValuesByCode["col"]
	if flat.Len() != len(entries) {
		t.Fatalf("flat.Len()=%d want %d", flat.Len(), len(entries))
	}
	if _, ok := outFlat.ValuesByCode["col"]; ok {
		t.Fatalf("expected ValuesByCode to be omitted when only FlatValuesByCode requested")
	}
	for i, want := range entries {
		got := string(flat.Arena[flat.Offsets[i]:flat.Offsets[i+1]])
		if got != want {
			t.Fatalf("flat[%d]=%q want %q", i, got, want)
		}
	}

	// Combined FlatValuesByCode + Forward + Reverse + ValuesByCode
	outAll := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	if err := decodeIndexedDenseColumnBlockForMode("col", block, len(entries), DictionaryDecodeMode{
		Forward:          true,
		Reverse:          true,
		ValuesByCode:     true,
		FlatValuesByCode: true,
	}, &outAll); err != nil {
		t.Fatalf("decode all: %v", err)
	}
	for i, want := range entries {
		if got := outAll.ValuesByCode["col"][i]; got != want {
			t.Fatalf("ValuesByCode[%d]=%q want %q", i, got, want)
		}
		if code, ok := outAll.Forward["col"][want]; !ok || code != int64(i) {
			t.Fatalf("Forward[%q]=%d,%v want %d,true", want, code, ok, i)
		}
		if got, ok := outAll.Reverse["col"][int64(i)]; !ok || got != want {
			t.Fatalf("Reverse[%d]=%q,%v want %q,true", i, got, ok, want)
		}
		f := outAll.FlatValuesByCode["col"]
		if got := string(f.Arena[f.Offsets[i]:f.Offsets[i+1]]); got != want {
			t.Fatalf("all flat[%d]=%q want %q", i, got, want)
		}
	}
}

func TestDecodeIndexedDenseColumnBlockForMode_DuplicateAndCorruptionErrors(t *testing.T) {
	// Duplicate entry must fail when Forward is enabled.
	dupBlock := buildDenseDictBlockForTest([]string{"a", "b", "a"})
	out := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	err := decodeIndexedDenseColumnBlockForMode("col", dupBlock, 3, DictionaryDecodeMode{Forward: true, FlatValuesByCode: true}, &out)
	if err == nil || !strings.Contains(err.Error(), "duplicate dictionary value") {
		t.Fatalf("expected duplicate error, got %v", err)
	}

	// Truncated block (too short for headers).
	if err := decodeIndexedDenseColumnBlockForMode("col", []byte{1, 2}, 1, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err == nil {
		t.Fatalf("expected truncated header error")
	}

	// Truncated payload (entry length exceeds remaining arena space).
	badLen := make([]byte, 12)
	binary.LittleEndian.PutUint32(badLen[0:4], 10)
	if err := decodeIndexedDenseColumnBlockForMode("col", badLen, 2, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err == nil {
		t.Fatalf("expected truncated payload error")
	}

	// Trailing bytes after valid entries.
	valid := buildDenseDictBlockForTest([]string{"x", "y"})
	withTrailing := append(append([]byte(nil), valid...), 0x99)
	if err := decodeIndexedDenseColumnBlockForMode("col", withTrailing, 2, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err == nil || !strings.Contains(err.Error(), "trailing") {
		t.Fatalf("expected trailing bytes error, got %v", err)
	}
}

func BenchmarkDecodeIndexedDenseColumnBlock(b *testing.B) {
	const n = 32768
	entries := make([]string, n)
	for i := range entries {
		entries[i] = fmt.Sprintf("https://cdn.example.org/p/%02d/item-%06d.html?q=%d", i%32, i, i%997)
	}
	block := buildDenseDictBlockForTest(entries)

	b.Run("FlatValuesByCode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(block)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{
				FlatValuesByCode: make(map[string]FlatDictionary, 1),
			}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ValuesByCode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(block)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{
				ValuesByCode: make(map[string][]string, 1),
			}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{ValuesByCode: true}, &out); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ForwardAndFlat", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(block)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{
				Forward:          make(map[string]map[string]int64, 1),
				FlatValuesByCode: make(map[string]FlatDictionary, 1),
			}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{Forward: true, FlatValuesByCode: true}, &out); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestBytesAllASCII(t *testing.T) {
	if !BytesAllASCII(nil) {
		t.Fatal("nil slice must be AllASCII")
	}
	if !BytesAllASCII([]byte{}) {
		t.Fatal("empty slice must be AllASCII")
	}
	for n := 1; n <= 72; n++ {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(i & 0x7f)
		}
		if !BytesAllASCII(buf) {
			t.Fatalf("len=%d pure ASCII returned false", n)
		}
		for pos := 0; pos < n; pos++ {
			for _, bad := range []byte{0x80, 0xc3, 0xe6, 0xf0, 0xff} {
				buf[pos] = bad
				if BytesAllASCII(buf) {
					t.Fatalf("len=%d pos=%d byte=0x%02x returned true", n, pos, bad)
				}
				buf[pos] = byte(pos & 0x7f)
			}
		}
	}
}

func TestFlatDictionaryAllASCII_V1AndV2(t *testing.T) {
	cases := []struct {
		name    string
		values  []string
		wantAll bool
	}{
		{name: "empty_only", values: []string{""}, wantAll: true},
		{name: "pure_ascii", values: []string{"", "alpha", "https://example.org/path?a=1&b=2", "zeta-099"}, wantAll: true},
		{name: "utf8_2byte", values: []string{"alpha", "café", "zeta"}, wantAll: false},
		{name: "utf8_3byte", values: []string{"alpha", "日本語", "zeta"}, wantAll: false},
		{name: "utf8_4byte", values: []string{"alpha", "rocket-🚀", "zeta"}, wantAll: false},
	}

	for _, perCol := range []bool{false, true} {
		verLabel := "v1"
		if perCol {
			verLabel = "v2"
		}
		for _, tc := range cases {
			t.Run(verLabel+"/"+tc.name, func(t *testing.T) {
				rows := len(tc.values)
				ids := make([]int64, rows)
				codes := make([]int64, rows)
				dict := make(map[string]int64, rows)
				for i, v := range tc.values {
					ids[i] = int64(i + 1)
					codes[i] = int64(i)
					dict[v] = int64(i)
				}
				opts := Options{
					SchemaVersion: 1,
					SchemaMode:    ColumnSchemaFixed,
					Columns: []ColumnDefinition{
						{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
						{Name: "s", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(rows)},
					},
					LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
					SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
					PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
				}
				part, err := BuildColumnPart(7508, opts, Batch{
					Rows:    rows,
					Columns: map[string][]int64{"id": ids, "s": codes},
				})
				if err != nil {
					t.Fatalf("BuildColumnPart: %v", err)
				}
				img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
					Dictionaries:              map[string]map[string]int64{"s": dict},
					PerColumnDictionaryBlocks: perCol,
				})
				if err != nil {
					t.Fatalf("BuildColumnPartImage: %v", err)
				}
				parsed, err := ParseColumnPartImage(img.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage: %v", err)
				}
				decoded, err := parsed.DictionariesForModes(map[string]DictionaryDecodeMode{
					"s": {FlatValuesByCode: true},
				})
				if err != nil {
					t.Fatalf("DictionariesForModes: %v", err)
				}
				flat, ok := decoded.FlatValuesByCode["s"]
				if !ok {
					t.Fatalf("missing FlatValuesByCode[s]")
				}
				if flat.AllASCII != tc.wantAll {
					t.Fatalf("FlatDictionary.AllASCII=%v want %v", flat.AllASCII, tc.wantAll)
				}
				if flat.Len() != len(tc.values) {
					t.Fatalf("flat.Len()=%d want %d", flat.Len(), len(tc.values))
				}
			})
		}
	}
}

func BenchmarkBytesAllASCII(b *testing.B) {
	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte('a' + (i % 26))
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !BytesAllASCII(data) {
			b.Fatal("expected true")
		}
	}
}

func TestBytesAllASCIIAndValidUTF8(t *testing.T) {
	if ascii, valid := BytesAllASCIIAndValidUTF8(nil); !ascii || !valid {
		t.Fatalf("nil: got (%v, %v), want (true, true)", ascii, valid)
	}
	if ascii, valid := BytesAllASCIIAndValidUTF8([]byte{}); !ascii || !valid {
		t.Fatalf("empty: got (%v, %v), want (true, true)", ascii, valid)
	}
	cases := []struct {
		name      string
		data      []byte
		wantASCII bool
		wantUTF8  bool
	}{
		{name: "short_ascii", data: []byte("hello"), wantASCII: true, wantUTF8: true},
		{name: "long_ascii", data: []byte(strings.Repeat("abcdef0123456789", 8)), wantASCII: true, wantUTF8: true},
		{name: "valid_utf8_start", data: []byte("café-日本語-🚀"), wantASCII: false, wantUTF8: true},
		{name: "valid_utf8_after_40_ascii", data: []byte(strings.Repeat("a", 40) + "é日本語🚀"), wantASCII: false, wantUTF8: true},
		{name: "invalid_lone_cont", data: []byte("abc\x80def"), wantASCII: false, wantUTF8: false},
		{name: "invalid_truncated_2byte", data: []byte(strings.Repeat("x", 35) + "\xc3"), wantASCII: false, wantUTF8: false},
		{name: "invalid_0xff", data: []byte("prefix-\xff-suffix"), wantASCII: false, wantUTF8: false},
		{name: "invalid_surrogate", data: []byte("abc\xed\xa0\x80def"), wantASCII: false, wantUTF8: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotASCII, gotUTF8 := BytesAllASCIIAndValidUTF8(tc.data)
			if gotASCII != tc.wantASCII || gotUTF8 != tc.wantUTF8 {
				t.Fatalf("BytesAllASCIIAndValidUTF8(%q)=(%v, %v) want (%v, %v)", tc.data, gotASCII, gotUTF8, tc.wantASCII, tc.wantUTF8)
			}
		})
	}
}

func TestFlatDictionaryClassifyUTF8_SplitBoundaryAndV1V2(t *testing.T) {
	// Split UTF-8 across entry boundary: concatenated arena contains "\xc3\xa9"
	// (valid "é"), but entry 0 ends with "\xc3" and entry 1 starts with "\xa9".
	// Must classify ValidUTF8=false!
	for _, padLen := range []int{0, 5, 31, 32, 39, 63, 64} {
		prefix := strings.Repeat("a", padLen)
		entries := []string{prefix + "\xc3", "\xa9suffix", "plain"}
		flat, ok := buildFlatDictionaryFromValuesByCode(entries)
		if !ok {
			t.Fatalf("padLen=%d: buildFlatDictionaryFromValuesByCode failed", padLen)
		}
		if flat.AllASCII {
			t.Fatalf("padLen=%d: expected AllASCII=false", padLen)
		}
		if flat.ValidUTF8 {
			t.Fatalf("padLen=%d: split-boundary invalid UTF-8 misclassified as ValidUTF8=true", padLen)
		}
	}

	cases := []struct {
		name      string
		values    []string
		wantASCII bool
		wantUTF8  bool
	}{
		{name: "empty_only", values: []string{""}, wantASCII: true, wantUTF8: true},
		{name: "pure_ascii", values: []string{"", "alpha", "https://example.org/p?a=1", "zeta"}, wantASCII: true, wantUTF8: true},
		{name: "valid_mixed_utf8", values: []string{"alpha", "café", "日本語", "rocket-🚀", strings.Repeat("z", 48) + "é"}, wantASCII: false, wantUTF8: true},
		{name: "invalid_utf8_single", values: []string{"alpha", "bad-\xff-entry", "zeta"}, wantASCII: false, wantUTF8: false},
		{name: "invalid_utf8_split_boundary", values: []string{"aaa\xc3", "\xa9bbb", "zzz"}, wantASCII: false, wantUTF8: false},
	}

	for _, perCol := range []bool{false, true} {
		verLabel := "v1"
		if perCol {
			verLabel = "v2"
		}
		for _, tc := range cases {
			t.Run(verLabel+"/"+tc.name, func(t *testing.T) {
				rows := len(tc.values)
				ids := make([]int64, rows)
				codes := make([]int64, rows)
				dict := make(map[string]int64, rows)
				for i, v := range tc.values {
					ids[i] = int64(i + 1)
					codes[i] = int64(i)
					dict[v] = int64(i)
				}
				opts := Options{
					SchemaVersion: 1,
					SchemaMode:    ColumnSchemaFixed,
					Columns: []ColumnDefinition{
						{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
						{Name: "s", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(rows)},
					},
					LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
					SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
					PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
				}
				part, err := BuildColumnPart(7509, opts, Batch{
					Rows:    rows,
					Columns: map[string][]int64{"id": ids, "s": codes},
				})
				if err != nil {
					t.Fatalf("BuildColumnPart: %v", err)
				}
				img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
					Dictionaries:              map[string]map[string]int64{"s": dict},
					PerColumnDictionaryBlocks: perCol,
				})
				if err != nil {
					t.Fatalf("BuildColumnPartImage: %v", err)
				}
				parsed, err := ParseColumnPartImage(img.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage: %v", err)
				}
				decoded, err := parsed.DictionariesForModes(map[string]DictionaryDecodeMode{
					"s": {FlatValuesByCode: true},
				})
				if err != nil {
					t.Fatalf("DictionariesForModes: %v", err)
				}
				flat, ok := decoded.FlatValuesByCode["s"]
				if !ok {
					t.Fatalf("missing FlatValuesByCode[s]")
				}
				if flat.AllASCII != tc.wantASCII || flat.ValidUTF8 != tc.wantUTF8 {
					t.Fatalf("FlatDictionary=(AllASCII=%v, ValidUTF8=%v) want (%v, %v)",
						flat.AllASCII, flat.ValidUTF8, tc.wantASCII, tc.wantUTF8)
				}
				if !flat.ValidUTF8Known {
					t.Fatalf("expected ValidUTF8Known=true when SkipUTF8Validation=false")
				}
			})
		}
	}
}

func TestFlatDictionarySkipUTF8Validation_LazyAndV1V2(t *testing.T) {
	cases := []struct {
		name      string
		values    []string
		wantASCII bool
		wantUTF8  bool
	}{
		{name: "pure_ascii", values: []string{"", "alpha", "https://example.org/a/b", "zeta"}, wantASCII: true, wantUTF8: true},
		{name: "valid_mixed_utf8", values: []string{"alpha", "café", "日本語", "rocket-🚀"}, wantASCII: false, wantUTF8: true},
		{name: "invalid_utf8_single", values: []string{"alpha", "bad-\xff-entry", "zeta"}, wantASCII: false, wantUTF8: false},
		{name: "invalid_utf8_split_boundary", values: []string{"aaa\xc3", "\xa9bbb", "zzz"}, wantASCII: false, wantUTF8: false},
	}

	for _, perCol := range []bool{false, true} {
		verLabel := "v1"
		if perCol {
			verLabel = "v2"
		}
		for _, tc := range cases {
			t.Run(verLabel+"/"+tc.name, func(t *testing.T) {
				rows := len(tc.values)
				ids := make([]int64, rows)
				codes := make([]int64, rows)
				dict := make(map[string]int64, rows)
				for i, v := range tc.values {
					ids[i] = int64(i + 1)
					codes[i] = int64(i)
					dict[v] = int64(i)
				}
				opts := Options{
					SchemaVersion: 1,
					SchemaMode:    ColumnSchemaFixed,
					Columns: []ColumnDefinition{
						{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
						{Name: "s", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(rows)},
					},
					LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
					SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
					PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
				}
				part, err := BuildColumnPart(7510, opts, Batch{
					Rows:    rows,
					Columns: map[string][]int64{"id": ids, "s": codes},
				})
				if err != nil {
					t.Fatalf("BuildColumnPart: %v", err)
				}
				img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
					Dictionaries:              map[string]map[string]int64{"s": dict},
					PerColumnDictionaryBlocks: perCol,
				})
				if err != nil {
					t.Fatalf("BuildColumnPartImage: %v", err)
				}
				parsed, err := ParseColumnPartImage(img.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage: %v", err)
				}
				decoded, err := parsed.DictionariesForModes(map[string]DictionaryDecodeMode{
					"s": {FlatValuesByCode: true, SkipUTF8Validation: true},
				})
				if err != nil {
					t.Fatalf("DictionariesForModes: %v", err)
				}
				flat, ok := decoded.FlatValuesByCode["s"]
				if !ok {
					t.Fatalf("missing FlatValuesByCode[s]")
				}
				if flat.AllASCII != tc.wantASCII {
					t.Fatalf("AllASCII=%v want %v", flat.AllASCII, tc.wantASCII)
				}
				if tc.wantASCII {
					if !flat.ValidUTF8 || !flat.ValidUTF8Known {
						t.Fatalf("pure ASCII must report ValidUTF8=true, ValidUTF8Known=true; got (%v, %v)", flat.ValidUTF8, flat.ValidUTF8Known)
					}
				} else {
					if flat.ValidUTF8 || flat.ValidUTF8Known {
						t.Fatalf("non-ASCII with SkipUTF8Validation=true must defer validation; got ValidUTF8=%v ValidUTF8Known=%v", flat.ValidUTF8, flat.ValidUTF8Known)
					}
				}
				gotValid := flat.EnsureValidUTF8()
				if gotValid != tc.wantUTF8 || flat.ValidUTF8 != tc.wantUTF8 || !flat.ValidUTF8Known {
					t.Fatalf("after EnsureValidUTF8: got=%v ValidUTF8=%v Known=%v want %v", gotValid, flat.ValidUTF8, flat.ValidUTF8Known, tc.wantUTF8)
				}
			})
		}
	}
}

func BenchmarkFlatDictionaryDecode_NonASCII_UTF8Validation(b *testing.B) {
	const n = 32768
	entries := make([]string, n)
	for i := 0; i < n; i++ {
		if i%3 == 0 {
			entries[i] = fmt.Sprintf("https://example.org/日本語/café/item-%06d?q=🚀", i)
		} else {
			entries[i] = fmt.Sprintf("https://cdn.example.org/p/%03d/doc-%06d.html?v=%d", i%128, i, i%997)
		}
	}
	block := buildDenseDictBlockForTest(entries)

	b.Run("EagerUTF8", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{
				FlatValuesByCode:   true,
				SkipUTF8Validation: false,
			}, &out); err != nil {
				b.Fatal(err)
			}
			if !out.FlatValuesByCode["url"].ValidUTF8 {
				b.Fatal("expected ValidUTF8=true")
			}
		}
	})

	b.Run("SkipUTF8Validation", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{
				FlatValuesByCode:   true,
				SkipUTF8Validation: true,
			}, &out); err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].AllASCII {
				b.Fatal("expected AllASCII=false")
			}
		}
	})
}

func TestDecodeIndexedFSSTDictionaryColumnBlock_RejectsOversizedEntryCount(t *testing.T) {
	// Malformed 10-byte FSST dictionary: total_str_bytes=0, table_len=1, empty table=0x00,
	// paired with a huge entryCount (1<<30) that must fail before allocating entry slices/maps.
	block := make([]byte, 10)
	block[8] = 1
	block[9] = 0
	out := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	err := DecodeIndexedFSSTDictionaryColumnBlock("col", block, 1<<30, DictionaryDecodeMode{
		Forward:          true,
		Reverse:          true,
		ValuesByCode:     true,
		FlatValuesByCode: true,
	}, &out)
	if err == nil || !strings.Contains(err.Error(), "truncated fsst dictionary") {
		t.Fatalf("err=%v want truncated fsst dictionary error", err)
	}
	// Empty dictionary must remain valid.
	if err := DecodeIndexedFSSTDictionaryColumnBlock("col", nil, 0, DictionaryDecodeMode{ValuesByCode: true}, &out); err != nil {
		t.Fatalf("empty fsst dict decode: %v", err)
	}
	if len(out.ValuesByCode["col"]) != 0 {
		t.Fatalf("empty fsst dict len=%d want 0", len(out.ValuesByCode["col"]))
	}
}
