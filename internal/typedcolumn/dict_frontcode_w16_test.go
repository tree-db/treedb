package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

func makeW16SortedURLDictValues(n int) []string {
	domains := []string{
		"https://www.example-news.com",
		"https://shop.global-market.org",
		"https://blog.engineering-notes.net",
		"https://cdn.static-content.io",
		"https://docs.cloud-platform.dev",
		"https://search.web-portal.co",
		"https://app.analytics-suite.ai",
		"https://media.stream-edge.tv",
	}
	sections := []string{
		"articles", "products", "categories", "reviews",
		"guides", "search", "trending", "archive",
	}
	words := []string{
		"summer", "winter", "update", "report", "launch", "design", "market", "system",
		"mobile", "server", "client", "stream", "record", "filter", "metric", "schema",
	}
	seen := make(map[string]struct{}, n)
	out := make([]string, 0, n)
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; len(out) < n; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		dom := domains[state%uint64(len(domains))]
		sec := sections[(state>>8)%uint64(len(sections))]
		w1 := words[(state>>16)%uint64(len(words))]
		w2 := words[(state>>24)%uint64(len(words))]
		w3 := words[(state>>32)%uint64(len(words))]
		u := fmt.Sprintf("%s/%s/2026/%s-%s-%s/%06d?utm_source=%s&page=%d",
			dom, sec, w1, w2, w3, i, w2, (i%40)+1)
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	sort.Strings(out)
	return out
}

func makeW16RandomNonPrefixValues(n int) []string {
	rng := rand.New(rand.NewSource(16012026))
	alphabet := "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	seen := make(map[string]struct{}, n)
	out := make([]string, 0, n)
	buf := make([]byte, 32)
	for len(out) < n {
		for i := range buf {
			buf[i] = alphabet[rng.Intn(len(alphabet))]
		}
		s := string(buf)
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func TestW16FrontCodedDictRoundTripAllModesAndAPIs(t *testing.T) {
	// Build a part with 5 dictionary columns exercising every branch:
	// 1. col_single: 1 entry (< 16 -> dense)
	// 2. col_small15: 15 entries (< 16 -> dense)
	// 3. col_urls: 64 sorted URL entries including "" (>= 16 -> front-coded)
	// 4. col_utf8: 48 sorted UTF-8 path entries (>= 16 -> front-coded)
	// 5. col_random: 64 random 12-byte entries (>= 16, <12.5% shrinkage -> dense)
	urlVals := make([]string, 0, 64)
	urlVals = append(urlVals, "")
	urlVals = append(urlVals, makeW16SortedURLDictValues(63)...)

	utf8Vals := make([]string, 48)
	for i := range utf8Vals {
		utf8Vals[i] = fmt.Sprintf("https://example.jp/カテゴリ/日本語パス/記事-%04d-🚀", i)
	}
	sort.Strings(utf8Vals)

	randVals := makeW16RandomNonPrefixValues(64)

	small15Vals := make([]string, 15)
	for i := range small15Vals {
		small15Vals[i] = fmt.Sprintf("https://shared-prefix.example.com/item/%04d", i)
	}

	singleVals := []string{"only_one"}

	colDefs := []ColumnDefinition{
		{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		{Name: "col_single", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(singleVals))},
		{Name: "col_small15", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(small15Vals))},
		{Name: "col_urls", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(urlVals))},
		{Name: "col_utf8", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(utf8Vals))},
		{Name: "col_random", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(randVals))},
	}
	rows := 64
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           colDefs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
	}
	batchCols := map[string][]int64{
		"id":          make([]int64, rows),
		"col_single":  make([]int64, rows),
		"col_small15": make([]int64, rows),
		"col_urls":    make([]int64, rows),
		"col_utf8":    make([]int64, rows),
		"col_random":  make([]int64, rows),
	}
	for r := 0; r < rows; r++ {
		batchCols["id"][r] = int64(r + 1)
		batchCols["col_single"][r] = 0
		batchCols["col_small15"][r] = int64(r % len(small15Vals))
		batchCols["col_urls"][r] = int64(r % len(urlVals))
		batchCols["col_utf8"][r] = int64(r % len(utf8Vals))
		batchCols["col_random"][r] = int64(r % len(randVals))
	}
	part, err := BuildColumnPart(1601, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	makeDictMap := func(vals []string) map[string]int64 {
		m := make(map[string]int64, len(vals))
		for i, v := range vals {
			m[v] = int64(i)
		}
		return m
	}
	dicts := map[string]map[string]int64{
		"col_single":  makeDictMap(singleVals),
		"col_small15": makeDictMap(small15Vals),
		"col_urls":    makeDictMap(urlVals),
		"col_utf8":    makeDictMap(utf8Vals),
		"col_random":  makeDictMap(randVals),
	}
	wantByCol := map[string][]string{
		"col_single":  singleVals,
		"col_small15": small15Vals,
		"col_urls":    urlVals,
		"col_utf8":    utf8Vals,
		"col_random":  randVals,
	}
	wantFlags := map[string]uint16{
		"col_single":  dictionaryIndexedFlagDense,
		"col_small15": dictionaryIndexedFlagDense,
		"col_urls":    dictionaryIndexedFlagFrontCoded,
		"col_utf8":    dictionaryIndexedFlagFrontCoded,
		"col_random":  dictionaryIndexedFlagDense,
	}

	encodeCases := []struct {
		name          string
		compression   Compression
		autoCodec     bool
		profile       AutoCodecProfile
		flagOverrides map[string]uint16
	}{
		{name: "none", compression: CompressionNone},
		{name: "minlz", compression: CompressionMinLZ},
		{name: "zstd", compression: CompressionZSTD},
		{
			name:      "auto_balanced",
			autoCodec: true,
			profile:   AutoCodecBalanced,
			// Under AutoCodecBalanced, col_urls (64 entries) only saves ~8.7%
			// compressed with ZSTD (< 12% same-tier bar), so it stays dense to
			// avoid front-coded unpack CPU, while col_utf8 (-43.3% compressed)
			// still selects front-coding.
			flagOverrides: map[string]uint16{
				"col_urls": dictionaryIndexedFlagDense,
			},
		},
		{name: "auto_density", autoCodec: true, profile: AutoCodecDensity},
	}

	for _, ec := range encodeCases {
		t.Run(ec.name, func(t *testing.T) {
			imgOpts := ColumnPartImageOptions{
				Dictionaries:              dicts,
				SectionCompression:        ec.compression,
				SectionAutoCodec:          ec.autoCodec,
				SectionAutoCodecOptions:   AutoCodecOptions{Profile: ec.profile},
				PerColumnDictionaryBlocks: true,
			}
			img, err := BuildColumnPartImage(part, imgOpts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}

			// Verify exact flags in indexed dictionary table.
			table := i4PerColDictParseTable(t, parsed)
			if len(table) != len(wantFlags) {
				t.Fatalf("table len=%d want %d", len(table), len(wantFlags))
			}
			for _, entry := range table {
				want := wantFlags[entry.name]
				if ov, ok := ec.flagOverrides[entry.name]; ok {
					want = ov
				}
				if got := entry.flags; got != want {
					t.Fatalf("col %s flags=0x%x want 0x%x", entry.name, got, want)
				}
			}

			// 1. Dictionaries (forward map via decodeIndexedDictionarySection)
			fwdAll, err := parsed.Dictionaries()
			if err != nil {
				t.Fatalf("Dictionaries: %v", err)
			}
			for col, wantVals := range wantByCol {
				gotMap := fwdAll[col]
				if len(gotMap) != len(wantVals) {
					t.Fatalf("Dictionaries[%s] len=%d want %d", col, len(gotMap), len(wantVals))
				}
				for code, wantStr := range wantVals {
					if gotCode, ok := gotMap[wantStr]; !ok || gotCode != int64(code) {
						t.Fatalf("Dictionaries[%s][%q] = (%d,%v) want (%d,true)", col, wantStr, gotCode, ok, code)
					}
				}
			}

			// 2. DictionariesForModes across all mode combinations
			modeCases := []struct {
				name string
				mode DictionaryDecodeMode
			}{
				{"flat_only", DictionaryDecodeMode{FlatValuesByCode: true}},
				{"flat_skip_utf8", DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}},
				{"values_by_code", DictionaryDecodeMode{ValuesByCode: true}},
				{"forward_only", DictionaryDecodeMode{Forward: true}},
				{"reverse_only", DictionaryDecodeMode{Reverse: true}},
				{"all_modes", DictionaryDecodeMode{Forward: true, Reverse: true, ValuesByCode: true, FlatValuesByCode: true}},
			}
			for _, mc := range modeCases {
				modes := make(map[string]DictionaryDecodeMode, len(wantByCol))
				for col := range wantByCol {
					modes[col] = mc.mode
				}
				decoded, err := parsed.DictionariesForModes(modes)
				if err != nil {
					t.Fatalf("DictionariesForModes(%s): %v", mc.name, err)
				}
				for col, wantVals := range wantByCol {
					if mc.mode.FlatValuesByCode {
						fd, ok := decoded.FlatValuesByCode[col]
						if !ok || fd.Len() != len(wantVals) {
							t.Fatalf("%s FlatValuesByCode[%s] ok=%v len=%d want %d", mc.name, col, ok, fd.Len(), len(wantVals))
						}
						for code, wantStr := range wantVals {
							gotStr := string(fd.Arena[fd.Offsets[code]:fd.Offsets[code+1]])
							if gotStr != wantStr {
								t.Fatalf("%s FlatValuesByCode[%s][%d]=%q want %q", mc.name, col, code, gotStr, wantStr)
							}
						}
					}
					if mc.mode.ValuesByCode {
						gotSlice := decoded.ValuesByCode[col]
						if len(gotSlice) != len(wantVals) {
							t.Fatalf("%s ValuesByCode[%s] len=%d want %d", mc.name, col, len(gotSlice), len(wantVals))
						}
						for code, wantStr := range wantVals {
							if gotSlice[code] != wantStr {
								t.Fatalf("%s ValuesByCode[%s][%d]=%q want %q", mc.name, col, code, gotSlice[code], wantStr)
							}
						}
					}
					if mc.mode.Forward {
						gotMap := decoded.Forward[col]
						if len(gotMap) != len(wantVals) {
							t.Fatalf("%s Forward[%s] len=%d want %d", mc.name, col, len(gotMap), len(wantVals))
						}
						for code, wantStr := range wantVals {
							if gotCode, ok := gotMap[wantStr]; !ok || gotCode != int64(code) {
								t.Fatalf("%s Forward[%s][%q]=(%d,%v) want (%d,true)", mc.name, col, wantStr, gotCode, ok, code)
							}
						}
					}
					if mc.mode.Reverse {
						gotRev := decoded.Reverse[col]
						if len(gotRev) != len(wantVals) {
							t.Fatalf("%s Reverse[%s] len=%d want %d", mc.name, col, len(gotRev), len(wantVals))
						}
						for code, wantStr := range wantVals {
							if gotRev[int64(code)] != wantStr {
								t.Fatalf("%s Reverse[%s][%d]=%q want %q", mc.name, col, code, gotRev[int64(code)], wantStr)
							}
						}
					}
				}
			}

			// 3. DictionaryEntriesForColumnInto
			var scratch []byte
			for col, wantVals := range wantByCol {
				entries, nextScratch, found, err := parsed.DictionaryEntriesForColumnInto(col, scratch)
				scratch = nextScratch
				if err != nil || !found || len(entries) != len(wantVals) {
					t.Fatalf("DictionaryEntriesForColumnInto(%s): len=%d found=%v err=%v", col, len(entries), found, err)
				}
				for code, wantStr := range wantVals {
					if entries[code].code != int64(code) || entries[code].value != wantStr {
						t.Fatalf("DictionaryEntriesForColumnInto(%s)[%d]=(%d,%q) want (%d,%q)",
							col, code, entries[code].code, entries[code].value, code, wantStr)
					}
				}
			}

			// 4. DictionaryValuesAtCodes (first, middle, last codes)
			for _, probeIdx := range []int{0, 1, 31, 47} {
				req := map[string]int64{
					"col_single":  0,
					"col_small15": int64(probeIdx % len(small15Vals)),
					"col_urls":    int64(probeIdx % len(urlVals)),
					"col_utf8":    int64(probeIdx % len(utf8Vals)),
					"col_random":  int64(probeIdx % len(randVals)),
				}
				gotVals, err := parsed.DictionaryValuesAtCodes(req)
				if err != nil {
					t.Fatalf("DictionaryValuesAtCodes(idx=%d): %v", probeIdx, err)
				}
				for col, code := range req {
					wantStr := wantByCol[col][code]
					if gotVals[col] != wantStr {
						t.Fatalf("DictionaryValuesAtCodes[%s][%d]=%q want %q", col, code, gotVals[col], wantStr)
					}
				}
			}

			// 5. Global-dict cursor extraction (query_ready_global_dict.go)
			var cursorScratch []byte
			for col, wantVals := range wantByCol {
				cursor, nextScratch, found, err := extractPartDictCursorFromImage(parsed, col, cursorScratch)
				cursorScratch = nextScratch
				if err != nil || !found {
					t.Fatalf("extractPartDictCursorFromImage(%s): found=%v err=%v", col, found, err)
				}
				if len(cursor.offs) != len(wantVals) {
					t.Fatalf("cursor(%s) len=%d want %d", col, len(cursor.offs), len(wantVals))
				}
				for code, wantStr := range wantVals {
					if got := string(cursor.entryBytes(code)); got != wantStr {
						t.Fatalf("cursor(%s)[%d]=%q want %q", col, code, got, wantStr)
					}
				}
			}
		})
	}
}

func TestW16FrontCodedDictFailClosedCorruption(t *testing.T) {
	vals := []string{
		"https://example.com/a",
		"https://example.com/ab",
		"https://example.com/abc",
	}
	var totalBytes uint64
	for _, v := range vals {
		totalBytes += uint64(len(v))
	}
	validBlock, ok := encodeFrontCodedDictionaryBlock(nil, vals, totalBytes, 0)
	if !ok {
		t.Fatalf("encodeFrontCodedDictionaryBlock failed")
	}

	// Build targeted corruptions.
	makeCorrupt := func(total uint64, entries [][2]uint64, suffixes []string) []byte {
		b := binary.LittleEndian.AppendUint64(nil, total)
		for i, pair := range entries {
			b = binary.AppendUvarint(b, pair[0])
			b = binary.AppendUvarint(b, pair[1])
			if i < len(suffixes) {
				b = append(b, suffixes[i]...)
			}
		}
		return b
	}

	cases := []struct {
		name    string
		block   []byte
		entries int
		wantSub string
	}{
		{
			name:    "truncated_header",
			block:   validBlock[:4],
			entries: len(vals),
			wantSub: "truncated",
		},
		{
			name:    "total_str_bytes_exceeds_max",
			block:   makeCorrupt(uint64(maxDictionaryDecodedBytes)+1, [][2]uint64{{0, 1}}, []string{"a"}),
			entries: 1,
			wantSub: "exceeds max",
		},
		{
			name:    "tiny_payload_claims_256mib_expansion_cap",
			block:   makeCorrupt(uint64(maxDictionaryDecodedBytes), [][2]uint64{{0, 1}}, []string{"a"}),
			entries: 1,
			wantSub: "exceeds max expansion",
		},
		{
			name:    "entry0_shared_nonzero",
			block:   makeCorrupt(3, [][2]uint64{{1, 2}}, []string{"ab"}),
			entries: 1,
			wantSub: "non-zero shared prefix",
		},
		{
			name:    "shared_exceeds_prev_len",
			block:   makeCorrupt(8, [][2]uint64{{0, 2}, {3, 3}}, []string{"ab", "cde"}),
			entries: 2,
			wantSub: "exceeds previous length",
		},
		{
			name:    "total_str_bytes_too_small",
			block:   makeCorrupt(totalBytes-1, [][2]uint64{{0, uint64(len(vals[0]))}, {21, 1}, {22, 1}}, []string{vals[0], "b", "c"}),
			entries: len(vals),
			wantSub: "overflows total_str_bytes",
		},
		{
			name:    "total_str_bytes_too_large",
			block:   makeCorrupt(totalBytes+5, [][2]uint64{{0, uint64(len(vals[0]))}, {21, 1}, {22, 1}}, []string{vals[0], "b", "c"}),
			entries: len(vals),
			wantSub: "want total_str_bytes",
		},
		{
			name:    "truncated_shared_varint",
			block:   append(binary.LittleEndian.AppendUint64(nil, 1), 0x80),
			entries: 1,
			wantSub: "malformed",
		},
		{
			name:    "truncated_suffix_varint",
			block:   append(binary.LittleEndian.AppendUint64(nil, 1), 0x00, 0x80),
			entries: 1,
			wantSub: "malformed",
		},
		{
			name:    "truncated_suffix_bytes",
			block:   validBlock[:len(validBlock)-1],
			entries: len(vals),
			wantSub: "truncated",
		},
		{
			name:    "trailing_bytes",
			block:   append(append([]byte(nil), validBlock...), 0x00),
			entries: len(vals),
			wantSub: "trailing",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Flat-only fast path
			outFlat := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary)}
			err := decodeIndexedFrontCodedColumnBlockForMode("col", tc.block, tc.entries, DictionaryDecodeMode{FlatValuesByCode: true}, &outFlat)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("flat path err=%v want substring %q", err, tc.wantSub)
			}

			// General path (Forward + ValuesByCode)
			outGen := DecodedDictionaries{
				Forward:          make(map[string]map[string]int64),
				Reverse:          make(map[string]map[int64]string),
				ValuesByCode:     make(map[string][]string),
				FlatValuesByCode: make(map[string]FlatDictionary),
			}
			err = decodeIndexedFrontCodedColumnBlockForMode("col", tc.block, tc.entries, DictionaryDecodeMode{Forward: true, ValuesByCode: true, FlatValuesByCode: true}, &outGen)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("general path err=%v want substring %q", err, tc.wantSub)
			}

			// Point-lookup path
			if tc.entries > 0 {
				_, err = lookupIndexedFrontCodedValueAtCode("col", tc.block, tc.entries, 0)
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("point lookup err=%v want substring %q", err, tc.wantSub)
				}
			}

			// Global-dict cursor path
			_, _, err = buildPartDictCursorFromFrontCodedColumnBytes(tc.block, tc.entries, "col")
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("cursor path err=%v want substring %q", err, tc.wantSub)
			}
		})
	}

	// Duplicate value detection in Forward mode.
	t.Run("duplicate_value_forward", func(t *testing.T) {
		dupVals := []string{"https://example.com/dup", "https://example.com/dup"}
		dupBlock, ok := encodeFrontCodedDictionaryBlock(nil, dupVals, uint64(len(dupVals[0])*2), 0)
		if !ok {
			t.Fatalf("encodeFrontCodedDictionaryBlock dup failed")
		}
		out := DecodedDictionaries{
			Forward:          make(map[string]map[string]int64),
			FlatValuesByCode: make(map[string]FlatDictionary),
		}
		err := decodeIndexedFrontCodedColumnBlockForMode("col", dupBlock, len(dupVals), DictionaryDecodeMode{Forward: true}, &out)
		if err == nil || !strings.Contains(err.Error(), "duplicate dictionary value") {
			t.Fatalf("duplicate forward err=%v want duplicate dictionary value", err)
		}
	})
}

func TestW16FrontCodedDictExpansionCapFallbackAndEstimator(t *testing.T) {
	// 1. >8x expansion dictionary (64 entries sharing a 4 KiB prefix + 4-byte suffix:
	// ~262 KiB raw strings vs ~4.5 KiB front-coded, ~58x expansion) must fall back
	// to dictionaryIndexedFlagDense so decoders never exceed maxFrontCodedDictExpansionRatio.
	sharedPrefix := strings.Repeat("p", 4096)
	highExpVals := make([]string, 64)
	highExpDict := make(map[string]int64, len(highExpVals))
	for i := range highExpVals {
		v := fmt.Sprintf("%s%04d", sharedPrefix, i)
		highExpVals[i] = v
		highExpDict[v] = int64(i)
	}

	// 2. Normal sorted URL dict (~2.5x expansion <= 8x) uses dictionaryIndexedFlagFrontCoded
	// and must have its expanded bound accounted for by EstimateQueryReadyGlobalDictUpperBound.
	urlVals := makeW16SortedURLDictValues(64)
	urlDict := make(map[string]int64, len(urlVals))
	var urlTotalStrBytes int64
	for i, v := range urlVals {
		urlDict[v] = int64(i)
		urlTotalStrBytes += int64(len(v))
	}

	colDefs := []ColumnDefinition{
		{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		{Name: "col_high_exp", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(highExpVals))},
		{Name: "col_urls", Type: ColumnTypeLowCardinalityCode, Cardinality: uint32(len(urlVals))},
	}
	rows := 64
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           colDefs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
	}
	batchCols := map[string][]int64{
		"id":           make([]int64, rows),
		"col_high_exp": make([]int64, rows),
		"col_urls":     make([]int64, rows),
	}
	for r := 0; r < rows; r++ {
		batchCols["id"][r] = int64(r + 1)
		batchCols["col_high_exp"][r] = int64(r % len(highExpVals))
		batchCols["col_urls"][r] = int64(r % len(urlVals))
	}
	part, err := BuildColumnPart(1602, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			"col_high_exp": highExpDict,
			"col_urls":     urlDict,
		},
		SectionCompression:        CompressionMinLZ,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsed, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}

	table := i4PerColDictParseTable(t, parsed)
	byName := make(map[string]indexedDictionaryColumnEntry, len(table))
	for _, e := range table {
		byName[e.name] = e
	}
	if byName["col_high_exp"].flags != dictionaryIndexedFlagDense {
		t.Fatalf("col_high_exp flags=0x%x want dense (0x%x) due to >%dx expansion cap",
			byName["col_high_exp"].flags, dictionaryIndexedFlagDense, maxFrontCodedDictExpansionRatio)
	}
	if byName["col_urls"].flags != dictionaryIndexedFlagFrontCoded {
		t.Fatalf("col_urls flags=0x%x want front-coded (0x%x)", byName["col_urls"].flags, dictionaryIndexedFlagFrontCoded)
	}

	// Verify round-trip parity for both columns.
	decoded, err := parsed.DictionariesForModes(map[string]DictionaryDecodeMode{
		"col_high_exp": {ValuesByCode: true, FlatValuesByCode: true},
		"col_urls":     {ValuesByCode: true, FlatValuesByCode: true},
	})
	if err != nil {
		t.Fatalf("DictionariesForModes: %v", err)
	}
	for i, want := range highExpVals {
		if decoded.ValuesByCode["col_high_exp"][i] != want {
			t.Fatalf("col_high_exp[%d] mismatch", i)
		}
	}
	for i, want := range urlVals {
		if decoded.ValuesByCode["col_urls"][i] != want {
			t.Fatalf("col_urls[%d] mismatch", i)
		}
	}

	// Verify indexedDictionarySectionUncompressedBytes scales front-coded rawLen by
	// maxFrontCodedDictExpansionRatio (+ 4B/entry overhead) so EstimateQueryReadyGlobalDictUpperBound
	// strictly covers reconstructed string bytes.
	sec := i4PerColDictSection(t, parsed)
	v2Raw, ok := indexedDictionarySectionUncompressedBytes(parsed, sec)
	if !ok {
		t.Fatalf("indexedDictionarySectionUncompressedBytes returned ok=false")
	}
	minExpected := int64(byName["col_high_exp"].rawLen) + urlTotalStrBytes + int64(len(urlVals))*4
	if v2Raw < minExpected {
		t.Fatalf("indexedDictionarySectionUncompressedBytes=%d < expanded min=%d", v2Raw, minExpected)
	}
	upper := EstimateQueryReadyGlobalDictUpperBound(parsed)
	if upper < minExpected*2 {
		t.Fatalf("EstimateQueryReadyGlobalDictUpperBound=%d < expected=%d", upper, minExpected*2)
	}
}

func BenchmarkW16FrontCodedDictColdDecode(b *testing.B) {
	const numEntries = 100_000
	vals := makeW16SortedURLDictValues(numEntries)

	// Build raw dense block ([u32 len][bytes]) and compress with ZSTD (pre-W16 baseline).
	var totalStrBytes uint64
	denseSize := 0
	for _, v := range vals {
		totalStrBytes += uint64(len(v))
		denseSize += 4 + len(v)
	}
	denseEnc := columnPartImageEncoder{buf: make([]byte, 0, denseSize)}
	for _, v := range vals {
		denseEnc.str(v)
	}
	denseRaw := denseEnc.bytes()

	zstdEnc, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		b.Fatalf("getAutoCodecZstdEncoder: %v", err)
	}
	denseZSTD := zstdEnc.EncodeAll(denseRaw, nil)
	putAutoCodecZstdEncoder(false, zstdEnc)

	// Build front-coded block and compress with AutoCodecBalanced.
	frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, vals, totalStrBytes, 0)
	if !ok {
		b.Fatalf("encodeFrontCodedDictionaryBlock failed")
	}
	frontCodec, frontEncoded, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		b.Fatalf("EncodeAutoBlock(front-coded): %v", err)
	}

	mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}

	b.Run("DenseRaw_ZSTD", func(b *testing.B) {
		b.SetBytes(int64(totalStrBytes))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			decompressed, _, err := decompressDictionaryColumnBlockInto("url", denseZSTD, CompressionZSTD, len(denseRaw), nil)
			if err != nil {
				b.Fatal(err)
			}
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
			if _, err := decodeIndexedDenseColumnBlockForModeOwned("url", decompressed, numEntries, mode, true, &out); err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].Len() != numEntries {
				b.Fatalf("unexpected len")
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(denseRaw)), "raw_B")
		b.ReportMetric(float64(len(denseZSTD)), "stored_B")
		b.ReportMetric(float64(len(denseZSTD))*100.0/float64(totalStrBytes), "ratio_%")
	})

	b.Run("FrontCoded_MinLZ", func(b *testing.B) {
		b.SetBytes(int64(totalStrBytes))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			decompressed, _, err := decompressDictionaryColumnBlockInto("url", frontEncoded, frontCodec, len(frontRaw), nil)
			if err != nil {
				b.Fatal(err)
			}
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
			if err := decodeIndexedFrontCodedColumnBlockForMode("url", decompressed, numEntries, mode, &out); err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].Len() != numEntries {
				b.Fatalf("unexpected len")
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(frontRaw)), "raw_B")
		b.ReportMetric(float64(len(frontEncoded)), "stored_B")
		b.ReportMetric(float64(len(frontEncoded))*100.0/float64(totalStrBytes), "ratio_%")
	})
}

func BenchmarkDecodeIndexedFrontCodedColumnBlock(b *testing.B) {
	// Representative sorted URL-like dictionary entries (similar to ClickBench URL/Referer).
	const numEntries = 100000
	vals := make([]string, numEntries)
	var totalStrBytes uint64
	for i := 0; i < numEntries; i++ {
		s := fmt.Sprintf("https://example-%04d.org/catalog/items/category-%03d/product-%06d?ref=search&sort=asc", i/250, (i/25)%100, i)
		vals[i] = s
		totalStrBytes += uint64(len(s))
	}
	frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, vals, totalStrBytes, 0)
	if !ok {
		b.Fatalf("encodeFrontCodedDictionaryBlock failed")
	}

	b.Run("FlatOnly_SkipUTF8", func(b *testing.B) {
		mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
		out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
		b.SetBytes(int64(totalStrBytes))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := decodeIndexedFrontCodedColumnBlockForMode("url", frontRaw, numEntries, mode, &out); err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].Len() != numEntries {
				b.Fatalf("unexpected len")
			}
		}
	})

	b.Run("FlatOnly_ValidateUTF8", func(b *testing.B) {
		mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: false}
		out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
		b.SetBytes(int64(totalStrBytes))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := decodeIndexedFrontCodedColumnBlockForMode("url", frontRaw, numEntries, mode, &out); err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].Len() != numEntries {
				b.Fatalf("unexpected len")
			}
		}
	})

	b.Run("FlatAndForward", func(b *testing.B) {
		mode := DictionaryDecodeMode{FlatValuesByCode: true, Forward: true, SkipUTF8Validation: true}
		out := DecodedDictionaries{
			Forward:          make(map[string]map[string]int64, 1),
			FlatValuesByCode: make(map[string]FlatDictionary, 1),
		}
		b.SetBytes(int64(totalStrBytes))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := decodeIndexedFrontCodedColumnBlockForMode("url", frontRaw, numEntries, mode, &out); err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].Len() != numEntries {
				b.Fatalf("unexpected len")
			}
		}
	})

	// Also benchmark decodeIndexedDictionarySectionForModes with a compressed front-coded block.
	frontCodec, frontEncoded, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		b.Fatalf("EncodeAutoBlock(front-coded): %v", err)
	}
	var section []byte
	section = binary.LittleEndian.AppendUint32(section, dictionaryDenseMagic)
	section = binary.LittleEndian.AppendUint16(section, dictionaryIndexedVersion)
	section = binary.LittleEndian.AppendUint16(section, 0)
	section = binary.LittleEndian.AppendUint32(section, 1) // count
	name := "url"
	section = binary.LittleEndian.AppendUint32(section, uint32(len(name)))
	section = append(section, name...)
	section = binary.LittleEndian.AppendUint32(section, uint32(numEntries))
	section = binary.LittleEndian.AppendUint16(section, dictionaryIndexedFlagFrontCoded)
	section = binary.LittleEndian.AppendUint16(section, uint16(frontCodec))
	payloadOff := uint64(len(section) + 24)
	section = binary.LittleEndian.AppendUint64(section, payloadOff)
	section = binary.LittleEndian.AppendUint64(section, uint64(len(frontEncoded)))
	section = binary.LittleEndian.AppendUint64(section, uint64(len(frontRaw)))
	section = append(section, frontEncoded...)
	modes := map[string]DictionaryDecodeMode{
		"url": {FlatValuesByCode: true, SkipUTF8Validation: true},
	}

	b.Run("Section_FlatOnly_SkipUTF8", func(b *testing.B) {
		b.SetBytes(int64(totalStrBytes))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dec := columnPartImageDecoder{data: section, offset: 12}
			out, err := decodeIndexedDictionarySectionForModes(section, &dec, 1, modes, nil)
			if err != nil {
				b.Fatal(err)
			}
			if out.FlatValuesByCode["url"].Len() != numEntries {
				b.Fatalf("unexpected len")
			}
		}
	})
}
