package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

func buildDictPointTestImage(t *testing.T, colName string, dictVals []string, opts ColumnPartImageOptions) ColumnPartImage {
	t.Helper()
	rows := max(len(dictVals), 16)
	ids := make([]int64, rows)
	codes := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
		if len(dictVals) > 0 {
			codes[r] = int64(r % len(dictVals))
		}
	}
	part, err := BuildColumnPart(77, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: colName, Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 128},
	}, Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":    ids,
			colName: codes,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	dict := make(map[string]int64, len(dictVals))
	for i, s := range dictVals {
		dict[s] = int64(i)
	}
	opts.Dictionaries = map[string]map[string]int64{
		colName: dict,
		"other": {"a": 0, "b": 1, "c": 2},
	}
	img, err := BuildColumnPartImage(part, opts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	return img
}

func TestRawDictionaryPointLookup_AllFormatsAndCompressions(t *testing.T) {
	// Generate sorted URL-like strings exercising shared prefixes, empty string,
	// short/long strings, and UTF-8.
	vals := make([]string, 0, 1200)
	vals = append(vals, "", "a", "ab", "abc", "abd")
	for i := 0; i < 1190; i++ {
		vals = append(vals, fmt.Sprintf("https://example.com/path/segment-%02d/page-%04d?q=%s", i/40, i, strings.Repeat("x", i%17)))
	}
	vals = append(vals, "zzz-café-日本語", "zzzz-last")
	sort.Strings(vals)

	cases := []struct {
		name string
		opts ColumnPartImageOptions
	}{
		{
			name: "V2_FrontCoded_None",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionNone,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "V2_FrontCoded_ZSTD",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionZSTD,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "V2_FrontCoded_LZ4",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionLZ4,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "V2_FrontCoded_MinLZ",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionMinLZ,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "V2_FrontCoded_Snappy",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionSnappy,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "V2_FSST_AllowFSST_ZSTD",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionZSTD,
				DictionarySectionCompressionSet: true,
				AllowFSSTDictionaries:           true,
			},
		},
		{
			name: "V1_LegacyDense_None",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       false,
				DictionarySectionCompression:    CompressionNone,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "V1_LegacyDense_ZSTD",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       false,
				DictionarySectionCompression:    CompressionZSTD,
				DictionarySectionCompressionSet: true,
			},
		},
	}

	queryCodes := []uint32{0, 1, 2, 3, 4, 5, 17, 17, 500, uint32(len(vals) - 2), uint32(len(vals) - 1)}
	// Mix of present and absent strings (before min, between entries, prefix/superstring, after max).
	queryStrings := []string{
		"",
		"a",
		"aa",
		"ab",
		"aba",
		"abc",
		"abcd",
		"abd",
		vals[10],
		vals[10] + "!",
		vals[len(vals)/2],
		vals[len(vals)-1],
		"zzzzz-after-max",
	}
	sort.Strings(queryStrings)

	wantStringToCode := make(map[string]int32, len(vals))
	for i, s := range vals {
		wantStringToCode[s] = int32(i)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			img := buildDictPointTestImage(t, "URL", vals, tc.opts)
			rb, err := img.ExtractDictionaryColumnBlock("URL", uint32(len(vals)))
			if err != nil {
				t.Fatalf("ExtractDictionaryColumnBlock: %v", err)
			}
			defer rb.Release()

			// Pass 1 (unvalidated): LookupValuesByCodes validates the whole block.
			gotVals, err := rb.LookupValuesByCodes(queryCodes, true)
			if err != nil {
				t.Fatalf("LookupValuesByCodes pass 1: %v", err)
			}
			for _, c := range queryCodes {
				if gotVals[c] != vals[c] {
					t.Fatalf("code %d got %q want %q", c, gotVals[c], vals[c])
				}
			}
			if !rb.Validated || !rb.StrictlyAscending {
				t.Fatalf("expected Validated=true StrictlyAscending=true, got %v/%v", rb.Validated, rb.StrictlyAscending)
			}

			// Pass 2 (validated early-stop): LookupValuesByCodes with small prefix.
			gotSmall, err := rb.LookupValuesByCodes([]uint32{0, 2}, true)
			if err != nil {
				t.Fatalf("LookupValuesByCodes pass 2: %v", err)
			}
			if gotSmall[0] != vals[0] || gotSmall[2] != vals[2] {
				t.Fatalf("pass 2 mismatch: %v", gotSmall)
			}

			// Pass 3 (validated): LookupCodesBySortedStrings.
			gotCodes, err := rb.LookupCodesBySortedStrings(queryStrings, true)
			if err != nil {
				t.Fatalf("LookupCodesBySortedStrings (validated): %v", err)
			}
			for i, s := range queryStrings {
				want, ok := wantStringToCode[s]
				if !ok {
					want = -1
				}
				if gotCodes[i] != want {
					t.Fatalf("target %q got code %d want %d", s, gotCodes[i], want)
				}
			}

			// Pass 4 (fresh unvalidated block): LookupCodesBySortedStrings directly.
			rb2, err := img.ExtractDictionaryColumnBlock("URL", uint32(len(vals)))
			if err != nil {
				t.Fatalf("ExtractDictionaryColumnBlock 2: %v", err)
			}
			defer rb2.Release()
			gotCodes2, err := rb2.LookupCodesBySortedStrings(queryStrings, true)
			if err != nil {
				t.Fatalf("LookupCodesBySortedStrings (unvalidated): %v", err)
			}
			for i, s := range queryStrings {
				want, ok := wantStringToCode[s]
				if !ok {
					want = -1
				}
				if gotCodes2[i] != want {
					t.Fatalf("unvalidated target %q got code %d want %d", s, gotCodes2[i], want)
				}
			}
		})
	}
}

func TestRawDictionaryPointLookup_DenseFSSTAndRawBlockDirect(t *testing.T) {
	vals := []string{"", "alpha", "alphabet", "beta", "gamma", "omega"}
	queryStrings := []string{"", "a", "alpha", "alphab", "alphabet", "beta", "delta", "omega", "zeta"}
	wantCode := func(s string) int32 {
		for i, v := range vals {
			if v == s {
				return int32(i)
			}
		}
		return -1
	}

	// 1. Dense block.
	var denseEnc columnPartImageEncoder
	for _, s := range vals {
		denseEnc.str(s)
	}
	denseBlock := &RawDictionaryColumnBlock{
		Name:    "c",
		Entries: len(vals),
		Format:  RawDictBlockDense,
		Data:    denseEnc.bytes(),
	}
	gotCodes, err := denseBlock.LookupCodesBySortedStrings(queryStrings, true)
	if err != nil {
		t.Fatalf("dense LookupCodesBySortedStrings: %v", err)
	}
	for i, s := range queryStrings {
		if gotCodes[i] != wantCode(s) {
			t.Fatalf("dense %q got %d want %d", s, gotCodes[i], wantCode(s))
		}
	}

	// 2. IndexedRaw block (out-of-order stored codes).
	var rawEnc columnPartImageEncoder
	for i := len(vals) - 1; i >= 0; i-- {
		rawEnc.i64(int64(i))
		rawEnc.str(vals[i])
	}
	rawBlock := &RawDictionaryColumnBlock{
		Name:    "c",
		Entries: len(vals),
		Format:  RawDictBlockIndexedRaw,
		Data:    rawEnc.bytes(),
	}
	gotVals, err := rawBlock.LookupValuesByCodes([]uint32{0, 2, 5}, true)
	if err != nil {
		t.Fatalf("raw LookupValuesByCodes: %v", err)
	}
	if gotVals[0] != "" || gotVals[2] != "alphabet" || gotVals[5] != "omega" {
		t.Fatalf("raw LookupValuesByCodes mismatch: %v", gotVals)
	}
	gotRawCodes, err := rawBlock.LookupCodesBySortedStrings(queryStrings, true)
	if err != nil {
		t.Fatalf("raw LookupCodesBySortedStrings: %v", err)
	}
	for i, s := range queryStrings {
		if gotRawCodes[i] != wantCode(s) {
			t.Fatalf("raw %q got %d want %d", s, gotRawCodes[i], wantCode(s))
		}
	}

	// 3. Front-coded block with intentionally under-reported shared prefix!
	// Verifies our 1-byte guard in shared < prevLCP stays 100% exact.
	fcVals := []string{"abca", "abcb", "abcz", "abd"}
	var totalBytes uint64
	for _, s := range fcVals {
		totalBytes += uint64(len(s))
	}
	fcBuf := binary.LittleEndian.AppendUint64(nil, totalBytes)
	// Entry 0: "abca" (shared=0, suffix="abca")
	fcBuf = binary.AppendUvarint(fcBuf, 0)
	fcBuf = binary.AppendUvarint(fcBuf, 4)
	fcBuf = append(fcBuf, "abca"...)
	// Entry 1: "abcb" with intentionally under-reported shared=1 (true LCP is 3!)
	fcBuf = binary.AppendUvarint(fcBuf, 1)
	fcBuf = binary.AppendUvarint(fcBuf, 3)
	fcBuf = append(fcBuf, "bcb"...)
	// Entry 2: "abcz" (shared=3, suffix="z")
	fcBuf = binary.AppendUvarint(fcBuf, 3)
	fcBuf = binary.AppendUvarint(fcBuf, 1)
	fcBuf = append(fcBuf, "z"...)
	// Entry 3: "abd" (shared=2, suffix="d")
	fcBuf = binary.AppendUvarint(fcBuf, 2)
	fcBuf = binary.AppendUvarint(fcBuf, 1)
	fcBuf = append(fcBuf, "d"...)

	fcBlock := &RawDictionaryColumnBlock{
		Name:    "c",
		Entries: len(fcVals),
		Format:  RawDictBlockFrontCoded,
		Data:    fcBuf,
	}
	fcTargets := []string{"abca", "abcb", "abcc", "abcz", "abd"}
	gotFC, err := fcBlock.LookupCodesBySortedStrings(fcTargets, true)
	if err != nil {
		t.Fatalf("under-reported front-coded lookup: %v", err)
	}
	wantFC := []int32{0, 1, -1, 2, 3}
	for i, w := range wantFC {
		if gotFC[i] != w {
			t.Fatalf("under-reported front-coded %q got %d want %d", fcTargets[i], gotFC[i], w)
		}
	}

	// 4. FSST block directly built via encodeFSSTDictionaryBlock.
	fsstVals := make([]string, 256)
	var fsstTotal uint64
	for i := range fsstVals {
		fsstVals[i] = fmt.Sprintf("https://service.internal/api/v1/resource/%04d/details", i)
		fsstTotal += uint64(len(fsstVals[i]))
	}
	fsstBuf, ok := encodeFSSTDictionaryBlock(nil, fsstVals, fsstTotal, 0)
	if !ok {
		t.Fatalf("encodeFSSTDictionaryBlock returned ok=false")
	}
	fsstBlock := &RawDictionaryColumnBlock{
		Name:    "c",
		Entries: len(fsstVals),
		Format:  RawDictBlockFSST,
		Data:    fsstBuf,
	}
	fsstGotVals, err := fsstBlock.LookupValuesByCodes([]uint32{0, 127, 255}, true)
	if err != nil {
		t.Fatalf("fsst LookupValuesByCodes: %v", err)
	}
	if fsstGotVals[0] != fsstVals[0] || fsstGotVals[127] != fsstVals[127] || fsstGotVals[255] != fsstVals[255] {
		t.Fatalf("fsst values mismatch: %v", fsstGotVals)
	}
	fsstTargets := []string{
		"https://service.internal/api/v1/resource/0000/details",
		"https://service.internal/api/v1/resource/0000/missing",
		"https://service.internal/api/v1/resource/0127/details",
		"https://service.internal/api/v1/resource/0255/details",
		"https://service.internal/api/v1/resource/9999/details",
	}
	fsstGotCodes, err := fsstBlock.LookupCodesBySortedStrings(fsstTargets, true)
	if err != nil {
		t.Fatalf("fsst LookupCodesBySortedStrings: %v", err)
	}
	wantFSST := []int32{0, -1, 127, 255, -1}
	for i, w := range wantFSST {
		if fsstGotCodes[i] != w {
			t.Fatalf("fsst target %q got %d want %d", fsstTargets[i], fsstGotCodes[i], w)
		}
	}
}

func TestLookupFlatSortedDictCodes(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	vals := make([]string, 2000)
	for i := range vals {
		vals[i] = fmt.Sprintf("key-%05d-%d", i*3, rng.Intn(10))
	}
	sort.Strings(vals)
	var arena []byte
	offsets := make([]uint32, len(vals)+1)
	offsets64 := make([]uint64, len(vals)+1)
	for i, s := range vals {
		offsets[i] = uint32(len(arena))
		offsets64[i] = uint64(len(arena))
		arena = append(arena, s...)
	}
	offsets[len(vals)] = uint32(len(arena))
	offsets64[len(vals)] = uint64(len(arena))

	targets := []string{"", "key-00000", vals[0], vals[1], vals[500], vals[500] + "z", vals[len(vals)-1], "zzz"}
	sort.Strings(targets)
	want := make([]int32, len(targets))
	for i, tgt := range targets {
		idx := sort.SearchStrings(vals, tgt)
		if idx < len(vals) && vals[idx] == tgt {
			want[i] = int32(idx)
		} else {
			want[i] = -1
		}
	}
	got32 := LookupFlatSortedDictCodes(arena, offsets, targets)
	got64 := LookupFlatSortedDictCodes64(arena, offsets64, targets)
	for i := range want {
		if got32[i] != want[i] || got64[i] != want[i] {
			t.Fatalf("target %q got32=%d got64=%d want=%d", targets[i], got32[i], got64[i], want[i])
		}
	}
}

func TestRawDictionaryPointLookup_FailClosedCorruption(t *testing.T) {
	// 1. Out-of-order (non-ascending) front-coded dictionary rejected when requireStrictlyAscending=true.
	badOrder := []string{"bbb", "aaa"}
	fcData, ok := encodeFrontCodedDictionaryBlock(nil, badOrder, 6, 0)
	if !ok {
		t.Fatalf("encodeFrontCodedDictionaryBlock failed")
	}
	rb := &RawDictionaryColumnBlock{Name: "u", Entries: 2, Format: RawDictBlockFrontCoded, Data: fcData}
	if _, err := rb.LookupValuesByCodes([]uint32{0}, true); err == nil {
		t.Fatalf("expected non-ascending front-coded dictionary to fail closed")
	}
	rb2 := &RawDictionaryColumnBlock{Name: "u", Entries: 2, Format: RawDictBlockFrontCoded, Data: fcData}
	if _, err := rb2.LookupCodesBySortedStrings([]string{"aaa"}, true); err == nil {
		t.Fatalf("expected non-ascending front-coded LookupCodesBySortedStrings to fail closed")
	}

	// 2. Truncated front-coded block fails closed.
	good := []string{"aaa", "aab", "aac"}
	goodFC, ok := encodeFrontCodedDictionaryBlock(nil, good, 9, 0)
	if !ok {
		t.Fatalf("encodeFrontCodedDictionaryBlock failed")
	}
	trunc := &RawDictionaryColumnBlock{Name: "u", Entries: 3, Format: RawDictBlockFrontCoded, Data: goodFC[:len(goodFC)-1]}
	if _, err := trunc.LookupValuesByCodes([]uint32{0}, true); err == nil {
		t.Fatalf("expected truncated front-coded block to fail closed")
	}

	// 3. Trailing bytes fail closed.
	trailing := &RawDictionaryColumnBlock{Name: "u", Entries: 3, Format: RawDictBlockFrontCoded, Data: append(bytes.Clone(goodFC), 0x00)}
	if _, err := trailing.LookupValuesByCodes([]uint32{0}, true); err == nil {
		t.Fatalf("expected trailing bytes to fail closed")
	}

	// 4. Out-of-bounds code fails closed.
	validBlock := &RawDictionaryColumnBlock{Name: "u", Entries: 3, Format: RawDictBlockFrontCoded, Data: goodFC}
	if _, err := validBlock.LookupValuesByCodes([]uint32{3}, true); err == nil {
		t.Fatalf("expected out-of-bounds code to fail closed")
	}

	// 5. Dense non-ascending fails closed.
	var badDense columnPartImageEncoder
	badDense.str("zzz")
	badDense.str("aaa")
	rbDense := &RawDictionaryColumnBlock{Name: "u", Entries: 2, Format: RawDictBlockDense, Data: badDense.bytes()}
	if _, err := rbDense.LookupValuesByCodes([]uint32{0}, true); err == nil {
		t.Fatalf("expected non-ascending dense dictionary to fail closed")
	}

	// 6. Cardinality mismatch on ExtractDictionaryColumnBlock fails closed.
	img := buildDictPointTestImage(t, "URL", []string{"a", "b", "c"}, ColumnPartImageOptions{PerColumnDictionaryBlocks: true})
	if _, err := img.ExtractDictionaryColumnBlock("URL", 4); err == nil {
		t.Fatalf("expected cardinality mismatch to fail closed")
	}
	if _, err := img.ExtractDictionaryColumnBlock("missing_col", 3); err == nil {
		t.Fatalf("expected missing column to fail closed")
	}

	// 7. Bounded point lookup respects maxBytes and returns ErrDictPointLookupBudgetExceeded.
	longVals := []string{
		strings.Repeat("a", 200),
		strings.Repeat("b", 200),
		strings.Repeat("c", 200),
	}
	longImg := buildDictPointTestImage(t, "URL", longVals, ColumnPartImageOptions{PerColumnDictionaryBlocks: true})
	longRB, err := longImg.ExtractDictionaryColumnBlock("URL", 3)
	if err != nil {
		t.Fatalf("ExtractDictionaryColumnBlock long: %v", err)
	}
	defer longRB.Release()
	if _, _, err := longRB.LookupValuesByCodesBounded([]uint32{0, 1, 2}, true, 250); !errors.Is(err, ErrDictPointLookupBudgetExceeded) {
		t.Fatalf("expected ErrDictPointLookupBudgetExceeded, got %v", err)
	}
	gotBounded, usedBytes, err := longRB.LookupValuesByCodesBounded([]uint32{0, 2}, true, 1024)
	if err != nil {
		t.Fatalf("expected sufficient budget to succeed, got %v", err)
	}
	if usedBytes <= 400 || gotBounded[0] != longVals[0] || gotBounded[2] != longVals[2] {
		t.Fatalf("unexpected bounded result: used=%d vals=%v", usedBytes, gotBounded)
	}
}
