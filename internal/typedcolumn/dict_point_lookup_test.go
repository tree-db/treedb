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

	// 8. ExtractDictionaryColumnBlockWithReserve rejects compressed blocks
	// BEFORE decompression when budget is too small, and succeeds cleanly when
	// budget suffices.
	compVals := make([]string, 512)
	for i := range compVals {
		compVals[i] = fmt.Sprintf("https://compress-budget.example/path/%05d/%s", i, strings.Repeat("x", 40))
	}
	compImg := buildDictPointTestImage(t, "URL", compVals, ColumnPartImageOptions{
		PerColumnDictionaryBlocks:       true,
		DictionarySectionCompression:    CompressionZSTD,
		DictionarySectionCompressionSet: true,
	})
	var curReserved int64
	budget := int64(64)
	reserveFn := func(delta int64) bool {
		if curReserved+delta > budget {
			return false
		}
		curReserved += delta
		return true
	}
	releaseFn := func(delta int64) {
		curReserved -= delta
	}
	_, bytesBefore := RawDictPointLookupStatsSnapshot()
	if _, _, err := compImg.ExtractDictionaryColumnBlockWithReserve("URL", uint32(len(compVals)), reserveFn, releaseFn); !errors.Is(err, ErrDictPointLookupBudgetExceeded) {
		t.Fatalf("expected ErrDictPointLookupBudgetExceeded on tight decompression budget, got %v", err)
	}
	_, bytesAfter := RawDictPointLookupStatsSnapshot()
	if bytesAfter != bytesBefore {
		t.Fatalf("expected zero bytes decompressed on budget rejection, delta=%d", bytesAfter-bytesBefore)
	}
	if curReserved != 0 {
		t.Fatalf("expected zero net reserved bytes after budget rejection, got %d", curReserved)
	}
	budget = 1 << 20
	compRB, compReserved, err := compImg.ExtractDictionaryColumnBlockWithReserve("URL", uint32(len(compVals)), reserveFn, releaseFn)
	if err != nil {
		t.Fatalf("ExtractDictionaryColumnBlockWithReserve sufficient budget: %v", err)
	}
	if compReserved <= 0 || curReserved != compReserved {
		t.Fatalf("expected positive reserved bytes matching tracker: reserved=%d cur=%d", compReserved, curReserved)
	}
	compRB.Release()
	releaseFn(compReserved)
	if curReserved != 0 {
		t.Fatalf("expected zero net reserved bytes after release, got %d", curReserved)
	}

	// 9. LookupValuesByCodesWithReserve rolls back all reserved bytes on budget
	// exhaustion AND on corruption error.
	budget = 250
	if _, _, err := longRB.LookupValuesByCodesWithReserve([]uint32{0, 1, 2}, true, reserveFn, releaseFn); !errors.Is(err, ErrDictPointLookupBudgetExceeded) {
		t.Fatalf("expected ErrDictPointLookupBudgetExceeded from WithReserve, got %v", err)
	}
	if curReserved != 0 {
		t.Fatalf("expected zero leaked reserved bytes after LookupValuesByCodesWithReserve budget rejection, got %d", curReserved)
	}
	budget = 1 << 20
	if _, _, err := trunc.LookupValuesByCodesWithReserve([]uint32{0}, true, reserveFn, releaseFn); err == nil {
		t.Fatalf("expected corruption error from truncated block")
	}
	if curReserved != 0 {
		t.Fatalf("expected zero leaked reserved bytes after LookupValuesByCodesWithReserve corruption error, got %d", curReserved)
	}

	// 10. Unsorted Dense and FSST blocks with corrupt trailing bytes must NOT
	// mark Validated=true when LookupCodesBySortedStrings(..., false) fails on
	// the unsorted retry, so a subsequent LookupValuesByCodes([]uint32{0}, false)
	// still fails closed instead of early-stopping before the corrupt tail.
	var corruptUnsortedDense columnPartImageEncoder
	corruptUnsortedDense.str("zzz")
	corruptUnsortedDense.str("aaa")
	corruptUnsortedDense.str("mmm")
	corruptDenseBytes := append(bytes.Clone(corruptUnsortedDense.bytes()), 0xDE, 0xAD)
	rbCorruptDense := &RawDictionaryColumnBlock{
		Name:    "u",
		Entries: 3,
		Format:  RawDictBlockDense,
		Data:    corruptDenseBytes,
	}
	if _, err := rbCorruptDense.LookupCodesBySortedStrings([]string{"aaa"}, false); err == nil {
		t.Fatalf("expected corrupt unsorted dense block to fail LookupCodesBySortedStrings")
	}
	if rbCorruptDense.Validated {
		t.Fatalf("corrupt unsorted dense block was falsely marked Validated=true")
	}
	if _, err := rbCorruptDense.LookupValuesByCodes([]uint32{0}, false); err == nil {
		t.Fatalf("expected subsequent LookupValuesByCodes on corrupt dense block to still fail closed")
	}

	unsortedFSSTVals := make([]string, 64)
	var unsortedFSSTTotal uint64
	for i := range unsortedFSSTVals {
		// Reverse order so entry 0 > entry 1 triggers unsorted retry!
		unsortedFSSTVals[i] = fmt.Sprintf("https://unsorted.example/item/%04d/payload", 63-i)
		unsortedFSSTTotal += uint64(len(unsortedFSSTVals[i]))
	}
	unsortedFSSTBuf, ok := encodeFSSTDictionaryBlock(nil, unsortedFSSTVals, unsortedFSSTTotal, 0)
	if !ok {
		t.Fatalf("encodeFSSTDictionaryBlock unsorted failed")
	}
	corruptFSSTBytes := append(bytes.Clone(unsortedFSSTBuf), 0xBA, 0xAD)
	rbCorruptFSST := &RawDictionaryColumnBlock{
		Name:    "u",
		Entries: len(unsortedFSSTVals),
		Format:  RawDictBlockFSST,
		Data:    corruptFSSTBytes,
	}
	if _, err := rbCorruptFSST.LookupCodesBySortedStrings([]string{unsortedFSSTVals[len(unsortedFSSTVals)-1]}, false); err == nil {
		t.Fatalf("expected corrupt unsorted fsst block to fail LookupCodesBySortedStrings")
	}
	if rbCorruptFSST.Validated {
		t.Fatalf("corrupt unsorted fsst block was falsely marked Validated=true")
	}
	if _, err := rbCorruptFSST.LookupValuesByCodes([]uint32{0}, false); err == nil {
		t.Fatalf("expected subsequent LookupValuesByCodes on corrupt fsst block to still fail closed")
	}
}

func TestRawDictionaryColumnBlock_DecodeFlatDictionary(t *testing.T) {
	vals := make([]string, 300)
	vals[0] = ""
	for i := 1; i < len(vals); i++ {
		vals[i] = fmt.Sprintf("https://flat-decode.example/v1/resource/%05d/item.html", i)
	}

	configs := []struct {
		name string
		opts ColumnPartImageOptions
	}{
		{
			name: "indexed_uncompressed",
			opts: ColumnPartImageOptions{PerColumnDictionaryBlocks: true},
		},
		{
			name: "indexed_zstd",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionZSTD,
				DictionarySectionCompressionSet: true,
			},
		},
		{
			name: "indexed_minlz",
			opts: ColumnPartImageOptions{
				PerColumnDictionaryBlocks:       true,
				DictionarySectionCompression:    CompressionMinLZ,
				DictionarySectionCompressionSet: true,
			},
		},
	}

	for _, tc := range configs {
		t.Run(tc.name, func(t *testing.T) {
			img := buildDictPointTestImage(t, "URL", vals, tc.opts)
			rb, err := img.ExtractDictionaryColumnBlock("URL", uint32(len(vals)))
			if err != nil {
				t.Fatalf("ExtractDictionaryColumnBlock: %v", err)
			}
			defer rb.Release()
			if est := rb.EstimatedFlatBytes(); est <= 0 {
				t.Fatalf("expected positive EstimatedFlatBytes, got %d", est)
			}
			flat, fallback, err := rb.DecodeFlatDictionary(true, true)
			if err != nil {
				t.Fatalf("DecodeFlatDictionary: %v", err)
			}
			if len(fallback) != 0 {
				t.Fatalf("expected flat output, got fallback len=%d", len(fallback))
			}
			if flat.Len() != len(vals) || !flat.StrictlyAscending || !rb.Validated || !rb.StrictlyAscending {
				t.Fatalf("unexpected flat metadata: len=%d strict=%v rb.Validated=%v rb.Strict=%v",
					flat.Len(), flat.StrictlyAscending, rb.Validated, rb.StrictlyAscending)
			}
			for i, want := range vals {
				got := string(flat.Arena[flat.Offsets[i]:flat.Offsets[i+1]])
				if got != want {
					t.Fatalf("entry %d got %q want %q", i, got, want)
				}
			}
			targets := []string{"", vals[1], vals[150], vals[299], "https://zzz.missing"}
			codes := LookupFlatSortedDictCodes(flat.Arena, flat.Offsets, targets)
			wantCodes := []int32{0, 1, 150, 299, -1}
			for i, w := range wantCodes {
				if codes[i] != w {
					t.Fatalf("LookupFlatSortedDictCodes[%d]=%d want %d", i, codes[i], w)
				}
			}
		})
	}

	// Verify FSST + Dense + IndexedRaw formats decode cleanly to FlatDictionary.
	fsstVals := make([]string, 64)
	var fsstTotal uint64
	for i := range fsstVals {
		fsstVals[i] = fmt.Sprintf("https://fsst-flat.example/path/%04d/page", i)
		fsstTotal += uint64(len(fsstVals[i]))
	}
	fsstBuf, ok := encodeFSSTDictionaryBlock(nil, fsstVals, fsstTotal, 0)
	if !ok {
		t.Fatalf("encodeFSSTDictionaryBlock failed")
	}
	fsstRB := &RawDictionaryColumnBlock{Name: "u", Entries: len(fsstVals), Format: RawDictBlockFSST, Data: fsstBuf}
	if est := fsstRB.EstimatedFlatBytes(); est <= 0 {
		t.Fatalf("expected positive FSST EstimatedFlatBytes, got %d", est)
	}
	fsstFlat, _, err := fsstRB.DecodeFlatDictionary(true, true)
	if err != nil {
		t.Fatalf("fsst DecodeFlatDictionary: %v", err)
	}
	if fsstFlat.Len() != len(fsstVals) || !fsstFlat.StrictlyAscending {
		t.Fatalf("unexpected fsst flat: len=%d strict=%v", fsstFlat.Len(), fsstFlat.StrictlyAscending)
	}

	// Non-ascending dense block must fail closed when requireStrictlyAscending=true.
	var badDense columnPartImageEncoder
	badDense.str("zzz")
	badDense.str("aaa")
	badRB := &RawDictionaryColumnBlock{Name: "u", Entries: 2, Format: RawDictBlockDense, Data: badDense.bytes()}
	if _, _, err := badRB.DecodeFlatDictionary(true, true); err == nil {
		t.Fatalf("expected non-ascending dense block to fail DecodeFlatDictionary(true, true)")
	}

	// Out-of-order raw block: values are strictly ascending by code, but stored
	// in reverse code order. Verify EstimatedFlatBytes accounts for peak
	// reordering overhead (staging arena + []string + seen bitmap + final flat)
	// and DecodeFlatDictionary reorders cleanly into code order.
	rawVals := []string{"alpha", "beta", "gamma", "omega"}
	var outOfOrderRaw columnPartImageEncoder
	var rawStrBytes int64
	for code := len(rawVals) - 1; code >= 0; code-- {
		outOfOrderRaw.i64(int64(code))
		outOfOrderRaw.str(rawVals[code])
		rawStrBytes += int64(len(rawVals[code]))
	}
	rawRB := &RawDictionaryColumnBlock{
		Name:    "u",
		Entries: len(rawVals),
		Format:  RawDictBlockIndexedRaw,
		Data:    outOfOrderRaw.bytes(),
	}
	minPeak := 2*rawStrBytes + int64(len(rawVals)+1)*4 + int64(len(rawVals))*17
	if est := rawRB.EstimatedFlatBytes(); est < minPeak {
		t.Fatalf("raw EstimatedFlatBytes=%d < conservative peak=%d", est, minPeak)
	}
	rawFlat, _, err := rawRB.DecodeFlatDictionary(true, true)
	if err != nil {
		t.Fatalf("out-of-order raw DecodeFlatDictionary: %v", err)
	}
	if rawFlat.Len() != len(rawVals) || !rawFlat.StrictlyAscending {
		t.Fatalf("unexpected raw flat: len=%d strict=%v", rawFlat.Len(), rawFlat.StrictlyAscending)
	}
	for i, want := range rawVals {
		if got := string(rawFlat.Arena[rawFlat.Offsets[i]:rawFlat.Offsets[i+1]]); got != want {
			t.Fatalf("raw flat[%d]=%q want %q", i, got, want)
		}
	}
}
