package collections

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

func buildFlatDictForW15BTest(entries []string) ([]byte, []uint32) {
	total := 0
	for _, s := range entries {
		total += len(s)
	}
	arena := make([]byte, 0, total)
	offsets := make([]uint32, len(entries)+1)
	for i, s := range entries {
		arena = append(arena, s...)
		offsets[i+1] = uint32(len(arena))
	}
	return arena, offsets
}

func TestW15BValidateAndCountUTF8RunesParity(t *testing.T) {
	// 1. Pure ASCII across all chunk boundaries (0..72 bytes).
	for n := 0; n <= 72; n++ {
		b := []byte(strings.Repeat("a", n))
		got, ok := validateAndCountUTF8Runes(b)
		if !ok || got != n {
			t.Fatalf("pure ASCII len=%d: got=(%d,%v) want=(%d,true)", n, got, ok, n)
		}
	}

	// 2. Valid multi-byte UTF-8 runes placed at every offset around 8/16/32-byte boundaries.
	samples := []string{
		"é",            // 2-byte U+00E9
		"Ж",            // 2-byte Cyrillic U+0416
		"€",            // 3-byte U+20AC
		"中",            // 3-byte CJK U+4E2D
		"\xef\xbf\xbd", // valid 3-byte U+FFFD replacement char
		"🚀",            // 4-byte U+1F680
		"é€🚀Ж中",        // mixed consecutive multi-byte
	}
	for _, sample := range samples {
		wantSampleRunes := utf8.RuneCountInString(sample)
		for prefixLen := 0; prefixLen <= 40; prefixLen++ {
			for _, suffixLen := range []int{0, 1, 7, 8, 15, 32} {
				s := strings.Repeat("x", prefixLen) + sample + strings.Repeat("y", suffixLen)
				b := []byte(s)
				got, ok := validateAndCountUTF8Runes(b)
				want := prefixLen + wantSampleRunes + suffixLen
				if !ok || got != want {
					t.Fatalf("valid UTF-8 sample=%q prefix=%d suffix=%d: got=(%d,%v) want=(%d,true)",
						sample, prefixLen, suffixLen, got, ok, want)
				}
			}
		}
	}

	// 3. Invalid UTF-8 sequences at every chunk boundary.
	invalidSeqs := []struct {
		name string
		seq  []byte
	}{
		{"stray_cont_80", []byte{0x80}},
		{"stray_cont_bf", []byte{0xbf}},
		{"invalid_lead_c0", []byte{0xc0}},
		{"invalid_lead_c1", []byte{0xc1}},
		{"invalid_lead_f5", []byte{0xf5}},
		{"invalid_lead_fe", []byte{0xfe}},
		{"invalid_lead_ff", []byte{0xff}},
		{"overlong_2b_slash", []byte{0xc0, 0xaf}},
		{"overlong_2b_max", []byte{0xc1, 0xbf}},
		{"overlong_3b", []byte{0xe0, 0x80, 0xaf}},
		{"overlong_3b_edge", []byte{0xe0, 0x9f, 0xbf}},
		{"overlong_4b", []byte{0xf0, 0x80, 0x80, 0xaf}},
		{"overlong_4b_edge", []byte{0xf0, 0x8f, 0xbf, 0xbf}},
		{"surrogate_d800", []byte{0xed, 0xa0, 0x80}},
		{"surrogate_dbff", []byte{0xed, 0xad, 0xbf}},
		{"surrogate_dfff", []byte{0xed, 0xbf, 0xbf}},
		{"above_10ffff", []byte{0xf4, 0x90, 0x80, 0x80}},
		{"trunc_2b", []byte{0xc2}},
		{"trunc_3b_1", []byte{0xe2}},
		{"trunc_3b_2", []byte{0xe2, 0x82}},
		{"trunc_4b_1", []byte{0xf0}},
		{"trunc_4b_2", []byte{0xf0, 0x9f}},
		{"trunc_4b_3", []byte{0xf0, 0x9f, 0x98}},
		{"bad_cont_in_3b", []byte{0xe2, 0x28, 0xa1}},
		{"bad_cont_in_4b", []byte{0xf0, 0x9f, 0x28, 0x80}},
	}
	for _, tc := range invalidSeqs {
		for _, prefixLen := range []int{0, 1, 6, 7, 8, 9, 30, 31, 32, 33} {
			for _, suffixLen := range []int{0, 1, 8} {
				b := make([]byte, 0, prefixLen+len(tc.seq)+suffixLen)
				b = append(b, strings.Repeat("a", prefixLen)...)
				b = append(b, tc.seq...)
				b = append(b, strings.Repeat("b", suffixLen)...)
				if utf8.Valid(b) {
					t.Fatalf("test bug: %s unexpectedly valid", tc.name)
				}
				if _, ok := validateAndCountUTF8Runes(b); ok {
					t.Fatalf("invalid UTF-8 %s prefix=%d suffix=%d was accepted", tc.name, prefixLen, suffixLen)
				}
			}
		}
	}
}

func TestW15BComputeAndValidateDictRuneLensFlatInto(t *testing.T) {
	entries := []string{
		"",
		"https://example.com/path?a=1&b=2",
		"https://example.org/café/naïve",
		"https://shop.jp/商品/🚀/12345678901234567890123456789012",
		"\xef\xbf\xbd", // valid U+FFFD
		strings.Repeat("ascii-segment/", 5) + "тест",
	}
	arena, offsets := buildFlatDictForW15BTest(entries)
	lens, valid := computeAndValidateDictRuneLensFlatInto(arena, offsets, nil)
	if !valid {
		t.Fatalf("expected valid UTF-8 dictionary")
	}
	if len(lens) != len(entries) {
		t.Fatalf("len(lens)=%d want %d", len(lens), len(entries))
	}
	for i, s := range entries {
		want := uint32(utf8.RuneCountInString(s))
		if lens[i] != want {
			t.Fatalf("entry %d (%q): got=%d want=%d", i, s, lens[i], want)
		}
	}

	// Split multi-byte UTF-8 across two adjacent dictionary entries: whole arena
	// would be valid UTF-8, but individual entries are NOT valid UTF-8!
	splitEntries := []string{"https://example.com/\xc3", "\xa9/rest"}
	splitArena, splitOffsets := buildFlatDictForW15BTest(splitEntries)
	if !utf8.Valid(splitArena) {
		t.Fatalf("expected concatenated arena to be valid UTF-8")
	}
	if _, ok := computeAndValidateDictRuneLensFlatInto(splitArena, splitOffsets, nil); ok {
		t.Fatalf("expected split multi-byte rune across entry boundary to fail validation")
	}

	// Malformed offsets must fail cleanly without panicking.
	if _, ok := computeAndValidateDictRuneLensFlatInto(arena, []uint32{0, 10, 5}, nil); ok {
		t.Fatalf("expected non-monotonic offsets to fail")
	}
	if _, ok := computeAndValidateDictRuneLensFlatInto(arena, []uint32{0, uint32(len(arena) + 1)}, nil); ok {
		t.Fatalf("expected out-of-bounds offset to fail")
	}

	// Verify computeRuneLens() atomically sets validUTF8 as a byproduct on both
	// 32-bit and 64-bit offset paths, and handles concurrent callers cleanly.
	dValid := &columnBlockCachedDict{
		dictArena:   arena,
		dictOffsets: offsets,
		allASCII:    false,
	}
	if dValid.validUTF8.Load() != columnBlockDictUTF8Unknown {
		t.Fatalf("initial validUTF8=%d want unknown", dValid.validUTF8.Load())
	}
	gotLens := dValid.computeRuneLens()
	if len(gotLens) != len(entries) {
		t.Fatalf("computeRuneLens len=%d want %d", len(gotLens), len(entries))
	}
	if dValid.validUTF8.Load() != columnBlockDictUTF8Valid || !dValid.isValidUTF8Known() {
		t.Fatalf("computeRuneLens did not mark validUTF8=valid as byproduct")
	}

	dInvalid := &columnBlockCachedDict{
		dictArena:   splitArena,
		dictOffsets: splitOffsets,
		allASCII:    false,
	}
	if got := dInvalid.computeRuneLens(); got != nil {
		t.Fatalf("invalid dict computeRuneLens=%v want nil", got)
	}
	if dInvalid.validUTF8.Load() != columnBlockDictUTF8Invalid {
		t.Fatalf("invalid dict validUTF8=%d want invalid", dInvalid.validUTF8.Load())
	}

	// 64-bit offset path.
	offsets64 := make([]uint64, len(offsets))
	for i, o := range offsets {
		offsets64[i] = uint64(o)
	}
	d64 := &columnBlockCachedDict{
		dictArena:     arena,
		dictOffsets64: offsets64,
		allASCII:      false,
	}
	got64 := d64.computeRuneLens()
	if len(got64) != len(entries) || d64.validUTF8.Load() != columnBlockDictUTF8Valid {
		t.Fatalf("64-bit computeRuneLens failed: len=%d state=%d", len(got64), d64.validUTF8.Load())
	}

	// Concurrent getOrBuildRuneLensUncached under -race.
	dRace := &columnBlockCachedDict{
		dictArena:   arena,
		dictOffsets: offsets,
		allASCII:    false,
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rl := dRace.getOrBuildRuneLensUncached()
			if len(rl) != len(entries) {
				t.Errorf("concurrent runeLens len=%d want %d", len(rl), len(entries))
			}
		}()
	}
	wg.Wait()
	if dRace.validUTF8.Load() != columnBlockDictUTF8Valid {
		t.Fatalf("concurrent dict validUTF8=%d want valid", dRace.validUTF8.Load())
	}
}

func makeW15BURLDictFixture(numEntries int) ([]byte, []uint32) {
	entries := make([]string, numEntries)
	for i := 0; i < numEntries; i++ {
		if i%20 == 0 {
			// 5% valid UTF-8 URLs with non-ASCII paths/queries.
			entries[i] = fmt.Sprintf("https://news.example.org/2026/section-%02d/статья-%06d?q=café&tag=東京", i%50, i)
		} else {
			// 95% pure ASCII URLs (~65-80 bytes).
			entries[i] = fmt.Sprintf("https://www.example-%03d.com/catalog/category-%02d/item-%06d?utm_source=search&ref=%d", i%250, i%40, i, i%997)
		}
	}
	return buildFlatDictForW15BTest(entries)
}

func BenchmarkW15BComputeRuneLens(b *testing.B) {
	arena, offsets := makeW15BURLDictFixture(50000)
	dst := make([]uint32, len(offsets)-1)

	b.Run("LegacyTwoPass_ValidPlusSWAR", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, valid := columnBlockFlatDictClassifyUTF8(arena, offsets)
			if !valid {
				b.Fatal("unexpected invalid UTF-8")
			}
			lens := computeDictRuneLensFlatInto(arena, offsets, dst)
			if len(lens) != len(offsets)-1 {
				b.Fatal("unexpected lens")
			}
		}
	})

	b.Run("FusedSinglePass_W15B", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			lens, valid := computeAndValidateDictRuneLensFlatInto(arena, offsets, dst)
			if !valid || len(lens) != len(offsets)-1 {
				b.Fatal("unexpected invalid UTF-8")
			}
		}
	})
}
