package query

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"unsafe"
	"weak"

	"treedb.dev/collections"
)

func buildTestURLDict(n int, extra []string) *collections.ProjectedColumnSlice {
	arena := make([]byte, 0, n*48)
	offs := make([]uint32, 0, n+1+len(extra))
	offs = append(offs, 0)
	for i := 0; i < n; i++ {
		var s string
		if i < len(extra) {
			s = extra[i]
		} else {
			s = fmt.Sprintf("https://host-%03d.example.org/path/%05d/item?q=alpha_%d", i%250, i, i*17)
		}
		arena = append(arena, s...)
		offs = append(offs, uint32(len(arena)))
	}
	allASCII := true
	for _, b := range arena {
		if b >= 0x80 {
			allASCII = false
			break
		}
	}
	return &collections.ProjectedColumnSlice{
		DictArena:     arena,
		DictOffsets:   offs,
		DictAllASCII:  allASCII,
		DictValidUTF8: true,
		DictImmutable: true,
	}
}

func enableDictTrigramAutoBuildForTest(tb testing.TB) {
	tb.Helper()
	prev := dictTrigramAutoBuildEnabled.Swap(true)
	tb.Cleanup(func() { dictTrigramAutoBuildEnabled.Store(prev) })
}

func TestDictTrigramAutoBuildDefaultOff(t *testing.T) {
	if dictTrigramAutoBuildEnabled.Load() {
		t.Fatal("dictTrigramAutoBuildEnabled must default to false (see #2001)")
	}
	col := buildTestURLDict(2560, []string{"https://rare.example/needle_default_off/hit"})
	lut := make([]uint8, 2560)
	p := &columnarFastPred{kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("needle_default_off"), likePattern: []byte("%needle_default_off%")}
	if hits, ok := tryBuildDictPredLUTWithTrigram(col, p, lut, 2560, nil, 0); ok || hits != 0 {
		t.Fatalf("expected trigram fast path disabled by default, got hits=%d ok=%v", hits, ok)
	}
	if hits := buildDictPredLUT(col, p, lut); hits != 1 {
		t.Fatalf("expected fallback SIMD scan hits=1, got %d", hits)
	}
}

func TestDictTrigramLikeParityAndUnicode(t *testing.T) {
	enableDictTrigramAutoBuildForTest(t)
	extras := []string{
		"https://turk.example/İstanbul/index.html",
		"https://sci.example/300K/kelvin",
		"https://ascii.example/google/search",
		"https://mixed.example/LONG_NEEDLE_777/end",
		"https://short.example/xy",
		"https://unicode.example/straße/ſpecial",
	}
	col := buildTestURLDict(4096, extras)
	colUnindexed := *col
	colUnindexed.DictImmutable = false

	preds := []columnarFastPred{
		{kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("google"), likePattern: []byte("%google%")},
		{kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("no_such_trigram_xyz"), likePattern: []byte("%no_such_trigram_xyz%")},
		{kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("LONG_NEEDLE_777"), likePattern: []byte("%LONG_NEEDLE_777%"), negated: true},
		{kind: colPredDictLike, likeFast: likeFastGeneral, likePattern: []byte("%istanbul%"), caseInsensitive: true},
		{kind: colPredDictLike, likeFast: likeFastGeneral, likePattern: []byte("%300k%"), caseInsensitive: true},
		{kind: colPredDictLike, likeFast: likeFastGeneral, likePattern: []byte("%300k%"), caseInsensitive: true, negated: true},
		{kind: colPredDictLike, likeFast: likeFastGeneral, likePattern: []byte("%host-%/item%"), prefilterLiteral: []byte("host-")},
		{kind: colPredDictLike, likeFast: likeFastPrefix, likeNeedle: []byte("https://sci.example/")},
		{kind: colPredDictLike, likeFast: likeFastSuffix, likeNeedle: []byte("/kelvin")},
		{kind: colPredDictMultiLike, acNeedles: [][]byte{[]byte("google"), []byte("LONG_NEEDLE_777")}},
		{kind: colPredDictMultiLike, acNeedles: [][]byte{[]byte("google"), []byte("LONG_NEEDLE_777")}, negated: true},
		{kind: colPredDictMultiLike, acNeedles: [][]byte{[]byte("google"), []byte("xy")}}, // short needle disables pruning
	}

	// Touch twice to trigger 2nd-touch CSR build.
	lutRef := make([]uint8, 4096)
	lutGot := make([]uint8, 4096)
	for i := range preds {
		p := &preds[i]
		clear(lutRef)
		clear(lutGot)
		_ = buildDictPredLUT(col, p, lutGot)
		clear(lutGot)
		wantHits := buildDictPredLUT(&colUnindexed, p, lutRef)
		gotHits := buildDictPredLUT(col, p, lutGot)
		if gotHits != wantHits {
			t.Fatalf("pred[%d] hits=%d want %d", i, gotHits, wantHits)
		}
		for code := 0; code < 4096; code++ {
			if lutGot[code] != lutRef[code] {
				t.Fatalf("pred[%d] code=%d lut=%d want %d", i, code, lutGot[code], lutRef[code])
			}
		}
	}

	// Codex P1/P2 regressions:
	// 1. ASCII-only dictionary with non-ASCII ILIKE pattern ('K' folds to 'k').
	asciiCol := buildTestURLDict(2560, []string{"https://sci.example/kelvin"})
	if !asciiCol.DictAllASCII {
		t.Fatal("expected asciiCol.DictAllASCII == true")
	}
	asciiRef := *asciiCol
	asciiRef.DictImmutable = false
	pKelvin := &columnarFastPred{
		kind:            colPredDictLike,
		likeFast:        likeFastGeneral,
		likePattern:     []byte("%Kelvin%"),
		caseInsensitive: true,
	}
	clear(lutRef)
	clear(lutGot)
	_ = buildDictPredLUT(asciiCol, pKelvin, lutGot[:2560])
	clear(lutGot)
	wantKelvin := buildDictPredLUT(&asciiRef, pKelvin, lutRef[:2560])
	gotKelvin := buildDictPredLUT(asciiCol, pKelvin, lutGot[:2560])
	if gotKelvin != wantKelvin || gotKelvin == 0 {
		t.Fatalf("ASCII-dict non-ASCII ILIKE hits=%d want=%d (must be > 0)", gotKelvin, wantKelvin)
	}
	// 2. Valid-UTF-8 dictionary with invalid UTF-8 LIKE pattern bytes.
	utfCol := buildTestURLDict(2560, []string{"\uFFFD\uFFFD\uFFFDZabcdef"})
	if !utfCol.DictValidUTF8 {
		t.Fatal("expected utfCol.DictValidUTF8 == true")
	}
	utfRef := *utfCol
	utfRef.DictImmutable = false
	pBadUTF := &columnarFastPred{
		kind:             colPredDictLike,
		likeFast:         likeFastGeneral,
		likePattern:      []byte("%\xff\xff\xff_abcdef%"),
		prefilterLiteral: []byte("abcdef"),
	}
	clear(lutRef)
	clear(lutGot)
	_ = buildDictPredLUT(utfCol, pBadUTF, lutGot[:2560])
	clear(lutGot)
	wantBad := buildDictPredLUT(&utfRef, pBadUTF, lutRef[:2560])
	gotBad := buildDictPredLUT(utfCol, pBadUTF, lutGot[:2560])
	if gotBad != wantBad || gotBad == 0 {
		t.Fatalf("valid-UTF8 dict invalid-UTF8 LIKE hits=%d want=%d (must be > 0)", gotBad, wantBad)
	}

	// 3. Ineligible pattern (e.g. LIKE '%ab%') must never warm or build the cache.
	shortCol := buildTestURLDict(2560, nil)
	shortKey := makeDictTrigramKey(shortCol.DictArena, shortCol.DictOffsets, 2560)
	shortPred := &columnarFastPred{
		kind:        colPredDictLike,
		likeFast:    likeFastContains,
		likeNeedle:  []byte("ab"),
		likePattern: []byte("%ab%"),
	}
	_ = buildDictPredLUT(shortCol, shortPred, lutGot[:2560])
	_ = buildDictPredLUT(shortCol, shortPred, lutGot[:2560])
	sh := globalDictTrigramCache.shardFor(shortKey)
	sh.mu.Lock()
	_, warmed := sh.seen[shortKey]
	_, built := sh.entries[shortKey]
	sh.mu.Unlock()
	if warmed || built {
		t.Fatalf("ineligible pattern warmed=%t built=%t, want false/false", warmed, built)
	}

	// 4. Cold vs warm general LIKE parity with prefilterLiteral on invalid UTF-8 dict.
	rawBad := []byte{0xff, 'a', 'b', 'c', 'd', 'e', 'f'}
	arena := make([]byte, 0, 2560*8)
	offs := make([]uint32, 0, 2561)
	offs = append(offs, 0)
	for i := 0; i < 2560; i++ {
		if i == 0 {
			arena = append(arena, rawBad...)
		} else {
			arena = append(arena, fmt.Sprintf("z%05dxy", i)...)
		}
		offs = append(offs, uint32(len(arena)))
	}
	badUTFCol := &collections.ProjectedColumnSlice{
		DictArena:     arena,
		DictOffsets:   offs,
		DictAllASCII:  false,
		DictValidUTF8: false,
		DictImmutable: true,
	}
	badUTFRef := *badUTFCol
	badUTFRef.DictImmutable = false
	pPref := &columnarFastPred{
		kind:             colPredDictLike,
		likeFast:         likeFastGeneral,
		likePattern:      []byte("%\uFFFD%abc%"),
		prefilterLiteral: []byte("\uFFFD"),
	}
	clear(lutRef)
	clear(lutGot)
	wantPref := buildDictPredLUT(&badUTFRef, pPref, lutRef[:2560])
	coldPref := buildDictPredLUT(badUTFCol, pPref, lutGot[:2560])
	clear(lutGot)
	_ = buildDictPredLUT(badUTFCol, pPref, lutGot[:2560])
	clear(lutGot)
	warmPref := buildDictPredLUT(badUTFCol, pPref, lutGot[:2560])
	if coldPref != wantPref || warmPref != wantPref || coldPref != 1 {
		t.Fatalf("invalid-UTF8 cold/warm mismatch: ref=%d cold=%d warm=%d want=1", wantPref, coldPref, warmPref)
	}
}

func TestDictTrigramWeakPointerRelease(t *testing.T) {
	enableDictTrigramAutoBuildForTest(t)
	col := buildTestURLDict(2560, nil)
	wp := weak.Make(&col.DictArena[0])
	lut := make([]uint8, 2560)
	p := &columnarFastPred{kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("example.org"), likePattern: []byte("%example.org%")}
	_ = buildDictPredLUT(col, p, lut)
	_ = buildDictPredLUT(col, p, lut)
	if wp.Value() == nil {
		t.Fatal("weak pointer cleared while arena still live")
	}
	key := makeDictTrigramKey(col.DictArena, col.DictOffsets, 2560)
	col = nil
	runtime.GC()
	runtime.GC()
	if wp.Value() != nil {
		t.Skip("GC did not reclaim allocation in this run")
	}
	sh := globalDictTrigramCache.shardFor(key)
	sh.mu.Lock()
	ent, ok := sh.entries[key]
	sh.mu.Unlock()
	if ok && ent.weakArena.Value() != nil {
		t.Fatalf("cache retained live pointer %p after GC", unsafe.Pointer(ent.weakArena.Value()))
	}
}

func FuzzDictTrigramLikeParity(f *testing.F) {
	enableDictTrigramAutoBuildForTest(f)
	f.Add([]byte("istanbul"), true, false)
	f.Add([]byte("300k"), true, true)
	f.Add([]byte("google"), false, false)
	f.Add([]byte("%host-%item%"), false, true)
	extras := []string{"İstanbul", "300K", "google", "ſpecial", "alpha_1"}
	col := buildTestURLDict(2048, extras)
	colRef := *col
	colRef.DictImmutable = false
	lutRef := make([]uint8, 2048)
	lutGot := make([]uint8, 2048)
	// Warm 2nd-touch CSR cache once outside the fuzz loop.
	warmPred := &columnarFastPred{kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("google"), likePattern: []byte("%google%")}
	_ = buildDictPredLUT(col, warmPred, lutGot)
	_ = buildDictPredLUT(col, warmPred, lutGot)
	f.Fuzz(func(t *testing.T, needle []byte, ci, neg bool) {
		if len(needle) == 0 || len(needle) > 24 {
			return
		}
		pat := append(append([]byte{'%'}, needle...), '%')
		p := &columnarFastPred{
			kind:            colPredDictLike,
			likeFast:        likeFastGeneral,
			likePattern:     pat,
			likeNeedle:      needle,
			caseInsensitive: ci,
			negated:         neg,
		}
		clear(lutRef)
		clear(lutGot)
		wantHits := buildDictPredLUT(&colRef, p, lutRef)
		gotHits := buildDictPredLUT(col, p, lutGot)
		if gotHits != wantHits {
			t.Fatalf("hits=%d want %d (needle=%q ci=%t neg=%t)", gotHits, wantHits, needle, ci, neg)
		}
		for i := range lutRef {
			if lutGot[i] != lutRef[i] {
				t.Fatalf("code=%d got=%d want=%d", i, lutGot[i], lutRef[i])
			}
		}
	})
}

func BenchmarkBuildDictPredLUT_64KUrls(b *testing.B) {
	enableDictTrigramAutoBuildForTest(b)
	const dictLen = 65536
	col := buildTestURLDict(dictLen, []string{"https://rare.example/needle_99999/hit"})
	colRef := *col
	colRef.DictImmutable = false
	lut := make([]uint8, dictLen)
	cases := []struct {
		name   string
		needle string
	}{
		{"zero_hit", "never_present_token_zzz"},
		{"rare_hit", "needle_99999"},
		{"common_5pct", "host-00"},
	}
	for _, tc := range cases {
		p := &columnarFastPred{
			kind:        colPredDictLike,
			likeFast:    likeFastContains,
			likeNeedle:  []byte(tc.needle),
			likePattern: []byte("%" + tc.needle + "%"),
		}
		b.Run("unindexed_"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = buildDictPredLUT(&colRef, p, lut)
			}
		})
		// Warm 2nd-touch CSR cache.
		_ = buildDictPredLUT(col, p, lut)
		_ = buildDictPredLUT(col, p, lut)
		b.Run("trigram_warm_"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = buildDictPredLUT(col, p, lut)
			}
		})
	}
}

func TestDictTrigramEvictionResetsSeenAndHonorsBudgetAndUTF8Prefilter(t *testing.T) {
	enableDictTrigramAutoBuildForTest(t)
	// 1. Valid UTF-8 non-ASCII literal without U+FFFD keeps byte prefilter even
	// when dictionary UTF-8 validity is unknown; U+FFFD requires known validity.
	unknownCol := &collections.ProjectedColumnSlice{DictAllASCII: false, DictValidUTF8: false}
	predValidNonASCII := &columnarFastPred{
		kind:             colPredDictLike,
		likeFast:         likeFastGeneral,
		prefilterLiteral: []byte("écl"),
	}
	if !dictLikeBytePrefilterSound(unknownCol, predValidNonASCII) {
		t.Fatal("expected valid non-ASCII literal without U+FFFD to keep byte prefilter")
	}
	predWithFFFD := &columnarFastPred{
		kind:             colPredDictLike,
		likeFast:         likeFastGeneral,
		prefilterLiteral: []byte("a\xef\xbf\xbdb"),
	}
	if dictLikeBytePrefilterSound(unknownCol, predWithFFFD) {
		t.Fatal("expected literal containing U+FFFD to reject byte prefilter when validity is unknown")
	}
	validCol := &collections.ProjectedColumnSlice{DictAllASCII: false, DictValidUTF8: true}
	if !dictLikeBytePrefilterSound(validCol, predWithFFFD) {
		t.Fatal("expected literal containing U+FFFD to keep byte prefilter when DictValidUTF8 is true")
	}

	// 2. Eviction clears `seen`, so an evicted live entry requires fresh 2nd-touch admission.
	const dictLen = 2500
	col := buildTestURLDict(dictLen, nil)
	key := makeDictTrigramKey(col.DictArena, col.DictOffsets, dictLen)
	var tc dictTrigramCache
	for i := range tc.shards {
		tc.shards[i].seen = make(map[dictTrigramKey]struct{})
		tc.shards[i].entries = make(map[dictTrigramKey]*dictTrigramIndex)
	}
	// First touch admits to seen; tight budget denies build without negative caching.
	if got := tc.getOrBuild(col.DictArena, col.DictOffsets, dictLen, new(atomic.Int64), 1); got != nil {
		t.Fatal("expected 1st touch to return nil")
	}
	var cur atomic.Int64
	if got := tc.getOrBuild(col.DictArena, col.DictOffsets, dictLen, &cur, 1); got != nil {
		t.Fatal("expected budget-denied build to return nil")
	}
	if cur.Load() != 0 {
		t.Fatalf("expected budget counter refunded to 0, got %d", cur.Load())
	}
	sh := tc.shardFor(key)
	sh.mu.Lock()
	_, negCached := sh.entries[key]
	sh.mu.Unlock()
	if negCached {
		t.Fatal("expected budget-denied build NOT to be negative-cached")
	}
	// Unrestricted 2nd touch builds cleanly; cache hit succeeds even under maxMem=1.
	built := tc.getOrBuild(col.DictArena, col.DictOffsets, dictLen, nil, 0)
	if built == nil {
		t.Fatal("expected unrestricted build after budget denial to succeed")
	}
	var hitCur atomic.Int64
	if hit := tc.getOrBuild(col.DictArena, col.DictOffsets, dictLen, &hitCur, 1); hit != built {
		t.Fatal("expected cache hit to succeed even under maxMem=1")
	}
	if hitCur.Load() != 0 {
		t.Fatalf("expected cache hit to reserve 0 bytes, got %d", hitCur.Load())
	}
	// Force eviction via evictShardLocked with a synthetic oversized total.
	sh.mu.Lock()
	total := int64(dictTrigramMaxCacheBytes + 1)
	tc.evictShardLocked(sh, &total, dictTrigramKey{})
	_, stillEntry := sh.entries[key]
	_, stillSeen := sh.seen[key]
	sh.mu.Unlock()
	if stillEntry || stillSeen {
		t.Fatalf("expected eviction to clear entry and seen (entry=%v seen=%v)", stillEntry, stillSeen)
	}
	// Next touch must re-admit via seen instead of rebuilding immediately.
	if got := tc.getOrBuild(col.DictArena, col.DictOffsets, dictLen, nil, 0); got != nil {
		t.Fatal("expected evicted key to require fresh 2nd-touch admission")
	}
}
