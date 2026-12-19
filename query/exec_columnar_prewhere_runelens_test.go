package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildTestRuneLens(entries []string) []uint32 {
	out := make([]uint32, len(entries))
	for i, s := range entries {
		out[i] = uint32(utf8.RuneCountInString(s))
	}
	return out
}

// TestDictRuneLens_UnitAndAccumulatorsParity verifies O(1) DictRuneLens lookup,
// zero memo allocation when DictRuneLens is present, DictValidUTF8 SWAR POPCNT
// fallback, and exact utf8.RuneCount parity on mixed valid UTF-8 and malformed
// UTF-8 inputs across all dict-eval length accumulators.
func TestDictRuneLens_UnitAndAccumulatorsParity(t *testing.T) {
	validMixed := []string{
		"",
		"a",
		"https://example.com/ascii/path/segment/longer-than-32-bytes-here",
		"café-éèê-über",
		"日本語テスト文字列",
		"🚀🔥✨ mixed ASCII + emoji + Кириллица + 中文",
		"https://пример.рф/статья/1234567890/абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
		strings.Repeat("αβγδεζηθικλμνξοπ", 4),
	}
	malformed := []string{
		"",
		"valid-ascii",
		string([]byte{0xff}),
		string([]byte{0xfe, 0x80, 0x80}),
		string([]byte{'a', 'b', 0xc2}),                   // truncated 2-byte
		string([]byte{'x', 0xe2, 0x82}),                  // truncated 3-byte
		string([]byte{'y', 0xf0, 0x9f, 0x98}),            // truncated 4-byte
		string([]byte{0xed, 0xa0, 0x80, 'z'}),            // UTF-16 surrogate
		string([]byte{0xc0, 0xaf, 0xf5, 0x80, 'o', 'k'}), // overlong + >U+10FFFF
		"Привет" + string([]byte{0x80, 0xff}) + "🚀",
	}

	// 1. Verify dictRuneCountValidUTF8Bytes matches utf8.RuneCount on all valid strings.
	for _, s := range validMixed {
		want := utf8.RuneCountInString(s)
		if got := dictRuneCountValidUTF8Bytes([]byte(s)); got != want {
			t.Fatalf("dictRuneCountValidUTF8Bytes(%q)=%d want %d", s, got, want)
		}
		if got := dictRuneCountValidUTF8String(s); got != want {
			t.Fatalf("dictRuneCountValidUTF8String(%q)=%d want %d", s, got, want)
		}
	}

	// 2. Verify dictColumnRuneLenAt & dictColumnRuneLenMemoAt across modes:
	//    (a) cached DictRuneLens (O(1)), (b) DictValidUTF8 without DictRuneLens,
	//    (c) malformed UTF-8 (DictValidUTF8=false, DictRuneLens=nil).
	t.Run("LookupModes", func(t *testing.T) {
		arena, offs := buildFlatDictArena(validMixed)
		runeLens := buildTestRuneLens(validMixed)
		colCached := collections.ProjectedColumnSlice{
			Kind:          collections.ProjectedColumnString,
			DictArena:     arena,
			DictOffsets:   offs,
			DictValidUTF8: true,
			DictRuneLens:  runeLens,
		}
		colValidNoLens := collections.ProjectedColumnSlice{
			Kind:          collections.ProjectedColumnString,
			DictArena:     arena,
			DictOffsets:   offs,
			DictValidUTF8: true,
		}
		for code, s := range validMixed {
			want := int64(utf8.RuneCountInString(s))
			if got := dictColumnRuneLenAt(&colCached, code); got != want {
				t.Fatalf("cached dictColumnRuneLenAt(%d)=%d want %d", code, got, want)
			}
			if got := dictColumnRuneLenMemoAt(&colCached, code, nil); got != want {
				t.Fatalf("cached dictColumnRuneLenMemoAt(%d)=%d want %d", code, got, want)
			}
			if got := dictColumnRuneLenAt(&colValidNoLens, code); got != want {
				t.Fatalf("validUTF8 dictColumnRuneLenAt(%d)=%d want %d", code, got, want)
			}
			cache := make([]uint32, len(validMixed))
			if got := dictColumnRuneLenMemoAt(&colValidNoLens, code, cache); got != want {
				t.Fatalf("validUTF8 dictColumnRuneLenMemoAt(%d)=%d want %d", code, got, want)
			}
			if got := dictColumnRuneLenMemoAt(&colValidNoLens, code, cache); got != want {
				t.Fatalf("validUTF8 dictColumnRuneLenMemoAt(repeat %d)=%d want %d", code, got, want)
			}
		}

		// Sentinel check: confirm DictRuneLens is actually read in O(1) instead of rescanning bytes.
		sentinelLens := make([]uint32, len(validMixed))
		for i := range sentinelLens {
			sentinelLens[i] = uint32(1000 + i)
		}
		colSentinel := colCached
		colSentinel.DictRuneLens = sentinelLens
		for code := range validMixed {
			want := int64(1000 + code)
			if got := dictColumnRuneLenAt(&colSentinel, code); got != want {
				t.Fatalf("sentinel dictColumnRuneLenAt(%d)=%d want %d", code, got, want)
			}
			if got := dictColumnRuneLenMemoAt(&colSentinel, code, nil); got != want {
				t.Fatalf("sentinel dictColumnRuneLenMemoAt(%d)=%d want %d", code, got, want)
			}
		}

		// Malformed UTF-8 must match utf8.RuneCount exactly when DictValidUTF8=false.
		mArena, mOffs := buildFlatDictArena(malformed)
		colMalformed := collections.ProjectedColumnSlice{
			Kind:        collections.ProjectedColumnString,
			DictArena:   mArena,
			DictOffsets: mOffs,
		}
		mCache := make([]uint32, len(malformed))
		for code, s := range malformed {
			want := int64(utf8.RuneCountInString(s))
			if got := dictColumnRuneLenAt(&colMalformed, code); got != want {
				t.Fatalf("malformed dictColumnRuneLenAt(%d)=%d want %d", code, got, want)
			}
			if got := dictColumnRuneLenMemoAt(&colMalformed, code, mCache); got != want {
				t.Fatalf("malformed dictColumnRuneLenMemoAt(%d)=%d want %d", code, got, want)
			}
		}
	})

	// 3. Verify prepareDictLenCaches skips slab allocation when DictRuneLens is populated.
	t.Run("PrepareDictLenCachesZeroAlloc", func(t *testing.T) {
		arena, offs := buildFlatDictArena(validMixed)
		runeLens := buildTestRuneLens(validMixed)
		batch := &collections.ProjectedColumnBatch{
			Rows: 4,
			Columns: []collections.ProjectedColumnSlice{
				{
					Kind:          collections.ProjectedColumnString,
					DictArena:     arena,
					DictOffsets:   offs,
					DictCodes:     []int64{0, 1, 2, 3},
					DictValidUTF8: true,
					DictRuneLens:  runeLens,
				},
			},
		}
		plan := columnarDictEvalPlan{
			keyKind:   dictEvalKeyGlobal,
			keySlot:   -1,
			hasLenAgg: true,
			aggs:      []dictEvalAggSpec{{op: AggAvg, kind: dictEvalAggLength, colSlot: 0}},
		}
		caches, ok := prepareDictLenCaches(batch, plan, 0)
		if !ok {
			t.Fatalf("prepareDictLenCaches returned ok=false")
		}
		defer releaseDictLenCaches(plan.aggs, caches)
		if caches[0] != nil {
			t.Fatalf("expected nil memo slab when DictRuneLens is populated, got len=%d", len(caches[0]))
		}
	})

	// 4. Verify all accumulators (accumulateSameDictColPart, accumulateGlobalDictLenPart,
	//    accumulateInt64KeyDictLenPart, accumulateDictKeyDictLenPart) with DictRuneLens populated
	//    match reference utf8.RuneCount results across unfiltered and filtered execution.
	t.Run("AccumulatorsWithDictRuneLens", func(t *testing.T) {
		ctx := context.Background()
		const rows = 128
		intKeys := make([]int64, rows)
		strCodes := make([]int64, rows)
		keyCodes := make([]int64, rows)
		valid := make([]bool, rows)
		matched := make([]int, 0, rows/2)

		keyDict := []string{"g0", "g1", "g2", "g3"}
		kArena, kOffs := buildFlatDictArena(keyDict)
		vArena, vOffs := buildFlatDictArena(validMixed)
		vRuneLens := buildTestRuneLens(validMixed)

		for r := 0; r < rows; r++ {
			intKeys[r] = int64(r % 7)
			strCodes[r] = int64(r % len(validMixed))
			keyCodes[r] = int64(r % len(keyDict))
			valid[r] = r%11 != 0
			if r%2 == 0 {
				matched = append(matched, r)
			}
		}

		makeBatch := func(withRuneLens, withValidUTF8, nullable bool) *collections.ProjectedColumnBatch {
			var rl []uint32
			if withRuneLens {
				rl = vRuneLens
			}
			var v []bool
			if nullable {
				v = valid
			}
			return &collections.ProjectedColumnBatch{
				Rows: rows,
				Columns: []collections.ProjectedColumnSlice{
					{Kind: collections.ProjectedColumnInt64, Int64s: intKeys},
					{
						Kind:          collections.ProjectedColumnString,
						DictArena:     vArena,
						DictOffsets:   vOffs,
						DictCodes:     strCodes,
						DictValidUTF8: withValidUTF8,
						DictRuneLens:  rl,
						Valid:         v,
					},
					{
						Kind:         collections.ProjectedColumnString,
						DictArena:    kArena,
						DictOffsets:  kOffs,
						DictCodes:    keyCodes,
						DictAllASCII: true,
					},
				},
			}
		}

		refBatch := makeBatch(false, false, false)
		cachedBatch := makeBatch(true, true, false)
		validBatch := makeBatch(false, true, false)
		cachedNullBatch := makeBatch(true, true, true)
		refNullBatch := makeBatch(false, false, true)

		assertValsClose := func(t *testing.T, label string, got, want []Value) {
			t.Helper()
			if len(got) != len(want) {
				t.Fatalf("%s: len=%d want %d", label, len(got), len(want))
			}
			for i := range want {
				if want[i].Kind == KindFloat64 {
					if got[i].Kind != KindFloat64 || math.Abs(got[i].F64-want[i].F64) > 1e-9 {
						t.Fatalf("%s[%d]: got %+v want %+v", label, i, got[i], want[i])
					}
				} else if !ValuesEqualForGroup(got[i], want[i], NullSemanticsSQL) {
					t.Fatalf("%s[%d]: got %+v want %+v", label, i, got[i], want[i])
				}
			}
		}

		runGlobal := func(b *collections.ProjectedColumnBatch, filtered bool) []Value {
			specs := []compiledAggSpec{{op: AggAvg}, {op: AggSum}, {op: AggCountStar}}
			tbl, err := newArenaGroupTable(0, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
			if err != nil {
				t.Fatalf("newArenaGroupTable: %v", err)
			}
			plan := columnarDictEvalPlan{
				keyKind:   dictEvalKeyGlobal,
				keySlot:   -1,
				hasLenAgg: true,
				aggs: []dictEvalAggSpec{
					{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
					{op: AggSum, kind: dictEvalAggLength, colSlot: 1},
					{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				},
			}
			ok, err := accumulateGlobalDictLenPart(ctx, b, plan, filtered, matched, tbl)
			if err != nil || !ok {
				t.Fatalf("accumulateGlobalDictLenPart ok=%v err=%v", ok, err)
			}
			vals := make([]Value, len(specs))
			for ai := range specs {
				vals[ai] = tbl.finalizeAgg(&tbl.aggs[ai])
			}
			return vals
		}

		for _, filtered := range []bool{false, true} {
			want := runGlobal(refBatch, filtered)
			assertValsClose(t, fmt.Sprintf("global_cached(filtered=%v)", filtered), runGlobal(cachedBatch, filtered), want)
			assertValsClose(t, fmt.Sprintf("global_valid(filtered=%v)", filtered), runGlobal(validBatch, filtered), want)
			wantNull := runGlobal(refNullBatch, filtered)
			assertValsClose(t, fmt.Sprintf("global_cached_null(filtered=%v)", filtered), runGlobal(cachedNullBatch, filtered), wantNull)
		}

		// accumulateInt64KeyDictLenPart (2-agg specialized + 3-agg general).
		runInt64Key := func(b *collections.ProjectedColumnBatch, filtered bool, threeAgg bool) map[int64][]Value {
			specs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
			aggs := []dictEvalAggSpec{
				{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
				{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
			}
			if threeAgg {
				specs = append(specs, compiledAggSpec{op: AggMax})
				aggs = append(aggs, dictEvalAggSpec{op: AggMax, kind: dictEvalAggLength, colSlot: 1})
			}
			tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
			if err != nil {
				t.Fatalf("newArenaGroupTable: %v", err)
			}
			scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			plan := columnarDictEvalPlan{
				keyKind:   dictEvalKeyField,
				keySlot:   0,
				hasLenAgg: true,
				aggs:      aggs,
			}
			ok, err := accumulateInt64KeyDictLenPart(ctx, b, plan, filtered, matched, tbl, scr)
			if err != nil || !ok {
				t.Fatalf("accumulateInt64KeyDictLenPart ok=%v err=%v", ok, err)
			}
			out := make(map[int64][]Value, len(tbl.entries))
			for i := range tbl.entries {
				vals := make([]Value, len(specs))
				for ai := range specs {
					vals[ai] = tbl.finalizeAgg(&tbl.aggs[i*len(specs)+ai])
				}
				out[tbl.entries[i].keys[0].I64] = vals
			}
			return out
		}

		for _, filtered := range []bool{false, true} {
			for _, threeAgg := range []bool{false, true} {
				want := runInt64Key(refBatch, filtered, threeAgg)
				gotCached := runInt64Key(cachedBatch, filtered, threeAgg)
				gotValid := runInt64Key(validBatch, filtered, threeAgg)
				if len(gotCached) != len(want) || len(gotValid) != len(want) {
					t.Fatalf("int64Key groups mismatch")
				}
				for k, wv := range want {
					assertValsClose(t, fmt.Sprintf("int64Key_cached(f=%v,3=%v,k=%d)", filtered, threeAgg, k), gotCached[k], wv)
					assertValsClose(t, fmt.Sprintf("int64Key_valid(f=%v,3=%v,k=%d)", filtered, threeAgg, k), gotValid[k], wv)
				}
			}
		}

		// accumulateSameDictColPart (both direct key and REGEXP_REPLACE host extraction).
		urlMixed := []string{
			"https://www.пример.рф/статья/1",
			"https://www.пример.рф/новость/2",
			"http://café.example.com/日本語/page",
			"not-a-url-🚀🔥",
		}
		uArena, uOffs := buildFlatDictArena(urlMixed)
		uLens := buildTestRuneLens(urlMixed)
		uCodes := make([]int64, rows)
		for r := 0; r < rows; r++ {
			uCodes[r] = int64(r % len(urlMixed))
		}
		makeSameBatch := func(withRuneLens bool) *collections.ProjectedColumnBatch {
			var rl []uint32
			if withRuneLens {
				rl = uLens
			}
			return &collections.ProjectedColumnBatch{
				Rows: rows,
				Columns: []collections.ProjectedColumnSlice{
					{
						Kind:          collections.ProjectedColumnString,
						DictArena:     uArena,
						DictOffsets:   uOffs,
						DictCodes:     uCodes,
						DictValidUTF8: true,
						DictRuneLens:  rl,
					},
				},
			}
		}

		reExpr, err := CompileExpr(
			Call("REGEXP_REPLACE", Field("u"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`))),
			func(p string) int { return 0 },
			nil,
		)
		if err != nil {
			t.Fatalf("CompileExpr regexp: %v", err)
		}

		runSameDict := func(b *collections.ProjectedColumnBatch, kind dictEvalKeyKind) map[string][]Value {
			specs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
			tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
			if err != nil {
				t.Fatalf("newArenaGroupTable: %v", err)
			}
			scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			plan := columnarDictEvalPlan{
				keyKind:     kind,
				keySlot:     0,
				sameColOnly: true,
				hasLenAgg:   true,
				aggs: []dictEvalAggSpec{
					{op: AggAvg, kind: dictEvalAggLength, colSlot: 0},
					{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				},
			}
			if kind == dictEvalKeyRegexpReplace {
				plan.keyExpr = reExpr
			}
			ok, err := accumulateSameDictColPart(ctx, b, plan, false, nil, tbl, scr)
			if err != nil || !ok {
				t.Fatalf("accumulateSameDictColPart(%v) ok=%v err=%v", kind, ok, err)
			}
			out := make(map[string][]Value, len(tbl.entries))
			for i := range tbl.entries {
				vals := make([]Value, len(specs))
				for ai := range specs {
					vals[ai] = tbl.finalizeAgg(&tbl.aggs[i*len(specs)+ai])
				}
				out[tbl.entries[i].keys[0].AsString()] = vals
			}
			return out
		}

		for _, kind := range []dictEvalKeyKind{dictEvalKeyField, dictEvalKeyRegexpReplace} {
			want := runSameDict(makeSameBatch(false), kind)
			got := runSameDict(makeSameBatch(true), kind)
			if len(got) != len(want) {
				t.Fatalf("sameDict(%v) len=%d want %d", kind, len(got), len(want))
			}
			for k, wv := range want {
				assertValsClose(t, fmt.Sprintf("sameDict(%v,%q)", kind, k), got[k], wv)
			}
		}

		// accumulateDictKeyDictLenPart parity.
		runDictKey := func(b *collections.ProjectedColumnBatch) map[string][]Value {
			specs := []compiledAggSpec{{op: AggSum}, {op: AggCountStar}}
			tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
			if err != nil {
				t.Fatalf("newArenaGroupTable: %v", err)
			}
			scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			plan := columnarDictEvalPlan{
				keyKind:   dictEvalKeyField,
				keySlot:   2,
				hasLenAgg: true,
				aggs: []dictEvalAggSpec{
					{op: AggSum, kind: dictEvalAggLength, colSlot: 1},
					{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				},
			}
			ok, err := accumulateDictKeyDictLenPart(ctx, b, plan, false, nil, tbl, scr)
			if err != nil || !ok {
				t.Fatalf("accumulateDictKeyDictLenPart ok=%v err=%v", ok, err)
			}
			out := make(map[string][]Value, len(tbl.entries))
			for i := range tbl.entries {
				vals := make([]Value, len(specs))
				for ai := range specs {
					vals[ai] = tbl.finalizeAgg(&tbl.aggs[i*len(specs)+ai])
				}
				out[tbl.entries[i].keys[0].AsString()] = vals
			}
			return out
		}
		wantDK := runDictKey(refBatch)
		gotDK := runDictKey(cachedBatch)
		for k, wv := range wantDK {
			assertValsClose(t, fmt.Sprintf("dictKey(%q)", k), gotDK[k], wv)
		}
	})
}

type preWhereTestFixture struct {
	mgr    *collections.CollectionManager
	rowCol *collections.Collection
	colCol *collections.Collection
	total  int
}

// setupPreWhereTestFixture builds paired row-store and multi-granule typed
// columnar collections. Default typedcolumn granule size is 8192 rows, so
// passing rowsPerPart = 24576 creates 3 granules per part; Tag=777 and
// URL=%needle-hit% appear ONLY in parts 1 and 3 and ONLY in granule 1
// ([8192, 16384)), while every granule's Tag min/max is [0, 1000] so zone maps
// admit all parts/granules and PREWHERE performs the pruning.
func setupPreWhereTestFixture(t testing.TB, parts, rowsPerPart int, nullable, withMutations, withRowOracle bool) *preWhereTestFixture {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() {
		_ = cleanup()
	})

	mgr := collections.NewCollectionManager(d)
	var rowCol *collections.Collection
	if withRowOracle {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "pw_rows"}); err != nil {
			t.Fatalf("CreateCollection row: %v", err)
		}
		rowCol, err = mgr.OpenCollection("pw_rows")
		if err != nil {
			t.Fatalf("OpenCollection row: %v", err)
		}
	}

	nullFlag := "false"
	if nullable {
		nullFlag = "true"
	}
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "Tag", "path": "Tag", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Metric", "path": "Metric", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
				{"name": "UTF8Title", "path": "UTF8Title", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
				{"name": "Region", "path": "Region", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`, nullFlag, nullFlag, nullFlag, nullFlag)), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "pw_cols", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("pw_cols")
	if err != nil {
		t.Fatalf("OpenCollection col: %v", err)
	}

	utf8Titles := []string{
		"TreeDB Docs — 日本語",
		"Пример страницы №1 — Кириллица",
		"Café ☕ & Emoji 🚀🔥",
		"Plain ASCII Title",
		"Mixed αβγδε + 中文 + 12345",
	}
	regions := []string{"us-east", "eu-west", "ap-south", "sa-east"}
	const granuleRows = 8192

	var mutateIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		isTargetPart := (p == 1 || p == 3)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("doc-%07d", idx))
			ids[i] = id
			g := i / granuleRows
			inGranule := i % granuleRows

			tag := int64(10 + (idx % 50))
			if inGranule == 0 {
				tag = 0
			} else if inGranule == 1 {
				tag = 1000
			}
			// Target hits: when multi-granule (rowsPerPart >= 2*granuleRows), put hits ONLY in granule 1;
			// otherwise (small mutation fixture) put hits in target parts only.
			isTargetGranule := rowsPerPart < 2*granuleRows || g == 1
			if isTargetPart && isTargetGranule && inGranule >= 2 && i%97 == 0 {
				tag = 777
			}

			url := fmt.Sprintf("https://www.site%d.example.com/path/%d", idx%40, idx%120)
			if isTargetPart && g >= 1 && inGranule == 200 {
				url = "https://www.late-sentinel.example.com/tail"
			} else if isTargetPart && isTargetGranule && inGranule >= 2 && i%113 == 0 {
				url = fmt.Sprintf("https://www.middle-needle-hit.example.com/page/%d", idx%25)
			}

			var sb strings.Builder
			sb.Grow(192)
			sb.WriteString(`{"EventTime":`)
			sb.WriteString(fmt.Sprintf("%d", 1_700_000_000+(idx*37)%100_000))
			sb.WriteString(`,"Metric":`)
			sb.WriteString(fmt.Sprintf("%d", (idx%97)+1))
			sb.WriteString(`,"Region":"`)
			sb.WriteString(regions[idx%len(regions)])
			sb.WriteByte('"')
			if nullable && inGranule >= 2 && idx%29 == 0 {
				sb.WriteString(`,"Tag":null`)
			} else if nullable && inGranule >= 2 && idx%43 == 0 {
				// omit Tag -> Missing
			} else {
				sb.WriteString(fmt.Sprintf(`,"Tag":%d`, tag))
			}
			if nullable && idx%31 == 0 {
				sb.WriteString(`,"CounterID":null`)
			} else {
				sb.WriteString(fmt.Sprintf(`,"CounterID":%d`, (idx%31)+1))
			}
			if nullable && idx%37 == 0 {
				sb.WriteString(`,"URL":null`)
			} else {
				sb.WriteString(fmt.Sprintf(`,"URL":%q`, url))
			}
			if nullable && idx%41 == 0 {
				sb.WriteString(`,"UTF8Title":null`)
			} else {
				sb.WriteString(fmt.Sprintf(`,"UTF8Title":%q`, utf8Titles[idx%len(utf8Titles)]))
			}
			sb.WriteByte('}')
			docs[i] = []byte(sb.String())

			if withMutations && tag == 777 {
				mutateIDs = append(mutateIDs, id)
			}
		}
		if rowCol != nil {
			if _, err := rowCol.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch row p=%d: %v", p, err)
			}
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col p=%d: %v", p, err)
		}
	}

	if withMutations {
		for i, id := range mutateIDs {
			if i%2 == 0 {
				if rowCol != nil {
					if _, err := rowCol.DeleteDocument(id); err != nil {
						t.Fatalf("DeleteDocument row: %v", err)
					}
				}
				if _, err := colCol.DeleteDocument(id); err != nil {
					t.Fatalf("DeleteDocument col: %v", err)
				}
			} else {
				upd := []byte(`{"Tag":777,"CounterID":99,"EventTime":1700099999,"Metric":555,"URL":"https://www.пример.рф/needle-hit/updated","UTF8Title":"Обновлённый заголовок 🚀","Region":"eu-west"}`)
				if rowCol != nil {
					if _, err := rowCol.Replace(id, upd); err != nil {
						t.Fatalf("Replace row: %v", err)
					}
				}
				if _, err := colCol.Replace(id, upd); err != nil {
					t.Fatalf("Replace col: %v", err)
				}
			}
		}
	}

	return &preWhereTestFixture{
		mgr:    mgr,
		rowCol: rowCol,
		colCol: colCol,
		total:  parts * rowsPerPart,
	}
}

func capturePreFilterStats(t *testing.T, fn func()) collections.ColumnarBatchScanStats {
	t.Helper()
	var (
		partsPruned    atomic.Int64
		granulesPruned atomic.Int64
		totalParts     atomic.Int64
		totalPruned    atomic.Int64
	)
	obs := func(s collections.ColumnarBatchScanStats) {
		partsPruned.Add(s.PreFilterPartsPruned)
		granulesPruned.Add(s.PreFilterGranulesPruned)
		totalParts.Add(s.PartsTotal)
		totalPruned.Add(s.PartsPruned)
	}
	prev := columnarPreFilterStatsHook.Swap(&obs)
	defer columnarPreFilterStatsHook.Store(prev)
	fn()
	return collections.ColumnarBatchScanStats{
		PartsTotal:              totalParts.Load(),
		PartsPruned:             totalPruned.Load(),
		PreFilterPartsPruned:    partsPruned.Load(),
		PreFilterGranulesPruned: granulesPruned.Load(),
	}
}

func assertPreWhereRowsEqual(t *testing.T, name string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d\ngot=%v\nwant=%v", name, len(got), len(want), got, want)
	}
	for i := range got {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s row %d: cols got=%d want=%d", name, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range got[i].Values {
			gv, wv := got[i].Values[c], want[i].Values[c]
			if gv.Kind != wv.Kind {
				t.Fatalf("%s row %d col %d: kind got=%v (%v) want=%v (%v)", name, i, c, gv.Kind, gv, wv.Kind, wv)
			}
			switch gv.Kind {
			case KindInt64:
				if gv.I64 != wv.I64 {
					t.Fatalf("%s row %d col %d: got=%d want=%d", name, i, c, gv.I64, wv.I64)
				}
			case KindFloat64:
				if math.Abs(gv.F64-wv.F64) > 1e-9 {
					t.Fatalf("%s row %d col %d: got=%g want=%g", name, i, c, gv.F64, wv.F64)
				}
			case KindString:
				if gv.AsString() != wv.AsString() {
					t.Fatalf("%s row %d col %d: got=%q want=%q", name, i, c, gv.AsString(), wv.AsString())
				}
			case KindBool:
				if gv.Bool != wv.Bool {
					t.Fatalf("%s row %d col %d: got=%v want=%v", name, i, c, gv.Bool, wv.Bool)
				}
			}
		}
	}
}

// TestColumnarPreWhere_EndToEndParityAndPruning verifies PREWHERE part &
// sub-part granule pruning AND PopulateDictRuneLens end-to-end across all
// columnar executors (execColumnarGroupBy, execColumnarRadixGroupBy,
// execColumnarRows, execColumnarLateTopN, execLateMaterializedTopNColumnar,
// and tryExecColumnarGlobalStringCountDistinct), including NULLs/Missing,
// Visible masks (deletes/updates), MaxScanDocs, RowsExamined parity, and
// 0-match queries.
func TestColumnarPreWhere_EndToEndParityAndPruning(t *testing.T) {
	ctx := context.Background()

	runSuite := func(t *testing.T, parts, rowsPerPart int, nullable, withMutations bool) {
		fx := setupPreWhereTestFixture(t, parts, rowsPerPart, nullable, withMutations, true)
		hasSubGranule := !nullable && !withMutations && rowsPerPart >= 2*8192
		granulesPerPart := int64((rowsPerPart + 8191) / 8192)

		baseOpts := QueryOptions{
			NullSemantics:            NullSemanticsSQL,
			Workers:                  4,
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
		}

		tagEq777 := Bin(OpEq, Field("Tag"), Lit(Int64Value(777)))
		urlLikeNeedle := &Expr{
			Kind:    ExprLike,
			Child:   Field("URL"),
			Pattern: "%needle-hit%",
		}
		tagAndRegion := Bin(OpAnd,
			tagEq777,
			&Expr{
				Kind:  ExprInList,
				Child: Field("Region"),
				List:  []Value{StringValue("us-east"), StringValue("eu-west")},
			},
		)

		cases := []struct {
			name           string
			plan           QueryPlan
			opts           QueryOptions
			expectPreParts bool
			expectPreGrans bool
			checkRowsExam  bool
		}{
			{
				// 1. execColumnarGroupBy + dictEvalPlan + PopulateDictRuneLens + PREWHERE
				name: "GroupBy_DictEval_AvgLenUTF8_PreWhere",
				plan: QueryPlan{
					Filter: tagEq777,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
						Aggs: []AggSpec{
							{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("UTF8Title"))},
							{Name: "cnt", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{{Field: "CounterID"}},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 2. execColumnarGroupBy + REGEXP_REPLACE + AVG(LENGTH(URL)) + PREWHERE
				name: "GroupBy_SameDictRegexpAndLen_PreWhere",
				plan: QueryPlan{
					Filter: tagEq777,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{
							Name: "host",
							Expr: Call("REGEXP_REPLACE", Field("URL"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`))),
						}},
						Aggs: []AggSpec{
							{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("URL"))},
							{Name: "cnt", Op: AggCountStar},
							{Name: "min_u", Op: AggMin, Expr: Field("URL")},
						},
					},
					OrderBy: []OrderBySpec{{Field: "host"}},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 3. execColumnarRadixGroupBy with selective int64 PREWHERE
				name: "RadixGroupBy_Int64PreWhere",
				plan: QueryPlan{
					Filter: tagEq777,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "CounterID", Expr: Field("CounterID")},
							{Name: "UTF8Title", Expr: Field("UTF8Title")},
						},
						Aggs: []AggSpec{
							{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
							{Name: "cnt", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{{Field: "CounterID"}, {Field: "UTF8Title"}},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 4. execColumnarRadixGroupBy with selective dict LIKE PREWHERE (reuses cached LUT!)
				name: "RadixGroupBy_DictLikePreWhere",
				plan: QueryPlan{
					Filter: urlLikeNeedle,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "Region", Expr: Field("Region")}},
						Aggs: []AggSpec{
							{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
							{Name: "cnt", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{{Field: "Region"}},
				},
				opts:           baseOpts,
				expectPreParts: false, // string zone-map already prunes 0-match parts; PREWHERE prunes 0-match granules
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 5. execColumnarRadixGroupBy with multi-predicate (int64 + dict IN) PREWHERE
				name: "RadixGroupBy_MultiPredPreWhere",
				plan: QueryPlan{
					Filter: tagAndRegion,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
						Aggs: []AggSpec{
							{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
							{Name: "cnt", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{{Field: "CounterID"}},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 6. execColumnarLateTopN (OmitRowID=true -> sub-part granule pruning WITH physical rowIdx remapping!)
				name: "LateTopN_SubPartGranulePrune_PhysRowRemap",
				plan: QueryPlan{
					Filter: tagEq777,
					PostProject: []NamedExpr{
						{Name: "EventTime", Expr: Field("EventTime")},
						{Name: "Metric", Expr: Field("Metric")},
						{Name: "UTF8Title", Expr: Field("UTF8Title")},
						{Name: "URL", Expr: Field("URL")},
						{Name: "Region", Expr: Field("Region")},
					},
					OrderBy: []OrderBySpec{
						{Field: "EventTime", Desc: true},
						{Field: "Metric", Desc: false},
					},
					Offset: 2,
					Limit:  15,
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 7. execColumnarLateTopN with IncludeDocIDs=true (part-level PREWHERE pruning skipping DocID reads!)
				name: "LateTopN_WithDocIDs_PartPrune",
				plan: QueryPlan{
					Filter: tagEq777,
					PostProject: []NamedExpr{
						{Name: "EventTime", Expr: Field("EventTime")},
						{Name: "UTF8Title", Expr: Field("UTF8Title")},
						{Name: "URL", Expr: Field("URL")},
					},
					OrderBy: []OrderBySpec{
						{Field: "EventTime", Desc: true},
						{Field: "Metric", Desc: false},
					},
					Limit: 10,
				},
				opts: QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       4,
					OmitRowID:     false,
				},
				expectPreParts: true,
				expectPreGrans: false, // IncludeDocIDs=true -> whole-part pruning only
				checkRowsExam:  true,
			},
			{
				// 8. execColumnarRows (full ORDER BY without LIMIT, multi-column projection)
				name: "ColumnarRows_FullSort_PreWhere",
				plan: QueryPlan{
					Filter: tagEq777,
					PostProject: []NamedExpr{
						{Name: "EventTime", Expr: Field("EventTime")},
						{Name: "Metric", Expr: Field("Metric")},
						{Name: "UTF8Title", Expr: Field("UTF8Title")},
						{Name: "Region", Expr: Field("Region")},
					},
					OrderBy: []OrderBySpec{
						{Field: "EventTime"},
						{Field: "Metric"},
					},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 9. execLateMaterializedTopNColumnar (SELECT * ORDER BY EventTime LIMIT 10)
				name: "LateMatFullDocTopN_PreWhere",
				plan: QueryPlan{
					Filter:  tagEq777,
					OrderBy: []OrderBySpec{{Field: "EventTime", Desc: true}},
					Limit:   10,
				},
				opts: QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       4,
				},
				expectPreParts: true,
				expectPreGrans: false, // IncludeDocIDs=true -> part-level pruning skips EventTime + DocIDs
				checkRowsExam:  true,
			},
			{
				// 10. tryExecColumnarGlobalStringCountDistinct with PREWHERE
				name: "GlobalStringCountDistinct_PreWhere",
				plan: QueryPlan{
					Filter: tagEq777,
					GroupBy: &GroupBySpec{
						Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
					},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: hasSubGranule,
				checkRowsExam:  true,
			},
			{
				// 11. 0-match filter within zone-map range -> 100% parts pruned by PREWHERE!
				name: "ZeroMatch_GroupBy_PreWhere",
				plan: QueryPlan{
					Filter: Bin(OpEq, Field("Tag"), Lit(Int64Value(778))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "Region", Expr: Field("Region")}},
						Aggs: []AggSpec{
							{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("UTF8Title"))},
							{Name: "cnt", Op: AggCountStar},
						},
					},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: false,
				checkRowsExam:  true,
			},
			{
				// 12. 0-match global COUNT(DISTINCT URL) -> must emit single row [0]
				name: "ZeroMatch_GlobalStringCountDistinct_PreWhere",
				plan: QueryPlan{
					Filter: Bin(OpEq, Field("Tag"), Lit(Int64Value(778))),
					GroupBy: &GroupBySpec{
						Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
					},
				},
				opts:           baseOpts,
				expectPreParts: true,
				expectPreGrans: false,
				checkRowsExam:  true,
			},
			{
				// 13. NullSemanticsMongo fail-open parity (nullable columns in PreFilter must fail-open cleanly)
				name: "MongoNullSemantics_FailOpenParity",
				plan: QueryPlan{
					Filter: tagEq777,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "Region", Expr: Field("Region")}},
						Aggs: []AggSpec{
							{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
							{Name: "cnt", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{{Field: "Region"}},
				},
				opts: QueryOptions{
					NullSemantics: NullSemanticsMongo,
					Workers:       4,
					OmitRowID:     true,
				},
				expectPreParts: false,
				expectPreGrans: false,
				checkRowsExam:  true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cpRow, err := Compile(fx.rowCol, fx.mgr, tc.plan, tc.opts)
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				wantRes, err := cpRow.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}

				// Run with PREWHERE enabled.
				columnarPreFilterForceDisable.Store(false)
				cpCol, err := Compile(fx.colCol, fx.mgr, tc.plan, tc.opts)
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				var gotRes *QueryResult
				preStats := capturePreFilterStats(t, func() {
					gotRes, err = cpCol.Execute(ctx)
				})
				if err != nil {
					t.Fatalf("exec col: %v", err)
				}
				assertPreWhereRowsEqual(t, tc.name, gotRes.Rows, wantRes.Rows)
				if tc.expectPreParts && preStats.PreFilterPartsPruned == 0 {
					t.Fatalf("%s: expected PreFilterPartsPruned > 0, got %+v", tc.name, preStats)
				}
				if tc.expectPreGrans {
					// Require strictly more granules pruned than whole-part prunes alone so
					// true sub-part granule compaction (and physical row remapping) is proven!
					minGranules := preStats.PreFilterPartsPruned*granulesPerPart + 1
					if preStats.PreFilterGranulesPruned < minGranules {
						t.Fatalf("%s: expected sub-part PreFilterGranulesPruned >= %d, got %+v", tc.name, minGranules, preStats)
					}
				}

				// Verify exact RowsExamined parity vs PREWHERE disabled.
				if tc.checkRowsExam {
					columnarPreFilterForceDisable.Store(true)
					noPreRes, noPreErr := cpCol.Execute(ctx)
					columnarPreFilterForceDisable.Store(false)
					if noPreErr != nil {
						t.Fatalf("%s without PREWHERE: %v", tc.name, noPreErr)
					}
					if gotRes.Stats.RowsExamined != noPreRes.Stats.RowsExamined {
						t.Fatalf("%s: RowsExamined with PREWHERE=%d without PREWHERE=%d", tc.name, gotRes.Stats.RowsExamined, noPreRes.Stats.RowsExamined)
					}
				}
			})
		}

		t.Run("PopulateDictRuneLensEndToEnd", func(t *testing.T) {
			var sawUTF8RuneLens atomic.Bool
			_, err := fx.colCol.ScanProjectedColumnsParallel(ctx, []string{"UTF8Title", "Region"}, collections.ColumnarBatchScanOptions{
				Workers:                       2,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PopulateDictRuneLens:          true,
			}, func(_ int, batch *collections.ProjectedColumnBatch) error {
				c0 := &batch.Columns[0]
				if c0.DictAllASCII || !c0.DictValidUTF8 {
					return fmt.Errorf("UTF8Title expected DictAllASCII=false DictValidUTF8=true, got ascii=%v utf8=%v", c0.DictAllASCII, c0.DictValidUTF8)
				}
				dLen := dictColumnLen(c0)
				if len(c0.DictRuneLens) != dLen {
					return fmt.Errorf("UTF8Title DictRuneLens len=%d want %d", len(c0.DictRuneLens), dLen)
				}
				for code := 0; code < dLen; code++ {
					want := int64(utf8.RuneCount(dictColumnBytesAt(c0, code)))
					if got := dictColumnRuneLenAt(c0, code); got != want {
						return fmt.Errorf("UTF8Title code=%d runeLen=%d want %d", code, got, want)
					}
				}
				sawUTF8RuneLens.Store(true)
				return nil
			})
			if err != nil {
				t.Fatalf("PopulateDictRuneLens scan: %v", err)
			}
			if !sawUTF8RuneLens.Load() {
				t.Fatalf("expected to observe populated DictRuneLens on UTF8Title")
			}
		})

		// MaxScanDocs enforcement: even when PREWHERE prunes 100% of parts (Tag=778),
		// small MaxScanDocs MUST fail with ErrScanLimitExceeded!
		t.Run("MaxScanDocsEnforcedOnPreWherePrunedParts", func(t *testing.T) {
			zeroFilter := Bin(OpEq, Field("Tag"), Lit(Int64Value(778)))
			plans := []QueryPlan{
				{
					Filter: zeroFilter,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
						Aggs: []AggSpec{{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("UTF8Title"))}},
					},
				},
				{
					Filter: zeroFilter,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "Region", Expr: Field("Region")}},
						Aggs: []AggSpec{{Name: "sum_m", Op: AggSum, Expr: Field("Metric")}},
					},
				},
				{
					Filter: zeroFilter,
					PostProject: []NamedExpr{
						{Name: "EventTime", Expr: Field("EventTime")},
						{Name: "UTF8Title", Expr: Field("UTF8Title")},
						{Name: "URL", Expr: Field("URL")},
					},
					OrderBy: []OrderBySpec{{Field: "EventTime", Desc: true}},
					Limit:   5,
				},
				{
					Filter: zeroFilter,
					GroupBy: &GroupBySpec{
						Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
					},
				},
			}
			for i, p := range plans {
				opts := baseOpts
				opts.MaxScanDocs = 50
				cp, err := Compile(fx.colCol, fx.mgr, p, opts)
				if err != nil {
					t.Fatalf("plan %d compile: %v", i, err)
				}
				if _, err := cp.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
					t.Fatalf("plan %d MaxScanDocs=50: got err=%v want ErrScanLimitExceeded", i, err)
				}
			}

			// Verify early-stop LIMIT 3 with tight MaxScanDocs still succeeds when rows match early!
			earlyPlan := QueryPlan{
				Filter: Bin(OpGte, Field("Tag"), Lit(Int64Value(0))),
				PostProject: []NamedExpr{
					{Name: "EventTime", Expr: Field("EventTime")},
					{Name: "UTF8Title", Expr: Field("UTF8Title")},
				},
				Limit: 3,
			}
			earlyOpts := baseOpts
			earlyOpts.Workers = 1
			earlyOpts.MaxScanDocs = 10
			cpEarly, err := Compile(fx.colCol, fx.mgr, earlyPlan, earlyOpts)
			if err != nil {
				t.Fatalf("earlyPlan compile: %v", err)
			}
			res, err := cpEarly.Execute(ctx)
			if err != nil {
				t.Fatalf("earlyPlan exec: %v", err)
			}
			if len(res.Rows) != 3 {
				t.Fatalf("earlyPlan got %d rows want 3", len(res.Rows))
			}
		})
	}

	// 4 parts x 24576 rows non-null = 3 granules (8192 rows) per part: tests part AND true sub-part granule pruning!
	t.Run("InsertOnlyNonNullMultiGranule", func(t *testing.T) { runSuite(t, 4, 24576, false, false) })
	// 4 parts x 512 rows nullable with NULLs & missing fields: tests SQL/Mongo null semantics + part-level pruning!
	t.Run("NullableAndMissing", func(t *testing.T) { runSuite(t, 4, 512, true, false) })
	// 4 parts x 512 rows nullable with deletes & updates: tests Visible mask parity + part-level pruning!
	t.Run("WithMutationsVisibleMask", func(t *testing.T) { runSuite(t, 4, 512, true, true) })
}

// BenchmarkColumnarPreWhere_PayloadSkip measures the end-to-end query latency
// benefit of PREWHERE filter-first decoding on a selective multi-column query
// where only 2 of 8 parts and 1 of 3 granules per surviving part match.
func BenchmarkColumnarPreWhere_PayloadSkip(b *testing.B) {
	ctx := context.Background()
	fx := setupPreWhereTestFixture(b, 8, 24576, false, false, false)

	plan := QueryPlan{
		Filter: Bin(OpEq, Field("Tag"), Lit(Int64Value(777))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "CounterID", Expr: Field("CounterID")},
				{Name: "UTF8Title", Expr: Field("UTF8Title")},
			},
			Aggs: []AggSpec{
				{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
				{Name: "cnt", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "CounterID"}, {Field: "UTF8Title"}},
	}
	opts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
		OmitRowID:     true,
	}

	b.Run("WithPreWhere", func(b *testing.B) {
		columnarPreFilterForceDisable.Store(false)
		cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		var lastStats collections.ColumnarBatchScanStats
		obs := func(s collections.ColumnarBatchScanStats) { lastStats = s }
		prev := columnarPreFilterStatsHook.Swap(&obs)
		if _, err := cp.Execute(ctx); err != nil {
			columnarPreFilterStatsHook.Store(prev)
			b.Fatalf("warmup: %v", err)
		}
		columnarPreFilterStatsHook.Store(prev)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("exec: %v", err)
			}
		}
		b.ReportMetric(float64(lastStats.PreFilterPartsPruned), "pre_parts_pruned/op")
		b.ReportMetric(float64(lastStats.PreFilterGranulesPruned), "pre_granules_pruned/op")
	})

	b.Run("WithoutPreWhere", func(b *testing.B) {
		columnarPreFilterForceDisable.Store(true)
		defer columnarPreFilterForceDisable.Store(false)
		cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("exec: %v", err)
			}
		}
	})
}

// BenchmarkDictRuneLens_CachedMixedUTF8 compares accumulateInt64KeyDictLenPart
// on a mixed-UTF8 dictionary with cached DictRuneLens vs without DictRuneLens.
func BenchmarkDictRuneLens_CachedMixedUTF8(b *testing.B) {
	ctx := context.Background()
	const (
		dictLen = 4096
		rows    = 65536
	)
	entries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		entries[i] = fmt.Sprintf("https://пример.рф/статья/%04d/日本語-café-🚀-%d", i, i*17)
	}
	arena, offs := buildFlatDictArena(entries)
	runeLens := buildTestRuneLens(entries)
	intKeys := make([]int64, rows)
	codes := make([]int64, rows)
	for r := 0; r < rows; r++ {
		intKeys[r] = int64(r % 256)
		codes[r] = int64(r % dictLen)
	}

	plan := columnarDictEvalPlan{
		keyKind:   dictEvalKeyField,
		keySlot:   0,
		hasLenAgg: true,
		aggs: []dictEvalAggSpec{
			{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
			{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
		},
	}
	specs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}

	runBench := func(b *testing.B, withRuneLens, withValidUTF8 bool) {
		var rl []uint32
		if withRuneLens {
			rl = runeLens
		}
		batch := &collections.ProjectedColumnBatch{
			Rows: rows,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: intKeys},
				{
					Kind:          collections.ProjectedColumnString,
					DictArena:     arena,
					DictOffsets:   offs,
					DictCodes:     codes,
					DictValidUTF8: withValidUTF8,
					DictRuneLens:  rl,
				},
			},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			scr := AcquireExecutorScratch(0)
			scr.GroupKeys = make([]Value, 1)
			tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, &scr.Bytes, &scr.Values, 0, nil)
			if err != nil {
				b.Fatalf("newArenaGroupTable: %v", err)
			}
			if ok, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, false, nil, tbl, scr); err != nil || !ok {
				b.Fatalf("accumulateInt64KeyDictLenPart ok=%v err=%v", ok, err)
			}
			scr.Release()
		}
	}

	b.Run("WithCachedDictRuneLens", func(b *testing.B) { runBench(b, true, true) })
	b.Run("WithDictValidUTF8SWAR", func(b *testing.B) { runBench(b, false, true) })
	b.Run("FallbackUncachedSWAR", func(b *testing.B) { runBench(b, false, false) })
}
