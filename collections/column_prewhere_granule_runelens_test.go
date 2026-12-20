package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func TestCountValidUTF8RunesSWAR_ExhaustiveParity(t *testing.T) {
	tokens := []string{
		"a", "Z", "0", "/",
		"é", "ü", "Я", // 2-byte UTF-8
		"日", "本", "語", "€", // 3-byte UTF-8
		"🚀", "😀", "𝄞", // 4-byte UTF-8
	}
	if got := countValidUTF8RunesSWAR(nil); got != 0 {
		t.Fatalf("nil: got %d want 0", got)
	}
	if got := countValidUTF8RunesSWAR([]byte{}); got != 0 {
		t.Fatalf("empty: got %d want 0", got)
	}
	var sb strings.Builder
	for length := 0; length <= 96; length++ {
		sb.Reset()
		for i := 0; i < length; i++ {
			sb.WriteString(tokens[(i*7+length)%len(tokens)])
		}
		b := []byte(sb.String())
		want := utf8.RuneCount(b)
		got := countValidUTF8RunesSWAR(b)
		if got != want {
			t.Fatalf("iter=%d bytes=%d: countValidUTF8RunesSWAR=%d want %d (str=%q)", length, len(b), got, want, sb.String())
		}
	}
	// Pure ASCII prefixes of lengths 0..64 followed by multi-byte tail.
	for pad := 0; pad <= 64; pad++ {
		s := strings.Repeat("x", pad) + "café-日本語-🚀" + strings.Repeat("y", pad%13)
		b := []byte(s)
		want := utf8.RuneCount(b)
		if got := countValidUTF8RunesSWAR(b); got != want {
			t.Fatalf("pad=%d: got %d want %d", pad, got, want)
		}
	}
}

func TestColumnBlockCache_DictValidUTF8AndLazyRuneLens(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "ascii_col", Path: "ascii_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_col", Path: "utf8_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "invalid_col", Path: "invalid_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "split_bad", Path: "split_bad", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"ascii_col":   {ValuesByCode: true},
			"utf8_col":    {ValuesByCode: true},
			"invalid_col": {ValuesByCode: true},
			"split_bad":   {ValuesByCode: true},
		},
	}
	utf8Vals := []string{
		"",
		"ascii-only-entry",
		"café-01",
		"https://example.org/日本語/path?q=🚀",
		strings.Repeat("z", 40) + "é😀",
		"Москва-2026",
	}
	invalidVals := []string{"alpha", "bad-\xff-bytes", "omega"}
	splitBadVals := []string{strings.Repeat("a", 31) + "\xc3", "\xa9tail", "plain"}

	rows := make([]typedColumnAdapterRow, 64)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":          {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"ascii_col":   {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.test/item/%03d", i%12)},
				"utf8_col":    {Type: ColumnStoreValueString, Present: true, String: utf8Vals[i%len(utf8Vals)]},
				"invalid_col": {Type: ColumnStoreValueString, Present: true, String: invalidVals[i%len(invalidVals)]},
				"split_bad":   {Type: ColumnStoreValueString, Present: true, String: splitBadVals[i%len(splitBadVals)]},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	names := []string{"id", "ascii_col", "utf8_col", "invalid_col", "split_bad"}

	for _, useCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache=%v", useCache), func(t *testing.T) {
			var cache *columnBlockCache
			if useCache {
				cache = newColumnBlockCache(16 << 20)
				defer cache.Close()
			}
			pk := i5BlockCachePartKey("/tmp/runelens_test", "ns", 7, 0)

			decode := func(populateRuneLens bool) ProjectedColumnBatch {
				parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
				if err != nil {
					t.Fatalf("parse: %v", err)
				}
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, useCache); err != nil {
					t.Fatalf("decode dicts: %v", err)
				}
				var scratch typedColumnProjectedBatchScratch
				scratch.skipStringDict = true
				scratch.skipDictBytes = true
				scratch.populateDictRuneLens = populateRuneLens
				scanDst := make(map[string][]int64, len(names))
				var scanColNames []string
				batch := ProjectedColumnBatch{
					Rows:     parsed.rowCount,
					Granules: parsed.granuleCount,
					Columns:  make([]ProjectedColumnSlice, len(names)),
				}
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, useCache, &scratch); err != nil {
					t.Fatalf("decode batch: %v", err)
				}
				return batch
			}

			// 1. PopulateDictRuneLens=false: pure ASCII reports DictValidUTF8=true at
			// zero cost, while non-ASCII dictionaries defer utf8.Valid classification.
			b0 := decode(false)
			if !b0.Columns[1].DictAllASCII || !b0.Columns[1].DictValidUTF8 || b0.Columns[1].DictRuneLens != nil {
				t.Fatalf("ascii_col(off): allASCII=%v validUTF8=%v runeLens=%v", b0.Columns[1].DictAllASCII, b0.Columns[1].DictValidUTF8, b0.Columns[1].DictRuneLens)
			}
			if b0.Columns[2].DictAllASCII || b0.Columns[2].DictValidUTF8 || b0.Columns[2].DictRuneLens != nil {
				t.Fatalf("utf8_col(off): expected deferred validUTF8=false, got allASCII=%v validUTF8=%v runeLens=%v", b0.Columns[2].DictAllASCII, b0.Columns[2].DictValidUTF8, b0.Columns[2].DictRuneLens)
			}
			if b0.Columns[3].DictAllASCII || b0.Columns[3].DictValidUTF8 || b0.Columns[3].DictRuneLens != nil {
				t.Fatalf("invalid_col(off): allASCII=%v validUTF8=%v runeLens=%v", b0.Columns[3].DictAllASCII, b0.Columns[3].DictValidUTF8, b0.Columns[3].DictRuneLens)
			}
			if b0.Columns[4].DictAllASCII || b0.Columns[4].DictValidUTF8 || b0.Columns[4].DictRuneLens != nil {
				t.Fatalf("split_bad(off): allASCII=%v validUTF8=%v runeLens=%v", b0.Columns[4].DictAllASCII, b0.Columns[4].DictValidUTF8, b0.Columns[4].DictRuneLens)
			}

			var usedBefore int64
			if useCache {
				usedBefore = cache.Stats().UsedBytes
			}

			// 2. PopulateDictRuneLens=true: lazily classifies UTF-8 accurately and
			// builds DictRuneLens only for validUTF8 && !allASCII (utf8_col).
			b1 := decode(true)
			if !b1.Columns[1].DictAllASCII || !b1.Columns[1].DictValidUTF8 || b1.Columns[1].DictRuneLens != nil {
				t.Fatalf("ascii_col(on): allASCII=%v validUTF8=%v runeLens=%v", b1.Columns[1].DictAllASCII, b1.Columns[1].DictValidUTF8, b1.Columns[1].DictRuneLens)
			}
			if b1.Columns[2].DictAllASCII || !b1.Columns[2].DictValidUTF8 {
				t.Fatalf("utf8_col(on): expected allASCII=false validUTF8=true, got allASCII=%v validUTF8=%v", b1.Columns[2].DictAllASCII, b1.Columns[2].DictValidUTF8)
			}
			if b1.Columns[3].DictValidUTF8 || b1.Columns[3].DictRuneLens != nil || b1.Columns[4].DictValidUTF8 || b1.Columns[4].DictRuneLens != nil {
				t.Fatalf("invalid UTF-8 columns must classify DictValidUTF8=false and leave DictRuneLens nil")
			}
			utf8Col := b1.Columns[2]
			dictN := len(utf8Col.DictOffsets) - 1
			if len(utf8Col.DictRuneLens) != dictN {
				t.Fatalf("utf8_col DictRuneLens len=%d want %d", len(utf8Col.DictRuneLens), dictN)
			}
			for code := 0; code < dictN; code++ {
				entry := utf8Col.DictArena[utf8Col.DictOffsets[code]:utf8Col.DictOffsets[code+1]]
				want := uint32(utf8.RuneCount(entry))
				if utf8Col.DictRuneLens[code] != want {
					t.Fatalf("code=%d entry=%q: DictRuneLens=%d want %d", code, string(entry), utf8Col.DictRuneLens[code], want)
				}
			}

			if useCache {
				usedAfterFirst := cache.Stats().UsedBytes
				wantDelta := int64(dictN) * 4
				if usedAfterFirst-usedBefore != wantDelta {
					t.Fatalf("cache UsedBytes delta=%d want exact %d (before=%d after=%d)",
						usedAfterFirst-usedBefore, wantDelta, usedBefore, usedAfterFirst)
				}

				// 3. Second call reuses the exact same cached backing slice with zero additional bytes.
				b2 := decode(true)
				if len(b2.Columns[2].DictRuneLens) != dictN || &b2.Columns[2].DictRuneLens[0] != &utf8Col.DictRuneLens[0] {
					t.Fatalf("expected second cached decode to reuse identical DictRuneLens backing array")
				}
				if gotUsed := cache.Stats().UsedBytes; gotUsed != usedAfterFirst {
					t.Fatalf("second decode changed cache UsedBytes from %d to %d", usedAfterFirst, gotUsed)
				}
				// Subsequent PopulateDictRuneLens=false call sees cached DictValidUTF8=true at zero cost.
				b3 := decode(false)
				if !b3.Columns[2].DictValidUTF8 || b3.Columns[2].DictRuneLens != nil {
					t.Fatalf("utf8_col(post-warm off): expected validUTF8=true runeLens=nil, got validUTF8=%v runeLens=%v", b3.Columns[2].DictValidUTF8, b3.Columns[2].DictRuneLens)
				}

				// 4. Invalidation / Clear reclaims every accounted byte (including DictRuneLens).
				cache.InvalidateRoot("/tmp/runelens_test")
				if gotUsed := cache.Stats().UsedBytes; gotUsed != 0 {
					t.Fatalf("after InvalidateRoot UsedBytes=%d want 0", gotUsed)
				}
			}
		})
	}
}

func TestColumnBlockCache_DictRuneLensConcurrentAndBudgetBound(t *testing.T) {
	vals := make([]string, 256)
	for i := range vals {
		vals[i] = fmt.Sprintf("entry-%04d-日本語-%d-🚀", i, i%17)
	}
	// Build a cached dict directly and race 16 goroutines populating DictRuneLens,
	// plus verify strict budget enforcement when maxBytes is tiny.
	dict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	if dict.allASCII || dict.validUTF8.Load() != columnBlockDictUTF8Unknown {
		t.Fatalf("expected lazy unknown validUTF8 on non-ASCII dict, got allASCII=%v state=%d", dict.allASCII, dict.validUTF8.Load())
	}
	if !dict.ensureValidUTF8() || dict.validUTF8.Load() != columnBlockDictUTF8Valid {
		t.Fatalf("expected valid non-ASCII dict after ensureValidUTF8, got state=%d", dict.validUTF8.Load())
	}

	// Tight budget: fits dict itself, NOT dict + runeLens (256*4 = 1024 bytes).
	tightBudget := dict.approxBytes + 16
	tightCache := newColumnBlockCache(tightBudget)
	defer tightCache.Close()
	pk := i5BlockCachePartKey("/tmp/tight_runelens", "ns", 1, 0)
	if !tightCache.putDict(pk, "url", columnBlockDictModeValuesByCode, dict) {
		t.Fatalf("expected dict to fit in tightCache")
	}
	compactPart := tightCache.internPartKey(pk)
	colID := tightCache.internCol("url")
	lens := tightCache.getOrBuildDictRuneLensCompact(compactPart, colID, dict)
	if len(lens) != len(vals) {
		t.Fatalf("tight budget still must return accurate lens, got len=%d want %d", len(lens), len(vals))
	}
	for i, s := range vals {
		if lens[i] != uint32(utf8.RuneCountInString(s)) {
			t.Fatalf("tight lens[%d]=%d want %d", i, lens[i], utf8.RuneCountInString(s))
		}
	}
	if st := tightCache.Stats(); st.UsedBytes > tightBudget {
		t.Fatalf("tightCache exceeded budget: used=%d max=%d", st.UsedBytes, tightBudget)
	}
	// Self-eviction guard: failing to reserve space for runeLens must not evict dict itself.
	if gotDict, ok := tightCache.getDict(pk, "url", columnBlockDictModeValuesByCode); !ok || gotDict != dict {
		t.Fatalf("tightCache self-evicted dict while attempting runeLens reservation: ok=%v", ok)
	}
	tightCache.Clear()
	if st := tightCache.Stats(); st.UsedBytes != 0 {
		t.Fatalf("tightCache UsedBytes after Clear=%d want 0", st.UsedBytes)
	}

	// Concurrent race test on ample cache.
	dict2 := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	cache := newColumnBlockCache(4 << 20)
	defer cache.Close()
	if !cache.putDict(pk, "url", columnBlockDictModeValuesByCode, dict2) {
		t.Fatalf("putDict failed")
	}
	cp2 := cache.internPartKey(pk)
	cid2 := cache.internCol("url")
	baseUsed := cache.Stats().UsedBytes

	var wg sync.WaitGroup
	results := make([][]uint32, 16)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			results[id] = cache.getOrBuildDictRuneLensCompact(cp2, cid2, dict2)
		}(g)
	}
	wg.Wait()

	for g := 0; g < 16; g++ {
		if len(results[g]) != len(vals) {
			t.Fatalf("goroutine %d len=%d want %d", g, len(results[g]), len(vals))
		}
		if &results[g][0] != &results[0][0] {
			t.Fatalf("goroutine %d got different backing slice than goroutine 0", g)
		}
	}
	wantExtra := int64(len(vals)) * 4
	if gotDelta := cache.Stats().UsedBytes - baseUsed; gotDelta != wantExtra {
		t.Fatalf("concurrent UsedBytes delta=%d want exact %d", gotDelta, wantExtra)
	}
	cache.Clear()
	if got := cache.Stats().UsedBytes; got != 0 {
		t.Fatalf("UsedBytes after Clear=%d want 0", got)
	}
}

func TestTypedColumnAdapterComputeBlockMask_StringRangeAndPredicates(t *testing.T) {
	// Build a single part with 8 granules of 64 rows each (512 rows).
	// Granule g (0..7) has sorted date strings:
	//   g=0: "2013-07-01", "2013-07-02"
	//   g=1: "2013-07-03", "2013-07-04"
	//   ...
	//   g=7: "2013-07-15", "2013-07-16"
	// Granule g also has constant region "r0".."r7" (testing != and NOT IN pruning)
	// and nullable opt_date (null in granules 0 and 1, same as event_date in 2..7).
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_date", Path: "event_date", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_date", Path: "opt_date", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	const numGranules = 8
	const rowsPerGranule = 64
	rows := make([]typedColumnAdapterRow, numGranules*rowsPerGranule)
	for g := 0; g < numGranules; g++ {
		d0 := fmt.Sprintf("2013-07-%02d", g*2+1)
		d1 := fmt.Sprintf("2013-07-%02d", g*2+2)
		reg := fmt.Sprintf("r%d", g)
		for r := 0; r < rowsPerGranule; r++ {
			idx := g*rowsPerGranule + r
			dt := d0
			if r >= rowsPerGranule/2 {
				dt = d1
			}
			optVal := columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
			if g >= 2 {
				optVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: dt}
			}
			rows[idx] = typedColumnAdapterRow{
				PrimaryID: int64(idx),
				Values: map[string]columnDeclaredValue{
					"id":         {Type: ColumnStoreValueInt64, Present: true, Int64: int64(idx)},
					"event_date": {Type: ColumnStoreValueString, Present: true, String: dt},
					"region":     {Type: ColumnStoreValueString, Present: true, String: reg},
					"opt_date":   optVal,
				},
			}
		}
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: rowsPerGranule,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"event_date": {ValuesByCode: true},
			"region":     {ValuesByCode: true},
			"opt_date":   {ValuesByCode: true},
		},
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	type testCase struct {
		name     string
		preds    []ColumnZonePredicate
		wantKept []int // expected kept granule indices (0..7)
	}
	cases := []testCase{
		{
			name:     "eq_single_granule",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpEq, IsString: true, StrVal: "2013-07-07"}},
			wantKept: []int{3},
		},
		{
			name:     "eq_absent_value",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpEq, IsString: true, StrVal: "2013-07-99"}},
			wantKept: []int{},
		},
		{
			name:     "gte_exact_boundary",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-13"}},
			wantKept: []int{6, 7},
		},
		{
			name:     "gt_exact_boundary",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpGt, IsString: true, StrVal: "2013-07-12"}},
			wantKept: []int{6, 7},
		},
		{
			name:     "gt_between_values",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpGt, IsString: true, StrVal: "2013-07-12a"}},
			wantKept: []int{6, 7},
		},
		{
			name:     "gt_beyond_max",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpGt, IsString: true, StrVal: "2013-07-16"}},
			wantKept: []int{},
		},
		{
			name:     "lte_exact_boundary",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-04"}},
			wantKept: []int{0, 1},
		},
		{
			name:     "lt_exact_boundary",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpLt, IsString: true, StrVal: "2013-07-05"}},
			wantKept: []int{0, 1},
		},
		{
			name:     "lt_before_min",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpLt, IsString: true, StrVal: "2013-07-01"}},
			wantKept: []int{},
		},
		{
			name: "range_between_dates",
			preds: []ColumnZonePredicate{
				{Column: "event_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-05"},
				{Column: "event_date", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-08"},
			},
			wantKept: []int{2, 3},
		},
		{
			name:     "negated_lt_is_gte",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpLt, IsString: true, StrVal: "2013-07-13", Negated: true}},
			wantKept: []int{6, 7},
		},
		{
			name:     "negated_gt_is_lte",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpGt, IsString: true, StrVal: "2013-07-04", Negated: true}},
			wantKept: []int{0, 1},
		},
		{
			name:     "neq_constant_granule",
			preds:    []ColumnZonePredicate{{Column: "region", Op: ColumnZoneOpNeq, IsString: true, StrVal: "r3"}},
			wantKept: []int{0, 1, 2, 4, 5, 6, 7},
		},
		{
			name:     "negated_eq_constant_granule",
			preds:    []ColumnZonePredicate{{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "r5", Negated: true}},
			wantKept: []int{0, 1, 2, 3, 4, 6, 7},
		},
		{
			name:     "in_subset",
			preds:    []ColumnZonePredicate{{Column: "event_date", Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"2013-07-03", "2013-07-15", "missing"}}},
			wantKept: []int{1, 7},
		},
		{
			name:     "not_in_constant_granules",
			preds:    []ColumnZonePredicate{{Column: "region", Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"r0", "r7"}, Negated: true}},
			wantKept: []int{1, 2, 3, 4, 5, 6},
		},
		{
			name: "nullable_positive_range_prunes_all_null_and_out_of_range",
			preds: []ColumnZonePredicate{
				{Column: "opt_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-09"},
				{Column: "opt_date", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-12"},
			},
			wantKept: []int{4, 5},
		},
		{
			name:     "nullable_neq_must_not_prune",
			preds:    []ColumnZonePredicate{{Column: "opt_date", Op: ColumnZoneOpNeq, IsString: true, StrVal: "2013-07-05"}},
			wantKept: []int{0, 1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:     "nullable_negated_lt_must_not_prune",
			preds:    []ColumnZonePredicate{{Column: "opt_date", Op: ColumnZoneOpLt, IsString: true, StrVal: "2013-07-09", Negated: true}},
			wantKept: []int{0, 1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:     "nullable_negated_gt_must_not_prune",
			preds:    []ColumnZonePredicate{{Column: "opt_date", Op: ColumnZoneOpGt, IsString: true, StrVal: "2013-07-05", Negated: true}},
			wantKept: []int{0, 1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:     "nullable_negated_eq_must_not_prune",
			preds:    []ColumnZonePredicate{{Column: "opt_date", Op: ColumnZoneOpEq, IsString: true, StrVal: "2013-07-05", Negated: true}},
			wantKept: []int{0, 1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:     "nullable_negated_in_must_not_prune",
			preds:    []ColumnZonePredicate{{Column: "opt_date", Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"2013-07-05"}, Negated: true}},
			wantKept: []int{0, 1, 2, 3, 4, 5, 6, 7},
		},
	}

	dictModesList := []struct {
		label    string
		useCache bool
		fwdOnly  bool
	}{
		{label: "cached_flat", useCache: true},
		{label: "uncached_slice", useCache: false},
		{label: "forward_map_only", useCache: false, fwdOnly: true},
	}

	for _, dm := range dictModesList {
		t.Run(dm.label, func(t *testing.T) {
			opts := adapterOpts
			if dm.fwdOnly {
				opts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
					"event_date": {Forward: true},
					"region":     {Forward: true},
					"opt_date":   {Forward: true},
				}
			}
			var cache *columnBlockCache
			if dm.useCache {
				cache = newColumnBlockCache(8 << 20)
				defer cache.Close()
			}
			pk := i5BlockCachePartKey("/tmp/str_granule_prune", "ns", 1, 0)
			parsed, err := typedColumnAdapterParseProjectedPartMetadata(opts, img.Bytes, false)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, opts, cache, pk, dm.useCache); err != nil {
				t.Fatalf("decode dicts: %v", err)
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					mask, kept, total, active := typedColumnAdapterComputeBlockMask(parsed.part, tc.preds)
					var gotKept []int
					if !active {
						for g := 0; g < numGranules; g++ {
							gotKept = append(gotKept, g)
						}
					} else {
						if total != numGranules {
							t.Fatalf("total=%d want %d", total, numGranules)
						}
						for g, k := range mask {
							if k {
								gotKept = append(gotKept, g)
							}
						}
						if kept != len(gotKept) {
							t.Fatalf("kept=%d != mask true count %d", kept, len(gotKept))
						}
					}
					if !slices.Equal(gotKept, tc.wantKept) {
						t.Fatalf("kept granules=%v want %v (active=%v)", gotKept, tc.wantKept, active)
					}
				})
			}
		})
	}
}

func openPrewhereManager(t testing.TB) *CollectionManager {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close collection manager: %v", err)
		}
		// The owner stops cached services before closing the backend.
		if err := cleanup(); err != nil {
			t.Errorf("close cached backend: %v", err)
		}
	})
	return mgr
}

func openPrewhereTestCollection(t testing.TB, name string, numParts, rowsPerPart int) *Collection {
	t.Helper()
	mgr := openPrewhereManager(t)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"sort_key": [{"column": "event_date"}, {"column": "counter_id"}],
			"columns": [
				{"name": "counter_id", "path": "counter_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "event_date", "path": "event_date", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "user_id", "path": "user_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "referer", "path": "referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "title", "path": "title", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "score", "path": "score", "value_type": "double", "owner": "typed_column_part"},
				{"name": "flag", "path": "flag", "value_type": "bool", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			// CounterID is 1..1000 in every part, except a rare value 999999 only
			// in part 0 (in date "2013-07-01" -> strictly inside granule 0).
			counterID := int64((i % 1000) + 1)
			if p == 0 && i < 16 {
				counterID = 999999
			}
			// 4096 rows per date (2 dates per 8192-row granule) so sorted
			// (event_date, counter_id) granules align cleanly on date boundaries:
			// granule 0: 01..02, granule 1: 03..04, granule 2: 05..06, ...
			day := i / 4096
			eventDate := fmt.Sprintf("2013-07-%02d", day+1)
			userID := int64(p*1000000 + i)
			url := fmt.Sprintf("https://example.org/p%02d/d%02d/item-%05d?k=café", p, day, i%256)
			referer := fmt.Sprintf("https://ref.test/src/%02d/%04d-日本語", p, i%128)
			title := fmt.Sprintf("Page %d-%d 🚀", p, i%64)
			score := float64(p) + float64(i%100)*0.5
			flag := (i+p)%3 == 0
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			docs[i] = []byte(fmt.Sprintf(
				`{"counter_id":%d,"event_date":%q,"user_id":%d,"url":%q,"referer":%q,"title":%q,"score":%.1f,"flag":%t}`,
				counterID, eventDate, userID, url, referer, title, score, flag,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col
}

func TestScanProjectedColumnsParallel_PreFilterPartAndGranulePruning(t *testing.T) {
	// 12 parts, 24576 rows/part (3 granules of 8192 rows per part).
	// counter_id == 999999 exists ONLY in part 0, rows [6144, 6160) -> granule 0 of part 0!
	// Also test keeping 2 non-adjacent granules (granules 0 and 2) in every part.
	col := openPrewhereTestCollection(t, "prewhere_part_granule", 12, 24576)

	for _, useCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache=%v", useCache), func(t *testing.T) {
			var restoreCache func()
			var cache *columnBlockCache
			if useCache {
				cache = newColumnBlockCache(64 << 20)
				restoreCache = setGlobalColumnBlockCacheForTest(cache)
			} else {
				restoreCache = setGlobalColumnBlockCacheForTest(nil)
			}
			defer func() {
				restoreCache()
				if cache != nil {
					cache.Close()
				}
			}()

			// 1. Selective PreFilter on counter_id == 999999 (matches 1 of 12 parts, 1 of 3 granules in that part).
			//    Verify >90% payload dictionary decodes are skipped (11 of 12 parts decode 0 dictionaries!).
			var mu sync.Mutex
			var gotURLs []string
			var gotUserIDs []int64
			var gotRuneSum int64
			var stats ColumnarBatchScanStats
			var scanErr error

			dictDecodes := i1DictPruneDeltaDictDecodes(func() {
				stats, scanErr = col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"counter_id", "user_id", "url", "referer", "title"},
					ColumnarBatchScanOptions{
						Workers:                       4,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
						PopulateDictRuneLens:          true,
						PreFilterColumns:              []string{"counter_id"},
						PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
							if len(pre.Columns) != 1 || pre.Columns[0].Name != "counter_id" {
								return false, fmt.Errorf("unexpected prefilter columns: %d", len(pre.Columns))
							}
							if len(keepGranules) != 3 || len(pre.GranuleRowOffsets) != 4 {
								return false, fmt.Errorf("expected 3 granules & 4 offsets, got %d / %d", len(keepGranules), len(pre.GranuleRowOffsets))
							}
							cids := pre.Columns[0].Int64s
							anyMatch := false
							for g := range keepGranules {
								start, end := pre.GranuleRowOffsets[g], pre.GranuleRowOffsets[g+1]
								gMatch := false
								for r := start; r < end; r++ {
									if cids[r] == 999999 {
										gMatch = true
										break
									}
								}
								keepGranules[g] = gMatch
								if gMatch {
									anyMatch = true
								}
							}
							return anyMatch, nil
						},
					},
					func(_ int, batch *ProjectedColumnBatch) error {
						// Only 1 granule (8192 rows) should be delivered for part 0.
						if batch.Granules != 1 || batch.Rows != 8192 {
							return fmt.Errorf("expected 1 granule (8192 rows), got granules=%d rows=%d", batch.Granules, batch.Rows)
						}
						cids := batch.Columns[0].Int64s
						uids := batch.Columns[1].Int64s
						urlCol := batch.Columns[2]
						if !urlCol.DictValidUTF8 || urlCol.DictAllASCII || len(urlCol.DictRuneLens) == 0 {
							return fmt.Errorf("expected cached DictRuneLens on mixed-UTF8 url column")
						}
						mu.Lock()
						for r := 0; r < batch.Rows; r++ {
							if cids[r] == 999999 {
								code := urlCol.DictCodes[r]
								u := string(urlCol.DictArena[urlCol.DictOffsets[code]:urlCol.DictOffsets[code+1]])
								gotURLs = append(gotURLs, u)
								gotUserIDs = append(gotUserIDs, uids[r])
								gotRuneSum += int64(urlCol.DictRuneLens[code])
							}
						}
						mu.Unlock()
						return nil
					},
				)
			})
			if scanErr != nil {
				t.Fatalf("PreFilter scan failed: %v", scanErr)
			}
			if stats.PartsTotal != 12 || stats.PartsScanned != 1 || stats.PartsPruned != 11 || stats.PreFilterPartsPruned != 11 {
				t.Fatalf("unexpected part stats: %+v", stats)
			}
			if stats.GranulesScanned != 1 || stats.GranulesPruned != 35 || stats.PreFilterGranulesPruned != 35 {
				t.Fatalf("unexpected granule stats: %+v", stats)
			}
			// Only 1 surviving part should decode payload dictionaries (11/12 = 91.7% skipped!).
			if dictDecodes != 1 {
				t.Fatalf("dictDecodes=%d want 1 (11 pruned parts must skip payload dict decode)", dictDecodes)
			}
			if len(gotURLs) != 16 || len(gotUserIDs) != 16 {
				t.Fatalf("got %d matches want 16", len(gotURLs))
			}
			var wantRuneSum int64
			for _, u := range gotURLs {
				wantRuneSum += int64(utf8.RuneCountInString(u))
			}
			if gotRuneSum != wantRuneSum {
				t.Fatalf("gotRuneSum=%d want %d", gotRuneSum, wantRuneSum)
			}

			// 2. Multi-granule compaction path (keep granules 0 and 2, drop granule 1) +
			//    overlap columns (event_date, counter_id) + payload columns (url, score, flag).
			//    Verify bit-for-bit parity against full scan!
			wantRows := make(map[int64]string)
			_, err := col.ScanProjectedColumnsParallel(
				context.Background(),
				[]string{"event_date", "counter_id", "user_id", "url", "score", "flag"},
				ColumnarBatchScanOptions{Workers: 4},
				func(_ int, batch *ProjectedColumnBatch) error {
					ed := batch.Columns[0]
					cid := batch.Columns[1].Int64s
					uid := batch.Columns[2].Int64s
					urlCol := batch.Columns[3]
					sc := batch.Columns[4].Float64s
					fl := batch.Columns[5].Bools
					mu.Lock()
					for r := 0; r < batch.Rows; r++ {
						d := ed.Dict[ed.DictCodes[r]]
						if d == "2013-07-01" || d == "2013-07-06" {
							wantRows[uid[r]] = fmt.Sprintf("%s|%d|%s|%.1f|%t", d, cid[r], urlCol.Dict[urlCol.DictCodes[r]], sc[r], fl[r])
						}
					}
					mu.Unlock()
					return nil
				},
			)
			if err != nil {
				t.Fatalf("baseline scan: %v", err)
			}

			gotRows := make(map[int64]string)
			stats2, err := col.ScanProjectedColumnsParallel(
				context.Background(),
				[]string{"event_date", "counter_id", "user_id", "url", "score", "flag"},
				ColumnarBatchScanOptions{
					Workers:          4,
					PreFilterColumns: []string{"event_date", "counter_id"},
					PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
						ed := pre.Columns[0]
						anyMatch := false
						for g := range keepGranules {
							start, end := pre.GranuleRowOffsets[g], pre.GranuleRowOffsets[g+1]
							gMatch := false
							for r := start; r < end; r++ {
								d := ed.Dict[ed.DictCodes[r]]
								if d == "2013-07-01" || d == "2013-07-06" {
									gMatch = true
									break
								}
							}
							keepGranules[g] = gMatch
							if gMatch {
								anyMatch = true
							}
						}
						return anyMatch, nil
					},
				},
				func(_ int, batch *ProjectedColumnBatch) error {
					if batch.Granules != 2 || len(batch.GranuleRowOffsets) != 3 {
						return fmt.Errorf("expected 2 kept granules (granules 0 and 2), got %d (offsets=%d)", batch.Granules, len(batch.GranuleRowOffsets))
					}
					ed := batch.Columns[0]
					cid := batch.Columns[1].Int64s
					uid := batch.Columns[2].Int64s
					urlCol := batch.Columns[3]
					sc := batch.Columns[4].Float64s
					fl := batch.Columns[5].Bools
					mu.Lock()
					for r := 0; r < batch.Rows; r++ {
						d := ed.Dict[ed.DictCodes[r]]
						if d == "2013-07-01" || d == "2013-07-06" {
							gotRows[uid[r]] = fmt.Sprintf("%s|%d|%s|%.1f|%t", d, cid[r], urlCol.Dict[urlCol.DictCodes[r]], sc[r], fl[r])
						}
					}
					mu.Unlock()
					return nil
				},
			)
			if err != nil {
				t.Fatalf("multi-granule PreFilter scan: %v", err)
			}
			if stats2.GranulesScanned != 24 || stats2.GranulesPruned != 12 || stats2.PreFilterGranulesPruned != 12 {
				t.Fatalf("unexpected multi-granule stats: %+v", stats2)
			}
			if len(gotRows) != len(wantRows) {
				t.Fatalf("gotRows=%d want %d", len(gotRows), len(wantRows))
			}
			for uid, want := range wantRows {
				if gotRows[uid] != want {
					t.Fatalf("uid=%d: got %q want %q", uid, gotRows[uid], want)
				}
			}

			// 3. Combined String ZonePredicate (granule pruning) + PreFilter further narrowing.
			stats3, err := col.ScanProjectedColumnsParallel(
				context.Background(),
				[]string{"event_date", "counter_id", "url"},
				ColumnarBatchScanOptions{
					Workers: 4,
					ZonePredicates: []ColumnZonePredicate{
						{Column: "event_date", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
						{Column: "event_date", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-02"},
					},
					PreFilterColumns: []string{"counter_id"},
					PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
						// Zone predicate already pruned granules 1 & 2 (which hold 2013-07-03..06),
						// leaving only granule 0 (2013-07-01..02).
						if len(keepGranules) != 1 {
							return false, fmt.Errorf("expected zone predicate to prune to 1 granule before PreFilter, got %d", len(keepGranules))
						}
						cids := pre.Columns[0].Int64s
						for _, v := range cids {
							if v == 999999 {
								return true, nil
							}
						}
						keepGranules[0] = false
						return true, nil // test all-false keepGranules prunes whole part even if anyMatch=true
					},
				},
				func(_ int, batch *ProjectedColumnBatch) error {
					if batch.Rows != 8192 {
						return fmt.Errorf("expected 8192 rows, got %d", batch.Rows)
					}
					return nil
				},
			)
			if err != nil {
				t.Fatalf("combined zone+PreFilter scan: %v", err)
			}
			if stats3.PartsScanned != 1 || stats3.PartsPruned != 11 || stats3.PreFilterPartsPruned != 11 {
				t.Fatalf("combined zone+PreFilter stats=%+v", stats3)
			}
			if stats3.GranulesScanned != 1 || stats3.GranulesPruned != 35 {
				t.Fatalf("combined zone+PreFilter granule stats=%+v", stats3)
			}
		})
	}
}

func TestScanProjectedColumnsParallel_PreFilterVisibilityReadIntegrityAndErrors(t *testing.T) {
	mgr := openPrewhereManager(t)
	// Unsorted typed_column_part so mutation visibility (updates/deletes) is supported.
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "k", "path": "k", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "payload", "path": "payload", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "prewhere_vis", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("prewhere_vis")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 3 parts: part 0 (k=1..50), part 1 (k=101..150), part 2 (k=201..250).
	for p := 0; p < 3; p++ {
		ids := make([][]byte, 50)
		docs := make([][]byte, 50)
		for i := 0; i < 50; i++ {
			k := p*100 + i + 1
			ids[i] = []byte(fmt.Sprintf("id-%d", k))
			docs[i] = []byte(fmt.Sprintf(`{"k":%d,"payload":"val-%d"}`, k, k))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	// First verify insert-only IncludeDocIDs + PreFilter: PreFilter always sees
	// pre.DocIDs == nil (deferring TCS1 physical reads until survival), while fn
	// receives exact DocIDs for surviving parts.
	var mu sync.Mutex
	gotInsertOnly := make(map[int64]string)
	statsInsertOnly, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"k", "payload"},
		ColumnarBatchScanOptions{
			Workers:          2,
			ReadIntegrity:    ColumnAssetReadIntegrityVerify,
			IncludeDocIDs:    true,
			PreFilterColumns: []string{"k"},
			PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
				if keepGranules != nil {
					return false, fmt.Errorf("expected nil keepGranules when IncludeDocIDs is active")
				}
				if pre.DocIDs != nil {
					return false, fmt.Errorf("expected nil pre.DocIDs during PreFilter on insert-only scan")
				}
				for _, v := range pre.Columns[0].Int64s {
					if v == 125 {
						return true, nil
					}
				}
				return false, nil
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			ks := batch.Columns[0].Int64s
			pCol := batch.Columns[1]
			mu.Lock()
			for r := 0; r < batch.Rows; r++ {
				if ks[r] == 125 {
					gotInsertOnly[ks[r]] = pCol.Dict[pCol.DictCodes[r]] + "@" + string(batch.DocIDs[r])
				}
			}
			mu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("PreFilter insert-only IncludeDocIDs scan: %v", err)
	}
	if statsInsertOnly.PreFilterPartsPruned != 2 || statsInsertOnly.PartsScanned != 1 {
		t.Fatalf("insert-only IncludeDocIDs stats=%+v want PreFilterPartsPruned=2 PartsScanned=1", statsInsertOnly)
	}
	if gotInsertOnly[125] != "val-125@id-125" {
		t.Fatalf("insert-only k=125 got %q want %q", gotInsertOnly[125], "val-125@id-125")
	}

	// Delete k=110 and update k=120 to trigger mutation visibility.
	if err := col.Delete([]byte("id-110")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := col.Replace([]byte("id-120"), []byte(`{"k":120,"payload":"updated-120"}`)); err != nil {
		t.Fatalf("Replace: %v", err)
	}

	// Verify PreFilter preserves Visibility and ReadIntegrityVerify identically.
	got := make(map[int64]string)
	var preSawVisible atomic.Bool
	stats, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"k", "payload"},
		ColumnarBatchScanOptions{
			Workers:          2,
			ReadIntegrity:    ColumnAssetReadIntegrityVerify,
			IncludeDocIDs:    true,
			PreFilterColumns: []string{"k"},
			PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
				if keepGranules != nil {
					return false, fmt.Errorf("expected nil keepGranules when mutations/IncludeDocIDs active")
				}
				if pre.DocIDs != nil {
					return false, fmt.Errorf("expected nil pre.DocIDs during PreFilter on mutated scan")
				}
				if pre.Visible != nil {
					preSawVisible.Store(true)
				}
				ks := pre.Columns[0].Int64s
				for r, v := range ks {
					if pre.Visible != nil && !pre.Visible[r] {
						continue
					}
					if v == 110 || v == 120 || v == 125 {
						return true, nil
					}
				}
				return false, nil
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			ks := batch.Columns[0].Int64s
			pCol := batch.Columns[1]
			mu.Lock()
			for r := 0; r < batch.Rows; r++ {
				if batch.Visible != nil && !batch.Visible[r] {
					continue
				}
				if ks[r] == 110 || ks[r] == 120 || ks[r] == 125 {
					got[ks[r]] = pCol.Dict[pCol.DictCodes[r]] + "@" + string(batch.DocIDs[r])
				}
			}
			mu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("PreFilter visibility scan: %v", err)
	}
	if !preSawVisible.Load() {
		t.Fatalf("expected PreFilter to receive non-nil batch.Visible on mutated collection")
	}
	if stats.PreFilterPartsPruned < 2 {
		t.Fatalf("expected at least 2 non-matching parts pruned by PreFilter, got %+v", stats)
	}
	if _, deletedPresent := got[110]; deletedPresent {
		t.Fatalf("deleted row k=110 should not be visible")
	}
	if got[120] != "updated-120@id-120" {
		t.Fatalf("k=120 got %q want %q", got[120], "updated-120@id-120")
	}
	if got[125] != "val-125@id-125" {
		t.Fatalf("k=125 got %q want %q", got[125], "val-125@id-125")
	}

	// Verify PreFilter error propagation.
	sentinel := errors.New("prefilter boom")
	_, err = col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"k", "payload"},
		ColumnarBatchScanOptions{
			Workers:          2,
			PreFilterColumns: []string{"k"},
			PreFilter: func(_ int, _ *ProjectedColumnBatch, _ []bool) (bool, error) {
				return false, sentinel
			},
		},
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}

	// Verify unknown PreFilterColumns fails closed with ErrColumnQueryPlanUnsupported.
	_, err = col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"k"},
		ColumnarBatchScanOptions{
			PreFilterColumns: []string{"nonexistent"},
			PreFilter: func(_ int, _ *ProjectedColumnBatch, _ []bool) (bool, error) {
				return true, nil
			},
		},
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("expected ErrColumnQueryPlanUnsupported for unknown prefilter column, got %v", err)
	}
}

func BenchmarkScanProjectedColumnsParallel_PreFilterSelective(b *testing.B) {
	// 20 parts x 16384 rows (2 granules/part = 40 granules total).
	// counter_id == 999999 matches only 16 rows in granule 0 of part 0 (1/20 parts, 1/40 granules -> 97.5% skip!).
	col := openPrewhereTestCollection(b, "bench_prewhere_selective", 20, 16384)

	projected := []string{"counter_id", "user_id", "url", "referer", "title", "score", "flag"}

	// Run uncached (cold decode per iteration) to measure payload decode skip directly.
	b.Run("NoPreFilter_Cold", func(b *testing.B) {
		restore := setGlobalColumnBlockCacheForTest(nil)
		defer restore()
		b.ReportAllocs()
		b.ResetTimer()
		var totalMatches int64
		for i := 0; i < b.N; i++ {
			var matches atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(
				context.Background(),
				projected,
				ColumnarBatchScanOptions{
					Workers:                       4,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
				},
				func(_ int, batch *ProjectedColumnBatch) error {
					cids := batch.Columns[0].Int64s
					var local int64
					for _, v := range cids {
						if v == 999999 {
							local++
						}
					}
					if local > 0 {
						matches.Add(local)
					}
					return nil
				},
			)
			if err != nil {
				b.Fatal(err)
			}
			totalMatches += matches.Load()
		}
		if totalMatches != int64(b.N)*16 {
			b.Fatalf("matches=%d want %d", totalMatches, int64(b.N)*16)
		}
	})

	b.Run("PreFilter_Cold", func(b *testing.B) {
		restore := setGlobalColumnBlockCacheForTest(nil)
		defer restore()
		b.ReportAllocs()
		b.ResetTimer()
		var totalMatches int64
		var totalParts, prunedParts, totalGranules, prunedGranules int64
		for i := 0; i < b.N; i++ {
			var matches atomic.Int64
			stats, err := col.ScanProjectedColumnsParallel(
				context.Background(),
				projected,
				ColumnarBatchScanOptions{
					Workers:                       4,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					PreFilterColumns:              []string{"counter_id"},
					PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
						cids := pre.Columns[0].Int64s
						anyMatch := false
						for g := range keepGranules {
							start, end := pre.GranuleRowOffsets[g], pre.GranuleRowOffsets[g+1]
							gMatch := false
							for r := start; r < end; r++ {
								if cids[r] == 999999 {
									gMatch = true
									break
								}
							}
							keepGranules[g] = gMatch
							if gMatch {
								anyMatch = true
							}
						}
						return anyMatch, nil
					},
				},
				func(_ int, batch *ProjectedColumnBatch) error {
					cids := batch.Columns[0].Int64s
					var local int64
					for _, v := range cids {
						if v == 999999 {
							local++
						}
					}
					if local > 0 {
						matches.Add(local)
					}
					return nil
				},
			)
			if err != nil {
				b.Fatal(err)
			}
			totalMatches += matches.Load()
			totalParts += stats.PartsTotal
			prunedParts += stats.PreFilterPartsPruned
			totalGranules += stats.GranulesScanned + stats.GranulesPruned
			prunedGranules += stats.PreFilterGranulesPruned
		}
		if totalMatches != int64(b.N)*16 {
			b.Fatalf("matches=%d want %d", totalMatches, int64(b.N)*16)
		}
		if totalParts > 0 {
			b.ReportMetric(100.0*float64(prunedParts)/float64(totalParts), "parts_skipped_%")
		}
		if totalGranules > 0 {
			b.ReportMetric(100.0*float64(prunedGranules)/float64(totalGranules), "granules_skipped_%")
		}
	})
}

func BenchmarkColumnBlockCache_DictRuneLens(b *testing.B) {
	const dictN = 16384
	vals := make([]string, dictN)
	for i := range vals {
		if i%4 == 0 {
			vals[i] = fmt.Sprintf("https://example.org/日本語/page-%05d?ref=café-🚀", i)
		} else {
			vals[i] = fmt.Sprintf("https://cdn.example.org/p/%02d/item-%06d.html?q=%d", i%32, i, i%997)
		}
	}
	baseDict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	if baseDict.allASCII || !baseDict.ensureValidUTF8() {
		b.Fatalf("expected valid mixed-UTF8 dict")
	}

	b.Run("Uncached_utf8RuneCount", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			arena := baseDict.dictArena
			offs := baseDict.dictOffsets
			sum := 0
			for c := 0; c < dictN; c++ {
				sum += utf8.RuneCount(arena[offs[c]:offs[c+1]])
			}
			sink += sum
		}
		_ = sink
	})

	b.Run("ColdBuild_SWAR_POPCNT", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint32
		for i := 0; i < b.N; i++ {
			lens := baseDict.computeRuneLens()
			sink += lens[dictN-1]
		}
		_ = sink
	})

	b.Run("HotCached_AtomicLoad", func(b *testing.B) {
		cache := newColumnBlockCache(32 << 20)
		defer cache.Close()
		pk := i5BlockCachePartKey("/tmp/bench_runelens", "ns", 1, 0)
		if !cache.putDict(pk, "url", columnBlockDictModeValuesByCode, baseDict) {
			b.Fatal("putDict failed")
		}
		cp := cache.internPartKey(pk)
		cid := cache.internCol("url")
		// Warm once.
		warm := cache.getOrBuildDictRuneLensCompact(cp, cid, baseDict)
		if len(warm) != dictN {
			b.Fatalf("warm len=%d want %d", len(warm), dictN)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint32
		for i := 0; i < b.N; i++ {
			lens := cache.getOrBuildDictRuneLensCompact(cp, cid, baseDict)
			sink += lens[i&(dictN-1)]
		}
		_ = sink
	})
}
