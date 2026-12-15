package query

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW15B_MKDictRefRegistry_BudgetDedupRaceRelease(t *testing.T) {
	var curMem, peakMem atomic.Int64
	// Small pin cap (4 KiB) inside a 16 KiB maxMem budget.
	reg := newMKDictRefRegistry(4096, 16384, &curMem, &peakMem)

	makeDict := func(prefix string, n int) ([]byte, []uint32) {
		var arena []byte
		offs := make([]uint32, 1, n+1)
		for i := 0; i < n; i++ {
			arena = append(arena, fmt.Sprintf("%s_%04d", prefix, i)...)
			offs = append(offs, uint32(len(arena)))
		}
		return arena, offs
	}

	a1, o1 := makeDict("https://example.com/p1", 32)
	a2, o2 := makeDict("https://example.com/p2", 32)
	aBig, oBig := makeDict("https://example.com/huge_payload_exceeding_cap", 200)

	// 1. Registering same dict twice deduplicates to the exact same refID.
	id1, ok := reg.register(a1, o1)
	if !ok || id1 != 1 {
		t.Fatalf("register d1: id=%d ok=%v, want id=1 ok=true", id1, ok)
	}
	id1Dup, ok := reg.register(a1, o1)
	if !ok || id1Dup != id1 {
		t.Fatalf("register d1 dup: id=%d ok=%v, want id=%d ok=true", id1Dup, ok, id1)
	}
	pinnedAfter1 := reg.pinnedBytes()
	if pinnedAfter1 <= 0 || pinnedAfter1 != curMem.Load() {
		t.Fatalf("pinnedAfter1=%d curMem=%d mismatch", pinnedAfter1, curMem.Load())
	}

	// 2. Second dict fits under 4 KiB cap.
	id2, ok := reg.register(a2, o2)
	if !ok || id2 != 2 {
		t.Fatalf("register d2: id=%d ok=%v, want id=2 ok=true", id2, ok)
	}
	if reg.pinnedBytes() > 4096 {
		t.Fatalf("pinnedBytes=%d exceeded maxPinBytes=4096", reg.pinnedBytes())
	}

	// 3. Oversized dict is declined cleanly without modifying curMem or refs.
	beforeBig := curMem.Load()
	if idBig, ok := reg.register(aBig, oBig); ok || idBig != 0 {
		t.Fatalf("oversized dict should be declined: id=%d ok=%v", idBig, ok)
	}
	if curMem.Load() != beforeBig {
		t.Fatalf("declined register changed curMem: got %d want %d", curMem.Load(), beforeBig)
	}

	// 4. Concurrent register + lock-free loadSnapshot under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if gid%2 == 0 {
					id, ok := reg.register(a1, o1)
					if !ok || id != id1 {
						t.Errorf("concurrent dup register: id=%d ok=%v", id, ok)
					}
				} else {
					snap := reg.loadSnapshot()
					got := resolveMKDictRef(snap, (uint64(id2)<<32)|3)
					want := "https://example.com/p2_0003"
					if string(got) != want {
						t.Errorf("resolve d2[3]=%q want %q", string(got), want)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	// 5. Tight maxMem rejects new dict even if maxPinBytes would allow it.
	var curMemTight, peakMemTight atomic.Int64
	curMemTight.Store(15000) // only 1384 bytes left in 16384 maxMem
	regTight := newMKDictRefRegistry(32<<20, 16384, &curMemTight, &peakMemTight)
	if id, ok := regTight.register(aBig, oBig); ok || id != 0 {
		t.Fatalf("tight maxMem should decline register: id=%d ok=%v", id, ok)
	}
	if curMemTight.Load() != 15000 {
		t.Fatalf("tight maxMem modified curMem: got %d want 15000", curMemTight.Load())
	}
	regTight.release()

	// 6. release() frees all references and restores curMem to 0.
	reg.release()
	if curMem.Load() != 0 {
		t.Fatalf("after release curMem=%d want 0", curMem.Load())
	}
	if reg.refs != nil || reg.byKey != nil || reg.snap.Load() != nil {
		t.Fatalf("after release registry retained dictionary references")
	}
	if peakMem.Load() < pinnedAfter1 {
		t.Fatalf("peakMem=%d should be >= %d", peakMem.Load(), pinnedAfter1)
	}
}

func TestW15B_MKDictRefKeyEqualAndDecode_MixedAndCrossDict(t *testing.T) {
	// Plan with 10 keys: 1 int64, 9 strings (>8 string keys exercises multi-byte dictRefMask).
	keys := make([]mkKeySpec, 10)
	strKeyIdx := make([]int, 10)
	keys[0] = mkKeySpec{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: 0}
	strKeyIdx[0] = -1
	for i := 1; i < 10; i++ {
		keys[i] = mkKeySpec{kind: mkKeyDirectString, valKind: mkValString, slot: i}
		strKeyIdx[i] = i - 1
	}
	plan := &mkPlan{
		keys:         keys,
		nullBytes:    (len(keys) + 7) / 8,
		hasStrColKey: true,
		numStrKeys:   9,
		strKeyIdx:    strKeyIdx,
		dictRefBytes: (9 + 7) / 8, // 2 bytes
	}

	makeDict := func(entries []string) ([]byte, []uint32, []uint64) {
		var arena []byte
		offs := make([]uint32, 1, len(entries)+1)
		hashes := make([]uint64, len(entries))
		for i, s := range entries {
			arena = append(arena, s...)
			offs = append(offs, uint32(len(arena)))
			hashes[i] = radixHashStrString(s)
		}
		return arena, offs, hashes
	}

	// Two different dictionaries with different code assignments for identical strings.
	a1, o1, h1 := makeDict([]string{"", "alpha", "beta", "gamma"})
	a2, o2, h2 := makeDict([]string{"gamma", "alpha", "", "beta"})

	var curMem, peakMem atomic.Int64
	reg := newMKDictRefRegistry(1<<20, 4<<20, &curMem, &peakMem)
	defer reg.release()
	id1, ok1 := reg.register(a1, o1)
	id2, ok2 := reg.register(a2, o2)
	if !ok1 || !ok2 {
		t.Fatalf("register failed: ok1=%v ok2=%v", ok1, ok2)
	}
	refs := reg.snapshot()

	// Encode row A using dict1 for odd string keys and inline for even string keys,
	// with key 1 = "" via dict1 code 0, key 2 = NULL, key 9 = "gamma" via dict1 code 3.
	encodeRow := func(useDict1 bool, allInline bool) ([]byte, uint64) {
		cols := make([]collections.ProjectedColumnSlice, 10)
		strCols := make([]mkBatchStrCol, 10)
		cols[0] = collections.ProjectedColumnSlice{Kind: collections.ProjectedColumnInt64, Int64s: []int64{42}}
		vals := []string{"", "NULL", "alpha", "beta", "gamma", "", "alpha", "beta", "gamma"}
		for i := 1; i < 10; i++ {
			v := vals[i-1]
			if v == "NULL" {
				cols[i] = collections.ProjectedColumnSlice{
					Kind:    collections.ProjectedColumnString,
					Strings: []string{""},
					Valid:   []bool{false},
				}
				strCols[i] = prepareMKBatchStrCol(&cols[i])
				continue
			}
			if allInline || (!useDict1 && i%2 == 0) {
				cols[i] = collections.ProjectedColumnSlice{
					Kind:    collections.ProjectedColumnString,
					Strings: []string{v},
				}
				strCols[i] = prepareMKBatchStrCol(&cols[i])
				continue
			}
			var code int64
			var arena []byte
			var offs []uint32
			var hashes []uint64
			var refID uint32
			if useDict1 {
				arena, offs, hashes, refID = a1, o1, h1, id1
				switch v {
				case "":
					code = 0
				case "alpha":
					code = 1
				case "beta":
					code = 2
				case "gamma":
					code = 3
				}
			} else {
				arena, offs, hashes, refID = a2, o2, h2, id2
				switch v {
				case "gamma":
					code = 0
				case "alpha":
					code = 1
				case "":
					code = 2
				case "beta":
					code = 3
				}
			}
			cols[i] = collections.ProjectedColumnSlice{
				Kind:          collections.ProjectedColumnString,
				DictArena:     arena,
				DictOffsets:   offs,
				DictCodes:     []int64{code},
				DictHashes:    hashes,
				DictImmutable: true,
			}
			sc := prepareMKBatchStrCol(&cols[i])
			sc.dictRefID = refID
			// Deliberately leave emptyCode unset on dict2 so "" is encoded as a dict-ref
			// on dict2 and inline 0x00 on dict1/inline, verifying cross-repr "" equality!
			if useDict1 && offs[0] == offs[1] {
				sc.emptyCode = 0
			}
			strCols[i] = sc
		}
		bound := bindMKBatchKeys(nil, plan, cols, strCols, nil, 1, true)
		return encodeAndHashMKRowKeyBound(nil, bound, plan, cols, strCols, nil, 0, true, 0)
	}

	kb1, hash1 := encodeRow(true, false)
	kb2, hash2 := encodeRow(false, false)
	kbInline, hashInline := encodeRow(false, true)

	if hash1 != hash2 || hash1 != hashInline {
		t.Fatalf("hash mismatch across representations: dict1=%#x dict2=%#x inline=%#x", hash1, hash2, hashInline)
	}
	if !mkEncodedKeysEqual(kb1, kb2, plan, refs) {
		t.Fatalf("expected dict1 and dict2 encoded keys to compare equal")
	}
	if !mkEncodedKeysEqual(kb1, kbInline, plan, refs) {
		t.Fatalf("expected dict1 and inline encoded keys to compare equal")
	}
	if !mkEncodedKeysEqual(kb2, kbInline, plan, refs) {
		t.Fatalf("expected dict2 and inline encoded keys to compare equal")
	}

	// Decode all three and verify identical Values.
	dec1 := make([]Value, 10)
	dec2 := make([]Value, 10)
	dec3 := make([]Value, 10)
	decodeMKKeyBorrowedWithDictRefs(kb1, plan, refs, dec1)
	decodeMKKeyBorrowedWithDictRefs(kb2, plan, refs, dec2)
	decodeMKKeyBorrowedWithDictRefs(kbInline, plan, refs, dec3)
	for i := 0; i < 10; i++ {
		if !ValuesEqualForGroup(dec1[i], dec2[i], NullSemanticsSQL) || !ValuesEqualForGroup(dec1[i], dec3[i], NullSemanticsSQL) {
			t.Fatalf("key %d decoded mismatch: %v vs %v vs %v", i, dec1[i], dec2[i], dec3[i])
		}
	}
}

func TestW15B_MultiKeyDictRef_ExhaustiveParityAndFallback(t *testing.T) {
	// Multi-part sorted fixture (6 parts -> distinct per-part dictionaries with overlapping strings,
	// NULLs, missing fields, and both dict-encoded and flat string columns).
	fix := openMKTestFixture(t, 6, 600, true, true, 0)
	defer fix.cleanup()

	ctx := context.Background()

	// Q39-shape CASE WHEN (cond_a = 0 AND cond_b = 0) THEN ref_url ELSE '' END
	srcCaseEmpty := Call("CASE",
		And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
		Field("ref_url"),
		Lit(StringValue("")),
	)
	// CASE mixing DictImmutable column + non-empty constant + NULL else
	srcCaseConstAndNull := Call("CASE",
		Eq(Field("cond_a"), Lit(Int64Value(0))), Field("ref_url"),
		Eq(Field("cond_b"), Lit(Int64Value(0))), Lit(StringValue("direct-const")),
		Lit(NullValue()),
	)
	// CASE mixing two different DictImmutable columns
	srcCaseTwoDictCols := Call("CASE",
		Eq(Field("cond_a"), Lit(Int64Value(0))), Field("ref_url"),
		Field("path_url"),
	)

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q39_Shape_OffsetLimit",
			plan: QueryPlan{
				Filter: mkAnd(
					Eq(Field("tenant_id"), Lit(Int64Value(62))),
					Gte(Field("day_num"), Lit(Int64Value(1))),
					Lte(Field("day_num"), Lit(Int64Value(31))),
					Eq(Field("flag_a"), Lit(Int64Value(0))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k_int1", Expr: Field("k_int1")},
						{Name: "k_int2", Expr: Field("k_int2")},
						{Name: "k_int3", Expr: Field("k_int3")},
						{Name: "src", Expr: srcCaseEmpty},
						{Name: "url", Expr: Field("path_url")},
					},
					Aggs: []AggSpec{
						{Name: "pageviews", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("pageviews"), Desc: true},
					{Expr: Field("k_int1")},
					{Expr: Field("k_int2")},
					{Expr: Field("k_int3")},
					{Expr: Field("src")},
					{Expr: Field("url")},
				},
				Limit:  15,
				Offset: 7,
			},
		},
		{
			name: "Q39_Shape_OffsetPastEnd",
			plan: QueryPlan{
				Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k_int2", Expr: Field("k_int2")},
						{Name: "src", Expr: srcCaseEmpty},
						{Name: "url", Expr: Field("path_url")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("url")},
				},
				Limit:  10,
				Offset: 100000,
			},
		},
		{
			name: "CaseDictConstNull_WithGeneralAggs",
			plan: QueryPlan{
				Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k_int2", Expr: Field("k_int2")},
						{Name: "src", Expr: srcCaseConstAndNull},
						{Name: "url", Expr: Field("path_url")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_i", Op: AggSum, Expr: Field("metric_i")},
						{Name: "avg_f", Op: AggAvg, Expr: Field("metric_f")},
						{Name: "min_u", Op: AggMin, Expr: Field("ref_url")},
						{Name: "max_u", Op: AggMax, Expr: Field("ref_url")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k_int2")},
					{Expr: Field("src")},
					{Expr: Field("url")},
				},
				Limit: 50,
			},
		},
		{
			name: "CaseTwoDictCols_AndFlatStrCol",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k_bool", Expr: Field("k_bool")},
						{Name: "two_dict", Expr: srcCaseTwoDictCols},
						{Name: "flat", Expr: Field("flat_tag")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "min_i", Op: AggMin, Expr: Field("metric_i")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k_bool")},
					{Expr: Field("two_dict")},
					{Expr: Field("flat")},
				},
			},
		},
		{
			name: "Q21_Shape_DictLikeFilter_NoDictHashes",
			plan: QueryPlan{
				Filter: mkAnd(
					Eq(Field("tenant_id"), Lit(Int64Value(62))),
					Like(Field("path_url"), "%/p/%"),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k_int2", Expr: Field("k_int2")},
						{Name: "url", Expr: Field("path_url")},
						{Name: "ref", Expr: Field("ref_url")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_i", Op: AggSum, Expr: Field("metric_i")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k_int2")},
					{Expr: Field("url")},
					{Expr: Field("ref")},
				},
				Limit: 25,
			},
		},
	}

	// Warm block cache so DictImmutable=true is active across all parts.
	warmCompiled, err := Compile(fix.colCol, fix.mgr, plans[0].plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("warm compile: %v", err)
	}
	if _, err := warmCompiled.Execute(ctx); err != nil {
		t.Fatalf("warm exec: %v", err)
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			// Reference: row-store execution (multi-key fast path disabled).
			multiKeyFastForceDisable.Store(true)
			rowCompiled, err := Compile(fix.rowCol, fix.mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
			if err != nil {
				multiKeyFastForceDisable.Store(false)
				t.Fatalf("row compile: %v", err)
			}
			wantRes, err := rowCompiled.Execute(ctx)
			multiKeyFastForceDisable.Store(false)
			if err != nil {
				t.Fatalf("row exec: %v", err)
			}

			for _, workers := range []int{1, 4} {
				// 1. Multi-key fast path with dict-ref ENABLED.
				mkDictRefForceDisable.Store(false)
				mkDictRefLastPassRefs.Store(0)
				mkDictRefLastPassPinnedBytes.Store(0)
				hitsBefore := multiKeyFastExecHits.Load()

				colCompiled, err := Compile(fix.colCol, fix.mgr, tc.plan, QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       workers,
				})
				if err != nil {
					t.Fatalf("col compile (w=%d): %v", workers, err)
				}
				gotRes, err := colCompiled.Execute(ctx)
				if err != nil {
					t.Fatalf("col exec dictref (w=%d): %v", workers, err)
				}
				if multiKeyFastExecHits.Load() <= hitsBefore {
					t.Fatalf("expected tryExecColumnarMultiKeyGroupBy hit (w=%d, route=%v)", workers, gotRes.Stats.Route)
				}
				if mkDictRefLastPassRefs.Load() <= 0 {
					t.Fatalf("expected dict-ref to pin >= 1 immutable dict (w=%d), got refs=%d", workers, mkDictRefLastPassRefs.Load())
				}
				if gotRes.Stats.MemoryBytesUsed > DefaultMaxMemoryBytes {
					t.Fatalf("MemoryBytesUsed=%d exceeded default maxMem=%d", gotRes.Stats.MemoryBytesUsed, DefaultMaxMemoryBytes)
				}
				assertMKRowsParity(t, fmt.Sprintf("%s/dictref/w=%d", tc.name, workers), gotRes.Rows, wantRes.Rows)

				// 2. Multi-key fast path with dict-ref FORCE-DISABLED (inline).
				mkDictRefForceDisable.Store(true)
				gotInline, err := colCompiled.Execute(ctx)
				mkDictRefForceDisable.Store(false)
				if err != nil {
					t.Fatalf("col exec inline (w=%d): %v", workers, err)
				}
				assertMKRowsParity(t, fmt.Sprintf("%s/inline/w=%d", tc.name, workers), gotInline.Rows, wantRes.Rows)
			}
		})
	}
}

func TestW15B_MultiKeyDictRef_TightMaxMemoryFallback(t *testing.T) {
	// 8 parts with larger dictionaries so a tight MaxMemoryBytes allows pinning
	// only a subset of dicts and seamlessly falls back to inline for the rest.
	fix := openMKTestFixture(t, 8, 500, true, false, 0)
	defer fix.cleanup()
	ctx := context.Background()

	srcCaseEmpty := Call("CASE",
		And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
		Field("ref_url"),
		Lit(StringValue("")),
	)
	plan := QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_int1", Expr: Field("k_int1")},
				{Name: "k_int2", Expr: Field("k_int2")},
				{Name: "src", Expr: srcCaseEmpty},
				{Name: "url", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{{Name: "pageviews", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("pageviews"), Desc: true},
			{Expr: Field("k_int1")},
			{Expr: Field("k_int2")},
			{Expr: Field("src")},
			{Expr: Field("url")},
		},
		Limit:  20,
		Offset: 3,
	}

	// Reference result.
	multiKeyFastForceDisable.Store(true)
	refCompiled, err := Compile(fix.rowCol, fix.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		multiKeyFastForceDisable.Store(false)
		t.Fatalf("ref compile: %v", err)
	}
	wantRes, err := refCompiled.Execute(ctx)
	multiKeyFastForceDisable.Store(false)
	if err != nil {
		t.Fatalf("ref exec: %v", err)
	}

	// Warm cache first.
	warm, err := Compile(fix.colCol, fix.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("warm compile: %v", err)
	}
	if _, err := warm.Execute(ctx); err != nil {
		t.Fatalf("warm exec: %v", err)
	}

	// Budgets ranging from tight (partial dict pinning + inline fallback) to comfortable.
	budgets := []int64{1 << 20, 2 << 20, 16 << 20}
	for _, budget := range budgets {
		t.Run(fmt.Sprintf("MaxMem_%dKiB", budget>>10), func(t *testing.T) {
			mkDictRefForceDisable.Store(false)
			mkDictRefLastPassRefs.Store(0)
			mkDictRefLastPassPinnedBytes.Store(0)
			hitsBefore := multiKeyFastExecHits.Load()
			compiled, err := Compile(fix.colCol, fix.mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        2,
				MaxMemoryBytes: budget,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			gotRes, err := compiled.Execute(ctx)
			if err != nil {
				t.Fatalf("exec budget=%d: %v", budget, err)
			}
			if multiKeyFastExecHits.Load() <= hitsBefore {
				t.Fatalf("budget=%d: expected tryExecColumnarMultiKeyGroupBy hit (route=%v)", budget, gotRes.Stats.Route)
			}
			pinned := mkDictRefLastPassPinnedBytes.Load()
			maxPin := budget / 4
			if maxPin > mkDictRefMaxPinBytes {
				maxPin = mkDictRefMaxPinBytes
			}
			if pinned > maxPin {
				t.Fatalf("pinnedBytes=%d exceeded maxPin=%d (budget=%d)", pinned, maxPin, budget)
			}
			if gotRes.Stats.MemoryBytesUsed > budget {
				t.Fatalf("MemoryBytesUsed=%d exceeded budget=%d", gotRes.Stats.MemoryBytesUsed, budget)
			}
			assertMKRowsParity(t, fmt.Sprintf("budget=%d", budget), gotRes.Rows, wantRes.Rows)
		})
	}

	// Impossible MaxMemoryBytes must fail cleanly with ErrMemoryLimitExceeded.
	t.Run("ImpossibleBudget_ErrMemoryLimitExceeded", func(t *testing.T) {
		compiled, err := Compile(fix.colCol, fix.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := compiled.Execute(ctx); err == nil {
			t.Fatalf("expected ErrMemoryLimitExceeded for 64 KiB budget, got nil")
		}
	})
}

// openW15BQ39BenchCollection builds a realistic Q39-shape columnar collection:
// 2M rows across 8 flushed parts with 200k unique realistic URL/Referer strings.
func openW15BQ39BenchCollection(tb testing.TB, totalRows, uniqueStrings, parts int) (*collections.CollectionManager, *collections.Collection, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	const colJSON = `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "TraficSourceID", "path": "TraficSourceID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "SearchEngineID", "path": "SearchEngineID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "AdvEngineID", "path": "AdvEngineID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			],
			"sort_key": [
				{"column": "CounterID"},
				{"column": "EventDate"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_q39", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create col: %v", err)
	}
	col, err := mgr.OpenCollection("hits_q39")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open col: %v", err)
	}

	// Pre-build realistic ClickBench-length URL (~88B) and Referer (~68B) pools (200k unique each).
	urls := make([]string, uniqueStrings)
	refs := make([]string, uniqueStrings)
	for i := 0; i < uniqueStrings; i++ {
		urls[i] = fmt.Sprintf("https://news.example.com/category/%03d/article/2026/%06d?utm_source=feed&ref=main_home", i%256, i)
		if i%4 == 0 {
			refs[i] = ""
		} else {
			refs[i] = fmt.Sprintf("https://search.partner-%02d.example.org/results?q=topic_%06d&page=1", i%32, i)
		}
	}

	rowsPerPart := totalRows / parts
	// Insert one 250k-row part per InsertBatch (matching production ClickBench part sizes)
	// with localized per-part URL/Referer windows + a shared Zipfian hot head so all 200k
	// unique URLs/Referers span the 8 parts (16 dicts, ~26 MiB < 32 MiB pin cap).
	partSpan := uniqueStrings / parts
	if partSpan < 1 {
		partSpan = 1
	}
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	var idBuf []byte
	var docBuf []byte

	for p := 0; p < parts; p++ {
		pStart := p * partSpan
		idBuf = idBuf[:0]
		docBuf = docBuf[:0]
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			idStart := len(idBuf)
			idBuf = append(idBuf, 'r')
			idBuf = strconv.AppendInt(idBuf, int64(gid), 10)
			ids[i] = idBuf[idStart:len(idBuf)]

			var uIdx, rIdx int
			if gid%5 == 0 {
				// Realistic Zipfian head: 2,048 hot URLs x 6 TraficSourceIDs = 12,288 hot groups
				// (~32 rows/group), so each Phase-2 worker's Top-(1000+10) heap has worst >> 1.
				uIdx = gid % 2048
				rIdx = gid % 2048
			} else {
				uIdx = pStart + ((gid * 2654435761) % partSpan)
				rIdx = pStart + (((gid + 17) * 2246822519) % partSpan)
			}
			seID := int64(0)
			advID := int64(0)
			if gid%3 == 0 {
				seID = int64(1 + (gid % 5))
			}
			if gid%7 == 0 {
				advID = int64(1 + (gid % 3))
			}
			tsID := int64((gid / 2048) % 6)
			evDate := int64(1 + (gid % 31))

			dStart := len(docBuf)
			docBuf = append(docBuf, `{"CounterID":62,"EventDate":`...)
			docBuf = strconv.AppendInt(docBuf, evDate, 10)
			docBuf = append(docBuf, `,"IsRefresh":0,"TraficSourceID":`...)
			docBuf = strconv.AppendInt(docBuf, tsID, 10)
			docBuf = append(docBuf, `,"SearchEngineID":`...)
			docBuf = strconv.AppendInt(docBuf, seID, 10)
			docBuf = append(docBuf, `,"AdvEngineID":`...)
			docBuf = strconv.AppendInt(docBuf, advID, 10)
			docBuf = append(docBuf, `,"Referer":"`...)
			docBuf = append(docBuf, refs[rIdx]...)
			docBuf = append(docBuf, `","URL":"`...)
			docBuf = append(docBuf, urls[uIdx]...)
			docBuf = append(docBuf, `"}`...)
			docs[i] = docBuf[dStart:len(docBuf)]
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch p=%d: %v", p, err)
		}
		if _, err := col.FlushColumnarBuffer(); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("FlushColumnarBuffer p=%d: %v", p, err)
		}
	}

	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return mgr, col, cleanup
}

func BenchmarkW15B_MultiKeyQ39DictRef_AB(b *testing.B) {
	mgr, col, cleanup := openW15BQ39BenchCollection(b, 2_000_000, 200_000, 8)
	defer cleanup()

	ctx := context.Background()
	srcCase := Call("CASE",
		And(Eq(Field("SearchEngineID"), Lit(Int64Value(0))), Eq(Field("AdvEngineID"), Lit(Int64Value(0)))),
		Field("Referer"),
		Lit(StringValue("")),
	)
	plan := QueryPlan{
		Filter: mkAnd(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			Gte(Field("EventDate"), Lit(Int64Value(1))),
			Lte(Field("EventDate"), Lit(Int64Value(31))),
			Eq(Field("IsRefresh"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
				{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
				{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
				{Name: "Src", Expr: srcCase},
				{Name: "URL", Expr: Field("URL")},
			},
			Aggs: []AggSpec{
				{Name: "PageViews", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("PageViews"), Desc: true},
			{Expr: Field("TraficSourceID")},
			{Expr: Field("SearchEngineID")},
			{Expr: Field("AdvEngineID")},
			{Expr: Field("Src")},
			{Expr: Field("URL")},
		},
		Limit:  10,
		Offset: 1000,
	}

	qOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 512 << 20,
	}
	compiled, err := Compile(col, mgr, plan, qOpts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}

	// Warm block cache and verify exact parity between inline baseline and dict-ref.
	mkDictRefForceDisable.Store(true)
	baseRes, err := compiled.Execute(ctx)
	if err != nil {
		mkDictRefForceDisable.Store(false)
		b.Fatalf("warmup inline: %v", err)
	}
	mkDictRefForceDisable.Store(false)
	mkDictRefLastPassRefs.Store(0)
	mkDictRefLastPassPinnedBytes.Store(0)
	refRes, err := compiled.Execute(ctx)
	if err != nil {
		b.Fatalf("warmup dictref: %v", err)
	}
	if len(baseRes.Rows) != 10 || len(refRes.Rows) != 10 {
		b.Fatalf("expected 10 rows, got base=%d ref=%d", len(baseRes.Rows), len(refRes.Rows))
	}
	if mkDictRefLastPassRefs.Load() <= 0 {
		b.Fatalf("expected dict-ref to pin dicts, got refs=%d", mkDictRefLastPassRefs.Load())
	}
	for i := range baseRes.Rows {
		if len(refRes.Rows[i].Values) != len(baseRes.Rows[i].Values) {
			b.Fatalf("row %d value len mismatch", i)
		}
		for c := range baseRes.Rows[i].Values {
			if !ValuesEqualForGroup(refRes.Rows[i].Values[c], baseRes.Rows[i].Values[c], NullSemanticsSQL) {
				b.Fatalf("row %d col %d mismatch: got %v want %v", i, c, refRes.Rows[i].Values[c], baseRes.Rows[i].Values[c])
			}
		}
	}
	b.Logf("Q39 2M warmup: pinned_refs=%d pinned_bytes=%d", mkDictRefLastPassRefs.Load(), mkDictRefLastPassPinnedBytes.Load())

	b.Run("inline_baseline", func(b *testing.B) {
		mkDictRefForceDisable.Store(true)
		defer mkDictRefForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := compiled.Execute(ctx)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("exec inline: len=%d err=%v", len(res.Rows), err)
			}
		}
	})

	b.Run("dictref", func(b *testing.B) {
		mkDictRefForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := compiled.Execute(ctx)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("exec dictref: len=%d err=%v", len(res.Rows), err)
			}
		}
	})
}
