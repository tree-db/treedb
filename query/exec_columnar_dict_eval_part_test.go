package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
	"unsafe"

	"treedb.dev"
	"treedb.dev/collections"
)

func TestArenaGroupTableReserveForMerge_NoQuadraticOverReserve(t *testing.T) {
	aggSpecs := []compiledAggSpec{
		{op: AggAvg},
		{op: AggCountStar},
		{op: AggMin},
	}
	tbl := mustNewTestArenaGroupTable(t, 1, aggSpecs)

	// 1. Cold-start pre-sizing on empty table should size once for 5000 keys.
	tbl.reserveForMerge(5000)
	if len(tbl.buckets) < 8192 {
		t.Fatalf("cold reserveForMerge(5000): buckets=%d want >= 8192", len(tbl.buckets))
	}
	if cap(tbl.entries) < 5000 || cap(tbl.aggs) < 5000*3 || cap(tbl.aggExtras) < 5000 {
		t.Fatalf("cold reserveForMerge(5000): caps entries=%d aggs=%d extras=%d",
			cap(tbl.entries), cap(tbl.aggs), cap(tbl.aggExtras))
	}

	// Populate 5000 keys.
	keyScratch := make([]Value, 1)
	for i := 0; i < 5000; i++ {
		keyScratch[0] = StringValue(fmt.Sprintf("host-%05d.example.com", i))
		idx, err := tbl.findOrCreateGroup(keyScratch)
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if err := tbl.updateAggState(&tbl.aggs[idx*3+2], StringValue(fmt.Sprintf("https://host-%05d.example.com/z", i))); err != nil {
			t.Fatalf("min %d: %v", i, err)
		}
	}

	// 2. Warm table: repeated reserveForMerge calls for overlapping parts must
	// NOT rehash buckets or reallocate entries/aggs/aggExtras.
	bPtr := unsafe.SliceData(tbl.buckets)
	ePtr := unsafe.SliceData(tbl.entries)
	aPtr := unsafe.SliceData(tbl.aggs)
	xPtr := unsafe.SliceData(tbl.aggExtras)
	bLen := len(tbl.buckets)
	eCap := cap(tbl.entries)
	aCap := cap(tbl.aggs)
	xCap := cap(tbl.aggExtras)

	for part := 0; part < 50; part++ {
		tbl.reserveForMerge(5000)
		if unsafe.SliceData(tbl.buckets) != bPtr || len(tbl.buckets) != bLen {
			t.Fatalf("part %d: unexpected bucket rehash on warm reserveForMerge", part)
		}
		if unsafe.SliceData(tbl.entries) != ePtr || cap(tbl.entries) != eCap {
			t.Fatalf("part %d: unexpected entries realloc on warm reserveForMerge", part)
		}
		if unsafe.SliceData(tbl.aggs) != aPtr || cap(tbl.aggs) != aCap {
			t.Fatalf("part %d: unexpected aggs realloc on warm reserveForMerge", part)
		}
		if unsafe.SliceData(tbl.aggExtras) != xPtr || cap(tbl.aggExtras) != xCap {
			t.Fatalf("part %d: unexpected aggExtras realloc on warm reserveForMerge", part)
		}
	}

	// 3. Disjoint keys still grow cleanly on demand.
	for i := 5000; i < 9000; i++ {
		keyScratch[0] = StringValue(fmt.Sprintf("host-%05d.example.com", i))
		if _, err := tbl.findOrCreateGroup(keyScratch); err != nil {
			t.Fatalf("insert disjoint %d: %v", i, err)
		}
	}
	if len(tbl.entries) != 9000 {
		t.Fatalf("len(entries)=%d want 9000", len(tbl.entries))
	}
}

func TestArenaGroupTableMinMaxStringInPlaceUpdate(t *testing.T) {
	aggSpecs := []compiledAggSpec{{op: AggMin}, {op: AggMax}}
	tbl := mustNewTestArenaGroupTable(t, 1, aggSpecs)
	idx, err := tbl.findOrCreateGroup([]Value{StringValue("k")})
	if err != nil {
		t.Fatalf("findOrCreateGroup: %v", err)
	}
	minSt := &tbl.aggs[idx*2]
	maxSt := &tbl.aggs[idx*2+1]

	inputs := []string{
		"https://example.com/zzzzzzzzzzzz",
		"https://example.com/mmmm", // shorter -> overwrites in-place
		"https://example.com/aaa",  // shorter -> overwrites in-place
		"https://example.com/zzzzzzzzzzzzzzzzzz",
		"",
		"https://example.com/bbb",
	}
	for _, s := range inputs {
		if err := tbl.updateAggState(minSt, StringBytesValue([]byte(s))); err != nil {
			t.Fatalf("min(%q): %v", s, err)
		}
		if err := tbl.updateAggState(maxSt, StringBytesValue([]byte(s))); err != nil {
			t.Fatalf("max(%q): %v", s, err)
		}
	}
	gotMin := tbl.finalizeAgg(minSt)
	gotMax := tbl.finalizeAgg(maxSt)
	if gotMin.Kind != KindString || string(gotMin.Bytes) != "" {
		t.Fatalf("gotMin=%+v want empty string", gotMin)
	}
	if gotMax.Kind != KindString || string(gotMax.Bytes) != "https://example.com/zzzzzzzzzzzzzzzzzz" {
		t.Fatalf("gotMax=%+v want zzz...", gotMax)
	}
}

func compareResultRowsExact(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d\ngot=%+v\nwant=%+v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s row %d: col count got=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range got[i].Values {
			gv, wv := got[i].Values[c], want[i].Values[c]
			if gv.Kind != wv.Kind {
				t.Fatalf("%s row %d col %d: kind got=%v (%+v) want=%v (%+v)", label, i, c, gv.Kind, gv, wv.Kind, wv)
			}
			switch gv.Kind {
			case KindFloat64:
				if math.Abs(gv.F64-wv.F64) > 1e-9 {
					t.Fatalf("%s row %d col %d: float got=%.12g want=%.12g", label, i, c, gv.F64, wv.F64)
				}
			case KindString, KindBytes:
				if !bytes.Equal(gv.Bytes, wv.Bytes) {
					t.Fatalf("%s row %d col %d: bytes got=%q want=%q", label, i, c, gv.Bytes, wv.Bytes)
				}
			case KindInt64, KindDateTime:
				if gv.I64 != wv.I64 {
					t.Fatalf("%s row %d col %d: i64 got=%d want=%d", label, i, c, gv.I64, wv.I64)
				}
			case KindUint64:
				if gv.U64 != wv.U64 {
					t.Fatalf("%s row %d col %d: u64 got=%d want=%d", label, i, c, gv.U64, wv.U64)
				}
			case KindNull, KindMissing:
			default:
				if !ValuesEqualForGroup(gv, wv, NullSemanticsSQL) {
					t.Fatalf("%s row %d col %d: got=%+v want=%+v", label, i, c, gv, wv)
				}
			}
		}
	}
}

func openDictEvalPartTestCollection(t testing.TB, parts, rowsPerPart, numHosts int, includeNullsAndEmpty bool) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "Referer", "path": "Referer", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_dict_part", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("hits_dict_part")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open col: %v", err)
	}

	var delIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			rowNum := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("r-%04d-%05d", p, i))
			ids[i] = id
			tag := rowNum % 5
			if includeNullsAndEmpty && rowNum%23 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"Referer":null,"Tag":%d}`, tag))
				continue
			}
			var ref string
			switch {
			case includeNullsAndEmpty && rowNum%17 == 0:
				ref = ""
			case includeNullsAndEmpty && rowNum%19 == 0:
				ref = fmt.Sprintf("not-a-url-foo%d", rowNum%13)
			case rowNum%7 == 0:
				// UTF-8 Cyrillic host & path (rune length != byte length).
				h := (rowNum * 37) % max(numHosts/4, 1)
				ref = fmt.Sprintf("https://www.пример-%04d.рф/каталог/%d/страница-%d", h, (rowNum+p)%29, rowNum%97)
			case rowNum%2 == 0:
				h := (rowNum * 131) % numHosts
				ref = fmt.Sprintf("http://www.host-%05d.example.com/path/%d/item-%d?q=foo%d", h, (rowNum+p)%41, rowNum%83, rowNum%11)
			default:
				h := (rowNum * 17) % numHosts
				ref = fmt.Sprintf("https://host-%05d.example.com/a/b/%d", h, (rowNum*3+p)%53)
			}
			docs[i] = []byte(fmt.Sprintf(`{"Referer":%q,"Tag":%d}`, ref, tag))
			if includeNullsAndEmpty && rowNum%31 == 0 {
				delIDs = append(delIDs, id)
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	for _, id := range delIDs {
		if _, err := col.DeleteDocument(id); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("DeleteDocument: %v", err)
		}
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestColumnarDictEvalPartitioned_FullParityAndRace(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openDictEvalPartTestCollection(t, 12, 256, 80, true)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	genReKeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(`foo([0-9]+)`)), Lit(StringValue(`bar-\1`)))
	lenRefExpr := Call("LENGTH", Field("Referer"))

	cases := []struct {
		name      string
		plan      QueryPlan
		semantics NullSemantics
	}{
		{
			name:      "Q28_URLHost_Filter_Having_TopK_Offset",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				Having: Gt(Field("c"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{
					{Field: "avg_l", Desc: true},
					{Field: "k", Desc: false},
				},
				Limit:  12,
				Offset: 3,
			},
		},
		{
			name:      "Unfiltered_AllAggs_NullsAndEmpty_SQL",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "c_star", Op: AggCountStar},
						{Name: "c_ref", Op: AggCount, Expr: Field("Referer")},
						{Name: "c_len", Op: AggCount, Expr: lenRefExpr},
						{Name: "sum_l", Op: AggSum, Expr: lenRefExpr},
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "min_l", Op: AggMin, Expr: lenRefExpr},
						{Name: "max_l", Op: AggMax, Expr: lenRefExpr},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
						{Name: "max_r", Op: AggMax, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
			},
		},
		{
			name:      "Unfiltered_AllAggs_Mongo",
			semantics: NullSemanticsMongo,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "c_star", Op: AggCountStar},
						{Name: "sum_l", Op: AggSum, Expr: lenRefExpr},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
						{Name: "max_r", Op: AggMax, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
			},
		},
		{
			name:      "GeneralRegexpReplace_NonURL",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: genReKeyExpr}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
				Limit:   30,
			},
		},
		{
			name:      "DirectDictKey_SameColOnly",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("Referer")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
						{Name: "max_r", Op: AggMax, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
				Limit:   25,
			},
		},
		{
			name:      "MultiPred_SameColDictFilter",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				Filter: And(
					Neq(Field("Referer"), Lit(StringValue(""))),
					Like(Field("Referer"), "%example.com%"),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
			},
		},
		{
			name:      "MultiCol_PreWhere_Filter",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				Filter: And(
					Gte(Field("Tag"), Lit(Int64Value(2))),
					Neq(Field("Referer"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "k", Desc: false}},
				Limit:   15,
			},
		},
		{
			name:      "ZeroMatchFilter",
			semantics: NullSemanticsSQL,
			plan: QueryPlan{
				Filter: Eq(Field("Referer"), Lit(StringValue("http://definitely-not-present.invalid/"))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Reference baseline via legacy path (Workers=1).
			dictEvalPartForceDisable.Store(true)
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: tc.semantics, Workers: 1})
			if err != nil {
				dictEvalPartForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			wantRes, err := refCP.Execute(ctx)
			dictEvalPartForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			for _, workers := range []int{1, 2, 4, 8} {
				cp, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: tc.semantics, Workers: workers})
				if err != nil {
					t.Fatalf("compile w=%d: %v", workers, err)
				}
				// Execute twice to exercise buffer pooling.
				for iter := 0; iter < 2; iter++ {
					gotRes, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("exec w=%d iter=%d: %v", workers, iter, err)
					}
					compareResultRowsExact(t, fmt.Sprintf("%s_w%d_iter%d", tc.name, workers, iter), gotRes.Rows, wantRes.Rows)
					if gotRes.Stats.GroupsCreated != wantRes.Stats.GroupsCreated {
						t.Fatalf("w=%d iter=%d GroupsCreated=%d want=%d", workers, iter, gotRes.Stats.GroupsCreated, wantRes.Stats.GroupsCreated)
					}
				}
			}
		})
	}
}

func TestColumnarDictEvalPartitioned_LimitsAndCompaction(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openDictEvalPartTestCollection(t, 20, 128, 12, false)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenRefExpr := Call("LENGTH", Field("Referer"))
	plan := QueryPlan{
		Filter: Neq(Field("Referer"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
				{Name: "max_r", Op: AggMax, Expr: Field("Referer")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
	}

	// 1. MaxScanDocs enforcement.
	cpScan, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxScanDocs: 200})
	if err != nil {
		t.Fatalf("compile scan limit: %v", err)
	}
	if _, err := cpScan.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
	}

	// 2. Tiny MaxMemoryBytes enforcement.
	cpTight, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 512})
	if err != nil {
		t.Fatalf("compile tight mem: %v", err)
	}
	if _, err := cpTight.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
	}

	// 3. Moderate MaxMemoryBytes triggers Phase-1 compaction and succeeds with exact parity.
	dictEvalPartForceDisable.Store(true)
	refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		dictEvalPartForceDisable.Store(false)
		t.Fatalf("compile ref: %v", err)
	}
	wantRes, err := refCP.Execute(ctx)
	dictEvalPartForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec ref: %v", err)
	}

	const budget int64 = 128 * 1024
	cpBounded, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: budget})
	if err != nil {
		t.Fatalf("compile bounded: %v", err)
	}
	gotRes, err := cpBounded.Execute(ctx)
	if err != nil {
		t.Fatalf("exec bounded: %v", err)
	}
	compareResultRowsExact(t, "bounded_compaction", gotRes.Rows, wantRes.Rows)
	if gotRes.Stats.MemoryBytesUsed > budget {
		t.Fatalf("MemoryBytesUsed=%d exceeds budget=%d", gotRes.Stats.MemoryBytesUsed, budget)
	}
}

func BenchmarkColumnarDictEvalQ28_AB(b *testing.B) {
	ctx := context.Background()
	mgr, col, cleanup := openDictEvalPartTestCollection(b, 32, 4096, 4000, false)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenRefExpr := Call("LENGTH", Field("Referer"))
	plan := QueryPlan{
		Filter: Neq(Field("Referer"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
			},
		},
		Having: Gt(Field("c"), Lit(Int64Value(10))),
		OrderBy: []OrderBySpec{
			{Field: "avg_l", Desc: true},
			{Field: "k", Desc: false},
		},
		Limit:  25,
		Offset: 10,
	}

	for _, tc := range []struct {
		name    string
		disable bool
	}{
		{name: "LegacyPerWorkerArena_w8", disable: true},
		{name: "PartitionedL2_w8", disable: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dictEvalPartForceDisable.Store(tc.disable)
			defer dictEvalPartForceDisable.Store(false)
			cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
			if err != nil {
				b.Fatalf("compile: %v", err)
			}
			// Warm caches once before timing.
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("warmup err=%v rows=%d", err, len(res.Rows))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil || len(res.Rows) == 0 {
					b.Fatalf("exec err=%v rows=%d", err, len(res.Rows))
				}
			}
		})
	}
}

func BenchmarkColumnarDictEvalQ28_HighCard_AB(b *testing.B) {
	ctx := context.Background()
	// 64 parts x 4096 rows = 262,144 rows, 25,000 unique URL hosts, 16 workers
	// (mirrors ClickBench Q28 high-cardinality multi-part cross-worker merge pressure).
	mgr, col, cleanup := openDictEvalPartTestCollection(b, 64, 4096, 25000, false)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenRefExpr := Call("LENGTH", Field("Referer"))
	plan := QueryPlan{
		Filter: Neq(Field("Referer"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
			},
		},
		Having: Gt(Field("c"), Lit(Int64Value(5))),
		OrderBy: []OrderBySpec{
			{Field: "avg_l", Desc: true},
			{Field: "k", Desc: false},
		},
		Limit:  25,
		Offset: 10,
	}

	for _, tc := range []struct {
		name    string
		disable bool
	}{
		{name: "LegacyPerWorkerArena_w16", disable: true},
		{name: "PartitionedL2_w16", disable: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dictEvalPartForceDisable.Store(tc.disable)
			defer dictEvalPartForceDisable.Store(false)
			cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 16, MaxMemoryBytes: 512 << 20})
			if err != nil {
				b.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("warmup err=%v rows=%d", err, len(res.Rows))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil || len(res.Rows) == 0 {
					b.Fatalf("exec err=%v rows=%d", err, len(res.Rows))
				}
			}
		})
	}
}
