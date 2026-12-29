package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestQ22AndQ20_LazyLikeAndDictCodesU32(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q22_q20", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("q22_q20")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	var ids, docs [][]byte
	wantQ20 := int64(0)
	wantQ22Groups := make(map[string]map[int64]struct{})
	wantQ22MinURL := make(map[string]string)
	wantQ22MinTitle := make(map[string]string)
	wantQ22Cnt := make(map[string]int64)

	// Insert >= 2,048 distinct Title and URL values in one part with mixed
	// empty/non-empty SearchPhrase values inside each granule and < 25% surviving
	// rows so Q22 exercises the lazy 3-state dictionary LIKE LUT.
	const numRows = 2200
	for i := 0; i < numRows; i++ {
		phrase := ""
		if i%2 == 0 {
			phrase = fmt.Sprintf("query-%d", i%5)
		}
		title := fmt.Sprintf("Page unique title %04d", i)
		if i%6 == 0 {
			title = fmt.Sprintf("Google News item %04d", i)
		}
		url := fmt.Sprintf("https://example.org/p/%04d", i)
		if i%12 == 0 {
			url = fmt.Sprintf("https://www.google.com/s/%04d", i)
		} else if i%18 == 0 {
			url = fmt.Sprintf("https://blog.google/post/%04d", i)
		}
		uid := int64(1000 + (i % 13))

		ids = append(ids, []byte(fmt.Sprintf("r-%04d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"SearchPhrase":%q,"Title":%q,"URL":%q,"UserID":%d}`, phrase, title, url, uid)))

		if strings.Contains(url, "google") {
			wantQ20++
		}
		if phrase != "" && strings.Contains(title, "Google") && !strings.Contains(url, ".google.") {
			if wantQ22Groups[phrase] == nil {
				wantQ22Groups[phrase] = make(map[int64]struct{})
				wantQ22MinURL[phrase] = url
				wantQ22MinTitle[phrase] = title
			}
			wantQ22Groups[phrase][uid] = struct{}{}
			if url < wantQ22MinURL[phrase] {
				wantQ22MinURL[phrase] = url
			}
			if title < wantQ22MinTitle[phrase] {
				wantQ22MinTitle[phrase] = title
			}
			wantQ22Cnt[phrase]++
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Q20: COUNT(*) WHERE URL LIKE '%google%' (drops redundant LIKE zone scan + uses U32 codes).
	q20 := QueryPlan{
		Filter:  Like(Field("URL"), "%google%"),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	cp20, err := Compile(col, mgr, q20, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("compile q20: %v", err)
	}
	res20, err := cp20.Execute(ctx)
	if err != nil {
		t.Fatalf("exec q20: %v", err)
	}
	if len(res20.Rows) != 1 || res20.Rows[0].Values[0].I64 != wantQ20 {
		t.Fatalf("q20 got=%+v want=%d", res20.Rows, wantQ20)
	}

	// Q22: lazy dict-LIKE + DictCodesU32 key and sibling string aggregates (MIN(URL), MIN(Title)).
	q22 := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			And(
				Like(Field("Title"), "%Google%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "mu", Op: AggMin, Expr: Field("URL")},
				{Name: "mt", Op: AggMin, Expr: Field("Title")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
	}
	cp22, err := Compile(col, mgr, q22, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("compile q22: %v", err)
	}
	beforeLazy := lazyDictLikeLazyHits.Load()
	res22, err := cp22.Execute(ctx)
	if err != nil {
		t.Fatalf("exec q22: %v", err)
	}
	if lazyDictLikeLazyHits.Load() <= beforeLazy {
		t.Fatalf("expected Q22 to hit lazy 3-state dict LIKE LUT (before=%d after=%d)", beforeLazy, lazyDictLikeLazyHits.Load())
	}
	if len(res22.Rows) != len(wantQ22Groups) {
		t.Fatalf("q22 rows=%d want=%d", len(res22.Rows), len(wantQ22Groups))
	}
	for _, row := range res22.Rows {
		k := string(row.Values[0].Bytes)
		if gotU := row.Values[1].I64; gotU != int64(len(wantQ22Groups[k])) {
			t.Fatalf("q22 key=%q distinct=%d want=%d", k, gotU, len(wantQ22Groups[k]))
		}
		gotMU := string(row.Values[2].Bytes)
		if gotMU != wantQ22MinURL[k] {
			t.Fatalf("q22 key=%q minURL=%q want=%q", k, gotMU, wantQ22MinURL[k])
		}
		gotMT := string(row.Values[3].Bytes)
		if gotMT != wantQ22MinTitle[k] {
			t.Fatalf("q22 key=%q minTitle=%q want=%q", k, gotMT, wantQ22MinTitle[k])
		}
		if gotC := row.Values[4].I64; gotC != wantQ22Cnt[k] {
			t.Fatalf("q22 key=%q count=%d want=%d", k, gotC, wantQ22Cnt[k])
		}
	}

	// Verify readColumnStringBytes handles DictCodesU32 cleanly for all three dict forms.
	arena := []byte("foobarbaz")
	offsets := []uint32{0, 3, 6, 9}
	colFlat := collections.ProjectedColumnSlice{DictArena: arena, DictOffsets: offsets, DictCodesU32: []uint32{2, 0, 1}}
	if b, ok := readColumnStringBytes(&colFlat, 0); !ok || string(b) != "baz" {
		t.Fatalf("readColumnStringBytes flat U32 got=(%q,%v) want=(baz,true)", b, ok)
	}
	colBytes := collections.ProjectedColumnSlice{DictBytes: [][]byte{[]byte("foo"), []byte("bar")}, DictCodesU32: []uint32{1, 0}}
	if b, ok := readColumnStringBytes(&colBytes, 0); !ok || string(b) != "bar" {
		t.Fatalf("readColumnStringBytes bytes U32 got=(%q,%v) want=(bar,true)", b, ok)
	}
	colStr := collections.ProjectedColumnSlice{Dict: []string{"foo", "bar"}, DictCodesU32: []uint32{1, 0}}
	if b, ok := readColumnStringBytes(&colStr, 0); !ok || string(b) != "bar" {
		t.Fatalf("readColumnStringBytes str U32 got=(%q,%v) want=(bar,true)", b, ok)
	}
}

// Regression test: dropping ColumnZoneOpLike in execColumnarDictKeyPartitionedCountDistinct
// must rebind fastFilter zonePredIdx so subsequent numeric conjuncts do not read shifted
// AlwaysTrueZoneMask bits from a later predicate.
func TestDictDistinct_RebindsZonePredIdxAfterDroppingLike(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "A", "path": "A", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "B", "path": "B", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rebind_zone", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("rebind_zone")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Title LIKE '%x%' precedes two numeric conjuncts (A > 0, B > 0).
	// Every row satisfies B > 0 (always-true for the granule), while half fail A > 0.
	var ids, docs [][]byte
	want := make(map[string]map[int64]struct{})
	for i := 0; i < 64; i++ {
		title := "hit-x-page"
		if i%5 == 0 {
			title = "other"
		}
		a := int64(-1)
		if i%2 == 0 {
			a = 10
		}
		b := int64(100)
		phrase := fmt.Sprintf("p%d", i%3)
		uid := int64(i % 7)
		ids = append(ids, []byte(fmt.Sprintf("r-%03d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"SearchPhrase":%q,"Title":%q,"UserID":%d,"A":%d,"B":%d}`, phrase, title, uid, a, b)))
		if strings.Contains(title, "x") && a > 0 && b > 0 {
			if want[phrase] == nil {
				want[phrase] = make(map[int64]struct{})
			}
			want[phrase][uid] = struct{}{}
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	plan := QueryPlan{
		Filter: And(
			Like(Field("Title"), "%x%"),
			And(
				Gt(Field("A"), Lit(Int64Value(0))),
				Gt(Field("B"), Lit(Int64Value(0))),
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != len(want) {
		t.Fatalf("rows=%d want=%d got=%+v", len(res.Rows), len(want), res.Rows)
	}
	for _, row := range res.Rows {
		k := string(row.Values[0].Bytes)
		if gotU := row.Values[1].I64; gotU != int64(len(want[k])) {
			t.Fatalf("key=%q distinct=%d want=%d", k, gotU, len(want[k]))
		}
	}
}

// Regression test:
//  1. When MaxScanDocs > 0, LIKE zone pruning must stay enabled on both
//     count-only and lazy partitioned COUNT(DISTINCT) paths so nonmatching parts
//     are rejected before scan accounting.
//  2. When MaxScanDocs == 0, PartDictFilter still prunes zero-hit LIKE parts at
//     the dictionary stage before decoding row codes.
func TestLikeZonePruningPreservedWithMaxScanDocs(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "like_maxscan", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("like_maxscan")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Part 1: 3,000 nonmatching rows (larger than MaxScanDocs=2,500).
	var ids1, docs1 [][]byte
	for i := 0; i < 3000; i++ {
		ids1 = append(ids1, []byte(fmt.Sprintf("nm-%04d", i)))
		docs1 = append(docs1, []byte(fmt.Sprintf(`{"SearchPhrase":"p%d","Title":"Other %d","URL":"https://other.example/%d","UserID":%d}`, i%3, i, i, i)))
	}
	if _, err := col.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch nonmatching: %v", err)
	}
	// Part 2: 2,200 rows with >= 2,048 distinct URL/Title values, mixed empty/non-empty
	// SearchPhrase, and < 25% surviving rows (367 rows matching Title LIKE '%Google%').
	var ids2, docs2 [][]byte
	want := make(map[string]map[int64]struct{})
	wantCount := int64(0)
	for i := 0; i < 2200; i++ {
		phrase := ""
		if i%2 == 0 {
			phrase = fmt.Sprintf("hit%d", i%3)
		}
		title := fmt.Sprintf("Page %04d", i)
		if i%6 == 0 {
			title = fmt.Sprintf("Google %04d", i)
		}
		url := fmt.Sprintf("https://example.org/p/%04d", i)
		if i%12 == 0 {
			url = fmt.Sprintf("https://www.google.com/%04d", i)
			wantCount++
		}
		uid := int64(i % 11)
		ids2 = append(ids2, []byte(fmt.Sprintf("m-%04d", i)))
		docs2 = append(docs2, []byte(fmt.Sprintf(`{"SearchPhrase":%q,"Title":%q,"URL":%q,"UserID":%d}`, phrase, title, url, uid)))
		if phrase != "" && strings.Contains(title, "Google") && !strings.Contains(url, ".google.") {
			if want[phrase] == nil {
				want[phrase] = make(map[int64]struct{})
			}
			want[phrase][uid] = struct{}{}
		}
	}
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("InsertBatch matching: %v", err)
	}

	// Count-only with tight MaxScanDocs=2,500 (must prune the 3,000-row nonmatching part).
	qCount := QueryPlan{
		Filter:  Like(Field("URL"), "%google%"),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	cpCount, err := Compile(col, mgr, qCount, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxScanDocs: 2500})
	if err != nil {
		t.Fatalf("compile count: %v", err)
	}
	resCount, err := cpCount.Execute(ctx)
	if err != nil {
		t.Fatalf("count with MaxScanDocs=2500 failed: %v", err)
	}
	if len(resCount.Rows) != 1 || resCount.Rows[0].Values[0].I64 != wantCount {
		t.Fatalf("count got=%+v want=%d", resCount.Rows, wantCount)
	}

	// Unlimited count-only miss: PartDictFilter must prune both parts at dictionary stage.
	qMiss := QueryPlan{
		Filter:  Like(Field("URL"), "%never_present_token%"),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	cpMiss, err := Compile(col, mgr, qMiss, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile miss: %v", err)
	}
	resMiss, err := cpMiss.Execute(ctx)
	if err != nil {
		t.Fatalf("miss exec: %v", err)
	}
	if len(resMiss.Rows) != 1 || resMiss.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("miss got=%+v want=0", resMiss.Rows)
	}
	if resMiss.Stats.PartsTotal == 0 || resMiss.Stats.PartsPruned != resMiss.Stats.PartsTotal || resMiss.Stats.RowsExamined != 0 {
		t.Fatalf("miss expected dictionary-stage pruning of all parts: stats=%+v", resMiss.Stats)
	}

	// Unlimited mixed-filter miss (cheap predicate passes all rows, positive LIKE misses all):
	// PartDictFilter must prune the nonmatching part before decoding row codes or payload.
	qMixedMiss := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			And(
				Like(Field("Title"), "%never_present_title%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cpMixedMiss, err := Compile(col, mgr, qMixedMiss, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile mixed miss: %v", err)
	}
	resMixedMiss, err := cpMixedMiss.Execute(ctx)
	if err != nil {
		t.Fatalf("mixed miss exec: %v", err)
	}
	if len(resMixedMiss.Rows) != 0 {
		t.Fatalf("mixed miss rows=%+v want empty", resMixedMiss.Rows)
	}
	if resMixedMiss.Stats.PartsTotal == 0 || resMixedMiss.Stats.PartsPruned != resMixedMiss.Stats.PartsTotal {
		t.Fatalf("mixed miss expected dictionary-stage pruning of all parts: stats=%+v", resMixedMiss.Stats)
	}

	// Partitioned COUNT(DISTINCT) with cheap conjunct + LIKE + NOT LIKE under MaxScanDocs=2,500.
	qDist := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			And(
				Like(Field("Title"), "%Google%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cpDist, err := Compile(col, mgr, qDist, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxScanDocs: 2500})
	if err != nil {
		t.Fatalf("compile dist: %v", err)
	}
	resDist, err := cpDist.Execute(ctx)
	if err != nil {
		t.Fatalf("dist with MaxScanDocs=2500 failed: %v", err)
	}
	if len(resDist.Rows) != len(want) {
		t.Fatalf("dist rows=%d want=%d got=%+v", len(resDist.Rows), len(want), resDist.Rows)
	}
	for _, row := range resDist.Rows {
		k := string(row.Values[0].Bytes)
		if gotU := row.Values[1].I64; gotU != int64(len(want[k])) {
			t.Fatalf("dist key=%q distinct=%d want=%d", k, gotU, len(want[k]))
		}
	}
}

// Regression test: when a positive LIKE shares a column with a cheap predicate
// (e.g. Title <> ” AND Title LIKE '%needle%' AND URL NOT LIKE '%example%'),
// PREWHERE retains Title LIKE and defers URL NOT LIKE. Verify preToFull maps
// retained LUTs back to original fast-filter indices and zero-hit parts prune
// via the retained Title LIKE zone predicate before row-code decode.
func TestLazyDictDistinct_RetainedPreWhereLikeReusesLUTAndPrunesZeroHit(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "retained_like_reuse", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("retained_like_reuse")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Verify preToFull mapping directly on buildColumnarPreFilterSpecWithLazyLike.
	scanCols := []string{"SearchPhrase", "Title", "URL", "UserID"}
	fastPreds := []columnarFastPred{
		{kind: colPredDictNeq, slotIdx: 1},
		{kind: colPredDictLike, slotIdx: 2, negated: true, likeFast: likeFastContains, likeNeedle: []byte("example")},
		{kind: colPredDictLike, slotIdx: 1, likeFast: likeFastContains, likeNeedle: []byte("needle")},
	}
	// Build a minimal non-nil CompiledExpr accepted by isInfallibleTopNExpr.
	ce := &CompiledExpr{kind: ExprFieldRef, slotIdx: 1}
	pf := buildColumnarPreFilterSpecWithLazyLike(scanCols, ce, fastPreds, NullSemanticsSQL, 1, false)
	if pf == nil {
		t.Fatal("expected non-nil preFilter spec")
	}
	if len(pf.prePreds) != 2 || len(pf.preToFull) != 2 || pf.preToFull[0] != 0 || pf.preToFull[1] != 2 {
		t.Fatalf("unexpected preToFull=%v (prePreds=%d)", pf.preToFull, len(pf.prePreds))
	}
	batch := &collections.ProjectedColumnBatch{
		PartIdx:    0,
		Generation: 1,
		PartID:     1,
		Columns: []collections.ProjectedColumnSlice{
			{},
			{Dict: []string{"", "needle-a", "other"}},
			{Dict: []string{"a", "example", "b"}},
			{},
		},
	}
	pf.workers[0].valid = true
	pf.workers[0].partIdx = 0
	pf.workers[0].gen = 1
	pf.workers[0].partID = 1
	pf.workers[0].luts = [][]uint8{{0, 1, 1}, {0, 1, 0}}
	luts, preToFull := pf.cachedLUTsForPart(0, batch)
	if len(luts) != 2 || len(preToFull) != 2 {
		t.Fatalf("expected cachedLUTsForPart to return reduced LUTs with preToFull, got luts=%d map=%v", len(luts), preToFull)
	}
	var lazyCache columnarLazyDictLikeCache
	defer lazyCache.release()
	lazyCache.seedCachedLUTs(batch, fastPreds, luts, preToFull)
	if !lazyCache.slots[2].valid || !lazyCache.slots[2].eager || len(lazyCache.slots[2].lut) != 3 || lazyCache.slots[2].lut[1] != 1 {
		t.Fatalf("expected retained Title LIKE LUT seeded at original index 2, got %+v", lazyCache.slots[2])
	}
	if lazyCache.slots[1].valid {
		t.Fatalf("expected deferred URL NOT LIKE at index 1 to remain unseeded/lazy")
	}

	// End-to-end: zero-hit Title LIKE on same column as cheap Title <> '' must prune all parts.
	var ids, docs [][]byte
	for i := 0; i < 64; i++ {
		ids = append(ids, []byte(fmt.Sprintf("r-%03d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"SearchPhrase":"p%d","Title":"plain-%d","URL":"https://host/%d","UserID":%d}`, i%3, i, i, i)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	q := QueryPlan{
		Filter: And(
			Neq(Field("Title"), Lit(StringValue(""))),
			And(
				Like(Field("Title"), "%needle%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%example%", Negated: true},
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cp, err := Compile(col, mgr, q, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("expected 0 rows, got %+v", res.Rows)
	}
	if res.Stats.PartsTotal == 0 || res.Stats.PartsPruned != res.Stats.PartsTotal || res.Stats.RowsExamined != 0 {
		t.Fatalf("expected same-column Title LIKE zone pruning of all parts: stats=%+v", res.Stats)
	}
}

// Regression test: when evalPartDictLikePrefilter caches a selective positive
// LIKE LUT before evalActiveLUTs runs, evalActiveLUTs must still rank that
// prebuilt LUT first via cached lutHits ahead of a broad leading conjunct.
func TestColumnarPartLUTCache_RanksPrebuiltSelectiveLikeFirst(t *testing.T) {
	// Col 0: broad leading dict predicate (matches 90% of dict entries).
	broadDict := make([]string, 100)
	for i := range broadDict {
		if i < 10 {
			broadDict[i] = ""
		} else {
			broadDict[i] = fmt.Sprintf("p%02d", i)
		}
	}
	// Col 1: selective dict-LIKE predicate prebuilt by evalPartDictLikePrefilter (matches 2% of dict entries).
	selDict := make([]string, 100)
	for i := range selDict {
		if i < 2 {
			selDict[i] = fmt.Sprintf("rare-needle-%d", i)
		} else {
			selDict[i] = fmt.Sprintf("common-title-%02d", i)
		}
	}
	colNames := []string{"SearchPhrase", "Title"}
	preds := []columnarFastPred{
		{kind: colPredDictNeq, slotIdx: 0},
		{kind: colPredDictLike, slotIdx: 1, likeFast: likeFastContains, likeNeedle: []byte("rare-needle")},
	}
	batch := &collections.ProjectedColumnBatch{
		PartIdx:    0,
		Generation: 7,
		PartID:     19,
		Rows:       1,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, Dict: broadDict, DictCodes: []int64{10}},
			{Name: "Title", Kind: collections.ProjectedColumnString, Dict: selDict, DictCodes: []int64{0}},
		},
	}

	var cache columnarPartLUTCache
	ok := cache.evalPartDictLikePrefilter(colNames, preds, batch.Generation, batch.PartID, batch.PartIdx, NullSemanticsSQL, func(name string) (collections.ProjectedColumnSlice, bool) {
		if name == "Title" {
			return batch.Columns[1], true
		}
		return collections.ProjectedColumnSlice{}, false
	})
	if !ok {
		t.Fatal("expected evalPartDictLikePrefilter to accept part")
	}
	if cache.luts[1] == nil || cache.lutHits[1] != 2 {
		t.Fatalf("expected prebuilt Title LUT with 2 hits, got lut_nil=%v hits=%d", cache.luts[1] == nil, cache.lutHits[1])
	}

	luts, order, allAlwaysTrue, impossible, valid := cache.evalActiveLUTs(batch, preds, NullSemanticsSQL)
	if !valid || allAlwaysTrue || impossible || len(luts) < 2 || len(order) != 2 {
		t.Fatalf("evalActiveLUTs unexpected state: valid=%v allAlwaysTrue=%v impossible=%v len(luts)=%d order=%v",
			valid, allAlwaysTrue, impossible, len(luts), order)
	}
	if order[0] != 1 {
		t.Fatalf("expected prebuilt selective LIKE (pred 1, 2/100 hits) ranked first ahead of broad pred 0 (90/100 hits), got order=%v lutHits=%v",
			order, cache.lutHits)
	}
}

// Regression test: in a single part spanning multiple granules, a granule that
// passes the cheap PREWHERE filter with zero positive dict-LIKE hits must be
// pruned before payload decoding, while matching granules produce exact results.
func TestLazyDictDistinct_MixedGranulesPrunePayloadBeforeDecode(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "mixed_granule_prune", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("mixed_granule_prune")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build a single part of 16,384 rows (2 granules at DefaultRowsPerGranule=8192):
	// - Granule 0 (rows 0..8191) passes SearchPhrase <> '' with zero Title LIKE '%Google%' hits.
	// - Granule 1 (rows 8192..16383) has >= 2,048 distinct Title/URL entries with mixed matches.
	const granuleRows = 8192
	const numRows = 2 * granuleRows
	ids := make([][]byte, 0, numRows)
	docs := make([][]byte, 0, numRows)
	want := make(map[string]map[int64]struct{})
	for i := 0; i < numRows; i++ {
		phrase := fmt.Sprintf("q%d", i%4)
		title := fmt.Sprintf("plain item %05d", i)
		if i >= granuleRows && i%6 == 0 {
			title = fmt.Sprintf("Google news %05d", i)
		}
		url := fmt.Sprintf("https://example.org/%05d", i)
		if i >= granuleRows && i%12 == 0 {
			url = fmt.Sprintf("https://www.google.com/%05d", i)
		}
		uid := int64(500 + (i % 9))
		ids = append(ids, []byte(fmt.Sprintf("r-%05d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"SearchPhrase":%q,"Title":%q,"URL":%q,"UserID":%d}`, phrase, title, url, uid)))
		if phrase != "" && strings.Contains(title, "Google") && !strings.Contains(url, ".google.") {
			if want[phrase] == nil {
				want[phrase] = make(map[int64]struct{})
			}
			want[phrase][uid] = struct{}{}
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var captured collections.ColumnarBatchScanStats
	hook := func(s collections.ColumnarBatchScanStats) {
		captured.PartsScanned += s.PartsScanned
		captured.PartsPruned += s.PartsPruned
		captured.GranulesScanned += s.GranulesScanned
		captured.GranulesPruned += s.GranulesPruned
		captured.PreFilterGranulesPruned += s.PreFilterGranulesPruned
	}
	prev := columnarPreFilterStatsHook.Swap(&hook)
	defer columnarPreFilterStatsHook.Store(prev)

	q := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			And(
				Like(Field("Title"), "%Google%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cp, err := Compile(col, mgr, q, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != len(want) {
		t.Fatalf("rows=%d want=%d got=%+v", len(res.Rows), len(want), res.Rows)
	}
	for _, row := range res.Rows {
		k := string(row.Values[0].Bytes)
		if gotU := row.Values[1].I64; gotU != int64(len(want[k])) {
			t.Fatalf("key=%q distinct=%d want=%d", k, gotU, len(want[k]))
		}
	}
	if captured.GranulesScanned == 0 || captured.PreFilterGranulesPruned == 0 || captured.GranulesPruned == 0 {
		t.Fatalf("expected non-matching granule to be pruned via GranuleDictColFilter: stats=%+v", captured)
	}

	// Budgeted (MaxScanDocs > 0) mixed part: deferred PartDictFilter / GranuleDictColFilter
	// hooks are disabled, so LIKE must remain in PREWHERE to prune the miss-only granule
	// before decoding SearchPhrase/UserID payload.
	captured = collections.ColumnarBatchScanStats{}
	cpBudget, err := Compile(col, mgr, q, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxScanDocs: 20000})
	if err != nil {
		t.Fatalf("compile budgeted: %v", err)
	}
	resBudget, err := cpBudget.Execute(ctx)
	if err != nil {
		t.Fatalf("execute budgeted: %v", err)
	}
	if len(resBudget.Rows) != len(want) {
		t.Fatalf("budgeted rows=%d want=%d got=%+v", len(resBudget.Rows), len(want), resBudget.Rows)
	}
	for _, row := range resBudget.Rows {
		k := string(row.Values[0].Bytes)
		if gotU := row.Values[1].I64; gotU != int64(len(want[k])) {
			t.Fatalf("budgeted key=%q distinct=%d want=%d", k, gotU, len(want[k]))
		}
	}
	if captured.GranulesScanned == 0 || captured.PreFilterGranulesPruned == 0 || captured.GranulesPruned == 0 {
		t.Fatalf("expected budgeted query to keep LIKE in PREWHERE and prune miss-only granule: stats=%+v", captured)
	}
}

// Regression test: unbounded COUNT(*) keeps cheap positive LIKE predicates
// (exact/prefix/match-all) in the zone phase ahead of large NOT LIKE scans,
// skips them in evalPartDictLikePrefilter, and defers only substring/suffix/
// general/case-insensitive positive LIKE predicates to PartDictFilter.
func TestCountOnly_CheapPositiveLikeKeptInZoneAndSkippedByPartDictFilter(t *testing.T) {
	if !isCheapPositiveLikeZonePred(collections.ColumnZonePredicate{Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "abc%"}) {
		t.Fatal("expected prefix LIKE to be classified cheap")
	}
	if !isCheapPositiveLikeZonePred(collections.ColumnZonePredicate{Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "exact"}) {
		t.Fatal("expected exact LIKE to be classified cheap")
	}
	if !isCheapPositiveLikeZonePred(collections.ColumnZonePredicate{Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "%"}) {
		t.Fatal("expected match-all LIKE to be classified cheap")
	}
	for _, pat := range []string{"%mid%", "%suf", "a_b", "a%b"} {
		if isCheapPositiveLikeZonePred(collections.ColumnZonePredicate{Op: collections.ColumnZoneOpLike, IsString: true, StrVal: pat}) {
			t.Fatalf("expected pattern %q NOT to be classified cheap", pat)
		}
	}
	if isCheapPositiveLikeZonePred(collections.ColumnZonePredicate{Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "abc%", CaseInsensitive: true}) {
		t.Fatal("expected case-insensitive prefix ILIKE NOT to be classified cheap")
	}
	if isCheapPositiveLikeZonePred(collections.ColumnZonePredicate{Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "abc%", Negated: true}) {
		t.Fatal("expected negated NOT LIKE NOT to be classified cheap")
	}

	// Verify evalPartDictLikePrefilter skips cheap prefix LIKE (leaving LUT nil)
	// and only builds the deferred substring LIKE LUT.
	colNames := []string{"Kind", "Title"}
	preds := []columnarFastPred{
		{kind: colPredDictLike, slotIdx: 0, likeFast: likeFastPrefix, likeNeedle: []byte("abc")},
		{kind: colPredDictLike, slotIdx: 1, likeFast: likeFastContains, likeNeedle: []byte("hit")},
	}
	var cache columnarPartLUTCache
	lookedUpKind := false
	ok := cache.evalPartDictLikePrefilter(colNames, preds, 3, 11, 0, NullSemanticsSQL, func(name string) (collections.ProjectedColumnSlice, bool) {
		switch name {
		case "Kind":
			lookedUpKind = true
			return collections.ProjectedColumnSlice{Name: "Kind", Kind: collections.ProjectedColumnString, Dict: []string{"other"}}, true
		case "Title":
			return collections.ProjectedColumnSlice{Name: "Title", Kind: collections.ProjectedColumnString, Dict: []string{"hit-item", "miss"}}, true
		default:
			return collections.ProjectedColumnSlice{}, false
		}
	})
	if !ok {
		t.Fatal("expected evalPartDictLikePrefilter to accept part when deferred Title LIKE matches (Kind skipped)")
	}
	if lookedUpKind || cache.luts[0] != nil {
		t.Fatalf("expected cheap prefix Kind LIKE skipped by evalPartDictLikePrefilter (lookedUp=%v lut_nil=%v)", lookedUpKind, cache.luts[0] == nil)
	}
	if cache.luts[1] == nil || cache.lutHits[1] != 1 {
		t.Fatalf("expected deferred substring Title LIKE LUT with 1 hit, got lut_nil=%v hits=%d", cache.luts[1] == nil, cache.lutHits[1])
	}

	// Verify Stage 1 (deferred positive LIKE) rejects before Stage 2 (negated
	// NOT LIKE) even when the negated predicate appears first in preds.
	predsOrdered := []columnarFastPred{
		{kind: colPredDictLike, slotIdx: 0, negated: true, likeFast: likeFastContains, likeNeedle: []byte("excl")},
		{kind: colPredDictLike, slotIdx: 1, likeFast: likeFastContains, likeNeedle: []byte("absent")},
	}
	var stageCache columnarPartLUTCache
	lookedUpNeg := false
	okStage := stageCache.evalPartDictLikePrefilter([]string{"Big", "Title"}, predsOrdered, 5, 13, 0, NullSemanticsSQL, func(name string) (collections.ProjectedColumnSlice, bool) {
		switch name {
		case "Big":
			lookedUpNeg = true
			return collections.ProjectedColumnSlice{Name: "Big", Kind: collections.ProjectedColumnString, Dict: []string{"ok", "excl"}}, true
		case "Title":
			return collections.ProjectedColumnSlice{Name: "Title", Kind: collections.ProjectedColumnString, Dict: []string{"other"}}, true
		default:
			return collections.ProjectedColumnSlice{}, false
		}
	})
	if okStage || lookedUpNeg {
		t.Fatalf("expected zero-hit positive LIKE to reject before looking up negated NOT LIKE dict (ok=%v lookedUpNeg=%v)", okStage, lookedUpNeg)
	}

	// End-to-end: Kind LIKE 'rare:%' (prefix) before BigText NOT LIKE '%excluded%'
	// rejects the part cleanly in the zone phase with 0 rows examined.
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "Kind", "path": "Kind", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "BigText", "path": "BigText", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cheap_like_zone", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("cheap_like_zone")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	var ids, docs [][]byte
	for i := 0; i < 64; i++ {
		ids = append(ids, []byte(fmt.Sprintf("r-%03d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"Kind":"common-%d","BigText":"payload-%d"}`, i%4, i)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	q := QueryPlan{
		Filter: And(
			Like(Field("Kind"), "rare:%"),
			&Expr{Kind: ExprLike, Child: Field("BigText"), Pattern: "%excluded%", Negated: true},
		),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	cp, err := Compile(col, mgr, q, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("got=%+v want=0", res.Rows)
	}
	if res.Stats.PartsTotal == 0 || res.Stats.PartsPruned != res.Stats.PartsTotal || res.Stats.RowsExamined != 0 {
		t.Fatalf("expected zone pruning of all parts before row decode: stats=%+v", res.Stats)
	}
}

// Regression test: when non-bypass RLS disables raw dictionary callbacks in
// ScanProjectedColumnsParallel, both COUNT(*) and partitioned COUNT(DISTINCT)
// must retain LIKE zone predicates (pruning nonmatching parts) and keep LIKE in
// PREWHERE (pruning miss-only granules inside matching parts) while enforcing
// tenant visibility cleanly.
func TestRLS_NonBypassRetainsLikeZoneAndPreWherePruning(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rls_like_prune", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("rls_like_prune")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Part 1: 64 rows for tenant t1 with NO Title LIKE '%Google%' match (pruned at part level).
	var ids1, docs1 [][]byte
	for i := 0; i < 64; i++ {
		ids1 = append(ids1, []byte(fmt.Sprintf("nm-%03d", i)))
		docs1 = append(docs1, []byte(fmt.Sprintf(`{"tenant_id":"t1","SearchPhrase":"p%d","Title":"Other %d","URL":"https://other/%d","UserID":%d}`, i%3, i, i, i)))
	}
	if _, err := col.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch nonmatching: %v", err)
	}

	// Part 2: 16,384 rows (2 granules at DefaultRowsPerGranule=8192):
	// - Granule 0: all tenant t1, SearchPhrase <> '', zero Title LIKE '%Google%' hits (pruned at granule level).
	// - Granule 1: mixed t1/t2 with >= 2,048 distinct Title/URL values and mixed matches.
	const granuleRows = 8192
	const numRows = 2 * granuleRows
	ids2 := make([][]byte, 0, numRows)
	docs2 := make([][]byte, 0, numRows)
	wantT1Count := int64(0)
	wantT1Groups := make(map[string]map[int64]struct{})
	for i := 0; i < numRows; i++ {
		tenant := "t1"
		if i >= granuleRows && i%2 == 1 {
			tenant = "t2"
		}
		phrase := fmt.Sprintf("q%d", i%4)
		title := fmt.Sprintf("plain item %05d", i)
		if i >= granuleRows && i%6 == 0 {
			title = fmt.Sprintf("Google news %05d", i)
		}
		url := fmt.Sprintf("https://example.org/%05d", i)
		if i >= granuleRows && i%12 == 0 {
			url = fmt.Sprintf("https://www.google.com/%05d", i)
		}
		uid := int64(500 + (i % 9))
		ids2 = append(ids2, []byte(fmt.Sprintf("m-%05d", i)))
		docs2 = append(docs2, []byte(fmt.Sprintf(`{"tenant_id":%q,"SearchPhrase":%q,"Title":%q,"URL":%q,"UserID":%d}`, tenant, phrase, title, url, uid)))
		if tenant == "t1" && strings.Contains(title, "Google") {
			wantT1Count++
			if phrase != "" && !strings.Contains(url, ".google.") {
				if wantT1Groups[phrase] == nil {
					wantT1Groups[phrase] = make(map[int64]struct{})
				}
				wantT1Groups[phrase][uid] = struct{}{}
			}
		}
	}
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("InsertBatch matching: %v", err)
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})

	// 1. COUNT(*): nonmatching part must be pruned via retained LIKE zone predicate.
	qCount := QueryPlan{
		Filter:  Like(Field("Title"), "%Google%"),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	cpCount, err := Compile(col, mgr, qCount, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile count: %v", err)
	}
	resCount, err := cpCount.Execute(ctxT1)
	if err != nil {
		t.Fatalf("execute count: %v", err)
	}
	if len(resCount.Rows) != 1 || resCount.Rows[0].Values[0].I64 != wantT1Count {
		t.Fatalf("rls count got=%+v want=%d", resCount.Rows, wantT1Count)
	}
	if resCount.Stats.PartsPruned == 0 {
		t.Fatalf("rls count expected nonmatching part pruned via LIKE zone pred: stats=%+v", resCount.Stats)
	}

	// 2. Partitioned COUNT(DISTINCT): both nonmatching part AND miss-only granule pruned via zone + PREWHERE.
	var captured collections.ColumnarBatchScanStats
	hook := func(s collections.ColumnarBatchScanStats) {
		captured.PartsScanned += s.PartsScanned
		captured.PartsPruned += s.PartsPruned
		captured.GranulesScanned += s.GranulesScanned
		captured.GranulesPruned += s.GranulesPruned
		captured.PreFilterGranulesPruned += s.PreFilterGranulesPruned
	}
	prev := columnarPreFilterStatsHook.Swap(&hook)
	defer columnarPreFilterStatsHook.Store(prev)

	qDist := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			And(
				Like(Field("Title"), "%Google%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cpDist, err := Compile(col, mgr, qDist, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile dist: %v", err)
	}
	resDist, err := cpDist.Execute(ctxT1)
	if err != nil {
		t.Fatalf("execute dist: %v", err)
	}
	if len(resDist.Rows) != len(wantT1Groups) {
		t.Fatalf("rls dist rows=%d want=%d got=%+v", len(resDist.Rows), len(wantT1Groups), resDist.Rows)
	}
	for _, row := range resDist.Rows {
		k := string(row.Values[0].Bytes)
		if gotU := row.Values[1].I64; gotU != int64(len(wantT1Groups[k])) {
			t.Fatalf("rls dist key=%q distinct=%d want=%d", k, gotU, len(wantT1Groups[k]))
		}
	}
	if captured.PartsPruned == 0 || captured.PreFilterGranulesPruned == 0 || captured.GranulesScanned == 0 {
		t.Fatalf("rls dist expected part + granule pruning via zone/PREWHERE: stats=%+v", captured)
	}
}

// Regression test: under non-SQL null semantics (e.g. NullSemanticsMongo),
// dictionary-only negated NOT LIKE pruning must not drop nullable parts whose
// NULL/missing rows evaluate to true for NOT LIKE.
func TestCountOnly_NonSQLNullSemanticsPreservesNotLikeNullRows(t *testing.T) {
	// Direct unit check: Mongo semantics skips Stage 2 negated NOT LIKE pruning.
	preds := []columnarFastPred{
		{kind: colPredDictLike, slotIdx: 0, negated: true, likeFast: likeFastContains, likeNeedle: []byte("foo")},
	}
	var sqlCache, mongoCache columnarPartLUTCache
	lookup := func(name string) (collections.ProjectedColumnSlice, bool) {
		return collections.ProjectedColumnSlice{Name: name, Kind: collections.ProjectedColumnString, Dict: []string{"foo"}}, true
	}
	if sqlCache.evalPartDictLikePrefilter([]string{"S"}, preds, 1, 1, 0, NullSemanticsSQL, lookup) {
		t.Fatal("expected SQL semantics to prune all-matching negated NOT LIKE dict")
	}
	if !mongoCache.evalPartDictLikePrefilter([]string{"S"}, preds, 1, 1, 0, NullSemanticsMongo, lookup) {
		t.Fatal("expected non-SQL semantics to skip negated NOT LIKE dict pruning")
	}

	// End-to-end: ["foo", NULL] yields COUNT(*) == 1 under Mongo semantics and 0 under SQL semantics.
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "S", "path": "S", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "nonsql_not_like", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("nonsql_not_like")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{[]byte(`{"S":"foo"}`), []byte(`{"S":null}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	q := QueryPlan{
		Filter:  &Expr{Kind: ExprLike, Child: Field("S"), Pattern: "%foo%", Negated: true},
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	for _, tc := range []struct {
		sem  NullSemantics
		want int64
	}{
		{sem: NullSemanticsSQL, want: 0},
		{sem: NullSemanticsMongo, want: 1},
	} {
		cp, err := Compile(col, mgr, q, QueryOptions{NullSemantics: tc.sem, Workers: 1})
		if err != nil {
			t.Fatalf("compile(sem=%v): %v", tc.sem, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute(sem=%v): %v", tc.sem, err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != tc.want {
			t.Fatalf("sem=%v got=%+v want=%d", tc.sem, res.Rows, tc.want)
		}
	}
}

// Regression test: when partitioned COUNT(DISTINCT) defers non-PREWHERE LIKE
// predicates to PartDictFilter / lazy row evaluation, non-PREWHERE NOT LIKE
// zone predicates are also dropped so the zone pass cannot scan a wide NOT LIKE
// dictionary ahead of a zero-hit positive LIKE.
func TestLazyDictDistinct_ZeroHitPositiveLikeDefersNotLikeZone(t *testing.T) {
	in := []collections.ColumnZonePredicate{
		{Column: "SearchPhrase", Op: collections.ColumnZoneOpNeq, IsString: true, StrVal: ""},
		{Column: "SearchPhrase", Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "%pre%"},
		{Column: "URL", Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "%.google.%", Negated: true},
		{Column: "Title", Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "%Google%"},
	}
	got := filterLazyDictDistinctZonePreds([]string{"SearchPhrase"}, in)
	if len(got) != 2 || got[0].Column != "SearchPhrase" || got[0].Op != collections.ColumnZoneOpNeq || got[1].Column != "SearchPhrase" || got[1].Op != collections.ColumnZoneOpLike {
		t.Fatalf("unexpected retained zone preds: %+v", got)
	}

	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "defer_not_like_zone", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("defer_not_like_zone")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	const numRows = 2200
	ids := make([][]byte, 0, numRows)
	docs := make([][]byte, 0, numRows)
	for i := 0; i < numRows; i++ {
		ids = append(ids, []byte(fmt.Sprintf("r-%04d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"SearchPhrase":"q%d","URL":"https://host/%04d","Title":"plain-%04d","UserID":%d}`, i%3, i, i, i)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	q := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			And(
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
				Like(Field("Title"), "%never_present_title%"),
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cp, err := Compile(col, mgr, q, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	beforeTested := lazyDictLikeCodesTested.Load()
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("expected 0 rows, got %+v", res.Rows)
	}
	if res.Stats.PartsTotal == 0 || res.Stats.PartsPruned != res.Stats.PartsTotal {
		t.Fatalf("expected PartDictFilter to prune all parts: stats=%+v", res.Stats)
	}
	if got := lazyDictLikeCodesTested.Load() - beforeTested; got != 0 {
		t.Fatalf("expected 0 lazy NOT LIKE dict codes tested after zero-hit positive LIKE, got %d", got)
	}
}

// Regression test (#1869): verify both columnarLazyDictLikeCache (including
// seedCachedLUTs and evalPartDictLikePrefilter) and columnarPartLUTCache charge
// retained LUT capacity to the shared query budget, release on drop, and fail
// open on PartDictFilter instead of pruning when maxMem is exceeded.
func TestColumnarLUTBudget_LazyAndPartCacheRespectMaxMem(t *testing.T) {
	// 1. columnarLazyDictLikeCache
	var cur, peak atomic.Int64
	var lazy columnarLazyDictLikeCache
	lazy.setMemoryBudget(&cur, &peak, 16)
	dict32 := make([]string, 32)
	for i := range dict32 {
		dict32[i] = fmt.Sprintf("v-%02d", i)
	}
	preds := []columnarFastPred{
		{kind: colPredDictLike, slotIdx: 0, likeFast: likeFastContains, likeNeedle: []byte("absent")},
	}
	batch := &collections.ProjectedColumnBatch{
		PartIdx:    0,
		Generation: 1,
		PartID:     1,
		Rows:       1,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "Title", Kind: collections.ProjectedColumnString, Dict: dict32, DictCodes: []int64{0}},
		},
	}
	// PartDictFilter MUST fail open (return true) rather than pruning when over budget.
	if !lazy.evalPartDictLikePrefilter([]string{"Title"}, nil, preds, 1, 1, 0, func(string) (collections.ProjectedColumnSlice, bool) {
		return batch.Columns[0], true
	}) {
		t.Fatal("expected lazy evalPartDictLikePrefilter to fail open on ErrMemoryLimitExceeded")
	}
	// seedCachedLUTs skips over-budget copy without panicking or exceeding maxMem.
	lazy.seedCachedLUTs(batch, preds, [][]uint8{make([]uint8, 32)}, nil)
	if lazy.slots[0].valid {
		t.Fatal("expected seedCachedLUTs to skip slot when reservation fails")
	}
	// evalFilter surfaces ErrMemoryLimitExceeded cleanly via takeBudgetErr().
	if _, ok := lazy.evalFilter(batch, preds, nil, NullSemanticsSQL); ok || !errors.Is(lazy.takeBudgetErr(), ErrMemoryLimitExceeded) {
		t.Fatalf("expected lazy evalFilter to report ErrMemoryLimitExceeded, got ok=%v", ok)
	}
	if cur.Load() != 0 {
		t.Fatalf("expected 0 bytes charged after denied reservations, got %d", cur.Load())
	}
	// Raise budget, allocate, verify accounting & release.
	lazy.setMemoryBudget(&cur, &peak, 4096)
	if _, ok := lazy.evalFilter(batch, preds, nil, NullSemanticsSQL); !ok {
		t.Fatalf("expected lazy evalFilter to succeed with 4096B budget (err=%v)", lazy.takeBudgetErr())
	}
	if cur.Load() <= 0 || peak.Load() < 32 {
		t.Fatalf("expected positive LUT charge (cur=%d peak=%d)", cur.Load(), peak.Load())
	}
	lazy.release()
	if cur.Load() != 0 {
		t.Fatalf("expected curMem=0 after lazy.release(), got %d", cur.Load())
	}

	// 2. columnarPartLUTCache
	var pCur atomic.Int64
	var partCache columnarPartLUTCache
	partCache.setMemoryBudget(&pCur, 16)
	if !partCache.evalPartDictLikePrefilter([]string{"Title"}, preds, 1, 1, 0, NullSemanticsSQL, func(string) (collections.ProjectedColumnSlice, bool) {
		return batch.Columns[0], true
	}) {
		t.Fatal("expected partCache evalPartDictLikePrefilter to fail open on ErrMemoryLimitExceeded")
	}
	if _, _, _, _, ok := partCache.evalActiveLUTs(batch, preds, NullSemanticsSQL); ok || !errors.Is(partCache.takeBudgetErr(), ErrMemoryLimitExceeded) {
		t.Fatalf("expected partCache evalActiveLUTs to report ErrMemoryLimitExceeded, got ok=%v", ok)
	}
	partCache.setMemoryBudget(&pCur, 4096)
	if _, _, _, impossible, ok := partCache.evalActiveLUTs(batch, preds, NullSemanticsSQL); !ok || !impossible {
		t.Fatalf("expected partCache evalActiveLUTs to succeed and detect zero hits (ok=%v impossible=%v err=%v)", ok, impossible, partCache.takeBudgetErr())
	}
	if pCur.Load() < 32 {
		t.Fatalf("expected pCur >= 32, got %d", pCur.Load())
	}
	partCache.release()
	if pCur.Load() != 0 {
		t.Fatalf("expected pCur=0 after partCache.release(), got %d", pCur.Load())
	}
}

// Regression test (#1875): verify both shared PREWHERE LUT builders
// (makePreFilterGranuleFn and makePreFilterFn) and doc-ID execColumnarRows
// (zero-copy disabled, PREWHERE unavailable) charge dictionary LUTs to
// MaxMemoryBytes and propagate ErrMemoryLimitExceeded.
func TestColumnarPreFilterAndDocIDRowsLUTBudget_1875(t *testing.T) {
	ctx := context.Background()
	dict := make([]string, 256)
	for i := range dict {
		dict[i] = fmt.Sprintf("item-%04d", i)
	}
	preBatch := &collections.ProjectedColumnBatch{
		Rows:       4,
		Generation: 1,
		PartID:     1,
		PartIdx:    0,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:         "Title",
				Kind:         collections.ProjectedColumnString,
				Dict:         dict,
				DictCodesU32: []uint32{0, 1, 2, 3},
			},
		},
	}
	filterExpr := Like(Field("Title"), "%no-such-match%")
	slotByName := map[string]int{"Title": 0, "Payload": 1}
	compiled, err := CompileExpr(filterExpr, func(p string) int { return slotByName[p] }, nil)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	fastFilter, ok := compileColumnarFastFilter(compiled)
	if !ok || len(fastFilter) == 0 {
		t.Fatalf("expected pushed dict LIKE predicate")
	}

	// 1. Granule PREWHERE callback (makePreFilterGranuleFn)
	pfGran := buildColumnarPreFilterSpec([]string{"Title", "Payload"}, compiled, fastFilter, NullSemanticsSQL, 1, false)
	if pfGran == nil {
		t.Fatal("expected non-nil columnarPreFilterSpec")
	}
	var granMem atomic.Int64
	pfGran.setMemoryBudget(&granMem, 32)
	granFn := pfGran.makePreFilterGranuleFn(ctx, nil, 0, nil)
	if keep, err := granFn(0, preBatch); keep || !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("makePreFilterGranuleFn tight budget: keep=%v err=%v, want ErrMemoryLimitExceeded", keep, err)
	}
	pfGran.setMemoryBudget(&granMem, 4096)
	if keep, err := granFn(0, preBatch); err != nil || keep {
		t.Fatalf("makePreFilterGranuleFn 4096B budget: keep=%v err=%v, want (false, nil)", keep, err)
	}
	if granMem.Load() < 256 {
		t.Fatalf("expected granMem >= 256, got %d", granMem.Load())
	}
	pfGran.release()
	if granMem.Load() != 0 {
		t.Fatalf("expected granMem=0 after release, got %d", granMem.Load())
	}

	// 2. Part-level PREWHERE callback (makePreFilterFn)
	pfPart := buildColumnarPreFilterSpec([]string{"Title", "Payload"}, compiled, fastFilter, NullSemanticsSQL, 1, false)
	var partMem atomic.Int64
	pfPart.setMemoryBudget(&partMem, 32)
	partFn := pfPart.makePreFilterFn(ctx, nil, 0, nil)
	if keep, err := partFn(0, preBatch, nil); keep || !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("makePreFilterFn tight budget: keep=%v err=%v, want ErrMemoryLimitExceeded", keep, err)
	}
	pfPart.setMemoryBudget(&partMem, 4096)
	if keep, err := partFn(0, preBatch, nil); err != nil || keep {
		t.Fatalf("makePreFilterFn 4096B budget: keep=%v err=%v, want (false, nil)", keep, err)
	}
	if partMem.Load() < 256 {
		t.Fatalf("expected partMem >= 256, got %d", partMem.Load())
	}
	pfPart.release()
	if partMem.Load() != 0 {
		t.Fatalf("expected partMem=0 after release, got %d", partMem.Load())
	}

	// 3. End-to-end doc-ID execColumnarRows (OmitRowID: false, single dict col -> no PREWHERE)
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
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
				{"name": "RowNum", "path": "RowNum", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docid_lut_budget", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("docid_lut_budget")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	const numRows = 4096
	ids := make([][]byte, numRows)
	docs := make([][]byte, numRows)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("id-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"RowNum":%d,"Title":"unique-title-%04d"}`, i, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	// Budget cap (2048 B) admits staging the single matching row + doc ID, but
	// is strictly smaller than the 4096-entry dictionary LUT (4096 B).
	const midCap = 2048
	controlPlan := QueryPlan{
		Filter: Eq(Field("RowNum"), Lit(Int64Value(0))),
		PostProject: []NamedExpr{
			{Name: "Title", Expr: Field("Title")},
		},
	}
	cpControl, err := Compile(col, mgr, controlPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        1,
		OmitRowID:      false,
		MaxMemoryBytes: midCap,
	})
	if err != nil {
		t.Fatalf("compile control: %v", err)
	}
	ctrlRes, err := cpControl.Execute(ctx)
	if err != nil || len(ctrlRes.Rows) != 1 {
		t.Fatalf("doc-ID execColumnarRows same-cap control: rows=%d err=%v, want (1, nil)", len(ctrlRes.Rows), err)
	}
	plan := QueryPlan{
		Filter: Like(Field("Title"), "%unique-title-0000%"),
		PostProject: []NamedExpr{
			{Name: "Title", Expr: Field("Title")},
		},
	}
	cpTight, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        1,
		OmitRowID:      false,
		MaxMemoryBytes: midCap,
	})
	if err != nil {
		t.Fatalf("compile tight: %v", err)
	}
	if _, err := cpTight.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("doc-ID execColumnarRows tight budget err=%v, want ErrMemoryLimitExceeded", err)
	}
	cpOK, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        1,
		OmitRowID:      false,
		MaxMemoryBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("compile ok: %v", err)
	}
	res, err := cpOK.Execute(ctx)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("doc-ID execColumnarRows 1MiB budget: rows=%d err=%v, want (1, nil)", len(res.Rows), err)
	}
}
