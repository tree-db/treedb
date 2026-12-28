package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestExtractURLHostBytes_ShortAndLongNewlineTailBoundaries(t *testing.T) {
	re := regexp.MustCompile(clickBenchURLHostPattern)
	repl := []byte("${1}")

	for _, tailLen := range []int{0, 1, 7, 8, 9, 15, 16, 31, 32, 33, 40, 64, 128} {
		// Clean tail of exact length tailLen.
		clean := []byte("https://www.example.com:8080/" + string(bytes.Repeat([]byte("a"), tailLen)))
		got, ok := extractURLHostBytes(clean)
		want := re.ReplaceAll(clean, repl)
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("clean tailLen=%d: got=%q ok=%v want=%q", tailLen, got, ok, want)
		}

		// Place '\n' at boundary offsets inside tailLen.
		for _, nlOff := range []int{0, 1, 7, 8, 31, 32, tailLen - 1} {
			if nlOff < 0 || nlOff >= tailLen {
				continue
			}
			withNL := append([]byte(nil), clean...)
			withNL[len("https://www.example.com:8080/")+nlOff] = '\n'
			gotNL, okNL := extractURLHostBytes(withNL)
			wantNL := re.ReplaceAll(withNL, repl)
			actual := withNL
			if okNL {
				actual = gotNL
			}
			if okNL || !bytes.Equal(actual, wantNL) {
				t.Fatalf("nl tailLen=%d nlOff=%d: got=%q ok=%v want=%q", tailLen, nlOff, actual, okNL, wantNL)
			}
		}
	}
}

func TestQ28_CachedDictNoNewlineAndMRUHostParity(t *testing.T) {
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
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q28_mru", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("q28_mru")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build two distinct batches: part 1 clean (no '\n'), part 2 contains '\n' in Referer.
	// Consecutive sorted hosts trigger the 1-entry MRU cache in the hoisted Q28 loop.
	hosts := []string{"alpha.example", "beta.example", "gamma.example", "delta.example"}
	wantCount := make(map[string]int64)
	wantSum := make(map[string]int64)
	wantMax := make(map[string]string)
	re := regexp.MustCompile(clickBenchURLHostPattern)

	insertPart := func(prefix string, includeNL bool, includeNonASCII bool) {
		var ids [][]byte
		var docs [][]byte
		for hi, h := range hosts {
			for j := 0; j < 20; j++ {
				path := fmt.Sprintf("path/%d/item?x=%d", j, hi)
				if includeNonASCII && j%5 == 0 {
					path = fmt.Sprintf("путь/%d/тест?x=%d", j, hi)
				}
				ref := fmt.Sprintf("https://www.%s/%s", h, path)
				if includeNL && j == 5 && hi == 1 {
					ref = fmt.Sprintf("https://www.%s/bad\nline/%d", h, j)
				}
				id := fmt.Sprintf("%s-%d-%02d", prefix, hi, j)
				doc := fmt.Sprintf(`{"Referer":%q,"CounterID":62}`, ref)
				ids = append(ids, []byte(id))
				docs = append(docs, []byte(doc))
				if ref != "" {
					key := re.ReplaceAllString(ref, "${1}")
					wantCount[key]++
					wantSum[key] += int64(len([]rune(ref)))
					if ref > wantMax[key] {
						wantMax[key] = ref
					}
				}
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%s): %v", prefix, err)
		}
	}
	// Part 1: clean ASCII (exercises allASCII hoisted MRU loop).
	insertPart("clean-ascii", false, false)
	// Part 2: clean non-ASCII (exercises DictRuneLens hoisted MRU loop).
	insertPart("clean-utf8", false, true)
	// Part 3: newline-bearing non-ASCII (exercises newline-bearing hoisted MRU loop).
	insertPart("nl-utf8", true, true)

	// Q28-shaped plan: GROUP BY REGEXP_REPLACE(Referer, ...) with COUNT(*), AVG(length), MAX(Referer).
	plan := QueryPlan{
		Filter: And(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			Neq(Field("Referer"), Lit(StringValue(""))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k", Expr: Call("regexp_replace", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "l", Op: AggAvg, Expr: Call("length", Field("Referer"))},
				{Name: "m", Op: AggMax, Expr: Field("Referer")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
	}

	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	// Run twice so the second execution hits cached columnBlockCachedDict.hasNewline.
	for run := 0; run < 2; run++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("run %d execute: %v", run, err)
		}
		if len(res.Rows) != len(wantCount) {
			t.Fatalf("run %d rows=%d want=%d got=%+v", run, len(res.Rows), len(wantCount), res.Rows)
		}
		for _, row := range res.Rows {
			k := string(row.Values[0].Bytes)
			gotC := row.Values[1].I64
			if gotC != wantCount[k] {
				t.Fatalf("run %d key=%q count=%d want=%d", run, k, gotC, wantCount[k])
			}
			wantAvg := float64(wantSum[k]) / float64(wantCount[k])
			gotAvg := row.Values[2].F64
			diff := gotAvg - wantAvg
			if diff < 0 {
				diff = -diff
			}
			if diff > 1e-9 {
				t.Fatalf("run %d key=%q avg=%v want=%v (sum=%d cnt=%d)", run, k, gotAvg, wantAvg, wantSum[k], wantCount[k])
			}
			gotM := string(row.Values[3].Bytes)
			if gotM != wantMax[k] {
				t.Fatalf("run %d key=%q max=%q want=%q", run, k, gotM, wantMax[k])
			}
		}
	}
}
