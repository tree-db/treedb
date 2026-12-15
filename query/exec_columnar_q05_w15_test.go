package query

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openW15AQ05Collection(
	tb testing.TB,
	name string,
	nullable bool,
) (*collections.CollectionManager, *collections.Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	nullStr := "false"
	if nullable {
		nullStr = "true"
	}
	var colOpts collections.CollectionOptions
	spec := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"}
			]
		}
	}`, nullStr)
	if err := json.Unmarshal([]byte(spec), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("open col: %v", err)
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestW15A_Q05_CostModelGate_ShortStringsStayInline(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openW15AQ05Collection(t, "w15a_short_inline", false)
	defer cleanup()

	const (
		numParts    = 32
		rowsPerPart = 512
	)
	want := make(map[string]struct{}, 4096)
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("s-%06d", idx))
			var s string
			switch {
			case i%10 < 5:
				s = ""
			case i%10 < 9:
				// ~17-18B shared cross-part strings (85%+ cross-part dup rate).
				s = fmt.Sprintf("query term %04d", (idx*17)%600)
			default:
				// ~18B part-unique tail strings.
				s = fmt.Sprintf("tail-%02d-%06d", p, idx%12000)
			}
			want[s] = struct{}{}
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
	}
	wantCount := int64(len(want))

	var lastStats globalStrDistinctExecStats
	statsFn := func(st globalStrDistinctExecStats) { lastStats = st }
	globalStrDistinctStatsHook.Store(&statsFn)
	defer globalStrDistinctStatsHook.Store(nil)

	for _, workers := range []int{1, 4, 8} {
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers})
		if err != nil {
			t.Fatalf("compile w%d: %v", workers, err)
		}
		// Default W15A path: avgDictStrLen (~17B) < 32 => must stay on inline slabs.
		lastStats = globalStrDistinctExecStats{}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec default w%d: %v", workers, err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantCount {
			t.Fatalf("default w%d got %+v want %d", workers, res.Rows, wantCount)
		}
		if lastStats.dictRefParts != 0 || lastStats.dictRefRecs != 0 || lastStats.inlineRecs == 0 {
			t.Fatalf("default w%d expected inline path for short strings (avgLen<32), got %+v", workers, lastStats)
		}

		// Bypass cost model: must produce identical count (and activate dict-ref when cache enabled).
		globalStrDistinctDictRefBypassCostModel.Store(true)
		lastStats = globalStrDistinctExecStats{}
		resBypass, err := cp.Execute(ctx)
		globalStrDistinctDictRefBypassCostModel.Store(false)
		if err != nil {
			t.Fatalf("exec bypass w%d: %v", workers, err)
		}
		if len(resBypass.Rows) != 1 || resBypass.Rows[0].Values[0].I64 != wantCount {
			t.Fatalf("bypass w%d got %+v want %d", workers, resBypass.Rows, wantCount)
		}
		if !columnBlockCacheDisabledByEnv() && (lastStats.dictRefParts == 0 || lastStats.dictRefRecs == 0) {
			t.Fatalf("bypass w%d expected dict-ref activation, got %+v", workers, lastStats)
		}
	}
}

func TestW15A_Q05_CostModelGate_LongStringsUseDictRef(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openW15AQ05Collection(t, "w15a_long_dictref", false)
	defer cleanup()

	const (
		numParts    = 16
		rowsPerPart = 512
	)
	want := make(map[string]struct{}, 4096)
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("u-%06d", idx))
			s := fmt.Sprintf("https://www.shop-%03d.example.org/catalog/category-%02d/item-%07d?p=%d",
				idx%250, idx%40, (idx*2654435761)%6000, p%3)
			want[s] = struct{}{}
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
	}
	wantCount := int64(len(want))

	var lastStats globalStrDistinctExecStats
	statsFn := func(st globalStrDistinctExecStats) { lastStats = st }
	globalStrDistinctStatsHook.Store(&statsFn)
	defer globalStrDistinctStatsHook.Store(nil)

	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantCount {
		t.Fatalf("got %+v want %d", res.Rows, wantCount)
	}
	if !columnBlockCacheDisabledByEnv() {
		if lastStats.dictRefParts != numParts || lastStats.dictRefRecs == 0 || lastStats.inlineRecs != 0 {
			t.Fatalf("expected full dict-ref activation for 16-part ~80B URLs, got %+v", lastStats)
		}
		if lastStats.dictRefBackingBytes <= 0 || lastStats.dictRefBackingBytes > globalStrDictRefMaxWorkingSet {
			t.Fatalf("unexpected dictRefBackingBytes=%d", lastStats.dictRefBackingBytes)
		}
	}
}

func TestW15A_Q05_CostModelGate_32MiBWorkingSetCap(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 32MiB working-set cap test in -short mode")
	}
	ctx := context.Background()
	mgr, col, cleanup := openW15AQ05Collection(t, "w15a_32mib_cap", false)
	defer cleanup()

	// 40 parts * 4096 distinct ~240B strings ≈ 40 MiB total dict backing (> 32 MiB cap).
	const (
		numParts    = 40
		rowsPerPart = 4096
	)
	pad := strings.Repeat("u", 210)
	want := make(map[string]struct{}, numParts*rowsPerPart)
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("c-%02d-%04d", p, i))
			var s string
			if i%4 == 0 {
				// Shared across parts.
				s = fmt.Sprintf("https://shared.example.org/%04d/%s", i, pad)
			} else {
				// Unique per part so each part has ~1 MiB dictionary.
				s = fmt.Sprintf("https://p%02d.example.org/%04d/%s", p, i, pad)
			}
			want[s] = struct{}{}
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
	}
	wantCount := int64(len(want))

	var lastStats globalStrDistinctExecStats
	statsFn := func(st globalStrDistinctExecStats) { lastStats = st }
	globalStrDistinctStatsHook.Store(&statsFn)
	defer globalStrDistinctStatsHook.Store(nil)

	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantCount {
		t.Fatalf("got %+v want %d", res.Rows, wantCount)
	}
	if !columnBlockCacheDisabledByEnv() {
		if lastStats.dictRefBackingBytes > globalStrDictRefMaxWorkingSet {
			t.Fatalf("dictRefBackingBytes=%d exceeded 32MiB cap=%d", lastStats.dictRefBackingBytes, globalStrDictRefMaxWorkingSet)
		}
		if lastStats.dictRefParts == 0 || lastStats.dictRefParts >= numParts {
			t.Fatalf("expected partial dict-ref pinning bounded by 32MiB cap (0 < parts < %d), got %+v", numParts, lastStats)
		}
		if lastStats.dictRefRecs == 0 || lastStats.inlineRecs == 0 {
			t.Fatalf("expected mixed dict-ref + inline overflow above 32MiB cap, got %+v", lastStats)
		}
	}
}

func TestW15A_Q05_Dense4xUnrollTailParity(t *testing.T) {
	ctx := context.Background()
	for _, nRows := range []int{1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 1023, 1024, 1025} {
		t.Run(fmt.Sprintf("rows_%d", nRows), func(t *testing.T) {
			mgr, col, cleanup := openW15AQ05Collection(t, fmt.Sprintf("w15a_tail_%d", nRows), false)
			defer cleanup()

			ids := make([][]byte, nRows)
			docs := make([][]byte, nRows)
			want := make(map[string]struct{}, nRows)
			for i := 0; i < nRows; i++ {
				ids[i] = []byte(fmt.Sprintf("r-%05d", i))
				s := fmt.Sprintf("v-%03d", i%37)
				want[s] = struct{}{}
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			plan := QueryPlan{
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			}
			for _, budget := range []int64{0, 256 << 10} { // 0 = useNewCodes 4x loop; 256KiB = tight/tinyBudget 2-state 4x loop
				cp, err := Compile(col, mgr, plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        2,
					MaxMemoryBytes: budget,
				})
				if err != nil {
					t.Fatalf("compile budget=%d: %v", budget, err)
				}
				res, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("exec budget=%d: %v", budget, err)
				}
				if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != int64(len(want)) {
					t.Fatalf("budget=%d got %+v want %d", budget, res.Rows, len(want))
				}
			}
		})
	}
}

// BenchmarkW15A_Q05_GlobalStringCountDistinct_AB benchmarks BOTH shapes required
// by W15A-1 (#201):
//  1. 208-part short-string high-dup (avgLen ~ 18B, ~85% cross-part dup, 16 workers)
//  2. 16-part long-string URL (avgLen ~ 80B, 16 workers)
func BenchmarkW15A_Q05_GlobalStringCountDistinct_AB(b *testing.B) {
	ctx := context.Background()
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}

	b.Run("ShortStrHighDup_208p_w16", func(b *testing.B) {
		mgr, col, cleanup := openW15AQ05Collection(b, "bench_w15a_208p_short", false)
		defer cleanup()

		// 208 parts * ~12k distinct ~18B strings/part ≈ 55 MiB total dict backing
		// (exceeding 32 MiB L3 cache), with ~85% cross-part duplicate rate.
		const (
			numParts    = 208
			rowsPerPart = 16384
		)
		want := make(map[string]struct{}, 1<<18)
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				idx := p*rowsPerPart + i
				ids[i] = []byte(fmt.Sprintf("s-%07d", idx))
				var s string
				switch {
				case i%100 < 20:
					s = ""
				case i%100 < 90:
					// ~18B avg string, high cross-part duplicate rate (~85%).
					s = fmt.Sprintf("search term %06d", (i*7+p*131)%18000)
				default:
					// ~18B tail unique phrases.
					s = fmt.Sprintf("tail-%03d-%08d", p, idx%400000)
				}
				want[s] = struct{}{}
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}
		wantCount := int64(len(want))
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        16,
			MaxMemoryBytes: 512 << 20,
		})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		// Warm block cache + DictHashes.
		res, err := cp.Execute(ctx)
		if err != nil || len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantCount {
			b.Fatalf("warm exec err=%v rows=%+v want=%d", err, res.Rows, wantCount)
		}

		for _, arm := range []struct {
			name            string
			bypassCostModel bool
		}{
			{name: "BEFORE_194_DictRefUnbounded", bypassCostModel: true},
			{name: "AFTER_W15A_CostGatedInline", bypassCostModel: false},
		} {
			b.Run(arm.name, func(b *testing.B) {
				globalStrDistinctDictRefBypassCostModel.Store(arm.bypassCostModel)
				defer globalStrDistinctDictRefBypassCostModel.Store(false)
				// Untimed warm run.
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warm: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := cp.Execute(ctx)
					if err != nil {
						b.Fatalf("exec: %v", err)
					}
					if len(r.Rows) != 1 || r.Rows[0].Values[0].I64 != wantCount {
						b.Fatalf("got %+v want %d", r.Rows, wantCount)
					}
				}
			})
		}
	})

	b.Run("URLHighCard_16p_w16", func(b *testing.B) {
		mgr, col, cleanup := openW15AQ05Collection(b, "bench_w15a_16p_url", false)
		defer cleanup()

		const (
			numParts    = 16
			rowsPerPart = 16384
		)
		want := make(map[string]struct{}, 150000)
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				idx := p*rowsPerPart + i
				ids[i] = []byte(fmt.Sprintf("u-%07d", idx))
				s := fmt.Sprintf("https://www.shop-%03d.example.org/catalog/category-%02d/item-%07d?ref=clickbench&p=%d",
					idx%250, idx%40, (idx*2654435761)%140000, p%3)
				want[s] = struct{}{}
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}
		wantCount := int64(len(want))
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        16,
			MaxMemoryBytes: 512 << 20,
		})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil || len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantCount {
			b.Fatalf("warm exec err=%v rows=%+v want=%d", err, res.Rows, wantCount)
		}

		for _, arm := range []struct {
			name         string
			forceDisable bool
		}{
			{name: "InlineOnly", forceDisable: true},
			{name: "W15A_Default_DictRef", forceDisable: false},
		} {
			b.Run(arm.name, func(b *testing.B) {
				globalStrDistinctDictRefForceDisable.Store(arm.forceDisable)
				defer globalStrDistinctDictRefForceDisable.Store(false)
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warm: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := cp.Execute(ctx)
					if err != nil {
						b.Fatalf("exec: %v", err)
					}
					if len(r.Rows) != 1 || r.Rows[0].Values[0].I64 != wantCount {
						b.Fatalf("got %+v want %d", r.Rows, wantCount)
					}
				}
			})
		}
	})
}
