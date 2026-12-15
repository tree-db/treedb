package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildW15TopNParityFixture(tb testing.TB, numParts, rowsPerPart, uniqueDictPerPart int, withRowStore bool) *w14TopNFixture {
	tb.Helper()
	return buildW14TopNFixture(tb, numParts, rowsPerPart, uniqueDictPerPart, withRowStore, false)
}

func TestExecColumnarLateTopN_W15_ProgressiveSeedParity(t *testing.T) {
	// uniqueDictPerPart=2500 triggers progressive seeding (>= 2048).
	fx := buildW15TopNParityFixture(t, 6, 4096, 2500, true)
	defer fx.cleanup()

	ctx := context.Background()
	allProj := w14Proj("event_ts", "event_time", "opt_ts", "opt_time", "seq", "region", "url", "referer", "search_phrase", "opt_phrase", "payload")

	cases := []struct {
		name    string
		plan    QueryPlan
		workers int
	}{
		{
			name: "int64_ASC_like_google_limit10",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "int64_DESC_like_google_limit10",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: true}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "dict_str_ASC_like_google_limit10",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "dict_str_DESC_like_yandex_offset5_limit10",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%yandex%"),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: true}, {Field: "seq", Desc: false}},
				Offset:      5,
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "nullable_int64_NULLS_FIRST",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "opt_ts", Desc: false, NullsLast: false}, {Field: "seq", Desc: false}},
				Limit:       12,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "nullable_int64_NULLS_LAST",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "opt_ts", Desc: false, NullsLast: true}, {Field: "seq", Desc: false}},
				Limit:       12,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "nullable_str_DESC_NULLS_FIRST",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: true, NullsLast: false}, {Field: "seq", Desc: false}},
				Limit:       12,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "nullable_str_DESC_NULLS_LAST",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: true, NullsLast: true}, {Field: "seq", Desc: false}},
				Limit:       12,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "sparse_like_window_expansion_to_full",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%item000097%"),
				OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "zero_match_like_expansion_and_seed_limit",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%definitely_not_present_xyz%"),
				OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
		{
			name: "combined_int_and_like_offset20_limit10",
			plan: QueryPlan{
				Filter:      And(Gte(Field("region"), Lit(Int64Value(2))), Like(Field("url"), "%google%")),
				OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: false}, {Field: "seq", Desc: false}},
				Offset:      20,
				Limit:       10,
				PostProject: allProj,
			},
			workers: 4,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			execOpts := QueryOptions{
				OmitRowID:                true,
				SkipOrderByDocIDTieBreak: true,
				NullSemantics:            NullSemanticsSQL,
				Workers:                  tc.workers,
			}

			rowCP, err := Compile(fx.rowCol, fx.mgr, tc.plan, execOpts)
			if err != nil {
				t.Fatalf("Compile row: %v", err)
			}
			wantRes, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute row: %v", err)
			}

			// Run with W15 progressive seeding enabled (default).
			lateTopNProgressiveSeedDisable.Store(false)
			colCP, err := Compile(fx.colCol, fx.mgr, tc.plan, execOpts)
			if err != nil {
				t.Fatalf("Compile col: %v", err)
			}
			gotW15, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute col W15: %v", err)
			}
			w14AssertRowsEqual(t, tc.name+"/W15_vs_row", gotW15.Rows, wantRes.Rows)

			// Run with W15 progressive seeding disabled (W14 baseline) and verify parity.
			lateTopNProgressiveSeedDisable.Store(true)
			defer lateTopNProgressiveSeedDisable.Store(false)
			gotW14, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute col W14: %v", err)
			}
			w14AssertRowsEqual(t, tc.name+"/W15_vs_W14", gotW15.Rows, gotW14.Rows)
		})
	}
}

func TestExecColumnarLateTopN_W15_MemoryLimit(t *testing.T) {
	fx := buildW15TopNParityFixture(t, 4, 2048, 2500, false)
	defer fx.cleanup()

	plan := QueryPlan{
		Filter:      Like(Field("url"), "%google%"),
		OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: false}},
		Limit:       20,
		PostProject: w14Proj("event_ts", "event_time", "url", "referer", "search_phrase", "payload"),
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		MaxMemoryBytes:           256,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	_, err = cp.Execute(context.Background())
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
	}
}

func buildW15Q23ShapeCollection(tb testing.TB, numParts, rowsPerPart, uniqueURLsPerPart, extraCols int) (*collections.Collection, *collections.CollectionManager, []string, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() { _ = cleanup() }
	mgr := collections.NewCollectionManager(d)

	cols := make([]collections.ColumnStoreColumn, 0, 2+extraCols)
	colNames := make([]string, 0, 2+extraCols)
	cols = append(cols,
		collections.ColumnStoreColumn{Name: "EventTime", Path: "EventTime", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		collections.ColumnStoreColumn{Name: "URL", Path: "URL", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	)
	colNames = append(colNames, "EventTime", "URL")
	for i := 0; i < extraCols; i++ {
		name := fmt.Sprintf("col_%03d", i)
		colNames = append(colNames, name)
		switch i % 4 {
		case 0:
			cols = append(cols, collections.ColumnStoreColumn{Name: name, Path: name, ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart})
		case 1:
			cols = append(cols, collections.ColumnStoreColumn{Name: name, Path: name, ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart})
		case 2:
			cols = append(cols, collections.ColumnStoreColumn{Name: name, Path: name, ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart})
		default:
			cols = append(cols, collections.ColumnStoreColumn{Name: name, Path: name, ValueType: collections.ColumnStoreValueBool, Owner: collections.TypedStorageOwnerColumnPart})
		}
	}

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		done()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_q23", Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hits_q23")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection: %v", err)
	}

	for p := 0; p < numParts; p++ {
		urlPool := make([]string, uniqueURLsPerPart)
		for u := 0; u < uniqueURLsPerPart; u++ {
			if u%20 == 0 {
				urlPool[u] = fmt.Sprintf("https://www.google.com/search?q=hits+part%02d+u%06d&hl=en", p, u)
			} else {
				urlPool[u] = fmt.Sprintf("https://site%03d.example.net/2013/07/%02d/article-%06d.html", u%251, 1+(u%28), u)
			}
		}
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		baseTime := int64(1373000000 + p*100000)
		for r := 0; r < rowsPerPart; r++ {
			row := make(map[string]any, len(cols))
			// Part 0 has earliest timestamps; subsequent parts advance chronologically
			// with slight overlap on parts 1..3 so ~60 parts are prunable once seeded.
			ts := baseTime + int64(r)
			if p > 0 && p <= 3 && r < 4 {
				ts = int64(1373000000) + int64(p*10+r)
			}
			row["EventTime"] = ts
			row["URL"] = urlPool[(r*7+p)%uniqueURLsPerPart]
			for i := 0; i < extraCols; i++ {
				name := fmt.Sprintf("col_%03d", i)
				switch i % 4 {
				case 0:
					row[name] = int64(p*10000 + r + i)
				case 1:
					row[name] = fmt.Sprintf("v_%02d_%02d_%04d", i, p, r%512)
				case 2:
					row[name] = float64(r+i) * 0.5
				default:
					row[name] = (r+i)%2 == 0
				}
			}
			raw, err := json.Marshal(row)
			if err != nil {
				done()
				tb.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("p%02d_%05d", p, r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			done()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, mgr, colNames, done
}

func BenchmarkExecColumnarLateTopN_W15_Q23Shape(b *testing.B) {
	// Realistic 64-part, 105-column Q23 shape:
	// SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10
	col, mgr, colNames, cleanup := buildW15Q23ShapeCollection(b, 64, 16384, 16384, 103)
	defer cleanup()

	plan := QueryPlan{
		Filter:      Like(Field("URL"), "%google%"),
		OrderBy:     []OrderBySpec{{Field: "EventTime", Desc: false}},
		Limit:       10,
		PostProject: w14Proj(colNames...),
	}
	execOpts := QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  8,
	}
	cp, err := Compile(col, mgr, plan, execOpts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()

	// Warm caches once.
	lateTopNProgressiveSeedDisable.Store(false)
	wantRes, err := cp.Execute(ctx)
	if err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	if len(wantRes.Rows) != 10 {
		b.Fatalf("expected 10 rows, got %d", len(wantRes.Rows))
	}

	b.Run("Before_W14", func(b *testing.B) {
		lateTopNProgressiveSeedDisable.Store(true)
		defer lateTopNProgressiveSeedDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("Execute: rows=%d err=%v", len(res.Rows), err)
			}
		}
	})

	b.Run("After_W15", func(b *testing.B) {
		lateTopNProgressiveSeedDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("Execute: rows=%d err=%v", len(res.Rows), err)
			}
		}
	})
}
