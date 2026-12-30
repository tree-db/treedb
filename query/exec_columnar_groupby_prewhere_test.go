package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestPairFlatSetAndDictPairCacheUnit(t *testing.T) {
	var used, peak atomic.Int64
	var held int64
	s := acquirePairFlatSet(0, &used, &peak, &held)
	defer releasePairFlatSet(s, &used, &held)

	if err := s.resetFor(64, 0, &used, &peak, &held); err != nil {
		t.Fatalf("resetFor: %v", err)
	}
	const n = 2500
	for i := int64(0); i < n; i++ {
		ins, err := s.insert(i%37, i, 0, &used, &peak, &held)
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if !ins {
			t.Fatalf("expected first insert of (%d, %d) to be new", i%37, i)
		}
	}
	if s.count != n {
		t.Fatalf("count=%d want %d", s.count, n)
	}
	for i := int64(0); i < n; i++ {
		ins, err := s.insert(i%37, i, 0, &used, &peak, &held)
		if err != nil {
			t.Fatalf("dup insert %d: %v", i, err)
		}
		if ins {
			t.Fatalf("expected duplicate (%d, %d) not to be new", i%37, i)
		}
	}

	// Verify resetFor reuses backing buffer cleanly without changing heldBytes.
	prevHeld := held
	if err := s.resetFor(128, 0, &used, &peak, &held); err != nil {
		t.Fatalf("resetFor smaller: %v", err)
	}
	if held != prevHeld {
		t.Fatalf("expected reuse of backing buffer: held=%d want %d", held, prevHeld)
	}
	if s.count != 0 || s.active != 128 {
		t.Fatalf("unexpected state after resetFor: count=%d active=%d", s.count, s.active)
	}

	// Verify tight maxMem returns ErrMemoryLimitExceeded cleanly.
	var tightUsed, tightPeak atomic.Int64
	var tightHeld int64
	ts := &pairFlatSet{}
	if err := ts.resetFor(64, 512, &tightUsed, &tightPeak, &tightHeld); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("tight resetFor: got %v want ErrMemoryLimitExceeded", err)
	}
	if tightUsed.Load() != 0 {
		t.Fatalf("expected tightUsed refunded to 0, got %d", tightUsed.Load())
	}

	// Verify memory-bounded queries do not inherit oversized pooled tables
	// populated by a previous high-cardinality unbounded query.
	var bigUsed, bigPeak atomic.Int64
	var bigHeld int64
	big := &pairFlatSet{}
	if err := big.resetFor(pairL2MaxPoolSlots, 0, &bigUsed, &bigPeak, &bigHeld); err != nil {
		t.Fatalf("big resetFor: %v", err)
	}
	releasePairFlatSet(big, &bigUsed, &bigHeld)

	var boundedUsed, boundedPeak atomic.Int64
	var boundedHeld int64
	bounded := acquirePairFlatSet(2_400_000, &boundedUsed, &boundedPeak, &boundedHeld)
	defer releasePairFlatSet(bounded, &boundedUsed, &boundedHeld)
	if boundedHeld != 0 {
		t.Fatalf("expected bounded acquire not to adopt oversized pooled table, got held=%d", boundedHeld)
	}
	if err := bounded.resetFor(64, 2_400_000, &boundedUsed, &boundedPeak, &boundedHeld); err != nil {
		t.Fatalf("bounded resetFor(64): %v", err)
	}
	if want := int64(64 * 17); boundedHeld != want {
		t.Fatalf("bounded held=%d want %d", boundedHeld, want)
	}

	// Verify duplicate insertion at the load limit does not trigger grow() or
	// ErrMemoryLimitExceeded under a tight memory budget.
	var limUsed, limPeak atomic.Int64
	var limHeld int64
	limSet := &pairFlatSet{}
	const limBudget = 3000 // fits 64 slots (1088B), but NOT 64+128 slots during grow (3264B)
	if err := limSet.resetFor(64, limBudget, &limUsed, &limPeak, &limHeld); err != nil {
		t.Fatalf("limSet resetFor(64): %v", err)
	}
	for i := int64(0); i < int64(limSet.limit); i++ {
		ins, err := limSet.insert(1, i, limBudget, &limUsed, &limPeak, &limHeld)
		if err != nil || !ins {
			t.Fatalf("limSet insert %d: ins=%v err=%v", i, ins, err)
		}
	}
	if limSet.count != limSet.limit {
		t.Fatalf("limSet count=%d want limit=%d", limSet.count, limSet.limit)
	}
	// Duplicate insert must succeed without growing.
	if ins, err := limSet.insert(1, 0, limBudget, &limUsed, &limPeak, &limHeld); err != nil || ins {
		t.Fatalf("duplicate insert at load limit: ins=%v err=%v want (false, nil)", ins, err)
	}
	if limSet.active != 64 {
		t.Fatalf("duplicate insert grew limSet: active=%d want 64", limSet.active)
	}
	// Genuinely new insert at load limit should attempt grow and hit ErrMemoryLimitExceeded.
	if _, err := limSet.insert(1, int64(limSet.limit+1), limBudget, &limUsed, &limPeak, &limHeld); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("new insert exceeding budget: got %v want ErrMemoryLimitExceeded", err)
	}

	// Verify dictPairCache including uint32 generation wraparound.
	dpc := acquireDictPairCache()
	defer releaseDictPairCache(dpc)
	dpc.gen = math.MaxUint32
	if dpc.seenOrRecord(7, 42) {
		t.Fatalf("expected first record to be miss")
	}
	if !dpc.seenOrRecord(7, 42) {
		t.Fatalf("expected second record to be hit")
	}
	dpc.nextPart() // wraps to 0 -> clears entries and sets gen=1
	if dpc.gen != 1 {
		t.Fatalf("expected gen=1 after wrap, got %d", dpc.gen)
	}
	if dpc.seenOrRecord(7, 42) {
		t.Fatalf("expected miss after generation wraparound")
	}

	// Verify layout scaling across worker counts and memory budgets.
	np, sc, cc := choosePairL2Layout(4, 0)
	if np != pairL2DefaultParts || sc != pairL2DefaultStage || cc != pairL2DefaultChunk {
		t.Fatalf("unbounded w=4 layout=(%d,%d,%d) want (%d,%d,%d)", np, sc, cc, pairL2DefaultParts, pairL2DefaultStage, pairL2DefaultChunk)
	}
	np192, sc192, cc192 := choosePairL2Layout(192, 0)
	if np192 != pairL2DefaultParts || sc192 != pairL2DefaultStage || cc192 != pairL2DefaultChunk {
		t.Fatalf("unbounded w=192 layout=(%d,%d,%d) want (%d,%d,%d)", np192, sc192, cc192, pairL2DefaultParts, pairL2DefaultStage, pairL2DefaultChunk)
	}
	np512, sc512, cc512 := choosePairL2Layout(512, 0)
	if np512 != pairL2MaxParts || sc512 != pairL2DefaultStage || cc512 != pairL2DefaultChunk {
		t.Fatalf("unbounded w=512 layout=(%d,%d,%d) want (%d,%d,%d)", np512, sc512, cc512, pairL2MaxParts, pairL2DefaultStage, pairL2DefaultChunk)
	}
	npTight, scTight, ccTight := choosePairL2Layout(4, 64<<10)
	if npTight > 64 || int64(4*npTight*scTight*16) > 64<<10 {
		t.Fatalf("tight 64KiB layout exceeded budget: (%d,%d,%d)", npTight, scTight, ccTight)
	}
	if ccTight < scTight {
		t.Fatalf("chunkCap %d < stageCap %d", ccTight, scTight)
	}
}

func TestPairHashL2Partitioned_ParityAndSkew(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "skew_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create skew_row: %v", err)
	}
	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Metric", "path": "Metric", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Score", "path": "Score", "value_type": "double", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "skew_col",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("create skew_col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("skew_row")
	if err != nil {
		t.Fatalf("open skew_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("skew_col")
	if err != nil {
		t.Fatalf("open skew_col: %v", err)
	}

	// 6 parts x 3000 rows = 18,000 rows with heavy hot-key skew, NULL keys,
	// NULL-only distinct-val groups, and repeated (phrase, user) pairs.
	const parts = 6
	const partRows = 3000
	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			ids = append(ids, []byte(fmt.Sprintf("sk_%08d", idx)))

			// Hot-key skew: 75% of rows share RegionID=229 and hot SearchPhrase.
			var regionJSON, userJSON, metricJSON, scoreJSON, phraseJSON, titleJSON string
			switch {
			case idx%100 == 0:
				regionJSON = "null"
				phraseJSON = "null"
			case idx%100 == 1:
				// Group whose rows ONLY ever see UserID = null -> COUNT(DISTINCT) = 0.
				regionJSON = "99999"
				phraseJSON = `"only_null_users"`
			case idx%4 != 0:
				regionJSON = "229"
				phraseJSON = `"hot_phrase"`
			default:
				regionJSON = fmt.Sprintf("%d", (idx%60)+1)
				if idx%8 == 0 {
					phraseJSON = `""`
				} else {
					phraseJSON = fmt.Sprintf(`"term_%04d"`, (idx/3)%700)
				}
			}

			if idx%100 == 1 || idx%37 == 0 {
				userJSON = "null"
			} else {
				// Mix repeated and distinct users across parts.
				userJSON = fmt.Sprintf("%d", (idx/2)%1800+10000)
			}
			if idx%19 == 0 {
				metricJSON = "null"
				scoreJSON = "null"
				titleJSON = "null"
			} else {
				metricJSON = fmt.Sprintf("%d", (idx%50)-10)
				scoreJSON = fmt.Sprintf("%.2f", float64(idx%25)*0.5)
				titleJSON = fmt.Sprintf(`"title_%03d"`, idx%90)
			}

			doc := fmt.Sprintf(`{"RegionID":%s,"UserID":%s,"Metric":%s,"Score":%s,"SearchPhrase":%s,"Title":%s}`,
				regionJSON, userJSON, metricJSON, scoreJSON, phraseJSON, titleJSON)
			docs = append(docs, []byte(doc))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row InsertBatch %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col InsertBatch %d: %v", p, err)
		}
	}

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "int64_skew_count_distinct_only",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "RegionID", NullsLast: true}},
			},
		},
		{
			name: "int64_skew_with_all_sibling_aggs",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "cnt_m", Op: AggCount, Expr: Field("Metric")},
						{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
						{Name: "avg_s", Op: AggAvg, Expr: Field("Score")},
						{Name: "min_t", Op: AggMin, Expr: Field("Title")},
						{Name: "max_t", Op: AggMax, Expr: Field("Title")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "RegionID", NullsLast: true}},
			},
		},
		{
			name: "dict_str_skew_neq_empty",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
			},
		},
		{
			name: "dict_str_unfiltered_with_nulls_and_siblings",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
						{Name: "min_t", Op: AggMin, Expr: Field("Title")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
			},
		},
		{
			name: "multi_col_key_with_siblings",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "RegionID", Expr: Field("RegionID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "RegionID", NullsLast: true},
					{Field: "SearchPhrase", NullsLast: true},
				},
			},
		},
	}

	for _, workers := range []int{1, 4} {
		for _, tc := range plans {
			t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
				qOpts := QueryOptions{Workers: workers, NullSemantics: NullSemanticsSQL}
				rowCP, err := Compile(rowCol, mgr, tc.plan, qOpts)
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				want, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}
				colCP, err := Compile(colCol, mgr, tc.plan, qOpts)
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				got, err := colCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec col: %v", err)
				}
				if len(got.Rows) != len(want.Rows) {
					t.Fatalf("row count mismatch: got %d want %d", len(got.Rows), len(want.Rows))
				}
				for i := range want.Rows {
					for j := range want.Rows[i].Values {
						if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
							t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
						}
					}
				}
			})
		}
	}

	// Verify tight MaxMemoryBytes triggers worker compaction cleanly and still
	// matches exact results on duplicate-heavy data when unique set fits, and
	// returns ErrMemoryLimitExceeded when budget is impossibly small.
	dupPlan := plans[0].plan
	rowCP, err := Compile(rowCol, mgr, dupPlan, QueryOptions{Workers: 1, NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile row dupPlan: %v", err)
	}
	wantDup, err := rowCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec row dupPlan: %v", err)
	}

	tightOKCP, err := Compile(colCol, mgr, dupPlan, QueryOptions{
		Workers:        2,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 512 << 10, // 512 KiB: exercises adaptive numParts + compaction
	})
	if err != nil {
		t.Fatalf("compile tightOK: %v", err)
	}
	gotTight, err := tightOKCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec tightOK: %v", err)
	}
	if len(gotTight.Rows) != len(wantDup.Rows) {
		t.Fatalf("tightOK row count mismatch: got %d want %d", len(gotTight.Rows), len(wantDup.Rows))
	}
	for i := range wantDup.Rows {
		for j := range wantDup.Rows[i].Values {
			if cmp, _ := CompareValues(gotTight.Rows[i].Values[j], wantDup.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
				t.Fatalf("tightOK row %d col %d mismatch: got %v want %v", i, j, gotTight.Rows[i].Values[j], wantDup.Rows[i].Values[j])
			}
		}
	}

	tooTightCP, err := Compile(colCol, mgr, dupPlan, QueryOptions{
		Workers:        2,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 256,
	})
	if err != nil {
		t.Fatalf("compile tooTight: %v", err)
	}
	if _, err := tooTightCP.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("MaxMemoryBytes=256: got %v want ErrMemoryLimitExceeded", err)
	}
}

func TestPairHashPreFilter_PartAndGranulePruningParity(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "pw_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create pw_row: %v", err)
	}
	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "RawNote", "path": "RawNote", "value_type": "string", "dictionary": false, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "pw_col",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("create pw_col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("pw_row")
	if err != nil {
		t.Fatalf("open pw_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("pw_col")
	if err != nil {
		t.Fatalf("open pw_col: %v", err)
	}

	// Build 8 parts x 18,000 rows (multiple 8192-row granules per part).
	// Every part has CounterID in [1, 1000] so zone maps CANNOT prune CounterID=62;
	// only part 3 (and only its middle granule!) actually contains CounterID=62,
	// proving PREWHERE prunes 7 of 8 parts and non-matching granules inside part 3.
	const parts = 8
	const partRows = 18000
	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			var counterID int64
			switch {
			case j == 0:
				counterID = 1
			case j == partRows-1:
				counterID = 1000
			case p == 3 && j >= 9000 && j < 10000 && j%5 == 0:
				counterID = 62
			case p == 5 && j >= 1000 && j < 1100 && j%10 == 0:
				counterID = 63
			default:
				counterID = int64(100 + (idx % 500))
			}

			phrase := ""
			if p == 2 || p == 3 || p == 5 {
				if j >= 8500 && j < 12000 && j%4 == 0 {
					phrase = fmt.Sprintf("phrase_%03d", j%80)
				}
			}
			title := fmt.Sprintf("page_title_%04d", idx%500)
			if p == 3 && j >= 9000 && j < 10000 && j%10 == 0 {
				title = fmt.Sprintf("Google_Match_%03d", j%20)
			}
			note := "normal"
			if p == 3 && j == 9100 {
				note = "special_raw_note"
			}

			ids = append(ids, []byte(fmt.Sprintf("pw_%08d", idx)))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"CounterID":%d,"RegionID":%d,"UserID":%d,"ResolutionWidth":%d,"SearchPhrase":%q,"Title":%q,"RawNote":%q}`,
				counterID, int64(idx%40), int64((idx/2)%400+1), int64(800+(idx%4)*200), phrase, title, note,
			)))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row InsertBatch %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col InsertBatch %d: %v", p, err)
		}
	}

	cases := []struct {
		name           string
		plan           QueryPlan
		wantPartPruned int64
	}{
		{
			name: "selective_int_eq_prewhere",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "sum_w", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "min_t", Op: AggMin, Expr: Field("Title")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
			},
			wantPartPruned: 7, // 7 of 8 parts pruned by PREWHERE (zone maps overlap [1..1000])
		},
		{
			name: "selective_int_in_prewhere",
			plan: QueryPlan{
				Filter: In(Field("CounterID"), Int64Value(62), Int64Value(63)),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "RegionID"}},
			},
			wantPartPruned: 6, // 6 of 8 parts pruned by PREWHERE
		},
		{
			name: "multi_pred_int_and_dict_like_prewhere",
			plan: QueryPlan{
				Filter: And(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					Like(Field("Title"), "%Google%"),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
			},
			wantPartPruned: 7,
		},
		{
			name: "same_col_dict_neq_empty_prewhere_prunes_empty_parts",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
			},
			wantPartPruned: 5, // only parts 2, 3, 5 have non-empty SearchPhrase
		},
		{
			name: "zero_match_prewhere_all_parts_pruned",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(77))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "RegionID"}},
			},
			wantPartPruned: 8,
		},
		{
			name: "fallback_non_dict_string_filter",
			plan: QueryPlan{
				Filter: Eq(Field("RawNote"), Lit(StringValue("special_raw_note"))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "RegionID"}},
			},
			wantPartPruned: 0,
		},
	}

	for _, workers := range []int{1, 4} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
				qOpts := QueryOptions{Workers: workers, NullSemantics: NullSemanticsSQL}
				rowCP, err := Compile(rowCol, mgr, tc.plan, qOpts)
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				want, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}
				colCP, err := Compile(colCol, mgr, tc.plan, qOpts)
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				got, err := colCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec col: %v", err)
				}
				if len(got.Rows) != len(want.Rows) {
					t.Fatalf("row count mismatch: got %d want %d", len(got.Rows), len(want.Rows))
				}
				for i := range want.Rows {
					for j := range want.Rows[i].Values {
						if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
							t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
						}
					}
				}
				if tc.wantPartPruned > 0 && got.Stats.PartsPruned < tc.wantPartPruned {
					t.Fatalf("expected PartsPruned >= %d via PREWHERE, got %+v", tc.wantPartPruned, got.Stats)
				}
			})
		}
	}

	// Verify MaxScanDocs is enforced even when PREWHERE prunes ALL parts.
	scanLimitCP, err := Compile(colCol, mgr, cases[4].plan, QueryOptions{
		Workers:       2,
		NullSemantics: NullSemanticsSQL,
		MaxScanDocs:   5000,
	})
	if err != nil {
		t.Fatalf("compile scanLimitCP: %v", err)
	}
	if _, err := scanLimitCP.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("MaxScanDocs=5000 with PREWHERE pruning all parts: got %v want ErrScanLimitExceeded", err)
	}

	// Mutate (delete) rows in the matching part to verify PREWHERE preserves
	// exact visibility bitmap semantics when mutations exist.
	for j := 9000; j < 9500; j += 5 {
		id := []byte(fmt.Sprintf("pw_%08d", 3*partRows+j))
		if err := rowCol.Delete(id); err != nil {
			t.Fatalf("row Delete: %v", err)
		}
		if err := colCol.Delete(id); err != nil {
			t.Fatalf("col Delete: %v", err)
		}
	}
	for _, workers := range []int{1, 4} {
		qOpts := QueryOptions{Workers: workers, NullSemantics: NullSemanticsSQL}
		rowCP, err := Compile(rowCol, mgr, cases[0].plan, qOpts)
		if err != nil {
			t.Fatalf("compile mutated row: %v", err)
		}
		want, err := rowCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec mutated row: %v", err)
		}
		colCP, err := Compile(colCol, mgr, cases[0].plan, qOpts)
		if err != nil {
			t.Fatalf("compile mutated col: %v", err)
		}
		got, err := colCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec mutated col: %v", err)
		}
		if len(got.Rows) != len(want.Rows) {
			t.Fatalf("mutated w%d row count mismatch: got %d want %d", workers, len(got.Rows), len(want.Rows))
		}
		for i := range want.Rows {
			for j := range want.Rows[i].Values {
				if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
					t.Fatalf("mutated w%d row %d col %d mismatch: got %v want %v", workers, i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
				}
			}
		}
		if got.Stats.PartsPruned < 7 {
			t.Fatalf("mutated w%d expected >=7 parts pruned by PREWHERE, got %+v", workers, got.Stats)
		}
	}
}

func openSelectivePreFilterBenchCollection(b *testing.B, parts, partRows int) (*collections.Collection, *collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_pw_distinct",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_pw_distinct")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("open collection: %v", err)
	}

	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			var counterID int64
			switch {
			case j == 0:
				counterID = 1
			case j == partRows-1:
				counterID = 10000
			case p == 0 && j >= 9000 && j < 11000:
				counterID = 62
			default:
				counterID = int64(100 + (idx % 5000))
			}
			phrase := fmt.Sprintf("search_phrase_%05d", idx%8000)
			title := fmt.Sprintf("website_title_long_payload_%05d", idx%12000)
			url := fmt.Sprintf("https://example.org/path/%05d/article?q=%d", idx%15000, idx%100)
			ids = append(ids, []byte(fmt.Sprintf("bpw_%08d", idx)))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"CounterID":%d,"RegionID":%d,"UserID":%d,"ResolutionWidth":%d,"SearchPhrase":%q,"Title":%q,"URL":%q}`,
				counterID, int64(idx%256), int64((idx/2)%50000+1), int64(1024+(idx%8)*128), phrase, title, url,
			)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			b.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func BenchmarkGroupByPairHash_SelectivePreFilter(b *testing.B) {
	// 12 parts x 32,768 rows = ~393K rows, CounterID=62 matches only 1 granule
	// in 1 of 12 parts while zone maps overlap [1..10000].
	col, mgr, cleanup := openSelectivePreFilterBenchCollection(b, 12, 32768)
	defer cleanup()

	plan := QueryPlan{
		Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "sum_w", Op: AggSum, Expr: Field("ResolutionWidth")},
				{Name: "min_t", Op: AggMin, Expr: Field("Title")},
				{Name: "min_u", Op: AggMin, Expr: Field("URL")},
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase"}},
		Limit:   10,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	res, err := cp.Execute(ctx)
	if err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	if len(res.Rows) == 0 || res.Stats.PartsPruned < 11 {
		b.Fatalf("unexpected warmup result rows=%d stats=%+v", len(res.Rows), res.Stats)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows want 10", len(res.Rows))
		}
	}
}

func BenchmarkGroupByIntCountDistinct_HighCardL2(b *testing.B) {
	col, mgr, cleanup := openDistinctBenchCollection(b, 1000000)
	defer cleanup()
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows want 10", len(res.Rows))
		}
	}
}

func BenchmarkGroupByDictCountDistinct_HighCardL2(b *testing.B) {
	col, mgr, cleanup := openDistinctBenchCollection(b, 1000000)
	defer cleanup()
	plan := QueryPlan{
		Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows want 10", len(res.Rows))
		}
	}
}

func TestDictCodeCache_PoolReuseBudgetAndWraparound(t *testing.T) {
	c := acquireDictCodeCache(512, 0)
	if c == nil || len(c.entries) != 512 || c.gen == 0 {
		t.Fatalf("unexpected initial dictCodeCache: %+v", c)
	}
	c.entries[7] = dictCodeCacheEntry{gen: c.gen, gid: 42, hash: 0xdeadbeef}
	c.entries[9] = dictCodeCacheEntry{gen: c.gen, gid: dictCodeRejected}
	releaseDictCodeCache(c)

	// Tight budget must not adopt a pooled buffer larger than budget.
	tight := acquireDictCodeCache(32, 1024)
	if tight == nil || int64(cap(tight.entries))*16 > 1024 {
		t.Fatalf("tight budget violated: tight=%+v", tight)
	}
	releaseDictCodeCache(tight)

	// Impossible budget returns nil cleanly.
	if impossible := acquireDictCodeCache(1024, 512); impossible != nil {
		t.Fatalf("expected nil when needLen*16 > maxBytes, got cap=%d", cap(impossible.entries))
	}

	// Unbounded caller reuses pooled buffer with bumped generation.
	reused := acquireDictCodeCache(256, 0)
	if reused == nil || len(reused.entries) != 256 {
		t.Fatalf("unexpected reused dictCodeCache: %+v", reused)
	}
	if reused.entries[7].gen == reused.gen || reused.entries[9].gen == reused.gen {
		t.Fatalf("stale entry visible after nextPart gen bump: gen=%d e7=%+v e9=%+v", reused.gen, reused.entries[7], reused.entries[9])
	}
	// Verify uint32 wraparound clears full backing capacity, not just needLen.
	reused.gen = math.MaxUint32
	full := reused.entries[:cap(reused.entries)]
	full[len(full)-1] = dictCodeCacheEntry{gen: 1, gid: 99, hash: 123}
	reused.nextPart(128)
	if reused.gen != 1 {
		t.Fatalf("expected gen=1 after wraparound, got %d", reused.gen)
	}
	fullAfter := reused.entries[:cap(reused.entries)]
	if fullAfter[len(fullAfter)-1].gen != 0 || fullAfter[len(fullAfter)-1].gid != 0 {
		t.Fatalf("tail entry not cleared on wraparound: %+v", fullAfter[len(fullAfter)-1])
	}
	releaseDictCodeCache(reused)
}

func TestPairHashDictLUTAndMultiPredPreFilterParity(t *testing.T) {
	ctx := context.Background()
	for _, nullable := range []bool{false, true} {
		name := "non_null"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			defer func() { _ = cleanupDB() }()
			mgr := collections.NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "q13q22_row",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("create row: %v", err)
			}
			nullStr := "false"
			if nullable {
				nullStr = "true"
			}
			colSpecJSON := fmt.Sprintf(`{
				"document_format": "json",
				"primary_layout": "row",
				"column_sidecars": {
					"profile_support": "benchmark-relaxed",
					"columns": [
						{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
						{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
						{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
						{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"}
					]
				}
			}`, nullStr, nullStr, nullStr, nullStr)
			var colOpts collections.CollectionOptions
			if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
				t.Fatalf("unmarshal colOpts: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "q13q22_col",
				Options: colOpts,
			}); err != nil {
				t.Fatalf("create col: %v", err)
			}
			rowCol, err := mgr.OpenCollection("q13q22_row")
			if err != nil {
				t.Fatalf("open row: %v", err)
			}
			colCol, err := mgr.OpenCollection("q13q22_col")
			if err != nil {
				t.Fatalf("open col: %v", err)
			}

			// 4 parts x 18,000 rows (>2 granules per part so ZeroCopyGranules
			// exercises multi-granule sameDictPart codeCache & filter cache reuse).
			const parts = 4
			const partRows = 18000
			for p := 0; p < parts; p++ {
				ids := make([][]byte, 0, partRows)
				docs := make([][]byte, 0, partRows)
				for j := 0; j < partRows; j++ {
					idx := p*partRows + j
					ids = append(ids, []byte(fmt.Sprintf("qd_%08d", idx)))

					var phraseJSON, titleJSON, urlJSON, userJSON string
					if nullable && idx%41 == 0 {
						phraseJSON = "null"
					} else if idx%5 != 0 {
						phraseJSON = `""`
					} else if idx%15 == 0 {
						phraseJSON = fmt.Sprintf(`"alpha_term_%03d"`, (idx/5)%250)
					} else {
						phraseJSON = fmt.Sprintf(`"beta_query_%03d"`, (idx/5)%350)
					}

					if nullable && idx%53 == 0 {
						titleJSON = "null"
					} else if idx%29 == 0 {
						titleJSON = fmt.Sprintf(`"Welcome to Google Search %03d"`, idx%60)
					} else {
						titleJSON = fmt.Sprintf(`"Regular Page Title %03d"`, idx%400)
					}

					if nullable && idx%61 == 0 {
						urlJSON = "null"
					} else if idx%87 == 0 {
						urlJSON = fmt.Sprintf(`"https://maps.google.com/place/%d"`, idx%100)
					} else {
						urlJSON = fmt.Sprintf(`"https://example.org/item/%04d"`, idx%500)
					}

					if nullable && idx%37 == 0 {
						userJSON = "null"
					} else {
						userJSON = fmt.Sprintf("%d", int64((idx/2)%1200+50))
					}

					docs = append(docs, []byte(fmt.Sprintf(
						`{"UserID":%s,"SearchPhrase":%s,"Title":%s,"URL":%s}`,
						userJSON, phraseJSON, titleJSON, urlJSON,
					)))
				}
				if _, err := rowCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("row InsertBatch %d: %v", p, err)
				}
				if _, err := colCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("col InsertBatch %d: %v", p, err)
				}
			}

			plans := []struct {
				name string
				plan QueryPlan
			}{
				{
					name: "q13_neq_empty",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "same_col_combined_lut_high_pass",
					plan: QueryPlan{
						Filter: Like(Field("SearchPhrase"), "%e%"),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "same_col_multi_pred_intersection",
					plan: QueryPlan{
						Filter: And(
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
							Like(Field("SearchPhrase"), "%alpha%"),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "same_col_combined_lut_with_siblings",
					plan: QueryPlan{
						Filter: Like(Field("SearchPhrase"), "%e%"),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "min_t", Op: AggMin, Expr: Field("Title")},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "q22_multi_dict_prefilter_reuse",
					plan: QueryPlan{
						Filter: And(
							And(
								Like(Field("Title"), "%Google%"),
								&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
							),
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "min_u", Op: AggMin, Expr: Field("URL")},
								{Name: "min_t", Op: AggMin, Expr: Field("Title")},
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "all_cols_filter_zerocopy_granules_cache",
					plan: QueryPlan{
						Filter: And(
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
							Gt(Field("UserID"), Lit(Int64Value(200))),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "unfiltered_zerocopy_granules_dict_cache",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
			}

			for _, workers := range []int{1, 4} {
				for _, tc := range plans {
					t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
						qOpts := QueryOptions{Workers: workers, NullSemantics: NullSemanticsSQL}
						rowCP, err := Compile(rowCol, mgr, tc.plan, qOpts)
						if err != nil {
							t.Fatalf("compile row: %v", err)
						}
						want, err := rowCP.Execute(ctx)
						if err != nil {
							t.Fatalf("exec row: %v", err)
						}
						colCP, err := Compile(colCol, mgr, tc.plan, qOpts)
						if err != nil {
							t.Fatalf("compile col: %v", err)
						}
						got, err := colCP.Execute(ctx)
						if err != nil {
							t.Fatalf("exec col: %v", err)
						}
						if len(got.Rows) != len(want.Rows) {
							t.Fatalf("row count mismatch: got %d want %d", len(got.Rows), len(want.Rows))
						}
						for i := range want.Rows {
							for j := range want.Rows[i].Values {
								if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
									t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
								}
							}
						}
					})
				}
			}

			// Mutate (delete) a slice of rows to exercise visibility-checked loops.
			for j := 1000; j < 2000; j += 5 {
				id := []byte(fmt.Sprintf("qd_%08d", j))
				if err := rowCol.Delete(id); err != nil {
					t.Fatalf("row Delete: %v", err)
				}
				if err := colCol.Delete(id); err != nil {
					t.Fatalf("col Delete: %v", err)
				}
			}
			for _, tc := range plans[:5] {
				qOpts := QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL}
				rowCP, err := Compile(rowCol, mgr, tc.plan, qOpts)
				if err != nil {
					t.Fatalf("compile mutated row %s: %v", tc.name, err)
				}
				want, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec mutated row %s: %v", tc.name, err)
				}
				colCP, err := Compile(colCol, mgr, tc.plan, qOpts)
				if err != nil {
					t.Fatalf("compile mutated col %s: %v", tc.name, err)
				}
				got, err := colCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec mutated col %s: %v", tc.name, err)
				}
				if len(got.Rows) != len(want.Rows) {
					t.Fatalf("mutated %s row count mismatch: got %d want %d", tc.name, len(got.Rows), len(want.Rows))
				}
				for i := range want.Rows {
					for j := range want.Rows[i].Values {
						if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
							t.Fatalf("mutated %s row %d col %d mismatch: got %v want %v", tc.name, i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
						}
					}
				}
			}
		})
	}
}

func openQ13Q22BenchCollection(b *testing.B, parts, partRows int) (*collections.Collection, *collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_q13_q22",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_q13_q22")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("open collection: %v", err)
	}

	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			phrase := ""
			if j%5 == 0 {
				// Mix Zipf-hot phrases and high-cardinality tail (~12K unique/part).
				if j%25 == 0 {
					phrase = fmt.Sprintf("hot_phrase_%03d", (j/25)%200)
				} else {
					phrase = fmt.Sprintf("search_phrase_%05d", (idx/5)%24000)
				}
			}
			title := fmt.Sprintf("regular_website_title_%05d", idx%16000)
			if j%250 == 0 {
				title = fmt.Sprintf("Google Search Results Page %04d", (idx/250)%1500)
			}
			url := fmt.Sprintf("https://example.org/p/%05d/article?k=%d", idx%20000, idx%100)
			if j%1000 == 0 {
				url = fmt.Sprintf("https://maps.google.com/view/%d", idx%500)
			}
			userID := int64((idx/2)%100000 + 1)
			ids = append(ids, []byte(fmt.Sprintf("bq_%08d", idx)))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"UserID":%d,"SearchPhrase":%q,"Title":%q,"URL":%q}`,
				userID, phrase, title, url,
			)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			b.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func BenchmarkPairHashDict(b *testing.B) {
	col, mgr, cleanup := openQ13Q22BenchCollection(b, 16, 65536)
	defer cleanup()
	ctx := context.Background()

	b.Run("Q13_NeqEmpty", func(b *testing.B) {
		plan := QueryPlan{
			Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
			},
			OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase"}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup Execute: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("got %d rows want 10", len(res.Rows))
			}
		}
	})

	b.Run("Unfiltered", func(b *testing.B) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
			},
			OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase"}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup Execute: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("got %d rows want 10", len(res.Rows))
			}
		}
	})

	b.Run("SameColLUT_Like", func(b *testing.B) {
		plan := QueryPlan{
			Filter: Like(Field("SearchPhrase"), "%phrase%"),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
			},
			OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase"}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup Execute: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("got %d rows want 10", len(res.Rows))
			}
		}
	})

	b.Run("Q22_MultiDictPreFilter", func(b *testing.B) {
		plan := QueryPlan{
			Filter: And(
				And(
					Like(Field("Title"), "%Google%"),
					&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
				),
				Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				Aggs: []AggSpec{
					{Name: "min_u", Op: AggMin, Expr: Field("URL")},
					{Name: "min_t", Op: AggMin, Expr: Field("Title")},
					{Name: "c", Op: AggCountStar},
					{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "SearchPhrase"}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup Execute: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) == 0 {
				b.Fatalf("expected non-empty Q22 results")
			}
		}
	})
}
