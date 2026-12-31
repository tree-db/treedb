package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildWave2TopNBenchAndTestFixture(
	tb testing.TB,
	numParts int,
	rowsPerPart int,
	uniqueDictPerPart int,
	withRowStore bool,
) (*w14TopNFixture, func()) {
	tb.Helper()
	fx := buildW14TopNFixture(tb, numParts, rowsPerPart, uniqueDictPerPart, withRowStore, false)
	return fx, fx.cleanup
}

// buildWave2Q25DedicatedFixture creates a realistic Q25/Q24 fixture with:
//   - DictSorted string `event_time` (ISO timestamps + non-ASCII + ties)
//   - High-cardinality `search_phrase` with ~60% empty strings "" and non-ASCII UTF-8
//   - Nullable `opt_time` and `opt_phrase` (NULL, empty, non-empty)
//   - `tenant` column for RLS testing and `seq` for deterministic tie breaking
func buildWave2Q25DedicatedFixture(
	tb testing.TB,
	numParts int,
	rowsPerPart int,
	uniquePhrases int,
	withRowStore bool,
) (mgr *collections.CollectionManager, rowCol, colCol *collections.Collection, cleanup func()) {
	tb.Helper()
	d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() { _ = closeDB() }
	mgr = collections.NewCollectionManager(d)

	cols := []collections.ColumnStoreColumn{
		{Name: "event_time", Path: "event_time", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_time", Path: "opt_time", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "search_phrase", Path: "search_phrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_phrase", Path: "opt_phrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "seq", Path: "seq", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "tenant", Path: "tenant", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}

	if withRowStore {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w2_q25_row"}); err != nil {
			done()
			tb.Fatalf("CreateCollection row: %v", err)
		}
		rowCol, err = mgr.OpenCollection("w2_q25_row")
		if err != nil {
			done()
			tb.Fatalf("OpenCollection row: %v", err)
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
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w2_q25_col", Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err = mgr.OpenCollection("w2_q25_col")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection col: %v", err)
	}

	if uniquePhrases < 32 {
		uniquePhrases = 32
	}
	globalSeq := int64(0)
	for p := 0; p < numParts; p++ {
		phrases := make([]string, uniquePhrases)
		for u := 0; u < uniquePhrases; u++ {
			switch u % 5 {
			case 0:
				phrases[u] = fmt.Sprintf("запрос_поиска_%02d_%05d", p, u) // UTF-8 Cyrillic
			case 1:
				phrases[u] = fmt.Sprintf("café_résumé_%02d_%05d", p, u) // UTF-8 Latin accents
			default:
				phrases[u] = fmt.Sprintf("search_phrase_p%02d_u%06d_payload", p, u)
			}
		}

		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			globalSeq++
			// Overlapping part ranges so every part overlaps the global Top-K
			// window at least in its earliest/latest granule, while most rows
			// in later parts are strictly worse than the cutoff.
			var tsSec int64
			switch {
			case p == 0 && i < 64:
				tsSec = 100 + int64(i/2) // intentional ties (pairs share timestamp)
			case i < 16:
				// Every part has a few rows near the global Top-K cutoff so
				// part-level zone pruning cannot drop parts 1..N-1 outright
				// (matching real ClickBench overlapping time-range parts),
				// while granules 1..G-1 of each part are far past the cutoff.
				tsSec = 105 + int64(i) + int64(p)
			default:
				tsSec = 5000 + int64(p)*1000 + int64(i%4096)
			}
			// Format ISO-like string timestamp that sorts lexicographically.
			hh := (tsSec / 3600) % 24
			mm := (tsSec / 60) % 60
			ss := tsSec % 60
			dd := 1 + (tsSec / 86400)
			evTime := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", dd, hh, mm, ss)
			if i%701 == 0 {
				// Include occasional non-ASCII timestamp values to verify UTF-8 byte order.
				evTime = fmt.Sprintf("2013-07-%02d %02d:%02d:%02d_é", dd, hh, mm, ss)
			}

			phrase := ""
			if i%5 == 0 || i%7 == 0 {
				phrase = phrases[(i*37+p*13)%uniquePhrases]
			}
			tenant := fmt.Sprintf("tenant_%d", 1+(i%3))

			docMap := map[string]any{
				"event_time":    evTime,
				"search_phrase": phrase,
				"seq":           globalSeq,
				"tenant":        tenant,
				"payload":       fmt.Sprintf("pay_%d_%d", p, i),
			}
			// Nullable opt_time: ~10% NULL, ~5% missing.
			switch i % 20 {
			case 0, 1:
				docMap["opt_time"] = nil
			case 2:
				// omit (missing)
			default:
				docMap["opt_time"] = evTime
			}
			// Nullable opt_phrase: ~10% NULL, ~5% missing, ~40% empty, rest non-empty.
			switch i % 20 {
			case 3, 4:
				docMap["opt_phrase"] = nil
			case 5:
				// omit (missing)
			default:
				docMap["opt_phrase"] = phrase
			}

			raw, err := json.Marshal(docMap)
			if err != nil {
				done()
				tb.Fatalf("marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%02d_r%06d", p, i))
			docs[i] = raw
		}

		if rowCol != nil {
			if _, err := rowCol.InsertBatch(ids, docs); err != nil {
				done()
				tb.Fatalf("rowCol.InsertBatch: %v", err)
			}
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			done()
			tb.Fatalf("colCol.InsertBatch part %d: %v", p, err)
		}
	}
	return mgr, rowCol, colCol, done
}

func TestWave2_Q25_EmptyOnlyTwoPhasePlanAndParity(t *testing.T) {
	mgr, rowCol, colCol, cleanup := buildWave2Q25DedicatedFixture(t, 6, 2048, 512, true)
	defer cleanup()

	ctx := context.Background()
	baseOpts := QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
	}

	// Verify Q25 exact shape: SELECT search_phrase FROM hits WHERE search_phrase <> '' ORDER BY event_time LIMIT 10
	// activates 2-phase columnar late Top-N even though len(phase1SlotSet) == len(cp.columnarFields) == 2.
	q25Plan := QueryPlan{
		Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
		OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
		Limit:       10,
		PostProject: w14Proj("search_phrase"),
	}
	lateTopNWave2Disable.Store(false)
	cpQ25, err := Compile(colCol, mgr, q25Plan, baseOpts)
	if err != nil {
		t.Fatalf("Compile Q25: %v", err)
	}
	if cpQ25.colTopN == nil {
		t.Fatalf("expected Q25 to plan 2-phase columnar late Top-N (colTopN != nil), explain=%+v", cpQ25.explain)
	}
	if len(cpQ25.colTopN.phase1Cols) != 2 || len(cpQ25.colTopN.phase2Cols) != 1 || cpQ25.colTopN.phase2Cols[0] != "search_phrase" {
		t.Fatalf("unexpected Q25 Late Top-N plan: phase1=%v phase2=%v", cpQ25.colTopN.phase1Cols, cpQ25.colTopN.phase2Cols)
	}

	// Verify toggling lateTopNWave2Disable reverts Q25 planning to non-colTopN (pre-Wave2 baseline).
	lateTopNWave2Disable.Store(true)
	cpQ25Base, err := Compile(colCol, mgr, q25Plan, baseOpts)
	lateTopNWave2Disable.Store(false)
	if err != nil {
		t.Fatalf("Compile Q25 baseline: %v", err)
	}
	if cpQ25Base.colTopN != nil {
		t.Fatalf("expected Q25 with lateTopNWave2Disable=true to NOT plan colTopN")
	}

	// Parity matrix across Q25 & Q24 shapes: ASC/DESC, NULLS FIRST/LAST, OFFSET,
	// ties, empty vs non-empty, nullable filter/sort cols, non-ASCII UTF-8,
	// maxScan, RLS, and DocID tie-break fallback.
	cases := []struct {
		name string
		plan QueryPlan
		opts QueryOptions
	}{
		{
			name: "Q25_exact_ASC_limit10",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: w14Proj("search_phrase", "event_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_exact_2col_ASC_limit10_ties",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:       10,
				PostProject: w14Proj("search_phrase"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_exact_2col_DESC_limit10",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: true}},
				Limit:       10,
				PostProject: w14Proj("search_phrase"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_2col_eq_empty_ASC_offset5_limit10",
			plan: QueryPlan{
				Filter:      Eq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
				Offset:      5,
				Limit:       10,
				PostProject: w14Proj("search_phrase"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_nullable_opt_time_ASC_NULLS_FIRST",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: false, NullsLast: false}, {Field: "seq", Desc: false}},
				Limit:       15,
				PostProject: w14Proj("search_phrase", "opt_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_nullable_opt_time_ASC_NULLS_LAST",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: false, NullsLast: true}, {Field: "seq", Desc: false}},
				Limit:       15,
				PostProject: w14Proj("search_phrase", "opt_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_nullable_opt_time_DESC_NULLS_FIRST",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: true, NullsLast: false}, {Field: "seq", Desc: false}},
				Limit:       15,
				PostProject: w14Proj("search_phrase", "opt_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_nullable_opt_time_DESC_NULLS_LAST",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: true, NullsLast: true}, {Field: "seq", Desc: false}},
				Limit:       15,
				PostProject: w14Proj("search_phrase", "opt_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_nullable_opt_phrase_neq_empty",
			plan: QueryPlan{
				Filter:      Neq(Field("opt_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Offset:      3,
				Limit:       12,
				PostProject: w14Proj("opt_phrase", "event_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_nullable_opt_phrase_eq_empty",
			plan: QueryPlan{
				Filter:      Eq(Field("opt_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: true}, {Field: "seq", Desc: false}},
				Offset:      3,
				Limit:       12,
				PostProject: w14Proj("opt_phrase", "event_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_with_int_pred_and_offset",
			plan: QueryPlan{
				Filter:      And(Neq(Field("search_phrase"), Lit(StringValue(""))), Gte(Field("seq"), Lit(Int64Value(10)))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Offset:      7,
				Limit:       10,
				PostProject: w14Proj("search_phrase", "event_time", "seq"),
			},
			opts: baseOpts,
		},
		{
			name: "Q25_with_maxScan_budget",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: w14Proj("search_phrase", "event_time", "seq"),
			},
			opts: QueryOptions{
				OmitRowID:                true,
				SkipOrderByDocIDTieBreak: true,
				NullSemantics:            NullSemanticsSQL,
				Workers:                  4,
				MaxScanDocs:              100000,
			},
		},
		{
			name: "Q25_doc_semantics_fallback",
			plan: QueryPlan{
				Filter:      Neq(Field("opt_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: w14Proj("opt_phrase", "event_time", "seq"),
			},
			opts: QueryOptions{
				OmitRowID:                true,
				SkipOrderByDocIDTieBreak: true,
				NullSemantics:            NullSemanticsMongo,
				Workers:                  4,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rowCP, err := Compile(rowCol, mgr, tc.plan, tc.opts)
			if err != nil {
				t.Fatalf("Compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute row: %v", err)
			}

			lateTopNWave2Disable.Store(false)
			colCP, err := Compile(colCol, mgr, tc.plan, tc.opts)
			if err != nil {
				t.Fatalf("Compile col wave2: %v", err)
			}
			gotWave2, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute col wave2: %v", err)
			}

			lateTopNWave2Disable.Store(true)
			baseCP, err := Compile(colCol, mgr, tc.plan, tc.opts)
			if err != nil {
				lateTopNWave2Disable.Store(false)
				t.Fatalf("Compile col baseline: %v", err)
			}
			gotBase, err := baseCP.Execute(ctx)
			lateTopNWave2Disable.Store(false)
			if err != nil {
				t.Fatalf("Execute col baseline: %v", err)
			}

			// For the 2-column Q25 queries without secondary `seq` tie-breaker,
			// tied event_time values may order arbitrarily across engines; verify
			// row counts, predicate satisfaction, AND exact page membership
			// against the row-store reference (strictly verifying every non-tied
			// row and allowing swaps only within the boundary tie group).
			hasSeq := len(tc.plan.OrderBy) > 1
			if hasSeq {
				w14AssertRowsEqualSem(t, tc.name+"/wave2_vs_row", gotWave2.Rows, want.Rows, tc.opts.NullSemantics, true, false)
				w14AssertRowsEqualSem(t, tc.name+"/wave2_vs_base", gotWave2.Rows, gotBase.Rows, tc.opts.NullSemantics, true, false)
			} else {
				if len(gotWave2.Rows) != len(want.Rows) || len(gotWave2.Rows) != len(gotBase.Rows) {
					t.Fatalf("%s: row counts wave2=%d base=%d row=%d", tc.name, len(gotWave2.Rows), len(gotBase.Rows), len(want.Rows))
				}
				// Execute an auxiliary reference query on rowCol with (event_time, search_phrase)
				// and the same filter/order/offset/limit (plus boundary window) to verify that
				// every winning search_phrase in gotWave2 comes from the exact winning event_time
				// slice (so wrong sort direction or ignored OFFSET always fails).
				refPlan := tc.plan
				refPlan.PostProject = w14Proj("search_phrase", "event_time")
				refPlan.Offset = 0
				refPlan.Limit = 0 // full sorted qualifying set on rowCol
				refCP, err := Compile(rowCol, mgr, refPlan, tc.opts)
				if err != nil {
					t.Fatalf("%s: compile ref: %v", tc.name, err)
				}
				refRes, err := refCP.Execute(ctx)
				if err != nil {
					t.Fatalf("%s: execute ref: %v", tc.name, err)
				}
				off := tc.plan.Offset
				lim := tc.plan.Limit
				end := min(off+lim, len(refRes.Rows))
				wantSlice := refRes.Rows[min(off, len(refRes.Rows)):end]
				if len(gotWave2.Rows) != len(wantSlice) {
					t.Fatalf("%s: got %d rows want %d", tc.name, len(gotWave2.Rows), len(wantSlice))
				}
				if len(wantSlice) > 0 {
					// Determine the inclusive timestamp range [firstTS, lastTS] of the winning
					// page and build the multiset of all qualifying search_phrase values whose
					// event_time falls inside that page's timestamp range (exact for interior
					// timestamps and tie-safe at page boundaries).
					firstTS := wantSlice[0].Values[1].AsStringUnsafe()
					lastTS := wantSlice[len(wantSlice)-1].Values[1].AsStringUnsafe()
					desc := tc.plan.OrderBy[0].Desc
					tsInWindow := func(ts string) bool {
						if desc {
							return ts <= firstTS && ts >= lastTS
						}
						return ts >= firstTS && ts <= lastTS
					}
					strictlyInterior := func(ts string) bool {
						if desc {
							return ts < firstTS && ts > lastTS
						}
						return ts > firstTS && ts < lastTS
					}
					allowed := make(map[string]int, len(wantSlice)*2)
					requiredInterior := make(map[string]int, len(wantSlice))
					for _, rr := range refRes.Rows {
						ts := rr.Values[1].AsStringUnsafe()
						sp := rr.Values[0].AsStringUnsafe()
						if tsInWindow(ts) {
							allowed[sp]++
						}
						if strictlyInterior(ts) {
							requiredInterior[sp]++
						}
					}
					gotCounts := make(map[string]int, len(gotWave2.Rows))
					for i, r := range gotWave2.Rows {
						sp := r.Values[0].AsStringUnsafe()
						gotCounts[sp]++
						if gotCounts[sp] > allowed[sp] {
							t.Fatalf("%s row %d: search_phrase %q (count=%d) exceeds allowed count=%d in winning event_time page [%q..%q]",
								tc.name, i, sp, gotCounts[sp], allowed[sp], firstTS, lastTS)
						}
					}
					for sp, req := range requiredInterior {
						if gotCounts[sp] < req {
							t.Fatalf("%s: missing strictly-interior winning search_phrase %q: got=%d want>=%d",
								tc.name, sp, gotCounts[sp], req)
						}
					}
				}
			}
		})
	}
}

func TestWave2_Q25_RLSParity(t *testing.T) {
	mgr, rowCol, colCol, cleanup := buildWave2Q25DedicatedFixture(t, 4, 1024, 256, true)
	defer cleanup()

	policy := collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant",
	}
	rowCol.SetRLSPolicy(policy)
	colCol.SetRLSPolicy(policy)

	ctx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant_2"})
	opts := QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
	}
	plan := QueryPlan{
		Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
		OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
		Limit:       12,
		PostProject: w14Proj("search_phrase", "event_time", "seq"),
	}

	rowCP, err := Compile(rowCol, mgr, plan, opts)
	if err != nil {
		t.Fatalf("Compile row RLS: %v", err)
	}
	want, err := rowCP.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute row RLS: %v", err)
	}

	lateTopNWave2Disable.Store(false)
	colCP, err := Compile(colCol, mgr, plan, opts)
	if err != nil {
		t.Fatalf("Compile col RLS: %v", err)
	}
	got, err := colCP.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute col RLS: %v", err)
	}
	w14AssertRowsEqual(t, "Q25_RLS_wave2_vs_row", got.Rows, want.Rows)
}

func TestWave2_Q25_MaxScanLimitExceeded(t *testing.T) {
	mgr, _, colCol, cleanup := buildWave2Q25DedicatedFixture(t, 4, 512, 128, false)
	defer cleanup()

	plan := QueryPlan{
		Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
		OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
		Limit:       10,
		PostProject: w14Proj("search_phrase"),
	}
	cp, err := Compile(colCol, mgr, plan, QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		MaxScanDocs:              10,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	_, err = cp.Execute(context.Background())
	if !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
	}
}

func TestWave2_SortedDictCutoffCode_ParityAndUnsortedFallback(t *testing.T) {
	// Test both U32 and I64 code paths, sorted and unsorted flat dicts,
	// ASC/DESC, NULLS FIRST/LAST, visible mask, nullable valid/missing,
	// out-of-range codes, empty strings, and non-ASCII UTF-8.
	sortedEntries := []string{"", "2013-07-01 00:00:00", "2013-07-02 00:00:00", "2013-07-02 00:00:00_é", "2013-07-10 12:34:56", "zzz_я"}
	unsortedEntries := []string{"2013-07-10 12:34:56", "", "zzz_я", "2013-07-01 00:00:00", "2013-07-02 00:00:00_é", "2013-07-02 00:00:00"}

	buildFlat := func(entries []string, sorted bool, useU32 bool, codes []int64, valid, missing []bool) collections.ProjectedColumnSlice {
		offs := make([]uint32, len(entries)+1)
		var arena []byte
		for i, s := range entries {
			offs[i] = uint32(len(arena))
			arena = append(arena, s...)
		}
		offs[len(entries)] = uint32(len(arena))
		col := collections.ProjectedColumnSlice{
			Kind:        collections.ProjectedColumnString,
			DictArena:   arena,
			DictOffsets: offs,
			DictSorted:  sorted,
			Valid:       valid,
			Missing:     missing,
		}
		if useU32 {
			u := make([]uint32, len(codes))
			for i, c := range codes {
				u[i] = uint32(c)
			}
			col.DictCodesU32 = u
		} else {
			col.DictCodes = codes
		}
		return col
	}

	codes := []int64{0, 1, 2, 3, 4, 5, 2, 0, 5, 99, 1, 4}
	valid := []bool{true, true, false, true, true, true, true, true, true, true, true, true}
	missing := []bool{false, false, false, false, false, true, false, false, false, false, false, false}
	vis := []bool{true, false, true, true, true, true, true, true, false, true, true, true}

	cutoffs := []string{"", "2013-07-00", "2013-07-01 00:00:00", "2013-07-02 00:00:00", "2013-07-02 00:00:00_é", "2013-07-05", "zzz_я", "zzzz"}

	for _, desc := range []bool{false, true} {
		for _, nullsLast := range []bool{false, true} {
			for _, nullable := range []bool{false, true} {
				for _, withVis := range []bool{false, true} {
					for _, useU32 := range []bool{false, true} {
						var v, m, vs []bool
						if nullable {
							v, m = valid, missing
						}
						if withVis {
							vs = vis
						}
						colSorted := buildFlat(sortedEntries, true, useU32, codes, v, m)
						colUnsorted := buildFlat(unsortedEntries, false, useU32, codes, v, m)
						if isValidSortedFlatDict(&colUnsorted, len(unsortedEntries)) {
							t.Fatalf("unsorted dict unexpectedly flagged as sorted")
						}
						if !isValidSortedFlatDict(&colSorted, len(sortedEntries)) {
							t.Fatalf("sorted dict not recognized as valid sorted flat dict")
						}

						for _, cutoff := range cutoffs {
							hasFirst := len(cutoff) > 0
							var first byte
							if hasFirst {
								first = cutoff[0]
							}
							cutoffCode := sortedDictCutoffCode(colSorted.DictArena, colSorted.DictOffsets, len(sortedEntries), cutoff, desc)

							var want, got []int
							var wantFull, gotFull bool
							if useU32 {
								want, wantFull = topKOrderFirstFilterDictCodes(
									colSorted.DictCodesU32, &colSorted, vs, nullable, nil, nil,
									int64(len(sortedEntries)), cutoff, first, hasFirst, desc, nullsLast,
									nil, 64,
								)
								got, gotFull = topKOrderFirstFilterSortedDictCodes(
									colSorted.DictCodesU32, &colSorted, vs, nullable, nil, nil,
									int64(len(sortedEntries)), cutoffCode, desc, nullsLast,
									nil, 64,
								)
							} else {
								want, wantFull = topKOrderFirstFilterDictCodes(
									colSorted.DictCodes, &colSorted, vs, nullable, nil, nil,
									int64(len(sortedEntries)), cutoff, first, hasFirst, desc, nullsLast,
									nil, 64,
								)
								got, gotFull = topKOrderFirstFilterSortedDictCodes(
									colSorted.DictCodes, &colSorted, vs, nullable, nil, nil,
									int64(len(sortedEntries)), cutoffCode, desc, nullsLast,
									nil, 64,
								)
							}
							if gotFull != wantFull || !slices.Equal(got, want) {
								t.Fatalf("desc=%v nullsLast=%v nullable=%v vis=%v u32=%v cutoff=%q cutoffCode=%d: got=(%v,%v) want=(%v,%v)",
									desc, nullsLast, nullable, withVis, useU32, cutoff, cutoffCode, got, gotFull, want, wantFull)
							}
						}
					}
				}
			}
		}
	}
}

func TestWave2_HeapReuseAndMemoPoolSafety(t *testing.T) {
	// Stress cloneValueOwnedReuse across string growth, shrink, empty, and non-string kinds.
	prev := CloneValueOwned(StringValue("2013-07-15 12:00:00"))
	origPtr := &prev.Bytes[0]
	next := cloneValueOwnedReuse(prev, StringValue("2013-07-14 11:00:00"))
	if next.AsStringUnsafe() != "2013-07-14 11:00:00" {
		t.Fatalf("got %q want %q", next.AsStringUnsafe(), "2013-07-14 11:00:00")
	}
	if &next.Bytes[0] != origPtr {
		t.Fatalf("expected in-place backing buffer reuse for equal-length string")
	}
	// Oversized previous buffer should not be retained forever when replaced by tiny string.
	huge := CloneValueOwned(StringValue(string(make([]byte, 4096))))
	tiny := cloneValueOwnedReuse(huge, StringValue("abc"))
	if tiny.AsStringUnsafe() != "abc" || cap(tiny.Bytes) > 256 {
		t.Fatalf("expected oversized buffer release, got str=%q cap=%d", tiny.AsStringUnsafe(), cap(tiny.Bytes))
	}
	// Accounting must charge full retained capacity whenever reuse occurs.
	reusedPrev := CloneValueOwned(StringValue(string(make([]byte, 200))))
	if got := cloneValueOwnedReuseApproxBytes(reusedPrev, StringValue("x")); got != valueElemSize+int64(cap(reusedPrev.Bytes)) {
		t.Fatalf("expected reused capacity accounting=%d, got %d", valueElemSize+int64(cap(reusedPrev.Bytes)), got)
	}
	if got := cloneValueOwnedReuseApproxBytes(huge, StringValue("abc")); got != valueElemSize+3 {
		t.Fatalf("expected non-reused exact length accounting=%d, got %d", valueElemSize+3, got)
	}
	// Empty replacement returns empty Value without stale bytes.
	emp := cloneValueOwnedReuse(next, StringValue(""))
	if emp.Kind != KindString || len(emp.Bytes) != 0 {
		t.Fatalf("expected empty string value, got %+v", emp)
	}

	// Verify compactWinnerEntry reclaims slack capacity before Phase-2 budgeting.
	slackEntry := colLateTopNEntry{
		id:    make([]byte, 4, 128),
		keys:  []Value{cloneValueOwnedReuse(reusedPrev, StringValue("x"))},
		bytes: 9999,
	}
	copy(slackEntry.id, "id01")
	compactWinnerEntry(&slackEntry)
	if len(slackEntry.id) != 4 || cap(slackEntry.id) > 16 || string(slackEntry.id) != "id01" {
		t.Fatalf("expected compacted id len=4 cap<=16, got len=%d cap=%d val=%q", len(slackEntry.id), cap(slackEntry.id), slackEntry.id)
	}
	if len(slackEntry.keys[0].Bytes) != 1 || cap(slackEntry.keys[0].Bytes) > 16 || slackEntry.keys[0].AsStringUnsafe() != "x" {
		t.Fatalf("expected compacted key len=1 cap<=16, got len=%d cap=%d val=%q", len(slackEntry.keys[0].Bytes), cap(slackEntry.keys[0].Bytes), slackEntry.keys[0].AsStringUnsafe())
	}
	wantCompactBytes := int64(64) + valueElemSize + ValueApproxBytes(slackEntry.keys[0]) + 4
	if slackEntry.bytes != wantCompactBytes {
		t.Fatalf("compacted entry bytes=%d want %d", slackEntry.bytes, wantCompactBytes)
	}

	// Verify pooled memo release clears entries and avoids cross-use leakage.
	var memo topKLazyDictPredMemo
	batch := &collections.ProjectedColumnBatch{
		PartIdx:    1,
		Generation: 10,
		PartID:     20,
		Rows:       2,
	}
	col := &collections.ProjectedColumnSlice{
		Kind:        collections.ProjectedColumnString,
		DictArena:   []byte("alphabeta"),
		DictOffsets: []uint32{0, 5, 9},
		DictCodes:   []int64{0, 1},
	}
	pred := &columnarFastPred{kind: colPredDictEq, strVal: []byte("alpha")}
	if !memo.eval(batch, col, pred, 0, 2) || memo.eval(batch, col, pred, 1, 2) {
		t.Fatalf("unexpected memo eval result")
	}
	if memo.buf == nil {
		t.Fatalf("expected memo to draw buffer from sync.Pool")
	}
	memo.release()
	if memo.buf != nil || memo.entries != nil || memo.stamp != 0 {
		t.Fatalf("expected memo.release() to clear state")
	}
}

func TestWave2_Q24_DictSortedLikeTopNParity(t *testing.T) {
	// Q24 shape: SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10
	// with DictSorted EventTime (string) and high-cardinality URL dict.
	fx, cleanup := buildWave2TopNBenchAndTestFixture(t, 6, 4096, 2500, true)
	defer cleanup()

	ctx := context.Background()
	proj := w14Proj("event_time", "url", "search_phrase", "seq", "payload")
	opts := QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
	}

	for _, desc := range []bool{false, true} {
		name := "ASC"
		if desc {
			name = "DESC"
		}
		t.Run("Q24_DictSorted_"+name, func(t *testing.T) {
			plan := QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: desc}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: proj,
			}
			rowCP, err := Compile(fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute row: %v", err)
			}

			lateTopNWave2Disable.Store(false)
			colCP, err := Compile(fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile col: %v", err)
			}
			got, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute col wave2: %v", err)
			}
			w14AssertRowsEqual(t, "Q24_"+name+"_wave2_vs_row", got.Rows, want.Rows)

			lateTopNWave2Disable.Store(true)
			gotBase, err := colCP.Execute(ctx)
			lateTopNWave2Disable.Store(false)
			if err != nil {
				t.Fatalf("Execute col base: %v", err)
			}
			w14AssertRowsEqual(t, "Q24_"+name+"_wave2_vs_base", got.Rows, gotBase.Rows)
		})
	}
}

func TestWave2_Q24_ExpensiveLikeWithNullPredicatesParity(t *testing.T) {
	// Verify conjunctions mixing an expensive substring LIKE with IS NULL / IS NOT NULL
	// on both integer and string columns never misroute null predicates into the
	// integer-only order-first path and match row-store results exactly.
	fx, cleanup := buildWave2TopNBenchAndTestFixture(t, 4, 4096, 2500, true)
	defer cleanup()

	ctx := context.Background()
	proj := w14Proj("event_time", "url", "opt_ts", "opt_phrase", "seq", "payload")
	opts := QueryOptions{
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
	}

	cases := []struct {
		name   string
		filter *Expr
	}{
		{
			name:   "like_and_int_is_null",
			filter: And(Like(Field("url"), "%google%"), IsNull(Field("opt_ts"))),
		},
		{
			name:   "like_and_int_is_not_null",
			filter: And(Like(Field("url"), "%google%"), IsNotNull(Field("opt_ts"))),
		},
		{
			name:   "like_and_str_is_null",
			filter: And(Like(Field("url"), "%google%"), IsNull(Field("opt_phrase"))),
		},
		{
			name:   "like_and_str_is_not_null",
			filter: And(Like(Field("url"), "%google%"), IsNotNull(Field("opt_phrase"))),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := QueryPlan{
				Filter:      tc.filter,
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}, {Field: "seq", Desc: false}},
				Limit:       10,
				PostProject: proj,
			}
			rowCP, err := Compile(fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute row: %v", err)
			}

			colCP, err := Compile(fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile col: %v", err)
			}
			got, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute col: %v", err)
			}
			w14AssertRowsEqual(t, tc.name, got.Rows, want.Rows)
		})
	}
}

func BenchmarkLateTopN_Q24_Q25_DictSortedAndAlloc_AB(b *testing.B) {
	ctx := context.Background()

	b.Run("Q25_EmptyOnly_TwoPhase", func(b *testing.B) {
		// Use a large search_phrase dictionary (12,000 distinct 60B phrases per
		// part across 16 parts, 16,384 rows/part) where all parts have
		// overlapping event_time ranges so baseline must decode all 16 full
		// search_phrase dictionaries while Wave-2 uses ProjectedDictEmptyOnly
		// in Phase 1 (0 search_phrase dictionary decodes across all 16 parts)
		// and fetches only the winning 10 rows in Phase 2.
		mgr, _, colCol, cleanup := buildWave2Q25DedicatedFixture(b, 16, 16384, 12000, false)
		defer cleanup()

		plan := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:       10,
			PostProject: w14Proj("search_phrase"),
		}
		opts := QueryOptions{
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
			NullSemantics:            NullSemanticsSQL,
			Workers:                  4,
		}

		// Warm benchmark: block cache warm, measuring steady-state hot query cost.
		for _, mode := range []struct {
			name    string
			disable bool
		}{
			{name: "BEFORE_baseline", disable: true},
			{name: "AFTER_wave2", disable: false},
		} {
			b.Run(mode.name, func(b *testing.B) {
				lateTopNWave2Disable.Store(mode.disable)
				defer lateTopNWave2Disable.Store(false)

				cp, err := Compile(colCol, mgr, plan, opts)
				if err != nil {
					b.Fatalf("Compile: %v", err)
				}
				if res, err := cp.Execute(ctx); err != nil || len(res.Rows) != 10 {
					b.Fatalf("warmup err=%v rows=%d", err, len(res.Rows))
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil || len(res.Rows) != 10 {
						b.Fatalf("Execute err=%v rows=%d", err, len(res.Rows))
					}
				}
			})
		}
	})

	b.Run("Q24_DictSorted_LikeTopN", func(b *testing.B) {
		fx, cleanup := buildWave2TopNBenchAndTestFixture(b, 12, 8192, 4096, false)
		defer cleanup()

		plan := QueryPlan{
			Filter:      Like(Field("url"), "%google%"),
			OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:       10,
			PostProject: w14Proj("event_time", "url", "referer", "search_phrase", "payload"),
		}
		opts := QueryOptions{
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
			NullSemantics:            NullSemanticsSQL,
			Workers:                  8,
		}

		for _, mode := range []struct {
			name    string
			disable bool
		}{
			{name: "BEFORE_baseline", disable: true},
			{name: "AFTER_wave2", disable: false},
		} {
			b.Run(mode.name, func(b *testing.B) {
				lateTopNWave2Disable.Store(mode.disable)
				defer lateTopNWave2Disable.Store(false)

				cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
				if err != nil {
					b.Fatalf("Compile: %v", err)
				}
				if res, err := cp.Execute(ctx); err != nil || len(res.Rows) != 10 {
					b.Fatalf("warmup err=%v rows=%d", err, len(res.Rows))
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil || len(res.Rows) != 10 {
						b.Fatalf("Execute err=%v rows=%d", err, len(res.Rows))
					}
				}
			})
		}
	})

	b.Run("Q24_DictSorted_HighWorkers_AllocSweep", func(b *testing.B) {
		fx, cleanup := buildWave2TopNBenchAndTestFixture(b, 8, 8192, 4096, false)
		defer cleanup()

		plan := QueryPlan{
			Filter:      Like(Field("url"), "%google%"),
			OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:       10,
			PostProject: w14Proj("event_time", "url", "search_phrase", "payload"),
		}
		opts := QueryOptions{
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
			NullSemantics:            NullSemanticsSQL,
			Workers:                  64,
		}

		for _, mode := range []struct {
			name    string
			disable bool
		}{
			{name: "BEFORE_baseline", disable: true},
			{name: "AFTER_wave2", disable: false},
		} {
			b.Run(mode.name, func(b *testing.B) {
				lateTopNWave2Disable.Store(mode.disable)
				defer lateTopNWave2Disable.Store(false)

				cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
				if err != nil {
					b.Fatalf("Compile: %v", err)
				}
				if res, err := cp.Execute(ctx); err != nil || len(res.Rows) != 10 {
					b.Fatalf("warmup err=%v rows=%d", err, len(res.Rows))
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil || len(res.Rows) != 10 {
						b.Fatalf("Execute err=%v rows=%d", err, len(res.Rows))
					}
				}
			})
		}
	})
}
