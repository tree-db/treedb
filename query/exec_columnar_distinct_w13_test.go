package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW13Distinct_PartPairDedupTable_UnitAndAdaptiveBailout(t *testing.T) {
	tbl := acquirePartPairDedupTable()
	defer releasePartPairDedupTable(tbl)

	// Fresh table must never falsely match (0, 0) against zero-initialized gens.
	if tbl.seenOrInsert(0, 0, pairHash(0, 0)) {
		t.Fatalf("fresh partPairDedupTable falsely matched (0, 0)")
	}
	if !tbl.seenOrInsert(0, 0, pairHash(0, 0)) {
		t.Fatalf("expected second insert of (0, 0) to be recognized as duplicate")
	}

	// Low-cardinality interleaved stream: 1500 unique pairs repeated 10x = 15000 probes.
	// Must achieve 100% intra-part deduplication and remain enabled.
	tbl.nextPart()
	const numKeys = 30
	const numVals = 50
	uniqueSeen := 0
	for rep := 0; rep < 10; rep++ {
		for k := int64(0); k < numKeys; k++ {
			for v := int64(0); v < numVals; v++ {
				h := pairHash(k, v)
				if !tbl.seenOrInsert(k, v, h) {
					uniqueSeen++
				}
			}
		}
	}
	if uniqueSeen != numKeys*numVals {
		t.Fatalf("uniqueSeen=%d want %d", uniqueSeen, numKeys*numVals)
	}
	if tbl.disabled {
		t.Fatalf("expected low-cardinality table to remain enabled, got disabled=true (count=%d probes=%d)", tbl.count, tbl.probes)
	}

	// High-cardinality stream: must adaptively bail out at probe 2048.
	tbl.nextPart()
	for i := int64(0); i < 2500; i++ {
		if tbl.disabled {
			break
		}
		if tbl.seenOrInsert(i, i*31+7, pairHash(i, i*31+7)) {
			t.Fatalf("unexpected duplicate for unique pair i=%d", i)
		}
	}
	if !tbl.disabled {
		t.Fatalf("expected high-cardinality stream to trigger adaptive bailout")
	}
	if tbl.probes != 2048 {
		t.Fatalf("expected bailout at probe 2048, got probes=%d", tbl.probes)
	}

	// Generation wraparound: gen == MaxUint32 -> nextPart() clears gens and resets gen = 1.
	tbl.gen = math.MaxUint32
	tbl.nextPart()
	if tbl.disabled || tbl.gen != 1 || tbl.count != 0 || tbl.probes != 0 {
		t.Fatalf("unexpected state after gen wraparound: gen=%d count=%d probes=%d disabled=%v", tbl.gen, tbl.count, tbl.probes, tbl.disabled)
	}
	if tbl.seenOrInsert(0, 0, pairHash(0, 0)) {
		t.Fatalf("falsely matched (0, 0) after gen wraparound")
	}
}

func TestW13Distinct_CodeCacheCombinedLUT_MaskChangeWithinPart(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	cfgJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w13_mask_change", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w13_mask_change")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Single part with 2 granules (16,384 rows):
	// - Granule 0 (rows 0..8191): SearchPhrase in {"c","d","e","f","g"} -> min "c" makes SearchPhrase <> 'b' AlwaysTrue.
	// - Granule 1 (rows 8192..16383): SearchPhrase includes "b" -> AlwaysTrueZoneMask becomes 0.
	const totalRows = 16384
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	g0Vals := []string{"c", "d", "e", "f", "g"}
	g1Vals := []string{"b", "c", "d", "e", "f", "g"}
	for i := 0; i < totalRows; i++ {
		ids[i] = []byte(fmt.Sprintf("r%06d", i))
		var sp string
		if i < 8192 {
			sp = g0Vals[i%len(g0Vals)]
		} else {
			sp = g1Vals[i%len(g1Vals)]
		}
		raw, mErr := json.Marshal(map[string]any{
			"SearchPhrase": sp,
			"UserID":       int64(1 + (i % 500)),
		})
		if mErr != nil {
			t.Fatalf("marshal: %v", mErr)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	plan := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue("b"))),
			In(Field("SearchPhrase"), StringValue("b"), StringValue("c"), StringValue("d")),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("SearchPhrase"), Desc: false}},
	}

	refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("Compile ref: %v", err)
	}
	refCP.explain.Route = RouteParallelProjectedScan
	refRes, err := refCP.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute ref: %v", err)
	}
	if len(refRes.Rows) != 2 {
		t.Fatalf("expected 2 groups (c, d) in ref, got %d", len(refRes.Rows))
	}

	// Force execColumnarPairHashCountDistinct Mode B combined-LUT path across both
	// PreFilterGranule=on and PreFilterGranule=off.
	for _, disablePre := range []bool{false, true} {
		dictDistinctPartForceDisable.Store(true)
		columnarPreFilterForceDisable.Store(disablePre)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
		if err != nil {
			dictDistinctPartForceDisable.Store(false)
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("Compile (disablePre=%v): %v", disablePre, err)
		}
		res, err := cp.Execute(ctx)
		dictDistinctPartForceDisable.Store(false)
		columnarPreFilterForceDisable.Store(false)
		if err != nil {
			t.Fatalf("Execute (disablePre=%v): %v", disablePre, err)
		}
		assertRowsExactMatch(t, fmt.Sprintf("mask_change_disablePre=%v", disablePre), res.Rows, refRes.Rows, true)
	}
}

func TestW13Distinct_ResolveSameColDictFilter_InvalidatesCacheOnUncacheableBatch(t *testing.T) {
	keyCol := collections.ProjectedColumnSlice{
		Kind:      collections.ProjectedColumnString,
		Dict:      []string{"a", "b", "c", "d"},
		DictCodes: []int64{0, 1, 2, 3},
	}
	fastFilter := []columnarFastPred{
		{slotIdx: 0, kind: colPredDictNeq, strVal: []byte("a"), zonePredIdx: 1},
		{slotIdx: 0, kind: colPredDictNeq, strVal: []byte("b"), zonePredIdx: 2},
	}

	var cache sameColDictFilterCache
	var lutScratch, lutScratch2 []uint8

	// Batch 1: cacheable, mask=0 -> rejects "a" and "b", accepts "c" and "d".
	b1 := &collections.ProjectedColumnBatch{
		Rows:       4,
		Generation: 1,
		PartID:     1,
		PartIdx:    0,
		Columns:    []collections.ProjectedColumnSlice{keyCol},
	}
	fm1, _, hits1, lut1, err := resolveSameColDictFilter(&cache, nil, 0, b1, &b1.Columns[0], fastFilter, NullSemanticsSQL, &lutScratch, &lutScratch2)
	if err != nil {
		t.Fatalf("batch 1 unexpected err: %v", err)
	}
	if fm1 != dictFilterLUTMode || hits1 != 2 || lut1[0] != 0 || lut1[1] != 0 || lut1[2] == 0 || lut1[3] == 0 {
		t.Fatalf("unexpected batch 1 LUT: mode=%v hits=%d lut=%v", fm1, hits1, lut1)
	}
	if !cache.valid {
		t.Fatalf("expected cache.valid=true after cacheable batch 1")
	}

	// Batch 2: uncacheable (AlwaysTrueZonePreds populated for >64 zone preds,
	// with pred 0 proven always-true via AlwaysTrueZoneMask=1), overwrites
	// lutScratch with {a, c, d} -> must invalidate cache!
	b2 := &collections.ProjectedColumnBatch{
		Rows:                4,
		Generation:          1,
		PartID:              1,
		PartIdx:             0,
		AlwaysTrueZoneMask:  1,
		AlwaysTrueZonePreds: make([]bool, 65),
		Columns:             []collections.ProjectedColumnSlice{keyCol},
	}
	b2.AlwaysTrueZonePreds[0] = true
	fm2, fc2, hits2, lut2, err := resolveSameColDictFilter(&cache, nil, 0, b2, &b2.Columns[0], fastFilter, NullSemanticsSQL, &lutScratch, &lutScratch2)
	if err != nil {
		t.Fatalf("batch 2 unexpected err: %v", err)
	}
	if fm2 != dictFilterSingleExcl || fc2 != 1 || hits2 != 3 || lut2[0] == 0 || lut2[1] != 0 {
		t.Fatalf("unexpected batch 2 LUT: mode=%v code=%d hits=%d lut=%v", fm2, fc2, hits2, lut2)
	}
	if cache.valid {
		t.Fatalf("expected cache.valid=false after uncacheable batch 2 overwrote scratch")
	}

	// Batch 3: same part & mask=0 as Batch 1 -> must rebuild cleanly and reject both "a" and "b".
	fm3, _, hits3, lut3, err := resolveSameColDictFilter(&cache, nil, 0, b1, &b1.Columns[0], fastFilter, NullSemanticsSQL, &lutScratch, &lutScratch2)
	if err != nil {
		t.Fatalf("batch 3 unexpected err: %v", err)
	}
	if fm3 != dictFilterLUTMode || hits3 != 2 || lut3[0] != 0 || lut3[1] != 0 || lut3[2] == 0 || lut3[3] == 0 {
		t.Fatalf("unexpected batch 3 LUT after cache invalidation: mode=%v hits=%d lut=%v", fm3, hits3, lut3)
	}
}

func TestW13Distinct_PartPairDedupMemoryAccounting(t *testing.T) {
	ctx := context.Background()
	col, mgr, cleanup := openW13DistinctFixture(t, 2, 4096, true, false, false)
	defer cleanup()

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "DictKeyPartitioned",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("SearchPhrase"), Desc: false}},
			},
		},
		{
			name: "PairHashInt64Key",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("RegionID"), Desc: false}},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			partPairDedupForceDisable.Store(false)
			defer partPairDedupForceDisable.Store(false)

			cpOn, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: 8 << 20,
			})
			if err != nil {
				t.Fatalf("Compile on: %v", err)
			}
			resOn, err := cpOn.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute on: %v", err)
			}
			if resOn.Stats.MemoryBytesUsed < partPairDedupBytes {
				t.Fatalf("expected MemoryBytesUsed >= %d when partPairDedupTable is active, got %d", partPairDedupBytes, resOn.Stats.MemoryBytesUsed)
			}

			partPairDedupForceDisable.Store(true)
			cpOff, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: 8 << 20,
			})
			if err != nil {
				t.Fatalf("Compile off: %v", err)
			}
			resOff, err := cpOff.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute off: %v", err)
			}
			assertRowsExactMatch(t, tc.name, resOn.Rows, resOff.Rows, true)
		})
	}
}

func openW13DistinctFixture(
	tb testing.TB,
	parts int,
	rowsPerPart int,
	lowCard bool,
	withNulls bool,
	selectiveCounter bool,
) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	nullFlag := "false"
	if withNulls {
		nullFlag = "true"
	}
	cfgJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"granule_rows": 2048,
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
				{"name": "Bytes", "path": "Bytes", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"}
			]
		}
	}`, nullFlag, nullFlag, nullFlag)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w13_distinct", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w13_distinct")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("OpenCollection: %v", err)
	}

	globalIdx := 0
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			g := globalIdx
			globalIdx++
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))

			// Configure CounterID so:
			// - Part 0 has ALL rows CounterID=62 (proves AlwaysTrue -> FilterOnlyColumns skip!)
			// - Other parts have CounterID=62 only in granule 0 (rows 0..2047) when selectiveCounter=true
			//   (proves PreFilterGranule prunes granules 1..N and skips decoding UserID!).
			var cid int64
			if selectiveCounter {
				switch {
				case p == 0:
					cid = 62
				case i < 128:
					cid = 62
				default:
					// Straddle 62 ([10, 100]) without hitting 62 so zone-map min/max
					// cannot prune these granules and PreFilterGranule must prune them.
					if i&1 == 0 {
						cid = 10
					} else {
						cid = 100
					}
				}
			} else {
				cid = int64(60 + (g % 5))
			}

			evDate := int64(100 + (i % 20))
			if p == 0 {
				evDate = int64(150 + (i % 10))
			}

			var regID int64
			var userID int64
			var phrase string
			if lowCard {
				// ~25 keys x ~40 values = ~1000 unique (k, v) pairs per part, interleaved.
				regID = int64(1 + (i % 25))
				userID = int64(1000 + ((i*7 + p*3) % 40))
				if i%11 == 0 {
					phrase = ""
				} else {
					phrase = fmt.Sprintf("phrase_%02d", i%25)
				}
			} else {
				// High cardinality: almost every (k, v) is unique.
				regID = int64(1 + (g % 512))
				userID = int64(100000 + g)
				if i < 64 && p == 0 {
					phrase = "hot_match_phrase"
				} else if i%5 == 0 {
					phrase = ""
				} else {
					phrase = fmt.Sprintf("term_%05d", g%8192)
				}
			}

			bytesVal := int64(100 + (g % 1000))
			doc := map[string]any{
				"CounterID": cid,
				"EventDate": evDate,
				"Bytes":     bytesVal,
			}

			if withNulls {
				// Mix explicit NULLs, missing fields, and groups whose UserID is always NULL.
				switch {
				case i%37 == 0:
					// NULL group key (RegionID=null, SearchPhrase=null), valid UserID.
					doc["RegionID"] = nil
					doc["SearchPhrase"] = nil
					doc["UserID"] = userID
				case i%41 == 0:
					// Missing group key fields, valid UserID.
					doc["UserID"] = userID
				case i%43 == 0:
					// Valid group key, NULL UserID.
					doc["RegionID"] = regID
					doc["SearchPhrase"] = phrase
					doc["UserID"] = nil
				case i%47 == 0:
					// Group that ONLY ever has NULL UserID (must emit COUNT(DISTINCT UserID) == 0).
					doc["RegionID"] = int64(999999)
					doc["SearchPhrase"] = "only_null_users"
					doc["UserID"] = nil
				default:
					doc["RegionID"] = regID
					doc["SearchPhrase"] = phrase
					doc["UserID"] = userID
				}
			} else {
				doc["RegionID"] = regID
				doc["SearchPhrase"] = phrase
				doc["UserID"] = userID
			}

			raw, mErr := json.Marshal(doc)
			if mErr != nil {
				tb.Fatalf("marshal doc: %v", mErr)
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch part=%d: %v", p, err)
		}
	}

	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return col, mgr, cleanup
}

func TestW13Distinct_PreFilterGranule_FilterOnlyColumns_And_PerPartDedupParity(t *testing.T) {
	ctx := context.Background()
	type parityPlan struct {
		name               string
		plan               QueryPlan
		expectGranPruned   bool
		expectSkippedFOnly bool
		forcePairHash      bool
		semantics          NullSemantics
		checkWarmPool      bool
	}

	runParitySuite := func(
		t *testing.T,
		col *collections.Collection,
		mgr *collections.CollectionManager,
		plans []parityPlan,
	) {
		for _, tc := range plans {
			t.Run(tc.name, func(t *testing.T) {
				sem := tc.semantics
				if sem == 0 {
					sem = NullSemanticsSQL
				}

				// Reference execution via generic row-by-row full scan.
				refOpts := QueryOptions{
					NullSemantics: sem,
					Workers:       2,
				}
				refCP, err := Compile(col, mgr, tc.plan, refOpts)
				if err != nil {
					t.Fatalf("Compile ref: %v", err)
				}
				refCP.explain.Route = RouteParallelProjectedScan
				refRes, err := refCP.Execute(ctx)
				if err != nil {
					t.Fatalf("Execute ref: %v", err)
				}

				// Run under all combinations of W13 toggles + tight memory budget.
				configs := []struct {
					label        string
					disablePre   bool
					disableDedup bool
					maxMem       int64
					checkStats   bool
				}{
					{label: "default_on", disablePre: false, disableDedup: false, maxMem: 64 << 20, checkStats: true},
					{label: "prefilter_off", disablePre: true, disableDedup: false, maxMem: 64 << 20},
					{label: "dedup_off", disablePre: false, disableDedup: true, maxMem: 64 << 20},
					{label: "tight_mem", disablePre: false, disableDedup: false, maxMem: 4 << 20},
				}

				for _, cfg := range configs {
					t.Run(cfg.label, func(t *testing.T) {
						columnarPreFilterForceDisable.Store(cfg.disablePre)
						partPairDedupForceDisable.Store(cfg.disableDedup)
						dictDistinctPartForceDisable.Store(tc.forcePairHash)
						defer func() {
							columnarPreFilterForceDisable.Store(false)
							partPairDedupForceDisable.Store(false)
							dictDistinctPartForceDisable.Store(false)
						}()

						var scanStats collections.ColumnarBatchScanStats
						hook := func(s collections.ColumnarBatchScanStats) {
							scanStats = s
						}
						columnarPreFilterStatsHook.Store(&hook)
						defer columnarPreFilterStatsHook.Store(nil)

						cp, err := Compile(col, mgr, tc.plan, QueryOptions{
							NullSemantics:  sem,
							Workers:        4,
							MaxMemoryBytes: cfg.maxMem,
						})
						if err != nil {
							t.Fatalf("Compile %s: %v", cfg.label, err)
						}
						res, err := cp.Execute(ctx)
						if err != nil {
							t.Fatalf("Execute %s: %v", cfg.label, err)
						}
						assertRowsExactMatch(t, tc.name+"/"+cfg.label, res.Rows, refRes.Rows, len(tc.plan.OrderBy) > 0)

						if tc.checkWarmPool && cfg.label == "tight_mem" {
							t.Run("warm_worker_pool", func(t *testing.T) {
								original := dictDistinctWorkerPartsPool
								t.Cleanup(func() { dictDistinctWorkerPartsPool = original })
								// Seed 640 KiB of worker slabs per worker. Pool.New makes
								// this independent of GC and the race runtime dropping entries.
								dictDistinctWorkerPartsPool = &sync.Pool{New: func() any {
									wp := newDictDistinctWorkerParts(dictDistinctDefaultParts)
									for i := 0; i < 40; i++ {
										wp.parts[i].sealAndAllocSlab(dictSlabTier1Size)
									}
									return wp
								}}
								warm, err := cp.Execute(ctx)
								if err != nil {
									t.Fatalf("Execute with warm worker pool: %v", err)
								}
								assertRowsExactMatch(t, t.Name(), warm.Rows, refRes.Rows, len(tc.plan.OrderBy) > 0)
								if warm.Stats.MemoryBytesUsed > cfg.maxMem {
									t.Fatalf("accounted memory %d exceeds query budget %d", warm.Stats.MemoryBytesUsed, cfg.maxMem)
								}
							})
						}

						if cfg.checkStats {
							if tc.expectGranPruned && scanStats.PreFilterGranulesPruned == 0 {
								t.Fatalf("expected PreFilterGranulesPruned > 0, got stats=%+v", scanStats)
							}
							if tc.expectSkippedFOnly && scanStats.SkippedFilterOnlyColParts == 0 {
								t.Fatalf("expected SkippedFilterOnlyColParts > 0, got stats=%+v", scanStats)
							}
						}
					})
				}
			})
		}
	}

	// 1. Selective filter + high-cardinality UserID (PreFilterGranule + FilterOnlyColumns).
	// Use 24,576 rows/part (3 granules of 8,192 rows per part) so granules 1..2
	// of parts 1..3 are genuinely pruned by PreFilterGranule.
	t.Run("SelectiveHighCard", func(t *testing.T) {
		col, mgr, cleanup := openW13DistinctFixture(t, 4, 24576, false, false, true)
		defer cleanup()

		runParitySuite(t, col, mgr, []parityPlan{
			{
				name:               "DictPart_FilterOnlyCol_CounterEq62",
				checkWarmPool:      true,
				expectGranPruned:   true,
				expectSkippedFOnly: true,
				plan: QueryPlan{
					Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "c", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("u"), Desc: true},
						{Expr: Field("SearchPhrase"), Desc: false},
					},
					Limit: 25,
				},
			},
			{
				name:             "DictPart_SameColDictLike_PreFilterGranule",
				expectGranPruned: true,
				plan: QueryPlan{
					Filter: And(
						Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						Like(Field("SearchPhrase"), "%hot_match%"),
					),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
				},
			},
			{
				name:               "PairHashInt64_FilterOnlyCol_CounterEq62",
				expectGranPruned:   true,
				expectSkippedFOnly: true,
				plan: QueryPlan{
					Filter: And(
						Eq(Field("CounterID"), Lit(Int64Value(62))),
						Gte(Field("EventDate"), Lit(Int64Value(100))),
					),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "s", Op: AggSum, Expr: Field("Bytes")},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("u"), Desc: true},
						{Expr: Field("RegionID"), Desc: false},
					},
					Limit: 20,
				},
			},
			{
				name:               "PairHashMultiKey_FilterOnlyCol_CounterEq62",
				expectGranPruned:   true,
				expectSkippedFOnly: true,
				plan: QueryPlan{
					Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "RegionID", Expr: Field("RegionID")},
							{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
						},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("u"), Desc: true},
						{Expr: Field("RegionID"), Desc: false},
						{Expr: Field("SearchPhrase"), Desc: false},
					},
					Limit: 20,
				},
			},
			{
				name:             "PairHashSingleStrEqConst_PreFilterGranule",
				expectGranPruned: true,
				plan: QueryPlan{
					Filter: Eq(Field("SearchPhrase"), Lit(StringValue("hot_match_phrase"))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
				},
			},
			{
				name:               "PairHashForceDictKey_FilterOnlyCol",
				expectGranPruned:   true,
				expectSkippedFOnly: true,
				forcePairHash:      true,
				plan: QueryPlan{
					Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("SearchPhrase"), Desc: false},
					},
				},
			},
			{
				name: "EmptyResult_AllFilteredOut",
				plan: QueryPlan{
					Filter: Eq(Field("CounterID"), Lit(Int64Value(999999))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
						Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
					},
				},
			},
		})
	})

	// 2. Low-cardinality multi-granule parts (per-part pre-dedup + ZeroCopyGranules).
	t.Run("LowCardPreDedup", func(t *testing.T) {
		col, mgr, cleanup := openW13DistinctFixture(t, 4, 8192, true, false, false)
		defer cleanup()

		runParitySuite(t, col, mgr, []parityPlan{
			{
				name: "DictPart_Unfiltered_ZeroCopy_LowCard",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "c", Op: AggCountStar},
							{Name: "s", Op: AggSum, Expr: Field("Bytes")},
						},
					},
				},
			},
			{
				name: "DictPart_SameColNeq_LowCard",
				plan: QueryPlan{
					Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
					},
				},
			},
			{
				name: "PairHashInt64_Unfiltered_LowCard",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
				},
			},
			{
				name: "PairHashInt64_WithSibAggs_LowCard",
				plan: QueryPlan{
					Filter: Gte(Field("EventDate"), Lit(Int64Value(105))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "c", Op: AggCountStar},
							{Name: "mn", Op: AggMin, Expr: Field("Bytes")},
							{Name: "mx", Op: AggMax, Expr: Field("Bytes")},
						},
					},
				},
			},
			{
				name: "PairHashMultiKey_LowCard",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "RegionID", Expr: Field("RegionID")},
							{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
						},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "c", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("RegionID"), Desc: false},
						{Expr: Field("SearchPhrase"), Desc: false},
					},
				},
			},
		})
	})

	// 3. NULLs, missing values, and groups with all-NULL distinct target values.
	t.Run("NullsAndMissing", func(t *testing.T) {
		col, mgr, cleanup := openW13DistinctFixture(t, 3, 6144, true, true, true)
		defer cleanup()

		runParitySuite(t, col, mgr, []parityPlan{
			{
				name: "DictPart_Nullable_Unfiltered_SQL",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "c", Op: AggCountStar},
						},
					},
				},
			},
			{
				name: "DictPart_Nullable_Filtered_SQL",
				plan: QueryPlan{
					Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
				},
			},
			{
				name: "PairHashInt64_Nullable_Unfiltered_SQL",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
				},
			},
			{
				name: "PairHashInt64_Nullable_WithSib_Filtered_SQL",
				plan: QueryPlan{
					Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							{Name: "s", Op: AggSum, Expr: Field("Bytes")},
						},
					},
				},
			},
			{
				name: "PairHashMultiKey_Nullable_SQL",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "RegionID", Expr: Field("RegionID")},
							{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
						},
						Aggs: []AggSpec{
							{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("RegionID"), Desc: false},
						{Expr: Field("SearchPhrase"), Desc: false},
					},
				},
			},
		})
	})
}

func BenchmarkW13Distinct_PreFilterGranule_AB(b *testing.B) {
	col, mgr, cleanup := openW13DistinctFixture(b, 4, 32768, false, false, true)
	defer cleanup()

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "DictKeyPartitioned_SelectiveCounter",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("u"), Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "PairHashInt64Key_SelectiveCounter",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("u"), Desc: true}},
				Limit:   10,
			},
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		for _, disablePre := range []bool{false, true} {
			mode := "PreFilterGranule=on"
			if disablePre {
				mode = "PreFilterGranule=off"
			}
			b.Run(tc.name+"/"+mode, func(b *testing.B) {
				columnarPreFilterForceDisable.Store(disablePre)
				defer columnarPreFilterForceDisable.Store(false)

				var lastStats collections.ColumnarBatchScanStats
				hook := func(s collections.ColumnarBatchScanStats) {
					lastStats = s
				}
				columnarPreFilterStatsHook.Store(&hook)
				defer columnarPreFilterStatsHook.Store(nil)

				cp, err := Compile(col, mgr, tc.plan, QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       4,
				})
				if err != nil {
					b.Fatalf("Compile: %v", err)
				}
				// Warm caches.
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warmup Execute: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := cp.Execute(ctx); err != nil {
						b.Fatalf("Execute: %v", err)
					}
				}
				b.ReportMetric(float64(lastStats.PreFilterGranulesPruned), "pre_granules_pruned/op")
				b.ReportMetric(float64(lastStats.SkippedFilterOnlyColParts), "skipped_filter_only/op")
			})
		}
	}
}

func BenchmarkW13Distinct_LowCardPerPartDedup_AB(b *testing.B) {
	col, mgr, cleanup := openW13DistinctFixture(b, 4, 32768, true, false, false)
	defer cleanup()

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "DictKeyPartitioned_LowCard",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
			},
		},
		{
			name: "PairHashInt64Key_LowCard",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
			},
		},
		{
			name: "PairHashMultiKey_LowCard",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "RegionID", Expr: Field("RegionID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
			},
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		for _, disableDedup := range []bool{false, true} {
			mode := "PartDedup=on"
			if disableDedup {
				mode = "PartDedup=off"
			}
			b.Run(tc.name+"/"+mode, func(b *testing.B) {
				partPairDedupForceDisable.Store(disableDedup)
				defer partPairDedupForceDisable.Store(false)

				cp, err := Compile(col, mgr, tc.plan, QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       4,
				})
				if err != nil {
					b.Fatalf("Compile: %v", err)
				}
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warmup Execute: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := cp.Execute(ctx); err != nil {
						b.Fatalf("Execute: %v", err)
					}
				}
			})
		}
	}
}
