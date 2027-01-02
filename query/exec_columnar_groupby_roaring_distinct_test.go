package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openRoaringDistinctTestCollection(
	t testing.TB,
	name string,
	cols []collections.ColumnStoreColumn,
) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colOpts := collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormat("json"),
		PrimaryLayout:  collections.PrimaryStorageLayout("column_shredded"),
		ColumnStore: &collections.ColumnStoreConfig{
			Enabled:         true,
			RetainedPayload: collections.ColumnRetainedPayloadPolicy("non-column"),
			ProfileSupport:  collections.ColumnStoreProfileSupport("benchmark-relaxed"),
			Columns:         cols,
			AutoCompaction:  &collections.TypedStorageAutoCompactionConfig{Enabled: false},
		},
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    name,
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("open collection: %v", err)
	}
	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return mgr, col, cleanup
}

func assertRoaringRowsEqual(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d, want %d", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row %d col count mismatch: got %d, want %d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range want[i].Values {
			gv := got[i].Values[c]
			wv := want[i].Values[c]
			if gv.Kind != wv.Kind {
				t.Fatalf("%s: row %d col %d kind mismatch: got %v (%v), want %v (%v)", label, i, c, gv.Kind, gv, wv.Kind, wv)
			}
			if gv.Kind == KindNull || gv.Kind == KindMissing {
				continue
			}
			if gv.Kind == KindFloat64 {
				if math.Abs(gv.F64-wv.F64) > 1e-6 {
					t.Fatalf("%s: row %d col %d float mismatch: got %v, want %v", label, i, c, gv.F64, wv.F64)
				}
				continue
			}
			cmp, ok := CompareValues(gv, wv, NullSemanticsSQL)
			if !ok || cmp != 0 {
				t.Fatalf("%s: row %d col %d value mismatch: got %v, want %v", label, i, c, gv, wv)
			}
		}
	}
}

func runRoaringABCompare(
	t *testing.T,
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	plan QueryPlan,
	workers int,
	maxMem int64,
	wantRoaringHit bool,
	wantBailout bool,
) *QueryResult {
	t.Helper()
	opts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        workers,
		MaxMemoryBytes: maxMem,
		OmitRowID:      true,
	}

	roaringCountDistinctForceDisable.Store(true)
	cpBase, err := Compile(col, mgr, plan, opts)
	if err != nil {
		roaringCountDistinctForceDisable.Store(false)
		t.Fatalf("compile baseline: %v", err)
	}
	wantRes, err := cpBase.Execute(ctx)
	roaringCountDistinctForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec baseline: %v", err)
	}

	cpFast, err := Compile(col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("compile roaring: %v", err)
	}
	hitsBefore := roaringCountDistinctExecHits.Load()
	bailBefore := roaringCountDistinctGuardrail1Bailouts.Load()
	gotRes, err := cpFast.Execute(ctx)
	if err != nil {
		t.Fatalf("exec roaring: %v", err)
	}
	hitDelta := roaringCountDistinctExecHits.Load() - hitsBefore
	bailDelta := roaringCountDistinctGuardrail1Bailouts.Load() - bailBefore

	if wantRoaringHit && hitDelta <= 0 {
		t.Fatalf("expected roaringCountDistinctExecHits increment (got delta=%d, bailDelta=%d)", hitDelta, bailDelta)
	}
	if !wantRoaringHit && hitDelta != 0 {
		t.Fatalf("expected zero roaringCountDistinctExecHits increment (got delta=%d)", hitDelta)
	}
	if wantBailout && bailDelta <= 0 {
		t.Fatalf("expected Guardrail-1 bailout increment (got bailDelta=%d)", bailDelta)
	}
	if !wantBailout && bailDelta != 0 {
		t.Fatalf("unexpected Guardrail-1 bailout increment (got bailDelta=%d)", bailDelta)
	}

	assertRoaringRowsEqual(t, fmt.Sprintf("w=%d", workers), gotRes.Rows, wantRes.Rows)
	return gotRes
}

func TestRoaringCountDistinct_MultiColCrossPartDictSkewNullsAndPrewhere(t *testing.T) {
	ctx := context.Background()
	const colName = "roaring_multi_distinct"
	cols := []collections.ColumnStoreColumn{
		{Name: "RegionID", Path: "RegionID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Channel", Path: "Channel", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "DeviceID", Path: "DeviceID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventCode", Path: "EventCode", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "StatusU32", Path: "StatusU32", ValueType: collections.ColumnStoreValueUint32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "SessionTag", Path: "SessionTag", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Host", Path: "Host", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Metric", Path: "Metric", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Tag", Path: "Tag", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(t, colName, cols)
	defer cleanup()

	// Insert 6 distinct parts with both overlapping ("shared-XXXX") and
	// part-disjoint ("partPP-XXXX") dictionary strings, Zipfian hot group
	// skew (65% of rows land in RegionID=1 / Channel="web"), negative-to-positive
	// int64 offsets, and explicit SQL NULLs (including a group where 100% of
	// DeviceID/SessionTag values are NULL -> COUNT(DISTINCT NULL) == 0).
	const (
		numParts    = 6
		rowsPerPart = 3200
	)
	for part := 0; part < numParts; part++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			row := part*rowsPerPart + j
			ids[j] = []byte(fmt.Sprintf("p%02d_%06d", part, j))

			// Group 999 has ONLY NULL distinct values on DeviceID/SessionTag to verify COUNT(DISTINCT NULL) == 0.
			if j%257 == 0 {
				docs[j] = []byte(fmt.Sprintf(
					`{"RegionID":999,"Channel":"null-only","DeviceID":null,"EventCode":0,"StatusU32":0,"SessionTag":null,"Host":"h-null","Metric":null,"Tag":%d}`,
					row%10,
				))
				continue
			}
			// Exercise NULL group keys as well.
			regionJSON := "null"
			channelJSON := "null"
			if row%53 != 0 {
				reg := 1 // heavy Zipfian skew on RegionID=1
				if row%3 == 0 {
					reg = 2 + (row % 40)
				}
				regionJSON = fmt.Sprintf("%d", reg)
			}
			if row%61 != 0 {
				ch := `"web"`
				if row%4 == 0 {
					ch = fmt.Sprintf(`"ch-%02d"`, row%24)
				}
				channelJSON = ch
			}

			devJSON := "null"
			if row%11 != 0 {
				// Bounded dynamic int64 window spanning negative and positive values [-50000, +180000].
				devVal := int64((row*73)%230000) - 50000
				devJSON = fmt.Sprintf("%d", devVal)
			}
			evCode := int64((row*19)%600) - 300
			statusU32 := uint64((row * 97) % 100000)

			sessJSON := "null"
			if row%9 != 0 {
				if j%2 == 0 {
					// Overlapping cross-part dictionary entries (ordered differently per part).
					sessJSON = fmt.Sprintf(`"shared-%04d"`, (j*7+part*31)%350)
				} else {
					// Disjoint part-specific dictionary entries.
					sessJSON = fmt.Sprintf(`"part%02d-only-%04d"`, part, j%220)
				}
			}
			hostJSON := fmt.Sprintf(`"host-%03d.example.com"`, (row*5+part)%120)
			metricJSON := "null"
			if row%17 != 0 {
				metricJSON = fmt.Sprintf("%d", (row%200)-50)
			}
			docs[j] = []byte(fmt.Sprintf(
				`{"RegionID":%s,"Channel":%s,"DeviceID":%s,"EventCode":%d,"StatusU32":%d,"SessionTag":%s,"Host":%s,"Metric":%s,"Tag":%d}`,
				regionJSON, channelJSON, devJSON, evCode, statusU32, sessJSON, hostJSON, metricJSON, row%10,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert part %d: %v", part, err)
		}
	}

	t.Run("Int64GroupKey_3DistinctCols_SiblingAggs", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
				Aggs: []AggSpec{
					{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
					{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
					{Name: "d_host", Op: AggCountDistinct, Expr: Field("Host")},
					{Name: "cnt", Op: AggCountStar},
					{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
					{Name: "avg_m", Op: AggAvg, Expr: Field("Metric")},
					{Name: "min_h", Op: AggMin, Expr: Field("Host")},
					{Name: "max_m", Op: AggMax, Expr: Field("Metric")},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "d_sess", Desc: true},
				{Field: "r", Desc: false, NullsLast: true},
			},
		}
		for _, w := range []int{1, 4} {
			res := runRoaringABCompare(t, ctx, col, mgr, plan, w, 64<<20, true, false)
			// Verify RegionID=999 has COUNT(DISTINCT NULL) == 0 for both DeviceID and SessionTag.
			foundNullOnly := false
			for _, row := range res.Rows {
				if row.Values[0].Kind == KindInt64 && row.Values[0].I64 == 999 {
					foundNullOnly = true
					if row.Values[1].I64 != 0 || row.Values[2].I64 != 0 {
						t.Fatalf("w=%d: RegionID=999 expected COUNT(DISTINCT NULL)==0, got dev=%v sess=%v", w, row.Values[1], row.Values[2])
					}
				}
			}
			if !foundNullOnly {
				t.Fatalf("w=%d: expected RegionID=999 group in output", w)
			}
		}
	})

	t.Run("DictStringGroupKey_And_MultiKey_WithPrewhereFilter", func(t *testing.T) {
		plans := []QueryPlan{
			{
				Filter: And(
					Gte(Field("Tag"), Lit(Int64Value(3))),
					Neq(Field("Host"), Lit(StringValue("host-000.example.com"))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ch", Expr: Field("Channel")}},
					Aggs: []AggSpec{
						{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
						{Name: "d_ev", Op: AggCountDistinct, Expr: Field("EventCode")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "ch", Desc: false, NullsLast: true}},
			},
			{
				Filter: Eq(Field("Tag"), Lit(Int64Value(7))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "r", Expr: Field("RegionID")},
						{Name: "ch", Expr: Field("Channel")},
					},
					Aggs: []AggSpec{
						{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
						{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
						{Name: "s", Op: AggSum, Expr: Field("Metric")},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "r", Desc: false, NullsLast: true},
					{Field: "ch", Desc: false, NullsLast: true},
				},
			},
		}
		for pi, pl := range plans {
			for _, w := range []int{1, 4} {
				_ = runRoaringABCompare(t, ctx, col, mgr, pl, w, 64<<20, true, false)
				_ = pi
			}
		}
	})

	t.Run("GlobalNoGroupKeys_And_EmptyFilteredGroups", func(t *testing.T) {
		// Non-empty global multi-COUNT(DISTINCT).
		globalPlan := QueryPlan{
			Filter: Gte(Field("Tag"), Lit(Int64Value(2))),
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{
					{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
					{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
					{Name: "cnt", Op: AggCountStar},
					{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
				},
			},
		}
		res := runRoaringABCompare(t, ctx, col, mgr, globalPlan, 4, 64<<20, true, false)
		if len(res.Rows) != 1 {
			t.Fatalf("expected 1 global row, got %d", len(res.Rows))
		}

		// Zero-match global multi-COUNT(DISTINCT) must still emit 1 row [0, 0, 0, NULL].
		emptyGlobalPlan := QueryPlan{
			Filter: Gt(Field("Tag"), Lit(Int64Value(999999))),
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{
					{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
					{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
					{Name: "cnt", Op: AggCountStar},
					{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
				},
			},
		}
		emptyGlobalRes := runRoaringABCompare(t, ctx, col, mgr, emptyGlobalPlan, 4, 64<<20, true, false)
		if len(emptyGlobalRes.Rows) != 1 || emptyGlobalRes.Rows[0].Values[0].I64 != 0 || emptyGlobalRes.Rows[0].Values[1].I64 != 0 {
			t.Fatalf("unexpected empty global row: %+v", emptyGlobalRes.Rows)
		}

		// Zero-match keyed GROUP BY must emit 0 rows.
		emptyKeyedPlan := QueryPlan{
			Filter: Gt(Field("Tag"), Lit(Int64Value(999999))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
				Aggs: []AggSpec{
					{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
					{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
				},
			},
		}
		emptyKeyedRes := runRoaringABCompare(t, ctx, col, mgr, emptyKeyedPlan, 4, 64<<20, true, false)
		if len(emptyKeyedRes.Rows) != 0 {
			t.Fatalf("expected 0 keyed rows, got %d", len(emptyKeyedRes.Rows))
		}
	})

	t.Run("NarrowStaticInt16AndUint32_And_RangePinnedInt64_SingleCountDistinct", func(t *testing.T) {
		// Case B1: Single COUNT(DISTINCT EventCode) over statically narrow int16 column.
		narrowPlan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ch", Expr: Field("Channel")}},
				Aggs: []AggSpec{
					{Name: "d_ev", Op: AggCountDistinct, Expr: Field("EventCode")},
					{Name: "cnt", Op: AggCountStar},
				},
			},
			OrderBy: []OrderBySpec{{Field: "ch", Desc: false, NullsLast: true}},
		}
		runRoaringABCompare(t, ctx, col, mgr, narrowPlan, 4, 64<<20, true, false)

		// Case B1b: Single COUNT(DISTINCT StatusU32) over statically narrow uint32 column.
		narrowU32Plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
				Aggs: []AggSpec{
					{Name: "d_st", Op: AggCountDistinct, Expr: Field("StatusU32")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "r", Desc: false, NullsLast: true}},
		}
		runRoaringABCompare(t, ctx, col, mgr, narrowU32Plan, 4, 64<<20, true, false)

		// Case B2: Single COUNT(DISTINCT DeviceID) over int64 column pinned by WHERE filter [0, 100000] (span <= 1<<28).
		pinnedPlan := QueryPlan{
			Filter: And(
				Gte(Field("DeviceID"), Lit(Int64Value(0))),
				Lte(Field("DeviceID"), Lit(Int64Value(100000))),
			),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
				Aggs: []AggSpec{
					{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "r", Desc: false, NullsLast: true}},
		}
		runRoaringABCompare(t, ctx, col, mgr, pinnedPlan, 4, 64<<20, true, false)
	})

	t.Run("MaxMemoryBytes_EnforcementAndSpillFallthrough", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "h", Expr: Field("Host")}},
				Aggs: []AggSpec{
					{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
					{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "h", Desc: false}},
		}

		// Sub-spill tiny budget (< cb1b2MinSpillBudgetBytes = 64 KiB) must fail closed with ErrMemoryLimitExceeded.
		cpTiny, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 4 << 10,
			OmitRowID:      true,
		})
		if err != nil {
			t.Fatalf("compile tiny: %v", err)
		}
		if _, err := cpTiny.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded under 4 KiB budget, got %v", err)
		}

		// Tight spillable budget (128 KiB >= cb1b2MinSpillBudgetBytes) with MaxScanDocs=0
		// either completes within budget or falls through cleanly to cb1b2GroupBySpiller with exact parity.
		roaringCountDistinctForceDisable.Store(true)
		cpRef, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       2,
			OmitRowID:     true,
		})
		if err != nil {
			roaringCountDistinctForceDisable.Store(false)
			t.Fatalf("compile ref: %v", err)
		}
		wantRes, err := cpRef.Execute(ctx)
		roaringCountDistinctForceDisable.Store(false)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		cpSpillable, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 256 << 10,
			OmitRowID:      true,
		})
		if err != nil {
			t.Fatalf("compile spillable: %v", err)
		}
		gotRes, err := cpSpillable.Execute(ctx)
		if err != nil {
			t.Fatalf("exec spillable 256 KiB: %v", err)
		}
		assertRoaringRowsEqual(t, "spillable_256KiB", gotRes.Rows, wantRes.Rows)
	})
}

func TestRoaringCountDistinct_Guardrail1Random64BitBailoutAndClickBenchRouting(t *testing.T) {
	ctx := context.Background()
	const colName = "roaring_guardrail1_and_cb_routing"
	cols := []collections.ColumnStoreColumn{
		{Name: "RegionID", Path: "RegionID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "URL", Path: "URL", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "UserID", Path: "UserID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(t, colName, cols)
	defer cleanup()

	// Populate wide 64-bit random hashes spanning [MinInt64, MaxInt64] (span >> 1<<28).
	const (
		numParts    = 4
		rowsPerPart = 1000
	)
	for part := 0; part < numParts; part++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			row := part*rowsPerPart + j
			// Signed 64-bit full-entropy hash spanning negative and positive 64-bit values.
			uid := int64(fmix64(uint64(row + 1)))
			if row == 0 {
				uid = math.MinInt64
			} else if row == 1 {
				uid = math.MaxInt64
			}
			phrase := ""
			if row%3 != 0 {
				phrase = fmt.Sprintf("query-%03d", row%80)
			}
			urlStr := fmt.Sprintf("https://site.example/google/item-%03d", row%120)
			ids[j] = []byte(fmt.Sprintf("cb_%02d_%05d", part, j))
			docs[j] = []byte(fmt.Sprintf(
				`{"RegionID":%d,"SearchPhrase":%q,"URL":%q,"UserID":%d}`,
				(row%16)+1, phrase, urlStr, uid,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert part %d: %v", part, err)
		}
	}

	// 1. Multi-COUNT(DISTINCT UserID, SearchPhrase) over random 64-bit UserID:
	// With CB1B-11 (#2568) enabled (default), UserID executes natively via
	// roaringDistinctColWideInt64 alongside Roaring string unifier with 0 bailouts;
	// with cb1b11ForceDisable=true, legacy dynamic Roaring triggers Guardrail-1 bailout.
	multiWidePlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "p", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "r", Desc: false}},
	}
	for _, w := range []int{1, 4} {
		runRoaringABCompare(t, ctx, col, mgr, multiWidePlan, w, 64<<20, true, false)
	}
	cb1b11ForceDisable.Store(true)
	for _, w := range []int{1, 4} {
		runRoaringABCompare(t, ctx, col, mgr, multiWidePlan, w, 64<<20, false, true)
	}
	cb1b11ForceDisable.Store(false)

	// 2. ClickBench Q9 / Q13 / Q22 single-COUNT(DISTINCT UserID) shapes over 64-bit int64
	// MUST bypass Roaring at compile time (0 roaring hits, 0 bailouts) and route directly
	// to PairHashCountDistinct / DictKeyPartitionedCountDistinct!
	t.Run("ClickBench_Q9_IntKey_RoutesToPairHash", func(t *testing.T) {
		q9 := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
				Aggs: []AggSpec{
					{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					{Name: "c", Op: AggCountStar},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "c", Desc: true},
				{Field: "r", Desc: false},
			},
			Limit: 10,
		}
		phBefore := pairHashL2ExecHits.Load()
		runRoaringABCompare(t, ctx, col, mgr, q9, 4, 64<<20, false, false)
		if pairHashL2ExecHits.Load() <= phBefore {
			t.Fatalf("Q9 expected pairHashL2ExecHits increment")
		}
	})

	t.Run("ClickBench_Q13_SingleDictKey_RoutesToDictDistinctPart", func(t *testing.T) {
		q13 := QueryPlan{
			Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "sp", Expr: Field("SearchPhrase")}},
				Aggs: []AggSpec{
					{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "u", Desc: true},
				{Field: "sp", Desc: false},
			},
			Limit: 10,
		}
		ddBefore := dictDistinctPartExecHits.Load()
		runRoaringABCompare(t, ctx, col, mgr, q13, 4, 64<<20, false, false)
		if dictDistinctPartExecHits.Load() <= ddBefore {
			t.Fatalf("Q13 expected dictDistinctPartExecHits increment")
		}
	})

	t.Run("ClickBench_Q22_MultiStringKey_RoutesToPairHash", func(t *testing.T) {
		q22 := QueryPlan{
			Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "url", Expr: Field("URL")},
					{Name: "sp", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{
					{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					{Name: "c", Op: AggCountStar},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "c", Desc: true},
				{Field: "url", Desc: false},
				{Field: "sp", Desc: false},
			},
			Limit: 10,
		}
		phBefore := pairHashL2ExecHits.Load()
		runRoaringABCompare(t, ctx, col, mgr, q22, 4, 64<<20, false, false)
		if pairHashL2ExecHits.Load() <= phBefore {
			t.Fatalf("Q22 expected pairHashL2ExecHits increment")
		}
	})

	// 3. MaxScanDocs > 0 must decline speculative dynamic-span plans cleanly
	// without double-scanning rows past MaxScanDocs.
	t.Run("MaxScanDocs_DeclinesSpeculativeDynamicSpanWithoutDoubleScan", func(t *testing.T) {
		cpScanCap, err := Compile(col, mgr, multiWidePlan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   500,
			OmitRowID:     true,
		})
		if err != nil {
			t.Fatalf("compile MaxScanDocs: %v", err)
		}
		bailBefore := roaringCountDistinctGuardrail1Bailouts.Load()
		_, err = cpScanCap.Execute(ctx)
		if !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded with MaxScanDocs=500 on 4000 rows, got %v", err)
		}
		if roaringCountDistinctGuardrail1Bailouts.Load() != bailBefore {
			t.Fatalf("expected MaxScanDocs>0 to skip speculative dynamic-span plan at compile time")
		}
	})
}

func TestRoaringCountDistinct_WarmBytesTableAggStrArenaAndPhase2ParallelMergeErrorRace(t *testing.T) {
	ctx := context.Background()
	const colName = "roaring_warm_arena_and_phase2_race"
	cols := []collections.ColumnStoreColumn{
		{Name: "GroupKey", Path: "GroupKey", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CodeA", Path: "CodeA", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CodeB", Path: "CodeB", ValueType: collections.ColumnStoreValueUint16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Payload", Path: "Payload", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(t, colName, cols)
	defer cleanup()

	// Create 4 parts with 320 groups (> 128 groups so mergeWorkers == 4) and > 64
	// distinct values per group so Phase-2 runs parallel Roaring union workers,
	// plus large Payload strings so string MIN/MAX grows aggStrArena > 32 KiB.
	const (
		numParts    = 4
		rowsPerPart = 4000
	)
	longPrefix := "payload-string-padding-for-warm-arena-accounting-check-0123456789abcdef-"
	for part := 0; part < numParts; part++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			row := part*rowsPerPart + j
			ids[j] = []byte(fmt.Sprintf("wa%02d_%05d", part, j))
			docs[j] = []byte(fmt.Sprintf(
				`{"GroupKey":"grp-%03d","CodeA":%d,"CodeB":%d,"Payload":"%s%04d"}`,
				j%320,
				(row*7)%300,
				(row*13)%500,
				longPrefix,
				row%512,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert part %d: %v", part, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "g", Expr: Field("GroupKey")}},
			Aggs: []AggSpec{
				{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
				{Name: "db", Op: AggCountDistinct, Expr: Field("CodeB")},
				{Name: "min_p", Op: AggMin, Expr: Field("Payload")},
				{Name: "max_p", Op: AggMax, Expr: Field("Payload")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "g", Desc: false}},
	}

	// 1. Seed warm bytesKeyTypedGroupTablePool entries containing large retained aggStrArena capacity.
	for i := 0; i < 8; i++ {
		warm := newBytesKeyTypedGroupTable(64, 2)
		warm.aggStrArena = make([]byte, 0, 256<<10)
		releaseBytesKeyTypedGroupTable(warm)
	}

	// 2. Under a sub-spill 24 KiB budget (< cb1b2MinSpillBudgetBytes) with MaxScanDocs > 0,
	// warm aggStrArena capacity must NOT bypass MaxMemoryBytes enforcement (and must not race).
	cpTight, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 24 << 10,
		MaxScanDocs:    1_000_000,
		OmitRowID:      true,
	})
	if err != nil {
		t.Fatalf("compile tight: %v", err)
	}
	if _, err := cpTight.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded under 24 KiB with warm bytesKeyTypedGroupTablePool, got %v", err)
	}

	// 3. Exercise Phase-2 parallel mergeWorkers == 4 (> 128 groups) tight-budget failure
	// where Phase 1 fits (~180 KiB..260 KiB) or Phase 2 allocates union bitmaps/tables under
	// tight non-spillable MaxScanDocs>0 budgets, verifying race-free hasMergeErr handling.
	for _, tightMem := range []int64{96 << 10, 144 << 10, 192 << 10, 256 << 10} {
		cpP2, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: tightMem,
			MaxScanDocs:    1_000_000,
			OmitRowID:      true,
		})
		if err != nil {
			t.Fatalf("compile p2 (%d): %v", tightMem, err)
		}
		res, execErr := cpP2.Execute(ctx)
		if execErr != nil && !errors.Is(execErr, ErrMemoryLimitExceeded) {
			t.Fatalf("unexpected error at budget %d: %v", tightMem, execErr)
		}
		if execErr == nil && len(res.Rows) != 320 {
			t.Fatalf("unexpected row count %d at budget %d", len(res.Rows), tightMem)
		}
	}

	// 4. Verify full multi-worker parity with warm pools and string MIN/MAX sibling aggs.
	runRoaringABCompare(t, ctx, col, mgr, plan, 4, 64<<20, true, false)

	// 5. Verify GroupRowSink streaming parity AND emit-OOM no-fallback-duplicate guarantee.
	var streamed []Row
	cpSink, err := Compile(col, mgr, QueryPlan{
		GroupBy: plan.GroupBy,
	}, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 20,
		OmitRowID:      true,
		GroupRowSink: func(r Row) error {
			streamed = append(streamed, r)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("compile GroupRowSink: %v", err)
	}
	sinkRes, err := cpSink.Execute(ctx)
	if err != nil {
		t.Fatalf("exec GroupRowSink: %v", err)
	}
	if len(sinkRes.Rows) != 0 || len(streamed) != 320 {
		t.Fatalf("expected 320 streamed rows and 0 materialized rows, got streamed=%d rows=%d", len(streamed), len(sinkRes.Rows))
	}

	var sinkCalls int
	cpSinkOOM, err := Compile(col, mgr, QueryPlan{
		GroupBy: plan.GroupBy,
	}, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 512 << 10,
		OmitRowID:      true,
		GroupRowSink: func(_ Row) error {
			sinkCalls++
			return ErrMemoryLimitExceeded
		},
	})
	if err != nil {
		t.Fatalf("compile GroupRowSink OOM: %v", err)
	}
	if _, err := cpSinkOOM.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded from GroupRowSink, got %v", err)
	}
	if sinkCalls != 1 {
		t.Fatalf("expected GroupRowSink OOM to abort without fallback duplicate emission, got sinkCalls=%d", sinkCalls)
	}

	// 6. Unsupported sibling agg type (e.g. SUM over string Payload) with a filter
	// and exact MaxScanDocs == 16000 (total rows) must be rejected at compile time
	// without PreFilterGranule charging rows before fallback and causing a false
	// ErrScanLimitExceeded.
	cpUnsupportedSib, err := Compile(col, mgr, QueryPlan{
		Filter: Neq(Field("GroupKey"), Lit(StringValue("nonexistent"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "g", Expr: Field("GroupKey")}},
			Aggs: []AggSpec{
				{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
				{Name: "db", Op: AggCountDistinct, Expr: Field("CodeB")},
				{Name: "sum_str", Op: AggSum, Expr: Field("Payload")},
			},
		},
	}, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
		MaxScanDocs:   numParts * rowsPerPart,
		OmitRowID:     true,
	})
	if err != nil {
		t.Fatalf("compile unsupported sibling agg: %v", err)
	}
	hitsBefore := roaringCountDistinctExecHits.Load()
	unsupRes, err := cpUnsupportedSib.Execute(ctx)
	if err != nil {
		t.Fatalf("expected unsupported sibling agg with exact MaxScanDocs=%d to succeed via fallback without double-scan, got %v", numParts*rowsPerPart, err)
	}
	if len(unsupRes.Rows) != 320 {
		t.Fatalf("expected 320 groups from fallback, got %d", len(unsupRes.Rows))
	}
	if roaringCountDistinctExecHits.Load() != hitsBefore {
		t.Fatalf("expected unsupported sibling agg to bypass Roaring at compile time")
	}

	// 7. True Roaring bitmap (> 64 ordinals per group per worker) Phase-2 parallel
	// union tight-budget test + pre-allocation reservation checks (dict strings,
	// single/composite GROUP BY keys, large string MIN/MAX, single-worker float
	// SUM/AVG cancellation fallback, uint64 > MaxInt64 under MaxScanDocs, and
	// tight-budget full ORDER BY / unsorted string finalization).
	t.Run("roaring_bitmap_union_and_prealloc_reservations", func(t *testing.T) {
		// Direct unit check on unionSetsChargedTake with > 64-ordinal Roaring bitmaps:
		// Phase-2 bitmap union must reject tight budgets before allocating union result.
		var usedU, peakU atomic.Int64
		s1Vals := make([]uint32, 200)
		s2Vals := make([]uint32, 200)
		for i := 0; i < 200; i++ {
			s1Vals[i] = uint32(i * 2)
			s2Vals[i] = uint32(i*2 + 1)
		}
		set1, mem1, err := buildSortedU32Charged(s1Vals, &usedU, &peakU, 1<<20)
		if err != nil {
			t.Fatalf("build set1: %v", err)
		}
		set2, mem2, err := buildSortedU32Charged(s2Vals, &usedU, &peakU, 1<<20)
		if err != nil {
			t.Fatalf("build set2: %v", err)
		}
		// Tight limit equal to current usedU must fail inside unionSetsChargedTake and clean up sets to 0 used bytes.
		tightLimit := usedU.Load() + 1
		if _, _, uerr := unionSetsChargedTake(set1, mem1, set2, mem2, &usedU, &peakU, tightLimit); !errors.Is(uerr, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded during >64-ordinal Roaring bitmap union, got %v", uerr)
		}
		if usedU.Load() != 0 {
			t.Fatalf("expected leaked union bytes == 0 after union OOM, got %d", usedU.Load())
		}

		// End-to-end >64-ordinal multi-part Roaring bitmap union + tight finalization tests.
		const r2ColName = "test_roaring_r2_reservations"
		r2Cols := []collections.ColumnStoreColumn{
			{Name: "IntKey", Path: "IntKey", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "StrKey", Path: "StrKey", ValueType: collections.ColumnStoreValueString, Dictionary: false, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "CodeA", Path: "CodeA", ValueType: collections.ColumnStoreValueUint16, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "CodeB", Path: "CodeB", ValueType: collections.ColumnStoreValueUint16, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "DistStr", Path: "DistStr", ValueType: collections.ColumnStoreValueString, Dictionary: false, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "BigSibStr", Path: "BigSibStr", ValueType: collections.ColumnStoreValueString, Dictionary: false, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "FltCancel", Path: "FltCancel", ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "BigU64", Path: "BigU64", ValueType: collections.ColumnStoreValueUint64, Owner: collections.TypedStorageOwnerColumnPart},
		}
		r2Mgr, r2Col, r2Cleanup := openRoaringDistinctTestCollection(t, r2ColName, r2Cols)
		defer r2Cleanup()

		bigPad := strings.Repeat("Z", 12<<10) // 12 KiB string payload
		for p := 0; p < 4; p++ {
			const nRows = 600
			ids := make([][]byte, nRows)
			docs := make([][]byte, nRows)
			for j := 0; j < nRows; j++ {
				// 3 groups (0, 1, 2) + NULL so each group gets ~200 rows per part (> 64 distinct ordinals per worker!).
				g := j % 3
				ord := p*150 + (j / 3) // 200 distinct ordinals per part, overlapping across parts -> ~650 distinct per group
				flt := 1.0
				if p == 0 && j == 0 {
					flt = 1e308
				} else if p == 0 && j == 3 {
					flt = -1e308
				} else if p == 0 && j == nRows-1 {
					flt = 1e308
				} else if p == 1 && j == nRows-1 {
					flt = -1e308
				}
				u64Val := uint64(42)
				if p == 3 && j == nRows-1 {
					u64Val = uint64(math.MaxInt64) + 999
				}
				ids[j] = []byte(fmt.Sprintf("r2_%02d_%04d", p, j))
				if j == nRows-1 {
					docs[j] = []byte(fmt.Sprintf(
						`{"IntKey":null,"StrKey":null,"CodeA":%d,"CodeB":%d,"DistStr":"ds-%04d-%s","BigSibStr":"sib-%04d-%s","FltCancel":%g,"BigU64":%d}`,
						ord, ord+10, ord%40, bigPad[:512], j%8, bigPad, flt, u64Val,
					))
				} else {
					docs[j] = []byte(fmt.Sprintf(
						`{"IntKey":%d,"StrKey":"sk-%02d-%s","CodeA":%d,"CodeB":%d,"DistStr":"ds-%04d-%s","BigSibStr":"sib-%04d-%s","FltCancel":%g,"BigU64":%d}`,
						g, g, bigPad[:2048], ord, ord+10, ord%40, bigPad[:512], j%8, bigPad, flt, u64Val,
					))
				}
			}
			if _, err := r2Col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("insert r2 part %d: %v", p, err)
			}
		}

		// (a) >64-ordinal multi-worker Roaring bitmap union parity:
		runRoaringABCompare(t, ctx, r2Col, r2Mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ik", Expr: Field("IntKey")}},
				Aggs: []AggSpec{
					{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
					{Name: "db", Op: AggCountDistinct, Expr: Field("CodeB")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "ik"}},
		}, 4, 32<<20, true, false)

		// (b) Dictionary string reservation before copy (16 KiB tight budget < big DistStr dictionary entries):
		cpDictOOM, err := Compile(r2Col, r2Mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ik", Expr: Field("IntKey")}},
				Aggs: []AggSpec{
					{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
					{Name: "ds", Op: AggCountDistinct, Expr: Field("DistStr")},
				},
			},
		}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 16 << 10, MaxScanDocs: 100_000, OmitRowID: true})
		if err != nil {
			t.Fatalf("compile dict OOM: %v", err)
		}
		if _, err := cpDictOOM.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on dictionary string reservation, got %v", err)
		}

		// (c) Single-string and composite-key reservation before copying keys:
		for _, keys := range [][]NamedExpr{
			{{Name: "sk", Expr: Field("StrKey")}},
			{{Name: "ik", Expr: Field("IntKey")}, {Name: "sk", Expr: Field("StrKey")}},
		} {
			cpKeyOOM, err := Compile(r2Col, r2Mgr, QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: keys,
					Aggs: []AggSpec{{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")}},
				},
			}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 6 << 10, MaxScanDocs: 100_000, OmitRowID: true})
			if err != nil {
				t.Fatalf("compile key OOM: %v", err)
			}
			if _, err := cpKeyOOM.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("expected ErrMemoryLimitExceeded on key reservation (keys=%d), got %v", len(keys), err)
			}
		}

		// (d) Large string MIN/MAX sibling aggregate with fixed-width int key & distinct column:
		cpSibStrOOM, err := Compile(r2Col, r2Mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ik", Expr: Field("IntKey")}},
				Aggs: []AggSpec{
					{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
					{Name: "mx", Op: AggMax, Expr: Field("BigSibStr")},
				},
			},
		}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 10 << 10, MaxScanDocs: 100_000, OmitRowID: true})
		if err != nil {
			t.Fatalf("compile sib str OOM: %v", err)
		}
		if _, err := cpSibStrOOM.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on string MIN/MAX arena reservation, got %v", err)
		}

		// (e) Single-worker (Workers=1) catastrophic float SUM/AVG cancellation fallback parity
		// (int key, NULL-only int key exercising ws.nullIntSibAggs, and bytes key):
		for _, tc := range []struct {
			filter *Expr
			keys   []NamedExpr
		}{
			{nil, []NamedExpr{{Name: "ik", Expr: Field("IntKey")}}},
			{IsNull(Field("IntKey")), []NamedExpr{{Name: "ik", Expr: Field("IntKey")}}},
			{nil, []NamedExpr{{Name: "sk", Expr: Field("StrKey")}}},
		} {
			runRoaringABCompare(t, ctx, r2Col, r2Mgr, QueryPlan{
				Filter: tc.filter,
				GroupBy: &GroupBySpec{
					Keys: tc.keys,
					Aggs: []AggSpec{
						{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
						{Name: "fs", Op: AggSum, Expr: Field("FltCancel")},
					},
				},
				OrderBy: []OrderBySpec{{Field: tc.keys[0].Name}},
			}, 1, 32<<20, false, false)
		}

		// (f) uint64 > MaxInt64 in part 3 under exact MaxScanDocs == 2400 (both as GROUP BY key and as WHERE filter)
		// must decline Roaring at compile time without double-scan:
		for _, planU64 := range []QueryPlan{
			{
				Filter: Gt(Field("CodeA"), Lit(Int64Value(-1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("BigU64")}},
					Aggs: []AggSpec{{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")}},
				},
				OrderBy: []OrderBySpec{{Field: "u"}},
			},
			{
				Filter: Gt(Field("BigU64"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ik", Expr: Field("IntKey")}},
					Aggs: []AggSpec{{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")}},
				},
				OrderBy: []OrderBySpec{{Field: "ik"}},
			},
		} {
			cpU64Cap, err := Compile(r2Col, r2Mgr, planU64, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxScanDocs: 2400, OmitRowID: true})
			if err != nil {
				t.Fatalf("compile u64 scan-cap: %v", err)
			}
			beforeU64Hits := roaringCountDistinctExecHits.Load()
			u64Res, err := cpU64Cap.Execute(ctx)
			if err != nil || len(safeRows(u64Res)) == 0 {
				t.Fatalf("expected uint64 > MaxInt64 with exact MaxScanDocs=2400 to succeed via fallback, got rows=%d err=%v", len(safeRows(u64Res)), err)
			}
			if roaringCountDistinctExecHits.Load() != beforeU64Hits {
				t.Fatalf("expected uint64 column under MaxScanDocs>0 to decline Roaring at compile time")
			}
		}

		// (g) Finalization remaining-budget enforcement for both full ORDER BY (no LIMIT) and unsorted string output:
		// Flush sync.Pool via runtime.GC() before probe & tight runs so warm pooled table capacities never skew peak deltas.
		for _, withOrder := range []bool{false, true} {
			var ob []OrderBySpec
			if withOrder {
				ob = []OrderBySpec{{Field: "sk", Desc: true}}
			}
			finPlan := QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "sk", Expr: Field("StrKey")}},
					Aggs: []AggSpec{
						{Name: "da", Op: AggCountDistinct, Expr: Field("CodeA")},
						{Name: "mx", Op: AggMax, Expr: Field("BigSibStr")},
					},
				},
				OrderBy: ob,
			}
			if withOrder {
				runRoaringABCompare(t, ctx, r2Col, r2Mgr, finPlan, 2, 32<<20, true, false)
			}
			runtime.GC()
			runtime.GC()
			cpProbe, err := Compile(r2Col, r2Mgr, finPlan, QueryOptions{
				NullSemantics: NullSemanticsSQL,
				Workers:       1,
				OmitRowID:     true,
			})
			if err != nil {
				t.Fatalf("compile fin probe (order=%v): %v", withOrder, err)
			}
			probeRes, err := cpProbe.Execute(ctx)
			if err != nil {
				t.Fatalf("exec fin probe (order=%v): %v", withOrder, err)
			}
			tightFinBudget := probeRes.Stats.MemoryBytesUsed - (24 << 10)
			if tightFinBudget < 16<<10 {
				t.Fatalf("unexpectedly small probe MemoryBytesUsed=%d (order=%v)", probeRes.Stats.MemoryBytesUsed, withOrder)
			}
			runtime.GC()
			runtime.GC()
			cpFinTight, err := Compile(r2Col, r2Mgr, finPlan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: tightFinBudget,
				MaxScanDocs:    100_000,
				OmitRowID:      true,
			})
			if err != nil {
				t.Fatalf("compile fin tight (order=%v): %v", withOrder, err)
			}
			finHitsBefore := roaringCountDistinctExecHits.Load()
			if _, err := cpFinTight.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("expected ErrMemoryLimitExceeded during finalization under %d B (peak=%d, order=%v), got %v", tightFinBudget, probeRes.Stats.MemoryBytesUsed, withOrder, err)
			}
			if roaringCountDistinctExecHits.Load() != finHitsBefore+1 {
				t.Fatalf("expected failure specifically inside finalizeRoaringDistinctGroups (order=%v, budget=%d)", withOrder, tightFinBudget)
			}
		}
	})
}

func safeRows(r *QueryResult) []Row {
	if r == nil {
		return nil
	}
	return r.Rows
}

func BenchmarkColumnarGroupByMultiCountDistinct(b *testing.B) {
	ctx := context.Background()
	const colName = "bench_roaring_multi_distinct"
	cols := []collections.ColumnStoreColumn{
		{Name: "RegionID", Path: "RegionID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "DeviceID", Path: "DeviceID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "SessionTag", Path: "SessionTag", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Metric", Path: "Metric", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(b, colName, cols)
	defer cleanup()

	// 500,000 rows across 10 parts (50,000 rows/part).
	const (
		numParts    = 10
		rowsPerPart = 50000
	)
	sessPool := make([]string, 4096)
	for i := range sessPool {
		sessPool[i] = fmt.Sprintf("sess-%05d", i)
	}
	for part := 0; part < numParts; part++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			row := part*rowsPerPart + j
			ids[j] = []byte(fmt.Sprintf("b%02d_%06d", part, j))
			docs[j] = []byte(fmt.Sprintf(
				`{"RegionID":%d,"DeviceID":%d,"SessionTag":%q,"Metric":%d}`,
				(row%128)+1,
				(row*37)%65536,
				sessPool[(j*13+part*97)&4095],
				(row%100)+1,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("insert part %d: %v", part, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
			Aggs: []AggSpec{
				{Name: "d_dev", Op: AggCountDistinct, Expr: Field("DeviceID")},
				{Name: "d_sess", Op: AggCountDistinct, Expr: Field("SessionTag")},
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "r", Desc: false}},
	}
	execOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 20,
		OmitRowID:      true,
	}

	b.Run("RoaringOrdinalSet", func(b *testing.B) {
		roaringCountDistinctForceDisable.Store(false)
		cp, err := Compile(col, mgr, plan, execOpts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 128 {
				b.Fatalf("exec: err=%v rows=%d", err, len(res.Rows))
			}
		}
	})

	b.Run("FallbackArenaGroupBy", func(b *testing.B) {
		roaringCountDistinctForceDisable.Store(true)
		defer roaringCountDistinctForceDisable.Store(false)
		cp, err := Compile(col, mgr, plan, execOpts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 128 {
				b.Fatalf("exec: err=%v rows=%d", err, len(res.Rows))
			}
		}
	})
}
