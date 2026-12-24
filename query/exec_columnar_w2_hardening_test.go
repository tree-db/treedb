package query

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func w2HardeningCapturePreFilterStats(t *testing.T, fn func()) collections.ColumnarBatchScanStats {
	t.Helper()
	var captured collections.ColumnarBatchScanStats
	cb := func(s collections.ColumnarBatchScanStats) {
		captured.PartsTotal += s.PartsTotal
		captured.PartsPruned += s.PartsPruned
		captured.GranulesScanned += s.GranulesScanned
		captured.GranulesPruned += s.GranulesPruned
		captured.PreFilterPartsPruned += s.PreFilterPartsPruned
		captured.PreFilterGranulesPruned += s.PreFilterGranulesPruned
		captured.AlwaysTrueParts += s.AlwaysTrueParts
		captured.SkippedFilterOnlyColParts += s.SkippedFilterOnlyColParts
		captured.RowsScanned += s.RowsScanned
		captured.VisibleRows += s.VisibleRows
	}
	prev := columnarPreFilterStatsHook.Swap(&cb)
	defer columnarPreFilterStatsHook.Store(prev)
	fn()
	return captured
}

func w2HardeningOpenDB(tb testing.TB) (*collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func w2HardeningAssertRowsMatch(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if string(got[i].ID) != string(want[i].ID) {
			t.Fatalf("%s: row[%d] ID mismatch: got=%q want=%q", label, i, got[i].ID, want[i].ID)
		}
		if len(want[i].Document) > 0 || len(got[i].Document) > 0 {
			var gDoc, wDoc map[string]any
			if err := json.Unmarshal(got[i].Document, &gDoc); err != nil {
				t.Fatalf("%s: row[%d] unmarshal got doc: %v", label, i, err)
			}
			if err := json.Unmarshal(want[i].Document, &wDoc); err != nil {
				t.Fatalf("%s: row[%d] unmarshal want doc: %v", label, i, err)
			}
			gb, _ := json.Marshal(gDoc)
			wb, _ := json.Marshal(wDoc)
			if string(gb) != string(wb) {
				t.Fatalf("%s: row[%d] document mismatch:\n  got=%s\n  want=%s", label, i, gb, wb)
			}
		}
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row[%d] values len mismatch: got=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for vi := range want[i].Values {
			gv, wv := got[i].Values[vi], want[i].Values[vi]
			if gv.Kind == KindBytes && wv.Kind == KindBytes {
				var gDoc, wDoc map[string]any
				if json.Unmarshal(gv.Bytes, &gDoc) == nil && json.Unmarshal(wv.Bytes, &wDoc) == nil {
					gb, _ := json.Marshal(gDoc)
					wb, _ := json.Marshal(wDoc)
					if string(gb) != string(wb) {
						t.Fatalf("%s: row[%d].Values[%d] json mismatch:\n  got=%s\n  want=%s", label, i, vi, gb, wb)
					}
					continue
				}
			}
			gb, _ := json.Marshal(gv)
			wb, _ := json.Marshal(wv)
			if string(gb) != string(wb) {
				t.Fatalf("%s: row[%d].Values[%d] mismatch:\n  got=%s\n  want=%s", label, i, vi, gb, wb)
			}
		}
	}
}

func w2HardeningCreateColumnarCollection(
	tb testing.TB,
	mgr *collections.CollectionManager,
	name string,
	cols []collections.ColumnStoreColumn,
) *collections.Collection {
	tb.Helper()
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:  collections.DocumentFormatJSON,
		Columns:         cols,
		RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:  collections.ColumnStoreProfileBenchmarkRelaxed,
	})
	if err != nil {
		tb.Fatalf("NewColumnCollectionOptions(%s): %v", name, err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
		tb.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		tb.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

// TestExecColumnarW2Hardening_SemiJoinCrossNamespaceCollision verifies that
// tryLookupColumnarSemiJoin fails closed (returning handled=false so applyLookup
// falls back to parallel row scan) in an order-independent manner whenever
// ForeignField or any ForeignFields entry has a cross-namespace Name/Path
// collision or duplicate Path declaration, while preserving the columnar fast
// path (PrimaryDocsRead == 0 on foreign scan) for clean aliased schemas.
func TestExecColumnarW2Hardening_SemiJoinCrossNamespaceCollision(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := w2HardeningOpenDB(t)
	defer cleanup()

	// Local collection with 4 small homogeneous keys (eligible for columnar semi-join).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w2h_local"}); err != nil {
		t.Fatalf("CreateCollection w2h_local: %v", err)
	}
	localCol, err := mgr.OpenCollection("w2h_local")
	if err != nil {
		t.Fatalf("OpenCollection w2h_local: %v", err)
	}
	localIDs := [][]byte{[]byte("l1"), []byte("l2"), []byte("l3"), []byte("l4")}
	localDocs := [][]byte{
		[]byte(`{"seq":1,"ref_id":10,"ref_str":"k10"}`),
		[]byte(`{"seq":2,"ref_id":20,"ref_str":"k20"}`),
		[]byte(`{"seq":3,"ref_id":30,"ref_str":"k30"}`),
		[]byte(`{"seq":4,"ref_id":99,"ref_str":"k99"}`),
	}
	if _, err := localCol.InsertBatch(localIDs, localDocs); err != nil {
		t.Fatalf("local InsertBatch: %v", err)
	}

	// Build foreign documents with distinct real values vs decoy values at colliding names/paths.
	const foreignCount = 40
	fIDs := make([][]byte, foreignCount)
	fDocs := make([][]byte, foreignCount)
	for i := 0; i < foreignCount; i++ {
		fk := int64((i + 1) * 10)
		doc := map[string]any{
			"fk":         fk,
			"fk_phys":    fk + 5000,
			"decoy_path": fk + 7000,
			"fk_str":     fmt.Sprintf("k%d", fk),
			"fk_sphys":   fmt.Sprintf("decoy-%d", fk),
			"label":      fmt.Sprintf("real-label-%d", fk),
			"lbl_phys":   fmt.Sprintf("DECOY-LABEL-%d", fk),
			"extra_col":  fmt.Sprintf("extra-%d", fk),
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal foreign doc %d: %v", i, err)
		}
		fIDs[i] = []byte(fmt.Sprintf("f-%03d", i))
		fDocs[i] = raw
	}

	// Non-columnar reference foreign collection.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w2h_foreign_row"}); err != nil {
		t.Fatalf("CreateCollection w2h_foreign_row: %v", err)
	}
	rowForeign, err := mgr.OpenCollection("w2h_foreign_row")
	if err != nil {
		t.Fatalf("OpenCollection w2h_foreign_row: %v", err)
	}
	if _, err := rowForeign.InsertBatch(fIDs, fDocs); err != nil {
		t.Fatalf("rowForeign InsertBatch: %v", err)
	}

	runLookup := func(foreignName, localField, foreignField string, foreignFields []string) (*QueryResult, error) {
		plan := QueryPlan{
			Lookup: &LookupSpec{
				ForeignCollection: foreignName,
				LocalField:        localField,
				ForeignField:      foreignField,
				ForeignFields:     foreignFields,
				As:                "joined",
				JoinKind:          JoinLeft,
			},
			OrderBy: []OrderBySpec{{Field: "seq", Desc: false}},
		}
		cp, err := Compile(localCol, mgr, plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       2,
		})
		if err != nil {
			return nil, err
		}
		return cp.Execute(ctx)
	}

	wantIntRes, err := runLookup("w2h_foreign_row", "ref_id", "fk", []string{"label"})
	if err != nil {
		t.Fatalf("reference int lookup failed: %v", err)
	}
	wantStrRes, err := runLookup("w2h_foreign_row", "ref_str", "fk_str", []string{"label"})
	if err != nil {
		t.Fatalf("reference string lookup failed: %v", err)
	}

	reverseCols := func(in []collections.ColumnStoreColumn) []collections.ColumnStoreColumn {
		out := make([]collections.ColumnStoreColumn, len(in))
		for i := range in {
			out[len(in)-1-i] = in[i]
		}
		return out
	}

	// Part A.1: End-to-end join on live collections with mixed-owner
	// (TypedStorageOwnerColumnPart + TypedStorageOwnerRowAsset) cross-namespace
	// collisions in both forward and reverse declaration order, plus a clean
	// aliased schema that must keep using the columnar fast path.
	type e2eCase struct {
		name          string
		localField    string
		foreignField  string
		foreignFields []string
		wantRes       *QueryResult
		colsForward   []collections.ColumnStoreColumn
		expectHandled bool
	}
	e2eCases := []e2eCase{
		{
			name:          "E2E_ForeignField_NameCollidesWithOtherPath",
			localField:    "ref_id",
			foreignField:  "fk",
			foreignFields: []string{"label"},
			wantRes:       wantIntRes,
			colsForward: []collections.ColumnStoreColumn{
				{Name: "fk_phys", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "other_row", Path: "fk_phys", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerRowAsset},
				{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
			expectHandled: false,
		},
		{
			name:          "E2E_ForeignField_PathCollidesWithOtherName",
			localField:    "ref_id",
			foreignField:  "fk",
			foreignFields: []string{"label"},
			wantRes:       wantIntRes,
			colsForward: []collections.ColumnStoreColumn{
				{Name: "fk", Path: "decoy_path", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerRowAsset},
				{Name: "real_fk_phys", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
			expectHandled: false,
		},
		{
			name:          "E2E_StringForeignField_NameCollidesWithOtherPath",
			localField:    "ref_str",
			foreignField:  "fk_str",
			foreignFields: []string{"label"},
			wantRes:       wantStrRes,
			colsForward: []collections.ColumnStoreColumn{
				{Name: "fk_sphys", Path: "fk_str", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "other_srow", Path: "fk_sphys", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerRowAsset},
				{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
			expectHandled: false,
		},
		{
			name:          "E2E_ForeignFields_PayloadNameCollidesWithOtherPath",
			localField:    "ref_id",
			foreignField:  "fk",
			foreignFields: []string{"label"},
			wantRes:       wantIntRes,
			colsForward: []collections.ColumnStoreColumn{
				{Name: "fk", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "lbl_phys", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "decoy_lbl_row", Path: "lbl_phys", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerRowAsset},
			},
			expectHandled: false,
		},
		{
			name:          "E2E_ForeignFields_PayloadPathCollidesWithOtherName",
			localField:    "ref_id",
			foreignField:  "fk",
			foreignFields: []string{"label"},
			wantRes:       wantIntRes,
			colsForward: []collections.ColumnStoreColumn{
				{Name: "fk", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "label", Path: "extra_col", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerRowAsset},
				{Name: "real_lbl_phys", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
			expectHandled: false,
		},
		{
			// Clean non-colliding aliased columns (Name != Path) MUST continue taking the columnar semi-join fast path.
			name:          "E2E_CleanAliasedColumns_UsesColumnarFastPath",
			localField:    "ref_id",
			foreignField:  "fk",
			foreignFields: []string{"label"},
			wantRes:       wantIntRes,
			colsForward: []collections.ColumnStoreColumn{
				{Name: "fk_clean_store", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "lbl_clean_store", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
			expectHandled: true,
		},
	}

	for ci, tc := range e2eCases {
		for _, order := range []struct {
			suffix string
			cols   []collections.ColumnStoreColumn
		}{
			{"forward", tc.colsForward},
			{"reverse", reverseCols(tc.colsForward)},
		} {
			t.Run(tc.name+"/"+order.suffix, func(t *testing.T) {
				colName := fmt.Sprintf("w2h_f_%d_%s", ci, order.suffix)
				fCol := w2HardeningCreateColumnarCollection(t, mgr, colName, order.cols)
				if _, err := fCol.InsertBatch(fIDs, fDocs); err != nil {
					t.Fatalf("InsertBatch %s: %v", colName, err)
				}
				if err := fCol.Flush(); err != nil {
					t.Fatalf("Flush %s: %v", colName, err)
				}

				spec := &LookupSpec{
					ForeignCollection: colName,
					LocalField:        tc.localField,
					ForeignField:      tc.foreignField,
					ForeignFields:     tc.foreignFields,
					As:                "joined",
					JoinKind:          JoinLeft,
				}
				var uniqueKeys []Value
				if tc.localField == "ref_str" {
					uniqueKeys = []Value{StringValue("k10"), StringValue("k20"), StringValue("k30")}
				} else {
					uniqueKeys = []Value{Int64Value(10), Int64Value(20), Int64Value(30)}
				}
				cpDirect := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
				var directStats ExecutionStats
				_, handled, directErr := cpDirect.tryLookupColumnarSemiJoin(
					ctx, fCol, fCol.MetaView(), spec, uniqueKeys,
					func(Value) bool { return true },
					false, collections.RLSResolvedRead{}, 2, 0, 0, &directStats,
				)
				if directErr != nil {
					t.Fatalf("tryLookupColumnarSemiJoin error: %v", directErr)
				}
				if handled != tc.expectHandled {
					t.Fatalf("tryLookupColumnarSemiJoin handled=%v want=%v", handled, tc.expectHandled)
				}

				gotRes, err := runLookup(colName, tc.localField, tc.foreignField, tc.foreignFields)
				if err != nil {
					t.Fatalf("runLookup(%s): %v", colName, err)
				}
				w2HardeningAssertRowsMatch(t, tc.name+"/"+order.suffix, gotRes.Rows, tc.wantRes.Rows)
				if tc.expectHandled {
					if gotRes.Stats.PrimaryDocsRead != int64(len(localIDs)) {
						t.Fatalf("expected columnar semi-join PrimaryDocsRead=%d (0 foreign docs), got %d", len(localIDs), gotRes.Stats.PrimaryDocsRead)
					}
				} else {
					if gotRes.Stats.PrimaryDocsRead <= int64(len(localIDs)) {
						t.Fatalf("expected fallback row scan PrimaryDocsRead > %d, got %d", len(localIDs), gotRes.Stats.PrimaryDocsRead)
					}
				}
			})
		}
	}

	// Part A.2: Direct tryLookupColumnarSemiJoin unit checks where BOTH colliding
	// columns have TypedStorageOwnerColumnPart in foreignMeta (defending against
	// legacy/evolved metadata regardless of write-path adapter validation), in
	// both forward and reverse order.
	baseCol := w2HardeningCreateColumnarCollection(t, mgr, "w2h_meta_base", []collections.ColumnStoreColumn{
		{Name: "fk_phys", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "lbl_phys", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	})
	if _, err := baseCol.InsertBatch(fIDs, fDocs); err != nil {
		t.Fatalf("InsertBatch w2h_meta_base: %v", err)
	}
	if err := baseCol.Flush(); err != nil {
		t.Fatalf("Flush w2h_meta_base: %v", err)
	}

	metaCases := []struct {
		name string
		cols []collections.ColumnStoreColumn
	}{
		{
			name: "ColPart_ForeignField_NameCollidesWithOtherPath",
			cols: []collections.ColumnStoreColumn{
				{Name: "fk_phys", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "other_phys", Path: "fk_phys", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "lbl_phys", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
		},
		{
			name: "ColPart_ForeignFields_NameCollidesWithOtherPath",
			cols: []collections.ColumnStoreColumn{
				{Name: "fk_phys", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "lbl_phys", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "other_lbl", Path: "lbl_phys", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
		},
		{
			name: "ColPart_DuplicatePath",
			cols: []collections.ColumnStoreColumn{
				{Name: "fk_phys", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "fk_dup", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "lbl_phys", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			},
		},
	}

	for _, mc := range metaCases {
		for _, order := range []struct {
			suffix string
			cols   []collections.ColumnStoreColumn
		}{
			{"forward", mc.cols},
			{"reverse", reverseCols(mc.cols)},
		} {
			t.Run("MetaCollision/"+mc.name+"/"+order.suffix, func(t *testing.T) {
				meta := baseCol.Meta()
				cfg := *meta.Options.ColumnStore
				cfg.Columns = append([]collections.ColumnStoreColumn(nil), order.cols...)
				meta.Options.ColumnStore = &cfg

				spec := &LookupSpec{
					ForeignCollection: meta.Name,
					LocalField:        "ref_id",
					ForeignField:      "fk",
					ForeignFields:     []string{"label"},
					As:                "joined",
					JoinKind:          JoinLeft,
				}
				cpDirect := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
				var directStats ExecutionStats
				_, handled, err := cpDirect.tryLookupColumnarSemiJoin(
					ctx, baseCol, meta, spec, []Value{Int64Value(10), Int64Value(20)},
					func(Value) bool { return true },
					false, collections.RLSResolvedRead{}, 2, 0, 0, &directStats,
				)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if handled {
					t.Fatalf("expected fail-closed handled=false for %s/%s, got handled=true", mc.name, order.suffix)
				}
			})
		}
	}
}

// TestExecColumnarW2Hardening_LateMatTopNResidualFilterParityAndPushdown verifies
// that execLateMaterializedTopNColumnar (Phase 1 of RouteLateMaterializedTopN)
// splits mixed filters via compileColumnarFastFilterSplit, preserves exact
// parity with non-columnar execution across fallible residuals, infallible
// residuals, filter-only columns, and IS NULL / IS NOT NULL variants under both
// NullSemanticsSQL and NullSemanticsMongo, while preserving isInfallibleTopNExpr
// safety for PREWHERE / zone pruning.
func TestExecColumnarW2Hardening_LateMatTopNResidualFilterParityAndPushdown(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := w2HardeningOpenDB(t)
	defer cleanup()

	cols := []collections.ColumnStoreColumn{
		{Name: "tenant_id", Path: "tenant_id", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "tag", Path: "tag", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "denom", Path: "denom", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "dept", Path: "dept", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "ts", Path: "ts", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_int", Path: "opt_int", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w2h_topn_row"}); err != nil {
		t.Fatalf("CreateCollection w2h_topn_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("w2h_topn_row")
	if err != nil {
		t.Fatalf("OpenCollection w2h_topn_row: %v", err)
	}
	colCol := w2HardeningCreateColumnarCollection(t, mgr, "w2h_topn_col", cols)

	// Insert 3 distinct parts:
	// - Part 0: homogeneous tenant_id="t1" (so tenant_id="t1" is zone-map always-true
	//   and exercises computeColumnarFilterOnlyColumns with residual columns!),
	//   plus tag in {0, 777, 1000}.
	// - Part 1 & Part 2: tenant_id in {"t0", "t2", "t3"} (never "t1") and
	//   tag in {0, 500, 1000} (zone-map range [0, 1000] includes 777, so ONLY PREWHERE
	//   prunes parts 1 & 2 for tag = 777!).
	const (
		numParts    = 3
		rowsPerPart = 1024
	)
	regions := []string{"us", "eu", "apac", "latam"}
	depts := []string{"eng", "sales", "ops", "fin", "sec"}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := p*rowsPerPart + i
			tenant := "t1"
			tag := int64(500)
			if p == 0 {
				switch {
				case i == 0:
					tag = 0
				case i == rowsPerPart-1:
					tag = 1000
				case i%16 == 0:
					tag = 777
				}
			} else {
				switch i % 3 {
				case 0:
					tenant = "t0"
				case 1:
					tenant = "t2"
				default:
					tenant = "t3"
				}
				if i == 0 {
					tag = 0
				} else if i == rowsPerPart-1 {
					tag = 1000
				}
			}
			amount := int64((id*37)%120 + 1)
			denom := int64((id*13)%40 + 1)
			if p == 1 && i == 5 {
				// denom=0 in a non-t1 part to verify fallible expressions do not activate PREWHERE.
				denom = 0
			}
			doc := map[string]any{
				"tenant_id": tenant,
				"tag":       tag,
				"amount":    amount,
				"denom":     denom,
				"region":    regions[(id*3)%len(regions)],
				"dept":      depts[(id*5)%len(depts)],
				"ts":        int64(1_700_000_000 + id*7),
				"cold_note": fmt.Sprintf("cold-payload-%05d", id),
			}
			// Nullable opt_str: ~1/3 present, ~1/3 explicit null, ~1/3 missing.
			switch id % 3 {
			case 0:
				doc["opt_str"] = fmt.Sprintf("s-%02d", id%11)
			case 1:
				doc["opt_str"] = nil
			}
			// Nullable opt_int: ~1/2 present, ~1/4 explicit null, ~1/4 missing.
			switch id % 4 {
			case 0, 1:
				doc["opt_int"] = int64(id % 50)
			case 2:
				doc["opt_int"] = nil
			}

			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal doc p=%d i=%d: %v", p, i, err)
			}
			ids[i] = []byte(fmt.Sprintf("doc-%06d", id))
			docs[i] = raw
		}
		for _, c := range []*collections.Collection{rowCol, colCol} {
			if _, err := c.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %s p=%d: %v", c.Name(), p, err)
			}
			if err := c.Flush(); err != nil {
				t.Fatalf("Flush %s p=%d: %v", c.Name(), p, err)
			}
		}
	}

	mulAmtDenom := &Expr{Kind: ExprBinary, BinOp: OpMul, Left: Field("amount"), Right: Field("denom")}
	selectStarDoc := []NamedExpr{{Name: "_doc", Expr: Field("_doc")}}

	type topNCase struct {
		name                   string
		filter                 *Expr
		postProject            []NamedExpr
		desc                   bool
		expectPrePruned        bool // under NullSemanticsSQL
		expectNoPrePruned      bool // fallible residual must never enable PREWHERE
		expectSkippedFilterCol bool // under NullSemanticsSQL: always-true fast col skipped while residual cols preserved
		expectNoSkippedFilter  bool // residual references fast col -> must not be marked filter-only
	}

	cases := []topNCase{
		{
			name:              "FallibleMixed_SelectStar",
			filter:            And(Eq(Field("tenant_id"), Lit(StringValue("t1"))), Gt(mulAmtDenom, Lit(Int64Value(2000)))),
			postProject:       selectStarDoc, // SELECT * (_doc) -> RouteLateMaterializedTopN
			desc:              true,
			expectNoPrePruned: true,
		},
		{
			name:   "FallibleMixed_NonColumnarPostProject",
			filter: And(Eq(Field("tag"), Lit(Int64Value(777))), Gt(mulAmtDenom, Lit(Int64Value(2000)))),
			postProject: []NamedExpr{
				{Name: "ts", Expr: Field("ts")},
				{Name: "cold_note", Expr: Field("cold_note")},
				{Name: "amount", Expr: Field("amount")},
			},
			desc:              true,
			expectNoPrePruned: true,
		},
		{
			name:                   "InfallibleMixed_TenantOrRegionDept_FilterOnly",
			filter:                 And(Eq(Field("tenant_id"), Lit(StringValue("t1"))), Or(Eq(Field("region"), Lit(StringValue("us"))), Eq(Field("dept"), Lit(StringValue("eng"))))),
			postProject:            selectStarDoc,
			desc:                   true,
			expectSkippedFilterCol: true,
		},
		{
			name:            "InfallibleMixed_TagPreWhereUnlock",
			filter:          And(Eq(Field("tag"), Lit(Int64Value(777))), Or(Eq(Field("region"), Lit(StringValue("us"))), Eq(Field("dept"), Lit(StringValue("eng"))))),
			postProject:     selectStarDoc,
			desc:            true,
			expectPrePruned: true,
		},
		{
			// Residual references the same column ("tenant_id") as the fast predicate;
			// collectCompiledExprSlots(re, nonFilterSlots) must prevent skipping it as filter-only.
			name:                  "InfallibleMixed_ResidualRefsFastColumn",
			filter:                And(Eq(Field("tenant_id"), Lit(StringValue("t1"))), Or(Eq(Field("tenant_id"), Field("region")), Eq(Field("dept"), Lit(StringValue("eng"))))),
			postProject:           selectStarDoc,
			desc:                  true,
			expectNoSkippedFilter: true,
		},
		{
			name:              "IsNull_FallibleMixed",
			filter:            And(IsNull(Field("opt_str")), Gt(mulAmtDenom, Lit(Int64Value(2000)))),
			postProject:       selectStarDoc,
			desc:              true,
			expectNoPrePruned: true,
		},
		{
			name:        "IsNotNull_InfallibleMixed",
			filter:      And(IsNotNull(Field("opt_int")), Or(Eq(Field("region"), Lit(StringValue("us"))), Eq(Field("dept"), Lit(StringValue("eng"))))),
			postProject: selectStarDoc,
			desc:        true,
		},
		{
			name:        "IsNull_InfallibleMixed_Asc",
			filter:      And(IsNull(Field("opt_int")), Or(Eq(Field("region"), Lit(StringValue("eu"))), Eq(Field("dept"), Lit(StringValue("ops"))))),
			postProject: selectStarDoc,
			desc:        false,
		},
		{
			name:              "IsNotNull_FallibleMixed_Asc",
			filter:            And(IsNotNull(Field("opt_str")), Gt(mulAmtDenom, Lit(Int64Value(2000)))),
			postProject:       selectStarDoc,
			desc:              false,
			expectNoPrePruned: true,
		},
	}

	for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s/%s", sem, tc.name), func(t *testing.T) {
				plan := QueryPlan{
					Filter:      tc.filter,
					PostProject: tc.postProject,
					OrderBy:     []OrderBySpec{{Field: "ts", Desc: tc.desc}},
					Limit:       10,
				}
				opts := QueryOptions{
					NullSemantics: sem,
					Workers:       2,
				}

				rowCP, err := Compile(rowCol, mgr, plan, opts)
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				wantRes, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}
				if len(wantRes.Rows) == 0 {
					t.Fatalf("test setup bug: expected non-empty result for %s/%s", sem, tc.name)
				}

				colCP, err := Compile(colCol, mgr, plan, opts)
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				if colCP.Explain().Route != RouteLateMaterializedTopN {
					t.Fatalf("expected Route=%s, got %s (notes=%v)", RouteLateMaterializedTopN, colCP.Explain().Route, colCP.Explain().Notes)
				}
				if len(colCP.lateMatColumnarCols) == 0 {
					t.Fatalf("expected lateMatColumnarCols to be populated for columnar Phase 1")
				}
				if len(colCP.lateMatColumnarFastFilter) != 0 {
					t.Fatalf("expected planner lateMatColumnarFastFilter to be empty for mixed filter, got %d", len(colCP.lateMatColumnarFastFilter))
				}

				var gotRes *QueryResult
				preStats := w2HardeningCapturePreFilterStats(t, func() {
					gotRes, err = colCP.Execute(ctx)
				})
				if err != nil {
					t.Fatalf("exec col: %v", err)
				}

				w2HardeningAssertRowsMatch(t, fmt.Sprintf("%s/%s", sem, tc.name), gotRes.Rows, wantRes.Rows)
				if gotRes.Stats.PrimaryDocsRead > int64(plan.Limit) {
					t.Fatalf("expected Phase 1 columnar scan with PrimaryDocsRead <= %d, got %d", plan.Limit, gotRes.Stats.PrimaryDocsRead)
				}
				if sem == NullSemanticsSQL && tc.expectPrePruned && preStats.PreFilterPartsPruned == 0 {
					t.Fatalf("expected infallible mixed filter to unlock PREWHERE part pruning (PreFilterPartsPruned > 0), got %+v", preStats)
				}
				if tc.expectNoPrePruned && preStats.PreFilterPartsPruned != 0 {
					t.Fatalf("fallible mixed filter must not enable PREWHERE part pruning, got %+v", preStats)
				}
				if sem == NullSemanticsSQL && tc.expectSkippedFilterCol && preStats.SkippedFilterOnlyColParts == 0 {
					t.Fatalf("expected infallible mixed filter to skip always-true filter-only column (SkippedFilterOnlyColParts > 0), got %+v", preStats)
				}
				if tc.expectNoSkippedFilter && preStats.SkippedFilterOnlyColParts != 0 {
					t.Fatalf("residual-referenced column must not be marked filter-only (SkippedFilterOnlyColParts == 0), got %+v", preStats)
				}
			})
		}
	}
}
