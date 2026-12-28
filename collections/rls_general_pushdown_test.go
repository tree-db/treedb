package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
)

func openGeneralRLSTestCol(t *testing.T, name string, extraMetaJSON string) (*CollectionManager, *Collection) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open durable backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})
	raw := fmt.Sprintf(`{"name": %q%s}`, name, extraMetaJSON)
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return mgr, col
}

func TestRLS_EnforceColumnarPushdown_SingleMultiOrgAndABAC(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_push_col", `, "options": {
		"column_sidecars": {
			"columns": [
				{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "dept", "path": "dept", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`)

	if _, err := col.InsertBatch(
		[][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","dept":"eng","amount":10}`),
			[]byte(`{"tenant_id":"t1","dept":"hr","amount":20}`),
			[]byte(`{"tenant_id":"t2","dept":"eng","amount":100}`),
			[]byte(`{"tenant_id":"t3","dept":"eng","amount":1000}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// 1. Legacy caller without EnforceRLS still fails closed.
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("without EnforceRLS: err=%v, want ErrColumnQueryPlanUnsupported", err)
	}

	// 2. EnforceRLS with single tenant (even WITHOUT projecting tenant_id!) sees only t1 rows.
	sumVisible := func(ctx context.Context) (count int, sum int64) {
		t.Helper()
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, b *ProjectedColumnBatch) error {
			if len(b.Columns) != 1 {
				t.Fatalf("callback saw %d columns, want 1 (hidden RLS col must be trimmed)", len(b.Columns))
			}
			for r := 0; r < b.Rows; r++ {
				if b.Visible != nil && !b.Visible[r] {
					continue
				}
				count++
				sum += b.Columns[0].Int64s[r]
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel(EnforceRLS): %v", err)
		}
		return count, sum
	}
	if c, s := sumVisible(ctxT1); c != 2 || s != 30 {
		t.Fatalf("single tenant t1: got count=%d sum=%d, want 2/30", c, s)
	}

	// 3. Multi-org principal (TenantIDs: [t1, t2]) sees t1 + t2, never t3.
	ctxMulti := WithPrincipal(context.Background(), Principal{TenantIDs: []string{"t1", "t2"}})
	if c, s := sumVisible(ctxMulti); c != 3 || s != 130 {
		t.Fatalf("multi-org [t1,t2]: got count=%d sum=%d, want 3/130", c, s)
	}

	// 4. Declarative ReadFilter (tenant AND dept == "eng") pushes straight into columnar scan!
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{{Field: "dept", Op: RLSPredicateEq, StrVal: "eng"}}, true
		},
	})
	if c, s := sumVisible(ctxMulti); c != 2 || s != 110 {
		t.Fatalf("declarative ReadFilter [t1,t2] & eng: got count=%d sum=%d, want 2/110", c, s)
	}

	// 5. ReadFilter returning ok=false fails closed with ErrRLSDenied.
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return nil, false
		},
	})
	if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("ReadFilter deny: err=%v, want ErrRLSDenied", err)
	}

	// 6. Opaque ReadPredicate closure still fails closed on columnar scan.
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ Principal, _ []byte) (bool, error) {
			return true, nil
		},
	})
	if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("opaque ReadPredicate: err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
}

func TestRLS_EnforceColumnarPushdown_PathShadowAndDuplicateIntSet(t *testing.T) {
	// Duplicate IntSet must not match a distinct set of equal length.
	a := ColumnZonePredicate{Column: "org", Op: ColumnZoneOpIn, IntSet: []int64{1, 1}}
	b := ColumnZonePredicate{Column: "org", Op: ColumnZoneOpIn, IntSet: []int64{1, 2}}
	if columnZonePredicatesEqual(a, b) || columnZonePredicatesEqual(b, a) {
		t.Fatalf("columnZonePredicatesEqual falsely equated {1,1} and {1,2}")
	}

	// Storage Name == "tenant_id" with Path == "public_tag" must fail closed (never shadow Path).
	_, col := openGeneralRLSTestCol(t, "rls_push_shadow", `, "options": {
		"column_sidecars": {
			"columns": [
				{"name": "tenant_id", "path": "public_tag", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("1")},
		[][]byte{[]byte(`{"public_tag":"t1","tenant_id":"t2","amount":999}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("shadowed path err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
}

func TestRLS_MultiOrgReadOnlyCannotMutate(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_multiorg_ro", "")
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","v":1}`),
			[]byte(`{"tenant_id":"t2","v":2}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxRO := WithPrincipal(context.Background(), Principal{TenantID: "t1", TenantIDs: []string{"t2"}})

	// Read is allowed for t2.
	if _, err := col.GetContext(ctxRO, []byte("d2")); err != nil {
		t.Fatalf("GetContext(t2 read-only): %v", err)
	}
	// Mutations on read-only t2 must be denied with ErrRLSDenied.
	if _, err := col.DeleteDocumentContext(ctxRO, []byte("d2")); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("DeleteDocumentContext(t2 read-only) err=%v, want ErrRLSDenied", err)
	}
	if _, err := col.DeleteBatchContext(ctxRO, [][]byte{[]byte("d2")}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("DeleteBatchContext(t2 read-only) err=%v, want ErrRLSDenied", err)
	}
	if _, err := col.ReplaceContext(ctxRO, []byte("d2"), []byte(`{"tenant_id":"t1","v":99}`)); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("ReplaceContext(move t2->t1) err=%v, want ErrRLSDenied", err)
	}
	if _, _, err := col.UpdateContext(ctxRO, []byte("d2"), func(_ []byte) ([]byte, bool, error) {
		return []byte(`{"tenant_id":"t1","v":99}`), true, nil
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("UpdateContext(move t2->t1) err=%v, want ErrRLSDenied", err)
	}
}

func TestRLS_PreFilterCallbacksReceiveMaskedVisibilityAndTrimmedColumns(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_prefilter_mask", `, "options": {
		"column_sidecars": {
			"columns": [
				{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "region", "path": "region", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("b1"), []byte("a2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","region":"us","amount":10}`),
			[]byte(`{"tenant_id":"t2","region":"us","amount":999}`),
			[]byte(`{"tenant_id":"t1","region":"eu","amount":20}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})

	checkVisibleAmounts := func(label string, b *ProjectedColumnBatch) {
		t.Helper()
		if len(b.Columns) != 1 {
			t.Fatalf("%s: got %d columns, want 1 (policy column must not leak)", label, len(b.Columns))
		}
		for r := 0; r < b.Rows; r++ {
			if b.Visible != nil && !b.Visible[r] {
				continue
			}
			if b.Columns[0].Int64s[r] == 999 {
				t.Fatalf("%s: leaked unauthorized tenant row amount=999 at row=%d", label, r)
			}
		}
	}

	var preFilterSum int64
	if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{
		EnforceRLS:       true,
		PreFilterColumns: []string{"amount"},
		PreFilter: func(_ int, b *ProjectedColumnBatch, _ []bool) (bool, error) {
			checkVisibleAmounts("PreFilter", b)
			return true, nil
		},
	}, func(_ int, b *ProjectedColumnBatch) error {
		for r := 0; r < b.Rows; r++ {
			if b.Visible != nil && !b.Visible[r] {
				continue
			}
			preFilterSum += b.Columns[0].Int64s[r]
		}
		return nil
	}); err != nil {
		t.Fatalf("PreFilter scan: %v", err)
	}
	if preFilterSum != 30 {
		t.Fatalf("PreFilter sum=%d, want 30", preFilterSum)
	}

	var granuleSum int64
	if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{
		EnforceRLS:       true,
		PreFilterColumns: []string{"amount"},
		PreFilterGranule: func(_ int, b *ProjectedColumnBatch) (bool, error) {
			checkVisibleAmounts("PreFilterGranule", b)
			return true, nil
		},
	}, func(_ int, b *ProjectedColumnBatch) error {
		for r := 0; r < b.Rows; r++ {
			if b.Visible != nil && !b.Visible[r] {
				continue
			}
			granuleSum += b.Columns[0].Int64s[r]
		}
		return nil
	}); err != nil {
		t.Fatalf("PreFilterGranule scan: %v", err)
	}
	if granuleSum != 30 {
		t.Fatalf("PreFilterGranule sum=%d, want 30", granuleSum)
	}
}

func TestRLS_CustomWriteCheckReplacementOnlyAndWritePreimageCheck(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_write_preimage_hook", "")
	if _, err := col.Insert([]byte("legacy"), []byte(`{"tenant_id":"t1","status":"invalid_legacy"}`)); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	writeCheckCalls := 0
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		WriteCheck: func(_ context.Context, p Principal, doc []byte) error {
			writeCheckCalls++
			if !strings.Contains(string(doc), `"status":"valid"`) {
				return ErrRLSDenied
			}
			tenant, ok := extractRLSTenantValue(doc, DocumentFormatJSON, "tenant_id")
			if !ok || tenant != p.TenantID {
				return ErrRLSDenied
			}
			return nil
		},
	})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})

	// Repairing a legacy row that fails WriteCheck must succeed because
	// WriteCheck validates replacements only (not preimages).
	if matched, err := col.ReplaceContext(ctxT1, []byte("legacy"), []byte(`{"tenant_id":"t1","status":"valid"}`)); err != nil || !matched {
		t.Fatalf("ReplaceContext repair legacy: matched=%v err=%v", matched, err)
	}
	if writeCheckCalls != 1 {
		t.Fatalf("WriteCheck called %d times on ReplaceContext, want 1 (replacement only)", writeCheckCalls)
	}

	// No-op update and delete must NOT invoke custom WriteCheck.
	if _, _, err := col.UpdateContext(ctxT1, []byte("legacy"), func(cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}); err != nil {
		t.Fatalf("UpdateContext no-op: %v", err)
	}
	if err := col.DeleteContext(ctxT1, []byte("legacy")); err != nil {
		t.Fatalf("DeleteContext: %v", err)
	}
	if writeCheckCalls != 1 {
		t.Fatalf("WriteCheck called %d times after no-op update + delete, want 1", writeCheckCalls)
	}

	// Opt-in WritePreimageCheck IS enforced on Delete/Update/Replace preimages.
	if _, err := col.InsertContext(ctxT1, []byte("locked"), []byte(`{"tenant_id":"t1","status":"valid","locked":true}`)); err != nil {
		t.Fatalf("insert locked: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		WritePreimageCheck: func(_ context.Context, _ Principal, doc []byte) error {
			if strings.Contains(string(doc), `"locked":true`) {
				return ErrRLSDenied
			}
			return nil
		},
	})
	if _, err := col.DeleteDocumentContext(ctxT1, []byte("locked")); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("DeleteDocumentContext(locked) err=%v, want ErrRLSDenied", err)
	}

	// Custom replacement-only WriteCheck must NOT waive default preimage
	// ownership for read-only TenantIDs memberships.
	if _, err := col.InsertContext(WithPrincipal(context.Background(), Principal{TenantID: "t2"}), []byte("ro_t2"), []byte(`{"tenant_id":"t2","status":"valid"}`)); err != nil {
		t.Fatalf("insert ro_t2: %v", err)
	}
	roWriteCheckCalls := 0
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		WriteCheck: func(_ context.Context, _ Principal, _ []byte) error {
			roWriteCheckCalls++
			return nil
		},
	})
	ctxRO := WithPrincipal(context.Background(), Principal{TenantID: "t1", TenantIDs: []string{"t2"}})
	if _, err := col.DeleteDocumentContext(ctxRO, []byte("ro_t2")); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("DeleteDocumentContext(ro_t2 with custom WriteCheck) err=%v, want ErrRLSDenied", err)
	}
	if _, err := col.ReplaceContext(ctxRO, []byte("ro_t2"), []byte(`{"tenant_id":"t1","status":"valid"}`)); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("ReplaceContext(ro_t2->t1 with custom WriteCheck) err=%v, want ErrRLSDenied", err)
	}
	if roWriteCheckCalls != 1 {
		// Only ReplaceContext validates the replacement doc; DeleteDocumentContext must not invoke WriteCheck.
		t.Fatalf("roWriteCheckCalls=%d, want 1", roWriteCheckCalls)
	}
}

func TestRLS_ChangeStream_TenantIDsOnlyPrincipal(t *testing.T) {
	mgr, col := openGeneralRLSTestCol(t, "rls_cs_tids", "")
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxSub := WithPrincipal(context.Background(), Principal{TenantIDs: []string{"t2"}})
	cs, err := mgr.Watch(ctxSub, WatchOptions{Collection: "rls_cs_tids"})
	if err != nil {
		t.Fatalf("Watch(TenantIDs-only): %v", err)
	}
	defer func() { _ = cs.Close() }()

	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})
	if _, err := col.InsertContext(ctxAdmin, []byte("d3"), []byte(`{"tenant_id":"t3","v":3}`)); err != nil {
		t.Fatalf("insert t3: %v", err)
	}
	if _, err := col.InsertContext(ctxAdmin, []byte("d2"), []byte(`{"tenant_id":"t2","v":2}`)); err != nil {
		t.Fatalf("insert t2: %v", err)
	}

	ev, err := cs.Next(context.Background())
	if err != nil {
		t.Fatalf("cs.Next: %v", err)
	}
	if string(ev.DocumentID) != "d2" {
		t.Fatalf("cs.Next got doc=%q, want d2 (must skip unauthorized t3)", string(ev.DocumentID))
	}
}

func TestRLS_CoveringIndexRejectsEmptyRangeBoundForTenantIDsOnlyPrincipal(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_cov_empty_range", `, "indexes": [{"name": "idx_tenant", "field": "tenant_id", "value_type": "string"}]`)
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxOnlyIDs := WithPrincipal(context.Background(), Principal{TenantIDs: []string{"t1"}})
	_, err := col.RunCoveringIndexQuery(ctxOnlyIDs, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Lower:     IndexRangeBound{Value: "", Inclusive: true},
		Upper:     IndexRangeBound{Value: "", Inclusive: true},
	})
	if !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("empty range bound err=%v, want ErrRLSDenied", err)
	}
}

func TestRLS_DictCallbacksDisabledForNonBypassScans(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_dict_cb_disabled", `, "options": {
		"column_sidecars": {
			"columns": [
				{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "secret", "path": "secret", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","secret":"t1-only","amount":10}`),
			[]byte(`{"tenant_id":"t2","secret":"t2-secret","amount":100}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	for _, tc := range []struct {
		name     string
		preCols  []string
		zeroCopy bool
		preGran  bool
	}{
		{name: "initial_no_prefilter"},
		{name: "deferred_part_prefilter", preCols: []string{"amount"}},
		{name: "zero_copy_granule_prefilter", preCols: []string{"amount"}, zeroCopy: true, preGran: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			partDictCalls := 0
			granDictCalls := 0
			gotSum := int64(0)
			opts := ColumnarBatchScanOptions{
				EnforceRLS:               true,
				Workers:                  1,
				PreFilterColumns:         tc.preCols,
				ZeroCopyGranules:         tc.zeroCopy,
				GranuleDictColFilterCols: []string{"secret"},
				PartDictFilter: func(_ int, _, _ uint64, _ int, _ func(string) (ProjectedColumnSlice, bool)) bool {
					partDictCalls++
					return true
				},
				GranuleDictColFilter: func(_ int, _, _ uint64, _ int, _ *ProjectedColumnSlice, _ []bool) bool {
					granDictCalls++
					return true
				},
			}
			if tc.preGran {
				opts.PreFilterGranule = func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil }
			} else if len(tc.preCols) > 0 {
				opts.PreFilter = func(_ int, _ *ProjectedColumnBatch, _ []bool) (bool, error) { return true, nil }
			}
			if _, err := col.ScanProjectedColumnsParallel(ctxT1, []string{"secret", "amount"}, opts, func(_ int, b *ProjectedColumnBatch) error {
				for r := 0; r < b.Rows; r++ {
					if b.Visible != nil && !b.Visible[r] {
						continue
					}
					gotSum += b.Columns[1].Int64s[r]
				}
				return nil
			}); err != nil {
				t.Fatalf("non-bypass scan: %v", err)
			}
			if partDictCalls != 0 || granDictCalls != 0 {
				t.Fatalf("expected raw dict callbacks disabled on non-bypass RLS scan, got partDictCalls=%d granDictCalls=%d", partDictCalls, granDictCalls)
			}
			if gotSum != 10 {
				t.Fatalf("non-bypass gotSum=%d want 10", gotSum)
			}

			// Bypass principal retains PartDictFilter pruning hook and sees both tenants.
			partDictCalls = 0
			gotSum = 0
			if _, err := col.ScanProjectedColumnsParallel(ctxBypass, []string{"secret", "amount"}, opts, func(_ int, b *ProjectedColumnBatch) error {
				for r := 0; r < b.Rows; r++ {
					if b.Visible != nil && !b.Visible[r] {
						continue
					}
					gotSum += b.Columns[1].Int64s[r]
				}
				return nil
			}); err != nil {
				t.Fatalf("bypass scan: %v", err)
			}
			if partDictCalls == 0 || gotSum != 110 {
				t.Fatalf("bypass scan expected partDictCalls>0 and sum=110, got partDictCalls=%d sum=%d", partDictCalls, gotSum)
			}
		})
	}
}
