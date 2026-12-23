package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
