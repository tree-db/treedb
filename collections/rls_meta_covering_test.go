package collections

import (
	"context"
	"errors"
	"testing"

	treedb "treedb.dev"
)

func openColumnOnlyRLSTestCol(t *testing.T, name string, indexes []IndexDefinition, cols []ColumnStoreColumn) *Collection {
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
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    name,
		Indexes: indexes,
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNone,
				Columns:         cols,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return col
}

func TestRLS_PureTenantPartMetadataAggregates(t *testing.T) {
	col := openColumnOnlyRLSTestCol(t, "rls_pure_meta", nil, []ColumnStoreColumn{
		{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	})

	// Flush separate pure-tenant parts for t1 and t2.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","amount":10}`),
			[]byte(`{"tenant_id":"t1","amount":25}`),
		},
	); err != nil {
		t.Fatalf("insert t1: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush t1: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("b1"), []byte("b2")},
		[][]byte{
			[]byte(`{"tenant_id":"t2","amount":500}`),
			[]byte(`{"tenant_id":"t2","amount":700}`),
		},
	); err != nil {
		t.Fatalf("insert t2: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush t2: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxT3 := WithPrincipal(context.Background(), Principal{TenantID: "t3"})

	res, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1 pure parts): %v", err)
	}
	if res.Values[0].Int64 != 2 || res.Values[1].Int64 != 35 {
		t.Fatalf("t1 pure-part metadata got cnt=%d sum=%d, want 2/35", res.Values[0].Int64, res.Values[1].Int64)
	}
	if res.PartsScanned != 1 {
		t.Fatalf("t1 PartsScanned=%d, want 1 (disjoint t2 part must be skipped)", res.PartsScanned)
	}

	// Disjoint tenant t3 sees zero rows and scans zero parts!
	res3, err := col.QueryColumnMetadataAggregates(ctxT3, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t3): %v", err)
	}
	if res3.Values[0].Int64 != 0 || res3.PartsScanned != 0 {
		t.Fatalf("t3 got cnt=%d parts=%d, want 0/0", res3.Values[0].Int64, res3.PartsScanned)
	}

	// Now flush a mixed part containing both t1 and t2: must fall back
	// internally and return exact visible aggregates without leaking tenant
	// placement via an error oracle.
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})
	if _, err := col.InsertBatchContext(
		ctxAdmin,
		[][]byte{[]byte("m1"), []byte("m2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","amount":1}`),
			[]byte(`{"tenant_id":"t2","amount":2}`),
		},
	); err != nil {
		t.Fatalf("insert mixed: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush mixed: %v", err)
	}
	resMixed, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("mixed part QueryColumnMetadataAggregates(t1): %v", err)
	}
	if resMixed.Values[0].Int64 != 3 || resMixed.Values[1].Int64 != 36 {
		t.Fatalf("t1 mixed-part metadata got cnt=%d sum=%d, want 3/36", resMixed.Values[0].Int64, resMixed.Values[1].Int64)
	}
	// A tenant lexicographically between t1 and t2 ("t15") has zero visible
	// rows and must receive the exact same non-error zero result as disjoint t3.
	ctxMid := WithPrincipal(context.Background(), Principal{TenantID: "t15"})
	resMid, err := col.QueryColumnMetadataAggregates(ctxMid, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}})
	if err != nil {
		t.Fatalf("mixed part QueryColumnMetadataAggregates(t15): %v", err)
	}
	if resMid.Values[0].Int64 != 0 {
		t.Fatalf("t15 mixed-part metadata got cnt=%d, want 0", resMid.Values[0].Int64)
	}
}

func TestRLS_CoveringIndexCountDocuments(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "rls_cov_cnt",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, Nullable: false, PrimaryKey: true},
					{Name: "tenant_id", Type: RowColString, Nullable: false},
					{Name: "val", Type: RowColInt64, Nullable: false},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_cov_cnt")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("1"), []byte("2"), []byte("3")},
		[][]RowValue{
			{RowInt64(1), RowString("t1"), RowInt64(1)},
			{RowInt64(2), RowString("t1"), RowInt64(2)},
			{RowInt64(3), RowString("t2"), RowInt64(3)},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	res, err := col.CountDocuments(ctxT1, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(t1): %v", err)
	}
	if res.Count != 2 || !res.Covering || res.PrimaryDocsRead != 0 {
		t.Fatalf("CountDocuments(t1) got=%+v, want count=2 covering=true primary_docs_read=0", res)
	}

	// Negative CountOptions.Limit must be treated as unlimited (matching row scan).
	resNeg, err := col.CountDocuments(ctxT1, DocumentFilter{}, CountOptions{Limit: -1})
	if err != nil {
		t.Fatalf("CountDocuments(t1, Limit=-1): %v", err)
	}
	if resNeg.Count != 2 || !resNeg.Covering || resNeg.PrimaryDocsRead != 0 {
		t.Fatalf("CountDocuments(t1, Limit=-1) got=%+v, want count=2 covering=true primary_docs_read=0", resNeg)
	}

	// Single tenant supplied solely via TenantIDs must also use covering count.
	ctxT1OnlyIDs := WithPrincipal(context.Background(), Principal{TenantIDs: []string{"t1"}})
	resIDs, err := col.CountDocuments(ctxT1OnlyIDs, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(TenantIDs=[t1]): %v", err)
	}
	if resIDs.Count != 2 || !resIDs.Covering || resIDs.PrimaryDocsRead != 0 {
		t.Fatalf("CountDocuments(TenantIDs=[t1]) got=%+v, want count=2 covering=true primary_docs_read=0", resIDs)
	}

	// Empty tenant bound must be rejected fail-closed on direct covering queries.
	if _, err := col.RunCoveringIndexQuery(ctxT1OnlyIDs, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Prefix:    []any{""},
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("empty tenant bound err=%v, want ErrRLSDenied", err)
	}

	// ReadFilter must fail closed on direct RunCoveringIndexQuery.
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return nil, false
		},
	})
	if _, err := col.RunCoveringIndexQuery(ctxT1, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Prefix:    []any{"t1"},
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("ReadFilter direct covering query err=%v, want ErrRLSDenied", err)
	}
}

func TestRLS_PureTenantPartMetadata_StorageNameCannotShadowPath(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_meta_shadow", `, "options": {
		"column_sidecars": {
			"columns": [
				{"name": "tenant_id", "path": "other_col", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`)
	// other_col is purely "t1", while actual tenant_id path has "t2" (must NOT leak!).
	if _, err := col.InsertBatch(
		[][]byte{[]byte("s1"), []byte("s2")},
		[][]byte{
			[]byte(`{"other_col":"t1","tenant_id":"t2","amount":999}`),
			[]byte(`{"other_col":"t1","tenant_id":"t2","amount":888}`),
		},
	); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	if _, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("shadowed storage Name err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
}

func TestRLS_PureTenantPartMetadata_RejectsFullJSONDuplicateKeyRisk(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_meta_dup_json", `, "options": {
		"column_sidecars": {
			"retained_payload": "full",
			"columns": [
				{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1")},
		[][]byte{[]byte(`{"tenant_id":"t2","tenant_id":"t1","amount":999}`)},
	); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})

	// Document-level RLS and typed-column metadata now share canonical JSON
	// last-key-wins semantics: t1 sees count=1/sum=999, t2 sees count=0.
	if _, err := col.GetContext(ctxT1, []byte("d1")); err != nil {
		t.Fatalf("GetContext(t1 full JSON dup key) err=%v, want visible", err)
	}
	if _, err := col.GetContext(ctxT2, []byte("d1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(t2 full JSON dup key) err=%v, want ErrNotFound", err)
	}

	resT1, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1 full JSON): %v", err)
	}
	if resT1.Values[0].Int64 != 1 || resT1.Values[1].Int64 != 999 {
		t.Fatalf("QueryColumnMetadataAggregates(t1 full JSON) got cnt=%d sum=%d, want 1/999", resT1.Values[0].Int64, resT1.Values[1].Int64)
	}

	resT2, err := col.QueryColumnMetadataAggregates(ctxT2, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t2 full JSON): %v", err)
	}
	if resT2.Values[0].Int64 != 0 || resT2.PartsScanned != 0 {
		t.Fatalf("QueryColumnMetadataAggregates(t2 full JSON) got cnt=%d parts=%d, want 0/0", resT2.Values[0].Int64, resT2.PartsScanned)
	}
}

func TestRLS_CoveringIndexRejectsFullJSONDuplicateKeyRisk(t *testing.T) {
	_, col := openGeneralRLSTestCol(t, "rls_cov_dup_json", `, "indexes": [{"name": "idx_tenant", "field": "tenant_id", "value_type": "string"}]`)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("dup1")},
		[][]byte{[]byte(`{"tenant_id":"t2","tenant_id":"t1","val":1}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})

	// Document-level RLS, secondary index, CountDocuments, and
	// RunCoveringIndexQuery all agree on JSON last-key-wins ("t1").
	if _, err := col.GetContext(ctxT1, []byte("dup1")); err != nil {
		t.Fatalf("GetContext(t1 full JSON dup key) err=%v, want visible", err)
	}
	if _, err := col.GetContext(ctxT2, []byte("dup1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(t2 full JSON dup key) err=%v, want ErrNotFound", err)
	}

	resT1, err := col.CountDocuments(ctxT1, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(t1 full JSON): %v", err)
	}
	if !resT1.Covering || resT1.PrimaryDocsRead != 0 || resT1.Count != 1 {
		t.Fatalf("CountDocuments(t1 full JSON) got=%+v, want count=1 covering=true primary_docs_read=0", resT1)
	}
	resT2, err := col.CountDocuments(ctxT2, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(t2 full JSON): %v", err)
	}
	if !resT2.Covering || resT2.PrimaryDocsRead != 0 || resT2.Count != 0 {
		t.Fatalf("CountDocuments(t2 full JSON) got=%+v, want count=0 covering=true primary_docs_read=0", resT2)
	}

	covT1, err := col.RunCoveringIndexQuery(ctxT1, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Lower:     IndexRangeBound{Value: "t1", Inclusive: true},
		Upper:     IndexRangeBound{Value: "t1", Inclusive: true},
	})
	if err != nil {
		t.Fatalf("RunCoveringIndexQuery(t1 full JSON): %v", err)
	}
	if covT1.Count != 1 || covT1.Diagnostics.PrimaryDocsRead != 0 {
		t.Fatalf("RunCoveringIndexQuery(t1 full JSON) got=%+v, want count=1 primary_docs_read=0", covT1)
	}
	covT2, err := col.RunCoveringIndexQuery(ctxT2, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Lower:     IndexRangeBound{Value: "t2", Inclusive: true},
		Upper:     IndexRangeBound{Value: "t2", Inclusive: true},
	})
	if err != nil {
		t.Fatalf("RunCoveringIndexQuery(t2 full JSON): %v", err)
	}
	if covT2.Count != 0 || covT2.Diagnostics.PrimaryDocsRead != 0 {
		t.Fatalf("RunCoveringIndexQuery(t2 full JSON) got=%+v, want count=0 primary_docs_read=0", covT2)
	}
}

func TestRLS_MetadataAggregates_RejectsCrossNamespaceStorageNameCollision(t *testing.T) {
	// Seed a valid typed-column part, then persist colliding Name/Path schema
	// declarations in catalog metadata so QueryColumnMetadataAggregates
	// exercises its defense-in-depth cross-namespace collision guard directly.
	col := openColumnOnlyRLSTestCol(t, "rls_meta_cross_ns", nil, []ColumnStoreColumn{
		{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	})
	if _, err := col.InsertBatch(
		[][]byte{[]byte("m1"), []byte("m2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","amount":10}`),
			[]byte(`{"tenant_id":"t2","amount":20}`),
		},
	); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	w2DupKeyOverwriteCachedCatalogColumns(t, col, []ColumnStoreColumn{
		{Name: "real_tenant", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "tenant_id", Path: "spoof_tenant", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "real_amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "spoof_amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	})
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	if _, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("cross-namespace collision err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
}
