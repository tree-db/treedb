package collections

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
)

func w2DupKeyOpenCol(t *testing.T, meta *CollectionMeta) *Collection {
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
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", meta.Name, err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", meta.Name, err)
	}
	return col
}

func w2DupKeyMustBSON(t *testing.T, doc bson.D) []byte {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return raw
}

func w2DupKeyOverwriteCachedCatalogColumns(t *testing.T, col *Collection, cols []ColumnStoreColumn) {
	t.Helper()
	snap := col.db.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil || catalog == nil {
		t.Fatalf("catalogForSnapshot: catalog=%v err=%v", catalog, err)
	}
	updated := *catalog
	cfgCopy := *catalog.meta.Options.ColumnStore
	cfgCopy.Columns = cols
	updated.meta.Options.ColumnStore = &cfgCopy

	commitSeq := snapshotCommitSeq(snap)
	systemRoot := snapshotSystemRoot(snap)
	entry := &cachedCollectionCatalog{
		pager:      updated.pager,
		systemRoot: systemRoot,
		commitSeq:  commitSeq,
		catalog:    &updated,
	}
	col.catalogCache.Store(entry)
	col.catalogMu.Lock()
	col.catalogCommitSeq = commitSeq
	col.catalogSystemRoot = systemRoot
	col.catalog = &updated
	col.catalogMu.Unlock()
	if col.writeDomain != nil {
		col.writeDomain.catalogCache.Store(entry)
	}
	col.meta.Store(&updated.meta)
}

func TestRLS_DupKeyParity_FullJSONVisibilityAcrossAllPaths(t *testing.T) {
	// 1. Full-JSON collection with columnar sidecars (tests GetContext,
	// CheckRLSWrite, RowFieldProjector, ScanProjectedColumnsParallel,
	// RunColumnAnalyticalQuery, QueryColumnMetadataAggregates).
	colStore := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_columnar",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})

	type docCase struct {
		id         string
		doc        string
		wantTenant string // "" means visible to neither t1 nor t2
		amount     int64
	}
	columnarCases := []docCase{
		{id: "d1", doc: `{"tenant_id":"t2","tenant_id":"t1","amount":10}`, wantTenant: "t1", amount: 10},
		{id: "d2", doc: `{"amount":20,"tenant_id":"t2","tenant_id":"t1"}`, wantTenant: "t1", amount: 20},
		{id: "d3", doc: `{"tenant_id":"t1","tenant_id":"t2","amount":30}`, wantTenant: "t2", amount: 30},
		{id: "d4", doc: `{"\u0074enant_id":"t2","tenant_id":"t1","amount":40}`, wantTenant: "t1", amount: 40},
		{id: "d5", doc: `{"tenant_id":"t1","\u0074enant_id":"t2","amount":50}`, wantTenant: "t2", amount: 50},
	}

	ids := make([][]byte, len(columnarCases))
	docs := make([][]byte, len(columnarCases))
	for i, tc := range columnarCases {
		ids[i] = []byte(tc.id)
		docs[i] = []byte(tc.doc)
	}
	if _, err := colStore.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(columnar): %v", err)
	}
	if err := colStore.Flush(); err != nil {
		t.Fatalf("Flush(columnar): %v", err)
	}

	policy := RLSPolicy{Enabled: true, TenantField: "tenant_id"}
	colStore.SetRLSPolicy(policy)

	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})

	// Check GetContext + CheckRLSWrite + RowFieldProjector (and Clone) per doc.
	proj, err := colStore.NewRowFieldProjector([]string{"tenant_id", "amount"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = proj.Close() }()
	if !proj.fullJSONObjectScan {
		t.Fatalf("RLS-enabled collection must auto-enable fullJSONObjectScan on RowFieldProjector")
	}
	projClone, err := proj.Clone()
	if err != nil {
		t.Fatalf("proj.Clone: %v", err)
	}
	defer func() { _ = projClone.Close() }()
	if !projClone.fullJSONObjectScan {
		t.Fatalf("RowFieldProjector.Clone() must preserve fullJSONObjectScan")
	}

	out := make([]ProjectedScalar, 2)
	for _, tc := range columnarCases {
		for _, tenant := range []string{"t1", "t2"} {
			ctx := WithPrincipal(context.Background(), Principal{TenantID: tenant})
			_, getErr := colStore.GetContext(ctx, []byte(tc.id))
			wantVisible := tc.wantTenant == tenant
			if wantVisible && getErr != nil {
				t.Fatalf("GetContext(%s, %s) err=%v, want visible", tenant, tc.id, getErr)
			}
			if !wantVisible && !errors.Is(getErr, ErrNotFound) {
				t.Fatalf("GetContext(%s, %s) err=%v, want ErrNotFound", tenant, tc.id, getErr)
			}
			writeErr := colStore.CheckRLSWrite(ctx, Principal{TenantID: tenant}, policy, []byte(tc.doc))
			if wantVisible && writeErr != nil {
				t.Fatalf("CheckRLSWrite(%s, %s) err=%v, want nil", tenant, tc.id, writeErr)
			}
			if !wantVisible && !errors.Is(writeErr, ErrRLSDenied) {
				t.Fatalf("CheckRLSWrite(%s, %s) err=%v, want ErrRLSDenied", tenant, tc.id, writeErr)
			}
		}

		for name, p := range map[string]*RowFieldProjector{"orig": proj, "clone": projClone} {
			ok, err := p.Extract([]byte(tc.doc), out)
			if err != nil || !ok {
				t.Fatalf("RowFieldProjector(%s, %s): ok=%v err=%v", name, tc.id, ok, err)
			}
			if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != tc.wantTenant {
				t.Fatalf("RowFieldProjector(%s, %s) tenant=%+v (%q), want %q", name, tc.id, out[0], string(out[0].Bytes), tc.wantTenant)
			}
			if out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != tc.amount {
				t.Fatalf("RowFieldProjector(%s, %s) amount=%+v, want %d", name, tc.id, out[1], tc.amount)
			}
		}
	}

	// Expected totals: t1 -> d1(10)+d2(20)+d4(40) = 3 rows, sum 70; t2 -> d3(30)+d5(50) = 2 rows, sum 80.
	type expectedAgg struct {
		tenant string
		ctx    context.Context
		count  int64
		sum    int64
	}
	for _, exp := range []expectedAgg{
		{tenant: "t1", ctx: ctxT1, count: 3, sum: 70},
		{tenant: "t2", ctx: ctxT2, count: 2, sum: 80},
	} {
		// ScanProjectedColumnsParallel(EnforceRLS: true)
		var scanCount, scanSum int64
		if _, err := colStore.ScanProjectedColumnsParallel(exp.ctx, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, b *ProjectedColumnBatch) error {
			for r := 0; r < b.Rows; r++ {
				if b.Visible != nil && !b.Visible[r] {
					continue
				}
				scanCount++
				scanSum += b.Columns[0].Int64s[r]
			}
			return nil
		}); err != nil {
			t.Fatalf("ScanProjectedColumnsParallel(%s): %v", exp.tenant, err)
		}
		if scanCount != exp.count || scanSum != exp.sum {
			t.Fatalf("ScanProjectedColumnsParallel(%s) got count=%d sum=%d, want %d/%d", exp.tenant, scanCount, scanSum, exp.count, exp.sum)
		}

		// RunColumnAnalyticalQuery (both GroupSumInt64 and GroupCount)
		aqRes, err := colStore.RunColumnAnalyticalQuery(exp.ctx, ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupSumInt64,
			GroupColumn: "tenant_id",
			ValueColumn: "amount",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "tenant_id", Kind: ColumnPhysicalQueryPredicateEqual, Value: exp.tenant},
			},
		})
		if err != nil {
			t.Fatalf("RunColumnAnalyticalQuery(%s sum): %v", exp.tenant, err)
		}
		if len(aqRes.Groups) != 1 || aqRes.Groups[0].Key != exp.tenant || aqRes.Groups[0].Int64 != exp.sum {
			t.Fatalf("RunColumnAnalyticalQuery(%s sum) groups=%+v, want key=%s sum=%d", exp.tenant, aqRes.Groups, exp.tenant, exp.sum)
		}
		aqCntRes, err := colStore.RunColumnAnalyticalQuery(exp.ctx, ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tenant_id",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "tenant_id", Kind: ColumnPhysicalQueryPredicateEqual, Value: exp.tenant},
			},
		})
		if err != nil {
			t.Fatalf("RunColumnAnalyticalQuery(%s count): %v", exp.tenant, err)
		}
		if len(aqCntRes.Groups) != 1 || aqCntRes.Groups[0].Key != exp.tenant || aqCntRes.Groups[0].Count != int(exp.count) {
			t.Fatalf("RunColumnAnalyticalQuery(%s count) groups=%+v, want key=%s count=%d", exp.tenant, aqCntRes.Groups, exp.tenant, exp.count)
		}

		// QueryColumnMetadataAggregates
		metaRes, err := colStore.QueryColumnMetadataAggregates(exp.ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggSum, Column: "amount"},
		})
		if err != nil {
			t.Fatalf("QueryColumnMetadataAggregates(%s): %v", exp.tenant, err)
		}
		if metaRes.Values[0].Int64 != exp.count || metaRes.Values[1].Int64 != exp.sum {
			t.Fatalf("QueryColumnMetadataAggregates(%s) got count=%d sum=%d, want %d/%d", exp.tenant, metaRes.Values[0].Int64, metaRes.Values[1].Int64, exp.count, exp.sum)
		}
	}

	// 2. Full-JSON collection with secondary index on tenant_id (tests
	// CountDocuments covering path, RunCoveringIndexQuery, and null overwrite).
	colIdx := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_indexed",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	})
	idxCases := []docCase{
		{id: "i1", doc: `{"tenant_id":"t2","tenant_id":"t1","amount":10}`, wantTenant: "t1", amount: 10},
		{id: "i2", doc: `{"amount":10,"tenant_id":"t2","tenant_id":"t1"}`, wantTenant: "t1", amount: 10},
		{id: "i3", doc: `{"tenant_id":"t1","tenant_id":"t2","amount":10}`, wantTenant: "t2", amount: 10},
		{id: "i4", doc: `{"tenant_id":"t1","tenant_id":null,"amount":10}`, wantTenant: "", amount: 10},
	}
	idxIDs := make([][]byte, len(idxCases))
	idxDocs := make([][]byte, len(idxCases))
	for i, tc := range idxCases {
		idxIDs[i] = []byte(tc.id)
		idxDocs[i] = []byte(tc.doc)
	}
	if _, err := colIdx.InsertBatch(idxIDs, idxDocs); err != nil {
		t.Fatalf("InsertBatch(indexed): %v", err)
	}
	colIdx.SetRLSPolicy(policy)

	// Null overwrite must be invisible to both t1 and t2 via GetContext and rejected by CheckRLSWrite.
	for _, tenant := range []string{"t1", "t2"} {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: tenant})
		if _, err := colIdx.GetContext(ctx, []byte("i4")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetContext(%s, null-overwrite) err=%v, want ErrNotFound", tenant, err)
		}
		if err := colIdx.CheckRLSWrite(ctx, Principal{TenantID: tenant}, policy, []byte(idxCases[3].doc)); !errors.Is(err, ErrRLSDenied) {
			t.Fatalf("CheckRLSWrite(%s, null-overwrite) err=%v, want ErrRLSDenied", tenant, err)
		}
	}
	// Malformed JSON must fail closed in CheckRLSRead / CheckRLSWrite.
	if ok, err := colIdx.CheckRLSRead(ctxT1, Principal{TenantID: "t1"}, policy, []byte(`{"tenant_id":"t1", invalid}`)); err != nil || ok {
		t.Fatalf("CheckRLSRead(malformed) ok=%v err=%v, want false/nil", ok, err)
	}
	if err := colIdx.CheckRLSWrite(ctxT1, Principal{TenantID: "t1"}, policy, []byte(`{"tenant_id":"t1", invalid}`)); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("CheckRLSWrite(malformed) err=%v, want ErrRLSDenied", err)
	}

	// CountDocuments (covering) and RunCoveringIndexQuery must agree 100% with GetContext:
	// t1 sees i1, i2 (count=2); t2 sees i3 (count=1); i4 (null overwrite) visible to neither.
	for _, exp := range []struct {
		tenant string
		ctx    context.Context
		count  int64
	}{
		{tenant: "t1", ctx: ctxT1, count: 2},
		{tenant: "t2", ctx: ctxT2, count: 1},
	} {
		cntRes, err := colIdx.CountDocuments(exp.ctx, DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("CountDocuments(%s): %v", exp.tenant, err)
		}
		if !cntRes.Covering || cntRes.PrimaryDocsRead != 0 || cntRes.Count != exp.count {
			t.Fatalf("CountDocuments(%s) got=%+v, want count=%d covering=true primary_docs_read=0", exp.tenant, cntRes, exp.count)
		}
		covRes, err := colIdx.RunCoveringIndexQuery(exp.ctx, CoveringIndexQueryRequest{
			IndexName: "idx_tenant",
			Kind:      CoveringIndexQueryCount,
			Lower:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
			Upper:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
		})
		if err != nil {
			t.Fatalf("RunCoveringIndexQuery(%s): %v", exp.tenant, err)
		}
		if covRes.Count != exp.count || covRes.Diagnostics.PrimaryDocsRead != 0 {
			t.Fatalf("RunCoveringIndexQuery(%s) got=%+v, want count=%d primary_docs_read=0", exp.tenant, covRes, exp.count)
		}
	}
}

func TestRLS_DupKeyParity_NestedAndInt64(t *testing.T) {
	// Nested TenantField: "org.id"
	colNested := w2DupKeyOpenCol(t, &CollectionMeta{
		Name:    "w2_dupkey_nested",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	nestedCases := []struct {
		id         string
		doc        string
		wantTenant string
	}{
		{id: "n1", doc: `{"org":{"id":"t2"},"org":{"id":"t1"}}`, wantTenant: "t1"},
		{id: "n2", doc: `{"org":{"id":"t1"},"org":{"other":"y"}}`, wantTenant: ""},
		{id: "n3", doc: `{"org":{"id":"t1"},"org":42}`, wantTenant: ""},
		{id: "n4", doc: `{"org":{"id":"t1","id":"t2"}}`, wantTenant: "t2"},
		{id: "n5", doc: `{"org":42,"org":{"id":"t1"}}`, wantTenant: "t1"},
	}
	for _, tc := range nestedCases {
		if _, err := colNested.Insert([]byte(tc.id), []byte(tc.doc)); err != nil {
			t.Fatalf("Insert(%s): %v", tc.id, err)
		}
	}
	nestedPolicy := RLSPolicy{Enabled: true, TenantField: "org.id"}
	colNested.SetRLSPolicy(nestedPolicy)

	// Project both ["org.id"] (shape b: len(slotIndices)==0) and ["org", "org.id"] (shape c: len(slotIndices)>0 && len(children)>0).
	projLeafOnly, err := colNested.NewRowFieldProjector([]string{"org.id"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(leafOnly): %v", err)
	}
	defer func() { _ = projLeafOnly.Close() }()
	projWithParent, err := colNested.NewRowFieldProjector([]string{"org", "org.id"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(withParent): %v", err)
	}
	defer func() { _ = projWithParent.Close() }()

	out1 := make([]ProjectedScalar, 1)
	out2 := make([]ProjectedScalar, 2)
	for _, tc := range nestedCases {
		for _, tenant := range []string{"t1", "t2"} {
			ctx := WithPrincipal(context.Background(), Principal{TenantID: tenant})
			_, getErr := colNested.GetContext(ctx, []byte(tc.id))
			wantVisible := tc.wantTenant == tenant
			if wantVisible && getErr != nil {
				t.Fatalf("nested GetContext(%s, %s) err=%v, want visible", tenant, tc.id, getErr)
			}
			if !wantVisible && !errors.Is(getErr, ErrNotFound) {
				t.Fatalf("nested GetContext(%s, %s) err=%v, want ErrNotFound", tenant, tc.id, getErr)
			}
			writeErr := colNested.CheckRLSWrite(ctx, Principal{TenantID: tenant}, nestedPolicy, []byte(tc.doc))
			if wantVisible && writeErr != nil {
				t.Fatalf("nested CheckRLSWrite(%s, %s) err=%v, want nil", tenant, tc.id, writeErr)
			}
			if !wantVisible && !errors.Is(writeErr, ErrRLSDenied) {
				t.Fatalf("nested CheckRLSWrite(%s, %s) err=%v, want ErrRLSDenied", tenant, tc.id, writeErr)
			}
		}

		if ok, err := projLeafOnly.Extract([]byte(tc.doc), out1); err != nil || !ok {
			t.Fatalf("projLeafOnly(%s): ok=%v err=%v", tc.id, ok, err)
		}
		if ok, err := projWithParent.Extract([]byte(tc.doc), out2); err != nil || !ok {
			t.Fatalf("projWithParent(%s): ok=%v err=%v", tc.id, ok, err)
		}
		if tc.wantTenant == "" {
			if out1[0].Kind != ProjectedScalarMissing {
				t.Fatalf("projLeafOnly(%s) got=%+v, want Missing", tc.id, out1[0])
			}
			if out2[1].Kind != ProjectedScalarMissing {
				t.Fatalf("projWithParent(%s) org.id got=%+v, want Missing", tc.id, out2[1])
			}
		} else {
			if out1[0].Kind != ProjectedScalarString || string(out1[0].Bytes) != tc.wantTenant {
				t.Fatalf("projLeafOnly(%s) got=%+v (%q), want %q", tc.id, out1[0], string(out1[0].Bytes), tc.wantTenant)
			}
			if out2[1].Kind != ProjectedScalarString || string(out2[1].Bytes) != tc.wantTenant {
				t.Fatalf("projWithParent(%s) org.id got=%+v (%q), want %q", tc.id, out2[1], string(out2[1].Bytes), tc.wantTenant)
			}
		}
	}

	// Int64 ReadFilter: duplicate keys, floats, exponents, nulls, strings, nested replacement.
	colInt := w2DupKeyOpenCol(t, &CollectionMeta{
		Name:    "w2_dupkey_int64",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	intCases := []struct {
		id      string
		doc     string
		wantVis bool
	}{
		{id: "int1", doc: `{"tenant_id":"t1","org_id":2,"org_id":1}`, wantVis: true},
		{id: "int2", doc: `{"tenant_id":"t1","org_id":1,"org_id":2}`, wantVis: false},
		{id: "int3", doc: `{"tenant_id":"t1","org_id":1,"org_id":1.5}`, wantVis: false},
		{id: "int4", doc: `{"tenant_id":"t1","org_id":1,"org_id":1e0}`, wantVis: false},
		{id: "int5", doc: `{"tenant_id":"t1","org_id":1,"org_id":null}`, wantVis: false},
		{id: "int6", doc: `{"tenant_id":"t1","org_id":1,"org_id":"1"}`, wantVis: false},
	}
	for _, tc := range intCases {
		if _, err := colInt.Insert([]byte(tc.id), []byte(tc.doc)); err != nil {
			t.Fatalf("Insert(%s): %v", tc.id, err)
		}
	}
	colInt.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{{Field: "org_id", Op: RLSPredicateEq, IsInt64: true, IntVal: 1}}, true
		},
	})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	for _, tc := range intCases {
		_, err := colInt.GetContext(ctxT1, []byte(tc.id))
		if tc.wantVis && err != nil {
			t.Fatalf("int64 GetContext(%s) err=%v, want visible", tc.id, err)
		}
		if !tc.wantVis && !errors.Is(err, ErrNotFound) {
			t.Fatalf("int64 GetContext(%s) err=%v, want ErrNotFound", tc.id, err)
		}
	}

	// Columnar int64 ReadFilter parity (GetContext vs ScanProjectedColumnsParallel).
	colIntCol := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_int64_col",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "org_id", Path: "org_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colIntCol.InsertBatch(
		[][]byte{[]byte("c1"), []byte("c2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","org_id":2,"org_id":1,"amount":11}`),
			[]byte(`{"tenant_id":"t1","org_id":1,"org_id":2,"amount":22}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(int64_col): %v", err)
	}
	if err := colIntCol.Flush(); err != nil {
		t.Fatalf("Flush(int64_col): %v", err)
	}
	colIntCol.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{{Field: "org_id", Op: RLSPredicateEq, IsInt64: true, IntVal: 1}}, true
		},
	})
	if _, err := colIntCol.GetContext(ctxT1, []byte("c1")); err != nil {
		t.Fatalf("colIntCol GetContext(c1) err=%v, want visible", err)
	}
	if _, err := colIntCol.GetContext(ctxT1, []byte("c2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("colIntCol GetContext(c2) err=%v, want ErrNotFound", err)
	}
	var cCount, cSum int64
	if _, err := colIntCol.ScanProjectedColumnsParallel(ctxT1, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, b *ProjectedColumnBatch) error {
		for r := 0; r < b.Rows; r++ {
			if b.Visible != nil && !b.Visible[r] {
				continue
			}
			cCount++
			cSum += b.Columns[0].Int64s[r]
		}
		return nil
	}); err != nil {
		t.Fatalf("colIntCol ScanProjectedColumnsParallel: %v", err)
	}
	if cCount != 1 || cSum != 11 {
		t.Fatalf("colIntCol ScanProjectedColumnsParallel got count=%d sum=%d, want 1/11", cCount, cSum)
	}
}

func TestRowFieldProjector_FullJSONObjectScan_DuplicateReplacementShapes(t *testing.T) {
	// Non-RLS collection: default opts must keep fast early-exit (fullJSONObjectScan == false),
	// while explicit FullJSONObjectScan: true enables full-object last-key-wins + Clone preservation.
	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name:    "w2_dupkey_proj_shapes",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})

	fastProj, err := col.NewRowFieldProjector([]string{"tenant_id"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(default): %v", err)
	}
	defer func() { _ = fastProj.Close() }()
	if fastProj.fullJSONObjectScan {
		t.Fatalf("non-RLS default RowFieldProjector must keep fullJSONObjectScan=false")
	}

	// Shape (a): object->object replacement clearing unmentioned descendants (including 3-level nesting).
	pA, err := col.NewRowFieldProjector([]string{"org.id", "org.name", "org.other", "a.b.c"}, RowFieldProjectorOptions{FullJSONObjectScan: true})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(shapeA): %v", err)
	}
	defer func() { _ = pA.Close() }()
	pAClone, err := pA.Clone()
	if err != nil {
		t.Fatalf("pA.Clone: %v", err)
	}
	defer func() { _ = pAClone.Close() }()
	if !pAClone.fullJSONObjectScan {
		t.Fatalf("pA.Clone() lost fullJSONObjectScan")
	}
	outA := make([]ProjectedScalar, 4)
	for name, p := range map[string]*RowFieldProjector{"orig": pA, "clone": pAClone} {
		ok, err := p.Extract([]byte(`{"org":{"id":"t1","name":"old"},"a":{"b":{"c":"deep"}},"org":{"other":"y"},"a":{"other":1}}`), outA)
		if err != nil || !ok {
			t.Fatalf("shapeA(%s): ok=%v err=%v", name, ok, err)
		}
		if outA[0].Kind != ProjectedScalarMissing || outA[1].Kind != ProjectedScalarMissing ||
			outA[2].Kind != ProjectedScalarString || string(outA[2].Bytes) != "y" ||
			outA[3].Kind != ProjectedScalarMissing {
			t.Fatalf("shapeA(%s) out=%+v, want [Missing, Missing, String(y), Missing]", name, outA)
		}
	}

	// Shape (b): object->non-object when len(child.slotIndices) == 0.
	pB, err := col.NewRowFieldProjector([]string{"org.id"}, RowFieldProjectorOptions{FullJSONObjectScan: true})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(shapeB): %v", err)
	}
	defer func() { _ = pB.Close() }()
	outB := make([]ProjectedScalar, 1)
	for _, doc := range []string{
		`{"org":{"id":"t1"},"org":42}`,
		`{"org":{"id":"t1"},"org":null}`,
		`{"org":{"id":"t1"},"org":[1,2,3]}`,
		`{"org":{"id":"t1"},"tail":1,"org":"scalar"}`,
	} {
		ok, err := pB.Extract([]byte(doc), outB)
		if err != nil || !ok {
			t.Fatalf("shapeB(%s): ok=%v err=%v", doc, ok, err)
		}
		if outB[0].Kind != ProjectedScalarMissing {
			t.Fatalf("shapeB(%s) got=%+v, want Missing", doc, outB[0])
		}
	}

	// Shape (c): object->scalar when len(child.slotIndices) > 0 && len(child.children) > 0.
	pC, err := col.NewRowFieldProjector([]string{"org", "org.id"}, RowFieldProjectorOptions{FullJSONObjectScan: true})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(shapeC): %v", err)
	}
	defer func() { _ = pC.Close() }()
	outC := make([]ProjectedScalar, 2)
	ok, err := pC.Extract([]byte(`{"org":{"id":"t1"},"org":42}`), outC)
	if err != nil || !ok {
		t.Fatalf("shapeC(int): ok=%v err=%v", ok, err)
	}
	if outC[0].Kind != ProjectedScalarInt64 || outC[0].Int64 != 42 || outC[1].Kind != ProjectedScalarMissing {
		t.Fatalf("shapeC(int) out=%+v, want [Int64(42), Missing]", outC)
	}
	ok, err = pC.Extract([]byte(`{"org":{"id":"t1"},"org":[1,2],"tail":true}`), outC)
	if err != nil || !ok {
		t.Fatalf("shapeC(array): ok=%v err=%v", ok, err)
	}
	if outC[0].Kind != ProjectedScalarOther || outC[1].Kind != ProjectedScalarMissing {
		t.Fatalf("shapeC(array) out=%+v, want [Other, Missing]", outC)
	}

	// Verify all trailing-key needAdvance skip paths (leaf object, array scalar, trailing duplicate key).
	pTrail, err := col.NewRowFieldProjector([]string{"leafObj", "arr", "tenant_id"}, RowFieldProjectorOptions{FullJSONObjectScan: true})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(trail): %v", err)
	}
	defer func() { _ = pTrail.Close() }()
	outT := make([]ProjectedScalar, 3)
	ok, err = pTrail.Extract([]byte(`{"leafObj":{"x":1},"arr":[1,2,3],"tenant_id":"t1","extra":"ok","tenant_id":"t2"}`), outT)
	if err != nil || !ok {
		t.Fatalf("trail: ok=%v err=%v", ok, err)
	}
	if outT[0].Kind != ProjectedScalarOther || outT[1].Kind != ProjectedScalarOther ||
		outT[2].Kind != ProjectedScalarString || string(outT[2].Bytes) != "t2" {
		t.Fatalf("trail out=%+v, want [Other, Other, String(t2)]", outT)
	}
}

func TestRLS_CoveringAndMetadataFormatGuards_FailClosedForSchemalessTemplateV1AndBSON(t *testing.T) {
	// 1. Schemaless DocumentFormatTemplateV1 (RowSchema == nil) MUST fail closed on covering queries.
	colTV1 := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_tv1_schemaless",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	})
	tv1Doc := encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"tenant_id":"t1","v":1}`)
	if _, err := colTV1.Insert([]byte("tv1"), tv1Doc); err != nil {
		t.Fatalf("Insert(tv1): %v", err)
	}
	colTV1.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})

	if _, err := colTV1.RunCoveringIndexQuery(ctxT1, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Prefix:    []any{"t1"},
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("schemaless template-v1 RunCoveringIndexQuery err=%v, want ErrRLSDenied", err)
	}
	cntTV1, err := colTV1.CountDocuments(ctxT1, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("schemaless template-v1 CountDocuments: %v", err)
	}
	if cntTV1.Covering {
		t.Fatalf("schemaless template-v1 CountDocuments must NOT use covering index: %+v", cntTV1)
	}
	if cntTV1.Count != 1 {
		t.Fatalf("schemaless template-v1 CountDocuments count=%d, want 1", cntTV1.Count)
	}

	// 2. DocumentFormatBSON MUST keep first-key-wins semantics and fail closed on covering queries.
	colBSON := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_bson",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	})
	dupBSON := w2DupKeyMustBSON(t, bson.D{
		{Key: "tenant_id", Value: "t2"},
		{Key: "tenant_id", Value: "t1"},
		{Key: "v", Value: int32(1)},
	})
	if _, err := colBSON.Insert([]byte("b1"), dupBSON); err != nil {
		t.Fatalf("Insert(bson): %v", err)
	}
	colBSON.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})

	if _, err := colBSON.GetContext(ctxT2, []byte("b1")); err != nil {
		t.Fatalf("BSON GetContext(t2 first-key-wins) err=%v, want visible", err)
	}
	if _, err := colBSON.GetContext(ctxT1, []byte("b1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("BSON GetContext(t1) err=%v, want ErrNotFound", err)
	}
	if _, err := colBSON.RunCoveringIndexQuery(ctxT2, CoveringIndexQueryRequest{
		IndexName: "idx_tenant",
		Kind:      CoveringIndexQueryCount,
		Prefix:    []any{"t2"},
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("BSON RunCoveringIndexQuery err=%v, want ErrRLSDenied", err)
	}
	cntBSON, err := colBSON.CountDocuments(ctxT2, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("BSON CountDocuments(t2): %v", err)
	}
	if cntBSON.Covering || cntBSON.Count != 1 {
		t.Fatalf("BSON CountDocuments(t2) got=%+v, want count=1 covering=false", cntBSON)
	}

	// 3. DocumentFormatBSON with ColumnStore RetainedPayloadFull MUST stay fail-closed on QueryColumnMetadataAggregates.
	colBSONMeta := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_bson_meta",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colBSONMeta.Insert([]byte("bm1"), w2DupKeyMustBSON(t, bson.D{
		{Key: "tenant_id", Value: "t1"},
		{Key: "amount", Value: int64(10)},
	})); err != nil {
		t.Fatalf("Insert(bson meta): %v", err)
	}
	if err := colBSONMeta.Flush(); err != nil {
		t.Fatalf("Flush(bson meta): %v", err)
	}
	colBSONMeta.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	if _, err := colBSONMeta.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("BSON full-payload QueryColumnMetadataAggregates err=%v, want ErrColumnQueryPlanUnsupported", err)
	}

	// 4. DocumentFormatTemplateV1 with ColumnStore RetainedPayloadFull IS permitted on QueryColumnMetadataAggregates.
	colTV1Meta := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_tv1_meta",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colTV1Meta.Insert([]byte("tm1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"tenant_id":"t1","amount":77}`)); err != nil {
		t.Fatalf("Insert(tv1 meta): %v", err)
	}
	if err := colTV1Meta.Flush(); err != nil {
		t.Fatalf("Flush(tv1 meta): %v", err)
	}
	colTV1Meta.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	tv1MetaRes, err := colTV1Meta.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("template-v1 full-payload QueryColumnMetadataAggregates: %v", err)
	}
	if tv1MetaRes.Values[0].Int64 != 1 || tv1MetaRes.Values[1].Int64 != 77 {
		t.Fatalf("template-v1 full-payload QueryColumnMetadataAggregates got cnt=%d sum=%d, want 1/77", tv1MetaRes.Values[0].Int64, tv1MetaRes.Values[1].Int64)
	}
}

func TestRLS_MetadataAggregates_CollisionGuards_ReverseOrderTenantAndDuplicatePath(t *testing.T) {
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})

	seedValid := func(t *testing.T, name string) *Collection {
		t.Helper()
		col := openColumnOnlyRLSTestCol(t, name, nil, []ColumnStoreColumn{
			{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		})
		if _, err := col.InsertBatch(
			[][]byte{[]byte("r1"), []byte("r2")},
			[][]byte{
				[]byte(`{"tenant_id":"t1","amount":10}`),
				[]byte(`{"tenant_id":"t2","amount":20}`),
			},
		); err != nil {
			t.Fatalf("insert(%s): %v", name, err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush(%s): %v", name, err)
		}
		col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
		return col
	}

	// 1. Reverse-order aggregate collision: {Name:"amount", Path:"spoof_amount"} BEFORE {Name:"real_amount", Path:"amount"}.
	colRev := seedValid(t, "w2_dupkey_meta_rev")
	w2DupKeyOverwriteCachedCatalogColumns(t, colRev, []ColumnStoreColumn{
		{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "amount", Path: "spoof_amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "real_amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	})
	if _, err := colRev.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggSum, Column: "amount"},
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "ambiguous aggregate column") {
		t.Fatalf("reverse-order aggregate collision err=%v, want ambiguous aggregate column ErrColumnQueryPlanUnsupported", err)
	}

	// 2. Tenant-column collision alone (even on COUNT(*), without colliding amount), in both declaration orders.
	for _, tc := range []struct {
		name string
		cols []ColumnStoreColumn
	}{
		{
			name: "real_before_spoof",
			cols: []ColumnStoreColumn{
				{Name: "real_tenant", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "tenant_id", Path: "spoof_tenant", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			},
		},
		{
			name: "spoof_before_real",
			cols: []ColumnStoreColumn{
				{Name: "tenant_id", Path: "spoof_tenant", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "real_tenant", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			},
		},
	} {
		t.Run("tenant_collision_"+tc.name, func(t *testing.T) {
			colT := seedValid(t, "w2_dupkey_meta_tcol_"+tc.name)
			w2DupKeyOverwriteCachedCatalogColumns(t, colT, tc.cols)
			if _, err := colT.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
				{Op: ColumnMetadataAggCountStar},
			}); !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "ambiguous RLS storage column") {
				t.Fatalf("tenant-column collision (%s) err=%v, want ambiguous RLS storage column ErrColumnQueryPlanUnsupported", tc.name, err)
			}
		})
	}

	// 3. Duplicate tenant Path (matchCount == 2) MUST be rejected.
	colDupPath := seedValid(t, "w2_dupkey_meta_dup_path")
	w2DupKeyOverwriteCachedCatalogColumns(t, colDupPath, []ColumnStoreColumn{
		{Name: "tenant_a", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "tenant_b", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
	})
	if _, err := colDupPath.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("duplicate tenant Path (matchCount==2) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
}

func TestRLS_DupKeyParity_UnpairedUTF16SurrogatesAndInvalidEscapes(t *testing.T) {
	// 1. Compound OrderedV2 indexed full-JSON collection testing unpaired
	// UTF-16 surrogates in sibling keys and tenant values across GetContext,
	// CheckRLSWrite, RowFieldProjector, CountDocuments, and RunCoveringIndexQuery.
	colIdx := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_surrogate_idx",
		Indexes: []IndexDefinition{
			{
				Name:      "idx_tenant",
				Field:     "tenant_id",
				ValueType: IndexValueString,
			},
			{
				Name: "idx_tenant_amount_v2",
				Components: []IndexComponent{
					{Field: "tenant_id", Direction: IndexDirectionAscending},
					{Field: "amount", Direction: IndexDirectionAscending},
				},
				ValueType: IndexValueBSONOrderedV2,
			},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	})

	const tenantSurrogateCanon = "t1\uFFFD"
	cases := []struct {
		id         string
		doc        string
		wantTenant string
		amount     int64
	}{
		{id: "s1", doc: `{"\uD800":"x","tenant_id":"t1","amount":999}`, wantTenant: "t1", amount: 999},
		{id: "s2", doc: `{"tenant_id":"t1\uD800","amount":999}`, wantTenant: tenantSurrogateCanon, amount: 999},
		{id: "s3", doc: `{"\uD800":"x","tenant_id":"t2","tenant_id":"t1","amount":10}`, wantTenant: "t1", amount: 10},
	}
	ids := make([][]byte, len(cases))
	docs := make([][]byte, len(cases))
	for i, tc := range cases {
		ids[i] = []byte(tc.id)
		docs[i] = []byte(tc.doc)
	}
	if _, err := colIdx.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(surrogate idx): %v", err)
	}

	policy := RLSPolicy{Enabled: true, TenantField: "tenant_id"}
	colIdx.SetRLSPolicy(policy)

	proj, err := colIdx.NewRowFieldProjector([]string{"tenant_id", "amount"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, 2)

	for _, tc := range cases {
		for _, tenant := range []string{"t1", tenantSurrogateCanon, "t2"} {
			ctx := WithPrincipal(context.Background(), Principal{TenantID: tenant})
			_, getErr := colIdx.GetContext(ctx, []byte(tc.id))
			wantVisible := tc.wantTenant == tenant
			if wantVisible && getErr != nil {
				t.Fatalf("GetContext(%q, %s) err=%v, want visible", tenant, tc.id, getErr)
			}
			if !wantVisible && !errors.Is(getErr, ErrNotFound) {
				t.Fatalf("GetContext(%q, %s) err=%v, want ErrNotFound", tenant, tc.id, getErr)
			}
			writeErr := colIdx.CheckRLSWrite(ctx, Principal{TenantID: tenant}, policy, []byte(tc.doc))
			if wantVisible && writeErr != nil {
				t.Fatalf("CheckRLSWrite(%q, %s) err=%v, want nil", tenant, tc.id, writeErr)
			}
			if !wantVisible && !errors.Is(writeErr, ErrRLSDenied) {
				t.Fatalf("CheckRLSWrite(%q, %s) err=%v, want ErrRLSDenied", tenant, tc.id, writeErr)
			}
		}

		ok, err := proj.Extract([]byte(tc.doc), out)
		if err != nil || !ok {
			t.Fatalf("RowFieldProjector(%s): ok=%v err=%v", tc.id, ok, err)
		}
		if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != tc.wantTenant {
			t.Fatalf("RowFieldProjector(%s) tenant=%+v (%q), want %q", tc.id, out[0], string(out[0].Bytes), tc.wantTenant)
		}
		if out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != tc.amount {
			t.Fatalf("RowFieldProjector(%s) amount=%+v, want %d", tc.id, out[1], tc.amount)
		}
	}

	// CountDocuments (covering) and RunCoveringIndexQuery (OrderedV2 Prefix) must match GetContext.
	for _, exp := range []struct {
		tenant string
		count  int64
	}{
		{tenant: "t1", count: 2},
		{tenant: tenantSurrogateCanon, count: 1},
		{tenant: "t2", count: 0},
	} {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: exp.tenant})
		cntRes, err := colIdx.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("CountDocuments(%q): %v", exp.tenant, err)
		}
		if !cntRes.Covering || cntRes.PrimaryDocsRead != 0 || cntRes.Count != exp.count {
			t.Fatalf("CountDocuments(%q) got=%+v, want count=%d covering=true primary_docs_read=0", exp.tenant, cntRes, exp.count)
		}
		covRes, err := colIdx.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
			IndexName: "idx_tenant_amount_v2",
			Kind:      CoveringIndexQueryCount,
			Prefix:    []any{exp.tenant},
		})
		if err != nil {
			t.Fatalf("RunCoveringIndexQuery(%q): %v", exp.tenant, err)
		}
		if covRes.Count != exp.count || covRes.Diagnostics.PrimaryDocsRead != 0 {
			t.Fatalf("RunCoveringIndexQuery(%q) got=%+v, want count=%d primary_docs_read=0", exp.tenant, covRes, exp.count)
		}
	}

	// Malformed non-surrogate escapes and trailing garbage must still fail closed.
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	for _, badDoc := range []string{
		`{"tenant_id":"t1\q","amount":999}`,
		`{"\q":"x","tenant_id":"t1","amount":999}`,
		`{"\uD800":"x","tenant_id":"t1","amount":999} trailing`,
		`{"\uD800":"x","tenant_id":"t1"} {}`,
	} {
		if ok, err := colIdx.CheckRLSRead(ctxT1, Principal{TenantID: "t1"}, policy, []byte(badDoc)); err != nil || ok {
			t.Fatalf("CheckRLSRead(badDoc=%s) ok=%v err=%v, want false/nil", badDoc, ok, err)
		}
		if err := colIdx.CheckRLSWrite(ctxT1, Principal{TenantID: "t1"}, policy, []byte(badDoc)); !errors.Is(err, ErrRLSDenied) {
			t.Fatalf("CheckRLSWrite(badDoc=%s) err=%v, want ErrRLSDenied", badDoc, err)
		}
	}

	// Int64 ReadFilter with unpaired UTF-16 surrogate in sibling key (strict int64 rules preserved).
	intPolicy := RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{{Field: "org_id", Op: RLSPredicateEq, IsInt64: true, IntVal: 1}}, true
		},
	}
	for _, tc := range []struct {
		doc  string
		want bool
	}{
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":2,"org_id":1}`, want: true},
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":1,"org_id":2}`, want: false},
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":1,"org_id":1.5}`, want: false},
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":1,"org_id":1e0}`, want: false},
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":1,"org_id":"1"}`, want: false},
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":99999999999999999999999}`, want: false},
		{doc: `{"\uD800":"x","tenant_id":"t1","org_id":1} trailing`, want: false},
	} {
		got, err := colIdx.CheckRLSRead(ctxT1, Principal{TenantID: "t1"}, intPolicy, []byte(tc.doc))
		if err != nil {
			t.Fatalf("CheckRLSRead(int surrogate %s): %v", tc.doc, err)
		}
		if got != tc.want {
			t.Fatalf("CheckRLSRead(int surrogate %s)=%v, want %v", tc.doc, got, tc.want)
		}
	}

	// 2. Full-JSON ColumnStore with a nested column + secondary index (routes
	// through column_physical_asset.go's encoding/json column extractor)
	// verifying QueryColumnMetadataAggregates parity with GetContext on
	// unpaired UTF-16 surrogates.
	colMeta := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_surrogate_meta",
		Indexes: []IndexDefinition{
			{
				Name:       "idx_tag",
				Components: []IndexComponent{{Field: "tag", Direction: IndexDirectionAscending}},
				ValueType:  IndexValueBSONOrderedV2,
			},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "meta.amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colMeta.InsertBatch(
		[][]byte{[]byte("m1"), []byte("m2")},
		[][]byte{
			[]byte(`{"\uD800":"x","tenant_id":"t1","tag":"a","meta":{"amount":999}}`),
			[]byte(`{"tenant_id":"t1\uD800","tag":"b","meta":{"amount":555}}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(surrogate meta): %v", err)
	}
	if err := colMeta.Flush(); err != nil {
		t.Fatalf("Flush(surrogate meta): %v", err)
	}
	colMeta.SetRLSPolicy(policy)

	for _, exp := range []struct {
		tenant string
		id     string
		sum    int64
	}{
		{tenant: "t1", id: "m1", sum: 999},
		{tenant: tenantSurrogateCanon, id: "m2", sum: 555},
	} {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: exp.tenant})
		if _, err := colMeta.GetContext(ctx, []byte(exp.id)); err != nil {
			t.Fatalf("surrogate meta GetContext(%q, %s) err=%v, want visible", exp.tenant, exp.id, err)
		}
		metaRes, err := colMeta.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggSum, Column: "amount"},
		})
		if err != nil {
			t.Fatalf("surrogate meta QueryColumnMetadataAggregates(%q): %v", exp.tenant, err)
		}
		if metaRes.Values[0].Int64 != 1 || metaRes.Values[1].Int64 != exp.sum {
			t.Fatalf("surrogate meta QueryColumnMetadataAggregates(%q) got cnt=%d sum=%d, want 1/%d", exp.tenant, metaRes.Values[0].Int64, metaRes.Values[1].Int64, exp.sum)
		}
	}
}

func TestRLS_BuildAllowedDocIDSet_SchemalessTemplateV1BytesDoesNotTrustRawIndex(t *testing.T) {
	// 1. Schemaless DocumentFormatTemplateV1 (RowSchema == nil) with a
	// complete single-field IndexValueString index on tenant_id:
	// templateV1KindBytes("t1") is indexed as raw bytes "t1" in idx_tenant,
	// whereas document-level RLS materializes bytes as base64 JSON "dDE=".
	// buildRLSAllowedDocIDSet MUST NOT trust the raw IndexValueString index.
	colTV1 := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_allowset_tv1_bytes",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	})
	docStr, err := encodeTemplateV1ObjectMap(map[string]any{"tenant_id": "t1", "v": int64(1)})
	if err != nil {
		t.Fatalf("encodeTemplateV1ObjectMap(str): %v", err)
	}
	docBytes, err := encodeTemplateV1ObjectMap(map[string]any{"tenant_id": []byte("t1"), "v": int64(2)})
	if err != nil {
		t.Fatalf("encodeTemplateV1ObjectMap(bytes): %v", err)
	}
	if _, err := colTV1.InsertBatch(
		[][]byte{[]byte("doc_str"), []byte("doc_bytes")},
		[][]byte{docStr, docBytes},
	); err != nil {
		t.Fatalf("InsertBatch(tv1 bytes): %v", err)
	}

	// Prove the raw secondary index really does contain BOTH doc_str and doc_bytes under "t1".
	rawIdxSet, err := colTV1.evaluateIndexPredicateUnchecked(context.Background(), IndexedScalarPredicate{
		IndexName: "idx_tenant",
		Op:        IndexedPredicateEq,
		Value:     "t1",
	})
	if err != nil {
		t.Fatalf("evaluateIndexPredicateUnchecked: %v", err)
	}
	if len(rawIdxSet.IDs) != 2 {
		t.Fatalf("raw idx_tenant('t1') returned %d docs, want 2 (proving raw index indexes templateV1KindBytes as string)", len(rawIdxSet.IDs))
	}

	policy := RLSPolicy{Enabled: true, TenantField: "tenant_id"}
	colTV1.SetRLSPolicy(policy)
	pT1 := Principal{TenantID: "t1"}
	ctxT1 := WithPrincipal(context.Background(), pT1)

	// Document-level RLS admits doc_str and denies doc_bytes.
	if _, err := colTV1.GetContext(ctxT1, []byte("doc_str")); err != nil {
		t.Fatalf("GetContext(t1, doc_str) err=%v, want visible", err)
	}
	if _, err := colTV1.GetContext(ctxT1, []byte("doc_bytes")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(t1, doc_bytes) err=%v, want ErrNotFound", err)
	}

	// buildRLSAllowedDocIDSet must fall back to document-level RLS and return ONLY doc_str.
	allowed, err := colTV1.buildRLSAllowedDocIDSet(ctxT1, pT1, policy, nil)
	if err != nil {
		t.Fatalf("buildRLSAllowedDocIDSet(t1): %v", err)
	}
	if len(allowed.IDs) != 1 || string(allowed.IDs[0]) != "doc_str" {
		t.Fatalf("buildRLSAllowedDocIDSet(t1) got %q, want [\"doc_str\"] (must not leak bytes-typed doc_bytes)", allowed.IDs)
	}

	// 2. DocumentFormatBSON must also fall back to document-level RLS
	// (preserving BSON first-key-wins semantics).
	colBSON := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_allowset_bson",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	})
	dupBSON := w2DupKeyMustBSON(t, bson.D{
		{Key: "tenant_id", Value: "t2"},
		{Key: "tenant_id", Value: "t1"},
	})
	if _, err := colBSON.Insert([]byte("b_dup"), dupBSON); err != nil {
		t.Fatalf("Insert(bson dup): %v", err)
	}
	colBSON.SetRLSPolicy(policy)

	pT2 := Principal{TenantID: "t2"}
	ctxT2 := WithPrincipal(context.Background(), pT2)
	allowedT2, err := colBSON.buildRLSAllowedDocIDSet(ctxT2, pT2, policy, nil)
	if err != nil {
		t.Fatalf("BSON buildRLSAllowedDocIDSet(t2): %v", err)
	}
	if len(allowedT2.IDs) != 1 || string(allowedT2.IDs[0]) != "b_dup" {
		t.Fatalf("BSON buildRLSAllowedDocIDSet(t2) got %q, want [\"b_dup\"]", allowedT2.IDs)
	}
	allowedT1, err := colBSON.buildRLSAllowedDocIDSet(ctxT1, pT1, policy, nil)
	if err != nil {
		t.Fatalf("BSON buildRLSAllowedDocIDSet(t1): %v", err)
	}
	if len(allowedT1.IDs) != 0 {
		t.Fatalf("BSON buildRLSAllowedDocIDSet(t1) got %q, want []", allowedT1.IDs)
	}
}

func TestRLS_DupKeyParity_MalformedSurrogatesAndInvalidUTF8AcrossAllPaths(t *testing.T) {
	type unicodeCase struct {
		id         string
		doc        []byte
		wantTenant string
		badTenants []string
		amount     int64
	}
	cases := []unicodeCase{
		{
			id:         "u1",
			doc:        []byte(`{"tenant_id":"t1\uD800xxDC00","amount":10}`),
			wantTenant: "t1\uFFFDxxDC00",
			badTenants: []string{"t1", `t1\uD800xxDC00`, "t1\U00010000"},
			amount:     10,
		},
		{
			id:         "u2",
			doc:        []byte(`{"tenant_id":"t1\uD800\uE000","amount":20}`),
			wantTenant: "t1\uFFFD\uE000",
			badTenants: []string{"t1", "t1\uFFFD", "t1\uE000"},
			amount:     20,
		},
		{
			id:         "u3",
			doc:        []byte(`{"tenant_id":"t1\uDC00\uDC00","amount":30}`),
			wantTenant: "t1\uFFFD\uFFFD",
			badTenants: []string{"t1", "t1\uFFFD"},
			amount:     30,
		},
		{
			id:         "u4",
			doc:        []byte("{\"tenant_id\":\"t1\xff\",\"amount\":40}"),
			wantTenant: "t1\uFFFD",
			badTenants: []string{"t1", "t1\xff", "t1\uFFFD\uFFFD"},
			amount:     40,
		},
		{
			id:         "u5",
			doc:        []byte("{\"tenant_id\":\"t1\xff\xfe\",\"amount\":50}"),
			wantTenant: "t1\uFFFD\uFFFD",
			badTenants: []string{"t1", "t1\xff\xfe", "t1\uFFFD"},
			amount:     50,
		},
	}

	policy := RLSPolicy{Enabled: true, TenantField: "tenant_id"}

	// 1. Flat IndexValueString ONLY (no OrderedV2) — exercises appendJSONParserIndexScalar
	// on malformed UTF-16 surrogate patterns (\uD800xxDC00, \uD800\uE000, \uDC00\uDC00).
	// (Strict RFC 8259 flat index validation rejects raw invalid UTF-8 bytes at insert time.)
	colFlatIdx := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_flat_idx_unicode",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	ids := make([][]byte, len(cases))
	docs := make([][]byte, len(cases))
	for i, tc := range cases {
		ids[i] = []byte(tc.id)
		docs[i] = tc.doc
	}
	if _, err := colFlatIdx.InsertBatch(ids[:3], docs[:3]); err != nil {
		t.Fatalf("InsertBatch(flat idx): %v", err)
	}
	// Verify raw invalid UTF-8 is rejected fail-closed by flat IndexValueString insert,
	// while appendJSONParserIndexScalar itself still normalizes invalid UTF-8 identically to encoding/json.
	for _, tc := range cases[3:] {
		if _, err := colFlatIdx.Insert([]byte(tc.id), tc.doc); err == nil {
			t.Fatalf("flatIdx Insert(%s raw invalid UTF-8) unexpectedly succeeded", tc.id)
		}
	}
	{
		var arena indexEncodeArena
		for _, pair := range [][2]string{
			{"t1\xff", "t1\uFFFD"},
			{"t1\xff\xfe", "t1\uFFFD\uFFFD"},
		} {
			gotEnc, err := arena.appendJSONParserIndexScalar(IndexValueString, []byte(pair[0]), jsonparser.String)
			if err != nil {
				t.Fatalf("appendJSONParserIndexScalar(%q): %v", pair[0], err)
			}
			wantEnc := appendIndexStringComponent(nil, []byte(pair[1]))
			if string(gotEnc) != string(wantEnc) {
				t.Fatalf("appendJSONParserIndexScalar(%q) got=%x, want=%x", pair[0], gotEnc, wantEnc)
			}
		}
	}
	colFlatIdx.SetRLSPolicy(policy)

	for _, exp := range []struct {
		tenant string
		count  int64
	}{
		{tenant: "t1\uFFFDxxDC00", count: 1},
		{tenant: "t1\uFFFD\uE000", count: 1},
		{tenant: "t1\uFFFD\uFFFD", count: 1},
		{tenant: "t1\uFFFD", count: 0},
	} {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: exp.tenant})
		cntRes, err := colFlatIdx.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("flatIdx CountDocuments(%q): %v", exp.tenant, err)
		}
		if !cntRes.Covering || cntRes.PrimaryDocsRead != 0 || cntRes.Count != exp.count {
			t.Fatalf("flatIdx CountDocuments(%q) got=%+v, want count=%d covering=true primary_docs_read=0", exp.tenant, cntRes, exp.count)
		}
		covRes, err := colFlatIdx.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
			IndexName: "idx_tenant",
			Kind:      CoveringIndexQueryCount,
			Lower:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
			Upper:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
		})
		if err != nil {
			t.Fatalf("flatIdx RunCoveringIndexQuery(%q): %v", exp.tenant, err)
		}
		if covRes.Count != exp.count || covRes.Diagnostics.PrimaryDocsRead != 0 {
			t.Fatalf("flatIdx RunCoveringIndexQuery(%q) got=%+v, want count=%d primary_docs_read=0", exp.tenant, covRes, exp.count)
		}
	}

	// 2. Compound OrderedV2 index parity across ALL 5 cases (including raw invalid UTF-8 \xff & \xff\xfe).
	colV2 := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_v2_idx_unicode",
		Indexes: []IndexDefinition{
			{
				Name: "idx_tenant_amount_v2",
				Components: []IndexComponent{
					{Field: "tenant_id", Direction: IndexDirectionAscending},
					{Field: "amount", Direction: IndexDirectionAscending},
				},
				ValueType: IndexValueBSONOrderedV2,
			},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if _, err := colV2.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(v2 idx): %v", err)
	}
	colV2.SetRLSPolicy(policy)

	proj, err := colV2.NewRowFieldProjector([]string{"tenant_id", "amount"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, 2)

	for _, tc := range cases {
		wantCtx := WithPrincipal(context.Background(), Principal{TenantID: tc.wantTenant})
		if _, err := colV2.GetContext(wantCtx, []byte(tc.id)); err != nil {
			t.Fatalf("v2 GetContext(%q, %s) err=%v, want visible", tc.wantTenant, tc.id, err)
		}
		if err := colV2.CheckRLSWrite(wantCtx, Principal{TenantID: tc.wantTenant}, policy, tc.doc); err != nil {
			t.Fatalf("v2 CheckRLSWrite(%q, %s) err=%v, want nil", tc.wantTenant, tc.id, err)
		}
		for _, bad := range tc.badTenants {
			badCtx := WithPrincipal(context.Background(), Principal{TenantID: bad})
			if _, err := colV2.GetContext(badCtx, []byte(tc.id)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("v2 GetContext(bad=%q, %s) err=%v, want ErrNotFound", bad, tc.id, err)
			}
			if err := colV2.CheckRLSWrite(badCtx, Principal{TenantID: bad}, policy, tc.doc); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("v2 CheckRLSWrite(bad=%q, %s) err=%v, want ErrRLSDenied", bad, tc.id, err)
			}
		}

		// RowFieldProjector parity (including per-byte U+FFFD on \xff\xfe).
		ok, err := proj.Extract(tc.doc, out)
		if err != nil || !ok {
			t.Fatalf("RowFieldProjector(%s): ok=%v err=%v", tc.id, ok, err)
		}
		if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != tc.wantTenant {
			t.Fatalf("RowFieldProjector(%s) tenant=%q, want %q", tc.id, string(out[0].Bytes), tc.wantTenant)
		}
		if out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != tc.amount {
			t.Fatalf("RowFieldProjector(%s) amount=%+v, want %d", tc.id, out[1], tc.amount)
		}
	}

	// Also verify RowFieldProjector with mixed escape + invalid UTF-8 bytes before & after escape.
	if ok, err := proj.Extract([]byte("{\"tenant_id\":\"a\xff\\nb\xff\xfe\",\"amount\":7}"), out); err != nil || !ok {
		t.Fatalf("RowFieldProjector(mixed escape+invalid utf8): ok=%v err=%v", ok, err)
	} else if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != "a\uFFFD\nb\uFFFD\uFFFD" {
		t.Fatalf("RowFieldProjector(mixed escape+invalid utf8) got %q, want %q", string(out[0].Bytes), "a\uFFFD\nb\uFFFD\uFFFD")
	}

	// Expected counts per canonical tenant across u1..u5:
	// "t1\uFFFDxxDC00": 1 (u1)
	// "t1\uFFFD\uE000": 1 (u2)
	// "t1\uFFFD\uFFFD": 2 (u3, u5)
	// "t1\uFFFD":       1 (u4)
	// "t1\xff":         0
	// "t1\xff\xfe":     0
	expectedCounts := []struct {
		tenant string
		count  int64
		sum    int64
	}{
		{tenant: "t1\uFFFDxxDC00", count: 1, sum: 10},
		{tenant: "t1\uFFFD\uE000", count: 1, sum: 20},
		{tenant: "t1\uFFFD\uFFFD", count: 2, sum: 80},
		{tenant: "t1\uFFFD", count: 1, sum: 40},
		{tenant: "t1\xff", count: 0, sum: 0},
		{tenant: "t1\xff\xfe", count: 0, sum: 0},
	}

	for _, exp := range expectedCounts {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: exp.tenant})
		covRes, err := colV2.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
			IndexName: "idx_tenant_amount_v2",
			Kind:      CoveringIndexQueryCount,
			Prefix:    []any{exp.tenant},
		})
		if !utf8.ValidString(exp.tenant) {
			if err == nil {
				t.Fatalf("v2 RunCoveringIndexQuery(invalid UTF-8 %q) unexpectedly succeeded: %+v", exp.tenant, covRes)
			}
			continue
		}
		if err != nil {
			t.Fatalf("v2 RunCoveringIndexQuery(%q): %v", exp.tenant, err)
		}
		if covRes.Count != exp.count || covRes.Diagnostics.PrimaryDocsRead != 0 {
			t.Fatalf("v2 RunCoveringIndexQuery(%q) got=%+v, want count=%d primary_docs_read=0", exp.tenant, covRes, exp.count)
		}
	}

	// 3. Flat ColumnStore (top-level columns, exercises columnJSONParserStringBytes & exact JSON fallback).
	colFlatCS := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_flat_cs_unicode",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colFlatCS.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(flat cs): %v", err)
	}
	if err := colFlatCS.Flush(); err != nil {
		t.Fatalf("Flush(flat cs): %v", err)
	}
	colFlatCS.SetRLSPolicy(policy)
	for _, exp := range expectedCounts {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: exp.tenant})
		// Oracle-free retained-document fallback returns exact GetContext-consistent
		// aggregates even for U+FFFD / invalid-UTF-8 principals on RetainedPayloadFull JSON.
		res, err := colFlatCS.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggSum, Column: "amount"},
		})
		if err != nil {
			t.Fatalf("flatCS QueryColumnMetadataAggregates(%q): %v", exp.tenant, err)
		}
		if res.Values[0].Int64 != exp.count {
			t.Fatalf("flatCS QueryColumnMetadataAggregates(%q) cnt=%d, want %d", exp.tenant, res.Values[0].Int64, exp.count)
		}
		if exp.count > 0 && res.Values[1].Int64 != exp.sum {
			t.Fatalf("flatCS QueryColumnMetadataAggregates(%q) sum=%d, want %d", exp.tenant, res.Values[1].Int64, exp.sum)
		}
		var scanCnt, scanSum int64
		if _, err := colFlatCS.ScanProjectedColumnsParallel(ctx, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, b *ProjectedColumnBatch) error {
			for r := 0; r < b.Rows; r++ {
				if b.Visible != nil && !b.Visible[r] {
					continue
				}
				scanCnt++
				scanSum += b.Columns[0].Int64s[r]
			}
			return nil
		}); err != nil {
			t.Fatalf("flatCS ScanProjectedColumnsParallel(%q): %v", exp.tenant, err)
		}
		if scanCnt != exp.count || scanSum != exp.sum {
			t.Fatalf("flatCS ScanProjectedColumnsParallel(%q) got cnt=%d sum=%d, want %d/%d", exp.tenant, scanCnt, scanSum, exp.count, exp.sum)
		}
	}

	// 4. Nested ColumnStore (forces encoding/json column extractor).
	colNestedCS := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_nested_cs_unicode",
		Indexes: []IndexDefinition{
			{
				Name:       "idx_tag",
				Components: []IndexComponent{{Field: "tag", Direction: IndexDirectionAscending}},
				ValueType:  IndexValueBSONOrderedV2,
			},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "meta.amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	nestedDocs := [][]byte{
		[]byte(`{"tenant_id":"t1\uD800xxDC00","tag":"a","meta":{"amount":10}}`),
		[]byte(`{"tenant_id":"t1\uD800\uE000","tag":"b","meta":{"amount":20}}`),
		[]byte(`{"tenant_id":"t1\uDC00\uDC00","tag":"c","meta":{"amount":30}}`),
		[]byte("{\"tenant_id\":\"t1\xff\",\"tag\":\"d\",\"meta\":{\"amount\":40}}"),
		[]byte("{\"tenant_id\":\"t1\xff\xfe\",\"tag\":\"e\",\"meta\":{\"amount\":50}}"),
	}
	if _, err := colNestedCS.InsertBatch(ids, nestedDocs); err != nil {
		t.Fatalf("InsertBatch(nested cs): %v", err)
	}
	if err := colNestedCS.Flush(); err != nil {
		t.Fatalf("Flush(nested cs): %v", err)
	}
	colNestedCS.SetRLSPolicy(policy)
	for _, exp := range expectedCounts {
		ctx := WithPrincipal(context.Background(), Principal{TenantID: exp.tenant})
		res, err := colNestedCS.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggSum, Column: "amount"},
		})
		if err != nil {
			t.Fatalf("nestedCS QueryColumnMetadataAggregates(%q): %v", exp.tenant, err)
		}
		if res.Values[0].Int64 != exp.count {
			t.Fatalf("nestedCS QueryColumnMetadataAggregates(%q) cnt=%d, want %d", exp.tenant, res.Values[0].Int64, exp.count)
		}
		if exp.count > 0 && res.Values[1].Int64 != exp.sum {
			t.Fatalf("nestedCS QueryColumnMetadataAggregates(%q) sum=%d, want %d", exp.tenant, res.Values[1].Int64, exp.sum)
		}
		var scanCnt, scanSum int64
		if _, err := colNestedCS.ScanProjectedColumnsParallel(ctx, []string{"amount"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, b *ProjectedColumnBatch) error {
			for r := 0; r < b.Rows; r++ {
				if b.Visible != nil && !b.Visible[r] {
					continue
				}
				scanCnt++
				scanSum += b.Columns[0].Int64s[r]
			}
			return nil
		}); err != nil {
			t.Fatalf("nestedCS ScanProjectedColumnsParallel(%q): %v", exp.tenant, err)
		}
		if scanCnt != exp.count || scanSum != exp.sum {
			t.Fatalf("nestedCS ScanProjectedColumnsParallel(%q) got cnt=%d sum=%d, want %d/%d", exp.tenant, scanCnt, scanSum, exp.count, exp.sum)
		}
	}

	// 5. rlsTrustsSecondaryTenantIndex must reject RowSchema when tenantField is RowColBytes.
	bytesMeta := CollectionMeta{
		Name: "row_bytes_tenant",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "tenant_id", Type: RowColBytes},
				},
			},
		},
	}
	if rlsTrustsSecondaryTenantIndex(bytesMeta, "tenant_id") {
		t.Fatalf("rlsTrustsSecondaryTenantIndex must return false when RowSchema tenant column is RowColBytes")
	}
	strMeta := bytesMeta
	strMeta.Options.RowSchema = &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "tenant_id", Type: RowColString},
		},
	}
	if !rlsTrustsSecondaryTenantIndex(strMeta, "tenant_id") {
		t.Fatalf("rlsTrustsSecondaryTenantIndex must return true when RowSchema tenant column is RowColString")
	}
}

func TestRLS_DupKeyParity_PrimaryPathRejectsMalformedJSONWithoutUnicodeEscape(t *testing.T) {
	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name:    "w2_dupkey_primary_malformed",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	strPolicy := RLSPolicy{Enabled: true, TenantField: "tenant_id"}
	intPolicy := RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{{Field: "org_id", Op: RLSPredicateEq, IsInt64: true, IntVal: 1}}, true
		},
	}
	pT1 := Principal{TenantID: "t1"}
	ctxT1 := WithPrincipal(context.Background(), pT1)

	malformedStringDocs := []string{
		`{"tenant_id":"t1"} trailing`,
		`{"tenant_id":"t1"} {}`,
		`{"tenant_id":"t1",}`,
		`{"tenant_id":"t1","bad":nope}`,
	}
	for _, doc := range malformedStringDocs {
		if ok, err := col.CheckRLSRead(ctxT1, pT1, strPolicy, []byte(doc)); err != nil || ok {
			t.Fatalf("CheckRLSRead(str malformed=%s) ok=%v err=%v, want false/nil", doc, ok, err)
		}
		if err := col.CheckRLSWrite(ctxT1, pT1, strPolicy, []byte(doc)); !errors.Is(err, ErrRLSDenied) {
			t.Fatalf("CheckRLSWrite(str malformed=%s) err=%v, want ErrRLSDenied", doc, err)
		}
	}

	malformedIntDocs := []string{
		`{"tenant_id":"t1","org_id":1} trailing`,
		`{"tenant_id":"t1","org_id":1} {}`,
		`{"tenant_id":"t1","org_id":1,}`,
		`{"tenant_id":"t1","org_id":1,"bad":nope}`,
	}
	for _, doc := range malformedIntDocs {
		if ok, err := col.CheckRLSRead(ctxT1, pT1, intPolicy, []byte(doc)); err != nil || ok {
			t.Fatalf("CheckRLSRead(int malformed=%s) ok=%v err=%v, want false/nil", doc, ok, err)
		}
	}
}

func TestRLS_CountDocuments_FullJSONExplicitFilterMatchesScanDocumentsByFilter(t *testing.T) {
	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_count_explicit_filter",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
			{Name: "idx_status", Field: "status", ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","status":"open","status":"closed"}`),
			[]byte(`{"tenant_id":"t2","tenant_id":"t1","status":"open"}`),
			[]byte(`{"tenant_id":"t2","status":"open"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})

	// Empty filter on full-JSON under RLS still uses the covering index fast path.
	emptyCnt, err := col.CountDocuments(ctxT1, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(empty): %v", err)
	}
	if !emptyCnt.Covering || emptyCnt.PrimaryDocsRead != 0 || emptyCnt.Count != 2 {
		t.Fatalf("CountDocuments(empty) got=%+v, want count=2 covering=true primary_docs_read=0", emptyCnt)
	}

	// Explicit caller filters on full-JSON under RLS must NOT bypass DocumentFilter
	// via index shortcuts; CountDocuments must agree 100% with ScanDocumentsByFilter.
	filters := []struct {
		name      string
		filter    DocumentFilter
		wantCount int64
	}{
		{
			name:      "status_eq_open_first_key",
			filter:    DocumentFilter{Predicates: []FieldPredicate{{Field: "status", Op: FilterOpEq, Value: FieldString("open")}}},
			wantCount: 2,
		},
		{
			name:      "status_eq_closed_second_key",
			filter:    DocumentFilter{Predicates: []FieldPredicate{{Field: "status", Op: FilterOpEq, Value: FieldString("closed")}}},
			wantCount: 0,
		},
		{
			name:      "tenant_eq_t2_first_key_on_t1_doc",
			filter:    DocumentFilter{Predicates: []FieldPredicate{{Field: "tenant_id", Op: FilterOpEq, Value: FieldString("t2")}}},
			wantCount: 1,
		},
	}
	for _, tc := range filters {
		t.Run(tc.name, func(t *testing.T) {
			scanDocs, _, err := col.ScanDocumentsByFilter(ctxT1, tc.filter, 0, 0)
			if err != nil {
				t.Fatalf("ScanDocumentsByFilter(%s): %v", tc.name, err)
			}
			cntRes, err := col.CountDocuments(ctxT1, tc.filter, CountOptions{})
			if err != nil {
				t.Fatalf("CountDocuments(%s): %v", tc.name, err)
			}
			if cntRes.Covering {
				t.Fatalf("CountDocuments(%s) must not use covering shortcut on full-JSON with explicit filter: %+v", tc.name, cntRes)
			}
			if cntRes.Count != int64(len(scanDocs)) || cntRes.Count != tc.wantCount {
				t.Fatalf("CountDocuments(%s)=%d, ScanDocumentsByFilter=%d, want %d", tc.name, cntRes.Count, len(scanDocs), tc.wantCount)
			}
		})
	}
}

func TestRLS_DupKeyParity_MemberNameCanonicalizationFlatColumnStoreAndPlanner(t *testing.T) {
	// 1. Escaped key normalizing to "tenant_id" on BOTH flat ColumnStore and flat IndexValueString.
	docEscKey := []byte(`{"tenant_id":"t1","tenant\u005fid":"t2","amount":20}`)
	docSurrKey := []byte(`{"t\uD800":"t1","t\uFFFD":"t2","amount":30}`)

	// 1a. Flat ColumnStore (escaped member name + invalid UTF-8 member name normalizing to "t\uFFFD").
	const keyFFFD = "t\uFFFD"
	docUTF8Key := []byte("{\"t\uFFFD\":\"t1\",\"t\xff\":\"t2\",\"amount\":10}")

	colCS := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_member_canon_cs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_col", Path: keyFFFD, ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colCS.InsertBatch(
		[][]byte{[]byte("k1"), []byte("k2")},
		[][]byte{docUTF8Key, docSurrKey},
	); err != nil {
		t.Fatalf("InsertBatch(member canon cs): %v", err)
	}
	if err := colCS.Flush(); err != nil {
		t.Fatalf("Flush(member canon cs): %v", err)
	}
	policyFFFD := RLSPolicy{Enabled: true, TenantField: keyFFFD}
	colCS.SetRLSPolicy(policyFFFD)

	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})
	for _, id := range []string{"k1", "k2"} {
		if _, err := colCS.GetContext(ctxT1, []byte(id)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetContext(t1, %s) err=%v, want ErrNotFound", id, err)
		}
		if _, err := colCS.GetContext(ctxT2, []byte(id)); err != nil {
			t.Fatalf("GetContext(t2, %s) err=%v, want visible", id, err)
		}
	}
	// CheckRLSWrite must agree with GetContext ("t2" allowed, "t1" denied).
	for _, doc := range [][]byte{docUTF8Key, docSurrKey} {
		if err := colCS.CheckRLSWrite(ctxT1, Principal{TenantID: "t1"}, policyFFFD, doc); !errors.Is(err, ErrRLSDenied) {
			t.Fatalf("CheckRLSWrite(t1) err=%v, want ErrRLSDenied", err)
		}
		if err := colCS.CheckRLSWrite(ctxT2, Principal{TenantID: "t2"}, policyFFFD, doc); err != nil {
			t.Fatalf("CheckRLSWrite(t2) err=%v, want nil", err)
		}
	}
	// RowFieldProjector must agree on both invalid-UTF-8 and unpaired-surrogate member names.
	projFFFD, err := colCS.NewRowFieldProjector([]string{keyFFFD, "amount"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(keyFFFD): %v", err)
	}
	defer func() { _ = projFFFD.Close() }()
	out := make([]ProjectedScalar, 2)
	for _, doc := range [][]byte{docUTF8Key, docSurrKey} {
		ok, err := projFFFD.Extract(doc, out)
		if err != nil || !ok {
			t.Fatalf("RowFieldProjector(%s): ok=%v err=%v", doc, ok, err)
		}
		if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != "t2" {
			t.Fatalf("RowFieldProjector(%s) got %q, want t2", doc, string(out[0].Bytes))
		}
	}
	// QueryColumnMetadataAggregates (t1/t2 are valid UTF-8 without U+FFFD!) must agree 100%:
	// t2 sees cnt=2 sum=40, t1 sees cnt=0!
	metaT2, err := colCS.QueryColumnMetadataAggregates(ctxT2, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t2): %v", err)
	}
	if metaT2.Values[0].Int64 != 2 || metaT2.Values[1].Int64 != 40 {
		t.Fatalf("QueryColumnMetadataAggregates(t2) got cnt=%d sum=%d, want 2/40", metaT2.Values[0].Int64, metaT2.Values[1].Int64)
	}
	metaT1, err := colCS.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1): %v", err)
	}
	if metaT1.Values[0].Int64 != 0 {
		t.Fatalf("QueryColumnMetadataAggregates(t1) got cnt=%d, want 0", metaT1.Values[0].Int64)
	}

	// 1b. Flat IndexValueString (planner.go fallback when !utf8.Valid || contains \u in member name).
	colIdx := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_member_canon_idx",
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	// Include malformed surrogate in escaped sibling key alongside escaped tenant_id key.
	docEscSibling := []byte(`{"\uD800xxDC00":"x","tenant_id":"t1","tenant\u005fid":"t2","amount":25}`)
	if _, err := colIdx.InsertBatch(
		[][]byte{[]byte("e1"), []byte("e2")},
		[][]byte{docEscKey, docEscSibling},
	); err != nil {
		t.Fatalf("InsertBatch(member canon idx): %v", err)
	}
	colIdx.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	cntT2, err := colIdx.CountDocuments(ctxT2, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(t2): %v", err)
	}
	if !cntT2.Covering || cntT2.PrimaryDocsRead != 0 || cntT2.Count != 2 {
		t.Fatalf("CountDocuments(t2) got=%+v, want count=2 covering=true primary_docs_read=0", cntT2)
	}
	cntT1, err := colIdx.CountDocuments(ctxT1, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(t1): %v", err)
	}
	if !cntT1.Covering || cntT1.PrimaryDocsRead != 0 || cntT1.Count != 0 {
		t.Fatalf("CountDocuments(t1) got=%+v, want count=0 covering=true primary_docs_read=0", cntT1)
	}

	// Also verify flat ColumnStore directly with escaped member name {"tenant_id":"t1","tenant\u005fid":"t2","amount":20}.
	colFlatEscCS := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_member_canon_flat_esc_cs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colFlatEscCS.InsertBatch([][]byte{[]byte("e1")}, [][]byte{docEscKey}); err != nil {
		t.Fatalf("InsertBatch(flat esc cs): %v", err)
	}
	if err := colFlatEscCS.Flush(); err != nil {
		t.Fatalf("Flush(flat esc cs): %v", err)
	}
	colFlatEscCS.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	escMetaT2, err := colFlatEscCS.QueryColumnMetadataAggregates(ctxT2, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("flatEscCS QueryColumnMetadataAggregates(t2): %v", err)
	}
	if escMetaT2.Values[0].Int64 != 1 || escMetaT2.Values[1].Int64 != 20 {
		t.Fatalf("flatEscCS QueryColumnMetadataAggregates(t2) got cnt=%d sum=%d, want 1/20", escMetaT2.Values[0].Int64, escMetaT2.Values[1].Int64)
	}
	escMetaT1, err := colFlatEscCS.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("flatEscCS QueryColumnMetadataAggregates(t1): %v", err)
	}
	if escMetaT1.Values[0].Int64 != 0 {
		t.Fatalf("flatEscCS QueryColumnMetadataAggregates(t1) got cnt=%d, want 0", escMetaT1.Values[0].Int64)
	}
}

func TestRLS_MetadataAggregates_RetainedFullJSONRejectsInvalidUTF8AndReplacementRune(t *testing.T) {
	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_meta_utf8_guard",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	// Flush two separate parts: part 1 for t1 (amount=100), part 2 for t2 (amount=500).
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1")},
		[][]byte{[]byte(`{"tenant_id":"t1","amount":100}`)},
	); err != nil {
		t.Fatalf("InsertBatch(t1): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(t1): %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d2"), []byte("d3")},
		[][]byte{
			[]byte(`{"tenant_id":"t2","amount":500}`),
			[]byte(`{"tenant_id":"t1\uD800","amount":77}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(t2+fffd): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(t2+fffd): %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// 1. Normal valid-UTF-8 principal without U+FFFD hits the fast metadata path.
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	resOK, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1): %v", err)
	}
	if resOK.Values[0].Int64 != 1 || resOK.Values[1].Int64 != 100 || resOK.PartsScanned != 1 {
		t.Fatalf("QueryColumnMetadataAggregates(t1) got cnt=%d sum=%d parts=%d, want 1/100/1", resOK.Values[0].Int64, resOK.Values[1].Int64, resOK.PartsScanned)
	}

	// 2. U+FFFD-containing principal and invalid-UTF-8 principal fall back
	// transparently to retained-document RLS (exact results, zero error oracle).
	ctxFFFD := WithPrincipal(context.Background(), Principal{TenantID: "t1\uFFFD"})
	resFFFD, err := col.QueryColumnMetadataAggregates(ctxFFFD, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
		{Op: ColumnMetadataAggMin, Column: "amount"},
		{Op: ColumnMetadataAggMax, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1\\uFFFD): %v", err)
	}
	if resFFFD.Values[0].Int64 != 1 || resFFFD.Values[1].Int64 != 77 || resFFFD.Values[2].Int64 != 77 || resFFFD.Values[3].Int64 != 77 {
		t.Fatalf("QueryColumnMetadataAggregates(t1\\uFFFD) got=%+v, want cnt=1 sum=77 min=77 max=77", resFFFD.Values)
	}
	ctxInvalid := WithPrincipal(context.Background(), Principal{TenantID: "t1\xff"})
	resInvalid, err := col.QueryColumnMetadataAggregates(ctxInvalid, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1\\xff): %v", err)
	}
	if resInvalid.Values[0].Int64 != 0 {
		t.Fatalf("QueryColumnMetadataAggregates(t1\\xff) cnt=%d, want 0", resInvalid.Values[0].Int64)
	}

	// 3. Unrelated part with pre-upgrade invalid-UTF-8 tenant dictionary bounds
	// must NOT expose an error oracle: valid tenant t1 and disjoint tenant t9
	// both succeed via retained-document fallback with exact authorized results.
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
	}
	defer closeView()
	if len(view.TypedColumnPartRefs) < 2 {
		t.Fatalf("expected >= 2 TypedColumnPartRefs, got %d", len(view.TypedColumnPartRefs))
	}
	// Poison the second (t2/t1\uFFFD) part's cached tenant bounds with invalid UTF-8.
	cacheKey, ok := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, view.TypedColumnPartRefs[1].Ref, "tenant_id")
	if !ok {
		t.Fatalf("expected cacheable columnMetaStringMinMaxCacheKeyForRef")
	}
	t.Cleanup(globalColumnMetaStringMinMaxCache.reset)
	globalColumnMetaStringMinMaxCache.put(cacheKey, columnMetaStringMinMaxCacheVal{
		rows:     2,
		granules: 1,
		found:    true,
		hasValue: true,
		minStr:   "a\xff",
		maxStr:   "z\xff",
	})
	resOracleFreeT1, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1 with invalid-UTF-8 unrelated part bounds) err=%v, want exact fallback", err)
	}
	if resOracleFreeT1.Values[0].Int64 != 1 || resOracleFreeT1.Values[1].Int64 != 100 {
		t.Fatalf("QueryColumnMetadataAggregates(t1 invalid bounds fallback) got cnt=%d sum=%d, want 1/100", resOracleFreeT1.Values[0].Int64, resOracleFreeT1.Values[1].Int64)
	}
	ctxT9 := WithPrincipal(context.Background(), Principal{TenantID: "t9"})
	resOracleFreeT9, err := col.QueryColumnMetadataAggregates(ctxT9, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t9 with invalid-UTF-8 part bounds) err=%v, want 0 (no error oracle)", err)
	}
	if resOracleFreeT9.Values[0].Int64 != 0 {
		t.Fatalf("QueryColumnMetadataAggregates(t9 invalid bounds fallback) cnt=%d, want 0", resOracleFreeT9.Values[0].Int64)
	}

	// 4. U+FFFD-containing configured tenant field name (rlsTenantCol) MUST
	// bypass the tenant column dictionary (even when cached bounds claim a
	// stale pre-upgrade value) and return exact GetContext-consistent rows.
	const fffdField = "t\uFFFD"
	colField := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_meta_fffd_field_path",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_col", Path: fffdField, ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colField.InsertBatch(
		[][]byte{[]byte("f1")},
		[][]byte{[]byte("{\"t\uFFFD\":\"t1\",\"t\xff\":\"t2\",\"amount\":42}")},
	); err != nil {
		t.Fatalf("InsertBatch(fffdField): %v", err)
	}
	if err := colField.Flush(); err != nil {
		t.Fatalf("Flush(fffdField): %v", err)
	}
	// Simulate a pre-upgrade part whose dictionary claimed min=max="t1" instead of "t2".
	fieldView, closeFieldView, err := colField.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView(fffdField): %v", err)
	}
	defer closeFieldView()
	if fKey, ok := columnMetaStringMinMaxCacheKeyForRef(fieldView.ColumnAssetRootDir, fieldView.TypedColumnPartRefs[0].Ref, "tenant_col"); ok {
		globalColumnMetaStringMinMaxCache.put(fKey, columnMetaStringMinMaxCacheVal{
			rows:     1,
			granules: 1,
			found:    true,
			hasValue: true,
			minStr:   "t1",
			maxStr:   "t1",
		})
	}
	colField.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: fffdField})

	// Must bypass stale pre-upgrade dictionary and match GetContext (t1 sees 0, t2 sees 1/42).
	resFieldT1, err := colField.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("fffdField QueryColumnMetadataAggregates(t1): %v", err)
	}
	if resFieldT1.Values[0].Int64 != 0 {
		t.Fatalf("fffdField QueryColumnMetadataAggregates(t1) cnt=%d, want 0 (must not trust stale pre-upgrade dictionary)", resFieldT1.Values[0].Int64)
	}
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})
	resFieldT2, err := colField.QueryColumnMetadataAggregates(ctxT2, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("fffdField QueryColumnMetadataAggregates(t2): %v", err)
	}
	if resFieldT2.Values[0].Int64 != 1 || resFieldT2.Values[1].Int64 != 42 {
		t.Fatalf("fffdField QueryColumnMetadataAggregates(t2) got cnt=%d sum=%d, want 1/42", resFieldT2.Values[0].Int64, resFieldT2.Values[1].Int64)
	}
}

func TestRowFieldProjector_FullJSONObjectScan_MalformedDocsAndDeferredSlotErrors(t *testing.T) {
	// Defensive guard: empty tenantField must never trust secondary tenant indexes.
	if rlsTrustsSecondaryTenantIndex(CollectionMeta{Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}, "") {
		t.Fatalf("rlsTrustsSecondaryTenantIndex with empty tenantField must return false")
	}

	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name:    "w2_dupkey_proj_malformed_deferred",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	proj, err := col.NewRowFieldProjector([]string{"tenant_id", "amount", "x"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, 3)

	// 1. Whole-document validation under fullJSONObjectScan rejects all malformed JSON shapes.
	malformedDocs := []string{
		`{"tenant_id":"t1","amount":10} trailing`,
		`{"tenant_id":"t1","amount":20,"bad":{nope}}`,
		`{"tenant_id":"t1","amount":30,"bad":"x\q"}`,
		`{"tenant_id":"t1","amount":40,"bad":[1,]}`,
		`{"tenant_id":"t1","amount":50,"bad":1..2}`,
	}
	for _, doc := range malformedDocs {
		if _, err := proj.Extract([]byte(doc), out); err == nil {
			t.Fatalf("RowFieldProjector.Extract(malformed=%s) unexpectedly succeeded: out=%+v", doc, out)
		}
	}

	// 2. Deferred per-slot conversion errors under FullJSONObjectScan:
	// overwritten out-of-range number (1e1000) succeeds when superseded by a later duplicate key.
	ok, err := proj.Extract([]byte(`{"tenant_id":"t1","x":1,"x":1e1000,"x":2}`), out)
	if err != nil || !ok {
		t.Fatalf("Extract(overwritten 1e1000): ok=%v err=%v", ok, err)
	}
	if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != "t1" ||
		out[2].Kind != ProjectedScalarInt64 || out[2].Int64 != 2 {
		t.Fatalf("Extract(overwritten 1e1000) out=%+v, want tenant=t1 x=2", out)
	}

	// Winning out-of-range number (1e1000 as last occurrence) MUST still return an error.
	if _, err := proj.Extract([]byte(`{"tenant_id":"t1","x":1,"x":1e1000}`), out); err == nil {
		t.Fatalf("Extract(winning 1e1000) unexpectedly succeeded: out=%+v", out)
	}

	// Nested deferred slot errors must be cleared when a later duplicate parent replaces the object.
	projNested, err := col.NewRowFieldProjector([]string{"org", "org.x"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector(nested): %v", err)
	}
	defer func() { _ = projNested.Close() }()
	out2 := make([]ProjectedScalar, 2)
	ok, err = projNested.Extract([]byte(`{"org":{"x":1e1000},"org":{"other":1}}`), out2)
	if err != nil || !ok || out2[1].Kind != ProjectedScalarMissing {
		t.Fatalf("Extract(nested obj->obj cleared 1e1000): ok=%v err=%v out=%+v", ok, err, out2)
	}
	ok, err = projNested.Extract([]byte(`{"org":{"x":1e1000},"org":42}`), out2)
	if err != nil || !ok || out2[0].Kind != ProjectedScalarInt64 || out2[0].Int64 != 42 || out2[1].Kind != ProjectedScalarMissing {
		t.Fatalf("Extract(nested obj->scalar cleared 1e1000): ok=%v err=%v out=%+v", ok, err, out2)
	}

	// 3. Plain JSON RunColumnAnalyticalQuery row fallback enforces whole-document validation via RowFieldProjector.
	colPlain := w2DupKeyOpenCol(t, &CollectionMeta{
		Name:    "w2_dupkey_plain_aq_malformed",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if _, err := colPlain.Insert([]byte("good1"), []byte(`{"tenant_id":"t1","amount":10}`)); err != nil {
		t.Fatalf("Insert(good1): %v", err)
	}
	if _, err := colPlain.Insert([]byte("bad1"), []byte(`{"tenant_id":"t1","amount":20,"bad":{nope}}`)); err != nil {
		t.Fatalf("Insert(bad1): %v", err)
	}
	colPlain.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	if _, err := colPlain.GetContext(ctxT1, []byte("bad1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(t1, bad1) err=%v, want ErrNotFound", err)
	}
	if res, err := colPlain.RunColumnAnalyticalQuery(ctxT1, ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupSumInt64,
		GroupColumn: "tenant_id",
		ValueColumn: "amount",
		Predicates: []ColumnPhysicalQueryPredicate{
			{Column: "tenant_id", Kind: ColumnPhysicalQueryPredicateEqual, Value: "t1"},
		},
	}); err == nil {
		// If row fallback skips malformed rows instead of erroring, it MUST NOT include bad1's amount=20.
		if len(res.Groups) != 1 || res.Groups[0].Int64 != 10 {
			t.Fatalf("RunColumnAnalyticalQuery(plain malformed) groups=%+v, want error or sum=10 (never leaking bad1)", res.Groups)
		}
	}
}

func TestPlanner_ExtendedJSONNumericWrappersWithUnicodeAndSurrogateEscapes(t *testing.T) {
	// 1. Ordinary ASCII \u escape alongside Extended JSON numeric wrappers stays
	// on the fast ObjectEach path (ok=true) AND indexes cleanly.
	runtimes := mustCompileIndexRuntimes(t, []IndexDefinition{
		{Name: "idx_age", Field: "age", ValueType: IndexValueInt64},
		{Name: "idx_score", Field: "score", ValueType: IndexValueDouble},
		{Name: "idx_note", Field: "note", ValueType: IndexValueString},
	})
	opts := collectionOptions{documentFormat: DocumentFormatJSON}

	docASCIIEsc := []byte(`{"age":{"$numberLong":"42"},"score":{"$numberDouble":"3.5"},"n\u006fte":"ok"}`)
	var fastEnc indexEncodeArena
	gotFast, okFast, err := orderedJSONRootIndexStateForDocumentFastPath(docASCIIEsc, runtimes, opts, &fastEnc)
	if err != nil || !okFast {
		t.Fatalf("orderedJSONRootIndexStateForDocumentFastPath(ASCII \\u + Extended JSON) ok=%v err=%v, want ok=true err=nil", okFast, err)
	}
	if len(gotFast.valuesAt(0)) != 1 || len(gotFast.valuesAt(1)) != 1 || len(gotFast.valuesAt(2)) != 1 {
		t.Fatalf("fast path missing encoded values: age=%d score=%d note=%d", len(gotFast.valuesAt(0)), len(gotFast.valuesAt(1)), len(gotFast.valuesAt(2)))
	}

	// 2. Surrogate escape alongside Extended JSON numeric wrappers falls back
	// to encoding/json (ok=false on fast path) AND still indexes Extended JSON
	// $numberLong/$numberDouble cleanly via indexInt64Value / indexDoubleValue.
	docSurrEsc := []byte(`{"age":{"$numberLong":"42"},"score":{"$numberDouble":"3.5"},"\uD800":"x","note":"ok"}`)
	var surrFastEnc indexEncodeArena
	_, okSurrFast, err := orderedJSONRootIndexStateForDocumentFastPath(docSurrEsc, runtimes, opts, &surrFastEnc)
	if err != nil || okSurrFast {
		t.Fatalf("orderedJSONRootIndexStateForDocumentFastPath(surrogate \\uD800) ok=%v err=%v, want ok=false err=nil", okSurrFast, err)
	}

	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_extjson_unicode",
		Indexes: []IndexDefinition{
			{Name: "idx_age", Field: "age", ValueType: IndexValueInt64},
			{Name: "idx_score", Field: "score", ValueType: IndexValueDouble},
			{Name: "idx_note", Field: "note", ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if _, err := col.InsertBatch(
		[][]byte{[]byte("e1"), []byte("e2")},
		[][]byte{docASCIIEsc, docSurrEsc},
	); err != nil {
		t.Fatalf("InsertBatch(extjson unicode + surrogate): %v", err)
	}
	cntAge, err := col.CountDocuments(context.Background(), DocumentFilter{
		Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(42)}},
	}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(age==42): %v", err)
	}
	if cntAge.Count != 2 {
		t.Fatalf("CountDocuments(age==42) got=%d, want 2", cntAge.Count)
	}
}

func TestRLS_DupKeyParity_NestedFlatIndexSurrogateAndInvalidUTF8(t *testing.T) {
	// 1. Nested flat IndexValueString on "org.t\U00010000" where the top-level
	// key "org" has NO escapes (so scanStrictJSONObjectRootFields returns
	// handled=true), while the nested object contains a malformed surrogate
	// key "t\uD800xxDC00" that jsonparser.ObjectEach would mis-decode as
	// "t\U00010000" ("t2") instead of "t\uFFFDxxDC00".
	const nestedSurrField = "org.t\U00010000"
	colSurr := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_nested_flat_surr",
		Indexes: []IndexDefinition{
			{Name: "idx_nested_tenant", Field: nestedSurrField, ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	docSurr := []byte("{\"org\":{\"t\U00010000\":\"t1\",\"t\\uD800xxDC00\":\"t2\"}}")
	if _, err := colSurr.Insert([]byte("ns1"), docSurr); err != nil {
		t.Fatalf("Insert(nested surrogate): %v", err)
	}
	policySurr := RLSPolicy{Enabled: true, TenantField: nestedSurrField}
	colSurr.SetRLSPolicy(policySurr)

	for _, exp := range []struct {
		tenant string
		want   int64
	}{
		{tenant: "t1", want: 1},
		{tenant: "t2", want: 0},
	} {
		p := Principal{TenantID: exp.tenant}
		ctx := WithPrincipal(context.Background(), p)

		_, getErr := colSurr.GetContext(ctx, []byte("ns1"))
		if exp.want == 1 && getErr != nil {
			t.Fatalf("GetContext(%s) err=%v, want visible", exp.tenant, getErr)
		}
		if exp.want == 0 && !errors.Is(getErr, ErrNotFound) {
			t.Fatalf("GetContext(%s) err=%v, want ErrNotFound", exp.tenant, getErr)
		}

		cntRes, err := colSurr.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("CountDocuments(%s): %v", exp.tenant, err)
		}
		if !cntRes.Covering || cntRes.PrimaryDocsRead != 0 || cntRes.Count != exp.want {
			t.Fatalf("CountDocuments(%s) got=%+v, want count=%d covering=true primary_docs_read=0", exp.tenant, cntRes, exp.want)
		}

		covRes, err := colSurr.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
			IndexName: "idx_nested_tenant",
			Kind:      CoveringIndexQueryCount,
			Lower:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
			Upper:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
		})
		if err != nil {
			t.Fatalf("RunCoveringIndexQuery(%s): %v", exp.tenant, err)
		}
		if covRes.Count != exp.want || covRes.Diagnostics.PrimaryDocsRead != 0 {
			t.Fatalf("RunCoveringIndexQuery(%s) got=%+v, want count=%d primary_docs_read=0", exp.tenant, covRes, exp.want)
		}

		allowed, err := colSurr.buildRLSAllowedDocIDSet(ctx, p, policySurr, nil)
		if err != nil {
			t.Fatalf("buildRLSAllowedDocIDSet(%s): %v", exp.tenant, err)
		}
		if int64(len(allowed.IDs)) != exp.want {
			t.Fatalf("buildRLSAllowedDocIDSet(%s) got %q, want len=%d", exp.tenant, allowed.IDs, exp.want)
		}
	}

	// 2. Nested flat IndexValueString with raw invalid UTF-8 in nested key & value.
	const nestedFFFDField = "org.t\uFFFD"
	colUTF8 := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_nested_flat_utf8",
		Indexes: []IndexDefinition{
			{Name: "idx_nested_tenant", Field: nestedFFFDField, ValueType: IndexValueString},
		},
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	// Unescaped top-level key "org" with raw invalid UTF-8 inside nested object
	// is rejected fail-closed by scanStrictJSONObjectRootFields.
	if _, err := colUTF8.Insert([]byte("bad_strict"), []byte("{\"org\":{\"t\uFFFD\":\"t1\",\"t\xff\":\"t2\"}}")); err == nil {
		t.Fatalf("Insert(unescaped org with raw invalid UTF-8) unexpectedly succeeded")
	}
	// Escaped top-level key "\u006frg" routes through !handled -> !utf8.Valid -> encoding/json
	// so nested invalid-UTF-8 key ("t\xff" -> "t\uFFFD") and value ("t1\xff" -> "t1\uFFFD")
	// match GetContext across CountDocuments, RunCoveringIndexQuery, and buildRLSAllowedDocIDSet.
	docNestedKeyUTF8 := []byte("{\"\\u006frg\":{\"t\uFFFD\":\"t1\",\"t\xff\":\"t2\"}}")
	docNestedValUTF8 := []byte("{\"\\u006frg\":{\"t\uFFFD\":\"t1\xff\"}}")
	if _, err := colUTF8.InsertBatch(
		[][]byte{[]byte("nk1"), []byte("nv1")},
		[][]byte{docNestedKeyUTF8, docNestedValUTF8},
	); err != nil {
		t.Fatalf("InsertBatch(nested invalid UTF-8): %v", err)
	}
	policyUTF8 := RLSPolicy{Enabled: true, TenantField: nestedFFFDField}
	colUTF8.SetRLSPolicy(policyUTF8)

	for _, exp := range []struct {
		tenant string
		want   int64
	}{
		{tenant: "t1", want: 0},
		{tenant: "t2", want: 1},
		{tenant: "t1\uFFFD", want: 1},
		{tenant: "t1\xff", want: 0},
	} {
		p := Principal{TenantID: exp.tenant}
		ctx := WithPrincipal(context.Background(), p)

		var getVisible int64
		for _, id := range []string{"nk1", "nv1"} {
			if _, err := colUTF8.GetContext(ctx, []byte(id)); err == nil {
				getVisible++
			} else if !errors.Is(err, ErrNotFound) {
				t.Fatalf("GetContext(%q, %s): %v", exp.tenant, id, err)
			}
		}
		if getVisible != exp.want {
			t.Fatalf("GetContext(%q) visible=%d, want %d", exp.tenant, getVisible, exp.want)
		}

		cntRes, err := colUTF8.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("CountDocuments(%q): %v", exp.tenant, err)
		}
		if !cntRes.Covering || cntRes.PrimaryDocsRead != 0 || cntRes.Count != exp.want {
			t.Fatalf("CountDocuments(%q) got=%+v, want count=%d covering=true primary_docs_read=0", exp.tenant, cntRes, exp.want)
		}

		covRes, err := colUTF8.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
			IndexName: "idx_nested_tenant",
			Kind:      CoveringIndexQueryCount,
			Lower:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
			Upper:     IndexRangeBound{Value: exp.tenant, Inclusive: true},
		})
		if err != nil {
			t.Fatalf("RunCoveringIndexQuery(%q): %v", exp.tenant, err)
		}
		if covRes.Count != exp.want || covRes.Diagnostics.PrimaryDocsRead != 0 {
			t.Fatalf("RunCoveringIndexQuery(%q) got=%+v, want count=%d primary_docs_read=0", exp.tenant, covRes, exp.want)
		}

		allowed, err := colUTF8.buildRLSAllowedDocIDSet(ctx, p, policyUTF8, nil)
		if err != nil {
			t.Fatalf("buildRLSAllowedDocIDSet(%q): %v", exp.tenant, err)
		}
		if int64(len(allowed.IDs)) != exp.want {
			t.Fatalf("buildRLSAllowedDocIDSet(%q) got %q, want len=%d", exp.tenant, allowed.IDs, exp.want)
		}
	}

	// 3. Defense-in-depth: backslash-containing ColumnStoreColumn.Path in
	// queryColumnMetadataAggregatesRetainedRLSFallback escapes '\' -> '\\'
	// for RowFieldProjector so paths like `a\x` work cleanly.
	colSlash := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_meta_backslash_path",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: `a\x`, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if _, err := colSlash.InsertBatch(
		[][]byte{[]byte("b1")},
		[][]byte{[]byte(`{"tenant_id":"t1\uD800","a\\x":64}`)},
	); err != nil {
		t.Fatalf("InsertBatch(backslash path): %v", err)
	}
	if err := colSlash.Flush(); err != nil {
		t.Fatalf("Flush(backslash path): %v", err)
	}
	colSlash.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxFFFD := WithPrincipal(context.Background(), Principal{TenantID: "t1\uFFFD"})
	resSlash, err := colSlash.QueryColumnMetadataAggregates(ctxFFFD, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(backslash path retained fallback): %v", err)
	}
	if resSlash.Values[0].Int64 != 1 || resSlash.Values[1].Int64 != 64 {
		t.Fatalf("QueryColumnMetadataAggregates(backslash path) got cnt=%d sum=%d, want 1/64", resSlash.Values[0].Int64, resSlash.Values[1].Int64)
	}
}

func TestRLS_DupKeyParity_PreparedInsertHybridTemplateV1UnicodeEscapes(t *testing.T) {
	col := w2DupKeyOpenCol(t, &CollectionMeta{
		Name: "w2_dupkey_prep_hybrid_tv1_unicode",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                true,
				RetainedPayload:        ColumnRetainedPayloadFull,
				TypedColumnCompression: TypedColumnCompressionMinLZ,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "note", Path: "note", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})

	rawDoc := []byte(`{"tenant_id":"t1","tenant\u005fid":"t2","note":"caf\u00e9","amount":42}`)
	prepared, err := col.PrepareInsertBatchOwned(
		[][]byte{[]byte("p1")},
		[][]byte{rawDoc},
		preparedInsertTestRequestLimit,
	)
	if err != nil {
		t.Fatalf("PrepareInsertBatchOwned: %v", err)
	}
	if _, err := col.CommitPreparedInsertBatch(prepared); err != nil {
		t.Fatalf("CommitPreparedInsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	ctxT2 := WithPrincipal(context.Background(), Principal{TenantID: "t2"})

	// Document-level RLS: t1 denied, t2 allowed, and stored bytes MUST be Template-V1 (TD1D), never raw JSON.
	if _, err := col.GetContext(ctxT1, []byte("p1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(t1, p1) err=%v, want ErrNotFound", err)
	}
	stored, err := col.GetContext(ctxT2, []byte("p1"))
	if err != nil {
		t.Fatalf("GetContext(t2, p1) err=%v, want visible", err)
	}
	if len(stored) < 4 || string(stored[:4]) != templateV1StoredMagic {
		t.Fatalf("stored document prefix=%q, want %q (must be Template-V1 encoded, not raw JSON)", stored[:min(len(stored), 4)], templateV1StoredMagic)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	jsonDoc, err := mat.StoredDocumentJSON(stored)
	_ = mat.Close()
	if err != nil {
		t.Fatalf("StoredDocumentJSON: %v", err)
	}
	if !strings.Contains(string(jsonDoc), `"tenant_id":"t2"`) || !strings.Contains(string(jsonDoc), `"note":"café"`) {
		t.Fatalf("materialized JSON=%s, want tenant_id=t2 and note=café", string(jsonDoc))
	}

	// Columnar metadata aggregates must agree 100% with GetContext on t2/café/42.
	resT2, err := col.QueryColumnMetadataAggregates(ctxT2, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "amount"},
		{Op: ColumnMetadataAggMin, Column: "note"},
		{Op: ColumnMetadataAggMax, Column: "note"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t2): %v", err)
	}
	if resT2.Values[0].Int64 != 1 || resT2.Values[1].Int64 != 42 ||
		resT2.Values[2].String != "café" || resT2.Values[3].String != "café" {
		t.Fatalf("QueryColumnMetadataAggregates(t2) got=%+v, want cnt=1 sum=42 min=café max=café", resT2.Values)
	}
	resT1, err := col.QueryColumnMetadataAggregates(ctxT1, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(t1): %v", err)
	}
	if resT1.Values[0].Int64 != 0 {
		t.Fatalf("QueryColumnMetadataAggregates(t1) got cnt=%d, want 0", resT1.Values[0].Int64)
	}
}
