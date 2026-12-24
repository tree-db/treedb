package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func stringListOpenDB(t testing.TB, dir string, initNew bool) *backenddb.DB {
	t.Helper()
	if initNew {
		enableColumnRetainedPlacementCommandWAL(t, dir)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	return d
}

func stringListScanIDsViaColumnar(
	t testing.TB,
	ctx context.Context,
	col *Collection,
	opts ColumnarBatchScanOptions,
) ([]int64, ColumnarBatchScanStats, error) {
	t.Helper()
	var (
		ids []int64
	)
	opts.Workers = 1
	stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"row_id"}, opts, func(_ int, batch *ProjectedColumnBatch) error {
		if len(batch.Columns) != 1 {
			return fmt.Errorf("unexpected column count %d", len(batch.Columns))
		}
		vals := batch.Columns[0].Int64s
		for r := 0; r < batch.Rows; r++ {
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			ids = append(ids, vals[r])
		}
		return nil
	})
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, stats, err
}

func stringListScanIDsViaRowRLS(t testing.TB, ctx context.Context, col *Collection) []int64 {
	t.Helper()
	p, policy, bypass, err := col.ResolveRLSPrincipal(ctx)
	if err != nil {
		t.Fatalf("ResolveRLSPrincipal: %v", err)
	}
	var ids []int64
	if _, err := col.scanBorrowedDocumentsFunc(nil, maxCollectionInt, func(rec BorrowedDocumentRecord) (bool, error) {
		if !bypass {
			allowed, rerr := col.CheckRLSRead(ctx, p, policy, rec.Document)
			if rerr != nil {
				return false, rerr
			}
			if !allowed {
				return true, nil
			}
		}
		var m map[string]any
		if err := json.Unmarshal(rec.Document, &m); err != nil {
			return false, err
		}
		if f, ok := m["row_id"].(float64); ok {
			ids = append(ids, int64(f))
		}
		return true, nil
	}); err != nil {
		t.Fatalf("scanBorrowedDocumentsFunc row RLS scan: %v", err)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func TestRLS_ContainsAny_ColumnarRowParity(t *testing.T) {
	dir := t.TempDir()
	db := stringListOpenDB(t, dir, true)
	currentDB := db
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	mgr := NewCollectionManager(db)
	baseCols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "traces_acl",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: baseCols,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("traces_acl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Raw JSON documents covering:
	// - empty array [], absent field, explicit null
	// - single group, multi-group
	// - #1248 last-key-wins duplicate JSON keys (both overwriting to match and overwriting to null/empty/other)
	// - Unicode, escaped quotes, paired UTF-16 surrogates, unpaired/malformed UTF-16 surrogates (-> U+FFFD)
	// - multi-tenant isolation
	type rawRow struct {
		id  string
		doc string
	}
	part1Rows := []rawRow{
		{id: "d01", doc: `{"row_id":1,"tenant_id":"t1","acl_groups":[]}`},
		{id: "d02", doc: `{"row_id":2,"tenant_id":"t1"}`},
		{id: "d03", doc: `{"row_id":3,"tenant_id":"t1","acl_groups":null}`},
		{id: "d04", doc: `{"row_id":4,"tenant_id":"t1","acl_groups":["eng"]}`},
		{id: "d05", doc: `{"row_id":5,"tenant_id":"t1","acl_groups":["eng","sec","ops"]}`},
		{id: "d06", doc: `{"row_id":6,"tenant_id":"t1","acl_groups":["admin"],"acl_groups":["guest"]}`},
		{id: "d07", doc: `{"row_id":7,"tenant_id":"t1","acl_groups":["guest"],"acl_groups":["admin"]}`},
		{id: "d08", doc: `{"row_id":8,"tenant_id":"t1","acl_groups":["admin"],"acl_groups":null}`},
		{id: "d09", doc: `{"row_id":9,"tenant_id":"t1","acl_groups":["admin"],"acl_groups":[]}`},
		{id: "d10", doc: `{"row_id":10,"tenant_id":"t2","acl_groups":["eng","admin"]}`},
	}
	part2Rows := []rawRow{
		// Paired surrogate \uD83D\uDE00 -> U+1F600 (😀), escaped quote, Japanese UTF-8
		{id: "d11", doc: `{"row_id":11,"tenant_id":"t1","acl_groups":["grp-\uD83D\uDE00","日本語","q\"uote"]}`},
		// Unpaired/malformed surrogates normalize to U+FFFD identically to encoding/json (#1248)
		{id: "d12", doc: `{"row_id":12,"tenant_id":"t1","acl_groups":["bad-\uD800-end"]}`},
		{id: "d13", doc: `{"row_id":13,"tenant_id":"t1","acl_groups":["bad-\uD800\uE000"]}`},
		{id: "d14", doc: `{"row_id":14,"tenant_id":"t1","acl_groups":["sec","finance"]}`},
	}

	insertBatch := func(rows []rawRow) {
		ids := make([][]byte, len(rows))
		docs := make([][]byte, len(rows))
		for i, r := range rows {
			ids[i] = []byte(r.id)
			docs[i] = []byte(r.doc)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}
	insertBatch(part1Rows)
	insertBatch(part2Rows)

	verifyAllPrincipals := func(label string, target *Collection, zeroCopy bool) {
		t.Helper()
		cases := []struct {
			name   string
			tenant string
			groups []string
			want   []int64
		}{
			{name: "single_eng", tenant: "t1", groups: []string{"eng"}, want: []int64{4, 5}},
			{name: "multi_admin_sec", tenant: "t1", groups: []string{"admin", "sec"}, want: []int64{5, 7, 14}},
			{name: "dupkey_last_wins_guest", tenant: "t1", groups: []string{"guest"}, want: []int64{6}},
			{name: "unicode_emoji_and_quote", tenant: "t1", groups: []string{"grp-😀", `q"uote`}, want: []int64{11}},
			{name: "unicode_cjk", tenant: "t1", groups: []string{"日本語"}, want: []int64{11}},
			{name: "unpaired_surrogate_fffd", tenant: "t1", groups: []string{"bad-\uFFFD-end", "bad-\uFFFD\uE000"}, want: []int64{12, 13}},
			{name: "tenant2_isolation", tenant: "t2", groups: []string{"eng", "admin"}, want: []int64{10}},
			{name: "disjoint_no_match", tenant: "t1", groups: []string{"nonexistent"}, want: nil},
			{name: "empty_groups_fail_closed", tenant: "t1", groups: nil, want: nil},
		}
		for _, tc := range cases {
			target.SetRLSPolicy(RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
					return []RLSPredicate{
						{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: tc.groups},
					}, true
				},
			})
			ctx := WithPrincipal(context.Background(), Principal{TenantID: tc.tenant})
			rowIDs := stringListScanIDsViaRowRLS(t, ctx, target)
			colIDs, stats, err := stringListScanIDsViaColumnar(t, ctx, target, ColumnarBatchScanOptions{
				EnforceRLS:       true,
				ZeroCopyGranules: zeroCopy,
			})
			if err != nil {
				t.Fatalf("%s/%s (zc=%v): ScanProjectedColumnsParallel err=%v", label, tc.name, zeroCopy, err)
			}
			if !slices.Equal(rowIDs, tc.want) {
				t.Fatalf("%s/%s: row RLS ids=%v, want %v", label, tc.name, rowIDs, tc.want)
			}
			if !slices.Equal(colIDs, rowIDs) {
				t.Fatalf("%s/%s (zc=%v): columnar ids=%v != row ids=%v", label, tc.name, zeroCopy, colIDs, rowIDs)
			}
			if stats.DocFallbackParts != 0 || stats.DocFallbackRows != 0 {
				t.Fatalf("%s/%s: unexpected doc fallback parts=%d rows=%d", label, tc.name, stats.DocFallbackParts, stats.DocFallbackRows)
			}
		}
	}

	verifyAllPrincipals("live", col, false)
	verifyAllPrincipals("live", col, true)

	// Reopen durability check.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	currentDB = nil
	db = stringListOpenDB(t, dir, false)
	currentDB = db
	mgr = NewCollectionManager(db)
	col, err = mgr.OpenCollection("traces_acl")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verifyAllPrincipals("reopen", col, false)
	verifyAllPrincipals("reopen", col, true)

	// Online schema evolution: ReconcileColumnSidecars adding string_list with
	// pre-evolution primary-doc fallback and convergence after compaction!
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "traces_evolve",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(traces_evolve): %v", err)
	}
	evCol, err := mgr.OpenCollection("traces_evolve")
	if err != nil {
		t.Fatalf("OpenCollection(traces_evolve): %v", err)
	}
	// Pre-evolution part (does NOT have physical acl_groups column).
	preIDs := [][]byte{[]byte("e1"), []byte("e2"), []byte("e3"), []byte("e4")}
	preDocs := [][]byte{
		[]byte(`{"row_id":101,"tenant_id":"t1","acl_groups":["eng"]}`),
		[]byte(`{"row_id":102,"tenant_id":"t1","acl_groups":["ops"]}`),
		[]byte(`{"row_id":103,"tenant_id":"t1"}`),
		[]byte(`{"row_id":104,"tenant_id":"t1","acl_groups":["admin"],"acl_groups":["eng"]}`),
	}
	if _, err := evCol.InsertBatch(preIDs, preDocs); err != nil {
		t.Fatalf("pre-evolution InsertBatch: %v", err)
	}

	// Add string_list via ReconcileColumnSidecars (and verify idempotency).
	addReq := []ColumnStoreColumn{
		{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
	}
	added, err := evCol.ReconcileColumnSidecars(addReq)
	if err != nil || added != 1 {
		t.Fatalf("ReconcileColumnSidecars(string_list) = (%d, %v), want (1, nil)", added, err)
	}
	addedAgain, err := evCol.ReconcileColumnSidecars(addReq)
	if err != nil || addedAgain != 0 {
		t.Fatalf("repeat ReconcileColumnSidecars(string_list) = (%d, %v), want (0, nil)", addedAgain, err)
	}

	// Evolved part (physically has acl_groups string_list column).
	postIDs := [][]byte{[]byte("e5"), []byte("e6"), []byte("e7")}
	postDocs := [][]byte{
		[]byte(`{"row_id":105,"tenant_id":"t1","acl_groups":["eng","sec"]}`),
		[]byte(`{"row_id":106,"tenant_id":"t1","acl_groups":null}`),
		[]byte(`{"row_id":107,"tenant_id":"t1","acl_groups":["ops"]}`),
	}
	if _, err := evCol.InsertBatch(postIDs, postDocs); err != nil {
		t.Fatalf("post-evolution InsertBatch: %v", err)
	}

	evCol.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{
				{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: []string{"eng"}},
			}, true
		},
	})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	wantEv := []int64{101, 104, 105}
	gotEvRow := stringListScanIDsViaRowRLS(t, ctxT1, evCol)
	if !slices.Equal(gotEvRow, wantEv) {
		t.Fatalf("evolve row RLS ids=%v, want %v", gotEvRow, wantEv)
	}
	gotEvCol, evStats, err := stringListScanIDsViaColumnar(t, ctxT1, evCol, ColumnarBatchScanOptions{EnforceRLS: true})
	if err != nil {
		t.Fatalf("evolve ScanProjectedColumnsParallel: %v", err)
	}
	if !slices.Equal(gotEvCol, wantEv) {
		t.Fatalf("evolve columnar ids=%v, want %v", gotEvCol, wantEv)
	}
	if evStats.DocFallbackParts != 1 || evStats.DocFallbackRows == 0 {
		t.Fatalf("expected 1 pre-evolution fallback part with doc fetches, got parts=%d rows=%d", evStats.DocFallbackParts, evStats.DocFallbackRows)
	}

	// Compaction converges pre-evolution part -> 0 doc fetches afterward!
	if _, err := evCol.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{Force: true}); err != nil {
		t.Fatalf("ColumnStoreCompact(traces_evolve): %v", err)
	}
	gotCompCol, compStats, err := stringListScanIDsViaColumnar(t, ctxT1, evCol, ColumnarBatchScanOptions{EnforceRLS: true})
	if err != nil {
		t.Fatalf("post-compact ScanProjectedColumnsParallel: %v", err)
	}
	if !slices.Equal(gotCompCol, wantEv) {
		t.Fatalf("post-compact columnar ids=%v, want %v", gotCompCol, wantEv)
	}
	if compStats.DocFallbackParts != 0 || compStats.DocFallbackRows != 0 {
		t.Fatalf("post-compact expected 0 doc fallback, got parts=%d rows=%d", compStats.DocFallbackParts, compStats.DocFallbackRows)
	}
}

func TestStringListColumn_CompactionAndGlobalSort(t *testing.T) {
	dir := t.TempDir()
	db := stringListOpenDB(t, dir, true)
	currentDB := db
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	mgr := NewCollectionManager(db)
	cols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "sorted_acl",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: cols,
				SortKey: []ColumnSortKey{{Column: "time_us"}},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("sorted_acl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 3 out-of-order L0 parts, including an all-empty string_list part (Cardinality == 0).
	batches := [][][2]string{
		{
			{"p1_0", `{"row_id":10,"time_us":500,"tenant_id":"t1","acl_groups":["beta","alpha"]}`},
			{"p1_1", `{"row_id":11,"time_us":100,"tenant_id":"t1","acl_groups":["gamma"]}`},
			{"p1_2", `{"row_id":12,"time_us":300,"tenant_id":"t1","acl_groups":[]}`},
		},
		{
			// All-empty string_list part (Cardinality == 0)
			{"p2_0", `{"row_id":20,"time_us":250,"tenant_id":"t1"}`},
			{"p2_1", `{"row_id":21,"time_us":150,"tenant_id":"t1","acl_groups":null}`},
			{"p2_2", `{"row_id":22,"time_us":450,"tenant_id":"t1","acl_groups":[]}`},
		},
		{
			{"p3_0", `{"row_id":30,"time_us":50,"tenant_id":"t1","acl_groups":["alpha","delta"]}`},
			{"p3_1", `{"row_id":31,"time_us":350,"tenant_id":"t1","acl_groups":["beta"]}`},
			{"p3_2", `{"row_id":32,"time_us":600,"tenant_id":"t1","acl_groups":["delta","epsilon"]}`},
		},
	}
	for _, b := range batches {
		ids := make([][]byte, len(b))
		docs := make([][]byte, len(b))
		for i, item := range b {
			ids[i] = []byte(item[0])
			docs[i] = []byte(item[1])
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}

	// Compact with global sort across all 3 L0 parts.
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		Force:                true,
	}); err != nil {
		t.Fatalf("ColumnStoreCompact(GlobalSortMerge: true): %v", err)
	}

	// Verify physical storage accounting succeeds on compacted string_list parts.
	acct, err := col.ColumnStorePhysicalAccounting(context.Background(), ColumnStorePhysicalAccountingOptions{DetailedSections: true})
	if err != nil {
		t.Fatalf("ColumnStorePhysicalAccounting: %v", err)
	}
	if acct.Totals.ReferencedAssetBytes <= 0 || acct.Totals.TypedColumnPartBytes <= 0 {
		t.Fatalf("expected positive physical accounting bytes, got %+v", acct.Totals)
	}

	// Verify RLS results match before & after reopen, and time_us order is sorted.
	verify := func(target *Collection) {
		t.Helper()
		for _, tc := range []struct {
			groups []string
			want   []int64
		}{
			{groups: []string{"alpha"}, want: []int64{10, 30}},
			{groups: []string{"beta"}, want: []int64{10, 31}},
			{groups: []string{"gamma", "epsilon"}, want: []int64{11, 32}},
			{groups: []string{"delta"}, want: []int64{30, 32}},
			{groups: []string{"missing"}, want: nil},
		} {
			target.SetRLSPolicy(RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
					return []RLSPredicate{
						{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: tc.groups},
					}, true
				},
			})
			ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
			got, stats, err := stringListScanIDsViaColumnar(t, ctx, target, ColumnarBatchScanOptions{EnforceRLS: true})
			if err != nil {
				t.Fatalf("groups=%v: ScanProjectedColumnsParallel err=%v", tc.groups, err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("groups=%v: got %v want %v", tc.groups, got, tc.want)
			}
			if stats.DocFallbackParts != 0 || stats.DocFallbackRows != 0 {
				t.Fatalf("groups=%v: unexpected doc fallback %+v", tc.groups, stats)
			}
		}
	}
	verify(col)

	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	currentDB = nil
	db = stringListOpenDB(t, dir, false)
	currentDB = db
	mgr = NewCollectionManager(db)
	col, err = mgr.OpenCollection("sorted_acl")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verify(col)
}

func TestColumnZoneOpContainsAny_PartPruningAndUnsupported(t *testing.T) {
	dir := t.TempDir()
	db := stringListOpenDB(t, dir, true)
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)

	// 1. Fail-closed Nullable: true at CreateCollection.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bad_nullable_string_list",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Nullable: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err == nil || !strings.Contains(err.Error(), "nullable string_list") {
		t.Fatalf("CreateCollection(nullable string_list) err=%v, want nullable string_list error", err)
	}

	// 2. Fail-closed Owner != TypedStorageOwnerColumnPart at CreateCollection.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bad_owner_string_list",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerRowAsset},
				},
			},
		},
	}); err == nil || !strings.Contains(err.Error(), "requires owner") {
		t.Fatalf("CreateCollection(row-asset string_list) err=%v, want requires owner error", err)
	}

	// Create valid 3-part collection:
	//   Part 0: {"team-a", "team-b"}
	//   Part 1: {"team-c", "team-d"}
	//   Part 2: all empty [] / null / absent (Cardinality == 0)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "prune_acl",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(prune_acl): %v", err)
	}
	col, err := mgr.OpenCollection("prune_acl")
	if err != nil {
		t.Fatalf("OpenCollection(prune_acl): %v", err)
	}

	// 3. Fail-closed Nullable: true at ReconcileColumnSidecars.
	if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "extra_tags", Path: "extra_tags", ValueType: ColumnStoreValueStringList, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}); err == nil || added != 0 || !strings.Contains(err.Error(), "nullable string_list") {
		t.Fatalf("ReconcileColumnSidecars(nullable string_list) = (%d, %v), want (0, nullable string_list error)", added, err)
	}

	partBatches := [][][2]string{
		{
			{"p0_0", `{"row_id":1,"tenant_id":"t1","acl_groups":["team-a"]}`},
			{"p0_1", `{"row_id":2,"tenant_id":"t1","acl_groups":["team-b"]}`},
		},
		{
			{"p1_0", `{"row_id":3,"tenant_id":"t1","acl_groups":["team-c"]}`},
			{"p1_1", `{"row_id":4,"tenant_id":"t1","acl_groups":["team-d"]}`},
		},
		{
			{"p2_0", `{"row_id":5,"tenant_id":"t1","acl_groups":[]}`},
			{"p2_1", `{"row_id":6,"tenant_id":"t1","acl_groups":null}`},
			{"p2_2", `{"row_id":7,"tenant_id":"t1"}`},
		},
	}
	for _, b := range partBatches {
		ids := make([][]byte, len(b))
		docs := make([][]byte, len(b))
		for i, item := range b {
			ids[i] = []byte(item[0])
			docs[i] = []byte(item[1])
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}

	// 4. Direct projection of string_list MUST fail closed with ErrColumnQueryPlanUnsupported.
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"acl_groups"}, ColumnarBatchScanOptions{}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("direct projection of string_list err=%v, want ErrColumnQueryPlanUnsupported", err)
	}

	// 5. Unsupported ColumnZoneOpContainsAny combinations MUST fail closed with ErrColumnQueryPlanUnsupported.
	unsupportedPreds := []struct {
		name string
		pred ColumnZonePredicate
	}{
		{
			name: "is_string_false",
			pred: ColumnZonePredicate{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: false, IntSet: []int64{1}},
		},
		{
			name: "negated_true",
			pred: ColumnZonePredicate{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-a"}, Negated: true},
		},
		{
			name: "case_insensitive_true",
			pred: ColumnZonePredicate{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-a"}, CaseInsensitive: true},
		},
		{
			name: "non_string_list_column",
			pred: ColumnZonePredicate{Column: "tenant_id", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"t1"}},
		},
		{
			name: "scalar_eq_on_string_list",
			pred: ColumnZonePredicate{Column: "acl_groups", Op: ColumnZoneOpEq, IsString: true, StrVal: "team-a"},
		},
	}
	for _, tc := range unsupportedPreds {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id"}, ColumnarBatchScanOptions{
				ZonePredicates: []ColumnZonePredicate{tc.pred},
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
				t.Fatalf("%s: err=%v, want ErrColumnQueryPlanUnsupported", tc.name, err)
			}
		})
	}

	// 6. RLSPredicateContainsAny with IsInt64: true fails closed in ToZonePredicate & ResolveRLSRead.
	if _, ok := (RLSPredicate{Field: "acl_groups", Op: RLSPredicateContainsAny, IsInt64: true, IntVals: []int64{1}}).ToZonePredicate("acl_groups"); ok {
		t.Fatal("expected IsInt64 RLSPredicateContainsAny.ToZonePredicate to return false")
	}

	// 7. Standalone ZonePredicates with empty StrSet prunes all 3 parts with 0 payload decodes.
	beforeReads := typedColumnAdapterStringListPayloadReadCalls.Load()
	ids, stats, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
		ZonePredicates: []ColumnZonePredicate{
			{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: nil},
		},
	})
	if err != nil {
		t.Fatalf("empty StrSet zone scan err=%v", err)
	}
	if len(ids) != 0 || stats.PartsPruned != 3 || stats.PartsScanned != 0 {
		t.Fatalf("empty StrSet got ids=%v stats=%+v, want 0 ids and 3 pruned parts", ids, stats)
	}
	if delta := typedColumnAdapterStringListPayloadReadCalls.Load() - beforeReads; delta != 0 {
		t.Fatalf("empty StrSet decoded %d string_list payloads, want 0", delta)
	}

	// 8. Disjoint StrSet under EnforceRLS prunes ALL 3 parts with ZERO row offsets/codes decodes!
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{
				{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: []string{"team-z"}},
			}, true
		},
	})
	ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1"})
	beforeReads = typedColumnAdapterStringListPayloadReadCalls.Load()
	ids, stats, err = stringListScanIDsViaColumnar(t, ctxT1, col, ColumnarBatchScanOptions{EnforceRLS: true})
	if err != nil {
		t.Fatalf("disjoint RLS scan err=%v", err)
	}
	if len(ids) != 0 || stats.PartsPruned != 3 || stats.PartsScanned != 0 {
		t.Fatalf("disjoint RLS got ids=%v stats=%+v, want 0 ids and 3 pruned parts", ids, stats)
	}
	if delta := typedColumnAdapterStringListPayloadReadCalls.Load() - beforeReads; delta != 0 {
		t.Fatalf("disjoint RLS decoded %d string_list payloads, want 0", delta)
	}

	// 9. Selective StrSet ("team-a") prunes Part 1 (disjoint) and Part 2 (empty dict),
	// decoding ONLY Part 0's offsets/codes (delta == 1)!
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{
				{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: []string{"team-a"}},
			}, true
		},
	})
	beforeReads = typedColumnAdapterStringListPayloadReadCalls.Load()
	ids, stats, err = stringListScanIDsViaColumnar(t, ctxT1, col, ColumnarBatchScanOptions{EnforceRLS: true})
	if err != nil {
		t.Fatalf("selective RLS scan err=%v", err)
	}
	if !slices.Equal(ids, []int64{1}) || stats.PartsPruned != 2 || stats.PartsScanned != 1 {
		t.Fatalf("selective RLS got ids=%v stats=%+v, want ids=[1] pruned=2 scanned=1", ids, stats)
	}
	if delta := typedColumnAdapterStringListPayloadReadCalls.Load() - beforeReads; delta != 1 {
		t.Fatalf("selective RLS decoded %d string_list payloads, want 1", delta)
	}
}

func BenchmarkRLS_ContainsAny(b *testing.B) {
	const (
		totalRows = 300_000
		partRows  = 30_000
		numParts  = totalRows / partRows
	)

	dir := b.TempDir()
	db := stringListOpenDB(b, dir, true)
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bench_acl_300k",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "val", Path: "val", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_acl_300k")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	// Build 300k rows across 10 parts where 10% (30,000 rows) match "grp-target"
	// (concentrated so all parts have realistic multi-group ACL arrays; 10% overall selectivity).
	var wantCount int64
	var wantSum int64
	ids := make([][]byte, partRows)
	docs := make([][]byte, partRows)
	for p := 0; p < numParts; p++ {
		for r := 0; r < partRows; r++ {
			idx := p*partRows + r
			val := int64(idx % 97)
			g1 := fmt.Sprintf("grp-%02d", idx%19)
			g2 := fmt.Sprintf("grp-%02d", (idx*7+3)%19)
			var docStr string
			if idx%10 == 0 {
				wantCount++
				wantSum += val
				docStr = fmt.Sprintf(`{"row_id":%d,"tenant_id":"t1","val":%d,"acl_groups":["%s","grp-target","%s"]}`, idx, val, g1, g2)
			} else if idx%10 == 9 {
				docStr = fmt.Sprintf(`{"row_id":%d,"tenant_id":"t1","val":%d,"acl_groups":[]}`, idx, val)
			} else {
				docStr = fmt.Sprintf(`{"row_id":%d,"tenant_id":"t1","val":%d,"acl_groups":["%s","%s"]}`, idx, val, g1, g2)
			}
			ids[r] = []byte(fmt.Sprintf("r%07d", idx))
			docs[r] = []byte(docStr)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(p Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{
				{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: p.Roles},
			}, true
		},
	})

	ctxMatch := WithPrincipal(context.Background(), Principal{TenantID: "t1", Roles: []string{"grp-target"}})
	ctxDisjoint := WithPrincipal(context.Background(), Principal{TenantID: "t1", Roles: []string{"grp-disjoint-none"}})

	b.Run("ColumnarPushdown_10pct", func(b *testing.B) {
		// Warm block/dict cache once outside timing.
		_, err := col.ScanProjectedColumnsParallel(ctxMatch, []string{"val"}, ColumnarBatchScanOptions{
			EnforceRLS:       true,
			ZeroCopyGranules: true,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			b.Fatalf("warmup: %v", err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var matched atomic.Int64
			var sum atomic.Int64
			stats, err := col.ScanProjectedColumnsParallel(ctxMatch, []string{"val"}, ColumnarBatchScanOptions{
				EnforceRLS:       true,
				ZeroCopyGranules: true,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				vals := batch.Columns[0].Int64s
				vis := batch.Visible
				var localCnt, localSum int64
				if vis == nil {
					for r := 0; r < batch.Rows; r++ {
						localCnt++
						localSum += vals[r]
					}
				} else {
					for r := 0; r < batch.Rows; r++ {
						if !vis[r] {
							continue
						}
						localCnt++
						localSum += vals[r]
					}
				}
				matched.Add(localCnt)
				sum.Add(localSum)
				return nil
			})
			if err != nil {
				b.Fatalf("ScanProjectedColumnsParallel: %v", err)
			}
			if matched.Load() != wantCount || sum.Load() != wantSum {
				b.Fatalf("mismatch count=%d/%d sum=%d/%d", matched.Load(), wantCount, sum.Load(), wantSum)
			}
			if stats.DocFallbackRows != 0 || stats.DocFallbackParts != 0 {
				b.Fatalf("expected 0 doc fetches, got parts=%d rows=%d", stats.DocFallbackParts, stats.DocFallbackRows)
			}
		}
	})

	b.Run("ColumnarPushdown_DisjointPrune", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			beforeReads := typedColumnAdapterStringListPayloadReadCalls.Load()
			stats, err := col.ScanProjectedColumnsParallel(ctxDisjoint, []string{"val"}, ColumnarBatchScanOptions{
				EnforceRLS:       true,
				ZeroCopyGranules: true,
			}, func(_ int, _ *ProjectedColumnBatch) error {
				b.Fatal("unexpected callback on disjoint StrSet")
				return nil
			})
			if err != nil {
				b.Fatalf("ScanProjectedColumnsParallel(disjoint): %v", err)
			}
			if stats.PartsPruned != numParts || stats.PartsScanned != 0 {
				b.Fatalf("disjoint expected %d pruned parts, got %+v", numParts, stats)
			}
			if delta := typedColumnAdapterStringListPayloadReadCalls.Load() - beforeReads; delta != 0 {
				b.Fatalf("disjoint decoded %d string_list payloads, want 0", delta)
			}
		}
	})

	b.Run("RowScanFallback_10pct", func(b *testing.B) {
		p, policy, _, err := col.ResolveRLSPrincipal(ctxMatch)
		if err != nil {
			b.Fatalf("ResolveRLSPrincipal: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var matched int64
			var sum int64
			if _, err := col.scanBorrowedDocumentsFunc(nil, maxCollectionInt, func(rec BorrowedDocumentRecord) (bool, error) {
				allowed, rerr := col.CheckRLSRead(ctxMatch, p, policy, rec.Document)
				if rerr != nil {
					return false, rerr
				}
				if !allowed {
					return true, nil
				}
				v, ok := extractRLSInt64Value(rec.Document, DocumentFormatJSON, "val")
				if ok {
					matched++
					sum += v
				}
				return true, nil
			}); err != nil {
				b.Fatalf("scanBorrowedDocumentsFunc: %v", err)
			}
			if matched != wantCount || sum != wantSum {
				b.Fatalf("row fallback mismatch count=%d/%d sum=%d/%d", matched, wantCount, sum, wantSum)
			}
		}
	})
}

// TestRLS_ContainsAny_PreFilterAndPreFilterGranuleMultiBlockParity is a
// regression test for multi-block parts under EnforceRLS + RLSPredicateContainsAny
// combined with PreFilter and PreFilterGranule (both non-zero-copy and zero-copy).
// Block 0 and Block 1 have disjoint authorization patterns and disjoint bucket
// values so unaligned sub-part compaction would leak unauthorized Block 1 rows
// and drop authorized Block 1 rows.
func TestRLS_ContainsAny_PreFilterAndPreFilterGranuleMultiBlockParity(t *testing.T) {
	dir := t.TempDir()
	db := stringListOpenDB(t, dir, true)
	defer db.Close()

	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "rls_prefilter_multiblock",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
					{Name: "bucket", Path: "bucket", ValueType: ColumnStoreValueInt64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_prefilter_multiblock")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 16,384 rows in a single part (2 physical 8,192-row blocks):
	//   Block 0 [0, 8192):      bucket=0, authorized rows [0, 100)
	//   Block 1 [8192, 16384):  bucket=1, authorized rows [8192+500, 8192+600)
	const blockRows = 8192
	const totalRows = 2 * blockRows
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	authorizedAll := make(map[int64]bool, 200)
	wantBlock1Authorized := make([]int64, 0, 100)
	for r := 0; r < totalRows; r++ {
		bucket := int64(0)
		auth := false
		if r < blockRows {
			bucket = 0
			auth = r < 100
		} else {
			bucket = 1
			off := r - blockRows
			auth = off >= 500 && off < 600
		}
		acl := `["grp-other"]`
		if auth {
			acl = `["grp-target","grp-other"]`
			authorizedAll[int64(r)] = true
			if bucket == 1 {
				wantBlock1Authorized = append(wantBlock1Authorized, int64(r))
			}
		}
		ids[r] = []byte(fmt.Sprintf("mb%05d", r))
		docs[r] = []byte(fmt.Sprintf(`{"row_id":%d,"bucket":%d,"tenant_id":"t1","acl_groups":%s}`, r, bucket, acl))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(p Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{
				{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: p.Roles},
			}, true
		},
	})

	ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1", Roles: []string{"grp-target"}})

	verifyScan := func(t *testing.T, name string, opts ColumnarBatchScanOptions, wantStatsVisible int64) {
		t.Helper()
		var (
			gotBlock1IDs     []int64
			actualVisibleCnt int64
		)
		opts.Workers = 1
		opts.EnforceRLS = true
		opts.PreFilterColumns = []string{"bucket"}
		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"row_id", "bucket"}, opts, func(_ int, batch *ProjectedColumnBatch) error {
			rowIDs := batch.Columns[0].Int64s
			buckets := batch.Columns[1].Int64s
			for r := 0; r < batch.Rows; r++ {
				if batch.Visible != nil && !batch.Visible[r] {
					continue
				}
				actualVisibleCnt++
				id := rowIDs[r]
				if !authorizedAll[id] {
					return fmt.Errorf("%s: RLS bypass leaked unauthorized row_id=%d (bucket=%d, batchRow=%d, batchRows=%d)", name, id, buckets[r], r, batch.Rows)
				}
				if buckets[r] == 1 {
					gotBlock1IDs = append(gotBlock1IDs, id)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s: ScanProjectedColumnsParallel: %v", name, err)
		}
		sort.Slice(gotBlock1IDs, func(i, j int) bool { return gotBlock1IDs[i] < gotBlock1IDs[j] })
		if !slices.Equal(gotBlock1IDs, wantBlock1Authorized) {
			t.Fatalf("%s: authorized block-1 IDs mismatch: got len=%d (first=%v) want len=%d (first=%v)",
				name, len(gotBlock1IDs), gotBlock1IDs[:min(5, len(gotBlock1IDs))], len(wantBlock1Authorized), wantBlock1Authorized[:5])
		}
		if stats.VisibleRows != actualVisibleCnt {
			t.Fatalf("%s: stats.VisibleRows=%d != delivered visible rows=%d", name, stats.VisibleRows, actualVisibleCnt)
		}
		if stats.VisibleRows != wantStatsVisible {
			t.Fatalf("%s: stats.VisibleRows=%d want %d", name, stats.VisibleRows, wantStatsVisible)
		}
	}

	t.Run("PreFilter_DropBlock0_KeepBlock1", func(t *testing.T) {
		verifyScan(t, "PreFilter", ColumnarBatchScanOptions{
			PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
				if len(keepGranules) > 1 {
					keepGranules[0] = false
				}
				for _, b := range pre.Columns[0].Int64s {
					if b == 1 {
						return true, nil
					}
				}
				return false, nil
			},
		}, int64(len(authorizedAll)))
	})

	t.Run("PreFilterGranule_NonZeroCopy_DropBlock0_KeepBlock1", func(t *testing.T) {
		restoreOff := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
		defer restoreOff()
		verifyScan(t, "PreFilterGranule_NonZeroCopy", ColumnarBatchScanOptions{
			PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
				for _, b := range pre.Columns[0].Int64s {
					if b == 1 {
						return true, nil
					}
				}
				return false, nil
			},
		}, int64(len(authorizedAll)))
	})

	t.Run("PreFilterGranule_ZeroCopy_DropBlock0_KeepBlock1", func(t *testing.T) {
		globalColumnPartHeaderCache.clear()
		defer globalColumnPartHeaderCache.clear()
		restoreOn := setGlobalColumnBlockCacheForTest(newColumnBlockCache(64 << 20))
		defer restoreOn()
		verifyScan(t, "PreFilterGranule_ZeroCopy", ColumnarBatchScanOptions{
			PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
				for _, b := range pre.Columns[0].Int64s {
					if b == 1 {
						return true, nil
					}
				}
				return false, nil
			},
		}, int64(len(wantBlock1Authorized)))
	})
}
