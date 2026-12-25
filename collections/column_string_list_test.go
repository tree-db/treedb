package collections

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/typedcolumn"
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
	t.Run("case_insensitive_true", func(t *testing.T) {
		ids, stats, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"TEAM-A"}, CaseInsensitive: true},
			},
		})
		if err != nil {
			t.Fatalf("case_insensitive_true: unexpected err=%v", err)
		}
		if !slices.Equal(ids, []int64{1}) || stats.PartsPruned != 2 || stats.PartsScanned != 1 {
			t.Fatalf("case_insensitive_true: got ids=%v stats=%+v, want ids=[1] pruned=2 scanned=1", ids, stats)
		}
	})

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
		}, int64(len(wantBlock1Authorized)))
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

func TestStringList_DirectTemplateV1ExtractAndReconcile(t *testing.T) {
	encodeTD1DFloat64 := func(f float64) []byte {
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(f))
		return buf[:]
	}
	encodeTD1DString := func(s string) []byte {
		out := []byte{templateV1KindString}
		out = appendTemplateV1Uvarint(out, uint64(len(s)))
		return append(out, s...)
	}
	encodeTD1DArray := func(elems ...[]byte) []byte {
		out := []byte{templateV1KindArray}
		out = appendTemplateV1Uvarint(out, uint64(len(elems)))
		for _, e := range elems {
			out = append(out, e...)
		}
		return out
	}

	// 1. Direct unit checks for columnStoreSupportsDirectTemplateV1Extract and convertColumnDeclaredTemplateV1Value.
	strListCol := ColumnStoreColumn{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart}
	directCfg := ColumnStoreConfig{
		Columns: []ColumnStoreColumn{
			{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			strListCol,
		},
	}
	if !columnStoreSupportsDirectTemplateV1Extract(directCfg) {
		t.Fatal("expected columnStoreSupportsDirectTemplateV1Extract to return true for ColumnStoreValueStringList")
	}

	// Missing (!found) and explicit null -> Present: true, empty list.
	if v, err := convertColumnDeclaredTemplateV1Value(strListCol, nil, false); err != nil || !v.Present || v.Null || len(v.StringList) != 0 {
		t.Fatalf("!found string_list: v=%+v err=%v", v, err)
	}
	if v, err := convertColumnDeclaredTemplateV1Value(strListCol, []byte{templateV1KindNull}, true); err != nil || !v.Present || v.Null || len(v.StringList) != 0 {
		t.Fatalf("null string_list: v=%+v err=%v", v, err)
	}
	// Empty array [] -> Present: true, empty list.
	if v, err := convertColumnDeclaredTemplateV1Value(strListCol, encodeTD1DArray(), true); err != nil || !v.Present || v.Null || len(v.StringList) != 0 {
		t.Fatalf("empty array string_list: v=%+v err=%v", v, err)
	}
	// Non-empty string array -> exact elements.
	goodArr := encodeTD1DArray(encodeTD1DString("Team-A"), encodeTD1DString("ops"), encodeTD1DString("日本語"))
	if v, err := convertColumnDeclaredTemplateV1Value(strListCol, goodArr, true); err != nil || !v.Present || !slices.Equal(v.StringList, []string{"Team-A", "ops", "日本語"}) {
		t.Fatalf("non-empty array string_list: v=%+v err=%v", v, err)
	}
	// Invalid UTF-8 bytes MUST normalize per-invalid-byte to U+FFFD, matching TemplateV1 JSON fallback.
	invalidUTF8Arr := encodeTD1DArray(
		encodeTD1DString(string([]byte{0xff})),
		encodeTD1DString(string([]byte{0xff, 0xfe})),
		encodeTD1DString("a"+string([]byte{0xff})+"b"),
		encodeTD1DString("日本語"+string([]byte{0xff})),
		encodeTD1DString("ok"),
	)
	wantNormalized := []string{"\ufffd", "\ufffd\ufffd", "a\ufffdb", "日本語\ufffd", "ok"}
	if v, err := convertColumnDeclaredTemplateV1Value(strListCol, invalidUTF8Arr, true); err != nil || !v.Present || !slices.Equal(v.StringList, wantNormalized) {
		t.Fatalf("invalid UTF-8 string_list: v=%+v err=%v, want %q", v, err, wantNormalized)
	}
	// End-to-end EncodeDocument parity between direct TemplateV1 extraction and JSON fallback.
	{
		rawEnc := &TemplateV1Encoder{}
		docEnv, encErr := rawEnc.EncodeDocument(
			[]string{"row_id", "tenant_id", "acl_groups"},
			[]any{int64(77), "t1", []any{string([]byte{0xff}), string([]byte{0xff, 0xfe}), "ok"}},
		)
		if encErr != nil {
			t.Fatalf("EncodeDocument(invalid UTF-8 string_list): %v", encErr)
		}
		directRows, err := extractColumnDeclaredRowsFromTemplateV1Documents(directCfg, []columnWriteDocument{{ID: []byte("utf8_1"), Document: docEnv}}, nil)
		if err != nil {
			t.Fatalf("extractColumnDeclaredRowsFromTemplateV1Documents: %v", err)
		}
		prepared, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{docEnv}, nil, false, true)
		if err != nil {
			t.Fatalf("prepareTemplateV1InsertDocuments: %v", err)
		}
		jsonBytes, err := templateV1StoredDocumentJSON(prepared[0], resolver)
		if err != nil {
			t.Fatalf("templateV1StoredDocumentJSON: %v", err)
		}
		jsonRows, err := extractColumnDeclaredRowsFromJSONDocuments(directCfg, []columnWriteDocument{{ID: []byte("utf8_1"), Document: jsonBytes}})
		if err != nil {
			t.Fatalf("extractColumnDeclaredRowsFromJSONDocuments: %v", err)
		}
		gotDirect := directRows[0].Values[2].StringList
		gotJSON := jsonRows[0].Values[2].StringList
		wantParity := []string{"\ufffd", "\ufffd\ufffd", "ok"}
		if !slices.Equal(gotDirect, wantParity) || !slices.Equal(gotDirect, gotJSON) {
			t.Fatalf("TemplateV1 direct vs JSON UTF-8 parity mismatch: direct=%q json=%q want=%q", gotDirect, gotJSON, wantParity)
		}
	}
	// Invalid values MUST fail with parity against convertJSONStringList.
	for name, badRaw := range map[string][]byte{
		"non_array_string": encodeTD1DString("team-a"),
		"non_array_bool":   {templateV1KindTrue},
		"int_element":      encodeTD1DArray(encodeTD1DString("ok"), encodeTD1DFloat64(7)),
		"null_element":     encodeTD1DArray([]byte{templateV1KindNull}),
		"bool_element":     encodeTD1DArray([]byte{templateV1KindFalse}),
		"trailing_garbage": append(append([]byte(nil), goodArr...), 0x00),
		"truncated_string": []byte{templateV1KindArray, 1, templateV1KindString, 5, 'a', 'b'},
	} {
		if _, err := convertColumnDeclaredTemplateV1Value(strListCol, badRaw, true); err == nil {
			t.Errorf("convertColumnDeclaredTemplateV1Value(%s): expected error, got nil", name)
		}
	}

	// 2. End-to-end DocumentFormatTemplateV1 collection: pre-evolution -> ReconcileColumnSidecars -> flush -> compact -> reopen.
	dir := t.TempDir()
	db := stringListOpenDB(t, dir, true)
	currentDB := db
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "tpl_spans_acl",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(tpl_spans_acl): %v", err)
	}
	col, err := mgr.OpenCollection("tpl_spans_acl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	enc := &TemplateV1Encoder{}
	encodeBatch := func(rawDocs [][2]string) ([][]byte, [][]byte) {
		ids := make([][]byte, len(rawDocs))
		docs := make([][]byte, len(rawDocs))
		for i, item := range rawDocs {
			ids[i] = []byte(item[0])
			env, encErr := enc.EncodeDocumentJSON([]byte(item[1]))
			if encErr != nil {
				t.Fatalf("EncodeDocumentJSON(%s): %v", item[0], encErr)
			}
			docs[i] = env
		}
		return ids, docs
	}

	// Pre-evolution part (no physical acl_groups column yet).
	preIDs, preDocs := encodeBatch([][2]string{
		{"p1", `{"row_id":1,"tenant_id":"t1","acl_groups":["Team-Alpha","ops"]}`},
		{"p2", `{"row_id":2,"tenant_id":"t1","acl_groups":[]}`},
		{"p3", `{"row_id":3,"tenant_id":"t1","acl_groups":null}`},
		{"p4", `{"row_id":4,"tenant_id":"t1"}`},
		{"p5", `{"row_id":5,"tenant_id":"t1","acl_groups":["sec"]}`},
	})
	if _, err := col.InsertBatch(preIDs, preDocs); err != nil {
		t.Fatalf("pre-evolution InsertBatch: %v", err)
	}

	// Evolve schema via ReconcileColumnSidecars to add string_list.
	added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{strListCol})
	if err != nil || added != 1 {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (1, nil)", added, err)
	}
	metaView := col.MetaView()
	if metaView.Options.ColumnStore == nil || !columnStoreSupportsDirectTemplateV1Extract(*metaView.Options.ColumnStore) {
		t.Fatal("expected direct TemplateV1 extraction to remain enabled after ReconcileColumnSidecars(string_list)")
	}

	// Post-evolution part (direct TemplateV1 extraction path).
	postIDs, postDocs := encodeBatch([][2]string{
		{"p6", `{"row_id":6,"tenant_id":"t1","acl_groups":["team-alpha"]}`},
		{"p7", `{"row_id":7,"tenant_id":"t1","acl_groups":["TEAM-ALPHA","eng"]}`},
		{"p8", `{"row_id":8,"tenant_id":"t1","acl_groups":[]}`},
		{"p9", `{"row_id":9,"tenant_id":"t1","acl_groups":null}`},
		{"p10", `{"row_id":10,"tenant_id":"t1"}`},
	})
	if _, err := col.InsertBatch(postIDs, postDocs); err != nil {
		t.Fatalf("post-evolution InsertBatch: %v", err)
	}

	// Verify invalid element fails on TemplateV1 direct insert just like JSON.
	badIDs, badDocs := encodeBatch([][2]string{
		{"bad1", `{"row_id":99,"tenant_id":"t1","acl_groups":["ok",123]}`},
	})
	if _, err := col.InsertBatch(badIDs, badDocs); err == nil {
		t.Fatal("expected invalid non-string element in TemplateV1 string_list to fail")
	}

	verify := func(label string, target *Collection, expectFallbackParts int64) {
		t.Helper()
		// Exact match "Team-Alpha" -> only row 1.
		gotExact, statsExact, err := stringListScanIDsViaColumnar(t, context.Background(), target, ColumnarBatchScanOptions{
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"Team-Alpha"}},
			},
		})
		if err != nil {
			t.Fatalf("%s exact scan: %v", label, err)
		}
		if !slices.Equal(gotExact, []int64{1}) {
			t.Fatalf("%s exact got=%v want=[1]", label, gotExact)
		}
		if statsExact.DocFallbackParts != expectFallbackParts {
			t.Fatalf("%s exact fallback parts=%d want %d", label, statsExact.DocFallbackParts, expectFallbackParts)
		}

		// Case-insensitive match "team-alpha" -> rows 1, 6, 7 across pre-evolution and evolved parts!
		gotCI, statsCI, err := stringListScanIDsViaColumnar(t, context.Background(), target, ColumnarBatchScanOptions{
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-alpha"}, CaseInsensitive: true},
			},
		})
		if err != nil {
			t.Fatalf("%s ci scan: %v", label, err)
		}
		if !slices.Equal(gotCI, []int64{1, 6, 7}) {
			t.Fatalf("%s ci got=%v want=[1 6 7]", label, gotCI)
		}
		if statsCI.DocFallbackParts != expectFallbackParts {
			t.Fatalf("%s ci fallback parts=%d want %d", label, statsCI.DocFallbackParts, expectFallbackParts)
		}
	}

	verify("pre_compact", col, 1)

	// Compaction re-extracts pre-evolution TemplateV1 rows directly -> 0 doc fetches!
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		Force:                true,
	}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	verify("post_compact", col, 0)

	// Reopen durability check.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	currentDB = nil
	db = stringListOpenDB(t, dir, false)
	currentDB = db
	mgr = NewCollectionManager(db)
	col, err = mgr.OpenCollection("tpl_spans_acl")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verify("reopen", col, 0)
}

func TestColumnZoneOpContainsAny_CaseInsensitivePartAndRowMasking(t *testing.T) {
	// 1. Unit-test typedColumnAdapterBuildStringListAllowedCodeBitset across all 3 dictionary representations,
	// proving multi-code matching ("TEAM-A", "Team-A", "team-a") + Unicode ('k' vs '\u212a', 's' vs '\u017f').
	t.Run("BitsetAllThreeDictRepresentations", func(t *testing.T) {
		entries := []string{"TEAM-A", "Team-A", "other", "team-a", "\u017f", "\u212a"}
		// codes: 0="TEAM-A", 1="Team-A", 2="other", 3="team-a", 4="\u017f", 5="\u212a"
		var arena []byte
		offsets := make([]uint32, 0, len(entries)+1)
		offsets = append(offsets, 0)
		dictMap := make(map[string]int64, len(entries))
		for i, s := range entries {
			arena = append(arena, s...)
			offsets = append(offsets, uint32(len(arena)))
			dictMap[s] = int64(i)
		}
		cachedDict := &columnBlockCachedDict{
			dictArena:   arena,
			dictOffsets: offsets,
		}
		colBase := typedColumnAdapterColumn{
			Definition: typedcolumn.ColumnDefinition{Name: "acl_groups", Cardinality: uint32(len(entries))},
		}

		reps := []struct {
			name string
			col  typedColumnAdapterColumn
		}{
			{
				name: "cachedProjectedDict",
				col: func() typedColumnAdapterColumn {
					c := colBase
					c.cachedProjectedDict = cachedDict
					return c
				}(),
			},
			{
				name: "DictionaryValuesByCode",
				col: func() typedColumnAdapterColumn {
					c := colBase
					c.DictionaryValuesByCode = entries
					return c
				}(),
			},
			{
				name: "DictionaryMap",
				col: func() typedColumnAdapterColumn {
					c := colBase
					c.Dictionary = dictMap
					return c
				}(),
			},
		}

		for _, rep := range reps {
			t.Run(rep.name, func(t *testing.T) {
				// Case-insensitive "tEaM-a" must set bits 0, 1, 3 (all 3 case variants!).
				bs, ok := typedColumnAdapterBuildStringListAllowedCodeBitset(rep.col, []string{"tEaM-a"}, true, nil)
				wantMask := uint64((1 << 0) | (1 << 1) | (1 << 3))
				if !ok || len(bs) != 1 || bs[0] != wantMask {
					t.Fatalf("ci Team-A bitset = (%#x, %v), want (%#x, true)", bs, ok, wantMask)
				}
				// Case-insensitive Unicode: "k" matches "\u212a" (code 5) and "S" matches "\u017f" (code 4).
				bsUni, okUni := typedColumnAdapterBuildStringListAllowedCodeBitset(rep.col, []string{"k", "S"}, true, bs)
				wantUni := uint64((1 << 4) | (1 << 5))
				if !okUni || len(bsUni) != 1 || bsUni[0] != wantUni {
					t.Fatalf("ci Unicode bitset = (%#x, %v), want (%#x, true)", bsUni, okUni, wantUni)
				}
				// Exact-case "Team-A" must set ONLY bit 1.
				bsExact, okExact := typedColumnAdapterBuildStringListAllowedCodeBitset(rep.col, []string{"Team-A"}, false, bs)
				if !okExact || len(bsExact) != 1 || bsExact[0] != (1<<1) {
					t.Fatalf("exact Team-A bitset = (%#x, %v), want (%#x, true)", bsExact, okExact, uint64(1<<1))
				}
			})
		}
	})

	// 2. Unit-test Unicode case folding on JSON + BSON document fallback (no byte-length pre-check bug).
	t.Run("UnicodeDocFallback_JSONAndBSON", func(t *testing.T) {
		jsonRawUTF8 := []byte(`{"acl_groups":["` + "\u212a" + `","` + "\u017f" + `"]}`)
		jsonEscaped := []byte(`{"acl_groups":["\u212a","\u017f"]}`)
		bsonDoc, err := bson.Marshal(bson.D{{Key: "acl_groups", Value: bson.A{"\u212a", "\u017f"}}})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		for _, tc := range []struct {
			name string
			doc  []byte
			fmt  DocumentFormat
		}{
			{"json_raw_utf8", jsonRawUTF8, DocumentFormatJSON},
			{"json_escaped", jsonEscaped, DocumentFormatJSON},
			{"bson", bsonDoc, DocumentFormatBSON},
		} {
			if !matchRLSStringListContainsAny(tc.doc, tc.fmt, "acl_groups", []string{"k"}, true) {
				t.Errorf("%s: expected 'k' to match U+212A case-insensitively", tc.name)
			}
			if !matchRLSStringListContainsAny(tc.doc, tc.fmt, "acl_groups", []string{"S"}, true) {
				t.Errorf("%s: expected 'S' to match U+017F case-insensitively", tc.name)
			}
			if matchRLSStringListContainsAny(tc.doc, tc.fmt, "acl_groups", []string{"k"}, false) {
				t.Errorf("%s: expected exact-case 'k' NOT to match U+212A", tc.name)
			}
		}
	})

	// 3. End-to-end non-RLS & RLS store: multi-code case variants, Unicode, deduplication, empty StrSet, opt-in semantics.
	t.Run("MultiCode_Unicode_NonRLS_And_RLS", func(t *testing.T) {
		dir := t.TempDir()
		db := stringListOpenDB(t, dir, true)
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "ci_masking",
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
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("ci_masking")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Part 0 has ALL THREE case variants ("Team-A", "team-a", "TEAM-A") + non-matching "team-b" + Unicode Kelvin sign.
		part0 := [][2]string{
			{"p0_1", `{"row_id":1,"tenant_id":"t1","acl_groups":["Team-A"]}`},
			{"p0_2", `{"row_id":2,"tenant_id":"t1","acl_groups":["team-a"]}`},
			{"p0_3", `{"row_id":3,"tenant_id":"t1","acl_groups":["TEAM-A"]}`},
			{"p0_4", `{"row_id":4,"tenant_id":"t1","acl_groups":["team-b"]}`},
			{"p0_5", `{"row_id":5,"tenant_id":"t1","acl_groups":["` + "\u212a" + `"]}`},
			{"p0_6", `{"row_id":6,"tenant_id":"t1","acl_groups":[]}`},
			{"p0_7", `{"row_id":7,"tenant_id":"t2","acl_groups":["TEAM-A"]}`},
		}
		// Part 1 has disjoint groups only -> should be pruned at part level.
		part1 := [][2]string{
			{"p1_8", `{"row_id":8,"tenant_id":"t1","acl_groups":["finance"]}`},
			{"p1_9", `{"row_id":9,"tenant_id":"t1","acl_groups":["legal"]}`},
		}
		for _, batch := range [][][2]string{part0, part1} {
			ids := make([][]byte, len(batch))
			docs := make([][]byte, len(batch))
			for i, item := range batch {
				ids[i] = []byte(item[0])
				docs[i] = []byte(item[1])
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
		}

		// Non-RLS with EnforceStringListZonePredicates: true (both ZeroCopyGranules false & true).
		for _, zc := range []bool{false, true} {
			got, stats, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
				ZeroCopyGranules:                zc,
				EnforceStringListZonePredicates: true,
				ZonePredicates: []ColumnZonePredicate{
					// Include duplicate predicate to test deduplication.
					{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"tEaM-a"}, CaseInsensitive: true},
					{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"tEaM-a"}, CaseInsensitive: true},
				},
			})
			if err != nil {
				t.Fatalf("non-RLS ci (zc=%v): %v", zc, err)
			}
			if !slices.Equal(got, []int64{1, 2, 3, 7}) || stats.PartsPruned != 1 || stats.PartsScanned != 1 || stats.DocFallbackRows != 0 {
				t.Fatalf("non-RLS ci (zc=%v): got=%v stats=%+v, want [1 2 3 7] pruned=1 scanned=1", zc, got, stats)
			}

			// Unicode 'k' matches Kelvin sign U+212A (row 5).
			gotUni, statsUni, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
				ZeroCopyGranules:                zc,
				EnforceStringListZonePredicates: true,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"k"}, CaseInsensitive: true},
				},
			})
			if err != nil {
				t.Fatalf("non-RLS unicode (zc=%v): %v", zc, err)
			}
			if !slices.Equal(gotUni, []int64{5}) || statsUni.PartsPruned != 1 {
				t.Fatalf("non-RLS unicode (zc=%v): got=%v stats=%+v, want [5] pruned=1", zc, gotUni, statsUni)
			}

			// Empty StrSet under EnforceStringListZonePredicates: true -> 0 rows, all parts pruned, 0 payload reads.
			beforeReads := typedColumnAdapterStringListPayloadReadCalls.Load()
			gotEmpty, statsEmpty, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
				ZeroCopyGranules:                zc,
				EnforceStringListZonePredicates: true,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: nil, CaseInsensitive: true},
				},
			})
			if err != nil {
				t.Fatalf("empty StrSet (zc=%v): %v", zc, err)
			}
			if len(gotEmpty) != 0 || statsEmpty.PartsPruned != 2 || statsEmpty.PartsScanned != 0 {
				t.Fatalf("empty StrSet (zc=%v): got=%v stats=%+v, want empty & 2 pruned", zc, gotEmpty, statsEmpty)
			}
			if delta := typedColumnAdapterStringListPayloadReadCalls.Load() - beforeReads; delta != 0 {
				t.Fatalf("empty StrSet (zc=%v): payload reads=%d want 0", zc, delta)
			}
		}

		// Non-RLS with EnforceStringListZonePredicates: false -> part pruning only (all rows of surviving Part 0 visible).
		gotUnenforced, statsUnenforced, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
			EnforceStringListZonePredicates: false,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"tEaM-a"}, CaseInsensitive: true},
			},
		})
		if err != nil {
			t.Fatalf("unenforced ci: %v", err)
		}
		if !slices.Equal(gotUnenforced, []int64{1, 2, 3, 4, 5, 6, 7}) || statsUnenforced.PartsPruned != 1 {
			t.Fatalf("unenforced ci: got=%v stats=%+v, want full Part 0 [1..7] & pruned=1", gotUnenforced, statsUnenforced)
		}

		// RLS-enabled store combining EnforceRLS + EnforceStringListZonePredicates (deduplicated + distinct conjunct).
		col.SetRLSPolicy(RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
			ReadFilter: func(p Principal) ([]RLSPredicate, bool) {
				return []RLSPredicate{
					{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: p.ACLGroups, CaseInsensitive: true},
				}, true
			},
		})
		ctxT1 := WithPrincipal(context.Background(), Principal{TenantID: "t1", ACLGroups: []string{"team-a"}})
		// Same predicate passed by caller -> deduplicated cleanly, row 7 (tenant t2) excluded by RLS.
		gotRLS, _, err := stringListScanIDsViaColumnar(t, ctxT1, col, ColumnarBatchScanOptions{
			EnforceRLS:                      true,
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-a"}, CaseInsensitive: true},
			},
		})
		if err != nil {
			t.Fatalf("RLS + caller dedup: %v", err)
		}
		if !slices.Equal(gotRLS, []int64{1, 2, 3}) {
			t.Fatalf("RLS + caller dedup got=%v want [1 2 3]", gotRLS)
		}
		// Narrower exact-case caller predicate combined conjunctively with CI RLS -> only row 2 ("team-a").
		gotConj, _, err := stringListScanIDsViaColumnar(t, ctxT1, col, ColumnarBatchScanOptions{
			EnforceRLS:                      true,
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-a"}, CaseInsensitive: false},
			},
		})
		if err != nil {
			t.Fatalf("RLS + caller conjunctive: %v", err)
		}
		if !slices.Equal(gotConj, []int64{2}) {
			t.Fatalf("RLS + caller conjunctive got=%v want [2]", gotConj)
		}
	})

	// 4. Multi-block non-RLS part (16,384 rows, 2 blocks) with EnforceStringListZonePredicates + CaseInsensitive + PreFilter / PreFilterGranule.
	t.Run("MultiBlock_NonRLS_PreFilterAndPreFilterGranule", func(t *testing.T) {
		dir := t.TempDir()
		db := stringListOpenDB(t, dir, true)
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "non_rls_multiblock_ci",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutRow,
				ColumnSidecars: &ProjectedColumnSidecarsConfig{
					Columns: []ColumnStoreColumn{
						{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "bucket", Path: "bucket", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "acl_groups", Path: "acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("non_rls_multiblock_ci")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		const blockRows = 8192
		const totalRows = 2 * blockRows
		ids := make([][]byte, totalRows)
		docs := make([][]byte, totalRows)
		allowedAll := make(map[int64]bool, 200)
		wantBlock1 := make([]int64, 0, 100)
		variants := []string{"Team-Target", "team-target", "TEAM-TARGET"}
		for r := 0; r < totalRows; r++ {
			bucket := int64(0)
			match := false
			if r < blockRows {
				bucket = 0
				match = r < 100
			} else {
				bucket = 1
				off := r - blockRows
				match = off >= 400 && off < 500
			}
			acl := `["grp-other"]`
			if match {
				acl = fmt.Sprintf(`["%s","grp-other"]`, variants[r%len(variants)])
				allowedAll[int64(r)] = true
				if bucket == 1 {
					wantBlock1 = append(wantBlock1, int64(r))
				}
			}
			ids[r] = []byte(fmt.Sprintf("nm%05d", r))
			docs[r] = []byte(fmt.Sprintf(`{"row_id":%d,"bucket":%d,"acl_groups":%s}`, r, bucket, acl))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		zp := []ColumnZonePredicate{
			{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"tEaM-tArGeT"}, CaseInsensitive: true},
		}
		verify := func(t *testing.T, label string, opts ColumnarBatchScanOptions, wantIDs []int64, wantStatsVisible int64) {
			t.Helper()
			var gotAll []int64
			var gotBlock1 []int64
			var actualVisible int64
			opts.Workers = 1
			opts.EnforceStringListZonePredicates = true
			opts.ZonePredicates = zp
			opts.PreFilterColumns = []string{"bucket"}
			stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "bucket"}, opts, func(_ int, batch *ProjectedColumnBatch) error {
				rowIDs := batch.Columns[0].Int64s
				buckets := batch.Columns[1].Int64s
				for r := 0; r < batch.Rows; r++ {
					if batch.Visible != nil && !batch.Visible[r] {
						continue
					}
					actualVisible++
					id := rowIDs[r]
					if !allowedAll[id] {
						return fmt.Errorf("%s: leaked unauthorized row_id=%d (bucket=%d)", label, id, buckets[r])
					}
					gotAll = append(gotAll, id)
					if buckets[r] == 1 {
						gotBlock1 = append(gotBlock1, id)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("%s: ScanProjectedColumnsParallel: %v", label, err)
			}
			sort.Slice(gotAll, func(i, j int) bool { return gotAll[i] < gotAll[j] })
			sort.Slice(gotBlock1, func(i, j int) bool { return gotBlock1[i] < gotBlock1[j] })
			if !slices.Equal(gotBlock1, wantBlock1) {
				t.Fatalf("%s: block-1 ids len=%d want %d", label, len(gotBlock1), len(wantBlock1))
			}
			if wantIDs != nil && !slices.Equal(gotAll, wantIDs) {
				t.Fatalf("%s: delivered visible ids len=%d want %d (exact granule parity)", label, len(gotAll), len(wantIDs))
			}
			if stats.VisibleRows != actualVisible || stats.VisibleRows != wantStatsVisible {
				t.Fatalf("%s: stats.VisibleRows=%d actual=%d want=%d", label, stats.VisibleRows, actualVisible, wantStatsVisible)
			}
		}

		t.Run("PreFilter", func(t *testing.T) {
			verify(t, "PreFilter", ColumnarBatchScanOptions{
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
			}, nil, int64(len(allowedAll)))
		})

		t.Run("PreFilterGranule_NonZeroCopy", func(t *testing.T) {
			restoreOff := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
			defer restoreOff()
			verify(t, "PreFilterGranule_NonZeroCopy", ColumnarBatchScanOptions{
				PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
					for _, b := range pre.Columns[0].Int64s {
						if b == 1 {
							return true, nil
						}
					}
					return false, nil
				},
			}, wantBlock1, int64(len(wantBlock1)))
		})

		t.Run("PreFilterGranule_NonZeroCopy_RejectAllGranules", func(t *testing.T) {
			restoreOff := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
			defer restoreOff()
			called := false
			stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "bucket"}, ColumnarBatchScanOptions{
				Workers:                         1,
				EnforceStringListZonePredicates: true,
				ZonePredicates:                  zp,
				PreFilterColumns:                []string{"bucket"},
				PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
					return false, nil
				},
			}, func(_ int, _ *ProjectedColumnBatch) error {
				called = true
				return nil
			})
			if err != nil {
				t.Fatalf("RejectAllGranules: %v", err)
			}
			if called || stats.VisibleRows != 0 || stats.PartsPruned != 1 || stats.PreFilterPartsPruned != 1 {
				t.Fatalf("RejectAllGranules: called=%v stats=%+v", called, stats)
			}
		})

		t.Run("PreFilterGranule_ZeroCopy", func(t *testing.T) {
			globalColumnPartHeaderCache.clear()
			defer globalColumnPartHeaderCache.clear()
			restoreOn := setGlobalColumnBlockCacheForTest(newColumnBlockCache(64 << 20))
			defer restoreOn()
			verify(t, "PreFilterGranule_ZeroCopy", ColumnarBatchScanOptions{
				PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
					for _, b := range pre.Columns[0].Int64s {
						if b == 1 {
							return true, nil
						}
					}
					return false, nil
				},
			}, wantBlock1, int64(len(wantBlock1)))
		})
	})

	// 5. Alias Name != Path with pre-evolution doc fallback + evolved part + post-compaction convergence.
	t.Run("AliasNameNotEqualPath_PreEvolutionDocFallback", func(t *testing.T) {
		dir := t.TempDir()
		db := stringListOpenDB(t, dir, true)
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "alias_acl_evolve",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutRow,
				ColumnSidecars: &ProjectedColumnSidecarsConfig{
					Columns: []ColumnStoreColumn{
						{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("alias_acl_evolve")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Pre-evolution part stores ACL array under nested path "meta.acl_groups".
		preIDs := [][]byte{[]byte("a1"), []byte("a2"), []byte("a3")}
		preDocs := [][]byte{
			[]byte(`{"row_id":1,"label":"pre-alpha","meta":{"acl_groups":["Team-Alpha"]}}`),
			[]byte(`{"row_id":2,"label":"pre-ops","meta":{"acl_groups":["ops"]}}`),
			[]byte(`{"row_id":3,"label":"pre-kelvin","meta":{"acl_groups":["` + "\u212a" + `"]}}`),
		}
		if _, err := col.InsertBatch(preIDs, preDocs); err != nil {
			t.Fatalf("pre InsertBatch: %v", err)
		}

		// Evolve schema adding aliased string_list column: Name="acl_col" != Path="meta.acl_groups".
		if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
			{Name: "acl_col", Path: "meta.acl_groups", ValueType: ColumnStoreValueStringList, Owner: TypedStorageOwnerColumnPart},
		}); err != nil || added != 1 {
			t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (1, nil)", added, err)
		}

		// Post-evolution part has physical column "acl_col".
		postIDs := [][]byte{[]byte("a4"), []byte("a5")}
		postDocs := [][]byte{
			[]byte(`{"row_id":4,"label":"post-alpha","meta":{"acl_groups":["TEAM-ALPHA"]}}`),
			[]byte(`{"row_id":5,"label":"post-sec","meta":{"acl_groups":["sec"]}}`),
		}
		if _, err := col.InsertBatch(postIDs, postDocs); err != nil {
			t.Fatalf("post InsertBatch: %v", err)
		}

		// Regression for ReadAt non-mmap fallback: physical TCS1 image read in
		// applyMissingStringListRLSPredicatesForPart MUST use a separate read cache
		// so parsed.image bytes are not overwritten before payload column decoding.
		t.Run("ColdReadAtFallbackPreservesProjectedPayload", func(t *testing.T) {
			globalColumnPartHeaderCache.clear()
			defer globalColumnPartHeaderCache.clear()
			restoreOff := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
			defer restoreOff()
			columnProjectedScanForceReadAtFallback.Store(true)
			defer columnProjectedScanForceReadAtFallback.Store(false)

			gotLabels := make(map[int64]string)
			stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "label"}, ColumnarBatchScanOptions{
				Workers:                         1,
				EnforceStringListZonePredicates: true,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "acl_col", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-alpha", "k"}, CaseInsensitive: true},
				},
			}, func(_ int, batch *ProjectedColumnBatch) error {
				rowIDs := batch.Columns[0].Int64s
				lblCol := &batch.Columns[1]
				for r := 0; r < batch.Rows; r++ {
					if batch.Visible != nil && !batch.Visible[r] {
						continue
					}
					var s string
					if lblCol.Dict != nil {
						s = lblCol.Dict[lblCol.DictCodes[r]]
					} else if lblCol.DictBytes != nil {
						s = string(lblCol.DictBytes[lblCol.DictCodes[r]])
					} else {
						s = lblCol.Strings[r]
					}
					gotLabels[rowIDs[r]] = s
				}
				return nil
			})
			if err != nil {
				t.Fatalf("ColdReadAtFallback scan: %v", err)
			}
			wantLabels := map[int64]string{1: "pre-alpha", 3: "pre-kelvin", 4: "post-alpha"}
			if len(gotLabels) != len(wantLabels) || stats.DocFallbackParts != 1 {
				t.Fatalf("ColdReadAtFallback got=%v stats=%+v want=%v", gotLabels, stats, wantLabels)
			}
			for id, want := range wantLabels {
				if gotLabels[id] != want {
					t.Fatalf("ColdReadAtFallback row_id=%d label=%q want %q", id, gotLabels[id], want)
				}
			}
		})

		// Query using BOTH alias Name ("acl_col") and document Path ("meta.acl_groups").
		for _, colRef := range []string{"acl_col", "meta.acl_groups"} {
			got, stats, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
				EnforceStringListZonePredicates: true,
				ZonePredicates: []ColumnZonePredicate{
					{Column: colRef, Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-alpha", "k"}, CaseInsensitive: true},
				},
			})
			if err != nil {
				t.Fatalf("alias scan (%s): %v", colRef, err)
			}
			if !slices.Equal(got, []int64{1, 3, 4}) {
				t.Fatalf("alias scan (%s): got=%v want [1 3 4]", colRef, got)
			}
			if stats.DocFallbackParts != 1 || stats.DocFallbackRows == 0 {
				t.Fatalf("alias scan (%s): expected 1 fallback part, got %+v", colRef, stats)
			}
		}

		// Compact -> 0 doc fetches.
		if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			Force:                true,
		}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		for _, colRef := range []string{"acl_col", "meta.acl_groups"} {
			got, stats, err := stringListScanIDsViaColumnar(t, context.Background(), col, ColumnarBatchScanOptions{
				EnforceStringListZonePredicates: true,
				ZonePredicates: []ColumnZonePredicate{
					{Column: colRef, Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"team-alpha", "k"}, CaseInsensitive: true},
				},
			})
			if err != nil {
				t.Fatalf("post-compact alias scan (%s): %v", colRef, err)
			}
			if !slices.Equal(got, []int64{1, 3, 4}) || stats.DocFallbackParts != 0 || stats.DocFallbackRows != 0 {
				t.Fatalf("post-compact alias scan (%s): got=%v stats=%+v", colRef, got, stats)
			}
		}
	})
}

func TestRLSPredicateContainsAny_PrincipalACLGroupsAndCaseInsensitive(t *testing.T) {
	dir := t.TempDir()
	db := stringListOpenDB(t, dir, true)
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "rls_principal_acl_groups",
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
		Indexes: []IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_principal_acl_groups")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	rows := [][2]string{
		{"d1", `{"row_id":1,"tenant_id":"t1","acl_groups":["team-alpha"]}`},
		{"d2", `{"row_id":2,"tenant_id":"t1","acl_groups":["TEAM-ALPHA","ops"]}`},
		{"d3", `{"row_id":3,"tenant_id":"t1","acl_groups":["admin"]}`},
		{"d4", `{"row_id":4,"tenant_id":"t1","acl_groups":["sec"]}`},
		{"d5", `{"row_id":5,"tenant_id":"t2","acl_groups":["team-alpha"]}`},
	}
	ids := make([][]byte, len(rows))
	docs := make([][]byte, len(rows))
	for i, item := range rows {
		ids[i] = []byte(item[0])
		docs[i] = []byte(item[1])
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(p Principal) ([]RLSPredicate, bool) {
			return []RLSPredicate{
				{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: p.ACLGroups, CaseInsensitive: true},
			}, true
		},
	})

	principal := Principal{
		TenantID:  "t1",
		Roles:     []string{"admin"},
		ACLGroups: []string{"Team-Alpha"},
	}
	ctx := WithPrincipal(context.Background(), principal)

	// 1. Get: d1 & d2 allowed (case-insensitive match on ACLGroups); d3 (acl_groups=["admin"]) MUST NOT match Principal.Roles=["admin"]!
	for _, id := range []string{"d1", "d2"} {
		if _, err := col.GetContext(ctx, []byte(id)); err != nil {
			t.Fatalf("GetContext(%s): unexpected err=%v", id, err)
		}
	}
	for _, hiddenID := range []string{"d3", "d4", "d5"} {
		if _, err := col.GetContext(ctx, []byte(hiddenID)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetContext(%s): err=%v, want ErrNotFound", hiddenID, err)
		}
	}
	// Verify Principal.Roles untouched.
	if !slices.Equal(principal.Roles, []string{"admin"}) || !slices.Equal(principal.ACLGroups, []string{"Team-Alpha"}) {
		t.Fatalf("Principal mutated: Roles=%v ACLGroups=%v", principal.Roles, principal.ACLGroups)
	}

	// 2. QueryRowsWithIndexes: returns only d1 & d2.
	qRes, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_tenant", Op: IndexedPredicateEq, Value: "t1"},
		},
		ProjectFields: []string{"row_id"},
	})
	if err != nil {
		t.Fatalf("QueryRowsWithIndexes: %v", err)
	}
	var qIDs []int64
	for _, r := range qRes.Rows {
		if len(r.Values) == 1 {
			qIDs = append(qIDs, r.Values[0].Int64)
		}
	}
	sort.Slice(qIDs, func(i, j int) bool { return qIDs[i] < qIDs[j] })
	if !slices.Equal(qIDs, []int64{1, 2}) {
		t.Fatalf("QueryRowsWithIndexes ids=%v want [1 2]", qIDs)
	}

	// 3. ScanProjectedColumnsParallel: returns only d1 & d2 with 0 doc fetches (both non-ZC and ZC).
	for _, zc := range []bool{false, true} {
		colIDs, stats, err := stringListScanIDsViaColumnar(t, ctx, col, ColumnarBatchScanOptions{
			EnforceRLS:       true,
			ZeroCopyGranules: zc,
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel (zc=%v): %v", zc, err)
		}
		if !slices.Equal(colIDs, []int64{1, 2}) {
			t.Fatalf("ScanProjectedColumnsParallel (zc=%v) ids=%v want [1 2]", zc, colIDs)
		}
		if stats.DocFallbackParts != 0 || stats.DocFallbackRows != 0 {
			t.Fatalf("ScanProjectedColumnsParallel (zc=%v) unexpected doc fallback: %+v", zc, stats)
		}
	}

	// 4. Fail-closed CaseInsensitive: true on RLSPredicateEq, RLSPredicateIn, and IsInt64: true.
	badPreds := []struct {
		name string
		pred RLSPredicate
	}{
		{
			name: "eq_string",
			pred: RLSPredicate{Field: "tenant_id", Op: RLSPredicateEq, StrVal: "t1", CaseInsensitive: true},
		},
		{
			name: "eq_int64",
			pred: RLSPredicate{Field: "row_id", Op: RLSPredicateEq, IsInt64: true, IntVal: 1, CaseInsensitive: true},
		},
		{
			name: "in_string",
			pred: RLSPredicate{Field: "tenant_id", Op: RLSPredicateIn, StrVals: []string{"t1"}, CaseInsensitive: true},
		},
		{
			name: "in_int64",
			pred: RLSPredicate{Field: "row_id", Op: RLSPredicateIn, IsInt64: true, IntVals: []int64{1}, CaseInsensitive: true},
		},
		{
			name: "contains_any_int64",
			pred: RLSPredicate{Field: "acl_groups", Op: RLSPredicateContainsAny, IsInt64: true, IntVals: []int64{1}, CaseInsensitive: true},
		},
	}
	sampleDoc := []byte(`{"row_id":1,"tenant_id":"t1","acl_groups":["team-alpha"]}`)
	for _, tc := range badPreds {
		t.Run("fail_closed_"+tc.name, func(t *testing.T) {
			if _, ok := tc.pred.ToZonePredicate(tc.pred.Field); ok {
				t.Fatalf("%s: ToZonePredicate returned ok=true, want false", tc.name)
			}
			if matchRLSDocPredicates(sampleDoc, DocumentFormatJSON, []RLSPredicate{tc.pred}) {
				t.Fatalf("%s: matchRLSDocPredicates returned true, want false", tc.name)
			}
			badPolicy := RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
				ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
					return []RLSPredicate{tc.pred}, true
				},
			}
			allowed, err := checkRLSDocRead(ctx, principal, badPolicy, DocumentFormatJSON, sampleDoc)
			if err != nil || allowed {
				t.Fatalf("%s: checkRLSDocRead = (%v, %v), want (false, nil)", tc.name, allowed, err)
			}
			col.SetRLSPolicy(badPolicy)
			if _, err := col.ResolveRLSRead(ctx); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("%s: ResolveRLSRead err=%v, want ErrRLSDenied", tc.name, err)
			}
			if _, err := col.ScanProjectedColumnsParallel(ctx, []string{"row_id"}, ColumnarBatchScanOptions{EnforceRLS: true}, func(_ int, _ *ProjectedColumnBatch) error {
				return nil
			}); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("%s: ScanProjectedColumnsParallel err=%v, want ErrRLSDenied", tc.name, err)
			}
		})
	}
}

func BenchmarkRLSPredicateContainsAny(b *testing.B) {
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
		Name: "bench_rls_pred_contains_any_300k",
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
	col, err := mgr.OpenCollection("bench_rls_pred_contains_any_300k")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	var wantExactCount, wantExactSum int64
	var wantCICount, wantCISum int64
	targetVariants := []string{"grp-target", "GRP-TARGET", "Grp-Target"}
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
				tv := targetVariants[(idx/10)%len(targetVariants)]
				wantCICount++
				wantCISum += val
				if tv == "grp-target" {
					wantExactCount++
					wantExactSum += val
				}
				docStr = fmt.Sprintf(`{"row_id":%d,"tenant_id":"t1","val":%d,"acl_groups":["%s","%s","%s"]}`, idx, val, g1, tv, g2)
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

	runScanBench := func(b *testing.B, ctx context.Context, opts ColumnarBatchScanOptions, wantCount, wantSum int64) {
		b.Helper()
		if _, err := col.ScanProjectedColumnsParallel(ctx, []string{"val"}, opts, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var matched atomic.Int64
			var sum atomic.Int64
			stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"val"}, opts, func(_ int, batch *ProjectedColumnBatch) error {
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
	}

	// Non-RLS caller-opted-in EnforceStringListZonePredicates + CaseInsensitive: true.
	b.Run("EnforceStringListZonePredicates_CaseInsensitive_10pct", func(b *testing.B) {
		runScanBench(b, context.Background(), ColumnarBatchScanOptions{
			ZeroCopyGranules:                true,
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"gRp-TaRgEt"}, CaseInsensitive: true},
			},
		}, wantCICount, wantCISum)
	})

	b.Run("EnforceStringListZonePredicates_CaseInsensitive_DisjointPrune", func(b *testing.B) {
		opts := ColumnarBatchScanOptions{
			ZeroCopyGranules:                true,
			EnforceStringListZonePredicates: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "acl_groups", Op: ColumnZoneOpContainsAny, IsString: true, StrSet: []string{"GRP-DISJOINT-NONE"}, CaseInsensitive: true},
			},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			beforeReads := typedColumnAdapterStringListPayloadReadCalls.Load()
			stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"val"}, opts, func(_ int, _ *ProjectedColumnBatch) error {
				b.Fatal("unexpected callback on disjoint StrSet")
				return nil
			})
			if err != nil {
				b.Fatalf("ScanProjectedColumnsParallel(disjoint): %v", err)
			}
			if stats.PartsPruned != numParts || stats.PartsScanned != 0 || stats.DocFallbackRows != 0 {
				b.Fatalf("disjoint expected %d pruned parts, got %+v", numParts, stats)
			}
			if delta := typedColumnAdapterStringListPayloadReadCalls.Load() - beforeReads; delta != 0 {
				b.Fatalf("disjoint decoded %d string_list payloads, want 0", delta)
			}
		}
	})

	// RLS with Principal.ACLGroups: exact case vs case-insensitive.
	b.Run("RLS_ExactCase", func(b *testing.B) {
		col.SetRLSPolicy(RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
			ReadFilter: func(p Principal) ([]RLSPredicate, bool) {
				return []RLSPredicate{
					{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: p.ACLGroups, CaseInsensitive: false},
				}, true
			},
		})
		ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1", ACLGroups: []string{"grp-target"}})
		runScanBench(b, ctx, ColumnarBatchScanOptions{
			EnforceRLS:       true,
			ZeroCopyGranules: true,
		}, wantExactCount, wantExactSum)
	})

	b.Run("RLS_CaseInsensitive_10pct", func(b *testing.B) {
		col.SetRLSPolicy(RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
			ReadFilter: func(p Principal) ([]RLSPredicate, bool) {
				return []RLSPredicate{
					{Field: "acl_groups", Op: RLSPredicateContainsAny, StrVals: p.ACLGroups, CaseInsensitive: true},
				}, true
			},
		})
		ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1", ACLGroups: []string{"gRp-TaRgEt"}})
		runScanBench(b, ctx, ColumnarBatchScanOptions{
			EnforceRLS:       true,
			ZeroCopyGranules: true,
		}, wantCICount, wantCISum)
	})
}
