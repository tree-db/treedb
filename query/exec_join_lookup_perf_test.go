package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openLookupPerfTestDB(tb testing.TB) (*collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open durable backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func createTestCol(tb testing.TB, mgr *collections.CollectionManager, meta *collections.CollectionMeta) *collections.Collection {
	tb.Helper()
	if _, err := mgr.CreateCollection(meta); err != nil {
		tb.Fatalf("CreateCollection(%s): %v", meta.Name, err)
	}
	c, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		tb.Fatalf("OpenCollection(%s): %v", meta.Name, err)
	}
	return c
}

func TestLookupDeclarativeRLS_Strategy2IndexLookupAndIsolation(t *testing.T) {
	mgr, cleanup := openLookupPerfTestDB(t)
	defer cleanup()

	orders := createTestCol(t, mgr, &collections.CollectionMeta{Name: "orders_rls_s2"})
	users := createTestCol(t, mgr, &collections.CollectionMeta{
		Name: "users_rls_s2",
		Indexes: []collections.IndexDefinition{
			{Name: "idx_user_key", Field: "user_key", ValueType: collections.IndexValueString},
		},
	})

	if _, err := orders.InsertBatch(
		[][]byte{[]byte("o1"), []byte("o2"), []byte("o3"), []byte("o4")},
		[][]byte{
			[]byte(`{"seq":1,"user_key":"u1"}`),
			[]byte(`{"seq":2,"user_key":"u2"}`),
			[]byte(`{"seq":3,"user_key":"u3"}`),
			[]byte(`{"seq":4,"user_key":"u4"}`),
		},
	); err != nil {
		t.Fatalf("orders InsertBatch: %v", err)
	}
	if _, err := users.InsertBatch(
		[][]byte{[]byte("f1"), []byte("f2"), []byte("f3"), []byte("f4")},
		[][]byte{
			[]byte(`{"user_key":"u1","tenant_id":"t1","region":"us","name":"alice"}`),
			[]byte(`{"user_key":"u2","tenant_id":"t1","region":"eu","name":"bob"}`),
			[]byte(`{"user_key":"u3","tenant_id":"t2","region":"us","name":"carol"}`),
			[]byte(`{"user_key":"u4","tenant_id":"t3","region":"us","name":"dave"}`),
		},
	); err != nil {
		t.Fatalf("users InsertBatch: %v", err)
	}

	makePlan := func(joinKind JoinKind, foreignFields []string) QueryPlan {
		return QueryPlan{
			Lookup: &LookupSpec{
				ForeignCollection: "users_rls_s2",
				LocalField:        "user_key",
				ForeignField:      "user_key",
				As:                "user",
				JoinKind:          joinKind,
				ForeignFields:     foreignFields,
			},
			OrderBy: []OrderBySpec{{Field: "seq", Desc: false}},
			PostProject: []NamedExpr{
				{Name: "seq", Expr: Field("seq")},
				{Name: "user", Expr: Field("user")},
			},
		}
	}

	execNames := func(ctx context.Context, p QueryPlan) ([]string, ExecutionStats) {
		t.Helper()
		cp, err := Compile(orders, mgr, p, QueryOptions{
			NullSemantics:            NullSemanticsSQL,
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		var names []string
		for _, r := range res.Rows {
			u := r.Values[1]
			if u.Kind == KindObject {
				for i := 0; i+1 < len(u.Elems); i += 2 {
					if u.Elems[i].Kind == KindString && string(u.Elems[i].Bytes) == "name" {
						names = append(names, string(u.Elems[i+1].Bytes))
					}
				}
			}
		}
		return names, res.Stats
	}

	assertNames := func(label string, got, want []string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", label, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", label, got, want)
			}
		}
	}

	// 1. Single-org declarative RLS uses Strategy 2 (IndexCandidates > 0) and isolates t1.
	users.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	names, stats := execNames(ctxT1, makePlan(JoinInner, []string{"name"}))
	assertNames("single_org_projected", names, []string{"alice", "bob"})
	if stats.IndexCandidates == 0 {
		t.Fatalf("expected Strategy 2 index lookup for declarative RLS, got IndexCandidates=0")
	}

	// Full-object projection (ForeignFields empty) also isolates t1 via CheckRLSRead.
	names, stats = execNames(ctxT1, makePlan(JoinInner, nil))
	assertNames("single_org_full_doc", names, []string{"alice", "bob"})
	if stats.IndexCandidates == 0 {
		t.Fatalf("expected Strategy 2 index lookup for full-doc declarative RLS, got IndexCandidates=0")
	}

	// LEFT join keeps unmatched/denied local rows with NULL user.
	cpLeft, err := Compile(orders, mgr, makePlan(JoinLeft, []string{"name"}), QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	})
	if err != nil {
		t.Fatalf("Compile LEFT: %v", err)
	}
	resLeft, err := cpLeft.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute LEFT: %v", err)
	}
	if len(resLeft.Rows) != 4 {
		t.Fatalf("LEFT join row count=%d, want 4", len(resLeft.Rows))
	}
	if resLeft.Rows[2].Values[1].Kind != KindNull || resLeft.Rows[3].Values[1].Kind != KindNull {
		t.Fatalf("expected denied tenant rows to be NULL on LEFT join, got %v %v", resLeft.Rows[2].Values[1], resLeft.Rows[3].Values[1])
	}

	// 2. Multi-org principal (t1 + t2).
	ctxMulti := collections.WithPrincipal(context.Background(), collections.Principal{TenantIDs: []string{"t1", "t2"}})
	names, stats = execNames(ctxMulti, makePlan(JoinInner, []string{"name"}))
	assertNames("multi_org", names, []string{"alice", "bob", "carol"})
	if stats.IndexCandidates == 0 {
		t.Fatalf("expected Strategy 2 index lookup for multi-org declarative RLS")
	}

	// 3. Declarative RLS with ReadFilter extra conjunct (region == "us").
	users.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ collections.Principal) ([]collections.RLSPredicate, bool) {
			return []collections.RLSPredicate{
				{Field: "region", Op: collections.RLSPredicateEq, StrVal: "us"},
			}, true
		},
	})
	names, stats = execNames(ctxMulti, makePlan(JoinInner, []string{"name"}))
	assertNames("multi_org_read_filter", names, []string{"alice", "carol"})
	if stats.IndexCandidates == 0 {
		t.Fatalf("expected Strategy 2 index lookup with declarative ReadFilter")
	}

	// 4. Opaque ReadPredicate MUST stay fail-closed (no Strategy 2 index lookup).
	users.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
			var m map[string]any
			if err := json.Unmarshal(doc, &m); err != nil {
				return false, err
			}
			tid, _ := m["tenant_id"].(string)
			reg, _ := m["region"].(string)
			return p.HasTenant(tid) && reg == "eu", nil
		},
	})
	names, stats = execNames(ctxT1, makePlan(JoinInner, []string{"name"}))
	assertNames("opaque_read_predicate", names, []string{"bob"})
	if stats.IndexCandidates != 0 {
		t.Fatalf("expected Strategy 2 disabled for opaque ReadPredicate, got IndexCandidates=%d", stats.IndexCandidates)
	}

	// 5. Missing principal MUST fail closed with ErrRLSMissingPrincipal.
	cpNoAuth, err := Compile(orders, mgr, makePlan(JoinInner, []string{"name"}), QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile noAuth: %v", err)
	}
	if _, err := cpNoAuth.Execute(context.Background()); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("expected ErrRLSMissingPrincipal, got %v", err)
	}
}

func TestLookupStrategy3_EmptyMixedNullKeysAndParallelDeterminism(t *testing.T) {
	mgr, cleanup := openLookupPerfTestDB(t)
	defer cleanup()

	local := createTestCol(t, mgr, &collections.CollectionMeta{Name: "local_s3"})
	// Foreign has NO index on join_key so Strategy 3 always runs.
	foreign := createTestCol(t, mgr, &collections.CollectionMeta{Name: "foreign_s3"})

	// Insert mixed types (int64, string, null, missing) in both collections.
	if _, err := local.InsertBatch(
		[][]byte{[]byte("l1"), []byte("l2"), []byte("l3"), []byte("l4"), []byte("l5")},
		[][]byte{
			[]byte(`{"seq":1,"join_key":10}`),
			[]byte(`{"seq":2,"join_key":"alpha"}`),
			[]byte(`{"seq":3,"join_key":null}`),
			[]byte(`{"seq":4}`),
			[]byte(`{"seq":5,"join_key":99}`),
		},
	); err != nil {
		t.Fatalf("local InsertBatch: %v", err)
	}
	fIDs := make([][]byte, 0, 200)
	fDocs := make([][]byte, 0, 200)
	for i := 0; i < 200; i++ {
		fIDs = append(fIDs, []byte(fmt.Sprintf("f-%04d", i)))
		var doc string
		switch i {
		case 5, 105:
			doc = fmt.Sprintf(`{"join_key":10,"label":"int10-%d"}`, i)
		case 12, 112:
			doc = fmt.Sprintf(`{"join_key":"alpha","label":"str-%d"}`, i)
		case 20:
			doc = `{"join_key":null,"label":"null-row"}`
		case 21:
			doc = `{"label":"missing-row"}`
		default:
			doc = fmt.Sprintf(`{"join_key":%d,"label":"other-%d"}`, 1000+i, i)
		}
		fDocs = append(fDocs, []byte(doc))
	}
	if _, err := foreign.InsertBatch(fIDs, fDocs); err != nil {
		t.Fatalf("foreign InsertBatch: %v", err)
	}

	// 1. Empty uniqueKeys short-circuit (all local join keys are NULL/missing under SQL mode).
	emptyLocal := createTestCol(t, mgr, &collections.CollectionMeta{Name: "local_empty_s3"})
	if _, err := emptyLocal.InsertBatch(
		[][]byte{[]byte("e1"), []byte("e2")},
		[][]byte{[]byte(`{"seq":1,"join_key":null}`), []byte(`{"seq":2}`)},
	); err != nil {
		t.Fatalf("emptyLocal InsertBatch: %v", err)
	}
	for _, jk := range []JoinKind{JoinInner, JoinLeft, JoinLeftArray} {
		plan := QueryPlan{
			Lookup: &LookupSpec{
				ForeignCollection: "foreign_s3",
				LocalField:        "join_key",
				ForeignField:      "join_key",
				As:                "f",
				JoinKind:          jk,
				ForeignFields:     []string{"label"},
			},
		}
		cp, err := Compile(emptyLocal, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, OmitRowID: true})
		if err != nil {
			t.Fatalf("Compile empty %v: %v", jk, err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute empty %v: %v", jk, err)
		}
		// Only the 2 local docs may be read; foreign collection MUST be skipped completely!
		if res.Stats.PrimaryDocsRead > 2 || res.Stats.IndexCandidates != 0 {
			t.Fatalf("empty uniqueKeys (%v) should skip foreign scan, stats=%+v", jk, res.Stats)
		}
		wantRows := 2
		if jk == JoinInner {
			wantRows = 0
		}
		if len(res.Rows) != wantRows {
			t.Fatalf("empty uniqueKeys (%v): got %d rows, want %d", jk, len(res.Rows), wantRows)
		}
	}

	// Empty uniqueKeys still enforces foreign RLS principal check fail-closed!
	foreign.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	cpEmptyRLS, err := Compile(emptyLocal, mgr, QueryPlan{
		Lookup: &LookupSpec{
			ForeignCollection: "foreign_s3",
			LocalField:        "join_key",
			ForeignField:      "join_key",
			As:                "f",
			JoinKind:          JoinLeft,
			ForeignFields:     []string{"label"},
		},
	}, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile empty RLS: %v", err)
	}
	if _, err := cpEmptyRLS.Execute(context.Background()); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("empty uniqueKeys with foreign RLS: expected ErrRLSMissingPrincipal, got %v", err)
	}
	foreign.SetRLSPolicy(collections.RLSPolicy{Enabled: false})

	// 2. Mixed key types + null/missing + deterministic ordering across Workers:1 vs Workers:4 under both SQL and Mongo.
	for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
		for _, jk := range []JoinKind{JoinInner, JoinLeft, JoinLeftArray} {
			plan := QueryPlan{
				Lookup: &LookupSpec{
					ForeignCollection: "foreign_s3",
					LocalField:        "join_key",
					ForeignField:      "join_key",
					As:                "f",
					JoinKind:          jk,
					ForeignFields:     []string{"label"},
				},
				OrderBy: []OrderBySpec{{Field: "seq", Desc: false}},
				PostProject: []NamedExpr{
					{Name: "seq", Expr: Field("seq")},
					{Name: "f", Expr: Field("f")},
				},
			}
			cp1, err := Compile(local, mgr, plan, QueryOptions{NullSemantics: sem, Workers: 1, OmitRowID: true, SkipOrderByDocIDTieBreak: true})
			if err != nil {
				t.Fatalf("Compile w=1 (%v/%v): %v", sem, jk, err)
			}
			res1, err := cp1.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute w=1 (%v/%v): %v", sem, jk, err)
			}

			cp4, err := Compile(local, mgr, plan, QueryOptions{NullSemantics: sem, Workers: 4, OmitRowID: true, SkipOrderByDocIDTieBreak: true})
			if err != nil {
				t.Fatalf("Compile w=4 (%v/%v): %v", sem, jk, err)
			}
			res4, err := cp4.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute w=4 (%v/%v): %v", sem, jk, err)
			}
			if len(res1.Rows) != len(res4.Rows) {
				t.Fatalf("(%v/%v) row count mismatch: w1=%d w4=%d", sem, jk, len(res1.Rows), len(res4.Rows))
			}
			for i := range res1.Rows {
				b1, _ := json.Marshal(res1.Rows[i].Values)
				b4, _ := json.Marshal(res4.Rows[i].Values)
				if string(b1) != string(b4) {
					t.Fatalf("(%v/%v) row %d mismatch:\n  w1=%s\n  w4=%s", sem, jk, i, b1, b4)
				}
			}
		}
	}
}

func TestLookupStrategy3_ColumnarSemiJoinINPushdownAndEnforceRLS(t *testing.T) {
	mgr, cleanup := openLookupPerfTestDB(t)
	defer cleanup()

	local := createTestCol(t, mgr, &collections.CollectionMeta{Name: "local_col_sj"})

	fColOpts, err := collections.NewHybridCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatJSON,
		Columns: []collections.ColumnStoreColumn{
			{Name: "fk", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "tenant_id", Path: "tenant_id", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		},
		ProfileSupport: collections.ColumnStoreProfileBenchmarkRelaxed,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions foreign: %v", err)
	}
	foreign := createTestCol(t, mgr, &collections.CollectionMeta{Name: "foreign_col_sj", Options: fColOpts})

	if _, err := local.InsertBatch(
		[][]byte{[]byte("l1"), []byte("l2"), []byte("l3")},
		[][]byte{
			[]byte(`{"seq":1,"fk":10}`),
			[]byte(`{"seq":2,"fk":20}`),
			[]byte(`{"seq":3,"fk":30}`),
		},
	); err != nil {
		t.Fatalf("local InsertBatch: %v", err)
	}

	// Write 4 separate columnar parts with disjoint fk ranges so IN pushdown prunes parts 1,2,3!
	const partRows = 500
	for p := 0; p < 4; p++ {
		ids := make([][]byte, partRows)
		docs := make([][]byte, partRows)
		for i := 0; i < partRows; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-%04d", p, i))
			fk := int64(p*10000 + i)
			tid := "t1"
			if fk == 20 {
				tid = "t2" // denied for t1
			}
			docs[i] = []byte(fmt.Sprintf(`{"fk":%d,"tenant_id":%q,"label":"lbl-%d"}`, fk, tid, fk))
		}
		if _, err := foreign.InsertBatch(ids, docs); err != nil {
			t.Fatalf("foreign InsertBatch p=%d: %v", p, err)
		}
		if err := foreign.Flush(); err != nil {
			t.Fatalf("foreign Flush p=%d: %v", p, err)
		}
	}
	if err := local.Flush(); err != nil {
		t.Fatalf("local Flush: %v", err)
	}

	plan := QueryPlan{
		Lookup: &LookupSpec{
			ForeignCollection: "foreign_col_sj",
			LocalField:        "fk",
			ForeignField:      "fk",
			As:                "f",
			JoinKind:          JoinInner,
			ForeignFields:     []string{"label"},
		},
		OrderBy: []OrderBySpec{{Field: "seq", Desc: false}},
		PostProject: []NamedExpr{
			{Name: "seq", Expr: Field("seq")},
			{Name: "f", Expr: Field("f")},
		},
	}

	// 1. Without RLS: columnar semi-join prunes 3/4 parts with 0 foreign PrimaryDocsRead (only 3 local docs read).
	cp, err := Compile(local, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, OmitRowID: true, SkipOrderByDocIDTieBreak: true})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("expected 3 matched rows, got %d", len(res.Rows))
	}
	if res.Stats.PrimaryDocsRead != 3 {
		t.Fatalf("expected PrimaryDocsRead == 3 (local only, 0 foreign) for columnar semi-join, got %d", res.Stats.PrimaryDocsRead)
	}
	if res.Stats.PartsPruned == 0 {
		t.Fatalf("expected PartsPruned > 0 for columnar semi-join IN pushdown, stats=%+v", res.Stats)
	}

	// 2. With declarative RLS (EnforceRLS: true): isolates t1 while keeping 0 foreign PrimaryDocsRead!
	foreign.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	cpRLS, err := Compile(local, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, OmitRowID: true, SkipOrderByDocIDTieBreak: true})
	if err != nil {
		t.Fatalf("Compile RLS: %v", err)
	}
	resRLS, err := cpRLS.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute RLS: %v", err)
	}
	if len(resRLS.Rows) != 2 {
		t.Fatalf("expected 2 t1-visible rows (fk=10,30), got %d", len(resRLS.Rows))
	}
	if resRLS.Stats.PrimaryDocsRead != 3 {
		t.Fatalf("expected PrimaryDocsRead == 3 (local only, 0 foreign) with EnforceRLS columnar semi-join, got %d", resRLS.Stats.PrimaryDocsRead)
	}
	if resRLS.Stats.PartsPruned == 0 {
		t.Fatalf("expected PartsPruned > 0 with EnforceRLS columnar semi-join, stats=%+v", resRLS.Stats)
	}

	// 3. With opaque ReadPredicate: falls back cleanly (fails closed to checkRLSRead on foreign docs).
	foreign.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ collections.Principal, doc []byte) (bool, error) {
			var m map[string]any
			if err := json.Unmarshal(doc, &m); err != nil {
				return false, err
			}
			fk, _ := m["fk"].(float64)
			return int64(fk) == 20, nil
		},
	})
	resOpaque, err := cpRLS.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute opaque RLS: %v", err)
	}
	if len(resOpaque.Rows) != 1 {
		t.Fatalf("expected 1 row (fk=20) from opaque ReadPredicate, got %d", len(resOpaque.Rows))
	}
	if resOpaque.Stats.PartsPruned != 0 {
		t.Fatalf("expected opaque ReadPredicate to bypass columnar semi-join, got PartsPruned=%d", resOpaque.Stats.PartsPruned)
	}
}

func BenchmarkLookupStrategy3_RowVsParallelAndColumnar(b *testing.B) {
	mgr, cleanup := openLookupPerfTestDB(b)
	defer cleanup()

	local := createTestCol(b, mgr, &collections.CollectionMeta{Name: "bench_local"})
	if _, err := local.InsertBatch(
		[][]byte{[]byte("l1"), []byte("l2"), []byte("l3"), []byte("l4")},
		[][]byte{
			[]byte(`{"seq":1,"fk":5}`),
			[]byte(`{"seq":2,"fk":10}`),
			[]byte(`{"seq":3,"fk":15}`),
			[]byte(`{"seq":4,"fk":20}`),
		},
	); err != nil {
		b.Fatalf("local InsertBatch: %v", err)
	}

	// Unindexed row foreign collection (Strategy 3 row scan).
	foreignRow := createTestCol(b, mgr, &collections.CollectionMeta{Name: "bench_foreign_row"})
	// Columnar foreign collection (Strategy 3 columnar semi-join IN pushdown).
	fColOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatJSON,
		Columns: []collections.ColumnStoreColumn{
			{Name: "fk", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		},
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		b.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	foreignCol := createTestCol(b, mgr, &collections.CollectionMeta{Name: "bench_foreign_col", Options: fColOpts})

	const parts = 8
	const rowsPerPart = 2500
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			fk := int64(p*10000 + i)
			ids[i] = []byte(fmt.Sprintf("p%d-%05d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"fk":%d,"label":"lbl-%d"}`, fk, fk))
		}
		if _, err := foreignRow.InsertBatch(ids, docs); err != nil {
			b.Fatalf("foreignRow InsertBatch: %v", err)
		}
		if _, err := foreignCol.InsertBatch(ids, docs); err != nil {
			b.Fatalf("foreignCol InsertBatch: %v", err)
		}
		if err := foreignCol.Flush(); err != nil {
			b.Fatalf("foreignCol Flush: %v", err)
		}
	}

	makePlan := func(foreignName string) QueryPlan {
		return QueryPlan{
			Lookup: &LookupSpec{
				ForeignCollection: foreignName,
				LocalField:        "fk",
				ForeignField:      "fk",
				As:                "f",
				JoinKind:          JoinInner,
				ForeignFields:     []string{"label"},
			},
		}
	}

	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		foreign string
		workers int
	}{
		{"row_w1", "bench_foreign_row", 1},
		{"row_w4", "bench_foreign_row", 4},
		{"columnar_in_pushdown_w4", "bench_foreign_col", 4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cp, err := Compile(local, mgr, makePlan(tc.foreign), QueryOptions{
				NullSemantics: NullSemanticsSQL,
				Workers:       tc.workers,
				OmitRowID:     true,
			})
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			b.ResetTimer()
			var docsRead, pruned int64
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatal(err)
				}
				if len(res.Rows) != 4 {
					b.Fatalf("got %d rows, want 4", len(res.Rows))
				}
				docsRead = res.Stats.PrimaryDocsRead
				pruned = res.Stats.PartsPruned
			}
			b.ReportMetric(float64(docsRead), "primary_docs/op")
			b.ReportMetric(float64(pruned), "parts_pruned/op")
		})
	}
}
