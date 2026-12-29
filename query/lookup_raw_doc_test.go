package query_test

import (
	"context"
	"errors"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestLookupSpec_RawDocAsVirtualSlotSupportsDottedProjection(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"left_raw_proj", "right_raw_proj"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lCol, _ := mgr.OpenCollection("left_raw_proj")
	rCol, _ := mgr.OpenCollection("right_raw_proj")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"id":1,"raw":{"x":"from_primary"}}`)); err != nil {
		t.Fatalf("insert left: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_r1"), []byte(`{"id":1,"x":"from_foreign_raw"}`)); err != nil {
		t.Fatalf("insert right: %v", err)
	}

	plan := query.QueryPlan{
		CollectionName: "left_raw_proj",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_raw_proj",
			LocalField:        "id",
			ForeignField:      "id",
			As:                "r",
			RawDocAs:          "raw",
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "raw_x", Expr: query.Field("raw.x")},
			{Name: "raw_id", Expr: query.Field("raw._id")},
			{Name: "r_id", Expr: query.Field("r._id")},
		},
	}
	cp, err := query.Compile(lCol, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows=%d want 1", len(res.Rows))
	}
	gotRawX := res.Rows[0].Values[0]
	gotRawID := res.Rows[0].Values[1]
	gotRID := res.Rows[0].Values[2]
	if gotRawX.Kind != query.KindString || gotRawX.AsString() != "from_foreign_raw" {
		t.Fatalf("raw.x = %v, want from_foreign_raw", gotRawX)
	}
	if !gotRawID.IsNullOrMissing() {
		t.Fatalf("raw._id = %v, want NULL/missing (must not leak synthetic storage ID)", gotRawID)
	}
	if gotRID.Kind != query.KindString || gotRID.AsString() != "store_r1" {
		t.Fatalf("r._id = %v, want store_r1", gotRID)
	}
}

func TestLookupSpec_RawDocAsValidationAndIndexedForeignFields(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"left_ff", "right_ff"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lCol, _ := mgr.OpenCollection("left_ff")
	rCol, _ := mgr.OpenCollection("right_ff")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"k":7}`)); err != nil {
		t.Fatalf("insert left: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_r7"), []byte(`{"k":7,"name":"alice","secret":"hidden"}`)); err != nil {
		t.Fatalf("insert right: %v", err)
	}

	// 1. Reject RawDocAs == As.
	sameAliasPlan := query.QueryPlan{
		CollectionName: "left_ff",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_ff",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "r",
			JoinKind:          query.JoinInner,
		},
	}
	if _, err := query.Compile(lCol, mgr, sameAliasPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("Compile(RawDocAs==As) err=%v, want ErrUnsupportedPlan", err)
	}

	// 2. Reject RawDocAs with JoinLeftArray (default JoinKind).
	arrPlan := query.QueryPlan{
		CollectionName: "left_ff",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_ff",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "raw",
			JoinKind:          query.JoinLeftArray,
		},
	}
	if _, err := query.Compile(lCol, mgr, arrPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("Compile(RawDocAs with JoinLeftArray) err=%v, want ErrUnsupportedPlan", err)
	}

	// 3. Preserve ForeignFields on As when RawDocAs is set, both without and with a foreign index.
	projPlan := query.QueryPlan{
		CollectionName: "left_ff",
		Lookup: &query.LookupSpec{
			ForeignCollection: "right_ff",
			LocalField:        "k",
			ForeignField:      "k",
			As:                "r",
			RawDocAs:          "raw",
			ForeignFields:     []string{"name"},
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "r_name", Expr: query.Field("r.name")},
			{Name: "r_secret", Expr: query.Field("r.secret")},
			{Name: "raw_secret", Expr: query.Field("raw.secret")},
			{Name: "raw_id", Expr: query.Field("raw._id")},
		},
	}
	checkPlan := func(label string) {
		t.Helper()
		cp, err := query.Compile(lCol, mgr, projPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("%s Compile: %v", label, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("%s Execute: %v", label, err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("%s rows=%d want 1", label, len(res.Rows))
		}
		v := res.Rows[0].Values
		if v[0].Kind != query.KindString || v[0].AsString() != "alice" {
			t.Fatalf("%s r.name = %v, want alice", label, v[0])
		}
		if !v[1].IsNullOrMissing() {
			t.Fatalf("%s r.secret = %v, want NULL/missing (unrequested ForeignField leaked into As!)", label, v[1])
		}
		if v[2].Kind != query.KindString || v[2].AsString() != "hidden" {
			t.Fatalf("%s raw.secret = %v, want hidden", label, v[2])
		}
		if !v[3].IsNullOrMissing() {
			t.Fatalf("%s raw._id = %v, want NULL/missing", label, v[3])
		}
		if res.Stats.FullDocsMaterialized != 1 {
			t.Fatalf("%s FullDocsMaterialized = %d, want 1", label, res.Stats.FullDocsMaterialized)
		}
	}
	checkPlan("unindexed")
	if _, err := rCol.CreateIndex(collections.IndexDefinition{Name: "idx_k", Field: "k"}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	checkPlan("indexed")
}
