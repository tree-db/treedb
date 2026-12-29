package query_test

import (
	"context"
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
