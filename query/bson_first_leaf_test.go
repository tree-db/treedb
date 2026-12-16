package query_test

import (
	"bytes"
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

func TestBSONFirstLeafSQLAfterReopen(t *testing.T) {
	ctx := context.Background()
	raw, err := bson.Marshal(bson.D{
		{Key: "id", Value: int32(1)},
		{Key: "id", Value: int32(2)},
		{Key: "bucket", Value: int32(3)},
		{Key: "payload", Value: bson.Binary{Data: []byte{4}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bson.Raw(raw).Validate(); err != nil {
		t.Fatalf("test BSON is not structurally valid: %v", err)
	}

	for _, name := range []string{"indexed", "unindexed"} {
		t.Run(name, func(t *testing.T) {
			// Use separate databases so each subtest starts with a new catalog.
			opts := backenddb.Options{Dir: t.TempDir()}
			db, err := backenddb.Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			mgr := collections.NewCollectionManager(db)
			t.Cleanup(func() {
				_ = mgr.Close()
				if db != nil {
					_ = db.Close()
				}
			})
			meta := &collections.CollectionMeta{
				Name: name, Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			}
			if name == "indexed" {
				meta.Indexes = []collections.IndexDefinition{{Name: "by_id", Field: "id", ValueType: collections.IndexValueInt64}}
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatal(err)
			}
			col, err := mgr.OpenCollection(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := col.Insert([]byte("doc"), raw); err != nil {
				t.Fatal(err)
			}
			if err := col.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			db, err = backenddb.Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			mgr = collections.NewCollectionManager(db)
			col, err = mgr.OpenCollection(name)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []int64{1, 2} {
				want := 0
				if id == 1 {
					want = 1
				}
				if name == "indexed" {
					matches, err := col.FindByIndexValue("by_id", id)
					if err != nil || len(matches) != want {
						t.Fatalf("index lookup %d got %q, %v, want %d matches", id, matches, err, want)
					}
				}
				plan, err := query.Compile(col, mgr, query.QueryPlan{
					CollectionName: name,
					Filter:         query.Eq(query.Field("id"), query.Lit(query.Int64Value(id))),
					PostProject: []query.NamedExpr{
						{Name: "id", Expr: query.Field("id")},
						{Name: "bucket", Expr: query.Field("bucket")},
						{Name: "payload", Expr: query.Field("payload")},
					},
				}, query.QueryOptions{Workers: 1, NullSemantics: query.NullSemanticsSQL})
				if err != nil {
					t.Fatal(err)
				}
				result, err := plan.Execute(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if name == "unindexed" && result.Explain.Route != query.RouteParallelProjectedScan {
					t.Errorf("unindexed route = %s, want parallel projected scan", result.Explain.Route)
				}
				if len(result.Rows) != want {
					t.Errorf("SQL id = %d on %s got %d rows, want %d", id, result.Explain.Route, len(result.Rows), want)
				} else if want == 1 {
					values := result.Rows[0].Values
					if len(values) != 3 || values[0].I64 != 1 || values[1].I64 != 3 || !bytes.Equal(values[2].Bytes, []byte{4}) {
						t.Errorf("SQL projection = %+v, want id=1, bucket=3 and payload=[4]", values)
					}
				}
			}
		})
	}
}
