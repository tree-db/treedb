package query_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func bsonInt64Fixture(t *testing.T, indexed bool, docs ...[]byte) (*collections.CollectionManager, *collections.Collection) {
	t.Helper()
	mgr, closeDB := openTestManager(t)
	t.Cleanup(closeDB)
	meta := &collections.CollectionMeta{Name: "docs", Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}}
	if indexed {
		meta.Indexes = []collections.IndexDefinition{{Name: "id_idx", Field: "id", ValueType: collections.IndexValueInt64, Unique: true}}
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range docs {
		if _, err := col.Insert([]byte{byte('a' + i)}, doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatal(err)
	}
	return mgr, col
}

func bsonInt64Doc(t *testing.T, id int64, bucket any, dup bool) []byte {
	t.Helper()
	return bsonInt64WithPayload(t, id, bucket, dup, bytes.Repeat([]byte{0, byte(id), 0xff, 1}, 32))
}

func bsonInt64WithPayload(t *testing.T, id int64, bucket any, dup bool, payload []byte) []byte {
	t.Helper()
	d := bson.D{{Key: "id", Value: id}}
	if dup {
		d = append(d, bson.E{Key: "id", Value: id + 1})
	}
	d = append(d, bson.E{Key: "bucket", Value: bucket}, bson.E{Key: "payload", Value: payload})
	raw, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func bsonInt64Candidates() collections.IndexedRowQueryRequest {
	return collections.IndexedRowQueryRequest{
		Predicates:    []collections.IndexedScalarPredicate{{IndexName: "id_idx", Op: collections.IndexedPredicateEq, Value: int64(1)}},
		ProjectFields: []string{"id", "bucket", "payload"},
	}
}

func TestBSONInt64ProjectionParity(t *testing.T) {
	decimal, err := bson.ParseDecimal128("1.5")
	if err != nil {
		t.Fatal(err)
	}
	good := bsonInt64Doc(t, 1, int64(3), false)
	for _, tc := range []struct {
		name    string
		docs    [][]byte
		wantErr error
	}{
		{"SkippedError", [][]byte{good, bsonInt64Doc(t, 2, decimal, false)}, query.ErrUnsupportedPlan},
		{"ScanBudget", [][]byte{good, bsonInt64Doc(t, 2, int64(4), false)}, query.ErrScanLimitExceeded},
		{"FirstOccurrence", [][]byte{bsonInt64Doc(t, 1, int64(3), true)}, nil},
	} {
		for _, indexed := range []bool{false, true} {
			name := "Scan"
			if indexed {
				name = "Indexed"
			}
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				mgr, col := bsonInt64Fixture(t, indexed, tc.docs...)
				opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL, Workers: 1}
				if tc.wantErr == query.ErrScanLimitExceeded {
					opts.MaxScanDocs = 1
				}
				fields := []query.NamedExpr{{Name: "id", Expr: query.Field("id")}, {Name: "bucket", Expr: query.Field("bucket")}}
				if tc.wantErr == nil {
					fields = append(fields, query.NamedExpr{Name: "payload", Expr: query.Field("payload")})
				}
				cp, err := query.Compile(col, mgr, query.QueryPlan{CollectionName: "docs", Filter: query.Eq(query.Field("id"), query.Lit(query.Int64Value(1))), PostProject: fields}, opts)
				if err != nil {
					t.Fatal(err)
				}
				res, err := cp.Execute(t.Context())
				t.Logf("route=%s err=%v", cp.Explain().Route, err)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got %v, want %v", err, tc.wantErr)
				}
				if err == nil && (len(res.Rows) != 1 || len(res.Rows[0].Values) != 3 || res.Rows[0].Values[0].I64 != 1 || res.Rows[0].Values[1].I64 != 3 || !bytes.Equal(res.Rows[0].Values[2].Bytes, bytes.Repeat([]byte{0, 1, 0xff, 1}, 32))) {
					t.Fatalf("first occurrence: %+v", res.Rows)
				}
				if !indexed {
					return
				}
				// Negative control: candidate-only projection ignores both the
				// nonmatching row's conversion error and the collection scan budget.
				candidate, lookupErr := col.QueryRowsWithIndexes(t.Context(), bsonInt64Candidates())
				if lookupErr != nil || len(candidate.Rows) != 1 || len(candidate.Rows[0].Values) != 3 || candidate.Rows[0].Values[0].Int64 != 1 || candidate.Rows[0].Values[1].Int64 != 3 {
					t.Fatalf("candidate: %+v, %v", candidate, lookupErr)
				}
			})
		}
	}
}

func TestBSONInt64CandidateSnapshot(t *testing.T) {
	old := bsonInt64Doc(t, 1, int64(3), false)
	updated := bsonInt64WithPayload(t, 1, int64(4), false, bytes.Repeat([]byte{0xab}, 128))
	mgr, col := bsonInt64Fixture(t, true, old)
	writer, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatal(err)
	}
	open := func() *collections.CollectionReadView {
		v, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = v.Close() })
		return v
	}
	v := open()
	req := bsonInt64Candidates()
	cand, err := v.QueryRowsWithIndexes(t.Context(), req)
	if err != nil || len(cand.Rows) != 1 || len(cand.Rows[0].Values) != 3 || cand.Rows[0].Values[1].Int64 != 3 || string(cand.Rows[0].ID) != "a" {
		t.Fatalf("capture: %+v, %v", cand, err)
	}
	ids := [][]byte{cand.Rows[0].ID}
	check := func(view *collections.CollectionReadView, want []byte) {
		t.Helper()
		r, err := view.FetchDocumentsByID(ids, collections.DocumentFetchOptions{Context: t.Context()})
		if err != nil || len(r.Results) != 1 || r.Results[0].Found != (want != nil) || !bytes.Equal(r.Results[0].Document, want) {
			t.Fatalf("fetch: %+v, %v", r, err)
		}
		if want != nil {
			r.Results[0].Document[0] ^= 0xff
		}
	}
	if _, err := writer.Replace([]byte("a"), updated); err != nil {
		t.Fatal(err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	check(v, old)
	check(open(), updated)
	if err := writer.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	check(v, old)
	check(open(), nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := v.QueryRowsWithIndexes(ctx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel lookup: %v", err)
	}
	if _, err := v.FetchDocumentsByID(ids, collections.DocumentFetchOptions{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel fetch: %v", err)
	}
	check(v, old)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := v.QueryRowsWithIndexes(t.Context(), req); err == nil {
		t.Fatal("closed lookup succeeded")
	}
	if _, err := v.FetchDocumentsByID(ids, collections.DocumentFetchOptions{}); err == nil {
		t.Fatal("closed fetch succeeded")
	}
}
