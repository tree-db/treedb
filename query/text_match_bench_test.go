package query_test

import (
	"context"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func seedQueryMatchArticles(tb testing.TB, docCount int) (*treedb.DB, *collections.CollectionManager) {
	tb.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	tb.Cleanup(func() { _ = owner.Close() })
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	tb.Cleanup(func() { _ = mgr.Close() })

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "articles",
		TextIndexes: []collections.TextIndexDefinition{{
			Name:           "fts",
			Version:        collections.TextIndexVersionV2,
			Fields:         []collections.TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:       collections.TextAnalyzerSimple,
			StorePositions: true,
		}},
	}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("articles")
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}
	const batchSize = 250
	for start := 0; start < docCount; start += batchSize {
		end := start + batchSize
		if end > docCount {
			end = docCount
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("doc-%06d", i)
			body := "the storage engine for modern data"
			if i%3 == 0 {
				body = "the the storage engine for fast modern data"
			}
			doc := fmt.Sprintf(`{"title":"article %d the","body":"%s"}`, i, body)
			ids = append(ids, []byte(id))
			docs = append(docs, []byte(doc))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch: %v", err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		tb.Fatalf("Checkpoint: %v", err)
	}
	return owner, mgr
}

func TestQueryMatch_HighFrequencyExceed1024Docs(t *testing.T) {
	_, mgr := seedQueryMatchArticles(t, 2500)
	col, err := mgr.OpenCollection("articles")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	cp, err := query.Compile(col, nil, query.QueryPlan{
		TextSearch: &query.TextSearchSpec{
			IndexName: "fts",
			Query:     "the",
			Operator:  collections.TextSearchOperatorAND,
			TopK:      10,
		},
		Limit: 10,
	}, query.QueryOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Rows) != 10 {
		t.Fatalf("got %d rows, want 10", len(res.Rows))
	}
}

func BenchmarkSQLMatch_10kDocs(b *testing.B) {
	_, mgr := seedQueryMatchArticles(b, 10000)
	col, err := mgr.OpenCollection("articles")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	cp, err := query.Compile(col, nil, query.QueryPlan{
		TextSearch: &query.TextSearchSpec{
			IndexName: "fts",
			Query:     "the engine",
			Operator:  collections.TextSearchOperatorOR,
			TopK:      10,
		},
		Limit: 10,
	}, query.QueryOptions{})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(context.Background())
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows, want 10", len(res.Rows))
		}
	}
}
