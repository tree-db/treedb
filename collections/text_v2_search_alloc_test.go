package collections

import (
	"context"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
)

// TestTextV2SearchDocMapPoolAliasSafetyAcrossEvictions verifies that recycling
// docmap blocks (including their idArena backing buffers) when scanning across
// more than maxBlocks (4) docmap blocks never corrupts DocumentID slices
// returned by minDocumentIDInRange or minDocumentIDInAllowedRange.
func TestTextV2SearchDocMapPoolAliasSafetyAcrossEvictions(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docmap_alias"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docmap_alias")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// 1,280 docs = 10 docmap blocks (128 docs/block), exceeding maxBlocks=4.
	// Place the lexicographically smallest ID in block 1 so later block
	// evictions/recycles would overwrite it if minDocumentIDInRange aliased
	// block.idArena.
	const numDocs = 1280
	ids := make([][]byte, numDocs)
	docs := make([][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		if i == 0 {
			ids[i] = []byte("0000-smallest-doc-id")
		} else {
			ids[i] = []byte(fmt.Sprintf("zzzz-doc-%06d-padding-to-overwrite-arena", i))
		}
		docs[i] = []byte(fmt.Sprintf(`{"body":"alpha term%03d"}`, i%50))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{
		Name:           "fts",
		Version:        TextIndexVersionV2,
		Fields:         []TextIndexField{{Field: "body", Weight: 1}},
		Analyzer:       TextAnalyzerSimple,
		StorePositions: true,
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	read, err := col.nativeJSON.Capture("docmap_alias")
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	defer func() { _ = read.Close() }()

	catalog, err := newNativeTextCatalog(read, func(uint64) error { return nil })
	if err != nil {
		t.Fatalf("newNativeTextCatalog: %v", err)
	}
	searchCtx := textV2SearchContext{
		docMapRootName: collectionTextV2DocMapRootName(read.meta.Name, def.Name),
		status: textV2IndexStatusValue{
			NextOrdinal:      numDocs + 1,
			DocMapGeneration: 1 << 30,
		},
	}

	cache := textV2SearchBlockCache{maxBlocks: 4}
	minID, hasLive, complete, err := cache.minDocumentIDInRange(read.capture.Snapshot(), catalog, &searchCtx, 1, numDocs)
	if err != nil {
		t.Fatalf("minDocumentIDInRange: %v", err)
	}
	if !hasLive || !complete {
		t.Fatalf("minDocumentIDInRange hasLive=%v complete=%v want true,true", hasLive, complete)
	}
	if string(minID) != "0000-smallest-doc-id" {
		t.Fatalf("minDocumentIDInRange=%q want %q (possible idArena aliasing corruption)", string(minID), "0000-smallest-doc-id")
	}

	allow := &textV2SearchOrdinalAllowSet{
		sorted:   make([]uint64, 0, numDocs),
		ordinals: make(map[uint64]textV2SearchForwardIdentity, numDocs),
	}
	for ord := uint64(1); ord <= numDocs; ord++ {
		allow.sorted = append(allow.sorted, ord)
		allow.ordinals[ord] = textV2SearchForwardIdentity{}
	}
	cache2 := textV2SearchBlockCache{maxBlocks: 4}
	minIdent, hasLive, complete, err := cache2.minDocumentIDInAllowedRange(read.capture.Snapshot(), catalog, &searchCtx, allow, 1, numDocs)
	if err != nil {
		t.Fatalf("minDocumentIDInAllowedRange: %v", err)
	}
	if !hasLive || !complete {
		t.Fatalf("minDocumentIDInAllowedRange hasLive=%v complete=%v want true,true", hasLive, complete)
	}
	if string(minIdent.inverse) != "0000-smallest-doc-id" {
		t.Fatalf("minDocumentIDInAllowedRange=%q want %q", string(minIdent.inverse), "0000-smallest-doc-id")
	}

	// Verify end-to-end SearchText returns top-10 with intact DocumentIDs.
	resp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName:  "fts",
		Query:      "alpha",
		TopK:       10,
		ResultMode: TextSearchResultModeScoreOnly,
	})
	if err != nil {
		t.Fatalf("SearchTextContext: %v", err)
	}
	if len(resp.Results) != 10 {
		t.Fatalf("SearchTextContext len=%d want 10", len(resp.Results))
	}
	for i, r := range resp.Results {
		if !strings.HasPrefix(string(r.DocumentID), "0000-") && !strings.HasPrefix(string(r.DocumentID), "zzzz-") {
			t.Fatalf("result[%d] corrupted DocumentID=%q", i, string(r.DocumentID))
		}
	}
}

func BenchmarkTextV2SearchMatchAlloc(b *testing.B) {
	dir := b.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "match_alloc"}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("match_alloc")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const numDocs = 2000
	ids := make([][]byte, numDocs)
	docs := make([][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"common alpha term%03d term%03d"}`, i%40, (i*7)%100))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{
		Name:           "fts",
		Version:        TextIndexVersionV2,
		Fields:         []TextIndexField{{Field: "body", Weight: 1}},
		Analyzer:       TextAnalyzerSimple,
		StorePositions: true,
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		b.Fatalf("CreateTextIndex: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
			IndexName:  "fts",
			Query:      "common alpha",
			Operator:   TextSearchOperatorOR,
			TopK:       10,
			ResultMode: TextSearchResultModeScoreOnly,
		})
		if err != nil || len(resp.Results) != 10 {
			b.Fatalf("SearchTextContext: err=%v len=%d", err, len(resp.Results))
		}
	}
}
