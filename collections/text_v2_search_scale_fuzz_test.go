package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/memtable"
)

func seedHighFreqTextV2Collection(tb testing.TB, docCount int, native bool) (*treedb.DB, *CollectionManager, *Collection) {
	tb.Helper()
	dir := tb.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	var (
		owner *treedb.DB
		mgr   *CollectionManager
	)
	if native {
		var err error
		owner, err = treedb.Open(opts)
		if err != nil {
			tb.Fatalf("treedb.Open: %v", err)
		}
		tb.Cleanup(func() { _ = owner.Close() })
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			tb.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr = NewCollectionManager(backend)
	} else {
		backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		tb.Cleanup(func() { _ = closeBackend() })
		mgr = NewCollectionManager(backend)
	}
	tb.Cleanup(func() { _ = mgr.Close() })

	meta := &CollectionMeta{
		Name: "articles",
		TextIndexes: []TextIndexDefinition{{
			Name:           "fts",
			Version:        TextIndexVersionV2,
			Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:       TextAnalyzerSimple,
			StorePositions: true,
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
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
			extra := ""
			if i%5 == 0 {
				extra = " quantum computing"
			}
			if i%50 == 0 {
				extra += " rarebeacon"
			}
			// Vary TF and length across ordinals so Block-Max visits many blocks.
			repeats := 1 + (i % 4)
			body := strings.Repeat("the ", repeats) + "fast engine for modern data"
			if i%2 == 0 {
				body = strings.Repeat("the ", repeats) + "storage engine for modern data"
			}
			doc := fmt.Sprintf(`{"title":"article %d the%s","body":"%s"}`, i, extra, body)
			ids = append(ids, []byte(id))
			docs = append(docs, []byte(doc))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}
	if owner != nil {
		if err := owner.Checkpoint(); err != nil {
			tb.Fatalf("Checkpoint: %v", err)
		}
	}
	return owner, mgr, col
}

func TestSearchTextV2_HighFrequencyTermsExceed1024Docs(t *testing.T) {
	_, _, col := seedHighFreqTextV2Collection(t, 2500, true)

	cases := []struct {
		name string
		opts TextSearchOptions
	}{
		{
			name: "1_term_or",
			opts: TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorOR, TopK: 10},
		},
		{
			name: "1_term_and",
			opts: TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorAND, TopK: 10},
		},
		{
			name: "2_term_or",
			opts: TextSearchOptions{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorOR, TopK: 10},
		},
		{
			name: "2_term_and",
			opts: TextSearchOptions{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorAND, TopK: 10},
		},
		{
			name: "2_term_phrase",
			opts: TextSearchOptions{IndexName: "fts", Phrase: &TextSearchPhraseQuery{Query: "storage engine"}, TopK: 10},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := col.SearchTextContext(context.Background(), tc.opts)
			if err != nil {
				t.Fatalf("SearchTextContext(%s): %v", tc.name, err)
			}
			if len(resp.Results) != 10 {
				t.Fatalf("SearchTextContext(%s): got %d results, want 10", tc.name, len(resp.Results))
			}
			// Verify parity with exact brute-force oracle (with explicit high limits).
			oracleOpts := tc.opts
			oracleOpts.textV2DisableBlockMax = true
			oracleOpts.CandidateLimit = 10000
			oracleOpts.MaxPostingsScanned = 100000
			oracle, err := col.SearchTextContext(context.Background(), oracleOpts)
			if err != nil {
				t.Fatalf("oracle(%s): %v", tc.name, err)
			}
			if len(oracle.Results) != len(resp.Results) {
				t.Fatalf("oracle len=%d got=%d", len(oracle.Results), len(resp.Results))
			}
			for i := range resp.Results {
				if string(resp.Results[i].DocumentID) != string(oracle.Results[i].DocumentID) {
					t.Fatalf("rank %d docID got=%s want=%s", i, resp.Results[i].DocumentID, oracle.Results[i].DocumentID)
				}
				if math.Abs(resp.Results[i].Score-oracle.Results[i].Score) > 1e-12 {
					t.Fatalf("rank %d score got=%.15f want=%.15f", i, resp.Results[i].Score, oracle.Results[i].Score)
				}
			}
		})
	}
}

func TestSearchTextV2_PhraseExplicitCandidateLimitFailsClosed(t *testing.T) {
	_, _, col := seedHighFreqTextV2Collection(t, 200, true)
	// Explicit CandidateLimit=1 must fail closed when multiple docs match the phrase.
	resp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName:      "fts",
		Phrase:         &TextSearchPhraseQuery{Query: "storage engine"},
		TopK:           10,
		CandidateLimit: 1,
	})
	if !errors.Is(err, ErrTextIndexUnavailable) || !resp.Stats.Truncated {
		t.Fatalf("expected ErrTextIndexUnavailable with Truncated=true for phrase CandidateLimit=1, got err=%v stats=%+v", err, resp.Stats)
	}
	// Explicit CandidateLimit=1 must also fail closed BEFORE scoring/position checks
	// when multiple docs contain both terms in non-matching order (0 phrase matches).
	resp, err = col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName:      "fts",
		Phrase:         &TextSearchPhraseQuery{Query: "engine storage"},
		TopK:           10,
		CandidateLimit: 1,
	})
	if !errors.Is(err, ErrTextIndexUnavailable) || !resp.Stats.Truncated {
		t.Fatalf("expected ErrTextIndexUnavailable with Truncated=true for non-matching phrase order with CandidateLimit=1, got err=%v stats=%+v", err, resp.Stats)
	}
	// Unset CandidateLimit=0 must succeed unbounded.
	resp, err = col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName: "fts",
		Phrase:    &TextSearchPhraseQuery{Query: "storage engine"},
		TopK:      10,
	})
	if err != nil || len(resp.Results) != 10 {
		t.Fatalf("expected 10 results with unset CandidateLimit, got len=%d err=%v", len(resp.Results), err)
	}
}

func TestSearchTextV2_OversizedTopKSingleTermANDNonNative(t *testing.T) {
	_, _, col := seedHighFreqTextV2Collection(t, 10, false)
	resp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName: "fts",
		Query:     "the",
		Operator:  TextSearchOperatorAND,
		TopK:      math.MaxInt,
	})
	if err != nil {
		t.Fatalf("oversized TopK single-term AND failed: %v", err)
	}
	if len(resp.Results) != 10 {
		t.Fatalf("got %d results, want 10", len(resp.Results))
	}
}

type cancelAfterNContext struct {
	context.Context
	remaining int
}

func (c *cancelAfterNContext) Err() error {
	if c.remaining <= 0 {
		return context.Canceled
	}
	c.remaining--
	return nil
}

func TestSearchTextContext_CancellationNonRLS(t *testing.T) {
	_, _, col := seedHighFreqTextV2Collection(t, 200, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, disableBlockMax := range []bool{false, true} {
		_, err := col.SearchTextContext(ctx, TextSearchOptions{
			IndexName:             "fts",
			Query:                 "the engine",
			TopK:                  10,
			textV2DisableBlockMax: disableBlockMax,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("disableBlockMax=%v: expected context.Canceled, got %v", disableBlockMax, err)
		}
		if errors.Is(err, ErrTextIndexUnavailable) {
			t.Fatalf("disableBlockMax=%v: canceled context must not be wrapped as ErrTextIndexUnavailable: %v", disableBlockMax, err)
		}
	}

	// Deterministic mid-scan cancellation across OR, AND, phrase, and exact-fallback paths.
	// Use a 1,000-doc corpus and cancel after 6 Err() checks so cancellation fires
	// AFTER posting scan progress (TextPostingsScanned > 0).
	_, _, bigCol := seedHighFreqTextV2Collection(t, 1000, true)
	midQueries := []TextSearchOptions{
		{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorOR, TopK: 10},
		{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorAND, TopK: 10},
		{IndexName: "fts", Phrase: &TextSearchPhraseQuery{Query: "storage engine"}, TopK: 10},
		{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorOR, TopK: 10, textV2DisableBlockMax: true},
	}
	for i, q := range midQueries {
		midCtx := &cancelAfterNContext{Context: context.Background(), remaining: 8}
		resp, err := bigCol.SearchTextContext(midCtx, q)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-scan[%d]: expected context.Canceled, got %v", i, err)
		}
		if resp.Stats.TextPostingsScanned == 0 {
			t.Fatalf("mid-scan[%d]: canceled before scanning any postings (TextPostingsScanned=0)", i)
		}
		if errors.Is(err, ErrTextIndexUnavailable) || resp.Stats.FailClosedReason != "" {
			t.Fatalf("mid-scan[%d]: cancellation wrapped as unavailable/corrupt: err=%v reason=%q", i, err, resp.Stats.FailClosedReason)
		}
	}

	// Verify unset-limit exact fallback reports finite effective limits in Stats and Explain.
	fbResp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName:             "fts",
		Query:                 "the engine",
		Operator:              TextSearchOperatorOR,
		TopK:                  10,
		Explain:               true,
		textV2DisableBlockMax: true,
	})
	if err != nil {
		t.Fatalf("exact fallback explain: %v", err)
	}
	if fbResp.Stats.TextCandidatesRequested == 0 || fbResp.Explain == nil || fbResp.Explain.CandidateLimit == 0 || fbResp.Explain.MaxPostingsScanned == 0 {
		t.Fatalf("exact fallback did not report finite effective limits: stats=%+v explain=%+v", fbResp.Stats, fbResp.Explain)
	}
}

func TestNativeTextSearch_MultiTermCOWAdmissionBounded(t *testing.T) {
	const maxAllowedPeakBytes = uint64(1536 << 10) // 1.5 MiB
	_, _, col := seedHighFreqTextV2Collection(t, 3000, true)

	queries := []TextSearchOptions{
		{IndexName: "fts", Query: "the", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorAND, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		{IndexName: "fts", Phrase: &TextSearchPhraseQuery{Query: "storage engine"}, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
	}

	for _, q := range queries {
		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		var peak uint64
		admit := func(n uint64) error {
			peak += n
			return nil
		}
		catalog, err := newNativeTextCatalog(read, admit)
		if err != nil {
			_ = read.Close()
			t.Fatalf("newNativeTextCatalog: %v", err)
		}
		resp, err := col.searchNativeTextAtCatalog(q, textSearchResultScoreOnly, read, TextSearchResponse{}, catalog)
		_ = read.Close()
		if err != nil {
			t.Fatalf("searchNativeTextAtCatalog(%+v): %v", q, err)
		}
		if len(resp.Results) != 10 {
			t.Fatalf("query %+v got %d results want 10", q, len(resp.Results))
		}
		if peak > maxAllowedPeakBytes {
			t.Fatalf("query %q (phrase=%v op=%s) peak COW admission=%d bytes (> %d bytes / 1.5 MiB)", q.Query, q.Phrase != nil, q.Operator, peak, maxAllowedPeakBytes)
		}
	}

	// Verify 8 concurrent workers execute cleanly without COW capacity errors.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			q := queries[id%len(queries)]
			for iter := 0; iter < 4; iter++ {
				resp, err := col.SearchTextContext(context.Background(), q)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d: %w", id, iter, err)
					return
				}
				if len(resp.Results) != 10 {
					errCh <- fmt.Errorf("worker %d iter %d got %d results", id, iter, len(resp.Results))
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify admitTopCandidateID reserves both live copies (top.candidates + response.Results).
	var admitted uint64
	cat := nativeTextCatalog{
		admit:            func(n uint64) error { admitted += n; return nil },
		servingStreaming: true,
		servingTopK:      16,
	}
	const longIDLen = 4096
	if err := cat.admitTopCandidateID(longIDLen); err != nil {
		t.Fatalf("admitTopCandidateID: %v", err)
	}
	wantTwoCohorts := uint64(2) * 16 * memtable.COWAllocationCharge(longIDLen)
	if admitted < wantTwoCohorts {
		t.Fatalf("admitTopCandidateID admitted=%d want>=%d (2*TopK cohorts)", admitted, wantTwoCohorts)
	}

	// Verify normBlockMins cache strictly honors maxBlocks=4 across sparse/incomplete insertions.
	cache := textV2SearchBlockCache{maxBlocks: 4}
	for i := uint64(0); i < 10; i++ {
		cache.putNormBlockMinSummary(i*uint64(textV2DefaultNormBlockSize)+1, textV2NormBlockMinSummary{hasLive: true, complete: i%2 == 0})
	}
	if len(cache.normBlockMins) != 4 {
		t.Fatalf("normBlockMins len=%d want 4", len(cache.normBlockMins))
	}
}

func FuzzTextV2BlockMaxMatchesExactOracle(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8}, uint8(0))
	f.Add([]byte{9, 10, 11, 12, 13, 14, 15, 16}, uint8(1))
	f.Add([]byte{0, 1, 0, 2, 0, 3, 4, 5}, uint8(2))

	f.Fuzz(func(t *testing.T, seed []byte, mode uint8) {
		if len(seed) < 4 {
			return
		}
		dir := t.TempDir()
		opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatal(err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()

		meta := &CollectionMeta{
			Name: "fuzz_wand",
			TextIndexes: []TextIndexDefinition{{
				Name:           "fts",
				Version:        TextIndexVersionV2,
				Fields:         []TextIndexField{{Field: "title", Weight: 2.5}, {Field: "body", Weight: 1.0}},
				Analyzer:       TextAnalyzerSimple,
				StorePositions: true,
			}},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatal(err)
		}
		col, err := mgr.OpenCollection("fuzz_wand")
		if err != nil {
			t.Fatal(err)
		}

		vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
		docCount := 40 + int(seed[0]%60)
		ids := make([][]byte, 0, docCount)
		docs := make([][]byte, 0, docCount)
		for i := 0; i < docCount; i++ {
			b := seed[i%len(seed)]
			w1 := vocab[int(b+byte(i))%len(vocab)]
			w2 := vocab[int(b>>1+byte(i*3))%len(vocab)]
			w3 := vocab[int(b>>2+byte(i*5))%len(vocab)]
			ids = append(ids, []byte(fmt.Sprintf("d%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"title":"%s %s","body":"%s %s %s"}`, w1, w2, w1, w2, w3)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatal(err)
		}
		// Apply a couple of updates/deletes to exercise generations & tombstones.
		if docCount > 5 {
			_ = col.Delete(ids[2])
			_, _, _ = col.Update(ids[3], func([]byte) ([]byte, bool, error) {
				return []byte(`{"title":"alpha beta","body":"gamma delta alpha"}`), true, nil
			})
		}

		topK := 1 + int(seed[1]%15)
		resultModes := []TextSearchResultMode{TextSearchResultModeScoreOnly, TextSearchResultModeCompact, TextSearchResultModeDetailed}
		rm := resultModes[int(mode)%len(resultModes)]

		t1 := vocab[int(seed[2])%len(vocab)]
		t2 := vocab[int(seed[3])%len(vocab)]
		var searchOpts TextSearchOptions
		switch (mode >> 2) % 5 {
		case 0:
			searchOpts = TextSearchOptions{IndexName: "fts", Query: t1, Operator: TextSearchOperatorOR, TopK: topK, ResultMode: rm}
		case 1:
			searchOpts = TextSearchOptions{IndexName: "fts", Query: t1, Operator: TextSearchOperatorAND, TopK: topK, ResultMode: rm}
		case 2:
			searchOpts = TextSearchOptions{IndexName: "fts", Query: t1 + " " + t2, Operator: TextSearchOperatorOR, TopK: topK, ResultMode: rm}
		case 3:
			searchOpts = TextSearchOptions{IndexName: "fts", Query: t1 + " " + t2, Operator: TextSearchOperatorAND, TopK: topK, ResultMode: rm}
		case 4:
			searchOpts = TextSearchOptions{IndexName: "fts", Phrase: &TextSearchPhraseQuery{Query: t1 + " " + t2, Slop: int(mode & 1)}, TopK: topK, ResultMode: rm}
		}

		got, err := col.SearchTextContext(context.Background(), searchOpts)
		if err != nil {
			t.Fatalf("BlockMax search(%+v): %v", searchOpts, err)
		}
		oracleOpts := searchOpts
		oracleOpts.textV2DisableBlockMax = true
		oracleOpts.CandidateLimit = 10000
		oracleOpts.MaxPostingsScanned = 100000
		want, err := col.SearchTextContext(context.Background(), oracleOpts)
		if err != nil {
			t.Fatalf("Oracle search(%+v): %v", oracleOpts, err)
		}
		if len(got.Results) != len(want.Results) {
			t.Fatalf("len got=%d want=%d (opts=%+v)", len(got.Results), len(want.Results), searchOpts)
		}
		for i := range got.Results {
			if string(got.Results[i].DocumentID) != string(want.Results[i].DocumentID) {
				t.Fatalf("rank %d docID got=%s want=%s (scores %.12f vs %.12f)", i, got.Results[i].DocumentID, want.Results[i].DocumentID, got.Results[i].Score, want.Results[i].Score)
			}
			if math.Abs(got.Results[i].Score-want.Results[i].Score) > 1e-12 {
				t.Fatalf("rank %d score got=%.15f want=%.15f", i, got.Results[i].Score, want.Results[i].Score)
			}
			if !reflect.DeepEqual(got.Results[i].TextMatches, want.Results[i].TextMatches) {
				t.Fatalf("rank %d TextMatches got=%+v want=%+v", i, got.Results[i].TextMatches, want.Results[i].TextMatches)
			}
		}
	})
}

func BenchmarkTextV2Search_10kDocs_1To5Terms(b *testing.B) {
	_, _, col := seedHighFreqTextV2Collection(b, 10000, true)
	queries := []struct {
		name string
		opts TextSearchOptions
	}{
		{"1term_common_OR", TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
		{"1term_common_AND", TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorAND, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
		{"2term_OR", TextSearchOptions{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
		{"2term_AND", TextSearchOptions{IndexName: "fts", Query: "the engine", Operator: TextSearchOperatorAND, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
		{"3term_OR", TextSearchOptions{IndexName: "fts", Query: "the engine quantum", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
		{"2term_phrase", TextSearchOptions{IndexName: "fts", Phrase: &TextSearchPhraseQuery{Query: "storage engine"}, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
		{"1term_rare", TextSearchOptions{IndexName: "fts", Query: "rarebeacon", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly}},
	}
	for _, tc := range queries {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, err := col.SearchTextContext(context.Background(), tc.opts)
				if err != nil {
					b.Fatalf("%s: %v", tc.name, err)
				}
				if len(resp.Results) == 0 && !strings.Contains(tc.name, "empty") {
					b.Fatalf("%s: expected results", tc.name)
				}
			}
		})
	}
}

func TestTextV2PointerBackedPostingBlocksReleaseScannerStorage(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = 1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := &CollectionMeta{
		Name: "ptr_articles",
		TextIndexes: []TextIndexDefinition{{
			Name:           "fts",
			Version:        TextIndexVersionV2,
			Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:       TextAnalyzerSimple,
			StorePositions: true,
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("ptr_articles")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// 600 docs -> 5 consecutive pointer-backed posting blocks (128 postings/block).
	// High-TF short docs in block 0 and block 4; low-TF padded docs in blocks 1..3
	// so Block-Max decodes block 0, skips intermediate blocks, and decodes block 4.
	const docCount = 600
	filler := strings.Repeat("filler ", 80)
	ids := make([][]byte, 0, docCount)
	docs := make([][]byte, 0, docCount)
	for i := 0; i < docCount; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		var title, body string
		if i < 20 || i >= 560 {
			title = "alpha beta alpha beta alpha beta"
			body = "alpha beta alpha beta alpha beta"
		} else {
			title = "misc"
			body = filler + "alpha beta " + filler
		}
		ids = append(ids, []byte(id))
		docs = append(docs, []byte(fmt.Sprintf(`{"title":%q,"body":%q}`, title, body)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Direct state-machine assertion: decoding block 0 then advancing to block 1
	// must clear scannerStorage so the previous pointer-backed block is not retained.
	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	t.Cleanup(func() { _ = read.Close() })
	catalog, err := newNativeTextCatalog(read, func(uint64) error { return nil })
	if err != nil {
		t.Fatalf("newNativeTextCatalog: %v", err)
	}
	idx, ok := findTextIndex(catalog.meta.TextIndexes, "fts")
	if !ok {
		t.Fatalf("missing fts index")
	}
	snap := read.capture.Snapshot()
	searchCtx, err := newTextV2SearchContext(snap, catalog, idx, []string{"alpha"})
	if err != nil {
		t.Fatalf("newTextV2SearchContext: %v", err)
	}
	state, err := newTextV2ANDBlockMaxTermState(snap, catalog, searchCtx, "alpha", 2)
	if err != nil {
		t.Fatalf("newTextV2ANDBlockMaxTermState: %v", err)
	}
	t.Cleanup(func() { _ = state.close() })
	var decodeStats TextSearchStats
	if _, err := state.ensureDecoded(searchCtx, 2, 0, nil, &decodeStats); err != nil {
		t.Fatalf("ensureDecoded(block 0): %v", err)
	}
	if state.scanner == nil || len(state.scannerStorage.cur.buf) == 0 {
		t.Fatalf("expected decoded block 0 to populate scannerStorage.cur.buf")
	}
	if err := state.advanceBlock(searchCtx, 2); err != nil {
		t.Fatalf("advanceBlock(0 -> 1): %v", err)
	}
	if state.exhausted || !state.hasBlock {
		t.Fatalf("expected block 1 to be loaded")
	}
	if state.scanner != nil {
		t.Fatalf("expected scanner=nil after advanceBlock")
	}
	if state.scannerStorage.cur.buf != nil || state.scannerStorage.block.Summary.MinDocumentID != nil || state.scannerStorage.block.Summary.MaxFieldTermFrequencies != nil {
		t.Fatalf("expected scannerStorage buffers cleared after advanceBlock, got cur=%d minDocID=%d maxTF=%d",
			len(state.scannerStorage.cur.buf),
			len(state.scannerStorage.block.Summary.MinDocumentID),
			len(state.scannerStorage.block.Summary.MaxFieldTermFrequencies),
		)
	}

	// End-to-end pointer-backed OR, AND, and phrase searches with skipped blocks
	// between decoded blocks must match oracle and stay under 1.5 MiB COW admission.
	const maxServingBytes = uint64(1536 << 10) // 1.5 MiB
	cases := []struct {
		name string
		opts TextSearchOptions
	}{
		{
			name: "multi_term_or",
			opts: TextSearchOptions{IndexName: "fts", Query: "alpha beta", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "multi_term_and",
			opts: TextSearchOptions{IndexName: "fts", Query: "alpha beta", Operator: TextSearchOperatorAND, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "multi_term_phrase",
			opts: TextSearchOptions{IndexName: "fts", Phrase: &TextSearchPhraseQuery{Query: "alpha beta"}, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qRead, err := col.nativeJSON.Capture(col.name)
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}
			var peak uint64
			admit := func(n uint64) error {
				peak += n
				return nil
			}
			qCatalog, err := newNativeTextCatalog(qRead, admit)
			if err != nil {
				_ = qRead.Close()
				t.Fatalf("newNativeTextCatalog: %v", err)
			}
			got, err := col.searchNativeTextAtCatalog(tc.opts, textSearchResultScoreOnly, qRead, TextSearchResponse{}, qCatalog)
			_ = qRead.Close()
			if err != nil {
				t.Fatalf("searchNativeTextAtCatalog: %v", err)
			}
			if got.Stats.TextPostingBlocksSkipped == 0 {
				t.Fatalf("expected skipped posting blocks between decoded blocks, got stats=%+v", got.Stats)
			}
			if peak > maxServingBytes {
				t.Fatalf("peak COW admission %d > %d", peak, maxServingBytes)
			}

			oracleOpts := tc.opts
			oracleOpts.textV2DisableBlockMax = true
			oracleOpts.CandidateLimit = 10000
			oracleOpts.MaxPostingsScanned = 100000
			want, err := col.SearchTextContext(context.Background(), oracleOpts)
			if err != nil {
				t.Fatalf("oracle SearchTextContext: %v", err)
			}
			if len(got.Results) != len(want.Results) {
				t.Fatalf("len got=%d want=%d", len(got.Results), len(want.Results))
			}
			for i := range got.Results {
				if string(got.Results[i].DocumentID) != string(want.Results[i].DocumentID) {
					t.Fatalf("rank %d docID got=%s want=%s", i, got.Results[i].DocumentID, want.Results[i].DocumentID)
				}
			}
		})
	}
}
