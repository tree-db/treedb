package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/memtable"
)

func seedBenchTextV2Collection(b *testing.B, docCount int) *Collection {
	b.Helper()
	dir := b.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("treedb.Open: %v", err)
	}
	b.Cleanup(func() { _ = owner.Close() })
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	b.Cleanup(func() { _ = mgr.Close() })

	meta := &CollectionMeta{
		Name: "articles_50k",
		TextIndexes: []TextIndexDefinition{{
			Name:           "fts",
			Version:        TextIndexVersionV2,
			Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:       TextAnalyzerSimple,
			StorePositions: true,
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("articles_50k")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const batchSize = 500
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
			if i%3 == 0 {
				extra = " search"
			}
			if i%5 == 0 {
				extra += " quantum computing"
			}
			if i%20 == 0 {
				extra += " distributed"
			}
			repeats := 1 + (i % 5)
			body := strings.Repeat("the ", repeats) + "fast engine for modern data"
			if i%2 == 0 {
				body = strings.Repeat("the ", repeats) + "storage engine for modern data"
			}
			if i%4 == 0 {
				body += " index query latency"
			}
			doc := fmt.Sprintf(`{"title":"article %d the%s","body":"%s"}`, i, extra, body)
			ids = append(ids, []byte(id))
			docs = append(docs, []byte(doc))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}
	return col
}

func TestCollectionsBudget_TextV2TopKMinHeapTieBreakParity(t *testing.T) {
	rng := rand.New(rand.NewSource(1958))
	const totalCandidates = 10000

	type dataset struct {
		name   string
		inputs []textV2SearchTopCandidate
	}
	makeInputs := func(mode string) []textV2SearchTopCandidate {
		perm := rng.Perm(totalCandidates)
		out := make([]textV2SearchTopCandidate, totalCandidates)
		for i := 0; i < totalCandidates; i++ {
			var score float64
			switch mode {
			case "distinct":
				score = rng.Float64() * 1000.0
			case "heavy_ties":
				score = float64(rng.Intn(5)) * 1.5
			case "all_equal":
				score = 42.0
			}
			out[i] = textV2SearchTopCandidate{
				ordinal:    uint64(i + 1),
				generation: 1,
				documentID: []byte(fmt.Sprintf("doc-%06d", perm[i])),
				score:      score,
			}
		}
		return out
	}
	datasets := []dataset{
		{name: "distinct", inputs: makeInputs("distinct")},
		{name: "heavy_ties", inputs: makeInputs("heavy_ties")},
		{name: "all_equal", inputs: makeInputs("all_equal")},
	}

	for _, ds := range datasets {
		for _, k := range []int{1, 10, 100, 5000} {
			oracle := textV2SearchTopK{
				limit:      k,
				useHeap:    false,
				candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(k)),
			}
			heapEager := textV2SearchTopK{
				limit:      k,
				useHeap:    true,
				candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(k)),
			}
			heapDeferred := textV2SearchTopK{
				limit:      k,
				useHeap:    true,
				candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(k)),
			}
			idByOrdinal := make(map[uint64][]byte, len(ds.inputs))
			for _, in := range ds.inputs {
				idByOrdinal[in.ordinal] = in.documentID
			}
			var resolveCount int
			resolveByOrd := func(c *textV2SearchTopCandidate) error {
				resolveCount++
				c.documentID = append([]byte(nil), idByOrdinal[c.ordinal]...)
				c.docIDResolved = true
				return nil
			}
			for _, in := range ds.inputs {
				if oracle.needsDocumentIDForScore(in.score) {
					oracle.addCandidate(in)
				}
				if heapEager.needsDocumentIDForScore(in.score) {
					heapEager.addCandidate(in)
				}
				if heapDeferred.needsDocumentIDForScore(in.score) {
					incoming := textV2SearchTopCandidate{
						ordinal:    in.ordinal,
						generation: in.generation,
						score:      in.score,
					}
					incomingIdent := textV2SearchIdentity{inverse: in.documentID}
					resolver := &textV2TopCandidateResolver{
						incomingOrdinal: in.ordinal,
						incomingDocMap:  incomingIdent,
						hasIncoming:     true,
						custom:          resolveByOrd,
					}
					if _, _, _, err := heapDeferred.addCandidateHeap(incoming, incomingIdent, true, resolver); err != nil {
						t.Fatalf("%s K=%d addCandidateHeap: %v", ds.name, k, err)
					}
				}
				ot, oOK := oracle.threshold()
				ht, hOK := heapEager.threshold()
				dt, dOK := heapDeferred.threshold()
				if oOK != hOK || ot != ht || oOK != dOK || ot != dt {
					t.Fatalf("%s K=%d threshold mismatch: oracle=(%v,%v) eager=(%v,%v) deferred=(%v,%v)",
						ds.name, k, ot, oOK, ht, hOK, dt, dOK)
				}
			}
			if err := heapEager.finalizeSorted(nil, nil, nil, nil); err != nil {
				t.Fatalf("%s K=%d eager finalize: %v", ds.name, k, err)
			}
			for i := range heapDeferred.candidates {
				if !heapDeferred.candidates[i].hasID() {
					if err := resolveByOrd(&heapDeferred.candidates[i]); err != nil {
						t.Fatalf("%s K=%d deferred resolve: %v", ds.name, k, err)
					}
				}
			}
			slices.SortFunc(heapDeferred.candidates, textV2TopCandidateCompare)

			if len(oracle.candidates) != len(heapEager.candidates) || len(oracle.candidates) != len(heapDeferred.candidates) {
				t.Fatalf("%s K=%d len mismatch: oracle=%d eager=%d deferred=%d",
					ds.name, k, len(oracle.candidates), len(heapEager.candidates), len(heapDeferred.candidates))
			}
			for i := range oracle.candidates {
				want := oracle.candidates[i]
				gotE := heapEager.candidates[i]
				gotD := heapDeferred.candidates[i]
				if want.score != gotE.score || !bytes.Equal(want.documentID, gotE.documentID) || want.ordinal != gotE.ordinal {
					t.Fatalf("%s K=%d eager[%d] mismatch: got=(ord=%d,score=%g,id=%q) want=(ord=%d,score=%g,id=%q)",
						ds.name, k, i, gotE.ordinal, gotE.score, gotE.documentID, want.ordinal, want.score, want.documentID)
				}
				if want.score != gotD.score || !bytes.Equal(want.documentID, gotD.documentID) || want.ordinal != gotD.ordinal {
					t.Fatalf("%s K=%d deferred[%d] mismatch: got=(ord=%d,score=%g,id=%q) want=(ord=%d,score=%g,id=%q)",
						ds.name, k, i, gotD.ordinal, gotD.score, gotD.documentID, want.ordinal, want.score, want.documentID)
				}
			}
		}
	}

	// Verify flat 128-ordinal norm block cache parity & reuse across sparse/tombstoned blocks.
	var reuse textV2SearchNormBlock
	for _, blockStart := range []uint64{1, 129, 257} {
		src := textV2NormBlockValue{
			BlockStart: blockStart,
			BlockSize:  textV2DefaultNormBlockSize,
			FieldCount: 2,
		}
		for off := uint64(0); off < uint64(textV2DefaultNormBlockSize); off++ {
			if off%3 == 0 {
				continue // sparse gap
			}
			flags := byte(0)
			if off%7 == 0 {
				flags = textV2DocFlagTombstone
			}
			src.Entries = append(src.Entries, textV2NormBlockEntry{
				Ordinal:      blockStart + off,
				Generation:   1 + off,
				Flags:        flags,
				FieldLengths: []uint32{uint32(off + 1), uint32(off*2 + 3)},
			})
		}
		raw := encodeTextV2NormBlockValue(src)
		wantBlock, err := decodeTextV2SearchNormBlockSelected(raw, nil)
		if err != nil {
			t.Fatalf("decode selected block %d: %v", blockStart, err)
		}
		flatBlock, err := decodeTextV2SearchNormBlockFlatInto(reuse, raw, 2, nil)
		if err != nil {
			t.Fatalf("decode flat block %d: %v", blockStart, err)
		}
		if flatBlock.flat == nil {
			t.Fatalf("block %d did not populate flat cache", blockStart)
		}
		reuse = flatBlock
		for ord := blockStart - 1; ord <= blockStart+uint64(textV2DefaultNormBlockSize)+1; ord++ {
			wantEntry, wantOK := wantBlock.find(ord)
			gotEntry, gotOK := flatBlock.find(ord)
			if wantOK != gotOK {
				t.Fatalf("block %d ord %d presence mismatch: got=%v want=%v", blockStart, ord, gotOK, wantOK)
			}
			if wantOK && (gotEntry.Ordinal != wantEntry.Ordinal || gotEntry.Generation != wantEntry.Generation || gotEntry.Flags != wantEntry.Flags || !slices.Equal(gotEntry.FieldLengths, wantEntry.FieldLengths)) {
				t.Fatalf("block %d ord %d entry mismatch: got=%+v want=%+v", blockStart, ord, gotEntry, wantEntry)
			}
		}
	}

	// Verify malformed trailing bytes produce identical error string.
	badRaw := append(encodeTextV2NormBlockValue(textV2NormBlockValue{
		BlockStart: 1, BlockSize: textV2DefaultNormBlockSize, FieldCount: 1,
		Entries: []textV2NormBlockEntry{{Ordinal: 1, Generation: 1, FieldLengths: []uint32{2}}},
	}), 0)
	_, wantErr := decodeTextV2SearchNormBlock(badRaw)
	_, gotErr := decodeTextV2SearchNormBlockFlatInto(textV2SearchNormBlock{}, badRaw, 1, nil)
	if wantErr == nil || gotErr == nil || wantErr.Error() != gotErr.Error() {
		t.Fatalf("malformed error mismatch: got=%v want=%v", gotErr, wantErr)
	}

	// Verify end-to-end heavy-tie parity & fail-closed docmap corruption detection.
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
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
	meta := &CollectionMeta{
		Name: "tie_parity",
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
	col, err := mgr.OpenCollection("tie_parity")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const nDocs = 400
	ids := make([][]byte, nDocs)
	docs := make([][]byte, nDocs)
	for i := 0; i < nDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", nDocs-1-i))
		docs[i] = []byte(`{"title":"alpha beta","body":"common tie document"}`)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	// Delete a few docs to mix tombstones in.
	for i := 0; i < 10; i++ {
		if err := col.Delete([]byte(fmt.Sprintf("doc-%04d", i*17))); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	for _, q := range []TextSearchOptions{
		{IndexName: "fts", Query: "alpha", Operator: TextSearchOperatorOR, TopK: 25, ResultMode: TextSearchResultModeScoreOnly},
		{IndexName: "fts", Query: "alpha beta", Operator: TextSearchOperatorOR, TopK: 25, ResultMode: TextSearchResultModeScoreOnly},
		{IndexName: "fts", Query: "alpha beta", Operator: TextSearchOperatorAND, TopK: 25, ResultMode: TextSearchResultModeScoreOnly},
	} {
		bmResp, err := col.SearchTextContext(context.Background(), q)
		if err != nil {
			t.Fatalf("BlockMax %+v: %v", q, err)
		}
		exOpts := q
		exOpts.textV2DisableBlockMax = true
		exResp, err := col.SearchTextContext(context.Background(), exOpts)
		if err != nil {
			t.Fatalf("Exact %+v: %v", q, err)
		}
		if len(bmResp.Results) != len(exResp.Results) || len(bmResp.Results) != 25 {
			t.Fatalf("query %+v len mismatch: blockmax=%d exact=%d", q, len(bmResp.Results), len(exResp.Results))
		}
		for i := range bmResp.Results {
			if !bytes.Equal(bmResp.Results[i].DocumentID, exResp.Results[i].DocumentID) || bmResp.Results[i].Score != exResp.Results[i].Score {
				t.Fatalf("query %+v result[%d] mismatch: bm=(%q,%g) exact=(%q,%g)",
					q, i, bmResp.Results[i].DocumentID, bmResp.Results[i].Score, exResp.Results[i].DocumentID, exResp.Results[i].Score)
			}
		}
	}

	// Corrupt docmap generation for block 1 ordinal 1 and verify fail-closed.
	docMapRoot := collectionTextV2DocMapRootName("tie_parity", "fts")
	badDocMap := encodeTextV2DocMapBlockValue(textV2DocMapBlockValue{
		BlockStart: 1,
		BlockSize:  textV2DefaultDocMapBlockSize,
		Entries:    []textV2DocMapEntry{{Ordinal: 1, Generation: 99999, DocumentID: []byte("doc-0399")}},
	})
	textV2ForwardPublishRecord(t, col, docMapRoot, encodeTextV2BlockKey(1), badDocMap)
	_, err = col.SearchTextContext(context.Background(), TextSearchOptions{
		IndexName:  "fts",
		Query:      "alpha",
		Operator:   TextSearchOperatorOR,
		TopK:       5,
		ResultMode: TextSearchResultModeScoreOnly,
	})
	if !errors.Is(err, ErrTextIndexStorageCorrupt) {
		t.Fatalf("expected ErrTextIndexStorageCorrupt for docmap mismatch, got %v", err)
	}
}

func BenchmarkTextV2SearchTopK_LargeLimit(b *testing.B) {
	const (
		totalCandidates = 50000
		limit           = 10000
	)
	rng := rand.New(rand.NewSource(42))
	inputs := make([]textV2SearchTopCandidate, totalCandidates)
	for i := 0; i < totalCandidates; i++ {
		inputs[i] = textV2SearchTopCandidate{
			ordinal:    uint64(i + 1),
			generation: 1,
			documentID: []byte(fmt.Sprintf("doc-%06d", i)),
			score:      rng.Float64() * 100.0,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		top := textV2SearchTopK{
			limit:      limit,
			useHeap:    true,
			candidates: make([]textV2SearchTopCandidate, 0, textV2InitialTopKCapacity(limit)),
		}
		for i := 0; i < totalCandidates; i++ {
			cand := inputs[i]
			if !top.needsDocumentIDForScore(cand.score) {
				continue
			}
			top.addCandidate(cand)
		}
		if err := top.finalizeSorted(nil, nil, nil, nil); err != nil {
			b.Fatalf("finalizeSorted: %v", err)
		}
		if len(top.candidates) != limit {
			b.Fatalf("len=%d want %d", len(top.candidates), limit)
		}
	}
}

func BenchmarkTextV2Search_50kCorpus(b *testing.B) {
	col := seedBenchTextV2Collection(b, 50000)
	cases := []struct {
		name string
		opts TextSearchOptions
	}{
		{
			name: "common_topk10",
			opts: TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "common_topk1000",
			opts: TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorOR, TopK: 1000, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "common_topk10000",
			opts: TextSearchOptions{IndexName: "fts", Query: "the", Operator: TextSearchOperatorOR, TopK: 10000, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "or_topk10",
			opts: TextSearchOptions{IndexName: "fts", Query: "the engine storage", Operator: TextSearchOperatorOR, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "or_topk1000",
			opts: TextSearchOptions{IndexName: "fts", Query: "the engine storage", Operator: TextSearchOperatorOR, TopK: 1000, ResultMode: TextSearchResultModeScoreOnly},
		},
		{
			name: "and_topk10",
			opts: TextSearchOptions{IndexName: "fts", Query: "the storage engine", Operator: TextSearchOperatorAND, TopK: 10, ResultMode: TextSearchResultModeScoreOnly},
		},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			resp, err := col.SearchTextContext(context.Background(), tc.opts)
			if err != nil {
				b.Fatalf("warmup: %v", err)
			}
			if len(resp.Results) == 0 {
				b.Fatalf("warmup returned 0 results")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, err := col.SearchTextContext(context.Background(), tc.opts)
				if err != nil {
					b.Fatalf("SearchTextContext: %v", err)
				}
				if len(resp.Results) == 0 {
					b.Fatalf("returned 0 results")
				}
			}
		})
	}
}

func TestTextV2FlatNormBlockPromoteLen32PreservesCurrentEntry(t *testing.T) {
	raw := encodeTextV2NormBlockValue(textV2NormBlockValue{
		BlockStart: 1,
		BlockSize:  textV2DefaultNormBlockSize,
		FieldCount: 3,
		Entries: []textV2NormBlockEntry{
			{Ordinal: 1, Generation: 1, Flags: 0, FieldLengths: []uint32{12, 34, 56}},
			{Ordinal: 2, Generation: 2, Flags: 0, FieldLengths: []uint32{3, 70000, 9}},
			{Ordinal: 3, Generation: 3, Flags: 0, FieldLengths: []uint32{100, 200, 300}},
		},
	})
	block, err := decodeTextV2SearchNormBlockFlatInto(textV2SearchNormBlock{}, raw, 3, nil)
	if err != nil {
		t.Fatalf("decodeTextV2SearchNormBlockFlatInto: %v", err)
	}
	want := map[uint64][]uint32{
		1: {12, 34, 56},
		2: {3, 70000, 9},
		3: {100, 200, 300},
	}
	for ord, wantLens := range want {
		entry, ok := block.find(ord)
		if !ok {
			t.Fatalf("missing ordinal %d", ord)
		}
		if !slices.Equal(entry.FieldLengths, wantLens) {
			t.Fatalf("ordinal %d FieldLengths = %v, want %v", ord, entry.FieldLengths, wantLens)
		}
	}

	// Header-only oversized field count and non-128 block size must fail before allocation.
	hdrBadField := encodeTextV2NormBlockValue(textV2NormBlockValue{
		BlockStart: 1, BlockSize: textV2DefaultNormBlockSize, FieldCount: 1 << 20,
	})
	if _, err := decodeTextV2SearchNormBlockFlatInto(textV2SearchNormBlock{}, hdrBadField, 2, nil); err == nil {
		t.Fatal("expected oversized field count header to fail before allocation")
	}
	hdrBadSize := encodeTextV2NormBlockValue(textV2NormBlockValue{
		BlockStart: 1, BlockSize: 64, FieldCount: 2,
	})
	if _, err := decodeTextV2SearchNormBlockFlatInto(textV2SearchNormBlock{}, hdrBadSize, 2, nil); err == nil {
		t.Fatal("expected non-128 block size header to fail closed")
	}
}

func TestTextV2BM25FSaturateOverflowAndNaNPruningGuard(t *testing.T) {
	var idf float64 = 1.5
	wantMax := idf * (textSearchBM25K1 + 1)
	if got := textV2BM25FSaturate(idf, math.MaxFloat64); got != wantMax || math.IsNaN(got) || math.IsInf(got, 0) {
		t.Fatalf("saturate(MaxFloat64) = %v, want %v", got, wantMax)
	}
	if got := textV2BM25FSaturate(idf, math.Inf(1)); got != wantMax || math.IsNaN(got) {
		t.Fatalf("saturate(+Inf) = %v, want %v", got, wantMax)
	}
	if got := textV2BM25FUpperBoundSaturate(idf, math.MaxFloat64); !math.IsInf(got, 1) {
		t.Fatalf("upperBoundSaturate(MaxFloat64) = %v, want +Inf", got)
	}
	// Overflow upper bound must stay >= a lower finite TF score even at IDF=log(2)
	// where finite multiply-then-divide rounds 2 ULPs above idf*(k1+1).
	lowTF := 0x1.d800000000001p+1021
	for _, testIDF := range []float64{1, math.Log(2), 1.5} {
		lo := textV2BM25FSaturate(testIDF, lowTF)
		hi := textV2BM25FUpperBoundSaturate(testIDF, math.MaxFloat64)
		if !math.IsInf(hi, 1) || hi < lo {
			t.Fatalf("idf=%v overflow bound %v < finite score %v", testIDF, hi, lo)
		}
	}
	if got := textV2BM25FSaturate(idf, math.NaN()); got != 0 {
		t.Fatalf("saturate(NaN) = %v, want 0", got)
	}

	// Single-buffer incoming scratch must not charge 2*TopK cohorts, and
	// lazy norm-slot admission must charge 1 slot per call rather than 32 up front.
	var admitted uint64
	cat := &nativeTextCatalog{
		servingStreaming: true,
		servingTopK:      100,
		singleTermFields: 128,
		admit: func(n uint64) error {
			admitted += n
			return nil
		},
	}
	if err := cat.admitServingRecordClassified(textV2RootFamilyNormBlocks, false, 64); err != nil {
		t.Fatalf("admitServingRecordClassified(norm): %v", err)
	}
	if admitted != 0 {
		t.Fatalf("expected norm block lookup not to pre-charge 32 slots, got %d", admitted)
	}
	if err := cat.admitNormBlockSlot(); err != nil {
		t.Fatalf("admitNormBlockSlot: %v", err)
	}
	oneSlotCharge, _ := nativeTextStreamingNormRecordCharge(128)
	if admitted != oneSlotCharge || cat.servingNormSlotsCharged != 1 {
		t.Fatalf("admitted=%d slots=%d want %d/1", admitted, cat.servingNormSlotsCharged, oneSlotCharge)
	}
	admitted = 0
	var topScratch textV2SearchTopK
	var sb [64]byte
	longID := bytes.Repeat([]byte("x"), 256)
	res := &textV2TopCandidateResolver{catalog: &collectionCatalog{nativeText: cat}}
	if _, err := topScratch.detachIncomingID(longID, res, &sb); err != nil {
		t.Fatalf("detachIncomingID(256): %v", err)
	}
	if got := cap(topScratch.incomingScratch); got != 256 || admitted < memtable.COWAllocationCharge(uint64(got)) {
		t.Fatalf("detachIncomingID(256) cap=%d admitted=%d", got, admitted)
	}
	longerID := bytes.Repeat([]byte("y"), 300)
	if _, err := topScratch.detachIncomingID(longerID, res, &sb); err != nil {
		t.Fatalf("detachIncomingID(300): %v", err)
	}
	if got := cap(topScratch.incomingScratch); got != 512 || admitted < memtable.COWAllocationCharge(uint64(got)) {
		t.Fatalf("detachIncomingID(300) cap=%d admitted=%d want cap=512 charged", got, admitted)
	}
	if admitted >= 2*100*uint64(len(longerID)) {
		t.Fatalf("detachIncomingID over-charged %d bytes (expected single scratch buffer)", admitted)
	}

	top := textV2SearchTopK{limit: 1, useHeap: true}
	if _, admitted, _, err := top.addCandidateHeap(textV2SearchTopCandidate{ordinal: 1, score: math.NaN()}, textV2SearchIdentity{}, false, nil); err != nil || admitted {
		t.Fatalf("expected NaN candidate rejected, admitted=%v err=%v", admitted, err)
	}
	if _, admitted, _, err := top.addCandidateHeap(textV2SearchTopCandidate{ordinal: 2, score: 2.0, documentID: []byte("doc-2"), docIDResolved: true}, textV2SearchIdentity{}, false, nil); err != nil || !admitted {
		t.Fatalf("expected finite candidate admitted, admitted=%v err=%v", admitted, err)
	}
	if _, admitted, _, err := top.addCandidateHeap(textV2SearchTopCandidate{ordinal: 3, score: math.Inf(1)}, textV2SearchIdentity{}, false, nil); err != nil || admitted {
		t.Fatalf("expected +Inf candidate rejected, admitted=%v err=%v", admitted, err)
	}
	if skip, err := textV2SearchTightUpperBoundSkipsRangeWithMinDocID(nil, nil, nil, nil, nil, math.NaN(), 1, 10, []byte("zzz"), &top); err != nil || skip {
		t.Fatalf("expected NaN upper bound never to skip range via tiebreak, skip=%v err=%v", skip, err)
	}
}

func TestTextV2HeapSiftDownResolvesIncomingBeforeTiedChild(t *testing.T) {
	// Simulate a recyclable docmap arena shared with incomingDocMap.inverse:
	// resolving the tied child overwrites arena in place.
	arena := []byte("doc-b")
	top := textV2SearchTopK{
		limit:   2,
		useHeap: true,
		candidates: []textV2SearchTopCandidate{
			{ordinal: 1, score: 1.0, documentID: []byte("doc-z"), docIDResolved: true},
			{ordinal: 2, score: 5.0}, // unresolved child tied with incoming score 5.0
		},
	}
	resolver := &textV2TopCandidateResolver{
		incomingOrdinal: 3,
		incomingDocMap:  textV2SearchIdentity{inverse: arena},
		hasIncoming:     true,
		custom: func(c *textV2SearchTopCandidate) error {
			switch c.ordinal {
			case 2:
				copy(arena, "CLOBB")
				c.documentID = []byte("doc-c")
				c.docIDResolved = true
			case 3:
				c.documentID = append([]byte(nil), arena...)
				c.docIDResolved = true
			}
			return nil
		},
	}
	incoming := textV2SearchTopCandidate{ordinal: 3, score: 5.0}
	if _, admitted, _, err := top.addCandidateHeap(incoming, resolver.incomingDocMap, true, resolver); err != nil || !admitted {
		t.Fatalf("addCandidateHeap: admitted=%v err=%v", admitted, err)
	}
	var gotOrd3 []byte
	for _, c := range top.candidates {
		if c.ordinal == 3 {
			gotOrd3 = c.documentID
		}
	}
	if string(gotOrd3) != "doc-b" {
		t.Fatalf("ordinal 3 documentID=%q, want %q (arena was clobbered before resolve)", gotOrd3, "doc-b")
	}

	// Multilevel heap [1, 2, 2, 3] + incoming 3: sibling comparison resolves
	// children before incoming descends to tie grandchild.
	arena2 := []byte("doc-in")
	top2 := textV2SearchTopK{
		limit:   4,
		useHeap: true,
		candidates: []textV2SearchTopCandidate{
			{ordinal: 10, score: 1.0, documentID: []byte("doc-z"), docIDResolved: true},
			{ordinal: 11, score: 2.0},
			{ordinal: 12, score: 2.0},
			{ordinal: 13, score: 3.0},
		},
	}
	r2 := &textV2TopCandidateResolver{
		incomingOrdinal: 14,
		incomingDocMap:  textV2SearchIdentity{inverse: arena2},
		hasIncoming:     true,
		custom: func(c *textV2SearchTopCandidate) error {
			switch c.ordinal {
			case 11:
				copy(arena2, "CLOBB!")
				c.documentID = []byte("doc-99")
				c.docIDResolved = true
			case 12:
				copy(arena2, "CLOBB!")
				c.documentID = []byte("doc-12")
				c.docIDResolved = true
			case 13:
				c.documentID = []byte("doc-zz")
				c.docIDResolved = true
			case 14:
				c.documentID = append([]byte(nil), arena2...)
				c.docIDResolved = true
			}
			return nil
		},
	}
	if _, admitted, _, err := top2.addCandidateHeap(textV2SearchTopCandidate{ordinal: 14, score: 3.0}, r2.incomingDocMap, true, r2); err != nil || !admitted {
		t.Fatalf("multilevel addCandidateHeap: admitted=%v err=%v", admitted, err)
	}
	var gotOrd14 []byte
	for _, c := range top2.candidates {
		if c.ordinal == 14 {
			gotOrd14 = c.documentID
		}
	}
	if string(gotOrd14) != "doc-in" {
		t.Fatalf("ordinal 14 documentID=%q, want %q (sibling resolution clobbered arena)", gotOrd14, "doc-in")
	}
}
