package collections

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func newPlainDocumentMaterializerTestCollection(t testing.TB, count int, payloadBytes int) (*backenddb.DB, *Collection, [][]byte, [][]byte) {
	t.Helper()
	d, err := backenddb.Open(backenddb.Options{
		Dir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "plain_docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("plain_docs")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	padding := strings.Repeat("x", payloadBytes)
	for i := 0; i < count; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"k-%d","score":%d.5,"payload":"%s-%06d"}`, i, i%7, i, padding, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	return d, col, ids, docs
}

func TestDocumentFetchEscapingRetainedPayloadImmutability(t *testing.T) {
	d, col, ids, docs := newPlainDocumentMaterializerTestCollection(t, 16, 256)
	defer func() { _ = d.Close() }()

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()

	// Multi-ID escaping fetch (non-column-store, unprojected).
	firstResp, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{})
	if err != nil {
		t.Fatalf("FetchDocumentsByID (first): %v", err)
	}
	if len(firstResp.Results) != len(ids) {
		t.Fatalf("results=%d want %d", len(firstResp.Results), len(ids))
	}
	for i, res := range firstResp.Results {
		if !res.Found {
			t.Fatalf("result[%d] not found", i)
		}
		if !bytes.Equal(res.ID, ids[i]) {
			t.Fatalf("result[%d].ID=%q want %q", i, res.ID, ids[i])
		}
		if !bytes.Equal(res.Document, docs[i]) {
			t.Fatalf("result[%d].Document mismatch", i)
		}
		if cap(res.Document) != len(res.Document) {
			t.Fatalf("result[%d].Document cap=%d != len=%d (must be cap-limited)", i, cap(res.Document), len(res.Document))
		}
		if cap(res.ID) != len(res.ID) {
			t.Fatalf("result[%d].ID cap=%d != len=%d (must be cap-limited)", i, cap(res.ID), len(res.ID))
		}
	}

	// Subsequent unprojected and projected fetches must not alias or corrupt firstResp.
	for round := 0; round < 8; round++ {
		if _, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{}); err != nil {
			t.Fatalf("FetchDocumentsByID unprojected round %d: %v", round, err)
		}
		if _, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{IncludePaths: []string{"kind", "score"}}); err != nil {
			t.Fatalf("FetchDocumentsByID projected round %d: %v", round, err)
		}
	}
	for i, res := range firstResp.Results {
		if !bytes.Equal(res.ID, ids[i]) {
			t.Fatalf("after subsequent fetches: result[%d].ID=%q want %q", i, res.ID, ids[i])
		}
		if !bytes.Equal(res.Document, docs[i]) {
			t.Fatalf("after subsequent fetches: result[%d].Document corrupted", i)
		}
	}

	// Mutating result[0].Document and appending to it must not corrupt result[1] or stored data.
	firstResp.Results[0].Document[0] = 'X'
	_ = append(firstResp.Results[0].Document, []byte("extra")...)
	if !bytes.Equal(firstResp.Results[1].Document, docs[1]) {
		t.Fatalf("mutating/appending result[0].Document corrupted result[1].Document")
	}

	// Single-ID escaping fetch (len(ids) == 1) exact sizing & immutability.
	singleResp, err := view.FetchDocumentsByID(ids[:1], DocumentFetchOptions{})
	if err != nil {
		t.Fatalf("FetchDocumentsByID single: %v", err)
	}
	if !singleResp.Results[0].Found || !bytes.Equal(singleResp.Results[0].Document, docs[0]) {
		t.Fatalf("single fetch mismatch: got=%s want=%s", singleResp.Results[0].Document, docs[0])
	}
	if cap(singleResp.Results[0].Document) != len(singleResp.Results[0].Document) {
		t.Fatalf("single fetch cap=%d != len=%d", cap(singleResp.Results[0].Document), len(singleResp.Results[0].Document))
	}
}

func TestDocumentFetchTransientRetainedArenaConcurrentRace(t *testing.T) {
	t.Run("ProjectedNonColumnStore", func(t *testing.T) {
		d, col, ids, _ := newPlainDocumentMaterializerTestCollection(t, 32, 512)
		defer func() { _ = d.Close() }()

		const workers = 8
		const iterations = 25
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				view, err := col.OpenCollectionReadView()
				if err != nil {
					errCh <- err
					return
				}
				defer func() { _ = view.Close() }()
				for iter := 0; iter < iterations; iter++ {
					resp, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{
						IncludePaths: []string{"row_id", "kind"},
					})
					if err != nil {
						errCh <- err
						return
					}
					if len(resp.Results) != len(ids) {
						errCh <- fmt.Errorf("worker %d iter %d: len=%d want %d", workerID, iter, len(resp.Results), len(ids))
						return
					}
					for i, res := range resp.Results {
						if !res.Found || !bytes.Equal(res.ID, ids[i]) {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: bad id/found", workerID, iter, i)
							return
						}
						var obj map[string]any
						if err := json.Unmarshal(res.Document, &obj); err != nil {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: invalid json %q: %w", workerID, iter, i, res.Document, err)
							return
						}
						if int(obj["row_id"].(float64)) != i || obj["kind"] != fmt.Sprintf("k-%d", i%7) {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: unexpected projected doc %s", workerID, iter, i, res.Document)
							return
						}
						if _, hasPayload := obj["payload"]; hasPayload {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: unexpected unprojected field payload", workerID, iter, i)
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("ColumnStoreByIDAndByRowRef", func(t *testing.T) {
		d, col := newDocumentMaterializerTestCollection(t)
		defer func() { _ = d.Close() }()

		const count = 24
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		padding := strings.Repeat("p", 384)
		for i := 0; i < count; i++ {
			ids[i] = []byte(fmt.Sprintf("cs-%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"kind-%d","score":%d.5,"payload":"%s-%04d"}`, i, i%5, i, padding, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		setupView, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("OpenCollectionReadView: %v", err)
		}
		lookupResp, err := setupView.LookupDocumentRowRefsByID(ids, DocumentFetchOptions{})
		_ = setupView.Close()
		if err != nil {
			t.Fatalf("LookupDocumentRowRefsByID: %v", err)
		}
		refs := make([]DocumentRowRef, count)
		for i, r := range lookupResp.Results {
			if !r.Found {
				t.Fatalf("missing row ref for %q", ids[i])
			}
			refs[i] = r.RowRef
		}

		const workers = 8
		const iterations = 15
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				view, err := col.OpenCollectionReadView()
				if err != nil {
					errCh <- err
					return
				}
				defer func() { _ = view.Close() }()
				for iter := 0; iter < iterations; iter++ {
					var resp DocumentFetchResponse
					if (workerID+iter)%2 == 0 {
						resp, err = view.FetchDocumentsByID(ids, DocumentFetchOptions{})
					} else {
						resp, err = view.FetchDocumentsByRowRef(refs, DocumentFetchOptions{})
					}
					if err != nil {
						errCh <- err
						return
					}
					for i, res := range resp.Results {
						if !res.Found || !bytes.Equal(res.ID, ids[i]) {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: bad id/found", workerID, iter, i)
							return
						}
						var obj map[string]any
						if err := json.Unmarshal(res.Document, &obj); err != nil {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: invalid json %q: %w", workerID, iter, i, res.Document, err)
							return
						}
						wantPayload := fmt.Sprintf("%s-%04d", padding, i)
						if int(obj["row_id"].(float64)) != i || obj["kind"] != fmt.Sprintf("kind-%d", i%5) || obj["payload"] != wantPayload {
							errCh <- fmt.Errorf("worker %d iter %d idx %d: unexpected doc %s", workerID, iter, i, res.Document)
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestDocumentFetchRetainedPayloadsEmptyIDError(t *testing.T) {
	d, col, ids, _ := newPlainDocumentMaterializerTestCollection(t, 4, 32)
	defer func() { _ = d.Close() }()

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()

	cases := []struct {
		name string
		ids  [][]byte
		opts DocumentFetchOptions
		want string
	}{
		{
			name: "EmptyAtPos0Escaping",
			ids:  [][]byte{nil, ids[0]},
			opts: DocumentFetchOptions{},
			want: "collections: document id at position 0 cannot be empty",
		},
		{
			name: "EmptyAtPos2Escaping",
			ids:  [][]byte{ids[0], ids[1], {}},
			opts: DocumentFetchOptions{},
			want: "collections: document id at position 2 cannot be empty",
		},
		{
			name: "EmptyAtPos1TransientProjected",
			ids:  [][]byte{ids[0], {}, ids[2]},
			opts: DocumentFetchOptions{IncludePaths: []string{"kind"}},
			want: "collections: document id at position 1 cannot be empty",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := view.FetchDocumentsByID(tc.ids, tc.opts)
			if err == nil {
				t.Fatalf("expected error %q, got nil", tc.want)
			}
			if err.Error() != tc.want {
				t.Fatalf("err=%q want %q", err.Error(), tc.want)
			}
		})
	}
}

func TestDocumentFetchRetainedArenaPoolOversizeCapDrop(t *testing.T) {
	// Nil release is a safe no-op.
	putDocumentFetchRetainedArena(nil)

	// Directly returning an oversized (>4 MiB) buffer must drop it rather than pool it.
	oversize := make([]byte, 0, documentFetchRetainedArenaMaxPoolCap+1)
	oversizePtr := &oversize
	putDocumentFetchRetainedArena(oversizePtr)
	for i := 0; i < 16; i++ {
		got := getDocumentFetchRetainedArena()
		if got == oversizePtr || cap(*got) > documentFetchRetainedArenaMaxPoolCap {
			t.Fatalf("pool retained oversize buffer: cap=%d max=%d", cap(*got), documentFetchRetainedArenaMaxPoolCap)
		}
		putDocumentFetchRetainedArena(got)
	}

	// End-to-end transient projected fetch exceeding 4 MiB total retained payload
	// must succeed and drop the oversized arena instead of returning it to the pool.
	d, col, baseIDs, _ := newPlainDocumentMaterializerTestCollection(t, 1, 2048)
	defer func() { _ = d.Close() }()

	const repeatCount = 2200 // 2200 * ~2.1 KiB > 4 MiB
	ids := make([][]byte, repeatCount)
	for i := range ids {
		ids[i] = baseIDs[0]
	}

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()

	resp, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{IncludePaths: []string{"row_id", "kind"}})
	if err != nil {
		t.Fatalf("FetchDocumentsByID oversize transient: %v", err)
	}
	if len(resp.Results) != len(ids) || resp.Stats.RetainedPayloadBytes <= documentFetchRetainedArenaMaxPoolCap {
		t.Fatalf("results=%d retainedBytes=%d want > %d", len(resp.Results), resp.Stats.RetainedPayloadBytes, documentFetchRetainedArenaMaxPoolCap)
	}
	for i, res := range resp.Results {
		if !res.Found {
			t.Fatalf("result[%d] not found", i)
		}
	}
	for i := 0; i < 16; i++ {
		got := getDocumentFetchRetainedArena()
		if cap(*got) > documentFetchRetainedArenaMaxPoolCap {
			t.Fatalf("pool retained oversize buffer after fetch: cap=%d max=%d", cap(*got), documentFetchRetainedArenaMaxPoolCap)
		}
		putDocumentFetchRetainedArena(got)
	}
}

func BenchmarkFetchRetainedPayloadsByID(b *testing.B) {
	const batchSize = 64
	const payloadBytes = 1024

	b.Run("TransientProjected", func(b *testing.B) {
		d, col, ids, _ := newPlainDocumentMaterializerTestCollection(b, batchSize, payloadBytes)
		defer func() { _ = d.Close() }()
		view, err := col.OpenCollectionReadView()
		if err != nil {
			b.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()
		opts := DocumentFetchOptions{IncludePaths: []string{"row_id", "kind"}}

		// Warm up.
		if _, err := view.FetchDocumentsByID(ids, opts); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := view.FetchDocumentsByID(ids, opts)
			if err != nil {
				b.Fatalf("FetchDocumentsByID: %v", err)
			}
			if len(resp.Results) != batchSize {
				b.Fatalf("len=%d want %d", len(resp.Results), batchSize)
			}
		}
	})

	b.Run("TransientColumnStore", func(b *testing.B) {
		d, col := newDocumentMaterializerTestCollection(b)
		defer func() { _ = d.Close() }()
		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		padding := strings.Repeat("c", payloadBytes)
		for i := 0; i < batchSize; i++ {
			ids[i] = []byte(fmt.Sprintf("cs-bench-%06d", i))
			docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"k-%d","score":%d.5,"payload":"%s-%06d"}`, i, i%7, i, padding, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		view, err := col.OpenCollectionReadView()
		if err != nil {
			b.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()

		// Warm up.
		if _, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{}); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{})
			if err != nil {
				b.Fatalf("FetchDocumentsByID: %v", err)
			}
			if len(resp.Results) != batchSize {
				b.Fatalf("len=%d want %d", len(resp.Results), batchSize)
			}
		}
	})

	b.Run("EscapingUnprojected", func(b *testing.B) {
		d, col, ids, _ := newPlainDocumentMaterializerTestCollection(b, batchSize, payloadBytes)
		defer func() { _ = d.Close() }()
		view, err := col.OpenCollectionReadView()
		if err != nil {
			b.Fatalf("OpenCollectionReadView: %v", err)
		}
		defer func() { _ = view.Close() }()

		// Warm up.
		if _, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{}); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := view.FetchDocumentsByID(ids, DocumentFetchOptions{})
			if err != nil {
				b.Fatalf("FetchDocumentsByID: %v", err)
			}
			if len(resp.Results) != batchSize {
				b.Fatalf("len=%d want %d", len(resp.Results), batchSize)
			}
		}
	})
}
