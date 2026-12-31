package collections

import (
	"context"
	"errors"
	"testing"

	backenddb "treedb.dev/engine/db"
)

// TestLegacyBufferedDeleteToRLSTransition_FlushesPendingDeletes verifies
// PRRT_kwDOWSOVKs7Ke_51: enabling RLS after buffering a delete in WAL-off
// relaxed mode drains the pending delete before subsequent DeleteDocumentContext
// and DeleteBatchContext immediate publishes so Flush() never sees stale root IDs.
func TestLegacyBufferedDeleteToRLSTransition_FlushesPendingDeletes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		indexed bool
	}{
		{name: "no_index", indexed: false},
		{name: "buffered_indexed", indexed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := backenddb.Open(backenddb.Options{
				Dir:        t.TempDir(),
				Durability: backenddb.DurabilityWALOffRelaxed,
			})
			if err != nil {
				t.Fatalf("backenddb.Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			meta := &CollectionMeta{
				Name: "rls_buf_trans",
				Options: CollectionOptions{
					DocumentFormat:        DocumentFormatJSON,
					BufferedIndexedWrites: tc.indexed,
				},
			}
			if tc.indexed {
				meta.Indexes = []IndexDefinition{{Name: "idx_k", Field: "k"}}
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("rls_buf_trans")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.InsertBatch(
				[][]byte{[]byte("d1"), []byte("d2"), []byte("d3"), []byte("d4")},
				[][]byte{
					[]byte(`{"tenant":"t1","k":1}`),
					[]byte(`{"tenant":"t1","k":2}`),
					[]byte(`{"tenant":"t1","k":3}`),
					[]byte(`{"tenant":"t1","k":4}`),
				},
			); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("initial Flush: %v", err)
			}

			// 1. Buffer a delete while RLS is disabled.
			if deleted, err := col.DeleteDocument([]byte("d1")); err != nil || !deleted {
				t.Fatalf("buffered DeleteDocument(d1) = (%v, %v), want (true, nil)", deleted, err)
			}

			// 2. Enable RLS without manually flushing first.
			mgr.SetCollectionRLSPolicy("rls_buf_trans", RLSPolicy{Enabled: true, TenantField: "tenant"})
			t1Ctx := WithPrincipal(context.Background(), Principal{TenantID: "t1"})

			// 3. Delete d2 via single-document context API and d3 via batch context API.
			if deleted, err := col.DeleteDocumentContext(t1Ctx, []byte("d2")); err != nil || !deleted {
				t.Fatalf("DeleteDocumentContext(d2) = (%v, %v), want (true, nil)", deleted, err)
			}
			if n, err := col.DeleteBatchContext(t1Ctx, [][]byte{[]byte("d3")}); err != nil || n != 1 {
				t.Fatalf("DeleteBatchContext(d3) = (%d, %v), want (1, nil)", n, err)
			}

			// 4. Flush must succeed cleanly, d1/d2/d3 must be absent, and d4 must remain readable.
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush after RLS transition deletes: %v", err)
			}
			for _, id := range []string{"d1", "d2", "d3"} {
				if _, err := col.GetContext(t1Ctx, []byte(id)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("GetContext(%s) after transition = %v, want ErrNotFound", id, err)
				}
			}
			if got, err := col.GetContext(t1Ctx, []byte("d4")); err != nil || len(got) == 0 {
				t.Fatalf("GetContext(d4) = (%q, %v), want non-empty doc", string(got), err)
			}
		})
	}
}
