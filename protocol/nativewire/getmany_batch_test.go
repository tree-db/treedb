package nativewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	iwire "treedb.dev/internal/nativewire"
)

func cb134OpenServerClient(tb testing.TB, serverOpts ServerOptions) (*Server, *Client, *collections.CollectionManager, *backenddb.DB, func()) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	serverOpts.Collections = mgr
	serverOpts.Backend = db
	server := NewServer(serverOpts)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	client, clientCleanup, err := NewInProcessClient(ctx, server)
	cancel()
	if err != nil {
		server.Close()
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("NewInProcessClient: %v", err)
	}
	return server, client, mgr, db, func() {
		_ = clientCleanup()
		server.Close()
		_ = mgr.Close()
		_ = db.Close()
	}
}

func cb134DispatchWithContext(ctx context.Context, server *Server, state *connState, body []byte) ([]byte, error) {
	var sink benchmarkFrameSink
	header := iwire.Header{
		Version:   iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1},
		Type:      iwire.FrameRequest,
		RequestID: 1,
	}
	if err := server.handleFrame(ctx, &sink, state, header, body); err != nil {
		return nil, err
	}
	if len(sink.frame) < int(iwire.FrameHeaderLenV1) {
		return nil, fmt.Errorf("short response frame %d", len(sink.frame))
	}
	respHeader, err := iwire.DecodeHeader(sink.frame[:iwire.FrameHeaderLenV1], server.limits)
	if err != nil {
		return nil, err
	}
	if respHeader.Type == iwire.FrameError {
		return nil, decodeWireError(sink.frame[iwire.FrameHeaderLenV1:], server.limits, false)
	}
	if respHeader.Type != iwire.FrameResponse {
		return nil, fmt.Errorf("unexpected response frame type %d", respHeader.Type)
	}
	return sink.frame[iwire.FrameHeaderLenV1:], nil
}

func TestNativewireExplicitGetManyAndIndexDocsBatchParity(t *testing.T) {
	t.Run("BatchSizesDuplicatesEmptyAndLargeDocs", func(t *testing.T) {
		_, client, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{})
		defer cleanup()

		// Raw/unvalidated collection so we can test both 0-byte present docs and multi-KiB docs.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "raw_batch"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("raw_batch")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		const total = 320
		expected := make(map[string][]byte, total)
		seedIDs := make([][]byte, 0, total)
		seedDocs := make([][]byte, 0, total)
		for i := 0; i < total; i++ {
			id := fmt.Sprintf("k-%04d", i)
			var doc []byte
			switch {
			case i%17 == 0:
				// Present empty document (0 bytes, present=true).
				doc = []byte{}
			case i%11 == 0:
				// Multi-KiB document (~2.5 KiB, fits inline on direct backenddb without vlog).
				doc = bytes.Repeat([]byte(fmt.Sprintf("%04d|", i)), 512) // 2560 B
			default:
				doc = []byte(fmt.Sprintf(`{"id":%q,"seq":%d,"payload":"small-doc"}`, id, i))
			}
			expected[id] = doc
			seedIDs = append(seedIDs, []byte(id))
			seedDocs = append(seedDocs, doc)
		}
		if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		// Delete a few keys to exercise tombstones.
		for _, del := range []string{"k-0005", "k-0077", "k-0200"} {
			if _, err := col.DeleteDocument([]byte(del)); err != nil {
				t.Fatalf("DeleteDocument(%s): %v", del, err)
			}
			delete(expected, del)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		handle, err := client.OpenCollection(ctx, "raw_batch")
		if err != nil {
			t.Fatalf("OpenCollection handle: %v", err)
		}

		// Empty ids slice.
		emptyDocs, emptyPresent, err := client.GetManyHandle(ctx, handle, nil)
		if err != nil || len(emptyDocs) != 0 || len(emptyPresent) != 0 {
			t.Fatalf("GetMany(empty): docs=%d present=%d err=%v", len(emptyDocs), len(emptyPresent), err)
		}

		for _, batchSize := range []int{1, 8, 32, 128, 256} {
			t.Run(fmt.Sprintf("batch=%d", batchSize), func(t *testing.T) {
				reqIDs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					switch {
					case batchSize > 1 && i == batchSize-1:
						// Duplicate of index 0 (often out-of-order relative to leaf grouping).
						reqIDs[i] = reqIDs[0]
					case batchSize >= 8 && i%13 == 4:
						reqIDs[i] = []byte(fmt.Sprintf("missing-%04d", i))
					case batchSize >= 8 && i%19 == 5:
						reqIDs[i] = []byte("k-0005") // deleted
					case batchSize >= 8 && i%23 == 6:
						reqIDs[i] = []byte("k-0000") // present 0-byte empty doc
					case batchSize >= 8 && i%29 == 7:
						reqIDs[i] = []byte("k-0011") // multi-KiB doc
					default:
						// Non-monotonic key order to force out-of-order leaf-group visitation.
						idx := ((i * 73) + 19) % total
						reqIDs[i] = []byte(fmt.Sprintf("k-%04d", idx))
					}
				}
				docs, present, err := client.GetManyHandle(ctx, handle, reqIDs)
				if err != nil {
					t.Fatalf("GetManyHandle(batch=%d): %v", batchSize, err)
				}
				if len(docs) != batchSize || len(present) != batchSize {
					t.Fatalf("GetManyHandle len mismatch: docs=%d present=%d want %d", len(docs), len(present), batchSize)
				}
				for i, id := range reqIDs {
					wantDoc, wantOK := expected[string(id)]
					if present[i] != wantOK {
						t.Fatalf("batch=%d idx=%d (%q) present=%v want %v", batchSize, i, id, present[i], wantOK)
					}
					if !wantOK {
						if len(docs[i]) != 0 {
							t.Fatalf("batch=%d idx=%d (%q) missing doc len=%d want 0", batchSize, i, id, len(docs[i]))
						}
						continue
					}
					if !bytes.Equal(docs[i], wantDoc) {
						t.Fatalf("batch=%d idx=%d (%q) doc mismatch (got len=%d, want len=%d)", batchSize, i, id, len(docs[i]), len(wantDoc))
					}
				}
			})
		}
	})

	t.Run("BufferedWritesZeroFlush", func(t *testing.T) {
		_, client, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{})
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "buf_wire",
			Options: collections.CollectionOptions{
				DocumentFormat:                   collections.DocumentFormatJSON,
				BufferedIndexedWrites:            true,
				BufferedIndexedWriteMaxDocuments: 10000,
				BufferedIndexedWriteMaxRootRuns:  10000,
				DisableBufferedIndexedAsyncFlush: true,
			},
			Indexes: []collections.IndexDefinition{
				{Name: "group_idx", Field: "grp", ValueType: collections.IndexValueString},
				{Name: "score_idx", Field: "score", ValueType: collections.IndexValueInt64},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("buf_wire")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Commit baseline documents.
		baseIDs := make([][]byte, 40)
		baseDocs := make([][]byte, 40)
		for i := range baseIDs {
			id := fmt.Sprintf("base-%03d", i)
			baseIDs[i] = []byte(id)
			baseDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"grp":"hot","score":%d,"gen":1}`, id, i))
		}
		if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
			t.Fatalf("InsertBatch base: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("initial Flush: %v", err)
		}

		// Stage unflushed buffered inserts and overwrite (without DeleteDocument flushing them).
		bufIDs := make([][]byte, 20)
		bufDocs := make([][]byte, 20)
		for i := range bufIDs {
			id := fmt.Sprintf("buf-%03d", i)
			bufIDs[i] = []byte(id)
			bufDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"grp":"hot","score":%d,"gen":2}`, id, 100+i))
		}
		if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
			t.Fatalf("InsertBatch buffered: %v", err)
		}
		if _, _, err := col.Update([]byte("base-004"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"_id":"base-004","grp":"hot","score":4,"gen":2}`), true, nil
		}); err != nil {
			t.Fatalf("buffered Update: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		handle, err := client.OpenCollection(ctx, "buf_wire")
		if err != nil {
			t.Fatalf("OpenCollection handle: %v", err)
		}

		beforeStats := mgr.StatsSnapshot()

		// 1. Mixed buffered + committed + overwrite + missing + duplicate GetMany.
		reqIDs := [][]byte{
			[]byte("base-000"),
			[]byte("buf-000"),
			[]byte("base-004"), // buffered overwrite
			[]byte("missing-z"),
			[]byte("buf-019"),
			[]byte("base-004"), // duplicate buffered overwrite
			[]byte("base-039"),
		}
		docs, present, err := client.GetManyHandle(ctx, handle, reqIDs)
		if err != nil {
			t.Fatalf("GetManyHandle buffered: %v", err)
		}
		for i, id := range reqIDs {
			wantDoc, wantFound, gErr := col.GetInto(id, nil)
			if gErr != nil {
				t.Fatalf("GetInto(%q): %v", id, gErr)
			}
			if present[i] != wantFound || (wantFound && !bytes.Equal(docs[i], wantDoc)) {
				t.Fatalf("buffered GetMany[%d] (%q): present=%v doc=%q, want present=%v doc=%q",
					i, id, present[i], docs[i], wantFound, wantDoc)
			}
		}

		// 2. IndexLookupDocuments & IndexRangeDocuments over buffered + committed rows.
		lookupRes, err := client.IndexLookupDocuments(ctx, CollectionRef{Handle: handle, UseHandle: true}, "group_idx", "hot", CursorLimits{MaxItems: 100})
		if err != nil {
			t.Fatalf("IndexLookupDocuments buffered: %v", err)
		}
		if len(lookupRes.IDs) != 60 || len(lookupRes.Docs) != 60 || lookupRes.Truncated {
			t.Fatalf("IndexLookupDocuments buffered len=%d/%d truncated=%v want 60/60/false",
				len(lookupRes.IDs), len(lookupRes.Docs), lookupRes.Truncated)
		}
		for i, id := range lookupRes.IDs {
			wantDoc, wantFound, gErr := col.GetInto(id, nil)
			if gErr != nil || !wantFound || !bytes.Equal(lookupRes.Docs[i], wantDoc) {
				t.Fatalf("IndexLookupDocuments[%d] (%q) mismatch", i, id)
			}
		}

		rangeRes, err := client.IndexRangeDocuments(ctx, CollectionRef{Handle: handle, UseHandle: true}, "score_idx", IndexRange{
			Lower:          Scalar{Value: int64(0)},
			LowerInclusive: true,
			Upper:          Scalar{Value: int64(115)},
			UpperInclusive: true,
			Limit:          100,
		})
		if err != nil {
			t.Fatalf("IndexRangeDocuments buffered: %v", err)
		}
		if len(rangeRes.IDs) == 0 || len(rangeRes.IDs) != len(rangeRes.Docs) {
			t.Fatalf("IndexRangeDocuments buffered len=%d/%d", len(rangeRes.IDs), len(rangeRes.Docs))
		}
		for i, id := range rangeRes.IDs {
			wantDoc, wantFound, gErr := col.GetInto(id, nil)
			if gErr != nil || !wantFound || !bytes.Equal(rangeRes.Docs[i], wantDoc) {
				t.Fatalf("IndexRangeDocuments[%d] (%q) mismatch", i, id)
			}
		}

		// CRITICAL: 0 forced buffered-write flushes!
		afterStats := mgr.StatsSnapshot()
		if got := afterStats.IndexedFlushForcedDrains - beforeStats.IndexedFlushForcedDrains; got != 0 {
			t.Fatalf("IndexedFlushForcedDrains delta=%d, want 0", got)
		}
		if got := afterStats.IndexedFlushCalls - beforeStats.IndexedFlushCalls; got != 0 {
			t.Fatalf("IndexedFlushCalls delta=%d, want 0", got)
		}

		// 3. Separate live buffered tombstone check with 0 forced flushes.
		if _, err := col.DeleteDocument([]byte("base-010")); err != nil {
			t.Fatalf("buffered Delete: %v", err)
		}
		beforeTomb := mgr.StatsSnapshot()
		tombDocs, tombPresent, err := client.GetManyHandle(ctx, handle, [][]byte{
			[]byte("base-000"),
			[]byte("base-010"),
			[]byte("base-010"),
		})
		if err != nil {
			t.Fatalf("GetManyHandle buffered tombstone: %v", err)
		}
		if !tombPresent[0] || tombPresent[1] || tombPresent[2] || len(tombDocs[1]) != 0 || len(tombDocs[2]) != 0 {
			t.Fatalf("buffered tombstone GetMany: present=%v lens=[%d,%d,%d]", tombPresent, len(tombDocs[0]), len(tombDocs[1]), len(tombDocs[2]))
		}
		afterTomb := mgr.StatsSnapshot()
		if got := afterTomb.IndexedFlushForcedDrains - beforeTomb.IndexedFlushForcedDrains; got != 0 {
			t.Fatalf("tombstone IndexedFlushForcedDrains delta=%d, want 0", got)
		}
		if got := afterTomb.IndexedFlushCalls - beforeTomb.IndexedFlushCalls; got != 0 {
			t.Fatalf("tombstone IndexedFlushCalls delta=%d, want 0", got)
		}
	})

	t.Run("IndexDocumentsMaxBytesTruncationParity", func(t *testing.T) {
		_, client, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{})
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "idx_trunc",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
				{Name: "ord_idx", Field: "ord", ValueType: collections.IndexValueInt64},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("idx_trunc")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		const total = 150 // > 64 so maxBytes truncation exercises multi-window chunking.
		ids := make([][]byte, total)
		docs := make([][]byte, total)
		for i := 0; i < total; i++ {
			id := fmt.Sprintf("row-%04d", i)
			// Varying document sizes to stress exact prefix byte accounting.
			pad := strings.Repeat("a", (i%7)*19)
			ids[i] = []byte(id)
			docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"grp":"same","ord":%d,"p":%q}`, id, i, pad))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		// Compute reference sequential truncation for exact parity.
		refIDs, _, err := col.FindByIndexValueLimit("grp_idx", "same", 500)
		if err != nil || len(refIDs) != total {
			t.Fatalf("FindByIndexValueLimit ref: len=%d err=%v", len(refIDs), err)
		}
		refDocs := make([][]byte, len(refIDs))
		prefixBytes := make([]int, len(refIDs)+1)
		for i, id := range refIDs {
			doc, found, gErr := col.GetInto(id, nil)
			if gErr != nil || !found {
				t.Fatalf("ref GetInto(%q): found=%v err=%v", id, found, gErr)
			}
			refDocs[i] = doc
			prefixBytes[i+1] = prefixBytes[i] + len(id) + len(doc)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		handle, err := client.OpenCollection(ctx, "idx_trunc")
		if err != nil {
			t.Fatalf("OpenCollection handle: %v", err)
		}
		ref := CollectionRef{Handle: handle, UseHandle: true}

		cases := []struct {
			name      string
			maxBytes  int
			wantKept  int
			wantTrunc bool
		}{
			{name: "smaller_than_first_doc", maxBytes: 1, wantKept: 0, wantTrunc: true},
			{name: "exact_1_doc", maxBytes: prefixBytes[1], wantKept: 1, wantTrunc: true},
			{name: "exact_5_docs", maxBytes: prefixBytes[5], wantKept: 5, wantTrunc: true},
			{name: "mid_6th_doc", maxBytes: prefixBytes[5] + 5, wantKept: 5, wantTrunc: true},
			{name: "across_window_80_docs", maxBytes: prefixBytes[80], wantKept: 80, wantTrunc: true},
			{name: "across_window_mid_81st", maxBytes: prefixBytes[80] + 7, wantKept: 80, wantTrunc: true},
			{name: "exact_all_docs", maxBytes: prefixBytes[total], wantKept: total, wantTrunc: false},
			{name: "larger_than_all_docs", maxBytes: prefixBytes[total] + 1024, wantKept: total, wantTrunc: false},
		}

		for _, tc := range cases {
			t.Run("lookup/"+tc.name, func(t *testing.T) {
				res, err := client.IndexLookupDocuments(ctx, ref, "grp_idx", "same", CursorLimits{
					MaxItems: 500,
					MaxBytes: tc.maxBytes,
				})
				if err != nil {
					t.Fatalf("IndexLookupDocuments(%s): %v", tc.name, err)
				}
				if len(res.IDs) != tc.wantKept || len(res.Docs) != tc.wantKept || res.Truncated != tc.wantTrunc {
					t.Fatalf("lookup %s: kept=%d/%d truncated=%v, want %d/%d/%v",
						tc.name, len(res.IDs), len(res.Docs), res.Truncated, tc.wantKept, tc.wantKept, tc.wantTrunc)
				}
				for i := 0; i < tc.wantKept; i++ {
					if !bytes.Equal(res.IDs[i], refIDs[i]) || !bytes.Equal(res.Docs[i], refDocs[i]) {
						t.Fatalf("lookup %s idx=%d mismatch: got id=%q want %q", tc.name, i, res.IDs[i], refIDs[i])
					}
				}
			})
			t.Run("range/"+tc.name, func(t *testing.T) {
				res, err := client.IndexRangeDocuments(ctx, ref, "ord_idx", IndexRange{
					Lower:          Scalar{Value: int64(0)},
					LowerInclusive: true,
					Upper:          Scalar{Value: int64(total - 1)},
					UpperInclusive: true,
					Limit:          500,
					MaxBytes:       tc.maxBytes,
				})
				if err != nil {
					t.Fatalf("IndexRangeDocuments(%s): %v", tc.name, err)
				}
				if len(res.IDs) != tc.wantKept || len(res.Docs) != tc.wantKept || res.Truncated != tc.wantTrunc {
					t.Fatalf("range %s: kept=%d/%d truncated=%v, want %d/%d/%v",
						tc.name, len(res.IDs), len(res.Docs), res.Truncated, tc.wantKept, tc.wantKept, tc.wantTrunc)
				}
				for i := 0; i < tc.wantKept; i++ {
					if !bytes.Equal(res.IDs[i], refIDs[i]) || !bytes.Equal(res.Docs[i], refDocs[i]) {
						t.Fatalf("range %s idx=%d mismatch: got id=%q want %q", tc.name, i, res.IDs[i], refIDs[i])
					}
				}
			})
		}
	})

	t.Run("MaxByteVectorBytesRejection", func(t *testing.T) {
		_, client, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{
			Limits: iwire.Limits{MaxByteVectorBytes: 256},
		})
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "tight_limit",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("tight_limit")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		ids := make([][]byte, 10)
		docs := make([][]byte, 10)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("d-%02d", i))
			docs[i] = []byte(fmt.Sprintf(`{"grp":"all","p":"%s"}`, strings.Repeat("x", 40)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		handle, err := client.OpenCollection(ctx, "tight_limit")
		if err != nil {
			t.Fatalf("OpenCollection handle: %v", err)
		}
		if _, _, err := client.GetManyHandle(ctx, handle, ids); !isRemoteError(err, iwire.ErrResourceExhausted) {
			t.Fatalf("GetMany over MaxByteVectorBytes err=%v want ErrResourceExhausted", err)
		}
		if _, err := client.IndexLookupDocuments(ctx, CollectionRef{Handle: handle, UseHandle: true}, "grp_idx", "all", CursorLimits{MaxItems: 20}); !isRemoteError(err, iwire.ErrResourceExhausted) {
			t.Fatalf("IndexLookupDocuments over MaxByteVectorBytes err=%v want ErrResourceExhausted", err)
		}
		// Subset that fits within 256 bytes succeeds cleanly even after rejection (verifies scratch hygiene).
		fitDocs, fitPresent, err := client.GetManyHandle(ctx, handle, ids[:3])
		if err != nil || len(fitDocs) != 3 || !fitPresent[0] || !fitPresent[2] {
			t.Fatalf("GetMany fitting subset after limit err: docs=%d present=%v err=%v", len(fitDocs), fitPresent, err)
		}
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		server, _, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{})
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "cancel_col",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("cancel_col")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		ids := [][]byte{[]byte("c1"), []byte("c2"), []byte("c3")}
		docs := [][]byte{
			[]byte(`{"grp":"g","n":1}`),
			[]byte(`{"grp":"g","n":2}`),
			[]byte(`{"grp":"g","n":3}`),
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		state := benchmarkConnState()
		handle := benchmarkAddCollectionHandle(t, state, server, "cancel_col", col)

		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()

		getManyReq, err := appendGetManyRequestBodyRef(nil, "", handle, true, ids)
		if err != nil {
			t.Fatalf("appendGetManyRequestBodyRef: %v", err)
		}
		if _, err := cb134DispatchWithContext(cancelCtx, server, state, getManyReq); err == nil {
			t.Fatal("expected error for cancelled ctx on GetMany")
		} else if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "canceled") {
			t.Fatalf("GetMany cancelled ctx err=%v, want canceled error", err)
		}

		lookupReq, err := appendIndexLookupDocumentsRequestBody(nil, CollectionRef{Handle: handle, UseHandle: true}, "grp_idx", "g", CursorLimits{MaxItems: 10}, ReadOptions{})
		if err != nil {
			t.Fatalf("appendIndexLookupDocumentsRequestBody: %v", err)
		}
		if _, err := cb134DispatchWithContext(cancelCtx, server, state, lookupReq); err == nil {
			t.Fatal("expected error for cancelled ctx on IndexLookupDocuments")
		} else if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "canceled") {
			t.Fatalf("IndexLookupDocuments cancelled ctx err=%v, want canceled error", err)
		}

		rangeReq, err := appendIndexRangeDocumentsRequestBody(nil, CollectionRef{Handle: handle, UseHandle: true}, "grp_idx", IndexRange{
			Lower:          Scalar{Value: "a"},
			LowerInclusive: true,
			Upper:          Scalar{Value: "z"},
			UpperInclusive: true,
			Limit:          10,
		}, ReadOptions{})
		if err != nil {
			t.Fatalf("appendIndexRangeDocumentsRequestBody: %v", err)
		}
		if _, err := cb134DispatchWithContext(cancelCtx, server, state, rangeReq); err == nil {
			t.Fatal("expected error for cancelled ctx on IndexRangeDocuments")
		} else if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "canceled") {
			t.Fatalf("IndexRangeDocuments cancelled ctx err=%v, want canceled error", err)
		}

		// Controlled post-dispatch cancellation: allow BOTH handleRequest's
		// entry ctx.Err() guard (call 1) and the read handler's entry guard
		// (call 2) to pass, cancelling on call 3 inside collection.GetManyView.
		// Verify negative control (context.Background()) succeeds so this test
		// genuinely fails if any handler stops forwarding ctx to GetManyView.
		for _, tc := range []struct {
			name string
			req  []byte
		}{
			{name: "GetMany", req: getManyReq},
			{name: "IndexLookupDocuments", req: lookupReq},
			{name: "IndexRangeDocuments", req: rangeReq},
		} {
			if _, err := cb134DispatchWithContext(context.Background(), server, state, tc.req); err != nil {
				t.Fatalf("%s: negative control (context.Background) failed: %v", tc.name, err)
			}
			delayedCtx := &cb134AfterNErrCtx{Context: context.Background(), allow: 2}
			if _, err := cb134DispatchWithContext(delayedCtx, server, state, tc.req); err == nil {
				t.Fatalf("%s: expected cancellation error inside GetManyView (Err calls=%d)", tc.name, delayedCtx.calls.Load())
			} else if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "canceled") {
				t.Fatalf("%s: delayed cancelled ctx err=%v, want canceled error", tc.name, err)
			}
			if got := delayedCtx.calls.Load(); got < 3 {
				t.Fatalf("%s: expected >=3 ctx.Err() checks (handleRequest + handler + GetManyView), got %d", tc.name, got)
			}
		}
	})

	t.Run("MaxBytesStagingCapAndUnreadSuffixError", func(t *testing.T) {
		server, client, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{})
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "prefix_cap_col",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("prefix_cap_col")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Seed 32 large docs (~2 KiB each = ~64 KiB window) in one index group
		// so a tiny MaxBytes budget exercises staging-cap fallback to ordered GetInto.
		largePayload := strings.Repeat("x", 2048)
		bigIDs := make([][]byte, 32)
		bigDocs := make([][]byte, 32)
		for i := 0; i < 32; i++ {
			id := fmt.Sprintf("big-%03d", i)
			bigIDs[i] = []byte(id)
			bigDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"grp":"big","pad":%q}`, id, largePayload))
		}
		if _, err := col.InsertBatch(bigIDs, bigDocs); err != nil {
			t.Fatalf("InsertBatch big: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush big: %v", err)
		}

		ctx := context.Background()
		ref := CollectionRef{Name: "prefix_cap_col"}
		exactFirstBig := len(bigIDs[0]) + len(bigDocs[0])
		bigRes, err := client.IndexLookupDocuments(ctx, ref, "grp_idx", "big", CursorLimits{MaxItems: 32, MaxBytes: exactFirstBig})
		if err != nil {
			t.Fatalf("IndexLookupDocuments big cap: %v", err)
		}
		if !bigRes.Truncated || len(bigRes.IDs) != 1 || !bytes.Equal(bigRes.IDs[0], bigIDs[0]) || !bytes.Equal(bigRes.Docs[0], bigDocs[0]) {
			t.Fatalf("big cap result mismatch: truncated=%v ids=%q", bigRes.Truncated, bigRes.IDs)
		}

		// Verify unread-suffix primary read error preserves a valid MaxBytes
		// prefix: use an RLS ReadPredicate that errors only on err-002 so
		// GetManyView fails on the window and the ordered retry returns row 0
		// with Truncated=true (and exercises the RLS ordered-retry branch).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "corrupt_suffix_col",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection corrupt_suffix_col: %v", err)
		}
		corruptCol, err := mgr.OpenCollection("corrupt_suffix_col")
		if err != nil {
			t.Fatalf("OpenCollection corrupt_suffix_col: %v", err)
		}
		c0ID := []byte("err-001")
		c0Doc := []byte(`{"_id":"err-001","tenant_id":"t1","grp":"corrupt","v":"ok"}`)
		c1ID := []byte("err-002")
		c1Doc := []byte(`{"_id":"err-002","tenant_id":"t1","grp":"corrupt","v":"boom"}`)
		if _, err := corruptCol.InsertBatch([][]byte{c0ID, c1ID}, [][]byte{c0Doc, c1Doc}); err != nil {
			t.Fatalf("InsertBatch corrupt: %v", err)
		}
		if err := corruptCol.Flush(); err != nil {
			t.Fatalf("Flush corrupt: %v", err)
		}
		suffixBoom := errors.New("unread suffix primary read boom")
		corruptCol.SetRLSPolicy(collections.RLSPolicy{
			Enabled:     true,
			TenantField: "tenant_id",
			ReadPredicate: func(_ context.Context, _ collections.Principal, doc []byte) (bool, error) {
				if bytes.Contains(doc, []byte(`"v":"boom"`)) {
					return false, suffixBoom
				}
				return true, nil
			},
		})
		rlsCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1", SubjectID: "u1"})
		st := benchmarkConnState()
		// Sanity: reading both rows (MaxBytes large) must surface the error on err-002.
		if _, err := server.appendIndexDocumentsBody(rlsCtx, st, corruptCol, nil, [][]byte{c0ID, c1ID}, 4096, false, ReadMetadata{}); !errors.Is(err, suffixBoom) {
			t.Fatalf("expected suffixBoom when err-002 is within MaxBytes, got %v", err)
		}
		// With MaxBytes equal to row 0's exact size, row 0 must still be returned
		// with Truncated=true despite err-002 failing in the unread suffix.
		exactFirstCorrupt := len(c0ID) + len(c0Doc)
		body, err := server.appendIndexDocumentsBody(rlsCtx, st, corruptCol, nil, [][]byte{c0ID, c1ID}, exactFirstCorrupt, false, ReadMetadata{})
		if err != nil {
			t.Fatalf("appendIndexDocumentsBody exact prefix with failing suffix: %v", err)
		}
		secs, err := iwire.DecodeSections(body, server.limits)
		if err != nil {
			t.Fatalf("DecodeSections: %v", err)
		}
		rawIDs, ok, err := singletonSection(secs, iwire.SectionDocumentIDs)
		if err != nil || !ok {
			t.Fatalf("document_ids section ok=%v err=%v", ok, err)
		}
		gotIDs, err := decodeByteVectorBorrowed(rawIDs, server.limits)
		if err != nil {
			t.Fatalf("decode ids: %v", err)
		}
		rawDocs, ok, err := singletonSection(secs, iwire.SectionDocuments)
		if err != nil || !ok {
			t.Fatalf("documents section ok=%v err=%v", ok, err)
		}
		gotDocs, err := decodeByteVectorBorrowed(rawDocs, server.limits)
		if err != nil {
			t.Fatalf("decode docs: %v", err)
		}
		rawTrunc, ok, err := singletonSection(secs, iwire.SectionTruncated)
		if err != nil || !ok {
			t.Fatalf("truncated section ok=%v err=%v", ok, err)
		}
		if len(rawTrunc) != 1 {
			t.Fatalf("truncated len=%d want 1", len(rawTrunc))
		}
		gotTrunc := rawTrunc[0] != 0
		if !gotTrunc || len(gotIDs) != 1 || !bytes.Equal(gotIDs[0], c0ID) || len(gotDocs) != 1 || !bytes.Equal(gotDocs[0], c0Doc) {
			t.Fatalf("prefix result mismatch: truncated=%v ids=%q docs=%q", gotTrunc, gotIDs, gotDocs)
		}
	})

	t.Run("ConcurrentMutationsRace", func(t *testing.T) {
		server, _, mgr, _, cleanup := cb134OpenServerClient(t, ServerOptions{})
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "race_wire",
			Options: collections.CollectionOptions{
				DocumentFormat:                   collections.DocumentFormatJSON,
				BufferedIndexedWrites:            true,
				BufferedIndexedWriteMaxDocuments: 64,
				BufferedIndexedWriteMaxRootRuns:  64,
			},
			Indexes: []collections.IndexDefinition{
				{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("race_wire")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		const numKeys = 64
		seedIDs := make([][]byte, numKeys)
		seedDocs := make([][]byte, numKeys)
		for i := 0; i < numKeys; i++ {
			id := fmt.Sprintf("rw-%03d", i)
			seedIDs[i] = []byte(id)
			seedDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"grp":"g%d","v":%d}`, id, i%4, i))
		}
		if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
			t.Fatalf("InsertBatch seed: %v", err)
		}

		var stop atomic.Bool
		var wg sync.WaitGroup
		errCh := make(chan error, 8)

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer stop.Store(true)
			for iter := 0; iter < 100; iter++ {
				idx := iter % numKeys
				id := seedIDs[idx]
				switch iter % 3 {
				case 0, 1:
					doc := []byte(fmt.Sprintf(`{"_id":%q,"grp":"g%d","v":%d}`, string(id), idx%4, 1000+iter))
					if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) {
						return doc, true, nil
					}); err != nil {
						errCh <- fmt.Errorf("Update: %w", err)
						return
					}
				case 2:
					if _, err := col.DeleteDocument(id); err != nil {
						errCh <- fmt.Errorf("DeleteDocument: %w", err)
						return
					}
					doc := []byte(fmt.Sprintf(`{"_id":%q,"grp":"g%d","v":%d}`, string(id), idx%4, 2000+iter))
					if _, err := col.InsertBatch([][]byte{id}, [][]byte{doc}); err != nil && !errors.Is(err, collections.ErrDocumentExists) {
						errCh <- fmt.Errorf("InsertBatch: %w", err)
						return
					}
				}
			}
			stop.Store(true)
		}()

		for r := 0; r < 3; r++ {
			wg.Add(1)
			go func(readerID int) {
				defer wg.Done()
				ctx := context.Background()
				client, clientCleanup, err := NewInProcessClient(ctx, server)
				if err != nil {
					errCh <- fmt.Errorf("reader %d NewInProcessClient: %w", readerID, err)
					return
				}
				defer func() { _ = clientCleanup() }()
				handle, err := client.OpenCollection(ctx, "race_wire")
				if err != nil {
					errCh <- fmt.Errorf("reader %d OpenCollection: %w", readerID, err)
					return
				}
				batch := make([][]byte, 16)
				for i := range batch {
					batch[i] = seedIDs[(readerID*5+i*3)%numKeys]
				}
				for iter := 0; !stop.Load() || iter < 10; iter++ {
					if iter%2 == 0 {
						docs, present, err := client.GetManyHandle(ctx, handle, batch)
						if err != nil {
							errCh <- fmt.Errorf("reader %d GetMany: %w", readerID, err)
							return
						}
						for i, p := range present {
							if p && (len(docs[i]) < 2 || docs[i][0] != '{' || docs[i][len(docs[i])-1] != '}') {
								errCh <- fmt.Errorf("reader %d corrupt doc %q", readerID, docs[i])
								return
							}
						}
					} else {
						res, err := client.IndexLookupDocuments(ctx, CollectionRef{Handle: handle, UseHandle: true}, "grp_idx", fmt.Sprintf("g%d", readerID%4), CursorLimits{MaxItems: 32, MaxBytes: 4096})
						if err != nil {
							errCh <- fmt.Errorf("reader %d IndexLookupDocuments: %w", readerID, err)
							return
						}
						for _, d := range res.Docs {
							if len(d) < 2 || d[0] != '{' || d[len(d)-1] != '}' {
								errCh <- fmt.Errorf("reader %d corrupt index doc %q", readerID, d)
								return
							}
						}
					}
				}
			}(r)
		}

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	})
}

type cb134AfterNErrCtx struct {
	context.Context
	allow int32
	calls atomic.Int32
}

func (c *cb134AfterNErrCtx) Err() error {
	if c.calls.Add(1) <= c.allow {
		return nil
	}
	return context.Canceled
}
