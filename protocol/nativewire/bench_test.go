package nativewire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	iwire "treedb.dev/internal/nativewire"
)

func BenchmarkNativewireCollectionInsertBatch(b *testing.B) {
	const batchSize = 32
	b.Run("direct_collection", func(b *testing.B) {
		_, col, _, cleanup := benchmarkCollection(b)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			ids, docs := benchmarkStoredBatch(i*batchSize, batchSize)
			b.StartTimer()
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
	b.Run("native_wire_inproc", func(b *testing.B) {
		mgr, _, db, cleanup := benchmarkCollection(b)
		defer cleanup()
		server := NewServer(ServerOptions{Collections: mgr, Backend: db})
		defer server.Close()
		ctx := context.Background()
		client, clientCleanup, err := NewInProcessClient(ctx, server)
		if err != nil {
			b.Fatalf("NewInProcessClient: %v", err)
		}
		defer func() { _ = clientCleanup() }()
		handle, err := client.OpenCollection(ctx, "bench")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			ids, docs := benchmarkStoredBatch(i*batchSize, batchSize)
			b.StartTimer()
			if _, err := client.InsertBatchHandle(ctx, handle, collections.DocumentFormatJSON, ids, docs, AckVisible); err != nil {
				b.Fatalf("InsertBatch native: %v", err)
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
	b.Run("native_wire_inproc_no_result", func(b *testing.B) {
		mgr, _, db, cleanup := benchmarkCollection(b)
		defer cleanup()
		server := NewServer(ServerOptions{Collections: mgr, Backend: db})
		defer server.Close()
		ctx := context.Background()
		client, clientCleanup, err := NewInProcessClient(ctx, server)
		if err != nil {
			b.Fatalf("NewInProcessClient: %v", err)
		}
		defer func() { _ = clientCleanup() }()
		handle, err := client.OpenCollection(ctx, "bench")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			ids, docs := benchmarkStoredBatch(i*batchSize, batchSize)
			b.StartTimer()
			if err := client.InsertBatchHandleNoResult(ctx, handle, collections.DocumentFormatJSON, ids, docs, AckVisible); err != nil {
				b.Fatalf("InsertBatch native no-result: %v", err)
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
	b.Run("native_wire_direct_dispatch", func(b *testing.B) {
		mgr, col, db, cleanup := benchmarkCollection(b)
		defer cleanup()
		server := NewServer(ServerOptions{Collections: mgr, Backend: db})
		defer server.Close()
		state := benchmarkConnState()
		handle := benchmarkAddCollectionHandle(b, state, server, "bench", col)
		var sink benchmarkFrameSink
		var sectionBuf [4]iwire.Section
		requestBody := make([]byte, 0, 4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			ids, docs := benchmarkStoredBatch(i*batchSize, batchSize)
			guard := benchmarkMutationGuard(b, server, "insert_batch", i)
			b.StartTimer()
			var err error
			requestBody, err = appendInsertBatchRequestBodyRefFlags(requestBody[:0], "", handle, true, collections.DocumentFormatJSON, ids, docs, AckVisible, 0, guard)
			if err != nil {
				b.Fatalf("append insert request: %v", err)
			}
			response := benchmarkDispatchRequest(b, server, state, &sink, requestBody)
			sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, server.limits)
			if err != nil {
				b.Fatalf("decode insert response: %v", err)
			}
			rawIDs, ok, err := singletonSection(sections, iwire.SectionDocumentIDs)
			if err != nil {
				b.Fatalf("insert response document_ids: %v", err)
			}
			if !ok {
				b.Fatalf("insert response missing document_ids")
			}
			if _, err := decodeByteVectorBorrowed(rawIDs, server.limits); err != nil {
				b.Fatalf("decode insert ids: %v", err)
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
	b.Run("native_wire_direct_dispatch_no_result", func(b *testing.B) {
		mgr, col, db, cleanup := benchmarkCollection(b)
		defer cleanup()
		server := NewServer(ServerOptions{Collections: mgr, Backend: db})
		defer server.Close()
		state := benchmarkConnState()
		handle := benchmarkAddCollectionHandle(b, state, server, "bench", col)
		var sink benchmarkFrameSink
		requestBody := make([]byte, 0, 4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			ids, docs := benchmarkStoredBatch(i*batchSize, batchSize)
			guard := benchmarkMutationGuard(b, server, "insert_batch", i)
			b.StartTimer()
			var err error
			requestBody, err = appendInsertBatchRequestBodyRefFlags(requestBody[:0], "", handle, true, collections.DocumentFormatJSON, ids, docs, AckVisible, iwire.CommandFlagOmitResultIDs|iwire.CommandFlagOmitResponseMeta, guard)
			if err != nil {
				b.Fatalf("append insert request: %v", err)
			}
			_ = benchmarkDispatchRequest(b, server, state, &sink, requestBody)
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
}

func BenchmarkNativewireCollectionGetMany(b *testing.B) {
	const (
		docs      = 4096
		batchSize = 64
	)
	b.Run("direct_collection", func(b *testing.B) {
		_, col, _, cleanup := benchmarkCollection(b)
		defer cleanup()
		seedBenchmarkCollection(b, col, docs)
		ids := benchmarkStoredIDs(0, batchSize)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, id := range ids {
				if _, err := col.Get(id); err != nil {
					b.Fatalf("Get: %v", err)
				}
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
	b.Run("native_wire_inproc", func(b *testing.B) {
		mgr, col, db, cleanup := benchmarkCollection(b)
		defer cleanup()
		seedBenchmarkCollection(b, col, docs)
		server := NewServer(ServerOptions{Collections: mgr, Backend: db})
		defer server.Close()
		ctx := context.Background()
		client, clientCleanup, err := NewInProcessClient(ctx, server)
		if err != nil {
			b.Fatalf("NewInProcessClient: %v", err)
		}
		defer func() { _ = clientCleanup() }()
		handle, err := client.OpenCollection(ctx, "bench")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		ids := benchmarkStoredIDs(0, batchSize)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := client.GetManyHandle(ctx, handle, ids); err != nil {
				b.Fatalf("GetMany native: %v", err)
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})
	b.Run("native_wire_direct_dispatch", func(b *testing.B) {
		mgr, col, db, cleanup := benchmarkCollection(b)
		defer cleanup()
		seedBenchmarkCollection(b, col, docs)
		server := NewServer(ServerOptions{Collections: mgr, Backend: db})
		defer server.Close()
		state := benchmarkConnState()
		handle := benchmarkAddCollectionHandle(b, state, server, "bench", col)
		ids := benchmarkStoredIDs(0, batchSize)
		var sink benchmarkFrameSink
		var sectionBuf [4]iwire.Section
		requestBody := make([]byte, 0, 1024)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			requestBody, err = appendGetManyRequestBodyRef(requestBody[:0], "", handle, true, ids)
			if err != nil {
				b.Fatalf("append get_many request: %v", err)
			}
			response := benchmarkDispatchRequest(b, server, state, &sink, requestBody)
			sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, server.limits)
			if err != nil {
				b.Fatalf("decode get_many response: %v", err)
			}
			rawDocs, ok, err := singletonSection(sections, iwire.SectionDocuments)
			if err != nil {
				b.Fatalf("get_many response documents: %v", err)
			}
			if !ok {
				b.Fatalf("get_many response missing documents")
			}
			docs, err := decodeByteVectorBorrowed(rawDocs, server.limits)
			if err != nil {
				b.Fatalf("decode get_many docs: %v", err)
			}
			rawPresence, ok, err := singletonSection(sections, iwire.SectionPresenceBitmap)
			if err != nil {
				b.Fatalf("get_many response presence: %v", err)
			}
			if !ok {
				b.Fatalf("get_many response missing presence bitmap")
			}
			if _, err := decodePresenceBitmap(rawPresence, len(docs)); err != nil {
				b.Fatalf("decode presence bitmap: %v", err)
			}
		}
		b.ReportMetric(float64(b.N*batchSize), "docs_total")
	})

	// Explicit batch scaling across batch sizes 1, 8, 32, 128, 256 (checkpointed and buffered).
	batchSizes := []int{1, 8, 32, 128, 256}
	for _, mode := range []struct {
		name     string
		buffered bool
	}{
		{name: "checkpointed", buffered: false},
		{name: "buffered", buffered: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
			if err != nil {
				b.Fatalf("open db: %v", err)
			}
			mgr := collections.NewCollectionManager(db)
			defer func() {
				b.StopTimer()
				_ = mgr.Close()
				_ = db.Close()
			}()
			opts := collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}
			var idxs []collections.IndexDefinition
			if mode.buffered {
				opts.BufferedIndexedWrites = true
				opts.BufferedIndexedWriteMaxDocuments = docs * 4
				opts.BufferedIndexedWriteMaxRootRuns = docs * 4
				opts.DisableBufferedIndexedAsyncFlush = true
				idxs = []collections.IndexDefinition{{Name: "email_idx", Field: "email", ValueType: collections.IndexValueString}}
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "bench_gm",
				Options: opts,
				Indexes: idxs,
			}); err != nil {
				b.Fatalf("create collection: %v", err)
			}
			col, err := mgr.OpenCollection("bench_gm")
			if err != nil {
				b.Fatalf("open collection: %v", err)
			}
			seedBenchmarkCollection(b, col, docs)
			allIDs := benchmarkStoredIDs(0, docs)
			if mode.buffered {
				bufIDs, bufDocs := benchmarkStoredBatch(docs, 512)
				if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
					b.Fatalf("InsertBatch buffered: %v", err)
				}
				mixed := make([][]byte, 0, len(allIDs)+len(bufIDs))
				for i := 0; i < len(allIDs); i++ {
					if i < len(bufIDs) {
						mixed = append(mixed, bufIDs[i])
					}
					mixed = append(mixed, allIDs[i])
				}
				allIDs = mixed
			}

			server := NewServer(ServerOptions{Collections: mgr, Backend: db})
			defer server.Close()
			state := benchmarkConnState()
			handle := benchmarkAddCollectionHandle(b, state, server, "bench_gm", col)
			var sink benchmarkFrameSink
			var sectionBuf [4]iwire.Section

			for _, bs := range batchSizes {
				const numBatches = 32
				reqBodies := make([][]byte, numBatches)
				pos := 0
				for bi := 0; bi < numBatches; bi++ {
					ids := make([][]byte, bs)
					for j := 0; j < bs; j++ {
						ids[j] = allIDs[pos%len(allIDs)]
						pos += 37
					}
					body, err := appendGetManyRequestBodyRef(nil, "", handle, true, ids)
					if err != nil {
						b.Fatalf("append get_many request: %v", err)
					}
					reqBodies[bi] = body
				}

				b.Run(fmt.Sprintf("batch=%d/direct_dispatch", bs), func(b *testing.B) {
					beforeStats := mgr.StatsSnapshot()
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						response := benchmarkDispatchRequest(b, server, state, &sink, reqBodies[i%numBatches])
						sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, server.limits)
						if err != nil {
							b.Fatalf("decode get_many response: %v", err)
						}
						rawDocs, ok, err := singletonSection(sections, iwire.SectionDocuments)
						if err != nil || !ok {
							b.Fatalf("get_many response documents: ok=%v err=%v", ok, err)
						}
						if _, err := decodeByteVectorBorrowed(rawDocs, server.limits); err != nil {
							b.Fatalf("decode get_many docs: %v", err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*bs), "ns/key")
					if mode.buffered {
						afterStats := mgr.StatsSnapshot()
						if afterStats.IndexedFlushForcedDrains != beforeStats.IndexedFlushForcedDrains || afterStats.IndexedFlushCalls != beforeStats.IndexedFlushCalls {
							b.Fatalf("unexpected flush during buffered GetMany benchmark: forced=%d->%d calls=%d->%d",
								beforeStats.IndexedFlushForcedDrains, afterStats.IndexedFlushForcedDrains,
								beforeStats.IndexedFlushCalls, afterStats.IndexedFlushCalls)
						}
					}
				})
			}
		})
	}
}

func BenchmarkNativewireIndexLookupDocuments(b *testing.B) {
	batchSizes := []int{1, 8, 32, 128, 256}
	for _, mode := range []struct {
		name     string
		buffered bool
	}{
		{name: "checkpointed", buffered: false},
		{name: "buffered", buffered: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
			if err != nil {
				b.Fatalf("open db: %v", err)
			}
			mgr := collections.NewCollectionManager(db)
			defer func() {
				b.StopTimer()
				_ = mgr.Close()
				_ = db.Close()
			}()
			opts := collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}
			if mode.buffered {
				opts.BufferedIndexedWrites = true
				opts.BufferedIndexedWriteMaxDocuments = 4096
				opts.BufferedIndexedWriteMaxRootRuns = 4096
				opts.DisableBufferedIndexedAsyncFlush = true
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "bench_idx_docs",
				Options: opts,
				Indexes: []collections.IndexDefinition{
					{Name: "grp_idx", Field: "grp", ValueType: collections.IndexValueString},
				},
			}); err != nil {
				b.Fatalf("create collection: %v", err)
			}
			col, err := mgr.OpenCollection("bench_idx_docs")
			if err != nil {
				b.Fatalf("open collection: %v", err)
			}

			for _, bs := range batchSizes {
				grp := fmt.Sprintf("grp-%d", bs)
				ids := make([][]byte, bs)
				docs := make([][]byte, bs)
				for i := 0; i < bs; i++ {
					id := fmt.Sprintf("%s-%04d", grp, i)
					ids[i] = []byte(id)
					docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"grp":%q,"seq":%d,"payload":"0123456789abcdef0123456789abcdef"}`, id, grp, i))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch(%s): %v", grp, err)
				}
			}
			if !mode.buffered {
				if err := col.Flush(); err != nil {
					b.Fatalf("Flush: %v", err)
				}
			}

			server := NewServer(ServerOptions{Collections: mgr, Backend: db})
			defer server.Close()
			state := benchmarkConnState()
			handle := benchmarkAddCollectionHandle(b, state, server, "bench_idx_docs", col)
			ref := CollectionRef{Handle: handle, UseHandle: true}
			var sink benchmarkFrameSink
			var sectionBuf [6]iwire.Section

			for _, bs := range batchSizes {
				grp := fmt.Sprintf("grp-%d", bs)
				reqBody, err := appendIndexLookupDocumentsRequestBody(nil, ref, "grp_idx", grp, CursorLimits{MaxItems: bs + 16}, ReadOptions{})
				if err != nil {
					b.Fatalf("appendIndexLookupDocumentsRequestBody(%s): %v", grp, err)
				}
				b.Run(fmt.Sprintf("batch=%d/direct_dispatch", bs), func(b *testing.B) {
					beforeStats := mgr.StatsSnapshot()
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						response := benchmarkDispatchRequest(b, server, state, &sink, reqBody)
						sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, server.limits)
						if err != nil {
							b.Fatalf("decode index_lookup_docs response: %v", err)
						}
						if _, err := decodeDocumentsResult(sections, server.limits); err != nil {
							b.Fatalf("decodeDocumentsResult: %v", err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*bs), "ns/key")
					if mode.buffered {
						afterStats := mgr.StatsSnapshot()
						if afterStats.IndexedFlushForcedDrains != beforeStats.IndexedFlushForcedDrains || afterStats.IndexedFlushCalls != beforeStats.IndexedFlushCalls {
							b.Fatalf("unexpected flush during buffered index lookup benchmark: forced=%d->%d calls=%d->%d",
								beforeStats.IndexedFlushForcedDrains, afterStats.IndexedFlushForcedDrains,
								beforeStats.IndexedFlushCalls, afterStats.IndexedFlushCalls)
						}
					}
				})
			}
		})
	}
}

func BenchmarkNativewireRejectDuplicateIDs(b *testing.B) {
	for _, count := range []int{32, 128, 512} {
		ids := benchmarkStoredIDs(0, count)
		b.Run(fmt.Sprintf("%d_ids", count), func(b *testing.B) {
			if err := rejectDuplicateIDs(ids); err != nil {
				b.Fatalf("warm rejectDuplicateIDs: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := rejectDuplicateIDs(ids); err != nil {
					b.Fatalf("rejectDuplicateIDs: %v", err)
				}
			}
		})
	}
}

type benchmarkFrameSink struct {
	frame []byte
}

func benchmarkConnState() *connState {
	return &connState{id: 1, hello: true}
}

func (w *benchmarkFrameSink) Write(p []byte) (int, error) {
	w.frame = append(w.frame, p...)
	return len(p), nil
}

func benchmarkDispatchRequest(tb testing.TB, server *Server, state *connState, sink *benchmarkFrameSink, body []byte) []byte {
	tb.Helper()
	response, err := benchmarkDispatchRequestError(server, state, sink, body)
	if err != nil {
		tb.Fatal(err)
	}
	return response
}

func benchmarkDispatchRequestError(server *Server, state *connState, sink *benchmarkFrameSink, body []byte) ([]byte, error) {
	sink.frame = sink.frame[:0]
	header := iwire.Header{
		Version:   iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1},
		Type:      iwire.FrameRequest,
		RequestID: 1,
	}
	if err := server.handleFrame(context.Background(), sink, state, header, body); err != nil {
		return nil, fmt.Errorf("handleFrame: %w", err)
	}
	if len(sink.frame) < int(iwire.FrameHeaderLenV1) {
		return nil, fmt.Errorf("response frame too short: %d", len(sink.frame))
	}
	responseHeader, err := iwire.DecodeHeader(sink.frame[:iwire.FrameHeaderLenV1], server.limits)
	if err != nil {
		return nil, fmt.Errorf("decode response header: %w", err)
	}
	if responseHeader.Type == iwire.FrameError {
		return nil, fmt.Errorf("server returned error frame: %w", decodeWireError(sink.frame[iwire.FrameHeaderLenV1:], server.limits, false))
	}
	if responseHeader.Type != iwire.FrameResponse {
		return nil, fmt.Errorf("response type=%d want %d", responseHeader.Type, iwire.FrameResponse)
	}
	response := sink.frame[iwire.FrameHeaderLenV1:]
	if uint64(len(response)) != responseHeader.BodyLen {
		return nil, fmt.Errorf("response body len=%d want %d", len(response), responseHeader.BodyLen)
	}
	return response, nil
}

func benchmarkAddCollectionHandle(tb testing.TB, state *connState, server *Server, name string, col *collections.Collection) CollectionHandle {
	tb.Helper()
	handle, err := state.addCollectionHandle(name, col, server.maxCollectionHandles, server.maxCachedCollections)
	if err != nil {
		tb.Fatalf("add collection handle: %v", err)
	}
	return handle
}

func benchmarkCollection(tb testing.TB) (*collections.CollectionManager, *collections.Collection, *backenddb.DB, func()) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bench",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		_ = db.Close()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("bench")
	if err != nil {
		_ = db.Close()
		tb.Fatalf("open collection: %v", err)
	}
	return mgr, col, db, func() { _ = db.Close() }
}

func benchmarkMutationGuard(tb testing.TB, server *Server, command string, seq int) []iwire.Section {
	tb.Helper()
	version, err := server.currentCatalogVersion()
	if err != nil {
		tb.Fatalf("current catalog version: %v", err)
	}
	return []iwire.Section{
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte(fmt.Sprintf("bench/%s/%d", command, seq))},
		{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, version)},
	}
}

func seedBenchmarkCollection(tb testing.TB, col *collections.Collection, docs int) {
	tb.Helper()
	const batchSize = 256
	for start := 0; start < docs; start += batchSize {
		n := batchSize
		if docs-start < n {
			n = docs - start
		}
		ids, values := benchmarkStoredBatch(start, n)
		if _, err := col.InsertBatch(ids, values); err != nil {
			tb.Fatalf("seed InsertBatch: %v", err)
		}
	}
	if err := col.Flush(); err != nil {
		tb.Fatalf("seed Flush: %v", err)
	}
}

func benchmarkStoredBatch(start, count int) ([][]byte, [][]byte) {
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	for i := 0; i < count; i++ {
		id := benchmarkStoredID(start + i)
		ids[i] = []byte(id)
		docs[i] = []byte(fmt.Sprintf(`{"email":"%s@example.com","city":"hnl","age":%d}`, id, 18+((start+i)%67)))
	}
	return ids, docs
}

func benchmarkStoredIDs(start, count int) [][]byte {
	ids := make([][]byte, count)
	for i := 0; i < count; i++ {
		ids[i] = []byte(benchmarkStoredID(start + i))
	}
	return ids
}

func benchmarkStoredID(n int) string {
	return fmt.Sprintf("doc-%08d", n)
}

func BenchmarkNativewireReadPipeline(b *testing.B) {
	datasets := []struct {
		name     string
		docs     int
		padBytes int
	}{
		{name: "warm_16k", docs: 16384, padBytes: 0},
		{name: "large_64k", docs: 65536, padBytes: 960},
	}
	depths := []int{1, 8, 16, 32}
	connCounts := []int{1, 16}

	for _, ds := range datasets {
		b.Run(ds.name, func(b *testing.B) {
			db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
			if err != nil {
				b.Fatalf("open db: %v", err)
			}
			defer func() { _ = db.Close() }()
			mgr := collections.NewCollectionManager(db)
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: "pipe_bench",
				Options: collections.CollectionOptions{
					DocumentFormat: collections.DocumentFormatJSON,
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("pipe_bench")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}
			pad := ""
			if ds.padBytes > 0 {
				pad = string(bytes.Repeat([]byte("p"), ds.padBytes))
			}
			const seedBatch = 1024
			allIDs := make([][]byte, ds.docs)
			seedIDs := make([][]byte, seedBatch)
			seedDocs := make([][]byte, seedBatch)
			for base := 0; base < ds.docs; base += seedBatch {
				n := min(seedBatch, ds.docs-base)
				for i := 0; i < n; i++ {
					id := []byte(benchmarkStoredID(base + i))
					allIDs[base+i] = id
					seedIDs[i] = id
					if pad != "" {
						seedDocs[i] = []byte(fmt.Sprintf(`{"id":"%s","pad":"%s"}`, id, pad))
					} else {
						seedDocs[i] = []byte(fmt.Sprintf(`{"email":"%s@example.com","city":"hnl","age":%d}`, id, 18+((base+i)%67)))
					}
				}
				if _, err := col.InsertBatch(seedIDs[:n], seedDocs[:n]); err != nil {
					b.Fatalf("seed InsertBatch: %v", err)
				}
			}
			if err := db.Checkpoint(); err != nil {
				b.Fatalf("Checkpoint: %v", err)
			}

			srv := NewServer(ServerOptions{Collections: mgr, Backend: db})
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				_ = srv.Close()
				b.Fatalf("listen tcp: %v", err)
			}
			serveCtx, serveCancel := context.WithCancel(context.Background())
			serveDone := make(chan struct{})
			go func() {
				defer close(serveDone)
				_ = srv.Serve(serveCtx, ln)
			}()
			defer func() {
				serveCancel()
				_ = ln.Close()
				_ = srv.Close()
				<-serveDone
			}()
			addr := ln.Addr().String()
			limits := srv.limits

			type benchPipeConn struct {
				conn            net.Conn
				reader          *bufio.Reader
				handle          CollectionHandle
				reqBuf          []byte
				body            []byte
				resp            []byte
				hdrBuf          [iwire.FrameHeaderLenV1]byte
				reqID           uint64
				deadlineRefresh int
			}

			dialBenchConn := func() *benchPipeConn {
				c, err := net.DialTimeout("tcp", addr, 5*time.Second)
				if err != nil {
					b.Fatalf("dial: %v", err)
				}
				if tc, ok := c.(*net.TCPConn); ok {
					_ = tc.SetNoDelay(true)
				}
				if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					_ = c.Close()
					b.Fatalf("set handshake deadline: %v", err)
				}
				bc := &benchPipeConn{
					conn:   c,
					reader: bufio.NewReaderSize(c, 64<<10),
					reqBuf: make([]byte, 0, 8192),
					body:   make([]byte, 0, 128),
					resp:   make([]byte, 0, 2048),
					reqID:  1,
				}
				if err := writeFrame(c, iwire.Header{Type: iwire.FrameHello, StreamID: 1, RequestID: bc.reqID}, nil); err != nil {
					_ = c.Close()
					b.Fatalf("hello: %v", err)
				}
				if hdr, _, err := readFrame(bc.reader, limits); err != nil || hdr.Type != iwire.FrameHelloOK {
					_ = c.Close()
					b.Fatalf("hello_ok: hdr=%+v err=%v", hdr, err)
				}
				bc.reqID++
				openBody, err := iwire.AppendSection(nil, iwire.Section{
					ID:    iwire.SectionCommandHeader,
					Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandOpenCollection, Version: 1}),
				})
				if err == nil {
					openBody, err = iwire.AppendSection(openBody, collectionNameRef("pipe_bench"))
				}
				if err != nil {
					_ = c.Close()
					b.Fatalf("open body: %v", err)
				}
				if err := writeFrame(c, iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: bc.reqID}, openBody); err != nil {
					_ = c.Close()
					b.Fatalf("open write: %v", err)
				}
				hdr, respBody, err := readFrame(bc.reader, limits)
				if err != nil || hdr.Type != iwire.FrameResponse {
					_ = c.Close()
					b.Fatalf("open resp: hdr=%+v err=%v", hdr, err)
				}
				sections, err := iwire.DecodeSections(respBody, limits)
				if err != nil {
					_ = c.Close()
					b.Fatalf("open sections: %v", err)
				}
				h, err := firstHandleFromResponse(sections)
				if err != nil {
					_ = c.Close()
					b.Fatalf("open handle: %v", err)
				}
				bc.handle = h
				return bc
			}

			runWave := func(bc *benchPipeConn, depth int, baseSeq uint64, reqIDs [][]byte) error {
				if bc.deadlineRefresh == 0 {
					if err := bc.conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
						return err
					}
					bc.deadlineRefresh = 256
				}
				bc.deadlineRefresh--
				bc.reqBuf = bc.reqBuf[:0]
				v1 := iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}
				for d := 0; d < depth; d++ {
					bc.reqID++
					idx := int(((baseSeq + uint64(d)) * 2654435761) & uint64(ds.docs-1))
					reqIDs[0] = allIDs[idx]
					var err error
					bc.body, err = appendGetManyRequestBodyRef(bc.body[:0], "", bc.handle, true, reqIDs)
					if err != nil {
						return err
					}
					bc.reqBuf, err = iwire.AppendHeader(bc.reqBuf, iwire.Header{
						Version:   v1,
						Type:      iwire.FrameRequest,
						StreamID:  1,
						RequestID: bc.reqID,
						BodyLen:   uint64(len(bc.body)),
					})
					if err != nil {
						return err
					}
					bc.reqBuf = append(bc.reqBuf, bc.body...)
				}
				if err := writeAll(bc.conn, bc.reqBuf); err != nil {
					return err
				}
				for d := 0; d < depth; d++ {
					hdr, respBody, err := readFrameIntoAdmissionWithHeaderV1(bc.reader, limits, bc.resp, &bc.hdrBuf, nil)
					if err != nil {
						return err
					}
					if hdr.Type != iwire.FrameResponse {
						return fmt.Errorf("unexpected response type %d", hdr.Type)
					}
					bc.resp = respBody[:0]
				}
				return nil
			}

			for _, conns := range connCounts {
				for _, depth := range depths {
					b.Run(fmt.Sprintf("conns=%d/depth=%d", conns, depth), func(b *testing.B) {
						clients := make([]*benchPipeConn, conns)
						for i := 0; i < conns; i++ {
							clients[i] = dialBenchConn()
						}
						defer func() {
							b.StopTimer()
							for _, c := range clients {
								_ = c.conn.Close()
							}
						}()

						// Warm connections before timing.
						warmIDs := make([][]byte, 1)
						for i := 0; i < conns; i++ {
							if err := runWave(clients[i], depth, uint64(i+1), warmIDs); err != nil {
								b.Fatalf("warm wave: %v", err)
							}
						}

						b.ReportAllocs()
						if conns == 1 {
							reqIDs := make([][]byte, 1)
							bc := clients[0]
							var seq uint64
							b.ResetTimer()
							for done := 0; done < b.N; {
								d := min(depth, b.N-done)
								if err := runWave(bc, d, seq, reqIDs); err != nil {
									b.Fatalf("runWave: %v", err)
								}
								seq += uint64(d)
								done += d
							}
							b.StopTimer()
							b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
							return
						}

						var next atomic.Int64
						var firstErrOnce sync.Once
						var firstErr error
						var wg sync.WaitGroup
						b.ResetTimer()
						for w := 0; w < conns; w++ {
							wg.Add(1)
							go func(workerID int) {
								defer wg.Done()
								bc := clients[workerID]
								reqIDs := make([][]byte, 1)
								for {
									end := int(next.Add(int64(depth)))
									start := end - depth
									if start >= b.N {
										return
									}
									d := depth
									if end > b.N {
										d = b.N - start
									}
									if err := runWave(bc, d, uint64(start+1), reqIDs); err != nil {
										firstErrOnce.Do(func() {
											firstErr = err
										})
										return
									}
								}
							}(w)
						}
						wg.Wait()
						b.StopTimer()
						if firstErr != nil {
							b.Fatalf("concurrent pipelined wave: %v", firstErr)
						}
						b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
					})
				}
			}
		})
	}
}
