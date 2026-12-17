package collections

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/internal/memtable"
)

func TestNativeCreateTextIndex_ExceedsCOWCapWithoutOOM(t *testing.T) {
	tmpSpy := t.TempDir()

	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{"command_wal_durable", treedb.ProfileCommandWALDurable},
		{"command_wal_relaxed", treedb.ProfileCommandWALRelaxed},
		{"no_wal_fast", treedb.ProfileNoWALFast},
	}

	// 1,600 docs * ~30 KB = ~48 MiB of raw text (> 32 MiB COW cap!).
	const (
		docCount   = 1600
		docBodyLen = 30 * 1024
	)
	vocab := make([]string, 2000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("word%04d", i)
	}
	rng := rand.New(rand.NewSource(20260451))
	var sb strings.Builder
	templates := make([]string, 16)
	for ti := range templates {
		sb.Reset()
		for sb.Len() < docBodyLen {
			if sb.Len() > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(vocab[rng.Intn(len(vocab))])
		}
		templates[ti] = sb.String()
	}

	for _, pf := range profiles {
		t.Run(pf.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsForSemantic(pf.profile, dir)
			// Tight 32 MiB COW cap (smaller than the 48 MiB corpus!).
			limits := memtable.DefaultCOWLimits()
			limits.MaxGenerationBytes = 16 << 20
			limits.MaxTotalBytes = 32 << 20
			limits.MaxRetiredBytes = 32 << 20
			limits.MaxInFlightBytes = 24 << 20
			opts.COWMemtableLimits = limits
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1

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

			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			const batchSize = 50
			for start := 0; start < docCount; start += batchSize {
				end := min(start+batchSize, docCount)
				ids := make([][]byte, 0, end-start)
				docs := make([][]byte, 0, end-start)
				for i := start; i < end; i++ {
					beacon := ""
					if i == 0 {
						beacon = " checkpointed_beacon"
					}
					if i == docCount-1 {
						beacon = " unflushed_cow_beacon"
					}
					ids = append(ids, []byte(fmt.Sprintf("doc-%05d", i)))
					docs = append(docs, []byte(fmt.Sprintf(`{"title":"t%d%s","body":%q}`, i, beacon, templates[i%len(templates)])))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
				}
				// Checkpoint partway through so we have BOTH physical baseRoot rows
				// AND unflushed pre-DDL COWRoot rows at CREATE TEXT INDEX time.
				if start == 1000 {
					if err := owner.Checkpoint(); err != nil {
						t.Fatalf("mid Checkpoint: %v", err)
					}
				}
			}

			def := TextIndexDefinition{
				Name:           "fts",
				Version:        TextIndexVersionV2,
				Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
				Analyzer:       TextAnalyzerSimple,
				StorePositions: true,
			}
			// Point TMPDIR at a read-only directory during CreateTextIndex so any
			// temporary spill-file creation fails immediately even if deleted
			// before CreateTextIndex returns.
			roTmp := t.TempDir()
			if err := os.Chmod(roTmp, 0o555); err != nil {
				t.Fatalf("Chmod(roTmp, 0555): %v", err)
			}
			t.Cleanup(func() { _ = os.Chmod(roTmp, 0o755) })
			t.Setenv("TMPDIR", roTmp)

			_, stats, err := col.CreateTextIndex(def)
			if err != nil {
				t.Fatalf("CreateTextIndex(%s) under 32 MiB COW cap: %v", pf.name, err)
			}
			if stats.DocumentsScanned != docCount {
				t.Fatalf("DocumentsScanned=%d want %d", stats.DocumentsScanned, docCount)
			}

			// Verify O(1) TextIndexStatus is ready and covers all documents under the 32 MiB COW cap.
			status, err := col.TextIndexStatus("fts")
			if err != nil {
				t.Fatalf("TextIndexStatus: %v", err)
			}
			if !status.Ready || status.LiveDocuments != docCount {
				t.Fatalf("TextIndexStatus=%+v want Ready=true LiveDocuments=%d", status, docCount)
			}

			// Verify both checkpointed and pre-DDL unflushed COW rows are searchable.
			for _, tc := range []struct {
				q      string
				wantID string
			}{
				{"checkpointed_beacon", "doc-00000"},
				{"unflushed_cow_beacon", fmt.Sprintf("doc-%05d", docCount-1)},
			} {
				resp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
					IndexName: "fts",
					Query:     tc.q,
					Operator:  TextSearchOperatorOR,
					TopK:      5,
				})
				if err != nil {
					t.Fatalf("SearchText(%s): %v", tc.q, err)
				}
				if len(resp.Results) != 1 || string(resp.Results[0].DocumentID) != tc.wantID {
					t.Fatalf("SearchText(%s) got=%v want [%s]", tc.q, resp.Results, tc.wantID)
				}
			}
		})
	}

	entries, err := os.ReadDir(tmpSpy)
	if err != nil {
		t.Fatalf("ReadDir(TMPDIR): %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 temp files in TMPDIR, found %d", len(entries))
	}
}

func TestNativeCreateTextIndex_CrashCutAndConcurrentDMLFuzz(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1}
	profiles := []treedb.Profile{treedb.ProfileCommandWALDurable, treedb.ProfileCommandWALRelaxed, treedb.ProfileNoWALFast}

	encodeDoc := func(t *testing.T, format DocumentFormat, raw []byte) []byte {
		t.Helper()
		if format == DocumentFormatTemplateV1 {
			enc, err := EncodeTemplateV1DocumentJSON(raw)
			if err != nil {
				t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
			}
			return enc
		}
		return raw
	}

	for _, format := range formats {
		for _, profile := range profiles {
			t.Run(fmt.Sprintf("%s/%s", format, profile), func(t *testing.T) {
				dir := t.TempDir()
				opts := treedb.OptionsForSemantic(profile, dir)
				opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1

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

				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "target", Options: CollectionOptions{DocumentFormat: format}}); err != nil {
					t.Fatalf("CreateCollection(target): %v", err)
				}
				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "sibling", Options: CollectionOptions{DocumentFormat: format}}); err != nil {
					t.Fatalf("CreateCollection(sibling): %v", err)
				}
				target, err := mgr.OpenCollection("target")
				if err != nil {
					t.Fatalf("OpenCollection(target): %v", err)
				}
				sibling, err := mgr.OpenCollection("sibling")
				if err != nil {
					t.Fatalf("OpenCollection(sibling): %v", err)
				}

				// Seed 60 docs (leave unflushed in COWRoot).
				seedIDs := make([][]byte, 60)
				seedDocs := make([][]byte, 60)
				for i := 0; i < 60; i++ {
					seedIDs[i] = []byte(fmt.Sprintf("seed-%03d", i))
					seedDocs[i] = encodeDoc(t, format, []byte(fmt.Sprintf(`{"title":"seed %d alpha","body":"initial corpus doc %d"}`, i, i)))
				}
				if _, err := target.InsertBatch(seedIDs, seedDocs); err != nil {
					t.Fatalf("seed InsertBatch: %v", err)
				}

				def := TextIndexDefinition{
					Name:           "fts",
					Version:        TextIndexVersionV2,
					Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
					Analyzer:       TextAnalyzerSimple,
					StorePositions: true,
				}

				// Concurrently run CREATE TEXT INDEX alongside:
				// - same-collection single & bulk DML (Insert, InsertBatch, Update, Delete)
				// - sibling-collection DML (must never block or error)
				// - concurrent SearchTextContext & TextIndexStatus & TextIndexStorageStats
				var wg sync.WaitGroup
				errCh := make(chan error, 8)
				stopReaders := make(chan struct{})

				// Worker 1: CREATE TEXT INDEX
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, _, e := target.CreateTextIndex(def); e != nil {
						errCh <- fmt.Errorf("CreateTextIndex: %w", e)
					}
					close(stopReaders)
				}()

				// Worker 2: same-collection single DML
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 10; i++ {
						id := []byte(fmt.Sprintf("conc-single-%02d", i))
						doc := encodeDoc(t, format, []byte(fmt.Sprintf(`{"title":"single %d beta","body":"concurrent single write"}`, i)))
						for retry := 0; retry < 16; retry++ {
							_, e := target.Insert(id, doc)
							if e == nil {
								break
							}
							if strings.Contains(e.Error(), "concurrent modification") && retry+1 < 16 {
								continue
							}
							errCh <- fmt.Errorf("same-col Insert(%d): %w", i, e)
							return
						}
					}
				}()

				// Worker 3: same-collection bulk DML
				wg.Add(1)
				go func() {
					defer wg.Done()
					for b := 0; b < 3; b++ {
						ids := make([][]byte, 8)
						docs := make([][]byte, 8)
						for j := 0; j < 8; j++ {
							ids[j] = []byte(fmt.Sprintf("conc-bulk-%d-%d", b, j))
							docs[j] = encodeDoc(t, format, []byte(fmt.Sprintf(`{"title":"bulk %d %d gamma","body":"concurrent bulk write"}`, b, j)))
						}
						for retry := 0; retry < 16; retry++ {
							_, e := target.InsertBatch(ids, docs)
							if e == nil {
								break
							}
							if strings.Contains(e.Error(), "concurrent modification") && retry+1 < 16 {
								continue
							}
							errCh <- fmt.Errorf("same-col InsertBatch(%d): %w", b, e)
							return
						}
					}
				}()

				// Worker 4: sibling-collection DML (unblocked)
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 15; i++ {
						id := []byte(fmt.Sprintf("sib-%02d", i))
						doc := encodeDoc(t, format, []byte(fmt.Sprintf(`{"title":"sib %d","body":"sibling payload"}`, i)))
						if _, e := sibling.Insert(id, doc); e != nil {
							errCh <- fmt.Errorf("sibling Insert(%d): %w", i, e)
							return
						}
					}
				}()

				// Worker 5: concurrent readers & status checks
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-stopReaders:
							return
						default:
							_, e := target.SearchTextContext(context.Background(), TextSearchOptions{
								IndexName: "fts",
								Query:     "alpha",
								Operator:  TextSearchOperatorOR,
								TopK:      5,
							})
							if e != nil && !strings.Contains(e.Error(), "not found") {
								errCh <- fmt.Errorf("concurrent SearchText: %w", e)
								return
							}
							_, e = target.TextIndexStatus("fts")
							if e != nil && !strings.Contains(e.Error(), "not found") {
								errCh <- fmt.Errorf("concurrent TextIndexStatus: %w", e)
								return
							}
						}
					}
				}()

				wg.Wait()
				close(errCh)
				for e := range errCh {
					t.Fatal(e)
				}

				// Verify storage integrity and search results cover all 60 + 10 + 24 = 94 docs!
				st, err := target.TextIndexStorageStats("fts")
				if err != nil {
					t.Fatalf("TextIndexStorageStats: %v", err)
				}
				if st.V2LiveDocuments != 94 {
					t.Fatalf("V2LiveDocuments=%d want 94", st.V2LiveDocuments)
				}
				for _, tc := range []struct {
					q         string
					wantCount int
				}{
					{"alpha", 60},
					{"beta", 10},
					{"gamma", 24},
				} {
					resp, err := target.SearchTextContext(context.Background(), TextSearchOptions{
						IndexName: "fts",
						Query:     tc.q,
						Operator:  TextSearchOperatorOR,
						TopK:      100,
					})
					if err != nil {
						t.Fatalf("SearchText(%s): %v", tc.q, err)
					}
					if len(resp.Results) != tc.wantCount {
						t.Fatalf("SearchText(%s) got=%d want %d", tc.q, len(resp.Results), tc.wantCount)
					}
				}

				// For ProfileCommandWALDurable, verify uncheckpointed abrupt crash-reopen replays cleanly.
				if profile == treedb.ProfileCommandWALDurable {
					// Add one more post-DDL write before crash snapshot.
					postDoc := encodeDoc(t, format, []byte(`{"title":"postcrash delta","body":"survives replay"}`))
					if _, err := target.Insert([]byte("post-1"), postDoc); err != nil {
						t.Fatalf("post Insert: %v", err)
					}
					crashDir := t.TempDir()
					copyDirTreeForCrashTest(t, dir, crashDir)
					crashOpts := treedb.OptionsForSemantic(profile, crashDir)
					crashOpts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
					crashOwner, err := treedb.Open(crashOpts)
					if err != nil {
						t.Fatalf("crash reopen treedb.Open: %v", err)
					}
					t.Cleanup(func() { _ = crashOwner.Close() })
					crashBackend, err := crashOwner.NativeSemanticBackend()
					if err != nil {
						t.Fatalf("crash reopen NativeSemanticBackend: %v", err)
					}
					crashMgr := NewCollectionManager(crashBackend)
					t.Cleanup(func() { _ = crashMgr.Close() })
					crashCol, err := crashMgr.OpenCollection("target")
					if err != nil {
						t.Fatalf("crash reopen OpenCollection: %v", err)
					}
					resp, err := crashCol.SearchTextContext(context.Background(), TextSearchOptions{
						IndexName: "fts",
						Query:     "postcrash",
						Operator:  TextSearchOperatorOR,
						TopK:      5,
					})
					if err != nil || len(resp.Results) != 1 || string(resp.Results[0].DocumentID) != "post-1" {
						t.Fatalf("crash reopen SearchText(postcrash): err=%v results=%v", err, resp.Results)
					}
					seedResp, err := crashCol.SearchTextContext(context.Background(), TextSearchOptions{
						IndexName: "fts",
						Query:     "alpha",
						Operator:  TextSearchOperatorOR,
						TopK:      100,
					})
					if err != nil || len(seedResp.Results) != len(seedIDs) {
						t.Fatalf("crash reopen SearchText(alpha): err=%v count=%d want=%d", err, len(seedResp.Results), len(seedIDs))
					}
				}
			})
		}
	}
}

func runNativeWikipediaQualification(b *testing.B, docCount int) {
	const docBodyLen = 30 * 1024 // ~30 KB per article
	vocab := make([]string, 20000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("term%05d", i)
	}
	rng := rand.New(rand.NewSource(20260451))
	zipf := rand.NewZipf(rng, 1.15, 1.0, uint64(len(vocab)-1))

	const numTemplates = 64
	templates := make([]string, numTemplates)
	var sb strings.Builder
	for ti := 0; ti < numTemplates; ti++ {
		sb.Reset()
		for sb.Len() < docBodyLen {
			if sb.Len() > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(vocab[zipf.Uint64()])
		}
		templates[ti] = sb.String()
	}

	tmpSpy := b.TempDir()
	b.Setenv("TMPDIR", tmpSpy)

	b.ReportAllocs()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		dir := b.TempDir()
		opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()

		owner, err := treedb.Open(opts)
		if err != nil {
			b.Fatalf("treedb.Open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			b.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wiki"}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("wiki")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}

		// Phase (a): Document ingest
		ingestStart := time.Now()
		var totalRawBytes int64
		const batchSize = 100
		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		idBufs := make([][]byte, batchSize)
		docBufs := make([][]byte, batchSize)
		for start := 0; start < docCount; start += batchSize {
			end := min(start+batchSize, docCount)
			n := end - start
			for k := 0; k < n; k++ {
				i := start + k
				idBufs[k] = fmt.Appendf(idBufs[k][:0], "wiki-%06d", i)
				body := templates[i%numTemplates]
				title := fmt.Sprintf("Article %d %s %s", i, vocab[i%500], vocab[(i*7)%2000])
				dbuf := docBufs[k][:0]
				dbuf = append(dbuf, `{"title":"`...)
				dbuf = append(dbuf, title...)
				dbuf = append(dbuf, `","body":"`...)
				dbuf = append(dbuf, body...)
				dbuf = append(dbuf, `"}`...)
				docBufs[k] = dbuf
				totalRawBytes += int64(len(title) + len(body))
				ids[k] = idBufs[k]
				docs[k] = docBufs[k]
			}
			if _, err := col.InsertBatch(ids[:n], docs[:n]); err != nil {
				b.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
			}
			// Periodically checkpoint large ingests so Phase (a) does not
			// accumulate the entire 300-600 MB corpus in uncommitted COW memory
			// before Phase (b) CREATE TEXT INDEX begins.
			if end%2500 == 0 && end < docCount {
				if err := owner.Checkpoint(); err != nil {
					b.Fatalf("Checkpoint during ingest[%d]: %v", end, err)
				}
			}
		}
		ids, docs, idBufs, docBufs = nil, nil, nil, nil
		if err := owner.Checkpoint(); err != nil {
			b.Fatalf("Checkpoint after ingest: %v", err)
		}
		ingestElapsed := time.Since(ingestStart)

		runtime.GC()
		runtime.GC()
		debug.FreeOSMemory()
		var baseMem runtime.MemStats
		runtime.ReadMemStats(&baseMem)
		var peakHeapAlloc atomic.Uint64
		peakHeapAlloc.Store(baseMem.HeapAlloc)
		var peakHeapInuse atomic.Uint64
		peakHeapInuse.Store(baseMem.HeapInuse)
		var peakRSSBytes atomic.Uint64
		if rss := currentProcessRSSBytes(); rss > 0 {
			peakRSSBytes.Store(rss)
		}
		stopSample := make(chan struct{})
		sampleDone := make(chan struct{})
		go func() {
			defer close(sampleDone)
			ticker := time.NewTicker(25 * time.Millisecond)
			defer ticker.Stop()
			var m runtime.MemStats
			updateMax := func(dst *atomic.Uint64, v uint64) {
				for {
					cur := dst.Load()
					if v <= cur || dst.CompareAndSwap(cur, v) {
						break
					}
				}
			}
			for {
				select {
				case <-stopSample:
					return
				case <-ticker.C:
					runtime.ReadMemStats(&m)
					updateMax(&peakHeapAlloc, m.HeapAlloc)
					updateMax(&peakHeapInuse, m.HeapInuse)
					if rss := currentProcessRSSBytes(); rss > 0 {
						updateMax(&peakRSSBytes, rss)
					}
				}
			}
		}()

		// Phase (b): CREATE TEXT INDEX (Exact Seal)
		def := TextIndexDefinition{
			Name:           "fts",
			Version:        TextIndexVersionV2,
			Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:       TextAnalyzerSimple,
			StorePositions: true,
		}
		ddlStart := time.Now()
		b.StartTimer()
		_, stats, err := col.CreateTextIndex(def)
		b.StopTimer()
		ddlElapsed := time.Since(ddlStart)
		close(stopSample)
		<-sampleDone
		if err != nil {
			b.Fatalf("CreateTextIndex(%d docs): %v", docCount, err)
		}

		// Phase (c): 300 default-options 1-5 word Zipf MATCH ... LIMIT 10 queries
		queryStart := time.Now()
		qRng := rand.New(rand.NewSource(99451))
		for q := 0; q < 300; q++ {
			nTerms := 1 + (q % 5)
			terms := make([]string, nTerms)
			for ti := 0; ti < nTerms; ti++ {
				terms[ti] = vocab[qRng.Intn(200)]
			}
			op := TextSearchOperatorOR
			if q%3 == 0 {
				op = TextSearchOperatorAND
			}
			resp, err := col.SearchTextContext(context.Background(), TextSearchOptions{
				IndexName:  "fts",
				Query:      strings.Join(terms, " "),
				Operator:   op,
				TopK:       10,
				ResultMode: TextSearchResultModeScoreOnly,
			})
			if err != nil {
				b.Fatalf("MATCH[%d] (%s %s): %v", q, op, strings.Join(terms, " "), err)
			}
			if op == TextSearchOperatorOR && len(resp.Results) == 0 {
				b.Fatalf("MATCH[%d] OR returned 0 results", q)
			}
		}
		queryElapsed := time.Since(queryStart)

		b.ReportMetric(ingestElapsed.Seconds(), "ingest_s")
		b.ReportMetric(ddlElapsed.Seconds(), "ddl_s")
		b.ReportMetric((float64(totalRawBytes)/(1024*1024))/ddlElapsed.Seconds(), "ddl_MB/s")
		b.ReportMetric(float64(queryElapsed.Microseconds())/300.0, "match_avg_us")
		b.ReportMetric(float64(peakHeapAlloc.Load())/(1024*1024), "ddl_peak_heap_alloc_MiB")
		b.ReportMetric(float64(peakHeapInuse.Load())/(1024*1024), "ddl_peak_heap_inuse_MiB")
		if rss := peakRSSBytes.Load(); rss > 0 {
			b.ReportMetric(float64(rss)/(1024*1024), "ddl_peak_rss_MiB")
		}
		b.ReportMetric(float64(stats.V2PostingBlocks), "posting_blocks")

		tmpEntries, err := os.ReadDir(tmpSpy)
		if err != nil {
			b.Fatalf("ReadDir(TMPDIR): %v", err)
		}
		if len(tmpEntries) != 0 {
			b.Fatalf("expected 0 temp files in TMPDIR, found %d", len(tmpEntries))
		}

		_ = mgr.Close()
		_ = owner.Close()
	}
}

// TestNativeCreateTextIndex_RolloverFenceAndReadViewBarrier verifies that:
//  1. When pre-DDL primary rows remain unflushed and Exact Seal triggers
//     prepareNativeEngineRollover, the collection-level pendingTextBackfill
//     fence is preserved on the rollover successor until PrepareHandoff.
//  2. Concurrent OpenCollectionReadView + SearchTextAtReadView callers are
//     fenced before pinning a snapshot containing unmaterialized text domains.
func TestNativeCreateTextIndex_RolloverFenceAndReadViewBarrier(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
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

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rollover_fence"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rollover_sibling"}); err != nil {
		t.Fatalf("CreateCollection sibling: %v", err)
	}
	col, err := mgr.OpenCollection("rollover_fence")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	sibling, err := mgr.OpenCollection("rollover_sibling")
	if err != nil {
		t.Fatalf("OpenCollection sibling: %v", err)
	}

	// Keep 200 primary documents unflushed in COW so Exact Seal MUST rotate
	// the collection via prepareNativeEngineRollover before materialization.
	const numDocs = 200
	ids := make([][]byte, numDocs)
	docs := make([][]byte, numDocs)
	bodyPad := strings.Repeat("alpha beta gamma delta ", 64)
	for i := 0; i < numDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"title":"rollover %d","body":"%s"}`, i, bodyPad))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	def := TextIndexDefinition{
		Name:           "fts",
		Version:        TextIndexVersionV2,
		Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
		Analyzer:       TextAnalyzerSimple,
		StorePositions: true,
	}

	// Deterministically hold PrepareBuild after rollover and before handoff so
	// both foreground SearchText and OpenCollectionReadView are proven to hit
	// the collection-level pendingTextBackfill fence (and sibling DML is proven
	// not to block).
	buildEntered := make(chan struct{})
	releaseBuild := make(chan struct{})
	var enterOnce sync.Once
	hook := func() {
		enterOnce.Do(func() { close(buildEntered) })
		<-releaseBuild
	}
	testHookBeforeNativePendingTextBuild.Store(&hook)
	t.Cleanup(func() {
		testHookBeforeNativePendingTextBuild.Store(nil)
		select {
		case <-releaseBuild:
		default:
			close(releaseBuild)
		}
	})

	ddlErrCh := make(chan error, 1)
	go func() {
		_, _, err := col.CreateTextIndex(def)
		ddlErrCh <- err
	}()

	// Wait until Exact Seal has installed logical DDL, rotated the collection
	// via prepareNativeEngineRollover, and entered PrepareBuild.
	<-buildEntered

	// Sibling collection writes must complete unblocked while build is held.
	if _, err := sibling.Insert([]byte("sib-during-build"), []byte(`{"title":"sibling","body":"unblocked"}`)); err != nil {
		t.Fatalf("sibling Insert while build held: %v", err)
	}

	searchDone := make(chan error, 1)
	go func() {
		resp, err := col.SearchText(TextSearchOptions{
			IndexName:  "fts",
			Query:      "alpha",
			TopK:       5,
			ResultMode: TextSearchResultModeScoreOnly,
		})
		if err != nil {
			searchDone <- fmt.Errorf("SearchText during rollover: %w", err)
			return
		}
		if len(resp.Results) != 5 {
			searchDone <- fmt.Errorf("SearchText got %d results, want 5", len(resp.Results))
			return
		}
		searchDone <- nil
	}()

	viewDone := make(chan error, 1)
	go func() {
		view, err := col.OpenCollectionReadView()
		if err != nil {
			viewDone <- fmt.Errorf("OpenCollectionReadView: %w", err)
			return
		}
		resp, err := col.searchTextAtReadView(TextSearchOptions{
			IndexName:  "fts",
			Query:      "alpha",
			TopK:       5,
			ResultMode: TextSearchResultModeScoreOnly,
		}, 0, view)
		closeErr := view.Close()
		if closeErr != nil {
			viewDone <- fmt.Errorf("view.Close: %w", closeErr)
			return
		}
		if err != nil {
			viewDone <- fmt.Errorf("searchTextAtReadView during rollover: %w", err)
			return
		}
		if len(resp.Results) != 5 {
			viewDone <- fmt.Errorf("searchTextAtReadView got %d results, want 5", len(resp.Results))
			return
		}
		viewDone <- nil
	}()

	statusDone := make(chan error, 1)
	go func() {
		st, err := col.TextIndexStatus("fts")
		if err != nil {
			statusDone <- fmt.Errorf("TextIndexStatus during rollover: %w", err)
			return
		}
		if !st.Ready || st.LiveDocuments != numDocs {
			statusDone <- fmt.Errorf("TextIndexStatus=%+v want Ready=true LiveDocuments=%d", st, numDocs)
			return
		}
		statusDone <- nil
	}()

	// Confirm none of the fenced readers complete prematurely while PrepareBuild is held.
	select {
	case err := <-searchDone:
		t.Fatalf("SearchText completed before build released: err=%v", err)
	case err := <-viewDone:
		t.Fatalf("OpenCollectionReadView+SearchTextAtReadView completed before build released: err=%v", err)
	case err := <-statusDone:
		t.Fatalf("TextIndexStatus completed before build released: err=%v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// Release PrepareBuild and verify DDL + all 3 fenced readers succeed.
	close(releaseBuild)
	if err := <-ddlErrCh; err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if err := <-searchDone; err != nil {
		t.Fatal(err)
	}
	if err := <-viewDone; err != nil {
		t.Fatal(err)
	}
	if err := <-statusDone; err != nil {
		t.Fatal(err)
	}
}

func currentProcessRSSBytes() uint64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

func BenchmarkNativePGWire_Wikipedia10k_CreateTextIndex(b *testing.B) {
	runNativeWikipediaQualification(b, 10000)
}

func BenchmarkNativePGWire_Wikipedia20k_CreateTextIndex(b *testing.B) {
	runNativeWikipediaQualification(b, 20000)
}
