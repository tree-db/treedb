package collections

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
)

func w7BulkInsertBuild37FieldBSONDocs(tb testing.TB, batchTag, count int) ([][]byte, [][]byte, uint64) {
	tb.Helper()
	ids := make([][]byte, count)
	rawDocs := make([][]byte, count)
	totalBytes := 0
	for i := 0; i < count; i++ {
		idStr := fmt.Sprintf("w7-%05d-%06d", batchTag, i)
		ids[i] = []byte(idStr)
		seq := int64(batchTag*count + i)
		doc := bson.D{
			{Key: "_id", Value: idStr},
			{Key: "f00", Value: seq},
			{Key: "f01", Value: int32(seq % 10000)},
			{Key: "f02", Value: "alpha-val"},
			{Key: "f03", Value: seq%2 == 0},
			{Key: "f04", Value: float64(seq) * 0.25},
			{Key: "f05", Value: fmt.Sprintf("user_%06d", seq%50000)},
			{Key: "f06", Value: int64(seq * 3)},
			{Key: "f07", Value: "us-west-2"},
			{Key: "f08", Value: int32(seq % 97)},
			{Key: "f09", Value: bson.DateTime(1700000000000 + seq*1000)},
			{Key: "f10", Value: "active"},
			{Key: "f11", Value: int64(seq % 1000)},
			{Key: "f12", Value: seq%3 == 0},
			{Key: "f13", Value: "tier_gold"},
			{Key: "f14", Value: int32(seq % 500)},
			{Key: "f15", Value: fmt.Sprintf("org-%04d", seq%2000)},
			{Key: "f16", Value: float64(seq%1000) / 10.0},
			{Key: "f17", Value: "engineering"},
			{Key: "f18", Value: int64(seq * 7)},
			{Key: "f19", Value: "san_francisco"},
			{Key: "age", Value: int64(18 + (seq % 70))},
			{Key: "f21", Value: fmt.Sprintf("tag_%03d", seq%512)},
			{Key: "f22", Value: int32(seq % 256)},
			{Key: "f23", Value: seq%5 == 0},
			{Key: "f24", Value: "verified"},
			{Key: "f25", Value: int64(100000 + seq)},
			{Key: "country", Value: fmt.Sprintf("c%02d", seq%64)},
			{Key: "f27", Value: "payload_segment_medium_width"},
			{Key: "f28", Value: int32(seq % 4096)},
			{Key: "f29", Value: float64(seq%500) * 1.5},
			{Key: "score", Value: int64(seq % 100000)},
			{Key: "f31", Value: "secondary_attribute_val"},
			{Key: "f32", Value: int64(seq % 8192)},
			{Key: "f33", Value: seq%7 == 0},
			{Key: "status", Value: fmt.Sprintf("st_%02d", seq%16)},
			{Key: "notes", Value: "consistent_width_bson_document_payload_for_w7_benchmark"},
		}
		encoded, err := bson.Marshal(doc)
		if err != nil {
			tb.Fatalf("marshal 37-field bson doc %d: %v", i, err)
		}
		rawDocs[i] = encoded
		totalBytes += len(encoded)
	}
	backing := make([]byte, 0, totalBytes)
	docs := make([][]byte, count)
	for i, raw := range rawDocs {
		start := len(backing)
		backing = append(backing, raw...)
		docs[i] = backing[start:len(backing):len(backing)]
	}
	return ids, docs, uint64(cap(backing))
}

func w7BulkInsertIndexDefs(idxCount int) []IndexDefinition {
	all := []IndexDefinition{
		{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
		{Name: "country_1", Field: "country", ValueType: IndexValueBSONOrderedV2},
		{Name: "score_1", Field: "score", ValueType: IndexValueBSONOrderedV2},
		{Name: "status_1", Field: "status", ValueType: IndexValueBSONOrderedV2},
	}
	if idxCount <= 0 {
		return nil
	}
	if idxCount > len(all) {
		idxCount = len(all)
	}
	return all[:idxCount]
}

func BenchmarkBSONOrderedIndexState_37Fields_2500Docs(b *testing.B) {
	const numDocs = 2500
	_, docs, _ := w7BulkInsertBuild37FieldBSONDocs(b, 0, numDocs)
	for _, numIndexes := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("idx=%d", numIndexes), func(b *testing.B) {
			meta := CollectionMeta{
				Name:    "w7_bson_order",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: w7BulkInsertIndexDefs(numIndexes),
			}
			opts := collectionOptions{documentFormat: DocumentFormatBSON}
			planner, err := nativeJSONInsertPlanner(meta)
			if err != nil {
				b.Fatal(err)
			}
			runtimes, err := planner.indexRuntimes()
			if err != nil {
				b.Fatal(err)
			}
			arena := indexEncodeArena{
				buf:       make([]byte, 0, numDocs*numIndexes*32),
				states:    make([][][]byte, 0, numDocs*numIndexes),
				valueRefs: make([][]byte, 0, numDocs*numIndexes),
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				arena.buf = arena.buf[:0]
				arena.states = arena.states[:0]
				arena.valueRefs = arena.valueRefs[:0]
				for d := 0; d < numDocs; d++ {
					if _, err := bsonOrderedIndexStateForDocumentWithArena(docs[d], runtimes, opts, &arena); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkW7BulkInsertPreimageOwnedBSON(b *testing.B) {
	const batchSize = 2500
	ids, docs, backingBytes := w7BulkInsertBuild37FieldBSONDocs(b, 1, batchSize)
	for _, idxCount := range []int{0, 1, 2} {
		b.Run(fmt.Sprintf("idx=%d", idxCount), func(b *testing.B) {
			opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, b.TempDir())
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				b.Fatalf("open: %v", err)
			}
			defer func() { _ = owner.Close() }()
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				b.Fatalf("backend: %v", err)
			}
			mgr := NewCollectionManager(backend)
			defer func() { _ = mgr.Close() }()
			meta := &CollectionMeta{
				Name:    "w7_preimage",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: w7BulkInsertIndexDefs(idxCount),
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				b.Fatalf("create: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				pre, err := prepareNativeBulkInsertPreimageOwned(mgr.nativeJSON, "w7_preimage", ids, docs, false, true, true, backingBytes)
				if err != nil {
					b.Fatalf("prepare: %v", err)
				}
				if pre == nil {
					b.Fatalf("expected non-nil preimage")
				}
				pre.Close()
			}
		})
	}
}

func BenchmarkW7BulkInsert8ProducersBSONOwned(b *testing.B) {
	const (
		producers = 8
		batchSize = 2500
		waves     = 6 // 8 * 6 * 2500 = 120,000 docs per iteration
	)
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileNoWALFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
	}
	for _, prof := range profiles {
		for _, idxCount := range []int{0, 1, 2} {
			name := fmt.Sprintf("%s/idx=%d", prof.name, idxCount)
			b.Run(name, func(b *testing.B) {
				defs := w7BulkInsertIndexDefs(idxCount)
				templateIDs := make([][][][]byte, producers)
				templateDocs := make([][][][]byte, producers)
				for p := 0; p < producers; p++ {
					templateIDs[p] = make([][][]byte, waves)
					templateDocs[p] = make([][][]byte, waves)
					for w := 0; w < waves; w++ {
						templateIDs[p][w], templateDocs[p][w], _ = w7BulkInsertBuild37FieldBSONDocs(b, p*waves+w, batchSize)
					}
				}
				totalDocs := float64(producers * waves * batchSize)
				parentDir := b.TempDir()
				var totalDur time.Duration
				b.ReportAllocs()
				b.ResetTimer()
				for iter := 0; iter < b.N; iter++ {
					b.StopTimer()
					iterDir, err := os.MkdirTemp(parentDir, "iter-*")
					if err != nil {
						b.Fatalf("mkdirtemp: %v", err)
					}
					// Fresh contiguous backing per batch so OwnedNoResultIDs can take ownership cleanly.
					batchDocs := make([][][][]byte, producers)
					batchBacking := make([][]uint64, producers)
					for p := 0; p < producers; p++ {
						batchDocs[p] = make([][][]byte, waves)
						batchBacking[p] = make([]uint64, waves)
						for w := 0; w < waves; w++ {
							src := templateDocs[p][w]
							total := 0
							for _, d := range src {
								total += len(d)
							}
							buf := make([]byte, 0, total)
							cloned := make([][]byte, len(src))
							for k, d := range src {
								st := len(buf)
								buf = append(buf, d...)
								cloned[k] = buf[st:len(buf):len(buf)]
							}
							batchDocs[p][w] = cloned
							batchBacking[p][w] = uint64(cap(buf))
						}
					}
					opts := treedb.OptionsForSemantic(prof.profile, iterDir)
					opts.BackgroundCheckpointInterval = -1
					opts.BackgroundCheckpointIdleDuration = -1
					owner, err := treedb.Open(opts)
					if err != nil {
						b.Fatalf("open: %v", err)
					}
					backend, err := owner.NativeSemanticBackend()
					if err != nil {
						_ = owner.Close()
						b.Fatalf("backend: %v", err)
					}
					mgr := NewCollectionManager(backend)
					meta := &CollectionMeta{
						Name:    "w7_bulk_8p",
						Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
						Indexes: defs,
					}
					if _, err := mgr.CreateCollection(meta); err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						b.Fatalf("create: %v", err)
					}
					col, err := mgr.OpenCollection("w7_bulk_8p")
					if err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						b.Fatalf("open col: %v", err)
					}
					b.StartTimer()

					t0 := time.Now()
					start := make(chan struct{})
					errs := make([]error, producers)
					var wg sync.WaitGroup
					for p := 0; p < producers; p++ {
						wg.Add(1)
						go func(pid int) {
							defer wg.Done()
							<-start
							for w := 0; w < waves; w++ {
								if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(templateIDs[pid][w], batchDocs[pid][w], batchBacking[pid][w]); err != nil {
									errs[pid] = err
									return
								}
							}
						}(p)
					}
					close(start)
					wg.Wait()
					totalDur += time.Since(t0)

					b.StopTimer()
					for p, err := range errs {
						if err != nil {
							_ = mgr.Close()
							_ = owner.Close()
							b.Fatalf("producer %d failed: %v", p, err)
						}
					}
					_ = mgr.Close()
					_ = owner.Close()
					if err := os.RemoveAll(iterDir); err != nil {
						b.Fatalf("remove iter dir: %v", err)
					}
				}
				if totalDur > 0 {
					b.ReportMetric((totalDocs*float64(b.N))/totalDur.Seconds(), "docs/s")
				}
			})
		}
	}
}
