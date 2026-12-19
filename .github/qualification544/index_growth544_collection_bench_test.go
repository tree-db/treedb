package compactioncert

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func BenchmarkWindowsRelaxedCollectionIndexGrowth(b *testing.B) {
	for _, encrypted := range []bool{false, true} {
		b.Run(fmt.Sprintf("encrypted-%t", encrypted), func(b *testing.B) {
			dir := b.TempDir()
			opts, err := scenarioOptions(dir, encrypted, 7, 0x35, false, false)
			if err != nil {
				b.Fatal(err)
			}
			db, cleanup, _, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
			if err != nil {
				b.Fatal(err)
			}
			mgr := collections.NewCollectionManager(db)
			b.Cleanup(func() {
				if err := errors.Join(mgr.Close(), cleanup()); err != nil {
					b.Error(err)
				}
			})
			const name = "collection_growth_bench"
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: name,
				Options: collections.CollectionOptions{
					DocumentFormat: collections.DocumentFormatJSON,
				},
				Indexes: []collections.IndexDefinition{
					{Name: "category_idx", Field: "category", ValueType: collections.IndexValueString},
					{Name: "score_idx", Field: "score", ValueType: collections.IndexValueInt64},
				},
				TextIndexes: []collections.TextIndexDefinition{{
					Name: "lexical_v2", Version: collections.TextIndexVersionV2, StorePositions: true,
					Fields: []collections.TextIndexField{
						{Field: "title", Weight: 3},
						{Field: "body", Weight: 1},
					},
				}},
			}); err != nil {
				b.Fatal(err)
			}
			col, err := mgr.OpenCollection(name)
			if err != nil {
				b.Fatal(err)
			}
			doc := func(i int) []byte {
				payload := makeDeterministicASCIIPayload(3072, uint64(i), uint64(i/256)+1)
				return []byte(fmt.Sprintf(`{"category":"group%d","score":%d,"title":"amber beacon document%d","body":"cobalt dynamo topic%d","payload":%q}`, i%11, i%123, i%37, i%23, payload))
			}
			ids := make([][]byte, 256)
			for first := 0; first < len(ids); first += 32 {
				rows := make([][]byte, 32)
				for i := range rows {
					ids[first+i] = []byte(fmt.Sprintf("doc-%08d", first+i))
					rows[i] = doc(first + i)
				}
				if _, err := col.InsertBatch(ids[first:first+len(rows)], rows); err != nil {
					b.Fatal(err)
				}
			}
			if err := db.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			start := time.Now()
			for i := 0; i < b.N; i++ {
				row := doc(i + len(ids))
				matched, modified, err := col.Update(ids[i%len(ids)], func([]byte) ([]byte, bool, error) {
					return row, true, nil
				})
				if err != nil || !matched || !modified {
					b.Fatalf("update %d matched=%v modified=%v err=%v", i, matched, modified, err)
				}
			}
			b.StopTimer()
			if err := db.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(time.Since(start).Nanoseconds())/float64(b.N), "checkpoint-ns/op")
			info, err := os.Stat(filepath.Join(dir, "index.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(info.Size()), "index-bytes")
		})
	}
}
