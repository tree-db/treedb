package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func BenchmarkWindowsRelaxedIndexGrowth(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 256)
	for _, scenario := range []string{"overwrite", "insert", "overwrite-16k"} {
		b.Run(scenario, func(b *testing.B) {
			dir := b.TempDir()
			db, err := Open(Options{
				Dir:                          dir,
				CommandWAL:                   true,
				Durability:                   DurabilityWALOnRelaxed,
				ChunkSize:                    256 << 10,
				JournalLanes:                 4,
				CommandWALSegmentTargetBytes: 64 << 20,
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := db.Close(); err != nil {
					b.Error(err)
				}
			})
			warmKeys := 256
			if scenario == "overwrite-16k" {
				warmKeys = 16 << 10
			}
			if scenario != "insert" {
				for start := 0; start < warmKeys; start += 256 {
					batch := db.NewBatch()
					for i := start; i < start+256; i++ {
						if err := batch.Set(fmt.Appendf(nil, "key-%012d", i), payload); err != nil {
							_ = batch.Close()
							b.Fatal(err)
						}
					}
					if err := batch.Write(); err != nil {
						_ = batch.Close()
						b.Fatal(err)
					}
					if err := batch.Close(); err != nil {
						b.Fatal(err)
					}
				}
				if err := db.Checkpoint(); err != nil {
					b.Fatal(err)
				}
			}
			runtime := db.rootPublication
			if runtime == nil || runtime.coordinator == nil {
				b.Fatal("grouped publication coordinator required")
			}
			before := runtime.coordinator.Stats()
			db.durablePublishMu.Lock()
			base := db.durableRoot.record
			db.durablePublishMu.Unlock()
			var seq atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					id := seq.Add(1) - 1
					if scenario != "insert" {
						id %= uint64(warmKeys)
					}
					if err := db.Set(fmt.Appendf(nil, "key-%012d", id), payload); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			after := runtime.coordinator.Stats()
			b.ReportMetric(float64(after.PublishCalls-before.PublishCalls)*1000/float64(b.N), "publishes/1kops")
			b.ReportMetric(float64(after.HardAdmissionPublishes-before.HardAdmissionPublishes)*1000/float64(b.N), "admissions/1kops")
			info, err := os.Stat(filepath.Join(dir, "index.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(info.Size()), "index-bytes")
			b.ReportMetric(float64(base.TotalPages-base.FreelistFreeCount-base.FreelistRetiredCount), "initial-occupied-pages")
		})
	}
}
