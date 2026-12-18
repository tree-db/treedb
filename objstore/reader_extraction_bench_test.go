package objstore_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"
)

type readerMeasureBackend struct {
	objstore.Backend
	payload []byte
}

func (r readerMeasureBackend) GetRange(ctx context.Context, _ string, offset, length int64) ([]byte, error) {
	timer := time.NewTimer(250 * time.Microsecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return append([]byte(nil), r.payload[offset:offset+length]...), nil
	}
}

func BenchmarkCachedReaderExtraction(b *testing.B) {
	const blockSize = 128 << 10
	payload := make([]byte, blockSize)
	backend := readerMeasureBackend{payload: payload}
	for _, tc := range []struct {
		name    string
		warm    bool
		workers int
	}{
		{"WarmSerial", true, 1}, {"WarmParallel", true, 8},
		{"ColdSerial", false, 1}, {"ColdOverlap", false, 8},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cache := objstore.NewSharedRangeBlockCache(2 * blockSize)
			rd, err := objstore.NewCachedRangeReaderAt(backend, "asset", testSHA256(payload), int64(len(payload)), objstore.RangeReaderOptions{RAMCache: cache})
			if err != nil {
				b.Fatal(err)
			}
			defer rd.Close()
			buf := make([]byte, 4096)
			if tc.warm {
				if _, err := rd.ReadAt(buf, 0); err != nil {
					b.Fatal(err)
				}
			}
			rd.ResetStats()
			b.ReportAllocs()
			b.ResetTimer()
			switch {
			case tc.warm && tc.workers > 1:
				b.SetParallelism(tc.workers / 2)
				b.RunParallel(func(pb *testing.PB) {
					buf := make([]byte, 4096)
					for pb.Next() {
						if _, err := rd.ReadAt(buf, 64); err != nil {
							b.Error(err)
							return
						}
					}
				})
			case tc.workers == 1:
				for i := 0; i < b.N; i++ {
					if !tc.warm {
						cache.Clear()
					}
					if _, err := rd.ReadAt(buf, 64); err != nil {
						b.Fatal(err)
					}
				}
			default:
				for i := 0; i < b.N; i++ {
					cache.Clear()
					var wg sync.WaitGroup
					start := make(chan struct{})
					for w := 0; w < tc.workers; w++ {
						wg.Go(func() {
							<-start
							buf := make([]byte, 4096)
							if _, err := rd.ReadAt(buf, 64); err != nil {
								b.Error(err)
							}
						})
					}
					close(start)
					wg.Wait()
				}
			}
			b.StopTimer()
			stats := rd.Stats()
			b.ReportMetric(float64(stats.RangeCalls)/float64(b.N), "req/op")
			b.ReportMetric(float64(stats.OriginBytesRead)/float64(b.N), "origin-B/op")
		})
	}
}
