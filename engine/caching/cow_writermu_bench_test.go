package caching

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func BenchmarkCOWWriterMuParallelBatchWrite(b *testing.B) {
	db, _, _ := cowLeafCacheModeFixture(b, 64, false, "cow_ordered")
	var seq atomic.Uint64
	val := make([]byte, 128)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var key [24]byte
		for pb.Next() {
			n := seq.Add(1)
			k := fmt.Appendf(key[:0], "wm-%012d", n)
			batch := db.NewBatch()
			if err := batch.Set(k, val); err != nil {
				batch.Close()
				b.Fatal(err)
			}
			if err := batch.Write(); err != nil {
				batch.Close()
				b.Fatal(err)
			}
			batch.Close()
		}
	})
}
