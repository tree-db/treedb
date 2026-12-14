package caching

import (
	"encoding/binary"
	"testing"
)

func benchmarkCachingAppendOnlySequentialBatchWrite(b *testing.B, batchSize int, flushThreshold int64) {
	db, err := Open(b.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "append_only",
		MemtableShards: 16,
		FlushThreshold: flushThreshold,
	})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	keys := make([][16]byte, batchSize)
	val := make([]byte, 256)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}

	var seq uint64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := db.NewBatch()
		for j := 0; j < batchSize; j++ {
			seq++
			binary.BigEndian.PutUint64(keys[j][0:8], seq>>16)
			binary.BigEndian.PutUint64(keys[j][8:16], seq)
			if err := batch.Set(keys[j][:], val); err != nil {
				_ = batch.Close()
				b.Fatalf("set: %v", err)
			}
		}
		if err := batch.Write(); err != nil {
			_ = batch.Close()
			b.Fatalf("write: %v", err)
		}
		_ = batch.Close()
	}
}

func BenchmarkCachingAppendOnlySequentialBatchWrite_1000x256B(b *testing.B) {
	benchmarkCachingAppendOnlySequentialBatchWrite(b, 1000, 64<<20)
}

func BenchmarkCachingAppendOnlySequentialBatchWrite_Rotate_1000x256B(b *testing.B) {
	benchmarkCachingAppendOnlySequentialBatchWrite(b, 1000, 4<<20)
}

func BenchmarkCachingAppendOnlySmallSequentialBatchWrite_64x256B(b *testing.B) {
	benchmarkCachingAppendOnlySequentialBatchWrite(b, 64, 64<<20)
}
