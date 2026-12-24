package collections

import (
	"fmt"
	"testing"
)

func BenchmarkNativeJSONTxn_InsertAndUpdateBatch_1024(b *testing.B) {
	const batchN = 1024

	b.Run("InsertBatch1024", func(b *testing.B) {
		_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_ins")
		defer func() {
			if err := closeAll(); err != nil {
				b.Error(err)
			}
		}()
		ids := make([][]byte, batchN)
		docs := make([][]byte, batchN)
		for i := 0; i < batchN; i++ {
			ids[i] = []byte(fmt.Sprintf("ins-%06d", i))
			docs[i] = []byte(fmt.Sprintf(`{"id":%d,"balance":1000,"tag":"account-%06d"}`, i, i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.nativeJSON.Begin("bench_ins")
			if err != nil {
				b.Fatal(err)
			}
			if err := tx.InsertBatch(ids, docs); err != nil {
				_ = tx.Close()
				b.Fatal(err)
			}
			if err := tx.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("UpdateBatch1024", func(b *testing.B) {
		_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "bench_upd")
		defer func() {
			if err := closeAll(); err != nil {
				b.Error(err)
			}
		}()
		ids := make([][]byte, batchN)
		docs := make([][]byte, batchN)
		repl := make([][]byte, batchN)
		for i := 0; i < batchN; i++ {
			ids[i] = []byte(fmt.Sprintf("upd-%06d", i))
			docs[i] = []byte(fmt.Sprintf(`{"id":%d,"balance":1000,"tag":"account-%06d"}`, i, i))
			repl[i] = []byte(fmt.Sprintf(`{"id":%d,"balance":1001,"tag":"account-%06d"}`, i, i))
		}
		seed, err := mgr.nativeJSON.Begin("bench_upd")
		if err != nil {
			b.Fatal(err)
		}
		if err := seed.InsertBatch(ids, docs); err != nil {
			_ = seed.Close()
			b.Fatal(err)
		}
		if err := seed.Commit(); err != nil {
			b.Fatal(err)
		}

		items := make([]UpdateBatchItem, batchN)
		for i := 0; i < batchN; i++ {
			out := repl[i]
			items[i] = UpdateBatchItem{
				DocumentID: ids[i],
				Update: func([]byte) ([]byte, bool, error) {
					return out, true, nil
				},
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.nativeJSON.Begin("bench_upd")
			if err != nil {
				b.Fatal(err)
			}
			if _, err := tx.UpdateBatch(items); err != nil {
				_ = tx.Close()
				b.Fatal(err)
			}
			if err := tx.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
