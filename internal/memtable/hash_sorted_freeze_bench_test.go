package memtable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	batchpkg "treedb.dev/engine/batch"
)

func verifyHashSortedFrozenParity(t *testing.T, m *HashSorted, want map[string]struct {
	val []byte
	del bool
}) {
	t.Helper()
	m.mu.RLock()
	valid := m.sortedValid
	n := m.indexTable.len()
	match := m.sortedEntriesMatchItemsLocked(m.sortedEntries, n)
	sortedLen := len(m.sortedEntries)
	m.mu.RUnlock()

	if !valid {
		t.Fatalf("expected sortedValid=true after ensureIndexFrozen")
	}
	if sortedLen != len(want) {
		t.Fatalf("sortedEntries len=%d want %d", sortedLen, len(want))
	}
	if !match {
		t.Fatalf("sortedEntriesMatchItemsLocked returned false for %d entries", n)
	}

	it := m.NewIterator(nil, nil)
	defer it.Close()
	it.Seek(nil)
	var prev []byte
	seen := 0
	for it.Valid() {
		k := it.UnsafeKey()
		if seen > 0 && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("iterator out of order at %d: prev=%x cur=%x", seen, prev, k)
		}
		prev = append(prev[:0], k...)
		exp, ok := want[string(k)]
		if !ok {
			t.Fatalf("unexpected key %x in frozen iterator", k)
		}
		if it.IsDeleted() != exp.del {
			t.Fatalf("key %x deleted=%v want %v", k, it.IsDeleted(), exp.del)
		}
		if !exp.del && !bytes.Equal(it.UnsafeValue(), exp.val) {
			t.Fatalf("key %x val=%q want %q", k, it.UnsafeValue(), exp.val)
		}
		seen++
		it.Next()
	}
	if seen != len(want) {
		t.Fatalf("iterator visited %d keys, want %d", seen, len(want))
	}
}

func TestHashSortedEnsureIndexFrozen_O1GuardParityWithSortedEntriesMatchItems(t *testing.T) {
	t.Run("multi_chunk_random_overwrites_deletes_empty_key", func(t *testing.T) {
		indexer := NewHashSortedIndexer()
		defer indexer.Close()

		m := NewHashSortedWithCapacityAndIndexer(4<<20, indexer)
		rng := rand.New(rand.NewSource(101))
		want := make(map[string]struct {
			val []byte
			del bool
		}, 40000)

		// Empty key edge case.
		m.Set([]byte{}, []byte("empty-key-v1"))
		want[""] = struct {
			val []byte
			del bool
		}{val: []byte("empty-key-v1")}

		// Insert > hashSortedSealKeysThreshold (32768) keys so multiple async
		// chunks seal plus a non-empty pending tail remains at Freeze().
		const nKeys = 38000
		keys := make([][]byte, nKeys)
		for i := 0; i < nKeys; i++ {
			k := make([]byte, 16)
			binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(k[8:16], uint64(i))
			v := []byte(fmt.Sprintf("v-%d", i))
			keys[i] = k
			m.Set(k, v)
			want[string(k)] = struct {
				val []byte
				del bool
			}{val: v}
		}

		// Overwrite existing keys (must not change entry count or break O(1) guard).
		for i := 0; i < 1000; i++ {
			k := keys[i*37%nKeys]
			v := []byte(fmt.Sprintf("overwrite-%d", i))
			m.Set(k, v)
			want[string(k)] = struct {
				val []byte
				del bool
			}{val: v}
		}

		// Delete existing keys and non-existent keys.
		for i := 0; i < 500; i++ {
			k := keys[i*53%nKeys]
			m.Delete(k)
			want[string(k)] = struct {
				val []byte
				del bool
			}{del: true}
		}
		for i := 0; i < 100; i++ {
			k := []byte(fmt.Sprintf("ghost-del-%04d", i))
			m.Delete(k)
			want[string(k)] = struct {
				val []byte
				del bool
			}{del: true}
		}

		m.Freeze()
		m.ensureIndexFrozen()
		verifyHashSortedFrozenParity(t, m, want)
	})

	t.Run("empty_memtable_invalidated_freeze", func(t *testing.T) {
		m := NewHashSorted()
		m.mu.Lock()
		m.sortedValid = false
		m.mu.Unlock()
		m.Freeze()
		m.ensureIndexFrozen()
		verifyHashSortedFrozenParity(t, m, map[string]struct {
			val []byte
			del bool
		}{})
	})

	t.Run("sorted_and_fallback_batches", func(t *testing.T) {
		indexer := NewHashSortedIndexer()
		defer indexer.Close()

		m := NewHashSortedWithCapacityAndIndexer(0, indexer)
		want := make(map[string]struct {
			val []byte
			del bool
		}, 4000)

		batch1 := make([]batchpkg.Entry, 2000)
		for i := range batch1 {
			k := []byte(fmt.Sprintf("b%06d", i))
			v := []byte(fmt.Sprintf("val-%06d", i))
			batch1[i] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: v}
			want[string(k)] = struct {
				val []byte
				del bool
			}{val: v}
		}
		m.ApplyCopySortedBatchTrusted(batch1, false, true, nil)

		// Fallback batch (keys earlier than max + overwrites + deletes).
		batch2 := make([]batchpkg.Entry, 1500)
		for i := range batch2 {
			k := []byte(fmt.Sprintf("a%06d", i))
			if i%5 == 0 {
				batch2[i] = batchpkg.Entry{Type: batchpkg.OpDelete, Key: k}
				want[string(k)] = struct {
					val []byte
					del bool
				}{del: true}
			} else {
				v := []byte(fmt.Sprintf("fb-%06d", i))
				batch2[i] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: v}
				want[string(k)] = struct {
					val []byte
					del bool
				}{val: v}
			}
		}
		m.ApplyCopySortedBatchTrusted(batch2, false, true, nil)

		// Steal batch (append after max).
		batch3 := make([]batchpkg.Entry, 500)
		for i := range batch3 {
			k := []byte(fmt.Sprintf("c%06d", i))
			v := []byte(fmt.Sprintf("st-%06d", i))
			batch3[i] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: v}
			want[string(k)] = struct {
				val []byte
				del bool
			}{val: v}
		}
		m.ApplyStealSortedBatch(batch3, nil)

		m.Freeze()
		m.ensureIndexFrozen()
		verifyHashSortedFrozenParity(t, m, want)
	})
}

func TestHashSortedEnsureIndexFrozen_ConcurrentWriterAndFreezersRace(t *testing.T) {
	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	for round := 0; round < 4; round++ {
		m := NewHashSortedWithCapacityAndIndexer(0, indexer)
		var writerDone atomic.Bool

		const (
			// Use 128B keys so sealing happens every ~8192 keys (1 MiB seal threshold),
			// repeatedly racing chunk sealing (m.nextSeq++) against ensureIndexFrozen.
			totalKeys = 24000
			keyLen    = 128
		)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer writerDone.Store(true)
			rng := rand.New(rand.NewSource(int64(1000 + round)))
			val := []byte("v")
			for i := 0; i < totalKeys; i++ {
				k := make([]byte, keyLen)
				binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(k[8:16], uint64(i))
				m.Set(k, val)
				if i%1024 == 0 {
					runtime.Gosched()
				}
			}
		}()

		// Multiple concurrent callers invoking ensureIndexFrozen while the writer
		// seals chunks and grows m.entries / m.indexTable.
		const freezers = 4
		for f := 0; f < freezers; f++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !writerDone.Load() {
					m.ensureIndexFrozen()
					runtime.Gosched()
				}
				m.ensureIndexFrozen()
			}()
		}
		wg.Wait()

		// Final freeze after writers stop must contain EVERY written key in exact sorted order.
		m.Freeze()
		m.ensureIndexFrozen()

		m.mu.RLock()
		gotLen := len(m.sortedEntries)
		tableLen := m.indexTable.len()
		valid := m.sortedValid
		match := m.sortedEntriesMatchItemsLocked(m.sortedEntries, tableLen)
		m.mu.RUnlock()

		if !valid {
			t.Fatalf("round %d: expected sortedValid=true", round)
		}
		if tableLen != totalKeys {
			t.Fatalf("round %d: indexTable.len()=%d want %d", round, tableLen, totalKeys)
		}
		if gotLen != totalKeys {
			t.Fatalf("round %d: sortedEntries len=%d want %d (lost keys under concurrent freeze)", round, gotLen, totalKeys)
		}
		if !match {
			t.Fatalf("round %d: sortedEntriesMatchItemsLocked=false", round)
		}
	}
}

func BenchmarkHashSortedBatchInsert(b *testing.B) {
	const (
		batchSize   = 1000
		batchesPerM = 16 // 16k keys per memtable before rotate
		valSize     = 256
	)
	val := bytes.Repeat([]byte{'v'}, valSize)

	// Random keys (takes fallback path in ApplyCopySortedBatchTrusted & exercises indexTable/entries growth).
	randBatches := make([][]batchpkg.Entry, batchesPerM)
	rng := rand.New(rand.NewSource(42))
	for bi := range randBatches {
		ents := make([]batchpkg.Entry, batchSize)
		for j := range ents {
			k := make([]byte, 16)
			binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(k[8:16], uint64(bi*batchSize+j))
			ents[j] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: val}
		}
		randBatches[bi] = ents
	}

	// Sorted sequential keys (takes append-after-max fast path).
	sortedBatches := make([][]batchpkg.Entry, batchesPerM)
	for bi := range sortedBatches {
		ents := make([]batchpkg.Entry, batchSize)
		for j := range ents {
			k := make([]byte, 16)
			binary.BigEndian.PutUint64(k[0:8], uint64(bi*batchSize+j))
			ents[j] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: val}
		}
		sortedBatches[bi] = ents
	}

	b.Run("random_copy_16k_rotate", func(b *testing.B) {
		indexer := NewHashSortedIndexer()
		defer indexer.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m := NewHashSortedWithCapacityAndIndexer(0, indexer)
			for bi := 0; bi < batchesPerM; bi++ {
				m.ApplyCopySortedBatchTrusted(randBatches[bi], false, true, nil)
			}
			m.Freeze()
			m.ensureIndexFrozen()
			m.ResetWithCapacityLimit(64 << 10)
		}
	})

	b.Run("sorted_copy_16k_rotate", func(b *testing.B) {
		indexer := NewHashSortedIndexer()
		defer indexer.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m := NewHashSortedWithCapacityAndIndexer(0, indexer)
			for bi := 0; bi < batchesPerM; bi++ {
				m.ApplyCopySortedBatchTrusted(sortedBatches[bi], false, true, nil)
			}
			m.Freeze()
			m.ensureIndexFrozen()
			m.ResetWithCapacityLimit(64 << 10)
		}
	})

	b.Run("random_steal_16k_rotate", func(b *testing.B) {
		indexer := NewHashSortedIndexer()
		defer indexer.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m := NewHashSortedWithCapacityAndIndexer(0, indexer)
			for bi := 0; bi < batchesPerM; bi++ {
				m.ApplyStealSortedBatch(randBatches[bi], nil)
			}
			m.Freeze()
			m.ensureIndexFrozen()
			m.ResetWithCapacityLimit(64 << 10)
		}
	})
}

func BenchmarkHashSortedFreeze(b *testing.B) {
	for _, nKeys := range []int{16384, 65536} {
		nKeys := nKeys
		b.Run(fmt.Sprintf("keys_%d", nKeys), func(b *testing.B) {
			indexer := NewHashSortedIndexer()
			defer indexer.Close()

			rng := rand.New(rand.NewSource(77))
			keys := make([][16]byte, nKeys)
			for i := range keys {
				binary.BigEndian.PutUint64(keys[i][0:8], rng.Uint64())
				binary.BigEndian.PutUint64(keys[i][8:16], uint64(i))
			}
			val := bytes.Repeat([]byte{'a'}, 64)

			m := NewHashSortedWithCapacityAndIndexer(8<<20, indexer)
			for i := range keys {
				m.Set(keys[i][:], val)
			}
			// Pre-wait for background chunks, then repeatedly re-snapshot runs and
			// measure ensureIndexFrozen (merge + completeness verification).
			m.mu.RLock()
			target := m.nextSeq
			pending := append([]uint32(nil), m.pendingEntries...)
			m.mu.RUnlock()
			m.index.wait(target)
			runsOrig, _ := m.index.snapshotRuns(target)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				m.mu.Lock()
				m.sortedValid = false
				m.frozen = true
				m.nextSeq = target
				m.pendingEntries = append([]uint32(nil), pending...)
				m.pendingSorted = false
				m.index.mu.Lock()
				m.index.runs = make([][]uint32, len(runsOrig))
				copy(m.index.runs, runsOrig)
				m.index.doneTo = target
				m.index.doneToAtomic.Store(target)
				m.index.mu.Unlock()
				m.mu.Unlock()
				b.StartTimer()

				m.ensureIndexFrozen()
			}
		})
	}
}
