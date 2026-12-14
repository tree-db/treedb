package db

import (
	"bytes"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func makeShardedSlabTestPage(seed byte) []byte {
	buf := make([]byte, page.PageSize)
	for i := range buf {
		buf[i] = seed ^ byte(i)
	}
	return buf
}

// TestLeafPageReadCacheSlabAllocationCeilingOnNonMultipleCapacity verifies that
// filling a cache whose capacity is not a multiple of the slab size never
// allocates backing slabs exceeding c.capacity * page.PageSize.
func TestLeafPageReadCacheSlabAllocationCeilingOnNonMultipleCapacity(t *testing.T) {
	for _, capacity := range []int{1, 4, 5, 16, 64, 65, 100, 257, 1024} {
		cache := newLeafPageReadCache(capacity)
		// Eagerly initialize the slot/bucket table before measuring backing
		// slab allocations so table metadata is excluded from the measurement.
		if cache.ensureTable() == nil {
			t.Fatalf("capacity=%d: ensureTable returned nil", capacity)
		}
		leaf := makeShardedSlabTestPage(0x3c)
		// Pre-build pointers outside the allocation measurement window.
		ptrs := make([]page.LeafLogPtr, capacity*4)
		for i := range ptrs {
			ptrs[i] = page.LeafLogPtr{FileID: 7, Offset: uint64((i + 1) * page.PageSize)}
		}

		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)

		var wg sync.WaitGroup
		const workers = 8
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := worker; i < len(ptrs); i += workers {
					cache.storeWrite(ptrs[i], leaf)
				}
			}(w)
		}
		wg.Wait()

		runtime.ReadMemStats(&after)
		allocDelta := after.TotalAlloc - before.TotalAlloc
		maxBacking := uint64(capacity) * page.PageSize
		// Allow a tiny slack (16 KiB) for goroutine/WaitGroup runtime overhead,
		// while strictly rejecting any extra backing slab overshoot (>= 64 KiB
		// or >= 2x for small capacities like 65).
		const runtimeSlack = 16 << 10
		if allocDelta > maxBacking+runtimeSlack {
			t.Fatalf("capacity=%d: TotalAlloc delta=%d bytes exceeded backing ceiling %d (+%d slack)",
				capacity, allocDelta, maxBacking, runtimeSlack)
		}
		st := cache.stats()
		if st.BackingBytes > maxBacking {
			t.Fatalf("capacity=%d: BackingBytes=%d exceeded maxBacking=%d", capacity, st.BackingBytes, maxBacking)
		}
		if st.Entries == 0 || st.Entries > uint64(capacity) {
			t.Fatalf("capacity=%d: unexpected Entries=%d", capacity, st.Entries)
		}
		assertSlabBudgetInvariants(t, cache, "after fill")
		cache.clearAndReleaseBacking()
		assertSlabResetInvariants(t, cache, "after clear")
		runtime.KeepAlive(cache)
	}
}

func assertSlabBudgetInvariants(t *testing.T, cache *leafPageReadCache, phase string) {
	t.Helper()
	cap64 := int64(cache.capacity)
	remPages := cache.remainingSlabPages.Load()
	allocBytes := cache.slabAllocatedBytes.Load()
	remCerts := cache.remainingCOWCerts.Load()
	if remPages < 0 || remPages > cap64 {
		t.Fatalf("%s (cap=%d): remainingSlabPages=%d out of [0,%d]", phase, cache.capacity, remPages, cap64)
	}
	wantAllocBytes := (cap64 - remPages) * page.PageSize
	if allocBytes != wantAllocBytes {
		t.Fatalf("%s (cap=%d): slabAllocatedBytes=%d != (capacity-remainingSlabPages)*PageSize=%d",
			phase, cache.capacity, allocBytes, wantAllocBytes)
	}
	if allocBytes > cap64*page.PageSize {
		t.Fatalf("%s (cap=%d): slabAllocatedBytes=%d exceeded ceiling %d",
			phase, cache.capacity, allocBytes, cap64*page.PageSize)
	}
	if uint64(allocBytes) < cache.backingBytes.Load() {
		t.Fatalf("%s (cap=%d): slabAllocatedBytes=%d < backingBytes=%d",
			phase, cache.capacity, allocBytes, cache.backingBytes.Load())
	}
	if remCerts < 0 || remCerts > cap64 {
		t.Fatalf("%s (cap=%d): remainingCOWCerts=%d out of [0,%d]", phase, cache.capacity, remCerts, cap64)
	}
	var sumShardRem int64
	var sumCertRem int64
	for s := 0; s < leafPageReadCacheSlabShards; s++ {
		shardCap := int64(cache.slabShardCapacity(s))
		shard := &cache.slabShards[s]
		shard.mu.Lock()
		if shard.remainingPages < 0 || shard.remainingPages > shardCap {
			shard.mu.Unlock()
			t.Fatalf("%s (cap=%d shard=%d): remainingPages=%d out of [0,%d]",
				phase, cache.capacity, s, shard.remainingPages, shardCap)
		}
		if shard.inflightPages != 0 {
			shard.mu.Unlock()
			t.Fatalf("%s (cap=%d shard=%d): leaked inflightPages=%d", phase, cache.capacity, s, shard.inflightPages)
		}
		sumShardRem += shard.remainingPages
		shard.mu.Unlock()

		certShard := &cache.cowCertShards[s]
		certShard.mu.Lock()
		if certShard.remainingCerts < 0 || certShard.remainingCerts > shardCap {
			certShard.mu.Unlock()
			t.Fatalf("%s (cap=%d shard=%d): remainingCerts=%d out of [0,%d]",
				phase, cache.capacity, s, certShard.remainingCerts, shardCap)
		}
		if certShard.inflightCerts != 0 {
			certShard.mu.Unlock()
			t.Fatalf("%s (cap=%d shard=%d): leaked inflightCerts=%d", phase, cache.capacity, s, certShard.inflightCerts)
		}
		sumCertRem += certShard.remainingCerts
		certShard.mu.Unlock()
	}
	if sumShardRem != remPages {
		t.Fatalf("%s (cap=%d): sum(shard.remainingPages)=%d != remainingSlabPages=%d",
			phase, cache.capacity, sumShardRem, remPages)
	}
	if sumCertRem != remCerts {
		t.Fatalf("%s (cap=%d): sum(certShard.remainingCerts)=%d != remainingCOWCerts=%d",
			phase, cache.capacity, sumCertRem, remCerts)
	}
}

func assertSlabResetInvariants(t *testing.T, cache *leafPageReadCache, phase string) {
	t.Helper()
	cap64 := int64(cache.capacity)
	if got := cache.remainingSlabPages.Load(); got != cap64 {
		t.Fatalf("%s (cap=%d): remainingSlabPages=%d want %d", phase, cache.capacity, got, cap64)
	}
	if got := cache.slabAllocatedBytes.Load(); got != 0 {
		t.Fatalf("%s (cap=%d): slabAllocatedBytes=%d want 0", phase, cache.capacity, got)
	}
	if got := cache.remainingCOWCerts.Load(); got != cap64 {
		t.Fatalf("%s (cap=%d): remainingCOWCerts=%d want %d", phase, cache.capacity, got, cap64)
	}
	for s := 0; s < leafPageReadCacheSlabShards; s++ {
		shardCap := int64(cache.slabShardCapacity(s))
		slabShard := &cache.slabShards[s]
		slabShard.mu.Lock()
		if slabShard.slab != nil || slabShard.slabPos != 0 || len(slabShard.reserve) != 0 || len(slabShard.freePages) != 0 ||
			slabShard.inflightPages != 0 || slabShard.remainingPages != shardCap {
			slabShard.mu.Unlock()
			t.Fatalf("%s (cap=%d shard=%d): slab shard not cleanly reset", phase, cache.capacity, s)
		}
		slabShard.mu.Unlock()

		certShard := &cache.cowCertShards[s]
		certShard.mu.Lock()
		if certShard.slab != nil || certShard.slabPos != 0 || len(certShard.reserve) != 0 || len(certShard.freeCerts) != 0 ||
			certShard.inflightCerts != 0 || certShard.remainingCerts != shardCap {
			certShard.mu.Unlock()
			t.Fatalf("%s (cap=%d shard=%d): cert shard not cleanly reset", phase, cache.capacity, s)
		}
		certShard.mu.Unlock()
	}
}

func TestLeafPageReadCacheSlabShardPaddingAndCapacityPartition(t *testing.T) {
	if sz := unsafe.Sizeof(leafPageReadCacheSlabShard{}); sz == 0 || sz%128 != 0 {
		t.Fatalf("leafPageReadCacheSlabShard size=%d, want non-zero multiple of 128", sz)
	}
	if sz := unsafe.Sizeof(leafPageReadCacheCOWCertShard{}); sz == 0 || sz%128 != 0 {
		t.Fatalf("leafPageReadCacheCOWCertShard size=%d, want non-zero multiple of 128", sz)
	}

	capacities := []int{1, 2, 3, 4, 5, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 127, 128, 129, 131, 255, 256, 257, 1024, defaultLeafPageReadCacheEntries, maxLeafPageReadCacheEntries}
	for _, capacity := range capacities {
		cache := newLeafPageReadCache(capacity)
		total := 0
		for s := 0; s < leafPageReadCacheSlabShards; s++ {
			total += cache.slabShardCapacity(s)
		}
		if total != capacity {
			t.Fatalf("capacity=%d: sum(slabShardCapacity)=%d, want %d", capacity, total, capacity)
		}
		// Verify exact match against direct bucket-by-bucket summation.
		var byShard [leafPageReadCacheSlabShards]int
		for b := 0; b < cache.bucketCount; b++ {
			start, end := cache.bucketRange(b)
			byShard[b&(leafPageReadCacheSlabShards-1)] += end - start
		}
		for s := 0; s < leafPageReadCacheSlabShards; s++ {
			if got := cache.slabShardCapacity(s); got != byShard[s] {
				t.Fatalf("capacity=%d shard=%d: slabShardCapacity=%d, direct bucket sum=%d", capacity, s, got, byShard[s])
			}
		}
	}
}

// TestLeafPageReadCacheConcurrentFillEvictAdaptiveAndClear exercises 8-16
// concurrent workers performing stores, evictions, adaptive write admission,
// COW shape certificate admissions, reads, and clearAndReleaseBacking() reset +
// refill cycles under -race.
func TestLeafPageReadCacheConcurrentFillEvictAdaptiveAndClear(t *testing.T) {
	limits := valuelog.COWReadLimits{MaxRecordBytes: 64 << 20, MaxRawBytes: 64 << 20, MaxValueBytes: 64 << 20}
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{RecordBytes: 1024, RawBytes: 4096, ValueBytes: 4096, Compressed: true},
		identity: rootpublication.StableIdentity{Platform: "test", VolumeID: 1, ObjectID: [16]byte{7}, Generation: 1},
		valid:    true,
	}
	pages := make([][]byte, 16)
	for i := range pages {
		pages[i] = makeShardedSlabTestPage(byte(i + 1))
	}

	for _, policy := range []LeafPageReadCacheWriteAdmissionPolicy{
		LeafPageReadCacheWriteAdmissionImmediate,
		LeafPageReadCacheWriteAdmissionAdaptive,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			const capacity = 512
			cache := newLeafPageReadCacheWithWriteAdmission(capacity, policy)
			const workers = 16
			const keysPerWorker = 256

			for cycle := 0; cycle < 3; cycle++ {
				var wg sync.WaitGroup
				start := make(chan struct{})
				var errCount atomic.Int64

				// Concurrent writers + readers + COW shape admissions.
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						var dst [page.PageSize]byte
						<-start
						for i := 0; i < keysPerWorker; i++ {
							idx := worker*keysPerWorker + i
							ptr := page.LeafLogPtr{
								FileID: uint32(1 + (idx % 4)),
								Offset: uint64((idx + 1) * page.PageSize),
							}
							want := pages[idx%len(pages)]
							cache.storeWrite(ptr, want)
							if i%4 == 0 {
								if _, err := admitVerifiedCachedLeafPageWithShape(cache, ptr, want, true, limits, cert); err != nil {
									errCount.Add(1)
								}
							}
							if got, _, _, hit := cache.getToWithState(ptr, dst[:0]); hit {
								if !bytes.Equal(got, want) {
									errCount.Add(1)
								}
							}
							if i%16 == 0 {
								cache.storeReadMissWithCOWPolicyAndShape(ptr, want, true, true, limits, cert)
							}
						}
					}(w)
				}

				// Concurrent clearAndReleaseBacking() and evictFileID() during cycle 1.
				if cycle == 1 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						for i := 0; i < 4; i++ {
							cache.evictFileID(uint32(1 + (i % 4)))
							cache.clearAndReleaseBacking()
							runtime.Gosched()
						}
					}()
				}

				close(start)
				wg.Wait()

				if got := errCount.Load(); got != 0 {
					t.Fatalf("cycle %d: observed %d data/admission errors", cycle, got)
				}

				st := cache.stats()
				maxBacking := uint64(capacity) * page.PageSize
				if st.BackingBytes > maxBacking {
					t.Fatalf("cycle %d: BackingBytes=%d exceeded maxBacking=%d", cycle, st.BackingBytes, maxBacking)
				}
				if st.Entries > uint64(capacity) {
					t.Fatalf("cycle %d: Entries=%d exceeded capacity=%d", cycle, st.Entries, capacity)
				}

				// Quiescent clearAndReleaseBacking() must release everything cleanly.
				assertSlabBudgetInvariants(t, cache, "before clear")
				cache.clearAndReleaseBacking()
				cleared := cache.stats()
				if cleared.Entries != 0 || cleared.BackingBytes != 0 {
					t.Fatalf("cycle %d after clear: entries=%d backing=%d, want 0/0", cycle, cleared.Entries, cleared.BackingBytes)
				}
				assertSlabResetInvariants(t, cache, "after clear")
			}

			// Final refill check after clear cycles.
			ptr := page.LeafLogPtr{FileID: 99, Offset: page.PageSize}
			want := pages[3]
			cache.store(ptr, want)
			got, ok := cache.get(ptr)
			if !ok || !bytes.Equal(got, want) {
				t.Fatalf("post-clear refill failed: ok=%v", ok)
			}
		})
	}
}

// TestLeafPageReadCacheCOWCertBudgetUnderSmallCapacityConcurrency exercises the
// exact budget-exhaustion race between admitVerifiedCachedLeafPageWithShape,
// storeReadMissWithCOWPolicyAndShape, and clearAndReleaseBacking() at small
// capacities (1 and 4) under 16 concurrent workers, plus the deterministic
// capacity=1 counterexample where the sole budgeted cert is temporarily held
// outside bucket.mu while a store completes.
func TestLeafPageReadCacheCOWCertBudgetUnderSmallCapacityConcurrency(t *testing.T) {
	limits := valuelog.COWReadLimits{MaxRecordBytes: 64 << 20, MaxRawBytes: 64 << 20, MaxValueBytes: 64 << 20}
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{RecordBytes: 1024, RawBytes: 4096, ValueBytes: 4096, Compressed: true},
		identity: rootpublication.StableIdentity{Platform: "test", VolumeID: 1, ObjectID: [16]byte{3}, Generation: 1},
		valid:    true,
	}
	pages := make([][]byte, 8)
	for i := range pages {
		pages[i] = makeShardedSlabTestPage(byte(0x80 + i))
	}

	// 1. Deterministic capacity=1 counterexample: hold the sole budgeted cert
	// out of shard 0 (simulating an in-flight admitVerifiedWithShape), perform a
	// storeReadMissWithCOWPolicyAndShape while budget is empty, recycle the held
	// cert, and clearAndReleaseBacking(). Budget must never inflate above 1.
	t.Run("deterministic_cap1_budget_exhausted_store", func(t *testing.T) {
		cache := newLeafPageReadCache(1)
		ptrA := page.LeafLogPtr{FileID: 1, Offset: page.PageSize}
		ptrB := page.LeafLogPtr{FileID: 1, Offset: 2 * page.PageSize}
		cache.storeWrite(ptrA, pages[0])

		heldCert, heldGen, fromBudget := cache.allocCOWShapeCertForBucket(0)
		if !fromBudget || heldCert == nil {
			t.Fatalf("expected budgeted cert from capacity=1 cache, got cert=%v fromBudget=%v", heldCert, fromBudget)
		}

		// Two misses to pass probation while the sole cert is held outside.
		_ = cache.storeReadMissWithCOWPolicyAndShape(ptrB, pages[1], true, true, limits, cert)
		admitted := cache.storeReadMissWithCOWPolicyAndShape(ptrB, pages[1], true, true, limits, cert)
		if !admitted {
			t.Fatal("expected storeReadMissWithCOWPolicyAndShape to succeed without shape cert when cert budget is exhausted")
		}
		tbl := cache.ensureTable()
		if tbl.slots[0].cowCert != nil {
			t.Fatal("installed unbudgeted cowCert when shard cert budget was exhausted")
		}
		var dst [page.PageSize]byte
		got, _, state, hit := cache.getToWithCOWPolicy(ptrB, dst[:0], true, limits)
		if !hit || !state.RecordChecksumVerified || !bytes.Equal(got, pages[1]) {
			t.Fatalf("expected verified hit for ptrB: hit=%v state=%+v", hit, state)
		}

		// Recycle the held cert (simulating G1 failing key match) and clear.
		cache.recycleCOWShapeCertForBucket(0, heldCert, heldGen)
		assertSlabBudgetInvariants(t, cache, "after recycle before clear")
		cache.clearAndReleaseBacking()
		assertSlabResetInvariants(t, cache, "after clear")
	})

	// 2. Concurrent 16-worker stress at capacity=1 and capacity=4.
	for _, capacity := range []int{1, 4} {
		t.Run("concurrent_cap_"+string(rune('0'+capacity)), func(t *testing.T) {
			cache := newLeafPageReadCache(capacity)
			const workers = 16
			const iters = 150
			ptrs := make([]page.LeafLogPtr, 8)
			for i := range ptrs {
				ptrs[i] = page.LeafLogPtr{FileID: 11, Offset: uint64((i + 1) * page.PageSize)}
			}

			for round := 0; round < 3; round++ {
				var wg sync.WaitGroup
				start := make(chan struct{})
				var errCount atomic.Int64

				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						<-start
						for i := 0; i < iters; i++ {
							idx := (worker + i) % len(ptrs)
							ptr := ptrs[idx]
							want := pages[idx]
							switch (worker + i) % 4 {
							case 0:
								cache.storeWrite(ptr, want)
							case 1:
								if _, err := admitVerifiedCachedLeafPageWithShape(cache, ptr, want, true, limits, cert); err != nil {
									errCount.Add(1)
								}
							case 2:
								cache.storeReadMissWithCOWPolicyAndShape(ptr, want, true, true, limits, cert)
							case 3:
								if i%8 == 0 {
									cache.clearAndReleaseBacking()
								} else {
									cache.markRecordChecksumVerifiedAndCOWPolicyWithShape(ptr, want, true, true, limits, cert)
								}
							}
						}
					}(w)
				}

				close(start)
				wg.Wait()

				if got := errCount.Load(); got != 0 {
					t.Fatalf("capacity=%d round=%d: observed %d errors", capacity, round, got)
				}
				assertSlabBudgetInvariants(t, cache, "after concurrent stress")
				cache.clearAndReleaseBacking()
				assertSlabResetInvariants(t, cache, "after quiescent clear")
			}
		})
	}
}

func BenchmarkLeafPageReadCacheParallelStore(b *testing.B) {
	const workers = 8
	templates := make([][]byte, 16)
	for i := range templates {
		templates[i] = makeShardedSlabTestPage(byte(i + 1))
	}

	runColdFill := func(b *testing.B, capacity int, policy LeafPageReadCacheWriteAdmissionPolicy) {
		ptrs := make([]page.LeafLogPtr, capacity)
		for i := range ptrs {
			ptrs[i] = page.LeafLogPtr{
				FileID: uint32(1 + (i & 7)),
				Offset: uint64((i + 1) * page.PageSize),
			}
		}
		perWorker := capacity / workers

		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			b.StopTimer()
			cache := newLeafPageReadCacheWithWriteAdmission(capacity, policy)
			cache.ensureTable()
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				lo := w * perWorker
				hi := lo + perWorker
				if w == workers-1 {
					hi = capacity
				}
				go func(lo, hi int) {
					defer wg.Done()
					<-start
					for i := lo; i < hi; i++ {
						cache.storeWrite(ptrs[i], templates[i&15])
					}
				}(lo, hi)
			}
			b.StartTimer()
			close(start)
			wg.Wait()
		}
		b.StopTimer()
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*capacity), "ns/page")
	}

	b.Run("cold_fill_8k_8g", func(b *testing.B) {
		runColdFill(b, 8192, LeafPageReadCacheWriteAdmissionImmediate)
	})

	b.Run("cold_fill_32k_8g", func(b *testing.B) {
		runColdFill(b, defaultLeafPageReadCacheEntries, LeafPageReadCacheWriteAdmissionImmediate)
	})

	b.Run("adaptive_cold_fill_32k_8g", func(b *testing.B) {
		runColdFill(b, defaultLeafPageReadCacheEntries, LeafPageReadCacheWriteAdmissionAdaptive)
	})

	b.Run("warm_overwrite_32k_8g", func(b *testing.B) {
		const capacity = defaultLeafPageReadCacheEntries
		cache := newLeafPageReadCache(capacity)
		ptrs := make([]page.LeafLogPtr, capacity)
		for i := range ptrs {
			ptrs[i] = page.LeafLogPtr{
				FileID: uint32(1 + (i & 7)),
				Offset: uint64((i + 1) * page.PageSize),
			}
			cache.storeWrite(ptrs[i], templates[i&15])
		}
		var counter atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.SetParallelism(workers)
		b.RunParallel(func(pb *testing.PB) {
			idx := int(counter.Add(4096))
			for pb.Next() {
				i := idx & (capacity - 1)
				cache.storeWrite(ptrs[i], templates[i&15])
				idx++
			}
		})
	})
}
