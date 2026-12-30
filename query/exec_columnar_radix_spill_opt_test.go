package query

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func TestRadixPhase1FastBudget_HeadroomAndStrictFallback(t *testing.T) {
	t.Run("LargeBudgetUsesLockFreeFastPathWithinHeadroom", func(t *testing.T) {
		var extra atomic.Int64
		const capBytes = 64 << 20 // 64 MiB (>= 32 MiB threshold, fastCap = 48 MiB)
		store := newRadixSpillStore(8, capBytes*2, t.TempDir())
		defer store.Close()
		store.spillTrigger = capBytes
		store.setPhase1SharedBudget(&extra, capBytes)

		// Reserve 16 MiB in 64 KiB owned chunks: well below 75% fastCap (48 MiB).
		for i := 0; i < 256; i++ {
			ch := acquireRadixSpillChunk(radixMemSlabBytes)[:radixMemSlabBytes]
			if err := store.AppendOwnedChunkTransfer(i&7, ch, 1, 0); err != nil {
				t.Fatalf("AppendOwnedChunkTransfer(%d): %v", i, err)
			}
		}
		if store.phase1StrictMode.Load() {
			t.Fatalf("expected phase1StrictMode=false while within 75%% headroom")
		}
		if got, want := store.LiveMemBytes(), int64(256*radixMemSlabBytes); got != want {
			t.Fatalf("LiveMemBytes=%d want %d", got, want)
		}

		// Verify struct padding invariants keep radixPartition cache-line aligned.
		if sz := unsafe.Sizeof(radixPartition{}); sz%64 != 0 {
			t.Fatalf("sizeof(radixPartition)=%d not a multiple of 64 bytes", sz)
		}
	})

	t.Run("ExceedingCapLatchesStrictModeAndNeverOvershoots", func(t *testing.T) {
		var extra atomic.Int64
		const capBytes = 32 << 20 // 32 MiB exact threshold
		store := newRadixSpillStore(4, capBytes*2, t.TempDir())
		defer store.Close()
		store.spillTrigger = capBytes
		store.setPhase1SharedBudget(&extra, capBytes)

		// Reserve 20 MiB via fast path (within 24 MiB fastCap).
		if !store.tryReservePhase1Mem(20 << 20) {
			t.Fatal("tryReservePhase1Mem(20 MiB) failed")
		}
		if store.phase1StrictMode.Load() {
			t.Fatal("unexpected strict mode within fast headroom")
		}
		// Reserve 10 MiB extra (20+10 = 30 MiB <= 32 MiB): succeeds under mutex.
		if !store.tryReserveExtraMem(10 << 20) {
			t.Fatal("tryReserveExtraMem(10 MiB) failed")
		}
		// Another 4 MiB live exceeds 32 MiB: must fail, roll back, and latch strict mode.
		if store.tryTransferExtraToPhase1Mem(0, 4<<20) {
			t.Fatal("tryTransferExtraToPhase1Mem(0, 4 MiB) unexpectedly succeeded over cap")
		}
		if !store.phase1StrictMode.Load() {
			t.Fatal("expected phase1StrictMode=true after failed reservation")
		}
		if got := store.LiveMemBytes(); got != 20<<20 {
			t.Fatalf("LiveMemBytes=%d want %d (rollback failed)", got, 20<<20)
		}
		if got := extra.Load(); got != 10<<20 {
			t.Fatalf("extra=%d want %d", got, 10<<20)
		}
		// Atomic transfer releasing 10 MiB extra while adding 12 MiB live (20+12 = 32 MiB == cap) MUST succeed.
		if !store.tryTransferExtraToPhase1Mem(10<<20, 12<<20) {
			t.Fatal("exact-boundary transfer (release 10 MiB, add 12 MiB) failed")
		}
		if got := store.LiveMemBytes(); got != 32<<20 {
			t.Fatalf("LiveMemBytes=%d want %d", got, 32<<20)
		}
		if got := extra.Load(); got != 0 {
			t.Fatalf("extra=%d want 0", got)
		}
		// Any extra reservation now must fail and roll back cleanly.
		if store.tryReserveExtraMem(1) {
			t.Fatal("tryReserveExtraMem(1) unexpectedly succeeded at full cap")
		}
		if got := extra.Load(); got != 0 {
			t.Fatalf("extra=%d want 0 after rollback", got)
		}
	})

	t.Run("ReadPhase1BudgetGenLatchesStrictMode", func(t *testing.T) {
		var extra atomic.Int64
		const capBytes = 64 << 20
		store := newRadixSpillStore(4, capBytes*2, t.TempDir())
		defer store.Close()
		store.spillTrigger = capBytes
		store.setPhase1SharedBudget(&extra, capBytes)

		if store.phase1StrictMode.Load() {
			t.Fatal("expected strict mode false initially")
		}
		_ = store.readPhase1BudgetGen()
		if !store.phase1StrictMode.Load() {
			t.Fatal("expected readPhase1BudgetGen to latch strict mode")
		}
	})
}

func TestRadixPhase1FastBudget_ConcurrentZeroOvershootStress(t *testing.T) {
	cases := []struct {
		name     string
		capBytes int64
		chunkSz  int64
	}{
		{name: "LargeFastPathBoundary_32MiB", capBytes: 32 << 20, chunkSz: 64 << 10},
		{name: "TightBudgetStrict_256KiB", capBytes: 256 << 10, chunkSz: 8 << 10},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var extra atomic.Int64
			store := newRadixSpillStore(16, tc.capBytes*2, t.TempDir())
			defer store.Close()
			store.spillTrigger = tc.capBytes
			store.setPhase1SharedBudget(&extra, tc.capBytes)

			// Track strictly committed (returned-true) reservations independently.
			// Under any interleaving of lock-free live reservations and mutex extra
			// reservations, committedLive + committedExtra must NEVER exceed capBytes.
			var (
				committedMu    sync.Mutex
				committedLive  int64
				committedExtra int64
				maxObserved    int64
				overshoot      atomic.Bool
			)
			recordCommit := func(dLive, dExtra int64) {
				committedMu.Lock()
				committedLive += dLive
				committedExtra += dExtra
				tot := committedLive + committedExtra
				if tot > maxObserved {
					maxObserved = tot
				}
				if tot > tc.capBytes {
					overshoot.Store(true)
				}
				committedMu.Unlock()
			}

			var wg sync.WaitGroup
			// 12 goroutines hammering tryTransferExtraToPhase1Mem(0, chunkSz) (lock-free fast path).
			for w := 0; w < 12; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for iter := 0; iter < 400; iter++ {
						if store.tryTransferExtraToPhase1Mem(0, tc.chunkSz) {
							recordCommit(tc.chunkSz, 0)
							// Release via liveMemBytes so capacity recycles across boundary.
							recordCommit(-tc.chunkSz, 0)
							store.liveMemBytes.Add(-tc.chunkSz)
						}
					}
				}()
			}

			// 6 goroutines hammering tryReserveExtraMem / tryTransferExtraToPhase1Mem / releaseExtraMem.
			for w := 0; w < 6; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					delta := tc.capBytes / 16
					if delta < 4096 {
						delta = 4096
					}
					for iter := 0; iter < 250; iter++ {
						if store.tryReserveExtraMem(delta) {
							recordCommit(0, delta)
							if iter%2 == 0 {
								if store.tryTransferExtraToPhase1Mem(delta, delta) {
									recordCommit(delta, -delta)
									recordCommit(-delta, 0)
									store.liveMemBytes.Add(-delta)
								} else {
									recordCommit(0, -delta)
									store.releaseExtraMem(delta)
								}
							} else {
								recordCommit(0, -delta)
								store.releaseExtraMem(delta)
							}
						}
					}
				}(w)
			}

			// 4 goroutines hammering tryReserveScratchMem / releaseScratchMem.
			for w := 0; w < 4; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					delta := tc.capBytes / 32
					if delta < 2048 {
						delta = 2048
					}
					for iter := 0; iter < 250; iter++ {
						if store.tryReserveScratchMem(delta) {
							recordCommit(0, delta)
							recordCommit(0, -delta)
							store.releaseScratchMem(delta)
						}
					}
				}()
			}

			wg.Wait()
			if overshoot.Load() {
				t.Fatalf("budget overshoot detected: maxObserved=%d > capBytes=%d", maxObserved, tc.capBytes)
			}
			if got := store.LiveMemBytes(); got != 0 {
				t.Fatalf("LiveMemBytes leak: got %d want 0", got)
			}
			if got := extra.Load(); got != 0 {
				t.Fatalf("phase1ExtraMem leak: got %d want 0", got)
			}
			if got := store.phase1ScratchMem.Load(); got != 0 {
				t.Fatalf("phase1ScratchMem leak: got %d want 0", got)
			}
		})
	}
}

func TestRadixPhase1FastBudget_AppendOwnedChunkSpillParity(t *testing.T) {
	// Exercise full AppendOwnedChunkTransfer -> eviction -> SealForRead -> ForEachChunk
	// across the 32 MiB fast-path threshold with concurrent workers.
	var extra atomic.Int64
	const capBytes = 32 << 20
	store := newRadixSpillStore(16, capBytes*2, t.TempDir())
	defer store.Close()
	store.spillTrigger = capBytes
	store.setPhase1SharedBudget(&extra, capBytes)

	const (
		workers      = 8
		chunksPerW   = 96 // 8 * 96 * 64 KiB = 48 MiB > 32 MiB cap -> forces spill!
		rowsPerChunk = 100
	)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < chunksPerW; i++ {
				ch := acquireRadixSpillChunk(radixMemSlabBytes)[:radixMemSlabBytes]
				binary.LittleEndian.PutUint64(ch[0:8], uint64(id*1000+i))
				if err := store.AppendOwnedChunkTransfer((id+i)&15, ch, rowsPerChunk, 0); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		t.Fatalf("AppendOwnedChunkTransfer error: %v", firstErr)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	if store.LiveMemBytes() > capBytes {
		t.Fatalf("post-seal LiveMemBytes=%d > capBytes=%d", store.LiveMemBytes(), capBytes)
	}
	if store.spillCount.Load() == 0 {
		t.Fatalf("expected spills when total 48 MiB exceeds 32 MiB cap")
	}
	var totalRows int64
	var totalBytes int64
	var scratch []byte
	for p := 0; p < 16; p++ {
		totalRows += store.PartitionRowCount(p)
		if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
			totalBytes += int64(len(ch))
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk(%d): %v", p, err)
		}
	}
	wantRows := int64(workers * chunksPerW * rowsPerChunk)
	wantBytes := int64(workers * chunksPerW * radixMemSlabBytes)
	if totalRows != wantRows {
		t.Fatalf("totalRows=%d want %d", totalRows, wantRows)
	}
	if totalBytes != wantBytes {
		t.Fatalf("totalBytes=%d want %d", totalBytes, wantBytes)
	}
}

func makeFixedW5Int64PairChunk(keys []uint64) []byte {
	out := make([]byte, len(keys)*40)
	for i, k := range keys {
		off := i * 40
		hdr := k & 0x00FFFFFFFFFFFFFF // top flag byte == 0 -> hits fixedW==5 8-way fast loop
		binary.LittleEndian.PutUint64(out[off:off+8], hdr)
		binary.LittleEndian.PutUint64(out[off+8:off+16], k)
		binary.LittleEndian.PutUint64(out[off+16:off+24], k^0x55aa)
		binary.LittleEndian.PutUint64(out[off+24:off+32], 1)
		binary.LittleEndian.PutUint64(out[off+32:off+40], 100)
	}
	return out
}

func makePackedI32Int64PairChunk(keys []uint64) []byte {
	out := make([]byte, len(keys)*32)
	for i, k := range keys {
		off := i * 32
		hdr := (uint64(radixPackedI32PairFlag) << 56) | (k & radixHashPayloadMask)
		binary.LittleEndian.PutUint64(out[off:off+8], hdr)
		binary.LittleEndian.PutUint64(out[off+8:off+16], k)
		binary.LittleEndian.PutUint64(out[off+16:off+24], k*3)
		binary.LittleEndian.PutUint64(out[off+24:off+32], 1)
	}
	return out
}

func TestRadixCensusBitFilter_Packed2BitParityAndEdgeCases(t *testing.T) {
	var mul uint64 = 0x9e3779b97f4a7c15
	const payloadMask uint64 = 0x00FFFFFFFFFFFFFF

	verifyPass := func(t *testing.T, name string, fixedW int, preFlag byte, preFixedW int, allowPacked bool, chunk []byte, ref map[uint64]uint64, useWide bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			store := newRadixSpillStore(1, 0, "")
			defer store.Close()
			collector := &radixPhase2Collector{maxMem: 16 << 20, store: store}
			mem := &radixCensusMemTracker{collector: collector, store: store}

			bf := acquireRadixCensusBitFilter()
			rc := int64(len(ref))
			if rc < 40000 {
				rc = 40000
			}
			if !bf.prepare(rc, 8<<20, mem) {
				t.Fatal("bf.prepare failed")
			}

			var samples []uint64
			if err := bf.markChunkInt64Pair(context.Background(), chunk, fixedW, preFlag, preFixedW, allowPacked, 10, &samples, mem); err != nil {
				t.Fatalf("markChunkInt64Pair: %v", err)
			}

			var totalRows int64
			for _, c := range ref {
				totalRows += int64(c)
			}
			if bf.seen2Bits == 0 {
				// Fast short-circuit path: every key in ref must have count == 1.
				if bf.totalRows != int64(len(ref)) {
					t.Fatalf("totalRows=%d want %d", bf.totalRows, len(ref))
				}
				for k, c := range ref {
					if c != 1 {
						t.Fatalf("seen2Bits==0 missed duplicate key %x count=%d", k, c)
					}
				}
				releaseRadixCensusBitFilter(bf, mem)
				if got := collector.activeHTMem.Load(); got != 0 {
					t.Fatalf("activeHTMem leak: %d", got)
				}
				return
			}

			samples = samples[:0]
			bf.singletonCnt = 0
			if useWide {
				wideTbl, ok := acquireRadixPartCensusTableWithMem(int(bf.seen2Bits*2+64), 4<<20, mem)
				if !ok {
					t.Fatal("acquireRadixPartCensusTableWithMem failed")
				}
				if err := bf.filterChunkInt64Pair(context.Background(), chunk, fixedW, preFlag, preFixedW, allowPacked, 10, &samples, nil, wideTbl, 4<<20, mem); err != nil {
					t.Fatalf("filterChunkInt64Pair(wide): %v", err)
				}
				gotDistinct := int64(wideTbl.count) + bf.singletonCnt
				if gotDistinct != int64(len(ref)) {
					t.Fatalf("wide distinct=%d want %d (wideTbl=%d singletons=%d)", gotDistinct, len(ref), wideTbl.count, bf.singletonCnt)
				}
				gotCounts := make(map[uint64]uint64, wideTbl.count)
				for _, sl := range wideTbl.slots {
					if sl.count > 0 {
						gotCounts[sl.key] = sl.count
					}
				}
				for k, wantC := range ref {
					if wantC > 1 {
						if gotC := gotCounts[k]; gotC != wantC {
							t.Fatalf("wide key %x count=%d want %d", k, gotC, wantC)
						}
					} else if gotC, ok := gotCounts[k]; ok && gotC != 1 {
						t.Fatalf("wide singleton collision key %x count=%d want 1", k, gotC)
					}
				}
				for _, sk := range samples {
					if ref[sk] != 1 {
						t.Fatalf("wide singleton sample %x has ref count %d want 1", sk, ref[sk])
					}
				}
				releaseRadixPartCensusTable(wideTbl)
			} else {
				subTbl, ok := acquireRadixCensusL2SubTableWithMem(int(bf.seen2Bits*2+64), 4<<20, mem)
				if !ok {
					t.Fatal("acquireRadixCensusL2SubTableWithMem failed")
				}
				if err := bf.filterChunkInt64Pair(context.Background(), chunk, fixedW, preFlag, preFixedW, allowPacked, 10, &samples, subTbl, nil, 4<<20, mem); err != nil {
					t.Fatalf("filterChunkInt64Pair(sub): %v", err)
				}
				gotDistinct := int64(subTbl.count) + bf.singletonCnt
				if gotDistinct != int64(len(ref)) {
					t.Fatalf("sub distinct=%d want %d (subTbl=%d singletons=%d)", gotDistinct, len(ref), subTbl.count, bf.singletonCnt)
				}
				gotCounts := make(map[uint64]uint64, subTbl.count)
				for i, c := range subTbl.counts {
					if c > 0 {
						gotCounts[subTbl.keys[i]] = uint64(c)
					}
				}
				for k, wantC := range ref {
					if wantC > 1 {
						if gotC := gotCounts[k]; gotC != wantC {
							t.Fatalf("sub key %x count=%d want %d", k, gotC, wantC)
						}
					} else if gotC, ok := gotCounts[k]; ok && gotC != 1 {
						t.Fatalf("sub singleton collision key %x count=%d want 1", k, gotC)
					}
				}
				for _, sk := range samples {
					if ref[sk] != 1 {
						t.Fatalf("sub singleton sample %x has ref count %d want 1", sk, ref[sk])
					}
				}
				releaseRadixCensusL2SubTable(subTbl)
			}

			releaseRadixCensusBitFilter(bf, mem)
			if got := collector.activeHTMem.Load(); got != 0 {
				t.Fatalf("activeHTMem leak: %d", got)
			}
		})
	}

	// 1. Q32-like FixedW=5 chunk with non-multiple-of-8 length, same-batch duplicates,
	//    heavy hitters, and >64 candidates (exercises candBuf flush threshold).
	var keysW5 []uint64
	refW5 := make(map[uint64]uint64, 25000)
	for i := uint64(1); i <= 24983; i++ {
		k := (i * mul) & payloadMask
		keysW5 = append(keysW5, k)
		refW5[k]++
	}
	// Inject 300 duplicate keys including adjacent same-batch triples/quads.
	for d := uint64(1); d <= 300; d++ {
		k := (d * mul) & payloadMask
		reps := int(d%5) + 1
		for r := 0; r < reps; r++ {
			keysW5 = append(keysW5, k)
			refW5[k]++
		}
	}
	verifyPass(t, "FixedW5_SubTbl_Parity", 5, 0, 0, false, makeFixedW5Int64PairChunk(keysW5), refW5, false)
	verifyPass(t, "FixedW5_WideTbl_Parity", 5, 0, 0, false, makeFixedW5Int64PairChunk(keysW5), refW5, true)

	// 2. PackedI32 chunk with non-multiple-of-8 tail (length % 8 == 5).
	verifyPass(t, "PackedI32_SubTbl_Parity", 5, 0, 0, true, makePackedI32Int64PairChunk(keysW5), refW5, false)
	verifyPass(t, "PackedI32_WideTbl_Parity", 5, 0, 0, true, makePackedI32Int64PairChunk(keysW5), refW5, true)

	// 3. Low-cardinality Q30-like chunk (ZERO singletons, all duplicates!).
	var keysQ30 []uint64
	refQ30 := make(map[uint64]uint64, 50)
	for r := 0; r < 1000; r++ {
		for g := uint64(1); g <= 50; g++ {
			k := (g * mul) & payloadMask
			keysQ30 = append(keysQ30, k)
			refQ30[k]++
		}
	}
	verifyPass(t, "Q30_ZeroSingletons_FixedW5", 5, 0, 0, false, makeFixedW5Int64PairChunk(keysQ30), refQ30, false)

	// 4. Mixed preAgg (rowCnt > 1, rowCnt == 0, rowCnt == 1) + packedI32 + fixedW=5.
	const preFlag byte = 0x40
	const preFixedW = 6
	var mixed []byte
	refMixed := make(map[uint64]uint64)
	// First 16 fixedW=5 records (hits 8-way loop).
	for i := uint64(1); i <= 16; i++ {
		k := (i * mul) & payloadMask
		mixed = append(mixed, makeFixedW5Int64PairChunk([]uint64{k})...)
		refMixed[k]++
	}
	// Pre-aggregated record with rowCnt = 7.
	kPre := (uint64(10) * mul) & payloadMask
	var preRec [preFixedW * 8]byte
	binary.LittleEndian.PutUint64(preRec[0:8], (uint64(preFlag)<<56)|kPre)
	binary.LittleEndian.PutUint64(preRec[24:32], 7)
	mixed = append(mixed, preRec[:]...)
	refMixed[kPre] += 7
	// Pre-aggregated record with rowCnt = 0 (must be ignored).
	kZero := (uint64(999999) * mul) & payloadMask
	binary.LittleEndian.PutUint64(preRec[0:8], (uint64(preFlag)<<56)|kZero)
	binary.LittleEndian.PutUint64(preRec[24:32], 0)
	mixed = append(mixed, preRec[:]...)
	// Pre-aggregated record for a brand-new key with rowCnt = 4.
	kPreOnly := (uint64(500001) * mul) & payloadMask
	binary.LittleEndian.PutUint64(preRec[0:8], (uint64(preFlag)<<56)|kPreOnly)
	binary.LittleEndian.PutUint64(preRec[24:32], 4)
	mixed = append(mixed, preRec[:]...)
	refMixed[kPreOnly] += 4
	// Followed by 11 packedI32 records (8-way + 3 scalar tail).
	var packedTail []uint64
	for i := uint64(1); i <= 11; i++ {
		k := ((i + 100) * mul) & radixHashPayloadMask
		packedTail = append(packedTail, k)
		refMixed[k]++
	}
	mixed = append(mixed, makePackedI32Int64PairChunk(packedTail)...)
	verifyPass(t, "Mixed_PreAgg_Packed_FixedW5", 5, preFlag, preFixedW, true, mixed, refMixed, false)

	// 5. Verify addBatchOnes existing-key update at exact growAt under tight budget
	//    and errCensusWide64 detection.
	t.Run("AddBatchOnes_GrowAndWide64AndTightBudget", func(t *testing.T) {
		tbl, ok := acquireRadixCensusL2SubTableWithMem(16, 0, nil)
		if !ok {
			t.Fatal("acquireRadixCensusL2SubTableWithMem failed")
		}
		defer releaseRadixCensusL2SubTable(tbl)
		// Fill to exact growAt.
		initKeys := make([]uint64, tbl.growAt)
		for i := range initKeys {
			initKeys[i] = uint64(i+1) * mul
		}
		if err := tbl.addBatchOnes(initKeys, 0); err != nil {
			t.Fatalf("addBatchOnes fill: %v", err)
		}
		if tbl.count != tbl.growAt {
			t.Fatalf("count=%d want %d", tbl.count, tbl.growAt)
		}
		// Updating EXISTING keys at growAt must succeed even when budget forbids growing!
		tightBudget := int64(len(tbl.counts)) * 12 // exact current size, cannot double
		if err := tbl.addBatchOnes(initKeys, tightBudget); err != nil {
			t.Fatalf("addBatchOnes existing keys at growAt under tight budget failed: %v", err)
		}
		for i, c := range tbl.counts {
			if c != 0 && c != 2 {
				t.Fatalf("slot %d count=%d want 2", i, c)
			}
		}
		// Inserting a NEW key under tightBudget must return errCensusOverflow.
		if err := tbl.addBatchOnes([]uint64{uint64(999999) * mul}, tightBudget); !errors.Is(err, errCensusOverflow) {
			t.Fatalf("expected errCensusOverflow, got %v", err)
		}
		// Saturating count to MaxUint32-1 triggers errCensusWide64.
		tbl.overflow = false
		for i := range tbl.counts {
			if tbl.counts[i] != 0 {
				tbl.counts[i] = math.MaxUint32 - 1
				if err := tbl.addBatchOnes([]uint64{tbl.keys[i]}, 0); !errors.Is(err, errCensusWide64) {
					t.Fatalf("expected errCensusWide64, got %v", err)
				}
				break
			}
		}
	})
}

func BenchmarkRadixSpillStore_AppendOwnedChunkTransfer_Parallel(b *testing.B) {
	var extra atomic.Int64
	const capBytes = 19 << 30 // 19 GiB (representative 192-core server budget)
	store := newRadixSpillStore(512, capBytes*2, b.TempDir())
	defer store.Close()
	store.spillTrigger = capBytes
	store.setPhase1SharedBudget(&extra, capBytes)

	var partSeq atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		p := int(partSeq.Add(1)-1) & 511
		for pb.Next() {
			if !store.tryTransferExtraToPhase1Mem(0, radixMemSlabMedBytes) {
				b.Fatal("tryTransferExtraToPhase1Mem failed unexpectedly")
			}
			store.liveMemBytes.Add(-radixMemSlabMedBytes)
			p = (p + 1) & 511
		}
	})
}

func BenchmarkRadixCensusBitFilter_Q32Partition_FixedW5(b *testing.B) {
	const (
		nRows        = 195312 // 100M / 512 partitions
		mask  uint64 = 0x00FFFFFFFFFFFFFF
	)
	var mul uint64 = 0x9e3779b97f4a7c15
	keys := make([]uint64, nRows)
	for i := 0; i < nRows; i++ {
		if i%50 == 0 && i > 0 {
			keys[i] = keys[i-50] // ~2% duplicates, ~98% unique (Q32-like)
		} else {
			keys[i] = (uint64(i+1) * mul) & mask
		}
	}
	chunk := makeFixedW5Int64PairChunk(keys)
	ctx := context.Background()

	b.Run("MarkAndFilter_EndToEnd", func(b *testing.B) {
		bf := acquireRadixCensusBitFilter()
		defer releaseRadixCensusBitFilter(bf, nil)
		subTbl, ok := acquireRadixCensusL2SubTableWithMem(32768, 0, nil)
		if !ok {
			b.Fatal("acquireRadixCensusL2SubTableWithMem failed")
		}
		defer releaseRadixCensusL2SubTable(subTbl)
		var samples [16]uint64
		b.ReportAllocs()
		b.SetBytes(int64(len(chunk)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !bf.prepare(nRows, 0, nil) {
				b.Fatal("prepare failed")
			}
			s := samples[:0]
			if err := bf.markChunkInt64Pair(ctx, chunk, 5, 0, 0, false, 10, &s, nil); err != nil {
				b.Fatalf("mark: %v", err)
			}
			if !subTbl.reset(int(bf.seen2Bits*2+bf.seen2Bits/4+64), 0) {
				b.Fatal("subTbl.reset failed")
			}
			s = samples[:0]
			bf.singletonCnt = 0
			if err := bf.filterChunkInt64Pair(ctx, chunk, 5, 0, 0, false, 10, &s, subTbl, nil, 0, nil); err != nil {
				b.Fatalf("filter: %v", err)
			}
		}
	})

	b.Run("MarkOnly", func(b *testing.B) {
		bf := acquireRadixCensusBitFilter()
		defer releaseRadixCensusBitFilter(bf, nil)
		var samples [16]uint64
		b.ReportAllocs()
		b.SetBytes(int64(len(chunk)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !bf.prepare(nRows, 0, nil) {
				b.Fatal("prepare failed")
			}
			s := samples[:0]
			if err := bf.markChunkInt64Pair(ctx, chunk, 5, 0, 0, false, 10, &s, nil); err != nil {
				b.Fatalf("mark: %v", err)
			}
		}
	})

	b.Run("FilterOnly", func(b *testing.B) {
		bf := acquireRadixCensusBitFilter()
		defer releaseRadixCensusBitFilter(bf, nil)
		if !bf.prepare(nRows, 0, nil) {
			b.Fatal("prepare failed")
		}
		var samples [16]uint64
		s := samples[:0]
		if err := bf.markChunkInt64Pair(ctx, chunk, 5, 0, 0, false, 10, &s, nil); err != nil {
			b.Fatalf("mark: %v", err)
		}
		subTbl, ok := acquireRadixCensusL2SubTableWithMem(int(bf.seen2Bits*2+bf.seen2Bits/4+64), 0, nil)
		if !ok {
			b.Fatal("acquireRadixCensusL2SubTableWithMem failed")
		}
		defer releaseRadixCensusL2SubTable(subTbl)
		b.ReportAllocs()
		b.SetBytes(int64(len(chunk)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !subTbl.reset(int(bf.seen2Bits*2+bf.seen2Bits/4+64), 0) {
				b.Fatal("subTbl.reset failed")
			}
			s = samples[:0]
			bf.singletonCnt = 0
			if err := bf.filterChunkInt64Pair(ctx, chunk, 5, 0, 0, false, 10, &s, subTbl, nil, 0, nil); err != nil {
				b.Fatalf("filter: %v", err)
			}
		}
	})
}
