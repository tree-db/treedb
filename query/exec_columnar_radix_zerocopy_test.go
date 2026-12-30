package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"runtime/debug"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
)

func TestRadixSpillStore_AppendOwnedChunkZeroCopyAndSpill(t *testing.T) {
	t.Run("ZeroCopyPointerIdentityAndSparseCoalesce", func(t *testing.T) {
		store := newRadixSpillStore(8, 0, "")
		defer store.Close()

		// Full chunk (>= cap/2): must be handed off zero-copy without memmove.
		ch1 := acquireRadixSpillChunk(radixMemSlabTinyBytes)
		ch1 = ch1[:radixMemSlabTinyBytes-16]
		for i := range ch1 {
			ch1[i] = byte(i*7 + 3)
		}
		ptr1 := &ch1[0]
		if err := store.AppendOwnedChunk(2, ch1, 100); err != nil {
			t.Fatalf("AppendOwnedChunk full: %v", err)
		}
		if len(store.parts[2].chunks) != 1 {
			t.Fatalf("chunks=%d want=1", len(store.parts[2].chunks))
		}
		if &store.parts[2].chunks[0][0] != ptr1 {
			t.Fatalf("expected zero-copy backing array pointer identity, got copy")
		}
		if store.LiveMemBytes() != radixMemSlabTinyBytes {
			t.Fatalf("LiveMemBytes=%d want=%d", store.LiveMemBytes(), radixMemSlabTinyBytes)
		}

		// Second full chunk (16 KiB): also zero-copy.
		ch2 := acquireRadixSpillChunk(radixMemSlabMedBytes)
		ch2 = ch2[:radixMemSlabMedBytes-64]
		for i := range ch2 {
			ch2[i] = byte(i*11 + 5)
		}
		ptr2 := &ch2[0]
		if err := store.AppendOwnedChunk(2, ch2, 200); err != nil {
			t.Fatalf("AppendOwnedChunk med: %v", err)
		}
		if len(store.parts[2].chunks) != 2 {
			t.Fatalf("chunks=%d want=2", len(store.parts[2].chunks))
		}
		if &store.parts[2].chunks[1][0] != ptr2 {
			t.Fatalf("expected zero-copy pointer identity for 16K chunk")
		}

		// Tiny tail (< cap/2) that fits in trailing 64 bytes of ch2: must coalesce
		// without adding a new chunk or increasing liveMemBytes.
		beforeLive := store.LiveMemBytes()
		ch3 := acquireRadixSpillChunk(radixMemSlabTinyBytes)
		ch3 = ch3[:32]
		for i := range ch3 {
			ch3[i] = byte(0xA0 + i)
		}
		if err := store.AppendOwnedChunk(2, ch3, 1); err != nil {
			t.Fatalf("AppendOwnedChunk tiny tail: %v", err)
		}
		if len(store.parts[2].chunks) != 2 {
			t.Fatalf("expected tiny tail to coalesce into existing chunk, got chunks=%d", len(store.parts[2].chunks))
		}
		if store.LiveMemBytes() != beforeLive {
			t.Fatalf("LiveMemBytes changed on coalesce: got=%d want=%d", store.LiveMemBytes(), beforeLive)
		}
		if store.PartitionRowCount(2) != 301 {
			t.Fatalf("rowCount=%d want=301", store.PartitionRowCount(2))
		}
		wantTotal := int64((radixMemSlabTinyBytes - 16) + (radixMemSlabMedBytes - 64) + 32)
		if store.PartitionTotalBytes(2) != wantTotal {
			t.Fatalf("totalBytes=%d want=%d", store.PartitionTotalBytes(2), wantTotal)
		}

		var got []byte
		var scratch []byte
		if err := store.ForEachChunk(2, &scratch, func(ch []byte) error {
			got = append(got, ch...)
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk: %v", err)
		}
		if int64(len(got)) != wantTotal {
			t.Fatalf("streamed bytes=%d want=%d", len(got), wantTotal)
		}
		store.ReleasePartition(2)
		if store.LiveMemBytes() != 0 {
			t.Fatalf("LiveMemBytes after ReleasePartition=%d want=0", store.LiveMemBytes())
		}
	})

	t.Run("ConcurrentAppendOwnedChunkWithSpill", func(t *testing.T) {
		const (
			numParts    = 16
			numWorkers  = 8
			chunksEach  = 12
			payloadSize = 3500
		)
		store := newRadixSpillStore(numParts, 256*1024, "")
		defer store.Close()

		var wg sync.WaitGroup
		errCh := make(chan error, numWorkers)
		for wi := 0; wi < numWorkers; wi++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for p := 0; p < numParts; p++ {
					for k := 0; k < chunksEach; k++ {
						slabCap := radixMemSlabTinyBytes
						if k%3 == 1 {
							slabCap = radixMemSlabSmallBytes
						}
						ch := acquireRadixSpillChunk(slabCap)[:payloadSize]
						fill := byte((p*31 + id*7 + k) & 0xFF)
						for i := range ch {
							ch[i] = fill
						}
						if err := store.AppendOwnedChunk(p, ch, 10); err != nil {
							errCh <- err
							return
						}
					}
				}
			}(wi)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent AppendOwnedChunk: %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if store.spilledParts.Load() == 0 {
			t.Fatalf("expected disk spill under 256 KiB budget")
		}
		var scratch []byte
		wantBytes := int64(numWorkers * chunksEach * payloadSize)
		wantRows := int64(numWorkers * chunksEach * 10)
		for p := 0; p < numParts; p++ {
			if rc := store.PartitionRowCount(p); rc != wantRows {
				t.Fatalf("part %d rows=%d want=%d", p, rc, wantRows)
			}
			if tb := store.PartitionTotalBytes(p); tb != wantBytes {
				t.Fatalf("part %d bytes=%d want=%d", p, tb, wantBytes)
			}
			var seen int64
			if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
				if len(ch)%payloadSize != 0 {
					return fmt.Errorf("unexpected chunk len %d", len(ch))
				}
				for off := 0; off < len(ch); off += payloadSize {
					b0 := ch[off]
					for i := 1; i < payloadSize; i++ {
						if ch[off+i] != b0 {
							return fmt.Errorf("corrupted chunk byte at off=%d+%d", off, i)
						}
					}
				}
				seen += int64(len(ch))
				return nil
			}); err != nil {
				t.Fatalf("ForEachChunk(%d): %v", p, err)
			}
			if seen != wantBytes {
				t.Fatalf("part %d streamed=%d want=%d", p, seen, wantBytes)
			}
			store.ReleasePartition(p)
		}
		if store.LiveMemBytes() != 0 {
			t.Fatalf("LiveMemBytes after releasing all parts=%d want=0", store.LiveMemBytes())
		}
	})

	t.Run("ClosedStoreReleasesOwnedChunk", func(t *testing.T) {
		store := newRadixSpillStore(8, 0, "")
		store.Close()
		ch := acquireRadixSpillChunk(radixMemSlabTinyBytes)[:128]
		if err := store.AppendOwnedChunk(0, ch, 1); err == nil {
			t.Fatalf("expected error on closed store")
		}
	})

	t.Run("InlineChunkAliasesClearedOnGrowSpillAndRelease", func(t *testing.T) {
		// Regression for Codex P2: growing p.chunks beyond chunksInline (4 slots)
		// must clear chunksInline so oversized/non-pooled chunks are never pinned
		// after ReleasePartition, spillPartitionLocked, or Close.
		store := newRadixSpillStore(4, 0, "")
		defer store.Close()

		const bigSize = 128 * 1024 // non-pooled (> 64 KiB)
		for i := 0; i < 6; i++ {
			ch := make([]byte, bigSize)
			ch[0] = byte(i + 1)
			if err := store.AppendOwnedChunk(1, ch, 1); err != nil {
				t.Fatalf("AppendOwnedChunk(%d): %v", i, err)
			}
		}
		for i, alias := range store.parts[1].chunksInline {
			if alias != nil {
				t.Fatalf("chunksInline[%d] retained alias after growing past inline cap", i)
			}
		}
		store.ReleasePartition(1)
		if store.LiveMemBytes() != 0 {
			t.Fatalf("LiveMemBytes=%d want=0", store.LiveMemBytes())
		}
		for i, alias := range store.parts[1].chunksInline {
			if alias != nil {
				t.Fatalf("chunksInline[%d] non-nil after ReleasePartition", i)
			}
		}

		// Also verify the spill path clears inline aliases on grown partitions.
		spillStore := newRadixSpillStore(4, 0, "")
		defer spillStore.Close()
		for i := 0; i < 6; i++ {
			ch := make([]byte, bigSize)
			ch[0] = byte(i + 10)
			if err := spillStore.AppendOwnedChunk(2, ch, 1); err != nil {
				t.Fatalf("spillStore.AppendOwnedChunk(%d): %v", i, err)
			}
		}
		if err := spillStore.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}
		if spillStore.LiveMemBytes() != 0 {
			t.Fatalf("spillStore LiveMemBytes=%d want=0", spillStore.LiveMemBytes())
		}
		for i, alias := range spillStore.parts[2].chunksInline {
			if alias != nil {
				t.Fatalf("spillStore chunksInline[%d] non-nil after spill", i)
			}
		}
	})
}

func TestRadixZeroCopyWorker_LayoutLazyProgressiveAndRelease(t *testing.T) {
	// Verify slab sizing policy across budget regimes.
	if got := chooseRadixZeroCopyMaxSlab(16, 1024, 4<<30, 2<<30); got != radixMemSlabMedBytes {
		t.Fatalf("16x1024@4G maxSlab=%d want=%d (16 KiB)", got, radixMemSlabMedBytes)
	}
	if got := chooseRadixZeroCopyMaxSlab(4, 512, 512<<20, 256<<20); got != radixMemSlabBytes {
		t.Fatalf("4x512@512M maxSlab=%d want=%d (64 KiB)", got, radixMemSlabBytes)
	}
	if got := chooseRadixZeroCopyMaxSlab(4, 16, 256<<10, 128<<10); got != 0 {
		t.Fatalf("4x16@256K maxSlab=%d want=0 (compact staging)", got)
	}
	if got := chooseRadixZeroCopyMaxSlab(2, 8, 64<<10, 32<<10); got != 0 {
		t.Fatalf("2x8@64K maxSlab=%d want=0 (compact staging)", got)
	}

	// Verify lazy allocation (untouched partitions remain nil), progressive
	// step-up (4K -> 8K -> 16K), oversized tuple (> 64 KiB), and sparse tail
	// compaction in flushAll.
	const numParts = 32
	store := newRadixSpillStore(numParts, 0, "")
	defer store.Close()

	zc := acquireRadixPhase1ZeroCopyBufs(numParts)
	w := &radixPhase1Worker{
		zcMeta:   zc,
		zeroCopy: true,
		maxSlab:  radixMemSlabMedBytes, // 16 KiB cap
		bufs:     zc.bufs,
		counts:   zc.counts,
		flushes:  zc.flushes,
	}
	defer w.release()

	// Write enough tuples into partition 3 to cross 4K -> 8K -> 16K.
	const recBytes = 64
	const totalRecs = 600 // 38,400 bytes -> flushes 4K, 8K, 16K, leaves tail
	for i := 0; i < totalRecs; i++ {
		b, n, err := w.reserveBufSlow(3, recBytes, store)
		if err != nil {
			t.Fatalf("reserveBufSlow(%d): %v", i, err)
		}
		binary.LittleEndian.PutUint64(b[n:], uint64(i))
		w.bufs[3] = b
		w.counts[3]++
	}

	// Untouched partitions must still be nil (0 bytes allocated).
	for p := 0; p < numParts; p++ {
		if p != 3 && w.bufs[p] != nil {
			t.Fatalf("expected untouched partition %d to stay nil, got cap=%d", p, cap(w.bufs[p]))
		}
	}
	if w.flushes[3] < 2 {
		t.Fatalf("expected progressive flushes >= 2, got %d", w.flushes[3])
	}
	if cap(w.bufs[3]) != radixMemSlabMedBytes {
		t.Fatalf("expected steady-state chunk cap=%d, got=%d", radixMemSlabMedBytes, cap(w.bufs[3]))
	}

	// Write an oversized tuple (> 64 KiB) into partition 7.
	const bigNeed = 70 * 1024
	bBig, nBig, err := w.reserveBufSlow(7, bigNeed, store)
	if err != nil {
		t.Fatalf("reserveBufSlow oversized: %v", err)
	}
	if nBig != 0 || len(bBig) != bigNeed {
		t.Fatalf("oversized n=%d len=%d want 0/%d", nBig, len(bBig), bigNeed)
	}
	bBig[0] = 0x5A
	bBig[bigNeed-1] = 0xA5
	w.bufs[7] = bBig
	w.counts[7]++

	// Write a tiny 128-byte tail into partition 11 (will compact via AppendChunk on flushAll).
	bTiny, _, err := w.reserveBufSlow(11, 128, store)
	if err != nil {
		t.Fatalf("reserveBufSlow tiny: %v", err)
	}
	bTiny[0] = 0x77
	w.bufs[11] = bTiny
	w.counts[11]++

	if err := w.flushAll(store); err != nil {
		t.Fatalf("flushAll: %v", err)
	}
	if store.PartitionRowCount(3) != totalRecs || store.PartitionTotalBytes(3) != totalRecs*recBytes {
		t.Fatalf("part 3 rows=%d bytes=%d want=%d/%d", store.PartitionRowCount(3), store.PartitionTotalBytes(3), totalRecs, totalRecs*recBytes)
	}
	if store.PartitionRowCount(7) != 1 || store.PartitionTotalBytes(7) != bigNeed {
		t.Fatalf("part 7 rows=%d bytes=%d want=1/%d", store.PartitionRowCount(7), store.PartitionTotalBytes(7), bigNeed)
	}
	if store.PartitionRowCount(11) != 1 || store.PartitionTotalBytes(11) != 128 {
		t.Fatalf("part 11 rows=%d bytes=%d want=1/128", store.PartitionRowCount(11), store.PartitionTotalBytes(11))
	}

	// Verify early release without flushAll frees owned chunks cleanly (cancel path).
	zc2 := acquireRadixPhase1ZeroCopyBufs(numParts)
	w2 := &radixPhase1Worker{
		zcMeta:   zc2,
		zeroCopy: true,
		maxSlab:  radixMemSlabMedBytes,
		bufs:     zc2.bufs,
		counts:   zc2.counts,
		flushes:  zc2.flushes,
	}
	if _, _, err := w2.reserveBufSlow(5, 64, store); err != nil {
		t.Fatalf("w2 reserveBufSlow: %v", err)
	}
	w2.counts[5] = 1
	w2.release()
	if w2.bufs != nil || w2.zcMeta != nil {
		t.Fatalf("expected w2.release to clear state")
	}
}

func TestRadixZeroCopyHighCore_LayoutAndSlabScaling(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	t.Run("PartitionLayoutHighCoreAndSmallHostParity", func(t *testing.T) {
		// Small hosts (< 64 workers) keep 512 unbounded and 1024 at >= 4 GiB.
		// High-core hosts (>= 64 workers) cap at 512 parts (2.67 parts/core at 192c)
		// to keep workers*numParts L3-resident and avoid 196K-stream slab fragmentation.
		for _, tc := range []struct {
			name      string
			workers   int
			maxMem    int64
			wantParts int
			wantBuf   int
		}{
			{"small_16w_unbounded", 16, 0, 512, 4096},
			{"boundary_63w_unbounded", 63, 0, 512, 4096},
			{"high_64w_unbounded", 64, 0, 512, 4096},
			{"high_65w_unbounded", 65, 0, 512, 4096},
			{"high_128w_unbounded", 128, 0, 512, 4096},
			{"high_192w_unbounded", 192, 0, 512, 4096},
			{"small_16w_3GiB", 16, 3 << 30, 512, 4096},
			{"small_16w_4GiB", 16, 4 << 30, 1024, 4096},
			{"small_16w_16MiB", 16, 16 << 20, 256, 1024},
			{"high_192w_3GiB", 192, 3 << 30, 512, 4096},
			{"high_192w_4GiB", 192, 4 << 30, 512, 4096},
			{"high_192w_64GiB", 192, 64 << 30, 512, 4096},
		} {
			gotParts, gotBuf := chooseRadixPartitionLayout(tc.workers, tc.maxMem)
			if gotParts != tc.wantParts || gotBuf != tc.wantBuf {
				t.Errorf("%s: chooseRadixPartitionLayout(%d, %d) = (%d, %d), want (%d, %d)",
					tc.name, tc.workers, tc.maxMem, gotParts, gotBuf, tc.wantParts, tc.wantBuf)
			}
		}

		// Tight budget with 192 workers must shrink numParts and workerBufBytes safely
		// for the capped Phase-1 worker count (phase1ScatterWorkers(192)).
		parts, buf := chooseRadixPartitionLayout(192, 16<<20)
		if parts < radixMinPartitions || parts&(parts-1) != 0 {
			t.Fatalf("192w@16MiB: invalid parts=%d", parts)
		}
		if parts >= radixDefaultPartitions {
			t.Fatalf("192w@16MiB: expected numParts to shrink below %d, got %d", radixDefaultPartitions, parts)
		}
		p1w := phase1ScatterWorkers(192)
		if int64(p1w)*int64(parts)*int64(buf) > (16<<20)/4 {
			t.Fatalf("192w@16MiB: staging=%d exceeds maxMem/4=%d", int64(p1w)*int64(parts)*int64(buf), (16<<20)/4)
		}
	})

	t.Run("HighCoreZeroCopyActive", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			workers      int
			activeParts  int
			maxMem       int64
			spillTrigger int64
			wantMin      int
		}{
			{"65w_512p_unbounded", 65, 512, 0, 0, radixMemSlabTinyBytes},
			{"65w_1024p_unbounded", 65, 1024, 0, 0, radixMemSlabTinyBytes},
			{"128w_512p_unbounded", 128, 512, 0, 0, radixMemSlabTinyBytes},
			{"128w_1024p_unbounded", 128, 1024, 0, 0, radixMemSlabTinyBytes},
			{"192w_512p_unbounded", 192, 512, 0, 0, radixMemSlabTinyBytes},
			{"192w_1024p_unbounded", 192, 1024, 0, 0, radixMemSlabTinyBytes},
			{"65w_1024p_64GiB", 65, 1024, 64 << 30, 56 << 30, radixMemSlabTinyBytes},
			{"128w_1024p_64GiB", 128, 1024, 64 << 30, 56 << 30, radixMemSlabTinyBytes},
			{"192w_1024p_64GiB_notrigger", 192, 1024, 64 << 30, 0, radixMemSlabTinyBytes},
			{"192w_1024p_64GiB_trigger", 192, 1024, 64 << 30, 56 << 30, radixMemSlabTinyBytes},
			{"192w_512p_3GiB_trigger", 192, 512, 3 << 30, 2560 << 20, radixMemSlabTinyBytes},
			{"192w_1024p_6GiB_trigger", 192, 1024, 6 << 30, 5376 << 20, radixMemSlabTinyBytes},
		} {
			got := chooseRadixZeroCopyMaxSlabWithInputs(tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger, 0, math.MaxInt64)
			if got < tc.wantMin {
				t.Errorf("%s: chooseRadixZeroCopyMaxSlabWithInputs(%d, %d, %d, %d, 0, unbounded) = %d, want >= %d",
					tc.name, tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger, got, tc.wantMin)
			}
		}
	})

	t.Run("MediumAndTightBudgetNeverExceedMaxMem", func(t *testing.T) {
		// Medium-budget safety: maxMem=3GiB, spillTrigger=2560MiB leaves 512MiB
		// headroom, which is < 192*1024*4KiB (768MiB), so zero-copy must disable (0)
		// rather than letting spillTrigger + worker slab budget exceed maxMem.
		if got := chooseRadixZeroCopyMaxSlab(192, 1024, 3<<30, 2560<<20); got != 0 {
			t.Fatalf("192x1024@3GiB/2560MiB: got=%d want=0 (would exceed maxMem)", got)
		}
		if got := chooseRadixZeroCopyMaxSlab(192, 1024, 4<<30, 3584<<20); got != 0 {
			t.Fatalf("192x1024@4GiB/3584MiB: got=%d want=0 (would exceed maxMem)", got)
		}

		// Tight budgets must still return 0.
		for _, parts := range []int{16, 512, 1024} {
			if got := chooseRadixZeroCopyMaxSlab(192, parts, 16<<20, 8<<20); got != 0 {
				t.Fatalf("192x%d@16MiB: got=%d want=0", parts, got)
			}
		}

		// Sweep spill store configurations to prove spillTrigger + slabBudget <= maxMem.
		for _, maxMem := range []int64{16 << 20, 2 << 30, 3 << 30, 4 << 30, 6 << 30, 64 << 30} {
			for _, parts := range []int{512, 1024} {
				store := newRadixSpillStore(parts, maxMem, "")
				trigger := store.spillTrigger
				store.Close()
				for _, workers := range []int{16, 65, 128, 192} {
					slab := chooseRadixZeroCopyMaxSlab(workers, parts, maxMem, trigger)
					if slab > 0 {
						worstBudget := int64(workers) * int64(parts) * int64(slab)
						if trigger+worstBudget > maxMem {
							t.Errorf("workers=%d parts=%d maxMem=%d trigger=%d slab=%d: trigger+budget=%d > maxMem",
								workers, parts, maxMem, trigger, slab, trigger+worstBudget)
						}
					}
				}
			}
		}

		// Preserve spillTrigger / (activeParts*2) clamp (independent of GOMEMLIMIT).
		if got := chooseRadixZeroCopyMaxSlabWithInputs(192, 512, 0, 4<<20, 0, math.MaxInt64); got != radixMemSlabTinyBytes {
			t.Fatalf("spillTrigger perPartCap 4KiB: got=%d want=%d", got, radixMemSlabTinyBytes)
		}
		if got := chooseRadixZeroCopyMaxSlabWithInputs(192, 512, 0, 2<<20, 0, math.MaxInt64); got != 0 {
			t.Fatalf("spillTrigger perPartCap 2KiB: got=%d want=0", got)
		}
	})

	t.Run("SmallHostParityWith8f8dec2f", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			workers      int
			activeParts  int
			maxMem       int64
			spillTrigger int64
			want         int
		}{
			{"1w_512p_unbounded", 1, 512, 0, 0, radixMemSlabBytes},
			{"8w_512p_unbounded", 8, 512, 0, 0, radixMemSlabMedBytes},
			{"16w_512p_unbounded", 16, 512, 0, 0, radixMemSlabMedBytes},
			{"16w_1024p_unbounded", 16, 1024, 0, 0, radixMemSlabSmallBytes},
			{"16w_512p_3GiB", 16, 512, 3 << 30, 2560 << 20, radixMemSlabMedBytes},
			{"16w_1024p_4GiB", 16, 1024, 4 << 30, 3584 << 20, radixMemSlabMedBytes},
			{"16w_1024p_64GiB", 16, 1024, 64 << 30, 56 << 30, radixMemSlabMedBytes},
			{"16w_512p_16MiB", 16, 512, 16 << 20, 8 << 20, 0},
		} {
			got := chooseRadixZeroCopyMaxSlabWithInputs(tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger, 0, math.MaxInt64)
			if got != tc.want {
				t.Errorf("%s: got=%d want=%d", tc.name, got, tc.want)
			}
		}
	})

	t.Run("FiniteGoMemLimitAndSafetyCeiling", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			workers      int
			activeParts  int
			maxMem       int64
			spillTrigger int64
			goMemLimit   int64
			want         int
		}{
			// Finite GOMEMLIMIT clamps maxMem==0 budget to goMemLimit/4.
			{"192w_1024p_gomemlimit_1GiB", 192, 1024, 0, 0, 1 << 30, 0},
			{"192w_512p_gomemlimit_1GiB", 192, 512, 0, 0, 1 << 30, 0},
			{"65w_512p_gomemlimit_1GiB", 65, 512, 0, 0, 1 << 30, radixMemSlabTinyBytes},
			{"192w_1024p_gomemlimit_2GiB", 192, 1024, 0, 0, 2 << 30, 0},
			{"192w_512p_gomemlimit_2GiB", 192, 512, 0, 0, 2 << 30, radixMemSlabTinyBytes},
			{"128w_1024p_gomemlimit_2GiB", 128, 1024, 0, 0, 2 << 30, radixMemSlabTinyBytes},
			{"192w_1024p_gomemlimit_4GiB", 192, 1024, 0, 0, 4 << 30, radixMemSlabTinyBytes},
			{"16w_512p_gomemlimit_64MiB", 16, 512, 0, 0, 64 << 20, 0},
			{"16w_512p_gomemlimit_0", 16, 512, 0, 0, 0, 0},
			{"16w_512p_gomemlimit_unbounded", 16, 512, 0, 0, math.MaxInt64, radixMemSlabMedBytes},
			// Unbounded 2 GiB safety ceiling prevents runaway allocation on extreme worker counts.
			{"512w_1024p_at_2GiB_cap", 512, 1024, 0, 0, math.MaxInt64, radixMemSlabTinyBytes},
			{"513w_1024p_above_2GiB_cap", 513, 1024, 0, 0, math.MaxInt64, 0},
			{"1024w_1024p_above_2GiB_cap", 1024, 1024, 0, 0, math.MaxInt64, 0},
			// Exhausted spillTrigger headroom and overflow guards.
			{"spillTrigger_eq_maxMem", 16, 512, 1 << 30, 1 << 30, math.MaxInt64, 0},
			{"spillTrigger_gt_maxMem", 16, 512, 1 << 30, 2 << 30, math.MaxInt64, 0},
			{"overflow_workers_parts", math.MaxInt, 1024, 0, 0, math.MaxInt64, 0},
		} {
			got := chooseRadixZeroCopyMaxSlabWithInputs(tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger, 0, tc.goMemLimit)
			if got != tc.want {
				t.Errorf("%s: got=%d want=%d", tc.name, got, tc.want)
			}
		}

		// Verify chooseRadixZeroCopyMaxSlab delegates using the live runtime GOMEMLIMIT.
		liveLimit := debug.SetMemoryLimit(-1)
		for _, tc := range []struct {
			workers      int
			activeParts  int
			maxMem       int64
			spillTrigger int64
		}{
			{16, 512, 0, 0},
			{65, 512, 0, 0},
			{128, 1024, 0, 0},
			{192, 512, 0, 0},
			{192, 1024, 0, 0},
			{192, 1024, 64 << 30, 56 << 30},
		} {
			got := chooseRadixZeroCopyMaxSlab(tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger)
			want := chooseRadixZeroCopyMaxSlabWithInputs(tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger, 0, liveLimit)
			if got != want {
				t.Errorf("wrapper(%d, %d, %d, %d) = %d, want %d (liveLimit=%d)",
					tc.workers, tc.activeParts, tc.maxMem, tc.spillTrigger, got, want, liveLimit)
			}
		}
	})

	t.Run("ReservedDictAndLUTHeadroomNeverExceedsMaxMem", func(t *testing.T) {
		// Regression for Codex P2: dictPinCap and lutMemCap deducted from
		// store.spillTrigger in execRadixGroupByPass must also be excluded from
		// available zero-copy slab headroom so spillTrigger + dictPinCap +
		// lutMemCap + slabBudget <= maxMem.
		const (
			mem4GiB  = int64(4) << 30
			mem64GiB = int64(64) << 30
		)
		// 192w x 1024p @ 4 GiB: newRadixSpillStore starts spillTrigger at 3584 MiB
		// (512 MiB headroom). Deducting 1 GiB dictPinCap lowers spillTrigger to
		// 2560 MiB, leaving only 512 MiB unreserved headroom (< 768 MiB needed for
		// 192*1024*4KiB), so zero-copy must disable (0) instead of overshooting 4 GiB.
		if got := chooseRadixZeroCopyMaxSlabWithReserved(192, 1024, mem4GiB, 2560<<20, 1<<30); got != 0 {
			t.Fatalf("192x1024@4GiB dictPin=1GiB: got=%d want=0", got)
		}
		if got := chooseRadixZeroCopyMaxSlabWithReserved(192, 1024, mem4GiB, 3072<<20, 512<<20); got != 0 {
			t.Fatalf("192x1024@4GiB lutMem=512MiB: got=%d want=0", got)
		}
		if got := chooseRadixZeroCopyMaxSlabWithReserved(192, 1024, mem4GiB, 2048<<20, (1<<30)+(512<<20)); got != 0 {
			t.Fatalf("192x1024@4GiB dictPin+lutMem=1.5GiB: got=%d want=0", got)
		}

		// 192w x 1024p @ 64 GiB with both dictPin (16 GiB) and lutMem (8 GiB)
		// reserved (spillTrigger=32 GiB) still leaves 8 GiB headroom >= 768 MiB.
		if got := chooseRadixZeroCopyMaxSlabWithReserved(192, 1024, mem64GiB, 32<<30, (16<<30)+(8<<30)); got < radixMemSlabTinyBytes {
			t.Fatalf("192x1024@64GiB dictPin+lutMem=24GiB: got=%d want>=%d", got, radixMemSlabTinyBytes)
		}

		// 192w x 512p @ 3 GiB with both dictPin (768 MiB) and lutMem (384 MiB)
		// reserved (spillTrigger=1408 MiB) leaves 512 MiB headroom >= 384 MiB.
		if got := chooseRadixZeroCopyMaxSlabWithReserved(192, 512, 3<<30, 1408<<20, (768<<20)+(384<<20)); got != radixMemSlabTinyBytes {
			t.Fatalf("192x512@3GiB dictPin+lutMem=1152MiB: got=%d want=%d", got, radixMemSlabTinyBytes)
		}

		// Small-host parity with both dictPin and lutMem reserved.
		if got := chooseRadixZeroCopyMaxSlabWithReserved(16, 1024, mem4GiB, 2048<<20, (1<<30)+(512<<20)); got != radixMemSlabMedBytes {
			t.Fatalf("16x1024@4GiB dictPin+lutMem=1.5GiB: got=%d want=%d", got, radixMemSlabMedBytes)
		}

		// Exhausted headroom via reservedBytes.
		if got := chooseRadixZeroCopyMaxSlabWithReserved(16, 512, 1<<30, 512<<20, 512<<20); got != 0 {
			t.Fatalf("exhausted reservedBytes: got=%d want=0", got)
		}

		// Mirror execRadixGroupByPass spillTrigger + dictPinCap + lutMemCap
		// accounting across regimes and verify the combined budget never exceeds maxMem.
		for _, maxMem := range []int64{16 << 20, 2 << 30, 3 << 30, 4 << 30, 6 << 30, 64 << 30} {
			for _, parts := range []int{512, 1024} {
				for _, withDict := range []bool{false, true} {
					for _, withFilter := range []bool{false, true} {
						store := newRadixSpillStore(parts, maxMem, "")
						trigger := store.spillTrigger
						store.Close()

						var dictPinCap, lutMemCap int64
						if withDict && maxMem >= 4096 {
							dictPinCap = maxMem / 4
							if reduced := trigger - dictPinCap; reduced >= 4096 {
								trigger = reduced
							} else if maxMem/4 >= 1024 {
								trigger = maxMem / 4
							} else {
								trigger = 1024
							}
						}
						if withFilter {
							if maxMem >= 8192 {
								lutMemCap = maxMem / 8
							} else if maxMem >= 4096 {
								lutMemCap = maxMem / 4
							} else {
								lutMemCap = maxMem
							}
							if reduced := trigger - lutMemCap; reduced >= 4096 {
								trigger = reduced
							} else if maxMem/4 >= 1024 {
								trigger = maxMem / 4
							} else {
								trigger = 1024
							}
						}
						reserved := dictPinCap + lutMemCap
						for _, workers := range []int{16, 65, 128, 192} {
							slab := chooseRadixZeroCopyMaxSlabWithReserved(workers, parts, maxMem, trigger, reserved)
							if slab > 0 {
								slabBudget := int64(workers) * int64(parts) * int64(slab)
								if trigger+reserved+slabBudget > maxMem {
									t.Errorf("workers=%d parts=%d maxMem=%d dict=%v filter=%v: trigger(%d)+reserved(%d)+slabBudget(%d)=%d > maxMem",
										workers, parts, maxMem, withDict, withFilter, trigger, reserved, slabBudget, trigger+reserved+slabBudget)
								}
							}
						}
					}
				}
			}
		}
	})
}

func TestRadixPartTable_PreSizeFromRowCountAndTotalBytes(t *testing.T) {
	// Build a packed chunk for Int64Int64String + COUNT(*) with 2,500 unique
	// keys and 64-byte strings (total string payload = 160,000 bytes).
	plan := &radixGroupByPlan{
		shape:               radixShapeInt64Int64String,
		numIntKeys:          2,
		hasStrKey:           true,
		countStarOnly:       true,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          28,
		preAggFixedBytes:    36,
		supportsLocalPreAgg: true,
		preAggBit:           8,
	}

	const numRows = 2500
	const strLen = 64
	recSize := plan.fixedBytes + strLen
	chunk := make([]byte, numRows*recSize)
	pos := 0
	for i := 0; i < numRows; i++ {
		k0 := int64(i + 1)
		k1 := int64(i % 60)
		s := fmt.Sprintf("search-phrase-presize-%05d-%s", i, strings.Repeat("x", strLen-28))
		if len(s) != strLen {
			t.Fatalf("unexpected str len %d", len(s))
		}
		h := radixHashInt64Int64String(k0, k1, []byte(s), 0, 0)
		binary.LittleEndian.PutUint64(chunk[pos:], packRadixHdr(h, 0))
		binary.LittleEndian.PutUint64(chunk[pos+8:], uint64(k0))
		binary.LittleEndian.PutUint64(chunk[pos+16:], uint64(k1))
		binary.LittleEndian.PutUint32(chunk[pos+24:], uint32(strLen))
		copy(chunk[pos+28:], s)
		pos += recSize
	}

	tbl, err := newRadixPartTableWithBytes(plan, 0, numRows, int64(len(chunk)), 0, NullSemanticsSQL, false)
	if err != nil {
		t.Fatalf("newRadixPartTableWithBytes: %v", err)
	}
	wantArena := numRows * strLen
	if cap(tbl.strArena) < wantArena {
		t.Fatalf("strArena cap=%d want>=%d (from totalBytes)", cap(tbl.strArena), wantArena)
	}
	if cap(tbl.entI64I64Str) < numRows {
		t.Fatalf("entI64I64Str cap=%d want>=%d", cap(tbl.entI64I64Str), numRows)
	}
	if cap(tbl.counts) < numRows {
		t.Fatalf("counts cap=%d want>=%d", cap(tbl.counts), numRows)
	}
	initArenaCap := cap(tbl.strArena)
	initEntCap := cap(tbl.entI64I64Str)

	if err := tbl.consumeChunk(context.Background(), chunk); err != nil {
		t.Fatalf("consumeChunk: %v", err)
	}
	if tbl.growCount != 0 {
		t.Fatalf("expected 0 bucket rehashes with pre-sizing, got growCount=%d", tbl.growCount)
	}
	if cap(tbl.strArena) != initArenaCap {
		t.Fatalf("strArena reallocated during consumeChunk: init=%d after=%d", initArenaCap, cap(tbl.strArena))
	}
	if cap(tbl.entI64I64Str) != initEntCap {
		t.Fatalf("entI64I64Str reallocated during consumeChunk: init=%d after=%d", initEntCap, cap(tbl.entI64I64Str))
	}
	if tbl.count != numRows {
		t.Fatalf("count=%d want=%d", tbl.count, numRows)
	}

	// Verify cross-shape reuse via resetForNextPartitionWithBytes pre-sizes
	// when transitioning from a small Int64 table to a larger Int64Int64String table.
	smallPlan := &radixGroupByPlan{shape: radixShapeInt64, numIntKeys: 1, countStarOnly: true, packHashMask: true, keyOffset: 8, fixedBytes: 16}
	reused, err := newRadixPartTableWithBytes(smallPlan, 0, 16, 256, 0, NullSemanticsSQL, false)
	if err != nil {
		t.Fatalf("small table: %v", err)
	}
	reused.plan = plan
	reused.resetForNextPartitionWithBytes(0, numRows, int64(len(chunk)), 0)
	if cap(reused.strArena) < wantArena || cap(reused.entI64I64Str) < numRows {
		t.Fatalf("resetForNextPartitionWithBytes did not pre-size: arena=%d ent=%d", cap(reused.strArena), cap(reused.entI64I64Str))
	}
	if err := reused.consumeChunk(context.Background(), chunk); err != nil {
		t.Fatalf("reused consumeChunk: %v", err)
	}
	if reused.growCount != 0 {
		t.Fatalf("expected 0 rehashes on reused table, got %d", reused.growCount)
	}

	// Verify tight budget pre-sizing never exceeds budget/2 and never causes
	// false errRadixPartitionTooLarge on skewed/repeating keys.
	const tightBudget = 64 * 1024
	tightTbl, err := newRadixPartTableWithBytes(plan, 0, 100000, 10*1024*1024, tightBudget, NullSemanticsSQL, false)
	if err != nil {
		t.Fatalf("tight budget newRadixPartTableWithBytes failed: %v", err)
	}
	if tightTbl.memBytes() > tightBudget/2+64 {
		t.Fatalf("tight pre-sizing exceeded budget/2: memBytes=%d budget=%d", tightTbl.memBytes(), tightBudget)
	}
}

func TestColumnarRadixGroupBy_FilteredDenseAndZeroCopyParity(t *testing.T) {
	const numRows = 8000
	rows := make([]map[string]any, numRows)
	longTail := strings.Repeat("z", 18*1024) // > 16 KiB oversized string key
	for i := 0; i < numRows; i++ {
		phrase := fmt.Sprintf("p-%04d", i%317)
		if i%11 == 0 {
			phrase = ""
		} else if i == 123 || i == 4567 {
			phrase = longTail
		}
		rows[i] = map[string]any{
			"WatchID":         int64(100000 + (i % 2500)),
			"UserID":          int64(5000 + (i % 701)),
			"ClientIP":        int64(100 + (i % 193)),
			"SearchEngineID":  int64(i % 9),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(640 + (i%8)*160),
			"BigVal":          int64(i * 13),
			"Score":           float64(i%29) * 0.75,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    phrase,
			"URL":             fmt.Sprintf("https://zero-copy.example/%04d", i%401),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	cases := []struct {
		name string
		plan QueryPlan
		opts QueryOptions
	}{
		{
			name: "filtered_dense_int64_count_star",
			plan: QueryPlan{
				Filter: Bin(OpGt, Field("SearchEngineID"), Lit(Int64Value(2))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "c"}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("WatchID")}},
				Limit:   20,
			},
			opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8},
		},
		{
			name: "filtered_dense_int64_pair_two_int_vals",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "c"},
						{Op: AggSum, Expr: Field("IsRefresh"), Name: "s"},
						{Op: AggAvg, Expr: Field("ResolutionWidth"), Name: "a"},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("SearchEngineID")}, {Expr: Field("ClientIP")}},
				Limit:   20,
			},
			opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8},
		},
		{
			name: "filtered_dense_i64_str_with_oversized_key",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "c"}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("SearchPhrase")}},
				Limit:   20,
			},
			opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8},
		},
		{
			name: "unfiltered_dense_i64_extract_str_q18_with_oversized_key",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "c"}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
				Limit:   20,
			},
			opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8},
		},
		{
			name: "filtered_dense_i64_extract_str_q18",
			plan: QueryPlan{
				Filter: Bin(OpGte, Field("SearchEngineID"), Lit(Int64Value(3))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "c"}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
				Limit:   20,
			},
			opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, tc.opts, false)
			if !tel.usedRadix {
				t.Fatalf("%s: expected radix path", tc.name)
			}
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, tc.opts, true)
			assertRowsExactMatch(t, tc.name, got, want, true)
		})
	}
}

// ---------------------------------------------------------------------------
// Direct Phase-1 Scatter & Phase-2 Pre-Size Microbenchmarks (for A/B vs main)
// ---------------------------------------------------------------------------

func makeSyntheticRadixBatch(nRows int) *collections.ProjectedColumnBatch {
	k0 := make([]int64, nRows)
	k1 := make([]int64, nRows)
	v0 := make([]int64, nRows)
	v1 := make([]int64, nRows)
	etCodes := make([]int64, nRows)
	spCodes := make([]int64, nRows)

	const etDictLen = 3600
	var etArena bytes.Buffer
	etOffs := make([]uint32, etDictLen+1)
	for i := 0; i < etDictLen; i++ {
		etOffs[i] = uint32(etArena.Len())
		fmt.Fprintf(&etArena, "2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60)
	}
	etOffs[etDictLen] = uint32(etArena.Len())

	const spDictLen = 4096
	var spArena bytes.Buffer
	spOffs := make([]uint32, spDictLen+1)
	for i := 0; i < spDictLen; i++ {
		spOffs[i] = uint32(spArena.Len())
		fmt.Fprintf(&spArena, "search-phrase-query-term-%05d", i)
	}
	spOffs[spDictLen] = uint32(spArena.Len())

	for r := 0; r < nRows; r++ {
		// High-cardinality unique keys so adaptive local pre-agg bypasses immediately
		// and pure Phase-1 scatter throughput is measured.
		k0[r] = int64(r)*2654435761 + 17
		k1[r] = int64(r%65536) * 40503
		v0[r] = int64(r & 1)
		v1[r] = int64(800 + (r%5)*160)
		etCodes[r] = int64(r % etDictLen)
		spCodes[r] = int64(r % spDictLen)
	}

	return &collections.ProjectedColumnBatch{
		Rows: nRows,
		Columns: []collections.ProjectedColumnSlice{
			{Kind: collections.ProjectedColumnInt64, Int64s: k0},
			{Kind: collections.ProjectedColumnInt64, Int64s: k1},
			{Kind: collections.ProjectedColumnInt64, Int64s: v0},
			{Kind: collections.ProjectedColumnInt64, Int64s: v1},
			{Kind: collections.ProjectedColumnString, DictArena: etArena.Bytes(), DictOffsets: etOffs, DictCodes: etCodes},
			{Kind: collections.ProjectedColumnString, DictArena: spArena.Bytes(), DictOffsets: spOffs, DictCodes: spCodes},
		},
	}
}

func BenchmarkRadixPhase1Scatter_Int64Pair_TwoVals(b *testing.B) {
	const (
		nRows    = 262144
		numParts = 512
	)
	batch := makeSyntheticRadixBatch(nRows)
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64Pair,
		numIntKeys:    2,
		intKeys:       [2]radixIntKeySource{{colSlot: 0}, {colSlot: 1}},
		aggInputs:     []radixAggInput{{colSlot: 2, needVal: true, valPos: 0}, {colSlot: 3, needVal: true, valPos: 1}},
		valInputCount: 2,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    40,
	}
	cp := &CompiledPlan{}
	ctx := context.Background()
	shift := uint(64 - bits.TrailingZeros(uint(numParts)))

	for _, mode := range []struct {
		name     string
		zeroCopy bool
	}{
		{"StagingCopy", false},
		{"ZeroCopy", true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(nRows) * 40)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store := newRadixSpillStore(numParts, 0, "")
				var w *radixPhase1Worker
				if mode.zeroCopy {
					zc := acquireRadixPhase1ZeroCopyBufs(numParts)
					w = &radixPhase1Worker{
						zcMeta:   zc,
						zeroCopy: true,
						maxSlab:  radixMemSlabMedBytes,
						bufs:     zc.bufs,
						counts:   zc.counts,
						flushes:  zc.flushes,
					}
				} else {
					st := acquireRadixPhase1Staging(numParts, radixHighPartWorkerBufBytes)
					w = &radixPhase1Worker{
						staging: st,
						bufs:    st.bufs,
						counts:  st.counts,
					}
				}
				if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
					b.Fatalf("partitionBatchRadix: %v", err)
				}
				if err := w.flushAll(store); err != nil {
					b.Fatalf("flushAll: %v", err)
				}
				w.release()
				store.Close()
			}
		})
	}
}

func BenchmarkRadixPhase1Scatter_Int64ExtractDictStr_Q18(b *testing.B) {
	const (
		nRows    = 262144
		numParts = 512
	)
	batch := makeSyntheticRadixBatch(nRows)
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64Int64String,
		numIntKeys:    2,
		hasStrKey:     true,
		intKeys:       [2]radixIntKeySource{{colSlot: 0}, {colSlot: 4, isExtract: true, extractField: extractFieldMinute, isStrExtract: true}},
		strKeySlot:    5,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    28,
	}
	cp := &CompiledPlan{}
	ctx := context.Background()
	shift := uint(64 - bits.TrailingZeros(uint(numParts)))

	for _, mode := range []struct {
		name     string
		zeroCopy bool
	}{
		{"StagingCopy", false},
		{"ZeroCopy", true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(nRows) * 58)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store := newRadixSpillStore(numParts, 0, "")
				var w *radixPhase1Worker
				if mode.zeroCopy {
					zc := acquireRadixPhase1ZeroCopyBufs(numParts)
					w = &radixPhase1Worker{
						zcMeta:   zc,
						zeroCopy: true,
						maxSlab:  radixMemSlabMedBytes,
						bufs:     zc.bufs,
						counts:   zc.counts,
						flushes:  zc.flushes,
					}
				} else {
					st := acquireRadixPhase1Staging(numParts, radixHighPartWorkerBufBytes)
					w = &radixPhase1Worker{
						staging: st,
						bufs:    st.bufs,
						counts:  st.counts,
					}
				}
				if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
					b.Fatalf("partitionBatchRadix: %v", err)
				}
				if err := w.flushAll(store); err != nil {
					b.Fatalf("flushAll: %v", err)
				}
				w.release()
				store.Close()
			}
		})
	}
}

func BenchmarkRadixPhase1Scatter_Int64DictStr_Filtered_Q16(b *testing.B) {
	const (
		nRows    = 262144
		numParts = 512
	)
	batch := makeSyntheticRadixBatch(nRows)
	matched := make([]int, 0, nRows/2)
	for r := 0; r < nRows; r += 2 {
		matched = append(matched, r)
	}
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64String,
		numIntKeys:    1,
		hasStrKey:     true,
		intKeys:       [2]radixIntKeySource{{colSlot: 0}},
		strKeySlot:    5,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    20,
	}
	cp := &CompiledPlan{}
	ctx := context.Background()
	shift := uint(64 - bits.TrailingZeros(uint(numParts)))

	b.ReportAllocs()
	b.SetBytes(int64(len(matched)) * 50)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store := newRadixSpillStore(numParts, 0, "")
		zc := acquireRadixPhase1ZeroCopyBufs(numParts)
		w := &radixPhase1Worker{
			zcMeta:   zc,
			zeroCopy: true,
			maxSlab:  radixMemSlabMedBytes,
			bufs:     zc.bufs,
			counts:   zc.counts,
			flushes:  zc.flushes,
		}
		if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, true, matched, nil); err != nil {
			b.Fatalf("partitionBatchRadix: %v", err)
		}
		if err := w.flushAll(store); err != nil {
			b.Fatalf("flushAll: %v", err)
		}
		w.release()
		store.Close()
	}
}

func BenchmarkRadixPhase2ConsumeChunk_Int64Int64Str_PreSized(b *testing.B) {
	const (
		numRows = 50000
		strLen  = 48
	)
	plan := &radixGroupByPlan{
		shape:               radixShapeInt64Int64String,
		numIntKeys:          2,
		hasStrKey:           true,
		countStarOnly:       true,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          28,
		preAggFixedBytes:    36,
		supportsLocalPreAgg: true,
		preAggBit:           8,
	}
	recSize := plan.fixedBytes + strLen
	chunk := make([]byte, numRows*recSize)
	pos := 0
	for i := 0; i < numRows; i++ {
		k0 := int64(uint64(i) * 11400714819323198485)
		k1 := int64(i % 60)
		s := fmt.Sprintf("bench-phrase-%06d-%s", i, strings.Repeat("a", strLen-20))
		h := radixHashInt64Int64String(k0, k1, []byte(s), 0, 0)
		binary.LittleEndian.PutUint64(chunk[pos:], packRadixHdr(h, 0))
		binary.LittleEndian.PutUint64(chunk[pos+8:], uint64(k0))
		binary.LittleEndian.PutUint64(chunk[pos+16:], uint64(k1))
		binary.LittleEndian.PutUint32(chunk[pos+24:], uint32(strLen))
		copy(chunk[pos+28:], s)
		pos += recSize
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.SetBytes(int64(len(chunk)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl, err := newRadixPartTableWithBytes(plan, 0, numRows, int64(len(chunk)), 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatalf("newRadixPartTableWithBytes: %v", err)
		}
		if err := tbl.consumeChunk(ctx, chunk); err != nil {
			b.Fatalf("consumeChunk: %v", err)
		}
		if tbl.count != numRows {
			b.Fatalf("count=%d want=%d", tbl.count, numRows)
		}
	}
}
