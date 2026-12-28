package zipper

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"
)

func w24FillDistinctKey(dst []byte, idx uint64) {
	binary.LittleEndian.PutUint64(dst[0:8], idx)
	binary.LittleEndian.PutUint64(dst[len(dst)-8:], ^idx)
	seed := byte(idx*31 + 17)
	for i := 8; i < len(dst)-8; i++ {
		dst[i] = seed ^ byte(i)
	}
}

func TestW24CloneInternalKeyChunkedImmutability(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	const (
		keySize   = 64
		totalSize = (12 << 20) + (256 << 10) // > 12 MiB across multiple 2 MiB chunks
		nKeys     = totalSize / keySize
	)
	s := newMergeScratch()
	cloned := make([][]byte, nKeys)
	var src [keySize]byte

	for i := 0; i < nKeys; i++ {
		w24FillDistinctKey(src[:], uint64(i))
		out := s.cloneInternalKey(src[:])
		if cap(out) != len(out) {
			t.Fatalf("key %d: cap(out)=%d len(out)=%d, want cap==len", i, cap(out), len(out))
		}
		cloned[i] = out
	}

	if len(s.internalKeyChunks) == 0 {
		t.Fatalf("expected >12 MiB burst to span multiple chunks, got 0 overflow chunks")
	}

	// Verify every previously returned slice retained its exact bytes (no aliasing or overwrite).
	for i := 0; i < nKeys; i++ {
		w24FillDistinctKey(src[:], uint64(i))
		if !bytes.Equal(cloned[i], src[:]) {
			t.Fatalf("key %d corrupted across chunk growth", i)
		}
	}

	s.resetInternalKeyScratch()
	if s.internalKeyScratch != nil || len(s.internalKeyChunks) != 0 {
		t.Fatalf("after reset: activeNil=%v chunks=%d, want true/0", s.internalKeyScratch == nil, len(s.internalKeyChunks))
	}
	if s.internalKeyHighWaterCap != mergeInternalKeyScratchChunkMaxCap {
		t.Fatalf("internalKeyHighWaterCap = %d, want %d", s.internalKeyHighWaterCap, mergeInternalKeyScratchChunkMaxCap)
	}

	entries, totalBytes := mergeInternalKeyScratchPool.stats()
	if entries == 0 || entries > mergeInternalKeyScratchPoolMaxEntries || totalBytes > mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("after reset: pool stats=(%d, %d), want 0<entries<=%d and bytes<=%d",
			entries, totalBytes, mergeInternalKeyScratchPoolMaxEntries, mergeInternalKeyScratchPoolMaxBytes)
	}

	// Warm a second pass so all 7x2MiB chunks (14 MiB <= 16 MiB) are pooled.
	for i := 0; i < nKeys; i++ {
		_ = s.cloneInternalKey(src[:])
	}
	s.resetInternalKeyScratch()

	entries, totalBytes = mergeInternalKeyScratchPool.stats()
	if entries != 7 || totalBytes != 7*mergeInternalKeyScratchChunkMaxCap {
		t.Fatalf("after steady-state warmup: pool stats=(%d, %d), want (7, %d)",
			entries, totalBytes, 7*mergeInternalKeyScratchChunkMaxCap)
	}

	// Steady-state >12 MiB burst across GC must recycle 100% of chunks with 0 allocs.
	allocs := testing.AllocsPerRun(3, func() {
		runtime.GC()
		for i := 0; i < nKeys; i++ {
			_ = s.cloneInternalKey(src[:])
		}
		s.resetInternalKeyScratch()
	})
	if !testRaceEnabled && allocs != 0 {
		t.Fatalf("expected 0 allocs/run for steady-state >12 MiB chunked burst across GC, got %v", allocs)
	}
}

func TestW24CloneInternalKeyOversizeSingleKey(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	smallKey := w20ZipKeyMakePayload(64, 5)
	midOversize := w20ZipKeyMakePayload(mergeInternalKeyScratchChunkMaxCap+(512<<10), 19) // 2.5 MiB
	hugeOversize := w20ZipKeyMakePayload(mergeInternalKeyScratchPoolMaxCap+(256<<10), 33) // 8.25 MiB

	s := newMergeScratch()
	outSmall := s.cloneInternalKey(smallKey)
	outMid := s.cloneInternalKey(midOversize)
	outHuge := s.cloneInternalKey(hugeOversize)
	outAfter := s.cloneInternalKey(smallKey)

	if !bytes.Equal(outSmall, smallKey) {
		t.Fatalf("small key before oversize clones was corrupted")
	}
	if !bytes.Equal(outMid, midOversize) || cap(outMid) != len(outMid) {
		t.Fatalf("2.5 MiB oversize key corrupted or bad cap (len=%d cap=%d)", len(outMid), cap(outMid))
	}
	if !bytes.Equal(outHuge, hugeOversize) || cap(outHuge) != len(outHuge) {
		t.Fatalf("8.25 MiB oversize key corrupted or bad cap (len=%d cap=%d)", len(outHuge), cap(outHuge))
	}
	if !bytes.Equal(outAfter, smallKey) {
		t.Fatalf("small key after oversize clones was corrupted")
	}

	s.resetInternalKeyScratch()
	entries, totalBytes := mergeInternalKeyScratchPool.stats()
	if entries > mergeInternalKeyScratchPoolMaxEntries || totalBytes > mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("pool bounds exceeded after oversize keys: entries=%d totalBytes=%d", entries, totalBytes)
	}
	// The 8.25 MiB chunk (> poolMaxCap) must not have been pooled; only poolable chunks remain.
	if totalBytes >= len(hugeOversize) {
		t.Fatalf("expected >poolMaxCap (%d) chunk to be discarded, got pool totalBytes=%d", len(hugeOversize), totalBytes)
	}
	if s.internalKeyHighWaterCap != mergeInternalKeyScratchChunkMaxCap {
		t.Fatalf("internalKeyHighWaterCap = %d, want clamped %d", s.internalKeyHighWaterCap, mergeInternalKeyScratchChunkMaxCap)
	}
}

func TestW24CloneInternalKeyPoolBoundOnHugeBurst(t *testing.T) {
	restore := w20ZipKeyDrainPoolForTest(t)
	defer restore()

	const (
		keySize   = 64
		totalSize = 20 << 20 // exceeds 16 MiB pool budget
		nKeys     = totalSize / keySize
	)
	key := w20ZipKeyMakePayload(keySize, 77)
	s := newMergeScratch()
	for i := 0; i < nKeys; i++ {
		_ = s.cloneInternalKey(key)
	}
	s.resetInternalKeyScratch()

	entries, totalBytes := mergeInternalKeyScratchPool.stats()
	if entries > mergeInternalKeyScratchPoolMaxEntries || totalBytes > mergeInternalKeyScratchPoolMaxBytes {
		t.Fatalf("pool bounds exceeded after 20 MiB burst: entries=%d totalBytes=%d (max %d / %d)",
			entries, totalBytes, mergeInternalKeyScratchPoolMaxEntries, mergeInternalKeyScratchPoolMaxBytes)
	}
	if len(s.internalKeyChunks) != 0 || s.internalKeyScratch != nil {
		t.Fatalf("expected scratch cleared after 20 MiB burst reset")
	}
}

func BenchmarkW24CloneInternalKeyLargeBurst(b *testing.B) {
	const (
		keySize   = 64
		totalSize = 12 << 20
		nKeys     = totalSize / keySize
	)
	key := w20ZipKeyMakePayload(keySize, 43)

	b.Run("Burst12MiB_ResetInternal", func(b *testing.B) {
		mergeInternalKeyScratchPool.drain()
		defer mergeInternalKeyScratchPool.drain()

		s := newMergeScratch()
		// Two warmup passes populate the high-water mark and all 6x2MiB chunks in the pool.
		for w := 0; w < 2; w++ {
			for i := 0; i < nKeys; i++ {
				_ = s.cloneInternalKey(key)
			}
			s.resetInternalKeyScratch()
		}

		b.ReportAllocs()
		b.SetBytes(int64(nKeys * keySize))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := 0; j < nKeys; j++ {
				_ = s.cloneInternalKey(key)
			}
			s.resetInternalKeyScratch()
		}
	})

	b.Run("Burst12MiB_AcrossGC", func(b *testing.B) {
		mergeInternalKeyScratchPool.drain()
		defer mergeInternalKeyScratchPool.drain()

		s := newMergeScratch()
		for w := 0; w < 2; w++ {
			for i := 0; i < nKeys; i++ {
				_ = s.cloneInternalKey(key)
			}
			s.resetInternalKeyScratch()
		}

		b.ReportAllocs()
		b.SetBytes(int64(nKeys * keySize))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			runtime.GC()
			b.StartTimer()

			for j := 0; j < nKeys; j++ {
				_ = s.cloneInternalKey(key)
			}
			s.resetInternalKeyScratch()
		}
	})

	b.Run("Burst12MiB_ColdScratch", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(nKeys * keySize))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			mergeInternalKeyScratchPool.drain()
			s := newMergeScratch()
			b.StartTimer()

			for j := 0; j < nKeys; j++ {
				_ = s.cloneInternalKey(key)
			}
			s.resetInternalKeyScratch()
		}
	})
}
