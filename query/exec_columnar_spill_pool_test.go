package query

import (
	"runtime"
	"sync"
	"testing"
)

func TestRadixSpillChunkFreelist_SurvivesGCAndRespectsBound(t *testing.T) {
	sizes := []struct {
		capBytes int
		maxLen   int
	}{
		{radixMemSlabTinyBytes, radixSpillChunk4KMaxRetain},
		{radixMemSlabSmallBytes, radixSpillChunk8KMaxRetain},
		{radixMemSlabMedBytes, radixSpillChunk16KMaxRetain},
		{radixMemSlabBytes, radixSpillChunk64KMaxRetain},
	}

	for _, sc := range sizes {
		// Acquire and release a chunk, run GC twice, verify pointer identity is preserved.
		ch := acquireRadixSpillChunk(sc.capBytes)
		if len(ch) != 0 || cap(ch) != sc.capBytes {
			t.Fatalf("acquire(%d): got len=%d cap=%d", sc.capBytes, len(ch), cap(ch))
		}
		ptr := &ch[:1][0]
		releaseRadixSpillChunk(ch)
		runtime.GC()
		runtime.GC()
		ch2 := acquireRadixSpillChunk(sc.capBytes)
		if &ch2[:1][0] != ptr {
			t.Fatalf("freelist(%d) did not retain chunk across GC", sc.capBytes)
		}
		releaseRadixSpillChunk(ch2)
	}

	// Verify concurrent acquire/release is race-free and stays within maxLen bound.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bufs := make([][]byte, 0, 64)
			for i := 0; i < 64; i++ {
				bufs = append(bufs, acquireRadixSpillChunk(radixMemSlabBytes))
			}
			for _, b := range bufs {
				releaseRadixSpillChunk(b)
			}
		}()
	}
	wg.Wait()

	radixSpillChunk64KPool.mu.Lock()
	gotLen := len(radixSpillChunk64KPool.entries)
	radixSpillChunk64KPool.mu.Unlock()
	if gotLen > radixSpillChunk64KMaxRetain {
		t.Fatalf("64K freelist len=%d exceeds max=%d", gotLen, radixSpillChunk64KMaxRetain)
	}
}

func BenchmarkRadixSpillChunkAcquireReleaseAcrossGC(b *testing.B) {
	// Pre-warm 16 chunks of 64 KiB.
	const burst = 16
	chunks := make([][]byte, burst)
	for i := 0; i < burst; i++ {
		chunks[i] = acquireRadixSpillChunk(radixMemSlabBytes)
	}
	for i := 0; i < burst; i++ {
		releaseRadixSpillChunk(chunks[i])
	}
	runtime.GC()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < burst; j++ {
			chunks[j] = acquireRadixSpillChunk(radixMemSlabBytes)
		}
		for j := 0; j < burst; j++ {
			releaseRadixSpillChunk(chunks[j])
		}
	}
}
