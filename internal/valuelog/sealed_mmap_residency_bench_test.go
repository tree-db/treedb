package valuelog

import (
	"fmt"
	"runtime"
	"testing"
)

// BenchmarkSealedLazyMmapAdmissionScale isolates the per-call manager-lock cost
// of sealed mmap residency accounting, eviction candidate collection, and
// demotion admission across growing total segment counts (N) with a fixed live
// mapped cap.
func BenchmarkSealedLazyMmapAdmissionScale(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("mmap unsupported on windows")
	}
	const capSegs = 16
	for _, numSegs := range []int{64, 512, 2048} {
		b.Run(fmt.Sprintf("N=%d/cap=%d", numSegs, capSegs), func(b *testing.B) {
			m, segs, clk := setupSealedThrashFixture(b, numSegs, 2, 4096, capSegs)
			targetFit := segs[capSegs].file
			targetSize := targetFit.SizeBestEffort()
			if targetSize <= 0 {
				b.Fatalf("expected positive segment size")
			}

			// Map capSegs-1 segments so admit_fit succeeds without eviction.
			for i := 0; i < capSegs-1; i++ {
				if _, err := segs[i].file.ReadAppend(segs[i].ptr, false, nil); err != nil {
					b.Fatalf("warmup map seg %d: %v", i, err)
				}
			}

			b.Run("admit_fit", func(b *testing.B) {
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					m.mu.Lock()
					ok, _ := m.allowSealedLazyMmapLocked(targetFit, targetSize)
					m.mu.Unlock()
					if !ok {
						b.Fatalf("expected allowSealedLazyMmapLocked to admit under cap")
					}
				}
			})

			b.Run("demote_check", func(b *testing.B) {
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					m.mu.Lock()
					_ = m.allowDemotedCurrentMmapLocked(targetFit, 0)
					m.mu.Unlock()
				}
			})

			// Fill the final slot so over-cap admission collects eviction candidates.
			lastCap := segs[capSegs-1]
			if _, err := lastCap.file.ReadAppend(lastCap.ptr, false, nil); err != nil {
				b.Fatalf("warmup map lastCap: %v", err)
			}
			now := clk.now()

			b.Run("admit_over_cap_candidates", func(b *testing.B) {
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					m.mu.Lock()
					// Keep the token bucket empty and clear only the target's retry
					// deadline so every iteration exercises the full residency check
					// and eviction-candidate selection path without madvise syscalls.
					m.sealedMmapEvictBucket[1] = sealedMmapEvictRateBucket{
						initialized: true,
						tokens:      0,
						lastRefill:  now,
					}
					m.clearSealedMmapCooldownLocked(targetFit.ID)
					ok, reason := m.allowSealedLazyMmapLocked(targetFit, targetSize)
					m.mu.Unlock()
					if ok || reason != sealedLazyMmapDenyNone {
						b.Fatalf("unexpected rate-limited admission result: ok=%v reason=%v", ok, reason)
					}
				}
			})
		})
	}
}
