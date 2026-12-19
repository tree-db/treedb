package caching

import (
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestAutoHotWriteRoutes(t *testing.T) {
	t.Run("large_payload_fast_path_yields_to_measured_winner", func(t *testing.T) {
		sel := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecZSTD)
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateBlockZSTD
		sel.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.20, samples: 8}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.38, throughput: 1.50, samples: 8}

		mode, codec, handled, inHold := sel.tryLargePayloadFastPath(64<<10, nil, valuelog.BlockCodecZSTD, vlogAutoBalanced)
		if inHold {
			t.Fatalf("unexpected hold: mode=%v codec=%v", mode, codec)
		}
		if handled && codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("tryLargePayloadFastPath returned stale currentCandidate codec=%v instead of measured winner MinLZ (mode=%v)", codec, mode)
		}

		// Calling choose() must select MinLZ and emit the 5 shared bounded counters.
		mode2, codec2, _ := sel.choose(false, 64<<10, 64<<10)
		if mode2 != vlogWriteBlock || codec2 != valuelog.BlockCodecMinLZ {
			t.Fatalf("choose() got mode=%v codec=%v, want (block, minlz)", mode2, codec2)
		}
		cnt := sel.decisionCounters()
		if cnt.RequestedIntent == "" || cnt.EffectiveIntent == "" || cnt.WinnerCodec != "minlz" || cnt.SkipReason == "" {
			t.Fatalf("unexpected bounded decision counters: %+v", cnt)
		}
	})

	t.Run("entropy_transition_holdoff_and_recovery_reprobe", func(t *testing.T) {
		const holdBytes = 64 << 10
		const probeBytes = 16 << 10
		sel := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, holdBytes, probeBytes, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0

		// Phase 1: compressible text wins MinLZ.
		for i := 0; i < 6; i++ {
			sel.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 8<<10, 2<<10, 4000, false)
		}
		mode, codec, _ := sel.choose(false, 8<<10, 8<<10)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("phase 1 expected block/minlz, got mode=%v codec=%v", mode, codec)
		}

		// Phase 2: noisy incompressible streak triggers holdoff with holdoff_active=true.
		for i := 0; i < compresspolicy.Gen0IncompressibleBypassStreak; i++ {
			sel.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 16<<10, 16<<10, 4000, false)
		}
		sel.mu.Lock()
		sel.holdRemaining = holdBytes
		sel.probeRemaining = probeBytes
		sel.syncFastStateLocked()
		sel.mu.Unlock()

		hm, _, handled, inHold := sel.tryLargePayloadFastPath(8<<10, nil, valuelog.BlockCodecMinLZ, vlogAutoBalanced)
		if !handled || !inHold || hm != vlogWriteOff {
			t.Fatalf("phase 2 expected holdoff bypass, got handled=%t inHold=%t mode=%v", handled, inHold, hm)
		}
		if cnt := sel.decisionCounters(); !cnt.HoldoffActive || cnt.SkipReason != "incompressible_holdoff" {
			t.Fatalf("phase 2 expected HoldoffActive=true, got %+v", cnt)
		}

		// Phase 3: hold expires -> recovery probe fires -> compressible observation recovers.
		pm, pc, probe := sel.choose(false, holdBytes, holdBytes)
		if !probe || pm == vlogWriteOff {
			t.Fatalf("phase 3 expected recovery probe, got mode=%v codec=%v probe=%t", pm, pc, probe)
		}
		if cnt := sel.decisionCounters(); cnt.SkipReason != "recovery_probe" {
			t.Fatalf("phase 3 expected recovery_probe counter, got %+v", cnt)
		}
		sel.observe(pm, pc, 16<<10, 4<<10, 4000, true)
		rm, _, _ := sel.choose(false, 16<<10, 16<<10)
		if rm == vlogWriteOff {
			t.Fatalf("phase 3 expected recovery out of Off after compressible probe")
		}
	})

	t.Run("compete_cache_dict_invalidation_and_zero_alloc", func(t *testing.T) {
		sel := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 16<<10, 6<<10, 8000, false)
		sel.observe(vlogWriteBlock, valuelog.BlockCodecZSTD, 16<<10, 4<<10, 40000, false)

		sel.mu.Lock()
		res1, geom1, ok1 := sel.competeGen0Locked(false, 16<<10, 16<<10)
		sel.mu.Unlock()
		if !ok1 || geom1.K < 1 || res1.Counters.WinnerCodec == "" {
			t.Fatalf("competeGen0Locked failed: ok=%t res=%+v geom=%+v", ok1, res1, geom1)
		}

		// Cached lookup must allocate 0 bytes.
		allocs := testing.AllocsPerRun(100, func() {
			sel.mu.Lock()
			_, _, ok := sel.competeGen0Locked(false, 16<<10, 16<<10)
			sel.mu.Unlock()
			if !ok {
				t.Fatal("cache miss")
			}
		})
		if allocs != 0 {
			t.Fatalf("cached competeGen0Locked allocated %.1f allocs/op, want 0", allocs)
		}

		// Dictionary generation change invalidates cache cleanly.
		sel.setDictGeneration(2)
		sel.mu.Lock()
		if !sel.cacheDirty {
			sel.mu.Unlock()
			t.Fatal("expected setDictGeneration to mark cacheDirty=true")
		}
		_, _, ok2 := sel.competeGen0Locked(false, 16<<10, 16<<10)
		sel.mu.Unlock()
		if !ok2 {
			t.Fatal("expected recomputation after dict generation invalidation")
		}

		// Optional dict absence falls back cleanly to block mode.
		if got := fallbackAutoVlogWriteMode(vlogCompressionAuto, vlogWriteDict, true); got != vlogWriteBlock {
			t.Fatalf("fallbackAutoVlogWriteMode(auto, dict)=%v want block", got)
		}
		if got := fallbackAutoVlogWriteMode(vlogCompressionDict, vlogWriteDict, true); got != vlogWriteBlock {
			t.Fatalf("fallbackAutoVlogWriteMode(dict, allowFallback)=%v want block", got)
		}
	})
}

func BenchmarkAutoHotWriteRoutes(b *testing.B) {
	sel := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
	sel.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 16<<10, 6<<10, 8000, false)
	sel.observe(vlogWriteBlock, valuelog.BlockCodecZSTD, 16<<10, 4<<10, 40000, false)
	sel.mu.Lock()
	sel.competeGen0Locked(false, 16<<10, 16<<10)
	sel.mu.Unlock()

	b.Run("cached_decision", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			sel.mu.Lock()
			_, _, ok := sel.competeGen0Locked(false, 16<<10, 16<<10)
			sel.mu.Unlock()
			if !ok {
				b.Fatal("unexpected miss")
			}
		}
	})
	b.Run("choose_steady_state", func(b *testing.B) {
		sel.exploreBytes = 0
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			mode, _, _ := sel.choose(false, 16<<10, 16<<10)
			if mode == vlogWriteOff {
				b.Fatal("unexpected off")
			}
		}
	})
}
