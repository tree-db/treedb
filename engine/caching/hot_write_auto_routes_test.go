package caching

import (
	"context"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func newIsolatedTestSelectorWithSeed(policy vlogAutoPolicy, holdBytes, probeBytes uint64, seedCodec valuelog.BlockCodec) *vlogCompressionSelector {
	sel := newVlogCompressionSelectorWithSeed(policy, holdBytes, probeBytes, seedCodec)
	intent := sel.effectiveIntent()
	intent.Calibrator = compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA)
	sel.intent = intent
	sel.intentSet = true
	return sel
}

func newIsolatedTestSelector(policy vlogAutoPolicy, holdBytes, probeBytes uint64) *vlogCompressionSelector {
	return newIsolatedTestSelectorWithSeed(policy, holdBytes, probeBytes, valuelog.BlockCodecSnappy)
}

func TestAutoHotWriteRoutes(t *testing.T) {
	t.Run("large_payload_fast_path_yields_to_measured_winner", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecZSTD)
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
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, holdBytes, probeBytes, valuelog.BlockCodecMinLZ)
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
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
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

		// Dictionary generation change clears cache cleanly and recomputes.
		sel.setDictGeneration(2)
		sel.mu.Lock()
		res2, geom2, ok2 := sel.competeGen0Locked(false, 16<<10, 16<<10)
		sel.mu.Unlock()
		if !ok2 || geom2.K < 1 || res2.Counters.WinnerCodec != res1.Counters.WinnerCodec {
			t.Fatalf("expected recomputation after dict generation invalidation: ok=%t res=%+v geom=%+v", ok2, res2, geom2)
		}

		// Alternating dictAvailable=true vs dictAvailable=false must never reuse
		// a dictionary winner when dictionary is unavailable.
		sel.observe(vlogWriteDict, valuelog.BlockCodecZSTD, 16<<10, 2<<10, 12000, false)
		sel.mu.Lock()
		resDict, _, okDict := sel.competeGen0Locked(true, 16<<10, 16<<10)
		resNoDict, _, okNoDict := sel.competeGen0Locked(false, 16<<10, 16<<10)
		resDictAgain, _, okDictAgain := sel.competeGen0Locked(true, 16<<10, 16<<10)
		sel.mu.Unlock()
		if !okDict || !okNoDict || !okDictAgain {
			t.Fatalf("expected all alternating dict lookups ok: %t %t %t", okDict, okNoDict, okDictAgain)
		}
		if !resDict.Winner.IsDict || !resDictAgain.Winner.IsDict {
			t.Fatalf("expected dict winner when dictAvailable=true, got %+v / %+v", resDict.Winner, resDictAgain.Winner)
		}
		if resNoDict.Winner.IsDict {
			t.Fatalf("dictAvailable=false reused dict winner: %+v", resNoDict.Winner)
		}

		// Alternating unit payload sizes must recompute matching geometry per request.
		sel.mu.Lock()
		_, geomSmall, okSmall := sel.competeGen0Locked(false, 512, 512)
		_, geomLarge, okLarge := sel.competeGen0Locked(false, 64<<10, 64<<10)
		sel.mu.Unlock()
		if !okSmall || !okLarge || geomSmall.K <= geomLarge.K {
			t.Fatalf("expected smaller unit payload to allow larger K: small=%+v large=%+v (ok=%t,%t)", geomSmall, geomLarge, okSmall, okLarge)
		}

		// Observation updates invalidate prior entries even across alternating keys.
		sel.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 16<<10, 1<<10, 2000, false)
		sel.mu.Lock()
		resAfterObs, _, okAfterObs := sel.competeGen0Locked(false, 512, 512)
		sel.mu.Unlock()
		if !okAfterObs || resAfterObs.Winner.Codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected updated MinLZ winner after observation, got ok=%t res=%+v", okAfterObs, resAfterObs)
		}

		// Optional dict absence falls back cleanly to block mode.
		if got := fallbackAutoVlogWriteMode(vlogCompressionAuto, vlogWriteDict, true); got != vlogWriteBlock {
			t.Fatalf("fallbackAutoVlogWriteMode(auto, dict)=%v want block", got)
		}
		if got := fallbackAutoVlogWriteMode(vlogCompressionDict, vlogWriteDict, true); got != vlogWriteBlock {
			t.Fatalf("fallbackAutoVlogWriteMode(dict, allowFallback)=%v want block", got)
		}
	})

	t.Run("measured_off_winner_outside_holdoff_falls_through", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecZSTD)
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateBlockZSTD
		// Slow codec with ratio 0.94 (< 0.96 incompressible threshold) loses to Off.
		sel.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.94, throughput: 0.05, samples: 8}
		sel.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 2.0, samples: 8}

		mode, codec, handled, inHold := sel.tryLargePayloadFastPath(64<<10, nil, valuelog.BlockCodecZSTD, vlogAutoBalanced)
		if handled || inHold {
			t.Fatalf("measured Off winner outside holdoff must fall through to choose(), got handled=%t inHold=%t mode=%v codec=%v", handled, inHold, mode, codec)
		}
		cm, _, _ := sel.choose(false, 64<<10, 64<<10)
		if cm != vlogWriteOff {
			t.Fatalf("choose() expected Off winner for slow 0.94 ratio codec, got mode=%v", cm)
		}
	})

	t.Run("production_resolve_vlog_write_mode_and_geometry", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecZSTD)
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateBlockZSTD
		sel.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.45, throughput: 0.15, samples: 8}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.35, throughput: 1.80, samples: 8}

		db := &DB{
			valueLogCompressionMode:  uint8(vlogCompressionAuto),
			valueLogAutoPolicy:       uint8(vlogAutoBalanced),
			valueLogBlockCodec:       valuelog.BlockCodecZSTD,
			valueLogBlockTargetBytes: 4096,
		}
		l := &lane{vlogCompressionSelector: sel}

		// Production resolveVlogWriteMode routes through shared competition -> MinLZ.
		const pointUnitBytes = 512
		mode, codec, probe := db.resolveVlogWriteMode(l, 0, pointUnitBytes, pointUnitBytes, false)
		if probe || mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("resolveVlogWriteMode got (%v, %v, probe=%t), want (block, minlz, false)", mode, codec, probe)
		}
		if cnt := sel.decisionCounters(); cnt.WinnerCodec != "minlz" || cnt.EffectiveIntent == "" {
			t.Fatalf("expected decision counters populated by production route, got %+v", cnt)
		}
		geom, geomCodec := sel.frameGeometryWithCodec()
		if geom.K < 1 || geomCodec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected frame geometry updated for winning MinLZ codec, got geom=%+v codec=%v", geom, geomCodec)
		}
		// Production chooseValueLogBlockWriteK honors selector geometry bound for point-read payloads.
		gotK := db.chooseValueLogBlockWriteK(l, valuelog.MaxFrameK, valuelog.MaxFrameK*pointUnitBytes, valuelog.BlockCodecMinLZ)
		if gotK > geom.K {
			t.Fatalf("chooseValueLogBlockWriteK=%d exceeded selector geometry bound %d", gotK, geom.K)
		}
	})

	t.Run("throughput_stable_fast_path_does_not_get_stuck_at_k1", func(t *testing.T) {
		sel := newIsolatedTestSelector(vlogAutoThroughput, 0, 0)
		db := &DB{
			valueLogCompressionMode:  uint8(vlogCompressionAuto),
			valueLogAutoPolicy:       uint8(vlogAutoThroughput),
			valueLogBlockCodec:       valuelog.BlockCodecMinLZ,
			valueLogBlockTargetBytes: 4096,
		}
		l := &lane{vlogCompressionSelector: sel}

		// 1. Fresh lane with 512B unmeasured records bootstraps a grouped frame
		// (K=2 via CP5 largePayloadBlockBootstrapRatio=0.92 in vlogCompressionAuto)
		// so the first batch measures the real codec ratio rather than pinning K=1.
		const records = 64
		const unitBytes = 512
		k1 := db.chooseValueLogBlockWriteK(l, records, records*unitBytes, valuelog.BlockCodecMinLZ)
		if k1 < 2 {
			t.Fatalf("unmeasured auto throughput batch expected bootstrap K>=2, got %d", k1)
		}

		// 2. Once lane observations show good compressibility, later throughput
		// batches must NOT remain clamped to the stale K=1.
		for i := 0; i < 8; i++ {
			observeLaneVlogBlockRatio(l, valuelog.BlockCodecMinLZ, unitBytes, unitBytes/4)
		}
		k2 := db.chooseValueLogBlockWriteK(l, records, records*unitBytes, valuelog.BlockCodecMinLZ)
		if k2 <= 1 {
			t.Fatalf("compressible throughput batch stayed stuck at K=%d, want K>1", k2)
		}

		// 3. Large-record K=1 bound must NOT clamp a subsequent smaller compressible batch.
		sel.setFrameGeometry(valuelog.FrameGeometryDecision{K: 1}, valuelog.BlockCodecMinLZ, 8<<10)
		k3 := db.chooseValueLogBlockWriteK(l, records, records*128, valuelog.BlockCodecMinLZ)
		if k3 <= 1 {
			t.Fatalf("smaller compressible batch was clamped by stale 8KiB K=1 geometry: got K=%d", k3)
		}
	})

	t.Run("resolve_vlog_write_mode_dict_id_transition_invalidates_dict_state", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.45, throughput: 1.5, samples: 8}
		sel.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.15, throughput: 1.2, samples: 8}

		db := &DB{
			valueLogCompressionMode:  uint8(vlogCompressionAuto),
			valueLogAutoPolicy:       uint8(vlogAutoBalanced),
			valueLogBlockCodec:       valuelog.BlockCodecMinLZ,
			valueLogBlockTargetBytes: 4096,
		}
		l := &lane{vlogCompressionSelector: sel}

		// First nonzero dictID=101 wins dict mode and populates dictGeneration=101.
		mode1, _, _ := db.resolveVlogWriteMode(l, 101, 4<<10, 4<<10, false)
		if !isVlogWriteDictMode(mode1) {
			t.Fatalf("dictID=101 expected dict mode winner, got %v", mode1)
		}
		sel.mu.Lock()
		gen1 := sel.dictGeneration
		sel.mu.Unlock()
		if gen1 != 101 {
			t.Fatalf("expected dictGeneration=101, got %d", gen1)
		}

		// Transitioning to a different nonzero dictID=202 must advance
		// dictGeneration and invalidate the previous dictionary's cached
		// measurements/winner.
		mode2, codec2, _ := db.resolveVlogWriteMode(l, 202, 4<<10, 4<<10, false)
		sel.mu.Lock()
		gen2 := sel.dictGeneration
		dictSamples := sel.metrics[vlogAutoCandidateDict].samples
		sel.mu.Unlock()
		if gen2 != 202 {
			t.Fatalf("expected dictGeneration=202 after transition, got %d", gen2)
		}
		if dictSamples != 0 {
			t.Fatalf("expected stale dict metrics cleared on 101->202 transition, got samples=%d", dictSamples)
		}
		if mode2 != vlogWriteBlock || codec2 != valuelog.BlockCodecMinLZ {
			t.Fatalf("dictID=202 expected fallback to measured block/minlz after invalidation, got mode=%v codec=%v", mode2, codec2)
		}
	})

	t.Run("semantic_goal_overrides_legacy_auto_policy", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoSize, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.setIntent(compresspolicy.Intent{
			Goal:       compresspolicy.GoalWriteSpeed,
			Tier:       compresspolicy.TierGen0HotValue,
			Durability: compresspolicy.DurabilityRelaxed,
			Calibrator: compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA),
		})
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateBlockMinLZ
		// MinLZ is smaller (0.30) but much slower (0.10); LZ4 is larger (0.50)
		// but 10x faster (1.00). GoalWriteSpeed must beat legacy AutoPolicy=Size
		// and select ObjectiveThroughputHot -> LZ4.
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.30, throughput: 0.10, samples: 8}
		sel.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.50, throughput: 1.00, samples: 8}

		mode, codec, _ := sel.choose(false, 4<<10, 4<<10)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
			t.Fatalf("GoalWriteSpeed + AutoPolicy=Size got (%v, %v), want (block, lz4)", mode, codec)
		}
		if cnt := sel.decisionCounters(); cnt.EffectiveIntent != "value_vlog:throughput_hot" || cnt.WinnerCodec != "lz4" {
			t.Fatalf("unexpected counters for GoalWriteSpeed + AutoPolicy=Size: %+v", cnt)
		}
	})

	t.Run("aggressive_dict_mode_preserves_block_and_dict_competition", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.setIntent(compresspolicy.Intent{
			Goal:       compresspolicy.GoalAuto,
			Tier:       compresspolicy.TierGen0HotValue,
			Durability: compresspolicy.DurabilityRelaxed,
			Calibrator: compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA),
			Override: compresspolicy.ExplicitOverride{
				HasMode:       true,
				Mode:          compresspolicy.ModeDict,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecMinLZ,
				HasAutoPolicy: true,
				AutoPolicy:    compresspolicy.AutoPolicyBalanced,
			},
		})
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateDict
		sel.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.90, throughput: 0.10, samples: 8}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.50, throughput: 1.20, samples: 8}

		// Losing dict with HasBlockCodec=true (MinLZ fallback) yields to MinLZ.
		mode, codec, _ := sel.chooseWithDictID(true, 42, 4<<10, 4<<10)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("aggressive dict mode expected MinLZ to beat poor dict, got (%v, %v)", mode, codec)
		}

		// Winning dict with HasBlockCodec=true (MinLZ fallback) must still be
		// eligible and beat the fallback block codec.
		sel.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.20, throughput: 1.40, samples: 8}
		mode2, _, _ := sel.chooseWithDictID(true, 42, 4<<10, 4<<10)
		if !isVlogWriteDictMode(mode2) {
			t.Fatalf("aggressive dict mode with HasBlockCodec=MinLZ excluded winning dict, got mode=%v", mode2)
		}
	})

	t.Run("zstd_pin_does_not_drop_zstd_to_raw_on_minlz_pareto_gate", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecZSTD)
		sel.setIntent(compresspolicy.Intent{
			Goal:       compresspolicy.GoalAuto,
			Tier:       compresspolicy.TierGen0HotValue,
			Durability: compresspolicy.DurabilityRelaxed,
			Calibrator: compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA),
			Override: compresspolicy.ExplicitOverride{
				HasMode:             true,
				Mode:                compresspolicy.ModeAuto,
				HasBlockCodec:       true,
				BlockCodec:          valuelog.BlockCodecZSTD,
				HasAutoPolicy:       true,
				AutoPolicy:          compresspolicy.AutoPolicyBalanced,
				DisableGenerational: true,
			},
		})
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateBlockZSTD
		sel.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
		sel.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.214, throughput: 1.15, samples: 8}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.220, throughput: 1.05, samples: 8}

		// With ZSTD pinned by HasBlockCodec=true, MinLZ is rejected by
		// IsCandidateLegalForStream, so ZSTD must NOT be excluded as ProbeFailed
		// (which would collapse to raw) regardless of incumbent.
		for _, incumbent := range []vlogAutoCandidate{
			vlogAutoCandidateBlockZSTD,
			vlogAutoCandidateOff,
			vlogAutoCandidateBlockMinLZ,
		} {
			sel.currentCandidate = incumbent
			sel.modeBytes = 0
			mode, codec, _ := sel.choose(false, 4<<10, 4<<10)
			if mode != vlogWriteBlock || codec != valuelog.BlockCodecZSTD {
				t.Fatalf("ZSTD-pinned auto mode with incumbent=%v collapsed away from ZSTD: got (%v, %v), want (block, zstd)", incumbent, mode, codec)
			}
		}
	})

	t.Run("maybe_switch_uses_competition_winner_after_dwell", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoThroughput, 64<<10, 16<<10, valuelog.BlockCodecSnappy)
		sel.setIntent(compresspolicy.Intent{
			Goal:       compresspolicy.GoalWriteSpeed,
			Tier:       compresspolicy.TierGen0HotValue,
			Durability: compresspolicy.DurabilityRelaxed,
			Calibrator: compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA),
		})
		sel.exploreBytes = 0
		sel.dwellBytes = 4 << 10
		sel.modeBytes = 4 << 10
		sel.currentCandidate = vlogAutoCandidateBlockSnappy
		sel.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.80, throughput: 1.0, samples: 8}
		sel.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.60, throughput: 2.0, samples: 8}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.10, throughput: 0.1, samples: 8}

		// CompeteCandidates selects MinLZ; maybeSwitch must accept the shared
		// competition winner once dwellBytes is satisfied rather than rejecting
		// it via legacy ScoreGen0Candidate weights.
		mode, codec, _ := sel.choose(false, 512, 512)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected switch to shared competition winner MinLZ after dwell, got (%v, %v)", mode, codec)
		}
		if cnt := sel.decisionCounters(); cnt.WinnerCodec != "minlz" {
			t.Fatalf("expected WinnerCodec=minlz, got %+v", cnt)
		}
	})

	t.Run("decision_counters_match_actual_probe_and_normalized_returns", func(t *testing.T) {
		// 1. Exploration probe updates lastCounters to the actual probe candidate.
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 4 << 10
		sel.exploreRemaining = 512
		sel.dwellBytes = 0
		sel.currentCandidate = vlogAutoCandidateBlockMinLZ
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.50, throughput: 1.2, samples: 8}
		sel.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.55, throughput: 1.1, samples: 0}

		pm, pc, probe := sel.choose(false, 1024, 1024)
		if !probe {
			t.Fatalf("expected exploration probe, got (%v, %v, probe=%t)", pm, pc, probe)
		}
		if cnt := sel.decisionCounters(); cnt.SkipReason != "exploration_probe" || cnt.WinnerCodec != selectorWinnerCodecLabel(pm, pc) {
			t.Fatalf("exploration probe counters mismatch: got %+v for (%v, %v)", cnt, pm, pc)
		}

		// 2. In-hold probe updates lastCounters with HoldoffActive=true.
		sel.holdRemaining = 64 << 10
		sel.probeBytes = 16 << 10
		sel.probeRemaining = 512
		hm, hc, hprobe := sel.choose(false, 1024, 1024)
		if !hprobe {
			t.Fatalf("expected in-hold probe, got (%v, %v, probe=%t)", hm, hc, hprobe)
		}
		if cnt := sel.decisionCounters(); cnt.SkipReason != "incompressible_probe" || !cnt.HoldoffActive || cnt.WinnerCodec != selectorWinnerCodecLabel(hm, hc) {
			t.Fatalf("in-hold probe counters mismatch: got %+v for (%v, %v)", cnt, hm, hc)
		}

		// 3. CP5 (#1177, 81ec877e) retired the large_payload_normalized Snappy->LZ4
		// rewrite; CompeteCandidates now selects measured Snappy directly and
		// records its exact winner counter and geometry codec.
		sel2 := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecSnappy)
		sel2.exploreBytes = 0
		sel2.dwellBytes = 0
		sel2.currentCandidate = vlogAutoCandidateBlockLZ4
		sel2.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.04, throughput: 10.0, samples: 8}
		sel2.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.05, throughput: 0.5, samples: 8}
		nm, nc, nprobe := sel2.choose(false, 16<<10, 16<<10)
		if nprobe || nm != vlogWriteBlock || nc != valuelog.BlockCodecSnappy {
			t.Fatalf("expected CompeteCandidates to select faster/smaller Snappy for 16KiB unit, got (%v, %v, probe=%t)", nm, nc, nprobe)
		}
		if cnt := sel2.decisionCounters(); cnt.WinnerCodec != selectorWinnerCodecLabel(nm, nc) || cnt.SkipReason != "none" {
			t.Fatalf("selected Snappy counters mismatch: got %+v for codec=%v", cnt, nc)
		}
		if _, geomCodec := sel2.frameGeometryWithCodec(); geomCodec != nc {
			t.Fatalf("selected Snappy geometry codec=%v, want %v", geomCodec, nc)
		}
	})

	t.Run("dict_generation_transition_clears_incumbent_dwell_and_ignores_stale_obs", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 4 << 20 // production 4 MiB dwell window enabled
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.45, throughput: 1.5, samples: 8}
		sel.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.15, throughput: 1.2, samples: 8}

		db := &DB{
			valueLogCompressionMode:  uint8(vlogCompressionAuto),
			valueLogAutoPolicy:       uint8(vlogAutoBalanced),
			valueLogBlockCodec:       valuelog.BlockCodecMinLZ,
			valueLogBlockTargetBytes: 4096,
		}
		l := &lane{vlogCompressionSelector: sel}

		// Dict 101 becomes the incumbent inside its 4 MiB dwell window.
		sel.modeBytes = sel.dwellBytes
		mode1, _, _ := db.resolveVlogWriteMode(l, 101, 4<<10, 4<<10, false)
		if !isVlogWriteDictMode(mode1) {
			t.Fatalf("dictID=101 expected dict winner, got %v", mode1)
		}

		// Transition to dict 202 before dwell expires: dict incumbent and dwell
		// state must clear so measured block/minlz wins immediately.
		mode2, codec2, _ := db.resolveVlogWriteMode(l, 202, 4<<10, 4<<10, false)
		if mode2 != vlogWriteBlock || codec2 != valuelog.BlockCodecMinLZ {
			t.Fatalf("dictID=202 inherited stale dict 101 incumbent/dwell: got (%v, %v), want (block, minlz)", mode2, codec2)
		}

		// Delayed observation from superseded dictID=101 must be discarded.
		db.observeVlogWriteModeWithDictID(l, vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 4<<10, 512, false, 4000)
		sel.mu.Lock()
		staleSamples := sel.metrics[vlogAutoCandidateDict].samples
		sel.mu.Unlock()
		if staleSamples != 0 {
			t.Fatalf("delayed dictID=101 observation repopulated dictID=202 metrics: samples=%d", staleSamples)
		}

		// Observation for the active dictID=202 is accepted normally.
		db.observeVlogWriteModeWithDictID(l, vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 4<<10, 512, false, 4000)
		sel.mu.Lock()
		freshSamples := sel.metrics[vlogAutoCandidateDict].samples
		sel.mu.Unlock()
		if freshSamples != 1 {
			t.Fatalf("active dictID=202 observation was dropped: samples=%d want 1", freshSamples)
		}
	})

	t.Run("maybe_switch_goal_write_speed_lz4_vs_minlz_unmeasured_off", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoThroughput, 64<<10, 16<<10, valuelog.BlockCodecLZ4)
		sel.setIntent(compresspolicy.Intent{
			Goal:       compresspolicy.GoalWriteSpeed,
			Tier:       compresspolicy.TierGen0HotValue,
			Durability: compresspolicy.DurabilityRelaxed,
			Calibrator: compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA),
		})
		sel.exploreBytes = 0
		sel.dwellBytes = defaultVlogModeDwellBytes
		sel.modeBytes = defaultVlogModeDwellBytes
		sel.currentCandidate = vlogAutoCandidateBlockLZ4
		sel.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 0, samples: 0}
		sel.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.80, throughput: 1.0, samples: 8}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.8, samples: 8}

		// CP5 (#1177, 81ec877e): GoalWriteSpeed (BalanceFastestPreferSpeed,
		// EncodeTimeWeight=3.0) keeps faster-encoding LZ4 (1.0 B/ns) over slower
		// MinLZ (0.8 B/ns) with unmeasured Off rather than switching on ratio alone.
		mode, codec, _ := sel.choose(false, 4<<10, 4<<10)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
			t.Fatalf("GoalWriteSpeed with unmeasured Off expected faster LZ4 incumbent retained after dwell, got (%v, %v)", mode, codec)
		}
	})

	t.Run("dict_rotation_avoids_fresh_seed_dwell_window", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecSnappy)
		sel.exploreBytes = 0
		sel.dwellBytes = defaultVlogModeDwellBytes
		sel.modeBytes = 0
		sel.setDictGeneration(101)
		sel.currentCandidate = vlogAutoCandidateDict
		sel.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.30, throughput: 1.2, samples: 8}
		sel.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.90, throughput: 1.0, samples: 0}
		sel.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.45, throughput: 1.3, samples: 8}

		// Rotating dictionary invalidates dict incumbent; replacement seed
		// must be immediately eligible to switch to measured MinLZ winner.
		sel.setDictGeneration(202)
		sel.mu.Lock()
		if sel.modeBytes < sel.dwellBytes {
			t.Fatalf("expected replacement incumbent to be immediately switch-eligible: modeBytes=%d dwellBytes=%d", sel.modeBytes, sel.dwellBytes)
		}
		sel.mu.Unlock()
		mode, codec, _ := sel.chooseWithDictID(true, 202, 512, 512)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected immediate switch to measured MinLZ after dict rotation, got (%v, %v)", mode, codec)
		}

		// Symmetric path: dict incumbent becoming unavailable during switch check
		// also avoids stalling behind a fresh seed dwell window.
		sel.currentCandidate = vlogAutoCandidateDict
		sel.modeBytes = 0
		mode2, codec2, _ := sel.chooseWithDictID(false, 202, 512, 512)
		if mode2 != vlogWriteBlock || codec2 != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected immediate switch to measured MinLZ when dict unavailable, got (%v, %v)", mode2, codec2)
		}
	})

	t.Run("stale_captured_dict_id_does_not_rollback_published_generation", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 101)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 4000, false)

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 202)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 400, 2000, false)
		sel.observeWithDictID(vlogWriteBlock, valuelog.BlockCodecMinLZ, 0, 4<<10, 2048, 4000, false)
		sel.mu.Lock()
		sel.currentCandidate = vlogAutoCandidateDict
		sel.mu.Unlock()

		// Delayed write carrying stale captured dictID=101 must neither roll
		// back dictGeneration, clear dictID=202 measurements, nor reuse 202's
		// winning dictionary metrics; it must pick an eligible non-dict fallback.
		staleMode, staleCodec, _ := sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		if isVlogWriteDictMode(staleMode) {
			t.Fatalf("stale chooseWithDictID(101) reused active dictID=202 metrics: got (%v, %v)", staleMode, staleCodec)
		}
		if staleMode != vlogWriteBlock || staleCodec != valuelog.BlockCodecMinLZ {
			t.Fatalf("stale chooseWithDictID(101) expected non-dict MinLZ fallback, got (%v, %v)", staleMode, staleCodec)
		}
		sel.mu.Lock()
		if sel.dictGeneration != 202 {
			sel.mu.Unlock()
			t.Fatalf("stale chooseWithDictID rolled back dictGeneration to %d, want 202", sel.dictGeneration)
		}
		if sel.currentCandidate != vlogAutoCandidateDict {
			cur := sel.currentCandidate
			sel.mu.Unlock()
			t.Fatalf("stale chooseWithDictID mutated active incumbent: got %v, want %v", cur, vlogAutoCandidateDict)
		}
		if sel.metrics[vlogAutoCandidateDict].samples != 1 {
			samples := sel.metrics[vlogAutoCandidateDict].samples
			sel.mu.Unlock()
			t.Fatalf("stale chooseWithDictID cleared active dictID=202 samples: got %d, want 1", samples)
		}
		ratioBefore := sel.metrics[vlogAutoCandidateDict].ratio
		sel.mu.Unlock()

		// Delayed observation for stale dictID=101 must be discarded.
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 3900, 4000, false)
		sel.mu.Lock()
		if sel.metrics[vlogAutoCandidateDict].samples != 1 || sel.metrics[vlogAutoCandidateDict].ratio != ratioBefore {
			got := sel.metrics[vlogAutoCandidateDict]
			sel.mu.Unlock()
			t.Fatalf("stale observeWithDictID(101) polluted dictID=202 metrics: %+v (want samples=1 ratio=%v)", got, ratioBefore)
		}
		sel.mu.Unlock()

		// Pending observation for authoritative dictID=202 is accepted.
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 1500, 4000, false)
		sel.mu.Lock()
		if sel.metrics[vlogAutoCandidateDict].samples != 2 {
			samples := sel.metrics[vlogAutoCandidateDict].samples
			sel.mu.Unlock()
			t.Fatalf("authoritative dictID=202 observation dropped: samples=%d want 2", samples)
		}
		sel.mu.Unlock()
	})

	t.Run("split_outer_leaf_concurrent_dict_ids_preserve_metrics", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 101)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 4000, false) // ratio 0.25

		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 202)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 3<<10, 4000, false) // ratio 0.75

		// Alternating 101 -> 202 -> 101 must preserve each class's metrics.
		_, _, _ = sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		sel.mu.Lock()
		m101 := sel.metrics[vlogAutoCandidateDict]
		sel.mu.Unlock()
		if m101.samples != 1 || m101.ratio > 0.30 {
			t.Fatalf("single_value dictID=101 metrics lost after switch: %+v", m101)
		}

		// Observing outer_leaf=202 while single_value=101 is viewed routes to 202's slot.
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 3<<10, 4000, false)
		sel.mu.Lock()
		if sel.metrics[vlogAutoCandidateDict].samples != 1 || sel.metrics[vlogAutoCandidateDict].ratio > 0.30 {
			got := sel.metrics[vlogAutoCandidateDict]
			sel.mu.Unlock()
			t.Fatalf("outer_leaf observation polluted single_value=101 view: %+v", got)
		}
		sel.mu.Unlock()

		_, _, _ = sel.chooseWithDictID(true, 202, 4<<10, 4<<10)
		sel.mu.Lock()
		m202 := sel.metrics[vlogAutoCandidateDict]
		sel.mu.Unlock()
		if m202.samples != 2 || m202.ratio < 0.70 {
			t.Fatalf("outer_leaf dictID=202 metrics lost or routing failed: %+v", m202)
		}

		_, _, _ = sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		sel.mu.Lock()
		m101Again := sel.metrics[vlogAutoCandidateDict]
		sel.currentCandidate = vlogAutoCandidateDict
		sel.mu.Unlock()
		if m101Again.samples != 1 || m101Again.ratio > 0.30 {
			t.Fatalf("single_value dictID=101 metrics lost on 101 -> 202 -> 101: %+v", m101Again)
		}

		// Rotating outer_leaf 202 -> 303 invalidates only outer_leaf and must
		// preserve single_value=101 view, metrics, and incumbent.
		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 303)
		sel.mu.Lock()
		if sel.dictGeneration != 101 {
			gen := sel.dictGeneration
			sel.mu.Unlock()
			t.Fatalf("rotating outer_leaf switched active view away from 101 to %d", gen)
		}
		if sel.currentCandidate != vlogAutoCandidateDict {
			cur := sel.currentCandidate
			sel.mu.Unlock()
			t.Fatalf("rotating outer_leaf invalidated single_value=101 incumbent: %v", cur)
		}
		m303 := sel.activeDictEntries[vlogDictClassOuterLeaf].metrics[0]
		m101View := sel.metrics[vlogAutoCandidateDict]
		sel.mu.Unlock()
		if m303.samples != 0 {
			t.Fatalf("expected fresh metrics for new outer_leaf dictID=303, got %+v", m303)
		}
		if m101View.samples != 1 || m101View.ratio > 0.30 {
			t.Fatalf("rotating outer_leaf altered active single_value=101 view metrics: %+v", m101View)
		}

		_, _, _ = sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		sel.mu.Lock()
		m101AfterRotate := sel.metrics[vlogAutoCandidateDict]
		sel.mu.Unlock()
		if m101AfterRotate.samples != 1 || m101AfterRotate.ratio > 0.30 {
			t.Fatalf("rotating outer_leaf wiped single_value=101 metrics: %+v", m101AfterRotate)
		}
	})

	t.Run("reopen_set_dict_store_preserves_non_rotated_class_after_single_class_rotation", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		db := &DB{
			valueLogDictClassMode: uint8(vlogDictClassModeSplitOuterLeaf),
			lanes:                 []lane{{vlogCompressionSelector: sel}},
		}
		store := &classReadWriteDictStoreForClassPublishTest{
			legacyDictStoreForClassPublishTest: &legacyDictStoreForClassPublishTest{currentID: 101},
			classCurrent: map[string]uint64{
				vlogDictClassSuffix(vlogDictClassSingleValue): 101,
				vlogDictClassSuffix(vlogDictClassOuterLeaf):   202,
			},
		}

		// Reopen restores both authoritative class IDs into the selector.
		db.SetDictStore(store)
		sel.mu.Lock()
		if !sel.dictGenerationAuthor {
			sel.mu.Unlock()
			t.Fatalf("expected SetDictStore to register authoritative dict generations")
		}
		if sel.activeDictEntries[vlogDictClassSingleValue].id != 101 || sel.activeDictEntries[vlogDictClassOuterLeaf].id != 202 {
			entries := sel.activeDictEntries
			sel.mu.Unlock()
			t.Fatalf("unexpected activeDictEntries after SetDictStore: %+v", entries)
		}
		sel.mu.Unlock()

		// Alternate between both restored classes and measure distinct ratios.
		_, _, _ = sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 4000, false)
		_, _, _ = sel.chooseWithDictID(true, 202, 4<<10, 4<<10)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 3<<10, 4000, false)

		// Rotate only outer_leaf (202 -> 303); single_value=101 must remain
		// authoritative and keep accepting observations.
		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 303)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 4000, false)
		_, _, _ = sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		sel.mu.Lock()
		m101 := sel.metrics[vlogAutoCandidateDict]
		sel.mu.Unlock()
		if m101.samples != 2 || m101.ratio > 0.30 {
			t.Fatalf("single_value=101 observation discarded or wiped after outer_leaf rotation: %+v", m101)
		}

		// A currentDictIDForClass refresh updating outer_leaf (303 -> 404) must
		// also keep single_value=101 active with its accumulated metrics.
		store.classCurrent[vlogDictClassSuffix(vlogDictClassOuterLeaf)] = 404
		db.dictCurrentOpsByClass[vlogDictClassOuterLeaf].Store((1 << 16) - 1)
		gotID, err := db.currentDictIDForClass(context.Background(), vlogDictClassOuterLeaf)
		if err != nil || gotID != 404 {
			t.Fatalf("currentDictIDForClass(outer_leaf) = (%d, %v), want (404, nil)", gotID, err)
		}
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 4000, false)
		sel.mu.Lock()
		m101AfterRefresh := sel.metrics[vlogAutoCandidateDict]
		outerID := sel.activeDictEntries[vlogDictClassOuterLeaf].id
		sel.mu.Unlock()
		if outerID != 404 {
			t.Fatalf("expected outer_leaf slot synced to 404, got %d", outerID)
		}
		if m101AfterRefresh.samples != 3 || m101AfterRefresh.ratio > 0.30 {
			t.Fatalf("single_value=101 lost after outer_leaf refresh: %+v", m101AfterRefresh)
		}
	})

	t.Run("current_dict_id_refresh_does_not_rollback_newer_publish", func(t *testing.T) {
		runCase := func(t *testing.T, split bool) {
			t.Helper()
			entered := make(chan struct{})
			release := make(chan struct{})
			store := &blockingRefreshDictStore{
				entered: entered,
				release: release,
				retID:   101,
			}
			sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
			sel.exploreBytes = 0
			sel.dwellBytes = 0
			classMode := uint8(vlogDictClassModeSingle)
			if split {
				classMode = uint8(vlogDictClassModeSplitOuterLeaf)
			}
			db := &DB{
				valueLogDictClassMode: classMode,
				dictStore:             store,
				lanes:                 []lane{{vlogCompressionSelector: sel}},
			}
			db.dictCurrentCached.Store(101)
			db.dictCurrentCachedByClass[vlogDictClassSingleValue].Store(101)
			db.dictCurrentOps.Store((1 << 16) - 1)
			db.dictCurrentOpsByClass[vlogDictClassSingleValue].Store((1 << 16) - 1)
			ep1 := db.dictCurrentEpochByClass[vlogDictClassSingleValue].Add(1)
			db.publishDictGenerationToSelectorsWithEpoch(vlogDictClassSingleValue, 101, ep1)

			done := make(chan uint64, 1)
			errCh := make(chan error, 1)
			go func() {
				id, err := db.currentDictIDForClass(context.Background(), vlogDictClassSingleValue)
				done <- id
				errCh <- err
			}()

			<-entered
			// Interleave a newer publish (101 -> 202) while the refresh is in flight.
			db.dictCurrentSyncMu.Lock()
			ep2 := db.dictCurrentEpochByClass[vlogDictClassSingleValue].Add(1)
			db.publishDictGenerationToSelectorsWithEpoch(vlogDictClassSingleValue, 202, ep2)
			db.dictCurrentCachedByClass[vlogDictClassSingleValue].Store(202)
			db.dictCurrentCached.Store(202)
			db.dictCurrentSyncMu.Unlock()

			close(release)
			gotID := <-done
			if err := <-errCh; err != nil {
				t.Fatalf("currentDictIDForClass failed: %v", err)
			}
			if gotID != 202 {
				t.Fatalf("delayed refresh rolled back returned dictID to %d, want 202", gotID)
			}
			if cached := db.dictCurrentCachedByClass[vlogDictClassSingleValue].Load(); cached != 202 {
				t.Fatalf("delayed refresh rolled back cached dictID to %d, want 202", cached)
			}
			sel.mu.Lock()
			selGen := sel.dictGeneration
			slotID := sel.activeDictEntries[vlogDictClassSingleValue].id
			sel.mu.Unlock()
			if selGen != 202 || slotID != 202 {
				t.Fatalf("delayed refresh rolled back selector state: dictGeneration=%d slotID=%d, want 202", selGen, slotID)
			}
		}

		t.Run("split_class_refresh", func(t *testing.T) { runCase(t, true) })
		t.Run("global_refresh", func(t *testing.T) { runCase(t, false) })
		t.Run("outer_leaf_global_fallback", func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			store := &blockingRefreshDictStore{
				entered:    entered,
				release:    release,
				retID:      101,
				retClassID: 0, // force global fallback on outer_leaf
				useClassID: true,
			}
			sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
			sel.exploreBytes = 0
			sel.dwellBytes = 0
			db := &DB{
				valueLogDictClassMode: uint8(vlogDictClassModeSplitOuterLeaf),
				dictStore:             store,
				lanes:                 []lane{{vlogCompressionSelector: sel}},
			}
			db.dictCurrentCached.Store(101)
			db.dictCurrentCachedByClass[vlogDictClassSingleValue].Store(101)
			db.dictCurrentCachedByClass[vlogDictClassOuterLeaf].Store(101)
			db.dictCurrentOpsByClass[vlogDictClassOuterLeaf].Store((1 << 16) - 1)
			ep1 := db.dictCurrentEpochByClass[vlogDictClassSingleValue].Add(1)
			db.publishDictGenerationToSelectorsWithEpoch(vlogDictClassSingleValue, 101, ep1)
			epLeaf := db.dictCurrentEpochByClass[vlogDictClassOuterLeaf].Add(1)
			db.publishDictGenerationToSelectorsWithEpoch(vlogDictClassOuterLeaf, 101, epLeaf)

			done := make(chan uint64, 1)
			errCh := make(chan error, 1)
			go func() {
				id, err := db.currentDictIDForClass(context.Background(), vlogDictClassOuterLeaf)
				done <- id
				errCh <- err
			}()

			<-entered
			// Interleave a newer global/single_value publish (101 -> 202) while
			// outer_leaf's global fallback read is in flight.
			db.dictCurrentSyncMu.Lock()
			ep2 := db.dictCurrentEpochByClass[vlogDictClassSingleValue].Add(1)
			db.publishDictGenerationToSelectorsWithEpoch(vlogDictClassSingleValue, 202, ep2)
			db.dictCurrentCachedByClass[vlogDictClassSingleValue].Store(202)
			db.dictCurrentCached.Store(202)
			db.dictCurrentSyncMu.Unlock()

			close(release)
			gotID := <-done
			if err := <-errCh; err != nil {
				t.Fatalf("currentDictIDForClass(outer_leaf) failed: %v", err)
			}
			if gotID != 202 {
				t.Fatalf("outer_leaf global fallback returned stale %d, want 202", gotID)
			}
			if cached := db.dictCurrentCachedByClass[vlogDictClassOuterLeaf].Load(); cached != 202 {
				t.Fatalf("outer_leaf cache rolled back to stale %d, want 202", cached)
			}
			sel.mu.Lock()
			outerSlot := sel.activeDictEntries[vlogDictClassOuterLeaf].id
			sel.mu.Unlock()
			if outerSlot != 202 {
				t.Fatalf("outer_leaf selector slot got stale %d, want 202", outerSlot)
			}
		})
	})

	t.Run("switch_active_dict_view_does_not_transfer_dwell", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = defaultVlogModeDwellBytes

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 101)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 800, 2000, false)  // strong dict winner
		sel.observeWithDictID(vlogWriteBlock, valuelog.BlockCodecMinLZ, 0, 4<<10, 2048, 4000, false) // decent block fallback

		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 202)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 3900, 8000, false) // weak dict loser

		// Establish dict incumbency on 101 once initial MinLZ dwell is satisfied,
		// then reset modeBytes=0 to simulate an in-progress dict dwell window on 101.
		sel.mu.Lock()
		sel.modeBytes = sel.dwellBytes
		sel.mu.Unlock()
		m1, _, _ := sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		if !isVlogWriteDictMode(m1) {
			t.Fatalf("expected dict winner on 101, got %v", m1)
		}
		sel.mu.Lock()
		sel.currentCandidate = vlogAutoCandidateDict
		sel.modeBytes = 0
		sel.mu.Unlock()

		// Switching to 202 must NOT carry 101's dict incumbency or dwell window;
		// 202 should immediately choose measured MinLZ over its losing dict.
		m2, c2, _ := sel.chooseWithDictID(true, 202, 4<<10, 4<<10)
		if m2 != vlogWriteBlock || c2 != valuelog.BlockCodecMinLZ {
			t.Fatalf("switching 101 -> 202 transferred dict dwell window: got (%v, %v), want (block, minlz)", m2, c2)
		}

		// Switching back to 101 must keep 101's winning metrics and pick dict again.
		m3, _, _ := sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		if !isVlogWriteDictMode(m3) {
			t.Fatalf("expected preserved dict winner on return to 101, got %v", m3)
		}
	})

	t.Run("retired_last_dict_discards_inflight_observation", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 101)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 4000, false)

		// Retire the last active dictionary so dictGeneration becomes 0 while
		// dictGenerationAuthor remains true.
		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 0)
		sel.mu.Lock()
		if !sel.dictGenerationAuthor || sel.dictGeneration != 0 {
			gen := sel.dictGeneration
			auth := sel.dictGenerationAuthor
			sel.mu.Unlock()
			t.Fatalf("expected author=true dictGeneration=0 after retire, got author=%t gen=%d", auth, gen)
		}
		bytesBefore := sel.bytesByCandidate[vlogAutoCandidateDict]
		framesBefore := sel.framesByCandidate[vlogAutoCandidateDict]
		streakBefore := sel.incompressibleStreak
		sel.mu.Unlock()

		// An in-flight incompressible observation for retired dictID=101 must be
		// discarded without mutating cleared metrics, counters, or holdoff streak.
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 4<<10, 4000, false)
		sel.mu.Lock()
		defer sel.mu.Unlock()
		if sel.metrics[vlogAutoCandidateDict].samples != 0 {
			t.Fatalf("retired dictID=101 observation mutated cleared metrics: %+v", sel.metrics[vlogAutoCandidateDict])
		}
		if sel.bytesByCandidate[vlogAutoCandidateDict] != bytesBefore || sel.framesByCandidate[vlogAutoCandidateDict] != framesBefore {
			t.Fatalf("retired dictID=101 observation mutated counters: bytes %d->%d frames %d->%d",
				bytesBefore, sel.bytesByCandidate[vlogAutoCandidateDict],
				framesBefore, sel.framesByCandidate[vlogAutoCandidateDict])
		}
		if sel.incompressibleStreak != streakBefore {
			t.Fatalf("retired dictID=101 observation mutated incompressibleStreak: %d -> %d", streakBefore, sel.incompressibleStreak)
		}
	})

	t.Run("rotate_non_viewed_class_keeps_incumbent_and_does_not_transfer_dwell", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = defaultVlogModeDwellBytes

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 101)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 800, 2000, false)  // strong dict winner
		sel.observeWithDictID(vlogWriteBlock, valuelog.BlockCodecMinLZ, 0, 4<<10, 2048, 4000, false) // measured block fallback

		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 202)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 3900, 8000, false)

		// Establish active view and dict incumbency on single_value=101 with zero dwell.
		sel.mu.Lock()
		sel.modeBytes = sel.dwellBytes
		sel.mu.Unlock()
		m1, _, _ := sel.chooseWithDictID(true, 101, 4<<10, 4<<10)
		if !isVlogWriteDictMode(m1) {
			t.Fatalf("expected dict winner on 101, got %v", m1)
		}
		sel.mu.Lock()
		sel.currentCandidate = vlogAutoCandidateDict
		sel.modeBytes = 0
		sel.mu.Unlock()

		// Rotating outer_leaf 202 -> 303 while 101 is viewed must keep 101's
		// view, incumbent, and dwell untouched, and seed 303 in its own slot.
		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 303)
		sel.seedDictCandidateForDict(303, 0.95)
		sel.mu.Lock()
		if sel.dictGeneration != 101 || sel.currentCandidate != vlogAutoCandidateDict || sel.modeBytes != 0 {
			gen, cur, mb := sel.dictGeneration, sel.currentCandidate, sel.modeBytes
			sel.mu.Unlock()
			t.Fatalf("rotating non-viewed outer_leaf disturbed 101 state: gen=%d cur=%v modeBytes=%d", gen, cur, mb)
		}
		sel.mu.Unlock()

		// Subsequent write for 303 must NOT inherit 101's dict dwell window;
		// it immediately selects measured MinLZ over the weak 303 dict.
		m303, c303, _ := sel.chooseWithDictID(true, 303, 4<<10, 4<<10)
		if m303 != vlogWriteBlock || c303 != valuelog.BlockCodecMinLZ {
			t.Fatalf("303 inherited 101's dwell window: got (%v, %v), want (block, minlz)", m303, c303)
		}
	})

	t.Run("leaf_log_worker_selector_receives_dict_rotation", func(t *testing.T) {
		closeCh := make(chan struct{})
		defer close(closeCh)
		store := &classReadWriteDictStoreForClassPublishTest{
			legacyDictStoreForClassPublishTest: &legacyDictStoreForClassPublishTest{currentID: 101},
			classCurrent: map[string]uint64{
				vlogDictClassSuffix(vlogDictClassSingleValue): 101,
				vlogDictClassSuffix(vlogDictClassOuterLeaf):   202,
			},
		}
		db := &DB{
			valueLogDictClassMode:      uint8(vlogDictClassModeSplitOuterLeaf),
			indexOuterLeavesInValueLog: true,
			closeCh:                    closeCh,
		}
		db.leafLog.vlogCompressionSelector = newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		db.SetDictStore(store)

		// Create a leaf-log append worker lane after SetDictStore (mirrors production).
		workerLane := db.leafLogAppendLaneForWorkerIndex(1)
		if workerLane == nil || workerLane.vlogCompressionSelector == nil {
			t.Fatalf("expected leaf-log worker lane with selector")
		}
		workerSel := workerLane.vlogCompressionSelector
		workerSel.mu.Lock()
		workerSel.exploreBytes = 0
		workerSel.dwellBytes = 0
		workerSel.mu.Unlock()

		// Rotate outer_leaf 202 -> 303 via authoritative publish helper.
		db.dictCurrentSyncMu.Lock()
		ep := db.dictCurrentEpochByClass[vlogDictClassOuterLeaf].Add(1)
		db.publishDictGenerationToSelectorsWithEpoch(vlogDictClassOuterLeaf, 303, ep)
		db.dictCurrentCachedByClass[vlogDictClassOuterLeaf].Store(303)
		db.dictCurrentSyncMu.Unlock()

		for _, tc := range []struct {
			name string
			sel  *vlogCompressionSelector
		}{
			{name: "leafLog", sel: db.leafLog.vlogCompressionSelector},
			{name: "workerLane", sel: workerSel},
		} {
			tc.sel.mu.Lock()
			tc.sel.exploreBytes = 0
			tc.sel.dwellBytes = 0
			gotOuter := tc.sel.activeDictEntries[vlogDictClassOuterLeaf].id
			tc.sel.mu.Unlock()
			if gotOuter != 303 {
				t.Fatalf("%s did not receive outer_leaf rotation: got %d, want 303", tc.name, gotOuter)
			}
			_, _, _ = tc.sel.chooseWithDictID(true, 303, 4<<10, 4<<10)
			if cnt := tc.sel.decisionCounters(); cnt.SkipReason == "stale_dict_fallback" {
				t.Fatalf("%s unexpectedly entered stale_dict_fallback for rotated dict 303: %+v", tc.name, cnt)
			}
		}
	})

	t.Run("shared_global_fallback_dict_preserves_metrics_when_one_class_rotates", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0
		store := &classReadWriteDictStoreForClassPublishTest{
			legacyDictStoreForClassPublishTest: &legacyDictStoreForClassPublishTest{currentID: 101},
			classCurrent: map[string]uint64{
				vlogDictClassSuffix(vlogDictClassSingleValue): 101,
				vlogDictClassSuffix(vlogDictClassOuterLeaf):   0, // falls back to global 101
			},
		}
		db := &DB{
			valueLogDictClassMode: uint8(vlogDictClassModeSplitOuterLeaf),
			lanes:                 []lane{{vlogCompressionSelector: sel}},
		}
		db.SetDictStore(store)

		// Record measured metrics for shared dictID=101.
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 2000, false)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1<<10, 2000, false)
		sel.mu.Lock()
		before := sel.metrics[vlogAutoCandidateDict]
		sel.mu.Unlock()
		if before.samples != 2 || before.ratio > 0.30 {
			t.Fatalf("unexpected initial metrics for shared dictID=101: %+v", before)
		}

		// Rotate only single_value (101 -> 202); outer_leaf still holds 101 and
		// must retain all measured metrics/samples for 101.
		ep := db.dictCurrentEpochByClass[vlogDictClassSingleValue].Add(1)
		sel.syncDictGenerationForClassIfChangedWithEpoch(vlogDictClassSingleValue, 202, ep)
		sel.mu.Lock()
		after := sel.metrics[vlogAutoCandidateDict]
		gen := sel.dictGeneration
		sel.mu.Unlock()
		if gen != 101 {
			t.Fatalf("expected surviving outer_leaf dictID=101 to remain active, got %d", gen)
		}
		if after.samples != before.samples || after.ratio != before.ratio || after.throughput != before.throughput {
			t.Fatalf("shared dictID=101 metrics lost after single_value rotation: got %+v, want %+v", after, before)
		}
	})

	t.Run("seed_dict_candidate_preserves_measured_active_and_inactive_slots", func(t *testing.T) {
		sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
		sel.exploreBytes = 0
		sel.dwellBytes = 0

		sel.setPublishedDictGenerationForClass(vlogDictClassSingleValue, 101)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 101, 4<<10, 1024, 2000, false)
		sel.observeWithDictID(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 101, 4<<10, 1536, 1500, false)

		sel.setPublishedDictGenerationForClass(vlogDictClassOuterLeaf, 202)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 202, 4<<10, 1280, 2500, false)
		sel.observeWithDictID(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 202, 4<<10, 1792, 1800, false)

		sel.mu.Lock()
		activeZSTDBefore := sel.metrics[vlogAutoCandidateDict]
		activeLZ4Before := sel.metrics[vlogAutoCandidateDictLZ4]
		inactiveZSTDBefore := sel.activeDictEntries[vlogDictClassSingleValue].metrics[0]
		inactiveLZ4Before := sel.activeDictEntries[vlogDictClassSingleValue].metrics[1]
		sel.mu.Unlock()

		// Reseed both active (202) and inactive (101) dict generations with a
		// stronger ratio hint; real measurements and seeded=false must survive.
		sel.seedDictCandidateForDict(202, 0.05)
		sel.seedDictCandidateForDict(101, 0.05)

		sel.mu.Lock()
		defer sel.mu.Unlock()
		if sel.seededCandidates[vlogAutoCandidateDict] || sel.seededCandidates[vlogAutoCandidateDictLZ4] {
			t.Fatalf("reseeding marked measured active dict 202 as seeded: zstd=%t lz4=%t",
				sel.seededCandidates[vlogAutoCandidateDict], sel.seededCandidates[vlogAutoCandidateDictLZ4])
		}
		if sel.metrics[vlogAutoCandidateDict] != activeZSTDBefore || sel.metrics[vlogAutoCandidateDictLZ4] != activeLZ4Before {
			t.Fatalf("reseeding overwrote measured active dict 202 metrics: got (%+v, %+v), want (%+v, %+v)",
				sel.metrics[vlogAutoCandidateDict], sel.metrics[vlogAutoCandidateDictLZ4],
				activeZSTDBefore, activeLZ4Before)
		}
		e101 := sel.activeDictEntries[vlogDictClassSingleValue]
		if e101.seeded[0] || e101.seeded[1] {
			t.Fatalf("reseeding marked measured inactive dict 101 as seeded: %+v", e101.seeded)
		}
		if e101.metrics[0] != inactiveZSTDBefore || e101.metrics[1] != inactiveLZ4Before {
			t.Fatalf("reseeding overwrote measured inactive dict 101 metrics: got (%+v, %+v), want (%+v, %+v)",
				e101.metrics[0], e101.metrics[1], inactiveZSTDBefore, inactiveLZ4Before)
		}
	})
}

type blockingRefreshDictStore struct {
	entered    chan struct{}
	release    chan struct{}
	retID      uint64
	retClassID uint64
	useClassID bool
}

func (s *blockingRefreshDictStore) GetCurrent(context.Context) (uint64, error) {
	close(s.entered)
	<-s.release
	return s.retID, nil
}

func (s *blockingRefreshDictStore) GetDictBytes(context.Context, uint64) ([]byte, error) {
	return nil, nil
}

func (s *blockingRefreshDictStore) PutDict(context.Context, []byte) (uint64, error) {
	return 0, nil
}

func (s *blockingRefreshDictStore) SetCurrent(context.Context, uint64) error {
	return nil
}

func (s *blockingRefreshDictStore) GetCurrentForClass(context.Context, string) (uint64, error) {
	if s.useClassID {
		return s.retClassID, nil
	}
	close(s.entered)
	<-s.release
	return s.retID, nil
}

func (s *blockingRefreshDictStore) SetCurrentForClass(context.Context, string, uint64) error {
	return nil
}

func BenchmarkAutoHotWriteRoutes(b *testing.B) {
	sel := newIsolatedTestSelectorWithSeed(vlogAutoBalanced, 64<<10, 16<<10, valuelog.BlockCodecMinLZ)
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
