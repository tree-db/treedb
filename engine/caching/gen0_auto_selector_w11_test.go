package caching

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/template"
	"treedb.dev/internal/valuelog"
)

func genSplitMix64Payload(seed uint64, n int) []byte {
	out := make([]byte, n)
	x := seed
	for i := 0; i < n; i += 8 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		rem := n - i
		if rem >= 8 {
			binary.LittleEndian.PutUint64(out[i:i+8], z)
		} else {
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], z)
			copy(out[i:], tmp[:rem])
		}
	}
	return out
}

func TestVlogCompressionSelector_RealBaselineNotRejectedAtSub1GBps(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecZSTD)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.setIntent(compresspolicy.Intent{
		Goal:       compresspolicy.GoalBalanced,
		Tier:       compresspolicy.TierGen0HotValue,
		Durability: compresspolicy.DurabilityRelaxed,
	})

	// Simulate realistic CPU encode rates below 1.0 GB/s with Off unmeasured:
	// MinLZ = 0.45 GB/s @ 0.25 ratio, ZSTD = 0.18 GB/s @ 0.24 ratio (4% extra savings < 10% gate).
	for i := 0; i < 8; i++ {
		s.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 4096, 1024, 9102, false) // ~0.45 bytes/ns
		s.observe(vlogWriteBlock, valuelog.BlockCodecZSTD, 4096, 983, 22755, false)  // ~0.18 bytes/ns
	}

	mode, codec, probe := s.choose(false, 4096, 4096)
	if probe {
		t.Fatalf("unexpected probe when exploreBytes=0")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("expected MinLZ to win empirical Pareto competition with unmeasured Off, got mode=%v codec=%v", mode, codec)
	}

	// Under GoalBalanced + Auto mode, preferHotValueLogBlockCodec must NOT
	// clobber an empirically winning allowed codec (MinLZ or ZSTD).
	db := &DB{
		valueLogCompressionGoal: compresspolicy.GoalBalanced,
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogBlockCodec:      valuelog.BlockCodecZSTD,
		relaxedSync:             true,
	}
	l := &lane{id: 0, vlogCompressionSelector: s}
	if got, changed := db.preferHotValueLogBlockCodec(l, valuelog.BlockCodecMinLZ); changed || got != valuelog.BlockCodecMinLZ {
		t.Fatalf("GoalBalanced+Auto preferHotValueLogBlockCodec(MinLZ) = (%v, %t), want (MinLZ, false)", got, changed)
	}
	if got, changed := db.preferHotValueLogBlockCodec(l, valuelog.BlockCodecZSTD); changed || got != valuelog.BlockCodecZSTD {
		t.Fatalf("GoalBalanced+Auto preferHotValueLogBlockCodec(ZSTD) = (%v, %t), want (ZSTD, false)", got, changed)
	}
}

func TestResolveVlogWriteMode_LargePayloadIncompressibleEntersFastBypassAndExplores(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecZSTD,
		valueLogThreshold:       512,
	}
	s := db.newValueLogCompressionSelectorForTier(compresspolicy.TierGen0HotValue)
	s.holdBytes = 4 << 20
	s.probeBytes = 1 << 20
	s.holdExplicit = true
	s.probeExplicit = true
	l := &lane{vlogCompressionSelector: s}

	// Two incompressible 4 KiB observations trigger fast bypass even for >= 2 KiB payloads.
	for i := 0; i < 2; i++ {
		mode, codec, probe := db.resolveVlogWriteMode(l, 0, 4096, 4096, false)
		if mode != vlogWriteBlock {
			t.Fatalf("sample %d: expected initial block attempt before hold, got mode=%v", i, mode)
		}
		db.observeVlogWriteMode(l, mode, codec, 4096, 4096, 4096, probe, 8000)
	}

	// Next >= 2 KiB write MUST bypass compression cleanly to vlogWriteOff.
	mode, _, probe := db.resolveVlogWriteMode(l, 0, 4096, 4096, false)
	if mode != vlogWriteOff || probe {
		t.Fatalf("expected >= 2 KiB incompressible stream to bypass to vlogWriteOff, got mode=%v probe=%t", mode, probe)
	}
	snap := s.snapshot()
	if snap.holdEnters == 0 || snap.bypassBytes == 0 {
		t.Fatalf("expected hold_enters > 0 and bypass_bytes > 0, got %+v", snap)
	}

	// Compressible >= 2 KiB stream still runs bounded exploration once exploreRemaining expires.
	sComp := db.newValueLogCompressionSelectorForTier(compresspolicy.TierGen0HotValue)
	sComp.exploreBytes = 16 << 10
	sComp.exploreRemaining = 16 << 10
	lComp := &lane{vlogCompressionSelector: sComp}
	sawProbe := false
	for i := 0; i < 12; i++ {
		m, c, p := db.resolveVlogWriteMode(lComp, 0, 4096, 4096, false)
		if p {
			sawProbe = true
		}
		db.observeVlogWriteMode(lComp, m, c, 4096, 4096, 1024, p, 4000)
	}
	if !sawProbe {
		t.Fatalf("expected >= 2 KiB compressible stream to run bounded initial exploration probe")
	}
}

func TestLeafVlogSelector_RespectsGuardsAndBypassesIncompressible(t *testing.T) {
	t.Run("default_disallows_zstd_and_bypasses_incompressible", func(t *testing.T) {
		db := &DB{
			indexOuterLeavesInValueLog: true,
			valueLogCompressionMode:    uint8(vlogCompressionAuto),
			valueLogAutoPolicy:         uint8(vlogAutoBalanced),
			valueLogBlockCodec:         valuelog.BlockCodecZSTD,
			valueLogAllowOuterLeafZSTD: false,
		}
		sel := db.leafLogAppendCompressionSelector()
		db.leafLog = lane{id: leafLogLaneID, vlogCompressionSelector: sel}
		db.leafLogAppendLanes = []*lane{&db.leafLog}
		db.publishLeafLogAppendLanesLocked()

		if sel.candidateAllowed(vlogAutoCandidateBlockZSTD) {
			t.Fatalf("leaf_vlog selector must disallow ZSTD when AllowOuterLeafZSTD=false")
		}
		mode, codec, _ := db.resolveVlogWriteMode(&db.leafLog, 0, 4096, 4096, true)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("default leaf_vlog expected initial MinLZ, got mode=%v codec=%v", mode, codec)
		}

		// Two incompressible leaf frames -> enter fast bypass to vlogWriteOff.
		db.observeVlogWriteMode(&db.leafLog, mode, codec, 4096, 4096, 4096, false, 5000)
		db.observeVlogWriteMode(&db.leafLog, mode, codec, 4096, 4096, 4096, false, 5000)
		mode2, _, probe2 := db.resolveVlogWriteMode(&db.leafLog, 0, 4096, 4096, true)
		if mode2 != vlogWriteOff || probe2 {
			t.Fatalf("incompressible leaf_vlog expected fast bypass to vlogWriteOff, got mode=%v probe=%t", mode2, probe2)
		}
		// leafLogBlockMaxK = 8 must still be respected.
		if k := db.clampLiveLeafLogFrameK(&db.leafLog, 64); k != leafLogBlockMaxK {
			t.Fatalf("clampLiveLeafLogFrameK=%d want %d", k, leafLogBlockMaxK)
		}
	})

	t.Run("disable_leaf_hot_minlz_uses_lz4", func(t *testing.T) {
		db := &DB{
			indexOuterLeavesInValueLog:   true,
			valueLogCompressionMode:      uint8(vlogCompressionAuto),
			valueLogAutoPolicy:           uint8(vlogAutoBalanced),
			valueLogBlockCodec:           valuelog.BlockCodecZSTD,
			valueLogAllowOuterLeafZSTD:   false,
			valueLogLeafHotMinLZDisabled: true,
		}
		sel := db.leafLogAppendCompressionSelector()
		if sel.candidateAllowed(vlogAutoCandidateBlockMinLZ) || sel.candidateAllowed(vlogAutoCandidateBlockZSTD) {
			t.Fatalf("DisableLeafHotMinLZ leaf selector must disallow both MinLZ and ZSTD")
		}
		db.leafLog = lane{id: leafLogLaneID, vlogCompressionSelector: sel}
		mode, codec, _ := db.resolveVlogWriteMode(&db.leafLog, 0, 4096, 4096, true)
		if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
			t.Fatalf("DisableLeafHotMinLZ leaf_vlog expected LZ4, got mode=%v codec=%v", mode, codec)
		}
	})
}

func TestCompressionGoalOff_SuppressesTemplateEncodingOnNewWrites(t *testing.T) {
	eng := template.NewEngine(template.NormalizeConfig(template.Config{}))
	defer eng.Close()

	db := &DB{
		valueLogCompressionGoal: compresspolicy.GoalOff,
		valueLogTemplateEnabled: true,
		valueLogTemplateMode:    template.TemplatePrepass,
		valueLogTemplateEngine:  eng,
	}
	if db.templateCompressionEnabled() {
		t.Fatalf("expected templateCompressionEnabled()=false under CompressionGoalOff")
	}

	records := []valuelog.Record{
		{RID: 1, Value: []byte(`{"tenant":"acme","kind":"event","msg":"hello world 00001"}`)},
	}
	out, encoded := db.valueLogTemplateEncodeRecords(records)
	if encoded || !bytes.Equal(out[0].Value, records[0].Value) {
		t.Fatalf("expected CompressionGoalOff to suppress template encoding on new writes")
	}
}

func TestVlogCompressionSelector_HoldoffExpiresAndRecoversAfter72MiB(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecZSTD,
		valueLogThreshold:       512,
	}
	s := db.newValueLogCompressionSelectorForTier(compresspolicy.TierGen0HotValue)
	l := &lane{id: 0, vlogCompressionSelector: s}

	const batchBytes = 64 << 10 // 64 KiB (16 x 4 KiB)
	const unitBytes = 4 << 10

	// Phase 1: write > 80 MiB (> holdBytes 64 MiB + probeBytes 8 MiB) of
	// incompressible data so the selector enters hold, fails the 8 MiB probe
	// (streak=3), expires hold at 72 MiB, and emits a recovery probe that
	// cleanly re-enters hold without getting permanently stuck in Off.
	const incompBatches = (80 << 20) / batchBytes
	var probesDuringIncomp int
	for i := 0; i < incompBatches; i++ {
		mode, codec, probe := db.resolveVlogWriteMode(l, 0, batchBytes, unitBytes, false)
		if probe {
			probesDuringIncomp++
		}
		db.observeVlogWriteMode(l, mode, codec, batchBytes, unitBytes, batchBytes, probe, 20000)
	}
	snapAfterIncomp := s.snapshot()
	if snapAfterIncomp.holdEnters < 2 || snapAfterIncomp.holdExits < 1 || probesDuringIncomp < 2 {
		t.Fatalf("expected hold re-entry after 72MiB expiry probe, got probes=%d snap=%+v", probesDuringIncomp, snapAfterIncomp)
	}
	if !s.inIncompressibleHold() {
		t.Fatalf("expected selector to remain in incompressible hold during sustained incompressible stream")
	}

	// Phase 2: switch workload to compressible JSON (ratio 0.15) and write up to
	// 1 full hold window (64 MiB + 1 MiB) — recovery probe must fire and exit Off.
	const recoveryMaxBatches = (66 << 20) / batchBytes
	recovered := false
	for i := 0; i < recoveryMaxBatches; i++ {
		mode, codec, probe := db.resolveVlogWriteMode(l, 0, batchBytes, unitBytes, false)
		stored := batchBytes
		if mode == vlogWriteBlock {
			stored = batchBytes / 6 // ~0.16 ratio
		}
		db.observeVlogWriteMode(l, mode, codec, batchBytes, unitBytes, stored, probe, 15000)
		if mode == vlogWriteBlock && !probe {
			recovered = true
			break
		}
	}
	if !recovered {
		t.Fatalf("expected selector to recover from incompressible holdoff after workload became compressible; snap=%+v", s.snapshot())
	}
	if s.inIncompressibleHold() {
		t.Fatalf("expected hold cleared after compressible recovery")
	}
}

func TestResolveVlogWriteMode_LargePayloadFastPathHonorsDurabilityNoFsyncMinLZWinner(t *testing.T) {
	db := &DB{
		disableJournal:          true, // DurabilityNoFsync
		valueLogCompressionGoal: compresspolicy.GoalBalanced,
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecZSTD,
		valueLogThreshold:       512,
	}
	s := db.newValueLogCompressionSelectorForTier(compresspolicy.TierGen0HotValue)
	s.dwellBytes = 0
	s.exploreBytes = 8 << 20
	s.exploreRemaining = 8 << 20
	l := &lane{id: 0, vlogCompressionSelector: s}

	// Seed >=4 samples each for MinLZ and ZSTD where ZSTD has a tighter ratio
	// (0.29 vs 0.35 = 17.1% extra savings, so ratio-only lane history picks ZSTD)
	// at much lower throughput (0.20 GB/s vs 1.00 GB/s), which fails the
	// DurabilityNoFsync throughput gate so MinLZ wins Pareto selection.
	for i := 0; i < 6; i++ {
		db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecMinLZ, 4096, 4096, 1434, false, 4096) // ~1.00 GB/s, 0.35
		db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecZSTD, 4096, 4096, 1188, false, 20480) // ~0.20 GB/s, 0.29
	}
	if obsCodec, hasObs := chooseLargePayloadNoDictBlockCodecObservedForPolicy(l, db.valueLogBlockCodec, vlogAutoBalanced); !hasObs || obsCodec != valuelog.BlockCodecZSTD {
		t.Fatalf("expected ratio-only lane history to prefer ZSTD for regression setup, got (%v, %t)", obsCodec, hasObs)
	}
	// Let selector settle on its durability-aware Pareto winner.
	s.mu.Lock()
	s.currentCandidate = s.preferredCandidate(false)
	s.mu.Unlock()
	if s.currentCandidate != vlogAutoCandidateBlockMinLZ {
		t.Fatalf("expected DurabilityNoFsync Pareto winner to be MinLZ, got %v", s.currentCandidate)
	}

	// Steady-state >=2 KiB fast path MUST preserve MinLZ and NOT override with ZSTD.
	mode, codec, probe := db.resolveVlogWriteMode(l, 0, 4096, 4096, false)
	if probe || mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("steady-state >=2KiB fast path = (mode=%v codec=%v probe=%t), want (block, MinLZ, false)", mode, codec, probe)
	}
}

func BenchmarkGen0AutoSelector_IncompressibleSplitMix64_4KiB(b *testing.B) {
	const batchN = 16
	payloads := make([][]byte, batchN)
	for i := range payloads {
		payloads[i] = genSplitMix64Payload(uint64(i+1), 4096)
	}

	runBench := func(b *testing.B, mode vlogCompressionMode, codec valuelog.BlockCodec) {
		dir := b.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			b.Fatalf("EncodeFileID: %v", err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			b.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = w.Close() }()

		db := &DB{
			dir:                        dir,
			closeCh:                    make(chan struct{}),
			disableJournal:             true,
			valueLogCompressionGoal:    compresspolicy.GoalAuto,
			valueLogCompressionMode:    uint8(mode),
			valueLogAutoPolicy:         uint8(vlogAutoBalanced),
			valueLogBlockCodec:         codec,
			valueLogIncompressibleHold: compresspolicy.Gen0DefaultHoldBytes,
		}
		l := &lane{
			id:                      0,
			vlog:                    w,
			vlogPath:                segPath,
			vlogSeq:                 1,
			vlogCompressionSelector: db.newValueLogCompressionSelectorForTier(compresspolicy.TierGen0HotValue),
		}
		recs := make([]valuelog.Record, batchN)
		var rid uint64 = 1

		b.ResetTimer()
		b.SetBytes(int64(batchN * 4096))
		for i := 0; i < b.N; i++ {
			for j := 0; j < batchN; j++ {
				recs[j] = valuelog.Record{RID: rid, Value: payloads[j]}
				rid++
			}
			if _, _, err := db.appendValueLogInternalObservedWithWorkerOptions(l, 0, nil, recs, journalDurabilityNone, nil, nil, true, false, false); err != nil {
				b.Fatalf("appendValueLogInternalObservedWithWorkerOptions: %v", err)
			}
		}
		b.StopTimer()
		_ = w.Flush()
		if st, err := os.Stat(segPath); err == nil && b.N > 0 {
			b.ReportMetric(float64(st.Size())/float64(b.N*batchN*4096), "stored/raw")
		}
	}

	b.Run("PinnedBlockZSTD", func(b *testing.B) {
		runBench(b, vlogCompressionBlock, valuelog.BlockCodecZSTD)
	})
	b.Run("GoalAutoBypass", func(b *testing.B) {
		runBench(b, vlogCompressionAuto, valuelog.BlockCodecZSTD)
	})
}

func BenchmarkGen0AutoSelector_CompressibleJSON_4KiB(b *testing.B) {
	const batchN = 16
	baseJSON := bytes.Repeat([]byte(`{"kind":"post","collection":"app.bsky.feed.post","tenant":"t1","status":"active","lang":"en","text":"repeated compressible payload text 0123456789"}`), 28)
	payload := baseJSON[:4096]

	runBench := func(b *testing.B, mode vlogCompressionMode, codec valuelog.BlockCodec) {
		dir := b.TempDir()
		segPath := filepath.Join(dir, "value-l0-000001.log")
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			b.Fatalf("EncodeFileID: %v", err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			b.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = w.Close() }()

		db := &DB{
			dir:                        dir,
			closeCh:                    make(chan struct{}),
			disableJournal:             true,
			valueLogCompressionGoal:    compresspolicy.GoalAuto,
			valueLogCompressionMode:    uint8(mode),
			valueLogAutoPolicy:         uint8(vlogAutoBalanced),
			valueLogBlockCodec:         codec,
			valueLogIncompressibleHold: compresspolicy.Gen0DefaultHoldBytes,
		}
		l := &lane{
			id:                      0,
			vlog:                    w,
			vlogPath:                segPath,
			vlogSeq:                 1,
			vlogCompressionSelector: db.newValueLogCompressionSelectorForTier(compresspolicy.TierGen0HotValue),
		}
		recs := make([]valuelog.Record, batchN)
		var rid uint64 = 1

		b.ResetTimer()
		b.SetBytes(int64(batchN * 4096))
		for i := 0; i < b.N; i++ {
			for j := 0; j < batchN; j++ {
				recs[j] = valuelog.Record{RID: rid, Value: payload}
				rid++
			}
			if _, _, err := db.appendValueLogInternalObservedWithWorkerOptions(l, 0, nil, recs, journalDurabilityNone, nil, nil, true, false, false); err != nil {
				b.Fatalf("appendValueLogInternalObservedWithWorkerOptions: %v", err)
			}
		}
		b.StopTimer()
		_ = w.Flush()
		if st, err := os.Stat(segPath); err == nil && b.N > 0 {
			b.ReportMetric(float64(st.Size())/float64(b.N*batchN*4096), "stored/raw")
		}
	}

	b.Run("PinnedBlockZSTD", func(b *testing.B) {
		runBench(b, vlogCompressionBlock, valuelog.BlockCodecZSTD)
	})
	b.Run("GoalAutoPareto", func(b *testing.B) {
		runBench(b, vlogCompressionAuto, valuelog.BlockCodecZSTD)
	})
}
