package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

type leafVlogCodecSummary struct {
	lz4Files    int
	minlzFiles  int
	zstdFiles   int
	lz4Frames   int64
	minlzFrames int64
	zstdFrames  int64
	totalBytes  int64
}

func scanLeafVlogCodecsForTest(t *testing.T, rootDir string) leafVlogCodecSummary {
	t.Helper()
	leafDir := treedbdb.LeafLogDirPath(filepath.Join(rootDir, "maindb"))
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		leafDir = treedbdb.LeafLogDirPath(rootDir)
		entries, err = os.ReadDir(leafDir)
		if err != nil {
			if os.IsNotExist(err) {
				return leafVlogCodecSummary{}
			}
			t.Fatalf("ReadDir(%s): %v", leafDir, err)
		}
	}
	const recordFlagGrouped byte = 1 << 0
	var summary leafVlogCodecSummary
	var recHdr [valuelog.HeaderSize]byte
	var frameHdr [valuelog.FrameHeaderSize]byte
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		fullPath := filepath.Join(leafDir, entry.Name())
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			t.Fatalf("stat %s: %v", fullPath, err)
		}
		size := info.Size()
		if size < int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) {
			summary.totalBytes += size
			continue
		}
		f, err := os.Open(fullPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			t.Fatalf("open %s: %v", fullPath, err)
		}
		summary.totalBytes += size
		var (
			fileLZ4   bool
			fileMinLZ bool
			fileZSTD  bool
			off       int64
		)
		for off+int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) <= size {
			if _, err := f.ReadAt(recHdr[:], off); err != nil {
				break
			}
			if recHdr[4] != valuelog.Version {
				break
			}
			bodyLen := int64(binary.LittleEndian.Uint32(recHdr[16:20]))
			if bodyLen < 0 || off+int64(valuelog.HeaderSize)+bodyLen > size {
				break
			}
			if recHdr[5]&recordFlagGrouped != 0 && bodyLen >= int64(valuelog.FrameHeaderSize) {
				if _, err := f.ReadAt(frameHdr[:], off+int64(valuelog.HeaderSize)); err == nil &&
					frameHdr[0] == valuelog.FrameVersion &&
					frameHdr[1]&valuelog.FrameFlagCompressed != 0 {
					codec := valuelog.BlockCodec(frameHdr[3])
					// Per valuelog.FrameHeader, compressed dict frames store
					// Reserved==0 with DictID!=0 to select ZSTD-dict.
					if binary.LittleEndian.Uint64(frameHdr[4:12]) != 0 && codec == 0 {
						codec = valuelog.BlockCodecZSTD
					}
					switch codec {
					case valuelog.BlockCodecLZ4:
						summary.lz4Frames++
						fileLZ4 = true
					case valuelog.BlockCodecMinLZ:
						summary.minlzFrames++
						fileMinLZ = true
					case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
						summary.zstdFrames++
						fileZSTD = true
					}
				}
			}
			off += int64(valuelog.HeaderSize) + bodyLen
		}
		_ = f.Close()
		if fileLZ4 {
			summary.lz4Files++
		}
		if fileMinLZ {
			summary.minlzFiles++
		}
		if fileZSTD {
			summary.zstdFiles++
		}
	}
	return summary
}

func TestLeafVlogHotMinLZ_BgStorageMaintainIgnoresPureCodecUpgradeDebt(t *testing.T) {
	// 1. Pure 100%-live MinLZ leaf_vlog codec-upgrade debt (0 dead bytes) must NOT
	// classify as Band 1/2 or coreActionable.
	pureMinLZLeafPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "leaf_vlog", Bytes: 128 << 20},
		},
		LeafGenerationPlan: treedbdb.LeafGenerationPlan{
			CodecUpgradeCandidates: 4,
			Candidates: []treedbdb.LeafGenerationPlanGeneration{
				{GenerationID: 1, BytesTotal: 32 << 20, BytesLive: 32 << 20, BytesDead: 0, CodecUpgradeEligible: true},
				{GenerationID: 2, BytesTotal: 32 << 20, BytesLive: 32 << 20, BytesDead: 0, CodecUpgradeEligible: true},
				{GenerationID: 3, BytesTotal: 32 << 20, BytesLive: 32 << 20, BytesDead: 0, CodecUpgradeEligible: true},
				{GenerationID: 4, BytesTotal: 32 << 20, BytesLive: 32 << 20, BytesDead: 0, CodecUpgradeEligible: true},
			},
		},
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 4,
			LeafPackBytes:       0,
		},
	}
	assessment := assessBgStorageDebt(pureMinLZLeafPlan, treedbdb.CollectionMaintenancePlan{})
	if assessment.band != bgStorageBandConverged {
		t.Fatalf("expected Band 0 (converged) for pure 100%%-live MinLZ leaf_vlog debt, got band=%d ratio=%.3f reclaimable=%d",
			assessment.band, assessment.bloatRatio, assessment.reclaimableBytes)
	}
	if assessment.coreActionable {
		t.Fatal("expected coreActionable == false for pure 100%-live MinLZ leaf_vlog codec-upgrade debt")
	}
	if hasActionableBackgroundStorageDebtForPlan(pureMinLZLeafPlan) {
		t.Fatal("expected hasActionableBackgroundStorageDebtForPlan == false for pure 100%-live MinLZ leaf_vlog debt")
	}

	// 2. Real dead-byte bloat in stale MinLZ leaf_vlog generations MUST trigger Band 2.
	staleMinLZLeafPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "leaf_vlog", Bytes: 128 << 20},
		},
		LeafGenerationPlan: treedbdb.LeafGenerationPlan{
			CodecUpgradeCandidates: 4,
			ExpectedReclaimBytes:   72 << 20,
			Candidates: []treedbdb.LeafGenerationPlanGeneration{
				{GenerationID: 1, BytesTotal: 32 << 20, BytesLive: 14 << 20, BytesDead: 18 << 20, CodecUpgradeEligible: true},
				{GenerationID: 2, BytesTotal: 32 << 20, BytesLive: 14 << 20, BytesDead: 18 << 20, CodecUpgradeEligible: true},
				{GenerationID: 3, BytesTotal: 32 << 20, BytesLive: 14 << 20, BytesDead: 18 << 20, CodecUpgradeEligible: true},
				{GenerationID: 4, BytesTotal: 32 << 20, BytesLive: 14 << 20, BytesDead: 18 << 20, CodecUpgradeEligible: true},
			},
		},
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 4,
			LeafPackBytes:       72 << 20,
		},
	}
	staleAssessment := assessBgStorageDebt(staleMinLZLeafPlan, treedbdb.CollectionMaintenancePlan{})
	if !staleAssessment.coreActionable || staleAssessment.band != bgStorageBandBloated {
		t.Fatalf("expected stale MinLZ leaf_vlog bloat to trigger Band 2 actionable, got actionable=%v band=%d",
			staleAssessment.coreActionable, staleAssessment.band)
	}
	if staleAssessment.coreReclaimableBytes != 72<<20 {
		t.Fatalf("expected stale MinLZ leaf_vlog coreReclaimableBytes=72MiB, got %d", staleAssessment.coreReclaimableBytes)
	}

	// 3. Mixed stale ZSTD + 100%-live MinLZ leaf generations preserves stale ZSTD bloat.
	mixedLeafPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "leaf_vlog", Bytes: 160 << 20},
		},
		LeafGenerationPlan: treedbdb.LeafGenerationPlan{
			CodecUpgradeCandidates: 2,
			ExpectedReclaimBytes:   40 << 20,
			Candidates: []treedbdb.LeafGenerationPlanGeneration{
				{GenerationID: 1, BytesTotal: 40 << 20, BytesLive: 20 << 20, BytesDead: 20 << 20, CodecUpgradeEligible: false},
				{GenerationID: 2, BytesTotal: 40 << 20, BytesLive: 20 << 20, BytesDead: 20 << 20, CodecUpgradeEligible: false},
				{GenerationID: 3, BytesTotal: 40 << 20, BytesLive: 40 << 20, BytesDead: 0, CodecUpgradeEligible: true},
				{GenerationID: 4, BytesTotal: 40 << 20, BytesLive: 40 << 20, BytesDead: 0, CodecUpgradeEligible: true},
			},
		},
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 4,
			LeafPackBytes:       40 << 20,
		},
	}
	mixedAssessment := assessBgStorageDebt(mixedLeafPlan, treedbdb.CollectionMaintenancePlan{})
	if !mixedAssessment.coreActionable || mixedAssessment.band != bgStorageBandBloated {
		t.Fatalf("expected mixed stale ZSTD + 100%%-live MinLZ leaf_vlog to trigger Band 2, got actionable=%v band=%d",
			mixedAssessment.coreActionable, mixedAssessment.band)
	}
	if mixedAssessment.coreReclaimableBytes != 40<<20 {
		t.Fatalf("expected mixed leaf_vlog coreReclaimableBytes=40MiB, got %d", mixedAssessment.coreReclaimableBytes)
	}

	// 4. Aged ZSTD leaf generation with BytesDead > 0 that failed selection
	// thresholds (RemainingDebt.LeafPackGenerations == 0, LeafPackBytes == 0)
	// must NOT report actionable leaf-pack debt or trigger Full compaction.
	thresholdRejectedZSTDPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "leaf_vlog", Bytes: 128 << 20},
		},
		LeafGenerationPlan: treedbdb.LeafGenerationPlan{
			CodecUpgradeCandidates: 0,
			ExpectedReclaimBytes:   1 << 20,
			Candidates: []treedbdb.LeafGenerationPlanGeneration{
				{GenerationID: 7, BytesTotal: 64 << 20, BytesLive: 63 << 20, BytesDead: 1 << 20, CodecUpgradeEligible: false},
			},
		},
		RemainingDebt: CompactStorageDebt{
			LeafPackGenerations: 0,
			LeafPackBytes:       0,
		},
	}
	if gens, bytes := actionableCoreLeafPackDebt(thresholdRejectedZSTDPlan); gens != 0 || bytes != 0 {
		t.Fatalf("expected actionableCoreLeafPackDebt=(0, 0) when RemainingDebt.LeafPackGenerations==0, got (%d, %d)", gens, bytes)
	}
	rejectedAssessment := assessBgStorageDebt(thresholdRejectedZSTDPlan, treedbdb.CollectionMaintenancePlan{})
	if rejectedAssessment.coreActionable || rejectedAssessment.band != bgStorageBandConverged {
		t.Fatalf("expected Band 0 non-actionable for threshold-rejected ZSTD leaf candidate, got actionable=%v band=%d",
			rejectedAssessment.coreActionable, rejectedAssessment.band)
	}
	if hasActionableBackgroundStorageDebtForPlan(thresholdRejectedZSTDPlan) {
		t.Fatal("expected hasActionableBackgroundStorageDebtForPlan == false for threshold-rejected ZSTD leaf candidate")
	}
}

func TestLeafVlogHotMinLZ_QuickNoRewriteBgMaintainNoStormFullUpgradesAfterReopen(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online leaf-generation pack promotion unsupported on windows")
	}
	t.Setenv("TREEDB_LEAF_VLOG_HOT_MINLZ", "")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALDurable, dir)
	opts.FlushThreshold = 256 << 10
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	opts.ValueLog.PointerThreshold = 512
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 16 << 10

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	const numKeys = 4000
	expected := make(map[string][]byte, numKeys)
	makeLeafVal := func(i int) []byte {
		buf := make([]byte, 240)
		copy(buf[:160], bytes.Repeat([]byte(`{"kind":"post","text":"leaf_vlog_minlz_test_"}`), 4))
		for j := 160; j < len(buf); j++ {
			buf[j] = byte((i*31 + j*17) ^ (i >> 3))
		}
		binary.BigEndian.PutUint32(buf[160:164], uint32(i))
		return buf
	}
	// Load all keys in one Checkpoint() so every rolled sealed MinLZ leaf_vlog
	// generation is strictly 100%-live (0 dead bytes).
	b := db.NewBatch()
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("leaf-minlz-%06d", i)
		v := makeLeafVal(i)
		expected[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			_ = b.Close()
			_ = db.Close()
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		_ = db.Close()
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	before := scanLeafVlogCodecsForTest(t, dir)
	if before.minlzFrames == 0 || before.lz4Frames != 0 || before.zstdFrames != 0 {
		_ = db.Close()
		t.Fatalf("expected live MinLZ leaf_vlog (minlz>0, lz4=0, zstd=0), got %+v", before)
	}

	// 1. CompactStorageQuick must NOT rewrite 100%-live MinLZ leaf_vlog generations.
	quickStats, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageQuick})
	if err != nil {
		_ = db.Close()
		t.Fatalf("CompactStorage(Quick): %v", err)
	}
	for _, pack := range quickStats.LeafGenerationPacks {
		if pack.Ran {
			_ = db.Close()
			t.Fatalf("CompactStorageQuick must not pack 100%%-live MinLZ leaf generations: %+v", pack)
		}
	}
	afterQuick := scanLeafVlogCodecsForTest(t, dir)
	if afterQuick.minlzFrames == 0 || afterQuick.zstdFrames != 0 {
		_ = db.Close()
		t.Fatalf("expected MinLZ preserved after CompactStorageQuick, got %+v", afterQuick)
	}

	// 2. Autonomous bgStorageMaintain must NOT trigger Band-1/2 storms on 100%-live MinLZ leaf_vlog.
	didWork, err := db.bgStorageMaintain.runOnceMode(context.Background(), db, true)
	if err != nil {
		_ = db.Close()
		t.Fatalf("bgStorageMaintain.runOnceMode: %v", err)
	}
	if didWork {
		_ = db.Close()
		t.Fatalf("expected autonomous bgStorageMaintain to skip 100%%-live MinLZ leaf_vlog (band=%d)", db.bgStorageMaintain.lastBand.Load())
	}
	if gotBand := bgStorageBand(db.bgStorageMaintain.lastBand.Load()); gotBand != bgStorageBandConverged {
		_ = db.Close()
		t.Fatalf("expected autonomous bgStorageMaintain band=0 (converged), got %d", gotBand)
	}

	// 3. Reopen under GoalAuto -> CompactStorageFull must keep 100%-live MinLZ
	// leaf_vlog without forcing ZSTD (#1103). Then reopen under explicit
	// CompressionGoalStorageDense -> 0 MinLZ, 0 LZ4, >0 ZSTD.
	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}
	dbAuto, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen(auto): %v", err)
	}
	autoFullStats, err := dbAuto.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		_ = dbAuto.Close()
		t.Fatalf("CompactStorage(Full, Auto): %v", err)
	}
	afterAutoFull := scanLeafVlogCodecsForTest(t, dir)
	if afterAutoFull.zstdFrames != 0 || afterAutoFull.lz4Frames != 0 || afterAutoFull.minlzFrames != before.minlzFrames {
		_ = dbAuto.Close()
		t.Fatalf("expected GoalAuto CompactStorageFull to keep 100%%-live MinLZ leaf_vlog untouched, got %+v (before %+v)", afterAutoFull, before)
	}
	if autoFullStats.RemainingDebt.LeafPackGenerations != 0 || autoFullStats.RemainingDebt.LeafGCGenerations != 0 {
		_ = dbAuto.Close()
		t.Fatalf("expected zero leaf debt under GoalAuto CompactStorageFull, got %+v", autoFullStats.RemainingDebt)
	}
	if err := dbAuto.Close(); err != nil {
		t.Fatalf("Close(auto): %v", err)
	}

	denseOpts := opts
	denseOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
	db2, err := Open(denseOpts)
	if err != nil {
		t.Fatalf("Reopen(1): %v", err)
	}
	fullStats, err := db2.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		_ = db2.Close()
		t.Fatalf("CompactStorage(Full): %v", err)
	}
	afterFull := scanLeafVlogCodecsForTest(t, dir)
	if afterFull.minlzFrames != 0 || afterFull.lz4Frames != 0 || afterFull.zstdFrames == 0 {
		_ = db2.Close()
		t.Fatalf("expected 100%% ZSTD leaf_vlog after CompactStorageFull, got %+v (before %+v)", afterFull, before)
	}
	if fullStats.RemainingDebt.LeafPackGenerations != 0 || fullStats.RemainingDebt.LeafGCGenerations != 0 {
		_ = db2.Close()
		t.Fatalf("expected zero leaf debt after CompactStorageFull, got %+v", fullStats.RemainingDebt)
	}
	for k, want := range expected {
		got, err := db2.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			_ = db2.Close()
			t.Fatalf("post-Full Get(%q): err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	// 4. Final reopen read parity.
	db3, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen(2): %v", err)
	}
	defer func() { _ = db3.Close() }()
	for k, want := range expected {
		got, err := db3.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("final reopen Get(%q): err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
}

func TestLeafVlogHotMinLZ_QuietBackgroundPrivateCOWLeafPackUpgradesAndConverges(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online leaf-generation pack promotion unsupported on windows")
	}
	t.Setenv("TREEDB_LEAF_VLOG_HOT_MINLZ", "")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")
	t.Setenv("TREEDB_LEAF_GENERATION_PACK_WRITE_BURST_GRACE_MS", "25")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS", "25")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.FlushThreshold = 256 << 10
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	opts.ValueLog.PointerThreshold = 512
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 16 << 10

	// Write enough batches to produce multiple sealed MinLZ leaf_vlog generations.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	const numKeys = 4000
	expected := make(map[string][]byte, numKeys)
	makeLeafVal := func(i int) []byte {
		buf := make([]byte, 240)
		copy(buf[:160], bytes.Repeat([]byte(`{"kind":"post","text":"quiet_leaf_pack_minlz_"}`), 4))
		for j := 160; j < len(buf); j++ {
			buf[j] = byte((i*37 + j*13) ^ (i >> 2))
		}
		binary.BigEndian.PutUint32(buf[160:164], uint32(i))
		return buf
	}
	for batchIdx := 0; batchIdx < 8; batchIdx++ {
		b := db.NewBatch()
		start := batchIdx * (numKeys / 8)
		end := start + (numKeys / 8)
		for i := start; i < end; i++ {
			k := fmt.Sprintf("bg-leaf-%06d", i)
			v := makeLeafVal(i)
			expected[k] = v
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				_ = db.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			_ = db.Close()
			t.Fatalf("Write: %v", err)
		}
		_ = b.Close()
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("Checkpoint(%d): %v", batchIdx, err)
		}
	}
	before := scanLeafVlogCodecsForTest(t, dir)
	if before.minlzFiles < 2 || before.lz4Frames != 0 || before.zstdFrames != 0 {
		_ = db.Close()
		t.Fatalf("expected >=2 MinLZ leaf_vlog files before quiet upgrade, got %+v", before)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Reopen with background vlog generation loop enabled and explicit
	// CompressionGoalStorageDense opt-in (#1103); wait for quiet
	// privateCOWLeafPack to upgrade sealed MinLZ leaf generations to ZSTD.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	denseOpts := opts
	denseOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
	db2, err := Open(denseOpts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() { _ = db2.Close() }()

	deadline := time.Now().Add(15 * time.Second)
	var (
		after         leafVlogCodecSummary
		plan          CompactStorageStats
		paretoSkipped uint64
	)
	for time.Now().Before(deadline) {
		after = scanLeafVlogCodecsForTest(t, dir)
		if after.zstdFrames > 0 && after.minlzFiles < before.minlzFiles {
			var planErr error
			plan, planErr = db2.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
			paretoSkipped = statUint64(db2.Stats(), "treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_pareto")
			if planErr == nil && (plan.LeafGenerationPlan.CodecUpgradeCandidates == 0 ||
				(paretoSkipped > 0 && plan.LeafGenerationPlan.CodecUpgradeCandidates <= int(paretoSkipped))) {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	stAfterWarm := db2.Stats()
	if after.zstdFrames == 0 || after.lz4Frames != 0 || after.minlzFiles >= before.minlzFiles {
		t.Fatalf("expected quiet privateCOWLeafPack to upgrade sealed MinLZ->ZSTD: before=%+v after=%+v runs=%s skip=%q",
			before, after,
			stAfterWarm["treedb.cache.vlog_generation.leaf_pack.runs"],
			stAfterWarm["treedb.cache.vlog_generation.leaf_pack.last_skip_reason"])
	}
	deletedGens := statUint64(stAfterWarm, "treedb.cache.vlog_generation.leaf_pack.gc.deleted_generations")
	if deletedGens == 0 {
		t.Fatalf("expected leaf_pack.gc.deleted_generations > 0 after quiet warm upgrade, got %s",
			stAfterWarm["treedb.cache.vlog_generation.leaf_pack.gc.deleted_generations"])
	}
	paretoSkipped = statUint64(stAfterWarm, "treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_pareto")

	// Under GoalAuto (#657), quiet background privateCOWLeafPack uses
	// TierGen1WarmRewrite (ZSTDLevelDefault, 10% extra save), whereas
	// CompactStoragePlan(Full) uses TierColdCompact (ZSTDLevelBetter, 3% extra
	// save). Any remaining cold-tier codec-upgrade candidates after the warm
	// pass must be accounted for by leaf_pack.codec_upgrade_skipped_pareto.
	finalPlan, err := db2.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStoragePlan(Full) after quiet upgrade: %v", err)
	}
	if finalPlan.LeafGenerationPlan.CodecUpgradeCandidates > int(paretoSkipped) ||
		len(finalPlan.LeafGenerationPlan.Candidates) != finalPlan.LeafGenerationPlan.CodecUpgradeCandidates {
		t.Fatalf("expected remaining candidates after quiet warm upgrade to be strictly warm-Pareto-skipped codec upgrades (skipped_pareto=%d), got codec_upgrade=%d candidates=%d debt=%+v",
			paretoSkipped, finalPlan.LeafGenerationPlan.CodecUpgradeCandidates, len(finalPlan.LeafGenerationPlan.Candidates), finalPlan.RemainingDebt)
	}
	for _, cand := range finalPlan.LeafGenerationPlan.Candidates {
		if !cand.CodecUpgradeEligible || cand.BytesDead != 0 {
			t.Fatalf("expected remaining warm-skipped candidate to be pure 0-dead codec upgrade, got %+v", cand)
		}
	}

	// Exercise an autonomous bgStorageMaintain check and another scheduler tick
	// to verify zero rewrite loops and Band-0 convergence.
	didWork, err := db2.bgStorageMaintain.runOnceMode(context.Background(), db2, true)
	if err != nil {
		t.Fatalf("bgStorageMaintain.runOnceMode after quiet upgrade: %v", err)
	}
	if didWork || bgStorageBand(db2.bgStorageMaintain.lastBand.Load()) != bgStorageBandConverged {
		t.Fatalf("expected converged Band-0 no-op after quiet upgrade, got didWork=%v band=%d", didWork, db2.bgStorageMaintain.lastBand.Load())
	}
	runs1 := statUint64(db2.Stats(), "treedb.cache.vlog_generation.leaf_pack.runs")
	time.Sleep(1200 * time.Millisecond)
	runs2 := statUint64(db2.Stats(), "treedb.cache.vlog_generation.leaf_pack.runs")
	if runs2 != runs1 {
		t.Fatalf("rewrite loop detected after converged quiet leaf-pack upgrade: runs %d -> %d", runs1, runs2)
	}

	// Explicit cold-tier CompactStorage(Full) clears any remaining borderline
	// generation skipped under the warmer TierGen1WarmRewrite threshold.
	if _, err := db2.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("CompactStorage(Full): %v", err)
	}
	postCompactPlan, err := db2.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStoragePlan(Full) after CompactStorage(Full): %v", err)
	}
	if postCompactPlan.LeafGenerationPlan.CodecUpgradeCandidates != 0 ||
		len(postCompactPlan.LeafGenerationPlan.Candidates) != 0 ||
		postCompactPlan.RemainingDebt.LeafPackGenerations != 0 {
		t.Fatalf("expected 0 remaining leaf-pack/codec-upgrade candidates after CompactStorage(Full), got codec_upgrade=%d candidates=%d debt=%+v",
			postCompactPlan.LeafGenerationPlan.CodecUpgradeCandidates,
			len(postCompactPlan.LeafGenerationPlan.Candidates),
			postCompactPlan.RemainingDebt)
	}

	for k, want := range expected {
		got, err := db2.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q): err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
}
