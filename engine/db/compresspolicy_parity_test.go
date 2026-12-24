package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestLeafPageBlockCodecFromOptions_Gen0VsGen1TierDistinction(t *testing.T) {
	// Gen 0 hot leaf honors AllowOuterLeafZSTD=false by routing ZSTD to MinLZ,
	// whereas Gen 1 warm rewrite settles directly to ZSTD regardless of the
	// Gen 0 opt-in flag.
	gen0 := leafPageBlockCodecForTier(
		compresspolicy.TierGen0HotLeaf,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		false,
		false,
	)
	if gen0 != valuelog.BlockCodecMinLZ {
		t.Fatalf("Gen 0 leaf codec with AllowOuterLeafZSTD=false = %v, want MinLZ", gen0)
	}

	gen0OptIn := leafPageBlockCodecForTier(
		compresspolicy.TierGen0HotLeaf,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		true,
		false,
	)
	if gen0OptIn != valuelog.BlockCodecZSTD {
		t.Fatalf("Gen 0 leaf codec with AllowOuterLeafZSTD=true = %v, want ZSTD", gen0OptIn)
	}

	gen1 := leafPageBlockCodecFromOptionsWithZSTD(
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		false,
	)
	if gen1 != valuelog.BlockCodecZSTD {
		t.Fatalf("Gen 1 leaf codec with AllowOuterLeafZSTD=false = %v, want ZSTD", gen1)
	}
}

func TestCompressPolicyParity_DBTargetCodecIsZSTD(t *testing.T) {
	goals := []CompressionGoal{
		CompressionGoalAuto,
		CompressionGoalBalanced,
		CompressionGoalWriteSpeed,
		CompressionGoalReadLatency,
		CompressionGoalStorageDense,
		CompressionGoalOff,
	}
	modes := []ValueLogCompressionMode{
		0,
		ValueLogCompressionOff,
		ValueLogCompressionBlock,
		ValueLogCompressionDict,
		ValueLogCompressionAuto,
	}
	codecs := []ValueLogBlockCodec{
		ValueLogBlockSnappy,
		ValueLogBlockLZ4,
		ValueLogBlockZSTD,
		ValueLogBlockMinLZ,
	}
	autoPolicies := []ValueLogAutoPolicy{
		ValueLogAutoBalanced,
		ValueLogAutoThroughput,
		ValueLogAutoSize,
	}
	genPolicies := []ValueLogGenerationPolicy{
		ValueLogGenerationDefault,
		ValueLogGenerationOff,
		ValueLogGenerationHotWarmCold,
	}

	for _, goal := range goals {
		for _, mode := range modes {
			for _, codec := range codecs {
				for _, ap := range autoPolicies {
					for _, gp := range genPolicies {
						d := &DB{
							indexOuterLeavesInValueLog: true,
							valueLogCompressionGoal:    goal,
							valueLogCompression:        mode,
							valueLogBlockCodec:         codec,
							valueLogAutoPolicy:         ap,
							valueLogGenerationPolicy:   gp,
						}
						valIntent := d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite)
						leafIntent := valIntent
						leafIntent.Stream = compresspolicy.StreamLeafVLog
						wantVal := compresspolicy.TargetCodecIsZSTD(valIntent)
						wantLeaf := compresspolicy.TargetCodecIsZSTD(leafIntent)
						if got := d.leafGenerationPackTargetCodecIsZSTD(); got != wantLeaf {
							t.Fatalf("goal=%s mode=%d codec=%d ap=%d gp=%d: leafGenerationPackTargetCodecIsZSTD=%t want %t",
								goal, mode, codec, ap, gp, got, wantLeaf)
						}
						if got := d.valueLogRewriteTargetCodecIsZSTD(); got != wantVal {
							t.Fatalf("goal=%s mode=%d codec=%d ap=%d gp=%d: valueLogRewriteTargetCodecIsZSTD=%t want %t",
								goal, mode, codec, ap, gp, got, wantVal)
						}
					}
				}
			}
		}
	}
}

func TestRewriteWriter_ReadLatencyBoundsFrameKAndRawBytes(t *testing.T) {
	dec := compresspolicy.Resolve(compresspolicy.Intent{
		Goal: compresspolicy.GoalReadLatency,
		Tier: compresspolicy.TierGen1WarmRewrite,
	}, compresspolicy.StreamObservation{})
	if dec.MaxFrameK != 8 || dec.TargetFrameBytes != 16<<10 {
		t.Fatalf("GoalReadLatency rewrite decision=(maxK=%d target=%d), want (8, 16KiB)", dec.MaxFrameK, dec.TargetFrameBytes)
	}

	dir := t.TempDir()
	w := newRewriteWriter(dir, 0, 0, 0)
	w.blockCompression = dec.Enabled
	w.blockCodec = dec.Codec
	w.blockBatchMaxKLimit = dec.MaxFrameK
	w.blockBatchMaxRawCap = dec.TargetFrameBytes
	if err := w.ensureWriter(); err != nil {
		t.Fatalf("ensureWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	if got := w.blockBatchMaxRawBytes(); got != 16<<10 {
		t.Fatalf("blockBatchMaxRawBytes()=%d want %d", got, 16<<10)
	}
	payload := bytes.Repeat([]byte("a"), 256)
	for i := 1; i <= 20; i++ {
		if _, err := w.appendBlockValue(rewriteTemplateClassPointerValue, uint64(i), payload); err != nil {
			t.Fatalf("appendBlockValue(%d): %v", i, err)
		}
		if len(w.pendingBlockRecords) > dec.MaxFrameK {
			t.Fatalf("pendingBlockRecords=%d exceeded GoalReadLatency MaxFrameK=%d at record %d",
				len(w.pendingBlockRecords), dec.MaxFrameK, i)
		}
	}
	if err := w.flushPendingBatches(); err != nil {
		t.Fatalf("flushPendingBatches: %v", err)
	}
}

func TestRewriteWriter_PropagatesBlockZSTDLevelAndClone(t *testing.T) {
	cases := []struct {
		name      string
		goal      CompressionGoal
		tier      compresspolicy.LifecycleTier
		wantLevel zstd.EncoderLevel
	}{
		{
			name:      "legacy_goal_auto_warm_keeps_fastest_parity",
			goal:      CompressionGoalAuto,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedFastest,
		},
		{
			name:      "legacy_goal_auto_cold_keeps_fastest_parity",
			goal:      CompressionGoalAuto,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedFastest,
		},
		{
			name:      "goal_storage_dense_warm_uses_default",
			goal:      CompressionGoalStorageDense,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedDefault,
		},
		{
			name:      "goal_storage_dense_cold_uses_better",
			goal:      CompressionGoalStorageDense,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedBetterCompression,
		},
		{
			name:      "goal_balanced_warm_uses_default",
			goal:      CompressionGoalBalanced,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedDefault,
		},
		{
			name:      "goal_balanced_cold_uses_better",
			goal:      CompressionGoalBalanced,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedBetterCompression,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &DB{
				indexOuterLeavesInValueLog: true,
				valueLogCompressionGoal:    tc.goal,
				valueLogCompression:        ValueLogCompressionBlock,
				valueLogBlockCodec:         ValueLogBlockZSTD,
			}
			dec := compresspolicy.Resolve(d.compressPolicyIntent(tc.tier), compresspolicy.StreamObservation{})
			gotLevel := zstdEncoderLevelFromPolicy(dec.ZSTDLevel)
			if gotLevel != tc.wantLevel {
				t.Fatalf("resolved zstd level=%v want %v (dec=%+v)", gotLevel, tc.wantLevel, dec)
			}

			dir := t.TempDir()
			w := newRewriteWriter(dir, 0, 0, 0)
			w.ConfigureLeafLog(dir, rewriteLeafLogLaneID, 0)
			w.blockCompression = dec.Enabled
			w.blockCodec = dec.Codec
			w.leafBlockCodec = dec.Codec
			w.blockZSTDLevel = gotLevel
			w.leafBlockZSTDLevel = gotLevel
			w.blockBatchMaxKLimit = 8
			w.blockBatchMaxRawCap = 16 << 10
			defer func() { _ = w.Close() }()

			clonedAny, err := w.cloneLeafPageLogLane(newLeafLogSeqAllocator(0), newRewriteRIDAllocator(1, nil))
			if err != nil {
				t.Fatalf("cloneLeafPageLogLane: %v", err)
			}
			cloned := clonedAny.(*rewriteWriter)
			defer func() { _ = cloned.Close() }()
			if cloned.blockZSTDLevel != tc.wantLevel || cloned.leafBlockZSTDLevel != tc.wantLevel {
				t.Fatalf("cloned zstd levels=(%v,%v) want (%v,%v)",
					cloned.blockZSTDLevel, cloned.leafBlockZSTDLevel, tc.wantLevel, tc.wantLevel)
			}
			if cloned.blockBatchMaxKLimit != 8 || cloned.blockBatchMaxRawCap != 16<<10 {
				t.Fatalf("cloned batch limits=(%d,%d) want (8,%d)",
					cloned.blockBatchMaxKLimit, cloned.blockBatchMaxRawCap, 16<<10)
			}
		})
	}
}

func TestAllowRewriteDictForIntent_PolicyMatrix(t *testing.T) {
	// Legacy GoalAuto preserves value-dict suppression for Block/Off while
	// allowing leaf dicts whenever compression is enabled.
	autoBlockIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite, CompressionGoalAuto, DurabilityDurable,
		ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
	)
	if !allowRewriteDictForIntent(autoBlockIntent) {
		t.Fatalf("GoalAuto+Block expected leaf dict allowed for legacy parity")
	}
	if allowValueRewriteDictForIntent(autoBlockIntent) {
		t.Fatalf("GoalAuto+Block expected value dict disabled for legacy parity")
	}

	autoOffIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite, CompressionGoalAuto, DurabilityDurable,
		ValueLogCompressionOff, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
	)
	if allowRewriteDictForIntent(autoOffIntent) || allowValueRewriteDictForIntent(autoOffIntent) {
		t.Fatalf("GoalAuto+Off expected dicts disabled")
	}

	// Balanced and StorageDense permit dicts during rewrite/compaction.
	for _, goal := range []CompressionGoal{CompressionGoalBalanced, CompressionGoalStorageDense} {
		intent := compresspolicyIntentFromOptions(
			compresspolicy.TierGen1WarmRewrite, goal, DurabilityDurable,
			ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
		)
		if !allowRewriteDictForIntent(intent) || !allowValueRewriteDictForIntent(intent) {
			t.Fatalf("goal=%s expected rewrite dicts permitted", goal)
		}
	}

	// Off, ReadLatency, and WriteSpeed suppress dicts during rewrite/compaction.
	for _, goal := range []CompressionGoal{
		CompressionGoalOff,
		CompressionGoalReadLatency,
		CompressionGoalWriteSpeed,
	} {
		intent := compresspolicyIntentFromOptions(
			compresspolicy.TierGen1WarmRewrite, goal, DurabilityDurable,
			ValueLogCompressionAuto, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
		)
		if allowRewriteDictForIntent(intent) || allowValueRewriteDictForIntent(intent) {
			t.Fatalf("goal=%s expected rewrite dicts suppressed", goal)
		}
	}
}

func scanSegmentFrameStats(t *testing.T, segPath string) (frames int, maxK int, minlzFrames int, zstdFrames int, dictFrames int, compressedFrames int) {
	t.Helper()
	const recordFlagGrouped byte = 1 << 0
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	off := 0
	for off+valuelog.HeaderSize <= len(data) {
		valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
		end := off + valuelog.HeaderSize + valLen
		if valLen <= 0 || end > len(data) {
			break
		}
		if data[off+5]&recordFlagGrouped != 0 {
			hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
			if decErr != nil {
				t.Fatalf("DecodeFrame(%s@%d): %v", segPath, off, decErr)
			}
			frames++
			if int(hdr.K) > maxK {
				maxK = int(hdr.K)
			}
			if hdr.DictID != 0 {
				dictFrames++
			}
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
				compressedFrames++
				switch valuelog.BlockCodec(hdr.Reserved) {
				case valuelog.BlockCodecMinLZ:
					minlzFrames++
				case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
					zstdFrames++
				}
			}
		} else {
			frames++
			if maxK < 1 {
				maxK = 1
			}
		}
		off = end
	}
	return frames, maxK, minlzFrames, zstdFrames, dictFrames, compressedFrames
}

func TestStandaloneLeafPageLog_ReadLatencySplitsBatchesAtMaxK(t *testing.T) {
	dir := t.TempDir()
	log, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		CompressionGoal: CompressionGoalReadLatency,
		Compression:     ValueLogCompressionBlock,
		BlockCodec:      ValueLogBlockZSTD,
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	pages := make([][]byte, 20)
	for i := range pages {
		pages[i] = bytes.Repeat([]byte(fmt.Sprintf("leaf-page-%02d-repetitive-payload-", i)), page.PageSize/32)[:page.PageSize]
	}
	batchLog, ok := log.(interface {
		AppendLeafPages([][]byte) ([]page.LeafLogPtr, error)
	})
	if !ok {
		_ = log.Close()
		t.Fatalf("standalone leaf log does not implement AppendLeafPages")
	}
	if _, err := batchLog.AppendLeafPages(pages); err != nil {
		_ = log.Close()
		t.Fatalf("AppendLeafPages: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	leafDir := LeafLogDirPath(dir)
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", leafDir, err)
	}
	totalFrames := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		frames, maxK, minlzFrames, zstdFrames, dictFrames, _ := scanSegmentFrameStats(t, filepath.Join(leafDir, e.Name()))
		totalFrames += frames
		if maxK > 8 {
			t.Fatalf("leaf segment %s maxK=%d exceeded GoalReadLatency limit 8", e.Name(), maxK)
		}
		if minlzFrames == 0 || zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("leaf segment %s expected MinLZ-only frames, got minlz=%d zstd=%d dict=%d",
				e.Name(), minlzFrames, zstdFrames, dictFrames)
		}
	}
	if totalFrames < 3 {
		t.Fatalf("expected 20 pages to split into >=3 frames (K<=8), got %d frames", totalFrames)
	}
}

func TestValueLogRewriteOffline_HonorsReadLatencyAndOff(t *testing.T) {
	dir := t.TempDir()
	baseOpts := Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
			PointerThreshold: 64,
		},
	}
	d, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Write a grouped K=16 ZSTD value-log segment directly and point keys at it.
	segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		_ = d.Close()
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		_ = d.Close()
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
	const count = 16
	recs := make([]valuelog.Record, count)
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		keys[i] = []byte(fmt.Sprintf("offline-k-%04d", i))
		vals[i] = bytes.Repeat([]byte(fmt.Sprintf(`{"id":%d,"payload":"offline_rewrite_zstd_source_payload_"}`, i)), 32)
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		_ = w.Close()
		_ = d.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("Close writer: %v", err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		_ = d.Close()
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	for i := 0; i < count; i++ {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 1. Offline rewrite with CompressionGoalReadLatency must convert grouped
	// K=16 ZSTD -> fast non-ZSTD block codec (MinLZ/LZ4/Snappy) with K<=8 and zero dicts.
	readLatOpts := baseOpts
	readLatOpts.ValueLog.CompressionGoal = CompressionGoalReadLatency
	if _, err := ValueLogRewriteOffline(readLatOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(read_latency): %v", err)
	}
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(read_latency): %v", err)
	}
	sawFastBlock := false
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, maxK, _, zstdFrames, dictFrames, compressedFrames := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		if maxK > 8 {
			t.Fatalf("offline read_latency segment %s maxK=%d > 8", e.Name(), maxK)
		}
		if zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("offline read_latency segment %s had zstd=%d dict=%d, want 0", e.Name(), zstdFrames, dictFrames)
		}
		if compressedFrames > 0 {
			sawFastBlock = true
		}
	}
	if !sawFastBlock {
		t.Fatalf("offline read_latency rewrite produced no fast non-ZSTD block frames")
	}

	// 2. Offline rewrite with CompressionGoalOff must emit uncompressed records.
	offOpts := baseOpts
	offOpts.ValueLog.CompressionGoal = CompressionGoalOff
	if _, err := ValueLogRewriteOffline(offOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(off): %v", err)
	}
	entries, err = os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(off): %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, _, minlzFrames, zstdFrames, dictFrames, compressedFrames := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		if compressedFrames != 0 || minlzFrames != 0 || zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("offline off segment %s had compressed=%d minlz=%d zstd=%d dict=%d, want all 0",
				e.Name(), compressedFrames, minlzFrames, zstdFrames, dictFrames)
		}
	}

	// Verify every key still reads back byte-identical.
	verifyDB, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open(verify): %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	for i := 0; i < count; i++ {
		got, err := verifyDB.Get(keys[i])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("Get(%d): payload mismatch len=%d want=%d", i, len(got), len(vals[i]))
		}
	}
}

func scanSegmentFrameMaxRawBytes(t *testing.T, segPath string) (frames int, maxK int, maxRawBytes int, fastBlockFrames int, zstdFrames int, dictFrames int) {
	t.Helper()
	const recordFlagGrouped byte = 1 << 0
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	off := 0
	for off+valuelog.HeaderSize <= len(data) {
		valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
		end := off + valuelog.HeaderSize + valLen
		if valLen <= 0 || end > len(data) {
			break
		}
		if data[off+5]&recordFlagGrouped != 0 {
			hdr, _, offsets, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
			if decErr != nil {
				t.Fatalf("DecodeFrame(%s@%d): %v", segPath, off, decErr)
			}
			frames++
			if int(hdr.K) > maxK {
				maxK = int(hdr.K)
			}
			if len(offsets) > 0 {
				rawBytes := int(offsets[len(offsets)-1])
				if rawBytes > maxRawBytes {
					maxRawBytes = rawBytes
				}
			}
			if hdr.DictID != 0 {
				dictFrames++
			}
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
				switch valuelog.BlockCodec(hdr.Reserved) {
				case valuelog.BlockCodecMinLZ, valuelog.BlockCodecLZ4, valuelog.BlockCodecSnappy:
					fastBlockFrames++
				case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
					zstdFrames++
				}
			}
		} else {
			frames++
			if maxK < 1 {
				maxK = 1
			}
			if valLen > maxRawBytes {
				maxRawBytes = valLen
			}
		}
		off = end
	}
	return frames, maxK, maxRawBytes, fastBlockFrames, zstdFrames, dictFrames
}

func TestValueLogRewriteOffline_RecompressesGroupedUncompressedUnderExplicitGoal(t *testing.T) {
	dir := t.TempDir()
	baseOpts := Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionOff,
			PointerThreshold: 64,
		},
	}
	d, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Write a grouped K=8 uncompressed compressible value-log segment directly
	// (modeling a store written under CompressionGoalOff).
	segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		_ = d.Close()
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		_ = d.Close()
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecNone, false)
	const count = 8
	recs := make([]valuelog.Record, count)
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		keys[i] = []byte(fmt.Sprintf("uncomp-k-%04d", i))
		var sb strings.Builder
		sb.Grow(2048)
		for j := 0; j < 24; j++ {
			fmt.Fprintf(&sb, `{"id":%d,"seq":%d,"region":"us-west-%d","status":"active","payload":"uncompressed_grouped_source_%03d_%03d","latency_ms":%d}`+"\n",
				i, j, (i+j)%7, (i*17+j*13)%97, (i*31+j*7)%89, 100+((i*19+j*23)%400))
		}
		vals[i] = []byte(sb.String())
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		_ = w.Close()
		_ = d.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("Close writer: %v", err)
	}
	if _, _, _, _, _, compressedBefore := scanSegmentFrameStats(t, segPath); compressedBefore != 0 {
		_ = d.Close()
		t.Fatalf("source segment expected 0 compressed frames, got %d", compressedBefore)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		_ = d.Close()
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	for i := 0; i < count; i++ {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Offline rewrite under explicit CompressionGoalStorageDense must recompress
	// grouped uncompressed compressible frames into ZSTD.
	denseOpts := baseOpts
	denseOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
	if _, err := ValueLogRewriteOffline(denseOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(storage_dense): %v", err)
	}
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(storage_dense): %v", err)
	}
	zstdTotal := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, _, _, zstdFrames, _, _ := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		zstdTotal += zstdFrames
	}
	if zstdTotal == 0 {
		t.Fatalf("ValueLogRewriteOffline(storage_dense) produced 0 ZSTD frames from grouped uncompressed source")
	}

	verifyDB, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open(verify): %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	for i := 0; i < count; i++ {
		got, err := verifyDB.Get(keys[i])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("Get(%d): payload mismatch len=%d want=%d", i, len(got), len(vals[i]))
		}
	}
}

func TestLeafBatchRawCap_EnforcedOnDirectAndParallelLeafPack(t *testing.T) {
	const targetCap = 16 << 10

	t.Run("direct_append_leaf_pages_16k_cap", func(t *testing.T) {
		dir := t.TempDir()
		leafDir := LeafLogDirPath(dir)
		if err := os.MkdirAll(leafDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", leafDir, err)
		}
		w := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		w.ConfigureLeafLog(leafDir, rewriteLeafLogLaneID, 1)
		w.blockCompression = true
		w.blockCodec = valuelog.BlockCodecMinLZ
		w.leafBlockCodec = valuelog.BlockCodecMinLZ
		w.blockBatchMaxKLimit = 8
		w.blockBatchMaxRawCap = targetCap

		// Use full 4 KiB pages that stay 4 KiB (not compact-leaf-shrunk) so 8 pages
		// = 32 KiB > 16 KiB and must partition into K=4, 16 KiB frames.
		pages := make([][]byte, 20)
		for i := range pages {
			pages[i] = bytes.Repeat([]byte(fmt.Sprintf("full-leaf-page-%02d-raw-cap-check-", i)), page.PageSize/32)[:page.PageSize]
		}
		if _, err := w.AppendLeafPages(pages); err != nil {
			_ = w.Close()
			t.Fatalf("AppendLeafPages: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		entries, err := os.ReadDir(leafDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", leafDir, err)
		}
		totalFrames := 0
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			frames, maxK, maxRawBytes, fastBlockFrames, zstdFrames, dictFrames := scanSegmentFrameMaxRawBytes(t, filepath.Join(leafDir, e.Name()))
			totalFrames += frames
			if maxK > 4 {
				t.Fatalf("segment %s maxK=%d want <=4 for 4KiB leaves under 16KiB cap", e.Name(), maxK)
			}
			if maxRawBytes > targetCap {
				t.Fatalf("segment %s maxRawBytes=%d exceeded 16KiB cap %d", e.Name(), maxRawBytes, targetCap)
			}
			if fastBlockFrames == 0 || zstdFrames != 0 || dictFrames != 0 {
				t.Fatalf("segment %s expected fast non-ZSTD block-only frames (minlz/lz4/snappy), got fast=%d zstd=%d dict=%d",
					e.Name(), fastBlockFrames, zstdFrames, dictFrames)
			}
		}
		if totalFrames < 5 {
			t.Fatalf("expected 20 x 4KiB pages under 16KiB cap to emit >=5 frames, got %d", totalFrames)
		}
		if w.lastLeafAppendFrames != totalFrames || w.lastLeafAppendMaxK != 4 {
			t.Fatalf("writer lastLeafAppend=(frames=%d,maxK=%d) want (frames=%d,maxK=4)",
				w.lastLeafAppendFrames, w.lastLeafAppendMaxK, totalFrames)
		}
	})

	t.Run("serial_leaf_generation_pack_stats_match_on_disk", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			IndexOuterLeavesInValueLog: true,
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalReadLatency,
				Compression:     ValueLogCompressionBlock,
				BlockCodec:      ValueLogBlockZSTD,
			},
		}
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		d.SetLeafPageLog(leafLog)
		defer func() {
			closeNoErr(t, leafLog)
			closeNoErr(t, d)
		}()

		// Write a modest batch (<=8 live outer leaves in gen1) so numFrames==1
		// exercises the serial appendLeafPagesWithDictControl path.
		writeLeafGenerationKeys(t, d, "rl-serial", 240, 'a')
		_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID1 := page.ValueLogSegmentID(fileID1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf: %v", err)
		}
		writeLeafGenerationKeyRange(t, d, "rl-serial", 0, 40, 'b')
		writeLeafGenerationKeys(t, d, "rl-serial-live", 16, 'z')

		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
		verify := packRefusalWitness(t, d)
		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1.GenerationID},
			Force:         true,
			Sync:          true,
		})
		if verify != nil {
			verifyDirectPackRefusal(t, d, verify, stats, err)
			return
		}
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if len(stats.CreatedFileIDs) == 0 {
			t.Fatalf("CreatedFileIDs empty, stats=%+v", stats)
		}
		totalFrames := 0
		overallMaxK := 0
		for _, rawID := range stats.CreatedFileIDs {
			segPath := leafLogSegmentPath(t, dir, rawID)
			frames, maxK, maxRawBytes, fastBlockFrames, zstdFrames, dictFrames := scanSegmentFrameMaxRawBytes(t, segPath)
			totalFrames += frames
			if maxK > overallMaxK {
				overallMaxK = maxK
			}
			if maxK > 8 {
				t.Fatalf("serial packed leaf segment %s maxK=%d > 8", segPath, maxK)
			}
			if maxRawBytes > targetCap {
				t.Fatalf("serial packed leaf segment %s maxRawBytes=%d > %d", segPath, maxRawBytes, targetCap)
			}
			if fastBlockFrames == 0 || zstdFrames != 0 || dictFrames != 0 {
				t.Fatalf("serial packed leaf segment %s expected fast non-ZSTD block-only frames (minlz/lz4/snappy), got fast=%d zstd=%d dict=%d",
					segPath, fastBlockFrames, zstdFrames, dictFrames)
			}
		}
		if stats.LeafFramesWritten != totalFrames {
			t.Fatalf("serial LeafFramesWritten=%d != on-disk frames=%d", stats.LeafFramesWritten, totalFrames)
		}
		if stats.MaxLeafFrameK != overallMaxK {
			t.Fatalf("serial MaxLeafFrameK=%d != on-disk maxK=%d", stats.MaxLeafFrameK, overallMaxK)
		}
	})

	t.Run("parallel_leaf_generation_pack_16k_cap", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			IndexOuterLeavesInValueLog: true,
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalReadLatency,
				Compression:     ValueLogCompressionBlock,
				BlockCodec:      ValueLogBlockZSTD,
			},
		}
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		d.SetLeafPageLog(leafLog)
		defer func() {
			closeNoErr(t, leafLog)
			closeNoErr(t, d)
		}()

		// Write enough entries to produce >16 outer leaf pages so LeafGenerationPack
		// exercises parallel leaf prepacking (prepackLeafRefsParallel).
		writeLeafGenerationKeys(t, d, "rl-rawcap", 4096, 'a')
		_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
		rawFileID1 := page.ValueLogSegmentID(fileID1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf: %v", err)
		}
		writeLeafGenerationKeyRange(t, d, "rl-rawcap", 0, 2048, 'b')
		writeLeafGenerationKeys(t, d, "rl-rawcap-live", 32, 'z')

		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
		verify := packRefusalWitness(t, d)
		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1.GenerationID},
			Force:         true,
			Sync:          true,
		})
		if verify != nil {
			verifyDirectPackRefusal(t, d, verify, stats, err)
			return
		}
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if len(stats.CreatedFileIDs) == 0 {
			t.Fatalf("CreatedFileIDs empty, stats=%+v", stats)
		}
		if stats.MaxLeafFrameK > 8 {
			t.Fatalf("MaxLeafFrameK=%d exceeded ReadLatency limit 8", stats.MaxLeafFrameK)
		}
		totalFrames := 0
		overallMaxK := 0
		for _, rawID := range stats.CreatedFileIDs {
			segPath := leafLogSegmentPath(t, dir, rawID)
			frames, maxK, maxRawBytes, fastBlockFrames, zstdFrames, dictFrames := scanSegmentFrameMaxRawBytes(t, segPath)
			totalFrames += frames
			if maxK > overallMaxK {
				overallMaxK = maxK
			}
			if maxK > 8 {
				t.Fatalf("packed leaf segment %s maxK=%d > 8", segPath, maxK)
			}
			if maxRawBytes > targetCap {
				t.Fatalf("packed leaf segment %s maxRawBytes=%d exceeded ReadLatency 16KiB cap %d", segPath, maxRawBytes, targetCap)
			}
			if fastBlockFrames == 0 || zstdFrames != 0 || dictFrames != 0 {
				t.Fatalf("packed leaf segment %s expected fast non-ZSTD block-only frames (minlz/lz4/snappy), got fast=%d zstd=%d dict=%d",
					segPath, fastBlockFrames, zstdFrames, dictFrames)
			}
		}
		if totalFrames == 0 {
			t.Fatalf("expected packed leaf frames > 0")
		}
		if stats.LeafFramesWritten != totalFrames {
			t.Fatalf("parallel LeafFramesWritten=%d != on-disk frames=%d", stats.LeafFramesWritten, totalFrames)
		}
		if stats.MaxLeafFrameK != overallMaxK {
			t.Fatalf("parallel MaxLeafFrameK=%d != on-disk maxK=%d", stats.MaxLeafFrameK, overallMaxK)
		}
		expectLeafGenerationValue(t, d, leafGenerationKey("rl-rawcap", 0), 'b')
		expectLeafGenerationValue(t, d, leafGenerationKey("rl-rawcap", 2048), 'a')
		expectLeafGenerationValue(t, d, leafGenerationKey("rl-rawcap-live", 0), 'z')
	})
}

func TestValueLogRewriteOffline_LegacyAutoOffPreservesCompressedSource(t *testing.T) {
	dir := t.TempDir()
	baseOpts := Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
			PointerThreshold: 64,
		},
	}
	d, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		_ = d.Close()
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		_ = d.Close()
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
	const count = 8
	recs := make([]valuelog.Record, count)
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		keys[i] = []byte(fmt.Sprintf("legacy-auto-off-k-%04d", i))
		vals[i] = bytes.Repeat([]byte(fmt.Sprintf(`{"id":%d,"payload":"legacy_auto_off_zstd_verbatim_preserve_"}`, i)), 32)
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		_ = w.Close()
		_ = d.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("Close writer: %v", err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		_ = d.Close()
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	for i := 0; i < count; i++ {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 1. Explicit GoalAuto + ValueLogCompressionOff overrides persisted
	// Block+ZSTD in format.json under #652/#657 precedence (previously
	// applyFormatConfigForMaintenance called cfg.ApplyToOptions and silently
	// overwrote CompressionOff back to Block+ZSTD), decompressing frames to
	// raw without mutating format.json.
	legacyOffOpts := baseOpts
	legacyOffOpts.ValueLog.CompressionGoal = CompressionGoalAuto
	legacyOffOpts.ValueLog.Compression = ValueLogCompressionOff
	if _, err := ValueLogRewriteOffline(legacyOffOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(GoalAuto+Off): %v", err)
	}
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(GoalAuto+Off): %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, _, minlzFrames, zstdFrames, dictFrames, compressedFrames := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		if compressedFrames != 0 || minlzFrames != 0 || zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("GoalAuto+ValueLogCompressionOff segment %s had compressed=%d minlz=%d zstd=%d dict=%d, want all 0",
				e.Name(), compressedFrames, minlzFrames, zstdFrames, dictFrames)
		}
	}
	if cfg, ok, err := LoadFormatConfig(dir); err != nil || !ok || cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "zstd" {
		t.Fatalf("GoalAuto+ValueLogCompressionOff unexpectedly mutated format.json: ok=%v err=%v cfg=%+v", ok, err, cfg)
	}

	// 2. Explicit CompressionGoalOff decompresses compressed frames to raw.
	explicitOffOpts := baseOpts
	explicitOffOpts.ValueLog.CompressionGoal = CompressionGoalOff
	if _, err := ValueLogRewriteOffline(explicitOffOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(GoalOff): %v", err)
	}
	entries, err = os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(GoalOff): %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, _, minlzFrames, zstdFrames, dictFrames, compressedFrames := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		if compressedFrames != 0 || minlzFrames != 0 || zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("explicit CompressionGoalOff segment %s had compressed=%d minlz=%d zstd=%d dict=%d, want all 0",
				e.Name(), compressedFrames, minlzFrames, zstdFrames, dictFrames)
		}
	}

	verifyDB, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open(verify): %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	for i := 0; i < count; i++ {
		got, err := verifyDB.Get(keys[i])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("Get(%d): payload mismatch len=%d want=%d", i, len(got), len(vals[i]))
		}
	}
}

func TestCompactStorageVsWarmRewrite_TierColdCompactZSTDLevel(t *testing.T) {
	if got := effectiveRewriteTier(0); got != compresspolicy.TierGen1WarmRewrite {
		t.Fatalf("effectiveRewriteTier(0)=%v want TierGen1WarmRewrite", got)
	}
	if got := effectiveRewriteTier(compresspolicy.TierColdCompact); got != compresspolicy.TierColdCompact {
		t.Fatalf("effectiveRewriteTier(TierColdCompact)=%v want TierColdCompact", got)
	}

	cases := []struct {
		name      string
		goal      CompressionGoal
		wantWarm  zstd.EncoderLevel
		wantCold  zstd.EncoderLevel
		wantCodec valuelog.BlockCodec
	}{
		{
			name:      "storage_dense",
			goal:      CompressionGoalStorageDense,
			wantWarm:  zstd.SpeedDefault,
			wantCold:  zstd.SpeedBetterCompression,
			wantCodec: valuelog.BlockCodecZSTD,
		},
		{
			name:      "balanced",
			goal:      CompressionGoalBalanced,
			wantWarm:  zstd.SpeedDefault,
			wantCold:  zstd.SpeedBetterCompression,
			wantCodec: valuelog.BlockCodecZSTD,
		},
		{
			name:      "legacy_goal_auto",
			goal:      CompressionGoalAuto,
			wantWarm:  zstd.SpeedFastest,
			wantCold:  zstd.SpeedFastest,
			wantCodec: valuelog.BlockCodecZSTD,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &DB{
				indexOuterLeavesInValueLog: true,
				valueLogCompressionGoal:    tc.goal,
				valueLogCompression:        ValueLogCompressionBlock,
				valueLogBlockCodec:         ValueLogBlockZSTD,
				valueLogAutoPolicy:         ValueLogAutoBalanced,
			}

			var warmOpts ValueLogRewriteOnlineOptions
			warmTier := effectiveRewriteTier(warmOpts.compressionTier)
			warmDec := compresspolicy.Resolve(d.compressPolicyIntent(warmTier), compresspolicy.StreamObservation{})
			if got := zstdEncoderLevelFromPolicy(warmDec.ZSTDLevel); got != tc.wantWarm {
				t.Fatalf("warm rewrite ZSTD level=%v want %v", got, tc.wantWarm)
			}
			if warmDec.Codec != tc.wantCodec {
				t.Fatalf("warm rewrite codec=%v want %v", warmDec.Codec, tc.wantCodec)
			}

			compactOpts := ValueLogRewriteOnlineOptions{compressionTier: compresspolicy.TierColdCompact}
			coldTier := effectiveRewriteTier(compactOpts.compressionTier)
			coldDec := compresspolicy.Resolve(d.compressPolicyIntent(coldTier), compresspolicy.StreamObservation{})
			if got := zstdEncoderLevelFromPolicy(coldDec.ZSTDLevel); got != tc.wantCold {
				t.Fatalf("cold CompactStorage rewrite ZSTD level=%v want %v", got, tc.wantCold)
			}
			if coldDec.Codec != tc.wantCodec {
				t.Fatalf("cold CompactStorage rewrite codec=%v want %v", coldDec.Codec, tc.wantCodec)
			}

			var warmPackOpts LeafGenerationPackOptions
			warmPackDec := compresspolicy.Resolve(d.compressPolicyIntent(effectiveRewriteTier(warmPackOpts.compressionTier)), compresspolicy.StreamObservation{})
			if got := zstdEncoderLevelFromPolicy(warmPackDec.ZSTDLevel); got != tc.wantWarm {
				t.Fatalf("warm leaf pack ZSTD level=%v want %v", got, tc.wantWarm)
			}

			coldPackOpts := LeafGenerationPackOptions{compressionTier: compresspolicy.TierColdCompact}
			coldPackDec := compresspolicy.Resolve(d.compressPolicyIntent(effectiveRewriteTier(coldPackOpts.compressionTier)), compresspolicy.StreamObservation{})
			if got := zstdEncoderLevelFromPolicy(coldPackDec.ZSTDLevel); got != tc.wantCold {
				t.Fatalf("cold CompactStorage leaf pack ZSTD level=%v want %v", got, tc.wantCold)
			}
		})
	}

	t.Run("write_speed_generational_off_warm_minlz_vs_cold_zstd", func(t *testing.T) {
		d := &DB{
			indexOuterLeavesInValueLog: true,
			valueLogCompressionGoal:    CompressionGoalWriteSpeed,
			valueLogCompression:        ValueLogCompressionBlock,
			valueLogBlockCodec:         ValueLogBlockZSTD,
			valueLogAutoPolicy:         ValueLogAutoBalanced,
			valueLogGenerationPolicy:   ValueLogGenerationOff,
		}
		if got := d.valueLogBlockCodecForTier(compresspolicy.TierGen1WarmRewrite); got != valuelog.BlockCodecMinLZ {
			t.Fatalf("GoalWriteSpeed+GenOff warm block codec=%v want MinLZ", got)
		}
		if got := d.valueLogBlockCodecForTier(compresspolicy.TierColdCompact); got != valuelog.BlockCodecZSTD {
			t.Fatalf("GoalWriteSpeed+GenOff cold block codec=%v want ZSTD", got)
		}

		// End-to-end ValueLogRewriteOffline under GoalWriteSpeed + GenerationOff
		// uses TierColdCompact and must upgrade MinLZ source frames to ZSTD.
		dir := t.TempDir()
		baseOpts := Options{
			Dir:        dir,
			Durability: DurabilityWALOffRelaxed,
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalWriteSpeed,
				Compression:     ValueLogCompressionBlock,
				BlockCodec:      ValueLogBlockZSTD,
				Generational: ValueLogGenerationConfig{
					Policy: ValueLogGenerationOff,
				},
				PointerThreshold: 64,
			},
		}
		srcDB, err := Open(baseOpts)
		if err != nil {
			t.Fatalf("Open(src): %v", err)
		}
		segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			_ = srcDB.Close()
			t.Fatalf("EncodeFileID: %v", err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			_ = srcDB.Close()
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
		const count = 8
		recs := make([]valuelog.Record, count)
		keys := make([][]byte, count)
		vals := make([][]byte, count)
		words := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet", "kilo", "lima"}
		for i := 0; i < count; i++ {
			keys[i] = []byte(fmt.Sprintf("ws-genoff-k-%04d", i))
			var sb strings.Builder
			sb.WriteString(fmt.Sprintf(`{"id":%d,"kind":"write_speed_genoff_cold_zstd","events":[`, i))
			for j := 0; j < 40; j++ {
				if j > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(fmt.Sprintf(`{"n":%d,"w":"%s-%s","v":%d}`, i*40+j, words[(i+j*3)%len(words)], words[(i*5+j)%len(words)], (i*97+j*31)%997))
			}
			sb.WriteString(`]}`)
			vals[i] = []byte(sb.String())
			recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
		}
		ptrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			_ = w.Close()
			_ = srcDB.Close()
			t.Fatalf("AppendFrame: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = srcDB.Close()
			t.Fatalf("Close writer: %v", err)
		}
		if err := srcDB.valueLogManager.Refresh(); err != nil {
			_ = srcDB.Close()
			t.Fatalf("Refresh: %v", err)
		}
		b := srcDB.NewBatch()
		pb := b.(interface {
			SetPointer(key []byte, ptr page.ValuePtr) error
		})
		for i := 0; i < count; i++ {
			if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
				_ = b.Close()
				_ = srcDB.Close()
				t.Fatalf("SetPointer(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = srcDB.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()
		if err := srcDB.Close(); err != nil {
			t.Fatalf("Close(src): %v", err)
		}

		if _, err := ValueLogRewriteOffline(baseOpts); err != nil {
			t.Fatalf("ValueLogRewriteOffline(GoalWriteSpeed+GenOff): %v", err)
		}
		entries, err := os.ReadDir(ValueLogDirPath(dir))
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		zstdTotal := 0
		minlzTotal := 0
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			_, _, minlzFrames, zstdFrames, _, _ := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
			minlzTotal += minlzFrames
			zstdTotal += zstdFrames
		}
		if zstdTotal == 0 || minlzTotal != 0 {
			t.Fatalf("ValueLogRewriteOffline(GoalWriteSpeed+GenOff) expected ZSTD-only frames, got zstd=%d minlz=%d", zstdTotal, minlzTotal)
		}

		verifyDB, err := Open(baseOpts)
		if err != nil {
			t.Fatalf("Open(verify): %v", err)
		}
		defer func() { _ = verifyDB.Close() }()
		for i := 0; i < count; i++ {
			got, err := verifyDB.Get(keys[i])
			if err != nil {
				t.Fatalf("Get(%d): %v", i, err)
			}
			if !bytes.Equal(got, vals[i]) {
				t.Fatalf("Get(%d): payload mismatch len=%d want=%d", i, len(got), len(vals[i]))
			}
		}
	})
}

func TestOpenReadOnly_PreservesCompressionGoalPolicyParity(t *testing.T) {
	dir := t.TempDir()
	rwOpts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		ValueLog: ValueLogOptions{
			CompressionGoal:    CompressionGoalReadLatency,
			Compression:        ValueLogCompressionBlock,
			BlockCodec:         ValueLogBlockZSTD,
			AllowOuterLeafZSTD: true,
			Generational: ValueLogGenerationConfig{
				Policy: ValueLogGenerationOff,
			},
		},
	}
	rwDB, err := Open(rwOpts)
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}
	if rwDB.valueLogRewriteTargetCodecIsZSTD() {
		_ = rwDB.Close()
		t.Fatalf("writable DB with CompressionGoalReadLatency reported valueLogRewriteTargetCodecIsZSTD=true")
	}
	if rwDB.leafGenerationPackTargetCodecIsZSTD() {
		_ = rwDB.Close()
		t.Fatalf("writable DB with CompressionGoalReadLatency reported leafGenerationPackTargetCodecIsZSTD=true")
	}
	if err := rwDB.Close(); err != nil {
		t.Fatalf("Close(rw): %v", err)
	}

	roOpts := rwOpts
	roOpts.ReadOnly = true

	checkReadOnlyDB := func(label string, roDB *DB) {
		t.Helper()
		if roDB.valueLogCompressionGoal != CompressionGoalReadLatency {
			t.Fatalf("%s: valueLogCompressionGoal=%v want %v", label, roDB.valueLogCompressionGoal, CompressionGoalReadLatency)
		}
		if roDB.valueLogGenerationPolicy != ValueLogGenerationOff {
			t.Fatalf("%s: valueLogGenerationPolicy=%v want %v", label, roDB.valueLogGenerationPolicy, ValueLogGenerationOff)
		}
		if !roDB.allowOuterLeafZSTD {
			t.Fatalf("%s: allowOuterLeafZSTD=false want true", label)
		}
		if roDB.valueLogRewriteTargetCodecIsZSTD() {
			t.Fatalf("%s: valueLogRewriteTargetCodecIsZSTD=true want false under CompressionGoalReadLatency", label)
		}
		if roDB.leafGenerationPackTargetCodecIsZSTD() {
			t.Fatalf("%s: leafGenerationPackTargetCodecIsZSTD=true want false under CompressionGoalReadLatency", label)
		}
	}

	roDB, err := Open(roOpts)
	if err != nil {
		t.Fatalf("Open(ro): %v", err)
	}
	checkReadOnlyDB("Open(ReadOnly=true)", roDB)
	if err := roDB.Close(); err != nil {
		t.Fatalf("Close(ro): %v", err)
	}

	roNoLockDB, err := openReadOnlyNoLock(roOpts)
	if err != nil {
		t.Fatalf("openReadOnlyNoLock: %v", err)
	}
	checkReadOnlyDB("openReadOnlyNoLock", roNoLockDB)
	if err := roNoLockDB.Close(); err != nil {
		t.Fatalf("Close(roNoLock): %v", err)
	}
}
