package db

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestOnlineRewriteCounters_KeepCurrentAndHeterogeneousWinners(t *testing.T) {
	t.Run("keep_current_reports_retained_minlz_under_storage_dense", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		promo := compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionKeepCurrent,
			TargetCodec: valuelog.BlockCodecMinLZ,
		}
		skip, winnerEnabled, winnerCodec, winnerLevel := onlineRewriteDecisionSkipAndWinner(
			dec,
			map[uint32]compresspolicy.PromotionDecision{1: promo},
			promo,
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		counters := buildOnlineRewriteCounters(intent, dec, promo, true, winnerEnabled, winnerCodec, winnerLevel, skip)
		if counters.EffectiveIntent != "value_vlog:net_bytes_cold" {
			t.Fatalf("EffectiveIntent=%q want value_vlog:net_bytes_cold", counters.EffectiveIntent)
		}
		if counters.WinnerCodec != "minlz" {
			t.Fatalf("WinnerCodec=%q want minlz for retained MinLZ incumbent under StorageDense", counters.WinnerCodec)
		}
		if counters.SkipReason != "none" {
			t.Fatalf("SkipReason=%q want none", counters.SkipReason)
		}
	})

	t.Run("heterogeneous_detected_for_matching_upgrade_action_with_different_codecs", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		byFile := map[uint32]compresspolicy.PromotionDecision{
			1: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
			2: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTDByteSplit4,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
		}
		skip, winnerEnabled, winnerCodec, winnerLevel := onlineRewriteDecisionSkipAndWinner(
			dec,
			byFile,
			byFile[1],
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		counters := buildOnlineRewriteCounters(intent, dec, byFile[1], true, winnerEnabled, winnerCodec, winnerLevel, skip)
		if counters.SkipReason != "heterogeneous_sources" {
			t.Fatalf("SkipReason=%q want heterogeneous_sources for ZSTD vs ZSTDByteSplit4 upgrades", counters.SkipReason)
		}
	})

	t.Run("heterogeneous_detected_for_matching_upgrade_action_with_different_zstd_levels", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		byFile := map[uint32]compresspolicy.PromotionDecision{
			1: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelDefault,
			},
			2: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
		}
		skip, _, _, _ := onlineRewriteDecisionSkipAndWinner(
			dec,
			byFile,
			byFile[1],
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		if skip != "heterogeneous_sources" {
			t.Fatalf("skip=%q want heterogeneous_sources for different ZSTD levels", skip)
		}
	})

	t.Run("aggregate_homogeneous_keep_current_preserves_retained_codec", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		kept := compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionKeepCurrent,
			SkipReason:      compresspolicy.PromotionSkipAlreadyOptimal,
			TargetCodec:     valuelog.BlockCodecZSTDByteSplit4,
			TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
		}
		agg, ok := aggregatePromotionDecisions([]compresspolicy.PromotionDecision{kept, kept}, intent)
		if !ok {
			t.Fatal("expected aggregated decision")
		}
		if agg.Action != compresspolicy.PromotionKeepCurrent || agg.TargetCodec != valuelog.BlockCodecZSTDByteSplit4 || agg.TargetZSTDLevel != compresspolicy.ZSTDLevelBetter {
			t.Fatalf("aggregatePromotionDecisions synthesized wrong winner: %+v", agg)
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		skip, winnerEnabled, winnerCodec, winnerLevel := onlineRewriteDecisionSkipAndWinner(
			dec,
			map[uint32]compresspolicy.PromotionDecision{1: kept, 2: kept},
			agg,
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		counters := buildOnlineRewriteCounters(intent, dec, agg, true, winnerEnabled, winnerCodec, winnerLevel, skip)
		if counters.WinnerCodec != "zstd_bytesplit4" {
			t.Fatalf("WinnerCodec=%q want zstd_bytesplit4", counters.WinnerCodec)
		}
	})
}

func TestOnlineRewrite_ExplicitBlockPinStillHoldoutChecksDict(t *testing.T) {
	dir := t.TempDir()
	const badDictID = uint64(777)
	// Build a ZSTD dictionary on unrelated binary/symbol tokens so it hurts or
	// fails to beat no-dict ZSTD on repeated JSON payloads.
	badA := bytes.Repeat([]byte("QQQ_UNRELATED_DICT_ALPHA_11111111_"), 64)
	badB := bytes.Repeat([]byte("ZZZ_UNRELATED_DICT_BRAVO_22222222_"), 64)
	badC := bytes.Repeat([]byte("XXX_UNRELATED_DICT_CHARLIE_33333333_"), 64)
	dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       uint32(badDictID),
		Contents: [][]byte{badA, badB, badC},
		History:  append([]byte(nil), badA...),
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil {
		t.Fatalf("BuildDict: %v", err)
	}

	opts := Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
			CompressionGoal:  CompressionGoalStorageDense,
			PointerThreshold: 64,
			DictCurrentForClass: func(_ context.Context, class string) (uint64, error) {
				if class == "single_value" {
					return badDictID, nil
				}
				return 0, nil
			},
			DictLookup: func(id uint64) ([]byte, error) {
				if id == badDictID {
					return append([]byte(nil), dictBytes...), nil
				}
				return nil, valuelog.ErrMissingDict
			},
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Write a MinLZ-compressed source segment with repeated JSON payloads.
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(vlogDir, "value-l0-000001.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatal(err)
	}
	w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	const numKeys = 64
	keys := make([][]byte, numKeys)
	recs := make([]valuelog.Record, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("pin-dict-k-%04d", i))
		recs[i] = valuelog.Record{
			RID:   uint64(i + 1),
			Value: bytes.Repeat([]byte(fmt.Sprintf(`{"kind":"ev","bucket":%d,"msg":"repeated_json_payload_for_holdout_"}`, i%4)), 12),
		}
	}
	ptrs := make([]page.ValuePtr, 0, numKeys)
	for s := 0; s < numKeys; s += 8 {
		p, err := w.AppendFrame(0, nil, recs[s:s+8])
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		ptrs = append(ptrs, p...)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer([]byte, page.ValuePtr) error
	})
	for i := range keys {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	_ = b.Close()

	// Verify explicit block pin still runs holdout dict admission and rejects
	// the unsuitable existing dictionary.
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{fileID},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied == 0 {
		t.Fatalf("expected records copied during rewrite, got %+v", stats)
	}
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	scanned := 0
	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".log" {
			continue
		}
		p := filepath.Join(vlogDir, ent.Name())
		if p == segPath {
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", ent.Name(), err)
		}
		off := 0
		for off+valuelog.HeaderSize <= len(data) {
			valLen := int(uint32(data[off+16]) | uint32(data[off+17])<<8 | uint32(data[off+18])<<16 | uint32(data[off+19])<<24)
			end := off + valuelog.HeaderSize + valLen
			if valLen <= 0 || end > len(data) {
				break
			}
			if data[off+5]&1 != 0 {
				hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
				if decErr != nil {
					t.Fatalf("DecodeFrame(%s@%d): %v", ent.Name(), off, decErr)
				}
				scanned++
				if hdr.DictID == badDictID {
					t.Fatalf("explicit block pin installed unsuitable dictID=%d without holdout rejection", badDictID)
				}
			}
			off = end
		}
	}
	if scanned == 0 {
		t.Fatalf("expected at least one rewritten frame scanned in %s", vlogDir)
	}
}

func TestOnlineRewrite_SemanticGoalIgnoresConflictingLegacyBlockPinOnIncompressible(t *testing.T) {
	// Legacy Override.Mode=ModeBlock + HasBlockCodec only applies under GoalAuto.
	autoPin := compresspolicy.Intent{
		Goal: compresspolicy.GoalAuto,
		Override: compresspolicy.ExplicitOverride{
			HasMode:       true,
			Mode:          compresspolicy.ModeBlock,
			HasBlockCodec: true,
			BlockCodec:    valuelog.BlockCodecMinLZ,
		},
	}
	if !intentHasExplicitBlockCodecPin(autoPin) {
		t.Fatal("expected GoalAuto+ModeBlock+MinLZ to be treated as an explicit block codec pin")
	}
	semanticOverride := autoPin
	semanticOverride.Goal = compresspolicy.GoalStorageDense
	if intentHasExplicitBlockCodecPin(semanticOverride) {
		t.Fatal("expected GoalStorageDense+ModeBlock+MinLZ not to bypass promotion probing")
	}

	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockMinLZ,
			CompressionGoal:  CompressionGoalStorageDense,
			PointerThreshold: 64,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(vlogDir, "value-l0-000001.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatal(err)
	}
	w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	rng := rand.New(rand.NewSource(42))
	const numKeys = 64
	keys := make([][]byte, numKeys)
	recs := make([]valuelog.Record, numKeys)
	for i := 0; i < numKeys; i++ {
		val := make([]byte, 1024)
		_, _ = rng.Read(val)
		keys[i] = []byte(fmt.Sprintf("incomp-k-%04d", i))
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: val}
	}
	ptrs := make([]page.ValuePtr, 0, numKeys)
	for s := 0; s < numKeys; s += 8 {
		p, err := w.AppendFrame(0, nil, recs[s:s+8])
		if err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		ptrs = append(ptrs, p...)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer([]byte, page.ValuePtr) error
	})
	for i := range keys {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	_ = b.Close()

	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{fileID},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied == 0 {
		t.Fatalf("expected records copied during rewrite, got %+v", stats)
	}
	if !stats.CompressionCounters.HoldoffActive {
		t.Fatalf("expected HoldoffActive=true for incompressible source under StorageDense+ModeBlock+MinLZ, got %+v", stats.CompressionCounters)
	}
	if stats.CompressionCounters.WinnerCodec != "raw" {
		t.Fatalf("expected WinnerCodec=raw for incompressible source, got %+v", stats.CompressionCounters)
	}
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	scanned := 0
	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".log" {
			continue
		}
		p := filepath.Join(vlogDir, ent.Name())
		if p == segPath {
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", ent.Name(), err)
		}
		off := 0
		for off+valuelog.HeaderSize <= len(data) {
			valLen := int(uint32(data[off+16]) | uint32(data[off+17])<<8 | uint32(data[off+18])<<16 | uint32(data[off+19])<<24)
			end := off + valuelog.HeaderSize + valLen
			if valLen <= 0 || end > len(data) {
				break
			}
			if data[off+5]&1 != 0 {
				hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
				if decErr != nil {
					t.Fatalf("DecodeFrame(%s@%d): %v", ent.Name(), off, decErr)
				}
				scanned++
				if hdr.Flags&valuelog.FrameFlagCompressed != 0 || hdr.DictID != 0 {
					t.Fatalf("expected incompressible source rewritten raw under StorageDense+ModeBlock+MinLZ, got hdr=%+v", hdr)
				}
			}
			off = end
		}
	}
	if scanned == 0 {
		t.Fatalf("expected at least one rewritten frame scanned in %s", vlogDir)
	}
}

func TestOnlineRewrite_StorageDenseMultiCandidateIgnoresConflictingLegacyBlockPin(t *testing.T) {
	ctx := context.Background()
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	segPath, size := writeTypedSampleSegment(t, t.TempDir(), "value-l0-000001.log", fileID, valuelog.BlockCodecMinLZ, makeVectorVal, 128)
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	plainIntent := compresspolicy.Intent{
		Goal: compresspolicy.GoalStorageDense,
		Tier: compresspolicy.TierColdCompact,
	}
	legacyConflictIntent := plainIntent
	legacyConflictIntent.Override = compresspolicy.ExplicitOverride{
		HasMode:       true,
		Mode:          compresspolicy.ModeBlock,
		HasBlockCodec: true,
		BlockCodec:    valuelog.BlockCodecMinLZ,
	}
	if !isMultiCandidatePromotionIntent(plainIntent) {
		t.Fatal("expected plain cold StorageDense intent to enable multi-candidate promotion")
	}
	if !isMultiCandidatePromotionIntent(legacyConflictIntent) {
		t.Fatal("expected cold StorageDense with conflicting legacy ModeBlock+MinLZ to keep multi-candidate promotion enabled")
	}
	plainDec, plainProbed, _, err := evaluateReaderAtPromotion(ctx, f, size, plainIntent)
	if err != nil || !plainProbed {
		t.Fatalf("evaluateReaderAtPromotion(plain): probed=%t err=%v", plainProbed, err)
	}
	conflictDec, conflictProbed, _, err := evaluateReaderAtPromotion(ctx, f, size, legacyConflictIntent)
	if err != nil || !conflictProbed {
		t.Fatalf("evaluateReaderAtPromotion(legacy conflict): probed=%t err=%v", conflictProbed, err)
	}
	if plainDec.TargetCodec != valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("expected plain cold StorageDense winner ZSTDByteSplit4, got %+v", plainDec)
	}
	if conflictDec.Action != plainDec.Action || conflictDec.TargetCodec != plainDec.TargetCodec || conflictDec.TargetZSTDLevel != plainDec.TargetZSTDLevel {
		t.Fatalf("conflicting legacy block setting altered cold StorageDense candidate selection: got %+v want %+v", conflictDec, plainDec)
	}
}
