package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func readAllLeafGenerationFrameHeaders(t *testing.T, dir string, rawFileID uint32) []valuelog.FrameHeader {
	t.Helper()
	const recordFlagGrouped byte = 1 << 0
	path := leafLogSegmentPath(t, dir, rawFileID)
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open leaf segment %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat leaf segment %s: %v", path, err)
	}
	var headers []valuelog.FrameHeader
	var off int64
	var recHdr [valuelog.HeaderSize]byte
	for off+valuelog.HeaderSize <= info.Size() {
		if _, err := f.ReadAt(recHdr[:], off); err != nil {
			t.Fatalf("read record header at %d: %v", off, err)
		}
		flags := recHdr[5]
		valueLen := int64(uint32(recHdr[16]) | uint32(recHdr[17])<<8 | uint32(recHdr[18])<<16 | uint32(recHdr[19])<<24)
		bodyOff := off + valuelog.HeaderSize
		if bodyOff+valueLen > info.Size() {
			break
		}
		if flags&recordFlagGrouped != 0 && valueLen >= valuelog.FrameHeaderSize {
			body := make([]byte, valueLen)
			if _, err := f.ReadAt(body, bodyOff); err != nil {
				t.Fatalf("read frame body at %d: %v", bodyOff, err)
			}
			fh, _, _, _, err := valuelog.DecodeFrame(body)
			if err != nil {
				t.Fatalf("DecodeFrame at %d: %v", bodyOff, err)
			}
			headers = append(headers, fh)
		}
		off = bodyOff + valueLen
	}
	if len(headers) == 0 {
		t.Fatalf("expected at least one grouped frame header in %s", path)
	}
	return headers
}

func runLeafPackWithOptions(t *testing.T, dir string, opts Options) (LeafGenerationPackStats, []valuelog.FrameHeader) {
	t.Helper()
	opts.Dir = dir
	opts.Durability = DurabilityWALOffRelaxed
	opts.DisableBackgroundPrune = true
	opts.IndexOuterLeavesInValueLog = true
	opts.LeafPrefixCompression = true
	opts.IndexColumnarLeaves = true
	opts.IndexPackedValuePtr = true

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(ll)
	defer func() {
		closeNoErr(t, ll)
		closeNoErr(t, d)
	}()

	writeLeafBatch := func(prefix string, count int) {
		b := d.NewBatch()
		for i := 0; i < count; i++ {
			k := fmt.Sprintf("%s-%05d", prefix, i)
			v := fmt.Sprintf(`{"k":"%s","s":"compressible_leaf_payload"}`, k)
			if err := b.Set([]byte(k), []byte(v)); err != nil {
				t.Fatalf("Batch.Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("Batch.WriteSync: %v", err)
		}
		_ = b.Close()
	}

	writeLeafBatch("leaf-a", 1500)
	_, fid1 := currentLeafSegmentOrFatal(t, ll)
	rawFID1 := page.ValueLogSegmentID(fid1)
	if err := ll.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	// Overwrite part of gen 1 so pack has live+dead bytes and copies multiple leaves.
	writeLeafBatch("leaf-a", 300)
	writeLeafBatch("leaf-b", 64)

	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	gen1 := findLeafGenerationByFileID(t, manifest, rawFID1)
	stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1.GenerationID},
		Force:         true,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if len(stats.CreatedFileIDs) == 0 {
		t.Fatalf("CreatedFileIDs empty, stats=%+v", stats)
	}
	headers := readAllLeafGenerationFrameHeaders(t, dir, stats.CreatedFileIDs[0])
	return stats, headers
}

func TestStreamLeafVLog_AutoKeepsFastCodecAcrossLeafGenerationPackAndLegacyAutoFormat(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	t.Run("compresspolicy_auto_stream_leaf_vs_value", func(t *testing.T) {
		for _, tier := range []compresspolicy.LifecycleTier{
			compresspolicy.TierGen0HotLeaf,
			compresspolicy.TierGen1WarmRewrite,
			compresspolicy.TierColdCompact,
		} {
			leafIntent := compresspolicy.Intent{
				Goal:   compresspolicy.GoalAuto,
				Tier:   tier,
				Stream: compresspolicy.StreamLeafVLog,
			}
			leafDec := compresspolicy.Resolve(leafIntent, compresspolicy.StreamObservation{})
			if !leafDec.Enabled || leafDec.Codec != valuelog.BlockCodecLZ4 {
				t.Fatalf("tier=%s StreamLeafVLog GoalAuto codec=%v enabled=%v, want LZ4", tier, leafDec.Codec, leafDec.Enabled)
			}
			if leafDec.ShouldUpgradeAtGen1 {
				t.Fatalf("tier=%s StreamLeafVLog GoalAuto must not schedule ZSTD upgrade at Gen1: %+v", tier, leafDec)
			}
			if leafDec.MaxFrameK > 4 || leafDec.TargetFrameBytes > 16<<10 {
				t.Fatalf("tier=%s StreamLeafVLog GoalAuto geometry too large: target=%d maxK=%d (want <=16KiB, <=4)",
					tier, leafDec.TargetFrameBytes, leafDec.MaxFrameK)
			}
			if compresspolicy.AllowsDict(leafIntent) {
				t.Fatalf("tier=%s StreamLeafVLog GoalAuto must not allow dict without explicit opt-in", tier)
			}
		}

		// StreamValueVLog cold/warm ZSTD promotion remains unchanged.
		for _, tier := range []compresspolicy.LifecycleTier{
			compresspolicy.TierGen1WarmRewrite,
			compresspolicy.TierColdCompact,
		} {
			valIntent := compresspolicy.Intent{
				Goal:   compresspolicy.GoalAuto,
				Tier:   tier,
				Stream: compresspolicy.StreamValueVLog,
			}
			valDec := compresspolicy.Resolve(valIntent, compresspolicy.StreamObservation{})
			if !compresspolicy.IsZSTDCodec(valDec.Codec) {
				t.Fatalf("tier=%s StreamValueVLog GoalAuto codec=%v, want ZSTD preserved", tier, valDec.Codec)
			}
		}
	})

	t.Run("goal_auto_leaf_pack_uses_lz4_and_bounded_k", func(t *testing.T) {
		dir := t.TempDir()
		stats, headers := runLeafPackWithOptions(t, dir, Options{
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalAuto,
			},
		})
		if stats.LeafFrameKChosen < 1 || stats.LeafFrameKChosen > 4 {
			t.Fatalf("GoalAuto LeafFrameKChosen=%d, want [1,4]", stats.LeafFrameKChosen)
		}
		if stats.MaxLeafFrameK > 4 {
			t.Fatalf("GoalAuto MaxLeafFrameK=%d, want <=4", stats.MaxLeafFrameK)
		}
		compressedSeen := false
		for i, hdr := range headers {
			if hdr.K > 4 {
				t.Fatalf("frame %d K=%d exceeds bound 4", i, hdr.K)
			}
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
				compressedSeen = true
				if hdr.DictID != 0 {
					t.Fatalf("frame %d unexpectedly used dict id=%d under GoalAuto", i, hdr.DictID)
				}
				if valuelog.BlockCodec(hdr.Reserved) != valuelog.BlockCodecLZ4 {
					t.Fatalf("frame %d codec=%v, want LZ4 under GoalAuto", i, valuelog.BlockCodec(hdr.Reserved))
				}
			}
		}
		if !compressedSeen {
			t.Fatalf("expected compressed LZ4 frames, stats=%+v headers=%+v", stats, headers)
		}
	})

	t.Run("storage_dense_still_packs_zstd", func(t *testing.T) {
		dir := t.TempDir()
		_, headers := runLeafPackWithOptions(t, dir, Options{
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalStorageDense,
			},
		})
		sawZSTD := false
		for _, hdr := range headers {
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 && valuelog.BlockCodec(hdr.Reserved) == valuelog.BlockCodecZSTD {
				sawZSTD = true
			}
		}
		if !sawZSTD {
			t.Fatalf("expected ZSTD frames under GoalStorageDense, got headers=%+v", headers)
		}
	})

	t.Run("allow_outer_leaf_zstd_opt_in_still_packs_zstd", func(t *testing.T) {
		dir := t.TempDir()
		_, headers := runLeafPackWithOptions(t, dir, Options{
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AutoPolicy:         ValueLogAutoSize,
				AllowOuterLeafZSTD: true,
			},
		})
		sawZSTD := false
		for _, hdr := range headers {
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 && valuelog.BlockCodec(hdr.Reserved) == valuelog.BlockCodecZSTD {
				sawZSTD = true
			}
		}
		if !sawZSTD {
			t.Fatalf("expected ZSTD frames with AllowOuterLeafZSTD=true, got headers=%+v", headers)
		}
	})

	t.Run("legacy_auto_zstd_format_json_does_not_force_zstd_onto_leaf_vlog", func(t *testing.T) {
		dir := t.TempDir()
		legacyJSON := []byte(`{"version":2,"index_outer_leaves_in_vlog":true,"leaf_prefix_compression":true,"index_columnar_leaves":true,"index_packed_valueptr":true,"vlog_compression":"auto","vlog_block_codec":"zstd","vlog_auto_policy":"balanced","allow_outer_leaf_zstd":false}`)
		if err := os.WriteFile(filepath.Join(dir, formatConfigFileName), legacyJSON, 0o600); err != nil {
			t.Fatalf("write legacy format.json: %v", err)
		}
		cfg, ok, err := LoadFormatConfig(dir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig: ok=%v err=%v", ok, err)
		}

		// Unit check: ApplyCompressionFormatToOptions must NOT turn historical
		// "vlog_block_codec": "zstd" seed under "vlog_compression": "auto" and
		// allow_outer_leaf_zstd: false into an explicit PersistedCodec override.
		opts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalAuto,
				Compression:     ValueLogCompressionAuto,
				BlockCodec:      ValueLogBlockAuto,
				AutoPolicy:      ValueLogAutoBalanced,
			},
		}
		cfg.ApplyCompressionFormatToOptions(&opts, false, false, false, false)
		if opts.ValueLogIntent.PersistedCodec {
			t.Fatalf("legacy auto+zstd format.json must not set PersistedCodec=true: %+v", opts.ValueLogIntent)
		}
		if opts.ValueLog.BlockCodec == ValueLogBlockZSTD {
			t.Fatalf("legacy auto+zstd format.json forced BlockCodec=ZSTD onto options: %+v", opts.ValueLog)
		}
		if opts.ValueLog.AllowOuterLeafZSTD || opts.ValueLogIntent.PersistedAllowLeafZSTD {
			t.Fatalf("legacy auto+zstd format.json unexpectedly enabled AllowOuterLeafZSTD: %+v", opts.ValueLog)
		}

		// End-to-end check: packing after applying legacy format.json uses LZ4 + K<=4.
		stats, headers := runLeafPackWithOptions(t, dir, opts)
		if stats.LeafFrameKChosen < 1 || stats.LeafFrameKChosen > 4 || stats.MaxLeafFrameK > 4 {
			t.Fatalf("legacy auto+zstd pack geometry out of bounds: chosen=%d max=%d", stats.LeafFrameKChosen, stats.MaxLeafFrameK)
		}
		compressedSeen := false
		for i, hdr := range headers {
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
				compressedSeen = true
				if valuelog.BlockCodec(hdr.Reserved) != valuelog.BlockCodecLZ4 {
					t.Fatalf("legacy auto+zstd frame %d codec=%v, want LZ4", i, valuelog.BlockCodec(hdr.Reserved))
				}
			}
		}
		if !compressedSeen {
			t.Fatalf("expected compressed LZ4 frames, stats=%+v", stats)
		}

		// Contrast: explicit caller pin BlockCodec=ZSTD IS honored.
		callerPinned := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalAuto,
				Compression:     ValueLogCompressionBlock,
				BlockCodec:      ValueLogBlockZSTD,
			},
		}
		cfg.ApplyCompressionFormatToOptions(&callerPinned, true, true, false, false)
		if callerPinned.ValueLog.BlockCodec != ValueLogBlockZSTD {
			t.Fatalf("explicit caller ZSTD pin lost: %+v", callerPinned.ValueLog)
		}
	})

	t.Run("explicit_persisted_auto_zstd_pin_survives_bare_reopen", func(t *testing.T) {
		dir := t.TempDir()
		pinCfg := formatConfigFromOptions(Options{
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				Compression:        ValueLogCompressionAuto,
				BlockCodec:         ValueLogBlockZSTD,
				AutoPolicy:         ValueLogAutoBalanced,
				AllowOuterLeafZSTD: false,
			},
			ValueLogIntent: ValueLogIntentProvenance{
				HasSeeded:         true,
				SeededCompression: ValueLogCompressionAuto,
				SeededBlockCodec:  ValueLogBlockLZ4,
				SeededAutoPolicy:  ValueLogAutoBalanced,
				CallerCodec:       true,
			},
		})
		if !pinCfg.ValueLogBlockCodecExplicit {
			t.Fatalf("expected ValueLogBlockCodecExplicit=true for explicit Auto+ZSTD pin: %+v", pinCfg)
		}
		if err := SaveFormatConfig(dir, pinCfg); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		loaded, ok, err := LoadFormatConfig(dir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig: ok=%v err=%v", ok, err)
		}
		reopenOpts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal: CompressionGoalAuto,
				Compression:     ValueLogCompressionAuto,
				BlockCodec:      ValueLogBlockAuto,
				AutoPolicy:      ValueLogAutoBalanced,
			},
		}
		loaded.ApplyCompressionFormatToOptions(&reopenOpts, false, false, false, false)
		if !reopenOpts.ValueLogIntent.PersistedCodec || reopenOpts.ValueLog.BlockCodec != ValueLogBlockZSTD {
			t.Fatalf("explicit persisted Auto+ZSTD pin lost on bare reopen: codec=%v persisted=%v",
				reopenOpts.ValueLog.BlockCodec, reopenOpts.ValueLogIntent.PersistedCodec)
		}
		_, headers := runLeafPackWithOptions(t, dir, reopenOpts)
		sawZSTD := false
		for _, hdr := range headers {
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 && valuelog.BlockCodec(hdr.Reserved) == valuelog.BlockCodecZSTD {
				sawZSTD = true
			}
		}
		if !sawZSTD {
			t.Fatalf("expected ZSTD frames after bare reopen of explicit Auto+ZSTD pin, got headers=%+v", headers)
		}
	})
}
