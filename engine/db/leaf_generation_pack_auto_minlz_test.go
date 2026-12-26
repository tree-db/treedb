package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

type leafPackAutoMinLZDirSummary struct {
	lz4Frames   int
	minlzFrames int
	zstdFrames  int
	dictFrames  int
	rawFrames   int
	maxK        int
	totalBytes  int64
	logFiles    int
}

func leafPackAutoMinLZScanDir(t *testing.T, dir string) leafPackAutoMinLZDirSummary {
	t.Helper()
	leafDir := LeafLogDirPath(dir)
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", leafDir, err)
	}
	var out leafPackAutoMinLZDirSummary
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Info(%s): %v", entry.Name(), err)
		}
		out.logFiles++
		out.totalBytes += info.Size()
		if info.Size() == 0 {
			continue
		}
		lane, seq, ok := parseLeafGenerationBootstrapFileName(entry.Name())
		if !ok || lane != rewriteLeafLogLaneID {
			continue
		}
		rawID, err := valuelog.EncodeSegmentID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeSegmentID(%d,%d): %v", lane, seq, err)
		}
		headers := readAllLeafGenerationFrameHeaders(t, dir, rawID)
		for _, hdr := range headers {
			if int(hdr.K) > out.maxK {
				out.maxK = int(hdr.K)
			}
			if hdr.Flags&valuelog.FrameFlagCompressed == 0 {
				out.rawFrames++
				continue
			}
			if hdr.DictID != 0 {
				out.dictFrames++
			}
			switch valuelog.BlockCodec(hdr.Reserved) {
			case valuelog.BlockCodecLZ4:
				out.lz4Frames++
			case valuelog.BlockCodecMinLZ:
				out.minlzFrames++
			case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
				out.zstdFrames++
			}
		}
	}
	return out
}

func leafPackAutoMinLZBuildSealedGen(
	t *testing.T,
	dir string,
	opts Options,
	sourceCodec valuelog.BlockCodec,
	sourceK int,
	totalKeys int,
	overwriteCount int,
	randomValues bool,
) (*DB, *rewriteWriter, uint64, map[string][]byte) {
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
	ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20, d.valueLogIdentityPins)
	ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	if sourceCodec == valuelog.BlockCodecNone {
		ll.setLeafBlockCompression(false)
		ll.leafBlockCodec = valuelog.BlockCodecNone
	} else {
		ll.setLeafBlockCompression(true)
		ll.leafBlockCodec = sourceCodec
	}
	if sourceK > 0 {
		ll.blockBatchMaxKLimit = sourceK
		ll.blockBatchMaxRawCap = sourceK * page.PageSize
	}
	d.SetLeafPageLog(ll)

	expected := make(map[string][]byte, totalKeys)
	writeKeys := func(start, end, ver int) {
		b := d.NewBatch()
		for i := start; i < end; i++ {
			var k string
			var v []byte
			if randomValues {
				var kb [24]byte
				if _, err := rand.Read(kb[:]); err != nil {
					t.Fatalf("rand.Read key: %v", err)
				}
				k = fmt.Sprintf("%x-%06d", kb[:], i)
				v = make([]byte, 256)
				if _, err := rand.Read(v); err != nil {
					t.Fatalf("rand.Read: %v", err)
				}
			} else {
				k = fmt.Sprintf("cosmos/bank/balances/addr-%06d/denom-%02d", i, i%17)
				v = []byte(fmt.Sprintf(
					`{"account":"cosmos1%012d","denom":"uatom","amount":"%018d","height":%d,"tag":"state_export_compressible_leaf_record"}`,
					i, i*1000+ver, 22000000+ver,
				))
			}
			expected[k] = append([]byte(nil), v...)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("Batch.Set(%s): %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.WriteSync: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Batch.Close: %v", err)
		}
	}

	writeKeys(0, totalKeys, 1)
	_, fid1 := currentLeafSegmentOrFatal(t, ll)
	rawFID1 := page.ValueLogSegmentID(fid1)
	if err := ll.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	if overwriteCount > 0 {
		writeKeys(0, overwriteCount, 2)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	gen1 := findLeafGenerationByFileID(t, manifest, rawFID1)
	return d, ll, gen1.GenerationID, expected
}

func leafPackAutoMinLZVerifyKeysAndReopen(t *testing.T, d *DB, ll *rewriteWriter, dir string, reopenOpts Options, expected map[string][]byte) {
	t.Helper()
	for k, want := range expected {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch", k)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if closer, ok := d.leafPageLog.(interface{ Close() error }); ok {
		if err := closer.Close(); err != nil {
			t.Fatalf("d.leafPageLog.Close: %v", err)
		}
	}
	d.SetLeafPageLog(nil)
	if ll != nil {
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	reopenOpts.Dir = dir
	reopenOpts.Durability = DurabilityWALOffRelaxed
	reopenOpts.DisableBackgroundPrune = true
	reopenOpts.IndexOuterLeavesInValueLog = true
	reopenOpts.LeafPrefixCompression = true
	reopenOpts.IndexColumnarLeaves = true
	reopenOpts.IndexPackedValuePtr = true
	reopened, err := Open(reopenOpts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopened.Close: %v", err)
		}
	}()
	for k, want := range expected {
		got, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("Reopen Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Reopen Get(%s) mismatch", k)
		}
	}
}

func TestCompactStorageFull_DefaultAutoPreservesMinLZK8WithoutBloat(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	t.Run("hot_minlz_default_auto_compact_storage_full", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AllowOuterLeafZSTD: false,
				Generational: ValueLogGenerationConfig{
					HotLeafBlockCodecMinLZ: true,
				},
			},
		}
		// ~4% overwrite churn so gen1 is eligible under CompactStorageFull's
		// default 1% reclaim-per-copy threshold while ~96% of leaves stay live.
		d, ll, gen1ID, expected := leafPackAutoMinLZBuildSealedGen(t, dir, opts, valuelog.BlockCodecMinLZ, 8, 4000, 160, false)

		before := leafPackAutoMinLZScanDir(t, dir)
		if before.minlzFrames == 0 || before.lz4Frames != 0 || before.zstdFrames != 0 || before.maxK != 8 {
			t.Fatalf("unexpected pre-compact leaf_vlog shape: %+v", before)
		}

		// Close and reopen via standalone DB (no custom ll attached) so
		// CompactStorageFull exercises both installCompactStorageLeafPageLogContext
		// and leafGenerationPackLocked on the exact public path.
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		d.SetLeafPageLog(nil)
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}

		opts.Dir = dir
		opts.Durability = DurabilityWALOffRelaxed
		opts.DisableBackgroundPrune = true
		opts.IndexOuterLeavesInValueLog = true
		opts.LeafPrefixCompression = true
		opts.IndexColumnarLeaves = true
		opts.IndexPackedValuePtr = true
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Reopen before CompactStorageFull: %v", err)
		}

		stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
			Mode: CompactStorageFull,
		})
		if err != nil {
			t.Fatalf("CompactStorage(Full): %v", err)
		}
		if len(stats.LeafGenerationPacks) == 0 {
			t.Fatalf("expected CompactStorageFull to attempt leaf generation pack on gen %d, stats=%+v", gen1ID, stats)
		}

		after := leafPackAutoMinLZScanDir(t, dir)
		t.Logf("CompactStorageFull default auto MinLZ K=8: before=%+v after=%+v packs=%d", before, after, len(stats.LeafGenerationPacks))
		if after.lz4Frames != 0 {
			t.Fatalf("CompactStorageFull under default CompressionGoalAuto+HotLeafBlockCodecMinLZ emitted %d LZ4 frames (before=%+v after=%+v)", after.lz4Frames, before, after)
		}
		if after.zstdFrames != 0 || after.dictFrames != 0 {
			t.Fatalf("CompactStorageFull under AllowOuterLeafZSTD=false emitted zstd=%d dict=%d frames (after=%+v)", after.zstdFrames, after.dictFrames, after)
		}
		if after.minlzFrames == 0 {
			t.Fatalf("expected MinLZ frames preserved after CompactStorageFull, got %+v", after)
		}
		if after.maxK != 8 {
			t.Fatalf("expected K=8 preserved after CompactStorageFull, got maxK=%d (before=%+v after=%+v)", after.maxK, before, after)
		}
		if after.totalBytes > before.totalBytes {
			t.Fatalf("CompactStorageFull inflated leaf_vlog: before=%d bytes after=%d bytes (+%d bytes)", before.totalBytes, after.totalBytes, after.totalBytes-before.totalBytes)
		}

		leafPackAutoMinLZAssertNoStagingDirs(t, dir)
		leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, opts, expected)
	})

	t.Run("bare_reopen_auto_detects_source_minlz_k8_without_profile_flag", func(t *testing.T) {
		dir := t.TempDir()
		seedOpts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AllowOuterLeafZSTD: false,
				Generational: ValueLogGenerationConfig{
					HotLeafBlockCodecMinLZ: true,
				},
			},
		}
		d, ll, gen1ID, expected := leafPackAutoMinLZBuildSealedGen(t, dir, seedOpts, valuelog.BlockCodecMinLZ, 8, 3000, 300, false)
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		d.SetLeafPageLog(nil)
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}

		// Bare reopen with HotLeafBlockCodecMinLZ=false; bounded source probe
		// must detect MinLZ K=8 on disk and preserve it.
		bareOpts := Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AllowOuterLeafZSTD: false,
			},
		}
		d, err := Open(bareOpts)
		if err != nil {
			t.Fatalf("Open(bare): %v", err)
		}
		packStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1ID},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if len(packStats.CreatedFileIDs) == 0 {
			t.Fatalf("expected CreatedFileIDs, stats=%+v", packStats)
		}
		if packStats.LeafFrameKChosen != 8 {
			t.Fatalf("bare reopen of MinLZ K=8 source chose LeafFrameKChosen=%d, want 8", packStats.LeafFrameKChosen)
		}
		if packStats.MaxLeafFrameK != 8 {
			t.Fatalf("bare reopen of MinLZ K=8 source wrote MaxLeafFrameK=%d, want 8", packStats.MaxLeafFrameK)
		}
		headers := readAllLeafGenerationFrameHeaders(t, dir, packStats.CreatedFileIDs[0])
		sawMinLZ := false
		for i, hdr := range headers {
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
				if hdr.DictID != 0 {
					t.Fatalf("frame %d unexpectedly used dict=%d", i, hdr.DictID)
				}
				if valuelog.BlockCodec(hdr.Reserved) != valuelog.BlockCodecMinLZ {
					t.Fatalf("frame %d codec=%v, want MinLZ", i, valuelog.BlockCodec(hdr.Reserved))
				}
				sawMinLZ = true
			}
		}
		if !sawMinLZ {
			t.Fatalf("expected compressed MinLZ frames, headers=%+v", headers)
		}
		leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, bareOpts, expected)
	})
}

func TestLeafPackFastAuto_ChooseLeafPackFrameK(t *testing.T) {
	t.Run("bare_lz4_fast_auto_chooses_k4", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal:   compresspolicy.GoalAuto,
			Tier:   compresspolicy.TierColdCompact,
			Stream: compresspolicy.StreamLeafVLog,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		prof := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecLZ4}
		if got := chooseLeafPackFrameK(intent, dec, 0, prof, 64, 64*page.PageSize); got != 4 {
			t.Fatalf("chooseLeafPackFrameK(bare LZ4 fast-auto) = %d, want 4", got)
		}
	})

	t.Run("minlz_fast_auto_k8_chooses_k8", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal:   compresspolicy.GoalAuto,
			Tier:   compresspolicy.TierColdCompact,
			Stream: compresspolicy.StreamLeafVLog,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		dec.Codec = valuelog.BlockCodecMinLZ
		dec.MaxFrameK = 8
		dec.TargetFrameBytes = 8 * page.PageSize
		prof := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecMinLZ}
		if got := chooseLeafPackFrameK(intent, dec, 0, prof, 64, 64*page.PageSize); got != 8 {
			t.Fatalf("chooseLeafPackFrameK(MinLZ K=8 fast-auto) = %d, want 8", got)
		}
	})

	t.Run("goal_read_latency_honors_policy_cap_without_k1_collapse", func(t *testing.T) {
		hotIntent := compresspolicy.Intent{
			Goal:   compresspolicy.GoalReadLatency,
			Tier:   compresspolicy.TierGen0HotLeaf,
			Stream: compresspolicy.StreamLeafVLog,
		}
		hotDec := compresspolicy.Resolve(hotIntent, compresspolicy.StreamObservation{})
		prof := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecMinLZ}
		if got := chooseLeafPackFrameK(hotIntent, hotDec, 0, prof, 64, 64*page.PageSize); got != 8 {
			t.Fatalf("chooseLeafPackFrameK(GoalReadLatency hot leaf) = %d, want 8", got)
		}

		coldIntent := compresspolicy.Intent{
			Goal:   compresspolicy.GoalReadLatency,
			Tier:   compresspolicy.TierColdCompact,
			Stream: compresspolicy.StreamLeafVLog,
		}
		coldDec := compresspolicy.Resolve(coldIntent, compresspolicy.StreamObservation{})
		if got := chooseLeafPackFrameK(coldIntent, coldDec, 0, prof, 64, 64*page.PageSize); got != 4 {
			t.Fatalf("chooseLeafPackFrameK(GoalReadLatency cold 16KiB cap) = %d, want 4", got)
		}
	})

	t.Run("storage_dense_chooses_k32", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal:   compresspolicy.GoalStorageDense,
			Tier:   compresspolicy.TierColdCompact,
			Stream: compresspolicy.StreamLeafVLog,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		prof := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecZSTD}
		if got := chooseLeafPackFrameK(intent, dec, 0, prof, 256, 256*page.PageSize); got != 32 {
			t.Fatalf("chooseLeafPackFrameK(StorageDense) = %d, want 32", got)
		}
	})

	t.Run("single_page_and_raw_choose_k1", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal:   compresspolicy.GoalAuto,
			Tier:   compresspolicy.TierColdCompact,
			Stream: compresspolicy.StreamLeafVLog,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		compProf := leafPackEncodingProfile{blockCompression: true, codec: valuelog.BlockCodecLZ4}
		if got := chooseLeafPackFrameK(intent, dec, 0, compProf, 1, page.PageSize); got != 1 {
			t.Fatalf("chooseLeafPackFrameK(single page) = %d, want 1", got)
		}
		rawProf := leafPackEncodingProfile{blockCompression: false, codec: valuelog.BlockCodecNone}
		if got := chooseLeafPackFrameK(intent, dec, 0, rawProf, 64, 64*page.PageSize); got != 1 {
			t.Fatalf("chooseLeafPackFrameK(raw profile) = %d, want 1", got)
		}
	})
}

func TestLeafPackFastAuto_NonReclaimingAbortCleansUpDirectAndStaging(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("leaf generation pack promotion requires relative namespace support")
	}

	modes := []struct {
		name               string
		crossParentMove    bool
		wantDirectDestMode bool
	}{
		{name: "mode_b_direct_destination", crossParentMove: false, wantDirectDestMode: true},
		{name: "mode_a_staging", crossParentMove: true, wantDirectDestMode: false},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			origCrossParent := leafGenerationPackCrossParentMoveSupported
			if tc.crossParentMove && !origCrossParent() {
				t.Skip("mode_a_staging requires cross-parent no-replace move support on this platform")
			}
			leafGenerationPackCrossParentMoveSupported = func() bool { return tc.crossParentMove }
			t.Cleanup(func() {
				leafGenerationPackCrossParentMoveSupported = origCrossParent
			})
			if got := leafGenerationPackUsesDirectDestination(); got != tc.wantDirectDestMode {
				t.Fatalf("leafGenerationPackUsesDirectDestination()=%v, want %v", got, tc.wantDirectDestMode)
			}

			dir := t.TempDir()
			// Seed a tightly packed ZSTD K=8 generation with ~2% dead keys.
			// Under unforced default CompressionGoalAuto (AllowOuterLeafZSTD=false,
			// HotLeafBlockCodecMinLZ=false), repacking ZSTD K=8 into LZ4 K=4
			// produces physically larger segments than the source generation.
			opts := Options{
				ValueLog: ValueLogOptions{
					CompressionGoal:    CompressionGoalAuto,
					AllowOuterLeafZSTD: false,
				},
			}
			d, ll, gen1ID, expected := leafPackAutoMinLZBuildSealedGen(t, dir, opts, valuelog.BlockCodecZSTD, 8, 3000, 60, false)
			// Advance the leaf-log sequence by rotating an extra empty generation
			// and then bounding the recycler to force sequence recycling on the
			// aborted pack attempt.
			if err := ll.Close(); err != nil {
				t.Fatalf("ll.Close: %v", err)
			}
			d.SetLeafPageLog(nil)

			// Force the recycler to recycle a hole (seq 3) by setting bounds to 4
			// while leaf_vlog only has seq 1 and seq 2.
			if r := d.ValueLogSeqRecycler(); r != nil {
				r.SetBounds(4, 4)
			}
			d.leafPackFallbackSeqMu.Lock()
			d.leafPackFallbackSeq = newLeafLogSeqAllocatorWithRecycler(4, d.ValueLogSeqRecycler(), d.noteRecycledLeafRawFileID, d.forgetRecycledLeafRawFileID)
			d.leafPackFallbackSeqMu.Unlock()

			filesBefore := listLeafVLogFiles(t, dir)
			beforeSummary := leafPackAutoMinLZScanDir(t, dir)

			stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
				GenerationIDs: []uint64{gen1ID},
				Force:         false,
				Sync:          true,
			})
			if err != nil {
				t.Fatalf("LeafGenerationPack(!Force) err: %v", err)
			}
			if stats.LeafPagesCopied != 0 || stats.BytesCopied != 0 || len(stats.CreatedFileIDs) != 0 {
				t.Fatalf("expected non-reclaiming !Force fast-auto pack to abort cleanly with 0 copied, got stats=%+v (beforeBytes=%d afterBytes=%d)",
					stats, beforeSummary.totalBytes, leafPackAutoMinLZScanDir(t, dir).totalBytes)
			}

			filesAfter := listLeafVLogFiles(t, dir)
			if !slices.Equal(filesBefore, filesAfter) {
				t.Fatalf("leaf_vlog entries changed after aborted pack: before=%v after=%v", filesBefore, filesAfter)
			}
			for _, name := range filesAfter {
				if strings.HasPrefix(name, leafGenerationPackDirectIntentPrefix) || strings.HasPrefix(name, ".leaf-pack-copy-") {
					t.Fatalf("leaked pack artifact %q in leaf_vlog after abort", name)
				}
			}
			d.leafGenerationPendingMu.Lock()
			recycledRemaining := len(d.recycledLeafRawFileIDs)
			d.leafGenerationPendingMu.Unlock()
			if recycledRemaining != 0 {
				t.Fatalf("expected 0 unforgotten recycled leaf sequence IDs after abort, got %d", recycledRemaining)
			}

			// Contrast: Force=true bypasses the non-inflation guard and publishes.
			forcedStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
				GenerationIDs: []uint64{gen1ID},
				Force:         true,
				Sync:          true,
			})
			if err != nil {
				t.Fatalf("LeafGenerationPack(Force=true) err: %v", err)
			}
			if forcedStats.LeafPagesCopied == 0 || len(forcedStats.CreatedFileIDs) == 0 {
				t.Fatalf("expected Force=true pack to publish, got stats=%+v", forcedStats)
			}

			leafPackAutoMinLZAssertNoStagingDirs(t, dir)
			leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, opts, expected)
		})
	}
}

func TestLeafPackFastAuto_CompactStorageLeafPageLogPreservesMinLZAndRespectsEmitRaw(t *testing.T) {
	t.Run("hot_minlz_flag_installs_minlz_k8_writer", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AllowOuterLeafZSTD: false,
				Generational: ValueLogGenerationConfig{
					HotLeafBlockCodecMinLZ: true,
				},
			},
		}
		d, ll, _, _ := leafPackAutoMinLZBuildSealedGen(t, dir, opts, valuelog.BlockCodecMinLZ, 8, 1200, 100, false)
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		d.SetLeafPageLog(nil)
		defer closeNoErr(t, d)

		w, handoff, err := d.installCompactStorageLeafPageLog(CompactStorageOptions{Mode: CompactStorageFull})
		if err != nil {
			t.Fatalf("installCompactStorageLeafPageLog: %v", err)
		}
		defer func() {
			if handoff != nil {
				_ = handoff.cleanup()
			}
		}()
		if w == nil {
			t.Fatal("expected non-nil installed compact leaf page log writer")
		}
		if !w.effectiveLeafBlockCompression() || w.leafBlockCodec != valuelog.BlockCodecMinLZ {
			t.Fatalf("installed writer comp=%v codec=%v, want comp=true codec=MinLZ", w.effectiveLeafBlockCompression(), w.leafBlockCodec)
		}
		if w.blockBatchMaxKLimit != 8 || w.blockBatchMaxRawCap != 8*page.PageSize {
			t.Fatalf("installed writer geometry maxK=%d maxRaw=%d, want maxK=8 maxRaw=%d", w.blockBatchMaxKLimit, w.blockBatchMaxRawCap, 8*page.PageSize)
		}
	})

	t.Run("bare_auto_keeps_lz4_k4_for_non_minlz_source", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AllowOuterLeafZSTD: false,
			},
		}
		d, ll, _, _ := leafPackAutoMinLZBuildSealedGen(t, dir, opts, valuelog.BlockCodecLZ4, 4, 1200, 100, false)
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		d.SetLeafPageLog(nil)
		defer closeNoErr(t, d)

		w, handoff, err := d.installCompactStorageLeafPageLog(CompactStorageOptions{Mode: CompactStorageFull})
		if err != nil {
			t.Fatalf("installCompactStorageLeafPageLog: %v", err)
		}
		defer func() {
			if handoff != nil {
				_ = handoff.cleanup()
			}
		}()
		if w == nil {
			t.Fatal("expected non-nil installed compact leaf page log writer")
		}
		if !w.effectiveLeafBlockCompression() || w.leafBlockCodec != valuelog.BlockCodecLZ4 {
			t.Fatalf("installed writer comp=%v codec=%v, want comp=true codec=LZ4", w.effectiveLeafBlockCompression(), w.leafBlockCodec)
		}
		if w.blockBatchMaxKLimit != 4 || w.blockBatchMaxRawCap != 4*page.PageSize {
			t.Fatalf("installed writer geometry maxK=%d maxRaw=%d, want maxK=4 maxRaw=%d", w.blockBatchMaxKLimit, w.blockBatchMaxRawCap, 4*page.PageSize)
		}
	})

	t.Run("incompressible_source_respects_emit_raw_even_with_hot_minlz", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			ValueLog: ValueLogOptions{
				CompressionGoal:    CompressionGoalAuto,
				AllowOuterLeafZSTD: false,
				PointerThreshold:   1024,
				Generational: ValueLogGenerationConfig{
					HotLeafBlockCodecMinLZ: true,
				},
			},
		}
		d, ll, _, _ := leafPackAutoMinLZBuildSealedGen(t, dir, opts, valuelog.BlockCodecNone, 1, 1500, 100, true)
		if err := ll.Close(); err != nil {
			t.Fatalf("ll.Close: %v", err)
		}
		d.SetLeafPageLog(nil)
		defer closeNoErr(t, d)

		w, handoff, err := d.installCompactStorageLeafPageLog(CompactStorageOptions{Mode: CompactStorageFull})
		if err != nil {
			t.Fatalf("installCompactStorageLeafPageLog: %v", err)
		}
		defer func() {
			if handoff != nil {
				_ = handoff.cleanup()
			}
		}()
		if w == nil {
			t.Fatal("expected non-nil installed compact leaf page log writer")
		}
		if w.effectiveLeafBlockCompression() || w.leafBlockCodec != valuelog.BlockCodecNone {
			t.Fatalf("expected incompressible source to keep PromotionEmitRaw, got comp=%v codec=%v", w.effectiveLeafBlockCompression(), w.leafBlockCodec)
		}
	})
}

func leafPackAutoMinLZAssertNoStagingDirs(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "leaf_vlog"))
	if err != nil {
		return
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".leaf-pack-") {
			t.Fatalf("unexpected leftover leaf pack artifact %q", entry.Name())
		}
	}
}

func leafPackAutoMinLZSemiCompressibleValue(seed uint64, size int) []byte {
	// Combine structured repeated JSON prefix with deterministic xorshift
	// payload so MinLZ compresses each leaf meaningfully while keeping
	// distinct leaves non-trivial in physical size (~45-60% ratio).
	prefix := fmt.Sprintf(`{"account":"cosmos1%012d","denom":"uatom","tag":"crossgen_minlz_k8_leaf_record","payload":"`, seed)
	out := make([]byte, size)
	n := copy(out, prefix)
	x := seed*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9
	const hexDigits = "0123456789abcdef"
	for i := n; i < size-2; i++ {
		if (i-n)%8 == 0 {
			x ^= x >> 12
			x ^= x << 25
			x ^= x >> 27
		}
		out[i] = hexDigits[(x>>(uint((i-n)%8)*4))&0x0f]
	}
	if size >= 2 {
		out[size-2] = '"'
		out[size-1] = '}'
	}
	return out
}

func TestCompactStorageFull_DefaultAutoCrossGenCoalesceDoesNotFalseAbort(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog: ValueLogOptions{
			CompressionGoal:    CompressionGoalAuto,
			AllowOuterLeafZSTD: false,
			PointerThreshold:   1024,
			Generational: ValueLogGenerationConfig{
				HotLeafBlockCodecMinLZ: true,
			},
		},
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20, d.valueLogIdentityPins)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.setLeafBlockCompression(true)
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	leafLog.blockBatchMaxKLimit = 8
	leafLog.blockBatchMaxRawCap = 8 * page.PageSize
	d.SetLeafPageLog(leafLog)

	builderOpts := node.BuilderOptions{
		LeafPrefixCompression: opts.LeafPrefixCompression,
		LeafColumnar:          opts.IndexColumnarLeaves,
		PackedValuePtr:        opts.IndexPackedValuePtr,
	}
	buildLeaf := func(entries []struct {
		key string
		val []byte
	}) []byte {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, builderOpts)
		b.SetPageID(0)
		for _, kv := range entries {
			if err := b.TryAddLeafEntryWithRevisionReserve([]byte(kv.key), kv.val, node.FlagInline, page.ValuePtr{}, 0, 0); err != nil {
				t.Fatalf("TryAddLeafEntry(%q): %v", kv.key, err)
			}
		}
		b.FinishNoNode()
		return buf
	}

	// Build 16 interleaved groups: each group has 1 sparse leaf in sealed gen1
	// followed by 4 sparse leaves in sealed gen2 (16 live gen1 + 64 live gen2 =
	// 80 interleaved sparse leaves under one height-1 internal page), plus 4
	// dead (unreferenced) leaves in gen1 (~20% dead bytes) so gen1 is reclaim-
	// eligible while gen2 has 0 dead bytes and is NOT selected for packing.
	const (
		groups       = 16
		gen2PerGroup = 4
		gen1Dead     = 4
		totalLive    = groups * (1 + gen2PerGroup)
	)
	expected := make(map[string][]byte, totalLive*2+1)
	gen1Pages := make([][]byte, 0, groups+gen1Dead)
	gen1SlotIdx := make([]int, 0, groups)
	gen2Pages := make([][]byte, 0, groups*gen2PerGroup)
	gen2SlotIdx := make([]int, 0, groups*gen2PerGroup)
	leafSeps := make([][]byte, totalLive+1)
	leafPtrs := make([]page.LeafLogPtr, totalLive+1)

	slot := 0
	for g := 0; g < groups; g++ {
		k1a := fmt.Sprintf("cg/%04d/a", slot)
		k1b := fmt.Sprintf("cg/%04d/b", slot)
		v1a := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+1), 620)
		v1b := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+2), 620)
		expected[k1a] = v1a
		expected[k1b] = v1b
		gen1Pages = append(gen1Pages, buildLeaf([]struct {
			key string
			val []byte
		}{{k1a, v1a}, {k1b, v1b}}))
		gen1SlotIdx = append(gen1SlotIdx, slot)
		leafSeps[slot] = []byte(k1a)
		slot++

		for j := 0; j < gen2PerGroup; j++ {
			k2a := fmt.Sprintf("cg/%04d/a", slot)
			k2b := fmt.Sprintf("cg/%04d/b", slot)
			v2a := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+1001), 620)
			v2b := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+1002), 620)
			expected[k2a] = v2a
			expected[k2b] = v2b
			gen2Pages = append(gen2Pages, buildLeaf([]struct {
				key string
				val []byte
			}{{k2a, v2a}, {k2b, v2b}}))
			gen2SlotIdx = append(gen2SlotIdx, slot)
			leafSeps[slot] = []byte(k2a)
			slot++
		}
	}
	for i := 0; i < gen1Dead; i++ {
		kd1 := fmt.Sprintf("dead/%04d/a", i)
		kd2 := fmt.Sprintf("dead/%04d/b", i)
		gen1Pages = append(gen1Pages, buildLeaf([]struct {
			key string
			val []byte
		}{
			{kd1, leafPackAutoMinLZSemiCompressibleValue(uint64(90000+i*2), 620)},
			{kd2, leafPackAutoMinLZSemiCompressibleValue(uint64(90001+i*2), 620)},
		}))
	}

	appendGrouped := func(pages [][]byte) []page.LeafLogPtr {
		out := make([]page.LeafLogPtr, 0, len(pages))
		for start := 0; start < len(pages); start += 8 {
			end := start + 8
			if end > len(pages) {
				end = len(pages)
			}
			ptrs, err := leafLog.AppendLeafPages(pages[start:end])
			if err != nil {
				t.Fatalf("AppendLeafPages(%d..%d): %v", start, end, err)
			}
			out = append(out, ptrs...)
		}
		return out
	}

	registerGen := func(commitDelta uint64) uint32 {
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush: %v", err)
		}
		_, fid := currentLeafSegmentOrFatal(t, leafLog)
		d.writeMu.Lock()
		st := d.State()
		baseSeq := uint64(0)
		if st != nil {
			baseSeq = st.CommitSeq
		}
		if err := d.noteCreatedLeafGenerationFileIDs(baseSeq+commitDelta, []uint32{fid}); err != nil {
			d.writeMu.Unlock()
			t.Fatalf("noteCreatedLeafGenerationFileIDs: %v", err)
		}
		d.writeMu.Unlock()
		return page.ValueLogSegmentID(fid)
	}

	// Gen 1 (sealed): 16 live + 4 dead leaves in MinLZ K=8 frames.
	gen1Ptrs := appendGrouped(gen1Pages)
	for i, s := range gen1SlotIdx {
		leafPtrs[s] = gen1Ptrs[i]
	}
	rawFID1 := registerGen(1)

	// Gen 2 (sealed): 64 live + 0 dead leaves in MinLZ K=8 frames.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2: %v", err)
	}
	gen2Ptrs := appendGrouped(gen2Pages)
	for i, s := range gen2SlotIdx {
		leafPtrs[s] = gen2Ptrs[i]
	}
	rawFID2 := registerGen(2)

	// Gen 3 (active writable): trailing anchor leaf so gen1 and gen2 are both sealed.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen3: %v", err)
	}
	anchorKey := "zzz/writable-anchor"
	anchorVal := leafPackAutoMinLZSemiCompressibleValue(777777, 256)
	expected[anchorKey] = anchorVal
	anchorPtr, err := leafLog.AppendLeafPage(buildLeaf([]struct {
		key string
		val []byte
	}{{anchorKey, anchorVal}}))
	if err != nil {
		t.Fatalf("AppendLeafPage(anchor): %v", err)
	}
	leafPtrs[totalLive] = anchorPtr
	leafSeps[totalLive] = []byte(anchorKey)
	rawFID3 := registerGen(3)

	if err := leafLog.Sync(); err != nil {
		t.Fatalf("leafLog.Sync: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Publish a single height-1 internal root page referencing all interleaved leaves.
	d.writeMu.Lock()
	idx := d.idx.Load()
	oldState := d.State()
	rootID, err := idx.allocator.AllocAppend()
	if err != nil {
		d.writeMu.Unlock()
		t.Fatalf("AllocAppend root: %v", err)
	}
	buf, err := idx.pager.GetForWrite(rootID)
	if err != nil {
		d.writeMu.Unlock()
		t.Fatalf("GetForWrite root: %v", err)
	}
	ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{
		InternalPrefixCompression: opts.IndexInternalPrefixCompression,
		InternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
	})
	ib.SetPageID(rootID)
	for i := range leafPtrs {
		var key []byte
		if i > 0 {
			key = leafSeps[i]
		}
		if err := ib.AddInternalChildRef(key, page.LeafLogChildRef(leafPtrs[i])); err != nil {
			d.writeMu.Unlock()
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	ib.FinishNoNode()
	var retired []uint64
	if oldState.RootPageID != 0 {
		retired = []uint64{oldState.RootPageID}
	}
	post, err := d.finalizeCommitLockedWithOptions(rootID, oldState.SystemRootPageID, retired, true, adaptive.Metrics{}, nil, false, nil, nil, nil, finalizeCommitOptions{
		durableIndex:             idx,
		expectedBaseCommitSeq:    oldState.CommitSeq,
		hasExpectedBaseCommitSeq: true,
	})
	d.writeMu.Unlock()
	if err != nil {
		t.Fatalf("finalizeCommitLockedWithOptions: %v", err)
	}
	d.finalizeCommitPostWork(post)

	manifestBefore := loadLeafGenerationManifestOrFatal(t, dir)
	gen1Rec := findLeafGenerationByFileID(t, manifestBefore, rawFID1)
	gen2Rec := findLeafGenerationByFileID(t, manifestBefore, rawFID2)
	gen3Rec := findLeafGenerationByFileID(t, manifestBefore, rawFID3)
	if gen1Rec.State != leafGenerationStateSealed || gen2Rec.State != leafGenerationStateSealed || gen3Rec.State != leafGenerationStateWritable {
		t.Fatalf("unexpected generation states: gen1=%s gen2=%s gen3=%s", gen1Rec.State, gen2Rec.State, gen3Rec.State)
	}

	// Close and reopen via standalone DB so CompactStorageFull runs the full
	// public path without any custom leafPageLog attached.
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	d.SetLeafPageLog(nil)
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	d, err = Open(opts)
	if err != nil {
		t.Fatalf("Reopen before CompactStorageFull: %v", err)
	}

	planBefore, err := d.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	g1Before := findLeafGenerationPlanEntry(t, planBefore, gen1Rec.GenerationID)
	g2Before := findLeafGenerationPlanEntry(t, planBefore, gen2Rec.GenerationID)
	if !g1Before.Eligible || g1Before.BytesDead <= 0 {
		t.Fatalf("expected gen1 eligible with dead bytes, got %+v", g1Before)
	}
	if g2Before.Eligible || g2Before.BytesDead != 0 {
		t.Fatalf("expected gen2 ineligible with 0 dead bytes, got %+v", g2Before)
	}

	before := leafPackAutoMinLZScanDir(t, dir)
	if before.minlzFrames == 0 || before.lz4Frames != 0 || before.zstdFrames != 0 || before.maxK != 8 {
		t.Fatalf("unexpected pre-compact leaf_vlog shape: %+v", before)
	}

	t.Run("default_multi_gen_interleaved_coalesces_without_false_abort", func(t *testing.T) {
		// Default CompactStorageFull selects gen1 along with small sealed
		// siblings gen2+gen3, coalescing all interleaved sparse leaves together
		// into dense MinLZ K=8 frames without tripping the byte guard.
		stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
			Mode: CompactStorageFull,
		})
		if err != nil {
			t.Fatalf("CompactStorage(Full): %v", err)
		}
		if !stats.FullyCompacted {
			t.Fatalf("expected FullyCompacted=true after multi-gen interleaved pack, stats=%+v", stats)
		}
		if len(stats.LeafGenerationPacks) == 0 {
			t.Fatalf("expected at least 1 LeafGenerationPack, stats=%+v", stats)
		}
		firstPack := stats.LeafGenerationPacks[0]
		if firstPack.Pack.ByteGuardRejected || firstPack.Pack.LeafPagesCopied == 0 || len(firstPack.Pack.CreatedFileIDs) == 0 {
			t.Fatalf("multi-gen interleaved pack falsely aborted: firstPack=%+v", firstPack)
		}
		after := leafPackAutoMinLZScanDir(t, dir)
		t.Logf("Multi-gen interleaved MinLZ K=8 CompactStorageFull: gen1=%d gen2=%d kChosen=%d maxK=%d classes=%d counters=%+v packs=%d before=%+v after=%+v",
			g1Before.BytesTotal, g2Before.BytesTotal, firstPack.Pack.LeafFrameKChosen, firstPack.Pack.MaxLeafFrameK, firstPack.Pack.LeafProfileClasses, firstPack.Pack.CompressionCounters, len(stats.LeafGenerationPacks), before, after)
		if after.lz4Frames != 0 {
			t.Fatalf("CompactStorageFull emitted %d LZ4 frames (after=%+v)", after.lz4Frames, after)
		}
		if after.zstdFrames != 0 || after.dictFrames != 0 {
			t.Fatalf("CompactStorageFull emitted zstd=%d dict=%d frames (after=%+v)", after.zstdFrames, after.dictFrames, after)
		}
		if after.minlzFrames == 0 {
			t.Fatalf("expected MinLZ frames after multi-gen pack, got %+v", after)
		}
		if after.maxK != 8 {
			t.Fatalf("expected K=8 preserved after multi-gen pack, got maxK=%d (after=%+v)", after.maxK, after)
		}
		if after.totalBytes >= before.totalBytes {
			t.Fatalf("expected total leaf_vlog bytes to shrink: before=%d after=%d", before.totalBytes, after.totalBytes)
		}

		leafPackAutoMinLZAssertNoStagingDirs(t, dir)
		leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, opts, expected)
	})
}

func TestLeafPackFastAuto_SingleSelectedGenWithUnselectedInterleavedSiblingDoesNotFalseAbort(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	restore04A := zipper.SetBalancedInteriorSplitDisabledForTest(true)
	defer restore04A()
	restore499 := SetLeafGenerationPackCoalesceDisabledForTest(false)
	defer restore499()

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog: ValueLogOptions{
			CompressionGoal:    CompressionGoalAuto,
			AllowOuterLeafZSTD: false,
			PointerThreshold:   1024,
			Generational: ValueLogGenerationConfig{
				HotLeafBlockCodecMinLZ: true,
			},
		},
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20, d.valueLogIdentityPins)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.setLeafBlockCompression(true)
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	leafLog.blockBatchMaxKLimit = 8
	leafLog.blockBatchMaxRawCap = 8 * page.PageSize
	d.SetLeafPageLog(leafLog)

	builderOpts := node.BuilderOptions{
		LeafPrefixCompression: opts.LeafPrefixCompression,
		LeafColumnar:          opts.IndexColumnarLeaves,
		PackedValuePtr:        opts.IndexPackedValuePtr,
	}
	buildLeaf := func(entries []struct {
		key string
		val []byte
	}) []byte {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, builderOpts)
		b.SetPageID(0)
		for _, kv := range entries {
			if err := b.TryAddLeafEntryWithRevisionReserve([]byte(kv.key), kv.val, node.FlagInline, page.ValuePtr{}, 0, 0); err != nil {
				t.Fatalf("TryAddLeafEntry(%q): %v", kv.key, err)
			}
		}
		b.FinishNoNode()
		return buf
	}

	// Build sealed gen1 (16 live sparse + 4 dead leaves) interleaved with
	// sealed gen2 (64 live sparse + 2 dense leaves, 0 dead) and writable gen3.
	// Packing ONLY gen1 (!Force) must NOT pull unselected gen2 leaves into
	// gen1's writer, so both sides of the byte guard compare gen1's exact
	// reclaimable source set: gen1 shrinks and publishes cleanly without
	// falsely aborting, while gen2 remains untouched on disk.
	const (
		groups       = 16
		gen2PerGroup = 4
		gen1Dead     = 4
		gen2Dense    = 2
		totalLive    = groups*(1+gen2PerGroup) + gen2Dense
	)
	expected := make(map[string][]byte, totalLive*2+10)
	gen1Pages := make([][]byte, 0, groups+gen1Dead)
	gen1SlotIdx := make([]int, 0, groups)
	gen2Pages := make([][]byte, 0, groups*gen2PerGroup+gen2Dense)
	gen2SlotIdx := make([]int, 0, groups*gen2PerGroup+gen2Dense)
	leafSeps := make([][]byte, totalLive+1)
	leafPtrs := make([]page.LeafLogPtr, totalLive+1)

	slot := 0
	for g := 0; g < groups; g++ {
		k1a := fmt.Sprintf("cgp/%04d/a", slot)
		k1b := fmt.Sprintf("cgp/%04d/b", slot)
		v1a := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+1), 620)
		v1b := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+2), 620)
		expected[k1a] = v1a
		expected[k1b] = v1b
		gen1Pages = append(gen1Pages, buildLeaf([]struct {
			key string
			val []byte
		}{{k1a, v1a}, {k1b, v1b}}))
		gen1SlotIdx = append(gen1SlotIdx, slot)
		leafSeps[slot] = []byte(k1a)
		slot++

		for j := 0; j < gen2PerGroup; j++ {
			k2a := fmt.Sprintf("cgp/%04d/a", slot)
			k2b := fmt.Sprintf("cgp/%04d/b", slot)
			v2a := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+1001), 620)
			v2b := leafPackAutoMinLZSemiCompressibleValue(uint64(slot*2+1002), 620)
			expected[k2a] = v2a
			expected[k2b] = v2b
			gen2Pages = append(gen2Pages, buildLeaf([]struct {
				key string
				val []byte
			}{{k2a, v2a}, {k2b, v2b}}))
			gen2SlotIdx = append(gen2SlotIdx, slot)
			leafSeps[slot] = []byte(k2a)
			slot++
		}
	}
	for dIdx := 0; dIdx < gen2Dense; dIdx++ {
		var entries []struct {
			key string
			val []byte
		}
		for e := 0; e < 5; e++ {
			k := fmt.Sprintf("dense/%02d/%02d", dIdx, e)
			v := leafPackAutoMinLZSemiCompressibleValue(uint64(50000+dIdx*10+e), 660)
			expected[k] = v
			entries = append(entries, struct {
				key string
				val []byte
			}{k, v})
		}
		gen2Pages = append(gen2Pages, buildLeaf(entries))
		gen2SlotIdx = append(gen2SlotIdx, slot)
		leafSeps[slot] = []byte(entries[0].key)
		slot++
	}
	for i := 0; i < gen1Dead; i++ {
		gen1Pages = append(gen1Pages, buildLeaf([]struct {
			key string
			val []byte
		}{
			{fmt.Sprintf("dead/%04d/a", i), leafPackAutoMinLZSemiCompressibleValue(uint64(90000+i*2), 620)},
			{fmt.Sprintf("dead/%04d/b", i), leafPackAutoMinLZSemiCompressibleValue(uint64(90001+i*2), 620)},
		}))
	}

	appendGrouped := func(pages [][]byte) []page.LeafLogPtr {
		out := make([]page.LeafLogPtr, 0, len(pages))
		for start := 0; start < len(pages); start += 8 {
			end := start + 8
			if end > len(pages) {
				end = len(pages)
			}
			ptrs, err := leafLog.AppendLeafPages(pages[start:end])
			if err != nil {
				t.Fatalf("AppendLeafPages: %v", err)
			}
			out = append(out, ptrs...)
		}
		return out
	}
	registerGen := func(commitDelta uint64) uint32 {
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		_, fid := currentLeafSegmentOrFatal(t, leafLog)
		d.writeMu.Lock()
		st := d.State()
		baseSeq := uint64(0)
		if st != nil {
			baseSeq = st.CommitSeq
		}
		if err := d.noteCreatedLeafGenerationFileIDs(baseSeq+commitDelta, []uint32{fid}); err != nil {
			d.writeMu.Unlock()
			t.Fatalf("noteCreatedLeafGenerationFileIDs: %v", err)
		}
		d.writeMu.Unlock()
		return page.ValueLogSegmentID(fid)
	}

	gen1Ptrs := appendGrouped(gen1Pages)
	for i, s := range gen1SlotIdx {
		leafPtrs[s] = gen1Ptrs[i]
	}
	rawFID1 := registerGen(1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2: %v", err)
	}
	gen2Ptrs := appendGrouped(gen2Pages)
	for i, s := range gen2SlotIdx {
		leafPtrs[s] = gen2Ptrs[i]
	}
	rawFID2 := registerGen(2)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen3: %v", err)
	}
	anchorKey := "zzz/writable-anchor"
	anchorVal := leafPackAutoMinLZSemiCompressibleValue(777778, 256)
	expected[anchorKey] = anchorVal
	anchorPtr, err := leafLog.AppendLeafPage(buildLeaf([]struct {
		key string
		val []byte
	}{{anchorKey, anchorVal}}))
	if err != nil {
		t.Fatalf("AppendLeafPage(anchor): %v", err)
	}
	leafPtrs[totalLive] = anchorPtr
	leafSeps[totalLive] = []byte(anchorKey)
	_ = registerGen(3)

	if err := leafLog.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	d.writeMu.Lock()
	idx := d.idx.Load()
	oldState := d.State()
	rootID, err := idx.allocator.AllocAppend()
	if err != nil {
		d.writeMu.Unlock()
		t.Fatalf("AllocAppend: %v", err)
	}
	buf, err := idx.pager.GetForWrite(rootID)
	if err != nil {
		d.writeMu.Unlock()
		t.Fatalf("GetForWrite: %v", err)
	}
	ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{
		InternalPrefixCompression: opts.IndexInternalPrefixCompression,
		InternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
	})
	ib.SetPageID(rootID)
	for i := range leafPtrs {
		var key []byte
		if i > 0 {
			key = leafSeps[i]
		}
		if err := ib.AddInternalChildRef(key, page.LeafLogChildRef(leafPtrs[i])); err != nil {
			d.writeMu.Unlock()
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	ib.FinishNoNode()
	var retired []uint64
	if oldState.RootPageID != 0 {
		retired = []uint64{oldState.RootPageID}
	}
	post, err := d.finalizeCommitLockedWithOptions(rootID, oldState.SystemRootPageID, retired, true, adaptive.Metrics{}, nil, false, nil, nil, nil, finalizeCommitOptions{
		durableIndex:             idx,
		expectedBaseCommitSeq:    oldState.CommitSeq,
		hasExpectedBaseCommitSeq: true,
	})
	d.writeMu.Unlock()
	if err != nil {
		t.Fatalf("finalizeCommitLockedWithOptions: %v", err)
	}
	d.finalizeCommitPostWork(post)

	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	gen1Rec := findLeafGenerationByFileID(t, manifest, rawFID1)
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	d.SetLeafPageLog(nil)

	_, preByFile, _, _ := collectHeight1LeafPtrsByFileID(t, d)
	if preByFile[rawFID2] != groups*gen2PerGroup+gen2Dense {
		t.Fatalf("unexpected pre-pack gen2 leaf count=%d", preByFile[rawFID2])
	}

	// Packing only gen1 (!Force) under the byte guard disables unselected
	// cross-gen absorption so gen1's 16 live leaves pack cleanly (< gen1.BytesTotal)
	// without falsely aborting or copying unselected gen2 leaves.
	packStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1Rec.GenerationID},
		Force:         false,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if packStats.ByteGuardRejected || packStats.LeafPagesCopied == 0 || len(packStats.CreatedFileIDs) == 0 {
		t.Fatalf("expected gen1 pack to publish without false byte-guard abort, got %+v", packStats)
	}
	_, postByFile, _, _ := collectHeight1LeafPtrsByFileID(t, d)
	if postByFile[rawFID1] != 0 {
		t.Fatalf("expected gen1 fully evacuated, remaining=%d", postByFile[rawFID1])
	}
	if postByFile[rawFID2] != preByFile[rawFID2] {
		t.Fatalf("unselected gen2 leaves changed during byte-guarded gen1 pack: pre=%d post=%d", preByFile[rawFID2], postByFile[rawFID2])
	}
	leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, opts, expected)
}

func TestLeafPackFastAuto_ConsolidationSlackScopedToConsolidationBytes(t *testing.T) {
	const (
		reclaimBytes       int64 = 100 << 20
		consolidationBytes int64 = 2 << 20
	)
	t.Run("mixed_reclaim_and_consolidation_scopes_slack_to_consolidation_only", func(t *testing.T) {
		plan := LeafGenerationPlan{
			CandidateGenerationIDs: []uint64{1, 2},
			Candidates: []LeafGenerationPlanGeneration{
				{GenerationID: 1, Eligible: true, ConsolidationEligible: false, BytesTotal: reclaimBytes},
				{GenerationID: 2, Eligible: true, ConsolidationEligible: true, BytesTotal: consolidationBytes},
			},
		}
		total := reclaimBytes + consolidationBytes
		got := leafPackFastAutoMaxPublishedPhysicalBytes(plan, total)
		want := total + consolidationBytes/20
		if got != want {
			t.Fatalf("leafPackFastAutoMaxPublishedPhysicalBytes(mixed) = %d, want %d (total=%d, oldFullSlack=%d)",
				got, want, total, total+total/20)
		}
	})

	t.Run("pure_reclaim_multi_gen_adds_zero_slack", func(t *testing.T) {
		plan := LeafGenerationPlan{
			CandidateGenerationIDs: []uint64{1, 2},
			Candidates: []LeafGenerationPlanGeneration{
				{GenerationID: 1, Eligible: true, ConsolidationEligible: false, BytesTotal: reclaimBytes},
				{GenerationID: 2, Eligible: true, ConsolidationEligible: false, BytesTotal: consolidationBytes},
			},
		}
		total := reclaimBytes + consolidationBytes
		if got := leafPackFastAutoMaxPublishedPhysicalBytes(plan, total); got != total {
			t.Fatalf("leafPackFastAutoMaxPublishedPhysicalBytes(pure reclaim) = %d, want %d", got, total)
		}
	})

	t.Run("single_consolidation_gen_adds_zero_slack", func(t *testing.T) {
		plan := LeafGenerationPlan{
			CandidateGenerationIDs: []uint64{2},
			Candidates: []LeafGenerationPlanGeneration{
				{GenerationID: 2, Eligible: true, ConsolidationEligible: true, BytesTotal: consolidationBytes},
			},
		}
		if got := leafPackFastAutoMaxPublishedPhysicalBytes(plan, consolidationBytes); got != consolidationBytes {
			t.Fatalf("leafPackFastAutoMaxPublishedPhysicalBytes(single gen) = %d, want %d", got, consolidationBytes)
		}
	})

	t.Run("tiny_consolidation_floors_slack_at_one_page", func(t *testing.T) {
		const tiny int64 = 16 << 10
		plan := LeafGenerationPlan{
			CandidateGenerationIDs: []uint64{1, 2},
			Candidates: []LeafGenerationPlanGeneration{
				{GenerationID: 1, Eligible: true, ConsolidationEligible: true, BytesTotal: tiny},
				{GenerationID: 2, Eligible: true, ConsolidationEligible: true, BytesTotal: tiny},
			},
		}
		total := 2 * tiny
		want := total + int64(page.PageSize)
		if got := leafPackFastAutoMaxPublishedPhysicalBytes(plan, total); got != want {
			t.Fatalf("leafPackFastAutoMaxPublishedPhysicalBytes(tiny consolidation) = %d, want %d", got, want)
		}
	})
}

func TestLeafPackFastAuto_LZ4K8SourceKeepsK4Cap(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	dir := t.TempDir()
	// Seed a legacy LZ4 K=8 generation while HotLeafBlockCodecMinLZ is false.
	opts := Options{
		ValueLog: ValueLogOptions{
			CompressionGoal:    CompressionGoalAuto,
			AllowOuterLeafZSTD: false,
		},
	}
	d, ll, gen1ID, expected := leafPackAutoMinLZBuildSealedGen(t, dir, opts, valuelog.BlockCodecLZ4, 8, 2500, 500, false)
	if err := ll.Close(); err != nil {
		t.Fatalf("ll.Close: %v", err)
	}
	d.SetLeafPageLog(nil)
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	bareOpts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			CompressionGoal:    CompressionGoalAuto,
			AllowOuterLeafZSTD: false,
		},
	}
	d, err := Open(bareOpts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Verify compaction-installed writer keeps LZ4 K=4 (16 KiB) cap.
	w, handoff, err := d.installCompactStorageLeafPageLog(CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("installCompactStorageLeafPageLog: %v", err)
	}
	if !w.effectiveLeafBlockCompression() || w.leafBlockCodec != valuelog.BlockCodecLZ4 {
		_ = handoff.cleanup()
		t.Fatalf("installed writer comp=%v codec=%v, want comp=true codec=LZ4", w.effectiveLeafBlockCompression(), w.leafBlockCodec)
	}
	if w.blockBatchMaxKLimit != 4 || w.blockBatchMaxRawCap != 4*page.PageSize {
		_ = handoff.cleanup()
		t.Fatalf("LZ4 K=8 source bypassed K=4 cap on compaction writer: maxK=%d maxRaw=%d, want 4 / %d",
			w.blockBatchMaxKLimit, w.blockBatchMaxRawCap, 4*page.PageSize)
	}
	if err := handoff.cleanup(); err != nil {
		t.Fatalf("handoff.cleanup: %v", err)
	}

	// Verify unpinned fast-auto LeafGenerationPack also keeps LZ4 K=4 cap.
	packStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen1ID},
		Force:         true,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if packStats.LeafFrameKChosen != 4 {
		t.Fatalf("LZ4 K=8 source chose LeafFrameKChosen=%d, want 4", packStats.LeafFrameKChosen)
	}
	if packStats.MaxLeafFrameK > 4 {
		t.Fatalf("LZ4 K=8 source wrote MaxLeafFrameK=%d, want <= 4", packStats.MaxLeafFrameK)
	}
	if len(packStats.CreatedFileIDs) == 0 {
		t.Fatalf("expected CreatedFileIDs, stats=%+v", packStats)
	}
	headers := readAllLeafGenerationFrameHeaders(t, dir, packStats.CreatedFileIDs[0])
	sawLZ4 := false
	for i, hdr := range headers {
		if int(hdr.K) > 4 {
			t.Fatalf("frame %d has K=%d > 4 on LZ4 fast-auto output", i, hdr.K)
		}
		if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
			if valuelog.BlockCodec(hdr.Reserved) != valuelog.BlockCodecLZ4 {
				t.Fatalf("frame %d codec=%v, want LZ4", i, valuelog.BlockCodec(hdr.Reserved))
			}
			sawLZ4 = true
		}
	}
	if !sawLZ4 {
		t.Fatalf("expected compressed LZ4 frames, headers=%+v", headers)
	}
	leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, bareOpts, expected)
}

func TestCompactStorageFull_ByteGuardRejectionContinuesToOtherGenerations(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	cases := []struct {
		name               string
		gen1OverwriteCount int
		gen2OverwriteCount int
		maxGenerations     int
	}{
		{
			name:               "default_multi_gen_halves_and_continues",
			gen1OverwriteCount: 60,
			gen2OverwriteCount: 1150,
			maxGenerations:     0,
		},
		{
			name:               "pass1_rejected_gen_skipped_pass2_packs_reclaimable_gen",
			gen1OverwriteCount: 300, // ~10% dead in ZSTD K=8 (still bloats under LZ4 K=4, ranks first!)
			gen2OverwriteCount: 180, // ~7% dead in LZ4 K=4 (reclaims cleanly under LZ4 K=4, ranks second!)
			maxGenerations:     1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: true,
				LeafPrefixCompression:      true,
				IndexColumnarLeaves:        true,
				IndexPackedValuePtr:        true,
				ValueLog: ValueLogOptions{
					CompressionGoal:    CompressionGoalAuto,
					AllowOuterLeafZSTD: false,
				},
			}
			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20, d.valueLogIdentityPins)
			ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
			d.SetLeafPageLog(ll)

			expected := make(map[string][]byte, 6000)
			writeRange := func(prefix string, start, end, ver int) {
				b := d.NewBatch()
				for i := start; i < end; i++ {
					k := fmt.Sprintf("%s/addr-%06d/denom-%02d", prefix, i, i%17)
					v := []byte(fmt.Sprintf(
						`{"account":"cosmos1%012d","denom":"uatom","amount":"%018d","height":%d,"tag":"byte_guard_multi_gen_record"}`,
						i, i*1000+ver, 22000000+ver,
					))
					expected[k] = append([]byte(nil), v...)
					if err := b.Set([]byte(k), v); err != nil {
						_ = b.Close()
						t.Fatalf("Set: %v", err)
					}
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					t.Fatalf("WriteSync: %v", err)
				}
				if err := b.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}

			// Gen 1: tightly packed ZSTD K=8 -> repacking into LZ4 K=4 inflates
			// physical bytes and triggers ByteGuardRejected.
			ll.setLeafBlockCompression(true)
			ll.leafBlockCodec = valuelog.BlockCodecZSTD
			ll.blockBatchMaxKLimit = 8
			ll.blockBatchMaxRawCap = 8 * page.PageSize
			writeRange("a-zstd", 0, 3000, 1)
			_, fid1 := currentLeafSegmentOrFatal(t, ll)
			rawFID1 := page.ValueLogSegmentID(fid1)

			// Gen 2: LZ4 K=4 -> clearly reclaimable under LZ4 K=4! Configure
			// the codec/geometry BEFORE rotateLeaf so the newly opened gen2
			// valuelog.Writer inherits LZ4 K=4.
			ll.leafBlockCodec = valuelog.BlockCodecLZ4
			ll.blockBatchMaxKLimit = 4
			ll.blockBatchMaxRawCap = 4 * page.PageSize
			if err := ll.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf 1: %v", err)
			}
			writeRange("b-lz4", 0, 2500, 1)
			_, fid2 := currentLeafSegmentOrFatal(t, ll)
			rawFID2 := page.ValueLogSegmentID(fid2)
			if err := ll.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf 2: %v", err)
			}

			// Gen 3 (writable): overwrite portions of gen1 and gen2 so both are
			// sealed and eligible.
			writeRange("a-zstd", 0, tc.gen1OverwriteCount, 2)
			writeRange("b-lz4", 0, tc.gen2OverwriteCount, 2)
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			manifest := loadLeafGenerationManifestOrFatal(t, dir)
			gen1 := findLeafGenerationByFileID(t, manifest, rawFID1)
			gen2 := findLeafGenerationByFileID(t, manifest, rawFID2)

			if err := ll.Close(); err != nil {
				t.Fatalf("ll.Close: %v", err)
			}
			d.SetLeafPageLog(nil)
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}

			d, err = Open(opts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}

			before := leafPackAutoMinLZScanDir(t, dir)
			compactOpts := CompactStorageOptions{
				Mode:                          CompactStorageFull,
				LeafPackMaxGenerationsPerPass: tc.maxGenerations,
			}
			stats, err := d.CompactStorage(context.Background(), compactOpts)
			if err != nil {
				t.Fatalf("CompactStorage(Full): %v", err)
			}
			after := leafPackAutoMinLZScanDir(t, dir)
			t.Logf("ByteGuard continuation (%s): gen1=%d gen2=%d packs=%d before=%+v after=%+v",
				tc.name, gen1.GenerationID, gen2.GenerationID, len(stats.LeafGenerationPacks), before, after)

			sawRejectedGen1 := false
			sawPackedGen2 := false
			for _, p := range stats.LeafGenerationPacks {
				if p.Pack.ByteGuardRejected && slices.Contains(p.Pack.SourceGenerationIDs, gen1.GenerationID) {
					sawRejectedGen1 = true
				}
				if !p.Pack.ByteGuardRejected && p.Pack.LeafPagesCopied > 0 && slices.Contains(p.Pack.SourceGenerationIDs, gen2.GenerationID) {
					sawPackedGen2 = true
				}
			}
			if !sawRejectedGen1 {
				t.Fatalf("expected gen1 (%d) to be rejected by byte guard, packs=%+v", gen1.GenerationID, stats.LeafGenerationPacks)
			}
			if !sawPackedGen2 {
				t.Fatalf("expected CompactStorageFull to continue past byte-guard rejection and pack gen2 (%d), packs=%+v", gen2.GenerationID, stats.LeafGenerationPacks)
			}
			manifestAfter := loadLeafGenerationManifestOrFatal(t, dir)
			for _, g := range manifestAfter.Generations {
				if g.GenerationID == gen2.GenerationID && g.State != leafGenerationStateDeleted {
					t.Fatalf("expected reclaimable gen2 (%d) to be deleted after pack+GC, got state=%s", gen2.GenerationID, g.State)
				}
			}
			if after.totalBytes >= before.totalBytes {
				t.Fatalf("expected total leaf_vlog bytes to shrink after compacting gen2: before=%d after=%d", before.totalBytes, after.totalBytes)
			}
			leafPackAutoMinLZVerifyKeysAndReopen(t, d, nil, dir, opts, expected)
		})
	}
}

func TestLeafPackFastAuto_LatePublishReservedBounds(t *testing.T) {
	// Verify the conservative per-page publish-time leaf append upper bound
	// exceeds an uncompressed 4 KiB grouped single-page frame + headers/cipher.
	minRequired := int64(page.PageSize + valuelog.HeaderSize + valuelog.FrameHeaderSize + 16)
	if leafPackLateAppendPageUpperBound <= minRequired {
		t.Fatalf("leafPackLateAppendPageUpperBound=%d <= minRequired=%d", leafPackLateAppendPageUpperBound, minRequired)
	}
}

func TestLeafPackFastAuto_SmallCompactCollectionWithDeferredSystemLeafDoesNotFalseReject(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	dir := t.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
		ValueLog: ValueLogOptions{
			CompressionGoal:    CompressionGoalAuto,
			AllowOuterLeafZSTD: false,
			PointerThreshold:   1024,
			Generational: ValueLogGenerationConfig{
				HotLeafBlockCodecMinLZ: true,
			},
		},
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20, d.valueLogIdentityPins)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.setLeafBlockCompression(true)
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	leafLog.blockBatchMaxKLimit = 8
	leafLog.blockBatchMaxRawCap = 8 * page.PageSize
	d.SetLeafPageLog(leafLog)
	defer func() {
		d.SetLeafPageLog(nil)
		_ = leafLog.Close()
		closeNoErr(t, d)
	}()

	if !leafPackWriterUsesCompactOuterLeaves(d.leafPageLog) {
		t.Fatal("expected installed rewriteWriter leafPageLog to report compact outer-leaf capability")
	}
	leafLog.leafDictUseRawPages = true
	if leafPackWriterUsesCompactOuterLeaves(d.leafPageLog) {
		t.Fatal("expected rewriteWriter with leafDictUseRawPages=true to report non-compact outer-leaf mode")
	}
	leafLog.leafDictUseRawPages = false

	// Seed a standalone sub-4KiB collection tree + 1-entry system collection
	// descriptor so SystemRootPageID has a single outer leaf (< 300 B compact)
	// and TotalSourceBytes < 4,192 B (leafPackLateAppendPageUpperBound).
	sysKeyStr := "collections/root/users/primary"
	sysKey := []byte(sysKeyStr)
	publishColRev := func(rev int) uint64 {
		mtCol := mustFrozenRawMemtable(
			t,
			"doc/0001", fmt.Sprintf(`{"name":"alice","rev":%d}`, rev),
			"doc/0002", `{"name":"bob","role":"member"}`,
		)
		colIt := mtCol.NewIterator(nil, nil)
		rootID, pErr := d.PublishOrderedRootIterator(d.State().RootPageID, colIt)
		_ = colIt.Close()
		if pErr != nil {
			t.Fatalf("PublishOrderedRootIterator(rev=%d): %v", rev, pErr)
		}
		mtSys := mustFrozenRawMemtable(t, sysKeyStr, encodeCollectionRootDescriptorRootID(rootID))
		sysIt := mtSys.NewIterator(nil, nil)
		if _, sErr := d.PublishSystemRootIterator(sysIt); sErr != nil {
			_ = sysIt.Close()
			t.Fatalf("PublishSystemRootIterator(rev=%d): %v", rev, sErr)
		}
		_ = sysIt.Close()
		return rootID
	}

	var colRoot uint64
	for round := 0; round < 6; round++ {
		colRoot = publishColRev(round)
	}
	rootEnc := []byte(encodeCollectionRootDescriptorRootID(colRoot))
	// Rotate to a new active generation so the sub-4KiB generation is sealed.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	if err := d.Set([]byte("active/anchor"), []byte("anchor-val")); err != nil {
		t.Fatalf("Set(anchor): %v", err)
	}

	snap := d.AcquireSnapshot()
	if _, ok := leafPackSingleSystemOuterLeaf(snap.idx.pager, snap.state.SystemRootPageID); !ok {
		_ = snap.Close()
		t.Fatal("expected single outer leaf in SystemRootPageID")
	}
	estBound := estimateDeferredSystemLeafLatePublishUpperBound(snap, []vacuumCollectionRootReplacement{
		{key: sysKey, value: rootEnc},
	}, true)
	_ = snap.Close()
	if estBound <= 0 || estBound >= 1024 {
		t.Fatalf("expected compact deferred system-leaf upper bound in (0, 1024), got %d", estBound)
	}

	plan, err := d.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{
		Force:                  true,
		MinPublishedAgeCommits: 1,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	var targetGen uint64
	var sourceBytes int64
	for _, g := range plan.Generations {
		if g.State == leafGenerationStateSealed && g.BytesDead > 0 {
			targetGen = g.GenerationID
			sourceBytes = g.BytesTotal
			break
		}
	}
	if targetGen == 0 {
		t.Fatalf("expected sealed generation with dead bytes in plan=%+v", plan.Generations)
	}
	if sourceBytes >= leafPackLateAppendPageUpperBound {
		t.Fatalf("fixture sourceBytes=%d must be < %d to reproduce sub-4KiB byte-guard check", sourceBytes, leafPackLateAppendPageUpperBound)
	}

	packStats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{targetGen},
		Force:         false,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack(Force=false): %v", err)
	}
	if packStats.ByteGuardRejected || packStats.LeafPagesCopied <= 0 {
		t.Fatalf("expected sub-4KiB compact collection pack to publish without false ByteGuardRejected, got %+v", packStats)
	}
}
