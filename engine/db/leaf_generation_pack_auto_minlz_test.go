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
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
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
