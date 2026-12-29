package db

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestLeafPackParallelMaxWorkers_BoundsZSTDAndPreservesFastCodecs(t *testing.T) {
	dummyDict := []byte("dummy-dict-bytes")

	cases := []struct {
		name       string
		ctx        *leafRefRewriteCtx
		defaultMax int
		want       int
	}{
		{
			name:       "nil_ctx",
			ctx:        nil,
			defaultMax: 16,
			want:       16,
		},
		{
			name: "minlz_block_preserves_16",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecMinLZ,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
				},
			},
			defaultMax: 16,
			want:       16,
		},
		{
			name: "lz4_block_preserves_16",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecLZ4,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
				},
			},
			defaultMax: 16,
			want:       16,
		},
		{
			name: "uncompressed_preserves_16",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecZSTD,
					leafBlockCompression:    false,
					leafBlockCompressionSet: true,
					leafBlockZSTDLevel:      zstd.SpeedBetterCompression,
				},
			},
			defaultMax: 16,
			want:       16,
		},
		{
			name: "zstd_block_default_caps_at_6",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecZSTD,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
					leafBlockZSTDLevel:      zstd.SpeedDefault,
				},
			},
			defaultMax: 16,
			want:       leafPackMaxZSTDWorkers,
		},
		{
			name: "zstd_block_better_caps_at_4",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecZSTD,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
					leafBlockZSTDLevel:      zstd.SpeedBetterCompression,
				},
			},
			defaultMax: 16,
			want:       leafPackMaxZSTDBetterWorkers,
		},
		{
			name: "zstd_dict_fastest_promoted_to_default_caps_at_6",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecMinLZ,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
					leafBlockZSTDLevel:      zstd.SpeedFastest,
					leafDictID:              42,
					leafDict:                dummyDict,
				},
			},
			defaultMax: 16,
			want:       leafPackMaxZSTDWorkers,
		},
		{
			name: "zstd_dict_better_caps_at_4",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecZSTD,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
					leafBlockZSTDLevel:      zstd.SpeedBetterCompression,
					leafDictID:              42,
					leafDict:                dummyDict,
				},
			},
			defaultMax: 16,
			want:       leafPackMaxZSTDBetterWorkers,
		},
		{
			name: "heterogeneous_per_source_profile_with_zstd_better_caps_at_4",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecMinLZ,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
				},
				defaultLeafProfile: leafPackEncodingProfile{
					codec:            valuelog.BlockCodecMinLZ,
					blockCompression: true,
				},
				sourceLeafProfileByFile: map[uint32]leafPackEncodingProfile{
					1: {codec: valuelog.BlockCodecMinLZ, blockCompression: true},
					2: {
						codec:            valuelog.BlockCodecZSTD,
						blockCompression: true,
						zstdLevel:        compresspolicy.ZSTDLevelBetter,
					},
				},
			},
			defaultMax: 16,
			want:       leafPackMaxZSTDBetterWorkers,
		},
		{
			name: "respects_smaller_default_max",
			ctx: &leafRefRewriteCtx{
				writer: &rewriteWriter{
					leafBlockCodec:          valuelog.BlockCodecZSTD,
					leafBlockCompression:    true,
					leafBlockCompressionSet: true,
					leafBlockZSTDLevel:      zstd.SpeedBetterCompression,
				},
			},
			defaultMax: 2,
			want:       2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.ctx.leafPackParallelMaxWorkers(tc.defaultMax); got != tc.want {
				t.Fatalf("leafPackParallelMaxWorkers(%d) = %d, want %d", tc.defaultMax, got, tc.want)
			}
		})
	}
}

func TestLeafRefRewriteCtx_ReleaseLeafPackScratchClearsState(t *testing.T) {
	rc := &leafRefRewriteCtx{
		leafFramePreparers: []*valuelog.FramePreparer{
			valuelog.NewFramePreparer(),
			valuelog.NewFramePreparer(),
		},
		leafCoalesceScratches: []leafCoalesceWorkerScratch{
			{
				records:      []valuelog.Record{{RID: 1, Value: []byte("abc")}},
				compactArena: make([]byte, 4096),
			},
		},
		coalesceFrames:      make([]coalesceEncodedFrame, 4),
		coalesceFrameRanges: make([]leafPackFrameRange, 4),
		coalescePagesBuf:    make([][]byte, 4),
		coalesceWaveArena:   make([]byte, 16384),
		coalesceOrigEntries: []internalRewriteEntry{{key: []byte("k")}},
		leafBatchArena:      make([]byte, 8192),
		leafBatchPages:      make([][]byte, 2),
		leafBatchValuePtrs:  make([]page.ValuePtr, 2),
		leafScratch:         make([]byte, page.PageSize),
		leafReadWindowInit:  true,
	}

	rc.releaseLeafPackScratch()

	if rc.leafFramePreparers != nil ||
		rc.leafCoalesceScratches != nil ||
		rc.coalesceFrames != nil ||
		rc.coalesceFrameRanges != nil ||
		rc.coalescePagesBuf != nil ||
		rc.coalesceWaveArena != nil ||
		rc.coalesceOrigEntries != nil ||
		rc.leafBatchArena != nil ||
		rc.leafBatchPages != nil ||
		rc.leafBatchValuePtrs != nil ||
		rc.leafScratch != nil ||
		rc.leafReadWindowInit {
		t.Fatalf("releaseLeafPackScratch left non-zero fields on leafRefRewriteCtx")
	}
}

func TestCompactStorageFull_StorageDenseMultiGenCoalesceRoundTrip(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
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
			CompressionGoal: CompressionGoalBalanced,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.setLeafBlockCompression(true)
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	d.SetLeafPageLog(leafLog)

	// Write multiple rotated leaf generations with interleaved updates/deletes
	// so we produce multiple sealed outer-leaf generations and trigger mixed
	// primary + cross-gen coalescing waves under CompressionGoalStorageDense.
	const totalKeys = 6000
	expected := make(map[string][]byte, totalKeys)
	writeWave := func(start, end int, suffix string) {
		b := d.NewBatch()
		defer b.Close()
		for i := start; i < end; i++ {
			k := fmt.Sprintf("acct/v1/s%02d/k%06d", i%16, i)
			v := fmt.Sprintf(`{"k":%d,"wave":"%s","region":"us-west-%d","tenant":"t%02d","payload":"structured-zstd-compact-rss-test-value-%06d"}`,
				i, suffix, i%4, i%32, i)
			if err := b.Set([]byte(k), []byte(v)); err != nil {
				t.Fatalf("batch.Set: %v", err)
			}
			expected[k] = []byte(v)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("batch.Write: %v", err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush: %v", err)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("leafLog.rotateLeaf: %v", err)
		}
	}

	writeWave(0, 2000, "w1")
	writeWave(1000, 4000, "w2")
	writeWave(3000, totalKeys, "w3")
	// Delete every 3rd key to create sparse outer leaves that exercise
	// multi-wave cross-gen coalescing.
	delBatch := d.NewBatch()
	for i := 0; i < totalKeys; i += 3 {
		k := fmt.Sprintf("acct/v1/s%02d/k%06d", i%16, i)
		if err := delBatch.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		delete(expected, k)
	}
	if err := delBatch.Write(); err != nil {
		t.Fatalf("delBatch.Write: %v", err)
	}
	_ = delBatch.Close()
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush(del): %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	denseOpts := opts
	denseOpts.ValueLog.CompressionGoal = CompressionGoalStorageDense
	d2, err := Open(denseOpts)
	if err != nil {
		t.Fatalf("Open(StorageDense): %v", err)
	}
	defer d2.Close()

	leafLog2 := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog2.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog2.setLeafBlockCompression(true)
	leafLog2.leafBlockCodec = valuelog.BlockCodecMinLZ
	d2.SetLeafPageLog(leafLog2)
	defer func() { _ = leafLog2.Close() }()

	stats, err := d2.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStorageFull: %v", err)
	}
	packedFrames := 0
	for _, run := range stats.LeafGenerationPacks {
		if run.Ran && !run.Pack.ByteGuardRejected && run.Pack.LeafFramesWritten > 0 {
			packedFrames += run.Pack.LeafFramesWritten
		}
	}
	if packedFrames == 0 {
		t.Fatalf("expected non-rejected CompactStorageFull leaf pack writing frames, got %+v", stats.LeafGenerationPacks)
	}

	// Verify 100% key/value parity after ZSTD dict compaction & wave-arena coalescing.
	it, err := d2.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer it.Close()
	seen := 0
	for it.Valid() {
		k := string(it.Key())
		want, ok := expected[k]
		if !ok {
			t.Fatalf("unexpected key %q after CompactStorageFull", k)
		}
		if !bytes.Equal(it.Value(), want) {
			t.Fatalf("value mismatch for key %q: got=%q want=%q", k, it.Value(), want)
		}
		seen++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	if seen != len(expected) {
		t.Fatalf("key count mismatch after CompactStorageFull: got=%d want=%d", seen, len(expected))
	}
}
