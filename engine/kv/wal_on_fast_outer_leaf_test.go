package kv_test

import (
	"fmt"
	"testing"

	treedb "treedb.dev"
)

func TestWALOnFast256B_LiveOuterLeafUsesMinLZWithLZ4FallbackAndOptInUsesZSTD(t *testing.T) {
	const numKeys = 1200

	expected := make(map[string][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("k%020d", i)
		v := fmt.Sprintf(`{"id":%08d,"kind":"commit","collection":"app.bsky.feed.post","op":"create","did":"did:plc:user%08d","ts":1733800000,"seq":%09d,"lang":"en","tags":["treedb","bench","kv"],"text":"outer leaf codec verification payload %08d"}`,
			i, i%1024, i, i)
		expected[k] = []byte(v)
	}

	writeAndCheckpoint := func(t *testing.T, opts treedb.Options) {
		t.Helper()
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		b := d.NewBatch()
		for k, v := range expected {
			if err := b.Set([]byte(k), v); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Batch.Close: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	t.Run("default_relaxed_uses_minlz_live", func(t *testing.T) {
		t.Setenv("TREEDB_LEAF_VLOG_HOT_MINLZ", "")
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		if opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("ProfileCommandWALRelaxed AllowOuterLeafZSTD=true, want false")
		}
		if opts.ValueLog.BlockCodec != treedb.ValueLogBlockAuto {
			t.Fatalf("ProfileCommandWALRelaxed BlockCodec=%v, want ValueLogBlockAuto", opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.ReadIntegrity != treedb.IntegrityVerify {
			t.Fatalf("ProfileCommandWALRelaxed ReadIntegrity=%v, want IntegrityVerify", opts.ValueLog.ReadIntegrity)
		}
		if !opts.ValueLog.CurrentWritableMmap {
			t.Fatalf("ProfileCommandWALRelaxed CurrentWritableMmap=false, want true")
		}
		opts.FlushThreshold = 256 << 10
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		writeAndCheckpoint(t, opts)

		zstdFrames, lz4Frames, minlzFrames, segPaths := countLeafVlogCodecs(t, dir)
		if minlzFrames == 0 || lz4Frames != 0 || zstdFrames != 0 {
			t.Fatalf("default relaxed live leaf_vlog codecs: zstd=%d lz4=%d minlz=%d segs=%d, want minlz>0 and zstd=lz4=0", zstdFrames, lz4Frames, minlzFrames, len(segPaths))
		}

		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		verifyAllKeys(t, reopened, expected)
		if err := reopened.Close(); err != nil {
			t.Fatalf("Reopen.Close: %v", err)
		}
	})

	for _, envVal := range []string{"0", "false", "off"} {
		t.Run("env_disable_hot_minlz_"+envVal+"_uses_lz4_live", func(t *testing.T) {
			t.Setenv("TREEDB_LEAF_VLOG_HOT_MINLZ", envVal)
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
			opts.FlushThreshold = 256 << 10
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			opts.BackgroundIndexVacuumInterval = -1
			opts.DisableBackgroundPrune = true

			writeAndCheckpoint(t, opts)

			zstdFrames, lz4Frames, minlzFrames, segPaths := countLeafVlogCodecs(t, dir)
			if lz4Frames == 0 || minlzFrames != 0 || zstdFrames != 0 {
				t.Fatalf("TREEDB_LEAF_VLOG_HOT_MINLZ=%q leaf_vlog codecs: zstd=%d lz4=%d minlz=%d segs=%d, want lz4>0 and zstd=minlz=0", envVal, zstdFrames, lz4Frames, minlzFrames, len(segPaths))
			}

			reopened, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			verifyAllKeys(t, reopened, expected)
			if err := reopened.Close(); err != nil {
				t.Fatalf("Reopen.Close: %v", err)
			}
		})
	}

	t.Run("relaxed_opt_in_allow_outer_leaf_zstd", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.FlushThreshold = 256 << 10
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		writeAndCheckpoint(t, opts)

		zstdFrames, lz4Frames, minlzFrames, segPaths := countLeafVlogCodecs(t, dir)
		if zstdFrames == 0 || lz4Frames != 0 || minlzFrames != 0 {
			t.Fatalf("opt-in relaxed leaf_vlog codecs: zstd=%d lz4=%d minlz=%d segs=%d, want zstd>0 and lz4=minlz=0", zstdFrames, lz4Frames, minlzFrames, len(segPaths))
		}

		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		verifyAllKeys(t, reopened, expected)
		if err := reopened.Close(); err != nil {
			t.Fatalf("Reopen.Close: %v", err)
		}
	})

	t.Run("durable_defaults_use_minlz_live", func(t *testing.T) {
		t.Setenv("TREEDB_LEAF_VLOG_HOT_MINLZ", "")
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		if opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("ProfileCommandWALDurable AllowOuterLeafZSTD=true, want false")
		}
		opts.FlushThreshold = 256 << 10
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		writeAndCheckpoint(t, opts)

		zstdFrames, lz4Frames, minlzFrames, segPaths := countLeafVlogCodecs(t, dir)
		if minlzFrames == 0 || lz4Frames != 0 || zstdFrames != 0 {
			t.Fatalf("default durable live leaf_vlog codecs: zstd=%d lz4=%d minlz=%d segs=%d, want minlz>0 and zstd=lz4=0", zstdFrames, lz4Frames, minlzFrames, len(segPaths))
		}
	})
}
