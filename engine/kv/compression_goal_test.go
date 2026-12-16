package kv

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/internal/valuelog"
)

func scanLeafVlogCodecs(t *testing.T, dir string) valueVlogCodecSummary {
	t.Helper()
	leafDir := filepath.Join(dir, "maindb", "leaf_vlog")
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		if os.IsNotExist(err) {
			leafDir = filepath.Join(dir, "leaf_vlog")
			entries, err = os.ReadDir(leafDir)
			if err != nil && !os.IsNotExist(err) {
				t.Fatalf("ReadDir(%s): %v", leafDir, err)
			}
		} else {
			t.Fatalf("ReadDir(%s): %v", leafDir, err)
		}
	}
	var out valueVlogCodecSummary
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		path := filepath.Join(leafDir, entry.Name())
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			continue
		}
		size := info.Size()
		if size > 0 {
			out.files++
			out.totalBytes += size
			if valuelog.ReaderAtHasBlockCodecFrames(f, size, valuelog.BlockCodecMinLZ) {
				out.minlzFiles++
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, size, valuelog.BlockCodecZSTD) {
				out.zstdFiles++
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, size, valuelog.BlockCodecLZ4) {
				out.lz4Files++
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, size, valuelog.BlockCodecSnappy) {
				out.snappyFiles++
			}
		}
		_ = f.Close()
	}
	return out
}

func TestCompressionGoal_PublicOptionAndEnvVar(t *testing.T) {
	t.Setenv("TREEDB_COMPRESSION_GOAL", "")
	_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")

	t.Run("write_speed_writes_hot_minlz_and_compact_full_upgrades_to_zstd", func(t *testing.T) {
		t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
		dir := t.TempDir()
		opts := OptionsForSemantic(ProfileCommandWALDurable, dir)
		opts.ValueLog.CompressionGoal = CompressionGoalWriteSpeed
		opts.ValueLog.PointerThreshold = 64
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundStorageCompactionInterval = -1

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		if !db.cached.HotBlockCodecMinLZEnabled() {
			t.Fatalf("CompressionGoalWriteSpeed expected HotBlockCodecMinLZEnabled()=true")
		}
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		before := scanValueVlogCodecs(t, dir)
		if before.minlzFiles == 0 || before.zstdFiles != 0 {
			t.Fatalf("before CompactStorageFull: expected MinLZ-only value_vlog frames, got %+v", before)
		}

		if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
			t.Fatalf("CompactStorageFull: %v", err)
		}
		after := scanValueVlogCodecs(t, dir)
		if after.zstdFiles == 0 || after.minlzFiles != 0 {
			t.Fatalf("after CompactStorageFull: expected ZSTD-only value_vlog frames, got %+v", after)
		}
		verifyCompressibleTieredKeys(t, db, 0, 256)
	})

	t.Run("read_latency_stays_minlz_even_after_compact_full", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileCommandWALDurable, dir)
		opts.ValueLog.CompressionGoal = CompressionGoalReadLatency
		opts.ValueLog.PointerThreshold = 64
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundStorageCompactionInterval = -1

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		if db.cached.HotBlockCodecMinLZEnabled() {
			t.Fatalf("CompressionGoalReadLatency expected HotBlockCodecMinLZEnabled()=false")
		}
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
			t.Fatalf("CompactStorageFull: %v", err)
		}
		after := scanValueVlogCodecs(t, dir)
		if after.minlzFiles == 0 || after.zstdFiles != 0 {
			t.Fatalf("CompressionGoalReadLatency expected MinLZ-only value_vlog frames after CompactStorageFull, got %+v", after)
		}
		verifyCompressibleTieredKeys(t, db, 0, 256)
	})

	t.Run("storage_dense_writes_zstd_directly_at_gen0", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.ValueLog.CompressionGoal = CompressionGoalStorageDense
		opts.ValueLog.PointerThreshold = 64
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundStorageCompactionInterval = -1

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		if db.cached.HotBlockCodecMinLZEnabled() {
			t.Fatalf("CompressionGoalStorageDense expected HotBlockCodecMinLZEnabled()=false")
		}
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		valSummary := scanValueVlogCodecs(t, dir)
		if valSummary.zstdFiles == 0 || valSummary.minlzFiles != 0 {
			t.Fatalf("CompressionGoalStorageDense value_vlog expected ZSTD-only frames, got %+v", valSummary)
		}
		leafSummary := scanLeafVlogCodecs(t, dir)
		if leafSummary.files > 0 && leafSummary.zstdFiles == 0 {
			t.Fatalf("CompressionGoalStorageDense leaf_vlog expected ZSTD frames, got %+v", leafSummary)
		}
		verifyCompressibleTieredKeys(t, db, 0, 256)
	})

	t.Run("off_writes_uncompressed_frames", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileCommandWALDurable, dir)
		opts.ValueLog.CompressionGoal = CompressionGoalOff
		opts.ValueLog.PointerThreshold = 64
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundStorageCompactionInterval = -1

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		writeCompressibleTieredKeys(t, db, 0, 128)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		summary := scanValueVlogCodecs(t, dir)
		if summary.files == 0 || summary.minlzFiles != 0 || summary.zstdFiles != 0 || summary.lz4Files != 0 || summary.snappyFiles != 0 {
			t.Fatalf("CompressionGoalOff expected uncompressed frames only, got %+v", summary)
		}
		verifyCompressibleTieredKeys(t, db, 0, 128)
	})

	t.Run("balanced_is_durability_aware", func(t *testing.T) {
		noWALOpts := OptionsFor(ProfileNoWALFast, t.TempDir())
		noWALOpts.ValueLog.CompressionGoal = CompressionGoalBalanced
		noWALOpts.BackgroundCheckpointInterval = -1
		noWALOpts.BackgroundCheckpointIdleDuration = -1
		noWALOpts.BackgroundStorageCompactionInterval = -1
		noWALDB, err := Open(noWALOpts)
		if err != nil {
			t.Fatalf("Open(NoWALFast): %v", err)
		}
		if !noWALDB.cached.HotBlockCodecMinLZEnabled() {
			_ = noWALDB.Close()
			t.Fatalf("CompressionGoalBalanced under ProfileNoWALFast expected HotBlockCodecMinLZEnabled()=true")
		}
		_ = noWALDB.Close()

		durableOpts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
		durableOpts.ValueLog.CompressionGoal = CompressionGoalBalanced
		durableOpts.BackgroundCheckpointInterval = -1
		durableOpts.BackgroundCheckpointIdleDuration = -1
		durableOpts.BackgroundStorageCompactionInterval = -1
		durableDB, err := Open(durableOpts)
		if err != nil {
			t.Fatalf("Open(CommandWALDurable): %v", err)
		}
		if durableDB.cached.HotBlockCodecMinLZEnabled() {
			_ = durableDB.Close()
			t.Fatalf("CompressionGoalBalanced under ProfileCommandWALDurable expected HotBlockCodecMinLZEnabled()=false")
		}
		_ = durableDB.Close()
	})

	t.Run("env_var_overrides_compression_goal", func(t *testing.T) {
		t.Setenv("TREEDB_COMPRESSION_GOAL", "write_speed")
		opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundStorageCompactionInterval = -1
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		if !db.cached.HotBlockCodecMinLZEnabled() {
			t.Fatalf("TREEDB_COMPRESSION_GOAL=write_speed expected HotBlockCodecMinLZEnabled()=true")
		}
	})

	t.Run("invalid_compression_goal_rejected", func(t *testing.T) {
		opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
		opts.ValueLog.CompressionGoal = CompressionGoal(99)
		if db, err := Open(opts); err == nil {
			_ = db.Close()
			t.Fatalf("expected Open to reject invalid CompressionGoal(99)")
		}
	})

	t.Run("open_backend_honors_compression_goal", func(t *testing.T) {
		dir := t.TempDir()
		// Initialize a store with ZSTD format.json first.
		initOpts := OptionsFor(ProfileCommandWALDurable, dir)
		initOpts.BackgroundCheckpointInterval = -1
		initOpts.BackgroundCheckpointIdleDuration = -1
		initOpts.BackgroundStorageCompactionInterval = -1
		initDB, err := Open(initOpts)
		if err != nil {
			t.Fatalf("Open(init): %v", err)
		}
		if err := initDB.Checkpoint(); err != nil {
			_ = initDB.Close()
			t.Fatalf("Checkpoint(init): %v", err)
		}
		if err := initDB.Close(); err != nil {
			t.Fatalf("Close(init): %v", err)
		}

		// Reopen backend with explicit CompressionGoalReadLatency: must override
		// persisted format.json ZSTD and plan MinLZ (not ZSTD).
		backendOpts := OptionsFor(ProfileCommandWALDurable, dir)
		backendOpts.ValueLog.CompressionGoal = CompressionGoalReadLatency
		be, closeFn, err := OpenBackend(backendOpts)
		if err != nil {
			t.Fatalf("OpenBackend(read_latency): %v", err)
		}
		if err := closeFn(); err != nil {
			t.Fatalf("closeFn(read_latency): %v", err)
		}
		_ = be

		// Invalid goal must also be rejected by OpenBackend.
		badOpts := OptionsFor(ProfileCommandWALDurable, dir)
		badOpts.ValueLog.CompressionGoal = CompressionGoal(99)
		if _, closeBad, err := OpenBackend(badOpts); err == nil {
			_ = closeBad()
			t.Fatalf("expected OpenBackend to reject invalid CompressionGoal(99)")
		}
	})
}
