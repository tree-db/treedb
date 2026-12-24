package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/template"
	"treedb.dev/internal/valuelog"
)

func listValueVlogFileIDs(t *testing.T, dir string) []uint32 {
	t.Helper()
	vlogDir := filepath.Join(dir, "maindb", "value_vlog")
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		if os.IsNotExist(err) {
			vlogDir = filepath.Join(dir, "value_vlog")
			entries, err = os.ReadDir(vlogDir)
			if err != nil && !os.IsNotExist(err) {
				t.Fatalf("ReadDir(%s): %v", vlogDir, err)
			}
		} else {
			t.Fatalf("ReadDir(%s): %v", vlogDir, err)
		}
	}
	var ids []uint32
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		if id, ok := ParseValueLogSegmentFileID(entry.Name()); ok {
			ids = append(ids, id)
		}
	}
	return ids
}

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
		t.Setenv("TREEDB_COMPRESSION_GOAL", "")
		_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")

		dir := t.TempDir()
		// Initialize a store with ZSTD value_vlog records and persisted format.json.
		initOpts := OptionsFor(ProfileCommandWALDurable, dir)
		initOpts.ValueLog.PointerThreshold = 64
		initOpts.BackgroundCheckpointInterval = -1
		initOpts.BackgroundCheckpointIdleDuration = -1
		initOpts.BackgroundStorageCompactionInterval = -1
		initDB, err := Open(initOpts)
		if err != nil {
			t.Fatalf("Open(init): %v", err)
		}
		writeCompressibleTieredKeys(t, initDB, 0, 256)
		if err := initDB.Checkpoint(); err != nil {
			_ = initDB.Close()
			t.Fatalf("Checkpoint(init): %v", err)
		}
		if err := initDB.Close(); err != nil {
			t.Fatalf("Close(init): %v", err)
		}
		before := scanValueVlogCodecs(t, dir)
		if before.zstdFiles == 0 {
			t.Fatalf("before OpenBackend rewrite: expected ZSTD value_vlog files, got %+v", before)
		}

		// Reopen backend with explicit CompressionGoalReadLatency: must override
		// persisted format.json ZSTD and rewrite all segments to a fast
		// non-ZSTD block codec (MinLZ/LZ4/Snappy; BalanceReadLatency weights
		// measured decode latency, so LZ4 legitimately beats MinLZ on hosts
		// where its decode timing is lower).
		backendOpts := OptionsFor(ProfileCommandWALDurable, dir)
		backendOpts.ValueLog.CompressionGoal = CompressionGoalReadLatency
		be, closeFn, err := OpenBackend(backendOpts)
		if err != nil {
			t.Fatalf("OpenBackend(read_latency): %v", err)
		}
		srcIDs := listValueVlogFileIDs(t, dir)
		if len(srcIDs) == 0 {
			_ = closeFn()
			t.Fatalf("expected non-empty value_vlog FileIDs before OpenBackend rewrite")
		}
		rewriteStats, err := be.ValueLogRewriteOnline(context.Background(), treedbdb.ValueLogRewriteOnlineOptions{
			SourceFileIDs:        srcIDs,
			RotateActiveSegments: true,
			SyncEachBatch:        true,
		})
		if err != nil {
			_ = closeFn()
			t.Fatalf("ValueLogRewriteOnline(read_latency): %v", err)
		}
		// Advance past both durable meta slots so the pre-rewrite root no
		// longer pins the old ZSTD source segments during ValueLogGC.
		if err := be.Checkpoint(); err != nil {
			_ = closeFn()
			t.Fatalf("Checkpoint(read_latency, 1): %v", err)
		}
		if err := be.ApplySystemOps([]treedbdb.SystemKVOp{
			{Key: []byte("sys/test/open-backend-gc-slot-advance"), Value: []byte("1")},
		}, true); err != nil {
			_ = closeFn()
			t.Fatalf("ApplySystemOps(read_latency): %v", err)
		}
		if err := be.Checkpoint(); err != nil {
			_ = closeFn()
			t.Fatalf("Checkpoint(read_latency, 2): %v", err)
		}
		gcStats, err := be.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{
			ObservedSourceFileIDs:            srcIDs,
			ObservedSourceAssumeUnreferenced: true,
			ObservedSourceReclaimActive:      true,
		})
		if err != nil {
			_ = closeFn()
			t.Fatalf("ValueLogGC(read_latency): %v", err)
		}
		if err := closeFn(); err != nil {
			t.Fatalf("closeFn(read_latency): %v", err)
		}
		after := scanValueVlogCodecs(t, dir)
		fastFiles := after.minlzFiles + after.lz4Files + after.snappyFiles
		if fastFiles == 0 || after.zstdFiles != 0 {
			t.Fatalf("after OpenBackend(read_latency) rewrite+gc: expected fast non-ZSTD-only value_vlog (minlz/lz4/snappy), got %+v (rewrite=%+v gc=%+v)", after, rewriteStats, gcStats)
		}

		// Reopen via OpenBackend with TREEDB_COMPRESSION_GOAL=storage_dense env override:
		// must override persisted format.json and rewrite back to ZSTD.
		t.Setenv("TREEDB_COMPRESSION_GOAL", "storage_dense")
		envOpts := OptionsFor(ProfileCommandWALDurable, dir)
		envBe, closeEnvFn, err := OpenBackend(envOpts)
		if err != nil {
			t.Fatalf("OpenBackend(env storage_dense): %v", err)
		}
		srcIDsAfter := listValueVlogFileIDs(t, dir)
		envRewriteStats, err := envBe.ValueLogRewriteOnline(context.Background(), treedbdb.ValueLogRewriteOnlineOptions{
			SourceFileIDs:        srcIDsAfter,
			RotateActiveSegments: true,
			SyncEachBatch:        true,
		})
		if err != nil {
			_ = closeEnvFn()
			t.Fatalf("ValueLogRewriteOnline(env storage_dense): %v", err)
		}
		if err := envBe.Checkpoint(); err != nil {
			_ = closeEnvFn()
			t.Fatalf("Checkpoint(env storage_dense, 1): %v", err)
		}
		if err := envBe.ApplySystemOps([]treedbdb.SystemKVOp{
			{Key: []byte("sys/test/open-backend-gc-slot-advance"), Value: []byte("2")},
		}, true); err != nil {
			_ = closeEnvFn()
			t.Fatalf("ApplySystemOps(env storage_dense): %v", err)
		}
		if err := envBe.Checkpoint(); err != nil {
			_ = closeEnvFn()
			t.Fatalf("Checkpoint(env storage_dense, 2): %v", err)
		}
		envGCStats, err := envBe.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{
			ObservedSourceFileIDs:            srcIDsAfter,
			ObservedSourceAssumeUnreferenced: true,
			ObservedSourceReclaimActive:      true,
		})
		if err != nil {
			_ = closeEnvFn()
			t.Fatalf("ValueLogGC(env storage_dense): %v", err)
		}
		if err := closeEnvFn(); err != nil {
			t.Fatalf("closeEnvFn(storage_dense): %v", err)
		}
		afterEnv := scanValueVlogCodecs(t, dir)
		if afterEnv.zstdFiles == 0 || afterEnv.minlzFiles != 0 || afterEnv.lz4Files != 0 || afterEnv.snappyFiles != 0 {
			t.Fatalf("after OpenBackend(env storage_dense) rewrite+gc: expected ZSTD-only value_vlog, got %+v (rewrite=%+v gc=%+v)", afterEnv, envRewriteStats, envGCStats)
		}
		t.Setenv("TREEDB_COMPRESSION_GOAL", "")
		_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")

		// Invalid goal must also be rejected by OpenBackend.
		badOpts := OptionsFor(ProfileCommandWALDurable, dir)
		badOpts.ValueLog.CompressionGoal = CompressionGoal(99)
		if _, closeBad, err := OpenBackend(badOpts); err == nil {
			_ = closeBad()
			t.Fatalf("expected OpenBackend to reject invalid CompressionGoal(99)")
		}
	})

	t.Run("read_latency_and_off_suppress_leaf_dict_publication", func(t *testing.T) {
		t.Setenv("TREEDB_COMPRESSION_GOAL", "")
		_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")

		// CompressionGoalReadLatency + CompactStorageFull must NOT publish an
		// outer_leaf dictionary and must keep leaf_vlog free of ZSTD frames.
		readLatDir := t.TempDir()
		readLatOpts := OptionsForSemantic(ProfileCommandWALDurable, readLatDir)
		readLatOpts.ValueLog.CompressionGoal = CompressionGoalReadLatency
		readLatOpts.ValueLog.PointerThreshold = 64
		readLatOpts.BackgroundCheckpointInterval = -1
		readLatOpts.BackgroundCheckpointIdleDuration = -1
		readLatOpts.BackgroundStorageCompactionInterval = -1
		readLatDB, err := Open(readLatOpts)
		if err != nil {
			t.Fatalf("Open(read_latency): %v", err)
		}
		writeCompressibleTieredKeys(t, readLatDB, 0, 512)
		if err := readLatDB.Checkpoint(); err != nil {
			_ = readLatDB.Close()
			t.Fatalf("Checkpoint(read_latency): %v", err)
		}
		if _, err := readLatDB.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
			_ = readLatDB.Close()
			t.Fatalf("CompactStorageFull(read_latency): %v", err)
		}
		leafDictID, err := dictdb.New(readLatDB.backend).GetCurrentForClass(context.Background(), "outer_leaf")
		if err != nil {
			_ = readLatDB.Close()
			t.Fatalf("GetCurrentForClass(outer_leaf): %v", err)
		}
		if leafDictID != 0 {
			_ = readLatDB.Close()
			t.Fatalf("CompressionGoalReadLatency CompactStorageFull published outer_leaf dictID=%d, want 0", leafDictID)
		}
		leafSummary := scanLeafVlogCodecs(t, readLatDir)
		if leafSummary.zstdFiles != 0 {
			_ = readLatDB.Close()
			t.Fatalf("CompressionGoalReadLatency leaf_vlog expected 0 ZSTD files after CompactStorageFull, got %+v", leafSummary)
		}
		verifyCompressibleTieredKeys(t, readLatDB, 0, 512)
		if err := readLatDB.Close(); err != nil {
			t.Fatalf("Close(read_latency): %v", err)
		}

		// CompressionGoalOff + ValueLogRewriteOnline must NOT train/publish a leaf dict.
		offDir := t.TempDir()
		offOpts := OptionsFor(ProfileCommandWALDurable, offDir)
		offOpts.ValueLog.CompressionGoal = CompressionGoalOff
		offOpts.ValueLog.PointerThreshold = 64
		offOpts.BackgroundCheckpointInterval = -1
		offOpts.BackgroundCheckpointIdleDuration = -1
		offOpts.BackgroundStorageCompactionInterval = -1
		offDB, err := Open(offOpts)
		if err != nil {
			t.Fatalf("Open(off): %v", err)
		}
		writeCompressibleTieredKeys(t, offDB, 0, 512)
		if err := offDB.Checkpoint(); err != nil {
			_ = offDB.Close()
			t.Fatalf("Checkpoint(off): %v", err)
		}
		if _, err := offDB.backend.ValueLogRewriteOnline(context.Background(), treedbdb.ValueLogRewriteOnlineOptions{
			MinSegmentAge:  -1,
			MaxSourceBytes: 1 << 30,
		}); err != nil {
			_ = offDB.Close()
			t.Fatalf("ValueLogRewriteOnline(off): %v", err)
		}
		offLeafDictID, err := dictdb.New(offDB.backend).GetCurrentForClass(context.Background(), "outer_leaf")
		if err != nil {
			_ = offDB.Close()
			t.Fatalf("GetCurrentForClass(off outer_leaf): %v", err)
		}
		if offLeafDictID != 0 {
			_ = offDB.Close()
			t.Fatalf("CompressionGoalOff ValueLogRewriteOnline published outer_leaf dictID=%d, want 0", offLeafDictID)
		}
		if err := offDB.Close(); err != nil {
			t.Fatalf("Close(off): %v", err)
		}
	})

	t.Run("runtime_compression_goal_preserves_persisted_format_json", func(t *testing.T) {
		t.Setenv("TREEDB_COMPRESSION_GOAL", "")
		_ = os.Unsetenv("TREEDB_COMPRESSION_GOAL")

		dir := t.TempDir()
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
		beforeCfg, ok, err := treedbdb.LoadFormatConfig(dir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig(before): ok=%t err=%v", ok, err)
		}
		if beforeCfg.ValueLogCompression != "auto" || beforeCfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("before format.json=(%q,%q), want (auto,auto)", beforeCfg.ValueLogCompression, beforeCfg.ValueLogBlockCodec)
		}

		// Reopen with runtime CompressionGoalOff: must NOT overwrite persisted
		// format.json codec settings.
		offOpts := OptionsFor(ProfileCommandWALDurable, dir)
		offOpts.ValueLog.CompressionGoal = CompressionGoalOff
		offOpts.BackgroundCheckpointInterval = -1
		offOpts.BackgroundCheckpointIdleDuration = -1
		offOpts.BackgroundStorageCompactionInterval = -1
		offDB, err := Open(offOpts)
		if err != nil {
			t.Fatalf("Open(off): %v", err)
		}
		if err := offDB.Close(); err != nil {
			t.Fatalf("Close(off): %v", err)
		}

		afterCfg, ok, err := treedbdb.LoadFormatConfig(dir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig(after): ok=%t err=%v", ok, err)
		}
		if afterCfg.ValueLogCompression != "auto" || afterCfg.ValueLogBlockCodec != "auto" {
			t.Fatalf("after runtime CompressionGoalOff format.json=(%q,%q), want preserved (auto,auto)",
				afterCfg.ValueLogCompression, afterCfg.ValueLogBlockCodec)
		}

		// Subsequent OpenBackend with CompressionGoalAuto must still see Auto.
		be, closeFn, err := OpenBackend(Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackend(auto): %v", err)
		}
		_ = be
		if err := closeFn(); err != nil {
			t.Fatalf("closeFn(auto): %v", err)
		}
	})

	t.Run("goal_off_suppresses_template_encoding_while_preserving_decode", func(t *testing.T) {
		dir := t.TempDir()
		tmplCfg := template.Config{
			MinSavingsBytes: 8,
		}
		writeOpts := OptionsFor(ProfileNoWALFast, dir)
		writeOpts.ValueLog.PointerThreshold = 1
		writeOpts.ValueLog.TemplateMode = template.TemplateOnly
		writeOpts.ValueLog.TemplateConfig = tmplCfg
		writeOpts.BackgroundCheckpointInterval = -1
		writeOpts.BackgroundCheckpointIdleDuration = -1
		writeOpts.BackgroundStorageCompactionInterval = -1
		wdb, err := Open(writeOpts)
		if err != nil {
			t.Fatalf("Open(template writer): %v", err)
		}
		initial := make(map[string][]byte, 64)
		for i := 0; i < 64; i++ {
			k := fmt.Sprintf("tmpl/init/%04d", i)
			v := []byte(fmt.Sprintf(`{"kind":"template-test","tenant":"acme-corp","region":"us-east-1","seq":"%04d","note":"repeated-template-prefix-and-suffix"}`, i))
			initial[k] = v
			if err := wdb.Set([]byte(k), v); err != nil {
				_ = wdb.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
		}
		if err := wdb.Checkpoint(); err != nil {
			_ = wdb.Close()
			t.Fatalf("Checkpoint(template writer): %v", err)
		}
		if err := wdb.Close(); err != nil {
			t.Fatalf("Close(template writer): %v", err)
		}

		// Reopen with CompressionGoalOff + TemplateOnly: existing template-encoded
		// records MUST decode cleanly, while new writes MUST NOT template-encode.
		offOpts := OptionsFor(ProfileNoWALFast, dir)
		offOpts.ValueLog.CompressionGoal = CompressionGoalOff
		offOpts.ValueLog.PointerThreshold = 1
		offOpts.ValueLog.TemplateMode = template.TemplateOnly
		offOpts.ValueLog.TemplateConfig = tmplCfg
		offOpts.BackgroundCheckpointInterval = -1
		offOpts.BackgroundCheckpointIdleDuration = -1
		offOpts.BackgroundStorageCompactionInterval = -1
		offDB, err := Open(offOpts)
		if err != nil {
			t.Fatalf("Open(goal_off + template): %v", err)
		}
		defer func() { _ = offDB.Close() }()

		for k, want := range initial {
			got, err := offDB.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%s) under GoalOff: %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%s) mismatch under GoalOff: got %q want %q", k, got, want)
			}
		}

		newVal := []byte(`{"kind":"template-test","tenant":"acme-corp","region":"us-east-1","seq":"9999","note":"repeated-template-prefix-and-suffix"}`)
		if err := offDB.Set([]byte("tmpl/new/9999"), newVal); err != nil {
			t.Fatalf("Set(new) under GoalOff: %v", err)
		}
		if err := offDB.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(goal_off): %v", err)
		}
		gotNew, err := offDB.Get([]byte("tmpl/new/9999"))
		if err != nil || !bytes.Equal(gotNew, newVal) {
			t.Fatalf("Get(new) under GoalOff: err=%v mismatch=%t", err, !bytes.Equal(gotNew, newVal))
		}
		if stats := offDB.Stats(); stats["treedb.cache.vlog_template.encoded_records"] != "" && stats["treedb.cache.vlog_template.encoded_records"] != "0" {
			t.Fatalf("CompressionGoalOff expected 0 newly template-encoded records, got %q", stats["treedb.cache.vlog_template.encoded_records"])
		}
	})

	t.Run("default_profile_auto_bypasses_incompressible_splitmix64", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsFor(ProfileNoWALFast, dir)
		opts.JournalLanes = 1
		opts.ValueLog.PointerThreshold = 512
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundStorageCompactionInterval = -1
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		x := uint64(0xdeadbeefcafebabe)
		nextVal := func(n int) []byte {
			out := make([]byte, n)
			for i := 0; i < n; i += 8 {
				x += 0x9e3779b97f4a7c15
				z := x
				z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
				z = (z ^ (z >> 27)) * 0x94d049bb133111eb
				z = z ^ (z >> 31)
				binary.LittleEndian.PutUint64(out[i:i+8], z)
			}
			return out
		}
		// Write multiple checkpointed batches so the single lane deterministically
		// observes >=2 consecutive incompressible frames, enters holdoff, and
		// bypasses subsequent batches cleanly.
		for batchIdx := 0; batchIdx < 6; batchIdx++ {
			b := db.NewBatch()
			for i := 0; i < 32; i++ {
				if err := b.Set([]byte(fmt.Sprintf("incomp/%02d/%06d", batchIdx, i)), nextVal(4096)); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			_ = b.Close()
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint(%d): %v", batchIdx, err)
			}
		}

		stats := db.Stats()
		holdEnters, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.hold_enters"], 10, 64)
		bypassBytes, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.bypass_bytes"], 10, 64)
		if holdEnters == 0 || bypassBytes == 0 {
			t.Fatalf("expected default auto profile to enter incompressible bypass on 4KiB SplitMix64, got hold_enters=%d bypass_bytes=%d", holdEnters, bypassBytes)
		}
	})
}
