package kv

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

type valueVlogCodecSummary struct {
	files       int
	totalBytes  int64
	minlzFiles  int
	zstdFiles   int
	lz4Files    int
	snappyFiles int
}

func scanValueVlogCodecs(t *testing.T, dir string) valueVlogCodecSummary {
	t.Helper()
	vlogDir := filepath.Join(dir, "maindb", "value_vlog")
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		if os.IsNotExist(err) {
			// Fallback for non-maindb layout.
			vlogDir = filepath.Join(dir, "value_vlog")
			entries, err = os.ReadDir(vlogDir)
			if err != nil && !os.IsNotExist(err) {
				t.Fatalf("ReadDir(%s): %v", vlogDir, err)
			}
		} else {
			t.Fatalf("ReadDir(%s): %v", vlogDir, err)
		}
	}
	var out valueVlogCodecSummary
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		path := filepath.Join(vlogDir, entry.Name())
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

func makeCompressibleTieredPayload(i int) []byte {
	var buf bytes.Buffer
	buf.Grow(4096)
	fmt.Fprintf(&buf, `{"id":%d,"kind":"tiered-minlz-zstd","tenant":"tenant-%02d","status":"active","payload":"`, i, i%16)
	for j := 0; j < 48; j++ {
		fmt.Fprintf(&buf, "field_%02d=repeated_structured_json_value_%04d;", j, (i+j)%32)
	}
	buf.WriteString(`"}`)
	return buf.Bytes()
}

func writeCompressibleTieredKeys(t *testing.T, db *DB, start, count int) {
	t.Helper()
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	for i := start; i < start+count; i++ {
		k := []byte(fmt.Sprintf("k-%08d", i))
		if err := b.Set(k, makeCompressibleTieredPayload(i)); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
		if (i-start+1)%128 == 0 {
			if err := b.Write(); err != nil {
				t.Fatalf("Write(%d): %v", i, err)
			}
			_ = b.Close()
			b = db.NewBatch()
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write(final): %v", err)
	}
}

func verifyCompressibleTieredKeys(t *testing.T, db *DB, start, count int) {
	t.Helper()
	for i := start; i < start+count; i++ {
		k := []byte(fmt.Sprintf("k-%08d", i))
		got, err := db.Get(k)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		want := makeCompressibleTieredPayload(i)
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%d): mismatch len=%d want=%d", i, len(got), len(want))
		}
	}
}

func statUint64(stats map[string]string, key string) uint64 {
	v, _ := strconv.ParseUint(stats[key], 10, 64)
	return v
}

func TestOptionsForSemantic_HotBlockCodecMinLZProfileDefaults(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")

	for _, prof := range []Profile{ProfileNoWALFast, ProfileFast} {
		opts := OptionsForSemantic(prof, t.TempDir())
		if !opts.ValueLog.Generational.HotBlockCodecMinLZ {
			t.Fatalf("OptionsForSemantic(%q): expected HotBlockCodecMinLZ=true", prof)
		}
		ApplyEmbeddedSizing(&opts)
		if opts.ValueLog.Generational.HotBlockCodecMinLZ || opts.ValueLog.Generational.Policy != ValueLogGenerationOff {
			t.Fatalf("ApplyEmbeddedSizing(%q): expected HotBlockCodecMinLZ=false and Policy=Off, got hot=%v policy=%v",
				prof, opts.ValueLog.Generational.HotBlockCodecMinLZ, opts.ValueLog.Generational.Policy)
		}
	}
	for _, prof := range []Profile{ProfileCommandWALDurable, ProfileDurable, ProfileCommandWALRelaxed, ProfileWALOnFast} {
		opts := OptionsForSemantic(prof, t.TempDir())
		if opts.ValueLog.Generational.HotBlockCodecMinLZ {
			t.Fatalf("OptionsForSemantic(%q): expected HotBlockCodecMinLZ=false by default on fsync-backed profile", prof)
		}
	}
}

func TestTieredHotMinLZ_OptionsForSemanticAndOptOuts(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	// Disable background codec upgrade during this codec-selection check so
	// we inspect the raw hot-flush codec directly.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")

	t.Run("OptionsForSemantic_NoWALFast_writes_MinLZ", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsForSemantic(ProfileNoWALFast, dir)
		if !opts.ValueLog.Generational.HotBlockCodecMinLZ {
			t.Fatalf("expected OptionsForSemantic(ProfileNoWALFast) to enable HotBlockCodecMinLZ")
		}
		if opts.ValueLog.Compression != ValueLogCompressionAuto || opts.ValueLog.BlockCodec != ValueLogBlockAuto {
			t.Fatalf("expected OptionsForSemantic to keep Auto+Auto, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
		opts.ValueLog.PointerThreshold = 64
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		summary := scanValueVlogCodecs(t, dir)
		if summary.minlzFiles == 0 || summary.zstdFiles != 0 {
			t.Fatalf("expected hot MinLZ frames (minlz>0, zstd=0), got %+v", summary)
		}
		verifyCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("HotBlockCodecMinLZ_false_writes_ZSTD", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
		opts.ValueLog.Generational.HotBlockCodecMinLZ = false
		opts.ValueLog.PointerThreshold = 64
		// Pin static priors so earlier tests in the same process updating the
		// global DefaultCalibrator EWMA cannot bias Auto's 512 KiB exploration
		// probe from LZ4 to MinLZ.
		opts.ValueLog.PolicyConfig = &CompressionPolicyConfig{CalibrationMode: CompressionCalibrationDeterministicPriors}
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		summary := scanValueVlogCodecs(t, dir)
		if summary.zstdFiles == 0 || summary.minlzFiles != 0 {
			t.Fatalf("expected ZSTD frames when HotBlockCodecMinLZ=false, got %+v", summary)
		}
	})

	t.Run("ValueLogGenerationOff_opt_out", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsForSemantic(ProfileNoWALFast, dir)
		opts.ValueLog.Generational.Policy = ValueLogGenerationOff
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.PolicyConfig = &CompressionPolicyConfig{CalibrationMode: CompressionCalibrationDeterministicPriors}
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		summary := scanValueVlogCodecs(t, dir)
		if summary.zstdFiles == 0 || summary.minlzFiles != 0 {
			t.Fatalf("expected ZSTD frames when Policy=Off, got %+v", summary)
		}
	})

	t.Run("ApplyEmbeddedSizing_opt_out", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsForSemantic(ProfileNoWALFast, dir)
		ApplyEmbeddedSizing(&opts)
		opts.ValueLog.PointerThreshold = 64
		opts.ValueLog.PolicyConfig = &CompressionPolicyConfig{CalibrationMode: CompressionCalibrationDeterministicPriors}
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		summary := scanValueVlogCodecs(t, dir)
		if summary.zstdFiles == 0 || summary.minlzFiles != 0 {
			t.Fatalf("expected ZSTD frames with ApplyEmbeddedSizing, got %+v", summary)
		}
	})

	t.Run("Explicit_LZ4_and_Env_Override", func(t *testing.T) {
		dir := t.TempDir()
		opts := OptionsForSemantic(ProfileNoWALFast, dir)
		opts.ValueLog.BlockCodec = ValueLogBlockLZ4
		opts.ValueLog.PointerThreshold = 64
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		writeCompressibleTieredKeys(t, db, 0, 256)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		summary := scanValueVlogCodecs(t, dir)
		if summary.lz4Files == 0 || summary.minlzFiles != 0 {
			t.Fatalf("expected LZ4 frames with explicit LZ4, got %+v", summary)
		}
		_ = db.Close()

		t.Setenv("TREEDB_VLOG_HOT_MINLZ", "0")
		dir2 := t.TempDir()
		opts2 := OptionsForSemantic(ProfileNoWALFast, dir2)
		opts2.ValueLog.PointerThreshold = 64
		opts2.ValueLog.PolicyConfig = &CompressionPolicyConfig{CalibrationMode: CompressionCalibrationDeterministicPriors}
		db2, err := Open(opts2)
		if err != nil {
			t.Fatalf("Open(env=0): %v", err)
		}
		defer func() { _ = db2.Close() }()
		writeCompressibleTieredKeys(t, db2, 0, 256)
		if err := db2.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(env=0): %v", err)
		}
		summary2 := scanValueVlogCodecs(t, dir2)
		if summary2.zstdFiles == 0 || summary2.minlzFiles != 0 {
			t.Fatalf("expected ZSTD frames with TREEDB_VLOG_HOT_MINLZ=0, got %+v", summary2)
		}
	})
}

func TestTieredHotMinLZ_QuietWindowUpgradesAndConverges(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_INTERVAL_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_WRITE_QUIET_MS", "100")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_MIN_ACTIVE_BYTES", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	writeCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	before := scanValueVlogCodecs(t, dir)
	if before.minlzFiles == 0 {
		t.Fatalf("expected hot MinLZ files before quiet upgrade, got %+v", before)
	}

	// Wait for quiet background maintenance to seal, upgrade MinLZ -> ZSTD, GC old MinLZ, and converge.
	deadline := time.Now().Add(15 * time.Second)
	var after valueVlogCodecSummary
	for time.Now().Before(deadline) {
		after = scanValueVlogCodecs(t, dir)
		stats := db.Stats()
		if after.minlzFiles == 0 && after.zstdFiles > 0 && stats["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"] == "converged" {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if after.minlzFiles != 0 || after.zstdFiles == 0 {
		st := db.Stats()
		vlogDir := filepath.Join(dir, "maindb", "value_vlog")
		entries, err := os.ReadDir(vlogDir)
		if os.IsNotExist(err) {
			vlogDir = filepath.Join(dir, "value_vlog")
			entries, _ = os.ReadDir(vlogDir)
		}
		var names []string
		for _, e := range entries {
			info, _ := e.Info()
			if info != nil {
				names = append(names, fmt.Sprintf("%s(%d)", e.Name(), info.Size()))
			}
		}
		gcDry, gcDryErr := db.backend.ValueLogGC(context.Background(), treedbdb.ValueLogGCOptions{DryRun: true})
		tok, tokOK := db.backend.StateToken()
		fbNeeded, fbErr := db.backend.CommandWALCheckpointFallbackNeedsRefresh(tok)
		t.Fatalf("expected 100%% ZSTD after quiet background upgrade, got before=%+v after=%+v files=%v tok=%+v(%v) fbNeeded=%v(%v) gcDry=%+v gcDryErr=%v skip=%q runs=%s sealed=%s upgraded=%s gc_del=%s reclaimed=%s",
			before, after, names, tok, tokOK, fbNeeded, fbErr, gcDry, gcDryErr,
			st["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"],
			st["treedb.cache.vlog_generation.codec_upgrade.runs"],
			st["treedb.cache.vlog_generation.codec_upgrade.segments_sealed"],
			st["treedb.cache.vlog_generation.codec_upgrade.segments_upgraded"],
			st["treedb.cache.vlog_generation.codec_upgrade.gc_segments_deleted"],
			st["treedb.cache.vlog_generation.codec_upgrade.bytes_reclaimed"])
	}
	if after.totalBytes >= before.totalBytes {
		t.Fatalf("expected on-disk value_vlog bytes to shrink after MinLZ->ZSTD upgrade: before=%d after=%d", before.totalBytes, after.totalBytes)
	}

	stats1 := db.Stats()
	runsAtConverge := statUint64(stats1, "treedb.cache.vlog_generation.codec_upgrade.runs")
	if runsAtConverge == 0 {
		t.Fatalf("expected codec_upgrade.runs > 0")
	}

	// Stay idle and verify zero extra rewrites once converged.
	time.Sleep(1500 * time.Millisecond)
	stats2 := db.Stats()
	if got := statUint64(stats2, "treedb.cache.vlog_generation.codec_upgrade.runs"); got != runsAtConverge {
		t.Fatalf("expected 0 extra rewrites after convergence, runs went %d -> %d", runsAtConverge, got)
	}

	verifyCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify 100% read parity.
	db2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	verifyCompressibleTieredKeys(t, db2, 0, 512)
}

func TestTieredHotMinLZ_ForegroundActivitySuppressesAndPreemptsUnderRace(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_INTERVAL_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_WRITE_QUIET_MS", "300")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS", "150")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_MIN_ACTIVE_BYTES", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	writeCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Hold an active foreground iterator across multiple scheduler ticks -> 0 runs.
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	runsBeforeIter := statUint64(db.Stats(), "treedb.cache.vlog_generation.codec_upgrade.runs")
	time.Sleep(1500 * time.Millisecond)
	runsDuringIter := statUint64(db.Stats(), "treedb.cache.vlog_generation.codec_upgrade.runs")
	_ = it.Close()
	if runsDuringIter != runsBeforeIter {
		t.Fatalf("expected 0 codec upgrade runs while iterator active, got %d -> %d", runsBeforeIter, runsDuringIter)
	}

	// Concurrent foreground writes + reads while background quiet slices can start and be preempted.
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 512; !stop.Load() && i < 900; i++ {
			k := []byte(fmt.Sprintf("k-%08d", i))
			if err := db.Set(k, makeCompressibleTieredPayload(i)); err != nil {
				t.Errorf("concurrent Set(%d): %v", i, err)
				return
			}
			if _, err := db.Get([]byte(fmt.Sprintf("k-%08d", i%512))); err != nil {
				t.Errorf("concurrent Get: %v", err)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	time.Sleep(2 * time.Second)
	stop.Store(true)
	wg.Wait()

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(after concurrent): %v", err)
	}

	// Now allow quiet window to finish migration cleanly.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		s := scanValueVlogCodecs(t, dir)
		if s.minlzFiles == 0 && s.zstdFiles > 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	finalSummary := scanValueVlogCodecs(t, dir)
	if finalSummary.minlzFiles != 0 || finalSummary.zstdFiles == 0 {
		t.Fatalf("expected quiet window to finish migration after foreground burst, got %+v", finalSummary)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	verifyCompressibleTieredKeys(t, db2, 0, 512)
}

func TestTieredHotMinLZ_CompactStorageFullVsQuick(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	writeCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	before := scanValueVlogCodecs(t, dir)
	if before.minlzFiles == 0 {
		t.Fatalf("expected MinLZ files before CompactStorage, got %+v", before)
	}

	// CompactStorageQuick must NOT rewrite 100%-live MinLZ segments.
	quickStats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageQuick,
	})
	if err != nil {
		t.Fatalf("CompactStorage(Quick): %v", err)
	}
	if quickStats.ValueLogRewrite.RecordsCopied != 0 {
		t.Fatalf("expected CompactStorageQuick to copy 0 records on 100%%-live MinLZ, got %d", quickStats.ValueLogRewrite.RecordsCopied)
	}
	afterQuick := scanValueVlogCodecs(t, dir)
	if afterQuick.minlzFiles == 0 {
		t.Fatalf("expected MinLZ files preserved after CompactStorageQuick, got %+v", afterQuick)
	}

	// CompactStorageFull seals active MinLZ lanes, upgrades to ZSTD, and reclaims the old value logs.
	fullStats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageFull,
		AllowStaleAuditSnapshot: true,
		MetadataOnly:            true,
	})
	if err != nil {
		t.Fatalf("CompactStorage(Full): %v", err)
	}
	if fullStats.Audit.MetadataFastPath {
		t.Fatalf("applied compaction used a metadata-only audit: %+v", fullStats.Audit)
	}
	afterFull := scanValueVlogCodecs(t, dir)
	if afterFull.minlzFiles != 0 || afterFull.zstdFiles == 0 {
		t.Fatalf("expected 100%% ZSTD after CompactStorageFull, got %+v", afterFull)
	}
	if afterFull.totalBytes >= before.totalBytes {
		t.Fatalf("expected value_vlog bytes to shrink after CompactStorageFull: before=%d after=%d", before.totalBytes, afterFull.totalBytes)
	}
	if fullStats.ValueLogRewrite.ValueRecordsCopied == 0 {
		t.Fatal("full compaction did not report rewriting any values")
	}
	plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStoragePlan(Full): %v", err)
	}
	if fullStats.RemainingDebt != plan.RemainingDebt {
		t.Fatalf("full compaction reported stale debt: applied=%+v fresh=%+v", fullStats.RemainingDebt, plan.RemainingDebt)
	}
	if reported := usageDomainBytes(fullStats.After, "value_vlog"); reported != afterFull.totalBytes {
		t.Fatalf("full compaction reported stale value-log size: reported=%d disk=%d", reported, afterFull.totalBytes)
	}
	remaining := fullStats.RemainingDebt
	if !rootpublication.StableRelativeNamespaceSupported() {
		const packUnsupported = "leaf-generation-pack-1: namespace persistence unsupported: leaf generation pack promotion"
		var packRefused bool
		for _, phase := range fullStats.Phases {
			if phase.Name == "leaf-generation-pack-1" && phase.Status == CompactStoragePhaseStatusUnsupported &&
				phase.Skipped && phase.Reason == packUnsupported && phase.SkipReason == packUnsupported {
				packRefused = true
			}
		}
		// Value-log upgrade rewrites outer-leaf pointers for all 512 keys into
		// the single sealed generation (~14.8 KiB dead outer-leaf bytes before
		// leaf-generation-pack-1 is refused on unsupported platforms).
		if !packRefused || remaining.LeafPackGenerations != 1 || remaining.LeafPackBytes <= 0 || remaining.LeafPackBytes > 24<<10 ||
			fullStats.FullyCompacted || fullStats.PolicyFullyCompacted || fullStats.ByteMinimized {
			t.Fatalf("expected one unsupported leaf pack after successful value-log compaction: %+v phases=%+v", remaining, fullStats.Phases)
		}
		remaining.LeafPackGenerations = 0
		remaining.LeafPackBytes = 0
	}
	if !remaining.Empty() {
		t.Fatalf("expected no supported compaction debt after CompactStorageFull: %+v", remaining)
	}
	verifyCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	verifyCompressibleTieredKeys(t, reopened, 0, 512)
}

func TestTieredHotMinLZ_BgStorageMaintainIgnoresPureCodecUpgradeDebt(t *testing.T) {
	// 1. Pure 100%-live MinLZ codec-upgrade debt (0 stale bytes) must NOT classify
	// as Band 1/2 or coreActionable.
	pureMinLZPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "value_vlog", Bytes: 256 << 20},
		},
		ValueLogRewritePlan: treedbdb.ValueLogRewritePlan{
			SegmentsTotal:        4,
			SegmentsSelected:     4,
			SelectedBytesTotal:   256 << 20,
			SelectedBytesLive:    256 << 20,
			SelectedBytesStale:   0,
			CodecUpgradeSegments: 4,
			CodecUpgradeBytes:    256 << 20,
			SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
				{FileID: 1, BytesTotal: 64 << 20, BytesLive: 64 << 20, BytesStale: 0, CodecUpgradeEligible: true},
				{FileID: 2, BytesTotal: 64 << 20, BytesLive: 64 << 20, BytesStale: 0, CodecUpgradeEligible: true},
				{FileID: 3, BytesTotal: 64 << 20, BytesLive: 64 << 20, BytesStale: 0, CodecUpgradeEligible: true},
				{FileID: 4, BytesTotal: 64 << 20, BytesLive: 64 << 20, BytesStale: 0, CodecUpgradeEligible: true},
			},
		},
		RemainingDebt: CompactStorageDebt{
			ValueLogRewriteSegments:      4,
			ValueLogRewriteBytes:         0,
			ValueLogCodecUpgradeSegments: 4,
			ValueLogCodecUpgradeBytes:    256 << 20,
		},
	}
	assessment := assessBgStorageDebt(pureMinLZPlan, treedbdb.CollectionMaintenancePlan{})
	if assessment.band != bgStorageBandConverged {
		t.Fatalf("expected Band 0 (converged) for pure 100%%-live MinLZ codec-upgrade debt, got band=%d ratio=%.3f reclaimable=%d",
			assessment.band, assessment.bloatRatio, assessment.reclaimableBytes)
	}
	if assessment.coreActionable {
		t.Fatalf("expected coreActionable == false for pure MinLZ codec-upgrade debt")
	}
	if assessment.coreReclaimableBytes != 0 {
		t.Fatalf("expected coreReclaimableBytes == 0, got %d", assessment.coreReclaimableBytes)
	}

	// 2. >50%-stale MinLZ segments MUST preserve real stale bloat (Band 2 actionable).
	staleMinLZPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "value_vlog", Bytes: 256 << 20},
		},
		ValueLogRewritePlan: treedbdb.ValueLogRewritePlan{
			SegmentsTotal:        4,
			SegmentsSelected:     4,
			SelectedBytesTotal:   256 << 20,
			SelectedBytesLive:    100 << 20,
			SelectedBytesStale:   156 << 20,
			CodecUpgradeSegments: 4,
			CodecUpgradeBytes:    256 << 20,
			SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
				{FileID: 1, BytesTotal: 64 << 20, BytesLive: 25 << 20, BytesStale: 39 << 20, CodecUpgradeEligible: true},
				{FileID: 2, BytesTotal: 64 << 20, BytesLive: 25 << 20, BytesStale: 39 << 20, CodecUpgradeEligible: true},
				{FileID: 3, BytesTotal: 64 << 20, BytesLive: 25 << 20, BytesStale: 39 << 20, CodecUpgradeEligible: true},
				{FileID: 4, BytesTotal: 64 << 20, BytesLive: 25 << 20, BytesStale: 39 << 20, CodecUpgradeEligible: true},
			},
		},
		RemainingDebt: CompactStorageDebt{
			ValueLogRewriteSegments:      4,
			ValueLogRewriteBytes:         156 << 20,
			ValueLogCodecUpgradeSegments: 4,
			ValueLogCodecUpgradeBytes:    256 << 20,
		},
	}
	staleMinLZ := assessBgStorageDebt(staleMinLZPlan, treedbdb.CollectionMaintenancePlan{})
	if staleMinLZ.coreReclaimableBytes != 156<<20 {
		t.Fatalf("expected stale MinLZ coreReclaimableBytes == 156 MiB, got %d", staleMinLZ.coreReclaimableBytes)
	}
	if !staleMinLZ.coreActionable || staleMinLZ.band != bgStorageBandBloated {
		t.Fatalf("expected >50%%-stale MinLZ to be actionable Band 2, got actionable=%v band=%d", staleMinLZ.coreActionable, staleMinLZ.band)
	}

	// 3. Mixed stale ZSTD + 100%-live MinLZ segments MUST preserve stale ZSTD bloat!
	// Even when ValueLogCodecUpgradeBytes (160 MiB) > SelectedBytesStale (140 MiB),
	// subtracting full-segment codec bytes from stale bytes must never erase ZSTD bloat.
	mixedPlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "value_vlog", Bytes: 360 << 20},
		},
		ValueLogRewritePlan: treedbdb.ValueLogRewritePlan{
			SegmentsTotal:        5,
			SegmentsSelected:     4,
			SelectedBytesTotal:   360 << 20,
			SelectedBytesLive:    220 << 20,
			SelectedBytesStale:   140 << 20,
			CodecUpgradeSegments: 2,
			CodecUpgradeBytes:    160 << 20,
			SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
				{FileID: 1, BytesTotal: 100 << 20, BytesLive: 30 << 20, BytesStale: 70 << 20, CodecUpgradeEligible: false},
				{FileID: 2, BytesTotal: 100 << 20, BytesLive: 30 << 20, BytesStale: 70 << 20, CodecUpgradeEligible: false},
				{FileID: 3, BytesTotal: 80 << 20, BytesLive: 80 << 20, BytesStale: 0, CodecUpgradeEligible: true},
				{FileID: 4, BytesTotal: 80 << 20, BytesLive: 80 << 20, BytesStale: 0, CodecUpgradeEligible: true},
			},
		},
		RemainingDebt: CompactStorageDebt{
			ValueLogRewriteSegments:      4,
			ValueLogRewriteBytes:         140 << 20,
			ValueLogCodecUpgradeSegments: 2,
			ValueLogCodecUpgradeBytes:    160 << 20,
		},
	}
	mixed := assessBgStorageDebt(mixedPlan, treedbdb.CollectionMaintenancePlan{})
	if mixed.coreReclaimableBytes != 140<<20 {
		t.Fatalf("expected mixed coreReclaimableBytes == 140 MiB, got %d", mixed.coreReclaimableBytes)
	}
	if !mixed.coreActionable || mixed.band != bgStorageBandBloated {
		t.Fatalf("expected mixed stale ZSTD + live MinLZ to remain actionable Band 2, got actionable=%v band=%d", mixed.coreActionable, mixed.band)
	}
}

func TestTieredHotMinLZ_MixedStaleZSTDAndLiveMinLZDoesNotPrematurelyConverge(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_INTERVAL_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_WRITE_QUIET_MS", "100")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_MIN_ACTIVE_BYTES", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	// Phase 1: create ZSTD segments, then delete >60% of their keys so a sealed
	// ZSTD segment has high stale ratio (ranked ahead of 0%-stale MinLZ!).
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Generational.HotBlockCodecMinLZ = false
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(ZSTD): %v", err)
	}
	writeCompressibleTieredKeys(t, db, 0, 400)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1): %v", err)
	}
	// Delete 75% of the ZSTD keys so the sealed ZSTD segments are heavily stale.
	b := db.NewBatch()
	for i := 0; i < 300; i++ {
		if err := b.Delete([]byte(fmt.Sprintf("k-%08d", i))); err != nil {
			_ = b.Close()
			t.Fatalf("Delete(%d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("Write(deletes): %v", err)
	}
	_ = b.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Phase 2: reopen with HotBlockCodecMinLZ=true, write 100%-live MinLZ keys,
	// checkpoint, and verify quiet background maintenance still discovers and
	// upgrades the 100%-live MinLZ segments despite the higher-ranked stale ZSTD
	// segments in the plan!
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	db2, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(MinLZ): %v", err)
	}
	defer func() { _ = db2.Close() }()

	writeCompressibleTieredKeys(t, db2, 1000, 256)
	if err := db2.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(3): %v", err)
	}

	before := scanValueVlogCodecs(t, dir)
	if before.minlzFiles == 0 || before.zstdFiles == 0 {
		t.Fatalf("expected mixed ZSTD + MinLZ segments before quiet upgrade, got %+v", before)
	}

	deadline := time.Now().Add(15 * time.Second)
	var after valueVlogCodecSummary
	for time.Now().Before(deadline) {
		after = scanValueVlogCodecs(t, dir)
		if after.minlzFiles == 0 && after.zstdFiles > 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if after.minlzFiles != 0 || after.zstdFiles == 0 {
		st := db2.Stats()
		t.Fatalf("expected 100%% ZSTD even with coexisting stale ZSTD segments, got before=%+v after=%+v skip=%q runs=%s",
			before, after,
			st["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"],
			st["treedb.cache.vlog_generation.codec_upgrade.runs"])
	}
	verifyCompressibleTieredKeys(t, db2, 300, 100)
	verifyCompressibleTieredKeys(t, db2, 1000, 256)
}

func TestTieredHotMinLZ_PinnedSnapshotBacksOffCleanly(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_INTERVAL_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_WRITE_QUIET_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_MIN_ACTIVE_BYTES", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	writeCompressibleTieredKeys(t, db, 0, 256)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Pin a snapshot so GC cannot unlink the old MinLZ segment while held.
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}

	// Wait for upgrade rewrite to run and backoff to engage because snap pins
	// the retired MinLZ segment from unlinking.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		st := db.Stats()
		if statUint64(st, "treedb.cache.vlog_generation.codec_upgrade.runs") > 0 &&
			statUint64(st, "treedb.cache.vlog_generation.codec_upgrade.backoff_streak") > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	stPinned := db.Stats()
	if statUint64(stPinned, "treedb.cache.vlog_generation.codec_upgrade.runs") == 0 {
		_ = snap.Close()
		t.Fatalf("expected codec_upgrade.runs > 0")
	}
	if statUint64(stPinned, "treedb.cache.vlog_generation.codec_upgrade.backoff_streak") == 0 {
		_ = snap.Close()
		t.Fatalf("expected codec_upgrade.backoff_streak > 0 while snapshot pins retired MinLZ segment, got skip=%q",
			stPinned["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"])
	}

	// Snapshot must still read 100% intact data.
	for i := 0; i < 64; i++ {
		got, err := snap.Get([]byte(fmt.Sprintf("k-%08d", i)))
		if err != nil {
			_ = snap.Close()
			t.Fatalf("snap.Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, makeCompressibleTieredPayload(i)) {
			_ = snap.Close()
			t.Fatalf("snap.Get(%d): payload mismatch", i)
		}
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}

	// Trigger a new write + checkpoint so CommitSeq advances and any remaining
	// unreferenced segment can be cleaned up cleanly.
	writeCompressibleTieredKeys(t, db, 256, 32)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("CompactStorage(Full): %v", err)
	}
	after := scanValueVlogCodecs(t, dir)
	if after.minlzFiles != 0 || after.zstdFiles == 0 {
		t.Fatalf("expected 100%% ZSTD after snapshot release and settle, got %+v", after)
	}
}

func TestTieredHotMinLZ_ReopenThenCompactStorageFullUpgradesToZSTD(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	writeCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	before := scanValueVlogCodecs(t, dir)
	if before.minlzFiles == 0 || before.zstdFiles != 0 {
		_ = db.Close()
		t.Fatalf("expected hot MinLZ segments before reopen, got %+v", before)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Reopen with zero new writes so all cached lanes start unopened (l.vlog == nil).
	db2, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() { _ = db2.Close() }()

	if _, err := db2.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("CompactStorage(Full) after reopen: %v", err)
	}
	after := scanValueVlogCodecs(t, dir)
	if after.minlzFiles != 0 || after.zstdFiles == 0 {
		t.Fatalf("expected 0 MinLZ and >0 ZSTD after reopen+CompactStorageFull, got before=%+v after=%+v", before, after)
	}
	verifyCompressibleTieredKeys(t, db2, 0, 512)
}

func TestTieredHotMinLZ_ReopenThenQuietWindowUpgradesToZSTD(t *testing.T) {
	t.Setenv("TREEDB_VLOG_HOT_MINLZ", "")
	_ = os.Unsetenv("TREEDB_VLOG_HOT_MINLZ")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_INTERVAL_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_WRITE_QUIET_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS", "50")
	t.Setenv("TREEDB_VLOG_CODEC_UPGRADE_MIN_ACTIVE_BYTES", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "1")

	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Generational.HotBlockCodecMinLZ = true
	opts.ValueLog.PointerThreshold = 64

	// Write hot MinLZ data with background loop disabled, then close.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	writeCompressibleTieredKeys(t, db, 0, 512)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	before := scanValueVlogCodecs(t, dir)
	if before.minlzFiles == 0 || before.zstdFiles != 0 {
		_ = db.Close()
		t.Fatalf("expected hot MinLZ segments before reopen, got %+v", before)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Reopen with quiet-window maintenance enabled and zero new writes.
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "0")
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_REWRITE", "0")
	db2, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() { _ = db2.Close() }()

	deadline := time.Now().Add(15 * time.Second)
	var after valueVlogCodecSummary
	for time.Now().Before(deadline) {
		after = scanValueVlogCodecs(t, dir)
		st := db2.Stats()
		if after.minlzFiles == 0 && after.zstdFiles > 0 &&
			statUint64(st, "treedb.cache.vlog_generation.codec_upgrade.runs") > 0 &&
			statUint64(st, "treedb.cache.vlog_generation.codec_upgrade.segments_sealed") > 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	st := db2.Stats()
	if after.minlzFiles != 0 || after.zstdFiles == 0 {
		t.Fatalf("expected 0 MinLZ and >0 ZSTD after reopen+quiet window, got before=%+v after=%+v runs=%s sealed=%s skip=%q",
			before, after,
			st["treedb.cache.vlog_generation.codec_upgrade.runs"],
			st["treedb.cache.vlog_generation.codec_upgrade.segments_sealed"],
			st["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"])
	}
	if statUint64(st, "treedb.cache.vlog_generation.codec_upgrade.runs") == 0 ||
		statUint64(st, "treedb.cache.vlog_generation.codec_upgrade.segments_sealed") == 0 {
		t.Fatalf("expected runs>0 and segments_sealed>0 after reopen+quiet window, got runs=%s sealed=%s",
			st["treedb.cache.vlog_generation.codec_upgrade.runs"],
			st["treedb.cache.vlog_generation.codec_upgrade.segments_sealed"])
	}
	verifyCompressibleTieredKeys(t, db2, 0, 512)
}
