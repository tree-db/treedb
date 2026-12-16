package kv

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

func makePlanDebtPayload(keyIdx, round int) []byte {
	buf := make([]byte, 4096)
	x := uint64(keyIdx+1)*0x9e3779b97f4a7c15 ^ uint64(round+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	for off := 0; off < len(buf); off += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for b := 0; b < 8 && off+b < len(buf); b++ {
			buf[off+b] = byte(v >> (8 * b))
		}
	}
	return buf
}

func countValueVLogFilesAndBytes(t *testing.T, dir string) (int, int64) {
	t.Helper()
	vlogDir := treedbdb.ValueLogDirPath(dir)
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0
		}
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	var count int
	var total int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		count++
		total += info.Size()
	}
	return count, total
}

func planDebtTestOptions(dir string, bgCompactInterval time.Duration) Options {
	opts := OptionsForEmbedded(ProfileCommandWALRelaxed, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 1
	opts.FlushThreshold = 64 << 10
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = bgCompactInterval
	opts.ValueLog.PointerThreshold = 256
	opts.ValueLog.ForcePointers = true
	opts.ValueLog.Compression = ValueLogCompressionOff
	opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold
	opts.ValueLog.Generational.HotSegmentTargetBytes = 64 << 10
	opts.ValueLog.Generational.WarmSegmentTargetBytes = 64 << 10
	opts.ValueLog.Generational.ColdSegmentTargetBytes = 64 << 10
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 256 << 10
	return opts
}

func TestCompactStoragePlan_ReportsDeadRotatedValueLogDebtInRetain(t *testing.T) {
	dir := t.TempDir()
	opts := planDebtTestOptions(dir, -1)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Write and overwrite 48 x 4 KiB keys across 8 rounds so many 64 KiB
	// value_vlog segments rotate into db.cached.valueLogRetain while older
	// segments become 100% unreferenced in the backend B-tree.
	const numKeys = 48
	const rounds = 8
	for round := 0; round < rounds; round++ {
		b := db.NewBatch()
		for i := 0; i < numKeys; i++ {
			k := []byte(fmt.Sprintf("k-%04d", i))
			if err := b.Set(k, makePlanDebtPayload(i, round)); err != nil {
				_ = b.Close()
				t.Fatalf("batch Set round %d key %d: %v", round, i, err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("batch Write round %d: %v", round, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("batch Close round %d: %v", round, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Verify rotated segments exist on disk and are tracked in valueLogRetain
	// (the exact condition that previously blinded CompactStoragePlan).
	beforeFiles, beforeBytes := countValueVLogFilesAndBytes(t, dir)
	if beforeFiles < 6 {
		t.Fatalf("expected >= 6 rotated value_vlog files before plan, got %d (%dB)", beforeFiles, beforeBytes)
	}
	if retained := db.cached.ValueLogRetainedPaths(); len(retained) == 0 {
		t.Fatalf("expected non-empty db.cached.ValueLogRetainedPaths() after rotation")
	}

	ctx := context.Background()
	plan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}

	reclaimable := corePlanReclaimableBytes(plan)
	if plan.RemainingDebt.ValueLogGCSegments == 0 && plan.RemainingDebt.ValueLogRewriteSegments == 0 {
		t.Fatalf("CompactStoragePlan missed dead rotated value_vlog segments in valueLogRetain: debt=%+v gc=%+v rewrite=%+v",
			plan.RemainingDebt, plan.ValueLogGC, plan.ValueLogRewritePlan)
	}
	if reclaimable <= 0 {
		t.Fatalf("expected corePlanReclaimableBytes > 0, got %d (debt=%+v)", reclaimable, plan.RemainingDebt)
	}
	assessment := assessBgStorageDebt(plan, treedbdb.CollectionMaintenancePlan{})
	if assessment.band == bgStorageBandConverged {
		t.Fatalf("expected non-converged band for dead rotated value_vlog debt, got band=0 ratio=%.3f reclaimable=%d total=%d",
			assessment.bloatRatio, assessment.reclaimableBytes, assessment.totalBytes)
	}

	// Verify CompactStoragePlan remained strictly read-only (no files deleted).
	afterPlanFiles, _ := countValueVLogFilesAndBytes(t, dir)
	if afterPlanFiles != beforeFiles {
		t.Fatalf("CompactStoragePlan mutated value_vlog files: before=%d after=%d", beforeFiles, afterPlanFiles)
	}

	// Verify caller-supplied ValueLogProtectedPathsFunc continues to be honored.
	vlogDir := treedbdb.ValueLogDirPath(dir)
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	var allVlogPaths []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".log") {
			allVlogPaths = append(allVlogPaths, filepath.Join(vlogDir, e.Name()))
		}
	}
	protectedPlan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{
		ValueLogProtectedPathsFunc: func() []string { return allVlogPaths },
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan(explicit protected): %v", err)
	}
	if protectedPlan.RemainingDebt.ValueLogGCSegments != 0 {
		t.Fatalf("caller-supplied ValueLogProtectedPathsFunc was bypassed: ValueLogGCSegments=%d want 0",
			protectedPlan.RemainingDebt.ValueLogGCSegments)
	}
}

func TestBackgroundStorageCompaction_ReclaimsDeadRotatedValueLogSegments(t *testing.T) {
	t.Run("cached_open", func(t *testing.T) {
		dir := t.TempDir()
		opts := planDebtTestOptions(dir, 150*time.Millisecond)
		opts.BackgroundCheckpointInterval = 300 * time.Millisecond
		opts.BackgroundCheckpointIdleDuration = 100 * time.Millisecond

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		const numKeys = 48
		const rounds = 10
		expected := make(map[string][]byte, numKeys)
		for round := 0; round < rounds; round++ {
			b := db.NewBatch()
			for i := 0; i < numKeys; i++ {
				k := fmt.Sprintf("k-%04d", i)
				v := makePlanDebtPayload(i, round)
				if err := b.Set([]byte(k), v); err != nil {
					_ = b.Close()
					t.Fatalf("Set: %v", err)
				}
				expected[k] = v
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				t.Fatalf("Write: %v", err)
			}
			_ = b.Close()
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		peakFiles, peakBytes := countValueVLogFilesAndBytes(t, dir)
		deadline := time.Now().Add(15 * time.Second)
		var compactions uint64
		var curFiles int
		var curBytes int64
		for time.Now().Before(deadline) {
			st := db.Stats()
			compactions, _ = strconv.ParseUint(st["treedb.bg_storage_compact.compactions"], 10, 64)
			curFiles, curBytes = countValueVLogFilesAndBytes(t, dir)
			if curFiles > peakFiles {
				peakFiles = curFiles
			}
			if curBytes > peakBytes {
				peakBytes = curBytes
			}
			if compactions >= 1 && curBytes < peakBytes {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if compactions == 0 {
			st := db.Stats()
			t.Fatalf("autonomous bgStorageMaintainWorker starved on dead rotated value_vlog segments: runs=%s compactions=%s band=%s last_err=%q peak_files=%d cur_files=%d peak_bytes=%d cur_bytes=%d",
				st["treedb.bg_storage_compact.runs"], st["treedb.bg_storage_compact.compactions"], st["treedb.bg_storage_compact.band"], st["treedb.bg_storage_compact.last_err"],
				peakFiles, curFiles, peakBytes, curBytes)
		}
		if curBytes >= peakBytes {
			t.Fatalf("expected value_vlog bytes to shrink after autonomous compaction: peak=%dB (%d files) final=%dB (%d files)",
				peakBytes, peakFiles, curBytes, curFiles)
		}

		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopenOpts := planDebtTestOptions(dir, -1)
		reopened, err := Open(reopenOpts)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		for k, want := range expected {
			got, err := reopened.Get([]byte(k))
			if err != nil {
				t.Fatalf("reopen Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("reopen Get(%q) mismatch", k)
			}
		}
	})

	t.Run("backend_with_cached_leaf_log", func(t *testing.T) {
		dir := t.TempDir()
		opts := planDebtTestOptions(dir, 150*time.Millisecond)

		backend, cleanup, statsFn, err := OpenBackendWithCachedLeafLogStats(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = cleanup()
			}
		}()

		const numKeys = 48
		const rounds = 10
		expected := make(map[string][]byte, numKeys)
		for round := 0; round < rounds; round++ {
			keys := make([][]byte, numKeys)
			vals := make([][]byte, numKeys)
			for i := 0; i < numKeys; i++ {
				k := fmt.Sprintf("k-%04d", i)
				v := makePlanDebtPayload(i, round)
				keys[i] = []byte(k)
				vals[i] = v
				expected[k] = v
			}
			ptrs, err := backend.AppendValueLogValues(vals)
			if err != nil {
				t.Fatalf("AppendValueLogValues: %v", err)
			}
			b := backend.NewBatch()
			pb := b.(interface {
				SetPointer([]byte, page.ValuePtr) error
			})
			for i := range keys {
				if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
					_ = b.Close()
					t.Fatalf("SetPointer: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				t.Fatalf("Write: %v", err)
			}
			_ = b.Close()
		}

		peakFiles, peakBytes := countValueVLogFilesAndBytes(t, dir)
		deadline := time.Now().Add(15 * time.Second)
		var compactions uint64
		var curFiles int
		var curBytes int64
		for time.Now().Before(deadline) {
			st := statsFn()
			compactions, _ = strconv.ParseUint(st["treedb.bg_storage_compact.compactions"], 10, 64)
			curFiles, curBytes = countValueVLogFilesAndBytes(t, dir)
			if curFiles > peakFiles {
				peakFiles = curFiles
			}
			if curBytes > peakBytes {
				peakBytes = curBytes
			}
			if compactions >= 1 && curBytes < peakBytes {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if compactions == 0 {
			st := statsFn()
			t.Fatalf("autonomous bgStorageMaintainWorker starved in OpenBackendWithCachedLeafLog: runs=%s compactions=%s band=%s last_err=%q peak_files=%d cur_files=%d peak_bytes=%d cur_bytes=%d",
				st["treedb.bg_storage_compact.runs"], st["treedb.bg_storage_compact.compactions"], st["treedb.bg_storage_compact.band"], st["treedb.bg_storage_compact.last_err"],
				peakFiles, curFiles, peakBytes, curBytes)
		}
		if curBytes >= peakBytes {
			t.Fatalf("expected value_vlog bytes to shrink after autonomous compaction: peak=%dB (%d files) final=%dB (%d files)",
				peakBytes, peakFiles, curBytes, curFiles)
		}

		if err := cleanup(); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
		closed = true

		reopenOpts := planDebtTestOptions(dir, -1)
		reopened, reopenCleanup, err := OpenBackendWithCachedLeafLog(reopenOpts)
		if err != nil {
			t.Fatalf("reopen backend: %v", err)
		}
		defer func() { _ = reopenCleanup() }()
		for k, want := range expected {
			got, err := reopened.Get([]byte(k))
			if err != nil {
				t.Fatalf("reopen Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("reopen Get(%q) mismatch", k)
			}
		}
	})
}
