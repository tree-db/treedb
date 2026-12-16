package kv

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"treedb.dev/engine/page"
)

func makeRetainedRewritePayload(keyIdx, round int) []byte {
	buf := make([]byte, 8192)
	x := uint64(keyIdx+1)*0x9e3779b97f4a7c15 ^ uint64(round+1)*0xbf58476d1ce4e5b9 ^ 0x517cc1b727220a95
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

func retainedRewriteTestOptions(dir string, bgCompactInterval time.Duration) Options {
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

func TestCompactStorage_RewritesPartiallyStaleRetainedValueLogSegments(t *testing.T) {
	dir := t.TempDir()
	opts := retainedRewriteTestOptions(dir, -1)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Write 12 groups of 10 x 8 KiB keys (each group spans >= 1 rotated 64 KiB
	// segment), then overwrite 9 out of 10 keys in every group so every old
	// rotated segment stays 10% live / 90% dead and therefore remains pinned in
	// db.cached.valueLogRetain after PruneRetainedValueLogsForMaintenanceContext.
	const groups = 12
	const keysPerGroup = 10
	expected := make(map[string][]byte, groups*keysPerGroup)

	for g := 0; g < groups; g++ {
		b := db.NewBatch()
		for j := 0; j < keysPerGroup; j++ {
			idx := g*keysPerGroup + j
			k := fmt.Sprintf("k-%04d", idx)
			v := makeRetainedRewritePayload(idx, 1)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("Set initial %s: %v", k, err)
			}
			expected[k] = v
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Write group %d: %v", g, err)
		}
		_ = b.Close()
	}

	// Overwrite 90% of keys in every group (leaving j==0 live in each old segment).
	for round := 2; round <= 4; round++ {
		b := db.NewBatch()
		for g := 0; g < groups; g++ {
			for j := 1; j < keysPerGroup; j++ {
				idx := g*keysPerGroup + j
				k := fmt.Sprintf("k-%04d", idx)
				v := makeRetainedRewritePayload(idx, round)
				if err := b.Set([]byte(k), v); err != nil {
					_ = b.Close()
					t.Fatalf("Set overwrite %s: %v", k, err)
				}
				expected[k] = v
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Write overwrite round %d: %v", round, err)
		}
		_ = b.Close()
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	beforeFiles, beforeBytes := countValueVLogFilesAndBytes(t, dir)
	if beforeFiles < 10 {
		t.Fatalf("expected >= 10 rotated value_vlog files before CompactStorage, got %d (%dB)", beforeFiles, beforeBytes)
	}

	ctx := context.Background()
	plan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if plan.RemainingDebt.ValueLogRewriteSegments == 0 {
		t.Fatalf("expected CompactStoragePlan to detect partially-stale rewrite segments, debt=%+v rewrite=%+v",
			plan.RemainingDebt, plan.ValueLogRewritePlan)
	}

	stats, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if stats.ValueLogRewrite.RecordsCopied == 0 {
		t.Fatalf("CompactStorage skipped partially-stale segments in valueLogRetain: plan_rewrite_segs=%d rewrite=%+v gc=%+v",
			plan.RemainingDebt.ValueLogRewriteSegments, stats.ValueLogRewrite, stats.ValueLogGC)
	}

	afterFiles, afterBytes := countValueVLogFilesAndBytes(t, dir)
	if afterBytes >= beforeBytes || afterFiles >= beforeFiles {
		t.Fatalf("expected value_vlog to shrink after rewriting partially-stale retained segments: before=%d files (%dB) after=%d files (%dB)",
			beforeFiles, beforeBytes, afterFiles, afterBytes)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(retainedRewriteTestOptions(dir, -1))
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
}

func TestBackgroundStorageCompaction_RewritesPartiallyStaleRetainedValueLogSegments(t *testing.T) {
	dir := t.TempDir()
	opts := retainedRewriteTestOptions(dir, 150*time.Millisecond)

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

	const groups = 12
	const keysPerGroup = 10
	expected := make(map[string][]byte, groups*keysPerGroup)

	writeBackendBatch := func(keys [][]byte, vals [][]byte) {
		t.Helper()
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

	for g := 0; g < groups; g++ {
		keys := make([][]byte, 0, keysPerGroup)
		vals := make([][]byte, 0, keysPerGroup)
		for j := 0; j < keysPerGroup; j++ {
			idx := g*keysPerGroup + j
			k := fmt.Sprintf("k-%04d", idx)
			v := makeRetainedRewritePayload(idx, 1)
			keys = append(keys, []byte(k))
			vals = append(vals, v)
			expected[k] = v
		}
		writeBackendBatch(keys, vals)
	}
	for round := 2; round <= 4; round++ {
		keys := make([][]byte, 0, groups*(keysPerGroup-1))
		vals := make([][]byte, 0, groups*(keysPerGroup-1))
		for g := 0; g < groups; g++ {
			for j := 1; j < keysPerGroup; j++ {
				idx := g*keysPerGroup + j
				k := fmt.Sprintf("k-%04d", idx)
				v := makeRetainedRewritePayload(idx, round)
				keys = append(keys, []byte(k))
				vals = append(vals, v)
				expected[k] = v
			}
		}
		writeBackendBatch(keys, vals)
	}

	var liveBytes int64
	for k, v := range expected {
		liveBytes += int64(len(k) + len(v))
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
		// Require autonomous compaction to rewrite partially-stale retained
		// segments and converge value_vlog to <= 2.0x live bytes with zero backoff.
		if compactions >= 1 && curBytes <= liveBytes*2 && st["treedb.bg_storage_compact.no_progress_streak"] == "0" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	st := statsFn()
	if compactions == 0 || curBytes > liveBytes*2 || st["treedb.bg_storage_compact.no_progress_streak"] != "0" {
		t.Fatalf("autonomous bgStorageMaintainWorker failed to rewrite/converge partially-stale retained value_vlog: runs=%s compactions=%s band=%s no_progress=%s backoff=%s live=%dB peak=%d files (%dB) final=%d files (%dB)",
			st["treedb.bg_storage_compact.runs"], st["treedb.bg_storage_compact.compactions"], st["treedb.bg_storage_compact.band"],
			st["treedb.bg_storage_compact.no_progress_streak"], st["treedb.bg_storage_compact.backoff_until_unix"],
			liveBytes, peakFiles, peakBytes, curFiles, curBytes)
	}

	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	closed = true

	reopened, reopenCleanup, err := OpenBackendWithCachedLeafLog(retainedRewriteTestOptions(dir, -1))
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
}
