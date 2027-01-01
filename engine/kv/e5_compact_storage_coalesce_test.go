package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func e5MakeDeterministicPayload(seed int, size int) []byte {
	buf := make([]byte, size)
	x := uint64(seed+1) * 0x9e3779b97f4a7c15
	for i := 0; i+8 <= len(buf); i += 8 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		binary.LittleEndian.PutUint64(buf[i:i+8], x)
	}
	return buf
}

func TestCompactStorageFull_PreservesUnderfilledActiveHotLanesAndCoalesces9MiBSegments(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	// Set target segment count to 16 (1.5x threshold = 24 segments) so ~32
	// 9 MiB segments (~288 MiB total, adaptive target >= 18 MiB -> ceiling >= 9 MiB)
	// exercise the exact multi-GiB 350-segment host185 geometry in < 2s under -race.
	valuelog.MaxMappedSealedSegments = 16

	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.MemtableMode = "btree"
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 4
	opts.FlushThreshold = 64 << 20
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.PointerThreshold = 512
	opts.ValueLog.Compression = ValueLogCompressionOff
	opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold
	opts.ValueLog.Generational.HotSegmentTargetBytes = 9 << 20
	opts.ValueLog.Generational.WarmSegmentTargetBytes = 64 << 20
	opts.ValueLog.Generational.ColdSegmentTargetBytes = 64 << 20
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 64 << 20

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if db.cached == nil || db.cached.COWMode() {
		t.Fatalf("expected non-COW cached DB with striped lanes")
	}

	// Write ~300 MiB of 64 KiB values across 4 striped hot lanes with 9 MiB hot
	// rotation targets so we seal ~32 x ~9 MiB primary segments PLUS leave 4
	// underfilled (< 3 MiB, 0% stale) active hot writer lanes!
	const valSize = 64 << 10
	const totalKeys = 4860 // ~303.75 MiB -> ~32 sealed 9 MiB segments + 4 underfilled active hot lanes
	sampleExpected := make(map[string][]byte, 128)

	keyIdx := 0
	for batchNum := 0; keyIdx < totalKeys; batchNum++ {
		b := db.NewBatch()
		for j := 0; j < 60 && keyIdx < totalKeys; j++ {
			k := fmt.Sprintf("e5-key-%06d", keyIdx)
			v := e5MakeDeterministicPayload(keyIdx, valSize)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
			if keyIdx%40 == 0 {
				sampleExpected[k] = v
			}
			keyIdx++
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Write batch %d: %v", batchNum, err)
		}
		_ = b.Close()
		if batchNum%8 == 7 {
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint(%d): %v", batchNum, err)
			}
		}
	}
	// Overwrite 100 keys in the earliest segment so we ALSO have stale debt
	// co-packed alongside the ~9 MiB 0%-stale segments!
	staleBatch := db.NewBatch()
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("e5-key-%06d", i)
		v := e5MakeDeterministicPayload(1_000_000+i, valSize)
		if err := staleBatch.Set([]byte(k), v); err != nil {
			_ = staleBatch.Close()
			t.Fatalf("overwrite Set(%s): %v", k, err)
		}
		if _, tracked := sampleExpected[k]; tracked {
			sampleExpected[k] = v
		}
	}
	if err := staleBatch.Write(); err != nil {
		_ = staleBatch.Close()
		t.Fatalf("overwrite Write: %v", err)
	}
	_ = staleBatch.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before CompactStorageFull: %v", err)
	}

	valueDir := treedbdb.ValueLogDirPath(dir)
	cleanValueDir := filepath.Clean(valueDir)
	beforeValueFiles := listSegmentNamesByPrefix(t, valueDir, "")
	if len(beforeValueFiles) <= 24 {
		t.Fatalf("expected > 24 (1.5x target=16) value_vlog files before CompactStorageFull, got %d", len(beforeValueFiles))
	}

	// Capture every underfilled 0%-stale active hot writer lane before CompactStorageFull.
	activeBefore := make(map[string]int64)
	for _, p := range db.cached.ValueLogInUsePaths() {
		if filepath.Clean(filepath.Dir(p)) != cleanValueDir {
			continue
		}
		base := filepath.Base(p)
		if sz, ok := beforeValueFiles[base]; ok && sz > 0 && sz < 8<<20 {
			activeBefore[base] = sz
		}
	}
	if len(activeBefore) == 0 {
		t.Fatalf("expected at least 1 underfilled (< 8 MiB) active value_vlog hot lane before CompactStorageFull; inUse=%v files=%v",
			db.cached.ValueLogInUsePaths(), beforeValueFiles)
	}

	ctx := context.Background()
	stats, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStorage(Full): %v", err)
	}

	// 1. Underfilled 0%-stale active hot lanes must NOT have been rotated!
	activeAfter := make(map[string]struct{})
	for _, p := range db.cached.ValueLogInUsePaths() {
		if filepath.Clean(filepath.Dir(p)) == cleanValueDir {
			activeAfter[filepath.Base(p)] = struct{}{}
		}
	}
	for name, beforeSz := range activeBefore {
		if _, stillActive := activeAfter[name]; !stillActive {
			t.Fatalf("CompactStorageFull rotated underfilled 0%%-stale active hot lane %s (%d bytes)! activeBefore=%v activeAfter=%v",
				name, beforeSz, activeBefore, activeAfter)
		}
	}

	// 2. Sealed ~9 MiB segments must have coalesced into 64 MiB cold segments,
	// bringing total segment count well below 1.5x target (<= 16, down from > 28).
	// On Windows, unlinking retired segments can hit transient sharing violations
	// and finish asynchronously via valuelog.Manager's zombie-removal retries,
	// so poll up to a bounded deadline before failing.
	if stats.ValueLogRewrite.SourceSegmentsUnreferenced == 0 {
		t.Fatalf("expected CompactStorageFull to unreference coalesced ~9 MiB segments: before=%d stats.Rewrite=%+v",
			len(beforeValueFiles), stats.ValueLogRewrite)
	}
	var afterValueFiles map[string]int64
	var packedLargeCount int
	deadline := time.Now().Add(10 * time.Second)
	for {
		afterValueFiles = listSegmentNamesByPrefix(t, valueDir, "")
		packedLargeCount = 0
		for _, sz := range afterValueFiles {
			if sz >= 32<<20 {
				packedLargeCount++
			}
		}
		if len(afterValueFiles) <= 16 && packedLargeCount >= 3 {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		if len(afterValueFiles) > 16 {
			_ = db.cached.ReconcileRetiredValueLogReader()
			db.PurgeReadCaches()
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(afterValueFiles) > 16 || packedLargeCount < 3 {
		t.Fatalf("expected ~9 MiB segments coalesced into >=3 >=32-64 MiB segments and total files <= 16: before=%d after=%d (packedLarge=%d) stats.Rewrite=%+v files=%v",
			len(beforeValueFiles), len(afterValueFiles), packedLargeCount, stats.ValueLogRewrite, afterValueFiles)
	}

	// 3. Monotonic convergence: follow-up CompactStoragePlan(Full) must select 0 rewrite candidates!
	followPlan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("follow-up CompactStoragePlan(Full): %v", err)
	}
	if followPlan.ValueLogRewritePlan.SegmentsSelected != 0 {
		t.Fatalf("expected 0 remaining value_vlog rewrite candidates after CompactStorageFull convergence, got %d: %+v",
			followPlan.ValueLogRewritePlan.SegmentsSelected, followPlan.ValueLogRewritePlan)
	}

	// Verify sampled keys survive intact.
	for k, want := range sampleExpected {
		got, err := db.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch after CompactStorageFull: len=%d err=%v", k, len(got), err)
		}
	}
}
