package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func parseVacuumNoopSkips(t *testing.T, db *DB) uint64 {
	t.Helper()
	raw, ok := db.Stats()["treedb.vacuum.noop_skips"]
	if !ok {
		t.Fatalf("missing treedb.vacuum.noop_skips in Stats()")
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse treedb.vacuum.noop_skips=%q: %v", raw, err)
	}
	return v
}

func TestVacuumIndexOnlineSkipGate_DensePostWriteSkipsAndForcedRewrites(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	for _, tc := range []struct {
		name              string
		outerLeavesInVLog bool
	}{
		{name: "inline_leaves", outerLeavesInVLog: false},
		{name: "vlog_leaves", outerLeavesInVLog: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{
				Dir:                        dir,
				ResolvedProfile:            ProfileNoWALFast,
				Durability:                 DurabilityWALOffRelaxed,
				IndexOuterLeavesInValueLog: tc.outerLeavesInVLog,
				DisableBackgroundPrune:     true,
				ChunkSize:                  defaultChunkSize,
			}
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			var leafLog *registeredLeafPageLog
			if tc.outerLeavesInVLog {
				leafLog = &registeredLeafPageLog{db: db, dir: dir}
				if err := leafLog.ensureWriter(); err != nil {
					_ = db.Close()
					t.Fatalf("ensure leaf writer: %v", err)
				}
				db.SetLeafPageLog(leafLog)
				defer closeVacuumTestLeafPageLog(t, db, leafLog)
			}
			defer func() { _ = db.Close() }()

			val := bytes.Repeat([]byte("d"), 64)
			b := db.NewBatch()
			for i := 0; i < 600; i++ {
				if err := b.Set([]byte(fmt.Sprintf("dense-%06d", i)), val); err != nil {
					_ = b.Close()
					t.Fatalf("Set %d: %v", i, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				t.Fatalf("WriteSync: %v", err)
			}
			_ = b.Close()
			// Second commit so both durable slots are populated (not pristine).
			if err := db.SetSync([]byte("dense-extra"), val); err != nil {
				t.Fatalf("SetSync extra: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			sentinel := filepath.Join(dir, indexNewFileName)
			if err := os.WriteFile(sentinel, []byte("untouched"), 0o600); err != nil {
				t.Fatal(err)
			}
			beforeIdx := db.idx.Load()
			skipsBefore := parseVacuumNoopSkips(t, db)

			// (a) VacuumIndexOnlineIfNeeded on a dense post-write index skips cleanly.
			stats, err := db.VacuumIndexOnlineIfNeeded(context.Background())
			if err != nil {
				t.Fatalf("VacuumIndexOnlineIfNeeded: %v", err)
			}
			if stats.WorkCompleted || stats.ReplacementPagerPages != 0 || stats.Phase != "below-threshold" {
				t.Fatalf("expected below-threshold skip, got %+v", stats)
			}
			if db.idx.Load() != beforeIdx {
				t.Fatal("skipped vacuum replaced index generation")
			}
			if got := parseVacuumNoopSkips(t, db); got != skipsBefore+1 {
				t.Fatalf("treedb.vacuum.noop_skips=%d want %d", got, skipsBefore+1)
			}
			if data, err := os.ReadFile(sentinel); err != nil || string(data) != "untouched" {
				t.Fatalf("skipped vacuum touched sentinel: data=%q err=%v", data, err)
			}

			// Repeated call with no intervening writes hits lastVacuumedRoot fast path.
			runtime.GC()
			start := time.Now()
			noopStats, err := db.VacuumIndexOnlineIfNeeded(context.Background())
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("repeated VacuumIndexOnlineIfNeeded: %v", err)
			}
			if elapsed >= 5*time.Millisecond || noopStats.WorkCompleted || noopStats.Phase != "noop" {
				t.Fatalf("expected fast noop after skip, got elapsed=%v stats=%+v", elapsed, noopStats)
			}
			if got := parseVacuumNoopSkips(t, db); got != skipsBefore+2 {
				t.Fatalf("treedb.vacuum.noop_skips=%d want %d", got, skipsBefore+2)
			}

			// (c) Unconditional VacuumIndexOnlineWithStats still rebuilds after a write.
			if err := db.SetSync([]byte("dense-extra-2"), val); err != nil {
				t.Fatalf("SetSync extra-2: %v", err)
			}
			if err := os.Remove(sentinel); err != nil {
				t.Fatal(err)
			}
			uncondStats, err := db.VacuumIndexOnlineWithStats(context.Background())
			if err != nil {
				t.Fatalf("unconditional VacuumIndexOnlineWithStats: %v", err)
			}
			if !uncondStats.WorkCompleted || uncondStats.ReplacementPagerPages == 0 || db.idx.Load() == beforeIdx {
				t.Fatalf("expected unconditional VacuumIndexOnlineWithStats to replace dense index, got %+v", uncondStats)
			}
			if got, err := db.Get([]byte("dense-extra-2")); err != nil || !bytes.Equal(got, val) {
				t.Fatalf("post-vacuum Get(dense-extra-2)=%q err=%v", got, err)
			}
			// Forced vacuum also always rebuilds even with zero intervening writes.
			idxAfterUncond := db.idx.Load()
			forcedStats, err := db.vacuumIndexOnlineWithStatsForced(context.Background(), true)
			if err != nil {
				t.Fatalf("forced vacuum: %v", err)
			}
			if !forcedStats.WorkCompleted || forcedStats.ReplacementPagerPages == 0 || db.idx.Load() == idxAfterUncond {
				t.Fatalf("expected forced vacuum to replace dense index, got %+v", forcedStats)
			}
			// Forced vacuum records lastVacuumedRoot so a subsequent IfNeeded call no-ops.
			postForcedNoop, err := db.VacuumIndexOnlineIfNeeded(context.Background())
			if err != nil {
				t.Fatalf("post-forced noop: %v", err)
			}
			if postForcedNoop.WorkCompleted || postForcedNoop.Phase != "noop" {
				t.Fatalf("expected noop after forced vacuum, got %+v", postForcedNoop)
			}
		})
	}
}

func TestVacuumIndexOnlineSkipGate_FragmentedPostDeleteCompacts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		ResolvedProfile:            ProfileNoWALFast,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: false,
		DisableBackgroundPrune:     true,
		ChunkSize:                  defaultChunkSize,
		KeepRecent:                 1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const totalKeys = 6000
	val := bytes.Repeat([]byte("p"), 200)
	b := db.NewBatch()
	for i := 0; i < totalKeys; i++ {
		if err := b.Set([]byte(fmt.Sprintf("frag-%06d", i)), val); err != nil {
			_ = b.Close()
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync seed: %v", err)
	}
	_ = b.Close()

	// Delete 90% of keys so reclaimable pages exceed both the 64-page floor and 25% ratio.
	del := db.NewBatch()
	for i := 0; i < totalKeys; i++ {
		if i%10 == 0 {
			continue
		}
		if err := del.Delete([]byte(fmt.Sprintf("frag-%06d", i))); err != nil {
			_ = del.Close()
			t.Fatalf("Delete %d: %v", i, err)
		}
	}
	if err := del.WriteSync(); err != nil {
		_ = del.Close()
		t.Fatalf("WriteSync delete: %v", err)
	}
	_ = del.Close()

	// Advance both durable slots past the pre-delete root so COW-retired pages
	// move into FreeCount() / ReclaimablePages().
	for _, k := range []string{"frag-sentinel-a", "frag-sentinel-b"} {
		if err := db.SetSync([]byte(k), []byte("ok")); err != nil {
			t.Fatalf("SetSync %s: %v", k, err)
		}
	}

	gen := db.idx.Load()
	totalPages := gen.pager.PageCount()
	reclaimable := gen.allocator.Counters().ReclaimablePages()
	if reclaimable < compactStorageIndexFreelistReclaimablePages ||
		!compactStorageRatioAtLeastPPM(reclaimable, totalPages, compactStorageIndexFreelistReclaimablePPM) {
		t.Fatalf("precondition failed: reclaimable=%d total=%d (want >=%d and >=25%%)",
			reclaimable, totalPages, compactStorageIndexFreelistReclaimablePages)
	}

	indexPath := filepath.Join(dir, indexFileName)
	beforeInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("stat before: %v", err)
	}
	stats, err := db.VacuumIndexOnlineIfNeeded(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineIfNeeded: %v", err)
	}
	if !stats.WorkCompleted || stats.ReplacementPagerPages == 0 || db.idx.Load() == gen {
		t.Fatalf("expected fragmented index to compact, got %+v", stats)
	}
	afterInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("stat after: %v", err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected index.db to shrink: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}
	if got, err := db.Get([]byte("frag-000000")); err != nil || !bytes.Equal(got, val) {
		t.Fatalf("Get(frag-000000)=%q err=%v", got, err)
	}
}

func TestVacuumIndexOnlineSkipGate_ChunkSlackStillCompacts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	dir := t.TempDir()
	const largeChunkSize = int64(4 << 20)
	db, err := Open(Options{
		Dir:                        dir,
		ResolvedProfile:            ProfileNoWALFast,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
		ChunkSize:                  largeChunkSize,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := &registeredLeafPageLog{db: db, dir: dir}
	if err := leafLog.ensureWriter(); err != nil {
		_ = db.Close()
		t.Fatalf("ensure leaf writer: %v", err)
	}
	db.SetLeafPageLog(leafLog)
	defer closeVacuumTestLeafPageLog(t, db, leafLog)
	defer func() { _ = db.Close() }()

	val := bytes.Repeat([]byte("c"), 128)
	for round := 0; round < 2; round++ {
		b := db.NewBatch()
		for i := 0; i < 200; i++ {
			if err := b.Set([]byte(fmt.Sprintf("slack-%05d", i)), val); err != nil {
				_ = b.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()
	}

	indexPath := filepath.Join(dir, indexFileName)
	beforeInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("stat before: %v", err)
	}
	if beforeInfo.Size() < largeChunkSize {
		t.Fatalf("expected >=%d index.db before vacuum, got %d", largeChunkSize, beforeInfo.Size())
	}
	beforeIdx := db.idx.Load()
	stats, err := db.VacuumIndexOnlineIfNeeded(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineIfNeeded: %v", err)
	}
	if !stats.WorkCompleted || stats.ReplacementPagerPages == 0 || db.idx.Load() == beforeIdx {
		t.Fatalf("expected chunk-slack index to compact, got %+v", stats)
	}
	afterInfo, err := os.Stat(indexPath)
	if err != nil {
		t.Fatalf("stat after: %v", err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected index.db to shrink: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}
}
