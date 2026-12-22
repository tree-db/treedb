package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestValueLogGC_OuterLeafSingleCombinedScan(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	appendPointersInNewSegment(t, db.dir, 0, 1, 10_000, 1, func(int) []byte { return []byte("dead-old") })
	appendPointersInNewSegment(t, db.dir, 0, 2, 11_000, 1, func(int) []byte { return []byte("active") })
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value-log set: %v", err)
	}
	oldPath := filepath.Join(ValueLogDirPath(db.dir), "value-l0-000001.log")

	var reachabilityScans int
	db.valueLogRefTracker.invalidate()
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		reachabilityScans++
	})
	stats, err := db.ValueLogGC(context.Background(), ValueLogGCOptions{})
	restore()
	if err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	if reachabilityScans != 1 {
		t.Fatalf("outer-leaf ValueLogGC reachability scans=%d want=1 (single combined recoverable-root scan)", reachabilityScans)
	}
	seq, gen := db.currentValueLogRefView()
	if _, ok := db.valueLogRefTracker.referencedSetGeneration(seq, gen); !ok {
		t.Fatalf("expected outer-leaf GC scan to repair valueLogRefTracker at seq=%d gen=%d", seq, gen)
	}
	if stats.AbortedStaleScan {
		t.Fatalf("unexpected AbortedStaleScan on quiescent GC: %+v", stats)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("SegmentsDeleted=%d want=1 (%+v)", stats.SegmentsDeleted, stats)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("expected dead segment %s to be deleted, stat err=%v", oldPath, err)
	}
}

func TestValueLogGC_TrackerMissRepairsTrackerCounts(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	livePtr := appendPointersInNewSegment(t, db.dir, 0, 1, 14_000, 1, func(int) []byte { return []byte("live") })[0]
	appendPointersInNewSegment(t, db.dir, 0, 2, 15_000, 1, func(int) []byte { return []byte("active") })
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value-log set: %v", err)
	}
	setValueLogPointer(t, db, []byte("live-key"), livePtr)

	db.valueLogRefTracker.invalidate()
	var firstScans int
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		firstScans++
	})
	if _, err := db.ValueLogGC(context.Background(), ValueLogGCOptions{DryRun: true}); err != nil {
		restore()
		t.Fatalf("first ValueLogGC: %v", err)
	}
	restore()
	if firstScans != 1 {
		t.Fatalf("first ValueLogGC scans=%d want=1", firstScans)
	}
	seq, gen := db.currentValueLogRefView()
	refs, ok := db.valueLogRefTracker.referencedSetGeneration(seq, gen)
	if !ok {
		t.Fatalf("expected tracker to be repaired after GC cache miss")
	}
	if _, found := refs[livePtr.FileID]; !found {
		t.Fatalf("repaired tracker missing live fileID %d: %v", livePtr.FileID, refs)
	}
}

func TestValueLogGC_RepeatedPostScanPublicationSetsAbortedStaleScan(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	appendPointersInNewSegment(t, db.dir, 0, 1, 12_000, 1, func(int) []byte { return []byte("old") })
	appendPointersInNewSegment(t, db.dir, 0, 2, 13_000, 1, func(int) []byte { return []byte("active") })
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value-log set: %v", err)
	}
	db.valueLogRefTracker.invalidate()
	oldPath := filepath.Join(ValueLogDirPath(db.dir), "value-l0-000001.log")

	var attempts int
	var publishErr error
	restore := registerValueLogGCPostScanHook(func() {
		attempts++
		publishErr = db.Set([]byte(fmt.Sprintf("publish-after-outer-scan-%d", attempts)), []byte("ok"))
	})
	stats, err := db.ValueLogGC(context.Background(), ValueLogGCOptions{})
	restore()
	if err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	if publishErr != nil {
		t.Fatalf("publish after scan: %v", publishErr)
	}
	if attempts != 2 {
		t.Fatalf("attempts=%d want=2", attempts)
	}
	if !stats.AbortedStaleScan {
		t.Fatalf("expected AbortedStaleScan=true when stale retries exhausted, got %+v", stats)
	}
	if stats.SegmentsDeleted != 0 || stats.BytesDeleted != 0 {
		t.Fatalf("unexpected deletion on stale abort: %+v", stats)
	}
	if _, err := os.Stat(oldPath); err != nil {
		t.Fatalf("expected unvalidated segment to remain on disk: %v", err)
	}
}
