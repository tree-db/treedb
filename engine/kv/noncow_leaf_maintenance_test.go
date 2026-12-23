package kv

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
	"time"
)

func TestOpenBackendWithCachedLeafLog_AutomaticallySchedulesLeafMaintenance(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 1
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 8 << 10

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

	// Write and overwrite enough keys across rounds to create dead sealed leaf generations.
	const numKeys = 512
	var lastVal []byte
	for round := 0; round < 6; round++ {
		val := bytes.Repeat([]byte{byte('a' + round)}, 200)
		lastVal = val
		b := backend.NewBatch()
		for i := 0; i < numKeys; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k/%05d", i)), val); err != nil {
				_ = b.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// With zero app-level opt-ins, the scheduler must arm and run bounded
	// leaf-generation maintenance (GC and/or pack) automatically.
	deadline := time.Now().Add(15 * time.Second)
	var leafGCRuns, leafPackRuns, leafPackGCRuns uint64
	var state string
	for time.Now().Before(deadline) {
		st := statsFn()
		state = st["treedb.cache.vlog_generation.scheduler_state"]
		leafGCRuns, _ = strconv.ParseUint(st["treedb.cache.vlog_generation.leaf_gc.runs"], 10, 64)
		leafPackRuns, _ = strconv.ParseUint(st["treedb.cache.vlog_generation.leaf_pack.runs"], 10, 64)
		leafPackGCRuns, _ = strconv.ParseUint(st["treedb.cache.vlog_generation.leaf_pack.gc_runs"], 10, 64)
		if leafGCRuns > 0 || leafPackRuns > 0 || leafPackGCRuns > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if state == "disabled" {
		t.Fatalf("expected OpenBackendWithCachedLeafLog scheduler armed by default, got state=%q", state)
	}
	if leafGCRuns == 0 && leafPackRuns == 0 && leafPackGCRuns == 0 {
		t.Fatalf("expected automatic leaf maintenance on OpenBackendWithCachedLeafLog (state=%q leaf_gc=%d leaf_pack=%d leaf_pack_gc=%d)",
			state, leafGCRuns, leafPackRuns, leafPackGCRuns)
	}

	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	closed = true

	reopened, reopenCleanup, err := OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopenCleanup() }()
	for i := 0; i < numKeys; i++ {
		got, err := reopened.Get([]byte(fmt.Sprintf("k/%05d", i)))
		if err != nil || !bytes.Equal(got, lastVal) {
			t.Fatalf("reopen Get(k/%05d) mismatch: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestRunCachedBackendMaintenance_MarksNonCOWMaintenanceActive(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 1
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold

	database, err := openBackendWithCachedServices(opts)
	if err != nil {
		t.Fatalf("openBackendWithCachedServices: %v", err)
	}
	defer func() { _ = database.Close() }()
	if database.cached == nil || database.cached.COWMode() {
		t.Fatalf("expected non-COW cached service, got cached=%v cow=%v", database.cached != nil, database.cached != nil && database.cached.COWMode())
	}

	if database.cached.NonCOWBackendMaintenanceActive() {
		t.Fatal("expected NonCOWBackendMaintenanceActive()==false initially")
	}

	called := false
	if err := database.runCachedBackendMaintenance(func() error {
		called = true
		if !database.cached.NonCOWBackendMaintenanceActive() {
			t.Fatal("expected NonCOWBackendMaintenanceActive()==true inside runCachedBackendMaintenance")
		}
		return nil
	}); err != nil {
		t.Fatalf("runCachedBackendMaintenance: %v", err)
	}
	if !called {
		t.Fatal("expected maintenance callback to run")
	}
	if database.cached.NonCOWBackendMaintenanceActive() {
		t.Fatal("expected NonCOWBackendMaintenanceActive()==false after runCachedBackendMaintenance returns")
	}

	// Panic inside fn must still clear the non-COW maintenance active counter.
	func() {
		defer func() { _ = recover() }()
		_ = database.runCachedBackendMaintenance(func() error {
			if !database.cached.NonCOWBackendMaintenanceActive() {
				t.Error("expected NonCOWBackendMaintenanceActive()==true before panic")
			}
			panic("boom")
		})
	}()
	if database.cached.NonCOWBackendMaintenanceActive() {
		t.Fatal("expected NonCOWBackendMaintenanceActive()==false after panic in callback")
	}
}
