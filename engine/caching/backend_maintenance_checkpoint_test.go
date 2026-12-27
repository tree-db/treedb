package caching

import (
	"context"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

type spyMaintenanceAutoVacuumBackend struct {
	*backenddb.DB
	vacuumCalls int
}

func (b *spyMaintenanceAutoVacuumBackend) FragmentationReport() (map[string]string, error) {
	return map[string]string{
		"treedb.user.pages":                 "2048",
		"treedb.user.internal_fill_ppm_p50": "100000",
		"treedb.user.internal_fill_ppm_avg": "100000",
	}, nil
}

func (b *spyMaintenanceAutoVacuumBackend) CheckpointSparseDecision(uint64) (map[string]string, bool, error) {
	return map[string]string{
		"treedb.user.pages": "1",
	}, false, nil
}

func (b *spyMaintenanceAutoVacuumBackend) VacuumIndexOnline(ctx context.Context) error {
	b.vacuumCalls++
	<-ctx.Done()
	return ctx.Err()
}

func (b *spyMaintenanceAutoVacuumBackend) VacuumIndexOnlinePreserveTwigs(ctx context.Context) error {
	return b.VacuumIndexOnline(ctx)
}

func TestRunWithBackendMaintenance_SkipsRedundantAutoVacuumCheckpoint(t *testing.T) {
	dir := t.TempDir()
	base, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	spy := &spyMaintenanceAutoVacuumBackend{DB: base}
	db, err := Open(dir, spy, Options{FlushThreshold: 64 << 10, DisableWAL: true, AllowUnsafe: true})
	if err != nil {
		_ = base.Close()
		t.Fatalf("caching.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Trigger sparse auto-vacuum eligibility on the next checkpoint.
	db.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)
	db.checkpointAutoVacuumLastCheckRun.Store(0)

	called := false
	start := time.Now()
	err = db.runWithBackendMaintenance(func() error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("runWithBackendMaintenance err=%v after %s (vacuumCalls=%d)", err, time.Since(start), spy.vacuumCalls)
	}
	if !called {
		t.Fatal("expected maintenance callback to run")
	}
	if spy.vacuumCalls != 0 {
		t.Fatalf("expected redundant checkpoint auto-vacuum to be skipped, got vacuumCalls=%d", spy.vacuumCalls)
	}
}
