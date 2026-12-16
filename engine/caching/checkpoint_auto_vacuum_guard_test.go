package caching

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

type mockDirBackend struct {
	*MockBackend
	dir string
}

func (m *mockDirBackend) Dir() string {
	return m.dir
}

func TestCheckpoint_AutoVacuumSkipsLargeIndexDB(t *testing.T) {
	dir := t.TempDir()
	indexPath := filepath.Join(dir, "index.db")
	f, err := os.Create(indexPath)
	if err != nil {
		t.Fatalf("create index.db: %v", err)
	}
	if err := f.Truncate(checkpointAutoVacuumMaxIndexBytes); err != nil {
		_ = f.Close()
		t.Fatalf("truncate index.db to %d: %v", checkpointAutoVacuumMaxIndexBytes, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close index.db: %v", err)
	}

	fragCalledErr := errors.New("FragmentationReport must not run on >= 512 MiB index.db")
	base := NewMockBackend()
	base.fragErr = fragCalledErr
	backend := &mockDirBackend{MockBackend: base, dir: dir}

	db := &DB{
		backend:                    backend,
		indexOuterLeavesInValueLog: true,
	}
	if err := db.maybeVacuumSparseIndexOnCheckpoint(false); err != nil {
		t.Fatalf("expected >= 512 MiB outer-leaf index.db to skip FragmentationReport, got err=%v", err)
	}

	// Pager-leaf databases with DisableWAL/ExternalCommandWAL (disableJournal: true)
	// must also honor the 512 MiB ceiling after reaching the sparse-check cadence.
	pagerDB := &DB{
		backend:        backend,
		disableJournal: true,
	}
	pagerDB.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)
	if err := pagerDB.maybeVacuumSparseIndexOnCheckpoint(false); err != nil {
		t.Fatalf("expected >= 512 MiB pager-leaf index.db to skip FragmentationReport, got err=%v", err)
	}

	// Below the 512 MiB ceiling (>= 64 MiB), both branches still run as expected.
	if err := os.Truncate(indexPath, 64<<20); err != nil {
		t.Fatalf("truncate index.db to 64 MiB: %v", err)
	}
	if err := db.maybeVacuumSparseIndexOnCheckpoint(false); !errors.Is(err, fragCalledErr) {
		t.Fatalf("expected 64 MiB outer-leaf index.db to invoke FragmentationReport, got err=%v", err)
	}
	if err := pagerDB.maybeVacuumSparseIndexOnCheckpoint(false); !errors.Is(err, fragCalledErr) {
		t.Fatalf("expected 64 MiB pager-leaf index.db to invoke FragmentationReport, got err=%v", err)
	}
}

func TestCheckpoint_NoAutoVacuumContextSkipsSparseVacuum(t *testing.T) {
	dir := t.TempDir()
	wantErr := errors.New("vacuum called")
	backend := NewMockBackend()
	backend.fragReport = map[string]string{
		"treedb.user.pages":                 strconv.FormatUint(checkpointSparseIndexMinPages, 10),
		"treedb.user.internal_fill_ppm_p50": strconv.FormatUint(checkpointSparseIndexMaxInternalFillP50PPM-1, 10),
		"treedb.user.internal_fill_ppm_avg": strconv.FormatUint(checkpointSparseIndexMaxInternalFillAvgPPM-1, 10),
	}
	backend.vacuumErr = wantErr

	db, err := Open(dir, backend, Options{
		AllowUnsafe: true,
		DisableWAL:  true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	db.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)
	if err := db.CheckpointNoAutoVacuumContext(context.Background()); err != nil {
		t.Fatalf("CheckpointNoAutoVacuumContext: %v", err)
	}
	backend.mu.RLock()
	calls := backend.vacuumCalls
	backend.mu.RUnlock()
	if calls != 0 {
		t.Fatalf("CheckpointNoAutoVacuumContext vacuum calls=%d want 0", calls)
	}

	// Normal CheckpointContext still runs the sparse-index auto-vacuum check.
	if err := db.CheckpointContext(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("CheckpointContext err=%v want %v", err, wantErr)
	}
}
