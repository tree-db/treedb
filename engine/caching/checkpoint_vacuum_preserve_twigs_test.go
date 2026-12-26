package caching

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
)

// Compile-time check that *backenddb.DB satisfies the optional preserve-twigs
// vacuum interface preferred by runCheckpointVacuum.
var _ interface {
	VacuumIndexOnlinePreserveTwigs(context.Context) error
} = (*backenddb.DB)(nil)

type preserveTwigsMockBackend struct {
	*MockBackend
	preserveCalls atomic.Int64
	preserveErr   error
}

func (m *preserveTwigsMockBackend) VacuumIndexOnlinePreserveTwigs(ctx context.Context) error {
	m.preserveCalls.Add(1)
	if m.preserveErr != nil {
		return m.preserveErr
	}
	return nil
}

func TestRunCheckpointVacuum_DispatchesPreserveTwigsWithFallback(t *testing.T) {
	t.Run("PrefersVacuumIndexOnlinePreserveTwigsWhenAvailable", func(t *testing.T) {
		base := NewMockBackend()
		base.fragReport = map[string]string{
			"treedb.user.pages":                 strconv.FormatUint(checkpointSparseIndexMinPages, 10),
			"treedb.user.internal_fill_ppm_p50": strconv.FormatUint(checkpointSparseIndexMaxInternalFillP50PPM-1, 10),
			"treedb.user.internal_fill_ppm_avg": strconv.FormatUint(checkpointSparseIndexMaxInternalFillAvgPPM-1, 10),
		}
		backend := &preserveTwigsMockBackend{MockBackend: base}
		db := &DB{
			backend:        backend,
			disableJournal: true,
		}
		db.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)

		if err := db.maybeVacuumSparseIndexOnCheckpoint(false); err != nil {
			t.Fatalf("maybeVacuumSparseIndexOnCheckpoint: %v", err)
		}
		if got := backend.preserveCalls.Load(); got != 1 {
			t.Fatalf("VacuumIndexOnlinePreserveTwigs calls=%d want 1", got)
		}
		base.mu.RLock()
		plainCalls := base.vacuumCalls
		base.mu.RUnlock()
		if plainCalls != 0 {
			t.Fatalf("VacuumIndexOnline fallback calls=%d want 0", plainCalls)
		}
		if got := db.checkpointAutoVacuumRuns.Load(); got != 1 {
			t.Fatalf("checkpointAutoVacuumRuns=%d want 1", got)
		}
	})

	t.Run("PreserveTwigsUnsupportedIsIgnored", func(t *testing.T) {
		base := NewMockBackend()
		backend := &preserveTwigsMockBackend{
			MockBackend: base,
			preserveErr: backenddb.ErrVacuumUnsupported,
		}
		db := &DB{backend: backend}

		if err := db.runCheckpointVacuum(backend); err != nil {
			t.Fatalf("runCheckpointVacuum(ErrVacuumUnsupported): %v", err)
		}
		if got := backend.preserveCalls.Load(); got != 1 {
			t.Fatalf("VacuumIndexOnlinePreserveTwigs calls=%d want 1", got)
		}
		if got := db.checkpointAutoVacuumRuns.Load(); got != 0 {
			t.Fatalf("checkpointAutoVacuumRuns=%d want 0 on ErrVacuumUnsupported", got)
		}
	})

	t.Run("PreserveTwigsErrorPropagates", func(t *testing.T) {
		wantErr := errors.New("preserve vacuum failed")
		base := NewMockBackend()
		backend := &preserveTwigsMockBackend{
			MockBackend: base,
			preserveErr: wantErr,
		}
		db := &DB{backend: backend}

		if err := db.runCheckpointVacuum(backend); !errors.Is(err, wantErr) {
			t.Fatalf("runCheckpointVacuum err=%v want %v", err, wantErr)
		}
		if got := db.checkpointAutoVacuumRuns.Load(); got != 0 {
			t.Fatalf("checkpointAutoVacuumRuns=%d want 0 on error", got)
		}
	})

	t.Run("FallsBackToVacuumIndexOnlineWhenUnavailable", func(t *testing.T) {
		base := NewMockBackend()
		base.fragReport = map[string]string{
			"treedb.user.pages":                 strconv.FormatUint(checkpointSparseIndexMinPages, 10),
			"treedb.user.internal_fill_ppm_p50": strconv.FormatUint(checkpointSparseIndexMaxInternalFillP50PPM-1, 10),
			"treedb.user.internal_fill_ppm_avg": strconv.FormatUint(checkpointSparseIndexMaxInternalFillAvgPPM-1, 10),
		}
		db := &DB{
			backend:        base,
			disableJournal: true,
		}
		db.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)

		if err := db.maybeVacuumSparseIndexOnCheckpoint(false); err != nil {
			t.Fatalf("maybeVacuumSparseIndexOnCheckpoint fallback: %v", err)
		}
		base.mu.RLock()
		plainCalls := base.vacuumCalls
		base.mu.RUnlock()
		if plainCalls != 1 {
			t.Fatalf("VacuumIndexOnline fallback calls=%d want 1", plainCalls)
		}
		if got := db.checkpointAutoVacuumRuns.Load(); got != 1 {
			t.Fatalf("checkpointAutoVacuumRuns=%d want 1", got)
		}
	})
}
