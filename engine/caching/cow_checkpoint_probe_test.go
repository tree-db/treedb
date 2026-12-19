package caching

import (
	"context"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type checkpointProbeBackend struct {
	*MockBackend
	db              *DB
	probe, mutation bool
	t               *testing.T
}

func (b *checkpointProbeBackend) FragmentationReport() (map[string]string, error) {
	b.probe = true
	if !b.db.checkpointWriteCutoverActive.Load() || b.db.cow.refreshRequired.Load() {
		b.t.Error("read-only fragmentation probe must keep cutover fenced without reporting an unreconciled basis")
	}
	return b.MockBackend.FragmentationReport()
}

func (b *checkpointProbeBackend) VacuumIndexOnline(context.Context) error {
	b.mutation = true
	if !b.db.checkpointWriteCutoverActive.Load() || !b.db.cow.refreshRequired.Load() {
		b.t.Error("vacuum must see both the cutover fence and refresh requirement before mutation")
	}
	return backenddb.ErrVacuumUnsupported
}

func TestCOWCheckpointRefreshStartsAtVacuum(t *testing.T) {
	t.Setenv(envDisableCheckpointAutoVacuum, "false")
	for _, tc := range []struct {
		name   string
		sparse bool
	}{{"no-op", false}, {"unsupported", true}} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &checkpointProbeBackend{MockBackend: NewMockBackend(), t: t}
			if tc.sparse {
				backend.fragReport = map[string]string{"treedb.user.pages": "128", "treedb.user.internal_fill_ppm_p50": "1", "treedb.user.internal_fill_ppm_avg": "1"}
			}
			db := &DB{backend: backend, cow: &cowCache{}, disableJournal: true}
			backend.db = db
			db.checkpointing.Store(true)
			db.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)
			if err := db.vacuumCOWCheckpointBasis(false); err != nil {
				t.Fatal(err)
			}
			if !backend.probe || backend.mutation != tc.sparse || db.cow.refreshRequired.Load() || db.checkpointAutoVacuumRuns.Load() != 0 {
				t.Fatalf("probe=%v mutation=%v refresh=%v runs=%d", backend.probe, backend.mutation, db.cow.refreshRequired.Load(), db.checkpointAutoVacuumRuns.Load())
			}
		})
	}
}
