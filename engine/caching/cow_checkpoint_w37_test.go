package caching

import (
	"testing"
	"time"
)

func TestW37_VacuumCOWCheckpointBasisSkipsAutomaticFence(t *testing.T) {
	t.Setenv(envDisableCheckpointAutoVacuum, "false")
	backend := &checkpointProbeBackend{MockBackend: NewMockBackend(), t: t}
	backend.fragReport = map[string]string{
		"treedb.user.pages":                 "128",
		"treedb.user.internal_fill_ppm_p50": "1",
		"treedb.user.internal_fill_ppm_avg": "1",
	}
	db := &DB{backend: backend, cow: &cowCache{}, disableJournal: true}
	backend.db = db
	db.checkpointing.Store(true)
	db.checkpointRuns.Store(checkpointSparseIndexCheckEveryNoops)
	db.checkpointPostFrontierAdmission.Store(true)
	db.checkpointWriteCutoverActive.Store(false)

	// Hold writeMu exclusively (and refreshRequired=true) to verify automatic=true
	// neither blocks on writeMu nor clears refreshRequired nor flips cutover flags.
	db.cow.refreshRequired.Store(true)
	db.writeMu.Lock()
	done := make(chan error, 1)
	go func() {
		done <- db.vacuumCOWCheckpointBasis(true)
	}()
	select {
	case err := <-done:
		if err != nil {
			db.writeMu.Unlock()
			t.Fatalf("vacuumCOWCheckpointBasis(true) err = %v", err)
		}
	case <-time.After(2 * time.Second):
		db.writeMu.Unlock()
		t.Fatal("vacuumCOWCheckpointBasis(true) blocked on held writeMu")
	}
	db.writeMu.Unlock()

	if !db.checkpointPostFrontierAdmission.Load() {
		t.Fatal("vacuumCOWCheckpointBasis(true) closed checkpointPostFrontierAdmission")
	}
	if db.checkpointWriteCutoverActive.Load() {
		t.Fatal("vacuumCOWCheckpointBasis(true) set checkpointWriteCutoverActive")
	}
	if !db.cow.refreshRequired.Load() {
		t.Fatal("vacuumCOWCheckpointBasis(true) unexpectedly cleared refreshRequired")
	}
	if backend.probe || backend.mutation {
		t.Fatalf("vacuumCOWCheckpointBasis(true) touched backend: probe=%v mutation=%v", backend.probe, backend.mutation)
	}

	// Verify automatic=false still sets cutover flags and runs the probe path.
	db.cow.refreshRequired.Store(false)
	if err := db.vacuumCOWCheckpointBasis(false); err != nil {
		t.Fatalf("vacuumCOWCheckpointBasis(false) err = %v", err)
	}
	if db.checkpointPostFrontierAdmission.Load() {
		t.Fatal("vacuumCOWCheckpointBasis(false) did not close checkpointPostFrontierAdmission")
	}
	if !db.checkpointWriteCutoverActive.Load() {
		t.Fatal("vacuumCOWCheckpointBasis(false) did not set checkpointWriteCutoverActive")
	}
	if !backend.probe || !backend.mutation {
		t.Fatalf("vacuumCOWCheckpointBasis(false) skipped probe/mutation: probe=%v mutation=%v", backend.probe, backend.mutation)
	}
}
