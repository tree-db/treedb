package kv

import (
	"context"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func TestBackgroundIndexVacuumPriorityDebtPending(t *testing.T) {
	w := &bgIndexVacuumWorker{freelistReclaimablePages: 64}
	w.enabled.Store(true)
	db := &DB{}

	snap := backenddb.IndexVacuumFreelistDebtSnapshot{
		FreelistReclaimableValid: true,
		FreelistReclaimable:      128,
		FreelistReclaimablePPM:   499_999,
	}
	restore := setBackgroundIndexVacuumFreelistDebtSnapshotHookForTest(func(*DB) (backenddb.IndexVacuumFreelistDebtSnapshot, bool) {
		return snap, true
	})
	defer restore()

	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below 500_000 PPM")
	}

	snap.FreelistReclaimablePPM = 500_000
	if !w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=true at 500_000 PPM with >=64 reclaimable pages")
	}

	// Bulk ingest suppresses background vacuum, so it must not reserve priority.
	backend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = backend.Close() }()
	db.backend = backend
	endBulk := backend.BeginBulkIngest()
	if w.priorityDebtPending(db) {
		endBulk()
		t.Fatal("expected priorityDebtPending=false during active bulk ingest")
	}
	endBulk()
	if !w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=true after bulk ingest ends")
	}

	// Configured ratio threshold above 500_000 PPM must govern the priority cutoff.
	w.freelistReclaimableRatioPPM = 750_000
	snap.FreelistReclaimablePPM = 600_000
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below configured 750_000 PPM threshold")
	}
	snap.FreelistReclaimablePPM = 750_000
	if !w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=true at configured 750_000 PPM threshold")
	}
	w.freelistReclaimableRatioPPM = 0

	snap.FreelistReclaimable = 63
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below reclaimable page threshold")
	}
	snap.FreelistReclaimable = 128

	// Repeated retryable vacuum failures bound priority deferral so leaf
	// packing cannot starve behind non-progressing vacuum retries.
	for i := uint32(1); i < backgroundIndexVacuumMaxPriorityRetries; i++ {
		w.recordVacuumError(backenddb.ErrVacuumConcurrentMutation)
		if !w.priorityDebtPending(db) {
			t.Fatalf("expected priorityDebtPending=true after %d retryable failure(s)", i)
		}
	}
	w.recordVacuumError(backenddb.ErrVacuumConcurrentMutation)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false after reaching max consecutive retryable failures")
	}
	w.consecutiveRetryFailures.Store(0)

	// A caller-canceled vacuum leaves retryProbe set so an unchanged periodic
	// pass re-probes with the worker's live context instead of stalling.
	w.retryProbe = false
	w.recordVacuumError(context.Canceled)
	if !w.retryProbe {
		t.Fatal("expected retryProbe=true after canceled vacuum pass")
	}
	w.retryProbe = false

	// Unresolved permanent failure must stay suppressed even if lastOutcome
	// later becomes "unchanged".
	w.permanentFailureActive.Store(true)
	w.lastOutcome.Store(backgroundIndexVacuumOutcomeUnchanged)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false while permanentFailureActive=true even when lastOutcome=unchanged")
	}
	w.permanentFailureActive.Store(false)

	w.unsupported.Store(true)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false when unsupported=true")
	}
	w.unsupported.Store(false)

	w.enabled.Store(false)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false when background vacuum is disabled")
	}
}
