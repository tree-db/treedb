package kv

import (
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

	snap.FreelistReclaimable = 63
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below reclaimable page threshold")
	}
	snap.FreelistReclaimable = 128

	w.lastOutcome.Store(backgroundIndexVacuumOutcomePermanentFailure)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false after permanent vacuum failure")
	}
	w.lastOutcome.Store(backgroundIndexVacuumOutcomeNone)

	w.enabled.Store(false)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false when background vacuum is disabled")
	}
}
