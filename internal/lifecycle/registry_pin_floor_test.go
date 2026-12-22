package lifecycle

import (
	"math"
	"testing"
	"time"
)

func TestReaderRegistry_PinFloorSnapshotOwnerAndAge(t *testing.T) {
	r := NewReaderRegistry()
	empty := r.PinFloorSnapshot(0)
	if empty.MinPinnedSeq != math.MaxUint64 || empty.ActivePins != 0 {
		t.Fatalf("empty snapshot=%+v", empty)
	}

	idSnap, err := r.RegisterWithOwner(100, PinOwnerSnapshot)
	if err != nil {
		t.Fatalf("RegisterWithOwner snapshot: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	idBG, err := r.RegisterWithOwner(50, PinOwnerBuildGroup)
	if err != nil {
		t.Fatalf("RegisterWithOwner build_group: %v", err)
	}

	snap := r.PinFloorSnapshot(0)
	if snap.MinPinnedSeq != 50 || snap.ActivePins != 2 || snap.OldestPinOwner != PinOwnerBuildGroup {
		t.Fatalf("got=%+v want min=50 active=2 owner=build_group", snap)
	}

	r.Unregister(idBG)
	snap = r.PinFloorSnapshot(0)
	if snap.MinPinnedSeq != 100 || snap.ActivePins != 1 || snap.OldestPinOwner != PinOwnerSnapshot {
		t.Fatalf("after releasing build_group got=%+v want min=100 active=1 owner=snapshot", snap)
	}
	if snap.OldestPinAge < 4*time.Millisecond {
		t.Fatalf("expected OldestPinAge >= 4ms, got %s", snap.OldestPinAge)
	}

	// Verify fallback slots also preserve owner and age telemetry.
	var ids []int64
	for i := 0; i < FastReaderShardCount+4; i++ {
		id, err := r.RegisterWithOwner(uint64(200+i), PinOwnerRecoverableRoot)
		if err != nil {
			t.Fatalf("fallback register %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	r.Unregister(idSnap)
	snap = r.PinFloorSnapshot(0)
	if snap.MinPinnedSeq != 200 || snap.OldestPinOwner != PinOwnerRecoverableRoot {
		t.Fatalf("fallback got=%+v want min=200 owner=recoverable_root", snap)
	}
	for _, id := range ids {
		r.Unregister(id)
	}
	empty = r.PinFloorSnapshot(0)
	if empty.MinPinnedSeq != math.MaxUint64 || empty.ActivePins != 0 {
		t.Fatalf("after release all got=%+v", empty)
	}

	// Verify shared fast cohort reports a still-active owner after the first claimant releases.
	firstID, _, err := r.RegisterWithHintAndOwner(100, 0, PinOwnerOptimisticWrite)
	if err != nil {
		t.Fatalf("first RegisterWithHintAndOwner: %v", err)
	}
	secondID, _, err := r.RegisterWithHintAndOwner(100, 0, PinOwnerSnapshot)
	if err != nil {
		t.Fatalf("second RegisterWithHintAndOwner: %v", err)
	}
	r.Unregister(firstID)
	snap = r.PinFloorSnapshot(0)
	if snap.ActivePins != 1 || snap.MinPinnedSeq != 100 || snap.OldestPinOwner != PinOwnerSnapshot {
		t.Fatalf("after first cohort claimant released got=%+v want active=1 min=100 owner=snapshot", snap)
	}
	r.Unregister(secondID)
}
