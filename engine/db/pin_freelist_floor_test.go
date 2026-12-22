package db

import (
	"fmt"
	"math"
	"strconv"
	"testing"
)

func TestPinAndFreelistFloorSnapshotAndStats(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for i := 0; i < 4; i++ {
		if err := d.Set([]byte(fmt.Sprintf("k-%d", i)), []byte("value-payload")); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}

	// No active pin initially; Stats() must sample before taking its own snapshot.
	stats := d.Stats()
	if got := stats["treedb.pin.min_pinned_seq"]; got != fmt.Sprintf("%d", uint64(math.MaxUint64)) {
		t.Fatalf("idle min_pinned_seq=%q want MaxUint64", got)
	}
	if got := stats["treedb.pin.active_pins"]; got != "0" {
		t.Fatalf("idle active_pins=%q want 0", got)
	}
	for _, k := range []string{
		"treedb.freelist.free_ids",
		"treedb.freelist.retired_ids",
		"treedb.freelist.high_water",
		"treedb.freelist.oldest_recoverable_commit_seq",
		"treedb.freelist.min_pinned_snapshot_commit_seq",
		"treedb.freelist.history_floor_commit_seq",
		"treedb.freelist.last_reuse_lag",
	} {
		if _, ok := stats[k]; !ok {
			t.Fatalf("missing stats key %q", k)
		}
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	if err := d.Set([]byte("k-after"), []byte("v-after")); err != nil {
		t.Fatalf("Set after snap: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	floor := d.PinAndFreelistFloorSnapshot()
	if floor.ActivePins != 1 || floor.OldestPinOwner != "snapshot" || floor.MinPinnedSeq == math.MaxUint64 {
		t.Fatalf("unexpected floor while snapshot held: %+v", floor)
	}
	heldStats := d.Stats()
	if heldStats["treedb.pin.oldest_owner"] != "snapshot" {
		t.Fatalf("held oldest_owner=%q want snapshot", heldStats["treedb.pin.oldest_owner"])
	}
	gotMin, err := strconv.ParseUint(heldStats["treedb.pin.min_pinned_seq"], 10, 64)
	if err != nil || gotMin != floor.MinPinnedSeq {
		t.Fatalf("held min_pinned_seq=%q err=%v want %d", heldStats["treedb.pin.min_pinned_seq"], err, floor.MinPinnedSeq)
	}
	if floor.FreelistValid && floor.OldestRecoverableCommitSeq == 0 {
		t.Fatalf("expected non-zero OldestRecoverableCommitSeq on COW freelist: %+v", floor)
	}
}
