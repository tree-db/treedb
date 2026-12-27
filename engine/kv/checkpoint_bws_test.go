package kv

import (
	"fmt"
	"strconv"
	"testing"
)

func TestNonCOWPublicExplicitCheckpointScansCommandWALOnce(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                              dir,
		Durability:                       DurabilityWALOnRelaxed,
		CommandWAL:                       true,
		CommandWALStatsScan:              true,
		MaxWALBytes:                      -1,
		BackgroundCheckpointInterval:     -1,
		BackgroundCheckpointIdleDuration: -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	scanCount := func() uint64 {
		t.Helper()
		raw := db.backend.Stats()["treedb.command_wal.cleanup.scan.count_total"]
		count, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatalf("parse cleanup scan count %q: %v", raw, err)
		}
		return count
	}

	writeBatch := func(prefix string) {
		t.Helper()
		b := db.NewBatch()
		for i := 0; i < 64; i++ {
			if err := b.Set([]byte(fmt.Sprintf("%s-%04d", prefix, i)), []byte("payload-value-0123456789")); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	// Seed an initial checkpointed epoch, then write a second epoch so there is
	// at least one covered closed command-WAL segment to reclaim.
	writeBatch("epoch1")
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("first Checkpoint: %v", err)
	}

	writeBatch("epoch2")
	beforeScans := scanCount()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("second Checkpoint: %v", err)
	}
	if got := scanCount() - beforeScans; got != 1 {
		t.Fatalf("non-COW public Checkpoint scanned command WAL %d times, want 1", got)
	}
	if segs := publicCommandWALSegmentNames(t, dir); len(segs) != 1 {
		t.Fatalf("command WAL segments after Checkpoint = %v, want 1 active segment", segs)
	}
}
