package db

import (
	"sync/atomic"
	"testing"
)

func TestObservePublishedWriteBytes_SkipsObserverForMaintenanceCommits(t *testing.T) {
	var db DB
	var observed atomic.Int64
	db.SetWriteVolumeObserver(func(delta int64) {
		observed.Add(delta)
	})

	db.observePublishedWriteBytes(4096, false)
	if got := db.PublishedWriteBytes(); got != 4096 {
		t.Fatalf("PublishedWriteBytes after foreground = %d, want 4096", got)
	}
	if got := observed.Load(); got != 4096 {
		t.Fatalf("observer bytes after foreground = %d, want 4096", got)
	}

	// Maintenance rewrites (privateCOWRewrite) still advance PublishedWriteBytes
	// for clean-latch invalidation, but must not notify writeVolumeObserver.
	db.observePublishedWriteBytes(8192, true)
	if got := db.PublishedWriteBytes(); got != 12288 {
		t.Fatalf("PublishedWriteBytes after maintenance = %d, want 12288", got)
	}
	if got := observed.Load(); got != 4096 {
		t.Fatalf("observer bytes after maintenance = %d, want 4096 (unchanged)", got)
	}
}
