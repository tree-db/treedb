package kv

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"
)

func TestPublicVacuumIndexOnlineIfNeededSkipsDensePostWriteIndex(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	opts := OptionsFor(ProfileNoWALFast, t.TempDir())
	opts.BackgroundIndexVacuumInterval = -1
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	val := bytes.Repeat([]byte("q"), 64)
	b := db.NewBatch()
	for i := 0; i < 400; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k-%05d", i)), val); err != nil {
			_ = b.Close()
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := db.SetSync([]byte("k-extra"), val); err != nil {
		t.Fatalf("SetSync extra: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	stats, err := db.VacuumIndexOnlineIfNeeded(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineIfNeeded: %v", err)
	}
	if stats.WorkCompleted || stats.ReplacementPagerPages != 0 || stats.Phase != "below-threshold" {
		t.Fatalf("expected below-threshold skip, got %+v", stats)
	}

	noopStats, err := db.VacuumIndexOnlineIfNeeded(context.Background())
	if err != nil {
		t.Fatalf("repeated VacuumIndexOnlineIfNeeded: %v", err)
	}
	if noopStats.WorkCompleted || noopStats.Phase != "noop" {
		t.Fatalf("expected noop on repeated call, got %+v", noopStats)
	}

	// Unconditional VacuumIndexOnline remains intact on a fresh write.
	if err := db.SetSync([]byte("k-extra-2"), val); err != nil {
		t.Fatalf("SetSync extra-2: %v", err)
	}
	if err := db.VacuumIndexOnline(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnline: %v", err)
	}
	if got := db.VacuumOnlineStats(); !got.WorkCompleted || got.ReplacementPagerPages == 0 {
		t.Fatalf("expected unconditional VacuumIndexOnline to replace index, got %+v", got)
	}
}
