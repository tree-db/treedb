package caching

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

func TestCOWWritePressureMadeProgress(t *testing.T) {
	base := memtable.COWStats{
		TotalBytes:    100,
		RetiredBytes:  80,
		ReservedBytes: 50,
		HistoryBytes:  40,
		Sources:       8,
		Generations:   12,
	}
	baseSealed := rootpublication.LogicalFrontiers{
		S: rootpublication.SealedPrefix{LogicalSequence: 10, CanonicalLSN: 20},
	}

	if cowWritePressureMadeProgress(base, base, 5, 5, baseSealed, baseSealed) {
		t.Fatal("identical state must not report progress")
	}

	cases := []struct {
		name         string
		afterStats   memtable.COWStats
		afterHandoff uint64
		afterSealed  rootpublication.LogicalFrontiers
	}{
		{"handoffs", base, 6, baseSealed},
		{"sealed_seq", base, 5, rootpublication.LogicalFrontiers{S: rootpublication.SealedPrefix{LogicalSequence: 11, CanonicalLSN: 20}}},
		{"sealed_lsn", base, 5, rootpublication.LogicalFrontiers{S: rootpublication.SealedPrefix{LogicalSequence: 10, CanonicalLSN: 21}}},
		{"total_bytes", memtable.COWStats{TotalBytes: 99, RetiredBytes: 80, ReservedBytes: 50, HistoryBytes: 40, Sources: 8, Generations: 12}, 5, baseSealed},
		{"retired_bytes", memtable.COWStats{TotalBytes: 100, RetiredBytes: 79, ReservedBytes: 50, HistoryBytes: 40, Sources: 8, Generations: 12}, 5, baseSealed},
		{"reserved_bytes", memtable.COWStats{TotalBytes: 100, RetiredBytes: 80, ReservedBytes: 49, HistoryBytes: 40, Sources: 8, Generations: 12}, 5, baseSealed},
		{"history_bytes", memtable.COWStats{TotalBytes: 100, RetiredBytes: 80, ReservedBytes: 50, HistoryBytes: 39, Sources: 8, Generations: 12}, 5, baseSealed},
		{"sources", memtable.COWStats{TotalBytes: 100, RetiredBytes: 80, ReservedBytes: 50, HistoryBytes: 40, Sources: 7, Generations: 12}, 5, baseSealed},
		{"generations", memtable.COWStats{TotalBytes: 100, RetiredBytes: 80, ReservedBytes: 50, HistoryBytes: 40, Sources: 8, Generations: 11}, 5, baseSealed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !cowWritePressureMadeProgress(base, tc.afterStats, 5, tc.afterHandoff, baseSealed, tc.afterSealed) {
				t.Fatalf("expected progress for %s", tc.name)
			}
		})
	}

	// With live views pinning capacity, handoff/sealed movement alone without
	// reclaiming bytes or source/generation slots must not report progress.
	pinned := base
	pinned.Views = 1
	if cowWritePressureMadeProgress(base, pinned, 5, 6, baseSealed, rootpublication.LogicalFrontiers{S: rootpublication.SealedPrefix{LogicalSequence: 11, CanonicalLSN: 21}}) {
		t.Fatal("pinned reader with no reclaimed capacity must not report progress")
	}
}

func TestCOWWritePressureRetriesAndSucceedsAfterMultipleCheckpoints(t *testing.T) {
	limits := memtable.DefaultCOWLimits()
	db, _ := cowSourcePressureFixture(t, "cow_btree", 2, limits)

	// Simulate an active semantic cleanup drain alongside transient in-flight
	// pressure so the retry loop stays alive across >= 2 checkpoint joins and
	// succeeds cleanly once pressure clears.
	db.cow.semanticMu.Lock()
	db.cow.semanticRunning = true
	db.cow.semanticMu.Unlock()
	semanticCleared := false
	defer func() {
		if !semanticCleared {
			db.cow.semanticMu.Lock()
			db.cow.semanticRunning = false
			db.cow.semanticMu.Unlock()
		}
	}()

	b := db.NewBatchWithSize(512)
	defer b.Close()
	val := bytes.Repeat([]byte("p"), 1024)
	for i := 0; i < 512; i++ {
		k := []byte{byte('a' + (i / 26)), byte('a' + (i % 26)), 'k'}
		if err := b.Set(k, val); err != nil {
			t.Fatal(err)
		}
	}
	// Remember first key to verify after retry succeeds.
	verifyKey := []byte("aak")

	stats := db.COWMemoryStats()
	if stats.Views != 0 {
		t.Fatalf("expected zero views before pressure test, got %+v", stats)
	}
	// Reserve almost all in-flight budget (leaving room for preflight/guard
	// allocations while still forcing cowGenerationRolloverWithPreflight to
	// report pressure == true for the 512 KiB write) until released after
	// multiple checkpoint joins.
	const headroom = 256 << 10
	if limits.MaxInFlightBytes <= stats.ReservedBytes+headroom {
		t.Fatalf("unexpectedly small in-flight headroom: limits=%+v stats=%+v", limits, stats)
	}
	lease, err := db.cow.budget.AcquireExternal(limits.MaxInFlightBytes - stats.ReservedBytes - headroom)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}
	released := false
	defer func() {
		if !released {
			lease.Close()
		}
	}()

	startRuns := db.checkpointRuns.Load()
	done := make(chan error, 1)
	go func() { done <- b.Write() }()

	// Wait until at least two checkpoint joins have completed while pressure is active.
	deadline := time.Now().Add(5 * time.Second)
	for db.checkpointRuns.Load() < startRuns+2 {
		select {
		case err := <-done:
			t.Fatalf("write exited prematurely after %d checkpoint(s): %v", db.checkpointRuns.Load()-startRuns, err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 checkpoint joins; got %d", db.checkpointRuns.Load()-startRuns)
		}
		time.Sleep(time.Millisecond)
	}

	lease.Close()
	released = true
	db.cow.semanticMu.Lock()
	db.cow.semanticRunning = false
	db.cow.semanticMu.Unlock()
	semanticCleared = true

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write failed after transient pressure cleared: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("write stalled after transient pressure cleared")
	}

	got, err := db.Get(verifyKey)
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("post-retry Get(%q) = %q, %v", verifyKey, got, err)
	}
	if runs := db.checkpointRuns.Load() - startRuns; runs < 2 {
		t.Fatalf("expected >= 2 checkpoint joins, got %d", runs)
	}
}

func TestCOWWritePressurePinnedReaderFailsFast(t *testing.T) {
	limits := memtable.DefaultCOWLimits()
	limits.MaxSources = 4
	limits.MaxGenerations = 8
	db, _ := cowSourcePressureFixture(t, "cow_btree", 2, limits)
	keys := cowSourcePressureKeys(t, db)
	value := bytes.Repeat([]byte("v"), 128)
	for round := 0; round < limits.MaxSources/len(keys); round++ {
		fill := db.NewBatchWithSize(len(keys))
		for _, key := range keys {
			if err := fill.Set(key, value); err != nil {
				t.Fatal(err)
			}
		}
		if err := fill.Write(); err != nil {
			t.Fatalf("fill round %d: %v", round, err)
		}
		_ = fill.Close()
		if err := db.rolloverCOWForFlush(); err != nil {
			t.Fatal(err)
		}
	}

	// Pin a live reader over the full frozen source frontier so Checkpoint()
	// cannot reclaim capacity and stats.Views > 0.
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer func() {
		if err := it.Close(); err != nil {
			t.Error(err)
		}
	}()

	stats := db.COWMemoryStats()
	if stats.Views == 0 || stats.Sources != limits.MaxSources {
		t.Fatalf("expected pinned full source frontier, got %+v (maxSources=%d)", stats, limits.MaxSources)
	}

	b := db.NewBatchWithSize(1)
	defer b.Close()
	if err := b.Set(keys[0], bytes.Repeat([]byte("x"), 256)); err != nil {
		t.Fatal(err)
	}

	startRuns := db.checkpointRuns.Load()
	err = b.Write()
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("pinned-reader write err=%v want ErrCOWCapacity", err)
	}
	if runs := db.checkpointRuns.Load() - startRuns; runs != 1 {
		t.Fatalf("pinned-reader write ran %d checkpoints, want 1 (fail fast)", runs)
	}
}
