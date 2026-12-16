package kv

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
)

func TestBgStorageMaintain_DeferredLeafPackContentionDoesNotTriggerBackoff(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	now := time.Unix(1_700_000_000, 0)
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "leaf_vlog", Bytes: 12 << 20},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 4,
				LeafPackBytes:       8 << 20,
			},
		}, nil
	}
	var compactCalls atomic.Int32
	w.compactCoreFn = func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		n := compactCalls.Add(1)
		// Simulate concurrent foreground writes arriving during compaction.
		w.foregroundWriteBytes.Add(64 << 10)
		if n == 1 {
			// Pass 1: leaf-generation-pack deferred on publish contention while
			// leaf-generation-gc reclaimed a small dead generation (< 2 MiB minProgress).
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 12 << 20}},
				After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 11 << 20}},
				Phases: []treedbdb.CompactStoragePhaseStats{
					{Name: "leaf-generation-pack-1", Status: CompactStoragePhaseStatusDeferred, Skipped: true, SkipReason: "leaf generation pack: copy basis changed before publish"},
					{Name: "leaf-generation-gc", Status: CompactStoragePhaseStatusSucceeded},
				},
				LeafGenerationGC: treedbdb.LeafGenerationGCStats{
					GenerationsDeleted: 1,
					FilesDeleted:       1,
					BytesDeleted:       1 << 20,
				},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 3,
					LeafPackBytes:       7 << 20,
				},
			}, nil
		}
		// Pass 2: pure deferred contention with 0 reclaimed bytes while foreground
		// writes are still active — must still NOT slam into 10-minute backoff.
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 11 << 20}},
			After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 11 << 20}},
			Phases: []treedbdb.CompactStoragePhaseStats{
				{Name: "leaf-generation-pack-1", Status: CompactStoragePhaseStatusDeferred, Skipped: true, SkipReason: "leaf generation pack: copy basis changed before publish"},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 4,
				LeafPackBytes:       8 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	didWork1, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("pass 1 runOnceMode: %v", err)
	}
	if !didWork1 || w.compactions.Load() != 1 {
		t.Fatalf("pass 1 expected didWork=true compactions=1, got didWork=%v compactions=%d", didWork1, w.compactions.Load())
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1 deferred contention unexpectedly triggered backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 2 runs 1 second later (would be blocked if 10-minute backoff had engaged).
	now = now.Add(time.Second)
	_, err = w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("pass 2 runOnceMode: %v", err)
	}
	if compactCalls.Load() != 2 {
		t.Fatalf("expected pass 2 to execute without backoff suppression, compactCalls=%d", compactCalls.Load())
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 2 active-write deferred contention unexpectedly triggered 10m backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 3: quiescent zero-progress deferred pass (no foreground writes, no
	// reclaimed bytes) MUST still engage exponential backoff so static pinned
	// debt cannot spin.
	w.stateMu.Lock()
	w.compactCoreFn = func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 11 << 20}},
			After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 11 << 20}},
			Phases: []treedbdb.CompactStoragePhaseStats{
				{Name: "leaf-generation-pack-1", Status: CompactStoragePhaseStatusDeferred, Skipped: true},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 4,
				LeafPackBytes:       8 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()
	now = now.Add(time.Second)
	_, err = w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("pass 3 quiescent deferred runOnceMode: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 3 quiescent zero-progress deferred pass should engage backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 4: if compactCore returns a partial-progress error (e.g. earlier phase
	// succeeded before a later phase errored), partial work is still credited.
	w.stateMu.Lock()
	w.noProgressStreak = 0
	w.backoffUntil = time.Time{}
	w.noProgressStreakAtomic.Store(0)
	w.backoffUntilUnix.Store(0)
	w.compactCoreFn = func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{GenerationsDeleted: 1, FilesDeleted: 1, BytesDeleted: 512 << 10},
		}, errors.New("late phase transient failure")
	}
	w.stateMu.Unlock()
	now = now.Add(time.Second)
	didWork4, _ := w.runOnceMode(context.Background(), db, true)
	if !didWork4 || w.compactions.Load() != 2 {
		t.Fatalf("pass 4 expected partial core work to credit compactions=2, got didWork=%v compactions=%d",
			didWork4, w.compactions.Load())
	}
}
