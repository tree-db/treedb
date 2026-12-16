package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
)

func TestBackgroundStorageCompaction_SmallDBProportionalMinProgressAvoidsMidConvergenceBackoff(t *testing.T) {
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
	var pass atomic.Int32

	// Simulate a 6 MiB collection DB with 4.5 MiB reclaimable debt (Band 2).
	// Pass 1 reclaims 1.2 MiB (~27% of debt, < 2 MiB fixed ceiling) leaving
	// 3.3 MiB still in Band 2. It MUST count as progress (no 10m backoff) so
	// Pass 2 can run immediately and finish convergence.
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		switch pass.Load() {
		case 0:
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 6 << 20}},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 6,
					LeafPackBytes:       4500 << 10,
				},
			}, nil
		case 1:
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 4800 << 10}},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 4,
					LeafPackBytes:       3300 << 10,
				},
			}, nil
		default:
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 4800 << 10}},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 4,
					LeafPackBytes:       3300 << 10,
				},
			}, nil
		}
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		p := pass.Add(1)
		switch p {
		case 1:
			// Reclaims 1.2 MiB (27% of 4.5 MiB debt), still Band 2.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 6 << 20}},
				After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 4800 << 10}},
				LeafGenerationGC: treedbdb.LeafGenerationGCStats{
					GenerationsDeleted: 2,
					FilesDeleted:       2,
					BytesDeleted:       1200 << 10,
				},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 4,
					LeafPackBytes:       3300 << 10,
				},
			}, nil
		case 2:
			// Pass 2 reclaims another 1.0 MiB (30% of 3.3 MiB debt), still Band 2.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 4800 << 10}},
				After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 3800 << 10}},
				LeafGenerationGC: treedbdb.LeafGenerationGCStats{
					GenerationsDeleted: 2,
					FilesDeleted:       2,
					BytesDeleted:       1000 << 10,
				},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 2,
					LeafPackBytes:       2300 << 10,
				},
			}, nil
		default:
			// Pass 3 makes tiny sub-threshold progress (16 KiB < 64 KiB floor)
			// on static irreducible debt -> MUST engage exponential backoff.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 4800 << 10}},
				After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: (4800 << 10) - (16 << 10)}},
				LeafGenerationGC: treedbdb.LeafGenerationGCStats{
					GenerationsDeleted: 1,
					FilesDeleted:       1,
					BytesDeleted:       16 << 10,
				},
				RemainingDebt: CompactStorageDebt{
					LeafPackGenerations: 4,
					LeafPackBytes:       (3300 << 10) - (16 << 10),
				},
			}, nil
		}
	}
	w.stateMu.Unlock()

	did1, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did1 {
		t.Fatalf("pass 1: didWork=%v err=%v want true, nil", did1, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1 reclaiming 1.2 MiB (27%% of 4.5 MiB debt) falsely engaged backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	now = now.Add(time.Second)
	did2, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did2 {
		t.Fatalf("pass 2: didWork=%v err=%v want true, nil", did2, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 2 reclaiming 1.0 MiB (30%% of 3.3 MiB debt) falsely engaged backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 3: sub-threshold 16 KiB reclaim on 3.3 MiB debt must still trigger backoff.
	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 3 sub-threshold reclaim should engage backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}
