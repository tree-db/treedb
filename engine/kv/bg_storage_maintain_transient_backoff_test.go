package kv

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

func TestBgStorageMaintain_Phase2FirstTransientStaleAuditDoesNotTriggerBackoff(t *testing.T) {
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
	var step atomic.Int32

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 12 << 20}},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 6,
				LeafPackBytes:       8 << 20,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		switch step.Add(1) {
		case 1:
			// Pass 1: single transient ErrCompactStorageAuditStale under active writes.
			w.foregroundWriteBytes.Add(64 << 10)
			return CompactStorageStats{}, ErrCompactStorageAuditStale
		case 2:
			// Pass 2: succeeds immediately on the next tick and reclaims debt.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 12 << 20}},
				After:  []CompactStorageUsage{{Name: "leaf_vlog", Bytes: 4 << 20}},
				LeafGenerationGC: treedbdb.LeafGenerationGCStats{
					GenerationsDeleted: 4,
					FilesDeleted:       4,
					BytesDeleted:       8 << 20,
				},
			}, nil
		default:
			// Passes 3 & 4: persistent ErrCompactStorageAuditStale must still arm backoff on streak >= 2.
			return CompactStorageStats{}, ErrCompactStorageAuditStale
		}
	}
	w.stateMu.Unlock()

	// Pass 1: single transient Phase 2 stale audit must NOT arm 10-minute backoff.
	did1, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || did1 {
		t.Fatalf("pass 1: didWork=%v err=%v want false, nil", did1, err)
	}
	if w.staleAuditStreak.Load() != 1 {
		t.Fatalf("pass 1: staleAuditStreak=%d want 1", w.staleAuditStreak.Load())
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1: first transient ErrCompactStorageAuditStale unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 2: runs immediately 1 second later (NOT blocked by 10m backoff) and succeeds.
	now = now.Add(time.Second)
	did2, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did2 {
		t.Fatalf("pass 2: didWork=%v err=%v want true, nil", did2, err)
	}
	if w.staleAuditStreak.Load() != 0 || w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 2: expected clean reset, got stale=%d noProgress=%d until=%d",
			w.staleAuditStreak.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Passes 3 & 4: repeated ErrCompactStorageAuditStale (streak >= 2) MUST arm backoff and surface lastErr.
	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 3: first transient stale audit armed backoff early: until=%d", w.backoffUntilUnix.Load())
	}
	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if w.staleAuditStreak.Load() != 2 {
		t.Fatalf("pass 4: staleAuditStreak=%d want 2", w.staleAuditStreak.Load())
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 4: repeated stale audit (streak=2) should arm backoff: noProgress=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
	if gotErr, _ := w.lastErr.Load().(string); gotErr == "" {
		t.Fatalf("pass 4: expected lastErr populated on streak=2")
	}
}

func TestBgStorageMaintain_ActiveWriteDilutionWithCoreWorkDoesNotTriggerBackoff(t *testing.T) {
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
	var step atomic.Int32

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 4,
				ValueLogRewriteBytes:    4500 << 10, // minProgress = 450 KiB
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		switch step.Add(1) {
		case 1:
			// Pass 1: real core work done (rewrote records + GC'd 128 KiB < 450 KiB minProgress)
			// while concurrent foreground writes arrived (diluting net debt reduction).
			w.foregroundWriteBytes.Add(256 << 10)
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: (6 << 20) - (128 << 10)}},
				ValueLogRewrite: treedbdb.ValueLogRewriteStats{
					RecordsCopied: 32,
				},
				ValueLogGC: treedbdb.ValueLogGCStats{
					SegmentsDeleted: 1,
					BytesDeleted:    128 << 10,
				},
				RemainingDebt: CompactStorageDebt{
					ValueLogRewriteSegments: 4,
					ValueLogRewriteBytes:    4500 << 10,
				},
			}, nil
		case 2:
			// Pass 2 (quiescent negative control): same sub-threshold work with NO
			// concurrent foreground writes -> MUST arm backoff.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: (6 << 20) - (16 << 10)}},
				ValueLogGC: treedbdb.ValueLogGCStats{
					SegmentsDeleted: 1,
					BytesDeleted:    16 << 10,
				},
				RemainingDebt: CompactStorageDebt{
					ValueLogRewriteSegments: 4,
					ValueLogRewriteBytes:    4500 << 10,
				},
			}, nil
		default:
			// Pass 3 (zero-work active-write negative control): concurrent writes arrive,
			// but compactCore did ZERO work -> MUST still arm backoff.
			w.foregroundWriteBytes.Add(256 << 10)
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
				RemainingDebt: CompactStorageDebt{
					ValueLogRewriteSegments: 4,
					ValueLogRewriteBytes:    4500 << 10,
				},
			}, nil
		}
	}
	w.stateMu.Unlock()

	// Pass 1: active-write dilution with real core work must NOT engage backoff.
	did1, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did1 {
		t.Fatalf("pass 1: didWork=%v err=%v want true, nil", did1, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1: active-write dilution with core work unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 2: quiescent sub-threshold work MUST arm backoff.
	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 2: quiescent sub-threshold work should arm backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 3 (after backoff expires): zero core work even with active writes MUST arm backoff.
	now = now.Add(time.Hour)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 2 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 3: zero-work pass with active writes should keep escalating backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBgStorageMaintain_BackendForegroundWriteDuringCoreCompactionCreditsDilution(t *testing.T) {
	dir := t.TempDir()
	db, err := openBackendWithCachedServices(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("openBackendWithCachedServices: %v", err)
	}
	defer func() { _ = db.Close() }()

	// OpenBackendWithCachedLeafLog callers write directly to db.backend, so only
	// backendObserver (alwaysForeground=false) fires — never cachedObserver.
	w := &db.bgStorageMaintain
	now := time.Unix(1_700_000_000, 0)
	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = byte(i%251) + 1
	}

	var hookFgBefore, hookFgAfter uint64
	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("test-hook", treedbdb.StorageMaintenanceCoordinatorHook{
		HasDirtyState: func() bool { return true },
		PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{
				HasPendingOverlays: true,
				ReclaimableBytes:   128 << 10,
			}, nil
		},
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			hookFgBefore = w.foregroundWriteBytes.Load()
			// Writes issued by a collection maintenance hook must NOT increment
			// foregroundWriteBytes while inHookMaintenance is active.
			if err := db.backend.Set([]byte("hook-key"), payload); err != nil {
				return false, err
			}
			hookFgAfter = w.foregroundWriteBytes.Load()
			return true, nil
		},
	})
	defer unreg()

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.writeKickThresholdBytes = 1024
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 4,
				ValueLogRewriteBytes:    4500 << 10, // minProgress = 450 KiB
			},
		}, nil
	}
	var coreFgBefore, coreFgAfter uint64
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		coreFgBefore = w.foregroundWriteBytes.Load()
		// Real concurrent backend foreground write during Phase 2 compactCore
		// (written directly to db.backend as OpenBackendWithCachedLeafLog callers do).
		if err := db.backend.Set([]byte("fg-key"), payload); err != nil {
			return CompactStorageStats{}, err
		}
		coreFgAfter = w.foregroundWriteBytes.Load()
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 6 << 20}},
			After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: (6 << 20) - (128 << 10)}},
			ValueLogRewrite: treedbdb.ValueLogRewriteStats{
				RecordsCopied: 16,
			},
			ValueLogGC: treedbdb.ValueLogGCStats{
				SegmentsDeleted: 1,
				BytesDeleted:    128 << 10,
			},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 4,
				ValueLogRewriteBytes:    4500 << 10,
			},
		}, nil
	}
	w.stateMu.Unlock()

	didWork, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !didWork {
		t.Fatalf("runOnceMode: didWork=%v err=%v want true, nil", didWork, err)
	}
	if hookFgAfter != hookFgBefore {
		t.Fatalf("collection hook write should NOT advance foregroundWriteBytes: before=%d after=%d", hookFgBefore, hookFgAfter)
	}
	if coreFgAfter <= coreFgBefore {
		t.Fatalf("concurrent backend foreground write during compactCore should advance foregroundWriteBytes: before=%d after=%d", coreFgBefore, coreFgAfter)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("backend foreground write dilution during compactCore unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
	// Ensure no duplicate kick timer was armed while inMaintenance was true.
	w.stateMu.Lock()
	debounceArmed := w.debounceTimer != nil
	w.stateMu.Unlock()
	if debounceArmed {
		t.Fatalf("concurrent backend write during compactCore unexpectedly armed debounce kick timer")
	}
}

func TestBgStorageMaintain_QuiescentBackendValueLogRewriteDoesNotAdvanceFgBytes(t *testing.T) {
	dir := t.TempDir()
	opts := planDebtTestOptions(dir, time.Hour)
	opts.BackgroundIndexVacuumInterval = -1
	db, err := openBackendWithCachedServices(opts)
	if err != nil {
		t.Fatalf("openBackendWithCachedServices: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Seed keys across multiple rotated value-log segments using direct backend
	// pointer writes, then overwrite a majority (keeping a minority live in old
	// segments) so unowned non-COW ValueLogRewriteOnline must copy live records
	// and publish swap commits.
	writeKeys := func(start, end, round int) {
		n := end - start
		keys := make([][]byte, n)
		vals := make([][]byte, n)
		for i := 0; i < n; i++ {
			keys[i] = []byte(fmt.Sprintf("k-%04d", start+i))
			vals[i] = makePlanDebtPayload(start+i, round)
		}
		ptrs, err := db.backend.AppendValueLogValues(vals)
		if err != nil {
			t.Fatalf("AppendValueLogValues: %v", err)
		}
		b := db.backend.NewBatch()
		pb := b.(interface {
			SetPointer([]byte, page.ValuePtr) error
		})
		for i := range keys {
			if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
				_ = b.Close()
				t.Fatalf("SetPointer: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("batch.WriteSync: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("batch.Close: %v", err)
		}
	}
	writeKeys(0, 64, 0)
	// Partially overwrite keys 16..64 across several rounds so older segments
	// remain partially live (~75% stale) and require rewrite swap commits.
	for round := 1; round <= 4; round++ {
		writeKeys(16, 64, round)
	}

	w := &db.bgStorageMaintain
	fgBefore := w.foregroundWriteBytes.Load()
	pubBefore := db.backend.PublishedWriteBytes()

	// Run a real unowned non-COW CompactStorageFull with ZERO concurrent
	// application writes.
	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if stats.ValueLogRewrite.RecordsCopied == 0 {
		t.Fatalf("expected real unowned value-log rewrite commit (records_copied=%d leaf_packs=%d)",
			stats.ValueLogRewrite.RecordsCopied, len(stats.LeafGenerationPacks))
	}
	if pubAfter := db.backend.PublishedWriteBytes(); pubAfter <= pubBefore {
		t.Fatalf("PublishedWriteBytes should still advance on maintenance rewrite: before=%d after=%d", pubBefore, pubAfter)
	}
	if fgAfter := w.foregroundWriteBytes.Load(); fgAfter != fgBefore {
		t.Fatalf("quiescent unowned maintenance rewrite leaked bytes into foregroundWriteBytes: before=%d after=%d (delta=%d)",
			fgBefore, fgAfter, fgAfter-fgBefore)
	}
}

func TestBgStorageMaintain_Phase2RecoverableRootSetStaleUnderActiveWritesDoesNotBackoff(t *testing.T) {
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
	var step atomic.Int32

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 12 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogGCSegments: 4,
				ValueLogGCBytes:    8 << 20,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		switch step.Add(1) {
		case 1, 2:
			// Passes 1 & 2: repeated ErrRecoverableRootSetStale while concurrent
			// foreground writes advance must NOT arm 10-minute backoff.
			w.foregroundWriteBytes.Add(64 << 10)
			return CompactStorageStats{}, fmt.Errorf("settle-fenced-value-log-gc-1: %w", treedbdb.ErrRecoverableRootSetStale)
		case 3:
			// Pass 3: writes stop; next tick runs immediately and succeeds.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 12 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 4 << 20}},
				ValueLogGC: treedbdb.ValueLogGCStats{
					SegmentsDeleted: 4,
					BytesDeleted:    8 << 20,
				},
			}, nil
		default:
			// Passes 4 & 5: repeated quiescent ErrRecoverableRootSetStale
			// (no concurrent foreground writes) MUST arm backoff on streak >= 2.
			return CompactStorageStats{}, fmt.Errorf("prune-empty-value-log-files: %w", treedbdb.ErrRecoverableRootSetStale)
		}
	}
	w.stateMu.Unlock()

	for pass := 1; pass <= 2; pass++ {
		now = now.Add(time.Second)
		if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
			t.Fatalf("pass %d: unexpected error: %v", pass, err)
		}
		if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
			t.Fatalf("pass %d: ErrRecoverableRootSetStale under active writes armed backoff: streak=%d until=%d",
				pass, w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
		}
	}

	// Pass 3: runs immediately 1 second later and reclaims debt cleanly.
	now = now.Add(time.Second)
	did3, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !did3 {
		t.Fatalf("pass 3: didWork=%v err=%v want true, nil", did3, err)
	}
	if w.staleAuditStreak.Load() != 0 || w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 3: expected clean reset, got stale=%d noProgress=%d until=%d",
			w.staleAuditStreak.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 4 (first quiescent transient failure): retries once without backoff.
	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 4: first transient quiescent ErrRecoverableRootSetStale armed backoff early")
	}

	// Pass 5 (second consecutive quiescent failure): MUST arm backoff and populate lastErr.
	now = now.Add(time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 5: %v", err)
	}
	if w.staleAuditStreak.Load() != 2 {
		t.Fatalf("pass 5: staleAuditStreak=%d want 2", w.staleAuditStreak.Load())
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 5: repeated quiescent ErrRecoverableRootSetStale should arm backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
	if gotErr, _ := w.lastErr.Load().(string); gotErr == "" {
		t.Fatalf("pass 5: expected lastErr populated on streak=2")
	}
}

func TestBgStorageMaintain_ConcurrentDebtSupersessionAvoidsBackoff(t *testing.T) {
	quickEligiblePlan := treedbdb.ValueLogRewritePlan{
		SegmentsSelected:   1,
		SelectedBytesTotal: 6 << 20,
		SelectedBytesStale: 4500 << 10,
		SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
			{FileID: 1, BytesTotal: 6 << 20, BytesStale: 4500 << 10, StaleRatio: 0.75},
		},
	}
	fullOnlySmallSegPlan := treedbdb.ValueLogRewritePlan{
		SegmentsSelected:   1,
		SelectedBytesTotal: 24 << 20,
		SelectedBytesStale: 4500 << 10,
		SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
			{FileID: 1, BytesTotal: 24 << 20, BytesStale: 4500 << 10, StaleRatio: 4500.0 / 24576.0},
		},
	}
	tests := []struct {
		name        string
		planDebt    CompactStorageDebt
		planRewrite treedbdb.ValueLogRewritePlan
		beforeBytes int64
		afterDebt   CompactStorageDebt
		advanceFg   bool
		passes      int
		wantBackoff bool
		wantStreak  uint64
	}{
		{
			name: "planned_rewrite_cleared_with_fresh_gc_debt_under_active_writes_single_neutral_retry",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			planRewrite: quickEligiblePlan,
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    5000 << 10,
			},
			advanceFg:   true,
			passes:      1,
			wantBackoff: false,
			wantStreak:  0,
		},
		{
			name: "consecutive_zero_work_supersession_ticks_still_back_off",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			planRewrite: quickEligiblePlan,
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    5000 << 10,
			},
			advanceFg:   true,
			passes:      2,
			wantBackoff: true,
			wantStreak:  1,
		},
		{
			name: "partial_within_category_decrease_under_trickle_writes_still_backs_off",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 2,
				ValueLogRewriteBytes:    4500 << 10,
			},
			planRewrite: treedbdb.ValueLogRewritePlan{
				SegmentsSelected:   2,
				SelectedBytesTotal: 6 << 20,
				SelectedBytesStale: 4500 << 10,
				SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
					{FileID: 1, BytesTotal: 3 << 20, BytesStale: 2250 << 10, StaleRatio: 0.75},
					{FileID: 2, BytesTotal: 3 << 20, BytesStale: 2250 << 10, StaleRatio: 0.75},
				},
			},
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			advanceFg:   true,
			passes:      1,
			wantBackoff: true,
			wantStreak:  1,
		},
		{
			name: "full_only_small_segment_debt_in_quick_mode_still_backs_off",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			planRewrite: fullOnlySmallSegPlan,
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    5000 << 10,
			},
			advanceFg:   true,
			passes:      1,
			wantBackoff: true,
			wantStreak:  1,
		},
		{
			name: "mixed_plan_with_zero_stale_codec_upgrade_and_quick_eligible_stale_segment",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments:      2,
				ValueLogRewriteBytes:         4500 << 10,
				ValueLogCodecUpgradeSegments: 1,
				ValueLogCodecUpgradeBytes:    6 << 20,
			},
			planRewrite: treedbdb.ValueLogRewritePlan{
				SegmentsSelected:     2,
				CodecUpgradeSegments: 1,
				CodecUpgradeBytes:    6 << 20,
				SelectedBytesTotal:   12 << 20,
				SelectedBytesStale:   4500 << 10,
				SelectedSegments: []treedbdb.ValueLogRewritePlanSegment{
					{FileID: 1, BytesTotal: 6 << 20, BytesStale: 4500 << 10, StaleRatio: 0.75},
					{FileID: 2, BytesTotal: 6 << 20, BytesStale: 0, CodecUpgradeEligible: true},
				},
			},
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    5000 << 10,
			},
			advanceFg:   true,
			passes:      1,
			wantBackoff: false,
			wantStreak:  0,
		},
		{
			name: "quiescent_rewrite_cleared_still_backs_off",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			planRewrite: quickEligiblePlan,
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    5000 << 10,
			},
			advanceFg:   false,
			passes:      1,
			wantBackoff: true,
			wantStreak:  1,
		},
		{
			name: "unchanged_rewrite_debt_under_active_writes_still_backs_off",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			planRewrite: quickEligiblePlan,
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
			},
			advanceFg:   true,
			passes:      1,
			wantBackoff: true,
			wantStreak:  1,
		},
		{
			name: "partial_category_clear_under_active_writes_still_backs_off",
			planDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 1,
				ValueLogRewriteBytes:    4500 << 10,
				ValueLogGCSegments:      2,
				ValueLogGCBytes:         5000 << 10,
			},
			planRewrite: quickEligiblePlan,
			beforeBytes: 24 << 20,
			afterDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    9500 << 10,
			},
			advanceFg:   true,
			passes:      1,
			wantBackoff: true,
			wantStreak:  1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := Open(Options{
				Dir:                                 dir,
				BackgroundIndexVacuumInterval:       -1,
				BackgroundStorageCompactionInterval: -1,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			w := &db.bgStorageMaintain
			now := time.Unix(1_700_000_000, 0)
			w.stateMu.Lock()
			w.nowFn = func() time.Time { return now }
			w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
				return CompactStorageStats{
					Before:              []CompactStorageUsage{{Name: "value_vlog", Bytes: tc.beforeBytes}},
					RemainingDebt:       tc.planDebt,
					ValueLogRewritePlan: tc.planRewrite,
				}, nil
			}
			w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
				if tc.advanceFg {
					w.foregroundWriteBytes.Add(256 << 10)
				}
				return CompactStorageStats{
					Before:        []CompactStorageUsage{{Name: "value_vlog", Bytes: tc.beforeBytes}},
					After:         []CompactStorageUsage{{Name: "value_vlog", Bytes: tc.beforeBytes}},
					RemainingDebt: tc.afterDebt,
				}, nil
			}
			w.stateMu.Unlock()

			for pass := 0; pass < tc.passes; pass++ {
				if pass > 0 {
					now = now.Add(time.Second)
				}
				didWork, err := w.runOnceMode(context.Background(), db, true)
				if err != nil || didWork {
					t.Fatalf("pass %d runOnceMode: didWork=%v err=%v want false, nil", pass+1, didWork, err)
				}
			}
			gotBackoff := w.backoffUntilUnix.Load() != 0
			if gotBackoff != tc.wantBackoff || w.noProgressStreakAtomic.Load() != tc.wantStreak {
				t.Fatalf("backoffArmed=%v want %v (noProgress=%d want %d until=%d)",
					gotBackoff, tc.wantBackoff, w.noProgressStreakAtomic.Load(), tc.wantStreak, w.backoffUntilUnix.Load())
			}
		})
	}
}
