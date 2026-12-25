package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
)

func TestAssessBgStorageDebt_MultiGiBScaling(t *testing.T) {
	const (
		mib      = int64(1 << 20)
		gib      = int64(1 << 30)
		db176GiB = (176 * gib) / 10 // 17.6 GiB
	)

	makePlan := func(totalBytes, reclaimableBytes int64) CompactStorageStats {
		var usages []CompactStorageUsage
		if totalBytes > 0 {
			usages = []CompactStorageUsage{{Name: "value_vlog", Bytes: totalBytes}}
		}
		var debt CompactStorageDebt
		if reclaimableBytes > 0 {
			debt = CompactStorageDebt{
				ValueLogRewriteSegments: 2,
				ValueLogRewriteBytes:    reclaimableBytes,
			}
		}
		return CompactStorageStats{
			Before:        usages,
			RemainingDebt: debt,
		}
	}

	reclaimableForRatio := func(total int64, ratio float64) int64 {
		return total - int64(float64(total)/ratio)
	}

	t.Run("17.6GiB_1.02x_stays_band_0", func(t *testing.T) {
		// 1.02x bloat on 17.6 GiB => ~353 MiB reclaimable (< 17.6 GiB / 32 ~= 563 MiB).
		reclaimable := reclaimableForRatio(db176GiB, 1.02)
		got := assessBgStorageDebt(makePlan(db176GiB, reclaimable), treedbdb.CollectionMaintenancePlan{})
		if got.band != bgStorageBandConverged {
			t.Fatalf("17.6 GiB @ 1.02x: band=%d want Band 0 (reclaimable=%d ratio=%.4f)", got.band, reclaimable, got.bloatRatio)
		}
	})

	t.Run("17.6GiB_1.05x_triggers_band_1", func(t *testing.T) {
		// 1.05x bloat on 17.6 GiB => ~858 MiB reclaimable (>= 563 MiB, < 1.1 GiB).
		reclaimable := reclaimableForRatio(db176GiB, 1.05)
		got := assessBgStorageDebt(makePlan(db176GiB, reclaimable), treedbdb.CollectionMaintenancePlan{})
		if got.band != bgStorageBandModerate {
			t.Fatalf("17.6 GiB @ 1.05x: band=%d want Band 1 (reclaimable=%d ratio=%.4f)", got.band, reclaimable, got.bloatRatio)
		}
	})

	t.Run("17.6GiB_1.09x_triggers_actionable_band_2", func(t *testing.T) {
		// 1.09x bloat on 17.6 GiB => ~1.45 GiB reclaimable (>= 1.1 GiB and >= 1.08x).
		reclaimable := reclaimableForRatio(db176GiB, 1.09)
		got := assessBgStorageDebt(makePlan(db176GiB, reclaimable), treedbdb.CollectionMaintenancePlan{})
		if got.band != bgStorageBandBloated {
			t.Fatalf("17.6 GiB @ 1.09x: band=%d want Band 2 (reclaimable=%d ratio=%.4f)", got.band, reclaimable, got.bloatRatio)
		}
	})

	t.Run("1GiB_1.09x_triggers_band_1_by_ratio", func(t *testing.T) {
		// 1 GiB @ 1.09x => ~84 MiB reclaimable (< 128 MiB Band 2 floor, >= 1.08x Band 1 ratio).
		reclaimable := reclaimableForRatio(gib, 1.09)
		got := assessBgStorageDebt(makePlan(gib, reclaimable), treedbdb.CollectionMaintenancePlan{})
		if got.band != bgStorageBandModerate {
			t.Fatalf("1 GiB @ 1.09x: band=%d want Band 1 (reclaimable=%d ratio=%.4f)", got.band, reclaimable, got.bloatRatio)
		}
	})

	t.Run("small_db_preserves_16MiB_and_128MiB_floors", func(t *testing.T) {
		const total = 512 * mib
		if got := assessBgStorageDebt(makePlan(total, defaultBgCompactBand1MinBytes-1), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandConverged {
			t.Fatalf("512 MiB with 16MiB-1 debt: band=%d want Band 0", got.band)
		}
		if got := assessBgStorageDebt(makePlan(total, defaultBgCompactBand1MinBytes), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandModerate {
			t.Fatalf("512 MiB with 16MiB debt: band=%d want Band 1", got.band)
		}
		if got := assessBgStorageDebt(makePlan(2*gib, defaultBgCompactBand2MinBytes-1), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandModerate {
			t.Fatalf("2 GiB with 128MiB-1 debt: band=%d want Band 1", got.band)
		}
		if got := assessBgStorageDebt(makePlan(2*gib, defaultBgCompactBand2MinBytes), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandBloated {
			t.Fatalf("2 GiB with 128MiB debt: band=%d want Band 2", got.band)
		}
	})

	t.Run("zero_total_preserves_exact_floors", func(t *testing.T) {
		if got := assessBgStorageDebt(makePlan(0, defaultBgCompactBand1MinBytes-1), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandConverged {
			t.Fatalf("total=0 with 16MiB-1 debt: band=%d want Band 0", got.band)
		}
		if got := assessBgStorageDebt(makePlan(0, defaultBgCompactBand1MinBytes), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandModerate {
			t.Fatalf("total=0 with 16MiB debt: band=%d want Band 1", got.band)
		}
		if got := assessBgStorageDebt(makePlan(0, defaultBgCompactBand2MinBytes), treedbdb.CollectionMaintenancePlan{}); got.band != bgStorageBandBloated {
			t.Fatalf("total=0 with 128MiB debt: band=%d want Band 2", got.band)
		}
	})

	t.Run("incomplete_scan_on_multigib_uses_scaled_floors", func(t *testing.T) {
		corePlan := CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: db176GiB}},
		}
		// 300 MiB hook reclaimable on a 17.6 GiB DB is below db176GiB/32 (~563 MiB).
		gotLow := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
			ReclaimableBytes: 300 * mib,
			IncompleteScan:   true,
		})
		if gotLow.band != bgStorageBandConverged || gotLow.collectionActionable {
			t.Fatalf("incomplete scan 300MiB on 17.6GiB: band=%d collectionActionable=%v want Band 0, false", gotLow.band, gotLow.collectionActionable)
		}
		// 600 MiB hook reclaimable crosses db176GiB/32 (~563 MiB) -> Band 1 + collectionActionable.
		gotMid := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
			ReclaimableBytes: 600 * mib,
			IncompleteScan:   true,
		})
		if gotMid.band != bgStorageBandModerate || !gotMid.collectionActionable {
			t.Fatalf("incomplete scan 600MiB on 17.6GiB: band=%d collectionActionable=%v want Band 1, true", gotMid.band, gotMid.collectionActionable)
		}
	})
}

func TestBgStorageMaintain_ScaledWriteKickAndBackoffResetThresholds(t *testing.T) {
	const (
		mib      = int64(1 << 20)
		gib      = int64(1 << 30)
		db176GiB = (176 * gib) / 10
	)

	var w bgStorageMaintainWorker
	cases := []struct {
		total       int64
		wantKick    uint64
		wantBackoff uint64
	}{
		{total: 0, wantKick: defaultBgCompactWriteKickBytes, wantBackoff: defaultBgCompactBackoffResetWriteBytes},
		{total: 512 * mib, wantKick: defaultBgCompactWriteKickBytes, wantBackoff: defaultBgCompactBackoffResetWriteBytes},
		{total: 2 * gib, wantKick: defaultBgCompactWriteKickBytes, wantBackoff: defaultBgCompactBackoffResetWriteBytes},
		{total: 8 * gib, wantKick: 128 << 20, wantBackoff: 256 << 20},
		{total: db176GiB, wantKick: defaultBgCompactWriteKickMaxBytes, wantBackoff: defaultBgCompactBackoffResetMaxWriteBytes},
		{total: 64 * gib, wantKick: defaultBgCompactWriteKickMaxBytes, wantBackoff: defaultBgCompactBackoffResetMaxWriteBytes},
	}
	for _, tc := range cases {
		w.lastTotalBytes.Store(tc.total)
		if got := w.effectiveWriteKickBytes(); got != tc.wantKick {
			t.Fatalf("total=%d: effectiveWriteKickBytes=%d want %d", tc.total, got, tc.wantKick)
		}
		if got := w.effectiveBackoffResetWriteBytes(); got != tc.wantBackoff {
			t.Fatalf("total=%d: effectiveBackoffResetWriteBytes=%d want %d", tc.total, got, tc.wantBackoff)
		}
	}

	// End-to-end worker check: after assessing a 17.6 GiB DB, backoff reset
	// requires 512 MiB of foreground writes instead of 64 MiB, and write-kick
	// requires 256 MiB instead of 32 MiB.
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

	mw := &db.bgStorageMaintain
	now := time.Unix(1_700_000_000, 0)
	mw.stateMu.Lock()
	mw.nowFn = func() time.Time { return now }
	mw.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: db176GiB}},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 2,
				ValueLogRewriteBytes:    200 * mib, // ~1.01x -> Band 0
			},
		}, nil
	}
	mw.stateMu.Unlock()

	if _, err := mw.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("runOnceMode: %v", err)
	}
	if got := mw.lastTotalBytes.Load(); got != db176GiB {
		t.Fatalf("lastTotalBytes=%d want %d", got, db176GiB)
	}

	// Arm backoff manually and verify 64 MiB does NOT reset it on a 17.6 GiB DB,
	// whereas 512 MiB DOES reset it.
	mw.stateMu.Lock()
	mw.noProgressStreak = 1
	mw.backoffUntil = now.Add(defaultBgCompactBackoffBase)
	mw.backoffStartFgBytes = mw.foregroundWriteBytes.Load()
	mw.lastWriteKickFgBytes = mw.backoffStartFgBytes
	mw.stateMu.Unlock()
	mw.noProgressStreakAtomic.Store(1)
	mw.backoffUntilUnix.Store(now.Add(defaultBgCompactBackoffBase).Unix())

	mw.noteWriteActivity(defaultBgCompactBackoffResetWriteBytes, true, db.backend)
	if mw.noProgressStreakAtomic.Load() != 1 || mw.backoffUntilUnix.Load() == 0 {
		t.Fatalf("64 MiB write on 17.6 GiB DB unexpectedly cleared backoff: streak=%d until=%d",
			mw.noProgressStreakAtomic.Load(), mw.backoffUntilUnix.Load())
	}

	// Remaining 448 MiB brings cumulative writes to 512 MiB -> clears backoff.
	mw.noteWriteActivity(defaultBgCompactBackoffResetMaxWriteBytes-defaultBgCompactBackoffResetWriteBytes, true, db.backend)
	if mw.noProgressStreakAtomic.Load() != 0 || mw.backoffUntilUnix.Load() != 0 {
		t.Fatalf("512 MiB write on 17.6 GiB DB failed to clear backoff: streak=%d until=%d",
			mw.noProgressStreakAtomic.Load(), mw.backoffUntilUnix.Load())
	}

	// Verify noteWriteActivity write-kick arming uses scaled effectiveWriteKickBytes()
	// (256 MiB on 17.6 GiB DB vs 32 MiB on small DB) and respects explicit
	// writeKickThresholdBytes override precedence.
	resetKickState := func(totalBytes int64, explicitThresh uint64) {
		mw.lastTotalBytes.Store(totalBytes)
		mw.stateMu.Lock()
		if mw.debounceTimer != nil {
			mw.debounceTimer.Stop()
			mw.debounceTimer = nil
		}
		mw.debounceFirstArmedAt = time.Time{}
		mw.writeKickThresholdBytes = explicitThresh
		mw.writeQuietWindow = time.Hour
		mw.writeKickMaxWait = time.Hour
		mw.lastWriteKickFgBytes = mw.foregroundWriteBytes.Load()
		mw.stateMu.Unlock()
	}
	isDebounceArmed := func() bool {
		mw.stateMu.Lock()
		defer mw.stateMu.Unlock()
		return mw.debounceTimer != nil
	}

	// 17.6 GiB DB: 32 MiB and 256 MiB - 1 do NOT arm debounceTimer; reaching 256 MiB DOES.
	resetKickState(db176GiB, 0)
	mw.noteWriteActivity(defaultBgCompactWriteKickBytes, true, db.backend)
	if isDebounceArmed() {
		t.Fatalf("32 MiB write on 17.6 GiB DB unexpectedly armed write-kick debounce timer")
	}
	mw.noteWriteActivity(defaultBgCompactWriteKickMaxBytes-defaultBgCompactWriteKickBytes-1, true, db.backend)
	if isDebounceArmed() {
		t.Fatalf("256 MiB - 1 write on 17.6 GiB DB unexpectedly armed write-kick debounce timer")
	}
	mw.noteWriteActivity(1, true, db.backend)
	if !isDebounceArmed() {
		t.Fatalf("256 MiB write on 17.6 GiB DB failed to arm write-kick debounce timer")
	}

	// Small 512 MiB DB: 32 MiB - 1 does NOT arm; 32 MiB DOES arm.
	resetKickState(512*mib, 0)
	mw.noteWriteActivity(defaultBgCompactWriteKickBytes-1, true, db.backend)
	if isDebounceArmed() {
		t.Fatalf("32 MiB - 1 write on 512 MiB DB unexpectedly armed write-kick debounce timer")
	}
	mw.noteWriteActivity(1, true, db.backend)
	if !isDebounceArmed() {
		t.Fatalf("32 MiB write on 512 MiB DB failed to arm write-kick debounce timer")
	}

	// Explicit writeKickThresholdBytes override takes precedence over scaled lastTotalBytes.
	resetKickState(db176GiB, 1<<20)
	mw.noteWriteActivity((1<<20)-1, true, db.backend)
	if isDebounceArmed() {
		t.Fatalf("1 MiB - 1 write with explicit 1 MiB override unexpectedly armed debounce timer")
	}
	mw.noteWriteActivity(1, true, db.backend)
	if !isDebounceArmed() {
		t.Fatalf("1 MiB write with explicit 1 MiB override on 17.6 GiB DB failed to arm debounce timer")
	}
	resetKickState(db176GiB, 0)
}

func TestBgStorageMaintain_StuckRewriteAbortDoesNotCreditActiveWriteDilution(t *testing.T) {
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
	var nowUnix atomic.Int64
	nowUnix.Store(1_700_000_000)

	w.stateMu.Lock()
	w.nowFn = func() time.Time { return time.Unix(nowUnix.Load(), 0) }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 200 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 4,
				ValueLogRewriteBytes:    40 << 20, // Band 1/2 actionable
			},
		}, nil
	}
	step := 0
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		step++
		// Concurrent foreground write arrives during the pass.
		w.foregroundWriteBytes.Add(256 << 10)
		if step == 1 {
			// Pass 1: rewrite aborted for segment-count reduction with 0 copied
			// records and unchanged rewrite segment count, while an unrelated
			// tiny ValueLogGC (< minProgress) made coreDidWork=true.
			// Must NOT credit activeWriteDilution; must arm backoff.
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 200 << 20}},
				After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: (200 << 20) - (16 << 10)}},
				ValueLogGC: treedbdb.ValueLogGCStats{
					SegmentsDeleted: 1,
					BytesDeleted:    16 << 10,
				},
				ValueLogRewrite: treedbdb.ValueLogRewriteStats{
					RecordsCopied:                0,
					SegmentCountReductionAborted: true,
				},
				RemainingDebt: CompactStorageDebt{
					ValueLogRewriteSegments: 4,
					ValueLogRewriteBytes:    40 << 20,
				},
			}, nil
		}
		// Pass 2 (positive control): rewrite still aborted, but another phase
		// actually reclaimed >= minProgress (8 MiB >= 4 MiB) -> counts as real
		// progress and clears backoff.
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 200 << 20}},
			After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 192 << 20}},
			ValueLogGC: treedbdb.ValueLogGCStats{
				SegmentsDeleted: 2,
				BytesDeleted:    8 << 20,
			},
			ValueLogRewrite: treedbdb.ValueLogRewriteStats{
				RecordsCopied:                0,
				SegmentCountReductionAborted: true,
			},
			RemainingDebt: CompactStorageDebt{
				ValueLogRewriteSegments: 4,
				ValueLogRewriteBytes:    32 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("pass 1: stuck rewrite abort with tiny unrelated GC + concurrent write should arm backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	nowUnix.Add(int64(time.Hour / time.Second))
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 2: substantial >=minProgress reclaim in another debt class should clear backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}
