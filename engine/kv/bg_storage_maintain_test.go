package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
)

func TestBackgroundStorageCompactionDefaultOnAndOptOut(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                           dir,
		BackgroundIndexVacuumInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open default: %v", err)
	}
	if !db.bgStorageMaintain.Enabled() {
		_ = db.Close()
		t.Fatal("expected background storage compaction enabled by default for writable DB")
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.enabled"] != "true" {
		_ = db.Close()
		t.Fatalf("expected treedb.bg_storage_compact.enabled=true, got %q", stats["treedb.bg_storage_compact.enabled"])
	}
	if backendStats := db.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "true" {
		_ = db.Close()
		t.Fatalf("expected backend treedb.bg_storage_compact.enabled=true, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close default: %v", err)
	}

	// Opt-out via negative interval.
	dbOff, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open opt-out: %v", err)
	}
	defer func() { _ = dbOff.Close() }()
	if dbOff.bgStorageMaintain.Enabled() {
		t.Fatal("expected background storage compaction disabled when interval < 0")
	}
	if backendStats := dbOff.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "false" {
		t.Fatalf("expected opt-out backend treedb.bg_storage_compact.enabled=false, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}

	// ReadOnly automatically disables background storage compaction.
	dbRO, err := Open(Options{
		Dir:      dir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Open ReadOnly: %v", err)
	}
	defer func() { _ = dbRO.Close() }()
	if dbRO.bgStorageMaintain.Enabled() {
		t.Fatal("expected background storage compaction disabled for ReadOnly DB")
	}
	if backendStats := dbRO.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "false" {
		t.Fatalf("expected ReadOnly backend treedb.bg_storage_compact.enabled=false, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}

	// ProfileBenchUnsafe disables background storage compaction by default.
	benchOpts := OptionsForBenchmark(ProfileBenchUnsafe, t.TempDir())
	if benchOpts.BackgroundStorageCompactionInterval >= 0 {
		t.Fatalf("expected ProfileBenchUnsafe to set BackgroundStorageCompactionInterval < 0, got %v", benchOpts.BackgroundStorageCompactionInterval)
	}
}

func TestBackgroundStorageCompactionHookAndIdempotentCleanNoOp(t *testing.T) {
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

	// Settle any initial platform-dependent slack (e.g. Windows chunk_slack)
	// before asserting that an immediately following pass is an idempotent no-op.
	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce settle: %v", err)
	}
	compacted, err := db.RunBackgroundStorageCompactionOnce(context.Background())
	if err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce clean: %v", err)
	}
	if compacted {
		t.Fatal("expected clean DB to skip compaction")
	}

	// Register a higher-layer hook (mirroring CollectionManager) and verify
	// KickBackgroundStorageCompaction invokes it asynchronously.
	var hookCalls atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceHook("test-hook", func(ctx context.Context) (bool, error) {
		hookCalls.Add(1)
		return true, nil
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hookCalls.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hookCalls.Load() == 0 {
		t.Fatal("expected KickBackgroundStorageCompaction to invoke registered storage maintenance hook")
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.compactions"] == "0" {
		t.Fatalf("expected compactions > 0 after hook acted, got %+v", stats)
	}

	// Unregistering stops future invocations.
	unreg()
	before := hookCalls.Load()
	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce after unreg: %v", err)
	}
	if hookCalls.Load() != before {
		t.Fatalf("expected unregistered hook not to run again (before=%d after=%d)", before, hookCalls.Load())
	}
}

func TestBackgroundStorageCompactionCloseCancelsInFlightHook(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	started := make(chan struct{})
	canceled := make(chan struct{})
	unreg := db.backend.RegisterStorageMaintenanceHook("blocking-hook", func(ctx context.Context) (bool, error) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		select {
		case <-canceled:
		default:
			close(canceled)
		}
		return false, ctx.Err()
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking hook did not start in time")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- db.Close()
	}()

	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not cancel in-flight background storage compaction hook")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung waiting on background storage compaction worker")
	}
}

func TestBackgroundStorageCompactionReclaimsCoreStorageDebt(t *testing.T) {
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

	// Create value-log churn across multiple checkpoints so CompactStoragePlan reports debt.
	val := bytes.Repeat([]byte("a"), 16*1024)
	for round := 0; round < 3; round++ {
		for i := 0; i < 40; i++ {
			k := []byte(fmt.Sprintf("k-%03d", i))
			if err := db.Set(k, val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint %d: %v", round, err)
		}
	}
	for i := 0; i < 38; i++ {
		if err := db.Delete([]byte(fmt.Sprintf("k-%03d", i))); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delete: %v", err)
	}

	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce: %v", err)
	}
	// Verify surviving keys remain intact after background compaction.
	for i := 38; i < 40; i++ {
		got, err := db.Get([]byte(fmt.Sprintf("k-%03d", i)))
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("Get surviving key k-%03d: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestCompactStorageDidWork(t *testing.T) {
	if compactStorageDidWork(CompactStorageStats{}) {
		t.Fatal("empty CompactStorageStats must not report work")
	}
	if compactStorageDidWork(CompactStorageStats{
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-rewrite", Status: CompactStoragePhaseStatusNotRequired},
			{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported},
		},
	}) {
		t.Fatal("unsupported/not-required phases must not report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-gc", Status: CompactStoragePhaseStatusSucceeded},
		},
	}) {
		t.Fatal("succeeded phase must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{ZeroByteValueLogFilesDeleted: 1}) {
		t.Fatal("deleted zero-byte value-log files must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		ValueLogGC: treedbdb.ValueLogGCStats{SegmentsDeleted: 1},
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-gc"},
			{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported},
		},
	}) {
		t.Fatal("value-log GC deleting segments must report compaction work even when index vacuum is unsupported")
	}
	if !compactStorageDidWork(CompactStorageStats{
		ValueLogRewrite: treedbdb.ValueLogRewriteStats{RecordsCopied: 4},
	}) {
		t.Fatal("value-log rewrite copying records must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		LeafGenerationGC: treedbdb.LeafGenerationGCStats{FilesDeleted: 1},
	}) {
		t.Fatal("leaf-generation GC deleting files must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		SystemMetadataGC: treedbdb.SystemMetadataGCStats{OpsCommitted: 1},
	}) {
		t.Fatal("system-metadata GC committing ops must report compaction work")
	}
	if compactStorageDidWork(CompactStorageStats{
		LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
			{Ran: false, SkipReason: "below_threshold"},
		},
	}) {
		t.Fatal("skipped leaf-generation pack must not report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
			{Ran: true},
		},
	}) {
		t.Fatal("executed leaf-generation pack must report compaction work")
	}
}

func makeMockStoragePlan(totalBytes, reclaimableBytes int64) CompactStorageStats {
	return CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "index", Bytes: totalBytes / 3},
			{Name: "leaf_vlog", Bytes: totalBytes / 3},
			{Name: "value_vlog", Bytes: totalBytes - 2*(totalBytes/3)},
		},
		RemainingDebt: CompactStorageDebt{
			LeafGCGenerations: 1,
			LeafGCBytes:       reclaimableBytes,
		},
	}
}

func TestBackgroundStorageCompaction_ZeroWorkFixedPointAcross53IdleTicks(t *testing.T) {
	// Also verify edge cases of assessBgStorageDebt (empty DB and D >= P).
	emptyAssess := assessBgStorageDebt(CompactStorageStats{}, treedbdb.CollectionMaintenancePlan{})
	if emptyAssess.band != bgStorageBandConverged || emptyAssess.bloatRatio != 1.0 {
		t.Fatalf("empty DB assessment: got band=%d ratio=%v, want band=0 ratio=1.0", emptyAssess.band, emptyAssess.bloatRatio)
	}
	overAssess := assessBgStorageDebt(makeMockStoragePlan(10<<20, 12<<20), treedbdb.CollectionMaintenancePlan{})
	if overAssess.band != bgStorageBandBloated || overAssess.bloatRatio < defaultBgCompactBand2Ratio {
		t.Fatalf("D >= P assessment: got band=%d ratio=%v, want band=2", overAssess.band, overAssess.bloatRatio)
	}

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

	now := time.Unix(1_700_000_000, 0)
	var planCalls atomic.Int32
	var compactCalls atomic.Int32

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		// 100 MiB total, 1 MiB reclaimable (~1.01x, < 16 MiB) => Band 0 Converged.
		return makeMockStoragePlan(100<<20, 1<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		return CompactStorageStats{}, nil
	}

	for tick := 0; tick < 53; tick++ {
		now = now.Add(10 * time.Minute)
		compacted, err := w.runOnceMode(context.Background(), db, true)
		if err != nil {
			t.Fatalf("tick %d: %v", tick, err)
		}
		if compacted {
			t.Fatalf("tick %d: converged DB must not report compaction", tick)
		}
	}

	if got := planCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 plan call across 53 idle ticks (0-I/O dirty gate), got %d", got)
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected 0 compact calls across 53 idle ticks, got %d", got)
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.compactions"] != "0" {
		t.Fatalf("expected compactions=0, got %q", stats["treedb.bg_storage_compact.compactions"])
	}
	if stats["treedb.bg_storage_compact.band"] != "0" {
		t.Fatalf("expected band=0, got %q", stats["treedb.bg_storage_compact.band"])
	}
}

func TestBackgroundStorageCompaction_Band1QuickVsBand2Full(t *testing.T) {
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

	now := time.Unix(1_700_000_000, 0)
	var currentPlan CompactStorageStats
	var lastMode CompactStorageMode

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return currentPlan, nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		lastMode = opts.Mode
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       currentPlan.RemainingDebt.LeafGCBytes,
			},
		}, nil
	}

	// Band 1 (Moderate): 100 MiB total, 12 MiB reclaimable (1.136x) -> Quick.
	currentPlan = makeMockStoragePlan(100<<20, 12<<20)
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 1 pass: compacted=%v err=%v", compacted, err)
	}
	if lastMode != CompactStorageQuick {
		t.Fatalf("Band 1 mode: got %q, want %q", lastMode, CompactStorageQuick)
	}
	if got := db.Stats()["treedb.bg_storage_compact.band"]; got != "1" {
		t.Fatalf("expected band=1, got %q", got)
	}

	// Band 2 (Bloated by ratio): 817 MiB total, 223 MiB reclaimable (1.375x) -> Full.
	now = now.Add(10 * time.Minute)
	currentPlan = makeMockStoragePlan(817<<20, 223<<20)
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 2 ratio pass: compacted=%v err=%v", compacted, err)
	}
	if lastMode != CompactStorageFull {
		t.Fatalf("Band 2 ratio mode: got %q, want %q", lastMode, CompactStorageFull)
	}
	if got := db.Stats()["treedb.bg_storage_compact.band"]; got != "2" {
		t.Fatalf("expected band=2, got %q", got)
	}

	// Band 2 (Bloated by absolute bytes): 2000 MiB total, 130 MiB reclaimable (1.069x, >= 128 MiB) -> Full.
	now = now.Add(10 * time.Minute)
	currentPlan = makeMockStoragePlan(2000<<20, 130<<20)
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 2 bytes pass: compacted=%v err=%v", compacted, err)
	}
	if lastMode != CompactStorageFull {
		t.Fatalf("Band 2 bytes mode: got %q, want %q", lastMode, CompactStorageFull)
	}
}

func TestBackgroundStorageCompaction_ContinuousWriteBacklogMaxDeferralBypass(t *testing.T) {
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

	now := time.Unix(1_700_000_000, 0)
	var currentPlan CompactStorageStats
	var compactCalls atomic.Int32
	var lastMode CompactStorageMode

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.maxBacklogDeferrals = 3
	w.maxBacklogDeferAge = 2 * time.Minute
	w.queueBacklogFn = func(_ *DB) int64 { return 64 << 10 } // continuous backlog > 0
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return currentPlan, nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		lastMode = opts.Mode
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       currentPlan.RemainingDebt.LeafGCBytes,
			},
		}, nil
	}

	// Band 1 (Moderate): must defer politely even past deferral ceiling.
	currentPlan = makeMockStoragePlan(100<<20, 12<<20)
	for i := 0; i < 5; i++ {
		now = now.Add(time.Minute)
		compacted, err := w.runOnceMode(context.Background(), db, true)
		if err != nil || compacted {
			t.Fatalf("Band 1 under backlog tick %d: compacted=%v err=%v", i, compacted, err)
		}
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected Band 1 to stay polite under continuous backlog, got %d compactions", got)
	}

	// Reset deferral state and switch to Band 2 (Bloated): first 3 ticks defer,
	// 4th tick bypasses backlog deferral and runs CompactStorageFull.
	w.stateMu.Lock()
	w.backlogDeferCount = 0
	w.backlogDeferSince = time.Time{}
	w.stateMu.Unlock()

	currentPlan = makeMockStoragePlan(817<<20, 223<<20)
	for i := 0; i < 3; i++ {
		now = now.Add(10 * time.Second)
		compacted, err := w.runOnceMode(context.Background(), db, true)
		if err != nil || compacted {
			t.Fatalf("Band 2 initial deferral %d: compacted=%v err=%v", i, compacted, err)
		}
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected Band 2 to defer before ceiling, got %d compactions", got)
	}

	now = now.Add(10 * time.Second)
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 2 forced admission: compacted=%v err=%v", compacted, err)
	}
	if got := compactCalls.Load(); got != 1 || lastMode != CompactStorageFull {
		t.Fatalf("expected 1 CompactStorageFull forced pass, got calls=%d mode=%q", got, lastMode)
	}
}

func TestBackgroundStorageCompaction_DebouncedWriteVolumeKick(t *testing.T) {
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

	kicked := make(chan struct{}, 1)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 40 * time.Millisecond
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		select {
		case kicked <- struct{}{}:
		default:
		}
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.stateMu.Unlock()

	// Write a burst exceeding 1024 bytes and checkpoint so published write bytes advance.
	val := bytes.Repeat([]byte("w"), 4096)
	for i := 0; i < 8; i++ {
		if err := db.Set([]byte(fmt.Sprintf("kick-%02d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	select {
	case <-kicked:
	case <-time.After(3 * time.Second):
		t.Fatal("expected debounced write-volume kick to trigger after quiet window")
	}
}

func TestBackgroundStorageCompaction_IrreducibleDebtExponentialBackoff(t *testing.T) {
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

	now := time.Unix(1_700_000_000, 0)
	var planCalls atomic.Int32
	var compactCalls atomic.Int32
	reclaimSucceeds := false

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return makeMockStoragePlan(800<<20, 200<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		if !reclaimSucceeds {
			// Simulate pinned snapshot/iterator: 0 work done, full debt remains.
			return CompactStorageStats{
				RemainingDebt: CompactStorageDebt{
					LeafGCGenerations: 1,
					LeafGCBytes:       200 << 20,
				},
			}, nil
		}
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       200 << 20,
			},
		}, nil
	}

	// Pass 1 at t=0 -> no progress -> streak=1, backoff=10m (until t+10m).
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || compacted {
		t.Fatalf("pass 1: compacted=%v err=%v", compacted, err)
	}
	if compactCalls.Load() != 1 || w.compactions.Load() != 0 {
		t.Fatalf("pass 1: expected compactCalls=1 compactions=0, got calls=%d compactions=%d", compactCalls.Load(), w.compactions.Load())
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() != now.Add(10*time.Minute).Unix() {
		t.Fatalf("pass 1 backoff mismatch: streak=%d until=%d", w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Tick at t+5m -> suppressed by 10m backoff (0 plans, 0 compactions).
	now = now.Add(5 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if planCalls.Load() != 1 || compactCalls.Load() != 1 {
		t.Fatalf("t+5m should be suppressed by backoff: plans=%d compacts=%d", planCalls.Load(), compactCalls.Load())
	}

	// Tick at t+10m -> backoff expired -> pass 2 fails -> streak=2, backoff=20m (until t+30m).
	now = now.Add(5 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if compactCalls.Load() != 2 || w.noProgressStreakAtomic.Load() != 2 || w.backoffUntilUnix.Load() != now.Add(20*time.Minute).Unix() {
		t.Fatalf("pass 2 backoff mismatch: calls=%d streak=%d until=%d", compactCalls.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Tick at t+25m -> suppressed by 20m backoff.
	now = now.Add(15 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if compactCalls.Load() != 2 {
		t.Fatalf("t+25m should be suppressed by 20m backoff: calls=%d", compactCalls.Load())
	}

	// Tick at t+30m -> pass 3 fails -> streak=3, backoff=40m.
	now = now.Add(5 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if compactCalls.Load() != 3 || w.noProgressStreakAtomic.Load() != 3 || w.backoffUntilUnix.Load() != now.Add(40*time.Minute).Unix() {
		t.Fatalf("pass 3 backoff mismatch: calls=%d streak=%d until=%d", compactCalls.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Tick at t+70m -> pin released, reclaim succeeds -> compactions=1, streak=0, backoff cleared.
	now = now.Add(40 * time.Minute)
	reclaimSucceeds = true
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("pass 4 recovery: compacted=%v err=%v", compacted, err)
	}
	if w.compactions.Load() != 1 || w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("recovery state mismatch: compactions=%d streak=%d until=%d", w.compactions.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBackgroundStorageCompaction_CoordinatorHookSingleExecutor(t *testing.T) {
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

	var hookPlanCalls atomic.Int32
	var hookRunCalls atomic.Int32
	var coreCompactCalls atomic.Int32
	hookHasOverlay := true
	hookDidWork := true

	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("test-coord", treedbdb.StorageMaintenanceCoordinatorHook{
		HasDirtyState: func() bool { return hookHasOverlay },
		PlanCollectionMaintenance: func(ctx context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			hookPlanCalls.Add(1)
			return treedbdb.CollectionMaintenancePlan{
				HasPendingOverlays: hookHasOverlay,
				StructuralDebt:     hookHasOverlay,
			}, nil
		},
		RunCollectionMaintenance: func(ctx context.Context) (bool, error) {
			hookRunCalls.Add(1)
			return hookDidWork, nil
		},
	})
	defer unreg()

	w := &db.bgStorageMaintain
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		coreCompactCalls.Add(1)
		return CompactStorageStats{}, nil
	}

	// Pass 1: collection has overlay work and returns didWork=true -> outer
	// controller runs collection hook AND single core CompactStorage pass.
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("coord pass 1: compacted=%v err=%v", compacted, err)
	}
	if hookPlanCalls.Load() != 1 || hookRunCalls.Load() != 1 || coreCompactCalls.Load() != 1 {
		t.Fatalf("expected 1 plan, 1 hook run, 1 core compact; got plan=%d hook=%d core=%d",
			hookPlanCalls.Load(), hookRunCalls.Load(), coreCompactCalls.Load())
	}
	if w.compactions.Load() != 1 {
		t.Fatalf("expected compactions=1, got %d", w.compactions.Load())
	}

	// Pass 2: collection returns didWork=false and core returns 0 work ->
	// compactions MUST NOT increment!
	hookDidWork = false
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || compacted {
		t.Fatalf("coord pass 2 (0 work): compacted=%v err=%v", compacted, err)
	}
	if w.compactions.Load() != 1 {
		t.Fatalf("expected compactions to remain 1 on 0-work pass, got %d", w.compactions.Load())
	}
}

func TestBackgroundStorageCompaction_DebounceCoalescingAndMaxWaitCap(t *testing.T) {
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

	kicked := make(chan time.Time, 8)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 120 * time.Millisecond
	w.writeKickMaxWait = 250 * time.Millisecond
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		select {
		case kicked <- time.Now():
		default:
		}
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.stateMu.Unlock()

	// Continuously write every 40ms (< 120ms quiet window) for up to 1s.
	// Without the max-wait cap, each write would postpone the debounce forever;
	// with writeKickMaxWait=250ms, the kick must still fire promptly.
	start := time.Now()
	val := bytes.Repeat([]byte("c"), 4096)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 15; i++ {
			select {
			case <-kicked:
				// Re-send so outer select observes it.
				kicked <- time.Now()
				return
			default:
			}
			_ = db.Set([]byte(fmt.Sprintf("periodic-%02d", i)), val)
			_ = db.Checkpoint()
			time.Sleep(40 * time.Millisecond)
		}
	}()

	select {
	case firedAt := <-kicked:
		if elapsed := firedAt.Sub(start); elapsed > 2*time.Second {
			t.Fatalf("debounce max-wait cap fired too late: %v", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("periodic writes (< quietWindow) starved debounced write-volume kick")
	}
	<-done
}

func TestBackgroundStorageCompaction_CleanLatchInvalidatedByLateCoordinatorRegistration(t *testing.T) {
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

	var planCalls atomic.Int32
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.stateMu.Unlock()

	// Tick 1 latches clean; tick 2 hits 0-I/O dirty gate (still 1 plan call).
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("tick 2: %v", err)
	}
	if got := planCalls.Load(); got != 1 {
		t.Fatalf("expected 1 plan call before late registration, got %d", got)
	}

	// Late registration of a coordinator hook must bump coordinatorEpoch and
	// invalidate the clean latch even with zero commits/flushes.
	var coordPlanCalls atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("late-mgr", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(ctx context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			coordPlanCalls.Add(1)
			return treedbdb.CollectionMaintenancePlan{}, nil
		},
	})
	defer unreg()

	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("tick 3 after late registration: %v", err)
	}
	if got := coordPlanCalls.Load(); got != 1 {
		t.Fatalf("expected late coordinator hook to be planned after registration, got %d calls", got)
	}
	if got := planCalls.Load(); got != 2 {
		t.Fatalf("expected clean latch invalidation to run core plan again, got %d calls", got)
	}
}

func TestBackgroundStorageCompaction_StructuralNoProgressAndIndependentCoreBackoff(t *testing.T) {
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

	now := time.Unix(1_700_000_000, 0)
	hookDidWork := false
	coreDebt := int64(0)

	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("struct-test", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(ctx context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{
				HasPendingOverlays: true,
				StructuralDebt:     true,
			}, nil
		},
		RunCollectionMaintenance: func(ctx context.Context) (bool, error) {
			return hookDidWork, nil
		},
	})
	defer unreg()

	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return makeMockStoragePlan(800<<20, coreDebt), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		// Core makes zero progress (pinned debt remains).
		return CompactStorageStats{
			RemainingDebt: CompactStorageDebt{
				LeafGCGenerations: 1,
				LeafGCBytes:       coreDebt,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Case 1: Structural-only debt with hookDidWork=false must arm backoff (no spin).
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("structural no-progress: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("expected structural no-progress to arm backoff, got streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Case 2: Folding an overlay (hookDidWork=true) must NOT clear backoff when
	// unrelated core debt (200 MiB) made zero progress!
	now = now.Add(15 * time.Minute)
	hookDidWork = true
	coreDebt = 200 << 20
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("overlay work with pinned core debt: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 2 || w.backoffUntilUnix.Load() != now.Add(20*time.Minute).Unix() {
		t.Fatalf("expected pinned core debt to advance backoff despite overlay work, got streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBgStorageMaintain_RetriesStaleCollectionNoOpOnce(t *testing.T) {
	for _, tc := range []struct {
		name       string
		staleAgain bool
	}{
		{name: "fresh_plan_clears_debt"},
		{name: "repeated_staleness_backs_off", staleAgain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(Options{
				Dir:                                 t.TempDir(),
				BackgroundIndexVacuumInterval:       -1,
				BackgroundStorageCompactionInterval: -1,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			now := time.Unix(1_700_000_000, 0)
			w := &db.bgStorageMaintain
			w.nowFn = func() time.Time { return now }
			w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
				return CompactStorageStats{}, nil
			}
			w.queueBacklogFn = func(*DB) int64 { return 0 }

			var plans, attempts int
			unregister := db.backend.RegisterStorageMaintenanceCoordinatorHook("collection-debt", treedbdb.StorageMaintenanceCoordinatorHook{
				PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
					plans++
					return treedbdb.CollectionMaintenancePlan{
						StructuralDebt: attempts == 0 || tc.staleAgain,
					}, nil
				},
				RunCollectionMaintenance: func(context.Context) (bool, error) {
					attempts++
					// Advance the commit sequence after planning without
					// performing any collection maintenance work.
					before := w.readCommitSeq(db)
					key := []byte(fmt.Sprintf("write-%d", attempts))
					if err := db.SetSync(key, []byte("new state")); err != nil {
						t.Fatalf("SetSync: %v", err)
					}
					if err := db.Checkpoint(); err != nil {
						t.Fatalf("Checkpoint: %v", err)
					}
					if after := w.readCommitSeq(db); after <= before {
						t.Fatalf("checkpoint did not advance the commit sequence: %d -> %d", before, after)
					}
					return false, nil
				},
			})
			defer unregister()

			if worked, err := w.runOnceMode(context.Background(), db, true); err != nil || worked {
				t.Fatalf("stale pass: worked=%t err=%v", worked, err)
			}
			if plans != 1 || attempts != 1 || w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
				t.Fatalf("stale pass should allow a fresh plan: plans=%d attempts=%d streak=%d backoff=%d", plans, attempts, w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
			}

			if worked, err := w.runOnceMode(context.Background(), db, true); err != nil || worked {
				t.Fatalf("fresh pass: worked=%t err=%v", worked, err)
			}
			if plans != 2 {
				t.Fatalf("fresh pass planned %d times, want 2 total", plans)
			}
			if tc.staleAgain {
				if attempts != 2 || w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() != now.Add(defaultBgCompactBackoffBase).Unix() {
					t.Fatalf("repeated stale pass should back off: attempts=%d streak=%d backoff=%d", attempts, w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
				}
			} else if attempts != 1 || !w.hasCleanLatch || w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
				t.Fatalf("fresh pass should settle clean: attempts=%d clean=%t streak=%d backoff=%d", attempts, w.hasCleanLatch, w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
			}
		})
	}
}

func TestBackgroundStorageCompaction_E2E_COWIndexVacuumUnsupportedNoSpin(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		MemtableMode:                        "cow_btree",
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open cow_btree: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Write and checkpoint real data, then verify CompactStoragePlan marks
	// index-vacuum as Unsupported (or NotRequired), never Planned, and autonomous
	// ticks converge to 0 compactions across idle ticks.
	val := bytes.Repeat([]byte("v"), 4096)
	for i := 0; i < 32; i++ {
		if err := db.Set([]byte(fmt.Sprintf("cow-%03d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageDefault})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	for _, ph := range plan.Phases {
		if ph.Name == "index-vacuum" && ph.Status == CompactStoragePhaseStatusPlanned {
			t.Fatalf("cow_btree CompactStoragePlan must not mark index-vacuum as Planned: %+v", ph)
		}
	}

	// Run 5 autonomous idle ticks: must converge cleanly with 0 spin.
	for i := 0; i < 5; i++ {
		compacted, err := db.bgStorageMaintain.runOnceMode(context.Background(), db, true)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		if i > 0 && compacted {
			t.Fatalf("tick %d: cow_btree idle DB must not spin", i)
		}
	}
}

func TestBackgroundStorageCompactionDefersDuringBulkIngestAndResumesOnRelease(t *testing.T) {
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

	var planCalls atomic.Int32
	var compactCalls atomic.Int32
	compactDone := make(chan struct{}, 4)

	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 10 * time.Millisecond
	w.writeKickMaxWait = 20 * time.Millisecond
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return makeMockStoragePlan(100<<20, 40<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		select {
		case compactDone <- struct{}{}:
		default:
		}
		return CompactStorageStats{
			ValueLogGC: treedbdb.ValueLogGCStats{SegmentsDeleted: 1, BytesDeleted: 40 << 20},
		}, nil
	}
	w.stateMu.Unlock()

	releaseOuter := db.backend.BeginBulkIngest()
	releaseInner := db.backend.BeginBulkIngest()

	// Releasing inner scope leaves outer scope active; maintenance must stay deferred.
	releaseInner()
	releaseInner() // idempotent
	if !db.backend.BulkIngestActive() {
		t.Fatal("expected BulkIngestActive=true while outer scope is held")
	}

	// Autonomous ticks and write kicks must defer without planning or compacting.
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("autonomous runOnceMode during bulk ingest: %v", err)
	}
	if compacted {
		t.Fatal("expected autonomous runOnceMode to defer during bulk ingest")
	}
	if got := planCalls.Load(); got != 0 {
		t.Fatalf("expected 0 plan calls during bulk ingest, got %d", got)
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected 0 compact calls during bulk ingest, got %d", got)
	}
	if got := db.Stats()["treedb.bg_storage_compact.bulk_ingest_skips_total"]; got != "1" {
		t.Fatalf("expected bulk_ingest_skips_total=1, got %q", got)
	}

	// Foreground write volume exceeding writeKickThresholdBytes must also defer
	// rather than firing maintenance while bulk ingest is active.
	w.noteWriteActivity(64<<10, true, db.backend)
	time.Sleep(50 * time.Millisecond)
	if got := planCalls.Load(); got != 0 || compactCalls.Load() != 0 {
		t.Fatalf("expected write kick deferred during bulk ingest, got plans=%d compacts=%d", planCalls.Load(), compactCalls.Load())
	}

	// Explicit/synchronous RunBackgroundStorageCompactionOnce remains unaffected
	// (matching forced VacuumIndexOnline behavior).
	compacted, err = db.RunBackgroundStorageCompactionOnce(context.Background())
	if err != nil {
		t.Fatalf("explicit RunBackgroundStorageCompactionOnce during bulk ingest: %v", err)
	}
	if !compacted {
		t.Fatal("expected explicit RunBackgroundStorageCompactionOnce to run during bulk ingest")
	}
	// Drain the channel signal from the explicit run.
	<-compactDone
	beforeReleaseCompacts := compactCalls.Load()

	// Record another deferred autonomous attempt so releasing the final scope
	// triggers an automatic follow-up kick without waiting for the 1h ticker.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("second autonomous runOnceMode during bulk ingest: %v", err)
	}
	if compactCalls.Load() != beforeReleaseCompacts {
		t.Fatalf("expected no autonomous compact while outer scope still held")
	}

	releaseOuter()
	if db.backend.BulkIngestActive() {
		t.Fatal("expected BulkIngestActive=false after releasing outer scope")
	}

	select {
	case <-compactDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("expected deferred background storage maintenance to resume promptly after bulk ingest ended (plans=%d compacts=%d)",
			planCalls.Load(), compactCalls.Load())
	}
	if got := compactCalls.Load(); got <= beforeReleaseCompacts {
		t.Fatalf("expected compact calls to advance after bulk ingest release, before=%d after=%d", beforeReleaseCompacts, got)
	}
}

func TestBackgroundStorageCompactionWaitIdleFencesInFlightMaintenanceAndRespectsCtx(t *testing.T) {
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

	started := make(chan struct{})
	releaseMaint := make(chan struct{})
	var runs atomic.Int32

	unreg := db.backend.RegisterStorageMaintenanceHook("fence-test-hook", func(ctx context.Context) (bool, error) {
		if runs.Add(1) == 1 {
			close(started)
			// Verify re-entrant WaitBackgroundStorageMaintenanceIdle inside the
			// maintenance hook context returns immediately without deadlocking.
			if err := db.backend.WaitBackgroundStorageMaintenanceIdle(ctx); err != nil {
				return false, fmt.Errorf("re-entrant WaitBackgroundStorageMaintenanceIdle failed: %w", err)
			}
			select {
			case <-releaseMaint:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		return true, nil
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight maintenance hook did not start in time")
	}

	// Begin bulk ingest while maintenance is already mid-flight.
	releaseBulk := db.backend.BeginBulkIngest()
	defer releaseBulk()

	// WaitBackgroundStorageMaintenanceIdle must honor ctx cancellation.
	shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := db.backend.WaitBackgroundStorageMaintenanceIdle(shortCtx); err == nil {
		t.Fatal("expected WaitBackgroundStorageMaintenanceIdle to fail with deadline exceeded while maintenance is in-flight")
	}

	// WaitBackgroundStorageMaintenanceIdle must block until in-flight cycle finishes.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- db.backend.WaitBackgroundStorageMaintenanceIdle(context.Background())
	}()

	select {
	case err := <-waitDone:
		t.Fatalf("WaitBackgroundStorageMaintenanceIdle returned prematurely while maintenance was in-flight: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	// Queue an extra kick before releasing maintenance; after release, BulkIngestActive
	// must keep the second cycle from running.
	db.KickBackgroundStorageCompaction()
	close(releaseMaint)

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("WaitBackgroundStorageMaintenanceIdle after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitBackgroundStorageMaintenanceIdle hung after maintenance finished")
	}

	// Wait briefly and verify no second maintenance hook run started while bulk ingest is active.
	time.Sleep(50 * time.Millisecond)
	if got := runs.Load(); got != 1 {
		t.Fatalf("expected exactly 1 maintenance hook run while bulk ingest held, got %d", got)
	}
}

func TestBackgroundStorageCompaction_SmallReclaimToBand0WithResidualDebtDoesNotBackoff(t *testing.T) {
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
	now := time.Date(2026, 12, 13, 18, 0, 0, 0, time.UTC)
	compacted := false
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		if !compacted {
			return CompactStorageStats{
				Before: []CompactStorageUsage{
					{Name: "index", Bytes: 524288},
					{Name: "leaf_vlog", Bytes: 271347},
				},
				RemainingDebt: CompactStorageDebt{
					LeafGCGenerations:   1,
					LeafGCBytes:         263038,
					LeafPackGenerations: 1,
					LeafPackBytes:       2785,
				},
			}, nil
		}
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 524288},
				{Name: "leaf_vlog", Bytes: 8309},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 1,
				LeafPackBytes:       2785,
			},
		}, nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compacted = true
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 524288},
				{Name: "leaf_vlog", Bytes: 271347},
			},
			After: []CompactStorageUsage{
				{Name: "index", Bytes: 524288},
				{Name: "leaf_vlog", Bytes: 8309},
			},
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsEligible: 1,
				GenerationsDeleted:  1,
				FilesDeleted:        1,
				BytesEligible:       263038,
				BytesDeleted:        263038,
			},
			Phases: []treedbdb.CompactStoragePhaseStats{
				{Name: "leaf-generation-pack-1", Status: CompactStoragePhaseStatusUnsupported, Skipped: true},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 1,
				LeafPackBytes:       2785,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Pass 1 reclaims 263 KiB (< 2 MiB defaultBgCompactMinProgressBytes) and
	// converges core storage to Band 0 despite 2.7 KiB of unsupported leaf-pack
	// debt. It must NOT engage backoff.
	didWork, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !didWork {
		t.Fatalf("pass 1: didWork=%v err=%v want true, nil", didWork, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1 unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 2 immediately observes Band 0 and arms the clean latch.
	didWork, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || didWork {
		t.Fatalf("pass 2: didWork=%v err=%v want false, nil", didWork, err)
	}
	if got := bgStorageBand(w.lastBand.Load()); got != bgStorageBandConverged {
		t.Fatalf("pass 2 band=%d want %d (Band 0)", got, bgStorageBandConverged)
	}
	w.stateMu.Lock()
	latched := w.hasCleanLatch
	w.stateMu.Unlock()
	if !latched {
		t.Fatalf("expected clean latch armed after converging to Band 0")
	}
}

func TestBgStorageMaintain_BackendModeStalePlanFallbackAndStreakVisibility(t *testing.T) {
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	var (
		sawAllowStale bool
		fallbackCalls int
		fallbackErr   error
	)
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.queueBacklogFn = func(_ *DB) int64 { return 0 } // backend mode: backlog == 0
	w.planCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		if opts.AllowStaleAuditSnapshot {
			sawAllowStale = true
		}
		return CompactStorageStats{}, ErrCompactStorageAuditStale
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		fallbackCalls++
		if opts.Mode != CompactStorageFull {
			t.Errorf("fallback mode=%q want %q", opts.Mode, CompactStorageFull)
		}
		if fallbackErr != nil {
			return CompactStorageStats{}, fallbackErr
		}
		return CompactStorageStats{
			Phases: []treedbdb.CompactStoragePhaseStats{
				{Name: "value-log-gc", Status: CompactStoragePhaseStatusSucceeded},
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Even with backlog == 0 (backend mode), autonomous mode must fall back to
	// CompactStorageFull when planning fails with ErrCompactStorageAuditStale.
	didWork, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !didWork {
		t.Fatalf("backend-mode stale fallback: didWork=%v err=%v want true, nil", didWork, err)
	}
	if !sawAllowStale {
		t.Fatalf("expected bgStorageMaintainWorker.planCore to set AllowStaleAuditSnapshot=true")
	}
	if fallbackCalls != 1 {
		t.Fatalf("fallbackCalls=%d want 1", fallbackCalls)
	}
	if got := w.staleAuditStreak.Load(); got != 0 {
		t.Fatalf("expected staleAuditStreak reset after successful fallback, got %d", got)
	}

	// Repeated stale failures (streak >= 2) must keep last_err visible and
	// increment stale_audit_streak instead of silently clearing last_err.
	fallbackErr = ErrCompactStorageAuditStale
	now = now.Add(time.Hour)
	_, _ = w.runOnceMode(context.Background(), db, true)
	now = now.Add(2 * time.Hour)
	_, _ = w.runOnceMode(context.Background(), db, true)

	stats := make(map[string]string)
	bgStorageMaintainStatsInto(stats, w)
	if stats["treedb.bg_storage_compact.stale_audit_streak"] != "2" {
		t.Fatalf("stale_audit_streak=%q want 2", stats["treedb.bg_storage_compact.stale_audit_streak"])
	}
	if stats["treedb.bg_storage_compact.last_err"] == "" {
		t.Fatalf("expected persistent stale-audit starvation to populate last_err, got empty")
	}

	// Even when planning succeeds (with AllowStaleAuditSnapshot=true), repeated
	// ErrCompactStorageAuditStale failures during compactCore must accumulate
	// stale_audit_streak and keep last_err visible instead of resetting on plan.
	w.staleAuditStreak.Store(0)
	w.lastErr.Store("")
	var compactCalls int
	w.stateMu.Lock()
	w.planCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 256 << 20},
				{Name: "value_vlog", Bytes: 128 << 20},
			},
			RemainingDebt: CompactStorageDebt{
				ValueLogGCSegments: 1,
				ValueLogGCBytes:    96 << 20,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls++
		if !opts.AllowStaleAuditSnapshot {
			t.Error("expected compactCore to receive AllowStaleAuditSnapshot=true")
		}
		return CompactStorageStats{}, ErrCompactStorageAuditStale
	}
	w.stateMu.Unlock()

	now = now.Add(4 * time.Hour)
	_, _ = w.runOnceMode(context.Background(), db, true)
	now = now.Add(4 * time.Hour)
	_, _ = w.runOnceMode(context.Background(), db, true)

	if compactCalls != 2 {
		t.Fatalf("compactCalls=%d want 2", compactCalls)
	}
	stats = make(map[string]string)
	bgStorageMaintainStatsInto(stats, w)
	if stats["treedb.bg_storage_compact.stale_audit_streak"] != "2" {
		t.Fatalf("execution stale_audit_streak=%q want 2", stats["treedb.bg_storage_compact.stale_audit_streak"])
	}
	if stats["treedb.bg_storage_compact.last_err"] == "" {
		t.Fatalf("expected repeated execution stale audits to preserve last_err, got empty")
	}
}

type testBgBudgetYieldErr struct{}

func (testBgBudgetYieldErr) Error() string                       { return "test budget yield" }
func (testBgBudgetYieldErr) StorageMaintenanceBudgetYield() bool { return true }

func TestBgStorageMaintain_PartialBudgetYieldPreservesNoProgressStreakAcrossRotations(t *testing.T) {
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

	var pass atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("multi-col-timeout", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{StructuralDebt: true}, nil
		},
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			// Simulate 2 collections that both time out: odd passes yield on
			// collection 1, even passes complete the unsuccessful rotation.
			if pass.Add(1)%2 == 1 {
				return false, testBgBudgetYieldErr{}
			}
			return false, nil
		},
	})
	defer unreg()

	now := time.Unix(1_700_000_000, 0)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.queueBacklogFn = func(_ *DB) int64 { return 0 }
	w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{}, nil
	}
	w.stateMu.Unlock()

	// Rotation 1, collection 1: partial yield must not trigger backoff.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("rotation 1 pass 1: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 0 {
		t.Fatalf("rotation 1 pass 1 no_progress_streak=%d want 0", got)
	}
	if got := w.backoffUntilUnix.Load(); got != 0 {
		t.Fatalf("rotation 1 pass 1 backoff_until_unix=%d want 0", got)
	}

	// Rotation 1, collection 2: completes unsuccessful rotation -> streak=1.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("rotation 1 pass 2: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 1 {
		t.Fatalf("rotation 1 pass 2 no_progress_streak=%d want 1", got)
	}
	firstBackoff := time.Unix(int64(w.backoffUntilUnix.Load()), 0).Sub(now)
	if firstBackoff < defaultBgCompactBackoffBase {
		t.Fatalf("rotation 1 backoff=%v want >= %v", firstBackoff, defaultBgCompactBackoffBase)
	}

	// Advance past first backoff. Rotation 2, collection 1: partial yield must
	// preserve streak=1 instead of resetting it to 0.
	now = now.Add(firstBackoff + time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("rotation 2 pass 1: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 1 {
		t.Fatalf("rotation 2 pass 1 must preserve no_progress_streak=1 across partial yield, got %d", got)
	}

	// Rotation 2, collection 2: completes second unsuccessful rotation ->
	// streak grows to 2 and backoff doubles.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("rotation 2 pass 2: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 2 {
		t.Fatalf("rotation 2 pass 2 no_progress_streak=%d want 2", got)
	}
	secondBackoff := time.Unix(int64(w.backoffUntilUnix.Load()), 0).Sub(now)
	if secondBackoff <= firstBackoff {
		t.Fatalf("expected exponential backoff growth across consecutive unsuccessful rotations: first=%v second=%v", firstBackoff, secondBackoff)
	}
}

func TestBgStorageMaintain_JoinedBudgetYieldAndPersistenceErrorIsPreserved(t *testing.T) {
	persistErr := errors.New("injected joined persistence failure")
	joined := errors.Join(testBgBudgetYieldErr{}, persistErr)
	if isStorageMaintenanceBudgetYieldError(joined) {
		t.Fatal("expected joined budget yield + persistence error not to be classified as pure budget yield")
	}
	if !isStorageMaintenanceBudgetYieldError(errors.Join(testBgBudgetYieldErr{}, testBgBudgetYieldErr{})) {
		t.Fatal("expected joined pure budget yields to remain classified as budget yield")
	}
	wrappedJoinedStale := fmt.Errorf("maintenance: %w", errors.Join(treedbdb.ErrRecoverableRootSetStale, persistErr))
	if isBenignBackgroundStorageCompactionError(wrappedJoinedStale) {
		t.Fatal("expected wrapped joined stale + persistence error not to be classified as benign")
	}
	if isTransientStaleStorageCompactionError(wrappedJoinedStale) {
		t.Fatal("expected wrapped joined stale + persistence error not to be classified as transient stale")
	}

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

	unreg1 := db.backend.RegisterStorageMaintenanceCoordinatorHook("joined-yield-err", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{StructuralDebt: true}, nil
		},
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			return false, joined
		},
	})
	defer unreg1()

	// Even if a second hook would do work, the coordinator must stop and
	// preserve the joined persistence error rather than treating it as a yield.
	unreg2 := db.backend.RegisterStorageMaintenanceCoordinatorHook("later-hook", treedbdb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			return true, nil
		},
	})
	defer unreg2()

	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.queueBacklogFn = func(_ *DB) int64 { return 0 }
	w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{}, nil
	}
	w.stateMu.Unlock()

	_, runErr := w.runOnceMode(context.Background(), db, true)
	if !errors.Is(runErr, persistErr) {
		t.Fatalf("expected runOnceMode to propagate joined persistence error, got %v", runErr)
	}
}

func TestBgStorageMaintain_IncompleteScanDefersRatioScheduling(t *testing.T) {
	corePlan := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "value_vlog", Bytes: 4 << 20},
		},
	}

	// Complete scan: 20 MiB column assets + 4 MiB core = 24 MiB total, 8 MiB
	// reclaimable -> bloatRatio = 24/16 = 1.5 -> Band 2.
	complete := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
		ReclaimableBytes:       8 << 20,
		ColumnAssetsTotalBytes: 20 << 20,
		IncompleteScan:         false,
	})
	if complete.band != bgStorageBandBloated {
		t.Fatalf("expected complete scan with 1.5 bloat ratio to trigger Band 2, got band=%d ratio=%.3f", complete.band, complete.bloatRatio)
	}

	// Incomplete scan with the same partial totals: bloat ratio must be deferred
	// because unscanned clean collections can dilute the database-wide ratio,
	// and 8 MiB is below the 16 MiB Band 1 absolute byte threshold.
	incomplete := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
		ReclaimableBytes:       8 << 20,
		ColumnAssetsTotalBytes: 20 << 20,
		IncompleteScan:         true,
	})
	if incomplete.band != bgStorageBandConverged || incomplete.bloatRatio != 1.0 {
		t.Fatalf("expected incomplete scan to defer ratio-based scheduling (band=0 ratio=1.0), got band=%d ratio=%.3f", incomplete.band, incomplete.bloatRatio)
	}

	// Incomplete scan still honors confirmed structural debt.
	structural := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
		StructuralDebt:         true,
		ReclaimableBytes:       8 << 20,
		ColumnAssetsTotalBytes: 20 << 20,
		IncompleteScan:         true,
	})
	if structural.band != bgStorageBandModerate {
		t.Fatalf("expected incomplete scan with StructuralDebt=true to trigger Band 1, got band=%d", structural.band)
	}

	// Incomplete scan still honors Band 1 and Band 2 absolute byte thresholds.
	absBand1 := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
		ReclaimableBytes:       defaultBgCompactBand1MinBytes,
		ColumnAssetsTotalBytes: 20 << 20,
		IncompleteScan:         true,
	})
	if absBand1.band != bgStorageBandModerate {
		t.Fatalf("expected incomplete scan reaching Band 1 absolute bytes to trigger Band 1, got band=%d", absBand1.band)
	}
	absBand2 := assessBgStorageDebt(corePlan, treedbdb.CollectionMaintenancePlan{
		ReclaimableBytes:       defaultBgCompactBand2MinBytes,
		ColumnAssetsTotalBytes: defaultBgCompactBand2MinBytes,
		IncompleteScan:         true,
	})
	if absBand2.band != bgStorageBandBloated {
		t.Fatalf("expected incomplete scan reaching Band 2 absolute bytes to trigger Band 2, got band=%d", absBand2.band)
	}
}

func TestBgStorageMaintain_IncompletePlanRotationPreservesNoProgressBackoff(t *testing.T) {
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

	// Simulate 2 collections planned 1-per-tick:
	// - pass 1: blocked GC collection (StructuralDebt=true, IncompleteScan=true) -> no progress
	// - pass 2: clean sibling (IncompleteScan=true, HasHiddenPinnedDebt=true) -> must preserve streak=1
	// - pass 3: blocked GC collection again -> streak grows to 2, backoff doubles
	// - pass 4: complete clean rotation (IncompleteScan=false) -> resets streak=0 and latches clean
	var planStep atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("incomplete-plan-backoff", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			switch planStep.Add(1) {
			case 1, 3:
				return treedbdb.CollectionMaintenancePlan{
					StructuralDebt:      true,
					HasHiddenPinnedDebt: true,
					IncompleteScan:      true,
				}, nil
			case 2:
				return treedbdb.CollectionMaintenancePlan{
					HasHiddenPinnedDebt: true,
					IncompleteScan:      true,
				}, nil
			default:
				return treedbdb.CollectionMaintenancePlan{}, nil
			}
		},
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			return false, nil
		},
	})
	defer unreg()

	now := time.Unix(1_700_000_000, 0)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.queueBacklogFn = func(_ *DB) int64 { return 0 }
	w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{}, nil
	}
	w.stateMu.Unlock()

	// Pass 1: blocked GC -> streak=1, backoff armed.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 1 {
		t.Fatalf("pass 1 no_progress_streak=%d want 1", got)
	}
	firstBackoff := time.Unix(int64(w.backoffUntilUnix.Load()), 0).Sub(now)
	if firstBackoff < defaultBgCompactBackoffBase {
		t.Fatalf("pass 1 backoff=%v want >= %v", firstBackoff, defaultBgCompactBackoffBase)
	}

	// Pass 2 (after first backoff): incomplete clean sibling scan must NOT reset
	// noProgressStreak or arm the clean latch.
	now = now.Add(firstBackoff + time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 1 {
		t.Fatalf("pass 2 incomplete clean plan must preserve no_progress_streak=1, got %d", got)
	}
	w.stateMu.Lock()
	latchedAfterPartial := w.hasCleanLatch
	w.stateMu.Unlock()
	if latchedAfterPartial {
		t.Fatal("pass 2 incomplete clean plan must not arm hasCleanLatch")
	}

	// Pass 3: blocked GC again -> streak grows to 2 and backoff doubles.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 2 {
		t.Fatalf("pass 3 no_progress_streak=%d want 2", got)
	}
	secondBackoff := time.Unix(int64(w.backoffUntilUnix.Load()), 0).Sub(now)
	if secondBackoff <= firstBackoff {
		t.Fatalf("expected exponential backoff growth across incomplete clean ticks: first=%v second=%v", firstBackoff, secondBackoff)
	}

	// Pass 4 (after second backoff): complete clean rotation clears streak and
	// arms hasCleanLatch.
	now = now.Add(secondBackoff + time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 0 {
		t.Fatalf("pass 4 complete clean rotation must reset no_progress_streak=0, got %d", got)
	}
	if got := w.backoffUntilUnix.Load(); got != 0 {
		t.Fatalf("pass 4 complete clean rotation must clear backoff_until_unix=0, got %d", got)
	}
	w.stateMu.Lock()
	latchedAfterComplete := w.hasCleanLatch
	w.stateMu.Unlock()
	if !latchedAfterComplete {
		t.Fatal("pass 4 complete clean rotation must arm hasCleanLatch")
	}
}

func TestBgStorageMaintain_PersistentPlanTimeoutBackoffAndRatioOnlyCoreDebt(t *testing.T) {
	// Part 1: Persistent planning timeout with ratio-only core debt (below 16 MiB
	// Band 1 absolute threshold) must still schedule core maintenance while
	// continuing to defer partial collection-only ratio triggers.
	coreRatioOnly := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "value_vlog", Bytes: 12 << 20},
		},
		RemainingDebt: CompactStorageDebt{
			ValueLogRewriteSegments: 1,
			ValueLogRewriteBytes:    4 << 20, // 12/(12-4) = 1.50 >= Band2Ratio, below 16 MiB Band1MinBytes
		},
	}
	withTimeoutCoreDebt := assessBgStorageDebt(coreRatioOnly, treedbdb.CollectionMaintenancePlan{
		HasHiddenPinnedDebt: true,
		IncompleteScan:      true,
		PlanTimedOut:        true,
	})
	if withTimeoutCoreDebt.band != bgStorageBandBloated || !withTimeoutCoreDebt.coreActionable {
		t.Fatalf("expected persistent plan timeout not to starve ratio-only core debt, got band=%d coreActionable=%v ratio=%.3f",
			withTimeoutCoreDebt.band, withTimeoutCoreDebt.coreActionable, withTimeoutCoreDebt.bloatRatio)
	}

	// Collection-only partial bytes under PlanTimedOut must still defer ratio
	// triggers so incomplete collection totals do not launch false Band 2 rewrites.
	colOnlyTimedOut := assessBgStorageDebt(CompactStorageStats{
		Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 4 << 20}},
	}, treedbdb.CollectionMaintenancePlan{
		ReclaimableBytes:       8 << 20,
		ColumnAssetsTotalBytes: 20 << 20,
		HasHiddenPinnedDebt:    true,
		IncompleteScan:         true,
		PlanTimedOut:           true,
	})
	if colOnlyTimedOut.band != bgStorageBandConverged {
		t.Fatalf("expected partial collection bytes under PlanTimedOut to defer ratio scheduling, got band=%d ratio=%.3f",
			colOnlyTimedOut.band, colOnlyTimedOut.bloatRatio)
	}

	// Part 2: Worker-level verification:
	// - Repeated planning timeouts with no actionable debt apply exponential
	//   backoff instead of spinning.
	// - When ratio-only core debt arrives alongside a persistent planning
	//   timeout, the worker executes compactCore and services core debt.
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

	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("slow-plan-timeout", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{
				HasHiddenPinnedDebt: true,
				IncompleteScan:      true,
				PlanTimedOut:        true,
			}, nil
		},
	})
	defer unreg()

	var coreDebtActive atomic.Bool
	var coreCompactCalls atomic.Int32
	now := time.Unix(1_700_000_000, 0)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.queueBacklogFn = func(_ *DB) int64 { return 0 }
	w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		if coreDebtActive.Load() {
			return coreRatioOnly, nil
		}
		return CompactStorageStats{}, nil
	}
	w.compactCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		coreCompactCalls.Add(1)
		coreDebtActive.Store(false)
		return CompactStorageStats{
			ValueLogRewrite: ValueLogRewriteStats{
				RecordsCopied: 10,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Timeout 1 (no core debt) -> streak=1, backoff armed, clean latch NOT armed.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("timeout pass 1: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 1 {
		t.Fatalf("timeout pass 1 no_progress_streak=%d want 1", got)
	}
	firstBackoff := time.Unix(int64(w.backoffUntilUnix.Load()), 0).Sub(now)
	if firstBackoff < defaultBgCompactBackoffBase {
		t.Fatalf("timeout pass 1 backoff=%v want >= %v", firstBackoff, defaultBgCompactBackoffBase)
	}

	// Timeout 2 (after first backoff, still no core debt) -> streak=2, backoff doubles.
	now = now.Add(firstBackoff + time.Second)
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("timeout pass 2: %v", err)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 2 {
		t.Fatalf("timeout pass 2 no_progress_streak=%d want 2", got)
	}
	secondBackoff := time.Unix(int64(w.backoffUntilUnix.Load()), 0).Sub(now)
	if secondBackoff <= firstBackoff {
		t.Fatalf("expected exponential backoff growth on repeated planning timeouts: first=%v second=%v", firstBackoff, secondBackoff)
	}

	// Pass 3 (after second backoff, ratio-only core debt present despite
	// persistent planning timeout) -> compactCore MUST run and reclaim it!
	now = now.Add(secondBackoff + time.Second)
	coreDebtActive.Store(true)
	acted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("timeout pass 3 with ratio-only core debt: %v", err)
	}
	if !acted || coreCompactCalls.Load() != 1 {
		t.Fatalf("expected compactCore to service ratio-only core debt despite persistent planning timeout: acted=%v calls=%d", acted, coreCompactCalls.Load())
	}
}

func TestBgStorageMaintain_CommitChurnIncompleteRotationDoesNotStarveRatioCoreDebt(t *testing.T) {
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

	// Simulate budget-exhausted planning under steady commit churn: CommitSeq
	// advances between ticks so IncompleteScan stays true with PlanTimedOut=false
	// and partial subthreshold collection bytes (8 MiB < 16 MiB).
	var hookRunCalls atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("churn-incomplete-plan", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{
				ReclaimableBytes:       8 << 20,
				ColumnAssetsTotalBytes: 20 << 20,
				HasHiddenPinnedDebt:    true,
				IncompleteScan:         true,
				PlanTimedOut:           false,
			}, nil
		},
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			hookRunCalls.Add(1)
			return false, nil
		},
	})
	defer unreg()

	coreRatioOnly := CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "value_vlog", Bytes: 12 << 20},
		},
		RemainingDebt: CompactStorageDebt{
			ValueLogRewriteSegments: 1,
			ValueLogRewriteBytes:    4 << 20, // 12/(12-4) = 1.50 >= Band2Ratio, below 16 MiB Band1MinBytes
		},
	}

	var coreDebtActive atomic.Bool
	coreDebtActive.Store(true)
	var coreCompactCalls atomic.Int32
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.queueBacklogFn = func(_ *DB) int64 { return 0 }
	w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		if coreDebtActive.Load() {
			return coreRatioOnly, nil
		}
		return CompactStorageStats{}, nil
	}
	w.compactCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		coreCompactCalls.Add(1)
		coreDebtActive.Store(false)
		return CompactStorageStats{
			ValueLogRewrite: ValueLogRewriteStats{
				RecordsCopied: 10,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Advance CommitSeq before the autonomous tick to mirror commit churn.
	if err := db.Set([]byte("churn-key-1"), []byte("val-1")); err != nil {
		t.Fatalf("Set churn-key-1: %v", err)
	}
	acted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("runOnceMode with commit churn and ratio-only core debt: %v", err)
	}
	if !acted || coreCompactCalls.Load() != 1 {
		t.Fatalf("expected compactCore to run for ratio-only core debt despite budget-limited IncompleteScan: acted=%v coreCalls=%d", acted, coreCompactCalls.Load())
	}
	if hookRunCalls.Load() != 0 {
		t.Fatalf("expected subthreshold partial collection bytes under IncompleteScan not to launch collection rewrites, got hookRunCalls=%d", hookRunCalls.Load())
	}

	// Subsequent churn tick with no core debt remains converged (no false
	// collection rewrite from 8 MiB / 20 MiB partial ratio).
	if err := db.Set([]byte("churn-key-2"), []byte("val-2")); err != nil {
		t.Fatalf("Set churn-key-2: %v", err)
	}
	acted2, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("second runOnceMode: %v", err)
	}
	if acted2 || hookRunCalls.Load() != 0 {
		t.Fatalf("expected partial collection ratio to remain deferred after core debt cleared: acted=%v hookRunCalls=%d", acted2, hookRunCalls.Load())
	}
}

func TestBackgroundStorageCompaction_AutonomousPassTimeoutUnwindsAndTracksInFlight(t *testing.T) {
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

	if defaultBgCompactPassTimeout != 10*time.Minute {
		t.Fatalf("defaultBgCompactPassTimeout=%v want 10m", defaultBgCompactPassTimeout)
	}

	pass1Started := make(chan struct{})
	pass1Canceled := make(chan error, 1)
	pass2Done := make(chan struct{}, 1)
	var attempt atomic.Int32

	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.passTimeout = 80 * time.Millisecond
	w.queueBacklogFn = func(_ *DB) int64 { return 0 }
	w.planCoreFn = func(context.Context, *DB, CompactStorageOptions) (CompactStorageStats, error) {
		return makeMockStoragePlan(100<<20, 20<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		if attempt.Add(1) == 1 {
			close(pass1Started)
			<-ctx.Done()
			pass1Canceled <- ctx.Err()
			return CompactStorageStats{}, ctx.Err()
		}
		select {
		case pass2Done <- struct{}{}:
		default:
		}
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       20 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	db.KickBackgroundStorageCompaction()
	select {
	case <-pass1Started:
	case <-time.After(3 * time.Second):
		t.Fatal("autonomous pass 1 did not start in time")
	}

	// While pass 1 is blocked inside compactCore, observability stats must report
	// in_flight=true, started_runs=1, active_since_unix>0, runs=0.
	inFlightStats := db.Stats()
	if inFlightStats["treedb.bg_storage_compact.in_flight"] != "true" {
		t.Fatalf("expected in_flight=true while blocked, got %q", inFlightStats["treedb.bg_storage_compact.in_flight"])
	}
	if inFlightStats["treedb.bg_storage_compact.started_runs"] != "1" {
		t.Fatalf("expected started_runs=1 while blocked, got %q", inFlightStats["treedb.bg_storage_compact.started_runs"])
	}
	if inFlightStats["treedb.bg_storage_compact.active_since_unix"] == "0" {
		t.Fatalf("expected active_since_unix > 0 while blocked, got %q", inFlightStats["treedb.bg_storage_compact.active_since_unix"])
	}
	if inFlightStats["treedb.bg_storage_compact.runs"] != "0" {
		t.Fatalf("expected runs=0 while blocked, got %q", inFlightStats["treedb.bg_storage_compact.runs"])
	}

	select {
	case ctxErr := <-pass1Canceled:
		if !errors.Is(ctxErr, context.DeadlineExceeded) {
			t.Fatalf("expected autonomous pass timeout DeadlineExceeded, got %v", ctxErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("autonomous pass 1 was not canceled by passTimeout")
	}

	// Wait for pass 1 to finish unwinding and clear in_flight / active_since_unix.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !w.inFlight.Load() && w.runs.Load() == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	afterPass1 := db.Stats()
	if afterPass1["treedb.bg_storage_compact.in_flight"] != "false" {
		t.Fatalf("expected in_flight=false after timeout unwind, got %q", afterPass1["treedb.bg_storage_compact.in_flight"])
	}
	if afterPass1["treedb.bg_storage_compact.active_since_unix"] != "0" {
		t.Fatalf("expected active_since_unix=0 after timeout unwind, got %q", afterPass1["treedb.bg_storage_compact.active_since_unix"])
	}
	if afterPass1["treedb.bg_storage_compact.started_runs"] != "1" || afterPass1["treedb.bg_storage_compact.runs"] != "1" {
		t.Fatalf("expected started_runs=1 runs=1 after timeout unwind, got started=%q runs=%q",
			afterPass1["treedb.bg_storage_compact.started_runs"], afterPass1["treedb.bg_storage_compact.runs"])
	}

	// Clear timeout-induced backoff and kick again to prove Start's loop remains healthy.
	w.stateMu.Lock()
	w.noProgressStreak = 0
	w.backoffUntil = time.Time{}
	w.noProgressStreakAtomic.Store(0)
	w.backoffUntilUnix.Store(0)
	w.stateMu.Unlock()

	db.KickBackgroundStorageCompaction()
	select {
	case <-pass2Done:
	case <-time.After(3 * time.Second):
		t.Fatal("Start loop did not run subsequent pass after timeout unwind")
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !w.inFlight.Load() && w.runs.Load() == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	afterPass2 := db.Stats()
	if afterPass2["treedb.bg_storage_compact.started_runs"] != "2" || afterPass2["treedb.bg_storage_compact.runs"] != "2" {
		t.Fatalf("expected started_runs=2 runs=2 after pass 2, got started=%q runs=%q",
			afterPass2["treedb.bg_storage_compact.started_runs"], afterPass2["treedb.bg_storage_compact.runs"])
	}
	if afterPass2["treedb.bg_storage_compact.in_flight"] != "false" {
		t.Fatalf("expected in_flight=false after pass 2, got %q", afterPass2["treedb.bg_storage_compact.in_flight"])
	}
}

func e3AllGoroutineStacks() string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return string(buf[:n])
		}
		buf = make([]byte, len(buf)*2)
	}
}

func e3DirLogBytes(t *testing.T, dir string) (int, int64) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var count int
	var total int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		count++
		total += info.Size()
	}
	return count, total
}

func e3IndexDBBytes(t *testing.T, dir string) int64 {
	t.Helper()
	info, err := os.Stat(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("Stat index.db: %v", err)
	}
	return info.Size()
}

func TestOpenBackendWithCachedLeafLog_SingleMaintenanceControllerNoCompetingVlogLoop(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 1
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	// Leave BackgroundIndexVacuumInterval at 0 (default) to verify coalescing
	// into bgStorageMaintainWorker when storageCompactInterval > 0.
	opts.BackgroundIndexVacuumInterval = 0
	opts.BackgroundStorageCompactionInterval = 60 * time.Millisecond
	opts.ValueLog.PointerThreshold = 128
	opts.ValueLog.ForcePointers = true
	opts.ValueLog.Compression = ValueLogCompressionOff
	opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold
	opts.ValueLog.Generational.HotSegmentTargetBytes = 32 << 10
	opts.ValueLog.Generational.WarmSegmentTargetBytes = 32 << 10
	opts.ValueLog.Generational.ColdSegmentTargetBytes = 32 << 10
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 16 << 10

	backend, cleanup, statsFn, err := OpenBackendWithCachedLeafLogStats(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = cleanup()
		}
	}()

	stacks := e3AllGoroutineStacks()
	if strings.Contains(stacks, "vlogGenerationLoop") {
		t.Fatalf("expected 0 vlogGenerationLoop goroutines when ExternalStorageMaintenanceOwner is active:\n%s", stacks)
	}
	if strings.Contains(stacks, "flushLoop") {
		t.Fatalf("expected 0 flushLoop goroutines when BackendOnly is active:\n%s", stacks)
	}

	initStats := statsFn()
	if got := initStats["treedb.cache.vlog_generation.scheduler_state"]; got != "disabled" {
		t.Fatalf("expected vlog_generation.scheduler_state=disabled, got %q", got)
	}
	if got := initStats["treedb.bg_storage_compact.enabled"]; got != "true" {
		t.Fatalf("expected bg_storage_compact.enabled=true, got %q", got)
	}
	if got := initStats["treedb.bg_vacuum.enabled"]; got != "false" {
		t.Fatalf("expected default bg_vacuum.enabled=false (coalesced into bgStorageMaintainWorker), got %q", got)
	}

	// Hold BulkIngest while seeding multi-round churn across leaf_vlog, value_vlog,
	// and index.db so peak uncompacted sizes are observed cleanly before release.
	endBulk := backend.BeginBulkIngest()
	const numKeys = 384
	var finalVal []byte
	for round := 0; round < 6; round++ {
		val := bytes.Repeat([]byte{byte('a' + round)}, 512)
		finalVal = val
		vals := make([][]byte, numKeys+256)
		for i := range vals {
			vals[i] = val
		}
		ptrs, err := backend.AppendValueLogValues(vals)
		if err != nil {
			endBulk()
			t.Fatalf("AppendValueLogValues: %v", err)
		}
		b := backend.NewBatch().(*treedbdb.Batch)
		for i := 0; i < numKeys; i++ {
			if err := b.SetPointer([]byte(fmt.Sprintf("e3/k/%05d", i)), ptrs[i]); err != nil {
				_ = b.Close()
				endBulk()
				t.Fatalf("SetPointer: %v", err)
			}
		}
		// Also churn extra ephemeral keys to create index.db freelist/page debt.
		for i := 0; i < 256; i++ {
			ephemKey := []byte(fmt.Sprintf("e3/ephem/%02d/%05d", round, i))
			if err := b.SetPointer(ephemKey, ptrs[numKeys+i]); err != nil {
				_ = b.Close()
				endBulk()
				t.Fatalf("SetPointer ephem: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			endBulk()
			t.Fatalf("Write: %v", err)
		}
		_ = b.Close()

		del := backend.NewBatch()
		for i := 0; i < 256; i++ {
			ephemKey := []byte(fmt.Sprintf("e3/ephem/%02d/%05d", round, i))
			if err := del.Delete(ephemKey); err != nil {
				_ = del.Close()
				endBulk()
				t.Fatalf("Delete ephem: %v", err)
			}
		}
		if err := del.Write(); err != nil {
			_ = del.Close()
			endBulk()
			t.Fatalf("Delete Write: %v", err)
		}
		_ = del.Close()
	}
	if err := backend.Checkpoint(); err != nil {
		endBulk()
		t.Fatalf("Checkpoint: %v", err)
	}

	leafDir := treedbdb.LeafLogDirPath(dir)
	valueDir := treedbdb.ValueLogDirPath(dir)
	peakLeafFiles, peakLeafBytes := e3DirLogBytes(t, leafDir)
	peakValueFiles, peakValueBytes := e3DirLogBytes(t, valueDir)
	_ = e3IndexDBBytes(t, dir)
	if peakLeafFiles < 2 || peakValueFiles < 2 {
		endBulk()
		t.Fatalf("expected multi-segment leaf_vlog (%d) and value_vlog (%d) churn before compaction", peakLeafFiles, peakValueFiles)
	}

	endBulk()

	// Wait for single maintenance controller (bgStorageMaintainWorker) to compact
	// leaf_vlog, value_vlog, and index.db without any competing vlogGeneration runs.
	deadline := time.Now().Add(15 * time.Second)
	var compactions uint64
	var curLeafBytes, curValueBytes int64
	for time.Now().Before(deadline) {
		st := statsFn()
		compactions, _ = strconv.ParseUint(st["treedb.bg_storage_compact.compactions"], 10, 64)
		_, curLeafBytes = e3DirLogBytes(t, leafDir)
		_, curValueBytes = e3DirLogBytes(t, valueDir)
		if compactions > 0 && curLeafBytes < peakLeafBytes && curValueBytes < peakValueBytes && st["treedb.bg_storage_compact.band"] == "0" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	finalStats := statsFn()
	if compactions == 0 || curLeafBytes >= peakLeafBytes || curValueBytes >= peakValueBytes {
		t.Fatalf("expected bgStorageMaintainWorker to compact leaf_vlog (%d -> %d) and value_vlog (%d -> %d), compactions=%d stats=%v",
			peakLeafBytes, curLeafBytes, peakValueBytes, curValueBytes, compactions, finalStats)
	}
	for _, key := range []string{
		"treedb.cache.vlog_generation.checkpoint_kick.runs",
		"treedb.cache.vlog_generation.leaf_gc.runs",
		"treedb.cache.vlog_generation.leaf_pack.runs",
		"treedb.cache.vlog_generation.rewrite.runs",
	} {
		if got := finalStats[key]; got != "" && got != "0" {
			t.Fatalf("expected 0 competing caching vlog_generation activity for %s, got %q", key, got)
		}
	}

	// Verify Close() completes cleanly without deadlocking in db.wg.Wait() when flushLoop is skipped.
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup (Close): %v", err)
	}
	closed = true

	reopened, reopenCleanup, err := OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopenCleanup() }()
	for i := 0; i < numKeys; i++ {
		got, err := reopened.Get([]byte(fmt.Sprintf("e3/k/%05d", i)))
		if err != nil || !bytes.Equal(got, finalVal) {
			t.Fatalf("reopen Get(%d) mismatch: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestBgIndexVacuum_CoalescedDefaultAndExplicitOverride(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("background index vacuum disabled on windows")
	}

	// 1. Default BackgroundIndexVacuumInterval == 0 coalesces into bgStorageMaintainWorker.
	dbCoalesced, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open coalesced: %v", err)
	}
	if dbCoalesced.bgVac.Enabled() || !dbCoalesced.bgVac.coalesced.Load() {
		_ = dbCoalesced.Close()
		t.Fatalf("expected default bgVac coalesced=true enabled=false, got coalesced=%v enabled=%v",
			dbCoalesced.bgVac.coalesced.Load(), dbCoalesced.bgVac.Enabled())
	}
	_ = dbCoalesced.Close()

	// 2. Explicit BackgroundIndexVacuumInterval > 0 retains standalone bgIndexVacuumWorker.
	dbExplicit, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       time.Hour,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open explicit vacuum: %v", err)
	}
	if !dbExplicit.bgVac.Enabled() || dbExplicit.bgVac.coalesced.Load() {
		_ = dbExplicit.Close()
		t.Fatalf("expected explicit bgVac enabled=true coalesced=false, got enabled=%v coalesced=%v",
			dbExplicit.bgVac.Enabled(), dbExplicit.bgVac.coalesced.Load())
	}
	_ = dbExplicit.Close()

	// 3. Disabled BackgroundStorageCompactionInterval < 0 retains standalone bgIndexVacuumWorker.
	dbNoStorageCompact, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open storageCompact=-1: %v", err)
	}
	if !dbNoStorageCompact.bgVac.Enabled() || dbNoStorageCompact.bgVac.coalesced.Load() {
		_ = dbNoStorageCompact.Close()
		t.Fatalf("expected standalone bgVac when storageCompact=-1, got enabled=%v coalesced=%v",
			dbNoStorageCompact.bgVac.Enabled(), dbNoStorageCompact.bgVac.coalesced.Load())
	}
	_ = dbNoStorageCompact.Close()

	// 4. Explicit BackgroundIndexVacuum* threshold knobs (with Interval == 0) retain standalone bgIndexVacuumWorker.
	for _, tc := range []struct {
		name   string
		mutate func(*Options)
	}{
		{"SpanRatioPPM", func(o *Options) { o.BackgroundIndexVacuumSpanRatioPPM = 1_500_000 }},
		{"MaxBacklogSkips", func(o *Options) { o.BackgroundIndexVacuumMaxBacklogSkips = 5 }},
		{"FreelistReclaimableRatioPPM", func(o *Options) { o.BackgroundIndexVacuumFreelistReclaimableRatioPPM = 300_000 }},
		{"FreelistReclaimablePages", func(o *Options) { o.BackgroundIndexVacuumFreelistReclaimablePages = 128 }},
		{"CollectionRootSpanRatioPPM", func(o *Options) { o.BackgroundIndexVacuumCollectionRootSpanRatioPPM = 1_400_000 }},
		{"CollectionRootPages", func(o *Options) { o.BackgroundIndexVacuumCollectionRootPages = 32 }},
	} {
		opts := Options{
			Dir:                                 t.TempDir(),
			BackgroundStorageCompactionInterval: time.Hour,
		}
		tc.mutate(&opts)
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open explicit %s: %v", tc.name, err)
		}
		if !d.bgVac.Enabled() || d.bgVac.coalesced.Load() {
			_ = d.Close()
			t.Fatalf("%s: expected standalone bgVac (enabled=true coalesced=false), got enabled=%v coalesced=%v",
				tc.name, d.bgVac.Enabled(), d.bgVac.coalesced.Load())
		}
		_ = d.Close()
	}
}

func e3WaitParkedClean(t *testing.T, w *bgStorageMaintainWorker) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		w.stateMu.Lock()
		parked := w.hasCleanLatch && w.timerParked
		w.stateMu.Unlock()
		if parked && !w.inFlight.Load() {
			if s, r := w.startedRuns.Load(), w.runs.Load(); s != r {
				t.Fatalf("started_runs=%d != runs=%d while parked", s, r)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	w.stateMu.Lock()
	latched, timerParked := w.hasCleanLatch, w.timerParked
	w.stateMu.Unlock()
	t.Fatalf("timed out waiting for 0-Hz clean-latched park (hasCleanLatch=%v timerParked=%v runs=%d started=%d)",
		latched, timerParked, w.runs.Load(), w.startedRuns.Load())
}

func TestBgStorageMaintain_LateHookRegistrationAndDirtyNotifyWakeParkedZeroHzWorker(t *testing.T) {
	const interval = 25 * time.Millisecond
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundCheckpointInterval:        -1,
		BackgroundCheckpointIdleDuration:    -1,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: interval,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	e3WaitParkedClean(t, w)
	runsAtPark := w.runs.Load()
	time.Sleep(4 * interval)
	if got := w.runs.Load(); got != runsAtPark {
		t.Fatalf("expected 0 idle wakeups while parked at 0 Hz, runs %d -> %d", runsAtPark, got)
	}

	// 1. Late coordinator hook registration with zero post-registration writes must wake the parked worker.
	var coordDirty atomic.Bool
	coordDirty.Store(true)
	var coordRuns atomic.Int32
	unregCoord := db.backend.RegisterStorageMaintenanceCoordinatorHook("e3-late-coord", treedbdb.StorageMaintenanceCoordinatorHook{
		HasDirtyState: func() bool {
			return coordDirty.Load()
		},
		PlanCollectionMaintenance: func(_ context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			if coordDirty.Load() {
				return treedbdb.CollectionMaintenancePlan{StructuralDebt: true}, nil
			}
			return treedbdb.CollectionMaintenancePlan{}, nil
		},
		RunCollectionMaintenance: func(_ context.Context) (bool, error) {
			if coordDirty.CompareAndSwap(true, false) {
				coordRuns.Add(1)
				return true, nil
			}
			return false, nil
		},
	})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && coordRuns.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if coordRuns.Load() != 1 {
		t.Fatalf("expected late coordinator hook registration to wake 0-Hz worker without writes, coordRuns=%d", coordRuns.Load())
	}

	// Wait for worker to re-audit clean and park back at 0 Hz.
	e3WaitParkedClean(t, w)

	// 2. Flipping dirty state and calling NotifyStorageMaintenanceDirty() with zero writes must wake the parked worker.
	coordDirty.Store(true)
	db.backend.NotifyStorageMaintenanceDirty()
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && coordRuns.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if coordRuns.Load() != 2 {
		t.Fatalf("expected NotifyStorageMaintenanceDirty to wake 0-Hz worker without writes, coordRuns=%d", coordRuns.Load())
	}

	unregCoord()
	e3WaitParkedClean(t, w)

	// 3. Late legacy StorageMaintenanceHook registration must also wake the parked worker without writes.
	var legacyRuns atomic.Int32
	unregLegacy := db.backend.RegisterStorageMaintenanceHook("e3-late-legacy", func(_ context.Context) (bool, error) {
		return legacyRuns.Add(1) == 1, nil
	})
	defer unregLegacy()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && legacyRuns.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if legacyRuns.Load() < 1 {
		t.Fatalf("expected late legacy hook registration to wake 0-Hz worker without writes, legacyRuns=%d", legacyRuns.Load())
	}
	if s, r := w.startedRuns.Load(), w.runs.Load(); !w.inFlight.Load() && s != r {
		t.Fatalf("expected started_runs == runs at rest, got started=%d runs=%d", s, r)
	}
}

func TestDeferredVectorBuildMaintenance_FinalizeKicksExternalStorageMaintainWithExplicitVacuumInterval(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("background index vacuum disabled on windows")
	}
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundCheckpointInterval:        -1,
		BackgroundCheckpointIdleDuration:    -1,
		BackgroundIndexVacuumInterval:       time.Hour, // explicit > 0: bgVac.coalesced == false
		BackgroundStorageCompactionInterval: time.Hour, // 1h interval: relies strictly on Finalize kick
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if db.bgVac.coalesced.Load() {
		t.Fatal("expected bgVac.coalesced=false when BackgroundIndexVacuumInterval > 0")
	}
	if db.cached == nil || !db.cached.ExternalNonCOWStorageMaintenanceOwned() {
		t.Fatal("expected ExternalNonCOWStorageMaintenanceOwned() == true")
	}

	w := &db.bgStorageMaintain
	var debtPending atomic.Bool
	var compactCalls atomic.Int32
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 10 * time.Millisecond
	w.writeKickMaxWait = 20 * time.Millisecond
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		if debtPending.Load() {
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 256 << 20}},
				RemainingDebt: CompactStorageDebt{
					ValueLogGCSegments: 2,
					ValueLogGCBytes:    128 << 20,
				},
			}, nil
		}
		return CompactStorageStats{}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		debtPending.Store(false)
		compactCalls.Add(1)
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 256 << 20}},
			After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 128 << 20}},
			ValueLogGC: treedbdb.ValueLogGCStats{
				SegmentsEligible: 2,
				SegmentsDeleted:  2,
				BytesDeleted:     128 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Kick once while clean so the 1h worker latches clean and parks at 0 Hz.
	db.KickBackgroundStorageCompaction()
	e3WaitParkedClean(t, w)

	// Begin a deferred vector-build epoch.
	ctrl := db.DeferredVectorBuildMaintenance().Scoped()
	resID := ctrl.AdmitInsert(context.Background(), "vec_idx", 1)
	if resID == 0 || !ctrl.CommitInsert(resID) {
		t.Fatal("failed to start deferred vector-build epoch")
	}

	// Simulate value_vlog debt + write-kick threshold crossed during the deferred epoch.
	debtPending.Store(true)
	w.noteWriteActivity(4096, true, db.backend)
	if !w.deferredVectorBuildDeferred.Load() {
		t.Fatal("expected noteWriteActivity during deferred vector-build epoch to set deferredVectorBuildDeferred=true")
	}
	if compactCalls.Load() != 0 {
		t.Fatalf("expected 0 compactions while deferred vector-build epoch active, got %d", compactCalls.Load())
	}

	// Finalize must wake & kick bgStorageMaintainWorker even though bgVac.coalesced == false
	// and caching.FinalizeDeferredVectorBuildMaintenance returned nil without servicing non-COW vlog debt.
	if err := ctrl.Finalize(context.Background(), "vec_idx", 1, nil, nil); err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && compactCalls.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if compactCalls.Load() != 1 {
		t.Fatalf("expected Finalize to kick bgStorageMaintainWorker once (compactCalls=1), got %d", compactCalls.Load())
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && w.inFlight.Load() {
		time.Sleep(5 * time.Millisecond)
	}
	if s, r := w.startedRuns.Load(), w.runs.Load(); s != r {
		t.Fatalf("expected started_runs == runs (%d == %d) after Finalize kick", s, r)
	}

	// Subcase: stale deferred vector-build epoch (> 2*interval idle) expiring
	// inside noteWriteActivity must NOT self-deadlock on w.stateMu when
	// deferredVectorBuildActive triggers releaseDeferredVectorBuildVlogMaintenance -> wakeFromCleanLatch.
	db.KickBackgroundStorageCompaction()
	e3WaitParkedClean(t, w)

	resID2 := ctrl.AdmitInsert(context.Background(), "vec_idx", 2)
	if resID2 == 0 || !ctrl.CommitInsert(resID2) {
		t.Fatal("failed to start second deferred vector-build epoch")
	}
	curEpoch := db.bgVac.deferredVectorBuildEpoch.Load()
	if curEpoch == nil {
		t.Fatal("expected active deferredVectorBuildEpoch")
	}
	staleEpoch := &deferredVectorBuildEpoch{
		owner:        curEpoch.owner,
		index:        curEpoch.index,
		generation:   curEpoch.generation,
		accepted:     curEpoch.accepted,
		reservations: append([]uint64(nil), curEpoch.reservations...),
		lastActivity: time.Now().Add(-3 * time.Hour).UnixNano(),
	}
	if !db.bgVac.deferredVectorBuildEpoch.CompareAndSwap(curEpoch, staleEpoch) {
		t.Fatal("failed to backdate deferredVectorBuildEpoch.lastActivity")
	}

	debtPending.Store(true)
	noteDone := make(chan struct{})
	go func() {
		w.noteWriteActivity(4096, true, db.backend)
		close(noteDone)
	}()
	select {
	case <-noteDone:
	case <-time.After(3 * time.Second):
		t.Fatal("noteWriteActivity deadlocked expiring stale deferred vector-build epoch")
	}
	if db.bgVac.deferredVectorBuildEpoch.Load() != nil || db.bgVac.deferredVectorBuildExpired.Load() == 0 {
		t.Fatalf("expected stale deferred vector-build epoch to expire, epoch=%v expired=%d",
			db.bgVac.deferredVectorBuildEpoch.Load(), db.bgVac.deferredVectorBuildExpired.Load())
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && compactCalls.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if compactCalls.Load() != 2 {
		t.Fatalf("expected expired deferred vector-build epoch release to wake & compact (compactCalls=2), got %d", compactCalls.Load())
	}
}

func TestDeferredVectorBuildMaintenance_NoSpuriousKickOnIdleEndOrManualMaintenance(t *testing.T) {
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundCheckpointInterval:        -1,
		BackgroundCheckpointIdleDuration:    -1,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
		ResolvedProfile:                     treedbdb.ProfileNoWALFast,
		Durability:                          DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	var planCalls atomic.Int32
	w.stateMu.Lock()
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return CompactStorageStats{}, nil
	}
	w.stateMu.Unlock()

	db.KickBackgroundStorageCompaction()
	e3WaitParkedClean(t, w)
	runsBefore := w.runs.Load()
	plansBefore := planCalls.Load()

	// Manual maintenance paths (CompactIndex, ValueLogGC) call endDeferredVectorBuild()
	// and must not spuriously kick bgStorageMaintainWorker when no deferred work occurred.
	if err := db.CompactIndex(); err != nil {
		t.Fatalf("CompactIndex: %v", err)
	}
	if _, err := db.ValueLogGC(context.Background(), ValueLogGCOptions{Mode: ValueLogGCModeStrict}); err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}

	// Ending a deferred vector-build epoch with zero deferred maintenance work
	// must also not spuriously kick bgStorageMaintainWorker.
	ctrl := db.DeferredVectorBuildMaintenance().Scoped()
	resID := ctrl.AdmitInsert(context.Background(), "docs", 1)
	if resID == 0 || !ctrl.CommitInsert(resID) {
		t.Fatal("failed to start deferred vector-build epoch")
	}
	ctrl.End()

	time.Sleep(100 * time.Millisecond)
	if got := w.runs.Load(); got != runsBefore {
		t.Fatalf("spurious bgStorageMaintain runs after CompactIndex/ValueLogGC/End: got=%d want=%d", got, runsBefore)
	}
	if got := planCalls.Load(); got != plansBefore {
		t.Fatalf("spurious bgStorageMaintain plans after CompactIndex/ValueLogGC/End: got=%d want=%d", got, plansBefore)
	}
}

func TestBgStorageMaintain_AutonomousCompactStorageRespectsActiveDeferredVectorBuild(t *testing.T) {
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundCheckpointInterval:        -1,
		BackgroundCheckpointIdleDuration:    -1,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	ctrl := db.DeferredVectorBuildMaintenance().Scoped()
	var activatedDuringPlan atomic.Bool
	w.stateMu.Lock()
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		if activatedDuringPlan.CompareAndSwap(false, true) {
			// Simulate a foreground deferred vector-build epoch starting after
			// runOnceUnderLocks's entry check and before compactCore runs.
			resID := ctrl.AdmitInsert(context.Background(), "docs", 1)
			if resID == 0 || !ctrl.CommitInsert(resID) {
				return CompactStorageStats{}, errors.New("failed to start deferred epoch during plan")
			}
		}
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 256 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    128 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	acted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("runOnceMode: %v", err)
	}
	if acted {
		t.Fatal("expected autonomous pass to defer while deferred vector-build epoch is active")
	}
	if got := db.Stats()["treedb.bg_vacuum.deferred_vector_build.active"]; got != "true" {
		t.Fatalf("autonomous compactStorage cleared active deferred vector-build epoch: active=%q", got)
	}
	if !w.deferredVectorBuildDeferred.Load() {
		t.Fatal("expected deferredVectorBuildDeferred=true after autonomous compactStorage deferred")
	}
	if got := db.bgVac.deferredVectorBuildSkips.Load(); got == 0 {
		t.Fatalf("expected deferredVectorBuildSkips > 0, got %d", got)
	}

	// Ending the epoch after deferral must clear active state and kick the worker.
	runsBeforeEnd := w.runs.Load()
	w.stateMu.Lock()
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return CompactStorageStats{}, nil
	}
	w.stateMu.Unlock()
	ctrl.End()
	if got := db.Stats()["treedb.bg_vacuum.deferred_vector_build.active"]; got != "false" {
		t.Fatalf("expected deferred vector-build inactive after End, got %q", got)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && w.runs.Load() <= runsBeforeEnd {
		time.Sleep(5 * time.Millisecond)
	}
	if w.runs.Load() <= runsBeforeEnd {
		t.Fatalf("expected End() after deferral to kick bgStorageMaintainWorker: runs=%d before=%d", w.runs.Load(), runsBeforeEnd)
	}
}

func TestDeferredVectorBuildMaintenance_COWModeFinalizeKicksOnlyWhenDeferred(t *testing.T) {
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = time.Hour

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if db.cached == nil || !db.cached.COWMode() {
		t.Fatal("expected COWMode() == true for MemtableWorkloadSemantic")
	}
	if db.cached.ExternalNonCOWStorageMaintenanceOwned() {
		t.Fatal("expected ExternalNonCOWStorageMaintenanceOwned() == false in COW mode")
	}
	if got := db.Stats()["treedb.cache.memtable_mode"]; got != "cow_btree" {
		t.Fatalf("memtable_mode=%q want cow_btree", got)
	}

	w := &db.bgStorageMaintain
	var debtPending atomic.Bool
	var planCalls atomic.Int32
	var compactCalls atomic.Int32
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 10 * time.Millisecond
	w.writeKickMaxWait = 20 * time.Millisecond
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		if debtPending.Load() {
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 256 << 20}},
				RemainingDebt: CompactStorageDebt{
					ValueLogGCSegments: 2,
					ValueLogGCBytes:    128 << 20,
				},
			}, nil
		}
		return CompactStorageStats{}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		debtPending.Store(false)
		compactCalls.Add(1)
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "value_vlog", Bytes: 256 << 20}},
			After:  []CompactStorageUsage{{Name: "value_vlog", Bytes: 128 << 20}},
			ValueLogGC: treedbdb.ValueLogGCStats{
				SegmentsEligible: 2,
				SegmentsDeleted:  2,
				BytesDeleted:     128 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	db.KickBackgroundStorageCompaction()
	e3WaitParkedClean(t, w)

	// Subcase 1: Idle Finalize() in COW mode (wasDeferred == false) must NOT
	// spuriously kick bgStorageMaintainWorker.
	runsBeforeIdle := w.runs.Load()
	plansBeforeIdle := planCalls.Load()
	ctrl := db.DeferredVectorBuildMaintenance().Scoped()
	resID1 := ctrl.AdmitInsert(context.Background(), "vec_idx", 1)
	if resID1 == 0 || !ctrl.CommitInsert(resID1) {
		t.Fatal("failed to start idle COW deferred vector-build epoch")
	}
	if err := ctrl.Finalize(context.Background(), "vec_idx", 1, nil, nil); err != nil {
		t.Fatalf("idle COW Finalize: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := w.runs.Load(); got != runsBeforeIdle {
		t.Fatalf("spurious COW bgStorageMaintain runs after idle Finalize: got=%d want=%d", got, runsBeforeIdle)
	}
	if got := planCalls.Load(); got != plansBeforeIdle {
		t.Fatalf("spurious COW bgStorageMaintain plans after idle Finalize: got=%d want=%d", got, plansBeforeIdle)
	}

	// Subcase 2: Deferred Finalize() in COW mode (wasDeferred == true) MUST wake
	// and kick bgStorageMaintainWorker immediately on Finalize().
	resID2 := ctrl.AdmitInsert(context.Background(), "vec_idx", 2)
	if resID2 == 0 || !ctrl.CommitInsert(resID2) {
		t.Fatal("failed to start deferred COW vector-build epoch")
	}
	debtPending.Store(true)
	w.noteWriteActivity(4096, true, db.backend)
	if !w.deferredVectorBuildDeferred.Load() {
		t.Fatal("expected deferredVectorBuildDeferred=true during active COW vector-build epoch")
	}
	if compactCalls.Load() != 0 {
		t.Fatalf("expected 0 compactions while COW deferred vector-build epoch active, got %d", compactCalls.Load())
	}
	if err := ctrl.Finalize(context.Background(), "vec_idx", 2, nil, nil); err != nil {
		t.Fatalf("deferred COW Finalize: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && compactCalls.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if compactCalls.Load() != 1 {
		t.Fatalf("expected COW Finalize with wasDeferred=true to kick bgStorageMaintainWorker once, got compactCalls=%d", compactCalls.Load())
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && w.inFlight.Load() {
		time.Sleep(5 * time.Millisecond)
	}
	if s, r := w.startedRuns.Load(), w.runs.Load(); s != r {
		t.Fatalf("expected started_runs == runs (%d == %d) after COW Finalize kick", s, r)
	}
}
