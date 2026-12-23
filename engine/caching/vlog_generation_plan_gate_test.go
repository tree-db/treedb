package caching

import (
	"context"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type chunkPlanGateTestBackend struct {
	*rewriteBudgetRecordingBackend
	chunkPlanCalls   int
	segmentPlanCalls int
	chunkPlanResp    backenddb.ValueLogRewriteChunkPlan
}

func (b *chunkPlanGateTestBackend) ValueLogRewriteChunkPlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions, chunkBytes int64) (backenddb.ValueLogRewriteChunkPlan, error) {
	b.mu.Lock()
	b.chunkPlanCalls++
	resp := b.chunkPlanResp
	b.mu.Unlock()
	if resp.SegmentFallbackPossible || resp.ChunkBytes != 0 {
		return resp, nil
	}
	return b.rewriteBudgetRecordingBackend.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
}

func (b *chunkPlanGateTestBackend) ValueLogRewritePlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	b.mu.Lock()
	b.segmentPlanCalls++
	b.mu.Unlock()
	return b.rewriteBudgetRecordingBackend.ValueLogRewritePlan(ctx, opts)
}

func newChunkPlanGateTestDB(t *testing.T) (*DB, *chunkPlanGateTestBackend) {
	t.Helper()
	dir := t.TempDir()
	rawBackend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	rec := &rewriteBudgetRecordingBackend{DB: rawBackend}
	backend := &chunkPlanGateTestBackend{rewriteBudgetRecordingBackend: rec}
	db, err := Open(dir, backend, Options{
		AllowUnsafe:                             true,
		DisableWAL:                              true,
		JournalLanes:                            1,
		ValueLogGenerationPolicy:                uint8(backenddb.ValueLogGenerationHotWarmCold),
		ValueLogGenerationHotSegmentTargetBytes: 1,
		ValueLogRewriteTriggerStaleRatioPPM:     100_000,
	})
	if err != nil {
		_ = rawBackend.Close()
		t.Fatalf("open caching db: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close caching db: %v", err)
		}
	})
	db.valueLogMu.Lock()
	if db.valueLogRetain == nil {
		db.valueLogRetain = make(map[string]struct{})
	}
	if db.externalVlogClosedSizes == nil {
		db.externalVlogClosedSizes = make(map[string]int64)
	}
	db.valueLogRetain["dummy-seg"] = struct{}{}
	db.externalVlogClosedSizes["dummy-seg"] = 1 << 20
	db.valueLogMu.Unlock()
	db.valueLogRetainedClosedBytes.Store(1 << 20)
	db.vlogGenerationRewriteBudgetTokensBytes.Store(1 << 20)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	forceVlogMaintenanceIdle(db)
	return db, backend
}

func TestVlogGenerationMaintenance_AutomaticPlanYieldsToProcessGate(t *testing.T) {
	db, backend := newChunkPlanGateTestDB(t)

	// Hold the process-wide gate simulating another repository running
	// non-COW leaf GC/pack or ValueLogRewriteChunkPlan.
	if !tryAcquireNonCOWLeafMaintenanceGate() {
		t.Fatal("expected process gate initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			releaseNonCOWLeafMaintenanceGate()
		}
	}()

	// Both periodic and automatic callers must yield without stamping lastPlan
	// or leaking vlogGenerationMaintenanceActive.
	for _, opts := range []vlogGenerationMaintenanceOptions{
		{periodic: true},
		{automatic: true, bypassQuiet: true, skipCheckpoint: true},
	} {
		db.maybeRunVlogGenerationMaintenanceWithOptions(false, opts)
		if db.vlogGenerationMaintenanceActive.Load() {
			t.Fatalf("vlogGenerationMaintenanceActive leaked for opts=%+v", opts)
		}
		if got := db.vlogGenerationLastRewritePlanUnixNano.Load(); got != 0 {
			t.Fatalf("gate skip stamped lastPlan=%d for opts=%+v", got, opts)
		}
	}
	if got := db.vlogGenerationMaintenanceSkipPreCheckpoint.Load(); got != 0 {
		t.Fatalf("unexpected pre-checkpoint skip=%d", got)
	}
	if got := db.vlogGenerationMaintenanceSkipQuiet.Load(); got != 0 {
		t.Fatalf("unexpected quiet skip=%d", got)
	}
	backend.mu.Lock()
	calls := backend.chunkPlanCalls
	backend.mu.Unlock()
	if calls != 0 {
		t.Fatalf("chunkPlanCalls=%d while gate held, want 0", calls)
	}

	// Non-automatic explicit callers bypass the automatic process gate.
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	backend.mu.Lock()
	calls = backend.chunkPlanCalls
	backend.mu.Unlock()
	if calls != 1 {
		t.Fatalf("explicit non-automatic chunkPlanCalls=%d while gate held, want 1", calls)
	}

	// Once released, the next automatic periodic tick proceeds immediately.
	releaseNonCOWLeafMaintenanceGate()
	gateHeld = false
	db.vlogGenerationLastRewritePlanUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{periodic: true})
	backend.mu.Lock()
	calls = backend.chunkPlanCalls
	backend.mu.Unlock()
	if calls != 2 {
		t.Fatalf("after gate release chunkPlanCalls=%d, want 2", calls)
	}

	// Also verify fallback ValueLogRewritePlan acquires the same process gate
	// for automatic periodic calls without leaking the gate or slot.
	db.vlogGenerationLastRewritePlanUnixNano.Store(0)
	backend.mu.Lock()
	backend.chunkPlanResp = backenddb.ValueLogRewriteChunkPlan{
		ChunkBytes:              1 << 20,
		SegmentFallbackPossible: true,
	}
	backend.mu.Unlock()
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{periodic: true})
	backend.mu.Lock()
	segCalls := backend.segmentPlanCalls
	backend.mu.Unlock()
	if segCalls != 1 {
		t.Fatalf("expected fallback segment plan to run when gate free, got=%d", segCalls)
	}
	if !tryAcquireNonCOWLeafMaintenanceGate() {
		t.Fatal("process gate leaked after automatic chunk+segment planning")
	}
	releaseNonCOWLeafMaintenanceGate()
}
