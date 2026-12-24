package caching

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

func openRewriteCoalesceTestDB(t *testing.T, dir string, backend BackendDB) (*DB, func()) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	return openRewriteQueueTestDB(t, dir, backend)
}

func TestVlogGenerationRewriteLedgerChunk_PreservesCoalesceGroup(t *testing.T) {
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	c1 := backenddb.ValueLogRewritePlanSegment{
		FileID:       id1,
		BytesTotal:   100 << 10,
		BytesLive:    100 << 10,
		CoalesceOnly: true,
	}
	c2 := backenddb.ValueLogRewritePlanSegment{
		FileID:       id2,
		BytesTotal:   100 << 10,
		BytesLive:    100 << 10,
		CoalesceOnly: true,
	}
	stale := backenddb.ValueLogRewritePlanSegment{
		FileID:     1,
		BytesTotal: 100 << 10,
		BytesLive:  40 << 10,
		BytesStale: 60 << 10,
		StaleRatio: 0.60,
	}

	// Default one-segment execution cap must defer CoalesceOnly peers rather
	// than executing a standalone singleton rewrite.
	if got := vlogGenerationRewriteLedgerChunk([]backenddb.ValueLogRewritePlanSegment{c1, c2}, 1, 0); len(got) != 0 {
		t.Fatalf("maxSegments=1 expected CoalesceOnly pair deferred, got=%v", got)
	}

	// Byte budget fitting only one peer must also defer both.
	if got := vlogGenerationRewriteLedgerChunk([]backenddb.ValueLogRewritePlanSegment{c1, c2}, 2, 150<<10); len(got) != 0 {
		t.Fatalf("tight byte budget expected CoalesceOnly pair deferred, got=%v", got)
	}

	// Sufficient segment and byte budget admits both peers together.
	gotPair := vlogGenerationRewriteLedgerChunk([]backenddb.ValueLogRewritePlanSegment{c1, c2}, 2, 200<<10)
	if len(gotPair) != 2 || gotPair[0] != c1.FileID || gotPair[1] != c2.FileID {
		t.Fatalf("budget=200KiB expected both CoalesceOnly peers [%d %d], got=%v", c1.FileID, c2.FileID, gotPair)
	}
	gotUnlimited := vlogGenerationRewriteLedgerChunk([]backenddb.ValueLogRewritePlanSegment{c1, c2}, 2, 0)
	if len(gotUnlimited) != 2 {
		t.Fatalf("unlimited budget expected both CoalesceOnly peers, got=%v", gotUnlimited)
	}

	// Mixed queue with maxSegments=2 admits stale reclaim only (never strands 1 CoalesceOnly).
	gotMixed2 := vlogGenerationRewriteLedgerChunk([]backenddb.ValueLogRewritePlanSegment{c1, stale, c2}, 2, 0)
	if len(gotMixed2) != 1 || gotMixed2[0] != stale.FileID {
		t.Fatalf("mixed maxSegments=2 expected [%d], got=%v", stale.FileID, gotMixed2)
	}

	// Mixed queue with maxSegments=3 admits stale reclaim plus both CoalesceOnly peers.
	gotMixed3 := vlogGenerationRewriteLedgerChunk([]backenddb.ValueLogRewritePlanSegment{c1, stale, c2}, 3, 0)
	if len(gotMixed3) != 3 || gotMixed3[0] != stale.FileID {
		t.Fatalf("mixed maxSegments=3 expected stale + both CoalesceOnly peers, got=%v", gotMixed3)
	}

	// Stabilization preserves CoalesceOnly metadata across staging passes.
	stabilized := stableVlogGenerationRewriteLedgerSegments(
		[]backenddb.ValueLogRewritePlanSegment{c1, c2},
		[]backenddb.ValueLogRewritePlanSegment{c1, c2},
	)
	if len(stabilized) != 2 || !stabilized[0].CoalesceOnly || !stabilized[1].CoalesceOnly {
		t.Fatalf("expected CoalesceOnly preserved after stabilization, got=%+v", stabilized)
	}
}

func TestFilterVlogGenerationRewriteLedgerByQuality_PreservesCoalescePair(t *testing.T) {
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	c1 := backenddb.ValueLogRewritePlanSegment{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true}
	c2 := backenddb.ValueLogRewritePlanSegment{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true}
	lowStale := backenddb.ValueLogRewritePlanSegment{FileID: 12, BytesTotal: 64, BytesLive: 40, BytesStale: 24, StaleRatio: 0.375}
	highStale := backenddb.ValueLogRewritePlanSegment{FileID: 11, BytesTotal: 64, BytesLive: 16, BytesStale: 48, StaleRatio: 0.75}

	// Pair of fully-live CoalesceOnly peers must survive stale-ratio/byte filtering.
	gotPair := filterVlogGenerationRewriteLedgerByQuality([]backenddb.ValueLogRewritePlanSegment{c1, lowStale, highStale, c2}, 0.5, 1)
	if got := vlogGenerationRewriteLedgerIDs(gotPair); len(got) != 3 || got[0] != id1 || got[1] != 11 || got[2] != id2 {
		t.Fatalf("filtered pair ids=%v want [%d 11 %d]", got, id1, id2)
	}

	// Lone singleton CoalesceOnly segment must be dropped rather than retained alone.
	gotSingleton := filterVlogGenerationRewriteLedgerByQuality([]backenddb.ValueLogRewritePlanSegment{c1, highStale}, 0.5, 1)
	if got := vlogGenerationRewriteLedgerIDs(gotSingleton); len(got) != 1 || got[0] != 11 {
		t.Fatalf("filtered singleton ids=%v want [11]", got)
	}
}

func TestVlogGenerationRewritePlanner_UsesWarmSegmentTarget(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{DB: backend}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, recorder)
	t.Cleanup(cleanup)

	const warmTarget = int64(1 << 20) // 1 MiB -> half-target is 512 KiB
	db.valueLogGenerationWarmTarget = warmTarget
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Drive the cached maintenance planner and confirm it forwards warmTarget.
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{})
	recorder.mu.Lock()
	capturedOpts := recorder.planOpts
	planCalls := recorder.planCalls
	recorder.mu.Unlock()
	if planCalls == 0 {
		t.Fatalf("expected cached maintenance planner to invoke ValueLogRewritePlan")
	}
	if capturedOpts.MaxSegmentBytes != warmTarget {
		t.Fatalf("planner MaxSegmentBytes=%d want warmTarget=%d", capturedOpts.MaxSegmentBytes, warmTarget)
	}

	// Verify the second (pre-rewrite) planning path also forwards warmTarget
	// when running against a real backend with two 600 KiB lane-253 segments.
	segDir := backenddb.ValueLogDirPath(dir)
	for seq := uint32(1); seq <= 3; seq++ {
		sz := int64(600 << 10)
		if seq == 3 {
			sz = 64 << 10
		}
		p := filepath.Join(segDir, fmt.Sprintf("value-l253-%06d.log", seq))
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		if err := os.Truncate(p, sz); err != nil {
			t.Fatalf("truncate %s: %v", p, err)
		}
	}
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	plan, err := backend.ValueLogRewritePlan(context.Background(), capturedOpts)
	if err != nil {
		t.Fatalf("ValueLogRewritePlan with captured opts: %v", err)
	}
	if plan.SegmentsSelected != 0 {
		t.Fatalf("expected 600 KiB lane-253 peers > warmTarget/2 not selected, got=%v", plan.SourceFileIDs)
	}
}

func TestSaveLoadValueLogGenerationRewriteState_PreservesCoalesceOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vlog_generation_state.json")
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	inLedger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true},
		{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true},
	}
	if err := saveValueLogGenerationRewriteState(path, []uint32{id1, id2}, inLedger, nil, 0, nil, nil, false, 0); err != nil {
		t.Fatalf("saveValueLogGenerationRewriteState: %v", err)
	}
	_, loadedLedger, _, _, _, _, _, _, err := loadValueLogGenerationRewriteState(path)
	if err != nil {
		t.Fatalf("loadValueLogGenerationRewriteState: %v", err)
	}
	if len(loadedLedger) != 2 {
		t.Fatalf("loadedLedger len=%d want 2", len(loadedLedger))
	}
	for i, seg := range loadedLedger {
		if !seg.CoalesceOnly {
			t.Fatalf("loadedLedger[%d] (file=%d) lost CoalesceOnly flag: %+v", i, seg.FileID, seg)
		}
	}
	filtered := filterVlogGenerationRewriteLedgerByQuality(loadedLedger, 0.50, 1)
	if len(filtered) != 2 {
		t.Fatalf("expected reloaded CoalesceOnly pair to survive quality filter, got=%+v", filtered)
	}
	if got := vlogGenerationRewriteLedgerChunk(filtered, 1, 0); len(got) != 0 {
		t.Fatalf("expected reloaded CoalesceOnly pair deferred at maxSegments=1, got=%v", got)
	}
	if got := vlogGenerationRewriteLedgerChunk(filtered, 2, 0); len(got) != 2 {
		t.Fatalf("expected reloaded CoalesceOnly pair admitted together at maxSegments=2, got=%v", got)
	}
}

func TestVlogGenerationRewriteLedgerChunk_SkewedCoalesceRespectsResumeBudget(t *testing.T) {
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	id5, err := valuelog.EncodeFileID(253, 5)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 5): %v", err)
	}
	c5 := backenddb.ValueLogRewritePlanSegment{FileID: id5, BytesTotal: 5 << 20, BytesLive: 5 << 20, CoalesceOnly: true}
	c1a := backenddb.ValueLogRewritePlanSegment{FileID: id1, BytesTotal: 1 << 20, BytesLive: 1 << 20, CoalesceOnly: true}
	c1b := backenddb.ValueLogRewritePlanSegment{FileID: id2, BytesTotal: 1 << 20, BytesLive: 1 << 20, CoalesceOnly: true}

	// Queued resume passes budgetLiveBytes=0 (so ordinary stale debt keeps
	// partial-copy behavior) and coalesceBudgetBytes=5 MiB. The two 1 MiB
	// peers must be picked together rather than selecting the 5 MiB peer first.
	got := vlogGenerationRewriteLedgerChunkWithPenaltyAndCoalesceBudget(
		[]backenddb.ValueLogRewritePlanSegment{c5, c1a, c1b},
		nil,
		nil,
		2,
		0,
		5<<20,
	)
	if len(got) != 2 || got[0] != id1 || got[1] != id2 {
		t.Fatalf("skewed resume got=%v want [%d %d] (not oversized 5 MiB peer %d)", got, id1, id2, id5)
	}

	// With ordinary stale debt consuming the token budget, ordinary stale debt
	// still runs (partial-copy preserved) while CoalesceOnly peers defer.
	stale10 := backenddb.ValueLogRewritePlanSegment{FileID: 10, BytesTotal: 12 << 20, BytesLive: 10 << 20, BytesStale: 2 << 20, StaleRatio: 1.0 / 6.0}
	gotMixed := vlogGenerationRewriteLedgerChunkWithPenaltyAndCoalesceBudget(
		[]backenddb.ValueLogRewritePlanSegment{stale10, c1a, c1b},
		nil,
		nil,
		3,
		0,
		5<<20,
	)
	if len(gotMixed) != 1 || gotMixed[0] != stale10.FileID {
		t.Fatalf("mixed resume got=%v want [%d] (ordinary stale debt only)", gotMixed, stale10.FileID)
	}
}

type chunkEmptyThenSegmentCoalesceBackend struct {
	*backenddb.DB
	chunkCalls      int
	chunkAgeBlocks  bool
	chunkNoFallback bool
	chunkPlanErr    error
	chunkPlanFn     func(chunkBytes int64) backenddb.ValueLogRewriteChunkPlan
	segmentCalls    int
	lastSegCtxHasDL bool
	lastSegOpts     backenddb.ValueLogRewriteOnlineOptions
	segPlanErr      error
	segPlan         backenddb.ValueLogRewritePlan
	segPlanFn       func() backenddb.ValueLogRewritePlan
	rewriteMu       sync.Mutex
	rewriteCalls    int
	rewriteErr      error
	rewriteAborted  bool
	rewriteStats    backenddb.ValueLogRewriteStats
	rewriteStatsSet bool
	lastRewrite     backenddb.ValueLogRewriteOnlineOptions
	// retryRelease, when non-nil, parks any background retry after the first
	// rewrite call until closed. Callers must close retryRelease before
	// cleanup() (db.Close()) so db.wg.Wait() cannot deadlock (e.g. via a LIFO
	// t.Cleanup registered after t.Cleanup(cleanup)).
	retryRelease <-chan struct{}
}

func (b *chunkEmptyThenSegmentCoalesceBackend) getRewriteCalls() int {
	b.rewriteMu.Lock()
	defer b.rewriteMu.Unlock()
	return b.rewriteCalls
}

func (b *chunkEmptyThenSegmentCoalesceBackend) ValueLogRewriteChunkPlan(_ context.Context, _ backenddb.ValueLogRewriteOnlineOptions, chunkBytes int64) (backenddb.ValueLogRewriteChunkPlan, error) {
	b.chunkCalls++
	if b.chunkPlanErr != nil {
		return backenddb.ValueLogRewriteChunkPlan{}, b.chunkPlanErr
	}
	if b.chunkPlanFn != nil {
		return b.chunkPlanFn(chunkBytes), nil
	}
	plan := backenddb.ValueLogRewriteChunkPlan{
		ChunkBytes:              chunkBytes,
		SegmentFallbackPossible: !b.chunkNoFallback,
	}
	if b.chunkAgeBlocks {
		plan.AgeBlockedChunks = 1
		plan.AgeBlockedMinRemainingAge = time.Minute
	}
	return plan, nil
}

func (b *chunkEmptyThenSegmentCoalesceBackend) ValueLogRewritePlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	b.segmentCalls++
	b.lastSegOpts = opts
	_, b.lastSegCtxHasDL = ctx.Deadline()
	if b.segPlanErr != nil {
		return backenddb.ValueLogRewritePlan{}, b.segPlanErr
	}
	if b.segPlanFn != nil {
		return b.segPlanFn(), nil
	}
	return b.segPlan, nil
}

func (b *chunkEmptyThenSegmentCoalesceBackend) ValueLogRewriteOnline(_ context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error) {
	b.rewriteMu.Lock()
	if b.rewriteCalls >= 1 && b.retryRelease != nil {
		release := b.retryRelease
		b.rewriteMu.Unlock()
		<-release
		return backenddb.ValueLogRewriteStats{}, nil
	}
	b.rewriteCalls++
	b.lastRewrite = opts
	rewriteStatsSet := b.rewriteStatsSet
	st := b.rewriteStats
	rewriteErr := b.rewriteErr
	rewriteAborted := b.rewriteAborted
	b.rewriteMu.Unlock()
	if rewriteStatsSet {
		if st.SourceSegmentsRequested == 0 {
			st.SourceSegmentsRequested = len(opts.SourceFileIDs)
		}
		if rewriteErr != nil {
			return st, rewriteErr
		}
		return st, nil
	}
	if rewriteErr != nil {
		return backenddb.ValueLogRewriteStats{}, rewriteErr
	}
	if rewriteAborted {
		return backenddb.ValueLogRewriteStats{
			SourceSegmentsRequested:      len(opts.SourceFileIDs),
			SegmentCountReductionAborted: true,
		}, nil
	}
	return backenddb.ValueLogRewriteStats{
		RecordsCopied:           len(opts.SourceFileIDs),
		SourceSegmentsRequested: len(opts.SourceFileIDs),
	}, nil
}

func TestVlogGenerationRewrite_ChunkPlannerEmptyFallsBackToCoalescePlan(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{id1, id2},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true},
				{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	const warmTarget = int64(1 << 20)
	db.valueLogGenerationWarmTarget = warmTarget
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.chunkCalls != 1 {
		t.Fatalf("expected chunk planner called once, got=%d", stub.chunkCalls)
	}
	if stub.segmentCalls != 1 {
		t.Fatalf("expected empty chunk plan to fall back to segment planner once, got=%d", stub.segmentCalls)
	}
	if stub.lastSegOpts.MaxSegmentBytes != warmTarget {
		t.Fatalf("fallback segment plan MaxSegmentBytes=%d want %d", stub.lastSegOpts.MaxSegmentBytes, warmTarget)
	}
	ledger, _ := db.currentVlogGenerationRewriteLedger()
	if len(ledger) != 2 || !ledger[0].CoalesceOnly || !ledger[1].CoalesceOnly {
		t.Fatalf("expected coalescing pair persisted after fallback plan, got=%+v", ledger)
	}
	if stub.rewriteCalls != 0 {
		t.Fatalf("expected first observation to stage without rewriting, got=%d calls", stub.rewriteCalls)
	}

	// Second (stage-confirm) pass: chunk planner is still empty, so confirmation
	// must fall back to the segment planner and execute both CoalesceOnly peers together.
	// Reset lastRewrite timestamp (pass 1 stamped it before returning on stage-only)
	// to simulate confirmation firing after vlogGenerationRewriteMinInterval.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.chunkCalls != 2 {
		t.Fatalf("expected chunk planner called on confirm pass, got=%d", stub.chunkCalls)
	}
	if stub.segmentCalls != 2 {
		t.Fatalf("expected segment planner fallback on confirm pass, got=%d", stub.segmentCalls)
	}
	if stub.rewriteCalls != 1 {
		t.Fatalf("expected coalescing pair executed on confirm pass, got=%d rewrite calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != id1 || got[1] != id2 {
		t.Fatalf("expected both peers [%d %d] passed to ValueLogRewriteOnline, got=%v", id1, id2, got)
	}
}

func TestVlogGenerationRewrite_DeferredCoalesceOnlyQueueDoesNotBlockFreshStaleDebt(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	staleID := uint32(99)
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{staleID},
			SegmentsSelected:   1,
			SelectedBytesTotal: 100 << 10,
			SelectedBytesLive:  40 << 10,
			SelectedBytesStale: 60 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: staleID, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)
	coalesceLedger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true},
		{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true},
	}
	if err := db.setVlogGenerationRewriteLedger(coalesceLedger); err != nil {
		t.Fatalf("seed coalesce ledger: %v", err)
	}

	// Non-automatic queue retry caps a 2-entry queue at maxSegments=1; it must
	// clear the unrunnable CoalesceOnly ledger rather than stranding it forever.
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: false,
		debugSource:    "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("expected 0 singleton rewrites on unrunnable CoalesceOnly pair, got=%d (%v)", stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
	}
	if afterLedger, _ := db.currentVlogGenerationRewriteLedger(); len(afterLedger) != 0 {
		t.Fatalf("expected unrunnable CoalesceOnly-only ledger cleared, got=%+v", afterLedger)
	}

	// Next maintenance pass must run fresh planning and execute the stale segment.
	db.vlogGenerationLastRewritePlanUnixNano.Store(0)
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: false,
	})
	if stub.segmentCalls == 0 {
		t.Fatalf("expected fresh planning after clearing unrunnable CoalesceOnly ledger")
	}
	if stub.rewriteCalls != 1 || len(stub.lastRewrite.SourceFileIDs) != 1 || stub.lastRewrite.SourceFileIDs[0] != staleID {
		t.Fatalf("expected stale segment %d rewritten on fresh pass, calls=%d ids=%v", staleID, stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
	}
}

func TestMixedStaleAndCoalescePeerPreservedAcrossFilterAndBatching(t *testing.T) {
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	staleA := backenddb.ValueLogRewritePlanSegment{
		FileID:       idA,
		BytesTotal:   100 << 10,
		BytesLive:    50 << 10,
		BytesStale:   50 << 10,
		StaleRatio:   0.50,
		CoalescePeer: true,
	}
	liveB := backenddb.ValueLogRewritePlanSegment{
		FileID:       idB,
		BytesTotal:   100 << 10,
		BytesLive:    100 << 10,
		CoalesceOnly: true,
		CoalescePeer: true,
	}
	unrelated := backenddb.ValueLogRewritePlanSegment{
		FileID:     7,
		BytesTotal: 100 << 10,
		BytesLive:  40 << 10,
		BytesStale: 60 << 10,
		StaleRatio: 0.60,
	}

	// Save/load round-trip preserves both CoalescePeer and CoalesceOnly.
	path := filepath.Join(t.TempDir(), "vlog_generation_state.json")
	if err := saveValueLogGenerationRewriteState(path, []uint32{idA, idB}, []backenddb.ValueLogRewritePlanSegment{staleA, liveB}, nil, 0, nil, nil, false, 0); err != nil {
		t.Fatalf("saveValueLogGenerationRewriteState: %v", err)
	}
	_, reloaded, _, _, _, _, _, _, err := loadValueLogGenerationRewriteState(path)
	if err != nil {
		t.Fatalf("loadValueLogGenerationRewriteState: %v", err)
	}
	if len(reloaded) != 2 || !reloaded[0].CoalescePeer || reloaded[0].CoalesceOnly || !reloaded[1].CoalescePeer || !reloaded[1].CoalesceOnly {
		t.Fatalf("unexpected reloaded mixed metadata: %+v", reloaded)
	}

	// Quality filter retains both A (stale peer) and B (fully-live CoalesceOnly peer).
	filtered := filterVlogGenerationRewriteLedgerByQuality(reloaded, 0.40, 1)
	if got := vlogGenerationRewriteLedgerIDs(filtered); len(got) != 2 || got[0] != idA || got[1] != idB {
		t.Fatalf("expected mixed pair [%d %d] retained, got=%v", idA, idB, got)
	}

	// Chunker executes both together with capacity for 2, or A alone with cap=1.
	got2 := vlogGenerationRewriteLedgerChunkWithPenaltyAndCoalesceBudget(filtered, nil, nil, 2, 0, 500<<10)
	if len(got2) != 2 || got2[0] != idA || got2[1] != idB {
		t.Fatalf("expected mixed pair [%d %d] admitted together, got=%v", idA, idB, got2)
	}
	got1 := vlogGenerationRewriteLedgerChunkWithPenaltyAndCoalesceBudget(filtered, nil, nil, 1, 0, 500<<10)
	if len(got1) != 1 || got1[0] != idA {
		t.Fatalf("expected maxSegments=1 to run stale A only [%d], got=%v", idA, got1)
	}

	// If stale peer A fails the quality filter, lone B must be dropped too.
	filteredFail := filterVlogGenerationRewriteLedgerByQuality([]backenddb.ValueLogRewritePlanSegment{staleA, liveB}, 0.80, 1)
	if len(filteredFail) != 0 {
		t.Fatalf("expected lone B dropped when peer A fails quality filter, got=%+v", filteredFail)
	}

	// Unrelated stale segment (CoalescePeer=false) must NOT satisfy B's peer requirement.
	filteredUnrel := filterVlogGenerationRewriteLedgerByQuality([]backenddb.ValueLogRewritePlanSegment{unrelated, liveB}, 0.40, 1)
	if got := vlogGenerationRewriteLedgerIDs(filteredUnrel); len(got) != 1 || got[0] != unrelated.FileID {
		t.Fatalf("expected unrelated stale segment only [%d], got=%v", unrelated.FileID, got)
	}
	gotUnrel := vlogGenerationRewriteLedgerChunkWithPenaltyAndCoalesceBudget([]backenddb.ValueLogRewritePlanSegment{unrelated, liveB}, nil, nil, 2, 0, 500<<10)
	if len(gotUnrel) != 1 || gotUnrel[0] != unrelated.FileID {
		t.Fatalf("expected chunker not to pair unrelated stale segment with B, got=%v", gotUnrel)
	}
}

func TestVlogGenerationRewrite_AgeBlockedChunkPlanStillChecksMatureCoalescePeers(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB:             backend,
		chunkAgeBlocks: true,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{id1, id2},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 1 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteMinSegmentAge = time.Minute
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: chunk plan is empty with AgeBlockedChunks=1, but segment fallback
	// must still discover and stage the two mature coalescing peers.
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.chunkCalls != 1 || stub.segmentCalls != 1 {
		t.Fatalf("expected both chunk and segment planner called on pass 1, chunk=%d seg=%d", stub.chunkCalls, stub.segmentCalls)
	}
	ledger, _ := db.currentVlogGenerationRewriteLedger()
	if len(ledger) != 2 {
		t.Fatalf("expected mature coalescing pair staged despite unrelated young chunk, got=%+v", ledger)
	}

	// Pass 2 (confirm): chunk plan is still empty+age-blocked, but confirm must
	// still fall back and execute both mature coalescing peers together.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("expected mature coalescing pair executed on confirm pass despite young chunk, got=%d calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != id1 || got[1] != id2 {
		t.Fatalf("expected both peers [%d %d] rewritten, got=%v", id1, id2, got)
	}
}

func TestVlogGenerationRewrite_EmptyChunkPlanWithoutFallbackSkipsSegmentPlan(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB:              backend,
		chunkNoFallback: true,
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 1 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.chunkCalls != 1 {
		t.Fatalf("expected chunk planner called once, got=%d", stub.chunkCalls)
	}
	if stub.segmentCalls != 0 {
		t.Fatalf("expected redundant segment fallback skipped when SegmentFallbackPossible=false, got=%d calls", stub.segmentCalls)
	}
}

func TestVlogGenerationRewrite_OrdinaryStaleSegmentFallbackConfirmsAndExecutes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	staleID := uint32(42)
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{staleID},
			SegmentsSelected:   1,
			SelectedBytesTotal: 100 << 10,
			SelectedBytesLive:  50 << 10,
			SelectedBytesStale: 50 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: staleID, BytesTotal: 100 << 10, BytesLive: 50 << 10, BytesStale: 50 << 10, StaleRatio: 0.50},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 1 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: empty chunk plan with SegmentFallbackPossible=true falls back to
	// segment planner and stages ordinary stale segment (not CoalesceOnly).
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.chunkCalls != 1 || stub.segmentCalls != 1 {
		t.Fatalf("pass 1 expected chunk=1 seg=1, got chunk=%d seg=%d", stub.chunkCalls, stub.segmentCalls)
	}
	if !stub.lastSegCtxHasDL {
		t.Fatalf("expected fallback segment plan to reuse caller planning context deadline")
	}
	if stub.rewriteCalls != 0 {
		t.Fatalf("expected pass 1 to stage without rewriting, got=%d calls", stub.rewriteCalls)
	}

	// Pass 2 (confirm): staged segment ledger (no chunk ledger) must re-run
	// segment planner fallback, confirm, and execute the ordinary stale segment.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.chunkCalls != 2 || stub.segmentCalls != 2 {
		t.Fatalf("pass 2 expected chunk=2 seg=2, got chunk=%d seg=%d", stub.chunkCalls, stub.segmentCalls)
	}
	if stub.rewriteCalls != 1 || len(stub.lastRewrite.SourceFileIDs) != 1 || stub.lastRewrite.SourceFileIDs[0] != staleID {
		t.Fatalf("expected ordinary stale segment %d executed on confirm pass, calls=%d ids=%v", staleID, stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
	}
}

func TestVlogGenerationRewrite_DisjointCoalesceGroupRestagesAndConfirms(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	big1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	big2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	small1, err := valuelog.EncodeFileID(253, 3)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 3): %v", err)
	}
	small2, err := valuelog.EncodeFileID(253, 4)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 4): %v", err)
	}

	bigPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{big1, big2},
		SegmentsSelected:   2,
		SelectedBytesTotal: 2 << 20,
		SelectedBytesLive:  2 << 20,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: big1, BytesTotal: 1 << 20, BytesLive: 1 << 20, CoalesceOnly: true, CoalescePeer: true},
			{FileID: big2, BytesTotal: 1 << 20, BytesLive: 1 << 20, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	smallPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{small1, small2},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: small1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: small2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	call := 0
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlanFn: func() backenddb.ValueLogRewritePlan {
			call++
			if call == 1 {
				return bigPlan
			}
			return smallPlan
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: stages the two 1 MiB peers.
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != big1 || ledger[1].FileID != big2 {
		t.Fatalf("pass 1 expected big pair staged, got=%+v", ledger)
	}

	// Pass 2 (confirm) with an active global rewrite trigger (shouldRewrite=true):
	// returns disjoint 100 KiB pair -> must restage it and NOT execute immediately.
	db.valueLogRewriteTriggerBytes = 1
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("pass 2 expected restage without rewriting disjoint pair even with global trigger active, got=%d calls", stub.rewriteCalls)
	}
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != small1 || ledger[1].FileID != small2 {
		t.Fatalf("pass 2 expected staged ledger replaced with small pair [%d %d], got=%+v", small1, small2, ledger)
	}

	// Pass 3 (confirm): confirms and executes the replacement 100 KiB pair.
	db.valueLogRewriteTriggerBytes = 0
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 3 expected replacement pair executed, got=%d calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != small1 || got[1] != small2 {
		t.Fatalf("pass 3 expected [%d %d] rewritten, got=%v", small1, small2, got)
	}
}

func TestVlogGenerationRewrite_DisjointChunkPlanRestagesStagedSegmentPairAndConfirms(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	staleChunkFileID := uint32(77)

	chunkCalls := 0
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		chunkPlanFn: func(chunkBytes int64) backenddb.ValueLogRewriteChunkPlan {
			chunkCalls++
			if chunkCalls == 1 {
				return backenddb.ValueLogRewriteChunkPlan{
					ChunkBytes:              chunkBytes,
					SegmentFallbackPossible: true,
				}
			}
			chunk := backenddb.ValueLogRewritePlanChunk{
				FileID:      staleChunkFileID,
				ChunkOffset: 0,
				BytesTotal:  128 << 10,
				BytesLive:   32 << 10,
				BytesStale:  96 << 10,
				StaleRatio:  0.75,
			}
			return backenddb.ValueLogRewriteChunkPlan{
				ChunkBytes:         chunkBytes,
				SourceChunks:       []backenddb.ValueLogRewritePlanChunk{chunk},
				ChunksTotal:        1,
				ChunksSelected:     1,
				SelectedBytesTotal: chunk.BytesTotal,
				SelectedBytesLive:  chunk.BytesLive,
				SelectedBytesStale: chunk.BytesStale,
			}
		},
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{id1, id2},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: empty chunk plan falls back and stages the coalescing segment pair.
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != id1 || ledger[1].FileID != id2 {
		t.Fatalf("pass 1 expected coalescing segment pair staged, got=%+v", ledger)
	}

	// Pass 2 (confirm): unrelated nonempty chunk plan replaces staged segment
	// ledger with a newly staged chunk ledger without executing immediately.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("pass 2 expected disjoint chunk plan restaged without rewriting, got=%d calls", stub.rewriteCalls)
	}
	chunks, _, err := db.currentVlogGenerationRewriteChunkLedger()
	if err != nil {
		t.Fatalf("currentVlogGenerationRewriteChunkLedger: %v", err)
	}
	if len(chunks) != 1 || chunks[0].FileID != staleChunkFileID {
		t.Fatalf("pass 2 expected chunk ledger [%d] staged, got=%+v", staleChunkFileID, chunks)
	}

	// Pass 3 (confirm): confirms and executes the replacement stale chunk.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 3 expected replacement chunk executed, got=%d calls", stub.rewriteCalls)
	}
	if len(stub.lastRewrite.SourceChunks) != 1 || stub.lastRewrite.SourceChunks[0].FileID != staleChunkFileID {
		t.Fatalf("pass 3 expected SourceChunks=[%d], got=%+v", staleChunkFileID, stub.lastRewrite.SourceChunks)
	}
}

func TestVlogGenerationRewrite_ReusesChunkPlanSegmentFallbackWithoutSecondScan(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	id1, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	id2, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	fallbackPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{id1, id2},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: id1, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: id2, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		chunkPlanFn: func(chunkBytes int64) backenddb.ValueLogRewriteChunkPlan {
			planCopy := fallbackPlan
			return backenddb.ValueLogRewriteChunkPlan{
				ChunkBytes:              chunkBytes,
				SegmentFallbackPossible: true,
				SegmentFallbackPlan:     &planCopy,
			}
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: stages fallback plan directly with zero segment planner call.
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.chunkCalls != 1 || stub.segmentCalls != 0 {
		t.Fatalf("pass 1 expected chunk=1 segment=0 (reused SegmentFallbackPlan), got chunk=%d segment=%d", stub.chunkCalls, stub.segmentCalls)
	}
	if stub.rewriteCalls != 0 {
		t.Fatalf("pass 1 expected stage only, got=%d rewrite calls", stub.rewriteCalls)
	}

	// Pass 2 (confirm): confirms and executes directly with zero segment planner call.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.chunkCalls != 2 || stub.segmentCalls != 0 {
		t.Fatalf("pass 2 expected chunk=2 segment=0 (reused SegmentFallbackPlan), got chunk=%d segment=%d", stub.chunkCalls, stub.segmentCalls)
	}
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 2 expected pair executed, got=%d rewrite calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != id1 || got[1] != id2 {
		t.Fatalf("pass 2 expected [%d %d] rewritten, got=%v", id1, id2, got)
	}
}

func TestVlogGenerationRewrite_PartialOverlapCoalesceGroupRestagesAndConfirms(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	idC, err := valuelog.EncodeFileID(253, 3)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 3): %v", err)
	}
	planAB := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idA, idB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	planBC := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idB, idC},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idC, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	call := 0
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlanFn: func() backenddb.ValueLogRewritePlan {
			call++
			if call == 1 {
				return planAB
			}
			return planBC
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: stages [A, B].
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != idA || ledger[1].FileID != idB {
		t.Fatalf("pass 1 expected [A B] staged, got=%+v", ledger)
	}

	// Pass 2 (confirm): returns [B, C]; overlap [B] is not a runnable coalescing
	// group, so it must restage [B, C] without executing C on first observation.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("pass 2 expected partial overlap [B] to restage [B C] without rewriting, got=%d calls", stub.rewriteCalls)
	}
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != idB || ledger[1].FileID != idC {
		t.Fatalf("pass 2 expected [B C] staged, got=%+v", ledger)
	}

	// Pass 3 (confirm): confirms both [B, C] and executes them together.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 3 expected [B C] executed, got=%d calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idB || got[1] != idC {
		t.Fatalf("pass 3 expected [%d %d] rewritten, got=%v", idB, idC, got)
	}
}

func TestVlogGenerationRewrite_SupersetConfirmExecutesOnlyConfirmedSubset(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	idC, err := valuelog.EncodeFileID(253, 3)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 3): %v", err)
	}
	planAB := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idA, idB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	planABC := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idA, idB, idC},
		SegmentsSelected:   3,
		SelectedBytesTotal: 300 << 10,
		SelectedBytesLive:  300 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idC, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	call := 0
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlanFn: func() backenddb.ValueLogRewritePlan {
			call++
			if call == 1 {
				return planAB
			}
			return planABC
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: stages [A, B].
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != idA || ledger[1].FileID != idB {
		t.Fatalf("pass 1 expected [A B] staged, got=%+v", ledger)
	}

	// Pass 2 (confirm): returns superset [A, B, C]; must execute only the
	// confirmed subset [A, B], never unconfirmed C.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 2 expected confirmed pair executed, got=%d calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idA || got[1] != idB {
		t.Fatalf("pass 2 expected only confirmed [%d %d] rewritten, got=%v", idA, idB, got)
	}
}

func TestVlogGenerationRewrite_PenalizedPeerDropsOrphanedCoalesceOnlySegment(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	planAB := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idA, idB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB:      backend,
		segPlan: planAB,
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	if err := db.recordVlogGenerationRewritePenalty([]uint32{idB}, time.Now().Add(time.Hour), 0); err != nil {
		t.Fatalf("recordVlogGenerationRewritePenalty: %v", err)
	}

	// Pass 1 (fresh): penalty removes B, leaving orphaned CoalesceOnly A; must
	// drop A instead of staging a lone unrunnable segment.
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("fresh pass expected 0 rewrites, got=%d", stub.rewriteCalls)
	}
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 0 {
		t.Fatalf("fresh pass expected empty ledger (no orphaned A), got=%+v", ledger)
	}

	// Pass 2 (stage confirm): pre-stage [A, B], then confirm while B is
	// penalized; obsolete staged ledger must be cleared instead of restaging A.
	if err := db.setVlogGenerationRewriteLedgerWithStage(planAB.SelectedSegments, true, time.Now().Add(-time.Minute).UnixNano()); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedgerWithStage: %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("confirm pass expected 0 rewrites, got=%d", stub.rewriteCalls)
	}
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 0 {
		t.Fatalf("confirm pass expected obsolete staged ledger cleared (not restaging orphaned A), got=%+v", ledger)
	}
}

func TestVlogGenerationRewrite_StagedSegmentPairThenChunkPlanExecutesOnlyConfirmedChunk(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	idC := uint32(91)

	chunkCalls := 0
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		chunkPlanFn: func(chunkBytes int64) backenddb.ValueLogRewriteChunkPlan {
			chunkCalls++
			if chunkCalls == 1 {
				return backenddb.ValueLogRewriteChunkPlan{
					ChunkBytes:              chunkBytes,
					SegmentFallbackPossible: true,
				}
			}
			chunkA := backenddb.ValueLogRewritePlanChunk{
				FileID:      idA,
				ChunkOffset: 0,
				BytesTotal:  128 << 10,
				BytesLive:   32 << 10,
				BytesStale:  96 << 10,
				StaleRatio:  0.75,
			}
			chunkC := backenddb.ValueLogRewritePlanChunk{
				FileID:      idC,
				ChunkOffset: 0,
				BytesTotal:  128 << 10,
				BytesLive:   32 << 10,
				BytesStale:  96 << 10,
				StaleRatio:  0.75,
			}
			return backenddb.ValueLogRewriteChunkPlan{
				ChunkBytes:         chunkBytes,
				SourceChunks:       []backenddb.ValueLogRewritePlanChunk{chunkA, chunkC},
				ChunksTotal:        2,
				ChunksSelected:     2,
				SelectedBytesTotal: chunkA.BytesTotal + chunkC.BytesTotal,
				SelectedBytesLive:  chunkA.BytesLive + chunkC.BytesLive,
				SelectedBytesStale: chunkA.BytesStale + chunkC.BytesStale,
			}
		},
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{idA, idB},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: empty chunk plan falls back and stages segment pair [A, B].
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 2 || ledger[0].FileID != idA || ledger[1].FileID != idB {
		t.Fatalf("pass 1 expected [A B] staged, got=%+v", ledger)
	}

	// Pass 2 (confirm): chunk plan returns [A, C]; only confirmed chunk A must
	// execute (never unconfirmed C).
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	forceRewriteStageConfirmDue(t, db)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        false,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 2 expected confirmed chunk executed, got=%d calls", stub.rewriteCalls)
	}
	if len(stub.lastRewrite.SourceChunks) != 1 || stub.lastRewrite.SourceChunks[0].FileID != idA {
		t.Fatalf("pass 2 expected only confirmed chunk [%d] rewritten, got=%+v", idA, stub.lastRewrite.SourceChunks)
	}
}

func TestVlogGenerationRewrite_FreshCoalesceOnlyPlanTotalByteTriggerExecutesPair(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{idA, idB},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: fresh total-byte trigger.
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("expected fresh 2-segment CoalesceOnly plan under total-byte trigger to execute both peers together, got=%d rewrite calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idA || got[1] != idB {
		t.Fatalf("expected [%d %d] rewritten together, got=%v", idA, idB, got)
	}
}

func TestVlogGenerationRewrite_SwapCapExceededConsumesCoalescePair(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB:         backend,
		rewriteErr: backenddb.ErrDeferredRewriteSwapCapExceeded,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{idA, idB},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("expected 1 rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if ledger, _ := db.currentVlogGenerationRewriteLedger(); len(ledger) != 0 {
		t.Fatalf("expected ErrDeferredRewriteSwapCapExceeded to consume coalescing pair, got ledger=%+v", ledger)
	}
	if state := db.vlogGenerationSchedulerState.Load(); state != vlogGenerationSchedulerIdle {
		t.Fatalf("expected scheduler state idle after swap-cap skip, got=%d", state)
	}

	// A swap-cap error joined with a cleanup error must NOT be swallowed as a
	// clean non-fatal skip.
	cleanupErr := errors.New("unpublished segment remove failed")
	stub2 := &chunkEmptyThenSegmentCoalesceBackend{
		DB:         backend,
		rewriteErr: errors.Join(backenddb.ErrDeferredRewriteSwapCapExceeded, cleanupErr),
		segPlan:    stub.segPlan,
	}
	dir2 := t.TempDir()
	backend2, err := backenddb.Open(backenddb.Options{Dir: dir2, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend2: %v", err)
	}
	stub2.DB = backend2
	db2, cleanup2 := openRewriteCoalesceTestDB(t, dir2, stub2)
	t.Cleanup(cleanup2)
	db2.valueLogGenerationWarmTarget = 4 << 20
	db2.valueLogRewriteTriggerBytes = 1
	db2.valueLogGenerationHotTarget = 0
	db2.valueLogRewriteTriggerRatioPPM = 0
	db2.valueLogRewriteBudgetBytes = 64 << 20
	db2.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	var reportedErr error
	db2.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
		resultErr:      &reportedErr,
	})
	if !errors.Is(reportedErr, cleanupErr) {
		t.Fatalf("expected joined cleanup error propagated, got=%v", reportedErr)
	}
	if state := db2.vlogGenerationSchedulerState.Load(); state != vlogGenerationSchedulerError {
		t.Fatalf("expected scheduler state error when cleanup error joined with swap-cap, got=%d", state)
	}
}

func TestVlogGenerationRewrite_ThreePeerSwapCapRetriesAlternativePair(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	idC, err := valuelog.EncodeFileID(253, 3)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 3): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{idA, idB, idC},
			SegmentsSelected:   3,
			SelectedBytesTotal: 320 << 10,
			SelectedBytesLive:  320 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idC, BytesTotal: 120 << 10, BytesLive: 120 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: smallest pair [A, B] fails with swap-cap error.
	stub.rewriteErr = backenddb.ErrDeferredRewriteSwapCapExceeded
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 1 expected 1 rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idA || got[1] != idB {
		t.Fatalf("pass 1 expected smallest pair [%d %d], got=%v", idA, idB, got)
	}

	// Pass 2: must skip rejected [A, B] and select overlapping viable pair [A, C].
	stub.rewriteErr = nil
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 2 {
		t.Fatalf("pass 2 expected alternative pair rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idA || got[1] != idC {
		t.Fatalf("pass 2 expected overlapping viable pair [%d %d], got=%v", idA, idC, got)
	}
}

func TestVlogGenerationRewrite_ThreePeerNonReducingRetriesAlternativePair(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	idC, err := valuelog.EncodeFileID(253, 3)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 3): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{idA, idB, idC},
			SegmentsSelected:   3,
			SelectedBytesTotal: 320 << 10,
			SelectedBytesLive:  320 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: idC, BytesTotal: 120 << 10, BytesLive: 120 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: smallest pair [A, B] aborts with nil error and
	// SegmentCountReductionAborted=true (e.g. compressed expansion).
	stub.rewriteAborted = true
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 1 expected 1 rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idA || got[1] != idB {
		t.Fatalf("pass 1 expected smallest pair [%d %d], got=%v", idA, idB, got)
	}

	// Pass 2: must skip rejected [A, B] and retry overlapping viable pair [A, C].
	stub.rewriteAborted = false
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 2 {
		t.Fatalf("pass 2 expected alternative pair rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 2 || got[0] != idA || got[1] != idC {
		t.Fatalf("pass 2 expected overlapping viable pair [%d %d], got=%v", idA, idC, got)
	}
}

func TestVlogGenerationRewrite_MixedSwapCapDropsCoalesceAndReclaimsStale(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	staleID, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	coalesceID, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{staleID, coalesceID},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  150 << 10,
			SelectedBytesStale: 50 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: staleID, BytesTotal: 100 << 10, BytesLive: 50 << 10, BytesStale: 50 << 10, StaleRatio: 0.50, CoalescePeer: true},
				{FileID: coalesceID, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()
	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: mixed group hits swap cap; CoalesceOnly peer must be dropped
	// while the ordinary stale segment stays queued.
	stub.rewriteErr = backenddb.ErrDeferredRewriteSwapCapExceeded
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 1 expected 1 rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if !stub.lastRewrite.RequireMultipleContributingSources {
		t.Fatalf("pass 1 expected RequireMultipleContributingSources=true on mixed selection")
	}
	ledger, _ := db.currentVlogGenerationRewriteLedger()
	if len(ledger) != 1 || ledger[0].FileID != staleID || ledger[0].CoalesceOnly {
		t.Fatalf("pass 1 expected only stale segment [%d] retained, got=%+v", staleID, ledger)
	}
	if penalties, _ := db.currentVlogGenerationRewritePenalties(); len(penalties) != 0 {
		t.Fatalf("pass 1 expected stale segment unpenalized, got=%+v", penalties)
	}

	// Pass 2: stale segment executes alone without CoalesceOnly addition.
	stub.rewriteErr = nil
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 2 {
		t.Fatalf("pass 2 expected stale-only retry, got=%d calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 1 || got[0] != staleID {
		t.Fatalf("pass 2 expected stale segment [%d] only, got=%v", staleID, got)
	}
	if stub.lastRewrite.RequireMultipleContributingSources {
		t.Fatalf("pass 2 expected RequireMultipleContributingSources=false on stale-only retry")
	}

	// Joined cleanup error must still propagate instead of being swallowed.
	cleanupErr := errors.New("mixed cleanup failed")
	dir2 := t.TempDir()
	backend2, err := backenddb.Open(backenddb.Options{Dir: dir2, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend2: %v", err)
	}
	stub2 := &chunkEmptyThenSegmentCoalesceBackend{
		DB:         backend2,
		rewriteErr: errors.Join(backenddb.ErrDeferredRewriteSwapCapExceeded, cleanupErr),
		segPlan:    stub.segPlan,
	}
	db2, cleanup2 := openRewriteCoalesceTestDB(t, dir2, stub2)
	t.Cleanup(cleanup2)
	db2.valueLogGenerationWarmTarget = 4 << 20
	db2.valueLogRewriteTriggerBytes = 1
	db2.valueLogGenerationHotTarget = 0
	db2.valueLogRewriteTriggerRatioPPM = 0
	db2.valueLogRewriteBudgetBytes = 64 << 20
	db2.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)
	var reportedErr error
	db2.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
		resultErr:      &reportedErr,
	})
	if !errors.Is(reportedErr, cleanupErr) {
		t.Fatalf("expected joined cleanup error propagated for mixed swap-cap, got=%v", reportedErr)
	}
}

func TestVlogGenerationRewrite_MixedNonReducingAbortDropsCoalesceAndRetainsStale(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	staleID, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	coalesceID, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{staleID, coalesceID},
			SegmentsSelected:   2,
			SelectedBytesTotal: 200 << 10,
			SelectedBytesLive:  150 << 10,
			SelectedBytesStale: 50 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: staleID, BytesTotal: 100 << 10, BytesLive: 50 << 10, BytesStale: 50 << 10, StaleRatio: 0.50, CoalescePeer: true},
				{FileID: coalesceID, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()
	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Pass 1: mixed group aborts before publication (e.g. CoalesceOnly peer
	// unreferenced); stale peer must be retained without penalty and without
	// being consumed.
	stub.rewriteAborted = true
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("pass 1 expected 1 rewrite attempt, got=%d", stub.rewriteCalls)
	}
	ledger, _ := db.currentVlogGenerationRewriteLedger()
	if len(ledger) != 1 || ledger[0].FileID != staleID || ledger[0].CoalesceOnly {
		t.Fatalf("pass 1 expected only stale segment [%d] retained, got=%+v", staleID, ledger)
	}
	if penalties, _ := db.currentVlogGenerationRewritePenalties(); len(penalties) != 0 {
		t.Fatalf("pass 1 expected stale segment unpenalized, got=%+v", penalties)
	}

	// Pass 2: stale segment executes alone and is reclaimed without CoalesceOnly.
	stub.rewriteAborted = false
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 2 {
		t.Fatalf("pass 2 expected stale-only retry, got=%d calls", stub.rewriteCalls)
	}
	if got := stub.lastRewrite.SourceFileIDs; len(got) != 1 || got[0] != staleID {
		t.Fatalf("pass 2 expected stale segment [%d] only, got=%v", staleID, got)
	}
}

func TestVlogGenerationRewrite_MixedPassesRequiredContributingPeerIDs(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	peerA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	peerB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	unrelatedC, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(0, 1): %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		segPlan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:      []uint32{peerA, peerB, unrelatedC},
			SegmentsSelected:   3,
			SelectedBytesTotal: 300 << 10,
			SelectedBytesLive:  200 << 10,
			SelectedBytesStale: 100 << 10,
			SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
				{FileID: peerA, BytesTotal: 100 << 10, BytesLive: 50 << 10, BytesStale: 50 << 10, StaleRatio: 0.50, CoalescePeer: true},
				{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
				{FileID: unrelatedC, BytesTotal: 100 << 10, BytesLive: 50 << 10, BytesStale: 50 << 10, StaleRatio: 0.50, CoalescePeer: false},
			},
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 3
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("expected 1 rewrite attempt, got=%d", stub.rewriteCalls)
	}
	if !stub.lastRewrite.RequireMultipleContributingSources {
		t.Fatalf("expected RequireMultipleContributingSources=true")
	}
	gotPeers := stub.lastRewrite.RequiredContributingPeerIDs
	if len(gotPeers) != 2 || gotPeers[0] != peerA || gotPeers[1] != peerB {
		t.Fatalf("expected RequiredContributingPeerIDs=[%d %d] (excluding unrelated %d), got=%v", peerA, peerB, unrelatedC, gotPeers)
	}
}

func TestVlogGenerationRewrite_StagedChunkEmptyWithGlobalTriggerDoesNotExecuteGenericPlan(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	staleChunkFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(0, 1): %v", err)
	}
	peerA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	peerB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	fallbackPlan := &backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{peerA, peerB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: peerA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		chunkPlanFn: func(int64) backenddb.ValueLogRewriteChunkPlan {
			return backenddb.ValueLogRewriteChunkPlan{
				SegmentFallbackPossible: true,
				SegmentFallbackPlan:     fallbackPlan,
			}
		},
		segPlan: *fallbackPlan,
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1 // active global total-byte trigger
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Stage a chunk ledger on pass 1 (not yet confirmed).
	stagedChunks := []backenddb.ValueLogRewritePlanChunk{
		{FileID: staleChunkFileID, ChunkOffset: 0, BytesTotal: 100 << 10, BytesLive: 50 << 10, BytesStale: 50 << 10, StaleRatio: 0.50},
	}
	if err := db.setVlogGenerationRewriteChunkLedgerWithStage(stagedChunks, 1<<20, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("setVlogGenerationRewriteChunkLedgerWithStage: %v", err)
	}

	// Pass 2: staged chunk plan becomes empty while SegmentFallbackPossible is
	// true and a global total-byte trigger is active. The staged chunk ledger
	// must be cleared WITHOUT falling through to execute the generic plan.
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
		debugSource:    "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("expected 0 rewrite calls when staged chunk confirmation empties under active global trigger, got=%d (ids=%v)", stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
	}
	if remaining, _, err := db.currentVlogGenerationRewriteChunkLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteChunkLedger: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("expected staged chunk ledger cleared, got=%+v", remaining)
	}
}

func TestVlogGenerationRewrite_StagedPenaltyFilterClearsUnderGlobalTrigger(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	peerA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	peerB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	segPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{peerA, peerB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: peerA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB:      backend,
		segPlan: segPlan,
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1 // active global total-byte trigger
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Stage [peerA, peerB] and penalize peerB so penalty filtering leaves
	// orphaned peerA and drops the entire runnable plan.
	if err := db.setVlogGenerationRewriteLedgerWithStage(segPlan.SelectedSegments, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedgerWithStage: %v", err)
	}
	if err := db.recordVlogGenerationRewritePenalty([]uint32{peerB}, time.Now().Add(time.Hour), 0); err != nil {
		t.Fatalf("recordVlogGenerationRewritePenalty: %v", err)
	}

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
		debugSource:    "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("expected 0 rewrite calls when penalty filter empties staged plan under active global trigger, got=%d", stub.rewriteCalls)
	}
	if ledger, err := db.currentVlogGenerationRewriteLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger: %v", err)
	} else if len(ledger) != 0 {
		t.Fatalf("expected staged ledger cleared after penalty filter, got=%+v", ledger)
	}
}

func TestVlogGenerationRewrite_StagedChunkPenaltyFilterClearsUnderGlobalTrigger(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	penID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(0, 1): %v", err)
	}
	peerA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	peerB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	penChunk := backenddb.ValueLogRewritePlanChunk{
		FileID:      penID,
		ChunkOffset: 0,
		BytesTotal:  1 << 20,
		BytesLive:   128 << 10,
		BytesStale:  896 << 10,
		StaleRatio:  0.875,
	}
	unrelatedCoalescePlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{peerA, peerB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: peerA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB: backend,
		chunkPlanFn: func(chunkBytes int64) backenddb.ValueLogRewriteChunkPlan {
			return backenddb.ValueLogRewriteChunkPlan{
				ChunkBytes:         chunkBytes,
				SourceChunks:       []backenddb.ValueLogRewritePlanChunk{penChunk},
				ChunksSelected:     1,
				ChunksTotal:        1,
				SelectedBytesTotal: penChunk.BytesTotal,
				SelectedBytesLive:  penChunk.BytesLive,
				SelectedBytesStale: penChunk.BytesStale,
				BytesTotal:         penChunk.BytesTotal,
				BytesLive:          penChunk.BytesLive,
				BytesStale:         penChunk.BytesStale,
			}
		},
		segPlan: unrelatedCoalescePlan,
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 1 // active global total-byte trigger
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Stage penChunk and penalize penID so penalty filtering empties the chunk
	// confirmation while an active global total-byte trigger and an unrelated
	// runnable coalescing pair are both present.
	if err := db.setVlogGenerationRewriteChunkLedgerWithStage([]backenddb.ValueLogRewritePlanChunk{penChunk}, 1<<20, true, time.Now().UnixNano()); err != nil {
		t.Fatalf("setVlogGenerationRewriteChunkLedgerWithStage: %v", err)
	}
	if err := db.recordVlogGenerationRewritePenalty([]uint32{penID}, time.Now().Add(time.Hour), 0); err != nil {
		t.Fatalf("recordVlogGenerationRewritePenalty: %v", err)
	}

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
		debugSource:    "rewrite_stage_confirm",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("expected 0 rewrite calls when penalty filter empties staged chunk confirmation under active global trigger, got=%d", stub.rewriteCalls)
	}
	if stub.segmentCalls != 0 {
		t.Fatalf("expected generic segment planner not called after penalty-filtered staged chunk confirmation, got=%d", stub.segmentCalls)
	}
	if remaining, _, err := db.currentVlogGenerationRewriteChunkLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteChunkLedger: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("expected staged chunk ledger cleared after penalty filter, got=%+v", remaining)
	}
}

func TestVlogGenerationRewrite_ContinuousProducerWorkDoesNotStarveCoalescing(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, backend)
	t.Cleanup(cleanup)
	// Write an incompressible value through caching.DB so retained totalBytes
	// exceeds the cumulative producer live bytes and maxSourceBytes is not
	// clamped below one chunk + follow-up coalescing peers.
	anchor := make([]byte, 256<<10)
	for i := range anchor {
		anchor[i] = byte(i*31 + 17 ^ (i >> 8))
	}
	if err := db.Set([]byte("anchor"), anchor); err != nil {
		t.Fatalf("Set anchor: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	const cycles = 8
	liveVals := make(map[string][]byte, cycles)
	for i := 1; i <= cycles; i++ {
		seq := uint32(100 + i)
		fileID, err := valuelog.EncodeFileID(0, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(0, %d): %v", seq, err)
		}
		segPath := filepath.Join(vlogDir, fmt.Sprintf("value-l0-%06d.log", seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", i, err)
		}
		liveVal := bytes.Repeat([]byte{byte(0x40 + i)}, 4096)
		deadVal := bytes.Repeat([]byte{byte(0x90 + i)}, 8192)
		livePtr, err := w.Append(0, nil, uint64(i*100+1), liveVal)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append live(%d): %v", i, err)
		}
		deadPtr, err := w.Append(0, nil, uint64(i*100+2), deadVal)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append dead(%d): %v", i, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", i, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", i, err)
		}
		if err := backend.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet(%d): %v", i, err)
		}

		liveKey := fmt.Sprintf("prod-live-%d", i)
		deadKey := fmt.Sprintf("prod-dead-%d", i)
		liveVals[liveKey] = liveVal
		b := backend.NewBatch().(*backenddb.Batch)
		if err := b.SetPointer([]byte(liveKey), livePtr); err != nil {
			t.Fatalf("SetPointer live(%d): %v", i, err)
		}
		if err := b.SetPointer([]byte(deadKey), deadPtr); err != nil {
			t.Fatalf("SetPointer dead(%d): %v", i, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d): %v", i, err)
		}
		_ = b.Close()
		// Overwrite dead key inline so producer segment is ~67% stale and
		// eligible for chunk rewrite on every cycle.
		if err := backend.Set([]byte(deadKey), []byte("tomb")); err != nil {
			t.Fatalf("Set overwrite dead(%d): %v", i, err)
		}

		// Pass 1: stage the fresh producer chunk.
		db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)
		db.vlogGenerationLastRewritePlanUnixNano.Store(0)
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
			bypassQuiet:    true,
			skipCheckpoint: true,
		})
		// Pass 2: confirm and execute the explicit producer chunk rewrite,
		// triggering bounded independently confirmed follow-up coalescing.
		db.vlogGenerationLastRewritePlanUnixNano.Store(0)
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		forceRewriteStageConfirmDue(t, db)
		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        false,
			rewriteDebtDrain:      true,
			debugSource:           "rewrite_stage_confirm",
		})
	}

	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	lane253 := 0
	lane0 := 0
	var lane253Names []string
	var lane253IDs []uint32
	var lane0Names []string
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, "value-l253-") && strings.HasSuffix(name, ".log") {
			lane253++
			lane253Names = append(lane253Names, name)
			if id, ok := valuelog.ParseSegmentFileID(name); ok {
				lane253IDs = append(lane253IDs, id)
			}
		}
		if strings.HasPrefix(name, "value-l0-0001") && strings.HasSuffix(name, ".log") {
			lane0++
			lane0Names = append(lane0Names, name)
		}
	}
	// Advance past the previous recoverable-root ring slot, then measure
	// currently reachable/live lane-253 segments directly via a dry-run GC
	// reachability probe (not by subtracting historical followUnref).
	if err := db.Set([]byte("probe-rot-1"), []byte("1")); err != nil {
		t.Fatalf("Set probe-rot-1: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint probe-rot-1: %v", err)
	}
	if err := db.Set([]byte("probe-rot-2"), []byte("2")); err != nil {
		t.Fatalf("Set probe-rot-2: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint probe-rot-2: %v", err)
	}
	liveLane253 := 0
	if len(lane253IDs) > 0 {
		gcStats, gcErr := backend.ValueLogGC(context.Background(), backenddb.ValueLogGCOptions{
			DryRun:                true,
			ObservedSourceFileIDs: lane253IDs,
		})
		if gcErr != nil {
			t.Fatalf("dry-run ValueLogGC probe: %v", gcErr)
		}
		liveLane253 = gcStats.ObservedSourceSegmentsReferenced
	}
	db.vlogGenerationCoalesceRejectedMu.Lock()
	pendingCopy := append([]uint32(nil), db.vlogGenerationFollowUpCoalescePending...)
	db.vlogGenerationCoalesceRejectedMu.Unlock()
	followRuns := db.vlogGenerationFollowUpCoalesceRuns.Load()
	followUnref := db.vlogGenerationFollowUpCoalesceUnreferenced.Load()
	t.Logf("after %d producer cycles: lane0=%d (%v) lane253=%d (%v) liveLane253=%d pending=%v rewriteRuns=%d followRuns=%d followUnref=%d gcDel=%d",
		cycles, lane0, lane0Names, lane253, lane253Names, liveLane253, pendingCopy,
		db.vlogGenerationRewriteRuns.Load(),
		followRuns,
		followUnref,
		db.vlogGenerationGCSegmentsDeleted.Load(),
	)
	if lane0 >= cycles {
		t.Fatalf("expected producer segments reclaimed across %d cycles, got lane0=%d", cycles, lane0)
	}
	if db.vlogGenerationRewriteRuns.Load() < 4 {
		t.Fatalf("expected >= 4 producer rewrites across %d cycles, got=%d", cycles, db.vlogGenerationRewriteRuns.Load())
	}
	if followRuns < 1 || followUnref < 2 {
		t.Fatalf("expected follow-up coalescing to consolidate >= 2 lane-253 peers while producer work runs every cycle, got followRuns=%d followUnref=%d", followRuns, followUnref)
	}
	if liveLane253 > 4 {
		t.Fatalf("expected bounded active/live lane-253 segment count (<= 4) across %d continuous producer rewrite cycles, got=%d (total=%d)", cycles, liveLane253, lane253)
	}
	for k, want := range liveVals {
		got, err := backend.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) value mismatch", k)
		}
	}
}

type followUpCoalesceSpyBackend struct {
	*backenddb.DB
	planCalls    int
	lastPlanOpts backenddb.ValueLogRewriteOnlineOptions
	execCalls    int
	lastExecOpts backenddb.ValueLogRewriteOnlineOptions
}

func (s *followUpCoalesceSpyBackend) ValueLogRewritePlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	s.planCalls++
	s.lastPlanOpts = opts
	return s.DB.ValueLogRewritePlan(ctx, opts)
}

func (s *followUpCoalesceSpyBackend) ValueLogRewriteOnline(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error) {
	s.execCalls++
	s.lastExecOpts = opts
	return s.DB.ValueLogRewriteOnline(ctx, opts)
}

func writeFollowUpTestSegment(t *testing.T, dir string, lane, seq uint32, rid uint64, val []byte) (string, uint32, page.ValuePtr) {
	t.Helper()
	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	segPath := filepath.Join(vlogDir, fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%d, %d): %v", lane, seq, err)
	}
	ptr, err := w.Append(0, nil, rid, val)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append(%d, %d): %v", lane, seq, err)
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync(%d, %d): %v", lane, seq, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(%d, %d): %v", lane, seq, err)
	}
	return segPath, fileID, ptr
}

func TestVlogGenerationRewrite_FollowUpCoalesceSkipsScanWithoutTwoCandidates(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	spy := &followUpCoalesceSpyBackend{DB: backend}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, spy)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Only 1 sealed small lane-253 segment (+ 1 active) -> must skip plan scan.
	_, _, p1 := writeFollowUpTestSegment(t, dir, 253, 1, 1001, bytes.Repeat([]byte{0x21}, 4096))
	_, _, p2 := writeFollowUpTestSegment(t, dir, 253, 2, 1002, bytes.Repeat([]byte{0x22}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	if err := b.SetPointer([]byte("f1"), p1); err != nil {
		t.Fatalf("SetPointer f1: %v", err)
	}
	if err := b.SetPointer([]byte("f2"), p2); err != nil {
		t.Fatalf("SetPointer f2: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, 64<<20, 0, nil)
	if spy.planCalls != 0 || spy.execCalls != 0 {
		t.Fatalf("expected 0 plan/exec calls with only 1 sealed lane-253 segment, got plan=%d exec=%d", spy.planCalls, spy.execCalls)
	}

	// Add a 3rd lane-253 segment so 2 sealed peers exist -> precheck passes.
	_, _, p3 := writeFollowUpTestSegment(t, dir, 253, 3, 1003, bytes.Repeat([]byte{0x23}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(2): %v", err)
	}
	b = backend.NewBatch().(*backenddb.Batch)
	if err := b.SetPointer([]byte("f3"), p3); err != nil {
		t.Fatalf("SetPointer f3: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write(2): %v", err)
	}
	_ = b.Close()

	db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, 64<<20, 0, nil)
	if spy.planCalls != 1 {
		t.Fatalf("expected 1 plan call once 2 sealed lane-253 peers exist, got=%d", spy.planCalls)
	}
}

func TestVlogGenerationRewrite_FollowUpCoalesceProtectsQueuedCachedPaths(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	spy := &followUpCoalesceSpyBackend{DB: backend}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, spy)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Two eligible sealed lane-253 peers + active seq 3, plus an unrelated
	// sealed lane-0 segment protected by cached writer retention.
	_, id1, p1 := writeFollowUpTestSegment(t, dir, 253, 1, 2001, bytes.Repeat([]byte{0x31}, 4096))
	_, id2, p2 := writeFollowUpTestSegment(t, dir, 253, 2, 2002, bytes.Repeat([]byte{0x32}, 4096))
	_, _, p3 := writeFollowUpTestSegment(t, dir, 253, 3, 2003, bytes.Repeat([]byte{0x33}, 4096))
	protectedPath, protectedID, pProt := writeFollowUpTestSegment(t, dir, 0, 10, 2010, bytes.Repeat([]byte{0x44}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	for k, p := range map[string]page.ValuePtr{"p1": p1, "p2": p2, "p3": p3, "prot": pProt} {
		if err := b.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer(%s): %v", k, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	db.valueLogMu.Lock()
	db.valueLogRetain[protectedPath] = struct{}{}
	db.valueLogMu.Unlock()

	containsPath := func(paths []string, target string) bool {
		for _, p := range paths {
			if filepath.Clean(p) == filepath.Clean(target) {
				return true
			}
		}
		return false
	}

	// Verify inventory precheck honors ProtectedPaths: with only [id1, id2]
	// sealed, protecting id1 leaves < 2 eligible peers.
	lane253ProtPath := filepath.Join(dir, "value_vlog", "value-l253-000001.log")
	db.valueLogMu.Lock()
	db.valueLogRetain[lane253ProtPath] = struct{}{}
	db.valueLogMu.Unlock()
	if backend.HasSmallRewriteLaneCoalesceCandidates(backenddb.ValueLogRewriteOnlineOptions{
		MaxSegmentBytes: db.valueLogGenerationWarmTarget,
		ProtectedPaths:  db.valueLogProtectedPaths(),
	}) {
		t.Fatalf("expected HasSmallRewriteLaneCoalesceCandidates=false when one of two sealed lane-253 peers is protected")
	}
	db.valueLogMu.Lock()
	delete(db.valueLogRetain, lane253ProtPath)
	db.valueLogMu.Unlock()

	// Pass 1 stages [id1, id2]; pass 2 confirms and executes [id1, id2].
	db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, 64<<20, 0, nil)
	db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, 64<<20, 0, nil)
	if spy.planCalls != 2 || spy.execCalls != 1 {
		t.Fatalf("expected 2 plan calls and 1 exec call, got plan=%d exec=%d", spy.planCalls, spy.execCalls)
	}
	if !containsPath(spy.lastPlanOpts.ProtectedPaths, protectedPath) {
		t.Fatalf("expected follow-up plan ProtectedPaths to contain %s, got=%v", protectedPath, spy.lastPlanOpts.ProtectedPaths)
	}
	if !containsPath(spy.lastExecOpts.ProtectedPaths, protectedPath) {
		t.Fatalf("expected follow-up exec ProtectedPaths to contain %s, got=%v", protectedPath, spy.lastExecOpts.ProtectedPaths)
	}
	for _, id := range spy.lastExecOpts.SourceFileIDs {
		if id == protectedID {
			t.Fatalf("protected segment %d must not be included in follow-up SourceFileIDs %v", protectedID, spy.lastExecOpts.SourceFileIDs)
		}
	}
	if len(spy.lastExecOpts.SourceFileIDs) != 2 || spy.lastExecOpts.SourceFileIDs[0] != id1 || spy.lastExecOpts.SourceFileIDs[1] != id2 {
		t.Fatalf("expected follow-up exec SourceFileIDs=[%d %d], got=%v", id1, id2, spy.lastExecOpts.SourceFileIDs)
	}
}

type followUpErrorSpyBackend struct {
	*backenddb.DB
	planErr    error
	execErr    error
	execStats  backenddb.ValueLogRewriteStats
	gcErr      error
	gcCalls    int
	execCalls  int
	planCalled int
}

func (s *followUpErrorSpyBackend) ValueLogRewritePlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	s.planCalled++
	if s.planErr != nil {
		return backenddb.ValueLogRewritePlan{}, s.planErr
	}
	return s.DB.ValueLogRewritePlan(ctx, opts)
}

func (s *followUpErrorSpyBackend) ValueLogRewriteOnline(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error) {
	s.execCalls++
	if s.execErr != nil {
		return s.execStats, s.execErr
	}
	return s.DB.ValueLogRewriteOnline(ctx, opts)
}

func (s *followUpErrorSpyBackend) ValueLogGC(ctx context.Context, opts backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error) {
	s.gcCalls++
	if s.gcErr != nil {
		return backenddb.ValueLogGCStats{}, s.gcErr
	}
	return s.DB.ValueLogGC(ctx, opts)
}

func TestVlogGenerationRewrite_FollowUpCoalescePropagatesErrorsAndChargesPartialWork(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	spy := &followUpErrorSpyBackend{DB: backend}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, spy)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	const startTokens = int64(64 << 20)
	db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)

	_, _, p1 := writeFollowUpTestSegment(t, dir, 253, 1, 3001, bytes.Repeat([]byte{0x51}, 4096))
	_, _, p2 := writeFollowUpTestSegment(t, dir, 253, 2, 3002, bytes.Repeat([]byte{0x52}, 4096))
	_, _, p3 := writeFollowUpTestSegment(t, dir, 253, 3, 3003, bytes.Repeat([]byte{0x53}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	for k, p := range map[string]page.ValuePtr{"e1": p1, "e2": p2, "e3": p3} {
		if err := b.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer(%s): %v", k, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	// Case 1: follow-up rewrite returns ErrRecoveryRequired alongside unequal
	// SourceBytesProcessed and ValueBytesCopied -> error propagates AND budget
	// is charged in source-byte units (SourceBytesProcessed), NOT decoded payload.
	const sourceProcessed = int64(512)
	const decodedPayload = int64(4096)
	spy.execErr = backenddb.ErrRecoveryRequired
	spy.execStats = backenddb.ValueLogRewriteStats{
		SourceBytesProcessed: sourceProcessed,
		ValueBytesCopied:     decodedPayload,
	}
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("pass 1 (staging) expected nil, got=%v", err)
	}
	err = db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil)
	if !errors.Is(err, backenddb.ErrRecoveryRequired) {
		t.Fatalf("expected ErrRecoveryRequired propagated from follow-up rewrite, got=%v", err)
	}
	if got := db.vlogGenerationRewriteBudgetTokensBytes.Load(); got != startTokens-sourceProcessed {
		t.Fatalf("expected budget charged in source-byte units (%d, not decoded %d), got=%d (want %d)", sourceProcessed, decodedPayload, got, startTokens-sourceProcessed)
	}

	// Case 2: DiscardedValueBytesCopied from an aborted follow-up rewrite is
	// charged against the budget bucket too.
	const discardedCopy = int64(2048)
	spy.execErr = backenddb.ErrDeferredRewriteSwapCapExceeded
	spy.execStats = backenddb.ValueLogRewriteStats{DiscardedValueBytesCopied: discardedCopy}
	db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("pass 1 (discarded staging) expected nil, got=%v", err)
	}
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("expected swap-cap sentinel suppressed, got=%v", err)
	}
	if got := db.vlogGenerationRewriteBudgetTokensBytes.Load(); got != startTokens-discardedCopy {
		t.Fatalf("expected discarded copy bytes (%d) charged, got=%d (want %d)", discardedCopy, got, startTokens-discardedCopy)
	}

	// Case 3: non-benign planner error propagates; benign cancellation returns nil.
	spy.execErr = nil
	spy.execStats = backenddb.ValueLogRewriteStats{}
	injectedPlanErr := errors.New("injected follow-up plan failure")
	spy.planErr = injectedPlanErr
	err = db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil)
	if !errors.Is(err, injectedPlanErr) {
		t.Fatalf("expected injected plan error propagated, got=%v", err)
	}
	spy.planErr = context.Canceled
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("expected benign context.Canceled plan error suppressed, got=%v", err)
	}
	// Under deferredVectorFinalize, planner cancellation is NOT benign.
	err = db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{deferredVectorFinalize: true}, 0, startTokens, 0, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected non-benign context.Canceled propagated under deferredVectorFinalize, got=%v", err)
	}

	// Case 4: filterVlogGenerationRewritePlanPenalties failure propagates cleanly.
	// Replace the state file with a directory so os.ReadFile fails (corrupt JSON
	// is intentionally tolerated by loadValueLogGenerationState).
	db.vlogGenerationCoalesceRejectedMu.Lock()
	db.vlogGenerationCoalesceRejected = nil
	db.vlogGenerationFollowUpCoalescePending = nil
	db.vlogGenerationCoalesceRejectedMu.Unlock()
	spy.planErr = nil
	statePath := db.valueLogGenerationStatePath()
	origState, origReadErr := os.ReadFile(statePath)
	_ = os.Remove(statePath)
	if err := os.MkdirAll(statePath, 0o755); err != nil {
		t.Fatalf("mkdir statePath: %v", err)
	}
	db.vlogGenerationRewriteQueueMu.Lock()
	db.vlogGenerationRewriteQueueLoaded = false
	db.vlogGenerationRewriteQueueMu.Unlock()
	err = db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil)
	if err == nil || !strings.Contains(err.Error(), "penalties") {
		t.Fatalf("expected penalty-filter error propagated from follow-up coalesce, got=%v", err)
	}
	_ = os.RemoveAll(statePath)
	if origReadErr == nil && len(origState) > 0 {
		_ = os.WriteFile(statePath, origState, 0o600)
	}
	db.vlogGenerationRewriteQueueMu.Lock()
	db.vlogGenerationRewriteQueueLoaded = false
	db.vlogGenerationRewriteQueueMu.Unlock()

	// Case 5: follow-up rewrite succeeds but observed-source ValueLogGC fails ->
	// gcErr propagates cleanly.
	db.vlogGenerationCoalesceRejectedMu.Lock()
	db.vlogGenerationCoalesceRejected = nil
	db.vlogGenerationFollowUpCoalescePending = nil
	db.vlogGenerationCoalesceRejectedMu.Unlock()
	injectedGC := errors.New("injected follow-up gc failure")
	spy.gcErr = injectedGC
	db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("pass 1 (gc case staging) expected nil, got=%v", err)
	}
	err = db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil)
	if !errors.Is(err, injectedGC) {
		t.Fatalf("expected injected GC error propagated from follow-up coalesce, got=%v", err)
	}
}

func TestVlogGenerationRewrite_PersistedCoalesceGroupDropsProtectedPeerBeforeExec(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	peerAPath, peerA, pA := writeFollowUpTestSegment(t, dir, 253, 1, 4001, bytes.Repeat([]byte{0x61}, 4096))
	peerBPath, peerB, pB := writeFollowUpTestSegment(t, dir, 253, 2, 4002, bytes.Repeat([]byte{0x62}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	if err := b.SetPointer([]byte("protA"), pA); err != nil {
		t.Fatalf("SetPointer A: %v", err)
	}
	if err := b.SetPointer([]byte("protB"), pB); err != nil {
		t.Fatalf("SetPointer B: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	// Verify helper drops protected member and orphaned CoalesceOnly partner.
	ledger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: peerA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	if got := filterProtectedVlogGenerationCoalesceIDs(ledger, []uint32{peerA, peerB}, []string{peerBPath}); len(got) != 0 {
		t.Fatalf("expected orphaned coalesce pair dropped when peerB protected, got=%v", got)
	}
	_ = peerAPath

	// End-to-end cached maintenance: persist [peerA, peerB], protect peerB,
	// and assert rewrite is skipped and persisted ledger is cleared.
	spy := &followUpCoalesceSpyBackend{DB: backend}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, spy)
	t.Cleanup(cleanup)
	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	if err := db.setVlogGenerationRewriteLedger(ledger); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
	}
	db.valueLogMu.Lock()
	db.valueLogRetain[peerBPath] = struct{}{}
	db.valueLogMu.Unlock()

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if spy.execCalls != 0 {
		t.Fatalf("expected 0 rewrite exec calls when one peer of persisted coalesce pair is protected, got=%d (ids=%v)", spy.execCalls, spy.lastExecOpts.SourceFileIDs)
	}
	if remaining, err := db.currentVlogGenerationRewriteLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("expected unrunnable persisted coalesce ledger cleared, got=%+v", remaining)
	}
}

func TestVlogGenerationRewrite_PrimaryPathChargesDiscardedCopyBytes(t *testing.T) {
	runCase := func(name string, ledger []backenddb.ValueLogRewritePlanSegment, errRet error, statsRet backenddb.ValueLogRewriteStats, wantDeduct int64) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			retryRelease := make(chan struct{})
			stub := &chunkEmptyThenSegmentCoalesceBackend{
				DB:              backend,
				rewriteErr:      errRet,
				rewriteStats:    statsRet,
				rewriteStatsSet: true,
				retryRelease:    retryRelease,
			}
			db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
			// Register cleanup first, then release any parked background retry
			// before db.Close waits on db.wg (t.Cleanup runs LIFO).
			t.Cleanup(cleanup)
			t.Cleanup(func() { close(retryRelease) })

			const startTokens = int64(64 << 20)
			db.valueLogGenerationWarmTarget = 4 << 20
			db.valueLogRewriteMinSegmentAge = 0
			db.valueLogRewriteTriggerBytes = 0
			db.valueLogGenerationHotTarget = 0
			db.valueLogRewriteTriggerRatioPPM = 300_000
			db.valueLogRewriteBudgetBytes = startTokens
			db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)
			// Freeze budget accrual so a queued retry goroutine entering
			// maintenance before ValueLogRewriteOnline parks cannot add tokens
			// ahead of the exact balance assertion below.
			db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(time.Hour).UnixNano())

			if err := db.setVlogGenerationRewriteLedger(ledger); err != nil {
				t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
			}
			db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
				bypassQuiet:           true,
				skipRetainedPruneWait: true,
				skipCheckpoint:        true,
				rewriteDebtDrain:      true,
				debugSource:           "rewrite_queue_pending",
			})
			if gotCalls := stub.getRewriteCalls(); gotCalls != 1 {
				t.Fatalf("expected 1 rewrite call, got=%d", gotCalls)
			}
			gotTokens := db.vlogGenerationRewriteBudgetTokensBytes.Load()
			if gotTokens != startTokens-wantDeduct {
				t.Fatalf("expected token balance %d (deducted %d), got=%d (deducted %d)",
					startTokens-wantDeduct, wantDeduct, gotTokens, startTokens-gotTokens)
			}
		})
	}

	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID A: %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID B: %v", err)
	}
	coalescePair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	mixedPair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}

	runCase("non_reducing_coalesce_abort", coalescePair, nil, backenddb.ValueLogRewriteStats{
		SegmentCountReductionAborted: true,
		DiscardedValueBytesCopied:    3072,
	}, 3072)
	runCase("swap_cap_coalesce_abort", coalescePair, backenddb.ErrDeferredRewriteSwapCapExceeded, backenddb.ValueLogRewriteStats{
		DiscardedValueBytesCopied: 4096,
	}, 4096)
	runCase("mixed_swap_cap_abort", mixedPair, backenddb.ErrDeferredRewriteSwapCapExceeded, backenddb.ValueLogRewriteStats{
		DiscardedValueBytesCopied: 2048,
	}, 2048)
	runCase("normal_completion_charges_processed_plus_discarded_once", coalescePair, nil, backenddb.ValueLogRewriteStats{
		RecordsCopied:             2,
		SourceBytesProcessed:      1024,
		DiscardedValueBytesCopied: 2048,
	}, 3072)
	runCase("canceled_after_batch_charges_completed_plus_discarded", coalescePair, context.Canceled, backenddb.ValueLogRewriteStats{
		RecordsCopied:             1,
		SourceBytesProcessed:      1536,
		ValueBytesCopied:          4096,
		DiscardedValueBytesCopied: 512,
	}, 2048)
}

func TestVlogGenerationRewrite_ReopenWithReservedLaneDropsPersistedCoalesceOnly(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()

	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	openBackend := func(t *testing.T) *backenddb.DB {
		t.Helper()
		b, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		return b
	}
	openWithLanes := func(t *testing.T, lanes int, stub BackendDB) *DB {
		t.Helper()
		db, err := Open(dir, stub, Options{
			AllowUnsafe:                      true,
			DisableWAL:                       true,
			JournalLanes:                     lanes,
			ValueLogGenerationPolicy:         uint8(backenddb.ValueLogGenerationHotWarmCold),
			ValueLogRewriteTriggerTotalBytes: 1,
			ValueLogRewriteBudgetBytesPerSec: 1024,
			ForceValueLogPointers:            true,
		})
		if err != nil {
			t.Fatalf("Open(lanes=%d): %v", lanes, err)
		}
		db.testSkipVlogCheckpointKick = true
		db.valueLogGenerationWarmTarget = 4 << 20
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRewriteTriggerBytes = 0
		db.valueLogGenerationHotTarget = 0
		db.valueLogRewriteTriggerRatioPPM = 300_000
		db.valueLogRewriteBudgetBytes = 64 << 20
		db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)
		return db
	}

	// Case 1: persist a pure CoalesceOnly lane-253 pair with JournalLanes=1,
	// reopen with JournalLanes=254 (reserving lane 253) -> dropped with 0 calls.
	coalescePair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	db1 := openWithLanes(t, 1, openBackend(t))
	if err := db1.setVlogGenerationRewriteLedger(coalescePair); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	stub1 := &chunkEmptyThenSegmentCoalesceBackend{DB: openBackend(t)}
	db2 := openWithLanes(t, 254, stub1)
	db2.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub1.rewriteCalls != 0 {
		t.Fatalf("expected 0 rewrite calls for persisted lane-253 CoalesceOnly pair after reopen with JournalLanes=254, got=%d (ids=%v)",
			stub1.rewriteCalls, stub1.lastRewrite.SourceFileIDs)
	}
	if remaining, err := db2.currentVlogGenerationRewriteLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("expected persisted lane-253 CoalesceOnly ledger cleared after reopen, got=%+v", remaining)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close db2: %v", err)
	}

	// Case 2: mixed ledger [stale lane-253, CoalesceOnly lane-253] reopened
	// with JournalLanes=254 -> drops CoalesceOnly addition, keeps stale work.
	mixedPair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	db3 := openWithLanes(t, 1, openBackend(t))
	if err := db3.setVlogGenerationRewriteLedger(mixedPair); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger(mixed): %v", err)
	}
	if err := db3.Close(); err != nil {
		t.Fatalf("close db3: %v", err)
	}

	stub2 := &chunkEmptyThenSegmentCoalesceBackend{DB: openBackend(t)}
	db4 := openWithLanes(t, 254, stub2)
	defer func() { _ = db4.Close() }()
	db4.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub2.rewriteCalls != 1 {
		t.Fatalf("expected stale segment executed once after dropping reserved CoalesceOnly addition, got=%d calls", stub2.rewriteCalls)
	}
	if len(stub2.lastRewrite.SourceFileIDs) != 1 || stub2.lastRewrite.SourceFileIDs[0] != idA {
		t.Fatalf("expected only stale segment [%d] rewritten, got=%v", idA, stub2.lastRewrite.SourceFileIDs)
	}
}

func TestVlogGenerationRewrite_ProtectedMixedLedgerDoesNotBlockFreshPlanning(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	staleAPath, staleA, pA := writeFollowUpTestSegment(t, dir, 253, 1, 5001, bytes.Repeat([]byte{0x71}, 4096))
	_, peerB, pB := writeFollowUpTestSegment(t, dir, 253, 2, 5002, bytes.Repeat([]byte{0x72}, 4096))
	_, freshC, pC := writeFollowUpTestSegment(t, dir, 0, 10, 5003, bytes.Repeat([]byte{0x73}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	for k, p := range map[string]page.ValuePtr{"mA": pA, "mB": pB, "mC": pC} {
		if err := b.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer(%s): %v", k, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	freshSegPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{freshC},
		SegmentsSelected:   1,
		SelectedBytesTotal: 100 << 10,
		SelectedBytesLive:  40 << 10,
		SelectedBytesStale: 60 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: freshC, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60},
		},
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{
		DB:      backend,
		segPlan: freshSegPlan,
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)
	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	// Case 1: persist mixed [staleA(CoalescePeer), liveB(CoalesceOnly)] with
	// staleA protected -> both dropped, ledger cleared, fresh planning unblocked.
	mixedLedger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: staleA, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60, CoalescePeer: true},
		{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	if err := db.setVlogGenerationRewriteLedger(mixedLedger); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
	}
	db.valueLogMu.Lock()
	db.valueLogRetain[staleAPath] = struct{}{}
	db.valueLogMu.Unlock()

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 0 {
		t.Fatalf("pass 1 expected 0 rewrite calls when protected staleA drops mixed pair, got=%d", stub.rewriteCalls)
	}
	if remaining, err := db.currentVlogGenerationRewriteLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("pass 1 expected unrunnable protected mixed ledger cleared, got=%+v", remaining)
	}

	// Pass 2: fresh planning is no longer starved by the cleared mixed ledger.
	db.vlogGenerationLastRewritePlanUnixNano.Store(0)
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(true, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if stub.segmentCalls == 0 {
		t.Fatalf("pass 2 expected fresh segment planning to run once protected mixed ledger was cleared")
	}

	// Case 2: 3-entry ledger [staleA(protected), liveB(CoalesceOnly), freshC]
	// drops [staleA, liveB] while preserving independently runnable freshC.
	threeLedger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: staleA, BytesTotal: 100 << 10, BytesLive: 20 << 10, BytesStale: 80 << 10, StaleRatio: 0.80, CoalescePeer: true},
		{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: freshC, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60},
	}
	if err := db.setVlogGenerationRewriteLedger(threeLedger); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger(three): %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	// Pass 1 executes independently runnable freshC even while [staleA, peerB]
	// are present; pass 2 drops the blocked [staleA, peerB] pair so fresh
	// planning is not starved.
	if stub.rewriteCalls != 1 || len(stub.lastRewrite.SourceFileIDs) != 1 || stub.lastRewrite.SourceFileIDs[0] != freshC {
		t.Fatalf("expected pass 1 to execute unrelated stale segment [%d], got calls=%d ids=%v", freshC, stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.vlogGenerationRewriteQueueFollowupBlockedUntilNS.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	remaining, err := db.currentVlogGenerationRewriteLedger()
	if err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger(three-pass2): %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected blocked mixed pair cleared on pass 2, got=%+v", remaining)
	}
}

func TestVlogGenerationRewrite_SkipCacheHitAndCompressedAbortTokenAccounting(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
		ValueLog: backenddb.ValueLogOptions{
			Compression: backenddb.ValueLogCompressionBlock,
			BlockCodec:  backenddb.ValueLogBlockZSTD,
		},
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, backend)
	t.Cleanup(cleanup)

	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	writeSeg := func(seq uint32, rid uint64, val []byte, compressed bool) (uint32, page.ValuePtr, int64) {
		fileID, err := valuelog.EncodeFileID(253, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(253, %d): %v", seq, err)
		}
		segPath := filepath.Join(vlogDir, fmt.Sprintf("value-l253-%06d.log", seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		if compressed {
			w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		}
		ptrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: rid, Value: val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", seq, err)
		}
		if err := w.Sync(); err != nil {
			_ = w.Close()
			t.Fatalf("Sync(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		fi, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat(%d): %v", seq, err)
		}
		return fileID, ptrs[0], fi.Size()
	}

	idA, pA, szA := writeSeg(1, 71_100_001, bytes.Repeat([]byte("M"), 1<<20), true)
	idB, pB, szB := writeSeg(2, 71_200_001, bytes.Repeat([]byte("N"), 1<<20), true)
	idC, pC, szC := writeSeg(3, 71_300_001, bytes.Repeat([]byte("O"), 1024), false)
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	for _, kv := range []struct {
		k string
		p page.ValuePtr
	}{
		{"c-a", pA},
		{"c-b", pB},
		{"c-c", pC},
	} {
		if err := b.SetPointer([]byte(kv.k), kv.p); err != nil {
			t.Fatalf("SetPointer(%s): %v", kv.k, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()
	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 1 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 0
	db.valueLogRewriteBudgetBytes = 1 << 20

	// Subtest 1: compressed non-reducing abort with MaxCopiedBytes unset
	// (processedLedgerLiveBytes < budgetTokens) must charge encoded source
	// bytes, NOT the 2 MiB decoded payload size.
	const initialBudget = int64(1 << 20)
	db.vlogGenerationRewriteBudgetTokensBytes.Store(initialBudget)
	consumedBefore := db.vlogGenerationRewriteBudgetConsumed.Load()
	pairLedger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: szA, BytesLive: szA, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idB, BytesTotal: szB, BytesLive: szB, CoalesceOnly: true, CoalescePeer: true},
	}
	if err := db.setVlogGenerationRewriteLedger(pairLedger); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger(pair): %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	deducted := int64(db.vlogGenerationRewriteBudgetConsumed.Load() - consumedBefore)
	if deducted <= 0 || deducted >= 64<<10 {
		t.Fatalf("expected compressed non-reducing abort to deduct encoded source bytes (0 < x < 64KiB, not 2MiB decoded), deducted=%d", deducted)
	}
	if len(db.vlogGenerationRewriteHistory) != 0 {
		t.Fatalf("expected no individual no_progress penalty on aborted coalescing pair, history=%+v", db.vlogGenerationRewriteHistory)
	}

	// Subtest 2: fresh caching instance (empty caching rejection set) selects
	// [A, B] from a 3-segment ledger while backend skip cache already holds
	// [A, B]. Must report SegmentCountReductionAborted=true, charge 0 tokens,
	// apply no individual penalty, keep the ledger intact, and try [A, C] next.
	db.vlogGenerationCoalesceRejectedMu.Lock()
	db.vlogGenerationCoalesceRejected = nil
	db.vlogGenerationCoalesceRejectedMu.Unlock()
	db.vlogGenerationRewriteBudgetTokensBytes.Store(initialBudget)
	db.vlogGenerationRewriteQueueFollowupBlockedUntilNS.Store(0)
	consumedBefore = db.vlogGenerationRewriteBudgetConsumed.Load()
	threeLedger := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: szA, BytesLive: szA, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idB, BytesTotal: szB, BytesLive: szB + 1, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idC, BytesTotal: szC, BytesLive: szC + 10, CoalesceOnly: true, CoalescePeer: true},
	}
	if err := db.setVlogGenerationRewriteLedger(threeLedger); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger(three): %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if got := db.vlogGenerationRewriteBudgetConsumed.Load() - consumedBefore; got != 0 {
		t.Fatalf("expected skip-cache hit to charge 0 tokens, got=%d", got)
	}
	if len(db.vlogGenerationRewriteHistory) != 0 {
		t.Fatalf("expected skip-cache hit to apply no individual segment penalty, history=%+v", db.vlogGenerationRewriteHistory)
	}
	rem, err := db.currentVlogGenerationRewriteLedger()
	if err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger(after skip-cache hit): %v", err)
	}
	if len(rem) != 3 {
		t.Fatalf("expected ledger retained after skip-cache hit so alternative pair can run, got=%+v", rem)
	}

	// Pass 2 skips rejected [A, B] and attempts alternative pair [A, C].
	consumedBefore = db.vlogGenerationRewriteBudgetConsumed.Load()
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.vlogGenerationRewriteQueueFollowupBlockedUntilNS.Store(0)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if got := db.vlogGenerationRewriteBudgetConsumed.Load() - consumedBefore; got == 0 {
		t.Fatalf("expected pass 2 to attempt alternative pair [A, C] and consume copy budget, consumed=%d", got)
	}
	if got := len(db.snapshotVlogGenerationCoalesceRejected()); got == 0 {
		t.Fatalf("expected [A, B] recorded in caching coalesce rejected set")
	}
}

func TestVlogGenerationRewrite_ReopenWithHigherMinSegmentAgeDefersPersistedCoalesceOnly(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	writeAgeSeg := func(seq uint32, age time.Duration) {
		fileID, err := valuelog.EncodeFileID(253, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(253, %d): %v", seq, err)
		}
		segPath := filepath.Join(vlogDir, fmt.Sprintf("value-l253-%06d.log", seq))
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
		mt := time.Now().Add(-age)
		if err := os.Chtimes(segPath, mt, mt); err != nil {
			t.Fatalf("Chtimes(%d): %v", seq, err)
		}
	}

	openBackend := func(t *testing.T) *backenddb.DB {
		t.Helper()
		b, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		return b
	}
	openWithMinAge := func(t *testing.T, minAge time.Duration, stub BackendDB) *DB {
		t.Helper()
		db, err := Open(dir, stub, Options{
			AllowUnsafe:                      true,
			DisableWAL:                       true,
			JournalLanes:                     1,
			ValueLogGenerationPolicy:         uint8(backenddb.ValueLogGenerationHotWarmCold),
			ValueLogRewriteTriggerTotalBytes: 1,
			ValueLogRewriteBudgetBytesPerSec: 1024,
			ValueLogRewriteMinSegmentAge:     minAge,
			ForceValueLogPointers:            true,
		})
		if err != nil {
			t.Fatalf("Open(minAge=%v): %v", minAge, err)
		}
		db.testSkipVlogCheckpointKick = true
		db.valueLogGenerationWarmTarget = 4 << 20
		db.valueLogRewriteTriggerBytes = 0
		db.valueLogGenerationHotTarget = 0
		db.valueLogRewriteTriggerRatioPPM = 300_000
		db.valueLogRewriteBudgetBytes = 64 << 20
		db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)
		return db
	}

	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()
	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	// Case 1: persist a pure CoalesceOnly pair when minAge=1s, reopen with
	// minAge=60s (idB is only 5s old) -> 0 rewrite calls and ledger cleared.
	// Create the segment files after opening db2 so they are not included in
	// db2.valueLogProtectedPaths() and this test exercises the age guard.
	coalescePair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	db1 := openWithMinAge(t, time.Second, openBackend(t))
	if err := db1.setVlogGenerationRewriteLedger(coalescePair); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}
	stub1 := &chunkEmptyThenSegmentCoalesceBackend{DB: openBackend(t)}
	db2 := openWithMinAge(t, time.Minute, stub1)
	writeAgeSeg(1, 2*time.Minute)
	writeAgeSeg(2, 5*time.Second)
	db2.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub1.rewriteCalls != 0 {
		t.Fatalf("expected 0 rewrite calls when persisted CoalesceOnly peer is younger than MinSegmentAge, got=%d (ids=%v)",
			stub1.rewriteCalls, stub1.lastRewrite.SourceFileIDs)
	}
	if remaining, err := db2.currentVlogGenerationRewriteLedger(); err != nil {
		t.Fatalf("currentVlogGenerationRewriteLedger: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("expected blocked too-young CoalesceOnly ledger cleared after reopen, got=%+v", remaining)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close db2: %v", err)
	}

	// Case 2: mixed ledger [stale idA, young CoalesceOnly idB] reopened with
	// minAge=60s -> drops too-young idB while still reclaiming stale idA.
	_ = os.Remove(filepath.Join(vlogDir, "value-l253-000001.log"))
	_ = os.Remove(filepath.Join(vlogDir, "value-l253-000002.log"))
	mixedPair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	db3 := openWithMinAge(t, time.Second, openBackend(t))
	if err := db3.setVlogGenerationRewriteLedger(mixedPair); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger(mixed): %v", err)
	}
	if err := db3.Close(); err != nil {
		t.Fatalf("close db3: %v", err)
	}
	stub2 := &chunkEmptyThenSegmentCoalesceBackend{DB: openBackend(t)}
	db4 := openWithMinAge(t, time.Minute, stub2)
	defer func() { _ = db4.Close() }()
	writeAgeSeg(1, 2*time.Minute)
	writeAgeSeg(2, 5*time.Second)
	db4.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub2.rewriteCalls != 1 || len(stub2.lastRewrite.SourceFileIDs) != 1 || stub2.lastRewrite.SourceFileIDs[0] != idA {
		t.Fatalf("expected stale segment [%d] reclaimed without too-young CoalesceOnly peer [%d], got calls=%d ids=%v",
			idA, idB, stub2.rewriteCalls, stub2.lastRewrite.SourceFileIDs)
	}
}

func TestVlogGenerationRewrite_StagedEmptyOrAgeBlockedClearsGlobalTrigger(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	pairPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idA, idB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}

	runCase := func(name string, minAge time.Duration, confirmPlan backenddb.ValueLogRewritePlan) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			stub := &chunkEmptyThenSegmentCoalesceBackend{
				DB:      backend,
				segPlan: pairPlan,
			}
			db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
			defer cleanup()

			db.valueLogGenerationWarmTarget = 4 << 20
			db.valueLogRewriteMinSegmentAge = minAge
			db.valueLogRewriteTriggerBytes = 0
			db.valueLogGenerationHotTarget = 0
			db.valueLogRewriteTriggerRatioPPM = 300_000
			db.valueLogRewriteBudgetBytes = 64 << 20
			db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

			// Pass 1: stage the coalescing segment pair via chunk->segment fallback.
			db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
				bypassQuiet:    true,
				skipCheckpoint: true,
			})
			if stub.rewriteCalls != 0 {
				t.Fatalf("pass 1 expected staging without rewrite, got rewriteCalls=%d", stub.rewriteCalls)
			}
			staged, err := db.currentVlogGenerationRewriteLedger()
			if err != nil {
				t.Fatalf("currentVlogGenerationRewriteLedger(pass 1): %v", err)
			}
			if len(staged) != 2 {
				t.Fatalf("pass 1 expected 2 staged segments, got=%+v", staged)
			}

			// Pass 2: confirmation returns empty or age-blocked while global
			// total-byte trigger is active; must clear staged state and
			// suppress any queued/generic rewrite execution.
			stub.segPlan = confirmPlan
			segCallsBefore := stub.segmentCalls
			db.valueLogRewriteTriggerBytes = 1
			db.vlogGenerationLastRewritePlanUnixNano.Store(0)
			db.vlogGenerationLastRewriteUnixNano.Store(0)
			db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
				bypassQuiet:    true,
				skipCheckpoint: true,
				debugSource:    "rewrite_stage_confirm",
			})
			if stub.segmentCalls <= segCallsBefore {
				t.Fatalf("pass 2 expected segment confirmation fallback call, before=%d after=%d", segCallsBefore, stub.segmentCalls)
			}
			if stub.rewriteCalls != 0 {
				t.Fatalf("pass 2 expected 0 rewrite calls after %s confirmation under active global trigger, got=%d (ids=%v)",
					name, stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
			}
			after, err := db.currentVlogGenerationRewriteLedger()
			if err != nil {
				t.Fatalf("currentVlogGenerationRewriteLedger(pass 2): %v", err)
			}
			if len(after) != 0 {
				t.Fatalf("pass 2 expected staged ledger cleared after %s confirmation, got=%+v", name, after)
			}
		})
	}

	runCase("empty_confirmation", 0, backenddb.ValueLogRewritePlan{})
	runCase("age_blocked_confirmation", time.Minute, backenddb.ValueLogRewritePlan{
		AgeBlockedSegments:        2,
		AgeBlockedBytesStale:      100 << 10,
		AgeBlockedMinRemainingAge: 30 * time.Second,
	})
}

func TestVlogGenerationRewrite_MixedLedgerForwardsCoalesceOnlySourceFileIDs(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	stub := &chunkEmptyThenSegmentCoalesceBackend{DB: backend}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	defer cleanup()

	staleID, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID stale: %v", err)
	}
	peerB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID peerB: %v", err)
	}
	peerC, err := valuelog.EncodeFileID(253, 3)
	if err != nil {
		t.Fatalf("EncodeFileID peerC: %v", err)
	}
	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 3
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()
	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 3
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	mixed := []backenddb.ValueLogRewritePlanSegment{
		{FileID: staleID, BytesTotal: 100 << 10, BytesLive: 40 << 10, BytesStale: 60 << 10, StaleRatio: 0.60, CoalescePeer: true},
		{FileID: peerB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: peerC, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	if err := db.setVlogGenerationRewriteLedger(mixed); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
	}
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if stub.rewriteCalls != 1 {
		t.Fatalf("expected 1 rewrite call, got=%d", stub.rewriteCalls)
	}
	if !stub.lastRewrite.RequireMultipleContributingSources {
		t.Fatalf("expected RequireMultipleContributingSources=true on mixed plan")
	}
	got := stub.lastRewrite.CoalesceOnlySourceFileIDs
	if len(got) != 2 || got[0] != peerB || got[1] != peerC {
		t.Fatalf("expected CoalesceOnlySourceFileIDs=[%d %d], got=%v", peerB, peerC, got)
	}
}

func TestVlogGenerationRewrite_FailedStageConfirmationSuppressesGenericRewrite(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	pairPlan := backenddb.ValueLogRewritePlan{
		SourceFileIDs:      []uint32{idA, idB},
		SegmentsSelected:   2,
		SelectedBytesTotal: 200 << 10,
		SelectedBytesLive:  200 << 10,
		SelectedSegments: []backenddb.ValueLogRewritePlanSegment{
			{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
			{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		},
	}
	boom := errors.New("synthetic planner failure")

	runCase := func(name string, failChunk bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			stub := &chunkEmptyThenSegmentCoalesceBackend{
				DB:      backend,
				segPlan: pairPlan,
			}
			db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
			defer cleanup()

			db.valueLogGenerationWarmTarget = 4 << 20
			db.valueLogRewriteMinSegmentAge = 0
			db.valueLogRewriteTriggerBytes = 0
			db.valueLogGenerationHotTarget = 0
			db.valueLogRewriteTriggerRatioPPM = 300_000
			db.valueLogRewriteBudgetBytes = 64 << 20
			db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

			// Pass 1: stage the coalescing pair via chunk->segment fallback.
			db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
				bypassQuiet:    true,
				skipCheckpoint: true,
			})
			if stub.rewriteCalls != 0 {
				t.Fatalf("pass 1 expected staging without rewrite, got rewriteCalls=%d", stub.rewriteCalls)
			}
			staged, err := db.currentVlogGenerationRewriteLedger()
			if err != nil {
				t.Fatalf("currentVlogGenerationRewriteLedger(pass 1): %v", err)
			}
			if len(staged) != 2 {
				t.Fatalf("pass 1 expected 2 staged segments, got=%+v", staged)
			}

			// Pass 2: non-benign planner error during stage confirmation while
			// global byte trigger is active must suppress rewrite execution AND
			// preserve the staged ledger on disk for retry.
			if failChunk {
				stub.chunkPlanErr = boom
			} else {
				stub.segPlanErr = boom
			}
			chunkBefore := stub.chunkCalls
			segBefore := stub.segmentCalls
			db.valueLogRewriteTriggerBytes = 1
			db.vlogGenerationLastRewritePlanUnixNano.Store(0)
			db.vlogGenerationLastRewriteUnixNano.Store(0)
			db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
				bypassQuiet:    true,
				skipCheckpoint: true,
				debugSource:    "rewrite_stage_confirm",
			})
			if failChunk && stub.chunkCalls <= chunkBefore {
				t.Fatalf("pass 2 expected chunk confirmation call, before=%d after=%d", chunkBefore, stub.chunkCalls)
			}
			if !failChunk && stub.segmentCalls <= segBefore {
				t.Fatalf("pass 2 expected segment confirmation call, before=%d after=%d", segBefore, stub.segmentCalls)
			}
			if stub.rewriteCalls != 0 {
				t.Fatalf("pass 2 expected 0 rewrite calls after %s error, got=%d (ids=%v)",
					name, stub.rewriteCalls, stub.lastRewrite.SourceFileIDs)
			}
			after, err := db.currentVlogGenerationRewriteLedger()
			if err != nil {
				t.Fatalf("currentVlogGenerationRewriteLedger(pass 2): %v", err)
			}
			if len(after) != 2 {
				t.Fatalf("pass 2 expected staged ledger preserved for retry, got=%+v", after)
			}
		})
	}

	runCase("chunk_confirmation_error", true)
	runCase("segment_confirmation_error", false)
}

type coalesceGCErrorBackend struct {
	*chunkEmptyThenSegmentCoalesceBackend
	gcErr error
}

func (b *coalesceGCErrorBackend) ValueLogGC(_ context.Context, _ backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error) {
	return backenddb.ValueLogGCStats{}, b.gcErr
}

func TestVlogGenerationRewrite_ChargesCompletedWorkOnPostRewriteGCError(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	idA, err := valuelog.EncodeFileID(253, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 1): %v", err)
	}
	idB, err := valuelog.EncodeFileID(253, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 2): %v", err)
	}
	inner := &chunkEmptyThenSegmentCoalesceBackend{
		DB:              backend,
		rewriteStatsSet: true,
		rewriteStats: backenddb.ValueLogRewriteStats{
			RecordsCopied:             2,
			SourceBytesProcessed:      2048,
			DiscardedValueBytesCopied: 1024,
			SourceSegmentsRequested:   2,
			SourceFileIDsUnreferenced: []uint32{idA, idB},
		},
	}
	stub := &coalesceGCErrorBackend{
		chunkEmptyThenSegmentCoalesceBackend: inner,
		gcErr:                                errors.New("synthetic post-rewrite gc error"),
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	defer cleanup()

	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume }()
	prevCap := vlogGenerationRewriteDebtDrainMaxSegmentsLimit
	vlogGenerationRewriteDebtDrainMaxSegmentsLimit = 2
	defer func() { vlogGenerationRewriteDebtDrainMaxSegmentsLimit = prevCap }()

	db.valueLogGenerationWarmTarget = 4 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteTriggerBytes = 0
	db.valueLogGenerationHotTarget = 0
	db.valueLogRewriteTriggerRatioPPM = 300_000
	db.valueLogRewriteBudgetBytes = 64 << 20
	db.vlogGenerationRewriteBudgetTokensBytes.Store(64 << 20)

	pair := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
		{FileID: idB, BytesTotal: 100 << 10, BytesLive: 100 << 10, CoalesceOnly: true, CoalescePeer: true},
	}
	if err := db.setVlogGenerationRewriteLedger(pair); err != nil {
		t.Fatalf("setVlogGenerationRewriteLedger: %v", err)
	}
	consumedBefore := db.vlogGenerationRewriteBudgetConsumed.Load()
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	if inner.rewriteCalls != 1 {
		t.Fatalf("expected 1 rewrite call, got=%d", inner.rewriteCalls)
	}
	if got := db.vlogGenerationRewriteBudgetConsumed.Load() - consumedBefore; got != 3072 {
		t.Fatalf("expected completed+discarded bytes (3072) charged despite ValueLogGC error, got=%d", got)
	}
}

type batchSizeForwardingCoalesceBackend struct {
	*backenddb.DB
	idA           uint32
	idB           uint32
	idC           uint32
	peerBytes     int64
	rejectedBatch int
	chunkCalls    int
	lastChunkOpts backenddb.ValueLogRewriteOnlineOptions
	planCalls     int
	lastPlanOpts  backenddb.ValueLogRewriteOnlineOptions
	execCalls     int
	lastExecOpts  backenddb.ValueLogRewriteOnlineOptions
}

func (b *batchSizeForwardingCoalesceBackend) selectPair(opts backenddb.ValueLogRewriteOnlineOptions) backenddb.ValueLogRewritePlan {
	// With a two-peer budget across three comparable peers (A, B, C), a
	// batch-specific rejection for (A, B) should steer selection to (A, C)
	// only when the planner receives that matching BatchSize.
	var picked []uint32
	if opts.MaxSourceBytes >= 2*b.peerBytes {
		if opts.BatchSize == b.rejectedBatch {
			picked = []uint32{b.idA, b.idC}
		} else {
			picked = []uint32{b.idA, b.idB}
		}
	}
	if len(picked) == 0 {
		return backenddb.ValueLogRewritePlan{SegmentsTotal: 3}
	}
	segs := make([]backenddb.ValueLogRewritePlanSegment, 0, len(picked))
	for _, id := range picked {
		segs = append(segs, backenddb.ValueLogRewritePlanSegment{
			FileID:       id,
			BytesTotal:   b.peerBytes,
			BytesLive:    b.peerBytes,
			CoalesceOnly: true,
			CoalescePeer: true,
		})
	}
	return backenddb.ValueLogRewritePlan{
		SegmentsTotal:      3,
		SegmentsSelected:   len(segs),
		BytesTotal:         3 * b.peerBytes,
		BytesLive:          3 * b.peerBytes,
		SelectedBytesTotal: int64(len(segs)) * b.peerBytes,
		SelectedBytesLive:  int64(len(segs)) * b.peerBytes,
		SourceFileIDs:      picked,
		SelectedSegments:   segs,
	}
}

func (b *batchSizeForwardingCoalesceBackend) ValueLogRewriteChunkPlan(_ context.Context, opts backenddb.ValueLogRewriteOnlineOptions, chunkBytes int64) (backenddb.ValueLogRewriteChunkPlan, error) {
	b.chunkCalls++
	b.lastChunkOpts = opts
	return backenddb.ValueLogRewriteChunkPlan{
		ChunkBytes:              chunkBytes,
		SegmentFallbackPossible: true,
	}, nil
}

func (b *batchSizeForwardingCoalesceBackend) ValueLogRewritePlan(_ context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	b.planCalls++
	b.lastPlanOpts = opts
	return b.selectPair(opts), nil
}

func (b *batchSizeForwardingCoalesceBackend) ValueLogRewriteOnline(_ context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error) {
	b.execCalls++
	b.lastExecOpts = opts
	return backenddb.ValueLogRewriteStats{
		RecordsCopied:             len(opts.SourceFileIDs),
		SourceSegmentsRequested:   len(opts.SourceFileIDs),
		SourceBytesProcessed:      int64(len(opts.SourceFileIDs)) * b.peerBytes,
		SourceFileIDsUnreferenced: append([]uint32(nil), opts.SourceFileIDs...),
	}, nil
}

func TestVlogGenerationRewrite_PlannersForwardBatchSizeAndSelectAlternativePair(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	const (
		nondefaultBatch = 1
		peerBytes       = int64(100 << 10)
		twoPeerBudget   = 2 * peerBytes
	)
	newFixture := func(t *testing.T) (*DB, *batchSizeForwardingCoalesceBackend, uint32, uint32, uint32, func()) {
		t.Helper()
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		idA, err := valuelog.EncodeFileID(253, 1)
		if err != nil {
			t.Fatalf("EncodeFileID(253, 1): %v", err)
		}
		idB, err := valuelog.EncodeFileID(253, 2)
		if err != nil {
			t.Fatalf("EncodeFileID(253, 2): %v", err)
		}
		idC, err := valuelog.EncodeFileID(253, 3)
		if err != nil {
			t.Fatalf("EncodeFileID(253, 3): %v", err)
		}
		stub := &batchSizeForwardingCoalesceBackend{
			DB:            backend,
			idA:           idA,
			idB:           idB,
			idC:           idC,
			peerBytes:     peerBytes,
			rejectedBatch: nondefaultBatch,
		}
		db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
		// Write three incompressible lane-253 files after open so
		// valueLogProtectedPaths() does not treat them as pre-existing
		// protected segments and totalBytes exceeds the two-peer budget.
		payload := make([]byte, int(peerBytes))
		var rng uint32 = 0x9e3779b9
		for i := range payload {
			rng ^= rng << 13
			rng ^= rng >> 17
			rng ^= rng << 5
			payload[i] = byte(rng)
		}
		writeFollowUpTestSegment(t, dir, 253, 1, 1, payload)
		writeFollowUpTestSegment(t, dir, 253, 2, 2, payload)
		writeFollowUpTestSegment(t, dir, 253, 3, 3, payload)
		// Seed retained byte accounting with a separate path so the planner
		// does not clamp maxSourceBytes down to the empty initial lane files,
		// while leaving the three lane-253 test files unprotected.
		retainedAccountingPath := filepath.Join(dir, "value_vlog", "value-l0-000099.log")
		db.valueLogMu.Lock()
		db.valueLogRetain[retainedAccountingPath] = struct{}{}
		if db.externalVlogClosedSizes == nil {
			db.externalVlogClosedSizes = make(map[string]int64)
		}
		db.externalVlogClosedSizes[retainedAccountingPath] = 3 * peerBytes
		db.valueLogMu.Unlock()
		if err := backend.RefreshValueLogSet(); err != nil {
			cleanup()
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		db.valueLogRewriteBudgetRecords = nondefaultBatch
		if got := db.valueLogRewriteBatchSize(); got != nondefaultBatch {
			cleanup()
			t.Fatalf("valueLogRewriteBatchSize()=%d want=%d", got, nondefaultBatch)
		}
		db.valueLogGenerationWarmTarget = 4 << 20
		db.valueLogGenerationHotTarget = 0
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRewriteBudgetBytes = twoPeerBudget
		db.vlogGenerationRewriteBudgetTokensBytes.Store(twoPeerBudget)
		db.vlogGenerationLastRewritePlanUnixNano.Store(0)
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		return db, stub, idA, idB, idC, cleanup
	}

	assertPair := func(t *testing.T, label string, got []uint32, wantA, wantC uint32) {
		t.Helper()
		if len(got) != 2 || got[0] != wantA || got[1] != wantC {
			t.Fatalf("%s selected %v, want alternative pair [%d %d]", label, got, wantA, wantC)
		}
	}

	t.Run("follow_up_planner", func(t *testing.T) {
		db, stub, idA, _, idC, cleanup := newFixture(t)
		defer cleanup()

		// Follow-up coalescing confirms the peer group across two passes before executing.
		if err := db.runVlogGenerationFollowUpCoalesce(stub, stub, vlogGenerationMaintenanceOptions{}, 0, twoPeerBudget, 0, nil); err != nil {
			t.Fatalf("runVlogGenerationFollowUpCoalesce(pass 1): %v", err)
		}
		if err := db.runVlogGenerationFollowUpCoalesce(stub, stub, vlogGenerationMaintenanceOptions{}, 0, twoPeerBudget, 0, nil); err != nil {
			t.Fatalf("runVlogGenerationFollowUpCoalesce(pass 2): %v", err)
		}
		if stub.planCalls != 2 {
			t.Fatalf("expected 2 follow-up plan calls, got=%d", stub.planCalls)
		}
		if stub.lastPlanOpts.BatchSize != nondefaultBatch {
			t.Fatalf("follow-up plan BatchSize=%d want=%d", stub.lastPlanOpts.BatchSize, nondefaultBatch)
		}
		if stub.execCalls != 1 {
			t.Fatalf("expected 1 follow-up exec call, got=%d (lastPlanOpts=%+v)", stub.execCalls, stub.lastPlanOpts)
		}
		if stub.lastExecOpts.BatchSize != nondefaultBatch {
			t.Fatalf("follow-up exec BatchSize=%d want=%d", stub.lastExecOpts.BatchSize, nondefaultBatch)
		}
		assertPair(t, "follow-up exec", stub.lastExecOpts.SourceFileIDs, idA, idC)
	})

	t.Run("stale_ratio_planner", func(t *testing.T) {
		db, stub, idA, _, idC, cleanup := newFixture(t)
		defer cleanup()

		db.valueLogRewriteTriggerRatioPPM = 300_000
		db.valueLogRewriteTriggerBytes = 0
		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:    true,
			skipCheckpoint: true,
		})
		if stub.chunkCalls < 1 {
			t.Fatalf("expected stale-ratio chunk plan call, got=%d", stub.chunkCalls)
		}
		if stub.lastChunkOpts.BatchSize != nondefaultBatch {
			t.Fatalf("stale-ratio chunk plan BatchSize=%d want=%d", stub.lastChunkOpts.BatchSize, nondefaultBatch)
		}
		if stub.planCalls < 1 {
			t.Fatalf("expected stale-ratio segment fallback plan call, got=%d", stub.planCalls)
		}
		if stub.lastPlanOpts.BatchSize != nondefaultBatch {
			t.Fatalf("stale-ratio segment plan BatchSize=%d want=%d", stub.lastPlanOpts.BatchSize, nondefaultBatch)
		}
		if stub.execCalls > 0 {
			if stub.lastExecOpts.BatchSize != nondefaultBatch {
				t.Fatalf("stale-ratio exec BatchSize=%d want=%d", stub.lastExecOpts.BatchSize, nondefaultBatch)
			}
			assertPair(t, "stale-ratio exec", stub.lastExecOpts.SourceFileIDs, idA, idC)
		} else {
			ledger, err := db.currentVlogGenerationRewriteLedger()
			if err != nil {
				t.Fatalf("currentVlogGenerationRewriteLedger: %v", err)
			}
			got := make([]uint32, 0, len(ledger))
			for _, seg := range ledger {
				got = append(got, seg.FileID)
			}
			if len(got) != 2 || got[0] != idA || got[1] != idC {
				t.Fatalf("stale-ratio staged ledger selected %v, want alternative pair [%d %d] (lastPlanOpts.MaxSourceBytes=%d, lastPlanOpts.BatchSize=%d)", got, idA, idC, stub.lastPlanOpts.MaxSourceBytes, stub.lastPlanOpts.BatchSize)
			}
		}
	})

	t.Run("generic_planner", func(t *testing.T) {
		db, stub, idA, _, idC, cleanup := newFixture(t)
		defer cleanup()

		db.valueLogRewriteTriggerRatioPPM = 0
		db.valueLogRewriteTriggerBytes = 1
		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:    true,
			skipCheckpoint: true,
		})
		if stub.chunkCalls != 0 {
			t.Fatalf("expected 0 chunk plan calls in generic planner path, got=%d", stub.chunkCalls)
		}
		if stub.planCalls < 1 {
			t.Fatalf("expected generic plan call, got=%d", stub.planCalls)
		}
		if stub.lastPlanOpts.BatchSize != nondefaultBatch {
			t.Fatalf("generic plan BatchSize=%d want=%d", stub.lastPlanOpts.BatchSize, nondefaultBatch)
		}
		if stub.execCalls != 1 {
			t.Fatalf("expected 1 generic exec call, got=%d (lastPlanOpts.MaxSourceBytes=%d, lastPlanOpts.BatchSize=%d, tokens=%d)", stub.execCalls, stub.lastPlanOpts.MaxSourceBytes, stub.lastPlanOpts.BatchSize, db.vlogGenerationRewriteBudgetTokensBytes.Load())
		}
		if stub.lastExecOpts.BatchSize != nondefaultBatch {
			t.Fatalf("generic exec BatchSize=%d want=%d", stub.lastExecOpts.BatchSize, nondefaultBatch)
		}
		assertPair(t, "generic exec", stub.lastExecOpts.SourceFileIDs, idA, idC)
	})
}

func TestAdaptiveFollowUpCoalesceMaxSegments(t *testing.T) {
	prev := valuelog.MaxMappedSealedSegments
	defer func() { valuelog.MaxMappedSealedSegments = prev }()

	valuelog.MaxMappedSealedSegments = 64
	tests := []struct {
		name           string
		total          int
		deadlineShrunk bool
		want           int
	}{
		{name: "below_target", total: 32, want: 4},
		{name: "at_target", total: 64, want: 4},
		{name: "above_1x", total: 65, want: 6},
		{name: "at_2x", total: 128, want: 8},
		{name: "at_3x", total: 192, want: 12},
		{name: "well_above_3x", total: 389, want: 12},
		{name: "deadline_shrunk_overrides_pressure", total: 389, deadlineShrunk: true, want: 2},
	}
	for _, tc := range tests {
		if got := adaptiveFollowUpCoalesceMaxSegments(tc.total, tc.deadlineShrunk); got != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}

	// Zero falls back to 64; values below 16 clamp to 16; above 256 clamp to 256.
	valuelog.MaxMappedSealedSegments = 0
	if got := adaptiveFollowUpCoalesceMaxSegments(192, false); got != 12 {
		t.Errorf("zero cap at 192: got %d, want 12", got)
	}
	valuelog.MaxMappedSealedSegments = 4
	if got := adaptiveFollowUpCoalesceMaxSegments(32, false); got != 8 {
		t.Errorf("clamped low cap (16) at 32: got %d, want 8", got)
	}
	valuelog.MaxMappedSealedSegments = 1024
	if got := adaptiveFollowUpCoalesceMaxSegments(256, false); got != 4 {
		t.Errorf("clamped high cap (256) at 256: got %d, want 4", got)
	}
}

type followUpPlanOverrideBackend struct {
	*backenddb.DB
	plan         backenddb.ValueLogRewritePlan
	lastExecOpts backenddb.ValueLogRewriteOnlineOptions
	execCalls    int
}

func (s *followUpPlanOverrideBackend) HasSmallRewriteLaneCoalesceCandidates(opts backenddb.ValueLogRewriteOnlineOptions) bool {
	return len(s.plan.SelectedSegments) >= 2
}

func (s *followUpPlanOverrideBackend) ValueLogRewritePlan(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
	return s.plan, nil
}

func (s *followUpPlanOverrideBackend) ValueLogRewriteOnline(ctx context.Context, opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error) {
	s.execCalls++
	s.lastExecOpts = opts
	return backenddb.ValueLogRewriteStats{SourceSegmentsRequested: len(opts.SourceFileIDs)}, nil
}

func TestVlogGenerationRewrite_FollowUpCoalesceScalesBatchUnderSegmentPressure(t *testing.T) {
	prev := valuelog.MaxMappedSealedSegments
	valuelog.MaxMappedSealedSegments = 64
	defer func() { valuelog.MaxMappedSealedSegments = prev }()

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	var ids []uint32
	var segs []backenddb.ValueLogRewritePlanSegment
	for seq := uint32(1); seq <= 14; seq++ {
		id, err := valuelog.EncodeFileID(0, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(0, %d): %v", seq, err)
		}
		ids = append(ids, id)
		segs = append(segs, backenddb.ValueLogRewritePlanSegment{
			FileID:       id,
			BytesTotal:   256 << 10,
			BytesLive:    128 << 10,
			CoalesceOnly: true,
			CoalescePeer: true,
		})
	}
	stub := &followUpPlanOverrideBackend{
		DB: backend,
		plan: backenddb.ValueLogRewritePlan{
			SourceFileIDs:    ids,
			SelectedSegments: segs,
			SegmentsTotal:    256,
			SegmentsSelected: len(segs),
			BytesTotal:       4 << 30,
		},
	}
	db, cleanup := openRewriteCoalesceTestDB(t, dir, stub)
	t.Cleanup(cleanup)

	db.valueLogGenerationWarmTarget = 256 << 20
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteBudgetBytes = 64 << 20
	const startTokens = int64(64 << 20)
	db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)

	// Under 4x target pressure, pass 1 stages 12 segments and pass 2 executes 12.
	if err := db.runVlogGenerationFollowUpCoalesce(stub, stub, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	db.vlogGenerationCoalesceRejectedMu.Lock()
	stagedLen := len(db.vlogGenerationFollowUpCoalescePending)
	db.vlogGenerationCoalesceRejectedMu.Unlock()
	if stagedLen != 12 {
		t.Fatalf("staged pending len=%d, want 12 under segment pressure", stagedLen)
	}
	if err := db.runVlogGenerationFollowUpCoalesce(stub, stub, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if stub.execCalls != 1 {
		t.Fatalf("execCalls=%d, want 1", stub.execCalls)
	}
	if got := len(stub.lastExecOpts.SourceFileIDs); got != 12 {
		t.Fatalf("executed SourceFileIDs len=%d, want 12", got)
	}

	// With deadlineShrunk set, batch size stays capped at 2 even at 4x target.
	db.vlogGenerationFollowUpCoalesceDeadlineShrunk.Store(true)
	if err := db.runVlogGenerationFollowUpCoalesce(stub, stub, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("shrunk pass 1: %v", err)
	}
	if err := db.runVlogGenerationFollowUpCoalesce(stub, stub, vlogGenerationMaintenanceOptions{}, 0, startTokens, 0, nil); err != nil {
		t.Fatalf("shrunk pass 2: %v", err)
	}
	if stub.execCalls != 2 {
		t.Fatalf("shrunk execCalls=%d, want 2", stub.execCalls)
	}
	if got := len(stub.lastExecOpts.SourceFileIDs); got != 2 {
		t.Fatalf("shrunk executed SourceFileIDs len=%d, want 2", got)
	}
}
