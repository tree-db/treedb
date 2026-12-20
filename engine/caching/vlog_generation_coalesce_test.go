package caching

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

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
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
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
